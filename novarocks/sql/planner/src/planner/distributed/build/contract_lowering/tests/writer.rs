// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::super::super::fixtures::{
    column, dop, literal_int, stats, values, version, write_handle,
};
use super::super::*;
use super::fixtures::{column_ref, hash_join, partition_affinity, redistribute};
use novarocks_physical_plan::{NodeKind, ValueOrigin};

#[test]
fn partition_affine_write_exchanges_the_key_without_exposing_it_to_the_writer() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    let input = column(1, "order_id", DataType::Int64, false);
    let source = values(vec![input], vec![vec![literal_int(7)]]);
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
    let targets = FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap();
    let mut write = simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
    write.write_layout = partition_affinity();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let plan = lower_final_physical_write_plan(
        &source,
        version(),
        dop(),
        FinalWriteLowering {
            reads: None,
            write,
            write_target_ordinal: ordinal,
            auxiliary: &auxiliary,
            targets,
        },
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap()
    .finish_observed(&control)
    .unwrap();
    let plan = plan.plan();
    assert_eq!(plan.fragments().len(), 3);
    assert_eq!(plan.edges().len(), 2);
    let edge = plan
        .edges()
        .values()
        .find(|edge| !edge.partitioning.routing_only.is_empty())
        .unwrap();
    let [(source_key, destination_key)] = edge.partitioning.routing_only.as_ref() else {
        panic!("expected a single routing key")
    };
    let sender = &plan.fragments()[&edge.source.fragment];
    assert!(matches!(sender.nodes()[&sender.root()].kind,
        NodeKind::WriteLayoutKey { output_key, .. } if output_key == *source_key));
    assert!(
        matches!(&edge.partitioning.source, Distribution::Hash { keys, scheme }
        if keys.as_ref() == [*source_key] && scheme.definition.algorithm ==
            novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1)
    );
    let writer_fragment = &plan.fragments()[&edge.destination.fragment];
    assert_eq!(
        writer_fragment.stage_placement(),
        &novarocks_physical_plan::StagePlacementPolicy::Spread {
            max_instances: None
        }
    );
    let writer = &writer_fragment.nodes()[&writer_fragment.root()];
    let NodeKind::TableWriter { target } = &writer.kind else {
        panic!("expected writer")
    };
    let receiver = &writer_fragment.nodes()[&edge.destination.node];
    assert_eq!(writer.inputs.as_ref(), &[receiver.id]);
    assert_eq!(target.input, receiver.output.columns);
    assert!(!target.input.contains(destination_key));
}

#[test]
fn ordinary_write_lowers_to_writer_stream_finish_and_result_port() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;

    let input = column(1, "order_id", DataType::Int64, false);
    let source = values(vec![input], vec![vec![literal_int(7)]]);
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
    let targets = FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap();
    let plan = lower_final_physical_write_plan(
        &source,
        version(),
        dop(),
        FinalWriteLowering {
            reads: None,
            write: simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal),
            write_target_ordinal: ordinal,
            auxiliary: &auxiliary,
            targets,
        },
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .finish_observed(&crate::compiler::SqlCompileControl::unbounded())
    .unwrap()
    .plan()
    .clone();

    assert_eq!(plan.fragments().len(), 2);
    assert_eq!(plan.edges().len(), 1);
    assert!(matches!(
        plan.edges().values().next().unwrap().kind,
        EdgeKind::Stream
    ));
    assert_eq!(
        plan.fragments()
            .values()
            .filter(|fragment| fragment
                .nodes()
                .values()
                .any(|node| matches!(node.kind, NodeKind::TableWriter { .. })))
            .count(),
        1
    );
    assert_eq!(
        plan.fragments()
            .values()
            .filter(|fragment| fragment
                .nodes()
                .values()
                .any(|node| matches!(node.kind, NodeKind::TableFinish(_))))
            .count(),
        1
    );
    let finish_modes = plan
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::TableFinish(finish) => Some(finish.count_mode),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        finish_modes,
        vec![novarocks_physical_plan::FinishCountMode::WriterReported]
    );
    assert_eq!(plan.result_port().unwrap().fields.len(), 8);
}

#[test]
fn writer_edge_alone_does_not_author_local_join_draining() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use novarocks_physical_plan::{FragmentInputCompletion, OutputRole};

    let probe = column(1, "order_id", DataType::Int64, false);
    let build = column(2, "key", DataType::Int64, false);
    let input = hash_join(
        crate::common::JoinKind::Inner,
        PhysicalHashJoinBuildSide::Right,
        SqlJoinDistribution::Singleton,
        Some(JoinExecutionMode::Singleton),
        values(vec![probe.clone()], vec![vec![literal_int(7)]]),
        values(vec![build], vec![]),
        vec![probe],
    );
    for policy in [
        FragmentInputCompletion::MayShortCircuit,
        FragmentInputCompletion::MustDrain,
    ] {
        let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
        let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
        let targets = FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap();
        let mut write =
            simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
        write.input_completion = policy;
        let control = crate::compiler::SqlCompileControl::unbounded();
        let plan = lower_final_physical_write_plan(
            &input,
            version(),
            dop(),
            FinalWriteLowering {
                reads: None,
                write,
                write_target_ordinal: ordinal,
                auxiliary: &auxiliary,
                targets,
            },
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &control,
        )
        .unwrap()
        .finish_observed(&control)
        .unwrap();

        let plan = plan.plan();
        assert_eq!(plan.edges().len(), 1);
        let edge = plan.edges().values().next().unwrap();
        assert_eq!(edge.role, OutputRole::WriterResults);
        assert_eq!(
            edge.delivery,
            novarocks_physical_plan::DeliveryRequirement::MustDrain
        );
        let fragment = &plan.fragments()[&edge.source.fragment];
        assert!(
            fragment
                .nodes()
                .values()
                .any(|node| matches!(node.kind, NodeKind::HashJoin { .. }))
        );
        assert_eq!(fragment.input_completion(), policy);
    }
}

#[test]
fn the_ordered_window_respects_the_query_input_policy_of_a_writer() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use novarocks_physical_plan::{FragmentInputCompletion, OutputRole};

    let key = column(1, "order_id", DataType::Int64, false);
    for (k, paired) in [(7, true), (7, false), (0, false)] {
        let source = redistribute(
            values(vec![key.clone()], vec![vec![literal_int(7)]]),
            RedistributeMode::Hash {
                cols: vec![key.column_id],
                source: crate::planner::physical::HashSource::ShuffleAgg,
            },
        );
        let input = super::ordering::topn_request(source, k, 3, paired);
        for policy in [
            FragmentInputCompletion::MayShortCircuit,
            FragmentInputCompletion::MustDrain,
        ] {
            let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
            let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
            let targets = FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap();
            let mut write =
                simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
            write.input_completion = policy;
            let control = crate::compiler::SqlCompileControl::unbounded();
            let plan = lower_final_physical_write_plan(
                &input,
                version(),
                dop(),
                FinalWriteLowering {
                    reads: None,
                    write,
                    write_target_ordinal: ordinal,
                    auxiliary: &auxiliary,
                    targets,
                },
                crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
                installation.clone(),
                crate::constant::test_constant_policy(),
                &control,
            )
            .unwrap()
            .finish_observed(&control)
            .unwrap();

            let plan = plan.plan();
            let edge = plan
                .edges()
                .values()
                .find(|e| e.role == OutputRole::WriterResults)
                .unwrap();
            assert_eq!(
                edge.delivery,
                novarocks_physical_plan::DeliveryRequirement::MustDrain
            );
            let gather = plan
                .edges()
                .values()
                .find(|e| {
                    e.role == OutputRole::Relational
                        && e.partitioning.destination == Distribution::Singleton
                })
                .unwrap();
            let stage = &plan.fragments()[&gather.destination.fragment];
            assert_eq!(stage.input_completion(), policy);
            let window = stage
                .nodes()
                .values()
                .find(|node| node.inputs.as_ref() == [gather.destination.node])
                .unwrap();
            if policy == FragmentInputCompletion::MayShortCircuit {
                assert_eq!(
                    gather.delivery,
                    novarocks_physical_plan::DeliveryRequirement::DemandDriven
                );
                assert_eq!(gather.merge_keys.is_some(), k > 0);
                assert_eq!(
                    window.kind,
                    NodeKind::Limit {
                        limit: Some(k as u64),
                        offset: 3,
                        phase: if k > 0 {
                            LimitPhase::OrderedFinal
                        } else {
                            LimitPhase::Single
                        }
                    }
                );
            } else {
                assert_eq!(
                    gather.delivery,
                    novarocks_physical_plan::DeliveryRequirement::MustDrain
                );
                assert!(gather.merge_keys.is_none());
                assert!(
                    matches!(window.kind, NodeKind::TopN{ phase: ContractTopNPhase::Final | ContractTopNPhase::Single, limit, offset:3,..} if limit == k as u64)
                );
                assert!(
                    stage
                        .nodes()
                        .values()
                        .all(|node| !matches!(node.kind, NodeKind::Limit { .. }))
                );
            }
        }
    }
}

#[test]
fn ordinary_writer_does_not_require_the_hash_layout_of_a_grouped_source() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use crate::planner::physical::{AggregateOutputLayout, HashSource, PhysicalHashAggregateNode};

    let key = column(1, "order_id", DataType::Int64, false);
    let shuffled = redistribute(
        values(vec![key.clone()], vec![vec![literal_int(7)]; 2]),
        RedistributeMode::Hash {
            cols: vec![key.column_id],
            source: HashSource::ShuffleAgg,
        },
    );
    let source = PhysicalPlanNode {
        kind: PhysicalPlanKind::HashAggregate(Box::new(PhysicalHashAggregateNode {
            mode: AggMode::Single,
            group_by: vec![column_ref(&key)],
            aggregates: Vec::new(),
            state_inputs: Vec::new(),
            output_layout: AggregateOutputLayout::new(vec![key.clone()], Vec::new()),
            output_columns: vec![key.clone()],
            topn_runtime_filter_builds: Vec::new(),
        })),
        children: vec![shuffled],
        output_columns: vec![key],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let finished = lower_final_physical_write_plan(
        &source,
        version(),
        dop(),
        FinalWriteLowering {
            reads: None,
            write: simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal),
            write_target_ordinal: ordinal,
            auxiliary: &WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap(),
            targets: FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap(),
        },
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap()
    .finish_observed(&control)
    .unwrap();
    let (fragment, writer, target) = finished
        .plan()
        .fragments()
        .values()
        .find_map(|fragment| {
            let root = &fragment.nodes()[&fragment.root()];
            match &root.kind {
                NodeKind::TableWriter { target } => Some((fragment, root, target)),
                _ => None,
            }
        })
        .unwrap();
    let input = &fragment.nodes()[&writer.inputs[0]];
    assert!(matches!(input.kind, NodeKind::Aggregate { .. }));
    assert!(matches!(
        input.output_properties.distribution,
        Distribution::Hash { .. }
    ));
    assert_eq!(target.required_distribution, Distribution::Unconstrained);
    assert_eq!(
        writer.required_inputs.as_ref(),
        &[PhysicalProperties {
            local: novarocks_physical_plan::LocalLayout::Unknown,
            distribution: Distribution::Unconstrained,
            row_multiplicity: RowMultiplicity::SingleCopy,
            ordering: Box::default(),
        }]
    );
}

#[test]
fn ordinary_write_preserves_repeated_source_output_occurrences() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::contract::test_support::repeated_source_sql_write_plan_input;

    let source = values(
        vec![column(1, "order_id", DataType::Int64, false)],
        vec![vec![literal_int(7)]],
    );
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
    let plan = lower_final_physical_write_plan(
        &source,
        version(),
        dop(),
        FinalWriteLowering {
            reads: None,
            write: repeated_source_sql_write_plan_input(),
            write_target_ordinal: ordinal,
            auxiliary: &auxiliary,
            targets: FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap(),
        },
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap()
    .finish_observed(&crate::compiler::SqlCompileControl::unbounded())
    .unwrap()
    .plan()
    .clone();
    let target = plan
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .find_map(|node| match &node.kind {
            NodeKind::TableWriter { target } => Some(target),
            _ => None,
        })
        .unwrap();

    assert_eq!(target.input.len(), 2);
    assert_eq!(target.input[0], target.input[1]);
    assert_eq!(target.target_fields[0].input, target.target_fields[1].input);
    assert_ne!(
        target.target_fields[0].projected,
        target.target_fields[1].projected
    );
    for field in &target.target_fields {
        assert_ne!(field.projected, field.input);
        let value = plan
            .fragments()
            .values()
            .find_map(|fragment| {
                fragment.values().get(&field.projected).filter(|value| {
                    matches!(
                        value.origin,
                        ValueOrigin::WriterDerived {
                            kind: WriterDerivedKind::ProjectedInput,
                            ..
                        }
                    )
                })
            })
            .expect("each field owns its distinct projected declaration");
        assert_eq!(value.ty, field.ty);
    }
}

#[test]
fn ordinary_write_preserves_two_phase_auxiliary_statistics_contract() {
    use crate::planner::distributed::write::auxiliary::{
        WriterStatisticsTargetInput, plan_writer_statistics,
    };
    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use novarocks_connector_api::connector::{
        StatisticsArtifactIdentity, StatisticsRequiredAggregation,
    };
    use novarocks_connector_types::StatisticsScanColumn;
    use novarocks_functions::{AggregateOverloadMetadata, FunctionVisibility};

    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let input_schema = arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new(
        "order_id",
        DataType::Int64,
        false,
    )]);
    let requirement = StatisticsRequiredAggregation::try_new(
        StatisticsScanColumn::try_new(
            0,
            "order_id",
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        )
        .unwrap(),
        "$test_writer_stat",
        StatisticsArtifactIdentity::try_new(vec![1], "test-writer-stat-v1").unwrap(),
    )
    .unwrap();
    let functions = crate::functions::test_exact_aggregate_catalog(
        "$test_writer_stat",
        FunctionVisibility::Hidden,
        [AggregateOverloadMetadata::try_new(
            "test/writer-stat/i64/v1",
            [DataType::Int64],
            DataType::Binary,
            DataType::Binary,
            "test/writer-stat-state/v1",
        )
        .unwrap()],
    );
    let declared_input =
        simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
    let auxiliary = plan_writer_statistics(
        &[WriterStatisticsTargetInput {
            target: ordinal,
            input_schema: &input_schema,
            input_columns: &declared_input.contract.input_columns,
            requirements: &[requirement],
        }],
        &functions,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let input = column(1, "order_id", DataType::Int64, false);
    let source = values(vec![input], vec![vec![literal_int(7)]]);
    use super::super::original_emission_test_observer::{
        OriginalEmissionObserver, OriginalEmissionView, lower_write_with_original_emission_observer,
    };
    struct StatisticsEmission {
        calls: usize,
    }
    impl OriginalEmissionObserver for StatisticsEmission {
        fn observe(
            &mut self,
            view: OriginalEmissionView<'_>,
            _work: &mut CompileCheckpoints<'_>,
        ) -> Result<(), ContractLoweringError> {
            self.calls += 1;
            let finish = view
                .fragments()
                .values()
                .flat_map(|fragment| fragment.construction_nodes().map(|(_, node)| node))
                .find_map(|node| match &node.kind {
                    NodeKind::TableFinish(finish) => Some(finish),
                    _ => None,
                })
                .unwrap();
            assert_eq!(finish.final_aggregates.len(), 1);
            assert_eq!(finish.statistics_targets.len(), 1);
            assert_eq!(finish.statistics_targets[0].write_target_ordinal.get(), 0);
            assert_eq!(
                finish.statistics_targets[0].final_outputs.as_ref(),
                &[finish.final_aggregates[0].output]
            );
            assert_eq!(finish.output_schema.fields.len(), 9);
            assert_eq!(finish.output_schema.fields[8].name.as_ref(), "statistics_0");
            Ok(())
        }
    }
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut observer = StatisticsEmission { calls: 0 };
    let result = lower_write_with_original_emission_observer(
        &source,
        version(),
        dop(),
        FinalWriteLowering {
            reads: None,
            write: declared_input,
            write_target_ordinal: ordinal,
            auxiliary: &auxiliary,
            targets: FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap(),
        },
        crate::compiler::SqlFunctionCatalog::snapshot(&functions),
        crate::constant::test_constant_policy(),
        &control,
        &mut observer,
    );
    assert_eq!(observer.calls, 1);
    assert!(matches!(result, Err(ContractLoweringError::FunctionBinding(
        novarocks_functions::FunctionBindingError::UnavailableImplementation(ref overload)
    )) if overload.as_str() == "test/writer-stat/i64/v1"));
}
