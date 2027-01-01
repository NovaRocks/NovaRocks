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
use super::fixtures::{column_ref, partition_affinity};
use crate::planner::physical::DistributedChangeEventExpandNode;
use novarocks_physical_plan::{NodeKind, ValueOrigin};

#[test]
fn change_stream_aggregates_two_position_routes_before_the_singleton_writer() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::change_stream::ChangeStreamWriteRouteSpec;
    use crate::planner::distributed::write::contract::{
        SqlWriteSinkContract, SqlWriteSinkMode, SqlWriteTargetField,
        test_support::simple_sql_write_plan_input,
    };
    use crate::planner::physical::{DistributedChangeEventOutputExpr, DistributedChangeEventSpec};
    use novarocks_catalog_types::schema::ColumnDef;
    use novarocks_connector_api::connector::ConnectorMutationRouteInput;
    use novarocks_connector_api::connector::write_stack::{
        ConnectorMutationContributionGroup, ConnectorWriteColocation,
        ConnectorWriteLayoutPreference, ConnectorWriteRouteFacts, ConnectorWriteRouteRequirements,
    };
    use novarocks_connector_types::ConnectorMutationContributionGroupId;
    use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteRouteId};
    use novarocks_connector_types::{
        ConnectorWriteFieldBinding, ConnectorWriteFieldToken, ConnectorWriteInputShape,
    };
    use novarocks_physical_plan::{ExchangePayloadContract, OutputRole, StagePlacementPolicy};

    let partition = DataType::Struct(arrow::datatypes::Fields::empty());
    let layout = [
        ("_file", DataType::Utf8, false),
        ("_pos", DataType::Int64, false),
        ("_spec_id", DataType::Int32, false),
        ("_partition", partition, true),
    ];
    let token = |ordinal| ConnectorWriteFieldToken::from_bytes([ordinal; 32]);
    let raw_fields = layout
        .iter()
        .enumerate()
        .map(|(i, (name, ty, nullable))| {
            ConnectorWriteFieldBinding::try_new_typed(
                token(i as u8 + 1),
                arrow::datatypes::Field::new(*name, ty.clone(), *nullable),
                ValueType::new(ty.clone(), *nullable),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let raw = ConnectorWriteInputShape::PositionDelete {
        identity_fields: raw_fields[..2].to_vec(),
        partition_source_fields: raw_fields[2..].to_vec(),
    };
    let members = [
        ConnectorRowMutationEffect::Delete,
        ConnectorRowMutationEffect::Replace,
    ]
    .into_iter()
    .enumerate()
    .map(|(i, effect)| {
        ConnectorWriteRouteFacts::try_new(
            ConnectorWriteRouteId::from_bytes([i as u8 + 1; 32]),
            vec![effect],
            raw_fields
                .iter()
                .enumerate()
                .map(|(i, field)| ConnectorMutationRouteInput::new(field.token(), i as u32))
                .collect(),
            ConnectorWriteRouteRequirements {
                colocation: ConnectorWriteColocation::ByKey(vec![raw_fields[0].token()]),
                layout: ConnectorWriteLayoutPreference::None,
            },
        )
        .unwrap()
    })
    .collect::<Vec<_>>();
    let group = ConnectorMutationContributionGroup::try_new(
        ConnectorMutationContributionGroupId::from_bytes([21; 32]),
        raw,
        raw_fields[0].token(),
        members,
    )
    .unwrap();

    let shard_columns = [layout[0].clone(), layout[2].clone(), layout[3].clone()]
        .into_iter()
        .chain([
            ("driver", DataType::Int64, false),
            ("high32", DataType::Int32, false),
            ("container", DataType::Int32, false),
            ("index", DataType::Int64, false),
            ("count", DataType::Int64, false),
            ("bitmap", DataType::Binary, false),
        ])
        .map(|(name, ty, nullable)| {
            ColumnDef::from_value_type(name.into(), ValueType::new(ty, nullable), None).unwrap()
        })
        .collect::<Vec<_>>();
    let mut sink = simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
    let mut target = sink.contract.target;
    target.fields = shard_columns
        .iter()
        .enumerate()
        .map(|(i, column)| SqlWriteTargetField {
            storage_type: None,
            token: token(i as u8 + 11),
            column: column.clone(),
            is_hidden: false,
        })
        .collect();
    sink.contract =
        SqlWriteSinkContract::try_new(SqlWriteSinkMode::DeletionVectors, target, shard_columns)
            .unwrap();
    let group_id = group.id();
    sink.position_materialization = Some(Arc::new(group.clone()));
    let data_ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let ordinal = WriteTargetOrdinal::try_new(1).unwrap();
    let direct = ChangeStreamWriteRouteSpec {
        route_id: ConnectorWriteRouteId::from_bytes([3; 32]),
        write_target_ordinal: data_ordinal,
        accepted_effects: vec![ConnectorRowMutationEffect::Insert],
        input_ordinals: vec![ConnectorMutationRouteInput::new(token(1), 4)],
        requirements: ConnectorWriteRouteRequirements {
            colocation: ConnectorWriteColocation::None,
            layout: ConnectorWriteLayoutPreference::None,
        },
        sink: simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal),
    };
    let routes = std::iter::once(direct)
        .chain(
            group
                .routes()
                .iter()
                .map(|route| ChangeStreamWriteRouteSpec {
                    route_id: route.route_id(),
                    write_target_ordinal: ordinal,
                    accepted_effects: route.accepted_effects().to_vec(),
                    input_ordinals: route.input_ordinals().to_vec(),
                    requirements: route.requirements().clone(),
                    sink: sink.clone(),
                }),
        )
        .collect();

    let inputs = layout
        .iter()
        .enumerate()
        .map(|(i, (name, ty, nullable))| column(i as u32 + 1, name, ty.clone(), *nullable))
        .collect::<Vec<_>>();
    let output = layout
        .iter()
        .enumerate()
        .map(|(i, (name, ty, _))| column(i as u32 + 5, name, ty.clone(), true))
        .collect::<Vec<_>>();
    let data = column(9, "order_id", DataType::Int64, false);
    let effect = column(10, "effect", DataType::Int8, false);
    let output_columns = output
        .iter()
        .cloned()
        .chain([data.clone(), effect.clone()])
        .collect::<Vec<_>>();
    let expanded = PhysicalPlanNode {
        kind: PhysicalPlanKind::ChangeEventExpand(DistributedChangeEventExpandNode {
            events: [
                ConnectorRowMutationEffect::Insert,
                ConnectorRowMutationEffect::Replace,
                ConnectorRowMutationEffect::Delete,
            ]
            .into_iter()
            .map(|effect| DistributedChangeEventSpec {
                predicate: None,
                effect,
                assignments: output
                    .iter()
                    .zip(&inputs)
                    .map(|(out, input)| DistributedChangeEventOutputExpr {
                        write_input: None,
                        output_column_id: out.column_id,
                        expr: (effect != ConnectorRowMutationEffect::Insert)
                            .then(|| column_ref(input)),
                    })
                    .chain([DistributedChangeEventOutputExpr {
                        write_input: None,
                        output_column_id: data.column_id,
                        expr: Some(column_ref(&inputs[1])),
                    }])
                    .collect(),
            })
            .collect(),
            output_columns: output_columns.clone(),
            effect_column_id: effect.column_id,
        }),
        children: vec![values(inputs, Vec::new())],
        output_columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let control = crate::compiler::SqlCompileControl::unbounded();
    let auxiliary = WriterAuxiliaryPlan::without_requirements([data_ordinal, ordinal]).unwrap();
    let targets = FinalizedWriteTargetSet::try_new([
        (data_ordinal, write_handle()),
        (ordinal, write_handle()),
    ])
    .unwrap();
    let plan = lower_final_change_stream_write_plan(
        &expanded,
        version(),
        dop(),
        FinalChangeStreamWriteLowering {
            input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
            reads: None,
            dag: ChangeStreamWriteDagSpec::for_test(5, routes),
            auxiliary: &auxiliary,
            targets,
        },
        crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
        installation.clone(),
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap()
    .finish_with_dependency_observer_observed(&control)
    .unwrap();
    let plan = plan.plan();
    assert_eq!(plan.fragments().len(), 5);
    let shard_edge = plan
        .edges()
        .values()
        .find(|edge| {
            edge.role
                == (OutputRole::PositionShards {
                    group: group_id,
                    target: ordinal,
                })
        })
        .unwrap();
    let aggregate = &plan.fragments()[&shard_edge.source.fragment];
    let writer = &plan.fragments()[&shard_edge.destination.fragment];
    let node = &aggregate.nodes()[&aggregate.root()];
    let NodeKind::PositionShard(spec) = &node.kind else {
        panic!("position shard stream must originate at the aggregate");
    };
    assert_eq!(
        spec.output.columns().as_slice(),
        shard_edge.source.projection.as_ref()
    );
    assert_eq!(spec.inputs.len(), 2);
    let Distribution::Hash { scheme, .. } = &node.output_properties.distribution else {
        panic!("position aggregate must retain file hash ownership");
    };
    let contribution_edges = plan
        .edges()
        .values()
        .filter(|edge| {
            edge.kind == EdgeKind::ChangeStreamRouter && edge.destination.fragment == aggregate.id()
        })
        .collect::<Vec<_>>();
    assert_eq!(contribution_edges.len(), 2);
    assert_ne!(
        contribution_edges[0].destination.node,
        contribution_edges[1].destination.node
    );
    for edge in &contribution_edges {
        assert_eq!(edge.destination.fragment, aggregate.id());
        assert!(
            matches!(&edge.partitioning.destination, Distribution::Hash {scheme: raw, ..}
            if raw == scheme)
        );
        assert!(
            aggregate.values()[&edge.destination.receive_mapping[0].1]
                .ty
                .nullable()
        );
    }
    assert!(aggregate.summaries().is_empty());
    assert_eq!(writer.dop_domain().min, 1);
    assert_eq!(writer.dop_domain().max, 1);
    assert_eq!(writer.stage_placement(), &StagePlacementPolicy::Singleton);
    let writer_root = &writer.nodes()[&writer.root()];
    assert_eq!(writer_root.inputs.as_ref(), [shard_edge.destination.node]);
    assert!(matches!(&writer_root.kind, NodeKind::TableWriter {target}
        if target.write_target_ordinal == ordinal));
    let cuts = novarocks_physical_plan::fragment_cuts(plan, writer.id()).unwrap();
    assert!(
        matches!(cuts.inbound[0].payload, ExchangePayloadContract::PositionShards {group, target}
        if group == group_id && target == ordinal)
    );
    assert_eq!(
        cuts.inbound[0].order,
        novarocks_physical_plan::ExchangeInputOrder::OrderedPerStream
    );
    let aggregate_cuts = novarocks_physical_plan::fragment_cuts(plan, aggregate.id()).unwrap();
    assert!(
        aggregate_cuts
            .inbound
            .iter()
            .all(|cut| { cut.order == novarocks_physical_plan::ExchangeInputOrder::Unordered })
    );
    let completed = crate::planning::dml::completed_change_stream_writer_routes(plan).unwrap();
    assert_eq!(completed.len(), 3);
    assert!(completed.iter().skip(1).all(|route| {
        route.write_target_ordinal == ordinal && route.writer_fragment_id == writer.id()
    }));

    let router = &plan.fragments()[&contribution_edges[0].source.fragment];
    let mut cuts = novarocks_physical_plan::fragment_cuts(plan, router.id()).unwrap();
    let cut = cuts
        .outbound
        .iter_mut()
        .find(|cut| cut.edge == contribution_edges[1].id)
        .unwrap();
    let ExchangePayloadContract::PositionContribution { group, .. } = &mut cut.payload else {
        panic!("router must expose the contribution group's cut");
    };
    *group = ConnectorMutationContributionGroupId::from_bytes([22; 32]);
    let errors = novarocks_physical_plan::validate_fragment(router, &cuts).unwrap_err();
    assert!(errors.errors().iter().any(|error| {
        error
            .message()
            .contains("repeated router target requires one position contribution group")
    }));
}

#[test]
fn change_stream_lowers_router_routes_to_exact_writers_and_one_finish() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::change_stream::ChangeStreamWriteRouteSpec;
    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use crate::planner::physical::{DistributedChangeEventOutputExpr, DistributedChangeEventSpec};
    use novarocks_connector_api::connector::ConnectorMutationRouteInput;
    use novarocks_connector_types::ConnectorWriteFieldToken;
    use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteRouteId};

    let input = column(1, "order_id", DataType::Int64, false);
    let data = column(2, "order_id", DataType::Int64, false);
    let effect = column(3, "effect", DataType::Int8, false);
    let expanded = PhysicalPlanNode {
        kind: PhysicalPlanKind::ChangeEventExpand(DistributedChangeEventExpandNode {
            events: [
                ConnectorRowMutationEffect::Insert,
                ConnectorRowMutationEffect::Replace,
                ConnectorRowMutationEffect::Delete,
            ]
            .into_iter()
            .map(|effect| DistributedChangeEventSpec {
                predicate: None,
                effect,
                assignments: vec![DistributedChangeEventOutputExpr {
                    write_input: None,
                    output_column_id: data.column_id,
                    expr: Some(column_ref(&input)),
                }],
            })
            .collect(),
            output_columns: vec![data.clone(), effect.clone()],
            effect_column_id: effect.column_id,
        }),
        children: vec![values(vec![input], vec![vec![literal_int(7)]])],
        output_columns: vec![data, effect],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let ordinals = [
        WriteTargetOrdinal::try_new(0).unwrap(),
        WriteTargetOrdinal::try_new(1).unwrap(),
    ];
    let token = ConnectorWriteFieldToken::from_bytes([1; 32]);
    for first_route_singleton in [false, true] {
        let routes = ordinals
            .iter()
            .enumerate()
            .map(|(index, ordinal)| {
                ChangeStreamWriteRouteSpec {
        requirements: novarocks_connector_api::connector::write_stack::ConnectorWriteRouteRequirements {
            colocation: if index == 0 && first_route_singleton {
                novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::Singleton
            } else if index == 0 {
                novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::None
            } else {
                novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::ByKey(vec![token])
            },
            layout: if index == 0 && !first_route_singleton {
                partition_affinity()
            } else {
                ConnectorWriteLayoutPreference::ClusterBy(vec![token])
            },
        },
            route_id: ConnectorWriteRouteId::from_bytes([index as u8 + 1; 32]),
            write_target_ordinal: *ordinal,
            accepted_effects: if index == 0 {
                vec![ConnectorRowMutationEffect::Insert, ConnectorRowMutationEffect::Replace]
            } else {
                vec![ConnectorRowMutationEffect::Replace, ConnectorRowMutationEffect::Delete]
            },
            input_ordinals: vec![ConnectorMutationRouteInput::new(token, 0)],


            sink: simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal),
        }
            })
            .collect();
        let auxiliary = WriterAuxiliaryPlan::without_requirements(ordinals).unwrap();
        let targets = FinalizedWriteTargetSet::try_new([
            (ordinals[0], write_handle()),
            (ordinals[1], write_handle()),
        ])
        .unwrap();
        let plan = lower_final_change_stream_write_plan(
            &expanded,
            version(),
            dop(),
            FinalChangeStreamWriteLowering {
                input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
                reads: None,
                dag: ChangeStreamWriteDagSpec::for_test(1, routes),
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

        assert_eq!(plan.fragments().len(), 4);
        let control = crate::compiler::SqlCompileControl::unbounded();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
        let mut graph = super::super::super::wait_graph::WaitGraph::build_observed(
            plan.fragments(),
            plan.edges(),
            &[],
            &mut work,
        )
        .unwrap();
        assert!(graph.resolve_observed(&mut work).unwrap().is_acyclic());
        work.finish().unwrap();
        let (router_fragment, summary) = plan
            .fragments()
            .values()
            .find_map(|fragment| match fragment.sink() {
                FragmentSink::Router { .. } => fragment
                    .summaries()
                    .iter()
                    .find(|summary| {
                        summary.kind() == novarocks_physical_plan::SummaryKind::WriteCounts
                    })
                    .map(|summary| (fragment, summary)),
                _ => None,
            })
            .unwrap();
        let summary_edge = &plan.edges()[&summary.edge];
        assert_eq!(
            summary_edge.role,
            novarocks_physical_plan::OutputRole::Summary(
                novarocks_physical_plan::SummaryKind::WriteCounts
            )
        );
        assert_eq!(
            summary_edge.source.port,
            novarocks_physical_plan::FragmentOutputPort::Summary(
                novarocks_physical_plan::SummaryKind::WriteCounts
            )
        );
        assert_eq!(
            summary_edge.delivery,
            novarocks_physical_plan::DeliveryRequirement::MustDrain
        );
        assert_eq!(
            summary_edge.source.projection.as_ref(),
            summary.columns.values()
        );
        for (value, expected_field) in summary.columns.values().iter().copied().zip([
            novarocks_physical_plan::SummaryField::Inserted,
            novarocks_physical_plan::SummaryField::Replaced,
            novarocks_physical_plan::SummaryField::Deleted,
        ]) {
            let definition = &router_fragment.values()[&value];
            assert_eq!(
                definition.origin,
                ValueOrigin::Summary {
                    field: expected_field
                }
            );
            assert_eq!(definition.ty.data_type(), &DataType::Int64);
            assert!(!definition.ty.nullable());
            assert!(
                plan.edges()
                    .values()
                    .filter(|edge| edge.kind == EdgeKind::ChangeStreamRouter)
                    .all(|edge| !edge.source.projection.contains(&value))
            );
        }
        let (finish_fragment, finish_node, finish) = plan
            .fragments()
            .values()
            .find_map(|fragment| {
                fragment.nodes().values().find_map(|node| match &node.kind {
                    NodeKind::TableFinish(spec) => Some((fragment, node, spec)),
                    _ => None,
                })
            })
            .unwrap();
        assert_eq!(
            finish.count_mode,
            novarocks_physical_plan::FinishCountMode::LogicalChanges
        );
        assert_eq!(finish_node.inputs.len(), 2);
        assert_ne!(
            Some(finish.inputs.writer_results),
            finish.inputs.summaries.write_counts
        );
        assert_eq!(
            finish_fragment.stage_placement(),
            &novarocks_physical_plan::StagePlacementPolicy::Singleton
        );
        for edge in plan
            .edges()
            .values()
            .filter(|edge| edge.kind == EdgeKind::ChangeStreamRouter)
        {
            let singleton = first_route_singleton
                && matches!(edge.role,
            novarocks_physical_plan::OutputRole::ConnectorRoute { target } if target.get() == 0);
            if singleton {
                assert_eq!(edge.partitioning.source, Distribution::Singleton);
                assert_eq!(edge.partitioning.destination, Distribution::Singleton);
            } else {
                assert!(matches!(
                    edge.partitioning.source,
                    Distribution::Hash { .. }
                ));
                assert!(matches!(
                    edge.partitioning.destination,
                    Distribution::Hash { .. }
                ));
            }
            let data = matches!(edge.role,
                novarocks_physical_plan::OutputRole::ConnectorRoute { target } if target.get() == 0);
            assert_eq!(
                edge.partitioning.routing_only.len(),
                usize::from(data && !singleton)
            );
            if data && !singleton {
                assert!(matches!(
                    router_fragment.nodes()[&router_fragment.root()].kind,
                    NodeKind::WriteLayoutKey { .. }
                ));
            }
            let expected_placement = if singleton {
                novarocks_physical_plan::StagePlacementPolicy::Singleton
            } else {
                novarocks_physical_plan::StagePlacementPolicy::Spread {
                    max_instances: None,
                }
            };
            assert_eq!(
                plan.fragments()[&edge.destination.fragment].stage_placement(),
                &expected_placement
            );
            let writer_fragment = &plan.fragments()[&edge.destination.fragment];
            let writer = writer_fragment
                .nodes()
                .values()
                .find(|node| matches!(node.kind, NodeKind::TableWriter { .. }))
                .unwrap();
            assert_eq!(
                writer.inputs.as_ref(),
                &[edge.destination.node],
                "ClusterBy is a layout preference and does not insert a global sort"
            );
        }
        assert_eq!(
            plan.edges()
                .values()
                .filter(|edge| edge.kind == EdgeKind::ChangeStreamRouter)
                .count(),
            2
        );
        assert_eq!(
            plan.fragments()
                .values()
                .filter(|fragment| fragment
                    .nodes()
                    .values()
                    .any(|node| matches!(node.kind, NodeKind::TableWriter { .. })))
                .count(),
            2
        );
        assert_eq!(
            plan.fragments()
                .values()
                .flat_map(|fragment| fragment.nodes().values())
                .filter(|node| matches!(node.kind, NodeKind::TableFinish(_)))
                .count(),
            1
        );
        // From the finish through the writers it reads. The first writer brings
        // the router along, whose summary is read last and has a number by then.
        let numbers = crate::compiler::FragmentNumbers::new(
            &plan,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
        let writers = plan
            .edges()
            .values()
            .filter(|edge| edge.role == novarocks_physical_plan::OutputRole::WriterResults)
            .map(|edge| edge.source.fragment)
            .collect::<Vec<_>>();
        assert_eq!(
            numbers.fragments(),
            [
                summary_edge.destination.fragment,
                writers[0],
                router_fragment.id(),
                writers[1],
            ]
        );
        let explain = crate::explain::completed_tree::render_completed_plan_tree(
            &plan,
            crate::explain::ExplainLevel::Verbose,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap()
        .join("\n");
        for expected in [
            "ROLE: summary(write-counts: inserted, replaced, deleted)",
            "ROLE: connector-route(target=0)",
            "ROLE: connector-route(target=1)",
            "ROLE: writer-results(physical-received-rows, commit-fragments)",
            "count mode: logical-changes",
            "STAGE PLACEMENT: spread(max-instances=eligible-backends)",
            "DRIVER DOMAIN:",
        ] {
            assert!(
                explain.contains(expected),
                "missing `{expected}`: {explain}"
            );
        }
    }
}

#[test]
fn change_stream_preserves_licensed_value_until_direct_writer_assignment() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::change_stream::ChangeStreamWriteRouteSpec;
    use crate::planner::distributed::write::contract::test_support::simple_sql_write_plan_input;
    use crate::planner::physical::{DistributedChangeEventOutputExpr, DistributedChangeEventSpec};
    use novarocks_catalog_types::schema::ColumnDef;
    use novarocks_connector_api::connector::ConnectorMutationRouteInput;
    use novarocks_connector_api::connector::write_stack::{
        ConnectorWriteColocation, ConnectorWriteRouteRequirements,
    };
    use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteRouteId};

    let input = column(1, "state", DataType::FixedSizeBinary(16), true);
    let data = column(2, "state", DataType::FixedSizeBinary(16), true);
    let effect = column(3, "effect", DataType::Int8, false);
    let expanded = PhysicalPlanNode {
        kind: PhysicalPlanKind::ChangeEventExpand(DistributedChangeEventExpandNode {
            events: vec![DistributedChangeEventSpec {
                predicate: None,
                effect: ConnectorRowMutationEffect::Insert,
                assignments: vec![DistributedChangeEventOutputExpr {
                    write_input: None,
                    output_column_id: data.column_id,
                    expr: Some(column_ref(&input)),
                }],
            }],
            output_columns: vec![data.clone(), effect.clone()],
            effect_column_id: effect.column_id,
        }),
        children: vec![values(vec![input], Vec::new())],
        output_columns: vec![data.clone(), effect],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let requirement = ValueType::new(DataType::Binary, false);
    let storage = ValueType::new(DataType::FixedSizeBinary(16), false);
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
    let control = crate::compiler::SqlCompileControl::unbounded();
    let lower = |storage_type| {
        let mut sink = simple_sql_write_plan_input(ConnectorWriteInputBinding::RootOutputByOrdinal);
        let column = ColumnDef::from_value_type("state".into(), requirement.clone(), None).unwrap();
        sink.contract.input_columns[0] = column.clone();
        let target = &mut sink.contract.target.fields[0];
        target.column = column;
        target.storage_type = storage_type;
        let route = ChangeStreamWriteRouteSpec {
            route_id: ConnectorWriteRouteId::from_bytes([1; 32]),
            write_target_ordinal: ordinal,
            accepted_effects: vec![ConnectorRowMutationEffect::Insert],
            input_ordinals: vec![ConnectorMutationRouteInput::new(target.token, 0)],
            requirements: ConnectorWriteRouteRequirements {
                colocation: ConnectorWriteColocation::None,
                layout: ConnectorWriteLayoutPreference::None,
            },
            sink,
        };
        lower_final_change_stream_write_plan(
            &expanded,
            version(),
            dop(),
            FinalChangeStreamWriteLowering {
                input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
                reads: None,
                dag: ChangeStreamWriteDagSpec::for_test(1, vec![route]),
                auxiliary: &auxiliary,
                targets: FinalizedWriteTargetSet::try_new([(ordinal, write_handle())]).unwrap(),
            },
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &control,
        )
    };

    let rejected = lower(None).err().unwrap();
    assert!(rejected.to_string().contains("change-stream route input 0"));
    let completed = lower(Some(storage.clone()))
        .unwrap()
        .finish_observed(&control)
        .unwrap();
    let plan = completed.plan();
    let edge = plan
        .edges()
        .values()
        .find(|edge| edge.kind == EdgeKind::ChangeStreamRouter)
        .unwrap();
    let source = &plan.fragments()[&edge.source.fragment];
    assert_eq!(
        source.values()[&edge.source.projection[0]].ty,
        data.value_type
    );
    let destination = &plan.fragments()[&edge.destination.fragment];
    let writer = &destination.nodes()[&destination.root()];
    assert_eq!(writer.inputs.as_ref(), &[edge.destination.node]);
    let NodeKind::TableWriter { target } = &writer.kind else {
        panic!("direct route must feed its table writer");
    };
    let field = &target.target_fields[0];
    assert_eq!(edge.destination.receive_mapping[0].1, field.input);
    assert_eq!(destination.values()[&field.input].ty, data.value_type);
    assert_eq!(field.ty, requirement);
    assert_eq!(destination.values()[&field.projected].ty, requirement);
    assert_eq!(field.storage_type.as_ref(), Some(&storage));
}

#[test]
fn change_stream_preserves_independent_repeated_target_occurrences() {
    let installation = installation![Identity];

    use crate::planner::distributed::write::change_stream::ChangeStreamWriteRouteSpec;
    use crate::planner::distributed::write::contract::test_support::repeated_source_sql_write_plan_input;
    use crate::planner::physical::{DistributedChangeEventOutputExpr, DistributedChangeEventSpec};
    use novarocks_connector_api::connector::ConnectorMutationRouteInput;
    use novarocks_connector_types::ConnectorWriteFieldToken;
    use novarocks_connector_types::{ConnectorRowMutationEffect, ConnectorWriteRouteId};

    let input = column(1, "order_id", DataType::Int64, false);
    let data = column(2, "order_id", DataType::Int64, false);
    let effect = column(3, "effect", DataType::Int8, false);
    let expanded = PhysicalPlanNode {
        kind: PhysicalPlanKind::ChangeEventExpand(DistributedChangeEventExpandNode {
            events: vec![DistributedChangeEventSpec {
                predicate: None,
                effect: ConnectorRowMutationEffect::Replace,
                assignments: vec![DistributedChangeEventOutputExpr {
                    write_input: None,
                    output_column_id: data.column_id,
                    expr: Some(column_ref(&input)),
                }],
            }],
            output_columns: vec![data.clone(), effect.clone()],
            effect_column_id: effect.column_id,
        }),
        children: vec![values(vec![input], vec![vec![literal_int(7)]])],
        output_columns: vec![data, effect],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let ordinal = WriteTargetOrdinal::try_new(0).unwrap();
    let route = ChangeStreamWriteRouteSpec {
        requirements: novarocks_connector_api::connector::write_stack::ConnectorWriteRouteRequirements {
            colocation: novarocks_connector_api::connector::write_stack::ConnectorWriteColocation::ByKey(
                vec![ConnectorWriteFieldToken::from_bytes([2; 32])],
            ),
            layout: novarocks_connector_api::connector::write_stack::ConnectorWriteLayoutPreference::None,
        },
        route_id: ConnectorWriteRouteId::from_bytes([1; 32]),
        write_target_ordinal: ordinal,
        accepted_effects: vec![ConnectorRowMutationEffect::Replace],
        input_ordinals: vec![
            ConnectorMutationRouteInput::new(ConnectorWriteFieldToken::from_bytes([1; 32]), 0),
            ConnectorMutationRouteInput::new(ConnectorWriteFieldToken::from_bytes([2; 32]), 0),
        ],

        sink: repeated_source_sql_write_plan_input(),
    };
    let auxiliary = WriterAuxiliaryPlan::without_requirements([ordinal]).unwrap();
    let plan = lower_final_change_stream_write_plan(
        &expanded,
        version(),
        dop(),
        FinalChangeStreamWriteLowering {
            input_completion: novarocks_physical_plan::FragmentInputCompletion::MayShortCircuit,
            reads: None,
            dag: ChangeStreamWriteDagSpec::for_test(1, vec![route]),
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
    let edge = plan
        .edges()
        .values()
        .find(|edge| edge.kind == EdgeKind::ChangeStreamRouter)
        .unwrap();
    let target = plan
        .fragments()
        .get(&edge.destination.fragment)
        .and_then(|fragment| fragment.nodes().get(&fragment.root()))
        .and_then(|node| match &node.kind {
            NodeKind::TableWriter { target } => Some(target),
            _ => None,
        })
        .unwrap();

    assert_eq!(
        plan.fragments()[&edge.destination.fragment].stage_placement(),
        &novarocks_physical_plan::StagePlacementPolicy::Spread {
            max_instances: None
        }
    );
    assert_eq!(edge.source.projection[0], edge.source.projection[1]);
    assert_ne!(
        edge.destination.receive_mapping[0].1,
        edge.destination.receive_mapping[1].1
    );
    assert_ne!(target.input[0], target.input[1]);
    let Distribution::Hash { scheme, .. } = &edge.partitioning.source else {
        panic!("expected required key hash")
    };
    assert_eq!(
        scheme.definition.algorithm,
        novarocks_scalar_types::PartitionHashAlgorithm::HierarchicalV1
    );
    assert_eq!(
        scheme.count.admissible.max,
        novarocks_physical_plan::MAX_PARTITION_COUNT
    );
}

#[test]
fn malformed_change_event_expand_fails_closed() {
    let installation = installation![Identity];

    let unsupported = PhysicalPlanNode {
        kind: PhysicalPlanKind::ChangeEventExpand(DistributedChangeEventExpandNode {
            events: Vec::new(),
            output_columns: Vec::new(),
            effect_column_id: ColumnId::new_for_test(1),
        }),
        children: Vec::new(),
        output_columns: Vec::new(),
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    assert!(
        lower_final_physical_plan(
            &unsupported,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        )
        .is_err()
    );
}
