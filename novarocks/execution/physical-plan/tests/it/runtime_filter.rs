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

use arrow_schema::DataType;

use novarocks_expression_types::ExprKind;
use novarocks_physical_plan::testkit::plan::{
    dop, literal_fragment, singleton, ty, unconstrained, version,
};
use novarocks_physical_plan::testkit::runtime_filter::{
    aggregate_topn_filter, indirect_aggregate_topn_filter, local_runtime_filter_cuts,
};
use novarocks_physical_plan::testkit::runtime_filter::{
    append_literal, append_literal_with_distribution, coverage, cross_fragment_scan_filter_plan,
    scan_filter,
};
use novarocks_physical_plan::testkit::unit_fixture::DefinitionFixture;
use novarocks_physical_plan::*;

fn finish_largeint_literal(
    value_type: ValueType,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> Result<Fragment, String> {
    let mut builder = FragmentBuilder::new(FragmentId::new(99));
    let node = builder
        .reserve_node_id()
        .map_err(|error| error.to_string())?;
    let expression = builder
        .define(
            node,
            (value_type.clone()).clone(),
            fixture_constants
                .try_largeint(i128::MIN, &(value_type.clone()))
                .map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
    let expression = builder.root_definition(
        node,
        expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::AllPorts,
    );
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::NodeOutput {
                node,
                output_ordinal: 0,
            },
        )
        .map_err(|error| error.to_string())?;
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::Values {
                rows: Box::from([Box::from([expression])]),
            },
        })
        .map_err(|error| error.to_string())?;
    novarocks_physical_plan::testkit::unit_fixture::seal_pure_unit(&mut builder, node);
    builder
        .finish_fixture_definition(
            node,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .map_err(|error| error.to_string())
}

/// A large-int literal must be carried as a large integer, and the carrier
/// may admit null even though the value never is: an exact value standing
/// where the statement admits null is sound, and is how a literal reaches a
/// position typed conservatively.
#[test]
fn largeint_literal_requires_a_largeint_carrier_that_may_admit_null() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let largeint = DataType::FixedSizeBinary(novarocks_scalar_types::LARGEINT_BYTE_WIDTH);
    for nullable in [false, true] {
        finish_largeint_literal(
            ValueType::try_with_logical_type(
                largeint.clone(),
                nullable,
                novarocks_scalar_types::ValueLogicalType::LargeInt,
            )
            .unwrap(),
            &mut fixture_constants,
        )
        .unwrap();
    }
    // The same physical width does not author the LARGEINT logical domain.
    let opaque = finish_largeint_literal(ty(largeint, false), &mut fixture_constants).unwrap_err();
    assert!(opaque.contains("LARGEINT factory requires exact logical LARGEINT type"));

    let wrong_type =
        finish_largeint_literal(ty(DataType::Int64, false), &mut fixture_constants).unwrap_err();
    assert!(wrong_type.contains("LARGEINT factory requires exact logical LARGEINT type"));
}

fn null_safe_join_filter(
    null_semantics: RuntimeFilterNullSemantics,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, RuntimeFilter, ValueId) {
    let fragment_id = FragmentId::new(100);
    let mut builder = FragmentBuilder::new(fragment_id);
    let (left_source, left_value) = append_literal(&mut builder, true, fixture_constants);
    let left = builder.reserve_node_id().unwrap();
    let left_identity = builder
        .define(left, ty(DataType::Int64, true), ExprKind::input(left_value))
        .unwrap();
    let left_identity = builder.root_definition(
        left,
        left_identity,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let other_expression = builder
        .define(
            left,
            (ty(DataType::Int64, true)).clone(),
            fixture_constants.null(&(ty(DataType::Int64, true))),
        )
        .unwrap();
    let other_expression = builder.root_definition(
        left,
        other_expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let other_left_value = builder
        .add_value(
            ty(DataType::Int64, true),
            ValueOrigin::Expr {
                node: left,
                root: other_expression,
            },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: left,
            inputs: Box::from([left_source]),
            required_inputs: Box::from([unconstrained()]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: left,
                columns: Box::from([left_value, other_left_value]),
            },
            kind: NodeKind::Project {
                expressions: Box::from([
                    (left_identity, left_value),
                    (other_expression, other_left_value),
                ]),
            },
        })
        .unwrap();
    let (right, right_value) = append_literal_with_distribution(
        &mut builder,
        true,
        Distribution::Broadcast,
        fixture_constants,
    );
    let join = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, true);
    let left_key = builder
        .define(join, value_type.clone(), ExprKind::input(left_value))
        .unwrap();
    let left_key = builder.root_definition(
        join,
        left_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let right_key = builder
        .define(join, value_type.clone(), ExprKind::input(right_value))
        .unwrap();
    let right_key = builder.root_definition(
        join,
        right_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: join,
            inputs: Box::from([left, right]),
            required_inputs: Box::from([
                unconstrained(),
                PhysicalProperties {
                    distribution: Distribution::Broadcast,
                    row_multiplicity: RowMultiplicity::Replicated,
                    ordering: Box::default(),
                },
            ]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Singleton,
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: join,
                columns: Box::from([left_value, right_value]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: true,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    let filter_id = RuntimeFilterId::new(100);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(1);
    let equality = RuntimeFilterEqualityWitnessId::new(1);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: value_type,
            null_semantics,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        availability_coverage: coverage([witness], true),
        terminal_coverage: coverage([witness], true),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: fragment_id,
            join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        reduction: RuntimeFilterReduction::SetUnion,
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([right_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::FinalDomainShard,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::FencedCommittedDomain,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([left_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter, other_left_value)
}

fn assert_runtime_filter_plan_accepted(
    fragment: Fragment,
    filter: RuntimeFilter,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    validate_fragment(&fragment, &cuts).unwrap();
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    novarocks_physical_plan::testkit::constant_fixture::publish_plan(builder, fixture_constants)
        .unwrap();
}

#[test]
fn aggregate_topn_runtime_filter_requires_a_positive_frozen_limit() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, filter) = aggregate_topn_filter();
    assert_runtime_filter_plan_accepted(fragment.clone(), filter.clone(), &mut fixture_constants);

    let mut invalid = filter;
    let RuntimeFilterProducerTarget::AggregateTopNKey { limit, .. } =
        &mut invalid.producers[0].target
    else {
        unreachable!();
    };
    *limit = 0;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        invalid,
        "runtime filter Aggregate TopN producer has a zero limit",
        &mut fixture_constants,
    );
}

#[test]
fn aggregate_topn_runtime_filter_requires_the_direct_parent_and_exact_ordering() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let expected =
        "runtime filter Aggregate TopN producer target does not match its exact group key";
    let (indirect, filter) = indirect_aggregate_topn_filter();
    assert_local_runtime_filter_rejected_at_both_boundaries(
        indirect,
        filter,
        expected,
        &mut constants,
    );

    let (fragment, original) = aggregate_topn_filter();
    for change in 0..6 {
        let mut filter = original.clone();
        let RuntimeFilterProducerTarget::AggregateTopNKey {
            group_key_ordinal,
            order_key_ordinal,
            direction,
            null_ordering,
            offset,
            phase,
            ..
        } = &mut filter.producers[0].target
        else {
            unreachable!()
        };
        match change {
            0 => *direction = SortDirection::Descending,
            1 => *null_ordering = NullOrdering::First,
            2 => *phase = TopNPhase::Partial,
            3 => *offset = 1,
            4 => *group_key_ordinal = 1,
            _ => *order_key_ordinal = 1,
        }
        assert_local_runtime_filter_rejected_at_both_boundaries(
            fragment.clone(),
            filter,
            expected,
            &mut constants,
        );
    }
}

#[test]
fn aggregate_topn_runtime_filter_consumer_requires_its_exact_producer_witness() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    let RuntimeFilterConsumerTarget::AggregateTopNScanField { producer } =
        &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    *producer = RuntimeFilterWitnessId::new(10_105);
    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "runtime filter Aggregate TopN consumer has no exact producer witness",
        &mut fixture_constants,
    );
}

#[test]
fn aggregate_topn_monotonic_updates_require_live_activation() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    filter.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::Batch,
        };

    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "monotonic runtime-filter consumer requires non-blocking live-update activation",
        &mut fixture_constants,
    );
}

#[test]
fn scan_filter_preserves_the_selected_connector_endpoint() {
    for (through_filter, through_project, through_join) in [
        (false, false, false),
        (true, false, false),
        (false, true, false),
        (true, true, false),
        (false, false, true),
    ] {
        let mut constants =
            novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
        let (fragment, filter, _) = scan_filter(
            through_filter,
            through_project,
            through_join,
            false,
            &mut constants,
        );
        let endpoint = &filter.consumers[0].endpoint;
        let NodeKind::Scan {
            connector_outputs, ..
        } = &fragment.nodes()[&endpoint.node].kind
        else {
            unreachable!();
        };
        assert_eq!(endpoint.values.as_ref(), [connector_outputs[0].1]);
        assert_runtime_filter_plan_accepted(fragment, filter, &mut constants);
    }
}

#[test]
fn scan_filter_rejects_a_missing_equality_key_or_foreign_apply_value() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, filter, _) = scan_filter(true, true, false, false, &mut constants);
    let mut missing = filter.clone();
    missing.equality_witnesses[0].key_ordinal = 1;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment.clone(),
        missing,
        "runtime filter equality witness does not prove a safe hash-join key direction",
        &mut constants,
    );
    let mut foreign = filter;
    foreign.consumers[0].endpoint.values = foreign.producers[0].endpoint.values.clone();
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        foreign,
        "runtime filter endpoint value is absent from its exact apply port",
        &mut constants,
    );
}

#[test]
fn cross_fragment_scan_filter_checks_the_local_endpoint_on_each_side() {
    let mut constants = novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (plan, source_id, destination_id) = cross_fragment_scan_filter_plan(&mut constants);
    for id in [source_id, destination_id] {
        let fragment = &plan.fragments()[&id];
        let mut cuts = fragment_cuts(&plan, id).unwrap();
        validate_fragment(fragment, &cuts).unwrap();
        let filter = &mut cuts.runtime_filters[0];
        if id == source_id {
            assert!(filter.producers.is_empty() && filter.equality_witnesses.is_empty());
            assert_eq!(filter.consumers[0].consumer.endpoint.fragment, id);
        } else {
            assert!(filter.consumers.is_empty());
            assert_eq!(filter.producers[0].endpoint.fragment, id);
        }
        let mut wrong_type = fragment_cuts(&plan, id).unwrap();
        wrong_type.runtime_filters[0].domain = RuntimeFilterDomain::Membership {
            ty: ValueType::new(DataType::Boolean, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        };
        let error = validate_fragment(fragment, &wrong_type).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("runtime filter endpoint type differs from its domain"),
            "{error}"
        );

        // The projected value exists on both sides of the stream. It is
        // neither the connector output nor the join's build input.
        let root = &fragment.nodes()[&fragment.root()];
        let (endpoint, projected) = if id == source_id {
            (
                &mut filter.consumers[0].consumer.endpoint,
                root.output.columns[0],
            )
        } else {
            (
                &mut filter.producers[0].endpoint,
                fragment.nodes()[&root.inputs[0]].output.columns[0],
            )
        };
        assert_ne!(endpoint.values[0], projected);
        endpoint.values[0] = projected;
        let error = validate_fragment(fragment, &cuts).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("runtime filter endpoint value is absent from its exact apply port"),
            "{error}"
        );
    }
}

#[test]
fn null_safe_join_membership_filter_preserves_null_matches_at_both_boundaries() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for null_semantics in [
        RuntimeFilterNullSemantics::NeverMatches,
        RuntimeFilterNullSemantics::NullSafeEqual,
    ] {
        let (fragment, filter, _) = null_safe_join_filter(null_semantics, &mut fixture_constants);
        let cuts = local_runtime_filter_cuts(&fragment, &filter);
        let standalone_result = validate_fragment(&fragment, &cuts);
        let mut builder = PlanBuilder::new(version());
        builder.add_fragment(fragment).unwrap();
        builder.add_runtime_filter(filter).unwrap();
        let plan_result = novarocks_physical_plan::testkit::constant_fixture::publish_plan(
            builder,
            &fixture_constants,
        );
        if null_semantics == RuntimeFilterNullSemantics::NeverMatches {
            for error in [standalone_result.unwrap_err(), plan_result.unwrap_err()] {
                assert!(error.to_string().contains(
                    "runtime filter equality witness does not prove a safe hash-join key direction"
                ));
            }
        } else {
            standalone_result.unwrap();
            let plan = plan_result.unwrap();
            let fragment_id = FragmentId::new(100);
            validate_fragment(
                &plan.fragments()[&fragment_id],
                &fragment_cuts(&plan, fragment_id).unwrap(),
            )
            .unwrap();
        }
    }
}

#[test]
fn runtime_filter_consumer_cannot_substitute_a_same_typed_non_key_value() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, non_key) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    filter.consumers[0].endpoint.values = Box::from([non_key]);

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter consumer target is not locally valid for its equality witness",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_consumer_requires_a_producer_for_its_exact_equality_witness() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    let mut second = filter.equality_witnesses[0];
    second.id = RuntimeFilterEqualityWitnessId::new(10_001);
    filter.equality_witnesses = Box::from([filter.equality_witnesses[0], second]);
    match &mut filter.consumers[0].target {
        RuntimeFilterConsumerTarget::JoinProbeKey { equality }
        | RuntimeFilterConsumerTarget::ScanField { equality } => *equality = second.id,
        RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
        | RuntimeFilterConsumerTarget::ContentDemandScanField { .. }
        | RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => {
            panic!("null-safe join fixture must use a join equality target")
        }
    }

    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "runtime filter consumer equality witness has no producer for the same join key",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_requires_a_consumer() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    filter.consumers = Box::default();
    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "runtime filter has no consumers",
        &mut fixture_constants,
    );
}

#[test]
fn plan_builder_rejects_a_repeated_runtime_filter_id() {
    let (_, filter) = aggregate_topn_filter();
    let mut builder = PlanBuilder::new(version());
    builder.add_runtime_filter(filter.clone()).unwrap();
    assert!(matches!(
        builder.add_runtime_filter(filter.clone()),
        Err(BuildError::DuplicateRuntimeFilter(id)) if id == filter.id
    ));
}

fn assert_local_runtime_filter_rejected_at_both_boundaries(
    fragment: Fragment,
    filter: RuntimeFilter,
    expected: &str,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();

    assert!(
        independent.to_string().contains(expected),
        "expected '{expected}' in {independent}"
    );
    assert_runtime_filter_rejected_by_plan(fragment, filter, expected, fixture_constants);
}

fn assert_runtime_filter_rejected_by_plan(
    fragment: Fragment,
    filter: RuntimeFilter,
    expected: &str,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    let whole_plan = novarocks_physical_plan::testkit::constant_fixture::publish_plan(
        builder,
        fixture_constants,
    )
    .unwrap_err();

    assert!(
        whole_plan.to_string().contains(expected),
        "expected '{expected}' in {whole_plan}"
    );
}

#[test]
fn complete_once_coverage_requires_the_same_boolean_shape_not_only_the_same_leaves() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    let witness = filter.producers[0].witness;
    filter.terminal_coverage = coverage([witness], false);

    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "complete-once runtime filter has different availability and terminal coverage",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_coverage_depth_is_bounded_without_recursive_values() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    let witness = filter.producers[0].witness;
    let mut nodes = vec![RuntimeFilterCoverageNode::Witness(witness)];
    for child in 0..PlanLimits::FROZEN.runtime_filter_coverage_depth {
        nodes.push(RuntimeFilterCoverageNode::AllOf {
            children: Box::from([u32::try_from(child).unwrap()]),
        });
    }
    let coverage = RuntimeFilterCoverage {
        root: u32::try_from(nodes.len() - 1).unwrap(),
        nodes: nodes.into_boxed_slice(),
    };
    filter.availability_coverage = coverage.clone();
    filter.terminal_coverage = coverage;

    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "runtime filter availability coverage exceeds semantic depth",
        &mut fixture_constants,
    );
}

#[test]
fn membership_filter_rejects_each_contribution_and_completion_matrix_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );

    let mut wrong_kind = filter.clone();
    wrong_kind.kind = RuntimeFilterKind::MinMax;
    assert_runtime_filter_rejected_by_plan(
        fragment.clone(),
        wrong_kind,
        "runtime filter kind differs from its logical domain",
        &mut fixture_constants,
    );

    let mut wrong_coverage = filter.clone();
    let witness = wrong_coverage.producers[0].witness;
    wrong_coverage.availability_coverage = coverage([witness], false);
    wrong_coverage.terminal_coverage = coverage([witness], false);
    assert_runtime_filter_rejected_by_plan(
        fragment.clone(),
        wrong_coverage,
        "fenced final-domain runtime filter requires null-safe AllOf coverage",
        &mut fixture_constants,
    );

    let mut wrong_contributions = filter.clone();
    wrong_contributions.producers[0].contribution_kinds = Box::from([
        RuntimeFilterContributionKind::ValueDomainDelta,
        RuntimeFilterContributionKind::FinalDomainShard,
        RuntimeFilterContributionKind::ProducerClosed,
    ]);
    assert_runtime_filter_rejected_by_plan(
        fragment.clone(),
        wrong_contributions,
        "runtime filter producer contributions differ from the channel matrix",
        &mut fixture_constants,
    );

    let mut wrong_completion = filter;
    wrong_completion.producers[0].completion = RuntimeFilterCompletion::ProducerClosed;
    assert_runtime_filter_rejected_by_plan(
        fragment,
        wrong_completion,
        "runtime filter producer completion differs from the channel matrix",
        &mut fixture_constants,
    );
}

fn ordered_join_filter(
    constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> (Fragment, RuntimeFilter) {
    let fragment_id = FragmentId::new(104);
    let mut builder = FragmentBuilder::new(fragment_id);
    let (probe, probe_value) = append_literal(&mut builder, false, constants);
    let (build, aggregate_value) = append_literal(&mut builder, false, constants);
    let join =
        append_singleton_inner_join(&mut builder, (probe, probe_value), (build, aggregate_value));
    let filter_id = RuntimeFilterId::new(104);
    builder.attach_runtime_filter(filter_id).unwrap();
    let fragment = builder
        .finish_fixture_definition(
            join,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let witness = RuntimeFilterWitnessId::new(104);
    let equality = RuntimeFilterEqualityWitnessId::new(104);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::MinMax,
        domain: RuntimeFilterDomain::Ordered {
            key: RuntimeFilterOrderKey {
                ty: ty(DataType::Int64, false),
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            },
            inclusive: true,
            comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::UnionOrderedHull,
        availability_coverage: coverage([witness], true),
        terminal_coverage: coverage([witness], true),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: fragment_id,
            join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([aggregate_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::FinalOrderedHullShard,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::FencedCommittedDomain,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::default(),
                non_build_edges: Box::default(),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: fragment_id,
                node: join,
                values: Box::from([probe_value]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::OrderedRange,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };
    (fragment, filter)
}

fn append_singleton_inner_join(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let left_key = builder
        .define(node, value_type.clone(), ExprKind::input(left.1))
        .unwrap();
    let left_key = builder.root_definition(
        node,
        left_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let right_key = builder
        .define(node, value_type, ExprKind::input(right.1))
        .unwrap();
    let right_key = builder.root_definition(
        node,
        right_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([left.0, right.0]),
            required_inputs: Box::from([singleton(), singleton()]),
            output_properties: singleton(),
            output: OutputPort {
                node,
                columns: Box::from([left.1, right.1]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::Singleton,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    node
}

#[test]
fn runtime_filter_producer_target_must_match_its_reduction() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = ordered_join_filter(&mut fixture_constants);
    filter.producers[0].apply_point = RuntimeFilterApplyPoint::NodeOutput;

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter producer target does not match its equality witness and exact build key",
        &mut fixture_constants,
    );
}

#[test]
fn ordered_runtime_filter_rejects_an_unfrozen_comparison_domain() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = ordered_join_filter(&mut fixture_constants);
    let RuntimeFilterDomain::Ordered { key, .. } = &mut filter.domain else {
        panic!("ordered fixture must have an ordered domain");
    };
    key.ty = ty(DataType::Float64, false);

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "ordered runtime-filter key type is unsupported by its comparison algorithm",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_safety_must_match_the_exact_consumer_join_semantics() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = ordered_join_filter(&mut fixture_constants);
    filter.consumers[0].target = RuntimeFilterConsumerTarget::JoinProbeKey {
        equality: RuntimeFilterEqualityWitnessId::new(999),
    };

    assert_runtime_filter_rejected_by_plan(
        fragment,
        filter,
        "runtime filter equality witness references differ from their definitions",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_late_apply_granularity_must_match_the_consumer_target() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) = null_safe_join_filter(
        RuntimeFilterNullSemantics::NullSafeEqual,
        &mut fixture_constants,
    );
    filter.consumers[0].activation =
        RuntimeFilterConsumerActivation::StartUnfilteredThenApplyComplete {
            late_apply: LateApplyGranularity::File,
        };

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter late-apply granularity is unsupported at its consumer target",
        &mut fixture_constants,
    );
}

#[derive(Clone)]
struct JoinBuildFrontierFixture {
    fragments: Vec<Fragment>,
    edges: Vec<Edge>,
    filter: RuntimeFilter,
    target_fragment: FragmentId,
    nested_build_edges: [EdgeId; 1],
    probe_edge: EdgeId,
    outer_sibling_edge: EdgeId,
}

fn append_exchange_source(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    source_value: ValueId,
    properties: PhysicalProperties,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let value = builder
        .add_value(
            value_type,
            ValueOrigin::ExchangeImport { edge, source_value },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([value]),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: Box::from([(source_value, value)]),
            },
        })
        .unwrap();
    (node, value)
}

fn append_inner_join_with_properties(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
    left_properties: PhysicalProperties,
    right_properties: PhysicalProperties,
    output_properties: PhysicalProperties,
) -> NodeId {
    let node = builder.reserve_node_id().unwrap();
    let value_type = ty(DataType::Int64, false);
    let left_key = builder
        .define(node, value_type.clone(), ExprKind::input(left.1))
        .unwrap();
    let left_key = builder.root_definition(
        node,
        left_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let right_key = builder
        .define(node, value_type, ExprKind::input(right.1))
        .unwrap();
    let right_key = builder.root_definition(
        node,
        right_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(1),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([left.0, right.0]),
            required_inputs: Box::from([left_properties, right_properties]),
            output_properties,
            output: OutputPort {
                node,
                columns: Box::from([left.1, right.1]),
            },
            kind: NodeKind::HashJoin {
                kind: JoinKind::Inner,
                build_side: JoinSide::Right,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: Box::from([JoinKey {
                        left: left_key,
                        right: right_key,
                        null_safe: false,
                        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
                    }]),
                    residual: None,
                },
                distribution: JoinDistribution::BroadcastBuild,
                null_extended: Box::default(),
            },
        })
        .unwrap();
    node
}

fn append_broadcast_inner_join(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
) -> NodeId {
    let single_copy = PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let broadcast = PhysicalProperties {
        distribution: Distribution::Broadcast,
        row_multiplicity: RowMultiplicity::Replicated,
        ordering: Box::default(),
    };
    append_inner_join_with_properties(
        builder,
        left,
        right,
        single_copy.clone(),
        broadcast,
        single_copy,
    )
}

fn join_build_frontier_fixture(
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> JoinBuildFrontierFixture {
    let target_fragment = FragmentId::new(210);
    let probe_edge = EdgeId::new(210);
    let nested_probe_edge = EdgeId::new(211);
    let nested_leaf_build_edge = EdgeId::new(212);
    let outer_sibling_edge = EdgeId::new(213);
    let nested_build_edges = [EdgeId::new(214)];
    let edge_ids = [
        probe_edge,
        nested_probe_edge,
        nested_leaf_build_edge,
        outer_sibling_edge,
    ];

    let mut fragments = Vec::new();
    let mut source_values = Vec::new();
    for (ordinal, edge) in edge_ids.into_iter().enumerate() {
        let (fragment, value) = literal_fragment(
            FragmentId::new(220 + u32::try_from(ordinal).unwrap()),
            FragmentSink::Stream { edge },
            false,
            fixture_constants,
        );
        fragments.push(fragment);
        source_values.push(value);
    }

    let single_copy = PhysicalProperties {
        distribution: Distribution::Singleton,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let broadcast = PhysicalProperties {
        distribution: Distribution::Broadcast,
        row_multiplicity: RowMultiplicity::Replicated,
        ordering: Box::default(),
    };

    let nested_fragment_id = FragmentId::new(224);
    let mut nested = FragmentBuilder::new(nested_fragment_id);
    let nested_probe = append_exchange_source(
        &mut nested,
        nested_probe_edge,
        source_values[1],
        single_copy.clone(),
    );
    let nested_leaf_build = append_exchange_source(
        &mut nested,
        nested_leaf_build_edge,
        source_values[2],
        broadcast.clone(),
    );
    let nested_root = append_broadcast_inner_join(&mut nested, nested_probe, nested_leaf_build);
    let nested = nested
        .finish_fixture_definition(
            nested_root,
            FragmentSink::Stream {
                edge: nested_build_edges[0],
            },
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    let nested_output = nested.nodes()[&nested_root].output.columns[1];

    let mut target = FragmentBuilder::new(target_fragment);
    let probe = append_exchange_source(
        &mut target,
        probe_edge,
        source_values[0],
        single_copy.clone(),
    );
    let nested_build = append_exchange_source(
        &mut target,
        nested_build_edges[0],
        nested_output,
        broadcast.clone(),
    );
    let outer_sibling =
        append_exchange_source(&mut target, outer_sibling_edge, source_values[3], broadcast);
    let producer_join = append_broadcast_inner_join(&mut target, probe, nested_build);
    let root = append_broadcast_inner_join(&mut target, (producer_join, probe.1), outer_sibling);

    let filter_id = RuntimeFilterId::new(210);
    target.attach_runtime_filter(filter_id).unwrap();
    let target = target
        .finish_fixture_definition(
            root,
            FragmentSink::Noop,
            dop(),
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();

    let witness = RuntimeFilterWitnessId::new(210);
    let equality = RuntimeFilterEqualityWitnessId::new(210);
    let filter = RuntimeFilter {
        id: filter_id,
        kind: RuntimeFilterKind::InList,
        domain: RuntimeFilterDomain::Membership {
            ty: ty(DataType::Int64, false),
            null_semantics: RuntimeFilterNullSemantics::NeverMatches,
        },
        lifecycle: RuntimeFilterLifecycle::CompleteOnce,
        reduction: RuntimeFilterReduction::SetUnion,
        availability_coverage: coverage([witness], false),
        terminal_coverage: coverage([witness], false),
        equality_witnesses: Box::from([RuntimeFilterEqualityWitness {
            id: equality,
            fragment: target_fragment,
            join: producer_join,
            key_ordinal: 0,
            domain_side: JoinSide::Right,
        }]),
        producers: Box::from([RuntimeFilterProducer {
            witness,
            endpoint: RuntimeFilterEndpoint {
                fragment: target_fragment,
                node: producer_join,
                values: Box::from([nested_build.1]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 1 },
            contribution_kinds: Box::from([
                RuntimeFilterContributionKind::ValueDomainDelta,
                RuntimeFilterContributionKind::ProducerClosed,
            ]),
            completion: RuntimeFilterCompletion::ProducerClosed,
            progress: RuntimeFilterProducerProgress {
                build_edges: Box::from(nested_build_edges),
                non_build_edges: Box::from([probe_edge, outer_sibling_edge]),
            },
            target: RuntimeFilterProducerTarget::JoinBuildKey { equality },
        }]),
        consumers: Box::from([RuntimeFilterConsumer {
            endpoint: RuntimeFilterEndpoint {
                fragment: target_fragment,
                node: producer_join,
                values: Box::from([probe.1]),
            },
            apply_point: RuntimeFilterApplyPoint::NodeInput { input_ordinal: 0 },
            capabilities: Box::from([
                RuntimeFilterArtifactCapability::Membership,
                RuntimeFilterArtifactCapability::EmptyDomain,
            ]),
            activation: RuntimeFilterConsumerActivation::BlockingSnapshot,
            target: RuntimeFilterConsumerTarget::JoinProbeKey { equality },
        }]),
        policy: RuntimeFilterPolicy {
            max_contribution_bytes: 1024,
            max_artifact_bytes: 1024,
            deadline_ms: 100,
            max_retries: 1,
        },
    };

    let target_nodes = target.nodes();
    let nested_nodes = nested.nodes();
    let mut edges = Vec::new();
    for (ordinal, edge) in edge_ids.into_iter().enumerate() {
        let source_fragment = fragments[ordinal].id();
        let destination_fragment = if edge == nested_probe_edge || edge == nested_leaf_build_edge {
            nested_fragment_id
        } else {
            target_fragment
        };
        let destination_node = if destination_fragment == nested_fragment_id {
            nested_nodes
        } else {
            target_nodes
        }
            .values()
            .find(|node| matches!(node.kind, NodeKind::ExchangeSource { edge: found, .. } if found == edge))
            .unwrap();
        let destination_value = destination_node.output.columns[0];
        let is_broadcast = edge == nested_leaf_build_edge || edge == outer_sibling_edge;
        edges.push(Edge {
            role: novarocks_physical_plan::OutputRole::Relational,
            delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
            id: edge,
            kind: EdgeKind::Stream,
            source: EdgeSource {
                port: novarocks_physical_plan::FragmentOutputPort::Root,
                fragment: source_fragment,
                projection: Box::from([source_values[ordinal]]),
            },
            destination: EdgeDestination {
                fragment: destination_fragment,
                node: destination_node.id,
                receive_mapping: Box::from([(source_values[ordinal], destination_value)]),
            },
            partitioning: EdgePartitioning {
                source: if is_broadcast {
                    Distribution::Broadcast
                } else {
                    Distribution::Singleton
                },
                source_multiplicity: RowMultiplicity::SingleCopy,
                destination: if is_broadcast {
                    Distribution::Broadcast
                } else {
                    Distribution::Singleton
                },
                destination_multiplicity: if is_broadcast {
                    RowMultiplicity::Replicated
                } else {
                    RowMultiplicity::SingleCopy
                },
                routing_only: Box::default(),
            },
        });
    }
    let nested_destination = target_nodes
        .values()
        .find(|node| matches!(node.kind, NodeKind::ExchangeSource { edge, .. } if edge == nested_build_edges[0]))
        .unwrap();
    edges.push(Edge {
        role: novarocks_physical_plan::OutputRole::Relational,
        delivery: novarocks_physical_plan::DeliveryRequirement::DemandDriven,
        id: nested_build_edges[0],
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: novarocks_physical_plan::FragmentOutputPort::Root,
            fragment: nested_fragment_id,
            projection: Box::from([nested_output]),
        },
        destination: EdgeDestination {
            fragment: target_fragment,
            node: nested_destination.id,
            receive_mapping: Box::from([(nested_output, nested_destination.output.columns[0])]),
        },
        partitioning: EdgePartitioning {
            source: Distribution::Broadcast,
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: Distribution::Broadcast,
            destination_multiplicity: RowMultiplicity::Replicated,
            routing_only: Box::default(),
        },
    });
    fragments.push(nested);
    fragments.push(target);

    JoinBuildFrontierFixture {
        fragments,
        edges,
        filter,
        target_fragment,
        nested_build_edges,
        probe_edge,
        outer_sibling_edge,
    }
}

fn build_join_build_frontier_plan(
    fixture: &JoinBuildFrontierFixture,
    filter: RuntimeFilter,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) -> Result<PhysicalPlan, ValidationErrors> {
    let mut builder = PlanBuilder::new(version());
    for fragment in &fixture.fragments {
        builder.add_fragment(fragment.clone()).unwrap();
    }
    for edge in &fixture.edges {
        builder.add_edge(edge.clone()).unwrap();
    }
    builder.add_runtime_filter(filter).unwrap();
    novarocks_physical_plan::testkit::constant_fixture::publish_plan(builder, fixture_constants)
}

fn assert_frontier_rejected_by_plan(
    fixture: &JoinBuildFrontierFixture,
    filter: RuntimeFilter,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let valid_plan =
        build_join_build_frontier_plan(fixture, fixture.filter.clone(), fixture_constants).unwrap();
    assert!(
        valid_plan
            .fragments()
            .contains_key(&fixture.target_fragment)
    );
    let whole_plan =
        build_join_build_frontier_plan(fixture, filter, fixture_constants).unwrap_err();

    assert!(whole_plan.to_string().contains(
        "runtime filter join-build frontier differs from the exact join input exchange cuts"
    ));
}

#[test]
fn join_build_frontier_cannot_omit_a_nested_build_subtree_edge() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = join_build_frontier_fixture(&mut fixture_constants);
    let mut filter = fixture.filter.clone();
    filter.producers[0].progress = RuntimeFilterProducerProgress {
        build_edges: Box::default(),
        non_build_edges: Box::from([fixture.probe_edge, fixture.outer_sibling_edge]),
    };

    assert_frontier_rejected_by_plan(&fixture, filter, &mut fixture_constants);
}

#[test]
fn join_build_frontier_non_build_partition_includes_outer_sibling_inbound_edges() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let fixture = join_build_frontier_fixture(&mut fixture_constants);
    let mut filter = fixture.filter.clone();
    filter.producers[0].progress = RuntimeFilterProducerProgress {
        build_edges: Box::from(fixture.nested_build_edges),
        non_build_edges: Box::from([fixture.probe_edge]),
    };

    assert_frontier_rejected_by_plan(&fixture, filter, &mut fixture_constants);
}
