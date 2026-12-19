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
    dop, hash_scheme, literal_fragment, singleton, ty, unconstrained, version,
};
use novarocks_physical_plan::testkit::runtime_filter::{
    aggregate_topn_filter, local_runtime_filter_cuts,
};
use novarocks_physical_plan::testkit::runtime_filter::{
    append_literal, append_literal_with_distribution, coverage, cross_fragment_scan_lineage_plan,
    scan_lineage_filter,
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
fn aggregate_topn_runtime_filter_recomputes_the_exact_topn_witness() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    let RuntimeFilterProducerTarget::AggregateTopNKey { direction, .. } =
        &mut filter.producers[0].target
    else {
        unreachable!();
    };
    *direction = SortDirection::Descending;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter Aggregate TopN producer target does not match its exact group key",
        &mut fixture_constants,
    );
}

#[test]
fn aggregate_topn_runtime_filter_consumer_requires_its_exact_producer_witness() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter) = aggregate_topn_filter();
    let RuntimeFilterConsumerTarget::AggregateTopNScanField { producer, .. } =
        &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    *producer = RuntimeFilterWitnessId::new(10_105);
    assert_local_runtime_filter_rejected_at_both_boundaries(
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

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "monotonic runtime-filter consumer requires non-blocking live-update activation",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_scan_field_accepts_direct_and_identity_project_lineage() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    for (through_filter, through_project) in
        [(false, false), (false, true), (true, false), (true, true)]
    {
        let (fragment, filter, _) = scan_lineage_filter(
            through_filter,
            through_project,
            false,
            false,
            &mut fixture_constants,
        );
        assert_runtime_filter_plan_accepted(fragment, filter, &mut fixture_constants);
    }
}

#[test]
fn remote_labels_cannot_bypass_local_runtime_filter_lineage() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, filter, _) =
        scan_lineage_filter(true, true, false, false, &mut fixture_constants);
    for mutation in 0..3 {
        let mut malformed = filter.clone();
        let RuntimeFilterConsumerTarget::ScanField { lineage, .. } =
            &mut malformed.consumers[0].target
        else {
            unreachable!()
        };
        let mut steps = lineage.to_vec();
        match mutation {
            0 => steps.insert(
                0,
                RuntimeFilterLineageStep::ExchangeMapping {
                    edge: EdgeId::new(900_001),
                    mapping_ordinal: 0,
                },
            ),
            1 => {
                let RuntimeFilterLineageStep::ProjectIdentity { fragment: id, .. } = &mut steps[0]
                else {
                    unreachable!()
                };
                *id = FragmentId::new(900_001);
            }
            _ => {
                let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } =
                    &mut steps[1]
                else {
                    unreachable!()
                };
                *input_ordinal = 1;
                steps.insert(
                    0,
                    RuntimeFilterLineageStep::ExchangeMapping {
                        edge: EdgeId::new(900_001),
                        mapping_ordinal: 0,
                    },
                );
            }
        }
        *lineage = steps.into_boxed_slice();
        assert_local_runtime_filter_rejected_at_both_boundaries(
            fragment.clone(),
            malformed,
            "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
            &mut fixture_constants,
        );
    }
}

#[test]
fn cross_fragment_runtime_filter_validates_local_prefix_and_suffix() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (plan, source_id, destination_id) =
        cross_fragment_scan_lineage_plan(&mut fixture_constants);
    for id in [source_id, destination_id] {
        let fragment = &plan.fragments()[&id];
        let cuts = fragment_cuts(&plan, id).unwrap();
        validate_fragment(fragment, &cuts).unwrap();
        for mutation in 0..5 {
            let mut malformed = cuts.clone();
            let RuntimeFilterConsumerTarget::ScanField { lineage, .. } =
                &mut malformed.runtime_filters[0].consumers[0].target
            else {
                unreachable!()
            };
            match mutation {
                0 => {
                    let RuntimeFilterLineageStep::ExchangeMapping {
                        mapping_ordinal, ..
                    } = &mut lineage[0]
                    else {
                        unreachable!()
                    };
                    *mapping_ordinal = 2; // The other projected value cannot reach the requested connector field.
                }
                1 => {
                    let RuntimeFilterLineageStep::ProjectIdentity { output_ordinal, .. } =
                        &mut lineage[1]
                    else {
                        unreachable!()
                    };
                    *output_ordinal = 2;
                }
                2 => {
                    let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } =
                        &mut lineage[2]
                    else {
                        unreachable!()
                    };
                    *input_ordinal = 1;
                }
                3 => {
                    let RuntimeFilterLineageStep::ExchangeMapping { edge, .. } = &mut lineage[0]
                    else {
                        unreachable!()
                    };
                    *edge = EdgeId::new(900_001);
                }
                _ => {
                    let RuntimeFilterLineageStep::ProjectIdentity { fragment, .. } =
                        &mut lineage[1]
                    else {
                        unreachable!()
                    };
                    *fragment = FragmentId::new(900_001);
                }
            }
            // Remote suffix mistakes remain FE-owned at the producer. Both
            // ends must still refuse an unknown or inconsistent local cut.
            if id == source_id || mutation == 0 || mutation == 3 || mutation == 4 {
                assert!(
                    validate_fragment(fragment, &malformed).is_err(),
                    "accepted mutation {mutation} at fragment {}",
                    id.get()
                );
            }
        }
    }
}

#[test]
fn runtime_filter_scan_field_rejects_filter_lineage_drift() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter(true, false, false, false, &mut fixture_constants);
    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::FilterPassThrough { input_ordinal, .. } = &mut lineage[0] else {
        unreachable!();
    };
    *input_ordinal = 1;

    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();
    assert!(independent.to_string().contains(
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage"
    ));
}

#[test]
fn runtime_filter_project_identity_uses_the_exact_output_occurrence() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter(false, true, false, false, &mut fixture_constants);
    assert_runtime_filter_plan_accepted(fragment.clone(), filter.clone(), &mut fixture_constants);

    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::ProjectIdentity { output_ordinal, .. } = &mut lineage[0] else {
        unreachable!();
    };
    *output_ordinal = 2;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_join_equality_lineage_recomputes_inner_key_direction() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, _) =
        scan_lineage_filter(false, false, true, false, &mut fixture_constants);
    assert_runtime_filter_plan_accepted(fragment.clone(), filter.clone(), &mut fixture_constants);

    let RuntimeFilterConsumerTarget::ScanField { lineage, .. } = &mut filter.consumers[0].target
    else {
        unreachable!();
    };
    let RuntimeFilterLineageStep::JoinEquality { target_side, .. } = &mut lineage[0] else {
        unreachable!();
    };
    *target_side = JoinSide::Right;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage",
        &mut fixture_constants,
    );
}

#[test]
fn runtime_filter_scan_field_rejects_a_same_typed_non_key_connector_field() {
    let mut fixture_constants =
        novarocks_physical_plan::testkit::constant_fixture::ConstantFixture::new();
    let (fragment, mut filter, second) =
        scan_lineage_filter(false, false, false, true, &mut fixture_constants);
    filter.consumers[0].endpoint.values = Box::from([second.unwrap()]);

    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();
    assert!(independent.to_string().contains(
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage"
    ));
    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    let error = novarocks_physical_plan::testkit::constant_fixture::publish_plan(
        builder,
        &fixture_constants,
    )
    .unwrap_err();
    assert!(error.to_string().contains(
        "runtime filter scan consumer is not connected to its exact probe key by a safe lineage"
    ));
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
        | RuntimeFilterConsumerTarget::ScanField { equality, .. } => *equality = second.id,
        RuntimeFilterConsumerTarget::AggregateTopNScanField { .. }
        | RuntimeFilterConsumerTarget::ContentDemandScanField { .. }
        | RuntimeFilterConsumerTarget::RequiredScopeScan { .. } => {
            panic!("null-safe join fixture must use a join equality target")
        }
    }

    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        filter,
        "runtime filter consumer equality witness has no producer for the same join key",
        &mut fixture_constants,
    );
}

fn assert_local_runtime_filter_rejected_at_both_boundaries(
    fragment: Fragment,
    filter: RuntimeFilter,
    expected: &str,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let cuts = local_runtime_filter_cuts(&fragment, &filter);
    let independent = validate_fragment(&fragment, &cuts).unwrap_err();

    let mut builder = PlanBuilder::new(version());
    builder.add_fragment(fragment).unwrap();
    builder.add_runtime_filter(filter).unwrap();
    let whole_plan = novarocks_physical_plan::testkit::constant_fixture::publish_plan(
        builder,
        fixture_constants,
    )
    .unwrap_err();

    for error in [independent, whole_plan] {
        assert!(
            error.to_string().contains(expected),
            "expected '{expected}' in {error}"
        );
    }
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

    assert_local_runtime_filter_rejected_at_both_boundaries(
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

    assert_local_runtime_filter_rejected_at_both_boundaries(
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

    let mut wrong_coverage = filter.clone();
    let witness = wrong_coverage.producers[0].witness;
    wrong_coverage.availability_coverage = coverage([witness], false);
    wrong_coverage.terminal_coverage = coverage([witness], false);
    assert_local_runtime_filter_rejected_at_both_boundaries(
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
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment.clone(),
        wrong_contributions,
        "runtime filter producer contributions differ from the channel matrix",
        &mut fixture_constants,
    );

    let mut wrong_completion = filter;
    wrong_completion.producers[0].completion = RuntimeFilterCompletion::ProducerClosed;
    assert_local_runtime_filter_rejected_at_both_boundaries(
        fragment,
        wrong_completion,
        "runtime filter producer completion differs from the channel matrix",
        &mut fixture_constants,
    );
}

fn ordered_join_filter() -> (Fragment, RuntimeFilter) {
    let fragment_id = FragmentId::new(104);
    let mut builder = FragmentBuilder::new(fragment_id);
    let scheme = hash_scheme(104);
    let (probe, probe_value) = append_hash_exchange_source(
        &mut builder,
        EdgeId::new(1040),
        ValueId::new(1040),
        scheme.clone(),
    );
    let (aggregate_input, aggregate_value) = append_hash_exchange_source(
        &mut builder,
        EdgeId::new(1041),
        ValueId::new(1041),
        scheme.clone(),
    );
    let aggregate = builder.reserve_node_id().unwrap();
    let group_key = builder
        .define(
            aggregate,
            ty(DataType::Int64, false),
            ExprKind::input(aggregate_value),
        )
        .unwrap();
    let group_key = builder.root_definition(
        aggregate,
        group_key,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: aggregate,
            inputs: Box::from([aggregate_input]),
            required_inputs: Box::from([PhysicalProperties {
                distribution: Distribution::Hash {
                    keys: Box::from([aggregate_value]),
                    scheme: scheme.clone(),
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            }]),
            output_properties: PhysicalProperties {
                distribution: Distribution::Hash {
                    keys: Box::from([aggregate_value]),
                    scheme: scheme.clone(),
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
            output: OutputPort {
                node: aggregate,
                columns: Box::from([aggregate_value]),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::from([(group_key, aggregate_value)]),
                calls: Box::default(),
                grouping: novarocks_physical_plan::AggregateGrouping::Complete,
            },
        })
        .unwrap();
    let hash = |value| PhysicalProperties {
        distribution: Distribution::Hash {
            keys: Box::from([value]),
            scheme: scheme.clone(),
        },
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    };
    let join = append_partitioned_inner_join(
        &mut builder,
        (probe, probe_value),
        (aggregate, aggregate_value),
        hash(probe_value),
        hash(aggregate_value),
    );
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

fn append_hash_exchange_source(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    source_value: ValueId,
    scheme: HashPartitionScheme,
) -> (NodeId, ValueId) {
    let node = builder.reserve_node_id().unwrap();
    let value = builder
        .add_value(
            ty(DataType::Int64, false),
            ValueOrigin::ExchangeImport { edge, source_value },
        )
        .unwrap();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties: PhysicalProperties {
                distribution: Distribution::Hash {
                    keys: Box::from([value]),
                    scheme,
                },
                row_multiplicity: RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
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

fn append_partitioned_inner_join(
    builder: &mut FragmentBuilder,
    left: (NodeId, ValueId),
    right: (NodeId, ValueId),
    left_properties: PhysicalProperties,
    right_properties: PhysicalProperties,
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
            required_inputs: Box::from([left_properties.clone(), right_properties]),
            output_properties: left_properties,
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
                distribution: JoinDistribution::Partitioned,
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
    let (fragment, mut filter) = ordered_join_filter();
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
    let (fragment, mut filter) = ordered_join_filter();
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
    let (fragment, mut filter) = ordered_join_filter();
    filter.consumers[0].target = RuntimeFilterConsumerTarget::JoinProbeKey {
        equality: RuntimeFilterEqualityWitnessId::new(999),
    };

    assert_local_runtime_filter_rejected_at_both_boundaries(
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

fn assert_frontier_rejected_at_both_boundaries(
    fixture: &JoinBuildFrontierFixture,
    filter: RuntimeFilter,
    fixture_constants: &mut novarocks_physical_plan::testkit::constant_fixture::ConstantFixture,
) {
    let valid_plan =
        build_join_build_frontier_plan(fixture, fixture.filter.clone(), fixture_constants).unwrap();
    let fragment = &valid_plan.fragments()[&fixture.target_fragment];
    let mut cuts = fragment_cuts(&valid_plan, fixture.target_fragment).unwrap();
    cuts.runtime_filters = Box::from([filter.clone()]);
    let independent = validate_fragment(fragment, &cuts).unwrap_err();
    let whole_plan =
        build_join_build_frontier_plan(fixture, filter, fixture_constants).unwrap_err();

    for error in [independent, whole_plan] {
        assert!(error.to_string().contains(
            "runtime filter join-build frontier differs from the exact join input exchange cuts"
        ));
    }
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

    assert_frontier_rejected_at_both_boundaries(&fixture, filter, &mut fixture_constants);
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

    assert_frontier_rejected_at_both_boundaries(&fixture, filter, &mut fixture_constants);
}
