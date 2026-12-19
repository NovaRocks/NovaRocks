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

//! Validate original aggregate requests and local fragment definitions before connecting stages.

use crate::testkit::aggregate::{
    BindingDrift, SEQUENCE, add_aggregate, add_aggregate_with_grouping, add_connector_scan,
    aggregate_binding, properties,
};
use crate::testkit::plan::{dop, ty, version};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_expression_types::ExprKind;

/// Plans with original call requests publish only on an observed caller
/// control; this one never refuses.
struct Unbounded;
impl novarocks_scalar_types::PureCompileControl for Unbounded {
    fn checkpoint(
        &self,
        _: novarocks_scalar_types::CompilePhase,
        _: u32,
    ) -> Result<(), novarocks_scalar_types::CompileControlError> {
        Ok(())
    }
}

/// Every fixture fragment that enters a plan carries the original requests of
/// its aggregate calls, so the sequence and grouping laws below are what
/// publication actually checks.
fn with_requests(fragment: Fragment) -> Fragment {
    with_requests_checked(fragment).expect("positive sequence fixture has complete local facts")
}

fn with_requests_checked(fragment: Fragment) -> Result<Fragment, ValidationErrors> {
    let fragment = crate::tests::original_call_requests::with_original_relational_requests(
        fragment, &Unbounded,
    );
    let fragment = crate::testkit::unit_fixture::with_immutable_relation_claims(fragment);
    crate::validate_fragment_definition(&fragment)?;
    Ok(fragment)
}

fn add_exchange_source(
    builder: &mut FragmentBuilder,
    edge: EdgeId,
    source_values: &[ValueId],
    value_types: &[ValueType],
    output_properties: PhysicalProperties,
) -> (NodeId, Vec<ValueId>) {
    let node = builder.reserve_node_id().unwrap();
    let imports = source_values
        .iter()
        .zip(value_types)
        .map(|(source_value, value_type)| {
            builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::ExchangeImport {
                        edge,
                        source_value: *source_value,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties,
            output: OutputPort {
                node,
                columns: imports.clone().into_boxed_slice(),
            },
            kind: NodeKind::ExchangeSource {
                edge,
                imports: source_values
                    .iter()
                    .copied()
                    .zip(imports.iter().copied())
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            },
        })
        .unwrap();
    (node, imports)
}

fn add_edge(
    plan: &mut PlanBuilder,
    edge: EdgeId,
    source_fragment: FragmentId,
    source_values: &[ValueId],
    destination_fragment: FragmentId,
    destination_node: NodeId,
    destination_values: &[ValueId],
    distribution: Distribution,
) {
    plan.add_edge(Edge {
        role: crate::OutputRole::Relational,
        delivery: crate::DeliveryRequirement::DemandDriven,
        id: edge,
        kind: EdgeKind::Stream,
        source: EdgeSource {
            port: crate::FragmentOutputPort::Root,
            fragment: source_fragment,
            projection: source_values.to_vec().into_boxed_slice(),
        },
        destination: EdgeDestination {
            fragment: destination_fragment,
            node: destination_node,
            receive_mapping: source_values
                .iter()
                .copied()
                .zip(destination_values.iter().copied())
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        },
        partitioning: EdgePartitioning {
            source: distribution.clone(),
            source_multiplicity: RowMultiplicity::SingleCopy,
            destination: distribution,
            destination_multiplicity: RowMultiplicity::SingleCopy,
            routing_only: Box::default(),
        },
    })
    .unwrap();
}

/// How the final phase's grouping relates to the partial's in the fixture.
#[derive(Clone, Copy)]
enum FinalGroups {
    /// The same keys in the same order.
    Same,
    /// The same keys, written the other way round.
    Reordered,
    /// One of the two keys, so the partial's groups are finer than the ones
    /// the final reads and the final rolls them up.
    Coarser,
}

fn finish_two_stage_sequence(drift: BindingDrift, final_groups: FinalGroups) -> String {
    let edge = EdgeId::new(1);
    let source_id = FragmentId::new(1);
    let destination_id = FragmentId::new(2);
    let singleton = properties(Distribution::Singleton);

    let mut source = FragmentBuilder::new(source_id);
    let (scan, inputs) = add_connector_scan(
        &mut source,
        &[
            ty(DataType::Int64, false),
            ty(DataType::Int64, false),
            ty(DataType::Int64, false),
        ],
        singleton.clone(),
    );
    let (partial, partial_output) = add_aggregate(
        &mut source,
        scan,
        &inputs[..2],
        inputs[2],
        AggregatePhase::Partial { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(1),
        singleton.clone(),
    );
    let source = with_requests(
        source
            .finish_fixture_structure(
                partial,
                FragmentSink::Stream { edge },
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut destination = FragmentBuilder::new(destination_id);
    let (exchange, imports) = add_exchange_source(
        &mut destination,
        edge,
        &partial_output,
        &[
            ty(DataType::Int64, false),
            ty(DataType::Int64, false),
            ty(DataType::Binary, false),
        ],
        singleton.clone(),
    );
    let group_inputs = match final_groups {
        FinalGroups::Same => imports[..2].to_vec(),
        FinalGroups::Reordered => vec![imports[1], imports[0]],
        FinalGroups::Coarser => vec![imports[0]],
    };
    let (final_node, _) = add_aggregate(
        &mut destination,
        exchange,
        &group_inputs,
        imports[2],
        AggregatePhase::Final { sequence: SEQUENCE },
        drift,
        false,
        AggregateCallId::new(2),
        singleton,
    );
    let destination = with_requests(
        destination
            .finish_fixture_structure(
                final_node,
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(destination).unwrap();
    add_edge(
        &mut plan,
        edge,
        source_id,
        &partial_output,
        destination_id,
        exchange,
        &imports,
        Distribution::Singleton,
    );
    match plan.finish_observed(&Unbounded) {
        Ok(_) => String::new(),
        Err(error) => error.to_string(),
    }
}

#[test]
fn partial_stream_value_remap_reaches_its_exact_final() {
    assert_eq!(
        finish_two_stage_sequence(BindingDrift::None, FinalGroups::Same),
        ""
    );
}

#[test]
fn same_binary_state_type_cannot_hide_aggregate_binding_drift() {
    for drift in [
        BindingDrift::Function,
        BindingDrift::Overload,
        BindingDrift::StateFormat,
    ] {
        assert!(
            finish_two_stage_sequence(drift, FinalGroups::Same)
                .contains("aggregate state paths do not reduce exactly into their matching final")
        );
    }
}

#[test]
fn aggregate_sequence_rejects_an_orphan_partial() {
    let singleton = properties(Distribution::Singleton);
    let mut fragment = FragmentBuilder::new(FragmentId::new(10));
    let (scan, values) = add_connector_scan(
        &mut fragment,
        &[ty(DataType::Int64, false)],
        singleton.clone(),
    );
    let (partial, _) = add_aggregate(
        &mut fragment,
        scan,
        &[],
        values[0],
        AggregatePhase::Partial { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(10),
        singleton,
    );
    let fragment = with_requests(
        fragment
            .finish_fixture_structure(
                partial,
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(fragment).unwrap();
    assert!(
        plan.finish_observed(&Unbounded)
            .unwrap_err()
            .to_string()
            .contains("aggregate sequence must have exactly one final call")
    );
}

#[test]
fn aggregate_sequence_rejects_duplicate_finals() {
    let edge = EdgeId::new(11);
    let source_id = FragmentId::new(11);
    let destination_id = FragmentId::new(12);
    let singleton = properties(Distribution::Singleton);
    let mut source = FragmentBuilder::new(source_id);
    let (scan, inputs) = add_connector_scan(
        &mut source,
        &[ty(DataType::Int64, false)],
        singleton.clone(),
    );
    let (partial, partial_output) = add_aggregate(
        &mut source,
        scan,
        &[],
        inputs[0],
        AggregatePhase::Partial { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(11),
        singleton.clone(),
    );
    let source = with_requests(
        source
            .finish_fixture_structure(
                partial,
                FragmentSink::Stream { edge },
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut destination = FragmentBuilder::new(destination_id);
    let (exchange, imports) = add_exchange_source(
        &mut destination,
        edge,
        &partial_output,
        &[ty(DataType::Binary, false)],
        singleton.clone(),
    );
    let final_node = destination.reserve_node_id().unwrap();
    let state = destination
        .define(
            final_node,
            ty(DataType::Binary, false),
            ExprKind::input(imports[0]),
        )
        .unwrap();
    let calls = [AggregateCallId::new(12), AggregateCallId::new(13)]
        .into_iter()
        .map(|call_id| {
            let output = destination
                .add_value(
                    ty(DataType::Int64, false),
                    ValueOrigin::AggregateResult { call: call_id },
                )
                .unwrap();
            AggregateCall {
                filter_root: None,
                id: call_id,
                binding: aggregate_binding(
                    AggregatePhase::Final { sequence: SEQUENCE },
                    BindingDrift::None,
                ),
                arguments: Box::from([destination.root_definition(
                    final_node,
                    state,
                    novarocks_scalar_types::EvaluationDemand::Value,
                    novarocks_expression_types::RootScope::Port(0),
                )]),
                distinct: false,
                order_by: Box::default(),
                output,
            }
        })
        .collect::<Vec<_>>();
    destination
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: final_node,
            inputs: Box::from([exchange]),
            required_inputs: Box::from([singleton.clone()]),
            output_properties: singleton,
            output: OutputPort {
                node: final_node,
                columns: calls
                    .iter()
                    .map(|call| call.output)
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::default(),
                calls: calls.into_boxed_slice(),
                grouping: AggregateGrouping::Complete,
            },
        })
        .unwrap();
    let destination = with_requests(
        destination
            .finish_fixture_structure(
                final_node,
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(destination).unwrap();
    add_edge(
        &mut plan,
        edge,
        source_id,
        &partial_output,
        destination_id,
        exchange,
        &imports,
        Distribution::Singleton,
    );
    assert!(
        plan.finish_observed(&Unbounded)
            .unwrap_err()
            .to_string()
            .contains("aggregate sequence must have exactly one final call")
    );
}

#[test]
fn aggregate_sequence_lets_a_final_roll_up_finer_partial_groups() {
    // The phase below may group by more than the one above it reads: that is
    // what a DISTINCT chain is, a dedup on the distinct column whose states
    // the rollup above combines once the column has done its work.
    assert_eq!(
        finish_two_stage_sequence(BindingDrift::None, FinalGroups::Coarser),
        ""
    );
}

#[test]
fn aggregate_sequence_reads_the_same_groups_written_in_either_order() {
    // Grouping by (a, b) and by (b, a) is the same grouping, so the order a
    // phase writes its keys in is not drift.
    assert_eq!(
        finish_two_stage_sequence(BindingDrift::None, FinalGroups::Reordered),
        ""
    );
}

#[test]
fn intermediate_state_chain_reaches_its_partial_and_final() {
    let first_edge = EdgeId::new(21);
    let second_edge = EdgeId::new(22);
    let source_id = FragmentId::new(21);
    let middle_id = FragmentId::new(22);
    let destination_id = FragmentId::new(23);
    let singleton = properties(Distribution::Singleton);

    let mut source = FragmentBuilder::new(source_id);
    let (scan, inputs) = add_connector_scan(
        &mut source,
        &[ty(DataType::Int64, false), ty(DataType::Int64, false)],
        singleton.clone(),
    );
    let (partial, partial_output) = add_aggregate(
        &mut source,
        scan,
        &inputs[..1],
        inputs[1],
        AggregatePhase::Partial { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(21),
        singleton.clone(),
    );
    let source = with_requests(
        source
            .finish_fixture_structure(
                partial,
                FragmentSink::Stream { edge: first_edge },
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut middle = FragmentBuilder::new(middle_id);
    let (first_exchange, first_imports) = add_exchange_source(
        &mut middle,
        first_edge,
        &partial_output,
        &[ty(DataType::Int64, false), ty(DataType::Binary, false)],
        singleton.clone(),
    );
    let (intermediate, intermediate_output) = add_aggregate(
        &mut middle,
        first_exchange,
        &first_imports[..1],
        first_imports[1],
        AggregatePhase::Intermediate { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(22),
        singleton.clone(),
    );
    let middle = with_requests(
        middle
            .finish_fixture_structure(
                intermediate,
                FragmentSink::Stream { edge: second_edge },
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut destination = FragmentBuilder::new(destination_id);
    let (second_exchange, second_imports) = add_exchange_source(
        &mut destination,
        second_edge,
        &intermediate_output,
        &[ty(DataType::Int64, false), ty(DataType::Binary, false)],
        singleton.clone(),
    );
    let (final_node, _) = add_aggregate(
        &mut destination,
        second_exchange,
        &second_imports[..1],
        second_imports[1],
        AggregatePhase::Final { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(23),
        singleton,
    );
    let destination = with_requests(
        destination
            .finish_fixture_structure(
                final_node,
                FragmentSink::Noop,
                dop(),
                crate::StagePlacementPolicy::Singleton,
            )
            .unwrap(),
    );

    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(source).unwrap();
    plan.add_fragment(middle).unwrap();
    plan.add_fragment(destination).unwrap();
    add_edge(
        &mut plan,
        first_edge,
        source_id,
        &partial_output,
        middle_id,
        first_exchange,
        &first_imports,
        Distribution::Singleton,
    );
    add_edge(
        &mut plan,
        second_edge,
        middle_id,
        &intermediate_output,
        destination_id,
        second_exchange,
        &second_imports,
        Distribution::Singleton,
    );
    plan.finish_observed(&Unbounded).unwrap();
}

#[derive(Clone, Copy, Debug)]
enum GroupedReductionFixture {
    Valid,
    Utf8Key(bool),
    MissingState,
    WrongSequence,
    ReusedState,
    StateRanking,
    Offset,
    RowBudget,
    DuplicateState,
    FloatKey,
    BinaryCarrier,
    LargeIntKey,
    RepeatedPort,
    DroppedGroupingKey,
    RenamedDroppedGroupingKey,
    RenamedRowBudget,
    StagedRowBudget,
    UnionCompleteRowBudget,
    UnionGroupedStates,
    CompleteRowBudget,
    DistinctState,
}
fn grouped_reduction_plan(fixture: GroupedReductionFixture) -> Result<PhysicalPlan, String> {
    let row_budget = matches!(
        fixture,
        GroupedReductionFixture::RowBudget
            | GroupedReductionFixture::RenamedRowBudget
            | GroupedReductionFixture::UnionCompleteRowBudget
            | GroupedReductionFixture::CompleteRowBudget
    );
    let mut b = FragmentBuilder::new(FragmentId::new(811));
    let singleton = properties(Distribution::Singleton);
    let key_type = match fixture {
        GroupedReductionFixture::Utf8Key(nullable) => ty(DataType::Utf8, nullable),
        GroupedReductionFixture::FloatKey => ty(DataType::Float64, false),
        GroupedReductionFixture::BinaryCarrier => ty(DataType::FixedSizeBinary(16), false),
        GroupedReductionFixture::LargeIntKey => ValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            false,
            novarocks_scalar_types::ValueLogicalType::LargeInt,
        )
        .unwrap(),
        _ => ty(DataType::Int64, false),
    };
    let field_types = if matches!(
        fixture,
        GroupedReductionFixture::DroppedGroupingKey
            | GroupedReductionFixture::RenamedDroppedGroupingKey
    ) {
        vec![
            key_type.clone(),
            ty(DataType::Int64, false),
            ty(DataType::Int64, false),
        ]
    } else {
        vec![key_type.clone(), ty(DataType::Int64, false)]
    };
    let (scan, values) = add_connector_scan(&mut b, &field_types, singleton.clone());
    let grouping_inputs = if matches!(
        fixture,
        GroupedReductionFixture::DroppedGroupingKey
            | GroupedReductionFixture::RenamedDroppedGroupingKey
    ) {
        vec![values[0], values[1]]
    } else {
        vec![values[0]]
    };
    let (partial, values) = add_aggregate_with_grouping(
        &mut b,
        scan,
        &grouping_inputs,
        *values.last().unwrap(),
        AggregatePhase::Partial { sequence: SEQUENCE },
        BindingDrift::None,
        matches!(fixture, GroupedReductionFixture::DistinctState),
        AggregateCallId::new(811),
        singleton.clone(),
        if matches!(
            fixture,
            GroupedReductionFixture::UnionCompleteRowBudget
                | GroupedReductionFixture::CompleteRowBudget
        ) {
            AggregateGrouping::Complete
        } else {
            AggregateGrouping::Partial
        },
    );
    let (partial, values) = if matches!(
        fixture,
        GroupedReductionFixture::UnionCompleteRowBudget
            | GroupedReductionFixture::UnionGroupedStates
    ) {
        let (left, left_values) = (partial, values);
        let (right_scan, right_input) = add_connector_scan(
            &mut b,
            &[key_type.clone(), ty(DataType::Int64, false)],
            singleton.clone(),
        );
        let (right, right_values) = add_aggregate_with_grouping(
            &mut b,
            right_scan,
            &[right_input[0]],
            right_input[1],
            AggregatePhase::Partial { sequence: SEQUENCE },
            BindingDrift::None,
            false,
            AggregateCallId::new(815),
            singleton.clone(),
            AggregateGrouping::Complete,
        );
        let union = b.reserve_node_id().unwrap();
        let key = b
            .add_value(
                key_type.clone(),
                ValueOrigin::NodeOutput {
                    node: union,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        let state = b
            .add_value(
                ty(DataType::Binary, false),
                ValueOrigin::NodeOutput {
                    node: union,
                    output_ordinal: 1,
                },
            )
            .unwrap();
        b.insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: union,
            inputs: Box::from([left, right]),
            required_inputs: Box::from([singleton.clone(), singleton.clone()]),
            output_properties: singleton.clone(),
            output: OutputPort {
                node: union,
                columns: Box::from([key, state]),
            },
            kind: NodeKind::SetOp {
                kind: SetOperationKind::UnionAll,
                input_mappings: Box::from([
                    left_values.into_boxed_slice(),
                    right_values.into_boxed_slice(),
                ]),
            },
        })
        .unwrap();
        (union, vec![key, state])
    } else {
        (partial, values)
    };
    let mut values = values;
    let partial = if matches!(
        fixture,
        GroupedReductionFixture::RepeatedPort
            | GroupedReductionFixture::DroppedGroupingKey
            | GroupedReductionFixture::RenamedDroppedGroupingKey
            | GroupedReductionFixture::RenamedRowBudget
    ) {
        values = vec![values[0], *values.last().unwrap()];
        let projection = b.reserve_node_id().unwrap();
        let key = b
            .define(projection, key_type.clone(), ExprKind::input(values[0]))
            .unwrap();
        let state = b
            .define(
                projection,
                ty(DataType::Binary, false),
                ExprKind::input(values[1]),
            )
            .unwrap();
        let key = b.root_definition(
            projection,
            key,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let state = b.root_definition(
            projection,
            state,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        let output_key = if matches!(
            fixture,
            GroupedReductionFixture::RenamedDroppedGroupingKey
                | GroupedReductionFixture::RenamedRowBudget
        ) {
            b.add_value(
                key_type.clone(),
                ValueOrigin::Expr {
                    node: projection,
                    root: key,
                },
            )
            .unwrap()
        } else {
            values[0]
        };
        b.add_project(
            projection,
            partial,
            Box::from([(key, output_key), (state, values[1])]),
            if matches!(fixture, GroupedReductionFixture::RepeatedPort) {
                Box::from([output_key, values[1], values[1]])
            } else {
                Box::from([output_key, values[1]])
            },
        )
        .unwrap();
        values[0] = output_key;
        projection
    } else {
        partial
    };
    let topn = b.reserve_node_id().unwrap();
    let key_expr = b
        .define(topn, key_type.clone(), ExprKind::input(values[0]))
        .unwrap();
    // MissingState intentionally has no consuming call, so do not author an
    // unreachable scalar definition that would mask the relation-path fault.
    let state_expr = if row_budget || matches!(fixture, GroupedReductionFixture::MissingState) {
        key_expr
    } else {
        b.define(
            topn,
            ty(DataType::Binary, false),
            ExprKind::input(values[1]),
        )
        .unwrap()
    };
    let call_id = AggregateCallId::new(812);
    let phase = AggregatePhase::Intermediate {
        sequence: if matches!(fixture, GroupedReductionFixture::WrongSequence) {
            AggregateSequenceId::new(999)
        } else {
            SEQUENCE
        },
    };
    let state = if row_budget || matches!(fixture, GroupedReductionFixture::ReusedState) {
        values[1]
    } else {
        b.add_value(
            ty(DataType::Binary, false),
            ValueOrigin::AggregateState {
                call: call_id,
                phase,
            },
        )
        .unwrap()
    };
    let state_root = (!row_budget && !matches!(fixture, GroupedReductionFixture::MissingState))
        .then(|| {
            b.root_definition(
                topn,
                state_expr,
                novarocks_scalar_types::EvaluationDemand::Value,
                novarocks_expression_types::RootScope::Port(0),
            )
        });
    let call = AggregateCall {
        filter_root: None,
        id: call_id,
        binding: aggregate_binding(phase, BindingDrift::None),
        arguments: state_root.into_iter().collect(),
        distinct: false,
        order_by: Box::default(),
        output: state,
    };
    let calls = if matches!(fixture, GroupedReductionFixture::MissingState) {
        Box::default()
    } else if matches!(fixture, GroupedReductionFixture::DuplicateState) {
        let mut duplicate = call.clone();
        // Duplicate contribution identity/output is the tested defect; each
        // ordered argument field must still own its actual root occurrence.
        duplicate.arguments = Box::from([b.root_definition(
            topn,
            state_expr,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        )]);
        Box::from([call, duplicate])
    } else {
        Box::from([call])
    };
    let reduction = if row_budget {
        TopNReduction::Rows
    } else {
        TopNReduction::GroupedStates {
            group_by: Box::from([(
                b.root_definition(
                    topn,
                    key_expr,
                    novarocks_scalar_types::EvaluationDemand::Value,
                    novarocks_expression_types::RootScope::Port(0),
                ),
                values[0],
            )]),
            calls,
            comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
        }
    };
    let order = if matches!(fixture, GroupedReductionFixture::StateRanking) {
        state_expr
    } else {
        key_expr
    };
    let order = b.root_definition(
        topn,
        order,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let output_state = if row_budget { values[1] } else { state };
    let ordered_value = if matches!(fixture, GroupedReductionFixture::StateRanking) {
        values[1]
    } else {
        values[0]
    };
    b.insert_node_unchecked(PhysicalNode {
        expressions: None,
        id: topn,
        inputs: Box::from([partial]),
        required_inputs: Box::from([singleton.clone()]),
        output_properties: PhysicalProperties {
            ordering: Box::from([OrderingKey {
                value: ordered_value,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }]),
            ..singleton.clone()
        },
        output: OutputPort {
            node: topn,
            columns: Box::from([values[0], output_state]),
        },
        kind: NodeKind::TopN {
            order_by: Box::from([SortExpr {
                expr: order,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }]),
            limit: 1,
            offset: u64::from(matches!(fixture, GroupedReductionFixture::Offset)),
            phase: TopNPhase::Partial {
                sequence: TopNSequenceId::new(811),
            },
            reduction,
        },
    })
    .unwrap();
    let mut topn_input = singleton.clone();
    topn_input.ordering = Box::from([OrderingKey {
        value: ordered_value,
        direction: SortDirection::Ascending,
        null_ordering: NullOrdering::Last,
    }]);
    let topn = if matches!(fixture, GroupedReductionFixture::StagedRowBudget) {
        let rows = b.reserve_node_id().unwrap();
        let order = b
            .define(rows, key_type.clone(), ExprKind::input(values[0]))
            .unwrap();
        let order = b.root_definition(
            rows,
            order,
            novarocks_scalar_types::EvaluationDemand::Value,
            novarocks_expression_types::RootScope::Port(0),
        );
        b.add_top_n(
            rows,
            topn,
            Box::from([SortExpr {
                expr: order,
                direction: SortDirection::Ascending,
                null_ordering: NullOrdering::Last,
            }]),
            1,
            0,
            TopNPhase::Partial {
                sequence: TopNSequenceId::new(811),
            },
        )
        .unwrap();
        rows
    } else {
        topn
    };
    let (final_agg, outputs) = add_aggregate(
        &mut b,
        topn,
        &[values[0]],
        output_state,
        AggregatePhase::Final { sequence: SEQUENCE },
        BindingDrift::None,
        false,
        AggregateCallId::new(813),
        topn_input,
    );
    let final_topn = b.reserve_node_id().unwrap();
    let order = b
        .define(final_topn, key_type.clone(), ExprKind::input(outputs[0]))
        .unwrap();
    let order = b.root_definition(
        final_topn,
        order,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    b.add_top_n(
        final_topn,
        final_agg,
        Box::from([SortExpr {
            expr: order,
            direction: SortDirection::Ascending,
            null_ordering: NullOrdering::Last,
        }]),
        1,
        0,
        TopNPhase::Final {
            sequence: TopNSequenceId::new(811),
        },
    )
    .unwrap();
    let fragment = with_requests_checked(
        b.finish_fixture_structure(
            final_topn,
            FragmentSink::Noop,
            dop(),
            crate::StagePlacementPolicy::Singleton,
        )
        .map_err(|e| e.to_string())?,
    )
    .map_err(|e| e.to_string())?;
    let mut plan = PlanBuilder::new(version());
    plan.add_fragment(fragment).unwrap();
    plan.finish_observed(&Unbounded).map_err(|e| e.to_string())
}
#[test]
fn grouped_topn_merges_new_exact_intermediate_states_in_both_sequences() {
    grouped_reduction_plan(GroupedReductionFixture::LargeIntKey).unwrap();
    grouped_reduction_plan(GroupedReductionFixture::CompleteRowBudget).unwrap();
    grouped_reduction_plan(GroupedReductionFixture::UnionGroupedStates).unwrap();
    let plan = grouped_reduction_plan(GroupedReductionFixture::Valid).unwrap();
    let fragment = plan.fragments().values().next().unwrap();
    let grouped = fragment
        .nodes()
        .values()
        .find(|n| {
            matches!(
                n.kind,
                NodeKind::TopN {
                    reduction: TopNReduction::GroupedStates { .. },
                    ..
                }
            )
        })
        .unwrap();
    let (_, calls) = grouped.kind.aggregate_contract().unwrap();
    assert_eq!(calls.len(), 1);
    assert_ne!(
        calls[0].output,
        crate::expression_value(fragment, grouped.id, calls[0].arguments[0]).unwrap()
    );
}
#[test]
fn grouped_topn_rejects_missing_contributions_row_budgets_and_binding_drift() {
    for fixture in [
        GroupedReductionFixture::MissingState,
        GroupedReductionFixture::WrongSequence,
        GroupedReductionFixture::ReusedState,
        GroupedReductionFixture::StateRanking,
        GroupedReductionFixture::Offset,
        GroupedReductionFixture::RowBudget,
        GroupedReductionFixture::DuplicateState,
        GroupedReductionFixture::FloatKey,
        GroupedReductionFixture::BinaryCarrier,
        GroupedReductionFixture::RepeatedPort,
        GroupedReductionFixture::DroppedGroupingKey,
        GroupedReductionFixture::RenamedDroppedGroupingKey,
        GroupedReductionFixture::RenamedRowBudget,
        GroupedReductionFixture::StagedRowBudget,
        GroupedReductionFixture::UnionCompleteRowBudget,
        GroupedReductionFixture::DistinctState,
    ] {
        let error = grouped_reduction_plan(fixture).unwrap_err();
        // Complete original requests must not mask the fixture's own defect.
        assert!(
            !error.contains("invalid original call requests"),
            "{fixture:?}: {error}"
        );
        if matches!(
            fixture,
            GroupedReductionFixture::DroppedGroupingKey
                | GroupedReductionFixture::RenamedDroppedGroupingKey
                | GroupedReductionFixture::RowBudget
                | GroupedReductionFixture::RenamedRowBudget
                | GroupedReductionFixture::StagedRowBudget
                | GroupedReductionFixture::UnionCompleteRowBudget
        ) {
            assert!(error.contains("TopN partial paths"), "{fixture:?}: {error}");
        } else if matches!(fixture, GroupedReductionFixture::DistinctState) {
            assert!(
                error.contains(
                    "aggregate state paths do not reduce exactly into their matching final"
                ),
                "{fixture:?}: {error}"
            );
        }
    }
}

/// Reuse the original complete, authenticated Partial -> Intermediate -> Final
/// sequence. RF tests add only their own exact producer/consumer witness.
pub(super) fn runtime_filter_grouped_utf8_fragment(nullable: bool) -> Fragment {
    let plan = grouped_reduction_plan(GroupedReductionFixture::Utf8Key(nullable)).unwrap();
    plan.fragments().values().next().unwrap().clone()
}
