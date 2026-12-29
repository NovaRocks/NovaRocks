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

//! Build local aggregate calls and grouped TopN reductions with explicit state inputs.

use crate::testkit::plan::{connector_binding, encoded, metadata_relation, ty};
use crate::testkit::unit_fixture::DefinitionFixture;
use crate::*;
use arrow_schema::DataType;
use novarocks_connector_types::ConnectorCodecCategory;
use novarocks_expression_types::{BoundFunction, ExprKind};

#[derive(Clone, Copy)]
pub enum BindingDrift {
    None,
    Function,
    Overload,
    StateFormat,
}

pub fn properties(distribution: Distribution) -> PhysicalProperties {
    PhysicalProperties {
        local: crate::LocalLayout::Unknown,
        distribution,
        row_multiplicity: RowMultiplicity::SingleCopy,
        ordering: Box::default(),
    }
}

pub fn aggregate_binding(phase: AggregatePhase, drift: BindingDrift) -> AggregateBinding {
    let function_id = match drift {
        BindingDrift::Function => "builtin/test_count_other/v1",
        BindingDrift::None | BindingDrift::Overload | BindingDrift::StateFormat => {
            "builtin/test_count/v1"
        }
    };
    let overload = match drift {
        BindingDrift::Overload => "i64-state-other",
        BindingDrift::None | BindingDrift::Function | BindingDrift::StateFormat => "i64-state",
    };
    let state_format = match drift {
        BindingDrift::StateFormat => "test_count/state-v2",
        BindingDrift::None | BindingDrift::Function | BindingDrift::Overload => {
            "test_count/state-v1"
        }
    };
    AggregateBinding {
        function: BoundFunction {
            legacy_metadata: Some(novarocks_expression_types::LegacyBindingMetadata {
                semantic_parameters: Box::default(),
                volatility: FunctionVolatility::Immutable,
                argument_evaluation: FunctionArgumentEvaluation::Eager,
                failure_behavior: FunctionFailureBehavior::Propagate,
                intrinsic_row_error:
                    novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
            }),
            function_id: FunctionId::try_new(function_id).unwrap(),
            overload: FunctionOverloadId::try_new(overload).unwrap(),
            kind: FunctionKind::Aggregate,
            argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                FunctionArgumentType::Value(ty(DataType::Int64, false)),
            ])),
            result_type: ty(DataType::Int64, false),
        },
        phase,
        logical_argument_count: 1,
        merge_state: Some(crate::AggregateMergeBinding {
            state_interpretation: None,
            state_argument_contract:
                novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
            intermediate_type: ty(DataType::Binary, false),
            state_format: AggregateStateFormatId::try_new(state_format).unwrap(),
        }),
    }
}

pub fn add_connector_scan(
    builder: &mut FragmentBuilder,
    field_types: &[ValueType],
    output_properties: PhysicalProperties,
) -> (NodeId, Vec<ValueId>) {
    let binding = connector_binding();
    let scan = builder.reserve_node_id().unwrap();
    let columns = field_types
        .iter()
        .enumerate()
        .map(|(ordinal, _)| ConnectorColumnReference {
            column_payload: encoded(
                &binding,
                ConnectorCodecCategory::ReadColumn,
                u8::try_from(ordinal + 31).unwrap(),
            ),
        })
        .collect::<Vec<_>>();
    let values = columns
        .iter()
        .zip(field_types)
        .map(|(column, value_type)| {
            builder
                .add_value(
                    value_type.clone(),
                    ValueOrigin::ConnectorField {
                        scan_node: scan,
                        field: column.clone(),
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let mut relation = metadata_relation(&binding, columns[0].clone());
    let Relation::Metadata(metadata) = &mut relation else {
        unreachable!();
    };
    metadata.schema = columns
        .iter()
        .zip(field_types)
        .map(|(column, value_type)| RelationField {
            column: column.clone(),
            ty: value_type.clone(),
        })
        .collect::<Vec<_>>()
        .into_boxed_slice();
    metadata.provided_properties = output_properties.clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: scan,
            inputs: Box::default(),
            required_inputs: Box::default(),
            output_properties,
            output: OutputPort {
                node: scan,
                columns: values.clone().into_boxed_slice(),
            },
            kind: NodeKind::Scan {
                occurrence: ConnectorReadOccurrenceId::new(scan.get()),
                relation: Box::new(relation),
                connector_outputs: columns
                    .into_iter()
                    .zip(values.iter().copied())
                    .collect::<Vec<_>>()
                    .into_boxed_slice(),
                residuals: Box::default(),
            },
        })
        .unwrap();
    (scan, values)
}

pub fn add_aggregate(
    builder: &mut FragmentBuilder,
    input: NodeId,
    group_inputs: &[ValueId],
    argument: ValueId,
    phase: AggregatePhase,
    drift: BindingDrift,
    distinct: bool,
    call_id: AggregateCallId,
    input_properties: PhysicalProperties,
) -> (NodeId, Vec<ValueId>) {
    add_aggregate_with_grouping(
        builder,
        input,
        group_inputs,
        argument,
        phase,
        drift,
        distinct,
        call_id,
        input_properties,
        if phase.produces_final_result() {
            AggregateGrouping::Complete
        } else {
            AggregateGrouping::Partial
        },
    )
}

pub fn add_aggregate_with_grouping(
    builder: &mut FragmentBuilder,
    input: NodeId,
    group_inputs: &[ValueId],
    argument: ValueId,
    phase: AggregatePhase,
    drift: BindingDrift,
    distinct: bool,
    call_id: AggregateCallId,
    input_properties: PhysicalProperties,
    grouping: AggregateGrouping,
) -> (NodeId, Vec<ValueId>) {
    let node = builder.reserve_node_id().unwrap();
    let group_by = group_inputs
        .iter()
        .map(|value| {
            let expression = builder
                .define(
                    node,
                    builder.value(*value).unwrap().ty.clone(),
                    ExprKind::input(*value),
                )
                .unwrap();
            let root = builder.root_definition(
                node,
                expression,
                novarocks_scalar_types::EvaluationDemand::Value,
                novarocks_expression_types::RootScope::Port(0),
            );
            (root, *value)
        })
        .collect::<Vec<_>>();
    let argument_type = if phase.consumes_logical_arguments() {
        ty(DataType::Int64, false)
    } else {
        ty(DataType::Binary, false)
    };
    let argument_expression = builder
        .define(node, argument_type, ExprKind::input(argument))
        .unwrap();
    let argument_expression = builder.root_definition(
        node,
        argument_expression,
        novarocks_scalar_types::EvaluationDemand::Value,
        novarocks_expression_types::RootScope::Port(0),
    );
    let binding = aggregate_binding(phase, drift);
    let output_type = if phase.produces_final_result() {
        binding.function.result_type.clone()
    } else {
        binding
            .merge_state
            .as_ref()
            .unwrap()
            .intermediate_type
            .clone()
    };
    let output_origin = if phase.produces_final_result() {
        ValueOrigin::AggregateResult { call: call_id }
    } else {
        ValueOrigin::AggregateState {
            call: call_id,
            phase,
        }
    };
    let output = builder.add_value(output_type, output_origin).unwrap();
    let output_distribution = match input_properties.distribution {
        Distribution::Singleton => Distribution::Singleton,
        Distribution::Unconstrained
        | Distribution::RoundRobin
        | Distribution::Broadcast
        | Distribution::Hash { .. }
        | Distribution::ConditionalKey { .. }
        | Distribution::BucketShuffle { .. } => Distribution::Unconstrained,
    };
    let mut columns = group_inputs.to_vec();
    columns.push(output);
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([input_properties]),
            output_properties: properties(output_distribution),
            output: OutputPort {
                node,
                columns: columns.clone().into_boxed_slice(),
            },
            kind: NodeKind::Aggregate {
                group_by: group_by.into_boxed_slice(),
                calls: Box::from([AggregateCall {
                    filter_root: None,
                    id: call_id,
                    binding,
                    arguments: Box::from([argument_expression]),
                    distinct,
                    order_by: Box::default(),
                    output,
                }]),
                grouping,
                empty_groups: Box::new([]),
            },
        })
        .unwrap();
    (node, columns)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupedTopNFixture {
    Valid,
    MissingState,
    ReusedState,
    DuplicateState,
    RepeatedPort,
    RankState,
    WrongPhase,
    Distinct,
    Offset,
}

/// Construct a real Partial producer and a direct grouped TopN. Publication
/// tests attach their original requests and effects to the checked structure.
pub fn grouped_topn_structure(
    key_type: ValueType,
    case: GroupedTopNFixture,
) -> Result<Fragment, ValidationErrors> {
    use novarocks_expression_types::RootScope;
    use novarocks_scalar_types::EvaluationDemand;
    let mut builder = FragmentBuilder::new(FragmentId::new(811));
    let singleton = properties(Distribution::Singleton);
    let (scan, columns) = add_connector_scan(
        &mut builder,
        &[key_type.clone(), ty(DataType::Int64, false)],
        singleton.clone(),
    );
    let (mut partial, outputs) = add_aggregate(
        &mut builder,
        scan,
        &columns[..1],
        columns[1],
        AggregatePhase::Partial,
        BindingDrift::None,
        false,
        AggregateCallId::new(811),
        singleton.clone(),
    );
    let key = outputs[0];
    let state = outputs[1];
    let state_type = ty(DataType::Binary, false);
    if case == GroupedTopNFixture::RepeatedPort {
        let projection = builder.reserve_node_id().unwrap();
        let pairs = [key, state].map(|id| {
            let ty = builder.value(id).unwrap().ty.clone();
            let expr = builder.define(projection, ty, ExprKind::input(id)).unwrap();
            (
                builder.root_definition(
                    projection,
                    expr,
                    EvaluationDemand::Value,
                    RootScope::Port(0),
                ),
                id,
            )
        });
        builder
            .add_project(
                projection,
                partial,
                Box::new(pairs),
                Box::new([key, state, state]),
            )
            .unwrap();
        partial = projection;
    }
    let topn = builder.reserve_node_id().unwrap();
    let key_expr = builder
        .define(topn, key_type, ExprKind::input(key))
        .unwrap();
    let mut columns = vec![key];
    let mut calls = Vec::new();
    let mut ordered = (key, key_expr);
    if case != GroupedTopNFixture::MissingState {
        let expr = builder
            .define(topn, state_type.clone(), ExprKind::input(state))
            .unwrap();
        if case == GroupedTopNFixture::RankState {
            ordered = (state, expr);
        }
        let phase = if case == GroupedTopNFixture::WrongPhase {
            AggregatePhase::Partial
        } else {
            AggregatePhase::Intermediate
        };
        for index in 0..=u32::from(case == GroupedTopNFixture::DuplicateState) {
            let id = AggregateCallId::new(812 + index);
            let output = if case == GroupedTopNFixture::ReusedState {
                state
            } else {
                builder
                    .add_value(
                        state_type.clone(),
                        ValueOrigin::AggregateState { call: id, phase },
                    )
                    .unwrap()
            };
            let argument =
                builder.root_definition(topn, expr, EvaluationDemand::Value, RootScope::Port(0));
            calls.push(AggregateCall {
                filter_root: None,
                id,
                binding: aggregate_binding(phase, BindingDrift::None),
                arguments: Box::new([argument]),
                distinct: case == GroupedTopNFixture::Distinct,
                order_by: Box::default(),
                output,
            });
            columns.push(output);
        }
    }
    let group =
        builder.root_definition(topn, key_expr, EvaluationDemand::Value, RootScope::Port(0));
    let order =
        builder.root_definition(topn, ordered.1, EvaluationDemand::Value, RootScope::Port(0));
    let direction = SortDirection::Ascending;
    let null_ordering = NullOrdering::Last;
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: topn,
            inputs: Box::new([partial]),
            required_inputs: Box::new([singleton.clone()]),
            output_properties: PhysicalProperties {
                ordering: Box::new([OrderingKey {
                    value: ordered.0,
                    direction,
                    null_ordering,
                }]),
                ..singleton
            },
            output: OutputPort {
                node: topn,
                columns: columns.into_boxed_slice(),
            },
            kind: NodeKind::TopN {
                order_by: Box::new([SortExpr {
                    expr: order,
                    direction,
                    null_ordering,
                }]),
                limit: 1,
                offset: u64::from(case == GroupedTopNFixture::Offset),
                phase: TopNPhase::Partial,
                reduction: TopNReduction::GroupedStates {
                    group_by: Box::new([(group, key)]),
                    calls: calls.into_boxed_slice(),
                    comparator: OrderedComparisonAlgorithm::ScalarOrderV1,
                },
            },
        })
        .unwrap();
    builder.finish_fixture_structure(
        topn,
        FragmentSink::Noop,
        crate::testkit::plan::dop(),
        StagePlacementPolicy::Singleton,
    )
}
