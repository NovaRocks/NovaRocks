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

//! Retain the same sparse function sites, arguments and control for both request constructors.
use crate::*;
use arrow_schema::{DataType, Field};
use novarocks_expression_types::{ExprKind, PhysicalCallRequest};
use novarocks_function_types::FunctionArgument;
use novarocks_scalar_types::{
    CompileCheckpoints, CompileControlError, CompilePhase, PureCompileControl,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

pub const PHASE: CompilePhase = CompilePhase::Validate;
pub const CAUSES: [CompileControlError; 3] = [
    CompileControlError::Cancelled,
    CompileControlError::DeadlineExceeded,
    CompileControlError::ResourceExhausted,
];
#[derive(Default)]
pub struct Control {
    pub trace: Mutex<Vec<(CompilePhase, u32)>>,
    pub stop: Option<(usize, CompileControlError)>,
}
impl PureCompileControl for Control {
    fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
        assert_eq!(phase, PHASE);
        assert!(units <= 256);
        let mut trace = self.trace.lock().unwrap();
        if let Some((at, _)) = self.stop {
            assert!(trace.len() < at, "callback after the original refusal");
        }
        trace.push((phase, units));
        match self.stop.clone() {
            Some((at, cause)) if at == trace.len() => Err(cause),
            _ => Ok(()),
        }
    }
}
pub fn integer(nullable: bool) -> ValueType {
    ValueType::new(DataType::Int64, nullable)
}
pub fn policy() -> ConstantPolicy {
    ConstantPolicy {
        max_rows: 16,
        max_array_nodes: 32,
        max_logical_elements: 128,
        max_retained_buffer_bytes: 64 * 1024,
        max_type_depth: 16,
        max_type_nodes: 128,
        max_dictionary_depth: 8,
        max_metadata_bytes: 4096,
        max_library_validation_work: 1_000_000,
        max_library_validation_bytes: 1024 * 1024,
    }
}
pub fn request(arguments: Vec<FunctionArgument<ConstantReference>>) -> PhysicalCallRequest {
    PhysicalCallRequest {
        json_path: None,
        logical_argument_count: arguments.len(),
        arguments: arguments.into_boxed_slice(),
        expected_result_type: None,
    }
}
pub fn value(ty: ValueType) -> FunctionArgument<ConstantReference> {
    FunctionArgument::Value {
        value_type: ty,
        constant: None,
    }
}

pub fn nested(root_nullable: bool, child_nullable: bool, metadata: &str) -> ValueType {
    ValueType::new(
        DataType::Struct(
            vec![Arc::new(
                Field::new(
                    format!("original.child.{metadata}"),
                    DataType::Int64,
                    child_nullable,
                )
                .with_metadata(
                    [("source".to_owned(), metadata.to_owned())]
                        .into_iter()
                        .collect::<std::collections::HashMap<String, String>>(),
                ),
            )]
            .into(),
        ),
        root_nullable,
    )
}

fn source_values(
    builder: &mut crate::FragmentBuilder,
    node: NodeId,
    types: &[ValueType],
) -> Vec<ValueId> {
    let values = types
        .iter()
        .enumerate()
        .map(|(ordinal, ty)| {
            builder
                .add_value(
                    ty.clone(),
                    crate::ValueOrigin::NodeOutput {
                        node,
                        output_ordinal: ordinal as u32,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    // A real empty relation has declared typed output and no synthetic literals.
    builder
        .add_values(node, Box::default(), values.clone().into_boxed_slice())
        .unwrap();
    values
}
fn install_pure(builder: &mut crate::FragmentBuilder, node: NodeId) {
    if builder.construction_unit(node).is_none() {
        return;
    }
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let control = Control::default();
    let mut work = CompileCheckpoints::try_new(&control, PHASE).unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
}
fn relation_claim(
    site: PhysicalCallSite,
    ordinal: u32,
    kind: FunctionKind,
) -> crate::FrozenPhysicalCall {
    use novarocks_scalar_types::*;
    let context = RelationEffectContext::call(RelationCallId::new(ordinal));
    let (argument_control, instance_state) = match kind {
        FunctionKind::Aggregate => (
            ArgumentControl::Aggregate,
            FunctionInstanceState::AggregateInstance,
        ),
        FunctionKind::Window => (
            ArgumentControl::Window,
            FunctionInstanceState::WindowPartition,
        ),
        FunctionKind::Table => (ArgumentControl::Table, FunctionInstanceState::TableInstance),
        FunctionKind::Scalar => unreachable!("this fixture authors only relation declarations"),
    };
    crate::FrozenPhysicalCall {
        site,
        context,
        materialized_writer_input: None,
        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        effects: CallEffects {
            value_stability: FunctionVolatility::Immutable,
            own_row_error: if kind == FunctionKind::Table {
                FunctionIntrinsicRowError::NoRowError
            } else {
                FunctionIntrinsicRowError::NotRowEvaluated
            },
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control,
            instance_state,
            observable_effects: ObservableEffects::NONE,
            environment: Box::default(),
            proof_scope: CallProofScope::Relation(context.identity),
        },
    }
}
fn finish_relation(
    builder: crate::FragmentBuilder,
    node: NodeId,
    claims: Vec<crate::FrozenPhysicalCall>,
) -> Fragment {
    let fragment = builder
        .finish_structure(
            node,
            FragmentSink::Noop,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            &Control::default(),
            crate::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    fragment
        .with_calls_observed(claims, &Control::default())
        .unwrap()
}
// Each record is a real TableFunction node, with original Value roots in its
// checked unit. Later fixture nodes are explicitly zero-argument consumers.
// Lambda signature tests belong to the neutral scalar author below.
pub fn relation_fragment(id: u32, calls: Vec<(u32, Vec<ValueType>)>) -> Fragment {
    let mut builder = crate::FragmentBuilder::new(FragmentId::new(id));
    let source = NodeId::new(9);
    assert!(!calls.iter().any(|(id, _)| *id == source.get()));
    let source_types = calls
        .first()
        .map(|(_, types)| types.as_slice())
        .unwrap_or_default();
    let mut input_values = source_values(&mut builder, source, source_types);
    let mut input = source;
    let mut claims = Vec::new();
    for (ordinal, (id, types)) in calls.into_iter().enumerate() {
        let node = NodeId::new(id);
        assert!(ordinal == 0 || types.is_empty());
        let mut roots = Vec::new();
        for (&value, ty) in input_values.iter().zip(&types) {
            let draft = builder.unit(node).unwrap();
            let definition = draft.add(None, ty.clone(), ExprKind::input(value)).unwrap();
            roots.push(
                draft
                    .root(
                        definition,
                        novarocks_scalar_types::EvaluationDemand::Value,
                        novarocks_expression_types::RootScope::Port(0),
                    )
                    .unwrap(),
            );
        }
        assert_eq!(roots.len(), types.len());
        let output = builder
            .add_value(
                integer(false),
                crate::ValueOrigin::NodeOutput {
                    node,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        let properties = builder.node_output_properties(input).unwrap().clone();
        builder
            .insert_node_unchecked(PhysicalNode {
                expressions: None,
                id: node,
                inputs: Box::from([input]),
                required_inputs: Box::from([properties.clone()]),
                output_properties: properties,
                output: OutputPort {
                    node,
                    columns: Box::from([output]),
                },
                kind: NodeKind::TableFunction {
                    function: crate::BoundTableFunction::from_exact_signature(
                        FunctionId::try_new("fixture/static-request/table").unwrap(),
                        FunctionOverloadId::try_new("fixture/static-request/table-exact").unwrap(),
                        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                            types.into_iter().map(FunctionArgumentType::Value).collect(),
                        ),
                        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
                            integer(false),
                        ])),
                    ),
                    arguments: roots.into_boxed_slice(),
                    outputs: Box::from([crate::TableFunctionOutput::FunctionResult {
                        result_ordinal: 0,
                        value: output,
                    }]),
                    left_outer: false,
                },
            })
            .unwrap();
        install_pure(&mut builder, node);
        claims.push(relation_claim(
            PhysicalCallSite::Table { node },
            ordinal as u32,
            FunctionKind::Table,
        ));
        input = node;
        input_values = vec![output];
    }
    finish_relation(builder, input, claims)
}
pub fn key(id: u32) -> PhysicalCallSite {
    PhysicalCallSite::Table {
        node: NodeId::new(id),
    }
}

pub fn aggregate_fragment() -> Fragment {
    let mut builder = crate::FragmentBuilder::new(FragmentId::new(1));
    let input = NodeId::new(0);
    source_values(&mut builder, input, &[]);
    let node = NodeId::new(9);
    let mut calls = Vec::new();
    let mut output = Vec::new();
    for id in [u32::MAX, 7] {
        let id = AggregateCallId::new(id);
        let value = builder
            .add_value(
                integer(false),
                crate::ValueOrigin::AggregateResult { call: id },
            )
            .unwrap();
        output.push(value);
        calls.push(AggregateCall {
            filter_root: None,
            id,
            binding: AggregateBinding {
                function: novarocks_expression_types::BoundFunction::from_exact_signature(
                    FunctionId::try_new("fixture/static-request/aggregate").unwrap(),
                    FunctionOverloadId::try_new("fixture/static-request/aggregate-exact").unwrap(),
                    FunctionKind::Aggregate,
                    novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::default()),
                    integer(false),
                ),
                phase: AggregatePhase::Single,
                logical_argument_count: 0,
                merge_state: Some(crate::AggregateMergeBinding {
                    state_interpretation: None,
                    intermediate_type: integer(false),
                    state_format: AggregateStateFormatId::try_new("fixture/state/v1").unwrap(),
                    state_argument_contract:
                        novarocks_scalar_types::AggregateStateArgumentContract::ExactSignature,
                }),
            },
            arguments: Box::default(),
            distinct: false,
            order_by: Box::default(),
            output: value,
        });
    }
    let properties = builder.node_output_properties(input).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: output.into_boxed_slice(),
            },
            kind: NodeKind::Aggregate {
                group_by: Box::default(),
                calls: calls.into_boxed_slice(),
                grouping: AggregateGrouping::Complete,
                empty_groups: Box::new([]),
            },
        })
        .unwrap();
    let claims = (0..2)
        .map(|call| {
            relation_claim(
                PhysicalCallSite::Aggregate { node, call },
                call,
                FunctionKind::Aggregate,
            )
        })
        .collect();
    finish_relation(builder, node, claims)
}

// One logical input, one internal ORDER input and two distinct frame roots.
// Each occurrence has its own root even when it reads the same source column.
pub fn ordered_window_fragment() -> Fragment {
    let mut builder = crate::FragmentBuilder::new(FragmentId::new(1));
    let input = NodeId::new(0);
    let ty = integer(false);
    let values = source_values(&mut builder, input, &[ty.clone(), ty.clone()]);
    let node = NodeId::new(9);
    let draft = builder.unit(node).unwrap();
    let roots = values
        .iter()
        .chain(values.iter())
        .map(|value| {
            let definition = draft
                .add(None, ty.clone(), ExprKind::input(*value))
                .unwrap();
            draft
                .root(
                    definition,
                    novarocks_scalar_types::EvaluationDemand::Value,
                    novarocks_expression_types::RootScope::Port(0),
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let output = builder
        .add_value(
            ty.clone(),
            crate::ValueOrigin::NodeOutput {
                node,
                output_ordinal: 2,
            },
        )
        .unwrap();
    let binding = novarocks_expression_types::BoundFunction::from_exact_signature(
        FunctionId::try_new("fixture/window/ordered-aggregate").unwrap(),
        FunctionOverloadId::try_new("fixture/window/one-logical-one-order").unwrap(),
        FunctionKind::Aggregate,
        novarocks_scalar_types::TypedFactSlice::from_pure_boxed(Box::from([
            FunctionArgumentType::Value(ty.clone()),
            FunctionArgumentType::Value(ty.clone()),
        ])),
        ty.clone(),
    );
    let aggregate = AggregateBinding {
        function: binding.clone(),
        phase: AggregatePhase::Single,
        logical_argument_count: 1,
        merge_state: None,
    };
    let properties = builder.node_output_properties(input).unwrap().clone();
    builder
        .insert_node_unchecked(PhysicalNode {
            expressions: None,
            id: node,
            inputs: Box::from([input]),
            required_inputs: Box::from([properties.clone()]),
            output_properties: properties,
            output: OutputPort {
                node,
                columns: Box::from([values[0], values[1], output]),
            },
            kind: NodeKind::Window(crate::WindowSpec {
                partition_by: Box::default(),
                order_by: Box::default(),
                calls: Box::from([crate::WindowCallSpec {
                    binding,
                    arguments: Box::from([roots[0]]),
                    order_by: Box::from([crate::SortExpr {
                        expr: roots[1],
                        direction: crate::SortDirection::Ascending,
                        null_ordering: crate::NullOrdering::Last,
                    }]),
                    distinct: false,
                    frame: Some(crate::WindowFrame {
                        units: crate::WindowFrameUnits::Rows,
                        start: crate::WindowBound::Preceding(crate::WindowFrameOffset::Count(
                            roots[2],
                        )),
                        end: crate::WindowBound::Following(crate::WindowFrameOffset::Count(
                            roots[3],
                        )),
                        exclusion: crate::WindowFrameExclusion::CurrentRow,
                    }),
                    ignore_nulls: false,
                    aggregate_binding: Some(Box::new(aggregate)),
                    output,
                }]),
            }),
        })
        .unwrap();
    install_pure(&mut builder, node);
    finish_relation(
        builder,
        node,
        vec![relation_claim(
            PhysicalCallSite::Window { node, call: 0 },
            0,
            FunctionKind::Aggregate,
        )],
    )
}
