// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Table function lowering: the argument Project, the local TableFunction,
//! its prepared call and its channels. Every binding comes from the real
//! builtin UNNEST resolver and the frozen call effects from a fresh
//! preparation by its installed owner, as the FE freezes them.

use crate::testkit::units::{PureUnitFixture, install_pure_unit};
use crate::{FragmentCompileError, compile_fragment, validate_fragment_connectors};
use arrow_array::types::Int64Type;
use arrow_array::{Array, ListArray, StructArray};
use arrow_schema::{DataType, Field};
use novarocks_connector_api::PureConnectorProgramCatalog;
use novarocks_expression_types::{ExprKind, LegacyBindingMetadata, PhysicalCallRequest, RootScope};
use novarocks_functions::{
    CallEffectInput, ConstantPool, FunctionArgument, FunctionBindingRequest, FunctionKind,
    FunctionResultType, PureCallPreparation, PureEngineFunctionCatalog, ScopedRelationalEffects,
};
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::{
    BoundTableFunction, ConstantPoolId, ConstantPools, ConstantReference, Fragment,
    FragmentBuilder, FragmentCuts, FragmentId, FragmentPackage, FragmentPackageInput, FragmentSink,
    FrozenPhysicalCall, FunctionArgumentType, NodeId, NodeKind, OutputPort, PhysicalCallSite,
    PhysicalNode, PhysicalProperties, PipelineDopDomain, PlanVersionId, ResultField, ResultPort,
    StaticFunctionArgument, TableFunctionOutput, ValueId, ValueOrigin, passthrough_requirement,
};
use novarocks_scalar_types::{
    CallProofScope, CompileControlError, CompilePhase, DecimalOverflowPolicy, ExpressionEffects,
    FunctionValueType, PureCompileControl, RelationCallId, RelationEffectContext,
    SemanticParameters,
};
use std::collections::BTreeMap;
use std::sync::Arc;

const VALUES: NodeId = NodeId::new(1);
pub const TABLE: NodeId = NodeId::new(2);
/// The fixture relation author assigns one real fragment-local call identity.
const RELATIONAL_CALL: u32 = 1_000_000;
const POLICY: DecimalOverflowPolicy = DecimalOverflowPolicy::ReportError;

pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

pub fn int64(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, nullable)
}

pub fn list_type() -> FunctionValueType {
    FunctionValueType::new(
        DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
        true,
    )
}

/// One row: its key and one optional array per list column.
type Row = (i64, [Option<Vec<Option<i64>>>; 2]);

/// One output occurrence of the table function.
#[derive(Clone, Copy)]
pub enum Out {
    Ordinality,
    Key,
    Result(u32),
}

pub struct Shape {
    pub lists: usize,
    pub left_outer: bool,
    pub outputs: Vec<Out>,
    /// A table function with no outer input reads one constant list.
    pub standalone: bool,
}
impl Shape {
    pub fn inner(outputs: Vec<Out>) -> Self {
        Self {
            lists: 1,
            left_outer: false,
            outputs,
            standalone: false,
        }
    }
}

pub struct Fixture {
    pub package: Arc<FragmentPackage>,
    pub output: Vec<ValueId>,
}

/// `Values(k, l0, l1, ...)` and `TableFunction(UNNEST(l0, l1, ...))` with the
/// shape's outputs, published through a Result sink.
pub fn fixture(shape: &Shape, catalog: &PureEngineFunctionCatalog) -> Fixture {
    collection_fixture(shape, catalog, false)
}

pub fn row_fixture(shape: &Shape, catalog: &PureEngineFunctionCatalog) -> Fixture {
    collection_fixture(shape, catalog, true)
}

fn collection_fixture(
    shape: &Shape,
    catalog: &PureEngineFunctionCatalog,
    row_items: bool,
) -> Fixture {
    let ty = if row_items {
        let row = DataType::Struct(
            vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Int64, true),
            ]
            .into(),
        );
        FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", row, true))),
            true,
        )
    } else {
        list_type()
    };
    let rows: [Row; 3] = [
        (1, [Some(vec![Some(10), Some(11)]), Some(vec![Some(7)])]),
        (2, [None, Some(vec![])]),
        (3, [Some(vec![]), None]),
    ];
    let mut constants = ConstantPools::empty();
    for list in 0..shape.lists.max(1) {
        let array = ListArray::from_iter_primitive::<Int64Type, _, _>(
            rows.iter().map(|(_, lists)| lists[list].clone()),
        );
        let array = if row_items {
            let DataType::List(item) = ty.data_type() else {
                unreachable!()
            };
            let DataType::Struct(fields) = item.data_type() else {
                unreachable!()
            };
            let elements = StructArray::new(
                fields.clone(),
                vec![array.values().clone(), array.values().clone()],
                None,
            );
            ListArray::new(
                item.clone(),
                array.offsets().clone(),
                Arc::new(elements),
                array.nulls().cloned(),
            )
        } else {
            array
        };
        let pool = ConstantPool::try_new(
            Arc::new(ty.try_to_field("analyzed").unwrap()),
            ty.clone(),
            array.to_data(),
            crate::testkit::options().constants,
            CompilePhase::Validate,
            &Control,
        )
        .unwrap();
        constants
            .insert(ConstantPoolId::new(u32::try_from(list).unwrap()), pool)
            .unwrap();
    }
    let mut builder = FragmentBuilder::new(FragmentId::new(83));
    let mut key = None;
    let mut list_values = Vec::new();
    if !shape.standalone {
        let k = builder
            .add_value(
                int64(false),
                ValueOrigin::NodeOutput {
                    node: VALUES,
                    output_ordinal: 0,
                },
            )
            .unwrap();
        for list in 0..shape.lists {
            list_values.push(
                builder
                    .add_value(
                        ty.clone(),
                        ValueOrigin::NodeOutput {
                            node: VALUES,
                            output_ordinal: u32::try_from(list + 1).unwrap(),
                        },
                    )
                    .unwrap(),
            );
        }
        let mut cells = Vec::new();
        for (row, (k, _)) in rows.iter().enumerate() {
            let mut cell = vec![
                builder
                    .scoped_value_root(
                        VALUES,
                        int64(false),
                        crate::testkit::constants::i64(
                            &mut constants,
                            &int64(false),
                            *k,
                            crate::testkit::options().constants,
                        ),
                        RootScope::AllPorts,
                    )
                    .unwrap(),
            ];
            for list in 0..shape.lists {
                cell.push(
                    builder
                        .scoped_value_root(
                            VALUES,
                            ty.clone(),
                            ExprKind::Constant(ConstantReference {
                                pool: ConstantPoolId::new(u32::try_from(list).unwrap()),
                                ordinal: u32::try_from(row).unwrap(),
                            }),
                            RootScope::AllPorts,
                        )
                        .unwrap(),
                );
            }
            cells.push(cell.into_boxed_slice());
        }
        let mut columns = vec![k];
        columns.extend(list_values.iter().copied());
        builder
            .add_values(VALUES, cells.into_boxed_slice(), columns.into_boxed_slice())
            .unwrap();
        key = Some(k);
    }
    // The real UNNEST binding for the actual argument types.
    let request = (0..shape.lists)
        .map(|_| FunctionArgument::Value {
            value_type: ty.clone(),
            constant: None,
        })
        .collect::<Vec<_>>();
    let bound = catalog
        .metadata()
        .resolve_bound_user(
            "unnest",
            FunctionKind::Table,
            FunctionBindingRequest {
                arguments: &request,
                logical_argument_count: request.len(),
                expected_result_type: None,
            },
            &Control,
        )
        .unwrap();
    let FunctionResultType::Relation(results) = &bound.selected.result_type else {
        panic!("UNNEST binds a relation")
    };
    let mut function = BoundTableFunction::from_exact_signature(
        bound.function_id.clone(),
        bound.selected.overload.clone(),
        bound.selected.argument_types.clone(),
        results.clone(),
    );
    function.legacy_metadata = Some(LegacyBindingMetadata {
        volatility: bound.semantics.volatility,
        argument_evaluation: bound.semantics.argument_evaluation,
        failure_behavior: bound.semantics.failure_behavior,
        intrinsic_row_error: bound.semantics.intrinsic_row_error,
        semantic_parameters: Box::default(),
    });
    let arguments = (0..shape.lists)
        .map(|list| {
            let kind = match key {
                Some(_) => ExprKind::input(list_values[list]),
                None => ExprKind::Constant(ConstantReference {
                    pool: ConstantPoolId::new(0),
                    ordinal: 0,
                }),
            };
            builder
                .scoped_value_root(
                    TABLE,
                    ty.clone(),
                    kind,
                    if shape.standalone {
                        RootScope::AllPorts
                    } else {
                        RootScope::Port(0)
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let mut outputs = Vec::new();
    let mut columns = Vec::new();
    for (ordinal, out) in shape.outputs.iter().enumerate() {
        let output = match out {
            Out::Key => TableFunctionOutput::PassThrough(key.expect("pass-through needs an input")),
            Out::Ordinality => {
                let value = builder
                    .add_value(
                        int64(true),
                        ValueOrigin::NodeOutput {
                            node: TABLE,
                            output_ordinal: u32::try_from(ordinal).unwrap(),
                        },
                    )
                    .unwrap();
                TableFunctionOutput::Ordinality(value)
            }
            Out::Result(result) => {
                let mut ty = results[*result as usize].clone();
                ty = ty.with_nullable(ty.nullable() || shape.left_outer).unwrap();
                let value = builder
                    .add_value(
                        ty,
                        ValueOrigin::NodeOutput {
                            node: TABLE,
                            output_ordinal: u32::try_from(ordinal).unwrap(),
                        },
                    )
                    .unwrap();
                TableFunctionOutput::FunctionResult {
                    result_ordinal: *result,
                    value,
                }
            }
        };
        columns.push(output.value());
        outputs.push(output);
    }
    let (inputs, required_inputs, output_properties) = if shape.standalone {
        (
            Box::default(),
            Box::default(),
            PhysicalProperties {
                local: novarocks_physical_plan::LocalLayout::Unknown,
                distribution: novarocks_physical_plan::Distribution::Singleton,
                row_multiplicity: novarocks_physical_plan::RowMultiplicity::SingleCopy,
                ordering: Box::default(),
            },
        )
    } else {
        let input = builder.node_output_properties(VALUES).unwrap().clone();
        (
            Box::from([VALUES]),
            Box::from([passthrough_requirement(&input)]),
            PhysicalProperties {
                local: input.local.clone(),
                distribution: input.distribution.clone(),
                row_multiplicity: input.row_multiplicity,
                ordering: Box::default(),
            },
        )
    };
    builder
        .insert_node_unchecked(PhysicalNode {
            id: TABLE,
            expressions: None,
            inputs,
            required_inputs,
            output_properties,
            output: OutputPort {
                node: TABLE,
                columns: columns.clone().into_boxed_slice(),
            },
            kind: NodeKind::TableFunction {
                function: function.clone(),
                arguments: arguments.into_boxed_slice(),
                outputs: outputs.into_boxed_slice(),
                left_outer: shape.left_outer,
            },
        })
        .unwrap();
    for node in [VALUES, TABLE] {
        install_pure_unit(&mut builder, node);
    }
    let fragment = builder
        .finish_structure(
            TABLE,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            &Control,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap();
    // The original relational request: its bound Value arguments.
    let mut entries = fragment
        .call_requests()
        .entries()
        .iter()
        .map(|(definition, request)| (*definition, request.clone()))
        .collect::<Vec<_>>();
    entries.push((
        PhysicalCallSite::Table { node: TABLE },
        PhysicalCallRequest {
            json_path: None,
            arguments: function
                .argument_types
                .iter()
                .map(|argument| match argument {
                    FunctionArgumentType::Value(value_type) => StaticFunctionArgument::Value {
                        value_type: value_type.clone(),
                        constant: None,
                    },
                    FunctionArgumentType::Lambda { .. }
                    | FunctionArgumentType::CandidateGroup { .. } => panic!("UNNEST takes values"),
                })
                .collect(),
            logical_argument_count: function.argument_types.len(),
            expected_result_type: None,
        },
    ));
    let fragment = fragment
        .with_call_requests_observed(entries, &Control)
        .unwrap();
    let package = package(catalog, fragment, constants, &function, &request);
    Fixture {
        package,
        output: columns,
    }
}

fn package(
    catalog: &PureEngineFunctionCatalog,
    fragment: Fragment,
    constants: ConstantPools,
    function: &BoundTableFunction,
    request: &[FunctionArgument],
) -> Arc<FragmentPackage> {
    let context = RelationEffectContext::call(RelationCallId::new(RELATIONAL_CALL));
    let NodeKind::TableFunction { arguments, .. } = &fragment.nodes()[&TABLE].kind else {
        unreachable!()
    };
    let argument_uses = arguments
        .iter()
        .map(|root| {
            Some(
                fragment.nodes()[&TABLE]
                    .expressions
                    .as_ref()
                    .unwrap()
                    .root_use(*root)
                    .unwrap(),
            )
        })
        .collect::<Vec<_>>();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let selection = Arc::new(novarocks_functions::FunctionBindingSelection {
        overload: function.overload.clone(),
        argument_types: function.argument_types.clone(),
        result_type: FunctionResultType::Relation(function.result_types.clone()),
        aggregate: None,
    });
    let token = catalog
        .prepare_fresh(
            CallEffectInput {
                context: context.into(),
                argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(
                    &argument_uses,
                ),
                function_id: &function.function_id,
                kind: FunctionKind::Table,
                selected: selection.as_ref(),
                request: FunctionBindingRequest {
                    arguments: request,
                    logical_argument_count: request.len(),
                    expected_result_type: None,
                },
                environment: &[],
                parameters: &parameters,
                decimal_overflow_policy: POLICY,
                proof_scope: CallProofScope::Relation(context.identity),
            },
            Arc::clone(&selection),
            PureCallPreparation::Table {
                arguments: ScopedRelationalEffects::primitive(
                    context,
                    ExpressionEffects::PURE_VALUE,
                ),
            },
            &Control,
        )
        .unwrap_or_else(|error| panic!("fixture table call prepares: {error}"));
    let fragment = fragment
        .with_calls_observed(
            vec![FrozenPhysicalCall {
                materialized_writer_input: None,
                site: PhysicalCallSite::Table { node: TABLE },
                context,
                effects: token.call_contract().effects().clone(),
                decimal_overflow_policy: POLICY,
            }],
            &Control,
        )
        .unwrap();
    let output = fragment.nodes()[&fragment.root()].output.clone();
    let result = ResultPort {
        fragment: fragment.id(),
        output: output.clone(),
        fields: output
            .columns
            .iter()
            .enumerate()
            .map(|(ordinal, value)| ResultField {
                domain: novarocks_physical_plan::ResultValueDomain::Plain,
                name: format!("c{ordinal}").into_boxed_str(),
                alias: None,
                value: *value,
                ty: fragment.values()[value].ty.clone(),
            })
            .collect::<Vec<_>>()
            .into_boxed_slice(),
    };
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                constants,

                version: PlanVersionId::try_new([83; 16]).unwrap(),
                fragment,
                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters,
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                layouts: Default::default(),
            },
            crate::testkit::ADMISSION,
            &Control,
        )
        .unwrap_or_else(|error| panic!("table function package publishes: {error:?}")),
    )
}

pub fn try_compile(
    package: Arc<FragmentPackage>,
    catalog: &PureEngineFunctionCatalog,
) -> Result<LocalProgram, FragmentCompileError> {
    let connectors =
        PureConnectorProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let validated = validate_fragment_connectors(package, &connectors, &Control).unwrap();
    compile_fragment(validated, catalog, crate::testkit::options(), &Control)
}
