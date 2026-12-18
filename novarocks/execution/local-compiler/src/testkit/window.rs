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

//! Window lowering: the analytic Sort, the local Analytic with one prepared
//! call per physical relation call, unchanged unit-local argument occurrences,
//! constant-only frame offsets, per-call frames and refusals. Every binding
//! comes from the real builtin resolver over a sealed subset of the real
//! catalogue, and each call's frozen effects from a fresh preparation by its
//! installed owner, as the FE freezes them.

use crate::{FragmentCompileError, compile_fragment, validate_fragment_providers};
use arrow_array::{Array, Int64Array};
use arrow_schema::{DataType, Field};
use novarocks_connector_api::PureProviderProgramCatalog;
use novarocks_expression_types::{
    BoundFunction, ExprKind, PhysicalCallRequest, RootOrdinal, RootScope,
};
use novarocks_functions::{
    AggregateKernelPhase, AggregatePreparationOptions, AggregateWindowPreparationOptions,
    CallEffectInput, ConstantPool, FunctionArgument, FunctionBindingRequest, FunctionKind,
    FunctionResultType, PureCallPreparation, PureEngineFunctionCatalog, ScopedRelationalEffects,
    WindowCallOptions,
};
use novarocks_local_program::LocalProgram;
use novarocks_physical_plan::{
    AggregateBinding, AggregatePhase, ConstantPoolId, ConstantPools, ConstantReference,
    FragmentBuilder, FragmentCuts, FragmentId, FragmentPackage, FragmentPackageInput, FragmentSink,
    FrozenFragmentPruning, FrozenPhysicalCall, FunctionArgumentType, NodeId, NodeKind,
    NullOrdering, PhysicalCallSite, PipelineDopDomain, PlanLimits, PlanVersionId, ResultField,
    ResultPort, SortDirection, SortExpr, SortMode, StaticFunctionArgument, ValueOrigin,
    WindowCallSpec, WindowSpec,
};
use novarocks_scalar_types::{
    CallProofScope, CompileCheckpoints, CompileControlError, CompilePhase, DecimalOverflowPolicy,
    EvaluationDemand, ExpressionEffects, FunctionValueType, PureCompileControl, RelationCallId,
    RelationEffectContext, SemanticParameters, WindowBound, WindowFrame, WindowFrameExclusion,
    WindowFrameUnits,
};
use std::collections::BTreeMap;
use std::sync::Arc;

pub const VALUES: NodeId = NodeId::new(0);
pub const SORT: NodeId = NodeId::new(1);
pub const WINDOW: NodeId = NodeId::new(2);
pub const POLICY: DecimalOverflowPolicy = DecimalOverflowPolicy::ReportError;
pub const CONSTANT_POOL: u32 = 7;
pub const P: usize = 0;
pub const O: usize = 1;
pub const X: usize = 2;

pub struct Control;
impl PureCompileControl for Control {
    fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
        Ok(())
    }
}

/// A sealed subset of the real builtin catalogue holding exactly the named
/// definitions, each installed record read from the definition's own owner.
pub fn catalog(metadata: &novarocks_functions::EngineFunctionCatalog) -> PureEngineFunctionCatalog {
    crate::testkit::catalogue::relational(
        metadata,
        &[
            ("row_number", FunctionKind::Window),
            ("first_value", FunctionKind::Window),
            ("last_value", FunctionKind::Window),
            ("lead", FunctionKind::Window),
            ("count", FunctionKind::Aggregate),
            ("sum", FunctionKind::Aggregate),
            ("min", FunctionKind::Aggregate),
            ("max", FunctionKind::Aggregate),
        ],
    )
}

#[derive(Clone, Copy)]
pub enum Arg {
    Column(usize),
    Constant(i64),
}

#[derive(Clone)]
pub struct Call {
    pub name: &'static str,
    pub kind: FunctionKind,
    pub args: Vec<Arg>,
    pub frame: Option<(WindowFrameUnits, WindowBound<u64>, WindowBound<u64>)>,
    pub ignore_nulls: bool,
    pub distinct: bool,
    /// One function ORDER BY channel over `x`, appended to the binding.
    pub function_order: bool,
    /// Bound by the relational metadata, which installs no pure owner
    /// for it; its frozen effects are the declared aggregate effects.
    pub uninstalled: bool,
}
impl Call {
    pub fn window(name: &'static str, args: &[Arg]) -> Self {
        Self {
            name,
            kind: FunctionKind::Window,
            args: args.to_vec(),
            frame: None,
            ignore_nulls: false,
            distinct: false,
            function_order: false,
            uninstalled: false,
        }
    }
    pub fn aggregate(name: &'static str, args: &[Arg]) -> Self {
        Self {
            kind: FunctionKind::Aggregate,
            ..Self::window(name, args)
        }
    }
    pub fn uninstalled_aggregate(name: &'static str, args: &[Arg]) -> Self {
        Self {
            uninstalled: true,
            ..Self::aggregate(name, args)
        }
    }
    pub fn framed(
        mut self,
        units: WindowFrameUnits,
        start: WindowBound<u64>,
        end: WindowBound<u64>,
    ) -> Self {
        self.frame = Some((units, start, end));
        self
    }
}

/// `PARTITION BY p` when `partitioned`, `ORDER BY o` when `ordered`.
pub struct Shape {
    pub partitioned: bool,
    pub ordered: bool,
    pub calls: Vec<Call>,
}

pub fn int64(nullable: bool) -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, nullable)
}

fn ascending(expr: RootOrdinal) -> SortExpr {
    SortExpr {
        expr,
        direction: SortDirection::Ascending,
        null_ordering: NullOrdering::First,
    }
}

trait RootFixture {
    fn add_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
        scope: RootScope,
    ) -> Result<RootOrdinal, novarocks_expression_types::UnitError>;
}
impl RootFixture for FragmentBuilder {
    fn add_root(
        &mut self,
        node: NodeId,
        ty: FunctionValueType,
        kind: ExprKind,
        scope: RootScope,
    ) -> Result<RootOrdinal, novarocks_expression_types::UnitError> {
        let draft = self
            .unit(node)
            .expect("fixture node must keep its original draft");
        let definition = draft.add(None, ty, kind)?;
        draft.root(definition, EvaluationDemand::Value, scope)
    }
}
fn install_pure_unit(builder: &mut FragmentBuilder, node: NodeId) {
    if builder.construction_unit(node).is_none() {
        return;
    }
    let ports = builder.node_ports(node).unwrap();
    let draft = builder.take_unit_builder(node).unwrap();
    let mut work = CompileCheckpoints::try_new(&Control, CompilePhase::Validate).unwrap();
    let unit = draft
        .seal(ports, &mut work)
        .unwrap()
        .finish(BTreeMap::new(), &mut work)
        .unwrap();
    work.finish().unwrap();
    builder.install_unit(node, Arc::new(unit)).unwrap();
}

pub fn package(
    metadata: &novarocks_functions::EngineFunctionCatalog,
    shape: &Shape,
    catalog: &PureEngineFunctionCatalog,
) -> Arc<FragmentPackage> {
    let mut pools = ConstantPools::empty();
    let mut builder = FragmentBuilder::new(FragmentId::new(47));
    let columns = (0..3)
        .map(|ordinal| {
            builder
                .add_value(
                    int64(true),
                    ValueOrigin::NodeOutput {
                        node: VALUES,
                        output_ordinal: ordinal,
                    },
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    let cells = [[Some(1), Some(2), Some(3)], [Some(1), None, None]]
        .iter()
        .map(|row| {
            row.iter()
                .map(|cell| {
                    builder
                        .add_root(
                            VALUES,
                            int64(true),
                            match cell {
                                Some(value) => crate::testkit::constants::i64(
                                    &mut pools,
                                    &int64(true),
                                    *value,
                                    crate::testkit::options().constants,
                                ),
                                None => crate::testkit::constants::null(
                                    &mut pools,
                                    &int64(true),
                                    crate::testkit::options().constants,
                                ),
                            },
                            RootScope::AllPorts,
                        )
                        .unwrap()
                })
                .collect::<Box<[_]>>()
        })
        .collect::<Box<[_]>>();
    builder
        .add_values(VALUES, cells, columns.clone().into_boxed_slice())
        .unwrap();
    let constants = shape
        .calls
        .iter()
        .flat_map(|call| call.args.iter())
        .filter_map(|arg| match arg {
            Arg::Constant(value) => Some(*value),
            Arg::Column(_) => None,
        })
        .collect::<Vec<_>>();
    let pool = (!constants.is_empty()).then(|| {
        ConstantPool::try_new(
            Arc::new(Field::new("window.constants", DataType::Int64, false)),
            int64(false),
            Int64Array::from(constants.clone()).into_data(),
            crate::testkit::options().constants,
            CompilePhase::Validate,
            &Control,
        )
        .unwrap()
    });
    if let Some(pool) = &pool {
        pools
            .insert(ConstantPoolId::new(CONSTANT_POOL), pool.clone())
            .unwrap();
    }
    let pool_value = |ordinal: u32| pool.as_ref().unwrap().value(ordinal).unwrap();
    let key = |builder: &mut FragmentBuilder, owner, column: usize| {
        ascending(
            builder
                .add_root(
                    owner,
                    int64(true),
                    ExprKind::input(columns[column]),
                    RootScope::Port(0),
                )
                .unwrap(),
        )
    };
    let order = if shape.ordered {
        Box::from([key(&mut builder, SORT, O)])
    } else {
        Box::default()
    };
    let mode = if shape.partitioned {
        SortMode::Analytic {
            partition_by: Box::from([key(&mut builder, SORT, P)]),
        }
    } else {
        SortMode::Global
    };
    builder.add_sort(SORT, VALUES, order, mode).unwrap();
    let partition_by = if shape.partitioned {
        Box::from([key(&mut builder, WINDOW, P)])
    } else {
        Box::default()
    };
    let order_by = if shape.ordered {
        Box::from([key(&mut builder, WINDOW, O)])
    } else {
        Box::default()
    };
    let mut constant_ordinal = 0;
    let mut expressions = Vec::new();
    let mut requests = Vec::new();
    let mut output = columns.clone();
    for call in &shape.calls {
        let mut arguments = Vec::new();
        let mut request = Vec::new();
        let mut static_constants = Vec::new();
        for arg in &call.args {
            match arg {
                Arg::Column(column) => {
                    arguments.push(
                        builder
                            .add_root(
                                WINDOW,
                                int64(true),
                                ExprKind::input(columns[*column]),
                                RootScope::Port(0),
                            )
                            .unwrap(),
                    );
                    request.push(FunctionArgument::Value {
                        value_type: int64(true),
                        constant: None,
                    });
                    static_constants.push(None);
                }
                Arg::Constant(_) => {
                    let reference = ConstantReference {
                        pool: ConstantPoolId::new(CONSTANT_POOL),
                        ordinal: constant_ordinal,
                    };
                    arguments.push(
                        builder
                            .add_root(
                                WINDOW,
                                int64(false),
                                ExprKind::Constant(reference),
                                RootScope::Port(0),
                            )
                            .unwrap(),
                    );
                    request.push(FunctionArgument::Value {
                        value_type: int64(false),
                        constant: Some(pool_value(constant_ordinal)),
                    });
                    static_constants.push(Some(reference));
                    constant_ordinal += 1;
                }
            }
        }
        let metadata = if call.uninstalled {
            metadata
        } else {
            catalog.metadata()
        };
        let bound = metadata
            .resolve_bound_user(
                call.name,
                call.kind,
                FunctionBindingRequest {
                    arguments: &request,
                    logical_argument_count: request.len(),
                    expected_result_type: None,
                },
                &Control,
            )
            .unwrap_or_else(|error| panic!("{} binds: {error}", call.name));
        let FunctionResultType::Scalar(result_type) = bound.selected.result_type.clone() else {
            panic!("window result is scalar");
        };
        let mut argument_types = bound.selected.argument_types.to_vec();
        let mut function_order_by = Vec::new();
        if call.function_order {
            function_order_by.push(key(&mut builder, WINDOW, X));
            argument_types.push(FunctionArgumentType::Value(int64(true)));
            static_constants.push(None);
        }
        let mut function = BoundFunction::from_exact_signature(
            bound.function_id.clone(),
            bound.selected.overload.clone(),
            call.kind,
            novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                argument_types.into_boxed_slice(),
            ),
            result_type.clone(),
        );
        function.legacy_metadata = Some(novarocks_expression_types::LegacyBindingMetadata {
            volatility: bound.semantics.volatility,
            argument_evaluation: bound.semantics.argument_evaluation,
            failure_behavior: bound.semantics.failure_behavior,
            intrinsic_row_error: bound.semantics.intrinsic_row_error,
            semantic_parameters: Box::default(),
        });
        let aggregate_binding = (call.kind == FunctionKind::Aggregate).then(|| {
            let aggregate = bound.selected.aggregate.as_ref().unwrap();
            Box::new(AggregateBinding {
                function: function.clone(),
                phase: AggregatePhase::Single,
                logical_argument_count: u32::try_from(call.args.len()).unwrap(),
                merge_state: (!call.function_order).then(|| {
                    novarocks_physical_plan::AggregateMergeBinding {
                        state_interpretation: None,
                        state_argument_contract: aggregate.state_argument_contract,
                        intermediate_type: aggregate.intermediate_type.clone(),
                        state_format: aggregate.state_format.clone(),
                    }
                }),
            })
        });
        let frame = call.frame.map(|(units, start, end)| {
            let mut bound = |bound: WindowBound<u64>| match bound {
                WindowBound::UnboundedPreceding => WindowBound::UnboundedPreceding,
                WindowBound::CurrentRow => WindowBound::CurrentRow,
                WindowBound::UnboundedFollowing => WindowBound::UnboundedFollowing,
                WindowBound::Preceding(offset) | WindowBound::Following(offset) => {
                    let ExprKind::Constant(literal) = crate::testkit::constants::i64(
                        &mut pools,
                        &int64(false),
                        i64::try_from(offset).unwrap(),
                        crate::testkit::options().constants,
                    ) else {
                        panic!("actual window offset constant");
                    };
                    if matches!(bound, WindowBound::Preceding(_)) {
                        WindowBound::Preceding(literal)
                    } else {
                        WindowBound::Following(literal)
                    }
                }
            };
            WindowFrame {
                units,
                start: bound(start),
                end: bound(end),
                exclusion: WindowFrameExclusion::NoOthers,
            }
        });
        let request_types = function.argument_types.clone();
        let value = builder
            .add_value(
                result_type,
                ValueOrigin::NodeOutput {
                    node: WINDOW,
                    output_ordinal: u32::try_from(output.len()).unwrap(),
                },
            )
            .unwrap();
        output.push(value);
        let call_ordinal = u32::try_from(expressions.len()).unwrap();
        expressions.push(WindowCallSpec {
            binding: function,
            distinct: call.distinct,
            arguments: arguments.into_boxed_slice(),
            order_by: function_order_by.into_boxed_slice(),
            frame,
            ignore_nulls: call.ignore_nulls,
            aggregate_binding,
            output: value,
        });
        requests.push((
            PhysicalCallSite::Window {
                node: WINDOW,
                call: call_ordinal,
            },
            PhysicalCallRequest {
                json_path: None,
                arguments: request_types
                    .iter()
                    .zip(static_constants)
                    .map(|(argument, constant)| match argument {
                        FunctionArgumentType::Value(value_type) => StaticFunctionArgument::Value {
                            value_type: value_type.clone(),
                            constant,
                        },
                        FunctionArgumentType::Lambda { .. }
                        | FunctionArgumentType::CandidateGroup { .. } => {
                            panic!("window value channel")
                        }
                    })
                    .collect(),
                logical_argument_count: call.args.len(),
                expected_result_type: None,
            },
        ));
    }
    builder
        .add_row_widening(
            WINDOW,
            SORT,
            output.into_boxed_slice(),
            NodeKind::Window(WindowSpec {
                partition_by,
                order_by,
                calls: expressions.into_boxed_slice(),
            }),
        )
        .unwrap();
    for node in [VALUES, SORT, WINDOW] {
        install_pure_unit(&mut builder, node);
    }
    let fragment = builder
        .finish_structure(
            WINDOW,
            FragmentSink::Result,
            PipelineDopDomain {
                min: 1,
                max: 1,
                requires_power_of_two: false,
            },
            PlanLimits::FROZEN,
            &Control,
            novarocks_physical_plan::StagePlacementPolicy::Singleton,
        )
        .unwrap()
        .with_call_requests_observed(requests, &Control)
        .unwrap();
    let parameters = SemanticParameters::try_new([]).unwrap();
    let mut frozen = Vec::new();
    let NodeKind::Window(spec) = &fragment.nodes()[&WINDOW].kind else {
        panic!("fixture Window");
    };
    for (ordinal, (item, call)) in spec.calls.iter().zip(&shape.calls).enumerate() {
        let function = &item.binding;
        let args = &item.arguments;
        let ignore_nulls = item.ignore_nulls;
        let aggregate_binding = &item.aggregate_binding;
        let site = PhysicalCallSite::Window {
            node: WINDOW,
            call: ordinal as u32,
        };
        let call_context = RelationEffectContext::call(RelationCallId::new(ordinal as u32));
        // The fresh preparation sees only the logical channels; a refused
        // function ORDER BY channel has no preparation of its own.
        let logical = args.len();
        let request = fragment.call_requests().get(site).unwrap().arguments[..logical]
            .iter()
            .map(|argument| match argument {
                StaticFunctionArgument::Value {
                    value_type,
                    constant,
                } => FunctionArgument::Value {
                    value_type: value_type.clone(),
                    constant: constant.map(|reference| pool_value(reference.ordinal)),
                },
                StaticFunctionArgument::Lambda { .. }
                | StaticFunctionArgument::CandidateGroup { .. } => panic!("window value channel"),
            })
            .collect::<Vec<_>>();
        let selection = Arc::new(novarocks_functions::FunctionBindingSelection {
            overload: function.overload.clone(),
            argument_types: novarocks_scalar_types::TypedFactSlice::from_pure_boxed(
                function.argument_types[..logical]
                    .to_vec()
                    .into_boxed_slice(),
            ),
            result_type: FunctionResultType::Scalar(function.result_type.clone()),
            aggregate: aggregate_binding
                .as_deref()
                .and_then(|binding| binding.merge_state.as_ref())
                .map(|state| novarocks_functions::AggregateBindingSelection {
                    state_argument_contract: state.state_argument_contract,
                    intermediate_type: state.intermediate_type.clone(),
                    state_format: state.state_format.clone(),
                }),
        });
        let argument_uses = args
            .iter()
            .map(|root| {
                Some(
                    fragment.nodes()[&WINDOW]
                        .expressions
                        .as_ref()
                        .unwrap()
                        .root_use(*root)
                        .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        if call.uninstalled || call.function_order {
            frozen.push(FrozenPhysicalCall {
                materialized_writer_input: None,
                site,
                context: call_context,
                effects: declared_aggregate_effects(CallProofScope::Relation(
                    call_context.identity,
                )),
                decimal_overflow_policy: POLICY,
            });
            continue;
        }
        let arguments =
            ScopedRelationalEffects::primitive(call_context, ExpressionEffects::PURE_VALUE);
        let options = if aggregate_binding.is_some() {
            PureCallPreparation::AggregateWindow {
                arguments,
                options: AggregateWindowPreparationOptions {
                    aggregate: AggregatePreparationOptions {
                        state_interpretation: None,
                        phase: AggregateKernelPhase::Single,
                        distinct: false,
                        order_keys: Arc::from([]),
                        state_input_type: None,
                    },
                    window: WindowCallOptions::try_new(
                        call.frame.map(|(units, start, end)| WindowFrame {
                            units,
                            start,
                            end,
                            exclusion: WindowFrameExclusion::NoOthers,
                        }),
                        ignore_nulls,
                        &Control,
                    )
                    .unwrap(),
                },
            }
        } else {
            let frame = call.frame.map(|(units, start, end)| WindowFrame {
                units,
                start,
                end,
                exclusion: WindowFrameExclusion::NoOthers,
            });
            PureCallPreparation::Window {
                arguments,
                options: WindowCallOptions::try_new(frame, ignore_nulls, &Control).unwrap(),
            }
        };
        let token = catalog
            .prepare_fresh(
                CallEffectInput {
                    context: call_context.into(),
                    argument_uses: novarocks_functions::CallArgumentUses::SelectedChannels(
                        &argument_uses,
                    ),
                    function_id: &function.function_id,
                    kind: function.kind,
                    selected: selection.as_ref(),
                    request: FunctionBindingRequest {
                        arguments: &request,
                        logical_argument_count: logical,
                        expected_result_type: None,
                    },
                    environment: &[],
                    parameters: &parameters,
                    decimal_overflow_policy: POLICY,
                    proof_scope: CallProofScope::Relation(call_context.identity),
                },
                Arc::clone(&selection),
                options,
                &Control,
            )
            .unwrap_or_else(|error| panic!("fixture window call prepares: {error}"));
        frozen.push(FrozenPhysicalCall {
            materialized_writer_input: None,
            site,
            context: call_context,
            effects: token.call_contract().effects().clone(),
            decimal_overflow_policy: POLICY,
        });
    }
    let fragment = fragment.with_calls_observed(frozen, &Control).unwrap();
    let output = fragment.nodes()[&WINDOW].output.clone();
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
    let id = fragment.id();
    Arc::new(
        FragmentPackage::try_new(
            FragmentPackageInput {
                constants: pools,

                version: PlanVersionId::try_new([97; 16]).unwrap(),
                fragment,
                pruning: FrozenFragmentPruning::try_new(id, vec![], &Control).unwrap(),
                cuts: FragmentCuts::default(),
                result: Some(result),
                parameters,
                scans: BTreeMap::new(),
                writes: BTreeMap::new(),
                annotations: Box::default(),
                layouts: Default::default(),
            },
            crate::testkit::ADMISSION,
            &Control,
        )
        .unwrap(),
    )
}

/// The effects every installed builtin aggregate owner declares and freezes.
fn declared_aggregate_effects(proof_scope: CallProofScope) -> novarocks_scalar_types::CallEffects {
    novarocks_scalar_types::CallEffects {
        value_stability: novarocks_functions::FunctionVolatility::Immutable,
        own_row_error: novarocks_scalar_types::FunctionIntrinsicRowError::NotRowEvaluated,
        failure_behavior: novarocks_functions::FunctionFailureBehavior::Propagate,
        null_behavior: novarocks_scalar_types::FunctionNullBehavior::CalledOnNull,
        argument_control: novarocks_scalar_types::ArgumentControl::Aggregate,
        instance_state: novarocks_scalar_types::FunctionInstanceState::AggregateInstance,
        observable_effects: novarocks_scalar_types::ObservableEffects::NONE,
        environment: Box::new([]),
        proof_scope,
    }
}

pub fn try_compile(
    metadata: &novarocks_functions::EngineFunctionCatalog,
    shape: &Shape,
) -> Result<LocalProgram, FragmentCompileError> {
    let catalog = catalog(metadata);
    let providers =
        PureProviderProgramCatalog::<std::io::Error>::try_new(&[], vec![], &Control).unwrap();
    let validated =
        validate_fragment_providers(package(metadata, shape, &catalog), &providers, &Control)
            .unwrap();
    compile_fragment(validated, &catalog, crate::testkit::options(), &Control)
}
