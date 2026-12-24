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

//! Original selected-owner fixture migrated from resolved_calls expression tests.
use super::*;
use arrow::array::{BooleanArray, Int64Array};
use novarocks_expression_types::UnitError;
use novarocks_functions::*;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
const HIGHER_FUNCTION: &str = "fixture/local-resolved/higher-function-v1";
const CONTROL_FUNCTION: &str = "fixture/local-resolved/control-v1";
const SCALAR: &str = "fixture/local-resolved/compare-v1";
const STRICT: &str = "fixture/local-resolved/strict-compare-v1";
const ORDERED: &str = "fixture/local-resolved/ordered-compare-v1";
const TYPE_ONLY: &str = "fixture/local-resolved/type-v1";
const HIGHER: &str = "fixture/local-resolved/higher-v1";
const IF: &str = "fixture/local-resolved/if-v1";

fn fid(value: &str) -> FunctionId {
    FunctionId::try_new(value).unwrap()
}
fn oid(value: &str) -> FunctionOverloadId {
    FunctionOverloadId::try_new(value).unwrap()
}
fn code(value: &str) -> PureImplementationId {
    PureImplementationId::try_new(value).unwrap()
}
fn result_type() -> FunctionValueType {
    FunctionValueType::new(DataType::Boolean, true)
}
fn input_type() -> FunctionValueType {
    FunctionValueType::new(DataType::Int64, false)
}
fn effects(control: ArgumentControl) -> FunctionEffectDeclaration {
    FunctionEffectDeclaration {
        value_stability: FunctionVolatility::Immutable,
        own_row_error: if control == ArgumentControl::OrderedNull {
            FunctionIntrinsicRowError::MayRaise
        } else {
            FunctionIntrinsicRowError::NoRowError
        },
        failure_behavior: FunctionFailureBehavior::Propagate,
        null_behavior: match control {
            ArgumentControl::If | ArgumentControl::HigherOrder { .. } => {
                FunctionNullBehavior::ControlDefined
            }
            ArgumentControl::OrderedNull => FunctionNullBehavior::Strict,
            _ => FunctionNullBehavior::CalledOnNull,
        },
        argument_control: control,
        instance_state: FunctionInstanceState::None,
        observable_effects: ObservableEffects::NONE,
        environment_dependencies: Box::default(),
    }
}
fn argument_types(overload: &FunctionOverloadId) -> Vec<FunctionArgument> {
    let value = || FunctionArgument::Value {
        value_type: input_type(),
        constant: None,
    };
    if *overload == oid(STRICT) || *overload == oid(ORDERED) {
        vec![
            FunctionArgument::Value {
                value_type: input_type().with_nullable(true).unwrap(),
                constant: None,
            };
            2
        ]
    } else if *overload == oid(HIGHER) {
        vec![
            value(),
            FunctionArgument::Lambda {
                parameter_types: novarocks_scalar_types::FunctionParameterTypes::from_pure_boxed(
                    Box::from([input_type()]),
                ),
                result_type: result_type(),
            },
        ]
    } else if *overload == oid(IF) {
        vec![
            FunctionArgument::Value {
                value_type: result_type(),
                constant: None
            };
            3
        ]
    } else {
        vec![value(), value()]
    }
}
/// Only higher-order and intrinsic control fixtures own their original protocol.
struct Owner {
    declaration: FunctionBindingDeclaration,
    implementations: Vec<PureImplementationDeclaration>,
    instances: Arc<AtomicUsize>,
}
impl Owner {
    fn for_overload(overload: &str) -> Self {
        let (function, control, abi) = match overload {
            HIGHER => (
                HIGHER_FUNCTION,
                ArgumentControl::HigherOrder {
                    layout: novarocks_scalar_types::HigherOrderLayout::strict_single(
                        1,
                        EvaluationDemand::Value,
                    ),
                },
                PureKernelAbi::HigherOrderV1,
            ),
            IF => (
                CONTROL_FUNCTION,
                ArgumentControl::If,
                PureKernelAbi::ControlIntrinsicV1,
            ),
            _ => unreachable!("fixture exact owner"),
        };
        let controls = [(overload, control, abi)];
        Self {
            declaration: FunctionBindingDeclaration::try_new_complete(
                fid(function),
                FunctionKind::Scalar,
                controls.iter().map(|(overload, control, _)| {
                    let declared = effects(*control);
                    FunctionOverloadDeclaration::from_effects(
                        oid(overload),
                        "fixture exact channels",
                        "BOOLEAN",
                        None,
                        declared,
                    )
                }),
            )
            .unwrap(),
            implementations: controls
                .iter()
                .map(|(overload, _, abi)| PureImplementationDeclaration {
                    overload: oid(overload),
                    implementation: code(overload),
                    abi: *abi,
                })
                .collect(),
            instances: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn arguments(&self, overload: &FunctionOverloadId) -> Vec<FunctionArgument> {
        argument_types(overload)
    }
    fn frozen(
        &self,
        context: ExpressionEffectContext,
        selected: &FunctionBindingSelection,
    ) -> CallEffects {
        let base = self
            .declaration
            .effect_declaration(&selected.overload)
            .unwrap();
        CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::default(),
            proof_scope: CallProofScope::Region(context.region),
        }
    }
}
impl PureFunctionMetadataOwner for Owner {
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }
    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementations
    }
}
impl FunctionBindingResolver for Owner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        let overload = self
            .declaration
            .overloads()
            .first()
            .unwrap()
            .identity
            .clone();
        let selected = FunctionBindingSelection {
            overload,
            argument_types: novarocks_scalar_types::FunctionArgumentTypes::from_pure_boxed(
                request
                    .arguments
                    .iter()
                    .map(FunctionArgument::argument_type)
                    .collect::<Box<[_]>>(),
            ),
            result_type: FunctionResultType::Scalar(result_type()),
            aggregate: None,
        };
        self.validate_selected(&selected, request, _control)?;
        Ok(selected)
    }
    fn select_at_overload_observed(
        &self,
        overload: &FunctionOverloadId,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        self.declaration.effect_declaration(overload)?;
        let selected = self.resolve(request, control)?;
        if &selected.overload != overload {
            return Err(FunctionBindingError::InvalidBinding(
                "fixture selected a different overload".into(),
            ));
        }
        Ok(selected)
    }
    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        self.declaration.effect_declaration(&selected.overload)?;
        let expected = self.arguments(&selected.overload);
        let mut arguments_equal = request.arguments.len() == expected.len();
        if arguments_equal {
            for (actual, expected) in request.arguments.iter().zip(&expected) {
                if !actual.equals_observed(
                    expected,
                    novarocks_scalar_types::CompilePhase::Validate,
                    _control,
                )? {
                    arguments_equal = false;
                    break;
                }
            }
        }
        if !arguments_equal
            || request.expected_result_type.is_some()
            || request.logical_argument_count != expected.len()
            || selected.argument_types.as_slice()
                != expected
                    .iter()
                    .map(FunctionArgument::argument_type)
                    .collect::<Box<[_]>>()
                    .as_ref()
            || selected.result_type != FunctionResultType::Scalar(result_type())
            || selected.aggregate.is_some()
        {
            return Err(FunctionBindingError::InvalidBinding(
                "fixture signature differs".into(),
            ));
        }
        Ok(())
    }
}
impl FunctionEffectOwner for Owner {
    type Error = FunctionBindingError;
    fn declaration(
        &self,
        function: &FunctionId,
        selected: &FunctionBindingSelection,
    ) -> Result<&FunctionEffectDeclaration, Self::Error> {
        if function != self.declaration.function_id() {
            return Err(FunctionBindingError::UnknownFunction);
        }
        self.declaration.effect_declaration(&selected.overload)
    }
    fn validate_and_refine(
        &self,
        input: CallEffectInput<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<CallEffects, FunctionEffectOwnerError<Self::Error>> {
        control
            .checkpoint(CompilePhase::FunctionSpecialization, 0)
            .map_err(FunctionEffectOwnerError::Control)?;
        self.declaration(input.function_id, input.selected)?;
        self.validate_selected(input.selected, input.request, control)?;
        if !input.environment.is_empty() {
            return Err(
                FunctionBindingError::InvalidBinding("fixture has no environment".into()).into(),
            );
        }
        let CallEffectContext::Expression(context) = input.context else {
            return Err(FunctionBindingError::InvalidBinding(
                "fixture requires expression context".into(),
            )
            .into());
        };
        Ok(self.frozen(context, input.selected))
    }
}
impl PureHigherOrderImplementation for Owner {
    fn prepare_higher_order(
        &self,
        _: CallEffectInput<'_>,
        call: Arc<HigherOrderCallContract>,
        body: LambdaBodyContracts,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedHigherOrderKernel>, KernelFailure> {
        Ok(Arc::new(PreparedLambdaFixture { call, body }))
    }
}

#[derive(Debug)]
struct PreparedLambdaFixture {
    call: Arc<HigherOrderCallContract>,
    body: LambdaBodyContracts,
}

impl PreparedHigherOrderKernel for PreparedLambdaFixture {
    fn contract(&self) -> &Arc<HigherOrderCallContract> {
        &self.call
    }

    fn body_contracts(&self) -> &LambdaBodyContracts {
        &self.body
    }

    fn instance_retained_upper_bound(&self) -> usize {
        0
    }

    fn create_instance(
        &self,
        _: &dyn KernelEvaluationControl,
    ) -> Result<Box<dyn HigherOrderKernelInstance>, KernelFailure> {
        panic!("the compilation fixture must not create a runtime instance")
    }
}
/// The two counters observe the actual registered batch body, never a prepared
/// instance created by the fixture itself.
struct Scalar {
    instances: Arc<AtomicUsize>,
    ordered_rows: Arc<Mutex<Vec<Vec<usize>>>>,
}

impl authoring::BatchAlgorithm for Scalar {
    type State = ();

    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        self.instances.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn evaluate<'input>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'input>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'input>, KernelFailure> {
        let ordered = input.contract().effects().argument_control == ArgumentControl::OrderedNull;
        if ordered {
            self.ordered_rows
                .lock()
                .unwrap()
                .push(input.selection().iter().collect());
        }
        let mut output = Vec::new();
        let mut row_errors = Vec::new();
        for ordinal in 0..input.selection().len() {
            control.checkpoint(1)?;
            if input.contract().effects().argument_control == ArgumentControl::TypeOnly {
                output.push(Some(true));
                continue;
            }
            let read = |argument: EvaluatedArgument<'_>| {
                let array = argument
                    .array()
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                let row = input.selection().row(ordinal).unwrap();
                let physical_row = argument.value_row(ordinal, row);
                if ordered {
                    use arrow::array::Array;
                    assert!(!array.is_null(physical_row));
                }
                array.value(physical_row)
            };
            let left = read(input.arguments()[0]);
            if ordered && left == 98 {
                return Err(KernelFailure::Cancelled);
            }
            if ordered && left == 99 {
                return Err(KernelFailure::ResourceExhausted);
            }
            if ordered && left == 97 {
                row_errors.push(RowDataError::with_reason(
                    ordinal,
                    DataFailureReason::Domain(
                        novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT,
                    ),
                    "fixture ordered leaf refused its value",
                ));
                output.push(None);
            } else {
                output.push(Some(left > read(input.arguments()[1])));
            }
        }
        SelectedValues::try_new(
            input.selection(),
            &DataType::Boolean,
            Arc::new(BooleanArray::from(output)),
            row_errors.into_boxed_slice(),
        )
        .map_err(|_| KernelFailure::Internal(KernelDiagnostic::new("fixture output differs")))
    }
}

// These two deliberately unchecked, non-ScalarV1 protocols retain their
// original installation records. The scalar fixture uses normal registration.
fn catalog(owner: Arc<Owner>) -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    let mut installed = owner
        .implementations
        .iter()
        .cloned()
        .map(|implementation| InstalledPureKernel {
            function: owner.declaration.function_id().clone(),
            kind: FunctionKind::Scalar,
            implementation,
            aggregate_state_format: None,
        })
        .collect::<Vec<_>>();
    let definition = match owner.implementations[0].abi {
        PureKernelAbi::HigherOrderV1 => {
            let random = crate::catalogue::random();
            builder
                .register(
                    random
                        .metadata()
                        .definition("rand", FunctionKind::Scalar)
                        .unwrap()
                        .clone(),
                )
                .unwrap();
            installed.extend(
                random
                    .metadata()
                    .checked_pure_installations()
                    .map(|entry| entry.identity().clone()),
            );
            FunctionDefinition::try_new_pure_higher_order(
                "unit_fixture",
                FunctionVisibility::Public,
                owner,
            )
        }
        PureKernelAbi::ControlIntrinsicV1 => FunctionDefinition::try_new_pure_control(
            "unit_fixture",
            FunctionVisibility::Public,
            owner,
        ),
        _ => unreachable!("only non-scalar protocols use an explicit fixture owner"),
    }
    .unwrap();
    builder.register(definition).unwrap();
    builder.seal_pure(installed).unwrap()
}

struct ScalarFixture {
    catalog: PureEngineFunctionCatalog,
    declaration: FunctionBindingDeclaration,
    implementation: PureImplementationDeclaration,
    instances: Arc<AtomicUsize>,
    ordered_rows: Arc<Mutex<Vec<Vec<usize>>>>,
    expected_constraint: Option<FunctionValueType>,
}

impl ScalarFixture {
    fn new(profile: &'static str, constrained: bool) -> Self {
        use novarocks_functions::authoring::{
            ScalarFunctionFacts, ScalarOverload, ScalarPartialDefinition, ScalarResultType,
            Signature, TypeSpec, batch,
        };
        let instances = Arc::new(AtomicUsize::new(0));
        let ordered_rows = Arc::new(Mutex::new(Vec::new()));
        let mut declared = effects(match profile {
            SCALAR | STRICT => ArgumentControl::Eager,
            ORDERED => ArgumentControl::OrderedNull,
            TYPE_ONLY => ArgumentControl::TypeOnly,
            _ => unreachable!("unknown scalar profile"),
        });
        if profile == STRICT {
            declared.null_behavior = FunctionNullBehavior::Strict;
        }
        let inputs = if profile == TYPE_ONLY {
            TypeSpec::AnyType
        } else {
            TypeSpec::Int64
        };
        let creations = instances.clone();
        let rows = ordered_rows.clone();
        let mut overload = ScalarOverload {
            signature: Signature::new(vec![inputs; 2], TypeSpec::Boolean),
            dependencies: Vec::new(),
            effects: declared,
            implementation_id: code(profile),
            may_raise_invocation_data: false,
            result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: true })),
            static_row_error: None,
            preimage: None,
            refine_effects: None,
            implementation: batch(move |_, _, _, _| {
                Ok(Scalar {
                    instances: creations.clone(),
                    ordered_rows: rows.clone(),
                })
            }),
        };
        if constrained {
            overload.refine_effects = Some(|input, effects, _| {
                if input.request.expected_result_type != Some(&result_type()) {
                    return Err(FunctionBindingError::InvalidBinding(
                        "fixture signature differs".into(),
                    ));
                }
                Ok(effects)
            });
        }
        let catalog = novarocks_functions::testkit::installed_functions(|builder| {
            if matches!(profile, ORDERED | TYPE_ONLY) {
                let name = if profile == ORDERED {
                    "try"
                } else {
                    OperatorFunction::InList.catalog_name()
                };
                let source = crate::catalogue::bundle_metadata(&[&crate::catalogue::Value]);
                builder.register(
                    source
                        .definition(name, FunctionKind::Scalar)
                        .unwrap()
                        .clone(),
                )?;
            }
            builder.register_partial_scalar(
                "resolved call",
                ScalarPartialDefinition {
                    facts: ScalarFunctionFacts {
                        name: "unit_fixture",
                        visibility: FunctionVisibility::Public,
                        description: "",
                    },
                    overloads: vec![overload],
                },
            )
        });
        let metadata = catalog.metadata();
        let declaration = metadata
            .definition("unit_fixture", FunctionKind::Scalar)
            .unwrap()
            .binding_declaration()
            .unwrap()
            .clone();
        let implementation = metadata
            .pure_overload_declaration_observed(
                declaration.function_id(),
                FunctionKind::Scalar,
                &declaration.overloads()[0].identity,
                &Control::good(),
            )
            .unwrap()
            .implementation()
            .clone();
        Self {
            catalog,
            declaration,
            implementation,
            instances,
            ordered_rows,
            expected_constraint: constrained.then(result_type),
        }
    }

    fn select(&self, arguments: &[FunctionArgument]) -> FunctionBindingSelection {
        self.catalog
            .metadata()
            .resolve_bound_user(
                "unit_fixture",
                FunctionKind::Scalar,
                FunctionBindingRequest {
                    arguments,
                    logical_argument_count: arguments.len(),
                    expected_result_type: self.expected_constraint.as_ref(),
                },
                &Control::good(),
            )
            .unwrap()
            .selected
    }

    fn frozen(
        &self,
        context: ExpressionEffectContext,
        selected: &FunctionBindingSelection,
    ) -> CallEffects {
        let base = self
            .declaration
            .effect_declaration(&selected.overload)
            .unwrap();
        CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::default(),
            proof_scope: CallProofScope::Region(context.region),
        }
    }
}

pub(super) fn lambda_compilation_fixture() -> (
    BoundFunction,
    PhysicalCallRequest,
    PureEngineFunctionCatalog,
) {
    let owner = Arc::new(Owner::for_overload(HIGHER));
    let overload = oid(HIGHER);
    let arguments = owner.arguments(&overload);
    let binding = BoundFunction::from_exact_signature(
        owner.declaration.function_id().clone(),
        overload,
        FunctionKind::Scalar,
        FunctionArgumentTypes::from_pure_boxed(
            arguments
                .iter()
                .map(FunctionArgument::argument_type)
                .collect(),
        ),
        result_type(),
    );
    let request = PhysicalCallRequest {
        json_path: None,
        logical_argument_count: arguments.len(),
        arguments: arguments
            .into_iter()
            .map(|argument| match argument {
                FunctionArgument::Value {
                    value_type,
                    constant: None,
                } => novarocks_function_types::FunctionArgument::Value {
                    value_type,
                    constant: None,
                },
                FunctionArgument::Lambda {
                    parameter_types,
                    result_type,
                } => novarocks_function_types::FunctionArgument::Lambda {
                    parameter_types,
                    result_type,
                },
                _ => panic!("fixture uses only original nonconstant channels"),
            })
            .collect(),
        expected_result_type: None,
    };
    (binding, request, catalog(owner))
}
fn unit(owner: &ScalarFixture, control: ArgumentControl, hidden_call: bool) -> BoundExprSet {
    let mut builder = builder();
    let a = builder
        .add(None, input_type(), ExprKind::input(ValueId::new(1)))
        .unwrap();
    let b = builder
        .add(None, input_type(), ExprKind::input(ValueId::new(2)))
        .unwrap();
    let a = if hidden_call {
        let call = builder
            .add(
                None,
                input_type(),
                ExprKind::FunctionCall {
                    function: BoundFunction::from_exact_signature(
                        fid("fixture/uninstalled/dead"),
                        oid("fixture/uninstalled/dead/i64"),
                        FunctionKind::Scalar,
                        FunctionArgumentTypes::from_pure_boxed(Box::new([
                            FunctionArgumentType::Value(input_type()),
                        ])),
                        input_type(),
                    ),
                    args: Box::new([a]),
                },
            )
            .unwrap();
        builder
            .request(
                call,
                PhysicalCallRequest {
                    json_path: None,
                    arguments: Box::new([novarocks_function_types::FunctionArgument::Value {
                        value_type: input_type(),
                        constant: None,
                    }]),
                    logical_argument_count: 1,
                    expected_result_type: None,
                },
            )
            .unwrap();
        builder
            .definition_control(
                call,
                DefinitionControl {
                    shape: ControlShape::Eager,
                    temporal_sources: None,
                },
            )
            .unwrap();
        call
    } else {
        a
    };
    let arguments = argument_types(&oid(SCALAR));
    let selected = owner.select(&arguments);
    let function = BoundFunction::from_exact_signature(
        owner.declaration.function_id().clone(),
        selected.overload.clone(),
        FunctionKind::Scalar,
        selected.argument_types.clone(),
        result_type(),
    );
    let call = builder
        .add(
            None,
            result_type(),
            ExprKind::FunctionCall {
                function,
                args: Box::new([a, b]),
            },
        )
        .unwrap();
    builder
        .request(
            call,
            PhysicalCallRequest {
                json_path: None,
                arguments: arguments
                    .into_iter()
                    .map(|argument| match argument {
                        FunctionArgument::Value {
                            value_type,
                            constant: None,
                        } => novarocks_function_types::FunctionArgument::Value {
                            value_type,
                            constant: None,
                        },
                        _ => panic!("fixture request has only original nonconstant value channels"),
                    })
                    .collect::<Box<[_]>>(),
                logical_argument_count: 2,
                expected_result_type: owner.expected_constraint.clone(),
            },
        )
        .unwrap();
    builder
        .definition_control(
            call,
            DefinitionControl {
                shape: if control == ArgumentControl::TypeOnly {
                    ControlShape::TypeOnly
                } else {
                    ControlShape::Eager
                },
                temporal_sources: None,
            },
        )
        .unwrap();
    for _ in 0..2 {
        builder
            .root(call, EvaluationDemand::Value, RootScope::Port(0))
            .unwrap();
    }
    let c = Control::good();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Validate).unwrap();
    let sealed = builder
        .seal(
            vec![ExprPort {
                values: Box::new([
                    (ValueId::new(1), input_type()),
                    (ValueId::new(2), input_type()),
                ]),
            }],
            &mut work,
        )
        .unwrap();
    let claims = sealed
        .uses()
        .iter()
        .filter(|(_, u)| u.definition == call)
        .map(|(&id, u)| {
            (
                id,
                ExpressionCallClaim {
                    context: u.context,
                    effects: owner.frozen(u.context, &selected),
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            )
        })
        .collect();
    let unit = sealed.finish(claims, &mut work).unwrap();
    work.finish().unwrap();
    unit
}
#[test]
fn frozen_scalar_and_type_only_keep_original_owner_templates_context_and_no_instances() {
    for (overload, control) in [
        (SCALAR, ArgumentControl::Eager),
        (TYPE_ONLY, ArgumentControl::TypeOnly),
    ] {
        let owner = ScalarFixture::new(overload, false);
        let unit = unit(&owner, control, false);
        let catalog = owner.catalog.clone();
        let scopes = [layouts(&[
            (ValueId::new(1), input_type()),
            (ValueId::new(2), input_type()),
        ])];
        let c = Control::good();
        let mut work = CompileCheckpoints::try_new(&c, CompilePhase::LowerProgram).unwrap();
        let p = compile_expr_set_pure(
            &unit,
            EvaluationEnvironment {
                constants: &ConstantPools::empty(),
                parameters: &SemanticParameters::default(),
            },
            ScopeLayouts {
                ports: &scopes,
                all_ports: None,
            },
            policy(),
            &catalog,
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        assert_eq!(owner.instances.load(Ordering::Relaxed), 0);
        assert_eq!(p.calls().len(), 2);
        for (ordinal, root) in p.roots().iter().enumerate() {
            let call = &p.calls()[&root.use_id];
            assert_eq!(call.source(), PurePreparationSource::Frozen);
            assert_eq!(
                call.call_contract().context(),
                CallEffectContext::Expression(unit.control_flow().uses()[&root.use_id].context)
            );
            assert_eq!(call.implementation(), &owner.implementation);
            let evaluator_view::UnitStateTemplate::Scalar { scope, kernel } =
                evaluator_view::state_template(&p, root.use_id).unwrap()
            else {
                panic!("actual scalar")
            };
            assert_eq!(scope.root, RootOrdinal::new(ordinal as u32));
            assert_eq!(scope.occurrence, root.use_id);
            let PreparedPureKernel::Scalar(original) = call.prepared() else {
                panic!("scalar")
            };
            assert!(Arc::ptr_eq(kernel, original));
            assert_eq!(kernel.contract().as_ref().call(), call.call_contract());
            assert_eq!(
                p.control_flow().uses()[&root.use_id].arguments.len(),
                if control == ArgumentControl::TypeOnly {
                    0
                } else {
                    2
                }
            );
        }
        if control == ArgumentControl::TypeOnly {
            assert!(p.input(ExpressionUseId::new(0)).is_none());
            assert_eq!(p.definitions().nodes().len(), 3);
            assert_eq!(p.types().len(), 3);
        }
    }
}

struct Runtime;
impl KernelEvaluationControl for Runtime {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        Ok(())
    }
}
#[test]
fn prepared_scalar_view_runs_original_kernel_and_type_only_dead_calls_still_validate() {
    let owner = ScalarFixture::new(SCALAR, false);
    let u = unit(&owner, ArgumentControl::Eager, false);
    let catalog = owner.catalog.clone();
    let scopes = [layouts(&[
        (ValueId::new(1), input_type()),
        (ValueId::new(2), input_type()),
    ])];
    let c = Control::good();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::LowerProgram).unwrap();
    let p = compile_expr_set_pure(
        &u,
        EvaluationEnvironment {
            constants: &ConstantPools::empty(),
            parameters: &SemanticParameters::default(),
        },
        ScopeLayouts {
            ports: &scopes,
            all_ports: None,
        },
        policy(),
        &catalog,
        &mut w,
    )
    .unwrap();
    w.finish().unwrap();
    let evaluator_view::UnitStateTemplate::Scalar { kernel, .. } =
        evaluator_view::state_template(&p, p.roots()[0].use_id).unwrap()
    else {
        panic!("scalar")
    };
    let mut instance = ScalarEvaluationInstance::instantiate(kernel.clone()).unwrap();
    let left: arrow::array::ArrayRef = Arc::new(Int64Array::from(vec![4, 1]));
    let right: arrow::array::ArrayRef = Arc::new(Int64Array::from(vec![2, 2]));
    let arguments = [
        EvaluatedArgument::Column(&left),
        EvaluatedArgument::Column(&right),
    ];
    let result = instance
        .evaluate(Selection::all(2), &arguments, &Runtime)
        .unwrap();
    assert_eq!(
        result
            .values()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap(),
        &BooleanArray::from(vec![true, false])
    );
    assert_eq!(owner.instances.load(Ordering::Relaxed), 1);
    let owner = ScalarFixture::new(TYPE_ONLY, false);
    let u = unit(&owner, ArgumentControl::TypeOnly, true);
    assert_eq!(u.control_flow().uses().len(), 2);
    let catalog = owner.catalog.clone();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::LowerProgram).unwrap();
    let e = compile_expr_set_pure(
        &u,
        EvaluationEnvironment {
            constants: &ConstantPools::empty(),
            parameters: &SemanticParameters::default(),
        },
        ScopeLayouts {
            ports: &scopes,
            all_ports: None,
        },
        policy(),
        &catalog,
        &mut w,
    )
    .unwrap_err();
    assert!(matches!(
        e,
        ExprCompileError::Binding(FunctionBindingError::UnknownFunction)
    ));
    assert_eq!(owner.instances.load(Ordering::Relaxed), 0);
}

#[test]
fn real_frozen_call_creation_refusals_keep_first_host_and_final_template_holds() {
    let (unit, catalog, parameters) = rand_unit();
    let scopes = [];
    let run = |refuse| {
        let c = Arc::new(Control::good());
        let f = Factory {
            events: Arc::new(Mutex::default()),
            holds: Mutex::default(),
            refuse,
            control: c.clone(),
            stopped: Arc::new(Mutex::default()),
        };
        let mut temporary = f.scope();
        let mut retained = f.scope();
        let mut work = CompileCheckpoints::try_new(c.as_ref(), CompilePhase::LowerProgram).unwrap();
        let result = compile_expr_set(
            &unit,
            EvaluationEnvironment {
                constants: &ConstantPools::empty(),
                parameters: &parameters,
            },
            ScopeLayouts {
                ports: &scopes,
                all_ports: None,
            },
            policy(),
            &catalog,
            ExprCreation {
                temporary: &mut temporary,
                retained: &mut retained,
                factory: &f,
            },
            &mut work,
        );
        let count = f.events.lock().unwrap().len();
        if refuse.is_some() {
            assert!(matches!(
                result,
                Err(ExprCompileFailure::Creator(HostRefusal))
            ));
            assert_eq!(f.stopped.lock().unwrap().unwrap(), c.trace().len());
            drop(temporary);
            drop(retained);
            assert!(
                f.holds
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|h| h.upgrade().is_none())
            );
        } else {
            let p = result.unwrap();
            let late = p.types().clone();
            drop(temporary);
            drop(retained);
            assert!(
                f.holds
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|h| h.upgrade().is_some())
            );
            assert_eq!(p.calls().len(), 2);
            drop(p);
            assert!(
                f.holds
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|h| h.upgrade().is_some())
            );
            drop(late);
            assert!(
                f.holds
                    .lock()
                    .unwrap()
                    .iter()
                    .all(|h| h.upgrade().is_none())
            );
        }
        count
    };
    let count = run(None);
    assert!(count > 8);
    for at in 0..count {
        assert_eq!(run(Some(at)), at + 1);
    }
}

#[test]
fn intrinsic_controller_keeps_hand_checked_branch_guards_without_scalar_instance() {
    let owner = Arc::new(Owner::for_overload(IF));
    let mut b = builder();
    let leaf = b
        .add(None, result_type(), ExprKind::input(ValueId::new(9)))
        .unwrap();
    let arguments = owner.arguments(&oid(IF));
    let selected = FunctionBindingSelection {
        overload: oid(IF),
        argument_types: FunctionArgumentTypes::from_pure_boxed(
            arguments
                .iter()
                .map(FunctionArgument::argument_type)
                .collect(),
        ),
        result_type: FunctionResultType::Scalar(result_type()),
        aggregate: None,
    };
    let function = BoundFunction::from_exact_signature(
        fid(CONTROL_FUNCTION),
        selected.overload.clone(),
        FunctionKind::Scalar,
        selected.argument_types.clone(),
        result_type(),
    );
    let call = b
        .add(
            None,
            result_type(),
            ExprKind::FunctionCall {
                function,
                args: Box::new([leaf, leaf, leaf]),
            },
        )
        .unwrap();
    b.request(
        call,
        PhysicalCallRequest {
            json_path: None,
            arguments: Box::new([
                novarocks_function_types::FunctionArgument::Value {
                    value_type: result_type(),
                    constant: None,
                },
                novarocks_function_types::FunctionArgument::Value {
                    value_type: result_type(),
                    constant: None,
                },
                novarocks_function_types::FunctionArgument::Value {
                    value_type: result_type(),
                    constant: None,
                },
            ]),
            logical_argument_count: 3,
            expected_result_type: None,
        },
    )
    .unwrap();
    b.definition_control(
        call,
        DefinitionControl {
            shape: ControlShape::If,
            temporal_sources: None,
        },
    )
    .unwrap();
    for demand in [EvaluationDemand::Value, EvaluationDemand::TruthOnly] {
        b.root(call, demand, RootScope::Port(0)).unwrap();
    }
    let c = Control::good();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::Validate).unwrap();
    let sealed = b
        .seal(
            vec![ExprPort {
                values: Box::new([(ValueId::new(9), result_type())]),
            }],
            &mut w,
        )
        .unwrap();
    let claims = sealed
        .uses()
        .iter()
        .filter(|(_, u)| u.definition == call)
        .map(|(&id, u)| {
            (
                id,
                ExpressionCallClaim {
                    context: u.context,
                    effects: owner.frozen(u.context, &selected),
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            )
        })
        .collect();
    let unit = sealed.finish(claims, &mut w).unwrap();
    w.finish().unwrap();
    let catalog = self::catalog(owner.clone());
    let scopes = [layouts(&[(ValueId::new(9), result_type())])];
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::LowerProgram).unwrap();
    let p = compile_expr_set_pure(
        &unit,
        EvaluationEnvironment {
            constants: &ConstantPools::empty(),
            parameters: &SemanticParameters::default(),
        },
        ScopeLayouts {
            ports: &scopes,
            all_ports: None,
        },
        policy(),
        &catalog,
        &mut w,
    )
    .unwrap();
    w.finish().unwrap();
    assert_eq!(owner.instances.load(Ordering::Relaxed), 0);
    assert_eq!(p.calls().len(), 2);
    assert_eq!(p.control_flow().uses().len(), 8);
    for (i, root) in p.roots().iter().enumerate() {
        let evaluator_view::UnitStateTemplate::ControlIntrinsic { scope, call } =
            evaluator_view::state_template(&p, root.use_id).unwrap()
        else {
            panic!("controller")
        };
        assert_eq!(scope.root, RootOrdinal::new(i as u32));
        assert_eq!(call.effects().argument_control, ArgumentControl::If);
        let invocation = &p.control_flow().uses()[&root.use_id];
        assert_eq!(invocation.context.demand, root.demand);
        let condition = &p.control_flow().uses()[&invocation.arguments[0]];
        assert_eq!(condition.context.region, invocation.context.region);
        assert_eq!(condition.context.demand, EvaluationDemand::Value);
        for (ordinal, kind) in [(1, GuardKind::IfThen), (2, GuardKind::IfElse)] {
            let child = &p.control_flow().uses()[&invocation.arguments[ordinal]];
            assert_eq!(child.context.demand, EvaluationDemand::Value);
            assert_eq!(child.definition, condition.definition);
            assert_ne!(child.context.use_id, condition.context.use_id);
            let region = &p.control_flow().regions()[&child.context.region];
            assert_eq!(region.parent, Some(invocation.context.region));
            assert_eq!(
                region.guard,
                Some(RegionGuard {
                    owner: root.use_id,
                    kind
                })
            );
        }
    }
}

#[test]
fn original_expected_constraint_stays_some_and_is_not_inferred_from_selected_result() {
    let owner = ScalarFixture::new(SCALAR, true);
    let unit = unit(&owner, ArgumentControl::Eager, false);
    let catalog = owner.catalog.clone();
    let scopes = [layouts(&[
        (ValueId::new(1), input_type()),
        (ValueId::new(2), input_type()),
    ])];
    let run = |unit: &BoundExprSet| {
        let c = Control::good();
        let mut w = CompileCheckpoints::try_new(&c, CompilePhase::LowerProgram).unwrap();
        compile_expr_set_pure(
            unit,
            EvaluationEnvironment {
                constants: &ConstantPools::empty(),
                parameters: &SemanticParameters::default(),
            },
            ScopeLayouts {
                ports: &scopes,
                all_ports: None,
            },
            policy(),
            &catalog,
            &mut w,
        )
    };
    run(&unit).unwrap();
    assert!(
        unit.requests()
            .values()
            .all(|r| r.expected_result_type == Some(result_type()))
    );
    let mut requests = unit.requests().clone();
    for request in requests.values_mut() {
        request.expected_result_type = None;
    }
    let parts = UnitParts::new(
        unit.ports().into(),
        unit.definitions().into(),
        unit.roots().into(),
        unit.root_use_ids().into(),
        unit.control_flow().clone(),
        unit.claims().clone(),
        requests,
    );
    let c = Control::good();
    let mut w = CompileCheckpoints::try_new(&c, CompilePhase::Validate).unwrap();
    let missing = BoundExprSet::try_from_parts_in(parts, limits(), &mut w).unwrap();
    w.finish().unwrap();
    assert_eq!(missing.definitions(), unit.definitions());
    let failure = run(&missing).unwrap_err();
    assert!(
        matches!(&failure,ExprCompileError::Specialization(FunctionSpecializationFailure::Binding(FunctionBindingError::InvalidBinding(message))) if message.as_ref()=="fixture signature differs"),
        "{failure:?}"
    );
    assert_eq!(owner.instances.load(Ordering::Relaxed), 0);
}

fn seal_type_only_fixture(
    mut b: BoundExprSetBuilder,
    inputs: [(ExprId, ValueType); 2],
    ports: Vec<ExprPort>,
) -> Result<(BoundExprSet, ScalarFixture), UnitError> {
    let owner = ScalarFixture::new(TYPE_ONLY, false);
    let [(first, first_type), (second, second_type)] = inputs;
    let arguments =
        [first_type.clone(), second_type.clone()].map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        });
    let selected = owner.select(&arguments);
    let call = b
        .add(
            None,
            result_type(),
            ExprKind::FunctionCall {
                function: BoundFunction::from_exact_signature(
                    owner.declaration.function_id().clone(),
                    selected.overload.clone(),
                    FunctionKind::Scalar,
                    selected.argument_types.clone(),
                    result_type(),
                ),
                args: Box::from([first, second]),
            },
        )
        .unwrap();
    b.request(
        call,
        PhysicalCallRequest {
            json_path: None,
            arguments: Box::new([first_type, second_type].map(|value_type| {
                novarocks_function_types::FunctionArgument::Value {
                    value_type,
                    constant: None,
                }
            })),
            logical_argument_count: 2,
            expected_result_type: None,
        },
    )
    .unwrap();
    b.definition_control(
        call,
        DefinitionControl {
            shape: ControlShape::TypeOnly,
            temporal_sources: None,
        },
    )
    .unwrap();
    b.root(call, EvaluationDemand::Value, RootScope::Port(0))
        .unwrap();
    let c = Control::good();
    let mut work = CompileCheckpoints::try_new(&c, CompilePhase::Validate).unwrap();
    let sealed = b.seal(ports, &mut work)?;
    assert_eq!(sealed.uses().len(), 1);
    let claims = sealed
        .uses()
        .iter()
        .map(|(&id, u)| {
            (
                id,
                ExpressionCallClaim {
                    context: u.context,
                    effects: owner.frozen(u.context, &selected),
                    decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
                    temporal_source: None,
                },
            )
        })
        .collect();
    let unit = sealed.finish(claims, &mut work).unwrap();
    work.finish().unwrap();
    Ok((unit, owner))
}

pub(super) fn type_only_fixture(
    builder: BoundExprSetBuilder,
    arguments: [(ExprId, ValueType); 2],
    ports: Vec<ExprPort>,
) -> (BoundExprSet, PureEngineFunctionCatalog) {
    let (unit, owner) = seal_type_only_fixture(builder, arguments, ports).unwrap();
    (unit, owner.catalog)
}

#[test]
fn type_only_grouped_membership_types_its_actual_sources_without_demanding_them() {
    use novarocks_expression::testkit::add_catalogue_predicate;
    for value_type in [
        FunctionValueType::new(DataType::Float64, false),
        FunctionValueType::new(
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
            false,
        ),
    ] {
        let mut draft = builder();
        let mut pools = ConstantPools::empty();
        let ports = [
            (ValueId::new(10), value_type.clone()),
            (ValueId::new(20), result_type()),
        ];
        let input = draft
            .add(None, value_type.clone(), ExprKind::input(ports[0].0))
            .unwrap();
        let other = draft
            .add(None, result_type(), ExprKind::input(ports[1].0))
            .unwrap();
        let membership = add_catalogue_predicate(
            &crate::catalogue::predicates(),
            &mut draft,
            &mut pools,
            OperatorFunction::InList,
            vec![input, input],
        )
        .unwrap();
        let membership_type = draft.definition(membership).unwrap().ty.clone();
        draft
            .definition_control(
                membership,
                DefinitionControl {
                    shape: ControlShape::CandidateGroup,
                    temporal_sources: None,
                },
            )
            .unwrap();
        let (unit, owner) = seal_type_only_fixture(
            draft,
            [(membership, membership_type), (other, result_type())],
            vec![ExprPort {
                values: Box::new(ports.clone()),
            }],
        )
        .unwrap();
        let functions = owner.catalog.clone();
        let control = Control::good();
        let mut work = CompileCheckpoints::try_new(&control, CompilePhase::LowerProgram).unwrap();
        let compiled = compile_expr_set_pure(
            &unit,
            EvaluationEnvironment {
                constants: &pools,
                parameters: &SemanticParameters::default(),
            },
            ScopeLayouts {
                ports: &[layouts(&ports)],
                all_ports: None,
            },
            policy(),
            &functions,
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        let [root] = compiled.roots() else {
            panic!("one type-only root")
        };
        let uses = compiled.control_flow().uses();
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[&root.use_id].control, ControlShape::TypeOnly);
        assert!(uses[&root.use_id].arguments.is_empty());
        let definitions = compiled.definitions();
        let StaticExprKind::BoundCall { args, .. } =
            definitions.node(root.definition).unwrap().kind()
        else {
            panic!("type-only binding");
        };
        let StaticExprKind::BoundCall { args, .. } = definitions.node(args[0]).unwrap().kind()
        else {
            panic!("IN binding");
        };
        assert_eq!(args.as_slice(), &[args[0]; 2]);
        assert_eq!(
            definitions.node(args[0]).unwrap().value_type(),
            Some(&value_type)
        );
        assert_eq!(owner.instances.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn catalogue_rejects_json_text_matching_and_ordering() {
    use novarocks_expression::testkit::add_catalogue_predicate;
    let mut draft = builder();
    let mut pools = ConstantPools::empty();
    let json_type = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        false,
        ValueLogicalType::Json,
    )
    .unwrap();
    let json = draft
        .add(None, json_type, ExprKind::input(ValueId::new(10)))
        .unwrap();
    let text = draft
        .add(
            None,
            FunctionValueType::new(DataType::Utf8, false),
            ExprKind::input(ValueId::new(11)),
        )
        .unwrap();
    for (operator, right) in [
        (OperatorFunction::Like, text),
        (OperatorFunction::LessThanOrEqual, json),
    ] {
        assert!(matches!(
            add_catalogue_predicate(
                &crate::catalogue::predicates(),
                &mut draft,
                &mut pools,
                operator,
                vec![json, right]
            ),
            Err(FunctionBindingError::NoMatchingOverload)
        ));
    }
}

#[test]
fn zero_port_strict_null_skips_kernel_creation() {
    use crate::zero_port;
    use novarocks_expression::testkit::{
        ClaimAuthor, HarnessControl, add_call, compile_fixture_unit, declare_call_controls,
        finish_unit, register_call_requests,
    };

    let owner = ScalarFixture::new(STRICT, false);
    let functions = owner.catalog.clone();
    let nullable = input_type().with_nullable(true).unwrap();
    let parameters = SemanticParameters::default();
    assert_eq!(
        owner
            .declaration
            .effect_declaration(&owner.implementation.overload)
            .unwrap()
            .null_behavior,
        FunctionNullBehavior::Strict,
    );
    for (value, expected, created) in [(None, None, 0), (Some(23), Some(true), 1)] {
        let mut draft = builder();
        let mut constants = ConstantPools::empty();
        let children = [value, Some(19)]
            .map(|value| {
                zero_port::add_constant(
                    &mut draft,
                    &mut constants,
                    Arc::new(Int64Array::from(vec![value])),
                    nullable.clone(),
                )
            })
            .to_vec();
        let claim = ClaimAuthor::with_exact_ordinary_binding(
            &functions,
            "unit_fixture",
            argument_types(&oid(STRICT)),
            policy(),
            &HarnessControl,
        );
        let mut authors = BTreeMap::new();
        let call = add_call(&mut draft, &mut authors, claim, children);
        draft
            .root(call, EvaluationDemand::Value, RootScope::AllPorts)
            .unwrap();
        register_call_requests(&mut draft, &authors, &mut constants);
        let mut work =
            CompileCheckpoints::try_new(&HarnessControl, CompilePhase::Validate).unwrap();
        declare_call_controls(&mut draft, &functions, &constants, &parameters, &mut work);
        let sealed = draft.seal(Vec::new(), &mut work).unwrap();
        let unit = finish_unit(
            &functions,
            sealed,
            &authors,
            &constants,
            &parameters,
            &mut work,
        );
        work.finish().unwrap();
        let compiled = compile_fixture_unit(
            &unit,
            EvaluationEnvironment {
                constants: &constants,
                parameters: &parameters,
            },
            ScopeLayouts {
                ports: &[],
                all_ports: None,
            },
            policy(),
            &functions,
        );
        let result = zero_port::evaluate(compiled);
        assert!(result.errors().is_empty());
        assert_eq!(
            result
                .values()
                .as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .iter()
                .next(),
            Some(expected),
        );
        assert_eq!(owner.instances.load(Ordering::SeqCst), created);
    }
}

#[test]
fn ordered_null_demands_only_surviving_rows_and_keeps_original_error_scope() {
    use arrow::{array::StringArray, datatypes::Schema, record_batch::RecordBatch};
    use novarocks_expression::testkit::{
        HarnessControl,
        expression_text::{Consistency, TextColumn, TextContext, TextError, type_expression_text},
    };

    let owner = ScalarFixture::new(ORDERED, false);
    let functions = owner.catalog.clone();
    let parameters = SemanticParameters::default();
    let context = TextContext {
        functions: &functions,
        constant_policy: policy(),
        decimal_overflow_policy: DecimalOverflowPolicy::OutputNull,
        parameters: &parameters,
    };
    let columns = ["a", "b"].map(|name| TextColumn {
        name: name.into(),
        value: ValueId::new(if name == "a" { 1 } else { 2 }),
        value_type: FunctionValueType::new(DataType::Utf8, true),
    });
    let schema = Arc::new(Schema::new(
        columns
            .iter()
            .map(|column| column.value_type.try_to_field(&column.name).unwrap())
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![
                None,
                Some("bad-left"),
                Some("5"),
                Some("6"),
                Some("1"),
                Some("9"),
                Some("97"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("bad-right"),
                None,
                Some("bad-right"),
                Some("3"),
                Some("3"),
                None,
                Some("3"),
            ])),
        ],
    )
    .unwrap();
    let call = "unit_fixture(CAST(a AS BIGINT), CAST(b AS BIGINT))";
    let expression = type_expression_text(call, &columns, &context, &HarnessControl).unwrap();
    let flow = expression.unit().control_flow();
    let first_use = &flow.uses()[&expression.unit().root_use_ids()[0]];
    assert_eq!(first_use.control, ControlShape::OrderedNull);
    assert_eq!(first_use.arguments.len(), 2);
    let second = &flow.uses()[&first_use.arguments[1]];
    assert_eq!(
        flow.regions()[&second.context.region]
            .guard
            .as_ref()
            .unwrap()
            .kind,
        GuardKind::OrderedNullAfterArgument { ordinal: 0 },
    );
    let checked = expression
        .check_rows(&batch, &HarnessControl, &Runtime)
        .unwrap();
    assert!(matches!(checked.consistency, Consistency::Compared { .. }));
    assert_eq!(
        checked
            .batch
            .values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap(),
        &BooleanArray::from(vec![None, None, None, Some(true), Some(false), None, None]),
    );
    assert_eq!(
        checked
            .batch
            .errors
            .iter()
            .map(|error| (error.selected_ordinal(), error.failure_fact().reason()))
            .collect::<Vec<_>>(),
        [
            (
                1,
                novarocks_failure_types::kernel_reason::INVALID_CAST_ARGUMENT
            ),
            (
                2,
                novarocks_failure_types::kernel_reason::INVALID_CAST_ARGUMENT
            ),
            (
                6,
                novarocks_failure_types::kernel_reason::INVALID_FUNCTION_ARGUMENT
            ),
        ],
    );
    assert_eq!(
        *owner.ordered_rows.lock().unwrap(),
        [vec![3, 4, 6], vec![0], vec![0], vec![0]]
    );

    let expression =
        type_expression_text(&format!("TRY({call})"), &columns, &context, &HarnessControl).unwrap();
    let checked = expression
        .check_rows(&batch, &HarnessControl, &Runtime)
        .unwrap();
    assert!(checked.batch.errors.is_empty());
    assert_eq!(
        checked
            .batch
            .values
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap(),
        &BooleanArray::from(vec![None, None, None, Some(true), Some(false), None, None]),
    );
    for (left, failure) in [
        ("98", KernelFailure::Cancelled),
        ("99", KernelFailure::ResourceExhausted),
    ] {
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(StringArray::from(vec![left])),
                Arc::new(StringArray::from(vec!["3"])),
            ],
        )
        .unwrap();
        let error = expression
            .check_rows(&batch, &HarnessControl, &Runtime)
            .unwrap_err();
        let TextError::Evaluation(error) = error else {
            panic!("expected original evaluation failure, got {error:?}");
        };
        match (*error, failure) {
            (
                novarocks_expression::ExprEvaluationFailure::Kernel(KernelFailure::Cancelled),
                KernelFailure::Cancelled,
            )
            | (
                novarocks_expression::ExprEvaluationFailure::Kernel(
                    KernelFailure::ResourceExhausted,
                ),
                KernelFailure::ResourceExhausted,
            ) => {}
            (actual, expected) => panic!("actual {actual:?}, expected {expected:?}"),
        }
    }
}
