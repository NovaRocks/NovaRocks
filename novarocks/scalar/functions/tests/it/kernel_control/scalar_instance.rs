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

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow_array::{Array, ArrayRef, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    CallArgumentUses, CallEffectInput, EngineFunctionCatalogBuilder, EvaluatedArgument,
    FunctionArgument, FunctionBindingDeclaration, FunctionBindingError, FunctionBindingRequest,
    FunctionBindingResolver, FunctionBindingSelection, FunctionDefinition, FunctionEffectOwner,
    FunctionEffectOwnerError, FunctionId, FunctionKind, FunctionOverloadDeclaration,
    FunctionOverloadId, FunctionResultType, FunctionVisibility, InstalledPureKernel,
    KernelDiagnostic, KernelEvaluationControl, KernelFailure, PreparedPureKernel,
    PreparedScalarKernel, PureCallPreparation, PureFunctionMetadataOwner,
    PureImplementationDeclaration, PureImplementationId, PureKernelAbi, PureScalarImplementation,
    RowDataError, ScalarCallContract, ScalarCallInput, ScalarEvaluationInstance,
    ScalarKernelInstance, ScopedExpressionEffects, SelectedValues, Selection,
};
use novarocks_type_contract::{
    ArgumentControl, CallEffects, CallProofScope, DecimalOverflowPolicy, EvaluationDemand,
    EvaluationRegionId, ExpressionEffectContext, ExpressionUseId, FunctionArgumentTypes,
    FunctionEffectDeclaration, FunctionFailureBehavior, FunctionInstanceState,
    FunctionIntrinsicRowError, FunctionNullBehavior, FunctionValueType, FunctionVolatility,
    ObservableEffects, PureCompileControl, SemanticParameters,
};

use super::{Control, RecordingControl};

const NAME: &str = "scalar_instance_fixture";
const BODY_WORK: u32 = 37;

#[derive(Clone, Copy, Debug)]
enum Mode {
    Success,
    RowError,
    UnexpectedNull,
    WrongSelection,
    WrongCarrier,
    BodyFailure,
    ExceedsRetainedBound,
    ExceedsBoundAndFails,
}

struct Owner {
    declaration: FunctionBindingDeclaration,
    implementation: [PureImplementationDeclaration; 1],
    calls: Arc<AtomicUsize>,
    mode: Mode,
}

impl Owner {
    fn new(mode: Mode, own_row_error: FunctionIntrinsicRowError, calls: Arc<AtomicUsize>) -> Self {
        let overload = FunctionOverloadId::try_new("fixture/scalar-instance/bigint-v1").unwrap();
        let effects = FunctionEffectDeclaration {
            value_stability: FunctionVolatility::Immutable,
            own_row_error,
            failure_behavior: FunctionFailureBehavior::Propagate,
            null_behavior: FunctionNullBehavior::CalledOnNull,
            argument_control: ArgumentControl::Eager,
            instance_state: FunctionInstanceState::None,
            observable_effects: ObservableEffects::NONE,
            environment_dependencies: Box::default(),
        };
        Self {
            declaration: FunctionBindingDeclaration::try_new_complete(
                FunctionId::try_new("fixture/scalar-instance/v1").unwrap(),
                FunctionKind::Scalar,
                [FunctionOverloadDeclaration::from_effects(
                    overload.clone(),
                    "(BIGINT)",
                    "BIGINT",
                    None,
                    effects,
                )],
            )
            .unwrap(),
            implementation: [PureImplementationDeclaration {
                overload,
                implementation: PureImplementationId::try_new("fixture/scalar-instance/body-v1")
                    .unwrap(),
                abi: PureKernelAbi::ScalarV1,
            }],
            calls,
            mode,
        }
    }

    fn argument() -> FunctionArgument {
        FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int64, true),
            constant: None,
        }
    }

    fn selection(&self) -> FunctionBindingSelection {
        FunctionBindingSelection {
            overload: self.implementation[0].overload.clone(),
            argument_types: FunctionArgumentTypes::from_pure_boxed(Box::new([
                Self::argument().argument_type()
            ])),
            result_type: FunctionResultType::Scalar(FunctionValueType::new(DataType::Int64, false)),
            aggregate: None,
        }
    }
}

impl PureFunctionMetadataOwner for Owner {
    fn binding_declaration(&self) -> &FunctionBindingDeclaration {
        &self.declaration
    }

    fn implementation_declarations(&self) -> &[PureImplementationDeclaration] {
        &self.implementation
    }
}

impl FunctionBindingResolver for Owner {
    fn resolve(
        &self,
        request: FunctionBindingRequest<'_>,
        control: &dyn PureCompileControl,
    ) -> Result<FunctionBindingSelection, FunctionBindingError> {
        let selected = self.selection();
        self.validate_selected(&selected, request, control)?;
        Ok(selected)
    }

    fn validate_selected(
        &self,
        selected: &FunctionBindingSelection,
        request: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), FunctionBindingError> {
        let [argument] = request.arguments else {
            return Err(FunctionBindingError::NoMatchingOverload);
        };
        if request.logical_argument_count != 1
            || request.expected_result_type.is_some()
            || argument.argument_type() != Self::argument().argument_type()
            || selected != &self.selection()
        {
            return Err(FunctionBindingError::NoMatchingOverload);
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
        self.validate_selected(input.selected, input.request, control)?;
        let base = self.declaration(input.function_id, input.selected)?;
        Ok(CallEffects {
            value_stability: base.value_stability,
            own_row_error: base.own_row_error,
            failure_behavior: base.failure_behavior,
            null_behavior: base.null_behavior.clone(),
            argument_control: base.argument_control,
            instance_state: base.instance_state,
            observable_effects: base.observable_effects,
            environment: Box::default(),
            proof_scope: input.proof_scope,
        })
    }
}

impl PureScalarImplementation for Owner {
    fn prepare_scalar(
        &self,
        _: CallEffectInput<'_>,
        contract: Arc<ScalarCallContract>,
        _: &dyn PureCompileControl,
    ) -> Result<Arc<dyn PreparedScalarKernel>, KernelFailure> {
        Ok(Arc::new(Prepared {
            contract,
            calls: self.calls.clone(),
            mode: self.mode,
        }))
    }
}

#[derive(Debug)]
struct Prepared {
    contract: Arc<ScalarCallContract>,
    calls: Arc<AtomicUsize>,
    mode: Mode,
}

impl PreparedScalarKernel for Prepared {
    fn contract(&self) -> &Arc<ScalarCallContract> {
        &self.contract
    }

    fn instance_retained_upper_bound(&self) -> usize {
        size_of::<Instance>()
    }

    fn create_instance(&self) -> Result<Box<dyn ScalarKernelInstance>, KernelFailure> {
        Ok(Box::new(Instance {
            calls: self.calls.clone(),
            mode: self.mode,
            extra_bytes: 0,
        }))
    }
}

struct Instance {
    calls: Arc<AtomicUsize>,
    mode: Mode,
    extra_bytes: usize,
}

impl ScalarKernelInstance for Instance {
    fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.extra_bytes
    }

    fn evaluate<'a>(
        &mut self,
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        control.checkpoint(BODY_WORK)?;
        if matches!(
            self.mode,
            Mode::ExceedsRetainedBound | Mode::ExceedsBoundAndFails
        ) {
            self.extra_bytes = 1;
        }
        if matches!(self.mode, Mode::BodyFailure | Mode::ExceedsBoundAndFails) {
            return Err(KernelFailure::Operational(KernelDiagnostic::new(
                "fixture exit",
            )));
        }

        let rows = input.selection().len();
        let array: ArrayRef = match self.mode {
            Mode::RowError | Mode::UnexpectedNull => Arc::new(Int64Array::from(vec![None; rows])),
            Mode::WrongCarrier => Arc::new(Int32Array::from(vec![17; rows])),
            _ => Arc::new(Int64Array::from(vec![17; rows])),
        };
        let selection = if matches!(self.mode, Mode::WrongSelection) {
            Selection::all(rows)
        } else {
            input.selection()
        };
        let errors = if matches!(self.mode, Mode::RowError) {
            (0..rows)
                .map(|ordinal| RowDataError::new(ordinal, "fixture row data"))
                .collect()
        } else {
            Box::default()
        };
        let carrier = array.data_type().clone();
        Ok(SelectedValues::try_new(selection, &carrier, array, errors).unwrap())
    }
}

fn prepare(
    mode: Mode,
    own_row_error: FunctionIntrinsicRowError,
) -> (Arc<dyn PreparedScalarKernel>, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let owner = Arc::new(Owner::new(mode, own_row_error, calls.clone()));
    let installed = InstalledPureKernel {
        function: owner.declaration.function_id().clone(),
        kind: FunctionKind::Scalar,
        implementation: owner.implementation[0].clone(),
        aggregate_state_format: None,
    };
    let definition =
        FunctionDefinition::try_new_pure_scalar(NAME, FunctionVisibility::Public, owner).unwrap();
    let mut builder = EngineFunctionCatalogBuilder::new();
    builder.register(definition).unwrap();
    let catalog = builder.seal_pure([installed]).unwrap();

    let arguments = [Owner::argument()];
    let request = FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let bound = catalog
        .metadata()
        .resolve_bound_user(NAME, FunctionKind::Scalar, request, &Control)
        .unwrap();
    let selected = Arc::new(bound.selected);
    let context = ExpressionEffectContext {
        use_id: ExpressionUseId::new(1),
        region: EvaluationRegionId::new(1),
        demand: EvaluationDemand::Value,
    };
    let argument_uses = [Some(ExpressionUseId::new(2))];
    let prepared = catalog
        .prepare_fresh(
            CallEffectInput {
                context: context.into(),
                argument_uses: CallArgumentUses::SelectedChannels(&argument_uses),
                function_id: &bound.function_id,
                kind: FunctionKind::Scalar,
                selected: &selected,
                request,
                environment: &[],
                parameters: &SemanticParameters::default(),
                decimal_overflow_policy: DecimalOverflowPolicy::ReportError,
                proof_scope: CallProofScope::Unconditional,
            },
            selected.clone(),
            PureCallPreparation::Scalar {
                arguments: ScopedExpressionEffects::pure_value(context),
            },
            &Control,
        )
        .unwrap();
    let PreparedPureKernel::Scalar(prepared) = prepared.into_prepared() else {
        panic!("fixture must install an ordinary scalar");
    };
    (prepared, calls)
}

fn assert_failed_latch(
    instance: &mut ScalarEvaluationInstance,
    selection: Selection<'_>,
    arguments: &[EvaluatedArgument<'_>],
) {
    let control = RecordingControl::default();
    assert_eq!(
        instance
            .evaluate(selection, arguments, &control)
            .unwrap_err(),
        KernelFailure::InstanceFailed
    );
    assert!(control.trace().is_empty());
}

#[test]
fn scalar_instance_observes_each_outer_stage_and_latches_at_each_refusal() {
    let (prepared, calls) = prepare(Mode::Success, FunctionIntrinsicRowError::NoRowError);
    let selection = Selection::try_sparse(10, &[1, 4, 9]).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&input)];
    // Entry, argument validation entry and work, body, output carrier and
    // required values, then publication. The primitive argument has five
    // carrier work units and two visits per selected row.
    let expected = [0, 0, 11, BODY_WORK, 1, 3, 0];
    let mut instance = ScalarEvaluationInstance::instantiate(prepared.clone()).unwrap();
    let control = RecordingControl::default();
    let output = instance.evaluate(selection, &arguments, &control).unwrap();
    assert_eq!(
        output
            .values()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values(),
        &[17; 3]
    );
    assert_eq!(output.selection(), selection);
    assert!(output.errors().is_empty());
    assert_eq!(control.trace(), expected);
    assert_eq!(calls.load(Ordering::Relaxed), 1);

    let cause = KernelFailure::Operational(KernelDiagnostic::new("fixture control refusal"));
    for ordinal in 0..expected.len() {
        let before = calls.load(Ordering::Relaxed);
        let mut instance = ScalarEvaluationInstance::instantiate(prepared.clone()).unwrap();
        let control = RecordingControl::refusing(ordinal, cause.clone());
        assert_eq!(
            instance
                .evaluate(selection, &arguments, &control)
                .unwrap_err(),
            cause,
            "checkpoint {ordinal}",
        );
        assert_eq!(
            control.trace(),
            expected[..=ordinal],
            "checkpoint {ordinal}"
        );
        assert_failed_latch(&mut instance, selection, &arguments);
        assert_eq!(
            calls.load(Ordering::Relaxed) - before,
            usize::from(ordinal >= 3),
            "checkpoint {ordinal}",
        );
    }
}

#[test]
fn empty_selection_validates_arguments_before_returning_typed_empty_output() {
    let (prepared, calls) = prepare(Mode::Success, FunctionIntrinsicRowError::NoRowError);
    let mut instance = ScalarEvaluationInstance::instantiate(prepared).unwrap();
    let selection = Selection::try_sparse(10, &[]).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&input)];
    let control = RecordingControl::default();
    let output = instance.evaluate(selection, &arguments, &control).unwrap();
    assert_eq!(output.selection(), selection);
    assert_eq!(output.values().data_type(), &DataType::Int64);
    assert!(output.values().is_empty());
    assert!(output.errors().is_empty());
    assert_eq!(control.trace(), [0, 0, 5]);

    let wrong_type: ArrayRef = Arc::new(Int32Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&wrong_type)];
    let control = RecordingControl::default();
    assert_eq!(
        instance
            .evaluate(selection, &arguments, &control)
            .unwrap_err(),
        KernelFailure::InvalidProgram(KernelDiagnostic::new(
            "evaluated argument differs from its exact selected type",
        ))
    );
    assert_eq!(control.trace(), [0, 0]);
    assert_failed_latch(&mut instance, selection, &arguments);
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn outer_failures_and_owner_contract_violations_latch_without_replaying_effects() {
    let unrelated = KernelFailure::Internal(KernelDiagnostic::new(
        "scalar implementation returned an unrelated selection or type",
    ));
    let operational = KernelFailure::Operational(KernelDiagnostic::new("fixture exit"));
    let selection = Selection::try_sparse(10, &[1, 4, 9]).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&input)];
    for (mode, cause) in [
        (
            Mode::RowError,
            KernelFailure::Internal(KernelDiagnostic::new(
                "never-failing scalar implementation returned a row data error",
            )),
        ),
        (
            Mode::UnexpectedNull,
            KernelFailure::Internal(KernelDiagnostic::new(
                "non-null scalar implementation returned a successful SQL NULL",
            )),
        ),
        (Mode::WrongSelection, unrelated.clone()),
        (Mode::WrongCarrier, unrelated),
        (Mode::BodyFailure, operational.clone()),
        (
            Mode::ExceedsRetainedBound,
            KernelFailure::Internal(KernelDiagnostic::new(
                "scalar instance exceeded its lifetime retained bound",
            )),
        ),
        (Mode::ExceedsBoundAndFails, operational),
    ] {
        let (prepared, calls) = prepare(mode, FunctionIntrinsicRowError::NoRowError);
        let mut instance = ScalarEvaluationInstance::instantiate(prepared).unwrap();
        let control = RecordingControl::default();
        assert_eq!(
            instance
                .evaluate(selection, &arguments, &control)
                .unwrap_err(),
            cause,
            "{mode:?}",
        );
        assert_failed_latch(&mut instance, selection, &arguments);
        assert_eq!(calls.load(Ordering::Relaxed), 1, "{mode:?}");
    }
}

#[test]
fn declared_row_errors_preserve_non_null_success_contract_and_allow_reuse() {
    let (prepared, calls) = prepare(Mode::RowError, FunctionIntrinsicRowError::MayRaise);
    let mut instance = ScalarEvaluationInstance::instantiate(prepared).unwrap();
    assert!(!instance.contract().result_type().nullable());
    let selection = Selection::try_sparse(10, &[1, 4, 9]).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&input)];
    for _ in 0..2 {
        let output = instance
            .evaluate(selection, &arguments, &RecordingControl::default())
            .unwrap();
        assert_eq!(output.selection(), selection);
        assert_eq!(output.values().null_count(), 3);
        assert_eq!(output.errors().len(), 3);
        for (ordinal, error) in output.errors().iter().enumerate() {
            assert_eq!(error.selected_ordinal(), ordinal);
            assert_eq!(error.message(), "fixture row data");
        }
    }
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}
