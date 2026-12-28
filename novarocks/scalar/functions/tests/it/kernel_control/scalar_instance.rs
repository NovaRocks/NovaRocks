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

use super::{Control, RecordingControl};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::testkit::checked_evaluation::CheckedScalar;
use novarocks_functions::{
    AggregateStateAllocator, EvaluatedArgument, FunctionArgument, FunctionVisibility,
    KernelDiagnostic, KernelEvaluationControl, KernelFailure, PreparedPureKernel,
    PreparedScalarKernel, PureImplementationId, RowDataError, ScalarCallInput,
    ScalarEvaluationInstance, SelectedValues, Selection,
    authoring::{
        BatchAlgorithm, ScalarFunctionFacts, ScalarOverload, ScalarPartialDefinition,
        ScalarResultType, Signature, TypeSpec, batch,
    },
    testkit::{CallBinding, CallCase, CountingAllocator, installed_functions},
};
use novarocks_scalar_types::{
    ArgumentControl, FunctionEffectDeclaration, FunctionFailureBehavior, FunctionInstanceState,
    FunctionIntrinsicRowError, FunctionNullBehavior, FunctionValueType, FunctionVolatility,
    ObservableEffects,
};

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
}

struct Body {
    calls: Arc<AtomicUsize>,
    mode: Mode,
}

impl BatchAlgorithm for Body {
    type State = ();
    fn initialize(&self, _: Option<Arc<dyn AggregateStateAllocator>>) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'a>(
        &self,
        _: &mut (),
        input: ScalarCallInput<'_, 'a>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SelectedValues<'a>, KernelFailure> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        control.checkpoint(BODY_WORK)?;
        if matches!(self.mode, Mode::BodyFailure) {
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
    let seen = calls.clone();
    let catalog = installed_functions(|builder| {
        builder.register_partial_scalar(
            "kernel",
            ScalarPartialDefinition {
                facts: ScalarFunctionFacts {
                    name: NAME,
                    visibility: FunctionVisibility::Public,
                    description: "",
                },
                overloads: vec![ScalarOverload {
                    signature: Signature::new(vec![TypeSpec::Int64], TypeSpec::Int64),
                    implementation: batch(move |_, _, _, _| {
                        Ok(Body {
                            mode,
                            calls: seen.clone(),
                        })
                    }),
                    effects,
                    result_type: Some(|_, _, _| Ok(ScalarResultType::Declared { nullable: false })),
                    static_row_error: None,
                    preimage: None,
                    refine_effects: None,
                    dependencies: vec![],
                    may_raise_invocation_data: false,
                    implementation_id: PureImplementationId::try_new(
                        "fixture/scalar-instance/body-v1",
                    )
                    .unwrap(),
                }],
            },
        )
    });
    let arguments = [FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, true),
        constant: None,
    }];
    let case = CallCase::scalar(NAME, &catalog, CallBinding::User(NAME), &arguments);
    let selected = case.bind(&Control).unwrap();
    let prepared = case.prepare_fresh(&selected, &Control).unwrap();
    let PreparedPureKernel::Scalar(prepared) = prepared.into_prepared() else {
        panic!("fixture must install an ordinary scalar");
    };
    (prepared, calls)
}

fn instantiate(
    prepared: Arc<dyn PreparedScalarKernel>,
) -> Result<ScalarEvaluationInstance, KernelFailure> {
    ScalarEvaluationInstance::instantiate_with_allocator(
        prepared,
        Some(Arc::new(CountingAllocator::new(usize::MAX))),
    )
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
    let mut instance = instantiate(prepared.clone()).unwrap();
    let control = RecordingControl::default();
    let output = instance
        .evaluate_checked(selection, &arguments, &control)
        .unwrap();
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
        let mut instance = instantiate(prepared.clone()).unwrap();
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
    let mut instance = instantiate(prepared).unwrap();
    let selection = Selection::try_sparse(10, &[]).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&input)];
    let control = RecordingControl::default();
    let output = instance
        .evaluate_checked(selection, &arguments, &control)
        .unwrap();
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
        (Mode::BodyFailure, operational),
    ] {
        let (prepared, calls) = prepare(mode, FunctionIntrinsicRowError::NoRowError);
        let mut instance = instantiate(prepared).unwrap();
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
    let mut instance = instantiate(prepared).unwrap();
    assert!(!instance.contract().result_type().nullable());
    let selection = Selection::try_sparse(10, &[1, 4, 9]).unwrap();
    let input: ArrayRef = Arc::new(Int64Array::from(vec![1; 10]));
    let arguments = [EvaluatedArgument::Column(&input)];
    for _ in 0..2 {
        let output = instance
            .evaluate_checked(selection, &arguments, &RecordingControl::default())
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
