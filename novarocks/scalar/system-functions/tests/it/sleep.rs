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

use std::{sync::Arc, time::Duration};

use arrow_array::{ArrayRef, BooleanArray, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::{
    EvaluatedArgument, FunctionArgument, FunctionArgumentType, FunctionBundleContributor,
    FunctionFailureBehavior, FunctionIntrinsicRowError, FunctionResultType, FunctionValueType,
    FunctionVolatility, KernelDiagnostic, KernelFailure, PreparedPureKernel, PreparedScalarKernel,
    ScalarEvaluationInstance, Selection,
    authoring::{ArgumentControl, FunctionInstanceState, FunctionNullBehavior, ObservableEffects},
    testkit::{
        CallBinding, CallCase, CompileRecorder, ControlEvent, CountingAllocator,
        EvaluationRecorder, Injection, PreparedCallPair, compile_causes, installed_functions,
        scalar::{DifferentialExemption, ExpectedRow, ScalarCase, SkippedCheck, check_scalar},
    },
};
use novarocks_system_functions::SystemFunctions;

fn argument(nullable: bool) -> FunctionArgument {
    FunctionArgument::Value {
        value_type: FunctionValueType::new(DataType::Int64, nullable),
        constant: None,
    }
}

fn kernels(nullable: bool) -> [Arc<dyn PreparedScalarKernel>; 2] {
    let catalog = installed_functions(|builder| SystemFunctions.contribute(builder));
    let args = [argument(nullable)];
    let call = CallCase::scalar("sleep", &catalog, CallBinding::User("sleep"), &args);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let frozen = call
        .prepare_frozen(&bound, fresh.call_contract().effects(), &control)
        .unwrap();
    let pair = PreparedCallPair::try_new(bound, fresh, frozen).unwrap();
    assert!(control.snapshot().violation.is_none());
    [pair.fresh(), pair.frozen()].map(|prepared| {
        let PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
            panic!("expected scalar")
        };
        kernel.clone()
    })
}

fn instantiate(kernel: Arc<dyn PreparedScalarKernel>) -> ScalarEvaluationInstance {
    ScalarEvaluationInstance::instantiate_with_allocator(
        kernel,
        Some(Arc::new(CountingAllocator::new(usize::MAX))),
    )
    .unwrap()
}

#[test]
fn sleep_fresh_and_frozen_keep_exact_selected_identity_and_observable_wait() {
    for nullable in [false, true] {
        for kernel in kernels(nullable) {
            let contract = kernel.contract();
            assert_eq!(
                contract.selected().argument_types.as_ref(),
                &[FunctionArgumentType::Value(FunctionValueType::new(
                    DataType::Int64,
                    nullable
                ))]
            );
            assert_eq!(
                contract.selected().result_type,
                FunctionResultType::Scalar(FunctionValueType::new(DataType::Boolean, true))
            );
            let effects = contract.effects();
            assert_eq!(effects.value_stability, FunctionVolatility::Volatile);
            assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
            assert_eq!(effects.own_row_error, FunctionIntrinsicRowError::NoRowError);
            assert_eq!(effects.failure_behavior, FunctionFailureBehavior::Propagate);
            assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
            assert_eq!(effects.instance_state, FunctionInstanceState::None);
            assert_eq!(
                effects.observable_effects,
                ObservableEffects {
                    controlled_wait: true,
                    ..ObservableEffects::NONE
                }
            );
            assert!(effects.environment.is_empty());
            assert!(!kernel.permits_selected_row_reuse());
            assert!(!kernel.supports_scalar_broadcast(0));
            assert!(!kernel.requires_opaque_allocation_host());
            ScalarEvaluationInstance::instantiate(kernel.clone()).unwrap();
            let host = Arc::new(CountingAllocator::new(usize::MAX));
            let instance = ScalarEvaluationInstance::instantiate_with_allocator(
                kernel.clone(),
                Some(host.clone()),
            )
            .unwrap();
            assert!(instance.retained_bytes().unwrap() <= instance.retained_upper_bound());
            assert_eq!(
                host.outstanding(),
                kernel.instance_inline_allocation_bytes()
            );
            drop(instance);
            assert_eq!(host.outstanding(), 0);
        }
    }
}

#[test]
fn sleep_owner_preserves_all_three_compile_control_causes() {
    let catalog = installed_functions(|builder| SystemFunctions.contribute(builder));
    let args = [argument(false)];
    let call = CallCase::scalar("sleep", &catalog, CallBinding::User("sleep"), &args);
    let values: ArrayRef = Arc::new(Int64Array::from(vec![0, 1, 2, 3]));
    let expected: ArrayRef = Arc::new(BooleanArray::from(vec![true; 4]));
    let arguments = [EvaluatedArgument::Column(&values)];
    let target = FunctionValueType::new(DataType::Boolean, true);
    let rows = [const { ExpectedRow::Value }; 4];
    let case = ScalarCase::new(call, 4, &arguments, &target, Some(&expected), &rows);
    let report = check_scalar(&case).unwrap();
    for stage in &report.compile {
        for cause in compile_causes() {
            assert!(
                stage
                    .replays
                    .iter()
                    .any(|replay| replay.injection.cause == cause)
            );
        }
    }
    for reason in [
        DifferentialExemption::Volatile,
        DifferentialExemption::ControlledWait,
    ] {
        assert!(
            report
                .skipped
                .contains(&SkippedCheck::RepeatedResults(reason))
        );
    }
    let mut stale = report.pair.call_effects().clone();
    stale.observable_effects.controlled_wait = false;
    assert!(
        case.call
            .prepare_frozen(report.pair.bound(), &stale, &CompileRecorder::new(None))
            .is_err()
    );
}

fn waits(control: &EvaluationRecorder) -> Vec<Duration> {
    let trace = control.snapshot();
    assert!(trace.violation.is_none());
    trace
        .events
        .into_iter()
        .filter_map(|event| match event {
            ControlEvent::Wait { duration } => Some(duration),
            _ => None,
        })
        .collect()
}

fn check(
    nullable: bool,
    selection: Selection<'_>,
    argument: EvaluatedArgument<'_>,
    expected: &[Option<bool>],
    durations: &[Duration],
) {
    for kernel in kernels(nullable) {
        let mut instance = instantiate(kernel);
        let control = EvaluationRecorder::new(true, None);
        let arguments = [argument];
        let output = instance.evaluate(selection, &arguments, &control).unwrap();
        assert!(output.errors().is_empty());
        let values = output
            .values()
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert_eq!(values.iter().collect::<Vec<_>>(), expected);
        assert_eq!(waits(&control), durations);
    }
}

#[test]
fn sleep_null_negative_zero_and_positive_rows_keep_original_waits_without_real_sleep() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(-7), Some(0), Some(3)]));
    check(
        true,
        Selection::all(4),
        EvaluatedArgument::Column(&values),
        &[None, Some(true), Some(true), Some(true)],
        &[Duration::ZERO, Duration::ZERO, Duration::from_secs(3)],
    );
}

#[test]
fn sleep_sparse_and_scalar_arguments_wait_only_in_selected_order() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![90, 2, 80, 1]));
    let selection = Selection::try_sparse(4, &[1, 3]).unwrap();
    check(
        false,
        selection,
        EvaluatedArgument::Column(&values),
        &[Some(true), Some(true)],
        &[Duration::from_secs(2), Duration::from_secs(1)],
    );
    let scalar: ArrayRef = Arc::new(Int64Array::from(vec![2]));
    check(
        false,
        selection,
        EvaluatedArgument::Scalar(&scalar),
        &[Some(true), Some(true)],
        &[Duration::from_secs(2); 2],
    );
}

#[test]
fn sleep_empty_and_null_scalar_domains_never_wait() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![None::<i64>]));
    for rows in [0, 3] {
        check(
            true,
            Selection::all(rows),
            EvaluatedArgument::Scalar(&values),
            &vec![None; rows],
            &[],
        );
    }
    let values: ArrayRef = Arc::new(Int64Array::from(vec![8]));
    check(
        false,
        Selection::all(0),
        EvaluatedArgument::Scalar(&values),
        &[],
        &[],
    );
}

#[test]
fn sleep_wait_refusal_keeps_original_cause_and_stops_later_rows() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![0, 4, 8]));
    let args = [EvaluatedArgument::Column(&values)];
    for kernel in kernels(false) {
        let control = EvaluationRecorder::new(true, None);
        instantiate(kernel.clone())
            .evaluate(Selection::all(3), &args, &control)
            .unwrap();
        assert_eq!(
            waits(&control),
            [
                Duration::ZERO,
                Duration::from_secs(4),
                Duration::from_secs(8)
            ]
        );
        let baseline = control.snapshot();
        for (index, event) in baseline.events.iter().enumerate() {
            if !matches!(event, ControlEvent::Wait { .. }) {
                continue;
            }
            for failure in [
                KernelFailure::Cancelled,
                KernelFailure::DeadlineExceeded,
                KernelFailure::ResourceExhausted,
                KernelFailure::Operational(KernelDiagnostic::new("original wait refusal")),
            ] {
                let mut instance = instantiate(kernel.clone());
                let control = EvaluationRecorder::new(
                    true,
                    Some(Injection {
                        position: index + 1,
                        cause: failure.clone(),
                    }),
                );
                assert!(matches!(
                    instance.evaluate(Selection::all(3), &args, &control),
                    Err(actual) if actual == failure
                ));
                assert!(matches!(
                    instance.evaluate(Selection::all(3), &args, &control),
                    Err(KernelFailure::InstanceFailed)
                ));
                let trace = control.snapshot();
                assert!(trace.violation.is_none());
                assert_eq!(trace.events, &baseline.events[..=index]);
            }
        }
    }
}

#[test]
fn sleep_entry_control_refusal_does_not_wait() {
    let values: ArrayRef = Arc::new(Int64Array::from(vec![2]));
    let args = [EvaluatedArgument::Column(&values)];
    for kernel in kernels(false) {
        for cause in [
            KernelFailure::Cancelled,
            KernelFailure::DeadlineExceeded,
            KernelFailure::ResourceExhausted,
        ] {
            let control = EvaluationRecorder::new(
                true,
                Some(Injection {
                    position: 1,
                    cause: cause.clone(),
                }),
            );
            assert!(matches!(
                instantiate(kernel.clone()).evaluate(Selection::all(1), &args, &control),
                Err(actual) if actual == cause
            ));
            assert!(waits(&control).is_empty());
        }
    }
}
