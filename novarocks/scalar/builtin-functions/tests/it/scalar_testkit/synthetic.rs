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

mod fixture;

use std::{
    collections::HashSet,
    sync::{Arc, atomic::Ordering},
};

use novarocks_functions::testkit::scalar::{
    ArgumentKind, CheckContext, CheckFailure, CheckIssue, CheckOperation, Coverage,
    DifferentialExemption, ExpectedRow, InjectedCause, NonNullArguments, RowErrorReport,
    RowLocation, RunShape, ScalarReport, SkippedCheck,
};
use novarocks_functions::testkit::{
    ControlEvent, ControlViolation, ControlViolationReason, callback_causes,
};
use novarocks_functions::{
    DataFailureReason, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK, PurePreparationSource,
};
use novarocks_scalar_types::{FunctionInstanceState, FunctionVolatility};

use fixture::{BODY_WORK, Effects, Fixture, Kernel, ROW_ERROR, WAIT};

#[test]
fn correct_kernel_receives_the_reported_shapes_and_replays_each_callback() {
    let fixture = Fixture::new(Kernel::Correct, Effects::Ordinary);
    let report = fixture.ordinary("correct scalar").unwrap();
    assert_full_run(&report);
    assert_eq!(report.skipped, [SkippedCheck::BroadcastUnsupported(1)]);
    let seen = fixture.seen.invocations.lock().unwrap();
    for run in &report.runs {
        if run.context.selected_rows.is_empty() {
            assert!(run.values.is_empty());
            assert!(run.errors.is_empty());
            continue;
        }
        assert!(
            seen.iter().any(|invocation| {
                invocation.rows == run.context.selected_rows
                    && invocation.arguments == run.context.arguments
            }),
            "{:?}",
            run.context
        );
    }
    assert!(seen.iter().all(|invocation| !invocation.rows.is_empty()));
    assert!(seen.iter().any(|invocation| {
        invocation.rows == [1, 3]
            && invocation
                .arguments
                .iter()
                .all(|argument| argument.kind == ArgumentKind::SelectedColumn && argument.rows == 2)
    }));
    assert!(seen.iter().any(|invocation| {
        invocation.rows == [1, 3]
            && invocation.arguments[0].kind == ArgumentKind::Scalar
            && invocation.arguments[0].rows == 1
            && invocation.arguments[1].kind == ArgumentKind::Column
            && invocation.arguments[1].rows == 4
    }));
}

#[test]
fn each_default_instance_uses_a_distinct_allocation_ledger() {
    let fixture = Fixture::new(Kernel::ReserveDefaultHost, Effects::Ordinary);
    let report = fixture.ordinary("independent default hosts").unwrap();
    let mut hosts = fixture.seen.hosts.lock().unwrap();
    assert!(hosts.len() >= 2);
    assert_eq!(
        hosts.len(),
        report.runs.len() + report.evaluation_replays.len()
    );
    let addresses = hosts
        .iter()
        .map(|host| Arc::as_ptr(&host.allocator).cast::<()>())
        .collect::<HashSet<_>>();
    assert_eq!(addresses.len(), hosts.len());
    hosts.clear();
}

#[test]
fn original_row_access_panics_only_in_the_target_compact_evaluation() {
    let fixture = Fixture::new(Kernel::OriginalRowOnCompact, Effects::Ordinary);
    let failure = fixture.ordinary("wrong compact input index").unwrap_err();
    let CheckFailure::Panic { context, message } = failure else {
        panic!("expected the compact kernel's Arrow panic, got {failure:?}");
    };
    assert_eq!(context.sample, "wrong compact input index");
    assert_eq!(context.operation, CheckOperation::Evaluate);
    assert_eq!(context.source, Some(PurePreparationSource::Fresh));
    assert_eq!(context.shape, Some(RunShape::Compact));
    assert_eq!(context.selected_rows, [1, 3]);
    assert_eq!(context.arguments[0].kind, ArgumentKind::SelectedColumn);
    assert_eq!(context.arguments[0].rows, 2);
    assert!(context.injection.is_none());
    assert!(message.contains("index 3"), "{message}");
    assert!(message.contains("length 2"), "{message}");
}

#[test]
fn original_row_error_ordinal_is_distinguished_from_a_valid_sql_null() {
    let fixture = Fixture::new(Kernel::OriginalRowErrorOrdinal, Effects::Ordinary);
    let failure = fixture
        .check(
            "wrong row data error ordinal",
            [None, Some(13), None, None],
            None,
            &[
                ExpectedRow::SqlNull,
                ExpectedRow::RowError {
                    reason: DataFailureReason::InvalidValue,
                    message: ROW_ERROR,
                    public_diagnostic: None,
                },
                ExpectedRow::SqlNull,
                ExpectedRow::SqlNull,
            ],
            None,
        )
        .unwrap_err();
    let (context, issue) = checked(failure);
    assert_eq!(context.operation, CheckOperation::Compare);
    assert_eq!(context.shape, Some(RunShape::Original));
    assert_eq!(context.selected_rows, [1, 3]);

    let CheckIssue::RowErrors { expected, actual } = *issue else {
        panic!("expected journal comparison, got {issue:?}");
    };
    let error = |selected_ordinal, original_row| RowErrorReport {
        location: RowLocation {
            selected_ordinal,
            original_row,
        },
        reason: DataFailureReason::InvalidValue,
        message: ROW_ERROR.into(),
        public_diagnostic: None,
    };
    assert_eq!(expected, [error(0, 1)]);
    assert_eq!(actual, [error(1, 3)]);
}

#[test]
fn original_row_access_to_a_broadcast_scalar_fails_at_the_supported_argument() {
    let fixture = Fixture::new(Kernel::OriginalRowOnScalar, Effects::Ordinary);
    let (context, issue) = checked(fixture.ordinary("wrong broadcast row").unwrap_err());
    assert_eq!(context.operation, CheckOperation::Broadcast);
    assert_eq!(context.source, Some(PurePreparationSource::Fresh));
    assert_eq!(context.selected_rows, [1, 3]);
    assert_eq!(
        context.shape,
        Some(RunShape::BroadcastScalar {
            argument: 0,
            source_row: 0
        })
    );
    let CheckIssue::Comparison { location, detail } = *issue else {
        panic!("expected broadcast value comparison, got {issue:?}");
    };
    assert_eq!(
        location,
        Some(RowLocation {
            selected_ordinal: 0,
            original_row: 1
        })
    );
    assert!(
        detail.contains("Scalar") && detail.contains("Column"),
        "{detail}"
    );
}

#[test]
fn a_callback_after_control_refusal_names_the_first_extra_event() {
    let fixture = Fixture::new(Kernel::CallbackAfterRefusal, Effects::Ordinary);
    let (context, issue) = checked(fixture.ordinary("continues after refusal").unwrap_err());
    let (position, violation, events, outcome) = after_body_refusal(&context, *issue);
    assert_eq!(
        violation.reason,
        ControlViolationReason::AfterRefusal { position }
    );
    assert_eq!(
        violation.event,
        ControlEvent::Checkpoint {
            units: BODY_WORK + 1
        }
    );
    assert_eq!(violation.event_index, position + 1);
    assert_eq!(events[position], violation.event);
    assert_eq!(outcome, Err(KernelFailure::Cancelled));
}

#[test]
fn swallowing_control_refusal_cannot_publish_the_kernel_success() {
    let fixture = Fixture::new(Kernel::SwallowRefusal, Effects::Ordinary);
    let (context, issue) = checked(fixture.ordinary("swallows refusal").unwrap_err());
    let (position, violation, events, outcome) = after_body_refusal(&context, *issue);
    assert_eq!(fixture.seen.ignored_refusals.load(Ordering::Relaxed), 1);
    // Output validation tried to continue after the body returned success.
    assert_eq!(
        violation.reason,
        ControlViolationReason::AfterRefusal { position }
    );
    assert_eq!(violation.event_index, position + 1);
    assert_eq!(events[position], violation.event);
    assert_eq!(outcome, Err(KernelFailure::Cancelled));
}

#[test]
fn excessive_runtime_work_is_reported_without_a_panic() {
    let fixture = Fixture::new(Kernel::OverWorkLimit, Effects::Ordinary);
    let (context, issue) = checked(fixture.ordinary("reports too much work").unwrap_err());
    assert_evaluate_baseline(&context);
    let CheckIssue::Control { violation, .. } = *issue else {
        panic!("expected a work bound violation, got {issue:?}");
    };
    assert_eq!(
        violation.reason,
        ControlViolationReason::OverWorkLimit {
            limit: MAX_UNOBSERVED_KERNEL_WORK
        }
    );
    assert_eq!(
        violation.event,
        ControlEvent::Checkpoint {
            units: MAX_UNOBSERVED_KERNEL_WORK + 1
        }
    );
}

#[test]
fn undeclared_wait_is_reported_without_a_panic() {
    let fixture = Fixture::new(Kernel::Wait, Effects::Ordinary);
    let (context, issue) = checked(fixture.ordinary("waits without declaration").unwrap_err());
    assert_evaluate_baseline(&context);
    let CheckIssue::Control { violation, .. } = *issue else {
        panic!("expected a wait violation, got {issue:?}");
    };
    assert_eq!(violation.reason, ControlViolationReason::UndeclaredWait);
    assert_eq!(violation.event, ControlEvent::Wait { duration: WAIT });
}

#[test]
fn a_declared_wait_is_observed_and_injected_without_repeating_the_result() {
    let fixture = Fixture::new(Kernel::Wait, Effects::Wait);
    let report = fixture.ordinary("declared wait").unwrap();
    assert!(
        report
            .pair
            .call_effects()
            .observable_effects
            .controlled_wait
    );
    assert_eq!(
        report.pair.call_effects().value_stability,
        FunctionVolatility::Immutable
    );
    assert_exempt(&report, DifferentialExemption::ControlledWait);
    let wait = ControlEvent::Wait { duration: WAIT };
    let position = report.runs[0]
        .trace
        .events
        .iter()
        .position(|event| *event == wait)
        .unwrap()
        + 1;
    let replays = report
        .evaluation_replays
        .iter()
        .filter(|replay| replay.injection.position == position)
        .collect::<Vec<_>>();
    assert_eq!(replays.len(), 7);
    for replay in replays {
        assert_eq!(replay.events.last(), Some(&wait));
    }
}

#[test]
fn rng_sampling_alone_exempts_repeated_results() {
    let fixture = Fixture::new(Kernel::Correct, Effects::Rng);
    let report = fixture.ordinary("rng sampling").unwrap();
    assert_eq!(
        report.pair.call_effects().value_stability,
        FunctionVolatility::Immutable
    );
    assert!(report.pair.call_effects().observable_effects.rng_sampling);
    assert_exempt(&report, DifferentialExemption::RngSampling);
}

#[test]
fn scalar_instance_state_and_warning_effects_each_keep_full_checks() {
    for (effects, instance_state, warnings) in [
        (Effects::State, FunctionInstanceState::ScalarInstance, false),
        (Effects::Warnings, FunctionInstanceState::None, true),
    ] {
        let fixture = Fixture::new(Kernel::Correct, effects);
        let report = fixture.ordinary("scalar state or warnings").unwrap();
        assert_eq!(report.pair.call_effects().instance_state, instance_state);
        assert_eq!(
            report.pair.call_effects().observable_effects.warnings,
            warnings
        );
        assert_full_run(&report);
    }
}

#[test]
fn repeated_result_exemption_uses_this_calls_refined_volatility() {
    let fixture = Fixture::new(Kernel::Correct, Effects::RefineVolatility);
    let volatile = fixture
        .check(
            "volatile selected call",
            [Some(2), Some(3), Some(7), Some(11)],
            Some(0),
            &[const { ExpectedRow::Value }; 4],
            Some([Some(2), Some(3), Some(7), Some(11)]),
        )
        .unwrap();
    assert_eq!(
        volatile.pair.call_effects().value_stability,
        FunctionVolatility::Volatile
    );
    assert_exempt(&volatile, DifferentialExemption::Volatile);
    {
        let mut seen = fixture.seen.invocations.lock().unwrap();
        assert!(!seen.is_empty());
        assert!(seen.iter().all(|call| {
            call.rows == [0, 1, 2, 3]
                && call.arguments[0].kind == ArgumentKind::Column
                && call.arguments[1].kind == ArgumentKind::Constant
        }));
        seen.clear();
    }

    let stable = fixture
        .check(
            "stable selected call",
            [Some(2), Some(3), Some(7), Some(11)],
            Some(1),
            &[const { ExpectedRow::Value }; 4],
            Some([Some(3), Some(4), Some(8), Some(12)]),
        )
        .unwrap();
    assert_eq!(
        stable.pair.call_effects().value_stability,
        FunctionVolatility::Stable
    );
    assert_eq!(
        volatile.pair.bound().function_id,
        stable.pair.bound().function_id
    );
    assert_eq!(
        volatile.pair.bound().selected.overload,
        stable.pair.bound().selected.overload
    );
    assert_full_run(&stable);
    let seen = fixture.seen.invocations.lock().unwrap();
    for kind in [
        ArgumentKind::Column,
        ArgumentKind::SelectedColumn,
        ArgumentKind::Scalar,
    ] {
        assert!(
            seen.iter().any(|call| {
                call.rows == [1, 3]
                    && call.arguments[0].kind == kind
                    && call.arguments[1].kind == ArgumentKind::Constant
            }),
            "{kind:?}"
        );
    }
}

fn assert_evaluate_baseline(context: &CheckContext) {
    assert_eq!(context.operation, CheckOperation::Evaluate);
    assert_eq!(context.source, Some(PurePreparationSource::Fresh));
    assert_eq!(context.shape, Some(RunShape::Original));
    assert_eq!(context.selected_rows, [0, 1, 2, 3]);
    assert!(context.injection.is_none());
}

fn checked(failure: CheckFailure) -> (Box<CheckContext>, Box<CheckIssue>) {
    let CheckFailure::Check { context, issue } = failure else {
        panic!("expected a structured check failure, got {failure:?}");
    };
    (context, issue)
}

fn after_body_refusal(
    context: &CheckContext,
    issue: CheckIssue,
) -> (
    usize,
    ControlViolation,
    Vec<ControlEvent>,
    Result<(), KernelFailure>,
) {
    assert_eq!(context.operation, CheckOperation::Evaluate);
    assert_eq!(context.source, Some(PurePreparationSource::Fresh));
    assert_eq!(context.selected_rows, [0, 1, 2, 3]);
    let Some(InjectedCause::Evaluation(injection)) = &context.injection else {
        panic!("expected a runtime injection, got {context:?}");
    };
    assert_eq!(injection.cause, KernelFailure::Cancelled);
    let CheckIssue::Control {
        violation,
        events,
        outcome,
    } = issue
    else {
        panic!("expected control violation, got {issue:?}");
    };
    assert_eq!(
        events[injection.position - 1],
        ControlEvent::Checkpoint { units: BODY_WORK }
    );
    (injection.position, violation, events, outcome)
}

fn assert_full_run(report: &ScalarReport) {
    assert!(
        report
            .runs
            .iter()
            .any(|run| run.coverage.contains(&Coverage::Full))
    );
    for shape in [RunShape::Original, RunShape::Compact] {
        assert!(report.runs.iter().any(|run| {
            run.coverage.contains(&Coverage::DefaultSparse) && run.context.shape == Some(shape)
        }));
    }
    assert!(
        report
            .runs
            .iter()
            .any(|run| run.coverage.contains(&Coverage::Empty))
    );
    assert!(
        report
            .runs
            .iter()
            .any(|run| run.context.source == Some(PurePreparationSource::Frozen))
    );
    assert_eq!(report.non_null_arguments, NonNullArguments::Checked);
    assert_eq!(
        report
            .runs
            .iter()
            .filter(|run| run.coverage == [Coverage::NonNullArguments])
            .count(),
        1
    );
    assert_eq!(
        report
            .runs
            .iter()
            .filter(|run| run.coverage.contains(&Coverage::Broadcast))
            .count(),
        2
    );
    assert_replays(report);
}

fn assert_exempt(report: &ScalarReport, exempt: DifferentialExemption) {
    assert_eq!(report.skipped, [SkippedCheck::RepeatedResults(exempt)]);
    // The declaration check runs also when results cannot be compared again.
    assert_eq!(report.non_null_arguments, NonNullArguments::Checked);
    assert_eq!(report.runs.len(), 2);
    assert_eq!(report.runs[0].coverage, [Coverage::Author]);
    assert_eq!(report.runs[1].coverage, [Coverage::NonNullArguments]);
    assert_eq!(
        report.runs[0].context.source,
        Some(PurePreparationSource::Fresh)
    );
    assert_replays(report);
}

fn assert_replays(report: &ScalarReport) {
    assert_eq!(report.pair.fresh().source(), PurePreparationSource::Fresh);
    assert_eq!(report.pair.frozen().source(), PurePreparationSource::Frozen);
    assert_eq!(
        report.pair.fresh().call_contract(),
        report.pair.frozen().call_contract()
    );
    assert_eq!(report.compile.len(), 3);
    for operation in &report.compile {
        assert!(!operation.baseline.is_empty());
        assert_eq!(operation.replays.len(), operation.baseline.len() * 3);
    }
    let baseline = &report.runs[0].trace;
    let positions = baseline.injectable_positions();
    assert!(!positions.is_empty());
    let causes = callback_causes([
        "injected invalid scalar program",
        "injected internal scalar failure",
        "injected operational scalar failure",
    ]);
    assert_eq!(
        report.evaluation_replays.len(),
        positions.clone().count() * causes.len()
    );
    for position in positions {
        for cause in &causes {
            assert!(report.evaluation_replays.iter().any(|replay| {
                replay.injection.position == position
                    && replay.injection.cause == *cause
                    && replay.events == baseline.prefix_at(position).unwrap()
            }));
        }
    }
}
