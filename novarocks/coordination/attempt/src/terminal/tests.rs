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

//! Selection preserves the original failure, observation token and accepted seal.

use super::*;
use crate::{
    failure::{AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure},
    ids::{IdSeed, OperationIds},
};
use novarocks_coordination_types::AttemptFailureClass;
use novarocks_execution_types::{AbortCause, TerminationDetail, operation::OperationResult};
use novarocks_execution_types::{
    NodeExecutionRef, OperationKind, OperationOutcome, TaskOperationId,
};
use std::num::NonZeroU64;
fn now(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}
fn token(n: u64) -> AttemptRequestToken {
    AttemptRequestToken::new(NonZeroU64::new(n).unwrap())
}
fn backend(n: u64) -> WorkerProcessId {
    crate::test_support::backend(n)
}
fn operation(n: u128) -> TaskOperationId {
    OperationIds::new(IdSeed::new(n, 1)).issue()
}
fn part() -> NodeExecutionRef {
    crate::test_support::remote(1).node_execution()
}
fn host(n: u64) -> AttemptFailure {
    AttemptFailure::Host(HostProjectedFailure {
        original: HostFailureRef(NonZeroU64::new(n).unwrap()),
        kind: HostFailureKind::Execution,
        class: AttemptFailureClass::ExecutionFailure,
        site: AttemptFailureSite::Attempt,
    })
}
fn task(peer: bool) -> SelectedTaskTermination {
    SelectedTaskTermination::new(
        crate::test_support::remote(2).identity(),
        TerminationDetail::Aborted(if peer {
            AbortCause::PeerTaskFailed
        } else {
            AbortCause::QueryFailed
        }),
    )
}
fn unknown(n: u64) -> AttemptFailure {
    AttemptFailure::TaskProtocol(Box::new(
        TaskExecutionError::PreReadyHeaderTransportUnknown {
            backend: backend(n),
        },
    ))
}
fn refusal(create: bool) -> AttemptFailure {
    header_or_create_refusal(create, false)
}
fn header_or_create_refusal(create: bool, prior_unknown: bool) -> AttemptFailure {
    let rejection = OperationResult::Verdict {
        outcome: OperationOutcome::IdentityMismatch,
        detail: None,
        acknowledgement: None,
    };
    AttemptFailure::TaskProtocol(Box::new(if create {
        TaskExecutionError::OperationFailed {
            task: Some(crate::test_support::remote(1).identity()),
            create_rejected_without_custody: false,
            node_execution: part(),
            operation_id: operation(10),
            kind: OperationKind::CreateTask,
            rejection,
        }
    } else {
        TaskExecutionError::PreReadyHeaderRejected {
            prior_unknown,
            node_execution: part(),
            operation_id: operation(10),
            rejection,
        }
    }))
}
fn window(observation: WorkerProcessId, remaining: Option<u64>) -> OriginalHorizon {
    OriginalHorizon {
        observation,
        remaining: remaining.map(Duration::from_millis),
    }
}
fn current_window(
    controller: &TerminalController,
    remaining: Option<u64>,
) -> Option<OriginalHorizon> {
    controller
        .observation()
        .map(|observation| window(observation, remaining))
}
fn facts<'a>(
    controller: &TerminalController,
    success: bool,
    task: Option<&'a SelectedTaskTermination>,
    remaining: Option<u64>,
    wake: TerminalWake,
) -> TerminalFacts<'a> {
    TerminalFacts {
        success_ready: success,
        selected_task: task,
        horizon: current_window(controller, remaining),
        wake,
    }
}
fn poll(
    controller: &mut TerminalController,
    at: u64,
    success: bool,
    selected: Option<&SelectedTaskTermination>,
    remaining: Option<u64>,
    wake: TerminalWake,
    request: Option<u64>,
) -> TerminalDirective {
    let facts = facts(controller, success, selected, remaining, wake);
    controller.poll(now(at), facts, request.map(token)).unwrap()
}
fn selected_failure(directive: TerminalDirective) -> AttemptFailure {
    match directive {
        TerminalDirective::Selected(AttemptTerminal::Failed(failure)) => failure,
        other => panic!("expected original failure, got {other:?}"),
    }
}
#[test]
fn accepted_root_and_normal_drain_win_before_failure_task_cancel_but_wait_for_real_gate_ready() {
    let mut controller = TerminalController::new();
    let pending = host(1);
    let selected = task(false);
    controller.record_original_failure(pending.clone());
    controller.observe_stop(AttemptStopReason::Client, host(2));
    assert!(matches!(
        poll(
            &mut controller,
            0,
            true,
            Some(&selected),
            None,
            TerminalWake::Round,
            None
        ),
        TerminalDirective::Selected(AttemptTerminal::Completed)
    ));
    assert_eq!(controller.residual(), Some(&pending));
    controller.observe_stop(AttemptStopReason::LogicalExecutionFailed, host(3));
    assert_eq!(controller.stop_reason(), Some(AttemptStopReason::Client));
    assert!(matches!(
        controller.terminal(),
        Some(AttemptTerminal::Completed)
    ));
    assert!(!controller.record_original_failure(host(4)));
}
#[test]
fn sealed_root_without_completed_strict_tail_does_not_mask_original_failure() {
    let mut controller = TerminalController::new();
    controller.record_original_failure(host(1));
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            0,
            false,
            None,
            None,
            TerminalWake::Round,
            None
        )),
        host(1)
    );
}
#[test]
fn forced_failure_still_requires_actual_gate_preparation_before_publication() {
    let mut controller = TerminalController::new();
    controller.record_original_failure(host(1));
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            0,
            false,
            None,
            None,
            TerminalWake::Continuation,
            None
        )),
        host(1)
    );
}
#[test]
fn only_typed_ordinary_observation_loss_yields_to_original_task_cause_even_when_gate_not_ready() {
    for state in [
        NodeExecutionObservationFailure::ConnectionLost,
        NodeExecutionObservationFailure::Transport("identity violation"),
    ] {
        let mut controller = TerminalController::new();
        let selected = task(false);
        controller.record_original_failure(AttemptFailure::TaskProtocol(Box::new(
            TaskExecutionError::NodeExecutionUnobservable {
                backend: backend(1),
                state,
            },
        )));
        assert_eq!(
            selected_failure(poll(
                &mut controller,
                0,
                false,
                Some(&selected),
                None,
                TerminalWake::Round,
                None
            )),
            AttemptFailure::SelectedTask(selected)
        );
    }
    let mut controller = TerminalController::new();
    let selected = task(false);
    let original =
        AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::NodeExecutionUnobservable {
            backend: backend(1),
            state: NodeExecutionObservationFailure::IdentityViolation("connection_lost"),
        }));
    controller.record_original_failure(original.clone());
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            0,
            false,
            Some(&selected),
            None,
            TerminalWake::Round,
            None
        )),
        original
    );
}
#[test]
fn selected_task_is_memoized_but_unselected_task_waiting_for_gate_does_not_override_cancel_wake() {
    let selected = task(false);
    let mut controller = TerminalController::new();
    controller.observe_stop(AttemptStopReason::Deadline, host(9));
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            1,
            false,
            Some(&selected),
            None,
            TerminalWake::Cancellation,
            None
        )),
        host(9)
    );
    let mut first = TerminalController::new();
    assert_eq!(
        selected_failure(poll(
            &mut first,
            0,
            false,
            Some(&selected),
            None,
            TerminalWake::Round,
            None
        )),
        AttemptFailure::SelectedTask(selected.clone())
    );
    first.record_original_failure(host(1));
    assert_eq!(
        first.terminal(),
        Some(&AttemptTerminal::Failed(AttemptFailure::SelectedTask(
            selected
        )))
    );
}
#[test]
fn peer_placeholder_is_not_selected_as_an_originating_task_failure() {
    let mut controller = TerminalController::new();
    let peer = task(true);
    assert!(matches!(
        poll(
            &mut controller,
            0,
            false,
            Some(&peer),
            None,
            TerminalWake::Round,
            None
        ),
        TerminalDirective::Wait
    ));
    assert!(controller.terminal().is_none());
}
#[test]
fn unknown_refines_only_once_to_definite_original_failure_and_duplicate_unknown_cannot_replace_it()
{
    let mut controller = TerminalController::new();
    controller.record_original_failure(unknown(1));
    assert!(!controller.record_original_failure(unknown(2)));
    assert_eq!(controller.observation(), Some(backend(1)));
    assert!(controller.record_original_failure(host(3)));
    assert!(!controller.record_original_failure(host(4)));
    assert!(!controller.record_original_failure(unknown(1)));
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            0,
            false,
            None,
            None,
            TerminalWake::Round,
            None
        )),
        host(3)
    );
}
#[test]
fn unknown_positive_replacement_precedes_expired_or_absent_horizon_while_unobserved_never_guesses_loss()
 {
    for remaining in [None, Some(0)] {
        let mut controller = TerminalController::new();
        controller.record_original_failure(unknown(1));
        assert!(
            matches!(poll(&mut controller,10,false,None,remaining,TerminalWake::Round,Some(1)),TerminalDirective::ObserveProcess {original,..} if original==backend(1))
        );
        controller
            .process_reply(
                now(11),
                token(1),
                backend(1),
                now(10),
                MembershipObservation::ExactReplacement(backend(2)),
                current_window(&controller, remaining).unwrap(),
            )
            .unwrap();
        assert_eq!(
            selected_failure(poll(
                &mut controller,
                11,
                false,
                None,
                None,
                TerminalWake::Continuation,
                None
            )),
            AttemptFailure::BackendReplaced {
                original: backend(1),
                replacement: backend(2)
            }
        );
        let mut unknown_controller = TerminalController::new();
        unknown_controller.record_original_failure(unknown(1));
        poll(
            &mut unknown_controller,
            10,
            false,
            None,
            remaining,
            TerminalWake::Round,
            Some(1),
        );
        unknown_controller
            .process_reply(
                now(11),
                token(1),
                backend(1),
                now(10),
                MembershipObservation::Unobserved,
                current_window(&unknown_controller, remaining).unwrap(),
            )
            .unwrap();
        assert_eq!(
            selected_failure(poll(
                &mut unknown_controller,
                11,
                false,
                None,
                None,
                TerminalWake::Continuation,
                None
            )),
            unknown(1)
        );
    }
}
#[test]
fn dependent_create_refusal_preserves_the_replayed_header_only_on_its_own_node() {
    let rejected = |index| {
        let task = crate::test_support::remote(index);
        AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::OperationFailed {
            task: Some(task.identity()),
            create_rejected_without_custody: false,
            node_execution: task.node_execution(),
            operation_id: operation(10 + u128::from(index)),
            kind: OperationKind::CreateTask,
            rejection: OperationResult::Verdict {
                outcome: OperationOutcome::NodeExecutionNotEstablished,
                detail: None,
                acknowledgement: None,
            },
        }))
    };
    let mut controller = TerminalController::new();
    assert!(controller.record_original_failure(header_or_create_refusal(false, true)));
    assert!(!controller.record_original_failure(rejected(1)));
    assert_eq!(controller.observation(), Some(part().worker_process_id()));
    assert!(controller.record_original_failure(rejected(2)));
    assert_eq!(controller.observation(), None);
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            10,
            false,
            None,
            None,
            TerminalWake::Round,
            None,
        )),
        rejected(2)
    );
}

#[test]
fn replay_identity_refusal_requires_separate_replacement_evidence() {
    let original = header_or_create_refusal(false, true);
    let process = part().worker_process_id();
    for (sample, expected) in [
        (MembershipObservation::Unobserved, original.clone()),
        (
            MembershipObservation::ExactReplacement(backend(2)),
            AttemptFailure::BackendReplaced {
                original: process,
                replacement: backend(2),
            },
        ),
    ] {
        let mut controller = TerminalController::new();
        controller.record_original_failure(original.clone());
        assert!(
            matches!(poll(&mut controller, 10, false, None, None, TerminalWake::Round, Some(1)),
            TerminalDirective::ObserveProcess { original, .. } if original == process)
        );
        controller
            .process_reply(
                now(11),
                token(1),
                process,
                now(10),
                sample,
                window(process, None),
            )
            .unwrap();
        assert_eq!(
            selected_failure(poll(
                &mut controller,
                11,
                false,
                None,
                None,
                TerminalWake::Continuation,
                None
            )),
            expected
        );
    }
}
// Private controller directives distinguish immediate failure from a process read.
#[test]
fn identity_refusal_never_waits_for_a_successor_process() {
    for create in [true, false] {
        let mut controller = TerminalController::new();
        let original = refusal(create);
        controller.record_original_failure(original.clone());
        assert_eq!(controller.observation(), None);
        assert_eq!(
            selected_failure(poll(
                &mut controller,
                0,
                false,
                None,
                None,
                TerminalWake::Round,
                None
            )),
            original
        );
        assert_eq!(controller.next_deadline(), None);
    }
}
#[test]
fn forced_original_cut_survives_async_prepare_gap_but_never_claims_actual_exit() {
    for accepted_task in [false, true] {
        let mut controller = TerminalController::new();
        let original = if accepted_task { unknown(1) } else { host(8) };
        controller.record_original_failure(original.clone());
        let task = task(false);
        let selected = accepted_task.then_some(&task);
        let failure = selected_failure(poll(
            &mut controller,
            0,
            false,
            selected,
            Some(100),
            TerminalWake::Round,
            None,
        ));
        controller.observe_stop(AttemptStopReason::Client, host(9));
        assert_eq!(controller.stop_reason(), Some(AttemptStopReason::Client));
        assert!(!controller.record_original_failure(host(10)));
        assert_eq!(
            controller.terminal(),
            Some(&AttemptTerminal::Failed(failure.clone()))
        );
        assert_eq!(
            failure,
            if accepted_task {
                AttemptFailure::SelectedTask(task)
            } else {
                original
            }
        );
    }
}
#[test]
fn original_turn_holds_across_request_credit_full_without_busy_deadline_or_later_seal() {
    let mut controller = TerminalController::new();
    let original = unknown(1);
    controller.record_original_failure(original.clone());
    assert!(matches!(
        poll(
            &mut controller,
            0,
            false,
            None,
            Some(100),
            TerminalWake::Round,
            None
        ),
        TerminalDirective::NeedRequestCredit
    ));
    assert!(!controller.permits_protocol_turn());
    assert_eq!(controller.next_deadline(), None);
    assert!(matches!(
        poll(
            &mut controller,
            1,
            true,
            None,
            Some(99),
            TerminalWake::Continuation,
            None
        ),
        TerminalDirective::NeedRequestCredit
    ));
    let directive = poll(
        &mut controller,
        1,
        true,
        None,
        Some(99),
        TerminalWake::Continuation,
        Some(1),
    );
    assert!(matches!(
        directive,
        TerminalDirective::ObserveProcess { .. }
    ));
    controller
        .process_reply(
            now(100),
            token(1),
            backend(1),
            now(100),
            MembershipObservation::ExactOriginal,
            current_window(&controller, Some(0)).unwrap(),
        )
        .unwrap();
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            100,
            true,
            None,
            None,
            TerminalWake::Continuation,
            None
        )),
        original
    );
}
#[test]
fn no_positive_process_turn_releases_short_barrier_for_later_legal_success() {
    let mut controller = TerminalController::new();
    controller.record_original_failure(unknown(1));
    poll(
        &mut controller,
        0,
        false,
        None,
        Some(100),
        TerminalWake::Round,
        Some(1),
    );
    controller
        .process_reply(
            now(1),
            token(1),
            backend(1),
            now(1),
            MembershipObservation::ExactOriginal,
            current_window(&controller, Some(99)).unwrap(),
        )
        .unwrap();
    assert!(!controller.permits_protocol_turn());
    assert!(matches!(
        poll(
            &mut controller,
            1,
            true,
            None,
            Some(99),
            TerminalWake::Continuation,
            None
        ),
        TerminalDirective::Wait
    ));
    assert!(controller.permits_protocol_turn());
    assert!(matches!(
        poll(
            &mut controller,
            2,
            true,
            None,
            Some(98),
            TerminalWake::Round,
            None
        ),
        TerminalDirective::Selected(AttemptTerminal::Completed)
    ));
    assert_eq!(controller.residual(), Some(&unknown(1)));
}
#[test]
fn forced_task_cut_during_existing_gate_application_cannot_fall_through_to_stop() {
    let mut controller = TerminalController::new();
    controller.record_original_failure(unknown(1));
    controller.observe_stop(AttemptStopReason::Client, host(9));
    let original = task(false);
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            0,
            false,
            Some(&original),
            Some(100),
            TerminalWake::Round,
            None
        )),
        AttemptFailure::SelectedTask(original)
    );
}
#[test]
fn original_horizon_wakes_waiting_without_expired_timer_spin() {
    let mut controller = TerminalController::new();
    let original = unknown(1);
    controller.record_original_failure(original.clone());
    let request = 1;
    assert!(matches!(
        poll(
            &mut controller,
            0,
            false,
            None,
            Some(2),
            TerminalWake::Continuation,
            Some(request)
        ),
        TerminalDirective::ObserveProcess { .. }
    ));
    controller
        .process_reply(
            now(1),
            token(request),
            backend(1),
            now(1),
            MembershipObservation::ExactOriginal,
            current_window(&controller, Some(1)).unwrap(),
        )
        .unwrap();
    assert_eq!(controller.next_deadline(), Some(now(2)));
    assert!(!controller.permits_protocol_turn());
    assert!(matches!(
        poll(
            &mut controller,
            1,
            false,
            None,
            Some(1),
            TerminalWake::Continuation,
            None
        ),
        TerminalDirective::Wait
    ));
    assert!(controller.permits_protocol_turn());
    let directive = poll(
        &mut controller,
        2,
        false,
        None,
        Some(0),
        TerminalWake::Continuation,
        Some(3),
    );
    // Unknown performs its last actual positive read before the
    // original expired horizon can select the retained failure.
    assert!(
        matches!(directive,TerminalDirective::ObserveProcess { request,.. } if request==token(3))
    );
    assert_eq!(controller.next_deadline(), None);
    controller
        .process_reply(
            now(2),
            token(3),
            backend(1),
            now(2),
            MembershipObservation::ExactOriginal,
            current_window(&controller, Some(0)).unwrap(),
        )
        .unwrap();
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            2,
            false,
            None,
            None,
            TerminalWake::Continuation,
            None
        )),
        original
    );
    assert_eq!(controller.next_deadline(), None);
}
#[test]
fn sample_predating_its_actual_request_cannot_reuse_cached_positive_replacement() {
    let mut controller = TerminalController::new();
    controller.record_original_failure(unknown(1));
    poll(
        &mut controller,
        20,
        false,
        None,
        Some(80),
        TerminalWake::Continuation,
        Some(2),
    );
    assert!(
        controller
            .process_reply(
                now(21),
                token(2),
                backend(1),
                now(19),
                MembershipObservation::ExactReplacement(backend(2)),
                current_window(&controller, Some(79)).unwrap()
            )
            .is_err()
    );
    assert!(controller.sample.is_some());
    assert!(matches!(
        controller.pending.as_ref().unwrap().failure,
        AttemptFailure::TaskProtocol(_)
    ));
    controller
        .process_reply(
            now(21),
            token(2),
            backend(1),
            now(20),
            MembershipObservation::ExactOriginal,
            current_window(&controller, Some(79)).unwrap(),
        )
        .unwrap();
    assert_eq!(controller.next_deadline(), Some(now(100)));
}
#[test]
fn cancellation_preserves_rejection_but_unknown_uses_original_typed_stop_even_when_gate_not_ready()
{
    for rejected in [false, true] {
        let mut controller = TerminalController::new();
        let original = if rejected {
            controller.record_original_failure(refusal(true));
            refusal(true)
        } else {
            controller.record_original_failure(unknown(1));
            unknown(1)
        };
        let stop = host(25);
        controller.observe_stop(AttemptStopReason::DrainDeadline, stop.clone());
        let selected = selected_failure(poll(
            &mut controller,
            0,
            false,
            None,
            Some(100),
            TerminalWake::Cancellation,
            None,
        ));
        assert_eq!(selected, if rejected { original } else { stop });
    }
}
#[test]
fn unrelated_host_kind_class_and_text_never_create_a_pre_ready_unknown_policy() {
    let mut controller = TerminalController::new();
    let original = HostProjectedFailure {
        original: HostFailureRef(NonZeroU64::new(25).unwrap()),
        kind: HostFailureKind::LogicalActor,
        class: AttemptFailureClass::ExecutionFailure,
        site: AttemptFailureSite::Attempt,
    };
    controller.record_original_failure(AttemptFailure::Host(original));
    assert_eq!(controller.observation(), None);
    assert_eq!(
        selected_failure(poll(
            &mut controller,
            0,
            false,
            None,
            None,
            TerminalWake::Round,
            None
        )),
        AttemptFailure::Host(original)
    );
}
#[test]
fn old_unknown_sample_after_definite_refinement_cannot_attach_to_new_refusal_or_resurrect_terminal()
{
    let mut controller = TerminalController::new();
    controller.record_original_failure(unknown(1));
    poll(
        &mut controller,
        0,
        false,
        None,
        Some(100),
        TerminalWake::Round,
        Some(1),
    );
    let old = window(backend(1), Some(100));
    controller.record_original_failure(refusal(true));
    assert_eq!(
        controller
            .process_reply(
                now(1),
                token(1),
                backend(1),
                now(1),
                MembershipObservation::ExactReplacement(backend(2)),
                old
            )
            .unwrap(),
        ReplyDisposition::Stale
    );
    assert!(controller.sample.is_none());
    let selected = selected_failure(poll(
        &mut controller,
        1,
        false,
        None,
        Some(99),
        TerminalWake::Cancellation,
        None,
    ));
    assert_eq!(selected, refusal(true));
    assert_eq!(
        controller.terminal(),
        Some(&AttemptTerminal::Failed(refusal(true)))
    );
}
