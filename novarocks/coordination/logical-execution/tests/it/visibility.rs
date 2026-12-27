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

use super::support::*;
mod seal;
mod withdrawal;
fn stream_at_end_slot() -> Fixture {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin_pending();
    f.port(AttemptToLogicalBody::HeadersReady);
    f.finished_root();
    f.open(false);
    f.relay(RelayRequest::EndConsumed {
        root: root(1),
        end: end(0, 0),
        accepted_packets: 0,
        delivered_through: None,
    });
    assert_eq!(f.core.facts().conclusion(), None);
    f.seal();
    f
}
fn pending(f: &mut Fixture) {
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(6).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        novarocks_coordination_types::AttemptRootProjection {
            status,
            failure: novarocks_coordination_types::AttemptRootFailure::DerivedPending,
        },
    )));
}
#[test]
fn no_relay_read_precedes_the_original_installed_root_observation() {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    assert!(
        !f.effects
            .iter()
            .any(|e| matches!(e.body, LogicalEffectBody::Relay(RelayEffect::Start { .. })))
    );
    f.finished_root();
    assert!(
        f.effects
            .iter()
            .any(|e| matches!(e.body, LogicalEffectBody::Relay(RelayEffect::Start { .. })))
    );
}
#[test]
fn first_visibility_waits_the_original_schema_receipt_and_reserved_position() {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    f.finished_root();
    f.relay(RelayRequest::OpenDelivery {
        root: root(1),
        carrier: carrier(false),
    });
    let schema = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
        )
    });
    let token = f.relay(RelayRequest::RequestVisibility);
    assert!(!f.core.facts().output_visible());
    assert!(!f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::Relay(RelayEffect::Reply{token:t,response:RelayResponse::VisibilityGranted,..})if *t==token)));
    f.ack(
        schema.action,
        ActionResult::Consumer(ConsumerFact::SchemaWritten),
    );
    assert!(f.core.facts().output_visible());
    assert!(f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::Relay(RelayEffect::Reply{token:t,response:RelayResponse::VisibilityGranted,..})if *t==token)));
}
#[test]
fn success_follows_the_handoff_of_the_end_that_the_sealed_root_reserved() {
    let mut f = stream_at_end_slot();
    assert!(!f.core.facts().attempt().remote_tracking_ended);
    assert_eq!(f.core.facts().conclusion(), None);
    let enqueue = f.end_slot_ready();
    // A free client position only permits delivery.
    assert_eq!(f.core.facts().conclusion(), None);
    f.hand_off_end(enqueue);
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::ClientDisconnected,
    ));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
}
#[test]
fn a_failure_or_cancellation_after_the_ready_position_withholds_the_end() {
    for cancelled in [false, true] {
        let mut f = stream_at_end_slot();
        let enqueue = f.end_slot_ready();
        if cancelled {
            f.send(LogicalInput::Cancelled(
                novarocks_logical_execution::cancel::LogicalCancellationReason::ClientDisconnected,
            ));
        } else {
            finish_with_original_failure(&mut f);
        }
        assert!(!f.core.end_deliverable(activation(1)));
        let cause = f.core.facts().failure().cloned();
        assert!(cause.is_some());
        f.ack(enqueue, ActionResult::Consumer(ConsumerFact::EndWithheld));
        let ended = if cancelled {
            LogicalConclusion::Cancelled
        } else {
            LogicalConclusion::Failed
        };
        assert_eq!(f.core.facts().conclusion(), Some(ended));
        assert_eq!(f.core.facts().failure(), cause.as_ref());
        assert!(f.core.facts().supervision_failure().is_none());
    }
}
#[test]
fn an_end_handoff_must_name_the_pending_delivery_exactly_once() {
    use novarocks_logical_execution::CoreFault;
    struct Discard;
    impl EffectSink for Discard {
        fn emit(&mut self, _: LogicalEffect) {}
    }
    let mut f = stream_at_end_slot();
    let run = f.run.unwrap();
    let enqueue = f.end_slot_ready();
    let hand_off = |f: &mut Fixture, action| {
        f.core
            .handle(f.now, LogicalInput::EndHandedOff { action }, &mut Discard)
    };
    assert_eq!(hand_off(&mut f, run), Err(CoreFault::UnexpectedInput));
    assert_eq!(f.core.facts().conclusion(), None);
    assert_eq!(hand_off(&mut f, enqueue), Ok(()));
    assert_eq!(hand_off(&mut f, enqueue), Err(CoreFault::UnexpectedInput));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
}
#[test]
fn forged_end_cannot_reauthor_accepted_or_delivered_frontier() {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    f.finished_root();
    f.open(false);
    f.relay(RelayRequest::EndConsumed {
        root: root(1),
        end: end(2, 8),
        accepted_packets: 1,
        delivered_through: Some(0),
    });
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
}
#[test]
fn pending_authority_and_late_slot_readiness_are_a_legal_revocation_race() {
    let mut f = stream_at_end_slot();
    let slot = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    pending(&mut f);
    f.result(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(f.core.facts().conclusion(), None);
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
}
#[test]
fn a_closed_consumer_waits_the_scope_first_winner_before_any_success() {
    let mut f = stream_at_end_slot();
    let slot = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    f.send(LogicalInput::ConsumerClosed {
        source: LogicalSourceId::new(std::num::NonZeroU64::new(3).unwrap()),
    });
    f.result(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(f.core.facts().conclusion(), None);
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::DeadlineExceeded,
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(
        f.core.facts().failure().unwrap().kind(),
        novarocks_coordination_types::QueryExecutionErrorKind::DeadlineExceeded
    );
}
#[test]
fn stop_observation_never_replaces_original_authoritative_failure() {
    use novarocks_coordination_types::{
        ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError, QueryFailureReason,
        SelectedTaskTermination,
    };
    use novarocks_execution_types::{
        SafeDetail, TaskFailure, TerminationDetail,
        failure::{FailureFact, FailureProjection, FailureReason, domain},
    };
    let mut f = stream_at_end_slot();
    pending(&mut f);
    let source = f.take(|b| matches!(b, LogicalEffectBody::Relay(RelayEffect::Start { .. })));
    let observed = ExecutionFailureInput::new(
        FailureFact::stop_observation(FailureReason::new(
            domain::QUERY,
            std::num::NonZeroU16::new(58).unwrap(),
        )),
        SafeDetail::truncating("root task already reached a non-success terminal state"),
        ExecutionFailureSite::Coordinator,
    );
    let report = FailureReport {
        error: QueryExecutionError::from_execution(observed.clone()),
        original_attempt_failure: Some(Box::new(observed)),
    };
    f.result(
        source.action,
        ActionResult::Relay(RelayFact::Failed {
            activation: activation(1),
            failure: report.clone(),
            all_deliveries_settled: true,
        }),
    );
    assert_eq!(f.core.facts().conclusion(), None);
    assert!(f.core.facts().attempt().accepted_failure.is_none());
    let producer = TaskIdentity::new(
        activation(1).execution(),
        novarocks_execution_types::StageId::new(2).unwrap(),
        novarocks_execution_types::TaskId::new(1).unwrap(),
        root(1).worker_process_id(),
    );
    let selected = SelectedTaskTermination::new(
        producer,
        TerminationDetail::Failed(TaskFailure::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating("original producer failure"),
        )),
    );
    let original = ExecutionFailureInput::from_selected_task(&selected).unwrap();
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(6).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        novarocks_coordination_types::AttemptRootProjection {
            status,
            failure: novarocks_coordination_types::AttemptRootFailure::Authoritative(selected),
        },
    )));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().attempt().accepted_failure, Some(&original));
    let effect = f.take(|b| matches!(b, LogicalEffectBody::Relay(RelayEffect::Stop { .. })));
    f.ack(
        effect.action,
        ActionResult::Relay(RelayFact::Failed {
            activation: activation(1),
            failure: report,
            all_deliveries_settled: true,
        }),
    );
    assert_eq!(f.core.facts().attempt().accepted_failure, Some(&original));
}

fn selected_original_failure() -> novarocks_coordination_types::SelectedTaskTermination {
    use novarocks_coordination_types::{QueryFailureReason, SelectedTaskTermination};
    use novarocks_execution_types::{
        SafeDetail, TaskFailure, TerminationDetail, failure::FailureProjection,
    };
    SelectedTaskTermination::new(
        root(1),
        TerminationDetail::Failed(TaskFailure::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating("original authoritative Task cause before End handoff"),
        )),
    )
}

fn finish_with_original_failure(
    f: &mut Fixture,
) -> novarocks_coordination_types::ExecutionFailureInput {
    use novarocks_coordination_types::{
        AttemptRootFailure, AttemptRootProjection, ExecutionFailureInput,
    };
    let selected = novarocks_coordination_types::SelectedTaskTermination::new(
        TaskIdentity::new(
            activation(1).execution(),
            novarocks_execution_types::StageId::new(2).unwrap(),
            novarocks_execution_types::TaskId::new(1).unwrap(),
            root(1).worker_process_id(),
        ),
        selected_original_failure().detail().clone(),
    );
    let original = ExecutionFailureInput::from_selected_task(&selected).unwrap();
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(6).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        AttemptRootProjection {
            status,
            failure: AttemptRootFailure::Authoritative(selected),
        },
    )));
    original
}

#[test]
fn root_withdrawal_waits_for_original_authoritative_terminal() {
    // #1154: withdrawing the read source asks the original control owner.
    // Neither relay stop nor the control-delivered receipt authors a failure.
    use novarocks_coordination_types::{
        AttemptRootFailure, AttemptRootProjection, ExecutionFailureInput, QueryExecutionError,
    };
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    let running = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(3).unwrap(),
        TaskState::Running,
        None,
        TaskOutputFacts::new(false),
    )
    .unwrap();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        AttemptRootProjection {
            status: running,
            failure: AttemptRootFailure::None,
        },
    )));
    f.open(false);
    f.relay(RelayRequest::RootWithdrawn { root: root(1) });
    let demand = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::AttemptPort(p)
                if matches!(p.body, LogicalToAttemptBody::TerminalControlDemand { .. })
        )
    });
    let LogicalEffectBody::AttemptPort(demand) = demand.body else {
        unreachable!()
    };
    let LogicalToAttemptBody::TerminalControlDemand { root: demanded } = demand.body else {
        unreachable!()
    };
    assert_eq!(demanded, root(1));
    assert_eq!(f.core.facts().conclusion(), None);
    assert!(f.core.facts().failure().is_none());
    assert!(f.core.facts().attempt().accepted_failure.is_none());
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Relay(RelayEffect::Stop { activation: a }) if a == activation(1)
    )));
    let effect = f.take(|b| matches!(b, LogicalEffectBody::Relay(RelayEffect::Stop { .. })));
    f.ack(
        effect.action,
        ActionResult::Relay(RelayFact::Stopped {
            activation: activation(1),
            all_deliveries_settled: true,
        }),
    );
    f.port(AttemptToLogicalBody::TerminalControlResult { result: Ok(()) });
    assert_eq!(f.core.facts().conclusion(), None);
    assert!(f.core.facts().failure().is_none());
    let selected = selected_original_failure();
    let original = ExecutionFailureInput::from_selected_task(&selected).unwrap();
    let failing = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(4).unwrap(),
        TaskState::Failing,
        Some(selected.detail().clone()),
        TaskOutputFacts::new(false),
    )
    .unwrap();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        AttemptRootProjection {
            status: failing,
            failure: AttemptRootFailure::DerivedPending,
        },
    )));
    assert_eq!(f.core.facts().conclusion(), None);
    assert!(f.core.facts().failure().is_none());
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(5).unwrap(),
        TaskState::Failed,
        Some(selected.detail().clone()),
        TaskOutputFacts::new(false),
    )
    .unwrap();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        AttemptRootProjection {
            status,
            failure: AttemptRootFailure::Authoritative(selected),
        },
    )));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(
        f.core.facts().failure(),
        Some(&QueryExecutionError::from_execution(original.clone()))
    );
    assert_eq!(f.core.facts().attempt().accepted_failure, Some(&original));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(
            ConsumerEffect::ReserveEndSlot { .. } | ConsumerEffect::EnqueueEnd { .. }
        )
    )));
}

#[test]
fn authoritative_failure_after_root_facts_beats_late_end_slot_readiness() {
    let mut f = stream_at_end_slot();
    let slot = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    let original = finish_with_original_failure(&mut f);
    f.ack(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(
        f.core.facts().failure().unwrap().execution_failure(),
        Some(&original)
    );
    assert_eq!(f.core.facts().attempt().accepted_failure, Some(&original));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
}

#[test]
fn committed_end_success_cannot_be_revoked_by_late_original_task_failure() {
    let mut f = stream_at_end_slot();
    let enqueue = f.end_slot_ready();
    f.hand_off_end(enqueue);
    finish_with_original_failure(&mut f);
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
    assert!(f.core.facts().attempt().accepted_failure.is_none());
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(_))
    )));
}

fn delivery_failure() -> novarocks_coordination_types::QueryExecutionError {
    novarocks_coordination_types::QueryExecutionError::from_execution(
        novarocks_coordination_types::ExecutionFailureInput::from_selected_task(
            &selected_original_failure(),
        )
        .unwrap(),
    )
}

#[test]
fn a_failed_end_receipt_remains_supervision_health_after_the_handoff() {
    let mut f = stream_at_end_slot();
    let enqueue = f.end_slot_ready();
    f.hand_off_end(enqueue);
    let error = delivery_failure();
    f.result(
        enqueue,
        ActionResult::Consumer(ConsumerFact::Failed(error.clone())),
    );
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
    assert_eq!(f.core.facts().supervision_failure(), Some(&error));
    assert!(f.effects.iter().any(|e| matches!(
        &e.body,
        LogicalEffectBody::SupervisionFailed(original) if original == &error
    )));
    assert!(!f.core.facts().protocol_join_ready());
}

#[test]
fn an_end_refused_before_the_handoff_fails_the_query() {
    let mut f = stream_at_end_slot();
    let enqueue = f.end_slot_ready();
    let error = delivery_failure();
    f.ack(
        enqueue,
        ActionResult::Consumer(ConsumerFact::Failed(error.clone())),
    );
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(&error));
    assert!(f.core.facts().supervision_failure().is_none());
}

#[test]
fn original_schema_failure_rejects_pending_visibility() {
    use novarocks_coordination_types::{ExecutionFailureInput, QueryExecutionError};
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    f.finished_root();
    f.relay(RelayRequest::OpenDelivery {
        root: root(1),
        carrier: carrier(false),
    });
    let schema = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
        )
    });
    let request = f.relay(RelayRequest::RequestVisibility);
    let input = ExecutionFailureInput::from_selected_task(&selected_original_failure()).unwrap();
    let error = QueryExecutionError::from_execution(input.clone());
    f.ack(
        schema.action,
        ActionResult::Consumer(ConsumerFact::Failed(error.clone())),
    );
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(
        f.core.facts().failure().unwrap().execution_failure(),
        Some(&input)
    );
    assert!(!f.core.facts().output_visible());
    assert!(f.effects.iter().any(|e| matches!(
        &e.body,
        LogicalEffectBody::Relay(RelayEffect::Reply {
            token,
            response: RelayResponse::Rejected(original),
            ..
        }) if *token == request && original == &error
    )));
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Failed(novarocks_coordination_types::ExecutionFailure::from_input(
            input,
        )),
    ));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
            | LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
}

#[test]
fn coalesced_root_versions_may_skip_live_states_but_old_observations_do_not_regress() {
    use novarocks_coordination_types::{AttemptRootFailure, AttemptRootProjection};
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    let running = |version| {
        TaskStatus::try_new(
            root(1),
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Running,
            None,
            TaskOutputFacts::new(false),
        )
        .unwrap()
    };
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        AttemptRootProjection {
            status: running(3),
            failure: AttemptRootFailure::None,
        },
    )));
    f.finished_root();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        AttemptRootProjection {
            status: running(4),
            failure: AttemptRootFailure::None,
        },
    )));
    let accepted = f.core.facts().attempt().root_projection.unwrap();
    assert_eq!(
        accepted.status.version(),
        TaskStatusVersion::new(6).unwrap()
    );
    assert_eq!(accepted.status.state(), TaskState::Finished);
    assert_eq!(f.core.facts().conclusion(), None);
    f.open(false);
    f.relay(RelayRequest::EndConsumed {
        root: root(1),
        end: end(0, 0),
        accepted_packets: 0,
        delivered_through: None,
    });
    f.seal();
    let enqueue = f.end_slot_ready();
    f.hand_off_end(enqueue);
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
}

#[test]
fn final_ack_frontier_mismatches_fail_before_end_position_or_visibility() {
    use novarocks_coordination_types::ExecutionFailureSite;
    use novarocks_execution_types::failure::{FailureClass, FailureReason, domain};
    for (packets, accepted_packets, delivered_through) in
        [(1, 0, None), (1, 1, None), (2, 2, Some(0)), (2, 1, Some(0))]
    {
        let mut f = Fixture::new(LogicalOutputMode::ResultStream);
        f.begin();
        f.finished_root();
        f.open(false);
        f.relay(RelayRequest::EndConsumed {
            root: root(1),
            end: end(packets, 8),
            accepted_packets,
            delivered_through,
        });
        assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
        let input = f
            .core
            .facts()
            .failure()
            .unwrap()
            .execution_failure()
            .unwrap();
        assert_eq!(input.fact().class(), FailureClass::Invariant);
        assert_eq!(
            input.fact().reason(),
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(99).unwrap())
        );
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        assert!(!f.core.facts().output_visible());
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Consumer(
                ConsumerEffect::ReserveEndSlot { .. } | ConsumerEffect::EnqueueEnd { .. }
            )
        )));
    }
}

fn original_backend_run_panic() -> FailureReport {
    FailureReport {
        error: novarocks_logical_execution::failure::query_failure(
            novarocks_coordination_types::QueryFailureReason::BackendFuturePanicked,
            "original backend run poll panic",
        ),
        original_attempt_failure: None,
    }
}

#[test]
fn committed_success_before_end_reply_survives_residual_backend_run_failure() {
    let mut f = stream_at_end_slot();
    let enqueue = f.end_slot_ready();
    f.hand_off_end(enqueue);
    let failure = original_backend_run_panic();
    let run = f.run.take().unwrap();
    f.result(
        run,
        ActionResult::Backend(BackendFact::RunFailed {
            activation: activation(1),
            failure: failure.clone(),
        }),
    );
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
    let attempt = f.core.facts().attempt();
    assert_eq!(attempt.backend_run_failure, Some(&failure));
    assert!(attempt.accepted_failure.is_none());
    // The original End result has not been consumed, and no actual Backend
    // action-exit fact was supplied. Neither can reauthor the accepted result.
    assert!(!f.core.facts().protocol_join_ready());
    f.result(enqueue, ActionResult::Consumer(ConsumerFact::EndSettled));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
}

#[test]
fn a_relay_failure_after_the_promised_success_still_closes_the_nodes() {
    let mut f = stream_at_end_slot();
    let relay = f.take(|b| matches!(b, LogicalEffectBody::Relay(RelayEffect::Start { .. })));
    let enqueue = f.end_slot_ready();
    f.hand_off_end(enqueue);
    assert!(!f.began_closing(), "the reader has not reached End yet");
    f.ack(
        relay.action,
        ActionResult::Relay(RelayFact::Failed {
            activation: activation(1),
            all_deliveries_settled: true,
            failure: FailureReport {
                error: delivery_failure(),
                original_attempt_failure: None,
            },
        }),
    );
    assert!(f.began_closing());
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
}

#[test]
fn backend_run_failure_before_success_seal_prevents_end_authorization() {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    f.finished_root();
    f.open(false);
    f.relay(RelayRequest::EndConsumed {
        root: root(1),
        end: end(0, 0),
        accepted_packets: 0,
        delivered_through: None,
    });
    let seal = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::AttemptPort(p)
                if matches!(p.body, LogicalToAttemptBody::SealRequest)
        )
    });
    let LogicalEffectBody::AttemptPort(seal) = seal.body else {
        unreachable!()
    };
    let LogicalToAttemptBody::SealRequest = seal.body else {
        unreachable!()
    };
    assert_eq!(f.core.facts().conclusion(), None);
    let failure = original_backend_run_panic();
    let run = f.run.take().unwrap();
    f.result(
        run,
        ActionResult::Backend(BackendFact::RunFailed {
            activation: activation(1),
            failure: failure.clone(),
        }),
    );
    f.port(AttemptToLogicalBody::SealResult { result: Ok(()) });
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(&failure.error));
    assert_eq!(f.core.facts().attempt().backend_run_failure, Some(&failure));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(
            ConsumerEffect::ReserveEndSlot { .. } | ConsumerEffect::EnqueueEnd { .. }
        )
    )));
}
