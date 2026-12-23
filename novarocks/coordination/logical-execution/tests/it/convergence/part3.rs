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

use crate::authorization::part3_support::*;
use crate::support::*;
use novarocks_coordination_types::logical_port::{AbortIssueSettlement, WorkerClosure};
use novarocks_execution_types::{AbortNodeExecution, OperationKind, OperationOutcome};
use novarocks_logical_execution::facts::{
    AbortNodeExecutionIssueState, CleanupPath, NodeExecutionClosureState,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

fn aborts(f: &mut Fixture) -> Vec<(AttemptActionId, AbortNodeExecution)> {
    let mut result = Vec::new();
    while let Some(index)=f.effects.iter().position(|e|matches!(&e.body,LogicalEffectBody::AttemptPort(m)if matches!(m.body,LogicalToAttemptBody::Abort{..}))) {
        let effect=f.effects.remove(index);let LogicalEffectBody::AttemptPort(message)=effect.body else{unreachable!()};
        assert_eq!(message.activation,activation(1));
        let LogicalToAttemptBody::Abort{action,request}=message.body else{unreachable!()};result.push((action,request));
    }
    result
}
fn abort_result(
    f: &mut Fixture,
    action: AttemptActionId,
    request: AbortNodeExecution,
    settlement: AbortIssueSettlement,
) {
    f.port(AttemptToLogicalBody::AbortSettlement {
        abort_action: action,
        node_execution: request.node_execution(),
        operation_id: request.envelope().operation_id(),
        settlement,
    });
}
fn contacted_two() -> (Fixture, Vec<novarocks_execution_types::NodeExecutionRef>) {
    let (mut f, participants) = with_roster(2);
    for (i, p) in participants.iter().copied().enumerate() {
        header(
            &mut f,
            p,
            i as u64 + 1,
            novarocks_coordination_types::AttemptIssueSettlement::TransportOwned,
        );
    }
    (f, participants)
}

#[test]
fn g9b3_1076_terminal_cleanup_keeps_abort_issuance_and_exact_bounded_replay() {
    let (mut f, participants) = contacted_two();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Cancelled)
    );
    let original = aborts(&mut f);
    assert_eq!(original.len(), participants.len());
    let mut expected_ids = OperationIds::new(IdSeed::new(7, 100));
    let expected = [expected_ids.issue(), expected_ids.issue()];
    let mut by_node_execution = BTreeMap::new();
    for (action, request) in original {
        assert_eq!(request.envelope().kind(), OperationKind::AbortNodeExecution);
        assert!(expected.contains(&request.envelope().operation_id()));
        assert!(
            by_node_execution
                .insert(request.node_execution(), (action, request))
                .is_none()
        );
        abort_result(
            &mut f,
            action,
            request,
            AbortIssueSettlement::TransportUnknown,
        );
    }
    assert_eq!(by_node_execution.len(), 2);
    f.now = MonotonicInstant::from_origin(Duration::from_millis(20));
    let (action, request) = *by_node_execution.values().next().unwrap();
    abort_result(
        &mut f,
        action,
        request,
        AbortIssueSettlement::TransportUnknown,
    );
    assert!(aborts(&mut f).is_empty());
    f.now = MonotonicInstant::from_origin(Duration::from_millis(49));
    f.send(LogicalInput::Timer);
    assert!(aborts(&mut f).is_empty());
    f.now = MonotonicInstant::from_origin(Duration::from_millis(50));
    f.send(LogicalInput::Timer);
    let replay = aborts(&mut f);
    assert_eq!(replay.len(), 2);
    for (action, request) in replay {
        let (old, original) = by_node_execution[&request.node_execution()];
        assert_ne!(action, old);
        assert_eq!(
            request.envelope().operation_id(),
            original.envelope().operation_id()
        );
        assert_eq!(request.cause(), original.cause());
        assert_eq!(
            request.envelope().max_wait().get(),
            Duration::from_millis(50)
        );
    }
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(
            BackendEffect::ActivateAttempt { .. } | BackendEffect::RunAttempt { .. }
        ) | LogicalEffectBody::Relay(RelayEffect::Start { .. })
    )));
    no_finish(&f);
}

#[test]
fn g9b3_1089_bad_abort_settlement_does_not_hide_independent_later_node_execution() {
    let (mut f, _) = contacted_two();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    let held = aborts(&mut f);
    assert_eq!(held.len(), 2);
    let (first, request) = held[0];
    f.port(AttemptToLogicalBody::AbortSettlement {
        abort_action: first,
        node_execution: request.node_execution(),
        operation_id: operation(999),
        settlement: AbortIssueSettlement::FailedClosed,
    });
    assert_eq!(
        f.core
            .facts()
            .node_execution(activation(1), request.node_execution())
            .unwrap()
            .abort_issue_state,
        Some(AbortNodeExecutionIssueState::AwaitingSettlement)
    );
    let (second, request2) = held[1];
    abort_result(
        &mut f,
        second,
        request2,
        AbortIssueSettlement::Worker {
            outcome: OperationOutcome::Accepted,
            closure: WorkerClosure::TerminalRetained(Some(
                novarocks_execution_types::AbortCause::QueryFailed,
            )),
        },
    );
    assert_eq!(
        f.core
            .facts()
            .node_execution(activation(1), request2.node_execution())
            .unwrap()
            .abort_issue_state,
        Some(AbortNodeExecutionIssueState::WorkerSettled)
    );
    abort_result(
        &mut f,
        first,
        request,
        AbortIssueSettlement::Worker {
            outcome: OperationOutcome::Accepted,
            closure: WorkerClosure::Aborting(novarocks_execution_types::AbortCause::QueryFailed),
        },
    );
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Cancelled)
    );
    assert!(f.core.facts().supervision_failure().is_none());
    assert!(f.core.facts().attempt().all_node_executions_closed);
    let rows =
        held.iter()
            .map(|(_, request)| {
                (request.node_execution(),
        novarocks_coordination_types::AttemptNodeExecutionConvergence::ClosureAcknowledged)
            })
            .collect();
    f.port(AttemptToLogicalBody::ConvergenceProgress {
        local_exited: false,
        lifecycle_runtime_filters: None,
        closure: Some(AttemptConvergenceClosure::Evidence(rows).into()),
    });
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
    )));
}

#[test]
fn g9b3_1071_unissued_nonempty_roster_never_fabricates_original_local_exit() {
    let participants = roster(3);
    let mut initial = start(LogicalOutputMode::CompletionOnly);
    initial.first_attempt.node_executions = participants.clone().into_boxed_slice();
    let mut f = Fixture::with_start(initial);
    // Hold the original activation result across cancellation.
    f.send(LogicalInput::Started);
    let register = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
        )
    });
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    f.ack(
        register.action,
        ActionResult::Governance(GovernanceFact::ObligationRegistered {
            activation: activation(1),
        }),
    );
    assert!(!f.core.facts().attempt().activated);
    assert!(f.core.facts().attempt().all_node_executions_closed);
    for p in participants {
        assert_eq!(
            f.core
                .facts()
                .node_execution(activation(1), p)
                .unwrap()
                .closure,
            NodeExecutionClosureState::NoRemoteResponsibility
        );
    }
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
    )));
    assert!(aborts(&mut f).is_empty());
    // Cancellation did not recall the already issued activation. Only its
    // original refusal can establish that the dormant owner still applies.
    no_finish(&f);
    let activate = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
        )
    });
    f.ack(
        activate.action,
        ActionResult::Backend(BackendFact::Failed {
            execution: activation(1).execution(),
            failure: FailureReport {
                error: novarocks_logical_execution::failure::query_failure(
                    novarocks_coordination_types::QueryFailureReason::PreparationProtocol,
                    "activation refused after cancellation",
                ),
                original_attempt_failure: None,
            },
        }),
    );
    let resolve = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
        )
    });
    f.ack(
        resolve.action,
        ActionResult::Governance(GovernanceFact::ObligationResolved {
            activation: activation(1),
        }),
    );
    let resources = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
        )
    });
    assert!(!f.core.facts().attempt().cleanup_complete);
    f.result(
        resources.action,
        ActionResult::Backend(BackendFact::DormantConverged {
            execution: activation(1).execution(),
        }),
    );
    assert!(!f.core.facts().attempt().cleanup_complete);
    assert!(!f.core.facts().protocol_join_ready());
    f.exit(resources.action);
    assert!(f.core.facts().attempt().cleanup_complete);
}

#[test]
fn unknown_remote_tracking_selects_abandon_and_never_fabricates_local_exit_in_either_action_order()
{
    for exit_first in [false, true] {
        let (mut f, participants) = contacted_two();
        f.send(LogicalInput::Cancelled(
            novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
        ));
        for (action, request) in aborts(&mut f) {
            if request.node_execution() != participants[0] {
                continue;
            }
            abort_result(
                &mut f,
                action,
                request,
                AbortIssueSettlement::Worker {
                    outcome: OperationOutcome::Accepted,
                    closure: WorkerClosure::TerminalRetained(Some(
                        novarocks_execution_types::AbortCause::QueryFailed,
                    )),
                },
            );
        }
        no_finish(&f);
        f.now = MonotonicInstant::from_origin(Duration::from_millis(100));
        f.send(LogicalInput::Timer);
        assert!(f.core.facts().attempt().cleanup_path.is_none());
        f.port(AttemptToLogicalBody::ConvergenceProgress{
           local_exited:false,lifecycle_runtime_filters:None,
           closure:Some(Arc::new(AttemptConvergenceClosure::RemoteTrackingEnded{
             exact_node_executions:participants.clone().into(),
             resolved:BTreeMap::from([(participants[0],novarocks_coordination_types::AttemptNodeExecutionConvergence::ClosureAcknowledged)])
           }))
        });
        let attempt = f.core.facts().attempt();
        assert!(attempt.remote_tracking_ended);
        assert!(!attempt.all_node_executions_closed);
        assert!(!attempt.cleanup_complete);
        assert_eq!(
            attempt.cleanup_path,
            Some(CleanupPath::EndTrackingThenAbandon)
        );
        let ending = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { .. })
            )
        });
        if exit_first {
            f.exit(ending.action);
        }
        f.result(
            ending.action,
            ActionResult::Governance(GovernanceFact::RemoteTrackingEnded {
                activation: activation(1),
            }),
        );
        if !exit_first {
            assert!(!f.effects.iter().any(|e| matches!(
                e.body,
                LogicalEffectBody::Backend(BackendEffect::AbandonResources { .. })
            )));
            f.exit(ending.action);
        }
        let resources = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Backend(BackendEffect::AbandonResources { .. })
            )
        });
        // Positive evidence arriving later refines the physical fact, but it
        // cannot replay or rewrite the already selected original cleanup path.
        use novarocks_coordination_types::AttemptNodeExecutionConvergence as C;
        f.port(AttemptToLogicalBody::ConvergenceProgress {
            local_exited: false,
            lifecycle_runtime_filters: None,
            closure: Some(
                AttemptConvergenceClosure::Evidence(vec![
                    (participants[0], C::ClosureAcknowledged),
                    (participants[1], C::WorkerProcessReplaced),
                ])
                .into(),
            ),
        });
        assert!(f.core.facts().attempt().all_node_executions_closed);
        assert_eq!(
            f.core.facts().attempt().cleanup_path,
            Some(CleanupPath::EndTrackingThenAbandon)
        );
        if exit_first {
            f.exit(resources.action);
        }
        f.result(
            resources.action,
            ActionResult::Backend(BackendFact::Applied),
        );
        f.port(AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: None,
            lifecycle_runtime_filters: None,
        });
        if !exit_first {
            assert!(!f.core.facts().attempt().cleanup_complete);
            f.exit(resources.action);
        }
        assert!(f.core.facts().attempt().cleanup_complete);
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
                | LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
        )));
        assert!(
            !f.core.facts().protocol_join_ready(),
            "the original backend run action is still held"
        );
        ack_housekeeping(&mut f);
    }
}

#[test]
fn original_activation_is_checked_before_unknown_closure_members_without_mutation() {
    let (mut f, participants) = contacted_two();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    let original = f
        .core
        .facts()
        .node_execution(activation(1), participants[0])
        .unwrap();
    let unknown = roster(3)[2];
    let wrong_actor = AttemptActivationIdentity::from_parts(
        999,
        activation(1).execution(),
        activation(1).generation(),
    );
    struct Sink(Vec<LogicalEffect>);
    impl EffectSink for Sink {
        fn emit(&mut self, effect: LogicalEffect) {
            self.0.push(effect);
        }
    }
    for (activation, expected) in [
        (
            wrong_actor,
            novarocks_logical_execution::CoreFault::ForeignActivation,
        ),
        (
            AttemptActivationIdentity::from_parts(
                activation(1).actor().get(),
                novarocks_execution_types::QueryExecutionId::new(
                    novarocks_execution_types::QueryId::new(900, 901),
                    novarocks_execution_types::AttemptId::new(1).unwrap(),
                )
                .unwrap(),
                activation(1).generation(),
            ),
            novarocks_logical_execution::CoreFault::ForeignExecution,
        ),
    ] {
        let mut sink = Sink(Vec::new());
        assert_eq!(
            f.core.handle(
                f.now,
                LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                    activation,
                    body: AttemptToLogicalBody::ConvergenceProgress {
                        local_exited: false,
                        lifecycle_runtime_filters: None,
                        closure: Some(AttemptConvergenceClosure::Evidence(vec![(unknown, novarocks_coordination_types::AttemptNodeExecutionConvergence::WorkerProcessReplaced)]).into()),
                    },
                })),
                &mut sink
            ),
            Err(expected)
        );
        assert!(sink.0.is_empty());
        assert_eq!(
            f.core
                .facts()
                .node_execution(crate::support::activation(1), participants[0]),
            Some(original)
        );
    }
}

#[test]
fn nonempty_convergence_closure_rejects_missing_duplicate_and_foreign_members() {
    use novarocks_coordination_types::AttemptNodeExecutionConvergence as C;
    let participants = roster(2);
    let foreign = roster(3)[2];
    for members in [
        vec![],
        vec![participants[0]],
        vec![participants[0], participants[0]],
        vec![participants[0], foreign],
    ] {
        let (mut f, _) = with_roster(2);
        f.send(LogicalInput::Cancelled(
            novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
        ));
        let rows = members
            .into_iter()
            .map(|p| (p, C::NeverEstablished))
            .collect();
        struct Sink;
        impl EffectSink for Sink {
            fn emit(&mut self, _: LogicalEffect) {}
        }
        let mut result = f.core.handle(
            f.now,
            LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: activation(1),
                body: AttemptToLogicalBody::ConvergenceProgress {
                    local_exited: false,
                    closure: Some(Arc::new(AttemptConvergenceClosure::Evidence(rows))),
                    lifecycle_runtime_filters: None,
                },
            })),
            &mut Sink,
        );
        for _ in 0..16 {
            if result.is_err() {
                break;
            }
            result = f.core.handle(f.now, LogicalInput::Timer, &mut Sink);
        }
        assert_eq!(
            result,
            Err(novarocks_logical_execution::CoreFault::UnexpectedInput)
        );
        assert!(!f.core.facts().attempt().cleanup_complete);
        assert!(!f.core.facts().protocol_join_ready());
    }
}

#[test]
fn coordinator_drain_stop_carries_the_same_core_authored_typed_cancellation() {
    use novarocks_logical_execution::cancel::{LogicalCancellationReason, cancellation_decision};
    let (mut f, _) = with_roster(1);
    let expected =
        cancellation_decision(LogicalCancellationReason::CoordinatorDrainDeadlineExceeded);
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::CoordinatorDrainDeadlineExceeded,
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(&expected.failure));
    {
        let stops: Vec<_> = f
            .effects
            .iter()
            .filter_map(|effect| match &effect.body {
                LogicalEffectBody::AttemptPort(message) => match &message.body {
                    LogicalToAttemptBody::Stop { reason, failure } => {
                        Some((message.activation, *reason, failure))
                    }
                    _ => None,
                },
                _ => None,
            })
            .collect();
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].0, activation(1));
        assert_eq!(
            stops[0].1,
            novarocks_coordination_types::AttemptStopReason::DrainDeadline
        );
        assert_eq!(
            stops[0].2.input(),
            expected.failure.execution_failure().unwrap()
        );
    }
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    assert_eq!(f.core.facts().failure(), Some(&expected.failure));
    assert_eq!(f.effects.iter().filter(|effect|matches!(&effect.body,LogicalEffectBody::AttemptPort(message)if matches!(message.body,LogicalToAttemptBody::Stop{..}))).count(),1);
}

#[path = "part3/remaining.rs"]
mod remaining;
