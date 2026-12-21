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
use crate::fixtures::attempt::{AttemptFixture, operation, participant};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination_types::AttemptIssueSettlement as Dispatch;
use novarocks_execution_types::{NodeExecutionRef, OperationOutcome};
use novarocks_logical_execution::{CoreFault, cancel::LogicalCancellationReason};
use std::time::Duration;
fn node_execution(index: u128) -> NodeExecutionRef {
    NodeExecutionRef::new(
        activation(1).execution(),
        CoordinatorProcessId::try_from_bytes(
            OperationIds::new(IdSeed::new(900, 100)).issue().to_bytes(),
        )
        .unwrap(),
        WorkerProcessId::try_from_bytes(
            OperationIds::new(IdSeed::new(1000 + index, 100))
                .issue()
                .to_bytes(),
        )
        .unwrap(),
    )
}
fn aborted(r: &AttemptFixture, p: NodeExecutionRef) -> bool {
    r.f.effects.iter().any(|e| matches!(&e.body,LogicalEffectBody::AttemptPort(m) if matches!(&m.body, LogicalToAttemptBody::Abort{request,..} if request.node_execution()==p)))
}

#[test]
fn abort_targets_possible_effects_even_after_a_definite_refusal_or_revocation() {
    for disposition in [
        Dispatch::DefinitelyUnsent,
        Dispatch::PreWorkerRejected,
        Dispatch::Worker(OperationOutcome::ResourceExhausted),
    ] {
        for prior in [
            None,
            Some(Dispatch::TransportUnknown),
            Some(Dispatch::Worker(OperationOutcome::OwnerFailed)),
        ] {
            let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
            let p = participant(1, 1);
            if let Some(prior) = prior {
                let first = r.issue(activation(1), p, 41);
                r.settle(first, prior).unwrap();
            }
            let replay = r.issue(activation(1), p, 41);
            r.settle(replay, disposition).unwrap();
            r.f.send(LogicalInput::Cancelled(
                LogicalCancellationReason::Requested,
            ));
            assert_eq!(aborted(&r, p), prior.is_some());
            assert!(!aborted(&r, participant(1, 2)));
        }
    }
}

#[test]
fn one_invalid_settlement_cannot_consume_a_pending_header_or_its_sibling() {
    let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
    let pending = r.dispatch_initial(Dispatch::TransportUnknown);
    let mut wrong = pending[0];
    wrong.operation = operation(99);
    let accepted = Dispatch::Worker(OperationOutcome::Accepted);
    assert_eq!(r.settle(wrong, accepted), Err(CoreFault::UnexpectedInput));
    wrong = pending[0];
    wrong.send = pending[1].send;
    assert_eq!(r.settle(wrong, accepted), Err(CoreFault::UnexpectedInput));
    r.settle(pending[1], accepted).unwrap();
    r.settle(pending[0], accepted).unwrap();
    r.f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
}

#[test]
fn unconfirmed_required_header_prevents_completion() {
    for disposition in [
        None,
        Some(Dispatch::PreWorkerRejected),
        Some(Dispatch::TransportUnknown),
    ] {
        let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
        if let Some(fact) = disposition {
            r.dispatch_initial(fact);
        }
        r.f.port(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Completed,
        ));
        assert_eq!(
            r.f.core.facts().conclusion(),
            Some(LogicalConclusion::Failed)
        );
    }
}

#[test]
fn lost_attempt_preserves_unknown_node_executions_and_unsettled_sends() {
    let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
    let first = r.issue(activation(1), participant(1, 1), 41);
    let failure = crate::fixtures::attempt::backend_failure(1, "lost original attempt");
    r.f.port(AttemptToLogicalBody::AttemptLost {
        failure: failure.clone(),
        unknown_node_executions: Box::new([participant(1, 2)]),
        unresolved_actions: Box::new([first.send]),
    });
    // The failure supervisor now owns the only active sequence of sends.
    assert!(!aborted(&r, participant(1, 1)) && !aborted(&r, participant(1, 2)));
    assert!(!r.f.core.facts().attempt().all_node_executions_closed);
    r.settle(first, Dispatch::Worker(OperationOutcome::Accepted))
        .unwrap();
    r.f.now = r.f.core.facts().attempt().remote_deadline.unwrap();
    r.f.send(LogicalInput::Timer);
    assert!(r.f.core.facts().attempt().cleanup_path.is_none());
    r.f.port(AttemptToLogicalBody::SupervisorSettled {
        confirmed: Box::new([(
            participant(1, 1),
            novarocks_coordination_types::logical_port::WorkerClosure::Releasing,
        )]),
    });
    assert!(!r.f.core.facts().attempt().all_node_executions_closed);
    assert!(r.f.core.facts().attempt().remote_tracking_ended);
    assert!(!aborted(&r, participant(1, 1)) && !aborted(&r, participant(1, 2)));
    assert_eq!(r.f.core.facts().failure(), Some(failure.error()));
}
#[test]
fn a_large_uncontacted_roster_closes_and_idle_does_not_self_wake() {
    let mut s = start(LogicalOutputMode::CompletionOnly);
    s.first_attempt.node_executions = (1..=257)
        .map(node_execution)
        .collect::<Vec<_>>()
        .into_boxed_slice();
    let mut f = Fixture::with_start(s);
    f.begin();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Cancelled)
    );
    assert!(f.core.facts().attempt().all_node_executions_closed);
    assert!(!f.effects.iter().any(|e|matches!(&e.body,LogicalEffectBody::AttemptPort(p)if matches!(p.body,LogicalToAttemptBody::Abort{..}))));
    assert_eq!(f.core.next_deadline(), None);
}

fn contacted() -> (Fixture, NodeExecutionRef) {
    let p = node_execution(1);
    let mut s = start(LogicalOutputMode::CompletionOnly);
    s.first_attempt.node_executions = vec![p].into_boxed_slice();
    let mut f = Fixture::with_start(s);
    f.begin();
    part3_support::header(&mut f, p, 1, Dispatch::TransportOwned);
    (f, p)
}
#[test]
fn registry_close_shortens_the_existing_remote_bound_without_claiming_local_exit() {
    let (mut f, p) = contacted();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    let first = f.core.facts().attempt().remote_deadline.unwrap();
    f.now = MonotonicInstant::from_origin(Duration::from_millis(20));
    assert!(f.now < first);
    f.send(LogicalInput::RegistryClose(RegistryClose::Shutdown));
    assert!(!f.core.facts().attempt().remote_tracking_ended);
    f.port(AttemptToLogicalBody::ConvergenceProgress {
        local_exited: false,
        lifecycle_runtime_filters: None,
        closure: Some(std::sync::Arc::new(
            AttemptConvergenceClosure::RemoteTrackingEnded {
                exact_node_executions: vec![p].into(),
                resolved: Default::default(),
            },
        )),
    });
    let attempt = f.core.facts().attempt();
    assert_eq!(attempt.remote_deadline, Some(f.now));
    assert!(attempt.remote_tracking_ended);
    assert!(!attempt.all_node_executions_closed);
    assert!(!attempt.cleanup_complete);
    assert!(
        f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { .. })
        )),
        "effects: {:#?}; next: {:?}",
        f.effects,
        f.core.next_deadline()
    );
}
#[test]
fn registry_close_before_the_first_cut_does_not_open_a_new_cleanup_window() {
    let (mut f, _) = contacted();
    f.send(LogicalInput::RegistryClose(RegistryClose::Shutdown));
    f.now = MonotonicInstant::from_origin(Duration::from_millis(20));
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::ServerShutdown,
    ));
    assert_eq!(
        f.core.facts().attempt().remote_deadline,
        Some(MonotonicInstant::ORIGIN)
    );
}
#[test]
fn buffered_positive_closure_is_not_overwritten_by_end_of_tracking() {
    let (mut f, p) = contacted();
    f.send(LogicalInput::Cancelled(
        novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
    ));
    f.send(LogicalInput::RegistryNodeExecution {
        activation: activation(1),
        node_execution: p,
        convergence: RegistryNodeExecutionConvergence::ClosureAcknowledged,
    });
    f.now = MonotonicInstant::from_origin(Duration::from_millis(100));
    f.send(LogicalInput::RegistryNodeExecution {
        activation: activation(1),
        node_execution: p,
        convergence: RegistryNodeExecutionConvergence::RemoteTrackingEnded,
    });
    f.send(LogicalInput::Timer);
    assert!(f.core.facts().attempt().all_node_executions_closed);
    assert_eq!(
        f.core
            .facts()
            .node_execution(activation(1), p)
            .unwrap()
            .closure,
        novarocks_logical_execution::facts::NodeExecutionClosureState::ClosureAcknowledged
    );
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
    )));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { .. })
    )));
}

#[path = "authorization/part3_support.rs"]
pub(crate) mod part3_support;

#[test]
fn late_header_acknowledgement_survives_unsent_replay_and_duplicates() {
    let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
    let first = r.issue(activation(1), participant(1, 1), 1);
    r.settle(first, Dispatch::TransportUnknown).unwrap();
    let replay = r.issue(activation(1), first.node_execution, 1);
    r.settle(first, Dispatch::Worker(OperationOutcome::Accepted))
        .unwrap();
    r.settle(replay, Dispatch::DefinitelyUnsent).unwrap();
    r.settle(first, Dispatch::Worker(OperationOutcome::Idempotent))
        .unwrap();
    let sibling = r.issue(activation(1), participant(1, 2), 2);
    r.settle(sibling, Dispatch::Worker(OperationOutcome::Accepted))
        .unwrap();
    r.f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(!r.f.core.facts().attempt().all_node_executions_closed);
}

#[test]
fn a_false_never_established_row_cannot_partially_close_a_live_roster() {
    use novarocks_coordination_types::AttemptNodeExecutionConvergence as C;
    let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
    r.dispatch_initial(Dispatch::TransportUnknown);
    r.f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    let first = participant(1, 1);
    let before = r.f.core.facts().node_execution(activation(1), first);
    let rows = vec![
        (first, C::ClosureAcknowledged),
        (participant(1, 2), C::NeverEstablished),
    ];
    let message = AttemptToLogical {
        activation: activation(1),
        action: AttemptActionId::new(9000.try_into().unwrap()),
        body: AttemptToLogicalBody::ConvergenceProgress {
            local_exited: false,
            closure: Some(AttemptConvergenceClosure::Evidence(rows).into()),
            lifecycle_runtime_filters: None,
        },
    };
    struct NoEffects;
    impl EffectSink for NoEffects {
        fn emit(&mut self, _: LogicalEffect) {
            panic!("invalid closure must not start cleanup");
        }
    }
    assert_eq!(
        r.f.core.handle(
            r.f.now,
            LogicalInput::AttemptPort(Box::new(message)),
            &mut NoEffects
        ),
        Err(CoreFault::UnexpectedInput)
    );
    assert_eq!(
        r.f.core.facts().node_execution(activation(1), first),
        before
    );
}

#[test]
fn original_worker_failures_never_authorize_success_or_erase_prior_unknown() {
    for outcome in [
        OperationOutcome::OwnerFailed,
        OperationOutcome::OperationTimedOut,
        OperationOutcome::IdentityMismatch,
        OperationOutcome::NodeExecutionNotEstablished,
        OperationOutcome::NodeExecutionConflict,
        OperationOutcome::DomainConflict,
        OperationOutcome::NodeExecutionTerminalReceipt,
        OperationOutcome::InvalidStateOrRequest,
        OperationOutcome::TerminalRejected,
        OperationOutcome::Gone,
        OperationOutcome::ResourceExhausted,
        OperationOutcome::NotReady,
        OperationOutcome::ReplyCapacityExceeded,
    ] {
        let mut r = AttemptFixture::new(LogicalOutputMode::CompletionOnly);
        let p = participant(1, 1);
        let first = r.issue(activation(1), p, 1);
        r.settle(first, Dispatch::TransportUnknown).unwrap();
        let replay = r.issue(activation(1), p, 1);
        r.settle(replay, Dispatch::Worker(outcome)).unwrap();
        let sibling = r.issue(activation(1), participant(1, 2), 2);
        r.settle(sibling, Dispatch::Worker(OperationOutcome::Accepted))
            .unwrap();
        r.f.port(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Completed,
        ));
        assert_eq!(
            r.f.core.facts().conclusion(),
            Some(LogicalConclusion::Failed)
        );
        assert!(aborted(&r, p));
    }
}

#[test]
fn logical_deadline_waits_for_the_original_backend_cut_before_choosing_governance() {
    let (mut f, p) = contacted();
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    f.now = f.core.facts().attempt().remote_deadline.unwrap();
    f.send(LogicalInput::Timer);
    assert!(f.core.facts().attempt().cleanup_path.is_none());
    f.port(AttemptToLogicalBody::ConvergenceProgress {
        local_exited: false,
        lifecycle_runtime_filters: None,
        closure: Some(std::sync::Arc::new(AttemptConvergenceClosure::Evidence(
            vec![(
                p,
                novarocks_coordination_types::AttemptNodeExecutionConvergence::ClosureAcknowledged,
            )],
        ))),
    });
    assert!(f.core.facts().attempt().all_node_executions_closed);
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
    )));
}

#[test]
fn original_supervisor_can_resolve_an_attempt_even_if_logical_polling_runs_after_the_cut() {
    let (mut f, p) = contacted();
    let failure = crate::fixtures::attempt::backend_failure(1, "attempt lost after header");
    f.port(AttemptToLogicalBody::AttemptLost {
        failure: failure.clone(),
        unknown_node_executions: Box::new([p]),
        unresolved_actions: Box::new([]),
    });
    f.now = f.core.facts().attempt().remote_deadline.unwrap();
    f.send(LogicalInput::Timer);
    assert!(f.core.facts().attempt().cleanup_path.is_none());
    f.port(AttemptToLogicalBody::SupervisorSettled {
        confirmed: Box::new([(
            p,
            novarocks_coordination_types::logical_port::WorkerClosure::Releasing,
        )]),
    });
    assert!(f.core.facts().attempt().all_node_executions_closed);
    assert!(f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { .. })
    )));
    assert_eq!(f.core.facts().failure(), Some(failure.error()));
}
