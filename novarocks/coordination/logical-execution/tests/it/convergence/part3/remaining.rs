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

use super::*;
use crate::fixtures::attempt::backend_failure;
use novarocks_coordination_types::{
    AttemptIssueSettlement, ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError,
    QueryFailureReason,
};
use novarocks_execution_types::{ParticipationRef, SafeDetail, failure::FailureProjection};
use novarocks_logical_execution::facts::AttemptFacts;
use std::num::NonZeroU64;
fn attempt(f: &Fixture, activation: AttemptActivationIdentity) -> AttemptFacts<'_> {
    assert_eq!(f.core.facts().attempt().activation, activation);
    f.core.facts().attempt()
}
fn port(f: &mut Fixture, activation: AttemptActivationIdentity, body: AttemptToLogicalBody) {
    f.send(LogicalInput::AttemptPort(Box::new(AttemptToLogical {
        activation,
        action: AttemptActionId::new(NonZeroU64::new(80_000 + f.steps as u64).unwrap()),
        body,
    })));
}
fn no_stop_or_abort(f: &Fixture, activation: AttemptActivationIdentity) {
    assert!(!f.effects.iter().any(|e| matches!(&e.body, LogicalEffectBody::AttemptPort(p) if p.activation == activation && matches!(p.body, LogicalToAttemptBody::Stop { .. } | LogicalToAttemptBody::Abort { .. }))));
}
fn no_resolve_or_finish(f: &Fixture, activation: AttemptActivationIdentity) {
    assert!(!f.effects.iter().any(|e| matches!(e.body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { activation: a, .. })
        | LogicalEffectBody::Backend(BackendEffect::FinishResources { activation: a }) if a == activation)));
}
fn take_aborts(
    f: &mut Fixture,
    activation: AttemptActivationIdentity,
) -> Vec<(AttemptActionId, AbortParticipation)> {
    let mut held = Vec::new();
    while let Some(index) = f.effects.iter().position(|e| matches!(&e.body, LogicalEffectBody::AttemptPort(p) if p.activation == activation && matches!(p.body, LogicalToAttemptBody::Abort { .. }))) {
        let LogicalEffectBody::AttemptPort(p) = f.effects.remove(index).body else { unreachable!() };
        let LogicalToAttemptBody::Abort { action, request } = p.body else { unreachable!() };
        held.push((action, request));
    }
    held
}
fn worker_ack(
    f: &mut Fixture,
    activation: AttemptActivationIdentity,
    held: &[(AttemptActionId, AbortParticipation)],
    closure: AbortWorkerClosure,
) {
    for &(action, request) in held {
        port(
            f,
            activation,
            AttemptToLogicalBody::AbortSettlement {
                abort_action: action,
                participation: request.participation(),
                operation_id: request.envelope().operation_id(),
                settlement: AbortIssueSettlement::Worker {
                    outcome: if closure == AbortWorkerClosure::Gone {
                        OperationOutcome::Gone
                    } else {
                        OperationOutcome::Accepted
                    },
                    closure,
                },
            },
        );
        assert_eq!(
            f.core
                .facts()
                .participation(activation, request.participation())
                .unwrap()
                .abort_issue_state,
            Some(AbortParticipationIssueState::WorkerSettled)
        );
    }
}
fn positive(
    f: &mut Fixture,
    activation: AttemptActivationIdentity,
    participants: &[ParticipationRef],
) {
    for (i, &participation) in participants.iter().enumerate() {
        f.send(LogicalInput::RegistryParticipation {
            activation,
            participation,
            convergence: if i == 0 {
                RegistryParticipationConvergence::WorkerStoppedAndParticipationFenced
            } else {
                RegistryParticipationConvergence::WorkerProcessReplaced
            },
        });
    }
    assert!(attempt(f, activation).all_participations_closed);
    // This inherited name means tracking is complete: either positive proof
    // for every member or finite observation ended with Unknown responsibility.
    assert!(attempt(f, activation).remote_tracking_ended);
    for (i, &participation) in participants.iter().enumerate() {
        assert_eq!(
            f.core
                .facts()
                .participation(activation, participation)
                .unwrap()
                .closure,
            if i == 0 {
                ParticipationClosureState::WorkerStoppedAndParticipationFenced
            } else {
                ParticipationClosureState::WorkerProcessReplaced
            }
        );
    }
    assert!(!attempt(f, activation).cleanup_complete);
    assert!(!f.effects.iter().any(|effect| matches!(effect.body,
        LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking { activation: a, .. })
        | LogicalEffectBody::Backend(BackendEffect::AbandonResources { activation: a }) if a == activation)));
    if f.core.facts().supervision_failure().is_none() {
        assert_eq!(
            attempt(f, activation).cleanup_path,
            Some(CleanupPath::ResolveThenFinish)
        );
    }
}
fn local_exit(f: &mut Fixture, activation: AttemptActivationIdentity) {
    port(
        f,
        activation,
        AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: None,
            lifecycle_runtime_filters: None,
        },
    );
}
fn finish_positive(
    f: &mut Fixture,
    activation: AttemptActivationIdentity,
    local_already_exited: bool,
) {
    assert_eq!(
        attempt(f, activation).cleanup_path,
        Some(CleanupPath::ResolveThenFinish)
    );
    let resolve = f.take(|b| matches!(b, LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { activation: a,  }) if *a == activation));
    f.result(
        resolve.action,
        ActionResult::Governance(GovernanceFact::ObligationResolved { activation }),
    );
    assert!(!f.effects.iter().any(|e| matches!(e.body, LogicalEffectBody::Backend(BackendEffect::FinishResources { activation: a }) if a == activation)));
    f.exit(resolve.action);
    let resources = f.take(|b| matches!(b, LogicalEffectBody::Backend(BackendEffect::FinishResources { activation: a }) if *a == activation));
    f.result(
        resources.action,
        ActionResult::Backend(BackendFact::Applied),
    );
    assert!(!attempt(f, activation).cleanup_complete);
    f.exit(resources.action);
    if !local_already_exited {
        assert!(
            !attempt(f, activation).cleanup_complete,
            "positive proof and actual resource-action exit cannot forge the original attempt's local exit"
        );
        local_exit(f, activation);
    }
    assert!(attempt(f, activation).cleanup_complete);
    assert!(
        !f.core.facts().protocol_join_ready(),
        "the original backend Run action is still held"
    );
}
fn established_completion() -> (Fixture, Vec<ParticipationRef>) {
    let (mut f, participants) = with_roster(2);
    for (i, p) in participants.iter().copied().enumerate() {
        let ticket = grant(&mut f, p, i as u8 + 1, Duration::from_secs(1));
        let (reference, operation) = issue(&mut f, p, ticket, i as u8 + 1);
        settle(
            &mut f,
            reference,
            p,
            operation,
            AttemptIssueSettlement::TransportOwned,
        )
        .unwrap();
        settle(
            &mut f,
            reference,
            p,
            operation,
            AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
        )
        .unwrap();
    }
    (f, participants)
}
#[test]
fn nonempty_normal_success_never_stops_or_aborts_and_waits_positive_and_original_local_exit() {
    let (mut f, participants) = established_completion();
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
    no_stop_or_abort(&f, activation(1));
    assert!(f.effects.iter().any(|e| matches!(&e.body, LogicalEffectBody::AttemptPort(p) if p.activation == activation(1) && matches!(p.body, LogicalToAttemptBody::BeginConvergence { mode: novarocks_coordination_types::AttemptConvergenceMode::Normal, .. }))));
    assert!(!attempt(&f, activation(1)).all_participations_closed);
    no_resolve_or_finish(&f, activation(1));
    f.send(LogicalInput::RegistryParticipation {
        activation: activation(1),
        participation: participants[0],
        convergence: RegistryParticipationConvergence::WorkerStoppedAndParticipationFenced,
    });
    assert!(!attempt(&f, activation(1)).all_participations_closed);
    no_resolve_or_finish(&f, activation(1));
    f.send(LogicalInput::RegistryParticipation {
        activation: activation(1),
        participation: participants[1],
        convergence: RegistryParticipationConvergence::WorkerProcessReplaced,
    });
    assert!(attempt(&f, activation(1)).all_participations_closed);
    assert!(!attempt(&f, activation(1)).cleanup_complete);
    finish_positive(&mut f, activation(1), false);
    no_stop_or_abort(&f, activation(1));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
    assert!(f.core.facts().supervision_failure().is_none());
}

fn initial_worker_closure_still_requires_residual_proofs(
    closure: AbortWorkerClosure,
    expected: ParticipationClosureState,
) {
    for local_first in [false, true] {
        let (mut f, participants) = established_completion();
        let original = backend_failure(1, "original initial attempt failure");
        f.port(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Failed(original.clone()),
        ));
        let held = take_aborts(&mut f, activation(1));
        assert_eq!(held.len(), participants.len());
        worker_ack(&mut f, activation(1), &held, closure);
        for &p in &participants {
            assert_eq!(
                f.core
                    .facts()
                    .participation(activation(1), p)
                    .unwrap()
                    .closure,
                expected
            );
        }
        assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
        assert_eq!(f.core.facts().failure(), Some(original.error()));
        assert!(!attempt(&f, activation(1)).all_participations_closed);
        assert!(!attempt(&f, activation(1)).cleanup_complete);
        no_resolve_or_finish(&f, activation(1));
        if local_first {
            local_exit(&mut f, activation(1));
            assert!(!attempt(&f, activation(1)).all_participations_closed);
            assert!(!attempt(&f, activation(1)).cleanup_complete);
            no_resolve_or_finish(&f, activation(1));
        }
        positive(&mut f, activation(1), &participants);
        finish_positive(&mut f, activation(1), local_first);
        assert_eq!(
            attempt(&f, activation(1)).accepted_failure,
            Some(original.input())
        );
        assert_eq!(f.core.facts().failure(), Some(original.error()));
    }
}
#[test]
fn initial_terminal_retained_worker_receipt_preserves_residual_until_positive_and_actual_exit() {
    initial_worker_closure_still_requires_residual_proofs(
        AbortWorkerClosure::TerminalRetained,
        ParticipationClosureState::TerminalRetained,
    );
}
#[test]
fn initial_gone_worker_receipt_preserves_residual_until_positive_and_actual_exit() {
    initial_worker_closure_still_requires_residual_proofs(
        AbortWorkerClosure::Gone,
        ParticipationClosureState::Gone,
    );
}

#[test]
fn required_governance_failure_is_scope_fatal_and_cannot_fake_exit() {
    let (mut f, participants) = established_completion();
    let a = activation(1);
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    positive(&mut f, a, &participants);
    let resolve = f.take(|body| matches!(body, LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { activation, .. }) if *activation == a));
    let raw = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::PreparationProtocol.failure_fact(),
        SafeDetail::truncating("original required obligation settlement failed"),
        ExecutionFailureSite::Coordinator,
    ));
    f.result(
        resolve.action,
        ActionResult::Governance(GovernanceFact::Failed(raw.clone())),
    );
    f.exit(resolve.action);
    assert_eq!(f.core.facts().supervision_failure(), Some(&raw));
    assert_eq!(attempt(&f, a).cleanup_failure, Some(&raw));
    assert!(
        f.effects.iter().any(
            |e| matches!(&e.body, LogicalEffectBody::SupervisionFailed(error) if error == &raw)
        )
    );
    local_exit(&mut f, a);
    f.send(LogicalInput::Timer);
    // Inputs may retain positive observations, but the broken obligation does
    // not authorize any new cleanup/retirement or manufacture an action exit.
    assert!(!attempt(&f, a).cleanup_complete);
    no_resolve_or_finish(&f, a);
    assert!(!f.core.facts().protocol_join_ready());
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(f.core.facts().failure().is_none());
    assert_eq!(f.core.facts().supervision_failure(), Some(&raw));
}
