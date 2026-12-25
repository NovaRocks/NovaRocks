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
mod terminal;
use novarocks_coordination_types::{
    ExecutionFailure, ExecutionFailureInput, QueryExecutionError, QueryFailureReason,
    SelectedTaskTermination,
};
use novarocks_execution_types::{
    SafeDetail, TaskFailure, TerminationDetail, failure::FailureProjection,
};
use novarocks_logical_execution::{
    CoreFault, cancel::LogicalCancellationReason, facts::LogicalPhase,
};

fn original_failure(detail: &str) -> ExecutionFailure {
    let selected = SelectedTaskTermination::new(
        root(1),
        TerminationDetail::Failed(TaskFailure::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating(detail),
        )),
    );
    ExecutionFailure::from_input(ExecutionFailureInput::from_selected_task(&selected).unwrap())
}

fn published_failures(f: &Fixture) -> Vec<&QueryExecutionError> {
    f.effects
        .iter()
        .filter_map(|e| match &e.body {
            LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error)) => Some(error),
            _ => None,
        })
        .collect()
}

#[test]
fn exact_initial_activation_enters_running_once_and_completion_has_one_publication() {
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    assert_eq!(
        f.core.facts().phase(),
        LogicalPhase::Instantiating(activation(1))
    );
    f.begin();
    assert_eq!(f.core.facts().phase(), LogicalPhase::Running(activation(1)));
    assert_eq!(f.core.facts().attempt().activation, activation(1));
    assert_eq!(f.core.facts().current_activation(), Some(activation(1)));
    assert!(f.core.facts().attempt().activated);
    for _ in 0..2 {
        f.port(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Completed,
        ));
    }
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert_eq!(
        f.effects
            .iter()
            .filter(|e| matches!(
                e.body,
                LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
            ))
            .count(),
        1
    );
    assert_eq!(f.core.facts().attempt().activation, activation(1));
}

#[test]
fn initial_task_failure_before_activation_return_keeps_original_input() {
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    f.send(LogicalInput::Started);
    let activation_job = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
        )
    });
    let original = original_failure("original Task failed during initial activation");
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Failed(original.clone()),
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(original.error()));
    assert_eq!(
        f.core.facts().attempt().accepted_failure,
        Some(original.input())
    );
    f.ack(
        activation_job.action,
        ActionResult::Backend(BackendFact::AttemptActivated {
            activation: activation(1),
            root: Some(root(1)),
        }),
    );
    assert_eq!(f.core.facts().failure(), Some(original.error()));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
    )));
    assert_eq!(published_failures(&f), vec![original.error()]);
}

#[test]
fn running_task_failure_has_one_original_client_cause_despite_late_commands() {
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    f.begin();
    let original = original_failure("first authoritative Running Task failure");
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Failed(original.clone()),
    ));
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Failed(original_failure(
            "late unrelated failure must remain residual",
        )),
    ));
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(original.error()));
    assert_eq!(
        f.core.facts().attempt().accepted_failure,
        Some(original.input())
    );
    assert_eq!(published_failures(&f), vec![original.error()]);
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
    )));
}

#[test]
fn accepted_cancellation_preserves_its_exact_input_through_late_initial_commands() {
    use LogicalCancellationReason as R;
    for reason in [
        R::DeadlineExceeded,
        R::CoordinatorDrainDeadlineExceeded,
        R::ServerShutdown,
        R::OwnerDropped,
        R::Requested,
        R::ClientCancelRequested,
        R::ClientDisconnected,
        R::ExplicitKill,
        R::ExplicitKillConnection,
    ] {
        let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
        f.send(LogicalInput::Started);
        let activation_job = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
            )
        });
        let (conclusion, failure_reason, detail) = match reason {
            R::DeadlineExceeded => (
                LogicalConclusion::Failed,
                QueryFailureReason::DeadlineExceeded,
                "logical execution deadline expired before success EOF",
            ),
            R::CoordinatorDrainDeadlineExceeded => (
                LogicalConclusion::Failed,
                QueryFailureReason::DeadlineExceeded,
                "COORDINATOR_DRAIN_DEADLINE_EXCEEDED: coordinator drain deadline exceeded",
            ),
            _ => (
                LogicalConclusion::Cancelled,
                QueryFailureReason::Cancelled,
                "logical execution was cancelled before success EOF",
            ),
        };
        let expected = novarocks_logical_execution::failure::query_failure(failure_reason, detail);
        f.send(LogicalInput::Cancelled(reason));
        f.ack(
            activation_job.action,
            ActionResult::Backend(BackendFact::AttemptActivated {
                activation: activation(1),
                root: Some(root(1)),
            }),
        );
        f.port(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Failed(original_failure(
                "late initial failure cannot replace original scope input",
            )),
        ));
        f.port(AttemptToLogicalBody::AttemptTerminal(
            AttemptTerminal::Completed,
        ));
        f.send(LogicalInput::Cancelled(R::ClientDisconnected));
        assert_eq!(f.core.facts().conclusion(), Some(conclusion), "{reason:?}");
        assert_eq!(f.core.facts().failure(), Some(&expected), "{reason:?}");
        assert!(f.core.facts().attempt().accepted_failure.is_none());
        assert_eq!(published_failures(&f), vec![&expected]);
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
                | LogicalEffectBody::Consumer(ConsumerEffect::PublishCompletion)
        )));
    }
}

#[test]
fn never_established_initial_cancellation_cannot_mint_remote_abort() {
    // #1071: before any activation handoff, cancellation closes only the
    // original logical responsibilities. It cannot invent a remote grant.
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::DeadlineExceeded,
    ));
    f.send(LogicalInput::Started);
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    let attempt = f.core.facts().attempt();
    assert!(!attempt.activated);
    assert!(!attempt.authority_open);
    assert!(attempt.all_node_executions_closed);
    assert!(!attempt.cleanup_complete);
    assert!(!f.core.facts().protocol_join_ready());
    assert!(!f.effects.iter().any(|e| {
        matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
        ) || matches!(&e.body, LogicalEffectBody::AttemptPort(_))
    }));
}

struct NoEffects;
impl EffectSink for NoEffects {
    fn emit(&mut self, _effect: LogicalEffect) {
        panic!("foreign attempt input must not emit a logical effect")
    }
}

#[test]
fn foreign_actor_or_generation_failure_cannot_install_a_local_canonical_cause() {
    for foreign in [
        AttemptActivationIdentity::from_parts(
            activation(1).actor().get() + 1,
            activation(1).execution(),
            activation(1).generation(),
        ),
        AttemptActivationIdentity::from_parts(
            activation(1).actor().get(),
            activation(1).execution(),
            activation(1).generation() + 1,
        ),
    ] {
        let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
        f.begin();
        let result = f.core.handle(
            f.now,
            LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: foreign,
                body: AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(
                    original_failure("foreign author cannot set local cause"),
                )),
            })),
            &mut NoEffects,
        );
        assert_eq!(result, Err(CoreFault::ForeignActivation));
        assert_eq!(f.core.facts().phase(), LogicalPhase::Running(activation(1)));
        assert!(f.core.facts().failure().is_none());
        assert!(f.core.facts().attempt().accepted_failure.is_none());
        f.core.check_invariants().unwrap();
    }
}

#[test]
fn effectful_client_stream_configuration_is_rejected_before_installation() {
    let mut s = start(LogicalOutputMode::ResultStream);
    s.policy.effect = ExecutionEffect::External;
    assert_eq!(s.validate(), Err(StartRefusal::InvalidLifecyclePolicy));
}

#[test]
fn completion_only_delivery_request_cannot_open_a_stream_or_delay_task_completion() {
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    f.begin();
    let token = f.relay(RelayRequest::OpenDelivery {
        root: root(1),
        carrier: carrier(false),
    });
    assert!(!f.core.facts().output_visible());
    assert_eq!(f.core.facts().conclusion(), None);
    assert!(f.effects.iter().any(|e| matches!(
        &e.body,
        LogicalEffectBody::Relay(RelayEffect::Reply {
            token: t,
            response: RelayResponse::Rejected(_),
            ..
        }) if *t == token
    )));
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
    )));
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Completed,
    ));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
}

#[test]
fn required_initial_rows_root_missing_fences_before_backend_run_or_relay_start() {
    for output in [
        LogicalOutputMode::ResultStream,
        LogicalOutputMode::InternalResultStream,
    ] {
        let mut f = Fixture::new(output);
        f.send(LogicalInput::Started);
        let register = f.take(|body| {
            matches!(
                body,
                LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
            )
        });
        f.ack(
            register.action,
            ActionResult::Governance(GovernanceFact::ObligationRegistered {
                activation: activation(1),
            }),
        );
        if let Some(index) = f.effects.iter().position(|effect| {
            matches!(
                effect.body,
                LogicalEffectBody::Consumer(ConsumerEffect::ExposeOutput { .. })
            )
        }) {
            let expose = f.effects.remove(index);
            f.ack(
                expose.action,
                ActionResult::Consumer(ConsumerFact::OutputExposed),
            );
        }
        let issued = f.take(|body| {
            matches!(body,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { activation: a, .. })
                if *a == activation(1))
        });
        assert_eq!(f.core.facts().current_activation(), Some(activation(1)));
        assert_eq!(f.core.facts().attempt().activation, activation(1));
        f.result(
            issued.action,
            ActionResult::Backend(BackendFact::AttemptActivated {
                activation: activation(1),
                root: None,
            }),
        );
        assert_missing_rows_preserves_typed_failure_and_closing(
            &mut f,
            activation(1),
            issued.action,
        );
        assert_ne!(f.core.facts().phase(), LogicalPhase::Running(activation(1)));
        assert!(!f.effects.iter().any(|effect| matches!(effect.body,
            LogicalEffectBody::Backend(BackendEffect::RunAttempt { activation: a })
            | LogicalEffectBody::Relay(RelayEffect::Start { activation: a })
                if a == activation(1))));
        // This sequence supplies only passive public Core inputs. Actual
        // Backend return/F/Source exit remains the physical owner's obligation.
    }
}

pub(super) fn assert_missing_rows_preserves_typed_failure_and_closing(
    f: &mut Fixture,
    activation: AttemptActivationIdentity,
    original_activate: LogicalActionId,
) {
    use novarocks_coordination_types::{ExecutionFailureSite, QueryExecutionErrorKind};
    let expected = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::ResultProtocol.failure_fact(),
        SafeDetail::truncating("backend activated a row execution without its root result runtime"),
        ExecutionFailureSite::Coordinator,
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(f.core.facts().failure(), Some(&expected));
    assert_eq!(
        f.core.facts().failure().unwrap().kind(),
        QueryExecutionErrorKind::Failed
    );
    let facts = f.core.facts().attempt();
    assert!(
        facts.activated,
        "the original successful activation/return remains real"
    );
    assert!(!facts.relay_started && !facts.cleanup_complete);
    assert!(f.effects.iter().any(|effect| matches!(&effect.body,
        LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error)) if error == &expected)));
    assert!(!f.effects.iter().any(|effect| matches!(effect.body,
        LogicalEffectBody::Backend(BackendEffect::RunAttempt { activation: a })
        | LogicalEffectBody::Relay(RelayEffect::Start { activation: a }) if a == activation)));
    // The absent read runtime cannot manufacture a Backend exit. The existing
    // terminal cut still belongs to this activation.
    let cut = f.take(|body| matches!(body,
        LogicalEffectBody::Backend(BackendEffect::RecordTerminalCut { activation: a, .. }) if *a == activation));
    f.ack(cut.action, ActionResult::Backend(BackendFact::Applied));
    assert!(f.effects.iter().any(|effect| matches!(&effect.body,
        LogicalEffectBody::AttemptPort(message) if message.activation == activation && matches!(message.body,
            LogicalToAttemptBody::BeginConvergence { mode: novarocks_coordination_types::AttemptConvergenceMode::Cleanup, .. }))));
    assert!(!f.effects.iter().any(|effect| matches!(effect.body,
        LogicalEffectBody::Backend(BackendEffect::FinishResources { activation: a }) if a == activation)));
    f.exit(original_activate);
    // This supplied AP fact does not claim an actual Backend/AP Scope exited.
    f.send(LogicalInput::AttemptPort(Box::new(AttemptToLogical {
        activation,
        body: AttemptToLogicalBody::ConvergenceProgress {
            local_exited: true,
            closure: Some(RemoteClosure::AllClosed),
            lifecycle_runtime_filters: None,
        },
    })));
    let resolve = f.take(|body| matches!(body,
        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation { activation: a,  }) if *a == activation));
    f.result(
        resolve.action,
        ActionResult::Governance(GovernanceFact::ObligationResolved { activation }),
    );
    assert!(!f.effects.iter().any(|effect| matches!(effect.body,
        LogicalEffectBody::Backend(BackendEffect::FinishResources { activation: a }) if a == activation)));
    f.exit(resolve.action);
    assert!(f.effects.iter().any(|effect| matches!(effect.body,
        LogicalEffectBody::Backend(BackendEffect::FinishResources { activation: a }) if a == activation)));
    assert!(!f.core.facts().attempt().cleanup_complete);
    assert_eq!(f.core.facts().failure(), Some(&expected));
}

#[test]
fn activation_cannot_start_protocol_before_running_work_registration() {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.send(LogicalInput::Started);
    let activate = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
        )
    });
    f.ack(
        activate.action,
        ActionResult::Backend(BackendFact::AttemptActivated {
            activation: activation(1),
            root: Some(root(1)),
        }),
    );
    assert!(!f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
    )));
    let register = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
        )
    });
    f.ack(
        register.action,
        ActionResult::Governance(GovernanceFact::ObligationRegistered {
            activation: activation(1),
        }),
    );
    assert_eq!(
        f.effects
            .iter()
            .filter(|e| matches!(
                e.body,
                LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
            ))
            .count(),
        1
    );
}

#[test]
fn cancelled_registration_closes_the_attempt_without_inventing_an_obligation() {
    for activation_first in [false, true] {
        let mut f = Fixture::new(LogicalOutputMode::ResultStream);
        f.send(LogicalInput::Started);
        let activate = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
            )
        });
        let register = f.take(|b| {
            matches!(
                b,
                LogicalEffectBody::Governance(GovernanceEffect::RegisterObligation { .. })
            )
        });
        let activated = ActionResult::Backend(BackendFact::AttemptActivated {
            activation: activation(1),
            root: Some(root(1)),
        });
        if activation_first {
            f.ack(activate.action, activated.clone());
        }
        f.ack(
            register.action,
            ActionResult::Governance(GovernanceFact::RegistrationCancelled {
                activation: activation(1),
                reason: LogicalCancellationReason::DeadlineExceeded,
            }),
        );
        f.send(LogicalInput::Cancelled(
            LogicalCancellationReason::ClientDisconnected,
        ));
        if !activation_first {
            assert!(!f.effects.iter().any(|e| matches!(
                e.body,
                LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
            )));
            f.ack(activate.action, activated);
        }
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
        )));
        f.all_closed();
        assert_eq!(
            f.core.facts().failure(),
            Some(&novarocks_logical_execution::failure::query_failure(
                QueryFailureReason::DeadlineExceeded,
                "logical execution deadline expired before success EOF",
            ))
        );
        assert!(f.core.facts().supervision_failure().is_none());
        assert!(!f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Governance(
                GovernanceEffect::ResolveObligation { .. }
                    | GovernanceEffect::EndRemoteTracking { .. }
            ) | LogicalEffectBody::Backend(BackendEffect::RunAttempt { .. })
        )));
        assert!(f.effects.iter().any(|e| matches!(
            e.body,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
        )));
    }
}

#[test]
fn a_query_failure_closes_the_nodes_while_the_relay_is_still_reading() {
    let mut f = Fixture::new(LogicalOutputMode::ResultStream);
    f.begin();
    f.port(AttemptToLogicalBody::RootStatus(Box::new(
        novarocks_coordination_types::AttemptRootProjection {
            status: TaskStatus::try_new(
                root(1),
                TaskStatusVersion::new(4).unwrap(),
                TaskState::Running,
                None,
                TaskOutputFacts::new(true),
            )
            .unwrap(),
            failure: novarocks_coordination_types::AttemptRootFailure::None,
        },
    )));
    let relay = f.take(|b| matches!(b, LogicalEffectBody::Relay(RelayEffect::Start { .. })));
    f.port(AttemptToLogicalBody::AttemptTerminal(
        AttemptTerminal::Failed(original_failure("a node failed behind a blocked read")),
    ));
    assert_eq!(f.core.facts().conclusion(), Some(LogicalConclusion::Failed));
    assert!(f.began_closing());
    assert!(
        f.effects
            .iter()
            .any(|e| matches!(e.body, LogicalEffectBody::Relay(RelayEffect::Stop { .. })))
    );
    f.port(AttemptToLogicalBody::ConvergenceProgress {
        closure: Some(RemoteClosure::AllClosed),
        local_exited: true,
        lifecycle_runtime_filters: None,
    });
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
    let finish = f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::FinishResources { .. })
        )
    });
    f.ack(finish.action, ActionResult::Backend(BackendFact::Applied));
    let run = f.run.take().unwrap();
    f.ack(
        run,
        ActionResult::Backend(BackendFact::RunCompleted {
            activation: activation(1),
        }),
    );
    // Only the end of the whole execution waits for the reader itself.
    assert!(!f.core.facts().attempt().cleanup_complete);
    f.ack(
        relay.action,
        ActionResult::Relay(RelayFact::Stopped {
            activation: activation(1),
            all_deliveries_settled: true,
        }),
    );
    assert!(f.core.facts().attempt().cleanup_complete);
}
