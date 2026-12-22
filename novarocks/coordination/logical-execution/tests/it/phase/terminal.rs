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

use super::NoEffects;
use crate::support::*;
use novarocks_logical_execution::{CoreFault, cancel::LogicalCancellationReason};
use std::num::NonZeroU64;

fn cancelled() -> Fixture {
    let mut f = Fixture::new(LogicalOutputMode::CompletionOnly);
    f.begin();
    f.send(LogicalInput::Cancelled(
        LogicalCancellationReason::Requested,
    ));
    f
}
#[test]
fn concluded_request_refusal_preserves_terminal_error_without_hiding_core_service_faults() {
    let mut f = cancelled();
    let original = f.core.facts().failure().unwrap().clone();
    let token = f.relay(RelayRequest::OpenDelivery {
        root: root(1),
        carrier: carrier(false),
    });
    assert!(f.effects.iter().any(|e| matches!(
        &e.body, LogicalEffectBody::Relay(RelayEffect::Reply {
            token: held, response: RelayResponse::Rejected(error), ..
        }) if *held == token && error == &original
    )));
    assert_eq!(
        f.core.facts().conclusion(),
        Some(LogicalConclusion::Cancelled)
    );
    assert_eq!(f.core.facts().failure(), Some(&original));
    for invalid in 0..5 {
        let mut f = cancelled();
        let original = f.core.facts().failure().unwrap().clone();
        let (input, expected) = match invalid {
            0 => (LogicalInput::Started, CoreFault::UnexpectedInput),
            1 => (
                LogicalInput::ActionResult {
                    action: LogicalActionId::new(NonZeroU64::new(u64::MAX).unwrap()),
                    result: ActionResult::Consumer(ConsumerFact::Applied),
                },
                CoreFault::UnknownAction,
            ),
            2 => {
                let backend_action = f.take(|b| {
                    matches!(
                        b,
                        LogicalEffectBody::Backend(BackendEffect::RetirePreparation)
                    )
                });
                (
                    LogicalInput::ActionResult {
                        action: backend_action.action,
                        result: ActionResult::Consumer(ConsumerFact::Applied),
                    },
                    CoreFault::UnexpectedInput,
                )
            }
            3 => (
                LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                    activation: AttemptActivationIdentity::from_parts(
                        activation(1).actor().get() + 1,
                        activation(1).execution(),
                        activation(1).generation(),
                    ),
                    body: AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Completed),
                })),
                CoreFault::ForeignActivation,
            ),
            _ => {
                let foreign = novarocks_execution_types::QueryExecutionId::new(
                    novarocks_execution_types::QueryId::new(900, 901),
                    novarocks_execution_types::AttemptId::new(1).unwrap(),
                )
                .unwrap();
                (
                    LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                        activation: AttemptActivationIdentity::from_parts(
                            activation(1).actor().get(),
                            foreign,
                            activation(1).generation(),
                        ),
                        body: AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Completed),
                    })),
                    CoreFault::ForeignExecution,
                )
            }
        };
        let result = f.core.handle(f.now, input, &mut NoEffects);
        assert_eq!(result, Err(expected), "invalid service input {invalid}");
        assert_eq!(
            f.core.facts().conclusion(),
            Some(LogicalConclusion::Cancelled)
        );
        assert_eq!(f.core.facts().failure(), Some(&original));
    }
}

use crate::fixtures::attempt::*;
use novarocks_coordination_types::{
    AttemptFailureClass, AttemptIssueSettlement, ExecutionFailure, ExecutionFailureInput,
    ExecutionFailureSite, QueryFailureReason,
};
use novarocks_execution_types::{
    OperationOutcome, SafeDetail, TaskFailurePhase, failure::FailureProjection,
};

fn assert_original_failure(r: &AttemptFixture, original: &ExecutionFailure) {
    let facts = r.f.core.facts();
    assert_eq!(facts.conclusion(), Some(LogicalConclusion::Failed));
    assert_eq!(facts.failure(), Some(original.error()));
    assert!(facts.supervision_failure().is_none());
    assert_eq!(facts.current_activation(), None);
    assert!(!facts.output_visible());
    assert!(facts.ready_cut().is_none());
    let first = facts.attempt();
    assert_eq!(first.activation, activation(1));
    assert!(!first.authority_open);
    assert_eq!(first.accepted_failure, Some(original.input()));
    assert_eq!(first.node_executions, roster(1));
    assert!(!first.all_node_executions_closed);
    assert!(!first.cleanup_complete);
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Backend(
            BackendEffect::ActivateAttempt { .. } | BackendEffect::RunAttempt { .. }
        ) | LogicalEffectBody::Consumer(
            ConsumerEffect::EnqueueEnd { .. } | ConsumerEffect::PublishReady { .. }
        )
    )));
}
#[test]
fn protocol_closed_startup_and_original_ap_failure_conclude_in_both_arrival_orders() {
    for startup_first in [true, false] {
        let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
        let issued = r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
        assert_eq!(issued.len(), roster(1).len());
        let original = backend_failure(1, "original admitted backend lost before any visible row");
        let run = r.f.run.take().unwrap();
        let completed = BackendFact::RunCompleted {
            activation: activation(1),
        };
        r.f.now = at(1);
        if startup_first {
            let outstanding = r.f.core.facts().outstanding_actions();
            r.f.result(run, ActionResult::Backend(completed.clone()));
            assert_eq!(
                r.f.core.facts().outstanding_actions(),
                outstanding,
                "the same run result without ActionExited does not retire its original action"
            );
            assert_eq!(r.f.core.facts().conclusion(), None);
            assert!(r.f.core.facts().failure().is_none());
            r.f.now = at(2);
            r.fail(activation(1), original.clone());
        } else {
            r.fail(activation(1), original.clone());
            assert_original_failure(&r, &original);
            r.f.now = at(2);
            let outstanding = r.f.core.facts().outstanding_actions();
            r.f.result(run, ActionResult::Backend(completed));
            assert_eq!(
                r.f.core.facts().outstanding_actions(),
                outstanding,
                "late normal startup observation is not an actual action exit"
            );
        }

        assert_original_failure(&r, &original);
        r.f.exit(run);
        assert_original_failure(&r, &original);
    }
}
#[test]
fn independent_drop_failure_is_retained_with_the_same_original_backend_report() {
    let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
    r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
    let original = backend_failure(
        1,
        "original AP error retained across an independent Drop failure",
    );
    r.fail(activation(1), original.clone());
    let report = FailureReport::from_attempt(&original);
    let run = r.f.run.take().unwrap();
    r.f.result(
        run,
        ActionResult::Backend(BackendFact::RunFailed {
            activation: activation(1),
            failure: report.clone(),
        }),
    );
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Failed)
    );
    assert_eq!(r.f.core.facts().failure(), Some(original.error()));
    assert_eq!(r.f.core.facts().attempt().activation, activation(1));
    assert!(!r.f.core.facts().output_visible());
    assert!(r.f.core.facts().ready_cut().is_none());
    let attempt = r.f.core.facts().attempt();
    assert_eq!(attempt.accepted_failure, Some(original.input()));
    assert_eq!(attempt.backend_run_failure, Some(&report));
    assert!(!attempt.all_node_executions_closed);
    assert!(!attempt.cleanup_complete);
    assert!(!r.f.core.facts().protocol_join_ready());
    assert!(!r.f.effects.iter().any(|effect| matches!(
        effect.body,
        LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
            | LogicalEffectBody::Consumer(
                ConsumerEffect::PublishCompletion
                    | ConsumerEffect::PublishReady { .. }
                    | ConsumerEffect::EnqueueEnd { .. }
            )
    )));
}
#[test]
fn ordinary_backend_loss_retains_the_exact_reported_process_across_all_three_failure_ingresses() {
    for ingress in 0..3 {
        let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
        r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
        let process = participant(1, 2).worker_process_id();
        assert_ne!(process, root(1).worker_process_id());
        let original = ExecutionFailure::from_input(ExecutionFailureInput::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating("original non-root backend connection disappeared"),
            ExecutionFailureSite::Backend { process },
        ));
        assert_eq!(original.class(), AttemptFailureClass::ExecutionFailure);
        r.f.now = at(7);
        match ingress {
            0 => r.fail(activation(1), original.clone()),
            1 => {
                // The relay only starts after the first installed Root observation.
                r.f.finished_root();
                let effect =
                    r.f.take(|b| matches!(b, LogicalEffectBody::Relay(RelayEffect::Start { .. })));
                r.f.ack(
                    effect.action,
                    ActionResult::Relay(RelayFact::Failed {
                        activation: activation(1),
                        failure: FailureReport::from_attempt(&original),
                        all_deliveries_settled: true,
                    }),
                );
            }
            2 => {
                let run = r.f.run.take().unwrap();
                r.f.result(
                    run,
                    ActionResult::Backend(BackendFact::Failed {
                        execution: activation(1).execution(),
                        failure: FailureReport::from_attempt(&original),
                    }),
                );
            }
            _ => unreachable!(),
        }
        assert_original_failure(&r, &original);
        r.f.now = at(9);
        r.fail(activation(1), original.clone());
        assert_original_failure(&r, &original);
    }
}

#[test]
fn coordinator_root_read_and_task_reports_cannot_guess_a_worker_process() {
    for site in [
        ExecutionFailureSite::Coordinator,
        ExecutionFailureSite::RootRead { root: root(1) },
        ExecutionFailureSite::Task {
            identity: root(1),
            phase: TaskFailurePhase::Execution,
        },
    ] {
        let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
        r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
        let original = ExecutionFailure::from_input(ExecutionFailureInput::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating("original dependency report without a backend-process author"),
            site,
        ));
        // The original classifier requires an explicit Backend author. A Task
        // identity is not permission to infer its process.
        assert_eq!(original.class(), AttemptFailureClass::ExecutionFailure);
        r.f.now = at(7);
        r.fail(activation(1), original.clone());
        let facts = r.f.core.facts();
        assert_eq!(facts.conclusion(), Some(LogicalConclusion::Failed));
        assert_eq!(facts.failure(), Some(original.error()));
        assert_eq!(facts.attempt().activation, activation(1));
        assert!(!facts.output_visible());
        assert_eq!(facts.attempt().accepted_failure, Some(original.input()));
    }
}

#[test]
fn backend_transport_and_abandonment_failures_retain_their_own_causes() {
    for reason in [
        QueryFailureReason::TransportDeadline,
        QueryFailureReason::TransportRefused,
        QueryFailureReason::ObservationLost,
        QueryFailureReason::TaskAbandoned,
    ] {
        let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
        r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
        let original = ExecutionFailure::from_input(ExecutionFailureInput::new(
            reason.failure_fact(),
            SafeDetail::truncating("original bounded transport or lease failure"),
            ExecutionFailureSite::Backend {
                process: participant(1, 2).worker_process_id(),
            },
        ));
        assert_eq!(original.class(), AttemptFailureClass::ExecutionFailure);
        r.f.now = at(7);
        r.fail(activation(1), original.clone());
        let facts = r.f.core.facts();
        assert_eq!(facts.conclusion(), Some(LogicalConclusion::Failed));
        assert_eq!(facts.failure(), Some(original.error()));
        assert_eq!(facts.attempt().activation, activation(1));
        assert!(!facts.output_visible());
        assert_eq!(facts.attempt().accepted_failure, Some(original.input()));
    }
}
