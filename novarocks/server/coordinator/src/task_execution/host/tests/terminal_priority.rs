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

//! Preserve the first original failure within an observation cut.

use super::super::{
    adapter::tests::start,
    observations::StreamKey,
    publication::OriginalHostFailure,
    subscriptions::{
        BackendSubscriptionFailure, BackendSubscriptionFailureCustody, SubscriptionFailureCustody,
        SubscriptionFailureRecord,
    },
};
use crate::rpc::task_transport::wire::CoveredEventValidationError;
use novarocks_attempt::port_output::{AttemptTerminal, AttemptToLogical, AttemptToLogicalBody};
use novarocks_attempt::{
    AttemptCore, AttemptStep, Core, InputSelection,
    effect::EffectBody,
    error::{NodeExecutionObservationFailure, TaskExecutionError},
    failure::{AttemptFailure, AttemptFailureSite},
    input::{
        AttemptInput, AttemptInputClaim, AttemptInputId, AttemptSourceCut, AttemptSourceId,
        ExecutorFact, ObservationBatch, ObservationEvent, ObservationFact, ObservationFailure,
        ObservationFailureKind, ObservationOpening, ReceivedObservation,
    },
    start::{AttemptSources, AttemptStart},
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, AttemptFailureClass, ExecutionFailure,
    LogicalToAttempt, LogicalToAttemptBody, MonotonicInstant,
};
use novarocks_execution_types::TaskId;
use novarocks_execution_types::{
    SafeDetail, TaskFailure, TaskFailurePhase, TaskIdentity, TaskOutputFacts, TaskState,
    TaskStatus, TaskStatusVersion, TerminationDetail, failure::FailureProjection,
};
use novarocks_query::execution_error::{
    ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
};
use std::num::NonZeroU64;

fn id(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

type TerminalPort = AttemptToLogical<AttemptFailure>;

struct ReceiverCut {
    core: Core,
    sources: AttemptSources,
    now: MonotonicInstant,
    next: u64,
}

impl ReceiverCut {
    fn new(start: AttemptStart) -> Self {
        let sources = start.sources;
        let now = start.initial_now;
        let mut cut = Self {
            core: <Core as AttemptCore>::new(
                start,
                crate::task_execution::manifest_projection::price_task,
            )
            .unwrap(),
            sources,
            now,
            next: 100,
        };
        let boot = cut.input(sources.actor, AttemptInput::Bootstrap, None);
        assert_eq!(
            boot.selection,
            InputSelection::Prefer(sources.backend_source)
        );
        cut
    }

    fn input(
        &mut self,
        source: AttemptSourceId,
        input: AttemptInput,
        original: Option<AttemptInputId>,
    ) -> AttemptStep {
        self.next += 1;
        let input_id = original.unwrap_or(AttemptInputId(id(self.next)));
        self.core
            .handle(
                self.now,
                AttemptInputClaim {
                    source,
                    input: input_id,
                    backend_cut: Some(AttemptSourceCut {
                        source: self.sources.backend_source,
                        tail: None,
                    }),
                    selected_cut: Some(AttemptSourceCut {
                        source: self.sources.observation,
                        tail: (source == self.sources.observation).then_some(input_id),
                    }),
                },
                input,
            )
            .unwrap()
    }

    fn finish_terminal(
        &mut self,
        mut step: AttemptStep,
        expected_round: &AttemptFailure,
    ) -> TerminalPort {
        use novarocks_attempt::{effect::Publication, input::PublicationApplied};
        let mut failures = Vec::new();
        let mut terminal = None;
        loop {
            if let Some(Err(failure)) = step.round_result {
                failures.push(failure);
            }
            let mut callback = None;
            for effect in step.effects {
                let applied = match effect.body {
                    EffectBody::Port(port)
                        if matches!(port.body, AttemptToLogicalBody::AttemptTerminal(_)) =>
                    {
                        assert!(terminal.replace(port).is_none());
                        continue;
                    }
                    EffectBody::Port(port)
                        if matches!(port.body, AttemptToLogicalBody::RootStatus(_)) =>
                    {
                        PublicationApplied::RootStatus
                    }
                    EffectBody::Publish(Publication::ProtocolBatch(_)) => {
                        PublicationApplied::ProtocolBatch { published: true }
                    }
                    _ => continue,
                };
                assert!(
                    callback
                        .replace(ExecutorFact::PublicationApplied {
                            effect: effect.id,
                            result: Ok(applied)
                        })
                        .is_none()
                );
            }
            if let Some(fact) = callback {
                step = self.input(self.sources.publication, AttemptInput::Executor(fact), None);
                continue;
            }
            assert_eq!(failures.as_slice(), std::slice::from_ref(expected_round));
            return terminal.expect("the original receiver cut must publish its terminal");
        }
    }
}

fn task_failure(identity: TaskIdentity, detail: &str) -> TaskStatus {
    TaskStatus::try_new_with_installed(
        identity,
        TaskStatusVersion::new(2).unwrap(),
        TaskState::Failing,
        Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
            QueryFailureReason::PreparationFailed.failure_fact(),
            SafeDetail::truncating(detail),
            TaskFailurePhase::Preparation,
        ))),
        TaskOutputFacts::new(false),
        false,
    )
    .unwrap()
}

fn status_event(status: TaskStatus) -> ObservationEvent {
    ObservationEvent::Fact {
        source_revision: None,
        fact: ObservationFact::Status(status),
    }
}

// Pure metadata projection only: this function does not fill an LP position,
// complete an AP action, close a Scope or certify any original physical exit.
fn original_projection(
    port: TerminalPort,
    retained: Option<&SubscriptionFailureRecord>,
) -> (ExecutionFailure, Option<OriginalHostFailure>) {
    let mut resolutions = 0;
    let projected = novarocks_attempt::port_projection::project_attempt_message(
        &port,
        &mut |reference| {
            let record = retained.expect("only the selected original raw host record resolves");
            assert_eq!(reference, record.reference());
            resolutions += 1;
            record.project(reference)
        },
        &mut |_, _, _| None,
    )
    .unwrap();
    assert_eq!(projected.activation, port.activation);
    assert_eq!(projected.action, port.action);
    let novarocks_coordination_types::logical_port::AttemptToLogicalBody::AttemptTerminal(
        novarocks_coordination_types::logical_port::AttemptTerminal::Failed(failure),
    ) = projected.body
    else {
        panic!("the original AP terminal projects to a complete passive failure");
    };
    let raw = if let Some(record) = retained {
        assert_eq!(
            resolutions, 1,
            "resolve the SAME original raw reference exactly once"
        );
        assert!(record.is_terminal_candidate());
        let original = OriginalHostFailure::Subscription(record.take(record.reference()).unwrap());
        assert_eq!(original.preparation_input(), *failure.input());
        assert!(
            record.take(record.reference()).is_none(),
            "no second raw owner is minted"
        );
        Some(original)
    } else {
        assert_eq!(
            resolutions, 0,
            "non-host terminal projection cannot consume unrelated raw custody"
        );
        None
    };
    (failure, raw)
}

#[derive(Clone, Copy)]
enum CompetingObservation {
    OrdinaryLoss {
        connection_loss: bool,
        observation_first: bool,
    },
    ProcessMismatch,
    UnknownCoveredTask {
        cancel_while_receiving: bool,
    },
}

fn competing_observation(case: CompetingObservation) {
    let mut start = start();
    start.plan.coordination.status_subscription_error_budget = 1;
    let root = start.plan.graph.root;
    let node_execution = *start.plan.headers.keys().next().unwrap();
    let activation = start.activation.identity;
    let cancel_while_receiving = matches!(
        case,
        CompetingObservation::UnknownCoveredTask {
            cancel_while_receiving: true
        }
    );
    let mut cut = ReceiverCut::new(start);
    let open = AttemptActionId::new(id(1000));
    let generation = crate::task_execution::host::adapter::tests::confirmed_streams(
        &mut cut.core,
        cut.sources,
        cut.now,
    )[&node_execution];
    let key = StreamKey {
        node_execution,
        generation,
    };
    let record = SubscriptionFailureRecord::new(open, key);
    let detail = match case {
        CompetingObservation::UnknownCoveredTask { .. } => "original Task before invalid frame",
        _ => "same-cut original Task failure",
    };
    let original_task = status_event(task_failure(root, detail));
    let foreign = TaskIdentity::new(
        root.query_execution_id(),
        root.stage_id(),
        TaskId::new(u32::MAX).unwrap(),
        root.worker_process_id(),
    );
    let (competing, round_error, observation_first) = match case {
        CompetingObservation::OrdinaryLoss {
            connection_loss,
            observation_first,
        } => {
            let (event, state) = if connection_loss {
                (
                    ObservationEvent::Failed(ObservationFailure {
                        kind: ObservationFailureKind::RecoverableTransport {
                            observed_connection_loss: true,
                        },
                        cause: record.retain_backend_failure(
                            key,
                            BackendSubscriptionFailure::Read(novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(tonic::Status::from_error(Box::new(
                                std::io::Error::from(std::io::ErrorKind::ConnectionReset),
                            )))),
                        ),
                    }),
                    NodeExecutionObservationFailure::ConnectionLost,
                )
            } else {
                (
                    ObservationEvent::Closed,
                    NodeExecutionObservationFailure::Transport("budget_exhausted"),
                )
            };
            (
                event,
                TaskExecutionError::NodeExecutionUnobservable {
                    backend: node_execution.worker_process_id(),
                    state,
                },
                observation_first,
            )
        }
        CompetingObservation::ProcessMismatch => {
            let failure = record.conflicting(key, CoveredEventValidationError::ProcessMismatch);
            assert_eq!(
                failure.cause.site,
                AttemptFailureSite::NodeExecution(node_execution)
            );
            (
                ObservationEvent::Failed(failure),
                TaskExecutionError::RpcTransport(failure.cause),
                false,
            )
        }
        CompetingObservation::UnknownCoveredTask { .. } => (
            status_event(task_failure(foreign, detail)),
            TaskExecutionError::UnknownOperation,
            false,
        ),
    };
    let mut events = [original_task, competing];
    if observation_first {
        events.swap(0, 1);
    }
    let frames = events
        .into_iter()
        .map(|event| ReceivedObservation {
            node_execution,
            generation,
            received_at: cut.now,
            opening: ObservationOpening {
                started_at: cut.now,
                opened_at: Some(cut.now),
            },
            event,
        })
        .collect();
    let step = cut.input(
        cut.sources.observation,
        AttemptInput::Executor(ExecutorFact::Observations(
            ObservationBatch::new(frames).unwrap(),
        )),
        None,
    );
    // A whole observation cut is one decision. Cancellation can first
    // arrive as the following owner input, before its publication completes.
    if cancel_while_receiving {
        assert!(cut.core.selected_task_failure_for_test().is_some());
        stop_during_original_receiver_pass(activation, &mut cut);
    }
    let round_failure = AttemptFailure::TaskProtocol(Box::new(round_error));
    let terminal = cut.finish_terminal(step, &round_failure);
    assert_eq!(terminal.activation, activation);
    let selected = cut.core.selected_task_failure_for_test().unwrap();
    let selected_input = ExecutionFailureInput::from_selected_task(selected).unwrap();
    assert_eq!(
        selected_input.fact(),
        QueryFailureReason::PreparationFailed.failure_fact()
    );
    assert_eq!(
        selected_input.site(),
        ExecutionFailureSite::Task {
            identity: root,
            phase: TaskFailurePhase::Preparation
        }
    );
    assert_eq!(selected_input.detail().as_str(), detail);

    let task_wins = matches!(case, CompetingObservation::OrdinaryLoss { .. });
    let expected_terminal = if task_wins {
        AttemptFailure::SelectedTask(selected.clone())
    } else {
        round_failure
    };
    assert!(matches!(
        &terminal.body,
        AttemptToLogicalBody::AttemptTerminal(AttemptTerminal::Failed(actual)) if actual == &expected_terminal
    ));
    let retained = matches!(case, CompetingObservation::ProcessMismatch).then_some(record.as_ref());
    let (failure, raw_original) = original_projection(terminal, retained);
    if task_wins {
        assert_eq!(failure.input(), &selected_input);
        assert_eq!(failure.class(), AttemptFailureClass::ExecutionFailure);
    } else {
        assert_eq!(
            failure.input().fact(),
            QueryFailureReason::PreparationProtocol.failure_fact()
        );
        assert_eq!(failure.input().site(), ExecutionFailureSite::Coordinator);
        assert_eq!(failure.class(), AttemptFailureClass::ContractViolation);
    }
    if matches!(
        case,
        CompetingObservation::OrdinaryLoss {
            connection_loss: true,
            ..
        }
    ) {
        assert!(!record.is_terminal_candidate());
        assert!(record.take(record.reference()).is_some());
    }
    // Keep the actual raw object until the final exact passive assertions have
    // completed. Dropping it here is not an executor/Work/Scope exit receipt.
    if matches!(case, CompetingObservation::ProcessMismatch) {
        assert!(raw_original.is_some());
    } else {
        assert!(raw_original.is_none());
    }
    drop(raw_original);
}

#[test]
fn original_task_failure_precedes_same_cut_ordinary_loss_in_both_orders() {
    for connection_loss in [false, true] {
        for observation_first in [false, true] {
            competing_observation(CompetingObservation::OrdinaryLoss {
                connection_loss,
                observation_first,
            });
        }
    }
}

#[test]
fn original_subscription_identity_error_precedes_same_cut_task_failure() {
    competing_observation(CompetingObservation::ProcessMismatch);
}

#[test]
fn later_bad_covered_frame_wins_without_erasing_the_accepted_task_failure() {
    competing_observation(CompetingObservation::UnknownCoveredTask {
        cancel_while_receiving: false,
    });
}

#[test]
fn a_definitive_receiver_error_wins_with_cancellation_visible_in_the_same_pass() {
    competing_observation(CompetingObservation::UnknownCoveredTask {
        cancel_while_receiving: true,
    });
}

fn stop_during_original_receiver_pass(
    activation: AttemptActivationIdentity,
    cut: &mut ReceiverCut,
) {
    use novarocks_logical_execution::cancel::{LogicalCancellationReason, cancellation_decision};
    // The final LP is the sole cancellation consequence author. This narrow
    // AP-core case supplies its canonical passive Stop directly; current-ticket
    // carrier handoff and original WC first-winner observation are separate
    // existing component contracts, not inferred from this projection.
    let decision = cancellation_decision(LogicalCancellationReason::Requested);
    let failure =
        ExecutionFailure::from_input(decision.failure.execution_failure().unwrap().clone());
    let stop = AttemptInput::Port(LogicalToAttempt {
        activation,
        body: LogicalToAttemptBody::Stop {
            reason: decision.stop,
            failure,
        },
    });
    let stopped = cut.input(cut.sources.owner, stop, None);
    assert!(stopped.stop_producing);
    assert!(!stopped.effects.iter().any(|effect|matches!(&effect.body,EffectBody::Port(port) if matches!(port.body,AttemptToLogicalBody::AttemptTerminal(_)))));
}
