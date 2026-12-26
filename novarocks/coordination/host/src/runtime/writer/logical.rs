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

//! The four statement executors retain their owners and decide whether work waits.

use super::*;
use crate::delivery::ComputationReadyToken;
use crate::logical_source::ExecutorStep;
use novarocks_coordination_types::{ExecutionFailureSite, QueryFailureReason};
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
};
use novarocks_logical_execution::{
    effect::{
        BackendEffect, ConsumerEffect, LogicalEffectBody as Effect, LogicalWorkKind, RelayEffect,
    },
    input::{ActionResult, BackendFact, ConsumerFact, FailureReport, RelayFact},
};
use std::num::NonZeroU16;

pub fn infrastructure(detail: impl AsRef<str>) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::QUERY, NonZeroU16::new(84).unwrap()),
        ),
        SafeDetail::truncating(detail.as_ref()),
        ExecutionFailureSite::Coordinator,
    ))
}

pub fn missing(kind: StatementJob, activation: AttemptActivationIdentity) -> ActionResult {
    let error = QueryExecutionError::from_execution(ExecutionFailureInput::new(
        QueryFailureReason::BackendFuturePanicked.failure_fact(),
        SafeDetail::truncating("Action panicked"),
        ExecutionFailureSite::Coordinator,
    ));
    let failure = FailureReport {
        original_attempt_failure: error.execution_failure().cloned().map(Box::new),
        error: error.clone(),
    };
    match kind {
        StatementJob::Backend | StatementJob::Activate => {
            ActionResult::Backend(BackendFact::Failed {
                execution: activation.execution(),
                failure,
            })
        }
        StatementJob::Consumer => ActionResult::Consumer(ConsumerFact::Failed(error)),
        StatementJob::StartRelay | StatementJob::StopRelay => {
            ActionResult::Relay(RelayFact::Failed {
                activation,
                failure,
                all_deliveries_settled: false,
            })
        }
    }
}

impl<A: Bindings> Writer<A> {
    #[cfg(feature = "test-support")]
    pub fn follow(&mut self, step: Step) -> Result {
        for input in self.slot.probe.followers(step) {
            self.logical_input(input)?;
        }
        Ok(())
    }

    fn completed(&mut self, action: LogicalActionId, result: ActionResult) -> Result {
        self.logical_input(LogicalInput::ActionResult { action, result })?;
        self.logical_input(LogicalInput::ActionExited { action })
    }

    fn waiting(
        &mut self,
        action: LogicalActionId,
        kind: StatementJob,
        closing: bool,
        work: impl Future<Output = ()> + Send + 'static,
    ) {
        self.jobs.statement.insert(action, Running::new(kind));
        self.output.jobs.push_back(Request {
            key: JobKey::Statement(action),
            closing,
            control: false,
            work: Work::Future(Box::pin(work)),
        });
    }

    pub fn statement_action(&mut self, effect: LogicalEffect) -> Result {
        let closing = self.stopped || !matches!(effect.work_kind(), LogicalWorkKind::Business);
        let action = effect.action;
        let sender = self.inbox.sender.clone();
        match effect.body {
            Effect::Backend(body) => {
                let activation = matches!(body, BackendEffect::ActivateAttempt { .. });
                match self.executors.backend.start(body.clone()) {
                    ExecutorStep::Done(mut fact) => {
                        match (&body, &fact) {
                            (
                                BackendEffect::RunAttempt { .. },
                                BackendFact::RunCompleted { .. },
                            ) => {
                                self.active().publications.note_unobserved_attempt();
                                self.attempt_input(AttemptInput::StartProtocol)?;
                            }
                            (
                                BackendEffect::RecordComputationReady { cut },
                                BackendFact::Applied,
                            ) => {
                                let ready = ComputationReadyToken::from_runtime_cut(*cut);
                                match self.active().publications.register_computation_cut(ready) {
                                    Ok(()) => {
                                        self.collect(CollectorInput::Ready(ready));
                                        #[cfg(feature = "test-support")]
                                        self.slot.probe.stop_at(Fault::ReadyCollected);
                                    }
                                    Err(input) => {
                                        fact = BackendFact::Failed {
                                            execution: cut.activation.execution(),
                                            failure: FailureReport {
                                                error: QueryExecutionError::from_execution(
                                                    input.clone(),
                                                ),
                                                original_attempt_failure: Some(Box::new(input)),
                                            },
                                        };
                                    }
                                }
                            }
                            _ => {}
                        }
                        self.completed(action, ActionResult::Backend(fact))?;
                    }
                    ExecutorStep::Wait(future) if activation => {
                        let slot = self.slot.clone();
                        self.waiting(action, StatementJob::Activate, closing, async move {
                            slot.complete(future.await);
                            sender.emit(Message::Activated(action));
                        });
                    }
                    ExecutorStep::Wait(future) => {
                        self.waiting(action, StatementJob::Backend, closing, async move {
                            sender
                                .emit(Message::Result(action, ActionResult::Backend(future.await)));
                        })
                    }
                }
            }
            Effect::Relay(body) => {
                let kind = match body {
                    RelayEffect::Start { .. } => StatementJob::StartRelay,
                    _ => StatementJob::StopRelay,
                };
                match self.executors.relay.start(body) {
                    ExecutorStep::Done(fact) => {
                        self.completed(action, ActionResult::Relay(fact))?
                    }
                    ExecutorStep::Wait(future) => self.waiting(action, kind, closing, async move {
                        sender.emit(Message::Result(action, ActionResult::Relay(future.await)));
                    }),
                }
            }
            Effect::Consumer(body) => {
                let end = match body {
                    ConsumerEffect::EnqueueEnd { activation } => Some(activation),
                    _ => None,
                };
                #[cfg(feature = "test-support")]
                if end.is_some() {
                    self.slot.probe.stop_at(Fault::BeforeEnd);
                }
                if let Some(activation) = end
                    && !self
                        .logical
                        .as_ref()
                        .expect("statement effects have their core")
                        .end_deliverable(activation)
                {
                    return self
                        .completed(action, ActionResult::Consumer(ConsumerFact::EndWithheld));
                }
                #[cfg(feature = "test-support")]
                if end.is_some() && self.slot.probe.take(Fault::EndRefused) {
                    // Refuse this handoff through the ordinary client failure
                    // path. A supervised consumer would also reject the writer's
                    // subsequent failure notification and force a takeover.
                    let failure = infrastructure("the consumer failed before End");
                    assert!(matches!(
                        self.executors
                            .consumer
                            .start(ConsumerEffect::PublishFailure(failure)),
                        ExecutorStep::Done(ConsumerFact::Applied)
                    ));
                }
                #[cfg(feature = "test-support")]
                if end.is_some() && self.slot.probe.take(Fault::ConsumerFailedBeforeEnd) {
                    self.executors
                        .consumer
                        .begin_supervised_failure(infrastructure("the consumer failed before End"));
                }
                match self.executors.consumer.start(body) {
                    ExecutorStep::Done(fact) => {
                        self.completed(action, ActionResult::Consumer(fact))?
                    }
                    ExecutorStep::Wait(future) => {
                        #[cfg(feature = "test-support")]
                        let slot = self.slot.clone();
                        self.waiting(action, StatementJob::Consumer, closing, async move {
                            #[cfg(feature = "test-support")]
                            if end.is_some() {
                                slot.probe.stop_at(Fault::EndJob);
                            }
                            sender.emit(Message::Result(
                                action,
                                ActionResult::Consumer(future.await),
                            ));
                        });
                        #[cfg(feature = "test-support")]
                        if end.is_some() {
                            self.slot.probe.stop_at(Fault::AfterEnd);
                        }
                        // The client queue took End inside `start`. Only this
                        // step separates that from the recorded success.
                        if end.is_some() {
                            self.logical_input(LogicalInput::EndHandedOff { action })?;
                            #[cfg(feature = "test-support")]
                            self.follow(Step::EndHandedOff)?;
                        }
                    }
                }
            }
            Effect::Governance(body) => {
                let ExecutorStep::Done(fact) = self.executors.governance.start(body) else {
                    unreachable!("governance actions must complete locally")
                };
                self.completed(action, ActionResult::Governance(fact))?;
            }
            Effect::RegistryJoinReply { ready, .. } => {
                let (_, reply) = self
                    .output
                    .registry
                    .as_mut()
                    .expect("original registry request");
                *reply = Some(if ready {
                    LogicalJoinReadiness::Ready
                } else {
                    LogicalJoinReadiness::WaitingForConvergence
                });
            }
            Effect::Retirable => {
                self.executors.cancel.stop();
                self.retiring = true;
            }
            Effect::AttemptPort(_) | Effect::SupervisionFailed(_) => {
                unreachable!("handled during transfer")
            }
        }
        Ok(())
    }
}
