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

//! Drive a frozen protocol with exact replies to its real emitted operations.

use crate::task_execution::{
    manifest_projection::price_task,
    subscription::read_record::StreamKey,
    tests::{accepted, chain_queues, delivery_chain_graph, start},
};
use novarocks_attempt::{
    AttemptCore, Core,
    effect::{EffectBody, OperationIntent, Publication},
    failure::AttemptFailure,
    input::{
        AttemptInput, ExecutorFact, ObservationBatch, ObservationEvent, ObservationFact,
        ObservationOpening, OperationObservation, PublicationApplied, ReceivedObservation,
    },
    port_output::{AttemptTerminal, AttemptToLogicalBody},
    start::{AttemptStart, FrozenHeader, OperationSize, PayloadRef},
};
use novarocks_coordination_types::{
    AttemptActivationIdentity, AttemptRequestToken, ExecutionFailure, LogicalToAttempt,
    LogicalToAttemptBody, MonotonicInstant, QueryFailureReason,
};
use novarocks_execution_types::{
    ExchangeDeliveryRequirement, OperationKind, PlanNodeId, SafeDetail, TaskFailure,
    TaskFailurePhase, TaskIdentity, TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion,
    TerminationDetail, failure::FailureProjection,
};
use novarocks_result_types::PerKind;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
};

pub(super) type Output = AttemptToLogicalBody<AttemptFailure>;
pub(super) type Terminal = AttemptTerminal<AttemptFailure>;
pub(super) struct Script {
    pub core: Core,
    pub now: MonotonicInstant,
    pub activation: AttemptActivationIdentity,
    pub root: TaskIdentity,
    pub siblings: Vec<TaskIdentity>,
    pub streams: BTreeMap<novarocks_execution_types::NodeExecutionRef, StreamKey>,
    pub ports: Vec<Output>,
    pub effects: Vec<novarocks_attempt::effect::AttemptEffect>,
    scans: BTreeMap<TaskIdentity, Vec<PlanNodeId>>,
}

impl Script {
    pub fn single() -> Self {
        let mut start = start();
        start.plan.coordination.status_subscription_error_budget = 1;
        Self::new(start)
    }

    pub fn chain(strict: bool) -> Self {
        let mut start = start();
        let graph = delivery_chain_graph(if strict {
            ExchangeDeliveryRequirement::MustDrain
        } else {
            ExchangeDeliveryRequirement::DemandDriven
        });
        let task = |stage| {
            graph
                .tasks()
                .find(|t| t.identity().stage_id().get() == stage)
                .unwrap()
                .identity()
        };
        start.plan.writers = strict.then(|| task(2)).into_iter().collect();
        start.plan.summary_sources = PerKind {
            write_counts: strict.then(|| BTreeSet::from([task(1)])),
            delete_verification: None,
        };
        let mut payload = NonZeroU64::MIN;
        start.plan.graph = graph
            .into_attempt_graph(
                &mut payload,
                start.plan.wait_caps.for_kind(OperationKind::CreateTask),
            )
            .unwrap()
            .0;
        start.plan.headers.clear();
        for task in start.plan.graph.tasks.values() {
            start
                .plan
                .headers
                .entry(task.node_execution)
                .or_insert_with(|| {
                    let material = PayloadRef(payload);
                    payload = payload.checked_add(1).unwrap();
                    FrozenHeader {
                        material,
                        size: OperationSize {
                            request: 256,
                            reply: 128,
                        },
                        has_runtime_filter: false,
                    }
                });
        }
        Self::new(start)
    }

    pub fn new(start: AttemptStart) -> Self {
        let now = start.initial_now;
        let root = start.plan.graph.root;
        let activation = start.activation.identity;
        let siblings = start
            .plan
            .graph
            .tasks
            .values()
            .map(|t| t.identity)
            .filter(|t| *t != root)
            .collect();
        let scans = start
            .plan
            .graph
            .tasks
            .values()
            .map(|t| (t.identity, t.split_plan_nodes.to_vec()))
            .collect();
        let core = Core::new(start, price_task).unwrap();
        let mut script = Self {
            core,
            now,
            activation,
            root,
            siblings,
            streams: BTreeMap::new(),
            ports: Vec::new(),
            effects: Vec::new(),
            scans,
        };
        script.apply(AttemptInput::StartProtocol);
        script.drive();
        assert!(!script.streams.is_empty());
        script
    }

    pub fn apply(&mut self, input: AttemptInput) {
        self.core.apply(self.now, input).unwrap();
    }

    pub fn fact(&mut self, fact: ExecutorFact) {
        self.apply(AttemptInput::Executor(fact));
    }

    pub fn stream(&self, task: TaskIdentity) -> StreamKey {
        *self
            .streams
            .values()
            .find(|key| key.node_execution.worker_process_id() == task.worker_process_id())
            .unwrap()
    }

    pub fn status(
        &self,
        task: TaskIdentity,
        state: TaskState,
        version: u64,
    ) -> ReceivedObservation {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(version).unwrap(),
            state,
            None,
            TaskOutputFacts::new(state == TaskState::Finished),
        )
        .unwrap();
        let queues = chain_queues(&self.scans[&task], status.is_terminal());
        self.status_frame(status.with_split_progress(queues))
    }

    pub fn aborted(&self, task: TaskIdentity) -> ReceivedObservation {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Aborted,
            Some(TerminationDetail::Aborted(
                novarocks_execution_types::AbortCause::QueryFailed,
            )),
            TaskOutputFacts::new(false),
        )
        .unwrap();
        self.status_frame(status.with_split_progress(chain_queues(&self.scans[&task], true)))
    }

    pub fn failed(&self, task: TaskIdentity) -> ReceivedObservation {
        self.status_frame(
            TaskStatus::try_new_with_installed(
                task,
                TaskStatusVersion::new(2).unwrap(),
                TaskState::Failing,
                Some(TerminationDetail::Failed(TaskFailure::new_in_phase(
                    QueryFailureReason::PreparationFailed.failure_fact(),
                    SafeDetail::truncating("original task failure"),
                    TaskFailurePhase::Preparation,
                ))),
                TaskOutputFacts::new(false),
                false,
            )
            .unwrap(),
        )
    }

    fn status_frame(&self, status: TaskStatus) -> ReceivedObservation {
        let stream = self.stream(status.identity());
        ReceivedObservation {
            node_execution: stream.node_execution,
            generation: stream.generation,
            received_at: self.now,
            opening: ObservationOpening {
                started_at: self.now,
                opened_at: Some(self.now),
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact: ObservationFact::Status(status),
            },
        }
    }

    pub fn frame(&mut self, frame: ReceivedObservation) {
        self.fact(ExecutorFact::Observations(
            ObservationBatch::new(vec![frame]).unwrap(),
        ));
    }

    pub fn seal(&self) -> LogicalToAttempt {
        LogicalToAttempt {
            activation: self.activation,
            body: LogicalToAttemptBody::SealRequest {
                token: AttemptRequestToken::new(NonZeroU64::MIN),
            },
        }
    }

    pub fn control(&self) -> LogicalToAttempt {
        LogicalToAttempt {
            activation: self.activation,
            body: LogicalToAttemptBody::TerminalControlDemand {
                token: AttemptRequestToken::new(NonZeroU64::MIN),
                root: self.root,
            },
        }
    }

    pub fn cancel(&mut self) {
        use novarocks_logical_execution::cancel::{
            LogicalCancellationReason, cancellation_decision,
        };
        let decision = cancellation_decision(LogicalCancellationReason::Requested);
        self.apply(AttemptInput::Port(LogicalToAttempt {
            activation: self.activation,
            body: LogicalToAttemptBody::Stop {
                reason: decision.stop,
                failure: ExecutionFailure::from_input(
                    decision.failure.execution_failure().unwrap().clone(),
                ),
            },
        }));
    }

    pub fn terminal(&self) -> Option<&Terminal> {
        self.ports.iter().find_map(|output| match output {
            Output::AttemptTerminal(terminal) => Some(terminal),
            _ => None,
        })
    }

    pub fn sealed(&self) -> Option<bool> {
        self.ports.iter().find_map(|output| match output {
            Output::SealResult { result, .. } => Some(result.is_ok()),
            _ => None,
        })
    }

    pub fn drive(&mut self) {
        loop {
            let mut again = false;
            for effect in self.core.drive(self.now).unwrap().effects {
                let mut published = None;
                match &effect.body {
                    EffectBody::SendBatch { batch }
                        if batch.operations.iter().all(|op| {
                            matches!(
                                op,
                                OperationIntent::CreationHeader { .. }
                                    | OperationIntent::CreateTask { .. }
                                    | OperationIntent::UpdateTask { .. }
                            )
                        }) =>
                    {
                        self.fact(ExecutorFact::SendStarted {
                            effect: effect.id,
                            started_at: self.now,
                        });
                        for op in &batch.operations {
                            self.fact(ExecutorFact::Operation(OperationObservation {
                                generation: effect.id,
                                reply_contract_violation: false,
                                reply: accepted(op),
                            }));
                        }
                        again = true;
                    }
                    EffectBody::OpenSubscription(request) => {
                        self.streams.insert(
                            request.node_execution,
                            StreamKey {
                                node_execution: request.node_execution,
                                generation: request.generation,
                            },
                        );
                    }
                    EffectBody::Port(message) => {
                        published = super::super::cores::port_receipt(&message.body);
                        self.ports.push(message.body.clone());
                    }
                    EffectBody::Publish(Publication::ProtocolBatch(_)) => {
                        published = Some(PublicationApplied::ProtocolBatch { published: true })
                    }
                    EffectBody::Publish(Publication::Counter(_)) => {
                        published = Some(PublicationApplied::Counter)
                    }
                    _ => {}
                }
                if let Some(result) = published {
                    self.fact(ExecutorFact::PublicationApplied {
                        effect: effect.id,
                        result: Ok(result),
                    });
                    again = true;
                }
                self.effects.push(effect);
            }
            if !again {
                break;
            }
        }
    }
}

use novarocks_logical_execution::{
    EffectSink, LogicalActionId, LogicalExecutionCore,
    effect::{BackendEffect, LogicalEffect, LogicalEffectBody},
    input::{ActionResult, LogicalInput},
    start::{
        InitialAttempt, LogicalBudgets, LogicalFinishBoundary, LogicalOutputMode, LogicalPolicy,
        LogicalStart, ObservationBudgets,
    },
};
use std::time::Duration;

#[derive(Default)]
pub(super) struct Log(pub Vec<LogicalEffect>);
impl EffectSink for Log {
    fn emit(&mut self, effect: LogicalEffect) {
        self.0.push(effect);
    }
}

pub(super) struct Logical {
    pub activation: AttemptActivationIdentity,
    pub core: LogicalExecutionCore,
    pub log: Log,
    pub action: LogicalActionId,
}
impl Logical {
    pub fn new(stream: bool) -> Self {
        let original = start();
        let activation = original.activation.identity;
        let start = LogicalStart {
            identity: activation.execution().query_id(),
            actor_instance: activation.actor(),
            policy: LogicalPolicy {
                effect: novarocks_coordination_types::ExecutionEffect::None,
                output: if stream {
                    LogicalOutputMode::ResultStream
                } else {
                    LogicalOutputMode::CompletionOnly
                },
                finish: if stream {
                    LogicalFinishBoundary::ClientEof
                } else {
                    LogicalFinishBoundary::TaskCompletion
                },
                retain_diagnostics: false,
                root_carrier: stream.then(|| novarocks_logical_execution::start::RootCarrier {
                    kind: novarocks_result_types::RootOutputKind::ClientRows,
                    client_rows: Some(
                        novarocks_result_types::ClientRowProfile::try_new(16, 64).unwrap(),
                    ),
                }),
                internal_plan: None,
            },
            budgets: LogicalBudgets {
                operation_wait_caps: novarocks_execution_types::OperationWaitCaps::DEFAULT,
                remote_cleanup_timeout: Duration::from_secs(1),
                observation: ObservationBudgets {
                    diagnostics: Duration::from_millis(10),
                    convergence: Duration::from_secs(1),
                },
            },
            first_attempt: InitialAttempt {
                activation,
                node_executions: original.plan.headers.keys().copied().collect(),
            },
            statement_deadline: None,
            id_seed: novarocks_coordination_types::IdSeed::new(1001, 100),
            started_at: MonotonicInstant::ORIGIN,
        };
        let mut core = LogicalExecutionCore::new(start);
        let mut log = Log::default();
        core.handle(MonotonicInstant::ORIGIN, LogicalInput::Started, &mut log)
            .unwrap();
        let action = log
            .0
            .iter()
            .find(|e| {
                matches!(
                    e.body,
                    LogicalEffectBody::Backend(BackendEffect::ActivateAttempt { .. })
                )
            })
            .unwrap()
            .action;
        Self {
            activation,
            core,
            log,
            action,
        }
    }
    pub fn apply(&mut self, input: LogicalInput) {
        self.core
            .handle(MonotonicInstant::ORIGIN, input, &mut self.log)
            .unwrap();
    }
    pub fn result(&mut self, result: ActionResult) {
        self.apply(LogicalInput::ActionResult {
            action: self.action,
            result,
        });
    }
    pub fn cancel(&mut self) {
        self.apply(LogicalInput::Cancelled(
            novarocks_logical_execution::cancel::LogicalCancellationReason::Requested,
        ));
    }
}
