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

use crate::task_execution::tests::{accepted, chain_queues, delivery_chain_graph, start};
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
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination::subscription::read_record::StreamKey;
use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionFailure, LogicalToAttempt, LogicalToAttemptBody,
    MonotonicInstant, QueryFailureReason,
};
use novarocks_coordinator_rpc::pricing::price_task;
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
    /// Leave updates and cancellations to a test that sends them for real.
    pub manual_updates: bool,
    /// Leave the creations of this Worker to the test as well.
    silent: Option<WorkerProcessId>,
    scans: BTreeMap<TaskIdentity, Vec<PlanNodeId>>,
}

impl Script {
    pub fn single() -> Self {
        Self::new(start())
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
        Self::with_headers(start, payload)
    }

    /// Give each participating Worker one creation header, then start.
    pub fn with_headers(start: AttemptStart, payload: NonZeroU64) -> Self {
        Self::with_silent_worker(start, payload, None)
    }

    pub fn with_silent_worker(
        mut start: AttemptStart,
        mut payload: NonZeroU64,
        silent: Option<WorkerProcessId>,
    ) -> Self {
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
        Self::run(start, silent)
    }

    pub fn new(start: AttemptStart) -> Self {
        Self::run(start, None)
    }

    fn run(start: AttemptStart, silent: Option<WorkerProcessId>) -> Self {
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
            manual_updates: false,
            silent,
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

    /// A status whose queues went through `change` first.
    pub fn status_with_queues(
        &self,
        task: TaskIdentity,
        state: TaskState,
        version: u64,
        change: impl FnOnce(&mut [novarocks_execution_types::SplitProgress]),
    ) -> ReceivedObservation {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(version).unwrap(),
            state,
            None,
            TaskOutputFacts::new(state == TaskState::Finished),
        )
        .unwrap();
        let mut queues = chain_queues(&self.scans[&task], status.is_terminal()).to_vec();
        change(&mut queues);
        self.status_frame(status.with_split_progress(queues.into()))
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
            body: LogicalToAttemptBody::SealRequest,
        }
    }

    pub fn control(&self) -> LogicalToAttempt {
        LogicalToAttempt {
            activation: self.activation,
            body: LogicalToAttemptBody::TerminalControlDemand { root: self.root },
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
                        if self.silent != Some(batch.backend)
                            && batch.operations.iter().all(|op| {
                                matches!(
                                    op,
                                    OperationIntent::CreationHeader { .. }
                                        | OperationIntent::CreateTask { .. }
                                ) || (!self.manual_updates
                                    && matches!(op, OperationIntent::UpdateTask { .. }))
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
