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

//! The scheduler owns tickets. The writer binds payloads and returns the
//! attempt's decisions. A lost reply leaves the same ticket in flight.

use super::{Emit, SplitEvent};
use crate::{
    query_execution::{
        connector_domain::TaskSplitAssignment,
        split_assignment::{
            AssignmentTarget, SplitAssignmentStop, TargetProgress, TaskUpdateOutcome,
            TaskUpdateTicket, TaskUpdateTransport, TaskUpdateTransportError,
        },
    },
    task_execution::error::TaskExecutionError,
    wake::StatusIntakeWake,
};
use novarocks_attempt::{
    effect::{EffectBody, TaskDomainIntent},
    input::{ExecutorFact, SplitDeliveryRef},
    split_delivery::SplitDeliverySettlement,
    start::PayloadRef,
};
use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{
    PlanNodeId, QueryExecutionId, SplitAssignmentIntent, TaskIdentity, TaskOperationId,
};
use novarocks_rpc_codec::{
    FieldPath,
    domain::{split_offer, wire_split_assignment},
};
use std::{
    collections::BTreeMap,
    num::NonZeroU64,
    sync::{Arc, Mutex, OnceLock},
};

struct Delivery {
    pump: PayloadRef,
    id: SplitDeliveryRef,
    task: TaskIdentity,
    assignment: SplitAssignmentIntent,
    payload: OnceLock<PayloadRef>,
}

/// A reference to the request retained by the scheduler's ticket. Install the
/// returned payload in the send material before applying the accompanying fact.
pub(crate) struct SplitUpdate(Arc<Delivery>);

impl SplitUpdate {
    pub(crate) fn bind(
        self,
        payload: PayloadRef,
    ) -> (TaskIdentity, SplitAssignmentIntent, ExecutorFact) {
        let delivery = &self.0;
        let assignment = &delivery.assignment;
        delivery
            .payload
            .set(payload)
            .expect("one payload per split delivery");
        let fact = ExecutorFact::PumpTaskUpdate {
            pump: delivery.pump,
            delivery: delivery.id,
            task: delivery.task,
            domain: TaskDomainIntent::SplitAssignment {
                node: assignment.node(),
                offer: assignment.offer(),
                payload,
                queued_bytes: assignment.payload().encoded_len(),
            },
        };
        (delivery.task, assignment.clone(), fact)
    }
}

struct Flight {
    delivery: Arc<Delivery>,
    operation: Option<TaskOperationId>,
    outcome: Option<SplitDeliverySettlement>,
}

#[derive(Default)]
struct State {
    next: u64,
    stopped: bool,
    closed: bool,
    progress: BTreeMap<TaskIdentity, TargetProgress>,
    by_task: BTreeMap<TaskIdentity, SplitDeliveryRef>,
    flights: BTreeMap<SplitDeliveryRef, Flight>,
}

pub(super) struct SplitDesk {
    pump: PayloadRef,
    execution: QueryExecutionId,
    tasks: BTreeMap<UniqueId, TaskIdentity>,
    state: Mutex<State>,
    runner: OnceLock<Arc<dyn StatusIntakeWake>>,
    events: OnceLock<Emit>,
    #[cfg(novarocks_dev_controls)]
    observation: OnceLock<(Arc<crate::test_session::control_rpc::ControlRpc>, usize)>,
}

impl SplitDesk {
    pub(super) fn new(
        pump: PayloadRef,
        execution: QueryExecutionId,
        tasks: BTreeMap<UniqueId, TaskIdentity>,
    ) -> Arc<Self> {
        Arc::new(Self {
            pump,
            execution,
            tasks,
            state: Mutex::default(),
            runner: OnceLock::new(),
            events: OnceLock::new(),
            #[cfg(novarocks_dev_controls)]
            observation: OnceLock::new(),
        })
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn observe_with(&self, runtime: &crate::rpc::data_runtime::CoordinatorDataRuntime) {
        if let Some(grant) = runtime.control_rpc.clone() {
            let limit = crate::rpc::transport::apply_response_limit(
                runtime.task_message_limits(),
                crate::rpc::task_transport::wire::apply_method(false),
            );
            let response_bytes =
                novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(limit);
            let _ = self.observation.set((grant, response_bytes));
        }
    }

    pub(super) fn start(&self, runner: Arc<dyn StatusIntakeWake>, events: Emit) {
        assert!(self.runner.set(runner).is_ok(), "one split runner");
        assert!(self.events.set(events).is_ok(), "one split event publisher");
    }

    fn emit(&self, event: SplitEvent) {
        self.events.get().expect("running split assignment")(event);
    }

    fn wake(&self) {
        // A snapshot may precede StartPump. The first scheduler turn sees it.
        if let Some(runner) = self.runner.get() {
            runner.wake();
        }
    }

    pub(super) fn stop_notices(&self) {
        self.state.lock().expect("split deliveries").stopped = true;
    }

    /// Called after the executor finishes its last turn. Stopping the executor
    /// earlier uses its own signal so a scheduler turn already running cannot
    /// see a spurious transport failure. Keep outstanding tickets until release.
    pub(super) fn close(&self) {
        let mut state = self.state.lock().expect("split deliveries");
        state.closed = true;
        let progress = std::mem::take(&mut state.progress);
        drop(state);
        drop(progress);
    }

    pub(super) fn apply_notice(&self, notice: &EffectBody) -> Result<(), TaskExecutionError> {
        let mut state = self.state.lock().expect("split deliveries");
        if state.stopped || state.closed {
            return Ok(());
        }
        match notice {
            EffectBody::PumpSplitProgress {
                pump,
                task,
                version,
                queues,
                terminal,
                operation_limit,
                update_wait,
            } if *pump == self.pump && task.query_execution_id() == self.execution => {
                if state
                    .progress
                    .get(task)
                    .is_some_and(|last| last.version >= *version)
                {
                    return Ok(());
                }
                let progress = TargetProgress {
                    task: *task,
                    version: *version,
                    queues: queues.clone(),
                    terminal: *terminal,
                    operation_limit: *operation_limit,
                    update_wait: *update_wait,
                };
                #[cfg(novarocks_dev_controls)]
                let observation = progress.clone();
                state.progress.insert(*task, progress);
                drop(state);
                #[cfg(novarocks_dev_controls)]
                for queue in observation.queues.iter() {
                    self.observe_window(
                        novarocks_observation_markers::TASK_SPLIT_WINDOW_ADOPT,
                        &observation,
                        *queue,
                        None,
                    );
                }
            }
            EffectBody::PumpUpdateAdmitted {
                pump,
                delivery,
                settlement,
            } if *pump == self.pump => {
                let flight = state.flight(*delivery)?;
                let Some(settlement) = settlement else {
                    return Ok(());
                };
                flight.outcome = Some(settlement.clone());
                drop(state);
            }
            EffectBody::PumpOperationReleased {
                pump,
                delivery,
                operation,
            } if *pump == self.pump => {
                state.flight(*delivery)?.operation = Some(*operation);
                return Ok(());
            }
            EffectBody::PumpOperationSettled {
                pump,
                delivery,
                operation,
                settlement,
            } if *pump == self.pump => {
                let flight = state.flight(*delivery)?;
                if flight.operation != Some(*operation) {
                    return Err(TaskExecutionError::Schedule(format!(
                        "split settlement does not match the released operation for {delivery:?}"
                    )));
                }
                flight.outcome = Some(settlement.clone());
                drop(state);
            }
            _ => {
                return Err(TaskExecutionError::Schedule(
                    "unexpected notice for the split assignment pump".into(),
                ));
            }
        }
        self.wake();
        Ok(())
    }
}

impl State {
    fn flight(&mut self, delivery: SplitDeliveryRef) -> Result<&mut Flight, TaskExecutionError> {
        self.flights.get_mut(&delivery).ok_or_else(|| {
            TaskExecutionError::Schedule(format!("split delivery {delivery:?} is not live"))
        })
    }
}

impl TaskUpdateTransport for SplitDesk {
    fn progress(&self, target: &AssignmentTarget, _: i32) -> Option<TargetProgress> {
        let task = self.tasks.get(&target.task_key)?;
        self.state
            .lock()
            .expect("split deliveries")
            .progress
            .get(task)
            .cloned()
    }

    #[cfg(novarocks_dev_controls)]
    fn observe_window(
        &self,
        marker: &'static str,
        progress: &TargetProgress,
        queue: novarocks_execution_types::SplitProgress,
        decision: Option<&crate::query_execution::split_assignment::WindowDecision>,
    ) {
        if let Some((control, response_bytes)) = self.observation.get() {
            control.split_window(marker, progress, queue, decision, *response_bytes);
        }
    }

    fn begin(
        &self,
        execution: QueryExecutionId,
        target: &AssignmentTarget,
        request: &TaskSplitAssignment,
    ) -> Result<TaskUpdateTicket, TaskUpdateTransportError> {
        if execution != self.execution || request.task_key() != target.task_key {
            return Err(TaskUpdateTransportError::fatal(
                "split delivery does not match the execution and target",
            ));
        }
        let task = self.tasks.get(&target.task_key).copied().ok_or_else(|| {
            TaskUpdateTransportError::fatal("fragment instance is not a task of this attempt")
        })?;
        let assignment = freeze(request).map_err(TaskUpdateTransportError::fatal)?;
        let mut state = self.state.lock().expect("split deliveries");
        if state.closed {
            return Err(TaskUpdateTransportError::closed(
                "split assignment is closed",
            ));
        }
        if let Some(id) = state.by_task.get(&task) {
            let held = &state.flights[id].delivery.assignment;
            if held.node() != assignment.node()
                || held.offer() != assignment.offer()
                || held.payload().fingerprint() != assignment.payload().fingerprint()
            {
                return Err(TaskUpdateTransportError::fatal(format!(
                    "task {} already has a different split assignment in flight",
                    task.task_id()
                )));
            }
            return Ok(TaskUpdateTicket(id.0.get()));
        }
        state.next = state
            .next
            .checked_add(1)
            .ok_or_else(|| TaskUpdateTransportError::fatal("split delivery identity exhausted"))?;
        let id = SplitDeliveryRef(NonZeroU64::new(state.next).expect("positive split identity"));
        let delivery = Arc::new(Delivery {
            pump: self.pump,
            id,
            task,
            assignment,
            payload: OnceLock::new(),
        });
        state.flights.insert(
            id,
            Flight {
                delivery: delivery.clone(),
                operation: None,
                outcome: None,
            },
        );
        state.by_task.insert(task, id);
        drop(state);
        self.emit(SplitEvent::Update(SplitUpdate(delivery)));
        Ok(TaskUpdateTicket(id.0.get()))
    }

    fn poll(
        &self,
        ticket: TaskUpdateTicket,
        stop: &SplitAssignmentStop,
    ) -> Option<Result<TaskUpdateOutcome, TaskUpdateTransportError>> {
        let mut state = self.state.lock().expect("split deliveries");
        if state.closed || stop.is_stopped() {
            return Some(Err(TaskUpdateTransportError::closed(
                "split assignment stopped while a task update was outstanding",
            )));
        }
        let Some(id) = NonZeroU64::new(ticket.0).map(SplitDeliveryRef) else {
            return Some(Err(TaskUpdateTransportError::fatal(
                "split delivery token is zero",
            )));
        };
        let Some(flight) = state.flights.get_mut(&id) else {
            return Some(Err(TaskUpdateTransportError::fatal(format!(
                "split delivery {} is not live",
                ticket.0
            ))));
        };
        let outcome = match flight.outcome.take()? {
            // The attempt owns the retry of the unchanged operation.
            SplitDeliverySettlement::Unknown(_) => return None,
            SplitDeliverySettlement::Accepted(node) => Ok(TaskUpdateOutcome::Accepted(node)),
            SplitDeliverySettlement::Rejected { reason, detail } => {
                Ok(TaskUpdateOutcome::Rejected { reason, detail })
            }
            SplitDeliverySettlement::DestinationFinished(detail) => {
                Ok(TaskUpdateOutcome::DestinationFinished { detail })
            }
            SplitDeliverySettlement::Local(detail) => Err(TaskUpdateTransportError::fatal(detail)),
        };
        let flight = state.flights.remove(&id).expect("settled delivery");
        state.by_task.remove(&flight.delivery.task);
        drop(state);
        let payload = *flight
            .delivery
            .payload
            .get()
            .expect("settled delivery has a payload");
        self.emit(SplitEvent::Retire(payload));
        Some(outcome)
    }
}

fn freeze(request: &TaskSplitAssignment) -> Result<SplitAssignmentIntent, String> {
    let assignment = request.assignment();
    let node = PlanNodeId::new(assignment.plan_node_id())
        .map_err(|error| format!("plan node {}: {error}", assignment.plan_node_id()))?;
    let proto = assignment.to_proto();
    let offer = split_offer(&proto, FieldPath::root("split_assignment"))
        .map_err(|error| error.to_string())?;
    Ok(SplitAssignmentIntent::new(
        node,
        offer,
        wire_split_assignment(proto),
    ))
}
