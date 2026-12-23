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

//! Serialize handoff with the deadline barrier. Only settlement merges closure facts.

use super::CleanupRequest;
use crate::task_execution::intent::{AckPayload, OperationAcknowledgement};
use novarocks_attempt::{
    operation::{CoordinatorAction, coordinator_action},
    port_projection::{AbortReceiptFact, worker_closure},
};
use novarocks_coordination_types::{
    AttemptActionId, MonotonicClock, MonotonicInstant, logical_port::WorkerClosure,
};
use novarocks_execution_types::{NodeExecutionRef, OperationKind, TaskOperationId};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::task_execution) enum Disposition {
    Unlaunched,
    Retry,
    Confirmed(WorkerClosure),
    Unconfirmed,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::task_execution) struct Delivery {
    pub(in crate::task_execution) at: MonotonicInstant,
    timely: bool,
}

struct State {
    deadline: MonotonicInstant,
    confirmed: Option<WorkerClosure>,
    pending: BTreeMap<AttemptActionId, Option<MonotonicInstant>>,
    latest: Option<(AttemptActionId, Disposition)>,
    abort_receipts: BTreeMap<AttemptActionId, OperationAcknowledgement>,
    collected: bool,
}

pub(in crate::task_execution) struct CloseRecord {
    pub(super) node: NodeExecutionRef,
    pub(super) clock: Arc<dyn MonotonicClock>,
    state: Mutex<State>,
    pub(super) changed: Notify,
}

impl CloseRecord {
    pub(super) fn new(
        node: NodeExecutionRef,
        deadline: MonotonicInstant,
        clock: Arc<dyn MonotonicClock>,
    ) -> Self {
        Self {
            node,
            clock,
            state: Mutex::new(State {
                deadline,
                confirmed: None,
                pending: BTreeMap::new(),
                latest: None,
                abort_receipts: BTreeMap::new(),
                collected: false,
            }),
            changed: Notify::new(),
        }
    }

    pub(super) fn shorten(&self, end: MonotonicInstant) {
        let mut state = self.state.lock().unwrap();
        if end < state.deadline {
            state.deadline = end;
            state.collected = false;
            drop(state);
            self.changed.notify_one();
        }
    }

    pub(in crate::task_execution) fn deadline(&self) -> MonotonicInstant {
        self.state.lock().unwrap().deadline
    }

    pub(super) fn confirmed(&self) -> Option<WorkerClosure> {
        self.state.lock().unwrap().confirmed
    }

    pub(super) fn register(&self, generation: AttemptActionId) {
        let mut state = self.state.lock().unwrap();
        assert!(state.pending.insert(generation, None).is_none());
    }

    /// The callback only enqueues. It must never re-enter the node or run
    /// the consumer. A deadline barrier therefore observes every earlier offer.
    pub(in crate::task_execution) fn publish(
        &self,
        generation: AttemptActionId,
        enqueue: impl FnOnce(Delivery),
    ) {
        let mut state = self.state.lock().unwrap();
        let at = self.clock.now();
        let timely = at < state.deadline;
        let slot = state
            .pending
            .get_mut(&generation)
            .expect("registered closure generation");
        *slot = Some(at);
        enqueue(Delivery { at, timely });
    }

    pub(super) fn collect_due(&self, now: MonotonicInstant) -> bool {
        let mut state = self.state.lock().unwrap();
        if now < state.deadline || state.confirmed.is_some() || state.collected {
            return false;
        }
        state.collected = true;
        true
    }

    /// Consume one physical generation. A late response retires its send
    /// without conferring either confirmation or another retry.
    pub(in crate::task_execution) fn settle(
        &self,
        generation: AttemptActionId,
        delivery: Option<Delivery>,
        disposition: Disposition,
        ack: Option<&OperationAcknowledgement>,
    ) -> bool {
        let mut state = self.state.lock().unwrap();
        state
            .pending
            .remove(&generation)
            .expect("unsettled closure generation");
        let timely = match delivery {
            Some(offer) => offer.timely && offer.at < state.deadline,
            None => self.clock.now() < state.deadline,
        };
        let disposition = if timely {
            disposition
        } else {
            Disposition::Unconfirmed
        };
        if timely
            && let Some(ack) = ack
            && ack.kind() == OperationKind::AbortNodeExecution
            && ack.worker_outcome().is_some()
        {
            state.abort_receipts.insert(generation, ack.clone());
        }
        if let Disposition::Confirmed(next) = disposition {
            match state.confirmed {
                Some(old) if old.abort_cause() != next.abort_cause() => {
                    tracing::error!(node=?self.node, ?old, ?next, "Conflicting Worker closure receipts");
                }
                Some(WorkerClosure::Gone(_)) => {}
                Some(WorkerClosure::TerminalRetained(_))
                    if !matches!(next, WorkerClosure::Gone(_)) => {}
                _ => state.confirmed = Some(next),
            }
        }
        if state
            .latest
            .is_none_or(|(previous, _)| generation > previous)
        {
            state.latest = Some((generation, disposition));
        }
        drop(state);
        self.changed.notify_one();
        timely
    }

    pub(super) fn abort_receipt(
        &self,
        operation: TaskOperationId,
        generation: AttemptActionId,
    ) -> Option<AbortReceiptFact> {
        let state = self.state.lock().unwrap();
        let ack = state.abort_receipts.get(&generation)?;
        (operation == ack.operation_id()).then_some(AbortReceiptFact {
            generation,
            operation_id: operation,
            kind: ack.kind(),
            outcome: ack.worker_outcome()?,
            receipt: match ack.payload() {
                AckPayload::NodeExecution(receipt) => Some(receipt.clone()),
                _ => None,
            },
        })
    }

    /// An offer already in the execution queue can still prove closure at D.
    /// Let the supervisor finish applying it before reporting a missing ACK.
    pub(super) fn decision(&self) -> (MonotonicInstant, MonotonicInstant, Option<Disposition>) {
        let state = self.state.lock().unwrap();
        let end = state.deadline;
        let now = self.clock.now();
        let decision = if let Some(closure) = state.confirmed {
            Some(Disposition::Confirmed(closure))
        } else if now >= end {
            (!state.pending.values().flatten().any(|at| *at < end))
                .then_some(Disposition::Unconfirmed)
        } else if state.pending.is_empty() {
            Some(
                state
                    .latest
                    .map_or(Disposition::Unlaunched, |(_, result)| result),
            )
        } else {
            None
        };
        (now, end, decision)
    }
}

pub(in crate::task_execution) fn disposition(
    request: CleanupRequest,
    ack: &OperationAcknowledgement,
    violation: bool,
) -> Disposition {
    if violation
        || request.envelope().operation_id() != ack.operation_id()
        || request.envelope().kind() != ack.kind()
    {
        return Disposition::Unconfirmed;
    }
    if let (Some(outcome), AckPayload::NodeExecution(receipt)) =
        (ack.worker_outcome(), ack.payload())
        && let Ok(closure) = worker_closure(ack.kind(), request.node_execution(), outcome, receipt)
    {
        return Disposition::Confirmed(closure);
    }
    if coordinator_action(ack.kind(), ack.dispatch_result()) == CoordinatorAction::RetryExactRequest
    {
        return Disposition::Retry;
    }
    Disposition::Unconfirmed
}
