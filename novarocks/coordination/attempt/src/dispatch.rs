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

//! Exact message geometry and original operation-local timers.
use crate::{
    config::{FrozenTransportLimits, TaskUpdateRetryPolicy},
    effect::{DispatchBatch, OperationIntent},
    error::{CapacityBound, TaskExecutionError},
    start::OperationSize,
};
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant as Time};
use novarocks_execution_types::{OperationKind, OperationWaitCaps, TaskOperationId};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

#[derive(Debug, Clone, Copy)]
pub(crate) struct Geometry {
    size: OperationSize,
    limit: OperationSize,
}
/// Pure size calculation supplied at composition. It can borrow the passive
/// request only for the duration of this call and cannot capture a host.
pub type TaskPricing = fn(TaskOperationFields<'_>) -> Result<OperationSize, TaskExecutionError>;
pub enum TaskOperationFields<'a> {
    Update {
        identity: novarocks_execution_types::TaskIdentity,
        wait: novarocks_execution_types::MaxWait,
        domain: &'a crate::effect::TaskDomainIntent,
    },
    Cancel(novarocks_execution_types::CancelTask),
}

#[derive(Clone, Copy)]
pub(crate) struct TaskBatchLimits {
    pub limits: FrozenTransportLimits,
    pub price: TaskPricing,
}
impl Geometry {
    pub(crate) fn for_lane(
        limits: FrozenTransportLimits,
        lane: crate::config::DispatchLane,
    ) -> Self {
        if lane == crate::config::DispatchLane::Ordinary {
            return Self::ordinary(limits);
        }
        Self {
            size: OperationSize {
                request: limits.control_response_limit_field_bytes,
                reply: 0,
            },
            limit: OperationSize {
                request: limits.control_request_max_bytes,
                reply: limits.control_response_max_bytes,
            },
        }
    }

    pub(crate) fn ordinary(limits: FrozenTransportLimits) -> Self {
        Self {
            size: OperationSize {
                request: limits.ordinary_response_limit_field_bytes,
                reply: 0,
            },
            limit: OperationSize {
                request: limits.ordinary_request_max_bytes,
                reply: limits.ordinary_response_max_bytes,
            },
        }
    }
    pub(crate) fn add(&mut self, cost: OperationSize) -> Result<(), TaskExecutionError> {
        let request = self.size.request.saturating_add(cost.request);
        let reply = self.size.reply.saturating_add(cost.reply);
        for (actual, limit) in [(request, self.limit.request), (reply, self.limit.reply)] {
            if actual > limit {
                return Err(CapacityBound::OperationBytes { actual, limit }.into());
            }
        }
        self.size = OperationSize { request, reply };
        Ok(())
    }
}
#[derive(Debug)]
pub(crate) struct Flight {
    pub generation: AttemptActionId,
    pub operation: OperationIntent,
}
#[derive(Debug)]
struct Progress {
    start: Time,
    deadline: Time,
    backoff: Duration,
    retry: Option<Time>,
    kind: OperationKind,
}
#[derive(Debug)]
pub(crate) struct Dispatch {
    caps: OperationWaitCaps,
    budget: Duration,
    retry: TaskUpdateRetryPolicy,
    statement: Option<Time>,
    progress: BTreeMap<TaskOperationId, Progress>,
    deadlines: BTreeSet<(Time, TaskOperationId)>,
    retries: BTreeSet<(Time, TaskOperationId)>,
    pub(crate) active: BTreeMap<TaskOperationId, Flight>,
    batches: BTreeMap<AttemptActionId, BTreeSet<TaskOperationId>>,
    late: BTreeMap<(AttemptActionId, TaskOperationId), OperationIntent>,
}
impl Dispatch {
    pub(crate) fn new(
        caps: OperationWaitCaps,
        budget: Duration,
        retry: TaskUpdateRetryPolicy,
        statement: Option<Time>,
    ) -> Self {
        Self {
            caps,
            budget,
            retry,
            statement,
            progress: BTreeMap::new(),
            deadlines: BTreeSet::new(),
            retries: BTreeSet::new(),
            active: BTreeMap::new(),
            batches: BTreeMap::new(),
            late: BTreeMap::new(),
        }
    }
    pub(crate) fn remaining(&self, id: TaskOperationId, now: Time) -> Option<Duration> {
        self.progress
            .get(&id)
            .map(|p| p.deadline.saturating_duration_since(now))
    }
    pub(crate) fn next_deadline(&self) -> Option<Time> {
        self.deadlines
            .first()
            .into_iter()
            .chain(self.retries.first())
            .map(|x| x.0)
            .min()
    }
    pub(crate) fn begin(
        &mut self,
        now: Time,
        id: TaskOperationId,
        kind: OperationKind,
        cleanup: Option<Time>,
    ) -> Time {
        self.progress
            .entry(id)
            .or_insert_with(|| {
                let end = now.saturating_add(self.budget);
                let deadline =
                    cleanup.unwrap_or_else(|| self.statement.map_or(end, |v| v.min(end)));
                self.deadlines.insert((deadline, id));
                Progress {
                    start: now,
                    kind,
                    deadline,
                    retry: None,
                    backoff: self.retry.initial_backoff(),
                }
            })
            .deadline
    }
    pub(crate) fn batch(
        &mut self,
        now: Time,
        generation: AttemptActionId,
        operations: Vec<OperationIntent>,
        cleanup: Option<Time>,
    ) -> Result<DispatchBatch, TaskExecutionError> {
        let first = operations
            .first()
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let backend = first.worker_process_id();
        let lane = first.lane();
        let control_progress = first.requires_control_progress();
        let mut deadline = None;
        let mut items = BTreeSet::new();
        for op in &operations {
            let id = op.operation_id();
            if self.active.contains_key(&id)
                || op.worker_process_id() != backend
                || op.lane() != lane
                || op.requires_control_progress() != control_progress
                || !items.insert(id)
            {
                return Err(TaskExecutionError::UnknownOperation);
            }
            let end = self.begin(now, id, op.kind(), cleanup);
            if self
                .caps
                .remaining(op.kind(), end.saturating_duration_since(now))
                .is_none()
            {
                return Err(self.expiry_error(now, id));
            }
            deadline = Some(deadline.map_or(end, |v: Time| v.min(end)));
        }
        let deadline = deadline.expect("nonempty batch");
        let operations = operations
            .into_iter()
            .map(|operation| {
                let id = operation.operation_id();
                let remaining = deadline.saturating_duration_since(now);
                let remaining = match &operation {
                    OperationIntent::UpdateTask { domain, .. }
                        if matches!(
                            domain.as_ref(),
                            crate::effect::TaskDomainIntent::SplitAssignment { .. }
                        ) =>
                    {
                        remaining.min(self.retry.rpc_timeout())
                    }
                    _ => remaining,
                };
                let wait = self
                    .caps
                    .remaining(operation.kind(), remaining)
                    .expect("positive remaining budget");
                let operation = operation.with_max_wait(wait);
                self.active.insert(
                    id,
                    Flight {
                        generation,
                        operation: operation.clone(),
                    },
                );
                operation
            })
            .collect();
        self.batches.insert(generation, items);
        Ok(DispatchBatch {
            backend,
            lane,
            control_progress,
            operations,
            deadline,
        })
    }
    pub(crate) fn members(&self, send: AttemptActionId) -> Vec<TaskOperationId> {
        self.batches
            .get(&send)
            .map(|items| items.iter().copied().collect())
            .unwrap_or_default()
    }
    pub(crate) fn withdrawable(&self) -> impl Iterator<Item = AttemptActionId> + '_ {
        self.batches
            .iter()
            .filter(|(_, items)| {
                items.iter().any(|id| {
                    !matches!(
                        self.active[id].operation.kind(),
                        OperationKind::ReleaseNodeExecution | OperationKind::AbortNodeExecution
                    )
                })
            })
            .map(|(&send, _)| send)
    }
    pub(crate) fn take(&mut self, send: AttemptActionId, id: TaskOperationId) -> Option<Flight> {
        if self.active.get(&id)?.generation != send {
            return None;
        }
        let members = self.batches.get_mut(&send)?;
        members.remove(&id);
        if members.is_empty() {
            self.batches.remove(&send);
        }
        self.active.remove(&id)
    }
    pub(crate) fn late(
        &mut self,
        send: AttemptActionId,
        id: TaskOperationId,
    ) -> Option<OperationIntent> {
        self.late.remove(&(send, id))
    }
    pub(crate) fn remember_unknown(&mut self, flight: Flight) {
        self.late.insert(
            (flight.generation, flight.operation.operation_id()),
            flight.operation,
        );
    }
    pub(crate) fn backoff(&mut self, now: Time, flight: Flight, unknown: bool) {
        let id = flight.operation.operation_id();
        let Some(p) = self.progress.get_mut(&id) else {
            return;
        };
        if unknown {
            self.late.insert((flight.generation, id), flight.operation);
        }
        let due = now.saturating_add(p.backoff).min(p.deadline);
        p.backoff = p.backoff.saturating_mul(2).min(self.retry.max_backoff());
        p.retry = Some(due);
        self.retries.insert((due, id));
    }
    pub(crate) fn retry_due(&mut self, now: Time) -> Option<TaskOperationId> {
        let &(at, id) = self.retries.first()?;
        if at > now {
            return None;
        }
        self.retries.pop_first();
        self.progress.get_mut(&id).expect("active retry").retry = None;
        Some(id)
    }
    pub(crate) fn finish(&mut self, id: TaskOperationId) {
        if let Some(p) = self.progress.remove(&id) {
            self.deadlines.remove(&(p.deadline, id));
            if let Some(at) = p.retry {
                self.retries.remove(&(at, id));
            }
        }
    }
    pub(crate) fn stop_business(&mut self) {
        let ordinary = self
            .progress
            .iter()
            .filter_map(|(&id, p)| {
                (!matches!(
                    p.kind,
                    OperationKind::AbortNodeExecution | OperationKind::ReleaseNodeExecution
                ))
                .then_some(id)
            })
            .collect::<Vec<_>>();
        for id in ordinary {
            self.finish(id);
        }
    }
    pub(crate) fn expire(&mut self, now: Time) -> Option<(TaskOperationId, TaskExecutionError)> {
        let &(at, id) = self.deadlines.first()?;
        if at > now {
            return None;
        }
        let err = self.expiry_error(now, id);
        self.finish(id);
        Some((id, err))
    }
    fn expiry_error(&self, now: Time, id: TaskOperationId) -> TaskExecutionError {
        let p = &self.progress[&id];
        TaskExecutionError::OperationDeadlineExpired {
            operation_id: id,
            kind: p.kind,
            waited: now.saturating_duration_since(p.start),
        }
    }
}
#[cfg(test)]
mod tests;
