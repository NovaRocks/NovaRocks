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
use crate::remote_operation::Replay;
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum TaskSlot {
    Create,
    Update,
    Withdraw,
    Cancel,
}

impl TaskSlot {
    pub(crate) fn kind(self) -> OperationKind {
        match self {
            Self::Create => OperationKind::CreateTask,
            Self::Update | Self::Withdraw => OperationKind::UpdateTask,
            Self::Cancel => OperationKind::CancelTask,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum OperationKey {
    Header(NodeExecutionRef),
    Close(NodeExecutionRef),
    Task(TaskIdentity, TaskSlot),
}

impl OperationKey {
    pub(crate) fn of(op: &OperationIntent) -> Result<Self, TaskExecutionError> {
        Ok(match op {
            OperationIntent::CreationHeader { node_execution, .. } => Self::Header(*node_execution),
            OperationIntent::ReleaseNodeExecution(r) => Self::Close(r.node_execution()),
            OperationIntent::AbortNodeExecution(r) => Self::Close(r.node_execution()),
            OperationIntent::CreateTask { identity, .. } => Self::Task(*identity, TaskSlot::Create),
            OperationIntent::UpdateTask { identity, .. } => Self::Task(
                *identity,
                if op.requires_control_progress() {
                    TaskSlot::Withdraw
                } else {
                    TaskSlot::Update
                },
            ),
            OperationIntent::CancelTask(r) => Self::Task(r.identity(), TaskSlot::Cancel),
            OperationIntent::AdvanceNodeExecutionDomain { .. } => {
                return Err(TaskExecutionError::UnknownOperation);
            }
        })
    }
}

#[derive(Debug)]
struct SendMembers {
    pending: BTreeMap<TaskOperationId, OperationKey>,
    early_abort_header_rejected: bool,
}

type Alarm = (Time, TaskOperationId, OperationKey);

#[derive(Debug)]
pub(crate) struct Dispatch {
    caps: OperationWaitCaps,
    budget: Duration,
    retry: TaskUpdateRetryPolicy,
    statement: Option<Time>,
    deadlines: BTreeSet<Alarm>,
    retries: BTreeSet<Alarm>,
    sends: BTreeMap<AttemptActionId, SendMembers>,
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
            deadlines: BTreeSet::new(),
            retries: BTreeSet::new(),
            sends: BTreeMap::new(),
        }
    }

    pub(crate) fn next_deadline(&self) -> Option<Time> {
        self.deadlines
            .first()
            .into_iter()
            .chain(self.retries.first())
            .map(|x| x.0)
            .min()
    }

    pub(crate) fn batch(
        &mut self,
        now: Time,
        generation: AttemptActionId,
        operations: Vec<OperationIntent>,
        cleanup: Option<Time>,
        mut dispatch: impl FnMut(OperationKey, Replay) -> Result<Time, TaskExecutionError>,
    ) -> Result<DispatchBatch, TaskExecutionError> {
        let first = operations
            .first()
            .ok_or(TaskExecutionError::UnknownOperation)?;
        let backend = first.worker_process_id();
        let lane = first.lane();
        let control_progress = first.requires_control_progress();
        let end = now.saturating_add(self.budget);
        let end = cleanup.unwrap_or_else(|| self.statement.map_or(end, |v| v.min(end)));
        let mut deadline = end;
        let mut items = BTreeMap::new();
        for op in &operations {
            let id = op.operation_id();
            let key = OperationKey::of(op)?;
            if op.worker_process_id() != backend
                || op.lane() != lane
                || op.requires_control_progress() != control_progress
                || items.insert(id, key).is_some()
            {
                return Err(TaskExecutionError::UnknownOperation);
            }
            if self
                .caps
                .remaining(op.kind(), end.saturating_duration_since(now))
                .is_none()
            {
                return Err(TaskExecutionError::OperationDeadlineExpired {
                    operation_id: id,
                    kind: op.kind(),
                    waited: Duration::ZERO,
                });
            }
        }
        for op in &operations {
            let id = op.operation_id();
            let key = items[&id];
            let replay = Replay::new(now, end, self.retry);
            let until = dispatch(key, replay)?;
            self.deadlines.insert((until, id, key));
            deadline = deadline.min(until);
        }
        let operations = operations
            .into_iter()
            .map(|op| {
                let mut remaining = deadline.saturating_duration_since(now);
                if let OperationIntent::UpdateTask { domain, .. } = &op
                    && matches!(
                        domain.as_ref(),
                        crate::effect::TaskDomainIntent::SplitAssignment { .. }
                    )
                {
                    remaining = remaining.min(self.retry.rpc_timeout());
                }
                let wait = self
                    .caps
                    .remaining(op.kind(), remaining)
                    .expect("positive remaining budget");
                op.with_max_wait(wait)
            })
            .collect();
        self.sends.insert(
            generation,
            SendMembers {
                pending: items,
                early_abort_header_rejected: false,
            },
        );
        Ok(DispatchBatch {
            backend,
            lane,
            control_progress,
            operations,
            deadline,
        })
    }

    // Withdrawal addresses a send, never a replay with the same operation IDs.
    pub(crate) fn members(&self, send: AttemptActionId) -> Vec<TaskOperationId> {
        self.sends
            .get(&send)
            .into_iter()
            .flat_map(|items| items.pending.keys().copied())
            .collect()
    }
    pub(crate) fn withdrawable(&self) -> impl Iterator<Item = AttemptActionId> + '_ {
        self.sends
            .iter()
            .filter(|(_, items)| {
                items
                    .pending
                    .values()
                    .any(|key| !matches!(key, OperationKey::Close(_)))
            })
            .map(|(&id, _)| id)
    }
    pub(crate) fn take(
        &mut self,
        send: AttemptActionId,
        id: TaskOperationId,
    ) -> Option<(OperationKey, bool)> {
        let items = self.sends.get_mut(&send)?;
        let key = items.pending.remove(&id)?;
        let expected = items.early_abort_header_rejected;
        if items.pending.is_empty() {
            self.sends.remove(&send);
        }
        Some((key, expected))
    }

    pub(crate) fn reject_header_after_abort(&mut self, send: AttemptActionId) {
        if let Some(items) = self.sends.get_mut(&send) {
            items.early_abort_header_rejected = true;
        }
    }

    // Header membership cannot be decided until every item in this send
    // has reported. The original deadline stays armed while we wait.
    pub(crate) fn header_retry(
        &mut self,
        send: AttemptActionId,
        node: NodeExecutionRef,
        id: TaskOperationId,
        state: &mut crate::remote_operation::SendState,
        reported_at: Option<Time>,
    ) {
        let Some(timer) = &mut state.replay else {
            return;
        };
        if let Some(now) = reported_at {
            timer.backoff(now, self.retry);
        }
        if !self.sends.contains_key(&send)
            && let Some(at) = timer.retry_at
        {
            self.retries.insert((at, id, OperationKey::Header(node)));
        }
    }

    pub(crate) fn backoff(
        &mut self,
        now: Time,
        id: TaskOperationId,
        key: OperationKey,
        replay: &mut Replay,
    ) {
        let at = replay.backoff(now, self.retry);
        self.retries.insert((at, id, key));
    }

    pub(crate) fn retry_due(&mut self, now: Time) -> Option<(TaskOperationId, OperationKey)> {
        let &(at, id, key) = self.retries.first()?;
        if at > now {
            return None;
        }
        self.retries.pop_first();
        Some((id, key))
    }

    pub(crate) fn expired(&self, now: Time) -> Option<(TaskOperationId, OperationKey)> {
        let &(at, id, key) = self.deadlines.first()?;
        (at <= now).then_some((id, key))
    }

    pub(crate) fn retire(&mut self, id: TaskOperationId, key: OperationKey, replay: Replay) {
        self.deadlines.remove(&(replay.deadline, id, key));
        if let Some(at) = replay.retry_at {
            self.retries.remove(&(at, id, key));
        }
    }

    pub(crate) fn shorten(
        &mut self,
        id: TaskOperationId,
        key: OperationKey,
        timer: &mut Replay,
        end: Time,
    ) {
        if end >= timer.deadline {
            return;
        }
        self.deadlines.remove(&(timer.deadline, id, key));
        timer.deadline = end;
        self.deadlines.insert((end, id, key));
        if let Some(at) = timer.retry_at
            && at >= end
        {
            self.retries.remove(&(at, id, key));
            timer.retry_at = None;
        }
    }
}
#[cfg(test)]
mod tests;
