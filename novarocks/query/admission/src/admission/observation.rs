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

//! Development-only admission evidence. Freeze decisions under the queue
//! lock, then report them only when the original execution has a target.
//! History retains no observer. Running entries retain no statement owner.

use super::{Group, GroupId, Queue, RequestId};
use crate::{StatementAdmission, StatementPlace, Usage};
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;

pub(in crate::admission) type Observer = Arc<OnceLock<Box<dyn Fn(&QuotaEvent) + Send + Sync>>>;

#[derive(Clone, Debug)]
pub struct QuotaEvent {
    pub request_id: u128,
    pub sequence: u128,
    pub at: Instant,
    /// Monotonic time relative to the start of this queue.
    pub at_ns: u128,
    /// Last committed whole-second recovery boundary relative to the same origin.
    pub boundary_seconds: u64,
    pub kind: QuotaEventKind,
    /// Root first. The path itself remains on the protected admission record.
    pub groups: Vec<QuotaGroup>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuotaEventKind {
    Queued,
    Granted,
    Applied(QuotaSample),
    Returned(QuotaSample),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuotaSample {
    pub read: Usage,
    pub previous: Usage,
    pub delta: Usage,
}

pub(super) struct ObservedSample {
    observer: Observer,
    id: RequestId,
    target: GroupId,
    read: Usage,
    previous: Usage,
}

impl ObservedSample {
    pub(super) fn record(
        self,
        queue: &mut Queue,
        pending: &mut crate::admission::Notifications,
        applied: Usage,
        at: Instant,
        kind: fn(QuotaSample) -> QuotaEventKind,
    ) {
        // Report the actual change to the two watermarks, including when a
        // racing read was older in one dimension.
        let sample = QuotaSample {
            read: self.read,
            previous: self.previous,
            delta: Usage {
                cpu_ms: applied.cpu_ms - self.previous.cpu_ms,
                physical_bytes: applied.physical_bytes - self.previous.physical_bytes,
            },
        };
        let event = queue.quota_event(self.id, self.target, at, kind(sample));
        pending.quotas.push((self.observer, event));
    }
}

#[derive(Clone, Copy, Debug)]
pub struct QuotaGroup {
    pub running: u32,
    pub queued: u32,
    pub hard_concurrency: u32,
    pub effective_concurrency: u32,
    pub cpu_blocked: bool,
    pub scan_blocked: bool,
    pub concurrency_full: bool,
    pub spent_cpu_ms: i64,
    pub spent_bytes: i64,
    pub soft_cpu_ms: Option<u64>,
    pub hard_cpu_ms: Option<u64>,
    pub hard_bytes: Option<u64>,
    pub cpu_rate: Option<i64>,
    pub scan_rate: Option<i64>,
}

impl From<&Group> for QuotaGroup {
    fn from(group: &Group) -> Self {
        let limits = group.restrictions();
        let quotas = group.quotas;
        Self {
            running: group.usage.running,
            queued: group.queued,
            hard_concurrency: limits.hard_concurrency,
            effective_concurrency: limits.effective_concurrency,
            cpu_blocked: limits.cpu_blocked,
            scan_blocked: limits.scan_blocked,
            concurrency_full: limits.concurrency_full,
            spent_cpu_ms: group.spent.cpu_ms,
            spent_bytes: group.spent.physical_bytes,
            soft_cpu_ms: quotas.cpu.map(|cpu| cpu.soft_ms),
            hard_cpu_ms: quotas.cpu.map(|cpu| cpu.hard_ms),
            hard_bytes: quotas.scan.map(|scan| scan.hard_bytes),
            cpu_rate: quotas.cpu.map(|cpu| cpu.per_second),
            scan_rate: quotas.scan.map(|scan| scan.per_second),
        }
    }
}

impl Queue {
    pub(super) fn observe_sample(&self, id: RequestId, read: Usage) -> Option<ObservedSample> {
        let running = self.running.get(&id)?;
        running.observer.get()?;
        Some(ObservedSample {
            observer: running.observer.clone(),
            id,
            target: running.target,
            read,
            previous: running.applied,
        })
    }

    fn quota_event(
        &mut self,
        id: RequestId,
        target: GroupId,
        at: Instant,
        kind: QuotaEventKind,
    ) -> QuotaEvent {
        let mut cursor = Some(target);
        let mut groups = Vec::new();
        while let Some(group) = cursor {
            let group = &self.groups[group.0];
            groups.push(QuotaGroup::from(group));
            cursor = group.parent;
        }
        groups.reverse();
        self.event_sequence += 1;
        QuotaEvent {
            request_id: id.0,
            sequence: self.event_sequence,
            at,
            at_ns: at.duration_since(self.boundary.origin).as_nanos(),
            boundary_seconds: self
                .boundary
                .last
                .duration_since(self.boundary.origin)
                .as_secs(),
            kind,
            groups,
        }
    }

    pub(in crate::admission) fn record_enqueue(
        &mut self,
        id: RequestId,
        target: GroupId,
        at: Instant,
        history: &StatementAdmission,
    ) {
        history
            .events
            .quota_queued
            .set(self.quota_event(id, target, at, QuotaEventKind::Queued))
            .expect("one enqueue");
    }

    pub(super) fn record_grant(
        &mut self,
        id: RequestId,
        target: GroupId,
        at: Instant,
        history: &StatementAdmission,
    ) {
        history
            .events
            .quota_granted
            .set(self.quota_event(id, target, at, QuotaEventKind::Granted))
            .expect("one grant");
    }
}

impl StatementAdmission {
    /// Includes this waiter and the restrictions that blocked direct admission.
    pub fn quota_queued(&self) -> Option<&QuotaEvent> {
        self.events.quota_queued.get()
    }

    /// The actual decision time and the capacity just before taking the place.
    pub fn quota_granted(&self) -> Option<&QuotaEvent> {
        self.events.quota_granted.get()
    }
}

impl StatementPlace {
    /// The first execution binds after grant. Later executions cannot replay
    /// the decisions again. Concurrent delivery is ordered by event sequence.
    pub fn observe_quotas(&self, report: impl Fn(&QuotaEvent) + Send + Sync + 'static) {
        let history = &self.request.observation;
        let Some(grant) = history.quota_granted() else {
            return;
        };
        let slot = &self.request.quota_observer;
        if slot.set(Box::new(report)).is_ok() {
            let observer = slot.get().expect("bound quota observer");
            if let Some(queued) = history.quota_queued() {
                observer(queued);
            }
            observer(grant);
        }
    }
}
