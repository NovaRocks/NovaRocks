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

use super::{GroupId, Queue, RequestId};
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

use super::statistics::QuotaGroup;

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

pub(in crate::admission) type MemoryObserver = Arc<dyn Fn(&MemoryEvent) + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryEventKind {
    Queued,
    Applied,
    Granted,
    Withdrawn,
    Returned,
}

#[derive(Debug)]
pub struct MemoryEvent {
    pub request_id: u128,
    pub sequence: u128,
    pub kind: MemoryEventKind,
    pub path: crate::AdmissionPath,
}

impl StatementPlace {
    /// Bind to the original request before submission, including statements
    /// which will never have a backend execution.
    pub fn observe_memory(&self, report: impl Fn(&MemoryEvent) + Send + Sync + 'static) {
        self.request
            .memory_observer
            .get_or_init(|| Arc::new(report));
    }
}

impl Queue {
    pub(in crate::admission) fn record_position(
        &mut self,
        id: RequestId,
        request: &super::Request,
        kind: MemoryEventKind,
        pending: &mut crate::admission::Notifications,
    ) {
        let Some(observer) = request.memory_observer.get() else {
            return;
        };
        let target = if kind == MemoryEventKind::Queued {
            self.waiting[&id].target
        } else {
            self.running[&id].target
        };
        self.observed.insert(id, (target, observer.clone()));
        self.record_memory(id, kind, pending);
    }

    pub(in crate::admission) fn record_departure(
        &mut self,
        id: RequestId,
        kind: MemoryEventKind,
        pending: &mut crate::admission::Notifications,
    ) {
        self.record_memory(id, kind, pending);
        self.observed.remove(&id);
    }

    pub(super) fn record_application(&mut self, pending: &mut crate::admission::Notifications) {
        for id in self.observed.keys().copied().collect::<Vec<_>>() {
            self.record_memory(id, MemoryEventKind::Applied, pending);
        }
    }

    fn record_memory(
        &mut self,
        id: RequestId,
        kind: MemoryEventKind,
        pending: &mut crate::admission::Notifications,
    ) {
        let Some((target, observer)) = self.observed.get(&id) else {
            return;
        };
        self.event_sequence += 1;
        pending.memory.push((
            observer.clone(),
            MemoryEvent {
                request_id: id.0,
                sequence: self.event_sequence,
                kind,
                path: self.path_stats(*target, None),
            },
        ));
    }
}
