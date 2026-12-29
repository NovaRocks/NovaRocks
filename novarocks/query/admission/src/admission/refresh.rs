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

//! One serial FE refresh publishes recovery and usage in separate updates.
//! Reads between updates may race a return, never a new owner of the same ID.
use super::{GroupId, Queue, RequestId, Usage, UsageSource, statistics::AdvanceSource};
use crate::{QueryAdmission, admission::uniform_draw};
use std::{collections::BTreeSet, sync::Arc, time::Duration};
use tokio::time::Instant;

pub(super) struct Boundary {
    pub(super) last: Instant,
    #[cfg(any(test, novarocks_dev_controls))]
    pub(super) origin: Instant,
}

impl Default for Boundary {
    fn default() -> Self {
        let last = Instant::now();
        Self {
            last,
            #[cfg(any(test, novarocks_dev_controls))]
            origin: last,
        }
    }
}

/// One snapshot of the original running identities. The FE owns at most
/// one round and completes it before scheduling the next delay.
#[must_use = "complete the current quota refresh before the next round"]
pub struct QuotaRefresh {
    admission: QueryAdmission,
    regular: bool,
    sources: Vec<(RequestId, Arc<dyn UsageSource>)>,
}

// Design: ADR-0427 (docs/adr/ADR-0427-apply-cpu-and-physical-scan-quotas-at-admission.md)
impl QueryAdmission {
    /// No queue or statement guard crosses the sampling boundary.
    pub fn begin_quota_refresh(&self) -> QuotaRefresh {
        self.begin_refresh(true)
    }

    pub fn begin_membership_refresh(&self) -> QuotaRefresh {
        self.begin_refresh(false)
    }

    fn begin_refresh(&self, regular: bool) -> QuotaRefresh {
        let mut queue = self.0.queue.lock().unwrap();
        if regular {
            queue.recover(Instant::now());
        }
        let sources = queue
            .running
            .iter()
            .map(|(&id, running)| (id, running.source.clone()))
            .collect();
        QuotaRefresh {
            regular,
            admission: self.clone(),
            sources,
        }
    }

    #[cfg(test)]
    pub(in crate::admission) fn refresh_quotas(&self) {
        self.begin_quota_refresh().finish();
    }
}

type MemoryView<'a> = (crate::MemorySummary, &'a dyn Fn(i64, i64) -> u128);

impl QuotaRefresh {
    pub fn finish(self) {
        self.complete(None);
    }

    pub fn finish_with_memory(
        self,
        summary: crate::MemorySummary,
        lookup: &dyn Fn(i64, i64) -> u128,
    ) {
        self.complete(Some((summary, lookup)));
    }

    // Design: ADR-0446 (docs/adr/ADR-0446-apply-current-worker-memory-at-statement-admission.md)
    fn complete(self, memory: Option<MemoryView<'_>>) {
        let samples: Vec<_> = self
            .sources
            .into_iter()
            .map(|(id, source)| {
                (
                    id,
                    self.regular.then(|| source.read_usage()),
                    memory.map(|(_, lookup)| source.memory_bytes(lookup)),
                )
            })
            .collect();
        self.admission.update(|queue, pending| {
            let mut changed = BTreeSet::new();
            queue.begin_update(if self.regular {
                AdvanceSource::Refresh
            } else {
                AdvanceSource::Membership
            });
            if let Some((summary, _)) = memory {
                queue.summary = Some(summary);
                queue.notify_capacity(summary.capacity);
            }
            for (id, usage, bytes) in samples {
                if let Some(new) = bytes
                    && let Some(running) = queue.running.get_mut(&id)
                {
                    let old = std::mem::replace(&mut running.bytes, new);
                    let target = running.target;
                    if old != 0 || new != 0 {
                        queue.replace_memory(target, old, new);
                        queue.mark_path(target, &mut changed);
                    }
                }
                let Some(usage) = usage else { continue };
                #[cfg(any(test, novarocks_dev_controls))]
                let observation = queue.observe_sample(id, usage);
                if let Some(target) = queue.apply(id, usage) {
                    queue.mark_path(target, &mut changed);
                    #[cfg(any(test, novarocks_dev_controls))]
                    if let Some(observation) = observation {
                        let applied = queue.running[&id].applied;
                        observation.record(
                            queue,
                            pending,
                            applied,
                            Instant::now(),
                            crate::QuotaEventKind::Applied,
                        );
                    }
                }
            }
            queue.update_paths(changed);
            #[cfg(any(test, novarocks_dev_controls))]
            if memory.is_some() {
                queue.record_application(pending);
            }
            // Use the current waiters, even after an empty sample round.
            queue.advance_waiting_roots(pending);
        });
    }
}

impl Queue {
    pub(super) fn advance_waiting_roots(&mut self, pending: &mut crate::admission::Notifications) {
        for root in self.waiting_roots.iter().copied().collect::<Vec<_>>() {
            QueryAdmission::advance(self, root, pending, uniform_draw, |_| Instant::now());
        }
    }

    pub(super) fn recover(&mut self, now: Instant) {
        let seconds = now.duration_since(self.boundary.last).as_secs();
        if seconds == 0 {
            return;
        }
        self.begin_update(AdvanceSource::Recovery);
        self.boundary.last += Duration::from_secs(seconds);
        let mut changed = BTreeSet::new();
        for &id in &self.nonzero {
            let group = &mut self.groups[id.0];
            group.spent.recover(group.quotas, seconds);
            self.mark_path(id, &mut changed);
        }
        self.nonzero.retain(|id| !self.groups[id.0].spent.is_zero());
        self.update_paths(changed);
    }

    /// Advance each watermark independently. The unsigned difference must
    /// be taken before saturation into the signed group balance.
    pub(super) fn apply(&mut self, id: RequestId, sample: Usage) -> Option<GroupId> {
        let running = self.running.get_mut(&id)?;
        let applied = &mut running.applied;
        let cpu = sample.cpu_ms.saturating_sub(applied.cpu_ms);
        let bytes = sample.physical_bytes.saturating_sub(applied.physical_bytes);
        if cpu == 0 && bytes == 0 {
            return None;
        }
        applied.cpu_ms += cpu;
        applied.physical_bytes += bytes;
        let target = running.target;
        let mut cursor = Some(target);
        while let Some(id) = cursor {
            let group = &mut self.groups[id.0];
            group.spent.add(cpu, bytes);
            self.nonzero.insert(id);
            cursor = group.parent;
        }
        Some(target)
    }

    pub(super) fn replace_memory(&mut self, target: GroupId, old: u128, new: u128) {
        if old == new {
            return;
        }
        let mut cursor = Some(target);
        while let Some(id) = cursor {
            let group = &mut self.groups[id.0];
            group.memory_bytes = group.memory_bytes - old + new;
            cursor = group.parent;
        }
    }

    fn mark_path(&self, mut id: GroupId, changed: &mut BTreeSet<GroupId>) {
        while changed.insert(id) {
            let Some(parent) = self.groups[id.0].parent else {
                break;
            };
            id = parent;
        }
    }

    fn update_paths(&mut self, changed: BTreeSet<GroupId>) {
        // Parents are created before children. Visit each affected child
        // once in stable order before deciding if its parent kept its turn.
        for id in changed.into_iter().rev() {
            self.commit_level(id);
            if let Some(parent) = self.groups[id.0].parent {
                self.update_candidate(id, parent);
            }
        }
    }
}
