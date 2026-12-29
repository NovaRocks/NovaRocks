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

//! Facts frozen under the scheduler lock. Consumers format them after release.
use super::{Group, GroupId, Queue, SchedulingPolicy};
use crate::{MemorySummary, QueryAdmission, StatementAdmission};
use std::sync::Arc;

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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum AdvanceSource {
    #[default]
    Direct,
    Recovery,
    Refresh,
    Membership,
    Withdrawal,
    UnclaimedReturn,
    Return,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Update {
    pub sequence: u128,
    pub source: AdvanceSource,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Blocked {
    pub concurrency: bool,
    pub cpu: bool,
    pub scan: bool,
    pub memory: bool,
}

#[derive(Debug, Clone, Copy)]
pub struct Relief {
    pub update: Update,
    pub cleared: Blocked,
}

#[derive(Debug, Clone)]
pub struct GroupStats {
    pub index: usize,
    pub quota: QuotaGroup,
    pub started: u64,
    pub soft_concurrency: u32,
    pub max_queued: u32,
    pub policy: SchedulingPolicy,
    pub weight: u32,
    pub bytes: u128,
    pub limit: Option<u128>,
    pub relief: Option<Relief>,
}

#[derive(Debug, Clone)]
pub struct AdmissionPath {
    pub update: Update,
    pub memory: Option<MemorySummary>,
    pub groups: Vec<GroupStats>,
}

#[derive(Debug)]
pub struct ExportedGroup {
    pub stats: GroupStats,
    pub waiting: i64,
}

impl Queue {
    pub(in crate::admission) fn begin_update(&mut self, source: AdvanceSource) {
        self.update.sequence += 1;
        self.update.source = source;
    }

    // Update only on committed changes. A temporary drop during replacement
    // of two running balances never establishes a new eligibility transition.
    pub(super) fn commit_level(&mut self, id: GroupId) {
        let group = &mut self.groups[id.0];
        let limits = group.restrictions();
        let blocked = Blocked {
            concurrency: limits.concurrency_full,
            cpu: limits.cpu_blocked,
            scan: limits.scan_blocked,
            memory: group.memory_blocked(id, self.capacity),
        };
        if blocked == Blocked::default() && group.blocked != blocked {
            group.relief = Some(Relief {
                update: self.update,
                cleared: group.blocked,
            });
        }
        group.blocked = blocked;
    }

    fn stats(&self, id: GroupId) -> GroupStats {
        let group = &self.groups[id.0];
        GroupStats {
            index: id.0,
            quota: group.into(),
            started: group.started,
            soft_concurrency: group.usage.soft_limit,
            max_queued: group.max_queued,
            policy: group.policy,
            weight: group.usage.weight,
            bytes: group.memory_bytes,
            limit: self.memory_limit(id),
            relief: None,
        }
    }

    pub(super) fn path_stats(&self, target: GroupId, since: Option<u128>) -> AdmissionPath {
        let mut cursor = Some(target);
        let mut groups = Vec::new();
        let mut last = 0;
        while let Some(id) = cursor {
            let group = &self.groups[id.0];
            let mut stats = self.stats(id);
            if let (Some(since), Some(relief)) = (since, group.relief)
                && relief.update.sequence > since
            {
                last = last.max(relief.update.sequence);
                stats.relief = Some(relief);
            }
            groups.push(stats);
            cursor = group.parent;
        }
        groups.reverse();
        for group in &mut groups {
            group.relief = group.relief.filter(|r| r.update.sequence == last);
        }
        AdmissionPath {
            update: self.update,
            memory: self.summary,
            groups,
        }
    }

    pub(in crate::admission) fn blocked_path(&self, target: GroupId, history: &StatementAdmission) {
        history
            .events
            .blocked
            .set(Arc::new(self.path_stats(target, None)))
            .expect("one placement");
    }

    pub(super) fn grant_path(&self, target: GroupId, history: &StatementAdmission) {
        let since = history.events.blocked.get().map(|p| p.update.sequence);
        history
            .events
            .grant
            .set(Arc::new(self.path_stats(target, since)))
            .expect("one grant");
    }

    fn waiting_queries(&self, id: GroupId) -> i64 {
        let group = &self.groups[id.0];
        if !group.attached {
            return group.queued.into();
        }
        group
            .children
            .values()
            .filter_map(|&child| {
                let g = &self.groups[child.0];
                g.has_capacity(child, self.capacity).then(|| {
                    i64::from(g.queued).min(i64::from(g.hard_limit) - i64::from(g.usage.running))
                })
            })
            .sum()
    }
}

impl QueryAdmission {
    pub fn exported_groups(&self) -> Vec<ExportedGroup> {
        let queue = self.0.queue.lock().unwrap();
        queue
            .exported
            .iter()
            .map(|&id| ExportedGroup {
                stats: queue.stats(id),
                waiting: queue.waiting_queries(id),
            })
            .collect()
    }
}

impl StatementAdmission {
    /// Obtain only after releasing statement and registry locks.
    pub fn active_path(&self) -> Option<AdmissionPath> {
        let (weak, id) = self.events.position.get()?;
        let scheduler = weak.upgrade()?;
        let queue = scheduler.queue.lock().unwrap();
        let target = queue
            .waiting
            .get(id)
            .map(|entry| entry.target)
            .or_else(|| queue.running.get(id).map(|entry| entry.target))?;
        Some(queue.path_stats(target, None))
    }
}

impl AdvanceSource {
    pub fn name(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::Recovery => "quota_recovery",
            Self::Refresh => "refresh",
            Self::Membership => "membership",
            Self::Withdrawal => "withdrawal",
            Self::UnclaimedReturn => "unclaimed_return",
            Self::Return => "return",
        }
    }
}
