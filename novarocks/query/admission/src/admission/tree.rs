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

//! Only configured nodes are indexed. The first attachment, including a
//! failed configuration, permanently ends direct submission to the parent.
use super::{
    AdmissionError, AdmissionSnapshot, Request, ResourceGroupPath, Usage, UsageSource,
    policy::{Candidates, Slot, Usage as PolicyUsage},
};
use crate::{
    GroupSettings, QuotaSettings, SchedulingPolicy, SelectedGroup, SoftMemoryLimit,
    quota::{GroupUsage, Restrictions},
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};
use tokio::time::Instant;

mod memory;
pub(super) mod statistics;
use memory::Capacity;
use statistics::{Blocked, Relief, Update};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) struct RequestId(u128);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct GroupId(usize);

struct Group {
    started: u64,
    blocked: Blocked,
    relief: Option<Relief>,
    parent: Option<GroupId>,
    attached: bool,
    children: HashMap<String, GroupId>,
    policy: SchedulingPolicy,
    hard_limit: u32,
    max_queued: u32,
    usage: PolicyUsage,
    quotas: QuotaSettings,
    spent: GroupUsage,
    soft_memory_limit: SoftMemoryLimit,
    memory_bytes: u128,
    jmx_export: bool,
    queued: u32,
    local: Candidates<RequestId>,
    eligible: Candidates<GroupId>,
    // Position in the parent's eligible set, independent of parent capacity.
    slot: Option<Slot>,
}

impl Group {
    fn new(
        parent: Option<GroupId>,
        require_priority: bool,
        settings: GroupSettings,
    ) -> Result<Self, AdmissionError> {
        use SchedulingPolicy::*;
        let policy = match (require_priority, settings.scheduling_policy) {
            (true, None | Some(QueryPriority)) => QueryPriority,
            (true, _) => return Err(AdmissionError::PolicyConflict),
            (false, policy) => policy.unwrap_or(Fair),
        };
        let hard_limit = settings.hard_concurrency_limit;
        Ok(Self {
            parent,
            started: 0,
            blocked: Blocked::default(),
            relief: None,
            attached: false,
            children: HashMap::new(),
            policy,
            hard_limit,
            max_queued: settings.max_queued.unwrap_or(0),
            quotas: settings.quotas,
            spent: GroupUsage::default(),
            soft_memory_limit: settings.soft_memory_limit,
            memory_bytes: 0,
            jmx_export: settings.jmx_export,
            usage: PolicyUsage {
                running: 0,
                weight: settings.scheduling_weight.unwrap_or(1),
                soft_limit: settings.soft_concurrency_limit.unwrap_or(hard_limit),
            },
            queued: 0,
            local: Candidates::new(if policy == WeightedFair {
                QueryPriority
            } else {
                policy
            }),
            eligible: Candidates::new(policy),
            slot: None,
        })
    }

    fn restrictions(&self) -> Restrictions {
        self.spent
            .restrictions(self.quotas, self.hard_limit, self.usage.running)
    }

    fn has_capacity(&self, id: GroupId, capacity: Capacity) -> bool {
        self.restrictions().can_run() && !self.memory_blocked(id, capacity)
    }

    fn can_advance(&self, id: GroupId, capacity: Capacity) -> bool {
        self.has_capacity(id, capacity) && !(self.local.is_empty() && self.eligible.is_empty())
    }
}

#[cfg(any(test, novarocks_dev_controls))]
#[path = "observation.rs"]
pub(super) mod observation;
#[path = "refresh.rs"]
mod refresh;
pub use refresh::QuotaRefresh;

struct Running {
    bytes: u128,
    target: GroupId,
    source: Arc<dyn UsageSource>,
    applied: Usage,
    #[cfg(any(test, novarocks_dev_controls))]
    observer: observation::Observer,
}

struct Waiting {
    request: Arc<Request>,
    target: GroupId,
    slot: Slot,
}

#[derive(Default)]
pub(super) struct Queue {
    summary: Option<crate::MemorySummary>,
    update: Update,
    pub open: bool,
    roots: HashMap<String, GroupId>,
    groups: Vec<Group>,
    capacity: Capacity,
    exported: Vec<GroupId>,
    order: u128,
    // The indexes count each original once across all roots. A running
    // entry never retains the request, waker, or counted result position.
    waiting: BTreeMap<RequestId, Waiting>,
    running: HashMap<RequestId, Running>,
    nonzero: BTreeSet<GroupId>,
    waiting_roots: BTreeSet<GroupId>,
    boundary: refresh::Boundary,
    #[cfg(any(test, novarocks_dev_controls))]
    event_sequence: u128,
    #[cfg(any(test, novarocks_dev_controls))]
    observed: BTreeMap<RequestId, (GroupId, observation::MemoryObserver)>,
    peak: usize,
}

pub(super) enum Placement {
    Run(GroupId),
    Wait(GroupId),
    Full(usize, GroupId),
}

#[derive(Clone, Copy)]
enum Change {
    Enqueue,
    Withdraw,
    Start,
    Promote,
    Return,
}

impl Queue {
    pub fn snapshot(&self) -> AdmissionSnapshot {
        AdmissionSnapshot {
            admitted_queries: self.running.len(),
            queued_queries: self.waiting.len(),
            peak_queued_queries: self.peak,
        }
    }

    fn next_order(&mut self) -> u128 {
        self.order = self.order.checked_add(1).expect("entry order exhausted");
        self.order
    }

    pub fn request_id(&mut self) -> RequestId {
        RequestId(self.next_order())
    }

    // Design: ADR-0422 (docs/adr/ADR-0422-admit-statements-through-hierarchical-resource-groups.md)
    fn resolve(
        &mut self,
        path: &ResourceGroupPath,
        selected: &dyn SelectedGroup,
        parents: &mut Vec<Box<dyn SelectedGroup>>,
    ) -> Result<GroupId, AdmissionError> {
        let segments = path.segments();
        let mut prefix: Option<GroupId> = None;
        let mut index = &self.roots;
        for (depth, name) in segments.iter().enumerate() {
            let Some(&id) = index.get(name) else {
                // Derive only the missing suffix. Validate each prefix by
                // shared allocation and depth, never by walking it again.
                let mut child = path.clone();
                for _ in depth + 1..segments.len() {
                    let context = parents.last().map_or(selected, |p| p.as_ref());
                    let parent = context
                        .parent_context()
                        .ok_or(AdmissionError::InvalidGroupContext)?;
                    let parent_path = parent.path();
                    parents.push(parent);
                    if !parent_path.is_parent_of(&child) {
                        return Err(AdmissionError::InvalidGroupContext);
                    }
                    child = parent_path;
                }
                let contexts = parents.iter().rev().map(|p| p.as_ref()).chain([selected]);
                for (name, context) in segments[depth..].iter().zip(contexts) {
                    let requires_priority = if let Some(parent) = prefix {
                        let group = &mut self.groups[parent.0];
                        if !group.local.is_empty() {
                            return Err(AdmissionError::ParentHasWaiters);
                        }
                        group.attached = true;
                        group.policy == SchedulingPolicy::QueryPriority
                    } else {
                        false
                    };
                    let group = Group::new(prefix, requires_priority, context.configure()?)?;
                    let id = GroupId(self.groups.len());
                    if group.jmx_export {
                        self.exported.push(id);
                    }
                    self.groups.push(group);
                    let index = match prefix {
                        Some(parent) => &mut self.groups[parent.0].children,
                        None => &mut self.roots,
                    };
                    index.insert(name.clone(), id);
                    prefix = Some(id);
                }
                break;
            };
            prefix = Some(id);
            index = &self.groups[id.0].children;
        }
        prefix.ok_or(AdmissionError::InvalidGroupContext)
    }

    pub fn place(
        &mut self,
        path: &ResourceGroupPath,
        selected: &dyn SelectedGroup,
        parents: &mut Vec<Box<dyn SelectedGroup>>,
    ) -> Result<Placement, AdmissionError> {
        let target = self.resolve(path, selected, parents)?;
        if self.groups[target.0].attached {
            return Err(AdmissionError::NonLeaf);
        }
        let mut can_run = true;
        let mut blocked = None;
        let mut current = Some(target);
        let mut depth = path.segments().len();
        while let Some(id) = current {
            let group = &self.groups[id.0];
            can_run &= group.has_capacity(id, self.capacity);
            if group.queued >= group.max_queued && blocked.is_none() {
                blocked = Some(depth);
            }
            current = group.parent;
            depth -= 1;
        }
        Ok(if can_run {
            Placement::Run(target)
        } else if let Some(depth) = blocked {
            Placement::Full(depth, target)
        } else {
            Placement::Wait(target)
        })
    }

    pub fn enqueue(
        &mut self,
        id: RequestId,
        target: GroupId,
        priority: u32,
        request: Arc<Request>,
    ) {
        let slot = Slot {
            order: id.0,
            priority,
        };
        self.groups[target.0].local.put(slot, id, None);
        self.waiting.insert(
            id,
            Waiting {
                request,
                target,
                slot,
            },
        );
        self.peak = self.peak.max(self.waiting.len());
        self.refresh(target, Change::Enqueue);
    }

    fn unlink(&mut self, id: RequestId) -> GroupId {
        let waiting = self.waiting.remove(&id).expect("queued request");
        self.groups[waiting.target.0].local.remove(waiting.slot);
        waiting.target
    }

    pub fn withdraw(&mut self, id: RequestId) -> GroupId {
        let target = self.unlink(id);
        self.refresh(target, Change::Withdraw)
    }

    pub fn grant(
        &mut self,
        id: RequestId,
        direct: Option<GroupId>,
        request: &Request,
        _at: Instant,
    ) {
        let (target, change) = match direct {
            Some(group) => (group, Change::Start),
            None => (self.unlink(id), Change::Promote),
        };
        #[cfg(any(test, novarocks_dev_controls))]
        self.record_grant(id, target, _at, &request.observation);
        self.grant_path(target, &request.observation);
        self.running.insert(
            id,
            Running {
                target,
                source: request.source().clone(),
                applied: Usage::default(),
                bytes: 0,
                #[cfg(any(test, novarocks_dev_controls))]
                observer: request.quota_observer.clone(),
            },
        );
        self.refresh(target, change);
    }

    pub fn release(
        &mut self,
        id: RequestId,
        usage: Usage,
        _pending: &mut super::Notifications,
    ) -> (GroupId, Instant) {
        // Return changes the same path as the last sample. Publish its new
        // eligibility only once, after both usage and counts are final.
        #[cfg(any(test, novarocks_dev_controls))]
        let observation = self.observe_sample(id, usage);
        self.apply(id, usage);
        let running = self.running.remove(&id).expect("original running position");
        self.replace_memory(running.target, running.bytes, 0);
        let root = self.refresh(running.target, Change::Return);
        #[cfg(any(test, novarocks_dev_controls))]
        self.record_departure(id, crate::MemoryEventKind::Returned, _pending);
        let at = Instant::now();
        #[cfg(any(test, novarocks_dev_controls))]
        if let Some(observation) = observation {
            observation.record(
                self,
                _pending,
                running.applied,
                at,
                crate::QuotaEventKind::Returned,
            );
        }
        (root, at)
    }

    fn refresh(&mut self, mut id: GroupId, change: Change) -> GroupId {
        loop {
            let group = &mut self.groups[id.0];
            let queued = group.queued;
            match change {
                Change::Enqueue => group.queued += 1,
                Change::Withdraw => group.queued -= 1,
                Change::Start => group.usage.running += 1,
                Change::Promote => {
                    group.queued -= 1;
                    group.usage.running += 1;
                }
                Change::Return => group.usage.running -= 1,
            }
            if matches!(change, Change::Start | Change::Promote) {
                group.started += 1;
            }
            let parent = group.parent;
            self.commit_level(id);
            let Some(parent) = parent else {
                let group = &self.groups[id.0];
                if queued == 0 && group.queued > 0 {
                    self.waiting_roots.insert(id);
                } else if queued > 0 && group.queued == 0 {
                    self.waiting_roots.remove(&id);
                }
                return id;
            };
            self.update_candidate(id, parent);
            id = parent;
        }
    }

    fn update_candidate(&mut self, id: GroupId, parent: GroupId) {
        let group = &self.groups[id.0];
        let old = group.slot;
        let usage = group.usage;
        let priority = group.local.highest_priority();
        let eligible = group.can_advance(id, self.capacity);
        if let Some(slot) = old
            && (!eligible || slot.priority != priority)
        {
            self.groups[parent.0].eligible.remove(slot);
        }
        self.groups[id.0].slot = if eligible {
            let order = old.map_or_else(|| self.next_order(), |slot| slot.order);
            let slot = Slot { order, priority };
            self.groups[parent.0].eligible.put(slot, id, Some(usage));
            Some(slot)
        } else {
            None
        };
    }

    /// Take the turn at every level. Only the leaf entry remains indexed
    /// until we hold its decision lock. A failed check still costs this turn.
    pub fn select_waiter(
        &mut self,
        mut id: GroupId,
        draw: &mut impl FnMut(u128) -> u128,
    ) -> Option<Arc<Request>> {
        if !self.groups[id.0].can_advance(id, self.capacity) {
            return None;
        }
        while self.groups[id.0].attached {
            let child = self.groups[id.0].eligible.choose(draw);
            let slot = self.groups[child.0].slot.take().expect("eligible child");
            self.groups[id.0].eligible.remove(slot);
            id = child;
        }
        let request = self.groups[id.0].local.choose(draw);
        Some(self.waiting[&request].request.clone())
    }

    pub fn first_waiter(&self) -> Option<Arc<Request>> {
        self.waiting
            .first_key_value()
            .map(|(_, entry)| entry.request.clone())
    }
}

#[cfg(test)]
mod tests;
