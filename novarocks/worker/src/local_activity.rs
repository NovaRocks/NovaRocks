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

//! Local drain and deadline observations. No observation retires protocol work.

use crate::MonotonicInstant;
use novarocks_execution::runtime::termination::{
    DetachReason, DetachedWork, Termination, WorkKind,
};
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, OnceLock},
};
use tokio::sync::Notify;

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Debug)]
enum Owner {
    NodeExecution(NodeExecutionRef),
    Task(TaskIdentity),
    Root(TaskIdentity, usize, u64),
}

impl Owner {
    fn kind(self) -> WorkKind {
        match self {
            Self::NodeExecution(_) => WorkKind::NodeExecution,
            Self::Task(_) => WorkKind::Task,
            Self::Root(..) => WorkKind::RootProducer,
        }
    }
    fn execution(self) -> novarocks_execution_types::QueryExecutionId {
        match self {
            Self::NodeExecution(id) => id.query_execution_id(),
            Self::Task(id) | Self::Root(id, ..) => id.query_execution_id(),
        }
    }
}

struct Observation {
    first: Option<MonotonicInstant>,
    // Only time newly runnable cleanup separately after a late child.
    // The original deadline remains authoritative for process drain.
    after_child: Option<MonotonicInstant>,
    own: bool,
    exit_unknown: bool,
    detached: Option<DetachedWork>,
    finished: bool,
}

#[derive(Default)]
struct Schedule {
    live: BTreeMap<Owner, Arc<Mutex<Observation>>>,
    due: BTreeSet<(MonotonicInstant, Owner)>,
}
struct Role {
    termination: Termination,
    now: OnceLock<Arc<dyn Fn() -> MonotonicInstant + Send + Sync>>,
    wake: OnceLock<Box<dyn Fn() + Send + Sync>>,
    service: OnceLock<novarocks_memory::LaneShards>,
    schedule: Mutex<Schedule>,
    changed: Notify,
}

/// The BE's single observation timeline, shared by the Node and Root pool.
/// Only neutral observations are indexed here. The original slots retain
/// all execution work, cleanup rights and physical receipts.
#[derive(Clone)]
pub struct WorkerLocalActivity(Arc<Role>);

/// A handle to the observation in one original host or Root slot. Cloning or
/// dropping this handle cannot end the observation. Only a real exit may do so.
#[derive(Clone)]
pub struct WorkerLocalWork {
    role: WorkerLocalActivity,
    owner: Owner,
    observation: Arc<Mutex<Observation>>,
}

impl WorkerLocalActivity {
    pub(crate) fn new(termination: Termination) -> Self {
        Self(Arc::new(Role {
            termination,
            now: OnceLock::new(),
            wake: OnceLock::new(),
            service: OnceLock::new(),
            schedule: Mutex::default(),
            changed: Notify::new(),
        }))
    }

    /// For a standalone pool whose owner supplies its own monotonic timeline.
    pub fn with_clock(
        termination: Termination,
        clock: Arc<dyn crate::WorkerMonotonicClock>,
    ) -> Self {
        let role = Self::new(termination);
        role.0.now.get_or_init(|| Arc::new(move || clock.now()));
        role
    }

    pub fn termination(&self) -> &Termination {
        &self.0.termination
    }

    /// The scheduler indexes are role metadata. Their tree nodes can outlive
    /// the first caller to report a failure, even when the index is empty.
    /// Neither an issuing Task nor a Root producer owns that storage.
    pub fn bind_schedule_observation(&self, service: &novarocks_memory::LaneShards) {
        assert!(
            self.0.service.set(service.clone()).is_ok(),
            "one original Worker scheduling observation"
        );
    }

    fn grow_index<T>(&self, insert: impl FnOnce() -> T) -> T {
        match self.0.service.get() {
            Some(service) => service.run_service(insert),
            None => insert(),
        }
    }

    fn arm(&self, schedule: &mut Schedule, key: (MonotonicInstant, Owner)) {
        self.grow_index(|| schedule.due.insert(key));
    }

    pub(crate) fn bind_node(
        &self,
        now: impl Fn() -> MonotonicInstant + Send + Sync + 'static,
        wake: impl Fn() + Send + Sync + 'static,
    ) {
        assert!(
            self.0.now.set(Arc::new(now)).is_ok(),
            "one original Worker clock"
        );
        assert!(
            self.0.wake.set(Box::new(wake)).is_ok(),
            "one Worker timer wake"
        );
    }

    fn now(&self) -> MonotonicInstant {
        self.0.now.get().expect("original Worker clock")()
    }

    fn notify(&self) {
        if let Some(wake) = self.0.wake.get() {
            wake();
        }
        self.0.changed.notify_waiters();
    }

    fn deadline(&self, first: MonotonicInstant) -> MonotonicInstant {
        first.saturating_add(self.termination().timeout())
    }

    fn register(&self, owner: Owner) -> WorkerLocalWork {
        let observation = Arc::new(Mutex::new(Observation {
            first: None,
            after_child: None,
            own: true,
            exit_unknown: false,
            detached: None,
            finished: false,
        }));
        let mut schedule = self.0.schedule.lock().expect("local activity schedule");
        assert!(
            self.grow_index(|| schedule.live.insert(owner, observation.clone()))
                .is_none(),
            "duplicate live Worker owner {owner:?}"
        );
        drop(schedule);
        self.notify();
        WorkerLocalWork {
            role: self.clone(),
            owner,
            observation,
        }
    }

    pub fn root_producer(
        &self,
        task: TaskIdentity,
        index: usize,
        generation: u64,
    ) -> WorkerLocalWork {
        self.register(Owner::Root(task, index, generation))
    }

    pub(crate) fn task(&self, task: TaskIdentity) -> WorkerLocalWork {
        self.register(Owner::Task(task))
    }

    pub(crate) fn node_execution(&self, id: NodeExecutionRef) -> WorkerLocalWork {
        self.register(Owner::NodeExecution(id))
    }

    /// A bounded turn consumes at most one deadline. The next overdue key
    /// wakes the Worker control task without changing protocol timers.
    pub(crate) fn advance(&self, now: MonotonicInstant) -> Option<MonotonicInstant> {
        let mut schedule = self.0.schedule.lock().expect("local activity schedule");
        let &(deadline, owner) = schedule.due.first()?;
        if deadline > now {
            return Some(deadline);
        }
        schedule.due.remove(&(deadline, owner));
        let root_pending = schedule.waiting_on_root(owner);
        let observation = schedule.live[&owner].clone();
        let next = schedule.due.first().map(|entry| entry.0);
        drop(schedule);
        let mut row = observation
            .lock()
            .expect("original termination observation");
        if !row.finished
            && row.own
            && row.detached.is_none()
            && !root_pending
            && row
                .after_child
                .is_none_or(|start| self.deadline(start) <= now)
        {
            let first = row.first.expect("scheduled termination");
            let reason = if row.exit_unknown {
                DetachReason::UnprovenExit
            } else {
                DetachReason::Deadline
            };
            row.detached = Some(self.termination().detach(
                owner.execution().query_id(),
                owner.kind(),
                reason,
                now.saturating_duration_since(first),
                None,
            ));
            drop(row);
            self.0.changed.notify_waiters();
        }
        next
    }

    /// Advance the next due observation on a standalone pool's timeline.
    /// The Worker control task advances the shared timeline.
    pub fn observe_deadline(&self) {
        self.advance(self.now());
    }

    /// Final process stop only. Retained protocol records, work already
    /// detached, and owners waiting solely for a child are not counted.
    pub fn detach_for_shutdown(&self) {
        let now = self.now();
        let schedule = self.0.schedule.lock().expect("local activity schedule");
        for (&owner, observation) in &schedule.live {
            if schedule.waiting_on_root(owner) {
                continue;
            }
            let mut row = observation
                .lock()
                .expect("original termination observation");
            if row.own && row.detached.is_none() {
                let first = row.first.unwrap_or(now);
                row.detached = Some(self.termination().detach(
                    owner.execution().query_id(),
                    owner.kind(),
                    DetachReason::Shutdown,
                    now.saturating_duration_since(first),
                    None,
                ));
            }
        }
        drop(schedule);
        self.0.changed.notify_waiters();
    }

    #[cfg(test)]
    pub(crate) fn detached_count(&self, kind: WorkKind) -> usize {
        self.0
            .schedule
            .lock()
            .unwrap()
            .live
            .iter()
            .filter(|(owner, row)| owner.kind() == kind && row.lock().unwrap().detached.is_some())
            .count()
    }

    #[cfg(test)]
    pub(crate) fn waiting_deadlines(&self) -> usize {
        self.0.schedule.lock().unwrap().due.len()
    }

    /// This observes local work only. Ingress, retained protocol records
    /// and mandatory physical joins remain independent shutdown duties.
    pub fn has_active_local_work(&self) -> bool {
        let schedule = self.0.schedule.lock().expect("local activity schedule");
        schedule
            .live
            .iter()
            .any(|(&owner, state)| schedule.is_active(owner, state))
    }

    /// A diagnostic count under the same rule as `has_active_local_work`.
    pub fn active_node_executions(&self) -> usize {
        let schedule = self.0.schedule.lock().expect("local activity schedule");
        schedule
            .live
            .iter()
            .filter(|&(&owner, state)| {
                matches!(owner, Owner::NodeExecution(_)) && schedule.is_active(owner, state)
            })
            .count()
    }

    pub async fn wait_for_local_work_exit(&self) {
        loop {
            let changed = self.0.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.has_active_local_work() {
                return;
            }
            changed.await;
        }
    }
}

impl Schedule {
    fn is_active(&self, owner: Owner, state: &Mutex<Observation>) -> bool {
        let row = state.lock().expect("original termination observation");
        row.own
            && row.detached.is_none()
            && row.after_child.is_none()
            && !self.waiting_on_root(owner)
    }

    fn waiting_on_root(&self, owner: Owner) -> bool {
        let Owner::Task(task) = owner else {
            return false;
        };
        self.live
            .range(Owner::Root(task, 0, 0)..=Owner::Root(task, usize::MAX, u64::MAX))
            .any(|(_, root)| {
                root.lock()
                    .expect("original Root termination")
                    .first
                    .is_some()
            })
    }
}

impl WorkerLocalWork {
    pub fn begin_cleanup(&self) {
        self.begin(false);
    }
    pub fn unresolved(&self) {
        self.begin(true);
    }
    fn begin(&self, unknown: bool) {
        let now = self.role.now();
        let mut schedule = self
            .role
            .0
            .schedule
            .lock()
            .expect("local activity schedule");
        let mut row = self
            .observation
            .lock()
            .expect("original termination observation");
        if row.finished {
            return;
        }
        row.exit_unknown |= unknown;
        if let Some(first) = row.first {
            if first <= now && !(unknown && row.after_child.is_some()) {
                return;
            }
            let old = row.after_child.take().unwrap_or(first);
            schedule.due.remove(&(self.role.deadline(old), self.owner));
        }
        let first = row.first.map_or(now, |first| first.min(now));
        row.first = Some(first);
        self.role
            .arm(&mut schedule, (self.role.deadline(first), self.owner));
        drop(row);
        drop(schedule);
        self.role.notify();
    }

    pub(crate) fn cleanup_started(&self) -> bool {
        self.observation
            .lock()
            .expect("original termination observation")
            .first
            .is_some()
    }

    /// A NodeExecution waiting only for original Task/Root exits keeps the
    /// initial timestamp but does not count the children's work again.
    pub(crate) fn set_own_activity(&self, active: bool, unblocked_by_child: bool) {
        let mut schedule = self
            .role
            .0
            .schedule
            .lock()
            .expect("local activity schedule");
        let mut row = self
            .observation
            .lock()
            .expect("original termination observation");
        if row.finished || row.own == active || row.first.is_none() {
            return;
        }
        row.own = active;
        let first = row.first.unwrap();
        if active && row.detached.is_none() {
            // A late Task stop can first permit RF sealing, host release and
            // destructor to run. Charge only a stall of that new work. A
            // concurrent callback or unresolved original keeps its first cut.
            let now = self.role.now();
            if unblocked_by_child && !row.exit_unknown && now >= self.role.deadline(first) {
                row.after_child.get_or_insert(now);
            }
            let start = row.after_child.unwrap_or(first);
            self.role
                .arm(&mut schedule, (self.role.deadline(start), self.owner));
        } else {
            let start = row.after_child.unwrap_or(first);
            schedule
                .due
                .remove(&(self.role.deadline(start), self.owner));
        }
        drop(row);
        drop(schedule);
        self.role.notify();
    }

    /// The caller consumed the original physical receipt, including disposal.
    pub fn exited(&self) {
        let mut schedule = self
            .role
            .0
            .schedule
            .lock()
            .expect("local activity schedule");
        let mut row = self
            .observation
            .lock()
            .expect("original termination observation");
        if row.finished {
            return;
        }
        row.finished = true;
        if let Some(first) = row.after_child.or(row.first) {
            schedule
                .due
                .remove(&(self.role.deadline(first), self.owner));
        }
        let detached = row.detached.take();
        assert!(schedule.live.remove(&self.owner).is_some());
        drop(row);
        // The Task can resume its own cleanup after a late Root exit.
        // A deadline suppressed by the Root must keep its original start.
        if let Owner::Root(task, ..) = self.owner {
            let owner = Owner::Task(task);
            let first = schedule.live.get(&owner).and_then(|task| {
                let row = task.lock().expect("original Task observation");
                row.first.filter(|_| row.own && row.detached.is_none())
            });
            if let Some(first) = first {
                self.role
                    .arm(&mut schedule, (self.role.deadline(first), owner));
            }
        }
        drop(schedule);
        if let Some(detached) = detached {
            detached.exited("physical_exit");
        }
        self.role.notify();
    }
}

#[cfg(test)]
mod tests;
