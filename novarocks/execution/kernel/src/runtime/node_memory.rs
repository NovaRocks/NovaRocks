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

//! BE-local projections and custody of memory waits. The ledger decides
//! admission. An observable tells the original holder to recheck.

use crate::runtime::observable::Observable;
use novarocks_execution_types::NodeExecutionRef;
use novarocks_memory::{ExternalRef, MemoryPool};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use activity::ActivityRecord;
pub use activity::{
    MemoryActivity, MemoryActivityObservation, MemoryActivityState, ReleaseDependency,
};

mod activity;

mod pool;
use pool::PoolAvailability;
pub use pool::{PoolMemoryWait, PoolNotificationPump};
pub(crate) use pool::{TaskPoolWait, TaskWakeSource};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryWaitHolder {
    Driver { instance: u64, driver: i32 },
    NodeExecution(NodeExecutionRef),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemoryWaitPhase {
    Intake {
        accounted_bytes: i64,
        capacity_bytes: u64,
        net_growth_bytes: i128,
        drain: MemoryDrainProgress,
    },
}

/// Progress reported by the owner of the retained input or continuation.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemoryDrainProgress {
    pub retained_inputs: usize,
    pub source_continuation: bool,
    pub output_progress: u64,
    pub released_ordinary_bytes: u128,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryWaitOwner {
    Query(ExternalRef),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryWait {
    pub id: u64,
    pub owner: MemoryWaitOwner,
    pub holder: MemoryWaitHolder,
    pub phase: MemoryWaitPhase,
}

struct VersionSignal {
    version: AtomicU64,
    observable: Arc<Observable>,
}

impl VersionSignal {
    fn new(version: u64) -> Self {
        Self {
            version: AtomicU64::new(version),
            observable: Arc::new(Observable::new()),
        }
    }

    fn publish(&self, version: u64) {
        if self.version.fetch_max(version, Ordering::AcqRel) < version {
            self.observable.notify_observers();
        }
    }

    fn bookmark(&self) -> MemoryNotification {
        MemoryNotification::new(&self.observable)
    }
}

/// A recheck point frozen before the owner tests its waiting condition.
#[derive(Clone)]
pub struct MemoryNotification {
    pub observable: Arc<Observable>,
    pub observed_generation: u64,
}

impl MemoryNotification {
    fn new(observable: &Arc<Observable>) -> Self {
        Self {
            observed_generation: observable.generation(),
            observable: Arc::clone(observable),
        }
    }

    pub fn is_ready(&self) -> bool {
        self.observable.generation() != self.observed_generation
    }
}

/// Actual scheduler installations, independent of intake restrictions.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemoryParkingStats {
    pub count: u64,
    pub active: u64,
    pub elapsed_nanos: u128,
    pub capacity: u64,
    pub guarantee: u64,
    pub control: u64,
    pub deadline: u64,
    pub other: u64,
    pub abandoned: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MemoryWake {
    Capacity,
    Guarantee,
    Control,
    Deadline,
    Other,
    Abandoned,
}

pub(crate) struct MemoryPark {
    node: Arc<NodeMemory>,
    started: std::time::Instant,
    reason: MemoryWake,
}

impl MemoryPark {
    pub(crate) fn resume(mut self, reason: MemoryWake) {
        self.reason = reason;
    }
}

impl Drop for MemoryPark {
    fn drop(&mut self) {
        let mut stats = self.node.parking.lock().expect("memory parking statistics");
        stats.active -= 1;
        stats.elapsed_nanos = stats
            .elapsed_nanos
            .saturating_add(self.started.elapsed().as_nanos());
        let counter = match self.reason {
            MemoryWake::Capacity => &mut stats.capacity,
            MemoryWake::Guarantee => &mut stats.guarantee,
            MemoryWake::Control => &mut stats.control,
            MemoryWake::Deadline => &mut stats.deadline,
            MemoryWake::Other => &mut stats.other,
            MemoryWake::Abandoned => &mut stats.abandoned,
        };
        *counter = counter.saturating_add(1);
    }
}

type Waits = BTreeMap<u64, MemoryWait>;

// Design: ADR-0307 (docs/adr/ADR-0307-memory-waits-follow-original-work-and-step-boundaries.md)
/// One instance follows the original execution runtime through the BE.
pub struct NodeMemory {
    #[cfg(novarocks_dev_controls)]
    origin: std::time::Instant,
    pool: Mutex<Option<PoolAvailability>>,
    parking: Mutex<MemoryParkingStats>,
    waits: Mutex<Waits>,
    next_identity: AtomicU64,
    activities: Mutex<BTreeMap<u64, Arc<ActivityRecord>>>,
}

impl NodeMemory {
    #[cfg(novarocks_dev_controls)]
    pub fn for_component() -> Self {
        Self::new()
    }

    pub(crate) fn new() -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            origin: std::time::Instant::now(),
            pool: Mutex::new(None),
            parking: Mutex::default(),
            waits: Mutex::new(BTreeMap::new()),
            next_identity: AtomicU64::new(0),
            activities: Mutex::new(BTreeMap::new()),
        }
    }

    /// Installs one pool receiver. The role's supervision scope must own and
    /// observe the returned pump through shutdown.
    pub fn attach_pool(&self, pool: Arc<MemoryPool>) -> std::io::Result<PoolNotificationPump> {
        let mut installed = self.pool.lock().expect("node memory pool lock");
        if installed.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "node memory pool was already installed",
            ));
        }
        let (availability, pump) = PoolAvailability::prepare(pool)?;
        *installed = Some(availability);
        Ok(pump)
    }

    pub(crate) fn owns_pool(&self, pool: &MemoryPool) -> bool {
        self.pool
            .lock()
            .expect("node memory pool lock")
            .as_ref()
            .is_some_and(|availability| availability.owns(pool))
    }

    /// Registers the original holder before it checks capacity, so a
    /// decrease racing either admission or observer installation is visible.
    pub fn watch_pool_decrease(&self) -> Option<PoolMemoryWait> {
        self.pool
            .lock()
            .expect("node memory pool lock")
            .as_ref()
            .map(PoolAvailability::watch)
    }

    pub(crate) fn watch_task(
        &self,
        scope: &novarocks_memory::MemoryTrackingContext,
    ) -> TaskPoolWait {
        self.pool
            .lock()
            .expect("node memory pool lock")
            .as_ref()
            .expect("worker Task requires an installed memory pool")
            .watch_task(scope)
    }

    /// Drivers check positive growth before parking. Asynchronous Root
    /// intake checks the original Task independently of the driver step.
    pub(crate) fn restrict_task(
        &self,
        scope: &novarocks_memory::MemoryTrackingContext,
    ) -> Option<TaskPoolWait> {
        if !scope.is_task_restricted() {
            return None;
        }
        let wait = self.watch_task(scope);
        scope.is_task_restricted().then_some(wait)
    }

    #[cfg(novarocks_dev_controls)]
    pub fn observation_origin(&self) -> std::time::Instant {
        self.origin
    }

    pub fn parking_stats(&self) -> MemoryParkingStats {
        *self.parking.lock().expect("memory parking statistics")
    }

    pub(crate) fn park(self: &Arc<Self>) -> MemoryPark {
        let mut stats = self.parking.lock().expect("memory parking statistics");
        stats.count = stats.count.saturating_add(1);
        stats.active += 1;
        MemoryPark {
            node: self.clone(),
            started: std::time::Instant::now(),
            reason: MemoryWake::Abandoned,
        }
    }

    pub fn waits(&self) -> Vec<MemoryWait> {
        self.waits
            .lock()
            .expect("memory wait registry lock")
            .values()
            .cloned()
            .collect()
    }

    pub(crate) fn allocate_identity(&self) -> u64 {
        self.next_identity
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .expect("memory holder identity exhausted")
    }

    pub(crate) fn observe_driver(
        self: &Arc<Self>,
        owner: MemoryWaitOwner,
        driver: i32,
    ) -> (u64, MemoryActivityObservation) {
        let instance = self.allocate_identity();
        let holder = MemoryWaitHolder::Driver { instance, driver };
        (instance, self.register_activity(instance, owner, holder))
    }

    #[cfg(test)]
    fn observe_node_execution(
        self: &Arc<Self>,
        query: ExternalRef,
        node_execution: NodeExecutionRef,
    ) -> MemoryActivityObservation {
        self.register_activity(
            self.allocate_identity(),
            MemoryWaitOwner::Query(query),
            MemoryWaitHolder::NodeExecution(node_execution),
        )
    }

    fn register_activity(
        self: &Arc<Self>,
        id: u64,
        owner: MemoryWaitOwner,
        holder: MemoryWaitHolder,
    ) -> MemoryActivityObservation {
        let current = MemoryActivity {
            holder,
            owner,
            state: MemoryActivityState::Prepared,
            dependency: Vec::new(),
            progress: MemoryDrainProgress::default(),
        };
        let data = Arc::new(ActivityRecord {
            current: Mutex::new(current),
        });
        self.activities
            .lock()
            .expect("memory activity registry lock")
            .insert(id, data.clone());
        MemoryActivityObservation {
            id,
            node: self.clone(),
            data,
        }
    }

    /// Return observations whose original holder has retained inputs or work.
    pub fn release_activities(&self) -> Vec<MemoryActivity> {
        let records: Vec<_> = self
            .activities
            .lock()
            .expect("memory activity registry lock")
            .values()
            .cloned()
            .collect();
        records
            .into_iter()
            .filter_map(|record| {
                let activity = record.current.lock().expect("memory activity lock");
                (!activity.dependency.is_empty()).then(|| activity.clone())
            })
            .collect()
    }

    pub(crate) fn register_memory_wait(
        self: &Arc<Self>,
        owner: MemoryWaitOwner,
        holder: MemoryWaitHolder,
        phase: MemoryWaitPhase,
    ) -> MemoryWaitRegistration {
        let id = self.allocate_identity();
        let wait = MemoryWait {
            id,
            owner,
            holder,
            phase,
        };
        self.waits
            .lock()
            .expect("memory wait registry lock")
            .insert(id, wait);
        MemoryWaitRegistration {
            id,
            node: Arc::clone(self),
        }
    }
}

/// Points to exactly one live wait. The original holder owns its retirement.
pub(crate) struct MemoryWaitRegistration {
    id: u64,
    node: Arc<NodeMemory>,
}

impl Drop for MemoryWaitRegistration {
    fn drop(&mut self) {
        self.node
            .waits
            .lock()
            .expect("memory wait registry lock")
            .remove(&self.id);
    }
}

#[cfg(test)]
mod tests;
