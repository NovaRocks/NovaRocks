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
use novarocks_execution_contract::ParticipationRef;
use novarocks_memory::{AccountId, ExternalRef, MemoryPool};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub use request::{FundingOperation, FundingRequest, FundingRequestStatus, NewDomainRequest};

use activity::ActivityRecord;
pub use activity::{
    MemoryActivity, MemoryActivityObservation, MemoryActivityState, ReleaseDependency,
};
pub(crate) use request::DriverFundingRequest;

mod activity;

mod request;

mod pool;
use pool::PoolAvailability;
pub use pool::{PoolMemoryWait, PoolNotificationPump};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemoryPressure {
    pub revision: u64,
    pub target_bytes: u64,
    pub over_target: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct MemoryGate {
    pub pressure: MemoryPressure,
    pub enforcement_enabled: bool,
}

impl MemoryGate {
    pub fn blocks_intake(self) -> bool {
        self.enforcement_enabled && self.pressure.over_target
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum MemoryWaitHolder {
    Driver {
        instance: u64,
        driver: i32,
    },
    Operator {
        instance: u64,
        driver: i32,
        operator: usize,
    },
    Participation(ParticipationRef),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum MemoryWaitPhase {
    Pool {
        decrease_version: u64,
    },
    Gate {
        pressure: MemoryPressure,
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
    Account(AccountId),
    Query(ExternalRef),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct MemoryWait {
    pub id: u64,
    pub owner: MemoryWaitOwner,
    pub holder: MemoryWaitHolder,
    pub requested_growth: Option<u64>,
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

type Waits = BTreeMap<u64, MemoryWait>;

// Design: ADR-0307 (docs/adr/ADR-0307-memory-waits-follow-original-work-and-step-boundaries.md)
/// One instance follows the original execution runtime through the BE.
pub struct NodeMemory {
    pool: Mutex<Option<PoolAvailability>>,
    gate_release: Arc<Observable>,
    gate: Mutex<MemoryGate>,
    blocks_intake: AtomicBool,
    waits: Mutex<Waits>,
    next_identity: AtomicU64,
    activities: Mutex<BTreeMap<u64, Arc<ActivityRecord>>>,
}

impl NodeMemory {
    pub(crate) fn new() -> Self {
        Self {
            pool: Mutex::new(None),
            gate_release: Arc::new(Observable::new()),
            gate: Mutex::new(MemoryGate::default()),
            blocks_intake: AtomicBool::new(false),
            waits: Mutex::new(BTreeMap::new()),
            next_identity: AtomicU64::new(0),
            activities: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn gate(&self) -> MemoryGate {
        *self.gate.lock().expect("memory gate lock")
    }

    pub(crate) fn blocks_intake(&self) -> bool {
        self.blocks_intake.load(Ordering::Acquire)
    }

    fn update_gate(&self, update: impl FnOnce(&mut MemoryGate)) {
        let wake = {
            let mut gate = self.gate.lock().expect("memory gate lock");
            let previous = *gate;
            update(&mut gate);
            let blocks_intake = gate.blocks_intake();
            self.blocks_intake.store(blocks_intake, Ordering::Release);
            previous.blocks_intake() && !blocks_intake
                || previous.enforcement_enabled && !gate.enforcement_enabled
        };
        if wake {
            self.gate_release.notify_observers();
        }
    }

    /// Install the pressure owner's newer observation. Observing pressure
    /// does not enable enforcement.
    pub fn observe_pressure(&self, pressure: MemoryPressure) {
        self.update_gate(|gate| {
            if pressure.revision > gate.pressure.revision {
                gate.pressure = pressure;
            }
        });
    }

    #[cfg(test)]
    pub(crate) fn set_enforcement(&self, enabled: bool) {
        self.update_gate(|gate| gate.enforcement_enabled = enabled);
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

    pub(crate) fn watch_gate_release(&self) -> MemoryNotification {
        MemoryNotification::new(&self.gate_release)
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
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(1)
            })
            .expect("memory holder identity exhausted")
    }

    pub(crate) fn observe_driver(
        self: &Arc<Self>,
        work: AccountId,
        driver: i32,
    ) -> (u64, MemoryActivityObservation) {
        let instance = self.allocate_identity();
        let holder = MemoryWaitHolder::Driver { instance, driver };
        (instance, self.register_activity(instance, work, holder))
    }

    #[cfg(test)]
    fn observe_participation(
        self: &Arc<Self>,
        work: AccountId,
        participation: ParticipationRef,
    ) -> MemoryActivityObservation {
        self.register_activity(
            self.allocate_identity(),
            work,
            MemoryWaitHolder::Participation(participation),
        )
    }

    fn register_activity(
        self: &Arc<Self>,
        id: u64,
        work: AccountId,
        holder: MemoryWaitHolder,
    ) -> MemoryActivityObservation {
        let current = MemoryActivity {
            holder,
            work,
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

    pub(crate) fn register_wait(
        self: &Arc<Self>,
        work: AccountId,
        holder: MemoryWaitHolder,
        requested_growth: Option<u64>,
        phase: MemoryWaitPhase,
    ) -> MemoryWaitRegistration {
        self.register_memory_wait(
            MemoryWaitOwner::Account(work),
            holder,
            requested_growth,
            phase,
        )
    }

    pub(super) fn register_memory_wait(
        self: &Arc<Self>,
        owner: MemoryWaitOwner,
        holder: MemoryWaitHolder,
        requested_growth: Option<u64>,
        phase: MemoryWaitPhase,
    ) -> MemoryWaitRegistration {
        let id = self.allocate_identity();
        let wait = MemoryWait {
            id,
            owner,
            holder,
            requested_growth,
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

impl MemoryWaitRegistration {
    pub(crate) fn update(&mut self, phase: MemoryWaitPhase) {
        self.node
            .waits
            .lock()
            .expect("memory wait registry lock")
            .get_mut(&self.id)
            .expect("original memory wait registration")
            .phase = phase;
    }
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
