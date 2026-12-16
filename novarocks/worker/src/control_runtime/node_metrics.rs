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

//! Read-only observations of this same Node's actual admission ledger.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering::Relaxed},
};

/// The original preparation job updates these observations. They are never
/// consulted when deciding whether to accept or execute work.
#[derive(Default)]
pub(crate) struct PreparationUsage {
    pub live: AtomicU64,
    pub bytes: AtomicU64,
    pub waiting: AtomicU64,
    pub withdrawn: AtomicU64,
    pub exited: AtomicU64,
}

pub(crate) struct ObservedPreparation {
    usage: Arc<PreparationUsage>,
    bytes: u64,
    waiting: bool,
}
impl PreparationUsage {
    pub(crate) fn observe(self: &Arc<Self>, bytes: u64) -> ObservedPreparation {
        self.live.fetch_add(1, Relaxed);
        self.bytes.fetch_add(bytes, Relaxed);
        self.waiting.fetch_add(1, Relaxed);
        ObservedPreparation {
            usage: self.clone(),
            bytes,
            waiting: true,
        }
    }
}
impl ObservedPreparation {
    pub(crate) fn submitted(&mut self) {
        if std::mem::take(&mut self.waiting) {
            self.usage.waiting.fetch_sub(1, Relaxed);
        }
    }
    pub(crate) fn withdrawn(&self) {
        self.usage.withdrawn.fetch_add(1, Relaxed);
    }
    pub(crate) fn exited(mut self) {
        self.submitted();
        self.usage.bytes.fetch_sub(self.bytes, Relaxed);
        self.usage.live.fetch_sub(1, Relaxed);
        self.usage.exited.fetch_add(1, Relaxed);
    }
}
pub use novarocks_control_runtime::observation::{
    CapacityRefusalKind as WorkerCapacityRefusalKind,
    LedgerInventoryObservation as WorkerRuntimeInventory,
    LedgerInventoryPage as WorkerRuntimeInventoryPage,
    RuntimeObservationSnapshot as WorkerRuntimeObservationSnapshot,
    ScopeWorkInventory as WorkerDetachmentBlockers,
};
pub use novarocks_control_runtime::transaction::CapacityObservationError as WorkerRuntimeObservationError;
pub use novarocks_control_runtime_core::mailbox::InputClass as WorkerRuntimeInputClass;

/// The original Control Core's one published admission projection. Only the
/// epoch field carries its existing protocol meaning; the count grants nothing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ControlAdmissionProjection {
    pub epoch: novarocks_execution_types::AdmissionEpochCapability,
    pub logical_live_grants: usize,
    pub admission_retention: novarocks_worker_decisions::admission::AdmissionRetentionInventory,
    pub control_retention: novarocks_worker_decisions::control::ControlRetentionInventory,
}

/// Issued/redeemed grants remain logical-live until Core commits their terminal
/// transition. This is a metadata count, not capacity or a physical-exit receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerAdmissionSnapshot {
    pub logical_live_grants: u64,
}

/// Live task and request observations from independent owners.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerNodeMetricsSnapshot {
    pub active_tasks: u64,
    pub preparing_tasks: u64,
    pub preparing_bytes: u64,
    pub requests: u64,
    pub participations: u64,
}
impl WorkerNodeMetricsSnapshot {
    pub(super) fn sample(
        usage: &PreparationUsage,
        participations: usize,
        active_tasks: u64,
        registered: usize,
    ) -> Self {
        Self {
            active_tasks,
            preparing_tasks: usage.live.load(Relaxed),
            preparing_bytes: usage.bytes.load(Relaxed),
            requests: u64::try_from(registered).expect("registered requests fit u64"),
            participations: u64::try_from(participations)
                .expect("Participation metadata count fits u64"),
        }
    }
}

/// Live job ownership and physical executor occupancy sampled independently.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerPreparationSnapshot {
    pub positions: u64,
    pub waiting: u64,
    pub withdrawn: u64,
    pub exited: u64,
    pub queued_positions: u64,
    pub workers: u64,
    pub worker_limit: u64,
    pub bytes: u64,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerPreparationObservationError {
    QueuePoisoned,
    MissingPhysicalOwner,
}
impl WorkerPreparationSnapshot {
    pub(super) fn sample(
        preparation: &super::host_executor::HostExecutorHandle<
            super::participation_host::task_io::TaskIoHostJob,
        >,
    ) -> Result<Option<Self>, WorkerPreparationObservationError> {
        let Some(queue) = preparation
            .try_preparation_snapshot()
            .map_err(|_| WorkerPreparationObservationError::QueuePoisoned)?
        else {
            return Ok(None);
        };
        let usage = preparation.usage();
        Ok(Some(Self {
            positions: usage.live.load(Relaxed),
            waiting: usage.waiting.load(Relaxed),
            withdrawn: usage.withdrawn.load(Relaxed),
            exited: usage.exited.load(Relaxed),
            queued_positions: u64::try_from(queue.queued).expect("bounded physical queue fits u64"),
            workers: u64::try_from(queue.running).expect("configured physical workers fit u64"),
            worker_limit: u64::try_from(queue.worker_limit)
                .expect("configured physical worker limit fits u64"),
            bytes: usage.bytes.load(Relaxed),
        }))
    }
}

// These types are the same original Common metadata projection. No Worker
// counter, status algorithm, runtime owner or resource permission is copied.
pub use novarocks_control_runtime::actor_turn::{
    PollerObservationSnapshot as WorkerControlPlaneSnapshot,
    PollerPhase as WorkerControlPlanePhase, PollerTimerSnapshot as WorkerControlPlaneTimerSnapshot,
    PollerWorkerSnapshot as WorkerControlPlaneWorkerSnapshot,
};

/// Execution responsibility and physical Root borrows sampled from original
/// owners. Cold directory/channel/core metadata are diagnostic, not busy work.
/// This bounded observation interval is not a cross-owner instant or an exit receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerExecutionQuiescenceSnapshot {
    pub active_tasks: u64,
    pub preparing_tasks: u64,
    pub preparing_bytes: u64,
    pub requests: u64,
    pub participations_with_execution_custody: u64,
    pub root_producers_running: u64,
    pub root_data_positions: u64,
    pub root_payload_bytes: u64,
    pub root_segments: u64,
    pub root_deliveries: u64,
    pub root_retained_reservations: u64,
    pub root_metadata_holders: u64,
    pub participation_records: u64,
    pub root_channels: u64,
    pub root_metadata_bytes: u64,
}
impl WorkerExecutionQuiescenceSnapshot {
    pub(super) fn sample(
        usage: &PreparationUsage,
        registered: usize,
        participations_with_execution_custody: u64,
        participation_records: usize,
        active_tasks: u64,
        root: crate::root_result_channel::RootOwnershipSnapshot,
    ) -> Option<Self> {
        Some(Self {
            active_tasks,
            preparing_tasks: usage.live.load(Relaxed),
            preparing_bytes: usage.bytes.load(Relaxed),
            requests: u64::try_from(registered).ok()?,
            participation_records: u64::try_from(participation_records).ok()?,
            participations_with_execution_custody,
            root_producers_running: u64::try_from(root.producers_running).ok()?,
            root_data_positions: u64::try_from(root.data_positions).ok()?,
            root_payload_bytes: u64::try_from(root.payload_bytes).ok()?,
            root_segments: u64::try_from(root.segments).ok()?,
            root_deliveries: u64::try_from(root.deliveries).ok()?,
            root_retained_reservations: u64::try_from(root.retained_reservations).ok()?,
            root_metadata_holders: u64::try_from(root.metadata_holders).ok()?,
            root_channels: u64::try_from(root.channels).ok()?,
            root_metadata_bytes: u64::try_from(root.metadata_bytes).ok()?,
        })
    }
}

/// Nonblocking original-owner observations, not a coherent instant or exit
/// receipt. Estimates cover only documented inline fields; all indirect backing
/// and allocator overhead remain unmeasured. No estimate is a capacity grant.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WorkerParticipationRetentionSnapshot {
    pub compact_participations: usize,
    pub failed_custodians: usize,
    pub decided_task_records: Option<usize>,
    pub metadata_bytes_estimate: Option<usize>,
}
impl WorkerParticipationRetentionSnapshot {
    pub(super) fn try_add(&mut self, other: Self) -> Option<()> {
        self.compact_participations = self
            .compact_participations
            .checked_add(other.compact_participations)?;
        self.failed_custodians = self
            .failed_custodians
            .checked_add(other.failed_custodians)?;
        self.decided_task_records = self
            .decided_task_records
            .zip(other.decided_task_records)
            .and_then(|(a, b)| a.checked_add(b));
        self.metadata_bytes_estimate = self
            .metadata_bytes_estimate
            .zip(other.metadata_bytes_estimate)
            .and_then(|(a, b)| a.checked_add(b));
        Some(())
    }
    pub(super) fn empty() -> Self {
        Self {
            decided_task_records: Some(0),
            metadata_bytes_estimate: Some(0),
            ..Self::default()
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WorkerProtocolRetentionSnapshot {
    pub participations: WorkerParticipationRetentionSnapshot,
    pub admission: novarocks_worker_decisions::admission::AdmissionRetentionInventory,
    pub control: novarocks_worker_decisions::control::ControlRetentionInventory,
}
