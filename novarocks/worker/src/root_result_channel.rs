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

//! One context-owned root stream. Task retirement does not close this owner.
//! ACKs retire queue capacity. Actual aliases retain their allocation and Task attribution.

// Design: ADR-0365 (docs/adr/ADR-0365-pace-exchange-and-root-input-by-retained-bytes.md)
use bytes::Bytes;
use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError, Weak};

use novarocks_execution::runtime::execution_health::{
    ExecutionExitOrigin, ExecutionExitStage, ExecutionHealth,
};
use novarocks_execution::runtime::observable::{BoundedNotification, Observable};
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution::runtime::task::io::buffer_pressure::BufferPressure;
use novarocks_execution::runtime::task::io::{
    RootFailureObservation, RootProducerState, RootResultWriteSpec,
};
use novarocks_execution_types::ordered_retained_stream::{
    OfferOutcome, OrderedRetainedStream, RetainedItemKind, RetainedStreamSnapshot, StreamError,
};
/// One read in flight plus the response still retained by the transport.
pub const ROOT_LIVE_SEND_HOLDERS: u64 = 2;
use novarocks_execution_types::root_lifetime::{RootResultLifetime, RootRetentionClose};
use novarocks_execution_types::root_result::{
    RootReadOutcome, RootResultData, RootResultEnd, RootResultRead, RootResultReply,
};
use novarocks_memory::MemoryTrackingContext;
use novarocks_result_types::{RootOutputKind, RootProfileV1};
use tokio::sync::Notify;

/// Read-only root ownership observations. Logical fields share the channel
/// lock; physical fields are independent atomic samples, not a settlement
/// receipt or a count of third-party allocations.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RootOwnershipSnapshot {
    pub channels: usize,
    pub terminal_task_records: usize,
    pub producers_running: usize,
    pub producers_exited: usize,
    pub ends_published: usize,
    pub ends_acknowledged: usize,
    pub sealed: usize,
    pub data_positions: usize,
    pub payload_bytes: usize,
    pub segments: usize,
    pub deliveries: usize,
    pub queued_bytes: usize,
    pub watermark_bytes: usize,
    pub output_blocked: usize,
    pub pool_blocked: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootOwnershipSnapshotError {
    RegistryPoisoned,
    ChannelPoisoned,
}

impl std::fmt::Display for RootOwnershipSnapshotError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::RegistryPoisoned => "root ownership registry mutex poisoned",
            Self::ChannelPoisoned => "root ownership channel mutex poisoned",
        })
    }
}
impl std::error::Error for RootOwnershipSnapshotError {}

impl RootOwnershipSnapshot {
    pub(crate) fn try_add(&mut self, other: Self) -> Option<()> {
        self.channels = self.channels.checked_add(other.channels)?;
        self.terminal_task_records = self
            .terminal_task_records
            .checked_add(other.terminal_task_records)?;
        self.producers_running = self
            .producers_running
            .checked_add(other.producers_running)?;
        self.producers_exited = self.producers_exited.checked_add(other.producers_exited)?;
        self.ends_published = self.ends_published.checked_add(other.ends_published)?;
        self.ends_acknowledged = self
            .ends_acknowledged
            .checked_add(other.ends_acknowledged)?;
        self.sealed = self.sealed.checked_add(other.sealed)?;
        self.data_positions = self.data_positions.checked_add(other.data_positions)?;
        self.payload_bytes = self.payload_bytes.checked_add(other.payload_bytes)?;
        self.segments = self.segments.checked_add(other.segments)?;
        self.deliveries = self.deliveries.checked_add(other.deliveries)?;
        self.queued_bytes = self.queued_bytes.checked_add(other.queued_bytes)?;
        self.watermark_bytes = self.watermark_bytes.checked_add(other.watermark_bytes)?;
        self.output_blocked = self.output_blocked.checked_add(other.output_blocked)?;
        self.pool_blocked = self.pool_blocked.checked_add(other.pool_blocked)?;

        Some(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootChannelError {
    Identity,
    UnknownRoot,
    Closed,
    Capacity(RootCapacityRefusal),

    Backing(novarocks_execution_types::failure::SharedFailureCause),
    Observable(novarocks_execution::runtime::observable::ObservableCapacityError),
    Execution(novarocks_execution::runtime::task::ExecutionFailure),
    Record(novarocks_execution_types::root_result::RootResultError),
    Lifetime(novarocks_execution_types::root_lifetime::RootLifetimeError),
    ForeignBuilder,

    Producer,
    Payload,
    Stream(StreamError),
}
#[derive(Debug)]
enum RootProducerFailure {
    RowCount { committed: u64, requested: u64 },
    ExitedWithoutEnd,
}
impl std::fmt::Display for RootProducerFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::RowCount {
                committed,
                requested,
            } => write!(
                f,
                "root output row count exceeds its u64 carrier: {committed} + {requested}"
            ),
            Self::ExitedWithoutEnd => f.write_str("root producer exited without publishing End"),
        }
    }
}
impl std::error::Error for RootProducerFailure {}
impl novarocks_execution_types::failure::FailureProjection for RootProducerFailure {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        match self {
            Self::RowCount {
                committed,
                requested,
            } => FailureFact::new(FailureClass::Representation, R::RootOutputRowCount.reason())
                .with_representation(RepresentationFacts {
                    boundary: RepresentationBoundary::MinimumUnit,
                    layout: RepresentationLayout {
                        domain: domain::WORKER,
                        code: std::num::NonZeroU16::new(1).unwrap(),
                    },
                    required: u64::try_from(u128::from(*committed) + u128::from(*requested)).ok(),
                    extent_limit: Some(u64::MAX),
                    representable_prefix: None,
                }),
            Self::ExitedWithoutEnd => FailureFact::new(
                FailureClass::Invariant,
                R::RootProducerExitedWithoutEnd.reason(),
            ),
        }
    }
}

impl std::fmt::Display for RootChannelError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stream(error) => error.fmt(f),
            _ => write!(f, "bounded root channel rejected operation: {self:?}"),
        }
    }
}
impl std::error::Error for RootChannelError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Stream(cause) => Some(cause),
            Self::Capacity(cause) => Some(cause),
            Self::Backing(cause) => Some(cause),
            Self::Observable(cause) => Some(cause),
            Self::Execution(cause) => Some(cause),
            Self::Record(cause) => Some(cause),
            Self::Lifetime(cause) => Some(cause),
            _ => None,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootChannelError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::*;
        let (class, reason) = match self {
            Self::Stream(cause) => return cause.failure_fact(),
            Self::Capacity(cause) => return cause.failure_fact(),
            Self::Backing(cause) => return cause.failure_fact(),
            Self::Observable(cause) => return cause.failure_fact(),
            Self::Execution(cause) => return cause.failure_fact(),
            Self::Record(cause) => return cause.failure_fact(),
            Self::Lifetime(cause) => return cause.failure_fact(),
            Self::Closed => return FailureFact::stop_observation(R::RootChannelClosed.reason()),
            Self::Identity => (FailureClass::Data, R::RootReadIdentity),
            Self::UnknownRoot => (FailureClass::Data, R::RootReadUnknown),
            Self::Producer => (FailureClass::Invariant, R::RootProducerContract),
            Self::Payload => (FailureClass::Invariant, R::RootPayloadContract),

            Self::ForeignBuilder => (FailureClass::Invariant, R::RootForeignBuilder),
        };
        FailureFact::new(class, reason.reason())
    }
}
impl RootChannelError {
    /// The writer could not grow its unpublished segment.
    pub fn segment_backing(requested: usize, source: std::collections::TryReserveError) -> Self {
        Self::reserve_backing(
            "segment",
            novarocks_execution_types::failure::ResourceDimension::Bytes,
            requested,
            source,
        )
    }
    /// The producer's row total no longer fits the carrier of End.
    pub fn row_count(committed: u64, requested: u64) -> Self {
        Self::Execution(
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                RootProducerFailure::RowCount {
                    committed,
                    requested,
                },
            ),
        )
    }
    pub fn into_execution(self) -> novarocks_execution::runtime::task::ExecutionFailure {
        match self {
            Self::Execution(cause) => cause,
            other => novarocks_execution::runtime::task::ExecutionFailure::from_domain(other),
        }
    }
    fn coverage(cause: novarocks_memory::lane::CoverageError) -> Self {
        Self::Execution(
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                novarocks_memory_failure::CoverageFailure(cause),
            ),
        )
    }

    fn reserve_backing(
        operation: &'static str,
        dimension: novarocks_execution_types::failure::ResourceDimension,
        requested: usize,
        source: std::collections::TryReserveError,
    ) -> Self {
        Self::Backing(novarocks_execution_types::failure::SharedFailureCause::new(
            RootBackingRefusal {
                operation,
                dimension,
                requested,
                source,
            },
        ))
    }
}
/// A refusal of a live send position or actual backing coverage.
/// It grants no allocation authority and makes no physical allocation claim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootCapacityRefusal(novarocks_execution_types::failure::ResourceFacts);
impl RootCapacityRefusal {
    pub const fn resource_facts(&self) -> novarocks_execution_types::failure::ResourceFacts {
        self.0
    }

    fn positions(limit: usize, committed: usize) -> Self {
        Self::facts(
            novarocks_execution_types::failure::ResourceDimension::Positions,
            Some(1),
            Some(limit),
            Some(committed),
            Some(novarocks_execution_types::failure::ResourceScope::Task),
        )
    }

    fn facts(
        dimension: novarocks_execution_types::failure::ResourceDimension,
        requested: Option<usize>,
        limit: Option<usize>,
        committed: Option<usize>,
        scope: Option<novarocks_execution_types::failure::ResourceScope>,
    ) -> Self {
        use novarocks_execution_types::failure::*;
        Self(ResourceFacts {
            dimension,
            request_scope: Some(ResourceScope::Request),
            constraint_scope: scope,
            requested: requested.and_then(|n| u64::try_from(n).ok()),
            required_growth: None,
            limit: limit.and_then(|n| u64::try_from(n).ok()),
            committed: committed.and_then(|n| u64::try_from(n).ok()),
            live: None,
        })
    }
}
impl std::fmt::Display for RootCapacityRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "root capacity refused {:?}: requested={:?} committed={:?} limit={:?}",
            self.0.dimension, self.0.requested, self.0.committed, self.0.limit
        )
    }
}
impl std::error::Error for RootCapacityRefusal {}
impl novarocks_execution_types::failure::FailureProjection for RootCapacityRefusal {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Resource,
            crate::failure_reason::WorkerFailureReason::RootCapacity.reason(),
        )
        .with_resource(self.0)
    }
}
#[derive(Debug)]
struct RootBackingRefusal {
    operation: &'static str,
    dimension: novarocks_execution_types::failure::ResourceDimension,
    requested: usize,
    source: std::collections::TryReserveError,
}
impl std::fmt::Display for RootBackingRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "root {} backing could not reserve {} {:?}: {}",
            self.operation, self.requested, self.dimension, self.source
        )
    }
}
impl std::error::Error for RootBackingRefusal {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
impl novarocks_execution_types::failure::FailureProjection for RootBackingRefusal {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::*;
        FailureFact::new(
            FailureClass::Resource,
            crate::failure_reason::WorkerFailureReason::RootBackingReservation.reason(),
        )
        .with_resource(ResourceFacts {
            dimension: self.dimension,
            requested: u64::try_from(self.requested).ok(),
            request_scope: Some(ResourceScope::Request),
            constraint_scope: None,
            required_growth: None,
            limit: None,
            live: None,
            committed: None,
        })
    }
}
impl From<StreamError> for RootChannelError {
    fn from(error: StreamError) -> Self {
        Self::Stream(error)
    }
}

const ROOT_WRITABLE_ENTRIES: usize = 2;
const ROOT_NOTIFICATION_PHASES: usize = 2 + 4 * ROOT_WRITABLE_ENTRIES;
type RootMetadataPanic = Box<dyn std::any::Any + Send + 'static>;
#[derive(Clone, Copy, Default, Eq, PartialEq)]
enum RootMetadataPhase {
    #[default]
    NotStarted,
    Started,
    Exited,
    Unresolved,
}
#[derive(Default)]
struct RootMetadataFault {
    primary: Option<std::mem::ManuallyDrop<RootMetadataPanic>>,
    secondary: Option<std::mem::ManuallyDrop<RootMetadataPanic>>,
}
struct RootNotificationWork {
    batch: BoundedNotification<ROOT_WRITABLE_ENTRIES>,
    phases: [RootMetadataPhase; ROOT_NOTIFICATION_PHASES],
    faults: [RootMetadataFault; ROOT_NOTIFICATION_PHASES],
    failed: bool,
}
impl Default for RootNotificationWork {
    fn default() -> Self {
        Self {
            batch: BoundedNotification::new(),
            phases: [RootMetadataPhase::NotStarted; ROOT_NOTIFICATION_PHASES],
            faults: std::array::from_fn(|_| RootMetadataFault::default()),
            failed: false,
        }
    }
}
impl RootNotificationWork {
    fn run(
        &mut self,
        owner: &PhysicalOwners,
        phase: usize,
        action: impl FnOnce(&mut BoundedNotification<ROOT_WRITABLE_ENTRIES>),
    ) -> bool {
        if self.phases[phase] != RootMetadataPhase::NotStarted {
            return false;
        }
        self.phases[phase] = RootMetadataPhase::Started;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| action(&mut self.batch))) {
            Ok(()) => {
                self.phases[phase] = RootMetadataPhase::Exited;
                true
            }
            Err(payload) => {
                self.phases[phase] = RootMetadataPhase::Unresolved;
                self.failed = true;
                // Save the original opaque before publishing neutral health or
                // attempting its one foreign destructor. It never enters Task.
                self.faults[phase].primary = Some(std::mem::ManuallyDrop::new(payload));
                owner.report_metadata_fault(false);
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| unsafe {
                    std::mem::ManuallyDrop::drop(self.faults[phase].primary.as_mut().unwrap());
                }));
                // A destructor that unwound leaves an invalid shell, never an
                // object which may be moved out or implicitly destroyed again.
                unsafe { std::ptr::write(&mut self.faults[phase].primary, None) };
                if let Err(secondary) = result {
                    self.faults[phase].secondary = Some(std::mem::ManuallyDrop::new(secondary));
                }
                false
            }
        }
    }
    fn notify(&mut self, owner: &PhysicalOwners) {
        self.run(owner, 0, |_| owner.changed.notify_waiters());
        let mut snapshot_valid = true;
        self.run(owner, 1, |batch| {
            if owner.writable.snapshot_bounded_notification(batch).is_err() {
                snapshot_valid = false;
            }
        });
        if !snapshot_valid {
            self.phases[1] = RootMetadataPhase::Unresolved;
            self.failed = true;
            owner.report_metadata_fault(true);
        }
        for index in 0..ROOT_WRITABLE_ENTRIES {
            if !self.batch.occupied(index) {
                continue;
            }
            let base = 2 + 4 * index;
            self.run(owner, base, |batch| batch.invoke(index));
            // Call unwind does not invalidate its still-owned callback. Its
            // captured owners are independently destroyed exactly once.
            if !self.run(owner, base + 1, |batch| batch.drop_callback(index)) {
                continue;
            }
            // A callback destructor unknown must keep its original registration
            // position and backing; another entry remains independently safe.
            if !self.run(owner, base + 2, |batch| batch.drop_registration(index)) {
                continue;
            }
            self.run(owner, base + 3, |batch| batch.drop_retained_owner(index));
        }
        if !self.failed {
            self.batch.reset_after_exit();
            self.phases.fill(RootMetadataPhase::NotStarted);
        }
    }
}
struct RootWritableNotification {
    work: Option<RootNotificationWork>,
    failed: bool,
    self_pin: Option<Arc<PhysicalOwners>>,
    running: bool,
    pending: bool,
}
impl Default for RootWritableNotification {
    fn default() -> Self {
        Self {
            work: Some(RootNotificationWork::default()),
            failed: false,
            self_pin: None,
            running: false,
            pending: false,
        }
    }
}
/// One synchronous borrower of the channel's existing finite notification
/// storage. Drop only returns inert ManuallyDrop fields to that original slot.
/// It never invokes a callback, disposes opaque, or drops a foreign holder.
struct RootNotificationRun {
    owner: Arc<PhysicalOwners>,
    work: Option<RootNotificationWork>,
    completed: bool,
}
impl Drop for RootNotificationRun {
    fn drop(&mut self) {
        let failed = !self.completed || self.work.as_ref().is_some_and(|work| work.failed);
        {
            let mut slot = self
                .owner
                .notification
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            slot.failed |= failed;
            slot.work = self.work.take();
            if failed {
                slot.running = false;
                // Unknown foreign work retains its original self pin and
                // physical notification position.
            }
        }
        if !self.completed {
            self.owner.report_metadata_fault(true);
        }
        // Healthy per-pass return does not release notification ownership:
        // pending work is decided by the same gate before the final release.
    }
}

struct PhysicalOwners {
    task: novarocks_execution_types::TaskIdentity,
    health: Arc<ExecutionHealth>,
    notification: Mutex<RootWritableNotification>,
    metadata_notification_held: AtomicBool,
    // One fixed driver I/O wake; it owns no Root read or physical-exit proof.
    exit_waker: OnceLock<std::task::Waker>,
    // Canonical producer facts live with the original physical exit record,
    // so an output observer never infers exit from a dead channel Weak.
    producer_started: AtomicBool,
    producer_exited: AtomicBool,
    closed: AtomicBool,
    seal_in_progress: AtomicBool,
    segments: AtomicUsize,
    deliveries: AtomicUsize,

    producer_holders: AtomicUsize,
    changed: Notify,
    writable: Arc<Observable>,
    memory: Option<MemoryTrackingContext>,

    #[cfg(test)]
    test_checkpoint: OnceLock<Arc<dyn Fn(RootNotificationTestPoint) + Send + Sync>>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RootNotificationTestPoint {
    OwnerExitCommitted,
    NotificationPassReturned,
}

/// Physical lifetime of the producer and its readiness callbacks. A blocked
/// destructor must keep the original NodeExecution alive after producer exit.
#[must_use]
pub struct RootProducerHolder(Arc<PhysicalOwners>);
impl Drop for RootProducerHolder {
    fn drop(&mut self) {
        self.0.exit_and_wake(|| {
            self.0.producer_holders.fetch_sub(1, Ordering::AcqRel);
        });
    }
}
impl PhysicalOwners {
    fn report_metadata_fault(&self, invariant: bool) {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_types::failure::{FailureClass, FailureFact};
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.task,
                phase: novarocks_execution_types::TaskFailurePhase::Execution,
            },
            ExecutionExitStage::Cleanup,
            FailureFact::new(
                if invariant {
                    FailureClass::Invariant
                } else {
                    FailureClass::Unexpected
                },
                if invariant {
                    R::RootMetadataNotificationInvariant.reason()
                } else {
                    R::RootMetadataNotification.reason()
                },
            ),
        );
    }
    // Only private, inert owner-counter/state mutations may run under this
    // gate. No callback, payload destruction, or foreign owner Drop runs here.
    fn arm_notification_locked(self: &Arc<Self>, slot: &mut RootWritableNotification) -> bool {
        if slot.failed {
            return false;
        }
        slot.pending = true;
        if slot.running {
            return false;
        }
        slot.running = true;
        self.metadata_notification_held
            .store(true, Ordering::Release);
        slot.self_pin = Some(self.clone());
        true
    }
    fn arm_exit(self: &Arc<Self>, exit: impl FnOnce()) -> bool {
        let mut slot = self.notification.lock().unwrap_or_else(|p| p.into_inner());
        let drive = self.arm_notification_locked(&mut slot);
        // The physical owner cannot disappear before notification ownership
        // has been installed, nor can a drainer consume this handoff first.
        exit();
        drive
    }
    fn exit_and_wake(self: &Arc<Self>, exit: impl FnOnce()) {
        let drive = self.arm_exit(exit);
        #[cfg(test)]
        self.checkpoint(RootNotificationTestPoint::OwnerExitCommitted);
        if drive {
            self.drain_notifications();
        }
    }
    #[cfg(test)]
    fn checkpoint(&self, point: RootNotificationTestPoint) {
        if let Some(checkpoint) = self.test_checkpoint.get() {
            checkpoint(point);
        }
    }
    fn wake(self: &Arc<Self>) {
        let drive = {
            let mut slot = self.notification.lock().unwrap_or_else(|p| p.into_inner());
            self.arm_notification_locked(&mut slot)
        };
        if drive {
            self.drain_notifications();
        }
    }
    fn drain_notifications(self: &Arc<Self>) {
        loop {
            let work = {
                let mut slot = self.notification.lock().unwrap_or_else(|p| p.into_inner());
                if slot.failed {
                    slot.running = false;
                    return;
                }
                slot.pending = false;
                slot.work.take()
            };
            let mut run = RootNotificationRun {
                owner: self.clone(),
                work,
                completed: false,
            };
            if let Some(work) = run.work.as_mut() {
                work.notify(self);
            } else {
                self.report_metadata_fault(true);
            }
            let failed = run.work.as_ref().is_none_or(|work| work.failed);
            run.completed = run.work.is_some();
            drop(run);
            #[cfg(test)]
            self.checkpoint(RootNotificationTestPoint::NotificationPassReturned);
            if failed {
                return;
            }
            let pin = {
                let mut slot = self.notification.lock().unwrap_or_else(|p| p.into_inner());
                if slot.pending {
                    // One continuous physical owner covers every coalesced
                    // pass. There is no idle gap between callbacks.
                    continue;
                }
                slot.running = false;
                self.metadata_notification_held
                    .store(false, Ordering::Release);
                slot.self_pin.take()
            };
            // This method still strongly owns PhysicalOwners, so releasing
            // its healthy pin cannot run its final destructor under the gate.
            drop(pin);
            if let Some(waker) = self.exit_waker.get() {
                waker.wake_by_ref();
            }
            return;
        }
    }
}
struct PhysicalSegmentPosition(Arc<PhysicalOwners>);
impl Drop for PhysicalSegmentPosition {
    fn drop(&mut self) {
        self.0.exit_and_wake(|| {
            self.0.segments.fetch_sub(1, Ordering::AcqRel);
        });
    }
}

/// The actual vector follows its last alias, independently of queue occupancy.
pub struct RootSegmentBuilder {
    backing: Vec<u8>,
    active: ActiveBuilderPosition,
    position: PhysicalSegmentPosition,
}
impl RootSegmentBuilder {
    pub fn output_at(&mut self, offset: usize) -> Result<&mut [u8], RootChannelError> {
        if offset > self.backing.len() || offset >= RootProfileV1::SEGMENT_BYTES {
            return Err(RootChannelError::Payload);
        }
        let end = offset
            .checked_add(RootProfileV1::EMIT_BYTES_PER_TURN)
            .ok_or(RootChannelError::Payload)?
            .min(RootProfileV1::SEGMENT_BYTES);
        if self.backing.len() < end {
            self.reserve_output(end)?;
            self.backing.resize(end, 0);
        }
        Ok(&mut self.backing[offset..end])
    }
    fn reserve_output(&mut self, end: usize) -> Result<(), RootChannelError> {
        self.backing
            .try_reserve(end - self.backing.len())
            .map_err(|source| {
                RootChannelError::reserve_backing(
                    "segment",
                    novarocks_execution_types::failure::ResourceDimension::Bytes,
                    end,
                    source,
                )
            })
    }
    pub fn capacity_bytes(&self) -> usize {
        self.backing.capacity()
    }
}

struct ActiveBuilderPosition(Option<Weak<RootResultChannel>>);
impl Drop for ActiveBuilderPosition {
    fn drop(&mut self) {
        if let Some(channel) = self.0.take().and_then(|channel| channel.upgrade()) {
            channel.state.lock().unwrap().active_builder = false;
            channel.physical.wake();
        }
    }
}

/// One retained segment. The newest one stays open until a reader is offered
/// it, so that small batches nobody has read yet share one segment.
struct QueuedData {
    sequence: NonZeroU64,
    body: SegmentBody,
    /// Actual allocation, not the encoded length.
    capacity: usize,
    /// Set when End was published together with this segment.
    end: Option<RootResultEnd>,
}
enum SegmentBody {
    Open(Vec<u8>),
    Frozen(Bytes),
}
impl QueuedData {
    /// The first offer fixes the content. Every replay shares it.
    fn freeze(&mut self) -> Bytes {
        if let SegmentBody::Open(bytes) = &mut self.body {
            self.body = SegmentBody::Frozen(Bytes::from(std::mem::take(bytes)));
        }
        match &self.body {
            SegmentBody::Frozen(bytes) => bytes.clone(),
            SegmentBody::Open(_) => unreachable!("an offered segment is frozen"),
        }
    }
}

struct ChannelState {
    stream: OrderedRetainedStream,
    payloads: VecDeque<QueuedData>,
    retiring_payloads: Option<VecDeque<QueuedData>>,
    queued_bytes: usize,
    output_blocked: bool,
    pool_blocked: bool,
    lifetime: RootResultLifetime,
    node_execution_owned: bool,
    finishing: bool,
    failed: Option<RootFailureObservation>,
    /// The writer is gone. Published segments stay readable.
    stopped: bool,
    output_rows: u64,
    active_builder: bool,
}

struct Retirement {
    accepted: u64,
    #[cfg(novarocks_dev_controls)]
    first: u64,
    count: usize,
    #[cfg(novarocks_dev_controls)]
    queued: usize,
    #[cfg(novarocks_dev_controls)]
    at: std::time::Instant,
}

impl ChannelState {
    /// The open tail, when no reader was offered it and `added` more bytes
    /// still fit one segment.
    fn extensible_tail(&mut self, added: usize) -> Option<(&mut Vec<u8>, &mut usize)> {
        let offered = self.stream.snapshot().offered_through;
        let tail = self.payloads.back_mut()?;
        if tail.sequence.get() <= offered {
            return None;
        }
        match &mut tail.body {
            SegmentBody::Open(bytes) if bytes.len() + added <= RootProfileV1::SEGMENT_BYTES => {
                Some((bytes, &mut tail.capacity))
            }
            _ => None,
        }
    }

    fn acknowledge_and_retire(&mut self, consumed: u64) -> Result<Retirement, RootChannelError> {
        let ack = self.stream.acknowledge(consumed)?;
        let count = ack.retired_data_positions;
        // An earlier reader may still be releasing its acknowledged prefix.
        // Only the current transition retires bytes, once per queue entry.
        let start = self.payloads.len() - self.stream.snapshot().data_positions - count;
        #[cfg(novarocks_dev_controls)]
        let mut first = 0;
        if count > 0 {
            #[cfg(novarocks_dev_controls)]
            {
                first = self.payloads[start].sequence.get();
            }
            for entry in self.payloads.range(start..start + count) {
                self.queued_bytes -= entry.capacity;
            }
        }
        Ok(Retirement {
            accepted: ack.accepted_consumed,
            #[cfg(novarocks_dev_controls)]
            first,
            count,
            #[cfg(novarocks_dev_controls)]
            queued: self.queued_bytes,
            #[cfg(novarocks_dev_controls)]
            at: std::time::Instant::now(),
        })
    }
}

/// Observe the original channel without retaining a segment or send position.
pub struct RootPhysicalExitObservation {
    original: Arc<PhysicalOwners>,
}
impl RootPhysicalExitObservation {
    pub fn identity(&self) -> novarocks_execution_types::TaskIdentity {
        self.original.task
    }
    pub fn belongs_to(&self, channel: &RootResultChannel) -> bool {
        Arc::ptr_eq(&self.original, &channel.physical)
    }
    /// A sealed source cannot admit a later producer/read. Every condition is
    /// an actual original owner observation, including after the channel exits.
    pub fn output_exited(&self) -> bool {
        self.original.closed.load(Ordering::Acquire)
            && !self.original.seal_in_progress.load(Ordering::Acquire)
            && (!self.original.producer_started.load(Ordering::Acquire)
                || self.original.producer_exited.load(Ordering::Acquire))
            && self.original.segments.load(Ordering::Acquire) == 0
            && self.original.deliveries.load(Ordering::Acquire) == 0
            && self.original.producer_holders.load(Ordering::Acquire) == 0
            && !self
                .original
                .metadata_notification_held
                .load(Ordering::Acquire)
    }
}

pub struct RootResultChannel {
    #[cfg(novarocks_dev_controls)]
    progress: OnceLock<(
        Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        std::time::Instant,
    )>,
    spec: RootResultWriteSpec,
    pressure: BufferPressure,
    physical: Arc<PhysicalOwners>,
    state: Mutex<ChannelState>,
}
impl RootResultChannel {
    #[cfg(novarocks_dev_controls)]
    pub fn observe_queue(
        &self,
        observer: Arc<dyn novarocks_execution::runtime::exchange::TestEventObserver>,
        origin: std::time::Instant,
    ) {
        self.progress
            .set((observer, origin))
            .expect("original Root progress observation");
    }

    #[cfg(novarocks_dev_controls)]
    fn record_progress(
        &self,
        event: &str,
        sequence: u64,
        accepted: u64,
        at: std::time::Instant,
        queued_bytes: usize,
    ) {
        let Some((observer, origin)) = self.progress.get() else {
            return;
        };
        if !observer.is_active() {
            return;
        }
        let task = self.spec.task;
        let execution = task.query_execution_id();
        let q = execution.query_id();
        observer.observe(&format!("{} execution_id={}:{}:{} backend={} stage={} task={} event={event} sequence={sequence} accepted_consumed={accepted} at_ns={} queued_bytes={queued_bytes} watermark_bytes={}",
            novarocks_observation_markers::ROOT_QUEUE_PROGRESS,
            q.high(),q.low(),execution.attempt_id().get(),task.worker_process_id(),task.stage_id().get(),task.task_id().get(),at.saturating_duration_since(*origin).as_nanos(),self.watermark()));
    }

    // One installed producer bridge and one scoped host observer. Driver
    // readiness lives in the separate RootInputAuthority registry.
    const WRITABLE_CALLBACK_CAPACITY: usize = ROOT_WRITABLE_ENTRIES;

    pub fn try_open(
        spec: RootResultWriteSpec,
        watermark: usize,
        health: Arc<ExecutionHealth>,
    ) -> Result<Arc<Self>, RootChannelError> {
        Self::try_open_with_memory(spec, watermark, health, None)
    }
    pub fn try_open_with_memory(
        spec: RootResultWriteSpec,
        watermark: usize,
        health: Arc<ExecutionHealth>,
        binding: Option<&QueryMemoryBinding>,
    ) -> Result<Arc<Self>, RootChannelError> {
        if binding.is_some_and(|binding| binding.execution() != spec.task.query_execution_id()) {
            return Err(RootChannelError::Identity);
        }
        let memory = binding
            .map(QueryMemoryBinding::memory_context)
            .map(|scope| scope.open_child("RootResult"))
            .transpose()
            .map_err(RootChannelError::coverage)?;
        let source = memory.clone();
        let create = move || {
            let stream = OrderedRetainedStream::new();
            let payloads = VecDeque::new();
            let physical = Arc::new(PhysicalOwners {
                task: spec.task,
                health,
                notification: Mutex::new(RootWritableNotification::default()),
                metadata_notification_held: AtomicBool::new(false),
                exit_waker: OnceLock::new(),
                producer_started: AtomicBool::new(false),
                producer_exited: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                seal_in_progress: AtomicBool::new(false),
                segments: AtomicUsize::new(0),
                deliveries: AtomicUsize::new(0),

                producer_holders: AtomicUsize::new(0),
                changed: Notify::new(),
                writable: Arc::new(
                    Observable::try_bounded(Self::WRITABLE_CALLBACK_CAPACITY)
                        .map_err(RootChannelError::Observable)?,
                ),
                memory,

                #[cfg(test)]
                test_checkpoint: OnceLock::new(),
            });

            drop(physical.notification.lock().unwrap());
            let channel = Arc::new(Self {
                #[cfg(novarocks_dev_controls)]
                progress: OnceLock::new(),
                state: Mutex::new(ChannelState {
                    lifetime: RootResultLifetime::new(spec.task),
                    stream,
                    payloads,
                    retiring_payloads: None,
                    queued_bytes: 0,
                    output_blocked: false,
                    pool_blocked: false,
                    node_execution_owned: false,
                    finishing: false,
                    failed: None,
                    stopped: false,
                    output_rows: 0,
                    active_builder: false,
                }),
                spec,
                pressure: BufferPressure::new(watermark),
                physical,
            });
            // Initialize Darwin's lazy mutex before this Arc can be shared. A
            // racing first lock would temporarily allocate multiple candidates.
            drop(channel.state.lock().unwrap());
            Ok(channel)
        };
        match source {
            Some(origin) => origin.run(create).map_err(RootChannelError::coverage)?,
            None => create(),
        }
    }
    pub fn spec(&self) -> &RootResultWriteSpec {
        &self.spec
    }
    pub fn memory_context(&self) -> Option<&MemoryTrackingContext> {
        self.physical.memory.as_ref()
    }

    fn run_owned<T>(&self, create: impl FnOnce() -> T) -> Result<T, RootChannelError> {
        match self.memory_context() {
            Some(scope) => scope.run(create).map_err(RootChannelError::coverage),
            None => Ok(create()),
        }
    }

    /// Checks the Root lifetime and original memory limit before publication.
    pub fn accept_delivery(&self) -> Result<(), RootChannelError> {
        let state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() || state.failed.is_some() || state.lifetime.end().is_some()
        {
            return Err(RootChannelError::Closed);
        }
        self.check_memory_limit()
    }

    pub fn check_memory_limit(&self) -> Result<(), RootChannelError> {
        if let Some(scope) = self.memory_context() {
            scope.check_limit().map_err(|cause| {
                RootChannelError::Execution(
                    novarocks_execution::runtime::task::ExecutionFailure::task_memory_limit(
                        scope, cause,
                    ),
                )
            })?;
        }
        Ok(())
    }

    #[cfg(novarocks_dev_controls)]
    pub fn notification_pending(&self) -> bool {
        self.physical
            .metadata_notification_held
            .load(Ordering::Acquire)
    }
    pub fn hold_producer(&self) -> Result<RootProducerHolder, RootChannelError> {
        let state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        self.physical
            .producer_holders
            .fetch_add(1, Ordering::AcqRel);
        Ok(RootProducerHolder(self.physical.clone()))
    }
    /// Whether the retained segments leave room for one more. The answer is
    /// also what the output-blocked gauge reports.
    pub fn below_watermark(&self) -> bool {
        let mut state = self.state.lock().unwrap();
        let writable = self.pressure.writable(state.queued_bytes);
        state.output_blocked = !writable;
        writable
    }
    pub fn observe_pool_wait(&self, blocked: bool) {
        self.state.lock().unwrap().pool_blocked = blocked;
    }
    pub fn queued_bytes(&self) -> usize {
        self.state.lock().unwrap().queued_bytes
    }
    pub fn watermark(&self) -> usize {
        self.pressure.watermark()
    }

    pub fn writable_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.physical.writable)
    }
    /// Called by the creation transaction after the exact context takes this
    /// channel. A provisional preparation channel is never a readable route.
    pub fn mark_node_execution_owned(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        state.node_execution_owned = true;
        self.try_handoff(&mut state);
        Ok(())
    }
    pub fn start_producer(self: &Arc<Self>) -> Result<RootProducerExit, RootChannelError> {
        let state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        if self.physical.producer_started.load(Ordering::Acquire) {
            return Err(RootChannelError::Producer);
        }
        self.physical
            .producer_started
            .store(true, Ordering::Release);
        Ok(RootProducerExit {
            channel: Arc::clone(self),
        })
    }
    pub fn note_rows(&self, rows: u64) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() || state.finishing || state.failed.is_some() {
            return Err(RootChannelError::Closed);
        }
        let Some(total) = state.output_rows.checked_add(rows) else {
            use novarocks_execution_types::failure::FailureProjection;
            let failure = RootProducerFailure::RowCount {
                committed: state.output_rows,
                requested: rows,
            };
            // This local integer-only author freezes its own neutral facts.
            // The original source is created and handed off once outside the
            // lock; retained channel metadata never owns an error occurrence.
            state.failed = Some(RootFailureObservation::new(
                failure.failure_fact(),
                novarocks_execution_types::status::SafeDetail::truncating(
                    "root output row count exceeds its u64 carrier",
                ),
            ));
            drop(state);
            return Err(RootChannelError::Execution(
                novarocks_execution::runtime::task::ExecutionFailure::from_domain(failure),
            ));
        };
        self.check_memory_limit()?;
        state.output_rows = total;
        Ok(())
    }
    pub fn request_finish(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        self.check_memory_limit()?;
        state.finishing = true;
        drop(state);
        self.physical.wake();
        Ok(())
    }
    pub fn is_closed(&self) -> bool {
        !self.state.lock().unwrap().lifetime.allows_read()
    }
    pub fn producer_state(&self) -> RootProducerState {
        let state = self.state.lock().unwrap();
        if let Some(observation) = &state.failed {
            return RootProducerState::Failed(observation.clone());
        }
        if !state.lifetime.allows_read() {
            return RootProducerState::AwaitTerminalControl;
        }
        if state.lifetime.root_finished() {
            RootProducerState::NodeExecutionHeld
        } else if state.finishing {
            RootProducerState::Finishing
        } else {
            RootProducerState::Accepting
        }
    }
    pub fn try_segment(self: &Arc<Self>) -> Result<Option<RootSegmentBuilder>, RootChannelError> {
        self.start_segment(false)
    }
    pub fn first_segment(self: &Arc<Self>) -> Result<RootSegmentBuilder, RootChannelError> {
        self.start_segment(true)?.ok_or(RootChannelError::Producer)
    }
    fn start_segment(
        self: &Arc<Self>,
        admitted: bool,
    ) -> Result<Option<RootSegmentBuilder>, RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if self.spec.contract.kind() == RootOutputKind::CountOnly {
            return Err(RootChannelError::Payload);
        }
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        if state.failed.is_some() || state.lifetime.end().is_some() {
            return Err(RootChannelError::Producer);
        }
        if state.active_builder {
            return Ok(None);
        }
        state.output_blocked = !admitted && !self.pressure.writable(state.queued_bytes);
        if state.output_blocked {
            return Ok(None);
        }
        self.physical.segments.fetch_add(1, Ordering::AcqRel);
        state.active_builder = true;
        drop(state);
        // Allocation failure destroys real owners and invokes readiness
        // callbacks. No such callback may run under the channel mutex.
        let builder = RootSegmentBuilder {
            backing: Vec::new(),
            position: PhysicalSegmentPosition(Arc::clone(&self.physical)),
            active: ActiveBuilderPosition(Some(Arc::downgrade(self))),
        };
        Ok(Some(builder))
    }
    /// Publish encoded bytes, End with the total row count, or both. On
    /// success `segment` is empty and may keep its allocation for reuse.
    ///
    /// The bytes join the newest segment while no reader was offered it and
    /// the result fits one segment. Otherwise they become the next segment.
    /// The check, the copy and the sequence change happen under one lock, so
    /// a reader sees either the old segment or the complete new one. A failed
    /// call leaves the published content, sequences and End unchanged.
    pub fn publish(&self, segment: &mut Vec<u8>, end: Option<u64>) -> Result<(), RootChannelError> {
        let added = segment.len();
        if added > RootProfileV1::SEGMENT_BYTES
            || (added != 0 && self.spec.contract.kind() == RootOutputKind::CountOnly)
            || (added == 0 && end.is_none())
        {
            return Err(RootChannelError::Payload);
        }
        let mut guard = self.state.lock().unwrap();
        let state = &mut *guard;
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        if state.stopped || state.lifetime.end().is_some() {
            return Err(RootChannelError::Producer);
        }
        let terminal = |sequence: Option<u64>| {
            sequence.map(|sequence| RootResultEnd {
                sequence: NonZeroU64::new(sequence).expect("published sequences start at one"),
                output_rows: end.expect("End carries the producer's row count"),
            })
        };
        let (published, extended) = if let Some((tail, capacity)) = state.extensible_tail(added) {
            let needed = tail.len() + added;
            if needed > tail.capacity() {
                let target = needed
                    .max(tail.capacity().saturating_mul(2))
                    .min(RootProfileV1::SEGMENT_BYTES);
                tail.try_reserve_exact(target - tail.len())
                    .map_err(|source| {
                        RootChannelError::reserve_backing(
                            "segment",
                            novarocks_execution_types::failure::ResourceDimension::Bytes,
                            target,
                            source,
                        )
                    })?;
            }
            let grown = tail.capacity() - *capacity;
            *capacity += grown;
            state.queued_bytes += grown;
            self.check_memory_limit()?;
            let range = state.stream.extend_tail(added, end.is_some())?;
            let tail = state.payloads.back_mut().expect("extensible tail");
            let SegmentBody::Open(bytes) = &mut tail.body else {
                unreachable!("extensible tail is open")
            };
            bytes.extend_from_slice(segment);
            segment.clear();
            tail.end = terminal(range.end_sequence);
            (range, true)
        } else if added == 0 {
            let prepared = state.stream.prepare_end()?;
            self.check_memory_limit()?;
            (state.stream.commit(prepared)?, false)
        } else {
            state.payloads.try_reserve(1).map_err(|source| {
                RootChannelError::reserve_backing(
                    "payload queue",
                    novarocks_execution_types::failure::ResourceDimension::Items,
                    1,
                    source,
                )
            })?;
            let prepared = state.stream.prepare_data(added, end.is_some())?;
            self.check_memory_limit()?;
            let range = state.stream.commit(prepared)?;
            let bytes = std::mem::take(segment);
            let capacity = bytes.capacity();
            state.payloads.push_back(QueuedData {
                sequence: NonZeroU64::new(range.data_sequence.expect("Data was published"))
                    .expect("published sequences start at one"),
                body: SegmentBody::Open(bytes),
                capacity,
                end: terminal(range.end_sequence),
            });
            state.queued_bytes += capacity;
            (range, false)
        };
        if let Some(end) = terminal(published.end_sequence) {
            state
                .lifetime
                .end_published(end)
                .map_err(RootChannelError::Lifetime)?;
            state.output_blocked = false;
            state.pool_blocked = false;
        }
        #[cfg(novarocks_dev_controls)]
        let position = (
            std::time::Instant::now(),
            state.stream.snapshot().consumed_through,
            state.queued_bytes,
        );
        drop(guard);
        self.wake_readers();
        #[cfg(novarocks_dev_controls)]
        if added != 0 {
            self.record_progress(
                if extended { "extended" } else { "published" },
                published.data_sequence.expect("Data was published"),
                position.1,
                position.0,
                position.2,
            );
        }
        #[cfg(not(novarocks_dev_controls))]
        let _ = extended;
        Ok(())
    }

    /// No more segments will arrive. Published ones stay readable, and a read
    /// beyond them waits for the Task's own conclusion.
    pub fn stop_production(&self) {
        {
            let mut state = self.state.lock().unwrap();
            state.output_blocked = false;
            state.pool_blocked = false;
            if state.stopped || state.lifetime.end().is_some() {
                return;
            }
            state.stopped = true;
        }
        self.wake_readers();
    }

    /// Wake waiting reads only. The Sink that just published must not be
    /// interrupted by its own segment. A failing waker cannot fail the caller.
    fn wake_readers(&self) {
        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.physical.changed.notify_waiters()
        }))
        .is_err()
        {
            tracing::error!(task = ?self.spec.task, "a Root read waker panicked");
        }
    }

    /// Publication consumes the sole builder. Its segment is frozen at once.
    pub fn publish_segment(
        &self,
        builder: RootSegmentBuilder,
        bytes: usize,
        end: bool,
    ) -> Result<(), RootChannelError> {
        self.run_owned(|| self.publish_owned_segment(builder, bytes, end))?
    }

    fn publish_owned_segment(
        &self,
        mut builder: RootSegmentBuilder,
        bytes: usize,
        end: bool,
    ) -> Result<(), RootChannelError> {
        if !Arc::ptr_eq(&builder.position.0, &self.physical) {
            return Err(RootChannelError::ForeignBuilder);
        }
        if bytes == 0
            || bytes > builder.backing.len()
            || bytes > RootProfileV1::SEGMENT_BYTES
            || self.spec.contract.kind() == RootOutputKind::CountOnly
        {
            return Err(RootChannelError::Payload);
        }
        let capacity = builder.capacity_bytes();
        // Only the sole active builder can extend either queue. Readers
        // may retire entries between preparation and commit.
        let (prepared, rows) = {
            let mut state = self.state.lock().unwrap();
            if !state.active_builder || state.failed.is_some() || (end && !state.finishing) {
                return Err(RootChannelError::Producer);
            }
            if !state.lifetime.allows_read() {
                return Err(RootChannelError::Closed);
            }
            state.payloads.try_reserve(1).map_err(|source| {
                RootChannelError::reserve_backing(
                    "payload queue",
                    novarocks_execution_types::failure::ResourceDimension::Items,
                    1,
                    source,
                )
            })?;
            (state.stream.prepare_data(bytes, end)?, state.output_rows)
        };
        let published = prepared.range();
        let terminal = published.end_sequence.map(|sequence| RootResultEnd {
            sequence: NonZeroU64::new(sequence).unwrap(),
            output_rows: rows,
        });
        // Build the immutable wrapper before authorization. Rejection drops
        // the active builder and its backing outside the commit lock.
        builder.backing.truncate(bytes);
        let data;
        let mut active = builder.active;
        let body = crate::guarded_bytes::bytes_with_exit_guard(builder.backing, builder.position);
        data = RootResultData::try_new(
            self.spec.contract.kind(),
            NonZeroU64::new(published.data_sequence.unwrap()).unwrap(),
            body,
            terminal,
        )
        .map_err(RootChannelError::Record)?;
        let mut state = self.state.lock().unwrap();
        if state.failed.is_some() {
            return Err(RootChannelError::Producer);
        }
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        let queued = state
            .queued_bytes
            .checked_add(capacity)
            .ok_or(RootChannelError::Payload)?;
        let mut lifetime = state.lifetime.clone();
        if let Some(end) = terminal {
            lifetime
                .end_published(end)
                .map_err(RootChannelError::Lifetime)?;
        }
        self.check_memory_limit()?;
        state.stream.commit(prepared)?;
        state.lifetime = lifetime;
        active.0 = None;
        state.active_builder = false;
        state.payloads.push_back(QueuedData {
            sequence: data.sequence(),
            body: SegmentBody::Frozen(data.body().clone()),
            capacity,
            end: data.end_after_data(),
        });
        state.queued_bytes = queued;
        #[cfg(novarocks_dev_controls)]
        let position = (
            std::time::Instant::now(),
            state.stream.snapshot().consumed_through,
        );

        drop(state);
        self.physical.wake();
        #[cfg(novarocks_dev_controls)]
        self.record_progress(
            "published",
            published.data_sequence.unwrap(),
            position.1,
            position.0,
            queued,
        );
        Ok(())
    }
    pub fn publish_end(&self) -> Result<(), RootChannelError> {
        self.run_owned(|| self.publish_owned_end())?
    }
    fn publish_owned_end(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.finishing || state.active_builder || state.failed.is_some() {
            return Err(RootChannelError::Producer);
        }
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        let prepared = state.stream.prepare_end()?;
        let published = prepared.range();
        let end = RootResultEnd {
            sequence: NonZeroU64::new(published.end_sequence.unwrap()).unwrap(),
            output_rows: state.output_rows,
        };
        let mut lifetime = state.lifetime.clone();
        lifetime
            .end_published(end)
            .map_err(RootChannelError::Lifetime)?;
        self.check_memory_limit()?;
        state.stream.commit(prepared)?;
        state.lifetime = lifetime;
        drop(state);
        self.physical.wake();
        Ok(())
    }
    pub fn queue_snapshot(&self) -> (RetainedStreamSnapshot, usize) {
        let state = self.state.lock().unwrap();
        (state.stream.snapshot(), state.queued_bytes)
    }
    pub fn snapshot(&self) -> RetainedStreamSnapshot {
        self.state.lock().unwrap().stream.snapshot()
    }
    /// Never waits for a producer/read fence and never creates a payload alias.
    /// A busy lock is unavailable, rather than a zero or stale ownership fact.
    pub fn try_ownership_snapshot(
        &self,
    ) -> Result<Option<RootOwnershipSnapshot>, RootOwnershipSnapshotError> {
        let state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Poisoned(_)) => {
                return Err(RootOwnershipSnapshotError::ChannelPoisoned);
            }
        };
        let stream = state.stream.snapshot();
        Ok(Some(RootOwnershipSnapshot {
            channels: 1,
            terminal_task_records: 0, // The registry owns this independent fact.
            producers_running: usize::from(
                self.physical.producer_started.load(Ordering::Acquire)
                    && !self.physical.producer_exited.load(Ordering::Acquire),
            ),
            producers_exited: usize::from(self.physical.producer_exited.load(Ordering::Acquire)),
            ends_published: usize::from(stream.end_sequence.is_some()),
            ends_acknowledged: usize::from(
                stream
                    .end_sequence
                    .is_some_and(|end| stream.consumed_through >= end),
            ),
            sealed: usize::from(stream.sealed),
            data_positions: stream.data_positions,
            payload_bytes: stream.payload_bytes,
            segments: self.physical.segments.load(Ordering::Acquire),
            deliveries: self.physical.deliveries.load(Ordering::Acquire),
            queued_bytes: state.queued_bytes,
            watermark_bytes: self.watermark(),
            output_blocked: usize::from(state.output_blocked),
            pool_blocked: usize::from(state.pool_blocked),
        }))
    }
    pub fn physical_exit_observation(&self) -> RootPhysicalExitObservation {
        RootPhysicalExitObservation {
            original: self.physical.clone(),
        }
    }
    pub fn bind_preparation_exit_waker(
        &self,
        waker: std::task::Waker,
    ) -> Result<(), std::task::Waker> {
        self.bind_exit_waker(waker)
    }
    pub fn physical_idle(&self) -> bool {
        !self.physical.seal_in_progress.load(Ordering::Acquire)
            && (!self.physical.producer_started.load(Ordering::Acquire)
                || self.physical.producer_exited.load(Ordering::Acquire))
            && self.physical.segments.load(Ordering::Acquire) == 0
            && self.physical.deliveries.load(Ordering::Acquire) == 0
            && self.physical.producer_holders.load(Ordering::Acquire) == 0
            && !self
                .physical
                .metadata_notification_held
                .load(Ordering::Acquire)
    }
    /// Bind once to the original metadata driver. Registration precedes its
    /// physical-idle observation, so a last-alias exit cannot be lost. Waking
    /// is an I/O primitive and is performed after all Root locks/callbacks.
    pub(crate) fn bind_exit_waker(&self, waker: std::task::Waker) -> Result<(), std::task::Waker> {
        match self.physical.exit_waker.set(waker) {
            Ok(()) => Ok(()),
            Err(waker)
                if self
                    .physical
                    .exit_waker
                    .get()
                    .is_some_and(|original| original.will_wake(&waker)) =>
            {
                Ok(())
            }
            Err(waker) => Err(waker),
        }
    }
    pub fn close(&self, reason: RootRetentionClose) {
        self.seal_reads(reason);
        self.finish_seal();
    }
    /// The registry uses this under its context fence. Dropping payloads and
    /// invoking readiness callbacks is deferred until that fence is unlocked.
    pub fn seal_reads(&self, reason: RootRetentionClose) {
        let mut state = self.state.lock().unwrap();
        state.lifetime.close(reason);
        if !state.stream.snapshot().sealed {
            // Seal work precedes the closed observation used outside the
            // channel, so an empty retirement cannot appear physically idle.
            self.physical
                .seal_in_progress
                .store(true, Ordering::Release);
            self.physical.closed.store(true, Ordering::Release);
            state.stream.seal();
            state.queued_bytes = 0;
            state.output_blocked = false;
            state.pool_blocked = false;
            state.retiring_payloads = Some(std::mem::take(&mut state.payloads));
        }
    }
    pub fn finish_seal(&self) {
        let Some(retired) = self.state.lock().unwrap().retiring_payloads.take() else {
            return;
        };
        drop(retired);
        let drive = {
            let _state = self.state.lock().unwrap();
            self.physical.arm_exit(|| {
                self.physical
                    .seal_in_progress
                    .store(false, Ordering::Release);
            })
        };
        if drive {
            self.physical.drain_notifications();
        }
    }
    /// Observe a closed route without admitting a delivery or applying an ACK.
    /// The same channel lock orders this marker against read sealing.
    pub(crate) fn closed_read_frontier(
        &self,
        read: &RootResultRead,
    ) -> Result<Option<u64>, RootChannelError> {
        if read.root_task() != self.spec.task
            || read.profile() != self.spec.contract.profile()
            || read.kind() != self.spec.contract.kind()
        {
            return Err(RootChannelError::Identity);
        }
        // An open route needs no additional channel-lock acquisition. If seal
        // wins after this sample, begin_read observes it under the same lock.
        if !self.physical.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        let state = self.state.lock().unwrap();
        if !state.node_execution_owned {
            return Err(RootChannelError::Identity);
        }
        Ok((!state.lifetime.allows_read()).then(|| state.stream.snapshot().consumed_through))
    }
    /// Mint the read owner under the channel's original seal fence.
    /// A looked-up Arc alone does not prove an admitted read or join lifetime.
    pub fn begin_read(
        self: &Arc<Self>,
        read: &RootResultRead,
        deliveries: &RootDeliveries,
    ) -> Result<RootChannelRead, RootChannelError> {
        if read.root_task() != self.spec.task
            || read.profile() != self.spec.contract.profile()
            || read.kind() != self.spec.contract.kind()
        {
            return Err(RootChannelError::Identity);
        }
        self.run_owned(|| {
            let state = self.state.lock().unwrap();
            if !state.node_execution_owned {
                return Err(RootChannelError::Identity);
            }
            if !state.lifetime.allows_read() {
                return Err(RootChannelError::Closed);
            }
            let limit = crate::root_result_channel::ROOT_LIVE_SEND_HOLDERS as usize;
            self.physical
                .deliveries
                .try_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                    (n < limit).then_some(n + 1)
                })
                .map_err(|committed| {
                    RootChannelError::Capacity(RootCapacityRefusal::positions(limit, committed))
                })?;
            let guard = RootDeliveryOwner {
                position: Some(Arc::new(RootDeliveryPosition {
                    physical: Arc::clone(&self.physical),
                    _worker: deliveries.occupy(),
                })),
            };
            Ok(RootChannelRead {
                channel: Arc::clone(self),
                request: read.clone(),
                guard,
            })
        })?
    }
    pub async fn read(
        self: &Arc<Self>,
        read: &RootResultRead,
    ) -> Result<RootResultDelivery, RootChannelError> {
        match self.begin_read(read, &RootDeliveries::default()) {
            Ok(admitted) => admitted.read().await,
            Err(RootChannelError::Closed) => {
                let consumed = self
                    .state
                    .lock()
                    .unwrap()
                    .stream
                    .snapshot()
                    .consumed_through;
                Ok(RootResultDelivery {
                    reply: self.reply(consumed, RootReadOutcome::AwaitTerminalControl),
                    guard: RootDeliveryOwner { position: None },
                })
            }
            Err(error) => Err(error),
        }
    }
    #[cfg(novarocks_dev_controls)]
    fn record_decision(&self, read: &RootResultRead, reply: &RootResultReply, queued: usize) {
        let Some((observer, _)) = self.progress.get() else {
            return;
        };
        if !observer.is_active() {
            return;
        }
        let (outcome, end) = match &reply.outcome {
            RootReadOutcome::Data(data) => ("data", data.end_after_data()),
            RootReadOutcome::End(end) => ("end", Some(*end)),
            RootReadOutcome::NotReady if !self.pressure.writable(queued) => ("watermark", None),
            RootReadOutcome::NotReady => ("timeout", None),
            RootReadOutcome::AckOnly => ("ack_only", None),
            RootReadOutcome::Retired => ("retired", None),
            RootReadOutcome::AwaitTerminalControl => ("terminal", None),
        };
        let task = self.spec.task;
        let execution = task.query_execution_id();
        let q = execution.query_id();
        observer.observe(&format!("{} execution_id={}:{}:{} backend={} stage={} task={} wanted={} consumed={} accepted_consumed={} outcome={outcome} end_sequence={} queued_bytes={queued} watermark_bytes={}",
            novarocks_observation_markers::ROOT_READ_DECISION,q.high(),q.low(),execution.attempt_id().get(),task.worker_process_id(),task.stage_id().get(),task.task_id().get(),
            read.wanted().map_or(0,NonZeroU64::get),read.consumed(),reply.accepted_consumed,end.map_or(0,|value|value.sequence.get()), self.watermark()));
    }
    async fn read_admitted(
        &self,
        read: &RootResultRead,
        guard: RootDeliveryOwner,
    ) -> Result<RootResultDelivery, RootChannelError> {
        let deadline = tokio::time::Instant::now() + read.max_wait();
        loop {
            let notified = self.physical.changed.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let (reply, queued) = self.read_once(read, &guard)?;
            if matches!(reply.outcome, RootReadOutcome::NotReady)
                && self.pressure.writable(queued)
                && tokio::time::Instant::now() < deadline
                && tokio::time::timeout_at(deadline, notified).await.is_ok()
            {
                continue;
            }
            #[cfg(novarocks_dev_controls)]
            self.record_decision(read, &reply, queued);
            return Ok(RootResultDelivery { reply, guard });
        }
    }
    fn read_once(
        &self,
        read: &RootResultRead,
        guard: &RootDeliveryOwner,
    ) -> Result<(RootResultReply, usize), RootChannelError> {
        let (reply, retired) = {
            let mut state = self.state.lock().unwrap();
            if !state.node_execution_owned {
                return Err(RootChannelError::Identity);
            }
            if !state.lifetime.allows_read() {
                return Ok((
                    self.reply(
                        state.stream.snapshot().consumed_through,
                        RootReadOutcome::AwaitTerminalControl,
                    ),
                    state.queued_bytes,
                ));
            }
            let retired = state.acknowledge_and_retire(read.consumed())?;
            let accepted = retired.accepted;
            let outcome = (|| {
                let producing = state.failed.is_none() && !state.stopped;
                if read.wanted().is_some() && producing {
                    self.check_memory_limit()?;
                }
                Ok(match read.wanted() {
                    None => RootReadOutcome::AckOnly,
                    Some(wanted) => match state.stream.offer(wanted.get())? {
                        OfferOutcome::Retired { .. } => RootReadOutcome::Retired,
                        OfferOutcome::NotReady { .. } if !producing => {
                            RootReadOutcome::AwaitTerminalControl
                        }
                        OfferOutcome::NotReady { .. } => RootReadOutcome::NotReady,
                        OfferOutcome::Ready { item, .. } => match item.kind {
                            RetainedItemKind::Data { .. } => {
                                let entry = state
                                    .payloads
                                    .iter_mut()
                                    .find(|entry| entry.sequence.get() == item.sequence)
                                    .ok_or(RootChannelError::Payload)?;
                                let body = entry.freeze();
                                let body = self.run_owned(|| {
                                    crate::guarded_bytes::bytes_with_exit_guard(body, guard.clone())
                                })?;
                                RootReadOutcome::Data(
                                    RootResultData::try_new(
                                        self.spec.contract.kind(),
                                        entry.sequence,
                                        body,
                                        entry.end,
                                    )
                                    .map_err(|_| RootChannelError::Payload)?,
                                )
                            }
                            RetainedItemKind::End => RootReadOutcome::End(
                                state.lifetime.end().ok_or(RootChannelError::Producer)?,
                            ),
                        },
                    },
                })
            })();
            (
                outcome.map(|outcome| (self.reply(accepted, outcome), state.queued_bytes)),
                retired,
            )
        };
        self.release_retired(read, retired);
        reply
    }

    /// Apply only the request's cumulative ACK. No payload alias or new read
    /// position is constructed here. Retired allocations exit outside the
    /// channel lock, before the admitted read offers a new payload.
    fn apply_consumed(&self, read: &RootResultRead) -> Result<u64, RootChannelError> {
        let consumed = read.consumed();
        let retired = {
            let mut state = self.state.lock().unwrap();
            if !state.node_execution_owned {
                return Err(RootChannelError::Identity);
            }
            if !state.lifetime.allows_read() {
                return Err(RootChannelError::Closed);
            }
            state.acknowledge_and_retire(consumed)?
        };
        let accepted = retired.accepted;
        self.release_retired(read, retired);
        Ok(accepted)
    }
    fn release_retired(&self, _read: &RootResultRead, retired: Retirement) {
        if retired.count == 0 {
            return;
        }
        // The stream already prevents replay. Unlink and release one at a
        // time so a cumulative ACK never needs a prefix-sized allocation.
        while let Some(data) = {
            let mut state = self.state.lock().unwrap();
            state
                .payloads
                .pop_front_if(|entry| entry.sequence.get() <= retired.accepted)
        } {
            drop(data);
        }
        self.physical.writable.notify_observers();
        #[cfg(novarocks_dev_controls)]
        for index in 0..retired.count {
            let event = if _read.wanted().is_some() {
                "fetch_ack"
            } else {
                "ack_only"
            };
            self.record_progress(
                event,
                retired.first + index as u64,
                retired.accepted,
                retired.at,
                retired.queued,
            );
        }
    }
    fn reply(&self, accepted_consumed: u64, outcome: RootReadOutcome) -> RootResultReply {
        RootResultReply {
            root_task: self.spec.task,
            profile: self.spec.contract.profile(),
            kind: self.spec.contract.kind(),
            accepted_consumed,
            outcome,
        }
    }
    fn try_handoff(&self, state: &mut ChannelState) {
        if state.node_execution_owned
            && self.physical.producer_exited.load(Ordering::Acquire)
            && state.lifetime.end().is_some()
            && state.lifetime.allows_read()
        {
            state
                .lifetime
                .handoff_to_node_execution()
                .expect("exact root context takes completed producer");
        }
    }
}

/// One channel-local encoder handoff. The token retains only the channel;
/// it does not prove a whole CPU job or any other owner has exited. Ordinary
/// Drop releases its channel reference without publishing encoder completion.
pub struct RootProducerExit {
    channel: Arc<RootResultChannel>,
}
impl RootProducerExit {
    /// Publish encoder completion only after the owning caller has actually
    /// destroyed its input, cursor, builder and encoder scratch. Cancellation,
    /// End publication and dropping this token do not satisfy that obligation.
    /// Whole-job exit remains the responsibility of its independent owner.
    #[must_use = "handoff the first encoder failure to its actual Task owner"]
    pub fn finish_encoder(self) -> Option<novarocks_execution::runtime::task::ExecutionFailure> {
        let mut state = self.channel.state.lock().unwrap();
        let failure = if state.lifetime.end().is_none()
            && state.lifetime.allows_read()
            && state.failed.is_none()
        {
            use novarocks_execution_types::failure::FailureProjection;
            let cause = RootProducerFailure::ExitedWithoutEnd;
            state.failed = Some(RootFailureObservation::new(
                cause.failure_fact(),
                novarocks_execution_types::status::SafeDetail::truncating(
                    "root producer exited without publishing End",
                ),
            ));
            Some(cause)
        } else {
            None
        };
        let drive = self.channel.physical.arm_exit(|| {
            self.channel
                .physical
                .producer_exited
                .store(true, Ordering::Release);
            state.lifetime.encoder_exited();
            self.channel.try_handoff(&mut state);
        });
        drop(state);
        let failure =
            failure.map(novarocks_execution::runtime::task::ExecutionFailure::from_domain);
        if drive {
            self.channel.physical.drain_notifications();
        }
        failure
    }
}
/// Strong-only read ownership. The last handle frees its private Arc before
/// publishing physical position exit; no Weak/raw Arc can prolong that heap.
pub struct RootDeliveryOwner {
    position: Option<Arc<RootDeliveryPosition>>,
}
struct RootDeliveryPosition {
    physical: Arc<PhysicalOwners>,
    // Returned last, after the channel's position and memory reference.
    _worker: CountedDelivery,
}

/// Root responses being written anywhere in this Worker process. Each read
/// holds one place until the transport drops its last alias.
#[derive(Clone, Debug, Default)]
pub struct RootDeliveries(Arc<AtomicUsize>);
impl RootDeliveries {
    pub fn live(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }
    fn occupy(&self) -> CountedDelivery {
        self.0.fetch_add(1, Ordering::AcqRel);
        CountedDelivery(self.clone())
    }
}
struct CountedDelivery(RootDeliveries);
impl Drop for CountedDelivery {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, Ordering::AcqRel);
    }
}
impl RootDeliveryOwner {
    pub fn memory_context(&self) -> Option<&MemoryTrackingContext> {
        self.position.as_ref()?.physical.memory.as_ref()
    }
}
impl Clone for RootDeliveryOwner {
    fn clone(&self) -> Self {
        Self {
            position: self.position.as_ref().map(Arc::clone),
        }
    }
}
impl Drop for RootDeliveryOwner {
    fn drop(&mut self) {
        if let Some(position) = self.position.take() {
            drop(Arc::into_inner(position));
        }
    }
}
impl Drop for RootDeliveryPosition {
    fn drop(&mut self) {
        self.physical.exit_and_wake(|| {
            self.physical.deliveries.fetch_sub(1, Ordering::AcqRel);
        });
    }
}

pub struct RootChannelRead {
    channel: Arc<RootResultChannel>,
    request: RootResultRead,
    guard: RootDeliveryOwner,
}
impl RootChannelRead {
    /// Apply this original admission's ACK before offering the next payload.
    /// This neither offers a payload nor creates another read holder. A repeat
    /// by `read()` is idempotent; seal winning this cut refuses the late ACK.
    pub fn apply_consumed(&self) -> Result<u64, RootChannelError> {
        self.channel.apply_consumed(&self.request)
    }
    /// Snapshot the actual applied ACK frontier of this original admission.
    /// In particular, metadata admission losing to seal can return a closed marker
    /// without rerouting, applying the late ACK or minting another read owner.
    pub fn accepted_consumed(&self) -> u64 {
        self.channel.snapshot().consumed_through
    }
    pub async fn read(self) -> Result<RootResultDelivery, RootChannelError> {
        self.channel.read_admitted(&self.request, self.guard).await
    }
}
/// Runtime moves the owner into its response-body/H2 lifetime. Returning from
/// a handler or serializing a protobuf is not a physical send-exit receipt.
pub struct RootResultDelivery {
    reply: RootResultReply,
    guard: RootDeliveryOwner,
}
impl RootResultDelivery {
    pub fn reply(&self) -> &RootResultReply {
        &self.reply
    }
    pub fn into_parts(self) -> (RootResultReply, RootDeliveryOwner) {
        (self.reply, self.guard)
    }
}

#[cfg(test)]
mod tests;
