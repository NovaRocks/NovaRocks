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
//! Logical ACKs remove queue entries; a Bytes backing keeps its retained-pool
//! credit and physical position until its last real alias is destroyed.

use std::collections::VecDeque;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, TryLockError, Weak};

use bytes::Bytes;
use novarocks_control_runtime::notify::Notify as RuntimeNotify;
use novarocks_execution::runtime::execution_health::{ExecutionExitOrigin, ExecutionHealth};
use novarocks_execution::runtime::node_memory::{NodeMemory, PoolMemoryWait};
use novarocks_execution::runtime::observable::{
    BoundedNotification, Observable, ObserverSubscription,
};
use novarocks_execution::runtime::query_memory::QueryMemoryBinding;
use novarocks_execution::runtime::task::io::{
    ResultWriteAdmission, ResultWriteCredit, RootFailureObservation, RootProducerState,
    RootResultWriteSpec,
};
use novarocks_execution_contract::ordered_retained_stream::{
    OfferOutcome, OrderedRetainedStream, RetainedItemKind, RetainedStreamItem,
    RetainedStreamSnapshot, RetainedStreamWindow, StreamError,
};
use novarocks_execution_contract::result_support::ResultSupportGeometry;
use novarocks_execution_contract::root_lifetime::{RootResultLifetime, RootRetentionClose};
use novarocks_execution_contract::root_result::{
    RootReadOutcome, RootResultData, RootResultEnd, RootResultRead, RootResultReply,
};
use novarocks_memory::{
    Account, CapacityError, LaneShards, MemoryScope, WorkBackingCredit, WorkPublicationError,
};
use novarocks_result_types::{RootOutputKind, RootProfileV1};
use tokio::sync::Notify;

use crate::WorkerResultRetainedLimits;
use crate::result_buffer::{ResultBufferKey, ResultRetainedBudget, RootBackingSource};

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
    pub retained_reservations: usize,
    pub metadata_holders: usize,
    pub metadata_bytes: usize,
}

/// Readiness for rechecking a root's physical owners after a notification
/// batch retires. The borrow cannot outlive the original root's prepaid
/// metadata. It grants no rich source, capacity or physical-exit receipt.
pub struct RootNotificationExitNotice<'a> {
    ready: &'a RuntimeNotify,
}
impl RootNotificationExitNotice<'_> {
    /// Sample before checking the complete physical-idle predicate. Sampling
    /// after that check can miss the last notification batch's exit.
    pub fn version(&self) -> u64 {
        self.ready.version()
    }
    /// Wait only after sampling the version and rechecking physical owners.
    /// A wake means recheck; another real batch may already hold the root.
    pub fn wait_after(&self, observed: u64) {
        self.ready.wait_after(observed);
    }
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
        self.retained_reservations = self
            .retained_reservations
            .checked_add(other.retained_reservations)?;
        self.metadata_holders = self.metadata_holders.checked_add(other.metadata_holders)?;
        self.metadata_bytes = self.metadata_bytes.checked_add(other.metadata_bytes)?;
        Some(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootChannelError {
    Identity,
    UnknownRoot,
    Closed,
    Capacity(RootCapacityRefusal),
    MetadataTooSmall { requested: usize, minimum: usize },
    Backing(novarocks_execution_contract::failure::SharedFailureCause),
    Observable(novarocks_execution::runtime::observable::ObservableCapacityError),
    Execution(novarocks_execution::runtime::task::ExecutionFailure),
    Contract(novarocks_result_types::RootContractError),
    Record(novarocks_execution_contract::root_result::RootResultError),
    Lifetime(novarocks_execution_contract::root_lifetime::RootLifetimeError),
    ForeignBuilder,
    SendGeometry,
    Funding(crate::result_buffer::ResultReservationError),
    WorkBacking(CapacityError),
    WorkPublication(WorkPublicationError),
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
impl novarocks_execution_contract::failure::FailureProjection for RootProducerFailure {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_contract::failure::*;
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

pub enum ParticipationRootRoute {
    Read(RootChannelRead),
    AwaitTerminalControl { accepted_consumed: u64 },
    Preparing,
    UnknownRoot,
    Mismatch,
    Busy(novarocks_execution_contract::failure::ResourceFacts),
    Refused(RootChannelError),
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
            Self::Funding(cause) => Some(cause),
            Self::WorkBacking(cause) => Some(cause),
            Self::WorkPublication(cause) => Some(cause),
            Self::Stream(cause) => Some(cause),
            Self::Capacity(cause) => Some(cause),
            Self::Backing(cause) => Some(cause),
            Self::Observable(cause) => Some(cause),
            Self::Execution(cause) => Some(cause),
            Self::Contract(cause) => Some(cause),
            Self::Record(cause) => Some(cause),
            Self::Lifetime(cause) => Some(cause),
            _ => None,
        }
    }
}
impl novarocks_execution_contract::failure::FailureProjection for RootChannelError {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_contract::failure::*;
        let (class, reason) = match self {
            Self::Funding(cause) => return cause.failure_fact(),
            Self::WorkBacking(cause) => {
                let fact =
                    novarocks_memory_failure::CapacityFailureProjection::new(cause).failure_fact();
                if let CapacityError::QueryLimit(_) = cause
                    && let Some(mut resources) = fact.resource()
                {
                    resources.request_scope = Some(ResourceScope::Request);
                    resources.constraint_scope = Some(ResourceScope::Query);
                    return fact.with_resource(resources);
                }
                return fact;
            }
            Self::WorkPublication(cause) => {
                return novarocks_memory_failure::WorkPublicationFailureProjection::new(cause)
                    .failure_fact();
            }
            Self::Stream(cause) => return cause.failure_fact(),
            Self::Capacity(cause) => return cause.failure_fact(),
            Self::Backing(cause) => return cause.failure_fact(),
            Self::Observable(cause) => return cause.failure_fact(),
            Self::Execution(cause) => return cause.failure_fact(),
            Self::Contract(cause) => return cause.failure_fact(),
            Self::Record(cause) => return cause.failure_fact(),
            Self::Lifetime(cause) => return cause.failure_fact(),
            Self::Closed => return FailureFact::stop_observation(R::RootChannelClosed.reason()),
            Self::Identity => (FailureClass::Data, R::RootReadIdentity),
            Self::UnknownRoot => (FailureClass::Data, R::RootReadUnknown),
            Self::Producer => (FailureClass::Invariant, R::RootProducerContract),
            Self::Payload => (FailureClass::Invariant, R::RootPayloadContract),
            Self::MetadataTooSmall { .. } => (FailureClass::Invariant, R::RootMetadataTooSmall),
            Self::ForeignBuilder => (FailureClass::Invariant, R::RootForeignBuilder),
            Self::SendGeometry => (FailureClass::Invariant, R::RootSendGeometry),
        };
        FailureFact::new(class, reason.reason())
    }
}
impl RootChannelError {
    pub fn into_execution(self) -> novarocks_execution::runtime::task::ExecutionFailure {
        match self {
            Self::Execution(cause) => cause,
            other => novarocks_execution::runtime::task::ExecutionFailure::from_domain(other),
        }
    }
    fn pool_refusal(scope: &MemoryScope, cause: novarocks_memory::PrepaidMemoryError) -> Self {
        Self::Execution(
            novarocks_execution::runtime::task::ExecutionFailure::pooled_memory_refusal(
                scope,
                novarocks_memory::PooledFundingError::Credit(cause),
            ),
        )
    }

    fn pooled_failure(cause: novarocks_memory::PooledFundingError) -> Self {
        Self::Execution(
            novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                novarocks_memory_failure::PooledFundingFailure(cause),
            ),
        )
    }

    fn reserve_backing(
        operation: &'static str,
        dimension: novarocks_execution_contract::failure::ResourceDimension,
        requested: usize,
        source: std::collections::TryReserveError,
    ) -> Self {
        Self::Backing(
            novarocks_execution_contract::failure::SharedFailureCause::new(RootBackingRefusal {
                operation,
                dimension,
                requested,
                source,
            }),
        )
    }
}
/// A refusal of this root's fixed metadata/position or actual backing coverage.
/// It grants no allocation authority and makes no physical allocation claim.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RootCapacityRefusal(novarocks_execution_contract::failure::ResourceFacts);
impl RootCapacityRefusal {
    pub const fn resource_facts(&self) -> novarocks_execution_contract::failure::ResourceFacts {
        self.0
    }
    fn bytes(requested: Option<usize>, limit: Option<usize>, committed: Option<usize>) -> Self {
        Self::facts(
            novarocks_execution_contract::failure::ResourceDimension::Bytes,
            requested,
            limit,
            committed,
            Some(novarocks_execution_contract::failure::ResourceScope::Task),
        )
    }
    fn positions(limit: usize, committed: usize) -> Self {
        Self::facts(
            novarocks_execution_contract::failure::ResourceDimension::Positions,
            Some(1),
            Some(limit),
            Some(committed),
            Some(novarocks_execution_contract::failure::ResourceScope::Task),
        )
    }
    fn unavailable(requested: usize) -> Self {
        Self::facts(
            novarocks_execution_contract::failure::ResourceDimension::Bytes,
            Some(requested),
            None,
            None,
            None,
        )
    }
    fn facts(
        dimension: novarocks_execution_contract::failure::ResourceDimension,
        requested: Option<usize>,
        limit: Option<usize>,
        committed: Option<usize>,
        scope: Option<novarocks_execution_contract::failure::ResourceScope>,
    ) -> Self {
        use novarocks_execution_contract::failure::*;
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
impl novarocks_execution_contract::failure::FailureProjection for RootCapacityRefusal {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::*;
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
    dimension: novarocks_execution_contract::failure::ResourceDimension,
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
impl novarocks_execution_contract::failure::FailureProjection for RootBackingRefusal {
    fn failure_fact(&self) -> novarocks_execution_contract::failure::FailureFact {
        use novarocks_execution_contract::failure::*;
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
    joined: bool,
}
impl Default for RootWritableNotification {
    fn default() -> Self {
        Self {
            work: Some(RootNotificationWork::default()),
            failed: false,
            self_pin: None,
            running: false,
            pending: false,
            joined: false,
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
                // physical notification position; it can never join.
            }
        }
        if !self.completed {
            self.owner.report_metadata_fault(true);
        }
        // Healthy per-pass return does not release notification ownership:
        // pending work is decided by the same gate before the final release.
    }
}

/// The closed bit and the original physical count share one modification
/// order. Either seal follows the last release and supplies its wake, or that
/// release observes sealed in its own RMW and supplies the final wake itself.
struct RootReservationPositions(AtomicUsize);
impl RootReservationPositions {
    const CLOSED: usize = 1usize << (usize::BITS - 1);

    fn new() -> Self {
        Self(AtomicUsize::new(0))
    }
    fn try_admit(&self, limit: usize) -> bool {
        assert!(limit < Self::CLOSED, "root position bound fits its count");
        self.0
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                if state & Self::CLOSED == 0 && state < limit {
                    Some(state + 1)
                } else {
                    None
                }
            })
            .is_ok()
    }
    fn close(&self) {
        self.0.fetch_or(Self::CLOSED, Ordering::AcqRel);
    }
    fn release_is_last_closed(&self) -> bool {
        let previous = self.0.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous & !Self::CLOSED > 0, "release owns a root position");
        previous == (Self::CLOSED | 1)
    }
    fn count(&self) -> usize {
        self.0.load(Ordering::Acquire) & !Self::CLOSED
    }
}

struct PhysicalOwners {
    task: novarocks_execution_contract::TaskIdentity,
    health: Arc<ExecutionHealth>,
    notification: Mutex<RootWritableNotification>,
    metadata_notification_held: AtomicBool,
    notification_exited: RuntimeNotify,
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
    retained_reservations: RootReservationPositions,
    fixed_metadata_bytes: AtomicUsize,
    fixed_metadata_holders: AtomicUsize,
    changed: Notify,
    writable: Arc<Observable>,
    work: Option<Account>,
    memory: Option<MemoryScope>,
    observation: Option<LaneShards>,
    send_metadata_bytes: usize,
    send_metadata_holders: AtomicUsize,
    // Fixed metadata follows all physical aliases, including End-only sends.
    _fixed_work_backing: Option<WorkBackingCredit>,
    _fixed_credit: ResultWriteCredit,
    // The original wallet itself also outlives the final physical alias.
    _budget_owner: Arc<ResultRetainedBudget>,
    #[cfg(test)]
    test_checkpoint: OnceLock<Arc<dyn Fn(RootNotificationTestPoint) + Send + Sync>>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RootNotificationTestPoint {
    OwnerExitCommitted,
    NotificationPassReturned,
}

/// One original metadata holder within the fixed Root process envelope. The
/// holder retains its own Work commitment through the physical wrapper tail.
#[must_use = "retain root metadata coverage through the actual owner's exit"]
pub struct RootMetadataReservation {
    bytes: usize,
    owner: Arc<PhysicalOwners>,
    work_backing: Option<WorkBackingCredit>,
}
impl RootMetadataReservation {
    /// Extend this same finite metadata owner before the actual request. The
    /// fixed root envelope remains the sole author; no new holder is minted.
    pub fn try_grow(&mut self, bytes: usize) -> Result<(), RootChannelError> {
        if bytes == 0 {
            return Ok(());
        }
        let total = self
            .bytes
            .checked_add(bytes)
            .ok_or(RootChannelError::SendGeometry)?;
        self.owner.update_metadata(bytes, false, false, || {
            match (self.owner.backing_source(), &mut self.work_backing) {
                (Some(RootBackingSource::Work(work)), Some(backing)) => {
                    backing
                        .try_grow(work, bytes as u64)
                        .map_err(RootChannelError::WorkBacking)?;
                }
                (Some(RootBackingSource::Scope(scope)), Some(backing)) => {
                    backing
                        .try_grow_pooled(bytes as u64)
                        .map_err(|cause| RootChannelError::pool_refusal(scope, cause))?;
                }
                (Some(_), None) if total > self.owner.send_metadata_bytes => {
                    return Err(RootChannelError::SendGeometry);
                }
                _ => {}
            }
            Ok(())
        })?;
        self.bytes = total;
        Ok(())
    }
}
impl Drop for RootMetadataReservation {
    fn drop(&mut self) {
        let send = self.work_backing.is_none() && self.owner.backing_source().is_some();
        drop(self.work_backing.take());
        self.owner.exit_and_wake(|| {
            self.owner
                .fixed_metadata_bytes
                .fetch_sub(self.bytes, Ordering::AcqRel);
            self.owner
                .fixed_metadata_holders
                .fetch_sub(1, Ordering::AcqRel);
            if send {
                self.owner
                    .send_metadata_holders
                    .fetch_sub(1, Ordering::AcqRel);
            }
        });
    }
}
impl PhysicalOwners {
    fn backing_source(&self) -> Option<RootBackingSource<'_>> {
        self.memory
            .as_ref()
            .map(RootBackingSource::Scope)
            .or_else(|| self.work.as_ref().map(RootBackingSource::Work))
    }

    fn update_metadata<T>(
        &self,
        bytes: usize,
        new_holder: bool,
        send: bool,
        authorize: impl FnOnce() -> Result<T, RootChannelError>,
    ) -> Result<T, RootChannelError> {
        let _notification = self.notification.lock().unwrap_or_else(|p| p.into_inner());
        if self.closed.load(Ordering::Acquire) {
            return Err(RootChannelError::Closed);
        }
        let geometry = ResultSupportGeometry::V1;
        let positions =
            (geometry.root_maximum_root_drivers + geometry.root_live_send_holders + 1) as usize;
        let holders = self.fixed_metadata_holders.load(Ordering::Acquire);
        if new_holder && holders >= positions {
            return Err(RootChannelError::Capacity(RootCapacityRefusal::positions(
                positions, holders,
            )));
        }
        let send_holders = self.send_metadata_holders.load(Ordering::Acquire);
        let send_positions = geometry.root_live_send_holders as usize;
        if send && send_holders >= send_positions {
            return Err(RootChannelError::Capacity(RootCapacityRefusal::positions(
                send_positions,
                send_holders,
            )));
        }
        let limit = geometry.root_fixed_schema_cursor_driver_capacity_bytes as usize;
        let committed = self.fixed_metadata_bytes.load(Ordering::Acquire);
        let next = committed
            .checked_add(bytes)
            .filter(|total| *total <= limit)
            .ok_or_else(|| {
                RootChannelError::Capacity(RootCapacityRefusal::bytes(
                    Some(bytes),
                    Some(limit),
                    Some(committed),
                ))
            })?;
        let backing = authorize()?;
        self.fixed_metadata_bytes.store(next, Ordering::Release);
        if new_holder {
            self.fixed_metadata_holders
                .store(holders + 1, Ordering::Release);
        }
        if send {
            self.send_metadata_holders
                .store(send_holders + 1, Ordering::Release);
        }
        Ok(backing)
    }

    fn report_metadata_fault(&self, invariant: bool) {
        use crate::failure_reason::WorkerFailureReason as R;
        use novarocks_execution_contract::failure::{FailureClass, FailureFact};
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.task,
                phase: novarocks_execution_contract::TaskFailurePhase::Execution,
            },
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
        if slot.joined || slot.failed {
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
            // This is revision-only, not a foreign readiness callback. Publish
            // it after the final physical notification position has exited.
            self.notification_exited.notify();
            if let Some(waker) = self.exit_waker.get() {
                waker.wake_by_ref();
            }
            return;
        }
    }
}
struct PhysicalSegmentPosition(Arc<PhysicalOwners>);
struct PhysicalReservationPosition(Arc<PhysicalOwners>, bool);
impl Drop for PhysicalReservationPosition {
    fn drop(&mut self) {
        // A successful borrower publishes its notification owner before its
        // physical position vanishes. A failed tentative admission remains
        // quiet while open, avoiding a blocked-credit retry loop.
        let drive = {
            let mut slot = self
                .0
                .notification
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let notify = self.1 || self.0.closed.load(Ordering::Acquire);
            let drive = if notify {
                self.0.arm_notification_locked(&mut slot)
            } else {
                false
            };
            let last_closed = self.0.retained_reservations.release_is_last_closed();
            // If seal raced the tentative exit, its seal work already guards
            // the zero-owner observation. Keep the final wake at the same
            // notification gate before that seal can finish.
            if last_closed && !notify {
                self.0.arm_notification_locked(&mut slot)
            } else {
                drive
            }
        };
        #[cfg(test)]
        self.0
            .checkpoint(RootNotificationTestPoint::OwnerExitCommitted);
        if drive {
            self.0.drain_notifications();
        }
    }
}
struct RetainedReservationOwner {
    credit: Mutex<ResultWriteCredit>,
    _position: PhysicalReservationPosition,
}
impl RetainedReservationOwner {
    fn release(&self, released: usize) {
        let mut credit = self.credit.lock().unwrap();
        let retained = credit
            .bytes()
            .checked_sub(released)
            .expect("root credit releases its own bytes");
        credit
            .shrink_to(retained)
            .expect("root credit only shrinks");
    }
}
impl Drop for PhysicalSegmentPosition {
    fn drop(&mut self) {
        self.0.exit_and_wake(|| {
            self.0.segments.fetch_sub(1, Ordering::AcqRel);
        });
    }
}

/// Owns capacity before allocating an unpublished segment. There is one
/// active builder; queued and retired backing positions are independently
/// bounded. Publishing transfers this very allocation without a copy.
pub struct RootSegmentBuilder {
    // The backing is destroyed before its credit and physical position.
    backing: Vec<u8>,
    _credit: ResultWriteCredit,
    active: ActiveBuilderPosition,
    position: PhysicalSegmentPosition,
}
impl RootSegmentBuilder {
    pub fn output(&mut self) -> &mut [u8] {
        self.output_at(0)
    }
    /// Initialize no more than one encoding quantum. Reserving a segment
    /// must not perform a whole-megabyte zero-fill in the driver's turn.
    pub fn output_at(&mut self, offset: usize) -> &mut [u8] {
        assert!(offset <= self.backing.len() && offset <= RootProfileV1::SEGMENT_BYTES);
        let end = (offset + RootProfileV1::EMIT_BYTES_PER_TURN).min(RootProfileV1::SEGMENT_BYTES);
        if self.backing.len() < end {
            self.backing.resize(end, 0);
        }
        &mut self.backing[offset..end]
    }
    pub fn capacity_bytes(&self) -> usize {
        self.backing.capacity()
    }
    fn into_body(mut self, bytes: usize) -> Bytes {
        self.backing.truncate(bytes);
        crate::guarded_bytes::bytes_with_exit_guard(
            self.backing,
            RootSegmentExit {
                _credit: self._credit,
                _position: self.position,
                _active: self.active,
            },
        )
    }
}

// The vector and its Bytes wrapper allocation exit before these original
// grants. Keeping them as a separate guard closes the wrapper's allocator
// tail, including a last remote body alias after logical ACK or context seal.
struct RootSegmentExit {
    _credit: ResultWriteCredit,
    _active: ActiveBuilderPosition,
    _position: PhysicalSegmentPosition,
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

struct ChannelState {
    stream: OrderedRetainedStream,
    payloads: VecDeque<RootResultData>,
    retiring_payloads: Option<VecDeque<RootResultData>>,
    lifetime: RootResultLifetime,
    participation_owned: bool,
    finishing: bool,
    failed: Option<RootFailureObservation>,
    output_rows: u64,
    active_builder: bool,
}

impl ChannelState {
    fn acknowledge_and_retire(
        &mut self,
        consumed: u64,
    ) -> Result<(u64, [Option<RootResultData>; 2]), RootChannelError> {
        let ack = self.stream.acknowledge(consumed)?;
        // The fixed W=2 queue exits outside the channel/context fence.
        let mut retired: [Option<RootResultData>; 2] = [None, None];
        for slot in &mut retired {
            if self
                .payloads
                .front()
                .is_some_and(|data| data.sequence().get() <= ack.accepted_consumed)
            {
                *slot = self.payloads.pop_front();
            }
        }
        Ok((ack.accepted_consumed, retired))
    }
}

// The pinned std Arc allocation is repr(C): two counters followed by T.
// Account for each actual heap owner once, including alignment padding.
#[repr(C)]
struct RootArcAllocation<T> {
    _strong: AtomicUsize,
    _weak: AtomicUsize,
    _value: T,
}

struct RootCoreMetadataLayout {
    bytes: usize,
    owned_bytes: usize,
    stream_backing_bytes: usize,
    payload_backing_bytes: usize,
}

/// Read-only metadata of this exact Root's original physical owners. Holding
/// it preserves the original fixed credit, but no data, read or producer grant.
/// It does not count itself as a fixed metadata sub-allocation.
pub struct RootPhysicalExitObservation {
    original: Arc<PhysicalOwners>,
}
impl RootPhysicalExitObservation {
    pub fn identity(&self) -> novarocks_execution_contract::TaskIdentity {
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
            && self.original.retained_reservations.count() == 0
            && self.original.fixed_metadata_holders.load(Ordering::Acquire) == 0
            && !self
                .original
                .metadata_notification_held
                .load(Ordering::Acquire)
    }
}

pub struct RootResultChannel {
    spec: RootResultWriteSpec,
    budget: Arc<ResultRetainedBudget>,
    limits: WorkerResultRetainedLimits,
    physical: Arc<PhysicalOwners>,
    state: Mutex<ChannelState>,
    node_memory: OnceLock<Arc<NodeMemory>>,
    pool_wait: Mutex<Option<PoolMemoryWait>>,
    pool_wake: OnceLock<ObserverSubscription>,
    _budget_wake: ObserverSubscription,
}
impl RootResultChannel {
    // One installed producer bridge and one scoped host observer. Driver
    // readiness lives in the separate RootInputAuthority registry.
    const WRITABLE_CALLBACK_CAPACITY: usize = ROOT_WRITABLE_ENTRIES;

    fn retained_reservation_positions() -> usize {
        // One original input and one encoder scratch reservation.
        2
    }

    fn credit_control_backing_bytes(task: novarocks_execution_contract::TaskIdentity) -> usize {
        let geometry = ResultSupportGeometry::V1;
        let positions = Self::retained_reservation_positions();
        let segments = (geometry.root_active_segment_positions
            + geometry.root_queued_segment_positions
            + geometry.root_retired_segment_tail_positions) as usize;
        // One budget closure for the fixed root grant, each segment and each
        // finite reservation. Reservation's second Box captures this exact
        // owner (the release closure calls its method without field splitting).
        let bytes = (1 + segments + positions)
            * ResultRetainedBudget::stream_credit_control_backing_bytes(ResultBufferKey::Task(
                task,
            ))
            + positions * std::mem::size_of::<RetainedReservationOwner>();
        // Source-audited pinned std 1.98.1 Darwin Box<pal::Mutex>: one for each
        // reservation's private credit lock, ChannelState, pool registration,
        // notification batch and the common notification-exit version locks.
        // No concurrent initialization is possible for these private credits.
        #[cfg(target_vendor = "apple")]
        let bytes = bytes
            + std::alloc::Layout::array::<(isize, [u8; 56])>(positions + 4)
                .expect("finite root mutex layouts fit usize")
                .size()
            // The same pinned Darwin common Notify also boxes its separate
            // pthread condvar. Its version mutex serializes initialization.
            + std::alloc::Layout::new::<(isize, [u8; 40])>().size();
        bytes
    }
    fn bytes_owner_metadata_bytes() -> usize {
        let geometry = ResultSupportGeometry::V1;
        let segments = (geometry.root_active_segment_positions
            + geometry.root_queued_segment_positions
            + geometry.root_retired_segment_tail_positions) as usize;
        let sends = geometry.root_live_send_holders as usize;
        segments * crate::guarded_bytes::owner_wrapper_bytes::<Vec<u8>, RootSegmentExit>()
            + sends
                * (crate::guarded_bytes::owner_wrapper_bytes::<Bytes, RootDeliveryOwner>()
                    + RootDeliveryOwner::backing_metadata_bytes())
    }
    fn budget_wake_callback(owner: Weak<PhysicalOwners>) -> impl Fn() + Send + Sync + 'static {
        move || {
            if let Some(physical) = owner.upgrade() {
                physical.wake();
            }
        }
    }

    fn core_metadata_layout(
        task: novarocks_execution_contract::TaskIdentity,
    ) -> Result<RootCoreMetadataLayout, RootChannelError> {
        use std::alloc::Layout;
        let fixed =
            ResultSupportGeometry::V1.root_fixed_schema_cursor_driver_capacity_bytes as usize;
        let overflow =
            || RootChannelError::Capacity(RootCapacityRefusal::bytes(None, Some(fixed), None));
        let stream_positions = RootProfileV1::DATA_POSITIONS
            .checked_add(1)
            .ok_or_else(overflow)?;
        let stream_backing_bytes = Layout::array::<RetainedStreamItem>(stream_positions)
            .map_err(|_| overflow())?
            .size();
        let payload_backing_bytes = Layout::array::<RootResultData>(RootProfileV1::DATA_POSITIONS)
            .map_err(|_| overflow())?
            .size();
        fn callback_arc_bytes<T>(_: &T) -> usize {
            Layout::new::<RootArcAllocation<T>>().size()
        }
        // Construct only the same callback value on the stack. This preflight
        // does not allocate or upgrade its empty Weak metadata capability.
        let budget_wake = Self::budget_wake_callback(Weak::new());
        let pool_wake = Self::pool_wake_callback(Weak::new());
        #[cfg(target_vendor = "apple")]
        let participation_custody_lock_bytes = Layout::new::<(isize, [u8; 56])>().size();
        #[cfg(not(target_vendor = "apple"))]
        let participation_custody_lock_bytes = 0;
        let parts = [
            participation_custody_lock_bytes,
            Layout::new::<RootArcAllocation<Self>>().size(),
            Layout::new::<RootArcAllocation<PhysicalOwners>>().size(),
            // The unique installed Context custody replaces Task execution
            // ownership without adding a second Root data credit or Work.
            Layout::new::<RootArcAllocation<crate::control_runtime::task::RootRetentionCustody>>()
                .size(),
            Layout::new::<RootArcAllocation<Observable>>().size(),
            stream_backing_bytes,
            payload_backing_bytes,
            Observable::bounded_backing_bytes(Self::WRITABLE_CALLBACK_CAPACITY)
                .map_err(RootChannelError::Observable)?,
            Observable::unbounded_subscription_backing_bytes()
                .map_err(RootChannelError::Observable)?,
            callback_arc_bytes(&budget_wake),
            Observable::unbounded_subscription_backing_bytes()
                .map_err(RootChannelError::Observable)?,
            callback_arc_bytes(&pool_wake),
            Self::credit_control_backing_bytes(task),
            Self::bytes_owner_metadata_bytes(),
            // The first failure retains one bounded neutral diagnostic, never
            // its original source. Its text backing belongs to this root.
            novarocks_execution_contract::status::SAFE_DETAIL_MAX_BYTES,
        ];
        let owned_bytes = parts.into_iter().try_fold(0usize, |sum, part| {
            sum.checked_add(part).ok_or_else(overflow)
        })?;
        let already_owned_contract =
            Layout::new::<RootArcAllocation<novarocks_result_types::RootOutputContract>>().size();
        let bytes = owned_bytes
            .checked_add(already_owned_contract)
            .ok_or_else(overflow)?;
        Ok(RootCoreMetadataLayout {
            bytes,
            owned_bytes,
            stream_backing_bytes,
            payload_backing_bytes,
        })
    }

    pub fn try_open(
        spec: RootResultWriteSpec,
        budget: Arc<ResultRetainedBudget>,
        limits: WorkerResultRetainedLimits,
        health: Arc<ExecutionHealth>,
    ) -> Result<Arc<Self>, RootChannelError> {
        Self::try_open_with_owner_metadata(spec, budget, limits, health, 0)
    }
    /// Account for the original host's fixed observer slot in the same Root
    /// envelope before creating either the channel or its metadata observer.
    pub fn try_open_with_owner_metadata(
        spec: RootResultWriteSpec,
        budget: Arc<ResultRetainedBudget>,
        limits: WorkerResultRetainedLimits,
        health: Arc<ExecutionHealth>,
        owner_metadata_bytes: usize,
    ) -> Result<Arc<Self>, RootChannelError> {
        Self::try_open_with_work(spec, budget, limits, health, owner_metadata_bytes, 0, None)
    }

    /// The original Task supplies the already-bound Work when opening Root.
    /// Metadata and later actual backing share the original retained budget
    /// and this Work decision for their full ownership lifetimes.
    pub fn try_open_with_work(
        spec: RootResultWriteSpec,
        budget: Arc<ResultRetainedBudget>,
        limits: WorkerResultRetainedLimits,
        health: Arc<ExecutionHealth>,
        owner_metadata_bytes: usize,
        send_metadata_bytes: usize,
        binding: Option<&QueryMemoryBinding>,
    ) -> Result<Arc<Self>, RootChannelError> {
        let work = match binding {
            Some(binding) if binding.execution() != spec.task.query_execution_id() => {
                return Err(RootChannelError::Identity);
            }
            Some(binding) => binding.delivery_account().cloned(),
            None => None,
        };
        let memory = binding
            .and_then(QueryMemoryBinding::memory_scope)
            .map(|scope| scope.open_child("RootResult"))
            .transpose()
            .map_err(|cause| {
                RootChannelError::pooled_failure(novarocks_memory::PooledFundingError::Coverage(
                    cause,
                ))
            })?;
        let observation = binding
            .filter(|_| work.is_some() || memory.is_some())
            .map(|binding| binding.observation().clone());
        spec.contract
            .validate_purpose()
            .map_err(RootChannelError::Contract)?;
        let fixed =
            ResultSupportGeometry::V1.root_fixed_schema_cursor_driver_capacity_bytes as usize;
        // Admit the sealed owner/queue layouts before constructing any of the
        // root's retained metadata. The wire frame envelope is independent.
        let layout = Self::core_metadata_layout(spec.task)?;
        let schema_bytes = match spec.contract.output() {
            novarocks_result_types::FrozenRootOutput::ClientRows(schema) => schema.backing_bytes(),
            novarocks_result_types::FrozenRootOutput::ScalarValue(schema) => schema.backing_bytes(),
            _ => 0,
        };
        let metadata_bytes = schema_bytes
            .checked_add(layout.bytes)
            .and_then(|bytes| bytes.checked_add(owner_metadata_bytes))
            .filter(|bytes| *bytes <= fixed)
            .ok_or_else(|| {
                RootChannelError::Capacity(RootCapacityRefusal::bytes(
                    schema_bytes
                        .checked_add(layout.bytes)
                        .and_then(|bytes| bytes.checked_add(owner_metadata_bytes)),
                    Some(fixed),
                    None,
                ))
            })?;
        // A runtime read may need these two original wrapper envelopes to
        // apply an ACK after Work stops. They are prepaid before Root opens.
        let work_bytes = send_metadata_bytes
            .checked_mul(ResultSupportGeometry::V1.root_live_send_holders as usize)
            .and_then(|bytes| layout.owned_bytes.checked_add(bytes))
            .filter(|bytes| *bytes <= fixed)
            .ok_or(RootChannelError::SendGeometry)?;
        let (credit, work_backing) = match budget
            .try_reserve_root_envelope(
                ResultBufferKey::Task(spec.task),
                limits.per_root().get(),
                fixed,
                memory
                    .as_ref()
                    .map(RootBackingSource::Scope)
                    .or_else(|| work.as_ref().map(RootBackingSource::Work))
                    .map(|source| (source, work_bytes)),
            )
            .map_err(|cause| Self::backing_refusal(memory.as_ref(), cause))?
        {
            Some(grants) => grants,
            None => {
                return Err(RootChannelError::Capacity(
                    RootCapacityRefusal::unavailable(fixed),
                ));
            }
        };
        let source = observation.clone();
        let create = move || {
            let stream = OrderedRetainedStream::try_new(RetainedStreamWindow::try_new(
                RootProfileV1::DATA_POSITIONS,
                RootProfileV1::DATA_POSITIONS * RootProfileV1::SEGMENT_BYTES,
            )?)?;
            // Public VecDeque constructors may return larger actual capacities.
            // Reject before constructing any further root-owned metadata.
            let actual_stream_bytes = stream.metadata_backing_bytes();
            if actual_stream_bytes > layout.stream_backing_bytes {
                return Err(RootChannelError::Capacity(RootCapacityRefusal::bytes(
                    Some(actual_stream_bytes),
                    Some(layout.stream_backing_bytes),
                    None,
                )));
            }
            let mut payloads = VecDeque::new();
            payloads
                .try_reserve_exact(RootProfileV1::DATA_POSITIONS)
                .map_err(|source| {
                    RootChannelError::reserve_backing(
                        "payload queue",
                        novarocks_execution_contract::failure::ResourceDimension::Items,
                        RootProfileV1::DATA_POSITIONS,
                        source,
                    )
                })?;
            let actual_payload_bytes = payloads.capacity() * std::mem::size_of::<RootResultData>();
            if actual_payload_bytes > layout.payload_backing_bytes {
                return Err(RootChannelError::Capacity(RootCapacityRefusal::bytes(
                    Some(actual_payload_bytes),
                    Some(layout.payload_backing_bytes),
                    None,
                )));
            }
            let physical = Arc::new(PhysicalOwners {
                task: spec.task,
                health,
                notification: Mutex::new(RootWritableNotification::default()),
                metadata_notification_held: AtomicBool::new(false),
                notification_exited: RuntimeNotify::default(),
                exit_waker: OnceLock::new(),
                producer_started: AtomicBool::new(false),
                producer_exited: AtomicBool::new(false),
                closed: AtomicBool::new(false),
                seal_in_progress: AtomicBool::new(false),
                segments: AtomicUsize::new(0),
                deliveries: AtomicUsize::new(0),
                retained_reservations: RootReservationPositions::new(),
                fixed_metadata_bytes: AtomicUsize::new(metadata_bytes),
                fixed_metadata_holders: AtomicUsize::new(0),
                changed: Notify::new(),
                writable: Arc::new(
                    Observable::try_bounded(Self::WRITABLE_CALLBACK_CAPACITY)
                        .map_err(RootChannelError::Observable)?,
                ),
                work,
                memory,
                observation,
                send_metadata_bytes,
                send_metadata_holders: AtomicUsize::new(0),
                _fixed_work_backing: work_backing,
                _fixed_credit: credit,
                _budget_owner: Arc::clone(&budget),
                #[cfg(test)]
                test_checkpoint: OnceLock::new(),
            });
            // Realize the new platform notification mutex before publication. Its
            // backing is included in the same finite core-capacity calculation.
            drop(physical.notification.lock().unwrap());
            // Realize the common version mutex and its platform condvar before
            // publication. A readiness version carries no physical-exit proof.
            physical.notification_exited.notify();
            let budget_wake =
                budget
                    .writable_observable()
                    .subscribe(Arc::new(Self::budget_wake_callback(Arc::downgrade(
                        &physical,
                    ))));
            let channel = Arc::new(Self {
                state: Mutex::new(ChannelState {
                    lifetime: RootResultLifetime::new(spec.task),
                    stream,
                    payloads,
                    retiring_payloads: None,
                    participation_owned: false,
                    finishing: false,
                    failed: None,
                    output_rows: 0,
                    active_builder: false,
                }),
                spec,
                budget,
                limits,
                physical,
                node_memory: OnceLock::new(),
                pool_wait: Mutex::new(None),
                pool_wake: OnceLock::new(),
                _budget_wake: budget_wake,
            });
            // Initialize Darwin's lazy mutex before this Arc can be shared. A
            // racing first lock would temporarily allocate multiple candidates.
            drop(channel.state.lock().unwrap());
            drop(channel.pool_wait.lock().unwrap());
            Ok(channel)
        };
        match source {
            Some(origin) => origin.run_precredited(create),
            None => create(),
        }
    }
    pub fn spec(&self) -> &RootResultWriteSpec {
        &self.spec
    }
    pub fn work_account(&self) -> Option<&Account> {
        self.physical.work.as_ref()
    }

    pub fn memory_scope(&self) -> Option<&MemoryScope> {
        self.physical.memory.as_ref()
    }

    pub fn bind_pool_readiness(self: &Arc<Self>, node: Arc<NodeMemory>) {
        let wait = node
            .watch_pool_decrease()
            .expect("open Root has an installed pool");
        let subscribe = || {
            wait.notification()
                .observable
                .subscribe(Arc::new(Self::pool_wake_callback(Arc::downgrade(self))))
        };
        let subscription = if let Some(observation) = self.precredited_observation() {
            observation.run_precredited(subscribe)
        } else {
            subscribe()
        };
        assert!(
            self.node_memory.set(node).is_ok(),
            "one original Root memory pool"
        );
        assert!(
            self.pool_wake.set(subscription).is_ok(),
            "one Root pool subscription"
        );
    }

    fn pool_wake_callback(root: Weak<Self>) -> impl Fn() + Send + Sync + 'static {
        move || {
            if let Some(root) = root.upgrade() {
                let ready = root
                    .pool_wait
                    .lock()
                    .unwrap()
                    .as_ref()
                    .is_some_and(PoolMemoryWait::has_decreased);
                if ready {
                    root.physical.wake();
                }
            }
        }
    }

    fn watch_pool_decrease(&self) -> Option<PoolMemoryWait> {
        self.node_memory.get()?.watch_pool_decrease()
    }

    fn finish_pool_attempt(&self, wait: Option<PoolMemoryWait>, blocked: bool) {
        let mut waiting = self.pool_wait.lock().unwrap();
        *waiting = wait.filter(|_| blocked && !self.physical.closed.load(Ordering::Acquire));
        let missed = waiting.as_ref().is_some_and(PoolMemoryWait::has_decreased);
        drop(waiting);
        if missed {
            self.physical.wake();
        }
    }

    pub fn precredited_observation(&self) -> Option<&LaneShards> {
        self.physical.observation.as_ref()
    }

    pub fn run_precredited<T>(&self, allocate: impl FnOnce() -> T) -> T {
        match self.precredited_observation() {
            Some(origin) => origin.run_precredited(allocate),
            None => allocate(),
        }
    }

    fn backing_refusal(
        scope: Option<&MemoryScope>,
        cause: crate::result_buffer::RootBackingReservationError,
    ) -> RootChannelError {
        match cause {
            crate::result_buffer::RootBackingReservationError::Retained(cause) => {
                RootChannelError::Funding(cause)
            }
            crate::result_buffer::RootBackingReservationError::Work(cause) => {
                RootChannelError::WorkBacking(cause)
            }
            crate::result_buffer::RootBackingReservationError::Pool(cause) => {
                RootChannelError::pool_refusal(
                    scope.expect("pooled backing has a MemoryScope"),
                    cause,
                )
            }
        }
    }

    /// Checks the original channel and Work before making a result visible.
    pub fn accept_delivery(&self) -> Result<(), RootChannelError> {
        let state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() || state.failed.is_some() || state.lifetime.end().is_some()
        {
            return Err(RootChannelError::Closed);
        }
        self.check_work_publication()
    }

    pub fn check_memory_limit(&self) -> Result<(), RootChannelError> {
        self.memory_publication_pending().map(|_| ())
    }

    pub fn memory_publication_pending(&self) -> Result<bool, RootChannelError> {
        use novarocks_memory::MemoryLimitStatus;
        if let Some(scope) = self.memory_scope() {
            return match scope.limit_status() {
                MemoryLimitStatus::Open => Ok(false),
                MemoryLimitStatus::Publishing => Ok(true),
                MemoryLimitStatus::Exceeded(cause) => Err(RootChannelError::Execution(
                    novarocks_execution::runtime::task::ExecutionFailure::task_memory_limit(
                        scope, cause,
                    ),
                )),
            };
        }
        Ok(false)
    }

    fn check_work_publication(&self) -> Result<(), RootChannelError> {
        self.check_memory_limit()?;
        if let Some(work) = self.work_account() {
            work.check_work_publication()
                .map_err(|cause| RootChannelError::WorkPublication(cause.into()))?;
        }
        Ok(())
    }

    pub fn try_reserve_metadata(
        &self,
        bytes: usize,
    ) -> Result<RootMetadataReservation, RootChannelError> {
        self.try_reserve_metadata_for(bytes, false)
    }

    fn try_reserve_metadata_for(
        &self,
        bytes: usize,
        send: bool,
    ) -> Result<RootMetadataReservation, RootChannelError> {
        let state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        if bytes < std::mem::size_of::<RootMetadataReservation>() {
            return Err(RootChannelError::MetadataTooSmall {
                requested: bytes,
                minimum: std::mem::size_of::<RootMetadataReservation>(),
            });
        }
        let backing_source = self.physical.backing_source();
        let prepaid_send = send && backing_source.is_some();
        let work_backing = self
            .physical
            .update_metadata(bytes, true, prepaid_send, || {
                if send {
                    if prepaid_send && bytes > self.physical.send_metadata_bytes {
                        return Err(RootChannelError::SendGeometry);
                    }
                    return Ok(None);
                }
                backing_source
                    .map(|source| {
                        source
                            .reserve(bytes)
                            .map_err(|cause| Self::backing_refusal(self.memory_scope(), cause))
                    })
                    .transpose()
            })?;
        drop(state);
        let reservation = RootMetadataReservation {
            bytes,
            owner: Arc::clone(&self.physical),
            work_backing,
        };
        Ok(reservation)
    }
    pub fn writable_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.physical.writable)
    }
    pub fn try_reserve(&self, bytes: usize) -> Result<ResultWriteAdmission, RootChannelError> {
        let wait = self.watch_pool_decrease();
        let result = self.try_reserve_funding(bytes, || {
            self.budget
                .try_reserve_root_backing(
                    ResultBufferKey::Task(self.spec.task),
                    self.limits.per_root().get(),
                    bytes,
                    self.physical.backing_source(),
                )
                .map_err(|cause| Self::backing_refusal(self.memory_scope(), cause))
        });
        self.finish_pool_attempt(wait, matches!(result, Ok(ResultWriteAdmission::Blocked)));
        result
    }

    /// The original input window protects custody and possible hydration.
    /// It transfers the existing Chunk, whose backing retains its own Work
    /// charges. The reserved ceiling is not new Root-owned physical backing.
    pub fn try_reserve_input(
        &self,
        bytes: usize,
    ) -> Result<ResultWriteAdmission, RootChannelError> {
        self.try_reserve_funding(bytes, || {
            self.budget
                .try_reserve(
                    ResultBufferKey::Task(self.spec.task),
                    self.limits.per_root().get(),
                    bytes,
                )
                .map_err(RootChannelError::Funding)
        })
    }
    fn try_reserve_funding(
        &self,
        bytes: usize,
        fund: impl FnOnce() -> Result<ResultWriteAdmission, RootChannelError>,
    ) -> Result<ResultWriteAdmission, RootChannelError> {
        // A borrower owns its physical position before leaving the same fence
        // that closes admission. Funding and its foreign destructors remain
        // outside this lock. A seal cannot observe idle between these steps.
        let mut position = {
            let state = self.state.lock().unwrap();
            if !state.lifetime.allows_read() {
                return Err(RootChannelError::Closed);
            }
            // Scratch and input are the only retained reservation authors.
            // Small reservations cannot grow an unbounded list of credit objects.
            let positions = Self::retained_reservation_positions();
            if !self.physical.retained_reservations.try_admit(positions) {
                return Ok(ResultWriteAdmission::Blocked);
            }
            PhysicalReservationPosition(Arc::clone(&self.physical), false)
        };
        let granted = fund()?;
        let ResultWriteAdmission::Granted(credit) = granted else {
            return Ok(ResultWriteAdmission::Blocked);
        };
        if !self.state.lock().unwrap().lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        position.1 = true;
        let owner = RetainedReservationOwner {
            credit: Mutex::new(credit),
            _position: position,
        };
        Ok(ResultWriteAdmission::Granted(ResultWriteCredit::new(
            bytes,
            move |released| owner.release(released),
        )))
    }
    /// Called by the creation transaction after the exact context takes this
    /// channel. A provisional preparation channel is never a readable route.
    pub fn mark_participation_owned(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        state.participation_owned = true;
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
            use novarocks_execution_contract::failure::FailureProjection;
            let failure = RootProducerFailure::RowCount {
                committed: state.output_rows,
                requested: rows,
            };
            // This local integer-only author freezes its own neutral facts.
            // The original source is created and handed off once outside the
            // lock; retained channel metadata never owns an error occurrence.
            state.failed = Some(RootFailureObservation::new(
                failure.failure_fact(),
                novarocks_execution_contract::status::SafeDetail::truncating(
                    "root output row count exceeds its u64 carrier",
                ),
            ));
            drop(state);
            return Err(RootChannelError::Execution(
                novarocks_execution::runtime::task::ExecutionFailure::from_domain(failure),
            ));
        };
        self.check_work_publication()?;
        state.output_rows = total;
        Ok(())
    }
    pub fn request_finish(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        self.check_work_publication()?;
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
            RootProducerState::ParticipationHeld
        } else if state.finishing {
            RootProducerState::Finishing
        } else {
            RootProducerState::Accepting
        }
    }
    pub fn try_segment(self: &Arc<Self>) -> Result<Option<RootSegmentBuilder>, RootChannelError> {
        let wait = self.watch_pool_decrease();
        let result = self.try_segment_allocating(|backing, capacity| {
            backing.try_reserve_exact(capacity).map_err(|source| {
                RootChannelError::reserve_backing(
                    "segment",
                    novarocks_execution_contract::failure::ResourceDimension::Bytes,
                    capacity,
                    source,
                )
            })
        });
        self.finish_pool_attempt(wait, matches!(result, Ok(None)));
        result
    }
    fn try_segment_allocating(
        self: &Arc<Self>,
        allocate: impl FnOnce(&mut Vec<u8>, usize) -> Result<(), RootChannelError>,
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
        if state.active_builder
            || state.stream.snapshot().data_positions == RootProfileV1::DATA_POSITIONS
        {
            return Ok(None);
        }
        let geometry = ResultSupportGeometry::V1;
        let limit = (geometry.root_active_segment_positions
            + geometry.root_queued_segment_positions
            + geometry.root_retired_segment_tail_positions) as usize;
        if self.physical.segments.load(Ordering::Acquire) >= limit {
            return Ok(None);
        }
        let capacity = geometry.root_segment_backing_capacity_bytes as usize;
        let credit = match self
            .budget
            .try_reserve_root_backing(
                ResultBufferKey::Task(self.spec.task),
                self.limits.per_root().get(),
                capacity,
                self.physical.backing_source(),
            )
            .map_err(|cause| Self::backing_refusal(self.memory_scope(), cause))?
        {
            ResultWriteAdmission::Granted(credit) => credit,
            ResultWriteAdmission::Blocked => return Ok(None),
        };
        self.physical.segments.fetch_add(1, Ordering::AcqRel);
        state.active_builder = true;
        drop(state);
        // Allocation failure destroys real owners and invokes readiness
        // callbacks. No such callback may run under the channel mutex.
        let mut builder = RootSegmentBuilder {
            backing: Vec::new(),
            _credit: credit,
            position: PhysicalSegmentPosition(Arc::clone(&self.physical)),
            active: ActiveBuilderPosition(Some(Arc::downgrade(self))),
        };
        // An attributed segment contains the original eight-byte token.
        // The retained byte credit covers this real requested layout too.
        let footer = self.precredited_observation().map_or(0, |_| {
            novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES
        });
        self.run_precredited(|| allocate(&mut builder.backing, capacity - footer))?;
        let actual_backing = builder.backing.capacity().saturating_add(footer);
        if actual_backing > builder._credit.bytes() {
            return Err(RootChannelError::Capacity(RootCapacityRefusal::bytes(
                Some(actual_backing),
                Some(builder._credit.bytes()),
                None,
            )));
        }
        Ok(Some(builder))
    }
    /// Publication consumes the sole builder. Data(+End) is immutable; a
    /// later finish publishes a separate End instead of changing old Data.
    pub fn publish_segment(
        &self,
        mut builder: RootSegmentBuilder,
        bytes: usize,
        end: bool,
    ) -> Result<(), RootChannelError> {
        if !Arc::ptr_eq(&builder.position.0, &self.physical) {
            return Err(RootChannelError::ForeignBuilder);
        }
        let mut state = self.state.lock().unwrap();
        if !state.active_builder {
            return Err(RootChannelError::Producer);
        }
        state.active_builder = false;
        builder.active.0 = None;
        if state.failed.is_some() {
            return Err(RootChannelError::Producer);
        }
        if bytes == 0
            || bytes > builder.backing.len()
            || bytes > RootProfileV1::SEGMENT_BYTES
            || self.spec.contract.kind() == RootOutputKind::CountOnly
        {
            return Err(RootChannelError::Payload);
        }
        if end && !state.finishing {
            return Err(RootChannelError::Producer);
        }
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        self.check_work_publication()?;
        let published = state.stream.publish_data(bytes, end)?;
        let terminal = published.end_sequence.map(|sequence| RootResultEnd {
            sequence: NonZeroU64::new(sequence).unwrap(),
            output_rows: state.output_rows,
        });
        let data = RootResultData::try_new(
            self.spec.contract.kind(),
            NonZeroU64::new(published.data_sequence.unwrap()).unwrap(),
            self.run_precredited(|| builder.into_body(bytes)),
            terminal,
        )
        .map_err(RootChannelError::Record)?;
        state.payloads.push_back(data);
        if let Some(terminal) = terminal {
            state
                .lifetime
                .end_published(terminal)
                .map_err(RootChannelError::Lifetime)?;
        }
        drop(state);
        self.physical.wake();
        Ok(())
    }
    pub fn publish_end(&self) -> Result<(), RootChannelError> {
        let mut state = self.state.lock().unwrap();
        if !state.finishing || state.active_builder || state.failed.is_some() {
            return Err(RootChannelError::Producer);
        }
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        self.check_work_publication()?;
        let published = state.stream.publish_end()?;
        let end = RootResultEnd {
            sequence: NonZeroU64::new(published.end_sequence.unwrap()).unwrap(),
            output_rows: state.output_rows,
        };
        state
            .lifetime
            .end_published(end)
            .map_err(RootChannelError::Lifetime)?;
        drop(state);
        self.physical.wake();
        Ok(())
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
            retained_reservations: self.physical.retained_reservations.count(),
            metadata_holders: self.physical.fixed_metadata_holders.load(Ordering::Acquire)
                + usize::from(
                    self.physical
                        .metadata_notification_held
                        .load(Ordering::Acquire),
                ),
            metadata_bytes: self.physical.fixed_metadata_bytes.load(Ordering::Acquire),
        }))
    }
    /// Task execution may relinquish this Root without consuming its End or
    /// destroying Context-retained buffers. Producer exit remains independent.
    pub(crate) fn producer_retirement_ready(&self) -> bool {
        let state = self
            .state
            .lock()
            .expect("original Root producer retirement");
        (!self.physical.producer_started.load(Ordering::Acquire)
            || self.physical.producer_exited.load(Ordering::Acquire))
            && state.lifetime.validate_task_retirement().is_ok()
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
            && self.physical.retained_reservations.count() == 0
            && self.physical.fixed_metadata_holders.load(Ordering::Acquire) == 0
            && !self
                .physical
                .metadata_notification_held
                .load(Ordering::Acquire)
    }
    /// The host reaper must multiplex this readiness source with its other
    /// admitted duties, including after Core failure. Obtain the version,
    /// check physical_idle, then wait only if the predicate is still false.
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
    pub fn notification_exit_notice(&self) -> RootNotificationExitNotice<'_> {
        RootNotificationExitNotice {
            ready: &self.physical.notification_exited,
        }
    }
    /// Close notification admission only after the sealed root's actual
    /// owners, seal work and entire notification drain have exited. Success
    /// is stable through the registry's later convergence assertion.
    pub(crate) fn try_join_physical(&self) -> bool {
        let state = self.state.lock().unwrap();
        let mut notification = self
            .physical
            .notification
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if notification.joined {
            return true;
        }
        if !state.stream.snapshot().sealed
            || self.physical.seal_in_progress.load(Ordering::Acquire)
            || (self.physical.producer_started.load(Ordering::Acquire)
                && !self.physical.producer_exited.load(Ordering::Acquire))
            || self.physical.segments.load(Ordering::Acquire) != 0
            || self.physical.deliveries.load(Ordering::Acquire) != 0
            || self.physical.retained_reservations.count() != 0
            || self.physical.fixed_metadata_holders.load(Ordering::Acquire) != 0
            || notification.running
            || notification.pending
            || notification.failed
            || self
                .physical
                .metadata_notification_held
                .load(Ordering::Acquire)
        {
            return false;
        }
        notification.joined = true;
        true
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
            self.physical.retained_reservations.close();
            state.stream.seal();
            state.retiring_payloads = Some(std::mem::take(&mut state.payloads));
        }
    }
    pub fn finish_seal(&self) {
        self.pool_wait.lock().unwrap().take();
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
        if !state.participation_owned {
            return Err(RootChannelError::Identity);
        }
        Ok((!state.lifetime.allows_read()).then(|| state.stream.snapshot().consumed_through))
    }
    /// Mint the read owner under the channel's original seal fence.
    /// A looked-up Arc alone does not prove an admitted read or join lifetime.
    pub fn begin_read(
        self: &Arc<Self>,
        read: &RootResultRead,
    ) -> Result<RootChannelRead, RootChannelError> {
        if read.root_task() != self.spec.task
            || read.profile() != self.spec.contract.profile()
            || read.kind() != self.spec.contract.kind()
        {
            return Err(RootChannelError::Identity);
        }
        let state = self.state.lock().unwrap();
        if !state.participation_owned {
            return Err(RootChannelError::Identity);
        }
        if !state.lifetime.allows_read() {
            return Err(RootChannelError::Closed);
        }
        let limit = ResultSupportGeometry::V1.root_live_send_holders as usize;
        self.physical
            .deliveries
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| {
                (n < limit).then_some(n + 1)
            })
            .map_err(|committed| {
                RootChannelError::Capacity(RootCapacityRefusal::positions(limit, committed))
            })?;
        let guard = RootDeliveryOwner {
            position: Some(Arc::new(RootDeliveryPosition {
                physical: Arc::clone(&self.physical),
                request_body: std::sync::OnceLock::new(),
            })),
        };
        Ok(RootChannelRead {
            channel: Arc::clone(self),
            request: read.clone(),
            guard,
        })
    }
    pub async fn read(
        self: &Arc<Self>,
        read: &RootResultRead,
    ) -> Result<RootResultDelivery, RootChannelError> {
        match self.begin_read(read) {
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
            let reply = self.read_once(read, &guard)?;
            if !matches!(reply.outcome, RootReadOutcome::NotReady)
                || tokio::time::Instant::now() >= deadline
            {
                return Ok(RootResultDelivery { reply, guard });
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return Ok(RootResultDelivery { reply, guard });
            }
        }
    }
    fn read_once(
        &self,
        read: &RootResultRead,
        guard: &RootDeliveryOwner,
    ) -> Result<RootResultReply, RootChannelError> {
        let (reply, acknowledged_end, retired) = {
            let mut state = self.state.lock().unwrap();
            if !state.participation_owned {
                return Err(RootChannelError::Identity);
            }
            if !state.lifetime.allows_read() {
                return Ok(self.reply(
                    state.stream.snapshot().consumed_through,
                    RootReadOutcome::AwaitTerminalControl,
                ));
            }
            let (accepted, retired) = state.acknowledge_and_retire(read.consumed())?;
            let acknowledged_end = state
                .lifetime
                .end()
                .filter(|end| {
                    read.consumed() >= end.sequence.get() && accepted >= end.sequence.get()
                })
                .map(|_| RootEndAcknowledged { _private: () });
            let outcome = (|| {
                if read.wanted().is_some()
                    && state.failed.is_none()
                    && self.memory_publication_pending()?
                {
                    return Ok(RootReadOutcome::NotReady);
                }
                Ok(match read.wanted() {
                    None => RootReadOutcome::AckOnly,
                    Some(wanted) => match state.stream.offer(wanted.get())? {
                        OfferOutcome::Retired { .. } => RootReadOutcome::Retired,
                        OfferOutcome::NotReady { .. } if state.failed.is_some() => {
                            RootReadOutcome::AwaitTerminalControl
                        }
                        OfferOutcome::NotReady { .. } => RootReadOutcome::NotReady,
                        OfferOutcome::Ready { item, .. } => match item.kind {
                            RetainedItemKind::Data { .. } => {
                                let data = state
                                    .payloads
                                    .iter()
                                    .find(|data| data.sequence().get() == item.sequence)
                                    .ok_or(RootChannelError::Payload)?;
                                let body = crate::guarded_bytes::bytes_with_exit_guard(
                                    data.body().clone(),
                                    guard.clone(),
                                );
                                RootReadOutcome::Data(
                                    RootResultData::try_new(
                                        data.kind(),
                                        data.sequence(),
                                        body,
                                        data.end_after_data(),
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
                outcome.map(|outcome| self.reply(accepted, outcome)),
                acknowledged_end,
                retired,
            )
        };
        // The exact admitted R accepts this fact before a foreign retired
        // payload destructor or a NotReady await can interrupt the reader.
        if let Some(fact) = acknowledged_end {
            guard.note_end_acknowledged(fact);
        }
        drop(retired);
        self.physical.writable.notify_observers();
        reply
    }

    /// Apply only the request's cumulative ACK. No payload alias or new read
    /// position is constructed here. Retired allocations exit outside the
    /// channel lock, before the admitted read offers a new payload.
    fn apply_consumed(
        &self,
        consumed: u64,
        guard: &RootDeliveryOwner,
    ) -> Result<u64, RootChannelError> {
        let (accepted, acknowledged_end, retired) = {
            let mut state = self.state.lock().unwrap();
            if !state.participation_owned {
                return Err(RootChannelError::Identity);
            }
            if !state.lifetime.allows_read() {
                return Err(RootChannelError::Closed);
            }
            let (accepted, retired) = state.acknowledge_and_retire(consumed)?;
            let acknowledged_end = state
                .lifetime
                .end()
                .filter(|end| consumed >= end.sequence.get() && accepted >= end.sequence.get())
                .map(|_| RootEndAcknowledged { _private: () });
            (accepted, acknowledged_end, retired)
        };
        if let Some(fact) = acknowledged_end {
            guard.note_end_acknowledged(fact);
        }
        drop(retired);
        self.physical.writable.notify_observers();
        Ok(accepted)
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
        if state.participation_owned
            && self.physical.producer_exited.load(Ordering::Acquire)
            && state.lifetime.end().is_some()
            && state.lifetime.allows_read()
        {
            state
                .lifetime
                .handoff_to_participation()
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
            use novarocks_execution_contract::failure::FailureProjection;
            let cause = RootProducerFailure::ExitedWithoutEnd;
            state.failed = Some(RootFailureObservation::new(
                cause.failure_fact(),
                novarocks_execution_contract::status::SafeDetail::truncating(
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
/// The same admitted read's body lifetime and bounded metadata ACK sink.
/// Only the Worker R body implements this crate-private attachment. The
/// channel supplies its private receipt outside the channel lock; this grants
/// no resource factory, new input or physical-exit authority.
pub(crate) trait RootDeliveryAttachment: Send + Sync {
    fn end_acknowledged(&self, fact: RootEndAcknowledged);
}
struct RootDeliveryPosition {
    physical: Arc<PhysicalOwners>,
    // The real read R follows the same position already carried by every
    // returned Bytes clone/slice, rather than only the response wrapper.
    request_body: std::sync::OnceLock<Arc<dyn RootDeliveryAttachment>>,
}
impl RootDeliveryOwner {
    fn note_end_acknowledged(&self, fact: RootEndAcknowledged) {
        if let Some(body) = self
            .position
            .as_ref()
            .and_then(|position| position.request_body.get())
        {
            // Attachment and read were bound to the same Task/R before ACK.
            // A direct channel reader without a Worker R has no such sink.
            body.end_acknowledged(fact);
        }
    }
    fn backing_metadata_bytes() -> usize {
        std::alloc::Layout::new::<[AtomicUsize; 2]>()
            .extend(std::alloc::Layout::new::<RootDeliveryPosition>())
            .expect("fixed root delivery Arc layout fits usize")
            .0
            .pad_to_align()
            .size()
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
/// Private, non-Clone receipt from this actual admitted read's channel-lock
/// ACK transaction. Identity is retained by the original position/R binding.
/// No Root Arc, delivery guard or payment is held by this neutral marker.
pub(crate) struct RootEndAcknowledged {
    _private: (),
}
impl RootChannelRead {
    pub(crate) fn attach_delivery_lifetime(
        &mut self,
        holder: Arc<dyn RootDeliveryAttachment>,
    ) -> Result<(), Arc<dyn RootDeliveryAttachment>> {
        // The once-only attachment cell is the authority for this original
        // position. Existing lifetime aliases do not grant another attachment
        // or require replacing the original delivery owner.
        let Some(position) = self.guard.position.as_ref() else {
            return Err(holder);
        };
        position.request_body.set(holder)
    }
    /// Apply this original admission's ACK before offering the next payload.
    /// This neither offers a payload nor creates another read holder. A repeat
    /// by `read()` is idempotent; seal winning this cut refuses the late ACK.
    pub fn apply_consumed(&self) -> Result<u64, RootChannelError> {
        self.channel
            .apply_consumed(self.request.consumed(), &self.guard)
    }
    /// Snapshot the actual applied ACK frontier of this original admission.
    /// In particular, metadata admission losing to seal can return a closed marker
    /// without rerouting, applying the late ACK or minting another read owner.
    pub fn accepted_consumed(&self) -> u64 {
        self.channel.snapshot().consumed_through
    }
    /// Suballocate finite wrapper/Arc metadata from the original fixed
    /// root envelope before constructing them. The returned owner follows the
    /// actual wrappers and aliases, independently of handler completion.
    pub fn try_reserve_send_metadata(
        &self,
        bytes: usize,
    ) -> Result<RootMetadataReservation, RootChannelError> {
        self.channel.try_reserve_metadata_for(bytes, true)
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
mod tests {
    use super::*;
    use novarocks_execution_contract::TaskIdentity;
    use novarocks_result_types::{
        FrozenRootOutput, InternalResultDomain, RootOutputContract, RootProfileId,
    };
    use novarocks_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId, WorkerProcessId};
    use std::num::NonZeroUsize;
    use std::time::Duration;

    fn notification_checkpoint(
        channel: &Arc<RootResultChannel>,
        point: RootNotificationTestPoint,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, observed) = std::sync::mpsc::sync_channel(1);
        let (resume, released) = std::sync::mpsc::sync_channel(1);
        let released = Mutex::new(released);
        let once = AtomicBool::new(true);
        assert!(
            channel
                .physical
                .test_checkpoint
                .set(Arc::new(move |seen| {
                    if seen == point && once.swap(false, Ordering::AcqRel) {
                        let _ = entered.send(());
                        let _ = released.lock().unwrap().recv();
                    }
                }))
                .is_ok()
        );
        (observed, resume)
    }

    #[test]
    fn last_metadata_exit_hands_off_before_a_zero_owner_snapshot() {
        let (channel, _) = channel(facts());
        let metadata = channel
            .try_reserve_metadata(std::mem::size_of::<RootMetadataReservation>())
            .unwrap();
        channel.close(RootRetentionClose::ParticipationReleased);
        let (entered, resume) =
            notification_checkpoint(&channel, RootNotificationTestPoint::OwnerExitCommitted);
        let exit = std::thread::spawn(move || drop(metadata));
        let observed = entered.recv_timeout(Duration::from_secs(5));
        let owners = channel
            .physical
            .fixed_metadata_holders
            .load(Ordering::Acquire);
        let idle = channel.physical_idle();
        let joined = channel.try_join_physical();
        // Join real threads before asserting, even if the regression returned
        // a false idle observation. No test failure strands the barrier.
        let _ = resume.send(());
        let exited = exit.join();
        assert!(observed.is_ok());
        assert!(exited.is_ok());
        assert_eq!(owners, 0);
        assert!(!idle, "last owner has handed off real notification work");
        assert!(!joined);
        assert!(channel.try_join_physical());
    }

    #[test]
    fn pending_notification_pass_has_no_physical_idle_gap() {
        let (channel, _) = channel(facts());
        channel.close(RootRetentionClose::ParticipationReleased);
        let weak = Arc::downgrade(&channel.physical);
        let once = AtomicBool::new(true);
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        channel
            .writable_observable()
            .try_add_observer(Arc::new(move || {
                counted.fetch_add(1, Ordering::AcqRel);
                if once.swap(false, Ordering::AcqRel) {
                    weak.upgrade().unwrap().wake();
                }
            }))
            .unwrap();
        let (entered, resume) = notification_checkpoint(
            &channel,
            RootNotificationTestPoint::NotificationPassReturned,
        );
        let physical = channel.physical.clone();
        let notification = std::thread::spawn(move || physical.wake());
        let observed = entered.recv_timeout(Duration::from_secs(5));
        let idle = channel.physical_idle();
        let joined = channel.try_join_physical();
        let _ = resume.send(());
        let exited = notification.join();
        assert!(observed.is_ok());
        assert!(exited.is_ok());
        assert!(
            !idle,
            "a pending second pass keeps the original physical owner"
        );
        assert!(!joined);
        assert_eq!(calls.load(Ordering::Acquire), 2);
        assert!(channel.try_join_physical());
    }

    #[test]
    fn sealed_empty_batch_and_late_wakes_obey_the_join_cut() {
        let (channel, _) = channel(facts());
        channel.seal_reads(RootRetentionClose::ParticipationReleased);
        channel.seal_reads(RootRetentionClose::ParticipationReleased);
        assert!(
            !channel.physical_idle(),
            "the first empty seal still has real finish work"
        );
        assert!(!channel.try_join_physical());
        channel.finish_seal();
        assert!(channel.physical_idle());
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        channel
            .writable_observable()
            .try_add_observer(Arc::new(move || {
                counted.fetch_add(1, Ordering::AcqRel);
            }))
            .unwrap();
        // These public repeated seal calls must not manufacture another empty
        // retirement or call a foreign observer, even before the join cut.
        channel.finish_seal();
        channel.seal_reads(RootRetentionClose::ParticipationAborted);
        channel.finish_seal();
        assert_eq!(calls.load(Ordering::Acquire), 0);
        assert!(channel.try_join_physical());
        channel.physical.wake();
        assert!(channel.physical_idle());
        assert_eq!(
            calls.load(Ordering::Acquire),
            0,
            "joined notification admission cannot reopen"
        );
    }

    #[test]
    fn active_builder_tail_exits_before_the_last_segment_position() {
        let (channel, _) = channel(facts());
        let builder = channel.try_segment().unwrap().unwrap();
        let weak = Arc::downgrade(&channel);
        let late_active = Arc::new(AtomicBool::new(false));
        let observed = late_active.clone();
        channel
            .writable_observable()
            .try_add_observer(Arc::new(move || {
                let root = weak.upgrade().unwrap();
                if root.physical.segments.load(Ordering::Acquire) == 0 {
                    observed.fetch_or(root.state.lock().unwrap().active_builder, Ordering::AcqRel);
                }
            }))
            .unwrap();
        drop(builder);
        assert!(!late_active.load(Ordering::Acquire));
        assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
    }

    #[test]
    fn sealed_channel_notifies_the_last_tentative_funding_exit() {
        // Blocked, refused, unwound and granted-after-seal calls all retain
        // the same physical position until their real funding stack exits.
        for outcome in 0..4 {
            let (channel, _) = channel(FrozenRootOutput::CountOnly);
            let (entered, funding_entered) = std::sync::mpsc::sync_channel(0);
            let (release, funding_release) = std::sync::mpsc::sync_channel(0);
            let funded_channel = Arc::clone(&channel);
            let worker = std::thread::spawn(move || {
                funded_channel.try_reserve_funding(1, || {
                    assert!(funded_channel.state.try_lock().is_ok());
                    entered.send(()).unwrap();
                    funding_release.recv().unwrap();
                    match outcome {
                        0 => Ok(ResultWriteAdmission::Blocked),
                        1 => Err(RootChannelError::Closed),
                        2 => panic!("original funding call did not return normally"),
                        3 => {
                            let on_release = Arc::clone(&funded_channel);
                            Ok(ResultWriteAdmission::Granted(ResultWriteCredit::new(
                                1,
                                move |_| assert!(on_release.state.try_lock().is_ok()),
                            )))
                        }
                        _ => unreachable!(),
                    }
                })
            });
            funding_entered.recv().unwrap();
            channel.close(RootRetentionClose::ParticipationAborted);
            assert_eq!(channel.physical.retained_reservations.count(), 1);
            let (notified, notification) = std::sync::mpsc::sync_channel(1);
            let subscription = channel.writable_observable().subscribe(Arc::new(move || {
                // One coalesced notification is enough for the original
                // custodian to recheck the actual physical owners.
                let _ = notified.try_send(());
            }));
            let observed = channel.writable_observable().generation();
            assert!(!channel.physical_idle());
            release.send(()).unwrap();
            match (outcome, worker.join()) {
                (0, Ok(Ok(ResultWriteAdmission::Blocked))) | (2, Err(_)) => {}
                (1 | 3, Ok(Err(RootChannelError::Closed))) => {}
                _ => panic!("unexpected funding result"),
            }
            assert!(channel.physical_idle());
            assert!(
                channel.writable_observable().generation() > observed,
                "the last sealed borrower must wake its registered custodian"
            );
            assert!(notification.try_recv().is_ok());
            drop(subscription);
        }
    }

    #[test]
    fn closed_channel_is_a_stop_observation_not_an_originating_task_failure() {
        use novarocks_execution_contract::failure::{
            FailureClass, FailureEvidence, FailureProjection,
        };
        let error = RootChannelError::Closed;
        let fact = error.failure_fact();
        assert_eq!(fact.class(), FailureClass::Control);
        assert_eq!(fact.evidence(), FailureEvidence::StopObservation);
        assert_eq!(fact.reason().code(), 46);
        assert_eq!(fact.resource(), None);
        assert_eq!(error.into_execution().failure_fact(), fact);
    }

    #[tokio::test]
    async fn ownership_snapshot_distinguishes_ack_from_last_alias_and_producer_exit() {
        let (channel, _) = channel(facts());
        channel.mark_participation_owned().unwrap();
        let producer = channel.start_producer().unwrap();
        channel.request_finish().unwrap();
        publish(&channel, b"abc", true);
        let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let alias = data(&offered).body().clone();
        let before = channel.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!(
            (
                before.channels,
                before.producers_running,
                before.producers_exited
            ),
            (1, 1, 0)
        );
        assert_eq!(
            (
                before.ends_published,
                before.ends_acknowledged,
                before.data_positions
            ),
            (1, 0, 1)
        );
        assert_eq!((before.segments, before.deliveries), (1, 1));
        drop(offered);
        assert!(producer.finish_encoder().is_none());
        // End has sequence 2; ACK-only retires logical Data and End together.
        let ack = channel.read(&read(&channel, None, 2)).await.unwrap();
        drop(ack);
        let acknowledged = channel.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!(
            (
                acknowledged.producers_running,
                acknowledged.producers_exited
            ),
            (0, 1)
        );
        assert_eq!(
            (
                acknowledged.ends_acknowledged,
                acknowledged.data_positions,
                acknowledged.payload_bytes
            ),
            (1, 0, 0)
        );
        // The original offered body alias also keeps its read/delivery guard.
        assert_eq!((acknowledged.segments, acknowledged.deliveries), (1, 1));
        channel.close(RootRetentionClose::ParticipationReleased);
        assert_eq!(channel.try_ownership_snapshot().unwrap().unwrap().sealed, 1);
        assert!(!channel.physical_idle());
        drop(alias);
        let exited = channel.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!((exited.segments, exited.deliveries), (0, 0));
        assert!(channel.physical_idle());
    }

    #[test]
    fn ownership_snapshot_busy_poison_and_overflow_are_not_zero_usage() {
        let (channel, _) = channel(facts());
        let guard = channel.state.lock().unwrap();
        assert_eq!(channel.try_ownership_snapshot().unwrap(), None);
        drop(guard);
        let poison = Arc::clone(&channel);
        assert!(
            std::thread::spawn(move || {
                let _guard = poison.state.lock().unwrap();
                panic!("poison actual root channel");
            })
            .join()
            .is_err()
        );
        assert_eq!(
            channel.try_ownership_snapshot(),
            Err(RootOwnershipSnapshotError::ChannelPoisoned)
        );
        let mut saturated = RootOwnershipSnapshot {
            segments: usize::MAX,
            ..Default::default()
        };
        assert!(
            saturated
                .try_add(RootOwnershipSnapshot {
                    segments: 1,
                    ..Default::default()
                })
                .is_none()
        );
    }

    fn task() -> TaskIdentity {
        TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            WorkerProcessId::new_v7(),
        )
    }
    fn channel(output: FrozenRootOutput) -> (Arc<RootResultChannel>, Arc<ResultRetainedBudget>) {
        let limits =
            WorkerResultRetainedLimits::try_new(256 * 1024 * 1024, 4 * 1024 * 1024 * 1024).unwrap();
        let budget = ResultRetainedBudget::new(limits.per_process());
        let channel = RootResultChannel::try_open(
            RootResultWriteSpec {
                task: task(),
                contract: Arc::new(RootOutputContract::new(RootProfileId::V1, output)),
            },
            Arc::clone(&budget),
            limits,
            Arc::new(ExecutionHealth::default()),
        )
        .unwrap();
        (channel, budget)
    }
    #[test]
    fn metadata_growth_uses_one_holder_and_failed_growth_never_mutates_coverage() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        let baseline = channel
            .physical
            .fixed_metadata_bytes
            .load(Ordering::Acquire);
        let bytes = std::mem::size_of::<RootMetadataReservation>();
        let mut metadata = channel.try_reserve_metadata(bytes).unwrap();
        for _ in 0..64 {
            metadata.try_grow(8).unwrap();
        }
        assert_eq!(
            channel
                .physical
                .fixed_metadata_holders
                .load(Ordering::Acquire),
            1
        );
        let covered = channel
            .physical
            .fixed_metadata_bytes
            .load(Ordering::Acquire);
        assert_eq!(covered, baseline + bytes + 512);
        assert!(matches!(
            metadata.try_grow(1024 * 1024),
            Err(RootChannelError::Capacity(_))
        ));
        assert_eq!(
            channel
                .physical
                .fixed_metadata_bytes
                .load(Ordering::Acquire),
            covered
        );
        channel.close(RootRetentionClose::ParticipationAborted);
        assert!(matches!(
            metadata.try_grow(1),
            Err(RootChannelError::Closed)
        ));
        drop(metadata);
        assert_eq!(
            channel
                .physical
                .fixed_metadata_bytes
                .load(Ordering::Acquire),
            baseline
        );
    }

    #[test]
    fn notification_exit_wakes_after_an_early_physical_idle_check() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        let notice = channel.notification_exit_notice();
        let (entered, callback_entered) = std::sync::mpsc::sync_channel(0);
        let (release, callback_release) = std::sync::mpsc::sync_channel(0);
        let callback_release = Mutex::new(callback_release);
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        let checked = Arc::downgrade(&channel);
        let subscription = channel.writable_observable().subscribe(Arc::new(move || {
            let root = checked.upgrade().unwrap();
            assert!(root.state.try_lock().is_ok());
            assert!(root.physical.notification.try_lock().is_ok());
            seen.fetch_add(1, Ordering::SeqCst);
            entered.send(()).unwrap();
            callback_release.lock().unwrap().recv().unwrap();
        }));
        std::thread::scope(|scope| {
            let notification = scope.spawn(|| channel.physical.wake());
            callback_entered.recv().unwrap();
            // The real custodian ran while the callback still held its batch.
            // Its check cannot claim idle, and no unrelated owner will wake it.
            let observed = notice.version();
            assert!(!channel.physical_idle());
            release.send(()).unwrap();
            notice
                .ready
                .wait_after_timeout(observed, Duration::from_secs(2));
            let notified = notice.version() > observed;
            let idle_before_join = channel.physical_idle();
            notification.join().unwrap();
            assert!(
                notified,
                "the last notification holder must signal readiness"
            );
            assert!(
                idle_before_join,
                "recheck must precede joining the notifier"
            );
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1, "no new callback batch");
        drop(subscription);
    }

    #[test]
    fn notification_exit_before_wait_retains_its_readiness() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        let notice = channel.notification_exit_notice();
        let observed = notice.version();
        let (entered, callback_entered) = std::sync::mpsc::sync_channel(0);
        let (release, callback_release) = std::sync::mpsc::sync_channel(0);
        let callback_release = Mutex::new(callback_release);
        let subscription = channel.writable_observable().subscribe(Arc::new(move || {
            entered.send(()).unwrap();
            callback_release.lock().unwrap().recv().unwrap();
        }));
        let (finished, batch_finished) = std::sync::mpsc::sync_channel(0);
        std::thread::scope(|scope| {
            let notification = scope.spawn(|| {
                channel.physical.wake();
                finished.send(()).unwrap();
            });
            callback_entered.recv().unwrap();
            assert!(!channel.physical_idle());
            release.send(()).unwrap();
            batch_finished.recv().unwrap();
            // Exit precedes wait enrollment. The shared version order preserves
            // the wake; the complete predicate already permits retirement.
            let advanced_before_wait = notice.version() > observed;
            let idle_before_join = channel.physical_idle();
            notice
                .ready
                .wait_after_timeout(observed, Duration::from_millis(20));
            notification.join().unwrap();
            assert!(advanced_before_wait, "an exit cannot be an ephemeral wake");
            assert!(idle_before_join);
        });
        drop(subscription);
    }

    #[test]
    fn unresolved_notification_does_not_publish_positive_exit_readiness() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        let notice = channel.notification_exit_notice();
        let observed = notice.version();
        let subscription = channel.writable_observable().subscribe(Arc::new(|| {
            panic!("original notification callback has unknown exit");
        }));
        channel.physical.wake();
        assert_eq!(notice.version(), observed);
        assert!(!channel.physical_idle());
        assert!(!channel.physical.health.is_healthy());
        drop(subscription);
    }

    #[test]
    fn notification_exit_notice_borrows_original_root_metadata() {
        let (channel, budget) = channel(FrozenRootOutput::CountOnly);
        let charged = budget.retained_bytes_for_test();
        assert!(charged > 0);
        {
            let notice = channel.notification_exit_notice();
            let observed = notice.version();
            channel.physical.wake();
            assert!(notice.version() > observed);
            assert_eq!(budget.retained_bytes_for_test(), charged);
        }
        drop(channel);
        assert_eq!(budget.retained_bytes_for_test(), 0);
    }

    #[cfg(target_vendor = "apple")]
    #[test]
    fn darwin_credit_controls_cover_the_notification_exit_version_mutex() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        // Exercise all four root-owned mutexes and the common Notify
        // condvar. Their Darwin pal backing is boxed outside the inline owner
        // layouts. Private reservation locks have their own finite positions.
        let notice = channel.notification_exit_notice();
        let _ = notice.version();
        assert!(channel.state.try_lock().is_ok());
        assert!(channel.pool_wait.try_lock().is_ok());
        assert!(channel.physical.notification.try_lock().is_ok());
        let geometry = ResultSupportGeometry::V1;
        let reservations = RootResultChannel::retained_reservation_positions();
        let segments = (geometry.root_active_segment_positions
            + geometry.root_queued_segment_positions
            + geometry.root_retired_segment_tail_positions) as usize;
        let funded_controls = (1 + segments + reservations)
            * ResultRetainedBudget::stream_credit_control_backing_bytes(ResultBufferKey::Task(
                channel.spec.task,
            ));
        let reservation_owners = reservations * std::mem::size_of::<RetainedReservationOwner>();
        let private_mutexes = std::alloc::Layout::array::<(isize, [u8; 56])>(reservations)
            .unwrap()
            .size();
        let root_mutexes = [
            "channel state",
            "pool registration",
            "notification batch",
            "exit version",
        ];
        let root_mutex_backing =
            root_mutexes.len() * std::alloc::Layout::new::<(isize, [u8; 56])>().size();
        let root_condvar_backing = std::alloc::Layout::new::<(isize, [u8; 40])>().size();
        assert_eq!(
            RootResultChannel::credit_control_backing_bytes(channel.spec.task),
            funded_controls
                + reservation_owners
                + private_mutexes
                + root_mutex_backing
                + root_condvar_backing
        );
    }

    #[test]
    fn healthy_writable_epochs_reuse_original_slots_without_retaining_metadata() {
        let (channel, budget) = channel(FrozenRootOutput::CountOnly);
        let layout = RootResultChannel::core_metadata_layout(channel.spec.task).unwrap();
        let initial = channel
            .try_ownership_snapshot()
            .unwrap()
            .unwrap()
            .metadata_bytes;
        assert_eq!(initial, layout.bytes);
        let actual_notification_owner =
            std::alloc::Layout::new::<RootArcAllocation<PhysicalOwners>>().size();
        let actual_channel_owner =
            std::alloc::Layout::new::<RootArcAllocation<RootResultChannel>>().size();
        let actual_queues = {
            let state = channel.state.lock().unwrap();
            state.stream.metadata_backing_bytes()
                + state.payloads.capacity() * std::mem::size_of::<RootResultData>()
        };
        assert!(initial >= actual_channel_owner + actual_notification_owner + actual_queues);
        assert!(
            initial
                <= ResultSupportGeometry::V1.root_fixed_schema_cursor_driver_capacity_bytes
                    as usize
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        channel
            .writable_observable()
            .try_add_observer(Arc::new(move || {
                counted.fetch_add(1, Ordering::SeqCst);
            }))
            .unwrap();
        let identity = Arc::as_ptr(&channel.physical.writable);
        let generation = channel.physical.writable.generation();
        let charged = budget.retained_bytes_for_test();
        for epoch in 1..=2 {
            channel.physical.wake();
            assert_eq!(calls.load(Ordering::SeqCst), epoch);
            assert_eq!(
                channel
                    .physical
                    .fixed_metadata_holders
                    .load(Ordering::Acquire),
                0
            );
            assert!(
                !channel
                    .physical
                    .metadata_notification_held
                    .load(Ordering::Acquire)
            );
            assert_eq!(Arc::as_ptr(&channel.physical.writable), identity);
            assert_eq!(
                channel.physical.writable.generation(),
                generation + epoch as u64
            );
            let slot = channel.physical.notification.lock().unwrap();
            assert!(slot.self_pin.is_none() && !slot.failed);
            let work = slot.work.as_ref().unwrap();
            assert!(work.batch.is_empty());
            assert!(
                work.phases
                    .iter()
                    .all(|p| *p == RootMetadataPhase::NotStarted)
            );
            assert!(
                work.faults
                    .iter()
                    .all(|p| p.primary.is_none() && p.secondary.is_none())
            );
        }
        assert_eq!(budget.retained_bytes_for_test(), charged);
        assert_eq!(
            channel
                .try_ownership_snapshot()
                .unwrap()
                .unwrap()
                .metadata_bytes,
            initial
        );
        assert!(channel.physical.health.is_healthy());
        drop(channel);
        assert_eq!(budget.retained_bytes_for_test(), 0);
    }

    #[test]
    fn encoder_metadata_unwind_keeps_original_health_credit_and_safe_sibling_progress() {
        struct Gate {
            open: Mutex<bool>,
            changed: std::sync::Condvar,
        }
        impl Gate {
            fn release(&self) {
                *self.open.lock().unwrap() = true;
                self.changed.notify_all();
            }
        }
        struct Release(Arc<Gate>);
        impl Drop for Release {
            fn drop(&mut self) {
                self.0.release();
            }
        }
        struct Secondary {
            _bytes: Vec<u8>,
            drops: Arc<AtomicUsize>,
        }
        impl Drop for Secondary {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }
        struct Payload {
            gate: Arc<Gate>,
            entered: std::sync::mpsc::SyncSender<()>,
            drops: Arc<AtomicUsize>,
            secondary_drops: Arc<AtomicUsize>,
            secondary: bool,
        }
        impl Drop for Payload {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
                self.entered.send(()).unwrap();
                let mut open = self.gate.open.lock().unwrap();
                while !*open {
                    open = self.gate.changed.wait(open).unwrap();
                }
                drop(open); // the intentional payload panic must not poison the test gate
                if self.secondary {
                    std::panic::panic_any(Secondary {
                        _bytes: vec![0x5a; 32],
                        drops: self.secondary_drops.clone(),
                    });
                }
            }
        }
        for secondary in [false, true] {
            let (channel, budget) = channel(FrozenRootOutput::CountOnly);
            let health = channel.physical.health.clone();
            channel.mark_participation_owned().unwrap();
            let producer = channel.start_producer().unwrap();
            channel.request_finish().unwrap();
            channel.publish_end().unwrap();
            // Admit both encoder owners before the health fault. This actual
            // sibling shares the same runtime and exact backend identity.
            let parent = channel.spec.task;
            let sibling = RootResultChannel::try_open(
                RootResultWriteSpec {
                    task: TaskIdentity::new(
                        parent.query_execution_id(),
                        parent.stage_id(),
                        TaskId::new(2).unwrap(),
                        parent.worker_process_id(),
                    ),
                    contract: Arc::new(RootOutputContract::new(
                        RootProfileId::V1,
                        FrozenRootOutput::CountOnly,
                    )),
                },
                budget.clone(),
                channel.limits,
                health.clone(),
            )
            .unwrap();
            sibling.mark_participation_owned().unwrap();
            let sibling_producer = sibling.start_producer().unwrap();
            let gate = Arc::new(Gate {
                open: Mutex::new(false),
                changed: std::sync::Condvar::new(),
            });
            let _release = Release(gate.clone());
            let drops = Arc::new(AtomicUsize::new(0));
            let secondary_drops = Arc::new(AtomicUsize::new(0));
            let (entered, receiver) = std::sync::mpsc::sync_channel(1);
            let once = AtomicBool::new(true);
            let callback_gate = gate.clone();
            let callback_drops = drops.clone();
            let callback_secondary_drops = secondary_drops.clone();
            channel
                .writable_observable()
                .try_add_observer(Arc::new(move || {
                    if once.swap(false, Ordering::AcqRel) {
                        std::panic::panic_any(Payload {
                            gate: callback_gate.clone(),
                            entered: entered.clone(),
                            drops: callback_drops.clone(),
                            secondary_drops: callback_secondary_drops.clone(),
                            secondary,
                        });
                    }
                }))
                .unwrap();
            let second_calls = Arc::new(AtomicUsize::new(0));
            let counted = second_calls.clone();
            let subscription = channel
                .writable_observable()
                .try_subscribe(Arc::new(move || {
                    counted.fetch_add(1, Ordering::SeqCst);
                }))
                .unwrap();
            let callback_thread = std::thread::spawn(move || producer.finish_encoder());
            if let Err(error) = receiver.recv_timeout(Duration::from_secs(5)) {
                gate.release();
                assert!(callback_thread.join().unwrap().is_none());
                panic!("the actual payload Drop did not enter: {error}");
            }
            // Collect while the real destructor is blocked. Assert only after
            // releasing and joining it so a failed oracle strands no thread.
            let fault = health.failure();
            let encoder_state = channel.producer_state();
            let original_idle = channel.physical_idle();
            let charged = budget.retained_bytes_for_test();
            // The independent already accepted encoder remains safe while
            // the first owner's actual opaque destructor is blocked.
            sibling.request_finish().unwrap();
            sibling.publish_end().unwrap();
            assert!(sibling_producer.finish_encoder().is_none());
            let sibling_exited = sibling.physical_idle();
            let sibling_state = sibling.producer_state();
            gate.release();
            assert!(callback_thread.join().unwrap().is_none());
            let fault = fault.expect("health was published before foreign payload Drop");
            assert_eq!(
                fault.origin(),
                ExecutionExitOrigin::Task {
                    identity: channel.spec.task,
                    phase: novarocks_execution_contract::TaskFailurePhase::Execution,
                }
            );
            assert_eq!(fault.fact().reason().code(), 163);
            assert_eq!(encoder_state, RootProducerState::ParticipationHeld);
            assert!(!original_idle);
            assert!(charged > 0);
            assert!(sibling_exited);
            assert_eq!(sibling_state, RootProducerState::ParticipationHeld);
            assert_eq!(health.failure(), Some(fault));
            assert_eq!(drops.load(Ordering::SeqCst), 1);
            assert_eq!(secondary_drops.load(Ordering::SeqCst), 0);
            assert_eq!(second_calls.load(Ordering::SeqCst), 1);
            let held = channel.physical.notification.lock().unwrap();
            assert!(held.failed && held.self_pin.is_some());
            // The opaque invocation payload owns its own destructor failure;
            // its custody is independent of callback/registration layout.
            let retained_secondary = held
                .work
                .as_ref()
                .unwrap()
                .faults
                .iter()
                .filter(|fault| fault.secondary.is_some())
                .count();
            assert_eq!(retained_secondary, usize::from(secondary));
            drop(held);
            drop(subscription);
            assert!(!channel.physical_idle());
        }
    }

    #[test]
    fn readiness_fault_does_not_replace_the_exact_originating_channel_failure() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        let producer = channel.start_producer().unwrap();
        channel.note_rows(u64::MAX).unwrap();
        let RootChannelError::Execution(original) = channel.note_rows(1).unwrap_err() else {
            panic!("real row-count author retains its original failure");
        };
        channel
            .writable_observable()
            .try_add_observer(Arc::new(|| {
                panic!("metadata fault after the original row-count failure");
            }))
            .unwrap();
        assert!(producer.finish_encoder().is_none());
        let RootProducerState::Failed(observed) = channel.producer_state() else {
            panic!("metadata cannot replace the domain failure");
        };
        use novarocks_execution_contract::failure::FailureProjection;
        assert_eq!(original.failure_fact(), observed.fact());
        assert_eq!(
            channel
                .physical
                .health
                .failure()
                .unwrap()
                .fact()
                .reason()
                .code(),
            163
        );
        assert!(channel.physical.producer_exited.load(Ordering::Acquire));
        assert!(!channel.physical_idle());
    }

    fn facts() -> FrozenRootOutput {
        FrozenRootOutput::InternalFacts(InternalResultDomain::StatisticsArtifactV1)
    }
    fn read(channel: &RootResultChannel, wanted: Option<u64>, consumed: u64) -> RootResultRead {
        RootResultRead::try_new(
            channel.spec.task,
            channel.spec.contract.profile(),
            channel.spec.contract.kind(),
            wanted.map(|n| NonZeroU64::new(n).unwrap()),
            consumed,
            Duration::from_millis(1),
        )
        .unwrap()
    }
    fn publish(channel: &Arc<RootResultChannel>, body: &[u8], end: bool) {
        let mut builder = channel.try_segment().unwrap().unwrap();
        builder.output()[..body.len()].copy_from_slice(body);
        channel.publish_segment(builder, body.len(), end).unwrap();
    }
    fn data(delivery: &RootResultDelivery) -> &RootResultData {
        let RootReadOutcome::Data(data) = &delivery.reply().outcome else {
            panic!("expected Data");
        };
        data
    }
    #[test]
    fn allocation_failure_releases_owners_without_a_callback_under_channel_lock() {
        let (channel, budget) = channel(facts());
        let before = budget.retained_bytes_for_test();
        let observed = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&observed);
        let weak = Arc::downgrade(&channel);
        let _registration = channel.writable_observable().subscribe(Arc::new(move || {
            let channel = weak.upgrade().unwrap();
            let _ = channel.snapshot();
            let _ = channel.producer_state();
            counted.fetch_add(1, Ordering::SeqCst);
        }));
        let cause = channel
            .try_segment_allocating(|backing, _| {
                backing.try_reserve_exact(usize::MAX).map_err(|source| {
                    RootChannelError::reserve_backing(
                        "allocation failure fixture",
                        novarocks_execution_contract::failure::ResourceDimension::Bytes,
                        usize::MAX,
                        source,
                    )
                })
            })
            .err()
            .expect("real SDK backing request must refuse");
        use novarocks_execution_contract::failure::{FailureClass, FailureProjection};
        let fact = cause.failure_fact();
        assert_eq!(fact.class(), FailureClass::Resource);
        assert_eq!(fact.reason().code(), 38);
        assert_eq!(
            fact.resource().unwrap().requested,
            u64::try_from(usize::MAX).ok()
        );
        assert_eq!(fact.representation(), None);
        let mut source = std::error::Error::source(&cause);
        let mut saw_sdk = false;
        while let Some(error) = source {
            saw_sdk |= error
                .downcast_ref::<std::collections::TryReserveError>()
                .is_some();
            source = error.source();
        }
        assert!(saw_sdk, "actual reserve refusal remains the local source");
        assert!(observed.load(Ordering::SeqCst) > 0);
        assert_eq!(budget.retained_bytes_for_test(), before);
        assert!(channel.physical_idle());
        let builder = channel
            .try_segment()
            .unwrap()
            .expect("failed allocation returned its position");
        drop(builder);
        assert!(channel.physical_idle());
    }
    #[test]
    fn schema_spare_and_core_metadata_share_the_same_fixed_grant() {
        use novarocks_result_types::{
            ClientRenderSchema, RenderColumn, RenderField, RenderPresentation, RenderType,
        };
        let root = task();
        let core = RootResultChannel::core_metadata_layout(root).unwrap().bytes;
        let fixed =
            ResultSupportGeometry::V1.root_fixed_schema_cursor_driver_capacity_bytes as usize;
        let name_capacity = fixed.checked_sub(core).unwrap().checked_add(1).unwrap();
        let mut name = String::with_capacity(name_capacity);
        name.push('x');
        let schema = ClientRenderSchema::try_new(
            novarocks_result_types::ClientPresentationFamily::TrinoJson(
                novarocks_result_types::TrinoJsonFacts {
                    parametric_datetime: true,
                    parametric_interval: false,
                    variant: true,
                    variant_binary: true,
                    number: false,
                },
            ),
            vec![RenderColumn {
                source_ordinal: 0,
                source_slot: None,
                name,
                field: RenderField {
                    render_type: RenderType::String,
                    presentation: RenderPresentation::TrinoValue,
                    nullable: true,
                },
            }],
            1,
        )
        .expect("wire is tiny and schema's separate limit is valid");
        assert!(schema.backing_bytes() >= name_capacity);
        let required = schema.backing_bytes().checked_add(core).unwrap();
        assert!(required > fixed);
        let limits =
            WorkerResultRetainedLimits::try_new(256 * 1024 * 1024, 4 * 1024 * 1024 * 1024).unwrap();
        let budget = ResultRetainedBudget::new(limits.per_process());
        let failure = RootResultChannel::try_open(
            RootResultWriteSpec {
                task: root,
                contract: Arc::new(RootOutputContract::new(
                    RootProfileId::V1,
                    FrozenRootOutput::ClientRows(schema),
                )),
            },
            Arc::clone(&budget),
            limits,
            Arc::new(ExecutionHealth::default()),
        )
        .err()
        .expect("schema and real core backing exceed their shared grant");
        let expected = RootCapacityRefusal::bytes(Some(required), Some(fixed), None);
        assert_eq!(failure, RootChannelError::Capacity(expected));
        assert_eq!(
            budget.retained_bytes_for_test(),
            0,
            "combined bound is checked before allocating the channel"
        );
    }
    #[test]
    fn host_metadata_suballocations_are_bounded_and_hold_until_actual_drop() {
        let (channel, budget) = channel(facts());
        let minimum = std::mem::size_of::<RootMetadataReservation>();
        let fixed =
            ResultSupportGeometry::V1.root_fixed_schema_cursor_driver_capacity_bytes as usize;
        let initial = channel
            .try_ownership_snapshot()
            .unwrap()
            .unwrap()
            .metadata_bytes;
        let available = fixed
            .checked_sub(initial)
            .expect("admitted core fits its fixed root grant");
        let first_bytes = available / 2;
        let first = channel.try_reserve_metadata(first_bytes).unwrap();
        let second = channel
            .try_reserve_metadata(available - first_bytes)
            .unwrap();
        assert_eq!(
            channel
                .try_ownership_snapshot()
                .unwrap()
                .unwrap()
                .metadata_bytes,
            fixed
        );
        assert!(matches!(
            channel.try_reserve_metadata(minimum),
            Err(RootChannelError::Capacity(_))
        ));
        assert_eq!(
            budget.retained_bytes_for_test(),
            1024 * 1024,
            "suballocation does not create another wallet or charge"
        );
        channel.close(RootRetentionClose::ParticipationReleased);
        assert!(!channel.physical_idle());
        drop(first);
        assert!(!channel.physical_idle());
        drop(second);
        assert!(channel.physical_idle());
        assert!(matches!(
            channel.try_reserve_metadata(minimum),
            Err(RootChannelError::Closed)
        ));
    }
    #[test]
    fn tiny_metadata_claims_cannot_create_unbounded_control_owners() {
        let (channel, _) = channel(facts());
        let minimum = std::mem::size_of::<RootMetadataReservation>();
        let geometry = ResultSupportGeometry::V1;
        let positions =
            (geometry.root_maximum_root_drivers + geometry.root_live_send_holders + 1) as usize;
        let mut claims = Vec::with_capacity(positions);
        for _ in 0..positions {
            claims.push(channel.try_reserve_metadata(minimum).unwrap());
        }
        let cause = channel
            .try_reserve_metadata(minimum)
            .err()
            .expect("all fixed metadata positions are held");
        use novarocks_execution_contract::failure::{
            FailureClass, FailureProjection, ResourceDimension,
        };
        let fact = cause.failure_fact();
        assert_eq!(fact.class(), FailureClass::Resource);
        let resource = fact.resource().unwrap();
        assert_eq!(resource.dimension, ResourceDimension::Positions);
        assert_eq!(resource.requested, Some(1));
        assert_eq!(resource.limit, Some(positions as u64));
        assert_eq!(resource.committed, Some(positions as u64));
        assert_eq!(resource.live, None);
        let malformed = channel
            .try_reserve_metadata(1)
            .err()
            .expect("the claim cannot hold its metadata owner");
        assert!(matches!(
            malformed,
            RootChannelError::MetadataTooSmall { requested: 1, .. }
        ));
        assert_eq!(malformed.failure_fact().class(), FailureClass::Invariant);
        assert_eq!(malformed.failure_fact().reason().code(), 39);
        drop(claims);
        assert!(channel.physical_idle());
        drop(
            channel
                .try_reserve_metadata(minimum)
                .expect("physical exit returns metadata position"),
        );
    }
    #[test]
    fn blocked_raw_admission_does_not_emit_a_false_capacity_transition() {
        let (channel, _) = channel(facts());
        let ResultWriteAdmission::Granted(credit) = channel
            .try_reserve(256 * 1024 * 1024 - 1024 * 1024)
            .unwrap()
        else {
            panic!("complete remaining retained capacity");
        };
        let observable = channel.writable_observable();
        let generation = observable.generation();
        for _ in 0..128 {
            assert!(matches!(
                channel.try_reserve(1).unwrap(),
                ResultWriteAdmission::Blocked
            ));
        }
        assert_eq!(
            observable.generation(),
            generation,
            "failed tentative positions cannot cause a retry spin"
        );
        assert_eq!(channel.physical.retained_reservations.count(), 1);
        drop(credit);
        assert_ne!(
            observable.generation(),
            generation,
            "actual capacity return still wakes waiters"
        );
    }
    #[tokio::test]
    async fn immutable_replay_atomic_end_and_finish_ignore_consumer_ack() {
        let (channel, budget) = channel(facts());
        channel.mark_participation_owned().unwrap();
        let producer = channel.start_producer().unwrap();
        channel.note_rows(7).unwrap();
        channel.request_finish().unwrap();
        publish(&channel, b"abc", true);
        assert_eq!(channel.producer_state(), RootProducerState::Finishing);
        assert!(producer.finish_encoder().is_none());
        assert_eq!(
            channel.producer_state(),
            RootProducerState::ParticipationHeld
        );
        let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let replay = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert_eq!(first.reply(), replay.reply());
        assert_eq!(data(&first).sequence().get(), 1);
        assert_eq!(data(&first).end_after_data().unwrap().sequence.get(), 2);
        assert_eq!(data(&first).end_after_data().unwrap().output_rows, 7);
        // Closing is legal without any final ACK and cannot erase RootFinished.
        channel.close(RootRetentionClose::ParticipationReleased);
        assert_eq!(channel.snapshot().consumed_through, 0);
        assert!(!channel.physical_idle());
        drop(first);
        drop(replay);
        assert!(channel.physical_idle());
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
        drop(channel);
        assert_eq!(budget.retained_bytes_for_test(), 0);
    }
    #[tokio::test]
    async fn applied_ack_survives_not_ready_and_lost_reply_with_backing_held() {
        let (channel, budget) = channel(facts());
        channel.mark_participation_owned().unwrap();
        publish(&channel, b"a", false);
        let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let alias = data(&first).body().clone();
        drop(first);
        let held = budget.retained_bytes_for_test();
        let lost = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
        assert_eq!(lost.reply().accepted_consumed, 1);
        assert_eq!(lost.reply().outcome, RootReadOutcome::NotReady);
        assert_eq!(channel.snapshot().data_positions, 0);
        assert_eq!(
            budget.retained_bytes_for_test(),
            held,
            "ACK is not physical release"
        );
        drop(lost);
        let retry = channel.read(&read(&channel, Some(1), 1)).await.unwrap();
        assert_eq!(retry.reply().outcome, RootReadOutcome::Retired);
        assert_eq!(retry.reply().accepted_consumed, 1);
        drop(retry);
        drop(alias);
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
    }

    fn channel_with_one_segment_budget() -> (Arc<RootResultChannel>, Arc<ResultRetainedBudget>) {
        let geometry = ResultSupportGeometry::V1;
        let bytes = (geometry.root_fixed_schema_cursor_driver_capacity_bytes
            + geometry.root_segment_backing_capacity_bytes) as usize;
        let limits = WorkerResultRetainedLimits::try_new(bytes, bytes).unwrap();
        let budget = ResultRetainedBudget::new(limits.per_process());
        let channel = RootResultChannel::try_open(
            RootResultWriteSpec {
                task: task(),
                contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
            },
            Arc::clone(&budget),
            limits,
            Arc::new(ExecutionHealth::default()),
        )
        .unwrap();
        channel.mark_participation_owned().unwrap();
        (channel, budget)
    }

    fn governed_channel(
        retained: u64,
        cap: u64,
    ) -> (
        Arc<RootResultChannel>,
        Arc<ResultRetainedBudget>,
        QueryMemoryBinding,
    ) {
        governed_channel_with_send(retained, cap, 0)
    }

    fn governed_channel_with_send(
        retained: u64,
        cap: u64,
        send_bytes: usize,
    ) -> (
        Arc<RootResultChannel>,
        Arc<ResultRetainedBudget>,
        QueryMemoryBinding,
    ) {
        let mut config = novarocks_memory::AuthorityConfig::new(32 << 20, 32 << 20, 0);
        config.max_accounts = 16;
        config.max_active_owners = 16;
        config.event_capacity = 32;
        config.metadata_budget_bytes = 64 << 10;
        let authority = Arc::new(novarocks_memory::MemoryAuthority::new(config).unwrap());
        let account = authority
            .create_governed_work(
                novarocks_memory::ExternalRef::NONE,
                NonZeroU64::new(cap).unwrap(),
            )
            .unwrap();
        let task = task();
        let binding =
            QueryMemoryBinding::try_new(task.query_execution_id(), authority, account.clone())
                .unwrap();
        let limits =
            WorkerResultRetainedLimits::try_new(retained as usize, retained as usize).unwrap();
        let budget = ResultRetainedBudget::new(limits.per_process());
        let channel = RootResultChannel::try_open_with_work(
            RootResultWriteSpec {
                task,
                contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
            },
            Arc::clone(&budget),
            limits,
            Arc::new(ExecutionHealth::default()),
            0,
            send_bytes,
            Some(&binding),
        )
        .unwrap();
        channel.mark_participation_owned().unwrap();
        (channel, budget, binding)
    }

    fn governed_core_bytes() -> u64 {
        RootResultChannel::core_metadata_layout(task())
            .unwrap()
            .owned_bytes as u64
    }

    #[tokio::test]
    async fn governed_root_ack_uses_prepaid_send_metadata_after_work_stops() {
        use std::alloc::{GlobalAlloc, Layout, System};

        let geometry = ResultSupportGeometry::V1;
        let send_bytes = 512;
        let segment = geometry.root_segment_backing_capacity_bytes;
        let core = governed_core_bytes() + geometry.root_live_send_holders * send_bytes as u64;
        let (channel, _, binding) = governed_channel_with_send(4 << 20, core + segment, send_bytes);
        let work = binding.account();
        publish(&channel, b"a", false);
        let fetch = channel.begin_read(&read(&channel, Some(1), 0)).unwrap();
        // Offer sequence 1 without keeping a response alias.
        let delivery = fetch.read().await.unwrap();
        drop(delivery);
        let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
        let layout = Layout::from_size_align(512, 8).unwrap();
        let backing = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!backing.is_null());
        let refusal = channel.accept_delivery();
        // SAFETY: the exact raw block was created by this allocator above.
        unsafe { allocator.dealloc(backing, layout) };
        assert!(matches!(
            refusal,
            Err(RootChannelError::WorkPublication(
                WorkPublicationError::Capacity(CapacityError::QueryLimit(_))
            ))
        ));
        assert!(work.work_terminal_failure().is_some());
        let admitted = channel.begin_read(&read(&channel, None, 1)).unwrap();
        let mut metadata = admitted.try_reserve_send_metadata(send_bytes).unwrap();
        assert_eq!(metadata.try_grow(1), Err(RootChannelError::SendGeometry));
        assert_eq!(work.work_committed_bytes(), Some(core + segment));
        assert_eq!(admitted.apply_consumed().unwrap(), 1);
        assert_eq!(work.work_committed_bytes(), Some(core));
        drop(metadata);
        assert_eq!(work.work_committed_bytes(), Some(core));
    }

    #[tokio::test]
    async fn governed_root_blocked_and_late_ack_keep_the_same_segment_charge() {
        let geometry = ResultSupportGeometry::V1;
        let fixed = geometry.root_fixed_schema_cursor_driver_capacity_bytes;
        let segment = geometry.root_segment_backing_capacity_bytes;
        let envelope = fixed + segment;
        let core = governed_core_bytes();
        let committed = core + segment;
        let (channel, budget, binding) = governed_channel(envelope, committed);
        let work = binding.account();
        assert_eq!(work.work_committed_bytes(), Some(core));
        publish(&channel, b"a", false);
        assert_eq!(work.work_committed_bytes(), Some(committed));
        assert_eq!(budget.retained_bytes_for_test(), envelope as usize);
        let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let send_alias = data(&offered).body().clone();
        drop(offered);
        let admitted = channel.begin_read(&read(&channel, Some(2), 1)).unwrap();
        assert_eq!(admitted.apply_consumed().unwrap(), 1);
        assert!(channel.try_segment().unwrap().is_none());
        assert_eq!(work.work_committed_bytes(), Some(committed));
        assert_eq!(work.work_terminal_failure(), None);

        channel.close(RootRetentionClose::ParticipationReleased);
        let late = admitted.read().await.unwrap();
        assert_eq!(late.reply().accepted_consumed, 1);
        drop(late);
        assert_eq!(budget.retained_bytes_for_test(), envelope as usize);
        assert_eq!(work.work_committed_bytes(), Some(committed));
        drop(send_alias);
        assert_eq!(budget.retained_bytes_for_test(), fixed as usize);
        assert_eq!(work.work_committed_bytes(), Some(core));
        drop(channel);
        assert_eq!(budget.retained_bytes_for_test(), 0);
        assert_eq!(work.work_committed_bytes(), Some(0));
    }

    #[tokio::test]
    async fn pooled_root_ack_and_precredited_send_preserve_the_task_peak() {
        let task = task();
        let query_id = task.query_execution_id().query_id();
        let manager =
            novarocks_memory::LocalMemoryManager::for_worker(32 << 20, 0, 16 << 20).unwrap();
        let query = manager
            .open_query(
                novarocks_memory::ExternalRef::new(query_id.high() as u64, query_id.low() as u64),
                None,
            )
            .unwrap();
        let scope = query
            .open_memory_scope(
                &Arc::new(novarocks_memory::AttemptMemoryLimit::new()),
                novarocks_memory::MemoryConsumer::Stage(task.stage_id().get()),
            )
            .unwrap();
        let mut config = novarocks_memory::AuthorityConfig::new(32 << 20, 32 << 20, 0);
        config.max_accounts = 16;
        config.max_active_owners = 16;
        config.event_capacity = 32;
        config.metadata_budget_bytes = 64 << 10;
        let authority = Arc::new(novarocks_memory::MemoryAuthority::new(config).unwrap());
        let account = authority
            .create_account(
                novarocks_memory::AccountKind::Service,
                novarocks_memory::ExternalRef::NONE,
            )
            .unwrap();
        let binding = QueryMemoryBinding::try_new(task.query_execution_id(), authority, account)
            .unwrap()
            .with_memory_scope(scope.clone());
        let geometry = ResultSupportGeometry::V1;
        let fixed = geometry.root_fixed_schema_cursor_driver_capacity_bytes;
        let segment = geometry.root_segment_backing_capacity_bytes;
        let send_bytes = 512;
        let core = governed_core_bytes() + geometry.root_live_send_holders * send_bytes as u64;
        let limits = WorkerResultRetainedLimits::try_new(
            (fixed + segment) as usize,
            (fixed + segment) as usize,
        )
        .unwrap();
        let budget = ResultRetainedBudget::new(limits.per_process());
        let channel = RootResultChannel::try_open_with_work(
            RootResultWriteSpec {
                task,
                contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
            },
            budget,
            limits,
            Arc::new(ExecutionHealth::default()),
            0,
            send_bytes,
            Some(&binding),
        )
        .unwrap();
        channel.mark_participation_owned().unwrap();
        let pool = manager.pool().unwrap();
        assert_eq!(pool.accounted_bytes(), core as i64);
        publish(&channel, b"a", false);
        let measured_peak = scope.peak_bytes();
        assert_eq!(measured_peak, core + segment);

        let fetch = channel.begin_read(&read(&channel, Some(1), 0)).unwrap();
        let send_metadata = fetch.try_reserve_send_metadata(send_bytes).unwrap();
        let delivery = fetch.read().await.unwrap();
        let alias = data(&delivery).body().clone();
        drop(delivery);
        drop(send_metadata);
        let ack = channel.begin_read(&read(&channel, None, 1)).unwrap();
        assert_eq!(ack.apply_consumed().unwrap(), 1);
        drop(ack);
        assert_eq!(pool.accounted_bytes(), measured_peak as i64);
        assert_eq!(scope.peak_bytes(), measured_peak);

        channel.close(RootRetentionClose::ParticipationReleased);
        drop(channel);
        assert_eq!(pool.accounted_bytes(), measured_peak as i64);
        drop(alias);
        assert_eq!(pool.accounted_bytes(), 0);
        assert_eq!(pool.residual_bytes(), 0);
        assert_eq!(scope.peak_bytes(), measured_peak);
    }

    #[test]
    fn governed_root_resource_refusal_leaves_the_original_credit_unpublished() {
        use novarocks_execution_contract::failure::{FailureProjection, ResourceScope};

        let geometry = ResultSupportGeometry::V1;
        let fixed = geometry.root_fixed_schema_cursor_driver_capacity_bytes;
        let segment = geometry.root_segment_backing_capacity_bytes;
        let core = governed_core_bytes();
        let (channel, budget, binding) = governed_channel(fixed + segment, core + segment - 1);
        let work = binding.account();
        let error = match channel.try_segment() {
            Err(error @ RootChannelError::WorkBacking(CapacityError::QueryLimit(_))) => error,
            _ => panic!("both constraints must grant the same request"),
        };
        let resources = error.failure_fact().resource().unwrap();
        assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
        assert_eq!(resources.requested, Some(segment));
        assert_eq!(budget.retained_bytes_for_test(), fixed as usize);
        assert_eq!(work.work_committed_bytes(), Some(core));
        assert_eq!(work.work_terminal_failure(), None);
        assert!(!channel.state.lock().unwrap().active_builder);
        assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
    }

    #[test]
    fn governed_root_retained_growth_refuses_finishing_and_end_before_visibility() {
        use novarocks_execution_contract::failure::{FailureProjection, ResourceScope};
        use std::alloc::{GlobalAlloc, Layout, System};

        let fixed = ResultSupportGeometry::V1.root_fixed_schema_cursor_driver_capacity_bytes;
        let core = governed_core_bytes();
        let (channel, budget, binding) = governed_channel(2 << 20, core + 128);
        let work = binding.account();
        let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
        let layout = Layout::from_size_align(512, 8).unwrap();
        let backing = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!backing.is_null());
        let refusal = channel.request_finish();
        // The allocator was invoked with this identical layout and still
        // owns the pointer, whether publication accepted or refused it.
        unsafe { allocator.dealloc(backing, layout) };
        let error = refusal.unwrap_err();
        let resources = error.failure_fact().resource().unwrap();
        assert_eq!(resources.constraint_scope, Some(ResourceScope::Query));
        assert_eq!(resources.requested, None);
        assert_eq!(resources.required_growth, None);
        assert_eq!(resources.live, None);
        assert_eq!(
            resources.committed,
            Some(core + 512 + novarocks_memory::attribution::ATTRIBUTION_TOKEN_BYTES as u64)
        );
        assert!(matches!(
            channel.producer_state(),
            RootProducerState::Accepting
        ));
        assert_eq!(channel.publish_end(), Err(RootChannelError::Producer));
        assert!(channel.snapshot().end_sequence.is_none());
        assert_eq!(budget.retained_bytes_for_test(), fixed as usize);
        assert_eq!(work.work_committed_bytes(), Some(core));
        assert!(work.work_terminal_failure().is_some());
    }

    #[test]
    fn governed_root_metadata_growth_keeps_structural_capacity_and_work_in_sync() {
        let core = governed_core_bytes();
        let holder_bytes = std::mem::size_of::<RootMetadataReservation>();
        let cap = core + (holder_bytes + 8) as u64;
        let (channel, budget, binding) = governed_channel(2 << 20, cap);
        let metadata_bytes = || {
            channel
                .physical
                .fixed_metadata_bytes
                .load(Ordering::Acquire)
        };
        let initial = metadata_bytes();
        let original_budget = budget.retained_bytes_for_test();
        let mut holder = channel.try_reserve_metadata(holder_bytes).unwrap();
        holder.try_grow(8).unwrap();
        assert_eq!(binding.account().work_committed_bytes(), Some(cap));
        assert_eq!(metadata_bytes(), initial + holder_bytes + 8);
        assert!(matches!(
            holder.try_grow(1),
            Err(RootChannelError::WorkBacking(CapacityError::QueryLimit(_)))
        ));
        assert_eq!(binding.account().work_committed_bytes(), Some(cap));
        assert_eq!(metadata_bytes(), initial + holder_bytes + 8);
        assert_eq!(budget.retained_bytes_for_test(), original_budget);
        drop(holder);
        assert_eq!(binding.account().work_committed_bytes(), Some(core));
        assert_eq!(metadata_bytes(), initial);
    }

    #[tokio::test]
    async fn fetch_ack_retires_backing_before_offering_next_payload() {
        let (channel, budget) = channel_with_one_segment_budget();
        publish(&channel, b"a", false);
        drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
        let admitted = channel.begin_read(&read(&channel, Some(2), 1)).unwrap();
        assert!(matches!(
            channel.try_reserve(1).unwrap(),
            ResultWriteAdmission::Blocked
        ));
        assert_eq!(channel.snapshot().consumed_through, 0);
        assert_eq!(admitted.apply_consumed().unwrap(), 1);
        assert_eq!(
            admitted.apply_consumed().unwrap(),
            1,
            "ACK replay is idempotent"
        );
        assert_eq!(channel.snapshot().data_positions, 0);
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
        assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 1);
        let reply = admitted.read().await.unwrap();
        assert_eq!(reply.reply().accepted_consumed, 1);
        assert_eq!(reply.reply().outcome, RootReadOutcome::NotReady);
        drop(reply);
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
        assert!(channel.physical_idle());
    }

    #[tokio::test]
    async fn ack_cannot_return_a_live_segment_alias_budget() {
        let (channel, budget) = channel_with_one_segment_budget();
        publish(&channel, b"a", false);
        let offered = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let alias = data(&offered).body().clone();
        drop(offered);
        let retained = budget.retained_bytes_for_test();
        let admitted = channel.begin_read(&read(&channel, Some(2), 1)).unwrap();
        assert_eq!(admitted.apply_consumed().unwrap(), 1);
        assert_eq!(channel.snapshot().data_positions, 0);
        assert_eq!(budget.retained_bytes_for_test(), retained);
        assert!(matches!(
            channel.try_reserve(1).unwrap(),
            ResultWriteAdmission::Blocked
        ));
        drop(alias);
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
        assert_eq!(admitted.accepted_consumed(), 1);
        drop(admitted);
        assert!(channel.physical_idle());
    }

    #[tokio::test]
    async fn seal_before_ack_preserves_the_applied_frontier() {
        let (channel, _) = channel(facts());
        channel.mark_participation_owned().unwrap();
        publish(&channel, b"a", false);
        drop(channel.read(&read(&channel, Some(1), 0)).await.unwrap());
        let admitted = channel.begin_read(&read(&channel, None, 1)).unwrap();
        channel.close(RootRetentionClose::ParticipationReleased);
        assert_eq!(admitted.apply_consumed(), Err(RootChannelError::Closed));
        assert_eq!(admitted.accepted_consumed(), 0);
        let reply = admitted.read().await.unwrap();
        assert_eq!(reply.reply().accepted_consumed, 0);
        assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
        drop(reply);
        assert!(channel.physical_idle());
    }

    #[test]
    fn ack_pregrant_refuses_unoffered_data_without_retiring_it() {
        let (channel, budget) = channel(facts());
        channel.mark_participation_owned().unwrap();
        publish(&channel, b"a", false);
        let retained = budget.retained_bytes_for_test();
        let admitted = channel.begin_read(&read(&channel, None, 1)).unwrap();
        assert_eq!(
            admitted.apply_consumed(),
            Err(RootChannelError::Stream(
                StreamError::AcknowledgementBeyondOffered
            ))
        );
        assert_eq!(channel.snapshot().consumed_through, 0);
        assert_eq!(channel.snapshot().data_positions, 1);
        assert_eq!(budget.retained_bytes_for_test(), retained);
    }
    #[tokio::test]
    async fn aliases_hold_delivery_positions_after_handler_and_ack() {
        let (channel, _) = channel(facts());
        channel.mark_participation_owned().unwrap();
        publish(&channel, b"a", false);
        let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let alias = data(&first).body().clone();
        drop(first);
        drop(channel.read(&read(&channel, None, 1)).await.unwrap());
        publish(&channel, b"b", false);
        let second = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
        let other_alias = data(&second).body().clone();
        drop(second);
        assert!(matches!(
            channel.read(&read(&channel, None, 2)).await,
            Err(RootChannelError::Capacity(_))
        ));
        assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 2);
        channel.close(RootRetentionClose::ParticipationReleased);
        assert_eq!(channel.physical.segments.load(Ordering::Acquire), 2);
        assert!(!channel.physical_idle());
        drop(alias);
        drop(other_alias);
        assert!(channel.physical_idle());
    }
    #[tokio::test]
    async fn full_window_has_reserved_standalone_end_and_rejects_bad_ack_gap() {
        let (channel, _) = channel(facts());
        channel.mark_participation_owned().unwrap();
        publish(&channel, b"a", false);
        publish(&channel, b"b", false);
        assert!(channel.try_segment().unwrap().is_none());
        channel.request_finish().unwrap();
        channel.publish_end().unwrap();
        assert_eq!(channel.snapshot().end_sequence, Some(3));
        assert!(matches!(
            channel.read(&read(&channel, Some(2), 0)).await,
            Err(RootChannelError::Stream(StreamError::OfferGap))
        ));
        assert!(matches!(
            channel.read(&read(&channel, None, 1)).await,
            Err(RootChannelError::Stream(
                StreamError::AcknowledgementBeyondOffered
            ))
        ));
        let first = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert!(data(&first).end_after_data().is_none());
        drop(first);
        let second = channel.read(&read(&channel, Some(2), 1)).await.unwrap();
        assert!(data(&second).end_after_data().is_none());
        drop(second);
        let end = channel.read(&read(&channel, Some(3), 2)).await.unwrap();
        assert!(matches!(
            end.reply().outcome,
            RootReadOutcome::End(RootResultEnd { output_rows: 0, .. })
        ));
    }
    #[tokio::test]
    async fn participation_seal_wakes_long_poll_and_waits_actual_guard_exit() {
        let (channel, _) = channel(facts());
        channel.mark_participation_owned().unwrap();
        let request = RootResultRead::try_new(
            channel.spec.task,
            channel.spec.contract.profile(),
            channel.spec.contract.kind(),
            NonZeroU64::new(1),
            0,
            Duration::from_millis(1000),
        )
        .unwrap();
        let reader = Arc::clone(&channel);
        let job = tokio::spawn(async move { reader.read(&request).await.unwrap() });
        tokio::task::yield_now().await;
        assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 1);
        channel.close(RootRetentionClose::LeaseExpired);
        let delivery = tokio::time::timeout(Duration::from_millis(100), job)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            delivery.reply().outcome,
            RootReadOutcome::AwaitTerminalControl
        );
        assert!(!channel.physical_idle());
        drop(delivery);
        assert!(channel.physical_idle());
    }
    #[tokio::test]
    async fn provisional_channel_and_mismatched_kind_are_never_routes() {
        let (channel, _) = channel(facts());
        assert!(matches!(
            channel.read(&read(&channel, Some(1), 0)).await,
            Err(RootChannelError::Identity)
        ));
        channel.mark_participation_owned().unwrap();
        let mismatch = RootResultRead::try_new(
            channel.spec.task,
            RootProfileId::V1,
            RootOutputKind::CountOnly,
            NonZeroU64::new(1),
            0,
            Duration::from_millis(1),
        )
        .unwrap();
        assert!(matches!(
            channel.read(&mismatch).await,
            Err(RootChannelError::Identity)
        ));
        assert_eq!(channel.physical.deliveries.load(Ordering::Acquire), 0);
    }
    #[tokio::test]
    async fn count_zero_overflow_and_actual_producer_exit() {
        let (channel, _) = channel(FrozenRootOutput::CountOnly);
        channel.mark_participation_owned().unwrap();
        let producer = channel.start_producer().unwrap();
        assert!(matches!(
            channel.try_segment(),
            Err(RootChannelError::Payload)
        ));
        channel.note_rows(u64::MAX).unwrap();
        channel.request_finish().unwrap();
        channel.publish_end().unwrap();
        assert_eq!(channel.producer_state(), RootProducerState::Finishing);
        assert!(producer.finish_encoder().is_none());
        let end = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert!(matches!(
            end.reply().outcome,
            RootReadOutcome::End(RootResultEnd {
                output_rows: u64::MAX,
                ..
            })
        ));
        drop(end);
        let (empty, _) = super::tests::channel(FrozenRootOutput::CountOnly);
        empty.mark_participation_owned().unwrap();
        let producer = empty.start_producer().unwrap();
        empty.request_finish().unwrap();
        empty.publish_end().unwrap();
        assert!(producer.finish_encoder().is_none());
        assert_eq!(empty.producer_state(), RootProducerState::ParticipationHeld);
        let end = empty.read(&read(&empty, Some(1), 0)).await.unwrap();
        assert!(matches!(
            end.reply().outcome,
            RootReadOutcome::End(RootResultEnd { output_rows: 0, .. })
        ));
        let (overflow, _) = super::tests::channel(FrozenRootOutput::CountOnly);
        overflow.note_rows(u64::MAX).unwrap();
        assert!(
            matches!(overflow.note_rows(1), Err(RootChannelError::Execution(ref cause)) if novarocks_execution_contract::failure::FailureProjection::failure_fact(cause).reason().code() == 10)
        );
        overflow.request_finish().unwrap();
        assert_eq!(overflow.publish_end(), Err(RootChannelError::Producer));
        assert!(matches!(
            overflow.producer_state(),
            RootProducerState::Failed(_)
        ));
    }
    #[test]
    fn unused_builder_returns_capacity_only_after_actual_backing_drop() {
        let (channel, budget) = channel(facts());
        let initial = budget.retained_bytes_for_test();
        let builder = channel.try_segment().unwrap().unwrap();
        assert!(builder.capacity_bytes() >= RootProfileV1::SEGMENT_BYTES);
        assert!(channel.try_segment().unwrap().is_none());
        assert!(budget.retained_bytes_for_test() > initial);
        drop(builder);
        assert_eq!(budget.retained_bytes_for_test(), initial);
        assert_eq!(channel.physical.segments.load(Ordering::Acquire), 0);
        assert!(channel.try_segment().unwrap().is_some());
    }
    #[tokio::test]
    async fn encoder_finish_without_end_records_failure_and_cannot_publish_success() {
        let (channel, _) = channel(facts());
        channel.mark_participation_owned().unwrap();
        let producer = channel.start_producer().unwrap();
        assert!(!channel.physical_idle());
        let original = producer
            .finish_encoder()
            .expect("the actual missing-End source");
        use novarocks_execution_contract::failure::FailureProjection;
        assert_eq!(original.failure_fact().reason().code(), 11);
        assert!(matches!(
            channel.producer_state(),
            RootProducerState::Failed(_)
        ));
        let reply = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
        drop(reply);
        assert!(channel.physical_idle());
    }
    #[test]
    fn all_channel_and_segment_capacity_uses_original_shared_pool() {
        let limits = WorkerResultRetainedLimits::try_new(2 * 1024 * 1024, 2 * 1024 * 1024).unwrap();
        let budget = ResultRetainedBudget::new(NonZeroUsize::new(2 * 1024 * 1024).unwrap());
        let channel = RootResultChannel::try_open(
            RootResultWriteSpec {
                task: task(),
                contract: Arc::new(RootOutputContract::new(RootProfileId::V1, facts())),
            },
            Arc::clone(&budget),
            limits,
            Arc::new(ExecutionHealth::default()),
        )
        .unwrap();
        assert!(
            channel.try_segment().unwrap().is_none(),
            "segment envelope is part of retained capacity"
        );
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
        let ResultWriteAdmission::Granted(credit) = channel.try_reserve(1024 * 1024).unwrap()
        else {
            panic!("remaining shared capacity");
        };
        assert_eq!(budget.retained_bytes_for_test(), 2 * 1024 * 1024);
        assert!(matches!(
            channel.try_reserve(1).unwrap(),
            ResultWriteAdmission::Blocked
        ));
        drop(credit);
        drop(channel);
        assert_eq!(budget.retained_bytes_for_test(), 0);
    }

    #[tokio::test]
    async fn a_builder_admitted_before_failure_cannot_publish_data_or_end() {
        for with_end in [false, true] {
            let (channel, _) = channel(facts());
            channel.mark_participation_owned().unwrap();
            let producer = channel.start_producer().unwrap();
            let mut builder = channel.try_segment().unwrap().unwrap();
            builder.output()[0] = b'x';
            channel.note_rows(u64::MAX).unwrap();
            assert!(
                matches!(channel.note_rows(1), Err(RootChannelError::Execution(ref cause)) if novarocks_execution_contract::failure::FailureProjection::failure_fact(cause).reason().code() == 10)
            );
            channel.request_finish().unwrap();
            assert_eq!(
                channel.publish_segment(builder, 1, with_end),
                Err(RootChannelError::Producer)
            );
            assert!(channel.snapshot().end_sequence.is_none());
            assert!(producer.finish_encoder().is_none());
            assert!(!channel.state.lock().unwrap().lifetime.root_finished());
            let reply = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
            assert_eq!(reply.reply().outcome, RootReadOutcome::AwaitTerminalControl);
        }
    }

    #[test]
    fn raw_retained_credit_and_its_control_position_follow_actual_drop() {
        let (channel, budget) = channel(facts());
        let ResultWriteAdmission::Granted(mut credit) = channel.try_reserve(4096).unwrap() else {
            panic!("admitted credit");
        };
        channel.close(RootRetentionClose::ParticipationReleased);
        assert!(!channel.physical_idle());
        assert_eq!(channel.physical.retained_reservations.count(), 1);
        credit.shrink_to(0).unwrap();
        assert!(
            !channel.physical_idle(),
            "credit control owner is still live even after shrinking its bytes"
        );
        drop(credit);
        assert!(channel.physical_idle());
        assert_eq!(budget.retained_bytes_for_test(), 1024 * 1024);
    }

    #[tokio::test]
    async fn channel_metadata_and_wallet_follow_last_response_body_alias() {
        let (channel, budget) = channel(facts());
        channel.mark_participation_owned().unwrap();
        publish(&channel, b"x", false);
        let delivery = channel.read(&read(&channel, Some(1), 0)).await.unwrap();
        let alias = data(&delivery).body().clone();
        drop(delivery);
        channel.close(RootRetentionClose::ParticipationReleased);
        drop(channel);
        let expected =
            1024 * 1024 + ResultSupportGeometry::V1.root_segment_backing_capacity_bytes as usize;
        assert_eq!(
            budget.retained_bytes_for_test(),
            expected,
            "metadata cannot be returned while response aliases hold it"
        );
        let weak_budget = Arc::downgrade(&budget);
        drop(budget);
        assert!(weak_budget.upgrade().is_some());
        drop(alias);
        assert!(weak_budget.upgrade().is_none());
    }

    #[test]
    fn even_tiny_credits_have_finite_physical_object_positions() {
        let (channel, _) = channel(facts());
        let mut credits = Vec::new();
        for _ in 0..2 {
            let ResultWriteAdmission::Granted(credit) = channel.try_reserve(1).unwrap() else {
                panic!("finite credit position");
            };
            credits.push(credit);
        }
        assert!(matches!(
            channel.try_reserve(1).unwrap(),
            ResultWriteAdmission::Blocked
        ));
        assert!(!channel.physical_idle());
        drop(credits);
        assert!(channel.physical_idle());
    }
    #[test]
    fn producer_failure_retains_exact_count_cause_across_the_actual_exit() {
        use novarocks_execution_contract::failure::{
            FailureClass, FailureProjection, RepresentationBoundary, domain,
        };
        let (root, _) = channel(FrozenRootOutput::CountOnly);
        let producer = root.start_producer().unwrap();
        root.note_rows(u64::MAX).unwrap();
        assert!(
            matches!(root.note_rows(1), Err(RootChannelError::Execution(ref cause)) if novarocks_execution_contract::failure::FailureProjection::failure_fact(cause).reason().code() == 10)
        );
        let RootProducerState::Failed(original) = root.producer_state() else {
            panic!("actual counter refusal is visible before producer exit")
        };
        let fact = original.fact();
        assert_eq!(fact.class(), FailureClass::Representation);
        assert_eq!(fact.reason().domain(), domain::WORKER.get());
        assert_eq!(fact.reason().code(), 10);
        let extent = fact.representation().unwrap();
        assert_eq!(extent.required, None);
        assert_eq!(extent.extent_limit, Some(u64::MAX));
        assert_eq!(extent.boundary, RepresentationBoundary::MinimumUnit);
        assert_eq!(extent.representable_prefix, None);
        assert!(fact.resource().is_none());
        assert!(!root.physical.producer_exited.load(Ordering::Acquire));
        assert!(producer.finish_encoder().is_none());
        assert!(root.physical.producer_exited.load(Ordering::Acquire));
        assert_eq!(root.producer_state(), RootProducerState::Failed(original));
        let (root, _) = channel(FrozenRootOutput::CountOnly);
        let source = root
            .start_producer()
            .unwrap()
            .finish_encoder()
            .expect("the first missing-End cause is returned to its real owner");
        let RootProducerState::Failed(error) = root.producer_state() else {
            panic!("exit alone cannot publish success")
        };
        assert_eq!(error.fact().class(), FailureClass::Invariant);
        assert_eq!(error.fact().reason().code(), 11);
        assert_eq!(source.failure_fact(), error.fact());
    }

    #[test]
    fn retained_root_metadata_does_not_hold_the_originating_failure_occurrence() {
        use novarocks_execution_contract::failure::FailureProjection;
        #[derive(Debug)]
        struct SourceExit(Arc<AtomicUsize>);
        impl novarocks_execution_contract::SourceRetentionCapability for SourceExit {}
        impl Drop for SourceExit {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let (root, _) = channel(FrozenRootOutput::CountOnly);
        let producer = root.start_producer().unwrap();
        root.note_rows(u64::MAX).unwrap();
        let source = root.note_rows(1).unwrap_err().into_execution();
        let exits = Arc::new(AtomicUsize::new(0));
        source.retain_source_lifetime(Box::new(SourceExit(exits.clone())));
        let live_caller = source.clone();
        let first_fact = source.failure_fact();
        assert!(matches!(root.note_rows(1), Err(RootChannelError::Closed)));
        assert!(producer.finish_encoder().is_none());
        assert!(
            matches!(root.producer_state(), RootProducerState::Failed(ref observation) if observation.fact() == first_fact)
        );
        drop(source);
        assert_eq!(exits.load(Ordering::SeqCst), 0);
        drop(live_caller);
        assert_eq!(exits.load(Ordering::SeqCst), 1);
        // A retained route and arbitrarily many neutral observations retain
        // the first fact, without pinning or recreating its original source.
        for _ in 0..3 {
            assert!(
                matches!(root.producer_state(), RootProducerState::Failed(ref observation) if observation.fact() == first_fact)
            );
        }
        root.close(RootRetentionClose::ParticipationAborted);
        assert!(root.physical_idle());
        assert_eq!(exits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn ordinary_producer_token_drop_never_proves_encoder_exit_or_participation_handoff() {
        for with_end in [false, true] {
            let (root, _) = channel(FrozenRootOutput::CountOnly);
            root.mark_participation_owned().unwrap();
            let references = Arc::strong_count(&root);
            let producer = root.start_producer().unwrap();
            assert_eq!(Arc::strong_count(&root), references + 1);
            if with_end {
                root.request_finish().unwrap();
                root.publish_end().unwrap();
            }
            drop(producer);
            // Dropping this token really releases its one Arc. It establishes
            // no encoder-exit fact, even with an already published End.
            assert_eq!(Arc::strong_count(&root), references);
            let state = root.state.lock().unwrap();
            assert!(!root.physical.producer_exited.load(Ordering::Acquire));
            assert!(!state.lifetime.root_finished());
            assert!(state.failed.is_none(), "token loss is not a producer exit");
            assert_eq!(
                state.lifetime.validate_task_retirement(),
                Err(novarocks_execution_contract::root_lifetime::RootLifetimeError::ParticipationNotHolding)
            );
            drop(state);
            let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
            assert_eq!(
                (snapshot.producers_running, snapshot.producers_exited),
                (1, 0)
            );
            assert_ne!(root.producer_state(), RootProducerState::ParticipationHeld);
            assert!(!root.physical_idle());
        }
    }

    #[test]
    fn explicit_encoder_finish_follows_actual_builder_drop_and_allows_exact_participation_handoff()
    {
        for participation_first in [false, true] {
            let (root, budget) = channel(facts());
            if participation_first {
                root.mark_participation_owned().unwrap();
            }
            let producer = root.start_producer().unwrap();
            let builder = root.try_segment().unwrap().unwrap();
            assert_eq!(root.physical.segments.load(Ordering::Acquire), 1);
            let with_builder = budget.retained_bytes_for_test();
            root.request_finish().unwrap();
            assert_eq!(root.producer_state(), RootProducerState::Finishing);
            assert!(!root.physical.producer_exited.load(Ordering::Acquire));
            // This is a real original builder/backing exit, not an intent,
            // status flag, ACK or deadline standing in for destruction.
            drop(builder);
            assert_eq!(root.physical.segments.load(Ordering::Acquire), 0);
            assert!(budget.retained_bytes_for_test() < with_builder);
            // The channel author requires all builders to retire before an
            // empty End; that fact alone still cannot hand off the encoder.
            root.publish_end().unwrap();
            assert!(!root.physical.producer_exited.load(Ordering::Acquire));
            assert!(producer.finish_encoder().is_none());
            assert!(root.physical.producer_exited.load(Ordering::Acquire));
            if !participation_first {
                assert_eq!(root.producer_state(), RootProducerState::Finishing);
                root.mark_participation_owned().unwrap();
            }
            assert_eq!(root.producer_state(), RootProducerState::ParticipationHeld);
            assert!(root.state.lock().unwrap().lifetime.root_finished());
            assert!(
                root.state
                    .lock()
                    .unwrap()
                    .lifetime
                    .validate_task_retirement()
                    .is_ok()
            );
            let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
            assert_eq!(
                (snapshot.producers_running, snapshot.producers_exited),
                (0, 1)
            );
            root.close(RootRetentionClose::ParticipationReleased);
            assert!(root.physical_idle());
            drop(root);
            assert_eq!(budget.retained_bytes_for_test(), 0);
        }
    }

    #[test]
    fn participation_cancellation_does_not_replace_explicit_encoder_exit() {
        let (root, _) = channel(FrozenRootOutput::CountOnly);
        root.mark_participation_owned().unwrap();
        let producer = root.start_producer().unwrap();
        root.request_finish().unwrap();
        root.publish_end().unwrap();
        root.close(RootRetentionClose::ParticipationAborted);
        assert!(root.is_closed());
        assert!(!root.physical.producer_exited.load(Ordering::Acquire));
        assert!(!root.state.lock().unwrap().lifetime.root_finished());
        assert_ne!(root.producer_state(), RootProducerState::ParticipationHeld);
        assert!(!root.physical_idle());
        let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!(
            (snapshot.producers_running, snapshot.producers_exited),
            (1, 0)
        );
        // A cancelled encoder still must actually relinquish its inputs and
        // then explicitly finish. Closed retention never grants ParticipationHeld.
        assert!(producer.finish_encoder().is_none());
        assert!(root.physical.producer_exited.load(Ordering::Acquire));
        assert!(!root.state.lock().unwrap().lifetime.root_finished());
        assert_ne!(root.producer_state(), RootProducerState::ParticipationHeld);
        let snapshot = root.try_ownership_snapshot().unwrap().unwrap();
        assert_eq!(
            (snapshot.producers_running, snapshot.producers_exited),
            (0, 1)
        );
        assert!(root.physical_idle());
    }
}
