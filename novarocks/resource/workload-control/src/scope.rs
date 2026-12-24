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

mod cancellation_delivery;
mod retirement;
pub use retirement::WorkRetirementObserver;

use crate::cancellation::Cancellation;
use crate::control_storage::{CancellationStorage, SlotId};
use crate::{
    CancellationReason, CancellationView, LocalResourceAuthority, PlanningTimeLimit, ResourceClass,
    ResourceConfig, WorkError, WorkloadObservationHandle,
    admission::{PendingAdmission, Stage},
    cancellation::{
        CancellationRequestOutcome, CancellationSuccessSealOutcome, DeadlineBinding, WorkDeadline,
    },
    observation::{ObligationKey, ObligationRecord, OwnerState, RootLifecycleSnapshot},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{sync::Notify, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkId(pub(crate) u64);

impl WorkId {
    pub fn get(self) -> u64 {
        self.0
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkClass {
    Query,
    MaterializedView,
    TableMaintenance,
    Management,
}

impl WorkClass {
    /// Work that can initiate warehouse computation shares the one query
    /// concurrency queue. Management requests retain their own protocol
    /// semantics and never consume this slot.
    pub const fn uses_warehouse_concurrency(self) -> bool {
        matches!(
            self,
            Self::Query | Self::MaterializedView | Self::TableMaintenance
        )
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServingState {
    Initializing,
    Ready,
    Closed,
}

#[derive(Clone, Debug)]
pub struct WorkRequest {
    pub class: WorkClass,
    pub deadline: Option<Instant>,
}

impl WorkRequest {
    pub fn new(class: WorkClass) -> Self {
        Self {
            class,
            deadline: None,
        }
    }
}

/// The coordinator's default resource group counts statements only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkloadConfig {
    pub query_concurrency_limit: usize,
    pub waiting_limit: usize,
}

impl Default for WorkloadConfig {
    fn default() -> Self {
        Self {
            query_concurrency_limit: 1000,
            waiting_limit: 5000,
        }
    }
}

impl WorkloadConfig {
    pub fn validate(&self) -> Result<(), WorkError> {
        for (name, value) in [
            ("query_concurrency_limit", self.query_concurrency_limit),
            ("waiting_limit", self.waiting_limit),
        ] {
            if !(1..=i32::MAX as usize).contains(&value) {
                return Err(WorkError::InvalidConfig(name));
            }
        }
        Ok(())
    }
}

pub(crate) struct Node {
    pub(crate) mounted: bool,
    pub(crate) result_usage: Arc<crate::result_window::retained_bytes::Usage>,
    pub(crate) internal_result_bytes:
        std::sync::Weak<crate::result_window::retained_bytes::RetainedBytes>,
    pub parent: Option<WorkId>,
    pub root: WorkId,
    pub class: WorkClass,
    pub cancellation: SlotId,
    pub children: usize,
    pub completed: bool,
    pub owner: OwnerState,
    pub handoffs: u64,
    pub business: bool,
    pub query_admitted: bool,
    pub stages: BTreeSet<Stage>,
    pub pending_admissions: usize,
    pub obligations: BTreeMap<ObligationKey, ObligationRecord>,
    pub resource_holders: usize,
    pub resource_waiters: usize,
    pub reserved_bytes: u64,
    pub used_bytes: u64,
    pub result_windows: crate::ResultCapacitySnapshot,
    /// The original root has one queued or not-yet-received query admission,
    /// including admissions that request no result window.
    pub pending_query: bool,
    /// Recorded separately from the live permit so history can retain the
    /// original statement's group and queue times after the root exits.
    pub statement_admission: Option<crate::StatementAdmission>,
    pub cancellation_signalled: bool,
    cancellation_notification: cancellation_delivery::Notification,
}

impl Node {
    fn new(parent: Option<WorkId>, root: WorkId, class: WorkClass, cancellation: SlotId) -> Self {
        Self {
            result_usage: Arc::default(),
            internal_result_bytes: std::sync::Weak::new(),
            parent,
            root,
            class,
            cancellation,
            children: 0,
            completed: false,
            owner: OwnerState::Active,
            handoffs: 0,
            business: false,
            query_admitted: false,
            stages: BTreeSet::new(),
            pending_admissions: 0,
            obligations: BTreeMap::new(),
            resource_holders: 0,
            resource_waiters: 0,
            reserved_bytes: 0,
            used_bytes: 0,
            result_windows: crate::ResultCapacitySnapshot::default(),
            pending_query: false,
            statement_admission: None,
            mounted: false,
            cancellation_signalled: false,
            cancellation_notification: cancellation_delivery::Notification::Idle,
        }
    }

    pub(crate) fn check(&self, storage: &CancellationStorage) -> Result<(), WorkError> {
        if self.completed {
            return Err(WorkError::Released);
        }
        if let Some(reason) = storage.cell(self.cancellation).check_reason() {
            return Err(WorkError::Cancelled(reason));
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct State {
    pub(crate) roles: BTreeSet<usize>,
    pub(crate) cancellations: CancellationStorage,
    pub root_admission_closed: bool,
    pub closed: bool,
    pub ready: bool,
    pub next_id: u64,
    pub nodes: BTreeMap<WorkId, Node>,
    pub roots: usize,
    pub businesses: usize,
    pub admitted_queries: usize,
    pub preparation: usize,
    pub execution: usize,
    pub requests: BTreeMap<u64, PendingAdmission>,
    pub resource_waiters: BTreeSet<(WorkId, ResourceClass)>,
    /// Monotonic request IDs order statements by enqueue, not root creation.
    pub query_queue: BTreeSet<u64>,
    pub obligations: usize,
    pub obligation_endings: crate::ObligationEndSnapshot,
    pub root_lifecycle: RootLifecycleSnapshot,
    pub data_reserved: u64,
    pub data_used: u64,
    pub control_reserved: u64,
    pub control_used: u64,
    pub peak_held_bytes: u64,
    pub(crate) result_usage: Arc<crate::result_window::retained_bytes::Usage>,
    pub result_windows: crate::ResultCapacitySnapshot,
    pub peak_waiting: usize,
    pub peak_queued_queries: usize,
    pub progress_revision: u64,
}

impl State {
    pub(crate) fn root_admission_is_closed(&self) -> bool {
        self.root_admission_closed || self.closed
    }

    fn take_root_cancellation(
        &mut self,
        class: WorkClass,
        id: WorkId,
        deadline: DeadlineBinding,
    ) -> Result<SlotId, WorkError> {
        let slot = self.cancellations.take_root(class, id, deadline)?;
        Ok(slot)
    }

    fn take_child_cancellation(
        &mut self,
        parent: SlotId,
        class: WorkClass,
        id: WorkId,
        deadline: Option<Instant>,
    ) -> Result<SlotId, WorkError> {
        let slot = self.cancellations.take_child(parent, class, id, deadline)?;
        Ok(slot)
    }

    pub(crate) fn advance_progress_revision(&mut self) {
        self.progress_revision = self.progress_revision.wrapping_add(1);
    }

    pub(crate) fn is_drained(&self) -> bool {
        self.closed
            && self.cancellations.drained()
            && self.nodes.is_empty()
            && self.roots == 0
            && self.businesses == 0
            && self.admitted_queries == 0
            && self.preparation == 0
            && self.execution == 0
            && self.requests.is_empty()
            && self.resource_waiters.is_empty()
            && self.obligations == 0
            && self.data_reserved == 0
            && self.data_used == 0
            && self.control_reserved == 0
            && self.control_used == 0
    }

    pub(crate) fn next_id(&mut self) -> Result<u64, WorkError> {
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or(WorkError::ArithmeticOverflow)?;
        Ok(self.next_id)
    }

    pub(crate) fn collect(&mut self, mut id: WorkId) {
        loop {
            let Some(node) = self.nodes.get(&id) else {
                return;
            };
            if !node.completed
                || node.children != 0
                || node.business
                || node.query_admitted
                || !node.stages.is_empty()
                || node.pending_admissions != 0
                || !node.obligations.is_empty()
                || node.resource_holders != 0
                || node.resource_waiters != 0
                || node.mounted
                || !node.cancellation_notification.is_idle()
            {
                return;
            }
            let node = self.nodes.remove(&id).unwrap();
            self.cancellations.retire(node.cancellation);
            if let Some(parent) = node.parent {
                self.nodes.get_mut(&parent).unwrap().children -= 1;
                id = parent;
            } else {
                self.roots -= 1;
                return;
            }
        }
    }
}

pub(crate) struct Inner {
    pub config: WorkloadConfig,
    pub resource_config: Option<Arc<ResourceConfig>>,
    pub state: Mutex<State>,
    pub changed: Notify,
    reclaim_generation: AtomicU64,
}

/// A raw cancellation alias may outlive the State transaction that cloned it.
/// Declare this before every escaping alias so unwind drops those aliases first.
/// This weak observer cannot keep a Work node or the process authority alive.
pub(crate) struct ReclaimWakeOnExit {
    inner: Weak<Inner>,
}

impl ReclaimWakeOnExit {
    pub(crate) fn observe(inner: &Weak<Inner>) -> Self {
        Self {
            inner: inner.clone(),
        }
    }

    fn new(inner: &Arc<Inner>) -> Self {
        Self {
            inner: Arc::downgrade(inner),
        }
    }
}

impl Drop for ReclaimWakeOnExit {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.upgrade() {
            inner.notify_reclaim_progress();
        }
    }
}

impl Inner {
    /// Capture both event sources while the caller holds the original State lock.
    /// Equality only: neither wrapping counter expresses elapsed work or order.
    pub(crate) fn capture_progress(&self, state: &State) -> WorkloadProgressRevision {
        WorkloadProgressRevision {
            state_revision: state.progress_revision,
            reclaim_generation: self.reclaim_generation.load(Ordering::Acquire),
        }
    }

    /// Called only after the notifying cancellation Arc has actually exited.
    /// Notify only outside State; this does not release resources or author terminal facts.
    pub(crate) fn notify_reclaim_progress(&self) {
        self.reclaim_generation.fetch_add(1, Ordering::Release);
        self.changed.notify_waiters();
    }

    /// Allocation and observation facts do not drive policy queues. Keep their
    /// hot path independent of the number of scopes and admission requests.
    pub(crate) fn update_facts<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let result = {
            let mut state = self.state.lock().unwrap();
            let result = f(&mut state);
            state.advance_progress_revision();
            result
        };
        self.changed.notify_waiters();
        result
    }

    /// Mutate reservation and allocation facts without waking capacity waiters.
    /// Capacity release separately notifies waiters after the actual holder exits.
    pub(crate) fn update_facts_silent<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let mut state = self.state.lock().unwrap();
        let result = f(&mut state);
        state.advance_progress_revision();
        result
    }

    pub(crate) fn update<R>(&self, f: impl FnOnce(&mut State) -> R) -> R {
        let result = {
            let mut state = self.state.lock().unwrap();
            let result = f(&mut state);
            crate::admission::dispatch(&mut state, &self.config);
            state.advance_progress_revision();
            result
        };
        // Original rows retain each callback until its actual lock-free exit.
        crate::admission::drain_wakes(self);
        self.changed.notify_waiters();
        result
    }
}

/// Role-owned policy and control-progression authority.
///
/// This type is deliberately not cloneable. Role composition keeps it in the
/// process owner and injects only the narrower handles returned by
/// [`Self::try_new_split`] into long-lived services.
// Design: ADR-0147 (docs/adr/ADR-0147-process-local-work-governance-separates-responsibility-and-resources.md)
pub struct WorkloadControl {
    pub(crate) inner: Arc<Inner>,
}

/// Cloneable capability that can only begin a root business responsibility.
///
/// Holding this handle grants no readiness, drain, control-progression,
/// observation, recovery, or local-resource authority.
#[derive(Clone)]
pub struct RootAdmissionHandle {
    inner: Arc<Inner>,
}

/// Cloneable capability used only by role supervision to deliver elapsed
/// deadline cancellation. It cannot admit, release, or otherwise mutate
/// business responsibility.
#[derive(Clone)]
pub struct DeadlineExpiryHandle {
    inner: Arc<Inner>,
}

/// Complete process-composition result for one workload authority.
///
/// The owner is unique. Each handle is intentionally a separate capability so
/// a business service cannot obtain process lifecycle authority by cloning the
/// object it was injected.
pub struct WorkloadControlParts {
    pub owner: WorkloadControl,
    pub root_admission: RootAdmissionHandle,
    pub observation: WorkloadObservationHandle,
    pub resources: LocalResourceAuthority,
}

/// Process-composition capabilities for a role with no allocation budget.
pub struct CountedWorkloadControlParts {
    pub owner: WorkloadControl,
    pub root_admission: RootAdmissionHandle,
    pub observation: WorkloadObservationHandle,
}

/// Proof that the unique workload owner closed admission and observed a fully
/// drained local authority before relinquishing process ownership.
#[derive(Debug)]
pub struct WorkloadShutdown {
    _private: (),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkloadShutdownError {
    AdmissionOpen,
    NotDrained,
}

impl std::fmt::Display for WorkloadShutdownError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AdmissionOpen => f.write_str("New work admission is still open"),
            Self::NotDrained => f.write_str("Workload authority has not fully drained"),
        }
    }
}

impl std::error::Error for WorkloadShutdownError {}

/// A failed shutdown returns the unique owner so role composition can continue
/// driving control and convergence.
pub struct WorkloadShutdownFailure {
    error: WorkloadShutdownError,
    owner: WorkloadControl,
}

/// Opaque process-local token used to await a later governance event.
///
/// Equality is the only supported interpretation. Both counters may wrap;
/// callers must never derive elapsed work or ordering distances from them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkloadProgressRevision {
    state_revision: u64,
    reclaim_generation: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkloadProgress {
    StateChanged(WorkloadProgressRevision),
    Drained(WorkloadProgressRevision),
}

impl WorkloadProgress {
    pub fn revision(self) -> WorkloadProgressRevision {
        match self {
            Self::StateChanged(revision) | Self::Drained(revision) => revision,
        }
    }
}

impl WorkloadShutdownFailure {
    pub fn error(&self) -> WorkloadShutdownError {
        self.error
    }

    pub fn into_parts(self) -> (WorkloadShutdownError, WorkloadControl) {
        (self.error, self.owner)
    }
}

fn try_begin_root(inner: &Arc<Inner>, request: WorkRequest) -> Result<RootWork, WorkError> {
    try_begin_root_window(inner, request, None).map(|(root, _)| root)
}

fn try_begin_root_window(
    inner: &Arc<Inner>,
    request: WorkRequest,
    window: Option<crate::ResultWindowClass>,
) -> Result<(RootWork, Option<crate::ResultWindowGrant>), WorkError> {
    let mut destination = None;
    install_root_window(
        inner,
        request,
        window,
        RootDestination::Optional(&mut destination),
    )?;
    Ok(destination.expect("successful root publication installs its original owner"))
}

// Concrete receiving locations only: no caller callback runs under State.
// The receiver must live outside any destructible publication/receipt future.
enum RootDestination<'a> {
    Root(&'a mut Option<RootWork>),
    Window(&'a mut Option<(RootWork, crate::ResultWindowGrant)>),
    Optional(&'a mut Option<(RootWork, Option<crate::ResultWindowGrant>)>),
}

impl RootDestination<'_> {
    fn is_empty(&self) -> bool {
        match self {
            Self::Root(slot) => slot.is_none(),
            Self::Window(slot) => slot.is_none(),
            Self::Optional(slot) => slot.is_none(),
        }
    }

    fn install(self, root: RootWork, window: Option<crate::ResultWindowGrant>) {
        match self {
            Self::Root(slot) => {
                debug_assert!(window.is_none());
                *slot = Some(root);
            }
            Self::Window(slot) => {
                *slot = Some((root, window.expect("requested complete result window")));
            }
            Self::Optional(slot) => *slot = Some((root, window)),
        }
    }
}

fn install_root_window(
    inner: &Arc<Inner>,
    request: WorkRequest,
    window: Option<crate::ResultWindowClass>,
    destination: RootDestination<'_>,
) -> Result<(), WorkError> {
    if !destination.is_empty() {
        return Err(WorkError::Conflict);
    }
    inner.update(|state| {
        let class = request.class;
        let result = (|| {
            if window == Some(crate::ResultWindowClass::Closing)
                || (window.is_some() && class.uses_warehouse_concurrency())
            {
                return Err(WorkError::Conflict);
            }
            if state.root_admission_is_closed() {
                return Err(WorkError::Closed);
            }
            if !state.ready {
                return Err(WorkError::NotReady);
            }
            let id = WorkId(state.next_id()?);
            let cancellation = state.take_root_cancellation(
                class,
                id,
                DeadlineBinding::Fixed(request.deadline),
            )?;
            let mut node = Node::new(None, id, class, cancellation);
            node.business = true;
            state.nodes.insert(id, node);
            state.roots += 1;
            state.businesses += 1;
            let scope = WorkScope {
                inner: Arc::clone(inner),
                id,
            };
            let grant = match window {
                None => None,
                Some(class) => match crate::result_window::reserve_window(state, &scope, class) {
                    Ok(grant) => Some(grant),
                    Err(error) => {
                        // No owner or permit has escaped this transaction.
                        let node = state.nodes.remove(&id).unwrap();
                        state.cancellations.retire(node.cancellation);
                        state.roots -= 1;
                        state.businesses -= 1;
                        return Err(error);
                    }
                },
            };
            destination.install(
                RootWork {
                    owner: WorkOwner {
                        scope: Some(scope.clone()),
                    },
                    business: BusinessPermit { scope: Some(scope) },
                },
                grant,
            );
            Ok(())
        })();
        if result.is_err() {
            state.root_lifecycle.rejected_admissions.increment(class);
        }
        result
    })
}

fn begin_warehouse_root(
    inner: &Arc<Inner>,
    request: WorkRequest,
) -> Result<PendingQueryRoot, WorkError> {
    let deadline = DeadlineBinding::Fixed(request.deadline);
    begin_warehouse_root_with_deadline(inner, request.class, deadline)
}

fn begin_warehouse_root_with_deadline(
    inner: &Arc<Inner>,
    class: WorkClass,
    deadline: DeadlineBinding,
) -> Result<PendingQueryRoot, WorkError> {
    let mut destination = None;
    install_warehouse_root(inner, class, deadline, &mut destination)?;
    Ok(destination.expect("successful warehouse publication installs its original owner"))
}

fn install_warehouse_root(
    inner: &Arc<Inner>,
    class: WorkClass,
    deadline: DeadlineBinding,
    destination: &mut Option<PendingQueryRoot>,
) -> Result<(), WorkError> {
    if destination.is_some() {
        return Err(WorkError::Conflict);
    }
    inner.update(|state| {
        let result = (|| {
            if !class.uses_warehouse_concurrency() {
                return Err(WorkError::Conflict);
            }
            if state.root_admission_is_closed() {
                return Err(WorkError::Closed);
            }
            if !state.ready {
                return Err(WorkError::NotReady);
            }
            let id = WorkId(state.next_id()?);
            let cancellation = state.take_root_cancellation(class, id, deadline)?;
            state
                .nodes
                .insert(id, Node::new(None, id, class, cancellation));
            state.roots += 1;
            *destination = Some(PendingQueryRoot {
                owner: WorkOwner {
                    scope: Some(WorkScope {
                        inner: Arc::clone(inner),
                        id,
                    }),
                },
            });
            Ok(())
        })();
        if result.is_err() {
            state.root_lifecycle.rejected_admissions.increment(class);
        }
        result
    })
}

impl RootAdmissionHandle {
    /// Publish the original root into an existing stable receiving location
    /// before post-transaction wakes can unwind. On an ordinary refusal the
    /// location stays empty; a nonempty location is never replaced.
    ///
    /// The receiving supervisor must retain this location outside its waiter
    /// future and still drive first binding, cancellation, and actual exit.
    /// This publication alone grants no external-I/O or execution capacity.
    pub fn try_begin_root_in(
        &self,
        request: WorkRequest,
        destination: &mut Option<RootWork>,
    ) -> Result<(), WorkError> {
        install_root_window(
            &self.inner,
            request,
            None,
            RootDestination::Root(destination),
        )
    }

    /// Publish both the original root and its complete result window into one
    /// stable location in the same authority transaction.
    pub fn try_begin_root_with_result_in(
        &self,
        request: WorkRequest,
        class: crate::ResultWindowClass,
        destination: &mut Option<(RootWork, crate::ResultWindowGrant)>,
    ) -> Result<(), WorkError> {
        install_root_window(
            &self.inner,
            request,
            Some(class),
            RootDestination::Window(destination),
        )
    }

    /// Register an original warehouse root directly in supervisor custody,
    /// before any arbitrary post-State wake. Warehouse concurrency is still
    /// acquired later through this same root's ordinary fair queue.
    pub fn begin_warehouse_root_in(
        &self,
        request: WorkRequest,
        destination: &mut Option<PendingQueryRoot>,
    ) -> Result<(), WorkError> {
        install_warehouse_root(
            &self.inner,
            request.class,
            DeadlineBinding::Fixed(request.deadline),
            destination,
        )
    }

    pub fn try_begin_root(&self, request: WorkRequest) -> Result<RootWork, WorkError> {
        try_begin_root(&self.inner, request)
    }

    /// Admit nonqueued work and its complete result position in one authority
    /// transaction. Refusal publishes neither a root nor a business permit.
    pub fn try_begin_root_with_result(
        &self,
        request: WorkRequest,
        class: crate::ResultWindowClass,
    ) -> Result<(RootWork, crate::ResultWindowGrant), WorkError> {
        try_begin_root_window(&self.inner, request, Some(class)).map(|(root, window)| {
            (
                root,
                window.expect("requested result position is returned atomically"),
            )
        })
    }

    /// Register a logical query before it receives warehouse concurrency.
    /// The caller installs protocol cancellation from the returned owner, then
    /// awaits `WorkScope::admit_query` without creating a second root.
    pub fn begin_query_root(&self, request: WorkRequest) -> Result<PendingQueryRoot, WorkError> {
        if request.class != WorkClass::Query {
            return Err(WorkError::Conflict);
        }
        begin_warehouse_root(&self.inner, request)
    }

    /// Register the original Query Root for preparation before its statement
    /// deadline is known. The same owner must bind the result of preparation
    /// before queueing for warehouse concurrency or deriving children.
    pub fn begin_query_root_with_deferred_deadline(&self) -> Result<PendingQueryRoot, WorkError> {
        begin_warehouse_root_with_deadline(&self.inner, WorkClass::Query, DeadlineBinding::Deferred)
    }

    /// Register one compute-producing warehouse root before it receives the
    /// shared query concurrency permit. Statistics, MV refresh and table
    /// maintenance use the same queue as foreground queries; management work
    /// remains outside this admission class.
    pub fn begin_warehouse_root(
        &self,
        request: WorkRequest,
    ) -> Result<PendingQueryRoot, WorkError> {
        begin_warehouse_root(&self.inner, request)
    }
}

impl WorkloadControl {
    /// Construct a workload owner with an explicit allocation budget.
    /// Inject narrow capabilities into product-lived services.
    pub fn try_new(config: WorkloadConfig, resources: ResourceConfig) -> Result<Self, WorkError> {
        config.validate()?;
        resources.validate()?;
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                resource_config: Some(Arc::new(resources)),
                state: Mutex::new(State::default()),
                changed: Notify::new(),
                reclaim_generation: AtomicU64::new(0),
            }),
        })
    }

    /// Construct one unique process owner and the complete set of narrow,
    /// cloneable service capabilities backed by that same local authority.
    pub fn try_new_split(
        config: WorkloadConfig,
        resources: ResourceConfig,
    ) -> Result<WorkloadControlParts, WorkError> {
        let owner = Self::try_new(config, resources)?;
        Ok(WorkloadControlParts {
            root_admission: owner.root_admission(),
            observation: owner.observation(),
            resources: owner.resources()?,
            owner,
        })
    }

    /// Construct responsibility, admission and lifecycle control without a
    /// generic allocation authority. Result windows are installed separately.
    pub fn try_new_counted(
        config: WorkloadConfig,
    ) -> Result<CountedWorkloadControlParts, WorkError> {
        config.validate()?;
        let owner = Self {
            inner: Arc::new(Inner {
                config,
                resource_config: None,
                state: Mutex::new(State::default()),
                changed: Notify::new(),
                reclaim_generation: AtomicU64::new(0),
            }),
        };
        Ok(CountedWorkloadControlParts {
            root_admission: owner.root_admission(),
            observation: owner.observation(),
            owner,
        })
    }

    pub fn root_admission(&self) -> RootAdmissionHandle {
        RootAdmissionHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    pub fn observation(&self) -> WorkloadObservationHandle {
        WorkloadObservationHandle::new(Arc::clone(&self.inner))
    }

    pub fn try_begin_root(&self, request: WorkRequest) -> Result<RootWork, WorkError> {
        try_begin_root(&self.inner, request)
    }

    pub fn begin_query_root(&self, request: WorkRequest) -> Result<PendingQueryRoot, WorkError> {
        if request.class != WorkClass::Query {
            return Err(WorkError::Conflict);
        }
        begin_warehouse_root(&self.inner, request)
    }

    pub fn begin_warehouse_root(
        &self,
        request: WorkRequest,
    ) -> Result<PendingQueryRoot, WorkError> {
        begin_warehouse_root(&self.inner, request)
    }

    /// Returns the narrow process-supervision capability for observing new
    /// deadlines and delivering their cancellation intent without handing a
    /// long-lived task the unique workload owner.
    pub fn deadline_expiry_handle(&self) -> DeadlineExpiryHandle {
        DeadlineExpiryHandle {
            inner: Arc::clone(&self.inner),
        }
    }

    /// Close new roots while admitted work retains its ordinary authority.
    /// This one-way serving drain neither cancels work nor grants resources.
    pub fn close_root_admission(&self) {
        self.inner
            .update(|state| state.root_admission_closed = true);
    }

    /// Close new roots and ordinary work admission during execution shutdown.
    /// Existing settlement and cleanup retain their separately admitted authority.
    pub fn close_admission(&self) {
        self.inner.update(|state| {
            state.root_admission_closed = true;
            state.closed = true;
        });
    }

    /// Commit first-wins cancellation for the active roots in one State
    /// transaction, then propagate outside the lock. Callback reentrancy cannot
    /// change membership or the already-recorded decisions of this batch.
    /// Cancellation intent never proves actual exit or releases resources.
    pub fn cancel_active_roots(&self, reason: CancellationReason) -> usize {
        cancellation_delivery::cancel_active_roots(&self.inner, reason)
    }

    /// Role composition opens data admission only after its required services
    /// are ready. Repeating readiness is harmless; closed admission never reopens.
    pub fn mark_ready(&self) -> Result<(), WorkError> {
        self.inner.update(|state| {
            if state.root_admission_is_closed() {
                return Err(WorkError::Closed);
            }
            state.ready = true;
            Ok(())
        })
    }

    /// Obtain the explicitly installed allocation authority. Count-only role
    /// composition has no allocation budget and cannot mint this capability.
    pub fn resources(&self) -> Result<LocalResourceAuthority, WorkError> {
        let config = self
            .inner
            .resource_config
            .as_ref()
            .ok_or(WorkError::NotReady)?;
        Ok(LocalResourceAuthority {
            inner: Arc::clone(&self.inner),
            config: Arc::clone(config),
        })
    }

    /// Adopt an orphan without manufacturing a stop or release fact.
    pub fn adopt(&self, id: WorkId) -> Result<WorkOwner, WorkError> {
        self.inner.update(|state| {
            let node = state.nodes.get_mut(&id).ok_or(WorkError::Released)?;
            if node.owner != OwnerState::Orphaned {
                return Err(WorkError::OwnerStillPresent);
            }
            node.owner = OwnerState::Active;
            Ok(WorkOwner {
                scope: Some(WorkScope {
                    inner: Arc::clone(&self.inner),
                    id,
                }),
            })
        })
    }

    /// Role supervision drives this together with `next_deadline`; no work owns
    /// an OS waiting thread, and timeout only creates cancellation intent.
    pub fn expire_deadlines(&self) {
        self.deadline_expiry_handle().expire_deadlines();
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.deadline_expiry_handle().next_deadline()
    }

    /// Capture the current event revision before attempting a state-dependent
    /// owner operation such as shutdown.
    pub fn progress_revision(&self) -> WorkloadProgressRevision {
        self.inner
            .capture_progress(&self.inner.state.lock().unwrap())
    }

    /// Await a later authority event without dedicating a thread or polling.
    ///
    /// The subscription is armed before state inspection, so convergence
    /// between the caller's failed shutdown attempt and this future cannot be
    /// lost. A drained authority is returned immediately even when its revision
    /// equals `after`.
    pub async fn wait_progress(&self, after: WorkloadProgressRevision) -> WorkloadProgress {
        loop {
            crate::admission::drain_wakes(&self.inner);
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let progress = {
                let state = self.inner.state.lock().unwrap();
                let revision = self.inner.capture_progress(&state);
                if state.is_drained() {
                    Some(WorkloadProgress::Drained(revision))
                } else if revision != after {
                    Some(WorkloadProgress::StateChanged(revision))
                } else if crate::admission::has_pending_wakes(&state) {
                    // Only a real wait needs another finite frontier. Already
                    // observed progress never waits for global notification drain.
                    continue;
                } else {
                    None
                }
            };
            if let Some(progress) = progress {
                return progress;
            }
            changed.await;
        }
    }

    /// Consume the unique owner after admission has closed and every local
    /// responsibility, waiter, control intent, and allocation has converged.
    ///
    /// On failure the owner is returned so the caller can continue driving
    /// convergence. This method never fabricates cancellation, stop, or
    /// release facts.
    pub fn shutdown(self) -> Result<WorkloadShutdown, WorkloadShutdownFailure> {
        let result = {
            let state = self.inner.state.lock().unwrap();
            if !state.closed {
                Err(WorkloadShutdownError::AdmissionOpen)
            } else if !state.is_drained() {
                Err(WorkloadShutdownError::NotDrained)
            } else {
                Ok(WorkloadShutdown { _private: () })
            }
        };
        result.map_err(|error| WorkloadShutdownFailure { error, owner: self })
    }
}

impl Drop for WorkloadControl {
    fn drop(&mut self) {
        // Losing the unique process owner must fail closed. Existing work and
        // cleanup capabilities remain valid and retain their real accounting.
        self.close_admission();
    }
}

pub struct RootWork {
    pub owner: WorkOwner,
    pub business: BusinessPermit,
}

/// A registered logical query that has a cancellation authority but has not
/// yet received warehouse concurrency. Dropping its owner follows the normal
/// orphan/cancellation path; it never consumes a query permit by itself.
pub struct PendingQueryRoot {
    pub owner: WorkOwner,
}

/// Cloneable, non-forgeable attribution. Clones do not create work or permits.
#[derive(Clone)]
pub struct WorkScope {
    pub(crate) inner: Arc<Inner>,
    pub(crate) id: WorkId,
}

impl WorkScope {
    pub fn id(&self) -> WorkId {
        self.id
    }

    pub fn check(&self) -> Result<(), WorkError> {
        let state = self.inner.state.lock().unwrap();
        state
            .nodes
            .get(&self.id)
            .ok_or(WorkError::Released)?
            .check(&state.cancellations)
    }

    pub fn cancellation(&self) -> Result<CancellationView, WorkError> {
        let state = self.inner.state.lock().unwrap();
        let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
        Ok(state
            .cancellations
            .cell(node.cancellation)
            .view(&self.inner))
    }

    /// Derivation preserves responsibility and the earliest parent deadline.
    /// It does not acquire another business or execution permit.
    pub fn child(&self, request: WorkRequest) -> Result<WorkOwner, WorkError> {
        self.derive_child(Some(request))
    }

    /// Derive responsibility for an action of this same workload. Its class
    /// and earliest deadline remain those of the original parent; no caller
    /// projection can charge MV, statistics or maintenance work as Query.
    pub fn child_inherited(&self) -> Result<WorkOwner, WorkError> {
        self.derive_child(None)
    }

    fn derive_child(&self, request: Option<WorkRequest>) -> Result<WorkOwner, WorkError> {
        self.inner.update(|state| {
            let (root, request) = {
                let parent = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
                parent.check(&state.cancellations)?;
                (
                    parent.root,
                    request.unwrap_or_else(|| WorkRequest::new(parent.class)),
                )
            };
            // Mint the original identity before registering any cancellation
            // edge. State serializes this sequence with child publication.
            let id = WorkId(state.next_id()?);
            let parent_slot = state.nodes[&self.id].cancellation;
            let cancellation =
                state.take_child_cancellation(parent_slot, request.class, id, request.deadline)?;
            state.nodes.insert(
                id,
                Node::new(Some(self.id), root, request.class, cancellation),
            );
            state.nodes.get_mut(&self.id).unwrap().children += 1;
            Ok(WorkOwner {
                scope: Some(Self {
                    inner: Arc::clone(&self.inner),
                    id,
                }),
            })
        })
    }

    pub async fn wait_released(&self) {
        loop {
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self
                .inner
                .state
                .lock()
                .unwrap()
                .nodes
                .contains_key(&self.id)
            {
                return;
            }
            changed.await;
        }
    }
}

/// Exactly one product owner, or an explicitly recorded orphan. Dropping an
/// owner requests termination; only `complete` supplies its completion fact.
pub struct WorkOwner {
    scope: Option<WorkScope>,
}

impl WorkOwner {
    /// Verify the exact host and work before transferring its unique owner.
    pub fn is_for_scope(&self, scope: &WorkScope) -> bool {
        self.scope
            .as_ref()
            .is_some_and(|held| held.id == scope.id && Arc::ptr_eq(&held.inner, &scope.inner))
    }

    pub fn scope(&self) -> WorkScope {
        self.scope.as_ref().unwrap().clone()
    }

    /// Fix a deferred Root deadline and its original duration together.
    /// None is the final no-timeout decision.
    pub fn bind_deferred_root_timeout(
        &self,
        started: Instant,
        timeout: Option<Duration>,
    ) -> Result<(), WorkError> {
        let scope = self.scope.as_ref().unwrap();
        let cell = scope.inner.update(|state| {
            let node = state.nodes.get(&scope.id).ok_or(WorkError::Released)?;
            node.check(&state.cancellations)?;
            if node.parent.is_some() || node.owner != OwnerState::Active {
                return Err(WorkError::Conflict);
            }
            let cell = state.cancellations.cell(node.cancellation);
            let deadline = WorkDeadline::from_configured_timeout(started, timeout)?;
            cell.bind_root_deadline(deadline)?;
            Ok(Arc::clone(cell))
        })?;
        let _reclaim = ReclaimWakeOnExit::new(&scope.inner);
        cell.wake_deadline_observers();
        drop(cell);
        Ok(())
    }

    /// Derive a cloneable capability that may only request cancellation for
    /// this responsibility and its descendants. The requester does not retain
    /// ownership, keep the scope alive, or acquire completion/release rights.
    pub fn cancellation_requester(&self) -> WorkCancellationRequester {
        let scope = self.scope.as_ref().unwrap();
        WorkCancellationRequester {
            inner: Arc::clone(&scope.inner),
            id: scope.id,
        }
    }

    pub fn success_sealer(&self) -> WorkSuccessSealer {
        let scope = self.scope.as_ref().unwrap();
        WorkSuccessSealer {
            inner: Arc::clone(&scope.inner),
            id: scope.id,
        }
    }

    pub fn cancel(&self, reason: CancellationReason) {
        self.cancellation_requester()
            .request(reason)
            .expect("an active work owner must retain its responsibility");
    }

    /// Record a responsibility transfer before moving this owner to the
    /// receiving product/supervisor. No second work item is registered.
    pub fn handoff(self) -> Result<Self, WorkError> {
        let scope = self.scope.as_ref().unwrap();
        scope.inner.update(|state| {
            let node = state.nodes.get_mut(&scope.id).ok_or(WorkError::Released)?;
            node.handoffs = node
                .handoffs
                .checked_add(1)
                .ok_or(WorkError::ArithmeticOverflow)?;
            Ok(())
        })?;
        Ok(self)
    }

    /// Record completion after the caller has settled its actual cancellation work.
    pub fn complete_after_terminal_cancel_settled(self) {
        self.complete();
    }

    pub fn complete(mut self) {
        let scope = self.scope.take().unwrap();
        scope.inner.update(|state| {
            let (is_root, class) = {
                let node = state.nodes.get_mut(&scope.id).unwrap();
                node.completed = true;
                node.owner = OwnerState::Completed;
                (node.parent.is_none(), node.class)
            };
            if is_root && state.root_admission_is_closed() {
                state
                    .root_lifecycle
                    .completed_after_admission_closed
                    .increment(class);
            }
            state.collect(scope.id);
        });
    }
}

/// Cloneable authority to request first-wins downward cancellation.
///
/// This capability cannot complete or hand off its owner responsibility and
/// cannot release business, stage, allocation, or obligation resources.
#[derive(Clone)]
pub struct WorkCancellationRequester {
    inner: Arc<Inner>,
    id: WorkId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkCancellationRequestOutcome {
    Requested,
    AlreadyRequested(CancellationReason),
    SuccessSealed,
}

#[derive(Clone)]
pub struct WorkSuccessSealer {
    inner: Arc<Inner>,
    id: WorkId,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkSuccessSealOutcome {
    Sealed,
    AlreadySealed,
    Cancelled(CancellationReason),
}

impl WorkSuccessSealer {
    pub fn seal(&self) -> Result<WorkSuccessSealOutcome, WorkError> {
        let _reclaim = ReclaimWakeOnExit::new(&self.inner);
        self.decide(Cancellation::seal_success)
    }

    /// Record the seal without a wake while the owning statement still
    /// holds its registry. A rejected seal must propagate after unlocking.
    pub fn record(&self) -> Result<WorkSuccessSealOutcome, WorkError> {
        self.decide(Cancellation::record_success)
    }

    fn decide(
        &self,
        decide: fn(&Cancellation) -> CancellationSuccessSealOutcome,
    ) -> Result<WorkSuccessSealOutcome, WorkError> {
        let cancellation = {
            let state = self.inner.state.lock().unwrap();
            let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
            if node.parent.is_some() {
                return Err(WorkError::Conflict);
            }
            Arc::clone(state.cancellations.cell(node.cancellation))
        };
        Ok(match decide(&cancellation) {
            CancellationSuccessSealOutcome::Sealed => WorkSuccessSealOutcome::Sealed,
            CancellationSuccessSealOutcome::AlreadySealed => WorkSuccessSealOutcome::AlreadySealed,
            CancellationSuccessSealOutcome::Cancelled(reason) => {
                WorkSuccessSealOutcome::Cancelled(reason)
            }
        })
    }
}

impl WorkCancellationRequester {
    /// Record the original Root decision without walking children or
    /// invoking a waker. Publish the accompanying receipt or typed error,
    /// unlock and call request to propagate the same decision.
    pub fn record_root_request(
        &self,
        requested: CancellationReason,
    ) -> Result<WorkCancellationRequestOutcome, WorkError> {
        let state = self.inner.state.lock().unwrap();
        let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
        if node.parent.is_some() {
            return Err(WorkError::Conflict);
        }
        let cell = state.cancellations.cell(node.cancellation);
        let reason = cell.check_reason().unwrap_or_else(|| requested.clone());
        Ok(match cell.record_root_request(reason.clone()).0 {
            CancellationRequestOutcome::Requested if reason == requested => {
                WorkCancellationRequestOutcome::Requested
            }
            CancellationRequestOutcome::Requested => {
                WorkCancellationRequestOutcome::AlreadyRequested(reason)
            }
            CancellationRequestOutcome::AlreadyRequested(first) => {
                WorkCancellationRequestOutcome::AlreadyRequested(first)
            }
            CancellationRequestOutcome::SuccessSealed => {
                WorkCancellationRequestOutcome::SuccessSealed
            }
        })
    }

    /// Start one planning segment of the original Root. Its limit ends the
    /// whole statement, and every descendant observes it immediately. The
    /// process deadline driver wakes work that waits without checking.
    pub fn begin_planning(&self, limit: PlanningTimeLimit) -> Result<(), WorkError> {
        self.inner.update_facts(|state| {
            let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
            state
                .cancellations
                .cell(node.cancellation)
                .begin_planning(limit)
        })
    }

    /// End the planning segment. A limit that has been reached stays decisive
    /// even when planning completed, and is returned like any other reason.
    pub fn finish_planning(&self) -> Result<(), WorkError> {
        let reason = {
            let state = self.inner.state.lock().unwrap();
            let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
            state
                .cancellations
                .cell(node.cancellation)
                .finish_planning()
        };
        match reason {
            None => Ok(()),
            Some(reason) => {
                self.request(reason.clone())?;
                Err(WorkError::Cancelled(reason))
            }
        }
    }

    /// Request cancellation for this work and its descendants. Repeated or
    /// competing requests preserve the cancellation tree's first reason.
    /// Cancellation is intent only and never releases governed resources.
    pub fn request(&self, reason: CancellationReason) -> Result<(), WorkError> {
        self.request_with_outcome(reason).map(|_| ())
    }

    /// Request cancellation and report the exact first-wins decision made by
    /// this workload authority.
    pub fn request_with_outcome(
        &self,
        reason: CancellationReason,
    ) -> Result<WorkCancellationRequestOutcome, WorkError> {
        self.request_releasing(reason, ())
    }

    /// Keep the original authority stable through first-wins arbitration.
    /// Release its synchronous exclusion before walking children or waking
    /// any waiter, including reclamation on an already released Work.
    pub fn request_releasing<G>(
        &self,
        reason: CancellationReason,
        guard: G,
    ) -> Result<WorkCancellationRequestOutcome, WorkError> {
        let _reclaim = ReclaimWakeOnExit::new(&self.inner);
        let exclusion = guard;
        let cancellation = {
            let state = self.inner.state.lock().unwrap();
            let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
            Arc::clone(state.cancellations.cell(node.cancellation))
        };
        let outcome = cancellation.request_releasing(reason, exclusion);
        if outcome != CancellationRequestOutcome::SuccessSealed {
            self.inner.update(|state| {
                let node = state.nodes.get_mut(&self.id).ok_or(WorkError::Released)?;
                node.cancellation_signalled = true;
                Ok(())
            })?;
        }
        Ok(match outcome {
            CancellationRequestOutcome::Requested => WorkCancellationRequestOutcome::Requested,
            CancellationRequestOutcome::AlreadyRequested(reason) => {
                WorkCancellationRequestOutcome::AlreadyRequested(reason)
            }
            CancellationRequestOutcome::SuccessSealed => {
                WorkCancellationRequestOutcome::SuccessSealed
            }
        })
    }
}

impl Drop for WorkOwner {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            let _reclaim = ReclaimWakeOnExit::new(&scope.inner);
            let cancellation = {
                let state = scope.inner.state.lock().unwrap();
                Arc::clone(
                    state
                        .cancellations
                        .cell(state.nodes[&scope.id].cancellation),
                )
            };
            let cancellation_outcome = cancellation.request(CancellationReason::OwnerDropped);
            scope.inner.update(|state| {
                if let Some(node) = state.nodes.get_mut(&scope.id) {
                    node.owner = OwnerState::Orphaned;
                    if cancellation_outcome != CancellationRequestOutcome::SuccessSealed {
                        node.cancellation_signalled = true;
                    }
                }
            });
        }
    }
}

/// The product-defined business lifecycle is distinct from the responsibility
/// tree. Release this at that boundary, including during a longer cleanup tail.
pub struct BusinessPermit {
    scope: Option<WorkScope>,
}

/// One non-copyable warehouse query-concurrency grant. It is intentionally
/// independent of thread execution and remote cleanup; its owner releases it
/// when the logical query reaches a Coordinator terminal outcome.
pub struct QueryConcurrencyPermit {
    pub(crate) scope: Option<WorkScope>,
}

impl QueryConcurrencyPermit {
    /// Verify both the host and exact admitted root before a runtime handoff.
    pub fn is_for_scope(&self, scope: &WorkScope) -> bool {
        self.scope
            .as_ref()
            .is_some_and(|held| held.id == scope.id && Arc::ptr_eq(&held.inner, &scope.inner))
    }

    pub fn release(self) {
        drop(self);
    }
}

impl Drop for QueryConcurrencyPermit {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            scope.inner.update(|state| {
                state.nodes[&scope.id]
                    .statement_admission
                    .as_ref()
                    .expect("granted statement")
                    .record_release();
                state.nodes.get_mut(&scope.id).unwrap().query_admitted = false;
                state.admitted_queries -= 1;
                state.collect(scope.id);
            });
        }
    }
}

impl BusinessPermit {
    pub fn release(self) {
        drop(self);
    }
}

impl Drop for BusinessPermit {
    fn drop(&mut self) {
        if let Some(scope) = self.scope.take() {
            scope.inner.update(|state| {
                state.nodes.get_mut(&scope.id).unwrap().business = false;
                state.businesses -= 1;
                state.collect(scope.id);
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        task::{Context, Wake, Waker},
    };

    struct InspectWake(Arc<Inner>);

    impl Wake for InspectWake {
        fn wake(self: Arc<Self>) {
            assert!(
                self.0.state.try_lock().is_ok(),
                "Wake callback ran under the work owner lock"
            );
        }
    }

    #[tokio::test]
    async fn configured_query_count_above_million_uses_one_original_permit() {
        let control = WorkloadControl::try_new_counted(WorkloadConfig {
            query_concurrency_limit: 1_000_001,
            ..WorkloadConfig::default()
        })
        .unwrap()
        .owner;
        control.mark_ready().unwrap();
        let root = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let permit = root.owner.scope().admit_query().unwrap().await.unwrap();
        let snapshot = control.snapshot();
        assert_eq!(snapshot.admitted_queries, 1);
        assert_eq!(snapshot.root_responsibilities, 1);
        assert_eq!(snapshot.scopes.len(), 1);
        drop(permit);
        assert_eq!(control.snapshot().admitted_queries, 0);
        root.owner.complete();
        root.business.release();
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    fn controller() -> WorkloadControl {
        let control = WorkloadControl::try_new_split(
            WorkloadConfig::default(),
            ResourceConfig {
                total_bytes: 128,
                control_bytes: 16,
                per_scope_bytes: 112,
            },
        )
        .unwrap()
        .owner;
        control.mark_ready().unwrap();
        control
    }

    fn single_query_controller() -> WorkloadControl {
        let control = WorkloadControl::try_new_split(
            WorkloadConfig {
                query_concurrency_limit: 1,
                ..WorkloadConfig::default()
            },
            ResourceConfig {
                total_bytes: 128,
                control_bytes: 16,
                per_scope_bytes: 112,
            },
        )
        .unwrap()
        .owner;
        control.mark_ready().unwrap();
        control
    }

    #[tokio::test(start_paused = true)]
    async fn binding_pending_query_deadline_updates_the_original_view_and_role_expiry() {
        use std::sync::atomic::AtomicUsize;

        struct WakeCount(AtomicUsize);
        impl Wake for WakeCount {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let control = controller();
        let owner = control
            .root_admission()
            .begin_query_root_with_deferred_deadline()
            .unwrap()
            .owner;
        let scope = owner.scope();
        let view = scope.cancellation().unwrap();
        assert!(view.is_for_scope(&scope));
        assert_eq!(view.deadline(), None);
        assert_eq!(control.snapshot().root_responsibilities, 1);
        assert!(matches!(scope.admit_query(), Err(WorkError::NotReady)));
        assert!(matches!(scope.child_inherited(), Err(WorkError::NotReady)));

        let token = view.stop_token();
        let role_timer = control.deadline_expiry_handle();
        let revision = role_timer.progress_revision();
        assert_eq!(role_timer.next_deadline(), None);
        let mut role_wait = std::pin::pin!(role_timer.wait_state_change(revision));
        let role_wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
        let role_waker = Waker::from(Arc::clone(&role_wakes));
        assert!(
            role_wait
                .as_mut()
                .poll(&mut Context::from_waker(&role_waker))
                .is_pending()
        );
        let mut waiting = std::pin::pin!(view.cancelled());
        let view_wakes = Arc::new(WakeCount(AtomicUsize::new(0)));
        let view_waker = Waker::from(Arc::clone(&view_wakes));
        let mut view_context = Context::from_waker(&view_waker);
        assert!(waiting.as_mut().poll(&mut view_context).is_pending());

        let start = Instant::now();
        let timeout = Duration::from_secs(3);
        let deadline = start + timeout;
        owner
            .bind_deferred_root_timeout(start, Some(timeout))
            .unwrap();
        assert!(view_wakes.0.load(Ordering::Relaxed) > 0);
        assert!(role_wakes.0.load(Ordering::Relaxed) > 0);
        assert!(
            role_wait
                .as_mut()
                .poll(&mut Context::from_waker(&role_waker))
                .is_ready()
        );
        assert_eq!(role_timer.next_deadline(), Some(deadline));
        assert!(view.is_for_scope(&scope));
        assert_eq!(view.deadline(), Some(deadline));
        assert_eq!(view.configured_timeout(), Some(timeout));
        assert!(waiting.as_mut().poll(&mut view_context).is_pending());
        assert!(matches!(
            owner.bind_deferred_root_timeout(start, None),
            Err(WorkError::Conflict)
        ));
        let permit = scope.admit_query().unwrap().await.unwrap();
        let child = scope.child_inherited().unwrap();
        assert_eq!(
            child.scope().cancellation().unwrap().deadline(),
            Some(deadline)
        );
        assert_eq!(control.snapshot().root_responsibilities, 1);

        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(!token.is_stopped());
        role_timer.expire_deadlines();
        assert!(token.is_stopped());
        assert!(matches!(
            waiting.as_mut().poll(&mut view_context),
            std::task::Poll::Ready(CancellationReason::DeadlineExceeded)
        ));
        assert!(matches!(
            child.scope().check(),
            Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
        ));
        child.complete_after_terminal_cancel_settled();
        drop(permit);
        owner.complete_after_terminal_cancel_settled();
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    #[test]
    fn deferred_no_deadline_is_final_and_a_stopped_root_cannot_be_armed() {
        let control = controller();
        let admission = control.root_admission();
        let completed = admission
            .begin_query_root_with_deferred_deadline()
            .unwrap()
            .owner;
        let completed_scope = completed.scope();
        let original_view = completed_scope.cancellation().unwrap();
        completed
            .bind_deferred_root_timeout(Instant::now(), None)
            .unwrap();
        assert_eq!(original_view.deadline(), None);
        assert!(matches!(
            completed.bind_deferred_root_timeout(Instant::now(), Some(Duration::from_secs(1))),
            Err(WorkError::Conflict)
        ));
        drop(original_view);
        completed.complete();

        let stopped = admission
            .begin_query_root_with_deferred_deadline()
            .unwrap()
            .owner;
        let stopped_view = stopped.scope().cancellation().unwrap();
        stopped.cancel(CancellationReason::ClientCancelRequested);
        assert!(matches!(
            stopped.bind_deferred_root_timeout(Instant::now(), Some(Duration::from_secs(1))),
            Err(WorkError::Cancelled(
                CancellationReason::ClientCancelRequested
            ))
        ));
        assert_eq!(
            stopped_view.reason(),
            Some(CancellationReason::ClientCancelRequested)
        );
        assert_eq!(stopped_view.deadline(), None);
        drop(stopped_view);
        stopped.complete_after_terminal_cancel_settled();
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    #[tokio::test]
    async fn original_permit_survives_child_retirement_and_cannot_be_used_for_a_foreign_root() {
        let control = single_query_controller();
        let other = single_query_controller();
        let sql = control
            .begin_warehouse_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let foreign = other
            .begin_warehouse_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let next = control
            .begin_warehouse_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = sql.owner.scope();
        let original = scope.admit_query().unwrap().await.unwrap();
        let child = scope.child_inherited().unwrap();
        assert!(matches!(
            child.scope().admit_query(),
            Err(WorkError::Conflict)
        ));
        assert!(!original.is_for_scope(&foreign.owner.scope()));
        assert!(!original.is_for_scope(&next.owner.scope()));
        let mut pending = Box::pin(next.owner.scope().admit_query().unwrap());
        let wake = Waker::from(Arc::new(InspectWake(Arc::clone(&scope.inner))));
        let mut cx = Context::from_waker(&wake);
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        child.complete();
        assert!(original.is_for_scope(&scope));
        assert_eq!(control.snapshot().admitted_queries, 1);
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        sql.owner.complete();
        assert!(pending.as_mut().poll(&mut cx).is_pending());
        drop(original);
        let permit = pending.await.unwrap();
        assert!(permit.is_for_scope(&next.owner.scope()));
        drop(permit);
        next.owner.complete();
        foreign.owner.complete();
        assert_eq!(control.snapshot().admitted_queries, 0);
    }

    #[test]
    fn owner_scope_identity_rejects_the_same_numeric_id_from_another_host() {
        let first = controller();
        let second = controller();
        let a = first
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let b = second
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let a_scope = a.owner.scope();
        let b_scope = b.owner.scope();
        assert_eq!(a_scope.id(), b_scope.id());
        assert!(a.owner.is_for_scope(&a_scope));
        assert!(!a.owner.is_for_scope(&b_scope));
        assert!(!b.owner.is_for_scope(&a_scope));
        a.owner.complete_after_terminal_cancel_settled();
        b.owner.complete_after_terminal_cancel_settled();
        drop((a.business, b.business, a_scope, b_scope));
        first.close_admission();
        second.close_admission();
        assert!(first.shutdown().is_ok());
        assert!(second.shutdown().is_ok());
    }

    #[tokio::test]
    async fn cancellation_wake_may_reenter_the_work_owner() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let cancellation = work.owner.scope().cancellation().unwrap();
        let mut cancelled = Box::pin(cancellation.cancelled());
        let waker = Waker::from(Arc::new(InspectWake(Arc::clone(&control.inner))));
        assert!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        work.owner.cancel(CancellationReason::Requested);
        assert!(
            cancelled
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_ready()
        );
    }

    #[tokio::test]
    async fn observation_waits_for_the_last_root_responsibility() {
        let control = controller();
        let observation = control.observation();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit root work");
        let mut waiter = Box::pin(tokio::spawn(async move {
            observation.wait_until_no_root_responsibilities().await;
        }));

        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut waiter)
                .await
                .is_err(),
            "observation must not report drained while a root remains"
        );

        drop(work.business);
        work.owner.complete();
        tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
            .await
            .expect("observation wakes when the last root is released")
            .expect("wait task joins");
    }

    #[tokio::test]
    async fn completed_work_is_not_reenqueued_when_its_deadline_elapses() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest {
                class: WorkClass::Query,
                deadline: Some(tokio::time::Instant::now() + Duration::from_millis(10)),
            })
            .expect("admit deadline-bound root");

        work.owner.complete();
        tokio::time::sleep(Duration::from_millis(20)).await;
        control.expire_deadlines();

        assert!(control.next_deadline().is_none());
        work.business.release();
    }

    #[test]
    fn late_request_preserves_the_original_reason_after_settlement() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit root work");
        let requester = work.owner.cancellation_requester();
        let scope = work.owner.scope();
        requester
            .request(CancellationReason::DeadlineExceeded)
            .expect("request cancellation");
        work.owner.complete_after_terminal_cancel_settled();
        assert_eq!(control.snapshot().root_responsibilities, 1);

        requester
            .request(CancellationReason::Requested)
            .expect("late request retains the first cancellation reason");
        assert_eq!(
            scope.cancellation().unwrap().reason(),
            Some(CancellationReason::DeadlineExceeded)
        );
        work.business.release();
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    #[test]
    fn process_owner_cancels_each_active_root_once() {
        let control = controller();
        let first = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit first root");
        let second = control
            .try_begin_root(WorkRequest::new(WorkClass::TableMaintenance))
            .expect("admit second root");
        let first_cancellation = first
            .owner
            .scope()
            .cancellation()
            .expect("first cancellation");
        let second_cancellation = second
            .owner
            .scope()
            .cancellation()
            .expect("second cancellation");

        assert_eq!(
            control.cancel_active_roots(CancellationReason::CoordinatorDrainDeadlineExceeded),
            2
        );
        assert_eq!(
            first_cancellation.reason(),
            Some(CancellationReason::CoordinatorDrainDeadlineExceeded)
        );
        assert_eq!(
            second_cancellation.reason(),
            Some(CancellationReason::CoordinatorDrainDeadlineExceeded)
        );
        assert_eq!(
            control.cancel_active_roots(CancellationReason::ServerShutdown),
            0,
            "a drain deadline must preserve the first cancellation reason"
        );

        drop(first.business);
        first.owner.complete();
        drop(second.business);
        second.owner.complete();
    }

    #[test]
    fn root_admission_drain_before_ready_cannot_be_reopened_or_reconfigured() {
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .unwrap()
            .owner;
        control.close_root_admission();
        assert_eq!(control.mark_ready(), Err(WorkError::Closed));
        assert!(control.snapshot().admission_closed);
        assert!(!control.inner.state.lock().unwrap().closed);
        control.close_admission();
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn root_lifecycle_observation_records_rejection_drain_completion_and_deadline_cancel() {
        let control = controller();
        control.close_admission();
        assert!(matches!(
            control.try_begin_root(WorkRequest::new(WorkClass::Management)),
            Err(WorkError::Closed)
        ));
        assert_eq!(
            control
                .snapshot()
                .root_lifecycle
                .rejected_admissions
                .management,
            1
        );

        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit query root");
        control.close_admission();
        assert_eq!(
            control.cancel_active_roots(CancellationReason::CoordinatorDrainDeadlineExceeded),
            1
        );
        drop(work.business);
        work.owner.complete();

        let snapshot = control.snapshot().root_lifecycle;
        assert_eq!(snapshot.coordinator_drain_deadline_cancelled.query, 1);
        assert_eq!(snapshot.completed_after_admission_closed.query, 1);
    }

    #[test]
    fn identity_exhaustion_is_rejected_without_reusing_an_id_or_charging_work() {
        let control = controller();
        control.inner.state.lock().unwrap().next_id = u64::MAX;
        assert!(matches!(
            control.try_begin_root(WorkRequest::new(WorkClass::Query)),
            Err(WorkError::ArithmeticOverflow)
        ));
        assert_eq!(control.snapshot().root_responsibilities, 0);
        assert_eq!(control.snapshot().businesses, 0);
    }

    #[test]
    fn child_identity_exhaustion_registers_no_cancellation_edge() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = work.owner.scope();
        let cancellation = {
            let mut state = control.inner.state.lock().unwrap();
            state.next_id = u64::MAX;
            Arc::clone(
                state
                    .cancellations
                    .cell(state.nodes[&scope.id].cancellation),
            )
        };
        assert!(matches!(
            scope.child(WorkRequest::new(WorkClass::Query)),
            Err(WorkError::ArithmeticOverflow)
        ));
        assert_eq!(cancellation.linked_children_for_test(), 0);
        assert_eq!(
            control.inner.state.lock().unwrap().nodes[&scope.id].children,
            0
        );
        work.business.release();
        work.owner.complete();
    }

    #[test]
    fn unpublished_cancelled_child_detaches_its_registered_edge() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = work.owner.scope();
        let cancellation = {
            let state = control.inner.state.lock().unwrap();
            Arc::clone(
                state
                    .cancellations
                    .cell(state.nodes[&scope.id].cancellation),
            )
        };
        assert!(matches!(
            scope.child(WorkRequest {
                class: WorkClass::Query,
                deadline: Some(Instant::now()),
            }),
            Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded))
        ));
        assert_eq!(cancellation.linked_children_for_test(), 0);
        assert_eq!(
            control.inner.state.lock().unwrap().nodes[&scope.id].children,
            0
        );
        assert_eq!(control.snapshot().root_responsibilities, 1);
        work.business.release();
        work.owner.complete();
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    struct InspectReclaimWake {
        authority: Weak<Inner>,
        cancellation: Weak<Cancellation>,
        wakes: std::sync::atomic::AtomicUsize,
    }

    impl Wake for InspectReclaimWake {
        fn wake(self: Arc<Self>) {
            let inner = self.authority.upgrade().unwrap();
            assert!(inner.state.try_lock().is_ok(), "reclaim wake held State");
            assert_eq!(
                self.cancellation.strong_count(),
                0,
                "the final view must drop its actual Arc before notifying"
            );
            self.wakes.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn retained_view_exit_wakes_both_waiters_after_actual_arc_exit() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = work.owner.scope();
        let first = scope.cancellation().unwrap();
        let before_clone_drop = control.progress_revision();
        let view = first.clone();
        let cell = {
            let state = control.inner.state.lock().unwrap();
            Arc::downgrade(
                state
                    .cancellations
                    .cell(state.nodes[&scope.id].cancellation),
            )
        };
        assert_eq!(
            control.progress_revision(),
            before_clone_drop,
            "clones allocate no event"
        );
        drop(first);
        work.business.release();
        work.owner.complete();
        assert!(
            !control
                .inner
                .state
                .lock()
                .unwrap()
                .nodes
                .contains_key(&scope.id)
        );
        assert!(
            cell.upgrade().is_some(),
            "only the retained view keeps cancellation facts"
        );

        let after = control.progress_revision();
        let deadline_owner = control.deadline_expiry_handle();
        let wakes = Arc::new(InspectReclaimWake {
            authority: Arc::downgrade(&control.inner),
            cancellation: cell.clone(),
            wakes: std::sync::atomic::AtomicUsize::new(0),
        });
        let waker = Waker::from(Arc::clone(&wakes));
        let mut progress = Box::pin(control.wait_progress(after));
        let mut deadlines = Box::pin(deadline_owner.wait_state_change(after));
        assert!(
            progress
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        assert!(
            deadlines
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        drop(view);
        assert!(cell.upgrade().is_none());
        let now = control.progress_revision();
        assert_eq!(now.state_revision, after.state_revision);
        assert_ne!(now.reclaim_generation, after.reclaim_generation);
        assert!(wakes.wakes.load(Ordering::Relaxed) > 0);
        assert!(
            matches!(progress.as_mut().poll(&mut Context::from_waker(&waker)),
            std::task::Poll::Ready(WorkloadProgress::StateChanged(revision)) if revision == now)
        );
        assert!(
            deadlines
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_ready()
        );
    }

    #[tokio::test]
    async fn view_exit_before_wait_registration_is_not_lost_and_does_not_pin_authority() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let view = work.owner.scope().cancellation().unwrap();
        let survivor = view.clone();
        work.business.release();
        work.owner.complete();
        let after = control.progress_revision();
        drop(view);
        let deadlines = control.deadline_expiry_handle();
        let mut changed = Box::pin(deadlines.wait_state_change(after));
        assert!(
            changed
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        let mut progress = Box::pin(control.wait_progress(after));
        assert!(
            progress
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        drop(progress);
        drop(changed);
        drop(deadlines);
        let original_authority = Arc::downgrade(&control.inner);
        drop(control);
        assert!(
            original_authority.upgrade().is_none(),
            "a retained view is non-owning"
        );
        drop(survivor);
    }

    #[tokio::test(start_paused = true)]
    async fn each_original_raw_author_reports_exit_and_repeated_deadline_reads_are_silent() {
        for action in 0..5 {
            let control = controller();
            let deadline = Instant::now() + Duration::from_secs(1);
            let work = control
                .try_begin_root(WorkRequest {
                    class: WorkClass::Query,
                    deadline: Some(deadline),
                })
                .unwrap();
            let scope = work.owner.scope();
            let view = scope.cancellation().unwrap();
            let cell = {
                let state = control.inner.state.lock().unwrap();
                Arc::downgrade(
                    state
                        .cancellations
                        .cell(state.nodes[&scope.id].cancellation),
                )
            };
            let mut owner = Some(work.owner);
            let before = control.progress_revision();
            assert_eq!(control.next_deadline(), Some(deadline));
            assert_eq!(control.next_deadline(), Some(deadline));
            assert_eq!(
                control.progress_revision(),
                before,
                "deadline getters cannot create dropping views"
            );
            if action == 1 {
                tokio::time::advance(Duration::from_secs(2)).await;
            }
            match action {
                0 => {
                    control.cancel_active_roots(CancellationReason::Requested);
                }
                1 => control.expire_deadlines(),
                2 => {
                    assert_eq!(
                        owner.as_ref().unwrap().success_sealer().seal().unwrap(),
                        WorkSuccessSealOutcome::Sealed
                    );
                }
                3 => {
                    owner
                        .as_ref()
                        .unwrap()
                        .cancellation_requester()
                        .request(CancellationReason::Requested)
                        .unwrap();
                }
                4 => drop(owner.take()),
                _ => unreachable!(),
            }
            let after = control.progress_revision();
            assert_eq!(
                after.reclaim_generation,
                before.reclaim_generation.wrapping_add(1),
                "raw author {action}"
            );
            assert_eq!(
                cell.strong_count(),
                2,
                "only original node and view survive raw author {action}"
            );
            if action == 2 {
                assert_eq!(
                    after.state_revision, before.state_revision,
                    "seal's raw exit must be observable without a State mutation"
                );
            }
            let owner = owner.unwrap_or_else(|| control.adopt(scope.id).unwrap());
            work.business.release();
            owner.complete_after_terminal_cancel_settled();
            drop(view);
        }
    }

    struct PanicOnceCancellationWake(std::sync::atomic::AtomicBool);
    impl Wake for PanicOnceCancellationWake {
        fn wake(self: Arc<Self>) {
            if !self.0.swap(true, Ordering::Relaxed) {
                panic!("injected cancellation wake unwind");
            }
        }
    }

    #[tokio::test]
    async fn original_request_unwind_drops_raw_arc_before_publishing_reclaim_revision() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let scope = work.owner.scope();
        let view = scope.cancellation().unwrap();
        let cell = {
            let state = control.inner.state.lock().unwrap();
            Arc::downgrade(
                state
                    .cancellations
                    .cell(state.nodes[&scope.id].cancellation),
            )
        };
        let requester = work.owner.cancellation_requester();
        let mut observer = Box::pin(view.cancelled());
        let waker = Waker::from(Arc::new(PanicOnceCancellationWake(
            std::sync::atomic::AtomicBool::new(false),
        )));
        assert!(
            observer
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        let after = control.progress_revision();
        let mut progress = Box::pin(control.wait_progress(after));
        assert!(
            progress
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            requester.request(CancellationReason::Requested)
        }));
        assert!(
            result.is_err(),
            "actual cancellation notification unwinds the original request"
        );
        assert_eq!(
            cell.strong_count(),
            2,
            "the escaping raw request Arc was actually dropped"
        );
        let now = control.progress_revision();
        assert_eq!(
            now.state_revision, after.state_revision,
            "unwind preceded the request's State update"
        );
        assert_ne!(now.reclaim_generation, after.reclaim_generation);
        assert!(
            progress
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_ready()
        );
        drop(progress);
        drop(observer);
        work.business.release();
        work.owner.complete_after_terminal_cancel_settled();
    }

    #[test]
    fn raw_author_error_return_also_advances_the_observable_pair() {
        let control = controller();
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .unwrap();
        let child = work
            .owner
            .scope()
            .child(WorkRequest::new(WorkClass::Management))
            .unwrap();
        let after = control.progress_revision();
        assert_eq!(child.success_sealer().seal(), Err(WorkError::Conflict));
        let now = control.progress_revision();
        assert_eq!(now.state_revision, after.state_revision);
        assert_ne!(now.reclaim_generation, after.reclaim_generation);
        child.complete();
        work.business.release();
        work.owner.complete();
    }
}

#[cfg(test)]
mod root_publication_tests;
