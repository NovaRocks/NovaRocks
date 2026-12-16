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

//! Same metadata Source and dynamically retained original request cells.
//! Provider I/O never owns the WorkOwner. Every foreign poll/Drop/wake occurs
//! after the metadata mutex is released, with original custody restored on unwind.
mod existing_obligation;
pub(crate) use existing_obligation::ExistingMetadataObligation;

use futures::task::AtomicWaker;
use novarocks_connector_api::connector::{
    ConnectorIoAdmissionPort, ConnectorIoCleanupFuture, ConnectorIoProgressSource,
    ConnectorIoRequest, ConnectorIoRequestSource, ConnectorMetadataBacking,
    ConnectorMetadataMaintenanceIoProfile, ConnectorOriginalResultScope,
    ConnectorOwnedMetadataInventory, ConnectorPayloadRetentionGuard, ConnectorRequestContext,
    OriginalResultCheckClass, OriginalResultCheckError,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_query::admitted_query_context::QueryResultCapacityBinding;
use novarocks_resource_api::SharedDependency;
use novarocks_workload_control::joint_admission::{
    AsyncActionAdmission, AsyncActionGrant, AsyncActionSource, JointLane, JointProposalSlotWait,
    JointTryBegin, RetainedPayloadAlias, RetainedPayloadGrant, RootDomainBinding,
    RootDomainInitialAdmission, RootDomainInitialSource, RootPayloadAdmission, RootPayloadReady,
};
use novarocks_workload_control::{
    ResultPayloadBytes, ResultWindowAlias, WorkError, WorkOwner, WorkScope,
};
use std::{
    any::Any,
    future::Future,
    num::NonZeroU64,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering as AtomicOrdering},
    },
    task::{Context, Poll},
};

/// One fixed, non-cyclic wake header shared by the original request cells.
/// It contains no body/Cell/Source reference and grants no capacity.
struct MetadataWake {
    ready: AtomicWaker,
}
impl MetadataWake {
    fn new() -> Self {
        Self {
            ready: AtomicWaker::new(),
        }
    }
    fn register(&self, waker: &std::task::Waker) {
        self.ready.register(waker);
    }
    fn wake(&self) {
        self.ready.wake();
    }
}
impl std::task::Wake for MetadataWake {
    fn wake(self: Arc<Self>) {
        self.ready.wake();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.ready.wake();
    }
}

pub(crate) struct MetadataIoAdmission {
    wake: Arc<MetadataWake>,
    original: Mutex<Option<Body>>,
    body_returned: BodyReturn,
    // Same Source receiving storage, including its Vec backing, remains in
    // original per-root storage. Registration grants neither I/O nor capacity.
    requests: Mutex<RequestIngress>,
    // One retention-only pin to the installed original payload. CPU creators
    // can borrow it while the same Source's progress Body is on loan.
    payload_retention: OnceLock<RetainedPayloadAlias>,
    // Both the read facade and direct computation context use this original budget.
    backing_budget: OnceLock<ResultWindowAlias>,
    owned_metadata_inventory: Arc<ConnectorOwnedMetadataInventory>,
    // Publication is an original journal fact, not permission minted by a loan.
    settlement: AtomicBool,
    cleanup: Mutex<CleanupReceipt>,
}

struct MetadataBacking {
    bytes: ResultPayloadBytes,
    root: WorkScope,
}

impl ConnectorMetadataBacking for MetadataBacking {
    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError> {
        self.root.check().map_err(metadata_source_error)?;
        self.bytes
            .try_grow(additional)
            .map_err(metadata_source_error)
    }

    fn release_destroyed(&mut self, bytes: u64) {
        self.bytes
            .release_destroyed(bytes)
            .expect("metadata backing can release only its own charge");
    }
}
#[derive(Default)]
struct RequestIngress {
    pending: Vec<Arc<RequestCell>>,
    // Only never-started withdrawal closes registration, not phase quiescence.
    withdrawing: bool,
}
type MetadataCleanupCompletion = (Result<(), ConnectorError>, Option<Box<dyn Any + Send>>);

/// One fixed first-wins domain-failure receipt in the same Source. The
/// original result/raw cause moves here before its request cell can be reused.
#[derive(Default)]
struct CleanupReceipt {
    first: Option<ConnectorError>,
    original: Option<Box<dyn Any + Send>>,
    rejected_drop_panic: Option<Box<dyn Any + Send>>,
}
impl CleanupReceipt {
    fn accept_in(
        slot: &Mutex<Self>,
        completion: (Result<(), ConnectorError>, Option<Box<dyn Any + Send>>),
    ) {
        let (result, original) = completion;
        let failure = match result {
            Err(error) => error,
            Ok(()) if original.is_some() => ConnectorError::new(
                ConnectorErrorKind::Internal,
                "cleanup cause contradicts its successful result",
            ),
            Ok(()) => return,
        };
        let rejected = {
            let mut receipt = slot.lock().unwrap_or_else(|p| p.into_inner());
            if receipt.first.is_none() {
                receipt.first = Some(failure);
                receipt.original = original;
                None
            } else {
                Some((failure, original))
            }
        };
        // Original first cause is stable before a later domain error exits.
        // No foreign destructor or wake runs while the receipt Mutex is held.
        if let Err(cause) = catch_unwind(AssertUnwindSafe(|| drop(rejected))) {
            let mut receipt = slot.lock().unwrap_or_else(|p| p.into_inner());
            assert!(
                receipt.rejected_drop_panic.is_none(),
                "poisoned cleanup source cannot accept another result"
            );
            receipt.rejected_drop_panic = Some(cause);
        }
    }
}
/// Business readiness retains its original refusal contract. Actual-exit
/// observation advances the same cells without reclassifying ordinary refusal.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProgressObservation {
    Business,
    ActualExit,
}
struct Body {
    root: WorkScope,
    initial_dependencies: Vec<SharedDependency>,
    initial_owned_bytes: NonZeroU64,
    source_metadata_bytes: u64,
    domains: RootDomainBinding,
    bound: Vec<SharedDependency>,
    full: Option<Arc<[SharedDependency]>>,
    initial_source: Option<RootDomainInitialSource>,
    payload_slot_wait: Option<JointProposalSlotWait>,
    initial: Option<RootDomainInitialAdmission>,
    payload: Option<RetainedPayloadGrant>,
    // An actually admitted Provider peak remains a conservative retained
    // floor even after its request cell exits. Formation may not consume it.
    provider_owned_floor: u64,
    growth: Option<RootPayloadAdmission>,
    growth_ready: Option<RootPayloadReady>,
    growth_cell: Option<usize>,
    growth_route: Option<SharedDependency>,
    growth_bytes: u64,
    cells: Vec<Arc<RequestCell>>,
    cursor: usize,
    started: bool,
    unstarted_withdrawing: bool,
    unstarted_withdrawn: bool,
    first_ready: bool,
    failure: Option<WorkError>,
    changed: bool,
    reobserve: bool,
}
struct RequestCell {
    original: Mutex<Option<CellBody>>,
    stream: Mutex<Option<StreamBody>>,
    progress: Mutex<Option<Arc<dyn ConnectorIoProgressSource>>>,
    cleanup_error: Mutex<Option<Box<dyn Any + Send>>>,
    observer: AtomicWaker,
    root: Arc<MetadataWake>,
}
#[derive(Default)]
struct CellBody {
    requested: Option<SharedDependency>,
    owned: Option<NonZeroU64>,
    owned_admitted: bool,
    claimed: bool,
    full: Option<Arc<[SharedDependency]>>,
    extension: Option<SharedDependency>,
    source: Option<AsyncActionSource>,
    slot_wait: Option<JointProposalSlotWait>,
    admission: Option<AsyncActionAdmission>,
    grant: Option<AsyncActionGrant>,
    failure: Option<WorkError>,
}
#[derive(Default)]
struct StreamBody {
    reserved: bool,
    custody_lost: bool,
    future: Option<ConnectorIoCleanupFuture>,
    result: Option<Result<(), ConnectorError>>,
    poll_failure: Option<Box<dyn Any + Send>>,
    drop_failure: Option<Box<dyn Any + Send>>,
}
#[derive(Default)]
struct BodyReturn {
    // Read and written only while holding the original Body mutex.
    borrowed: AtomicBool,
    wake: AtomicWaker,
}

enum BodyLoanError {
    Borrowed,
    Missing,
}

struct Loan<'a, T> {
    source: &'a Mutex<Option<T>>,
    body: Option<T>,
    on_return: Option<&'a BodyReturn>,
}
impl<T> Drop for Loan<'_, T> {
    fn drop(&mut self) {
        let mut slot = self.source.lock().unwrap_or_else(|p| p.into_inner());
        assert!(slot.is_none(), "original metadata loan restored once");
        *slot = self.body.take();
        if let Some(observer) = self.on_return {
            observer.borrowed.store(false, AtomicOrdering::Relaxed);
        }
        drop(slot);
        if let Some(observer) = self.on_return {
            observer.wake.wake();
        }
    }
}
fn loan<T>(source: &Mutex<Option<T>>) -> Option<Loan<'_, T>> {
    let body = source.lock().unwrap_or_else(|p| p.into_inner()).take()?;
    Some(Loan {
        source,
        body: Some(body),
        on_return: None,
    })
}
fn error(error: &WorkError) -> ConnectorError {
    ConnectorError::from_domain_static(
        match error {
            WorkError::Cancelled(_) => ConnectorErrorKind::Cancelled,
            WorkError::Capacity(_) => ConnectorErrorKind::ResourceExhausted,
            _ => ConnectorErrorKind::Internal,
        },
        error.clone(),
        "original metadata I/O admission refused",
    )
}
pub(crate) fn metadata_source_error(error: WorkError) -> ConnectorError {
    let kind = match &error {
        WorkError::Cancelled(_) | WorkError::Closed | WorkError::Released => {
            ConnectorErrorKind::Cancelled
        }
        WorkError::Capacity(_) | WorkError::CapacityWaitTimeout | WorkError::ArithmeticOverflow => {
            ConnectorErrorKind::ResourceExhausted
        }
        _ => ConnectorErrorKind::Internal,
    };
    ConnectorError::from_domain(kind, error)
}
fn busy() -> ConnectorError {
    ConnectorError::new(
        ConnectorErrorKind::Internal,
        "original metadata cell is being progressed",
    )
}
impl RequestCell {
    fn new(root: Arc<MetadataWake>) -> Self {
        Self {
            original: Mutex::new(Some(CellBody::default())),
            stream: Mutex::new(Some(StreamBody::default())),
            progress: Mutex::new(None),
            cleanup_error: Mutex::new(None),
            observer: AtomicWaker::new(),
            root,
        }
    }
    fn take_cleanup_completion(&self) -> Option<MetadataCleanupCompletion> {
        let mut slot = self.stream.lock().unwrap_or_else(|p| p.into_inner());
        let stream = slot.as_mut()?;
        if stream.reserved
            || stream.future.is_some()
            || stream.custody_lost
            || stream.poll_failure.is_some()
            || stream.drop_failure.is_some()
        {
            return None;
        }
        let result = stream.result.take()?;
        let cause = self
            .cleanup_error
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        Some((result, cause))
    }
    fn stream_clear(&self) -> bool {
        let clear = self
            .stream
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|s| !s.reserved && s.result.is_none());
        let progress = self
            .progress
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        clear
            && self
                .cleanup_error
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_none()
            && progress
                .as_ref()
                .is_none_or(|source| source.actual_exit_observed())
    }
    fn wake(&self) {
        self.observer.wake();
    }
    fn loan_cleanup(&self) -> Option<Loan<'_, StreamBody>> {
        let mut original = self.stream.lock().unwrap_or_else(|p| p.into_inner());
        let stream = original.as_ref()?;
        // A live writer owns normal close until it transfers its disposition
        // with a cleanup future. Keep that writer's stream state in its cell.
        if stream.future.is_none()
            || stream.poll_failure.is_some()
            || stream.drop_failure.is_some()
            || stream.custody_lost
        {
            return None;
        }
        Some(Loan {
            source: &self.stream,
            body: original.take(),
            on_return: None,
        })
    }

    fn poll_original(&self, cx: &mut Context<'_>) -> bool {
        let mut changed = false;
        let progress = self
            .progress
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(progress) = progress
            && matches!(progress.poll_original_progress(cx), Poll::Ready(Ok(())))
            && progress.actual_exit_observed()
        {
            let retired = {
                let mut field = self.progress.lock().unwrap_or_else(|p| p.into_inner());
                if field
                    .as_ref()
                    .is_some_and(|old| Arc::ptr_eq(old, &progress))
                {
                    field.take()
                } else {
                    None
                }
            };
            drop(retired);
            changed = true;
        }
        let Some(mut original) = self.loan_cleanup() else {
            return changed;
        };
        let stream = original.body.as_mut().unwrap();
        let future = stream.future.as_mut().unwrap();
        match catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx))) {
            Ok(Poll::Pending) => return changed,
            Ok(Poll::Ready(result)) => stream.result = Some(result),
            Err(cause) => stream.poll_failure = Some(cause),
        }
        let future = stream.future.take();
        if let Err(cause) = catch_unwind(AssertUnwindSafe(|| drop(future))) {
            stream.drop_failure = Some(cause);
        }
        if stream.poll_failure.is_none() && stream.drop_failure.is_none() {
            stream.reserved = false;
        }
        true
    }
    fn has_health_failure(&self) -> bool {
        self.stream
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .is_some_and(|s| s.custody_lost || s.poll_failure.is_some() || s.drop_failure.is_some())
    }
}
impl std::fmt::Debug for RequestCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OriginalMetadataRequestCell")
    }
}
impl std::fmt::Display for RequestCell {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original metadata stream exit remains unproven")
    }
}
impl std::error::Error for RequestCell {}
impl ConnectorIoRequestSource for RequestCell {
    fn exit_waker(&self) -> std::task::Waker {
        std::task::Waker::from(Arc::clone(&self.root))
    }
    fn reserve_stream(&self) -> Result<(), ConnectorError> {
        let mut original = self.stream.lock().unwrap_or_else(|p| p.into_inner());
        let stream = original.as_mut().ok_or_else(busy)?;
        if stream.reserved {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "original stream disposition is already reserved",
            ));
        }
        stream.reserved = true;
        Ok(())
    }
    fn stream_closed(&self) {
        {
            let mut original = self.stream.lock().unwrap_or_else(|p| p.into_inner());
            let stream = original
                .as_mut()
                .expect("stream close outside original poll");
            assert!(
                stream.future.is_none(),
                "normal close cannot replace cleanup F"
            );
            stream.reserved = false;
        }
        self.root.wake();
    }
    fn install_stream_cleanup_in(
        &self,
        source: &mut Option<ConnectorIoCleanupFuture>,
    ) -> Result<(), ConnectorError> {
        let mut original = self.stream.lock().unwrap_or_else(|p| p.into_inner());
        let stream = original.as_mut().ok_or_else(busy)?;
        if !stream.reserved || stream.future.is_some() || source.is_none() {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "original cleanup destination is occupied",
            ));
        }
        stream.future = source.take();
        Ok(())
    }
    fn record_cleanup_failure(
        &self,
        cause: Box<dyn Any + Send>,
    ) -> Result<(), Box<dyn Any + Send>> {
        let mut slot = self.cleanup_error.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_some() {
            return Err(cause);
        }
        *slot = Some(cause);
        Ok(())
    }
    fn stream_custody_lost(&self) {
        // A lost unique disposition is failclosed. Do not callback while unwinding.
        if let Some(stream) = self
            .stream
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
        {
            stream.custody_lost = true;
        }
    }
    fn attach_original_progress(
        &self,
        source: Arc<dyn ConnectorIoProgressSource>,
    ) -> Result<(), ConnectorError> {
        let old = self
            .progress
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if old
            .as_ref()
            .is_some_and(|old| !old.actual_exit_observed() && !Arc::ptr_eq(old, &source))
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "one original request already owns an acquisition source",
            ));
        }
        let retired = self
            .progress
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .replace(source);
        drop(retired);
        drop(old);
        Ok(())
    }
    fn poll_admitted(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.observer.register(cx.waker());
        let original = self.original.lock().unwrap_or_else(|p| p.into_inner());
        match original.as_ref() {
            Some(body) if body.failure.is_some() => {
                Poll::Ready(Err(error(body.failure.as_ref().unwrap())))
            }
            Some(body)
                if body.extension.is_none()
                    && body.requested.as_ref().is_none_or(|route| {
                        body.full.as_ref().is_some_and(|full| full.contains(route))
                    })
                    && (body.grant.is_some() || body.owned_admitted) =>
            {
                Poll::Ready(Ok(()))
            }
            _ => Poll::Pending,
        }
    }
    fn poll_include_dependency(
        &self,
        dependency: &SharedDependency,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        self.observer.register(cx.waker());
        let (result, changed) = {
            let mut original = self.original.lock().unwrap_or_else(|p| p.into_inner());
            match original.as_mut() {
                Some(body)
                    if body
                        .full
                        .as_ref()
                        .is_some_and(|facts| facts.contains(dependency)) =>
                {
                    (Poll::Ready(Ok(())), false)
                }
                Some(body) if body.failure.is_some() => (
                    Poll::Ready(Err(error(body.failure.as_ref().unwrap()))),
                    false,
                ),
                Some(body) => {
                    if body.extension.as_ref().is_some_and(|old| old != dependency) {
                        return Poll::Ready(Err(ConnectorError::new(
                            ConnectorErrorKind::ResourceExhausted,
                            "one original request has an unfinished atomic route extension",
                        )));
                    }
                    let changed = body.extension.is_none();
                    body.extension = Some(dependency.clone());
                    (Poll::Pending, changed)
                }
                None => (Poll::Pending, false),
            }
        };
        if changed {
            self.root.wake();
        }
        result
    }
}
/// The same original Source has observed every request/frame and last alias
/// exit. An ordinary admission refusal remains a product fact, not evidence
/// that a physical source is still running. Only this owner constructs it.
#[derive(Debug)]
pub(crate) struct MetadataIoQuiescence {
    ordinary_failure: Option<WorkError>,
}
impl MetadataIoQuiescence {
    pub(crate) fn into_ordinary_failure(self) -> Option<WorkError> {
        self.ordinary_failure
    }
}

// Keep the selected Provider and actual StateStore routes in the same initial
// Root capture. No origin is inferred from a scope, vocabulary or provider name.
pub(super) fn extend_original_dependencies(
    dependencies: &mut Vec<SharedDependency>,
    actual: &[SharedDependency],
) {
    dependencies.extend_from_slice(actual);
    dependencies.sort_unstable();
    dependencies.dedup();
}

impl MetadataIoAdmission {
    pub(crate) const fn request_metadata_bytes() -> u64 {
        std::mem::size_of::<CellBody>() as u64
    }
    pub(crate) fn new(
        root: WorkScope,
        profile: ConnectorMetadataMaintenanceIoProfile,
        source_metadata_bytes: u64,
    ) -> Result<Arc<Self>, WorkError> {
        let initial_owned_bytes = profile.initial_owned_bytes();
        let initial_dependencies = profile.initial_dependencies().to_vec();
        Self::from_original_facts(
            root,
            initial_dependencies,
            source_metadata_bytes,
            initial_owned_bytes,
        )
    }

    pub(crate) fn for_profiled_probe(
        owner: &WorkOwner,
        profile: ConnectorMetadataMaintenanceIoProfile,
        mut read_dependencies: Vec<SharedDependency>,
    ) -> Result<Arc<Self>, WorkError> {
        read_dependencies.push(SharedDependency::LocalHost);
        extend_original_dependencies(&mut read_dependencies, profile.initial_dependencies());
        Self::from_original_facts(
            owner.scope(),
            read_dependencies,
            profile.geometry().metadata_bytes().get(),
            profile.initial_owned_bytes(),
        )
    }

    /// Borrow the original Root owner and the selected Provider's actual
    /// dependencies. SDK geometry and future commit concurrency are not an
    /// authority for this metadata Source's preparation or I/O.
    pub(crate) fn for_original_source(
        owner: &WorkOwner,
        mut initial_dependencies: Vec<SharedDependency>,
    ) -> Result<Arc<Self>, WorkError> {
        // This Source actually performs local preparation and retains its
        // original metadata on this host, including for a pure Provider whose
        // external dependency set is empty. This does not invent Provider I/O.
        if !initial_dependencies.contains(&SharedDependency::LocalHost) {
            initial_dependencies.push(SharedDependency::LocalHost);
        }
        let capacity =
            novarocks_query::admitted_query_context::QueryResultCapacityBinding::from_root_owner(
                owner,
            )?;
        let configured_bytes = NonZeroU64::new(capacity.window_alias().payload_capacity_bytes())
            .ok_or(WorkError::NotReady)?;
        // Carry the original configured payload budget and fixed Body
        // responsibility declaration. Source/header/F storage remains with
        // the original per-root process backing, not another allocation quota.
        // Actual result allocations still require their original byte receipt.
        let body_bytes = Self::body_metadata_bytes()?;
        Self::from_original_facts(
            owner.scope(),
            initial_dependencies,
            body_bytes,
            configured_bytes,
        )
    }

    // Fixed loaned-Body responsibility only, shared with finite fixtures.
    // This is not the full Arc<Self> or its pointees' allocation footprint.
    // Stable inline fields remain in that same Source's per-root backing.
    fn body_metadata_bytes() -> Result<u64, WorkError> {
        u64::try_from(std::mem::size_of::<Body>()).map_err(|_| WorkError::ArithmeticOverflow)
    }

    fn from_original_facts(
        root: WorkScope,
        initial_dependencies: Vec<SharedDependency>,
        source_metadata_bytes: u64,
        initial_owned_bytes: NonZeroU64,
    ) -> Result<Arc<Self>, WorkError> {
        // Mark the original root before preparation creates any long-lived
        // claims. This observer alone grants neither D nor physical capacity.
        let domains = root.prepare_root_domains()?;
        let wake = Arc::new(MetadataWake::new());
        // One real bootstrap/local-preparation request is required by the
        // original source protocol. Later actual requests grow/reuse this Vec.
        let cells = vec![Arc::new(RequestCell::new(Arc::clone(&wake)))];
        let bound = Vec::new();
        let provider_owned_floor = initial_owned_bytes.get();
        Ok(Arc::new(Self {
            wake,
            body_returned: BodyReturn::default(),
            requests: Mutex::new(RequestIngress::default()),
            payload_retention: OnceLock::new(),
            backing_budget: OnceLock::new(),
            owned_metadata_inventory: Arc::new(ConnectorOwnedMetadataInventory::new(
                initial_owned_bytes,
            )),
            settlement: AtomicBool::new(false),
            cleanup: Mutex::new(CleanupReceipt::default()),
            original: Mutex::new(Some(Body {
                root,
                initial_dependencies,
                initial_owned_bytes,
                source_metadata_bytes,
                domains,
                bound,
                full: None,
                initial_source: None,
                payload_slot_wait: None,
                initial: None,
                payload: None,
                provider_owned_floor,
                growth: None,
                growth_ready: None,
                growth_cell: None,
                growth_route: None,
                growth_bytes: 0,
                cells,
                cursor: 0,
                started: false,
                unstarted_withdrawing: false,
                unstarted_withdrawn: false,
                first_ready: false,
                failure: None,
                changed: false,
                reobserve: false,
            })),
        }))
    }
    fn publish_payload_retention(
        target: &OnceLock<RetainedPayloadAlias>,
        payload: &RetainedPayloadGrant,
    ) -> Result<(), WorkError> {
        let alias = payload.retain_alias().map_err(|cause| match cause {
            novarocks_resource_api::RetentionPinError::Released => WorkError::Released,
            novarocks_resource_api::RetentionPinError::Conflict => WorkError::Conflict,
            novarocks_resource_api::RetentionPinError::Overflow => WorkError::ArithmeticOverflow,
        })?;
        target.set(alias).map_err(|_| WorkError::Conflict)
    }
    fn receive_cleanup_completion(&self, cell: &RequestCell) -> bool {
        if self
            .cleanup
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .rejected_drop_panic
            .is_some()
        {
            return false;
        }
        let Some(completion) = cell.take_cleanup_completion() else {
            return false;
        };
        CleanupReceipt::accept_in(&self.cleanup, completion);
        true
    }
    pub(crate) fn cleanup_failure(&self) -> Option<ConnectorError> {
        self.cleanup
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .first
            .clone()
    }
    pub(crate) fn failure(&self) -> Option<WorkError> {
        self.original
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|b| b.failure.clone())
    }
    pub(crate) fn health_failure(
        self: &Arc<Self>,
    ) -> Option<novarocks_query::api::StatementBackendHealthFailure> {
        if self
            .cleanup
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .rejected_drop_panic
            .is_some()
        {
            return Some(
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "metadata cleanup cause disposition panicked",
                    Arc::clone(self) as Arc<dyn std::error::Error + Send + Sync>,
                ),
            );
        }
        let (direct, progress) = {
            let original = self.original.lock().unwrap_or_else(|p| p.into_inner());
            let body = original.as_ref()?;
            let mut progress = Vec::with_capacity(body.cells.len());
            let mut direct = None;
            for cell in &body.cells {
                if cell.has_health_failure() {
                    direct = Some(Arc::clone(cell) as Arc<dyn std::error::Error + Send + Sync>);
                    break;
                }
                if let Some(source) = cell
                    .progress
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .as_ref()
                {
                    progress.push(Arc::clone(source));
                }
            }
            (direct, progress)
        };
        if let Some(cause) = direct {
            return Some(
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "metadata original stream exit unproven",
                    cause,
                ),
            );
        }
        for source in progress {
            if let Some(cause) = source.health_cause() {
                return Some(
                    novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                        "metadata original acquisition exit unproven",
                        cause,
                    ),
                );
            }
        }
        None
    }
    pub(crate) fn check_original_positive_owner(&self, owner: &WorkOwner) -> Result<(), WorkError> {
        let original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_ref().ok_or(WorkError::Released)?;
        if !owner.is_for_scope(&body.root) {
            return Err(WorkError::ForeignAuthority);
        }
        if !body.first_ready || body.payload.is_none() {
            return Err(WorkError::NotReady);
        }
        Ok(())
    }

    fn loan_body(&self) -> Option<Loan<'_, Body>> {
        self.try_loan_body().ok()
    }

    fn try_loan_body(&self) -> Result<Loan<'_, Body>, BodyLoanError> {
        let mut slot = self.original.lock().unwrap_or_else(|p| p.into_inner());
        let Some(body) = slot.take() else {
            return Err(
                if self.body_returned.borrowed.load(AtomicOrdering::Relaxed) {
                    BodyLoanError::Borrowed
                } else {
                    BodyLoanError::Missing
                },
            );
        };
        self.body_returned
            .borrowed
            .store(true, AtomicOrdering::Relaxed);
        Ok(Loan {
            source: &self.original,
            body: Some(body),
            on_return: Some(&self.body_returned),
        })
    }

    fn observe_body_return(&self, cx: &Context<'_>) {
        self.body_returned.wake.register(cx.waker());
        // Return may race waiter registration. Observe the slot before waking
        // and release its lock before notifying the observer.
        let available = self
            .original
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_some();
        if available {
            self.body_returned.wake.wake();
        }
    }

    /// A false result asks the caller to poll again before proceeding.
    pub(crate) fn poll_progress(
        &self,
        owner: &WorkOwner,
        cx: &mut Context<'_>,
    ) -> Result<bool, WorkError> {
        self.poll_readiness(Some(owner), cx, ProgressObservation::Business)
    }
    /// Only the same already-positive Root Source may continue after its owner
    /// moved into a stable statement/protocol receiver. Initial construction
    /// still requires that actual owner; aliases cannot enable this method.
    pub(crate) fn poll_continuing(&self, cx: &mut Context<'_>) -> Result<bool, WorkError> {
        self.poll_readiness(None, cx, ProgressObservation::Business)
    }
    /// Advance the original requests while another actual-exit observer is
    /// pending. False leaves readiness unobserved while the first grant or
    /// the original Body is pending.
    pub(crate) fn poll_actual_progress_continuing(
        &self,
        cx: &mut Context<'_>,
    ) -> Result<bool, WorkError> {
        self.poll_readiness(None, cx, ProgressObservation::ActualExit)
    }
    fn poll_readiness(
        &self,
        owner: Option<&WorkOwner>,
        cx: &mut Context<'_>,
        observation: ProgressObservation,
    ) -> Result<bool, WorkError> {
        match self.poll_with_original_owner(owner, cx, observation) {
            Poll::Ready(observed) => observed,
            Poll::Pending => Ok(false),
        }
    }

    fn poll_with_original_owner(
        &self,
        owner: Option<&WorkOwner>,
        cx: &mut Context<'_>,
        observation: ProgressObservation,
    ) -> Poll<Result<bool, WorkError>> {
        self.wake.register(cx.waker());
        let (result, cells, changed, reobserve) = {
            let mut requests = self.requests.lock().unwrap_or_else(|p| p.into_inner());
            if requests.withdrawing {
                return Poll::Ready(Err(WorkError::Released));
            }
            let mut original = match self.try_loan_body() {
                Ok(original) => original,
                Err(BodyLoanError::Borrowed) => {
                    drop(requests);
                    self.observe_body_return(cx);
                    return Poll::Pending;
                }
                Err(BodyLoanError::Missing) => return Poll::Ready(Err(WorkError::Conflict)),
            };
            let body = original.body.as_mut().unwrap();
            let reserve = body.cells.try_reserve(requests.pending.len());
            if reserve.is_ok() {
                // Move the SAME Arc; no receiving alias can keep a retired cell live.
                body.cells.append(&mut requests.pending);
            }
            // All WC, foreign polls/destructors and wakes follow this short gate.
            drop(requests);
            reserve.map_err(|_| {
                WorkError::Capacity("metadata request record allocation was refused")
            })?;
            body.changed = false;
            body.reobserve = false;
            let mut result = Self::progress(
                body,
                &self.payload_retention,
                &self.settlement,
                owner,
                cx,
                observation,
            );
            if let Err(error) = &result {
                body.failure.get_or_insert_with(|| error.clone());
                // Once physical requests exist, refusal stops new admission;
                // it never turns surviving F/body/cleanup into actual exit.
                if observation == ProgressObservation::Business && body.first_ready {
                    result = Ok(true);
                }
            }
            let cells = body.cells.to_vec();
            (result, cells, body.changed, body.reobserve)
        };
        // Restore original fields before nested credential/abort I/O can ask
        // this same paid source to extend its complete dependency union.
        let mut completed = false;
        for cell in &cells {
            let original_changed = cell.poll_original(cx);
            completed |= self.receive_cleanup_completion(cell);
            if changed || original_changed {
                cell.wake();
            }
        }
        // This is one actual completion publication, not periodic polling.
        if completed {
            self.wake.wake();
        }
        if reobserve {
            self.wake.wake();
        }
        Poll::Ready(result)
    }
    fn progress(
        body: &mut Body,
        payload_retention: &OnceLock<RetainedPayloadAlias>,
        settlement: &AtomicBool,
        owner: Option<&WorkOwner>,
        cx: &mut Context<'_>,
        observation: ProgressObservation,
    ) -> Result<bool, WorkError> {
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        if !body.started {
            let owner = owner.ok_or(WorkError::NotReady)?;
            if !owner.is_for_scope(&body.root) {
                return Err(WorkError::ForeignAuthority);
            }
            if let Some(error) = &body.failure {
                return Err(error.clone());
            }
            if body.initial.is_none() {
                if let Some(wait) = body.payload_slot_wait.as_mut() {
                    match Pin::new(wait).poll(cx) {
                        Poll::Pending => return Ok(false),
                        Poll::Ready(Ok(())) => drop(body.payload_slot_wait.take()),
                        Poll::Ready(Err(error)) => return Err(error),
                    }
                }
                if body.initial_source.is_none() {
                    body.initial_source = Some(
                        body.domains
                            .initial_payload_source(&body.root, JointLane::Custody)?,
                    );
                }
                body.bound
                    .try_reserve(body.initial_dependencies.as_slice().len())
                    .map_err(|_| {
                        WorkError::Capacity("metadata dependency record allocation was refused")
                    })?;
                let bytes = body.source_metadata_bytes;
                match body
                    .initial_source
                    .as_ref()
                    .unwrap()
                    .try_begin(
                        NonZeroU64::new(bytes).ok_or(WorkError::ArithmeticOverflow)?,
                        body.initial_owned_bytes,
                    )
                    .map_err(|failure| failure.error)?
                {
                    JointTryBegin::Started(mut proposal) => {
                        for fact in body.initial_dependencies.as_slice() {
                            proposal.push_dependency(fact)?;
                        }
                        body.initial = Some(proposal.submit().map_err(|failure| failure.error)?);
                    }
                    JointTryBegin::Full(mut wait) => {
                        match Pin::new(&mut wait).poll(cx) {
                            Poll::Pending => body.payload_slot_wait = Some(wait),
                            Poll::Ready(Ok(())) => body.reobserve = true,
                            Poll::Ready(Err(error)) => return Err(error),
                        }
                        return Ok(false);
                    }
                }
            }
            let notice = match body.initial.as_mut().unwrap().poll_install_in(
                cx,
                &body.root,
                &mut body.payload,
            ) {
                Poll::Pending => return Ok(false),
                Poll::Ready(r) => r.map_err(|e| e.error)?,
            };
            Self::publish_payload_retention(payload_retention, body.payload.as_ref().unwrap())?;
            // The positive payload is already stable in the original field.
            // Retire the completed admission's empty batch, not that payload.
            drop(body.initial.take());
            body.bound
                .extend_from_slice(body.initial_dependencies.as_slice());
            body.full = Some(body.bound.clone().into());
            body.started = true;
            loan(&body.cells[0].original)
                .ok_or(WorkError::Conflict)?
                .body
                .as_mut()
                .unwrap()
                .requested = body.bound.first().cloned();
            body.changed = true;
            notice.notify();
        }
        if body.growth.is_none() && body.growth_ready.is_none() && body.growth_cell.is_none() {
            for original in &mut body.cells {
                if !original.stream_clear() || Arc::get_mut(original).is_none() {
                    continue;
                }
                let mut cell = loan(&original.original).ok_or(WorkError::Conflict)?;
                if cell.body.as_ref().unwrap().claimed {
                    let retired = std::mem::take(cell.body.as_mut().unwrap());
                    drop(retired);
                }
            }
        }
        let mut cells = Vec::with_capacity(body.cells.len());
        for cell in &body.cells {
            cells.push(loan(&cell.original).ok_or(WorkError::Conflict)?);
        }
        if let Some(wait) = body.payload_slot_wait.as_mut() {
            match Pin::new(wait).poll(cx) {
                Poll::Pending => return Ok(body.first_ready),
                Poll::Ready(Ok(())) => {
                    drop(body.payload_slot_wait.take());
                    // The same pending route/peak and actual holder set were
                    // frozen while no paid constructor had a Q cell.
                    body.cursor = body.growth_cell.ok_or(WorkError::Conflict)?;
                }
                Poll::Ready(Err(error)) => {
                    let i = body.growth_cell.take().ok_or(WorkError::Conflict)?;
                    cells[i].body.as_mut().unwrap().failure = Some(error.clone());
                    body.failure.get_or_insert(error);
                    body.changed = true;
                    drop(body.payload_slot_wait.take());
                    body.growth_route.take();
                    body.growth_bytes = 0;
                    return Ok(body.first_ready);
                }
            }
        }
        // First finish the ONE original atomic replacement. Its active grant set
        // cannot change or be reclaimed while this exact receipt is outstanding.
        if let Some(admission) = body.growth.as_mut()
            && let Poll::Ready(result) = Pin::new(admission).poll(cx)
        {
            match result {
                Ok(ready) => body.growth_ready = Some(ready),
                Err(failure) => {
                    let i = body.growth_cell.take().unwrap();
                    cells[i].body.as_mut().unwrap().failure = Some(failure.error.clone());
                    body.failure.get_or_insert(failure.error);
                    body.changed = true;
                    body.growth.take();
                    body.growth_route.take();
                    body.growth_bytes = 0;
                }
            }
        }
        if let Some(ready) = body.growth_ready.as_mut() {
            let result = ready.install_domains_in(&body.root, body.payload.as_ref().unwrap());
            let notice = match result {
                Ok(notice) => notice,
                Err(error) => {
                    let i = body.growth_cell.take().unwrap();
                    cells[i].body.as_mut().unwrap().failure = Some(error.clone());
                    body.failure.get_or_insert(error);
                    body.changed = true;
                    let ready = body.growth_ready.take();
                    let admission = body.growth.take();
                    body.growth_route.take();
                    body.growth_bytes = 0;
                    drop(ready);
                    drop(admission);
                    return Ok(body.first_ready);
                }
            };
            if let Some(route) = body.growth_route.take() {
                body.bound.push(route);
            }
            body.full = Some(body.bound.clone().into());
            let i = body.growth_cell.take().unwrap();
            if body.growth_bytes != 0 {
                let cell = cells[i].body.as_mut().unwrap();
                cell.owned_admitted = true;
                if let Some(required) = cell.owned {
                    body.provider_owned_floor = body.provider_owned_floor.max(required.get());
                }
            }
            for cell in &mut cells {
                let cell = cell.body.as_mut().unwrap();
                if cell.grant.is_some() || cell.owned_admitted {
                    cell.full = body.full.clone();
                    if cell.extension.as_ref().is_some_and(|route| {
                        body.full.as_ref().is_some_and(|full| full.contains(route))
                    }) {
                        cell.extension = None;
                    }
                }
            }
            body.growth.take();
            body.growth_ready.take();
            body.growth_bytes = 0;
            body.changed = true;
            notice.notify();
        }
        if body.growth.is_some() {
            return Ok(body.first_ready);
        }
        if let Some(i) = body.growth_cell {
            // A wait may have observed Free during its very first poll. Keep
            // that exact original pending intent first on the next turn too.
            body.cursor = i;
        }
        for offset in 0..cells.len() {
            let i = (body.cursor + offset) % cells.len();
            let cell = cells[i].body.as_ref().unwrap();
            if cell.failure.is_some() {
                continue;
            }
            let requested = cell.extension.as_ref().or(cell.requested.as_ref()).cloned();
            let route = requested
                .as_ref()
                .filter(|r| !body.bound.contains(r))
                .cloned();
            // A required peak reuses the same Root envelope; it is not a
            // cumulative debit for each temporary plan that has already exited.
            let required = cell
                .owned
                .filter(|_| !cell.owned_admitted)
                .map_or(0, NonZeroU64::get);
            let capacity = body
                .payload
                .as_ref()
                .unwrap()
                .capacity_bytes()
                .map_err(|_| WorkError::Conflict)?;
            let bytes = required.saturating_sub(capacity);
            if required != 0 {
                tracing::debug!(
                    requested_total = required,
                    paid_payload = capacity,
                    positive_growth = bytes,
                    "Original metadata payload invoice observed"
                );
            }
            if required != 0 && bytes == 0 {
                body.provider_owned_floor = body.provider_owned_floor.max(required);
                let cell = cells[i].body.as_mut().unwrap();
                cell.owned_admitted = true;
                cell.full = body.full.clone();
                if cell.extension.as_ref().is_some_and(|route| {
                    body.full.as_ref().is_some_and(|full| full.contains(route))
                }) {
                    cell.extension = None;
                }
                body.changed = true;
            }
            if route.is_some() || bytes != 0 {
                if route.is_some() {
                    body.bound.try_reserve(1).map_err(|_| {
                        WorkError::Capacity("metadata dependency record allocation was refused")
                    })?;
                }
                // Undelivered all-New actions have not started physical I/O.
                // Withdraw them before rekeying the same control source; after
                // install they seek a fresh finite intent from its new fence.
                for source in &mut cells {
                    let source = source.body.as_mut().unwrap();
                    if source.grant.is_none() {
                        drop(source.admission.take());
                        drop(source.slot_wait.take());
                        drop(source.source.take());
                    }
                }
                let lane = if settlement.load(AtomicOrdering::Acquire) {
                    JointLane::Settlement
                } else {
                    JointLane::Foreground
                };
                let construction = (|| {
                    let source = body
                        .payload
                        .as_ref()
                        .unwrap()
                        .root_domain_source(&body.root, lane)?;
                    match source.try_begin(bytes)? {
                        JointTryBegin::Started(mut proposal) => {
                            if let Some(route) = route.as_ref() {
                                proposal.push_dependency(route)?;
                            }
                            proposal.end_change()?;
                            proposal
                                .submit()
                                .map(JointTryBegin::Started)
                                .map_err(|failure| failure.error)
                        }
                        JointTryBegin::Full(wait) => Ok(JointTryBegin::Full(wait)),
                    }
                })();
                match construction {
                    Ok(JointTryBegin::Started(proposal)) => {
                        body.growth = Some(proposal);
                        body.growth_cell = Some(i);
                        body.growth_route = route;
                        body.growth_bytes = bytes;
                        body.reobserve = true;
                    }
                    Ok(JointTryBegin::Full(mut wait)) => {
                        // Full has no paid Q intent. Keep the same original
                        // positive holders and route/peak until real reobserve.
                        body.growth_cell = Some(i);
                        body.growth_route = route;
                        body.growth_bytes = bytes;
                        match Pin::new(&mut wait).poll(cx) {
                            Poll::Pending => body.payload_slot_wait = Some(wait),
                            Poll::Ready(Ok(())) => body.reobserve = true,
                            Poll::Ready(Err(error)) => {
                                cells[i].body.as_mut().unwrap().failure = Some(error.clone());
                                body.failure.get_or_insert(error);
                                body.changed = true;
                                body.growth_cell.take();
                                body.growth_route.take();
                                body.growth_bytes = 0;
                            }
                        }
                    }
                    Err(error) => {
                        cells[i].body.as_mut().unwrap().failure = Some(error.clone());
                        body.failure.get_or_insert(error);
                        body.changed = true;
                        body.growth_cell.take();
                        body.growth_route.take();
                        body.growth_bytes = 0;
                    }
                }
                break;
            }
            let cell = cells[i].body.as_mut().unwrap();
            if requested.is_none() || cell.owned.is_some() || cell.grant.is_some() {
                continue;
            }
            if body.failure.is_some() && !settlement.load(AtomicOrdering::Acquire) {
                cell.failure = body.failure.clone();
                body.changed = true;
                continue;
            }
            if cell.admission.is_none() {
                let lane = if settlement.load(AtomicOrdering::Acquire) {
                    JointLane::Settlement
                } else {
                    JointLane::Foreground
                };
                if let Some(wait) = cell.slot_wait.as_mut() {
                    match Pin::new(wait).poll(cx) {
                        Poll::Pending => continue,
                        Poll::Ready(Ok(())) => {
                            drop(cell.slot_wait.take());
                        }
                        Poll::Ready(Err(error)) => {
                            cell.failure = Some(error.clone());
                            body.failure.get_or_insert(error);
                            body.changed = true;
                            drop(cell.slot_wait.take());
                            continue;
                        }
                    }
                }
                if cell.source.is_none() {
                    // Capture from the original positive Root payload. The
                    // exact original Root/epoch/full D/lane are authenticated
                    // both here and by the original joint proof at dispatch.
                    match body
                        .payload
                        .as_ref()
                        .ok_or(WorkError::NotReady)?
                        .async_continuation_source(&body.root, lane)
                    {
                        Ok(source) => cell.source = Some(source),
                        Err(error) => {
                            cell.failure = Some(error.clone());
                            body.failure.get_or_insert(error);
                            body.changed = true;
                            continue;
                        }
                    }
                }
                // Full means only the original fixed proposal inventory is
                // temporarily occupied. Keep this exact captured source and
                // request, and keep receiving other cells' original replies.
                match cell.source.as_ref().unwrap().try_begin(
                    NonZeroU64::new(Self::request_metadata_bytes()).unwrap(),
                    NonZeroU64::new(1).unwrap(),
                ) {
                    Ok(JointTryBegin::Started(admission)) => cell.admission = Some(admission),
                    Ok(JointTryBegin::Full(mut wait)) => {
                        // Register the actual release observer before leaving
                        // this turn; an unpolled wait would have no wake source.
                        match Pin::new(&mut wait).poll(cx) {
                            Poll::Pending => cell.slot_wait = Some(wait),
                            Poll::Ready(Ok(())) => {
                                // A real Free cut raced the initial Full fact.
                                // Reobserve once, never repoll a completed wait.
                                body.reobserve = true;
                            }
                            Poll::Ready(Err(error)) => {
                                cell.failure = Some(error.clone());
                                body.failure.get_or_insert(error);
                                body.changed = true;
                            }
                        }
                        continue;
                    }
                    Err(failure) => {
                        cell.failure = Some(failure.error.clone());
                        body.failure.get_or_insert(failure.error);
                        body.changed = true;
                        continue;
                    }
                }
            }
            match cell
                .admission
                .as_mut()
                .unwrap()
                .poll_install_in(cx, &mut cell.grant)
            {
                Poll::Pending => {}
                Poll::Ready(Ok(())) => {
                    cell.full = body.full.clone();
                    body.changed = true;
                }
                Poll::Ready(Err(failure)) => {
                    cell.failure = Some(failure.error.clone());
                    body.failure.get_or_insert(failure.error);
                    body.changed = true;
                }
            }
        }
        body.cursor = (body.cursor + 1) % body.cells.len();
        body.first_ready |= cells[0].body.as_ref().unwrap().grant.is_some();
        // These refusals were received into the same cells above. They are
        // business observations, not structural failures of this progress turn.
        // Actual-exit consumers still inspect every admission, stream and alias.
        if observation == ProgressObservation::Business
            && !body.first_ready
            && let Some(error) = &body.failure
        {
            return Err(error.clone());
        }
        Ok(body.first_ready)
    }
    /// Borrow the same positive Root payload; no computation position is retained.
    pub(crate) fn root_capacity(&self) -> Result<QueryResultCapacityBinding, WorkError> {
        let loan = self.loan_body().ok_or(WorkError::Conflict)?;
        Self::capacity_from_body(loan.body.as_ref().ok_or(WorkError::NotReady)?)
    }

    fn poll_metadata_budget(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ResultWindowAlias, WorkError>> {
        let loan = match self.try_loan_body() {
            Ok(loan) => loan,
            Err(BodyLoanError::Borrowed) => {
                self.observe_body_return(cx);
                return Poll::Pending;
            }
            Err(BodyLoanError::Missing) => return Poll::Ready(Err(WorkError::Released)),
        };
        let body = loan.body.as_ref().ok_or(WorkError::Released)?;
        let payload = body.payload.as_ref().ok_or(WorkError::NotReady)?;
        Poll::Ready(ResultWindowAlias::from_internal_payload(
            &body.root, &body.root, payload,
        ))
    }

    fn capacity_from_body(body: &Body) -> Result<QueryResultCapacityBinding, WorkError> {
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        QueryResultCapacityBinding::from_internal_payload(
            &body.root,
            &body.root,
            body.payload.as_ref().ok_or(WorkError::NotReady)?,
        )
    }

    /// Prepare a split using one positive Root observation. A progress turn
    /// may temporarily hold its body while the attempt is opening a source.
    pub(crate) fn poll_split_preparation_scope(
        &self,
        context: &ConnectorRequestContext,
        cx: &mut Context<'_>,
    ) -> Poll<
        Result<
            (QueryResultCapacityBinding, ConnectorOriginalResultScope),
            OriginalResultCheckError,
        >,
    > {
        let admission =
            |error| OriginalResultCheckError::new(OriginalResultCheckClass::Admission, error);
        let capacity = {
            let loan = match self.try_loan_body() {
                Ok(loan) => loan,
                Err(BodyLoanError::Borrowed) => {
                    self.observe_body_return(cx);
                    return Poll::Pending;
                }
                Err(BodyLoanError::Missing) => {
                    return Poll::Ready(Err(admission(WorkError::Conflict)));
                }
            };
            Self::capacity_from_body(
                loan.body
                    .as_ref()
                    .ok_or_else(|| admission(WorkError::NotReady))?,
            )
            .map_err(admission)?
        };
        let original = super::rewrite_capture::scope_from_positive_capacity(
            capacity.try_clone().map_err(admission)?,
            context,
        )?;
        Poll::Ready(Ok((capacity, original)))
    }

    /// Borrow the same positive metadata Root and original operation control.
    /// This does not create an owner, budget, or computation permission.
    pub(crate) fn original_result_scope(
        &self,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        novarocks_connector_api::connector::ConnectorOriginalResultScope,
        novarocks_connector_api::connector::OriginalResultCheckError,
    > {
        super::rewrite_capture::borrow_positive_capture(self, context)
    }

    /// Capture only from the same already-positive Root after its original
    /// Provider journal recorded an existing publication obligation.
    pub(crate) fn metadata_cpu_continuation_source(
        &self,
        factory: &novarocks_workload_control::joint_admission::InternalCpuFactoryBinding,
        root: &WorkScope,
    ) -> Result<novarocks_workload_control::joint_admission::InternalCpuActionSource, WorkError>
    {
        let original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_ref().ok_or(WorkError::NotReady)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        if !body.first_ready || !self.settlement.load(AtomicOrdering::Acquire) {
            return Err(WorkError::NotReady);
        }
        let payload = body.payload.as_ref().ok_or(WorkError::NotReady)?;
        factory.provider_metadata_continuation_source(payload, root)
    }

    pub(crate) fn check_existing_metadata_obligation_context(
        self: &Arc<Self>,
        root: &WorkScope,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<(), WorkError> {
        let original: Arc<dyn ConnectorIoAdmissionPort> = self.clone();
        if !context
            .io_admission()
            .is_some_and(|selected| std::sync::Weak::ptr_eq(selected, &Arc::downgrade(&original)))
        {
            return Err(WorkError::Conflict);
        }
        self.check_existing_metadata_obligation(root)
    }

    /// Borrow only the already registered obligation's own finite control.
    /// This neither proves Applied nor retains a new payload or Root owner.
    pub(crate) fn existing_metadata_obligation(
        self: &Arc<Self>,
        root: &WorkScope,
        context: &novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<ExistingMetadataObligation, novarocks_failure_types::SharedFailureCause> {
        ExistingMetadataObligation::capture(self, root, context)
    }

    pub(crate) fn check_existing_metadata_obligation(
        &self,
        root: &WorkScope,
    ) -> Result<(), WorkError> {
        let original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_ref().ok_or(WorkError::NotReady)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        if !body.first_ready || !self.settlement.load(AtomicOrdering::Acquire) {
            return Err(WorkError::NotReady);
        }
        body.payload
            .as_ref()
            .ok_or(WorkError::NotReady)?
            .async_continuation_source(root, JointLane::Settlement)
            .map(drop)
    }

    /// The caller has retired the failed computation's original producer,
    /// output and aliases. Keep every actually admitted Provider peak, and
    /// subtract at most that computation's formation increment. No domain or
    /// unreceived production responsibility is released here.
    pub(crate) fn retire_unaccepted_formation_in(
        &self,
        formation: &mut Option<u64>,
    ) -> Result<Option<novarocks_workload_control::WorkloadProgressNotification>, WorkError> {
        let Some(bytes) = *formation else {
            return Ok(None);
        };
        let requests = self.requests.lock().unwrap_or_else(|p| p.into_inner());
        if !requests.pending.is_empty() {
            return Err(WorkError::NotReady);
        }
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        // Later requests remain ungranted and observe the later capacity.
        drop(requests);
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        if body.growth.is_some()
            || body.growth_ready.is_some()
            || body.growth_cell.is_some()
            || body.payload_slot_wait.is_some()
            || body
                .cells
                .iter()
                .any(|cell| !cell.stream_clear() || Arc::strong_count(cell) != 1)
        {
            return Err(WorkError::NotReady);
        }
        let payload = body.payload.as_ref().ok_or(WorkError::NotReady)?;
        let current = payload.capacity_bytes().map_err(|_| WorkError::Released)?;
        let floor = current
            .checked_sub(bytes)
            .ok_or(WorkError::Conflict)?
            .max(body.provider_owned_floor);
        let floor = NonZeroU64::new(floor).ok_or(WorkError::Conflict)?;
        let notice = payload.retire_unused_to(floor)?;
        // Stable disposition precedes any foreign notification. Re-poll and
        // notification panic cannot subtract the original increment twice.
        *formation = None;
        Ok(Some(notice))
    }

    /// Borrow the original Root payload without exposing its raw claim or
    /// creating another budget. The caller owns the original direct stage.
    pub(crate) fn root_stage_source(
        &self,
        stage: &WorkOwner,
    ) -> Result<novarocks_workload_control::joint_admission::RootStageSource, WorkError> {
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        body.payload
            .as_ref()
            .ok_or(WorkError::NotReady)?
            .root_stage_source(&body.root, stage)
    }

    pub(crate) fn install_stage_in(
        &self,
        ready: &mut novarocks_workload_control::joint_admission::RootStageReady,
        stage: &WorkOwner,
        target: &mut Option<novarocks_workload_control::joint_admission::InternalComputationGrant>,
    ) -> Result<novarocks_workload_control::WorkloadProgressNotification, WorkError> {
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        ready.install_in(
            &body.root,
            body.payload.as_ref().ok_or(WorkError::NotReady)?,
            stage,
            target,
        )
    }

    pub(crate) fn stage_capacity(
        &self,
        stage: &WorkOwner,
        compute: &novarocks_workload_control::joint_admission::InternalComputationGrant,
    ) -> Result<novarocks_query::admitted_query_context::QueryResultCapacityBinding, WorkError>
    {
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        novarocks_query::admitted_query_context::QueryResultCapacityBinding::from_internal_computation(
            &body.root, stage, body.payload.as_ref().ok_or(WorkError::NotReady)?, compute)
    }

    pub(crate) fn install_internal_read_stage_capacity_in(
        &self,
        stage: &WorkOwner,
        compute: &mut Option<novarocks_workload_control::joint_admission::InternalComputationGrant>,
        target: &mut Option<novarocks_query::admitted_query_context::QueryResultCapacityBinding>,
    ) -> Result<(), WorkError> {
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        novarocks_query::admitted_query_context::QueryResultCapacityBinding::from_owned_internal_computation_in(
            &body.root, stage, body.payload.as_ref().ok_or(WorkError::NotReady)?, compute, target,
        )
    }

    pub(crate) fn install_client_stage_capacity_in(
        &self,
        window: &novarocks_workload_control::ResultWindowAlias,
        stage: &WorkOwner,
        compute: &mut Option<novarocks_workload_control::joint_admission::InternalComputationGrant>,
        target: &mut Option<novarocks_query::admitted_query_context::QueryResultCapacityBinding>,
    ) -> Result<(), WorkError> {
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(WorkError::Released);
        }
        novarocks_query::admitted_query_context::QueryResultCapacityBinding::from_owned_client_computation_in(
            &body.root, stage, window, body.payload.as_ref().ok_or(WorkError::NotReady)?, compute, target,
        )
    }
    pub(crate) fn poll_quiescent(
        &self,
        owner: &WorkOwner,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), WorkError>> {
        self.poll_quiescent_with_owner(Some(owner), cx)
    }
    pub(crate) fn poll_quiescent_continuing(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), WorkError>> {
        self.poll_quiescent_with_owner(None, cx)
    }
    /// Withdraw only a never-installed original bootstrap, preserving refusal facts.
    pub(crate) fn withdraw_unstarted_in(&self) -> Result<Option<MetadataIoQuiescence>, WorkError> {
        let retired = {
            let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
            let body = original.body.as_mut().ok_or(WorkError::Released)?;
            if body.started {
                return Ok(None);
            }
            if body.unstarted_withdrawing {
                return Err(WorkError::Conflict);
            }
            if body.unstarted_withdrawn {
                return Ok(Some(MetadataIoQuiescence {
                    ordinary_failure: body.failure.clone(),
                }));
            }
            // A positive payload may already be installed before `started`
            // is published. Never treat that intermediate cut as unstarted.
            if body.payload.is_some()
                || body.first_ready
                || body.growth.is_some()
                || body.growth_ready.is_some()
                || body.growth_cell.is_some()
            {
                return Err(WorkError::Conflict);
            }
            for cell in body.cells.iter() {
                if Arc::strong_count(cell) != 1
                    || !cell.stream_clear()
                    || cell
                        .progress
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .is_some()
                    || cell.has_health_failure()
                {
                    return Err(WorkError::Conflict);
                }
                let state = cell.original.lock().unwrap_or_else(|p| p.into_inner());
                let state = state.as_ref().ok_or(WorkError::Conflict)?;
                if state.requested.is_some()
                    || state.owned.is_some()
                    || state.owned_admitted
                    || state.claimed
                    || state.source.is_some()
                    || state.slot_wait.is_some()
                    || state.admission.is_some()
                    || state.grant.is_some()
                    || state.extension.is_some()
                {
                    return Err(WorkError::Conflict);
                }
            }
            let mut requests = self.requests.lock().unwrap_or_else(|p| p.into_inner());
            requests.withdrawing = true;
            // Pending cells have never entered progress and own no grant or F.
            // Only the first refusal is an event; observing it again is quiet.
            let live = requests
                .pending
                .iter()
                .any(|cell| Arc::strong_count(cell) != 1);
            let mut wake = Vec::new();
            for cell in &requests.pending {
                let mut state = cell.original.lock().unwrap_or_else(|p| p.into_inner());
                let state = state.as_mut().expect("pending original request");
                if state.failure.is_none() {
                    state.failure = Some(WorkError::Released);
                    if live {
                        wake.push(Arc::clone(cell));
                    }
                }
            }
            if live {
                drop(requests);
                drop(original);
                for cell in wake {
                    cell.wake();
                }
                return Ok(None);
            }
            // No caller alias remains, so there is nobody to notify. Its
            // original cell still drops with retired originals outside locks.
            body.unstarted_withdrawing = true;
            (
                body.initial.take(),
                body.initial_source.take(),
                body.payload_slot_wait.take(),
                std::mem::take(&mut requests.pending),
            )
        };
        // Return the Body before any WC callback/Drop. If this unwinds, the
        // original Statement Source keeps its raw cause and whole Action;
        // `withdrawing` remains poisoned rather than reporting false exit.
        drop(retired);
        let mut original = self.loan_body().ok_or(WorkError::Conflict)?;
        let body = original.body.as_mut().ok_or(WorkError::Released)?;
        if body.started || !body.unstarted_withdrawing || body.payload.is_some() {
            return Err(WorkError::Conflict);
        }
        body.unstarted_withdrawing = false;
        body.unstarted_withdrawn = true;
        Ok(Some(MetadataIoQuiescence {
            ordinary_failure: body.failure.clone(),
        }))
    }

    /// A migrated residual consumes actual exit separately from the original
    /// business refusal. Raw health and structural custody failures still
    /// refuse retirement; absence of a health flag is never an exit receipt.
    pub(crate) fn poll_actual_quiescent_continuing(
        self: &Arc<Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<MetadataIoQuiescence, novarocks_query::api::StatementBackendHealthFailure>>
    {
        if let Some(failure) = self.health_failure() {
            return Poll::Ready(Err(failure));
        }
        let observed = self.poll_quiescence_with_owner(None, cx, ProgressObservation::ActualExit);
        // Progress may just have observed the original stream poll/Drop panic.
        // Preserve that same Source/cause even when the normal exit is Pending.
        if let Some(failure) = self.health_failure() {
            return Poll::Ready(Err(failure));
        }
        observed.map(|result| {
            result.map_err(|error| {
                novarocks_query::api::StatementBackendHealthFailure::actual_exit_unproven(
                    "metadata original quiescence could not be established",
                    Arc::new(error),
                )
            })
        })
    }
    fn poll_quiescent_with_owner(
        &self,
        owner: Option<&WorkOwner>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), WorkError>> {
        // Keep the original business-error contract for unmigrated callers.
        self.poll_quiescence_with_owner(owner, cx, ProgressObservation::Business)
            .map(|result| result.and_then(|observed| observed.ordinary_failure.map_or(Ok(()), Err)))
    }
    fn poll_quiescence_with_owner(
        &self,
        owner: Option<&WorkOwner>,
        cx: &mut Context<'_>,
        observation: ProgressObservation,
    ) -> Poll<Result<MetadataIoQuiescence, WorkError>> {
        // Register before observing withdrawal/alias readiness so an actual
        // request exit reaches this current Source rather than an old poller.
        self.wake.register(cx.waker());
        let withdrawing = self
            .requests
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .withdrawing;
        if withdrawing {
            // Revisit only the already accepted original withdrawal. A live
            // rejected caller is not bootstrap permission or actual exit.
            return match self.withdraw_unstarted_in()? {
                Some(observed) => Poll::Ready(Ok(observed)),
                None => Poll::Pending,
            };
        }
        std::task::ready!(self.poll_with_original_owner(owner, cx, observation))?;
        let mut original = match self.try_loan_body() {
            Ok(original) => original,
            Err(BodyLoanError::Borrowed) => {
                self.observe_body_return(cx);
                return Poll::Pending;
            }
            Err(BodyLoanError::Missing) => return Poll::Ready(Err(WorkError::Conflict)),
        };
        let body = original.body.as_mut().unwrap();
        if body.growth.is_some()
            || body.growth_ready.is_some()
            || body.growth_cell.is_some()
            || body.payload_slot_wait.is_some()
        {
            return Poll::Pending;
        }
        // Foreign progress observations run before the receiving gate.
        for original in &mut body.cells {
            if !original.stream_clear() || Arc::get_mut(original).is_none() {
                return Poll::Pending;
            }
        }
        let requests = self.requests.lock().unwrap_or_else(|p| p.into_inner());
        if !requests.pending.is_empty() {
            return Poll::Pending;
        }
        let mut retired = Vec::new();
        retired.try_reserve(body.cells.len()).map_err(|_| {
            WorkError::Capacity("metadata retirement record allocation was refused")
        })?;
        // The empty receiving frontier and these original dispositions form
        // one cut. A later phase can still register a new necessary request.
        for original in &mut body.cells {
            let Some(mut cell) = loan(&original.original) else {
                drop(requests);
                drop(retired);
                return Poll::Ready(Err(WorkError::Conflict));
            };
            retired.push(std::mem::take(cell.body.as_mut().unwrap()));
        }
        drop(requests);
        drop(retired);
        Poll::Ready(Ok(MetadataIoQuiescence {
            ordinary_failure: body.failure.clone(),
        }))
    }
    fn request_in(
        &self,
        dependency: Option<SharedDependency>,
        owned: Option<NonZeroU64>,
    ) -> Result<ConnectorIoRequest, ConnectorError> {
        if self
            .cleanup
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .rejected_drop_panic
            .is_some()
        {
            return Err(ConnectorError::new(
                ConnectorErrorKind::Internal,
                "metadata cleanup source disposition is unproven",
            ));
        }
        let mut requests = self.requests.lock().unwrap_or_else(|p| p.into_inner());
        if requests.withdrawing {
            return Err(error(&WorkError::Released));
        }
        let source = if requests.pending.is_empty() {
            self.loan_body()
        } else {
            None
        };
        let Some(mut source) = source else {
            requests.pending.try_reserve(1).map_err(|_| {
                ConnectorError::new(
                    ConnectorErrorKind::ResourceExhausted,
                    "metadata request record allocation was refused",
                )
            })?;
            let cell = Arc::new(RequestCell::new(Arc::clone(&self.wake)));
            {
                let mut original = cell.original.lock().unwrap_or_else(|p| p.into_inner());
                let state = original.as_mut().expect("new pending original request");
                state.requested = dependency;
                state.owned = owned;
                state.claimed = true;
            }
            let caller = Arc::clone(&cell) as Arc<dyn ConnectorIoRequestSource>;
            requests.pending.push(cell);
            drop(requests);
            // The exit-waker getter is foreign code. Receiving owns the cell
            // before construction, with no gate or Cell mutex held here.
            let request = ConnectorIoRequest::from_original(caller);
            self.wake.wake();
            return Ok(request);
        };
        drop(requests);
        #[cfg(test)]
        original_governor_tests::pause_borrowed_request();
        let body = source.body.as_mut().unwrap();
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(error(&WorkError::Released));
        }
        if !self.settlement.load(AtomicOrdering::Acquire)
            && let Some(failure) = &body.failure
        {
            return Err(error(failure));
        }
        for (index, cell) in body.cells.iter_mut().enumerate() {
            // Keep the original bootstrap request intact until its own first
            // readiness cut; an early new route must not overwrite that fact.
            if index == 0 && !body.first_ready {
                continue;
            }
            // The original route/peak request cannot be overwritten while its
            // constructor awaits Q, even if its borrowing caller has exited.
            if body.growth_cell == Some(index) {
                continue;
            }
            if !cell.stream_clear() || Arc::get_mut(cell).is_none() {
                continue;
            }
            let mut original = cell.original.lock().unwrap_or_else(|p| p.into_inner());
            let state = original.as_mut().ok_or_else(busy)?;
            if owned.is_some() && !state.claimed && state.grant.is_some() {
                continue;
            }
            // An outstanding batch freezes its exact original physical rows.
            // Their completed request cell becomes reusable after that batch.
            if state.claimed
                && state.grant.is_some()
                && (body.growth.is_some()
                    || body.growth_ready.is_some()
                    || body.growth_cell.is_some())
            {
                continue;
            }
            let retired = if state.claimed {
                Some(std::mem::take(state))
            } else {
                None
            };
            state.requested = dependency.clone();
            state.owned = owned;
            state.claimed = true;
            if let Some(dependency) = dependency.as_ref()
                && state.grant.is_some()
                && !state.full.as_ref().is_some_and(|f| f.contains(dependency))
            {
                state.extension = Some(dependency.clone());
            }
            let caller = Arc::clone(cell) as Arc<dyn ConnectorIoRequestSource>;
            drop(original);
            drop(source);
            drop(retired);
            let request = ConnectorIoRequest::from_original(caller);
            self.wake.wake();
            return Ok(request);
        }
        body.cells.try_reserve(1).map_err(|_| {
            ConnectorError::new(
                ConnectorErrorKind::ResourceExhausted,
                "metadata request record allocation was refused",
            )
        })?;
        let cell = Arc::new(RequestCell::new(Arc::clone(&self.wake)));
        {
            let mut original = cell.original.lock().unwrap_or_else(|p| p.into_inner());
            let state = original.as_mut().expect("new original request cell");
            state.requested = dependency;
            state.owned = owned;
            state.claimed = true;
        }
        let caller = Arc::clone(&cell) as Arc<dyn ConnectorIoRequestSource>;
        body.cells.push(cell);
        drop(source);
        let request = ConnectorIoRequest::from_original(caller);
        self.wake.wake();
        Ok(request)
    }
}
impl ConnectorIoAdmissionPort for MetadataIoAdmission {
    fn configure_read_source(
        &self,
        profile: &ConnectorMetadataMaintenanceIoProfile,
    ) -> Result<(), ConnectorError> {
        let mut original = self.loan_body().ok_or_else(busy)?;
        let body = original.body.as_mut().expect("same original source loan");
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Err(error(&WorkError::Released));
        }
        // Configuration describes the real Provider source. It grants no I/O:
        // request/poll_admitted still install each exact selected dependency
        // into this same Root before a Provider can start that request.
        let _ = profile;
        if !self.settlement.load(AtomicOrdering::Acquire) {
            body.root.check().map_err(|failure| error(&failure))?;
            if let Some(failure) = &body.failure {
                return Err(error(failure));
            }
        }
        Ok(())
    }
    fn poll_read_source_ready(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        self.wake.register(cx.waker());
        let original = self.original.lock().unwrap_or_else(|p| p.into_inner());
        let Some(body) = original.as_ref() else {
            return Poll::Pending;
        };
        if let Some(failure) = &body.failure {
            return Poll::Ready(Err(error(failure)));
        }
        if body.unstarted_withdrawing || body.unstarted_withdrawn {
            return Poll::Ready(Err(error(&WorkError::Released)));
        }
        if body.first_ready {
            Poll::Ready(Ok(()))
        } else {
            Poll::Pending
        }
    }

    fn request(&self, dependency: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError> {
        self.request_in(Some(dependency), None)
    }
    fn request_owned(&self, additional: NonZeroU64) -> Result<ConnectorIoRequest, ConnectorError> {
        self.request_in(None, Some(additional))
    }
    fn owned_metadata_inventory(
        &self,
    ) -> Result<Option<Arc<ConnectorOwnedMetadataInventory>>, ConnectorError> {
        Ok(Some(Arc::clone(&self.owned_metadata_inventory)))
    }
    fn poll_metadata_backing_ready(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        if self.backing_budget.get().is_none() {
            let window =
                std::task::ready!(self.poll_metadata_budget(cx)).map_err(metadata_source_error)?;
            let _ = self.backing_budget.set(window);
        }
        Poll::Ready(Ok(()))
    }
    fn reserve_metadata_backing(
        &self,
        bytes: u64,
    ) -> Result<Box<dyn ConnectorMetadataBacking>, ConnectorError> {
        let window = self
            .backing_budget
            .get()
            .ok_or_else(|| metadata_source_error(WorkError::NotReady))?;
        let root = window.root_scope();
        root.check().map_err(metadata_source_error)?;
        let bytes = window
            .reserve_payload_bytes(bytes)
            .map_err(metadata_source_error)?;
        Ok(Box::new(MetadataBacking {
            bytes,
            root: root.clone(),
        }))
    }
    fn publication_obligation_started(&self) {
        self.settlement.store(true, AtomicOrdering::Release);
        self.wake.wake();
    }
    fn retain_payload(&self) -> Result<ConnectorPayloadRetentionGuard, ConnectorError> {
        let installed = self.payload_retention.get().ok_or_else(|| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                "original metadata payload is not installed",
            )
        })?;
        let alias = installed.try_clone().map_err(|cause| {
            ConnectorError::new(
                ConnectorErrorKind::Internal,
                format!("original metadata payload retention refused: {cause}"),
            )
        })?;
        Ok(ConnectorPayloadRetentionGuard::from_existing_lease(
            alias.into_retention(),
        ))
    }
}

impl std::fmt::Debug for MetadataIoAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OriginalMetadataIoSource")
    }
}
impl std::fmt::Display for MetadataIoAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original metadata cleanup cause disposition failed")
    }
}
impl std::error::Error for MetadataIoAdmission {}

#[cfg(test)]
#[path = "io_admission/cleanup_tests.rs"]
pub(super) mod cleanup_tests;

#[cfg(test)]
pub(crate) mod fixtures;

#[cfg(test)]
mod pending_tests;

#[cfg(test)]
mod original_governor_tests {
    use super::fixtures::{drive_original, original_governor};
    use super::*;
    use novarocks_connector_api::connector::ConnectorIoPermit;
    use novarocks_workload_control::ResultCapacityConfig;
    use std::{
        num::NonZeroUsize,
        sync::atomic::{AtomicUsize, Ordering},
        task::{Wake, Waker},
    };

    thread_local! {
        static PAUSE_BORROWED_REQUEST: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
            const { std::cell::RefCell::new(None) };
    }

    pub(super) fn pause_borrowed_request() {
        let pause = PAUSE_BORROWED_REQUEST.with(|cell| cell.borrow_mut().take());
        if let Some(pause) = pause {
            pause();
        }
    }

    #[test]
    fn metadata_observers_wait_for_a_live_request_body_loan() {
        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut bootstrap = Ok(false);
        for _ in 0..256 {
            bootstrap = source.poll_progress(&root.owner, &mut cx);
            if bootstrap != Ok(false) {
                break;
            }
            drive_original(&mut driver);
        }

        let (during_loan, request) = std::thread::scope(|threads| {
            let (borrowed, observe_loan) = std::sync::mpsc::sync_channel(0);
            let (resume, wait_to_resume) = std::sync::mpsc::sync_channel(0);
            let request_source = Arc::clone(&source);
            let request_worker = threads.spawn(move || {
                PAUSE_BORROWED_REQUEST.with(|cell| {
                    *cell.borrow_mut() = Some(Box::new(move || {
                        if borrowed.send(()).is_ok() {
                            let _ = wait_to_resume.recv();
                        }
                    }));
                });
                request_source.request(SharedDependency::LocalHost)
            });
            let observed = if observe_loan.recv().is_ok() {
                let business = source.poll_progress(&root.owner, &mut cx);
                let exit_progress = source.poll_actual_progress_continuing(&mut cx);
                let exit_pending = source
                    .poll_actual_quiescent_continuing(&mut cx)
                    .is_pending();
                let _ = resume.send(());
                Some((business, exit_progress, exit_pending))
            } else {
                None
            };
            (observed, request_worker.join())
        });

        let mut permit = None;
        let mut admitted = None;
        if let Ok(Ok(request)) = &request {
            for _ in 0..256 {
                if let Poll::Ready(result) = request.poll_admitted_in(&mut permit, &mut cx) {
                    admitted = Some(result);
                    break;
                }
                drive_original(&mut driver);
                let _ = source.poll_actual_progress_continuing(&mut cx);
            }
        }
        let returned_body = source.loan_body().unwrap();
        let wake = Arc::new(OriginalWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let waiting_for_return =
            source.poll_actual_progress_continuing(&mut Context::from_waker(&waker));
        let before_return = wake.0.load(std::sync::atomic::Ordering::SeqCst);
        drop(returned_body);
        let after_return = wake.0.load(std::sync::atomic::Ordering::SeqCst);

        let positive_permit = permit.is_some();
        let held_permit_blocks_exit = positive_permit
            && source
                .poll_actual_quiescent_continuing(&mut cx)
                .is_pending();
        drop((request, permit));

        let mut quiescence = Poll::Pending;
        for _ in 0..256 {
            quiescence = source.poll_actual_quiescent_continuing(&mut cx);
            if quiescence.is_ready() {
                break;
            }
            drive_original(&mut driver);
        }
        let healthy = source.health_failure().is_none() && source.failure().is_none();
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        let drained = control.shutdown().is_ok();

        let no_terminal_failure = match quiescence {
            Poll::Ready(Ok(closure)) => closure.into_ordinary_failure().is_none(),
            _ => false,
        };
        assert!(no_terminal_failure && healthy && drained);
        assert_eq!(bootstrap, Ok(true));
        assert!(matches!(admitted, Some(Ok(()))) && held_permit_blocks_exit);
        assert_eq!(
            during_loan,
            Some((Ok(false), Ok(false), true)),
            "the live request loan must defer both progress and quiescence observations"
        );
        assert_eq!(waiting_for_return, Ok(false));
        assert_eq!((before_return, after_return), (0, 1));
    }

    #[derive(Default)]
    struct OriginalWake(AtomicUsize);
    impl Wake for OriginalWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn assert_original_healthy(source: &MetadataIoAdmission) {
        let original = source.original.lock().unwrap();
        let body = original.as_ref().unwrap();
        assert!(body.failure.is_none());
        for cell in &body.cells {
            assert!(
                cell.original
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .failure
                    .is_none()
            );
        }
    }

    #[test]
    fn provider_retention_and_publication_fact_survive_the_original_progress_loan() {
        use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorStopOwner};
        let (control, mut driver, root) = original_governor();
        let scope = root.owner.scope();
        let bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroU64::new(bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(scope.clone(), profile, bytes).unwrap();
        let stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(10),
            stop.view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_io_admission(source.clone());
        assert!(
            context.retain_owned_metadata().is_err(),
            "no pin before actual install"
        );
        let mut cx = Context::from_waker(Waker::noop());

        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        assert!(matches!(
            source.check_existing_metadata_obligation(&scope),
            Err(WorkError::NotReady)
        ));
        let borrowed = source.try_loan_body().ok().unwrap();
        let notified = Arc::new(OriginalWake(AtomicUsize::new(0)));
        let waker = Waker::from(notified.clone());
        assert!(matches!(
            source.poll_split_preparation_scope(&context, &mut Context::from_waker(&waker)),
            Poll::Pending
        ));
        // The CPU creator is concurrent with the original progress turn;
        // it does not poll that turn or borrow its admission authority.
        let retained = std::thread::scope(|threads| {
            threads
                .spawn(|| context.retain_owned_metadata().unwrap().unwrap())
                .join()
                .unwrap()
        });
        context.publication_obligation_started().unwrap();
        drop(borrowed);
        assert_eq!(notified.0.load(Ordering::Relaxed), 1);
        let Poll::Ready(Ok((capacity, original))) =
            source.poll_split_preparation_scope(&context, &mut cx)
        else {
            panic!("split preparation must use the returned positive Root");
        };
        assert_eq!(capacity.scope().id(), scope.id());
        assert!(original.check_active().is_ok());
        drop((capacity, original));
        assert!(
            source.check_existing_metadata_obligation(&scope).is_ok(),
            "the original journal fact was not lost during the loan"
        );
        root.owner
            .cancel(novarocks_workload_control::CancellationReason::ServerShutdown);
        control.close_admission();
        assert!(
            source.root_capacity().is_err(),
            "retention does not grant new business"
        );
        let closed = match source.poll_actual_quiescent_continuing(&mut cx) {
            Poll::Ready(Ok(closed)) => closed,
            _ => panic!("the positive retention header cannot wait on its own Source"),
        };
        assert!(closed.into_ordinary_failure().is_none());
        assert!(source.health_failure().is_none());
        assert!(source.check_existing_metadata_obligation(&scope).is_ok());
        let cleanup_alias = context.retain_owned_metadata().unwrap().unwrap();
        drop(cleanup_alias);
        drop(source);
        assert!(
            context.retain_owned_metadata().is_err(),
            "a guard cannot recreate the Source"
        );
        let final_alias = retained.try_clone().unwrap();
        drop(retained);
        drop(context);
        drop(scope);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        drive_original(&mut driver);
        let failure = control
            .shutdown()
            .expect_err("the last actual payload pin remains");
        let (error, control) = failure.into_parts();
        assert_eq!(
            error,
            novarocks_workload_control::WorkloadShutdownError::NotDrained
        );
        drop(final_alias);
        drive_original(&mut driver);
        assert!(
            control.shutdown().is_ok(),
            "the last original pin actually retired"
        );
    }

    #[test]
    fn never_started_source_withdraws_original_bootstrap_and_cannot_restart() {
        let (control, mut driver, root) = original_governor();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroU64::new(std::mem::size_of::<Body>() as u64).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(
            root.owner.scope(),
            profile,
            std::mem::size_of::<Body>() as u64,
        )
        .unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(!source.poll_progress(&root.owner, &mut cx).unwrap());
        // The real driver may grant a reply; it has never been installed in
        // the Source and no Provider request has received positive input.
        drive_original(&mut driver);
        assert!(
            source
                .withdraw_unstarted_in()
                .unwrap()
                .unwrap()
                .into_ordinary_failure()
                .is_none()
        );
        assert!(source.withdraw_unstarted_in().unwrap().is_some());
        assert!(matches!(
            source.poll_progress(&root.owner, &mut cx),
            Err(WorkError::Released)
        ));
        assert!(matches!(source.root_capacity(), Err(WorkError::Released)));
        assert!(source.request(SharedDependency::LocalHost).is_err());
        assert!(source.request_owned(NonZeroU64::new(1).unwrap()).is_err());
        assert!(source.health_failure().is_none());
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn cleanup_initial_domains_keep_provider_and_supplied_original_store_facts() {
        let (control, mut driver, root) = original_governor();
        let provider = SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                &url::Url::parse("https://cleanup-catalog.example.test:8443/root").unwrap(),
            )
            .unwrap(),
        );
        let mut dependencies = vec![provider.clone()];
        // This input is the provider-declared route, not one inferred by MIO
        // from a WorkScope or vocabulary. SQLite's actual declaration has its
        // own factory/instance test; this component exercises Source capture.
        let store_facts = vec![SharedDependency::LocalHost];
        extend_original_dependencies(&mut dependencies, &store_facts);
        extend_original_dependencies(&mut dependencies, &store_facts);
        assert_eq!(dependencies.len(), 2);
        let source = MetadataIoAdmission::for_original_source(&root.owner, dependencies).unwrap();
        let mut ready = false;
        for _ in 0..256 {
            ready = source
                .poll_progress(&root.owner, &mut Context::from_waker(Waker::noop()))
                .unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            let full = body.full.as_ref().unwrap();
            assert!(full.contains(&provider));
            assert!(full.contains(&SharedDependency::LocalHost));
            assert_eq!(full.len(), 2);
        }
        assert_eq!(control.snapshot().result_windows.held_positions, [0; 4]);
        drop(source);
        root.business.release();
        root.owner.complete();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn rewrite_initial_union_enters_mio_once_per_exact_fact_and_keeps_distinct_routes() {
        let (control, mut driver, root) = original_governor();
        let route = |url| {
            SharedDependency::Network(
                novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                    &url::Url::parse(url).unwrap(),
                )
                .unwrap(),
            )
        };
        let catalog = route("https://rewrite-catalog.example.test:8443/root");
        let other = route("https://rewrite-catalog.example.test:9443/root");
        let mut dependencies = vec![catalog.clone()];
        // Real generation authors can declare the same catalog route. The
        // composition union must also retain any distinct complete fact.
        let write_dependencies = vec![catalog.clone(), other.clone()];
        extend_original_dependencies(&mut dependencies, &write_dependencies);
        assert_eq!(dependencies.len(), 2);
        assert!(dependencies.contains(&catalog));
        assert!(dependencies.contains(&other));
        let retained =
            novarocks_query::admitted_query_context::QueryResultCapacityBinding::from_root_owner(
                &root.owner,
            )
            .unwrap();
        let source = MetadataIoAdmission::for_original_source(&root.owner, dependencies).unwrap();
        let mut ready = false;
        for _ in 0..256 {
            ready = source
                .poll_progress(&root.owner, &mut Context::from_waker(Waker::noop()))
                .unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(
            ready,
            "the original all-New admission must actually install"
        );
        let positive = source.root_capacity().unwrap();
        assert!(
            retained
                .window_alias()
                .shares_capacity_with(&positive.window_alias())
        );
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            let full = body.full.as_ref().unwrap();
            for fact in [&catalog, &other, &SharedDependency::LocalHost] {
                assert_eq!(full.iter().filter(|actual| *actual == fact).count(), 1);
            }
            assert_eq!(full.len(), 3);
        }
        assert_original_healthy(&source);
        assert_eq!(control.snapshot().result_windows.held_positions, [0; 4]);
        drop((positive, retained, source));
        root.business.release();
        root.owner.complete();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn metadata_obligation_token_requires_the_same_positive_source_and_preserves_its_control() {
        use novarocks_connector_api::connector::{
            ConnectorOperationControl, ConnectorRequestContext, ConnectorStopOwner,
        };
        use novarocks_failure_types::FailureProjection;
        let (control, mut driver, root) = original_governor();
        let source = MetadataIoAdmission::for_original_source(
            &root.owner,
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let mut ready = false;
        for _ in 0..256 {
            ready = source
                .poll_progress(&root.owner, &mut Context::from_waker(Waker::noop()))
                .unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        let binding = source.root_capacity().unwrap();
        let business_stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(10),
            business_stop.view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_io_admission(source.clone());
        assert!(matches!(
            source.check_existing_metadata_obligation(binding.scope()),
            Err(WorkError::NotReady)
        ));
        assert!(
            source
                .existing_metadata_obligation(binding.scope(), &context)
                .is_err(),
            "positive bytes alone do not assert a publication obligation"
        );
        source.publication_obligation_started();
        let foreign_context = ConnectorRequestContext::try_new(
            context.deadline(),
            business_stop.view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap();
        assert!(matches!(
            source.existing_metadata_obligation(binding.scope(), &foreign_context),
            Err(error) if matches!(error.downcast_ref::<WorkError>(), Some(WorkError::Conflict))
        ));
        let ordinary =
            super::super::rewrite_capture::borrow_positive_capture(&source, &context).unwrap();
        let obligation_stop = ConnectorStopOwner::new();
        let obligation =
            context.for_existing_obligation(context.deadline(), obligation_stop.view());
        root.owner
            .cancel(novarocks_workload_control::CancellationReason::ServerShutdown);
        control.close_admission();
        assert!(ordinary.check_active().is_err());
        assert!(
            source.root_capacity().is_err(),
            "no new result alias is minted after business cancellation"
        );
        let settlement = source
            .existing_metadata_obligation(binding.scope(), &obligation)
            .unwrap();
        assert!(settlement.check_active(binding.scope()).is_ok());
        assert!(
            source
                .check_existing_metadata_obligation(binding.scope())
                .is_ok()
        );
        obligation_stop.request_stop();
        assert!(obligation.check_active().is_err());
        let refused = settlement.check_active(binding.scope()).unwrap_err();
        assert_eq!(
            refused
                .downcast_ref::<novarocks_connector_types::ConnectorError>()
                .expect("the original obligation control cause")
                .kind(),
            novarocks_connector_types::ConnectorErrorKind::Cancelled
        );
        assert_eq!(
            refused.failure_fact(),
            obligation.check_active().unwrap_err().failure_fact()
        );
        drop(settlement);
        drop(ordinary);
        drop(binding);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn original_owner_constructor_preserves_selected_domains_and_actual_byte_author() {
        let (control, mut driver, root) = original_governor();
        let selected = SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                &url::Url::parse("https://catalog.example.test:8443/root").unwrap(),
            )
            .unwrap(),
        );
        let source =
            MetadataIoAdmission::for_original_source(&root.owner, vec![selected.clone()]).unwrap();
        assert_eq!(control.snapshot().result_windows.held_positions, [0; 4]);
        let original =
            novarocks_query::admitted_query_context::QueryResultCapacityBinding::from_root_owner(
                &root.owner,
            )
            .unwrap();
        let mut ready = false;
        for _ in 0..256 {
            ready = source
                .poll_progress(&root.owner, &mut Context::from_waker(Waker::noop()))
                .unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        let captured = source.root_capacity().unwrap();
        assert!(
            original
                .window_alias()
                .shares_capacity_with(&captured.window_alias())
        );
        let held = captured.window_alias().reserve_payload_bytes(64).unwrap();
        let data = vec![0u8; 64];
        assert_eq!(original.window_alias().retained_payload_bytes(), 64);
        {
            let body = source.original.lock().unwrap();
            let body = body.as_ref().unwrap();
            // Provider facts remain exact; this Source also performs its own
            // local preparation before any Provider operation can begin.
            assert_eq!(
                body.initial_dependencies,
                vec![selected.clone(), SharedDependency::LocalHost]
            );
            assert!(body.full.as_ref().unwrap().contains(&selected));
            assert!(
                body.full
                    .as_ref()
                    .unwrap()
                    .contains(&SharedDependency::LocalHost)
            );
        }
        assert_eq!(control.snapshot().result_windows.held_positions, [0; 4]);
        drop(data);
        drop(held);
        drop(captured);
        drop(original);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        drive_original(&mut driver);
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    #[test]
    fn owned_metadata_inventory_sums_independent_contexts_and_keeps_backing_aliases() {
        use novarocks_connector_api::connector::{ConnectorOwnedMetadata, ConnectorStopOwner};
        use std::time::{Duration, Instant};

        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let stopped = ConnectorStopOwner::new();
        let new_context = || {
            ConnectorRequestContext::try_new(
                Instant::now() + Duration::from_secs(30),
                stopped.view(),
                novarocks_connector_types::MAX_CONNECTOR_HANDLE_PAYLOAD_BYTES,
                novarocks_connector_types::MAX_CONNECTOR_TOTAL_PAYLOAD_BYTES,
                novarocks_connector_types::testkit::statement_operation_identity(),
            )
            .unwrap()
            .with_io_admission(Arc::clone(&source) as Arc<dyn ConnectorIoAdmissionPort>)
        };
        let planning = new_context();
        let attempt = new_context();
        let mut cx = Context::from_waker(Waker::noop());
        let mut reserve = |backing: &mut ConnectorOwnedMetadata, bytes| {
            let mut pending = std::pin::pin!(backing.reserve(NonZeroU64::new(bytes).unwrap()));
            for _ in 0..256 {
                if let Poll::Ready(result) = pending.as_mut().poll(&mut cx) {
                    return result;
                }
                source.poll_progress(&root.owner, &mut cx).unwrap();
                drive_original(&mut driver);
            }
            panic!("original metadata reservation did not settle");
        };
        let floor = || {
            source
                .original
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .provider_owned_floor
        };
        let mut list = planning.track_owned_metadata().unwrap().unwrap();
        let mut old_work = attempt.track_owned_metadata().unwrap().unwrap();
        reserve(&mut list, 384).unwrap();
        let list = Arc::new(list);
        let shared_by_attempt = Arc::clone(&list);
        reserve(&mut old_work, 512).unwrap();
        assert_eq!(floor(), 128 + 384 + 512);

        let mut new_work = new_context().track_owned_metadata().unwrap().unwrap();
        let error = reserve(&mut new_work, u64::MAX - 512).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
        drop(list);
        reserve(&mut new_work, 640).unwrap();
        assert_eq!(floor(), 128 + 384 + 512 + 640);

        // Only actual destruction retires each receipt. The new attempt does
        // not repay the same list or inherit the retired attempt's charge.
        drop(shared_by_attempt);
        drop(old_work);
        reserve(&mut new_work, 1536).unwrap();
        assert_eq!(floor(), 128 + 1536);
        drop(new_work);
        assert!(source.poll_quiescent(&root.owner, &mut cx).is_ready());
        drive_original(&mut driver);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        drive_original(&mut driver);
        assert_eq!(control.snapshot().root_responsibilities, 0);
    }

    #[test]
    fn original_root_responsibility_growth_does_not_change_the_actual_result_budget() {
        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        // Borrow exactly the same API as Statistics ReadOriginalCheck BEFORE
        // either prospective request; no fresh alias can conceal a stale cap.
        let original = source.root_capacity().unwrap();
        original.window_alias().check_backing_total(128).unwrap();
        let actual_budget = ResultCapacityConfig::V1.all_objects_bytes[2];
        let held = original.window_alias().reserve_payload_bytes(64).unwrap();
        let recorded = || {
            source
                .original
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .payload
                .as_ref()
                .unwrap()
                .capacity_bytes()
                .unwrap()
        };
        for required in [768, 1536] {
            let before = recorded();
            assert!(before < required);
            original
                .window_alias()
                .check_backing_total(required)
                .unwrap();
            let mut request = Box::pin(
                source
                    .request_owned(NonZeroU64::new(required).unwrap())
                    .unwrap()
                    .admitted(),
            );
            assert!(request.as_mut().poll(&mut cx).is_pending());
            assert_eq!(
                recorded(),
                before,
                "waiting cannot install responsibility growth"
            );
            assert_eq!(original.window_alias().retained_payload_bytes(), 64);
            let mut permit = None;
            for _ in 0..256 {
                source.poll_progress(&root.owner, &mut cx).unwrap();
                drive_original(&mut driver);
                if let Poll::Ready(result) = request.as_mut().poll(&mut cx) {
                    permit = Some(result.unwrap());
                    break;
                }
            }
            let permit = permit.expect("same original Root positive growth installed");
            original
                .window_alias()
                .check_backing_total(required)
                .unwrap();
            assert!(
                original
                    .window_alias()
                    .check_backing_total(actual_budget + 1)
                    .is_err()
            );
            assert!(recorded() >= required);
            assert_eq!(original.window_alias().retained_payload_bytes(), 64);
            drop((request, permit));
            assert!(source.poll_quiescent(&root.owner, &mut cx).is_ready());
            drive_original(&mut driver);
        }
        assert_original_healthy(&source);
        drop(held);
        assert_eq!(original.window_alias().retained_payload_bytes(), 0);
        drop((original, source));
        root.business.release();
        root.owner.complete();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn retired_formation_preserves_admitted_provider_peak_and_actual_request_exit() {
        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        // Same original Root author as Stage's positive payload growth.
        let mut growth = {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            let author = body
                .payload
                .as_ref()
                .unwrap()
                .root_domain_source(&body.root, JointLane::Foreground)
                .unwrap();
            let JointTryBegin::Started(mut proposal) = author.try_begin(1024).unwrap() else {
                panic!("same original Root Q available");
            };
            proposal.end_change().unwrap();
            proposal.submit().unwrap()
        };
        drive_original(&mut driver);
        let Poll::Ready(Ok(mut result)) = Pin::new(&mut growth).poll(&mut cx) else {
            panic!("original Root growth proof");
        };
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            result
                .install_domains_in(&body.root, body.payload.as_ref().unwrap())
                .unwrap()
                .notify();
        }
        drop((result, growth));
        drive_original(&mut driver);
        let alias = {
            let original = source.original.lock().unwrap();
            original
                .as_ref()
                .unwrap()
                .payload
                .as_ref()
                .unwrap()
                .retain_alias()
                .unwrap()
        };
        assert_eq!(alias.capacity_bytes().unwrap(), 1152);
        // This actual Provider request fits inside formation, so causes no
        // growth. Its original admitted peak must nevertheless survive release.
        let mut request = Box::pin(
            source
                .request_owned(NonZeroU64::new(768).unwrap())
                .unwrap()
                .admitted(),
        );
        let mut permit = None;
        for _ in 0..256 {
            source.poll_progress(&root.owner, &mut cx).unwrap();
            drive_original(&mut driver);
            if let Poll::Ready(result) = request.as_mut().poll(&mut cx) {
                permit = Some(result.unwrap());
                break;
            }
        }
        let permit = permit.expect("actual original Provider peak admitted");
        let mut formation = Some(1024);
        assert!(
            matches!(
                source.retire_unaccepted_formation_in(&mut formation),
                Err(WorkError::NotReady)
            ),
            "a live original request refuses formation retirement"
        );
        assert_eq!(formation, Some(1024));
        assert_eq!(alias.capacity_bytes().unwrap(), 1152);
        drop((request, permit));
        assert!(source.poll_quiescent(&root.owner, &mut cx).is_ready());
        let notice = source
            .retire_unaccepted_formation_in(&mut formation)
            .unwrap()
            .unwrap();
        assert!(formation.is_none());
        notice.notify();
        assert_eq!(
            alias.capacity_bytes().unwrap(),
            768,
            "keep the admitted Provider peak, not only the pre-stage 128 bytes"
        );
        alias.check_backing_total(768).unwrap();
        assert!(
            source
                .retire_unaccepted_formation_in(&mut formation)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            alias.capacity_bytes().unwrap(),
            768,
            "no repeated subtraction"
        );
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert_eq!(body.bound, vec![SharedDependency::LocalHost]);
            assert_eq!(body.provider_owned_floor, 768);
        }
        drop((alias, source));
        root.business.release();
        root.owner.complete();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn bootstrap_root_payload_and_provider_domains_are_proved_before_ready() {
        let (control, mut driver, root) = original_governor();
        let scope = root.owner.scope();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let route = SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                &url::Url::parse("https://statistics-rebind.invalid").unwrap(),
            )
            .unwrap(),
        );
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost, route.clone()],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(scope.clone(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        assert!(matches!(source.root_capacity(), Err(WorkError::NotReady)));
        assert!(
            !source.poll_progress(&root.owner, &mut cx).unwrap(),
            "Provider work cannot dispatch before the original bootstrap installs full D"
        );
        {
            let original = source.original.lock().unwrap();
            assert!(!original.as_ref().unwrap().bound.contains(&route));
        }
        let mut ready = false;
        for _ in 0..256 {
            drive_original(&mut driver);
            if source.poll_progress(&root.owner, &mut cx).unwrap() {
                ready = true;
                break;
            }
        }
        assert!(ready);
        assert_eq!(source.root_capacity().unwrap().scope().id(), scope.id());
        assert_original_healthy(&source);
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert!(body.bound.contains(&route));
            assert!(
                body.initial.is_none(),
                "the original bootstrap admission retired after install"
            );
            assert_eq!(
                body.payload.as_ref().unwrap().capacity_bytes().unwrap(),
                128
            );
        }
        let mut exited = false;
        for _ in 0..256 {
            match source.poll_quiescent(&root.owner, &mut cx) {
                Poll::Ready(result) => {
                    result.unwrap();
                    exited = true;
                    break;
                }
                Poll::Pending => drive_original(&mut driver),
            }
        }
        assert!(exited);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn reused_bootstrap_grant_cannot_dispatch_a_new_route_before_full_domain_install() {
        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        let route = SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                &url::Url::parse("https://new-vended-fe-fs.invalid").unwrap(),
            )
            .unwrap(),
        );
        let mut request = Box::pin(source.request(route.clone()).unwrap().admitted());
        assert!(
            request.as_mut().poll(&mut cx).is_pending(),
            "a real existing bootstrap grant does not authorize the newly requested service"
        );
        source.poll_progress(&root.owner, &mut cx).unwrap();
        assert!(
            request.as_mut().poll(&mut cx).is_pending(),
            "queued proof is not dispatch permission"
        );
        let mut permit = None;
        for _ in 0..256 {
            drive_original(&mut driver);
            source.poll_progress(&root.owner, &mut cx).unwrap();
            match request.as_mut().poll(&mut cx) {
                Poll::Pending => {}
                Poll::Ready(Ok(actual)) => {
                    permit = Some(actual);
                    break;
                }
                Poll::Ready(Err(e)) => panic!("original new route refused: {e}"),
            }
        }
        assert!(permit.is_some());
        assert_original_healthy(&source);
        {
            let original = source.original.lock().unwrap();
            assert!(original.as_ref().unwrap().bound.contains(&route));
        }
        drop((permit, request));
        let mut exited = false;
        for _ in 0..256 {
            match source.poll_quiescent(&root.owner, &mut cx) {
                Poll::Ready(r) => {
                    r.unwrap();
                    exited = true;
                    break;
                }
                Poll::Pending => drive_original(&mut driver),
            }
        }
        assert!(exited);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn covered_owned_peak_retains_positive_domains_and_proves_each_new_route() {
        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        let mut request = Box::pin(
            source
                .request_owned(NonZeroU64::new(64).unwrap())
                .unwrap()
                .admitted(),
        );
        assert!(request.as_mut().poll(&mut cx).is_pending());
        source.poll_progress(&root.owner, &mut cx).unwrap();
        let permit = match request.as_mut().poll(&mut cx) {
            Poll::Ready(Ok(permit)) => permit,
            _ => panic!("the already positive original payload covers this peak"),
        };
        {
            let known_route = SharedDependency::LocalHost;
            let mut known = Box::pin(permit.include_dependency(&known_route));
            assert!(
                matches!(known.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
                "the peak receipt retains its actual positive full domain set"
            );
        }
        let route = SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                &url::Url::parse("https://owned-peak-selected-service.invalid").unwrap(),
            )
            .unwrap(),
        );
        {
            let mut extension = Box::pin(permit.include_dependency(&route));
            assert!(extension.as_mut().poll(&mut cx).is_pending());
            source.poll_progress(&root.owner, &mut cx).unwrap();
            assert!(
                extension.as_mut().poll(&mut cx).is_pending(),
                "queued proof is not permission"
            );
            let mut positive = false;
            for _ in 0..256 {
                drive_original(&mut driver);
                source.poll_progress(&root.owner, &mut cx).unwrap();
                match extension.as_mut().poll(&mut cx) {
                    Poll::Pending => {}
                    Poll::Ready(Ok(())) => {
                        positive = true;
                        break;
                    }
                    Poll::Ready(Err(error)) => panic!("original peak route refused: {error}"),
                }
            }
            assert!(positive);
        }
        assert_original_healthy(&source);
        drop((permit, request));
        let mut exited = false;
        for _ in 0..256 {
            match source.poll_quiescent(&root.owner, &mut cx) {
                Poll::Ready(result) => {
                    result.unwrap();
                    exited = true;
                    break;
                }
                Poll::Pending => drive_original(&mut driver),
            }
        }
        assert!(exited);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        assert!(control.shutdown().is_ok());
    }

    #[test]
    fn original_cancellation_retains_its_fact_after_actual_io_and_alias_exit() {
        use std::sync::atomic::AtomicBool;

        struct ActualIo {
            released: Arc<AtomicBool>,
            exits: Arc<AtomicUsize>,
        }
        impl Future for ActualIo {
            type Output = Result<(), ConnectorError>;
            fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
                if self.released.load(Ordering::SeqCst) {
                    Poll::Ready(Ok(()))
                } else {
                    Poll::Pending
                }
            }
        }
        impl Drop for ActualIo {
            fn drop(&mut self) {
                self.exits.fetch_add(1, Ordering::SeqCst);
            }
        }

        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(ready);
        let mut request = Box::pin(
            source
                .request(SharedDependency::LocalHost)
                .unwrap()
                .admitted(),
        );
        let mut permit = None;
        for _ in 0..256 {
            drive_original(&mut driver);
            source.poll_progress(&root.owner, &mut cx).unwrap();
            if let Poll::Ready(result) = request.as_mut().poll(&mut cx) {
                permit = Some(result.unwrap());
                break;
            }
        }
        let permit = permit.expect("one actual positive AsyncIo grant");
        drop(request);
        let released = Arc::new(AtomicBool::new(false));
        let exits = Arc::new(AtomicUsize::new(0));
        let mut original: Option<ConnectorIoCleanupFuture> = Some(Box::pin(ActualIo {
            released: Arc::clone(&released),
            exits: Arc::clone(&exits),
        }));
        permit
            .begin_stream()
            .unwrap()
            .install_cleanup_in(&mut original)
            .unwrap_or_else(|_| panic!("same original stream accepts its actual F"));
        assert!(original.is_none());

        let mut refused = Box::pin(
            source
                .request(SharedDependency::LocalHost)
                .unwrap()
                .admitted(),
        );
        root.owner
            .cancel(novarocks_workload_control::CancellationReason::Requested);
        let mut refusal = None;
        for _ in 0..256 {
            source.poll_progress(&root.owner, &mut cx).unwrap();
            drive_original(&mut driver);
            match refused.as_mut().poll(&mut cx) {
                Poll::Ready(Err(error)) => {
                    refusal = Some(error);
                    break;
                }
                Poll::Ready(Ok(_)) => panic!("cancelled original request cannot start"),
                Poll::Pending => {}
            }
        }
        assert!(matches!(
            refusal.unwrap().kind(),
            ConnectorErrorKind::Cancelled
        ));
        drop(refused);
        assert!(matches!(source.failure(), Some(WorkError::Cancelled(_))));
        assert!(source.health_failure().is_none());
        assert!(
            source
                .poll_actual_quiescent_continuing(&mut cx)
                .is_pending()
        );
        assert_eq!(exits.load(Ordering::SeqCst), 0);
        released.store(true, Ordering::SeqCst);
        source.poll_continuing(&mut cx).unwrap();
        assert_eq!(
            exits.load(Ordering::SeqCst),
            1,
            "actual original F Drop occurred"
        );
        assert!(
            source
                .poll_actual_quiescent_continuing(&mut cx)
                .is_pending(),
            "the actual permit alias still holds its source"
        );
        drop(permit);
        let observed = match source.poll_actual_quiescent_continuing(&mut cx) {
            Poll::Ready(Ok(observed)) => observed,
            _ => panic!("all actual requests and aliases exited with their ordinary refusal"),
        };
        assert!(matches!(
            observed.into_ordinary_failure(),
            Some(WorkError::Cancelled(_))
        ));
        assert!(
            source.failure().is_some(),
            "the original failure was observed, not erased"
        );
        assert!(source.health_failure().is_none());
        assert!(
            matches!(
                source.poll_quiescent(&root.owner, &mut cx),
                Poll::Ready(Err(_))
            ),
            "legacy callers keep their original business-error contract"
        );

        // An absent original loan is still a custody refusal, not success.
        let borrowed = loan(&source.original).unwrap();
        assert!(matches!(
            source.poll_actual_quiescent_continuing(&mut cx),
            Poll::Ready(Err(_))
        ));
        drop(borrowed);
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        assert!(
            control.shutdown().is_ok(),
            "same WC really drains; ordinary refusal is not fake running"
        );
    }

    #[test]
    fn cancelled_first_action_keeps_positive_payload_and_real_readiness_until_actual_exit() {
        use novarocks_workload_control::CancellationReason;

        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        // Drive only until the actual initial reply is installed. Its first
        // AsyncIo proposal has been submitted, but the driver has not run it.
        let mut installed = false;
        for _ in 0..256 {
            assert!(!source.poll_progress(&root.owner, &mut cx).unwrap());
            installed = source.original.lock().unwrap().as_ref().unwrap().started;
            if installed {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(
            installed,
            "the real initial admission must install its payload"
        );
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert!(body.payload.is_some());
            assert!(!body.first_ready);
            let cell = body.cells[0].original.lock().unwrap();
            let cell = cell.as_ref().unwrap();
            assert!(
                cell.admission.is_some(),
                "the same first action is still pending"
            );
            assert!(cell.grant.is_none());
        }
        assert!(source.withdraw_unstarted_in().unwrap().is_none());
        assert!(source.poll_read_source_ready(&mut cx).is_pending());
        assert!(!source.poll_actual_progress_continuing(&mut cx).unwrap());
        // This is a real request alias, not a manually injected cell or grant.
        let request = source.request(SharedDependency::LocalHost).unwrap();
        let mut permit = None;
        assert!(request.poll_admitted_in(&mut permit, &mut cx).is_pending());
        root.owner.cancel(CancellationReason::DeadlineExceeded);
        let mut refused = false;
        for _ in 0..256 {
            drive_original(&mut driver);
            match source.poll_progress(&root.owner, &mut cx) {
                Err(WorkError::Cancelled(CancellationReason::DeadlineExceeded)) => {
                    refused = true;
                    break;
                }
                Ok(false) => {}
                other => panic!("unexpected first-action observation: {other:?}"),
            }
        }
        assert!(
            refused,
            "receive the actual cancelled admission before retiring it"
        );
        assert!(matches!(
            request.poll_admitted_in(&mut permit, &mut cx),
            Poll::Ready(Err(_))
        ));
        assert!(
            permit.is_none(),
            "cancelled requests never start physical I/O"
        );
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert!(body.started && body.payload.is_some());
            assert!(
                !body.first_ready,
                "a refusal is never first-grant readiness"
            );
            let cell = body.cells[0].original.lock().unwrap();
            let cell = cell.as_ref().unwrap();
            assert!(
                cell.admission.is_some(),
                "the original reply remains retained"
            );
            assert!(cell.grant.is_none());
            assert!(matches!(cell.failure, Some(WorkError::Cancelled(_))));
        }
        assert!(matches!(
            source.poll_continuing(&mut cx),
            Err(WorkError::Cancelled(_))
        ));
        assert!(!source.poll_actual_progress_continuing(&mut cx).unwrap());
        assert!(source.health_failure().is_none());
        assert!(
            source
                .poll_actual_quiescent_continuing(&mut cx)
                .is_pending(),
            "ordinary refusal cannot retire a live original request alias"
        );
        drop(request);
        let observed = match source.poll_actual_quiescent_continuing(&mut cx) {
            Poll::Ready(Ok(observed)) => observed,
            other => panic!("actual cancelled admissions and aliases must retire: {other:?}"),
        };
        assert!(matches!(
            observed.into_ordinary_failure(),
            Some(WorkError::Cancelled(_))
        ));
        assert!(source.health_failure().is_none());
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert!(
                body.started && body.payload.is_some(),
                "actual I/O exit does not release Root payload"
            );
            assert!(!body.first_ready);
            for cell in &body.cells {
                let state = cell.original.lock().unwrap();
                let state = state.as_ref().unwrap();
                assert!(state.admission.is_none() && state.grant.is_none());
            }
        }
        assert!(
            matches!(
                source.poll_quiescent(&root.owner, &mut cx),
                Poll::Ready(Err(_))
            ),
            "the legacy business-refusal contract remains intact"
        );
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        assert!(
            control.shutdown().is_ok(),
            "the same original governor actually drains"
        );
    }

    #[test]
    fn actual_quiescence_does_not_dispose_or_reclassify_raw_cleanup_panic() {
        let (source, primary_drops, _) = super::cleanup_tests::two_failures(true);
        let mut cx = Context::from_waker(Waker::noop());
        let failure = match source.poll_actual_quiescent_continuing(&mut cx) {
            Poll::Ready(Err(failure)) => failure,
            _ => panic!("the same raw cleanup panic must still refuse actual retirement"),
        };
        assert!(std::ptr::eq(
            failure
                .cause()
                .downcast_ref::<MetadataIoAdmission>()
                .unwrap(),
            source.as_ref(),
        ));
        assert_eq!(primary_drops.load(Ordering::SeqCst), 0);
        drop(source);
        assert_eq!(
            primary_drops.load(Ordering::SeqCst),
            0,
            "the exact health source still owns its primary cause"
        );
        drop(failure);
        assert_eq!(primary_drops.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn selected_request_survives_the_same_original_progress_body_loan() {
        use novarocks_connector_api::connector::{ConnectorRequestContext, ConnectorStopOwner};

        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(2).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let stop = ConnectorStopOwner::new();
        let context = ConnectorRequestContext::try_new(
            std::time::Instant::now() + std::time::Duration::from_secs(10),
            stop.view(),
            1024,
            4096,
            novarocks_connector_types::testkit::statement_operation_identity(),
        )
        .unwrap()
        .with_io_admission(source.clone());
        let route = SharedDependency::Network(
            novarocks_resource_api::NetworkServiceOrigin::from_selected_url(
                &url::Url::parse("https://original-loaned-request.invalid").unwrap(),
            )
            .unwrap(),
        );
        let mut cx = Context::from_waker(Waker::noop());
        let mut ready = false;
        for _ in 0..256 {
            ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            if ready {
                break;
            }
            drive_original(&mut driver);
        }

        // This is the existing private progress loan, not a second admission
        // owner. The public request runs on another thread during that loan.
        let borrowed = loan(&source.original).unwrap();
        let original_context = context.clone();
        let original_route = route.clone();
        let (mut request, first) = std::thread::scope(|threads| {
            threads
                .spawn(move || {
                    let mut request = Box::pin(async move {
                        original_context.admit_selected_io(original_route).await
                    });
                    let mut cx = Context::from_waker(Waker::noop());
                    let first = request.as_mut().poll(&mut cx);
                    (request, first)
                })
                .join()
                .unwrap()
        });
        let first_pending = first.is_pending();
        // Always restore the SAME loan and settle originals before checking
        // the counterexample. Old production returns Internal here.
        drop(borrowed);
        let mut settled = match first {
            Poll::Pending => None,
            Poll::Ready(result) => Some(result),
        };
        for _ in 0..256 {
            if settled.is_some() {
                break;
            }
            drive_original(&mut driver);
            source.poll_progress(&root.owner, &mut cx).unwrap();
            if let Poll::Ready(result) = request.as_mut().poll(&mut cx) {
                settled = Some(result);
            }
        }
        let (permit, refusal, completed) = match settled {
            Some(Ok(permit)) => (permit, None, true),
            Some(Err(error)) => (None, Some(error), true),
            None => (None, None, false),
        };
        let original_route_admitted = {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            body.bound.contains(&route)
                && body
                    .cells
                    .iter()
                    .filter(|cell| {
                        let state = cell.original.lock().unwrap();
                        let state = state.as_ref().unwrap();
                        state.requested.as_ref() == Some(&route)
                            && state.grant.is_some()
                            && state
                                .full
                                .as_ref()
                                .is_some_and(|full| full.contains(&route))
                    })
                    .count()
                    == 1
        };
        let held_permit_prevents_exit =
            permit.is_some() && source.poll_quiescent(&root.owner, &mut cx).is_pending();
        let positive_permit = permit.is_some();
        drop((permit, request, context));
        let mut exited = false;
        for _ in 0..256 {
            match source.poll_quiescent(&root.owner, &mut cx) {
                Poll::Ready(result) => {
                    result.unwrap();
                    exited = true;
                    break;
                }
                Poll::Pending => drive_original(&mut driver),
            }
        }
        let healthy = source.health_failure().is_none() && source.failure().is_none();
        drop(source);
        root.business.release();
        root.owner.complete_after_terminal_cancel_settled();
        control.close_admission();
        drive_original(&mut driver);
        let drained = control.shutdown().is_ok();

        assert!(
            exited && drained,
            "the original Source and WC must really drain"
        );
        assert!(
            healthy,
            "a bookkeeping loan does not fail the original owner"
        );
        assert!(ready, "the real original bootstrap became ready");
        assert!(
            first_pending,
            "same-source request must wait for original progress, not return a business failure: {refusal:?}"
        );
        assert!(completed && refusal.is_none() && positive_permit);
        assert!(
            original_route_admitted,
            "only the original author admits the exact new route"
        );
        assert!(
            held_permit_prevents_exit,
            "actual permit alias prevents early retirement"
        );
    }

    #[test]
    fn eight_original_requests_exceed_a_one_request_profile_and_all_exit() {
        let (control, mut driver, root) = original_governor();
        let source_bytes = MetadataIoAdmission::body_metadata_bytes().unwrap();
        let profile = ConnectorMetadataMaintenanceIoProfile::try_new(
            NonZeroUsize::new(1).unwrap(),
            NonZeroU64::new(source_bytes).unwrap(),
            NonZeroU64::new(128).unwrap(),
            vec![SharedDependency::LocalHost],
        )
        .unwrap();
        let source = MetadataIoAdmission::new(root.owner.scope(), profile, source_bytes).unwrap();
        let wake = Arc::new(OriginalWake::default());
        let waker = Waker::from(Arc::clone(&wake));
        let mut cx = Context::from_waker(&waker);
        let mut first_ready = false;
        // No prebound control or injected payload/grant: progress drives the
        // same Source's actual bootstrap, initial payload and first action.
        for _ in 0..256 {
            first_ready = source.poll_progress(&root.owner, &mut cx).unwrap();
            assert_original_healthy(&source);
            if first_ready {
                break;
            }
            drive_original(&mut driver);
        }
        assert!(
            first_ready,
            "real bootstrap and initial admission must complete"
        );
        drive_original(&mut driver);

        let mut waiting: Vec<_> = (0..8)
            .map(|_| {
                Some(Box::pin(
                    source
                        .request(SharedDependency::LocalHost)
                        .unwrap()
                        .admitted(),
                ))
            })
            .collect();
        let mut permits: Vec<Option<ConnectorIoPermit>> = (0..8).map(|_| None).collect();
        source.poll_progress(&root.owner, &mut cx).unwrap();
        assert_original_healthy(&source);
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert_eq!(body.cells.len(), 8);
        }

        // No driver step or external event occurs here. After registration
        // settles, observing old Waiting replies/Full slots must not wake the
        // same Source forever. In particular Waiting reply polls are pure.
        source.poll_progress(&root.owner, &mut cx).unwrap();
        source.poll_progress(&root.owner, &mut cx).unwrap();
        let quiet = wake.0.load(Ordering::SeqCst);
        source.poll_progress(&root.owner, &mut cx).unwrap();
        assert_eq!(
            wake.0.load(Ordering::SeqCst),
            quiet,
            "unchanged waiting cannot create an endless self-wake"
        );
        assert_original_healthy(&source);

        for _ in 0..256 {
            // Only this one original driver proves/grants/reaps. The Source
            // keeps receiving every cell while original requests remain Pending.
            drive_original(&mut driver);
            source.poll_progress(&root.owner, &mut cx).unwrap();
            assert_original_healthy(&source);
            for index in 0..waiting.len() {
                let Some(future) = waiting[index].as_mut() else {
                    continue;
                };
                match future.as_mut().poll(&mut cx) {
                    Poll::Pending => {}
                    Poll::Ready(Ok(permit)) => {
                        permits[index] = Some(permit);
                        // The original receipt is stable before its completed
                        // borrowing request future actually drops.
                        drop(waiting[index].take());
                    }
                    Poll::Ready(Err(error)) => panic!("real request refused: {error}"),
                }
            }
            if permits.iter().all(Option::is_some) {
                break;
            }
        }
        assert!(
            permits.iter().all(Option::is_some),
            "all eight real Async grants must be simultaneously held without a profile-concurrency quota"
        );
        {
            let original = source.original.lock().unwrap();
            let body = original.as_ref().unwrap();
            assert_eq!(
                body.cells
                    .iter()
                    .filter(|cell| cell
                        .original
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .grant
                        .is_some())
                    .count(),
                8
            );
        }
        assert!(matches!(
            source.poll_quiescent(&root.owner, &mut cx),
            Poll::Pending
        ));
        let retained = permits[0].as_ref().unwrap().retain();
        drop(permits);
        drop(waiting);
        assert!(
            matches!(source.poll_quiescent(&root.owner, &mut cx), Poll::Pending),
            "the original retained request alias still prevents true exit"
        );
        drop(retained);
        let mut exited = false;
        for _ in 0..256 {
            match source.poll_quiescent(&root.owner, &mut cx) {
                Poll::Ready(result) => {
                    result.unwrap();
                    exited = true;
                    break;
                }
                Poll::Pending => drive_original(&mut driver),
            }
        }
        assert!(exited, "actual original request aliases must all exit");
        drop(source);
        root.owner.complete_after_terminal_cancel_settled();
        root.business.release();
        control.close_admission();
        drive_original(&mut driver);
        assert!(
            control.shutdown().is_ok(),
            "same unique WC owner must really drain; no ledger reset or fake exit"
        );
    }
}
