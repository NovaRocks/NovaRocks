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

//! Request-local delegation to the original action's fixed I/O cells.
//!
//! These receipts carry custody of an existing cell, never Work authority.
//! The coordinator drives the same Root's paid proposal outside provider polls.

use super::{ConnectorError, ConnectorOperationControl, ConnectorRequestContext};
pub use novarocks_resource_contract::{
    HdfsServiceOrigin, NetworkServiceOrigin, SelectedThriftServiceOrigin, SharedDependency,
    ThriftServiceOrigin,
};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};

/// The original action supplies one finite inventory, sized by the provider's
/// actual maximum concurrent I/O. This port does not create an execution pool.
pub trait ConnectorIoAdmissionPort: Send + Sync {
    /// Bind the exact running generation's pure factory profile before its
    /// read creator is dispatched. This publishes no physical permit.
    fn configure_read_source(
        &self,
        _profile: &super::ConnectorMetadataMaintenanceIoProfile,
    ) -> Result<(), ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "read source profile is not installed",
        ))
    }
    fn poll_read_source_ready(&self, _cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
        Poll::Ready(Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "read source profile is not installed",
        )))
    }

    fn request_owned(
        &self,
        additional: std::num::NonZeroU64,
    ) -> Result<ConnectorIoRequest, ConnectorError>;
    /// The same original Source supplies this accounting to all its contexts.
    fn owned_metadata_inventory(
        &self,
    ) -> Result<Option<Arc<ConnectorOwnedMetadataInventory>>, ConnectorError> {
        Ok(None)
    }
    /// Actual retained backing from the original Source. Receipt growth is
    /// synchronous so a decoded result cannot wait outside the byte budget.
    fn poll_metadata_backing_ready(
        &self,
        _cx: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        Poll::Ready(Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "Original metadata source has no retained backing author",
        )))
    }
    fn reserve_metadata_backing(
        &self,
        _bytes: u64,
    ) -> Result<Box<dyn ConnectorMetadataBacking>, ConnectorError> {
        Err(ConnectorError::new(
            super::ConnectorErrorKind::Unsupported,
            "Original metadata source has no retained backing author",
        ))
    }
    fn request(&self, dependency: SharedDependency) -> Result<ConnectorIoRequest, ConnectorError>;
    /// Called only after the original publication journal has recorded a real
    /// dispatch obligation. It changes later cleanup requests, not new business.
    fn publication_obligation_started(&self);
    fn retain_payload(&self) -> Result<super::ConnectorPayloadRetentionGuard, ConnectorError>;
}

/// One preallocated original request cell. Only its real owner can publish a
/// grant or refusal; consumers may borrow the verdict and retain that same cell.
/// Read-only progress of the same original in-flight acquisition. The cell
/// retains the original header; that header keeps only weak request/phase
/// references, so authority progress cannot form a request-cell cycle.
pub trait ConnectorIoProgressSource: Send + Sync {
    /// Affirmative original F/context/callback exit, never inferred from absence.
    fn actual_exit_observed(&self) -> bool;
    fn health_cause(self: Arc<Self>) -> Option<Arc<dyn std::error::Error + Send + Sync>>;
    fn poll_original_progress(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>>;
}
pub type ConnectorIoCleanupFuture = futures::future::BoxFuture<'static, Result<(), ConnectorError>>;
pub trait ConnectorIoRequestSource: Send + Sync {
    /// Same fixed wake header; it must not retain this request cell.
    fn exit_waker(&self) -> std::task::Waker;
    fn reserve_stream(&self) -> Result<(), ConnectorError>;
    fn stream_closed(&self);
    fn install_stream_cleanup_in(
        &self,
        source: &mut Option<ConnectorIoCleanupFuture>,
    ) -> Result<(), ConnectorError>;
    fn stream_custody_lost(&self);
    /// Store the original cleanup error before any subsequent raw I/O Drop.
    fn record_cleanup_failure(
        &self,
        original: Box<dyn std::any::Any + Send>,
    ) -> Result<(), Box<dyn std::any::Any + Send>>;
    fn attach_original_progress(
        &self,
        source: Arc<dyn ConnectorIoProgressSource>,
    ) -> Result<(), ConnectorError>;
    fn poll_admitted(&self, cx: &mut Context<'_>) -> Poll<Result<(), ConnectorError>>;
    /// Reuse this same live position only after its complete D has been
    /// atomically extended by the original owner. No second permit is awaited.
    fn poll_include_dependency(
        &self,
        dependency: &SharedDependency,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>>;
}

#[must_use = "Keep the original request while its paid admission is pending"]
pub struct ConnectorIoRequest {
    // Field order is intentional: the original alias exits before its fixed
    // notification guard. The guard never retains the original request cell.
    original: Arc<dyn ConnectorIoRequestSource>,
    exit: RequestExitNotification,
}
struct RequestExitNotification {
    waker: std::task::Waker,
    armed: bool,
}
impl Drop for RequestExitNotification {
    fn drop(&mut self) {
        if self.armed {
            self.waker.wake_by_ref();
        }
    }
}
impl ConnectorIoRequest {
    /// Neutral projection of a pre-existing cell. This grants no WC capacity:
    /// poll_admitted still requires the original owner's actual grant.
    pub fn from_original(original: Arc<dyn ConnectorIoRequestSource>) -> Self {
        let waker = original.exit_waker();
        Self {
            original,
            exit: RequestExitNotification { waker, armed: true },
        }
    }
    /// Silent original receiving seam. The source retains its request while
    /// pending and installs the positive permit before any request/F Drop.
    pub fn poll_admitted_in(
        &self,
        target: &mut Option<ConnectorIoPermit>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), ConnectorError>> {
        if target.is_some() {
            return Poll::Ready(Err(ConnectorError::new(
                super::ConnectorErrorKind::InvalidRequest,
                "I/O permit receiver is occupied",
            )));
        }
        match self.original.poll_admitted(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {
                *target = Some(ConnectorIoPermit {
                    original: Some(Arc::downgrade(&self.original)),
                    keepalive: Some(Arc::clone(&self.original)),
                    exit_waker: self.original.exit_waker(),
                });
                Poll::Ready(Ok(()))
            }
        }
    }
    pub async fn admitted(mut self) -> Result<ConnectorIoPermit, ConnectorError> {
        std::future::poll_fn(|cx| self.original.poll_admitted(cx)).await?;
        let exit_waker = self.original.exit_waker();
        // This positive handoff moves the SAME strong alias into the permit.
        // Unlike poll_admitted_in(&self), no request alias remains to notify.
        self.exit.armed = false;
        Ok(ConnectorIoPermit {
            original: Some(Arc::downgrade(&self.original)),
            keepalive: Some(self.original),
            exit_waker,
        })
    }
}

/// Keep this same alias through actual request F/response/stream destruction.
/// Its Drop exits both cell references before notifying the independent wake
/// header. It performs no release, retry, I/O or capacity publication.
/// The owner can reclaim only after all aliases of that original cell exit.
#[derive(Clone)]
pub struct ConnectorIoPermit {
    original: Option<Weak<dyn ConnectorIoRequestSource>>,
    // Normal raw request/body aliases keep the original cell alive. Nested
    // cleanup aliases instead borrow its already reserved original stream slot.
    keepalive: Option<Arc<dyn ConnectorIoRequestSource>>,
    exit_waker: std::task::Waker,
}
impl ConnectorIoPermit {
    pub fn attach_original_progress(
        &self,
        source: Arc<dyn ConnectorIoProgressSource>,
    ) -> Result<(), ConnectorError> {
        self.original
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(source_gone)?
            .attach_original_progress(source)
    }
    /// Preserve the same paid responsibility in a returned body/stream wrapper.
    pub fn retain(&self) -> Self {
        self.clone()
    }
    pub fn begin_stream(&self) -> Result<ConnectorIoStreamCustody, ConnectorError> {
        let original = self
            .original
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(source_gone)?;
        original.reserve_stream()?;
        Ok(ConnectorIoStreamCustody {
            original: Some(original),
        })
    }
    pub fn weak_phase(&self) -> ConnectorIoWeakPhase {
        ConnectorIoWeakPhase {
            original: self.original.clone(),
            exit_waker: self.exit_waker.clone(),
        }
    }
    pub async fn include_dependency(
        &self,
        dependency: &SharedDependency,
    ) -> Result<(), ConnectorError> {
        let original = self
            .original
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(source_gone)?;
        std::future::poll_fn(|cx| original.poll_include_dependency(dependency, cx)).await
    }
}
impl std::fmt::Debug for ConnectorIoPermit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.original;
        f.write_str("ConnectorIoPermit { original: .. }")
    }
}
impl ConnectorRequestContext {
    pub async fn prepare_metadata_backing(&self) -> Result<(), ConnectorError> {
        self.check_active()?;
        if let Some(port) = self.io_admission() {
            let port = port.upgrade().ok_or_else(source_gone)?;
            std::future::poll_fn(|cx| port.poll_metadata_backing_ready(cx)).await?;
        }
        self.check_active()
    }

    pub fn reserve_metadata_backing(
        &self,
        bytes: u64,
    ) -> Result<Option<Box<dyn ConnectorMetadataBacking>>, ConnectorError> {
        self.check_active()?;
        let backing = self
            .io_admission()
            .map(|port| {
                port.upgrade()
                    .ok_or_else(source_gone)?
                    .reserve_metadata_backing(bytes)
            })
            .transpose()?;
        self.check_active()?;
        Ok(backing)
    }

    pub fn track_owned_metadata(&self) -> Result<Option<ConnectorOwnedMetadata>, ConnectorError> {
        let Some(source) = self.io_admission() else {
            return Ok(None);
        };
        let port = source.upgrade().ok_or_else(source_gone)?;
        Ok(port
            .owned_metadata_inventory()?
            .map(|inventory| ConnectorOwnedMetadata {
                source: source.clone(),
                charge: MetadataCharge {
                    inventory,
                    bytes: 0,
                },
                retention: None,
            }))
    }

    pub fn retain_owned_metadata(
        &self,
    ) -> Result<Option<super::ConnectorPayloadRetentionGuard>, ConnectorError> {
        self.io_admission()
            .map(|port| port.upgrade().ok_or_else(source_gone)?.retain_payload())
            .transpose()
    }
    pub fn publication_obligation_started(&self) -> Result<(), ConnectorError> {
        if let Some(port) = self.io_admission() {
            port.upgrade()
                .ok_or_else(source_gone)?
                .publication_obligation_started();
        }
        Ok(())
    }
    pub async fn reserve_owned_metadata(
        &self,
        required_peak_total: std::num::NonZeroU64,
    ) -> Result<(), ConnectorError> {
        if let Some(port) = self.io_admission() {
            let port = port.upgrade().ok_or_else(source_gone)?;
            let _receipt = port.request_owned(required_peak_total)?.admitted().await?;
        }
        Ok(())
    }
    /// No port means an untouched caller, not a governed fallback. The two
    /// metadata statement producers always install their original action port.
    pub async fn admit_selected_io(
        &self,
        dependency: SharedDependency,
    ) -> Result<Option<ConnectorIoPermit>, ConnectorError> {
        if let Some(phase) = self.io_phase() {
            phase.include_dependency(&dependency).await?;
            return Ok(Some(phase.retain()));
        }
        if let Some(phase) = self.io_weak_phase() {
            return phase.include_dependency(&dependency).await.map(Some);
        }
        match self.io_admission() {
            Some(port) => port
                .upgrade()
                .ok_or_else(source_gone)?
                .request(dependency)?
                .admitted()
                .await
                .map(Some),
            None => Ok(None),
        }
    }
}

/// An independently held backing, charged to the original Source until its
/// last owner has destroyed it. Increasing it can fail without changing it.
pub trait ConnectorMetadataBacking: Send + Sync {
    fn try_grow(&mut self, additional: u64) -> Result<(), ConnectorError>;
    fn release_destroyed(&mut self, bytes: u64);
}

/// Accounts concurrent backing allocations against the existing Source's
/// high-water admission. Aliases share their backing's original receipt.
pub struct ConnectorOwnedMetadataInventory {
    initial_bytes: u64,
    live_bytes: AtomicU64,
}

impl ConnectorOwnedMetadataInventory {
    pub fn new(initial_bytes: NonZeroU64) -> Self {
        Self {
            initial_bytes: initial_bytes.get(),
            live_bytes: AtomicU64::new(0),
        }
    }

    fn register(&self, additional: u64) -> Result<NonZeroU64, ConnectorError> {
        let previous = self
            .live_bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |live| {
                live.checked_add(additional)
                    .filter(|sum| sum.checked_add(self.initial_bytes).is_some())
            })
            .map_err(|_| {
                ConnectorError::new(
                    super::ConnectorErrorKind::ResourceExhausted,
                    "Original metadata source backing size is unrepresentable",
                )
            })?;
        Ok(NonZeroU64::new(self.initial_bytes + previous + additional)
            .expect("original metadata source starts with a positive budget"))
    }
}

struct MetadataCharge {
    inventory: Arc<ConnectorOwnedMetadataInventory>,
    bytes: u64,
}

impl Drop for MetadataCharge {
    fn drop(&mut self) {
        self.inventory
            .live_bytes
            .fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

#[must_use = "Keep the receipt through destruction of the original metadata backing"]
pub struct ConnectorOwnedMetadata {
    source: Weak<dyn ConnectorIoAdmissionPort>,
    charge: MetadataCharge,
    retention: Option<super::ConnectorPayloadRetentionGuard>,
}

impl ConnectorOwnedMetadata {
    /// An independent backing on the same original Source.
    pub fn another_backing(&self) -> Self {
        Self {
            source: self.source.clone(),
            charge: MetadataCharge {
                inventory: Arc::clone(&self.charge.inventory),
                bytes: 0,
            },
            retention: None,
        }
    }

    /// Reserve the total live peak for this backing before allocating.
    /// A caller growing storage includes the old and new buffers in that peak.
    pub async fn reserve(&mut self, peak: NonZeroU64) -> Result<(), ConnectorError> {
        let Some(additional) = peak
            .get()
            .checked_sub(self.charge.bytes)
            .filter(|extra| *extra != 0)
        else {
            return Ok(());
        };
        let source = self.source.upgrade().ok_or_else(source_gone)?;
        let required = self.charge.inventory.register(additional)?;
        // Dropping a pending or refused acquisition rolls back its own claim.
        let mut pending = MetadataCharge {
            inventory: Arc::clone(&self.charge.inventory),
            bytes: additional,
        };
        source.request_owned(required)?.admitted().await?;
        if self.retention.is_none() {
            self.retention = Some(source.retain_payload()?);
        }
        self.charge.bytes = peak.get();
        pending.bytes = 0;
        Ok(())
    }

    /// Retire the part of the backing that has actually been destroyed.
    /// The Source may reuse its paid high-water capacity.
    pub fn release_to(&mut self, live_bytes: u64) {
        assert!(live_bytes <= self.charge.bytes);
        self.charge
            .inventory
            .live_bytes
            .fetch_sub(self.charge.bytes - live_bytes, Ordering::AcqRel);
        self.charge.bytes = live_bytes;
    }
}

/// Only the original stream creation can reserve this non-Clone disposition.
/// It never mints capacity; the same source still owns the actual AsyncIo grant.
pub struct ConnectorIoStreamCustody {
    original: Option<Arc<dyn ConnectorIoRequestSource>>,
}
impl ConnectorIoStreamCustody {
    pub fn closed(mut self) {
        let original = self.original.take().unwrap();
        original.stream_closed();
    }
    pub fn install_cleanup_in(
        mut self,
        source: &mut Option<ConnectorIoCleanupFuture>,
    ) -> Result<(), (Self, ConnectorError)> {
        match self
            .original
            .as_ref()
            .unwrap()
            .install_stream_cleanup_in(source)
        {
            Ok(()) => {
                self.original.take();
                Ok(())
            }
            Err(error) => Err((self, error)),
        }
    }
}
impl Drop for ConnectorIoStreamCustody {
    fn drop(&mut self) {
        if let Some(original) = self.original.take() {
            original.stream_custody_lost();
        }
    }
}
#[derive(Clone)]
pub struct ConnectorIoWeakPhase {
    original: Option<Weak<dyn ConnectorIoRequestSource>>,
    exit_waker: std::task::Waker,
}
impl std::fmt::Debug for ConnectorIoWeakPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConnectorIoWeakPhase { original stream-owned position }")
    }
}
impl ConnectorIoWeakPhase {
    pub fn record_cleanup_failure(
        &self,
        cause: Box<dyn std::any::Any + Send>,
    ) -> Result<(), Box<dyn std::any::Any + Send>> {
        match self.original.as_ref().and_then(Weak::upgrade) {
            Some(source) => source.record_cleanup_failure(cause),
            None => Err(cause),
        }
    }
    async fn include_dependency(
        &self,
        dependency: &SharedDependency,
    ) -> Result<ConnectorIoPermit, ConnectorError> {
        let original = self
            .original
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or_else(source_gone)?;
        std::future::poll_fn(|cx| original.poll_include_dependency(dependency, cx)).await?;
        Ok(ConnectorIoPermit {
            original: Some(Arc::downgrade(&original)),
            keepalive: None,
            exit_waker: self.exit_waker.clone(),
        })
    }
}
fn source_gone() -> ConnectorError {
    ConnectorError::new(
        super::ConnectorErrorKind::Internal,
        "original governed I/O source is no longer available",
    )
}

impl Drop for ConnectorIoPermit {
    fn drop(&mut self) {
        drop(self.keepalive.take());
        drop(self.original.take());
        self.exit_waker.wake_by_ref();
    }
}
impl Drop for ConnectorIoWeakPhase {
    fn drop(&mut self) {
        drop(self.original.take());
        self.exit_waker.wake_by_ref();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        sync::{
            Mutex,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Wake, Waker},
    };
    struct Cell {
        wake: Mutex<Waker>,
        closed: AtomicUsize,
        cleanup: Mutex<Option<ConnectorIoCleanupFuture>>,
        admission: AtomicUsize,
    }
    struct ExitObservation {
        original: Weak<Cell>,
        strong: AtomicUsize,
        weak: AtomicUsize,
        calls: AtomicUsize,
    }
    impl Wake for ExitObservation {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.calls.fetch_add(1, Ordering::SeqCst);
            // Observation only. Production uniqueness still uses Arc::get_mut.
            self.strong
                .store(self.original.strong_count(), Ordering::SeqCst);
            self.weak
                .store(self.original.weak_count(), Ordering::SeqCst);
        }
    }
    impl ConnectorIoRequestSource for Cell {
        fn exit_waker(&self) -> Waker {
            self.wake.lock().unwrap().clone()
        }
        fn reserve_stream(&self) -> Result<(), ConnectorError> {
            Ok(())
        }
        fn stream_closed(&self) {
            self.closed.fetch_add(1, Ordering::SeqCst);
        }
        fn install_stream_cleanup_in(
            &self,
            source: &mut Option<ConnectorIoCleanupFuture>,
        ) -> Result<(), ConnectorError> {
            let mut target = self.cleanup.lock().unwrap();
            if target.is_some() || source.is_none() {
                return Err(source_gone());
            }
            *target = source.take();
            Ok(())
        }
        fn record_cleanup_failure(
            &self,
            cause: Box<dyn std::any::Any + Send>,
        ) -> Result<(), Box<dyn std::any::Any + Send>> {
            Err(cause)
        }
        fn stream_custody_lost(&self) {
            self.closed.fetch_add(100, Ordering::SeqCst);
        }
        fn attach_original_progress(
            &self,
            _: Arc<dyn ConnectorIoProgressSource>,
        ) -> Result<(), ConnectorError> {
            Ok(())
        }
        fn poll_admitted(&self, _: &mut Context<'_>) -> Poll<Result<(), ConnectorError>> {
            match self.admission.load(Ordering::SeqCst) {
                0 => Poll::Ready(Ok(())),
                1 => Poll::Pending,
                2 => Poll::Ready(Err(source_gone())),
                _ => panic!("invalid carrier admission fixture state"),
            }
        }
        fn poll_include_dependency(
            &self,
            _: &SharedDependency,
            _: &mut Context<'_>,
        ) -> Poll<Result<(), ConnectorError>> {
            Poll::Ready(Ok(()))
        }
    }
    fn admitted(cell: &Arc<Cell>) -> ConnectorIoPermit {
        let request = ConnectorIoRequest::from_original(
            Arc::clone(cell) as Arc<dyn ConnectorIoRequestSource>
        );
        let mut future = std::pin::pin!(request.admitted());
        match future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(Ok(p)) => p,
            _ => panic!("carrier fixture admission"),
        }
    }
    #[test]
    fn exit_notification_follows_actual_strong_and_weak_cell_alias_destruction() {
        let cell = Arc::new(Cell {
            wake: Mutex::new(Waker::noop().clone()),
            closed: AtomicUsize::new(0),
            cleanup: Mutex::new(None),
            admission: AtomicUsize::new(0),
        });
        let seen = Arc::new(ExitObservation {
            original: Arc::downgrade(&cell),
            strong: AtomicUsize::new(0),
            weak: AtomicUsize::new(0),
            calls: AtomicUsize::new(0),
        });
        *cell.wake.lock().unwrap() = Waker::from(Arc::clone(&seen));
        let permit = admitted(&cell);
        let weak = permit.weak_phase();
        drop(permit);
        assert_eq!(seen.strong.load(Ordering::SeqCst), 1);
        assert_eq!(seen.weak.load(Ordering::SeqCst), 2);
        drop(weak);
        assert_eq!(seen.strong.load(Ordering::SeqCst), 1);
        assert_eq!(seen.weak.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn original_stream_cleanup_moves_once_and_refusal_preserves_both_sources() {
        let cell = Arc::new(Cell {
            wake: Mutex::new(Waker::noop().clone()),
            closed: AtomicUsize::new(0),
            cleanup: Mutex::new(None),
            admission: AtomicUsize::new(0),
        });
        let permit = admitted(&cell);
        let stream = permit.begin_stream().unwrap();
        let mut first: Option<ConnectorIoCleanupFuture> = Some(Box::pin(async { Ok(()) }));
        assert!(stream.install_cleanup_in(&mut first).is_ok());
        assert!(first.is_none());
        let stream = permit.begin_stream().unwrap();
        let mut second: Option<ConnectorIoCleanupFuture> = Some(Box::pin(async { Ok(()) }));
        let (same, error) = match stream.install_cleanup_in(&mut second) {
            Err(value) => value,
            Ok(()) => panic!("occupied original cleanup"),
        };
        assert!(second.is_some());
        assert!(cell.cleanup.lock().unwrap().is_some());
        drop(error);
        // Explicit original disposition, not cancellation or an absent future.
        drop(cell.cleanup.lock().unwrap().take());
        same.closed();
        assert_eq!(cell.closed.load(Ordering::SeqCst), 1);
    }
    #[test]
    fn request_exit_notifies_after_its_actual_alias_and_success_keeps_the_original_permit_wake() {
        // 0: cancel before first poll; 1: cancel Pending; 2: receive Err;
        // 3: async handoff; 4/5: silent receiving with both alias-exit orders.
        let mut checks = Vec::new();
        for branch in 0..6 {
            let cell = Arc::new(Cell {
                wake: Mutex::new(Waker::noop().clone()),
                closed: AtomicUsize::new(0),
                cleanup: Mutex::new(None),
                admission: AtomicUsize::new(match branch {
                    1 => 1,
                    2 => 2,
                    _ => 0,
                }),
            });
            let seen = Arc::new(ExitObservation {
                original: Arc::downgrade(&cell),
                strong: AtomicUsize::new(0),
                weak: AtomicUsize::new(0),
                calls: AtomicUsize::new(0),
            });
            *cell.wake.lock().unwrap() = Waker::from(Arc::clone(&seen));
            let request = ConnectorIoRequest::from_original(
                Arc::clone(&cell) as Arc<dyn ConnectorIoRequestSource>
            );
            let mut cx = Context::from_waker(Waker::noop());
            let branch_ok = match branch {
                0 => {
                    drop(Box::pin(request.admitted()));
                    seen.calls.load(Ordering::SeqCst) == 1
                        && seen.strong.load(Ordering::SeqCst) == 1
                }
                1 | 2 => {
                    let mut future = Box::pin(request.admitted());
                    let result = future.as_mut().poll(&mut cx);
                    let expected = if branch == 1 {
                        result.is_pending()
                    } else {
                        matches!(result, Poll::Ready(Err(_)))
                    };
                    drop(future);
                    expected
                        && seen.calls.load(Ordering::SeqCst) == 1
                        && seen.strong.load(Ordering::SeqCst) == 1
                }
                3 => {
                    let mut future = Box::pin(request.admitted());
                    let permit = match future.as_mut().poll(&mut cx) {
                        Poll::Ready(Ok(permit)) => Some(permit),
                        _ => None,
                    };
                    drop(future);
                    let silent = seen.calls.load(Ordering::SeqCst) == 0;
                    let original_still_live = Arc::strong_count(&cell) == 2;
                    drop(permit);
                    silent
                        && original_still_live
                        && seen.calls.load(Ordering::SeqCst) == 1
                        && seen.strong.load(Ordering::SeqCst) == 1
                }
                4 => {
                    let mut permit = None;
                    let installed = matches!(
                        request.poll_admitted_in(&mut permit, &mut cx),
                        Poll::Ready(Ok(()))
                    );
                    drop(permit);
                    let request_still_live = seen.calls.load(Ordering::SeqCst) == 1
                        && seen.strong.load(Ordering::SeqCst) == 2;
                    drop(request);
                    installed
                        && request_still_live
                        && seen.calls.load(Ordering::SeqCst) == 2
                        && seen.strong.load(Ordering::SeqCst) == 1
                }
                5 => {
                    let mut permit = None;
                    let installed = matches!(
                        request.poll_admitted_in(&mut permit, &mut cx),
                        Poll::Ready(Ok(()))
                    );
                    drop(request);
                    let permit_still_live = seen.calls.load(Ordering::SeqCst) == 1
                        && seen.strong.load(Ordering::SeqCst) == 2;
                    drop(permit);
                    installed
                        && permit_still_live
                        && seen.calls.load(Ordering::SeqCst) == 2
                        && seen.strong.load(Ordering::SeqCst) == 1
                }
                _ => unreachable!(),
            };
            // This is an Arc/wake carrier probe, not a fabricated Scope exit.
            let same_owner_remains = Arc::strong_count(&cell) == 1;
            drop(cell);
            checks.push((branch, branch_ok && same_owner_remains));
        }
        assert!(
            checks.iter().all(|(_, ok)| *ok),
            "original alias/wake branches: {checks:?}"
        );
    }
}
