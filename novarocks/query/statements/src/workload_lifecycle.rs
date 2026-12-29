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

//! FE-local serving lifecycle and sanitized management observation.
//!
//! Design: ADR-0121. This owner deliberately has no knowledge of MySQL,
//! RPC transport, a background scheduler, or business-root ownership. Its
//! query application owns the serving-admission linearization; this owner
//! retains only sanitized catalog and management observation.

use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::cancellation::deadlines::StatementService;
#[cfg(any(test, feature = "test-support"))]
use crate::serving_admission::CoordinatorAdmissionError;
use crate::serving_admission::{
    CoordinatorServingAdmission, CoordinatorServingPhase, CoordinatorServingState,
};
use serde::Serialize;

/// Closed source labels exposed by the sanitized FE management surface.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum CoordinatorCatalogSourceMode {
    StaticFile,
    DevMemory,
}

impl CoordinatorCatalogSourceMode {
    pub const fn as_metric_label(self) -> &'static str {
        match self {
            Self::StaticFile => "static_file",
            Self::DevMemory => "dev_memory",
        }
    }
}

/// A sanitized snapshot identity. Catalog names, properties, credential references,
/// and physical attachment identities never enter this type.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CoordinatorCatalogSnapshotIdentity {
    pub catalog_count: usize,
    pub digest: String,
}

impl CoordinatorCatalogSnapshotIdentity {
    pub fn try_new(catalog_count: usize, digest: impl Into<String>) -> Result<Self, String> {
        let digest = digest.into();
        if digest.len() != 16 || !digest.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(
                "coordinator catalog snapshot digest must be a 16-hex short digest".to_string(),
            );
        }
        Ok(Self {
            catalog_count,
            digest,
        })
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorCatalogCounts {
    pub desired: usize,
    pub ready: usize,
    pub unavailable: usize,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Default)]
pub struct CoordinatorCatalogServingSnapshot {
    pub source_mode: Option<CoordinatorCatalogSourceMode>,
    pub bootstrap_complete: bool,
    pub snapshot: Option<CoordinatorCatalogSnapshotIdentity>,
    pub counts: CoordinatorCatalogCounts,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorActiveWorkloads {
    pub statement: usize,
    pub background: usize,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorWorkloadTotals {
    pub session: u64,
    pub statement: u64,
    pub background: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorWorkloadServingSnapshot {
    pub active: CoordinatorActiveWorkloads,
    /// Sanitized aggregate facts from the local workload authority. This
    /// management projection contains no scope identity or mutation path.
    pub governance: CoordinatorWorkloadGovernanceSnapshot,
    pub rejected_admissions: CoordinatorWorkloadTotals,
    pub completed_during_drain: CoordinatorWorkloadTotals,
    pub deadline_cancelled: CoordinatorWorkloadTotals,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorWorkloadGovernanceSnapshot {
    pub admitted_queries: usize,
    pub active_executions: usize,
    pub remote_tracking: RemoteTrackingSnapshot,
    pub pending_terminal_deliveries: usize,
    pub queued_queries: usize,
    pub peak_queued_queries: usize,
    pub result_bytes: [u64; 5],
    pub peak_result_bytes: [u64; 5],
    /// Client, Local, Internal and Closing data holders.
    pub result_window_positions: [usize; 4],
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorDrainServingSnapshot {
    pub started_at_unix_ms: Option<u64>,
    pub deadline_unix_ms: Option<u64>,
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct RemoteTrackingSnapshot {
    pub active: usize,
    pub settled_with_evidence: u64,
    pub ended_unknown: u64,
}

/// The sanitized coordinator workload observation included in `/novarocks/v1/cluster`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CoordinatorServingSnapshot {
    pub schema_version: u8,
    pub serving_state: CoordinatorServingState,
    pub catalog: CoordinatorCatalogServingSnapshot,
    pub workload: CoordinatorWorkloadServingSnapshot,
    pub drain: CoordinatorDrainServingSnapshot,
}

impl CoordinatorServingSnapshot {
    pub fn base_ready(&self) -> bool {
        self.serving_state == CoordinatorServingState::Ready && self.catalog.bootstrap_complete
    }
}

/// Read-only capability for the FE serving signal surface.
pub trait CoordinatorServingSnapshotReader: Send + Sync {
    /// Only explicit management scrapes enumerate configured exports.
    fn exported_groups(&self) -> Vec<novarocks_query_admission::ExportedGroup> {
        Vec::new()
    }

    fn coordinator_serving_phase(&self) -> CoordinatorServingPhase;
    fn coordinator_base_ready(&self) -> bool;
    fn coordinator_serving_snapshot(&self) -> CoordinatorServingSnapshot;
}

/// Observe the original lifecycle immediately. The full FE workload reader is
/// installed once after the management listener starts.
pub struct LateBoundCoordinatorServingSnapshotReader {
    lifecycle: Arc<CoordinatorServingLifecycle>,
    reader: RwLock<Option<Arc<dyn CoordinatorServingSnapshotReader>>>,
}

impl LateBoundCoordinatorServingSnapshotReader {
    pub fn new(lifecycle: Arc<CoordinatorServingLifecycle>) -> Self {
        Self {
            lifecycle,
            reader: RwLock::new(None),
        }
    }

    pub fn install(&self, reader: Arc<dyn CoordinatorServingSnapshotReader>) -> Result<(), String> {
        let mut slot = self
            .reader
            .write()
            .expect("coordinator serving reader lock poisoned");
        if slot.is_some() {
            return Err("coordinator serving snapshot reader is already installed".to_string());
        }
        *slot = Some(reader);
        Ok(())
    }
}

impl CoordinatorServingSnapshotReader for LateBoundCoordinatorServingSnapshotReader {
    fn exported_groups(&self) -> Vec<novarocks_query_admission::ExportedGroup> {
        let reader = self.reader.read().unwrap().clone();
        reader.map_or_else(Vec::new, |reader| reader.exported_groups())
    }

    fn coordinator_serving_phase(&self) -> CoordinatorServingPhase {
        self.lifecycle.coordinator_serving_phase()
    }

    fn coordinator_base_ready(&self) -> bool {
        self.lifecycle.coordinator_base_ready()
    }

    fn coordinator_serving_snapshot(&self) -> CoordinatorServingSnapshot {
        let reader = self
            .reader
            .read()
            .expect("coordinator serving reader lock poisoned")
            .clone();
        match reader {
            Some(reader) => reader.coordinator_serving_snapshot(),
            None => self.lifecycle.coordinator_serving_snapshot(),
        }
    }
}

/// The lifecycle samples each owner separately. Management observations do not govern execution.
pub struct CoordinatorServingWorkloadSnapshotReader {
    lifecycle: Arc<CoordinatorServingLifecycle>,
    workload: StatementService,
}

impl CoordinatorServingWorkloadSnapshotReader {
    pub fn new(lifecycle: Arc<CoordinatorServingLifecycle>, workload: StatementService) -> Self {
        Self {
            lifecycle,
            workload,
        }
    }
}

impl CoordinatorServingSnapshotReader for CoordinatorServingWorkloadSnapshotReader {
    fn exported_groups(&self) -> Vec<novarocks_query_admission::ExportedGroup> {
        self.workload.admission.exported_groups()
    }

    fn coordinator_serving_phase(&self) -> CoordinatorServingPhase {
        self.lifecycle.coordinator_serving_phase()
    }

    fn coordinator_base_ready(&self) -> bool {
        self.lifecycle.coordinator_base_ready()
    }

    fn coordinator_serving_snapshot(&self) -> CoordinatorServingSnapshot {
        let mut serving = self.lifecycle.coordinator_serving_snapshot();
        let admission = self.workload.admission.snapshot();
        let results = self.workload.results.snapshot();
        let sources = &self.lifecycle.shared;
        let business = sources
            .business
            .get()
            .and_then(std::sync::Weak::upgrade)
            .map(|q| q.client_business())
            .unwrap_or_default();
        let (active_executions, tracking) =
            sources.running.get().map(|read| read()).unwrap_or_default();
        serving.workload.active.statement = business.active;
        serving.workload.rejected_admissions.statement = business.rejected;
        serving.workload.completed_during_drain.statement = business.completed_during_drain;
        serving.workload.deadline_cancelled.statement =
            sources.cancelled.load(std::sync::atomic::Ordering::Relaxed);
        serving.workload.governance = CoordinatorWorkloadGovernanceSnapshot {
            admitted_queries: admission.admitted_queries,
            queued_queries: admission.queued_queries,
            peak_queued_queries: admission.peak_queued_queries,
            result_window_positions: results.held_positions,
            result_bytes: results.current_bytes,
            peak_result_bytes: results.peak_bytes,
            active_executions,
            remote_tracking: RemoteTrackingSnapshot {
                active: tracking.active,
                settled_with_evidence: tracking.settled_with_evidence,
                ended_unknown: tracking.ended_unknown,
            },
            pending_terminal_deliveries: sources.delivery.get().map_or(0, |pending| pending()),
        };
        serving
    }
}

#[derive(Default)]
struct Inner {
    catalog: CoordinatorCatalogServingSnapshot,
}

type ExecutionSnapshot = dyn Fn() -> (
        usize,
        novarocks_coordination::execution::executor::RemoteTrackingSnapshot,
    ) + Send
    + Sync;

#[derive(Default)]
struct LifecycleShared {
    business: std::sync::OnceLock<std::sync::Weak<crate::query_control::QueryApplicationControl>>,
    delivery: std::sync::OnceLock<Box<dyn Fn() -> usize + Send + Sync>>,
    running: std::sync::OnceLock<Box<ExecutionSnapshot>>,
    cancelled: std::sync::atomic::AtomicU64,
    inner: Mutex<Inner>,
}

/// Role-local management observation around the query application's admission owner.
// Design: ADR-0121 (docs/adr/ADR-0121-frontend-serving-lifecycle-and-admission-drain.md)
#[derive(Clone)]
pub struct CoordinatorServingLifecycle {
    admission: CoordinatorServingAdmission,
    shared: Arc<LifecycleShared>,
}

impl Default for CoordinatorServingLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl CoordinatorServingLifecycle {
    pub fn new() -> Self {
        Self {
            admission: CoordinatorServingAdmission::new(),
            shared: Arc::default(),
        }
    }

    pub fn install_business<B: novarocks_coordination::runtime::ports::Bindings>(
        &self,
        queries: &Arc<crate::query_control::QueryApplicationControl>,
        running: novarocks_coordination::runtime::running::Running<B>,
    ) {
        assert!(self.shared.business.set(Arc::downgrade(queries)).is_ok());
        assert!(
            self.shared
                .running
                .set(Box::new(move || running.snapshot()))
                .is_ok()
        );
    }
    pub fn business(&self) -> Arc<crate::query_control::QueryApplicationControl> {
        self.shared
            .business
            .get()
            .and_then(std::sync::Weak::upgrade)
            .expect("query control installed before serving")
    }
    pub fn install_delivery(&self, pending: impl Fn() -> usize + Send + Sync + 'static) {
        assert!(self.shared.delivery.set(Box::new(pending)).is_ok());
    }
    pub fn count_drain_cancellations(&self, n: usize) {
        self.shared
            .cancelled
            .fetch_add(n as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// The query application's exact session-admission owner.
    pub fn admission(&self) -> CoordinatorServingAdmission {
        self.admission.clone()
    }

    /// Publishes sanitized catalog bootstrap facts. The caller owns catalog
    /// materialization; this lifecycle merely owns aggregate observation.
    pub fn publish_catalog_bootstrap(
        &self,
        source_mode: CoordinatorCatalogSourceMode,
        bootstrap_complete: bool,
        snapshot: Option<CoordinatorCatalogSnapshotIdentity>,
        counts: CoordinatorCatalogCounts,
    ) {
        let mut inner = self
            .shared
            .inner
            .lock()
            .expect("coordinator lifecycle lock poisoned");
        inner.catalog = CoordinatorCatalogServingSnapshot {
            source_mode: Some(source_mode),
            bootstrap_complete,
            snapshot,
            counts,
        };
    }

    /// Transitions only from Starting to Ready after the bootstrap owner has
    /// completed its exact snapshot/materialization barrier.
    #[cfg(any(test, feature = "test-support"))]
    pub fn mark_ready(&self) -> Result<(), CoordinatorAdmissionError> {
        self.admission.mark_ready()
    }

    /// Atomically closes admission and records the one-way drain deadline.
    /// Repeated calls preserve the original deadline and are idempotent.
    pub fn begin_drain(&self, timeout: Duration) -> CoordinatorServingState {
        self.admission.begin_drain(timeout)
    }

    /// Marks final teardown without creating a path back to Ready.
    pub fn mark_stopping(&self) {
        self.admission.mark_stopping();
    }
}

impl CoordinatorServingSnapshotReader for CoordinatorServingLifecycle {
    fn coordinator_serving_phase(&self) -> CoordinatorServingPhase {
        self.admission.phase()
    }

    fn coordinator_base_ready(&self) -> bool {
        let inner = self
            .shared
            .inner
            .lock()
            .expect("coordinator lifecycle lock poisoned");
        inner.catalog.bootstrap_complete
            && self.admission.phase().state == CoordinatorServingState::Ready
    }

    fn coordinator_serving_snapshot(&self) -> CoordinatorServingSnapshot {
        let inner = self
            .shared
            .inner
            .lock()
            .expect("coordinator lifecycle lock poisoned");
        let admission = self.admission.snapshot();
        let now = SystemTime::now();
        CoordinatorServingSnapshot {
            schema_version: 1,
            serving_state: admission.state,
            catalog: inner.catalog.clone(),
            workload: CoordinatorWorkloadServingSnapshot {
                active: CoordinatorActiveWorkloads::default(),
                governance: CoordinatorWorkloadGovernanceSnapshot::default(),
                rejected_admissions: CoordinatorWorkloadTotals {
                    session: admission.rejected_sessions,
                    ..CoordinatorWorkloadTotals::default()
                },
                completed_during_drain: CoordinatorWorkloadTotals::default(),
                deadline_cancelled: CoordinatorWorkloadTotals::default(),
            },
            drain: CoordinatorDrainServingSnapshot {
                started_at_unix_ms: admission.drain_started_at.and_then(unix_millis),
                deadline_unix_ms: admission.drain_deadline.and_then(unix_millis),
                elapsed_ms: admission
                    .drain_started_at
                    .and_then(|started| now.duration_since(started).ok())
                    .map_or(0, |elapsed| {
                        elapsed.as_millis().min(u64::MAX as u128) as u64
                    }),
            },
        }
    }
}

fn unix_millis(time: SystemTime) -> Option<u64> {
    time.duration_since(UNIX_EPOCH)
        .ok()
        .map(|duration| duration.as_millis().min(u64::MAX as u128) as u64)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use crate::cancellation::deadlines::StatementService;
    use novarocks_query_admission::{AdmissionConfig, CancellationReason};

    use super::*;

    #[test]
    fn serving_state_and_governed_workload_observation_share_one_drain_boundary() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        lifecycle.mark_ready().expect("mark ready");
        let control = StatementService::new(AdmissionConfig::default(), std::task::Waker::wake)
            .expect("valid query admission");
        control.admission.open();
        let reader =
            CoordinatorServingWorkloadSnapshotReader::new(Arc::clone(&lifecycle), control.clone());
        let (work, window) =
            control.test_window(novarocks_query_results::ResultWindowClass::Client);
        let tail = window.retain_alias();
        drop(window);
        assert_eq!(
            reader
                .coordinator_serving_snapshot()
                .workload
                .governance
                .admitted_queries,
            1
        );
        assert_eq!(
            lifecycle.begin_drain(Duration::from_secs(1)),
            CoordinatorServingState::Draining
        );
        control.admission.close();
        assert!(matches!(
            control.statement(None).submit(
                novarocks_query_admission::StatementScheduling::for_default_group(),
                None,
                crate::statement_usage::StatementUsageWriter::new().reader(),
            ),
            Err(novarocks_query_admission::AdmissionError::Closed)
        ));
        let cut = tokio::time::Instant::now();
        let cancel =
            || control.cancel_at(CancellationReason::CoordinatorDrainDeadlineExceeded, cut);
        lifecycle.count_drain_cancellations(cancel());
        assert_eq!(cancel(), 0);
        assert_eq!(control.admission.snapshot().admitted_queries, 1);
        work.statement.settle();
        let snapshot = reader.coordinator_serving_snapshot();
        // This is the role snapshot. The cluster endpoint owns its wire version.
        assert_eq!(snapshot.schema_version, 1);
        assert_eq!(snapshot.workload.governance.admitted_queries, 0);
        assert_eq!(snapshot.workload.active.statement, 0);
        assert_eq!(snapshot.workload.deadline_cancelled.statement, 1);
        assert_eq!(
            snapshot.workload.governance.result_window_positions,
            [1, 0, 0, 0]
        );
        drop(tail);
        assert_eq!(
            reader
                .coordinator_serving_snapshot()
                .workload
                .governance
                .result_window_positions,
            [0; 4]
        );
    }

    #[test]
    fn session_registration_rejects_after_drain() {
        let lifecycle = CoordinatorServingLifecycle::new();
        lifecycle.mark_ready().expect("mark ready");
        lifecycle.begin_drain(Duration::from_secs(1));
        assert_eq!(
            lifecycle.admission().register_session(|| 7),
            Err(CoordinatorAdmissionError::Draining)
        );
    }

    #[test]
    fn only_starting_can_become_ready_and_drain_is_idempotent() {
        let lifecycle = CoordinatorServingLifecycle::new();
        lifecycle.mark_ready().expect("mark ready");
        lifecycle.begin_drain(Duration::from_secs(2));
        lifecycle.begin_drain(Duration::from_secs(30));
        assert_eq!(
            lifecycle.mark_ready(),
            Err(CoordinatorAdmissionError::Draining)
        );
        let snapshot = lifecycle.coordinator_serving_snapshot();
        assert_eq!(snapshot.serving_state, CoordinatorServingState::Draining);
        assert!(snapshot.drain.started_at_unix_ms.is_some());
        assert!(snapshot.drain.deadline_unix_ms.is_some());
    }

    #[test]
    fn snapshot_identity_rejects_non_sanitized_digest() {
        assert!(CoordinatorCatalogSnapshotIdentity::try_new(1, "0123456789abcdef").is_ok());
        assert!(CoordinatorCatalogSnapshotIdentity::try_new(1, "catalog-name").is_err());
    }

    #[test]
    fn serving_readiness_accepts_partial_catalog_after_publication() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let reader = LateBoundCoordinatorServingSnapshotReader::new(Arc::clone(&lifecycle));
        lifecycle.publish_catalog_bootstrap(
            CoordinatorCatalogSourceMode::StaticFile,
            true,
            None,
            CoordinatorCatalogCounts {
                desired: 2,
                ready: 1,
                unavailable: 1,
            },
        );
        assert!(!reader.coordinator_base_ready());
        lifecycle.mark_ready().expect("publish startup");
        assert!(reader.coordinator_base_ready());
        assert!(reader.coordinator_serving_phase().ever_ready);
        lifecycle.begin_drain(Duration::from_secs(1));
        assert!(!reader.coordinator_base_ready());
        assert!(reader.coordinator_serving_phase().ever_ready);
    }

    #[test]
    fn late_bound_reader_observes_startup_failure_before_full_reader_installation() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        let reader = LateBoundCoordinatorServingSnapshotReader::new(Arc::clone(&lifecycle));
        assert_eq!(
            reader.coordinator_serving_snapshot().serving_state,
            CoordinatorServingState::Starting
        );
        lifecycle.mark_stopping();
        assert_eq!(
            reader.coordinator_serving_phase().state,
            CoordinatorServingState::Stopping
        );
        assert!(!reader.coordinator_serving_phase().ever_ready);
        assert!(!reader.coordinator_base_ready());
        reader.install(lifecycle).expect("install lifecycle reader");
        assert_eq!(
            reader.coordinator_serving_snapshot().serving_state,
            CoordinatorServingState::Stopping
        );
        assert!(
            reader
                .install(Arc::new(CoordinatorServingLifecycle::new()))
                .is_err()
        );
    }
}

/// The same opaque group key is used by query details and management scrapes.
pub fn resource_group_id(
    process: novarocks_cluster_types::CoordinatorProcessId,
    index: usize,
) -> String {
    use sha2::{Digest, Sha256};
    let digest = Sha256::new()
        .chain_update(b"novarocks/resource-group/v1")
        .chain_update(process.to_bytes())
        .chain_update((index as u64).to_be_bytes())
        .finalize();
    format!("{digest:x}")
}
