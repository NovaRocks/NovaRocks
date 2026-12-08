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

#[cfg(test)]
use novarocks_query::serving_admission::CoordinatorAdmissionError;
use novarocks_query::serving_admission::{
    CoordinatorServingAdmission, CoordinatorServingPhase, CoordinatorServingState,
};
use novarocks_workload_control::{WorkClass, WorkClassTotals, WorkloadObservationHandle};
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
    pub root_responsibilities: usize,
    /// Queries currently holding the warehouse-wide execution permit.
    pub admitted_queries: usize,
    pub preparation: usize,
    pub execution: usize,
    /// Retired attempt observations that still consume their dedicated
    /// governance allowance. This is observation only; it is never a claim
    /// about a remote Worker's physical state.
    pub old_attempts: usize,
    /// Unknown create observations that still consume their dedicated
    /// governance allowance.
    pub unknown_creates: usize,
    /// All live remote-observation records held by the Coordinator.
    pub obligations: usize,
    /// Cumulative records closed by actual remote settlement evidence.
    pub obligations_settled_with_evidence: usize,
    /// Cumulative records whose Coordinator tracking ended while remote state
    /// remained unknown. This is deliberately distinct from physical stop.
    pub obligations_tracking_ended_remote_unknown: usize,
    pub waiting_records: usize,
    pub peak_waiting_records: usize,
    pub waiting_bytes: u64,
    pub peak_waiting_bytes: u64,
    pub control_ready: usize,
    pub control_inflight: usize,
    /// Client, Local, Internal and Closing positions held by actual result owners.
    pub result_window_positions: [usize; 4],
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize)]
pub struct CoordinatorDrainServingSnapshot {
    pub started_at_unix_ms: Option<u64>,
    pub deadline_unix_ms: Option<u64>,
    pub elapsed_ms: u64,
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

/// Read-only management composition of the FE serving lifecycle and the sole
/// workload authority. The lifecycle retains only serving/catalog/drain facts;
/// root admission and cancellation history are observed from WorkloadControl.
pub struct CoordinatorServingWorkloadSnapshotReader {
    lifecycle: Arc<CoordinatorServingLifecycle>,
    workload: WorkloadObservationHandle,
}

impl CoordinatorServingWorkloadSnapshotReader {
    pub fn new(
        lifecycle: Arc<CoordinatorServingLifecycle>,
        workload: WorkloadObservationHandle,
    ) -> Self {
        Self {
            lifecycle,
            workload,
        }
    }
}

impl CoordinatorServingSnapshotReader for CoordinatorServingWorkloadSnapshotReader {
    fn coordinator_serving_phase(&self) -> CoordinatorServingPhase {
        self.lifecycle.coordinator_serving_phase()
    }

    fn coordinator_base_ready(&self) -> bool {
        self.lifecycle.coordinator_base_ready()
    }

    fn coordinator_serving_snapshot(&self) -> CoordinatorServingSnapshot {
        let mut serving = self.lifecycle.coordinator_serving_snapshot();
        serving.workload = coordinator_workload_snapshot(
            self.workload.snapshot(),
            serving.workload.rejected_admissions.session,
        );
        serving
    }
}

fn coordinator_workload_snapshot(
    workload: novarocks_workload_control::WorkloadSnapshot,
    rejected_sessions: u64,
) -> CoordinatorWorkloadServingSnapshot {
    let mut active = CoordinatorActiveWorkloads::default();
    for scope in workload.scopes {
        if scope.parent.is_none() {
            match scope.class {
                WorkClass::Query | WorkClass::Management => active.statement += 1,
                WorkClass::MaterializedView | WorkClass::TableMaintenance => active.background += 1,
            }
        }
    }
    let mut rejected_admissions =
        coordinator_totals_from_root(&workload.root_lifecycle.rejected_admissions);
    rejected_admissions.session = rejected_sessions;
    CoordinatorWorkloadServingSnapshot {
        active,
        governance: CoordinatorWorkloadGovernanceSnapshot {
            root_responsibilities: workload.root_responsibilities,
            admitted_queries: workload.admitted_queries,
            preparation: workload.preparation,
            execution: workload.execution,
            old_attempts: workload.old_attempts,
            unknown_creates: workload.unknown_creates,
            obligations: workload.obligations,
            obligations_settled_with_evidence: workload.obligation_endings.settled_with_evidence,
            obligations_tracking_ended_remote_unknown: workload
                .obligation_endings
                .tracking_ended_remote_unknown,
            waiting_records: workload.waiting_records,
            peak_waiting_records: workload.peak_waiting_records,
            waiting_bytes: workload.waiting_bytes,
            peak_waiting_bytes: workload.peak_waiting_bytes,
            control_ready: workload.control_ready,
            control_inflight: workload.control_inflight,
            result_window_positions: workload.result_windows.held_positions,
        },
        rejected_admissions,
        completed_during_drain: coordinator_totals_from_root(
            &workload.root_lifecycle.completed_after_admission_closed,
        ),
        deadline_cancelled: coordinator_totals_from_root(
            &workload.root_lifecycle.coordinator_drain_deadline_cancelled,
        ),
    }
}

fn coordinator_totals_from_root(totals: &WorkClassTotals) -> CoordinatorWorkloadTotals {
    CoordinatorWorkloadTotals {
        session: 0,
        statement: totals.query.saturating_add(totals.management),
        background: totals
            .materialized_view
            .saturating_add(totals.table_maintenance),
    }
}

#[derive(Default)]
struct Inner {
    catalog: CoordinatorCatalogServingSnapshot,
}

struct LifecycleShared {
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
            shared: Arc::new(LifecycleShared {
                inner: Mutex::new(Inner::default()),
            }),
        }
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
    #[cfg(test)]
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

    use novarocks_workload_control::{
        CancellationReason, WorkClass, WorkRequest, WorkloadConfig, WorkloadControl,
    };

    use super::*;

    #[test]
    fn serving_state_and_governed_workload_observation_share_one_drain_boundary() {
        let lifecycle = Arc::new(CoordinatorServingLifecycle::new());
        lifecycle.mark_ready().expect("mark ready");
        let control = WorkloadControl::try_new_counted(WorkloadConfig::default())
            .expect("valid workload control")
            .owner;
        let capacity = control
            .configure_result_capacity(novarocks_workload_control::ResultCapacityConfig::V1)
            .unwrap();
        control.mark_ready().expect("workload ready");
        let reader = CoordinatorServingWorkloadSnapshotReader::new(
            Arc::clone(&lifecycle),
            control.observation(),
        );
        let work = control
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit query root");
        let window = capacity
            .try_acquire(
                &work.owner.scope(),
                novarocks_workload_control::ResultWindowClass::Client,
            )
            .unwrap();
        let tail = window.retain_alias();
        drop(window);
        assert_eq!(
            reader
                .coordinator_serving_snapshot()
                .workload
                .active
                .statement,
            1
        );
        assert!(control.resources().is_err());
        assert_eq!(control.snapshot().resource_limit_bytes, None);

        assert_eq!(
            lifecycle.begin_drain(Duration::from_secs(1)),
            CoordinatorServingState::Draining
        );
        control.close_admission();
        assert!(matches!(
            control.try_begin_root(WorkRequest::new(WorkClass::Management)),
            Err(novarocks_workload_control::WorkError::Closed)
        ));
        assert_eq!(
            control.cancel_active_roots(CancellationReason::CoordinatorDrainDeadlineExceeded),
            1
        );
        drop(work.business);
        work.owner.complete();

        let snapshot = reader.coordinator_serving_snapshot();
        assert_eq!(
            snapshot.workload.active.statement, 1,
            "a requested cancellation retains its real root responsibility until control settles"
        );
        assert_eq!(snapshot.workload.rejected_admissions.statement, 1);
        assert_eq!(snapshot.workload.completed_during_drain.statement, 1);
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
