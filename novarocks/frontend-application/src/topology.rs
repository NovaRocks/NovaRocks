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

//! FE-owned observed backend topology.
//!
//! BE announce is the only descriptor source.  FE pull heartbeats prove the
//! exact descriptor.  The registry stores orthogonal raw facts, and derives
//! eligibility from them; it has no durable membership catalogue or seed
//! reconciliation path.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use novarocks_execution::task_execution::AdmissionEpochCapability;
use novarocks_execution_contract::membership::NodeVersion;
use novarocks_execution_contract::{
    BackendProcessDescriptor, BackendReportedState, CatalogManagementMode, RuntimeEndpoint,
    VerifiedCatalogManifest,
};
use novarocks_types::{BackendProcessId, ClusterRole};
use tokio::runtime::Handle;
use tokio::sync::{Notify, watch};

mod catalog_manifest;

use crate::metrics::{
    publish_backend_topology_metrics, record_backend_announce, record_backend_heartbeat,
};
use crate::native::data_runtime::FrontendDataRuntime;
use crate::native::transport::heartbeat as native_heartbeat;
use crate::topology_metrics::BackendTopologyMetricsSnapshot;
use novarocks_query_application::api::{
    BackendProcessObservation, BackendProcessObservationPort, BackendTopologyError,
    BackendTopologyPort, BackendTopologySnapshot, BackendTopologyValidationError, HeartbeatOutcome,
    LiveBackendTarget,
};

#[derive(Clone, Debug)]
pub struct ClusterBackendOpenConfig {
    role: ClusterRole,
    node_version: NodeVersion,
    heartbeat_interval: Duration,
    heartbeat_timeout_retries: u32,
    announce_lease_ttl: Duration,
    catalog_management_mode: Option<CatalogManagementMode>,
}

/// Cluster readiness inputs from one topology observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BackendClusterSnapshot {
    node_version: NodeVersion,
    topology_revision: u64,
    eligible_backend_count: usize,
}

impl BackendClusterSnapshot {
    pub(crate) const fn new(
        node_version: NodeVersion,
        topology_revision: u64,
        eligible_backend_count: usize,
    ) -> Self {
        Self {
            node_version,
            topology_revision,
            eligible_backend_count,
        }
    }

    pub const fn starting(node_version: NodeVersion) -> Self {
        Self::new(node_version, 0, 0)
    }

    pub fn node_version(&self) -> &NodeVersion {
        &self.node_version
    }

    pub const fn topology_revision(&self) -> u64 {
        self.topology_revision
    }

    pub const fn eligible_backend_count(&self) -> usize {
        self.eligible_backend_count
    }
}

/// One backend's read-only management and diagnostic facts.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct BackendTopologyRow {
    pub process_id: String,
    pub endpoint: String,
    pub lease_valid: bool,
    pub identity_verified: bool,
    pub reported_state: String,
    pub endpoint_owned: bool,
    pub eligible: bool,
    pub scheduled_fragments: u64,
    pub last_announce_ms: i64,
    pub last_heartbeat_ms: i64,
    pub build_identity: String,
    pub node_version: String,
    pub version_status: &'static str,
    pub diagnostic_status: String,
    pub status_detail: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum BackendNodeState {
    Active,
    Draining,
    Inactive,
}

impl BackendNodeState {
    pub(crate) const fn sql_name(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Draining => "draining",
            Self::Inactive => "inactive",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct BackendNodeFacts<'a> {
    pub(crate) process_id: BackendProcessId,
    pub(crate) node_version: &'a str,
    pub(crate) http_uri: Option<&'a str>,
    pub(crate) state: BackendNodeState,
}

/// Read-only topology capability used only by the Frontend management surface.
pub trait BackendClusterSnapshotReader: Send + Sync {
    fn backend_cluster_snapshot(&self) -> BackendClusterSnapshot;
    fn backend_rows(&self) -> Result<Vec<BackendTopologyRow>, String>;
}

/// Starts management observability with the Server-materialized node version,
/// then installs the topology owner exactly once after application open.
pub struct LateBoundBackendClusterSnapshotReader {
    starting: BackendClusterSnapshot,
    reader: RwLock<Option<Arc<dyn BackendClusterSnapshotReader>>>,
}

impl LateBoundBackendClusterSnapshotReader {
    pub fn new(node_version: NodeVersion) -> Self {
        Self {
            starting: BackendClusterSnapshot::starting(node_version),
            reader: RwLock::new(None),
        }
    }

    pub fn install(&self, reader: Arc<dyn BackendClusterSnapshotReader>) -> Result<(), String> {
        let mut slot = self
            .reader
            .write()
            .expect("frontend cluster reader lock poisoned");
        if slot.is_some() {
            return Err("frontend cluster snapshot reader is already installed".to_string());
        }
        *slot = Some(reader);
        Ok(())
    }
}

impl BackendClusterSnapshotReader for LateBoundBackendClusterSnapshotReader {
    fn backend_cluster_snapshot(&self) -> BackendClusterSnapshot {
        self.reader
            .read()
            .expect("frontend cluster reader lock poisoned")
            .as_ref()
            .map_or_else(
                || self.starting.clone(),
                |reader| reader.backend_cluster_snapshot(),
            )
    }

    fn backend_rows(&self) -> Result<Vec<BackendTopologyRow>, String> {
        self.reader
            .read()
            .map_err(|_| "frontend cluster reader lock poisoned".to_string())?
            .as_ref()
            .ok_or_else(|| "frontend topology reader is not installed".to_string())?
            .backend_rows()
    }
}

impl ClusterBackendOpenConfig {
    pub fn new(
        role: ClusterRole,
        node_version: NodeVersion,
        heartbeat_interval: Duration,
        heartbeat_timeout_retries: u32,
        announce_lease_ttl: Duration,
    ) -> Result<Self, String> {
        if heartbeat_interval.is_zero()
            || heartbeat_timeout_retries == 0
            || announce_lease_ttl.is_zero()
        {
            return Err(
                "cluster backend heartbeat and announce lease configuration must be non-zero"
                    .to_string(),
            );
        }
        Ok(Self {
            role,
            node_version,
            heartbeat_interval,
            heartbeat_timeout_retries,
            announce_lease_ttl,
            catalog_management_mode: None,
        })
    }

    pub const fn with_required_catalog_manifest(mut self, mode: CatalogManagementMode) -> Self {
        self.catalog_management_mode = Some(mode);
        self
    }

    pub const fn role(&self) -> ClusterRole {
        self.role
    }
    pub fn node_version(&self) -> &NodeVersion {
        &self.node_version
    }
    pub const fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }
    pub const fn heartbeat_timeout_retries(&self) -> u32 {
        self.heartbeat_timeout_retries
    }
    pub const fn announce_lease_ttl(&self) -> Duration {
        self.announce_lease_ttl
    }
}

type HeartbeatProbe =
    dyn Fn(RuntimeEndpoint, BackendProcessId) -> HeartbeatOutcome + Send + Sync + 'static;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NodeVersionStatus {
    Unknown,
    Match,
    Mismatch,
    InvalidDescriptor,
}

impl NodeVersionStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "Unknown",
            Self::Match => "Match",
            Self::Mismatch => "Mismatch",
            Self::InvalidDescriptor => "InvalidDescriptor",
        }
    }
}

#[derive(Debug)]
struct BackendFacts {
    descriptor: BackendProcessDescriptor,
    catalog_manifest: Option<Arc<VerifiedCatalogManifest>>,
    announce_lease_valid: bool,
    announce_lease_expires_at: std::time::Instant,
    last_announce_ms: i64,
    exact_identity_verified: bool,
    reported_state: BackendReportedState,
    version_status: NodeVersionStatus,
    endpoint_owned: bool,
    /// An exact replacement has transferred this endpoint to another process.
    /// A stale old process may not reclaim it by announcing again.
    superseded: bool,
    num_cores: u32,
    admission_epoch_capability: Option<AdmissionEpochCapability>,
    last_heartbeat_ms: i64,
    missed_heartbeats: u32,
    scheduled_fragments: u64,
    last_err: Option<String>,
}

impl BackendFacts {
    fn node_state(&self) -> BackendNodeState {
        if self.eligible() {
            BackendNodeState::Active
        } else if self.announce_lease_valid
            && self.exact_identity_verified
            && self.endpoint_owned
            && self.reported_state == BackendReportedState::Draining
        {
            BackendNodeState::Draining
        } else {
            BackendNodeState::Inactive
        }
    }

    fn eligible(&self) -> bool {
        self.announce_lease_valid
            && self.exact_identity_verified
            && self.reported_state == BackendReportedState::Running
            && self.version_status == NodeVersionStatus::Match
            && self.endpoint_owned
            && self.admission_epoch_capability.is_some()
            && (self.descriptor.catalog_manifest().is_none() || self.catalog_manifest.is_some())
    }
}

struct TopologyState {
    timeout_retries: u32,
    revision: u64,
    terminal_error: Option<String>,
    // Primary index: a process is never inferred from an address.
    processes: BTreeMap<BackendProcessId, BackendFacts>,
    // Verified endpoint owner only. This is part of the eligibility predicate.
    endpoint_owners: BTreeMap<RuntimeEndpoint, BackendProcessId>,
    // Announce creates a pending replacement; exact pull transfers ownership.
    pending_endpoint_owners: BTreeMap<RuntimeEndpoint, BackendProcessId>,
}

#[derive(Clone, Copy)]
struct HeartbeatSignal {
    generation: u64,
    stopping: bool,
}

pub(crate) struct ClusterBackendService {
    state: Mutex<TopologyState>,
    node_version: NodeVersion,
    catalog_management_mode: Option<CatalogManagementMode>,
    heartbeat_interval: Duration,
    announce_lease_ttl: Duration,
    heartbeat_probe: Arc<HeartbeatProbe>,
    channel_invalidator: Arc<dyn Fn(BackendProcessId) + Send + Sync>,
    heartbeat_thread: Mutex<Option<JoinHandle<()>>>,
    heartbeat_round: Mutex<()>,
    heartbeat_signal: Mutex<HeartbeatSignal>,
    heartbeat_wake: Condvar,
    catalog_manifest_wake: Notify,
    catalog_manifest_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    topology_wake: Condvar,
    placement_revision: watch::Sender<u64>,
    process_epoch: watch::Sender<u64>,
    #[cfg(test)]
    _test_runtime_owner: Option<Arc<tokio::runtime::Runtime>>,
}

impl ClusterBackendService {
    pub(crate) fn announce_lease_ttl_ms(&self) -> u64 {
        self.announce_lease_ttl
            .as_millis()
            .try_into()
            .unwrap_or(u64::MAX)
    }

    pub(crate) fn required_catalog_manifest_version(&self) -> Option<&NodeVersion> {
        self.catalog_management_mode
            .is_some()
            .then_some(&self.node_version)
    }

    pub(crate) async fn open(
        config: ClusterBackendOpenConfig,
        runtime: Handle,
        data_runtime: FrontendDataRuntime,
    ) -> Result<Arc<Self>, String> {
        if config.role() == ClusterRole::Be {
            return Err("role=be must not open ClusterBackendService".to_string());
        }
        let heartbeat_runtime = data_runtime.clone();
        let manifest_runtime = data_runtime.clone();
        let heartbeat_timeout = config.heartbeat_interval();
        let required_manifest_version = config
            .catalog_management_mode
            .is_some()
            .then(|| config.node_version().clone());
        let catalog_limits =
            catalog_manifest::CatalogManifestFetchLimits::from_runtime(&data_runtime)?;
        let service = Arc::new(Self::new(
            &config,
            move |endpoint, process_id| {
                native_heartbeat(
                    &heartbeat_runtime,
                    process_id,
                    endpoint,
                    heartbeat_timeout,
                    required_manifest_version.as_ref(),
                )
            },
            move |process_id| data_runtime.invalidate_peer(process_id),
        ));
        let owner = Arc::clone(&service);
        *service.catalog_manifest_task.lock().unwrap() = Some(runtime.spawn(async move {
            owner
                .run_catalog_manifest_collector(
                    catalog_limits,
                    move |endpoint, request, deadline| {
                        let runtime = manifest_runtime.clone();
                        async move {
                            crate::native::transport::fetch_catalog_manifest_page(
                                &runtime, &endpoint, request, deadline,
                            )
                            .await
                        }
                    },
                )
                .await;
        }));
        // Only a BE can create its immutable ProcessId descriptor through
        // AnnounceBackend.
        service.publish_observation(false, false);
        Ok(service)
    }

    fn new<F, I>(config: &ClusterBackendOpenConfig, probe: F, invalidate_channel: I) -> Self
    where
        F: Fn(RuntimeEndpoint, BackendProcessId) -> HeartbeatOutcome + Send + Sync + 'static,
        I: Fn(BackendProcessId) + Send + Sync + 'static,
    {
        let (placement_revision, _) = watch::channel(0);
        let (process_epoch, _) = watch::channel(0);
        Self {
            state: Mutex::new(TopologyState {
                timeout_retries: config.heartbeat_timeout_retries(),
                revision: 0,
                terminal_error: None,
                processes: BTreeMap::new(),
                endpoint_owners: BTreeMap::new(),
                pending_endpoint_owners: BTreeMap::new(),
            }),
            node_version: config.node_version().clone(),
            catalog_management_mode: config.catalog_management_mode,
            heartbeat_interval: config.heartbeat_interval(),
            announce_lease_ttl: config.announce_lease_ttl(),
            heartbeat_probe: Arc::new(probe),
            channel_invalidator: Arc::new(invalidate_channel),
            heartbeat_thread: Mutex::new(None),
            heartbeat_round: Mutex::new(()),
            heartbeat_signal: Mutex::new(HeartbeatSignal {
                generation: 0,
                stopping: false,
            }),
            heartbeat_wake: Condvar::new(),
            catalog_manifest_wake: Notify::new(),
            catalog_manifest_task: Mutex::new(None),
            topology_wake: Condvar::new(),
            placement_revision,
            process_epoch,
            #[cfg(test)]
            _test_runtime_owner: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_transient_for_test(timeout_retries: u32) -> Self {
        let config = ClusterBackendOpenConfig::new(
            ClusterRole::Fe,
            NodeVersion::try_new("novarocks-00000071").unwrap(),
            Duration::from_millis(1),
            timeout_retries.max(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let runtime = Arc::new(
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .unwrap(),
        );
        let handle = runtime.handle().clone();
        let data_runtime = FrontendDataRuntime::new(handle);
        let heartbeat_timeout = config.heartbeat_interval();
        let mut service = Self::new(
            &config,
            move |endpoint, process_id| {
                native_heartbeat(&data_runtime, process_id, endpoint, heartbeat_timeout, None)
            },
            |_| {},
        );
        service._test_runtime_owner = Some(runtime);
        service
    }

    /// Announce establishes a lease and a pending candidate, never eligibility.
    pub(crate) fn record_announce(
        &self,
        descriptor: BackendProcessDescriptor,
        reported_state: BackendReportedState,
    ) -> Result<(), String> {
        let result = self.record_announce_inner(descriptor, reported_state);
        record_backend_announce(if result.is_ok() {
            "accepted"
        } else {
            "rejected"
        });
        result
    }

    fn record_announce_inner(
        &self,
        descriptor: BackendProcessDescriptor,
        reported_state: BackendReportedState,
    ) -> Result<(), String> {
        if self.required_catalog_manifest_version() == Some(descriptor.node_version())
            && descriptor.catalog_manifest().is_none()
        {
            return Err(
                "backend with the local node version omitted its catalog manifest commitment"
                    .into(),
            );
        }
        let endpoint = descriptor_runtime_endpoint(&descriptor)?;
        let process_id = descriptor.process_id();
        self.refresh_expired_announce_leases(std::time::Instant::now());
        let mut state = self
            .state
            .lock()
            .map_err(|_| "lock frontend topology failed".to_string())?;
        let before = revision_members(&state);
        let old = state.processes.get(&process_id);
        if old.is_some_and(|facts| facts.superseded) {
            return Err(format!(
                "announced backend process {process_id} was already superseded at its endpoint"
            ));
        }
        if old.is_some_and(|facts| facts.descriptor != descriptor) {
            return Err(format!(
                "announced backend process {process_id} changed its immutable descriptor"
            ));
        }
        let endpoint_owned = state.endpoint_owners.get(&endpoint) == Some(&process_id);
        let metrics_changed = !old.is_some_and(|facts| {
            facts.announce_lease_valid
                && facts.endpoint_owned == endpoint_owned
                && facts.reported_state
                    == latched_reported_state(facts.reported_state, reported_state)
        });
        let facts = state
            .processes
            .entry(process_id)
            .or_insert_with(|| BackendFacts {
                descriptor,
                catalog_manifest: None,
                announce_lease_valid: true,
                announce_lease_expires_at: std::time::Instant::now() + self.announce_lease_ttl,
                last_announce_ms: now_ms(),
                exact_identity_verified: false,
                reported_state,
                version_status: NodeVersionStatus::Unknown,
                endpoint_owned,
                superseded: false,
                num_cores: 0,
                admission_epoch_capability: None,
                last_heartbeat_ms: 0,
                missed_heartbeats: 0,
                scheduled_fragments: 0,
                last_err: None,
            });
        facts.announce_lease_valid = true;
        facts.announce_lease_expires_at = std::time::Instant::now() + self.announce_lease_ttl;
        facts.last_announce_ms = now_ms();
        facts.reported_state = latched_reported_state(facts.reported_state, reported_state);
        facts.endpoint_owned = endpoint_owned;
        if !endpoint_owned {
            state.pending_endpoint_owners.insert(endpoint, process_id);
        } else {
            state.pending_endpoint_owners.remove(&endpoint);
        }
        let changed = advance_if_membership_changed(&mut state, before)?;
        drop(state);
        if changed || metrics_changed {
            self.publish_observation(changed, false);
        }
        self.wake_heartbeat_manager();
        Ok(())
    }

    pub(crate) fn start_heartbeat_manager(self: &Arc<Self>) -> Result<(), String> {
        let mut thread = self
            .heartbeat_thread
            .lock()
            .map_err(|_| "lock frontend topology heartbeat thread failed".to_string())?;
        if thread.is_some() {
            return Ok(());
        }
        self.heartbeat_signal
            .lock()
            .map_err(|_| "lock frontend topology heartbeat signal failed".to_string())?
            .stopping = false;
        let service = Arc::clone(self);
        let interval = self.heartbeat_interval;
        *thread = Some(
            std::thread::Builder::new()
                .name("frontend-heartbeat-manager".to_string())
                .spawn(move || service.run_heartbeat_manager(interval))
                .map_err(|error| format!("spawn frontend heartbeat manager failed: {error}"))?,
        );
        Ok(())
    }

    pub(crate) async fn stop_heartbeat_manager_until(
        &self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        self.request_heartbeat_stop_for_process_exit()?;
        loop {
            let finished = self
                .heartbeat_thread
                .lock()
                .map_err(|_| "lock frontend topology heartbeat thread failed".to_string())?
                .as_ref()
                .is_none_or(std::thread::JoinHandle::is_finished);
            if finished {
                break;
            }
            if std::time::Instant::now() >= deadline {
                return Err(
                    "frontend heartbeat manager did not stop before the shared shutdown deadline"
                        .to_string(),
                );
            }
            tokio::time::sleep(
                Duration::from_millis(10)
                    .min(deadline.saturating_duration_since(std::time::Instant::now())),
            )
            .await;
        }
        let join = self
            .heartbeat_thread
            .lock()
            .map_err(|_| "lock frontend topology heartbeat thread failed".to_string())?
            .take();
        if let Some(join) = join {
            join.join()
                .map_err(|payload| format!("frontend heartbeat manager panicked: {payload:?}"))?;
        }
        self.join_catalog_manifest_collector_until(deadline).await?;
        Ok(())
    }

    pub(crate) fn request_heartbeat_stop_for_process_exit(&self) -> Result<(), String> {
        {
            let mut signal = self
                .heartbeat_signal
                .lock()
                .map_err(|_| "lock frontend topology heartbeat signal failed".to_string())?;
            signal.stopping = true;
            signal.generation = signal.generation.wrapping_add(1);
        }
        self.heartbeat_wake.notify_all();
        self.catalog_manifest_wake.notify_one();
        Ok(())
    }

    fn run_heartbeat_manager(&self, interval: Duration) {
        let mut observed_generation = 0;
        loop {
            if self.heartbeat_is_stopping() {
                return;
            }
            self.refresh_expired_announce_leases(std::time::Instant::now());
            {
                let _round = self
                    .heartbeat_round
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                for (process_id, endpoint) in self.heartbeat_rows() {
                    match (self.heartbeat_probe)(endpoint, process_id) {
                        HeartbeatOutcome::Ok {
                            descriptor,
                            reported_state,
                            num_cores,
                            admission_epoch_capability,
                            now_ms,
                        } => self.record_heartbeat_success(
                            process_id,
                            descriptor,
                            reported_state,
                            num_cores,
                            admission_epoch_capability,
                            now_ms,
                        ),
                        HeartbeatOutcome::Failed { err } => {
                            self.record_heartbeat_failure_with_error(process_id, err);
                        }
                    }
                }
            }
            let signal = self
                .heartbeat_signal
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if signal.stopping {
                return;
            }
            let signal = if signal.generation == observed_generation {
                self.heartbeat_wake
                    .wait_timeout_while(signal, interval, |s| {
                        !s.stopping && s.generation == observed_generation
                    })
                    .unwrap_or_else(|p| p.into_inner())
                    .0
            } else {
                signal
            };
            if signal.stopping {
                return;
            }
            observed_generation = signal.generation;
        }
    }

    fn heartbeat_rows(&self) -> Vec<(BackendProcessId, RuntimeEndpoint)> {
        let state = self.state.lock().unwrap();
        state
            .processes
            .iter()
            .filter(|(_, facts)| facts.announce_lease_valid)
            .map(|(id, facts)| (*id, facts.descriptor.control_endpoint().clone()))
            .collect()
    }
    fn heartbeat_is_stopping(&self) -> bool {
        self.heartbeat_signal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .stopping
    }
    fn wake_heartbeat_manager(&self) {
        let mut signal = self
            .heartbeat_signal
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        signal.generation = signal.generation.wrapping_add(1);
        drop(signal);
        self.heartbeat_wake.notify_all();
    }

    pub(crate) fn record_heartbeat_success(
        &self,
        process_id: BackendProcessId,
        descriptor: BackendProcessDescriptor,
        reported_state: BackendReportedState,
        num_cores: u32,
        admission_epoch_capability: AdmissionEpochCapability,
        now_ms: i64,
    ) {
        self.refresh_expired_announce_leases(std::time::Instant::now());
        let mut state = self.state.lock().unwrap();
        let before = revision_members(&state);
        let Some(announced) = state.processes.get(&process_id) else {
            record_backend_heartbeat("unknown_process");
            return;
        };
        let exact = descriptor == announced.descriptor;
        let version_status = if !exact {
            NodeVersionStatus::InvalidDescriptor
        } else if descriptor.node_version() == &self.node_version {
            NodeVersionStatus::Match
        } else {
            NodeVersionStatus::Mismatch
        };
        let entered_mismatch = version_status == NodeVersionStatus::Mismatch
            && announced.version_status != NodeVersionStatus::Mismatch;
        let reported_state = latched_reported_state(announced.reported_state, reported_state);
        let metrics_changed = announced.exact_identity_verified != exact
            || announced.reported_state != reported_state;
        let Ok(endpoint) = descriptor_runtime_endpoint(&announced.descriptor) else {
            return;
        };
        let transfer = announced.announce_lease_valid
            && version_status == NodeVersionStatus::Match
            && reported_state == BackendReportedState::Running
            && state.pending_endpoint_owners.get(&endpoint) == Some(&process_id);
        let old_owner = transfer
            .then(|| state.endpoint_owners.get(&endpoint).copied())
            .flatten();
        let replaced = transfer && old_owner.is_some_and(|old| old != process_id);
        if transfer {
            state.pending_endpoint_owners.remove(&endpoint);
            state.endpoint_owners.insert(endpoint.clone(), process_id);
            if let Some(old) = old_owner
                .filter(|old| *old != process_id)
                .and_then(|old| state.processes.get_mut(&old))
            {
                old.endpoint_owned = false;
                old.superseded = true;
                old.catalog_manifest = None;
            }
        }
        let endpoint_owned = state.endpoint_owners.get(&endpoint) == Some(&process_id);
        if let Some(facts) = state.processes.get_mut(&process_id) {
            facts.exact_identity_verified = exact;
            facts.reported_state = reported_state;
            facts.version_status = version_status;
            facts.endpoint_owned = endpoint_owned;
            facts.num_cores = num_cores;
            facts.admission_epoch_capability = Some(admission_epoch_capability);
            facts.last_heartbeat_ms = now_ms;
            facts.missed_heartbeats = 0;
            facts.last_err = None;
        }
        let changed = advance_if_membership_changed(&mut state, before).unwrap_or(false);
        drop(state);
        if replaced {
            (self.channel_invalidator)(old_owner.expect("replaced process has an old owner"));
        }
        if changed || metrics_changed || transfer {
            self.publish_observation(changed, replaced);
        }
        if entered_mismatch {
            tracing::warn!(
                %process_id,
                local_version = self.node_version.as_str(),
                observed_version = descriptor.node_version().as_str(),
                "Backend node version does not match the frontend"
            );
        }
        record_backend_heartbeat(if exact {
            "verified"
        } else {
            "identity_mismatch"
        });
        self.catalog_manifest_wake.notify_one();
    }

    #[cfg(test)]
    pub(crate) fn record_heartbeat_failure(&self, process_id: BackendProcessId) -> bool {
        self.record_heartbeat_failure_with_error(process_id, "heartbeat failed")
    }
    fn record_heartbeat_failure_with_error(
        &self,
        process_id: BackendProcessId,
        error: impl Into<String>,
    ) -> bool {
        record_backend_heartbeat("failed");
        self.refresh_expired_announce_leases(std::time::Instant::now());
        let mut state = self.state.lock().unwrap();
        let before = revision_members(&state);
        let timeout = state.timeout_retries;
        let Some(facts) = state.processes.get_mut(&process_id) else {
            return false;
        };
        facts.missed_heartbeats = facts.missed_heartbeats.saturating_add(1);
        facts.last_err = Some(error.into());
        let lost_identity = facts.exact_identity_verified && facts.missed_heartbeats >= timeout;
        if lost_identity {
            facts.exact_identity_verified = false;
        }
        let changed = advance_if_membership_changed(&mut state, before).unwrap_or(false);
        drop(state);
        // Loss affects future admission but is not a query failure event.
        if changed || lost_identity {
            self.publish_observation(changed, false);
        }
        self.catalog_manifest_wake.notify_one();
        changed
    }

    fn publish_observation(&self, placement_changed: bool, process_replaced: bool) {
        let revision = {
            let state = self.state.lock().unwrap();
            publish_backend_topology_metrics(metrics_snapshot(&state));
            state.revision
        };
        if placement_changed
            && self.placement_revision.send_if_modified(|published| {
                if *published >= revision {
                    return false;
                }
                *published = revision;
                true
            })
        {
            self.topology_wake.notify_all();
        }
        // An exact replacement is observable before its manifest makes it
        // eligible. In-flight attempts and future placement have separate inputs.
        if placement_changed || process_replaced {
            self.process_epoch
                .send_modify(|epoch| *epoch = epoch.saturating_add(1));
        }
    }

    fn refresh_expired_announce_leases(&self, now: std::time::Instant) {
        let mut state = self.state.lock().unwrap();
        let expiration = expire_announce_leases(&mut state, now);
        drop(state);
        if let Some(placement_changed) = expiration {
            self.publish_observation(placement_changed, false);
        }
    }

    fn snapshot_inner(&self) -> Result<BackendTopologySnapshot, BackendTopologyError> {
        let state = self
            .state
            .lock()
            .map_err(|_| BackendTopologyError::Unavailable {
                message: "lock frontend topology failed".to_string(),
            })?;
        if let Some(message) = &state.terminal_error {
            return Err(BackendTopologyError::Unavailable {
                message: message.clone(),
            });
        }
        self.snapshot_from_state(&state)
    }

    fn snapshot_from_state(
        &self,
        state: &TopologyState,
    ) -> Result<BackendTopologySnapshot, BackendTopologyError> {
        let snapshot = BackendTopologySnapshot::try_new(state.revision, live_targets(state))?;
        match self.catalog_management_mode {
            Some(mode) => snapshot.with_catalog_management_mode(mode),
            None => Ok(snapshot),
        }
    }

    /// Captures all projected fields under the same topology observation.
    pub fn backend_rows(&self) -> Result<Vec<BackendTopologyRow>, String> {
        self.observe_backend_processes(|state| {
            state
                .processes
                .iter()
                .map(|(process_id, facts)| {
                    let endpoint = facts.descriptor.endpoint();
                    BackendTopologyRow {
                        process_id: process_id.to_string(),
                        endpoint: format!("{}:{}", endpoint.host(), endpoint.port()),
                        lease_valid: facts.announce_lease_valid,
                        identity_verified: facts.exact_identity_verified,
                        reported_state: format!("{:?}", facts.reported_state),
                        endpoint_owned: facts.endpoint_owned,
                        eligible: facts.eligible(),
                        scheduled_fragments: facts.scheduled_fragments,
                        last_announce_ms: facts.last_announce_ms,
                        last_heartbeat_ms: facts.last_heartbeat_ms,
                        build_identity: facts.descriptor.build_identity().to_string(),
                        node_version: facts.descriptor.node_version().as_str().to_owned(),
                        version_status: facts.version_status.as_str(),
                        diagnostic_status: diagnostic_status(facts),
                        status_detail: status_detail(facts, &self.node_version),
                    }
                })
                .collect()
        })
    }

    /// Provides borrowed node facts for bounded statement-local projection.
    /// The visitor runs synchronously while the topology observation is held.
    pub(crate) fn visit_backend_nodes<E>(
        &self,
        mut visit: impl FnMut(BackendNodeFacts<'_>) -> Result<(), E>,
    ) -> Result<Result<(), E>, String> {
        self.observe_backend_processes(|state| {
            state
                .processes
                .iter()
                .filter(|(_, facts)| facts.version_status == NodeVersionStatus::Match)
                .try_for_each(|(&process_id, facts)| {
                    visit(BackendNodeFacts {
                        process_id,
                        node_version: facts.descriptor.node_version().as_str(),
                        http_uri: None,
                        state: facts.node_state(),
                    })
                })
        })
    }

    fn observe_backend_processes<T>(
        &self,
        observe: impl FnOnce(&TopologyState) -> T,
    ) -> Result<T, String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "lock frontend topology failed".to_string())?;
        let expiration = expire_announce_leases(&mut state, std::time::Instant::now());
        let observation = observe(&state);
        drop(state);
        if let Some(placement_changed) = expiration {
            self.publish_observation(placement_changed, false);
        }
        Ok(observation)
    }

    fn cluster_snapshot_inner(&self) -> BackendClusterSnapshot {
        let state = self.state.lock().expect("frontend topology lock poisoned");
        BackendClusterSnapshot::new(
            self.node_version.clone(),
            state.revision,
            state
                .processes
                .values()
                .filter(|facts| facts.eligible())
                .count(),
        )
    }
}

impl BackendClusterSnapshotReader for ClusterBackendService {
    fn backend_cluster_snapshot(&self) -> BackendClusterSnapshot {
        self.refresh_expired_announce_leases(std::time::Instant::now());
        self.cluster_snapshot_inner()
    }

    fn backend_rows(&self) -> Result<Vec<BackendTopologyRow>, String> {
        ClusterBackendService::backend_rows(self)
    }
}

impl BackendTopologyPort for ClusterBackendService {
    fn snapshot(&self) -> Result<BackendTopologySnapshot, BackendTopologyError> {
        self.refresh_expired_announce_leases(std::time::Instant::now());
        self.snapshot_inner()
    }

    fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.placement_revision.subscribe()
    }
    fn validate_snapshot(
        &self,
        expected: &BackendTopologySnapshot,
    ) -> Result<(), BackendTopologyValidationError> {
        self.refresh_expired_announce_leases(std::time::Instant::now());
        let current = self
            .snapshot_inner()
            .map_err(BackendTopologyValidationError::Unavailable)?;
        // Not plain equality: each target also carries the admission capability
        // its backend last published, and that advances as the backend's ledger
        // does. A plan is frozen against where it runs, not against how far
        // those ledgers have got since.
        if current.places_the_same_work_as(expected) {
            return Ok(());
        }
        // A revision advance is not sufficient evidence to retry an attempt.
        // Preserve the exact captured process evidence when a planned target
        // disappeared or was replaced, so the pre-ready coordinator can make
        // its one bounded whole-round retry decision without parsing a
        // transport error.
        for expected_target in expected.targets() {
            let expected_process_id = expected_target.process_id().map_err(|_| {
                BackendTopologyValidationError::ContentChangedWithoutRevision {
                    revision: expected.revision(),
                }
            })?;
            let Some(current_target) = current.target(expected_target.backend_idx()) else {
                return Err(BackendTopologyValidationError::TargetMissing {
                    backend_idx: expected_target.backend_idx(),
                    captured_generation: expected_process_id,
                    captured_revision: expected.revision(),
                    current_revision: current.revision(),
                });
            };
            let current_process_id = current_target.process_id().map_err(|_| {
                BackendTopologyValidationError::ContentChangedWithoutRevision {
                    revision: current.revision(),
                }
            })?;
            if current_process_id != expected_process_id {
                return Err(BackendTopologyValidationError::GenerationChanged {
                    backend_idx: expected_target.backend_idx(),
                    captured_generation: expected_process_id,
                    current_generation: current_process_id,
                    captured_revision: expected.revision(),
                    current_revision: current.revision(),
                });
            }
        }
        if current.revision() != expected.revision() {
            return Err(BackendTopologyValidationError::RevisionChanged {
                captured_revision: expected.revision(),
                current_revision: current.revision(),
            });
        }
        Err(
            BackendTopologyValidationError::ContentChangedWithoutRevision {
                revision: current.revision(),
            },
        )
    }

    fn wait_for_eligible_after(
        &self,
        revision: u64,
        deadline: std::time::Instant,
    ) -> Result<BackendTopologySnapshot, BackendTopologyError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| BackendTopologyError::Unavailable {
                message: "lock frontend topology failed".to_string(),
            })?;
        loop {
            if let Some(message) = &state.terminal_error {
                return Err(BackendTopologyError::Unavailable {
                    message: message.clone(),
                });
            }
            let snapshot = self.snapshot_from_state(&state)?;
            if snapshot.revision() > revision && !snapshot.targets().is_empty() {
                return Ok(snapshot);
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(BackendTopologyError::Unavailable {
                    message: format!(
                        "timed out waiting for an eligible backend topology revision after {revision}"
                    ),
                });
            }
            let (next, _) = self
                .topology_wake
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .expect("frontend topology wait lock");
            state = next;
        }
    }
    fn record_successful_stage(&self, backend_idx: usize, fragment_count: usize) {
        let mut state = self.state.lock().unwrap();
        let process_id = live_targets(&state)
            .get(backend_idx)
            .and_then(|target| target.process_id().ok());
        if let Some(facts) = process_id.and_then(|id| state.processes.get_mut(&id)) {
            facts.scheduled_fragments = facts
                .scheduled_fragments
                .saturating_add(fragment_count as u64);
        }
        crate::topology_metrics::record_successful_stage(backend_idx, fragment_count);
    }
}

impl BackendProcessObservationPort for ClusterBackendService {
    fn subscribe_process_changes(&self) -> watch::Receiver<u64> {
        self.process_epoch.subscribe()
    }

    fn observe_process_at_endpoint(
        &self,
        expected_process: BackendProcessId,
        expected_endpoint: &RuntimeEndpoint,
    ) -> Result<BackendProcessObservation, BackendTopologyError> {
        self.refresh_expired_announce_leases(std::time::Instant::now());
        let state = self
            .state
            .lock()
            .map_err(|_| BackendTopologyError::Unavailable {
                message: "lock frontend topology failed".to_string(),
            })?;
        if let Some(message) = &state.terminal_error {
            return Err(BackendTopologyError::Unavailable {
                message: message.clone(),
            });
        }
        let Some(current_process) = state.endpoint_owners.get(expected_endpoint).copied() else {
            return Ok(BackendProcessObservation::Unobservable);
        };
        if current_process != expected_process {
            return Ok(BackendProcessObservation::Replaced { current_process });
        }
        Ok(
            if state
                .processes
                .get(&expected_process)
                .is_some_and(BackendFacts::eligible)
            {
                BackendProcessObservation::Current
            } else {
                BackendProcessObservation::Unobservable
            },
        )
    }
}

fn latched_reported_state(
    current: BackendReportedState,
    observed: BackendReportedState,
) -> BackendReportedState {
    if current == BackendReportedState::Draining || observed == BackendReportedState::Draining {
        BackendReportedState::Draining
    } else {
        observed
    }
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(i64::MAX)
}

fn diagnostic_status(facts: &BackendFacts) -> String {
    let mut states = Vec::new();
    if !facts.announce_lease_valid {
        states.push("Stale");
    }
    if !facts.exact_identity_verified {
        states.push("Lost");
    }
    if facts.reported_state == BackendReportedState::Draining {
        states.push("Draining");
    }
    match facts.version_status {
        NodeVersionStatus::Mismatch => states.push("VersionMismatch"),
        NodeVersionStatus::Unknown => states.push("VersionUnknown"),
        NodeVersionStatus::InvalidDescriptor => states.push("InvalidDescriptor"),
        NodeVersionStatus::Match => {}
    }
    if facts.superseded {
        states.push("Replaced");
    } else if facts.version_status == NodeVersionStatus::Match
        && facts.descriptor.catalog_manifest().is_some()
        && facts.catalog_manifest.is_none()
    {
        states.push("CatalogManifestPending");
    }
    if states.is_empty() {
        "Live".to_string()
    } else {
        states.join("|")
    }
}

fn status_detail(facts: &BackendFacts, local_version: &NodeVersion) -> String {
    if facts.version_status == NodeVersionStatus::Mismatch {
        let observed = facts.descriptor.node_version();
        let detail = format!(
            "node version mismatch (local {}, observed {})",
            local_version.as_str(),
            observed.as_str()
        );
        return match &facts.last_err {
            Some(error) => format!("{error}. {detail}"),
            None => detail,
        };
    }

    facts.last_err.clone().unwrap_or_else(|| {
        match facts.version_status {
            NodeVersionStatus::Unknown => "awaiting exact heartbeat",
            NodeVersionStatus::InvalidDescriptor => "heartbeat descriptor does not match announce",
            NodeVersionStatus::Match | NodeVersionStatus::Mismatch => "",
        }
        .to_owned()
    })
}

fn descriptor_runtime_endpoint(
    descriptor: &BackendProcessDescriptor,
) -> Result<RuntimeEndpoint, String> {
    Ok(descriptor.endpoint().clone())
}
fn live_targets(state: &TopologyState) -> Vec<LiveBackendTarget> {
    state
        .endpoint_owners
        .values()
        .filter_map(|process_id| state.processes.get(process_id))
        .filter(|facts| facts.eligible())
        .enumerate()
        .map(|(membership_ordinal, facts)| {
            let target = LiveBackendTarget::new(
                membership_ordinal,
                facts.descriptor.clone(),
                facts
                    .admission_epoch_capability
                    .expect("eligible backend has an admission epoch capability"),
            );
            match &facts.catalog_manifest {
                Some(manifest) => target
                    .with_catalog_manifest(Arc::clone(manifest))
                    .expect("the topology owner validates a manifest before publishing"),
                None => target,
            }
        })
        .collect()
}
fn expire_announce_leases(state: &mut TopologyState, now: std::time::Instant) -> Option<bool> {
    let expired =
        |facts: &BackendFacts| facts.announce_lease_valid && facts.announce_lease_expires_at <= now;
    if !state.processes.values().any(expired) {
        return None;
    }
    let before = revision_members(state);
    for facts in state.processes.values_mut().filter(|facts| expired(facts)) {
        facts.announce_lease_valid = false;
        facts.catalog_manifest = None;
    }
    Some(advance_if_membership_changed(state, before).unwrap_or(false))
}

fn metrics_snapshot(state: &TopologyState) -> BackendTopologyMetricsSnapshot {
    let mut metrics = BackendTopologyMetricsSnapshot {
        entries: state.processes.len(),
        revision: state.revision,
        ..BackendTopologyMetricsSnapshot::default()
    };
    for facts in state.processes.values() {
        metrics.announce_lease_valid += usize::from(facts.announce_lease_valid);
        metrics.identity_verified += usize::from(facts.exact_identity_verified);
        match facts.reported_state {
            BackendReportedState::Running => metrics.reported_running += 1,
            BackendReportedState::Draining => metrics.reported_draining += 1,
        }
        metrics.endpoint_owned += usize::from(facts.endpoint_owned);
        metrics.endpoint_unowned += usize::from(!facts.endpoint_owned);
        if facts.eligible() {
            metrics.eligible += 1;
        }
    }
    metrics
}
/// A topology revision advances only when the current placement set changes.
fn advance_if_membership_changed(
    state: &mut TopologyState,
    before: BTreeSet<(BackendProcessId, RuntimeEndpoint)>,
) -> Result<bool, String> {
    if before == revision_members(state) {
        return Ok(false);
    }
    if let Some(message) = &state.terminal_error {
        return Err(message.clone());
    }
    state.revision = state.revision.checked_add(1).ok_or_else(|| {
        let message = "frontend topology revision space is exhausted".to_string();
        state.terminal_error = Some(message.clone());
        message
    })?;
    Ok(true)
}

// Design: ADR-0152 (docs/adr/ADR-0152-admission-capability-is-a-ledger-frontier.md)
/// Who this frontend may place work on, as a comparable set.
///
/// The revision advances when this changes, and a plan frozen against an older
/// revision is refused -- so what belongs here is what would make a frozen
/// placement wrong: which eligible process, at which endpoint.
///
/// A backend's admission capability is deliberately not part of it. It is not
/// a fact about membership but about how far that backend's admission ledger
/// has advanced, and it moves continuously: including it made every ledger
/// reclaim look like the cluster had changed shape, which failed in-flight
/// attempts that had placed work on a backend that never went anywhere.
/// Whether a backend has *reported* a capability at all still counts, through
/// `eligible()`; a backend that has not is not placeable.
/// The value itself is read fresh from live state whenever a snapshot is taken.
fn revision_members(state: &TopologyState) -> BTreeSet<(BackendProcessId, RuntimeEndpoint)> {
    state
        .processes
        .iter()
        .filter(|(_, facts)| facts.eligible())
        .map(|(&id, facts)| (id, facts.descriptor.endpoint().clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{BackendClusterSnapshotReader, ClusterBackendService, NodeVersionStatus};
    use novarocks_execution::task_execution::AdmissionEpochCapability;
    use novarocks_execution_contract::membership::NodeVersion;
    use novarocks_execution_contract::{
        BackendProcessDescriptor, BackendReportedState, RuntimeEndpoint,
    };
    use novarocks_query_application::api::{
        BackendProcessObservation, BackendProcessObservationPort, BackendTopologyPort,
    };
    use novarocks_types::BackendProcessId;
    use std::net::SocketAddr;
    use std::sync::Arc;
    fn descriptor(endpoint: SocketAddr) -> BackendProcessDescriptor {
        descriptor_with(
            endpoint,
            "fixture-build",
            NodeVersion::try_new("novarocks-00000071").unwrap(),
        )
    }

    fn descriptor_with(
        endpoint: SocketAddr,
        build_identity: impl Into<String>,
        node_version: NodeVersion,
    ) -> BackendProcessDescriptor {
        let process = BackendProcessId::new_v7();
        BackendProcessDescriptor::try_new(
            process,
            RuntimeEndpoint::new(endpoint.ip().to_string(), i32::from(endpoint.port())).unwrap(),
            RuntimeEndpoint::new(format!("control-{process}.test.invalid"), 19061).unwrap(),
            "test",
            build_identity,
            node_version,
            4096,
        )
        .unwrap()
    }
    fn verify(service: &ClusterBackendService, descriptor: &BackendProcessDescriptor) {
        service.record_heartbeat_success(
            descriptor.process_id(),
            descriptor.clone(),
            BackendReportedState::Running,
            2,
            AdmissionEpochCapability::try_from_bytes([0x61; 16]).expect("nonzero epoch"),
            1,
        );
    }

    #[test]
    fn heartbeat_rows_use_control_without_changing_data_endpoint_ownership() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let announced = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(announced.clone(), BackendReportedState::Running)
            .unwrap();
        assert_eq!(
            service.heartbeat_rows(),
            vec![(announced.process_id(), announced.control_endpoint().clone())]
        );
        assert_eq!(
            super::descriptor_runtime_endpoint(&announced).unwrap(),
            *announced.endpoint()
        );
        verify(&service, &announced);
        let snapshot = service.snapshot().unwrap();
        assert_eq!(
            snapshot.targets()[0].endpoint().unwrap(),
            *announced.endpoint()
        );
        assert_eq!(snapshot.targets()[0].descriptor(), &announced);
    }

    #[test]
    fn changed_control_endpoint_conflicts_with_announce_and_cannot_verify_eligibility() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let announced = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(announced.clone(), BackendReportedState::Running)
            .unwrap();
        let changed = BackendProcessDescriptor::try_new(
            announced.process_id(),
            announced.endpoint().clone(),
            RuntimeEndpoint::new("changed-control.test.invalid", 19062).unwrap(),
            announced.deployment_id(),
            announced.build_identity(),
            announced.node_version().clone(),
            announced.preparing_positions(),
        )
        .unwrap();
        assert!(
            service
                .record_announce(changed.clone(), BackendReportedState::Running)
                .unwrap_err()
                .contains("immutable descriptor")
        );
        verify(&service, &changed);
        assert!(service.snapshot().unwrap().targets().is_empty());
        assert_eq!(
            service.heartbeat_rows(),
            vec![(announced.process_id(), announced.control_endpoint().clone())]
        );
        verify(&service, &announced);
        assert_eq!(
            service.snapshot().unwrap().targets()[0].descriptor(),
            &announced
        );
    }

    #[tokio::test]
    async fn shared_deadline_retains_the_same_heartbeat_join_for_retry() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let join = std::thread::spawn(move || {
            release_rx.recv().expect("release heartbeat test worker");
        });
        *service.heartbeat_thread.lock().unwrap() = Some(join);

        let error = service
            .stop_heartbeat_manager_until(
                std::time::Instant::now() + std::time::Duration::from_millis(20),
            )
            .await
            .expect_err("stuck heartbeat worker must honor the shared deadline");
        assert!(error.contains("shared shutdown deadline"));
        assert!(service.heartbeat_thread.lock().unwrap().is_some());

        release_tx.send(()).unwrap();
        service
            .stop_heartbeat_manager_until(
                std::time::Instant::now() + std::time::Duration::from_secs(1),
            )
            .await
            .expect("retry joins the retained heartbeat worker");
        assert!(service.heartbeat_thread.lock().unwrap().is_none());
        tokio::task::spawn_blocking(move || drop(service))
            .await
            .unwrap();
    }

    #[test]
    fn announcement_is_not_eligible_until_exact_pull() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let descriptor = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        assert!(service.snapshot().unwrap().targets().is_empty());
        verify(&service, &descriptor);
        assert_eq!(service.snapshot().unwrap().targets().len(), 1);
    }

    /// A backend's admission capability advances as its ledger does. The next
    /// snapshot carries the new value, and the revision does not move: nothing
    /// about where this frontend may place work has changed.
    ///
    /// The revision is what a frozen plan is checked against, so advancing it
    /// here would fail every attempt already in flight on a backend that never
    /// went anywhere -- and a busy backend advances its ledger many times a
    /// second.
    #[test]
    fn a_new_admission_capability_is_published_without_advancing_the_revision() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let descriptor = descriptor("127.0.0.1:9079".parse().unwrap());
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &descriptor);
        let first = service.snapshot().expect("first eligible snapshot");
        let first_revision = first.revision();
        let first_epoch = first.targets()[0].admission_epoch_capability();
        let next_epoch =
            AdmissionEpochCapability::try_from_bytes([0x62; 16]).expect("nonzero next epoch");

        service.record_heartbeat_success(
            descriptor.process_id(),
            descriptor,
            BackendReportedState::Running,
            2,
            next_epoch,
            2,
        );

        let second = service.snapshot().expect("rotated eligible snapshot");
        assert_eq!(
            second.revision(),
            first_revision,
            "a ledger advancing is not the cluster changing shape"
        );
        assert_ne!(first_epoch, next_epoch);
        assert_eq!(
            second.targets()[0].admission_epoch_capability(),
            next_epoch,
            "the snapshot still hands out the capability the backend last published"
        );
    }

    #[test]
    fn a_mismatched_backend_does_not_change_placement_or_its_watch() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let current = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(current.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &current);
        let placement = service.snapshot().unwrap();
        let mut changes = service.subscribe_changes();

        let foreign = descriptor_with(
            "127.0.0.1:9070".parse().unwrap(),
            "foreign-version-build",
            NodeVersion::try_new("novarocks-00000072").unwrap(),
        );
        service
            .record_announce(foreign.clone(), BackendReportedState::Running)
            .unwrap();
        for _ in 0..2 {
            verify(&service, &foreign);
            assert!(!changes.has_changed().unwrap());
        }

        assert!(!service.record_heartbeat_failure(foreign.process_id()));
        let row = service
            .backend_rows()
            .unwrap()
            .into_iter()
            .find(|row| row.process_id == foreign.process_id().to_string())
            .unwrap();
        assert!(!row.eligible);
        assert_eq!(row.version_status, "Mismatch");
        assert_eq!(row.node_version, "novarocks-00000072");
        assert_eq!(row.build_identity, "foreign-version-build");
        assert!(row.status_detail.contains("heartbeat failed"));
        assert!(row.status_detail.contains("local novarocks-00000071"));
        assert!(row.status_detail.contains("observed novarocks-00000072"));

        {
            let mut state = service.state.lock().unwrap();
            state
                .processes
                .get_mut(&foreign.process_id())
                .unwrap()
                .announce_lease_expires_at = std::time::Instant::now();
        }
        let cluster = service.backend_cluster_snapshot();
        assert_eq!(cluster.node_version().as_str(), "novarocks-00000071");
        assert_eq!(cluster.eligible_backend_count(), 1);
        assert_eq!(cluster.topology_revision(), placement.revision());
        assert!(
            service
                .snapshot()
                .unwrap()
                .places_the_same_work_as(&placement)
        );
        assert!(!changes.has_changed().unwrap());

        let mut visible = Vec::new();
        service
            .visit_backend_nodes(|node| {
                visible.push((node.process_id, node.node_version.to_owned()));
                Ok::<_, std::convert::Infallible>(())
            })
            .unwrap()
            .unwrap();
        assert_eq!(
            visible,
            [(current.process_id(), "novarocks-00000071".to_owned())]
        );

        let replacement = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(replacement.clone(), BackendReportedState::Running)
            .unwrap();
        assert!(!changes.has_changed().unwrap());
        verify(&service, &replacement);
        let changed = service.snapshot().unwrap();
        assert_eq!(changed.revision(), placement.revision() + 1);
        let [target] = changed.targets() else {
            panic!("the replacement owns the data endpoint");
        };
        assert_eq!(target.process_id(), Ok(replacement.process_id()));
        assert_eq!(*changes.borrow_and_update(), changed.revision());
    }

    #[test]
    fn wait_for_eligible_after_requires_a_new_verified_revision() {
        let service = Arc::new(ClusterBackendService::new_transient_for_test(1));
        let revision = service.snapshot().expect("initial snapshot").revision();
        let waiter = {
            let service = Arc::clone(&service);
            std::thread::spawn(move || {
                service.wait_for_eligible_after(
                    revision,
                    std::time::Instant::now() + std::time::Duration::from_secs(1),
                )
            })
        };
        let descriptor = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &descriptor);

        let snapshot = waiter
            .join()
            .expect("topology waiter must not panic")
            .expect("new verified backend must wake waiter");
        assert!(snapshot.revision() > revision);
        assert_eq!(
            snapshot.targets()[0].process_id().unwrap(),
            descriptor.process_id()
        );
    }
    #[test]
    fn replacement_is_pending_until_exact_pull_transfers_eligibility() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let endpoint = "127.0.0.1:9070".parse().unwrap();
        let old = descriptor(endpoint);
        service
            .record_announce(old.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &old);
        let new = descriptor(endpoint);
        service
            .record_announce(new.clone(), BackendReportedState::Running)
            .unwrap();
        assert_eq!(
            service.snapshot().unwrap().targets()[0]
                .process_id()
                .unwrap(),
            old.process_id()
        );
        verify(&service, &new);
        assert_eq!(
            service.snapshot().unwrap().targets()[0]
                .process_id()
                .unwrap(),
            new.process_id()
        );
    }

    #[test]
    fn exact_process_replacement_closes_an_unobservable_endpoint_owner() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let endpoint = "127.0.0.1:9070".parse().unwrap();
        let old = descriptor(endpoint);
        let old_process = old.process_id();
        let runtime_endpoint = super::descriptor_runtime_endpoint(&old).unwrap();
        service
            .record_announce(old.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &old);
        assert_eq!(
            service
                .observe_process_at_endpoint(old_process, &runtime_endpoint)
                .unwrap(),
            BackendProcessObservation::Current
        );

        assert!(service.record_heartbeat_failure(old_process));
        assert_eq!(
            service
                .observe_process_at_endpoint(old_process, &runtime_endpoint)
                .unwrap(),
            BackendProcessObservation::Unobservable
        );

        let replacement = descriptor(endpoint);
        let replacement_process = replacement.process_id();
        service
            .record_announce(replacement.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &replacement);
        assert_eq!(
            service
                .observe_process_at_endpoint(old_process, &runtime_endpoint)
                .unwrap(),
            BackendProcessObservation::Replaced {
                current_process: replacement_process,
            }
        );
    }

    #[test]
    fn live_backend_ordinals_follow_verified_endpoints_across_replacement() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let higher_endpoint = descriptor("127.0.0.1:9071".parse().unwrap());
        let lower_endpoint = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(higher_endpoint.clone(), BackendReportedState::Running)
            .expect("announce higher endpoint");
        service
            .record_announce(lower_endpoint.clone(), BackendReportedState::Running)
            .expect("announce lower endpoint");
        verify(&service, &higher_endpoint);
        verify(&service, &lower_endpoint);

        let before = service
            .snapshot()
            .expect("initial endpoint-ordered snapshot");
        assert_eq!(
            before.targets()[0]
                .process_id()
                .expect("lower endpoint process"),
            lower_endpoint.process_id()
        );
        assert_eq!(
            before.targets()[1]
                .process_id()
                .expect("higher endpoint process"),
            higher_endpoint.process_id()
        );

        let replacement = descriptor("127.0.0.1:9071".parse().unwrap());
        service
            .record_announce(replacement.clone(), BackendReportedState::Running)
            .expect("announce endpoint replacement");
        verify(&service, &replacement);

        let after = service
            .snapshot()
            .expect("replacement endpoint-ordered snapshot");
        assert_eq!(
            after.targets()[0]
                .process_id()
                .expect("lower endpoint process"),
            lower_endpoint.process_id()
        );
        assert_eq!(
            after.targets()[1]
                .process_id()
                .expect("replacement process"),
            replacement.process_id()
        );
    }

    #[test]
    fn replacement_reports_the_captured_process_generation_not_only_revision_drift() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let endpoint = "127.0.0.1:9070".parse().unwrap();
        let old = descriptor(endpoint);
        service
            .record_announce(old.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &old);
        let captured = service.snapshot().unwrap();

        let replacement = descriptor(endpoint);
        service
            .record_announce(replacement.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &replacement);

        assert!(matches!(
            service.validate_snapshot(&captured),
            Err(novarocks_query_application::api::BackendTopologyValidationError::GenerationChanged {
                backend_idx: 0,
                captured_generation,
                current_generation,
                ..
            }) if captured_generation == old.process_id()
                && current_generation == replacement.process_id()
        ));
    }
    #[test]
    fn heartbeat_loss_never_sends_unavailable() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let descriptor = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &descriptor);
        assert!(service.record_heartbeat_failure(descriptor.process_id()));
        assert!(service.snapshot().unwrap().targets().is_empty());
    }

    #[test]
    fn announce_lease_expiry_removes_only_new_query_eligibility() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let descriptor = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &descriptor);
        let revision = service.snapshot().unwrap().revision();

        service.refresh_expired_announce_leases(
            std::time::Instant::now() + std::time::Duration::from_secs(2),
        );
        let snapshot = service.snapshot().unwrap();
        assert!(snapshot.targets().is_empty());
        assert_eq!(snapshot.revision(), revision + 1);
    }

    #[test]
    fn draining_is_monotonic_across_later_running_observations() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let descriptor = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &descriptor);

        service
            .record_announce(descriptor.clone(), BackendReportedState::Draining)
            .unwrap();
        service.record_heartbeat_success(
            descriptor.process_id(),
            descriptor,
            BackendReportedState::Running,
            2,
            AdmissionEpochCapability::try_from_bytes([0x61; 16]).expect("nonzero epoch"),
            2,
        );

        assert!(service.snapshot().unwrap().targets().is_empty());
        assert_eq!(
            service
                .state
                .lock()
                .unwrap()
                .processes
                .values()
                .next()
                .unwrap()
                .reported_state,
            BackendReportedState::Draining
        );
    }
    /// The management topology barrier reads these typed live facts. An empty
    /// status detail is required alongside eligibility and both identities.
    struct BarrierRow {
        process_id: String,
        diagnostic_status: String,
        eligible: bool,
        build_identity: String,
        node_version: String,
        status_detail: String,
    }

    impl BarrierRow {
        fn is_eligible_live(&self) -> bool {
            self.diagnostic_status == "Live"
                && self.eligible
                && !self.build_identity.is_empty()
                && !self.node_version.is_empty()
                && self.status_detail.is_empty()
        }
    }

    fn barrier_rows(service: &ClusterBackendService) -> Vec<BarrierRow> {
        service
            .backend_rows()
            .expect("typed topology projection")
            .into_iter()
            .map(|row| BarrierRow {
                process_id: row.process_id,
                diagnostic_status: row.diagnostic_status,
                eligible: row.eligible,
                build_identity: row.build_identity,
                node_version: row.node_version,
                status_detail: row.status_detail,
            })
            .collect()
    }

    /// What the frontend's exact refusal of a heartbeat aimed at a retired
    /// process id looks like by the time it reaches `StatusDetail`.
    const REFUSED_RETIRED_HEARTBEAT: &str = "heartbeat rpc failed: status: FailedPrecondition, \
         message: \"heartbeat expected backend process id does not match this backend\"";

    #[test]
    fn a_same_endpoint_replacement_leaves_the_barrier_projection_clean() {
        // A replaced backend permanently plants that refusal in this
        // projection. The frontend keeps heartbeating a retired process id for
        // as long as its announce lease lives, the process that now owns the
        // listener refuses it by exact identity, and the text lands in
        // `BackendFacts::last_err` -- which is never pruned and clears only on
        // that same process id's next *successful* heartbeat, something a
        // retired process can never produce again.
        //
        // So the question this settles is not whether the text appears. It is
        // where it lands: on the retired row, which the barrier must not count,
        // and never on the replacement, which it must. Without this the only
        // place the contract is written down is the harness's own two fixtures,
        // which pin the endpoints of the transition and not the state a real
        // replacement is left in.
        //
        // Two retries, because that is the cross-process fixture's
        // `heartbeat_timeout_retries`. It matters: one missed heartbeat sets
        // `last_err` without clearing `exact_identity_verified`, so a row can
        // be Live, Eligible and carrying a detail all at once. That has to be a
        // window the replacement closes rather than the resting state.
        let service = ClusterBackendService::new_transient_for_test(2);
        let endpoints = ["127.0.0.1:9070", "127.0.0.1:9071", "127.0.0.1:9072"];
        let announced = endpoints
            .iter()
            .map(|endpoint| {
                let descriptor = descriptor(endpoint.parse().expect("test endpoint"));
                service
                    .record_announce(descriptor.clone(), BackendReportedState::Running)
                    .expect("announce backend");
                verify(&service, &descriptor);
                descriptor
            })
            .collect::<Vec<_>>();
        assert_eq!(
            barrier_rows(&service)
                .iter()
                .filter(|row| row.is_eligible_live())
                .count(),
            endpoints.len(),
            "a verified 1FE+3BE cluster must satisfy the barrier before anything is replaced"
        );

        // The replaced process's first refused heartbeat. Under two retries
        // this does not yet retire it, which is the ambiguous window.
        let retired = announced[0].process_id();
        service.record_heartbeat_failure_with_error(retired, REFUSED_RETIRED_HEARTBEAT);
        let during = barrier_rows(&service);
        let retired_row = during
            .iter()
            .find(|row| row.process_id == retired.to_string())
            .expect("the retired process is retained");
        assert_eq!(
            retired_row.diagnostic_status, "Live",
            "a single missed heartbeat may not retire a backend: loss affects future \
             admission, not an attempt in flight"
        );
        assert!(
            retired_row.eligible,
            "eligibility survives one missed heartbeat by design"
        );
        assert_eq!(
            retired_row.status_detail, REFUSED_RETIRED_HEARTBEAT,
            "the refusal is published as this row's StatusDetail"
        );
        assert_eq!(
            during.iter().filter(|row| row.is_eligible_live()).count(),
            endpoints.len() - 1,
            "the barrier reads a Live row carrying a current error as not countable, so \
             the window is one backend short and must be transient"
        );

        // The replacement announces on the same endpoint and passes its own
        // exact pull, which is what transfers endpoint ownership and supersedes
        // the retired process.
        let replacement = descriptor(endpoints[0].parse().expect("test endpoint"));
        service
            .record_announce(replacement.clone(), BackendReportedState::Running)
            .expect("announce replacement");
        verify(&service, &replacement);

        let after = barrier_rows(&service);
        let live = after
            .iter()
            .filter(|row| row.is_eligible_live())
            .collect::<Vec<_>>();
        assert_eq!(
            live.len(),
            endpoints.len(),
            "the barrier must count the whole cluster again once the replacement is verified"
        );
        assert!(
            live.iter().all(|row| row.status_detail.is_empty()),
            "no backend the barrier counts may carry a status detail"
        );
        assert!(
            live.iter()
                .any(|row| row.process_id == replacement.process_id().to_string()),
            "the replacement is one of the counted backends"
        );
        let retired_row = after
            .iter()
            .find(|row| row.process_id == retired.to_string())
            .expect("the retired process stays visible for triage");
        assert_ne!(
            retired_row.diagnostic_status, "Live",
            "the retired process must be retained as a non-Live row, not counted"
        );
        assert_eq!(
            retired_row.status_detail, REFUSED_RETIRED_HEARTBEAT,
            "the refusal stays where it explains something: on the process it was aimed at"
        );
    }

    #[test]
    fn backend_rows_preserve_typed_topology_facts() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let announced = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(announced.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &announced);
        let rows = service.backend_rows().expect("typed topology rows");
        assert_eq!(rows.len(), 1);
        let row = &rows[0];
        assert!(row.last_announce_ms > 0);
        assert_eq!(
            row,
            &super::BackendTopologyRow {
                process_id: announced.process_id().to_string(),
                endpoint: "127.0.0.1:9070".into(),
                lease_valid: true,
                identity_verified: true,
                reported_state: "Running".into(),
                endpoint_owned: true,
                eligible: true,
                scheduled_fragments: 0,
                last_announce_ms: row.last_announce_ms,
                last_heartbeat_ms: 1,
                build_identity: "fixture-build".into(),
                node_version: "novarocks-00000071".into(),
                version_status: "Match",
                diagnostic_status: "Live".into(),
                status_detail: String::new(),
            }
        );
        let json = serde_json::to_value(row).expect("serialize typed row");
        assert_eq!(json["lease_valid"], true);
        assert_eq!(json["identity_verified"], true);
        assert_eq!(json["eligible"], true);
        assert_eq!(json["scheduled_fragments"], 0);
        assert_eq!(json["last_heartbeat_ms"], 1);
    }

    #[test]
    fn backend_rows_projects_node_state_and_missing_http_address() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let announced = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(announced.clone(), BackendReportedState::Running)
            .unwrap();
        let assert_node = |expected: Option<&str>| {
            let mut seen = 0;
            service
                .visit_backend_nodes(|node| {
                    seen += 1;
                    assert_eq!(node.process_id, announced.process_id());
                    assert_eq!(node.http_uri, None);
                    assert_eq!(node.node_version, announced.node_version().as_str());
                    assert_eq!(Some(node.state.sql_name()), expected);
                    Ok::<_, std::convert::Infallible>(())
                })
                .unwrap()
                .unwrap();
            assert_eq!(seen, usize::from(expected.is_some()));
        };
        assert_node(None);
        verify(&service, &announced);
        assert_node(Some("active"));

        service.record_heartbeat_success(
            announced.process_id(),
            announced.clone(),
            BackendReportedState::Draining,
            2,
            AdmissionEpochCapability::try_from_bytes([0x61; 16]).unwrap(),
            3,
        );
        assert_node(Some("draining"));
        assert!(!service.record_heartbeat_failure(announced.process_id()));
        assert_node(Some("inactive"));
    }

    #[test]
    fn backend_rows_refresh_expired_leases_without_losing_process_facts() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let announced = descriptor("127.0.0.1:9070".parse().unwrap());
        service
            .record_announce(announced.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &announced);
        service
            .state
            .lock()
            .unwrap()
            .processes
            .get_mut(&announced.process_id())
            .unwrap()
            .announce_lease_expires_at = std::time::Instant::now();
        let rows = service.backend_rows().expect("expired topology row");
        assert_eq!(rows.len(), 1);
        assert!(!rows[0].lease_valid);
        assert!(!rows[0].eligible);
        assert!(rows[0].identity_verified);
        assert_eq!(rows[0].process_id, announced.process_id().to_string());
        assert_eq!(rows[0].last_heartbeat_ms, 1);
    }

    #[test]
    fn backend_rows_are_unavailable_until_topology_owner_is_installed() {
        let reader = super::LateBoundBackendClusterSnapshotReader::new(
            NodeVersion::try_new("novarocks-00000071").unwrap(),
        );
        assert!(reader.backend_rows().unwrap_err().contains("not installed"));
        let service = Arc::new(ClusterBackendService::new_transient_for_test(1));
        reader.install(service).expect("install topology reader");
        assert!(
            reader
                .backend_rows()
                .expect("installed topology")
                .is_empty()
        );
    }

    #[test]
    fn same_node_version_with_a_different_build_identity_is_eligible() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let descriptor = descriptor_with(
            "127.0.0.1:9070".parse().unwrap(),
            "different-build-for-rollout-diagnostics",
            NodeVersion::try_new("novarocks-00000071").unwrap(),
        );
        service
            .record_announce(descriptor.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &descriptor);

        assert_eq!(service.snapshot().unwrap().targets().len(), 1);
        let state = service.state.lock().unwrap();
        let facts = state.processes.values().next().expect("announced backend");
        assert_eq!(facts.version_status, NodeVersionStatus::Match);
    }

    #[test]
    fn the_same_process_cannot_change_its_node_version() {
        let service = ClusterBackendService::new_transient_for_test(1);
        let announced = descriptor("127.0.0.1:9070".parse().unwrap());
        let changed = BackendProcessDescriptor::try_new(
            announced.process_id(),
            announced.endpoint().clone(),
            announced.control_endpoint().clone(),
            announced.deployment_id(),
            announced.build_identity(),
            NodeVersion::try_new("novarocks-00000072").unwrap(),
            announced.preparing_positions(),
        )
        .unwrap();
        service
            .record_announce(announced.clone(), BackendReportedState::Running)
            .unwrap();
        verify(&service, &announced);
        assert_eq!(service.snapshot().unwrap().targets().len(), 1);
        assert!(
            service
                .record_announce(changed.clone(), BackendReportedState::Running)
                .unwrap_err()
                .contains("immutable descriptor")
        );
        assert_eq!(service.snapshot().unwrap().targets().len(), 1);

        verify(&service, &changed);
        assert!(service.snapshot().unwrap().targets().is_empty());
        let row = service.backend_rows().unwrap().pop().unwrap();
        assert_eq!(row.version_status, "InvalidDescriptor");
        assert_eq!(row.node_version, "novarocks-00000071");
        assert!(row.status_detail.contains("does not match announce"));
    }

    #[test]
    fn the_version_mismatch_warning_records_both_versions_once() {
        type WarningFields = std::collections::BTreeMap<String, String>;

        #[derive(Clone, Default)]
        struct Warnings(Arc<std::sync::Mutex<Vec<WarningFields>>>);

        impl tracing::Subscriber for Warnings {
            fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
                *metadata.level() == tracing::Level::WARN
                    && metadata.fields().field("observed_version").is_some()
            }

            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }

            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}

            fn event(&self, event: &tracing::Event<'_>) {
                if !self.enabled(event.metadata()) {
                    return;
                }
                #[derive(Default)]
                struct Fields(WarningFields);
                impl tracing::field::Visit for Fields {
                    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                        self.0.insert(field.name().into(), value.into());
                    }

                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        self.0.insert(field.name().into(), format!("{value:?}"));
                    }
                }
                let mut fields = Fields::default();
                event.record(&mut fields);
                self.0.lock().unwrap().push(fields.0);
            }
        }

        let service = ClusterBackendService::new_transient_for_test(1);
        let foreign = descriptor_with(
            "127.0.0.1:9070".parse().unwrap(),
            "foreign-version-build",
            NodeVersion::try_new("novarocks-00000072").unwrap(),
        );
        let warnings = Warnings::default();
        tracing::subscriber::with_default(warnings.clone(), || {
            service
                .record_announce(foreign.clone(), BackendReportedState::Running)
                .unwrap();
            verify(&service, &foreign);
            verify(&service, &foreign);
        });
        let warnings = warnings.0.lock().unwrap();
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0]["process_id"], foreign.process_id().to_string());
        assert_eq!(warnings[0]["local_version"], "novarocks-00000071");
        assert_eq!(warnings[0]["observed_version"], "novarocks-00000072");
    }
}
