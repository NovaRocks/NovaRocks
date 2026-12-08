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
//! Worker announcements refresh control-address registration. Only a pull
//! can establish the process, its immutable descriptor, or its health.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::future::{AbortHandle, Abortable};
use futures::stream::{FuturesUnordered, StreamExt};

use novarocks_execution::task_execution::AdmissionEpochCapability;
use novarocks_execution_contract::membership::NodeVersion;
use novarocks_execution_contract::{
    CatalogManagementMode, RuntimeEndpoint, VerifiedCatalogManifest, WorkerProcessDescriptor,
    WorkerReportedState,
};
use novarocks_types::{ClusterRole, RpcEndpoint, WorkerProcessId};
use tokio::runtime::Handle;
use tokio::sync::{Notify, watch};

mod catalog_manifest;
mod management;

pub(crate) use management::{CoordinatorNodeIdentity, NodeConflict, WorkerManagementSnapshot};

use crate::metrics::{
    publish_worker_topology_metrics, record_worker_announce, record_worker_heartbeat,
};
use crate::rpc::data_runtime::{CoordinatorDataRuntime, HeartbeatChannelGeneration};
use crate::rpc::transport::{HeartbeatReply, heartbeat};
use crate::topology_metrics::WorkerTopologyMetricsSnapshot;
use novarocks_query::api::{
    HeartbeatOutcome, LiveWorkerTarget, WorkerProcessObservation, WorkerProcessObservationBinding,
    WorkerProcessObservationPort, WorkerTopologyError, WorkerTopologyPort, WorkerTopologySnapshot,
    WorkerTopologyValidationError,
};

#[derive(Clone, Debug)]
pub struct ClusterWorkerOpenConfig {
    role: ClusterRole,
    node_version: NodeVersion,
    heartbeat_interval: Duration,
    heartbeat_timeout_retries: u32,
    catalog_management_mode: Option<CatalogManagementMode>,
}

/// Cluster readiness inputs from one topology observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkerClusterSnapshot {
    node_version: NodeVersion,
    topology_revision: u64,
    eligible_backend_count: usize,
}

impl WorkerClusterSnapshot {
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

/// One worker's read-only management and diagnostic facts.
#[derive(Clone, Debug, Eq, PartialEq, serde::Serialize)]
pub struct WorkerTopologyRow {
    pub control_endpoint: String,
    pub last_announce_age_ms: u64,
    pub last_announcer_process_id: String,
    pub last_retired_responder_process_id: Option<String>,
    pub process_id: Option<String>,
    pub node_id: Option<String>,
    pub endpoint: Option<String>,
    pub identity_verified: bool,
    pub reported_state: Option<String>,
    pub endpoint_owned: bool,
    pub eligible: bool,
    pub scheduled_fragments: u64,
    pub last_heartbeat_ms: Option<i64>,
    pub last_heartbeat_result: Option<&'static str>,
    pub consecutive_heartbeat_failures: u32,
    pub build_identity: Option<String>,
    pub node_version: Option<String>,
    pub version_status: &'static str,
    pub diagnostic_status: String,
    pub status_detail: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum WorkerNodeState {
    Active,
    Draining,
    Inactive,
}

impl WorkerNodeState {
    pub(crate) const fn sql_name(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Draining => "draining",
            Self::Inactive => "inactive",
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct WorkerNodeFacts<'a> {
    pub(crate) node_id: &'a str,
    pub(crate) node_version: &'a str,
    pub(crate) http_uri: Option<&'a str>,
    pub(crate) state: WorkerNodeState,
}

/// Read-only topology capability used only by the Coordinator management surface.
pub(crate) trait WorkerClusterSnapshotReader: Send + Sync {
    fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot;
    fn workers_snapshot(
        &self,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Result<WorkerManagementSnapshot, String>;
}

/// Starts management observability with the Server-materialized node version,
/// then installs the topology owner exactly once after application open.
pub struct LateBoundWorkerClusterSnapshotReader {
    starting: WorkerClusterSnapshot,
    reader: RwLock<Option<Arc<dyn WorkerClusterSnapshotReader>>>,
}

impl LateBoundWorkerClusterSnapshotReader {
    pub fn new(node_version: NodeVersion) -> Self {
        Self {
            starting: WorkerClusterSnapshot::starting(node_version),
            reader: RwLock::new(None),
        }
    }

    pub fn install(&self, reader: Arc<dyn WorkerClusterSnapshotReader>) -> Result<(), String> {
        let mut slot = self
            .reader
            .write()
            .expect("coordinator cluster reader lock poisoned");
        if slot.is_some() {
            return Err("coordinator cluster snapshot reader is already installed".to_string());
        }
        *slot = Some(reader);
        Ok(())
    }
}

impl WorkerClusterSnapshotReader for LateBoundWorkerClusterSnapshotReader {
    fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot {
        self.reader
            .read()
            .expect("coordinator cluster reader lock poisoned")
            .as_ref()
            .map_or_else(
                || self.starting.clone(),
                |reader| reader.backend_cluster_snapshot(),
            )
    }

    fn workers_snapshot(
        &self,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Result<WorkerManagementSnapshot, String> {
        self.reader
            .read()
            .map_err(|_| "coordinator cluster reader lock poisoned".to_string())?
            .as_ref()
            .ok_or_else(|| "coordinator topology reader is not installed".to_string())?
            .workers_snapshot(coordinator)
    }
}

impl ClusterWorkerOpenConfig {
    pub fn new(
        role: ClusterRole,
        node_version: NodeVersion,
        heartbeat_interval: Duration,
        heartbeat_timeout_retries: u32,
    ) -> Result<Self, String> {
        if heartbeat_interval.is_zero() || heartbeat_timeout_retries == 0 {
            return Err("cluster backend heartbeat configuration must be non-zero".to_string());
        }
        Ok(Self {
            role,
            node_version,
            heartbeat_interval,
            heartbeat_timeout_retries,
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
}

const REGISTRATION_TTL: Duration = Duration::from_secs(30);

type HeartbeatFuture = Pin<Box<dyn Future<Output = HeartbeatReply> + Send>>;
type HeartbeatProbe =
    dyn Fn(RpcEndpoint, HeartbeatChannelGeneration) -> HeartbeatFuture + Send + Sync;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum NodeVersionStatus {
    Match,
    Mismatch,
}

impl NodeVersionStatus {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Match => "Match",
            Self::Mismatch => "Mismatch",
        }
    }
}

struct BackendFacts {
    descriptor: WorkerProcessDescriptor,
    catalog_manifest: Option<Arc<VerifiedCatalogManifest>>,
    catalog_mode_matches: bool,
    exact_identity_verified: bool,
    reported_state: WorkerReportedState,
    version_status: NodeVersionStatus,
    endpoint_owned: bool,
    num_cores: u32,
    admission_epoch_capability: AdmissionEpochCapability,
    scheduled_fragments: u64,
    observation: Arc<ProcessObservation>,
}

impl BackendFacts {
    fn node_state(&self) -> WorkerNodeState {
        if self.eligible() {
            WorkerNodeState::Active
        } else if self.exact_identity_verified
            && self.reported_state == WorkerReportedState::Draining
        {
            WorkerNodeState::Draining
        } else {
            WorkerNodeState::Inactive
        }
    }

    fn can_fetch_manifest(&self) -> bool {
        self.exact_identity_verified
            && self.reported_state == WorkerReportedState::Running
            && self.version_status == NodeVersionStatus::Match
            && self.catalog_mode_matches
            && self.num_cores != 0
    }

    fn can_own_endpoint(&self) -> bool {
        self.can_fetch_manifest()
            && (self.descriptor.catalog_manifest().is_none() || self.catalog_manifest.is_some())
    }

    fn eligible(&self) -> bool {
        self.can_own_endpoint() && self.endpoint_owned
    }
}

#[derive(Debug)]
struct ProcessObservation {
    state: Mutex<(Instant, WorkerProcessObservation)>,
}

impl ProcessObservation {
    fn new(expires_at: Instant) -> Self {
        Self {
            state: Mutex::new((expires_at, WorkerProcessObservation::Unobservable)),
        }
    }

    fn publish(&self, expires_at: Instant, observation: WorkerProcessObservation) {
        *self.state.lock().unwrap() = (expires_at, observation);
    }

    fn at(&self, now: Instant) -> WorkerProcessObservation {
        let (expires_at, observation) = *self.state.lock().unwrap();
        match observation {
            WorkerProcessObservation::Current if now >= expires_at => {
                WorkerProcessObservation::Unobservable
            }
            other => other,
        }
    }
}

impl WorkerProcessObservationBinding for ProcessObservation {
    fn observe(&self) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        Ok(self.at(Instant::now()))
    }
}

struct Registration {
    id: u64,
    last_announce: Instant,
    last_announcer: WorkerProcessId,
    retired: BTreeSet<WorkerProcessId>,
    last_retired_responder: Option<WorkerProcessId>,
    channel: HeartbeatChannelGeneration,
    next_pull: Instant,
    sequence: u64,
    pending: Option<AbortHandle>,
    process: Option<BackendFacts>,
    heartbeat_ms: Option<i64>,
    heartbeat_result: Option<&'static str>,
    failures: u32,
    last_error: Option<String>,
}

impl Registration {
    fn expires_at(&self) -> Instant {
        self.last_announce + REGISTRATION_TTL
    }

    fn publish_process_observation(&self) {
        if let Some(process) = &self.process {
            process.observation.publish(
                self.expires_at(),
                if process.eligible() {
                    WorkerProcessObservation::Current
                } else {
                    WorkerProcessObservation::Unobservable
                },
            );
        }
    }
}

struct TopologyState {
    timeout_retries: u32,
    revision: u64,
    terminal_error: Option<String>,
    stopping: bool,
    next_registration_id: u64,
    registrations: BTreeMap<RpcEndpoint, Registration>,
    endpoint_owners: BTreeMap<RuntimeEndpoint, RpcEndpoint>,
}

#[derive(Clone)]
struct Probe {
    endpoint: RpcEndpoint,
    registration_id: u64,
    channel: HeartbeatChannelGeneration,
    sequence: u64,
}

enum ProbeEffect {
    None,
    Replaced(WorkerProcessId),
    RetiredResponder,
}

pub(crate) struct ClusterWorkerService {
    state: Mutex<TopologyState>,
    node_version: NodeVersion,
    deployment_id: String,
    catalog_management_mode: Option<CatalogManagementMode>,
    heartbeat_interval: Duration,
    heartbeat_probe: Arc<HeartbeatProbe>,
    rpc_channels: Option<CoordinatorDataRuntime>,
    runtime: Option<Handle>,
    heartbeat_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    heartbeat_wake: Notify,
    catalog_manifest_wake: Notify,
    catalog_manifest_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    topology_wake: Condvar,
    placement_revision: watch::Sender<u64>,
    process_epoch: watch::Sender<u64>,
}

impl ClusterWorkerService {
    pub(crate) async fn open(
        config: ClusterWorkerOpenConfig,
        runtime: Handle,
        data_runtime: CoordinatorDataRuntime,
    ) -> Result<Arc<Self>, String> {
        if config.role() == ClusterRole::Worker {
            return Err("role=worker must not open ClusterWorkerService".to_string());
        }
        let deployment_id = data_runtime
            .native_trust()
            .deployment_id()
            .as_str()
            .to_owned();
        let heartbeat_runtime = data_runtime.clone();
        let manifest_runtime = data_runtime.clone();
        let heartbeat_timeout = config.heartbeat_interval();
        let local_version = config.node_version().clone();
        let require_catalog_manifest = config.catalog_management_mode.is_some();
        let catalog_limits =
            catalog_manifest::CatalogManifestFetchLimits::from_runtime(&data_runtime)?;
        let mut service = Self::new(&config, deployment_id, move |endpoint, generation| {
            let runtime = heartbeat_runtime.clone();
            let version = local_version.clone();
            Box::pin(async move {
                heartbeat(
                    &runtime,
                    endpoint,
                    generation,
                    heartbeat_timeout,
                    &version,
                    require_catalog_manifest,
                )
                .await
            })
        });
        service.rpc_channels = Some(data_runtime);
        service.runtime = Some(runtime.clone());
        let service = Arc::new(service);
        let owner = Arc::clone(&service);
        *service.catalog_manifest_task.lock().unwrap() = Some(runtime.spawn(async move {
            owner
                .run_catalog_manifest_collector(
                    catalog_limits,
                    move |endpoint, request, deadline| {
                        let runtime = manifest_runtime.clone();
                        async move {
                            crate::rpc::transport::fetch_catalog_manifest_page(
                                &runtime, &endpoint, request, deadline,
                            )
                            .await
                        }
                    },
                )
                .await;
        }));
        service.publish_observation(false, false);
        Ok(service)
    }

    fn new(
        config: &ClusterWorkerOpenConfig,
        deployment_id: String,
        probe: impl Fn(RpcEndpoint, HeartbeatChannelGeneration) -> HeartbeatFuture
        + Send
        + Sync
        + 'static,
    ) -> Self {
        let (placement_revision, _) = watch::channel(0);
        let (process_epoch, _) = watch::channel(0);
        Self {
            state: Mutex::new(TopologyState {
                timeout_retries: config.heartbeat_timeout_retries(),
                revision: 0,
                terminal_error: None,
                stopping: false,
                next_registration_id: 0,
                registrations: BTreeMap::new(),
                endpoint_owners: BTreeMap::new(),
            }),
            node_version: config.node_version().clone(),
            deployment_id,
            catalog_management_mode: config.catalog_management_mode,
            heartbeat_interval: config.heartbeat_interval(),
            heartbeat_probe: Arc::new(probe),
            rpc_channels: None,
            runtime: None,
            heartbeat_task: Mutex::new(None),
            heartbeat_wake: Notify::new(),
            catalog_manifest_wake: Notify::new(),
            catalog_manifest_task: Mutex::new(None),
            topology_wake: Condvar::new(),
            placement_revision,
            process_epoch,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_transient_for_test(timeout_retries: u32) -> Self {
        let config = ClusterWorkerOpenConfig::new(
            ClusterRole::Coordinator,
            NodeVersion::try_new("novarocks-00000071").unwrap(),
            Duration::from_millis(1),
            timeout_retries.max(1),
        )
        .unwrap();
        Self::new(&config, "topology-test".into(), |_, _| unreachable!())
    }

    /// Registration authorizes address probing. The announcer is diagnostic
    /// evidence only and does not become the current process.
    pub(crate) fn register_backend(
        &self,
        endpoint: RpcEndpoint,
        announcer: WorkerProcessId,
    ) -> Result<(), String> {
        let result = self.register(endpoint, announcer, None);
        record_worker_announce(if result.is_ok() {
            "accepted"
        } else {
            "rejected"
        });
        result
    }

    fn register(
        &self,
        endpoint: RpcEndpoint,
        announcer: WorkerProcessId,
        clock_sample: Option<Instant>,
    ) -> Result<(), String> {
        let new = self.with_state_at(clock_sample, |state, now| {
            if state.stopping {
                return Err("coordinator topology is stopping".to_string());
            }
            if let Some(message) = &state.terminal_error {
                return Err(message.clone());
            }
            if let Some(row) = state.registrations.get_mut(&endpoint) {
                row.last_announce = now;
                row.last_announcer = announcer;
                row.publish_process_observation();
                return Ok(false);
            }
            let id = state.next_registration_id;
            state.next_registration_id = id.checked_add(1).ok_or_else(|| {
                "coordinator registration identity space is exhausted".to_string()
            })?;
            let channel = HeartbeatChannelGeneration::new();
            if let Some(channels) = &self.rpc_channels {
                channels.register_heartbeat_channel(&endpoint, &channel);
            }
            state.registrations.insert(
                endpoint,
                Registration {
                    id,
                    last_announce: now,
                    last_announcer: announcer,
                    retired: BTreeSet::new(),
                    last_retired_responder: None,
                    channel,
                    next_pull: now,
                    sequence: 0,
                    pending: None,
                    process: None,
                    heartbeat_ms: None,
                    heartbeat_result: None,
                    failures: 0,
                    last_error: None,
                },
            );
            Ok(true)
        })?;
        if new {
            self.publish_observation(false, false);
            self.heartbeat_wake.notify_one();
        }
        Ok(())
    }

    pub(crate) fn start_heartbeat_manager(self: &Arc<Self>) -> Result<(), String> {
        let mut task = self
            .heartbeat_task
            .lock()
            .map_err(|_| "lock coordinator topology heartbeat task failed".to_string())?;
        if task.is_none() {
            let service = Arc::clone(self);
            *task = Some(
                self.runtime
                    .as_ref()
                    .ok_or("coordinator topology has no heartbeat runtime")?
                    .spawn(async move { service.run_heartbeat_manager().await }),
            );
        }
        Ok(())
    }

    pub(crate) async fn stop_heartbeat_manager_until(
        &self,
        deadline: Instant,
    ) -> Result<(), String> {
        self.request_heartbeat_stop_for_process_exit()?;
        loop {
            let finished = {
                let mut slot = self
                    .heartbeat_task
                    .lock()
                    .map_err(|_| "lock coordinator topology heartbeat task failed".to_string())?;
                match slot.as_ref() {
                    Some(task) if task.is_finished() => Some(slot.take()),
                    Some(_) => None,
                    None => Some(None),
                }
            };
            if let Some(finished) = finished {
                if let Some(task) = finished {
                    task.await.map_err(|error| {
                        format!("coordinator heartbeat manager failed: {error}")
                    })?;
                }
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(
                    "coordinator heartbeat manager did not stop before the shared shutdown deadline"
                        .into(),
                );
            }
            tokio::time::sleep(Duration::from_millis(10).min(deadline.duration_since(now))).await;
        }
        self.join_catalog_manifest_collector_until(deadline).await
    }

    pub(crate) fn request_heartbeat_stop_for_process_exit(&self) -> Result<(), String> {
        self.state
            .lock()
            .map_err(|_| "lock coordinator topology failed".to_string())?
            .stopping = true;
        self.heartbeat_wake.notify_one();
        self.catalog_manifest_wake.notify_one();
        Ok(())
    }

    fn heartbeat_is_stopping(&self) -> bool {
        self.state.lock().unwrap().stopping
    }

    async fn run_heartbeat_manager(&self) {
        let mut pulls = FuturesUnordered::new();
        loop {
            let scheduled = self.with_current_state(|state, now| {
                if state.stopping {
                    return None;
                }
                let mut ready = Vec::new();
                let mut wake_at = None;
                for (endpoint, row) in &mut state.registrations {
                    if row.pending.is_none() && row.next_pull <= now {
                        let (abort, registration) = AbortHandle::new_pair();
                        let probe =
                            Self::begin_probe(row, endpoint, now, self.heartbeat_interval, abort);
                        ready.push((probe, registration));
                    }
                    let next = if row.pending.is_some() {
                        row.expires_at()
                    } else {
                        row.next_pull.min(row.expires_at())
                    };
                    wake_at = Some(wake_at.map_or(next, |current: Instant| current.min(next)));
                }
                Some((ready, wake_at))
            });
            let Some((ready, wake_at)) = scheduled else {
                return;
            };
            for (probe, registration) in ready {
                let read = (self.heartbeat_probe)(probe.endpoint.clone(), probe.channel.clone());
                pulls.push(async move { (probe, Abortable::new(read, registration).await) });
            }
            let sleep = async {
                match wake_at {
                    Some(when) => tokio::time::sleep_until(when.into()).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                _ = self.heartbeat_wake.notified() => {},
                _ = sleep => {},
                Some((probe, outcome)) = pulls.next(), if !pulls.is_empty() => {
                    if let Ok(outcome) = outcome {
                        self.complete_probe(&probe, outcome, None);
                    }
                }
            }
        }
    }

    fn begin_probe(
        row: &mut Registration,
        endpoint: &RpcEndpoint,
        now: Instant,
        interval: Duration,
        abort: AbortHandle,
    ) -> Probe {
        row.next_pull = now + interval;
        row.sequence = row
            .sequence
            .checked_add(1)
            .expect("registration heartbeat sequence space");
        row.pending = Some(abort);
        Probe {
            endpoint: endpoint.clone(),
            registration_id: row.id,
            channel: row.channel.clone(),
            sequence: row.sequence,
        }
    }

    fn complete_probe(
        &self,
        probe: &Probe,
        reply: impl Into<HeartbeatReply>,
        clock_sample: Option<Instant>,
    ) {
        let HeartbeatReply { outcome, channel } = reply.into();
        let Some((placement_changed, effect)) = self.with_state_at(clock_sample, |state, _| {
            if state.stopping || state.terminal_error.is_some() {
                return None;
            }
            let current = state.registrations.get(&probe.endpoint)?;
            if current.id != probe.registration_id
                || current.channel != probe.channel
                || current.sequence != probe.sequence
                || current.pending.is_none()
            {
                return None;
            }
            let before = revision_members(state);
            let mut row = state.registrations.remove(&probe.endpoint).unwrap();
            row.pending = None;
            let effect = self.apply_heartbeat(state, probe, &mut row, outcome);
            if matches!(effect, ProbeEffect::RetiredResponder)
                && let (Some(channels), Some(acquired)) = (&self.rpc_channels, &channel)
            {
                channels.discard_heartbeat_response_channel(acquired);
            }
            row.publish_process_observation();
            state.registrations.insert(probe.endpoint.clone(), row);
            Some((
                advance_if_membership_changed(state, before).unwrap_or(false),
                effect,
            ))
        }) else {
            return;
        };
        let replaced = match effect {
            ProbeEffect::Replaced(old) => {
                if let Some(channels) = &self.rpc_channels {
                    channels.invalidate_peer(old);
                }
                true
            }
            _ => false,
        };
        self.publish_observation(placement_changed, replaced);
        self.catalog_manifest_wake.notify_one();
    }

    fn apply_heartbeat(
        &self,
        state: &mut TopologyState,
        probe: &Probe,
        row: &mut Registration,
        outcome: HeartbeatOutcome,
    ) -> ProbeEffect {
        let (descriptor, reported_state, num_cores, admission_epoch_capability, reported_ms) =
            match outcome {
                HeartbeatOutcome::Ok {
                    descriptor,
                    reported_state,
                    num_cores,
                    admission_epoch_capability,
                    now_ms,
                } => (
                    descriptor,
                    reported_state,
                    num_cores,
                    admission_epoch_capability,
                    now_ms,
                ),
                HeartbeatOutcome::Failed { err } => {
                    row.heartbeat_ms = Some(now_ms());
                    row.heartbeat_result = Some("failed");
                    row.failures = row.failures.saturating_add(1);
                    row.last_error = Some(err);
                    if row.failures >= state.timeout_retries
                        && let Some(process) = &mut row.process
                    {
                        process.exact_identity_verified = false;
                        release_endpoint(&mut state.endpoint_owners, &probe.endpoint, process);
                    }
                    record_worker_heartbeat("failed");
                    return ProbeEffect::None;
                }
            };
        let process_id = descriptor.process_id();
        let invalid = if descriptor.control_endpoint().rpc_endpoint() != &probe.endpoint {
            Some((
                "control_endpoint_mismatch",
                format!(
                    "registered control address {} differs from heartbeat control address {}",
                    probe.endpoint,
                    descriptor.control_endpoint()
                ),
            ))
        } else if descriptor.deployment_id() != self.deployment_id {
            Some((
                "deployment_mismatch",
                "heartbeat descriptor belongs to another deployment".into(),
            ))
        } else {
            None
        };
        if let Some((result, error)) = invalid {
            Self::reject_heartbeat(state, probe, row, reported_ms, result, error);
            return ProbeEffect::None;
        }
        if row.retired.contains(&process_id) {
            row.last_retired_responder = Some(process_id);
            record_worker_heartbeat("retired_responder");
            return ProbeEffect::RetiredResponder;
        }
        if let Some(process) = &row.process
            && process.descriptor.process_id() == process_id
            && process.descriptor != descriptor
        {
            Self::reject_heartbeat(
                state,
                probe,
                row,
                reported_ms,
                "descriptor_conflict",
                format!("backend process {process_id} changed its immutable descriptor"),
            );
            return ProbeEffect::None;
        }
        let version_status = if descriptor.node_version() == &self.node_version {
            NodeVersionStatus::Match
        } else {
            NodeVersionStatus::Mismatch
        };
        if version_status == NodeVersionStatus::Match
            && self.catalog_management_mode.is_some()
            && descriptor.catalog_manifest().is_none()
        {
            Self::reject_heartbeat(
                state,
                probe,
                row,
                reported_ms,
                "invalid_catalog_commitment",
                "backend with the local node version omitted the required catalog manifest commitment".into(),
            );
            return ProbeEffect::None;
        }
        let catalog_mode_matches = self.catalog_management_mode.is_none_or(|mode| {
            descriptor
                .catalog_manifest()
                .is_some_and(|manifest| manifest.mode() == mode)
        });
        let replaced = if row
            .process
            .as_ref()
            .is_some_and(|process| process.descriptor.process_id() != process_id)
        {
            let mut previous = row.process.take().unwrap();
            let old = previous.descriptor.process_id();
            row.retired.insert(old);
            previous.observation.publish(
                row.expires_at(),
                WorkerProcessObservation::Replaced {
                    current_process: process_id,
                },
            );
            release_endpoint(&mut state.endpoint_owners, &probe.endpoint, &mut previous);
            row.channel.retire();
            row.channel = HeartbeatChannelGeneration::new();
            if let Some(channels) = &self.rpc_channels {
                channels.invalidate_heartbeat_channel(probe.channel.clone(), true);
                channels.register_heartbeat_channel(&probe.endpoint, &row.channel);
            }
            ProbeEffect::Replaced(old)
        } else {
            ProbeEffect::None
        };
        if version_status == NodeVersionStatus::Mismatch
            && row
                .process
                .as_ref()
                .is_none_or(|process| process.version_status != NodeVersionStatus::Mismatch)
        {
            tracing::warn!(
                %process_id,
                local_version = self.node_version.as_str(),
                observed_version = descriptor.node_version().as_str(),
                "Backend node version does not match the coordinator"
            );
        }
        let expires_at = row.expires_at();
        let process = row.process.get_or_insert_with(|| BackendFacts {
            descriptor,
            catalog_manifest: None,
            catalog_mode_matches,
            exact_identity_verified: false,
            reported_state,
            version_status,
            endpoint_owned: false,
            num_cores,
            admission_epoch_capability,
            scheduled_fragments: 0,
            observation: Arc::new(ProcessObservation::new(expires_at)),
        });
        process.exact_identity_verified = true;
        process.reported_state = latched_reported_state(process.reported_state, reported_state);
        process.version_status = version_status;
        process.num_cores = num_cores;
        process.admission_epoch_capability = admission_epoch_capability;
        update_endpoint_owner(&mut state.endpoint_owners, &probe.endpoint, process);
        row.last_error = None;
        row.heartbeat_ms = Some(reported_ms);
        row.heartbeat_result = Some("verified");
        row.failures = 0;
        record_worker_heartbeat("verified");
        replaced
    }

    fn reject_heartbeat(
        state: &mut TopologyState,
        probe: &Probe,
        row: &mut Registration,
        reported_ms: i64,
        result: &'static str,
        error: String,
    ) {
        row.heartbeat_ms = Some(reported_ms);
        row.heartbeat_result = Some(result);
        row.last_error = Some(error);
        if let Some(process) = &mut row.process {
            process.exact_identity_verified = false;
            release_endpoint(&mut state.endpoint_owners, &probe.endpoint, process);
        }
        record_worker_heartbeat(result);
    }

    fn with_current_state<T>(&self, visit: impl FnOnce(&mut TopologyState, Instant) -> T) -> T {
        self.with_state_at(None, visit)
    }

    fn with_state_at<T>(
        &self,
        clock_sample: Option<Instant>,
        visit: impl FnOnce(&mut TopologyState, Instant) -> T,
    ) -> T {
        let (result, retired, changed) = {
            let mut state = self.state.lock().unwrap();
            let now = clock_sample.unwrap_or_else(Instant::now);
            let expired = state
                .registrations
                .iter()
                .filter(|(_, row)| now >= row.expires_at())
                .map(|(endpoint, _)| endpoint.clone())
                .collect::<Vec<_>>();
            let before = (!expired.is_empty()).then(|| revision_members(&state));
            let mut retired = Vec::new();
            for endpoint in expired {
                let mut row = state.registrations.remove(&endpoint).unwrap();
                if let Some(abort) = row.pending.take() {
                    abort.abort();
                }
                if let Some(mut process) = row.process.take() {
                    release_endpoint(&mut state.endpoint_owners, &endpoint, &mut process);
                    process
                        .observation
                        .publish(row.expires_at(), WorkerProcessObservation::Unobservable);
                }
                row.channel.retire();
                retired.push(row.channel);
            }
            let changed = before.is_some_and(|before| {
                advance_if_membership_changed(&mut state, before).unwrap_or(false)
            });
            (visit(&mut state, now), retired, changed)
        };
        if !retired.is_empty() {
            if let Some(channels) = &self.rpc_channels {
                for channel in retired {
                    channels.invalidate_heartbeat_channel(channel, false);
                }
            }
            self.publish_observation(changed, false);
            self.heartbeat_wake.notify_one();
            self.catalog_manifest_wake.notify_one();
        }
        result
    }

    #[cfg(test)]
    fn test_probe(&self, endpoint: &RpcEndpoint, now: Instant) -> Probe {
        self.with_state_at(Some(now), |state, _| {
            let row = state.registrations.get_mut(endpoint).unwrap();
            Self::begin_probe(
                row,
                endpoint,
                now,
                self.heartbeat_interval,
                AbortHandle::new_pair().0,
            )
        })
    }

    #[cfg(test)]
    pub(crate) fn observe_backend_for_test(&self, descriptor: &WorkerProcessDescriptor) {
        let now = Instant::now();
        let endpoint = descriptor.control_endpoint().rpc_endpoint().clone();
        self.register(endpoint.clone(), descriptor.process_id(), Some(now))
            .unwrap();
        self.complete_probe(
            &self.test_probe(&endpoint, now),
            test_heartbeat(descriptor),
            Some(now),
        );
    }

    fn publish_observation(&self, placement_changed: bool, process_replaced: bool) {
        let revision = {
            let state = self.state.lock().unwrap();
            publish_worker_topology_metrics(metrics_snapshot(&state));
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

    fn snapshot_inner(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        self.with_current_state(|state, _| {
            if let Some(message) = &state.terminal_error {
                return Err(WorkerTopologyError::Unavailable {
                    message: message.clone(),
                });
            }
            self.snapshot_from_state(state)
        })
    }

    fn snapshot_from_state(
        &self,
        state: &TopologyState,
    ) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        let snapshot = WorkerTopologySnapshot::try_new(state.revision, live_targets(state))?;
        match self.catalog_management_mode {
            Some(mode) => snapshot.with_catalog_management_mode(mode),
            None => Ok(snapshot),
        }
    }

    #[cfg(test)]
    pub fn backend_rows(&self) -> Result<Vec<WorkerTopologyRow>, String> {
        Ok(self.with_current_state(|state, now| self.management_rows(state, now)))
    }

    fn management_rows(&self, state: &TopologyState, now: Instant) -> Vec<WorkerTopologyRow> {
        state
            .registrations
            .iter()
            .map(|(endpoint, row)| {
                let process = row.process.as_ref();
                let descriptor = process.map(|facts| &facts.descriptor);
                let (diagnostic_status, status_detail) =
                    row_diagnostics(endpoint, row, &self.node_version);
                WorkerTopologyRow {
                    control_endpoint: endpoint.to_string(),
                    last_announce_age_ms: now
                        .saturating_duration_since(row.last_announce)
                        .as_millis()
                        .try_into()
                        .unwrap_or(u64::MAX),
                    last_announcer_process_id: row.last_announcer.to_string(),
                    last_retired_responder_process_id: row
                        .last_retired_responder
                        .map(|id| id.to_string()),
                    process_id: descriptor.map(|d| d.process_id().to_string()),
                    node_id: descriptor
                        .and_then(WorkerProcessDescriptor::node_id)
                        .map(|id| id.as_str().to_owned()),
                    endpoint: descriptor.map(|d| d.endpoint().to_string()),
                    identity_verified: process.is_some_and(|facts| facts.exact_identity_verified),
                    reported_state: process.map(|facts| format!("{:?}", facts.reported_state)),
                    endpoint_owned: process.is_some_and(|facts| facts.endpoint_owned),
                    eligible: process.is_some_and(BackendFacts::eligible),
                    scheduled_fragments: process.map_or(0, |facts| facts.scheduled_fragments),
                    last_heartbeat_ms: row.heartbeat_ms,
                    last_heartbeat_result: row.heartbeat_result,
                    consecutive_heartbeat_failures: row.failures,
                    build_identity: descriptor.map(|d| d.build_identity().to_owned()),
                    node_version: descriptor.map(|d| d.node_version().as_str().to_owned()),
                    version_status: process
                        .map_or("Unknown", |facts| facts.version_status.as_str()),
                    diagnostic_status,
                    status_detail,
                }
            })
            .collect()
    }

    /// Provides borrowed node facts for bounded statement-local projection.
    /// A registration only contributes after the worker's identity is observed.
    pub(crate) fn visit_worker_nodes<E>(
        &self,
        mut visit: impl FnMut(WorkerNodeFacts<'_>) -> Result<(), E>,
    ) -> Result<Result<(), E>, String> {
        Ok(self.with_current_state(|state, _| {
            state
                .registrations
                .values()
                .filter_map(|row| row.process.as_ref())
                .filter(|facts| facts.version_status == NodeVersionStatus::Match)
                .try_for_each(|facts| {
                    let descriptor = &facts.descriptor;
                    let Some(node_id) = descriptor.node_id() else {
                        return Ok(());
                    };
                    visit(WorkerNodeFacts {
                        node_id: node_id.as_str(),
                        node_version: descriptor.node_version().as_str(),
                        http_uri: None,
                        state: facts.node_state(),
                    })
                })
        }))
    }
}

impl WorkerClusterSnapshotReader for ClusterWorkerService {
    fn backend_cluster_snapshot(&self) -> WorkerClusterSnapshot {
        self.with_current_state(|state, _| {
            WorkerClusterSnapshot::new(
                self.node_version.clone(),
                state.revision,
                state
                    .registrations
                    .values()
                    .filter_map(|row| row.process.as_ref())
                    .filter(|facts| facts.eligible())
                    .count(),
            )
        })
    }

    fn workers_snapshot(
        &self,
        coordinator: &CoordinatorNodeIdentity,
    ) -> Result<WorkerManagementSnapshot, String> {
        Ok(
            self.with_current_state(|state, now| WorkerManagementSnapshot {
                workers: self.management_rows(state, now),
                conflicts: management::installation_conflicts(state, coordinator),
            }),
        )
    }
}

impl WorkerTopologyPort for ClusterWorkerService {
    fn snapshot(&self) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        self.snapshot_inner()
    }

    fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.placement_revision.subscribe()
    }
    fn validate_snapshot(
        &self,
        expected: &WorkerTopologySnapshot,
    ) -> Result<(), WorkerTopologyValidationError> {
        let current = self
            .snapshot_inner()
            .map_err(WorkerTopologyValidationError::Unavailable)?;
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
                WorkerTopologyValidationError::ContentChangedWithoutRevision {
                    revision: expected.revision(),
                }
            })?;
            let Some(current_target) = current.target(expected_target.backend_idx()) else {
                return Err(WorkerTopologyValidationError::TargetMissing {
                    backend_idx: expected_target.backend_idx(),
                    captured_generation: expected_process_id,
                    captured_revision: expected.revision(),
                    current_revision: current.revision(),
                });
            };
            let current_process_id = current_target.process_id().map_err(|_| {
                WorkerTopologyValidationError::ContentChangedWithoutRevision {
                    revision: current.revision(),
                }
            })?;
            if current_process_id != expected_process_id {
                return Err(WorkerTopologyValidationError::GenerationChanged {
                    backend_idx: expected_target.backend_idx(),
                    captured_generation: expected_process_id,
                    current_generation: current_process_id,
                    captured_revision: expected.revision(),
                    current_revision: current.revision(),
                });
            }
        }
        if current.revision() != expected.revision() {
            return Err(WorkerTopologyValidationError::RevisionChanged {
                captured_revision: expected.revision(),
                current_revision: current.revision(),
            });
        }
        Err(
            WorkerTopologyValidationError::ContentChangedWithoutRevision {
                revision: current.revision(),
            },
        )
    }

    fn wait_for_eligible_after(
        &self,
        revision: u64,
        deadline: std::time::Instant,
    ) -> Result<WorkerTopologySnapshot, WorkerTopologyError> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| WorkerTopologyError::Unavailable {
                message: "lock coordinator topology failed".to_string(),
            })?;
        loop {
            let now = Instant::now();
            if state
                .registrations
                .values()
                .any(|row| now >= row.expires_at())
            {
                drop(state);
                self.with_current_state(|_, _| {});
                state = self.state.lock().expect("coordinator topology wait lock");
                continue;
            }
            if let Some(message) = &state.terminal_error {
                return Err(WorkerTopologyError::Unavailable {
                    message: message.clone(),
                });
            }
            let snapshot = self.snapshot_from_state(&state)?;
            if snapshot.revision() > revision && !snapshot.targets().is_empty() {
                return Ok(snapshot);
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(WorkerTopologyError::Unavailable {
                    message: format!(
                        "timed out waiting for an eligible backend topology revision after {revision}"
                    ),
                });
            }
            let (next, _) = self
                .topology_wake
                .wait_timeout(state, deadline.saturating_duration_since(now))
                .expect("coordinator topology wait lock");
            state = next;
        }
    }
    fn record_successful_stage(&self, backend_idx: usize, fragment_count: usize) {
        self.with_current_state(|state, _| {
            let endpoint = state
                .endpoint_owners
                .values()
                .filter(|endpoint| {
                    state
                        .registrations
                        .get(*endpoint)
                        .and_then(|row| row.process.as_ref())
                        .is_some_and(BackendFacts::eligible)
                })
                .nth(backend_idx)
                .cloned();
            if let Some(process) = endpoint.and_then(|endpoint| {
                state
                    .registrations
                    .get_mut(&endpoint)
                    .and_then(|row| row.process.as_mut())
            }) {
                process.scheduled_fragments = process
                    .scheduled_fragments
                    .saturating_add(fragment_count as u64);
            }
        });
        crate::topology_metrics::record_successful_stage(backend_idx, fragment_count);
    }
}

#[derive(Debug)]
struct UnobservableBinding;

impl WorkerProcessObservationBinding for UnobservableBinding {
    fn observe(&self) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        Ok(WorkerProcessObservation::Unobservable)
    }
}

impl WorkerProcessObservationPort for ClusterWorkerService {
    fn subscribe_process_changes(&self) -> watch::Receiver<u64> {
        self.process_epoch.subscribe()
    }

    fn bind_process_at_endpoint(
        &self,
        expected_process: WorkerProcessId,
        expected_endpoint: &RuntimeEndpoint,
    ) -> Option<Arc<dyn WorkerProcessObservationBinding>> {
        let process = self.with_current_state(|state, _| {
            state
                .registrations
                .values()
                .filter_map(|row| row.process.as_ref())
                .find(|facts| {
                    facts.descriptor.process_id() == expected_process
                        && facts.descriptor.endpoint() == expected_endpoint
                })
                .map(|facts| Arc::clone(&facts.observation))
        });
        Some(match process {
            Some(observation) => observation,
            None => Arc::new(UnobservableBinding),
        })
    }

    fn observe_process_at_endpoint(
        &self,
        expected_process: WorkerProcessId,
        expected_endpoint: &RuntimeEndpoint,
    ) -> Result<WorkerProcessObservation, WorkerTopologyError> {
        self.bind_process_at_endpoint(expected_process, expected_endpoint)
            .expect("the topology always supplies an observation binding")
            .observe()
    }
}

fn latched_reported_state(
    current: WorkerReportedState,
    observed: WorkerReportedState,
) -> WorkerReportedState {
    if current == WorkerReportedState::Draining || observed == WorkerReportedState::Draining {
        WorkerReportedState::Draining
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

fn row_diagnostics(
    endpoint: &RpcEndpoint,
    row: &Registration,
    version: &NodeVersion,
) -> (String, String) {
    let mut states = Vec::new();
    let mut details = Vec::new();
    if let Some(error) = &row.last_error {
        details.push(error.clone());
        states.push(match row.heartbeat_result {
            Some("control_endpoint_mismatch") => "ControlEndpointMismatch",
            Some("deployment_mismatch") => "DeploymentMismatch",
            Some("descriptor_conflict" | "invalid_catalog_commitment") => "InvalidDescriptor",
            _ => "HeartbeatFailed",
        });
    }
    if let Some(process) = &row.process {
        let id = process.descriptor.process_id();
        if !process.exact_identity_verified {
            states.push("Lost");
        }
        if process.reported_state == WorkerReportedState::Draining {
            states.push("Draining");
        }
        if process.version_status == NodeVersionStatus::Mismatch {
            states.push("VersionMismatch");
            details.push(format!(
                "node version mismatch (local {}, observed {})",
                version.as_str(),
                process.descriptor.node_version().as_str()
            ));
        }
        if process.exact_identity_verified && process.num_cores == 0 {
            states.push("NoCores");
        }
        if process.can_own_endpoint() && !process.endpoint_owned {
            states.push("DataEndpointConflict");
            details.push(format!(
                "data endpoint {} is owned by another registration",
                process.descriptor.endpoint()
            ));
        }
        if process.version_status == NodeVersionStatus::Match {
            if !process.catalog_mode_matches {
                states.push("CatalogModeMismatch");
                details.push("heartbeat reported a different catalog management mode".to_string());
            } else if process.descriptor.catalog_manifest().is_some()
                && process.catalog_manifest.is_none()
            {
                states.push("CatalogManifestPending");
            }
        }
        if row.last_announcer != id {
            states.push("AnnouncerMismatch");
            details.push(format!(
                "{endpoint} was announced by {}, heartbeat verified {id}",
                row.last_announcer
            ));
        }
        if let Some(retired) = row.last_retired_responder {
            states.push("RetiredResponder");
            details.push(format!(
                "{endpoint} replied as retired process {retired}, current process {id}"
            ));
        }
    } else if row.heartbeat_result.is_none() {
        states.push("PendingHeartbeat");
        details.push("awaiting the first heartbeat".to_string());
    }
    if states.is_empty() {
        states.push("Live");
    }
    (states.join("|"), details.join(". "))
}

fn update_endpoint_owner(
    owners: &mut BTreeMap<RuntimeEndpoint, RpcEndpoint>,
    control: &RpcEndpoint,
    process: &mut BackendFacts,
) {
    if process.can_own_endpoint() {
        let owner = owners
            .entry(process.descriptor.endpoint().clone())
            .or_insert_with(|| control.clone());
        process.endpoint_owned = owner == control;
    } else {
        release_endpoint(owners, control, process);
    }
}

fn release_endpoint(
    owners: &mut BTreeMap<RuntimeEndpoint, RpcEndpoint>,
    control: &RpcEndpoint,
    process: &mut BackendFacts,
) {
    let endpoint = process.descriptor.endpoint();
    if owners.get(endpoint) == Some(control) {
        owners.remove(endpoint);
    }
    process.endpoint_owned = false;
}

fn live_targets(state: &TopologyState) -> Vec<LiveWorkerTarget> {
    state
        .endpoint_owners
        .values()
        .filter_map(|endpoint| state.registrations.get(endpoint)?.process.as_ref())
        .filter(|facts| facts.eligible())
        .enumerate()
        .map(|(membership_ordinal, facts)| {
            let target = LiveWorkerTarget::new(
                membership_ordinal,
                facts.descriptor.clone(),
                facts.admission_epoch_capability,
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

fn metrics_snapshot(state: &TopologyState) -> WorkerTopologyMetricsSnapshot {
    let mut metrics = WorkerTopologyMetricsSnapshot {
        entries: state.registrations.len(),
        revision: state.revision,
        ..WorkerTopologyMetricsSnapshot::default()
    };
    for facts in state
        .registrations
        .values()
        .filter_map(|row| row.process.as_ref())
    {
        metrics.identity_verified += usize::from(facts.exact_identity_verified);
        match facts.reported_state {
            WorkerReportedState::Running => metrics.reported_running += 1,
            WorkerReportedState::Draining => metrics.reported_draining += 1,
        }
        metrics.endpoint_owned += usize::from(facts.endpoint_owned);
        metrics.endpoint_unowned += usize::from(!facts.endpoint_owned);
        metrics.eligible += usize::from(facts.eligible());
    }
    metrics
}

/// A topology revision advances only when the current placement set changes.
fn advance_if_membership_changed(
    state: &mut TopologyState,
    before: BTreeSet<(WorkerProcessId, RuntimeEndpoint)>,
) -> Result<bool, String> {
    if before == revision_members(state) {
        return Ok(false);
    }
    if let Some(message) = &state.terminal_error {
        return Err(message.clone());
    }
    state.revision = state.revision.checked_add(1).ok_or_else(|| {
        let message = "coordinator topology revision space is exhausted".to_string();
        state.terminal_error = Some(message.clone());
        message
    })?;
    Ok(true)
}

// Design: ADR-0152 (docs/adr/ADR-0152-admission-capability-is-a-ledger-frontier.md)
/// Who this coordinator may place work on, as a comparable set.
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
fn revision_members(state: &TopologyState) -> BTreeSet<(WorkerProcessId, RuntimeEndpoint)> {
    state
        .registrations
        .values()
        .filter_map(|row| row.process.as_ref())
        .filter(|facts| facts.eligible())
        .map(|facts| {
            (
                facts.descriptor.process_id(),
                facts.descriptor.endpoint().clone(),
            )
        })
        .collect()
}

#[cfg(test)]
fn test_heartbeat(descriptor: &WorkerProcessDescriptor) -> HeartbeatOutcome {
    HeartbeatOutcome::Ok {
        descriptor: descriptor.clone(),
        reported_state: WorkerReportedState::Running,
        num_cores: 1,
        admission_epoch_capability: AdmissionEpochCapability::try_from_bytes([7; 16]).unwrap(),
        now_ms: now_ms(),
    }
}

#[cfg(test)]
mod tests;
