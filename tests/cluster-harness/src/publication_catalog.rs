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

//! Test-only transparent Iceberg REST proxy for publication acceptance tests.
//!
//! The proxy owns no catalog state and exposes no catalog extension.  It only
//! recognizes standard REST publication and discovery requests in order to
//! consume one runner-owned fault token. The real REST Catalog remains the
//! only authority for every create, commit, ref, object, and package outcome.

use crate::mv_snapshot_oracle::{
    REFRESH_STATE, RefreshState, compact_publication, ordered_inputs_sha256,
};
use anyhow::{Context, Result};
use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

mod wire;

pub use wire::{
    CatalogObjectName, CatalogResponseObject, CatalogWireAction, CatalogWireRequest,
    CatalogWireTarget, PrivateTableName, PurgeQuery,
};

const MAX_PROXY_BODY_BYTES: usize = 64 * 1024 * 1024;
const MAX_PROXY_RESPONSE_BYTES: usize = 64 * 1024 * 1024;
const MAX_FAULT_TRACE_EVENTS: usize = 256;

#[derive(Clone, Debug)]
pub struct FixtureConfig {
    #[allow(dead_code)]
    pub listen: SocketAddr,
    pub downstream: String,
}

pub struct PublicationCatalogFixture {
    uri: String,
    next_fault: Arc<Mutex<NextFaultState>>,
    mutations: Arc<Mutex<BTreeMap<(String, String), MutationObservation>>>,
    traffic: Arc<Mutex<TrafficCounters>>,
    request_recording: Arc<Mutex<Option<CatalogRequestRecording>>>,
    shutdown: Option<tokio::sync::oneshot::Sender<()>>,
    stopped: tokio::sync::watch::Sender<bool>,
    thread: Option<JoinHandle<()>>,
}

#[derive(Clone)]
pub struct FixtureControl {
    uri: String,
    client: reqwest::blocking::Client,
    next_fault: Arc<Mutex<NextFaultState>>,
    mutations: Arc<Mutex<BTreeMap<(String, String), MutationObservation>>>,
    traffic: Arc<Mutex<TrafficCounters>>,
    request_recording: Arc<Mutex<Option<CatalogRequestRecording>>>,
}

pub struct FixtureFaultGuard {
    control: FixtureControl,
    arm_id: String,
    fault: PublicationFault,
    cleared: bool,
}

pub struct FixtureFaultEvidence {
    events: Vec<String>,
    trace: Value,
}

impl FixtureFaultEvidence {
    pub fn trace(&self) -> &Value {
        &self.trace
    }

    pub fn summary(&self) -> String {
        self.events.join(" -> ")
    }
}

#[derive(Clone)]
struct AppState {
    stopped: tokio::sync::watch::Receiver<bool>,
    downstream: String,
    client: reqwest::Client,
    next_fault: Arc<Mutex<NextFaultState>>,
    next_fault_sequence: Arc<AtomicU64>,
    mutations: Arc<Mutex<BTreeMap<(String, String), MutationObservation>>>,
    traffic: Arc<Mutex<TrafficCounters>>,
    request_recording: Arc<Mutex<Option<CatalogRequestRecording>>>,
    retained_requests: Option<Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>>,
}

/// An observation at the deployment's own proxy listener. Use separate
/// listeners and files when two deployments share the real catalog.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct CatalogRequestObservation {
    pub request_id: u64,
    pub unix_nanos: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire: Option<CatalogWireRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expiry: Option<Box<ExpiryCommitObservation>>,
    #[serde(flatten)]
    pub event: CatalogRequestEvent,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "phase", rename_all = "kebab-case")]
pub enum CatalogRequestEvent {
    Received {
        method: String,
        path: String,
        action: Option<PublicationAction>,
        mv_commit: Option<Box<MvCommitObservation>>,
    },
    Forwarded,
    DownstreamResponse {
        status: u16,
    },
    /// The decoded identity from a complete, successful downstream body.
    DownstreamObject {
        object: CatalogResponseObject,
    },
    /// The deliberate loss of a real downstream response, even if the client exited.
    DownstreamResponseSuppressed {
        status: u16,
    },
    /// The constructed response returned through the original live handler.
    ClientResponse {
        status: u16,
    },
}

/// The exact DELETE exchange and its most recent completed load at forwarding time.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PurgeObservation {
    pub request_id: u64,
    pub target: CatalogObjectName,
    pub query: PurgeQuery,
    pub forwarded: bool,
    pub preceding_load: Option<CatalogResponseObject>,
    pub downstream_status: Option<u16>,
    pub response_suppressed: bool,
    pub client_response_status: Option<u16>,
}

/// Wire conditions and marker keys for a recognized MV commit. Raw payloads,
/// query parameters and headers are never included in the recording.
fn exact_purge_observations(
    observations: Vec<CatalogRequestObservation>,
    target: &CatalogObjectName,
) -> Result<Vec<PurgeObservation>> {
    let mut load_ids = BTreeSet::new();
    let mut latest_load = None;
    let mut purges = BTreeMap::new();
    for observation in observations {
        let id = observation.request_id;
        if let CatalogRequestEvent::Received { .. } = observation.event {
            let Some(wire) = observation.wire else {
                continue;
            };
            if wire.target.namespace != target.namespace
                || wire.target.name.as_deref() != Some(target.name.as_str())
            {
                continue;
            }
            match wire.target.action {
                CatalogWireAction::LoadTable => {
                    load_ids.insert(id);
                }
                CatalogWireAction::PurgeTable => {
                    let query = wire
                        .purge_query
                        .context("purge observation is missing its query")?;
                    purges.insert(
                        id,
                        PurgeObservation {
                            request_id: id,
                            target: target.clone(),
                            query,
                            forwarded: false,
                            preceding_load: None,
                            downstream_status: None,
                            response_suppressed: false,
                            client_response_status: None,
                        },
                    );
                }
                _ => {}
            }
            continue;
        }
        if load_ids.contains(&id) {
            if let CatalogRequestEvent::DownstreamObject { object } = observation.event {
                latest_load = Some(object);
            }
            continue;
        }
        let Some(purge) = purges.get_mut(&id) else {
            continue;
        };
        match observation.event {
            CatalogRequestEvent::Forwarded => {
                purge.forwarded = true;
                purge.preceding_load = latest_load.clone();
            }
            CatalogRequestEvent::DownstreamResponse { status } => {
                purge.downstream_status = Some(status)
            }
            CatalogRequestEvent::DownstreamResponseSuppressed { .. } => {
                purge.response_suppressed = true
            }
            CatalogRequestEvent::ClientResponse { status } => {
                purge.client_response_status = Some(status)
            }
            _ => {}
        }
    }
    Ok(purges.into_values().collect())
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct MvCommitObservation {
    pub kinds: Vec<RetainedMvCommit>,
    pub expected_table_uuid: Option<String>,
    pub expected_main_snapshot: Option<i64>,
    #[serde(default)]
    pub new_main_snapshot: Option<i64>,
    #[serde(default)]
    pub snapshot_record_sha256: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate_state_update: Option<AggregateStateUpdate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aggregate_publication: Option<AggregatePublicationObservation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub publication_snapshot: Option<PublicationSnapshot>,
    pub set_marker_keys: Vec<String>,
    pub removed_marker_keys: Vec<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum AggregateStateUpdate {
    Incremental,
    Complete,
}

/// Enough P metadata to compare two requests without recording their payloads.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct AggregatePublicationObservation {
    pub binding: String,
    pub state_snapshot: i64,
    pub publication_id: [u8; 16],
    pub view_version_id: i32,
    pub refresh_start_timestamp_ms: u64,
    pub ordered_inputs_sha256: String,
}

/// The original publication must move main to one new child of its
/// asserted head. A later carry can repeat P but is a separate operation.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct PublicationSnapshot {
    pub snapshot_id: i64,
    pub parent: Option<i64>,
    pub operation: String,
    pub refresh_state_sha256: String,
}

fn publication_snapshot(request: &Value) -> Option<PublicationSnapshot> {
    result_snapshot(request, RetainedMvCommit::Publication)
}

fn result_snapshot(request: &Value, kind: RetainedMvCommit) -> Option<PublicationSnapshot> {
    expected_table_uuid(request)?;
    let expected = expected_main_requirement(request)?;
    let parent = if expected.is_null() {
        None
    } else {
        Some(expected.as_i64()?)
    };
    let updates = request["updates"].as_array()?;
    let mut main = updates
        .iter()
        .filter(|update| update["action"] == "set-snapshot-ref" && update["ref-name"] == "main");
    let snapshot_id = main.next()?["snapshot-id"].as_i64()?;
    let mut added = updates
        .iter()
        .filter(|update| update["action"] == "add-snapshot");
    let snapshot = &added.next()?["snapshot"];
    let summary = &snapshot["summary"];
    let operation = summary["operation"].as_str()?;
    let witness = summary.get("novarocks.mv.view-version-carry.v1");
    match kind {
        RetainedMvCommit::Publication if witness.is_none() => {}
        RetainedMvCommit::VersionCarry if operation == "append" && parent.is_some() => {
            witness?.as_str()?;
        }
        _ => return None,
    }
    if added.next().is_some()
        || main.next().is_some()
        || Some(snapshot_id) == parent
        || snapshot["snapshot-id"].as_i64()? != snapshot_id
        || snapshot["parent-snapshot-id"] != *expected
        || !matches!(operation, "append" | "overwrite" | "delete")
        || summary["novarocks.document.slot-change.v1"] == "true"
    {
        return None;
    }
    summary[snapshot_record_key(RetainedMvCommit::Publication)?].as_str()?;
    let refresh = summary[REFRESH_STATE].as_str()?;
    Some(PublicationSnapshot {
        snapshot_id,
        parent,
        operation: operation.to_owned(),
        refresh_state_sha256: format!("{:x}", Sha256::digest(refresh)),
    })
}

struct CatalogRequestRecording {
    path: PathBuf,
    file: File,
    next_request_id: u64,
    failure: Option<String>,
}

impl CatalogRequestRecording {
    fn append(&mut self, observation: &CatalogRequestObservation) {
        if self.failure.is_none()
            && let Err(error) = serde_json::to_writer(&mut self.file, observation)
                .context("encode publication REST request observation")
                .and_then(|()| {
                    self.file
                        .write_all(b"\n")
                        .context("terminate publication REST observation")
                })
        {
            self.failure = Some(format!("{error:#}"));
        }
    }
}

/// Cumulative traffic forwarded to the real REST Catalog. Fixture control
/// requests and requests refused before dispatch are excluded.
#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub struct TrafficCounters {
    pub requests: u64,
    pub request_body_bytes: u64,
    pub response_body_bytes: u64,
    pub table_commit_requests: u64,
    pub table_commit_roundtrip_nanos: u64,
    pub by_method: BTreeMap<String, u64>,
    pub by_status: BTreeMap<u16, u64>,
}

#[derive(Default)]
struct MutationObservation {
    history: Option<SnapshotSelection>,
    counts: MutationCounts,
    capture_append: bool,
    manifest_list: Option<String>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MutationCounts {
    pub stage_create_forwarded: usize,
    pub stage_create_succeeded: usize,
    pub table_commit_forwarded: usize,
    pub table_commit_succeeded: usize,
    pub table_commit_pending: usize,
    pub table_load_while_commit_pending: usize,
    pub other_forwarded: usize,
    pub other_succeeded: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetMutationAction {
    StageCreate,
    TableCommit,
    Other,
}

#[derive(Default)]
struct NextFaultState {
    armed: Option<ArmedNextFault>,
    status: Option<ConsumedNextFault>,
    trace_sequence: u64,
    trace: VecDeque<FaultTraceEvent>,
}

#[derive(Debug, Clone, Serialize)]
struct FaultTraceEvent {
    sequence: u64,
    arm_id: String,
    event: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    request: Option<MatchedRequestObservation>,
}

/// Only public request routing facts, never headers, query strings or bodies.
#[derive(Debug, Clone, Serialize)]
struct MatchedRequestObservation {
    method: String,
    namespace: Option<String>,
    table: Option<String>,
    entered_unix_nanos: Option<u64>,
    matched_unix_nanos: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    wire: Option<CatalogWireRequest>,
}

fn observed_unix_nanos() -> Option<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|elapsed| u64::try_from(elapsed.as_nanos()).ok())
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum PublicationAction {
    StageCreate,
    TableCommit,
    NamespaceList,
    TableLoad,
    CatalogMutation,
}

impl PublicationAction {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StageCreate => "stage-create",
            Self::TableCommit => "table-commit",
            Self::NamespaceList => "namespace-list",
            Self::TableLoad => "table-load",
            Self::CatalogMutation => "catalog-mutation",
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum PublicationFault {
    BeforeDispatch,
    BeforeDispatchForbidden,
    BeforeDispatchHoldForConcurrentShell,
    BeforeRequirementCheckHoldForConcurrentShell,
    /// Forward after release and withhold the real catalog's conflict response.
    BeforeRequirementCheckHoldAndLoseConflictResponse,
    BeforeDispatchHoldAcrossCoordinatorExit,
    /// Retain the intercepted write through client exit, then discard it before dispatch.
    BeforeDispatchHoldThenReject,
    AfterCommitBeforeResponse,
    /// Lose the successful response and withhold exact readback until release.
    AfterCommitBeforeResponseHideTableLoad,
    /// Return an ambiguous response without forwarding the original publication.
    UnforwardedPublicationHideTableLoad,
    /// Hold only the original successful staged T publication, preserving its receipt.
    HoldStateCreateSuccess,
    AfterCommitHoldForCoordinatorKill,
    IncompleteDiscovery,
    CorruptPackage,
    StreamResponse,
}

impl PublicationFault {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::BeforeDispatch => "before-dispatch",
            Self::BeforeDispatchForbidden => "before-dispatch-forbidden",
            Self::BeforeDispatchHoldForConcurrentShell => {
                "before-dispatch-hold-for-concurrent-shell"
            }
            Self::BeforeRequirementCheckHoldForConcurrentShell => {
                "before-requirement-check-hold-for-concurrent-shell"
            }
            Self::BeforeRequirementCheckHoldAndLoseConflictResponse => {
                "before-requirement-check-hold-and-lose-conflict-response"
            }
            Self::BeforeDispatchHoldAcrossCoordinatorExit => {
                "before-dispatch-hold-across-coordinator-exit"
            }
            Self::BeforeDispatchHoldThenReject => "before-dispatch-hold-then-reject",
            Self::AfterCommitBeforeResponse => "after-commit-before-response",
            Self::AfterCommitBeforeResponseHideTableLoad => {
                "after-commit-before-response-hide-table-load"
            }
            Self::UnforwardedPublicationHideTableLoad => "unforwarded-publication-hide-table-load",
            Self::HoldStateCreateSuccess => "hold-state-create-success",
            Self::AfterCommitHoldForCoordinatorKill => "after-commit-hold-for-coordinator-kill",
            Self::IncompleteDiscovery => "incomplete-discovery",
            Self::CorruptPackage => "corrupt-package",
            Self::StreamResponse => "stream-response",
        }
    }
}

#[derive(Debug, Clone)]
struct ArmedNextFault {
    arm_id: String,
    action: PublicationAction,
    fault: PublicationFault,
    target: Option<ExactTableTarget>,
    retained_mv_commit: Option<RetainedMvCommit>,
    wire_target: Option<CatalogWireTarget>,
    release: Arc<tokio::sync::Notify>,
    released: Arc<AtomicBool>,
}

#[derive(Debug, Clone)]
struct ConsumedNextFault {
    arm_id: String,
    entered: bool,
    release: Arc<tokio::sync::Notify>,
    released: Arc<AtomicBool>,
    lost_response: Option<ScopedLostResponse>,
}

#[derive(Debug, Clone)]
struct ScopedLostResponse {
    target: ExactTableTarget,
    withhold_table_load: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct ExactTableTarget {
    namespace: String,
    table: String,
}

/// Exact Iceberg wire effects used by cross-FE recovery scenarios.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum RetainedMvCommit {
    Publication,
    VersionCarry,
    AggregateState,
    ManagementSlot,
}

#[derive(Deserialize, Serialize)]
struct ArmNextFaultRequest {
    action: PublicationAction,
    fault: PublicationFault,
    #[serde(default)]
    target: Option<ExactTableTarget>,
    #[serde(default)]
    retained_mv_commit: Option<RetainedMvCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wire_target: Option<CatalogWireTarget>,
}

#[derive(Deserialize, Serialize)]
struct ClearNextFaultResponse {
    entered: bool,
}

#[derive(Deserialize, Serialize)]
struct ArmNextFaultResponse {
    arm_id: String,
}

impl PublicationCatalogFixture {
    pub fn start(downstream: String) -> Result<Self> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")
            .context("reserve publication catalog fixture listener")?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let next_fault = Arc::new(Mutex::new(NextFaultState::default()));
        let mutations = Arc::new(Mutex::new(BTreeMap::new()));
        let traffic = Arc::new(Mutex::new(TrafficCounters::default()));
        let request_recording = Arc::new(Mutex::new(None));
        let (stopped, stopped_rx) = tokio::sync::watch::channel(false);
        let state = AppState {
            stopped: stopped_rx,
            downstream: downstream.trim_end_matches('/').to_string(),
            client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            next_fault: Arc::clone(&next_fault),
            next_fault_sequence: Arc::new(AtomicU64::new(1)),
            mutations: Arc::clone(&mutations),
            traffic: Arc::clone(&traffic),
            request_recording: Arc::clone(&request_recording),
            retained_requests: Some(Arc::new(Mutex::new(Vec::new()))),
        };
        let (shutdown, shutdown_rx) = tokio::sync::oneshot::channel();
        let (ready_tx, ready_rx) = std::sync::mpsc::sync_channel(1);
        let thread = std::thread::Builder::new()
            .name("publication-catalog-fixture".to_string())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("build publication catalog fixture runtime");
                runtime.block_on(async move {
                    let listener = tokio::net::TcpListener::from_std(listener)
                        .expect("adopt publication catalog fixture listener");
                    ready_tx
                        .send(())
                        .expect("signal publication catalog fixture ready");
                    let retained_requests = state
                        .retained_requests
                        .clone()
                        .expect("fixture request owner");
                    axum::serve(listener, router(state))
                        .with_graceful_shutdown(async move {
                            let _ = shutdown_rx.await;
                        })
                        .await
                        .expect("serve publication catalog fixture");
                    let retained = std::mem::take(
                        &mut *retained_requests
                            .lock()
                            .expect("retained publication request ownership"),
                    );
                    for request in retained {
                        request.await.expect("retained publication request exited");
                    }
                });
            })?;
        if let Err(error) = ready_rx.recv_timeout(Duration::from_secs(5)) {
            let _ = stopped.send(true);
            let _ = shutdown.send(());
            let joined = thread.join().is_ok();
            anyhow::bail!(
                "wait for publication catalog fixture readiness: {error}; owner_joined={joined}"
            );
        }
        Ok(Self {
            uri: format!("http://{address}"),
            next_fault,
            mutations,
            traffic,
            request_recording,
            shutdown: Some(shutdown),
            stopped,
            thread: Some(thread),
        })
    }

    pub fn shutdown(&mut self) -> Result<()> {
        let mut failures = Vec::new();
        // Stop handlers and slow response streams before graceful listener join.
        // Notify carries one permit if release races the request's first poll.
        let _ = self.stopped.send(true);
        {
            let next = self.next_fault.lock().expect("publication fault mutex");
            if let Some(armed) = &next.armed {
                armed.released.store(true, Ordering::Release);
                armed.release.notify_one();
            }
            if let Some(status) = &next.status {
                status.released.store(true, Ordering::Release);
                status.release.notify_one();
            }
        }
        if let Some(shutdown) = self.shutdown.take()
            && shutdown.send(()).is_err()
        {
            failures.push("publication fixture exited before its shutdown request");
        }
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            failures.push("publication fixture owner panicked during actual join");
        }
        if failures.is_empty() {
            Ok(())
        } else {
            anyhow::bail!(failures.join("; "))
        }
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }

    pub fn control(&self) -> Result<FixtureControl> {
        Ok(FixtureControl {
            uri: self.uri.clone(),
            client: reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(5))
                .build()?,
            next_fault: Arc::clone(&self.next_fault),
            mutations: Arc::clone(&self.mutations),
            traffic: Arc::clone(&self.traffic),
            request_recording: Arc::clone(&self.request_recording),
        })
    }
}

/// Load the same catalog metadata and vary only the snapshot list exposed
/// to an initial refs request. Explicit history completion always gets all.
#[derive(Default)]
struct SnapshotSelection {
    refs_only: bool,
    responses: Vec<Value>,
}

impl FixtureControl {
    pub fn observe_snapshot_selection(&self, namespace: &str, table: &str, refs_only: bool) {
        self.mutations
            .lock()
            .expect("publication mutation mutex")
            .entry((namespace.into(), table.into()))
            .or_default()
            .history = Some(SnapshotSelection {
            refs_only,
            responses: Vec::new(),
        });
    }

    pub fn finish_snapshot_selection(&self, namespace: &str, table: &str) -> Vec<Value> {
        self.mutations
            .lock()
            .expect("publication mutation mutex")
            .get_mut(&(namespace.into(), table.into()))
            .and_then(|entry| entry.history.take())
            .expect("snapshot selection was configured")
            .responses
    }
}

fn select_snapshots(bytes: &Bytes, refs_only: bool) -> Result<(Bytes, Value)> {
    let mut load: Value = serde_json::from_slice(bytes)?;
    let metadata = &mut load["metadata"];
    let refs: BTreeSet<_> = metadata["refs"]
        .as_object()
        .context("snapshot refs")?
        .values()
        .map(|reference| reference["snapshot-id"].as_i64().context("snapshot id"))
        .collect::<Result<_>>()?;
    let snapshots = metadata["snapshots"]
        .as_array_mut()
        .context("snapshot list")?;
    if refs_only {
        snapshots.retain(|s| {
            s["snapshot-id"]
                .as_i64()
                .is_some_and(|id| refs.contains(&id))
        });
    }
    let ids: Vec<_> = snapshots.iter().map(|s| s["snapshot-id"].clone()).collect();
    let report = json!({"location":load["metadata-location"],"refs_only":refs_only,"ids":ids});
    let bytes = if refs_only {
        Bytes::from(serde_json::to_vec(&load)?)
    } else {
        bytes.clone()
    };
    Ok((bytes, report))
}

impl FixtureControl {
    pub fn uri(&self) -> &str {
        &self.uri
    }

    /// Start recording on a fresh artifact path before giving this listener
    /// to a cluster. The file remains available after fixture shutdown.
    pub fn begin_request_recording(&self, path: &Path) -> Result<()> {
        let mut recording = self
            .request_recording
            .lock()
            .expect("publication REST recording mutex");
        anyhow::ensure!(
            recording.is_none(),
            "publication REST request recording already started"
        );
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .with_context(|| {
                format!(
                    "create publication REST observation file {}",
                    path.display()
                )
            })?;
        *recording = Some(CatalogRequestRecording {
            path: path.to_owned(),
            file,
            next_request_id: 1,
            failure: None,
        });
        Ok(())
    }

    /// Read a consistent prefix while requests may still be held in flight.
    pub fn request_observations(&self) -> Result<Vec<CatalogRequestObservation>> {
        let recording = self
            .request_recording
            .lock()
            .expect("publication REST recording mutex");
        let recording = recording
            .as_ref()
            .context("publication REST request recording is not enabled")?;
        if let Some(failure) = &recording.failure {
            anyhow::bail!("publication REST observation write failed: {failure}");
        }
        let file = File::open(&recording.path).with_context(|| {
            format!(
                "read publication REST observations {}",
                recording.path.display()
            )
        })?;
        BufReader::new(file)
            .lines()
            .map(|line| Ok(serde_json::from_str(&line?)?))
            .collect()
    }

    pub fn purge_observations(&self, target: &CatalogObjectName) -> Result<Vec<PurgeObservation>> {
        exact_purge_observations(self.request_observations()?, target)
    }

    pub fn traffic_snapshot(&self) -> TrafficCounters {
        self.traffic.lock().expect("catalog traffic mutex").clone()
    }

    pub fn mutation_counts(&self, namespace: &str, table: &str) -> MutationCounts {
        self.mutations
            .lock()
            .expect("publication mutation mutex")
            .get(&(namespace.to_string(), table.to_string()))
            .map(|observation| observation.counts)
            .unwrap_or_default()
    }

    /// Select only a single table's next append. Never retain the original
    /// request body, credentials, headers, or unrelated catalog updates.
    pub fn observe_next_append(&self, namespace: &str, table: &str) {
        let mut mutations = self.mutations.lock().expect("publication mutation mutex");
        let observation = mutations
            .entry((namespace.to_owned(), table.to_owned()))
            .or_default();
        observation.capture_append = true;
        observation.manifest_list = None;
    }

    pub fn append_manifest_list(&self, namespace: &str, table: &str) -> Option<String> {
        self.mutations
            .lock()
            .expect("publication mutation mutex")
            .get(&(namespace.to_owned(), table.to_owned()))?
            .manifest_list
            .clone()
    }

    pub fn arm_next(&self, action: &str, fault: &str) -> Result<FixtureFaultGuard> {
        self.arm_next_target(action, fault, None, None)
    }

    pub fn arm_next_for_table(
        &self,
        action: &str,
        fault: &str,
        namespace: &str,
        table: &str,
    ) -> Result<FixtureFaultGuard> {
        self.arm_next_target(
            action,
            fault,
            Some(ExactTableTarget {
                namespace: namespace.to_owned(),
                table: table.to_owned(),
            }),
            None,
        )
    }

    pub fn retain_mv_commit(
        &self,
        namespace: &str,
        table: &str,
        kind: RetainedMvCommit,
    ) -> Result<FixtureFaultGuard> {
        self.fault_mv_commit(
            namespace,
            table,
            kind,
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit,
        )
    }

    pub fn fault_mv_commit(
        &self,
        namespace: &str,
        table: &str,
        kind: RetainedMvCommit,
        fault: PublicationFault,
    ) -> Result<FixtureFaultGuard> {
        self.arm_next_target(
            PublicationAction::TableCommit.as_str(),
            fault.as_str(),
            Some(ExactTableTarget {
                namespace: namespace.to_owned(),
                table: table.to_owned(),
            }),
            Some(kind),
        )
    }

    fn arm_next_target(
        &self,
        action: &str,
        fault: &str,
        target: Option<ExactTableTarget>,
        retained_mv_commit: Option<RetainedMvCommit>,
    ) -> Result<FixtureFaultGuard> {
        self.arm(ArmNextFaultRequest {
            action: parse_action(action)?,
            fault: parse_fault(fault)?,
            target,
            retained_mv_commit,
            wire_target: None,
        })
    }

    pub fn arm_wire_target(
        &self,
        target: CatalogWireTarget,
        fault: PublicationFault,
    ) -> Result<FixtureFaultGuard> {
        self.arm(ArmNextFaultRequest {
            action: PublicationAction::CatalogMutation,
            fault,
            target: None,
            retained_mv_commit: None,
            wire_target: Some(target),
        })
    }

    fn arm(&self, request: ArmNextFaultRequest) -> Result<FixtureFaultGuard> {
        let fault = request.fault;
        let response: ArmNextFaultResponse = self
            .client
            .post(format!("{}/_fixture/publication-faults/next", self.uri))
            .json(&request)
            .send()
            .context("arm publication catalog next-action fault")?
            .error_for_status()
            .context("publication catalog next-action fault was rejected")?
            .json()
            .context("decode publication catalog next-action fault receipt")?;
        Ok(FixtureFaultGuard {
            control: self.clone(),
            arm_id: response.arm_id,
            fault,
            cleared: false,
        })
    }

    fn clear_arm(&self, arm_id: &str) -> Result<bool> {
        let response: ClearNextFaultResponse = self
            .client
            .delete(format!(
                "{}/_fixture/publication-faults/next/{arm_id}",
                self.uri
            ))
            .send()
            .context("clear publication catalog next-action fault")?
            .error_for_status()
            .context("publication catalog next-action fault cleanup was rejected")?
            .json()
            .context("decode publication catalog next-action fault cleanup")?;
        Ok(response.entered)
    }

    fn wait_until_entered(&self, arm_id: &str, deadline: Instant) -> Result<()> {
        loop {
            let entered = self
                .next_fault
                .lock()
                .expect("publication fault mutex")
                .status
                .as_ref()
                .filter(|status| status.arm_id == arm_id)
                .is_some_and(|status| status.entered);
            if entered {
                return Ok(());
            }
            if Instant::now() >= deadline {
                anyhow::bail!(
                    "timed out waiting for publication catalog fault {arm_id} to reach its hold"
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn wait_for_trace_event(&self, arm_id: &str, expected: &str, deadline: Instant) -> Result<()> {
        loop {
            if self
                .next_fault
                .lock()
                .expect("publication fault mutex")
                .trace
                .iter()
                .any(|event| event.arm_id == arm_id && event.event == expected)
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                anyhow::bail!(
                    "timed out waiting for publication catalog fault {arm_id} trace event {expected}"
                );
            }
            std::thread::sleep(Duration::from_millis(25));
        }
    }

    fn trace_events(&self, arm_id: &str) -> Vec<String> {
        let mut events = self
            .next_fault
            .lock()
            .expect("publication fault mutex")
            .trace
            .iter()
            .filter(|event| event.arm_id == arm_id)
            .cloned()
            .collect::<Vec<_>>();
        events.sort_by_key(|event| event.sequence);
        events.into_iter().map(|event| event.event).collect()
    }
}

fn parse_action(value: &str) -> Result<PublicationAction> {
    match value {
        "stage-create" => Ok(PublicationAction::StageCreate),
        "table-commit" => Ok(PublicationAction::TableCommit),
        "namespace-list" => Ok(PublicationAction::NamespaceList),
        "table-load" => Ok(PublicationAction::TableLoad),
        "catalog-mutation" => Ok(PublicationAction::CatalogMutation),
        other => anyhow::bail!("unknown publication catalog action `{other}`"),
    }
}

fn parse_fault(value: &str) -> Result<PublicationFault> {
    match value {
        "before-dispatch" => Ok(PublicationFault::BeforeDispatch),
        "before-dispatch-forbidden" => Ok(PublicationFault::BeforeDispatchForbidden),
        "before-dispatch-hold-for-concurrent-shell" => {
            Ok(PublicationFault::BeforeDispatchHoldForConcurrentShell)
        }
        "before-requirement-check-hold-for-concurrent-shell" => {
            Ok(PublicationFault::BeforeRequirementCheckHoldForConcurrentShell)
        }
        "before-requirement-check-hold-and-lose-conflict-response" => {
            Ok(PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse)
        }
        "before-dispatch-hold-across-coordinator-exit" => {
            Ok(PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit)
        }
        "before-dispatch-hold-then-reject" => Ok(PublicationFault::BeforeDispatchHoldThenReject),
        "after-commit-before-response" => Ok(PublicationFault::AfterCommitBeforeResponse),
        "after-commit-before-response-hide-table-load" => {
            Ok(PublicationFault::AfterCommitBeforeResponseHideTableLoad)
        }
        "unforwarded-publication-hide-table-load" => {
            Ok(PublicationFault::UnforwardedPublicationHideTableLoad)
        }
        "hold-state-create-success" => Ok(PublicationFault::HoldStateCreateSuccess),
        "after-commit-hold-for-coordinator-kill" => {
            Ok(PublicationFault::AfterCommitHoldForCoordinatorKill)
        }
        "incomplete-discovery" => Ok(PublicationFault::IncompleteDiscovery),
        "corrupt-package" => Ok(PublicationFault::CorruptPackage),
        "stream-response" => Ok(PublicationFault::StreamResponse),
        other => anyhow::bail!("unknown publication catalog fault `{other}`"),
    }
}

impl FixtureFaultGuard {
    /// Snapshot the exact arm trace before cleanup consumes the guard. This is
    /// evidence, not a substitute for finish's actual-exit verification.
    pub fn trace(&self) -> Value {
        let state = self
            .control
            .next_fault
            .lock()
            .expect("publication fault mutex");
        Value::Array(
            state
                .trace
                .iter()
                .filter(|event| event.arm_id == self.arm_id)
                .map(|event| json!(event))
                .collect(),
        )
    }

    pub fn wait_until_entered(&self, deadline: Instant) -> Result<()> {
        self.control.wait_until_entered(&self.arm_id, deadline)
    }

    pub fn wait_until_retained(&self, deadline: Instant) -> Result<()> {
        self.control
            .wait_for_trace_event(&self.arm_id, "retained-before-forwarding", deadline)
    }

    pub fn wait_until_stream_paused(&self, deadline: Instant) -> Result<()> {
        self.control
            .wait_for_trace_event(&self.arm_id, "response-stream-paused", deadline)
    }

    pub fn wait_until_stream_exited(&self, deadline: Instant) -> Result<()> {
        self.control
            .wait_for_trace_event(&self.arm_id, "response-stream-exited", deadline)
    }

    pub fn wait_until_downstream_successful_hold(&self, deadline: Instant) -> Result<()> {
        self.control.wait_for_trace_event(
            &self.arm_id,
            "response-held-after-downstream-success",
            deadline,
        )
    }

    pub fn release(&mut self) -> Result<bool> {
        if self.cleared {
            return Ok(true);
        }
        let entered = self.control.clear_arm(&self.arm_id)?;
        self.cleared = true;
        Ok(entered)
    }

    pub fn finish(mut self) -> Result<FixtureFaultEvidence> {
        let entered = self.release()?;
        if !entered {
            anyhow::bail!(
                "publication catalog next-action fault {} was not consumed by its matching REST request",
                self.arm_id
            );
        }
        let terminal_event = match self.fault {
            PublicationFault::BeforeDispatch => "known-not-dispatched",
            PublicationFault::BeforeDispatchForbidden => "forbidden-not-dispatched",
            PublicationFault::BeforeDispatchHoldForConcurrentShell
            | PublicationFault::BeforeRequirementCheckHoldForConcurrentShell => {
                "downstream-response"
            }
            PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse => {
                "conflict-response-dropped"
            }
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
            | PublicationFault::BeforeDispatchHoldThenReject => "retained-request-exited",
            PublicationFault::AfterCommitBeforeResponse
            | PublicationFault::AfterCommitBeforeResponseHideTableLoad => {
                "response-dropped-after-downstream-success"
            }
            PublicationFault::UnforwardedPublicationHideTableLoad => "publication-not-forwarded",
            PublicationFault::HoldStateCreateSuccess => "state-create-response-released",
            // Killing the FE closes its client connection. The proxy handler
            // may be canceled before it can record a post-release response;
            // the pre-kill successful hold and control release are the proof.
            PublicationFault::AfterCommitHoldForCoordinatorKill => {
                "response-held-after-downstream-success"
            }
            PublicationFault::IncompleteDiscovery => "discovery-response-replaced",
            PublicationFault::CorruptPackage => "package-response-corrupted",
            PublicationFault::StreamResponse => "response-stream-exited",
        };
        self.control.wait_for_trace_event(
            &self.arm_id,
            terminal_event,
            Instant::now() + Duration::from_secs(5),
        )?;
        let events = self.control.trace_events(&self.arm_id);
        if self.fault == PublicationFault::BeforeDispatchHoldThenReject
            && (!events.iter().any(|event| event == "known-not-dispatched")
                || events.iter().any(|event| event == "request-forwarded"))
        {
            anyhow::bail!("the held request was not discarded before dispatch: {events:?}");
        }
        if matches!(
            self.fault,
            PublicationFault::AfterCommitBeforeResponseHideTableLoad
                | PublicationFault::UnforwardedPublicationHideTableLoad
        ) {
            let expected =
                usize::from(self.fault == PublicationFault::AfterCommitBeforeResponseHideTableLoad);
            let forwarded = events
                .iter()
                .filter(|event| *event == "request-forwarded")
                .count();
            let withheld = events
                .iter()
                .any(|event| event == "table-load-withheld-after-response-loss");
            let replayed = events.iter().any(|event| event == "target-commit-replayed");
            if forwarded != expected || !withheld || replayed {
                anyhow::bail!(
                    "scoped lost-response fault requires {expected} forwarded commits, an attempted readback, and no replay: {}",
                    events.join(" -> ")
                );
            }
        }
        Ok(FixtureFaultEvidence {
            trace: self.trace(),
            events,
        })
    }
}

impl Drop for FixtureFaultGuard {
    fn drop(&mut self) {
        if !self.cleared {
            let _ = self.release();
        }
    }
}

impl Drop for PublicationCatalogFixture {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            eprintln!("publication fixture cleanup failed: {error:#}");
        }
    }
}

pub async fn serve(config: FixtureConfig) -> Result<()> {
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .context("bind publication catalog fixture listener")?;
    let (_stopped, stopped_rx) = tokio::sync::watch::channel(false);
    let state = AppState {
        stopped: stopped_rx,
        downstream: config.downstream.trim_end_matches('/').to_string(),
        client: reqwest::Client::builder().no_proxy().build()?,
        next_fault: Arc::new(Mutex::new(NextFaultState::default())),
        next_fault_sequence: Arc::new(AtomicU64::new(1)),
        mutations: Arc::new(Mutex::new(BTreeMap::new())),
        traffic: Arc::new(Mutex::new(TrafficCounters::default())),
        request_recording: Arc::new(Mutex::new(None)),
        retained_requests: None,
    };
    axum::serve(listener, router(state))
        .await
        .context("serve publication catalog fixture")
}

fn router(state: AppState) -> Router {
    Router::new()
        .route(
            "/_fixture/catalog-traffic",
            axum::routing::get(catalog_traffic),
        )
        .route("/_fixture/publication-faults/next", post(arm_next_fault))
        .route(
            "/_fixture/publication-faults/next/:arm_id",
            axum::routing::delete(clear_next_fault),
        )
        .fallback(any(dispatch))
        .with_state(state)
}

async fn catalog_traffic(State(state): State<AppState>) -> Json<TrafficCounters> {
    let snapshot = state.traffic.lock().expect("catalog traffic mutex").clone();
    Json(snapshot)
}

async fn arm_next_fault(
    State(state): State<AppState>,
    Json(request): Json<ArmNextFaultRequest>,
) -> Response {
    let lost_response = request.fault == PublicationFault::AfterCommitBeforeResponseHideTableLoad;
    let retain_through_exit = matches!(
        request.fault,
        PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
            | PublicationFault::BeforeDispatchHoldThenReject
    );
    let exact_effect = request.retained_mv_commit.is_some();
    let table_commit = request.action == PublicationAction::TableCommit;
    let drop_conflict =
        request.fault == PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse;
    let exact_effect_supported = table_commit
        && matches!(
            request.fault,
            PublicationFault::BeforeDispatchForbidden
                | PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
                | PublicationFault::BeforeDispatchHoldThenReject
                | PublicationFault::BeforeRequirementCheckHoldForConcurrentShell
                | PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse
                | PublicationFault::AfterCommitBeforeResponse
                | PublicationFault::AfterCommitBeforeResponseHideTableLoad
                | PublicationFault::UnforwardedPublicationHideTableLoad
                | PublicationFault::AfterCommitHoldForCoordinatorKill
        );
    let exact_table_supported = if exact_effect {
        exact_effect_supported
    } else if lost_response
        || request.fault == PublicationFault::BeforeRequirementCheckHoldForConcurrentShell
    {
        table_commit
    } else if retain_through_exit || request.fault == PublicationFault::AfterCommitBeforeResponse {
        request.action == PublicationAction::CatalogMutation
    } else {
        request.action == PublicationAction::TableLoad
            && matches!(
                request.fault,
                PublicationFault::CorruptPackage
                    | PublicationFault::BeforeDispatchForbidden
                    | PublicationFault::BeforeDispatchHoldForConcurrentShell
            )
    };
    let invalid_legacy_selector = (retain_through_exit && state.retained_requests.is_none())
        || request.fault == PublicationFault::HoldStateCreateSuccess
        || (request.fault == PublicationFault::UnforwardedPublicationHideTableLoad
            && request.retained_mv_commit != Some(RetainedMvCommit::Publication))
        || (drop_conflict && request.retained_mv_commit != Some(RetainedMvCommit::AggregateState))
        || (exact_effect && !exact_effect_supported)
        || ((lost_response || retain_through_exit || exact_effect) && request.target.is_none())
        || request.target.as_ref().is_some_and(|target| {
            !exact_table_supported
                || target.namespace.is_empty()
                || target.table.is_empty()
                || target.namespace.contains('/')
                || target.table.contains('/')
        });
    let invalid_selector = match &request.wire_target {
        Some(target) => {
            request.target.is_some()
                || exact_effect
                || request.action != PublicationAction::CatalogMutation
                || !target.is_valid_for(request.fault)
                || !fault_supported_for_wire(target.action, request.fault)
                || (retain_through_exit && state.retained_requests.is_none())
        }
        None => invalid_legacy_selector,
    };
    if invalid_selector {
        return wire_error(
            StatusCode::BAD_REQUEST,
            "fixture-target",
            "invalid publication fault target",
        );
    }
    let arm_id = format!(
        "publication-fault-{}",
        state.next_fault_sequence.fetch_add(1, Ordering::Relaxed)
    );
    let mut next = state.next_fault.lock().expect("publication fault mutex");
    if next.armed.is_some() || next.status.is_some() {
        return wire_error(
            StatusCode::CONFLICT,
            "fixture-busy",
            "a publication catalog fault token is already active",
        );
    }
    next.armed = Some(ArmedNextFault {
        arm_id: arm_id.clone(),
        action: request.action,
        fault: request.fault,
        target: request.target,
        retained_mv_commit: request.retained_mv_commit,
        wire_target: request.wire_target,
        release: Arc::new(tokio::sync::Notify::new()),
        released: Arc::new(AtomicBool::new(false)),
    });
    record_fault_event_locked(&mut next, &arm_id, "armed");
    json_response(StatusCode::OK, json!({"arm_id": arm_id}))
}

fn fault_supported_for_wire(action: CatalogWireAction, fault: PublicationFault) -> bool {
    let read_only = matches!(
        action,
        CatalogWireAction::NamespaceList
            | CatalogWireAction::ListViews
            | CatalogWireAction::ListTables
            | CatalogWireAction::LoadView
            | CatalogWireAction::LoadTable
            | CatalogWireAction::HeadView
    );
    match fault {
        PublicationFault::StreamResponse => action == CatalogWireAction::NamespaceList,
        PublicationFault::HoldStateCreateSuccess => action == CatalogWireAction::PublishStagedTable,
        PublicationFault::BeforeDispatch
        | PublicationFault::BeforeDispatchForbidden
        | PublicationFault::BeforeDispatchHoldForConcurrentShell => true,
        PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
        | PublicationFault::BeforeDispatchHoldThenReject
        | PublicationFault::AfterCommitBeforeResponse
        | PublicationFault::AfterCommitHoldForCoordinatorKill => !read_only,
        PublicationFault::IncompleteDiscovery => matches!(
            action,
            CatalogWireAction::NamespaceList
                | CatalogWireAction::ListViews
                | CatalogWireAction::ListTables
        ),
        _ => false,
    }
}

async fn clear_next_fault(
    State(state): State<AppState>,
    AxumPath(arm_id): AxumPath<String>,
) -> Response {
    let mut next = state.next_fault.lock().expect("publication fault mutex");
    let (entered, release, released) = if let Some(status) = next
        .status
        .as_ref()
        .filter(|status| status.arm_id == arm_id)
    {
        (
            status.entered,
            Arc::clone(&status.release),
            Arc::clone(&status.released),
        )
    } else if let Some(armed) = next.armed.as_ref().filter(|armed| armed.arm_id == arm_id) {
        (
            false,
            Arc::clone(&armed.release),
            Arc::clone(&armed.released),
        )
    } else {
        return wire_error(
            StatusCode::NOT_FOUND,
            "fixture-token",
            "publication catalog fault token is unknown",
        );
    };
    record_fault_event_locked(&mut next, &arm_id, "control-release");
    next.status = None;
    if next
        .armed
        .as_ref()
        .is_some_and(|armed| armed.arm_id == arm_id)
    {
        next.armed = None;
    }
    drop(next);
    released.store(true, Ordering::Release);
    release.notify_one();
    json_response(StatusCode::OK, json!({"entered": entered}))
}

async fn dispatch(State(state): State<AppState>, request: Request) -> Response {
    let entered_unix_nanos = observed_unix_nanos();
    let (parts, body) = request.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_PROXY_BODY_BYTES).await {
        Ok(bytes) => bytes,
        Err(error) => return temporary_failure(error.to_string()),
    };
    let action = standard_catalog_action(&parts.method, parts.uri.path(), &bytes);
    let observation = wire::observe(&parts.method, &parts.uri, &bytes);
    let record_client_response =
        observation.is_some() || action == Some(PublicationAction::TableCommit);
    let request_id = record_catalog_request(
        &state,
        &parts,
        &bytes,
        action,
        observation.clone(),
        entered_unix_nanos,
    );
    let response = dispatch_catalog_request(
        state.clone(),
        parts,
        bytes,
        action,
        observation,
        request_id,
        entered_unix_nanos,
    )
    .await;
    if record_client_response {
        record_catalog_event(
            &state,
            request_id,
            CatalogRequestEvent::ClientResponse {
                status: response.status().as_u16(),
            },
        );
    }
    response
}

async fn dispatch_catalog_request(
    state: AppState,
    parts: axum::http::request::Parts,
    bytes: Bytes,
    action: Option<PublicationAction>,
    observation: Option<CatalogWireRequest>,
    request_id: Option<u64>,
    entered_unix_nanos: Option<u64>,
) -> Response {
    if let Some(action) = action {
        match observe_scoped_lost_response(&state, action, parts.uri.path()) {
            Ok(true) => {
                return forbidden_not_dispatched(
                    "publication fixture withheld table load after lost commit response",
                );
            }
            Ok(false) => {}
            Err(_) => {
                return wire_error(
                    StatusCode::BAD_REQUEST,
                    "fixture-target",
                    "invalid encoded REST table target",
                );
            }
        }
    }
    let mutation_target = mutation_target(&parts.method, action, parts.uri.path(), &bytes);
    if action == Some(PublicationAction::TableLoad)
        && let Some((namespace, table)) = exact_table_target(parts.uri.path())
    {
        let mut mutations = state.mutations.lock().expect("publication mutation mutex");
        let counts = &mut mutations
            .entry((namespace.to_owned(), table.to_owned()))
            .or_default()
            .counts;
        if counts.table_commit_pending > 0 {
            counts.table_load_while_commit_pending += 1;
        }
    }
    let fault = match take_matching_fault(
        &state,
        action,
        observation.as_ref(),
        &parts.method,
        parts.uri.path(),
        &bytes,
        entered_unix_nanos,
    ) {
        Ok(fault) => fault,
        Err(_) => {
            return wire_error(
                StatusCode::BAD_REQUEST,
                "fixture-target",
                "invalid encoded REST table target",
            );
        }
    };
    if let Some(armed) = fault.as_ref()
        && armed.fault == PublicationFault::UnforwardedPublicationHideTableLoad
    {
        record_fault_event(&state, armed, "publication-not-forwarded");
        return temporary_failure("publication REST commit response unavailable");
    }
    if let Some(armed) = fault.as_ref()
        && armed.fault == PublicationFault::BeforeDispatch
    {
        // The fixture proves it did not forward this request. Use a typed
        // non-5xx REST response so the standard client can truthfully classify
        // the operation as known-not-dispatched rather than a transport
        // ambiguity; no private catalog protocol participates.
        record_fault_event(&state, armed, "known-not-dispatched");
        return known_not_dispatched("publication REST request rejected before dispatch");
    }
    if let Some(armed) = fault.as_ref()
        && armed.fault == PublicationFault::BeforeDispatchForbidden
    {
        // A standard REST 403 is a definite authorization rejection: the
        // server refused the request before any catalog side effect, and the
        // fixture proves it by never forwarding the request.
        record_fault_event(&state, armed, "forbidden-not-dispatched");
        return forbidden_not_dispatched("publication REST request forbidden before dispatch");
    }
    if let Some(armed) = fault.as_ref()
        && matches!(
            armed.fault,
            PublicationFault::BeforeDispatchHoldForConcurrentShell
                | PublicationFault::BeforeRequirementCheckHoldForConcurrentShell
                | PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse
        )
    {
        record_fault_event(&state, armed, "before-requirement-check-hold");
        let mut stopped = state.stopped.clone();
        tokio::select! {
            _ = armed.release.notified() => {},
            _ = stopped.changed() => {},
        }
        record_fault_event(&state, armed, "before-requirement-check-release");
    }
    if let Some(armed) = fault.as_ref()
        && matches!(
            armed.fault,
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
                | PublicationFault::BeforeDispatchHoldThenReject
        )
    {
        let armed = armed.clone();
        let retained = state
            .retained_requests
            .clone()
            .expect("validated retained request owner");
        let (result, response) = tokio::sync::oneshot::channel();
        let request = tokio::spawn(async move {
            let mut stopped = state.stopped.clone();
            record_fault_event(&state, &armed, "retained-before-forwarding");
            tokio::select! {
                _ = armed.release.notified() => {},
                _ = stopped.changed() => {},
            }
            let response = if armed.fault == PublicationFault::BeforeDispatchHoldThenReject {
                record_fault_event(&state, &armed, "known-not-dispatched");
                known_not_dispatched("held publication REST request discarded before dispatch")
            } else {
                forward_request(&state, parts, bytes, mutation_target, fault, request_id).await
            };
            record_fault_event(&state, &armed, "retained-request-exited");
            let _ = result.send(response);
        });
        retained
            .lock()
            .expect("retained publication request ownership")
            .push(request);
        return response
            .await
            .unwrap_or_else(|_| temporary_failure("retained publication request did not return"));
    }
    forward_request(&state, parts, bytes, mutation_target, fault, request_id).await
}

async fn forward_request(
    state: &AppState,
    parts: axum::http::request::Parts,
    bytes: Bytes,
    mutation_target: Option<(TargetMutationAction, String, String)>,
    fault: Option<ArmedNextFault>,
    request_id: Option<u64>,
) -> Response {
    if *state.stopped.borrow() {
        return temporary_failure("publication fixture stopped before forwarding");
    }
    if let Some(armed) = fault.as_ref() {
        record_fault_event(state, armed, "request-forwarded");
    }
    if let Some((action, namespace, table)) = mutation_target.as_ref() {
        record_mutation(state, *action, namespace, table, Some(&bytes));
    }
    let method = parts.method.clone();
    let request_body_bytes = bytes.len() as u64;
    let forwarded_at = Instant::now();
    let (response, response_body_bytes) = proxy_request(
        state,
        parts.method,
        parts.uri,
        parts.headers,
        bytes,
        request_id,
    )
    .await;
    if let Some((TargetMutationAction::TableCommit, namespace, table)) = mutation_target.as_ref() {
        let mut mutations = state.mutations.lock().expect("publication mutation mutex");
        let counts = &mut mutations
            .get_mut(&(namespace.to_owned(), table.to_owned()))
            .expect("forwarded commit counter")
            .counts;
        counts.table_commit_pending = counts
            .table_commit_pending
            .checked_sub(1)
            .expect("one forwarded commit exit");
    }
    let roundtrip_nanos = u64::try_from(forwarded_at.elapsed().as_nanos())
        .expect("catalog request duration exceeds u64 nanoseconds");
    record_traffic(
        state,
        &method,
        response.status(),
        request_body_bytes,
        response_body_bytes,
        mutation_target
            .as_ref()
            .is_some_and(|(action, _, _)| *action == TargetMutationAction::TableCommit),
        roundtrip_nanos,
    );
    if response.status().is_success()
        && let Some((action, namespace, table)) = mutation_target.as_ref()
    {
        record_mutation(state, *action, namespace, table, None);
    }
    if let Some(armed) = fault.as_ref() {
        record_fault_event(state, armed, "downstream-response");
        if response.status().is_success() {
            record_fault_event(state, armed, "downstream-success");
        } else if matches!(
            armed.fault,
            PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
                | PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse
        ) && response.status() == StatusCode::CONFLICT
        {
            record_fault_event(state, armed, "downstream-conflict");
        }
        if armed.fault == PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse
            && response.status() == StatusCode::CONFLICT
        {
            record_fault_event(state, armed, "conflict-response-dropped");
            record_catalog_event(
                state,
                request_id,
                CatalogRequestEvent::DownstreamResponseSuppressed {
                    status: response.status().as_u16(),
                },
            );
            return temporary_failure(
                "publication REST response was lost after downstream conflict",
            );
        }
    }
    if let Some(armed) = fault
        && response.status().is_success()
    {
        match armed.fault {
            PublicationFault::AfterCommitBeforeResponse
            | PublicationFault::AfterCommitBeforeResponseHideTableLoad => {
                let mut next = state.next_fault.lock().expect("publication fault mutex");
                if let Some(lost_response) = next
                    .status
                    .as_mut()
                    .filter(|status| status.arm_id == armed.arm_id)
                    .and_then(|status| status.lost_response.as_mut())
                {
                    lost_response.withhold_table_load = true;
                }
                record_fault_event_locked(
                    &mut next,
                    &armed.arm_id,
                    "response-dropped-after-downstream-success",
                );
                drop(next);
                record_catalog_event(
                    state,
                    request_id,
                    CatalogRequestEvent::DownstreamResponseSuppressed {
                        status: response.status().as_u16(),
                    },
                );
                return temporary_failure(
                    "publication REST response was lost after downstream success",
                );
            }
            PublicationFault::HoldStateCreateSuccess
            | PublicationFault::AfterCommitHoldForCoordinatorKill => {
                record_fault_event(state, &armed, "response-held-after-downstream-success");
                let mut stopped = state.stopped.clone();
                tokio::select! {
                    _ = armed.release.notified() => {},
                    _ = stopped.changed() => {},
                }
                if armed.fault == PublicationFault::HoldStateCreateSuccess {
                    record_fault_event(state, &armed, "state-create-response-released");
                    return response;
                }
                record_fault_event(state, &armed, "response-dropped-after-downstream-success");
                record_catalog_event(
                    state,
                    request_id,
                    CatalogRequestEvent::DownstreamResponseSuppressed {
                        status: response.status().as_u16(),
                    },
                );
                return temporary_failure(
                    "publication REST response released after coordinator kill",
                );
            }
            PublicationFault::IncompleteDiscovery => {
                // A valid empty list means discovery completed with no
                // namespaces. The MV contract needs an actual standard REST
                // read failure so SPI classifies this catalog as Incomplete.
                record_fault_event(state, &armed, "discovery-response-replaced");
                return temporary_failure("catalog discovery read failed");
            }
            PublicationFault::CorruptPackage => {
                record_fault_event(state, &armed, "package-response-corrupted");
                return response_with_headers(
                    StatusCode::OK,
                    HeaderMap::new(),
                    Bytes::from_static(b"{corrupt-package"),
                );
            }
            PublicationFault::StreamResponse => {
                return stream_response(state.clone(), armed, response).await;
            }
            PublicationFault::BeforeDispatch
            | PublicationFault::BeforeDispatchForbidden
            | PublicationFault::UnforwardedPublicationHideTableLoad
            | PublicationFault::BeforeDispatchHoldThenReject => {
                unreachable!("returned before dispatch")
            }
            PublicationFault::BeforeDispatchHoldForConcurrentShell
            | PublicationFault::BeforeRequirementCheckHoldForConcurrentShell
            | PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse
            | PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit => {}
        }
    }
    response
}

/// Dropping the HTTP body is an observable exit, including a client deadline.
struct StreamExit {
    state: AppState,
    armed: ArmedNextFault,
}
impl Drop for StreamExit {
    fn drop(&mut self) {
        record_fault_event(&self.state, &self.armed, "response-stream-exited");
    }
}

async fn stream_response(state: AppState, armed: ArmedNextFault, response: Response) -> Response {
    use tokio_stream::StreamExt;
    let (mut parts, body) = response.into_parts();
    let bytes = match axum::body::to_bytes(body, MAX_PROXY_RESPONSE_BYTES).await {
        Ok(bytes) => bytes,
        Err(error) => return temporary_failure(format!("prepare response stream: {error}")),
    };
    parts.headers.remove(axum::http::header::CONTENT_LENGTH);
    record_fault_event(&state, &armed, "response-stream-started");
    let exit = Arc::new(StreamExit {
        state: state.clone(),
        armed: armed.clone(),
    });
    // The exact discovery fault owns an incomplete body until its client
    // disconnects, the caller releases the arm, or the fixture stops.
    if armed
        .wire_target
        .as_ref()
        .is_some_and(|t| t.action == CatalogWireAction::NamespaceList)
    {
        if bytes.len() < 2 {
            return temporary_failure("cannot split the namespace listing");
        }
        let first = bytes.slice(..1);
        let rest = bytes.slice(1..);
        let stream = tokio_stream::iter([(0, first), (1, rest)]).then(move |(index, bytes)| {
            let exit = exit.clone();
            async move {
                if index == 0 {
                    record_fault_event(&exit.state, &exit.armed, "response-stream-chunk");
                    return Ok::<Bytes, std::io::Error>(bytes);
                }
                let mut stopped = exit.state.stopped.clone();
                record_fault_event(&exit.state, &exit.armed, "response-stream-paused");
                if !exit.armed.released.load(Ordering::Acquire) && !*stopped.borrow() {
                    tokio::select! {
                        _=exit.armed.release.notified()=>{},
                        _=stopped.changed()=>{},
                    }
                }
                if *stopped.borrow() {
                    return Err(std::io::Error::other("discovery stream stopped"));
                }
                Ok(bytes)
            }
        });
        return Response::from_parts(parts, Body::from_stream(stream));
    }
    let stream = tokio_stream::iter(bytes.to_vec()).then(move |byte| {
        let exit = Arc::clone(&exit);
        let mut stopped = state.stopped.clone();
        let release = Arc::clone(&armed.release);
        let released = Arc::clone(&armed.released);
        async move {
            if released.load(Ordering::Acquire) || *stopped.borrow() {
                return Err(std::io::Error::other("publication stream stopped"));
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(50)) => {
                    if released.load(Ordering::Acquire) || *stopped.borrow() {
                        return Err(std::io::Error::other("publication stream stopped"));
                    }
                    record_fault_event(&exit.state, &exit.armed, "response-stream-chunk");
                    Ok::<Bytes, std::io::Error>(Bytes::from(vec![byte]))
                },
                _ = stopped.changed() => Err(std::io::Error::other("publication fixture stopped")),
                _ = release.notified() => Err(std::io::Error::other("publication stream released")),
            }
        }
    });
    Response::from_parts(parts, Body::from_stream(stream))
}

fn standard_catalog_action(method: &Method, path: &str, body: &[u8]) -> Option<PublicationAction> {
    if !path.contains("/v1/") {
        return None;
    }
    if method == Method::GET && path.ends_with("/v1/namespaces") {
        return Some(PublicationAction::NamespaceList);
    }
    if method == Method::GET && path.contains("/tables/") {
        return Some(PublicationAction::TableLoad);
    }
    if matches!(method, &Method::DELETE | &Method::PUT | &Method::PATCH) {
        return Some(PublicationAction::CatalogMutation);
    }
    if method != Method::POST {
        return None;
    }
    let value: Value = serde_json::from_slice(body).ok()?;
    if path.ends_with("/tables") && value.get("stage-create").and_then(Value::as_bool) == Some(true)
    {
        return Some(PublicationAction::StageCreate);
    }
    if path.contains("/tables/")
        && value.get("requirements").is_some()
        && value.get("updates").is_some()
    {
        return Some(PublicationAction::TableCommit);
    }
    Some(PublicationAction::CatalogMutation)
}

fn exact_table_target(path: &str) -> Option<(&str, &str)> {
    let (_, rest) = path.split_once("/v1/namespaces/")?;
    let (namespace, table) = rest.split_once("/tables/")?;
    if namespace.is_empty() || namespace.contains('/') || table.is_empty() || table.contains('/') {
        return None;
    }
    Some((namespace, table))
}

/// Split the wire path first, then decode each component exactly once.
fn decoded_exact_table_target(path: &str) -> Result<Option<(Cow<'_, str>, Cow<'_, str>)>> {
    let Some((namespace, table)) = exact_table_target(path) else {
        return Ok(None);
    };
    fn decode(component: &str) -> Result<Cow<'_, str>> {
        // percent-encoding preserves malformed escapes literally. Refuse those
        // before using its strict UTF-8 decoder; this loop performs no decoding.
        let bytes = component.as_bytes();
        for (index, byte) in bytes.iter().enumerate() {
            if *byte == b'%'
                && !(bytes.get(index + 1).is_some_and(u8::is_ascii_hexdigit)
                    && bytes.get(index + 2).is_some_and(u8::is_ascii_hexdigit))
            {
                anyhow::bail!("invalid REST target percent escape");
            }
        }
        let value = percent_encoding::percent_decode_str(component)
            .decode_utf8()
            .context("REST target is not UTF-8")?;
        if value.contains('/') {
            anyhow::bail!("encoded REST target separator is not a name component");
        }
        Ok(value)
    }
    Ok(Some((decode(namespace)?, decode(table)?)))
}

fn mutation_target(
    method: &Method,
    action: Option<PublicationAction>,
    path: &str,
    body: &[u8],
) -> Option<(TargetMutationAction, String, String)> {
    if !matches!(
        method,
        &Method::POST | &Method::PUT | &Method::PATCH | &Method::DELETE
    ) {
        return None;
    }
    let remainder = path.split_once("/v1/namespaces/")?.1;
    let (namespace, table_path) = remainder.split_once("/tables")?;
    if namespace.is_empty() || namespace.contains('/') {
        return None;
    }
    let (kind, table) = if table_path.is_empty() && method == Method::POST {
        let value: Value = serde_json::from_slice(body).ok()?;
        let table = value.get("name")?.as_str()?.to_string();
        let kind = if action == Some(PublicationAction::StageCreate) {
            TargetMutationAction::StageCreate
        } else {
            TargetMutationAction::Other
        };
        (kind, table)
    } else {
        let table = table_path.strip_prefix('/')?.to_string();
        let kind = if method == Method::POST && action == Some(PublicationAction::TableCommit) {
            TargetMutationAction::TableCommit
        } else {
            TargetMutationAction::Other
        };
        (kind, table)
    };
    if table.is_empty() || table.contains('/') {
        return None;
    }
    Some((kind, namespace.to_string(), table))
}

fn append_manifest_list(body: &[u8]) -> Option<String> {
    let request: Value = serde_json::from_slice(body).ok()?;
    let mut snapshots = request["updates"]
        .as_array()?
        .iter()
        .filter(|update| update["action"] == "add-snapshot");
    let snapshot = &snapshots.next()?["snapshot"];
    if snapshots.next().is_some() || snapshot["summary"]["operation"] != "append" {
        return None;
    }
    let location = snapshot["manifest-list"].as_str()?;
    let url = reqwest::Url::parse(location).ok()?;
    (url.scheme() == "s3"
        && url.username().is_empty()
        && url.password().is_none()
        && url.query().is_none()
        && url.fragment().is_none())
    .then(|| location.to_owned())
}

fn record_mutation(
    state: &AppState,
    action: TargetMutationAction,
    namespace: &str,
    table: &str,
    forwarded_body: Option<&[u8]>,
) {
    let mut mutations = state.mutations.lock().expect("publication mutation mutex");
    let observation = mutations
        .entry((namespace.to_string(), table.to_string()))
        .or_default();
    if let Some(body) = forwarded_body
        && action == TargetMutationAction::TableCommit
        && std::mem::take(&mut observation.capture_append)
    {
        observation.manifest_list = append_manifest_list(body);
    }
    let counts = &mut observation.counts;
    match (action, forwarded_body.is_none()) {
        (TargetMutationAction::StageCreate, false) => counts.stage_create_forwarded += 1,
        (TargetMutationAction::StageCreate, true) => counts.stage_create_succeeded += 1,
        (TargetMutationAction::TableCommit, false) => {
            counts.table_commit_forwarded += 1;
            counts.table_commit_pending += 1;
        }
        (TargetMutationAction::TableCommit, true) => counts.table_commit_succeeded += 1,
        (TargetMutationAction::Other, false) => counts.other_forwarded += 1,
        (TargetMutationAction::Other, true) => counts.other_succeeded += 1,
    }
}

/// Keep the matching GET evidence unavailable until the original statement exits.
fn observe_scoped_lost_response(
    state: &AppState,
    action: PublicationAction,
    path: &str,
) -> Result<bool> {
    if !matches!(
        action,
        PublicationAction::TableLoad | PublicationAction::TableCommit
    ) {
        return Ok(false);
    }
    let mut next = state.next_fault.lock().expect("publication fault mutex");
    let Some(status) = next.status.as_ref() else {
        return Ok(false);
    };
    let Some(lost_response) = &status.lost_response else {
        return Ok(false);
    };
    if !matches_exact_target(&lost_response.target, path)? {
        return Ok(false);
    }
    let event = match action {
        PublicationAction::TableLoad if lost_response.withhold_table_load => {
            "table-load-withheld-after-response-loss"
        }
        // Keep a repeat dispatch transparent so the test can observe its real
        // effect. The guard still fails independently of the SQL result.
        PublicationAction::TableCommit => "target-commit-replayed",
        _ => return Ok(false),
    };
    let arm_id = status.arm_id.clone();
    record_fault_event_locked(&mut next, &arm_id, event);
    Ok(action == PublicationAction::TableLoad)
}

fn matches_exact_target(target: &ExactTableTarget, path: &str) -> Result<bool> {
    Ok(decoded_exact_table_target(path)?
        .is_some_and(|(namespace, table)| namespace == target.namespace && table == target.table))
}

fn take_matching_fault(
    state: &AppState,
    action: Option<PublicationAction>,
    observation: Option<&CatalogWireRequest>,
    method: &Method,
    path: &str,
    body: &[u8],
    entered_unix_nanos: Option<u64>,
) -> Result<Option<ArmedNextFault>> {
    let mut next = state.next_fault.lock().expect("publication fault mutex");
    let Some(armed) = next.armed.as_ref() else {
        return Ok(None);
    };
    if let Some(expected) = &armed.wire_target {
        if !observation.is_some_and(|wire| {
            if armed.fault == PublicationFault::HoldStateCreateSuccess {
                wire.target.action == CatalogWireAction::PublishStagedTable
                    && wire.target.namespace == expected.namespace
                    && wire.private_table_name == Some(PrivateTableName::AggregateState)
            } else {
                wire.target == *expected
            }
        }) {
            return Ok(None);
        }
    } else if Some(armed.action) != action {
        return Ok(None);
    }
    if armed.wire_target.is_none()
        && armed.fault == PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit
        && action == Some(PublicationAction::CatalogMutation)
        && *method != Method::DELETE
    {
        return Ok(None);
    }
    if let Some(target) = &armed.target
        && !matches_exact_target(target, path)?
    {
        return Ok(None);
    }
    if let Some(kind) = armed.retained_mv_commit
        && !is_retained_mv_commit(body, kind)
    {
        return Ok(None);
    }
    let matched_unix_nanos = observed_unix_nanos();
    // Consume the arm before the request is dispatched. In particular, a
    // definite OCC conflict may cause the product to issue one fresh attempt;
    // that second standard request must not re-enter this one-shot hold.
    let armed = next.armed.take().expect("matching arm exists");
    next.status = Some(ConsumedNextFault {
        arm_id: armed.arm_id.clone(),
        entered: true,
        release: Arc::clone(&armed.release),
        released: Arc::clone(&armed.released),
        lost_response: matches!(
            armed.fault,
            PublicationFault::AfterCommitBeforeResponseHideTableLoad
                | PublicationFault::UnforwardedPublicationHideTableLoad
        )
        .then(|| ScopedLostResponse {
            target: armed.target.clone().expect("scoped lost-response target"),
            withhold_table_load: armed.fault
                == PublicationFault::UnforwardedPublicationHideTableLoad,
        }),
    });
    record_fault_event_locked(&mut next, &armed.arm_id, "matched");
    // Only the actual matched request allocates diagnostic routing strings.
    let target = exact_table_target(path);
    next.trace
        .back_mut()
        .expect("the matched event was just recorded")
        .request = Some(MatchedRequestObservation {
        method: method.as_str().to_owned(),
        namespace: target.map(|(namespace, _)| namespace.to_owned()),
        table: target.map(|(_, table)| table.to_owned()),
        entered_unix_nanos,
        matched_unix_nanos,
        wire: observation.cloned(),
    });
    Ok(Some(armed))
}

fn is_retained_mv_commit(body: &[u8], kind: RetainedMvCommit) -> bool {
    serde_json::from_slice(body).is_ok_and(|request| {
        expected_main_requirement(&request).is_some_and(|expected| {
            expected.is_i64() || (kind == RetainedMvCommit::AggregateState && expected.is_null())
        }) && (kind != RetainedMvCommit::AggregateState || expected_table_uuid(&request).is_some())
            && matches_mv_commit_updates(&request, kind)
    })
}

fn expected_main_requirement(request: &Value) -> Option<&Value> {
    request["requirements"]
        .as_array()?
        .iter()
        .find(|requirement| {
            requirement["type"] == "assert-ref-snapshot-id" && requirement["ref"] == "main"
        })?
        .get("snapshot-id")
}

fn expected_table_uuid(request: &Value) -> Option<&str> {
    request["requirements"]
        .as_array()?
        .iter()
        .find(|requirement| requirement["type"] == "assert-table-uuid")?
        .get("uuid")?
        .as_str()
}

fn matches_mv_commit_updates(request: &Value, kind: RetainedMvCommit) -> bool {
    if matches!(
        kind,
        RetainedMvCommit::Publication | RetainedMvCommit::VersionCarry
    ) {
        return result_snapshot(request, kind).is_some();
    }
    let Some(updates) = request["updates"].as_array() else {
        return false;
    };
    let Some(main) = new_main_snapshot(updates) else {
        return false;
    };
    const SLOT_CHANGE: &str = "novarocks.document.slot-change.v1";
    if kind == RetainedMvCommit::ManagementSlot {
        const MANAGEMENT: &str = "novarocks.doc.v2.slot.novarocks.storage~management";
        let writes_original_slot = updates.iter().any(|update| {
            update["action"] == "set-properties"
                && update["updates"][MANAGEMENT]
                    .as_str()
                    .and_then(|slot| serde_json::from_str::<Value>(slot).ok())
                    .is_some_and(|slot| slot["writer"].as_i64() == Some(main))
        });
        return writes_original_slot
            && updates.iter().any(|update| {
                update["action"] == "add-snapshot"
                    && update["snapshot"]["snapshot-id"].as_i64() == Some(main)
                    && update["snapshot"]["summary"]["operation"] == "replace"
                    && update["snapshot"]["summary"][SLOT_CHANGE] == "true"
            });
    }
    let key = snapshot_record_key(kind).expect("other effect handled above");
    updates.iter().any(|update| {
        update["action"] == "add-snapshot"
            && update["snapshot"]["snapshot-id"].as_i64() == Some(main)
            && update["snapshot"]["summary"][SLOT_CHANGE] != "true"
            && update["snapshot"]["summary"].get(key).is_some()
    })
}

fn snapshot_record_key(kind: RetainedMvCommit) -> Option<&'static str> {
    match kind {
        RetainedMvCommit::Publication | RetainedMvCommit::VersionCarry => {
            Some("novarocks.doc.v2.record.novarocks.mv~publication")
        }
        RetainedMvCommit::AggregateState => {
            Some("novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state")
        }
        RetainedMvCommit::ManagementSlot => None,
    }
}

fn new_main_snapshot(updates: &[Value]) -> Option<i64> {
    updates
        .iter()
        .rev()
        .find(|update| update["action"] == "set-snapshot-ref" && update["ref-name"] == "main")
        .and_then(|update| update["snapshot-id"].as_i64())
}

fn record_catalog_request(
    state: &AppState,
    parts: &axum::http::request::Parts,
    body: &[u8],
    action: Option<PublicationAction>,
    wire: Option<CatalogWireRequest>,
    entered_unix_nanos: Option<u64>,
) -> Option<u64> {
    let mut recording = state
        .request_recording
        .lock()
        .expect("publication REST recording mutex");
    let recording = recording.as_mut()?;
    let request_id = recording.next_request_id;
    recording.next_request_id += 1;
    let mv_commit = if action == Some(PublicationAction::TableCommit) {
        observe_mv_commit(body).map(Box::new)
    } else {
        None
    };
    recording.append(&CatalogRequestObservation {
        request_id,
        unix_nanos: entered_unix_nanos,
        expiry: if action == Some(PublicationAction::TableCommit) {
            observe_expiry_commit(body).map(Box::new)
        } else {
            None
        },
        wire,
        event: CatalogRequestEvent::Received {
            method: parts.method.as_str().to_owned(),
            path: parts.uri.path().to_owned(),
            action,
            mv_commit,
        },
    });
    Some(request_id)
}

fn record_catalog_event(state: &AppState, request_id: Option<u64>, event: CatalogRequestEvent) {
    if let Some(request_id) = request_id {
        let mut recording = state
            .request_recording
            .lock()
            .expect("publication REST recording mutex");
        recording
            .as_mut()
            .expect("original publication REST recording remains active")
            .append(&CatalogRequestObservation {
                request_id,
                unix_nanos: observed_unix_nanos(),
                wire: None,
                expiry: None,
                event,
            });
    }
}

/// Evidence from a single marked expiry POST. Keep payloads and marker contents private.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct ExpiryCommitObservation {
    pub table_uuid: String,
    pub main: i64,
    pub removed_snapshots: BTreeSet<i64>,
    pub marker_sha256: String,
}

fn observe_expiry_commit(body: &[u8]) -> Option<ExpiryCommitObservation> {
    let request: Value = serde_json::from_slice(body).ok()?;
    let mut removed_snapshots = BTreeSet::new();
    let mut marker = None;
    for update in request["updates"].as_array()? {
        match update["action"].as_str()? {
            "set-properties" => {
                marker = update["updates"]["novarocks.connector.maintenance.v2"].as_str()
            }
            "remove-snapshots" => {
                for id in update["snapshot-ids"].as_array()? {
                    removed_snapshots.insert(id.as_i64()?);
                }
            }
            "add-snapshot" => return None,
            _ => {}
        }
    }
    if removed_snapshots.is_empty() {
        return None;
    }
    Some(ExpiryCommitObservation {
        table_uuid: expected_table_uuid(&request)?.into(),
        main: expected_main_requirement(&request)?.as_i64()?,
        removed_snapshots,
        marker_sha256: format!("{:x}", Sha256::digest(marker?)),
    })
}

fn observe_mv_commit(body: &[u8]) -> Option<MvCommitObservation> {
    let request: Value = serde_json::from_slice(body).ok()?;
    let expected_main = expected_main_requirement(&request)?;
    if !expected_main.is_i64() && !expected_main.is_null() {
        return None;
    }
    let kinds = [
        RetainedMvCommit::ManagementSlot,
        RetainedMvCommit::Publication,
        RetainedMvCommit::VersionCarry,
        RetainedMvCommit::AggregateState,
    ]
    .into_iter()
    .filter(|kind| matches_mv_commit_updates(&request, *kind))
    .collect::<Vec<_>>();
    if kinds.is_empty() {
        return None;
    }
    let updates = request["updates"].as_array()?;
    let expected_table_uuid = expected_table_uuid(&request).map(str::to_owned);
    const MARKER_PREFIX: &str = "novarocks.doc.v2.mark.novarocks.mv~";
    let set_marker_keys = updates
        .iter()
        .filter(|update| update["action"] == "set-properties")
        .filter_map(|update| update["updates"].as_object())
        .flat_map(|properties| properties.keys())
        .filter(|key| key.starts_with(MARKER_PREFIX))
        .cloned()
        .collect();
    let removed_marker_keys = updates
        .iter()
        .filter(|update| update["action"] == "remove-properties")
        .filter_map(|update| update["removals"].as_array())
        .flatten()
        .filter_map(Value::as_str)
        .filter(|key| key.starts_with(MARKER_PREFIX))
        .map(str::to_owned)
        .collect();
    let new_main_snapshot = new_main_snapshot(updates);
    let publication_snapshot = publication_snapshot(&request);
    let snapshot_summary = new_main_snapshot.and_then(|id| {
        updates
            .iter()
            .find(|update| {
                update["action"] == "add-snapshot"
                    && update["snapshot"]["snapshot-id"].as_i64() == Some(id)
            })
            .and_then(|update| update["snapshot"]["summary"].as_object())
    });
    let snapshot_record_sha256 = snapshot_summary
        .map(|summary| {
            kinds
                .iter()
                .filter_map(|kind| snapshot_record_key(*kind))
                .filter_map(|key| Some((key, summary.get(key)?.as_str()?)))
                .map(|(key, frame)| (key.to_owned(), format!("{:x}", Sha256::digest(frame))))
                .collect()
        })
        .unwrap_or_default();
    let aggregate_state_update = snapshot_summary
        .and_then(|summary| summary.get(snapshot_record_key(RetainedMvCommit::AggregateState)?))
        .and_then(Value::as_str)
        .and_then(aggregate_state_update);
    let aggregate_publication = snapshot_summary.and_then(|summary| {
        let frame = summary
            .get(snapshot_record_key(RetainedMvCommit::Publication)?)?
            .as_str()?;
        let refresh_state = summary.get(REFRESH_STATE)?.as_str()?;
        aggregate_publication_observation(frame, refresh_state)
    });
    Some(MvCommitObservation {
        kinds,
        expected_table_uuid,
        expected_main_snapshot: expected_main.as_i64(),
        new_main_snapshot,
        snapshot_record_sha256,
        aggregate_state_update,
        aggregate_publication,
        publication_snapshot,
        set_marker_keys,
        removed_marker_keys,
    })
}

fn aggregate_state_update(frame: &str) -> Option<AggregateStateUpdate> {
    // Project only the update discriminator from the v3 payload prefix.
    // The complete state and its computation version are inspected on the lake.
    let (_, payload) = bound_record_payload(frame)?;
    let mut prefix = [0_u8; 22];
    let mut written = 0;
    if !visit_base64url(payload, |byte| {
        if written < prefix.len() {
            prefix[written] = byte;
        }
        written += 1;
    })? || written < prefix.len()
        || prefix[..4] != [0x08, 0x03, 0x12, 0x10]
        || prefix[20] != 0x20
    {
        return None;
    }
    match prefix[21] {
        1 => Some(AggregateStateUpdate::Incremental),
        2 => Some(AggregateStateUpdate::Complete),
        _ => None,
    }
}

fn aggregate_publication_observation(
    frame: &str,
    refresh_state: &str,
) -> Option<AggregatePublicationObservation> {
    let (binding, payload) = bound_record_payload(frame)?;
    // P includes a variable-length policy section after the row count.
    let mut bytes = Vec::with_capacity(payload.len());
    if !visit_base64url(payload, |byte| bytes.push(byte))? {
        return None;
    }
    let publication = compact_publication(&bytes, true).ok()?;
    let refresh = RefreshState::from_summary_text(refresh_state).ok()?;
    Some(AggregatePublicationObservation {
        binding: binding.to_owned(),
        state_snapshot: publication.state_snapshot?,
        publication_id: publication.id,
        view_version_id: refresh.view_version_id,
        refresh_start_timestamp_ms: refresh.refresh_start_timestamp_ms,
        ordered_inputs_sha256: ordered_inputs_sha256(&publication.inputs).ok()?,
    })
}

pub(crate) fn bound_record_payload(frame: &str) -> Option<(&str, &str)> {
    let (binding, payload) = frame.strip_prefix("2.")?.split_once('.')?;
    (binding.len() == 64
        && binding
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')))
    .then_some((binding, payload))
}

pub(crate) fn visit_base64url(payload: &str, mut visit: impl FnMut(u8)) -> Option<bool> {
    let mut accumulator = 0_u16;
    let mut bits = 0;
    for ch in payload.bytes() {
        let value = match ch {
            b'A'..=b'Z' => ch - b'A',
            b'a'..=b'z' => ch - b'a' + 26,
            b'0'..=b'9' => ch - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        accumulator = (accumulator << 6) | u16::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            visit((accumulator >> bits) as u8);
            accumulator &= (1 << bits) - 1;
        }
    }
    Some(bits <= 4 && accumulator == 0)
}

fn record_fault_event(state: &AppState, armed: &ArmedNextFault, event: &str) {
    let mut next = state.next_fault.lock().expect("publication fault mutex");
    record_fault_event_locked(&mut next, &armed.arm_id, event);
}

fn record_fault_event_locked(state: &mut NextFaultState, arm_id: &str, event: &str) {
    state.trace_sequence = state.trace_sequence.saturating_add(1);
    while state.trace.len() >= MAX_FAULT_TRACE_EVENTS {
        state.trace.pop_front();
    }
    state.trace.push_back(FaultTraceEvent {
        sequence: state.trace_sequence,
        arm_id: arm_id.to_string(),
        event: event.to_string(),
        request: None,
    });
}

fn record_traffic(
    state: &AppState,
    method: &Method,
    status: StatusCode,
    request_body_bytes: u64,
    response_body_bytes: u64,
    is_table_commit: bool,
    roundtrip_nanos: u64,
) {
    let mut traffic = state.traffic.lock().expect("catalog traffic mutex");
    traffic.requests += 1;
    traffic.request_body_bytes += request_body_bytes;
    traffic.response_body_bytes += response_body_bytes;
    if is_table_commit {
        traffic.table_commit_requests += 1;
        traffic.table_commit_roundtrip_nanos += roundtrip_nanos;
    }
    *traffic
        .by_method
        .entry(method.as_str().to_string())
        .or_default() += 1;
    *traffic.by_status.entry(status.as_u16()).or_default() += 1;
}

async fn proxy_request(
    state: &AppState,
    method: Method,
    uri: axum::http::Uri,
    headers: HeaderMap,
    bytes: Bytes,
    request_id: Option<u64>,
) -> (Response, u64) {
    let selection = if method == Method::GET
        && let Some((ns, table)) = exact_table_target(uri.path())
    {
        let key = (ns.to_owned(), table.to_owned());
        state
            .mutations
            .lock()
            .expect("publication mutation mutex")
            .get(&key)
            .and_then(|entry| entry.history.as_ref())
            .map(|history| {
                (
                    key,
                    history.refs_only && uri.query() == Some("snapshots=refs"),
                )
            })
    } else {
        None
    };
    let url = if selection.is_some() {
        format!("{}{}?snapshots=all", state.downstream, uri.path())
    } else {
        format!(
            "{}{}",
            state.downstream,
            uri.path_and_query()
                .map(|value| value.as_str())
                .unwrap_or("/")
        )
    };
    let mut outbound = state.client.request(method, url).body(bytes);
    for (name, value) in &headers {
        if name != axum::http::header::HOST && name != axum::http::header::CONTENT_LENGTH {
            outbound = outbound.header(name, value);
        }
    }
    let mut stopped = state.stopped.clone();
    if *stopped.borrow() {
        return (
            temporary_failure("publication fixture stopped before downstream dispatch"),
            0,
        );
    }
    record_catalog_event(state, request_id, CatalogRequestEvent::Forwarded);
    let response = match tokio::select! {
        result = outbound.send() => result,
        _ = stopped.changed() => return (temporary_failure("publication fixture stopped before downstream headers"), 0),
    } {
        Ok(response) => response,
        Err(error) => {
            return (
                temporary_failure(format!("downstream REST request failed: {error}")),
                0,
            );
        }
    };
    let status = response.status();
    record_catalog_event(
        state,
        request_id,
        CatalogRequestEvent::DownstreamResponse {
            status: status.as_u16(),
        },
    );
    let headers = response.headers().clone();
    if headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<usize>().ok())
        .is_some_and(|length| length > MAX_PROXY_RESPONSE_BYTES)
    {
        return (
            temporary_failure("downstream REST response exceeds publication proxy limit"),
            0,
        );
    }
    if *stopped.borrow() {
        return (
            temporary_failure("publication fixture stopped before downstream body"),
            0,
        );
    }
    let bytes = match tokio::select! {
        result = response.bytes() => result,
        _ = stopped.changed() => return (temporary_failure("publication fixture stopped during downstream body"), 0),
    } {
        Ok(bytes) => bytes,
        Err(error) => {
            return (
                temporary_failure(format!("read downstream REST response: {error}")),
                0,
            );
        }
    };
    if bytes.len() > MAX_PROXY_RESPONSE_BYTES {
        return (
            temporary_failure("downstream REST response exceeds publication proxy limit"),
            0,
        );
    }
    if request_id.is_some()
        && status.is_success()
        && let Some(object) = wire::response_object(&bytes)
    {
        record_catalog_event(
            state,
            request_id,
            CatalogRequestEvent::DownstreamObject { object },
        );
    }
    let bytes = if status.is_success()
        && let Some((key, refs_only)) = selection
    {
        match select_snapshots(&bytes, refs_only) {
            Ok((selected, report)) => {
                if let Some(history) = state
                    .mutations
                    .lock()
                    .expect("publication mutation mutex")
                    .get_mut(&key)
                    .and_then(|entry| entry.history.as_mut())
                {
                    history.responses.push(report);
                }
                selected
            }
            Err(error) => {
                return (
                    temporary_failure(format!("select snapshot history: {error}")),
                    0,
                );
            }
        }
    } else {
        bytes
    };
    let response_body_bytes = bytes.len() as u64;
    (
        response_with_headers(status, headers, bytes),
        response_body_bytes,
    )
}

fn response_with_headers(status: StatusCode, headers: HeaderMap, bytes: Bytes) -> Response {
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    for (name, value) in &headers {
        if name != axum::http::header::CONTENT_LENGTH
            && name != axum::http::header::TRANSFER_ENCODING
        {
            response.headers_mut().insert(name, value.clone());
        }
    }
    response
}

fn json_response(status: StatusCode, value: Value) -> Response {
    (status, Json(value)).into_response()
}

fn wire_error(status: StatusCode, kind: &str, message: impl Into<String>) -> Response {
    json_response(
        status,
        json!({"error": {"kind": kind, "message": message.into()}}),
    )
}

fn temporary_failure(message: impl Into<String>) -> Response {
    wire_error(StatusCode::SERVICE_UNAVAILABLE, "ambiguous", message)
}

fn known_not_dispatched(message: impl Into<String>) -> Response {
    wire_error(StatusCode::BAD_REQUEST, "known-not-dispatched", message)
}

/// A standard Iceberg REST `ErrorModel` 403 for a request never forwarded.
fn forbidden_not_dispatched(message: impl Into<String>) -> Response {
    json_response(
        StatusCode::FORBIDDEN,
        json!({
            "error": {
                "message": message.into(),
                "type": "ForbiddenException",
                "code": StatusCode::FORBIDDEN.as_u16(),
            }
        }),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn expiry_requires_exact_main_uuid_removals_and_marker_without_exposing_its_value() {
        let mut request = json!({"requirements":[
            {"type":"assert-table-uuid","uuid":"t"},
            {"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":7}
        ],"updates":[
            {"action":"remove-snapshots","snapshot-ids":[2,3]},
            {"action":"set-properties","updates":{"novarocks.connector.maintenance.v2":"private-marker"}}
        ]});
        let observe =
            |value: &Value| super::observe_expiry_commit(&serde_json::to_vec(value).unwrap());
        let expiry = observe(&request).unwrap();
        assert_eq!(expiry.table_uuid, "t");
        assert_eq!(expiry.main, 7);
        assert_eq!(expiry.removed_snapshots, [2, 3].into());
        assert!(
            !serde_json::to_string(&expiry)
                .unwrap()
                .contains("private-marker")
        );
        request["updates"][1]["updates"] = json!({});
        assert!(observe(&request).is_none());
    }

    #[test]
    fn capture_only_a_single_append_manifest_without_request_secrets() {
        let update = json!({"action":"add-snapshot","snapshot":{
            "summary":{"operation":"append"}, "manifest-list":"s3://warehouse/table/snap.avro",
        }});
        let request =
            |updates: Vec<Value>| serde_json::to_vec(&json!({"updates":updates})).unwrap();
        assert_eq!(
            super::append_manifest_list(&request(vec![update.clone()])).as_deref(),
            Some("s3://warehouse/table/snap.avro")
        );
        assert!(
            super::append_manifest_list(&request(vec![update.clone(), update.clone()])).is_none()
        );
        let mut other = update.clone();
        other["snapshot"]["summary"]["operation"] = json!("delete");
        assert!(super::append_manifest_list(&request(vec![other])).is_none());
        let mut private = update;
        private["snapshot"]["manifest-list"] =
            json!("s3://warehouse/table/list.avro?secret=hidden");
        assert!(super::append_manifest_list(&request(vec![private])).is_none());
    }

    #[test]
    fn publication_observation_requires_the_original_child_and_excludes_version_carries() {
        let mut request = json!({
            "requirements":[{"type":"assert-table-uuid","uuid":"01010101-0101-0101-0101-010101010101"},
                            {"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":5}],
            "updates":[{"action":"add-snapshot","snapshot":{"snapshot-id":7,"parent-snapshot-id":5,
                "summary":{"operation":"overwrite","novarocks.doc.v2.record.novarocks.mv~publication":"P","refresh-state":"state"}}},
                {"action":"set-snapshot-ref","ref-name":"main","snapshot-id":7}]
        });
        let observed = publication_snapshot(&request).unwrap();
        assert_eq!(observed.parent, Some(5));
        assert_eq!(observed.snapshot_id, 7);
        assert_eq!(observed.operation, "overwrite");
        assert_eq!(
            observed.refresh_state_sha256,
            format!("{:x}", Sha256::digest("state"))
        );
        request["updates"][1]["snapshot-id"] = json!(6);
        assert!(publication_snapshot(&request).is_none());
        request["updates"][1]["snapshot-id"] = json!(7);
        request["updates"][0]["snapshot"]["parent-snapshot-id"] = json!(6);
        assert!(publication_snapshot(&request).is_none());
        request["updates"][0]["snapshot"]["parent-snapshot-id"] = json!(5);
        request["updates"][0]["snapshot"]["summary"]["operation"] = json!("replace");
        assert!(publication_snapshot(&request).is_none());
        request["updates"][0]["snapshot"]["summary"]["operation"] = json!("append");
        request["updates"][0]["snapshot"]["summary"]["novarocks.mv.view-version-carry.v1"] =
            json!("carry");
        assert!(publication_snapshot(&request).is_none());
        let body = serde_json::to_vec(&request).unwrap();
        assert!(is_retained_mv_commit(&body, RetainedMvCommit::VersionCarry));
        assert_eq!(
            observe_mv_commit(&body).unwrap().kinds,
            vec![RetainedMvCommit::VersionCarry]
        );
        request["updates"][0]["snapshot"]["summary"]["operation"] = json!("replace");
        assert!(!matches_mv_commit_updates(
            &request,
            RetainedMvCommit::VersionCarry
        ));
    }

    /// Consume the complete bounded request before the downstream fixture replies.
    /// TCP may split either headers or body across arbitrary reads.
    fn consume_downstream_request(socket: &mut std::net::TcpStream) -> String {
        use std::io::{BufRead, Read};
        let mut reader = std::io::BufReader::new(socket);
        let mut content_length = 0;
        let mut header_bytes = 0;
        let mut request_line = None;
        loop {
            let mut line = String::new();
            let count = reader.read_line(&mut line).unwrap();
            assert!(count > 0, "Downstream request ended before its headers");
            header_bytes += count;
            assert!(
                header_bytes <= 16 * 1024,
                "Fixture request headers exceed their bound"
            );
            if request_line.is_none() {
                request_line = Some(line.trim_end().to_string());
                continue;
            }
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse::<usize>().unwrap();
            }
        }
        assert!(
            content_length <= 16 * 1024,
            "Fixture request body exceeds its bound"
        );
        let mut body = vec![0; content_length];
        reader.read_exact(&mut body).unwrap();
        request_line.unwrap()
    }
    use super::*;

    #[test]
    fn exact_purge_records_real_receipt_separately_from_denial_and_client_loss() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let table_path = "/v1/namespaces/ns/tables/__novarocks_mv_storage_exact";
        let uuid = "11111111-1111-1111-1111-111111111111";
        let downstream = std::thread::spawn(move || {
            for (expected, body) in [
                (
                    format!("GET {table_path} HTTP/1.1"),
                    json!({
                        "metadata":{"table-uuid":uuid},
                        "metadata-location":"s3://fixture/table/metadata/current.json",
                        "storage-credentials":[{"private-token":"reply-secret"}],
                    })
                    .to_string(),
                ),
                (format!("DELETE {table_path} HTTP/1.1"), String::new()),
                (
                    format!("DELETE {table_path}?purgeRequested=true HTTP/1.1"),
                    String::new(),
                ),
            ] {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                assert_eq!(consume_downstream_request(&mut socket), expected);
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        let artifacts = tempfile::tempdir().unwrap();
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let recording = artifacts.path().join("requests.jsonl");
        control.begin_request_recording(&recording).unwrap();
        let raw = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let table_url = format!("{}{table_path}", fixture.uri());
        assert!(raw.get(&table_url).send().unwrap().status().is_success());

        let deny = control
            .arm_wire_target(
                CatalogWireTarget {
                    action: CatalogWireAction::RenameView,
                    namespace: vec!["ns".into()],
                    name: Some("v".into()),
                    destination: Some(CatalogObjectName {
                        namespace: vec!["next".into()],
                        name: "v".into(),
                    }),
                },
                PublicationFault::BeforeDispatchForbidden,
            )
            .unwrap();
        let rename = raw
            .post(format!("{}/v1/views/rename", fixture.uri()))
            .json(&json!({
                "source":{"namespace":["ns"],"name":"v"},
                "destination":{"namespace":["next"],"name":"v"},
            }))
            .send()
            .unwrap();
        assert_eq!(rename.status(), StatusCode::FORBIDDEN);
        deny.finish().unwrap();

        let purge = control
            .arm_wire_target(
                CatalogWireTarget {
                    action: CatalogWireAction::PurgeTable,
                    namespace: vec!["ns".into()],
                    name: Some("__novarocks_mv_storage_exact".into()),
                    destination: None,
                },
                PublicationFault::AfterCommitBeforeResponse,
            )
            .unwrap();
        assert_eq!(
            raw.delete(&table_url).send().unwrap().status(),
            StatusCode::OK
        );
        assert_eq!(
            raw.delete(format!("{table_url}?purgeRequested=true"))
                .send()
                .unwrap()
                .status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        purge.finish().unwrap();
        downstream.join().unwrap();

        let observations = control.request_observations().unwrap();
        let phases = |id| {
            observations
                .iter()
                .filter(|record| record.request_id == id)
                .map(|record| &record.event)
                .collect::<Vec<_>>()
        };
        assert!(matches!(phases(1).as_slice(),
            [CatalogRequestEvent::Received { .. }, CatalogRequestEvent::Forwarded,
             CatalogRequestEvent::DownstreamResponse { status: 200 },
             CatalogRequestEvent::DownstreamObject { object },
             CatalogRequestEvent::ClientResponse { status: 200 }]
             if object.uuid == uuid && object.metadata_location.as_deref() == Some("s3://fixture/table/metadata/current.json")));
        assert!(matches!(
            phases(2).as_slice(),
            [
                CatalogRequestEvent::Received { .. },
                CatalogRequestEvent::ClientResponse { status: 403 }
            ]
        ));
        assert!(matches!(
            phases(3).as_slice(),
            [
                CatalogRequestEvent::Received { .. },
                CatalogRequestEvent::Forwarded,
                CatalogRequestEvent::DownstreamResponse { status: 200 },
                CatalogRequestEvent::ClientResponse { status: 200 }
            ]
        ));
        assert!(matches!(
            phases(4).as_slice(),
            [
                CatalogRequestEvent::Received { .. },
                CatalogRequestEvent::Forwarded,
                CatalogRequestEvent::DownstreamResponse { status: 200 },
                CatalogRequestEvent::DownstreamResponseSuppressed { status: 200 },
                CatalogRequestEvent::ClientResponse { status: 503 }
            ]
        ));
        let purges = control
            .purge_observations(&CatalogObjectName {
                namespace: vec!["ns".into()],
                name: "__novarocks_mv_storage_exact".into(),
            })
            .unwrap();
        let [exact] = purges.as_slice() else {
            panic!("expected exactly one purge: {purges:?}")
        };
        assert_eq!(exact.query, PurgeQuery::True);
        assert!(exact.forwarded && exact.response_suppressed);
        assert_eq!(exact.downstream_status, Some(200));
        assert_eq!(exact.client_response_status, Some(503));
        assert_eq!(
            exact.preceding_load.as_ref().map(|load| load.uuid.as_str()),
            Some(uuid)
        );
        let purge_record = observations
            .iter()
            .find(|record| record.request_id == 4)
            .unwrap()
            .wire
            .as_ref()
            .unwrap();
        assert_eq!(purge_record.purge_query, Some(PurgeQuery::True));
        assert!(
            purge_record.required_uuid.is_none(),
            "DELETE did not assert an object UUID on the wire"
        );
        assert!(
            !std::fs::read_to_string(recording)
                .unwrap()
                .contains("reply-secret")
        );
        fixture.shutdown().unwrap();
    }

    #[test]
    fn exact_view_request_can_be_released_after_its_client_has_exited() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            assert_eq!(
                consume_downstream_request(&mut socket),
                "DELETE /v1/namespaces/ns/views/v HTTP/1.1"
            );
            write!(
                socket,
                "HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
        });
        let artifacts = tempfile::tempdir().unwrap();
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        control
            .begin_request_recording(&artifacts.path().join("requests.jsonl"))
            .unwrap();
        let mut retain = control
            .arm_wire_target(
                CatalogWireTarget {
                    action: CatalogWireAction::DropView,
                    namespace: vec!["ns".into()],
                    name: Some("v".into()),
                    destination: None,
                },
                PublicationFault::BeforeDispatchHoldAcrossCoordinatorExit,
            )
            .unwrap();
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(500))
            .build()
            .unwrap()
            .delete(format!("{}/v1/namespaces/ns/views/v", fixture.uri()))
            .send();
        assert!(response.unwrap_err().is_timeout());
        retain
            .wait_until_retained(Instant::now() + Duration::from_secs(2))
            .unwrap();
        assert_eq!(control.traffic_snapshot().requests, 0);
        assert!(retain.release().unwrap());
        downstream.join().unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let observations = loop {
            let observations = control.request_observations().unwrap();
            if observations.iter().any(|record| {
                matches!(
                    record.event,
                    CatalogRequestEvent::DownstreamResponse { status: 204 }
                )
            }) {
                break observations;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(5));
        };
        assert!(
            observations
                .iter()
                .any(|record| record.event == CatalogRequestEvent::Forwarded)
        );
        assert!(
            !observations
                .iter()
                .any(|record| matches!(record.event, CatalogRequestEvent::ClientResponse { .. }))
        );
        fixture.shutdown().unwrap();
    }

    #[test]
    fn aggregate_publication_trace_projects_the_compact_record_and_ordered_private_inputs() {
        let binding = "0".repeat(64);
        let frame =
            format!("2.{binding}.CgMDAwMDAwMDAwMDAwMDAwMAAAAAAAAABgAAAAAAAAACCgIIEgoCCBQSAhgA");
        let refresh = r#"{"view-uuid":"33333333-3333-3333-3333-333333333333","view-version-id":7,"refresh-start-timestamp-ms":123,"source-states":[{"type":"table","catalog":"ice","namespace":["ns"],"name":"left","uuid":"00000001-0000-4000-8000-000000000000","snapshot-id":9,"ref":"main"},{"type":"table","catalog":"ice","namespace":["ns"],"name":"right","uuid":"00000002-0000-4000-8000-000000000000","snapshot-id":10,"ref":"main"}]}"#;
        let observed = aggregate_publication_observation(&frame, refresh).unwrap();
        assert_eq!(observed.binding, binding);
        assert_eq!(observed.state_snapshot, 6);
        assert_eq!(observed.publication_id, [3; 16]);
        assert_eq!(observed.view_version_id, 7);
        assert_eq!(observed.refresh_start_timestamp_ms, 123);
        assert_eq!(
            observed.ordered_inputs_sha256,
            "11e07e7bb591992307e25655831247578120a67b9436b172b61a4df9ba743557",
        );
        let mut reversed: Value = serde_json::from_str(refresh).unwrap();
        reversed["source-states"].as_array_mut().unwrap().reverse();
        let reversed = aggregate_publication_observation(&frame, &reversed.to_string()).unwrap();
        assert_eq!(
            observed.ordered_inputs_sha256,
            reversed.ordered_inputs_sha256
        );
        let moved =
            format!("2.{binding}.CgMDAwMDAwMDAwMDAwMDAwMAAAAAAAAABgAAAAAAAAACCgIIFAoCCBISAhgA");
        assert_ne!(
            observed.ordered_inputs_sha256,
            aggregate_publication_observation(&moved, refresh)
                .unwrap()
                .ordered_inputs_sha256
        );

        let nonaggregate =
            format!("2.{binding}.CQMDAwMDAwMDAwMDAwMDAwMAAAAAAAAAAgoCCBIKAggUEgIYAA");
        assert!(aggregate_publication_observation(&nonaggregate, refresh).is_none());
        assert!(aggregate_publication_observation(&format!("{frame}="), refresh).is_none());
        assert!(aggregate_publication_observation(&frame, "{}").is_none());
    }

    #[test]
    fn aggregate_state_trace_recognizes_the_v3_update_prefix_only() {
        let binding = "0".repeat(64);
        let current = format!("2.{binding}.CAMSEAAAAAAAAAAAAAAAAAAAAAAgAQ");
        assert_eq!(
            aggregate_state_update(&current),
            Some(AggregateStateUpdate::Incremental)
        );
        let old = format!("2.{binding}.CAISEAAAAAAAAAAAAAAAAAAAAAAgAQ");
        assert!(aggregate_state_update(&old).is_none());
        assert!(aggregate_state_update(&format!("{current}=")).is_none());
    }

    #[test]
    fn recognizes_only_standard_stage_create_and_table_commit_requests() {
        assert_eq!(
            standard_catalog_action(
                &Method::POST,
                "/v1/namespaces/ns/tables",
                br#"{"stage-create":true}"#,
            ),
            Some(PublicationAction::StageCreate)
        );
        assert_eq!(
            standard_catalog_action(
                &Method::POST,
                "/v1/namespaces/ns/tables/t",
                br#"{"requirements":[],"updates":[]}"#,
            ),
            Some(PublicationAction::TableCommit)
        );
        assert_eq!(
            standard_catalog_action(
                &Method::POST,
                "/extensions/private-action/publish",
                br#"{}"#,
            ),
            None
        );
        assert_eq!(
            standard_catalog_action(&Method::GET, "/v1/namespaces", br#""#),
            Some(PublicationAction::NamespaceList)
        );
        assert_eq!(
            standard_catalog_action(&Method::GET, "/v1/namespaces/ns/tables/t", br#""#),
            Some(PublicationAction::TableLoad)
        );
        assert_eq!(
            mutation_target(
                &Method::POST,
                Some(PublicationAction::StageCreate),
                "/v1/namespaces/ns/tables",
                br#"{"name":"mv","stage-create":true}"#,
            ),
            Some((TargetMutationAction::StageCreate, "ns".into(), "mv".into()))
        );
        assert_eq!(
            mutation_target(
                &Method::POST,
                Some(PublicationAction::TableCommit),
                "/v1/namespaces/ns/tables/mv",
                br#"{"requirements":[],"updates":[]}"#,
            ),
            Some((TargetMutationAction::TableCommit, "ns".into(), "mv".into()))
        );
        assert_eq!(
            mutation_target(
                &Method::POST,
                None,
                "/v1/namespaces/ns/tables/mv",
                br#"{"unexpected":"mutation"}"#,
            ),
            Some((TargetMutationAction::Other, "ns".into(), "mv".into()))
        );
    }

    #[test]
    fn retained_mv_effects_match_only_the_original_guarded_wire_shape() {
        let guard = json!({"type":"assert-ref-snapshot-id", "ref":"main", "snapshot-id":8});
        let uuid = "01010101-0101-0101-0101-010101010101";
        let uuid_guard = json!({"type":"assert-table-uuid", "uuid": uuid});
        let snapshot_commit = |record: &str| {
            json!({
                "requirements":[uuid_guard.clone(), guard.clone()],
                "updates":[
                    {"action":"add-snapshot","snapshot":{"snapshot-id":9,"parent-snapshot-id":8,"summary":{"operation":"append","refresh-state":"state",(record):"opaque"}}},
                    {"action":"set-snapshot-ref","ref-name":"main","snapshot-id":9}
                ]
            })
        };
        let mut slot = snapshot_commit("novarocks.doc.v2.record.novarocks.mv~publication");
        slot["updates"][0]["snapshot"]["summary"]["operation"] = json!("replace");
        slot["updates"][0]["snapshot"]["summary"]["novarocks.document.slot-change.v1"] =
            json!("true");
        slot["updates"].as_array_mut().unwrap().push(json!({
            "action":"set-properties",
            "updates":{"novarocks.doc.v2.slot.novarocks.storage~management":"{\"writer\":9}"}
        }));
        let candidates = [
            (slot, RetainedMvCommit::ManagementSlot),
            (
                snapshot_commit("novarocks.doc.v2.record.novarocks.mv~publication"),
                RetainedMvCommit::Publication,
            ),
            (
                snapshot_commit(snapshot_record_key(RetainedMvCommit::AggregateState).unwrap()),
                RetainedMvCommit::AggregateState,
            ),
        ];
        for (mut candidate, exact) in candidates {
            let body = serde_json::to_vec(&candidate).unwrap();
            for kind in [
                RetainedMvCommit::ManagementSlot,
                RetainedMvCommit::Publication,
                RetainedMvCommit::AggregateState,
            ] {
                assert_eq!(is_retained_mv_commit(&body, kind), kind == exact);
            }
            let observed = observe_mv_commit(&body).unwrap();
            assert_eq!(observed.kinds, vec![exact]);
            assert_eq!(observed.expected_table_uuid.as_deref(), Some(uuid));
            assert_eq!(observed.expected_main_snapshot, Some(8));
            if let Some(key) = snapshot_record_key(exact) {
                assert_eq!(observed.new_main_snapshot, Some(9));
                assert_eq!(
                    observed.snapshot_record_sha256[key],
                    format!("{:x}", Sha256::digest(b"opaque"))
                );
            }
            assert!(!serde_json::to_string(&observed).unwrap().contains("opaque"));
            candidate["requirements"] = json!([]);
            let body = serde_json::to_vec(&candidate).unwrap();
            assert!(!is_retained_mv_commit(&body, exact));
            assert!(observe_mv_commit(&body).is_none());
        }
        let mut first = snapshot_commit("novarocks.doc.v2.record.novarocks.mv~publication");
        first["requirements"][1]["snapshot-id"] = Value::Null;
        first["updates"][0]["snapshot"]
            .as_object_mut()
            .unwrap()
            .remove("parent-snapshot-id");
        let marker_key = "novarocks.doc.v2.mark.novarocks.mv~ordinary~original";
        first["updates"].as_array_mut().unwrap().push(json!({
            "action":"remove-properties",
            "removals":[marker_key, "arbitrary-property"]
        }));
        let body = serde_json::to_vec(&first).unwrap();
        let observed = observe_mv_commit(&body).unwrap();
        assert_eq!(observed.kinds, vec![RetainedMvCommit::Publication]);
        assert_eq!(observed.expected_main_snapshot, None);
        assert_eq!(observed.removed_marker_keys, vec![marker_key]);
        assert!(!is_retained_mv_commit(&body, RetainedMvCommit::Publication));

        let state = RetainedMvCommit::AggregateState;
        let mut first_state = snapshot_commit(snapshot_record_key(state).unwrap());
        first_state["requirements"][1]["snapshot-id"] = Value::Null;
        assert!(is_retained_mv_commit(
            &serde_json::to_vec(&first_state).unwrap(),
            state
        ));
        first_state["requirements"]
            .as_array_mut()
            .unwrap()
            .remove(0);
        assert!(!is_retained_mv_commit(
            &serde_json::to_vec(&first_state).unwrap(),
            state
        ));

        let mut duplicate = snapshot_commit("novarocks.doc.v2.record.novarocks.mv~publication");
        duplicate["updates"].as_array_mut().unwrap().push(
            json!({"action":"add-snapshot","snapshot":{"snapshot-id":10,"summary":{"operation":"append"}}})
        );
        let body = serde_json::to_vec(&duplicate).unwrap();
        assert!(!is_retained_mv_commit(&body, RetainedMvCommit::Publication));
        assert!(observe_mv_commit(&body).is_none());
    }

    #[test]
    fn one_shot_fault_only_consumes_its_matching_standard_action() {
        let (_stopped, stopped) = tokio::sync::watch::channel(false);
        let state = AppState {
            stopped,
            downstream: "http://example.invalid".to_string(),
            client: reqwest::Client::builder().no_proxy().build().unwrap(),
            next_fault: Arc::new(Mutex::new(NextFaultState {
                armed: Some(ArmedNextFault {
                    arm_id: "one".to_string(),
                    action: PublicationAction::TableCommit,
                    fault: PublicationFault::AfterCommitBeforeResponse,
                    target: None,
                    retained_mv_commit: None,
                    wire_target: None,
                    release: Arc::new(tokio::sync::Notify::new()),
                    released: Arc::new(AtomicBool::new(false)),
                }),
                status: None,
                ..NextFaultState::default()
            })),
            next_fault_sequence: Arc::new(AtomicU64::new(1)),
            mutations: Arc::new(Mutex::new(BTreeMap::new())),
            traffic: Arc::new(Mutex::new(TrafficCounters::default())),
            request_recording: Arc::new(Mutex::new(None)),
            retained_requests: None,
        };
        assert!(
            take_matching_fault(
                &state,
                Some(PublicationAction::StageCreate),
                None,
                &Method::POST,
                "/v1/namespaces/ns/tables/t",
                &[],
                None
            )
            .unwrap()
            .is_none()
        );
        let consumed = take_matching_fault(
            &state,
            Some(PublicationAction::TableCommit),
            None,
            &Method::POST,
            "/v1/namespaces/ns/tables/t",
            &[],
            None,
        )
        .unwrap()
        .expect("matching fault is consumed");
        assert_eq!(consumed.arm_id, "one");
        assert_eq!(consumed.fault, PublicationFault::AfterCommitBeforeResponse);
        assert!(
            take_matching_fault(
                &state,
                Some(PublicationAction::TableCommit),
                None,
                &Method::POST,
                "/v1/namespaces/ns/tables/t",
                &[],
                None
            )
            .unwrap()
            .is_none()
        );
        let trace = &state.next_fault.lock().unwrap().trace;
        assert_eq!(trace.len(), 1);
        assert_eq!(trace[0].sequence, 1);
        assert_eq!(trace[0].event, "matched");
    }

    #[test]
    fn exact_path_components_decode_once_and_reject_invalid_encoding_or_separators() {
        let target = decoded_exact_table_target("/v1/namespaces/owned%20ns/tables/a%20b")
            .unwrap()
            .unwrap();
        assert_eq!((target.0.as_ref(), target.1.as_ref()), ("owned ns", "a b"));
        let percent = decoded_exact_table_target("/v1/namespaces/ns/tables/a%2520b")
            .unwrap()
            .unwrap();
        assert_eq!(percent.1, "a%20b");
        let plus = decoded_exact_table_target("/v1/namespaces/ns/tables/a+b")
            .unwrap()
            .unwrap();
        assert_eq!(plus.1, "a+b");
        for path in [
            "/v1/namespaces/ns/tables/a%",
            "/v1/namespaces/ns/tables/a%2",
            "/v1/namespaces/ns/tables/a%GG",
            "/v1/namespaces/ns/tables/a%FF",
            "/v1/namespaces/ns/tables/a%2Fb",
            "/v1/namespaces/ns%2Fforeign/tables/a",
        ] {
            assert!(
                decoded_exact_table_target(path).is_err(),
                "accepted {path:?}"
            );
        }
    }

    #[test]
    fn targeted_proxy_distinguishes_space_from_literal_percent_and_keeps_arm_after_bad_wire_names()
    {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            for _ in 0..4 {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                consume_downstream_request(&mut socket);
                let body = r#"{"metadata":"original"}"#;
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let base = format!("{}/v1/namespaces/owned_ns/tables", fixture.uri());
        let space = control
            .arm_next_for_table("table-load", "corrupt-package", "owned_ns", "a b")
            .unwrap();
        assert_eq!(
            client
                .get(format!("{base}/a%2520b"))
                .send()
                .unwrap()
                .text()
                .unwrap(),
            r#"{"metadata":"original"}"#
        );
        assert!(
            !space
                .trace()
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["event"] == "matched")
        );
        assert_eq!(
            client
                .get(format!("{base}/a%20b"))
                .send()
                .unwrap()
                .text()
                .unwrap(),
            "{corrupt-package"
        );
        assert_eq!(
            space.finish().unwrap().summary(),
            "armed -> matched -> request-forwarded -> downstream-response -> downstream-success -> package-response-corrupted -> control-release"
        );
        let percent = control
            .arm_next_for_table("table-load", "corrupt-package", "owned_ns", "a%20b")
            .unwrap();
        for malformed in ["a%", "a%GG", "a%FF", "a%2Fb"] {
            assert_eq!(
                client
                    .get(format!("{base}/{malformed}"))
                    .send()
                    .unwrap()
                    .status(),
                StatusCode::BAD_REQUEST
            );
            assert!(
                !percent
                    .trace()
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|event| event["event"] == "matched")
            );
        }
        assert_eq!(
            client
                .get(format!("{base}/a%20b"))
                .send()
                .unwrap()
                .text()
                .unwrap(),
            r#"{"metadata":"original"}"#
        );
        assert!(
            !percent
                .trace()
                .as_array()
                .unwrap()
                .iter()
                .any(|event| event["event"] == "matched")
        );
        assert_eq!(
            client
                .get(format!("{base}/a%2520b"))
                .send()
                .unwrap()
                .text()
                .unwrap(),
            "{corrupt-package"
        );
        assert_eq!(
            percent.finish().unwrap().summary(),
            "armed -> matched -> request-forwarded -> downstream-response -> downstream-success -> package-response-corrupted -> control-release"
        );
        assert_eq!(control.traffic_snapshot().requests, 4);
        fixture.shutdown().unwrap();
        downstream.join().unwrap();
    }

    #[test]
    fn staged_state_receipt_and_unforwarded_publication_are_scoped_and_releasable() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            for _ in 0..7 {
                let (mut socket, _) = listener.accept().unwrap();
                consume_downstream_request(&mut socket);
                write!(
                    socket,
                    "HTTP/1.1 201 Created\r\nContent-Length: 4\r\nConnection: close\r\n\r\nkept"
                )
                .unwrap();
            }
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let base = format!("{}/v1/namespaces/ns/tables", fixture.uri());
        let staged = || {
            control
                .arm_wire_target(
                    CatalogWireTarget {
                        action: CatalogWireAction::PublishStagedTable,
                        namespace: vec!["ns".into()],
                        name: None,
                        destination: None,
                    },
                    PublicationFault::HoldStateCreateSuccess,
                )
                .unwrap()
        };
        let unforwarded = || {
            control
                .fault_mv_commit(
                    "ns",
                    "s",
                    RetainedMvCommit::Publication,
                    PublicationFault::UnforwardedPublicationHideTableLoad,
                )
                .unwrap()
        };
        let create = json!({"requirements":[{"type":"assert-create"}],"updates":[]});
        let publication = json!({
            "requirements":[{"type":"assert-table-uuid","uuid":"01010101-0101-0101-0101-010101010101"},{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":8}],
            "updates":[{"action":"add-snapshot","snapshot":{"snapshot-id":9,"parent-snapshot-id":8,"summary":{"operation":"append","refresh-state":"state","novarocks.doc.v2.record.novarocks.mv~publication":"opaque"}}},
                {"action":"set-snapshot-ref","ref-name":"main","snapshot-id":9}]
        });
        assert!(!staged().release().unwrap());
        assert!(!unforwarded().release().unwrap());
        for normal in [true, false] {
            let guard = staged();
            assert_eq!(
                client
                    .post(format!("{base}/__novarocks_mv_storage_1"))
                    .json(&create)
                    .send()
                    .unwrap()
                    .status(),
                StatusCode::CREATED
            );
            let request = client
                .post(format!("{base}/__novarocks_mv_state_1"))
                .json(&create);
            let pending = std::thread::spawn(move || request.send().unwrap());
            guard
                .wait_until_downstream_successful_hold(Instant::now() + Duration::from_secs(3))
                .unwrap();
            assert!(!pending.is_finished());
            if normal {
                guard.finish().unwrap();
            } else {
                drop(guard);
            }
            let response = pending.join().unwrap();
            assert_eq!(response.status(), StatusCode::CREATED);
            assert_eq!(response.text().unwrap(), "kept");
            let guard = unforwarded();
            let target = format!("{base}/s");
            if normal {
                assert_eq!(
                    client.post(&target).json(&create).send().unwrap().status(),
                    StatusCode::CREATED
                );
            }
            assert_eq!(
                client
                    .post(&target)
                    .json(&publication)
                    .send()
                    .unwrap()
                    .status(),
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(
                client.get(&target).send().unwrap().status(),
                StatusCode::FORBIDDEN
            );
            if normal {
                guard.finish().unwrap();
            } else {
                drop(guard);
            }
            assert_eq!(
                client.get(&target).send().unwrap().status(),
                StatusCode::CREATED
            );
        }
        fixture.shutdown().unwrap();
        downstream.join().unwrap();
    }

    #[test]
    fn scoped_lost_commit_withholds_only_exact_readback_and_detects_replay() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            for _ in 0..9 {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                consume_downstream_request(&mut socket);
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                )
                .unwrap();
            }
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let base = format!("{}/v1/namespaces/owned_ns/tables", fixture.uri());
        let get = |table| {
            client
                .get(format!("{base}/{table}"))
                .send()
                .unwrap()
                .status()
        };
        let post = |table| {
            client
                .post(format!("{base}/{table}"))
                .json(&json!({"requirements": [], "updates": []}))
                .send()
                .unwrap()
                .status()
        };
        let scoped = |table| {
            control
                .arm_next_for_table(
                    "table-commit",
                    PublicationFault::AfterCommitBeforeResponseHideTableLoad.as_str(),
                    "owned_ns",
                    table,
                )
                .unwrap()
        };

        assert!(
            control
                .arm_next(
                    "table-commit",
                    PublicationFault::AfterCommitBeforeResponseHideTableLoad.as_str(),
                )
                .is_err()
        );
        let ordinary = control
            .arm_next("table-commit", "after-commit-before-response")
            .unwrap();
        assert_eq!(post("ordinary"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(get("ordinary"), StatusCode::OK);
        ordinary.finish().unwrap();

        let guard = scoped("target");
        assert_eq!(get("target"), StatusCode::OK);
        assert_eq!(post("target"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(get("target"), StatusCode::FORBIDDEN);
        assert_eq!(get("target_extra"), StatusCode::OK);
        assert_eq!(get("target"), StatusCode::FORBIDDEN);
        assert_eq!(
            guard.finish().unwrap().summary(),
            "armed -> matched -> request-forwarded -> downstream-response -> downstream-success -> response-dropped-after-downstream-success -> table-load-withheld-after-response-loss -> table-load-withheld-after-response-loss -> control-release"
        );
        assert_eq!(get("target"), StatusCode::OK);
        let counts = control.mutation_counts("owned_ns", "target");
        assert_eq!(
            (counts.table_commit_forwarded, counts.table_commit_succeeded),
            (1, 1)
        );

        let guard = scoped("replayed");
        assert_eq!(post("replayed"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(get("replayed"), StatusCode::FORBIDDEN);
        assert_eq!(post("replayed"), StatusCode::OK);
        assert!(
            guard
                .finish()
                .err()
                .unwrap()
                .to_string()
                .contains("target-commit-replayed")
        );
        assert_eq!(get("replayed"), StatusCode::OK);
        fixture.shutdown().unwrap();
        downstream.join().unwrap();
    }

    #[test]
    fn aggregate_state_conflict_can_be_hidden_before_exact_readback() {
        let downstream = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = downstream.local_addr().unwrap();
        let catalog = std::thread::spawn(move || {
            for status in ["409 Conflict", "200 OK"] {
                let (mut socket, _) = downstream.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                consume_downstream_request(&mut socket);
                write!(
                    socket,
                    "HTTP/1.1 {status}\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
                )
                .unwrap();
            }
        });
        let mut forwarding = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let mut entry = PublicationCatalogFixture::start(forwarding.uri().to_owned()).unwrap();
        let forward_control = forwarding.control().unwrap();
        let entry_control = entry.control().unwrap();
        let recording = tempfile::tempdir().unwrap();
        forward_control
            .begin_request_recording(&recording.path().join("forward.jsonl"))
            .unwrap();
        entry_control
            .begin_request_recording(&recording.path().join("entry.jsonl"))
            .unwrap();
        let mut commit = forward_control
            .fault_mv_commit(
                "ns",
                "state",
                RetainedMvCommit::AggregateState,
                PublicationFault::BeforeRequirementCheckHoldAndLoseConflictResponse,
            )
            .unwrap();
        let uri = format!("{}/v1/namespaces/ns/tables/state", entry.uri());
        let (sent, received) = std::sync::mpsc::sync_channel(1);
        let observer = std::thread::spawn(move || {
            let client = reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap();
            let key = snapshot_record_key(RetainedMvCommit::AggregateState).unwrap();
            let record = format!("2.{}.CAMSEAAAAAAAAAAAAAAAAAAAAAAgAQ", "0".repeat(64));
            let status = client
                .post(&uri)
                .json(&json!({
                    "requirements":[
                        {"type":"assert-table-uuid","uuid":"01010101-0101-0101-0101-010101010101"},
                        {"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":5}
                    ],
                    "updates":[
                        {"action":"add-snapshot","snapshot":{"snapshot-id":6,"summary":{(key):record}}},
                        {"action":"set-snapshot-ref","ref-name":"main","snapshot-id":6}
                    ]
                }))
                .send()
                .unwrap()
                .status();
            sent.send(status).unwrap();
            client.get(&uri).send().unwrap().status()
        });
        let deadline = Instant::now() + Duration::from_secs(5);
        commit.wait_until_entered(deadline).unwrap();
        let mut readback = entry_control
            .arm_next_for_table(
                "table-load",
                PublicationFault::BeforeDispatchHoldForConcurrentShell.as_str(),
                "ns",
                "state",
            )
            .unwrap();
        assert_eq!(forward_control.traffic_snapshot().requests, 0);
        commit.release().unwrap();
        assert_eq!(
            received.recv_timeout(Duration::from_secs(5)).unwrap(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        readback.wait_until_entered(deadline).unwrap();
        assert_eq!(forward_control.traffic_snapshot().requests, 1);
        assert_eq!(forward_control.traffic_snapshot().by_status[&409], 1);
        let catalog_events = forward_control.request_observations().unwrap();
        let client_events = entry_control.request_observations().unwrap();
        assert!(catalog_events.iter().any(|observation| matches!(
            observation.event,
            CatalogRequestEvent::DownstreamResponse { status: 409 }
        )));
        assert!(client_events.iter().any(|observation| matches!(
            observation.event,
            CatalogRequestEvent::ClientResponse { status: 503 }
        )));
        assert!(
            client_events
                .iter()
                .any(|observation| matches!(&observation.event,
            CatalogRequestEvent::Received { mv_commit: Some(commit), .. }
                if commit.aggregate_state_update == Some(AggregateStateUpdate::Incremental)))
        );
        assert!(
            commit
                .finish()
                .unwrap()
                .summary()
                .contains("conflict-response-dropped")
        );
        readback.release().unwrap();
        assert_eq!(observer.join().unwrap(), StatusCode::OK);
        readback.finish().unwrap();
        entry.shutdown().unwrap();
        forwarding.shutdown().unwrap();
        catalog.join().unwrap();
    }

    #[test]
    fn targeted_read_fault_forwards_other_tables_and_namespaces_without_consuming_arm() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            for _ in 0..4 {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                consume_downstream_request(&mut socket);
                let body = r#"{"metadata":"original"}"#;
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let guard = control
            .arm_next_for_table("table-load", "corrupt-package", "owned_ns", "a_mv")
            .unwrap();
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        for path in [
            "/v1/namespaces/owned_ns/tables/z_source",
            "/v1/namespaces/foreign_ns/tables/a_mv",
        ] {
            let response = client
                .get(format!("{}{path}", fixture.uri()))
                .send()
                .unwrap();
            assert_eq!(response.text().unwrap(), r#"{"metadata":"original"}"#);
            let trace = guard.trace();
            assert!(
                !trace
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|event| event["event"] == "matched")
            );
        }
        let exact = format!("{}/v1/namespaces/owned_ns/tables/a_mv", fixture.uri());
        assert_eq!(
            client.get(&exact).send().unwrap().text().unwrap(),
            "{corrupt-package"
        );
        assert_eq!(
            client.get(&exact).send().unwrap().text().unwrap(),
            r#"{"metadata":"original"}"#
        );
        let evidence = guard.finish().unwrap();
        assert_eq!(
            evidence.summary(),
            "armed -> matched -> request-forwarded -> downstream-response -> downstream-success -> package-response-corrupted -> control-release"
        );
        let trace = evidence.trace();
        let matched = trace
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["event"] == "matched")
            .collect::<Vec<_>>();
        assert_eq!(matched.len(), 1);
        assert_eq!(matched[0]["request"]["namespace"], "owned_ns");
        assert_eq!(matched[0]["request"]["table"], "a_mv");
        assert_eq!(control.traffic_snapshot().requests, 4);
        fixture.shutdown().unwrap();
        downstream.join().unwrap();
    }

    #[test]
    fn matched_read_trace_keeps_actual_routing_and_times_without_request_secrets() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                consume_downstream_request(&mut socket);
                let body = r#"{"metadata":"original"}"#;
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let observations_path = directory.path().join("requests.jsonl");
        control.begin_request_recording(&observations_path).unwrap();
        let guard = control.arm_next("table-load", "corrupt-package").unwrap();
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        let first = client
            .get(format!(
                "{}/v1/namespaces/ns_a/tables/a_mv?credential=query-secret",
                fixture.uri()
            ))
            .header("authorization", "Bearer header-secret")
            .send()
            .unwrap();
        assert_eq!(first.status(), StatusCode::OK);
        assert_eq!(first.text().unwrap(), "{corrupt-package");
        let second = client
            .get(format!(
                "{}/v1/namespaces/ns_b/tables/z_source",
                fixture.uri()
            ))
            .send()
            .unwrap();
        assert_eq!(second.text().unwrap(), r#"{"metadata":"original"}"#);
        let evidence = guard.finish().unwrap();
        assert_eq!(
            evidence.summary(),
            "armed -> matched -> request-forwarded -> downstream-response -> downstream-success -> package-response-corrupted -> control-release"
        );
        let observed_trace = evidence.trace();
        let matched = observed_trace
            .as_array()
            .unwrap()
            .iter()
            .filter(|event| event["event"] == "matched")
            .collect::<Vec<_>>();
        assert_eq!(matched.len(), 1);
        let request = &matched[0]["request"];
        assert_eq!(request["method"], "GET");
        assert_eq!(request["namespace"], "ns_a");
        assert_eq!(request["table"], "a_mv");
        assert!(request["entered_unix_nanos"].as_u64().is_some());
        assert!(request["matched_unix_nanos"].as_u64().is_some());
        let trace = evidence.trace().to_string();
        for excluded in [
            "query-secret",
            "header-secret",
            "authorization",
            "credential",
            "ns_b",
            "z_source",
        ] {
            assert!(!trace.contains(excluded));
        }
        assert_eq!(control.traffic_snapshot().requests, 2);
        let deny = control
            .arm_next_for_table(
                "table-load",
                "before-dispatch-forbidden",
                "unrelated",
                "denied",
            )
            .unwrap();
        let denied = client
            .get(format!(
                "{}/v1/namespaces/unrelated/tables/denied",
                fixture.uri()
            ))
            .send()
            .unwrap();
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
        deny.finish().unwrap();
        let observations = control.request_observations().unwrap();
        assert_eq!(observations.len(), 10);
        for (index, path) in [
            "/v1/namespaces/ns_a/tables/a_mv",
            "/v1/namespaces/ns_b/tables/z_source",
            "/v1/namespaces/unrelated/tables/denied",
        ]
        .into_iter()
        .enumerate()
        {
            let offset = index * 4;
            let request_id = index as u64 + 1;
            let request = &observations[offset];
            assert_eq!(request.request_id, request_id);
            assert!(request.unix_nanos.is_some());
            assert_eq!(
                request.event,
                CatalogRequestEvent::Received {
                    method: "GET".into(),
                    path: path.into(),
                    action: Some(PublicationAction::TableLoad),
                    mv_commit: None,
                }
            );
            if index < 2 {
                assert_eq!(observations[offset + 1].request_id, request_id);
                assert_eq!(
                    observations[offset + 1].event,
                    CatalogRequestEvent::Forwarded
                );
                assert_eq!(observations[offset + 2].request_id, request_id);
                assert_eq!(
                    observations[offset + 2].event,
                    CatalogRequestEvent::DownstreamResponse { status: 200 }
                );
            }
            let last = &observations[offset + if index < 2 { 3 } else { 1 }];
            assert_eq!(last.request_id, request_id);
            assert_eq!(
                last.event,
                CatalogRequestEvent::ClientResponse {
                    status: if index < 2 { 200 } else { 403 },
                }
            );
        }
        let recorded = std::fs::read_to_string(observations_path).unwrap();
        for excluded in [
            "query-secret",
            "header-secret",
            "authorization",
            "credential",
        ] {
            assert!(!recorded.contains(excluded));
        }
        fixture.shutdown().unwrap();
        downstream.join().unwrap();
    }

    #[test]
    fn parses_explicit_pre_requirement_hold() {
        assert_eq!(
            parse_fault("before-requirement-check-hold-for-concurrent-shell").unwrap(),
            PublicationFault::BeforeRequirementCheckHoldForConcurrentShell
        );
    }

    #[test]
    fn records_forward_success_and_response_drop_for_one_arm() {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let downstream_address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let mut request = [0_u8; 4096];
            let read = stream.read(&mut request).unwrap();
            assert!(
                String::from_utf8_lossy(&request[..read])
                    .contains("POST /v1/namespaces/ns/tables/t")
            );
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .unwrap();
        });

        let fixture =
            PublicationCatalogFixture::start(format!("http://{downstream_address}")).unwrap();
        let control = fixture.control().unwrap();
        let guard = control
            .arm_next("table-commit", "after-commit-before-response")
            .unwrap();
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}/v1/namespaces/ns/tables/t", fixture.uri()))
            .json(&json!({"requirements": [], "updates": []}))
            .send()
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let evidence = guard.finish().unwrap();
        let counts = control.mutation_counts("ns", "t");
        assert_eq!(counts.table_commit_forwarded, 1);
        assert_eq!(counts.table_commit_succeeded, 1);
        let traffic = control.traffic_snapshot();
        assert_eq!(traffic.requests, 1);
        assert_eq!(traffic.by_method.get("POST"), Some(&1));
        assert_eq!(traffic.by_status.get(&200), Some(&1));
        assert!(traffic.request_body_bytes > 0);
        assert_eq!(traffic.response_body_bytes, 2);
        assert_eq!(traffic.table_commit_requests, 1);
        assert!(traffic.table_commit_roundtrip_nanos > 0);
        let wire_traffic: TrafficCounters =
            reqwest::blocking::get(format!("{}/_fixture/catalog-traffic", fixture.uri()))
                .unwrap()
                .json()
                .unwrap();
        assert_eq!(wire_traffic, traffic);
        assert_eq!(
            evidence.summary(),
            "armed -> matched -> request-forwarded -> downstream-response -> downstream-success -> response-dropped-after-downstream-success -> control-release"
        );
        downstream.join().unwrap();
    }

    #[test]
    fn parses_forbidden_before_dispatch_fault() {
        let fault = parse_fault("before-dispatch-forbidden").unwrap();
        assert_eq!(fault, PublicationFault::BeforeDispatchForbidden);
        assert_eq!(fault.as_str(), "before-dispatch-forbidden");
        assert_eq!(
            parse_fault("before-dispatch").unwrap(),
            PublicationFault::BeforeDispatch
        );
    }

    /// Arms one before-dispatch fault, sends one matching request and
    /// returns its status, decoded body and the fault trace. The downstream
    /// listener never accepts, so any forwarded request would be observable.
    fn answer_before_dispatch(
        action: &str,
        fault: &str,
        path: &str,
        body: Value,
    ) -> (StatusCode, Value, String, TrafficCounters, MutationCounts) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let downstream_address = listener.local_addr().unwrap();
        let fixture =
            PublicationCatalogFixture::start(format!("http://{downstream_address}")).unwrap();
        let control = fixture.control().unwrap();
        let guard = control.arm_next(action, fault).unwrap();
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .build()
            .unwrap()
            .post(format!("{}{path}", fixture.uri()))
            .json(&body)
            .send()
            .unwrap();
        let status = response.status();
        let body: Value = response.json().unwrap();
        let evidence = guard.finish().unwrap();
        assert!(
            matches!(
                listener.accept(),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock
            ),
            "a before-dispatch fault must not open a downstream connection"
        );
        (
            status,
            body,
            evidence.summary(),
            control.traffic_snapshot(),
            control.mutation_counts("ns", "t"),
        )
    }

    #[test]
    fn forbidden_fault_answers_403_without_forwarding_the_mutation() {
        for (action, path, body) in [
            (
                "table-commit",
                "/v1/namespaces/ns/tables/t",
                json!({"requirements": [], "updates": []}),
            ),
            (
                "stage-create",
                "/v1/namespaces/ns/tables",
                json!({"name": "t", "stage-create": true}),
            ),
        ] {
            let (status, body, trace, traffic, counts) =
                answer_before_dispatch(action, "before-dispatch-forbidden", path, body);
            assert_eq!(status, StatusCode::FORBIDDEN, "{action}");
            assert_eq!(body.pointer("/error/code"), Some(&json!(403)), "{body}");
            assert_eq!(
                body.pointer("/error/type"),
                Some(&json!("ForbiddenException")),
                "{body}"
            );
            assert!(
                body.pointer("/error/message")
                    .and_then(Value::as_str)
                    .is_some_and(|message| !message.is_empty())
            );
            assert_eq!(
                trace,
                "armed -> matched -> forbidden-not-dispatched -> control-release"
            );
            assert_eq!(traffic, TrafficCounters::default());
            assert_eq!(counts, MutationCounts::default());
        }
    }

    #[test]
    fn before_dispatch_fault_still_answers_400_without_forwarding() {
        let (status, body, trace, traffic, counts) = answer_before_dispatch(
            "stage-create",
            "before-dispatch",
            "/v1/namespaces/ns/tables",
            json!({"name": "t", "stage-create": true}),
        );
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(
            body.pointer("/error/kind"),
            Some(&json!("known-not-dispatched"))
        );
        assert_eq!(
            trace,
            "armed -> matched -> known-not-dispatched -> control-release"
        );
        assert_eq!(traffic, TrafficCounters::default());
        assert_eq!(counts, MutationCounts::default());
    }

    #[test]
    fn discovery_stream_distinguishes_client_disconnect_release_and_shutdown() {
        use std::io::{Read, Write};
        for mode in ["disconnect", "release", "shutdown"] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let address = listener.local_addr().unwrap();
            let downstream = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                consume_downstream_request(&mut stream);
                let body = r#"{"namespaces":[]}"#;
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            });
            let mut fixture =
                PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
            let control = fixture.control().unwrap();
            let mut guard = control
                .arm_wire_target(
                    CatalogWireTarget {
                        action: CatalogWireAction::NamespaceList,
                        namespace: vec![],
                        name: None,
                        destination: None,
                    },
                    PublicationFault::StreamResponse,
                )
                .unwrap();
            let mut response = reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap()
                .get(format!("{}/v1/namespaces", fixture.uri()))
                .send()
                .unwrap();
            let mut first = [0; 1];
            response.read_exact(&mut first).unwrap();
            assert_eq!(first, [b'{']);
            let deadline = Instant::now() + Duration::from_secs(5);
            guard.wait_until_stream_paused(deadline).unwrap();
            assert!(!guard.trace().to_string().contains("response-stream-exited"));
            match mode {
                "disconnect" => drop(response),
                "release" => {
                    assert!(guard.release().unwrap());
                    let mut rest = String::new();
                    response.read_to_string(&mut rest).unwrap();
                    assert_eq!(rest, r#""namespaces":[]}"#);
                }
                _ => {
                    fixture.shutdown().unwrap();
                    drop(response);
                }
            }
            guard.wait_until_stream_exited(deadline).unwrap();
            if mode != "shutdown" {
                guard.finish().unwrap();
                fixture.shutdown().unwrap();
            }
            downstream.join().unwrap();
        }
    }

    #[test]
    fn publication_stream_exits_after_client_deadline_and_fixture_join() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let downstream = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            consume_downstream_request(&mut socket);
            let body = " ".repeat(128);
            write!(
                socket,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let guard = control
            .arm_next("catalog-mutation", "stream-response")
            .unwrap();
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_millis(300))
            .build()
            .unwrap()
            .delete(format!("{}/v1/namespaces/ns/tables/t", fixture.uri()))
            .send()
            .unwrap();
        assert!(
            response.bytes().is_err(),
            "slow body must exceed whole-request deadline"
        );
        let evidence = guard.finish().unwrap().summary();
        assert!(evidence.contains("response-stream-started"));
        assert!(evidence.contains("response-stream-chunk"));
        assert!(evidence.contains("response-stream-exited"));
        assert_eq!(control.traffic_snapshot().requests, 1);
        fixture.shutdown().unwrap();
        downstream.join().unwrap();
    }

    #[test]
    fn publication_fixture_shutdown_releases_a_request_before_forwarding() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut fixture =
            PublicationCatalogFixture::start(format!("http://{}", listener.local_addr().unwrap()))
                .unwrap();
        let control = fixture.control().unwrap();
        let guard = control
            .arm_next("table-commit", "before-dispatch-hold-for-concurrent-shell")
            .unwrap();
        let uri = fixture.uri().to_owned();
        let query = std::thread::spawn(move || {
            reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap()
                .post(format!("{uri}/v1/namespaces/ns/tables/t"))
                .json(&json!({"requirements": [], "updates": []}))
                .send()
        });
        guard
            .wait_until_entered(Instant::now() + Duration::from_secs(2))
            .unwrap();
        fixture.shutdown().unwrap();
        let _ = query.join().expect("publication query actual exit");
    }

    #[test]
    fn publication_fixture_shutdown_cancels_downstream_body_and_joins() {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (headers_tx, headers_rx) = std::sync::mpsc::sync_channel(1);
        let (stop_tx, stop_rx) = std::sync::mpsc::sync_channel(1);
        let downstream = std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            consume_downstream_request(&mut socket);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\nConnection: close\r\n\r\n{")
                .unwrap();
            headers_tx.send(()).unwrap();
            let _ = stop_rx.recv_timeout(Duration::from_secs(3));
        });
        let mut fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let uri = fixture.uri().to_owned();
        let query = std::thread::spawn(move || {
            reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap()
                .post(format!("{uri}/v1/namespaces/ns/tables/t"))
                .json(&json!({"requirements": [], "updates": []}))
                .send()
                .unwrap()
                .status()
        });
        headers_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        fixture.shutdown().unwrap();
        assert_eq!(
            query.join().expect("publication query actual exit"),
            StatusCode::SERVICE_UNAVAILABLE
        );
        let _ = stop_tx.send(());
        downstream.join().unwrap();
    }

    #[test]
    fn publication_unused_arm_is_cleared_before_next_step() {
        let fixture = PublicationCatalogFixture::start("http://127.0.0.1:9".to_owned()).unwrap();
        let control = fixture.control().unwrap();
        let mut first = control.arm_next("table-commit", "stream-response").unwrap();
        assert!(
            !first.release().unwrap(),
            "unused arm must not claim a matched request"
        );
        let mut second = control
            .arm_next("catalog-mutation", "before-dispatch")
            .unwrap();
        assert!(!second.release().unwrap());
    }

    #[test]
    fn publication_observes_exact_table_load_during_original_pending_commit() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::sync_channel(1);
        let downstream = std::thread::spawn(move || {
            let (mut commit, _) = listener.accept().unwrap();
            commit
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            let mut bytes = [0; 4096];
            let count = commit.read(&mut bytes).unwrap();
            assert!(
                String::from_utf8_lossy(&bytes[..count])
                    .starts_with("POST /v1/namespaces/ns/tables/t")
            );
            entered_tx.send(()).unwrap();
            let (mut read, _) = listener.accept().unwrap();
            read.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
            let count = read.read(&mut bytes).unwrap();
            assert!(
                String::from_utf8_lossy(&bytes[..count])
                    .starts_with("GET /v1/namespaces/ns/tables/t")
            );
            read.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .unwrap();
            release_rx.recv_timeout(Duration::from_secs(3)).unwrap();
            commit
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}")
                .unwrap();
        });
        let fixture = PublicationCatalogFixture::start(format!("http://{address}")).unwrap();
        let control = fixture.control().unwrap();
        let uri = fixture.uri().to_owned();
        let commit = std::thread::spawn(move || {
            reqwest::blocking::Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap()
                .post(format!("{uri}/v1/namespaces/ns/tables/t"))
                .json(&json!({"requirements": [], "updates": []}))
                .send()
                .unwrap()
                .status()
        });
        entered_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        assert_eq!(
            client
                .get(format!("{}/v1/namespaces/ns/tables/t", fixture.uri()))
                .send()
                .unwrap()
                .status(),
            StatusCode::OK
        );
        assert_eq!(
            control
                .mutation_counts("ns", "t")
                .table_load_while_commit_pending,
            1
        );
        assert_eq!(control.mutation_counts("ns", "t").table_commit_pending, 1);
        release_tx.send(()).unwrap();
        assert_eq!(commit.join().unwrap(), StatusCode::OK);
        assert_eq!(control.mutation_counts("ns", "t").table_commit_pending, 0);
        downstream.join().unwrap();
    }
}
