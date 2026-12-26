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

//! Process-boundary backend self-registration acceptance.

use super::distributed_writer::{
    assert_initial_uncommitted, assert_no_finish, publication_terminals,
};
use super::query_lifecycle::single_attempt;
use super::sql_execution_controls::{SqlIntentOwner, StatementSpec};
use super::static_catalog_placement::StaticRestCatalogs;
use super::trino_protocol::require_error;
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    CrossProcessRpcFaultProxyConfig, RoleTarget, RpcTrustFixture, TestClusterOwner,
    WorkerTopologyRow,
    preconfigured_catalog::PreparedRoleCatalogDirectory,
    rpc_fault_proxy::{ProxyDirection, ProxyMode},
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_dev_controls::target_binding::StatementExecutionBinding;
use serde::Deserialize;
use std::io::{Read, Write};
use std::net::Shutdown;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
    mpsc,
};
use std::thread;
use std::time::{Duration, Instant};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
};

mod drain_and_replacement;
mod node_names;
mod remote_shutdown;
mod required_workers;
mod worker_drain;

const REQUIRED_BACKENDS: usize = 3;

/// The task protocol's restart rendezvous: it holds one applied
/// `NodeExecutionCreationHeader` open so the harness can replace that exact process.
/// It replaces the retired protocol's `restart-after-init-ack` because
/// creation header is the task protocol's first per-backend admission point.
const RESTART_AFTER_NODE_EXECUTION_CREATION_HEADER: &str =
    "restart-after-node-execution-creation-header";

/// Runner-side half of the header-before-restart handoff.
///
/// The listener exists before the query starts. The backend sends the exact
/// fault token after it applies NodeExecutionCreationHeader and keeps that RPC
/// parked until the runner completes process replacement. A log marker proves
/// the same event but cannot synchronize it: a polling runner can see the
/// marker only after the backend has consumed the request boundary.
struct RestartAfterHeaderRendezvous {
    path: PathBuf,
    token: String,
    listener: UnixListener,
}

impl RestartAfterHeaderRendezvous {
    const CANCEL: &'static [u8] = b"scenario-cancelled";

    fn bind(token: &str) -> Result<Self> {
        let path =
            novarocks_dev_controls::restart_after_creation_header_rendezvous_socket_path(token)
                .map_err(anyhow::Error::msg)?;
        if path.exists() {
            fs::remove_file(&path).with_context(|| {
                format!("remove stale creation header rendezvous {}", path.display())
            })?;
        }
        let listener = UnixListener::bind(&path)
            .with_context(|| format!("bind creation header rendezvous {}", path.display()))?;
        Ok(Self {
            path,
            token: token.to_owned(),
            listener,
        })
    }

    /// Receives the backend's exact token before the runner kills the old
    /// process. On timeout, connect once with a local cancellation payload so
    /// the accept worker can finish before cleanup removes the listener.
    fn wait_for_trigger(&self, deadline: Instant) -> Result<UnixStream> {
        let listener = self
            .listener
            .try_clone()
            .context("clone creation header rendezvous listener")?;
        let token = self.token.clone();
        std::thread::scope(|scope| -> Result<UnixStream> {
            let (sender, receiver) = mpsc::sync_channel(1);
            scope.spawn(move || {
                let result = (|| -> Result<UnixStream> {
                    let (mut stream, _) = listener
                        .accept()
                        .context("accept creation header rendezvous")?;
                    let mut payload = Vec::new();
                    stream
                        .read_to_end(&mut payload)
                        .context("read creation header rendezvous token")?;
                    if payload == token.as_bytes() {
                        return Ok(stream);
                    }
                    if payload == Self::CANCEL {
                        bail!("scenario ended before the creation header rendezvous fired");
                    }
                    bail!("creation header rendezvous received an unexpected token");
                })();
                let _ = sender.send(result);
            });
            match receiver.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(result) => result,
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    Self::cancel(&self.path);
                    let _ = receiver.recv();
                    bail!("timed out waiting for header-before-restart rendezvous");
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    bail!("creation header rendezvous worker disconnected before an arrival");
                }
            }
        })
    }

    fn cancel(path: &Path) {
        let Ok(mut stream) = UnixStream::connect(path) else {
            return;
        };
        let _ = stream.write_all(Self::CANCEL);
        let _ = stream.shutdown(Shutdown::Write);
    }
}

impl Drop for RestartAfterHeaderRendezvous {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    let mut scenarios: Vec<Box<dyn Scenario>> = vec![
        Box::new(BackendSelfRegistration),
        Box::new(BackendDiscoveryIceberg::default()),
        Box::new(drain_and_replacement::DrainAndReplacement),
        Box::new(node_names::NodeNames {
            coordinator_conflict: false,
        }),
        Box::new(node_names::NodeNames {
            coordinator_conflict: true,
        }),
        Box::new(PreReadyReadWorkerReplaced::default()),
        Box::new(PreReadyDmlNoRecovery::default()),
        Box::new(required_workers::RequiredWorkers::default()),
        Box::new(worker_drain::WorkerDrainShutdown::default()),
    ];
    scenarios.extend(remote_shutdown::scenarios());
    scenarios
}

struct BackendSelfRegistration;

impl Scenario for BackendSelfRegistration {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("worker.membership")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_observation(ScenarioObservation::DuringExecution(
                "accepted registration, worker readiness and replacement identities",
            ))
    }

    fn name(&self) -> &'static str {
        "membership/self-registration"
    }

    fn launch_config(&self, _scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            rpc_trust_fixture: RpcTrustFixture::plaintext_ip().with_announcement_proxy(),
            fault_proxies: CrossProcessRpcFaultProxyConfig {
                backend_retained_byte_limits: BTreeMap::from([(0, 4 * 1024 * 1024)]),
            },
            ..Default::default()
        })
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        verify_registration(context, false)
    }
}

#[derive(Default)]
struct BackendDiscoveryIceberg {
    fixtures: StaticRestCatalogs,
}

impl Scenario for BackendDiscoveryIceberg {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "worker.membership",
            secondary: &["catalog.placement"],
        }
    }

    fn name(&self) -> &'static str {
        "membership/discovery-iceberg"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::DuringExecution(
                "accepted registration and catalog readiness for the private test warehouse",
            ))
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let definition =
            self.fixtures
                .catalog(root, deadline, "worker_discovery", "worker-discovery")?;
        let directory =
            PreparedRoleCatalogDirectory::prepare(&root.join("discovery-catalog"), &[definition])?;
        let mut launch = BackendSelfRegistration.launch_config(root)?;
        directory.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        for index in 0..REQUIRED_BACKENDS {
            directory.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
        }
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let mut client =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        client.execute("CREATE SCHEMA worker_discovery.acceptance")?;
        client.execute("CREATE TABLE worker_discovery.acceptance.known_rows (id BIGINT)")?;
        client.execute("INSERT INTO worker_discovery.acceptance.known_rows VALUES (41), (43)")?;
        verify_registration(context, true)
    }

    fn teardown(&self) -> Result<()> {
        self.fixtures.shutdown()
    }
}

fn verify_registration(context: &mut ScenarioContext, iceberg: bool) -> Result<()> {
    ensure!(
        context.handle().be_count() == REQUIRED_BACKENDS,
        "membership acceptance requires exactly {REQUIRED_BACKENDS} BEs"
    );
    let initial_process_ids = (0..REQUIRED_BACKENDS)
        .map(|index| context.handle().worker_process_id(index))
        .collect::<Result<Vec<_>>>()?;
    // A parsed process identity is valid by construction, so the fact
    // worth asserting is that the three backends are three *different*
    // processes — a shared identity would mean the topology is not what
    // this acceptance claims to exercise.
    let distinct = initial_process_ids
        .iter()
        .collect::<std::collections::BTreeSet<_>>();
    ensure!(
        distinct.len() == initial_process_ids.len(),
        "self-registered backends share a process identity: {initial_process_ids:?}"
    );
    context.action(format!(
        "observed {} eligible self-registered backend process identities",
        initial_process_ids.len()
    ));

    let initial_rows = context.handle().launched_worker_topology()?;
    record_accepted_worker_posts(context, "cold-start-announcements", &initial_rows, None)?;

    let actor = membership_http_actor(context, "original")?;
    query_membership(context, "before FE restart", iceberg)?;
    drain_and_replacement::require_readiness(context, "self-registration", 200)?;
    let original_fe = require_nodes(context, &actor, "initial", &initial_process_ids)?;
    let deadline = context.deadline();
    context
        .handle()
        .drain_be_until(REQUIRED_BACKENDS - 1, deadline)
        .context("gracefully drain one BE through SIGTERM")?;
    query_membership(context, "while one BE is draining", iceberg)?;
    let after_drain_fe = require_nodes(
        context,
        &actor,
        "after-single-drain",
        &initial_process_ids[..REQUIRED_BACKENDS - 1],
    )?;
    ensure!(
        after_drain_fe == original_fe,
        "BE drain changed the FE identity"
    );
    context.action(
        "proved SIGTERM removes a BE from future eligibility while the remaining BEs serve queries",
    );
    let deadline = context.deadline();
    context
        .handle()
        .restart_be_until(REQUIRED_BACKENDS - 1, deadline)
        .context("replace drained BE and wait for a new eligible process identity")?;
    let live_process_ids = (0..REQUIRED_BACKENDS)
        .map(|index| context.handle().worker_process_id(index))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        live_process_ids[REQUIRED_BACKENDS - 1] != initial_process_ids[REQUIRED_BACKENDS - 1],
        "replacement after drain must receive a new WorkerProcessId"
    );
    ensure!(
        require_nodes(
            context,
            &actor,
            "after-drained-replacement",
            &live_process_ids
        )? == original_fe,
        "BE replacement changed FE identity",
    );

    let mut old_exit = None;
    context
        .handle()
        .restart_fe_with_after_exit_hook(&mut || {
            old_exit = Some(Instant::now());
            Ok(())
        })
        .context("restart coordinator and wait for fresh registration and verified placement")?;
    let old_exit = old_exit.context("missing actual exit of the original coordinator")?;
    let rows = context.handle().launched_worker_topology()?;
    ensure!(
        rows.iter().all(|row| row.last_heartbeat_result.is_some()),
        "restart has no heartbeat result for some workers: {rows:?}"
    );
    record_accepted_worker_posts(
        context,
        "coordinator-restart-announcements",
        &rows,
        Some(old_exit),
    )?;
    save_membership_observation(context, "coordinator-restart-verified-workers", &rows)?;
    let after_fe_restart = (0..REQUIRED_BACKENDS)
        .map(|index| context.handle().worker_process_id(index))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        after_fe_restart == live_process_ids,
        "FE restart must rebuild membership from the same live BE process identities"
    );
    let actor = membership_http_actor(context, "restarted")?;
    let restarted_fe = require_nodes(context, &actor, "after-fe-restart", &after_fe_restart)?;
    ensure!(
        restarted_fe != original_fe,
        "FE restart reused the original process identity"
    );
    query_membership(context, "after coordinator restart", iceberg)?;
    context.action("observed authenticated POST and verified placement for all original workers after coordinator restart");
    require_independent_membership_links(context, &actor, iceberg)?;

    let deadline = context.deadline();
    context
        .handle()
        .restart_be_until(0, deadline)
        .context("restart BE[0] and wait for replacement identity eligibility")?;
    let replacement_process_id = context.handle().worker_process_id(0)?;
    ensure!(
        replacement_process_id != initial_process_ids[0],
        "same endpoint replacement must receive a new WorkerProcessId"
    );
    query_membership(context, "after endpoint replacement", iceberg)?;
    let live_after_same_endpoint = (0..REQUIRED_BACKENDS)
        .map(|index| context.handle().worker_process_id(index))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        require_nodes(
            context,
            &actor,
            "after-endpoint-replacement",
            &live_after_same_endpoint
        )? == restarted_fe,
        "same-endpoint replacement changed the current FE identity",
    );
    context.action(
        "proved endpoint replacement cannot inherit the prior process identity and remains queryable only after re-verification",
    );
    no_available_backends(context, &actor)
}

fn save_membership_observation(
    context: &ScenarioContext,
    phase: &str,
    value: &impl serde::Serialize,
) -> Result<()> {
    fs::write(
        context
            .scenario_root()
            .join(format!("membership-{phase}.json")),
        serde_json::to_vec_pretty(value)?,
    )?;
    Ok(())
}

fn record_accepted_worker_posts(
    context: &mut ScenarioContext,
    phase: &str,
    workers: &[WorkerTopologyRow],
    after: Option<Instant>,
) -> Result<()> {
    // A registration can trigger a pull before the HTTP response reaches
    // the proxy. Each observation has its own completion.
    loop {
        context.remaining(phase)?;
        let posts = context.handle().worker_announcement_observations()?;
        if workers.iter().all(|worker| {
            posts
                .get(&worker.control_endpoint.to_string())
                .and_then(|post| post.last_accepted_request_at)
                .is_some_and(|started| after.is_none_or(|after| started >= after))
        }) {
            return save_membership_observation(context, phase, &posts);
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn wait_membership(
    context: &mut ScenarioContext,
    phase: &str,
    mut predicate: impl FnMut(&[WorkerTopologyRow]) -> bool,
) -> Result<Vec<WorkerTopologyRow>> {
    loop {
        context.remaining(phase)?;
        let rows = context.handle().coordinator_worker_topology()?;
        if predicate(&rows) {
            save_membership_observation(context, phase, &rows)?;
            return Ok(rows);
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn require_independent_membership_links(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    iceberg: bool,
) -> Result<()> {
    let original = context.handle().launched_worker_topology()?;
    let address = original[0].control_endpoint.clone();
    let process = original[0].verified_process_id()?;
    let control = context.handle().rpc_control_fault_proxy(0)?;
    let prior = context.handle().worker_announcement_observations()?[&address.to_string()].accepted;
    control.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Drop);
    let outage = (|| -> Result<()> {
        wait_membership(context, "control-blocked", |rows| {
            rows.iter().any(|row| {
                row.control_endpoint == address
                    && !row.is_eligible_live()
                    && row.consecutive_heartbeat_failures > 0
            })
        })?;
        loop {
            context.remaining("verify worker continues to announce with Control blocked")?;
            let now = context.handle().worker_announcement_observations()?;
            if now[&address.to_string()].accepted > prior {
                let rows = context.handle().coordinator_worker_topology()?;
                let row = rows
                    .iter()
                    .find(|row| row.control_endpoint == address)
                    .context("valid announcements did not keep the worker registration")?;
                ensure!(row.verified_process_id()? == process && !row.is_eligible_live());
                save_membership_observation(context, "control-blocked-announcements", &now)?;
                break;
            }
            thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    })();
    control.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
    outage?;
    wait_membership(context, "control-recovered", |rows| {
        rows.iter().any(|row| {
            row.control_endpoint == address
                && row.is_eligible_live()
                && row.verified_process_id().ok() == Some(process)
        })
    })?;
    // Waiting out the real 30 s registration lifetime stays in the explicit
    // scenario. The topology tests decide expiry on their own clock.
    if !iceberg {
        return query_membership(context, "after Control recovered", iceberg);
    }

    context.handle().block_worker_announcements(true)?;
    let outage = (|| -> Result<()> {
        let healthy = context.handle().launched_worker_topology()?;
        ensure!(healthy.iter().all(|row| row.last_announce_age_ms < 30_000));
        save_membership_observation(context, "announcements-blocked-before-expiry", &healthy)?;
        wait_membership(context, "announcements-expired", |rows| rows.is_empty())?;
        ensure!(
            actor.get(&format!("{}/v1/info", actor.base()))?.status == 200,
            "announcement expiry unexpectedly closed the independent SQL listener"
        );
        drain_and_replacement::require_readiness(context, "announcements-expired", 503)?;
        Ok(())
    })();
    let resume = context.handle().block_worker_announcements(false);
    membership_cleanup(outage, resume)?;
    wait_membership(context, "announcement-link-recovered", |rows| {
        rows.len() == original.len()
            && original.iter().all(|expected| {
                rows.iter().any(|row| {
                    row.control_endpoint == expected.control_endpoint
                        && row.process_id == expected.process_id
                        && row.is_eligible_live()
                })
            })
    })?;
    query_membership(context, "after announcement link recovered", iceberg)
}

fn membership_http_actor(context: &ScenarioContext, launch: &str) -> Result<TrinoClient> {
    TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context
            .scenario_root()
            .join(format!("trino-membership-http-{launch}")),
    )
}

#[derive(Debug, Deserialize)]
struct ObservedBackend {
    node_id: Option<String>,
    process_id: Option<String>,
    node_version: Option<String>,
    version_status: String,
    reported_state: Option<String>,
    eligible: bool,
    identity_verified: bool,
}

impl ObservedBackend {
    fn expected_node_state(&self) -> &str {
        if self.eligible {
            "active"
        } else if self.reported_state.as_deref() == Some("Draining") && self.identity_verified {
            "shutting_down"
        } else {
            "inactive"
        }
    }
}

fn management_backends(
    context: &mut ScenarioContext,
    phase: &str,
) -> Result<BTreeMap<String, ObservedBackend>> {
    context.remaining("read management topology")?;
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/workers", Duration::from_secs(1))?;
    fs::write(
        context
            .scenario_root()
            .join(format!("membership-{phase}.json")),
        &response.body,
    )?;
    ensure!(
        response.status == 200,
        "{phase}: management topology returned HTTP {}",
        response.status
    );
    let document: serde_json::Value = serde_json::from_str(&response.body)?;
    ensure!(
        document["schema_version"] == 5,
        "{phase}: unexpected topology document {document}"
    );
    let rows: Vec<ObservedBackend> = serde_json::from_value(document["workers"].clone())?;
    let mut backends = BTreeMap::new();
    for row in rows {
        let Some(process_id) = row.process_id.clone() else {
            continue;
        };
        ensure!(
            backends.insert(process_id, row).is_none(),
            "{phase}: management reported a duplicate BE process",
        );
    }
    Ok(backends)
}

fn require_nodes(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    phase: &str,
    live_backends: &[WorkerProcessId],
) -> Result<CoordinatorProcessId> {
    let before = management_backends(context, &format!("{phase}-before"))?;
    let (installation, process) = context
        .handle()
        .coordinator_identity(Duration::from_secs(1))?;
    let info = actor.get(&format!("{}/v1/info", actor.base()))?;
    ensure!(info.status == 200, "{phase}: FE ServerInfo is unavailable");
    let info = info.json()?;
    let fe_version = info["nodeVersion"]["version"]
        .as_str()
        .filter(|value| !value.is_empty())
        .context("ServerInfo omitted original FE version")?;
    let pages = actor.execute(
        "SELECT node_id, http_uri, node_version, coordinator, state FROM system.runtime.nodes ORDER BY node_id",
    ).with_context(|| format!("observe SQL nodes at {phase}"))?;
    let mut metadata = None;
    let mut rows = Vec::new();
    for page in &pages {
        let body = page.assert_success()?;
        if let Some(columns) = body["columns"].as_array() {
            if let Some(prior) = &metadata {
                ensure!(
                    prior == columns,
                    "{phase}: node column signatures changed while paging"
                );
            } else {
                metadata = Some(columns.clone());
            }
        }
        if let Some(data) = body["data"].as_array() {
            rows.extend(data.iter().cloned());
        }
        if page.next_uri()?.is_none() {
            ensure!(
                body["stats"]["state"] == "FINISHED",
                "{phase}: invalid nodes terminal page"
            );
        }
    }
    if phase == "initial" {
        ensure!(
            rows.len() == REQUIRED_BACKENDS + 1,
            "expected a fresh FE and exactly three BE nodes: {rows:?}"
        );
        require_launch_build_versions(context, fe_version)?;
    }
    let columns = metadata.context("nodes response omitted column declarations")?;
    let after = management_backends(context, &format!("{phase}-after"))?;
    let expected_columns = [
        ("node_id", "varchar"),
        ("http_uri", "varchar"),
        ("node_version", "varchar"),
        ("coordinator", "boolean"),
        ("state", "varchar"),
    ];
    ensure!(
        columns.len() == expected_columns.len()
            && columns
                .iter()
                .zip(expected_columns)
                .all(|(column, (name, ty))| {
                    column["name"] == name && column["typeSignature"]["rawType"] == ty
                }),
        "{phase}: unexpected nodes declaration: {columns:?}"
    );
    let mut coordinator_rows = 0;
    let mut observed = BTreeSet::new();
    let mut active = Vec::new();
    for row in &rows {
        use serde_json::Value;
        let Some(
            [
                Value::String(id),
                uri,
                Value::String(version),
                Value::Bool(is_coordinator),
                Value::String(state),
            ],
        ) = row.as_array().map(Vec::as_slice)
        else {
            bail!("{phase}: wrong nodes row shape: {row:?}");
        };
        if *is_coordinator {
            coordinator_rows += 1;
            let uri = uri
                .as_str()
                .context("FE has an HTTP listener but its SQL row has no URI")?;
            let uri = reqwest::Url::parse(uri)?;
            ensure!(
                id == &installation
                    && info["nodeId"] == installation
                    && uri.scheme() == "http"
                    && uri.port() == Some(context.fe_http_port())
                    && version == fe_version
                    && state == "active",
                "{phase}: coordinator projection differs from its original HTTP listener: {row:?}"
            );
        } else {
            ensure!(uri.is_null(), "{phase}: BE endpoint advertised as HTTP");
            observed.insert(id.as_str());
            let matches_management = before.values().chain(after.values()).any(|fact| {
                fact.node_id.as_deref() == Some(id)
                    && fact.version_status == "Match"
                    && version == fe_version
                    && Some(version.as_str()) == fact.node_version.as_deref()
                    && state == fact.expected_node_state()
            });
            ensure!(
                matches_management,
                "{phase}: SQL node changed original topology facts: {row:?}"
            );
            if state == "active" {
                active.push(id.as_str());
            }
        }
    }
    for (id, fact) in before.iter().filter(|(id, fact)| {
        fact.version_status == "Match"
            && after
                .get(*id)
                .is_some_and(|after| after.version_status == "Match")
    }) {
        ensure!(
            fact.node_id
                .as_deref()
                .is_some_and(|node_id| observed.contains(node_id)),
            "{phase}: retained worker {id} omitted from nodes"
        );
    }
    let mut expected_active = Vec::new();
    for worker in live_backends {
        let worker = worker.to_string();
        let node_id = after
            .get(&worker)
            .or_else(|| before.get(&worker))
            .and_then(|fact| fact.node_id.as_deref())
            .with_context(|| {
                format!("{phase}: exact worker {worker} omitted its installation ID")
            })?;
        expected_active.push(node_id);
    }
    active.sort_unstable();
    expected_active.sort_unstable();
    ensure!(
        coordinator_rows == 1 && active == expected_active,
        "{phase}: SQL coordinator rows {coordinator_rows} and active worker names {active:?}; expected active {expected_active:?}"
    );
    context.action(format!(
        "checked FE version and HTTP endpoint, BE topology facts and exact active process IDs at {phase}",
    ));
    Ok(process)
}

fn require_launch_build_versions(context: &mut ScenarioContext, node_version: &str) -> Result<()> {
    let evidence = context.handle().build_information_evidence()?;
    let captures = evidence
        .as_array()
        .context("expected role launch --build-info records")?;
    let names: BTreeSet<_> = captures
        .iter()
        .filter_map(|capture| capture["launch_capture"].as_str())
        .collect();
    ensure!(
        captures.len() == REQUIRED_BACKENDS + 1
            && names
                == BTreeSet::from([
                    "fe.build-info.json",
                    "be-0.build-info.json",
                    "be-1.build-info.json",
                    "be-2.build-info.json",
                ]),
        "unexpected original role launch --build-info captures: {names:?}"
    );
    for capture in captures {
        ensure!(
            capture["build_info"]["node_version"].as_str() == Some(node_version),
            "{} node_version differs from FE /v1/info: expected {node_version}, got {}",
            capture["launch_capture"],
            capture["build_info"]["node_version"],
        );
    }
    Ok(())
}

fn no_available_backends(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    for index in 0..REQUIRED_BACKENDS {
        let deadline = context.deadline();
        context
            .handle()
            .drain_be_until(index, deadline)
            .with_context(|| format!("drain BE[{index}] before the FE-only control check"))?;
    }
    let backends = management_backends(context, "zero-available")?;
    ensure!(
        backends.values().all(|row| !row.eligible),
        "a BE remains eligible: {backends:?}"
    );

    let remaining = actor.execute(
        "WITH SESSION required_workers_max_wait_time = '0s' SELECT * FROM system.runtime.nodes",
    )?;
    let end = require_error(
        remaining
            .last()
            .context("metadata SELECT omitted its terminal response")?,
        (
            131072,
            "GENERIC_INSUFFICIENT_RESOURCES",
            "INSUFFICIENT_RESOURCES",
        ),
    )?;
    ensure!(
        end["error"]["message"]
            == "Insufficient active worker nodes. Waited 0.00s for at least 1 workers, but only 0 workers are active"
            && remaining
                .iter()
                .all(|page| page.json().is_ok_and(|body| body.get("data").is_none())),
        "metadata SELECT did not report its missing worker: {end}",
    );

    let post = actor.submit("SELECT BIGINT '234'")?;
    let initial = post.assert_success()?;
    let uri = post
        .next_uri()?
        .context("zero-BE POST omitted original URI")?;
    let control = (|| -> Result<()> {
        let id = initial["id"]
            .as_str()
            .context("zero-BE POST omitted query ID")?;
        ensure!(
            initial["stats"]["state"] == "QUEUED",
            "target was not queued: {initial}"
        );
        let pages = actor.execute(&format!(
            "CALL system.runtime.kill_query(query_id => '{id}', message => 'zero eligible backends')"
        ))?;
        for page in &pages {
            page.assert_success()?;
        }
        let call = pages
            .last()
            .context("FE-only cancellation omitted its terminal page")?
            .json()?;
        ensure!(
            call["stats"]["state"] == "FINISHED",
            "FE-only cancellation did not finish: {call}"
        );
        let killed = require_error(
            &actor.get(&uri)?,
            (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR"),
        )?;
        ensure!(
            killed["id"] == id
                && killed["error"]["message"]
                    == format!(
                        "Query killed by user '{}'. Message: zero eligible backends",
                        context.sql_user(),
                    ),
            "wrong original target or management receipt: {killed}",
        );
        Ok(())
    })();
    if control.is_err() {
        let cleanup = actor.delete(&uri).and_then(|response| {
            ensure!(
                response.status == 204 || response.status == 404,
                "target cleanup HTTP {}",
                response.status
            );
            Ok(())
        });
        return membership_cleanup(control, cleanup);
    }

    context.action("at zero eligible BEs verified management topology, ordinary metadata admission refusal and the original FE-only cancellation receipt");
    Ok(())
}

fn query_membership(context: &mut ScenarioContext, phase: &str, iceberg: bool) -> Result<()> {
    let (query, expected): (&str, &[i64]) = if iceberg {
        (
            "SELECT id FROM worker_discovery.acceptance.known_rows ORDER BY id",
            &[41, 43],
        )
    } else {
        ("SELECT 1", &[1])
    };
    let mut work_before = Vec::new();
    if iceberg {
        let rows = context.handle().coordinator_worker_topology()?;
        for index in 0..REQUIRED_BACKENDS {
            let port = context.handle().rpc_be_endpoint(index)?.port();
            if rows
                .iter()
                .any(|row| row.grpc_port == Some(port) && row.is_eligible_live())
            {
                work_before.push((
                    index,
                    context
                        .handle()
                        .worker_task_execution_tasks_created(index)?,
                ));
            }
        }
    }
    context.remaining(phase)?;
    let mut connection =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let rows = sql::integer_column(
        &connection
            .execute(query)
            .with_context(|| format!("run distributed query {phase}"))?,
    )?;
    ensure!(
        rows == expected,
        "distributed query {phase} returned {rows:?}"
    );
    if iceberg {
        let work_after = work_before
            .iter()
            .map(|(index, _)| context.handle().worker_task_execution_tasks_created(*index))
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            work_after
                .iter()
                .zip(&work_before)
                .any(|(after, (_, before))| after > before),
            "Iceberg query {phase} did not create remote worker tasks"
        );
        context.action(format!("Iceberg query {phase} returned {rows:?} and created remote worker tasks ({work_before:?} → {work_after:?})"));
    }
    Ok(())
}

const PRE_READY_READ_SQL: &str = "SELECT v FROM pre_ready_read.ns.probe ORDER BY v";
const DML_SQL: &str = "INSERT INTO pre_ready_dml.ns.orders VALUES (1, 10), (2, 20)";

// The original submitted query and its physical reader remain one owner.
struct MembershipActor {
    result: mpsc::Receiver<std::result::Result<StatementResult, StatementFailure>>,
    worker: Option<thread::JoinHandle<Result<()>>>,
    cancel: novarocks_test_trino_client::CancelHandle,
    deadline: Instant,
    terminal: Arc<AtomicBool>,
}
impl MembershipActor {
    fn start(
        mut session: SqlSession,
        pending: novarocks_test_trino_client::PendingStatement,
        deadline: Instant,
    ) -> Result<Self> {
        let cancel = pending.cancel_handle();
        let terminal = Arc::new(AtomicBool::new(false));
        let saved = terminal.clone();
        let (sender, result) = mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("membership-original-sql".into())
            .spawn(move || {
                let response = session.run_pending(pending);
                saved.store(
                    matches!(&response, Ok(_) | Err(StatementFailure::Trino(_))),
                    Ordering::Release,
                );
                match sender.send(response) {
                    Ok(()) => Ok(()),
                    Err(mpsc::SendError(Err(primary))) => Err(anyhow::Error::new(primary)
                        .context("original membership SQL result receiver closed")),
                    Err(mpsc::SendError(Ok(_))) => {
                        bail!("original membership SQL result receiver closed")
                    }
                }
            });
        match worker {
            Ok(worker) => Ok(Self {
                result,
                worker: Some(worker),
                cancel,
                deadline,
                terminal,
            }),
            Err(primary) => membership_cleanup(
                Err(primary.into()),
                cancel.delete(deadline).map_err(Into::into),
            ),
        }
    }
    fn finish_after<T>(mut self, context: &mut ScenarioContext, primary: Result<T>) -> Result<T> {
        let attempted = primary.is_err() && !self.terminal.load(Ordering::Acquire);
        let mut cleanup = if attempted {
            self.cancel
                .delete(self.deadline)
                .map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        if cleanup.is_err() {
            cleanup = membership_cleanup(cleanup, context.shutdown());
        }
        if let Some(worker) = self.worker.take() {
            cleanup = membership_cleanup(
                cleanup,
                worker
                    .join()
                    .map_err(|payload| {
                        anyhow::Error::new(MembershipActorPanic(Mutex::new(payload)))
                    })
                    .and_then(|result| result),
            );
        }
        if !attempted && !self.terminal.load(Ordering::Acquire) {
            let cancelled = self
                .cancel
                .delete(self.deadline)
                .map_err(anyhow::Error::from);
            let shutdown = if cancelled.is_err() {
                context.shutdown()
            } else {
                Ok(())
            };
            cleanup = membership_cleanup(cleanup, membership_cleanup(cancelled, shutdown));
        }
        if let Ok(Err(error)) = self.result.try_recv() {
            cleanup = membership_cleanup(cleanup, Err(error.into()));
        }
        membership_cleanup(primary, cleanup)
    }
}
impl Drop for MembershipActor {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            let cancelled = if !self.terminal.load(Ordering::Acquire) {
                self.cancel
                    .delete(self.deadline)
                    .map_err(anyhow::Error::from)
            } else {
                Ok(())
            };
            let joined = worker
                .join()
                .map_err(|payload| anyhow::Error::new(MembershipActorPanic(Mutex::new(payload))))
                .and_then(|result| result);
            let pending = match self.result.try_recv() {
                Ok(Err(primary)) => Err(anyhow::Error::new(primary)
                    .context("original SQL result failed during actor Drop")),
                _ => Ok(()),
            };
            if let Err(error) = membership_cleanup(membership_cleanup(cancelled, joined), pending) {
                eprintln!("Original membership SQL actor cleanup failed: {error:#}");
            }
        }
    }
}
fn membership_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(primary), Err(cleanup)) => Err(MembershipActorCleanup { primary, cleanup }.into()),
    }
}
fn membership_bigint_rows(result: &StatementResult) -> Result<Vec<i64>> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 1
            && result.columns[0].type_signature.raw_type == "bigint"
            && result.columns[0].type_signature.arguments.is_empty(),
        "membership scan lost its declared BIGINT column"
    );
    sql::integer_column(result)
}
fn membership_order_rows(result: &StatementResult) -> Result<Vec<(i32, i64)>> {
    ensure!(
        result.is_result_set()
            && result.columns.len() == 2
            && result.columns[0].type_signature.raw_type == "integer"
            && result.columns[1].type_signature.raw_type == "bigint"
            && result
                .columns
                .iter()
                .all(|column| column.type_signature.arguments.is_empty()),
        "membership orders lost their declared INT/BIGINT columns"
    );
    result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(k1), TrinoValue::Integer(v2)] => Ok((i32::try_from(*k1)?, *v2)),
            row => bail!("membership orders require non-null INT/BIGINT cells: {row:?}"),
        })
        .collect()
}

fn membership_statement(sql: &str) -> StatementSpec {
    StatementSpec {
        sql: sql.into(),
        faults: vec![(0, RESTART_AFTER_NODE_EXECUTION_CREATION_HEADER)],
        observations: vec![(
            0,
            novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
            Some(1),
        )],
    }
}

#[derive(Default)]
struct PreReadyReadWorkerReplaced {
    intent: SqlIntentOwner,
}

impl Scenario for PreReadyReadWorkerReplaced {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "original read Task and held worker readiness",
            ))
    }

    fn name(&self) -> &'static str {
        "membership/pre-ready-read-worker-replaced"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![
                membership_statement(PRE_READY_READ_SQL),
                StatementSpec {
                    sql: PRE_READY_READ_SQL.into(),
                    faults: vec![],
                    observations: vec![],
                },
            ],
            &[0],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "pre-ready read requires exactly {REQUIRED_BACKENDS} BEs"
        );
        // The subject is a backend replaced after it admitted the attempt and
        // before the attempt became ready, so the query has to place a task on
        // that exact backend. A constant-relation query does not: a fragment
        // with no scan gets one instance, and the scheduler puts it on a
        // backend chosen from the query id. A connector scan is what fans a
        // fragment out to every live backend, which is why this fixture is a
        // real table rather than a UNION ALL of literals.
        let catalog = "pre_ready_read";
        let warehouse =
            super::connector::create_warehouse(context, "pre-ready-read-worker-replaced")?;
        let mut setup = {
            context.remaining("connect read setup client")?;
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
        };
        super::connector::create_catalog(&mut setup, catalog, &warehouse)
            .context("create private REST Iceberg catalog")?;
        setup
            .execute(format!("CREATE SCHEMA {catalog}.ns"))
            .context("create read Iceberg namespace")?;
        setup
            .execute(format!("USE {catalog}.ns"))
            .context("select read Iceberg catalog and namespace")?;
        setup
            .execute("CREATE TABLE probe (v BIGINT)")
            .context("create read scan table")?;
        setup
            .execute("INSERT INTO probe VALUES (1), (2)")
            .context("seed read scan table")?;
        drop(setup);

        let target = 0;
        let old_process_id = context.handle().worker_process_id(target)?;
        let selected = self.intent.take(0)?;
        let connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let pending = connection.submit(PRE_READY_READ_SQL)?;
        let client_id = pending.query_id.clone();
        let details = pending.submission_observation().detail.cloned();
        context.action(format!("submitted pre-ready read client={client_id}"));
        let cancel = pending.cancel_handle();
        let (pending, observation) = selected.arm_pending(context, pending, PRE_READY_READ_SQL)?;
        let token = selected.token.clone();
        let rendezvous = match RestartAfterHeaderRendezvous::bind(&token) {
            Ok(rendezvous) => rendezvous,
            Err(primary) => {
                let cancelled = cancel
                    .delete(context.deadline())
                    .map_err(anyhow::Error::from);
                let drained = {
                    let original_deadline = context.deadline();
                    context
                        .handle()
                        .drain_query_lifecycle_statement_binding(&observation, original_deadline)
                };
                return membership_cleanup(Err(primary), membership_cleanup(cancelled, drained));
            }
        };
        context.action(format!(
            "armed token-scoped restart after BE[{target}] NodeExecutionCreationHeader; old_process_id={old_process_id}"
        ));
        let actor = match MembershipActor::start(connection, pending, context.deadline()) {
            Ok(actor) => actor,
            Err(primary) => {
                let drained = {
                    let original_deadline = context.deadline();
                    context
                        .handle()
                        .drain_query_lifecycle_statement_binding(&observation, original_deadline)
                };
                return membership_cleanup(Err(primary), drained);
            }
        };
        let phase = (|| -> Result<_> {
            let restart_ack = rendezvous.wait_for_trigger(context.deadline())?;
            // The canonical owner validates the original session/process receipt.
            // FE publishes this exact first-attempt binding before creation header runs.
            let binding = context
                .handle()
                .selected_execution_observation_binding(
                    target,
                    novarocks_observation_markers::ObservationAction::TaskProtocol.as_str(),
                    &token,
                    Some(1),
                )?
                .context("fired restart lacks its declared first-attempt binding")?;
            let query = bound_header_query(&binding, &token, target, old_process_id)?;
            let marker = format!(
                "{} execution_id={}:{}:1 backend_index={target} process_id={old_process_id} token={token}",
                novarocks_observation_markers::NODE_EXECUTION_HEADER_OBSERVED,
                query.high(),
                query.low()
            );
            while context
                .handle()
                .be_current_live_log_line(target, &|line| line.trim_end() == marker)?
                .is_none()
            {
                ensure!(
                    !actor.terminal.load(Ordering::Acquire),
                    "read ended before its creation header marker"
                );
                thread::sleep(
                    Duration::from_millis(20)
                        .min(context.remaining("observe original creation header marker")?),
                );
            }
            ensure!(
                !actor.terminal.load(Ordering::Acquire),
                "read ended before worker replacement"
            );
            context.action(format!(
                "verified held creation header for execution {query} on original worker {old_process_id}"
            ));

            let deadline = context.deadline();
            context
                .handle()
                .restart_be_until(target, deadline)
                .context("replace BE immediately after token-scoped NodeExecutionCreationHeader")?;
            let replacement_process_id = context.handle().worker_process_id(target)?;
            ensure!(
                replacement_process_id != old_process_id,
                "pre-ready replacement must create a new WorkerProcessId"
            );
            context
                .handle()
                .clear_query_lifecycle_faults()
                .context("clear pre-ready restart trigger")?;
            drop(restart_ack);

            let error = match actor
                .result
                .recv_timeout(context.remaining("await pre-ready read failure")?)?
            {
                Ok(result) => bail!("original pre-ready read unexpectedly succeeded: {result:?}"),
                Err(StatementFailure::Trino(error)) => error,
                Err(error) => return Err(error.into()),
            };
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
            ensure!(
                error
                    .terminal_stats
                    .as_ref()
                    .is_some_and(|stats| stats.query_id == client_id),
                "pre-ready read error lacks the original terminal query: {error:?}"
            );
            single_attempt::check_failure(context, &binding, &terminal, &error)?;
            single_attempt::check_pending_details(
                context,
                &details.context("pre-ready POST omitted infoUri")?,
                &terminal,
            )?;
            context.action(format!(
                "original read failed after BE[{target}] changed from {old_process_id} to {replacement_process_id}"
            ));
            Ok(terminal)
        })();
        let cleared = if phase.is_err() {
            context
                .handle()
                .clear_query_lifecycle_faults()
                .context("clear original membership fault during failure cleanup")
        } else {
            Ok(())
        };
        let phase = membership_cleanup(phase, cleared);
        let primary = actor.finish_after(context, phase);
        let deadline = context.deadline();
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        let terminal = membership_cleanup(primary, drained)?;
        let (result, _) = single_attempt::resubmit_read(
            context,
            &self.intent.take(1)?,
            PRE_READY_READ_SQL,
            &client_id,
            &terminal,
        )?;
        let rows = membership_bigint_rows(&result)?;
        ensure!(
            rows == [1, 2],
            "independent pre-ready read returned {rows:?}"
        );
        context.action(format!("new read {} returned {rows:?}", result.query_id));
        Ok(())
    }
}

fn bound_header_query(
    binding: &StatementExecutionBinding,
    token: &str,
    backend_index: usize,
    process: WorkerProcessId,
) -> Result<novarocks_execution_types::QueryId> {
    binding.validate()?;
    ensure!(
        binding.statement_run_token == token
            && binding.backend_index == backend_index
            && binding.process()? == process
            && binding.attempt_id == 1,
        "restart binding must name the exact fired token, backend process and first attempt"
    );
    let query = binding.execution()?.query_id();
    ensure!(
        query.process_attribution().is_some(),
        "restart binding lacks process attribution"
    );
    Ok(query)
}

#[derive(Default)]
struct PreReadyDmlNoRecovery {
    intent: SqlIntentOwner,
}

impl Scenario for PreReadyDmlNoRecovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.recovery")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "original write Task and held worker readiness",
            ))
    }

    fn name(&self) -> &'static str {
        "membership/pre-ready-dml-no-recovery"
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![membership_statement(DML_SQL)],
            &[0],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == REQUIRED_BACKENDS,
            "pre-ready DML no-recovery acceptance requires exactly {REQUIRED_BACKENDS} BEs"
        );
        let catalog = "pre_ready_dml";
        let warehouse = super::connector::create_warehouse(context, "pre-ready-dml")?;
        let mut setup = {
            context.remaining("connect DML setup client")?;
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
        };
        super::connector::create_catalog(&mut setup, catalog, &warehouse)
            .context("create DML private REST Iceberg catalog")?;
        setup
            .execute(format!("CREATE SCHEMA {catalog}.ns"))
            .context("create DML Iceberg namespace")?;
        setup
            .execute(format!("USE {catalog}.ns"))
            .context("select DML Iceberg catalog and namespace")?;
        setup
            .execute("CREATE TABLE orders (k1 INT, v2 BIGINT)")
            .context("create DML target table")?;
        drop(setup);

        // This scenario owns a fresh FE and runs no concurrent DML between the
        // snapshots. The exact token-scoped observation below binds this one
        // statement; the publication labels independently prove no commit.
        let publication_before = publication_terminals(context, "write")?;
        let target = 0;
        let old_process_id = context.handle().worker_process_id(target)?;
        let selected = self.intent.take(0)?;
        let connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let pending = connection.submit(DML_SQL)?;
        context.action(format!(
            "submitted exact DML client_query_id={}",
            pending.query_id
        ));
        let cancel = pending.cancel_handle();
        let (pending, observation) = selected.arm_pending(context, pending, DML_SQL)?;
        let token = selected.token.clone();
        let rendezvous = match RestartAfterHeaderRendezvous::bind(&token) {
            Ok(rendezvous) => rendezvous,
            Err(primary) => {
                let cancelled = cancel
                    .delete(context.deadline())
                    .map_err(anyhow::Error::from);
                let drained = {
                    let original_deadline = context.deadline();
                    context
                        .handle()
                        .drain_query_lifecycle_statement_binding(&observation, original_deadline)
                };
                return membership_cleanup(Err(primary), membership_cleanup(cancelled, drained));
            }
        };
        context.action(format!(
            "armed token-scoped restart after BE[{target}] DML NodeExecutionCreationHeader; old_process_id={old_process_id}"
        ));
        let actor = match MembershipActor::start(connection, pending, context.deadline()) {
            Ok(actor) => actor,
            Err(primary) => {
                let drained = {
                    let original_deadline = context.deadline();
                    context
                        .handle()
                        .drain_query_lifecycle_statement_binding(&observation, original_deadline)
                };
                return membership_cleanup(Err(primary), drained);
            }
        };
        let mut observation_drained = false;
        let phase = (|| -> Result<()> {
            let restart_ack = rendezvous.wait_for_trigger(context.deadline())?;
            let deadline = context.deadline();
            context
                .handle()
                .restart_be_until(target, deadline)
                .context(
                    "replace BE immediately after token-scoped DML NodeExecutionCreationHeader",
                )?;
            let replacement_process_id = context.handle().worker_process_id(target)?;
            ensure!(
                replacement_process_id != old_process_id,
                "pre-ready DML replacement must create a new WorkerProcessId"
            );
            context
                .handle()
                .clear_query_lifecycle_faults()
                .context("clear pre-ready DML restart trigger")?;
            drop(restart_ack);
            let error = actor
                .result
                .recv_timeout(context.remaining("await no-recovery DML")?)
                .map_err(|error| {
                    anyhow::anyhow!("pre-ready DML did not return before deadline: {error}")
                })?
                .expect_err("a pre-ready external-effect execution must not auto-replan");
            let StatementFailure::Trino(_) = &error else {
                return Err(error.into());
            };
            let error_message = format!("{error:#}");
            let verified = (|| -> Result<()> {
                // KnownUncommitted is a typed publication sidecar, not a suffix of
                // the canonical public execution error (SEP-1).
                let publication_after = publication_terminals(context, "write")?;
                assert_no_finish(
                    context
                        .handle()
                        .statement_finish_invocations(&observation, deadline)?,
                    "pre-ready DML without recovery",
                )?;
                assert_initial_uncommitted(
                    publication_before,
                    publication_after,
                    "pre-ready DML without recovery",
                )
                .with_context(|| format!("verify failed DML publication: {error_message}"))?;

                let deadline = context.deadline();
                let terminal = context
                    .handle()
                    .await_query_lifecycle_statement_observation(&observation, false, deadline)?;
                ensure!(
                    terminal.attempt_id == 1 && terminal.failure_fact.is_some(),
                    "pre-ready DML must retain its original attempt without auto-recovery, got: {terminal:?}"
                );
                context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&observation, deadline)?;
                observation_drained = true;

                let mut verify = {
                    context.remaining("connect DML verification client")?;
                    SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?
                };
                let rows = membership_order_rows(
                    &verify
                        .execute("SELECT k1, v2 FROM pre_ready_dml.ns.orders ORDER BY k1")
                        .context("read DML target after no-recovery statement")?,
                )?;
                ensure!(
                    rows.is_empty(),
                    "the rejected pre-ready DML must not publish data, got {rows:?}"
                );
                verify
                    .execute("INSERT INTO pre_ready_dml.ns.orders VALUES (1, 10), (2, 20)")
                    .context("retry the entire DML statement after KnownUncommitted")?;
                let rows = membership_order_rows(
                    &verify
                        .execute("SELECT k1, v2 FROM pre_ready_dml.ns.orders ORDER BY k1")
                        .context("read DML target after client retry")?,
                )?;
                ensure!(
                    rows == vec![(1, 10), (2, 20)],
                    "the client statement retry must publish exactly once, got {rows:?}"
                );
                context.action(format!(
            "replaced BE[{target}] after DML NodeExecutionCreationHeader; the first attempt returned KnownUncommitted without published data, then an explicit client statement retry published once; new_process_id={replacement_process_id}"
        ));
                Ok(())
            })();
            match verified {
                Ok(()) => Ok(()),
                Err(observed) => Err(anyhow::Error::new(error).context(format!(
                    "original no-recovery DML assertion failed: {observed:#}"
                ))),
            }
        })();
        let cleared = if phase.is_err() {
            context
                .handle()
                .clear_query_lifecycle_faults()
                .context("clear original membership fault during failure cleanup")
        } else {
            Ok(())
        };
        let phase = membership_cleanup(phase, cleared);
        let primary = actor.finish_after(context, phase);
        let drained = if observation_drained {
            Ok(())
        } else {
            {
                let original_deadline = context.deadline();
                context
                    .handle()
                    .drain_query_lifecycle_statement_binding(&observation, original_deadline)
            }
        };
        membership_cleanup(primary, drained)
    }
}

struct MembershipActorCleanup {
    primary: anyhow::Error,
    cleanup: anyhow::Error,
}
impl std::fmt::Debug for MembershipActorCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for MembershipActorCleanup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "original SQL operation failed: {:#}; actual actor cleanup failed: {:#}",
            self.primary, self.cleanup
        )
    }
}
impl std::error::Error for MembershipActorCleanup {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}
struct MembershipActorPanic(Mutex<Box<dyn std::any::Any + Send>>);
impl std::fmt::Debug for MembershipActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(self, f)
    }
}
impl std::fmt::Display for MembershipActorPanic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let _ = &self.0;
        f.write_str("original SQL actor panicked; payload retained")
    }
}
impl std::error::Error for MembershipActorPanic {}

#[cfg(test)]
mod binding_tests {
    use super::*;

    #[test]
    fn header_binding_uses_the_exact_fired_token_backend_and_signed_namespace() {
        let binding = StatementExecutionBinding {
            schema_version: 1,
            target_session_id: "original-session".into(),
            statement_run_token: "fired".into(),
            backend_index: 1,
            worker_process_id: novarocks_cluster_types::testkit::worker_process_id().to_string(),
            query_id_hi: -11,
            query_id_lo: 12,
            attempt_id: 1,
        };
        let process = binding.process().unwrap();
        let query = bound_header_query(&binding, "fired", 1, process).expect("exact binding");
        let attribution = query.process_attribution().unwrap();
        assert_eq!(attribution.namespace().get(), (-11_i64) as u64);
        assert_eq!(attribution.sequence().get(), 12);
        assert!(bound_header_query(&binding, "fired", 0, process).is_err());
        assert!(bound_header_query(&binding, "unrelated", 1, process).is_err());
        let foreign = "01900000-0000-7000-8000-000000000002".parse().unwrap();
        assert!(bound_header_query(&binding, "fired", 1, foreign).is_err());
        let mut later = binding.clone();
        later.attempt_id = 2;
        assert!(bound_header_query(&later, "fired", 1, process).is_err());
    }

    #[test]
    fn pre_ready_read_has_two_independent_submissions_and_only_one_restart() {
        let scenario = PreReadyReadWorkerReplaced::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let plan = scenario
            .test_session_plan(
                &ScenarioLaunchConfig::default(),
                Path::new("/unused"),
                3,
                deadline,
            )
            .unwrap()
            .unwrap();
        plan.validate_selected_intents(3).unwrap();
        let original = scenario.intent.take(0).unwrap();
        let resubmission = scenario.intent.take(1).unwrap();
        assert_eq!(original.sql, PRE_READY_READ_SQL);
        assert_eq!(
            original.faults,
            vec![(0, RESTART_AFTER_NODE_EXECUTION_CREATION_HEADER)]
        );
        assert_eq!(original.deadline, deadline);
        assert_eq!(resubmission.sql, original.sql);
        assert_ne!(resubmission.token, original.token);
        assert!(resubmission.faults.is_empty());
        assert!(scenario.intent.take(0).is_err());
        assert!(scenario.intent.take(1).is_err());
    }

    #[test]
    fn pre_ready_dml_reserves_the_original_fault_and_only_an_ordinary_successor() {
        let scenario = PreReadyDmlNoRecovery::default();
        let deadline = Instant::now() + Duration::from_secs(10);
        let plan = scenario
            .test_session_plan(
                &ScenarioLaunchConfig::default(),
                Path::new("/unused"),
                3,
                deadline,
            )
            .unwrap()
            .unwrap();
        plan.validate_selected_intents(3).unwrap();
        let selected = scenario.intent.take(0).unwrap();
        assert_eq!(selected.sql, DML_SQL);
        assert_eq!(
            selected.faults,
            vec![(0, RESTART_AFTER_NODE_EXECUTION_CREATION_HEADER)]
        );
        assert_eq!(selected.deadline, deadline);
        assert!(scenario.intent.take(0).is_err());
    }
}
