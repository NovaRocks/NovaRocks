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

mod effective_launch_config;
pub mod test_sessions;
use test_sessions::{ClusterTestSessionPlan, RoleSlot};
#[cfg(unix)]
mod original_role_sources;
mod role_directory;
mod root_observation_identity;

pub use effective_launch_config::EffectiveLaunchConfigEvidence;
pub mod delayed_s3;
pub mod fixture_run;
pub mod isolated_iceberg_rest;
pub mod listing_rest;
pub mod loopback_s3;
pub mod native_fault_proxy;
pub mod native_root_reply_fault;
pub mod preconfigured_catalog;
pub mod process_resources;
pub mod publication;
pub mod publication_catalog;
pub mod publication_service;
pub mod recording_rest_catalog;
pub mod reference_inputs;
pub mod resource_registration;
pub mod s3_write_fault;
pub mod vended_rest_catalog;

use anyhow::{Context, Result, bail, ensure};
use native_fault_proxy::{NativeFaultProxy, NativeFaultProxyControl};
use native_root_reply_fault::{RootReplyFaultBounds, RootReplyFaultControl, RootReplyFaultProxy};
use novarocks_failpoint::{
    QueryLifecycleFaultKind, arm_path as lifecycle_arm_path, cleanup_trigger_path,
    mv_known_committed_before_projector_cas_marker_path,
    mv_known_committed_before_projector_cas_trigger_path, parse_cleanup_fault_directive,
    parse_runner_rfo_kind,
};
use novarocks_native_trust::{
    AutomaticTlsMaterial, DeploymentId, NativeCallerSubject, NativeEndpointConnector,
    NativeProcessIdentity, NativeTlsMaterial, NativeTransportMode, NativeTrust,
    PemTransportMaterial, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use novarocks_test_support::ManagedCommand;
pub use novarocks_test_support::ManagedProcessLogSource;
use novarocks_test_support::{ManagedProcess, ReadyMarker, ReservedTcpPort};
use novarocks_types::NativeEndpoint;
use rcgen::{
    BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose,
    PKCS_ED25519,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use toml::Value;

/// Validates the prepared role configuration before a fixture launches processes.
pub type PrelaunchConfigCheck<'a> = &'a dyn Fn(&EffectiveLaunchConfigEvidence) -> Result<()>;
/// Validates a process log source against the identity captured at spawn time.
pub type ProcessLogOwnerCheck<'a> = &'a dyn Fn(&str, &ManagedProcessLogSource) -> Result<()>;

const LIFECYCLE_CONVERGENCE_DEBUG_PATH: &str = "/debug/query-lifecycle/latest";
const SYSTEM_NATIVE_TRUST_SECRET_ENV: &str = "NOVAROCKS_SYSTEM_NATIVE_TRUST_SECRET";
const MAX_FAILURE_LOG_REDACTION_VALUE_BYTES: usize = 64 * 1024;
const PREPARATION_DIAGNOSTIC_SECRET_ENV: &str = "NOVAROCKS_PREPARATION_DIAGNOSTIC_SECRET";

/// Explicitly enable authenticated statement observations for an SQL-test FE.
/// The secret is child-local and uses fresh key material; no process-global
/// environment is changed by the harness consumer.
pub fn statement_lifecycle_observation_environment() -> Result<CrossProcessChildEnvironment> {
    let key =
        rcgen::KeyPair::generate().context("generate statement observation control secret")?;
    let secret = format!("{:x}", Sha256::digest(key.serialize_der()));
    Ok(CrossProcessChildEnvironment {
        fe: BTreeMap::from([(PREPARATION_DIAGNOSTIC_SECRET_ENV.to_string(), secret)]),
        ..Default::default()
    })
}

#[derive(serde::Deserialize)]
struct StatementLifecycleObservationWire {
    schema_version: u8,
    run_token: String,
    work_id: Option<String>,
    logical_execution_id: Option<String>,
    execution_id: Option<String>,
    query_process_namespace: Option<String>,
    query_local_sequence: Option<u64>,
    attempt_id: Option<u64>,
    snapshot: Option<LifecycleConvergenceWireSnapshot>,
    root_status: Option<StatementRootStatusWire>,
}

#[derive(serde::Deserialize)]
struct StatementRootStatusWire {
    execution_id: String,
    stage_id: u32,
    task_id: u32,
    backend_process_id: String,
    installed: bool,
    status_version: u64,
}

/// Observation copied from the FE's exact Task status author. This grants no
/// Native access, cancellation, admission or result ownership.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InstalledStatementRoot {
    pub root: novarocks_execution_contract::TaskIdentity,
    pub status_version: novarocks_execution_contract::TaskStatusVersion,
}

fn decode_installed_statement_root(
    token: &str,
    target: &StatementObservationTarget,
    wire: StatementLifecycleObservationWire,
) -> Result<Option<InstalledStatementRoot>> {
    if !statement_binding_is_owned(token, target, &wire)? {
        return Ok(None);
    }
    let Some(root) = wire.root_status else {
        return Ok(None);
    };
    ensure!(
        wire.execution_id.as_deref() == Some(root.execution_id.as_str()),
        "root status does not belong to the exact statement attempt"
    );
    let namespace = decode_query_process_namespace(
        wire.query_process_namespace
            .as_deref()
            .context("root status omitted its query process namespace")?,
    )?;
    let sequence = wire
        .query_local_sequence
        .context("root status omitted its query sequence")?;
    let query = novarocks_types::QueryId::new(
        i64::from_ne_bytes(namespace.to_ne_bytes()),
        i64::try_from(sequence)?,
    );
    let attempt = novarocks_types::AttemptId::new(
        wire.attempt_id.context("root status omitted its attempt")?,
    )?;
    let execution = novarocks_types::QueryExecutionId::new(query, attempt)?;
    let backend = root
        .backend_process_id
        .parse::<novarocks_types::BackendProcessId>()?;
    ensure!(
        backend.to_string() == root.backend_process_id,
        "root status backend identity is not canonical"
    );
    let identity = novarocks_execution_contract::TaskIdentity::new(
        execution,
        novarocks_types::StageId::new(root.stage_id)?,
        novarocks_types::TaskId::new(root.task_id)?,
        backend,
    );
    let status_version = novarocks_execution_contract::TaskStatusVersion::new(root.status_version)?;
    Ok(root.installed.then_some(InstalledStatementRoot {
        root: identity,
        status_version,
    }))
}

/// Validate attribution only. A bound journal entry is not a completion receipt.
fn validate_statement_observation_binding(
    token: &str,
    target: &StatementObservationTarget,
    wire: &StatementLifecycleObservationWire,
) -> Result<(u64, u64)> {
    ensure!(
        wire.schema_version == 1 && wire.run_token == token,
        "statement observation returned a foreign token or schema"
    );
    let work_id = wire
        .work_id
        .as_deref()
        .context("statement observation omitted its exact statement token")?;
    let parts = work_id.split(':').collect::<Vec<_>>();
    ensure!(
        parts.len() == 4
            && target.matches_work_id(&parts)
            && parts[2].parse::<u64>()? > 0
            && parts[3].parse::<u64>()? > 0,
        "statement observation returned a foreign or invalid statement token: {work_id}"
    );
    match (
        wire.logical_execution_id.as_deref(),
        wire.execution_id.as_deref(),
        wire.query_process_namespace.as_deref(),
        wire.query_local_sequence,
        wire.attempt_id,
    ) {
        (None, None, None, None, None) => {}
        (Some(logical), Some(execution), Some(namespace), Some(sequence), Some(attempt)) => {
            ensure!(
                sequence > 0 && attempt > 0,
                "statement observation returned a zero query sequence or attempt"
            );
            let namespace = decode_query_process_namespace(namespace)?;
            let high = i64::from_ne_bytes(namespace.to_ne_bytes());
            ensure!(
                logical == format!("{high}:{sequence}")
                    && execution == format!("{logical}:{attempt}"),
                "statement observation returned inconsistent execution attribution"
            );
        }
        _ => bail!("statement observation returned incomplete execution attribution"),
    }
    Ok((parts[2].parse()?, parts[3].parse()?))
}

/// Observe the original statement binding without consuming its journal or
/// requiring the attempt's later convergence snapshot.
fn statement_binding_is_owned(
    token: &str,
    target: &StatementObservationTarget,
    wire: &StatementLifecycleObservationWire,
) -> Result<bool> {
    ensure!(
        wire.schema_version == 1 && wire.run_token == token,
        "statement observation returned a foreign token or schema"
    );
    if wire.work_id.is_none() {
        ensure!(
            wire.logical_execution_id.is_none()
                && wire.execution_id.is_none()
                && wire.query_process_namespace.is_none()
                && wire.query_local_sequence.is_none()
                && wire.attempt_id.is_none()
                && wire.snapshot.is_none()
                && wire.root_status.is_none(),
            "unbound statement observation carried execution attribution"
        );
        return Ok(false);
    }
    validate_statement_observation_binding(token, target, wire)?;
    Ok(true)
}

fn decode_statement_lifecycle_observation(
    token: &str,
    target: &StatementObservationTarget,
    wire: StatementLifecycleObservationWire,
) -> Result<Option<QueryLifecycleStructuredSnapshot>> {
    ensure!(
        wire.schema_version == 1 && wire.run_token == token,
        "statement observation returned a foreign token or schema"
    );
    let Some(snapshot) = wire.snapshot else {
        return Ok(None);
    };
    let work_id = wire
        .work_id
        .context("statement observation omitted its exact statement token")?;
    let parts = work_id.split(':').collect::<Vec<_>>();
    ensure!(
        parts.len() == 4
            && target.matches_work_id(&parts)
            && parts[2].parse::<u64>()? > 0
            && parts[3].parse::<u64>()? > 0,
        "statement observation returned a foreign or invalid statement token: {work_id}"
    );
    ensure!(
        snapshot
            .execution_id
            .rsplit_once(':')
            .map(|(logical, _)| logical)
            == wire.logical_execution_id.as_deref(),
        "statement observation snapshot does not belong to its logical query binding"
    );
    ensure!(
        wire.execution_id.as_deref() == Some(snapshot.execution_id.as_str())
            && wire.query_process_namespace.as_deref()
                == Some(snapshot.query_process_namespace.as_str())
            && wire.query_local_sequence == Some(snapshot.query_local_sequence)
            && wire.attempt_id == Some(snapshot.query_attempt_id),
        "statement observation snapshot does not belong to its bound attempt"
    );
    decode_query_lifecycle_structured_snapshot(snapshot)
}

#[derive(serde::Deserialize)]
struct LifecycleConvergenceWireSnapshot {
    execution_id: String,
    query_process_namespace: String,
    query_local_sequence: u64,
    query_attempt_id: u64,
    #[serde(default)]
    failure_fact: Option<Vec<u8>>,
    #[serde(default)]
    failure_detail: Option<String>,
    #[serde(default)]
    failure_site: Option<serde_json::Value>,
    #[serde(default)]
    worker_participations_converged: bool,
    runtime_filter: RuntimeFilterTerminalRollupWire,
}

#[derive(serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
#[allow(clippy::large_enum_variant)]
enum RuntimeFilterTerminalRollupWire {
    Available {
        participants: Vec<RuntimeFilterParticipantTerminalWire>,
        totals: RuntimeFilterTerminalTotalsWire,
    },
    Unavailable {
        reason: String,
    },
}

#[derive(serde::Deserialize)]
struct RuntimeFilterParticipantTerminalWire {
    participant: RuntimeFilterParticipantWire,
    telemetry: RuntimeFilterParticipantTelemetryWire,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterParticipantWire {
    process_id: String,
}

#[derive(serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
enum RuntimeFilterParticipantTelemetryWire {
    Available {
        channels: Vec<RuntimeFilterChannelWire>,
        producer_streams: Vec<RuntimeFilterProducerStreamWire>,
        transport_routes: Vec<RuntimeFilterTransportRouteWire>,
        consumers: Vec<RuntimeFilterConsumerWire>,
    },
    Unavailable {
        stage: String,
        code: String,
    },
}

#[derive(serde::Deserialize)]
struct RuntimeFilterChannelWire {
    channel_binding_id: u32,
    channel_id: u32,
    install_state: String,
    terminal_state: String,
    latest_published_logical_version: Option<u64>,
    published_count: u64,
    completed_count: u64,
    unavailable_count: u64,
    cancelled_count: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterProducerStreamWire {
    channel_binding_id: u32,
    channel_id: u32,
    producer_task_key: Option<RuntimeFilterUniqueIdWire>,
    partition_id: u32,
    latest_accepted_sequence: Option<u64>,
    accepted_count: u64,
    duplicate_count: u64,
    stale_count: u64,
    conflict_count: u64,
    resource_limit_count: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterTransportRouteWire {
    channel_binding_id: u32,
    channel_id: u32,
    route_edge_id: u64,
    sent_count: u64,
    sent_bytes: u64,
    retried_count: u64,
    retried_bytes: u64,
    acked_count: u64,
    acked_bytes: u64,
    fail_open_count: u64,
    fail_open_bytes: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterConsumerWire {
    channel_binding_id: u32,
    channel_id: u32,
    consumer_binding_id: u32,
    task_key: Option<RuntimeFilterUniqueIdWire>,
    latest_delivered_logical_version: Option<u64>,
    latest_applied_logical_version: Option<u64>,
    subscription_terminal: String,
    row_evaluations: u64,
    input_rows: u64,
    output_rows: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterUniqueIdWire {
    high: i64,
    low: i64,
}

#[derive(serde::Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case")]
#[allow(clippy::large_enum_variant)]
enum RuntimeFilterTerminalTotalsWire {
    Available {
        channels: RuntimeFilterChannelTotalsWire,
        producer_streams: RuntimeFilterProducerStreamTotalsWire,
        transport_routes: RuntimeFilterTransportRouteTotalsWire,
        consumers: RuntimeFilterConsumerTotalsWire,
    },
    Unavailable {
        reason: String,
    },
}

#[derive(serde::Deserialize)]
struct RuntimeFilterChannelTotalsWire {
    count: u64,
    published_count: u64,
    completed_count: u64,
    unavailable_count: u64,
    cancelled_count: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterProducerStreamTotalsWire {
    count: u64,
    accepted_count: u64,
    duplicate_count: u64,
    stale_count: u64,
    conflict_count: u64,
    resource_limit_count: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterTransportRouteTotalsWire {
    count: u64,
    sent_count: u64,
    sent_bytes: u64,
    retried_count: u64,
    retried_bytes: u64,
    acked_count: u64,
    acked_bytes: u64,
    fail_open_count: u64,
    fail_open_bytes: u64,
}

#[derive(serde::Deserialize)]
struct RuntimeFilterConsumerTotalsWire {
    count: u64,
    row_evaluations: u64,
    input_rows: u64,
    output_rows: u64,
}

fn query_lifecycle_structured_snapshot_from_fe(
    port: u16,
    bearer: Option<&str>,
    deadline: Instant,
) -> Result<Option<QueryLifecycleStructuredSnapshot>> {
    let timeout = deadline
        .saturating_duration_since(Instant::now())
        .min(TOPOLOGY_IO_TIMEOUT_CAP);
    ensure!(
        !timeout.is_zero(),
        "FE lifecycle snapshot original deadline expired"
    );
    let request = reqwest::blocking::Client::builder()
        .timeout(timeout)
        .build()
        .context("build FE lifecycle snapshot client")?
        .get(format!(
            "http://127.0.0.1:{port}{LIFECYCLE_CONVERGENCE_DEBUG_PATH}"
        ));
    let request = match bearer {
        Some(secret) => request.bearer_auth(secret),
        None => request,
    };
    let response = request.send().context("request FE lifecycle snapshot")?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !response.status().is_success() {
        bail!(
            "FE lifecycle snapshot returned non-success status: {}",
            response.status()
        );
    }
    let wire: LifecycleConvergenceWireSnapshot = response
        .json()
        .context("decode FE lifecycle snapshot JSON")?;
    decode_query_lifecycle_structured_snapshot(wire)
}

fn decode_query_lifecycle_structured_snapshot(
    wire: LifecycleConvergenceWireSnapshot,
) -> Result<Option<QueryLifecycleStructuredSnapshot>> {
    let process_namespace = decode_query_process_namespace(&wire.query_process_namespace)?;
    ensure!(
        wire.query_local_sequence > 0,
        "FE lifecycle snapshot query_local_sequence must be nonzero"
    );
    ensure!(
        wire.query_attempt_id > 0,
        "FE lifecycle snapshot query_attempt_id must be nonzero"
    );
    ensure!(
        wire.failure_fact.is_some() == wire.failure_detail.is_some()
            && wire.failure_fact.is_some() == wire.failure_site.is_some(),
        "observed failure input is incomplete"
    );
    ensure!(
        wire.failure_detail.as_ref().is_none_or(|s| s.len() <= 512),
        "observed safe detail exceeds its original bound"
    );
    Ok(Some(QueryLifecycleStructuredSnapshot {
        execution_id: Some(wire.execution_id),
        process_namespace,
        local_sequence: wire.query_local_sequence,
        attempt_id: wire.query_attempt_id,
        failure_fact: decode_observed_failure_fact(wire.failure_fact.as_deref())?,
        failure_detail: wire.failure_detail,
        failure_site: wire
            .failure_site
            .map(decode_observed_failure_site)
            .transpose()?,
        worker_participations_converged: wire.worker_participations_converged,
        runtime_filter: decode_runtime_filter_terminal_rollup(wire.runtime_filter)?,
    }))
}

fn decode_query_process_namespace(value: &str) -> Result<u64> {
    let digits = value
        .strip_prefix("0x")
        .context("FE lifecycle snapshot query_process_namespace must start with 0x")?;
    ensure!(
        digits.len() == 16,
        "FE lifecycle snapshot query_process_namespace must contain exactly 16 hexadecimal digits"
    );
    u64::from_str_radix(digits, 16)
        .with_context(|| format!("decode FE lifecycle snapshot query_process_namespace {value:?}"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterProcessRole {
    Fe,
    Be,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BePorts {
    pub http: u16,
    pub grpc: u16,
    pub control_grpc: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrossProcessRuntime {
    pub be: Vec<BePorts>,
    pub fe_http_port: u16,
    pub fe_grpc_port: u16,
    pub fe_trino_port: u16,
}

/// Sanitized response captured from the FE management listener during a
/// lifecycle scenario. The harness exposes it read-only; it has no drain or
/// administration mutation endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrontendManagementResponse {
    pub status: u16,
    pub body: String,
}

/// Native transport profile owned by the system-test harness.
///
/// The profile selects the server configuration and the companion raw probe
/// connector. It is intentionally not a product configuration type: the
/// harness still renders a normal role directory and starts
/// the same independent FE/BE processes as every other system scenario.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NativeTrustFixtureMode {
    Plaintext,
    Automatic,
    Pem,
}

impl NativeTrustFixtureMode {
    fn transport_mode(self) -> NativeTransportMode {
        match self {
            Self::Plaintext => NativeTransportMode::Disabled,
            Self::Automatic => NativeTransportMode::Automatic,
            Self::Pem => NativeTransportMode::Pem,
        }
    }

    fn config_mode(self) -> &'static str {
        match self {
            Self::Plaintext => "disabled",
            Self::Automatic => "automatic",
            Self::Pem => "pem",
        }
    }
}

/// Per-cluster Native trust input with no secret-bearing public field.
///
/// Generated configs retain only an exact `${ENV:...}` reference. The harness
/// supplies its per-run test secret directly to child processes, never
/// to the generated properties or test action log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeTrustFixture {
    deployment_id: String,
    mode: NativeTrustFixtureMode,
    advertise_host: String,
}

impl Default for NativeTrustFixture {
    fn default() -> Self {
        Self::plaintext_ip()
    }
}

impl NativeTrustFixture {
    /// Select the raw node environment for a fixture that needs a specific
    /// public deployment name. Each independent launch generates its secret.
    pub fn with_deployment_id(mut self, id: &str) -> Result<Self> {
        DeploymentId::from_node_environment(id)
            .map_err(anyhow::Error::msg)
            .context("configure explicit Native trust environment")?;
        self.deployment_id = id.to_owned();
        Ok(self)
    }

    pub fn plaintext_ip() -> Self {
        Self {
            deployment_id: fixture_environment(),
            mode: NativeTrustFixtureMode::Plaintext,
            advertise_host: "127.0.0.1".to_string(),
        }
    }

    pub fn automatic_dns() -> Self {
        Self {
            deployment_id: fixture_environment(),
            mode: NativeTrustFixtureMode::Automatic,
            advertise_host: "localhost".to_string(),
        }
    }

    pub fn automatic_encoded_ip() -> Self {
        Self {
            advertise_host: "127-0-0-1.ip".to_owned(),
            ..Self::automatic_dns()
        }
    }

    pub fn pem_ip() -> Self {
        Self {
            deployment_id: fixture_environment(),
            mode: NativeTrustFixtureMode::Pem,
            advertise_host: "127.0.0.1".to_string(),
        }
    }

    pub fn pem_encoded_ip() -> Self {
        Self {
            advertise_host: "127-0-0-1.ip".to_owned(),
            ..Self::pem_ip()
        }
    }

    pub const fn mode(&self) -> NativeTrustFixtureMode {
        self.mode
    }

    pub fn advertise_host(&self) -> &str {
        &self.advertise_host
    }

    fn probe_trust(
        &self,
        shared_secret: &str,
        identity: NativeProcessIdentity,
    ) -> Result<NativeTrust> {
        let deployment_id = DeploymentId::from_node_environment(&self.deployment_id)
            .map_err(anyhow::Error::msg)
            .context("construct system Native trust probe deployment id")?;
        let secret = ValidatedSharedSecret::new(SecretValue::new(shared_secret))
            .map_err(anyhow::Error::msg)
            .context("construct system Native trust probe secret")?;
        let subject = NativeCallerSubject::parse("system-test-probe@native")
            .map_err(anyhow::Error::msg)
            .context("construct system Native trust probe subject")?;
        let trust = NativeTrust::new(deployment_id, secret, subject, self.mode.transport_mode());
        trust
            .bind_process_identity(identity)
            .map_err(anyhow::Error::msg)
            .context("bind system Native probe process identity")?;
        Ok(trust)
    }
}

fn fixture_environment() -> String {
    let id = novarocks_types::BackendProcessId::new_v7()
        .to_string()
        .replace('-', "");
    format!("novarocks_system_{id}")
}

#[derive(Debug, Clone)]
struct NativeTrustPemPaths {
    certificate_chain: PathBuf,
    private_key: PathBuf,
    trust_roots: PathBuf,
}

#[derive(Clone)]
struct PreparedNativeTrustFixture {
    fixture: NativeTrustFixture,
    shared_secret: String,
    probe_frontend: novarocks_types::FrontendProcessId,
    probe_backend: novarocks_types::BackendProcessId,
    pem_paths: NativeTrustPemPaths,
}

impl PreparedNativeTrustFixture {
    fn prepare(fixture: NativeTrustFixture, runtime_dir: &Path) -> Result<Self> {
        let native_trust_dir = runtime_dir.join("native-trust-material");
        fs::create_dir_all(&native_trust_dir).with_context(|| {
            format!(
                "create system Native trust fixture directory {}",
                native_trust_dir.display()
            )
        })?;
        let pem_paths =
            write_native_trust_pem_fixture(&native_trust_dir, fixture.advertise_host())?;
        let mut random = [0u8; 32];
        fs::File::open("/dev/urandom")?.read_exact(&mut random)?;
        let shared_secret = random.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(Self {
            fixture,
            shared_secret,
            probe_frontend: novarocks_types::FrontendProcessId::new_v7(),
            probe_backend: novarocks_types::BackendProcessId::new_v7(),
            pem_paths,
        })
    }

    fn apply_config(&self, root: &mut toml::map::Map<String, Value>) {
        let native_trust = table_mut(root, "native_trust");
        native_trust.insert(
            "deployment_id".to_string(),
            Value::String(self.fixture.deployment_id.clone()),
        );
        native_trust.insert(
            "shared_secret".to_string(),
            Value::String(format!("${{ENV:{SYSTEM_NATIVE_TRUST_SECRET_ENV}}}")),
        );
        let transport = table_mut(native_trust, "transport");
        transport.insert(
            "mode".to_string(),
            Value::String(self.fixture.mode.config_mode().to_string()),
        );
        if self.fixture.mode == NativeTrustFixtureMode::Pem {
            transport.insert(
                "certificate_chain_path".to_string(),
                Value::String(
                    self.pem_paths
                        .certificate_chain
                        .to_string_lossy()
                        .into_owned(),
                ),
            );
            transport.insert(
                "private_key_path".to_string(),
                Value::String(self.pem_paths.private_key.to_string_lossy().into_owned()),
            );
            transport.insert(
                "trust_roots_path".to_string(),
                Value::String(self.pem_paths.trust_roots.to_string_lossy().into_owned()),
            );
        } else {
            transport.remove("certificate_chain_path");
            transport.remove("private_key_path");
            transport.remove("trust_roots_path");
        }
    }

    fn probe_connector(
        &self,
        endpoint: NativeEndpoint,
        mode: NativeTrustFixtureMode,
    ) -> Result<NativeEndpointConnector> {
        match mode {
            NativeTrustFixtureMode::Plaintext => Ok(NativeEndpointConnector::plaintext(endpoint)),
            NativeTrustFixtureMode::Automatic => {
                let material =
                    AutomaticTlsMaterial::for_endpoint(self.probe_trust()?, endpoint.clone())
                        .map_err(anyhow::Error::msg)
                        .context("construct automatic Native trust probe material")?;
                NativeEndpointConnector::automatic(endpoint, &material)
                    .map_err(anyhow::Error::msg)
                    .context("construct automatic Native trust probe connector")
            }
            NativeTrustFixtureMode::Pem => {
                let material = self.probe_pem_material()?;
                Ok(NativeEndpointConnector::pem(endpoint, &material))
            }
        }
    }

    fn probe_pem_material(&self) -> Result<NativeTlsMaterial> {
        let certificate_chain = fs::read(&self.pem_paths.certificate_chain).with_context(|| {
            format!(
                "read system Native trust probe certificate {}",
                self.pem_paths.certificate_chain.display()
            )
        })?;
        let private_key = fs::read(&self.pem_paths.private_key).with_context(|| {
            format!(
                "read system Native trust probe private key {}",
                self.pem_paths.private_key.display()
            )
        })?;
        let trust_roots = fs::read(&self.pem_paths.trust_roots).with_context(|| {
            format!(
                "read system Native trust probe roots {}",
                self.pem_paths.trust_roots.display()
            )
        })?;
        PemTransportMaterial::new(certificate_chain, private_key, trust_roots)
            .and_then(|material| material.tls_material())
            .map_err(anyhow::Error::msg)
            .context("parse system Native trust probe PEM material")
    }

    fn probe_trust(&self) -> Result<NativeTrust> {
        self.fixture.probe_trust(
            &self.shared_secret,
            NativeProcessIdentity::Frontend(self.probe_frontend),
        )
    }

    fn backend_probe_trust(&self) -> Result<NativeTrust> {
        self.fixture.probe_trust(
            &self.shared_secret,
            NativeProcessIdentity::Backend(self.probe_backend),
        )
    }

    fn cleanup_sensitive_material(&self) {
        if let Some(directory) = self.pem_paths.certificate_chain.parent() {
            let _ = fs::remove_dir_all(directory);
        }
    }
}

fn write_native_trust_pem_fixture(
    directory: &Path,
    advertise_host: &str,
) -> Result<NativeTrustPemPaths> {
    let ca_key = KeyPair::generate_for(&PKCS_ED25519)
        .context("generate system Native trust fixture CA key")?;
    let mut ca_parameters = CertificateParams::new(Vec::<String>::new())
        .context("construct system Native trust fixture CA parameters")?;
    ca_parameters.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_parameters.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let ca = ca_parameters
        .self_signed(&ca_key)
        .context("self-sign system Native trust fixture CA")?;

    let leaf_key = KeyPair::generate_for(&PKCS_ED25519)
        .context("generate system Native trust fixture leaf key")?;
    let mut leaf_parameters = CertificateParams::new(vec![advertise_host.to_string()])
        .context("construct system Native trust fixture leaf parameters")?;
    leaf_parameters.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    leaf_parameters.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let leaf = leaf_parameters
        .signed_by(&leaf_key, &ca, &ca_key)
        .context("sign system Native trust fixture leaf")?;

    let certificate_chain = directory.join("leaf.pem");
    let private_key = directory.join("leaf-key.pem");
    let trust_roots = directory.join("roots.pem");
    fs::write(&certificate_chain, leaf.pem()).with_context(|| {
        format!(
            "write system Native trust fixture certificate {}",
            certificate_chain.display()
        )
    })?;
    fs::write(&private_key, leaf_key.serialize_pem()).with_context(|| {
        format!(
            "write system Native trust fixture private key {}",
            private_key.display()
        )
    })?;
    fs::write(&trust_roots, ca.pem()).with_context(|| {
        format!(
            "write system Native trust fixture roots {}",
            trust_roots.display()
        )
    })?;
    Ok(NativeTrustPemPaths {
        certificate_chain,
        private_key,
        trust_roots,
    })
}

/// Explicit child-only environment configured by a harness consumer.
///
/// The harness treats these values as opaque launch inputs. They are applied
/// after its own invariant process environment, and the per-BE map overrides
/// the common BE map for a single backend index.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct CrossProcessChildEnvironment {
    pub fe: BTreeMap<String, String>,
    pub be: BTreeMap<String, String>,
    pub be_by_index: BTreeMap<usize, BTreeMap<String, String>>,
}

impl std::fmt::Debug for CrossProcessChildEnvironment {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CrossProcessChildEnvironment")
            .field("fe_keys", &self.fe.keys().collect::<Vec<_>>())
            .field("be_keys", &self.be.keys().collect::<Vec<_>>())
            .field(
                "be_index_keys",
                &self
                    .be_by_index
                    .iter()
                    .map(|(index, values)| (index, values.keys().collect::<Vec<_>>()))
                    .collect::<BTreeMap<_, _>>(),
            )
            .finish()
    }
}

/// Consumer-provided TOML fragments applied after role and port rendering.
///
/// Harness-owned role, endpoint, topology and StateStore keys are rejected;
/// the harness reapplies those values after the fragment is merged.
#[derive(Debug, Clone, Default)]
pub struct CrossProcessConfigOverlay {
    pub fe: Option<String>,
    pub be: Option<String>,
    /// Per-index BE TOML overlays applied after `be`. Each fragment passes the
    /// same harness-owned-key guard as the common overlay.
    pub be_by_index: BTreeMap<usize, String>,
    /// Prepared catalog inputs copied into each selected role directory.
    pub fe_catalog_root: Option<PathBuf>,
    pub be_catalog_root: Option<PathBuf>,
    pub be_catalog_roots: BTreeMap<usize, PathBuf>,
    /// A fixture-owned publication shared with another engine. These role
    /// directories are launched in place, with no overlay or mutation.
    pub published_roles: Option<PublishedRoleDirectories>,
}

#[derive(Debug, Clone)]
pub struct PublishedRoleDirectories {
    pub frontend: PathBuf,
    pub backends: Vec<PathBuf>,
    pub runtime: CrossProcessRuntime,
    pub working_directory: PathBuf,
    pub environment: String,
    pub advertise_host: String,
    pub local_sql_user: String,
}

/// Typed inputs for one ephemeral 1FE+NBE cross-process cluster.
///
/// Consumers resolve environment and runner-specific configuration before
/// constructing this value. The harness owns only the distributed runtime.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LaunchProfile {
    #[default]
    FaultScenario,
    Performance,
}

impl std::str::FromStr for LaunchProfile {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value {
            "fault-scenario" => Ok(Self::FaultScenario),
            "performance" => Ok(Self::Performance),
            _ => Err(format!(
                "invalid launch profile {value}; expected fault-scenario or performance"
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct CrossProcessClusterOptions {
    pub binary: PathBuf,
    /// Optional frontend override. `None` preserves the primary `binary`.
    pub fe_binary: Option<PathBuf>,
    /// Optional per-index backend overrides. An empty vector preserves the
    /// primary `binary` for every backend.
    pub be_binaries: Vec<PathBuf>,
    /// Number of same-island backends required by the startup topology
    /// barrier. `None` preserves the normal `cluster_size` requirement.
    pub expected_eligible_backend_count: Option<usize>,
    /// Runner settings used to author role properties for generated clusters.
    pub base_config_path: PathBuf,
    pub runtime_root: PathBuf,
    pub cluster_size: usize,
    pub launch_profile: LaunchProfile,
    pub startup_timeout: Duration,
    pub child_environment: CrossProcessChildEnvironment,
    pub config_overlay: CrossProcessConfigOverlay,
    /// Harness-owned Native trust profile. `Default` is authenticated h2c on
    /// the loopback IP reference, never an unauthenticated transport.
    pub native_trust_fixture: NativeTrustFixture,
}

/// Opt-in Native TCP proxies. An empty map leaves every BE endpoint unchanged.
/// Each value bounds the combined forwarding buffers retained by that BE's Data and Control proxies.
#[derive(Debug, Clone, Default)]
pub struct CrossProcessNativeFaultProxyConfig {
    pub backend_retained_byte_limits: BTreeMap<usize, u64>,
}

/// Explicitly selected Data endpoints share one H2 message actor controller. Its
/// actor-owned buffer budget is separate from the unchanged Control TCP budget.
#[derive(Clone, Debug)]
pub struct CrossProcessRootReplyFaultConfig {
    pub backend_indices: BTreeSet<usize>,
    pub bounds: RootReplyFaultBounds,
}

#[derive(Default)]
struct BackendNativeFaultProxies {
    proxies: BTreeMap<usize, NativeFaultProxy>,
    control_proxies: BTreeMap<usize, NativeFaultProxy>,
    root_reply_proxies: BTreeMap<usize, RootReplyFaultProxy>,
    root_reply_joined: bool,
}

impl BackendNativeFaultProxies {
    fn start(
        runtime: &CrossProcessRuntime,
        config: CrossProcessNativeFaultProxyConfig,
        root_reply_fault: Option<&CrossProcessRootReplyFaultConfig>,
        trust: &PreparedNativeTrustFixture,
    ) -> Result<Self> {
        if let Some(root) = root_reply_fault {
            root.bounds.validate()?;
            ensure!(
                !root.backend_indices.is_empty()
                    && root.backend_indices.len() <= 3
                    && root
                        .backend_indices
                        .iter()
                        .all(|index| *index < runtime.be.len()
                            && config.backend_retained_byte_limits.contains_key(index)),
                "root reply actor requires an explicitly configured BE Data/Control proxy pair"
            );
            ensure!(
                trust.fixture.mode() == NativeTrustFixtureMode::Plaintext
                    && trust.fixture.advertise_host() == "127.0.0.1",
                "root reply actor supports authenticated plaintext loopback IP only"
            );
        }
        for (&index, &limit) in &config.backend_retained_byte_limits {
            ensure!(
                index < runtime.be.len(),
                "native fault proxy BE index {index} is out of bounds"
            );
            ensure!(
                limit > 0,
                "native fault proxy BE[{index}] retained-byte limit must be positive"
            );
        }
        let mut result = Self::default();
        for (index, limit) in config.backend_retained_byte_limits {
            let upstream = ([127, 0, 0, 1], runtime.be[index].grpc).into();
            let control_upstream = ([127, 0, 0, 1], runtime.be[index].control_grpc).into();
            if let Some(root) =
                root_reply_fault.filter(|root| root.backend_indices.contains(&index))
            {
                let subject = NativeCallerSubject::parse("fe").map_err(anyhow::Error::msg)?;
                // This verifier uses the existing deployment trust. It never
                // replaces the original caller's token on the upstream RPC.
                let verifier = trust.probe_trust()?.server_admission();
                let actor = RootReplyFaultProxy::start(
                    upstream,
                    index,
                    result.root_reply_proxies.values().next(),
                    root.bounds.clone(),
                    verifier,
                    subject,
                )?;
                let control = NativeFaultProxy::start(control_upstream, limit)?;
                result.root_reply_proxies.insert(index, actor);
                result.control_proxies.insert(index, control);
                continue;
            }
            let (proxy, control_proxy) =
                NativeFaultProxy::start_pair(upstream, control_upstream, limit).with_context(
                    || format!("start Native Data and Control fault proxies for BE[{index}]"),
                )?;
            result.proxies.insert(index, proxy);
            result.control_proxies.insert(index, control_proxy);
        }
        Ok(result)
    }

    fn advertised_port(&self, index: usize) -> Option<u16> {
        self.root_reply_proxies
            .get(&index)
            .map(|proxy| proxy.address().port())
            .or_else(|| self.proxies.get(&index).map(|proxy| proxy.address().port()))
    }

    fn advertised_ports(&self, runtime: &CrossProcessRuntime) -> Vec<u16> {
        runtime
            .be
            .iter()
            .enumerate()
            .map(|(index, ports)| self.advertised_port(index).unwrap_or(ports.grpc))
            .collect()
    }

    fn advertised_control_port(&self, index: usize) -> Option<u16> {
        self.control_proxies
            .get(&index)
            .map(|proxy| proxy.address().port())
    }

    fn advertised_control_ports(&self, runtime: &CrossProcessRuntime) -> Vec<u16> {
        runtime
            .be
            .iter()
            .enumerate()
            .map(|(index, ports)| {
                self.advertised_control_port(index)
                    .unwrap_or(ports.control_grpc)
            })
            .collect()
    }

    fn disconnect_backend(&self, index: usize) {
        if let Some(proxy) = self.root_reply_proxies.get(&index) {
            proxy.disconnect_all();
        }
        if let Some(proxy) = self.proxies.get(&index) {
            proxy.control().disconnect_all();
        }
        if let Some(proxy) = self.control_proxies.get(&index) {
            proxy.control().disconnect_all();
        }
    }

    fn disconnect_all(&self) {
        for proxy in self.root_reply_proxies.values() {
            proxy.disconnect_all();
        }
        for proxy in self.proxies.values().chain(self.control_proxies.values()) {
            proxy.control().disconnect_all();
        }
    }

    fn stop_root_reply_actors(&mut self) -> Result<()> {
        // Stop and join every shared actor listener before inspecting its core.
        for proxy in self.root_reply_proxies.values_mut() {
            proxy.stop();
        }
        let mut failures = Vec::new();
        if !self.root_reply_proxies.is_empty()
            && let Err(error) =
                RootReplyFaultProxy::retire_joined_group(self.root_reply_proxies.values())
        {
            failures.push(format!(
                "retire original joined RootReply capture: {error:#}"
            ));
        }
        for (index, proxy) in &self.root_reply_proxies {
            let observed = proxy.control().observation();
            if !observed.shutdown_joined
                || observed.active_listeners != 0
                || observed.active_connections != 0
                || observed.active_streams != 0
                || observed.connection_positions != 0
                || observed.stream_positions != 0
                || observed.target_slots != 0
                || observed.owned_buffer_bytes != 0
                || !observed.failures.is_empty()
                || observed.failure_overflow
            {
                failures.push(format!(
                    "RootReply actor BE[{index}] failed its explicit join barrier: {observed:?}; exchange={:?}",
                    proxy.control().exchange_observation()
                ));
            }
        }
        self.root_reply_joined = failures.is_empty();
        if failures.is_empty() {
            Ok(())
        } else {
            bail!(failures.join("; "))
        }
    }

    fn writer_exit_observed(&self) -> bool {
        self.root_reply_joined
            && self
                .proxies
                .values()
                .chain(self.control_proxies.values())
                .all(NativeFaultProxy::writer_exit_observed)
    }

    fn stop(&mut self) {
        let _ = self.stop_root_reply_actors();
        for proxy in self
            .proxies
            .values_mut()
            .chain(self.control_proxies.values_mut())
        {
            proxy.stop();
        }
    }
}

/// Lifecycle boundaries accepted by the distributed fault controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryLifecyclePhase {
    Staging,
    Staged,
    Starting,
    Running,
    TerminalRetained,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryLifecycleStructuredSnapshot {
    /// The immutable execution identity used to correlate all values below.
    pub execution_id: Option<String>,
    /// Typed process attribution derived from the immutable query identity.
    pub process_namespace: u64,
    pub local_sequence: u64,
    pub attempt_id: u64,
    /// The original physical attempt's typed terminal; no logical acceptance authority.
    pub failure_fact: Option<novarocks_execution_contract::failure::FailureFact>,
    pub failure_detail: Option<String>,
    pub failure_site: Option<QueryLifecycleFailureSite>,
    pub worker_participations_converged: bool,
    /// The FE-normalized Runtime Filter terminal read model. This is a
    /// query-scoped immutable projection, never a process counter or log
    /// rendering.
    pub runtime_filter: RuntimeFilterTerminalRollup,
}

/// Read model of an original attempt's failure location. Identity decoding uses
/// the production codec; a missing location never becomes an invented Task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum QueryLifecycleFailureSite {
    Task {
        identity: novarocks_execution_contract::TaskIdentity,
        phase: novarocks_execution_contract::TaskFailurePhase,
    },
    TaskControl {
        identity: novarocks_execution_contract::TaskIdentity,
    },
    Operation {
        participation: novarocks_execution_contract::ParticipationRef,
        operation_id: novarocks_execution_contract::TaskOperationId,
        kind: String,
    },
    RootRead {
        root: novarocks_execution_contract::TaskIdentity,
    },
    Backend {
        process: novarocks_types::BackendProcessId,
    },
    Coordinator,
}
fn decode_observed_failure_fact(
    bytes: Option<&[u8]>,
) -> Result<Option<novarocks_execution_contract::failure::FailureFact>> {
    use prost::Message;
    bytes
        .map(|bytes| {
            ensure!(
                bytes.len() <= 512,
                "observed failure fact exceeds its finite vocabulary bound"
            );
            let fact = novarocks_proto_models::novarocks::FailureFact::decode(bytes)?;
            novarocks_task_codec::status::decode_failure_fact(
                &fact,
                novarocks_proto_codec::FieldPath::root("observed_failure_fact"),
            )
            .map_err(Into::into)
        })
        .transpose()
}
fn decode_observed_failure_site(value: serde_json::Value) -> Result<QueryLifecycleFailureSite> {
    use novarocks_execution_contract::TaskFailurePhase;
    use novarocks_proto_codec::FieldPath;
    use novarocks_proto_models::novarocks as pb;
    use novarocks_task_codec::identity::{decode_participation_ref, decode_task_identity};
    use prost::Message;
    let path = FieldPath::root("observed_failure_site");
    let bytes = |field: &str| -> Result<Vec<u8>> {
        let b: Vec<u8> = serde_json::from_value(
            value
                .get(field)
                .context("missing failure identity")?
                .clone(),
        )?;
        ensure!(
            b.len() <= 128,
            "observed failure identity exceeds finite bound"
        );
        Ok(b)
    };
    let task = |field: &str| -> Result<novarocks_execution_contract::TaskIdentity> {
        Ok(decode_task_identity(
            &pb::TaskIdentity::decode(bytes(field)?.as_slice())?,
            path.clone(),
        )?)
    };
    Ok(
        match value
            .get("kind")
            .and_then(serde_json::Value::as_str)
            .context("missing failure site kind")?
        {
            "task" => QueryLifecycleFailureSite::Task {
                identity: task("identity")?,
                phase: match value.get("phase").and_then(serde_json::Value::as_str) {
                    Some("preparation") => TaskFailurePhase::Preparation,
                    Some("execution") => TaskFailurePhase::Execution,
                    _ => bail!("unknown observed Task failure phase"),
                },
            },
            "task-control" => QueryLifecycleFailureSite::TaskControl {
                identity: task("identity")?,
            },
            "operation" => {
                let participation = decode_participation_ref(
                    &pb::ParticipationRef::decode(bytes("participation")?.as_slice())?,
                    path,
                )?;
                let operation_id = novarocks_execution_contract::TaskOperationId::try_from_bytes(
                    bytes("operation_id")?
                        .try_into()
                        .map_err(|_| anyhow::anyhow!("observed operation id must be 16 bytes"))?,
                )?;
                let kind = value
                    .get("operation_kind")
                    .and_then(serde_json::Value::as_str)
                    .context("missing observed operation kind")?;
                use novarocks_execution_contract::operation::OperationKind as K;
                ensure!(
                    [
                        K::AcquireParticipationAdmissionTicket,
                        K::CreateTask,
                        K::UpdateTask,
                        K::UpdateParticipation,
                        K::CancelTask,
                        K::AbortParticipation,
                        K::QuiesceParticipation,
                        K::ReleaseParticipation,
                        K::FetchTaskDynamicFilters,
                        K::GetFinalTaskInfo
                    ]
                    .iter()
                    .any(|k| k.as_str() == kind),
                    "unknown observed operation kind"
                );
                QueryLifecycleFailureSite::Operation {
                    participation,
                    operation_id,
                    kind: kind.to_owned(),
                }
            }
            "root-read" => QueryLifecycleFailureSite::RootRead {
                root: task("root")?,
            },
            "backend" => QueryLifecycleFailureSite::Backend {
                process: value
                    .get("process")
                    .and_then(serde_json::Value::as_str)
                    .context("missing observed backend")?
                    .parse()?,
            },
            "coordinator" => QueryLifecycleFailureSite::Coordinator,
            _ => bail!("unknown observed failure site"),
        },
    )
}

/// Exact statement attempt selected by a synchronized scenario fault binding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueryLifecycleAttemptTarget {
    pub process_namespace: u64,
    pub local_sequence: u64,
    pub attempt_id: u64,
}

/// A runner arm scoped to one external target and the exact submitted SQL bytes.
/// Its identity is bound by the real statement and attempt owners in the FE.
#[derive(Debug, Clone)]
pub struct QueryLifecycleStatementObservation {
    token: String,
    target: StatementObservationTarget,
}

/// One observer-only nomination, reserved before the original role launches.
/// Runtime SQL binds its actual POST; this owner grants no Native fault action.
#[must_use = "Consume the original finite observer for its one actual submission"]
pub struct StatementObservationOnly {
    run_token: String,
    deadline: Instant,
}
impl StatementObservationOnly {
    pub fn reserve(
        plan: &ClusterTestSessionPlan,
    ) -> Result<(Self, novarocks_failpoint::session::DomainGrant)> {
        let owner = Self {
            run_token: plan.fresh_domain_secret()?,
            deadline: plan.deadline(),
        };
        let grant = novarocks_failpoint::session::DomainGrant {
            domain: "statement-observation".into(),
            grant_id: "finite-statement-observer".into(),
            parameters: serde_json::json!({
                "action":"observe", "bearer_secret":plan.fresh_domain_secret()?,
            }),
        };
        Ok((owner, grant))
    }

    /// Consume even a refused nomination; the caller cancels the same pending
    /// query on failure. This never starts its first GET or drains its journal.
    pub fn arm(
        self,
        handle: &mut dyn TestClusterOwner,
        client_query_id: &str,
        sql: &str,
        original_deadline: Instant,
    ) -> Result<QueryLifecycleStatementObservation> {
        ensure!(
            original_deadline == self.deadline && Instant::now() < self.deadline,
            "observer-only original deadline changed or expired"
        );
        ensure!(!sql.trim().is_empty(), "observer-only submission is empty");
        handle.arm_selected_statement_observation_for_client_query(
            &self.run_token,
            client_query_id,
            sql,
            self.deadline,
        )
    }
}

#[derive(Debug, Clone)]
enum StatementObservationTarget {
    ClientQuery(String),
}

impl StatementObservationTarget {
    fn matches_work_id(&self, parts: &[&str]) -> bool {
        match self {
            Self::ClientQuery(query) => parts[0] == "client-query" && parts[1] == query,
        }
    }
}

fn validate_client_query_target(query: &str) -> Result<()> {
    ensure!(
        query.len() == 27
            && query.bytes().enumerate().all(|(index, byte)| match index {
                8 | 15 | 21 => byte == b'_',
                22..=26 => byte.is_ascii_lowercase() || byte.is_ascii_digit(),
                _ => byte.is_ascii_digit(),
            }),
        "invalid client query id shape"
    );
    Ok(())
}

impl QueryLifecycleAttemptTarget {
    fn execution_id(self) -> String {
        format!(
            "{}:{}:{}",
            i64::from_ne_bytes(self.process_namespace.to_ne_bytes()),
            self.local_sequence,
            self.attempt_id
        )
    }
}

/// Runtime Filter telemetry availability for a completed query.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum RuntimeFilterTerminalRollup {
    Available {
        participants: Vec<RuntimeFilterParticipantTerminalTelemetry>,
        totals: RuntimeFilterTerminalTotalsTelemetry,
    },
    Unavailable {
        reason: RuntimeFilterTerminalRollupUnavailable,
    },
}

/// A query-level reason that terminal Runtime Filter facts are unavailable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterTerminalRollupUnavailable {
    TerminalOutcomesIncomplete,
}

/// One participant identity prefixes every detail in its terminal telemetry.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct RuntimeFilterTerminalParticipant {
    pub process_id: String,
}

/// One participant's complete Runtime Filter terminal telemetry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterParticipantTerminalTelemetry {
    pub participant: RuntimeFilterTerminalParticipant,
    pub telemetry: RuntimeFilterParticipantTerminalTelemetryValue,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RuntimeFilterParticipantTerminalTelemetryValue {
    Available(RuntimeFilterParticipantTerminalDetails),
    Unavailable(RuntimeFilterTerminalUnavailable),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterTerminalUnavailable {
    pub stage: String,
    pub code: String,
}

/// The four owner-local detail sections retained for one participant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterParticipantTerminalDetails {
    pub channels: Vec<RuntimeFilterChannelTerminalDetail>,
    pub producer_streams: Vec<RuntimeFilterProducerStreamTerminalDetail>,
    pub transport_routes: Vec<RuntimeFilterTransportRouteTerminalDetail>,
    pub consumers: Vec<RuntimeFilterConsumerTerminalDetail>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterChannelTerminalDetail {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub install_state: RuntimeFilterChannelInstallState,
    pub terminal_state: RuntimeFilterChannelTerminalState,
    pub latest_published_logical_version: Option<u64>,
    pub published_count: u64,
    pub completed_count: u64,
    pub unavailable_count: u64,
    pub cancelled_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterChannelInstallState {
    Installed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterChannelTerminalState {
    Open,
    Completed,
    Unavailable,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterProducerStreamTerminalDetail {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub producer_task_key: Option<RuntimeFilterUniqueId>,
    pub partition_id: u32,
    pub latest_accepted_sequence: Option<u64>,
    pub accepted_count: u64,
    pub duplicate_count: u64,
    pub stale_count: u64,
    pub conflict_count: u64,
    pub resource_limit_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterTransportRouteTerminalDetail {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub route_edge_id: u64,
    pub sent_count: u64,
    pub sent_bytes: u64,
    pub retried_count: u64,
    pub retried_bytes: u64,
    pub acked_count: u64,
    pub acked_bytes: u64,
    pub fail_open_count: u64,
    pub fail_open_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterConsumerTerminalDetail {
    pub channel_binding_id: u32,
    pub channel_id: u32,
    pub consumer_binding_id: u32,
    pub task_key: Option<RuntimeFilterUniqueId>,
    pub latest_delivered_logical_version: Option<u64>,
    pub latest_applied_logical_version: Option<u64>,
    pub subscription_terminal: RuntimeFilterSubscriptionTerminal,
    pub row_evaluations: u64,
    pub input_rows: u64,
    pub output_rows: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterSubscriptionTerminal {
    Pending,
    Acquired,
    TimedOut,
    Unavailable,
    Unsupported,
    Cancelled,
    Completed,
    CompletedWithoutArtifact,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeFilterUniqueId {
    pub high: i64,
    pub low: i64,
}

/// Checked totals from the FE read model. A caller must explicitly match
/// `Unavailable`; a partial sum is never exposed as a query total.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum RuntimeFilterTerminalTotalsTelemetry {
    Available(RuntimeFilterTerminalTotals),
    Unavailable(RuntimeFilterTerminalTotalsUnavailable),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RuntimeFilterTerminalTotalsUnavailable {
    ParticipantTelemetryUnavailable,
    CounterOverflow,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuntimeFilterTerminalTotals {
    pub channels: RuntimeFilterChannelTotals,
    pub producer_streams: RuntimeFilterProducerStreamTotals,
    pub transport_routes: RuntimeFilterTransportRouteTotals,
    pub consumers: RuntimeFilterConsumerTotals,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeFilterChannelTotals {
    pub count: u64,
    pub published_count: u64,
    pub completed_count: u64,
    pub unavailable_count: u64,
    pub cancelled_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeFilterProducerStreamTotals {
    pub count: u64,
    pub accepted_count: u64,
    pub duplicate_count: u64,
    pub stale_count: u64,
    pub conflict_count: u64,
    pub resource_limit_count: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeFilterTransportRouteTotals {
    pub count: u64,
    pub sent_count: u64,
    pub sent_bytes: u64,
    pub retried_count: u64,
    pub retried_bytes: u64,
    pub acked_count: u64,
    pub acked_bytes: u64,
    pub fail_open_count: u64,
    pub fail_open_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeFilterConsumerTotals {
    pub count: u64,
    pub row_evaluations: u64,
    pub input_rows: u64,
    pub output_rows: u64,
}

fn decode_runtime_filter_terminal_rollup(
    wire: RuntimeFilterTerminalRollupWire,
) -> Result<RuntimeFilterTerminalRollup> {
    match wire {
        RuntimeFilterTerminalRollupWire::Available {
            participants,
            totals,
        } => Ok(RuntimeFilterTerminalRollup::Available {
            participants: participants
                .into_iter()
                .map(decode_runtime_filter_participant)
                .collect::<Result<Vec<_>>>()?,
            totals: decode_runtime_filter_totals(totals)?,
        }),
        RuntimeFilterTerminalRollupWire::Unavailable { reason } => {
            let reason = match reason.as_str() {
                "terminal-outcomes-incomplete" => {
                    RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete
                }
                _ => bail!("unknown runtime-filter rollup unavailable reason {reason:?}"),
            };
            Ok(RuntimeFilterTerminalRollup::Unavailable { reason })
        }
    }
}

fn decode_runtime_filter_participant(
    wire: RuntimeFilterParticipantTerminalWire,
) -> Result<RuntimeFilterParticipantTerminalTelemetry> {
    let participant = RuntimeFilterTerminalParticipant {
        process_id: wire.participant.process_id,
    };
    let telemetry = match wire.telemetry {
        RuntimeFilterParticipantTelemetryWire::Available {
            channels,
            producer_streams,
            transport_routes,
            consumers,
        } => RuntimeFilterParticipantTerminalTelemetryValue::Available(
            RuntimeFilterParticipantTerminalDetails {
                channels: channels
                    .into_iter()
                    .map(decode_runtime_filter_channel)
                    .collect::<Result<Vec<_>>>()?,
                producer_streams: producer_streams
                    .into_iter()
                    .map(|stream| {
                        Ok(RuntimeFilterProducerStreamTerminalDetail {
                            channel_binding_id: stream.channel_binding_id,
                            channel_id: stream.channel_id,
                            producer_task_key: stream
                                .producer_task_key
                                .map(runtime_filter_unique_id)
                                .transpose()?,
                            partition_id: stream.partition_id,
                            latest_accepted_sequence: stream.latest_accepted_sequence,
                            accepted_count: stream.accepted_count,
                            duplicate_count: stream.duplicate_count,
                            stale_count: stream.stale_count,
                            conflict_count: stream.conflict_count,
                            resource_limit_count: stream.resource_limit_count,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?,
                transport_routes: transport_routes
                    .into_iter()
                    .map(|route| RuntimeFilterTransportRouteTerminalDetail {
                        channel_binding_id: route.channel_binding_id,
                        channel_id: route.channel_id,
                        route_edge_id: route.route_edge_id,
                        sent_count: route.sent_count,
                        sent_bytes: route.sent_bytes,
                        retried_count: route.retried_count,
                        retried_bytes: route.retried_bytes,
                        acked_count: route.acked_count,
                        acked_bytes: route.acked_bytes,
                        fail_open_count: route.fail_open_count,
                        fail_open_bytes: route.fail_open_bytes,
                    })
                    .collect(),
                consumers: consumers
                    .into_iter()
                    .map(decode_runtime_filter_consumer)
                    .collect::<Result<Vec<_>>>()?,
            },
        ),
        RuntimeFilterParticipantTelemetryWire::Unavailable { stage, code } => {
            RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(
                RuntimeFilterTerminalUnavailable { stage, code },
            )
        }
    };
    Ok(RuntimeFilterParticipantTerminalTelemetry {
        participant,
        telemetry,
    })
}

fn decode_runtime_filter_channel(
    wire: RuntimeFilterChannelWire,
) -> Result<RuntimeFilterChannelTerminalDetail> {
    Ok(RuntimeFilterChannelTerminalDetail {
        channel_binding_id: wire.channel_binding_id,
        channel_id: wire.channel_id,
        install_state: match wire.install_state.as_str() {
            "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_INSTALL_STATE_V1_INSTALLED" => {
                RuntimeFilterChannelInstallState::Installed
            }
            _ => bail!(
                "unknown runtime-filter channel install state {:?}",
                wire.install_state
            ),
        },
        terminal_state: match wire.terminal_state.as_str() {
            "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_OPEN" => {
                RuntimeFilterChannelTerminalState::Open
            }
            "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_COMPLETED" => {
                RuntimeFilterChannelTerminalState::Completed
            }
            "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_UNAVAILABLE" => {
                RuntimeFilterChannelTerminalState::Unavailable
            }
            "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_CANCELLED" => {
                RuntimeFilterChannelTerminalState::Cancelled
            }
            _ => bail!(
                "unknown runtime-filter channel terminal state {:?}",
                wire.terminal_state
            ),
        },
        latest_published_logical_version: wire.latest_published_logical_version,
        published_count: wire.published_count,
        completed_count: wire.completed_count,
        unavailable_count: wire.unavailable_count,
        cancelled_count: wire.cancelled_count,
    })
}

fn decode_runtime_filter_consumer(
    wire: RuntimeFilterConsumerWire,
) -> Result<RuntimeFilterConsumerTerminalDetail> {
    let subscription_terminal = match wire.subscription_terminal.as_str() {
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_PENDING" => {
            RuntimeFilterSubscriptionTerminal::Pending
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_ACQUIRED" => {
            RuntimeFilterSubscriptionTerminal::Acquired
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_TIMED_OUT" => {
            RuntimeFilterSubscriptionTerminal::TimedOut
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_UNAVAILABLE" => {
            RuntimeFilterSubscriptionTerminal::Unavailable
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_UNSUPPORTED" => {
            RuntimeFilterSubscriptionTerminal::Unsupported
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_CANCELLED" => {
            RuntimeFilterSubscriptionTerminal::Cancelled
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_COMPLETED" => {
            RuntimeFilterSubscriptionTerminal::Completed
        }
        "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_COMPLETED_WITHOUT_ARTIFACT" => {
            RuntimeFilterSubscriptionTerminal::CompletedWithoutArtifact
        }
        _ => bail!(
            "unknown runtime-filter subscription terminal state {:?}",
            wire.subscription_terminal
        ),
    };
    Ok(RuntimeFilterConsumerTerminalDetail {
        channel_binding_id: wire.channel_binding_id,
        channel_id: wire.channel_id,
        consumer_binding_id: wire.consumer_binding_id,
        task_key: wire.task_key.map(runtime_filter_unique_id).transpose()?,
        latest_delivered_logical_version: wire.latest_delivered_logical_version,
        latest_applied_logical_version: wire.latest_applied_logical_version,
        subscription_terminal,
        row_evaluations: wire.row_evaluations,
        input_rows: wire.input_rows,
        output_rows: wire.output_rows,
    })
}

fn runtime_filter_unique_id(wire: RuntimeFilterUniqueIdWire) -> Result<RuntimeFilterUniqueId> {
    Ok(RuntimeFilterUniqueId {
        high: wire.high,
        low: wire.low,
    })
}

fn decode_runtime_filter_totals(
    wire: RuntimeFilterTerminalTotalsWire,
) -> Result<RuntimeFilterTerminalTotalsTelemetry> {
    match wire {
        RuntimeFilterTerminalTotalsWire::Available {
            channels,
            producer_streams,
            transport_routes,
            consumers,
        } => Ok(RuntimeFilterTerminalTotalsTelemetry::Available(
            RuntimeFilterTerminalTotals {
                channels: RuntimeFilterChannelTotals {
                    count: channels.count,
                    published_count: channels.published_count,
                    completed_count: channels.completed_count,
                    unavailable_count: channels.unavailable_count,
                    cancelled_count: channels.cancelled_count,
                },
                producer_streams: RuntimeFilterProducerStreamTotals {
                    count: producer_streams.count,
                    accepted_count: producer_streams.accepted_count,
                    duplicate_count: producer_streams.duplicate_count,
                    stale_count: producer_streams.stale_count,
                    conflict_count: producer_streams.conflict_count,
                    resource_limit_count: producer_streams.resource_limit_count,
                },
                transport_routes: RuntimeFilterTransportRouteTotals {
                    count: transport_routes.count,
                    sent_count: transport_routes.sent_count,
                    sent_bytes: transport_routes.sent_bytes,
                    retried_count: transport_routes.retried_count,
                    retried_bytes: transport_routes.retried_bytes,
                    acked_count: transport_routes.acked_count,
                    acked_bytes: transport_routes.acked_bytes,
                    fail_open_count: transport_routes.fail_open_count,
                    fail_open_bytes: transport_routes.fail_open_bytes,
                },
                consumers: RuntimeFilterConsumerTotals {
                    count: consumers.count,
                    row_evaluations: consumers.row_evaluations,
                    input_rows: consumers.input_rows,
                    output_rows: consumers.output_rows,
                },
            },
        )),
        RuntimeFilterTerminalTotalsWire::Unavailable { reason } => {
            let reason = match reason.as_str() {
                "participant-telemetry-unavailable" => {
                    RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable
                }
                "counter-overflow" => RuntimeFilterTerminalTotalsUnavailable::CounterOverflow,
                _ => bail!("unknown runtime-filter totals unavailable reason {reason:?}"),
            };
            Ok(RuntimeFilterTerminalTotalsTelemetry::Unavailable(reason))
        }
    }
}

impl QueryLifecyclePhase {
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "staging" => Some(Self::Staging),
            "staged" => Some(Self::Staged),
            "starting" => Some(Self::Starting),
            "running" => Some(Self::Running),
            "terminal-retained" => Some(Self::TerminalRetained),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Staging => "staging",
            Self::Staged => "staged",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::TerminalRetained => "terminal-retained",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendTopologyRow {
    pub process_id: String,
    pub grpc_port: u16,
    pub state: String,
    pub alive: bool,
    pub scheduled_fragments: u64,
    pub build_identity: String,
    pub native_compatibility_id: String,
    pub status_detail: String,
}

impl BackendTopologyRow {
    pub fn is_eligible_live(&self) -> bool {
        self.state == "Live"
            && self.alive
            && !self.build_identity.is_empty()
            && !self.native_compatibility_id.is_empty()
            && self.status_detail.is_empty()
    }
}

#[derive(serde::Deserialize)]
struct FrontendBackendTopologyWire {
    schema_version: u8,
    backends: Vec<FrontendBackendRowWire>,
}

#[derive(serde::Deserialize)]
struct FrontendBackendRowWire {
    process_id: String,
    endpoint: String,
    eligible: bool,
    scheduled_fragments: u64,
    build_identity: String,
    native_compatibility_id: String,
    diagnostic_status: String,
    status_detail: String,
}

fn decode_frontend_backend_topology(
    wire: FrontendBackendTopologyWire,
) -> Result<Vec<BackendTopologyRow>> {
    ensure!(
        wire.schema_version == 1,
        "unsupported frontend backend topology schema"
    );
    wire.backends
        .into_iter()
        .map(|row| {
            let (_, port) = row
                .endpoint
                .rsplit_once(':')
                .context("frontend backend endpoint must contain a port")?;
            let grpc_port = port
                .parse::<u16>()
                .context("parse frontend backend endpoint port")?;
            Ok(BackendTopologyRow {
                process_id: row.process_id,
                grpc_port,
                state: row.diagnostic_status,
                alive: row.eligible,
                scheduled_fragments: row.scheduled_fragments,
                build_identity: row.build_identity,
                native_compatibility_id: row.native_compatibility_id,
                status_detail: row.status_detail,
            })
        })
        .collect()
}

fn query_frontend_backend_topology(
    host: &str,
    http_port: u16,
    io_timeout: Duration,
) -> Result<Vec<BackendTopologyRow>> {
    let response = reqwest::blocking::Client::builder()
        .timeout(io_timeout)
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .context("build frontend backend topology client")?
        .get(format!("http://{host}:{http_port}/v1/frontend/backends"))
        .header("X-Trino-User", "novarocks-test")
        .send()
        .context("read frontend backend topology projection")?;
    ensure!(
        response.status().is_success(),
        "frontend backend topology returned HTTP {}",
        response.status()
    );
    let wire = response
        .json()
        .context("decode frontend backend topology projection")?;
    decode_frontend_backend_topology(wire)
}

const BACKEND_TOPOLOGY_TIMEOUT_CAP: Duration = Duration::from_secs(120);
const TOPOLOGY_IO_TIMEOUT_CAP: Duration = Duration::from_secs(2);
const TOPOLOGY_IO_TIMEOUT_MIN: Duration = Duration::from_millis(1);
const RESOURCE_CONVERGENCE_POLL_INTERVAL: Duration = Duration::from_millis(100);
const LIFECYCLE_CONVERGENCE_POLL_INTERVAL: Duration = Duration::from_millis(25);
const QUERY_EXECUTION_RESOURCE_METRIC: &str = "novarocks_backend_query_execution_resources";
const TASK_EXECUTION_TASKS_CREATED_METRIC: &str =
    "novarocks_backend_task_execution_tasks_created_total";
const SCAN_STREAM_PENDING_METRIC: &str = "novarocks_scan_stream_pending_total";
const DML_PUBLICATION_TERMINAL_METRIC: &str = "novarocks_dml_publication_terminal_total";

const HEAVY_QUERY_EXECUTION_RESOURCES: [&str; 3] = [
    "native_query_contexts_active",
    "native_query_active_tasks",
    "catalog_query_pins",
];

const QUERY_EXECUTION_RESOURCE_CATALOG_HANDLE_LEASE: &str = "catalog_handle_pins";

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct BackendResourceSnapshot {
    pub index: usize,
    pub process_running: bool,
    pub resources: BTreeMap<String, f64>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct QueryExecutionResourceSnapshot {
    pub fe_running: bool,
    pub backends: Vec<BackendResourceSnapshot>,
}

impl QueryExecutionResourceSnapshot {
    fn convergence_failure(&self, baseline: &Self) -> Option<String> {
        if self.backends.len() != baseline.backends.len() {
            return Some(format!(
                "backend cardinality changed: before={} current={}",
                baseline.backends.len(),
                self.backends.len()
            ));
        }
        let mut deltas = Vec::new();
        for (before, current) in baseline.backends.iter().zip(&self.backends) {
            if before.index != current.index {
                return Some(format!(
                    "backend ordering changed: before BE[{}] current BE[{}]",
                    before.index, current.index
                ));
            }
            if !current.process_running {
                // A killed BE that has not restarted proves heavy-resource release by
                // process exit; do not misclassify that as a metrics scrape failure.
                continue;
            }
            for (resource, before_value) in &before.resources {
                let current_value = current.resources.get(resource).copied().unwrap_or(f64::NAN);
                // The baseline can overlap a preceding healthy query's asynchronous
                // cleanup. A faulted query must not grow any heavy resource above that
                // baseline, but it is valid for the preceding query to finish releasing
                // resources while this query runs.
                if !current_value.is_finite() || current_value > *before_value {
                    deltas.push(format!(
                        "BE[{}] {resource}: before={before_value} current={current_value} delta={}",
                        current.index,
                        current_value - before_value
                    ));
                }
            }
        }
        (!deltas.is_empty()).then(|| deltas.join("; "))
    }
}

fn bounded_backend_topology_timeout(requested: Duration) -> Duration {
    requested.min(BACKEND_TOPOLOGY_TIMEOUT_CAP)
}

fn backend_topology_deadline(now: Instant, requested: Duration) -> Instant {
    now.checked_add(bounded_backend_topology_timeout(requested))
        .unwrap_or(now)
}

fn topology_io_timeout(remaining: Duration) -> Duration {
    remaining
        .min(TOPOLOGY_IO_TIMEOUT_CAP)
        .max(TOPOLOGY_IO_TIMEOUT_MIN)
}

fn remaining_until(deadline: Instant, operation: &str) -> Result<Duration> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        bail!("30s query lifecycle fault deadline expired before {operation}");
    }
    Ok(remaining)
}

fn validate_live_backend_topology(
    expected_ports: &[u16],
    expected_eligible_backend_count: usize,
    rows: &[BackendTopologyRow],
) -> Result<()> {
    let expected = expected_eligible_backend_count;
    let live_rows = rows
        .iter()
        .filter(|row| row.is_eligible_live())
        .collect::<Vec<_>>();
    let live = live_rows.len();
    let compatibility_ids = live_rows
        .iter()
        .map(|row| row.native_compatibility_id.as_str())
        .collect::<BTreeSet<_>>();
    let mut configured_ports = expected_ports.to_vec();
    configured_ports.sort_unstable();
    let mut observed_ports = live_rows
        .iter()
        .map(|row| row.grpc_port)
        .collect::<Vec<_>>();
    observed_ports.sort_unstable();
    if live == expected
        && (expected != expected_ports.len() || observed_ports == configured_ports)
        && (expected == 0 || compatibility_ids.len() == 1)
    {
        return Ok(());
    }

    let observed = rows
        .iter()
        .map(|row| {
            format!(
                "{}:{}:{}:{}:{}:{}",
                row.grpc_port,
                row.state,
                row.alive,
                row.build_identity,
                row.native_compatibility_id,
                row.status_detail
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    bail!(
        "frontend backend topology is not ready: registered={} expected={}; live={} expected={}; compatibility_ids={compatibility_ids:?}; configured_ports={configured_ports:?} observed_ports={observed_ports:?}; rows=[{}]",
        rows.len(),
        expected,
        live,
        expected,
        observed
    )
}

fn wait_for_live_backend_topology_with<Q, S, H>(
    expected_ports: &[u16],
    expected_eligible_backend_count: usize,
    timeout: Duration,
    mut process_health: H,
    mut query: Q,
    mut sleep: S,
) -> Result<Vec<BackendTopologyRow>>
where
    Q: FnMut(Duration) -> Result<Vec<BackendTopologyRow>>,
    S: FnMut(Duration),
    H: FnMut() -> Result<String>,
{
    let expected = expected_ports.len();
    let deadline = backend_topology_deadline(Instant::now(), timeout);
    loop {
        process_health()
            .context("cross-process FE/BE exited before frontend backend topology became ready")?;
        let remaining = deadline.saturating_duration_since(Instant::now());
        let io_timeout = topology_io_timeout(remaining);
        let last_observation = match query(io_timeout) {
            Ok(rows) => match validate_live_backend_topology(
                expected_ports,
                expected_eligible_backend_count,
                &rows,
            ) {
                Ok(()) => return Ok(rows),
                Err(error) => error.to_string(),
            },
            Err(error) => format!("frontend backend topology query failed: {error:#}"),
        };

        if Instant::now() >= deadline {
            let process_diagnostics = process_health().context(
                "cross-process FE/BE exited during the bounded frontend backend topology query",
            )?;
            bail!(
                "timed out waiting for frontend backend topology {expected}/{expected} Live; last_observation={last_observation}; {}",
                process_diagnostics
            );
        }
        sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(100)),
        );
    }
}

struct LiveBackendTopologyWait<'a> {
    runtime: &'a CrossProcessRuntime,
    expected_ports: &'a [u16],
    expected_eligible_backend_count: usize,
    fe_config_path: &'a Path,
    be_config_paths: &'a [PathBuf],
    timeout: Duration,
}

fn wait_for_live_backend_topology(
    wait: LiveBackendTopologyWait<'_>,
    fe_process: &mut ManagedProcess,
    be_processes: &mut [ManagedProcess],
) -> Result<()> {
    let expected = wait.expected_eligible_backend_count;
    let allow_drained_backend_exit = expected < wait.expected_ports.len();
    let host = "127.0.0.1";
    let port = wait.runtime.fe_http_port;
    let rows = wait_for_live_backend_topology_with(
        wait.expected_ports,
        wait.expected_eligible_backend_count,
        wait.timeout,
        || {
            process_runtime_diagnostics_with_drained_backends(
                fe_process,
                be_processes,
                wait.fe_config_path,
                wait.be_config_paths,
                wait.runtime,
                allow_drained_backend_exit,
            )
        },
        |io_timeout| query_frontend_backend_topology(host, port, io_timeout),
        thread::sleep,
    )?;
    let diagnostics = process_runtime_diagnostics_with_drained_backends(
        fe_process,
        be_processes,
        wait.fe_config_path,
        wait.be_config_paths,
        wait.runtime,
        allow_drained_backend_exit,
    )?;
    let build_identities = rows
        .iter()
        .map(|row| row.build_identity.as_str())
        .collect::<BTreeSet<_>>();
    let native_compatibility_ids = rows
        .iter()
        .map(|row| row.native_compatibility_id.as_str())
        .collect::<BTreeSet<_>>();
    let status_details = rows
        .iter()
        .map(|row| row.status_detail.as_str())
        .collect::<BTreeSet<_>>();
    println!(
        "cross-process topology barrier PASS: frontend backend topology {}/{} Live; build_identities={build_identities:?}; native_compatibility_ids={native_compatibility_ids:?}; status_details={status_details:?}; {}",
        rows.len(),
        expected,
        diagnostics
    );
    Ok(())
}

fn scrape_prometheus_metrics(port: u16) -> Result<String> {
    let address = format!("127.0.0.1:{port}");
    let mut stream = TcpStream::connect_timeout(
        &address
            .parse()
            .with_context(|| format!("parse metrics address {address}"))?,
        TOPOLOGY_IO_TIMEOUT_CAP,
    )
    .with_context(|| format!("connect metrics endpoint {address}"))?;
    stream
        .set_read_timeout(Some(TOPOLOGY_IO_TIMEOUT_CAP))
        .context("set metrics read timeout")?;
    stream
        .set_write_timeout(Some(TOPOLOGY_IO_TIMEOUT_CAP))
        .context("set metrics write timeout")?;
    stream
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: text/plain; version=0.0.4\r\nX-Trino-User: novarocks-test\r\nConnection: close\r\n\r\n")
        .context("request /metrics")?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .context("read /metrics response")?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .context("malformed /metrics HTTP response")?;
    if !headers.starts_with("HTTP/1.1 200") && !headers.starts_with("HTTP/1.0 200") {
        bail!(
            "/metrics returned non-success status: {}",
            headers.lines().next().unwrap_or("<missing status>")
        );
    }
    Ok(body.to_string())
}

fn get_frontend_management(
    port: u16,
    path: &str,
    timeout: Duration,
) -> Result<FrontendManagementResponse> {
    if !path.starts_with('/') || path.contains('\r') || path.contains('\n') {
        bail!("invalid frontend management path {path:?}");
    }
    let address = format!("127.0.0.1:{port}");
    let socket = address
        .parse()
        .with_context(|| format!("parse frontend management address {address}"))?;
    let mut stream = TcpStream::connect_timeout(&socket, timeout)
        .with_context(|| format!("connect FE management endpoint {address}{path}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .context("set FE management read timeout")?;
    stream
        .set_write_timeout(Some(timeout))
        .context("set FE management write timeout")?;
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Trino-User: novarocks-test\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .with_context(|| format!("request FE management endpoint {path}"))?;
    let mut response = String::new();
    stream
        .read_to_string(&mut response)
        .with_context(|| format!("read FE management endpoint {path}"))?;
    let (headers, body) = response
        .split_once("\r\n\r\n")
        .context("malformed FE management HTTP response")?;
    let status = headers
        .split_whitespace()
        .nth(1)
        .context("missing FE management HTTP status")?
        .parse::<u16>()
        .context("parse FE management HTTP status")?;
    Ok(FrontendManagementResponse {
        status,
        body: body.to_string(),
    })
}

const FRONTEND_METRIC_FAMILIES: [&str; 10] = [
    "novarocks_task_scheduled_total",
    "novarocks_heartbeat_rtt_seconds",
    "novarocks_backend_registry_entries",
    "novarocks_backend_announce_lease_valid",
    "novarocks_backend_identity_verified",
    "novarocks_backend_reported_state",
    "novarocks_backend_compatibility",
    "novarocks_backend_endpoint_ownership",
    "novarocks_backend_eligible",
    "novarocks_backend_topology_revision",
];

const BACKEND_METRIC_FAMILIES: [&str; 2] = [
    "novarocks_backend_query_execution_resources",
    "novarocks_backend_task_execution_tasks_created_total",
];

fn assert_contains_metric_families(body: &str, families: &[&str], endpoint: &str) -> Result<()> {
    for family in families {
        if !body.contains(family) {
            bail!("{endpoint} is missing required metric family {family}");
        }
    }
    Ok(())
}

fn assert_excludes_metric_families(body: &str, families: &[&str], endpoint: &str) -> Result<()> {
    for family in families {
        if body.contains(family) {
            bail!("{endpoint} unexpectedly exposes foreign metric family {family}");
        }
    }
    Ok(())
}

/// The harness owns the production-shaped role boundary: every 1FE+NBE start
/// must prove the process metrics listener did not leak the other role's
/// registered metric families before a query is admitted.
fn assert_role_scoped_metrics(
    runtime: &CrossProcessRuntime,
    deadline: Option<Instant>,
) -> Result<()> {
    let scrape = |port| -> Result<String> {
        match deadline {
            None => scrape_prometheus_metrics(port),
            Some(deadline) => {
                let timeout = remaining_until(deadline, "original role metrics deadline")?
                    .min(TOPOLOGY_IO_TIMEOUT_CAP);
                Ok(reqwest::blocking::Client::new()
                    .get(format!("http://127.0.0.1:{port}/metrics"))
                    .header("Accept", "text/plain; version=0.0.4")
                    .header("X-Trino-User", "novarocks-test")
                    .timeout(timeout)
                    .send()?
                    .error_for_status()?
                    .text()?)
            }
        }
    };
    let frontend = scrape(runtime.fe_http_port).context("scrape cross-process FE /metrics")?;
    assert_contains_metric_families(
        &frontend,
        &FRONTEND_METRIC_FAMILIES,
        "cross-process FE /metrics",
    )?;
    assert_excludes_metric_families(
        &frontend,
        &BACKEND_METRIC_FAMILIES,
        "cross-process FE /metrics",
    )?;

    for (index, be) in runtime.be.iter().enumerate() {
        let backend = scrape(be.http)
            .with_context(|| format!("scrape cross-process BE[{index}] /metrics"))?;
        let endpoint = format!("cross-process BE[{index}] /metrics");
        assert_contains_metric_families(&backend, &BACKEND_METRIC_FAMILIES, &endpoint)?;
        assert_excludes_metric_families(&backend, &FRONTEND_METRIC_FAMILIES, &endpoint)?;
    }
    println!(
        "cross-process role-scoped metrics barrier PASS: FE={} BE={}",
        runtime.fe_http_port,
        runtime.be.len()
    );
    Ok(())
}

/// Read the single sample of `metric` whose label set contains every requested
/// pair. Unlike [`prometheus_labeled_gauge`] this matches on more than one
/// label, which a four-label counter such as the DML publication terminal
/// family needs in order to name exactly one sample.
fn prometheus_labeled_sample(body: &str, metric: &str, labels: &[(&str, &str)]) -> Result<f64> {
    let rendered = labels
        .iter()
        .map(|(name, value)| format!("{name}=\"{value}\""))
        .collect::<Vec<_>>();
    let mut values = body
        .lines()
        .filter(|line| line.starts_with(metric))
        .filter(|line| rendered.iter().all(|label| line.contains(label.as_str())))
        .filter_map(|line| line.split_whitespace().nth(1))
        .map(|value| value.parse::<f64>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parse {metric} labels {rendered:?}"))?;
    match values.len() {
        1 => Ok(values.remove(0)),
        0 => bail!("missing required {metric} sample with labels {rendered:?}"),
        count => bail!("ambiguous {metric} sample with labels {rendered:?}: {count} samples"),
    }
}

fn prometheus_labeled_gauge(
    body: &str,
    metric: &str,
    label_name: &str,
    label_value: &str,
) -> Result<f64> {
    let label = format!("{label_name}=\"{label_value}\"");
    let mut values = body
        .lines()
        .filter(|line| line.starts_with(metric))
        .filter(|line| line.contains(&label))
        .filter_map(|line| line.split_whitespace().nth(1))
        .map(|value| value.parse::<f64>())
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parse {metric} label {label}"))?;
    match values.len() {
        1 => Ok(values.remove(0)),
        0 => bail!("missing required {metric}{{{label}}} gauge in BE /metrics"),
        count => bail!("ambiguous {metric}{{{label}}} gauge in BE /metrics: {count} samples"),
    }
}

fn await_query_lifecycle_structured_snapshot_after<F>(
    before_execution_id: Option<&str>,
    deadline: Instant,
    mut snapshot: F,
) -> Result<QueryLifecycleStructuredSnapshot>
where
    F: FnMut() -> Result<Option<QueryLifecycleStructuredSnapshot>>,
{
    let mut latest_execution_id = None;
    let mut latest_error = None;
    loop {
        match snapshot() {
            Ok(Some(candidate)) => {
                let execution_id = candidate.execution_id.as_deref();
                latest_execution_id = candidate.execution_id.clone();
                if execution_id.is_some() && execution_id != before_execution_id {
                    return Ok(candidate);
                }
            }
            Ok(None) => {}
            Err(error) => latest_error = Some(format!("{error:#}")),
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out waiting for a query lifecycle snapshot newer than {before_execution_id:?}; latest_execution_id={latest_execution_id:?}; latest_error={latest_error:?}"
            );
        }
        thread::sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(LIFECYCLE_CONVERGENCE_POLL_INTERVAL),
        );
    }
}

fn await_query_lifecycle_structured_snapshot_for_attempt<F>(
    target: QueryLifecycleAttemptTarget,
    before_execution_id: Option<&str>,
    deadline: Instant,
    mut snapshot: F,
) -> Result<QueryLifecycleStructuredSnapshot>
where
    F: FnMut() -> Result<Option<QueryLifecycleStructuredSnapshot>>,
{
    ensure!(
        target.local_sequence > 0 && target.attempt_id > 0,
        "invalid exact lifecycle target: {target:?}"
    );
    let expected_execution_id = target.execution_id();
    let mut latest_candidate = None;
    let mut latest_error = None;
    loop {
        match snapshot() {
            Ok(Some(candidate)) => {
                let matches = candidate.execution_id.as_deref()
                    == Some(expected_execution_id.as_str())
                    && candidate.process_namespace == target.process_namespace
                    && candidate.local_sequence == target.local_sequence
                    && candidate.attempt_id == target.attempt_id;
                if matches {
                    return Ok(candidate);
                }
                latest_candidate = Some(candidate);
            }
            Ok(None) => {}
            Err(error) => latest_error = Some(format!("{error:#}")),
        }
        if Instant::now() >= deadline {
            bail!(
                "timed out waiting for exact lifecycle target={target:?} execution_id={expected_execution_id}; before={before_execution_id:?}; latest_candidate={latest_candidate:?}; latest_error={latest_error:?}"
            );
        }
        thread::sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(LIFECYCLE_CONVERGENCE_POLL_INTERVAL),
        );
    }
}

/// Detachable, immutable sources for a bounded failed-run diagnostic snapshot.
///
/// A server owner constructs this value while its lifecycle lock is held. The
/// expensive filesystem reads happen later through [`Self::capture`], after
/// that lock has been released.
pub struct ServerFailureLogSources {
    backend_count: usize,
    logs: Vec<ServerFailureLogSource>,
}

pub struct CapturedServerFailureLogs {
    pub backend_count: usize,
    pub logs: Vec<CapturedServerProcessLog>,
}

pub struct CapturedServerProcessLog {
    pub name: String,
    pub original_bytes: usize,
    pub contents: String,
}

enum FailureLogCurrentSource {
    Managed([ManagedProcessLogSource; 2]),
    Inline {
        original_bytes: usize,
        bytes: Vec<u8>,
    },
}

struct ServerFailureLogSource {
    name: String,
    history_bytes: usize,
    history_tail: Vec<u8>,
    current: FailureLogCurrentSource,
    redactions: Arc<[String]>,
}

impl ServerFailureLogSources {
    /// Constructs bounded in-memory sources for non-process test handles.
    pub fn from_inline(
        backend_count: usize,
        fe_log: String,
        be_logs: Vec<String>,
        max_tail_bytes: usize,
    ) -> Self {
        let redactions = Arc::<[String]>::from([]);
        let mut logs = Vec::with_capacity(backend_count + 1);
        logs.push(ServerFailureLogSource::inline(
            "fe.log".to_string(),
            fe_log,
            max_tail_bytes,
            Arc::clone(&redactions),
        ));
        logs.extend(be_logs.into_iter().enumerate().map(|(index, contents)| {
            ServerFailureLogSource::inline(
                format!("be-{index:03}.log"),
                contents,
                max_tail_bytes,
                Arc::clone(&redactions),
            )
        }));
        Self {
            backend_count,
            logs,
        }
    }

    pub fn capture(self, max_tail_bytes: usize) -> Result<CapturedServerFailureLogs> {
        let logs = self
            .logs
            .into_iter()
            .map(|source| source.capture(max_tail_bytes))
            .collect::<Result<Vec<_>>>()?;
        Ok(CapturedServerFailureLogs {
            backend_count: self.backend_count,
            logs,
        })
    }
}

impl ServerFailureLogSource {
    fn managed(
        name: String,
        history: &str,
        current: [ManagedProcessLogSource; 2],
        max_tail_bytes: usize,
        redactions: Arc<[String]>,
    ) -> Self {
        let capture_window_bytes = redaction_capture_window_bytes(max_tail_bytes, &redactions);
        Self {
            name,
            history_bytes: history.len(),
            history_tail: bounded_bytes_tail(history.as_bytes(), capture_window_bytes),
            current: FailureLogCurrentSource::Managed(current),
            redactions,
        }
    }

    fn inline(
        name: String,
        contents: String,
        max_tail_bytes: usize,
        redactions: Arc<[String]>,
    ) -> Self {
        let original_bytes = contents.len();
        let capture_window_bytes = redaction_capture_window_bytes(max_tail_bytes, &redactions);
        Self {
            name,
            history_bytes: 0,
            history_tail: Vec::new(),
            current: FailureLogCurrentSource::Inline {
                original_bytes,
                bytes: bounded_bytes_tail(contents.as_bytes(), capture_window_bytes),
            },
            redactions,
        }
    }

    #[cfg(test)]
    fn inline_bytes(
        name: String,
        bytes: Vec<u8>,
        max_tail_bytes: usize,
        redactions: Arc<[String]>,
    ) -> Self {
        let original_bytes = bytes.len();
        let capture_window_bytes = redaction_capture_window_bytes(max_tail_bytes, &redactions);
        Self {
            name,
            history_bytes: 0,
            history_tail: Vec::new(),
            current: FailureLogCurrentSource::Inline {
                original_bytes,
                bytes: bounded_bytes_tail(&bytes, capture_window_bytes),
            },
            redactions,
        }
    }

    fn capture(self, max_tail_bytes: usize) -> Result<CapturedServerProcessLog> {
        let capture_window_bytes = redaction_capture_window_bytes(max_tail_bytes, &self.redactions);
        let (current_bytes, current_tail) = match self.current {
            FailureLogCurrentSource::Managed([stdout, stderr]) => {
                let stdout = stdout.read_tail(capture_window_bytes)?;
                let stderr = stderr.read_tail(capture_window_bytes)?;
                let mut bytes = b"[stdout]\n".to_vec();
                bytes.extend_from_slice(&stdout.bytes);
                bytes.extend_from_slice(b"\n[stderr]\n");
                bytes.extend_from_slice(&stderr.bytes);
                (
                    stdout.original_bytes.saturating_add(stderr.original_bytes),
                    bytes,
                )
            }
            FailureLogCurrentSource::Inline {
                original_bytes,
                bytes,
            } => (original_bytes, bytes),
        };
        let mut combined = self.history_tail;
        combined.extend_from_slice(&current_tail);
        let mut redactions = self
            .redactions
            .iter()
            .filter(|secret| !secret.is_empty())
            .collect::<Vec<_>>();
        redactions.sort_by(|left, right| {
            right
                .len()
                .cmp(&left.len())
                .then_with(|| left.as_bytes().cmp(right.as_bytes()))
        });
        for secret in redactions {
            combined = replace_bytes(&combined, secret.as_bytes(), b"<redacted>");
        }
        Ok(CapturedServerProcessLog {
            name: self.name,
            original_bytes: self.history_bytes.saturating_add(current_bytes),
            contents: bounded_lossy_utf8_tail(&combined, max_tail_bytes),
        })
    }
}

fn redaction_capture_window_bytes(max_tail_bytes: usize, redactions: &[String]) -> usize {
    let longest_redaction_bytes = redactions.iter().map(String::len).max().unwrap_or(0);
    assert!(
        longest_redaction_bytes <= MAX_FAILURE_LOG_REDACTION_VALUE_BYTES,
        "failure-log redaction values must be validated before capture"
    );
    max_tail_bytes.saturating_add(longest_redaction_bytes.saturating_sub(1))
}

fn bounded_bytes_tail(contents: &[u8], max_bytes: usize) -> Vec<u8> {
    contents[contents.len().saturating_sub(max_bytes)..].to_vec()
}

fn replace_bytes(contents: &[u8], needle: &[u8], replacement: &[u8]) -> Vec<u8> {
    if needle.is_empty() {
        return contents.to_vec();
    }
    let mut replaced = Vec::with_capacity(contents.len());
    let mut cursor = 0;
    while let Some(relative) = contents[cursor..]
        .windows(needle.len())
        .position(|candidate| candidate == needle)
    {
        let start = cursor + relative;
        replaced.extend_from_slice(&contents[cursor..start]);
        replaced.extend_from_slice(replacement);
        cursor = start + needle.len();
    }
    replaced.extend_from_slice(&contents[cursor..]);
    replaced
}

fn bounded_lossy_utf8_tail(contents: &[u8], max_bytes: usize) -> String {
    let contents = String::from_utf8_lossy(contents);
    bounded_utf8_tail(&contents, max_bytes)
}

fn bounded_utf8_tail(contents: &str, max_bytes: usize) -> String {
    if contents.len() <= max_bytes {
        return contents.to_string();
    }
    let mut start = contents.len() - max_bytes;
    while !contents.is_char_boundary(start) {
        start += 1;
    }
    contents[start..].to_string()
}

/// The original test deployment owner. The cross-process implementation
/// shuts down its FE and BE processes on Drop.
pub trait TestClusterOwner: Send {
    fn actual_build_information_evidence(&self) -> Result<Option<serde_json::Value>> {
        Ok(None)
    }

    fn actual_role_launches(&self) -> Vec<process_resources::ProcessLaunchIdentity> {
        Vec::new()
    }

    fn role_launch_progress(
        &self,
        _role: RoleSlot,
        _reference: &test_sessions::RoleLaunchReference,
    ) -> Result<test_sessions::RoleLaunchProgress> {
        bail!("role launch progress requires the original cross-process test-session owner")
    }
    fn retire_unissued_role_launch(
        &mut self,
        _role: RoleSlot,
        _reference: &test_sessions::RoleLaunchReference,
    ) -> Result<()> {
        bail!("role launch retirement requires the original cross-process test-session owner")
    }

    /// Settle a skipped original intent without revoking any issued credential.
    fn retire_unissued_role_launch_if_reserved(
        &mut self,
        role: RoleSlot,
        reference: &test_sessions::RoleLaunchReference,
    ) -> Result<bool> {
        match self.role_launch_progress(role, reference)? {
            test_sessions::RoleLaunchProgress::Reserved => {
                self.retire_unissued_role_launch(role, reference)?;
                Ok(true)
            }
            test_sessions::RoleLaunchProgress::Issued
            | test_sessions::RoleLaunchProgress::RetiredUnissued => Ok(false),
        }
    }

    fn target_host(&self) -> Option<&str>;
    fn target_port(&self) -> Option<u16>;
    fn process_resource_identities(
        &self,
    ) -> Result<Option<process_resources::ClusterProcessIdentities>> {
        Ok(None)
    }
    fn supports_fault_injection(&self) -> bool {
        false
    }
    fn arm_cleanup_fault(&mut self, kind: &str) -> Result<()> {
        bail!("connector cleanup fault is unsupported by this server mode (kind={kind})")
    }
    fn clear_cleanup_faults(&mut self) -> Result<()> {
        Ok(())
    }
    fn supports_query_execution_resource_oracle(&self) -> bool {
        false
    }
    fn query_execution_resource_snapshot(
        &mut self,
    ) -> Result<Option<QueryExecutionResourceSnapshot>> {
        Ok(None)
    }
    fn query_execution_resource_diagnostics(&self) -> String {
        "resource diagnostics unavailable for this server mode".to_string()
    }
    fn await_query_execution_resource_convergence(
        &mut self,
        baseline: &QueryExecutionResourceSnapshot,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            let current = match self.query_execution_resource_snapshot() {
                Ok(Some(snapshot)) => snapshot,
                Ok(None) => {
                    let error = anyhow::anyhow!("query execution resource oracle is unavailable");
                    if Instant::now() >= deadline {
                        return Err(error.context(self.query_execution_resource_diagnostics()));
                    }
                    thread::sleep(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(RESOURCE_CONVERGENCE_POLL_INTERVAL),
                    );
                    continue;
                }
                Err(error) => {
                    if Instant::now() >= deadline {
                        return Err(error.context(self.query_execution_resource_diagnostics()));
                    }
                    thread::sleep(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(RESOURCE_CONVERGENCE_POLL_INTERVAL),
                    );
                    continue;
                }
            };
            if let Some(failure) = current.convergence_failure(baseline) {
                if Instant::now() < deadline {
                    thread::sleep(
                        deadline
                            .saturating_duration_since(Instant::now())
                            .min(RESOURCE_CONVERGENCE_POLL_INTERVAL),
                    );
                    continue;
                }
                bail!(
                    "query execution resources did not converge before deadline: {failure}; baseline={baseline:?}; current={current:?}; {}",
                    self.query_execution_resource_diagnostics()
                );
            }
            return Ok(());
        }
    }
    fn kill_be(&mut self, index: usize) -> Result<()> {
        bail!("BE kill is unsupported by this server mode (index={index})")
    }
    fn restart_be(&mut self, index: usize) -> Result<()> {
        bail!("BE restart is unsupported by this server mode (index={index})")
    }
    fn restart_be_until(&mut self, index: usize, _deadline: Instant) -> Result<()> {
        self.restart_be(index)
    }
    fn drain_be_until(&mut self, index: usize, _deadline: Instant) -> Result<()> {
        bail!("BE drain is unsupported by this server mode (index={index})")
    }
    fn kill_fe(&mut self) -> Result<()> {
        bail!("FE kill is unsupported by this server mode")
    }
    fn restart_fe(&mut self) -> Result<()> {
        bail!("FE restart is unsupported by this server mode")
    }
    fn restart_fe_until(&mut self, _deadline: Instant) -> Result<()> {
        self.restart_fe()
    }
    /// Invoke once only after the original FE and role session actually exit,
    /// before preparing or starting their successor. Unsupported owners reject.
    fn restart_fe_with_after_exit_hook(
        &mut self,
        _after_exit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        bail!("an after-exit restart hook requires the original cross-process owner")
    }
    fn backend_process_id(&self, index: usize) -> Result<novarocks_types::BackendProcessId> {
        bail!("backend process identity is unsupported by this server mode (index={index})")
    }
    fn fe_log_count(&self, needle: &str) -> Result<usize> {
        bail!("FE log counting is unsupported by this server mode (pattern={needle:?})")
    }
    fn fe_log_contents(&self) -> Result<String> {
        bail!("FE log reading is unsupported by this server mode")
    }
    fn clear_query_lifecycle_faults(&mut self) -> Result<()> {
        Ok(())
    }
    /// Returns query-scoped outcome/source/metric facts for a structured SQL
    /// assertion. `None` means the selected server mode does not expose the
    /// RFO-8R2 contract yet; the runner rejects an assertion rather than
    /// falling back to diagnostic text.
    fn query_lifecycle_structured_snapshot(
        &mut self,
    ) -> Result<Option<QueryLifecycleStructuredSnapshot>> {
        Ok(None)
    }
    fn arm_selected_statement_observation_for_client_query(
        &mut self,
        _run_token: &str,
        _client_query_id: &str,
        _sql: &str,
        _deadline: Instant,
    ) -> Result<QueryLifecycleStatementObservation> {
        bail!("selected client query observation is unsupported by this server mode")
    }
    fn arm_selected_query_lifecycle_fault(
        &mut self,
        _index: usize,
        _kind: &'static str,
        _run_token: &str,
    ) -> Result<()> {
        bail!("selected Native fault is unsupported by this server mode")
    }
    fn end_selected_query_lifecycle_fault(
        &mut self,
        _index: usize,
        _kind: &'static str,
        _run_token: &str,
    ) -> Result<()> {
        bail!("selected Native fault end is unsupported by this server mode")
    }
    fn activate_selected_deferred_query_lifecycle_fault(
        &mut self,
        _index: usize,
        _kind: &'static str,
        _run_token: &str,
    ) -> Result<()> {
        bail!("this harness has no deferred Native fault activation")
    }
    fn selected_query_lifecycle_fault_hit(
        &self,
        _index: usize,
        _kind: &'static str,
        _run_token: &str,
    ) -> Result<bool> {
        bail!("selected Native action observation is unsupported by this server mode")
    }
    fn selected_query_lifecycle_fault_task(
        &self,
        _index: usize,
        _kind: &'static str,
        _run_token: &str,
    ) -> Result<Option<novarocks_failpoint::target_binding::StatementTaskBinding>> {
        bail!("selected Native Task observation is unsupported by this server mode")
    }
    fn selected_native_observation_binding(
        &self,
        _index: usize,
        _action: &str,
        _run_token: &str,
        _attempt: Option<u64>,
    ) -> Result<Option<novarocks_failpoint::target_binding::StatementExecutionBinding>> {
        bail!("selected Native binding observation is unsupported by this server mode")
    }
    fn await_query_lifecycle_statement_observation(
        &mut self,
        _observation: &QueryLifecycleStatementObservation,
        _require_success: bool,
        _deadline: Instant,
    ) -> Result<QueryLifecycleStructuredSnapshot> {
        bail!("exact statement lifecycle observation is unsupported by this server mode")
    }
    /// Read only the already bound statement key/generation from the original
    /// observer. It grants no statement, fault or resource authority.
    fn query_lifecycle_statement_token(
        &mut self,
        _observation: &QueryLifecycleStatementObservation,
        _deadline: Instant,
    ) -> Result<(u64, u64)> {
        bail!("exact statement token observation is unsupported by this server mode")
    }
    /// Wait for FE ownership of this exact statement, leaving the observation
    /// in place for the actor's later completion and explicit drain.
    fn await_query_lifecycle_statement_owned(
        &mut self,
        _observation: &QueryLifecycleStatementObservation,
        _deadline: Instant,
    ) -> Result<()> {
        bail!("exact statement ownership observation is unsupported by this server mode")
    }
    /// Wait for this exact FE attempt to observe its actual root Installed bit.
    /// The existing finite observation remains available for explicit drain.
    fn await_statement_root_installed(
        &mut self,
        _observation: &QueryLifecycleStatementObservation,
        _deadline: Instant,
    ) -> Result<InstalledStatementRoot> {
        bail!("exact installed root observation is unsupported by this server mode")
    }
    /// Drain and validate the exact existing binding after the caller has settled
    /// its SQL actor. This does not prove FE worker or BE resource completion.
    fn drain_query_lifecycle_statement_binding(
        &mut self,
        _observation: &QueryLifecycleStatementObservation,
        _deadline: Instant,
    ) -> Result<()> {
        bail!("exact statement binding drain is unsupported by this server mode")
    }
    fn drain_query_lifecycle_statement_observation(
        &mut self,
        _observation: &QueryLifecycleStatementObservation,
    ) -> Result<()> {
        bail!("exact statement lifecycle observation is unsupported by this server mode")
    }
    /// Wait for a changed terminal record. This does not identify a statement:
    /// callers must already exclude unrelated or earlier pending completions
    /// through their scenario barrier. SQL assertions use an exact statement
    /// observation, and fault-bound scenarios can select an exact attempt.
    fn await_query_lifecycle_structured_snapshot_after(
        &mut self,
        before_execution_id: Option<&str>,
        deadline: Instant,
    ) -> Result<QueryLifecycleStructuredSnapshot> {
        await_query_lifecycle_structured_snapshot_after(before_execution_id, deadline, || {
            self.query_lifecycle_structured_snapshot()
        })
    }
    /// Wait for the projection correlated with this exact, externally bound execution attempt.
    fn await_query_lifecycle_structured_snapshot_for_attempt(
        &mut self,
        target: QueryLifecycleAttemptTarget,
        before_execution_id: Option<&str>,
        deadline: Instant,
    ) -> Result<QueryLifecycleStructuredSnapshot> {
        await_query_lifecycle_structured_snapshot_for_attempt(
            target,
            before_execution_id,
            deadline,
            || self.query_lifecycle_structured_snapshot(),
        )
    }
    fn release_query_lifecycle_phase_fault(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        bail!(
            "lifecycle phase fault release is unsupported by this server mode (phase={})",
            phase.as_str()
        )
    }
    fn armed_query_lifecycle_fault_token(
        &self,
        index: usize,
        kind: &'static str,
    ) -> Result<Option<String>> {
        bail!(
            "query lifecycle fault token is unsupported by this server mode (index={index}, kind={kind})"
        )
    }
    fn arm_terminal_ack_drop(&mut self, index: usize) -> Result<()> {
        bail!("TerminalAck drop is unsupported by this server mode (index={index})")
    }
    fn arm_terminal_snapshot_conflict(&mut self, index: usize) -> Result<()> {
        bail!("TerminalSnapshot conflict is unsupported by this server mode (index={index})")
    }
    /// Arms one stable RFO-8R2 owner-local lifecycle fault. The harness owns
    /// token publication and cleanup; application code alone claims the arm.
    fn arm_query_lifecycle_fault(&mut self, index: usize, kind: &'static str) -> Result<()> {
        bail!(
            "query lifecycle fault is unsupported by this server mode (index={index}, kind={kind})"
        )
    }
    fn arm_kill_query_at_lifecycle_phase(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        bail!(
            "KILL QUERY lifecycle phase fault is unsupported by this server mode (phase={})",
            phase.as_str()
        )
    }
    fn arm_mv_known_committed_before_projector_cas(&mut self) -> Result<()> {
        bail!("MV known-committed projector barrier is unsupported by this server mode")
    }
    /// Arms the existing FE-owned phase barrier for a runner-owned BE kill.
    /// The trigger is released by `release_be_kill_at_lifecycle_phase` after
    /// the harness has killed its selected BE process.
    fn arm_be_kill_at_lifecycle_phase(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        bail!(
            "BE lifecycle phase kill is unsupported by this server mode (phase={})",
            phase.as_str()
        )
    }
    fn release_be_kill_at_lifecycle_phase(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        bail!(
            "BE lifecycle phase kill release is unsupported by this server mode (phase={})",
            phase.as_str()
        )
    }
    fn be_count(&self) -> usize {
        0
    }
    /// Detaches bounded failure-log sources without reading their files.
    fn failure_log_sources(
        &self,
        _max_backend_logs: usize,
        _max_history_tail_bytes: usize,
    ) -> Result<Option<ServerFailureLogSources>> {
        Ok(None)
    }
    fn arm_fragment_executor_failure(&mut self, index: usize) -> Result<()> {
        bail!(
            "fragment executor failure injection is unsupported by this server mode (index={index})"
        )
    }
    fn release_fragment_executor_failure(&mut self, index: usize) -> Result<()> {
        bail!(
            "fragment executor failure release is unsupported by this server mode (index={index})"
        )
    }
    fn disarm_fragment_executor_failure(&mut self, index: usize) -> Result<()> {
        bail!(
            "fragment executor failure cleanup is unsupported by this server mode (index={index})"
        )
    }
    #[allow(dead_code)]
    fn assert_be_log(&self, index: usize, _needle: &str) -> Result<()> {
        bail!("BE log assertions are unsupported by this server mode (index={index})")
    }
    #[allow(dead_code)]
    fn be_log_count(&self, index: usize, needle: &str) -> Result<usize> {
        bail!(
            "BE log counting is unsupported by this server mode (index={index}, pattern={needle:?})"
        )
    }
    #[allow(dead_code)]
    fn be_log_contents(&self, index: usize) -> Result<String> {
        bail!("BE log reading is unsupported by this server mode (index={index})")
    }
    /// Read only the current backend's original stdout under a finite bound.
    /// The result excludes restart history and human diagnostic envelopes.
    fn be_stdout_contents(&self, index: usize, _max_bytes: usize) -> Result<String> {
        bail!("bounded BE stdout reading is unsupported by this server mode (index={index})")
    }
    fn be_current_log_contents(&self, index: usize) -> Result<String> {
        self.be_log_contents(index)
    }
    /// Observe current live-role output without retaining its lifecycle owner
    /// across the caller's cancellation/deadline wait.
    fn be_current_live_log_line(
        &self,
        index: usize,
        _matches: &dyn Fn(&str) -> bool,
    ) -> Result<Option<String>> {
        bail!("live BE log observation is unsupported by this server mode (index={index})")
    }
    #[allow(dead_code)]
    fn residual_process_ids(&self) -> Vec<u32> {
        Vec::new()
    }
    /// Actual owned writer settlement, independent of a lifecycle error.
    /// Unsupported owners never authorize scratch reclamation by default.
    fn writer_exit_observed(&self) -> bool {
        false
    }
    /// Preserve original runtime and process diagnostics when the caller's
    /// outcome has failed, even if subsequent process cleanup succeeds.
    fn retain_runtime_artifacts(&mut self) {}
    fn shutdown(&mut self) -> Result<()> {
        Ok(())
    }
}

/// File name of the FE durable SQLite StateStore inside a launch runtime dir.
const FE_STATE_STORE_FILE_NAME: &str = "frontend-state.sqlite";

/// Every file that belongs to the FE durable SQLite StateStore, relative to
/// `FE_STATE_STORE_FILE_NAME`.
///
/// The store runs in WAL mode (`novarocks/state-store/sqlite`), so SQLite keeps
/// the write-ahead journal and the shared-memory index next to the main
/// database file. Destroying the store means destroying all three: a surviving
/// `-wal` would let a replacement store replay already-committed records.
const FE_STATE_STORE_FILE_SUFFIXES: [&str; 3] = ["", "-wal", "-shm"];

/// Exact offline observations of the SQLite database and its sidecars.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct FeStateStoreFiles {
    pub main_bytes: Option<u64>,
    pub wal_bytes: Option<u64>,
    pub shared_memory_bytes: Option<u64>,
}

/// Combine the runner's typed inputs for a per-process role directory.
///
/// `be_index` is used when `role == Be` to select which BE's ports to use.
/// It is ignored for `role == Fe`.
pub fn render_cross_process_config(
    base_config: &str,
    role: ClusterProcessRole,
    be_index: usize,
    runtime: &CrossProcessRuntime,
) -> Result<String> {
    let mut value = if base_config.trim().is_empty() {
        Value::Table(Default::default())
    } else {
        base_config
            .parse::<Value>()
            .context("parse standalone config for cross-process mode")?
    };
    let root = value
        .as_table_mut()
        .ok_or_else(|| anyhow::anyhow!("standalone config root must be a TOML table"))?;
    ensure!(
        !root
            .get("standalone_server")
            .and_then(Value::as_table)
            .is_some_and(|server| server.contains_key("mysql_port")),
        "standalone_server.mysql_port is retired; use standalone_server.trino_port"
    );

    let server = table_mut(root, "server");
    server.insert("host".to_string(), Value::String("127.0.0.1".to_string()));
    match role {
        ClusterProcessRole::Fe => {
            server.remove("control_grpc_port");
            server.insert(
                "http_port".to_string(),
                Value::Integer(i64::from(runtime.fe_http_port)),
            );
            server.insert(
                "grpc_port".to_string(),
                Value::Integer(i64::from(runtime.fe_grpc_port)),
            );
        }
        ClusterProcessRole::Be => {
            server.remove("frontend_drain_timeout_ms");
            server.remove("frontend_cleanup_timeout_ms");
            let be = &runtime.be[be_index];
            server.insert("http_port".to_string(), Value::Integer(i64::from(be.http)));
            server.insert("grpc_port".to_string(), Value::Integer(i64::from(be.grpc)));
            server.insert(
                "control_grpc_port".to_string(),
                Value::Integer(i64::from(be.control_grpc)),
            );
        }
    }

    match role {
        ClusterProcessRole::Fe => {
            let standalone_server = table_mut(root, "standalone_server");
            standalone_server.insert(
                "trino_port".to_string(),
                Value::Integer(i64::from(runtime.fe_trino_port)),
            );
        }
        ClusterProcessRole::Be => {
            if let Some(standalone_server) = root
                .get_mut("standalone_server")
                .and_then(Value::as_table_mut)
            {
                standalone_server.remove("trino_port");
            }
        }
    }

    let cluster = table_mut(root, "cluster");
    match role {
        ClusterProcessRole::Fe => {
            cluster.insert("role".to_string(), Value::String("fe".to_string()));
            cluster.insert("heartbeat_interval_ms".to_string(), Value::Integer(500));
            cluster.insert("heartbeat_timeout_retries".to_string(), Value::Integer(2));
            cluster.remove("backends");
            cluster.remove("frontend_endpoint");
            cluster.remove("advertise_control_port");
            cluster.remove("advertise_port");
        }
        ClusterProcessRole::Be => {
            cluster.insert("role".to_string(), Value::String("be".to_string()));
            cluster.remove("advertise_port");
            cluster.remove("advertise_control_port");
            cluster.remove("backends");
            cluster.insert(
                "frontend_endpoint".to_string(),
                Value::String(format!("127.0.0.1:{}", runtime.fe_grpc_port)),
            );
        }
    }

    if role == ClusterProcessRole::Be {
        root.remove("state_store");
        root.remove("application");
        root.remove("catalog_source");
        if let Some(catalog) = root.get_mut("catalog").and_then(Value::as_table_mut) {
            catalog.remove("store");
        }
        if let Some(runtime) = root.get_mut("runtime").and_then(Value::as_table_mut) {
            runtime.remove("query_blocking_worker_threads");
            runtime.remove("query_blocking_queue_capacity");
        }
    }

    project_connector_credentials_for_role(root, role);

    toml::to_string(&value).context("serialize cross-process standalone config")
}

/// Project shared fixture credentials onto the process role authorized to own
/// them. Malformed or unknown entries remain visible so normal Server config
/// validation still rejects them.
fn project_connector_credentials_for_role(
    root: &mut toml::map::Map<String, Value>,
    role: ClusterProcessRole,
) {
    let Some(credentials) = root
        .get_mut("connector")
        .and_then(Value::as_table_mut)
        .and_then(|connector| connector.get_mut("credentials"))
        .and_then(Value::as_array_mut)
    else {
        return;
    };
    credentials.retain(|credential| {
        let Some(purpose) = credential
            .as_table()
            .and_then(|entry| entry.get("purpose"))
            .and_then(Value::as_str)
        else {
            return true;
        };
        !matches!(
            (role, purpose),
            (ClusterProcessRole::Fe, "object-store-data")
                | (ClusterProcessRole::Be, "object-store-metadata")
        )
    });
}

struct CrossProcessLaunchConfig<'a> {
    base_config: &'a str,
    role: ClusterProcessRole,
    be_index: usize,
    runtime: &'a CrossProcessRuntime,
    be_advertised_grpc_port: Option<u16>,
    be_advertised_control_grpc_port: Option<u16>,
    runtime_dir: &'a Path,
    query_lifecycle_faults_enabled: bool,
    cleanup_faults_enabled: bool,
    overlays: Vec<&'a str>,
    native_trust_fixture: &'a PreparedNativeTrustFixture,
}

fn render_cross_process_launch_config(config: CrossProcessLaunchConfig<'_>) -> Result<String> {
    let CrossProcessLaunchConfig {
        base_config,
        role,
        be_index,
        runtime,
        be_advertised_grpc_port,
        be_advertised_control_grpc_port,
        runtime_dir,
        query_lifecycle_faults_enabled,
        cleanup_faults_enabled,
        overlays,
        native_trust_fixture,
    } = config;
    ensure!(
        be_advertised_grpc_port.is_some() == be_advertised_control_grpc_port.is_some(),
        "Native fault proxies require both Data and Control advertised endpoints"
    );
    let rendered = render_cross_process_config(base_config, role, be_index, runtime)?;
    let mut value = rendered
        .parse::<Value>()
        .context("parse rendered cross-process launch config")?;
    let root = value
        .as_table_mut()
        .context("rendered cross-process launch config root must be a TOML table")?;
    for overlay in overlays {
        merge_safe_config_overlay(root, overlay)?;
    }
    ensure!(
        role == ClusterProcessRole::Fe || !root.contains_key("catalog_source"),
        "cross-process BE config cannot select a catalog source"
    );
    native_trust_fixture.apply_config(root);
    let cluster = table_mut(root, "cluster");
    cluster.insert(
        "advertise_host".to_string(),
        Value::String(native_trust_fixture.fixture.advertise_host().to_string()),
    );
    if let Some(port) = be_advertised_grpc_port {
        ensure!(
            role == ClusterProcessRole::Be && port != 0,
            "a Native proxy advertised port requires a BE and a nonzero port"
        );
        cluster.insert(
            "advertise_port".to_string(),
            Value::Integer(i64::from(port)),
        );
    }
    if let Some(port) = be_advertised_control_grpc_port {
        ensure!(
            role == ClusterProcessRole::Be && port != 0,
            "a Native Control proxy advertised port requires a BE and a nonzero port"
        );
        cluster.insert(
            "advertise_control_port".to_string(),
            Value::Integer(i64::from(port)),
        );
    }
    if role == ClusterProcessRole::Be {
        let frontend_endpoint = NativeEndpoint::from_host_port(
            native_trust_fixture.fixture.advertise_host(),
            runtime.fe_grpc_port,
        )
        .map_err(anyhow::Error::msg)
        .context("render frontend endpoint with the exact native trust reference")?;
        cluster.insert(
            "frontend_endpoint".to_string(),
            Value::String(frontend_endpoint.to_string()),
        );
    }
    // Every ephemeral FE owns isolated local persistent state. Native backend
    // membership remains the live, rebuildable projection of authenticated roles.
    if role == ClusterProcessRole::Fe {
        let state_store = root
            .get_mut("state_store")
            .and_then(Value::as_table_mut)
            .context("cross-process FE config requires [state_store]")?;
        state_store.insert(
            "path".to_string(),
            Value::String(
                runtime_dir
                    .join(FE_STATE_STORE_FILE_NAME)
                    .to_string_lossy()
                    .into_owned(),
            ),
        );
    }
    // Query-lifecycle faults select runner-owned file fixtures below. They no
    // longer require a second terminal-retention configuration: terminal and
    // finite remote-cleanup policy are resolved by the FE workload owner.
    let _ = query_lifecycle_faults_enabled;
    let _ = cleanup_faults_enabled;
    toml::to_string(&value).context("serialize cross-process launch config")
}

struct QueryLifecycleFaultFiles {
    root: PathBuf,
    be_count: usize,
    retain_directory: bool,
}

impl QueryLifecycleFaultFiles {
    fn new(root: &Path, be_count: usize) -> Result<Self> {
        if be_count == 0 {
            bail!("query lifecycle fault scope requires at least one BE");
        }
        fs::create_dir_all(root)
            .with_context(|| format!("create query lifecycle fault scope {}", root.display()))?;
        Ok(Self {
            root: root.to_path_buf(),
            be_count,
            retain_directory: false,
        })
    }

    fn terminal_ack_drop_path(&self, index: usize) -> Result<PathBuf> {
        self.be_path(index, QueryLifecycleFaultKind::TerminalAckDrop)
    }

    fn terminal_snapshot_conflict_path(&self, index: usize) -> Result<PathBuf> {
        self.be_path(index, QueryLifecycleFaultKind::TerminalSnapshotConflict)
    }

    fn rfo_8r2_fault_path(&self, index: usize, kind: &'static str) -> Result<PathBuf> {
        let kind = parse_runner_rfo_kind(kind).ok_or_else(|| {
            anyhow::anyhow!("unsupported RFO-8R2 query lifecycle fault kind {kind}")
        })?;
        self.be_path(index, kind)
    }

    fn kill_query_at_phase_path(&self, phase: QueryLifecyclePhase) -> PathBuf {
        self.root
            .join(format!("kill-query-at-{}.trigger", phase.as_str()))
    }

    fn mv_known_committed_before_projector_cas_trigger_path(&self) -> PathBuf {
        mv_known_committed_before_projector_cas_trigger_path(&self.root)
    }

    fn mv_known_committed_before_projector_cas_marker_path(&self) -> PathBuf {
        mv_known_committed_before_projector_cas_marker_path(&self.root)
    }

    fn publish_terminal_ack_drop(&self, index: usize) -> Result<String> {
        self.publish(self.terminal_ack_drop_path(index)?, index)
    }

    fn publish_terminal_snapshot_conflict(&self, index: usize) -> Result<String> {
        self.publish(self.terminal_snapshot_conflict_path(index)?, index)
    }

    fn publish_rfo_8r2_fault(&self, index: usize, kind: &'static str) -> Result<String> {
        self.publish(self.rfo_8r2_fault_path(index, kind)?, index)
    }

    fn publish_kill_query_at_phase(&self, phase: QueryLifecyclePhase) -> Result<String> {
        self.publish_fields(
            self.kill_query_at_phase_path(phase),
            self.be_count,
            "phase",
            phase.as_str(),
        )
    }

    fn publish_mv_known_committed_before_projector_cas(&self) -> Result<String> {
        let marker = self.mv_known_committed_before_projector_cas_marker_path();
        if marker.exists() {
            remove_fragment_failure_file(&marker).with_context(|| {
                format!(
                    "clear stale MV projector barrier marker {}",
                    marker.display()
                )
            })?;
        }
        self.publish_fields(
            self.mv_known_committed_before_projector_cas_trigger_path(),
            self.be_count,
            "phase",
            "known-committed-before-projector-cas",
        )
    }

    fn publish(&self, path: PathBuf, identity: usize) -> Result<String> {
        let token = next_fragment_failure_token(identity);
        let contents = format!("token={token}\nbackend_index={identity}\n");
        publish_query_lifecycle_fault_token(&path, &token, contents.as_bytes())?;
        Ok(token)
    }

    fn publish_fields(
        &self,
        path: PathBuf,
        identity: usize,
        field: &str,
        value: impl std::fmt::Display,
    ) -> Result<String> {
        let token = next_fragment_failure_token(identity);
        let contents = format!("token={token}\n{field}={value}\n");
        publish_query_lifecycle_fault_token(&path, &token, contents.as_bytes())?;
        Ok(token)
    }

    fn clear(&self) -> Result<()> {
        for entry in fs::read_dir(&self.root)
            .with_context(|| format!("read query lifecycle fault scope {}", self.root.display()))?
        {
            let path = entry?.path();
            if path.is_file() {
                remove_fragment_failure_file(&path).with_context(|| {
                    format!("remove query lifecycle fault trigger {}", path.display())
                })?;
            }
        }
        Ok(())
    }

    fn be_path(&self, index: usize, kind: QueryLifecycleFaultKind) -> Result<PathBuf> {
        if index >= self.be_count {
            bail!(
                "BE index {index} is out of bounds for query lifecycle fault scope with {} BE(s)",
                self.be_count
            );
        }
        Ok(lifecycle_arm_path(&self.root, index, kind))
    }
}

impl Drop for QueryLifecycleFaultFiles {
    fn drop(&mut self) {
        if !self.retain_directory {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

struct CleanupFaultFiles {
    root: PathBuf,
}

impl CleanupFaultFiles {
    fn new(root: &Path) -> Result<Self> {
        fs::create_dir_all(root)
            .with_context(|| format!("create connector cleanup fault scope {}", root.display()))?;
        Ok(Self {
            root: root.to_path_buf(),
        })
    }

    fn root(&self) -> &Path {
        &self.root
    }

    fn arm(&self, kind: &str) -> Result<()> {
        let kind = parse_cleanup_fault_directive(kind)
            .ok_or_else(|| anyhow::anyhow!("unsupported connector cleanup fault {kind}"))?;
        let path = cleanup_trigger_path(&self.root, kind);
        let token = next_fragment_failure_token(0);
        publish_query_lifecycle_fault_token(&path, &token, token.as_bytes())
            .with_context(|| format!("publish connector cleanup fault {}", kind.directive_name()))
    }

    fn clear(&self) -> Result<()> {
        match fs::remove_dir_all(&self.root) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| {
                    format!(
                        "clear connector cleanup fault scope {}",
                        self.root.display()
                    )
                });
            }
        }
        fs::create_dir_all(&self.root).with_context(|| {
            format!(
                "recreate connector cleanup fault scope {}",
                self.root.display()
            )
        })
    }
}

impl Drop for CleanupFaultFiles {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub struct CrossProcessCluster {
    target_host: String,
    sql_user: String,
    // FE-visible endpoints; runtime.be retains the real process listen ports.
    be_grpc_ports: Vec<u16>,
    be_control_grpc_ports: Vec<u16>,
    native_fault_proxies: BackendNativeFaultProxies,
    fragment_failure_trigger_paths: Vec<PathBuf>,
    fragment_failure_tokens: Vec<Option<String>>,
    query_lifecycle_fault_files: QueryLifecycleFaultFiles,
    query_lifecycle_fault_tokens: BTreeMap<(usize, &'static str), String>,
    cleanup_fault_files: Option<CleanupFaultFiles>,
    launch_profile: LaunchProfile,
    runtime_dir: PathBuf,
    runtime: CrossProcessRuntime,
    effective_launch_config_evidence: EffectiveLaunchConfigEvidence,
    native_trust_fixture: PreparedNativeTrustFixture,
    fe_binary: PathBuf,
    be_binaries: Vec<PathBuf>,
    fe_launch_identity: process_resources::ProcessLaunchIdentity,
    be_launch_identities: Vec<process_resources::ProcessLaunchIdentity>,
    expected_eligible_backend_count: usize,
    be_config_paths: Vec<PathBuf>,
    fe_config_path: PathBuf,
    fe_server_info_log: Option<PathBuf>,
    role_working_directory: Option<PathBuf>,
    be_processes: Vec<ManagedProcess>,
    fe_process: ManagedProcess,
    be_log_history: Vec<String>,
    fe_log_history: String,
    startup_timeout: Duration,
    fe_environment: BTreeMap<String, String>,
    be_environments: Vec<BTreeMap<String, String>>,
    failure_log_redactions: Arc<[String]>,
    retain_runtime_artifacts: bool,
    test_sessions: Option<ClusterTestSessionPlan>,
    role_build_information: RoleBuildInformationEvidence,
    role_sessions_joined: bool,
    unconfirmed_role_launch: bool,
    fixture_budget: Option<fixture_run::RunBudget>,
}

/// Final role build captures outlive successful runtime cleanup. This is a
/// bounded copy of actual output, not another source of capability authority.
#[derive(Default)]
struct RoleBuildInformationEvidence(Option<serde_json::Value>);
impl RoleBuildInformationEvidence {
    fn retain(&mut self, runtime_dir: &Path) -> Result<()> {
        if self.0.is_none() {
            self.0 = Some(read_role_build_information(runtime_dir)?);
        }
        Ok(())
    }
    fn value(&self, runtime_dir: &Path) -> Result<serde_json::Value> {
        match &self.0 {
            Some(value) => Ok(value.clone()),
            None => read_role_build_information(runtime_dir),
        }
    }
}
fn bounded_build_information_file(path: &Path) -> Result<Vec<u8>> {
    ensure!(
        fs::symlink_metadata(path)?.is_file(),
        "role build capture is not a regular file"
    );
    let file = fs::File::open(path)?;
    ensure!(
        file.metadata()?.len() <= 65536,
        "role build capture exceeds its output bound"
    );
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut std::io::Read::take(file, 65537), &mut bytes)?;
    ensure!(
        bytes.len() <= 65536,
        "role build capture grew beyond its output bound"
    );
    Ok(bytes)
}
fn read_role_build_information(runtime_dir: &Path) -> Result<serde_json::Value> {
    let mut entries = fs::read_dir(runtime_dir)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|entry| entry.file_name());
    let mut records = Vec::new();
    for entry in entries {
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        if !name.ends_with(".build-info.json") {
            continue;
        }
        ensure!(
            records.len() < 64,
            "actual role build-info evidence exceeds the finite retention bound"
        );
        let metadata = entry.file_type()?;
        ensure!(
            metadata.is_file(),
            "actual build-info evidence is not an original regular file"
        );
        let file = fs::File::open(entry.path())?;
        ensure!(
            file.metadata()?.len() <= 65536,
            "actual build-info evidence exceeds its capture bound"
        );
        let mut bytes = Vec::new();
        std::io::Read::read_to_end(&mut std::io::Read::take(file, 65537), &mut bytes)?;
        ensure!(
            bytes.len() <= 65536,
            "actual build-info evidence grew beyond its capture bound"
        );
        let stderr = bounded_build_information_file(&entry.path().with_extension("stderr.log"))?;
        let exit = bounded_build_information_file(&entry.path().with_extension("exit.json"))?;
        records.push(serde_json::json!({"launch_capture":name,
                "sha256":format!("{:x}",Sha256::digest(&bytes)),
                "raw_stdout":std::str::from_utf8(&bytes)?,
                "raw_stderr_bytes":stderr,
                "actual_exit":serde_json::from_slice::<serde_json::Value>(&exit)?,
                "build_info":serde_json::from_slice::<serde_json::Value>(&bytes)?}));
    }
    Ok(serde_json::Value::Array(records))
}

struct RuntimeDirGuard {
    runtime_dir: Option<PathBuf>,
    retain_on_failure: bool,
}

impl RuntimeDirGuard {
    fn new(runtime_dir: PathBuf) -> Self {
        Self {
            runtime_dir: Some(runtime_dir),
            retain_on_failure: false,
        }
    }

    fn path(&self) -> &Path {
        self.runtime_dir.as_deref().expect("runtime dir available")
    }

    fn into_path(mut self) -> PathBuf {
        self.runtime_dir.take().expect("runtime dir available")
    }
}

impl Drop for RuntimeDirGuard {
    fn drop(&mut self) {
        if let Some(runtime_dir) = self.runtime_dir.take() {
            if self.retain_on_failure {
                // Retained launch evidence excludes generated private TLS material.
                let _ = fs::remove_dir_all(runtime_dir.join("native-trust-material"));
                eprintln!(
                    "retained failed launch artifacts at {}",
                    runtime_dir.display()
                );
            } else {
                let _ = fs::remove_dir_all(runtime_dir);
            }
        }
    }
}

impl CrossProcessCluster {
    fn statement_observation_control(
        &self,
        operation: &str,
        request: &serde_json::Value,
        deadline: Instant,
    ) -> Result<Option<serde_json::Value>> {
        let secret = self
            .test_sessions
            .as_ref()
            .context("statement observations require an explicit role test session")?
            .domain_secret(RoleSlot::Frontend, "statement-observation", "bearer_secret")?
            .context("statement observations require the selected domain grant")?;
        let deadline = deadline.min(
            self.test_sessions
                .as_ref()
                .expect("checked role session")
                .deadline(),
        );
        let timeout = deadline
            .saturating_duration_since(Instant::now())
            .min(TOPOLOGY_IO_TIMEOUT_CAP);
        ensure!(
            !timeout.is_zero(),
            "statement observation control deadline expired"
        );
        let response = reqwest::blocking::Client::builder()
            .timeout(timeout)
            .build()
            .context("build statement observation client")?
            .post(format!(
                "http://127.0.0.1:{}/v1/diagnostics/preparation/statement/{operation}",
                self.runtime.fe_trino_port
            ))
            .bearer_auth(secret)
            .json(request)
            .send()
            .context("request statement observation control")?;
        ensure!(
            response.status().is_success(),
            "statement observation {operation} returned non-success status: {}",
            response.status()
        );
        if response.status() == reqwest::StatusCode::NO_CONTENT {
            return Ok(None);
        }
        response
            .json()
            .context("decode statement observation control JSON")
            .map(Some)
    }

    /// Launch one normal ephemeral cross-process cluster from resolved inputs.
    pub fn launch(options: CrossProcessClusterOptions) -> Result<Self> {
        Self::launch_with_native_fault_proxies(
            options,
            CrossProcessNativeFaultProxyConfig::default(),
        )
    }

    /// Launch the same normal cluster with explicitly selected BE TCP proxies.
    /// Proxies are listening before any BE announces its advertised endpoint.
    pub fn launch_with_native_fault_proxies(
        options: CrossProcessClusterOptions,
        proxy_config: CrossProcessNativeFaultProxyConfig,
    ) -> Result<Self> {
        Self::launch_with_native_fault_options(options, proxy_config, None, None, None, None, None)
    }

    /// Harness-only one-shot RootReply fault route. Existing launch/config
    /// literals and the default TCP Data/Control path remain source-compatible.
    pub fn launch_with_native_root_reply_fault(
        options: CrossProcessClusterOptions,
        proxy_config: CrossProcessNativeFaultProxyConfig,
        root_reply_fault: CrossProcessRootReplyFaultConfig,
    ) -> Result<Self> {
        Self::launch_with_native_fault_options(
            options,
            proxy_config,
            Some(root_reply_fault),
            None,
            None,
            None,
            None,
        )
    }

    /// Launch using finite consumer declarations. Scenario/profile names confer no authority.
    pub fn launch_with_test_sessions(
        options: CrossProcessClusterOptions,
        plan: ClusterTestSessionPlan,
    ) -> Result<Self> {
        Self::launch_with_native_fault_options(
            options,
            CrossProcessNativeFaultProxyConfig::default(),
            None,
            None,
            None,
            Some(plan),
            None,
        )
    }

    /// Preserve existing source/config checks for explicitly selected fixture consumers.
    pub fn launch_with_test_sessions_and_checks(
        options: CrossProcessClusterOptions,
        plan: ClusterTestSessionPlan,
        proxy_config: CrossProcessNativeFaultProxyConfig,
        root_reply_fault: Option<CrossProcessRootReplyFaultConfig>,
        prelaunch_check: Option<PrelaunchConfigCheck<'_>>,
        log_owner_check: Option<ProcessLogOwnerCheck<'_>>,
    ) -> Result<Self> {
        Self::launch_with_native_fault_options(
            options,
            proxy_config,
            root_reply_fault,
            prelaunch_check,
            log_owner_check,
            Some(plan),
            None,
        )
    }

    /// Same role owners and capabilities, bounded by a fixture's original clock.
    pub fn launch_with_fixture_budget(
        options: CrossProcessClusterOptions,
        test_sessions: Option<ClusterTestSessionPlan>,
        proxy_config: CrossProcessNativeFaultProxyConfig,
        root_reply_fault: Option<CrossProcessRootReplyFaultConfig>,
        prelaunch_check: Option<PrelaunchConfigCheck<'_>>,
        log_owner_check: Option<ProcessLogOwnerCheck<'_>>,
        budget: fixture_run::RunBudget,
    ) -> Result<Self> {
        Self::launch_with_native_fault_options(
            options,
            proxy_config,
            root_reply_fault,
            prelaunch_check,
            log_owner_check,
            test_sessions,
            Some(budget),
        )
    }

    fn launch_with_native_fault_options(
        options: CrossProcessClusterOptions,
        proxy_config: CrossProcessNativeFaultProxyConfig,
        root_reply_fault_config: Option<CrossProcessRootReplyFaultConfig>,
        prelaunch_check: Option<PrelaunchConfigCheck<'_>>,
        log_owner_check: Option<ProcessLogOwnerCheck<'_>>,
        mut test_sessions: Option<ClusterTestSessionPlan>,
        fixture_budget: Option<fixture_run::RunBudget>,
    ) -> Result<Self> {
        if let Some(budget) = &fixture_budget {
            budget.check_work()?;
        }
        let fixture_deadline = fixture_budget
            .as_ref()
            .map(fixture_run::RunBudget::work_deadline);
        let CrossProcessClusterOptions {
            binary: novarocks_bin,
            fe_binary,
            be_binaries,
            expected_eligible_backend_count,
            base_config_path,
            runtime_root,
            cluster_size,
            launch_profile,
            startup_timeout,
            child_environment,
            config_overlay,
            native_trust_fixture,
        } = options;
        if let Some(plan) = &mut test_sessions {
            plan.validate_and_freeze(cluster_size)?;
        }
        let query_lifecycle_faults_enabled = test_sessions.is_some();
        let cleanup_faults_enabled = false;
        let fe_binary = fe_binary.unwrap_or_else(|| novarocks_bin.clone());
        let be_binaries = if be_binaries.is_empty() {
            vec![novarocks_bin; cluster_size]
        } else {
            if be_binaries.len() != cluster_size {
                bail!(
                    "expected {cluster_size} backend binaries, got {}",
                    be_binaries.len()
                );
            }
            be_binaries
        };
        let expected_eligible_backend_count =
            expected_eligible_backend_count.unwrap_or(cluster_size);
        if expected_eligible_backend_count > cluster_size {
            bail!(
                "expected eligible backend count {expected_eligible_backend_count} exceeds cluster size {cluster_size}"
            );
        }
        let mut fe_environment = child_environment.fe;
        let mut be_environments = resolve_be_environments(
            &child_environment.be,
            &child_environment.be_by_index,
            cluster_size,
        )?;
        let mut runtime_dir = RuntimeDirGuard::new(create_runtime_dir(&runtime_root)?);
        runtime_dir.retain_on_failure = true;
        let mut native_trust_fixture =
            PreparedNativeTrustFixture::prepare(native_trust_fixture, runtime_dir.path())?;
        let published = config_overlay.published_roles.as_ref();
        let role_working_directory = published.map(|roles| roles.working_directory.clone());
        if let Some(roles) = published {
            ensure!(
                roles.backends.len() == cluster_size && roles.runtime.be.len() == cluster_size,
                "published role directories require every configured backend instance"
            );
            ensure!(
                config_overlay.fe.is_none()
                    && config_overlay.be.is_none()
                    && config_overlay.be_by_index.is_empty()
                    && config_overlay.fe_catalog_root.is_none()
                    && config_overlay.be_catalog_root.is_none()
                    && config_overlay.be_catalog_roots.is_empty()
                    && proxy_config.backend_retained_byte_limits.is_empty()
                    && root_reply_fault_config.is_none(),
                "published role directories cannot be combined with overlays or Native proxies"
            );
            ensure!(
                roles.working_directory.is_dir(),
                "published role working directory must exist"
            );
            ensure!(
                native_trust_fixture.fixture.mode() == NativeTrustFixtureMode::Plaintext,
                "published fixture is authored for H2C"
            );
            native_trust_fixture.fixture = native_trust_fixture
                .fixture
                .with_deployment_id(&roles.environment)?;
            NativeEndpoint::from_host_port(&roles.advertise_host, roles.runtime.fe_grpc_port)
                .map_err(anyhow::Error::msg)
                .context("published fixture Native reference")?;
            native_trust_fixture.fixture.advertise_host = roles.advertise_host.clone();
            const PUBLISHED_SECRET: &str = "NOVAROCKS_NATIVE_SHARED_SECRET";
            native_trust_fixture.shared_secret = fe_environment
                .get(PUBLISHED_SECRET)
                .cloned()
                .or_else(|| std::env::var(PUBLISHED_SECRET).ok())
                .context("published roles require NOVAROCKS_NATIVE_SHARED_SECRET")?;
            fe_environment.insert(
                PUBLISHED_SECRET.to_owned(),
                native_trust_fixture.shared_secret.clone(),
            );
            for environment in &mut be_environments {
                environment.insert(
                    PUBLISHED_SECRET.to_owned(),
                    native_trust_fixture.shared_secret.clone(),
                );
            }
        }
        fe_environment.insert(
            SYSTEM_NATIVE_TRUST_SECRET_ENV.to_string(),
            native_trust_fixture.shared_secret.clone(),
        );
        for environment in &mut be_environments {
            environment.insert(
                SYSTEM_NATIVE_TRUST_SECRET_ENV.to_string(),
                native_trust_fixture.shared_secret.clone(),
            );
        }
        let failure_log_redactions =
            collect_failure_log_redactions(&fe_environment, &be_environments)?;
        let reserved = published
            .is_none()
            .then(|| ReservedRuntimePorts::new(cluster_size))
            .transpose()?;
        let query_transport = test_sessions
            .as_ref()
            .and_then(|plan| plan.transport("query-lifecycle-faults"))
            .map(Path::to_path_buf)
            .unwrap_or_else(|| runtime_dir.path().join("query-lifecycle-faults"));
        let cleanup_transport = test_sessions
            .as_ref()
            .and_then(|plan| plan.transport("connector-cleanup-faults"))
            .map(Path::to_path_buf)
            .unwrap_or_else(|| runtime_dir.path().join("connector-cleanup-faults"));
        let mut query_lifecycle_fault_files =
            QueryLifecycleFaultFiles::new(&query_transport, cluster_size)?;
        query_lifecycle_fault_files.retain_directory = test_sessions.is_some();
        let cleanup_fault_files = cleanup_faults_enabled
            .then(|| CleanupFaultFiles::new(&cleanup_transport))
            .transpose()?;

        // Build runtime port record from reserved ports (before releasing any).
        let runtime = match (&reserved, published) {
            (Some(reserved), None) => reserved.runtime(),
            (None, Some(roles)) => roles.runtime.clone(),
            _ => unreachable!("one role directory input is selected"),
        };
        let native_proxy_config = proxy_config.clone();
        let mut native_fault_proxies = BackendNativeFaultProxies::start(
            &runtime,
            proxy_config,
            root_reply_fault_config.as_ref(),
            &native_trust_fixture,
        )?;
        let be_grpc_ports = native_fault_proxies.advertised_ports(&runtime);
        let be_control_grpc_ports = native_fault_proxies.advertised_control_ports(&runtime);

        validate_be_config_overrides(&config_overlay.be_by_index, cluster_size)?;
        validate_be_config_overrides(&config_overlay.be_catalog_roots, cluster_size)?;
        let fragment_failure_trigger_paths = (0..cluster_size)
            .map(|index| {
                runtime_dir
                    .path()
                    .join(format!("be_{index}.fragment_failure_trigger"))
            })
            .collect::<Vec<_>>();

        let (
            fe_config_path,
            be_config_paths,
            sql_user,
            fe_server_info_log,
            effective_launch_config_evidence,
        ) = if let Some(roles) = published {
            (
                roles.frontend.clone(),
                roles.backends.clone(),
                roles.local_sql_user.clone(),
                None,
                effective_launch_config::build_published_launch_config_evidence(
                    roles,
                    launch_profile,
                    runtime_dir.path(),
                )?,
            )
        } else {
            let base_config = fs::read_to_string(&base_config_path).with_context(|| {
                format!(
                    "read harness settings for cross-process mode: {}",
                    base_config_path.display()
                )
            })?;
            let render = |role: ClusterProcessRole, be_index: usize| -> Result<String> {
                render_cross_process_launch_config(CrossProcessLaunchConfig {
                    base_config: &base_config,
                    role,
                    be_index,
                    runtime: &runtime,
                    be_advertised_grpc_port: (role == ClusterProcessRole::Be)
                        .then(|| native_fault_proxies.advertised_port(be_index))
                        .flatten(),
                    be_advertised_control_grpc_port: (role == ClusterProcessRole::Be)
                        .then(|| native_fault_proxies.advertised_control_port(be_index))
                        .flatten(),
                    runtime_dir: runtime_dir.path(),
                    query_lifecycle_faults_enabled,
                    cleanup_faults_enabled,
                    overlays: match role {
                        ClusterProcessRole::Fe => {
                            config_overlay.fe.as_deref().into_iter().collect()
                        }
                        ClusterProcessRole::Be => config_overlay
                            .be
                            .as_deref()
                            .into_iter()
                            .chain(
                                config_overlay
                                    .be_by_index
                                    .get(&be_index)
                                    .map(String::as_str),
                            )
                            .collect(),
                    },
                    native_trust_fixture: &native_trust_fixture,
                })
            };

            // Write per-BE configs.
            let mut be_config_paths: Vec<PathBuf> = Vec::with_capacity(cluster_size);
            let mut rendered_be_configs: Vec<String> = Vec::with_capacity(cluster_size);
            for i in 0..cluster_size {
                let be_catalog_root = config_overlay
                    .be_catalog_roots
                    .get(&i)
                    .or(config_overlay.be_catalog_root.as_ref())
                    .map(PathBuf::as_path);
                let rendered =
                    bind_role_catalog_config(render(ClusterProcessRole::Be, i)?, be_catalog_root)?;
                let (be_config_path, _) = role_directory::write_role_directory(
                    runtime_dir.path(),
                    ClusterProcessRole::Be,
                    i,
                    &rendered,
                    be_catalog_root,
                    launch_profile,
                )?;
                be_config_paths.push(be_config_path);
                rendered_be_configs.push(rendered);
            }

            // Write FE config.
            let rendered_fe_config = bind_role_catalog_config(
                render(ClusterProcessRole::Fe, 0)?,
                config_overlay.fe_catalog_root.as_deref(),
            )?;
            let effective_fe_settings = rendered_fe_config.parse::<Value>()?;
            let sql_user = effective_fe_settings
                .get("standalone_server")
                .and_then(|server| server.get("user"))
                .and_then(Value::as_str)
                .unwrap_or("root")
                .to_owned();
            let (fe_config_path, fe_server_info_log) = role_directory::write_role_directory(
                runtime_dir.path(),
                ClusterProcessRole::Fe,
                0,
                &rendered_fe_config,
                config_overlay.fe_catalog_root.as_deref(),
                launch_profile,
            )?;
            let effective_launch_config_evidence =
                effective_launch_config::build_effective_launch_config_evidence(
                    effective_launch_config::EffectiveLaunchConfigInput {
                        launch_profile,
                        cluster_size,
                        expected_eligible_backend_count,
                        runtime: &runtime,
                        runtime_dir: runtime_dir.path(),
                        advertise_host: native_trust_fixture.fixture.advertise_host(),
                        frontend_config: &rendered_fe_config,
                        backend_configs: &rendered_be_configs,
                        frontend_environment: &fe_environment,
                        backend_environments: &be_environments,
                        native_proxy_config: &native_proxy_config,
                        native_root_reply_fault: root_reply_fault_config.as_ref(),
                        advertised_backend_grpc_ports: &be_grpc_ports,
                        advertised_backend_control_grpc_ports: &be_control_grpc_ports,
                    },
                )?;
            (
                fe_config_path,
                be_config_paths,
                sql_user,
                fe_server_info_log,
                effective_launch_config_evidence,
            )
        };

        if let Some(check) = prelaunch_check {
            check(&effective_launch_config_evidence)?;
        }
        let initial_deadline = test_sessions.as_ref().map_or_else(
            || Instant::now() + startup_timeout,
            ClusterTestSessionPlan::deadline,
        );
        let initial_deadline =
            fixture_deadline.map_or(initial_deadline, |end| end.min(initial_deadline));
        let fe_binary = test_sessions.as_ref().map_or_else(
            || Ok(fe_binary.clone()),
            |plan| plan.binary_for_next_launch(RoleSlot::Frontend, &fe_binary),
        )?;
        let be_binaries = be_binaries
            .iter()
            .enumerate()
            .map(|(index, binary)| {
                test_sessions.as_ref().map_or_else(
                    || Ok(binary.clone()),
                    |plan| plan.binary_for_next_launch(RoleSlot::Backend(index), binary),
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let fe_declaration = if let Some(plan) = &mut test_sessions {
            plan.prepare_launch(
                RoleSlot::Frontend,
                &fe_binary,
                &runtime_dir.path().join("fe.build-info.json"),
                initial_deadline,
            )?
        } else {
            test_sessions::check_binary(
                &fe_binary,
                false,
                &[],
                initial_deadline,
                &runtime_dir.path().join("fe.build-info.json"),
            )?;
            None
        };
        let mut be_declarations = Vec::with_capacity(cluster_size);
        for (index, binary) in be_binaries.iter().enumerate() {
            let evidence = runtime_dir
                .path()
                .join(format!("be-{index}.build-info.json"));
            be_declarations.push(if let Some(plan) = &mut test_sessions {
                plan.prepare_launch(
                    RoleSlot::Backend(index),
                    binary,
                    &evidence,
                    initial_deadline,
                )?
            } else {
                test_sessions::check_binary(binary, false, &[], initial_deadline, &evidence)?;
                None
            });
        }
        let mut initial_fe: Option<ManagedProcess> = None;
        let mut initial_be: Vec<ManagedProcess> = Vec::with_capacity(cluster_size);
        let started: Result<_> = (|| {
            // Start FE before BEs so every backend uses the same authenticated
            // self-registration ingress from its first announce attempt.
            let be_reservations: Vec<_> = if let Some(reserved) = reserved {
                let _ = reserved.fe_http_port.release();
                let _ = reserved.fe_grpc_port.release();
                let _ = reserved.fe_trino_port.release();
                reserved.be_ports.into_iter().map(Some).collect()
            } else {
                (0..cluster_size).map(|_| None).collect()
            };
            let (fe_process, fe_launch_identity) = spawn_novarocks_process(ProcessLaunch {
                binary: &fe_binary,
                role: "fe",
                identity_role: "fe",
                config_path: &fe_config_path,
                working_directory: role_working_directory.as_deref(),
                marker: &format!(
                    "{} role=fe trino_port=",
                    novarocks_failpoint::observation_marker::READY
                ),
                startup_timeout: capped_role_startup_timeout(
                    startup_timeout,
                    test_sessions.as_ref(),
                    fixture_deadline,
                )?,
                payload_lifetime: role_payload_lifetime(
                    fixture_budget.as_ref(),
                    test_sessions.as_ref(),
                ),
                log_path: runtime_dir.path().join("fe.log"),
                test_session: fe_declaration.as_deref(),
                child_environment: &fe_environment,
                launch_profile,
            })?;
            initial_fe = Some(fe_process);
            verify_launched_role_ports(
                &fe_launch_identity,
                runtime.fe_http_port,
                Some(runtime.fe_trino_port),
                None,
            )?;
            let fe_process = initial_fe
                .as_mut()
                .expect("started FE retained by startup owner");
            if let Some(check) = log_owner_check {
                check("fe", &fe_process.log_source())?;
            }
            println!(
                "started cross-process FE pid={} trino_port={} config={}",
                fe_process.pid(),
                runtime.fe_trino_port,
                fe_config_path.display()
            );

            // Spawn all BEs: release each BE's ports immediately before spawning it.
            let be_processes = &mut initial_be;
            let mut be_launch_identities = Vec::with_capacity(cluster_size);
            for (i, (reserved_be, be_config_path)) in be_reservations
                .into_iter()
                .zip(be_config_paths.iter())
                .enumerate()
            {
                let BePorts {
                    grpc: grpc_port,
                    control_grpc: control_grpc_port,
                    ..
                } = runtime.be[i];
                if let Some(reserved_be) = reserved_be {
                    let _ = reserved_be.http.release();
                    let _ = reserved_be.grpc.release();
                    let _ = reserved_be.control_grpc.release();
                }
                let identity_role = format!("be-{i}");
                let (be_process, be_launch_identity) = spawn_novarocks_process(ProcessLaunch {
                    binary: &be_binaries[i],
                    role: "be",
                    identity_role: &identity_role,
                    config_path: be_config_path,
                    working_directory: role_working_directory.as_deref(),
                    marker: &format!("{} role=be", novarocks_failpoint::observation_marker::READY),
                    startup_timeout: capped_role_startup_timeout(
                        startup_timeout,
                        test_sessions.as_ref(),
                        fixture_deadline,
                    )?,
                    payload_lifetime: role_payload_lifetime(
                        fixture_budget.as_ref(),
                        test_sessions.as_ref(),
                    ),
                    log_path: runtime_dir.path().join(format!("be_{i}.log")),
                    test_session: be_declarations[i].as_deref(),
                    child_environment: &be_environments[i],
                    launch_profile,
                })?;
                be_processes.push(be_process);
                verify_launched_role_ports(
                    &be_launch_identity,
                    runtime.be[i].http,
                    None,
                    Some((grpc_port, control_grpc_port)),
                )?;
                let be_process = be_processes
                    .last()
                    .expect("started BE retained by startup owner");
                if let Some(check) = log_owner_check {
                    check(&identity_role, &be_process.log_source())?;
                }
                println!(
                    "started cross-process BE[{i}] pid={} grpc_port={} control_grpc_port={} config={}",
                    be_process.pid(),
                    grpc_port,
                    control_grpc_port,
                    be_config_path.display()
                );
                be_launch_identities.push(be_launch_identity);
            }

            wait_for_live_backend_topology(
                LiveBackendTopologyWait {
                    runtime: &runtime,
                    expected_ports: &be_grpc_ports,
                    expected_eligible_backend_count,
                    fe_config_path: &fe_config_path,
                    be_config_paths: &be_config_paths,
                    timeout: startup_timeout.min(remaining_until(
                        initial_deadline,
                        "original cluster topology deadline",
                    )?),
                },
                fe_process,
                be_processes,
            )
            .context("cross-process backend topology barrier")?;
            assert_role_scoped_metrics(&runtime, fixture_deadline)
                .context("cross-process role-scoped metrics barrier")?;

            Ok((fe_launch_identity, be_launch_identities))
        })();
        let (fe_launch_identity, be_launch_identities) = match started {
            Ok(identities) => identities,
            Err(primary) => {
                let mut failures = vec![format!("{primary:#}")];
                if let Some(plan) = &mut test_sessions
                    && let Err(error) = plan.end_and_join()
                {
                    failures.push(format!("join startup role sessions: {error:#}"));
                }
                if let Some(process) = &mut initial_fe
                    && let Err(error) = process.stop()
                {
                    failures.push(format!("reap partial startup FE: {error:#}"));
                }
                for (index, process) in initial_be.iter_mut().enumerate() {
                    if let Err(error) = process.stop() {
                        failures.push(format!("reap partial startup BE[{index}]: {error:#}"));
                    }
                }
                if let Err(error) = native_fault_proxies.stop_root_reply_actors() {
                    failures.push(format!("join partial startup actors: {error:#}"));
                }
                native_fault_proxies.stop();
                native_trust_fixture.cleanup_sensitive_material();
                let detail = failures.join("; ");
                let path = runtime_dir.path().join("startup-failure.json");
                if let Err(error) = fs::write(
                    &path,
                    serde_json::to_vec_pretty(&serde_json::json!({"failures":failures}))?,
                ) {
                    bail!("{detail}; preserve startup failure: {error}");
                }
                bail!(detail);
            }
        };
        let fe_process = initial_fe.take().expect("successful startup retained FE");
        let be_processes = initial_be;

        Ok(Self {
            target_host: "127.0.0.1".to_string(),
            sql_user,
            be_grpc_ports,
            be_control_grpc_ports,
            native_fault_proxies,
            fragment_failure_trigger_paths,
            fragment_failure_tokens: vec![None; cluster_size],
            query_lifecycle_fault_files,
            query_lifecycle_fault_tokens: BTreeMap::new(),
            cleanup_fault_files,
            launch_profile,
            runtime_dir: runtime_dir.into_path(),
            runtime,
            effective_launch_config_evidence,
            native_trust_fixture,
            fe_binary,
            be_binaries,
            fe_launch_identity,
            be_launch_identities,
            expected_eligible_backend_count,
            be_config_paths,
            fe_config_path,
            fe_server_info_log,
            role_working_directory,
            be_processes,
            fe_process,
            be_log_history: vec![String::new(); cluster_size],
            fe_log_history: String::new(),
            startup_timeout,
            fe_environment,
            be_environments,
            failure_log_redactions,
            retain_runtime_artifacts: false,
            test_sessions,
            role_build_information: RoleBuildInformationEvidence::default(),
            role_sessions_joined: false,
            unconfirmed_role_launch: false,
            fixture_budget,
        })
    }

    /// Frozen runtime ports and endpoints for this launched cluster.
    pub fn runtime(&self) -> &CrossProcessRuntime {
        &self.runtime
    }

    /// Launch settings before acquisition, with each role's actual sources in its launch receipt.
    pub fn effective_launch_config_evidence(&self) -> &EffectiveLaunchConfigEvidence {
        &self.effective_launch_config_evidence
    }

    /// Operating-system process identifiers owned by this ephemeral cluster.
    pub fn process_ids(&self) -> process_resources::ClusterProcessIds {
        process_resources::ClusterProcessIds {
            frontend: self.fe_process.pid(),
            backends: self.be_processes.iter().map(ManagedProcess::pid).collect(),
        }
    }

    /// Strong kill and original monitor evidence for an exact FE launch.
    pub fn kill_original_frontend_until(
        &mut self,
        original: &process_resources::ProcessLaunchIdentity,
        deadline: Instant,
    ) -> Result<(novarocks_test_support::ManagedKillReceipt, Result<()>)> {
        ensure!(
            &self.fe_launch_identity == original && self.fe_process.pid() == original.pid,
            "requested frontend kill names a different launch"
        );
        process_resources::recheck_process_launch_identity(original)?;
        let stopped = self
            .fe_process
            .kill_live_until(deadline)
            .context("kill original managed frontend and observe its exit");
        let cleanup = self
            .test_sessions
            .as_mut()
            .map(|plan| plan.end_role(RoleSlot::Frontend))
            .transpose();
        match (stopped, cleanup) {
            (Ok(final_record), role_exit) => Ok((
                final_record,
                role_exit
                    .map(|_| ())
                    .context("close the original frontend role session"),
            )),
            (Err(primary), Ok(_)) => Err(primary),
            (Err(primary), Err(cleanup)) => Err(primary.context(format!(
                "also failed to close the original frontend role session: {cleanup:#}"
            ))),
        }
    }

    pub fn authenticated_role_process(
        &self,
        role: RoleSlot,
    ) -> Result<novarocks_failpoint::target_binding::RoleProcessReceipt> {
        self.test_sessions
            .as_ref()
            .context("authenticated process receipt has no role session")?
            .process_receipt(role)?
            .context("authenticated process receipt has no active role")
    }

    pub fn publish_i4_probe_selector(
        &self,
        index: usize,
        run_token: &str,
        probe: [u32; 3],
    ) -> Result<()> {
        self.ensure_be_index(index)?;
        self.test_sessions
            .as_ref()
            .context("probe selector has no original role session")?
            .publish_i4_probe_selector(index, run_token, probe)
    }

    pub fn i4_participation_records(
        &self,
        index: usize,
        run_token: &str,
        attempt: u64,
    ) -> Result<[Option<String>; 2]> {
        self.ensure_be_index(index)?;
        self.test_sessions
            .as_ref()
            .context("participation observation has no original role session")?
            .i4_participation_records(index, run_token, attempt)
    }

    /// Operating-system identities for the currently launched FE and BEs, in
    /// backend launch order.
    pub fn process_launch_identities(
        &self,
    ) -> (
        &process_resources::ProcessLaunchIdentity,
        &[process_resources::ProcessLaunchIdentity],
    ) {
        (&self.fe_launch_identity, &self.be_launch_identities)
    }

    /// Resource-sampling identities derived from the exact process instances
    /// frozen at launch. This avoids recapturing identity from a reused PID.
    pub fn process_resource_identities(
        &self,
    ) -> Result<process_resources::ClusterProcessIdentities> {
        process_resources::ClusterProcessIdentities::from_launch_identities(
            &self.fe_launch_identity,
            &self.be_launch_identities,
        )
    }

    /// Revalidates that every role still refers to the same live OS process
    /// instance captured at launch.
    pub fn recheck_live_process_launch_identities(
        &self,
    ) -> Result<Vec<process_resources::ProcessLaunchIdentity>> {
        ensure!(
            self.be_launch_identities.len() == self.be_processes.len(),
            "backend launch identity/process cardinality changed"
        );
        ensure!(
            self.fe_process.is_running()?,
            "frontend process is not live during launch identity recheck"
        );
        ensure!(
            self.fe_process.pid() == self.fe_launch_identity.pid,
            "frontend managed-process pid differs from its frozen launch identity"
        );
        let mut observed = Vec::with_capacity(self.be_launch_identities.len() + 1);
        observed.push(process_resources::recheck_process_launch_identity(
            &self.fe_launch_identity,
        )?);
        for (index, (process, identity)) in self
            .be_processes
            .iter()
            .zip(&self.be_launch_identities)
            .enumerate()
        {
            ensure!(
                process.is_running()?,
                "backend process {index} is not live during launch identity recheck"
            );
            ensure!(
                process.pid() == identity.pid,
                "backend process {index} pid differs from its frozen launch identity"
            );
            observed.push(
                process_resources::recheck_process_launch_identity(identity)
                    .with_context(|| format!("recheck BE[{index}] launch identity"))?,
            );
        }
        Ok(observed)
    }

    /// Read the frontend's current backend topology projection without changing
    /// cluster state. Scenarios use this to assert compatibility-island
    /// diagnostics after the launch barrier has completed.
    pub fn frontend_backend_topology(&self) -> Result<Vec<BackendTopologyRow>> {
        query_frontend_backend_topology(
            &self.target_host,
            self.runtime.fe_http_port,
            TOPOLOGY_IO_TIMEOUT_CAP,
        )
    }

    /// Resolve each harness-launched backend to its exact live topology row in
    /// launch order. The advertised gRPC port is the stable join between the
    /// operating-system process owned by the harness and the FE projection.
    pub fn launched_backend_topology(&self) -> Result<Vec<BackendTopologyRow>> {
        let rows = self.frontend_backend_topology()?;
        self.be_grpc_ports
            .iter()
            .enumerate()
            .map(|(index, port)| {
                rows.iter()
                    .find(|row| row.grpc_port == *port && row.is_eligible_live())
                    .cloned()
                    .with_context(|| {
                        format!(
                            "frontend backend topology has no eligible live row for launched BE[{index}] grpc_port={port}"
                        )
                    })
            })
            .collect()
    }

    /// The selected harness-owned Native transport profile.
    pub fn native_trust_mode(&self) -> NativeTrustFixtureMode {
        self.native_trust_fixture.fixture.mode()
    }

    /// Build one endpoint using the exact advertised reference identity that
    /// the FE topology and TLS verifier used for this BE.
    pub fn native_be_endpoint(&self, index: usize) -> Result<NativeEndpoint> {
        let port = self
            .be_grpc_ports
            .get(index)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("native BE index {index} is out of bounds"))?;
        NativeEndpoint::from_host_port(self.native_trust_fixture.fixture.advertise_host(), port)
            .map_err(anyhow::Error::msg)
            .context("construct harness Native BE endpoint")
    }

    /// Build the exact separately advertised BE Control endpoint.
    pub fn native_be_control_endpoint(&self, index: usize) -> Result<NativeEndpoint> {
        let port = self
            .be_control_grpc_ports
            .get(index)
            .copied()
            .ok_or_else(|| anyhow::anyhow!("native BE index {index} is out of bounds"))?;
        NativeEndpoint::from_host_port(self.native_trust_fixture.fixture.advertise_host(), port)
            .map_err(anyhow::Error::msg)
            .context("construct harness Native BE Control endpoint")
    }

    /// Control a selected BE's proxy without transferring its lifecycle owner.
    /// The control remains valid across BE/FE restarts; resume paused directions
    /// before using restart methods that wait for a live topology barrier.
    pub fn native_fault_proxy(&self, index: usize) -> Result<NativeFaultProxyControl> {
        self.ensure_be_index(index)?;
        let data = self.native_data_fault_proxy(index)?;
        let control = self.native_control_fault_proxy(index)?;
        Ok(data.paired_with(control))
    }

    /// Observe and arm the selected H2 response actor. The runner must
    /// independently confirm the candidate's installed root before arming.
    pub fn native_root_reply_fault(&self, index: usize) -> Result<RootReplyFaultControl> {
        self.ensure_be_index(index)?;
        self.native_fault_proxies
            .root_reply_proxies
            .get(&index)
            .map(RootReplyFaultProxy::control)
            .ok_or_else(|| anyhow::anyhow!("RootReply fault actor is not enabled for BE[{index}]"))
    }

    /// Bind BE message inspection inside an existing authenticated test session.
    /// Live membership binds both the advertised subject and the exact process.
    /// Call before seed or Task traffic: each live subscription keeps the decoder
    /// chosen when its RPC starts. Binding does not begin or arm a fault capture.
    pub fn native_exchange_fault(&self, index: usize) -> Result<RootReplyFaultControl> {
        let session_deadline = self
            .test_sessions
            .as_ref()
            .context("Exchange faults require an original test session")?
            .deadline();
        ensure!(
            session_deadline > Instant::now(),
            "Exchange fault test session has expired"
        );
        let control = self.native_root_reply_fault(index)?;
        let mut peers = Vec::with_capacity(self.runtime.be.len());
        for backend in 0..self.runtime.be.len() {
            peers.push((
                backend,
                NativeCallerSubject::parse("be").map_err(anyhow::Error::msg)?,
                self.backend_process_id(backend)?,
            ));
        }
        control.bind_exchange_peers(peers, session_deadline)?;
        Ok(control)
    }

    /// Read the original backend registry without synthesizing missing samples.
    pub fn backend_metrics_text(&self, index: usize) -> Result<String> {
        self.ensure_be_index(index)?;
        scrape_prometheus_metrics(self.runtime.be[index].http)
    }

    /// Control only the actual Data proxy for domain-isolation scenarios.
    pub fn native_data_fault_proxy(&self, index: usize) -> Result<NativeFaultProxyControl> {
        self.ensure_be_index(index)?;
        self.native_fault_proxies
            .proxies
            .get(&index)
            .map(NativeFaultProxy::control)
            .ok_or_else(|| {
                anyhow::anyhow!("Native Data fault proxy is not enabled for BE[{index}]")
            })
    }

    /// Control only the independent Control proxy for lifecycle faults.
    pub fn native_control_fault_proxy(&self, index: usize) -> Result<NativeFaultProxyControl> {
        self.ensure_be_index(index)?;
        self.native_fault_proxies
            .control_proxies
            .get(&index)
            .map(NativeFaultProxy::control)
            .ok_or_else(|| {
                anyhow::anyhow!("Native Control fault proxy is not enabled for BE[{index}]")
            })
    }

    /// Construct an authenticated test caller with the same deployment key as
    /// the launched cluster. The secret is never returned or serialized.
    pub fn native_probe_trust(&self) -> Result<NativeTrust> {
        self.native_trust_fixture.probe_trust()
    }

    pub fn native_backend_probe_trust(&self) -> Result<NativeTrust> {
        self.native_trust_fixture.backend_probe_trust()
    }

    /// Construct a raw-probe connector for an explicitly selected transport
    /// mode. Negative scenarios use a mode different from `native_trust_mode`
    /// to prove that the listener has no transport fallback.
    pub fn native_probe_connector(
        &self,
        endpoint: NativeEndpoint,
        mode: NativeTrustFixtureMode,
    ) -> Result<NativeEndpointConnector> {
        self.native_trust_fixture.probe_connector(endpoint, mode)
    }

    /// Read the cumulative number of EES tasks first accepted by one backend.
    ///
    /// This is the task registry's replacement for legacy fragment-admission
    /// log evidence. Because idempotent CreateTask replays do not advance the
    /// counter, a statement-level delta proves new work was admitted here.
    pub fn backend_task_execution_tasks_created(&self, index: usize) -> Result<f64> {
        self.ensure_be_index(index)?;
        let metrics = scrape_prometheus_metrics(self.runtime.be[index].http)
            .with_context(|| format!("scrape cross-process BE[{index}] /metrics"))?;
        prometheus_labeled_sample(&metrics, TASK_EXECUTION_TASKS_CREATED_METRIC, &[])
            .with_context(|| format!("read BE[{index}] EES tasks-created count"))
    }

    /// The Prometheus text BE[`index`] serves on its management `/metrics`.
    pub fn backend_prometheus_text(&self, index: usize) -> Result<String> {
        self.ensure_be_index(index)?;
        scrape_prometheus_metrics(self.runtime.be[index].http)
            .with_context(|| format!("scrape cross-process BE[{index}] /metrics"))
    }

    /// Stopped funding records whose original storage has not been reclaimed.
    pub fn backend_retained_funding_records(&self, index: usize) -> Result<f64> {
        let metrics = self.backend_prometheus_text(index)?;
        prometheus_labeled_sample(
            &metrics,
            "novarocks_backend_memory_lane_record_region",
            &[("region", "funding"), ("state", "residual_retained")],
        )
        .with_context(|| format!("read BE[{index}] retained funding records"))
    }

    /// Scan stream polls on BE[`index`] that returned no page for `reason`
    /// (`budget_yield` or `wait`). A reason no poll has hit yet has no sample,
    /// which is a count of zero rather than a missing metric.
    pub fn backend_scan_stream_pending(&self, index: usize, reason: &str) -> Result<f64> {
        self.ensure_be_index(index)?;
        let metrics = scrape_prometheus_metrics(self.runtime.be[index].http)
            .with_context(|| format!("scrape cross-process BE[{index}] /metrics"))?;
        let label = format!("reason=\"{reason}\"");
        let present = metrics
            .lines()
            .any(|line| line.starts_with(SCAN_STREAM_PENDING_METRIC) && line.contains(&label));
        if !present {
            return Ok(0.0);
        }
        prometheus_labeled_sample(&metrics, SCAN_STREAM_PENDING_METRIC, &[("reason", reason)])
            .with_context(|| format!("read BE[{index}] scan stream {reason} count"))
    }

    /// Read one labelled connector-write counter from a live backend.
    ///
    /// The write data plane's observability is metrics, not log strings. A
    /// backend's `tracing` output goes to its own log files rather than the
    /// stdout this harness captures, and a scenario that grepped for a log line
    /// would be asserting on a formatting detail rather than on a published
    /// contract. `absent` reads as zero, so a scenario can assert that a writer
    /// was never opened as naturally as it asserts that one was.
    pub fn backend_connector_write_metric(
        &self,
        index: usize,
        metric: &str,
        label_name: &str,
        label_value: &str,
    ) -> Result<f64> {
        self.ensure_be_index(index)?;
        let metrics = scrape_prometheus_metrics(self.runtime.be[index].http)
            .with_context(|| format!("scrape cross-process BE[{index}] /metrics"))?;
        match prometheus_labeled_gauge(&metrics, metric, label_name, label_value) {
            Ok(value) => Ok(value),
            Err(_) if !metrics.lines().any(|line| line.starts_with(metric)) => Ok(0.0),
            Err(error) => Err(error).with_context(|| {
                format!("read BE[{index}] {metric}{{{label_name}=\"{label_value}\"}}")
            }),
        }
    }

    /// Read one frontend DML publication terminal counter.
    ///
    /// This is the frontend's published record of how a statement's external
    /// publication ended. `phase` is the part a write scenario cannot infer any
    /// other way: `pre_dispatch` means the terminal was assigned before the
    /// statement could possibly have asked a provider to commit, so a
    /// `pre_dispatch` / `known_uncommitted` terminal is the process-boundary
    /// form of "the connector's commit was invoked zero times".
    ///
    /// The frontend pre-creates every label combination on each scrape, so a
    /// combination that has never happened reads as zero rather than being
    /// absent; a missing sample therefore means the frontend changed its
    /// vocabulary and is reported as an error rather than silently as zero.
    pub fn frontend_dml_publication_terminal(
        &self,
        family: &str,
        phase: &str,
        disposition: &str,
        finalization: &str,
    ) -> Result<f64> {
        let metrics = scrape_prometheus_metrics(self.runtime.fe_http_port)
            .context("scrape cross-process FE /metrics")?;
        prometheus_labeled_sample(
            &metrics,
            DML_PUBLICATION_TERMINAL_METRIC,
            &[
                ("family", family),
                ("phase", phase),
                ("disposition", disposition),
                ("finalization", finalization),
            ],
        )
        .with_context(|| {
            format!(
                "read FE {DML_PUBLICATION_TERMINAL_METRIC}{{family=\"{family}\",phase=\"{phase}\",disposition=\"{disposition}\",finalization=\"{finalization}\"}}"
            )
        })
    }

    /// Directory containing generated process config and captured logs.
    pub fn runtime_dir(&self) -> &Path {
        &self.runtime_dir
    }

    /// Path of this launch's FE durable SQLite StateStore.
    ///
    /// `render_cross_process_launch_config` renders exactly this path into the
    /// generated FE config, and `merge_safe_config_overlay` rejects any overlay
    /// that touches `[state_store]`, so the launched FE cannot own a different
    /// durable store.
    pub fn fe_state_store_path(&self) -> PathBuf {
        self.runtime_dir.join(FE_STATE_STORE_FILE_NAME)
    }

    /// Observe the original store only after its FE process was reaped.
    pub fn stopped_fe_state_store_files(&self) -> Result<FeStateStoreFiles> {
        ensure!(
            self.fe_process.cleanup_settled(),
            "FE exit must be observed before inspecting its offline state store"
        );
        require_local_fe_state_store(&self.runtime_dir, &self.fe_config_path)?;
        observe_fe_state_store(&self.runtime_dir)
    }

    /// Destroy an observed nonempty store after this launch's FE has exited.
    /// The caller still owns the normal restart and its evidence.
    pub fn remove_stopped_fe_state_store(&self) -> Result<FeStateStoreFiles> {
        let before = self.stopped_fe_state_store_files()?;
        ensure!(
            before.main_bytes.is_some_and(|bytes| bytes > 0),
            "offline wipe requires an existing nonempty FE SQLite database"
        );
        remove_fe_state_store(&self.runtime_dir, &self.fe_config_path)?;
        ensure!(
            self.stopped_fe_state_store_files()? == FeStateStoreFiles::default(),
            "FE SQLite database or sidecars survived offline wipe"
        );
        Ok(before)
    }

    /// Transfer the complete offline SQLite store into a fresh peer runtime.
    pub fn copy_stopped_fe_state_store_to(&self, destination: &Path) -> Result<FeStateStoreFiles> {
        let files = self.stopped_fe_state_store_files()?;
        ensure!(
            files.main_bytes.is_some_and(|bytes| bytes > 0),
            "offline copy requires an existing nonempty FE SQLite database"
        );
        ensure!(
            observe_fe_state_store(destination)? == FeStateStoreFiles::default(),
            "peer SQLite destination already exists"
        );
        for (suffix, size) in FE_STATE_STORE_FILE_SUFFIXES.into_iter().zip([
            files.main_bytes,
            files.wal_bytes,
            files.shared_memory_bytes,
        ]) {
            if let Some(size) = size {
                let name = format!("{FE_STATE_STORE_FILE_NAME}{suffix}");
                let copied = fs::copy(self.runtime_dir.join(&name), destination.join(&name))
                    .with_context(|| format!("copy offline FE SQLite file {name}"))?;
                ensure!(copied == size, "offline FE SQLite file {name} changed size");
            }
        }
        ensure!(
            observe_fe_state_store(destination)? == files,
            "peer SQLite copy differs from the offline source"
        );
        Ok(files)
    }

    /// Restart the FE against a brand-new empty durable store, using this
    /// handle's startup timeout.
    pub fn wipe_fe_state_store_and_restart(&mut self) -> Result<()> {
        self.wipe_fe_state_store_and_restart_until(Instant::now() + self.startup_timeout)
    }

    /// Stop the FE, destroy its durable StateStore, then start the FE again and
    /// wait until it is ready, all before `deadline`.
    ///
    /// BE processes are deliberately left running, so a caller observes exactly
    /// one FE that lost every durable record while the lake and the live
    /// backends stayed where they were. Stop, start and readiness reuse the
    /// same `TestClusterOwner::kill_fe` / `TestClusterOwner::restart_fe_until` paths an
    /// ordinary FE restart uses; only the store destruction is new.
    ///
    /// The reused restart path ends in the management backend topology barrier.
    /// Backends self-register, so the restarted FE rebuilds membership from
    /// their announcements rather than from anything the destroyed store held;
    /// the barrier therefore converges without the store contributing to it.
    pub fn wipe_fe_state_store_and_restart_until(&mut self, deadline: Instant) -> Result<()> {
        TestClusterOwner::kill_fe(self)
            .context("stop cross-process FE before destroying its durable state store")?;
        let removed = remove_fe_state_store(&self.runtime_dir, &self.fe_config_path)
            .context("destroy cross-process FE durable state store")?;
        println!(
            "destroyed cross-process FE durable state store {}: removed={:?}",
            self.fe_state_store_path().display(),
            removed
                .iter()
                .map(|path| path.display().to_string())
                .collect::<Vec<_>>()
        );
        TestClusterOwner::restart_fe_until(self, deadline)
            .context("restart cross-process FE against an empty durable state store")
    }

    /// SQL principal parsed from the supplied base config.
    pub fn sql_user(&self) -> &str {
        &self.sql_user
    }

    /// Begins the real FE SIGTERM drain without waiting for process exit, so a
    /// system scenario can inspect management/readiness during the drain.
    #[cfg(unix)]
    pub fn begin_fe_drain(&mut self) -> Result<()> {
        self.fe_process
            .request_termination()
            .context("send SIGTERM to cross-process FE")
    }

    /// Waits for a prior `begin_fe_drain` request to finish successfully.
    #[cfg(unix)]
    pub fn wait_fe_exit_until(&mut self, deadline: Instant) -> Result<()> {
        self.fe_process
            .wait_for_successful_exit_until(deadline)
            .context("wait for cross-process FE graceful exit")
            .map(|_| ())
    }

    /// Reads one FE management endpoint with a caller-owned deadline.
    pub fn frontend_management_get(
        &self,
        path: &str,
        timeout: Duration,
    ) -> Result<FrontendManagementResponse> {
        get_frontend_management(self.runtime.fe_http_port, path, timeout)
    }

    pub fn frontend_local_get(
        &self,
        path: &str,
        timeout: Duration,
    ) -> Result<FrontendManagementResponse> {
        get_frontend_management(self.runtime.fe_trino_port, path, timeout)
    }

    /// Replace one BE with an explicitly selected binary and wait for its new
    /// process identity to enter the requested exact compatibility island.
    /// This is a system-test-only launch control; the server still derives its
    /// compatibility ID entirely from the selected binary.
    pub fn restart_be_with_binary_until(
        &mut self,
        index: usize,
        binary: PathBuf,
        expected_eligible_backend_count: usize,
        deadline: Instant,
    ) -> Result<()> {
        self.ensure_be_index(index)?;
        if expected_eligible_backend_count > self.be_processes.len() {
            bail!(
                "replacement expected eligible count {expected_eligible_backend_count} exceeds cluster size {}",
                self.be_processes.len()
            );
        }
        self.be_binaries[index] = binary;
        self.expected_eligible_backend_count = expected_eligible_backend_count;
        TestClusterOwner::restart_be_until(self, index, deadline)
    }

    /// Begin a BE SIGTERM drain without synchronously reaping the process.
    /// The caller may observe the FE membership transition before final
    /// process cleanup, just as FE drain scenarios observe their own window.
    #[cfg(unix)]
    pub fn begin_be_drain(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        self.be_processes[index]
            .request_termination()
            .with_context(|| format!("send SIGTERM to cross-process BE[{index}]"))
    }

    /// Waits for a prior `begin_be_drain` request to finish successfully.
    #[cfg(unix)]
    pub fn wait_be_exit_until(&mut self, index: usize, deadline: Instant) -> Result<()> {
        self.ensure_be_index(index)?;
        self.be_processes[index]
            .wait_for_successful_exit_until(deadline)
            .with_context(|| format!("wait for cross-process BE[{index}] graceful exit"))
            .map(|_| ())
    }

    /// Keep generated config and logs when the handle is dropped.
    pub fn retain_runtime_artifacts(&mut self) {
        self.retain_runtime_artifacts = true;
    }

    /// A bounded process and log diagnostic suitable for scenario failures.
    pub fn diagnostics(&self) -> String {
        self.query_execution_resource_diagnostics_impl()
    }

    /// Neutral, selected stdout source; never falls back to an exact gate marker.
    #[cfg(unix)]
    pub fn original_root_observation_frontend_identity(
        &self,
        deadline: Instant,
    ) -> Result<novarocks_types::FrontendProcessId> {
        self.with_original_frontend_log_snapshot(deadline, |reader, length| {
            root_observation_identity::scan(reader, length, deadline)
        })
    }
    pub fn build_information_evidence(&self) -> Result<serde_json::Value> {
        self.role_build_information.value(&self.runtime_dir)
    }

    /// Stop this cluster explicitly. Retained artifacts remain available.
    pub fn shutdown(&mut self) -> Result<()> {
        let mut failures = Vec::new();
        // Capture every launch/restart before removing the disposable runtime.
        // A capture failure still reaps roles and keeps the originals for diagnosis.
        if let Err(error) = self.role_build_information.retain(&self.runtime_dir) {
            self.retain_runtime_artifacts = true;
            failures.push(format!("retain actual role build information: {error:#}"));
        }
        self.role_sessions_joined = true;
        if let Some(plan) = &mut self.test_sessions
            && let Err(error) = plan.end_and_join()
        {
            self.role_sessions_joined = false;
            failures.push(format!("join role test sessions: {error:#}"));
        }
        // Special H2 actors join while the role owners still exist. The
        // ordinary TCP Data/Control proxies retain their original later stop.
        if let Err(error) = self.native_fault_proxies.stop_root_reply_actors() {
            failures.push(format!(
                "join RootReply actors before role shutdown: {error:#}"
            ));
        }
        if let Err(error) = self.fe_process.stop() {
            failures.push(format!("stop cross-process FE: {error:#}"));
        }
        for (index, process) in self.be_processes.iter_mut().enumerate() {
            if let Err(error) = process.stop() {
                failures.push(format!("stop cross-process BE[{index}]: {error:#}"));
            }
        }
        self.native_fault_proxies.stop();
        if failures.is_empty()
            && !self.retain_runtime_artifacts
            && let Err(error) = fs::remove_dir_all(&self.runtime_dir)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            failures.push(format!(
                "remove cross-process runtime {}: {error}",
                self.runtime_dir.display()
            ));
        }
        // A retained failure artifact must keep redacted configs and logs for
        // diagnosis, but never the generated private key or certificate PEM.
        self.native_trust_fixture.cleanup_sensitive_material();
        if failures.is_empty() {
            if !self.retain_runtime_artifacts {
                self.fe_process.release_diagnostics()?;
                for process in &self.be_processes {
                    process.release_diagnostics()?;
                }
            }
            Ok(())
        } else {
            bail!(failures.join("; "))
        }
    }

    fn ensure_be_index(&self, index: usize) -> Result<()> {
        if index >= self.be_processes.len() {
            bail!(
                "BE index {} is out of bounds for cross-process cluster with {} BE(s)",
                index,
                self.be_processes.len()
            );
        }
        Ok(())
    }

    fn query_execution_resource_snapshot_impl(&mut self) -> Result<QueryExecutionResourceSnapshot> {
        let fe_running = self
            .fe_process
            .is_running()
            .context("inspect FE process state")?;
        let mut backends = Vec::with_capacity(self.be_processes.len());
        for (index, (process, ports)) in self
            .be_processes
            .iter()
            .zip(self.runtime.be.iter())
            .enumerate()
        {
            let process_running = process
                .is_running()
                .with_context(|| format!("inspect cross-process BE[{index}] state"))?;
            if !process_running {
                backends.push(BackendResourceSnapshot {
                    index,
                    process_running,
                    resources: BTreeMap::new(),
                });
                continue;
            }

            let metrics = scrape_prometheus_metrics(ports.http)
                .with_context(|| format!("scrape cross-process BE[{index}] /metrics"))?;
            let mut resources = BTreeMap::new();
            for resource in HEAVY_QUERY_EXECUTION_RESOURCES
                .into_iter()
                .chain(std::iter::once(
                    QUERY_EXECUTION_RESOURCE_CATALOG_HANDLE_LEASE,
                ))
            {
                let value = prometheus_labeled_gauge(
                    &metrics,
                    QUERY_EXECUTION_RESOURCE_METRIC,
                    "resource",
                    resource,
                )
                .with_context(|| format!("read BE[{index}] heavy resource {resource}"))?;
                resources.insert(resource.to_string(), value);
            }
            backends.push(BackendResourceSnapshot {
                index,
                process_running,
                resources,
            });
        }
        Ok(QueryExecutionResourceSnapshot {
            fe_running,
            backends,
        })
    }

    fn query_execution_resource_diagnostics_impl(&self) -> String {
        let tail = |contents: Result<String>| match contents {
            Ok(contents) => contents
                .lines()
                .rev()
                .take(20)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\\n"),
            Err(error) => format!("<read failed: {error:#}>"),
        };
        let fe_state = self
            .fe_process
            .is_running()
            .map(|running| if running { "running" } else { "exited" })
            .unwrap_or("unknown");
        let be = self
            .be_processes
            .iter()
            .enumerate()
            .map(|(index, process)| {
                let state = process
                    .is_running()
                    .map(|running| if running { "running" } else { "exited" })
                    .unwrap_or("unknown");
                format!(
                    "BE[{index}]={state} log_tail={:?}",
                    tail(process.log_contents())
                )
            })
            .collect::<Vec<_>>();
        format!(
            "FE={fe_state} log_tail={:?}; {}",
            tail(self.fe_process.log_contents()),
            be.join("; ")
        )
    }
}

impl CrossProcessCluster {
    pub fn fe_server_info_log(&self) -> Result<String> {
        let path = self
            .fe_server_info_log
            .as_ref()
            .context("the launch profile does not capture FE server file logs")?;
        match fs::read_to_string(path) {
            Ok(log) => Ok(log),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
            Err(error) => Err(error).with_context(|| format!("read FE log {}", path.display())),
        }
    }

    fn restart_frontend_until(
        &mut self,
        deadline: Instant,
        after_exit: Option<&mut dyn FnMut() -> Result<()>>,
    ) -> Result<()> {
        let deadline = self
            .test_sessions
            .as_ref()
            .map_or(deadline, |plan| deadline.min(plan.deadline()));
        let deadline = self
            .fixture_budget
            .as_ref()
            .map_or(deadline, |budget| deadline.min(budget.work_deadline()));
        let controller_cleanup = self
            .test_sessions
            .as_mut()
            .map(|plan| plan.end_role(RoleSlot::Frontend))
            .transpose();
        let prior_log = self
            .fe_process
            .log_contents()
            .context("preserve cross-process FE log before restart");
        let stopped = self
            .fe_process
            .stop()
            .context("reap old cross-process FE before new role session");
        let exited = combine_role_cleanup(stopped, controller_cleanup.map(|_| ()));
        let prior_log = combine_restart_evidence(prior_log, exited)?;
        self.fe_log_history.push_str(&prior_log);
        self.fe_process.release_diagnostics()?;
        if let Some(after_exit) = after_exit {
            let _ = remaining_until(deadline, "after-exit restart hook")?;
            after_exit()
                .context("after the original frontend exit, before its successor launch")?;
        }
        let marker = &format!(
            "{} role=fe trino_port=",
            novarocks_failpoint::observation_marker::READY
        );
        let binary = self.test_sessions.as_ref().map_or_else(
            || Ok(self.fe_binary.clone()),
            |plan| plan.binary_for_next_launch(RoleSlot::Frontend, &self.fe_binary),
        )?;
        let mut command = build_novarocks_command_with_profile(
            &binary,
            "fe",
            &self.fe_config_path,
            self.launch_profile,
        );
        if let Some(directory) = &self.role_working_directory {
            command.current_dir(directory);
        }
        let evidence = self.runtime_dir.join(format!(
            "fe-restart-{}.build-info.json",
            next_fragment_failure_token(0)
        ));
        let previous_unconfirmed_launch = self.unconfirmed_role_launch;
        self.unconfirmed_role_launch = true;
        self.role_sessions_joined = false;
        if let Some(plan) = &mut self.test_sessions {
            if let Some(declaration) =
                plan.prepare_launch(RoleSlot::Frontend, &binary, &evidence, deadline)?
            {
                command.arg("--test-session").arg(declaration);
            }
        } else {
            test_sessions::check_binary(&binary, false, &[], deadline, &evidence)?;
        }
        apply_child_environment(&mut command, &self.fe_environment);
        apply_launch_profile(&mut command, self.launch_profile);
        if let Some((work, complete)) =
            role_payload_lifetime(self.fixture_budget.as_ref(), self.test_sessions.as_ref())
        {
            command.terminate_at(work, complete);
        }
        self.fe_process
            .restart(
                command,
                ReadyMarker::StdoutContains(marker.to_string()),
                remaining_until(deadline, "FE readiness")?,
                self.runtime_dir.join("fe.log"),
            )
            .map_err(|error| map_novarocks_process_error(&self.fe_binary, "fe", marker, error))
            .context("restart cross-process FE")?;
        self.unconfirmed_role_launch = previous_unconfirmed_launch;
        self.fe_launch_identity =
            observe_role_launch(&self.fe_process, "fe", "fe", &self.fe_config_path)
                .context("capture FE process identity after restart")?;
        verify_launched_role_ports(
            &self.fe_launch_identity,
            self.runtime.fe_http_port,
            Some(self.runtime.fe_trino_port),
            None,
        )?;
        println!(
            "restarted cross-process FE pid={} config={}",
            self.fe_process.pid(),
            self.fe_config_path.display()
        );
        self.native_fault_proxies.disconnect_all();
        wait_for_live_backend_topology(
            LiveBackendTopologyWait {
                runtime: &self.runtime,
                expected_ports: &self.be_grpc_ports,
                expected_eligible_backend_count: self.expected_eligible_backend_count,
                fe_config_path: &self.fe_config_path,
                be_config_paths: &self.be_config_paths,
                timeout: remaining_until(deadline, "FE topology barrier")?,
            },
            &mut self.fe_process,
            &mut self.be_processes,
        )
        .context("cross-process backend topology barrier after FE restart")?;
        Ok(())
    }
}

impl TestClusterOwner for CrossProcessCluster {
    fn retain_runtime_artifacts(&mut self) {
        CrossProcessCluster::retain_runtime_artifacts(self);
    }

    fn actual_build_information_evidence(&self) -> Result<Option<serde_json::Value>> {
        self.build_information_evidence().map(Some)
    }

    fn actual_role_launches(&self) -> Vec<process_resources::ProcessLaunchIdentity> {
        std::iter::once(&self.fe_launch_identity)
            .chain(&self.be_launch_identities)
            .cloned()
            .collect()
    }
    fn role_launch_progress(
        &self,
        role: RoleSlot,
        reference: &test_sessions::RoleLaunchReference,
    ) -> Result<test_sessions::RoleLaunchProgress> {
        self.test_sessions
            .as_ref()
            .context("role launch progress requires the original frozen test-session plan")?
            .role_launch_progress(role, reference)
    }
    fn retire_unissued_role_launch(
        &mut self,
        role: RoleSlot,
        reference: &test_sessions::RoleLaunchReference,
    ) -> Result<()> {
        self.test_sessions
            .as_mut()
            .context("role launch retirement requires the original frozen test-session plan")?
            .retire_unissued_role_launch(role, reference)
    }

    fn target_host(&self) -> Option<&str> {
        Some(self.target_host.as_str())
    }

    fn target_port(&self) -> Option<u16> {
        Some(self.runtime.fe_trino_port)
    }

    fn process_resource_identities(
        &self,
    ) -> Result<Option<process_resources::ClusterProcessIdentities>> {
        CrossProcessCluster::process_resource_identities(self).map(Some)
    }

    fn supports_fault_injection(&self) -> bool {
        true
    }

    fn arm_cleanup_fault(&mut self, kind: &str) -> Result<()> {
        let files = self.cleanup_fault_files.as_ref().ok_or_else(|| {
            anyhow::anyhow!(
                "connector cleanup fault scope was not enabled for this selected SQL case"
            )
        })?;
        files.arm(kind)?;
        println!(
            "armed connector cleanup fault {kind} root={}",
            files.root().display()
        );
        Ok(())
    }

    fn clear_cleanup_faults(&mut self) -> Result<()> {
        if let Some(files) = &self.cleanup_fault_files {
            files.clear()?;
        }
        Ok(())
    }

    fn supports_query_execution_resource_oracle(&self) -> bool {
        true
    }

    fn query_execution_resource_snapshot(
        &mut self,
    ) -> Result<Option<QueryExecutionResourceSnapshot>> {
        self.query_execution_resource_snapshot_impl().map(Some)
    }

    fn query_execution_resource_diagnostics(&self) -> String {
        self.query_execution_resource_diagnostics_impl()
    }

    fn query_lifecycle_structured_snapshot(
        &mut self,
    ) -> Result<Option<QueryLifecycleStructuredSnapshot>> {
        let (bearer, deadline) = match self.test_sessions.as_ref() {
            Some(plan) => (
                plan.domain_secret(RoleSlot::Frontend, "statement-observation", "bearer_secret")?,
                plan.deadline(),
            ),
            None => (None, Instant::now() + TOPOLOGY_IO_TIMEOUT_CAP),
        };
        query_lifecycle_structured_snapshot_from_fe(
            self.runtime.fe_trino_port,
            bearer.as_deref(),
            deadline,
        )
    }

    fn arm_selected_statement_observation_for_client_query(
        &mut self,
        run_token: &str,
        client_query_id: &str,
        sql: &str,
        deadline: Instant,
    ) -> Result<QueryLifecycleStatementObservation> {
        validate_client_query_target(client_query_id)?;
        ensure!(
            !sql.is_empty()
                && !run_token.is_empty()
                && run_token.len() <= 128
                && run_token
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
            "invalid frozen statement observation target"
        );
        let plan = self
            .test_sessions
            .as_ref()
            .context("selected statement has no role session")?;
        let deadline = deadline.min(plan.deadline());
        ensure!(
            deadline > Instant::now(),
            "selected statement original deadline expired"
        );
        self.statement_observation_control(
            "arm",
            &serde_json::json!({
                "run_token":run_token,"client_query_id":client_query_id,
                "sql_sha256":format!("{:x}",Sha256::digest(sql.as_bytes()))
            }),
            deadline,
        )?;
        Ok(QueryLifecycleStatementObservation {
            token: run_token.to_owned(),
            target: StatementObservationTarget::ClientQuery(client_query_id.to_owned()),
        })
    }
    fn arm_selected_query_lifecycle_fault(
        &mut self,
        index: usize,
        kind: &'static str,
        run_token: &str,
    ) -> Result<()> {
        self.ensure_be_index(index)?;
        ensure!(
            self.test_sessions.is_some(),
            "selected Native fault has no role session"
        );
        ensure!(
            !run_token.is_empty()
                && run_token.len() <= 128
                && run_token
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')),
            "invalid frozen Native fault token"
        );
        ensure!(
            self.query_lifecycle_fault_tokens
                .get(&(index, kind))
                .is_none_or(|original| original == run_token),
            "prior selected Native action must be ended before selecting another token"
        );
        self.test_sessions
            .as_ref()
            .expect("checked role session")
            .validate_native_fault_target(index, kind, run_token)?;
        self.query_lifecycle_fault_tokens
            .insert((index, kind), run_token.to_owned());
        Ok(())
    }
    fn end_selected_query_lifecycle_fault(
        &mut self,
        index: usize,
        kind: &'static str,
        run_token: &str,
    ) -> Result<()> {
        self.ensure_be_index(index)?;
        ensure!(
            self.query_lifecycle_fault_tokens
                .get(&(index, kind))
                .is_some_and(|token| token == run_token),
            "selected Native action end differs from its original armed token"
        );
        self.test_sessions
            .as_ref()
            .context("Native action end has no original role session")?
            .end_selected_native_fault(index, kind, run_token)?;
        self.query_lifecycle_fault_tokens.remove(&(index, kind));
        Ok(())
    }
    fn activate_selected_deferred_query_lifecycle_fault(
        &mut self,
        index: usize,
        kind: &'static str,
        run_token: &str,
    ) -> Result<()> {
        self.ensure_be_index(index)?;
        self.test_sessions
            .as_ref()
            .context("deferred action has no original role session")?
            .activate_deferred_native_fault(index, kind, run_token)
    }
    fn selected_query_lifecycle_fault_hit(
        &self,
        index: usize,
        kind: &'static str,
        run_token: &str,
    ) -> Result<bool> {
        self.ensure_be_index(index)?;
        self.test_sessions
            .as_ref()
            .context("Native action observation has no role session")?
            .native_fault_hit(index, kind, run_token)
    }
    fn selected_query_lifecycle_fault_task(
        &self,
        index: usize,
        kind: &'static str,
        run_token: &str,
    ) -> Result<Option<novarocks_failpoint::target_binding::StatementTaskBinding>> {
        self.ensure_be_index(index)?;
        self.test_sessions
            .as_ref()
            .context("Native Task observation has no role session")?
            .native_fault_task_binding(index, kind, run_token)
    }
    fn selected_native_observation_binding(
        &self,
        index: usize,
        action: &str,
        run_token: &str,
        attempt: Option<u64>,
    ) -> Result<Option<novarocks_failpoint::target_binding::StatementExecutionBinding>> {
        self.ensure_be_index(index)?;
        self.test_sessions
            .as_ref()
            .context("Native observation has no role session")?
            .selected_native_observation_binding(index, action, run_token, attempt)
    }
    fn await_query_lifecycle_statement_observation(
        &mut self,
        observation: &QueryLifecycleStatementObservation,
        require_success: bool,
        deadline: Instant,
    ) -> Result<QueryLifecycleStructuredSnapshot> {
        let mut latest = None;
        let mut last_binding = None;
        loop {
            ensure!(
                Instant::now() < deadline,
                "timed out waiting for exact statement observation token={} target={:?} binding={last_binding:?} latest={latest:?}",
                observation.token,
                observation.target
            );
            let value = self
                .statement_observation_control(
                    "peek",
                    &serde_json::json!({"run_token": observation.token}),
                    deadline,
                )?
                .context("statement observation peek returned no document")?;
            last_binding = Some(serde_json::json!({
                "work_id": value.get("work_id"),
                "logical_execution_id": value.get("logical_execution_id"),
                "execution_id": value.get("execution_id"),
            }));
            let wire =
                serde_json::from_value(value).context("decode exact statement observation")?;
            if let Some(snapshot) = decode_statement_lifecycle_observation(
                &observation.token,
                &observation.target,
                wire,
            )? {
                if !require_success || snapshot.failure_fact.is_none() {
                    return Ok(snapshot);
                }
                latest = Some(snapshot);
            }
            ensure!(
                Instant::now() < deadline,
                "timed out waiting for exact statement observation token={} target={:?} latest={latest:?}",
                observation.token,
                observation.target
            );
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(LIFECYCLE_CONVERGENCE_POLL_INTERVAL),
            );
        }
    }

    fn query_lifecycle_statement_token(
        &mut self,
        observation: &QueryLifecycleStatementObservation,
        deadline: Instant,
    ) -> Result<(u64, u64)> {
        let value = self
            .statement_observation_control(
                "peek",
                &serde_json::json!({"run_token":observation.token}),
                deadline,
            )?
            .context("statement token peek returned no document")?;
        let wire: StatementLifecycleObservationWire = serde_json::from_value(value)?;
        validate_statement_observation_binding(&observation.token, &observation.target, &wire)
    }

    fn await_query_lifecycle_statement_owned(
        &mut self,
        observation: &QueryLifecycleStatementObservation,
        deadline: Instant,
    ) -> Result<()> {
        loop {
            ensure!(
                Instant::now() < deadline,
                "timed out waiting for exact FE statement ownership token={} target={:?}",
                observation.token,
                observation.target
            );
            let value = self
                .statement_observation_control(
                    "peek",
                    &serde_json::json!({"run_token": observation.token}),
                    deadline,
                )?
                .context("statement ownership peek returned no document")?;
            let wire = serde_json::from_value(value)
                .context("decode exact statement ownership observation")?;
            if statement_binding_is_owned(&observation.token, &observation.target, &wire)? {
                return Ok(());
            }
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(LIFECYCLE_CONVERGENCE_POLL_INTERVAL),
            );
        }
    }

    fn await_statement_root_installed(
        &mut self,
        observation: &QueryLifecycleStatementObservation,
        deadline: Instant,
    ) -> Result<InstalledStatementRoot> {
        loop {
            ensure!(
                Instant::now() < deadline,
                "timed out waiting for exact FE root installation token={} target={:?}",
                observation.token,
                observation.target
            );
            let value = self
                .statement_observation_control(
                    "peek",
                    &serde_json::json!({"run_token": observation.token}),
                    deadline,
                )?
                .context("root installation peek returned no document")?;
            let wire =
                serde_json::from_value(value).context("decode exact FE root installation")?;
            if let Some(root) =
                decode_installed_statement_root(&observation.token, &observation.target, wire)?
            {
                return Ok(root);
            }
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(LIFECYCLE_CONVERGENCE_POLL_INTERVAL),
            );
        }
    }

    fn drain_query_lifecycle_statement_binding(
        &mut self,
        observation: &QueryLifecycleStatementObservation,
        deadline: Instant,
    ) -> Result<()> {
        let value = self
            .statement_observation_control(
                "drain",
                &serde_json::json!({"run_token": observation.token}),
                deadline,
            )?
            .context("statement observation drain returned no document")?;
        let wire: StatementLifecycleObservationWire =
            serde_json::from_value(value).context("decode exact statement binding")?;
        validate_statement_observation_binding(&observation.token, &observation.target, &wire)
            .map(|_| ())
    }

    fn drain_query_lifecycle_statement_observation(
        &mut self,
        observation: &QueryLifecycleStatementObservation,
    ) -> Result<()> {
        self.statement_observation_control(
            "drain",
            &serde_json::json!({"run_token": observation.token}),
            Instant::now() + TOPOLOGY_IO_TIMEOUT_CAP,
        )?;
        Ok(())
    }

    fn be_count(&self) -> usize {
        self.be_processes.len()
    }

    fn arm_terminal_ack_drop(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        let token = self
            .query_lifecycle_fault_files
            .publish_terminal_ack_drop(index)?;
        self.query_lifecycle_fault_tokens
            .insert((index, "terminal-ack-drop"), token.clone());
        println!(
            "armed TerminalAck drop for cross-process BE[{index}] token={token} trigger={}",
            self.query_lifecycle_fault_files
                .terminal_ack_drop_path(index)?
                .display()
        );
        Ok(())
    }

    fn arm_terminal_snapshot_conflict(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        let token = self
            .query_lifecycle_fault_files
            .publish_terminal_snapshot_conflict(index)?;
        self.query_lifecycle_fault_tokens
            .insert((index, "terminal-snapshot-conflict"), token.clone());
        println!(
            "armed TerminalSnapshot conflict for cross-process BE[{index}] token={token} trigger={}",
            self.query_lifecycle_fault_files
                .terminal_snapshot_conflict_path(index)?
                .display()
        );
        Ok(())
    }

    fn arm_query_lifecycle_fault(&mut self, index: usize, kind: &'static str) -> Result<()> {
        self.ensure_be_index(index)?;
        let token = self
            .query_lifecycle_fault_files
            .publish_rfo_8r2_fault(index, kind)?;
        self.query_lifecycle_fault_tokens
            .insert((index, kind), token.clone());
        println!(
            "armed RFO-8R2 query lifecycle fault kind={kind} for cross-process BE[{index}] token={token} trigger={}",
            self.query_lifecycle_fault_files
                .rfo_8r2_fault_path(index, kind)?
                .display()
        );
        Ok(())
    }

    fn arm_kill_query_at_lifecycle_phase(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        let token = self
            .query_lifecycle_fault_files
            .publish_kill_query_at_phase(phase)?;
        println!(
            "armed KILL QUERY at lifecycle phase={} token={token} trigger={}",
            phase.as_str(),
            self.query_lifecycle_fault_files
                .kill_query_at_phase_path(phase)
                .display()
        );
        Ok(())
    }

    fn arm_mv_known_committed_before_projector_cas(&mut self) -> Result<()> {
        let token = self
            .query_lifecycle_fault_files
            .publish_mv_known_committed_before_projector_cas()?;
        println!(
            "armed MV known-committed projector barrier token={token} trigger={}",
            self.query_lifecycle_fault_files
                .mv_known_committed_before_projector_cas_trigger_path()
                .display()
        );
        Ok(())
    }

    fn arm_be_kill_at_lifecycle_phase(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        // `record_lifecycle_phase_marker_for_execution` is a shared FE-owned
        // barrier. Its kill-query trigger name describes the historical
        // consumer, not the runner action; this caller kills a BE after the
        // same immutable phase marker and releases that trigger itself.
        let token = self
            .query_lifecycle_fault_files
            .publish_kill_query_at_phase(phase)?;
        println!(
            "armed BE kill at lifecycle phase={} token={token} trigger={}",
            phase.as_str(),
            self.query_lifecycle_fault_files
                .kill_query_at_phase_path(phase)
                .display()
        );
        Ok(())
    }

    fn release_query_lifecycle_phase_fault(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        let path = self
            .query_lifecycle_fault_files
            .kill_query_at_phase_path(phase);
        remove_fragment_failure_file(&path).with_context(|| {
            format!(
                "release KILL QUERY lifecycle phase fault {}",
                phase.as_str()
            )
        })
    }

    fn release_be_kill_at_lifecycle_phase(&mut self, phase: QueryLifecyclePhase) -> Result<()> {
        let path = self
            .query_lifecycle_fault_files
            .kill_query_at_phase_path(phase);
        remove_fragment_failure_file(&path)
            .with_context(|| format!("release BE kill lifecycle phase barrier {}", phase.as_str()))
    }

    fn backend_process_id(&self, index: usize) -> Result<novarocks_types::BackendProcessId> {
        self.ensure_be_index(index)?;
        let grpc_port = self.be_grpc_ports[index];
        let rows = query_frontend_backend_topology(
            &self.target_host,
            self.runtime.fe_http_port,
            TOPOLOGY_IO_TIMEOUT_CAP,
        )?;
        rows.iter()
            .find(|row| row.grpc_port == grpc_port && row.is_eligible_live())
            // During a deliberate drain, no live entry exists. The retained
            // diagnostic identity is only the old-value comparison for the
            // following replacement; it is never returned while a live entry
            // for this endpoint exists.
            .or_else(|| rows.iter().find(|row| row.grpc_port == grpc_port))
            .map(|row| row.process_id.clone())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "frontend backend topology has no row for cross-process BE[{index}] grpc_port={grpc_port}"
                )
            })?
            // The harness is where wire text becomes a typed fact: a caller
            // comparing two process identities must not be handed two strings
            // that merely look alike.
            .parse::<novarocks_types::BackendProcessId>()
            .with_context(|| {
                format!("frontend backend topology process_id for BE[{index}] is not a backend process id")
            })
    }

    fn arm_fragment_executor_failure(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        if self.fragment_failure_tokens[index].is_some() {
            bail!("cross-process BE[{index}] already has an armed fragment executor failure token");
        }
        let trigger_path = &self.fragment_failure_trigger_paths[index];
        remove_fragment_failure_file(&fragment_failure_release_path(trigger_path)).with_context(
            || {
                format!(
                    "clear stale fragment executor failure release for cross-process BE[{index}]"
                )
            },
        )?;
        let token = next_fragment_failure_token(index);
        publish_fragment_failure_token(trigger_path, &token).with_context(|| {
            format!(
                "arm fragment executor failure for cross-process BE[{index}] at {}",
                trigger_path.display()
            )
        })?;
        self.fragment_failure_tokens[index] = Some(token.clone());
        println!(
            "armed fragment executor failure for cross-process BE[{index}] trigger={} token={token}",
            trigger_path.display(),
        );
        Ok(())
    }

    fn release_fragment_executor_failure(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        let token = self.fragment_failure_tokens[index]
            .as_deref()
            .with_context(|| {
                format!("cross-process BE[{index}] has no armed fragment executor failure token")
            })?;
        let release_path =
            fragment_failure_release_path(&self.fragment_failure_trigger_paths[index]);
        publish_fragment_failure_token(&release_path, token).with_context(|| {
            format!(
                "release fragment executor failure for cross-process BE[{index}] at {}",
                release_path.display()
            )
        })?;
        println!(
            "released fragment executor failure for cross-process BE[{index}] release={} token={token}",
            release_path.display(),
        );
        Ok(())
    }

    fn disarm_fragment_executor_failure(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        let trigger_path = &self.fragment_failure_trigger_paths[index];
        remove_fragment_failure_file(trigger_path).with_context(|| {
            format!(
                "disarm fragment executor failure trigger for cross-process BE[{index}] at {}",
                trigger_path.display()
            )
        })?;
        let release_path = fragment_failure_release_path(trigger_path);
        remove_fragment_failure_file(&release_path).with_context(|| {
            format!(
                "disarm fragment executor failure release for cross-process BE[{index}] at {}",
                release_path.display()
            )
        })?;
        self.fragment_failure_tokens[index] = None;
        Ok(())
    }

    fn assert_be_log(&self, index: usize, needle: &str) -> Result<()> {
        self.ensure_be_index(index)?;
        if self.be_log_history[index].contains(needle) {
            return Ok(());
        }
        self.be_processes[index].assert_log_contains(needle)
    }

    fn be_log_count(&self, index: usize, needle: &str) -> Result<usize> {
        self.ensure_be_index(index)?;
        Ok(self.be_log_history[index].match_indices(needle).count()
            + self.be_processes[index].log_count(needle)?)
    }

    fn be_log_contents(&self, index: usize) -> Result<String> {
        self.ensure_be_index(index)?;
        let current = self.be_processes[index].log_contents()?;
        Ok(format!("{}{}", self.be_log_history[index], current))
    }

    fn be_stdout_contents(&self, index: usize, max_bytes: usize) -> Result<String> {
        self.ensure_be_index(index)?;
        self.be_processes[index]
            .stdout_log_source()
            .with_bounded_snapshot_reader(max_bytes as u64, |reader, _| {
                let mut text = String::new();
                reader.read_to_string(&mut text)?;
                Ok(text)
            })
    }

    fn be_current_log_contents(&self, index: usize) -> Result<String> {
        self.ensure_be_index(index)?;
        self.be_processes[index].log_contents()
    }

    fn be_current_live_log_line(
        &self,
        index: usize,
        matches: &dyn Fn(&str) -> bool,
    ) -> Result<Option<String>> {
        self.ensure_be_index(index)?;
        self.be_processes[index].live_log_line(matches)
    }

    fn fe_log_count(&self, needle: &str) -> Result<usize> {
        Ok(
            self.fe_log_history.match_indices(needle).count()
                + self.fe_process.log_count(needle)?,
        )
    }

    fn fe_log_contents(&self) -> Result<String> {
        let current = self.fe_process.log_contents()?;
        Ok(format!("{}{}", self.fe_log_history, current))
    }

    fn failure_log_sources(
        &self,
        max_backend_logs: usize,
        max_history_tail_bytes: usize,
    ) -> Result<Option<ServerFailureLogSources>> {
        let backend_count = self.be_processes.len();
        if backend_count == 0 {
            return Ok(None);
        }
        let mut logs = Vec::with_capacity(backend_count.min(max_backend_logs) + 1);
        logs.push(ServerFailureLogSource::managed(
            "fe.log".to_string(),
            &self.fe_log_history,
            [
                self.fe_process.stdout_log_source(),
                self.fe_process.stderr_log_source(),
            ],
            max_history_tail_bytes,
            Arc::clone(&self.failure_log_redactions),
        ));
        for index in 0..backend_count.min(max_backend_logs) {
            logs.push(ServerFailureLogSource::managed(
                format!("be-{index:03}.log"),
                &self.be_log_history[index],
                [
                    self.be_processes[index].stdout_log_source(),
                    self.be_processes[index].stderr_log_source(),
                ],
                max_history_tail_bytes,
                Arc::clone(&self.failure_log_redactions),
            ));
        }
        Ok(Some(ServerFailureLogSources {
            backend_count,
            logs,
        }))
    }

    fn clear_query_lifecycle_faults(&mut self) -> Result<()> {
        if let Some(plan) = &self.test_sessions {
            let selected = self
                .query_lifecycle_fault_tokens
                .iter()
                .map(|(&(index, kind), token)| (index, kind, token.clone()))
                .collect::<Vec<_>>();
            let mut failures = Vec::new();
            for (index, kind, token) in selected {
                match plan.end_selected_native_fault(index, kind, &token) {
                    Ok(()) => {
                        self.query_lifecycle_fault_tokens.remove(&(index, kind));
                    }
                    Err(error) => failures.push(format!("end BE[{index}] {kind}: {error:#}")),
                }
            }
            if !failures.is_empty() {
                bail!(failures.join("; "));
            }
            // Retain binding/hit/end records with their role session; future
            // predeclared tokens are independent of the actions just ended.
            return Ok(());
        }
        self.query_lifecycle_fault_tokens.clear();
        self.query_lifecycle_fault_files.clear()
    }

    fn armed_query_lifecycle_fault_token(
        &self,
        index: usize,
        kind: &'static str,
    ) -> Result<Option<String>> {
        self.ensure_be_index(index)?;
        Ok(self
            .query_lifecycle_fault_tokens
            .get(&(index, kind))
            .cloned())
    }

    fn kill_be(&mut self, index: usize) -> Result<()> {
        self.ensure_be_index(index)?;
        // Keep the original fault hold live until process loss is observed.
        // Closing its session first can return a control error before the
        // abrupt crash this operation is meant to inject.
        let stopped = self.be_processes[index]
            .kill_now()
            .with_context(|| format!("kill cross-process BE[{index}]"));
        let cleanup = self
            .test_sessions
            .as_mut()
            .map(|plan| plan.end_role(RoleSlot::Backend(index)))
            .transpose();
        combine_role_cleanup(stopped, cleanup.map(|_| ()))?;
        println!("killed cross-process BE[{index}]");
        Ok(())
    }

    fn restart_be(&mut self, index: usize) -> Result<()> {
        self.restart_be_until(index, Instant::now() + self.startup_timeout)
    }

    fn restart_be_until(&mut self, index: usize, deadline: Instant) -> Result<()> {
        self.ensure_be_index(index)?;
        let deadline = self
            .test_sessions
            .as_ref()
            .map_or(deadline, |plan| deadline.min(plan.deadline()));
        let deadline = self
            .fixture_budget
            .as_ref()
            .map_or(deadline, |budget| deadline.min(budget.work_deadline()));
        let old_process_id = self.backend_process_id(index);
        let prior_log = self.be_processes[index]
            .log_contents()
            .with_context(|| format!("preserve cross-process BE[{index}] log before restart"));
        let evidence = match (old_process_id, prior_log) {
            (Ok(identity), Ok(log)) => Ok((identity, log)),
            (Err(error), Ok(_)) | (Ok(_), Err(error)) => Err(error),
            (Err(identity), Err(log)) => {
                Err(anyhow::anyhow!("{identity:#}; capture prior log: {log:#}"))
            }
        };
        // Preserve live fault holds until the old process has actually exited.
        // Ending its session first can return an RPC rejection before the
        // process loss that this restart is meant to inject.
        let stopped = self.be_processes[index]
            .kill_now()
            .with_context(|| format!("stop old cross-process BE[{index}] before restart"));
        let controller_cleanup = self
            .test_sessions
            .as_mut()
            .map(|plan| plan.end_role(RoleSlot::Backend(index)))
            .transpose();
        let exited = combine_role_cleanup(stopped, controller_cleanup.map(|_| ()));
        let (old_process_id, prior_log) = combine_restart_evidence(evidence, exited)?;
        self.be_log_history[index].push_str(&prior_log);
        self.be_processes[index].release_diagnostics()?;
        self.native_fault_proxies.disconnect_backend(index);

        let config_path = self
            .be_config_paths
            .get(index)
            .ok_or_else(|| {
                anyhow::anyhow!("missing config path for cross-process BE[{index}] during restart")
            })?
            .clone();
        let marker = &*format!("{} role=be", novarocks_failpoint::observation_marker::READY);
        let binary = self
            .be_binaries
            .get(index)
            .ok_or_else(|| anyhow::anyhow!("missing binary for cross-process BE[{index}]"))?
            .clone();
        let binary = self.test_sessions.as_ref().map_or_else(
            || Ok(binary.clone()),
            |plan| plan.binary_for_next_launch(RoleSlot::Backend(index), &binary),
        )?;
        let mut command =
            build_novarocks_command_with_profile(&binary, "be", &config_path, self.launch_profile);
        if let Some(directory) = &self.role_working_directory {
            command.current_dir(directory);
        }
        let evidence = self.runtime_dir.join(format!(
            "be-{index}-restart-{}.build-info.json",
            next_fragment_failure_token(index)
        ));
        let previous_unconfirmed_launch = self.unconfirmed_role_launch;
        self.unconfirmed_role_launch = true;
        self.role_sessions_joined = false;
        if let Some(plan) = &mut self.test_sessions {
            if let Some(declaration) =
                plan.prepare_launch(RoleSlot::Backend(index), &binary, &evidence, deadline)?
            {
                command.arg("--test-session").arg(declaration);
            }
        } else {
            test_sessions::check_binary(&binary, false, &[], deadline, &evidence)?;
        }
        apply_child_environment(&mut command, &self.be_environments[index]);
        apply_launch_profile(&mut command, self.launch_profile);
        if let Some((work, complete)) =
            role_payload_lifetime(self.fixture_budget.as_ref(), self.test_sessions.as_ref())
        {
            command.terminate_at(work, complete);
        }
        let log_path = self.runtime_dir.join(format!("be_{index}.log"));
        let be_process = self
            .be_processes
            .get_mut(index)
            .expect("BE index checked above");
        be_process
            .restart(
                command,
                ReadyMarker::StdoutContains(marker.to_string()),
                remaining_until(deadline, "BE readiness")?,
                log_path,
            )
            .map_err(|error| map_novarocks_process_error(&binary, "be", marker, error))
            .with_context(|| format!("restart cross-process BE[{index}]"))?;
        self.unconfirmed_role_launch = previous_unconfirmed_launch;
        let launch_identity =
            observe_role_launch(be_process, "be", &format!("be-{index}"), &config_path)
                .with_context(|| format!("capture BE[{index}] process identity after restart"))?;
        let ports = self.runtime.be[index];
        verify_launched_role_ports(
            &launch_identity,
            ports.http,
            None,
            Some((ports.grpc, ports.control_grpc)),
        )?;
        println!(
            "restarted cross-process BE[{index}] pid={} config={}",
            be_process.pid(),
            config_path.display()
        );
        self.be_launch_identities[index] = launch_identity;
        wait_for_live_backend_topology(
            LiveBackendTopologyWait {
                runtime: &self.runtime,
                expected_ports: &self.be_grpc_ports,
                expected_eligible_backend_count: self.expected_eligible_backend_count,
                fe_config_path: &self.fe_config_path,
                be_config_paths: &self.be_config_paths,
                timeout: remaining_until(deadline, "BE topology barrier")?,
            },
            &mut self.fe_process,
            &mut self.be_processes,
        )
        .context("cross-process backend topology barrier after BE restart")?;
        loop {
            let remaining = remaining_until(deadline, "BE process-identity barrier")?;
            let observed = query_frontend_backend_topology(
                &self.target_host,
                self.runtime.fe_http_port,
                topology_io_timeout(remaining),
            )
            .ok()
            .and_then(|rows| {
                rows.into_iter().find(|row| {
                    row.grpc_port == self.be_grpc_ports[index] && row.is_eligible_live()
                })
            });
            if observed
                .as_ref()
                .is_some_and(|row| row.alive && row.process_id != old_process_id.to_string())
            {
                println!(
                    "cross-process BE[{index}] process-identity barrier PASS: old_process_id={old_process_id} new_process_id={}",
                    observed.expect("observed row checked").process_id
                );
                break;
            }
            if Instant::now() >= deadline {
                let diagnostics = process_runtime_diagnostics(
                    &mut self.fe_process,
                    &mut self.be_processes,
                    &self.fe_config_path,
                    &self.be_config_paths,
                    &self.runtime,
                )?;
                bail!(
                    "timed out waiting for BE[{index}] process identity to change from {old_process_id}; observed={observed:?}; {diagnostics}"
                );
            }
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100)),
            );
        }
        Ok(())
    }

    fn drain_be_until(&mut self, index: usize, deadline: Instant) -> Result<()> {
        self.ensure_be_index(index)?;
        let cleanup = self
            .test_sessions
            .as_mut()
            .map(|plan| plan.end_role(RoleSlot::Backend(index)))
            .transpose();
        let stopped = self.be_processes[index]
            .stop()
            .with_context(|| format!("send SIGTERM to cross-process BE[{index}]"));
        combine_role_cleanup(stopped, cleanup.map(|_| ()))?;
        let expected_eligible = self
            .be_processes
            .iter()
            .enumerate()
            .filter(|(candidate, process)| {
                *candidate != index && process.is_running().unwrap_or(false)
            })
            .count();
        loop {
            let rows = query_frontend_backend_topology(
                &self.target_host,
                self.runtime.fe_http_port,
                topology_io_timeout(remaining_until(deadline, "drain topology query")?),
            )?;
            if rows.iter().filter(|row| row.alive).count() == expected_eligible {
                println!(
                    "cross-process BE[{index}] drain barrier PASS: eligible_backends={expected_eligible}"
                );
                return Ok(());
            }
            if Instant::now() >= deadline {
                bail!(
                    "timed out waiting for BE[{index}] drain to reduce eligible backends to {expected_eligible}; rows={rows:?}"
                );
            }
            thread::sleep(
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100)),
            );
        }
    }

    fn kill_fe(&mut self) -> Result<()> {
        // Keep the original fault hold live until process loss is observed.
        // Closing its session first can return a control error over MySQL
        // before the abrupt crash this operation is meant to inject.
        let stopped = self.fe_process.kill_now().context("kill cross-process FE");
        let cleanup = self
            .test_sessions
            .as_mut()
            .map(|plan| plan.end_role(RoleSlot::Frontend))
            .transpose();
        combine_role_cleanup(stopped, cleanup.map(|_| ()))?;
        println!("killed cross-process FE");
        Ok(())
    }

    fn restart_fe(&mut self) -> Result<()> {
        self.restart_fe_until(Instant::now() + self.startup_timeout)
    }

    fn restart_fe_until(&mut self, deadline: Instant) -> Result<()> {
        self.restart_frontend_until(deadline, None)
    }

    fn restart_fe_with_after_exit_hook(
        &mut self,
        after_exit: &mut dyn FnMut() -> Result<()>,
    ) -> Result<()> {
        self.restart_frontend_until(Instant::now() + self.startup_timeout, Some(after_exit))
    }

    fn writer_exit_observed(&self) -> bool {
        !self.unconfirmed_role_launch
            && self.role_sessions_joined
            && self.native_fault_proxies.writer_exit_observed()
            && self.fe_process.cleanup_settled()
            && self
                .be_processes
                .iter()
                .all(ManagedProcess::cleanup_settled)
    }

    fn shutdown(&mut self) -> Result<()> {
        Self::shutdown(self)
    }
}

impl Drop for CrossProcessCluster {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

fn process_runtime_diagnostics(
    fe_process: &mut ManagedProcess,
    be_processes: &mut [ManagedProcess],
    fe_config_path: &Path,
    be_config_paths: &[PathBuf],
    runtime: &CrossProcessRuntime,
) -> Result<String> {
    process_runtime_diagnostics_with_drained_backends(
        fe_process,
        be_processes,
        fe_config_path,
        be_config_paths,
        runtime,
        false,
    )
}

fn process_runtime_diagnostics_with_drained_backends(
    fe_process: &mut ManagedProcess,
    be_processes: &mut [ManagedProcess],
    fe_config_path: &Path,
    be_config_paths: &[PathBuf],
    runtime: &CrossProcessRuntime,
    allow_drained_backend_exit: bool,
) -> Result<String> {
    if be_processes.len() != runtime.be.len() || be_config_paths.len() != runtime.be.len() {
        bail!(
            "cross-process diagnostic cardinality mismatch: processes={} configs={} endpoints={}",
            be_processes.len(),
            be_config_paths.len(),
            runtime.be.len()
        );
    }

    let mut diagnostics = Vec::with_capacity(be_processes.len() + 1);
    let mut exited = false;
    match fe_process.runtime_diagnostic(
        "FE",
        &format!("http://127.0.0.1:{}/v1/statement", runtime.fe_trino_port),
        fe_config_path,
    ) {
        Ok(diagnostic) => diagnostics.push(diagnostic),
        Err(error) => {
            exited = true;
            diagnostics.push(format!("{error:#}"));
        }
    }
    for (index, ((process, config_path), ports)) in be_processes
        .iter_mut()
        .zip(be_config_paths.iter())
        .zip(runtime.be.iter())
        .enumerate()
    {
        match process.runtime_diagnostic(
            &format!("BE[{index}]"),
            &format!("grpc://127.0.0.1:{}", ports.grpc),
            config_path,
        ) {
            Ok(diagnostic) => diagnostics.push(diagnostic),
            Err(error) => {
                if allow_drained_backend_exit {
                    diagnostics.push(format!("drained {error:#}"));
                } else {
                    exited = true;
                    diagnostics.push(format!("{error:#}"));
                }
            }
        }
    }
    let diagnostics = diagnostics.join("; ");
    if exited {
        bail!("cross-process process exited: {diagnostics}");
    }
    Ok(diagnostics)
}

pub fn build_novarocks_command(binary: &Path, role: &str, config_path: &Path) -> ManagedCommand {
    build_novarocks_command_with_profile(binary, role, config_path, LaunchProfile::FaultScenario)
}

fn build_novarocks_command_with_profile(
    binary: &Path,
    role: &str,
    config_path: &Path,
    launch_profile: LaunchProfile,
) -> ManagedCommand {
    let mut command = ManagedCommand::new(binary);
    if launch_profile == LaunchProfile::Performance {
        // Formal performance children must not inherit unclassified knobs such
        // as logging, allocator, cloud credential, or runtime tuning variables.
        command.env_clear();
    }
    command
        .arg("standalone")
        .arg("--role")
        .arg(role)
        .arg("--etc-dir")
        .arg(config_path)
        .env("NO_PROXY", "127.0.0.1,localhost");
    apply_launch_profile(&mut command, launch_profile);
    command
}

fn apply_launch_profile(command: &mut ManagedCommand, _launch_profile: LaunchProfile) {
    const TEST_ENVIRONMENT: &[&str] = &[
        "NOVAROCKS_ENABLE_TEST_IMV_STATELESS_REBUILD",
        "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_READER_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_WRITER_MARKER",
        "NOVAROCKS_SQL_TEST_FRAGMENT_FAILURE_TRIGGER_FILE",
        "NOVAROCKS_SQL_TEST_QUERY_LIFECYCLE_BACKEND_INDEX",
        "NOVAROCKS_SQL_TEST_NATIVE_REGISTRY_HOLD_TOKEN",
        "NOVAROCKS_SQL_TEST_TASK_PREPARATION_HOLD_TOKEN",
        "NOVAROCKS_SQL_TEST_EMIT_GRPC_FRAGMENT_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_CATALOG_MATERIALIZATION_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_CATALOG_LIFECYCLE_MARKER",
        "NOVAROCKS_SQL_TEST_EMIT_EXCHANGE_SNAPSHOT_MARKER",
        "NOVAROCKS_MVX4_REWRITE_TEST_DIR",
        "NOVAROCKS_MVX4_SCHEDULER_TEST_DIR",
        "NOVAROCKS_STAT2F_MAINTENANCE_TEST_DIR",
        "NOVAROCKS_SQL_TEST_STORAGE_AUTHORITY_CLOSE_ENABLE",
        "NOVAROCKS_PREPARATION_DIAGNOSTIC_SECRET",
        "NOVAROCKS_MEM_1_M07_MYSQL_WRITE_SOCKET",
        "NOVAROCKS_MEM_1_M07_MYSQL_WRITE_NONCE_HEX",
        "NOVAROCKS_MEM_1_M07_CLOSING_PRESSURE_SOCKET",
        "NOVAROCKS_MEM_1_M07_CLOSING_PRESSURE_NONCE_HEX",
        "NOVAROCKS_HMS_LISTING_OBSERVATION_CATALOG",
    ];
    for name in TEST_ENVIRONMENT {
        command.env_remove(name);
    }
    command.env_remove(novarocks_failpoint::QUERY_LIFECYCLE_FAULT_DIR_ENV);
    command.env_remove(novarocks_failpoint::CLEANUP_FAULT_DIR_ENV);
}

struct ProcessLaunch<'a> {
    binary: &'a Path,
    role: &'a str,
    identity_role: &'a str,
    config_path: &'a Path,
    working_directory: Option<&'a Path>,
    marker: &'a str,
    startup_timeout: Duration,
    payload_lifetime: Option<(Instant, Instant)>,
    log_path: PathBuf,
    test_session: Option<&'a Path>,
    child_environment: &'a BTreeMap<String, String>,
    launch_profile: LaunchProfile,
}

fn spawn_novarocks_process(
    launch: ProcessLaunch<'_>,
) -> Result<(ManagedProcess, process_resources::ProcessLaunchIdentity)> {
    let ProcessLaunch {
        binary,
        role,
        identity_role,
        config_path,
        working_directory,
        marker,
        startup_timeout,
        payload_lifetime,
        log_path,
        test_session,
        child_environment,
        launch_profile,
    } = launch;
    let mut command =
        build_novarocks_command_with_profile(binary, role, config_path, launch_profile);
    if let Some(directory) = working_directory {
        command.current_dir(directory);
    }
    if let Some(declaration) = test_session {
        command.arg("--test-session").arg(declaration);
    }
    apply_child_environment(&mut command, child_environment);
    apply_launch_profile(&mut command, launch_profile);
    if let Some((work, complete)) = payload_lifetime {
        command.terminate_at(work, complete);
    }
    let result = ManagedProcess::spawn(
        "novarocks".to_string(),
        command,
        ReadyMarker::StdoutContains(marker.to_string()),
        startup_timeout,
        log_path,
    );
    match result {
        Ok(mut process) => {
            let evidence = observe_role_launch(&process, role, identity_role, config_path)
                .with_context(|| format!("capture {identity_role} process identity after spawn"));
            match evidence {
                Ok(identity) => Ok((process, identity)),
                Err(primary) => {
                    let stopped = process
                        .stop()
                        .context("reap role after startup identity failure");
                    combine_restart_evidence::<(
                        ManagedProcess,
                        process_resources::ProcessLaunchIdentity,
                    )>(Err(primary), stopped)
                }
            }
        }
        Err(error) => Err(map_novarocks_process_error(binary, role, marker, error)),
    }
}

fn observe_role_launch(
    process: &ManagedProcess,
    role: &str,
    identity_role: &str,
    etc_dir: &Path,
) -> Result<process_resources::ProcessLaunchIdentity> {
    let mut identity =
        process_resources::capture_process_launch_identity(identity_role, process.pid())?;
    identity.ready = Some(read_role_ready(process, role, etc_dir)?);
    Ok(identity)
}

fn verify_launched_role_ports(
    identity: &process_resources::ProcessLaunchIdentity,
    http: u16,
    sql: Option<u16>,
    native: Option<(u16, u16)>,
) -> Result<()> {
    let ready = identity
        .ready
        .as_ref()
        .context("role launch omitted READY")?;
    ensure!(
        ready.http_port == http
            && ready.local_sql_port == sql
            && ready.native_data_port.zip(ready.native_control_port) == native,
        "role {} reported different listener ports than its launch input",
        identity.role,
    );
    Ok(())
}

fn read_role_ready(
    process: &ManagedProcess,
    role: &str,
    etc_dir: &Path,
) -> Result<process_resources::RoleDirectoryLaunch> {
    let ready =
        process
            .stdout_log_source()
            .with_bounded_snapshot_reader(u64::MAX, |source, _| {
                for line in BufReader::new(source).lines() {
                    let line = line?;
                    let Some(fields) = line
                        .strip_prefix(novarocks_failpoint::observation_marker::READY)
                        .and_then(|value| value.strip_prefix(' '))
                    else {
                        continue;
                    };
                    let values = fields
                        .split_ascii_whitespace()
                        .filter_map(|field| field.split_once('='))
                        .collect::<BTreeMap<_, _>>();
                    let required = |name| {
                        values
                            .get(name)
                            .copied()
                            .with_context(|| format!("READY missing {name}"))
                    };
                    ensure!(
                        required("role")? == role
                            && required("pid")?.parse::<u32>()? == process.pid(),
                        "READY identifies a different role or PID"
                    );
                    let http_port = required("http_port")?.parse::<u16>()?;
                    let local_sql_port = if role == "fe" {
                        Some(required("trino_port")?.parse::<u16>()?)
                    } else {
                        None
                    };
                    ensure!(
                        http_port != 0 && local_sql_port != Some(0),
                        "READY must publish bound HTTP ports"
                    );
                    return Ok(process_resources::RoleDirectoryLaunch {
                        etc_dir: etc_dir.to_owned(),
                        configuration_sha256: preconfigured_catalog::role_directory_digest(
                            etc_dir,
                        )?,
                        environment: required("environment")?.to_owned(),
                        installation_node_id: required("node_id")?.to_owned(),
                        http_port,
                        local_sql_port,
                        native_data_port: (role == "be")
                            .then(|| required("grpc_port")?.parse().context("BE Data READY port"))
                            .transpose()?,
                        native_control_port: (role == "be")
                            .then(|| {
                                required("control_grpc_port")?
                                    .parse()
                                    .context("BE Control READY port")
                            })
                            .transpose()?,
                    });
                }
                bail!("no READY record in the actual role stdout")
            })?;
    Ok(ready)
}

fn role_payload_lifetime(
    budget: Option<&fixture_run::RunBudget>,
    plan: Option<&ClusterTestSessionPlan>,
) -> Option<(Instant, Instant)> {
    budget.map(|budget| {
        let work = plan.map_or(budget.work_deadline(), |plan| {
            budget.work_deadline().min(plan.deadline())
        });
        (work, budget.deadline())
    })
}

#[cfg(test)]
#[test]
fn role_lifetime_keeps_original_complete_clock_and_only_narrows_work() {
    assert_eq!(role_payload_lifetime(None, None), None);
    let now = Instant::now();
    let epoch = 1_800_000_000_000;
    let identity = fixture_run::ScratchIdentity::create_at(
        "s3://novarocks/lifetime-test",
        epoch,
        "0123456789abcdef0123456789abcdef",
    )
    .unwrap();
    let budget = fixture_run::RunBudget::admit_at(
        fixture_run::FixturePolicy::default(),
        identity,
        600,
        None,
        epoch,
        now,
    )
    .unwrap();
    let complete = budget.deadline();
    assert_eq!(
        role_payload_lifetime(Some(&budget), None),
        Some((now + Duration::from_secs(300), complete))
    );
    let narrowed = budget.with_work_deadline_limit(now + Duration::from_secs(20));
    assert_eq!(
        role_payload_lifetime(Some(&narrowed), None),
        Some((now + Duration::from_secs(20), complete))
    );
}

fn capped_role_startup_timeout(
    configured: Duration,
    plan: Option<&ClusterTestSessionPlan>,
    fixture_deadline: Option<Instant>,
) -> Result<Duration> {
    let configured = match fixture_deadline {
        Some(deadline) => configured.min(remaining_until(deadline, "fixture role startup")?),
        None => configured,
    };
    match plan {
        Some(plan) => Ok(configured.min(remaining_until(
            plan.deadline(),
            "role startup before spawn",
        )?)),
        None => Ok(configured),
    }
}

fn combine_restart_evidence<T>(evidence: Result<T>, exited: Result<()>) -> Result<T> {
    match (evidence, exited) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(evidence), Err(exit)) => bail!("{evidence:#}; settle old role: {exit:#}"),
    }
}

fn combine_role_cleanup(product: Result<()>, controller: Result<()>) -> Result<()> {
    match (product, controller) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
        (Err(product), Err(controller)) => {
            bail!("{product:#}; role test-session cleanup: {controller:#}")
        }
    }
}

fn apply_child_environment(command: &mut ManagedCommand, environment: &BTreeMap<String, String>) {
    command.envs(environment);
}

fn collect_failure_log_redactions(
    fe_environment: &BTreeMap<String, String>,
    be_environments: &[BTreeMap<String, String>],
) -> Result<Arc<[String]>> {
    let mut values = BTreeSet::new();
    for environment in std::iter::once(fe_environment).chain(be_environments.iter()) {
        for (name, value) in environment {
            if value.is_empty() || !sensitive_environment_name(name) {
                continue;
            }
            if value.len() > MAX_FAILURE_LOG_REDACTION_VALUE_BYTES {
                bail!(
                    "sensitive child environment value exceeds failure-log redaction limit: name={name} value_bytes={} max_bytes={MAX_FAILURE_LOG_REDACTION_VALUE_BYTES}",
                    value.len()
                );
            }
            values.insert(value.clone());
        }
    }
    Ok(Arc::from(values.into_iter().collect::<Vec<_>>()))
}

fn sensitive_environment_name(name: &str) -> bool {
    // The exact fixture nonce is private although its key has no generic secret keyword.
    if name == "NOVAROCKS_MEM_1_M07_MYSQL_WRITE_NONCE_HEX" {
        return true;
    }
    let name = name.to_ascii_uppercase();
    [
        "SECRET",
        "PASSWORD",
        "TOKEN",
        "CREDENTIAL",
        "PRIVATE_KEY",
        "ACCESS_KEY",
    ]
    .iter()
    .any(|marker| name.contains(marker))
}

fn merge_safe_config_overlay(
    root: &mut toml::map::Map<String, Value>,
    overlay: &str,
) -> Result<()> {
    let overlay = overlay
        .parse::<Value>()
        .context("parse cross-process config overlay")?;
    let overlay = overlay
        .as_table()
        .context("cross-process config overlay root must be a TOML table")?;
    for key in ["cluster", "state_store"] {
        if overlay.contains_key(key) {
            bail!("cross-process config overlay cannot modify [{key}]");
        }
    }
    if let Some(server) = overlay.get("server").and_then(Value::as_table) {
        for key in server.keys() {
            if !matches!(
                key.as_str(),
                "frontend_drain_timeout_ms" | "frontend_cleanup_timeout_ms"
            ) {
                bail!(
                    "cross-process config overlay cannot modify server.{key}; only frontend drain budgets are scenario-safe"
                );
            }
        }
    }
    if overlay
        .get("standalone_server")
        .and_then(Value::as_table)
        .is_some_and(|table| table.contains_key("mysql_port") || table.contains_key("trino_port"))
    {
        bail!("cross-process config overlay cannot modify frontend listener ports");
    }
    ensure!(
        !(overlay.contains_key("catalog_source") && overlay.contains_key("catalog")),
        "cross-process config overlay cannot combine catalog sources"
    );
    if overlay.contains_key("catalog_source") || overlay.contains_key("catalog") {
        root.remove("catalog_source");
        root.remove("catalog");
    }
    if overlay
        .get("connector")
        .and_then(Value::as_table)
        .is_some_and(|connector| connector.contains_key("credentials"))
    {
        // Credentialed legacy fixtures still select their original runtime
        // through P09. Their replacement uses an explicit role catalog input.
        root.remove("catalog");
    }
    if overlay.contains_key("catalog")
        && let Some(connector) = root.get_mut("connector").and_then(Value::as_table_mut)
    {
        connector.remove("credentials");
    }
    merge_toml_table(root, overlay);
    Ok(())
}

fn merge_toml_table(
    target: &mut toml::map::Map<String, Value>,
    overlay: &toml::map::Map<String, Value>,
) {
    for (key, value) in overlay {
        match (target.get_mut(key), value) {
            (Some(Value::Table(target)), Value::Table(overlay)) => {
                merge_toml_table(target, overlay);
            }
            _ => {
                target.insert(key.clone(), value.clone());
            }
        }
    }
}

fn role_catalog_directory(runtime: &Path, role: ClusterProcessRole, index: usize) -> PathBuf {
    let roles = runtime.join("roles");
    match role {
        ClusterProcessRole::Fe => roles.join("fe"),
        ClusterProcessRole::Be => roles.join(format!("be-{index}")),
    }
}

fn bind_role_catalog_config(rendered: String, fixture: Option<&Path>) -> Result<String> {
    let Some(fixture) = fixture else {
        return Ok(rendered);
    };
    let mut config: toml::Table = toml::from_str(&rendered)?;
    let role_catalog = config
        .get_mut("catalog")
        .and_then(Value::as_table_mut)
        .context("fixture role config requires local catalog management")?;
    let path = role_catalog
        .get("config_dir")
        .and_then(Value::as_str)
        .context("fixture role config requires its prepared catalog directory")?;
    ensure!(
        Path::new(path) == fixture.join("catalog"),
        "fixture role catalog directory differs from its prepared input"
    );
    role_catalog.insert("config_dir".to_owned(), Value::String("catalog".to_owned()));
    toml::to_string(&config).context("serialize frozen role catalog config")
}

pub fn stage_role_catalogs(role_root: &Path, fixture: &Path) -> Result<()> {
    for relative in [
        "catalog",
        "novarocks/catalog",
        "novarocks/catalog-extensions",
    ] {
        let source = match fs::read_dir(fixture.join(relative)) {
            Ok(source) => source,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error).context("read fixture catalog sidecars"),
        };
        let destination = role_root.join(relative);
        fs::create_dir_all(&destination)?;
        for entry in source {
            let entry = entry?;
            ensure!(
                entry.file_type()?.is_file(),
                "fixture catalog sidecars must be regular files"
            );
            fs::copy(entry.path(), destination.join(entry.file_name()))?;
        }
    }
    Ok(())
}

fn resolve_be_environments(
    common: &BTreeMap<String, String>,
    overrides: &BTreeMap<usize, BTreeMap<String, String>>,
    cluster_size: usize,
) -> Result<Vec<BTreeMap<String, String>>> {
    for index in overrides.keys() {
        if *index >= cluster_size {
            bail!(
                "BE environment override index {index} is out of bounds for cross-process cluster with {cluster_size} BE(s)"
            );
        }
    }
    Ok((0..cluster_size)
        .map(|index| {
            let mut environment = common.clone();
            if let Some(index_overrides) = overrides.get(&index) {
                environment.extend(index_overrides.clone());
            }
            environment
        })
        .collect())
}

fn validate_be_config_overrides<T>(
    overrides: &BTreeMap<usize, T>,
    cluster_size: usize,
) -> Result<()> {
    for index in overrides.keys() {
        if *index >= cluster_size {
            bail!(
                "BE config overlay index {index} is out of bounds for cross-process cluster with {cluster_size} BE(s)"
            );
        }
    }
    Ok(())
}

fn next_fragment_failure_token(index: usize) -> String {
    static NEXT_TOKEN: AtomicU64 = AtomicU64::new(1);
    let sequence = NEXT_TOKEN.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{}-{index}-{nanos}-{sequence}", std::process::id())
}

fn fragment_failure_release_path(trigger_path: &Path) -> PathBuf {
    trigger_path.with_extension("release")
}

fn remove_fragment_failure_file(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn publish_fragment_failure_token(trigger_path: &Path, token: &str) -> Result<()> {
    let staging_path = trigger_path.with_extension(format!("arming-{token}"));
    let mut staging = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staging_path)
        .with_context(|| {
            format!(
                "create fragment executor failure staging file {}",
                staging_path.display()
            )
        })?;
    if let Err(error) = staging.write_all(token.as_bytes()) {
        let _ = fs::remove_file(&staging_path);
        return Err(error).with_context(|| {
            format!(
                "write fragment executor failure token to staging file {}",
                staging_path.display()
            )
        });
    }
    drop(staging);

    if let Err(error) = fs::hard_link(&staging_path, trigger_path) {
        let _ = fs::remove_file(&staging_path);
        return Err(error).with_context(|| {
            format!(
                "publish fragment executor failure trigger {}",
                trigger_path.display()
            )
        });
    }
    let _ = fs::remove_file(staging_path);
    Ok(())
}

fn publish_query_lifecycle_fault_token(
    trigger_path: &Path,
    token: &str,
    contents: &[u8],
) -> Result<()> {
    let staging_path = trigger_path.with_extension(format!("arming-{token}"));
    let mut staging = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&staging_path)
        .with_context(|| {
            format!(
                "create query lifecycle fault staging file {}",
                staging_path.display()
            )
        })?;
    if let Err(error) = staging.write_all(contents) {
        let _ = fs::remove_file(&staging_path);
        return Err(error).with_context(|| {
            format!(
                "write query lifecycle fault token to staging file {}",
                staging_path.display()
            )
        });
    }
    drop(staging);
    if let Err(error) = fs::hard_link(&staging_path, trigger_path) {
        let _ = fs::remove_file(&staging_path);
        return Err(error).with_context(|| {
            format!(
                "publish query lifecycle fault trigger {}",
                trigger_path.display()
            )
        });
    }
    let _ = fs::remove_file(staging_path);
    Ok(())
}

fn map_novarocks_process_error(
    binary: &Path,
    role: &str,
    marker: &str,
    error: anyhow::Error,
) -> anyhow::Error {
    if format!("{error:#}").starts_with("spawn novarocks;") {
        return error.context(format!("spawn novarocks {role} from {}", binary.display()));
    }
    managed_novarocks_startup_error(marker, error)
}

fn managed_novarocks_startup_error(marker: &str, error: anyhow::Error) -> anyhow::Error {
    let message = format!("{error:#}");
    anyhow::anyhow!(format_startup_failure(marker, &message, &message))
}

pub fn startup_timeout_from_env(raw: Option<&str>) -> Duration {
    let timeout_secs = raw
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .filter(|secs| *secs > 0)
        .unwrap_or(120);
    bounded_backend_topology_timeout(Duration::from_secs(timeout_secs))
}

struct ReservedBePorts {
    http: ReservedTcpPort,
    grpc: ReservedTcpPort,
    control_grpc: ReservedTcpPort,
}

struct ReservedRuntimePorts {
    be_ports: Vec<ReservedBePorts>,
    fe_http_port: ReservedTcpPort,
    fe_grpc_port: ReservedTcpPort,
    fe_trino_port: ReservedTcpPort,
}

impl ReservedRuntimePorts {
    fn runtime(&self) -> CrossProcessRuntime {
        CrossProcessRuntime {
            be: self
                .be_ports
                .iter()
                .map(|ports| BePorts {
                    http: ports.http.port(),
                    grpc: ports.grpc.port(),
                    control_grpc: ports.control_grpc.port(),
                })
                .collect(),
            fe_http_port: self.fe_http_port.port(),
            fe_grpc_port: self.fe_grpc_port.port(),
            fe_trino_port: self.fe_trino_port.port(),
        }
    }

    fn new(cluster_size: usize) -> Result<Self> {
        assert!(cluster_size >= 1, "cluster_size must be >= 1");
        let mut be_ports = Vec::with_capacity(cluster_size);
        for _ in 0..cluster_size {
            be_ports.push(ReservedBePorts {
                http: ReservedTcpPort::new()?,
                grpc: ReservedTcpPort::new()?,
                control_grpc: ReservedTcpPort::new()?,
            });
        }
        Ok(Self {
            be_ports,
            fe_http_port: ReservedTcpPort::new()?,
            fe_grpc_port: ReservedTcpPort::new()?,
            fe_trino_port: ReservedTcpPort::new()?,
        })
    }
}

fn format_startup_failure(marker: &str, message: &str, stderr: &str) -> String {
    if is_bind_conflict(stderr) {
        format!(
            "{message}; probable port bind conflict while starting cross-process mode. Retry the run or inspect processes already using the reserved ports (readiness marker `{marker}`)."
        )
    } else {
        format!("{message} (readiness marker `{marker}`)")
    }
}

fn is_bind_conflict(stderr: &str) -> bool {
    let stderr = stderr.to_ascii_lowercase();
    stderr.contains("address already in use")
        || stderr.contains("addrinuse")
        || stderr.contains("eaddrinuse")
        || stderr.contains("os error 48")
        || (stderr.contains("bind") && stderr.contains("in use"))
}

/// Destroy the FE durable SQLite StateStore of one launch runtime directory and
/// return the files that were actually removed.
///
/// Every candidate path is `runtime_dir` joined with a literal file name, so
/// this can never reach outside the launch it was handed. A file that is
/// already absent is already destroyed and is not an error.
fn remove_fe_state_store(runtime_dir: &Path, fe_config_path: &Path) -> Result<Vec<PathBuf>> {
    require_local_fe_state_store(runtime_dir, fe_config_path)?;
    let mut removed = Vec::new();
    for suffix in FE_STATE_STORE_FILE_SUFFIXES {
        let path = runtime_dir.join(format!("{FE_STATE_STORE_FILE_NAME}{suffix}"));
        match fs::remove_file(&path) {
            Ok(()) => removed.push(path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| {
                    format!("remove FE durable state store file {}", path.display())
                });
            }
        }
    }
    Ok(removed)
}

fn require_local_fe_state_store(runtime_dir: &Path, fe_config_path: &Path) -> Result<()> {
    // A wipe that destroys nothing is indistinguishable from a wipe that
    // worked, so a caller asserting "the FE lost every durable record" would
    // pass while the records were still there. Only the SQLite provider keeps
    // its store in this directory; refuse rather than quietly no-op if the
    // launched FE owns its durable state somewhere this function cannot reach.
    let sidecar = fe_config_path.join("novarocks.properties");
    let rendered =
        fs::read_to_string(&sidecar).with_context(|| format!("read {}", sidecar.display()))?;
    let expected = preconfigured_catalog::java_properties(&BTreeMap::from([(
        "novarocks.state-store.path".to_owned(),
        runtime_dir
            .join(FE_STATE_STORE_FILE_NAME)
            .to_str()
            .context("SQLite path must be UTF-8")?
            .to_owned(),
    )]));
    let configured = rendered
        .lines()
        .rev()
        .find(|line| line.starts_with("novarocks.state-store.path="));
    ensure!(
        configured == Some(expected.trim_end()),
        "FE SQLite config {} does not name its launch-owned database",
        fe_config_path.display()
    );
    Ok(())
}

fn observe_fe_state_store(runtime_dir: &Path) -> Result<FeStateStoreFiles> {
    let [main, wal, shared_memory] = FE_STATE_STORE_FILE_SUFFIXES.map(|suffix| {
        let path = runtime_dir.join(format!("{FE_STATE_STORE_FILE_NAME}{suffix}"));
        match fs::symlink_metadata(&path) {
            Ok(metadata) => {
                ensure!(
                    metadata.is_file(),
                    "FE SQLite file is not regular: {}",
                    path.display()
                );
                Ok(Some(metadata.len()))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error)
                .with_context(|| format!("observe offline FE SQLite file {}", path.display())),
        }
    });
    Ok(FeStateStoreFiles {
        main_bytes: main?,
        wal_bytes: wal?,
        shared_memory_bytes: shared_memory?,
    })
}

fn create_runtime_dir(runtime_root: &Path) -> Result<PathBuf> {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let path = runtime_root.join(format!("{}_{}", std::process::id(), nanos));
    fs::create_dir_all(&path).with_context(|| format!("create {}", path.display()))?;
    Ok(path)
}

fn table_mut<'a>(
    table: &'a mut toml::map::Map<String, Value>,
    key: &str,
) -> &'a mut toml::map::Map<String, Value> {
    if !matches!(table.get(key), Some(Value::Table(_))) {
        table.insert(key.to_string(), Value::Table(Default::default()));
    }
    table
        .get_mut(key)
        .and_then(Value::as_table_mut)
        .expect("table inserted")
}

#[cfg(test)]
mod tests {
    #[test]
    fn actual_role_build_output_survives_successful_runtime_removal() {
        let runtime = tempfile::tempdir().unwrap();
        let stdout = b"{\"schema_version\":1,\"fixture_only\":true}\n";
        let stderr = [0xff_u8, b'\n'];
        std::fs::write(runtime.path().join("fe.build-info.json"), stdout).unwrap();
        std::fs::write(runtime.path().join("fe.build-info.stderr.log"), stderr).unwrap();
        std::fs::write(
            runtime.path().join("fe.build-info.exit.json"),
            br#"{"actual_exit":"exit status: 0"}"#,
        )
        .unwrap();
        let mut capture = super::RoleBuildInformationEvidence::default();
        capture.retain(runtime.path()).unwrap();
        let removed = runtime.path().to_path_buf();
        runtime.close().unwrap();
        assert!(!removed.exists());
        // Repeated shutdown/evidence does not reopen the removed directory.
        capture.retain(&removed).unwrap();
        let record = capture.value(&removed).unwrap();
        assert_eq!(
            record[0]["raw_stdout"],
            std::str::from_utf8(stdout).unwrap()
        );
        assert_eq!(record[0]["raw_stderr_bytes"], serde_json::json!([255, 10]));
        assert_eq!(record[0]["actual_exit"]["actual_exit"], "exit status: 0");
        assert!(record[0]["build_info"]["fixture_only"].as_bool().unwrap());
    }

    #[test]
    fn incomplete_role_capture_fails_without_discarding_original_output() {
        let runtime = tempfile::tempdir().unwrap();
        let output = runtime.path().join("be-0.build-info.json");
        std::fs::write(&output, b"{}").unwrap();
        let mut capture = super::RoleBuildInformationEvidence::default();
        assert!(capture.retain(runtime.path()).is_err());
        assert!(capture.0.is_none());
        assert_eq!(std::fs::read(output).unwrap(), b"{}");
    }
    use super::*;
    use std::collections::VecDeque;
    use std::ffi::OsStr;
    use std::fs;

    #[test]
    fn failure_log_redactions_include_only_sensitive_child_environment_values() {
        let fe = BTreeMap::from([
            ("AWS_SECRET_ACCESS_KEY".to_string(), "fe-secret".to_string()),
            ("VISIBLE_SETTING".to_string(), "visible".to_string()),
        ]);
        let bes = vec![BTreeMap::from([(
            "SERVICE_TOKEN".to_string(),
            "be-token".to_string(),
        )])];

        let redactions = collect_failure_log_redactions(&fe, &bes).expect("collect redactions");
        assert!(redactions.iter().any(|value| value == "fe-secret"));
        assert!(redactions.iter().any(|value| value == "be-token"));
        assert!(!redactions.iter().any(|value| value == "visible"));
    }

    #[test]
    fn failure_log_redactions_reject_an_oversized_sensitive_value() {
        let oversized = "s".repeat(MAX_FAILURE_LOG_REDACTION_VALUE_BYTES + 1);
        let fe = BTreeMap::from([("SERVICE_TOKEN".to_string(), oversized.clone())]);

        let error = collect_failure_log_redactions(&fe, &[])
            .expect_err("oversized sensitive values must fail cluster construction");
        let message = format!("{error:#}");
        assert!(message.contains("name=SERVICE_TOKEN"), "{message}");
        assert!(
            message.contains(&format!(
                "value_bytes={}",
                MAX_FAILURE_LOG_REDACTION_VALUE_BYTES + 1
            )),
            "{message}"
        );
        assert!(!message.contains(&oversized), "error must not reveal value");
    }

    #[test]
    fn failure_log_capture_executes_known_value_redaction_before_handoff() {
        let redactions = Arc::<[String]>::from(["raw-secret".to_string()]);
        let sources = ServerFailureLogSources {
            backend_count: 1,
            logs: vec![ServerFailureLogSource::inline(
                "fe.log".to_string(),
                "prefix raw-secret suffix".to_string(),
                128,
                redactions,
            )],
        };

        let captured = sources.capture(128).expect("capture redacted log");
        assert_eq!(captured.logs[0].contents, "prefix <redacted> suffix");
        assert!(!captured.logs[0].contents.contains("raw-secret"));
    }

    #[test]
    fn exact_mysql_nonce_is_redacted_before_failure_artifact_handoff() {
        // Synthetic fixed canary only: never read the real private fixture environment.
        const CANARY: &str = "0123456789abcdef0123456789abcdef";
        let fe = BTreeMap::from([
            (
                "NOVAROCKS_MEM_1_M07_MYSQL_WRITE_NONCE_HEX".into(),
                CANARY.into(),
            ),
            ("VISIBLE_SETTING".into(), "visible".into()),
        ]);
        let redactions = collect_failure_log_redactions(&fe, &[]).unwrap();
        assert_eq!(redactions.as_ref(), &[CANARY.to_string()]);
        assert!(!sensitive_environment_name("UNRELATED_NONCE_HEX"));
        let sources = ServerFailureLogSources {
            backend_count: 3,
            logs: vec![ServerFailureLogSource::inline(
                "fe.log".into(),
                format!("visible before={CANARY} after"),
                256,
                redactions,
            )],
        };
        let captured = sources.capture(256).unwrap();
        assert_eq!(captured.logs[0].contents, "visible before=<redacted> after");
        let artifact = serde_json::json!({
            "backend_count": captured.backend_count,
            "logs": [{ "name": captured.logs[0].name,
                "original_bytes": captured.logs[0].original_bytes,
                "contents": captured.logs[0].contents }],
        })
        .to_string();
        assert!(!artifact.contains(CANARY));
        assert!(artifact.contains("<redacted>"));
        assert!(artifact.contains("visible"));
    }

    #[test]
    fn failure_log_capture_redacts_a_secret_crossing_the_nominal_tail_boundary() {
        const MAX_TAIL_BYTES: usize = 128;
        let secret = "boundary-sensitive-token";
        let suffix = "x".repeat(MAX_TAIL_BYTES - 12);
        let redactions = Arc::<[String]>::from([secret.to_string()]);
        let sources = ServerFailureLogSources {
            backend_count: 1,
            logs: vec![ServerFailureLogSource::inline(
                "fe.log".to_string(),
                format!("prefix-{secret}{suffix}"),
                MAX_TAIL_BYTES,
                redactions,
            )],
        };

        let captured = sources
            .capture(MAX_TAIL_BYTES)
            .expect("capture boundary-redacted log");
        let contents = &captured.logs[0].contents;
        assert!(contents.len() <= MAX_TAIL_BYTES);
        assert!(contents.contains("<redacted>"), "{contents}");
        assert!(!contents.contains(secret), "{contents}");
        assert!(!contents.contains("token"), "{contents}");
    }

    #[test]
    fn failure_log_capture_redacts_longest_prefix_related_value_first() {
        let redactions = Arc::<[String]>::from(["abc".to_string(), "abcdef".to_string()]);
        let sources = ServerFailureLogSources {
            backend_count: 1,
            logs: vec![ServerFailureLogSource::inline(
                "fe.log".to_string(),
                "prefix abcdef suffix".to_string(),
                128,
                redactions,
            )],
        };

        let captured = sources
            .capture(128)
            .expect("capture prefix-related secrets");
        assert_eq!(captured.logs[0].contents, "prefix <redacted> suffix");
        assert!(!captured.logs[0].contents.contains("def"));
    }

    #[test]
    fn failure_log_capture_bounds_lossy_invalid_utf8_to_the_final_budget() {
        const MAX_TAIL_BYTES: usize = 128;
        let mut bytes = vec![0xff; MAX_TAIL_BYTES * 4];
        bytes.extend_from_slice(b"terminal");
        let sources = ServerFailureLogSources {
            backend_count: 1,
            logs: vec![ServerFailureLogSource::inline_bytes(
                "fe.log".to_string(),
                bytes,
                MAX_TAIL_BYTES,
                Arc::from([]),
            )],
        };

        let captured = sources
            .capture(MAX_TAIL_BYTES)
            .expect("capture invalid UTF-8 log");
        let contents = &captured.logs[0].contents;
        assert!(contents.len() <= MAX_TAIL_BYTES);
        assert!(contents.ends_with("terminal"), "{contents}");
    }

    #[test]
    fn ordinary_command_scrubs_connector_markers_without_implicit_build_activation() {
        let command = build_novarocks_command(
            Path::new("/tmp/novarocks"),
            "fe",
            Path::new("/tmp/novarocks-fe.toml"),
        );
        for marker in [
            "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_READER_MARKER",
            "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_WRITER_MARKER",
        ] {
            let marker_is_set = command
                .get_envs()
                .any(|(name, value)| name == OsStr::new(marker) && value == Some(OsStr::new("1")));

            assert!(!marker_is_set, "{marker}");
            assert!(
                command
                    .get_envs()
                    .any(|(name, value)| name == OsStr::new(marker) && value.is_none()),
                "inherited marker authority must be explicitly removed: {marker}"
            );
        }
    }

    #[test]
    fn performance_command_removes_every_fault_and_test_environment() {
        let mut command = build_novarocks_command_with_profile(
            Path::new("/tmp/novarocks"),
            "fe",
            Path::new("/tmp/novarocks-fe.toml"),
            LaunchProfile::Performance,
        );
        for name in [
            "NOVAROCKS_ENABLE_TEST_IMV_STATELESS_REBUILD",
            "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_READER_MARKER",
            "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_WRITER_MARKER",
            "NOVAROCKS_SQL_TEST_FRAGMENT_FAILURE_TRIGGER_FILE",
            "NOVAROCKS_SQL_TEST_QUERY_LIFECYCLE_BACKEND_INDEX",
            novarocks_failpoint::QUERY_LIFECYCLE_FAULT_DIR_ENV,
            novarocks_failpoint::CLEANUP_FAULT_DIR_ENV,
        ] {
            command.env(name, "must-be-removed");
        }
        apply_launch_profile(&mut command, LaunchProfile::Performance);

        for name in [
            "NOVAROCKS_ENABLE_TEST_IMV_STATELESS_REBUILD",
            "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_READER_MARKER",
            "NOVAROCKS_SQL_TEST_EMIT_CONNECTOR_WRITER_MARKER",
            "NOVAROCKS_SQL_TEST_FRAGMENT_FAILURE_TRIGGER_FILE",
            "NOVAROCKS_SQL_TEST_QUERY_LIFECYCLE_BACKEND_INDEX",
            novarocks_failpoint::QUERY_LIFECYCLE_FAULT_DIR_ENV,
            novarocks_failpoint::CLEANUP_FAULT_DIR_ENV,
        ] {
            let is_set = command
                .get_envs()
                .any(|(candidate, value)| candidate == OsStr::new(name) && value.is_some());
            assert!(!is_set, "{name}");
        }
    }

    #[test]
    fn launch_profile_parser_is_closed() {
        assert_eq!(
            "fault-scenario".parse::<LaunchProfile>(),
            Ok(LaunchProfile::FaultScenario)
        );
        assert_eq!(
            "performance".parse::<LaunchProfile>(),
            Ok(LaunchProfile::Performance)
        );
        assert!("benchmark".parse::<LaunchProfile>().is_err());
    }

    fn lifecycle_debug_json(execution_id: &str) -> serde_json::Value {
        let mut value = serde_json::json!({
            "execution_id": execution_id,
            "runtime_filter": {
                "kind": "available",
                "participants": [{
                    "participant": { "process_id": "018f8bcb-0000-7000-8000-000000000001" },
                    "telemetry": {
                        "kind": "available",
                        "channels": [{
                            "channel_binding_id": 1,
                            "channel_id": 2,
                            "install_state": "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_INSTALL_STATE_V1_INSTALLED",
                            "terminal_state": "QUERY_TERMINAL_RUNTIME_FILTER_CHANNEL_TERMINAL_STATE_V1_COMPLETED",
                            "latest_published_logical_version": 3,
                            "published_count": 4,
                            "completed_count": 1,
                            "unavailable_count": 0,
                            "cancelled_count": 0
                        }],
                        "producer_streams": [{
                            "channel_binding_id": 1,
                            "channel_id": 2,
                            "producer_task_key": { "high": 9, "low": 10 },
                            "partition_id": 3,
                            "latest_accepted_sequence": 0,
                            "accepted_count": 1,
                            "duplicate_count": 2,
                            "stale_count": 0,
                            "conflict_count": 0,
                            "resource_limit_count": 0
                        }],
                        "transport_routes": [{
                            "channel_binding_id": 1,
                            "channel_id": 2,
                            "route_edge_id": 13,
                            "sent_count": 1,
                            "sent_bytes": 17,
                            "retried_count": 1,
                            "retried_bytes": 17,
                            "acked_count": 1,
                            "acked_bytes": 17,
                            "fail_open_count": 0,
                            "fail_open_bytes": 0
                        }],
                        "consumers": [{
                            "channel_binding_id": 1,
                            "channel_id": 2,
                            "consumer_binding_id": 5,
                            "task_key": { "high": 19, "low": 20 },
                            "latest_delivered_logical_version": 3,
                            "latest_applied_logical_version": 3,
                            "subscription_terminal": "QUERY_TERMINAL_RUNTIME_FILTER_SUBSCRIPTION_TERMINAL_V1_COMPLETED",
                            "row_evaluations": 100,
                            "input_rows": 100,
                            "output_rows": 20,
                        }]
                    }
                }],
                "totals": {
                    "kind": "available",
                    "channels": { "count": 1, "published_count": 4, "completed_count": 1, "unavailable_count": 0, "cancelled_count": 0 },
                    "producer_streams": { "count": 1, "accepted_count": 1, "duplicate_count": 2, "stale_count": 0, "conflict_count": 0, "resource_limit_count": 0 },
                    "transport_routes": { "count": 1, "sent_count": 1, "sent_bytes": 17, "retried_count": 1, "retried_bytes": 17, "acked_count": 1, "acked_bytes": 17, "fail_open_count": 0, "fail_open_bytes": 0 },
                    "consumers": {
                        "count": 1, "row_evaluations": 100, "input_rows": 100, "output_rows": 20
                    }
                }
            },
        });
        value["query_process_namespace"] = serde_json::json!("0x000000000000000b");
        value["query_local_sequence"] = serde_json::json!(12);
        value["query_attempt_id"] = serde_json::json!(13);
        value
    }

    fn decode_lifecycle_debug_json(value: serde_json::Value) -> QueryLifecycleStructuredSnapshot {
        let wire = serde_json::from_value(value).expect("decode lifecycle debug wire");
        decode_query_lifecycle_structured_snapshot(wire)
            .expect("decode lifecycle debug snapshot")
            .expect("debug endpoint returns a snapshot")
    }

    #[test]
    fn statement_terminal_observation_preserves_complete_fact_and_refuses_partial_inputs() {
        use novarocks_execution_contract::failure::{
            FailureClass, FailureFact, FailureReason, ResourceDimension, ResourceFacts, domain,
        };
        use prost::Message;
        use std::num::NonZeroU16;
        let fact = FailureFact::new(
            FailureClass::Resource,
            FailureReason::new(domain::MEMORY, NonZeroU16::new(8).unwrap()),
        )
        .with_resource(ResourceFacts {
            request_scope: None,
            constraint_scope: None,
            dimension: ResourceDimension::Bytes,
            requested: Some(64),
            required_growth: None,
            limit: Some(1),
            live: Some(0),
            committed: Some(64),
        });
        let mut value = lifecycle_debug_json("11:12:13");
        value["failure_fact"] = serde_json::json!(
            novarocks_task_codec::status::encode_failure_fact(fact).encode_to_vec()
        );
        value["failure_detail"] = serde_json::json!("original bounded author detail");
        value["failure_site"] = serde_json::json!({"kind":"coordinator"});
        value["worker_participations_converged"] = serde_json::json!(true);
        let observed = decode_lifecycle_debug_json(value.clone());
        assert_eq!(observed.failure_fact, Some(fact));
        assert_eq!(
            observed.failure_site,
            Some(QueryLifecycleFailureSite::Coordinator)
        );
        assert_eq!(
            observed.failure_detail.as_deref(),
            Some("original bounded author detail")
        );
        assert!(observed.worker_participations_converged);
        for field in ["failure_fact", "failure_detail", "failure_site"] {
            let mut missing = value.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                decode_query_lifecycle_structured_snapshot(
                    serde_json::from_value(missing).unwrap()
                )
                .is_err()
            );
        }
        let mut bad = value.clone();
        bad["failure_site"] = serde_json::json!({"kind":"task","identity":[],"phase":"execution"});
        assert!(
            decode_query_lifecycle_structured_snapshot(serde_json::from_value(bad).unwrap())
                .is_err()
        );
        let mut bad = value;
        bad["failure_fact"] = serde_json::json!(vec![0u8; 513]);
        assert!(
            decode_query_lifecycle_structured_snapshot(serde_json::from_value(bad).unwrap())
                .is_err()
        );
    }

    fn statement_observation_json() -> serde_json::Value {
        serde_json::json!({
            "schema_version": 1,
            "run_token": "query-on",
            "work_id": "client-query:20261029_120000_00001_abcde:1:5",
            "logical_execution_id": "11:12",
            "execution_id": "11:12:13",
            "query_process_namespace": "0x000000000000000b",
            "query_local_sequence": 12,
            "attempt_id": 13,
            "snapshot": lifecycle_debug_json("11:12:13"),
        })
    }

    fn installed_root_json(installed: bool) -> serde_json::Value {
        let mut value = statement_observation_json();
        value["snapshot"] = serde_json::Value::Null;
        value["root_status"] = serde_json::json!({
            "execution_id":"11:12:13", "stage_id":2, "task_id":3,
            "backend_process_id":novarocks_types::BackendProcessId::new_v7().to_string(),
            "installed":installed, "status_version":7,
        });
        value
    }

    #[test]
    fn root_installation_requires_the_actual_installed_bit_without_a_terminal_snapshot() {
        let target = StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into());
        let pending = installed_root_json(false);
        assert!(
            decode_installed_statement_root(
                "query-on",
                &target,
                serde_json::from_value(pending).unwrap()
            )
            .unwrap()
            .is_none()
        );
        let value = installed_root_json(true);
        let root = decode_installed_statement_root(
            "query-on",
            &target,
            serde_json::from_value(value.clone()).unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(root.root.stage_id().get(), 2);
        assert_eq!(root.root.task_id().get(), 3);
        assert_eq!(
            root.root.backend_process_id().to_string(),
            value["root_status"]["backend_process_id"].as_str().unwrap()
        );
        assert_eq!(root.status_version.get(), 7);
        assert_eq!(root.root.query_execution_id().attempt_id().get(), 13);
        let mut absent = value;
        absent["root_status"] = serde_json::Value::Null;
        assert!(
            decode_installed_statement_root(
                "query-on",
                &target,
                serde_json::from_value(absent).unwrap()
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn root_installation_rejects_foreign_unbound_or_incomplete_facts() {
        let target = StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into());
        let original = installed_root_json(true);
        assert!(
            decode_installed_statement_root(
                "foreign",
                &target,
                serde_json::from_value(original.clone()).unwrap()
            )
            .is_err()
        );
        for (field, changed) in [
            ("execution_id", serde_json::json!("11:12:14")),
            ("stage_id", serde_json::json!(0)),
            ("task_id", serde_json::json!(0)),
            ("status_version", serde_json::json!(0)),
            (
                "backend_process_id",
                serde_json::json!("00000000-0000-0000-0000-000000000000"),
            ),
        ] {
            let mut value = original.clone();
            value["root_status"][field] = changed;
            assert!(
                decode_installed_statement_root(
                    "query-on",
                    &target,
                    serde_json::from_value(value).unwrap()
                )
                .is_err(),
                "{field}"
            );
        }
        let mut unbound = original.clone();
        for field in [
            "work_id",
            "logical_execution_id",
            "execution_id",
            "query_process_namespace",
            "query_local_sequence",
            "attempt_id",
        ] {
            unbound[field] = serde_json::Value::Null;
        }
        assert!(
            decode_installed_statement_root(
                "query-on",
                &target,
                serde_json::from_value(unbound).unwrap()
            )
            .is_err()
        );
        let mut incomplete = original;
        incomplete["root_status"]
            .as_object_mut()
            .unwrap()
            .remove("installed");
        assert!(serde_json::from_value::<StatementLifecycleObservationWire>(incomplete).is_err());
    }

    #[test]
    fn installed_root_keeps_the_exact_client_query_target_on_every_observation() {
        let query = "20261029_120000_00001_abcde";
        let target = StatementObservationTarget::ClientQuery(query.into());
        let mut value = installed_root_json(true);
        value["work_id"] = serde_json::json!(format!("client-query:{query}:1:5"));
        for _ in 0..2 {
            let observed = decode_installed_statement_root(
                "query-on",
                &target,
                serde_json::from_value(value.clone()).unwrap(),
            )
            .unwrap()
            .unwrap();
            assert_eq!(observed.root.query_execution_id().attempt_id().get(), 13);
            assert_eq!(observed.status_version.get(), 7);
        }
        // A matching root does not confer attribution to another public query
        // or to a legacy connection target with the same numeric suffix.
        for foreign in [
            "client-query:20261029_120000_00002_abcde:1:5",
            "statement:7:1:5",
        ] {
            let mut changed = value.clone();
            changed["work_id"] = serde_json::json!(foreign);
            assert!(
                decode_installed_statement_root(
                    "query-on",
                    &target,
                    serde_json::from_value(changed).unwrap(),
                )
                .is_err()
            );
        }
        value["attempt_id"] = serde_json::json!(14);
        value["execution_id"] = serde_json::json!("11:12:14");
        assert!(
            decode_installed_statement_root(
                "query-on",
                &target,
                serde_json::from_value(value).unwrap(),
            )
            .is_err()
        );
    }

    #[test]
    fn statement_ownership_precedes_attempt_completion_and_does_not_drain() {
        let query = "20261029_120000_00001_abcde";
        let target = StatementObservationTarget::ClientQuery(query.into());
        let mut value = serde_json::json!({
            "schema_version": 1,
            "run_token": "query-on",
            "work_id": null,
            "logical_execution_id": null,
            "execution_id": null,
            "query_process_namespace": null,
            "query_local_sequence": null,
            "attempt_id": null,
            "snapshot": null,
        });
        let pending = serde_json::from_value(value.clone()).unwrap();
        assert!(!statement_binding_is_owned("query-on", &target, &pending).unwrap());
        assert!(statement_binding_is_owned("foreign-token", &target, &pending).is_err());
        value["work_id"] = serde_json::json!(format!("client-query:{query}:7:3"));
        let owned = serde_json::from_value(value.clone()).unwrap();
        assert!(statement_binding_is_owned("query-on", &target, &owned).unwrap());
        // Repeated observations leave the original binding available. No
        // logical query or terminal convergence snapshot exists at this point.
        assert!(statement_binding_is_owned("query-on", &target, &owned).unwrap());
        value["work_id"] = serde_json::json!("client-query:20261029_120000_00002_abcde:7:3");
        assert!(
            statement_binding_is_owned(
                "query-on",
                &target,
                &serde_json::from_value(value.clone()).unwrap()
            )
            .is_err()
        );
        value["work_id"] = serde_json::Value::Null;
        value["logical_execution_id"] = serde_json::json!("11:12");
        assert!(
            statement_binding_is_owned(
                "query-on",
                &target,
                &serde_json::from_value(value).unwrap()
            )
            .is_err()
        );
    }

    #[test]
    fn statement_token_is_extracted_only_from_the_exact_authenticated_binding() {
        let query = "20261029_120000_00001_abcde";
        let target = StatementObservationTarget::ClientQuery(query.into());
        let mut value = statement_observation_json();
        value["work_id"] = serde_json::json!(format!("client-query:{query}:1:5"));
        let wire = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(
            validate_statement_observation_binding("query-on", &target, &wire).unwrap(),
            (1, 5),
        );
        for (field, replacement) in [
            ("run_token", serde_json::json!("foreign")),
            (
                "work_id",
                serde_json::json!("client-query:20261029_120000_00002_abcde:1:5"),
            ),
            ("work_id", serde_json::json!("statement:7:1:5")),
            (
                "work_id",
                serde_json::json!(format!("client-query:{query}:0:5")),
            ),
            (
                "work_id",
                serde_json::json!(format!("client-query:{query}:1:0")),
            ),
            (
                "work_id",
                serde_json::json!(format!("client-query:{query}:1:5:9")),
            ),
            ("work_id", serde_json::Value::Null),
        ] {
            let mut foreign = value.clone();
            foreign[field] = replacement;
            assert!(
                validate_statement_observation_binding(
                    "query-on",
                    &target,
                    &serde_json::from_value(foreign).unwrap(),
                )
                .is_err()
            );
        }
    }

    #[test]
    fn statement_observation_accepts_only_the_exact_client_query_target() {
        let query = "20261029_120000_00001_abcde";
        validate_client_query_target(query).unwrap();
        for invalid in [
            "",
            "20261029_120000_00001",
            "20261029_120000_00001_ABCDZ",
            "20261029_120000_00001_abcde:1",
        ] {
            assert!(validate_client_query_target(invalid).is_err());
        }
        let target = StatementObservationTarget::ClientQuery(query.into());
        let mut value = statement_observation_json();
        value["work_id"] = serde_json::json!(format!("client-query:{query}:1:5"));
        let wire = serde_json::from_value(value.clone()).unwrap();
        validate_statement_observation_binding("query-on", &target, &wire).unwrap();
        assert!(
            decode_statement_lifecycle_observation("query-on", &target, wire)
                .unwrap()
                .is_some()
        );
        for work_id in [
            "statement:7:1:5".to_owned(),
            "client-query:20261029_120000_00002_abcde:1:5".to_owned(),
            format!("client-query:{query}:0:5"),
            format!("client-query:{query}:1:0"),
        ] {
            value["work_id"] = serde_json::json!(work_id);
            assert!(
                validate_statement_observation_binding(
                    "query-on",
                    &target,
                    &serde_json::from_value(value.clone()).unwrap()
                )
                .is_err()
            );
        }
    }

    #[test]
    fn statement_observation_uses_the_bound_attempt_instead_of_a_late_prior_receipt() {
        let value = statement_observation_json();
        let snapshot = decode_statement_lifecycle_observation(
            "query-on",
            &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
            serde_json::from_value(value.clone()).unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(snapshot.execution_id.as_deref(), Some("11:12:13"));
        let mut previous = value;
        previous["snapshot"]["execution_id"] = serde_json::json!("11:11:13");
        previous["snapshot"]["query_local_sequence"] = serde_json::json!(11);
        let error = decode_statement_lifecycle_observation(
            "query-on",
            &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
            serde_json::from_value(previous).unwrap(),
        )
        .expect_err("a delayed preceding query must never satisfy the observation");
        assert!(format!("{error:#}").contains("does not belong"));
    }

    #[test]
    fn statement_observation_rejects_foreign_tokens_client_queries_and_logical_queries() {
        for (field, replacement) in [
            ("run_token", serde_json::json!("other-query")),
            (
                "work_id",
                serde_json::json!("client-query:20261029_120000_00002_abcde:1:5"),
            ),
            ("logical_execution_id", serde_json::json!("11:11")),
            ("attempt_id", serde_json::json!(12)),
        ] {
            let mut value = statement_observation_json();
            value[field] = replacement;
            assert!(
                decode_statement_lifecycle_observation(
                    "query-on",
                    &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
                    serde_json::from_value(value).unwrap(),
                )
                .is_err(),
                "foreign {field} must be refused"
            );
        }
    }

    #[test]
    fn failed_statement_binding_preserves_missing_snapshot_and_rejects_foreign_identity() {
        let mut value = statement_observation_json();
        value["snapshot"] = serde_json::Value::Null;
        let wire = serde_json::from_value(value.clone()).unwrap();
        validate_statement_observation_binding(
            "query-on",
            &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
            &wire,
        )
        .unwrap();
        assert!(
            decode_statement_lifecycle_observation(
                "query-on",
                &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
                wire
            )
            .unwrap()
            .is_none()
        );
        for (field, replacement) in [
            (
                "work_id",
                serde_json::json!("client-query:20261029_120000_00002_abcde:1:5"),
            ),
            ("run_token", serde_json::json!("other-query")),
            ("execution_id", serde_json::json!("11:11:13")),
            ("attempt_id", serde_json::Value::Null),
        ] {
            let mut foreign = value.clone();
            foreign[field] = replacement;
            assert!(
                validate_statement_observation_binding(
                    "query-on",
                    &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
                    &serde_json::from_value(foreign).unwrap()
                )
                .is_err()
            );
        }
    }

    #[test]
    fn pre_execution_statement_binding_does_not_invent_a_query_attempt() {
        let mut value = statement_observation_json();
        for field in [
            "logical_execution_id",
            "execution_id",
            "query_process_namespace",
            "query_local_sequence",
            "attempt_id",
            "snapshot",
        ] {
            value[field] = serde_json::Value::Null;
        }
        validate_statement_observation_binding(
            "query-on",
            &StatementObservationTarget::ClientQuery("20261029_120000_00001_abcde".into()),
            &serde_json::from_value(value).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn lifecycle_debug_decode_preserves_prefixed_runtime_filter_details_and_totals() {
        let snapshot = decode_lifecycle_debug_json(lifecycle_debug_json("11:12:13"));
        let RuntimeFilterTerminalRollup::Available {
            participants,
            totals,
        } = snapshot.runtime_filter
        else {
            panic!("runtime-filter fixture must be available");
        };
        assert_eq!(snapshot.execution_id.as_deref(), Some("11:12:13"));
        assert_eq!(snapshot.process_namespace, 11);
        assert_eq!(snapshot.local_sequence, 12);
        assert_eq!(snapshot.attempt_id, 13);
        assert_eq!(participants.len(), 1);
        assert_eq!(
            participants[0].participant.process_id,
            "018f8bcb-0000-7000-8000-000000000001"
        );
        let RuntimeFilterParticipantTerminalTelemetryValue::Available(details) =
            &participants[0].telemetry
        else {
            panic!("participant telemetry must be available");
        };
        assert_eq!(
            details.channels[0].terminal_state,
            RuntimeFilterChannelTerminalState::Completed
        );
        assert_eq!(
            details.producer_streams[0].latest_accepted_sequence,
            Some(0)
        );
        assert_eq!(details.transport_routes[0].retried_count, 1);
        assert_eq!(
            details.consumers[0].subscription_terminal,
            RuntimeFilterSubscriptionTerminal::Completed
        );
        let RuntimeFilterTerminalTotalsTelemetry::Available(totals) = totals else {
            panic!("fixture totals must be available");
        };
        assert_eq!(totals.channels.completed_count, 1);
        assert_eq!(totals.producer_streams.duplicate_count, 2);
        assert_eq!(totals.transport_routes.acked_count, 1);
        assert_eq!(totals.consumers.output_rows, 20);
    }

    #[test]
    fn lifecycle_debug_decode_preserves_explicit_runtime_filter_unavailable_categories() {
        let mut value = lifecycle_debug_json("11:12:13");
        value["runtime_filter"] = serde_json::json!({
            "kind": "unavailable",
            "reason": "terminal-outcomes-incomplete"
        });
        let snapshot = decode_lifecycle_debug_json(value);
        assert_eq!(
            snapshot.runtime_filter,
            RuntimeFilterTerminalRollup::Unavailable {
                reason: RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete
            }
        );

        let mut value = lifecycle_debug_json("11:12:13");
        value["runtime_filter"]["participants"][0]["telemetry"] = serde_json::json!({
            "kind": "unavailable",
            "stage": "terminal_capture",
            "code": "BUDGET_EXHAUSTED"
        });
        value["runtime_filter"]["totals"] = serde_json::json!({
            "kind": "unavailable",
            "reason": "participant-telemetry-unavailable"
        });
        let snapshot = decode_lifecycle_debug_json(value);
        let RuntimeFilterTerminalRollup::Available {
            participants,
            totals,
        } = snapshot.runtime_filter
        else {
            panic!("rollup remains available when participant truth is retained");
        };
        assert!(matches!(
            participants[0].telemetry,
            RuntimeFilterParticipantTerminalTelemetryValue::Unavailable(RuntimeFilterTerminalUnavailable { ref stage, ref code })
                if stage == "terminal_capture" && code == "BUDGET_EXHAUSTED"
        ));
        assert_eq!(
            totals,
            RuntimeFilterTerminalTotalsTelemetry::Unavailable(
                RuntimeFilterTerminalTotalsUnavailable::ParticipantTelemetryUnavailable
            )
        );
    }

    #[test]
    fn lifecycle_debug_decode_rejects_unknown_runtime_filter_categories() {
        let mut unknown_rollup = lifecycle_debug_json("11:12:13");
        unknown_rollup["runtime_filter"]["kind"] = serde_json::json!("future-category");
        let wire = match serde_json::from_value::<LifecycleConvergenceWireSnapshot>(unknown_rollup)
        {
            Ok(_) => panic!("unknown tagged rollup category must fail wire decode"),
            Err(error) => error,
        };
        assert!(wire.to_string().contains("future-category"), "{wire}");

        let mut unknown_state = lifecycle_debug_json("11:12:13");
        unknown_state["runtime_filter"]["participants"][0]["telemetry"]["channels"][0]["terminal_state"] =
            serde_json::json!("future-terminal-state");
        let wire = serde_json::from_value(unknown_state).expect("known wire envelope");
        let error = decode_query_lifecycle_structured_snapshot(wire)
            .expect_err("unknown terminal state must fail typed decoding");
        assert!(
            format!("{error:#}").contains("future-terminal-state"),
            "{error:#}"
        );
    }

    #[test]
    fn lifecycle_debug_decode_rejects_missing_or_invalid_process_attribution() {
        let mut missing_namespace = lifecycle_debug_json("11:12:13");
        missing_namespace
            .as_object_mut()
            .expect("JSON object")
            .remove("query_process_namespace");
        assert!(
            serde_json::from_value::<LifecycleConvergenceWireSnapshot>(missing_namespace).is_err()
        );

        let mut invalid_namespace = lifecycle_debug_json("11:12:13");
        invalid_namespace["query_process_namespace"] = serde_json::json!("namespace=11");
        let wire = serde_json::from_value(invalid_namespace).expect("wire envelope");
        let error = decode_query_lifecycle_structured_snapshot(wire)
            .expect_err("non-hex namespace must fail closed");
        assert!(format!("{error:#}").contains("query_process_namespace"));

        let mut zero_sequence = lifecycle_debug_json("11:12:13");
        zero_sequence["query_local_sequence"] = serde_json::json!(0);
        let wire = serde_json::from_value(zero_sequence).expect("wire envelope");
        let error = decode_query_lifecycle_structured_snapshot(wire)
            .expect_err("zero local sequence must fail closed");
        assert!(format!("{error:#}").contains("query_local_sequence"));
    }

    #[test]
    fn lifecycle_snapshot_wait_rejects_old_identity_until_a_new_query_arrives() {
        let mut snapshots = VecDeque::from([
            Ok(Some(decode_lifecycle_debug_json(lifecycle_debug_json(
                "old",
            )))),
            Ok(None),
            Ok(Some(decode_lifecycle_debug_json(lifecycle_debug_json(
                "new",
            )))),
        ]);
        let snapshot = await_query_lifecycle_structured_snapshot_after(
            Some("old"),
            Instant::now() + Duration::from_secs(1),
            || snapshots.pop_front().expect("fixture snapshot"),
        )
        .expect("new execution identity must be returned");
        assert_eq!(snapshot.execution_id.as_deref(), Some("new"));
    }

    #[test]
    fn lifecycle_exact_attempt_wait_rejects_seed_old_attempt_and_foreign_success() {
        let target = QueryLifecycleAttemptTarget {
            process_namespace: u64::MAX - 10,
            local_sequence: 12,
            attempt_id: 2,
        };
        let snapshot = |namespace: u64, sequence: u64, attempt: u64| {
            let selected = QueryLifecycleAttemptTarget {
                process_namespace: namespace,
                local_sequence: sequence,
                attempt_id: attempt,
            };
            let mut value =
                decode_lifecycle_debug_json(lifecycle_debug_json(&selected.execution_id()));
            value.process_namespace = namespace;
            value.local_sequence = sequence;
            value.attempt_id = attempt;
            value
        };
        let mut candidates = VecDeque::from([
            None,
            Some(snapshot(41, 1, 1)),
            Some(snapshot(target.process_namespace, target.local_sequence, 1)),
            Some(snapshot(41, target.local_sequence, 2)),
            Some(snapshot(
                target.process_namespace,
                target.local_sequence + 1,
                2,
            )),
            Some(snapshot(target.process_namespace, target.local_sequence, 2)),
        ]);
        let result = await_query_lifecycle_structured_snapshot_for_attempt(
            target,
            None,
            Instant::now() + Duration::from_secs(1),
            || Ok(candidates.pop_front().expect("candidate")),
        )
        .expect("only the exact target succeeds");
        assert!(
            candidates.is_empty(),
            "foreign attempt 2 cannot satisfy the wait"
        );
        assert_eq!(
            result.execution_id.as_deref(),
            Some(target.execution_id().as_str())
        );
    }

    #[test]
    fn lifecycle_exact_attempt_timeout_reports_target_before_and_full_candidate() {
        let target = QueryLifecycleAttemptTarget {
            process_namespace: 11,
            local_sequence: 12,
            attempt_id: 2,
        };
        let mut candidate = decode_lifecycle_debug_json(lifecycle_debug_json("11:12:1"));
        candidate.attempt_id = 1;
        let error = await_query_lifecycle_structured_snapshot_for_attempt(
            target,
            Some("seed:1:1"),
            Instant::now(),
            || Ok(Some(candidate.clone())),
        )
        .expect_err("old attempt remains unmatched");
        let message = format!("{error:#}");
        assert!(message.contains("execution_id=11:12:2"), "{message}");
        assert!(message.contains("before=Some(\"seed:1:1\")"), "{message}");
        assert!(
            message.contains("11:12:1") && message.contains("attempt_id: 1"),
            "{message}"
        );
    }

    #[test]
    fn lifecycle_snapshot_wait_timeout_names_the_latest_stale_identity() {
        let snapshot = decode_lifecycle_debug_json(lifecycle_debug_json("old"));
        let error =
            await_query_lifecycle_structured_snapshot_after(Some("old"), Instant::now(), || {
                Ok(Some(snapshot.clone()))
            })
            .expect_err("the pre-query execution identity must not satisfy the wait");
        assert!(format!("{error:#}").contains("latest_execution_id=Some(\"old\")"));
    }

    fn backend_row(grpc_port: u16, state: &str, alive: bool) -> BackendTopologyRow {
        BackendTopologyRow {
            process_id: format!("01900000-0000-7000-8000-{grpc_port:012x}"),
            grpc_port,
            state: state.to_string(),
            alive,
            scheduled_fragments: 0,
            build_identity: "test-build-identity".to_string(),
            native_compatibility_id: "test-native-compatibility".to_string(),
            status_detail: String::new(),
        }
    }

    #[test]
    fn frontend_backend_projection_parses_membership_diagnostics_by_name() {
        let wire = serde_json::from_value(serde_json::json!({
            "schema_version": 1,
            "backends": [{
                "process_id": "01900000-0000-7000-8000-000000000001",
                "endpoint": "127.0.0.1:19070",
                "lease_valid": true, "identity_verified": true, "reported_state": "Running",
                "compatible": true, "endpoint_owned": true, "eligible": true,
                "scheduled_fragments": 41, "last_announce_ms": 1000, "last_heartbeat_ms": 1001,
                "build_identity": "test-build-identity", "native_compatibility_id": "test-native-compatibility",
                "diagnostic_status": "Live", "status_detail": ""
            }]
        })).unwrap();
        let rows = decode_frontend_backend_topology(wire).unwrap();
        let row = &rows[0];
        assert_eq!(row.process_id, "01900000-0000-7000-8000-000000000001");
        assert_eq!(row.grpc_port, 19070);
        assert_eq!(row.state, "Live");
        assert!(row.alive);
        assert_eq!(row.scheduled_fragments, 41);
        assert_eq!(row.build_identity, "test-build-identity");
        assert_eq!(row.native_compatibility_id, "test-native-compatibility");
        assert!(row.status_detail.is_empty());
    }

    #[test]
    fn backend_topology_is_read_from_the_management_http_route() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();
        let server = std::thread::spawn(move || {
            let deadline = Instant::now() + Duration::from_secs(5);
            let mut stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            && Instant::now() < deadline =>
                    {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(error) => panic!("accept management request: {error}"),
                }
            };
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            stream
                .set_write_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut request = Vec::new();
            loop {
                let mut byte = [0];
                stream.read_exact(&mut byte).unwrap();
                request.push(byte[0]);
                if request.ends_with(b"\r\n\r\n") {
                    break;
                }
            }
            assert!(
                String::from_utf8(request)
                    .unwrap()
                    .starts_with("GET /v1/frontend/backends HTTP/1.1\r\n")
            );
            let body = r#"{"schema_version":1,"backends":[]}"#;
            write!(stream, "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}", body.len(), body).unwrap();
        });
        let rows = query_frontend_backend_topology("127.0.0.1", port, Duration::from_secs(3));
        server.join().unwrap();
        assert!(rows.unwrap().is_empty());
    }

    #[test]
    fn backend_topology_projection_rejects_unknown_schema_and_untyped_eligibility() {
        let schema = FrontendBackendTopologyWire {
            schema_version: 2,
            backends: vec![],
        };
        assert!(decode_frontend_backend_topology(schema).is_err());
        assert!(serde_json::from_value::<FrontendBackendTopologyWire>(serde_json::json!({
            "schema_version":1,"backends":[{"process_id":"p","endpoint":"127.0.0.1:1",
            "eligible":"true","scheduled_fragments":0,"build_identity":"b","native_compatibility_id":"c",
            "diagnostic_status":"Live","status_detail":""}]
        })).is_err());
    }

    #[test]
    fn live_backend_topology_requires_exact_configured_count_and_all_live() {
        let expected = [19070, 19071];
        let ready = vec![
            backend_row(19070, "Live", true),
            backend_row(19071, "Live", true),
        ];
        validate_live_backend_topology(&expected, expected.len(), &ready)
            .expect("2/2 Live should pass");

        let extra = vec![
            backend_row(19070, "Live", true),
            backend_row(19071, "Live", true),
            backend_row(19072, "Live", true),
        ];
        let err = validate_live_backend_topology(&expected, expected.len(), &extra)
            .expect_err("an extra registered backend must fail the exact topology");
        assert!(err.to_string().contains("registered=3 expected=2"), "{err}");

        let registering = vec![
            backend_row(19070, "Live", true),
            backend_row(19071, "Registering", false),
        ];
        let err = validate_live_backend_topology(&expected, expected.len(), &registering)
            .expect_err("a non-Live configured backend must fail readiness");
        assert!(err.to_string().contains("live=1 expected=2"), "{err}");
        assert!(err.to_string().contains("19071:Registering:false"), "{err}");

        let stale_replacement = vec![
            backend_row(19070, "Live", true),
            backend_row(19072, "Live", true),
        ];
        let err = validate_live_backend_topology(&expected, expected.len(), &stale_replacement)
            .expect_err("a stale Live backend must not replace a configured endpoint");
        assert!(
            err.to_string()
                .contains("configured_ports=[19070, 19071] observed_ports=[19070, 19072]"),
            "{err}"
        );

        let same_island_different_builds = vec![
            backend_row(19070, "Live", true),
            BackendTopologyRow {
                build_identity: "other-build-identity".to_string(),
                ..backend_row(19071, "Live", true)
            },
        ];
        validate_live_backend_topology(&expected, expected.len(), &same_island_different_builds)
            .expect("different builds in one compatibility island must pass the barrier");

        let island_split = vec![
            backend_row(19070, "Live", true),
            BackendTopologyRow {
                native_compatibility_id: "other-native-compatibility".to_string(),
                ..backend_row(19071, "Live", true)
            },
        ];
        let err = validate_live_backend_topology(&expected, expected.len(), &island_split)
            .expect_err("mixed native compatibility islands must fail the barrier");
        assert!(
            err.to_string().contains(
                "compatibility_ids={\"other-native-compatibility\", \"test-native-compatibility\"}"
            ),
            "{err}"
        );

        let empty_identity = vec![
            backend_row(19070, "Live", true),
            BackendTopologyRow {
                native_compatibility_id: String::new(),
                ..backend_row(19071, "Live", true)
            },
        ];
        assert!(
            validate_live_backend_topology(&expected, expected.len(), &empty_identity).is_err()
        );

        let detail_on_live = vec![
            backend_row(19070, "Live", true),
            BackendTopologyRow {
                status_detail: "unexpected admission failure".to_string(),
                ..backend_row(19071, "Live", true)
            },
        ];
        assert!(
            validate_live_backend_topology(&expected, expected.len(), &detail_on_live).is_err()
        );

        let incompatible = vec![
            backend_row(19070, "Live", true),
            BackendTopologyRow {
                state: "Incompatible".to_string(),
                alive: false,
                status_detail: "native build identity mismatch".to_string(),
                ..backend_row(19071, "Live", true)
            },
        ];
        assert!(validate_live_backend_topology(&expected, expected.len(), &incompatible).is_err());

        let retained_replacement = vec![
            backend_row(19070, "Live", true),
            backend_row(19071, "Live", true),
            BackendTopologyRow {
                process_id: "01900000-0000-7000-8000-000000000099".to_string(),
                grpc_port: 19071,
                state: "Stale|Lost|Replaced".to_string(),
                alive: false,
                scheduled_fragments: 0,
                build_identity: "test-build-identity".to_string(),
                native_compatibility_id: "test-native-compatibility".to_string(),
                status_detail: "heartbeat expected backend process id does not match this backend"
                    .to_string(),
            },
        ];
        validate_live_backend_topology(&expected, expected.len(), &retained_replacement)
            .expect("a retained replaced process must not alter the live topology");
        let selected = retained_replacement
            .iter()
            .find(|row| row.grpc_port == 19071 && row.is_eligible_live())
            .expect("the replacement endpoint must select its current eligible process");
        assert_eq!(selected.process_id, "01900000-0000-7000-8000-000000004a7f");
    }

    #[test]
    fn topology_barrier_allows_an_explicit_smaller_compatibility_island() {
        let expected_ports = [19070, 19071, 19072];
        let mut other_island = backend_row(19072, "OtherIsland", false);
        other_island.native_compatibility_id = "other-native-compatibility".to_string();
        validate_live_backend_topology(
            &expected_ports,
            2,
            &[
                backend_row(19070, "Live", true),
                backend_row(19071, "Live", true),
                other_island,
            ],
        )
        .expect("two same-island backends may satisfy an explicit two-backend barrier");
    }

    #[test]
    fn empty_backend_topology_is_ready_only_when_projection_is_empty() {
        validate_live_backend_topology(&[], 0, &[])
            .expect("an empty self-registration registry should be ready before any BE announces");

        let unexpected = vec![backend_row(19070, "Live", true)];
        let error = validate_live_backend_topology(&[], 0, &unexpected)
            .expect_err("an empty topology expectation must reject an announced backend row");
        assert!(
            error.to_string().contains("registered=1 expected=0"),
            "{error}"
        );
    }

    #[test]
    fn backend_topology_barrier_retries_until_general_n_is_live() {
        let mut attempts = 0;
        let mut io_timeouts = Vec::new();
        let snapshot = wait_for_live_backend_topology_with(
            &[19070, 19071],
            2,
            Duration::from_secs(1),
            || Ok("fe=running be=[running,running]".to_string()),
            |io_timeout| {
                io_timeouts.push(io_timeout);
                attempts += 1;
                if attempts == 1 {
                    Ok(vec![
                        backend_row(19070, "Live", true),
                        backend_row(19071, "Registering", false),
                    ])
                } else {
                    Ok(vec![
                        backend_row(19070, "Live", true),
                        backend_row(19071, "Live", true),
                    ])
                }
            },
            |_| {},
        )
        .expect("barrier should retry until 2/2 Live");

        assert_eq!(attempts, 2);
        assert_eq!(snapshot.len(), 2);
        assert!(
            io_timeouts
                .iter()
                .all(|timeout| *timeout > Duration::ZERO && *timeout <= Duration::from_secs(2)),
            "unexpected per-attempt management HTTP timeouts: {io_timeouts:?}"
        );
    }

    #[test]
    fn backend_topology_barrier_timeout_includes_pid_and_endpoint_diagnostics() {
        let err = wait_for_live_backend_topology_with(
            &[19070, 19071, 19072],
            3,
            Duration::ZERO,
            || Ok("fe_pid=11 be_pids=[21,22,23] fe_mysql=127.0.0.1:29030 be_grpc=[127.0.0.1:19070,127.0.0.1:19071,127.0.0.1:19072]".to_string()),
            |_| Ok(vec![backend_row(19070, "Live", true)]),
            |_| {},
        )
        .expect_err("incomplete topology must time out");

        let message = format!("{err:#}");
        assert!(
            message.contains("timed out waiting for frontend backend topology 3/3 Live"),
            "{message}"
        );
        assert!(message.contains("registered=1 expected=3"), "{message}");
        assert!(message.contains("fe_pid=11"), "{message}");
        assert!(message.contains("be_pids=[21,22,23]"), "{message}");
        assert!(message.contains("fe_mysql=127.0.0.1:29030"), "{message}");
        assert!(message.contains("be_grpc=[127.0.0.1:19070"), "{message}");
    }

    #[test]
    fn backend_topology_barrier_fails_before_query_when_a_process_exits() {
        let mut queries = 0;
        let err = wait_for_live_backend_topology_with(
            &[19070],
            1,
            Duration::from_secs(30),
            || {
                bail!(
                    "FE exited status=exit status: 9 pid=11 endpoint=mysql://127.0.0.1:29030 config=/tmp/fe.toml stdout_tail=ready stderr_tail=fatal"
                )
            },
            |_| {
                queries += 1;
                Ok(vec![backend_row(19070, "Live", true)])
            },
            |_| {},
        )
        .expect_err("a dead FE must fail without waiting for the topology timeout");

        assert_eq!(
            queries, 0,
            "frontend backend topology must not run after process exit"
        );
        let message = format!("{err:#}");
        assert!(
            message.contains("FE exited status=exit status: 9"),
            "{message}"
        );
        assert!(message.contains("config=/tmp/fe.toml"), "{message}");
        assert!(message.contains("stderr_tail=fatal"), "{message}");
    }

    #[test]
    fn backend_topology_timeout_refreshes_process_health_after_query() {
        let mut health_checks = 0;
        let err = wait_for_live_backend_topology_with(
            &[19070],
            1,
            Duration::ZERO,
            || {
                health_checks += 1;
                if health_checks == 1 {
                    Ok("FE=running before query".to_string())
                } else {
                    bail!(
                        "FE exited post-query status=exit status: 7 pid=11 config=/tmp/fe.toml stderr_tail=post-query-fatal"
                    )
                }
            },
            |_| Ok(vec![backend_row(19070, "Registering", false)]),
            |_| {},
        )
        .expect_err("timeout must refresh process health after the bounded query");

        assert_eq!(
            health_checks, 2,
            "health must be sampled before and after query"
        );
        let message = format!("{err:#}");
        assert!(
            message.contains("FE exited post-query status=exit status: 7"),
            "{message}"
        );
        assert!(message.contains("post-query-fatal"), "{message}");
    }

    #[test]
    fn topology_timeouts_are_bounded_and_deadline_addition_cannot_panic() {
        assert_eq!(
            bounded_backend_topology_timeout(Duration::MAX),
            Duration::from_secs(120)
        );
        assert_eq!(
            topology_io_timeout(Duration::from_secs(30)),
            Duration::from_secs(2)
        );
        assert_eq!(
            topology_io_timeout(Duration::from_millis(250)),
            Duration::from_millis(250)
        );
        assert_eq!(
            topology_io_timeout(Duration::ZERO),
            Duration::from_millis(1)
        );
        let now = Instant::now();
        let deadline = backend_topology_deadline(now, Duration::MAX);
        assert!(deadline >= now);
        assert!(deadline.duration_since(now) <= Duration::from_secs(120));
    }

    #[test]
    fn query_lifecycle_fault_files_publish_isolated_tokens_and_clean_up_on_drop() {
        let root = std::env::temp_dir().join(format!(
            "novarocks-query-lifecycle-fault-test-{}",
            next_fragment_failure_token(99)
        ));
        fs::create_dir_all(&root).expect("create temp root");
        let trigger_dir = root.join("query-lifecycle-faults");
        let paths = QueryLifecycleFaultFiles::new(&trigger_dir, 3)
            .expect("create query lifecycle fault paths");
        let snapshot_conflict_token = paths
            .publish_terminal_snapshot_conflict(1)
            .expect("publish terminal snapshot conflict token");
        let terminal_ack_token = paths
            .publish_terminal_ack_drop(2)
            .expect("publish terminal ack token");
        let phase_token = paths
            .publish_kill_query_at_phase(QueryLifecyclePhase::Starting)
            .expect("publish phase fault");

        assert_ne!(snapshot_conflict_token, terminal_ack_token);
        assert_eq!(
            fs::read_to_string(
                paths
                    .terminal_snapshot_conflict_path(1)
                    .expect("snapshot conflict path")
            )
            .expect("read snapshot conflict token"),
            format!("token={snapshot_conflict_token}\nbackend_index=1\n")
        );
        assert!(
            !paths
                .terminal_snapshot_conflict_path(0)
                .expect("snapshot conflict path 0")
                .exists()
        );
        assert!(
            !paths
                .terminal_ack_drop_path(1)
                .expect("terminal ack path 1")
                .exists()
        );
        assert_eq!(
            fs::read_to_string(paths.terminal_ack_drop_path(2).expect("terminal ack path"))
                .expect("read terminal ack token"),
            format!("token={terminal_ack_token}\nbackend_index=2\n")
        );
        assert_eq!(
            fs::read_to_string(paths.kill_query_at_phase_path(QueryLifecyclePhase::Starting))
                .expect("read phase token"),
            format!("token={phase_token}\nphase=starting\n")
        );

        let duplicate = paths
            .publish_terminal_snapshot_conflict(1)
            .expect_err("an armed trigger must not be clobbered");
        assert!(
            format!("{duplicate:#}").contains("publish query lifecycle fault trigger"),
            "unexpected duplicate error: {duplicate:#}"
        );

        drop(paths);
        assert!(
            !trigger_dir.exists(),
            "dropping the runner-owned fault scope must remove every trigger"
        );
        fs::remove_dir(&root).expect("remove empty temp root");
    }

    #[test]
    fn rfo_8r2_fault_arm_uses_the_same_tokenized_scope_and_rejects_unknown_kinds() {
        let root = std::env::temp_dir().join(format!(
            "novarocks-rfo-8r2-fault-test-{}",
            next_fragment_failure_token(99)
        ));
        fs::create_dir_all(&root).expect("create temp root");
        let trigger_dir = root.join("query-lifecycle-faults");
        let paths = QueryLifecycleFaultFiles::new(&trigger_dir, 3).expect("create fault paths");
        let token = paths
            .publish_rfo_8r2_fault(2, "runtime-filter-contribution-ack-drop")
            .expect("publish RFO-8R2 arm");
        assert_eq!(
            fs::read_to_string(
                paths
                    .rfo_8r2_fault_path(2, "runtime-filter-contribution-ack-drop")
                    .expect("fault path"),
            )
            .expect("read fault arm"),
            format!("token={token}\nbackend_index=2\n")
        );
        let error = paths
            .publish_rfo_8r2_fault(0, "not-a-rfo-8r2-fault")
            .expect_err("unknown fault kind must not publish a file");
        assert!(
            format!("{error:#}").contains("unsupported RFO-8R2 query lifecycle fault kind"),
            "unexpected error: {error:#}"
        );
        drop(paths);
        fs::remove_dir(&root).expect("remove empty temp root");
    }

    fn make_runtime_1be() -> CrossProcessRuntime {
        CrossProcessRuntime {
            be: vec![BePorts {
                http: 18080,
                grpc: 19070,
                control_grpc: 19170,
            }],
            fe_http_port: 28080,
            fe_grpc_port: 29070,
            fe_trino_port: 28081,
        }
    }

    fn make_runtime_2be() -> CrossProcessRuntime {
        CrossProcessRuntime {
            be: vec![
                BePorts {
                    http: 18080,
                    grpc: 19070,
                    control_grpc: 19170,
                },
                BePorts {
                    http: 18081,
                    grpc: 19071,
                    control_grpc: 19171,
                },
            ],
            fe_http_port: 28080,
            fe_grpc_port: 29070,
            fe_trino_port: 28081,
        }
    }

    #[test]
    fn native_proxy_default_preserves_listen_and_advertised_endpoints() {
        let runtime = make_runtime_2be();
        let proxies = BackendNativeFaultProxies::start(
            &runtime,
            CrossProcessNativeFaultProxyConfig::default(),
            None,
            &rendered_native_trust_fixture(),
        )
        .unwrap();
        assert!(proxies.proxies.is_empty());
        assert_eq!(proxies.advertised_ports(&runtime), vec![19070, 19071]);
        assert_eq!(proxies.advertised_port(0), None);
        assert_eq!(
            proxies.advertised_control_ports(&runtime),
            vec![19170, 19171]
        );
        assert_eq!(proxies.advertised_control_port(0), None);
        let fixture = rendered_native_trust_fixture();
        let rendered = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Be,
            be_index: 0,
            runtime: &runtime,
            be_advertised_grpc_port: proxies.advertised_port(0),
            be_advertised_control_grpc_port: proxies.advertised_control_port(0),
            runtime_dir: Path::new("/tmp/novarocks-no-native-proxy"),
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: Vec::new(),
            native_trust_fixture: &fixture,
        })
        .unwrap();
        let config: Value = rendered.parse().unwrap();
        assert_eq!(config["server"]["grpc_port"].as_integer(), Some(19070));
        assert_eq!(
            config["server"]["control_grpc_port"].as_integer(),
            Some(19170)
        );
        assert!(config["cluster"].get("advertise_port").is_none());
        assert!(config["cluster"].get("advertise_control_port").is_none());
    }

    #[test]
    fn native_proxy_renders_only_selected_be_advertisement_and_topology() {
        let runtime = make_runtime_2be();
        let mut proxies = BackendNativeFaultProxies::start(
            &runtime,
            CrossProcessNativeFaultProxyConfig {
                backend_retained_byte_limits: BTreeMap::from([(1, 1024)]),
            },
            None,
            &rendered_native_trust_fixture(),
        )
        .unwrap();
        let advertised = proxies.advertised_ports(&runtime);
        assert_eq!(advertised[0], runtime.be[0].grpc);
        assert_ne!(advertised[1], runtime.be[1].grpc);
        let advertised_control = proxies.advertised_control_ports(&runtime);
        assert_eq!(advertised_control[0], runtime.be[0].control_grpc);
        assert_ne!(advertised_control[1], runtime.be[1].control_grpc);
        assert_ne!(advertised_control[1], advertised[1]);
        let mut fixture = rendered_native_trust_fixture();
        fixture.fixture = NativeTrustFixture::automatic_dns();
        let rendered = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Be,
            be_index: 1,
            runtime: &runtime,
            be_advertised_grpc_port: proxies.advertised_port(1),
            be_advertised_control_grpc_port: proxies.advertised_control_port(1),
            runtime_dir: Path::new("/tmp/novarocks-native-proxy-config"),
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: Vec::new(),
            native_trust_fixture: &fixture,
        })
        .unwrap();
        let config: Value = rendered.parse().unwrap();
        assert_eq!(config["server"]["grpc_port"].as_integer(), Some(19071));
        assert_eq!(
            config["server"]["control_grpc_port"].as_integer(),
            Some(19171)
        );
        assert_eq!(
            config["cluster"]["advertise_control_port"].as_integer(),
            Some(i64::from(advertised_control[1]))
        );
        assert_eq!(
            config["cluster"]["advertise_port"].as_integer(),
            Some(i64::from(advertised[1]))
        );
        assert_eq!(
            config["cluster"]["advertise_host"].as_str(),
            Some("localhost")
        );
        assert_eq!(
            config["cluster"]["frontend_endpoint"].as_str(),
            Some("localhost:29070")
        );
        let rows = vec![
            backend_row(advertised[0], "Live", true),
            backend_row(advertised[1], "Live", true),
        ];
        validate_live_backend_topology(&advertised, 2, &rows).unwrap();
        assert!(validate_live_backend_topology(&[19070, 19071], 2, &rows).is_err());
        let control = proxies.proxies[&1].control();
        let lifecycle_control = proxies.control_proxies[&1].control();
        proxies.stop();
        assert!(control.is_stopped());
        assert!(lifecycle_control.is_stopped());
        let listener =
            std::net::TcpListener::bind(control.address()).expect("release advertised port");
        drop(listener);
        let listener = std::net::TcpListener::bind(lifecycle_control.address())
            .expect("release advertised Control port");
        drop(listener);
    }

    #[test]
    fn native_proxy_rejects_invalid_backend_configuration() {
        let runtime = make_runtime_1be();
        for (index, limit) in [(1, 1024), (0, 0)] {
            let result = BackendNativeFaultProxies::start(
                &runtime,
                CrossProcessNativeFaultProxyConfig {
                    backend_retained_byte_limits: BTreeMap::from([(index, limit)]),
                },
                None,
                &rendered_native_trust_fixture(),
            );
            assert!(result.is_err());
        }
    }

    #[test]
    fn native_trust_deployment_is_unique_per_cluster_and_stable_for_all_role_renders() {
        let mut first = rendered_native_trust_fixture();
        first.shared_secret = "test-only-native-trust-secret-at-least-32-bytes".into();
        let second = rendered_native_trust_fixture();
        assert_ne!(first.fixture.deployment_id, second.fixture.deployment_id);
        let mut fe = toml::map::Map::new();
        let mut be = toml::map::Map::new();
        let mut restarted = toml::map::Map::new();
        first.apply_config(&mut fe);
        first.apply_config(&mut be);
        first.clone().apply_config(&mut restarted);
        let expected = first.fixture.deployment_id.as_str();
        assert_eq!(fe["native_trust"]["deployment_id"].as_str(), Some(expected));
        assert_eq!(be["native_trust"]["deployment_id"].as_str(), Some(expected));
        assert_eq!(
            restarted["native_trust"]["deployment_id"].as_str(),
            Some(expected)
        );
        let probe = first
            .fixture
            .probe_trust(
                &first.shared_secret,
                NativeProcessIdentity::Frontend(first.probe_frontend),
            )
            .unwrap();
        assert_eq!(
            probe.deployment_id(),
            &DeploymentId::from_node_environment(expected).unwrap()
        );
    }

    #[test]
    fn explicit_native_deployment_reaches_role_renderer_restart_and_both_probes() {
        let expected = "retained_native_deployment";
        let mut fixture = rendered_native_trust_fixture();
        fixture.fixture = NativeTrustFixture::automatic_dns()
            .with_deployment_id(expected)
            .expect("admit explicit cold recovery identity");
        fixture.shared_secret = "test-only-native-trust-secret-at-least-32-bytes".into();
        let runtime = make_runtime_1be();
        let render = |fixture: &PreparedNativeTrustFixture, role| {
            render_cross_process_launch_config(CrossProcessLaunchConfig {
                base_config: BASE_CONFIG,
                role,
                be_index: 0,
                runtime: &runtime,
                be_advertised_grpc_port: None,
                be_advertised_control_grpc_port: None,
                runtime_dir: Path::new("/tmp/novarocks-explicit-deployment"),
                query_lifecycle_faults_enabled: false,
                cleanup_faults_enabled: false,
                overlays: Vec::new(),
                native_trust_fixture: fixture,
            })
            .expect("render explicit deployment role")
            .parse::<Value>()
            .expect("parse actual rendered role config")
        };
        let fe = render(&fixture, ClusterProcessRole::Fe);
        let be = render(&fixture, ClusterProcessRole::Be);
        let restarted = render(&fixture.clone(), ClusterProcessRole::Fe);
        for config in [&fe, &be, &restarted] {
            assert_eq!(
                config["native_trust"]["deployment_id"].as_str(),
                Some(expected)
            );
            assert_eq!(
                config["native_trust"]["transport"]["mode"].as_str(),
                Some("automatic")
            );
            assert_eq!(
                config["native_trust"]["shared_secret"].as_str(),
                Some(format!("${{ENV:{SYSTEM_NATIVE_TRUST_SECRET_ENV}}}").as_str())
            );
        }
        assert_eq!(be["cluster"]["advertise_host"].as_str(), Some("localhost"));
        assert_eq!(
            be["cluster"]["frontend_endpoint"].as_str(),
            Some("localhost:29070")
        );
        let frontend_probe = fixture.probe_trust().expect("original frontend probe");
        let backend_probe = fixture
            .backend_probe_trust()
            .expect("original backend probe");
        let domain = DeploymentId::from_node_environment(expected).unwrap();
        assert_eq!(frontend_probe.deployment_id(), &domain);
        assert_eq!(backend_probe.deployment_id(), &domain);
        assert_eq!(
            frontend_probe.local_process_identity(),
            Some(NativeProcessIdentity::Frontend(fixture.probe_frontend))
        );
        assert_eq!(
            backend_probe.local_process_identity(),
            Some(NativeProcessIdentity::Backend(fixture.probe_backend))
        );
    }

    #[test]
    fn explicit_native_deployment_rejects_invalid_identifiers() {
        for id in [
            "",
            " leading",
            "trailing ",
            "Uppercase",
            "with/slash",
            "-edge",
        ] {
            assert!(
                NativeTrustFixture::default()
                    .with_deployment_id(id)
                    .is_err()
            );
        }
    }

    fn rendered_native_trust_fixture() -> PreparedNativeTrustFixture {
        PreparedNativeTrustFixture {
            fixture: NativeTrustFixture::plaintext_ip(),
            shared_secret: "test-only-fixture-secret".to_string(),
            probe_frontend: novarocks_types::FrontendProcessId::new_v7(),
            probe_backend: novarocks_types::BackendProcessId::new_v7(),
            pem_paths: NativeTrustPemPaths {
                certificate_chain: PathBuf::from("/tmp/novarocks-test-leaf.pem"),
                private_key: PathBuf::from("/tmp/novarocks-test-leaf-key.pem"),
                trust_roots: PathBuf::from("/tmp/novarocks-test-roots.pem"),
            },
        }
    }

    static BASE_CONFIG: &str = r#"
[state_store]
provider = "sqlite"
cluster_id = "novarocks-sql-test-cross-process"
path = "tmp/novarocks-sql-test-state-store.sqlite"

[catalog_source]
mode = "dynamic-state-store"

[standalone_server]
trino_port = 8080
user = "root"

[[connector.credentials]]
purpose = "object-store-data"
name = "test-data"
generation = "v1"
kind = "s3"
access_key_id = "admin"
access_key_secret = "admin123"

[[connector.credentials]]
purpose = "object-store-metadata"
name = "test-metadata"
generation = "v1"
kind = "s3"
access_key_id = "admin"
access_key_secret = "admin123"
"#;

    #[test]
    fn render_cross_process_config_patches_fe_and_be_independently() {
        let runtime = make_runtime_1be();

        let fe = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Fe, 0, &runtime)
            .expect("render fe config");
        let be = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Be, 0, &runtime)
            .expect("render be config");

        let fe_value: toml::Value = fe.parse().expect("parse fe toml");
        let be_value: toml::Value = be.parse().expect("parse be toml");

        assert_eq!(
            fe_value["state_store"]["path"].as_str(),
            Some("tmp/novarocks-sql-test-state-store.sqlite")
        );
        assert!(
            fe_value.get("metadata").is_none(),
            "FE rendering must not create a legacy metadata store"
        );
        assert_eq!(
            fe_value["connector"]["credentials"][0]["purpose"].as_str(),
            Some("object-store-metadata")
        );
        assert_eq!(
            fe_value["connector"]["credentials"][0]["name"].as_str(),
            Some("test-metadata")
        );
        assert_eq!(
            fe_value["connector"]["credentials"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(fe_value["server"]["host"].as_str(), Some("127.0.0.1"));
        assert_eq!(fe_value["server"]["http_port"].as_integer(), Some(28080));
        assert_eq!(fe_value["server"]["grpc_port"].as_integer(), Some(29070));
        assert_eq!(
            fe_value["standalone_server"]["trino_port"].as_integer(),
            Some(i64::from(runtime.fe_trino_port))
        );
        assert_eq!(fe_value["standalone_server"]["user"].as_str(), Some("root"));
        assert_eq!(fe_value["cluster"]["role"].as_str(), Some("fe"));
        assert_eq!(
            fe_value["catalog_source"]["mode"].as_str(),
            Some("dynamic-state-store")
        );
        assert_eq!(
            fe_value["cluster"]["heartbeat_interval_ms"].as_integer(),
            Some(500)
        );
        assert_eq!(
            fe_value["cluster"]["heartbeat_timeout_retries"].as_integer(),
            Some(2)
        );
        assert!(fe_value["cluster"].get("backends").is_none());

        assert!(
            be_value.get("state_store").is_none(),
            "BE rendering must not own frontend StateStore"
        );
        assert!(
            be_value.get("catalog_source").is_none(),
            "BE rendering must not retain the FE catalog source"
        );
        assert!(
            be_value.get("metadata").is_none(),
            "BE rendering must not create a legacy metadata store"
        );
        assert_eq!(
            be_value["connector"]["credentials"][0]["generation"].as_str(),
            Some("v1")
        );
        assert_eq!(
            be_value["connector"]["credentials"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(be_value["server"]["host"].as_str(), Some("127.0.0.1"));
        assert_eq!(be_value["server"]["http_port"].as_integer(), Some(18080));
        assert_eq!(be_value["server"]["grpc_port"].as_integer(), Some(19070));
        assert_eq!(be_value["standalone_server"]["user"].as_str(), Some("root"));
        assert!(
            be_value
                .get("standalone_server")
                .and_then(|value| value.get("trino_port"))
                .is_none()
        );
        assert_eq!(be_value["cluster"]["role"].as_str(), Some("be"));
        assert_eq!(
            be_value["cluster"]["frontend_endpoint"].as_str(),
            Some("127.0.0.1:29070")
        );
        assert!(
            be_value
                .get("cluster")
                .and_then(|value| value.get("backends"))
                .is_none()
        );
        assert!(
            be_value
                .get("cluster")
                .and_then(|value| value.get("heartbeat_interval_ms"))
                .is_none()
        );
        assert!(
            be_value
                .get("cluster")
                .and_then(|value| value.get("heartbeat_timeout_retries"))
                .is_none()
        );
    }

    #[test]
    fn native_trust_fixture_renders_env_secret_and_exact_advertise_reference() {
        let runtime = make_runtime_1be();
        let mut root =
            render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Fe, 0, &runtime)
                .expect("render base FE config")
                .parse::<Value>()
                .expect("parse rendered config");
        let root = root.as_table_mut().expect("config root table");
        let fixture = PreparedNativeTrustFixture {
            fixture: NativeTrustFixture::automatic_dns(),
            shared_secret: "test-only-fixture-secret".to_string(),
            probe_frontend: novarocks_types::FrontendProcessId::new_v7(),
            probe_backend: novarocks_types::BackendProcessId::new_v7(),
            pem_paths: NativeTrustPemPaths {
                certificate_chain: PathBuf::from("/not-retained/leaf.pem"),
                private_key: PathBuf::from("/not-retained/leaf-key.pem"),
                trust_roots: PathBuf::from("/not-retained/roots.pem"),
            },
        };
        fixture.apply_config(root);
        let cluster = table_mut(root, "cluster");
        cluster.insert(
            "advertise_host".to_string(),
            Value::String(fixture.fixture.advertise_host().to_string()),
        );
        let rendered = toml::to_string(root).expect("serialize rendered fixture config");
        assert!(rendered.contains("${ENV:NOVAROCKS_SYSTEM_NATIVE_TRUST_SECRET}"));
        assert_eq!(
            root["native_trust"]["transport"]["mode"].as_str(),
            Some("automatic")
        );
        assert_eq!(
            root["cluster"]["advertise_host"].as_str(),
            Some("localhost")
        );
        assert!(
            root["native_trust"]["transport"]
                .get("private_key_path")
                .is_none(),
            "automatic profile must not emit PEM paths"
        );

        let be = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Be,
            be_index: 0,
            runtime: &runtime,
            be_advertised_grpc_port: None,
            be_advertised_control_grpc_port: None,
            runtime_dir: Path::new("/tmp/novarocks-native-trust-reference"),
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: Vec::new(),
            native_trust_fixture: &fixture,
        })
        .expect("render automatic BE config");
        let be: Value = be.parse().expect("parse automatic BE config");
        assert_eq!(
            be["cluster"]["frontend_endpoint"].as_str(),
            Some("localhost:29070"),
            "BE announce must use the same DNS reference as the FE automatic TLS listener"
        );
    }

    #[test]
    fn render_cross_process_config_does_not_add_runtime_selector() {
        let runtime = make_runtime_1be();

        let fe = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Fe, 0, &runtime)
            .expect("render fe config");
        let be = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Be, 0, &runtime)
            .expect("render be config");

        let fe_value: toml::Value = fe.parse().expect("parse fe toml");
        let be_value: toml::Value = be.parse().expect("parse be toml");

        assert!(
            fe_value.get("runtime").is_none(),
            "FE config must not add a runtime selector"
        );
        assert!(
            be_value.get("runtime").is_none(),
            "BE config must not add a runtime selector"
        );
    }

    #[test]
    fn render_cross_process_config_preserves_retired_base_runtime_key() {
        let runtime = make_runtime_1be();
        let retired_key = ["plan", "wire", "format"].join("_");
        let base_config = format!("{}\n[runtime]\n{retired_key} = \"thrift\"\n", BASE_CONFIG);

        let fe = render_cross_process_config(&base_config, ClusterProcessRole::Fe, 0, &runtime)
            .expect("render fe config");
        let be = render_cross_process_config(&base_config, ClusterProcessRole::Be, 0, &runtime)
            .expect("render be config");

        let fe_value: toml::Value = fe.parse().expect("parse fe toml");
        let be_value: toml::Value = be.parse().expect("parse be toml");

        assert_eq!(
            fe_value["runtime"]
                .get(&retired_key)
                .and_then(Value::as_str),
            Some("thrift"),
            "renderer must leave retired base keys for the product loader to reject"
        );
        assert_eq!(
            be_value["runtime"]
                .get(&retired_key)
                .and_then(Value::as_str),
            Some("thrift"),
            "renderer must leave retired base keys for the product loader to reject"
        );
    }

    #[test]
    fn ordinary_cross_process_launches_do_not_share_persisted_backend_rows() {
        let runtime = make_runtime_1be();
        let native_trust_fixture = rendered_native_trust_fixture();
        let first_runtime = Path::new("/tmp/novarocks-cross-process-run-a");
        let second_runtime = Path::new("/tmp/novarocks-cross-process-run-b");

        let first = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Fe,
            be_index: 0,
            runtime: &runtime,
            be_advertised_grpc_port: None,
            be_advertised_control_grpc_port: None,
            runtime_dir: first_runtime,
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: Vec::new(),
            native_trust_fixture: &native_trust_fixture,
        })
        .unwrap()
        .parse::<Value>()
        .unwrap();
        let second = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Fe,
            be_index: 0,
            runtime: &runtime,
            be_advertised_grpc_port: None,
            be_advertised_control_grpc_port: None,
            runtime_dir: second_runtime,
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: Vec::new(),
            native_trust_fixture: &native_trust_fixture,
        })
        .unwrap()
        .parse::<Value>()
        .unwrap();

        assert_eq!(
            first["state_store"]["path"].as_str(),
            first_runtime.join("frontend-state.sqlite").to_str()
        );
        assert_eq!(
            second["state_store"]["path"].as_str(),
            second_runtime.join("frontend-state.sqlite").to_str()
        );
        assert!(first.get("metadata").is_none());
        assert!(second.get("metadata").is_none());
        assert_ne!(
            first["state_store"]["path"], second["state_store"]["path"],
            "ephemeral clusters must not restore stale backend rows from another launch"
        );
        assert!(
            first.get("debug").is_none(),
            "ordinary cross-process config must not render debug knobs"
        );
        assert!(
            second.get("debug").is_none(),
            "ordinary cross-process config must not render debug knobs"
        );
    }

    #[test]
    fn frozen_role_catalog_files_are_copied_with_the_role_config() {
        use preconfigured_catalog::{PreparedRoleCatalogDirectory, RoleCatalogFixture};

        let root = tempfile::tempdir().unwrap();
        let fixture = PreparedRoleCatalogDirectory::prepare(
            &root.path().join("fixture"),
            &[RoleCatalogFixture {
                name: "fixture_catalog".into(),
                properties: BTreeMap::from([("connector.name".into(), "iceberg".into())]),
                extension: Some(BTreeMap::from([(
                    "iceberg.rest.allowed-credential-origins".into(),
                    "https://credentials.example".into(),
                )])),
                trino_compatible: true,
            }],
        )
        .unwrap();
        assert!(PreparedRoleCatalogDirectory::prepare(fixture.root(), &[]).is_err());
        let output = root.path().join("runtime");
        fs::create_dir(&output).unwrap();
        let runtime = make_runtime_1be();
        let trust = rendered_native_trust_fixture();
        let overlay = fixture.overlay().unwrap();
        for role in [ClusterProcessRole::Fe, ClusterProcessRole::Be] {
            let rendered = render_cross_process_launch_config(CrossProcessLaunchConfig {
                base_config: BASE_CONFIG,
                role,
                be_index: 0,
                runtime: &runtime,
                be_advertised_grpc_port: None,
                be_advertised_control_grpc_port: None,
                runtime_dir: &output,
                query_lifecycle_faults_enabled: false,
                cleanup_faults_enabled: false,
                overlays: vec![&overlay],
                native_trust_fixture: &trust,
            })
            .unwrap();
            let rendered = bind_role_catalog_config(rendered, Some(fixture.root())).unwrap();
            let (directory, _) = role_directory::write_role_directory(
                &output,
                role,
                0,
                &rendered,
                Some(fixture.root()),
                LaunchProfile::Performance,
            )
            .unwrap();
            let config = fs::read_to_string(directory.join("config.properties")).unwrap();
            assert!(
                config
                    .lines()
                    .any(|line| line == "catalog.config-dir=etc/catalog")
            );
            assert_eq!(
                PreparedRoleCatalogDirectory::digest(&directory).unwrap(),
                fixture.sha256()
            );
        }
    }

    #[test]
    fn render_cross_process_config_empty_base_patches_fe_heartbeat_only() {
        let runtime = make_runtime_1be();

        let fe = render_cross_process_config("", ClusterProcessRole::Fe, 0, &runtime)
            .expect("render fe config");
        let be = render_cross_process_config("", ClusterProcessRole::Be, 0, &runtime)
            .expect("render be config");

        let fe_value: toml::Value = fe.parse().expect("parse fe toml");
        let be_value: toml::Value = be.parse().expect("parse be toml");

        assert_eq!(fe_value["cluster"]["role"].as_str(), Some("fe"));
        assert_eq!(
            fe_value["cluster"]["heartbeat_interval_ms"].as_integer(),
            Some(500)
        );
        assert_eq!(
            fe_value["cluster"]["heartbeat_timeout_retries"].as_integer(),
            Some(2)
        );
        assert!(fe_value["cluster"].get("backends").is_none());

        assert_eq!(be_value["cluster"]["role"].as_str(), Some("be"));
        assert!(
            be_value
                .get("cluster")
                .and_then(|value| value.get("heartbeat_interval_ms"))
                .is_none()
        );
        assert!(
            be_value
                .get("cluster")
                .and_then(|value| value.get("heartbeat_timeout_retries"))
                .is_none()
        );
    }

    #[test]
    fn render_cross_process_config_2be_fe_has_no_backend_seeds() {
        let runtime = make_runtime_2be();

        let fe = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Fe, 0, &runtime)
            .expect("render fe config");
        let fe_value: toml::Value = fe.parse().expect("parse fe toml");

        assert_eq!(fe_value["cluster"]["role"].as_str(), Some("fe"));
        assert_eq!(
            fe_value["cluster"]["heartbeat_interval_ms"].as_integer(),
            Some(500)
        );
        assert_eq!(
            fe_value["cluster"]["heartbeat_timeout_retries"].as_integer(),
            Some(2)
        );
        assert!(fe_value["cluster"].get("backends").is_none());
    }

    #[test]
    fn render_cross_process_config_2be_each_be_has_own_ports() {
        let runtime = make_runtime_2be();

        let be0 = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Be, 0, &runtime)
            .expect("render be0 config");
        let be1 = render_cross_process_config(BASE_CONFIG, ClusterProcessRole::Be, 1, &runtime)
            .expect("render be1 config");

        let be0_value: toml::Value = be0.parse().expect("parse be0 toml");
        let be1_value: toml::Value = be1.parse().expect("parse be1 toml");

        // BE[0]
        assert_eq!(be0_value["cluster"]["role"].as_str(), Some("be"));
        assert_eq!(
            be0_value["cluster"]["frontend_endpoint"].as_str(),
            Some("127.0.0.1:29070")
        );
        assert!(
            be0_value
                .get("cluster")
                .and_then(|c| c.get("backends"))
                .is_none()
        );
        assert_eq!(be0_value["server"]["http_port"].as_integer(), Some(18080));
        assert_eq!(be0_value["server"]["grpc_port"].as_integer(), Some(19070));

        // BE[1]
        assert_eq!(be1_value["cluster"]["role"].as_str(), Some("be"));
        assert_eq!(
            be1_value["cluster"]["frontend_endpoint"].as_str(),
            Some("127.0.0.1:29070")
        );
        assert!(
            be1_value
                .get("cluster")
                .and_then(|c| c.get("backends"))
                .is_none()
        );
        assert_eq!(be1_value["server"]["http_port"].as_integer(), Some(18081));
        assert_eq!(be1_value["server"]["grpc_port"].as_integer(), Some(19071));

        // Ports must differ between the two BEs.
        assert_ne!(
            be0_value["server"]["http_port"].as_integer(),
            be1_value["server"]["http_port"].as_integer()
        );
        assert_ne!(
            be0_value["server"]["grpc_port"].as_integer(),
            be1_value["server"]["grpc_port"].as_integer()
        );
    }

    #[test]
    fn reserved_runtime_ports_new_2_yields_distinct_data_control_and_http_ports() {
        let reserved = ReservedRuntimePorts::new(2).expect("reserve 2 BE port triples");
        assert_eq!(reserved.be_ports.len(), 2);
        let http0 = reserved.be_ports[0].http.port();
        let grpc0 = reserved.be_ports[0].grpc.port();
        let http1 = reserved.be_ports[1].http.port();
        let grpc1 = reserved.be_ports[1].grpc.port();
        // Every reserved Data, Control, and HTTP port must be distinct.
        let control0 = reserved.be_ports[0].control_grpc.port();
        let control1 = reserved.be_ports[1].control_grpc.port();
        let ports = [http0, grpc0, control0, http1, grpc1, control1];
        for i in 0..ports.len() {
            for j in (i + 1)..ports.len() {
                assert_ne!(
                    ports[i], ports[j],
                    "BE port pair ports must all be distinct: {:?}",
                    ports
                );
            }
        }
    }

    #[test]
    fn remove_fe_state_store_destroys_sidecars_keeps_other_artifacts_and_tolerates_absence() {
        let repo_root = std::env::current_dir().expect("current dir");
        let runtime_root = repo_root.join("tests/cluster-harness/.test-runtime");
        fs::create_dir_all(&runtime_root).expect("create runtime root");
        let dir = runtime_root.join(format!(
            "remove_fe_state_store_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock before unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&dir).expect("create wipe test dir");

        let store = dir.join(FE_STATE_STORE_FILE_NAME);
        let wal = dir.join(format!("{FE_STATE_STORE_FILE_NAME}-wal"));
        let shm = dir.join(format!("{FE_STATE_STORE_FILE_NAME}-shm"));
        // The wipe must not touch anything else the launch keeps in the same
        // runtime directory: the lake warehouse and the process logs live here.
        let unrelated = dir.join("fe.log");
        for path in [&store, &wal, &shm, &unrelated] {
            fs::write(path, b"x").expect("create fixture file");
        }
        let fe_config = dir.join("fe.toml");
        fs::create_dir(&fe_config).expect("create SQLite FE role directory");
        fs::write(
            fe_config.join("novarocks.properties"),
            preconfigured_catalog::java_properties(&BTreeMap::from([(
                "novarocks.state-store.path".to_owned(),
                store.to_str().unwrap().to_owned(),
            )])),
        )
        .expect("write SQLite role properties");
        assert_eq!(
            observe_fe_state_store(&dir).expect("observe offline file sizes"),
            FeStateStoreFiles {
                main_bytes: Some(1),
                wal_bytes: Some(1),
                shared_memory_bytes: Some(1),
            }
        );

        let removed = remove_fe_state_store(&dir, &fe_config).expect("remove FE state store");
        assert_eq!(
            removed,
            vec![store.clone(), wal.clone(), shm.clone()],
            "the main database and both WAL sidecars must be destroyed"
        );
        assert!(!store.exists(), "main database must be gone");
        assert!(!wal.exists(), "WAL journal must be gone");
        assert!(!shm.exists(), "shared-memory index must be gone");
        assert_eq!(
            observe_fe_state_store(&dir).expect("observe after wipe"),
            FeStateStoreFiles::default()
        );
        assert!(
            unrelated.exists(),
            "wiping the durable store must not remove unrelated runtime artifacts"
        );

        let removed_again =
            remove_fe_state_store(&dir, &fe_config).expect("absent store is not an error");
        assert!(
            removed_again.is_empty(),
            "a second wipe removes nothing and still succeeds: {removed_again:?}"
        );

        // A provider that keeps its store outside this directory must fail
        // loudly: a silent no-op would let a caller assert "the FE lost every
        // durable record" while every record was still readable.
        let outside_config = dir.join("outside");
        fs::create_dir(&outside_config).unwrap();
        fs::write(
            outside_config.join("novarocks.properties"),
            "novarocks.state-store.path=/elsewhere.sqlite\n",
        )
        .unwrap();
        let refusal = remove_fe_state_store(&dir, &outside_config)
            .expect_err("a SQLite store outside the launch must refuse the wipe");
        assert!(format!("{refusal:#}").contains("launch-owned database"));

        fs::remove_dir_all(&dir).expect("cleanup wipe test dir");
    }

    #[test]
    fn runtime_dir_guard_removes_directory_on_drop_and_keeps_it_when_disarmed() {
        let repo_root = std::env::current_dir().expect("current dir");
        let runtime_root = repo_root.join("tests/cluster-harness/.test-runtime");
        fs::create_dir_all(&runtime_root).expect("create runtime root");

        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before unix epoch")
            .as_nanos();
        let dir = runtime_root.join(format!(
            "runtime_dir_guard_{}_{}",
            std::process::id(),
            nanos
        ));
        fs::create_dir_all(&dir).expect("create runtime dir");

        {
            let guard = RuntimeDirGuard::new(dir.clone());
            drop(guard);
        }
        assert!(!dir.exists(), "runtime dir should be removed on drop");

        fs::create_dir_all(&dir).expect("recreate runtime dir");
        let guard = RuntimeDirGuard::new(dir.clone());
        let dir = guard.into_path();
        assert!(
            dir.exists(),
            "disarmed runtime dir should remain for caller cleanup"
        );

        fs::remove_dir_all(&dir).expect("cleanup runtime dir");
    }

    #[test]
    fn fragment_failure_token_publish_is_complete_and_does_not_clobber_an_existing_arm() {
        let repo_root = std::env::current_dir().expect("current dir");
        let runtime_root = repo_root.join("tests/sql/.runtime/unit");
        fs::create_dir_all(&runtime_root).expect("create runtime root");
        let dir = runtime_root.join(format!(
            "fragment_failure_publish_{}_{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock before unix epoch")
                .as_nanos()
        ));
        fs::create_dir_all(&dir).expect("create fragment failure test dir");
        let trigger = dir.join("be_1.fragment_failure_trigger");

        publish_fragment_failure_token(&trigger, "step-token-17")
            .expect("publish complete fragment failure token");
        assert_eq!(
            fs::read_to_string(&trigger).expect("read published trigger"),
            "step-token-17"
        );

        let error = publish_fragment_failure_token(&trigger, "replacement-token")
            .expect_err("a second arm must not replace the active trigger");
        assert!(
            format!("{error:#}").contains("publish fragment executor failure trigger"),
            "{error:#}"
        );
        assert_eq!(
            fs::read_to_string(&trigger).expect("read original trigger"),
            "step-token-17"
        );
        fs::remove_dir_all(dir).expect("cleanup fragment failure test dir");
    }

    #[test]
    fn prometheus_labeled_gauge_requires_one_exact_sample() {
        let metrics = concat!(
            "novarocks_backend_query_execution_resources{resource=\"stage_active_builders\"} 7\n",
            "novarocks_backend_query_execution_resources{resource=\"stage_encoded_bytes\"} 11\n",
            "novarocks_backend_query_execution_resources{resource=\"native_query_active_tasks\"} 3\n",
        );
        assert_eq!(
            prometheus_labeled_gauge(
                metrics,
                QUERY_EXECUTION_RESOURCE_METRIC,
                "resource",
                "stage_active_builders"
            )
            .expect("read exact resource sample"),
            7.0
        );
        assert_eq!(
            prometheus_labeled_gauge(
                metrics,
                QUERY_EXECUTION_RESOURCE_METRIC,
                "resource",
                "native_query_active_tasks"
            )
            .expect("read exact native fragment activity sample"),
            3.0
        );
        assert!(
            prometheus_labeled_gauge(
                metrics,
                QUERY_EXECUTION_RESOURCE_METRIC,
                "resource",
                "native_query_contexts_active"
            )
            .is_err()
        );
    }

    #[test]
    fn prometheus_labeled_sample_names_one_publication_terminal() {
        // Four labels, and three of the samples differ from the wanted one in
        // exactly one label each: a matcher that checked fewer labels, or that
        // matched substrings loosely, would pick up a neighbour.
        let metrics = concat!(
            "novarocks_dml_publication_terminal_total{family=\"write\",phase=\"pre_dispatch\",disposition=\"known_uncommitted\",finalization=\"not_applicable\"} 4\n",
            "novarocks_dml_publication_terminal_total{family=\"write\",phase=\"dispatch_possible\",disposition=\"known_uncommitted\",finalization=\"not_applicable\"} 5\n",
            "novarocks_dml_publication_terminal_total{family=\"data_mutation\",phase=\"pre_dispatch\",disposition=\"known_uncommitted\",finalization=\"not_applicable\"} 6\n",
            "novarocks_dml_publication_terminal_total{family=\"write\",phase=\"pre_dispatch\",disposition=\"commit_unknown\",finalization=\"not_applicable\"} 7\n",
        );
        assert_eq!(
            prometheus_labeled_sample(
                metrics,
                DML_PUBLICATION_TERMINAL_METRIC,
                &[
                    ("family", "write"),
                    ("phase", "pre_dispatch"),
                    ("disposition", "known_uncommitted"),
                    ("finalization", "not_applicable"),
                ],
            )
            .expect("read the exact publication terminal sample"),
            4.0
        );
        // A combination the frontend has not published is an error rather than
        // a zero: reading it as zero would turn a renamed label into a
        // permanently satisfied assertion.
        assert!(
            prometheus_labeled_sample(
                metrics,
                DML_PUBLICATION_TERMINAL_METRIC,
                &[
                    ("family", "write"),
                    ("phase", "dispatch_possible"),
                    ("disposition", "known_committed"),
                    ("finalization", "succeeded"),
                ],
            )
            .is_err()
        );
        // A partially specified label set matches more than one sample, which
        // must be refused rather than silently resolved to the first.
        assert!(
            prometheus_labeled_sample(
                metrics,
                DML_PUBLICATION_TERMINAL_METRIC,
                &[("family", "write"), ("phase", "pre_dispatch")],
            )
            .is_err()
        );
    }

    #[test]
    fn role_scoped_metrics_reject_foreign_role_families() {
        let frontend = FRONTEND_METRIC_FAMILIES.join("\n");
        assert_contains_metric_families(&frontend, &FRONTEND_METRIC_FAMILIES, "FE")
            .expect("frontend body includes every frontend family");
        assert_excludes_metric_families(&frontend, &BACKEND_METRIC_FAMILIES, "FE")
            .expect("frontend body excludes backend families");

        let backend = BACKEND_METRIC_FAMILIES.join("\n");
        assert_contains_metric_families(&backend, &BACKEND_METRIC_FAMILIES, "BE")
            .expect("backend body includes every backend family");
        assert_excludes_metric_families(&backend, &FRONTEND_METRIC_FAMILIES, "BE")
            .expect("backend body excludes frontend families");
        let error = assert_excludes_metric_families(
            &format!("{backend}\n{}", FRONTEND_METRIC_FAMILIES[0]),
            &FRONTEND_METRIC_FAMILIES,
            "BE",
        )
        .expect_err("backend leak must fail the role boundary");
        assert!(
            error.to_string().contains(FRONTEND_METRIC_FAMILIES[0]),
            "{error:#}"
        );
    }

    #[test]
    fn child_environment_applies_common_be_values_and_index_overrides() {
        let common = BTreeMap::from([
            ("COMMON".to_string(), "yes".to_string()),
            ("OVERRIDE".to_string(), "common".to_string()),
        ]);
        let overrides = BTreeMap::from([(
            1,
            BTreeMap::from([("OVERRIDE".to_string(), "be-1".to_string())]),
        )]);
        let environments =
            resolve_be_environments(&common, &overrides, 3).expect("resolve BE environments");
        assert_eq!(environments.len(), 3);
        assert_eq!(environments[0]["OVERRIDE"], "common");
        assert_eq!(environments[1]["OVERRIDE"], "be-1");
        assert_eq!(environments[2]["COMMON"], "yes");
    }

    #[test]
    fn child_environment_rejects_out_of_range_be_override() {
        let overrides = BTreeMap::from([(
            2,
            BTreeMap::from([("MARKER".to_string(), "value".to_string())]),
        )]);
        let error = resolve_be_environments(&BTreeMap::new(), &overrides, 2)
            .expect_err("out of range override must fail");
        assert!(format!("{error:#}").contains("out of bounds"));
    }

    #[test]
    fn be_config_overlay_rejects_out_of_range_index() {
        let overrides =
            BTreeMap::from([(2, "[runtime]\noperator_buffer_chunks = 1\n".to_string())]);
        let error = validate_be_config_overrides(&overrides, 2)
            .expect_err("out of range config overlay must fail");
        assert!(format!("{error:#}").contains("out of bounds"));
    }

    #[test]
    fn per_be_config_overlay_applies_after_common_overlay() {
        let runtime = make_runtime_1be();
        let fixture = rendered_native_trust_fixture();
        let output = tempfile::tempdir().unwrap();
        let rendered = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Be,
            be_index: 0,
            runtime: &runtime,
            be_advertised_grpc_port: None,
            be_advertised_control_grpc_port: None,
            runtime_dir: output.path(),
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: vec![
                "[runtime]\noperator_buffer_chunks = 11\n",
                "[runtime]\noperator_buffer_chunks = 29\n",
            ],
            native_trust_fixture: &fixture,
        })
        .expect("render BE config with ordered overlays");
        let (directory, _) = role_directory::write_role_directory(
            output.path(),
            ClusterProcessRole::Be,
            0,
            &rendered,
            None,
            LaunchProfile::Performance,
        )
        .unwrap();
        let properties = fs::read_to_string(directory.join("novarocks.properties")).unwrap();
        assert!(
            properties
                .lines()
                .any(|line| line == "novarocks.runtime.operator-buffer-chunks=29")
        );
        assert!(!properties.contains("operator-buffer-chunks=11"));
    }

    #[test]
    fn per_be_config_overlay_cannot_change_harness_owned_keys() {
        let runtime = make_runtime_1be();
        let fixture = rendered_native_trust_fixture();
        let error = render_cross_process_launch_config(CrossProcessLaunchConfig {
            base_config: BASE_CONFIG,
            role: ClusterProcessRole::Be,
            be_index: 0,
            runtime: &runtime,
            be_advertised_grpc_port: None,
            be_advertised_control_grpc_port: None,
            runtime_dir: Path::new("/tmp/novarocks-be-config-overlay-guard"),
            query_lifecycle_faults_enabled: false,
            cleanup_faults_enabled: false,
            overlays: vec!["[cluster]\nrole = 'fe'\n"],
            native_trust_fixture: &fixture,
        })
        .expect_err("per-BE config overlay must preserve harness-owned cluster keys");
        assert!(format!("{error:#}").contains("cannot modify [cluster]"));
    }

    #[test]
    fn config_overlay_merges_allowed_tables_and_rejects_harness_owned_values() {
        let mut config: Value = BASE_CONFIG.parse().expect("parse base config");
        let root = config.as_table_mut().expect("config root");
        merge_safe_config_overlay(
            root,
            "[standalone_server]\nmv_refresh_scheduler_enabled = true\n[runtime]\noperator_buffer_chunks = 42\n",
        )
        .expect("merge safe overlay");
        assert_eq!(
            root["standalone_server"]["mv_refresh_scheduler_enabled"].as_bool(),
            Some(true)
        );
        assert_eq!(
            root["runtime"]["operator_buffer_chunks"].as_integer(),
            Some(42)
        );
        merge_safe_config_overlay(
            root,
            "[[connector.credentials]]\npurpose = 'object-store-data'\nname = 'test-data'\ngeneration = 'v1'\nkind = 's3'\naccess_key_id = '${ENV:SCENARIO_ACCESS_KEY}'\naccess_key_secret = '${ENV:SCENARIO_SECRET_KEY}'\n",
        )
        .expect("replace shared fixture credentials with scenario credentials");
        let credentials = root["connector"]["credentials"]
            .as_array()
            .expect("credential array");
        assert_eq!(credentials.len(), 1);
        assert_eq!(credentials[0]["name"].as_str(), Some("test-data"));
        assert_eq!(
            credentials[0]["access_key_id"].as_str(),
            Some("${ENV:SCENARIO_ACCESS_KEY}")
        );
        assert!(merge_safe_config_overlay(root, "[cluster]\nrole = 'be'\n").is_err());
        assert!(merge_safe_config_overlay(root, "[server]\ngrpc_port = 1\n").is_err());
        assert!(merge_safe_config_overlay(root, "[server]\ncontrol_grpc_port = 1\n").is_err());
        merge_safe_config_overlay(
            root,
            "[server]\nfrontend_drain_timeout_ms = 500\nfrontend_cleanup_timeout_ms = 2000\n",
        )
        .expect("merge scenario-safe frontend drain budgets");
        assert_eq!(
            root["server"]["frontend_drain_timeout_ms"].as_integer(),
            Some(500)
        );
        assert!(merge_safe_config_overlay(root, "[standalone_server]\nmysql_port = 1\n").is_err());
        assert!(merge_safe_config_overlay(root, "[standalone_server]\ntrino_port = 1\n").is_err());
    }

    #[test]
    fn resource_convergence_allows_a_killed_backend_but_not_a_live_leak() {
        let baseline = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("native_query_contexts_active".to_string(), 0.0)]),
            }],
        };
        let exited = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: false,
                resources: BTreeMap::new(),
            }],
        };
        assert!(exited.convergence_failure(&baseline).is_none());

        let leaked = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("native_query_contexts_active".to_string(), 1.0)]),
            }],
        };
        assert!(
            leaked
                .convergence_failure(&baseline)
                .expect("live leak must be reported")
                .contains("native_query_contexts_active")
        );
    }

    #[test]
    fn resource_convergence_allows_preexisting_healthy_work_to_finish_releasing() {
        let baseline = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("catalog_query_pins".to_string(), 1.0)]),
            }],
        };
        let released = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("catalog_query_pins".to_string(), 0.0)]),
            }],
        };

        assert!(released.convergence_failure(&baseline).is_none());
    }

    #[test]
    fn resource_convergence_accepts_an_unchanged_live_backend_snapshot() {
        let baseline = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("native_query_contexts_active".to_string(), 0.0)]),
            }],
        };
        let retained = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("native_query_contexts_active".to_string(), 0.0)]),
            }],
        };

        assert!(retained.convergence_failure(&baseline).is_none());
    }

    #[test]
    fn resource_convergence_allows_existing_terminal_retention_to_expire() {
        let baseline = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("native_query_contexts_active".to_string(), 0.0)]),
            }],
        };
        let expired = QueryExecutionResourceSnapshot {
            fe_running: true,
            backends: vec![BackendResourceSnapshot {
                index: 0,
                process_running: true,
                resources: BTreeMap::from([("native_query_contexts_active".to_string(), 0.0)]),
            }],
        };

        assert!(expired.convergence_failure(&baseline).is_none());
    }
}
