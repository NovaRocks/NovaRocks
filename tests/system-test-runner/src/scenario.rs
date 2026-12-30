use anyhow::{Context, Result, bail};
use novarocks_cluster_harness::reference_inputs::{ReferenceInput, ResolvedReference};
use novarocks_cluster_harness::{
    CrossProcessChildEnvironment, CrossProcessCluster, CrossProcessConfigOverlay,
    CrossProcessRootReplyFaultConfig, CrossProcessRpcFaultProxyConfig, LaunchProfile,
    RpcTrustFixture, TestClusterOwner,
};
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub trait Scenario: Send + Sync {
    fn name(&self) -> &'static str;

    fn features(&self) -> ScenarioFeatures;

    /// Concurrent fixture bytes outside the already running host workload.
    /// Logical reservations are not allocations and must not be counted.
    fn memory_trial_inputs(&self) -> Result<Vec<(&'static str, u64)>> {
        Ok(Vec::new())
    }

    /// Native input and execution declarations published by the scenario owner.
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::default()
    }

    /// Validates runner-wide inputs before any selected scenario launches a
    /// process. Scenarios with special profiles fail here.
    fn validate_runner_inputs(&self, _launch_profile: LaunchProfile) -> Result<()> {
        Ok(())
    }

    /// Applies the effective profile after preflight, before the scenario prepares resources.
    fn configure_launch_profile(&self, _profile: LaunchProfile) {}

    /// A profile fixed by this scenario's assertions or fixture. Unrestricted
    /// scenarios use the caller's ordinary launch profile.
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        None
    }

    /// Check fixed external inputs without acquiring a resource or spawning a
    /// program. Ordinary launch remains responsible for I/O and ownership.
    fn check_static_run_inputs(&self, _cluster_size: usize) -> Result<()> {
        Ok(())
    }

    /// Inspect a scenario-owned receipt and retain the resolved input for startup.
    fn bind_run_inputs(
        &self,
        _inspect: &mut dyn FnMut(&str) -> Result<(String, String)>,
    ) -> Result<serde_json::Value> {
        Ok(serde_json::json!({}))
    }

    /// A scenario may opt into the managed-runtime scope only when every
    /// application process is registered by the harness and all other
    /// effects are confined to the invocation's disposable local runtime.
    fn managed_runtime_only(&self) -> bool {
        false
    }

    /// Explicit stages with external fixtures
    /// remain discoverable and runnable by exact selector without joining the
    /// default functional baseline.
    fn is_explicit_stage(&self) -> bool {
        false
    }

    /// Runs every role from a copy of the selected program under
    /// `<scenario root>/installation/bin`. The scenario may install files
    /// beside it before launch. The runner removes the installation at the end.
    fn private_installation(&self) -> bool {
        false
    }

    fn child_environment(&self) -> CrossProcessChildEnvironment {
        CrossProcessChildEnvironment::default()
    }

    fn launch_config(&self, _scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            child_environment: self.child_environment(),
            ..Default::default()
        })
    }

    /// All setup and resulting role operations use the scenario's original clock.
    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: Instant,
    ) -> Result<ScenarioLaunchConfig> {
        check_scenario_deadline(deadline)?;
        self.launch_config(scenario_root)
    }

    /// Selected domain scenarios derive finite intent from their existing exact
    /// inputs before any role spawn. Default scenarios request no authority.
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _scenario_root: &Path,
        _cluster_size: usize,
        _original_deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(None)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()>;

    /// Opt-in independent neutral source; caller captures once before all role launch.
    fn root_observation_deadline(&self) -> Result<Option<Instant>> {
        Ok(None)
    }

    /// Releases an external fixture created while preparing this scenario.
    ///
    /// The runner calls this after both successful and failed cluster runs, as
    /// well as when cluster launch itself fails. Implementations must be
    /// idempotent because launch preparation can fail after allocating a
    /// fixture.
    fn teardown(&self) -> Result<()> {
        Ok(())
    }

    /// Supplies the original cluster owner's cleanup result for fixtures whose
    /// external writes could continue after a client exits.
    fn teardown_with_cluster_exit(&self, _cluster_exited: bool) -> Result<()> {
        self.teardown()
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ScenarioFeatures {
    pub primary: &'static str,
    pub secondary: &'static [&'static str],
}

impl ScenarioFeatures {
    pub const fn primary(primary: &'static str) -> Self {
        Self {
            primary,
            secondary: &[],
        }
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScenarioDeclaration {
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub reference_inputs: Vec<ReferenceInput>,
    #[serde(skip_serializing)]
    pub owned_inputs: Vec<OwnedInput>,
    pub env_inputs: Vec<ScenarioEnvironmentInput>,
    pub heavy: Option<ScenarioHeavyReason>,
    #[serde(skip)]
    pub paused_reason: Option<&'static str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub(crate) programs: Vec<&'static str>,
    pub fixture: ScenarioFixture,
    pub conditions: ScenarioConditions,
    pub observations: Vec<ScenarioObservation>,
}

impl ScenarioDeclaration {
    pub fn member(file: &str) -> Self {
        Self::definition(file, InputKind::Member)
    }

    pub fn container(file: &str) -> Self {
        Self::definition(file, InputKind::Container)
    }

    fn definition(file: &str, kind: InputKind) -> Self {
        Self {
            owned_inputs: vec![definition_input(file, kind)],
            ..Self::default()
        }
    }

    pub fn with_fixture(mut self, fixture: ScenarioFixture) -> Self {
        // The Spark clients are host-side Bash scripts. Their JVM is in
        // the Spark container. spark-sql users additionally declare Python.
        if matches!(fixture, ScenarioFixture::PrivateRestWithSpark) {
            self.programs.push("bash");
        }
        if matches!(
            fixture,
            ScenarioFixture::PrivateMvRest
                | ScenarioFixture::PrivateAggregateRest
                | ScenarioFixture::PrivateStockRest
        ) {
            self = self.with_environment(&[
                ScenarioEnv::optional_value("AWS_S3_ENDPOINT", "shared MinIO endpoint"),
                ScenarioEnv::optional_value(
                    "NOVAROCKS_ICEBERG_REST_MV_WAREHOUSE",
                    "shared MV warehouse",
                ),
                ScenarioEnv::optional_value(
                    "NOVA_FIXTURE_SHARED_OSS_AK",
                    "shared fixture access key",
                ),
                ScenarioEnv::optional_value(
                    "NOVA_FIXTURE_SHARED_OSS_SK",
                    "shared fixture secret key",
                ),
            ]);
        }
        if fixture.uses_selected_object_store() {
            for path in [
                "tests/system-test-runner/src/scenarios/mv_uea7.rs",
                "docker/iceberg-rest/oss_ops.py",
            ] {
                self.owned_inputs.push(OwnedInput {
                    path: path.into(),
                    kind: InputKind::Container,
                });
            }
            self = self.with_environment(&[
                ScenarioEnv::optional_value(
                    "NOVA_ENV_OBJECT_STORE_KIND",
                    "object store for the private REST catalog",
                ),
                ScenarioEnv::new(
                    "NOVA_ENV_OBJECT_STORE_CONFIG",
                    "file-content",
                    ScenarioEnvRequirement::Optional,
                    "task OSS configuration",
                ),
                ScenarioEnv::optional_value("NOVA_OSS_OPS_PYTHON", "OSS SDK interpreter"),
                ScenarioEnv::optional_value("NOVA_OSS_REGION", "OSS region"),
                ScenarioEnv::optional_value("NOVA_OSS_ROLE_NAME", "ECS RAM role"),
            ]);
        }
        self.fixture = fixture;
        self
    }

    pub fn with_programs(mut self, programs: &[&'static str]) -> Self {
        self.programs.extend_from_slice(programs);
        self
    }

    pub fn with_pause(mut self, reason: &'static str) -> Self {
        self.paused_reason = Some(reason);
        self
    }

    pub fn with_heavy(mut self, reason: ScenarioHeavyReason) -> Self {
        self.heavy = Some(reason);
        self
    }

    pub fn with_workers(mut self, count: usize) -> Self {
        self.conditions.workers = Some(count);
        self
    }

    pub fn with_environment(mut self, inputs: &[ScenarioEnv]) -> Self {
        self.env_inputs.extend(inputs.iter().map(|env| env.input));
        self.conditions.environment.extend_from_slice(inputs);
        self
    }

    pub fn with_references(mut self, inputs: &[ReferenceInput]) -> Self {
        self.reference_inputs.extend_from_slice(inputs);
        self
    }

    pub fn with_observation(mut self, observation: ScenarioObservation) -> Self {
        self.observations.push(observation);
        self
    }

    pub fn check_fixed_inputs(&self, workers: usize) -> Result<()> {
        if let Some(required) = self.conditions.workers {
            anyhow::ensure!(
                workers == required,
                "requires {required} workers, got {workers}"
            );
        }
        for input in &self.conditions.environment {
            if input.requirement == ScenarioEnvRequirement::Required {
                input.read()?;
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ScenarioFixture {
    #[default]
    None,
    Docker,
    LocalFilesystem,
    InProcessRest,
    PrivateRest,
    PrivateMvRest,
    PrivateStockRest,
    PrivateAggregateRest,
    PrivateWarehouseRest,
    PrivateLocalWarehouseRest,
    PrivateRestWithSpark,
    PublicationRest,
    PrivateLocalMvRest,
    PublishedRest,
    PublishedDataset,
    PublishedDatasetWithPrivateLocalWarehouseRest,
    PrivatePaimonWithSpark,
}

impl ScenarioFixture {
    pub(crate) fn uses_selected_object_store(self) -> bool {
        matches!(
            self,
            Self::PrivateStockRest
                | Self::PrivateMvRest
                | Self::PrivateAggregateRest
                | Self::PrivateWarehouseRest
        )
    }

    /// Whether the fixture starts Spark or needs a Spark image. The default
    /// scenarios must run without either.
    pub(crate) fn uses_spark(self) -> bool {
        matches!(
            self,
            Self::PrivateRestWithSpark | Self::PrivatePaimonWithSpark
        )
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ScenarioConditions {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workers: Option<usize>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub environment: Vec<ScenarioEnv>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum ScenarioEnvRequirement {
    Required,
    Optional,
    Conditional,
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ScenarioEnv {
    #[serde(flatten)]
    pub input: ScenarioEnvironmentInput,
    pub requirement: ScenarioEnvRequirement,
    pub purpose: &'static str,
}

impl ScenarioEnv {
    pub const fn new(
        name: &'static str,
        kind: &'static str,
        requirement: ScenarioEnvRequirement,
        purpose: &'static str,
    ) -> Self {
        Self {
            input: ScenarioEnvironmentInput { name, kind },
            requirement,
            purpose,
        }
    }

    pub const fn required_value(name: &'static str, purpose: &'static str) -> Self {
        Self::new(name, "value", ScenarioEnvRequirement::Required, purpose)
    }

    pub const fn required_file(name: &'static str, purpose: &'static str) -> Self {
        Self::new(
            name,
            "file-content",
            ScenarioEnvRequirement::Required,
            purpose,
        )
    }

    pub const fn optional_value(name: &'static str, purpose: &'static str) -> Self {
        Self::new(name, "value", ScenarioEnvRequirement::Optional, purpose)
    }

    /// The relevant fixture branch calls this for its conditional inputs.
    /// Environment values themselves never enter declaration output or errors.
    pub fn read(self) -> Result<std::ffi::OsString> {
        let name = self.input.name;
        let value = std::env::var_os(name)
            .filter(|value| !value.is_empty())
            .with_context(|| format!("missing {name} ({})", self.purpose))?;
        if self.input.kind == "file-content" {
            let file = fs::File::open(Path::new(&value))
                .with_context(|| format!("cannot read {name} ({})", self.purpose))?;
            anyhow::ensure!(file.metadata()?.is_file(), "{name} must name a file");
        }
        Ok(value)
    }
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(tag = "phase", content = "purpose", rename_all = "kebab-case")]
pub enum ScenarioObservation {
    Prelaunch(&'static str),
    AfterSetup(&'static str),
    DuringExecution(&'static str),
}

pub(crate) fn definition_input(file: &str, kind: InputKind) -> OwnedInput {
    const PACKAGE: &str = "tests/system-test-runner/";
    let file = file.replace('\\', "/");
    // Cargo normally emits a workspace-relative location. Package-relative
    // and absolute locations can also be emitted by direct or remapped builds.
    let relative = file
        .strip_prefix(PACKAGE)
        .or_else(|| {
            file.split_once("/tests/system-test-runner/")
                .map(|(_, path)| path)
        })
        .unwrap_or(&file);
    assert!(
        relative.starts_with("src/scenarios/"),
        "scenario definition location is outside the System scenario source directory: {file}"
    );
    OwnedInput {
        path: format!("{PACKAGE}{relative}"),
        kind,
    }
}

pub(crate) const PUBLISHED_ROLE_DIRECTORIES: &[ScenarioEnv] = {
    let [coordinator, worker0, worker1, worker2] =
        novarocks_cluster_harness::preconfigured_catalog::PUBLISHED_ROLE_DIRECTORY_ENVS;
    &[
        ScenarioEnv::required_value(coordinator, "published coordinator role directory"),
        ScenarioEnv::required_value(worker0, "published worker 0 role directory"),
        ScenarioEnv::required_value(worker1, "published worker 1 role directory"),
        ScenarioEnv::required_value(worker2, "published worker 2 role directory"),
    ]
};

pub(crate) const SUPPLIED_REST_PUBLICATION: ScenarioEnv = ScenarioEnv::required_file(
    "NOVA_ENV_REST_ENV_FILE",
    "published REST fixture configuration",
);

pub(crate) fn shared_fixture_environment() -> Result<PathBuf> {
    let path = PathBuf::from(SUPPLIED_REST_PUBLICATION.read()?)
        .canonicalize()
        .context("resolve documented shared REST fixture environment")?;
    anyhow::ensure!(
        path.is_file(),
        "shared REST fixture environment is not a file"
    );
    Ok(path)
}

pub(crate) fn check_scenario_deadline(deadline: Instant) -> Result<()> {
    anyhow::ensure!(
        Instant::now() < deadline,
        "system scenario deadline expired"
    );
    Ok(())
}

#[derive(Clone, Copy, Debug, Serialize)]
pub struct ScenarioEnvironmentInput {
    pub name: &'static str,
    pub kind: &'static str,
}

#[derive(Clone, Debug, Serialize)]
pub struct ScenarioHeavyReason {
    pub reason: &'static str,
    pub detail: &'static str,
}

#[derive(Debug, Clone, Default)]
pub struct ScenarioLaunchConfig {
    /// A scenario-owned template prepared from its declared inputs.
    pub role_template_dir: Option<PathBuf>,
    /// Optional narrower startup limit within the scenario's original clock.
    pub startup_deadline: Option<Instant>,
    pub child_environment: CrossProcessChildEnvironment,
    pub config_overlay: CrossProcessConfigOverlay,
    /// Opt-in bounded TCP fault proxies keyed by BE index. Empty preserves
    /// direct production endpoints for ordinary scenarios.
    pub fault_proxies: CrossProcessRpcFaultProxyConfig,
    /// Opt-in complete RootReply RPC faults; None preserves TCP routing.
    pub rpc_root_reply_fault: Option<CrossProcessRootReplyFaultConfig>,
    pub rpc_trust_fixture: RpcTrustFixture,
}

pub struct ScenarioContext {
    pub(crate) memory_peer: Option<crate::runner::memory_trials::Peer>,
    pub(crate) memory_warm: bool,
    reference: ResolvedReference,
    build: crate::build_information::BuildInformation,
    name: &'static str,
    work_baseline: Option<novarocks_cluster_harness::DetachedWorkSnapshot>,
    handle: CrossProcessCluster,
    scenario_root: PathBuf,
    deadline: Instant,
    actions: Vec<String>,
    phase_observations: Vec<ScenarioPhaseObservation>,
    binary: PathBuf,
    role_template_dir: PathBuf,
    role_template_sha256: String,
    cluster_size: usize,
    startup_timeout: Duration,
    launch_profile: LaunchProfile,
    started_at: SystemTime,
}

/// A retained, secret-free record of one system scenario outcome.
///
/// The cross-process handle removes its runtime directory after a successful
/// scenario. The evidence therefore belongs to the scenario artifact root,
/// not the disposable runtime directory. Failure diagnostics come from the
/// harness's redacted log collector; arbitrary error chains are deliberately
/// not persisted because a connector error can carry credential material.
#[derive(Debug, Serialize)]
struct ScenarioEvidence<'a> {
    schema_version: u32,
    scenario: &'a str,
    outcome: ScenarioEvidenceOutcome,
    exit_code: i32,
    started_unix_millis: u128,
    ended_unix_millis: u128,
    command: Vec<String>,
    source_revision: String,
    source_dirty: bool,
    source_tree_sha256: String,
    runner_build_identity: String,
    runner_executable: String,
    cargo_lock_sha256: String,
    platform: ScenarioPlatformIdentity,
    actions: &'a [String],
    /// Fixed-name phase observations. The API accepts only static labels and
    /// numeric identities, which keeps scenario evidence secret-free by
    /// construction.
    phase_observations: &'a [ScenarioPhaseObservation],
    runtime_dir: String,
    primary_binary: String,
    role_template_dir: String,
    role_template_sha256: String,
    cluster_size: usize,
    launch_profile: &'static str,
    process_launch_identities:
        Vec<novarocks_cluster_harness::process_resources::ProcessLaunchIdentity>,
    effective_launch_config_sha256: String,
    effective_launch_config_semantics_sha256: String,
    effective_launch_config: serde_json::Value,
    diagnostics: Option<String>,
}

#[derive(Debug, Serialize)]
struct ScenarioPlatformIdentity {
    os: &'static str,
    architecture: &'static str,
    logical_cpu_count: usize,
}

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum ScenarioEvidenceOutcome {
    Passed,
    Failed,
}

#[derive(Debug, Serialize)]
pub struct ScenarioPhaseObservation {
    phase: &'static str,
    phase_sequence: u64,
    logical_read_ordinal: u64,
    attempt_ordinal: u64,
    capability_path: &'static str,
    connector_call_sequence: u64,
    outcome: &'static str,
    counters: BTreeMap<&'static str, u64>,
}

pub(crate) struct ScenarioContextParams {
    pub reference: ResolvedReference,
    pub name: &'static str,
    pub handle: CrossProcessCluster,
    pub scenario_root: PathBuf,
    pub timeout: Duration,
    pub original_deadline: Instant,
    pub binary: PathBuf,
    pub role_template_dir: PathBuf,
    pub role_template_sha256: String,
    pub cluster_size: usize,
    pub launch_profile: LaunchProfile,
    pub build: crate::build_information::BuildInformation,
}

impl ScenarioContext {
    pub(crate) fn new(params: ScenarioContextParams) -> Self {
        let ScenarioContextParams {
            reference,
            name,
            handle,
            scenario_root,
            timeout,
            original_deadline,
            binary,
            role_template_dir,
            role_template_sha256,
            cluster_size,
            launch_profile,
            build,
        } = params;
        Self {
            reference,
            build,
            name,
            handle,
            scenario_root,
            work_baseline: None,
            memory_peer: None,
            memory_warm: false,
            deadline: original_deadline,
            actions: Vec::new(),
            phase_observations: Vec::new(),
            binary,
            role_template_dir,
            role_template_sha256,
            cluster_size,
            startup_timeout: timeout,
            launch_profile,
            started_at: SystemTime::now(),
        }
    }

    pub(crate) fn server_binary(&self) -> &Path {
        &self.binary
    }

    pub fn reference(&self) -> &ResolvedReference {
        &self.reference
    }

    pub fn name(&self) -> &'static str {
        self.name
    }

    pub fn handle(&mut self) -> &mut CrossProcessCluster {
        &mut self.handle
    }

    pub fn process_ids(&self) -> novarocks_cluster_harness::process_resources::ClusterProcessIds {
        self.handle.process_ids()
    }

    pub fn process_launch_identities(
        &self,
    ) -> (
        &novarocks_cluster_harness::process_resources::ProcessLaunchIdentity,
        &[novarocks_cluster_harness::process_resources::ProcessLaunchIdentity],
    ) {
        self.handle.process_launch_identities()
    }

    pub fn process_resource_identities(
        &self,
    ) -> Result<novarocks_cluster_harness::process_resources::ClusterProcessIdentities> {
        self.handle.process_resource_identities()
    }

    pub fn recheck_live_process_launch_identities(
        &self,
    ) -> Result<Vec<novarocks_cluster_harness::process_resources::ProcessLaunchIdentity>> {
        self.handle.recheck_live_process_launch_identities()
    }

    pub fn effective_launch_config_evidence(
        &self,
    ) -> &novarocks_cluster_harness::EffectiveLaunchConfigEvidence {
        self.handle.effective_launch_config_evidence()
    }

    pub fn trino_port(&self) -> u16 {
        self.handle.runtime().fe_trino_port
    }

    pub fn sql_user(&self) -> &str {
        self.handle.sql_user()
    }

    fn record_work(
        &self,
        step: &str,
        sample: &novarocks_cluster_harness::DetachedWorkSnapshot,
    ) -> Result<()> {
        use std::io::Write;
        let mut log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.scenario_root.join("detached-work.jsonl"))?;
        writeln!(
            log,
            "{}",
            serde_json::json!({"step":step,"observation":sample})
        )?;
        Ok(())
    }

    pub fn detached_work(
        &self,
        step: &str,
    ) -> Result<novarocks_cluster_harness::DetachedWorkSnapshot> {
        let sample = self.handle.detached_work()?;
        self.record_work(step, &sample)?;
        Ok(sample)
    }

    pub(crate) fn start_work_audit(&mut self) -> Result<()> {
        self.work_baseline = Some(self.audit_work("before")?);
        Ok(())
    }

    // Some scenes own the first shutdown. Consume the baseline at that
    // boundary while the original endpoints can still be sampled.
    pub(crate) fn finish_work_audit(&mut self) -> Result<()> {
        if let Some(before) = self.work_baseline.take() {
            before.assert_unchanged(&self.audit_work("after")?)?;
        }
        Ok(())
    }

    fn audit_work(
        &mut self,
        step: &str,
    ) -> Result<novarocks_cluster_harness::DetachedWorkSnapshot> {
        let sample = self
            .handle
            .observe_detached_work()?
            .context("missing cross-process work observation")?;
        self.record_work(step, &sample)?;
        Ok(sample)
    }

    pub fn wait_detached_work(
        &self,
        step: &str,
        baseline: &novarocks_cluster_harness::DetachedWorkSnapshot,
        worker: Option<usize>,
        kind: &str,
        current: u64,
        total_delta: u64,
    ) -> Result<()> {
        let end = self.deadline.min(Instant::now() + Duration::from_secs(30));
        loop {
            let sample = self.handle.detached_work()?;
            let result = baseline.assert_delta(&sample, worker, kind, current, total_delta);
            if result.is_ok() || Instant::now() >= end {
                self.record_work(step, &sample)?;
                return result.with_context(|| format!("detached work at {step}"));
            }
            std::thread::sleep(
                end.saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(100)),
            );
        }
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub fn remaining(&self, operation: &str) -> Result<Duration> {
        if let Some(peer) = &self.memory_peer {
            peer.check()?;
        }
        let remaining = self.deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!("scenario {} timed out before {operation}", self.name);
        }
        Ok(remaining)
    }

    pub(crate) fn paired_work(&self, step: &str, live: impl FnMut() -> Result<()>) -> Result<()> {
        if let Some(peer) = &self.memory_peer {
            peer.overlap(step, self.deadline, live)?;
        }
        Ok(())
    }
    pub fn action(&mut self, action: impl Into<String>) {
        self.actions.push(action.into());
    }

    pub fn actions(&self) -> &[String] {
        &self.actions
    }

    /// Adds a bounded, fixed-label phase observation to durable scenario
    /// evidence. Dynamic text belongs in immediate diagnostics, never here.
    pub fn record_phase_observation(
        &mut self,
        phase: &'static str,
        phase_sequence: u64,
        logical_read_ordinal: u64,
        attempt_ordinal: u64,
        capability_path: &'static str,
        connector_call_sequence: u64,
        outcome: &'static str,
        counters: BTreeMap<&'static str, u64>,
    ) -> Result<()> {
        for label in [phase, capability_path, outcome] {
            if label.is_empty() || label.len() > 96 {
                bail!("scenario phase observation labels must be 1..=96 bytes");
            }
        }
        if counters.is_empty()
            || counters.len() > 16
            || counters.keys().any(|key| key.is_empty() || key.len() > 96)
        {
            bail!(
                "scenario phase observation must contain 1..=16 fixed counter labels of at most 96 bytes"
            );
        }
        self.phase_observations.push(ScenarioPhaseObservation {
            phase,
            phase_sequence,
            logical_read_ordinal,
            attempt_ordinal,
            capability_path,
            connector_call_sequence,
            outcome,
            counters,
        });
        Ok(())
    }

    pub fn runtime_dir(&self) -> &Path {
        self.handle.runtime_dir()
    }

    pub fn scenario_root(&self) -> &Path {
        &self.scenario_root
    }

    pub fn primary_binary(&self) -> &Path {
        &self.binary
    }

    pub fn role_template_dir(&self) -> &Path {
        &self.role_template_dir
    }

    pub fn launch_profile(&self) -> LaunchProfile {
        self.launch_profile
    }

    pub fn fe_http_port(&self) -> u16 {
        self.handle.runtime().fe_http_port
    }

    pub fn diagnostics(&self) -> String {
        self.handle.diagnostics()
    }

    pub fn retain_artifacts(&mut self) {
        self.handle.retain_runtime_artifacts();
    }

    /// Writes the retained evidence outside the disposable runtime directory.
    ///
    /// `diagnostics` is present only for a failed scenario and is produced by
    /// the harness's secret-redacting failure-log collector. The full error
    /// chain remains on stderr for the immediate caller rather than becoming a
    /// durable artifact with an unknown credential-redaction contract.
    pub fn write_evidence(&self, outcome: ScenarioEvidenceOutcome) -> Result<PathBuf> {
        let (coordinator, backends) = self.process_launch_identities();
        let process_launch_identities = std::iter::once(coordinator.clone())
            .chain(backends.iter().cloned())
            .collect::<Vec<_>>();
        let effective_launch_config = self.effective_launch_config_evidence();
        let effective_launch_config_value =
            serde_json::from_slice(effective_launch_config.artifact_bytes())
                .context("decode secret-free effective launch config for scenario evidence")?;
        let source = source_checkout_identity()?;
        let repository = workspace_root()?;
        let runner_executable = runner_executable_identity()?;
        fs::write(
            self.scenario_root()
                .join("scenario-effective-launch-config.json"),
            effective_launch_config.artifact_bytes(),
        )
        .context("retain exact effective launch config evidence")?;
        // Keep the actual role build facts before the disposable cluster is removed.
        fs::write(
            self.scenario_root()
                .join("scenario-role-build-information.json"),
            serde_json::to_vec_pretty(&self.handle.build_information_evidence()?)?,
        )
        .context("retain actual role binary build information")?;
        let evidence = ScenarioEvidence {
            schema_version: 6,
            scenario: self.name,
            outcome,
            exit_code: match outcome {
                ScenarioEvidenceOutcome::Passed => 0,
                ScenarioEvidenceOutcome::Failed => 1,
            },
            started_unix_millis: unix_millis(self.started_at)?,
            ended_unix_millis: unix_millis(SystemTime::now())?,
            command: std::env::args().collect(),
            source_revision: source.revision,
            source_dirty: source.dirty,
            source_tree_sha256: source.tree_sha256,
            runner_build_identity: self.build.build_identity.to_string(),
            runner_executable,
            cargo_lock_sha256: sha256_file(&repository.join("Cargo.lock"))?,
            platform: scenario_platform_identity()?,
            actions: &self.actions,
            phase_observations: &self.phase_observations,
            runtime_dir: self.runtime_dir().display().to_string(),
            primary_binary: self.primary_binary().display().to_string(),
            role_template_dir: self.role_template_dir().display().to_string(),
            role_template_sha256: self.role_template_sha256.clone(),
            cluster_size: self.cluster_size,
            launch_profile: match self.launch_profile {
                LaunchProfile::FaultScenario => "fault-scenario",
                LaunchProfile::Performance => "performance",
            },
            process_launch_identities,
            effective_launch_config_sha256: effective_launch_config.artifact_sha256().to_string(),
            effective_launch_config_semantics_sha256: effective_launch_config
                .semantics_sha256()
                .to_string(),
            effective_launch_config: effective_launch_config_value,
            diagnostics: (outcome == ScenarioEvidenceOutcome::Failed).then(|| self.diagnostics()),
        };
        let bytes = serde_json::to_vec_pretty(&evidence)
            .context("serialize secret-free system scenario evidence")?;
        let path = self.scenario_root().join("scenario-evidence.json");
        fs::write(&path, bytes)
            .with_context(|| format!("write system scenario evidence {}", path.display()))?;
        Ok(path)
    }

    pub fn shutdown(&mut self) -> Result<()> {
        let audit = self.finish_work_audit();
        let shutdown = TestClusterOwner::shutdown(&mut self.handle);
        match (audit, shutdown) {
            (Err(a), Err(b)) => Err(a.context(format!("additional cluster shutdown error: {b:#}"))),
            (result, Ok(())) | (Ok(()), result) => result,
        }
    }

    /// Launch a peer cluster for a focused multi-cluster scenario.
    /// The peer shares the runner binary and base configuration, while the
    /// caller owns an isolated runtime directory and its explicit overlay.
    pub fn launch_peer_cluster(
        &self,
        name: &str,
        launch_config: ScenarioLaunchConfig,
    ) -> Result<CrossProcessCluster> {
        self.launch_peer_cluster_inner(name, launch_config, None)
    }

    pub fn launch_peer_cluster_with_test_session(
        &self,
        name: &str,
        launch_config: ScenarioLaunchConfig,
        plan: novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan,
    ) -> Result<CrossProcessCluster> {
        self.launch_peer_cluster_inner(name, launch_config, Some(plan))
    }

    fn launch_peer_cluster_inner(
        &self,
        name: &str,
        launch_config: ScenarioLaunchConfig,
        plan: Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>,
    ) -> Result<CrossProcessCluster> {
        anyhow::ensure!(
            Instant::now() < self.deadline,
            "original scenario deadline expired before peer launch"
        );
        let runtime_root = self.scenario_root.join(name);
        let options = novarocks_cluster_harness::CrossProcessClusterOptions {
            binary: self.binary.clone(),
            role_template_dir: launch_config
                .role_template_dir
                .unwrap_or_else(|| self.role_template_dir.clone()),
            runtime_root,
            cluster_size: self.cluster_size,
            launch_profile: self.launch_profile,
            startup_timeout: self
                .startup_timeout
                .min(self.deadline.saturating_duration_since(Instant::now())),
            child_environment: launch_config.child_environment,
            config_overlay: launch_config.config_overlay,
            rpc_trust_fixture: launch_config.rpc_trust_fixture,
        };
        // Peer roles inherit the same scenario clock. An ordinary role still
        // receives no test-session authority.
        // Preserve the peer's original direct transport and proxy selection.
        let mut handle = CrossProcessCluster::launch_with_scenario_deadline(
            options,
            plan,
            CrossProcessRpcFaultProxyConfig::default(),
            None,
            None,
            None,
            self.deadline,
        )?;
        let evidence = (|| -> Result<()> {
            fs::write(
                self.scenario_root
                    .join(format!("{name}-role-build-information.json")),
                serde_json::to_vec_pretty(&handle.build_information_evidence()?)?,
            )?;
            Ok(())
        })();
        if let Err(error) = evidence {
            return match handle.shutdown() {
                Ok(()) => Err(error),
                Err(cleanup) => Err(anyhow::anyhow!(
                    "{error:#}; peer shutdown failed: {cleanup:#}"
                )),
            };
        }
        Ok(handle)
    }
}

struct SourceCheckoutIdentity {
    revision: String,
    dirty: bool,
    tree_sha256: String,
}

pub(crate) fn workspace_root() -> Result<&'static Path> {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .context("locate workspace root for scenario evidence")
}

fn source_checkout_identity() -> Result<SourceCheckoutIdentity> {
    let repository = workspace_root()?;
    let revision = git_output(repository, &["rev-parse", "HEAD"])?;
    let status = git_output(repository, &["status", "--porcelain=v1"])?;
    let tracked = git_output_bytes(repository, &["ls-files", "-s"])?;
    let diff = git_output_bytes(repository, &["diff", "--binary", "HEAD"])?;
    let staged = git_output_bytes(repository, &["diff", "--binary", "--cached"])?;
    Ok(SourceCheckoutIdentity {
        tree_sha256: source_tree_sha256(&revision, &status, &tracked, &diff, &staged),
        revision,
        dirty: !status.is_empty(),
    })
}

fn git_output(repository: &Path, arguments: &[&str]) -> Result<String> {
    String::from_utf8(git_output_bytes(repository, arguments)?)
        .context("decode git output for scenario evidence")
        .map(|value| value.trim().to_string())
}

fn git_output_bytes(repository: &Path, arguments: &[&str]) -> Result<Vec<u8>> {
    let output = Command::new("git")
        .args(arguments)
        .current_dir(repository)
        .output()
        .with_context(|| format!("run git {} for scenario evidence", arguments.join(" ")))?;
    if !output.status.success() {
        bail!(
            "git {} for scenario evidence failed with status {}: {}",
            arguments.join(" "),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        );
    }
    Ok(output.stdout)
}

fn source_tree_sha256(
    revision: &str,
    status: &str,
    tracked: &[u8],
    diff: &[u8],
    staged: &[u8],
) -> String {
    let mut hasher = Sha256::new();
    for part in [
        revision.as_bytes(),
        status.as_bytes(),
        tracked,
        diff,
        staged,
    ] {
        hasher.update(part);
        hasher.update([0]);
    }
    format!("{:x}", hasher.finalize())
}

fn sha256_file(path: &Path) -> Result<String> {
    let bytes = fs::read(path).with_context(|| format!("read {} for SHA256", path.display()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn runner_executable_identity() -> Result<String> {
    let executable = std::env::current_exe().context("resolve system-test runner executable")?;
    let canonical = fs::canonicalize(&executable).with_context(|| {
        format!(
            "resolve system-test runner executable {}",
            executable.display()
        )
    })?;
    Ok(canonical.display().to_string())
}

fn scenario_platform_identity() -> Result<ScenarioPlatformIdentity> {
    Ok(ScenarioPlatformIdentity {
        os: std::env::consts::OS,
        architecture: std::env::consts::ARCH,
        logical_cpu_count: std::thread::available_parallelism()
            .context("read logical CPU count for scenario evidence")?
            .get(),
    })
}

fn unix_millis(time: SystemTime) -> Result<u128> {
    Ok(time
        .duration_since(UNIX_EPOCH)
        .context("system clock is before the Unix epoch")?
        .as_millis())
}

pub(crate) fn effective_property<'a>(
    role: &'a serde_json::Value,
    key: &str,
) -> Result<&'a serde_json::Value> {
    let config = &role["effective_config"];
    anyhow::ensure!(
        config["schema_version"] == 2 && config["outcome"] == "prepared",
        "invalid prepared configuration for {}",
        role["role"],
    );
    let roles = config["roles"]
        .as_array()
        .context("missing prepared role inventory")?;
    let [prepared_role] = roles.as_slice() else {
        bail!("expected one prepared role");
    };
    anyhow::ensure!(
        prepared_role["role"] == role["role"],
        "prepared role does not match the launched role"
    );
    let rows = prepared_role["properties"]
        .as_array()
        .context("missing effective properties")?;
    let mut matches = rows
        .iter()
        .filter(|row| row["key"] == key && row["catalog"].is_null());
    let property = matches
        .next()
        .with_context(|| format!("missing effective {key} for {}", role["role"]))?;
    anyhow::ensure!(matches.next().is_none(), "duplicate effective {key}");
    Ok(property)
}

pub(crate) fn effective_unsigned(role: &serde_json::Value, key: &str) -> Result<u64> {
    let row = effective_property(role, key)?;
    anyhow::ensure!(
        row["value"]["state"] == "effective",
        "{key} has no effective value"
    );
    row["value"]["text"]
        .as_str()
        .with_context(|| format!("missing effective {key} text"))?
        .parse()
        .with_context(|| format!("effective {key} is not an unsigned integer"))
}

#[cfg(test)]
pub(crate) fn override_values(
    overlay: &CrossProcessConfigOverlay,
    target: novarocks_cluster_harness::RoleTarget,
    file: novarocks_cluster_harness::RoleFile,
) -> BTreeMap<&str, Option<&str>> {
    overlay
        .role_overrides
        .iter()
        .filter(|change| change.target == target && change.file == file)
        .map(|change| (change.key.as_str(), change.value.as_deref()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{effective_unsigned, source_tree_sha256};

    #[test]
    fn effective_property_reads_only_a_matching_v2_role_report() {
        let mut role = serde_json::json!({
            "role": "worker",
            "effective_config": {
                "schema_version": 2,
                "outcome": "prepared",
                "roles": [{
                    "role": "worker",
                    "properties": [{
                        "key": "http-server.http.port",
                        "value": {"state": "effective", "text": "8081"}
                    }]
                }]
            }
        });
        let port = "http-server.http.port";
        assert_eq!(effective_unsigned(&role, port).unwrap(), 8081);
        role["role"] = serde_json::json!("coordinator");
        assert!(effective_unsigned(&role, port).is_err());
        role["role"] = serde_json::json!("worker");
        role["effective_config"]["schema_version"] = serde_json::json!(1);
        assert!(effective_unsigned(&role, port).is_err());
    }

    #[test]
    fn source_tree_identity_changes_with_each_git_input() {
        let baseline = source_tree_sha256("revision", "", b"tracked", b"diff", b"staged");
        for changed in [
            source_tree_sha256("other-revision", "", b"tracked", b"diff", b"staged"),
            source_tree_sha256("revision", " M file", b"tracked", b"diff", b"staged"),
            source_tree_sha256("revision", "", b"other-tracked", b"diff", b"staged"),
            source_tree_sha256("revision", "", b"tracked", b"other-diff", b"staged"),
            source_tree_sha256("revision", "", b"tracked", b"diff", b"other-staged"),
        ] {
            assert_ne!(baseline, changed);
        }
    }
}
