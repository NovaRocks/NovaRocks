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

//! An explicitly isolated Iceberg REST plus MinIO fixture for system scenarios.
//!
//! The ordinary `docker/iceberg-rest` environment intentionally shares Docker
//! services across worktrees, which also means one REST Catalog database and
//! one namespace listing for the whole machine.  Some tests need the opposite:
//! a unique compose project, volume, warehouse, runtime entry, and teardown.
//! Credential-lease scenarios need it because they mint and expire identities
//! on the fixture's own MinIO; a suite that restarts a coordinator and lets it
//! rediscover its materialized views needs it because otherwise it discovers
//! every other worktree's views too.  This module is therefore test-only and
//! deliberately drives the existing fixture scripts with
//! `NOVA_ENV_SHARED_DOCKER=false`; it never starts or falls back to the shared
//! project. The vended scenarios retain these private catalogs and may attach
//! only the machine MinIO, with one original run scope and complete deadline.

use anyhow::{Context, Result, bail, ensure};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

use crate::fixture_run::{RunBudget, RunStorageScope};
use crate::resource_registration::{Registration, register};
use std::sync::Mutex;

const FIXTURE_PREFIX: &str = "isolated-rest";
/// Every Docker project this fixture creates.  Creation always uses this
/// prefix, and both the per-fixture teardown and the startup sweep refuse to
/// address anything that is not a fixture project by [`is_fixture_project`].
const FIXTURE_PROJECT_PREFIX: &str = "nr-isolated-rest-";
/// Every generated runtime entry this fixture creates.
const FIXTURE_ENTRY_PREFIX: &str = "isolated-rest-";
/// The prefixes this fixture used before it served more than one scenario.
///
/// Nothing is created under them any more; they exist so the startup sweep
/// still reclaims a project or entry an older build left behind, which would
/// otherwise have no owner left to remove it.
const LEGACY_FIXTURE_PROJECT_PREFIX: &str = "nr-cca1-vended-rest-";
const LEGACY_FIXTURE_ENTRY_PREFIX: &str = "cca1-vended-rest-";

/// Whether a Docker project name is one this fixture owns, current or legacy.
fn is_fixture_project(name: &str) -> bool {
    name.starts_with(FIXTURE_PROJECT_PREFIX) || name.starts_with(LEGACY_FIXTURE_PROJECT_PREFIX)
}

/// Whether a generated runtime entry name is one this fixture owns.
fn is_fixture_entry(name: &str) -> bool {
    name.starts_with(FIXTURE_ENTRY_PREFIX) || name.starts_with(LEGACY_FIXTURE_ENTRY_PREFIX)
}
const MAX_DIAGNOSTIC_BYTES: usize = 8 * 1024;
const MINIO_STS_DURATION_SECONDS: u32 = 900;
static NEXT_FIXTURE_ID: AtomicU64 = AtomicU64::new(1);

/// How long one `up.sh` or `down.sh` run may take before the fixture stops
/// waiting on it and reclaims its Docker project directly.
///
/// This covers local BOM verification, isolated service creation and readiness.
/// Fixture inputs are provisioned separately; `up.sh` never builds or pulls.
/// Creating the publication-hook profile also uses this bound for its explicit
/// test image build before any fixture service starts. The bound exists
/// to convert a wedged script into a reported failure the fixture can clean up
/// after, not to police how long a cold machine takes.
const FIXTURE_SCRIPT_TIMEOUT: Duration = Duration::from_secs(20 * 60);
/// How long one direct `docker` or `docker compose` invocation may take.
///
/// Every such call here is a small control-plane operation against containers
/// that are already running, or a reclaim of a project that already exists.
const FIXTURE_DOCKER_TIMEOUT: Duration = Duration::from_secs(120);
/// How long one HTTP request against the fixture's own MinIO or REST Catalog
/// may take. Both are local containers that `up.sh` already proved ready.
const FIXTURE_HTTP_TIMEOUT: Duration = Duration::from_secs(60);
/// How often a bounded external command is checked for completion.
const FIXTURE_COMMAND_POLL_INTERVAL: Duration = Duration::from_millis(20);
/// How long a local probe that answers from this host alone may take.
///
/// Neither `ps` nor `date` can legitimately block, so this exists only so
/// that every external wait in this fixture has a bound.
const FIXTURE_PROBE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a command that already exited may keep its output pipes open.
///
/// A command whose own output this fixture parses closes both pipes as it
/// exits; a longer hold means something it spawned outlived it, and the
/// capture can no longer be trusted to be the whole answer.
const MAX_COMMAND_CAPTURE_BYTES: u64 = 16 * 1024 * 1024;

/// The non-secret endpoint facts consumed by a vended REST scenario.
#[derive(Clone, Eq, PartialEq)]
pub struct IsolatedIcebergRestEndpoints {
    pub rest_uri: String,
    pub rest_warehouse: String,
    pub rest_mv_uri: String,
    pub rest_mv_warehouse: String,
    pub minio_endpoint: String,
    pub compose_project: String,
}

/// The physical object-store owner of an already constructed REST fixture.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RestObjectStoreOwner {
    PrivateObjectStore,
    MachineScratch,
}

/// Credential-free owner facts captured from an actual fixture handle.
/// Fields are private so consumers cannot mint private ownership from a URI.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RestStorageBinding {
    owner: RestObjectStoreOwner,
    rest_uri: String,
    rest_mv_uri: String,
}
impl RestStorageBinding {
    pub fn owner(&self) -> RestObjectStoreOwner {
        self.owner
    }
    pub fn rest_uris(&self) -> [&str; 2] {
        [&self.rest_uri, &self.rest_mv_uri]
    }
}

/// Direct read from the fixture's object store.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct FixtureObjectRead {
    pub bytes: u64,
    pub sha256: String,
}

/// Safe, immutable identity of one image actually running in the fixture.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IsolatedIcebergRestImageIdentity {
    pub image_id: String,
    pub image_reference: String,
}

/// Provider facts that are safe to place in a benchmark artifact.
///
/// This deliberately contains neither the compose project nor endpoints,
/// ports, warehouses, access keys, or other generated configuration. Image
/// identities come from the original creation outputs, while the three hashes bind the
/// checked-in fixture implementation that started them.
#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct IsolatedIcebergRestRuntimeIdentity {
    pub schema_version: u32,
    pub images: BTreeMap<String, IsolatedIcebergRestImageIdentity>,
    pub compose_sha256: String,
    pub scripts_sha256: String,
    pub model_sha256: String,
    pub rest_version: Option<String>,
    pub minio_version: Option<String>,
}

impl fmt::Debug for IsolatedIcebergRestEndpoints {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IsolatedIcebergRestEndpoints")
            .field("rest_uri", &self.rest_uri)
            .field("rest_warehouse", &self.rest_warehouse)
            .field("rest_mv_uri", &self.rest_mv_uri)
            .field("rest_mv_warehouse", &self.rest_mv_warehouse)
            .field("minio_endpoint", &self.minio_endpoint)
            .field("compose_project", &self.compose_project)
            .finish()
    }
}

/// One test-only S3 access-key identity provisioned by the isolated MinIO.
///
/// The secret is needed to construct a vended credential response, but its
/// `Debug` representation remains redacted so it cannot leak through scenario
/// diagnostics.
#[derive(Clone, Eq, PartialEq)]
pub struct IsolatedS3Identity {
    pub access_key_id: String,
    pub secret_access_key: String,
}

impl fmt::Debug for IsolatedS3Identity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IsolatedS3Identity")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .finish()
    }
}

/// One short-lived S3 identity issued by the fixture's own MinIO STS endpoint.
///
/// A vended Iceberg response carries all three AWS STS scalars, so a normal
/// MinIO access key plus an invented token is not a valid test substitute.
#[derive(Clone, Eq, PartialEq)]
pub struct IsolatedStsS3Identity {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    pub not_after_unix_ms: u64,
}

impl fmt::Debug for IsolatedStsS3Identity {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("IsolatedStsS3Identity")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field("session_token", &"<redacted>")
            .field("not_after_unix_ms", &self.not_after_unix_ms)
            .finish()
    }
}

/// The two distinct usable identities required to verify initial credential
/// use and the subsequent refresh.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IsolatedVendedS3Identities {
    pub initial: IsolatedStsS3Identity,
    pub rotated: IsolatedStsS3Identity,
}

/// A per-scenario REST Catalog and object-store environment.
///
/// The fixture owns exactly one generated workspace root below the supplied
/// scenario runtime root.  `shutdown` is idempotent and `Drop` makes a best
/// effort to destroy only that fixture's compose project and runtime entry.
pub struct IsolatedIcebergRestFixture {
    repo_root: PathBuf,
    scenario_root: PathBuf,
    workspace_root: PathBuf,
    config_file: PathBuf,
    compose_project: String,
    /// The generated runtime entry this fixture owns, recorded as soon as
    /// `up.sh` creates it.  Teardown addresses it directly instead of
    /// re-deriving it from a workspace path that may already be gone.
    runtime_entry: Option<RuntimeEntry>,
    endpoints: IsolatedIcebergRestEndpoints,
    minio_root_identity: IsolatedS3Identity,
    vended_s3_identities: Option<IsolatedVendedS3Identities>,
    publication_control_uri: Option<String>,
    profile: FixtureProfile,
    registration: Registration,
    active: bool,
    fixture_budget: Option<RunBudget>,
    private_budget: Option<RunBudget>,
    shared_iam: Mutex<Vec<(String, String, Registration)>>,
    shared_machine: Option<serde_json::Value>,
    run_storage: Option<RunStorageScope>,
}

/// The identity of one generated `docker/iceberg-rest/runtime/<id>` entry.
#[derive(Clone, Debug)]
struct RuntimeEntry {
    id: String,
    directory: PathBuf,
    configuration_directory: PathBuf,
}

#[derive(Debug)]
enum FixtureProfile {
    Stock,
    RestMv,
    PublicationHook { image: String, control_port: u16 },
    PublicationMvHook { control_port: u16 },
}

#[derive(Clone, Copy)]
enum SharedRequestKind {
    Script { cleanup: bool },
    CheckUsersAbsent,
    CleanupUsers,
}

impl SharedRequestKind {
    fn cleanup(self) -> bool {
        matches!(self, Self::Script { cleanup: true } | Self::CleanupUsers)
    }

    fn action(self) -> Option<&'static str> {
        match self {
            Self::Script { .. } => None,
            Self::CheckUsersAbsent => Some("--check-users-absent"),
            Self::CleanupUsers => Some("--cleanup-users"),
        }
    }
}

impl FixtureProfile {
    fn name(&self) -> &'static str {
        match self {
            Self::Stock => "stock",
            Self::RestMv => "rest-mv",
            Self::PublicationHook { .. } => "publication-hook",
            Self::PublicationMvHook { .. } => "publication-mv-hook",
        }
    }

    fn hook(&self) -> Option<(&'static str, u16)> {
        match self {
            Self::Stock | Self::RestMv => None,
            Self::PublicationHook { control_port, .. } => Some(("rest", *control_port)),
            Self::PublicationMvHook { control_port } => Some(("rest-mv", *control_port)),
        }
    }

    fn apply(&self, command: &mut Command) {
        command.args(["--profile", self.name()]);
        if let Some((_, control_port)) = self.hook() {
            command.env(
                "NOVA_ENV_PUBLICATION_HOOK_CONTROL_PORT",
                control_port.to_string(),
            );
        }
        if let Self::PublicationHook { image, .. } = self {
            command.args(["--hook-image", image]);
        }
    }
}

impl IsolatedIcebergRestFixture {
    /// Starts a fresh REST Catalog and MinIO compose project below
    /// `scenario_root`.  The caller must retain the fixture for the entire
    /// lifetime of any cluster that uses the returned endpoints.
    pub fn start(scenario_root: impl AsRef<Path>) -> Result<Self> {
        Self::start_profile(
            repository_root()?,
            scenario_root.as_ref(),
            FixtureProfile::Stock,
        )
    }

    /// Read the same machine publication consumed when attaching scoped S3.
    pub fn check_shared_minio_inputs(budget: &RunBudget) -> Result<()> {
        budget.check_work()?;
        let machine = load_shared_machine(&shared_env_file(&repository_root()?)?)?;
        shared_storage_scope(budget, &machine).map(drop)
    }

    /// Keep a private REST namespace owner while using the machine's scoped S3.
    pub fn start_with_shared_minio(
        scenario_root: impl AsRef<Path>,
        budget: &RunBudget,
    ) -> Result<Self> {
        budget.check_work()?;
        Self::start_profile_with_budget(
            repository_root()?,
            scenario_root.as_ref(),
            FixtureProfile::Stock,
            Some(budget.clone()),
            None,
        )
    }

    pub fn start_private_with_budget(
        scenario_root: impl AsRef<Path>,
        budget: &RunBudget,
        publication_hook: bool,
    ) -> Result<(Self, Option<String>)> {
        budget.check_work()?;
        let profile = if publication_hook {
            let reservation = TcpListener::bind("127.0.0.1:0")?;
            let control_port = reservation.local_addr()?.port();
            drop(reservation);
            FixtureProfile::PublicationHook {
                image: String::new(),
                control_port,
            }
        } else {
            FixtureProfile::Stock
        };
        let mut fixture = Self::start_profile_with_budget(
            repository_root()?,
            scenario_root.as_ref(),
            profile,
            None,
            Some(budget.clone()),
        )?;
        let control = if publication_hook {
            Some(fixture.observe_publication_hook()?)
        } else {
            None
        };
        fixture.publication_control_uri = control.clone();
        Ok((fixture, control))
    }

    pub fn start_private_mv_with_budget(
        scenario_root: impl AsRef<Path>,
        budget: &RunBudget,
    ) -> Result<Self> {
        Self::start_profile_with_budget(
            repository_root()?,
            scenario_root.as_ref(),
            FixtureProfile::RestMv,
            None,
            Some(budget.clone()),
        )
    }

    /// The original requirements/CAS hook on the storage-table capable service.
    /// The stock REST contrast remains available in the same private fixture.
    pub fn start_with_mv_publication_hook(
        scenario_root: impl AsRef<Path>,
        budget: Option<&RunBudget>,
    ) -> Result<(Self, String)> {
        let reservation = TcpListener::bind("127.0.0.1:0")
            .context("reserve isolated MV publication control port")?;
        let control_port = reservation.local_addr()?.port();
        drop(reservation);
        let mut fixture = Self::start_profile_with_budget(
            repository_root()?,
            scenario_root.as_ref(),
            FixtureProfile::PublicationMvHook { control_port },
            None,
            budget.cloned(),
        )?;
        let control_uri = fixture.observe_publication_hook()?;
        fixture.publication_control_uri = Some(control_uri.clone());
        Ok((fixture, control_uri))
    }

    /// Creates the REST service with its publication hook already installed.
    /// The returned control URI belongs to this fixture's initial REST container.
    pub fn start_with_publication_hook(scenario_root: impl AsRef<Path>) -> Result<(Self, String)> {
        let repo_root = repository_root()?;
        let reservation = TcpListener::bind("127.0.0.1:0")
            .context("reserve isolated publication control port")?;
        let control_port = reservation.local_addr()?.port();
        // Docker must bind the port itself. A competing bind is a startup
        // failure, never permission to switch an existing fixture's port.
        drop(reservation);
        let mut fixture = Self::start_profile(
            repo_root,
            scenario_root.as_ref(),
            FixtureProfile::PublicationHook {
                // Built after the resource registration is durable, before
                // any service receives this profile.
                image: String::new(),
                control_port,
            },
        )?;
        let control_uri = fixture.observe_publication_hook()?;
        fixture.publication_control_uri = Some(control_uri.clone());
        Ok((fixture, control_uri))
    }

    fn start_profile(
        repo_root: PathBuf,
        scenario_root: &Path,
        profile: FixtureProfile,
    ) -> Result<Self> {
        Self::start_profile_with_budget(repo_root, scenario_root, profile, None, None)
    }

    fn start_profile_with_budget(
        repo_root: PathBuf,
        scenario_root: &Path,
        profile: FixtureProfile,
        fixture_budget: Option<RunBudget>,
        private_budget: Option<RunBudget>,
    ) -> Result<Self> {
        if let Some(budget) = fixture_budget.as_ref().or(private_budget.as_ref()) {
            budget.check_work()?;
        }
        let shared_env = fixture_budget
            .as_ref()
            .map(|_| shared_env_file(&repo_root))
            .transpose()
            .map_err(crate::fixture_run::rejected)?;
        let shared_machine = shared_env
            .as_ref()
            .map(|env| load_shared_machine(env))
            .transpose()
            .map_err(crate::fixture_run::rejected)?;
        // A previous run that crashed, timed out, or was interrupted leaves its
        // Docker project and generated runtime entry behind with nothing left to
        // reclaim them.  Sweep those before adding another one, so one bad run
        // cannot accumulate into an unusable machine.
        if fixture_budget.is_none() && private_budget.is_none() {
            sweep_stale_fixtures(&repo_root);
        }
        let run_storage = match (&fixture_budget, &shared_machine) {
            (Some(budget), Some(snapshot)) => Some(shared_storage_scope(budget, snapshot)?),
            _ => None,
        };
        if let (Some(budget), Some(_snapshot)) = (&fixture_budget, &shared_machine) {
            crate::fixture_run::startup_sweep(&repo_root, shared_env.as_ref().unwrap(), budget)?;
        }
        let scenario_root = ensure_absolute_directory(scenario_root)?;
        let fixture_id = unique_fixture_id();
        let workspace_root = scenario_root.join(&fixture_id);
        let config_file = workspace_root.join("isolated-compose.env");
        let compose_project = format!("nr-{fixture_id}");
        let (access_key_id, secret_access_key) = fixture_credentials(&fixture_id);

        fs::create_dir_all(&workspace_root).with_context(|| {
            format!("create isolated fixture root {}", workspace_root.display())
        })?;
        write_config(
            &config_file,
            &compose_project,
            &access_key_id,
            &secret_access_key,
        )?;
        let registration = register(
            &scenario_root,
            "isolated-iceberg-rest",
            &fixture_id,
            &compose_project,
        )?;

        let mut fixture = Self {
            repo_root,
            scenario_root,
            workspace_root,
            config_file,
            compose_project,
            runtime_entry: None,
            endpoints: IsolatedIcebergRestEndpoints {
                rest_uri: String::new(),
                rest_warehouse: String::new(),
                rest_mv_uri: String::new(),
                rest_mv_warehouse: String::new(),
                minio_endpoint: String::new(),
                compose_project: String::new(),
            },
            minio_root_identity: IsolatedS3Identity {
                access_key_id,
                secret_access_key,
            },
            vended_s3_identities: None,
            publication_control_uri: None,
            profile,
            registration,
            active: true,
            fixture_budget,
            private_budget,
            shared_iam: Mutex::new(Vec::new()),
            shared_machine,
            run_storage,
        };

        let started = (|| {
            if let FixtureProfile::PublicationHook { image, .. } = &mut fixture.profile {
                *image = build_publication_hook_image_until(
                    &fixture.repo_root,
                    fixture
                        .private_budget
                        .as_ref()
                        .map(RunBudget::work_deadline),
                )?;
            }
            fixture.run_script("up.sh", &[])
        })();
        // Record the generated entry before inspecting the outcome: a partially
        // created environment still has to be reclaimed, and only the manifest
        // knows which entry `up.sh` chose.
        fixture.record_runtime_entry();
        if let Err(error) = started {
            let cleanup = fixture.shutdown();
            return match cleanup {
                Ok(()) => Err(error),
                Err(cleanup_error) => Err(error.context(format!(
                    "isolated fixture cleanup also failed: {cleanup_error:#}"
                ))),
            };
        }

        let endpoints = fixture.read_endpoints().with_context(|| {
            format!(
                "read isolated Iceberg REST manifest for compose project {}",
                fixture.compose_project
            )
        });
        match endpoints {
            Ok((endpoints, minio_root_identity)) => {
                fixture.endpoints = endpoints;
                fixture.minio_root_identity = minio_root_identity;
            }
            Err(error) => {
                let cleanup = fixture.shutdown();
                return match cleanup {
                    Ok(()) => Err(error),
                    Err(cleanup_error) => Err(error.context(format!(
                        "isolated fixture cleanup also failed: {cleanup_error:#}"
                    ))),
                };
            }
        }
        Ok(fixture)
    }

    pub fn endpoints(&self) -> &IsolatedIcebergRestEndpoints {
        &self.endpoints
    }
    /// Capture storage ownership without exporting credentials or mutable state.
    pub fn rest_storage_binding(&self) -> RestStorageBinding {
        RestStorageBinding {
            owner: if self.shared_machine.is_some() {
                RestObjectStoreOwner::MachineScratch
            } else {
                RestObjectStoreOwner::PrivateObjectStore
            },
            rest_uri: self.endpoints.rest_uri.clone(),
            rest_mv_uri: self.endpoints.rest_mv_uri.clone(),
        }
    }

    fn work_limit(&self) -> Option<Instant> {
        self.fixture_budget
            .as_ref()
            .or(self.private_budget.as_ref())
            .map(RunBudget::work_deadline)
    }

    pub fn publication_hook_service(&self) -> Option<&'static str> {
        self.profile.hook().map(|(service, _)| service)
    }

    fn observe_publication_hook(&self) -> Result<String> {
        let Some((service, control_port)) = self.profile.hook() else {
            bail!("isolated fixture does not have a publication hook profile");
        };
        let manifest = read_manifest(&self.find_manifest()?)?;
        self.assert_isolated_manifest(&manifest)?;
        let container = live_service_container_until(
            &self.repo_root,
            &self.compose_project,
            service,
            self.work_limit(),
        )?;
        let port_output = run_docker_until(
            &self.repo_root,
            &["port", &container, "8182/tcp"],
            self.work_limit(),
        )?;
        ensure!(
            port_output.status.success(),
            "publication hook control port is not published"
        );
        let binding = String::from_utf8(port_output.stdout)
            .context("publication hook control port is not UTF-8")?;
        let port = binding
            .lines()
            .next()
            .and_then(|line| line.rsplit_once(':'))
            .and_then(|(_, port)| port.parse::<u16>().ok())
            .context("publication hook control port has no valid host binding")?;
        ensure!(
            port == control_port,
            "publication hook control port differs from its creation request"
        );
        let control_uri = format!("http://127.0.0.1:{port}");
        ensure!(
            manifest.runtime.control_uri.as_deref() == Some(control_uri.as_str()),
            "publication hook manifest control URI differs from its live binding"
        );
        let client = fixture_http_client()?;
        let deadline = self
            .work_limit()
            .map_or(Instant::now() + Duration::from_secs(60), |end| {
                end.min(Instant::now() + Duration::from_secs(60))
            });
        loop {
            if client
                .get(format!("{control_uri}/health"))
                .timeout(self.http_timeout()?)
                .send()
                .is_ok_and(|response| response.status().is_success())
                && client
                    .get(format!(
                        "{}/v1/config",
                        if service == "rest-mv" {
                            &self.endpoints.rest_mv_uri
                        } else {
                            &self.endpoints.rest_uri
                        }
                    ))
                    .timeout(self.http_timeout()?)
                    .send()
                    .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "publication hook REST service did not become ready"
            );
            thread::sleep(Duration::from_millis(100));
        }
        Ok(control_uri)
    }

    /// The fixture's exact generated environment for Spark helpers. Using
    /// this entry keeps cross-engine writes on this private REST and MinIO
    /// project instead of the worktree's shared `runtime/current` entry.
    pub fn runtime_env_file(&self) -> Result<PathBuf> {
        self.assert_owned_paths()?;
        ensure!(self.active, "isolated provider runtime is no longer active");
        let entry = self
            .runtime_entry
            .as_ref()
            .context("isolated provider runtime has no generated entry")?;
        let path = entry.configuration_directory.join("env.sh");
        ensure!(path.is_file(), "isolated provider environment is missing");
        Ok(path)
    }

    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }

    /// Reads original saved provider facts without probing the environment or
    /// returning network or credential material.
    pub fn runtime_identity(&self) -> Result<IsolatedIcebergRestRuntimeIdentity> {
        self.assert_owned_paths()?;
        ensure!(self.active, "isolated provider runtime is no longer active");
        let manifest_path = self.find_manifest()?;
        let manifest = read_manifest(&manifest_path)?;
        self.assert_isolated_manifest(&manifest)?;
        let value: serde_json::Value = serde_json::from_slice(&fs::read(&manifest_path)?)?;
        let record = &value["runtime"]["catalog"];
        let mut images = BTreeMap::new();
        let saved = record["images"]
            .as_object()
            .context("fixture omitted saved image outputs")?;
        for (service, image) in saved {
            images.insert(
                service.clone(),
                IsolatedIcebergRestImageIdentity {
                    image_id: image["image_id"]
                        .as_str()
                        .context("fixture image output has no ID")?
                        .to_owned(),
                    image_reference: image["tag"]
                        .as_str()
                        .context("fixture image output has no reference")?
                        .to_owned(),
                },
            );
        }
        if let Some(machine) = &self.shared_machine {
            let image = &machine["images"]["minio"];
            images.insert(
                "minio".to_owned(),
                IsolatedIcebergRestImageIdentity {
                    image_id: image["image_id"]
                        .as_str()
                        .context("shared MinIO omitted saved image ID")?
                        .to_owned(),
                    image_reference: image["tag"]
                        .as_str()
                        .context("shared MinIO omitted saved reference")?
                        .to_owned(),
                },
            );
        }
        // Missing version observations stay unknown; tags are not software self-reports.
        let rest_version = record["actual_versions"]["rest"]
            .as_str()
            .map(str::to_owned);
        let minio_version =
            self.shared_machine.as_ref().unwrap_or(record)["actual_versions"]["minio"]
                .as_str()
                .map(str::to_owned);

        let fixture_root = self.repo_root.join("docker/iceberg-rest");
        let templates = fixture_template_paths(&self.repo_root);
        let compose_sha256 = hash_named_files(&self.repo_root, &templates)?;
        let manifest = read_manifest(&self.find_manifest()?)?;
        self.assert_isolated_manifest(&manifest)?;
        let mut scripts = Vec::new();
        for entry in fs::read_dir(&fixture_root)
            .with_context(|| format!("read fixture scripts from {}", fixture_root.display()))?
        {
            let path = entry.context("read fixture script entry")?.path();
            if path
                .extension()
                .is_some_and(|extension| extension == "sh" || extension == "py")
            {
                scripts.push(path);
            }
        }
        scripts.sort();
        ensure!(
            !scripts.is_empty(),
            "isolated fixture has no checked-in scripts"
        );
        let scripts_sha256 = hash_named_files(&self.repo_root, &scripts)?;
        let model_sha256 = fixture_template_model_hash(&self.repo_root)?;
        Ok(IsolatedIcebergRestRuntimeIdentity {
            schema_version: 1,
            images,
            compose_sha256,
            scripts_sha256,
            model_sha256,
            rest_version,
            minio_version,
        })
    }

    /// Returns the static object-store identity owned by this isolated
    /// fixture. Test scenarios use it to install the same explicit credential
    /// generation in every process before creating a REST catalog.
    pub fn static_s3_identity(&self) -> IsolatedS3Identity {
        self.minio_root_identity.clone()
    }

    /// Independent object-existence oracle, restricted to this fixture's buckets.
    /// It uses the fixture identity directly, outside provider caches and cleanup logic.
    fn http_timeout(&self) -> Result<Duration> {
        if let Some(budget) = self
            .fixture_budget
            .as_ref()
            .or(self.private_budget.as_ref())
        {
            budget.check_work()?;
            Ok(FIXTURE_HTTP_TIMEOUT.min(budget.work_remaining()))
        } else {
            Ok(FIXTURE_HTTP_TIMEOUT)
        }
    }

    pub fn object_exists(&self, location: &str) -> Result<bool> {
        Ok(self
            .request_exact_object(reqwest::Method::HEAD, location)?
            .is_some())
    }

    pub fn read_object_digest(&self, location: &str) -> Result<Option<FixtureObjectRead>> {
        let Some(mut object) = self.request_exact_object(reqwest::Method::GET, location)? else {
            return Ok(None);
        };
        let mut digest = Sha256::new();
        let mut bytes = 0_u64;
        let mut buffer = [0_u8; 65536];
        loop {
            let count = object.read(&mut buffer)?;
            if count == 0 {
                break;
            }
            digest.update(&buffer[..count]);
            bytes = bytes
                .checked_add(count as u64)
                .context("fixture object is too large")?;
        }
        Ok(Some(FixtureObjectRead {
            bytes,
            sha256: hex_encode(&digest.finalize()),
        }))
    }

    fn request_exact_object(
        &self,
        method: reqwest::Method,
        location: &str,
    ) -> Result<Option<reqwest::blocking::Response>> {
        if let Some(budget) = &self.fixture_budget {
            let location = crate::fixture_run::canonical_s3(location)?;
            let root = &budget.identity().scope_root;
            ensure!(
                location.starts_with(&format!("{root}/")),
                "object oracle refuses a key outside the original run scope"
            );
        }
        let path = location
            .strip_prefix("s3://")
            .context("fixture object oracle requires s3 URI")?;
        let (bucket, _) = path
            .split_once('/')
            .context("fixture object URI lacks key")?;
        let owns_bucket = [
            &self.endpoints.rest_warehouse,
            &self.endpoints.rest_mv_warehouse,
        ]
        .iter()
        .any(|warehouse| {
            warehouse
                .strip_prefix("s3://")
                .is_some_and(|value| value.split('/').next() == Some(bucket))
        });
        ensure!(
            owns_bucket,
            "object oracle refuses a bucket outside its fixture"
        );
        let mut endpoint: reqwest::Url = self.endpoints.minio_endpoint.parse()?;
        endpoint.set_path(&format!("/{path}"));
        ensure!(
            endpoint.path().starts_with(&format!("/{bucket}/")),
            "fixture object URI escapes its owned bucket"
        );
        let host = endpoint
            .host_str()
            .context("fixture object endpoint lacks host")?;
        let host = endpoint
            .port()
            .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
        let timestamp = aws_amz_timestamp()?;
        let date = &timestamp[..8];
        let payload_hash = sha256_hex(b"");
        let headers =
            format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{timestamp}\n");
        let signed = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!(
            "{method}\n{}\n\n{headers}\n{signed}\n{payload_hash}",
            endpoint.path()
        );
        let scope = format!("{date}/us-east-1/s3/aws4_request");
        let to_sign = format!(
            "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
            sha256_hex(canonical.as_bytes())
        );
        let key = aws_v4_signing_key(
            &self.minio_root_identity.secret_access_key,
            date,
            "us-east-1",
            "s3",
        );
        let signature = hex_encode(&hmac_sha256(&key, to_sign.as_bytes()));
        let authorization = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed}, Signature={signature}",
            self.minio_root_identity.access_key_id
        );
        let response = fixture_http_client()?
            .request(method, endpoint)
            .timeout(self.http_timeout()?)
            .header("host", host)
            .header("x-amz-date", timestamp)
            .header("x-amz-content-sha256", payload_hash)
            .header("authorization", authorization)
            .send()?;
        let status = response.status();
        if status == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        ensure!(
            status.is_success(),
            "fixture object oracle returned HTTP {status}"
        );
        Ok(Some(response))
    }

    /// Creates two distinct, valid MinIO STS identities. The fixture first
    /// provisions ordinary users and then signs AssumeRole requests as those
    /// users, yielding the access key, secret, and session token that MinIO
    /// itself will verify on the S3 data plane.
    pub fn provision_vended_s3_identities(&mut self) -> Result<IsolatedVendedS3Identities> {
        if let Some(identities) = &self.vended_s3_identities {
            return Ok(identities.clone());
        }
        self.assert_owned_paths()?;
        let initial = self.new_sts_identity("ccai")?;
        let rotated = self.new_sts_identity("ccar")?;
        ensure!(
            initial.access_key_id != rotated.access_key_id,
            "isolated fixture generated duplicate vended access keys"
        );
        let identities = IsolatedVendedS3Identities { initial, rotated };
        self.vended_s3_identities = Some(identities.clone());
        Ok(identities)
    }

    /// Creates an empty Iceberg table through the isolated fixture's own
    /// privileged REST Catalog before a vended client is admitted.
    ///
    /// This is intentionally fixture setup rather than a NovaRocks DDL helper:
    /// a vended catalog must not receive the fixture's MinIO root credential.
    /// The resulting table is subsequently accessed only through the vended
    /// REST proxy.
    ///
    /// The two REST calls below replace one `spark-sql` run inside the
    /// fixture's Spark container. That run produced the same empty table, but
    /// the generated `spark.master local[*]` gave its JVM one task slot per
    /// logical core of the Docker VM, so preparing a table for a 1FE+3BE
    /// scenario saturated the machine that cluster was about to start on.
    /// Creating a table is a catalog fact, and the catalog states it directly.
    pub fn provision_empty_table(&self, namespace: &str, table: &str) -> Result<()> {
        self.assert_owned_paths()?;
        ensure!(
            self.active,
            "refusing to provision a table in an isolated fixture that is no longer active"
        );
        validate_catalog_identifier("namespace", namespace)?;
        validate_catalog_identifier("table", table)?;

        let catalog = self.rest_catalog_base()?;
        create_rest_namespace_until(&catalog, namespace, self.http_timeout()?)
            .with_context(|| format!("provision isolated Iceberg namespace {namespace}"))?;
        create_rest_empty_table_until(&catalog, namespace, table, self.http_timeout()?)
            .with_context(|| format!("provision empty isolated Iceberg table {namespace}.{table}"))
    }

    /// The fixture's own REST Catalog root, without a trailing separator.
    ///
    /// This is the privileged endpoint `up.sh` generated and proved ready. It
    /// is never the vended proxy a scenario later puts in front of it.
    fn rest_catalog_base(&self) -> Result<String> {
        let base = self.endpoints.rest_uri.trim_end_matches('/');
        ensure!(
            base.starts_with("http://") || base.starts_with("https://"),
            "isolated fixture REST Catalog endpoint is not an HTTP(S) URL"
        );
        Ok(base.to_string())
    }

    /// Stops the exact compose project created by this fixture and removes its
    /// generated runtime entry.  It never addresses `nr-iceberg-rest`.
    ///
    /// Teardown is idempotent and does its best to leave nothing behind: the
    /// orderly script path runs first, and a direct label-driven reclaim runs
    /// unconditionally after it.  The script can fail for reasons unrelated to
    /// whether anything actually leaked — a workspace root that no longer
    /// exists, a half-written manifest, a Compose hiccup — and a scenario must
    /// not strand a Docker project on the machine because of one.
    pub fn shutdown(&mut self) -> Result<()> {
        if !self.active {
            return Ok(());
        }
        let cleanup = self.shutdown_active();
        let settlement = self.registration.settle(&cleanup);
        match (cleanup, settlement) {
            (result, Ok(())) => result,
            (Ok(()), Err(error)) => Err(error),
            (Err(cleanup), Err(settlement)) => Err(cleanup.context(format!(
                "isolated fixture cleanup registration also failed: {settlement:#}"
            ))),
        }
    }

    fn shutdown_active(&mut self) -> Result<()> {
        self.assert_owned_paths()?;
        // Claim the teardown before running it.  A second attempt against a
        // project that is already gone has nothing to do, and the reclaim below
        // is what actually guarantees removal.
        self.active = false;
        let ordered = self.run_script("down.sh", &["--docker", "--purge"]);
        if self.fixture_budget.is_some() {
            // A failed private teardown may still have a root-authorized writer.
            // Preserve IAM/prefix registrations until its actual exit is known.
            // The container's independent original-deadline guard remains active.
            ordered.context(
                "private writer exit was not confirmed; shared cleanup was not attempted",
            )?;
            return self.cleanup_shared_s3();
        }
        let reclaimed = reclaim_fixture_until(
            &self.repo_root,
            &self.compose_project,
            self.runtime_entry
                .as_ref()
                .map(|entry| entry.directory.as_path()),
            self.private_budget.as_ref().map(RunBudget::deadline),
        );
        let local_cleanup = match (ordered, reclaimed) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(script), Ok(())) => {
                // Nothing leaked, so this is a diagnostic rather than a
                // scenario failure.
                eprintln!(
                    "isolated Iceberg REST fixture teardown script failed for {}, \
                     but its Docker project and runtime entry were reclaimed \
                     directly: {script:#}",
                    self.compose_project
                );
                Ok(())
            }
            (Ok(()), Err(reclaim)) => Err(reclaim),
            (Err(script), Err(reclaim)) => Err(reclaim.context(format!(
                "isolated fixture teardown script also failed: {script:#}"
            ))),
        };
        // The private catalog may own an in-flight metadata write. Settle its
        // actual containers before removing the shared prefix they could write.
        let shared_cleanup = self.cleanup_shared_s3();
        match (shared_cleanup, local_cleanup) {
            (Ok(()), value) | (value, Ok(())) => value,
            (Err(shared), Err(local)) => {
                Err(shared.context(format!("private teardown also failed: {local:#}")))
            }
        }
    }

    /// Remembers which generated runtime entry `up.sh` produced for this
    /// fixture.  Best effort: an unreadable manifest only costs teardown its
    /// shortcut, because the label-driven reclaim does not depend on it.
    fn record_runtime_entry(&mut self) {
        let Ok(manifest_path) = self.find_manifest() else {
            return;
        };
        let Ok(manifest) = read_manifest(&manifest_path) else {
            return;
        };
        // The manifest carries the stable entry identity. A publication
        // directory name is never a worktree id or a cleanup target.
        if let Ok(entry) = runtime_entry_from_manifest(&self.repo_root, &manifest) {
            self.runtime_entry = Some(entry);
        }
    }

    fn read_endpoints(&self) -> Result<(IsolatedIcebergRestEndpoints, IsolatedS3Identity)> {
        self.assert_owned_paths()?;
        let manifest_path = self.find_manifest()?;
        let contents = fs::read_to_string(&manifest_path).with_context(|| {
            format!(
                "read generated fixture manifest {}",
                manifest_path.display()
            )
        })?;
        let manifest: Manifest = serde_json::from_str(&contents).with_context(|| {
            format!(
                "decode generated fixture manifest {}",
                manifest_path.display()
            )
        })?;
        self.assert_isolated_manifest(&manifest)?;
        ensure!(
            !manifest.iceberg_rest.uri.trim().is_empty()
                && !manifest.iceberg_rest.warehouse.trim().is_empty()
                && !manifest.iceberg_rest_mv.uri.trim().is_empty()
                && !manifest.iceberg_rest_mv.warehouse.trim().is_empty()
                && !manifest.minio.endpoint.trim().is_empty()
                && !manifest.minio.access_key_id.trim().is_empty()
                && !manifest.minio.secret_access_key.trim().is_empty(),
            "isolated fixture manifest is missing REST or MinIO endpoint facts"
        );
        if let Some(budget) = &self.fixture_budget {
            let storage = self
                .run_storage
                .as_ref()
                .context("shared private fixture omitted storage projection")?;
            let snapshot = self
                .shared_machine
                .as_ref()
                .context("shared private fixture omitted machine snapshot")?;
            let published = manifest
                .runtime
                .machine
                .as_ref()
                .context("private publication omitted shared storage machine")?;
            storage.validate_against(budget.identity(), published)?;
            let projection = serde_json::to_value(storage)?;
            ensure!(
                manifest.storage_owner.as_ref() == Some(&projection["storage_owner"])
                    && manifest.minio.volume.as_deref()
                        == projection["storage_owner"]["minio_volume"].as_str(),
                "private publication object-store owner differs from original machine"
            );
            let port = snapshot["ports"]["minio"]
                .as_u64()
                .context("original machine omitted MinIO port")?;
            ensure!(
                manifest.minio.endpoint == format!("http://127.0.0.1:{port}"),
                "private publication MinIO endpoint differs from original machine"
            );
            for warehouse in [
                &manifest.iceberg_rest.warehouse,
                &manifest.iceberg_rest_mv.warehouse,
            ] {
                let warehouse = crate::fixture_run::canonical_s3(warehouse)?;
                ensure!(
                    warehouse.starts_with(&format!("{}/", budget.identity().scope_root)),
                    "private publication warehouse leaves its original run root"
                );
            }
        }
        let endpoints = IsolatedIcebergRestEndpoints {
            rest_uri: manifest.iceberg_rest.uri,
            rest_warehouse: manifest.iceberg_rest.warehouse,
            rest_mv_uri: manifest.iceberg_rest_mv.uri,
            rest_mv_warehouse: manifest.iceberg_rest_mv.warehouse,
            minio_endpoint: manifest.minio.endpoint,
            compose_project: manifest.compose_project,
        };
        let root_identity = IsolatedS3Identity {
            access_key_id: manifest.minio.access_key_id,
            secret_access_key: manifest.minio.secret_access_key,
        };
        Ok((endpoints, root_identity))
    }

    fn find_manifest(&self) -> Result<PathBuf> {
        let runtime_base = self.repo_root.join("docker/iceberg-rest/runtime");
        let expected_workspace_root = self.workspace_root.to_string_lossy();
        let mut matches = Vec::new();
        for entry in fs::read_dir(&runtime_base)
            .with_context(|| format!("read fixture runtime base {}", runtime_base.display()))?
        {
            let entry = entry.context("read fixture runtime entry")?;
            if !entry
                .file_type()
                .context("read fixture runtime entry type")?
                .is_dir()
            {
                continue;
            }
            let Ok(manifest_path) = entry.path().join("manifest.json").canonicalize() else {
                continue;
            };
            let Ok(contents) = fs::read_to_string(&manifest_path) else {
                continue;
            };
            let Ok(manifest) = serde_json::from_str::<Manifest>(&contents) else {
                continue;
            };
            if manifest.workspace_root == expected_workspace_root
                && manifest.compose_project == self.compose_project
                && !manifest.shared_docker
                && entry.file_name().to_str() == Some(manifest.env_id.as_str())
            {
                matches.push(manifest_path);
            }
        }
        match matches.len() {
            1 => Ok(matches.remove(0)),
            0 => bail!(
                "no isolated fixture manifest exists for compose project {}",
                self.compose_project
            ),
            _ => bail!(
                "multiple isolated fixture manifests exist for compose project {}",
                self.compose_project
            ),
        }
    }

    fn run_shared_mc(&self, script: &str, cleanup: bool) -> Result<Output> {
        self.run_shared_request(script, SharedRequestKind::Script { cleanup })
    }

    fn run_shared_request(&self, payload: &str, kind: SharedRequestKind) -> Result<Output> {
        let budget = self
            .fixture_budget
            .as_ref()
            .context("shared mc requires original run budget")?;
        let machine = self
            .shared_machine
            .as_ref()
            .context("shared S3 has no original machine snapshot")?;
        let field = |key: &str| {
            machine[key]
                .as_str()
                .with_context(|| format!("shared S3 manifest omitted {key}"))
        };
        let mut request = tempfile::NamedTempFile::new_in(&self.scenario_root)
            .context("create private mc request")?;
        std::io::Write::write_all(&mut request, payload.as_bytes())?;
        request.as_file().sync_all()?;
        let mut command = novarocks_test_support::ManagedCommand::new("python3");
        command
            .env_clear()
            .envs(controlled_environment_values(std::env::vars_os()))
            .current_dir(&self.repo_root)
            .arg(self.repo_root.join("docker/iceberg-rest/machine_mc.py"))
            .arg("--root")
            .arg(field("control_root")?)
            .arg("--daemon")
            .arg(field("daemon_id")?)
            .arg("--expected-generation")
            .arg(field("generation")?)
            .arg("--script-file")
            .arg(request.path())
            .env(
                "NOVA_FIXTURE_MACHINE_DAEMON",
                machine["daemon_id"].as_str().context("machine daemon")?,
            )
            .env(crate::fixture_run::RUN_CONTEXT_ENV, budget.to_json()?)
            .env(
                crate::fixture_run::RUN_STORAGE_ENV,
                self.run_storage
                    .as_ref()
                    .context("shared command omitted original storage projection")?
                    .to_json()?,
            )
            .env(
                "NOVA_FIXTURE_MACHINE_GENERATION",
                machine["generation"]
                    .as_str()
                    .context("machine generation")?,
            );
        if kind.cleanup() {
            command.arg("--cleanup");
        }
        if let Some(action) = kind.action() {
            command.arg(action);
        }
        let deadline = if kind.cleanup() {
            budget.deadline()
        } else {
            budget.work_deadline()
        };
        let outcome = novarocks_test_support::capture_command_until(
            command,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            deadline,
        )?;
        ensure!(
            !outcome.timed_out && outcome.failures.is_empty() && outcome.output.status.success(),
            "shared mc failed with {}; diagnostics retained at {}",
            outcome.output.status,
            outcome.diagnostic_root().display()
        );
        outcome.release_diagnostics()?;
        Ok(outcome.output)
    }

    fn cleanup_shared_s3(&mut self) -> Result<()> {
        let Some(budget) = &self.fixture_budget else {
            return Ok(());
        };
        let pairs = self
            .shared_iam
            .lock()
            .map_err(|_| anyhow::anyhow!("shared IAM registration lock poisoned"))?
            .iter()
            .map(|(user, policy, _)| serde_json::json!({"user":user,"policy":policy}))
            .collect::<Vec<_>>();
        // This fixture borrows the caller's run even when that caller minted it.
        // Only the outer owner can observe every descendant exit and perform
        // the complete catalog barrier and original-root cleanup.
        if pairs.is_empty() {
            return Ok(());
        }
        let storage = self
            .run_storage
            .as_ref()
            .context("shared cleanup omitted original storage projection")?;
        let request =
            serde_json::json!({"identity":budget.identity(),"storage":storage,"users":pairs})
                .to_string();
        let result = self
            .run_shared_request(&request, SharedRequestKind::CleanupUsers)
            .map(|_| ());
        let mut settlements = Vec::new();
        for (_, _, registration) in self
            .shared_iam
            .lock()
            .map_err(|_| anyhow::anyhow!("shared IAM registration lock poisoned"))?
            .iter_mut()
        {
            if let Err(error) = registration.settle(&result) {
                settlements.push(format!("{error:#}"));
            }
        }
        match (result, settlements.is_empty()) {
            (value, true) => value,
            (Ok(()), false) => anyhow::bail!(
                "shared cleanup settlement failed: {}",
                settlements.join("; ")
            ),
            (Err(error), false) => Err(error.context(format!(
                "shared cleanup settlement also failed: {}",
                settlements.join("; ")
            ))),
        }
    }

    fn new_sts_identity(&self, prefix: &str) -> Result<IsolatedStsS3Identity> {
        let user = self.new_builtin_user_identity(prefix)?;
        if let Some(budget) = &self.fixture_budget {
            budget.check_work()?;
        }
        mint_minio_sts_identity_until(&self.endpoints.minio_endpoint, &user, self.http_timeout()?)
            .context("mint isolated MinIO STS credential")
    }

    fn new_builtin_user_identity(&self, prefix: &str) -> Result<IsolatedS3Identity> {
        if let Some(budget) = &self.fixture_budget {
            budget.check_work()?;
            let purpose = if prefix == "ccai" { "init" } else { "rot" };
            let identity = IsolatedS3Identity {
                access_key_id: budget.identity().iam_name(purpose)?,
                secret_access_key: secret_key(prefix, &self.compose_project),
            };
            let policy_name = budget.identity().resource_name(purpose)?;
            // These canonical names may already belong to the outer caller.
            // Claim only absent MinIO identities; never rotate or revoke a
            // parent's existing user/policy merely because the run is shared.
            let storage = self
                .run_storage
                .as_ref()
                .context("shared IAM provisioning omitted original storage projection")?;
            let request = serde_json::json!({
                "identity":budget.identity(),
                "storage":storage,
                "users":[{"user":identity.access_key_id,"policy":policy_name}]
            })
            .to_string();
            self.run_shared_request(&request, SharedRequestKind::CheckUsersAbsent)?;
            let registration = register(
                &self.scenario_root,
                "shared-minio-user",
                &identity.access_key_id,
                &policy_name,
            )?;
            self.shared_iam
                .lock()
                .map_err(|_| anyhow::anyhow!("shared IAM registration lock poisoned"))?
                .push((
                    identity.access_key_id.clone(),
                    policy_name.clone(),
                    registration,
                ));
            let document = scoped_s3_policy(&budget.identity().scope_root)?;
            let script = format!(
                "set -eu; mc alias set store http://minio:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" >/dev/null; printf '%s' {} >/tmp/policy.json; mc admin policy create store {} /tmp/policy.json >/dev/null; mc admin user add store {} {} >/dev/null; mc admin policy attach store {} --user {} >/dev/null",
                shell_literal(&document),
                shell_literal(&policy_name),
                shell_literal(&identity.access_key_id),
                shell_literal(&identity.secret_access_key),
                shell_literal(&policy_name),
                shell_literal(&identity.access_key_id)
            );
            self.run_shared_mc(&script, false)?;
            return Ok(identity);
        }
        let identity = IsolatedS3Identity {
            access_key_id: access_key(prefix, &self.compose_project),
            // MinIO built-in-user secrets are bounded to 8..=40 bytes.
            // Derive a compact test-only value rather than embedding the
            // unbounded unique compose-project name.
            secret_access_key: secret_key(prefix, &self.compose_project),
        };
        let manifest_path = self.find_manifest()?;
        let manifest = read_manifest(&manifest_path)?;
        self.assert_isolated_manifest(&manifest)
            .context("isolated fixture manifest changed before access-key provisioning")?;
        let mut command = controlled_command("docker");
        command
            .current_dir(&self.repo_root)
            .arg("compose")
            .arg("--env-file")
            .arg(&manifest.compose_env)
            .arg("-p")
            .arg(&self.compose_project)
            .arg("-f")
            .arg(&manifest.compose_file)
            .args(["run", "--rm", "--no-deps", "-T"])
            .args(["-e", "MINIO_ROOT_USER", "-e", "MINIO_ROOT_PASSWORD"])
            .args(["-e", "VENDED_ACCESS_KEY", "-e", "VENDED_SECRET_KEY"])
            .args(["--entrypoint", "/bin/sh", "mc", "-c"])
            .arg(
                "set -eu; \\
                 /usr/bin/mc alias set minio http://minio:9000 \"$MINIO_ROOT_USER\" \"$MINIO_ROOT_PASSWORD\" >/dev/null; \\
                 /usr/bin/mc admin user add minio \"$VENDED_ACCESS_KEY\" \"$VENDED_SECRET_KEY\" >/dev/null; \\
                 /usr/bin/mc admin policy attach minio readwrite --user \"$VENDED_ACCESS_KEY\" >/dev/null",
            )
            .env("MINIO_ROOT_USER", &self.minio_root_identity.access_key_id)
            .env("MINIO_ROOT_PASSWORD", &self.minio_root_identity.secret_access_key)
            .env("VENDED_ACCESS_KEY", &identity.access_key_id)
            .env("VENDED_SECRET_KEY", &identity.secret_access_key);
        let output = run_bounded_command(
            command,
            remaining_command_timeout(FIXTURE_DOCKER_TIMEOUT, self.work_limit())?,
            "provision isolated MinIO built-in user",
            &[
                &self.minio_root_identity.secret_access_key,
                &identity.secret_access_key,
            ],
        )?;
        if !output.status.success() {
            bail!(
                "provision isolated MinIO built-in user exited with {}; diagnostics: {}",
                output.status,
                safe_diagnostics(
                    &output,
                    &[
                        &self.minio_root_identity.secret_access_key,
                        &identity.secret_access_key,
                    ],
                )
            );
        }
        Ok(identity)
    }

    fn assert_isolated_manifest(&self, manifest: &Manifest) -> Result<()> {
        ensure!(
            manifest.compose_project == self.compose_project
                && !manifest.shared_docker
                && manifest.workspace_root == self.workspace_root.to_string_lossy(),
            "isolated fixture manifest does not belong to this fixture"
        );
        let entry = runtime_entry_from_manifest(&self.repo_root, manifest)?;
        for file in [&manifest.compose_file, &manifest.compose_env] {
            let path = Path::new(file)
                .canonicalize()
                .with_context(|| format!("resolve generated fixture file {file}"))?;
            ensure!(
                path.is_file() && path.starts_with(&entry.directory),
                "isolated fixture manifest references a compose file outside its generated entry"
            );
        }
        ensure!(
            manifest.runtime.profile == self.profile.name(),
            "isolated fixture manifest profile differs from its creation request"
        );
        let expected_control = self
            .profile
            .hook()
            .map(|(_, port)| format!("http://127.0.0.1:{port}"));
        ensure!(
            manifest.runtime.control_uri == expected_control,
            "publication hook manifest control URI differs from its creation request"
        );
        Ok(())
    }

    fn run_shared_script(&self, script: &str, args: &[&str]) -> Result<()> {
        let budget = self
            .fixture_budget
            .as_ref()
            .context("shared fixture requires original budget")?;
        let snapshot = self
            .shared_machine
            .as_ref()
            .context("shared fixture omitted its original machine")?;
        let mut command = novarocks_test_support::ManagedCommand::new(
            self.repo_root.join("docker/iceberg-rest").join(script),
        );
        command
            .env_clear()
            .envs(controlled_environment_values(std::env::vars_os()))
            .current_dir(&self.repo_root)
            .args(args)
            .env("NOVAROCKS_WORKSPACE_ROOT", &self.workspace_root)
            .env("NOVA_ENV_CONFIG_FILE", &self.config_file)
            .env("NOVA_ENV_SHARED_DOCKER", "false")
            .env("NOVA_ENV_COMPOSE_PROJECT", &self.compose_project)
            .env("NOVA_ENV_UPDATE_CURRENT", "false")
            .env("NOVA_ENV_ALLOW_VOLUME_DELETE", "true")
            .env("NOVA_ENV_EXPECTED_COMPOSE_PROJECT", &self.compose_project)
            .env(
                "NOVA_ENV_EXPECTED_MINIO_VOLUME",
                format!("{}_minio-data", self.compose_project),
            )
            .env("NOVA_ENV_PRIVATE_SHARED_MINIO", "true")
            .env(
                "NOVA_FIXTURE_MACHINE_ROOT",
                snapshot["control_root"]
                    .as_str()
                    .context("machine control root")?,
            )
            .env(
                "NOVA_FIXTURE_MACHINE_DAEMON",
                snapshot["daemon_id"].as_str().context("machine daemon")?,
            )
            .env(crate::fixture_run::RUN_CONTEXT_ENV, budget.to_json()?)
            .env(
                crate::fixture_run::RUN_STORAGE_ENV,
                self.run_storage
                    .as_ref()
                    .context("shared command omitted original storage projection")?
                    .to_json()?,
            )
            .env(
                "NOVA_FIXTURE_MACHINE_GENERATION",
                snapshot["generation"]
                    .as_str()
                    .context("machine generation")?,
            );
        if script == "up.sh" {
            command.args(["--profile", "stock"]);
        }
        if let Some(entry) = &self.runtime_entry {
            command.env("NOVA_ENV_ID", &entry.id);
        }
        let deadline = if script == "up.sh" {
            budget.work_deadline()
        } else {
            budget.deadline()
        };
        let outcome = novarocks_test_support::capture_command_until(
            command,
            tempfile::tempfile()?,
            tempfile::tempfile()?,
            deadline,
        )?;
        ensure!(
            !outcome.timed_out && outcome.failures.is_empty() && outcome.output.status.success(),
            "shared S3 private REST script {script} failed with {}; diagnostics retained at {}",
            outcome.output.status,
            outcome.diagnostic_root().display()
        );
        outcome.release_diagnostics()?;
        Ok(())
    }

    fn run_script(&self, script: &str, args: &[&str]) -> Result<()> {
        if self.fixture_budget.is_some() {
            return self.run_shared_script(script, args);
        }
        let script_path = self.repo_root.join("docker/iceberg-rest").join(script);
        let mut command = fixture_command(
            &script_path,
            &self.repo_root,
            &self.workspace_root,
            &self.config_file,
            &self.compose_project,
            args,
        );
        if script == "up.sh" {
            self.profile.apply(&mut command);
        }
        // Once the entry is known, address it by name.  The scripts otherwise
        // derive it by hashing the workspace root, which stops resolving as soon
        // as that temporary directory is removed.
        if let Some(entry) = &self.runtime_entry {
            command.env("NOVA_ENV_ID", &entry.id);
        }
        let output = if let Some(budget) = &self.private_budget {
            command.env(crate::fixture_run::RUN_CONTEXT_ENV, budget.to_json()?);
            run_managed_command_until(
                command,
                if script == "up.sh" {
                    budget.work_deadline()
                } else {
                    budget.deadline()
                },
            )?
        } else {
            run_bounded_command(
                command,
                self.private_budget
                    .as_ref()
                    .map_or(FIXTURE_SCRIPT_TIMEOUT, |budget| {
                        if script == "up.sh" {
                            budget.work_remaining()
                        } else {
                            budget.remaining()
                        }
                    })
                    .min(FIXTURE_SCRIPT_TIMEOUT),
                &format!(
                    "isolated Iceberg REST fixture script {}",
                    script_path.display()
                ),
                &[&self.minio_root_identity.secret_access_key],
            )?
        };
        if output.status.success() {
            return Ok(());
        }
        bail!(
            "isolated Iceberg REST fixture script {} exited with {}; diagnostics: {}",
            script_path.display(),
            output.status,
            safe_diagnostics(&output, &[&self.minio_root_identity.secret_access_key])
        );
    }

    fn assert_owned_paths(&self) -> Result<()> {
        ensure!(
            self.workspace_root.starts_with(&self.scenario_root),
            "refusing to operate isolated fixture outside its scenario root"
        );
        ensure!(
            self.config_file.starts_with(&self.workspace_root),
            "refusing to operate isolated fixture config outside its workspace root"
        );
        ensure!(
            // Strict on purpose: this fixture created its own project, so it
            // can only carry the current prefix.
            self.compose_project.starts_with(FIXTURE_PROJECT_PREFIX),
            "refusing to operate unexpected compose project"
        );
        Ok(())
    }
}

/// One audited S3 fixture's REST server and credentials. The endpoint must be
/// a local loopback fixture; the server is never given another domain's key.
pub struct LoopbackS3RestStorage<'a> {
    pub warehouse_uri: &'a str,
    pub endpoint: &'a str,
    pub access_key_id: &'a str,
    pub secret_access_key: &'a str,
}

/// A private, unauthenticated REST catalog whose FileIO and the test roles use
/// the same absolute local warehouse.
pub struct LocalWarehouseRestFixture {
    repository: PathBuf,
    warehouse: PathBuf,
    warehouse_uri: String,
    warehouse_created: bool,
    container: String,
    network: String,
    label: String,
    uri: String,
    s3_bridge: Option<LocalRestS3Bridge>,
    work_deadline: Instant,
    cleanup_deadline: Instant,
    registration: Registration,
    closed: bool,
}

impl LocalWarehouseRestFixture {
    pub fn start(root: &Path, name: &str, budget: &RunBudget) -> Result<Self> {
        Self::start_profile(root, name, "image:iceberg-rest", "images", budget, None)
    }

    /// Use the prepared storage-table-capable image with the same local FileIO.
    pub fn start_mv(root: &Path, budget: &RunBudget) -> Result<Self> {
        Self::start_profile(
            root,
            "w6",
            "derived:rest-mv",
            "derived_images",
            budget,
            None,
        )
    }

    pub fn start_loopback_s3(
        root: &Path,
        name: &str,
        budget: &RunBudget,
        storage: LoopbackS3RestStorage<'_>,
    ) -> Result<Self> {
        Self::start_profile(
            root,
            name,
            "image:iceberg-rest",
            "images",
            budget,
            Some(storage),
        )
    }

    fn start_profile(
        root: &Path,
        name: &str,
        image_consumer: &str,
        image_group: &str,
        budget: &RunBudget,
        s3: Option<LoopbackS3RestStorage<'_>>,
    ) -> Result<Self> {
        ensure!(
            !name.is_empty()
                && name.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_')),
            "invalid private local REST fixture name"
        );
        budget.check_work()?;
        let root = root.canonicalize()?;
        let repository = repository_root()?;
        let deadline = budget.work_deadline();
        let input_receipt = root.join(format!("{name}-local-rest-inputs.json"));
        let mut command = controlled_command(repository.join("docker/fixture-inputs/provision.sh"));
        command
            .current_dir(&repository)
            .args(["--consumer", image_consumer, "--result"])
            .arg(&input_receipt);
        let output = run_managed_command_until(command, deadline)?;
        ensure!(
            output.status.success(),
            "prepare local REST fixture image: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let prepared: serde_json::Value = serde_json::from_reader(fs::File::open(&input_receipt)?)
            .context("decode prepared local REST fixture image receipt")?;
        let (_, image_name) = image_consumer
            .split_once(':')
            .context("invalid REST image consumer")?;
        let image = prepared[image_group][image_name]["image_id"]
            .as_str()
            .context("prepared REST fixture has no image ID")?;
        ensure!(
            image.strip_prefix("sha256:").is_some_and(
                |hex| hex.len() == 64 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
            ),
            "REST fixture did not resolve an immutable image"
        );
        fs::write(
            root.join(format!("{name}-local-rest-image.json")),
            serde_json::to_vec_pretty(&serde_json::json!({"image_id": image}))?,
        )?;

        let warehouse = root.join(format!("{name}-local-warehouse"));
        let warehouse_uri = reqwest::Url::from_directory_path(&warehouse)
            .map_err(|_| anyhow::anyhow!("local warehouse has no file URI"))?
            .to_string();
        let identity = budget.identity();
        identity.validate()?;
        // These Docker resources use exact owner labels. Hash the original
        // scope and fixture path to fit both names within a DNS label.
        let suffix = hex_encode(
            &Sha256::new()
                .chain_update(identity.scope_root.as_bytes())
                .chain_update(b"\0")
                .chain_update(warehouse.as_os_str().as_encoded_bytes())
                .finalize(),
        );
        let warehouse_uri = match &s3 {
            Some(storage) => {
                crate::fixture_run::canonical_s3(storage.warehouse_uri)?;
                storage.warehouse_uri.to_owned()
            }
            None => warehouse_uri,
        };
        let container = format!("nr-local-rest-{}", &suffix[..32]);
        let network = format!("nr-local-rest-net-{}", &suffix[..32]);
        let label = format!("novarocks.local-rest-fixture={container}");
        let registration = register(&root, "local-warehouse-rest", &container, &label)?;
        let mut fixture = Self {
            repository,
            warehouse,
            warehouse_uri,
            warehouse_created: false,
            container,
            network,
            label,
            uri: String::new(),
            s3_bridge: None,
            work_deadline: deadline,
            cleanup_deadline: budget.deadline(),
            registration,
            closed: false,
        };
        let start = fixture.open(image, deadline, s3);
        if let Err(error) = start {
            return match fixture.shutdown() {
                Ok(()) => Err(error),
                Err(cleanup) => Err(anyhow::anyhow!(
                    "local REST startup failed: {error:#}; cleanup failed: {cleanup:#}"
                )),
            };
        }
        Ok(fixture)
    }

    fn open(
        &mut self,
        image: &str,
        deadline: Instant,
        s3: Option<LoopbackS3RestStorage<'_>>,
    ) -> Result<()> {
        let output = run_docker_until(
            &self.repository,
            &["network", "create", "--label", &self.label, &self.network],
            Some(deadline),
        )?;
        ensure!(
            output.status.success(),
            "create the private local REST network"
        );
        let endpoint_env = s3
            .as_ref()
            .map(|storage| self.loopback_s3_endpoint(storage.endpoint, deadline))
            .transpose()?
            .map(|endpoint| format!("CATALOG_S3_ENDPOINT={endpoint}"));
        let warehouse_env = format!("CATALOG_WAREHOUSE={}", self.warehouse_uri);
        let mut args = vec![
            "run",
            "--detach",
            "--name",
            &self.container,
            "--label",
            &self.label,
            "--network",
            &self.network,
            "--publish",
            "127.0.0.1::8181",
            "--env",
            &warehouse_env,
            "--env",
            "CATALOG_URI=jdbc:sqlite:/tmp/novarocks-local-rest.db",
        ];
        let mut command = controlled_command("docker");
        command.current_dir(&self.repository);
        let local_mount;
        let local_user;
        if let (Some(storage), Some(endpoint_env)) = (s3, endpoint_env.as_deref()) {
            args.extend([
                "--env",
                "CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO",
                "--env",
                endpoint_env,
                "--env",
                "CATALOG_S3_PATH__STYLE__ACCESS=true",
                "--env",
                "AWS_REGION=us-east-1",
                "--env",
                "AWS_REQUEST_CHECKSUM_CALCULATION=WHEN_REQUIRED",
                "--env",
                "AWS_RESPONSE_CHECKSUM_VALIDATION=WHEN_REQUIRED",
                "--env",
                "AWS_ACCESS_KEY_ID",
                "--env",
                "AWS_SECRET_ACCESS_KEY",
            ]);
            command
                .env("AWS_ACCESS_KEY_ID", storage.access_key_id)
                .env("AWS_SECRET_ACCESS_KEY", storage.secret_access_key);
        } else {
            fs::create_dir(&self.warehouse).context("create the private local warehouse")?;
            self.warehouse_created = true;
            let path = self
                .warehouse
                .to_str()
                .context("local warehouse path must be UTF-8")?;
            local_mount = format!("type=bind,source={path},target={path}");
            args.extend([
                "--mount",
                &local_mount,
                "--env",
                "CATALOG_IO__IMPL=org.apache.iceberg.hadoop.HadoopFileIO",
            ]);
            if cfg!(target_os = "linux") {
                use std::os::unix::fs::MetadataExt;
                let owner = fs::metadata(&self.warehouse)?;
                local_user = format!("{}:{}", owner.uid(), owner.gid());
                args.extend(["--user", &local_user]);
            }
        }
        command.args(args).arg(image);
        let output = run_managed_command_until(command, deadline)?;
        ensure!(
            output.status.success(),
            "start private local-warehouse REST container"
        );
        let output = run_docker_until(
            &self.repository,
            &["port", &self.container, "8181/tcp"],
            Some(deadline),
        )?;
        ensure!(
            output.status.success(),
            "resolve private local-warehouse REST endpoint"
        );
        let endpoint: std::net::SocketAddr = String::from_utf8(output.stdout)?.trim().parse()?;
        ensure!(
            endpoint.ip().is_loopback(),
            "private local REST endpoint is not loopback"
        );
        self.uri = format!("http://{endpoint}");
        let client = reqwest::blocking::Client::builder().no_proxy().build()?;
        loop {
            let timeout = remaining_command_timeout(Duration::from_secs(1), Some(deadline))?;
            if client
                .get(format!("{}/v1/config", self.uri))
                .timeout(timeout)
                .send()
                .is_ok_and(|reply| reply.status().is_success())
            {
                return Ok(());
            }
            thread::sleep(
                Duration::from_millis(25).min(deadline.saturating_duration_since(Instant::now())),
            );
        }
    }

    fn loopback_s3_endpoint(&mut self, endpoint: &str, deadline: Instant) -> Result<String> {
        let upstream = endpoint
            .strip_prefix("http://")
            .context("audited S3 fixture endpoint must use HTTP")?
            .parse::<std::net::SocketAddr>()?;
        ensure!(
            upstream.ip().is_loopback(),
            "audited S3 fixture must use loopback"
        );
        if cfg!(target_os = "macos") {
            // Docker Desktop mediates connections from containers to the host.
            return Ok(format!("http://host.docker.internal:{}", upstream.port()));
        }
        let output = run_docker_until(
            &self.repository,
            &[
                "network",
                "inspect",
                "--format",
                "{{ (index .IPAM.Config 0).Gateway }}",
                &self.network,
            ],
            Some(deadline),
        )?;
        ensure!(
            output.status.success(),
            "read private Docker network gateway"
        );
        let gateway = String::from_utf8(output.stdout)?
            .trim()
            .parse::<std::net::Ipv4Addr>()?;
        ensure!(
            !gateway.is_unspecified(),
            "private Docker network has no gateway"
        );
        let listener = TcpListener::bind((gateway, 0))?;
        let address = listener.local_addr()?;
        self.s3_bridge = Some(LocalRestS3Bridge::start(listener, upstream)?);
        Ok(format!("http://{address}"))
    }

    pub fn uri(&self) -> &str {
        &self.uri
    }
    pub fn warehouse_uri(&self) -> &str {
        &self.warehouse_uri
    }

    pub fn warehouse_path(&self) -> &Path {
        &self.warehouse
    }

    /// Read the current metadata pointer through the real REST catalog.
    pub fn table_metadata_location(&self, namespace: &str, table: &str) -> Result<String> {
        validate_catalog_identifier("namespace", namespace)?;
        validate_catalog_identifier("table", table)?;
        let response: serde_json::Value = fixture_http_client()?
            .get(format!(
                "{}/v1/namespaces/{namespace}/tables/{table}",
                self.uri
            ))
            .timeout(remaining_command_timeout(
                Duration::from_secs(10),
                Some(self.work_deadline),
            )?)
            .send()?
            .error_for_status()?
            .json()?;
        response["metadata-location"]
            .as_str()
            .map(str::to_owned)
            .context("REST loadTable returned no metadata location")
    }

    pub fn shutdown(&mut self) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let filter = format!("label={}", self.label);
        let deadline = Some(self.cleanup_deadline);
        let cleanup = (|| -> Result<()> {
            let containers = docker_ids_until(
                &self.repository,
                &["ps", "-aq", "--filter", &filter],
                deadline,
            )?;
            ensure!(
                containers.len() <= 1,
                "local REST label resolved more than one private container"
            );
            if let Some(id) = containers.first() {
                let output = run_docker_until(&self.repository, &["rm", "--force", id], deadline)?;
                ensure!(
                    output.status.success(),
                    "remove private local REST REST container"
                );
            }
            ensure!(
                docker_ids_until(
                    &self.repository,
                    &["ps", "-aq", "--filter", &filter],
                    deadline
                )?
                .is_empty(),
                "private local REST REST container still exists"
            );
            if let Some(bridge) = self.s3_bridge.take() {
                bridge.shutdown()?;
            }
            let networks = docker_ids_until(
                &self.repository,
                &["network", "ls", "--quiet", "--filter", &filter],
                deadline,
            )?;
            ensure!(
                networks.len() <= 1,
                "local REST label resolved more than one private network"
            );
            if let Some(id) = networks.first() {
                let output = run_docker_until(&self.repository, &["network", "rm", id], deadline)?;
                ensure!(
                    output.status.success(),
                    "remove the private local REST network"
                );
            }
            ensure!(
                docker_ids_until(
                    &self.repository,
                    &["network", "ls", "--quiet", "--filter", &filter],
                    deadline,
                )?
                .is_empty(),
                "private local REST network still exists"
            );
            if self.warehouse_created {
                match fs::remove_dir_all(&self.warehouse) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error).context("remove private local warehouse"),
                }
            }
            Ok(())
        })();
        let receipt = self.registration.settle(&cleanup);
        match (cleanup, receipt) {
            (result, Ok(())) => result,
            (Ok(()), Err(receipt)) => Err(receipt),
            (Err(cleanup), Err(receipt)) => Err(cleanup.context(format!(
                "local REST cleanup reporting also failed: {receipt:#}"
            ))),
        }
    }
}

impl Drop for LocalWarehouseRestFixture {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            eprintln!("local REST fixture cleanup failed: {error:#}");
        }
    }
}

/// Bridges only the private Docker network gateway to a host loopback S3
/// listener. Forward the bytes unchanged so its signed-request oracle sees
/// the actual credentials and headers selected by the catalog.
struct LocalRestS3Bridge {
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    worker: Option<thread::JoinHandle<Result<()>>>,
}

impl LocalRestS3Bridge {
    fn start(listener: TcpListener, upstream: std::net::SocketAddr) -> Result<Self> {
        listener.set_nonblocking(true)?;
        let (stop, mut stopped) = tokio::sync::oneshot::channel();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let worker = thread::Builder::new()
            .name("local-rest-s3-bridge".into())
            .spawn(move || runtime.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener)?;
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    tokio::select! {
                        _ = &mut stopped => break,
                        Some(_) = connections.join_next(), if !connections.is_empty() => {}
                        inbound = listener.accept(), if connections.len() < 16 => {
                            let (mut inbound, _) = inbound?;
                            connections.spawn(async move {
                                let Ok(mut outbound) = tokio::net::TcpStream::connect(upstream).await else {
                                    return;
                                };
                                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                            });
                        }
                    }
                }
                connections.shutdown().await;
                Ok(())
            }))?;
        Ok(Self {
            stop: Some(stop),
            worker: Some(worker),
        })
    }

    fn shutdown(mut self) -> Result<()> {
        self.join()
    }

    fn join(&mut self) -> Result<()> {
        drop(self.stop.take());
        if let Some(worker) = self.worker.take() {
            worker
                .join()
                .map_err(|_| anyhow::anyhow!("private S3 bridge thread panicked"))??;
        }
        Ok(())
    }
}

impl Drop for LocalRestS3Bridge {
    fn drop(&mut self) {
        let _ = self.join();
    }
}

impl Drop for IsolatedIcebergRestFixture {
    fn drop(&mut self) {
        if let Err(error) = self.shutdown() {
            eprintln!("isolated Iceberg REST fixture cleanup failed: {error:#}");
        }
    }
}

/// Removes one fixture's Docker project and generated runtime entry without
/// depending on any generated file.
///
/// The compose file and env file may already be gone by the time teardown runs,
/// so this addresses containers, volumes, and networks through the
/// `com.docker.compose.project` label that Compose itself writes.  That makes
/// the reclaim safe to repeat and immune to a partially created environment.
#[cfg(test)]
fn reclaim_fixture(
    repo_root: &Path,
    compose_project: &str,
    runtime_dir: Option<&Path>,
) -> Result<()> {
    reclaim_fixture_until(repo_root, compose_project, runtime_dir, None)
}
fn reclaim_fixture_until(
    repo_root: &Path,
    compose_project: &str,
    runtime_dir: Option<&Path>,
    deadline: Option<Instant>,
) -> Result<()> {
    ensure!(
        is_fixture_project(compose_project),
        "refusing to reclaim unexpected Docker project {compose_project}"
    );
    let mut failures = Vec::new();

    if let Err(error) = remove_project_docker_state_until(repo_root, compose_project, deadline) {
        failures.push(format!("{error:#}"));
    }
    if let Some(runtime_dir) = runtime_dir
        && let Err(error) = remove_runtime_entry(repo_root, runtime_dir)
    {
        failures.push(format!("{error:#}"));
    }

    if failures.is_empty() {
        Ok(())
    } else {
        bail!(
            "reclaim isolated Iceberg REST fixture {compose_project}: {}",
            failures.join("; ")
        )
    }
}

/// Force-removes every container, volume, and network Compose labelled with
/// this project. Success requires verified empty final resource listings.
fn remove_project_docker_state(repo_root: &Path, compose_project: &str) -> Result<()> {
    remove_project_docker_state_until(repo_root, compose_project, None)
}
fn remove_project_docker_state_until(
    repo_root: &Path,
    compose_project: &str,
    deadline: Option<Instant>,
) -> Result<()> {
    let label = format!("label=com.docker.compose.project={compose_project}");

    let containers = docker_ids_until(repo_root, &["ps", "-aq", "--filter", &label], deadline)?;
    if !containers.is_empty() {
        let mut args = vec!["rm", "-f", "-v"];
        args.extend(containers.iter().map(String::as_str));
        let _ = run_docker_until(repo_root, &args, deadline);
    }
    let networks = docker_ids_until(
        repo_root,
        &["network", "ls", "-q", "--filter", &label],
        deadline,
    )?;
    for network in &networks {
        let _ = run_docker_until(repo_root, &["network", "rm", network], deadline);
    }
    // Volumes must go last: Docker refuses to remove one that a container still
    // references.
    let volumes = docker_ids_until(
        repo_root,
        &["volume", "ls", "-q", "--filter", &label],
        deadline,
    )?;
    for volume in &volumes {
        let _ = run_docker_until(repo_root, &["volume", "rm", volume], deadline);
    }

    confirm_fixture_project_cleanup(compose_project, |args| {
        docker_ids_until(repo_root, args, deadline)
    })
}

/// A successful removal requires a successful final listing of every resource
/// family. Failed observation is an error, never evidence that no resource remains.
fn confirm_fixture_project_cleanup(
    compose_project: &str,
    mut list: impl FnMut(&[&str]) -> Result<Vec<String>>,
) -> Result<()> {
    let label = format!("label=com.docker.compose.project={compose_project}");
    let mut remaining = Vec::new();
    for (family, args) in [
        ("container", vec!["ps", "-aq", "--filter", label.as_str()]),
        (
            "network",
            vec!["network", "ls", "-q", "--filter", label.as_str()],
        ),
        (
            "volume",
            vec!["volume", "ls", "-q", "--filter", label.as_str()],
        ),
    ] {
        let left = list(&args).with_context(|| {
            format!("confirm Docker project {compose_project} {family} cleanup")
        })?;
        if !left.is_empty() {
            remaining.push(format!("{family}(s) {}", left.join(", ")));
        }
    }
    if remaining.is_empty() {
        Ok(())
    } else {
        bail!(
            "Docker project {compose_project} still holds {}",
            remaining.join(" and ")
        )
    }
}

/// Removes one generated `runtime/<id>` entry, refusing anything that is not a
/// fixture entry inside this repository's runtime base.
fn remove_runtime_entry(repo_root: &Path, runtime_dir: &Path) -> Result<()> {
    let runtime_base = repo_root.join("docker/iceberg-rest/runtime");
    ensure!(
        runtime_dir.parent() == Some(runtime_base.as_path()),
        "refusing to remove runtime entry outside {}: {}",
        runtime_base.display(),
        runtime_dir.display()
    );
    let name = runtime_dir
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or_default();
    ensure!(
        is_fixture_entry(name),
        "refusing to remove unexpected runtime entry {}",
        runtime_dir.display()
    );
    match fs::remove_dir_all(runtime_dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => {
            Err(error).with_context(|| format!("remove runtime entry {}", runtime_dir.display()))
        }
    }
}

/// Reclaims fixture Docker projects and runtime entries left behind by runs
/// that never reached teardown.
///
/// Ownership is decided by the process id embedded in the fixture id: an entry
/// whose creating process is gone can no longer be cleaned up by anyone else,
/// while a live process id is left strictly alone.  That keeps the sweep safe
/// for concurrent runners and for process-id reuse, at the cost of deferring a
/// reclaim to a later run.
fn sweep_stale_fixtures(repo_root: &Path) {
    static SWEPT: std::sync::Once = std::sync::Once::new();
    SWEPT.call_once(|| {
        for project in stale_docker_projects(repo_root) {
            eprintln!("reclaiming stale isolated Iceberg REST Docker project {project}");
            if let Err(error) = remove_project_docker_state(repo_root, &project) {
                eprintln!("could not reclaim stale Docker project {project}: {error:#}");
            }
        }
        for entry in stale_runtime_entries(repo_root) {
            eprintln!(
                "reclaiming stale isolated Iceberg REST runtime entry {}",
                entry.display()
            );
            if let Err(error) = remove_runtime_entry(repo_root, &entry) {
                eprintln!(
                    "could not reclaim stale runtime entry {}: {error:#}",
                    entry.display()
                );
            }
        }
        remove_dangling_fixture_current_link(repo_root);
    });
}

/// Every fixture Docker project whose creating process is gone, gathered from
/// container, volume, and network labels so a partially removed project is
/// still found.
fn stale_docker_projects(repo_root: &Path) -> Vec<String> {
    let mut projects = BTreeSet::new();
    let listings: [&[&str]; 3] = [
        &[
            "ps",
            "-a",
            "--format",
            "{{.Label \"com.docker.compose.project\"}}",
        ],
        &[
            "volume",
            "ls",
            "--filter",
            "label=com.docker.compose.project",
            "--format",
            "{{.Label \"com.docker.compose.project\"}}",
        ],
        &[
            "network",
            "ls",
            "--filter",
            "label=com.docker.compose.project",
            "--format",
            "{{.Label \"com.docker.compose.project\"}}",
        ],
    ];
    for args in listings {
        let Ok(values) = docker_ids(repo_root, args) else {
            continue;
        };
        for value in values {
            if is_fixture_project(&value) && !fixture_owner_is_alive(&value) {
                projects.insert(value);
            }
        }
    }
    projects.into_iter().collect()
}

/// Every generated fixture runtime entry whose creating process is gone.
fn stale_runtime_entries(repo_root: &Path) -> Vec<PathBuf> {
    let runtime_base = repo_root.join("docker/iceberg-rest/runtime");
    let Ok(entries) = fs::read_dir(&runtime_base) else {
        return Vec::new();
    };
    let mut stale = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        // `current` is a symlink; only real generated directories qualify.
        if !entry.file_type().map(|kind| kind.is_dir()).unwrap_or(false) {
            continue;
        }
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !is_fixture_entry(name) {
            continue;
        }
        // Prefer the manifest's untruncated project name: the directory name is
        // a shortened slug plus a path hash, so it carries less identity.
        let owner = read_manifest(&path.join("manifest.json"))
            .ok()
            .filter(|manifest| {
                !manifest.shared_docker && is_fixture_project(&manifest.compose_project)
            })
            .map(|manifest| manifest.compose_project)
            .unwrap_or_else(|| name.to_owned());
        if !fixture_owner_is_alive(&owner) {
            stale.push(path);
        }
    }
    stale
}

/// Removes `runtime/current` only when it is a symlink to a fixture entry that
/// no longer exists.
///
/// A live worktree link is never touched.  A dangling link into a removed
/// fixture entry is this fixture's own litter from before it stopped claiming
/// the link, and leaving it in place makes every later `source
/// runtime/current/env.sh` fail with an error that points nowhere near the
/// cause.
fn remove_dangling_fixture_current_link(repo_root: &Path) {
    let link = repo_root.join("docker/iceberg-rest/runtime/current");
    let Ok(metadata) = fs::symlink_metadata(&link) else {
        return;
    };
    if !metadata.file_type().is_symlink() {
        return;
    }
    let Ok(target) = fs::read_link(&link) else {
        return;
    };
    let Some(name) = target.file_name().and_then(|name| name.to_str()) else {
        return;
    };
    if !is_fixture_entry(name) {
        return;
    }
    if link.exists() {
        // Still resolves, so a fixture entry is genuinely present; the sweep
        // above owns removing it and will run before this.
        return;
    }
    eprintln!(
        "removing dangling runtime/current symlink left pointing at removed fixture entry {name}"
    );
    let _ = fs::remove_file(&link);
}

/// Whether the process that created a fixture project or entry is still
/// running.  An unparsable name is treated as alive so the sweep never removes
/// something it does not understand.
fn fixture_owner_is_alive(name: &str) -> bool {
    let Some(pid) = fixture_owner_pid(name) else {
        return true;
    };
    // `ps -p` reports existence regardless of the owning user, unlike `kill -0`,
    // which cannot distinguish "gone" from "not permitted".
    let mut command = Command::new("ps");
    command.args(["-p", &pid.to_string()]);
    run_bounded_command(command, FIXTURE_PROBE_TIMEOUT, "ps -p", &[])
        .map(|output| output.status.success())
        // An unanswerable probe leaves the owner alone, exactly as an
        // unparsable name does.
        .unwrap_or(true)
}

/// Extracts the creating process id from `nr-isolated-rest-<pid>-...` or
/// `isolated-rest-<pid>-...`, and from either legacy spelling.
fn fixture_owner_pid(name: &str) -> Option<u32> {
    let rest = name
        .strip_prefix(FIXTURE_PROJECT_PREFIX)
        .or_else(|| name.strip_prefix(FIXTURE_ENTRY_PREFIX))
        .or_else(|| name.strip_prefix(LEGACY_FIXTURE_PROJECT_PREFIX))
        .or_else(|| name.strip_prefix(LEGACY_FIXTURE_ENTRY_PREFIX))?;
    let digits = rest.split('-').next()?;
    digits.parse().ok()
}

fn live_service_container_until(
    repo_root: &Path,
    compose_project: &str,
    service: &str,
    deadline: Option<Instant>,
) -> Result<String> {
    let project_label = format!("label=com.docker.compose.project={compose_project}");
    let service_label = format!("label=com.docker.compose.service={service}");
    let containers = docker_ids_until(
        repo_root,
        &[
            "ps",
            "-q",
            "--filter",
            &project_label,
            "--filter",
            &service_label,
        ],
        deadline,
    )?;
    ensure!(
        containers.len() == 1,
        "isolated fixture service {service} has {} live containers",
        containers.len()
    );
    Ok(containers[0].clone())
}

fn fixture_template_paths(repo_root: &Path) -> Vec<PathBuf> {
    ["object-store.yml", "catalog.yml"]
        .into_iter()
        .map(|name| repo_root.join("docker/iceberg-rest/templates").join(name))
        .collect()
}

fn fixture_template_model_hash(repo_root: &Path) -> Result<String> {
    let mut paths = fixture_template_paths(repo_root);
    paths.push(repo_root.join("docker/iceberg-rest/spark/Dockerfile"));
    hash_named_files(repo_root, &paths)
}

fn build_publication_hook_image_until(
    repo_root: &Path,
    deadline: Option<Instant>,
) -> Result<String> {
    let recommendation: serde_json::Value = serde_json::from_slice(&fs::read(
        repo_root.join("docker/fixture-inputs/versions.json"),
    )?)
    .context("read recommended hook build versions")?;
    let base = |name: &str| -> Result<String> {
        let item = &recommendation["images"][name];
        Ok(format!(
            "{}:{}",
            item["source"]
                .as_str()
                .context("hook image source is absent")?,
            item["version"]
                .as_str()
                .context("hook image version is absent")?
        ))
    };
    let rest_image = base("iceberg-rest")?;
    let builder_image = base("iceberg-spark-base")?;
    let hook_root = repo_root.join("tests/fixtures/iceberg-rest-publication");
    let mut inputs = vec![
        hook_root.join("Dockerfile"),
        repo_root.join("docker/fixture-inputs/versions.json"),
    ];
    let source_root = hook_root.join("src/main/java/org/apache/iceberg/rest/fixture");
    for entry in fs::read_dir(&source_root).context("read publication hook sources")? {
        let path = entry?.path();
        if path
            .extension()
            .is_some_and(|extension| extension == "java")
        {
            inputs.push(path);
        }
    }
    let source_hash = hash_named_files(repo_root, &inputs)?;
    let image = format!(
        "novarocks/iceberg-rest-publication-fixture:uea7-{}",
        &source_hash[..16]
    );
    let existing = run_docker_until(repo_root, &["image", "inspect", &image], deadline)?;
    if existing.status.success() {
        return Ok(image);
    }
    let error = String::from_utf8_lossy(&existing.stderr).to_ascii_lowercase();
    ensure!(
        error
            .trim_start()
            .starts_with("error response from daemon: no such image:")
            || error.trim_start().starts_with("error: no such image:"),
        "cannot inspect hook build target: {}",
        safe_diagnostics(&existing, &[])
    );
    let mut command = controlled_command("docker");
    command
        .current_dir(repo_root)
        .args([
            "build",
            "-t",
            &image,
            "--build-arg",
            &format!("REST_IMAGE={rest_image}"),
            "--build-arg",
            &format!("BUILDER_IMAGE={builder_image}"),
        ])
        .arg(&hook_root);
    let output = run_bounded_command(
        command,
        remaining_command_timeout(FIXTURE_SCRIPT_TIMEOUT, deadline)?,
        "build publication hook image before fixture creation",
        &[],
    )?;
    ensure!(
        output.status.success(),
        "build publication hook image {image}: {}",
        safe_diagnostics(&output, &[])
    );
    Ok(image)
}

fn hash_named_files(repo_root: &Path, paths: &[PathBuf]) -> Result<String> {
    ensure!(!paths.is_empty(), "fixture identity file set is empty");
    let mut paths = paths.to_vec();
    paths.sort();
    paths.dedup();
    let mut hasher = Sha256::new();
    for path in paths {
        ensure!(
            path.starts_with(repo_root),
            "fixture identity refuses a file outside the repository"
        );
        let relative = path
            .strip_prefix(repo_root)
            .context("derive fixture identity relative path")?;
        let bytes = fs::read(&path)
            .with_context(|| format!("read fixture identity input {}", path.display()))?;
        ensure!(
            !bytes.is_empty(),
            "fixture identity input {} is empty",
            path.display()
        );
        let relative = relative.to_string_lossy();
        hasher.update((relative.len() as u64).to_le_bytes());
        hasher.update(relative.as_bytes());
        hasher.update((bytes.len() as u64).to_le_bytes());
        hasher.update(bytes);
    }
    Ok(hex_encode(&hasher.finalize()))
}

/// Runs one `docker` command and returns its non-empty output lines.
fn docker_ids(repo_root: &Path, args: &[&str]) -> Result<Vec<String>> {
    let output = run_docker(repo_root, args)?;
    ensure!(
        output.status.success(),
        "docker {} exited with {}",
        args.join(" "),
        output.status
    );
    Ok(String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_owned)
        .collect())
}

fn run_docker(repo_root: &Path, args: &[&str]) -> Result<Output> {
    let mut command = controlled_command("docker");
    command.current_dir(repo_root).args(args);
    // Reclaim runs through here, so an unbounded wait would strand exactly the
    // Docker project this fixture exists to remove.
    run_bounded_command(
        command,
        FIXTURE_DOCKER_TIMEOUT,
        &format!("docker {}", args.join(" ")),
        &[],
    )
}

/// Runs one external command to completion, or kills it once `timeout` elapses.
///
/// `Command::output` and `Child::wait_with_output` have no timeout, so a wedged
/// Docker command would otherwise hang the run with nothing left to reclaim
/// this fixture's project.
///
/// Killing the direct child does not reach a script's own grandchildren.
/// Capture in temporary files so the direct child's exit does not require a
/// pipe EOF from another process before the fixture can inspect its output.
/// Whatever the script left running is addressed by the caller's failure path,
/// which reclaims the compose project by label.
fn remaining_command_timeout(cap: Duration, deadline: Option<Instant>) -> Result<Duration> {
    let timeout = deadline.map_or(cap, |end| {
        cap.min(end.saturating_duration_since(Instant::now()))
    });
    ensure!(
        !timeout.is_zero(),
        "original private fixture deadline expired"
    );
    Ok(timeout)
}
fn run_docker_until(repo_root: &Path, args: &[&str], deadline: Option<Instant>) -> Result<Output> {
    let mut command = controlled_command("docker");
    command.current_dir(repo_root).args(args);
    let end = Instant::now() + remaining_command_timeout(FIXTURE_DOCKER_TIMEOUT, deadline)?;
    if deadline.is_some() {
        run_managed_command_until(command, end)
    } else {
        run_bounded_command(
            command,
            FIXTURE_DOCKER_TIMEOUT,
            "private fixture Docker operation",
            &[],
        )
    }
}
fn docker_ids_until(
    repo_root: &Path,
    args: &[&str],
    deadline: Option<Instant>,
) -> Result<Vec<String>> {
    let output = run_docker_until(repo_root, args, deadline)?;
    ensure!(
        output.status.success(),
        "private Docker listing failed with {}",
        output.status
    );
    Ok(String::from_utf8(output.stdout)?
        .lines()
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::to_string)
        .collect())
}

fn run_managed_command_until(command: Command, deadline: Instant) -> Result<Output> {
    ensure!(
        Instant::now() < deadline,
        "original private fixture deadline expired"
    );
    let mut request = novarocks_test_support::ManagedCommand::new(command.get_program());
    request.env_clear().args(command.get_args());
    for (key, value) in command.get_envs() {
        match value {
            Some(value) => {
                request.env(key, value);
            }
            None => {
                request.env_remove(key);
            }
        }
    }
    if let Some(directory) = command.get_current_dir() {
        request.current_dir(directory);
    }
    let outcome = novarocks_test_support::capture_command_until(
        request,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
    )?;
    ensure!(
        !outcome.timed_out && outcome.failures.is_empty(),
        "private fixture command failed to settle before its original deadline; diagnostics: {}",
        outcome.diagnostic_root().display()
    );
    let output = outcome.output.clone();
    outcome.release_diagnostics()?;
    Ok(output)
}

fn run_bounded_command(
    mut command: Command,
    timeout: Duration,
    what: &str,
    secrets: &[&str],
) -> Result<Output> {
    let mut stdout = tempfile::tempfile().context("create bounded command stdout capture")?;
    let mut stderr = tempfile::tempfile().context("create bounded command stderr capture")?;
    command
        .stdin(Stdio::null())
        .stdout(Stdio::from(
            stdout.try_clone().context("clone command stdout capture")?,
        ))
        .stderr(Stdio::from(
            stderr.try_clone().context("clone command stderr capture")?,
        ));
    let deadline = Instant::now() + timeout;
    let mut child = command.spawn().with_context(|| format!("start {what}"))?;

    let mut expired = false;
    let status = loop {
        match child
            .try_wait()
            .with_context(|| format!("wait for {what}"))?
        {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                expired = true;
                let _ = child.kill();
                break child.wait().with_context(|| format!("reap {what}"))?;
            }
            None => thread::sleep(FIXTURE_COMMAND_POLL_INTERVAL),
        }
    };

    let stdout_len = stdout
        .metadata()
        .context("stat command stdout capture")?
        .len();
    let stderr_len = stderr
        .metadata()
        .context("stat command stderr capture")?
        .len();
    let output = Output {
        status,
        stdout: read_command_capture(&mut stdout)?,
        stderr: read_command_capture(&mut stderr)?,
    };
    if expired {
        bail!(
            "{what} did not finish within {}s and was killed; diagnostics: {}",
            timeout.as_secs(),
            safe_diagnostics(&output, secrets)
        );
    }
    ensure!(
        stdout_len <= MAX_COMMAND_CAPTURE_BYTES && stderr_len <= MAX_COMMAND_CAPTURE_BYTES,
        "{what} exited with {status} but exceeded the bounded output capture of {MAX_COMMAND_CAPTURE_BYTES} bytes per stream"
    );
    Ok(output)
}

fn read_command_capture(file: &mut fs::File) -> Result<Vec<u8>> {
    file.seek(SeekFrom::Start(0))
        .context("rewind bounded command capture")?;
    let mut bytes = Vec::new();
    file.take(MAX_COMMAND_CAPTURE_BYTES)
        .read_to_end(&mut bytes)
        .context("read bounded command capture")?;
    Ok(bytes)
}

/// One HTTP client for every call this fixture makes against its own
/// containers, with an explicit bound rather than a library default.
///
/// The fixture must never route to these local endpoints through an ambient
/// proxy: a desktop shell that exports `HTTP_PROXY` would otherwise send
/// loopback catalog and STS traffic somewhere that cannot answer it.
fn fixture_http_client() -> Result<reqwest::blocking::Client> {
    reqwest::blocking::Client::builder()
        .timeout(FIXTURE_HTTP_TIMEOUT)
        .no_proxy()
        .build()
        .context("build isolated fixture HTTP client")
}

/// Creates one namespace in the fixture's own REST Catalog, tolerating a
/// namespace that already exists.
fn create_rest_namespace_until(
    catalog_base: &str,
    namespace: &str,
    timeout: Duration,
) -> Result<()> {
    let response = fixture_http_client()?
        .post(format!("{catalog_base}/v1/namespaces"))
        .timeout(timeout)
        .header("content-type", "application/json")
        .body(rest_create_namespace_body(namespace))
        .send()
        .context("send isolated Iceberg REST create-namespace request")?;
    let status = response.status();
    // `CREATE NAMESPACE IF NOT EXISTS` was the previous semantic, and several
    // scenarios provision more than one table into the same namespace.
    if status == reqwest::StatusCode::CONFLICT {
        return Ok(());
    }
    ensure!(
        status.is_success(),
        "isolated Iceberg REST create-namespace returned HTTP {status}: {}",
        rest_failure_body(response)
    );
    Ok(())
}

/// Creates one empty, unpartitioned Iceberg table with a single optional
/// `BIGINT` column.
///
/// An existing table is a failure rather than a no-op: the previous Spark
/// `CREATE TABLE` carried no `IF NOT EXISTS`, and a scenario that provisions
/// the same table twice has lost track of its own fixture.
fn create_rest_empty_table_until(
    catalog_base: &str,
    namespace: &str,
    table: &str,
    timeout: Duration,
) -> Result<()> {
    let response = fixture_http_client()?
        .post(format!("{catalog_base}/v1/namespaces/{namespace}/tables"))
        .timeout(timeout)
        .header("content-type", "application/json")
        .body(rest_create_table_body(table))
        .send()
        .context("send isolated Iceberg REST create-table request")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "isolated Iceberg REST create-table returned HTTP {status}: {}",
        rest_failure_body(response)
    );
    Ok(())
}

fn load_shared_machine(env: &Path) -> Result<serde_json::Value> {
    let manifest: serde_json::Value = serde_json::from_str(&fs::read_to_string(
        env.parent()
            .context("shared publication directory")?
            .join("manifest.json"),
    )?)?;
    ensure!(
        manifest["ready"] == true && manifest["shared_docker"] == true,
        "BLOCKED: shared S3 requires a ready machine publication"
    );
    let snapshot = manifest["runtime"]["machine"].clone();
    ensure!(
        snapshot.is_object() && snapshot["phase"] == "ready",
        "BLOCKED: fixture publication has no machine snapshot"
    );
    Ok(snapshot)
}

fn shared_storage_scope(
    budget: &RunBudget,
    snapshot: &serde_json::Value,
) -> Result<RunStorageScope> {
    budget.validate_machine(snapshot)?;
    RunStorageScope::from_environment(budget.identity(), snapshot)
}

fn shared_env_file(repo: &Path) -> Result<PathBuf> {
    let env = std::env::var_os("NOVA_ENV_REST_ENV_FILE")
        .map(PathBuf::from)
        .unwrap_or_else(|| repo.join("docker/iceberg-rest/runtime/current/env.sh"));
    env.canonicalize()
        .context("BLOCKED: attach the machine fixture before shared S3 scenarios")
}

fn scoped_s3_policy(scope_root: &str) -> Result<String> {
    let root = crate::fixture_run::canonical_s3(scope_root)?;
    let (bucket, prefix) = root
        .strip_prefix("s3://")
        .unwrap()
        .split_once('/')
        .context("S3 policy requires an exact object prefix")?;
    ensure!(
        prefix.contains("/scratch/"),
        "S3 policy requires a scratch run scope"
    );
    Ok(serde_json::json!({"Version":"2012-10-17","Statement":[
        {"Effect":"Allow","Action":["s3:GetBucketLocation"],"Resource":[format!("arn:aws:s3:::{bucket}")]},
        {"Effect":"Allow","Action":["s3:ListBucket"],"Resource":[format!("arn:aws:s3:::{bucket}")],"Condition":{"StringLike":{"s3:prefix":[format!("{prefix}/"),format!("{prefix}/*")]}}},
        {"Effect":"Allow","Action":["s3:GetObject","s3:PutObject","s3:DeleteObject","s3:AbortMultipartUpload","s3:ListMultipartUploadParts"],"Resource":[format!("arn:aws:s3:::{bucket}/{prefix}/*")]}
    ]}).to_string())
}

fn rest_create_namespace_body(namespace: &str) -> String {
    serde_json::json!({ "namespace": [namespace], "properties": {} }).to_string()
}

fn rest_create_table_body(table: &str) -> String {
    serde_json::json!({
        "name": table,
        "schema": {
            "type": "struct",
            "schema-id": 0,
            "fields": [
                { "id": 1, "name": "v", "required": false, "type": "long" }
            ]
        }
    })
    .to_string()
}

/// A bounded, printable rendering of a failed REST response.
///
/// The fixture's REST Catalog answers with its own error model, which carries
/// no credential material; only the response size needs bounding.
fn rest_failure_body(response: reqwest::blocking::Response) -> String {
    match response.text() {
        Ok(body) => truncate_for_diagnostics(body.trim()),
        Err(error) => format!("<unreadable response body: {error}>"),
    }
}

/// Mints a real temporary MinIO credential through its AWS-compatible STS
/// endpoint. This fixture uses a deliberately small SigV4 implementation so
/// the test harness does not need to introduce an AWS SDK only to issue two
/// local credentials.
fn mint_minio_sts_identity_until(
    endpoint: &str,
    user: &IsolatedS3Identity,
    timeout: Duration,
) -> Result<IsolatedStsS3Identity> {
    let endpoint = endpoint
        .parse::<reqwest::Url>()
        .context("parse isolated MinIO STS endpoint")?;
    ensure!(
        endpoint.scheme() == "http" || endpoint.scheme() == "https",
        "isolated MinIO STS endpoint must be HTTP(S)"
    );
    ensure!(
        endpoint.path() == "/" && endpoint.query().is_none(),
        "isolated MinIO STS endpoint must not include a path or query"
    );
    let host = endpoint
        .host_str()
        .context("isolated MinIO STS endpoint has no host")?;
    let canonical_host = endpoint
        .port()
        .map(|port| format!("{host}:{port}"))
        .unwrap_or_else(|| host.to_owned());
    let timestamp = aws_amz_timestamp()?;
    let date = &timestamp[..8];
    let body = format!(
        "Action=AssumeRole&Version=2011-06-15&DurationSeconds={MINIO_STS_DURATION_SECONDS}&RoleArn=arn%3Aaws%3Aiam%3A%3A123456789012%3Arole%2Fcca1-vended&RoleSessionName=cca1-vended"
    );
    let payload_hash = sha256_hex(body.as_bytes());
    let canonical_headers = format!(
        "content-type:application/x-www-form-urlencoded\nhost:{canonical_host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{timestamp}\n"
    );
    let signed_headers = "content-type;host;x-amz-content-sha256;x-amz-date";
    let canonical_request =
        format!("POST\n/\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
    let scope = format!("{date}/us-east-1/sts/aws4_request");
    let string_to_sign = format!(
        "AWS4-HMAC-SHA256\n{timestamp}\n{scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    );
    let signing_key = aws_v4_signing_key(&user.secret_access_key, date, "us-east-1", "sts");
    let signature = hex_encode(&hmac_sha256(&signing_key, string_to_sign.as_bytes()));
    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
        user.access_key_id
    );

    let response = fixture_http_client()?
        .post(endpoint)
        .timeout(timeout)
        .header("content-type", "application/x-www-form-urlencoded")
        .header("host", canonical_host)
        .header("x-amz-content-sha256", payload_hash)
        .header("x-amz-date", timestamp)
        .header("authorization", authorization)
        .body(body)
        .send()
        .context("send isolated MinIO STS AssumeRole request")?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "isolated MinIO STS AssumeRole returned HTTP {status}"
    );
    let xml = response
        .text()
        .context("read isolated MinIO STS AssumeRole response")?;
    let expiration = sts_xml_value(&xml, "Expiration")?;
    let not_after_unix_ms = OffsetDateTime::parse(&expiration, &Rfc3339)
        .context("parse isolated MinIO STS credential expiration")?
        .unix_timestamp_nanos()
        .checked_div(1_000_000)
        .and_then(|milliseconds| u64::try_from(milliseconds).ok())
        .context("isolated MinIO STS credential expiration is before the Unix epoch")?;
    Ok(IsolatedStsS3Identity {
        access_key_id: sts_xml_value(&xml, "AccessKeyId")?,
        secret_access_key: sts_xml_value(&xml, "SecretAccessKey")?,
        session_token: sts_xml_value(&xml, "SessionToken")?,
        not_after_unix_ms,
    })
}

fn aws_amz_timestamp() -> Result<String> {
    let now = OffsetDateTime::now_utc();
    Ok(format!(
        "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
        now.year(),
        u8::from(now.month()),
        now.day(),
        now.hour(),
        now.minute(),
        now.second()
    ))
}

fn aws_v4_signing_key(secret: &str, date: &str, region: &str, service: &str) -> [u8; 32] {
    let mut initial = b"AWS4".to_vec();
    initial.extend_from_slice(secret.as_bytes());
    let date_key = hmac_sha256(&initial, date.as_bytes());
    let region_key = hmac_sha256(&date_key, region.as_bytes());
    let service_key = hmac_sha256(&region_key, service.as_bytes());
    hmac_sha256(&service_key, b"aws4_request")
}

fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts arbitrary key sizes");
    mac.update(message);
    mac.finalize().into_bytes().into()
}

fn sha256_hex(value: &[u8]) -> String {
    hex_encode(&Sha256::digest(value))
}

fn hex_encode(value: &[u8]) -> String {
    value.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sts_xml_value(xml: &str, element: &str) -> Result<String> {
    let open = format!("<{element}>");
    let close = format!("</{element}>");
    let (_, after_open) = xml
        .split_once(&open)
        .with_context(|| format!("isolated MinIO STS response has no {element}"))?;
    let (value, _) = after_open
        .split_once(&close)
        .with_context(|| format!("isolated MinIO STS response has no closing {element}"))?;
    ensure!(
        !value.is_empty(),
        "isolated MinIO STS response has an empty {element}"
    );
    Ok(value.to_owned())
}

#[derive(Deserialize)]
struct Manifest {
    env_id: String,
    runtime: ManifestRuntime,
    #[serde(default)]
    storage_owner: Option<serde_json::Value>,
    workspace_root: String,
    shared_docker: bool,
    compose_project: String,
    compose_file: String,
    compose_env: String,
    runtime_dir: String,
    minio: ManifestMinio,
    iceberg_rest: ManifestIcebergRest,
    iceberg_rest_mv: ManifestIcebergRest,
}

#[derive(Deserialize)]
struct ManifestRuntime {
    #[serde(default)]
    machine: Option<serde_json::Value>,
    profile: String,
    control_uri: Option<String>,
    publication_dir: String,
    entry_root: String,
}

fn runtime_entry_from_manifest(repo_root: &Path, manifest: &Manifest) -> Result<RuntimeEntry> {
    ensure!(
        manifest.env_id.starts_with(FIXTURE_ENTRY_PREFIX)
            && Path::new(&manifest.env_id).components().count() == 1,
        "isolated fixture manifest has an unexpected entry identity"
    );
    let expected = repo_root
        .join("docker/iceberg-rest/runtime")
        .join(&manifest.env_id);
    ensure!(
        Path::new(&manifest.runtime.entry_root) == expected
            && Path::new(&manifest.runtime_dir) == expected,
        "isolated fixture manifest entry root differs from its worktree identity"
    );
    let directory = expected
        .canonicalize()
        .context("resolve isolated runtime entry")?;
    ensure!(
        directory == expected,
        "isolated fixture entry root must not redirect outside its owner"
    );
    let configuration_directory = Path::new(&manifest.runtime.publication_dir)
        .canonicalize()
        .context("resolve isolated fixture publication")?;
    ensure!(
        configuration_directory.is_dir() && configuration_directory.starts_with(&directory),
        "isolated fixture publication is outside its stable entry"
    );
    Ok(RuntimeEntry {
        id: manifest.env_id.clone(),
        directory,
        configuration_directory,
    })
}

fn read_manifest(manifest_path: &Path) -> Result<Manifest> {
    let contents = fs::read_to_string(manifest_path).with_context(|| {
        format!(
            "read generated fixture manifest {}",
            manifest_path.display()
        )
    })?;
    serde_json::from_str(&contents).with_context(|| {
        format!(
            "decode generated fixture manifest {}",
            manifest_path.display()
        )
    })
}

#[derive(Deserialize)]
struct ManifestMinio {
    #[serde(default)]
    volume: Option<String>,
    endpoint: String,
    access_key_id: String,
    secret_access_key: String,
}

#[derive(Deserialize)]
struct ManifestIcebergRest {
    uri: String,
    warehouse: String,
}

fn repository_root() -> Result<PathBuf> {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .ancestors()
        .nth(2)
        .context("resolve repository root from cluster-harness manifest directory")?
        .canonicalize()
        .context("canonicalize repository root")
}

fn ensure_absolute_directory(path: &Path) -> Result<PathBuf> {
    fs::create_dir_all(path)
        .with_context(|| format!("create scenario runtime root {}", path.display()))?;
    path.canonicalize()
        .with_context(|| format!("canonicalize scenario runtime root {}", path.display()))
}

fn unique_fixture_id() -> String {
    let sequence = NEXT_FIXTURE_ID.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{FIXTURE_PREFIX}-{}-{nanos}-{sequence}", std::process::id())
}

fn fixture_credentials(fixture_id: &str) -> (String, String) {
    (
        access_key("cca", fixture_id),
        format!("cca1-root-secret-{fixture_id}"),
    )
}

fn access_key(prefix: &str, value: &str) -> String {
    debug_assert!(prefix.len() <= 4);
    let mut hash = 0xcbf29ce484222325_u64;
    for byte in value.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    format!("{prefix}{hash:016x}")
}

fn secret_key(prefix: &str, value: &str) -> String {
    format!("s{}", access_key(prefix, value))
}

/// Bounds one namespace or table name to a lower-case identifier.
///
/// The name now lands in a REST Catalog URL path rather than in SQL text, so
/// this keeps a fixture name from having to be escaped, percent-encoded, or
/// reinterpreted as another path segment.
fn validate_catalog_identifier(kind: &str, value: &str) -> Result<()> {
    let mut characters = value.bytes();
    let Some(first) = characters.next() else {
        bail!("isolated fixture {kind} must not be empty");
    };
    if !(first.is_ascii_lowercase() || first == b'_')
        || !characters.all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == b'_'
        })
    {
        bail!("isolated fixture {kind} must be a lower-case identifier, got {value:?}");
    }
    Ok(())
}

fn write_config(
    config_file: &Path,
    compose_project: &str,
    access_key_id: &str,
    secret_access_key: &str,
) -> Result<()> {
    let contents = format!(
        "# Generated by the isolated Iceberg REST fixture.\nNOVA_ENV_SHARED_DOCKER=false\nNOVA_ENV_COMPOSE_PROJECT={}\nMINIO_ROOT_USER={}\nMINIO_ROOT_PASSWORD={}\n",
        shell_literal(compose_project),
        shell_literal(access_key_id),
        shell_literal(secret_access_key),
    );
    fs::write(config_file, contents)
        .with_context(|| format!("write isolated fixture config {}", config_file.display()))
}

fn shell_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\\"'\\\"'"))
}

pub(crate) fn controlled_environment_values(
    source: impl IntoIterator<Item = (OsString, OsString)>,
) -> Vec<(OsString, OsString)> {
    // Keep this transport/tooling allowlist aligned with fixture_runtime.py.
    // Generated endpoints, credentials and Compose overrides are never inputs.
    const PRESERVED: &[&str] = &[
        "PATH",
        "HOME",
        "TMPDIR",
        "LANG",
        "LC_ALL",
        "SSL_CERT_FILE",
        "DOCKER_CONTEXT",
        "DOCKER_HOST",
        "DOCKER_TLS_VERIFY",
        "DOCKER_CERT_PATH",
        "DOCKER_CONFIG",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "XDG_STATE_HOME",
        "NOVA_FIXTURE_STORE",
    ];
    source
        .into_iter()
        .filter(|(key, _)| key.to_str().is_some_and(|key| PRESERVED.contains(&key)))
        .collect()
}

fn apply_controlled_environment(
    command: &mut Command,
    source: impl IntoIterator<Item = (OsString, OsString)>,
) {
    command
        .env_clear()
        .envs(controlled_environment_values(source));
}

fn controlled_command(program: impl AsRef<OsStr>) -> Command {
    let mut command = Command::new(program);
    apply_controlled_environment(&mut command, std::env::vars_os());
    command
}

fn fixture_command(
    script_path: &Path,
    repo_root: &Path,
    workspace_root: &Path,
    config_file: &Path,
    compose_project: &str,
    args: &[&str],
) -> Command {
    let mut command = controlled_command(script_path);
    command
        .current_dir(repo_root)
        .args(args)
        .env("NOVAROCKS_WORKSPACE_ROOT", workspace_root)
        .env("NOVA_ENV_CONFIG_FILE", config_file)
        .env("NOVA_ENV_SHARED_DOCKER", "false")
        .env("NOVA_ENV_COMPOSE_PROJECT", compose_project)
        // `runtime/current` is the worktree's documented environment entrypoint
        // and belongs to whoever created that worktree.  This fixture is
        // throwaway, so it must neither repoint the link on the way up nor
        // remove it on the way down.
        .env("NOVA_ENV_UPDATE_CURRENT", "false")
        // The fixture creates this exact non-shared project and no other.
        // `down.sh --docker --purge` requires both pieces of this proof before
        // it will remove the project's MinIO volume.
        .env("NOVA_ENV_ALLOW_VOLUME_DELETE", "true")
        .env("NOVA_ENV_EXPECTED_COMPOSE_PROJECT", compose_project)
        .env(
            "NOVA_ENV_EXPECTED_MINIO_VOLUME",
            format!("{compose_project}_minio-data"),
        );
    command
}

fn safe_diagnostics(output: &Output, secrets: &[&str]) -> String {
    let mut text = String::from_utf8_lossy(&output.stderr).into_owned();
    if !output.stdout.is_empty() {
        if !text.is_empty() {
            text.push(' ');
        }
        text.push_str(&String::from_utf8_lossy(&output.stdout));
    }
    let mut text = text.replace('\n', " ");
    for secret in secrets.iter().copied().filter(|secret| !secret.is_empty()) {
        text = text.replace(secret, "<redacted>");
    }
    truncate_for_diagnostics(&text)
}

/// Bounds one diagnostic string without splitting a character.
///
/// Child output is lossily decoded before it reaches here, so the byte at the
/// cap can land inside a multi-byte character; slicing there would panic while
/// reporting some other failure.
fn truncate_for_diagnostics(text: &str) -> String {
    if text.len() <= MAX_DIAGNOSTIC_BYTES {
        return text.to_string();
    }
    let mut end = MAX_DIAGNOSTIC_BYTES;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}...<truncated>", &text[..end])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::process::ExitStatusExt;

    #[test]
    fn controlled_environment_preserves_transport_and_private_supply_only() {
        let source = [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", "/tmp/fixture-home"),
            ("DOCKER_CONTEXT", "test-daemon"),
            ("DOCKER_HOST", "unix:///tmp/fixture.sock"),
            ("XDG_CACHE_HOME", "/tmp/fixture-cache"),
            ("NOVA_FIXTURE_STORE", "/tmp/private-bom"),
            ("XDG_STATE_HOME", "/tmp/fixture-state"),
            ("NOVA_ENV_REST_PORT", "8181"),
            ("NOVA_ENV_UNKNOWN_FUTURE_OVERRIDE", "foreign"),
            ("NOVAROCKS_WORKSPACE_ROOT", "/foreign/worktree"),
            ("COMPOSE_PROJECT_NAME", "nr-iceberg-rest"),
            ("ICEBERG_REST_IMAGE", "foreign-image"),
            ("AWS_S3_SECRET_ACCESS_KEY", "foreign-secret"),
        ];
        let mut command = Command::new("/usr/bin/env");
        apply_controlled_environment(
            &mut command,
            source
                .into_iter()
                .map(|(key, value)| (key.into(), value.into())),
        );
        let output = run_bounded_command(command, FIXTURE_PROBE_TIMEOUT, "environment probe", &[])
            .expect("read controlled environment");
        assert!(output.status.success());
        let actual = String::from_utf8(output.stdout).unwrap();
        for expected in [
            "DOCKER_CONTEXT=test-daemon",
            "DOCKER_HOST=unix:///tmp/fixture.sock",
            "XDG_CACHE_HOME=/tmp/fixture-cache",
            "NOVA_FIXTURE_STORE=/tmp/private-bom",
            "XDG_STATE_HOME=/tmp/fixture-state",
        ] {
            assert!(actual.lines().any(|line| line == expected), "{actual}");
        }
        for forbidden in [
            "NOVA_ENV_",
            "NOVAROCKS_WORKSPACE_ROOT",
            "COMPOSE_",
            "ICEBERG_REST_IMAGE",
            "AWS_",
        ] {
            assert!(!actual.contains(forbidden), "{actual}");
        }
    }

    #[test]
    fn publication_profile_is_an_initial_creation_request() {
        let mut command = fixture_command(
            Path::new("/repo/docker/iceberg-rest/up.sh"),
            Path::new("/repo"),
            Path::new("/tmp/isolated-rest-test"),
            Path::new("/tmp/isolated-rest-test/config.env"),
            "nr-isolated-rest-test",
            &[],
        );
        FixtureProfile::PublicationHook {
            image: "novarocks/hook:exact-test-inputs".into(),
            control_port: 38182,
        }
        .apply(&mut command);
        assert_eq!(
            command.get_args().collect::<Vec<_>>(),
            vec![
                OsStr::new("--profile"),
                OsStr::new("publication-hook"),
                OsStr::new("--hook-image"),
                OsStr::new("novarocks/hook:exact-test-inputs"),
            ]
        );
        assert_eq!(
            command
                .get_envs()
                .find(|(key, _)| *key == "NOVA_ENV_PUBLICATION_HOOK_CONTROL_PORT")
                .and_then(|(_, value)| value),
            Some(OsStr::new("38182"))
        );
        assert!(
            !command
                .get_envs()
                .any(|(key, _)| key == "NOVA_ENV_REST_PORT")
        );
    }

    fn manifest_fixture() -> (
        tempfile::TempDir,
        IsolatedIcebergRestFixture,
        serde_json::Value,
    ) {
        let temp = tempfile::tempdir().expect("create manifest test root");
        let repo_root = temp.path().canonicalize().unwrap();
        let env_id = "isolated-rest-1-test";
        let entry = repo_root.join("docker/iceberg-rest/runtime").join(env_id);
        fs::create_dir_all(&entry).unwrap();
        for file in ["compose.yml", "compose.env", "env.sh"] {
            fs::write(entry.join(file), "fixture test\n").unwrap();
        }
        let mut model = fixture_template_paths(&repo_root);
        model.push(repo_root.join("docker/iceberg-rest/spark/Dockerfile"));
        for file in model {
            fs::create_dir_all(file.parent().unwrap()).unwrap();
            fs::write(file, "fixture model\n").unwrap();
        }
        let scenario_root = repo_root.join("scenario");
        let workspace_root = scenario_root.join(env_id);
        fs::create_dir_all(&workspace_root).unwrap();
        let project = format!("nr-{env_id}");
        let manifest = serde_json::json!({
            "env_id": env_id,
            "workspace_root": workspace_root,
            "shared_docker": false,
            "compose_project": project,
            "compose_file": entry.join("compose.yml"),
            "compose_env": entry.join("compose.env"),
            "runtime_dir": entry,
            "runtime": {
                "profile": "stock", "control_uri": null,
                "template_model_sha256": fixture_template_model_hash(&repo_root).unwrap(),
                "publication_dir": entry, "entry_root": entry,
            },
            "minio": {"endpoint":"http://127.0.0.1:38000", "access_key_id":"test-key", "secret_access_key":"test-secret"},
            "iceberg_rest": {"uri":"http://127.0.0.1:38001", "warehouse":"s3://warehouse/test/rest"},
            "iceberg_rest_mv": {"uri":"http://127.0.0.1:38002", "warehouse":"s3://warehouse/test/rest-mv"},
        });
        let fixture = IsolatedIcebergRestFixture {
            registration: register(&scenario_root, "isolated-iceberg-rest", env_id, &project)
                .expect("register manifest test fixture"),
            repo_root,
            scenario_root,
            config_file: workspace_root.join("isolated-compose.env"),
            workspace_root,
            compose_project: project,
            runtime_entry: None,
            endpoints: IsolatedIcebergRestEndpoints {
                rest_uri: String::new(),
                rest_warehouse: String::new(),
                rest_mv_uri: String::new(),
                rest_mv_warehouse: String::new(),
                minio_endpoint: String::new(),
                compose_project: String::new(),
            },
            minio_root_identity: IsolatedS3Identity {
                access_key_id: "test-key".into(),
                secret_access_key: "test-secret".into(),
            },
            vended_s3_identities: None,
            publication_control_uri: None,
            profile: FixtureProfile::Stock,
            // These tests own files only. Drop must never contact Docker.
            active: false,
            fixture_budget: None,
            private_budget: None,
            shared_iam: Mutex::new(Vec::new()),
            shared_machine: None,
            run_storage: None,
        };
        (temp, fixture, manifest)
    }

    #[test]
    fn rest_storage_binding_snapshots_the_actual_owner_without_credentials() {
        let (_root, mut fixture, _) = manifest_fixture();
        fixture.endpoints.rest_uri = "http://127.0.0.1:38001".into();
        fixture.endpoints.rest_mv_uri = "http://127.0.0.1:38002".into();
        let private = fixture.rest_storage_binding();
        assert_eq!(private.owner(), RestObjectStoreOwner::PrivateObjectStore);
        assert_eq!(
            private.rest_uris(),
            ["http://127.0.0.1:38001", "http://127.0.0.1:38002"]
        );
        let debug = format!("{private:?}");
        assert!(!debug.contains(&fixture.minio_root_identity.access_key_id));
        assert!(!debug.contains(&fixture.minio_root_identity.secret_access_key));
        fixture.shared_machine = Some(serde_json::json!({}));
        fixture.endpoints.rest_uri = "http://127.0.0.1:48001".into();
        let shared = fixture.rest_storage_binding();
        assert_eq!(shared.owner(), RestObjectStoreOwner::MachineScratch);
        assert_eq!(shared.rest_uris()[0], "http://127.0.0.1:48001");
        assert_eq!(private.owner(), RestObjectStoreOwner::PrivateObjectStore);
        assert_eq!(private.rest_uris()[0], "http://127.0.0.1:38001");
    }

    #[cfg(unix)]
    #[test]
    fn private_fixture_rejects_expired_original_work_clock_before_creating_resources() {
        use crate::fixture_run::{FixturePolicy, RunBudget, ScratchIdentity};
        let original = RunBudget::admit(
            FixturePolicy::default(),
            ScratchIdentity::create("s3://novarocks/private-budget").unwrap(),
            600,
            None,
        )
        .unwrap();
        let budget = original.clone().with_work_deadline_limit(Instant::now());
        let root = tempfile::tempdir().unwrap();
        assert!(
            IsolatedIcebergRestFixture::start_private_with_budget(root.path(), &budget, false)
                .is_err()
        );
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 0);
        assert_eq!(budget.to_json().unwrap(), original.to_json().unwrap());
    }
    #[test]
    fn shared_owned_iam_cleanup_waits_for_confirmed_private_exit() {
        use crate::fixture_run::{FixturePolicy, RunBudget, ScratchIdentity};
        use std::os::unix::fs::PermissionsExt;
        for private_succeeds in [false, true] {
            let (_temp, mut fixture, _) = manifest_fixture();
            let budget = RunBudget::admit(
                FixturePolicy::default(),
                ScratchIdentity::create("s3://novarocks/order-test").unwrap(),
                600,
                None,
            )
            .unwrap();
            let before = crate::resource_registration::list(&fixture.scenario_root).unwrap();
            let user = budget.identity().iam_name("rot").unwrap();
            let policy = budget.identity().resource_name("rot").unwrap();
            let registration =
                register(&fixture.scenario_root, "shared-minio-user", &user, &policy).unwrap();
            fixture
                .shared_iam
                .lock()
                .unwrap()
                .push((user, policy, registration));
            fixture.fixture_budget = Some(budget);
            let vectors: serde_json::Value = serde_json::from_str(include_str!(
                "../../../docker/iceberg-rest/tests/run_storage_scope_vectors.json"
            ))
            .unwrap();
            let mut snapshot = vectors["record"].clone();
            snapshot["control_root"] = serde_json::json!("/unused");
            fixture.run_storage = Some(
                RunStorageScope::from_record(
                    fixture.fixture_budget.as_ref().unwrap().identity(),
                    &snapshot,
                )
                .unwrap(),
            );
            fixture.shared_machine = Some(snapshot);
            let script_root = fixture.repo_root.join("docker/iceberg-rest");
            let down = script_root.join("down.sh");
            fs::write(
                &down,
                if private_succeeds {
                    "#!/bin/sh\nexit 0\n"
                } else {
                    "#!/bin/sh\nexit 17\n"
                },
            )
            .unwrap();
            fs::set_permissions(&down, fs::Permissions::from_mode(0o700)).unwrap();
            let marker = fixture.scenario_root.join("shared-cleanup-called");
            fs::write(
                script_root.join("machine_mc.py"),
                format!(
                    "import json,os,sys\nfrom pathlib import Path\nassert '--cleanup-users' in sys.argv and '--cleanup' in sys.argv\nassert '--cleanup-run' not in sys.argv\nrequest=json.loads(Path(sys.argv[sys.argv.index('--script-file')+1]).read_text())\nassert request['storage']==json.loads(os.environ['NOVA_FIXTURE_RUN_STORAGE'])\nassert request['identity']==json.loads(os.environ['NOVA_FIXTURE_RUN_CONTEXT'])['identity']\nPath({:?}).write_text(json.dumps(request))\n",
                    marker.to_str().unwrap()
                ),
            )
            .unwrap();
            fixture.active = true;
            let result = fixture.shutdown();
            assert_eq!(result.is_ok(), private_succeeds);
            assert_eq!(marker.exists(), private_succeeds);
            if private_succeeds {
                let request: serde_json::Value =
                    serde_json::from_slice(&fs::read(&marker).unwrap()).unwrap();
                assert_eq!(
                    request["storage"],
                    serde_json::to_value(fixture.run_storage.as_ref().unwrap()).unwrap()
                );
                let budget = fixture.fixture_budget.as_ref().unwrap();
                assert_eq!(
                    request["users"],
                    serde_json::json!([{
                        "user": budget.identity().iam_name("rot").unwrap(),
                        "policy": budget.identity().resource_name("rot").unwrap()
                    }])
                );
            }
            let observed = crate::resource_registration::collect(
                &fixture.scenario_root,
                &before,
                std::process::id(),
            )
            .unwrap();
            assert_eq!(observed.len(), 1);
            assert_eq!(
                observed[0].state,
                if private_succeeds {
                    crate::resource_registration::ObservedResourceState::Released
                } else {
                    crate::resource_registration::ObservedResourceState::Unsettled
                }
            );
        }
    }

    fn shared_model_budget(inherited: bool) -> RunBudget {
        use crate::fixture_run::{FixturePolicy, ScratchIdentity};
        let original = RunBudget::admit(
            FixturePolicy::default(),
            ScratchIdentity::create("s3://novarocks/shared-owner-test").unwrap(),
            600,
            None,
        )
        .unwrap();
        if inherited {
            RunBudget::admit(
                FixturePolicy::default(),
                original.identity().clone(),
                600,
                Some(original.context().clone()),
            )
            .unwrap()
        } else {
            original
        }
    }

    fn install_shared_model(
        fixture: &mut IsolatedIcebergRestFixture,
        budget: RunBudget,
        private_succeeds: bool,
        mc_script: &str,
    ) {
        use std::os::unix::fs::PermissionsExt;
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docker/iceberg-rest/tests/run_storage_scope_vectors.json"
        ))
        .unwrap();
        let mut snapshot = vectors["record"].clone();
        snapshot["control_root"] = serde_json::json!("/unused");
        fixture.run_storage =
            Some(RunStorageScope::from_record(budget.identity(), &snapshot).unwrap());
        fixture.shared_machine = Some(snapshot);
        fixture.fixture_budget = Some(budget);
        let scripts = fixture.repo_root.join("docker/iceberg-rest");
        let down = scripts.join("down.sh");
        fs::write(
            &down,
            if private_succeeds {
                "#!/bin/sh\nexit 0\n"
            } else {
                "#!/bin/sh\nexit 17\n"
            },
        )
        .unwrap();
        fs::set_permissions(&down, fs::Permissions::from_mode(0o700)).unwrap();
        fs::write(scripts.join("machine_mc.py"), mc_script).unwrap();
    }

    #[test]
    fn two_fixtures_borrow_the_same_fresh_run_without_root_cleanup() {
        let budget = shared_model_budget(false);
        let (_first_temp, mut first, _) = manifest_fixture();
        let (_second_temp, mut second, _) = manifest_fixture();
        for fixture in [&mut first, &mut second] {
            install_shared_model(
                fixture,
                budget.clone(),
                true,
                "raise AssertionError('borrowed run without owned IAM must not dispatch cleanup')\n",
            );
            fixture.active = true;
        }
        first.shutdown().unwrap();
        assert!(second.active);
        second.shutdown().unwrap();
        for fixture in [&first, &second] {
            assert!(
                crate::resource_registration::list(&fixture.scenario_root)
                    .unwrap()
                    .iter()
                    .all(|record| {
                        let record: serde_json::Value =
                            serde_json::from_slice(&fs::read(record).unwrap()).unwrap();
                        record["owner"] != "shared-minio-prefix"
                    })
            );
        }
    }

    #[test]
    fn borrowed_run_cleanup_releases_only_owned_iam_after_private_exit() {
        for inherited in [false, true] {
            for private_succeeds in [false, true] {
                for owns_user in [false, true] {
                    let (_temp, mut fixture, _) = manifest_fixture();
                    let budget = shared_model_budget(inherited);
                    let parent_user = budget.identity().iam_name("init").unwrap();
                    let own_user = budget.identity().iam_name("rot").unwrap();
                    let own_policy = budget.identity().resource_name("rot").unwrap();
                    let marker = fixture.scenario_root.join("owned-iam-cleanup-called");
                    let script = format!(
                        "import json,os,sys\nfrom pathlib import Path\nassert '--cleanup-users' in sys.argv and '--cleanup' in sys.argv\nassert '--cleanup-run' not in sys.argv\nrequest=json.loads(Path(sys.argv[sys.argv.index('--script-file')+1]).read_text())\nassert request['users']==[{{'user':{:?},'policy':{:?}}}]\nassert all(pair['user']!={:?} for pair in request['users'])\nassert request['storage']==json.loads(os.environ['NOVA_FIXTURE_RUN_STORAGE'])\nPath({:?}).write_text(json.dumps(request))\n",
                        own_user,
                        own_policy,
                        parent_user,
                        marker.to_str().unwrap()
                    );
                    install_shared_model(&mut fixture, budget, private_succeeds, &script);
                    let before =
                        crate::resource_registration::list(&fixture.scenario_root).unwrap();
                    if owns_user {
                        let registration = register(
                            &fixture.scenario_root,
                            "shared-minio-user",
                            &own_user,
                            &own_policy,
                        )
                        .unwrap();
                        fixture.shared_iam.lock().unwrap().push((
                            own_user,
                            own_policy,
                            registration,
                        ));
                    }
                    fixture.active = true;
                    let result = fixture.shutdown();
                    assert_eq!(result.is_ok(), private_succeeds);
                    assert_eq!(marker.exists(), private_succeeds && owns_user);
                    let observed = crate::resource_registration::collect(
                        &fixture.scenario_root,
                        &before,
                        std::process::id(),
                    )
                    .unwrap();
                    assert_eq!(observed.len(), usize::from(owns_user));
                    if owns_user {
                        assert_eq!(
                            observed[0].state,
                            if private_succeeds {
                                crate::resource_registration::ObservedResourceState::Released
                            } else {
                                crate::resource_registration::ObservedResourceState::Unsettled
                            }
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn existing_parent_iam_refusal_precedes_fixture_registration_and_provisioning() {
        let (_temp, mut fixture, _) = manifest_fixture();
        let marker = fixture.scenario_root.join("parent-iam-preflight");
        let script = format!(
            "import json,sys\nfrom pathlib import Path\nassert '--check-users-absent' in sys.argv\nassert '--cleanup-run' not in sys.argv and '--cleanup' not in sys.argv\nrequest=json.loads(Path(sys.argv[sys.argv.index('--script-file')+1]).read_text())\nPath({:?}).write_text(json.dumps(request))\nsys.exit(29)\n",
            marker.to_str().unwrap()
        );
        install_shared_model(&mut fixture, shared_model_budget(true), true, &script);
        let before = crate::resource_registration::list(&fixture.scenario_root).unwrap();
        assert!(fixture.new_builtin_user_identity("ccai").is_err());
        assert!(marker.is_file());
        assert!(fixture.shared_iam.lock().unwrap().is_empty());
        assert_eq!(
            crate::resource_registration::list(&fixture.scenario_root).unwrap(),
            before
        );
    }

    #[test]
    fn manifest_requires_both_rest_catalog_endpoint_pairs() {
        let (_temp, fixture, value) = manifest_fixture();
        let manifest_path = Path::new(value["runtime_dir"].as_str().unwrap()).join("manifest.json");
        fs::write(&manifest_path, serde_json::to_vec(&value).unwrap()).unwrap();
        let (endpoints, identity) = fixture.read_endpoints().expect("complete endpoint facts");
        assert_eq!(endpoints.rest_uri, "http://127.0.0.1:38001");
        assert_eq!(endpoints.rest_warehouse, "s3://warehouse/test/rest");
        assert_eq!(endpoints.rest_mv_uri, "http://127.0.0.1:38002");
        assert_eq!(endpoints.rest_mv_warehouse, "s3://warehouse/test/rest-mv");
        assert_eq!(identity.access_key_id, "test-key");
        for catalog in ["iceberg_rest", "iceberg_rest_mv"] {
            let mut missing = value.clone();
            missing.as_object_mut().unwrap().remove(catalog);
            assert!(serde_json::from_value::<Manifest>(missing).is_err());
            for field in ["uri", "warehouse"] {
                let mut blank = value.clone();
                blank[catalog][field] = serde_json::json!(" ");
                fs::write(&manifest_path, serde_json::to_vec(&blank).unwrap()).unwrap();
                let error = fixture.read_endpoints().unwrap_err();
                assert!(error.to_string().contains("endpoint facts"), "{error}");
            }
        }
    }

    #[test]
    fn shared_private_manifest_requires_original_storage_owner_endpoint_and_child_roots() {
        let (_temp, mut fixture, mut value) = manifest_fixture();
        let vectors: serde_json::Value = serde_json::from_str(include_str!(
            "../../../docker/iceberg-rest/tests/run_storage_scope_vectors.json"
        ))
        .unwrap();
        let mut snapshot = vectors["record"].clone();
        snapshot["ports"]["minio"] = serde_json::json!(38000);
        let budget = RunBudget::admit(
            crate::fixture_run::FixturePolicy::default(),
            crate::fixture_run::ScratchIdentity::create("s3://novarocks/private-fixture").unwrap(),
            600,
            None,
        )
        .unwrap();
        fixture.run_storage =
            Some(RunStorageScope::from_record(budget.identity(), &snapshot).unwrap());
        value["runtime"]["machine"] = snapshot.clone();
        value["storage_owner"] =
            serde_json::json!({"daemon_id":"daemon-test","minio_volume":"minio-test"});
        value["minio"]["volume"] = serde_json::json!("minio-test");
        value["minio"]["endpoint"] = serde_json::json!("http://127.0.0.1:38000");
        for (catalog, suffix) in [("iceberg_rest", "rest"), ("iceberg_rest_mv", "rest-mv")] {
            value[catalog]["warehouse"] =
                serde_json::json!(format!("{}/{suffix}", budget.identity().scope_root));
        }
        fixture.fixture_budget = Some(budget);
        fixture.shared_machine = Some(snapshot);
        let manifest_path = Path::new(value["runtime_dir"].as_str().unwrap()).join("manifest.json");
        fs::write(&manifest_path, serde_json::to_vec(&value).unwrap()).unwrap();
        fixture
            .read_endpoints()
            .expect("exact shared owner and private children");
        for change in [
            "owner",
            "volume",
            "endpoint",
            "machine",
            "warehouse",
            "lookalike",
        ] {
            let mut changed = value.clone();
            match change {
                "owner" => changed["storage_owner"]["daemon_id"] = serde_json::json!("other"),
                "volume" => changed["minio"]["volume"] = serde_json::json!("other"),
                "endpoint" => {
                    changed["minio"]["endpoint"] = serde_json::json!("http://127.0.0.1:38009")
                }
                "machine" => {
                    changed["runtime"]["machine"]["generation"] = serde_json::json!("other")
                }
                "warehouse" => {
                    changed["iceberg_rest"]["warehouse"] =
                        serde_json::json!("s3://warehouse/service")
                }
                _ => {
                    changed["iceberg_rest_mv"]["warehouse"] = serde_json::json!(format!(
                        "{}lookalike/rest",
                        fixture
                            .fixture_budget
                            .as_ref()
                            .unwrap()
                            .identity()
                            .scope_root
                    ))
                }
            }
            fs::write(&manifest_path, serde_json::to_vec(&changed).unwrap()).unwrap();
            assert!(fixture.read_endpoints().is_err(), "{change}");
        }
    }

    #[test]
    fn manifest_requires_owned_generated_compose_without_current_recipe_matching() {
        let (_temp, fixture, mut value) = manifest_fixture();
        let manifest: Manifest = serde_json::from_value(value.clone()).unwrap();
        fixture
            .assert_isolated_manifest(&manifest)
            .expect("generated compose is owned");
        let old_compose = fixture.repo_root.join("docker/iceberg-rest/compose.yml");
        fs::write(&old_compose, "old model\n").unwrap();
        value["compose_file"] = serde_json::to_value(old_compose).unwrap();
        let manifest: Manifest = serde_json::from_value(value.clone()).unwrap();
        assert!(fixture.assert_isolated_manifest(&manifest).is_err());
        value["compose_file"] = serde_json::to_value(
            Path::new(value["runtime_dir"].as_str().unwrap()).join("compose.yml"),
        )
        .unwrap();
        value["runtime"]["template_model_sha256"] = serde_json::json!("older-recipe");
        let manifest: Manifest = serde_json::from_value(value).unwrap();
        fixture
            .assert_isolated_manifest(&manifest)
            .expect("saved owner does not require current recipe equality");
    }

    #[test]
    fn publication_directory_does_not_replace_the_stable_entry_identity() {
        let (_temp, mut fixture, mut value) = manifest_fixture();
        let entry = PathBuf::from(value["runtime_dir"].as_str().unwrap());
        let publication = entry.join("publications/pub-random-id");
        fs::create_dir_all(&publication).unwrap();
        value["runtime"]["publication_dir"] = serde_json::to_value(&publication).unwrap();
        fs::write(
            publication.join("manifest.json"),
            serde_json::to_vec(&value).unwrap(),
        )
        .unwrap();
        std::os::unix::fs::symlink(
            "publications/pub-random-id/manifest.json",
            entry.join("manifest.json"),
        )
        .unwrap();
        assert_eq!(
            fixture.find_manifest().unwrap(),
            publication.join("manifest.json")
        );
        fixture.record_runtime_entry();
        let recorded = fixture.runtime_entry.as_ref().expect("record stable entry");
        assert_eq!(recorded.id, "isolated-rest-1-test");
        assert_eq!(recorded.directory, entry);
        assert_eq!(recorded.configuration_directory, publication);
        assert!(
            fixture
                .assert_isolated_manifest(
                    &read_manifest(&fixture.find_manifest().unwrap()).unwrap()
                )
                .is_ok()
        );
    }

    #[test]
    fn manifest_profile_and_control_uri_must_match_creation() {
        let (_temp, mut fixture, mut value) = manifest_fixture();
        fixture.profile = FixtureProfile::PublicationHook {
            image: "hook:test".into(),
            control_port: 38182,
        };
        let stock: Manifest = serde_json::from_value(value.clone()).unwrap();
        assert!(fixture.assert_isolated_manifest(&stock).is_err());
        value["runtime"]["profile"] = serde_json::json!("publication-hook");
        value["runtime"]["control_uri"] = serde_json::json!("http://127.0.0.1:38182");
        let hook: Manifest = serde_json::from_value(value.clone()).unwrap();
        fixture.assert_isolated_manifest(&hook).unwrap();
        value["runtime"]["control_uri"] = serde_json::json!("http://127.0.0.1:38183");
        let wrong: Manifest = serde_json::from_value(value).unwrap();
        assert!(fixture.assert_isolated_manifest(&wrong).is_err());
    }

    #[test]
    fn isolated_command_forces_unique_non_shared_environment() {
        let root = PathBuf::from("/tmp/cca1-scenario/cca1-vended-rest-1-2-3");
        let config = root.join("isolated-compose.env");
        let command = fixture_command(
            Path::new("/repo/docker/iceberg-rest/up.sh"),
            Path::new("/repo"),
            &root,
            &config,
            "nr-cca1-vended-rest-1-2-3",
            &[],
        );
        let environments = command
            .get_envs()
            .map(|(key, value)| {
                (
                    key.to_string_lossy().into_owned(),
                    value.map(|value| value.to_string_lossy().into_owned()),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            environments.get("NOVA_ENV_SHARED_DOCKER"),
            Some(&Some("false".to_string()))
        );
        assert_eq!(
            environments.get("NOVA_ENV_COMPOSE_PROJECT"),
            Some(&Some("nr-cca1-vended-rest-1-2-3".to_string()))
        );
        assert_eq!(
            environments.get("NOVAROCKS_WORKSPACE_ROOT"),
            Some(&Some(root.to_string_lossy().into_owned()))
        );
        assert_eq!(
            environments.get("NOVA_ENV_CONFIG_FILE"),
            Some(&Some(config.to_string_lossy().into_owned()))
        );
        assert_eq!(
            environments.get("NOVA_ENV_ALLOW_VOLUME_DELETE"),
            Some(&Some("true".to_string()))
        );
        assert_eq!(
            environments.get("NOVA_ENV_EXPECTED_COMPOSE_PROJECT"),
            Some(&Some("nr-cca1-vended-rest-1-2-3".to_string()))
        );
        assert_eq!(
            environments.get("NOVA_ENV_EXPECTED_MINIO_VOLUME"),
            Some(&Some("nr-cca1-vended-rest-1-2-3_minio-data".to_string()))
        );
    }

    #[test]
    fn generated_config_has_no_shared_docker_fallback() {
        let config = std::env::temp_dir().join(format!("{FIXTURE_PREFIX}-config-test"));
        let _ = fs::remove_dir_all(&config);
        fs::create_dir_all(&config).expect("create fixture config test directory");
        let config_file = config.join("isolated-compose.env");
        write_config(&config_file, "nr-cca1-vended-rest-test", "key", "secret")
            .expect("write config");
        let contents = fs::read_to_string(&config_file).expect("read config");
        assert!(contents.contains("NOVA_ENV_SHARED_DOCKER=false"));
        assert!(contents.contains("NOVA_ENV_COMPOSE_PROJECT='nr-cca1-vended-rest-test'"));
        assert!(!contents.contains("shared.env"));
        fs::remove_dir_all(config).expect("remove fixture config test directory");
    }

    #[test]
    fn generated_access_keys_fit_minio_s3_limits_and_debug_is_redacted() {
        let initial = IsolatedS3Identity {
            access_key_id: access_key("ccai", "fixture"),
            secret_access_key: "do-not-print-this".to_string(),
        };
        assert_eq!(initial.access_key_id.len(), 20);
        assert!(!format!("{initial:?}").contains("do-not-print-this"));
    }

    #[test]
    fn diagnostics_redact_fixture_secrets() {
        let output = Output {
            status: std::process::ExitStatus::from_raw(1),
            stdout: b"first-secret".to_vec(),
            stderr: b"second-secret".to_vec(),
        };
        let diagnostics = safe_diagnostics(&output, &["first-secret", "second-secret"]);
        assert!(!diagnostics.contains("first-secret"));
        assert!(!diagnostics.contains("second-secret"));
        assert!(diagnostics.contains("<redacted>"));
    }

    #[test]
    fn fixture_table_identifiers_are_strictly_bounded() {
        validate_catalog_identifier("namespace", "vended_rest_db").expect("valid namespace");
        validate_catalog_identifier("table", "vended_rest_data").expect("valid table");
        assert!(validate_catalog_identifier("table", "vended-rest").is_err());
        assert!(validate_catalog_identifier("table", "vended_rest; DROP TABLE t").is_err());
        assert!(validate_catalog_identifier("table", "1vended").is_err());
        // The name reaches a URL path now, so anything that could open a new
        // path segment or a query has to be refused before it is formatted in.
        assert!(validate_catalog_identifier("table", "vended/../other").is_err());
        assert!(validate_catalog_identifier("table", "vended?purgeRequested=true").is_err());
    }

    #[test]
    fn provisioning_requests_are_exactly_the_iceberg_rest_create_payloads() {
        let namespace: serde_json::Value =
            serde_json::from_str(&rest_create_namespace_body("vended_refresh_db"))
                .expect("namespace body is JSON");
        assert_eq!(
            namespace,
            serde_json::json!({ "namespace": ["vended_refresh_db"], "properties": {} })
        );

        let table: serde_json::Value =
            serde_json::from_str(&rest_create_table_body("vended_refresh_data"))
                .expect("table body is JSON");
        // One optional BIGINT column and no partition spec: exactly the table
        // the Spark `CREATE TABLE ... (v BIGINT) USING iceberg` used to make.
        assert_eq!(
            table,
            serde_json::json!({
                "name": "vended_refresh_data",
                "schema": {
                    "type": "struct",
                    "schema-id": 0,
                    "fields": [
                        { "id": 1, "name": "v", "required": false, "type": "long" }
                    ]
                }
            })
        );
    }

    #[test]
    fn a_bounded_command_returns_the_output_of_a_command_that_finishes() {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "printf out; printf err >&2; exit 3"]);
        let output = run_bounded_command(command, Duration::from_secs(30), "probe", &[])
            .expect("a finished command is not a timeout");
        assert_eq!(output.status.code(), Some(3));
        assert_eq!(output.stdout, b"out");
        assert_eq!(output.stderr, b"err");
    }

    #[test]
    fn a_bounded_command_kills_a_child_that_outlives_its_deadline() {
        let started = Instant::now();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "sleep 600"]);
        let error = run_bounded_command(command, Duration::from_millis(200), "probe", &[])
            .expect_err("a command that outlives its deadline must fail");
        assert!(
            format!("{error:#}").contains("did not finish within"),
            "unexpected error: {error:#}"
        );
        // The point of the bound is that the wait returns; a `wait_with_output`
        // here would still be blocked ten minutes from now.
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    #[test]
    fn a_bounded_command_expires_even_while_its_child_is_still_writing() {
        // The child writes more than a pipe buffer before it sleeps. Capture
        // must not block its exit or wait for inherited handles after timeout.
        let started = Instant::now();
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "yes novarocks | head -c 4000000; sleep 600"]);
        let error = run_bounded_command(command, Duration::from_millis(500), "probe", &[])
            .expect_err("a command that outlives its deadline must fail");
        assert!(
            format!("{error:#}").contains("did not finish within"),
            "unexpected error: {error:#}"
        );
        assert!(started.elapsed() < Duration::from_secs(30));
    }

    #[test]
    fn a_bounded_command_timeout_redacts_fixture_secrets() {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "echo leaked-fixture-secret; sleep 600"]);
        let error = run_bounded_command(
            command,
            Duration::from_millis(200),
            "probe",
            &["leaked-fixture-secret"],
        )
        .expect_err("a command that outlives its deadline must fail");
        let rendered = format!("{error:#}");
        assert!(!rendered.contains("leaked-fixture-secret"));
        assert!(rendered.contains("<redacted>"));
    }

    #[test]
    fn diagnostics_are_bounded_without_splitting_a_character() {
        let long = "\u{4e2d}".repeat(MAX_DIAGNOSTIC_BYTES);
        let truncated = truncate_for_diagnostics(&long);
        assert!(truncated.ends_with("...<truncated>"));
        assert!(truncated.len() <= MAX_DIAGNOSTIC_BYTES + "...<truncated>".len());
        assert!(truncate_for_diagnostics("short").eq("short"));
    }

    #[test]
    fn a_new_fixture_is_created_under_the_current_prefix_and_the_old_one_is_still_reclaimable() {
        let id = unique_fixture_id();
        assert!(id.starts_with(FIXTURE_ENTRY_PREFIX), "{id}");
        assert!(is_fixture_entry(&id), "{id}");
        assert!(is_fixture_project(&format!("nr-{id}")), "{id}");

        // Nothing is created under the legacy spelling any more, but a project
        // or entry an older build left behind still has to be reclaimable --
        // otherwise it has no owner left to remove it.
        assert!(is_fixture_project("nr-cca1-vended-rest-11940-1-1"));
        assert!(is_fixture_entry("cca1-vended-rest-11940-1-1"));
        for project in [
            "nr-iceberg-rest",
            "nr-iceberg-hive",
            "nr-fx-a1b2c3-cat-0123456789ab",
        ] {
            assert!(!is_fixture_project(project));
        }
        assert!(!is_fixture_entry("novarocks-5e0a3e29"));
    }

    #[test]
    fn fixture_owner_pid_is_read_from_both_project_and_entry_names() {
        // The compose project keeps the full fixture id.
        assert_eq!(
            fixture_owner_pid("nr-cca1-vended-rest-11940-1788320173510947000-1"),
            Some(11940)
        );
        // The generated runtime entry truncates the id to a slug plus a path
        // hash, so the process id must still be read from the shortened form.
        assert_eq!(
            fixture_owner_pid("cca1-vended-rest-11940-1-264f2c9f"),
            Some(11940)
        );
    }

    #[test]
    fn fixture_owner_pid_refuses_names_this_fixture_does_not_own() {
        // An unparsable owner makes the sweep treat the project as live, so a
        // foreign project must never yield a process id.
        assert_eq!(fixture_owner_pid("nr-iceberg-rest"), None);
        assert_eq!(fixture_owner_pid("nr-tst10-ce44a1d2c2"), None);
        assert_eq!(fixture_owner_pid("cca1-vended-rest-notapid-1"), None);
    }

    #[test]
    fn an_unparsable_owner_is_treated_as_alive_so_the_sweep_leaves_it_alone() {
        assert!(fixture_owner_is_alive("nr-iceberg-rest"));
        // Process id 1 always exists, standing in for a concurrent runner.
        assert!(fixture_owner_is_alive("nr-cca1-vended-rest-1-1-1"));
    }

    #[test]
    fn reclaim_refuses_shared_versioned_and_hive_projects_before_docker_access() {
        let repo_root = repository_root().expect("repository root");
        for project in [
            "nr-iceberg-rest",
            "nr-iceberg-hive",
            "nr-fx-a1b2c3-cat-0123456789ab",
        ] {
            let error = reclaim_fixture(&repo_root, project, None)
                .expect_err("a foreign project must never be reclaimable");
            assert!(format!("{error:#}").contains("refusing to reclaim"));
        }
    }

    #[test]
    fn removing_a_runtime_entry_refuses_paths_this_fixture_does_not_own() {
        let repo_root = repository_root().expect("repository root");
        let runtime_base = repo_root.join("docker/iceberg-rest/runtime");
        let error = remove_runtime_entry(&repo_root, &runtime_base.join("some-worktree-entry"))
            .expect_err("a worktree entry must never be reclaimable");
        assert!(
            format!("{error:#}").contains("refusing to remove unexpected runtime entry"),
            "unexpected error: {error:#}"
        );
        let error = remove_runtime_entry(&repo_root, Path::new("/tmp/cca1-vended-rest-1-2-3"))
            .expect_err("an entry outside the runtime base must never be reclaimable");
        assert!(
            format!("{error:#}").contains("refusing to remove runtime entry outside"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn removing_a_missing_runtime_entry_succeeds_so_teardown_can_repeat() {
        let repo_root = repository_root().expect("repository root");
        let missing = repo_root
            .join("docker/iceberg-rest/runtime")
            .join("cca1-vended-rest-0-0-0");
        remove_runtime_entry(&repo_root, &missing).expect("removing a missing entry is a no-op");
    }

    #[test]
    fn provider_runtime_identity_serialization_is_safe_and_exact() {
        let identity = IsolatedIcebergRestRuntimeIdentity {
            schema_version: 1,
            images: BTreeMap::from([(
                "rest".to_string(),
                IsolatedIcebergRestImageIdentity {
                    image_id: format!("sha256:{}", "a".repeat(64)),
                    image_reference: "apache/iceberg-rest-fixture:1.10.1".to_string(),
                },
            )]),
            compose_sha256: "b".repeat(64),
            scripts_sha256: "c".repeat(64),
            model_sha256: "d".repeat(64),
            rest_version: Some("1.10.1".to_string()),
            minio_version: None,
        };
        let value = serde_json::to_value(identity).expect("serialize runtime identity");
        let keys = value
            .as_object()
            .expect("runtime identity object")
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        assert_eq!(
            keys,
            BTreeSet::from([
                "compose_sha256",
                "images",
                "minio_version",
                "model_sha256",
                "rest_version",
                "schema_version",
                "scripts_sha256",
            ])
        );
        let text = value.to_string();
        for forbidden in ["endpoint", "port", "project", "secret", "warehouse"] {
            assert!(!text.to_ascii_lowercase().contains(forbidden));
        }
    }

    #[test]
    fn provider_model_hash_covers_both_templates_and_spark_definition() {
        let root = tempfile::tempdir().expect("create model test root");
        let mut paths = fixture_template_paths(root.path());
        paths.push(root.path().join("docker/iceberg-rest/spark/Dockerfile"));
        for path in &paths {
            fs::create_dir_all(path.parent().unwrap()).expect("create model directory");
            fs::write(path, "original").expect("write model input");
        }
        let forward = fixture_template_model_hash(root.path()).expect("hash model");
        let mut reversed = paths.clone();
        reversed.reverse();
        assert_eq!(forward, hash_named_files(root.path(), &reversed).unwrap());
        for path in &paths {
            fs::write(path, "changed").expect("change model input");
            assert_ne!(forward, fixture_template_model_hash(root.path()).unwrap());
            fs::write(path, "original").expect("restore model input");
        }
        assert_eq!(forward.len(), 64);
    }

    #[test]
    fn shared_policy_authorizes_only_exact_run_descendants() {
        let root = "s3://novarocks/worktree/scratch/nr_scratch_1792540800000_0123456789abcdef0123456789abcdef";
        let policy: serde_json::Value =
            serde_json::from_str(&scoped_s3_policy(root).unwrap()).unwrap();
        let statements = policy["Statement"].as_array().unwrap();
        assert_eq!(statements.len(), 3);
        assert_eq!(
            statements[1]["Condition"]["StringLike"]["s3:prefix"],
            serde_json::json!([
                "worktree/scratch/nr_scratch_1792540800000_0123456789abcdef0123456789abcdef/",
                "worktree/scratch/nr_scratch_1792540800000_0123456789abcdef0123456789abcdef/*"
            ])
        );
        assert_eq!(
            statements[2]["Resource"],
            serde_json::json!([
                "arn:aws:s3:::novarocks/worktree/scratch/nr_scratch_1792540800000_0123456789abcdef0123456789abcdef/*"
            ])
        );
        assert!(scoped_s3_policy("s3://novarocks/benchmarks").is_err());
    }

    #[test]
    fn publication_object_oracle_restricts_bucket_and_observes_exact_head_status() {
        use std::io::{Read, Write};
        let (_temp, mut fixture, _) = manifest_fixture();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        fixture.endpoints.minio_endpoint = format!("http://{}", listener.local_addr().unwrap());
        fixture.endpoints.rest_warehouse = "s3://owned/warehouse".into();
        assert!(
            fixture
                .object_exists("s3://unowned/metadata/list.avro")
                .is_err()
        );
        let server = thread::spawn(move || {
            for (path, status) in [
                ("present.avro", "200 OK"),
                ("missing.avro", "404 Not Found"),
            ] {
                let (mut socket, _) = listener.accept().unwrap();
                socket
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .unwrap();
                let mut bytes = [0; 4096];
                let count = socket.read(&mut bytes).unwrap();
                let request = String::from_utf8_lossy(&bytes[..count]);
                assert!(request.starts_with(&format!("HEAD /owned/warehouse/{path} HTTP/1.1")));
                assert!(
                    request
                        .to_ascii_lowercase()
                        .contains("authorization: aws4-hmac-sha256 credential=test-key/")
                );
                write!(
                    socket,
                    "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
            }
        });
        assert!(
            fixture
                .object_exists("s3://owned/warehouse/present.avro")
                .unwrap()
        );
        assert!(
            !fixture
                .object_exists("s3://owned/warehouse/missing.avro")
                .unwrap()
        );
        server.join().unwrap();
    }
}

#[cfg(test)]
mod cleanup_confirmation_tests {
    use super::*;

    #[test]
    fn unavailable_final_listing_never_confirms_release() {
        for unavailable in 0..3 {
            let mut call = 0;
            let error = confirm_fixture_project_cleanup("nr-isolated-rest-test", |_| {
                let index = call;
                call += 1;
                if index == unavailable {
                    Err(anyhow::anyhow!("Docker enumeration unavailable"))
                } else {
                    Ok(Vec::new())
                }
            })
            .expect_err("failed final listing cannot confirm cleanup");
            assert!(format!("{error:#}").contains("Docker enumeration unavailable"));
        }
    }

    #[test]
    fn each_residual_family_refuses_release_including_networks() {
        for residual in 0..3 {
            let mut call = 0;
            let error = confirm_fixture_project_cleanup("nr-isolated-rest-test", |args| {
                let index = call;
                call += 1;
                assert!(args.contains(&"label=com.docker.compose.project=nr-isolated-rest-test"));
                Ok(if index == residual {
                    vec!["remaining-owned-resource".into()]
                } else {
                    Vec::new()
                })
            })
            .expect_err("a resource survived cleanup");
            assert_eq!(call, 3);
            assert!(format!("{error:#}").contains("remaining-owned-resource"));
        }
        let mut calls = Vec::new();
        confirm_fixture_project_cleanup("nr-isolated-rest-test", |args| {
            calls.push(args[0].to_string());
            Ok(Vec::new())
        })
        .expect("all three empty listings confirm release");
        assert_eq!(calls, ["ps", "network", "volume"]);
    }
}
