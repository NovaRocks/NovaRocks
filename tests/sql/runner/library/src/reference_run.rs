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

//! One single-node reference Trino: bound image, launch or attach, catalogs, exit.
// Design: ADR-0231 (docs/adr/ADR-0231-reference-inputs-declared-once-and-bound-per-run.md)

use crate::case_conditions::CaseRequirements;
use crate::preconfigured_catalogs::CatalogPurpose;
use crate::run_inputs::{self, InputCategory};
use crate::types::ConnectionConfig;
use anyhow::{Context, Result, anyhow, bail, ensure};
use novarocks_cluster_harness::reference_inputs::{
    ReferenceInput, ReferenceInputsConfig, ResolvedReference, TrinoImageRef, resolve_with_config,
};
use novarocks_test_support::{ManagedCommand, capture_command_until};
use novarocks_test_trino_client::{ClientConfig, ClientSession, TrinoClient, TrinoValue};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const PROVISION_IMAGE: &str = "docker/fixture-inputs/provision.sh --consumer image:trino";
const CONFIG_DIRECTORY: &str = "docker/iceberg-rest/reference-trino";
const USER: &str = "novarocks-sql-test";
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Time for the helper to report and settle after its own limit has expired.
const HELPER_GRACE: Duration = Duration::from_secs(60);

/// The catalogs in `reference-trino/catalog`. Their endpoints are those of the
/// NovaRocks catalogs with the same names.
const PROVIDED_CATALOGS: [CatalogPurpose; 7] = [
    CatalogPurpose::Rest,
    CatalogPurpose::RestMv,
    CatalogPurpose::RestStock,
    CatalogPurpose::RestAddFiles,
    CatalogPurpose::Ssb,
    CatalogPurpose::TpcH,
    CatalogPurpose::TpcDs,
];

/// A second run identity of the target's shape. Two distinct identities have
/// equal length, so neither is a prefix of the other and each side's namespace
/// cleanup cannot match a name of the other side.
pub(crate) fn fresh_run_id() -> String {
    format!("nr_sql_{}", uuid::Uuid::now_v7().simple())
}

/// Resolve the declared image to its local immutable ID. This never pulls.
pub(crate) fn resolve_image(
    root: &Path,
    config: &ReferenceInputsConfig,
    input_base: &Path,
) -> Result<TrinoImageRef> {
    let declared = resolve_with_config(
        root,
        &BTreeSet::from([ReferenceInput::TrinoImage]),
        config,
        input_base,
    )?;
    bind_image(declared, |alias| {
        run_inputs::client(root, &["trino", alias], &BTreeMap::new())
    })
}

fn bind_image(
    declared: ResolvedReference,
    lookup: impl FnOnce(&str) -> Result<String>,
) -> Result<TrinoImageRef> {
    let mut image = declared
        .trino_image
        .context("reference inputs declare no Trino image")?;
    let id = lookup(&image.alias).map_err(|error| {
        let missing = error
            .downcast_ref::<InputCategory>()
            .is_some_and(|category| category.0 == "missing_input");
        error.context(if missing {
            format!(
                "reference Trino image {} is not available locally; create it with `{PROVISION_IMAGE}`",
                image.alias
            )
        } else {
            format!("cannot resolve reference Trino image {}", image.alias)
        })
    })?;
    image.image_id = Some(id);
    Ok(image)
}

/// The catalogs one case needs on the reference side.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct CatalogNeeds {
    pub needed: BTreeSet<String>,
    /// Needed names that `reference-trino` does not configure. They concern a
    /// started reference only: a connected one answers for its own catalogs.
    pub unprovided: BTreeSet<String>,
}

pub(crate) fn catalog_needs(requirements: &CaseRequirements) -> CatalogNeeds {
    let conditions = &requirements.conditions;
    let mut needed = requirements
        .catalogs()
        .iter()
        .map(|catalog| catalog.name().to_owned())
        .collect::<BTreeSet<_>>();
    if let Some(dataset) = &conditions.prepared_dataset {
        needed.insert(dataset.dataset.catalog_and_namespace().0.to_owned());
    }
    needed.extend(reference_catalog(conditions.default_catalog.as_deref()).map(str::to_owned));
    let hive = conditions.hive_prepared_input == Some(true);
    if hive {
        needed.extend(crate::hive_input::aliases(conditions.hive_iceberg).map(str::to_owned));
    }
    let unprovided = needed
        .iter()
        .filter(|name| {
            let provided_by_hive = hive
                && crate::hive_input::aliases(conditions.hive_iceberg)
                    .any(|alias| alias == name.as_str());
            !provided_by_hive
                && !requirements
                    .catalogs()
                    .iter()
                    .any(|purpose| purpose.is_mysql() && purpose.name() == name.as_str())
                && !PROVIDED_CATALOGS
                    .iter()
                    .any(|provided| provided.name() == name.as_str())
        })
        .cloned()
        .collect();
    CatalogNeeds { needed, unprovided }
}

/// NovaRocks' built-in catalog has no Trino counterpart; a session naming it
/// selects no catalog on the reference side.
pub(crate) fn reference_catalog(target: Option<&str>) -> Option<&str> {
    target.filter(|name| {
        !name.is_empty() && *name != novarocks_catalog_types::naming::DEFAULT_CATALOG
    })
}

/// What actually answered as the reference, for the run record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub(crate) enum ReferenceIdentity {
    Started {
        image_id: String,
        container_id: String,
        version: String,
    },
    Connected {
        url: String,
        version: String,
    },
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "reference", rename_all = "snake_case")]
pub(crate) enum ReferenceExit {
    /// The exact container was observed absent.
    Removed { container_id: String },
    /// A connected reference belongs to whoever started it.
    NotOwned,
}

#[derive(Debug)]
pub(crate) struct ReferenceRun {
    host: String,
    port: u16,
    identity: ReferenceIdentity,
    container: Option<OwnedContainer>,
}

impl ReferenceRun {
    /// Launch the bound image beside the fixture described by `env_file`.
    pub(crate) fn start(
        root: &Path,
        env_file: Option<&Path>,
        image: &TrinoImageRef,
        mysql: Option<&crate::mysql::Catalogs<'_>>,
        hive: Option<&crate::hive_input::PreparedInput>,
    ) -> Result<Self> {
        Self::start_with(Tools::new(root), root, env_file, image, mysql, hive)
    }

    fn start_with(
        tools: Tools,
        root: &Path,
        env_file: Option<&Path>,
        image: &TrinoImageRef,
        mysql: Option<&crate::mysql::Catalogs<'_>>,
        hive: Option<&crate::hive_input::PreparedInput>,
    ) -> Result<Self> {
        let image_id = image.bound_id()?.to_owned();
        let mut container = tools.launch(root, env_file, &image_id, mysql, hive)?;
        let ready = (|| {
            container.wait_healthy()?;
            let (host, port) = container.published_http()?;
            let version = server_version(&format!("http://{host}:{port}"))?;
            Ok((host, port, version))
        })();
        match ready {
            Ok((host, port, version)) => Ok(Self {
                host,
                port,
                identity: ReferenceIdentity::Started {
                    image_id,
                    container_id: container.id.clone(),
                    version,
                },
                container: Some(container),
            }),
            Err(error) => Err(with_cleanup(error, container.stop())),
        }
    }

    /// Use a server somebody else runs. Its version is recorded, never judged.
    pub(crate) fn connect(url: &str) -> Result<Self> {
        let parsed = reqwest::Url::parse(url)
            .with_context(|| format!("invalid reference URL {url:?}; expected http://host:port"))?;
        let (Some(host), Some(port)) = (parsed.host_str(), parsed.port_or_known_default()) else {
            bail!("reference URL must have the form http://host:port");
        };
        // The URL is recorded, so refuse a credential without echoing it.
        ensure!(
            parsed.scheme() == "http"
                && parsed.path() == "/"
                && parsed.query().is_none()
                && parsed.fragment().is_none()
                && parsed.username().is_empty()
                && parsed.password().is_none(),
            "reference URL must have the form http://host:port"
        );
        let url = format!("http://{host}:{port}");
        let version = server_version(&url)?;
        Ok(Self {
            host: host.to_owned(),
            port,
            identity: ReferenceIdentity::Connected { url, version },
            container: None,
        })
    }

    pub(crate) fn identity(&self) -> &ReferenceIdentity {
        &self.identity
    }

    /// Name every needed catalog the server does not have.
    pub(crate) fn require_catalogs(&self, needed: &BTreeSet<String>) -> Result<()> {
        let client = TrinoClient::new(ClientConfig {
            host: self.host.clone(),
            port: self.port,
            user: USER.into(),
            source: USER.into(),
        })?;
        let result = client
            .execute(
                &mut ClientSession::new("UTC"),
                "SHOW CATALOGS",
                Instant::now() + REQUEST_TIMEOUT,
            )
            .context("list reference catalogs")?;
        let available = result
            .rows
            .iter()
            .map(|row| match row.as_slice() {
                [TrinoValue::Text(name)] => Ok(name.as_str()),
                _ => bail!("SHOW CATALOGS returned a non-text catalog name"),
            })
            .collect::<Result<BTreeSet<_>>>()?;
        let missing = needed
            .iter()
            .map(String::as_str)
            .filter(|name| !available.contains(name))
            .collect::<Vec<_>>();
        ensure!(
            missing.is_empty(),
            "reference Trino lacks required catalogs: {}",
            missing.join(", ")
        );
        Ok(())
    }

    pub(crate) fn require_hive(&self, input: &crate::hive_input::PreparedInput) -> Result<()> {
        let version = match &self.identity {
            ReferenceIdentity::Started { version, .. }
            | ReferenceIdentity::Connected { version, .. } => version,
        };
        ensure!(
            version == "484",
            "Hive reference requires Trino 484, got {version}"
        );
        let client = TrinoClient::new(ClientConfig {
            host: self.host.clone(),
            port: self.port,
            user: USER.into(),
            source: USER.into(),
        })?;
        for alias in crate::hive_input::CATALOGS {
            for (table, root) in input.table_locations(alias) {
                let sql = format!("SHOW CREATE TABLE {alias}.{}.{table}", input.receipt.schema);
                let result = client.execute(
                    &mut ClientSession::new("UTC"),
                    &sql,
                    Instant::now() + REQUEST_TIMEOUT,
                )?;
                ensure!(
                    result.rows.len() == 1,
                    "expected a single Hive table definition for {alias}"
                );
                let [TrinoValue::Text(ddl)] = result.rows[0].as_slice() else {
                    bail!("expected the Hive table definition for {alias}");
                };
                ensure!(
                    ddl.contains(&format!("external_location = '{root}'"))
                        || ddl.contains(&format!("external_location = '{root}/'")),
                    "reference {alias}.{table} does not point to the prepared location"
                );
            }
        }
        input.check_pairs(&client, crate::hive_input::Side::Reference)
    }

    /// The target's logical session on this server. `logical.db` must already
    /// be a namespace of the reference run identity.
    pub(crate) fn client_connection(&self, logical: &ConnectionConfig) -> ConnectionConfig {
        let catalog = reference_catalog(logical.catalog.as_deref()).map(str::to_owned);
        ConnectionConfig {
            time_zone: logical.time_zone.clone(),
            host: self.host.clone(),
            port: self.port.to_string(),
            user: logical.user.clone(),
            // Trino rejects a session schema that has no catalog.
            db: catalog.as_ref().and(logical.db.clone()),
            catalog,
        }
    }

    /// Stop what this run started and observe that exact container gone.
    pub(crate) fn stop(mut self) -> Result<ReferenceExit> {
        let Some(mut container) = self.container.take() else {
            return Ok(ReferenceExit::NotOwned);
        };
        container.stop()?;
        Ok(ReferenceExit::Removed {
            container_id: container.id.clone(),
        })
    }
}

fn with_cleanup(error: anyhow::Error, cleanup: Result<()>) -> anyhow::Error {
    match cleanup {
        Ok(()) => error,
        Err(cleanup) => anyhow!("{error:#}; reference cleanup also failed: {cleanup:#}"),
    }
}

fn server_version(url: &str) -> Result<String> {
    let info: serde_json::Value = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(REQUEST_TIMEOUT)
        .build()?
        .get(format!("{url}/v1/info"))
        .send()
        .and_then(reqwest::blocking::Response::error_for_status)
        .and_then(reqwest::blocking::Response::json)
        .with_context(|| format!("read reference Trino version from {url}"))?;
    info["nodeVersion"]["version"]
        .as_str()
        .map(str::to_owned)
        .with_context(|| format!("{url}/v1/info reports no node version"))
}

/// The external commands and waits of one launch.
#[derive(Debug)]
struct Tools {
    helper: Vec<OsString>,
    docker: Vec<OsString>,
    launch_timeout: Duration,
    health_timeout: Duration,
    health_interval: Duration,
}

impl Tools {
    fn new(root: &Path) -> Self {
        Self {
            helper: vec![
                "python3".into(),
                "-B".into(),
                root.join("docker/iceberg-rest/trino_run.py").into(),
            ],
            docker: vec!["docker".into()],
            launch_timeout: Duration::from_secs(90),
            health_timeout: Duration::from_secs(120),
            health_interval: Duration::from_secs(1),
        }
    }

    fn launch(
        self,
        root: &Path,
        env_file: Option<&Path>,
        image_id: &str,
        mysql: Option<&crate::mysql::Catalogs<'_>>,
        hive: Option<&crate::hive_input::PreparedInput>,
    ) -> Result<OwnedContainer> {
        let directory = tempfile::tempdir().context("prepare reference launch directory")?;
        // Docker writes the ID here before the helper can report it.
        let cidfile = directory.path().join("container.id");
        let name = format!("nr-sql-reference-{}", uuid::Uuid::now_v7().simple());
        let limit = self.launch_timeout.as_secs_f64().to_string();
        let template = root.join(CONFIG_DIRECTORY);
        let mut config = template.clone();
        let mut extra = Vec::<&OsStr>::new();
        if mysql.is_some() || hive.is_some() {
            config = directory.path().join("etc");
            create_config(&template, &config, env_file.is_some(), mysql, hive)?;
        }
        if let Some(catalogs) = mysql {
            extra.extend([OsStr::new("--mysql-network"), OsStr::new(catalogs.network)]);
        }
        let env_file = match (env_file, hive) {
            (None, Some(input)) => {
                extra.push(OsStr::new("--without-rest"));
                Some(
                    input
                        .env_file
                        .as_deref()
                        .context("missing checked Hive environment")?,
                )
            }
            (path, _) => path,
        };
        if let Some(path) = env_file {
            extra.extend([OsStr::new("--env-file"), path.as_os_str()]);
        }
        let launched = run_command(
            &self.helper,
            [
                OsStr::new("start"),
                OsStr::new("--publish-http"),
                OsStr::new("--image"),
                OsStr::new(image_id),
                OsStr::new("--name"),
                OsStr::new(&name),
                OsStr::new("--config-dir"),
                config.as_os_str(),
                OsStr::new("--cidfile"),
                cidfile.as_os_str(),
                OsStr::new("--remaining"),
                OsStr::new(&limit),
            ]
            .into_iter()
            .chain(extra),
            Instant::now() + self.launch_timeout + HELPER_GRACE,
        )
        .with_context(|| format!("start reference Trino container {name}"));
        let id = std::fs::read_to_string(&cidfile)
            .map(|id| id.trim().to_owned())
            .unwrap_or_default();
        if id.is_empty() {
            launched?;
            bail!("reference Trino container {name} started without a container ID");
        }
        let mut container = OwnedContainer {
            id,
            env_file: env_file.map(Path::to_owned),
            _directory: directory,
            tools: self,
            settled: false,
        };
        match launched {
            Ok(_) => Ok(container),
            Err(error) => Err(with_cleanup(error, container.stop())),
        }
    }
}

/// A created container. Leaving scope stops it unless `stop` already ran.
#[derive(Debug)]
struct OwnedContainer {
    id: String,
    env_file: Option<PathBuf>,
    _directory: tempfile::TempDir,
    tools: Tools,
    settled: bool,
}

impl OwnedContainer {
    fn inspect(&self, format: &str, deadline: Instant) -> Result<String> {
        run_command(
            &self.tools.docker,
            ["container", "inspect", "--format", format, &self.id],
            deadline,
        )
    }

    fn wait_healthy(&self) -> Result<()> {
        let deadline = Instant::now() + self.tools.health_timeout;
        loop {
            let status = self
                .inspect("{{.State.Health.Status}}", deadline)
                .with_context(|| {
                    format!(
                        "reference container {} did not become healthy within {:?}",
                        self.id, self.tools.health_timeout
                    )
                })?;
            if status == "healthy" {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "reference container {} did not become healthy within {:?}; last status is {status}",
                self.id,
                self.tools.health_timeout
            );
            std::thread::sleep(self.tools.health_interval.min(remaining));
        }
    }

    fn published_http(&self) -> Result<(String, u16)> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Binding {
            host_ip: String,
            host_port: String,
        }
        let published = self.inspect(
            r#"{{json (index .NetworkSettings.Ports "8080/tcp")}}"#,
            Instant::now() + REQUEST_TIMEOUT,
        )?;
        let bindings: Option<Vec<Binding>> = serde_json::from_str(&published)
            .with_context(|| format!("read published reference port from {published:?}"))?;
        match bindings.as_deref() {
            Some([binding]) if binding.host_ip == "127.0.0.1" => Ok((
                binding.host_ip.clone(),
                binding
                    .host_port
                    .parse()
                    .context("invalid published reference port")?,
            )),
            _ => bail!("reference container requires one published loopback port, got {published}"),
        }
    }

    fn stop(&mut self) -> Result<()> {
        self.settled = true;
        let limit = Duration::from_secs(60);
        run_command(
            &self.tools.helper,
            [
                OsStr::new("stop"),
                OsStr::new("--container"),
                OsStr::new(&self.id),
                OsStr::new("--remaining"),
                OsStr::new(&limit.as_secs().to_string()),
            ]
            .into_iter()
            .chain(
                self.env_file
                    .iter()
                    .flat_map(|f| [OsStr::new("--env-file"), f.as_os_str()]),
            ),
            Instant::now() + limit + HELPER_GRACE,
        )
        .map(drop)
        .with_context(|| format!("stop reference container {}", self.id))
    }
}

impl Drop for OwnedContainer {
    fn drop(&mut self) {
        if !self.settled
            && let Err(error) = self.stop()
        {
            eprintln!("{error:#}");
        }
    }
}

fn create_config(
    template: &Path,
    output: &Path,
    rest: bool,
    mysql: Option<&crate::mysql::Catalogs<'_>>,
    hive: Option<&crate::hive_input::PreparedInput>,
) -> Result<()> {
    use std::fs;
    let dir = output.join("catalog");
    fs::create_dir_all(&dir)?;
    for entry in fs::read_dir(template)? {
        let entry = entry?;
        if entry.file_type()?.is_file() {
            fs::copy(entry.path(), output.join(entry.file_name()))?;
        }
    }
    if rest {
        for entry in fs::read_dir(template.join("catalog"))? {
            let entry = entry?;
            fs::copy(entry.path(), dir.join(entry.file_name()))?;
        }
    }
    if let Some(input) = hive {
        input.install(&dir)?;
    }
    let Some(mysql) = mysql else { return Ok(()) };
    for (name, properties) in &mysql.properties {
        fs::write(
            dir.join(format!("{name}.properties")),
            novarocks_cluster_harness::preconfigured_catalog::java_properties(properties),
        )?;
    }
    let jvm = output.join("jvm.config");
    let mut settings = fs::read_to_string(&jvm)?;
    settings.push_str("\n-Duser.timezone=UTC\n");
    fs::write(jvm, settings)?;
    Ok(())
}

/// Run one bounded command and return its trimmed stdout.
fn run_command(
    program: &[OsString],
    arguments: impl IntoIterator<Item = impl AsRef<OsStr>>,
    deadline: Instant,
) -> Result<String> {
    let mut command = ManagedCommand::new(&program[0]);
    command.args(&program[1..]).args(arguments);
    let outcome = capture_command_until(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        deadline,
    )?;
    let stderr = String::from_utf8_lossy(&outcome.output.stderr);
    let stderr = stderr.trim();
    ensure!(
        !outcome.timed_out,
        "command reached its time limit: {stderr}"
    );
    ensure!(
        outcome.failures.is_empty(),
        "command supervision failed: {}; {stderr}",
        outcome.failures.join("; ")
    );
    outcome.release_diagnostics()?;
    ensure!(
        outcome.output.status.success(),
        "command ended with {}: {stderr}",
        outcome.output.status
    );
    Ok(String::from_utf8(outcome.output.stdout)?.trim().to_owned())
}

#[cfg(test)]
mod tests;
