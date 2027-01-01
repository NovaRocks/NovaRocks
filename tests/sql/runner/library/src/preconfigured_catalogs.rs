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

use crate::config::FixtureEndpoints;
use crate::namespace_guard::{Catalog, CatalogFacts};
use crate::session::TrinoCaseSession;
use crate::types::{ConnectionConfig, RunnerConfig, SqlExecutionFailure};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture, launcher_property_value,
    role_directory_digest,
};
use novarocks_cluster_harness::{
    CrossProcessChildEnvironment, CrossProcessConfigOverlay, RoleTarget,
};
use novarocks_test_trino_client::StatementFailure;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const HMS_METASTORE_CATALOG_TYPE: &str = "hive_metastore";

pub(crate) fn hms_fixture_uri(config: &RunnerConfig) -> Result<String> {
    config
        .values
        .get("iceberg_hms_uris")
        .cloned()
        .or_else(|| crate::config::env_optional("NOVAROCKS_ICEBERG_HMS_URI"))
        .context("missing admitted HMS fixture URI")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
pub enum CatalogPurpose {
    #[serde(rename = "paimon")]
    Paimon,
    #[serde(rename = "ice_rest")]
    Rest,
    #[serde(rename = "ice_rest_mv")]
    RestMv,
    #[serde(rename = "ice_rest_stock")]
    RestStock,
    #[serde(rename = "ice_rest_add_files")]
    RestAddFiles,
    #[serde(rename = "ice_rest_large_writer")]
    RestLargeWriter,
    #[serde(rename = "ice_rest_parquet_session")]
    RestParquetSession,
    #[serde(rename = "ice_rest_parquet_output")]
    RestParquetOutput,
    #[serde(rename = "ice_rest_no_warehouse")]
    RestNoWarehouse,
    #[serde(rename = "ice_hms")]
    Hms,
    #[serde(rename = "ice_ssb")]
    Ssb,
    #[serde(rename = "ice_tpch")]
    TpcH,
    #[serde(rename = "ice_tpcds")]
    TpcDs,
    #[serde(rename = "mysql")]
    MySql,
    #[serde(rename = "mysql_ro")]
    MySqlRo,
    #[serde(rename = "mysql_zero")]
    MySqlZero,
    #[serde(rename = "mysql_cached")]
    MySqlCached,
    #[serde(rename = "mysql_names")]
    MySqlNames,
    #[serde(rename = "mysql_limited")]
    MySqlLimited,
}

impl CatalogPurpose {
    pub(crate) fn is_mysql(self) -> bool {
        matches!(
            self,
            Self::MySql
                | Self::MySqlRo
                | Self::MySqlZero
                | Self::MySqlCached
                | Self::MySqlNames
                | Self::MySqlLimited
        )
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Paimon => "paimon",
            Self::Rest => "ice_rest",
            Self::RestMv => "ice_rest_mv",
            Self::RestStock => "ice_rest_stock",
            Self::RestAddFiles => "ice_rest_add_files",
            Self::RestLargeWriter => "ice_rest_large_writer",
            Self::RestParquetSession => "ice_rest_parquet_session",
            Self::RestParquetOutput => "ice_rest_parquet_output",
            Self::RestNoWarehouse => "ice_rest_no_warehouse",
            Self::Hms => crate::hms_case_input::CATALOG,
            Self::Ssb => "ice_ssb",
            Self::TpcH => "ice_tpch",
            Self::TpcDs => "ice_tpcds",
            Self::MySql => "mysql",
            Self::MySqlRo => "mysql_ro",
            Self::MySqlZero => "mysql_zero",
            Self::MySqlCached => "mysql_cached",
            Self::MySqlNames => "mysql_names",
            Self::MySqlLimited => "mysql_limited",
        }
    }

    fn dataset(self) -> Option<crate::suite_manifest::DatasetName> {
        use crate::suite_manifest::DatasetName;
        match self {
            Self::Ssb => Some(DatasetName::Ssb),
            Self::TpcH => Some(DatasetName::TpcH),
            Self::TpcDs => Some(DatasetName::TpcDs),
            _ => None,
        }
    }

    fn special_properties(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::RestAddFiles => &[("iceberg.add-files-procedure.enabled", "true")],
            Self::RestLargeWriter => &[("iceberg.max-partitions-per-writer", "16385")],
            Self::RestParquetSession => &[
                ("parquet.max-read-block-row-count", "128"),
                ("parquet.max-read-block-size", "0B"),
            ],
            Self::RestParquetOutput => &[
                ("parquet.max-read-block-row-count", "512"),
                ("parquet.max-read-block-size", "32MB"),
            ],
            _ => &[],
        }
    }
}

/// Holds the frozen catalog file until the launched FE and fixture have exited.
pub(crate) struct FixtureCatalogs {
    _source_dir: Option<tempfile::TempDir>,
    coordinator: PreparedRoleCatalogDirectory,
    backend: PreparedRoleCatalogDirectory,
    environment: CrossProcessChildEnvironment,
    catalogs: Vec<&'static str>,
    bindings: serde_json::Value,
}

#[derive(Default)]
pub(crate) struct CatalogInputs<'a> {
    pub endpoints: Option<&'a FixtureEndpoints>,
    pub mysql: Option<&'a crate::mysql::Catalogs<'a>>,
    pub hive: Option<&'a crate::hive_input::PreparedInput>,
    pub paimon: Option<&'a Publication>,
}
impl FixtureCatalogs {
    pub fn prepare(
        purposes: BTreeSet<CatalogPurpose>,
        inputs: CatalogInputs<'_>,
        config: &RunnerConfig,
        facts: &CatalogFacts,
        datasets: &BTreeMap<String, crate::dataset_fixture::ReadyDatasetBinding>,
        launch_dir: Option<&Path>,
    ) -> Result<Self> {
        let CatalogInputs {
            endpoints,
            mysql,
            hive,
            paimon,
        } = inputs;
        let field = |key: &str| {
            config
                .values
                .get(key)
                .cloned()
                .with_context(|| format!("missing projected fixture setting {key}"))
        };
        let access = purposes
            .iter()
            .any(|purpose| !purpose.is_mysql() && *purpose != CatalogPurpose::Paimon)
            .then(|| {
                endpoints
                    .context("missing REST fixture")?
                    .role_local_catalog_access()
            })
            .transpose()?;
        let mut entries = Vec::with_capacity(purposes.len());
        let mut bindings = serde_json::Map::new();
        for purpose in &purposes {
            let (kind, warehouse, origin) = match purpose {
                CatalogPurpose::Paimon => {
                    let fixture = paimon.context("missing Paimon publication")?;
                    entries.push(fixture.entry());
                    facts.bind_preconfigured(purpose.name(), Catalog::Other)?;
                    bindings.insert(
                        purpose.name().into(),
                        serde_json::json!({"kind":"paimon","manifest_sha256":fixture.digest}),
                    );
                    continue;
                }
                CatalogPurpose::MySql
                | CatalogPurpose::MySqlRo
                | CatalogPurpose::MySqlZero
                | CatalogPurpose::MySqlCached
                | CatalogPurpose::MySqlNames
                | CatalogPurpose::MySqlLimited => {
                    let name = purpose.name();
                    let properties = mysql
                        .and_then(|c| c.properties.get(name))
                        .context("missing role-local MySQL fixture binding")?
                        .clone();
                    entries.push(RoleCatalogFixture {
                        name: name.into(),
                        properties,
                        extension: None,
                        trino_compatible: true,
                    });
                    facts.bind_preconfigured(name, Catalog::Other)?;
                    bindings.insert(name.into(), serde_json::json!({"kind":"mysql"}));
                    continue;
                }
                CatalogPurpose::Hms => (
                    HMS_METASTORE_CATALOG_TYPE,
                    Some(field("iceberg_hms_warehouse")?),
                    None,
                ),
                CatalogPurpose::Ssb | CatalogPurpose::TpcH | CatalogPurpose::TpcDs => {
                    let dataset = purpose.dataset().expect("READY dataset purpose");
                    ensure!(
                        datasets.contains_key(dataset.as_str()),
                        "fixture catalog {} requires an admitted READY input",
                        purpose.name()
                    );
                    (
                        "rest",
                        Some(field("iceberg_rest_stock_warehouse")?),
                        Some(field("iceberg_rest_stock_uri")?),
                    )
                }
                CatalogPurpose::RestMv => (
                    "rest",
                    Some(field("iceberg_rest_mv_warehouse")?),
                    Some(field("iceberg_rest_mv_uri")?),
                ),
                CatalogPurpose::RestStock => (
                    "rest",
                    Some(field("iceberg_rest_stock_warehouse")?),
                    Some(field("iceberg_rest_stock_uri")?),
                ),
                CatalogPurpose::RestNoWarehouse => {
                    ("rest", None, Some(field("iceberg_rest_stock_uri")?))
                }
                CatalogPurpose::Rest
                | CatalogPurpose::RestAddFiles
                | CatalogPurpose::RestLargeWriter
                | CatalogPurpose::RestParquetSession
                | CatalogPurpose::RestParquetOutput => (
                    "rest",
                    Some(field("iceberg_rest_warehouse")?),
                    Some(field("iceberg_rest_uri")?),
                ),
            };
            let mut properties = BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), kind.into()),
                ("fs.s3.enabled".into(), "true".into()),
            ]);
            let access = access
                .as_ref()
                .expect("a configured catalog uses fixture storage");
            properties.extend(access.properties.clone());
            let mut extension = access.extension.clone();
            let view_storage_table = *purpose == CatalogPurpose::RestMv
                || (*purpose == CatalogPurpose::Rest
                    && endpoints.is_some_and(FixtureEndpoints::primary_rest_supports_mv));
            if view_storage_table {
                extension.insert(
                    "iceberg.rest.view-storage-table.enabled".into(),
                    "true".into(),
                );
            }
            if let Some(warehouse) = &warehouse {
                match kind {
                    "rest" => {
                        properties
                            .insert("iceberg.rest-catalog.warehouse".into(), warehouse.clone());
                    }
                    HMS_METASTORE_CATALOG_TYPE => {
                        extension.insert("hms.warehouse".into(), warehouse.clone());
                    }
                    _ => unreachable!("closed fixture catalog binding"),
                }
            }
            if *purpose == CatalogPurpose::Hms {
                properties.insert("hive.metastore.uri".into(), hms_fixture_uri(config)?);
            }
            properties.extend(
                purpose
                    .special_properties()
                    .iter()
                    .map(|(key, value)| ((*key).into(), (*value).into())),
            );
            let physical = if let Some(origin) = &origin {
                properties.insert("iceberg.rest-catalog.uri".into(), origin.clone());
                if purpose.dataset().is_some() {
                    Catalog::ReadyDataset
                } else {
                    Catalog::Rest(origin.trim_end_matches('/').to_owned())
                }
            } else {
                Catalog::Other
            };
            let name = purpose.name();
            entries.push(RoleCatalogFixture {
                name: name.to_owned(),
                properties,
                extension: (!extension.is_empty()).then_some(extension),
                trino_compatible: true,
            });
            facts.bind_preconfigured(name, physical)?;
            bindings.insert(
                name.into(),
                serde_json::json!({
                    "kind": kind,
                    "warehouse": warehouse,
                    "rest_uri": origin,
                    "view_storage_table": view_storage_table,
                }),
            );
        }
        let mut names = purposes
            .iter()
            .copied()
            .map(CatalogPurpose::name)
            .collect::<Vec<_>>();
        if let Some(input) = hive {
            for name in crate::hive_input::aliases(input.mixed) {
                let (hive, iceberg) = input.pair(name);
                entries.push(RoleCatalogFixture {
                    name: name.into(),
                    properties: input.properties(name, crate::hive_input::Side::Target),
                    extension: (name == iceberg).then(|| {
                        BTreeMap::from([("hms.warehouse".into(), "s3://warehouse".into())])
                    }),
                    trino_compatible: true,
                });
                facts.bind_preconfigured(name, Catalog::Other)?;
                names.push(name);
                bindings.insert(name.into(),serde_json::json!({"kind":if name==iceberg {"iceberg"} else {"hive"},"run_id":input.receipt.run_id,"catalog":input.receipt.catalogs[hive].catalog,"mode":input.mixed}));
            }
        }
        let source_dir = launch_dir.is_none().then(tempfile::tempdir).transpose()?;
        let directory = launch_dir
            .or_else(|| source_dir.as_ref().map(tempfile::TempDir::path))
            .context("fixture catalog directory absent")?;
        let scopes = access.as_ref().map(|access| &access.scope_files);
        let write_role = |role| match scopes {
            Some(scopes) => PreparedRoleCatalogDirectory::prepare_with_scope_files(
                &directory.join(role),
                &entries,
                scopes,
            ),
            None => PreparedRoleCatalogDirectory::prepare(&directory.join(role), &entries),
        };
        let coordinator = write_role("fe-catalogs")?;
        let backend = write_role("be-catalogs")?;
        let mut environment = access.map(|access| access.environment).unwrap_or_default();
        if let Some(input) = hive {
            environment.fe.extend(input.target.clone());
            environment.be.extend(input.target.clone());
        }
        if purposes.contains(&CatalogPurpose::Paimon) {
            let publication = paimon.context("missing Paimon publication")?;
            for child in [&mut environment.fe, &mut environment.be] {
                child.insert("PAIMON_ACCESS".into(), publication.access.clone());
                child.insert("PAIMON_SECRET".into(), publication.secret.clone());
            }
        }
        Ok(Self {
            _source_dir: source_dir,
            coordinator,
            backend,
            environment,
            catalogs: names,
            bindings: bindings.into(),
        })
    }

    pub fn evidence(&self) -> serde_json::Value {
        serde_json::json!({"coordinator_catalog_sha256":self.coordinator.sha256(),"backend_catalog_sha256":self.backend.sha256(),"bindings":self.bindings})
    }

    pub fn launch_inputs(&self) -> (CrossProcessConfigOverlay, CrossProcessChildEnvironment) {
        let mut overlay = CrossProcessConfigOverlay::default();
        self.coordinator
            .apply_to_overlay(&mut overlay, RoleTarget::Fe);
        self.backend
            .apply_to_overlay(&mut overlay, RoleTarget::AllBe);
        (overlay, self.environment.clone())
    }

    pub fn require_serving(&self, conn: &ConnectionConfig, deadline: Instant) -> Result<()> {
        let mut session = TrinoCaseSession::new_with_deadline(conn, Some(deadline))?;
        for name in &self.catalogs {
            loop {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    bail!("fixture catalog {name} did not become ready before the run deadline");
                }
                let sql = format!("USE {name}.information_schema");
                let result = session.execute_query(remaining.as_secs().max(1), &sql, None);
                if result.summary().0 {
                    break;
                }
                if !result.final_failures().iter().any(|failure| {
                    matches!(
                        failure,
                        SqlExecutionFailure::Client(StatementFailure::Trino(error))
                            if error.error_name == "SERVER_STARTING_UP"
                    )
                }) {
                    let (_, _, message) = result.into_summary();
                    bail!("fixture catalog {name} readiness failed: {message}");
                }
                std::thread::sleep(
                    deadline
                        .saturating_duration_since(Instant::now())
                        .min(Duration::from_millis(250)),
                );
            }
        }
        session.finish()
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct PreparedExternalFixture {
    version: u8,
    run_id: String,
    selection_sha256: String,
    roles: Vec<ExternalRoleInput>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ExternalRoleInput {
    role: String,
    worker_index: Option<usize>,
    etc_dir: PathBuf,
    sha256: String,
}

impl ExternalRoleInput {
    fn slot_name(index: Option<usize>) -> String {
        index.map_or_else(
            || "coordinator".to_owned(),
            |index| format!("worker-{index}"),
        )
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExternalFixtureProof {
    version: u8,
    scheme: String,
    prepared: PathBuf,
    host: String,
    port: u16,
    pid: u32,
    node_id: String,
    process_id: String,
    main_http_port: u16,
}

impl ExternalFixtureProof {
    pub fn load(path: &Path) -> Result<Self> {
        let proof: Self = serde_json::from_slice(&std::fs::read(path)?)
            .context("decode external fixture launch proof")?;
        ensure!(
            proof.version == 1,
            "unsupported external fixture launch proof version"
        );
        let id: novarocks_cluster_types::CoordinatorProcessId = proof.process_id.parse()?;
        ensure!(
            id.to_string() == proof.process_id,
            "external fixture launch proof has a noncanonical READY process ID"
        );
        Ok(proof)
    }

    pub(crate) fn prepared_run_id(&self) -> Result<String> {
        let prepared: PreparedExternalFixture =
            serde_json::from_slice(&std::fs::read(&self.prepared)?)?;
        ensure!(
            prepared.version == 6,
            "unsupported external fixture preparation version"
        );
        crate::fixture_context::validate_run_id(&prepared.run_id)?;
        Ok(prepared.run_id)
    }

    pub fn require_prepared(
        &self,
        run_id: &str,
        selection_sha256: &str,
        catalogs: Option<&FixtureCatalogs>,
        backends: usize,
    ) -> Result<()> {
        let prepared: PreparedExternalFixture =
            serde_json::from_slice(&std::fs::read(&self.prepared)?)?;
        ensure!(
            prepared.version == 6
                && prepared.run_id == run_id
                && prepared.selection_sha256 == selection_sha256
                && prepared.roles.len() == backends + 1,
            "external fixture launch proof differs from the selected invocation"
        );
        let root = self
            .prepared
            .parent()
            .context("prepared role parent")?
            .canonicalize()?;
        for (role, index) in prepared
            .roles
            .iter()
            .zip(std::iter::once(None).chain((0..backends).map(Some)))
        {
            let expected_role = if index.is_some() {
                "worker"
            } else {
                "coordinator"
            };
            let expected_directory = root.join("roles").join(ExternalRoleInput::slot_name(index));
            ensure!(
                role.role == expected_role
                    && role.worker_index == index
                    && role.etc_dir == expected_directory
                    && role.etc_dir.canonicalize()? == expected_directory
                    && role.sha256 == role_directory_digest(&role.etc_dir)?,
                "external fixture role directory differs from its prepared invocation"
            );
            if let Some(catalogs) = catalogs {
                let expected = if index.is_some() {
                    &catalogs.backend
                } else {
                    &catalogs.coordinator
                };
                ensure!(
                    PreparedRoleCatalogDirectory::digest(&role.etc_dir)? == expected.sha256(),
                    "external fixture role catalog inputs differ from the selected invocation"
                );
            }
        }
        Ok(())
    }

    pub fn require_serving(&self, conn: &ConnectionConfig, deadline: Instant) -> Result<()> {
        ensure!(
            self.scheme == "http"
                && conn.host == self.host
                && conn.port.parse::<u16>()? == self.port,
            "external fixture target differs from the launcher READY endpoint"
        );
        ensure!(
            self.pid != 0
                && self.main_http_port == self.port
                && self.main_http_port != 0
                && !self.node_id.is_empty(),
            "external fixture omitted its READY process identity"
        );
        let mut session = TrinoCaseSession::new_with_deadline(conn, Some(deadline))?;
        let (ok, query, error) = session
            .execute_query(
                deadline
                    .saturating_duration_since(Instant::now())
                    .as_secs()
                    .max(1),
                "SELECT node_id FROM system.runtime.nodes WHERE coordinator",
                None,
            )
            .into_summary();
        ensure!(ok, "external fixture coordinator probe failed: {error}");
        let query = query.context("external fixture coordinator identity absent")?;
        ensure!(
            query.rows.as_slice() == [vec![self.node_id.clone()]],
            "external fixture SQL installation ID differs from launcher READY"
        );
        session.finish()?;

        let mut cluster = reqwest::Url::parse("http://localhost/novarocks/v1/cluster")?;
        cluster.set_host(Some(&conn.host))?;
        cluster
            .set_port(Some(self.port))
            .map_err(|()| anyhow::anyhow!("invalid external fixture SQL port"))?;
        let remaining = deadline
            .checked_duration_since(Instant::now())
            .filter(|time| !time.is_zero())
            .context("external fixture cluster identity deadline expired")?;
        let response = reqwest::blocking::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .build()?
            .get(cluster)
            .timeout(remaining)
            .header("X-Trino-User", &conn.user)
            .send()
            .context("read cluster identity on the external fixture SQL endpoint")?;
        ensure!(
            response.status() == reqwest::StatusCode::OK,
            "external fixture cluster identity returned HTTP {}",
            response.status()
        );
        let body: serde_json::Value = response
            .json()
            .context("decode external fixture cluster identity")?;
        ensure!(
            body["schema_version"] == 8,
            "unsupported external fixture cluster identity schema"
        );
        let node_id = body["coordinator"]["node_id"]
            .as_str()
            .context("external fixture cluster omitted coordinator node_id")?;
        let process_id = body["coordinator"]["process_id"]
            .as_str()
            .context("external fixture cluster omitted coordinator process_id")?;
        ensure!(
            node_id == self.node_id && process_id == self.process_id,
            "external fixture coordinator differs from the launcher READY identity"
        );
        Ok(())
    }
}

pub(crate) fn prepare_external_fixture(
    directory: &Path,
    fe_etc_dir: &Path,
    be_etc_dirs: &[PathBuf],
    run_id: &str,
    selection_sha256: String,
    catalogs: Option<&FixtureCatalogs>,
    backends: usize,
) -> Result<()> {
    ensure!(
        be_etc_dirs.len() == backends,
        "external fixture requires one directory per backend"
    );
    crate::fixture_context::validate_run_id(run_id)?;
    let directory = std::fs::canonicalize(directory)?;
    let roles_root = directory.join("roles");
    std::fs::create_dir(&roles_root)?;
    let mut roles = Vec::with_capacity(backends + 1);
    for (index, source) in std::iter::once((None, fe_etc_dir)).chain(
        be_etc_dirs
            .iter()
            .enumerate()
            .map(|(i, path)| (Some(i), path.as_path())),
    ) {
        let slot = ExternalRoleInput::slot_name(index);
        let destination = roles_root.join(&slot);
        std::fs::create_dir(&destination)?;
        for (name, required) in [
            ("config.properties", true),
            ("node.properties", false),
            ("novarocks.properties", false),
            ("log.properties", false),
            ("jvm.config", false),
            ("secrets.toml", false),
            ("catalog-store.properties", false),
        ] {
            match std::fs::read(source.join(name)) {
                Ok(contents) => publish_new_file(&destination.join(name), &contents)?,
                Err(error) if !required && error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => {
                    return Err(error).with_context(|| format!("read external {slot} {name}"));
                }
            }
        }
        let catalog_source = catalogs.map_or(source, |catalogs| {
            if index.is_some() {
                catalogs.backend.root()
            } else {
                catalogs.coordinator.root()
            }
        });
        novarocks_cluster_harness::stage_role_catalogs(&destination, catalog_source)?;
        if catalogs.is_some() {
            append_role_property(
                &destination.join("config.properties"),
                "catalog.config-dir",
                "etc/catalog",
            )?;
        }
        let data_dir = directory.join("data").join(&slot);
        std::fs::create_dir_all(&data_dir)?;
        let data_path = launcher_property_value(
            data_dir
                .to_str()
                .context("external data directory is not UTF-8")?,
        );
        let node = destination.join("node.properties");
        let mut stream = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(node)?;
        writeln!(stream, "\nnode.data-dir={data_path}")?;
        roles.push(ExternalRoleInput {
            role: if index.is_some() {
                "worker"
            } else {
                "coordinator"
            }
            .to_owned(),
            worker_index: index,
            sha256: role_directory_digest(&destination)?,
            etc_dir: destination,
        });
    }
    let prepared = PreparedExternalFixture {
        version: 6,
        run_id: run_id.to_owned(),
        selection_sha256,
        roles,
    };
    publish_new_file(
        &directory.join("prepared.json"),
        &serde_json::to_vec(&prepared)?,
    )
}

fn append_role_property(path: &Path, key: &str, value: &str) -> Result<()> {
    let property = novarocks_cluster_harness::preconfigured_catalog::java_properties(
        &BTreeMap::from([(key.to_owned(), value.to_owned())]),
    );
    let mut stream = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(path)?;
    writeln!(stream, "\n{property}")?;
    Ok(())
}

fn publish_new_file(path: &Path, contents: &[u8]) -> Result<()> {
    let mut staged = tempfile::NamedTempFile::new_in(
        path.parent()
            .context("external fixture output directory absent")?,
    )?;
    staged.write_all(contents)?;
    staged.persist_noclobber(path)?;
    Ok(())
}

#[cfg(test)]
mod external_binding_tests {
    use super::*;

    #[test]
    fn external_roles_require_every_slot_and_exact_selection_even_with_equal_digests() {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let run_id = "nr_sql_0123456789abcdef0123456789abcdef";
        let roles = [None, Some(0), Some(1)]
            .into_iter()
            .map(|index| {
                let directory = root.join("roles").join(ExternalRoleInput::slot_name(index));
                std::fs::create_dir_all(&directory).unwrap();
                std::fs::write(
                    directory.join("config.properties"),
                    format!("coordinator={}\n", index.is_none()),
                )
                .unwrap();
                ExternalRoleInput {
                    role: if index.is_some() {
                        "worker"
                    } else {
                        "coordinator"
                    }
                    .to_owned(),
                    worker_index: index,
                    sha256: role_directory_digest(&directory).unwrap(),
                    etc_dir: directory,
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(roles[1].sha256, roles[2].sha256);
        let mut prepared = PreparedExternalFixture {
            version: 6,
            run_id: run_id.to_owned(),
            selection_sha256: "selected-suite".to_owned(),
            roles,
        };
        let proof = ExternalFixtureProof {
            version: 1,
            scheme: "http".to_owned(),
            prepared: root.join("prepared.json"),
            host: "127.0.0.1".to_owned(),
            port: 31000,
            pid: 123,
            node_id: "installation".to_owned(),
            process_id: "01900000-0000-7000-8000-000000000001".to_owned(),
            main_http_port: 31000,
        };
        let save = |prepared: &PreparedExternalFixture| {
            std::fs::write(&proof.prepared, serde_json::to_vec(prepared).unwrap()).unwrap();
        };
        save(&prepared);
        assert_eq!(proof.prepared_run_id().unwrap(), run_id);
        assert!(
            proof
                .require_prepared(run_id, "selected-suite", None, 2)
                .is_ok()
        );
        assert!(
            proof
                .require_prepared(run_id, "different-suite", None, 2)
                .is_err()
        );
        prepared.roles.pop().unwrap();
        save(&prepared);
        assert!(
            proof
                .require_prepared(run_id, "selected-suite", None, 2)
                .is_err()
        );
    }
}

#[cfg(test)]
mod tests;

// Keep credentials out of evidence and bind the exact verified publication
// once. Each role resolves only the environment of its launched child.
pub(crate) struct Publication {
    pub(crate) digest: String,
    warehouse: String,
    endpoint: String,
    region: String,
    access: String,
    secret: String,
}

impl Publication {
    pub(crate) fn load(root: &Path) -> Result<Self> {
        use crate::config::env_optional;
        let path = PathBuf::from(
            env_optional("NOVAROCKS_PAIMON_FIXTURE_MANIFEST").context("missing Paimon manifest")?,
        );
        ensure!(
            path.file_name().and_then(|n| n.to_str()) == Some("manifest.json"),
            "expected Paimon manifest.json"
        );
        let dir = path
            .parent()
            .context("missing Paimon publication directory")?;
        let raw = std::fs::read(&path)?;
        let digest = crate::results_record::digest(&raw);
        let ok = std::process::Command::new("python3")
            .arg("-B")
            .arg(root.join("docker/paimon-read/fixture.py"))
            .arg("verify")
            .arg("--output-dir")
            .arg(dir)
            .output()?
            .status
            .success();
        ensure!(
            ok && std::fs::read_to_string(dir.join("READY"))?.trim() == format!("sha256:{digest}"),
            "invalid or changed Paimon publication"
        );
        let v: serde_json::Value = serde_json::from_slice(&raw)?;
        let catalog = &v["catalog"];
        ensure!(
            v["fixture_kind"] == "novarocks-paimon-read-v1"
                && v["publication_version"] == 2
                && v["last_stage"] == "schema"
                && v["secret_scan"] == "passed"
                && catalog["type"] == "filesystem",
            "expected Paimon v2 schema publication"
        );
        let roles = &catalog["credential_bindings"];
        let fe = &roles["object_store_metadata"];
        let be = &roles["object_store_data"];
        ensure!(
            fe["consumer_role"] == "frontend"
                && be["consumer_role"] == "backend"
                && ["name", "generation"]
                    .iter()
                    .all(|&k| fe[k].as_str().is_some_and(|v| !v.is_empty()) && fe[k] == be[k]),
            "invalid Paimon role binding"
        );
        let endpoint = env_optional("AWS_S3_ENDPOINT").context("missing Paimon S3 endpoint")?;
        ensure!(
            catalog["endpoint"] == endpoint,
            "Paimon endpoint differs from selected storage"
        );
        Ok(Self {
            digest,
            warehouse: v["warehouse_uri"]
                .as_str()
                .context("missing warehouse")?
                .into(),
            endpoint,
            region: catalog["region"].as_str().context("missing region")?.into(),
            access: env_optional("AWS_S3_ACCESS_KEY_ID").context("missing Paimon access key")?,
            secret: env_optional("AWS_S3_SECRET_ACCESS_KEY")
                .context("missing Paimon secret key")?,
        })
    }

    fn entry(&self) -> RoleCatalogFixture {
        RoleCatalogFixture {
            name: "paimon".into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "paimon".into()),
                ("paimon.catalog.type".into(), "filesystem".into()),
                ("warehouse".into(), self.warehouse.clone()),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), self.endpoint.clone()),
                ("s3.region".into(), self.region.clone()),
                ("s3.path-style-access".into(), "true".into()),
                ("s3.aws-access-key".into(), "${ENV:PAIMON_ACCESS}".into()),
                ("s3.aws-secret-key".into(), "${ENV:PAIMON_SECRET}".into()),
            ]),
            extension: None,
            trino_compatible: false,
        }
    }
}
