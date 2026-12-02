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
use novarocks_cluster_harness::fixture_run::{FixtureRunContext, RunBudget};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::{CrossProcessChildEnvironment, CrossProcessConfigOverlay};
use novarocks_test_trino_client::StatementFailure;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
pub enum CatalogPurpose {
    #[serde(rename = "ice_hadoop")]
    Hadoop,
    #[serde(rename = "ice_hadoop_add_files")]
    HadoopAddFiles,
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
}

impl CatalogPurpose {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Hadoop => "ice_hadoop",
            Self::HadoopAddFiles => "ice_hadoop_add_files",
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
        }
    }

    fn dataset_suite(self) -> Option<&'static str> {
        match self {
            Self::Ssb => Some("ssb"),
            Self::TpcH => Some("tpc-h"),
            Self::TpcDs => Some("tpc-ds"),
            _ => None,
        }
    }

    fn special_properties(self) -> &'static [(&'static str, &'static str)] {
        match self {
            Self::HadoopAddFiles | Self::RestAddFiles => {
                &[("iceberg.add-files-procedure.enabled", "true")]
            }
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
    frontend: PreparedRoleCatalogDirectory,
    backend: PreparedRoleCatalogDirectory,
    environment: CrossProcessChildEnvironment,
    catalogs: Vec<CatalogPurpose>,
    bindings: serde_json::Value,
}

impl FixtureCatalogs {
    pub fn prepare(
        purposes: BTreeSet<CatalogPurpose>,
        endpoints: &FixtureEndpoints,
        config: &RunnerConfig,
        scratch_root: &str,
        facts: &CatalogFacts,
        datasets: &BTreeMap<String, crate::dataset_fixture::ReadyDatasetBinding>,
        launch_dir: Option<&Path>,
    ) -> Result<Self> {
        let field = |key: &str| {
            config
                .values
                .get(key)
                .cloned()
                .with_context(|| format!("missing projected fixture setting {key}"))
        };
        let rest_warehouse = |group: &str, key: &str| {
            config
                .values
                .get("__shared_rest_run_root")
                .map(|scope| Ok(format!("{scope}/{group}")))
                .unwrap_or_else(|| field(key))
        };
        let access = (!purposes.is_empty())
            .then(|| endpoints.role_local_catalog_access())
            .transpose()?;
        let mut entries = Vec::with_capacity(purposes.len());
        let mut bindings = serde_json::Map::new();
        for purpose in &purposes {
            let (kind, warehouse, origin) = match purpose {
                CatalogPurpose::Hadoop | CatalogPurpose::HadoopAddFiles => {
                    ("hadoop", Some(format!("{scratch_root}/hadoop")), None)
                }
                CatalogPurpose::Hms => ("hive", Some(format!("{scratch_root}/hms")), None),
                CatalogPurpose::Ssb | CatalogPurpose::TpcH | CatalogPurpose::TpcDs => {
                    let suite = purpose.dataset_suite().expect("READY dataset purpose");
                    let dataset = datasets.get(suite).with_context(|| {
                        format!(
                            "fixture catalog {} requires an admitted READY input",
                            purpose.name()
                        )
                    })?;
                    ("hadoop", Some(dataset.exact_warehouse.clone()), None)
                }
                CatalogPurpose::RestMv => (
                    "rest",
                    Some(rest_warehouse("rest-mv", "iceberg_rest_mv_warehouse")?),
                    Some(field("iceberg_rest_mv_uri")?),
                ),
                CatalogPurpose::RestStock => (
                    "rest",
                    Some(rest_warehouse("rest", "iceberg_rest_stock_warehouse")?),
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
                    Some(rest_warehouse(
                        if endpoints.primary_rest_supports_mv() {
                            "rest-mv"
                        } else {
                            "rest"
                        },
                        "iceberg_rest_warehouse",
                    )?),
                    Some(field("iceberg_rest_uri")?),
                ),
            };
            let mut properties = BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), kind.into()),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), field("oss_endpoint")?),
                ("s3.region".into(), field("oss_region")?),
                ("s3.path-style-access".into(), field("oss_path_style")?),
            ]);
            let access = access
                .as_ref()
                .expect("a configured catalog uses fixture storage");
            properties.extend(access.properties.clone());
            let mut extension = access.extension.clone();
            let view_storage_table = *purpose == CatalogPurpose::RestMv
                || (*purpose == CatalogPurpose::Rest && endpoints.primary_rest_supports_mv());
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
                    "hadoop" => {
                        properties.insert("iceberg.catalog.warehouse".into(), warehouse.clone());
                    }
                    "hive" => {
                        extension.insert("hms.warehouse".into(), warehouse.clone());
                    }
                    _ => unreachable!("closed fixture catalog binding"),
                }
            }
            if *purpose == CatalogPurpose::Hms {
                properties.insert(
                    "hive.metastore.uri".into(),
                    config
                        .values
                        .get("iceberg_hms_uris")
                        .cloned()
                        .or_else(|| crate::config::env_optional("NOVAROCKS_ICEBERG_HMS_URI"))
                        .context("missing admitted HMS fixture URI")?,
                );
            }
            properties.extend(
                purpose
                    .special_properties()
                    .iter()
                    .map(|(key, value)| ((*key).into(), (*value).into())),
            );
            let physical = if let Some(origin) = &origin {
                properties.insert("iceberg.rest-catalog.uri".into(), origin.clone());
                Catalog::Rest(origin.trim_end_matches('/').to_owned())
            } else if purpose.dataset_suite().is_some() {
                Catalog::ReadyDataset
            } else if kind == "hadoop" {
                Catalog::Hadoop(
                    warehouse
                        .clone()
                        .context("Hadoop fixture omitted warehouse")?,
                )
            } else {
                Catalog::Other
            };
            let name = purpose.name();
            let trino_compatible = kind != "hadoop";
            let extension = if trino_compatible {
                (!extension.is_empty()).then_some(extension)
            } else {
                properties.extend(extension);
                None
            };
            entries.push(RoleCatalogFixture {
                name: name.to_owned(),
                properties,
                extension,
                trino_compatible,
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
        let frontend = write_role("fe-catalogs")?;
        let backend = write_role("be-catalogs")?;
        Ok(Self {
            _source_dir: source_dir,
            frontend,
            backend,
            environment: access.map(|access| access.environment).unwrap_or_default(),
            catalogs: purposes.into_iter().collect(),
            bindings: bindings.into(),
        })
    }

    pub fn evidence(&self) -> serde_json::Value {
        serde_json::json!({"frontend_catalog_sha256":self.frontend.sha256(),"backend_catalog_sha256":self.backend.sha256(),"bindings":self.bindings})
    }

    pub fn launch_inputs(
        &self,
        backends: usize,
    ) -> Result<(CrossProcessConfigOverlay, CrossProcessChildEnvironment)> {
        Ok((
            CrossProcessConfigOverlay {
                fe: Some(self.frontend.overlay()?),
                be: Some(self.backend.overlay()?),
                fe_catalog_root: Some(self.frontend.root().to_owned()),
                be_catalog_roots: (0..backends)
                    .map(|index| (index, self.backend.root().to_owned()))
                    .collect(),
                ..Default::default()
            },
            self.environment.clone(),
        ))
    }

    pub fn hadoop_warehouse(&self) -> Option<&str> {
        [CatalogPurpose::Hadoop, CatalogPurpose::HadoopAddFiles]
            .iter()
            .find_map(|purpose| self.bindings[purpose.name()]["warehouse"].as_str())
    }

    pub fn require_serving(&self, conn: &ConnectionConfig, deadline: Instant) -> Result<()> {
        let mut session = TrinoCaseSession::new_with_deadline(conn, Some(deadline))?;
        for purpose in &self.catalogs {
            let name = purpose.name();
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
    run_context: FixtureRunContext,
    selection_sha256: String,
    catalogs: Option<[ExternalCatalogInputs; 2]>,
    fe_config_path: PathBuf,
    fe_config_sha256: String,
    be_config_path: PathBuf,
    be_config_sha256: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ExternalCatalogInputs {
    root: PathBuf,
    sha256: String,
}

impl From<&PreparedRoleCatalogDirectory> for ExternalCatalogInputs {
    fn from(value: &PreparedRoleCatalogDirectory) -> Self {
        Self {
            root: value.root().to_owned(),
            sha256: value.sha256().to_owned(),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExternalFixtureProof {
    prepared: PathBuf,
    host: String,
    port: u16,
    pid: u32,
    node_id: String,
}

impl ExternalFixtureProof {
    pub fn load(path: &Path) -> Result<Self> {
        serde_json::from_slice(&std::fs::read(path)?)
            .context("decode external fixture launch proof")
    }

    pub fn require_prepared(
        &self,
        budget: &RunBudget,
        selection_sha256: &str,
        catalogs: Option<&FixtureCatalogs>,
    ) -> Result<()> {
        let prepared: PreparedExternalFixture =
            serde_json::from_slice(&std::fs::read(&self.prepared)?)?;
        let catalog_hashes_match = match (catalogs, &prepared.catalogs) {
            (Some(catalogs), Some([frontend, backend])) => {
                frontend.sha256 == catalogs.frontend.sha256()
                    && backend.sha256 == catalogs.backend.sha256()
                    && frontend.sha256 == PreparedRoleCatalogDirectory::digest(&frontend.root)?
                    && backend.sha256 == PreparedRoleCatalogDirectory::digest(&backend.root)?
            }
            (None, None) => true,
            _ => false,
        };
        ensure!(
            prepared.version == 2
                && serde_json::to_value(&prepared.run_context)?
                    == serde_json::to_value(budget.context())?
                && prepared.selection_sha256 == selection_sha256
                && catalog_hashes_match
                && prepared.fe_config_sha256 == file_digest(&prepared.fe_config_path)?
                && prepared.be_config_sha256 == file_digest(&prepared.be_config_path)?,
            "external fixture launch proof differs from the selected invocation"
        );
        Ok(())
    }

    pub fn require_serving(&self, conn: &ConnectionConfig, deadline: Instant) -> Result<()> {
        ensure!(
            conn.host == self.host && conn.port.parse::<u16>()? == self.port,
            "external fixture target differs from the launcher READY endpoint"
        );
        ensure!(
            self.pid != 0 && !self.node_id.is_empty(),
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
            "external fixture coordinator differs from the launcher READY identity"
        );
        Ok(())
    }
}

pub(crate) fn prepare_external_fixture(
    directory: &Path,
    fe_config: &Path,
    be_config: &Path,
    budget: &RunBudget,
    selection_sha256: String,
    catalogs: Option<&FixtureCatalogs>,
) -> Result<()> {
    let directory = std::fs::canonicalize(directory)?;
    let contents = std::fs::read_to_string(fe_config)?;
    let mut config: toml::Table = toml::from_str(&contents)?;
    if let Some(state_store) = config
        .get_mut("state_store")
        .and_then(toml::Value::as_table_mut)
        && state_store.get("provider").and_then(toml::Value::as_str) == Some("sqlite")
    {
        state_store.insert(
            "path".into(),
            directory
                .join("frontend-state.sqlite")
                .to_str()
                .context("external FE state store path must be UTF-8")?
                .into(),
        );
    }
    let contents = toml::to_string(&config)?;
    let (fe_contents, fe_config_path, be_contents, be_config_path) = match catalogs {
        Some(catalogs) => (
            catalogs.frontend.apply_to_config(&contents)?,
            catalogs.frontend.root().join("fe.toml"),
            catalogs
                .backend
                .apply_to_config(&std::fs::read_to_string(be_config)?)?,
            catalogs.backend.root().join("be.toml"),
        ),
        None => (
            contents,
            directory.join("fe.toml"),
            std::fs::read_to_string(be_config)?,
            directory.join("be.toml"),
        ),
    };
    publish_new_file(&fe_config_path, fe_contents.as_bytes())?;
    publish_new_file(&be_config_path, be_contents.as_bytes())?;
    let prepared = PreparedExternalFixture {
        version: 2,
        run_context: budget.context().clone(),
        selection_sha256,
        catalogs: catalogs.map(|value| [(&value.frontend).into(), (&value.backend).into()]),
        fe_config_sha256: file_digest(&fe_config_path)?,
        be_config_sha256: file_digest(&be_config_path)?,
        fe_config_path,
        be_config_path,
    };
    publish_new_file(
        &directory.join("prepared.json"),
        &serde_json::to_vec(&prepared)?,
    )
}

fn file_digest(path: &Path) -> Result<String> {
    use sha2::{Digest, Sha256};
    Ok(format!("{:x}", Sha256::digest(std::fs::read(path)?)))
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
