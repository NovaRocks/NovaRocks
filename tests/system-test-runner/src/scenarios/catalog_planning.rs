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

//! Short real-connector planning regression check for UEA-4A-4.
//!
//! The same scenario and workload run against B0 and candidate binaries. This
//! coarse check only rejects large regressions; it is not a formal benchmark.

use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::connector_mysql_actors::{
    ConnectorActor, connector_failure_receipt, finish_connector_operation,
    record_cancelled_proxy_read, unsigned_first, unsigned_pairs, unsigned_rows,
};
use super::declarations::PREPARED_DATASET;
use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioEnv, ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::delayed_s3::{DelayedS3Config, DelayedS3Proxy};
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_cluster_harness::{CrossProcessChildEnvironment, LaunchProfile};
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{BufReader, Read};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

const ICEBERG_FIXTURE_ENV: ScenarioEnv = ScenarioEnv::required_file(
    "NOVAROCKS_UEA4A4_ICEBERG_FIXTURE_MANIFEST",
    "published Iceberg fixture manifest and READY",
);
const PAIMON_FIXTURE_ENV: ScenarioEnv = ScenarioEnv::required_file(
    "NOVAROCKS_UEA4A4_PAIMON_FIXTURE_MANIFEST",
    "published Paimon fixture manifest and READY",
);
const SOURCE_ACCESS_KEY: ScenarioEnv = ScenarioEnv::required_value(
    "AWS_S3_ACCESS_KEY_ID",
    "prepared connector fixture S3 access key",
);
const SOURCE_SECRET_KEY: ScenarioEnv = ScenarioEnv::required_value(
    "AWS_S3_SECRET_ACCESS_KEY",
    "prepared connector fixture S3 secret key",
);
const PLANNING_INPUTS: [ScenarioEnv; 4] = [
    ICEBERG_FIXTURE_ENV,
    PAIMON_FIXTURE_ENV,
    SOURCE_ACCESS_KEY,
    SOURCE_SECRET_KEY,
];
const ACCESS_KEY_ENV: &str = "NOVAROCKS_UEA4A4_S3_ACCESS_KEY_ID";
const SECRET_KEY_ENV: &str = "NOVAROCKS_UEA4A4_S3_SECRET_ACCESS_KEY";

#[derive(Clone, Debug, Deserialize)]
struct ConnectorFixture {
    schema_version: u32,
    fixture_kind: String,
    warehouse_uri: String,
    s3_endpoint: String,
    region: String,
    credential_name: String,
    credential_generation: String,
    database: String,
    table: String,
    snapshot_id: serde_json::Value,
    schema_id: serde_json::Value,
    data_file_count: u64,
    row_count: u64,
    objects_sha256: String,
    artifacts: BTreeMap<String, String>,
    #[serde(default)]
    rest_uri: Option<String>,
}

#[derive(Clone)]
struct CheckedFixture {
    connector: &'static str,
    facts: ConnectorFixture,
    manifest_sha256: String,
}

// A generic Paimon publication does not prove the planning file scale or
// expected rows. Match the exact writer output before launching the roles.
fn check_control(
    connector: &str,
    facts: &ConnectorFixture,
    oracle: &serde_json::Value,
) -> Result<()> {
    if connector == "paimon" {
        ensure!(
            facts.database == "fixture"
                && facts.table == "append_perf"
                && facts
                    .warehouse_uri
                    .starts_with("s3://novarocks/fixtures/uea4a4/paimon/"),
            "expected the task-private planning dataset"
        );
        let sample = &oracle[&facts.table];
        ensure!(
            sample["snapshot_id"] == facts.snapshot_id
                && sample["schema_id"] == facts.schema_id
                && facts.snapshot_id.as_u64().is_some_and(|n| n > 0)
                && sample["data_file_count"] == facts.data_file_count
                && sample["row_count"] == facts.row_count,
            "Paimon planning facts differ from the independent writer"
        );
    } else {
        ensure!(
            oracle["row_count"] == facts.row_count,
            "Iceberg planning row count differs from its oracle"
        );
    }
    Ok(())
}

impl CheckedFixture {
    fn load(input: ScenarioEnv, connector: &'static str, minimum_data_files: u64) -> Result<Self> {
        let path = PathBuf::from(input.read()?);
        let bytes = fs::read(&path)
            .with_context(|| format!("read {connector} fixture manifest {}", path.display()))?;
        let manifest_sha256 = sha256(&bytes);
        let root = path
            .parent()
            .context("fixture manifest has no parent directory")?;
        let ready = fs::read_to_string(root.join("READY"))
            .with_context(|| format!("read {connector} fixture READY"))?;
        ensure!(
            ready.trim() == format!("sha256:{manifest_sha256}"),
            "{connector} fixture READY does not bind the exact manifest"
        );
        let facts: ConnectorFixture = serde_json::from_slice(&bytes)
            .with_context(|| format!("decode {connector} fixture manifest"))?;
        ensure!(
            facts.schema_version == 1,
            "unsupported {connector} fixture version"
        );
        ensure!(
            facts.fixture_kind == format!("uea4a4-{connector}-performance-v1"),
            "unexpected {connector} fixture kind"
        );
        ensure!(
            facts.data_file_count >= minimum_data_files && facts.row_count > 0,
            "{connector} fixture is too small for short planning regression"
        );
        for identifier in [&facts.database, &facts.table] {
            ensure!(
                !identifier.is_empty()
                    && identifier
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_'),
                "{connector} fixture contains an invalid database or table identifier"
            );
        }
        for identifier in [&facts.credential_name, &facts.credential_generation] {
            ensure!(
                !identifier.is_empty()
                    && identifier
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-'),
                "{connector} fixture contains an invalid identifier"
            );
        }
        ensure!(
            !facts.snapshot_id.is_null()
                && !facts.schema_id.is_null()
                && facts.snapshot_id.as_str().is_none_or(|id| !id.is_empty())
                && facts.schema_id.as_str().is_none_or(|id| !id.is_empty()),
            "{connector} fixture omitted snapshot or schema identity"
        );
        ensure!(
            facts.s3_endpoint.starts_with("http://127.0.0.1:")
                || facts.s3_endpoint.starts_with("http://localhost:"),
            "{connector} fixture must use a loopback HTTP S3 endpoint"
        );
        ensure!(
            connector != "iceberg" || facts.rest_uri.as_deref().is_some_and(|uri| !uri.is_empty()),
            "Iceberg fixture omitted REST Catalog endpoint"
        );
        let oracle =
            fs::read(root.join("oracle.json")).context("read independent connector answers")?;
        ensure!(
            facts.artifacts.get("oracle.json") == Some(&sha256(&oracle)),
            "{connector} fixture oracle hash mismatch"
        );
        let oracle: serde_json::Value = serde_json::from_slice(&oracle)?;
        check_control(connector, &facts, &oracle)?;
        let objects = fs::read(root.join("objects.json"))
            .with_context(|| format!("read {connector} fixture object inventory"))?;
        ensure!(
            sha256(&objects) == facts.objects_sha256,
            "{connector} fixture object inventory hash mismatch"
        );
        Ok(Self {
            connector,
            facts,
            manifest_sha256,
        })
    }

    fn catalog_name(&self, slow: bool) -> String {
        format!(
            "uea4a4_{}_{}",
            self.connector,
            if slow { "slow" } else { "normal" }
        )
    }

    fn table_name(&self, slow: bool) -> String {
        format!(
            "{}.{}.{}",
            self.catalog_name(slow),
            self.facts.database,
            self.facts.table
        )
    }

    fn catalog(&self, slow: bool, s3_endpoint: &str) -> RoleCatalogFixture {
        if self.connector == "paimon" {
            return super::paimon::static_paimon_catalog(
                &self.catalog_name(slow),
                &self.facts.warehouse_uri,
                s3_endpoint,
                &self.facts.region,
                ACCESS_KEY_ENV,
                SECRET_KEY_ENV,
            );
        }
        RoleCatalogFixture {
            name: self.catalog_name(slow),
            properties: BTreeMap::from([
                ("connector.name".into(), "iceberg".into()),
                ("iceberg.catalog.type".into(), "rest".into()),
                (
                    "iceberg.rest-catalog.uri".into(),
                    self.facts
                        .rest_uri
                        .clone()
                        .expect("validated Iceberg fixture URI"),
                ),
                (
                    "iceberg.rest-catalog.warehouse".into(),
                    self.facts.warehouse_uri.clone(),
                ),
                ("fs.s3.enabled".into(), "true".into()),
                ("s3.endpoint".into(), s3_endpoint.into()),
                ("s3.region".into(), self.facts.region.clone()),
                ("s3.path-style-access".into(), "true".into()),
                (
                    "s3.aws-access-key".into(),
                    format!("${{ENV:{ACCESS_KEY_ENV}}}"),
                ),
                (
                    "s3.aws-secret-key".into(),
                    format!("${{ENV:{SECRET_KEY_ENV}}}"),
                ),
            ]),
            extension: None,
            trino_compatible: true,
        }
    }
}

struct LiveFixtures {
    iceberg: CheckedFixture,
    paimon: CheckedFixture,
    iceberg_slow: DelayedS3Proxy,
    paimon_slow: DelayedS3Proxy,
}

/// Shared functional setup owns published inputs, credentials and proxies.
/// It does not load or validate measurement windows, repetitions or warmup.
struct FunctionalPlanningSetup {
    fixtures: Mutex<Option<LiveFixtures>>,
    concurrency_limit: usize,
}

impl FunctionalPlanningSetup {
    fn new(concurrency_limit: usize) -> Self {
        Self {
            fixtures: Mutex::new(None),
            concurrency_limit,
        }
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::Performance)
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        ensure!(
            profile == LaunchProfile::Performance,
            "connector functionality requires the clean --launch-profile performance environment"
        );
        CheckedFixture::load(ICEBERG_FIXTURE_ENV, "iceberg", 16)?;
        CheckedFixture::load(PAIMON_FIXTURE_ENV, "paimon", 16)?;
        Ok(())
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        launch_planning_config(
            scenario_root,
            &self.fixtures,
            self.concurrency_limit,
            16,
            Duration::ZERO,
        )
    }

    fn teardown(&self) -> Result<()> {
        self.fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("connector fixture lock poisoned"))?
            .take();
        Ok(())
    }
}

fn launch_planning_config(
    root: &Path,
    fixtures: &Mutex<Option<LiveFixtures>>,
    concurrency_limit: usize,
    minimum_data_files: u64,
    delay: Duration,
) -> Result<ScenarioLaunchConfig> {
    let iceberg = CheckedFixture::load(ICEBERG_FIXTURE_ENV, "iceberg", minimum_data_files)?;
    let paimon = CheckedFixture::load(PAIMON_FIXTURE_ENV, "paimon", minimum_data_files)?;
    let iceberg_slow = DelayedS3Proxy::start(DelayedS3Config {
        downstream: iceberg.facts.s3_endpoint.clone(),
        delay,
    })?;
    let paimon_slow = DelayedS3Proxy::start(DelayedS3Config {
        downstream: paimon.facts.s3_endpoint.clone(),
        delay,
    })?;
    let read_credential = |input: ScenarioEnv| {
        input
            .read()?
            .into_string()
            .map_err(|_| anyhow::anyhow!("connector fixture {} must be UTF-8", input.input.name))
    };
    let access_key = read_credential(SOURCE_ACCESS_KEY)?;
    let secret_key = read_credential(SOURCE_SECRET_KEY)?;
    let mut child_environment = CrossProcessChildEnvironment::default();
    for values in [&mut child_environment.fe, &mut child_environment.be] {
        values.insert(ACCESS_KEY_ENV.to_owned(), access_key.clone());
        values.insert(SECRET_KEY_ENV.to_owned(), secret_key.clone());
    }
    let mut launch = ScenarioLaunchConfig {
        child_environment,
        ..Default::default()
    };
    for (key, value) in [
        ("query.max-concurrent-queries", concurrency_limit),
        ("query.max-queued-queries", 512),
    ] {
        launch
            .config_overlay
            .set(RoleTarget::Fe, RoleFile::Config, key, value.to_string());
    }
    let definitions = [
        iceberg.catalog(false, &iceberg.facts.s3_endpoint),
        iceberg.catalog(true, iceberg_slow.endpoint()),
        paimon.catalog(false, &paimon.facts.s3_endpoint),
        paimon.catalog(true, paimon_slow.endpoint()),
    ];
    for (target, role) in [(RoleTarget::Fe, "fe"), (RoleTarget::AllBe, "be")] {
        PreparedRoleCatalogDirectory::prepare(
            &root.join(format!("planning-catalogs-{role}")),
            &definitions,
        )?
        .apply_to_overlay(&mut launch.config_overlay, target);
    }
    *fixtures
        .lock()
        .map_err(|_| anyhow::anyhow!("UEA-4A-4 fixture lock poisoned"))? = Some(LiveFixtures {
        iceberg,
        paimon,
        iceberg_slow,
        paimon_slow,
    });
    Ok(launch)
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn sha256_file(path: &Path) -> Result<String> {
    let mut reader =
        BufReader::new(File::open(path).with_context(|| format!("open {}", path.display()))?);
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = reader
            .read(&mut buffer)
            .with_context(|| format!("read {}", path.display()))?;
        if read == 0 {
            break;
        }
        digest.update(&buffer[..read]);
    }
    Ok(format!("{:x}", digest.finalize()))
}

/// Hold a real Iceberg object request while KILL QUERY remains responsive.
/// The SDK manifest reader and the data file reader are exercised separately because
/// they have different cancellation wiring and may run on different roles.
struct IcebergHeldReadCancellation {
    setup: FunctionalPlanningSetup,
}

/// Exercises the FE planning and admitted BE read paths with both real
/// connectors. The published small fixture cannot cross the former Paimon
/// item/byte limits; that separate boundary is reported as uncovered.
struct CatalogPlanningNoFeQuota {
    setup: FunctionalPlanningSetup,
}

/// Verifies that an FE metadata read remains owned after query cancellation:
/// the next connector query can use the released warehouse slot while the old
/// object request remains held, and the old query eventually exits cancelled.
struct CatalogPlanningResponsibility {
    setup: FunctionalPlanningSetup,
}

impl CatalogPlanningResponsibility {
    fn new() -> Self {
        Self {
            setup: FunctionalPlanningSetup::new(1),
        }
    }
}

impl Scenario for CatalogPlanningResponsibility {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.planning")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&PLANNING_INPUTS)
            .with_observation(ScenarioObservation::DuringExecution(
                "independent progress during a held connector read",
            ))
    }

    fn name(&self) -> &'static str {
        "catalog-planning/independent-progress-during-held-read"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        self.setup.required_launch_profile()
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        self.setup.validate_runner_inputs(launch_profile)
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        self.setup.launch_config(scenario_root)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixtures = self
            .setup
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("UEA-4A-4 fixture lock poisoned"))?;
        let fixtures = fixtures
            .as_ref()
            .context("UEA-4A-4 fixture was not prepared")?;
        let iceberg_sql = format!(
            "SELECT COUNT(*) FROM {} WHERE id BETWEEN 1 AND 1000",
            fixtures.iceberg.table_name(true)
        );
        let paimon_sql = format!(
            "SELECT COUNT(*) FROM {} WHERE id BETWEEN 1 AND 1000",
            fixtures.paimon.table_name(true)
        );
        let iceberg_followup = format!(
            "SELECT COUNT(*) FROM {}",
            fixtures.iceberg.table_name(false)
        );
        let paimon_followup = format!("SELECT COUNT(*) FROM {}", fixtures.paimon.table_name(false));
        let paimon_snapshot_path = format!(
            "/{}.db/{}/snapshot/LATEST",
            fixtures.paimon.facts.database, fixtures.paimon.facts.table
        );

        context.action("hold Iceberg SDK manifest, cancel Q1, admit independent Paimon Q2 before releasing Q1 read");
        run_held_connector_read(
            context,
            &fixtures.iceberg_slow,
            &iceberg_sql,
            &paimon_followup,
            fixtures.paimon.facts.row_count,
            "Iceberg",
            "sdk-manifest",
            Some(".avro"),
            true,
        )?;
        context.action("hold Paimon snapshot/LATEST metadata, cancel Q1, admit independent Iceberg Q2 before releasing Q1 read");
        run_held_connector_read(
            context,
            &fixtures.paimon_slow,
            &paimon_sql,
            &iceberg_followup,
            fixtures.iceberg.facts.row_count,
            "Paimon",
            "snapshot-metadata",
            Some(&paimon_snapshot_path),
            true,
        )?;
        context.action("hold Iceberg data read and verify cancellation at its next checkpoint");
        run_held_connector_read(
            context,
            &fixtures.iceberg_slow,
            &iceberg_sql,
            &paimon_followup,
            fixtures.paimon.facts.row_count,
            "Iceberg",
            "rpc-data",
            Some(".parquet"),
            false,
        )?;
        context.action("hold Iceberg SDK manifest until its one-second statement deadline expires without KILL QUERY");
        run_iceberg_held_deadline(
            context,
            &fixtures.iceberg_slow,
            &iceberg_sql,
            &paimon_followup,
            fixtures.paimon.facts.row_count,
        )?;
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for fixture in [&fixtures.iceberg, &fixtures.paimon] {
            let table = fixture.table_name(false);
            let rows = control
                .execute(format!("EXPLAIN SELECT COUNT(*) FROM {table}"))
                .with_context(|| {
                    format!(
                        "EXPLAIN {} through connector metadata planning",
                        fixture.connector
                    )
                })?;
            ensure!(
                rows.is_result_set()
                    && rows.columns.len() == 1
                    && rows.columns[0].type_signature.raw_type == "varchar",
                "EXPLAIN returned non-text metadata: {rows:?}"
            );
            ensure!(
                rows.rows
                    .iter()
                    .all(|row| matches!(row.as_slice(), [TrinoValue::Text(_)])),
                "EXPLAIN returned non-text plan cells: {rows:?}"
            );
            let row_count = rows.rows.len();
            ensure!(
                row_count > 0,
                "{} EXPLAIN returned no plan rows",
                fixture.connector
            );
            context.action(format!(
                "{} non-SELECT EXPLAIN returned {row_count} plan rows",
                fixture.connector
            ));
        }
        let report = serde_json::json!({
            "schema_version": 1,
            "acceptance_status": "partial",
            "binary_sha256": sha256_file(context.primary_binary())?,
            "iceberg_fixture_sha256": fixtures.iceberg.manifest_sha256,
            "paimon_fixture_sha256": fixtures.paimon.manifest_sha256,
            "native_topology": "1FE+3BE",
            "covered": ["Iceberg SDK and FS held reads", "Paimon snapshot/LATEST metadata read held", "KILL QUERY while read held", "Iceberg held SDK statement deadline without KILL", "independent query before old read is released", "held deadline read fully forwarded after release", "both connectors EXPLAIN", "independent CREATE EXTERNAL CATALOG"],
            "uncovered": ["DML or maintenance owner in this scenario", "direct execution observation of ReadAccessSink late deposit", "file-layer DeadlineExceeded type (covered by separate FS and SDK unit tests)"],
        });
        fs::write(
            context
                .scenario_root()
                .join("uea4a4-responsibility-coverage.json"),
            serde_json::to_vec_pretty(&report)?,
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        self.setup.teardown()
    }
}

impl CatalogPlanningNoFeQuota {
    fn new() -> Self {
        Self {
            setup: FunctionalPlanningSetup::new(3),
        }
    }
}

impl Scenario for CatalogPlanningNoFeQuota {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "catalog.planning",
            secondary: &["query.memory"],
        }
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&PLANNING_INPUTS)
            .with_observation(ScenarioObservation::DuringExecution(
                "worker low-memory refusal and normal-budget recovery",
            ))
    }

    fn name(&self) -> &'static str {
        "catalog-planning/worker-memory-refusal-and-recovery"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        self.setup.required_launch_profile()
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        self.setup.validate_runner_inputs(launch_profile)
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        self.setup.launch_config(scenario_root)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixtures = self
            .setup
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("UEA-4A-4 fixture lock poisoned"))?;
        let fixtures = fixtures
            .as_ref()
            .context("UEA-4A-4 fixture was not prepared")?;
        let mut connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for fixture in [&fixtures.iceberg, &fixtures.paimon] {
            let table = fixture.table_name(false);
            let count: Option<u64> = connection
                .execute(format!("SELECT COUNT(*) FROM {table}"))
                .and_then(unsigned_first)
                .with_context(|| {
                    format!("read {} through admitted execution", fixture.connector)
                })?;
            ensure!(
                count == Some(fixture.facts.row_count),
                "{} row count differs from its published fixture",
                fixture.connector
            );
            context.action(format!(
                "{} FE catalog/planning and BE admitted read returned {} rows from {} published files",
                fixture.connector, fixture.facts.row_count, fixture.facts.data_file_count
            ));
        }
        let baseline = resource_baseline(context)?;
        let paimon_table = fixtures.paimon.table_name(false);
        let budget_error = connection
            .execute(format!(
                "WITH SESSION query_max_memory_per_node = '1B' SELECT * FROM {paimon_table}"
            ))
            .expect_err("one-byte query memory budget must reject the admitted Paimon read");
        if !(matches!(&budget_error, StatementFailure::Trino(_))
            && budget_error
                .to_string()
                .to_ascii_lowercase()
                .contains("memory"))
        {
            return Err(anyhow::Error::new(budget_error)
                .context("low-budget Paimon read failed for another reason"));
        }
        await_resource_convergence(context, &baseline, "Paimon BE capacity refusal")?;
        let recovered_rows: Option<u64> = connection
            .execute(format!("SELECT COUNT(*) FROM {paimon_table}"))
            .and_then(unsigned_first)
            .context("read Paimon after BE capacity refusal")?;
        ensure!(
            recovered_rows == Some(fixtures.paimon.facts.row_count),
            "Paimon read after BE capacity refusal differed from its published fixture"
        );
        await_resource_convergence(context, &baseline, "Paimon BE capacity recovery")?;
        context.action(format!(
            "Paimon BE rejected a one-byte query memory budget and a normal-budget read recovered with {} rows",
            fixtures.paimon.facts.row_count
        ));
        let report = serde_json::json!({
            "schema_version": 1,
            "acceptance_status": "partial",
            "binary_sha256": sha256_file(context.primary_binary())?,
            "iceberg_fixture_sha256": fixtures.iceberg.manifest_sha256,
            "paimon_fixture_sha256": fixtures.paimon.manifest_sha256,
            "native_topology": "1FE+3BE",
            "covered": ["real Iceberg FE planning and BE read", "real Paimon FE planning and BE read", "Paimon BE query memory capacity refusal and recovery"],
            "uncovered": ["Paimon 256 MiB FE ledger", "Paimon catalog entries above 65536", "Paimon planned splits above 1000000", "Paimon planned files above 4000000", "Paimon listing above 16 MiB", "Paimon frozen metadata above 32 MiB", "Paimon split metadata above 256 MiB"],
        });
        fs::write(
            context
                .scenario_root()
                .join("uea4a4-no-fe-quota-coverage.json"),
            serde_json::to_vec_pretty(&report)?,
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        self.setup.teardown()
    }
}

impl IcebergHeldReadCancellation {
    fn new() -> Self {
        Self {
            setup: FunctionalPlanningSetup::new(1),
        }
    }
}

impl Scenario for IcebergHeldReadCancellation {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("query.cancel")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&PLANNING_INPUTS)
            .with_observation(ScenarioObservation::DuringExecution(
                "held manifest and data reads and connector cancellation",
            ))
    }

    fn name(&self) -> &'static str {
        "query-cancel/held-iceberg-read"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        self.setup.required_launch_profile()
    }

    fn validate_runner_inputs(&self, launch_profile: LaunchProfile) -> Result<()> {
        self.setup.validate_runner_inputs(launch_profile)
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        self.setup.launch_config(scenario_root)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixtures = self
            .setup
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("UEA-4A-4 fixture lock poisoned"))?;
        let fixtures = fixtures
            .as_ref()
            .context("UEA-4A-4 fixture was not prepared")?;
        let fixture = &fixtures.iceberg;
        let proxy = &fixtures.iceberg_slow;
        let table = fixture.table_name(true);
        let read_sql = format!("SELECT COUNT(*) FROM {table} WHERE id BETWEEN 1 AND 1000");
        let followup_sql = format!("SELECT COUNT(*) FROM {}", fixtures.paimon.table_name(false));
        let followup_count = fixtures.paimon.facts.row_count;

        for (owner, suffix) in [("sdk-manifest", ".avro"), ("rpc-data", ".parquet")] {
            context.action(format!(
                "hold real Iceberg {owner} GET/HEAD, cancel its query, then release the read"
            ));
            run_held_connector_read(
                context,
                proxy,
                &read_sql,
                &followup_sql,
                followup_count,
                "Iceberg",
                owner,
                Some(suffix),
                owner == "sdk-manifest",
            )?;
        }
        let mut control =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let count: Option<u64> = control
            .execute(format!("SELECT COUNT(*) FROM {table}"))
            .and_then(unsigned_first)
            .context("read Iceberg table after held cancellations")?;
        ensure!(
            count == Some(fixture.facts.row_count),
            "Iceberg post-cancellation row count differs from fixture"
        );
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        self.setup.teardown()
    }
}

fn coordinator_governance_snapshot(context: &mut ScenarioContext) -> Result<String> {
    let state = coordinator_workload_state(context)?;
    Ok(format!(
        "active={} governance={}",
        state
            .pointer("/workload/active/statement")
            .unwrap_or(&serde_json::Value::Null),
        state
            .pointer("/workload/governance")
            .unwrap_or(&serde_json::Value::Null)
    ))
}

fn coordinator_workload_state(context: &mut ScenarioContext) -> Result<serde_json::Value> {
    let timeout = context
        .remaining("read FE workload state")?
        .min(Duration::from_secs(2));
    let response = context
        .handle()
        .coordinator_management_get("/novarocks/v1/cluster", timeout)?;
    ensure!(
        response.status == 200,
        "FE workload HTTP {}",
        response.status
    );
    let state: serde_json::Value =
        serde_json::from_str(&response.body).context("decode FE workload state")?;
    ensure!(
        state["schema_version"] == 8,
        "unsupported FE cluster schema"
    );
    Ok(state)
}

// This only observes FE participants. Callers join the actual request actors,
// release controlled reads, and check the original resource baseline separately.
fn coordinator_participants_exited(state: &serde_json::Value) -> Result<bool> {
    let mut idle = true;
    for path in [
        "/workload/active/statement",
        "/workload/governance/admitted_queries",
        "/workload/governance/queued_queries",
        "/workload/governance/active_executions",
        "/workload/governance/pending_terminal_deliveries",
    ] {
        let count = state
            .pointer(path)
            .and_then(serde_json::Value::as_u64)
            .with_context(|| format!("missing or invalid FE count {path}"))?;
        idle &= count == 0;
    }
    Ok(idle)
}

pub(super) fn await_coordinator_local_exit(
    context: &mut ScenarioContext,
    operation: &str,
) -> Result<()> {
    let deadline = Instant::now() + context.remaining(operation)?.min(Duration::from_secs(45));
    loop {
        let state = coordinator_workload_state(context)?;
        if coordinator_participants_exited(&state)? {
            context.action(format!(
                "{operation}: FE statement, execution and delivery participants exited"
            ));
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "{operation} did not converge after the held object returned: active={} governance={}",
            state
                .pointer("/workload/active/statement")
                .unwrap_or(&serde_json::Value::Null),
            state
                .pointer("/workload/governance")
                .unwrap_or(&serde_json::Value::Null)
        );
        thread::sleep(Duration::from_millis(25));
    }
}

fn run_iceberg_held_deadline(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    sql: &str,
    followup_sql: &str,
    followup_count: u64,
) -> Result<()> {
    let baseline = resource_baseline(context)?;
    let hold = proxy.hold_next_read_with_suffix(".avro")?;
    let query = sql.to_owned();
    let mut query_actor = ConnectorActor::spawn(
        context,
        "iceberg-deadline-q1",
        move |connection, statements| {
            statements
                .run(connection, "SET SESSION query_max_run_time = '1s'")?
                .context("set one-second statement deadline")?;
            Ok(statements.run(connection, query)?.and_then(unsigned_rows))
        },
    )?;
    let mut followup_actor = None;
    let mut entered = false;
    let operation = (|| -> Result<()> {
        query_actor.wait_started(context.remaining("await deadline query connection")?)?;
        hold.wait_until_entered(
            context
                .remaining("observe held Iceberg deadline manifest read")?
                .min(Duration::from_secs(30)),
        )?;
        entered = true;
        let before = proxy.snapshot();
        let result = query_actor.receive(
            context
                .remaining("await statement deadline while S3 is held")?
                .min(Duration::from_secs(10)),
        )?;
        let error = result.err().context(
            "held Iceberg query unexpectedly succeeded instead of its deadline terminal",
        )?;
        if !matches!(&error, StatementFailure::Trino(error) if error.error_code == 131075 && error.error_name == "EXCEEDED_TIME_LIMIT" && error.error_type == "INSUFFICIENT_RESOURCES")
        {
            return Err(anyhow::Error::new(error)
                .context("held Iceberg query did not return its original deadline terminal"));
        }
        let state = coordinator_workload_state(context)?;
        ensure!(
            state
                .pointer("/workload/governance/admitted_queries")
                .and_then(serde_json::Value::as_u64)
                == Some(0),
            "Q1 deadline terminal retained the sole warehouse permit: {state}"
        );
        context.action("Q1 returned a statement-timeout terminal and released admission while its SDK manifest read remained held");
        let query = followup_sql.to_owned();
        followup_actor = Some(ConnectorActor::spawn(
            context,
            "iceberg-deadline-q2",
            move |connection, statements| {
                statements
                    .run(connection, query)?
                    .and_then(unsigned_first)
                    .context("read Q2 after Iceberg deadline")
            },
        )?);
        let actor = followup_actor.as_mut().expect("follow-up actor installed");
        actor.wait_started(context.remaining("await deadline follow-up connection")?)?;
        let observed = actor
            .receive(
                context
                    .remaining("await Q2 while expired Iceberg read remains held")?
                    .min(Duration::from_secs(10)),
            )
            .with_context(|| {
                format!(
                    "Q2 failed before Q1 read release; FE workload: {}",
                    coordinator_governance_snapshot(context)
                        .unwrap_or_else(|error| format!("unavailable: {error:#}"))
                )
            })?;
        ensure!(
            observed == Some(followup_count),
            "Q2 returned {observed:?} while expired Q1 was held"
        );
        context.action("independent Q2 completed before the expired Q1 object read was released");
        hold.release();
        hold.wait_until_cancelled_read_exited(
            context
                .remaining("observe expired Iceberg request exit")?
                .min(Duration::from_secs(30)),
        )?;
        let after = proxy.snapshot();
        ensure!(
            after.gets + after.heads >= before.gets + before.heads
                && after.upstream_errors == before.upstream_errors,
            "released Iceberg deadline manifest read did not complete cleanly"
        );
        Ok(())
    })();
    let mut cleanup = Vec::new();
    if operation.is_err() {
        collect_actor_cleanup(&mut cleanup, "cancel Q1", query_actor.cancel(context));
        if let Some(actor) = &mut followup_actor {
            collect_actor_cleanup(&mut cleanup, "cancel Q2", actor.cancel(context));
        }
    }
    hold.release();
    if entered {
        collect_actor_cleanup(
            &mut cleanup,
            "cancelled held request exit",
            hold.wait_until_cancelled_read_exited(Duration::from_secs(30))
                .map(|_| ()),
        );
    }
    collect_actor_cleanup(
        &mut cleanup,
        "join Q1",
        query_actor.finish_with(context, |result| {
            result.map(|_| ()).map_err(anyhow::Error::from)
        }),
    );
    if let Some(actor) = &mut followup_actor {
        collect_actor_cleanup(
            &mut cleanup,
            "join Q2",
            actor.finish_with(context, |observed| {
                ensure!(
                    observed == Some(followup_count),
                    "unconsumed original follow-up count differs: {observed:?}"
                );
                Ok(())
            }),
        );
    }
    collect_actor_cleanup(
        &mut cleanup,
        "FE exit",
        await_coordinator_local_exit(context, "Iceberg held deadline"),
    );
    collect_actor_cleanup(
        &mut cleanup,
        "BE exit",
        await_resource_convergence(context, &baseline, "Iceberg held deadline"),
    );
    collect_actor_cleanup(
        &mut cleanup,
        "proxy terminal evidence",
        record_cancelled_proxy_read(context, "iceberg-held-deadline", proxy, &hold),
    );
    finish_held_evidence(context, "iceberg-held-deadline", operation, cleanup)
}

fn run_held_connector_read(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    sql: &str,
    followup_sql: &str,
    followup_count: u64,
    connector: &str,
    owner: &str,
    suffix: Option<&str>,
    expect_independent_followup: bool,
) -> Result<()> {
    let baseline = resource_baseline(context)?;
    let hold = match suffix {
        Some(suffix) if suffix.starts_with('/') => proxy.hold_next_read_with_path_suffix(suffix)?,
        Some(suffix) => proxy.hold_next_read_with_suffix(suffix)?,
        None => proxy.hold_next_read()?,
    };
    let query = sql.to_owned();
    let label = format!("{connector}-{owner}");
    let mut query_actor = ConnectorActor::spawn(
        context,
        &format!("{label}-q1"),
        move |connection, statements| {
            Ok(statements.run(connection, query)?.and_then(unsigned_rows))
        },
    )?;
    let mut kill_actor = None;
    let mut followup_actor = None;
    let mut entered = false;
    // This original early observation can outlive a later follow-up failure.
    // Keep the single moved result outside the fallible business closure.
    let mut early_result = None;
    let operation = (|| -> Result<()> {
        query_actor.wait_started(context.remaining("receive held connector connection ID")?)?;
        hold.wait_until_entered(
            context
                .remaining("observe real held connector object read")?
                .min(Duration::from_secs(30)),
        )?;
        entered = true;
        let held_snapshot = proxy.snapshot();
        let original_query = query_actor.current_query()?;
        kill_actor = Some(ConnectorActor::spawn(
            context,
            &format!("{label}-kill"),
            move |_control, _statements| {
                original_query
                    .cancel()
                    .context("cancel held connector query")
            },
        )?);
        kill_actor
            .as_mut()
            .expect("control actor installed")
            .receive(
                context
                    .remaining("await held connector KILL QUERY")?
                    .min(Duration::from_secs(10)),
            )?;
        early_result = query_actor.try_result()?;
        if expect_independent_followup {
            let query = followup_sql.to_owned();
            followup_actor = Some(ConnectorActor::spawn(
                context,
                &format!("{label}-q2"),
                move |connection, statements| {
                    statements
                        .run(connection, query)?
                        .and_then(unsigned_first)
                        .context("independent query while connector read held")
                },
            )?);
            let actor = followup_actor.as_mut().expect("follow-up actor installed");
            actor.wait_started(context.remaining("await held connector follow-up connection")?)?;
            let observed = actor.receive(
                context
                    .remaining("await independent connector query")?
                    .min(Duration::from_secs(10)),
            )?;
            ensure!(
                observed == Some(followup_count),
                "independent query returned {observed:?} while {owner} read was held"
            );
        }
        hold.release();
        hold.wait_until_cancelled_read_exited(
            context
                .remaining("observe cancelled connector request exit")?
                .min(Duration::from_secs(30)),
        )?;
        let result = match early_result.take() {
            Some(result) => result,
            None => query_actor.receive(context.remaining("await held connector query exit")?)?,
        };
        let error = result
            .err()
            .context("held connector query unexpectedly succeeded after cancellation")?;
        if !matches!(&error, StatementFailure::Trino(error) if error.error_code == 3 && error.error_name == "USER_CANCELED" && error.error_type == "USER_ERROR")
        {
            return Err(anyhow::Error::new(error).context(format!(
                "{connector} {owner} query did not report cancellation after S3 release"
            )));
        }
        let after = proxy.snapshot();
        ensure!(
            after.gets + after.heads >= held_snapshot.gets + held_snapshot.heads
                && after.upstream_errors == held_snapshot.upstream_errors,
            "{connector} {owner} S3 proxy did not preserve the held read"
        );
        Ok(())
    })();
    let mut cleanup = Vec::new();
    if let Some(Err(actual)) = early_result.take() {
        cleanup.push(anyhow::Error::new(actual).context(
            "original early Q1 result retained after a later held-read operation failure",
        ));
    }
    if operation.is_err() {
        collect_actor_cleanup(&mut cleanup, "cancel Q1", query_actor.cancel(context));
        if let Some(actor) = &mut kill_actor {
            collect_actor_cleanup(&mut cleanup, "cancel control", actor.cancel(context));
        }
        if let Some(actor) = &mut followup_actor {
            collect_actor_cleanup(&mut cleanup, "cancel Q2", actor.cancel(context));
        }
    }
    hold.release();
    if entered {
        collect_actor_cleanup(
            &mut cleanup,
            "cancelled held request exit",
            hold.wait_until_cancelled_read_exited(Duration::from_secs(30))
                .map(|_| ()),
        );
    }
    collect_actor_cleanup(
        &mut cleanup,
        "join Q1",
        query_actor.finish_with(context, |result| {
            result.map(|_| ()).map_err(anyhow::Error::from)
        }),
    );
    if let Some(actor) = &mut kill_actor {
        collect_actor_cleanup(
            &mut cleanup,
            "join control",
            actor.finish_with(context, |()| Ok(())),
        );
    }
    if let Some(actor) = &mut followup_actor {
        collect_actor_cleanup(
            &mut cleanup,
            "join Q2",
            actor.finish_with(context, |observed| {
                ensure!(
                    observed == Some(followup_count),
                    "unconsumed original follow-up count differs: {observed:?}"
                );
                Ok(())
            }),
        );
    }
    collect_actor_cleanup(
        &mut cleanup,
        "FE exit",
        await_coordinator_local_exit(context, &label),
    );
    collect_actor_cleanup(
        &mut cleanup,
        "BE exit",
        await_resource_convergence(context, &baseline, &label),
    );
    collect_actor_cleanup(
        &mut cleanup,
        "proxy terminal evidence",
        record_cancelled_proxy_read(context, &label, proxy, &hold),
    );
    finish_held_evidence(context, &label, operation, cleanup)
}

fn collect_actor_cleanup(errors: &mut Vec<anyhow::Error>, phase: &str, result: Result<()>) {
    if let Err(error) = result {
        errors.push(error.context(phase.to_owned()));
    }
}

fn finish_held_evidence(
    context: &ScenarioContext,
    label: &str,
    operation: Result<()>,
    mut cleanup: Vec<anyhow::Error>,
) -> Result<()> {
    let evidence = (|| -> Result<()> {
        fs::write(
            context.scenario_root().join(format!("{label}-exit.json")),
            serde_json::to_vec_pretty(&serde_json::json!({
                "operation_error":operation.as_ref().err().map(connector_failure_receipt),
                "cleanup_errors":cleanup.iter().map(connector_failure_receipt).collect::<Vec<_>>(),
                "actual_actor_joins_completed":true,
                "causal_priority":"original operation first; post-cancel/Join results remain actual secondary objects",
            }))?,
        )?;
        Ok(())
    })();
    if let Err(error) = evidence {
        cleanup.push(error.context("persist original connector exit evidence"));
    }
    finish_connector_operation(operation, cleanup)
}

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(CatalogPlanningSmoke {
            setup: FunctionalPlanningSetup::new(3),
        }),
        Box::new(IcebergHeldReadCancellation::new()),
        Box::new(CatalogPlanningNoFeQuota::new()),
        Box::new(CatalogPlanningResponsibility::new()),
        Box::new(ConnectorReadQueuedProgress {
            setup: FunctionalPlanningSetup::new(1),
        }),
    ]
}

struct CatalogPlanningSmoke {
    setup: FunctionalPlanningSetup,
}

impl Scenario for CatalogPlanningSmoke {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.planning")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&PLANNING_INPUTS)
            .with_observation(ScenarioObservation::DuringExecution(
                "complete rows through direct and proxied connector catalogs",
            ))
    }

    fn name(&self) -> &'static str {
        "catalog-planning/direct-and-proxied-connector-rows"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        self.setup.required_launch_profile()
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        self.setup.validate_runner_inputs(profile)
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        self.setup.launch_config(root)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let slot = self
            .setup
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("connector fixture lock poisoned"))?;
        let fixtures = slot
            .as_ref()
            .context("connector fixtures were not prepared")?;
        let baseline = resource_baseline(context)?;
        let mut connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        for fixture in [&fixtures.iceberg, &fixtures.paimon] {
            for slow in [false, true] {
                verify_connector_rows(&mut connection, &fixture.table_name(slow), fixture)?;
            }
        }
        drop(connection);
        await_coordinator_local_exit(context, "connector smoke")?;
        await_resource_convergence(context, &baseline, "connector smoke")?;
        context.action("verified independent complete Iceberg and Paimon fixture rows through normal and proxy catalogs");
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        self.setup.teardown()
    }
}

/// The producer inserts 32 consecutive IDs per commit and stores the commit
/// ordinal as value. This formula is independent of either query result.
fn verify_connector_rows(
    connection: &mut SqlSession,
    table: &str,
    fixture: &CheckedFixture,
) -> Result<()> {
    verify_connector_result(
        connection.execute(format!("SELECT id, value FROM {table} ORDER BY id"))?,
        fixture,
    )
}
fn verify_connector_result(result: StatementResult, fixture: &CheckedFixture) -> Result<()> {
    ensure!(
        fixture.facts.row_count.is_multiple_of(32),
        "connector fixture does not match its 32-row input batches"
    );
    let actual = unsigned_pairs(result)?;
    let expected = (0..fixture.facts.row_count)
        .map(|id| (id, id / 32))
        .collect::<Vec<_>>();
    ensure!(
        actual == expected,
        "{} connector rows differ from their independent fixture formula: {actual:?}",
        fixture.connector
    );
    Ok(())
}

struct ConnectorReadQueuedProgress {
    setup: FunctionalPlanningSetup,
}

impl Scenario for ConnectorReadQueuedProgress {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("catalog.planning")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&PLANNING_INPUTS)
            .with_observation(ScenarioObservation::DuringExecution(
                "queued connector reads and eventual progress",
            ))
    }

    fn name(&self) -> &'static str {
        "catalog/connector-read-queued-progress"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        self.setup.required_launch_profile()
    }

    fn validate_runner_inputs(&self, profile: LaunchProfile) -> Result<()> {
        self.setup.validate_runner_inputs(profile)
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        self.setup.launch_config(root)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let slot = self
            .setup
            .fixtures
            .lock()
            .map_err(|_| anyhow::anyhow!("connector fixture lock poisoned"))?;
        let fixtures = slot
            .as_ref()
            .context("connector fixtures were not prepared")?;
        for (fixture, proxy) in [
            (&fixtures.iceberg, &fixtures.iceberg_slow),
            (&fixtures.paimon, &fixtures.paimon_slow),
        ] {
            run_queued_connector(context, fixture, proxy)?;
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        self.setup.teardown()
    }
}

fn run_queued_connector(
    context: &mut ScenarioContext,
    fixture: &CheckedFixture,
    proxy: &DelayedS3Proxy,
) -> Result<()> {
    let baseline = resource_baseline(context)?;
    let hold = proxy.hold_next_read_with_suffix(".parquet")?;
    let mut actors = Vec::new();
    let mut completed = [false; 2];
    let mut entered = false;
    let operation = (|| -> Result<()> {
        for index in 0..2 {
            let facts = fixture.clone();
            let table = facts.table_name(index == 0);
            actors.push(ConnectorActor::spawn(
                context,
                &format!("{}-queued-{index}", fixture.connector),
                move |connection, statements| {
                    verify_connector_result(
                        statements.run(
                            connection,
                            format!("SELECT id, value FROM {table} ORDER BY id"),
                        )??,
                        &facts,
                    )
                },
            )?);
            actors[index].wait_started(context.remaining("await queued connector connection")?)?;
            if index == 0 {
                hold.wait_until_entered(
                    context
                        .remaining("observe Q1 connector read hold")?
                        .min(Duration::from_secs(30)),
                )?;
                entered = true;
            }
        }
        let deadline = Instant::now()
            + context
                .remaining("observe connector admission queue")?
                .min(Duration::from_secs(30));
        loop {
            let state = coordinator_workload_state(context)?;
            let admitted = state
                .pointer("/workload/governance/admitted_queries")
                .and_then(serde_json::Value::as_u64);
            let waiting = state
                .pointer("/workload/governance/queued_queries")
                .and_then(serde_json::Value::as_u64);
            if admitted == Some(1) && waiting.is_some_and(|n| n >= 1) {
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("{}-queued-state.json", fixture.connector)),
                    serde_json::to_vec_pretty(&state)?,
                )?;
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "{} Q1 hold did not establish admitted=1 and queued Q2: {state}",
                fixture.connector
            );
            for (index, actor) in actors.iter_mut().enumerate() {
                match actor.try_result() {
                    Ok(Some(())) => {
                        completed[index] = true;
                        anyhow::bail!(
                            "connector actor {index} completed before Q1 hold and Q2 queue"
                        );
                    }
                    Ok(None) => {}
                    Err(error) => {
                        completed[index] = true;
                        return Err(error);
                    }
                }
            }
            thread::sleep(Duration::from_millis(25));
        }
        context.action(format!(
            "{} Q1 connector read held with admitted=1 and Q2 waiting",
            fixture.connector
        ));
        hold.release();
        hold.wait_until_forwarded(
            context
                .remaining("forward held connector read")?
                .min(Duration::from_secs(30)),
        )?;
        while completed.iter().any(|done| !done) {
            for (index, actor) in actors.iter_mut().enumerate() {
                if !completed[index] {
                    match actor.try_result() {
                        Ok(Some(())) => completed[index] = true,
                        Ok(None) => {}
                        Err(error) => {
                            completed[index] = true;
                            return Err(error);
                        }
                    }
                }
            }
            context.remaining("await queued connector results")?;
            thread::sleep(Duration::from_millis(10));
        }
        Ok(())
    })();
    let mut cleanup = Vec::new();
    if operation.is_err() {
        for actor in &mut actors {
            collect_actor_cleanup(&mut cleanup, "cancel actor", actor.cancel(context));
        }
    }
    hold.release();
    if entered {
        collect_actor_cleanup(
            &mut cleanup,
            "forward held request",
            hold.wait_until_forwarded(Duration::from_secs(30)),
        );
    }
    for (index, actor) in actors.iter_mut().enumerate() {
        collect_actor_cleanup(
            &mut cleanup,
            "actual join and original result",
            actor.finish_with(context, |()| {
                completed[index] = true;
                Ok(())
            }),
        );
    }
    collect_actor_cleanup(
        &mut cleanup,
        "FE exit",
        await_coordinator_local_exit(context, "queued connector reads"),
    );
    collect_actor_cleanup(
        &mut cleanup,
        "BE exit",
        await_resource_convergence(context, &baseline, "queued connector reads"),
    );
    finish_held_evidence(
        context,
        &format!("{}-queued", fixture.connector),
        operation,
        cleanup,
    )?;
    context.action(format!(
        "{} queued actors each verified their independent full rows and owners exited",
        fixture.connector
    ));
    Ok(())
}

#[cfg(test)]
mod participant_tests {
    use super::*;

    #[test]
    fn planning_requires_the_same_paimon_oracle_and_snapshot() {
        let facts:super::ConnectorFixture=serde_json::from_value(serde_json::json!({
            "schema_version":1, "fixture_kind":"uea4a4-paimon-performance-v1",
            "warehouse_uri":"s3://novarocks/fixtures/uea4a4/paimon/env/sample-0123456789ab",
            "database":"fixture","table":"append_perf","credential_name":"test","credential_generation":"one",
            "s3_endpoint":"http://localhost:9000","region":"any","snapshot_id":16,"schema_id":0,
            "row_count":512,"data_file_count":16,"objects_sha256":"sample","artifacts":{}
        })).unwrap();
        let mut oracle = serde_json::json!({"append_perf":{"row_count":512,"snapshot_id":16,"schema_id":0,"data_file_count":16}});
        super::check_control("paimon", &facts, &oracle).unwrap();
        for field in ["row_count", "snapshot_id", "schema_id", "data_file_count"] {
            let saved = oracle["append_perf"][field].take();
            assert!(super::check_control("paimon", &facts, &oracle).is_err());
            oracle["append_perf"][field] = saved;
        }
    }

    #[test]
    fn participant_counts_are_required_even_while_another_is_busy() {
        let mut state = serde_json::json!({"workload": {"active":{"statement":0}, "governance":{
            "admitted_queries":0, "queued_queries":0, "active_executions":0,
            "pending_terminal_deliveries":0, "remote_tracking":{"active":1}
        }}});
        assert!(coordinator_participants_exited(&state).unwrap());
        for key in [
            "admitted_queries",
            "queued_queries",
            "active_executions",
            "pending_terminal_deliveries",
        ] {
            state["workload"]["governance"][key] = 1.into();
            assert!(!coordinator_participants_exited(&state).unwrap());
            state["workload"]["governance"][key] = 0.into();
        }
        state["workload"]["active"]["statement"] = 1.into();
        assert!(!coordinator_participants_exited(&state).unwrap());
        state["workload"]["governance"]
            .as_object_mut()
            .unwrap()
            .remove("active_executions");
        assert!(coordinator_participants_exited(&state).is_err());
    }
}
