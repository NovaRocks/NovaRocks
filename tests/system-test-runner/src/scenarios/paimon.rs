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

//! Paimon product acceptance against the external Spark/Paimon oracle.
//!
//! Every scenario is explicit because the checked-in fixture definition uses
//! Docker, Spark and MinIO. Read-only scenarios consume the manifest prepared
//! by CI through `NOVAROCKS_PAIMON_FIXTURE_MANIFEST`. The snapshot scenario
//! owns a separate staged fixture because advancing S1 to S2 is its subject.

use super::connector::{
    await_resource_convergence, connector_launch_config, require_three_backends, resource_baseline,
};
use super::declarations::{DOCKER_ENVIRONMENT, PREPARED_DATASET, PRIVATE_REST};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use super::static_catalog_placement::StaticRestCatalogs;
use super::task_evidence::assert_query_completed_across_boundary;
use crate::scenario::{ScenarioEnv, ScenarioEnvRequirement, ScenarioFixture, ScenarioObservation};
use novarocks_cluster_harness::RoleTarget;
#[path = "scan_statement_actor.rs"]
pub(super) mod scan_statement_actor;
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::preconfigured_catalog::{
    PreparedRoleCatalogDirectory, RoleCatalogFixture,
};
use novarocks_observation_markers::ObservationAction;
use scan_statement_actor::ScanActor;
use serde_json::Value;
use std::collections::BTreeMap;
use std::env;
use std::fs;
use std::io::{Read, Seek, SeekFrom};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(super) const FIXTURE_MANIFEST_INPUT: ScenarioEnv = ScenarioEnv::required_file(
    "NOVAROCKS_PAIMON_FIXTURE_MANIFEST",
    "published Paimon dataset manifest",
);
const FIXTURE_ENV_FILE_INPUT: ScenarioEnv = ScenarioEnv::new(
    "NOVA_ENV_REST_ENV_FILE",
    "file-content",
    ScenarioEnvRequirement::Optional,
    "REST machine publication override for the owned Paimon producer",
);
const FIXTURE_KIND: &str = "novarocks-paimon-read-v1";
const SPLIT_ACCEPTED: &str = novarocks_observation_markers::TASK_SPLIT_ASSIGNMENT_ACCEPTED;
const SPLIT_NO_MORE: &str = novarocks_observation_markers::TASK_SPLIT_NO_MORE;
const PAGE_SOURCE_OPEN: &str = novarocks_observation_markers::CONNECTOR_PAGE_SOURCE_OPEN;
const PAGE_SOURCE_CLOSE: &str = novarocks_observation_markers::CONNECTOR_PAGE_SOURCE_CLOSE;
pub(super) const PAIMON_S3_ACCESS_KEY: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_ACCESS_KEY_ID", "Paimon backend data access key");
pub(super) const PAIMON_S3_SECRET_KEY: ScenarioEnv =
    ScenarioEnv::required_value("AWS_S3_SECRET_ACCESS_KEY", "Paimon backend data secret key");
const ACCESS_KEY_ENV: &str = PAIMON_S3_ACCESS_KEY.input.name;
const SECRET_KEY_ENV: &str = PAIMON_S3_SECRET_KEY.input.name;
const SHARED_PAIMON_INPUTS: [ScenarioEnv; 3] = [
    FIXTURE_MANIFEST_INPUT,
    PAIMON_S3_ACCESS_KEY,
    PAIMON_S3_SECRET_KEY,
];
const FIXTURE_SETUP_TIMEOUT: Duration = Duration::from_secs(600);
const FIXTURE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(120);
const FIXTURE_PROCESS_POLL: Duration = Duration::from_millis(20);

mod cache;
mod hms;
mod pushdown;
mod read_faults;
mod scan_quota;
mod system_tables;

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(PaimonCatalogDiscovery),
        Box::new(hms::Metastore),
        Box::new(pushdown::Pushdown),
        Box::new(system_tables::SystemTables),
        Box::new(read_faults::Faults::default()),
        Box::new(PaimonReadData::default()),
        Box::new(PaimonSnapshotAndSchema::default()),
        Box::new(PaimonMergeFilterCorrectness::default()),
        Box::new(PaimonCancelAndBudget::default()),
        Box::new(PaimonUnsupportedAndBinding),
        Box::new(IcebergPaimonRead::default()),
    ]
}

struct PaimonCatalogDiscovery;

fn discovery_input() -> Result<(Fixture, &'static str)> {
    let input = FIXTURE_MANIFEST_INPUT.read()?;
    let manifest: Value = serde_json::from_slice(&fs::read(&input)?)?;
    let (stage, column) = match manifest["last_stage"].as_str() {
        Some("compacted") => ("compacted", "old_name"),
        Some("schema") => ("schema", "name"),
        _ => bail!("Paimon discovery requires a compacted or schema publication"),
    };
    let fixture = load_fixture(Path::new(&input), stage)?;
    verify_fixture(&fixture.root)?;
    Ok((fixture, column))
}

impl Scenario for PaimonCatalogDiscovery {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&SHARED_PAIMON_INPUTS)
    }
    fn name(&self) -> &'static str {
        "connector/paimon-catalog-discovery"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        paimon_launch_config(root, "paimon_catalog", &discovery_input()?.0, None)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let (_, column) = discovery_input()?;
        let mut session = connect(context, "open Paimon discovery session")?;
        for (sql, expected) in [
            ("SHOW SCHEMAS FROM paimon_catalog", "fixture"),
            ("SHOW TABLES FROM paimon_catalog.fixture", "append_rename"),
        ] {
            let rows = session.execute(sql)?.rows;
            ensure!(
                rows.iter().any(
                    |row| matches!(row.first(),Some(TrinoValue::Text(name)) if name == expected)
                ),
                "missing expected Paimon metadata in {sql}"
            );
        }
        let rows = session
            .execute("DESCRIBE paimon_catalog.fixture.append_rename")?
            .rows;
        let names = rows
            .iter()
            .map(|row| match row.first() {
                Some(TrinoValue::Text(name)) => Ok(name.as_str()),
                _ => bail!("DESCRIBE has no column name"),
            })
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            names == ["id", column],
            "wrong Paimon field order or rename"
        );
        let rows = session
            .execute("SELECT id FROM paimon_catalog.fixture.append_rename ORDER BY id")
            .and_then(paimon_integer_rows)?;
        ensure!(rows == [1, 2], "Paimon discovery lost rows");
        let orc = session
            .execute("SELECT id, value FROM paimon_catalog.fixture.unsupported_orc")
            .and_then(paimon_int_text)?;
        ensure!(
            orc == [(1, "orc".into())],
            "Paimon ORC rows differ from the oracle"
        );
        Ok(())
    }
}

#[derive(Default)]
struct PaimonReadData {
    intent: SqlIntentOwner,
}

fn reader_spec(sql: String, cluster_size: usize) -> StatementSpec {
    StatementSpec {
        sql,
        faults: vec![],
        observations: (0..cluster_size)
            .map(|index| (index, ObservationAction::ReaderMarker.as_str(), None))
            .collect(),
    }
}
fn read_data_sqls() -> Vec<String> {
    let catalog = "paimon_read_data";
    vec![
        format!(
            "SELECT id, value FROM {catalog}.fixture.append_none UNION ALL SELECT id, value FROM {catalog}.fixture.append_snappy UNION ALL SELECT id, value FROM {catalog}.fixture.append_zstd UNION ALL SELECT id, value FROM {catalog}.fixture.append_lz4 ORDER BY id"
        ),
        format!(
            "SELECT part, id, value FROM {catalog}.fixture.append_partitioned ORDER BY part, id"
        ),
        format!("SELECT count(*) FROM {catalog}.fixture.empty_append"),
        format!(
            "SELECT id FROM {catalog}.fixture.orders WHERE dt=DATE '2026-12-30' AND amount=10 ORDER BY id"
        ),
    ]
}

impl Scenario for PaimonReadData {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&SHARED_PAIMON_INPUTS)
            .with_observation(ScenarioObservation::Prelaunch("shared scan evidence"))
    }

    fn name(&self) -> &'static str {
        "connector/paimon-read-data"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        let fixture = load_shared_fixture("schema")?;
        let direct = fixture.catalog("paimon_direct", &fixture.endpoint);
        let mut launch =
            paimon_launch_config(scenario_root, "paimon_read_data", &fixture, Some(direct))?;
        super::connector::apply_reader_cache(scenario_root, &mut launch.config_overlay)?;
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(
            self.intent.freeze(
                read_data_sqls()
                    .into_iter()
                    .map(|sql| reader_spec(sql, cluster_size))
                    .collect(),
                &[],
                cluster_size,
                deadline,
            )?,
        ))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixture = load_shared_fixture("schema")?;
        verify_fixture(&fixture.root)?;
        let baseline = resource_baseline(context)?;
        let before = backend_logs(context)?;
        let mut control = connect(context, "connect Paimon read-data control session")?;

        let selected = self.intent.take(0)?;
        let codec_rows: Vec<(i64, String)> =
            selected_rows(context, &mut control, &selected, paimon_int_text)
                .context("read Paimon append tables across supported codecs")?;
        ensure!(
            codec_rows
                == [
                    (1, "none-a".to_string()),
                    (2, "none-b".to_string()),
                    (3, "none-c".to_string()),
                    (10, "snappy".to_string()),
                    (20, "zstd".to_string()),
                    (30, "lz4-raw".to_string()),
                ],
            "Paimon append/codec rows differ from the external oracle: {codec_rows:?}"
        );

        let selected = self.intent.take(1)?;
        let partitioned: Vec<(String, i64, String)> =
            selected_rows(context, &mut control, &selected, paimon_text_int_text)
                .context("read partitioned Paimon append table")?;
        ensure!(
            partitioned
                == [
                    ("east".to_string(), 1, "e1".to_string()),
                    ("east".to_string(), 2, "e2".to_string()),
                    ("east".to_string(), 4, "e4".to_string()),
                    ("north".to_string(), 5, "n5".to_string()),
                    ("west".to_string(), 3, "w3".to_string()),
                ],
            "partitioned Paimon rows differ from the external oracle: {partitioned:?}"
        );

        let selected = self.intent.take(2)?;
        let empty: Vec<i64> = selected_rows(context, &mut control, &selected, paimon_count)
            .context("read empty Paimon append table")?;
        ensure!(empty == [0], "empty Paimon table returned {empty:?}");

        let selected = self.intent.take(3)?;
        let rows = selected_rows(context, &mut control, &selected, paimon_integer_rows)?;
        ensure!(
            rows == [1, 1],
            "Paimon date filtering changed duplicate multiplicity"
        );
        cache::verify(context, &mut control)?;
        wait_for_distributed_reader_lifecycle(context, &before)?;
        await_resource_convergence(context, &baseline, "Paimon read-data queries")?;

        Ok(())
    }
}

#[derive(Default)]
struct PaimonSnapshotAndSchema {
    fixture: Mutex<Option<OwnedFixture>>,
    intent: SqlIntentOwner,
}

impl Scenario for PaimonSnapshotAndSchema {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivatePaimonWithSpark)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&[
                FIXTURE_ENV_FILE_INPUT,
                PAIMON_S3_ACCESS_KEY,
                PAIMON_S3_SECRET_KEY,
            ])
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "reader at the owned snapshot transition",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/paimon-snapshot-and-schema"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        let fixture = prepare_owned_fixture(scenario_root, "s1")?;
        let launch = paimon_launch_config(
            scenario_root,
            "paimon_snapshot",
            &load_fixture(&fixture.root.join("manifest.json"), "s1")?,
            None,
        )?;
        *self.fixture.lock().expect("Paimon fixture mutex poisoned") = Some(fixture);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![reader_spec(
                "SELECT count(*) FROM paimon_snapshot.fixture.append_none WHERE sleep(90)".into(),
                cluster_size,
            )],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let owned = self
            .fixture
            .lock()
            .expect("Paimon fixture mutex poisoned")
            .clone()
            .context("snapshot scenario has no prepared S1 fixture")?;
        let baseline = resource_baseline(context)?;
        let before = backend_logs(context)?;
        let mut control = connect(context, "connect Paimon snapshot control session")?;
        const CATALOG: &str = "paimon_snapshot";

        let selected = self.intent.take(0)?;
        let held = start_query(context, selected)?;
        let operation = (|| -> Result<()> {
            wait_for_new_marker(context, &before, PAGE_SOURCE_OPEN, &held.done)?;
            context.action("observed the S1 Paimon page source before external S2 publication");

            let (advance_tx, advance_done) = mpsc::sync_channel(1);
            let advance_fixture = owned.clone();
            let fixture_deadline = context.deadline();
            let advance_thread = thread::spawn(move || -> Result<()> {
                advance_tx
                    .send(advance_owned_fixture(
                        &advance_fixture,
                        "s2",
                        fixture_deadline,
                    ))
                    .context("publish S2 fixture advance result")?;
                Ok(())
            });
            let advancement = (|| -> Result<()> {
                wait_for_owned_fixture_stage(context, &owned.root, "s2", &advance_done)
                    .context("external Paimon S2 fixture publication")?;
                match held.done.try_recv() {
                    Err(mpsc::TryRecvError::Empty) => {}
                    Ok(outcome) => {
                        let rows = outcome
                            .context("S1 query failed before the S2 snapshot was published")?;
                        bail!("S1 query completed before the S2 snapshot was published: {rows:?}");
                    }
                    Err(mpsc::TryRecvError::Disconnected) => {
                        bail!("S1 Paimon query actor disconnected before S2 publication");
                    }
                }
                advance_done
                    .recv_timeout(context.remaining("finish S2 fixture verification")?)
                    .context(
                        "external Paimon S2 fixture verification exceeded the scenario deadline",
                    )?
            })();
            scan_statement_actor::combine(advancement, scan_statement_actor::join(advance_thread))?;
            let s1 = held
                .done
                .recv_timeout(context.remaining("await frozen S1 query")?)
                .context("frozen S1 query did not complete before the scenario deadline")?
                .context("frozen S1 query failed")?;
            ensure!(
                s1 == [2],
                "in-flight S1 query observed another snapshot: {s1:?}"
            );

            let s2: Vec<i64> = control
                .execute(format!(
                    "SELECT id FROM {CATALOG}.fixture.append_none ORDER BY id"
                ))
                .and_then(paimon_integer_rows)
                .context("read newly published Paimon S2")?;
            ensure!(s2 == [1, 2, 3], "fresh query did not observe S2: {s2:?}");

            for (stage, field) in [("compacted", "old_name"), ("schema", "name")] {
                advance_owned_fixture(&owned, stage, context.deadline())?;
                verify_fixture(&owned.root)?;
                let rows = control
                    .execute(format!(
                        "SELECT id, {field} FROM {CATALOG}.fixture.append_rename ORDER BY id"
                    ))
                    .and_then(paimon_int_text)?;
                ensure!(
                    rows == [(1, "before-a".into()), (2, "before-b".into())],
                    "Paimon rename changed prior rows at {stage}"
                );
            }
            system_tables::history(&mut control, CATALOG, &owned.root)?;
            context.remaining("read Paimon schema after external fixture advance")?;
            let evolved: Vec<(i64, String, Option<String>)> = control
                .execute(format!(
                    "SELECT id, name, added FROM {CATALOG}.fixture.schema_evolution ORDER BY id"
                ))
                .and_then(paimon_int_text_optional)
                .context("read current Paimon schema over historical files")?;
            ensure!(
                evolved
                    == [
                        (1, "after-a".to_string(), Some("added-a".to_string())),
                        (2, "before-b".to_string(), None),
                        (3, "after-c".to_string(), Some("added-c".to_string())),
                    ],
                "Paimon field-ID schema evolution differs from the oracle: {evolved:?}"
            );

            await_resource_convergence(context, &baseline, "Paimon snapshot/schema reads")?;

            Ok(())
        })();
        held.settle(context, operation)
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .expect("Paimon fixture mutex poisoned")
            .take();
        if let Some(fixture) = fixture {
            cleanup_owned_fixture(&fixture)?;
        }
        Ok(())
    }
}

#[derive(Default)]
struct PaimonMergeFilterCorrectness {
    fixture: Mutex<Option<OwnedFixture>>,
}

impl Scenario for PaimonMergeFilterCorrectness {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivatePaimonWithSpark)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&[
                FIXTURE_ENV_FILE_INPUT,
                PAIMON_S3_ACCESS_KEY,
                PAIMON_S3_SECRET_KEY,
            ])
            .with_environment(DOCKER_ENVIRONMENT)
    }

    fn name(&self) -> &'static str {
        "connector/paimon-merge-filter-correctness"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        let fixture = prepare_owned_fixture(scenario_root, "s2")?;
        let root = fixture.root.clone();
        *self.fixture.lock().expect("Paimon fixture mutex poisoned") = Some(fixture);
        paimon_launch_config(
            scenario_root,
            "paimon_merge",
            &load_fixture(&root.join("manifest.json"), "s2")?,
            None,
        )
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixture = self
            .fixture
            .lock()
            .expect("Paimon fixture mutex poisoned")
            .clone()
            .context("missing merge fixture")?;
        let baseline = resource_baseline(context)?;
        let mut control = connect(context, "connect Paimon merge control session")?;
        for stage in ["s2", "compacted"] {
            if stage == "compacted" {
                advance_owned_fixture(&fixture, stage, context.deadline())?;
            }
            load_fixture(&fixture.root.join("manifest.json"), stage)?;
            verify_fixture(&fixture.root)?;
            context.action(format!("check merged rows at {stage}"));
            check_merged_rows(&mut control)?;
            await_resource_convergence(context, &baseline, "Paimon merge/filter reads")?;
        }
        Ok(())
    }
    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .expect("Paimon fixture mutex poisoned")
            .take();
        if let Some(fixture) = fixture {
            cleanup_owned_fixture(&fixture)?;
        }
        Ok(())
    }
}

fn check_merged_rows(control: &mut SqlSession) -> Result<()> {
    const CATALOG: &str = "paimon_merge";
    let compacted: Vec<(i64, i64, String)> = control
        .execute(format!(
            "SELECT id, metric, note FROM {CATALOG}.fixture.pk_default ORDER BY id"
        ))
        .and_then(paimon_int_int_text)
        .context("read compacted deduplicate Paimon table")?;
    ensure!(
        compacted
            == [
                (1, 21, "new-a".to_string()),
                (2, 22, "new-b".to_string()),
                (4, 40, "new-d".to_string()),
            ],
        "compacted deduplicate result differs from the oracle: {compacted:?}"
    );

    let uncompact: Vec<(i64, i64, String)> = control
        .execute(format!(
            "SELECT id, metric, note FROM {CATALOG}.fixture.pk_dynamic ORDER BY id"
        ))
        .and_then(paimon_int_int_text)
        .context("read uncompact dynamic-bucket deduplicate Paimon table")?;
    ensure!(
        uncompact
            == [
                (101, 1111, "d101-new".to_string()),
                (102, 1020, "d102".to_string()),
                (103, 1030, "d103".to_string()),
                (104, 1040, "d104".to_string()),
                (105, 1050, "d105".to_string()),
            ],
        "uncompact deduplicate result differs from the oracle: {uncompact:?}"
    );

    let sequence: Vec<(i64, i64, String)> = control
        .execute(format!(
            "SELECT id, seq, value FROM {CATALOG}.fixture.pk_sequence ORDER BY id"
        ))
        .and_then(paimon_int_int_text)
        .context("read sequence-field Paimon table")?;
    ensure!(
        sequence
            == [
                (1, 11, "seq-11".to_string()),
                (3, 1, "seq-1".to_string()),
                (4, 7, "equal-second".to_string()),
                (5, 10, "early-higher".to_string()),
            ],
        "sequence-field winners differ from the oracle: {sequence:?}"
    );

    let filtered: Vec<(i64, i64)> = control
        .execute(format!(
            "SELECT id, metric FROM {CATALOG}.fixture.pk_dynamic \
                 WHERE (id = 101 OR id = 105) AND metric >= 1050 ORDER BY id LIMIT 2"
        ))
        .and_then(paimon_int_int)
        .context("apply engine predicate and limit after Paimon merge")?;
    ensure!(
        filtered == [(101, 1111), (105, 1050)],
        "filter/limit changed merged Paimon rows: {filtered:?}"
    );
    let deleted: Vec<i64> = control
        .execute(format!(
            "SELECT count(*) FROM {CATALOG}.fixture.pk_all_deleted"
        ))
        .and_then(paimon_integer_rows)
        .context("read all-deleted Paimon key group")?;
    ensure!(
        deleted == [0],
        "deleted Paimon keys were resurrected: {deleted:?}"
    );

    let visible = control
        .execute(format!(
            "SELECT id,amount FROM {CATALOG}.fixture.orders_change ORDER BY id"
        ))
        .and_then(paimon_int_int)?;
    ensure!(
        visible == [(1, 50), (3, 10)],
        "stale or deleted order: {visible:?}"
    );
    let amounts = control
        .execute(format!(
            "SELECT amount FROM {CATALOG}.fixture.orders_change ORDER BY amount"
        ))
        .and_then(paimon_integer_rows)?;
    ensure!(amounts == [10, 50], "projection lost change history");
    let totals = control
        .execute(format!(
            "SELECT count(*),sum(amount) FROM {CATALOG}.fixture.orders_change"
        ))
        .and_then(paimon_int_int)?;
    ensure!(totals == [(2, 60)], "aggregate included stale data");
    let keys = control
        .execute(format!(
            "SELECT id FROM {CATALOG}.fixture.orders_change WHERE amount=10"
        ))
        .and_then(paimon_integer_rows)?;
    ensure!(keys == [3], "non-key predicate resurrected an order");
    let lower = control
        .execute(format!(
            "SELECT count(*) FROM {CATALOG}.fixture.pk_sequence WHERE id=5 AND value='late-lower'"
        ))
        .and_then(paimon_count)?;
    ensure!(lower == [0], "late lower sequence became visible");
    let higher = control
        .execute(format!(
            "SELECT id,value FROM {CATALOG}.fixture.pk_sequence WHERE id=5"
        ))
        .and_then(paimon_int_text)?;
    ensure!(
        higher == [(5, "early-higher".into())],
        "missing hidden sequence input"
    );
    Ok(())
}

#[derive(Default)]
struct PaimonCancelAndBudget {
    intent: SqlIntentOwner,
}

impl Scenario for PaimonCancelAndBudget {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "paimon",
            secondary: &["query.cancel"],
        }
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        super::query_concurrency::quota_inputs(
            crate::scenario::ScenarioDeclaration::container(file!())
                .with_workers(super::connector::ACCEPTANCE_WORKERS)
                .with_fixture(ScenarioFixture::PublishedDataset)
                .with_heavy(PREPARED_DATASET)
                .with_environment(&SHARED_PAIMON_INPUTS)
                .with_observation(ScenarioObservation::Prelaunch(
                    "reader for the canceled scan",
                )),
        )
    }

    fn name(&self) -> &'static str {
        "connector/paimon-cancel-and-budget"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = paimon_launch_config(
            scenario_root,
            "paimon_cancel",
            &load_shared_fixture("schema")?,
            None,
        )?;
        launch.role_template_dir = Some(scan_quota::template(scenario_root)?);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![reader_spec(
                "SELECT count(*) FROM paimon_cancel.fixture.split_scale WHERE sleep(60)".into(),
                cluster_size,
            )],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let before = backend_logs(context)?;
        let mut control = connect(context, "connect Paimon cancellation control session")?;
        const CATALOG: &str = "paimon_cancel";

        let target = start_query(context, self.intent.take(0)?)?;
        let operation = (|| -> Result<()> {
            let client_query_id = &target.client_query_id;
            context.action(format!("cancel exact Paimon query {client_query_id}"));
            wait_for_new_marker(context, &before, PAGE_SOURCE_OPEN, &target.done)?;
            target
                .cancel()
                .context("cancel active Paimon query through its original DELETE")?;
            let error = target
                .done
                .recv_timeout(context.remaining("await Paimon query cancellation")?)
                .context("cancelled Paimon query did not terminate")?
                .expect_err("cancelled Paimon query unexpectedly succeeded");
            if !matches!(&error, StatementFailure::Trino(error) if error.error_code == 3 && error.error_name == "USER_CANCELED" && error.error_type == "USER_ERROR")
            {
                return Err(anyhow::Error::new(error)
                    .context("expected Trino cancellation 3 USER_CANCELED USER_ERROR"));
            }

            let budget_error = control
                .execute(format!(
                    "WITH SESSION query_max_memory_per_node = '1B' SELECT * \
                 FROM {CATALOG}.fixture.split_scale"
                ))
                .expect_err("one-byte query memory budget must reject the Paimon read");
            if !(matches!(&budget_error, StatementFailure::Trino(_))
                && budget_error
                    .to_string()
                    .to_ascii_lowercase()
                    .contains("memory"))
            {
                return Err(anyhow::Error::new(budget_error)
                    .context("low-budget Paimon read failed for another reason"));
            }

            wait_for_balanced_page_sources(context, &before)?;
            await_resource_convergence(
                context,
                &baseline,
                "Paimon cancellation and budget refusal",
            )?;

            Ok(())
        })();
        target.settle(context, operation)?;
        scan_quota::verify(context)
    }
}

struct PaimonUnsupportedAndBinding;

impl Scenario for PaimonUnsupportedAndBinding {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedDataset)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&SHARED_PAIMON_INPUTS)
    }

    fn name(&self) -> &'static str {
        "connector/paimon-unsupported-and-binding"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, scenario_root: &Path) -> Result<ScenarioLaunchConfig> {
        paimon_launch_config(
            scenario_root,
            "paimon_reject",
            &load_shared_fixture("schema")?,
            None,
        )
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixture = load_shared_fixture("schema")?;
        verify_fixture(&fixture.root)?;
        let mut control = connect(context, "connect Paimon rejection control session")?;
        const CATALOG: &str = "paimon_reject";

        expect_error_any(
            control
                .execute(format!(
                    "INSERT INTO {CATALOG}.fixture.pk_default VALUES (9, 9, 'forbidden')"
                ))
                .map(|_| ()),
            &[
                "no distributed write capability",
                "no active mutation binding",
            ],
            "Paimon INSERT",
        )?;
        expect_error_any(
            control
                .execute(format!("CREATE TABLE {CATALOG}.fixture.forbidden (id INT)"))
                .map(|_| ()),
            &[
                "no catalog mutation capability",
                "no active mutation binding",
                "does not support",
            ],
            "Paimon CREATE TABLE",
        )?;
        expect_error_any(
            control
                .execute(format!(
                    "ALTER TABLE {CATALOG}.fixture.pk_default EXECUTE optimize"
                ))
                .map(|_| ()),
            &[
                "no metadata maintenance capability",
                "no active metadata maintenance binding",
            ],
            "Paimon OPTIMIZE",
        )?;
        expect_error_any(
            control
                .execute(format!("ANALYZE {CATALOG}.fixture.pk_default"))
                .map(|_| ()),
            &["no statistics capability", "no active statistics binding"],
            "Paimon ANALYZE",
        )?;

        for (table, expected) in [
            ("unsupported_orc", vec![(1, String::from("orc"))]),
            ("unsupported_avro_data", vec![(1, "avro".into())]),
            ("unsupported_dv", vec![(1, "new".into()), (2, "dv2".into())]),
            ("pk_first", vec![(1, "first".into()), (2, "second".into())]),
        ] {
            let rows = control
                .execute(format!(
                    "SELECT id,value FROM {CATALOG}.fixture.{table} ORDER BY id"
                ))
                .and_then(paimon_int_text)?;
            ensure!(rows == expected, "{table} did not match its oracle");
        }
        let aggregate = control
            .execute(format!(
                "SELECT id,metric FROM {CATALOG}.fixture.unsupported_aggregation"
            ))
            .and_then(paimon_int_int)?;
        ensure!(
            aggregate == [(1, 3)],
            "aggregate merge engine output differs"
        );
        for table in ["unsupported_nested", "unsupported_timestamp_ltz"] {
            expect_error_any(
                control.execute(format!("SELECT * FROM {CATALOG}.fixture.{table}")),
                &[
                    "unsupported paimon read layout",
                    "paimon requires a supported ordinary",
                ],
                table,
            )?;
        }

        // An independent FE preparation exercises the invalid binding while
        // the original read-only catalog remains installed.
        let invalid = RoleCatalogFixture {
            name: "paimon_bad_binding".into(),
            properties: BTreeMap::from([
                ("connector.name".into(), "paimon".into()),
                ("paimon.catalog.type".into(), "rest".into()),
                ("warehouse".into(), fixture.warehouse.clone()),
            ]),
            extension: None,
            trino_compatible: false,
        };
        let invalid = PreparedRoleCatalogDirectory::prepare(
            &context.scenario_root().join("paimon-invalid-catalog"),
            &[invalid],
        )?;
        let mut launch = ScenarioLaunchConfig::default();
        invalid.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        match context.launch_peer_cluster("paimon-invalid-binding", launch) {
            Err(error) => ensure!(
                format!("{error:#}").contains("paimon.catalog.type must be filesystem"),
                "invalid Paimon binding produced a different preparation diagnostic: {error:#}"
            ),
            Ok(mut cluster) => {
                cluster.shutdown()?;
                bail!("invalid Paimon binding unexpectedly prepared");
            }
        }
        verify_fixture(&fixture.root)?;

        Ok(())
    }
}

#[derive(Default)]
struct IcebergPaimonRead {
    intent: SqlIntentOwner,
    rest_catalogs: StaticRestCatalogs,
}

fn cross_connector_sql() -> String {
    "SELECT p.id, CAST(p.amount AS VARCHAR), i.label FROM paimon_cross.fixture.orders p JOIN iceberg_cross.fixture.dim i ON p.id = i.id ORDER BY p.id".into()
}

impl Scenario for IcebergPaimonRead {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(super::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PublishedDatasetWithPrivateLocalWarehouseRest)
            .with_heavy(PRIVATE_REST)
            .with_environment(&SHARED_PAIMON_INPUTS)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "original mixed-connector distributed scan",
            ))
    }

    fn name(&self) -> &'static str {
        "connector/iceberg-paimon-read"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config_until(
        &self,
        root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let fixture = load_shared_fixture("schema")?;
        let iceberg =
            self.rest_catalogs
                .catalog(root, deadline, "iceberg_cross", "iceberg-paimon-read")?;
        paimon_launch_config(root, "paimon_cross", &fixture, Some(iceberg))
    }

    fn teardown(&self) -> Result<()> {
        self.rest_catalogs.shutdown()
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        Ok(Some(self.intent.freeze(
            vec![StatementSpec {
                sql: cross_connector_sql(),
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|index| (index, ObservationAction::TaskProtocol.as_str(), None))
                    .collect(),
            }],
            &[],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = resource_baseline(context)?;
        let mut control = connect(context, "connect Iceberg/Paimon control session")?;
        const ICEBERG: &str = "iceberg_cross";

        control
            .execute(format!("CREATE SCHEMA {ICEBERG}.fixture"))
            .map(|_| ())
            .context("create Iceberg cross-connector database")?;
        control
            .execute(format!(
                "CREATE TABLE {ICEBERG}.fixture.dim (id BIGINT, label VARCHAR)"
            ))
            .map(|_| ())
            .context("create Iceberg cross-connector table")?;
        control
            .execute(format!(
                "INSERT INTO {ICEBERG}.fixture.dim VALUES (1, 'ice-a'), (4, 'ice-d'), (9, 'ice-x')"
            ))
            .map(|_| ())
            .context("write Iceberg cross-connector rows")?;

        let selected = self.intent.take(0)?;
        let (joined_result, observation) = run_selected(context, &mut control, &selected)?;
        let joined: Vec<(i64, String, String)> = paimon_int_text_text(joined_result)
            .context("join Paimon and Iceberg through one query")?;
        ensure!(
            joined
                == [
                    (1, "10".to_string(), "ice-a".to_string()),
                    (1, "10".to_string(), "ice-a".to_string()),
                    (4, "10".to_string(), "ice-d".to_string()),
                ],
            "cross-connector join returned {joined:?}"
        );

        let deadline = context.deadline();
        let snapshot = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        assert_query_completed_across_boundary(context, &snapshot, "Iceberg/Paimon join")?;
        await_resource_convergence(context, &baseline, "Iceberg/Paimon join")?;
        control
            .execute(format!("DROP TABLE {ICEBERG}.fixture.dim"))
            .map(|_| ())
            .context("drop Iceberg cross-connector table")?;

        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(super) struct Fixture {
    root: PathBuf,
    warehouse: String,
    /// Object-store endpoint the catalog reads through; a scenario may point
    /// it at a proxy in front of the same store.
    pub(super) endpoint: String,
    region: String,
}

impl Fixture {
    pub(super) fn catalog(&self, name: &str, endpoint: &str) -> RoleCatalogFixture {
        dormant_paimon_catalog(
            name,
            &self.warehouse,
            endpoint,
            &self.region,
            ACCESS_KEY_ENV,
            SECRET_KEY_ENV,
        )
    }

    pub(super) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub(super) fn region(&self) -> &str {
        &self.region
    }
}

#[derive(Clone, Debug)]
struct OwnedFixture {
    root: PathBuf,
    run_id: String,
    env_file: PathBuf,
}

#[derive(Clone, Copy)]
enum PaimonColumn {
    Integer,
    Text,
}
fn paimon_shape(
    result: &StatementResult,
    expected: &[PaimonColumn],
) -> std::result::Result<(), StatementFailure> {
    if !result.is_result_set()
        || result.columns.len() != expected.len()
        || result
            .columns
            .iter()
            .zip(expected)
            .any(|(column, expected)| match expected {
                PaimonColumn::Integer => {
                    !matches!(
                        column.type_signature.raw_type.as_str(),
                        "tinyint" | "smallint" | "integer" | "bigint"
                    ) || !column.type_signature.arguments.is_empty()
                }
                PaimonColumn::Text => column.type_signature.raw_type != "varchar",
            })
    {
        return Err(StatementFailure::Protocol(format!(
            "Paimon result changed its declared tuple shape: {:?}",
            result.columns
        )));
    }
    Ok(())
}
fn paimon_integer_rows(result: StatementResult) -> std::result::Result<Vec<i64>, StatementFailure> {
    sql::integer_column(&result)
        .map_err(|error| StatementFailure::Protocol(format!("Paimon integer rows: {error:#}")))
}
fn paimon_count(result: StatementResult) -> std::result::Result<Vec<i64>, StatementFailure> {
    if result.columns.len() != 1 || result.columns[0].type_signature.raw_type != "bigint" {
        return Err(StatementFailure::Protocol(
            "Paimon COUNT must be one declared BIGINT".into(),
        ));
    }
    paimon_integer_rows(result)
}
fn paimon_optional_text(
    value: &TrinoValue,
) -> std::result::Result<Option<String>, StatementFailure> {
    match value {
        TrinoValue::Null => Ok(None),
        TrinoValue::Text(value) => Ok(Some(value.clone())),
        _ => Err(StatementFailure::Protocol(format!(
            "Paimon expected nullable Text: {value:?}"
        ))),
    }
}
fn paimon_int_text(
    result: StatementResult,
) -> std::result::Result<Vec<(i64, String)>, StatementFailure> {
    paimon_shape(&result, &[PaimonColumn::Integer, PaimonColumn::Text])?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(a), TrinoValue::Text(b)] => Ok((*a, b.clone())),
            _ => Err(StatementFailure::Protocol(format!(
                "Paimon tuple cell mismatch: {row:?}"
            ))),
        })
        .collect()
}
fn paimon_text_int_text(
    result: StatementResult,
) -> std::result::Result<Vec<(String, i64, String)>, StatementFailure> {
    paimon_shape(
        &result,
        &[
            PaimonColumn::Text,
            PaimonColumn::Integer,
            PaimonColumn::Text,
        ],
    )?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [
                TrinoValue::Text(a),
                TrinoValue::Integer(b),
                TrinoValue::Text(c),
            ] => Ok((a.clone(), *b, c.clone())),
            _ => Err(StatementFailure::Protocol(format!(
                "Paimon tuple cell mismatch: {row:?}"
            ))),
        })
        .collect()
}
fn paimon_int_text_optional(
    result: StatementResult,
) -> std::result::Result<Vec<(i64, String, Option<String>)>, StatementFailure> {
    paimon_shape(
        &result,
        &[
            PaimonColumn::Integer,
            PaimonColumn::Text,
            PaimonColumn::Text,
        ],
    )?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(a), TrinoValue::Text(b), c] => {
                Ok((*a, b.clone(), paimon_optional_text(c)?))
            }
            _ => Err(StatementFailure::Protocol(format!(
                "Paimon tuple cell mismatch: {row:?}"
            ))),
        })
        .collect()
}
fn paimon_int_int_text(
    result: StatementResult,
) -> std::result::Result<Vec<(i64, i64, String)>, StatementFailure> {
    paimon_shape(
        &result,
        &[
            PaimonColumn::Integer,
            PaimonColumn::Integer,
            PaimonColumn::Text,
        ],
    )?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [
                TrinoValue::Integer(a),
                TrinoValue::Integer(b),
                TrinoValue::Text(c),
            ] => Ok((*a, *b, c.clone())),
            _ => Err(StatementFailure::Protocol(format!(
                "Paimon tuple cell mismatch: {row:?}"
            ))),
        })
        .collect()
}
fn paimon_int_int(
    result: StatementResult,
) -> std::result::Result<Vec<(i64, i64)>, StatementFailure> {
    paimon_shape(&result, &[PaimonColumn::Integer, PaimonColumn::Integer])?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Integer(a), TrinoValue::Integer(b)] => Ok((*a, *b)),
            _ => Err(StatementFailure::Protocol(format!(
                "Paimon tuple cell mismatch: {row:?}"
            ))),
        })
        .collect()
}
fn paimon_int_text_text(
    result: StatementResult,
) -> std::result::Result<Vec<(i64, String, String)>, StatementFailure> {
    paimon_shape(
        &result,
        &[
            PaimonColumn::Integer,
            PaimonColumn::Text,
            PaimonColumn::Text,
        ],
    )?;
    result
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [
                TrinoValue::Integer(a),
                TrinoValue::Text(b),
                TrinoValue::Text(c),
            ] => Ok((*a, b.clone(), c.clone())),
            _ => Err(StatementFailure::Protocol(format!(
                "Paimon tuple cell mismatch: {row:?}"
            ))),
        })
        .collect()
}

fn run_selected(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    selected: &SelectedStatement,
) -> Result<(
    StatementResult,
    novarocks_cluster_harness::QueryLifecycleStatementObservation,
)> {
    let deadline = context.deadline();
    let pending = session.submit(&selected.sql)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = session.run_pending(pending);
    let cancelled = if matches!(&result,Err(error)if !matches!(error,StatementFailure::Trino(_))) {
        cancel.delete(deadline).map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    let result = match result {
        Ok(result) => scan_statement_actor::combine(Ok(result), cancelled),
        Err(primary) => scan_statement_actor::combine(Err(anyhow::Error::new(primary)), cancelled),
    };
    match result {
        Ok(result) => Ok((result, observation)),
        Err(primary) => {
            let drained = context
                .handle()
                .drain_query_lifecycle_statement_binding(&observation, deadline);
            scan_statement_actor::combine(Err(primary), drained)
        }
    }
}
fn selected_rows<T>(
    context: &mut ScenarioContext,
    session: &mut SqlSession,
    selected: &SelectedStatement,
    decode: impl FnOnce(StatementResult) -> std::result::Result<T, StatementFailure>,
) -> Result<T> {
    let (result, observation) = run_selected(context, session, selected)?;
    let result = decode(result).map_err(anyhow::Error::from);
    let deadline = context.deadline();
    let drained = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    scan_statement_actor::combine(result, drained)
}

type QueryActor = ScanActor<Vec<i64>>;

/// Both roles resolve their own storage references from the static declaration.
pub(super) fn dormant_paimon_catalog(
    name: &str,
    warehouse: &str,
    endpoint: &str,
    region: &str,
    access_key_env: &str,
    secret_key_env: &str,
) -> RoleCatalogFixture {
    RoleCatalogFixture {
        name: name.to_owned(),
        properties: BTreeMap::from([
            ("connector.name".into(), "paimon".into()),
            ("paimon.catalog.type".into(), "filesystem".into()),
            ("warehouse".into(), warehouse.into()),
            ("s3.endpoint".into(), endpoint.into()),
            ("s3.region".into(), region.into()),
            ("fs.s3.enabled".into(), "true".into()),
            ("s3.path-style-access".into(), "true".into()),
            (
                "s3.aws-access-key".into(),
                format!("${{ENV:{access_key_env}}}"),
            ),
            (
                "s3.aws-secret-key".into(),
                format!("${{ENV:{secret_key_env}}}"),
            ),
        ]),
        extension: None,
        trino_compatible: false,
    }
}

fn read_paimon_credential(input: ScenarioEnv) -> Result<String> {
    input
        .read()?
        .into_string()
        .map_err(|_| anyhow::anyhow!("Paimon fixture {} must be UTF-8", input.input.name))
}

fn paimon_launch_config(
    root: &Path,
    name: &str,
    fixture: &Fixture,
    iceberg: Option<RoleCatalogFixture>,
) -> Result<ScenarioLaunchConfig> {
    let access = read_paimon_credential(PAIMON_S3_ACCESS_KEY)?;
    let secret = read_paimon_credential(PAIMON_S3_SECRET_KEY)?;
    ensure!(
        !access.is_empty() && !secret.is_empty(),
        "Paimon fixture object-store credentials must be nonempty"
    );
    paimon_launch_config_with_credentials(root, name, fixture, access, secret, iceberg)
}

fn paimon_launch_config_with_credentials(
    root: &Path,
    name: &str,
    fixture: &Fixture,
    access: String,
    secret: String,
    iceberg: Option<RoleCatalogFixture>,
) -> Result<ScenarioLaunchConfig> {
    let mut launch = connector_launch_config();
    for child in [
        &mut launch.child_environment.fe,
        &mut launch.child_environment.be,
    ] {
        child.insert(ACCESS_KEY_ENV.to_owned(), access.clone());
        child.insert(SECRET_KEY_ENV.to_owned(), secret.clone());
    }
    let mut catalogs = vec![fixture.catalog(name, &fixture.endpoint)];
    if name == "paimon_read_data" {
        catalogs[0]
            .properties
            .insert("fs.cache.enabled".into(), "true".into());
    }
    catalogs.extend(iceberg);
    for (target, role) in [(RoleTarget::Fe, "fe"), (RoleTarget::AllBe, "be")] {
        PreparedRoleCatalogDirectory::prepare(
            &root.join(format!("paimon-catalogs-{role}")),
            &catalogs,
        )?
        .apply_to_overlay(&mut launch.config_overlay, target);
    }
    Ok(launch)
}

fn connect(context: &ScenarioContext, operation: &str) -> Result<SqlSession> {
    context.remaining(operation)?;
    SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())
        .map_err(Into::into)
}

pub(super) fn load_shared_fixture(expected_stage: &str) -> Result<Fixture> {
    load_fixture(Path::new(&FIXTURE_MANIFEST_INPUT.read()?), expected_stage)
}

fn load_fixture(path: &Path, expected_stage: &str) -> Result<Fixture> {
    let raw = fs::read_to_string(path)
        .with_context(|| format!("read Paimon fixture manifest {}", path.display()))?;
    let value: Value = serde_json::from_str(&raw)
        .with_context(|| format!("decode Paimon fixture manifest {}", path.display()))?;
    ensure!(
        value.get("fixture_kind").and_then(Value::as_str) == Some(FIXTURE_KIND)
            && value.get("publication_version").and_then(Value::as_u64) == Some(2),
        "{} is not a Paimon publication v2",
        path.display()
    );
    ensure!(
        value.get("last_stage").and_then(Value::as_str) == Some(expected_stage),
        "{} has stage {:?}, expected {expected_stage}",
        path.display(),
        value.get("last_stage")
    );
    ensure!(
        value.get("secret_scan").and_then(Value::as_str) == Some("passed"),
        "Paimon fixture did not pass its secret scan"
    );
    let catalog = value
        .get("catalog")
        .and_then(Value::as_object)
        .context("Paimon fixture manifest has no catalog object")?;
    ensure!(
        catalog.get("type").and_then(Value::as_str) == Some("filesystem"),
        "Paimon fixture is not a Filesystem Catalog"
    );
    let bindings = catalog
        .get("credential_bindings")
        .and_then(Value::as_object)
        .context("Paimon fixture has no credential bindings")?;
    let metadata_binding = bindings
        .get("object_store_metadata")
        .and_then(Value::as_object)
        .context("Paimon fixture has no object-store metadata binding")?;
    let data_binding = bindings
        .get("object_store_data")
        .and_then(Value::as_object)
        .context("Paimon fixture has no object-store data binding")?;
    ensure!(
        metadata_binding
            .get("consumer_role")
            .and_then(Value::as_str)
            == Some("frontend"),
        "Paimon metadata credential binding is not frontend-owned"
    );
    ensure!(
        data_binding.get("consumer_role").and_then(Value::as_str) == Some("backend"),
        "Paimon data credential binding is not backend-owned"
    );
    let credential_name = required_map_string(metadata_binding, "name")?;
    let credential_generation = required_map_string(metadata_binding, "generation")?;
    ensure!(
        required_map_string(data_binding, "name")? == credential_name
            && required_map_string(data_binding, "generation")? == credential_generation,
        "Paimon metadata and data bindings must use the same fixture credential generation"
    );
    let root = path
        .parent()
        .context("Paimon fixture manifest has no parent directory")?
        .to_path_buf();
    ensure!(
        root.join("READY").is_file(),
        "Paimon fixture READY is missing"
    );
    Ok(Fixture {
        root,
        warehouse: required_string(&value, "warehouse_uri")?,
        endpoint: required_map_string(catalog, "endpoint")?,
        region: required_map_string(catalog, "region")?,
    })
}

fn required_string(value: &Value, key: &str) -> Result<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .with_context(|| format!("Paimon fixture manifest is missing {key}"))
}

fn required_map_string(value: &serde_json::Map<String, Value>, key: &str) -> Result<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .with_context(|| format!("Paimon fixture manifest is missing catalog.{key}"))
}

fn verify_fixture(root: &Path) -> Result<()> {
    let output = Command::new("python3")
        .arg(fixture_script())
        .arg("verify")
        .arg("--output-dir")
        .arg(root)
        .output()
        .with_context(|| format!("run Paimon fixture verification for {}", root.display()))?;
    ensure!(
        output.status.success(),
        "Paimon fixture verification failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

fn prepare_owned_fixture(scenario_root: &Path, stage: &str) -> Result<OwnedFixture> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let fixture = OwnedFixture {
        root: scenario_root.join("paimon-fixture"),
        run_id: format!("pai2-stage-{}-{now:x}", std::process::id()),
        env_file: fixture_env_file(),
    };
    if let Err(error) =
        advance_owned_fixture(&fixture, stage, Instant::now() + FIXTURE_SETUP_TIMEOUT)
    {
        let cleanup = cleanup_owned_fixture(&fixture);
        return Err(match cleanup {
            Ok(()) => error,
            Err(cleanup) => error.context(format!("Paimon setup cleanup also failed: {cleanup:#}")),
        });
    }
    Ok(fixture)
}

fn advance_owned_fixture(fixture: &OwnedFixture, stage: &str, deadline: Instant) -> Result<()> {
    let mut command = Command::new(fixture_prepare_script());
    command
        .arg("--env-file")
        .arg(&fixture.env_file)
        .arg("--run-id")
        .arg(&fixture.run_id)
        .arg("--output-dir")
        .arg(&fixture.root)
        .arg("--stop-after")
        .arg(stage);
    run_external_fixture_until(command, &fixture.root, stage, deadline)
}

/// External fixture work consumes the caller's remaining deadline. Captures
/// are files so a descendant cannot keep a timed-out parent's pipe open.
fn run_external_fixture_until(
    mut command: Command,
    root: &Path,
    stage: &str,
    deadline: Instant,
) -> Result<()> {
    ensure!(
        Instant::now() < deadline,
        "external Paimon {stage} fixture has no remaining deadline"
    );
    fs::create_dir_all(root).context("create Paimon fixture command capture directory")?;
    let stdout = fs::File::create(root.join(format!("advance-{stage}.stdout")))?;
    let stderr = fs::File::create(root.join(format!("advance-{stage}.stderr")))?;
    command.stdin(Stdio::null()).stdout(stdout).stderr(stderr);
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command
        .spawn()
        .with_context(|| format!("start external Paimon {stage} fixture"))?;
    let status = loop {
        if let Some(status) = child
            .try_wait()
            .with_context(|| format!("wait for external Paimon {stage} fixture"))?
        {
            break status;
        }
        if Instant::now() >= deadline {
            #[cfg(unix)]
            {
                let group = format!("-{}", child.id());
                let _ = Command::new("/bin/kill")
                    .args(["-TERM", "--", &group])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
                thread::sleep(Duration::from_millis(100));
                let _ = Command::new("/bin/kill")
                    .args(["-KILL", "--", &group])
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
            }
            let _ = child.kill();
            child
                .wait()
                .context("reap timed-out Paimon fixture process")?;
            bail!(
                "external Paimon {stage} fixture exceeded its deadline and its subprocess was stopped"
            );
        }
        thread::sleep(
            deadline
                .saturating_duration_since(Instant::now())
                .min(FIXTURE_PROCESS_POLL),
        );
    };
    ensure!(
        status.success(),
        "external Paimon {stage} fixture failed with {status}: {}",
        fixture_capture_tail(&root.join(format!("advance-{stage}.stderr")))?
    );
    Ok(())
}

fn fixture_capture_tail(path: &Path) -> Result<String> {
    let mut file = fs::File::open(path)?;
    let len = file.metadata()?.len();
    file.seek(SeekFrom::Start(len.saturating_sub(8192)))?;
    let mut bytes = Vec::new();
    file.take(8192).read_to_end(&mut bytes)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

fn wait_for_owned_fixture_stage(
    context: &ScenarioContext,
    root: &Path,
    stage: &str,
    advance_done: &mpsc::Receiver<Result<()>>,
) -> Result<()> {
    let state_path = root.join("state.json");
    loop {
        if let Ok(contents) = fs::read(&state_path)
            && serde_json::from_slice::<Value>(&contents)
                .ok()
                .and_then(|state| {
                    state
                        .get("last_stage")
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .as_deref()
                == Some(stage)
        {
            return Ok(());
        }
        match advance_done.try_recv() {
            Ok(result) => {
                result?;
                bail!("Paimon fixture advance completed without publishing stage {stage}");
            }
            Err(mpsc::TryRecvError::Disconnected) => {
                bail!("Paimon fixture advance actor disconnected before stage {stage}")
            }
            Err(mpsc::TryRecvError::Empty) => {}
        }
        let remaining = context.remaining("wait for Paimon snapshot publication")?;
        thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

fn cleanup_owned_fixture(fixture: &OwnedFixture) -> Result<()> {
    let mut command = Command::new(fixture_cleanup_script());
    command
        .arg("--env-file")
        .arg(&fixture.env_file)
        .arg("--run-id")
        .arg(&fixture.run_id)
        .arg("--output-dir")
        .arg(&fixture.root);
    run_external_fixture_until(
        command,
        &fixture.root,
        "cleanup",
        Instant::now() + FIXTURE_CLEANUP_TIMEOUT,
    )
}

fn fixture_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/paimon-read")
}

fn fixture_script() -> PathBuf {
    fixture_root().join("fixture.py")
}

fn fixture_prepare_script() -> PathBuf {
    fixture_root().join("prepare.sh")
}

fn fixture_cleanup_script() -> PathBuf {
    fixture_root().join("cleanup.sh")
}

fn fixture_env_file() -> PathBuf {
    env::var_os(FIXTURE_ENV_FILE_INPUT.input.name)
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../docker/iceberg-rest/runtime/local/env.sh")
        })
}

fn backend_logs(context: &mut ScenarioContext) -> Result<Vec<String>> {
    (0..context.handle().be_count())
        .map(|index| context.handle().be_current_log_contents(index))
        .collect::<Result<Vec<_>>>()
        .context("read Paimon scenario Backend logs")
}

fn appended_logs(context: &mut ScenarioContext, before: &[String]) -> Result<Vec<String>> {
    backend_logs(context)?
        .into_iter()
        .zip(before)
        .enumerate()
        .map(|(index, (log, old))| {
            log.get(old.len()..)
                .map(str::to_string)
                .with_context(|| format!("BE[{index}] log was truncated during Paimon scenario"))
        })
        .collect()
}

fn wait_for_new_marker(
    context: &mut ScenarioContext,
    before: &[String],
    marker: &str,
    done: &mpsc::Receiver<std::result::Result<Vec<i64>, StatementFailure>>,
) -> Result<()> {
    loop {
        match done.try_recv() {
            Ok(Err(error)) => {
                return Err(anyhow::Error::new(error)
                    .context(format!("Paimon query failed before {marker}")));
            }
            Ok(Ok(rows)) => bail!("Paimon query reached terminal before {marker}: {rows:?}"),
            Err(mpsc::TryRecvError::Disconnected) => {
                bail!("Paimon query actor disconnected before {marker}")
            }
            Err(mpsc::TryRecvError::Empty) => {}
        }
        if appended_logs(context, before)?
            .iter()
            .any(|log| log.contains(marker))
        {
            return Ok(());
        }
        let remaining = context.remaining(&format!("observe {marker} for Paimon query"))?;
        thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

fn wait_for_distributed_reader_lifecycle(
    context: &mut ScenarioContext,
    before: &[String],
) -> Result<()> {
    loop {
        let logs = appended_logs(context, before)?;
        let accepting = logs
            .iter()
            .filter(|log| log.contains(SPLIT_ACCEPTED))
            .count();
        let balanced = logs.iter().all(|log| {
            let opens = log.matches(PAGE_SOURCE_OPEN).count();
            let closes = log.matches(PAGE_SOURCE_CLOSE).count();
            opens == closes
        });
        let terminal = logs
            .iter()
            .filter(|log| log.contains(SPLIT_ACCEPTED))
            .all(|log| log.contains(SPLIT_NO_MORE));
        if accepting >= 2 && balanced && terminal {
            return Ok(());
        }
        let remaining = context.remaining("observe distributed Paimon split/page lifecycle")?;
        thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

fn wait_for_balanced_page_sources(context: &mut ScenarioContext, before: &[String]) -> Result<()> {
    loop {
        let logs = appended_logs(context, before)?;
        let opens = logs
            .iter()
            .map(|log| log.matches(PAGE_SOURCE_OPEN).count())
            .sum::<usize>();
        let closes = logs
            .iter()
            .map(|log| log.matches(PAGE_SOURCE_CLOSE).count())
            .sum::<usize>();
        if opens > 0 && opens == closes {
            return Ok(());
        }
        let remaining = context.remaining("observe balanced Paimon page-source lifecycle")?;
        thread::sleep(remaining.min(Duration::from_millis(50)));
    }
}

fn start_query(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<QueryActor> {
    ScanActor::start(
        context,
        selected.sql.clone(),
        Some(selected),
        paimon_integer_rows,
    )
}

fn expect_error_any<T>(
    result: std::result::Result<T, StatementFailure>,
    expected: &[&str],
    operation: &str,
) -> Result<()> {
    let error = match result {
        Ok(_) => bail!("{operation} unexpectedly succeeded"),
        Err(error) => error,
    };
    let StatementFailure::Trino(server) = &error else {
        return Err(anyhow::Error::new(error)
            .context(format!("{operation} did not return its actual SQL refusal")));
    };
    let message = server.message.to_ascii_lowercase();
    if !expected
        .iter()
        .any(|needle| message.contains(&needle.to_ascii_lowercase()))
    {
        return Err(anyhow::Error::new(error).context(format!(
            "{operation} failed with an unrelated error; expected one of {expected:?}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        Fixture, SqlIntentOwner, paimon_launch_config_with_credentials, read_data_sqls,
        reader_spec, run_external_fixture_until,
    };
    use std::fs;
    use std::path::PathBuf;
    use std::process::Command;
    use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

    #[test]
    fn paimon_read_data_freezes_only_its_four_actual_reader_submissions() {
        let owner = SqlIntentOwner::default();
        let sqls = read_data_sqls();
        let plan = owner
            .freeze(
                sqls.iter()
                    .cloned()
                    .map(|sql| reader_spec(sql, 3))
                    .collect(),
                &[],
                3,
                Instant::now() + Duration::from_secs(5),
            )
            .unwrap();
        for launch in plan.planned_launch_summaries().as_array().unwrap() {
            let grants = launch["grants"].as_array().unwrap();
            if launch["role"] == "fe" {
                assert_eq!(grants.len(), 13);
            } else {
                assert_eq!(grants.len(), 4);
                assert!(grants.iter().all(|grant| {
                    grant["domain"] == "execution-observation"
                        && grant["action"]
                            == novarocks_observation_markers::ObservationAction::ReaderMarker
                                .as_str()
                }));
            }
            assert!(!grants.iter().any(|grant| grant["domain"] == "native"));
        }
        for (index, sql) in sqls.iter().enumerate() {
            assert_eq!(owner.take(index).unwrap().sql, *sql);
            assert!(owner.take(index).is_err());
        }
        assert!(owner.take(sqls.len()).is_err());
    }

    fn command_capture_root(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "novarocks-paimon-command-{label}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ))
    }

    #[test]
    fn external_fixture_advance_respects_the_existing_deadline() {
        let root = command_capture_root("timeout");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "sleep 600 & echo fixture-child=$!; wait"]);
        let started = Instant::now();
        let error = run_external_fixture_until(
            command,
            &root,
            "probe",
            started + Duration::from_millis(100),
        )
        .expect_err("external fixture must be bounded");
        assert!(
            format!("{error:#}").contains("external Paimon probe fixture exceeded its deadline")
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        let capture = fs::read_to_string(root.join("advance-probe.stdout")).expect("capture");
        let child = capture
            .trim()
            .strip_prefix("fixture-child=")
            .expect("child identity");
        let cleanup_deadline = Instant::now() + Duration::from_secs(2);
        let child_exists = || {
            Command::new("/bin/kill")
                .args(["-0", child])
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::null())
                .status()
                .expect("probe exact child")
                .success()
        };
        while child_exists() && Instant::now() < cleanup_deadline {
            std::thread::sleep(Duration::from_millis(20));
        }
        assert!(
            !child_exists(),
            "the fixture descendant must not survive timeout"
        );
        fs::remove_dir_all(root).expect("remove command captures");
    }

    #[test]
    fn external_fixture_advance_does_not_start_after_deadline() {
        let root = command_capture_root("expired");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exit 0"]);
        let error = run_external_fixture_until(command, &root, "probe", Instant::now())
            .expect_err("expired deadline must refuse before spawn");
        assert!(format!("{error:#}").contains("has no remaining deadline"));
        assert!(!root.exists());
    }

    #[test]
    fn external_fixture_advance_reports_a_finished_command() {
        let root = command_capture_root("success");
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "echo fixture-ready"]);
        run_external_fixture_until(
            command,
            &root,
            "probe",
            Instant::now() + Duration::from_secs(5),
        )
        .expect("finished external fixture");
        assert_eq!(
            fs::read_to_string(root.join("advance-probe.stdout")).expect("capture"),
            "fixture-ready\n"
        );
        fs::remove_dir_all(root).expect("remove command captures");
    }

    fn fixture() -> Fixture {
        Fixture {
            root: PathBuf::from("fixture"),
            warehouse: "s3://bucket/fixture".to_owned(),
            endpoint: "http://example.invalid".to_owned(),
            region: "us-east-1".to_owned(),
        }
    }

    #[test]
    fn backend_data_binding_uses_fixture_identity_and_child_environment() {
        let root = tempfile::tempdir().unwrap();
        let launch = paimon_launch_config_with_credentials(
            root.path(),
            "fixture",
            &fixture(),
            "test-access".to_owned(),
            "test-secret".to_owned(),
            None,
        )
        .expect("fixture identity is config safe");
        let backend = std::fs::read_to_string(
            root.path()
                .join("paimon-catalogs-be/novarocks/catalog/fixture.properties"),
        )
        .unwrap();
        assert!(backend.contains("connector.name=paimon"));
        assert!(backend.lines().any(|line| line.starts_with("warehouse=")));
        assert!(backend.contains(r"s3.aws-access-key=${ENV\:AWS_S3_ACCESS_KEY_ID}"));
        assert!(backend.contains(r"s3.aws-secret-key=${ENV\:AWS_S3_SECRET_ACCESS_KEY}"));
        assert!(!backend.contains("test-access"));
        assert!(!backend.contains("test-secret"));
        assert_eq!(
            launch.child_environment.be["AWS_S3_ACCESS_KEY_ID"],
            "test-access"
        );
        assert_eq!(
            launch.child_environment.be["AWS_S3_SECRET_ACCESS_KEY"],
            "test-secret"
        );
    }

    #[test]
    fn catalog_fixture_name_cannot_escape_the_role_directory() {
        let root = tempfile::tempdir().unwrap();
        assert!(
            paimon_launch_config_with_credentials(
                root.path(),
                "../outside",
                &fixture(),
                "test-access".to_owned(),
                "test-secret".to_owned(),
                None,
            )
            .is_err()
        );
    }
}
