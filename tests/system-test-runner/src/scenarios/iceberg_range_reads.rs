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

//! Multi-file and short-range reads through scenario-owned Iceberg and S3.

use super::connector::{await_resource_convergence, require_three_backends, resource_baseline};
use super::connector_mysql_actors::{
    ActorStatements, ConnectorActor, ConnectorCheck, connector_failure_receipt,
    finish_connector_operation, record_cancelled_proxy_read, run_checks, unsigned_pairs,
    unsigned_rows,
};
use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST_SPARK};
use super::iceberg_delete_applicability::source_read_properties;
use super::mv_uea7::{
    install_role_local_catalogs, require_preconfigured_catalog, role_local_rest_catalog,
};
use crate::actors::sql::{SqlSession, StatementFailure, TrinoValue, integer_column};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::CrossProcessChildEnvironment;
use novarocks_cluster_harness::delayed_s3::{
    DelayedS3Config, DelayedS3EventKind, DelayedS3HoldMode, DelayedS3Proxy, DelayedS3ReadHold,
    DelayedS3ReadMatch,
};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::{RoleFile, RoleTarget};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::{Duration, Instant};

// Actual range/cancellation probes require object reads rather than cached pages.
const ACCESS_KEY_ENV: &str = "NOVAROCKS_UEA4A2_S3_ACCESS_KEY_ID";
const SECRET_KEY_ENV: &str = "NOVAROCKS_UEA4A2_S3_SECRET_ACCESS_KEY";
const CATALOG: &str = "range_fixture";
const SECOND_EVENT_CATALOG: &str = "range_event_right";
const EVENT_WRITER_CATALOG: &str = "range_event_writer";
const NAMESPACE: &str = "range_source";
const TABLE: &str = "sample_data";
const MULTI_ROWS: u64 = 768;
const MULTI_FILES: usize = 24;
const SHORT_ROWS: u64 = 4096;

struct LiveFixture {
    files: Vec<SeedFile>,
    rest: IsolatedIcebergRestFixture,
    proxy: Option<DelayedS3Proxy>,
    event_right_proxy: Option<DelayedS3Proxy>,
}

#[derive(Deserialize, Serialize)]
struct SeedFile {
    path: String,
    format: String,
    rows: u64,
    size: u64,
}

fn source_sql(rows: u64, files: usize, value: &str, format: &str) -> String {
    let table = format!("ice_rest.{NAMESPACE}.{TABLE}");
    format!(
        "CREATE NAMESPACE ice_rest.{NAMESPACE};
CREATE TABLE {table} (id BIGINT, value BIGINT) USING iceberg
TBLPROPERTIES ('format-version'='2', 'write.format.default'='{format}', 'write.distribution-mode'='none');
INSERT INTO {table} SELECT id, {value} FROM range(0, {rows}, 1, {files});
SELECT concat('RANGE_FILE|', to_json(named_struct('path', file_path, 'format', file_format, 'rows', record_count, 'size', file_size_in_bytes)))
FROM {table}.files WHERE content = 0 ORDER BY file_path;
SELECT concat('RANGE_SOURCE_OK|', CAST(count(DISTINCT id) AS STRING)) FROM {table}
WHERE id BETWEEN 0 AND {rows} - 1 AND value = {value};
"
    )
}

#[cfg(unix)]
fn seed_source(
    rest: &IsolatedIcebergRestFixture,
    root: &Path,
    deadline: std::time::Instant,
    case: RangeCase,
) -> Result<Vec<SeedFile>> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::os::unix::fs::OpenOptionsExt;

    let (rows, file_count, value) = if case == RangeCase::ShortConcurrent {
        (SHORT_ROWS, 1, "id * 3")
    } else {
        (MULTI_ROWS, MULTI_FILES, "id DIV 32")
    };
    let (format, script, source) = if case == RangeCase::Orc {
        ("orc", "spark-shell.sh", root.join("range-source.scala"))
    } else {
        ("parquet", "spark-sql.sh", root.join("range-source.sql"))
    };
    let sql = source_sql(rows, file_count, value, format);
    if case == RangeCase::Orc {
        fs::write(
            &source,
            include_str!("orc_range.scala").replace("@@source_sql@@", &sql),
        )?;
    } else {
        fs::write(&source, sql)?;
    }
    let spark_defaults = root.join("range-source.spark.conf");
    // The Spark task partition count fixes the fixture files. One worker
    // processes those small tasks without competing with the cluster.
    fs::write(&spark_defaults, "spark.master local[1]\n")?;
    let program = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../docker/iceberg-rest")
        .join(script);
    let env_file = rest.runtime_env_file()?;
    let mut command = ManagedCommand::new(&program);
    command
        .arg(&source)
        .env("NOVA_ENV_REST_ENV_FILE", &env_file)
        .env("NOVAROCKS_WORKSPACE_ROOT", rest.workspace_root())
        .env("NOVAROCKS_SPARK_EXTRA_DEFAULTS", &spark_defaults)
        .terminate_at(deadline, deadline + std::time::Duration::from_secs(20));
    let open_log = |name: &str| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(root.join(name))
    };
    fs::write(
        root.join("range-source-command.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "program":program, "sql":source, "private_env_file":env_file,
            "spark_defaults":spark_defaults,
        }))?,
    )?;
    let outcome = capture_command_until(
        command,
        open_log("range-source.stdout")?,
        open_log("range-source.stderr")?,
        deadline,
    )?;
    fs::write(
        root.join("range-source-exit.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "exit_code":outcome.output.status.code(), "timed_out":outcome.timed_out,
            "local_group_exited":outcome.group_exit_observed(), "failures":outcome.failures,
        }))?,
    )?;
    ensure!(
        outcome.output.status.success()
            && !outcome.timed_out
            && outcome.failures.is_empty()
            && outcome.group_exit_observed(),
        "private Spark fixture did not finish under its original deadline; diagnostics={}",
        outcome.diagnostic_root().display(),
    );
    let stdout = std::str::from_utf8(&outcome.output.stdout)?;
    if case == RangeCase::Orc {
        ensure!(
            stdout.lines().any(|line| line.trim() == "ORC_BLOCKS_OK"),
            "ORC isolation fixture missing"
        );
    }
    let files = parse_source(
        stdout,
        rows,
        file_count,
        &rest.endpoints().rest_warehouse,
        format,
    )?;
    fs::write(
        root.join("range-source-files.json"),
        serde_json::to_vec_pretty(&files)?,
    )?;
    outcome.release_diagnostics()?;
    Ok(files)
}

#[cfg(not(unix))]
fn seed_source(
    _: &IsolatedIcebergRestFixture,
    _: &Path,
    _: std::time::Instant,
    _: RangeCase,
) -> Result<Vec<SeedFile>> {
    anyhow::bail!("private Spark fixture process ownership requires Unix")
}

fn parse_source(
    stdout: &str,
    rows: u64,
    file_count: usize,
    warehouse: &str,
    format: &str,
) -> Result<Vec<SeedFile>> {
    let counts = stdout
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix("RANGE_SOURCE_OK|"))
        .map(str::parse::<u64>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    ensure!(
        counts == [rows],
        "Spark source row oracle failed: {counts:?}"
    );
    let files = stdout
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix("RANGE_FILE|"))
        .map(serde_json::from_str::<SeedFile>)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let scope = format!(
        "{}/{NAMESPACE}/{TABLE}/data/",
        warehouse.trim_end_matches('/')
    );
    let mut paths = BTreeSet::new();
    ensure!(
        files.len() == file_count
            && files.iter().map(|file| file.rows).sum::<u64>() == rows
            && files.iter().all(|file| file.rows > 0
                && file.size > 0
                && file.path.starts_with(&scope)
                && file.format.eq_ignore_ascii_case(format)
                && file.path.ends_with(&format!(".{format}"))
                && exact_s3_path(&file.path).is_ok()
                && paths.insert(&file.path)),
        "Spark source did not publish the required physical Iceberg files",
    );
    Ok(files)
}

pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(RangeFunctional::new(RangeCase::MultiFile)),
        Box::new(RangeFunctional::new(RangeCase::Orc)),
        Box::new(RangeFunctional::new(RangeCase::ShortConcurrent)),
    ]
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RangeCase {
    Orc,
    MultiFile,
    ShortConcurrent,
}

/// Range reads and cancellation against scenario-owned Iceberg data.
struct RangeFunctional {
    fixture: Mutex<Option<LiveFixture>>,
    case: RangeCase,
}

impl RangeFunctional {
    fn new(case: RangeCase) -> Self {
        Self {
            case,
            fixture: Mutex::new(None),
        }
    }
}

impl Scenario for RangeFunctional {
    fn features(&self) -> ScenarioFeatures {
        if self.case != RangeCase::MultiFile {
            ScenarioFeatures::primary("iceberg.read")
        } else {
            // The two-source round also checks scan preparation while a peer manifest is held.
            ScenarioFeatures {
                primary: "iceberg.read",
                secondary: &["table-function", "catalog.planning"],
            }
        }
    }

    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        use crate::scenarios::connector::ACCEPTANCE_WORKERS;
        use novarocks_test_functional_catalog::{InputKind, OwnedInput};
        let mut declaration = crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_programs(&["python3"])
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST_SPARK)
            .with_observation(ScenarioObservation::AfterSetup(
                "private Spark snapshot and exact data files",
            ));
        declaration.owned_inputs.push(OwnedInput {
            path: "tests/system-test-runner/src/scenarios/iceberg_delete_applicability.rs".into(),
            kind: InputKind::Container,
        });
        match self.case {
            RangeCase::MultiFile => {
                declaration.with_observation(ScenarioObservation::DuringExecution(
                    "held Parquet GET and independent event source manifest windows",
                ))
            }
            RangeCase::Orc => {
                use novarocks_test_functional_catalog::{InputKind, OwnedInput};
                let mut declaration = declaration;
                declaration.owned_inputs.push(OwnedInput {
                    path: "tests/system-test-runner/src/scenarios/orc_range.scala".into(),
                    kind: InputKind::Member,
                });
                declaration.with_observation(ScenarioObservation::DuringExecution(
                    "exact ORC GET cancellation and corrupt block isolation",
                ))
            }
            RangeCase::ShortConcurrent => declaration.with_observation(
                ScenarioObservation::DuringExecution("four independent short range clients"),
            ),
        }
    }

    fn name(&self) -> &'static str {
        if self.case == RangeCase::Orc {
            "iceberg/orc-range-reads"
        } else if self.case == RangeCase::ShortConcurrent {
            "iceberg/short-range-concurrent"
        } else {
            "iceberg/multi-file-range-reads"
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn check_static_run_inputs(&self, _: usize) -> Result<()> {
        ensure!(
            cfg!(unix),
            "private Spark fixture process ownership requires Unix"
        );
        Ok(())
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: std::time::Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("range fixture lock poisoned"))?;
        ensure!(slot.is_none(), "range fixture initialized twice");
        let rest = IsolatedIcebergRestFixture::start_with_spark_until(scenario_root, deadline)
            .context("start private range fixture")?;
        // The runner can settle the private owner even if Spark or proxy setup fails.
        let fixture = slot.insert(LiveFixture {
            rest,
            files: Vec::new(),
            proxy: None,
            event_right_proxy: None,
        });
        let files = seed_source(&fixture.rest, scenario_root, deadline, self.case)?;
        let proxy = fixture.proxy.insert(DelayedS3Proxy::start(DelayedS3Config {
            downstream: fixture.rest.endpoints().minio_endpoint.clone(),
            delay: Duration::ZERO,
        })?);
        for (index, file) in files.iter().enumerate() {
            let path = file
                .path
                .strip_prefix("s3://")
                .context("source file is not S3")?;
            proxy.label_object(&format!("/{path}"), &format!("range_data_{index}"))?;
        }
        fixture.files = files;
        let endpoints = fixture.rest.endpoints();
        let mut catalogs = vec![role_local_rest_catalog(
            CATALOG,
            &endpoints.rest_uri,
            &endpoints.rest_warehouse,
            proxy.endpoint(),
            (ACCESS_KEY_ENV, SECRET_KEY_ENV),
            source_read_properties(),
        )];
        if self.case == RangeCase::MultiFile {
            // Each proxy owns one exact pending hold. Independent gates prove
            // that B could not have produced its split before A was held.
            let event_right =
                fixture
                    .event_right_proxy
                    .insert(DelayedS3Proxy::start(DelayedS3Config {
                        downstream: endpoints.minio_endpoint.clone(),
                        delay: Duration::ZERO,
                    })?);
            catalogs.push(role_local_rest_catalog(
                SECOND_EVENT_CATALOG,
                &endpoints.rest_uri,
                &endpoints.rest_warehouse,
                event_right.endpoint(),
                (ACCESS_KEY_ENV, SECRET_KEY_ENV),
                source_read_properties(),
            ));
            // Seed the same tables in MinIO before arming either read-only proxy.
            catalogs.push(role_local_rest_catalog(
                EVENT_WRITER_CATALOG,
                &endpoints.rest_uri,
                &endpoints.rest_warehouse,
                &endpoints.minio_endpoint,
                (ACCESS_KEY_ENV, SECRET_KEY_ENV),
                Default::default(),
            ));
        }
        let identity = fixture.rest.static_s3_identity();
        let mut child = CrossProcessChildEnvironment::default();
        for role in [&mut child.fe, &mut child.be] {
            role.insert(ACCESS_KEY_ENV.to_owned(), identity.access_key_id.clone());
            role.insert(
                SECRET_KEY_ENV.to_owned(),
                identity.secret_access_key.clone(),
            );
        }
        let mut launch = ScenarioLaunchConfig {
            child_environment: child,
            ..Default::default()
        };
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Sidecar,
            "novarocks.runtime.cache.page-cache-capacity",
            "0",
        );
        install_role_local_catalogs(scenario_root, &mut launch, &catalogs)?;
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("functional fixture lock poisoned"))?;
        let fixture = fixture
            .as_ref()
            .context("functional fixture was not prepared")?;
        let proxy = fixture
            .proxy
            .as_ref()
            .context("functional range proxy was not prepared")?;
        context.action("read from the private Spark-authored Iceberg snapshot");
        let table = format!("{CATALOG}.{NAMESPACE}.{TABLE}");
        let mut connection =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        require_preconfigured_catalog(&mut connection, CATALOG, context.deadline())?;
        if self.case == RangeCase::ShortConcurrent {
            drop(connection);
            run_range_clients(context, &table, true)?;
            context.action("four short-range clients independently verified (id, 3 * id) for id=1..10 and exited");
            return Ok(());
        }
        let scan = format!(
            "SELECT id FROM {table} WHERE id BETWEEN 0 AND {} ORDER BY id",
            MULTI_ROWS - 1
        );
        let initial_baseline = resource_baseline(context)?;
        let before = proxy.snapshot();
        verify_functional_rows(&mut connection, &scan)?;
        let after = proxy.snapshot();
        ensure!(
            after.gets > before.gets && after.upstream_errors == before.upstream_errors,
            "multi-file Iceberg read did not complete real S3 GETs without upstream errors"
        );
        context.action("verified every ordered ID across the private multi-file Iceberg table");
        let first_five: Vec<u64> = connection
            .execute(format!("{scan} LIMIT 5"))
            .and_then(unsigned_rows)
            .context("read limited multi-file Iceberg result")?;
        ensure!(
            first_five == [0, 1, 2, 3, 4],
            "limited multi-file Iceberg read returned {first_five:?}"
        );
        drop(connection);
        await_resource_convergence(context, &initial_baseline, "multi-file and LIMIT reads")?;
        run_range_clients(context, &table, false)?;
        context.action(
            "four multi-file clients each verified the independent ordered ID oracle and exited",
        );

        if self.case == RangeCase::Orc {
            return check_orc_reads(context, proxy, &fixture.files, scan);
        }
        let hold = proxy.hold_next_read_with_suffix(".parquet")?;
        cancel_held_read(context, proxy, &hold, scan.clone(), "a4-held-read")?;
        context.action("cancelled a real held Parquet read and observed native resource drain");

        let mut followup =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        verify_functional_rows(&mut followup, &scan)?;
        context.action("verified the full Iceberg oracle after cancellation");
        drop(followup);
        run_held_event_round(
            context,
            proxy,
            fixture
                .event_right_proxy
                .as_ref()
                .context("second event source proxy was not prepared")?,
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("range fixture lock poisoned"))?
            .take();
        if let Some(LiveFixture {
            mut rest,
            files: _,
            proxy,
            event_right_proxy,
        }) = fixture
        {
            drop(event_right_proxy);
            drop(proxy);
            rest.shutdown().context("shutdown private range fixture")?;
        }
        Ok(())
    }
}

fn check_orc_reads(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    files: &[SeedFile],
    scan: String,
) -> Result<()> {
    let event = proxy
        .event_log()
        .into_iter()
        .find(|e| {
            e.method.as_str() == "GET"
                && e.kind == DelayedS3EventKind::BodyComplete
                && e.bytes > 0
                && e.object_id.as_deref() == Some("range_data_0")
        })
        .context("missing completed ORC GET")?;
    let object_path = proxy_object_path(&files[0].path)?;
    context.action(format!(
        "observed GET for range_data_0 with range {:?} and {} bytes",
        event.range, event.bytes
    ));
    let hold = proxy.hold_next_read_matching(
        DelayedS3ReadMatch {
            method: event.method,
            object_path,
            object_id: "range_data_0".into(),
            range: event.range,
        },
        DelayedS3HoldMode::BeforeForward,
    )?;
    cancel_held_read(context, proxy, &hold, scan.clone(), "orc-held-read")?;
    let baseline = resource_baseline(context)?;
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    verify_functional_rows(&mut session, &scan)?;
    let sum =
        |name: &str| format!("SELECT CAST(sum(a) AS bigint) FROM {CATALOG}.{NAMESPACE}.orc_{name}");
    for name in ["truncated", "damaged"] {
        let Err(StatementFailure::Trino(error)) = session.execute(sum(name)) else {
            anyhow::bail!("expected a terminal query error for ORC {name}");
        };
        fs::write(
            context
                .scenario_root()
                .join(format!("orc-{name}-failure.json")),
            serde_json::to_vec_pretty(&error)?,
        )?;
        let data = error.message.contains("Data failure (reason 4:9)");
        let driver = error.message.contains("Unexpected failure (reason 7:128)");
        ensure!(
            data || (name == "damaged" && driver),
            "unexpected ORC {name} failure: {error:?}"
        );
        context.action(format!(
            "ORC {name} terminal failure {} with DriverPanicked={driver}",
            error.error_name
        ));
        let values = session.execute(sum("valid")).and_then(unsigned_rows)?;
        ensure!(
            values == [1024 * (11 + 12)],
            "valid ORC neighbor after {name} failed: {values:?}"
        );
        verify_functional_rows(&mut session, &scan)?;
    }
    drop(session);
    await_resource_convergence(context, &baseline, "ORC failure isolation")?;
    require_three_backends(context)?;
    Ok(())
}

fn cancel_held_read(
    context: &mut ScenarioContext,
    proxy: &DelayedS3Proxy,
    hold: &DelayedS3ReadHold,
    held_scan: String,
    label: &str,
) -> Result<()> {
    let baseline = resource_baseline(context)?;
    let mut actor = ConnectorActor::spawn(context, label, move |connection, statements| {
        Ok(statements
            .run(connection, held_scan)?
            .and_then(unsigned_rows))
    })?;
    let mut kill_actor = None;
    let mut entered = false;
    let operation = (|| -> Result<()> {
        actor.wait_started(context.remaining("receive held read connection ID")?)?;
        hold.wait_until_entered(
            context
                .remaining("observe held object read")?
                .min(Duration::from_secs(30)),
        )?;
        entered = true;
        let original_query = actor.current_query()?;
        let cancel_label = format!("{label}-cancel");
        kill_actor = Some(ConnectorActor::spawn(
            context,
            &cancel_label,
            move |_control, _statements| {
                original_query
                    .cancel()
                    .context("cancel the original held Iceberg read")
            },
        )?);
        kill_actor
            .as_mut()
            .expect("control actor installed")
            .receive(
                context
                    .remaining("await held read KILL QUERY")?
                    .min(Duration::from_secs(10)),
            )?;
        hold.release();
        hold.wait_until_cancelled_read_exited(
            context
                .remaining("drain the exact held object read")?
                .min(Duration::from_secs(30)),
        )?;
        let result = actor.receive(context.remaining("await cancelled Iceberg read")?)?;
        let error = result
            .err()
            .context("held Iceberg read unexpectedly succeeded after cancellation")?;
        if !matches!(&error, StatementFailure::Trino(error) if error.error_code == 3 && error.error_name == "USER_CANCELED" && error.error_type == "USER_ERROR")
        {
            return Err(anyhow::Error::new(error)
                .context("held Iceberg read did not report query cancellation"));
        }
        Ok(())
    })();
    let mut cleanup = Vec::new();
    if operation.is_err() {
        if let Err(error) = actor.cancel(context) {
            cleanup.push(error.context("cancel read"));
        }
        if let Some(actor) = &mut kill_actor
            && let Err(error) = actor.cancel(context)
        {
            cleanup.push(error.context("cancel control"));
        }
    }
    hold.release();
    if entered && let Err(error) = hold.wait_until_cancelled_read_exited(Duration::from_secs(30)) {
        cleanup.push(error.context("held read terminal I/O"));
    }
    let read_join = actor.finish_with(context, |result| {
        result.map(|_| ()).map_err(anyhow::Error::from)
    });
    let read_join_completed = read_join.is_ok();
    if let Err(error) = read_join {
        cleanup.push(error.context("read actual join and original result"));
    }
    let control_join_completed =
        kill_actor
            .as_mut()
            .map(|actor| match actor.finish_with(context, |()| Ok(())) {
                Ok(()) => true,
                Err(error) => {
                    cleanup.push(error.context("control actual join"));
                    false
                }
            });
    if let Err(error) = await_resource_convergence(context, &baseline, label) {
        cleanup.push(error.context("resource exit"));
    }
    if let Err(error) = record_cancelled_proxy_read(context, label, proxy, hold) {
        cleanup.push(error.context("proxy terminal evidence"));
    }
    let evidence = (|| -> Result<()> {
        fs::write(
            context.scenario_root().join(format!("{label}-exit.json")),
            serde_json::to_vec_pretty(&serde_json::json!({
                "operation_error":operation.as_ref().err().map(connector_failure_receipt),
                "cleanup_errors":cleanup.iter().map(connector_failure_receipt).collect::<Vec<_>>(),
                "read_actual_join_completed":read_join_completed,
                "control_actual_join_completed":control_join_completed,
                "causal_priority":"original operation first; post-cancel/Join results remain actual secondary objects",
            }))?,
        )?;
        Ok(())
    })();
    if let Err(error) = evidence {
        cleanup.push(error.context("persist original held read exit evidence"));
    }
    finish_connector_operation(operation, cleanup)
}

struct EventWindow {
    sql: String,
    manifest: String,
    data_file: String,
}

fn prepare_event_window(
    session: &mut SqlSession,
    read_catalog: &str,
    table: &str,
    id: u64,
) -> Result<EventWindow> {
    let full_name = format!("{EVENT_WRITER_CATALOG}.{NAMESPACE}.{table}");
    let snapshots = format!("{EVENT_WRITER_CATALOG}.{NAMESPACE}.\"{table}$snapshots\"");
    let manifests = format!("{EVENT_WRITER_CATALOG}.{NAMESPACE}.\"{table}$manifests\"");
    let files = format!("{EVENT_WRITER_CATALOG}.{NAMESPACE}.\"{table}$files\"");
    session.execute(format!("CREATE TABLE {full_name} (id BIGINT)"))?;
    session.execute(format!("INSERT INTO {full_name} VALUES (0)"))?;
    let start = single_snapshot(session, format!("SELECT snapshot_id FROM {snapshots}"))?;
    let old_files = text_column(session, format!("SELECT file_path FROM {files}"))?;
    session.execute(format!("INSERT INTO {full_name} VALUES ({id})"))?;
    let end = single_snapshot(
        session,
        format!("SELECT snapshot_id FROM {snapshots} WHERE parent_id = {start}"),
    )?;
    let new_manifests = text_column(
        session,
        format!("SELECT path FROM {manifests} WHERE added_snapshot_id = {end} AND content = 0"),
    )?;
    let new_files = text_column(session, format!("SELECT file_path FROM {files}"))?
        .into_iter()
        .filter(|path| !old_files.contains(path))
        .collect::<Vec<_>>();
    let ([manifest], [data_file]) = (new_manifests.as_slice(), new_files.as_slice()) else {
        anyhow::bail!("one added manifest and data file are required for {full_name}");
    };
    Ok(EventWindow {
        sql: format!(
            "SELECT id FROM TABLE({read_catalog}.system.table_changes('{NAMESPACE}', '{table}', {start}, {end}))"
        ),
        manifest: proxy_object_path(manifest)?,
        data_file: proxy_object_path(data_file)?,
    })
}

fn text_column(session: &mut SqlSession, sql: String) -> Result<Vec<String>> {
    session
        .execute(sql)?
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(value)] => Ok(value.clone()),
            _ => anyhow::bail!("expected one text cell, got {row:?}"),
        })
        .collect()
}

fn single_snapshot(session: &mut SqlSession, sql: String) -> Result<i64> {
    let snapshots = integer_column(&session.execute(sql)?)?;
    let [snapshot] = snapshots.as_slice() else {
        anyhow::bail!("expected one exact snapshot ID, got {snapshots:?}");
    };
    Ok(*snapshot)
}

fn exact_s3_path(location: &str) -> Result<&str> {
    let path = location
        .strip_prefix("s3://")
        .context("expected an S3 object")?;
    let (bucket, key) = novarocks_fs::parse_object_store_path_parse_only(location)?;
    ensure!(
        path.split_once('/') == Some((bucket.as_str(), key.as_str()))
            && !key.is_empty()
            && !key
                .bytes()
                .any(|byte| byte <= 32 || b"%*?#".contains(&byte))
            && key
                .split('/')
                .all(|segment| !matches!(segment, "" | "." | "..")),
        "expected the exact canonical S3 object locator",
    );
    Ok(path)
}

fn proxy_object_path(location: &str) -> Result<String> {
    Ok(format!("/{}", exact_s3_path(location)?))
}

fn run_held_event_round(
    context: &mut ScenarioContext,
    left: &DelayedS3Proxy,
    right: &DelayedS3Proxy,
) -> Result<()> {
    let mut session =
        SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
    let a = prepare_event_window(&mut session, CATALOG, "held_events_a", 101)?;
    let b = prepare_event_window(&mut session, SECOND_EVENT_CATALOG, "held_events_b", 202)?;
    drop(session);
    let baseline = resource_baseline(context)?;
    let hold_manifest = |proxy: &DelayedS3Proxy, window: &EventWindow, label: &str| {
        proxy.hold_next_read_matching(
            DelayedS3ReadMatch {
                method: "GET".parse().expect("literal HTTP GET"),
                object_path: window.manifest.clone(),
                object_id: label.into(),
                range: None,
            },
            DelayedS3HoldMode::BeforeForward,
        )
    };
    let hold_a = hold_manifest(left, &a, "event_manifest_a")?;
    let hold_b = hold_manifest(right, &b, "event_manifest_b")?;
    right.label_object(&b.data_file, "event_data_b")?;
    let sql = format!("{} UNION ALL {}", a.sql, b.sql);
    let cancellation_sql = sql.clone();
    let mut actor =
        ConnectorActor::spawn(context, "held-event-round", move |session, statements| {
            Ok(statements.run(session, sql)?.and_then(unsigned_rows))
        })?;
    let mut a_entered = None;
    let mut a_pending = None;
    let mut b_entered = None;
    let mut b_data_read = None;
    let mut a_exited = None;
    let operation = (|| -> Result<()> {
        actor.wait_started(context.remaining("start the two-source event statement")?)?;
        hold_a.wait_until_entered(
            context
                .remaining("hold A manifest GET")?
                .min(Duration::from_secs(30)),
        )?;
        a_entered = Some(hold_a.read_exit_observation()?);
        hold_b.wait_until_entered(
            context
                .remaining("hold B manifest GET")?
                .min(Duration::from_secs(30)),
        )?;
        let b_held = hold_b.read_exit_observation()?;
        b_entered = Some(b_held);
        ensure!(
            !b_held.upstream_body_complete
                && !b_held.exact_connection_closed
                && !b_held.upstream_error
                && completed_event_data_read(right).is_none(),
            "B produced rows or lost its exact manifest GET before its release: {b_held:?}"
        );
        hold_b.release();
        let deadline = Instant::now()
            + context
                .remaining("B split and data read while A is held")?
                .min(Duration::from_secs(30));
        loop {
            if let Some(event) = completed_event_data_read(right) {
                b_data_read = Some(serde_json::json!({
                    "request_id": event.request_id, "connection_id": event.connection_id,
                    "body_bytes": event.bytes, "proxy_elapsed_millis": event.elapsed_millis,
                }));
                break;
            }
            ensure!(
                Instant::now() < deadline,
                "B did not read its event Parquet file while A was held"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        let observed = hold_a.read_exit_observation()?;
        ensure!(
            !observed.upstream_body_complete
                && !observed.exact_connection_closed
                && !observed.upstream_error
                && !left.event_log().iter().any(|event| {
                    event.request_id == observed.request_id
                        && event.kind == DelayedS3EventKind::UpstreamStarted
                }),
            "A's exact manifest GET did not remain held when B read its event file: {observed:?}"
        );
        a_pending = Some(observed);
        hold_a.release();
        hold_a.wait_until_forwarded(context.remaining("finish A manifest read")?)?;
        let mut rows =
            actor.receive(context.remaining("receive exact event rows from both sources")?)??;
        rows.sort_unstable();
        ensure!(rows == [101, 202], "two-source event rows differ: {rows:?}");
        let exited = hold_a.read_exit_observation()?;
        ensure!(
            exited.upstream_body_complete && !exited.upstream_error,
            "A's original manifest read did not complete: {exited:?}"
        );
        a_exited = Some(exited);
        Ok(())
    })();
    let mut cleanup = Vec::new();
    if operation.is_err()
        && let Err(error) = actor.cancel(context)
    {
        cleanup.push(error.context("cancel the original event statement"));
    }
    hold_a.release();
    hold_b.release();
    if let Err(error) = actor.finish_with(context, |result| {
        result.map(|_| ()).map_err(anyhow::Error::from)
    }) {
        cleanup.push(error.context("join the original two-source event statement"));
    }
    if let Err(error) =
        await_resource_convergence(context, &baseline, "held Iceberg manifest round")
    {
        cleanup.push(error.context("exit after the held Iceberg manifest round"));
    }
    let evidence = (|| -> Result<()> {
        fs::write(
            context.scenario_root().join("held-event-round.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "a_manifest_entered": a_entered,
                "a_manifest_when_b_read": a_pending,
                "b_manifest_before_release": b_entered,
                "b_parquet_read_before_a_release": b_data_read,
                "a_manifest_after_release": a_exited,
                "operation_error": operation.as_ref().err().map(connector_failure_receipt),
                "cleanup_errors": cleanup.iter().map(connector_failure_receipt).collect::<Vec<_>>(),
            }))?,
        )?;
        Ok(())
    })();
    if let Err(error) = evidence {
        cleanup.push(error.context("persist held Iceberg manifest round evidence"));
    }
    finish_connector_operation(operation, cleanup)?;
    context.action("observed B's event Parquet read while A's original manifest GET was held in the same statement");

    let cancel_hold = hold_manifest(left, &a, "event_manifest_a")?;
    cancel_held_read(
        context,
        left,
        &cancel_hold,
        cancellation_sql,
        "held-event-manifest-cancel",
    )?;
    context.action("cancelled a real held event manifest GET and observed its exact I/O exit");
    Ok(())
}

fn completed_event_data_read(
    proxy: &DelayedS3Proxy,
) -> Option<novarocks_cluster_harness::delayed_s3::DelayedS3Event> {
    proxy.event_log().into_iter().find(|event| {
        event.object_id.as_deref() == Some("event_data_b")
            && event.kind == DelayedS3EventKind::BodyComplete
            && event.method.as_str() == "GET"
            && event.bytes > 0
    })
}

fn verify_functional_rows(connection: &mut SqlSession, sql: &str) -> Result<()> {
    let rows: Vec<u64> = connection
        .execute(sql)
        .and_then(unsigned_rows)
        .context("read multi-file Iceberg rows")?;
    verify_functional_result(rows)
}
fn verify_functional_result(rows: Vec<u64>) -> Result<()> {
    ensure!(
        rows.iter().copied().eq(0..MULTI_ROWS),
        "multi-file Iceberg rows differ from the independent ordered ID oracle"
    );
    Ok(())
}

/// Each finite actor checks an independent input oracle; client agreement alone
/// does not establish correctness. Joining all actors precedes error reporting.
fn run_range_clients(context: &mut ScenarioContext, table: &str, short: bool) -> Result<()> {
    let baseline = resource_baseline(context)?;
    let sql = if short {
        format!("SELECT id, value FROM {table} WHERE id BETWEEN 1 AND 10 ORDER BY id")
    } else {
        format!(
            "SELECT id FROM {table} WHERE id BETWEEN 0 AND {} ORDER BY id",
            MULTI_ROWS - 1
        )
    };
    let checks = (0..4)
        .map(|index| {
            let sql = sql.clone();
            Box::new(
                move |connection: &mut SqlSession, statements: &ActorStatements| -> Result<()> {
                    if short {
                        let actual = unsigned_pairs(statements.run(connection, &sql)??)?;
                        let expected = (1..=10).map(|id| (id, 3 * id)).collect::<Vec<_>>();
                        ensure!(
                            actual == expected,
                            "short-range client {index} rows differ: {actual:?}"
                        );
                    } else {
                        verify_functional_result(unsigned_rows(
                            statements.run(connection, &sql)??,
                        )?)
                        .with_context(|| format!("multi-file range client {index}"))?;
                    }
                    Ok(())
                },
            ) as ConnectorCheck
        })
        .collect();
    let execution = run_checks(
        context,
        if short {
            "short-range"
        } else {
            "multi-file-range"
        },
        checks,
    );
    let exit = await_resource_convergence(context, &baseline, "concurrent range clients");
    let evidence = fs::write(
        context.scenario_root().join("range-concurrent-exit.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "short_fixture":short,"actors":4,"execution_error":execution.as_ref().err().map(ToString::to_string),
            "resource_exit_error":exit.as_ref().err().map(ToString::to_string),
        }))?,
    );
    execution?;
    exit?;
    evidence?;
    Ok(())
}
