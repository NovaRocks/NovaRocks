// SPDX-License-Identifier: Apache-2.0

//! Reuse a path only after the last reference and its reclamation have exited.
use super::connector::{self, connector_control_plan as controls};
use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use super::mv_uea7::{require_preconfigured_catalog, role_local_rest_catalog};
use super::trino_protocol::{
    await_settled_detail, query_detail_tasks, query_observation::with_original_query,
};
use crate::actors::sql::{SqlSession, integer_column, single_integer};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation, definition_input,
};
use anyhow::{Context, Result, ensure};
use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use novarocks_cluster_harness::delayed_s3::{
    DelayedS3Config, DelayedS3EventKind, DelayedS3HoldMode, DelayedS3Proxy, DelayedS3ReadMatch,
};
use novarocks_cluster_harness::isolated_iceberg_rest::IsolatedIcebergRestFixture;
use novarocks_cluster_harness::preconfigured_catalog::PreparedRoleCatalogDirectory;
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_cluster_harness::{RoleTarget, TestClusterOwner};
use novarocks_test_functional_catalog::InputKind;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const CATALOG: &str = "generation";
const TABLE: &str = "generation.inputs.sample";
const CONFLICT: &str = "generation.inputs.conflict";
const QUERY: &str = "SELECT sum(v) FROM generation.inputs.sample";
const KEYS: (&str, &str) = (
    "NOVAROCKS_GENERATION_ACCESS_KEY",
    "NOVAROCKS_GENERATION_SECRET_KEY",
);
const ROWS: i64 = 131072;

#[derive(Default)]
pub(super) struct Generation {
    fixture: Mutex<Option<Fixture>>,
    controls: controls::Owner,
}

struct Fixture {
    rest: IsolatedIcebergRestFixture,
    proxy: Option<DelayedS3Proxy>,
    cache: tempfile::TempDir,
}

impl Scenario for Generation {
    fn name(&self) -> &'static str {
        "connector/iceberg-file-generation"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "iceberg.read",
            secondary: &["object-storage"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivateRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind each aggregate to the only eligible data reader",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "Check object bodies, original query counters and generation changes",
            ));
        for file in [
            "src/scenarios/connector.rs",
            "src/scenarios/connector_control_plan.rs",
            "src/scenarios/mv_uea7.rs",
            "src/scenarios/sql_execution_controls.rs",
            "src/scenarios/trino_protocol/query_observation.rs",
        ] {
            declaration
                .owned_inputs
                .push(definition_input(file, InputKind::Container));
        }
        declaration
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("generation fixture poisoned"))?;
        ensure!(slot.is_none(), "duplicate generation fixture");
        let fixture = slot.insert(Fixture {
            rest: IsolatedIcebergRestFixture::start_until(root, deadline)?,
            proxy: None,
            cache: tempfile::tempdir_in(root)?,
        });
        let endpoints = fixture.rest.endpoints();
        let proxy = fixture.proxy.insert(DelayedS3Proxy::start(DelayedS3Config {
            downstream: endpoints.minio_endpoint.clone(),
            delay: Duration::ZERO,
        })?);
        let catalog = role_local_rest_catalog(
            CATALOG,
            &endpoints.rest_uri,
            &endpoints.rest_warehouse,
            proxy.endpoint(),
            KEYS,
            [
                ("iceberg.add-files-procedure.enabled".into(), "true".into()),
                ("fs.cache.enabled".into(), "true".into()),
            ]
            .into(),
        );
        let mut launch = ScenarioLaunchConfig::default();
        let identity = fixture.rest.static_s3_identity();
        for role in [
            &mut launch.child_environment.fe,
            &mut launch.child_environment.be,
        ] {
            role.insert(KEYS.0.into(), identity.access_key_id.clone());
            role.insert(KEYS.1.into(), identity.secret_access_key.clone());
        }
        let reader = PreparedRoleCatalogDirectory::prepare(&root.join("target"), &[catalog])?;
        reader.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Fe);
        reader.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(0));
        let other = PreparedRoleCatalogDirectory::prepare(&root.join("other"), &[])?;
        for index in 1..connector::ACCEPTANCE_WORKERS {
            other.apply_to_overlay(&mut launch.config_overlay, RoleTarget::Be(index));
        }
        connector::apply_reader_cache(fixture.cache.path(), &mut launch.config_overlay)?;
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let specs = (0..5)
            .map(|_| {
                controls::Spec::observed(QUERY.to_owned(), &[controls::READER, controls::GRPC])
            })
            .chain(std::iter::once(controls::Spec::observed(
                format!("SELECT sum(v) FROM {CONFLICT}"),
                &[controls::READER, controls::GRPC],
            )))
            .collect();
        self.controls
            .freeze(specs, false, &[], size, deadline)
            .map(Some)
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        connector::require_three_backends(context)?;
        connector::check_disk_managers(context)?;
        let baseline = connector::resource_baseline(context)?;
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("generation fixture poisoned"))?;
        let fixture = fixture.as_ref().context("missing generation fixture")?;
        let proxy = fixture.proxy.as_ref().context("missing proxy")?;
        let (user, port) = connector::sql_endpoint(context);
        let mut sql = SqlSession::new(&user, port, context.deadline())?;
        require_preconfigured_catalog(&mut sql, CATALOG, context.deadline())?;
        let actor = TrinoClient::new(
            port,
            &user,
            context.deadline(),
            &context.scenario_root().join("http"),
        )?;
        let store = fixture.rest.object_store();
        let path = format!(
            "{}/external/source.parquet",
            fixture.rest.endpoints().rest_warehouse
        );
        proxy.label_object(
            &format!(
                "/{}",
                path.strip_prefix("s3://")
                    .context("expected S3 warehouse")?
            ),
            "source",
        )?;
        let f1 = parquet(0)?;
        let f2 = parquet(ROWS)?;
        ensure!(f1.len() == f2.len() && f1 != f2, "fixture geometry changed");
        let register = format!(
            "ALTER TABLE {TABLE} EXECUTE add_files(location => '{path}', format => 'PARQUET')"
        );
        let entries = format!(
            r#"SELECT snapshot_id FROM generation.inputs."sample$entries" WHERE status <> 2 AND data_file.file_path = '{path}'"#
        );
        let snapshots = r#"SELECT snapshot_id FROM generation.inputs."sample$snapshots""#;
        let result = (|| -> Result<()> {
            sql.execute("CREATE SCHEMA generation.inputs")?;
            sql.execute(format!(
                "CREATE TABLE {TABLE} (v BIGINT) WITH (format_version = 2)"
            ))?;
            store.write(&path, f1)?;
            sql.execute(&register)?;
            let added = single_integer(&sql.execute(&entries)?)?;
            let total = ROWS * (ROWS - 1) / 2;
            let cold = self.scan(context, &actor, proxy, 0, total)?;
            let warm = self.scan(context, &actor, proxy, 1, total)?;
            ensure!(
                cold.iter().any(|r| !warm.contains(r)),
                "hot scan fetched every cold range"
            );
            let retained = indexed(context)?;
            ensure!(retained > 0, "no retained data");
            sql.execute(format!("INSERT INTO {TABLE} VALUES (0)"))?;
            let appended = self.scan(context, &actor, proxy, 2, total)?;
            sql.execute(format!("ALTER TABLE {TABLE} EXECUTE optimize_manifests"))?;
            ensure!(
                single_integer(&sql.execute(&entries)?)? == added,
                "rewrite changed original snapshot"
            );
            let rewritten = self.scan(context, &actor, proxy, 3, total)?;
            ensure!(
                cold.iter().any(|range| !warm.contains(range)
                    && !appended.contains(range)
                    && !rewritten.contains(range)),
                "append or manifest rewrite lost the original hot range"
            );
            sql.execute(format!("TRUNCATE TABLE {TABLE}"))?;
            ensure!(
                integer_column(&sql.execute(&entries)?)?.is_empty(),
                "live entry survived truncate"
            );
            sql.execute("SET SESSION generation.expire_snapshots_min_retention = '0s'")?;
            // This command awaits the original reclamation pass. The fixture
            // has one FE, no competing writer and no independent GC process.
            sql.execute(format!("ALTER TABLE {TABLE} EXECUTE expire_snapshots(retention_threshold => '0s', retain_last => 1)"))?;
            connector::await_resource_convergence(context, &baseline, "expire original reference")?;
            let remaining = integer_column(&sql.execute(snapshots)?)?;
            ensure!(
                remaining.len() == 1 && !remaining.contains(&added) && !store.exists(&path)?,
                "old snapshot or its file still exists"
            );
            ensure!(
                indexed(context)? >= retained,
                "old cache contents were retired"
            );
            store.write(&path, f2)?;
            sql.execute(&register)?;
            let replacement = single_integer(&sql.execute(&entries)?)?;
            ensure!(replacement != added, "registration reused old snapshot");
            let first = self.scan(context, &actor, proxy, 4, total + ROWS * ROWS)?;
            ensure!(
                first.iter().any(|r| cold.contains(r)
                    && !warm.contains(r)
                    && !appended.contains(r)
                    && !rewritten.contains(r)),
                "replacement never fetched the previously cached range"
            );
            context.action(format!("added snapshots {added} then {replacement}"));
            // A different object prevents an already warm range concealing
            // the actual conditional GET. Keep the layout and reader unchanged.
            let range = cold
                .iter()
                .find(|r| !warm.contains(r) && !appended.contains(r) && !rewritten.contains(r))
                .context("no cold data range")?
                .clone();
            let other = path.replace("source.parquet", "conflict.parquet");
            sql.execute(format!(
                "CREATE TABLE {CONFLICT} (v BIGINT) WITH (format_version = 2)"
            ))?;
            store.write(&other, parquet(0)?)?;
            sql.execute(format!("ALTER TABLE {CONFLICT} EXECUTE add_files(location => '{other}', format => 'PARQUET')"))?;
            self.conflict(
                context,
                &actor,
                proxy,
                DelayedS3ReadMatch {
                    method: "GET".parse()?,
                    object_path: format!(
                        "/{}",
                        other.strip_prefix("s3://").context("expected S3 path")?
                    ),
                    object_id: "conflict".into(),
                    range: Some(range),
                },
                || store.write(&other, parquet(ROWS)?),
            )
        })();
        let drop_conflict = sql
            .execute(format!("DROP TABLE IF EXISTS {CONFLICT}"))
            .map(drop)
            .map_err(Into::into);
        let cleanup = sql
            .execute(format!("DROP TABLE IF EXISTS {TABLE}"))
            .map(drop)
            .map_err(Into::into);
        controls::with_cleanup(result, controls::with_cleanup(drop_conflict, cleanup))
    }
    fn teardown(&self) -> Result<()> {
        if let Some(mut fixture) = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("generation fixture poisoned"))?
            .take()
        {
            drop(fixture.proxy.take());
            fixture.rest.shutdown()?;
        }
        Ok(())
    }
}

fn indexed(context: &mut ScenarioContext) -> Result<u64> {
    let metrics = context.handle().worker_metrics_text(0)?;
    ensure!(
        connector::disk_stat(&metrics, "evictions")? == 0,
        "generation pages were evicted"
    );
    connector::disk_stat(&metrics, "retained")
}

fn parquet(start: i64) -> Result<Vec<u8>> {
    let metadata =
        std::collections::HashMap::from([("PARQUET:field_id".to_owned(), "1".to_owned())]);
    let field = Field::new("v", DataType::Int64, false).with_metadata(metadata);
    let schema = Arc::new(Schema::new(vec![field]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values(start..start + ROWS))],
    )?;
    let mut out = Vec::new();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(&mut out, schema, Some(props))?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(out)
}

impl Generation {
    fn scan(
        &self,
        context: &mut ScenarioContext,
        actor: &TrinoClient,
        proxy: &DelayedS3Proxy,
        index: usize,
        expected: i64,
    ) -> Result<Vec<String>> {
        let selected = self.controls.take(index)?;
        let deadline = context.deadline();
        proxy.take_event_log()?;
        let mut observation = None;
        let result = with_original_query(actor, &selected.statement.sql, |query| {
            observation = Some(selected.statement.arm_client_query(
                context,
                &query.id,
                &selected.statement.sql,
            )?);
            let mut rows = Vec::new();
            while query.open {
                let page = query.get(actor)?.assert_success()?;
                if let Some(data) = page["data"].as_array() {
                    rows.extend_from_slice(data);
                }
            }
            ensure!(
                rows == [serde_json::json!([expected])],
                "incorrect file sum: {rows:?}"
            );
            let info = await_settled_detail(context, &query.details)?;
            let process = context.handle().worker_process_id(0)?.to_string();
            let mut cached = 0;
            let mut external = 0;
            for task in query_detail_tasks(&info) {
                for op in task["operatorSummaries"]
                    .as_array()
                    .context("operator summaries")?
                {
                    if op["operatorKind"] == "scan" {
                        ensure!(
                            task["workerProcessId"] == process,
                            "generation scan moved off worker A"
                        );
                        cached += op["metrics"]["bytesReadFromCache"]
                            .as_u64()
                            .context("cache bytes")?;
                        external += op["metrics"]["bytesReadExternally"]
                            .as_u64()
                            .context("external bytes")?;
                    }
                }
            }
            ensure!(
                if index == 0 || index == 4 {
                    external > 0
                } else {
                    cached > 0
                },
                "unexpected source counts for scan {index}: cached={cached} external={external}"
            );
            context.action(format!("{} cached={cached} external={external}", query.id));
            Ok(())
        });
        if let Some(obs) = observation {
            let cleanup =
                controls::settle_statement_observation(context, &obs, result.is_ok(), deadline);
            controls::with_cleanup(result, cleanup)?;
        } else {
            result?;
        }
        let events = proxy.take_event_log()?;
        let ranges = events
            .iter()
            .filter_map(|event| {
                if event.object_id.as_deref() != Some("source")
                    || event.kind != DelayedS3EventKind::BodyComplete
                    || event.method.as_str() != "GET"
                    || !events.iter().any(|headers| {
                        headers.request_id == event.request_id
                            && headers.kind == DelayedS3EventKind::UpstreamHeaders
                            && headers.status == Some(206)
                    })
                {
                    return None;
                }
                let range = event.range.as_ref()?;
                let (start, end) = range.strip_prefix("bytes=")?.split_once('-')?;
                let length = end
                    .parse::<u64>()
                    .ok()?
                    .checked_sub(start.parse().ok()?)?
                    .checked_add(1)?;
                (length == event.bytes).then(|| range.clone())
            })
            .collect::<Vec<_>>();
        context.action(format!("scan {index} ranges {ranges:?}"));
        Ok(ranges)
    }

    fn conflict(
        &self,
        context: &mut ScenarioContext,
        actor: &TrinoClient,
        proxy: &DelayedS3Proxy,
        key: DelayedS3ReadMatch,
        replace: impl FnOnce() -> Result<()>,
    ) -> Result<()> {
        let selected = self.controls.take(5)?;
        let deadline = context.deadline();
        proxy.take_event_log()?;
        let hold = proxy.hold_next_read_matching(key.clone(), DelayedS3HoldMode::BeforeForward)?;
        let mut observation = None;
        let result = with_original_query(actor, &selected.statement.sql, |query| {
            observation = Some(selected.statement.arm_client_query(
                context,
                &query.id,
                &selected.statement.sql,
            )?);
            let changed = hold
                .wait_until_entered(context.remaining("conditional GET")?)
                .and_then(|_| replace());
            hold.release();
            changed?;
            let mut failed = false;
            while query.open {
                let response = query.get(actor)?;
                ensure!(response.status == 200, "query transport failed");
                let page = response.json()?;
                ensure!(
                    page["data"].as_array().is_none_or(Vec::is_empty),
                    "published a mixed-generation result"
                );
                failed |= page["error"].is_object();
            }
            ensure!(failed, "conditional failure was lost");
            let events = proxy.take_event_log()?;
            let mut conflicts = 0;
            for event in events.iter().filter(|e| {
                e.object_id.as_ref() == Some(&key.object_id)
                    && e.method == key.method
                    && e.range == key.range
                    && e.kind == DelayedS3EventKind::UpstreamHeaders
            }) {
                ensure!(
                    event.status == Some(412),
                    "conditional mismatch was bypassed"
                );
                conflicts += 1;
            }
            ensure!(conflicts > 0, "missing If-Match conflict");
            Ok(())
        });
        if let Some(obs) = observation {
            let cleanup = controls::settle_statement_observation(context, &obs, false, deadline);
            controls::with_cleanup(result, cleanup)
        } else {
            result
        }
    }
}
