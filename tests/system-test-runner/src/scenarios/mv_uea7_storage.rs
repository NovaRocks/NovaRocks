// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this
// file to you under the Apache License, Version 2.0 (the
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

use super::mv_recovery::control_plan::{self, FeLaunchIntent};
use super::mv_recovery::private_aggregate::{publication_points, state_binding, summary};
use super::mv_uea7::{
    ManagedMvRestFixture, assert_rows, execute, full_refresh_orders, require_preconfigured_catalog,
    require_three_backends, select_catalog_and_namespace,
};
use super::mv_uea7::{mv_public_error, mv_text_lines};
use super::mv_uea7_documents::{current_mv_storage_name, load_metadata, load_mv_storage_metadata};
use crate::actors::sql::{SqlSession, StatementFailure};
use crate::scenario::{Scenario, ScenarioContext, ScenarioFeatures, ScenarioLaunchConfig};
use crate::scenario::{ScenarioDeclaration, ScenarioFixture, ScenarioObservation};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_cluster_harness::recording_rest_catalog::RestTransportFailure;
use novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan;
use novarocks_test_functional_catalog::{InputKind, OwnedInput};
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

#[path = "mv_uea7_storage/persistent_hash.rs"]
mod persistent_hash;

const CATALOG: &str = "uea7_mv_storage";
const NAMESPACE: &str = "ns";
const VIEW: &str = "orders_mv";
const WRITE_SESSION_MARKER: &str = "novarocks.write.session.v1";

#[derive(Default)]
pub(super) struct MvStorageContract {
    fixture: Mutex<Option<ManagedMvRestFixture>>,
}

impl Scenario for MvStorageContract {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("mv.storage")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_fixture(ScenarioFixture::PrivateRestWithSpark)
            .with_environment(crate::scenarios::declarations::DOCKER_ENVIRONMENT)
            .with_workers(3)
            .with_heavy(crate::scenarios::declarations::PROVIDER_FIXTURE)
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize original rewrite and provider storage checks",
            ));
        declaration.owned_inputs.extend([
            OwnedInput {
                path: "tests/system-test-runner/src/scenarios/mv_uea7_storage/persistent_hash.rs"
                    .into(),
                kind: InputKind::Member,
            },
            OwnedInput {
                path:
                    "tests/system-test-runner/src/scenarios/mv_uea7_storage/persistent_hash.scala"
                        .into(),
                kind: InputKind::Member,
            },
        ]);
        declaration
    }

    fn name(&self) -> &'static str {
        "mv/storage-contract"
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config_until(
        &self,
        scenario_root: &Path,
        deadline: Instant,
    ) -> Result<ScenarioLaunchConfig> {
        let (rest, launch) =
            ManagedMvRestFixture::start_recorded(scenario_root, CATALOG, deadline)?;
        let barrier_dir = scenario_root.join("mv-rewrite-final-barrier");
        fs::create_dir_all(&barrier_dir).context("create final MV rewrite barrier directory")?;
        let mut fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        ensure!(
            fixture.is_none(),
            "managed MV fixture was initialized more than once"
        );
        *fixture = Some(rest);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        scenario_root: &Path,
        cluster_size: usize,
        original_deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        control_plan::plan(
            cluster_size,
            original_deadline,
            vec![
                FeLaunchIntent::ObservedMvActions(vec![control_plan::rewrite(
                    "storage-final-rewrite",
                    CATALOG,
                    NAMESPACE,
                    control_plan::STORAGE_REWRITE_TOKEN,
                    &scenario_root.join("mv-rewrite-final-barrier"),
                )]),
                FeLaunchIntent::Ordinary,
            ],
        )
        .map(Some)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let rest_uri = {
            let fixture = self
                .fixture
                .lock()
                .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
            let fixture = fixture
                .as_ref()
                .context("managed MV fixture is missing after cluster launch")?;
            fixture.rest_uri().to_owned()
        };

        let mut conn = connect(context)?;
        require_preconfigured_catalog(&mut conn, CATALOG, context.deadline())?;
        execute(
            context,
            &mut conn,
            "create managed MV namespace",
            &format!("CREATE SCHEMA {CATALOG}.{NAMESPACE}"),
        )?;
        if let Err(original_failure) = execute(
            context,
            &mut conn,
            "create row-lineage source table",
            &format!(
                "CREATE TABLE {CATALOG}.{NAMESPACE}.orders (k1 INT, v2 BIGINT) \
                 WITH (format_version = 3)"
            ),
        ) {
            let unknown = original_failure
                .chain()
                .find_map(|cause| cause.downcast_ref::<StatementFailure>())
                .and_then(|failure| mv_public_error(failure).ok())
                .is_some_and(|error| error.message.contains("[CommitUnknown]"));
            return match self.observe_source_create_failure(context, &rest_uri, unknown) {
                Ok(()) => Err(original_failure),
                Err(diagnostic) => Err(original_failure.context(format!(
                    "could not retain source CREATE fixture observation: {diagnostic:#}"
                ))),
            };
        }
        execute(
            context,
            &mut conn,
            "insert source rows for a decisive aggregate rewrite",
            &format!(
                "INSERT INTO {CATALOG}.{NAMESPACE}.orders \
                 SELECT CASE WHEN n % 2 = 0 THEN 1 ELSE 2 END, \
                 CAST(n % 100 AS BIGINT) \
                 FROM TABLE(sequence(1, 4000)) t(n)"
            ),
        )?;
        select_catalog_and_namespace(context, &mut conn, CATALOG)?;
        execute(
            context,
            &mut conn,
            "create document-managed Iceberg MV without publishing",
            "CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, SUM(v2) AS total FROM orders GROUP BY k1",
        )?;
        let storage = current_mv_storage_name(context, &rest_uri, NAMESPACE, VIEW)?;
        let created = load_metadata(context, &rest_uri, NAMESPACE, &storage)?;
        let (state_name, state_uuid) = state_binding(&created)?;
        let state = load_metadata(context, &rest_uri, NAMESPACE, &state_name)?;
        ensure!(state["table-uuid"].as_str() == Some(state_uuid.as_str()));
        ensure!(created["snapshots"].as_array().is_some_and(Vec::is_empty));
        ensure!(state["snapshots"].as_array().is_some_and(Vec::is_empty));

        let first_commits_before = self.recorded_table_commits(&storage)?;
        execute(
            context,
            &mut conn,
            "publish the first exact MV output",
            "REFRESH MATERIALIZED VIEW orders_mv",
        )?;
        let first = load_mv_storage_metadata(context, &rest_uri, NAMESPACE, VIEW)?;
        let state_first = load_metadata(context, &rest_uri, NAMESPACE, &state_name)?;
        let source_first = load_metadata(context, &rest_uri, NAMESPACE, "orders")?;
        assert_aggregate_publication(&first, &state_first, &source_first, &state_uuid)?;
        assert_aggregate_full_result(&created, &first)?;
        ensure!(state_binding(&first)? == (state_name.clone(), state_uuid.clone()));
        ensure!(self.recorded_table_commits(&storage)? == first_commits_before + 1);
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total FROM orders_mv ORDER BY k1",
            &[(1, 98_000), (2, 100_000)],
            "read the first publication directly",
        )?;
        require_rewrite(context, &mut conn)?;
        let mut independent_reader = connect(context)?;
        select_catalog_and_namespace(context, &mut independent_reader, CATALOG)?;
        require_rewrite(context, &mut independent_reader)?;
        context.action("execute EXPLAIN ANALYZE through the final query plan");
        let analyzed: Vec<(String,)> = mv_text_lines(
            &independent_reader
                .execute("EXPLAIN ANALYZE SELECT k1, SUM(v2) FROM orders GROUP BY k1 ORDER BY k1")
                .context("execute final plan with MV rewrite candidate")?,
        )?;
        ensure!(
            analyzed
                .iter()
                .any(|(line,)| line.contains("rewritten with mv: orders_mv")),
            "EXPLAIN ANALYZE final plan did not select the MV: {analyzed:?}"
        );
        drop(independent_reader);
        require_actual_rewrite_barrier(context)?;
        drop(conn);

        context.action("restart FE while preserving the private REST catalog and its MV documents");
        let deadline = context.deadline();
        context
            .handle()
            .restart_fe_until(deadline)
            .context("restart FE after the first MV publication")?;
        let mut conn = connect(context)?;
        assert_rows(
            context,
            &mut conn,
            &format!("SELECT k1, total FROM {CATALOG}.{NAMESPACE}.{VIEW} ORDER BY k1"),
            &[(1, 98_000), (2, 100_000)],
            "read the exact last publication on the restarted FE",
        )?;
        ensure!(first == load_mv_storage_metadata(context, &rest_uri, NAMESPACE, VIEW)?);
        ensure!(state_first == load_metadata(context, &rest_uri, NAMESPACE, &state_name)?);
        select_catalog_and_namespace(context, &mut conn, CATALOG)?;
        let deprecated = conn.execute(format!(
            "CALL novarocks_mv_resume_management('{CATALOG}', '{NAMESPACE}', '{VIEW}', 'x', 'y', 'runner', 'retired')"
        )).expect_err("the retired operator action must be refused");
        let _ = mv_public_error(&deprecated)?;
        execute(
            context,
            &mut conn,
            "insert source changes after process replacement",
            "INSERT INTO orders VALUES (1, 5), (2, 7)",
        )?;
        let commits_before = self.recorded_table_commits(&storage)?;
        full_refresh_orders(
            context,
            &mut conn,
            "replace the result through an exact full refresh",
        )?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total FROM orders_mv ORDER BY k1",
            &[(1, 98_005), (2, 100_007)],
            "read the second publication directly",
        )?;
        let second = load_mv_storage_metadata(context, &rest_uri, NAMESPACE, VIEW)?;
        let state_second = load_metadata(context, &rest_uri, NAMESPACE, &state_name)?;
        let source_second = load_metadata(context, &rest_uri, NAMESPACE, "orders")?;
        assert_aggregate_publication(&second, &state_second, &source_second, &state_uuid)?;
        assert_aggregate_full_result(&first, &second)?;
        ensure!(self.recorded_table_commits(&storage)? == commits_before + 1);
        ensure!(state_binding(&second)? == (state_name.clone(), state_uuid));
        ensure!(state_first["current-snapshot-id"] != state_second["current-snapshot-id"]);
        let forbidden = conn
            .execute(format!("DROP TABLE {CATALOG}.{NAMESPACE}.{state_name}"))
            .expect_err("ordinary SQL must refuse private state DROP");
        let _ = mv_public_error(&forbidden)?;
        conn.execute("INSERT INTO orders VALUES (1, 11)")?;
        let advanced = load_metadata(context, &rest_uri, NAMESPACE, "orders")?;
        ensure!(advanced["current-snapshot-id"] != source_second["current-snapshot-id"]);
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(context.remaining("remove the isolated state table externally")?)
            .build()?;
        client
            .delete(format!(
                "{}/v1/namespaces/{NAMESPACE}/tables/{state_name}",
                rest_uri.trim_end_matches('/')
            ))
            .send()?
            .error_for_status()?;
        require_unusable_state(&mut conn)?;
        ensure!(second == load_mv_storage_metadata(context, &rest_uri, NAMESPACE, VIEW)?);
        let state_url = format!(
            "{}/v1/namespaces/{NAMESPACE}/tables/{state_name}",
            rest_uri.trim_end_matches('/')
        );
        let state_schema = state_second["schemas"]
            .as_array()
            .context("private T has no schemas")?
            .iter()
            .find(|schema| schema["schema-id"] == state_second["current-schema-id"])
            .context("private T has no current schema")?;
        let owner_slot = "novarocks.doc.v2.slot.novarocks.mv.aggregate-state~owner";
        let claimed_owner = state_second["properties"][owner_slot]
            .as_str()
            .context("private T lacks its original owner slot")?;
        client
            .post(format!(
                "{}/v1/namespaces/{NAMESPACE}/tables",
                rest_uri.trim_end_matches('/')
            ))
            .json(
                &serde_json::json!({"name":state_name, "schema":state_schema, "properties":{
                    "format-version":"3", (owner_slot):claimed_owner,
                }}),
            )
            .send()?
            .error_for_status()?;
        let foreign = load_metadata(context, &rest_uri, NAMESPACE, &state_name)?;
        ensure!(
            foreign["table-uuid"] != state_second["table-uuid"]
                && foreign["properties"][owner_slot].as_str() == Some(claimed_owner)
        );
        require_unusable_state(&mut conn)?;
        ensure!(second == load_mv_storage_metadata(context, &rest_uri, NAMESPACE, VIEW)?);
        ensure!(foreign == load_metadata(context, &rest_uri, NAMESPACE, &state_name)?);
        execute(
            context,
            &mut conn,
            "drop the original MV and leave the foreign table untouched",
            "DROP MATERIALIZED VIEW orders_mv",
        )?;
        ensure!(foreign == load_metadata(context, &rest_uri, NAMESPACE, &state_name)?);
        conn.execute("CREATE MATERIALIZED VIEW orders_mv AS SELECT k1, SUM(v2) AS total FROM orders GROUP BY k1")?;
        conn.execute("REFRESH MATERIALIZED VIEW orders_mv")?;
        let rebuilt = load_mv_storage_metadata(context, &rest_uri, NAMESPACE, VIEW)?;
        let (rebuilt_state, rebuilt_uuid) = state_binding(&rebuilt)?;
        ensure!(rebuilt_state != state_name && rebuilt["table-uuid"] != second["table-uuid"]);
        let rebuilt_t = load_metadata(context, &rest_uri, NAMESPACE, &rebuilt_state)?;
        assert_aggregate_publication(&rebuilt, &rebuilt_t, &advanced, &rebuilt_uuid)?;
        assert_rows(
            context,
            &mut conn,
            "SELECT k1, total FROM orders_mv ORDER BY k1",
            &[(1, 98_016), (2, 100_007)],
            "verify the new private binding's visible result",
        )?;
        execute(
            context,
            &mut conn,
            "drop the public aggregate MV",
            "DROP MATERIALIZED VIEW orders_mv",
        )?;
        ensure!(
            load_metadata(context, &rest_uri, NAMESPACE, &rebuilt_state).is_err(),
            "the exact owned state table survived DROP"
        );
        ensure!(
            foreign == load_metadata(context, &rest_uri, NAMESPACE, &state_name)?,
            "REFRESH, re-creation or DROP changed a same-name foreign state object"
        );
        client.delete(state_url).send()?.error_for_status()?;
        verify_empty_aggregate_results(context, &mut conn)?;
        verify_aggregate_partition_isolation(context, &mut conn)?;
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        persistent_hash::verify(
            context,
            &mut conn,
            fixture.as_ref().context("managed MV fixture is missing")?,
        )?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?
            .take();
        let Some(mut fixture) = fixture else {
            return Ok(());
        };
        fixture.shutdown()
    }
}

fn require_unusable_state(conn: &mut SqlSession) -> Result<()> {
    for enabled in [true, false] {
        conn.execute(format!(
            "SET SESSION {CATALOG}.incremental_refresh_enabled = {enabled}"
        ))?;
        for command in ["EXPLAIN REFRESH", "REFRESH"] {
            let failure = conn
                .execute(format!("{command} MATERIALIZED VIEW orders_mv"))
                .expect_err("stale aggregate MV must refuse missing or foreign private state");
            mv_public_error(&failure)?;
        }
    }
    conn.execute(format!(
        "RESET SESSION {CATALOG}.incremental_refresh_enabled"
    ))?;
    Ok(())
}

fn verify_aggregate_partition_isolation(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
) -> Result<()> {
    for sql in [
        "CREATE TABLE partition_orders (region VARCHAR, store VARCHAR, amount BIGINT) WITH (format_version=3, partitioning=ARRAY['region'])",
        "INSERT INTO partition_orders SELECT 'east', 'shared', mod(n, 8191) FROM TABLE(sequence(1, 196608)) AS cold(n)",
        "INSERT INTO partition_orders VALUES ('west', 'shared', 14)",
        "CREATE MATERIALIZED VIEW isolated_groups AS SELECT region, store, COUNT(*) AS n, SUM(amount) AS total FROM partition_orders GROUP BY region, store",
        "CREATE MATERIALIZED VIEW crossing_groups AS SELECT store, COUNT(*) AS n, SUM(amount) AS total FROM partition_orders GROUP BY store",
        "REFRESH MATERIALIZED VIEW isolated_groups",
        "REFRESH MATERIALIZED VIEW crossing_groups",
        "DELETE FROM partition_orders WHERE region = 'west'",
    ] {
        execute(
            context,
            conn,
            "prepare an exact identity partition replacement and its cross-partition control",
            sql,
        )?;
    }
    let isolation =
        mv_text_lines(&conn.execute("EXPLAIN REFRESH MATERIALIZED VIEW isolated_groups")?)?;
    let crossing =
        mv_text_lines(&conn.execute("EXPLAIN REFRESH MATERIALIZED VIEW crossing_groups")?)?;
    fs::write(
        context
            .scenario_root()
            .join("aggregate-partition-isolation.json"),
        serde_json::to_vec_pretty(
            &serde_json::json!({ "isolated": isolation, "crossing": crossing }),
        )?,
    )?;
    ensure!(
        isolation
            .iter()
            .any(|(line,)| line == "MV refresh: PartitionReplace"),
        "isolated group replacement was not selected: {isolation:?}"
    );
    ensure!(
        crossing
            .iter()
            .all(|(line,)| line != "MV refresh: PartitionReplace"),
        "cross-partition groups were admitted for exact replacement: {crossing:?}"
    );
    for sql in [
        "REFRESH MATERIALIZED VIEW isolated_groups",
        "REFRESH MATERIALIZED VIEW crossing_groups",
    ] {
        execute(context, conn, "refresh the complete visible group bag", sql)?;
    }
    conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    ensure!(conn.execute("SELECT * FROM isolated_groups ORDER BY region, store")?.rows == conn.execute(
        "SELECT region, store, COUNT(*), SUM(amount) FROM partition_orders GROUP BY region, store ORDER BY region, store")?.rows);
    ensure!(conn.execute("SELECT * FROM crossing_groups ORDER BY store")?.rows == conn.execute(
        "SELECT store, COUNT(*), SUM(amount) FROM partition_orders GROUP BY store ORDER BY store")?.rows);
    for sql in [
        "DROP MATERIALIZED VIEW isolated_groups",
        "DROP MATERIALIZED VIEW crossing_groups",
        "DROP TABLE partition_orders",
    ] {
        execute(context, conn, "drop the partition replacement fixture", sql)?;
    }
    Ok(())
}

fn verify_empty_aggregate_results(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
) -> Result<()> {
    use crate::actors::sql::TrinoValue;
    for sql in [
        "CREATE TABLE empty_orders (k BIGINT) WITH (format_version=3)",
        "CREATE MATERIALIZED VIEW empty_groups AS SELECT k, COUNT(*) AS n FROM empty_orders GROUP BY k",
        "CREATE MATERIALIZED VIEW empty_total AS SELECT COUNT(*) AS n FROM empty_orders",
        "REFRESH MATERIALIZED VIEW empty_groups",
        "REFRESH MATERIALIZED VIEW empty_total",
    ] {
        execute(
            context,
            conn,
            "publish a previously empty aggregate source",
            sql,
        )?;
    }
    ensure!(conn.execute("SELECT * FROM empty_groups")?.rows.is_empty());
    ensure!(conn.execute("SELECT * FROM empty_total")?.rows == [vec![TrinoValue::Integer(0)]]);
    for sql in [
        "INSERT INTO empty_orders VALUES (7)",
        "REFRESH MATERIALIZED VIEW empty_groups",
        "REFRESH MATERIALIZED VIEW empty_total",
    ] {
        execute(context, conn, "advance a formerly empty source", sql)?;
    }
    ensure!(
        conn.execute("SELECT * FROM empty_groups")?.rows
            == [vec![TrinoValue::Integer(7), TrinoValue::Integer(1)]]
    );
    ensure!(conn.execute("SELECT * FROM empty_total")?.rows == [vec![TrinoValue::Integer(1)]]);
    for sql in [
        "DROP MATERIALIZED VIEW empty_groups",
        "DROP MATERIALIZED VIEW empty_total",
        "DROP TABLE empty_orders",
    ] {
        execute(context, conn, "remove the empty-source fixture", sql)?;
    }
    Ok(())
}

impl MvStorageContract {
    fn observe_source_create_failure(
        &self,
        context: &ScenarioContext,
        rest: &str,
        commit_unknown: bool,
    ) -> Result<()> {
        let forwarding = self
            .fixture
            .lock()
            .ok()
            .and_then(|fixture| fixture.as_ref()?.recorded_forwarding().ok());
        let lookup = if commit_unknown {
            observe_original_orders(context, rest)
        } else {
            serde_json::json!({"state": "not_requested"})
        };
        fs::write(
            context
                .scenario_root()
                .join("source-create-rest-failure.json"),
            serde_json::to_vec_pretty(&serde_json::json!({
                "rest_forwarding": forwarding,
                "original_table_lookup": lookup,
            }))?,
        )?;
        Ok(())
    }

    fn recorded_table_commits(&self, storage: &str) -> Result<usize> {
        let fixture = self
            .fixture
            .lock()
            .map_err(|_| anyhow::anyhow!("managed MV fixture lock poisoned"))?;
        let requests = fixture
            .as_ref()
            .context("managed MV fixture is missing")?
            .recorded_requests()?;
        let target = format!("/v1/namespaces/{NAMESPACE}/tables/{storage}");
        Ok(requests
            .iter()
            .filter(|r| {
                r.method == "POST" && r.path_and_query.split('?').next() == Some(target.as_str())
            })
            .count())
    }
}

/// Observe the exact owned table at one point in time. A missing response or
/// a 404 cannot resolve an in-flight CREATE, and no original mutation is retried.
fn observe_original_orders(context: &ScenarioContext, rest: &str) -> Value {
    let Ok(remaining) = context.remaining("observe the exact original CREATE target") else {
        return serde_json::json!({"state": "out_of_time"});
    };
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(remaining.min(Duration::from_secs(3)))
        .build();
    let Ok(client) = client else {
        return serde_json::json!({"state": "client_unavailable"});
    };
    let started = Instant::now();
    let response = client
        .get(format!(
            "{}/v1/namespaces/{NAMESPACE}/tables/orders",
            rest.trim_end_matches('/')
        ))
        .send();
    let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    match response {
        Ok(response) => serde_json::json!({"state": "observed_status",
            "status": response.status().as_u16(), "elapsed_ms": elapsed_ms}),
        Err(error) => serde_json::json!({"state": "transport_failure",
            "failure": RestTransportFailure::classify(&error), "elapsed_ms": elapsed_ms}),
    }
}

struct RewriteHold(PathBuf);

impl RewriteHold {
    fn create(path: PathBuf) -> Result<Self> {
        fs::write(&path, "hold\n").with_context(|| format!("create {}", path.display()))?;
        Ok(Self(path))
    }

    fn release(self) -> Result<()> {
        match fs::remove_file(&self.0) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error).with_context(|| format!("release {}", self.0.display())),
        }
    }
}

impl Drop for RewriteHold {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn require_actual_rewrite_barrier(context: &mut ScenarioContext) -> Result<()> {
    let barrier_dir = context.scenario_root().join("mv-rewrite-final-barrier");
    let marker = barrier_dir.join("mvx4-completed-mv-target-frozen.marker");
    if marker.exists() {
        fs::remove_file(&marker).context("remove stale final MV rewrite marker")?;
    }
    let hold = RewriteHold::create(barrier_dir.join("mvx4-rewrite-hold.trigger"))?;
    let query = match control_plan::ObservedQuery::start(
        context,
        CATALOG,
        NAMESPACE,
        control_plan::STORAGE_REWRITE_TOKEN,
    ) {
        Ok(query) => query,
        Err(error) => return control_plan::with_cleanup(Err(error), hold.release()),
    };
    let phase = (|| -> Result<()> {
        context.action("wait for actual query to freeze its completed MV plan and read access");
        while !marker.exists() {
            if query.is_finished() {
                bail!("actual query completed before completed MV plan freeze");
            }
            context.remaining("wait for actual completed MV plan")?;
            thread::sleep(Duration::from_millis(100));
        }
        Ok(())
    })();
    let released = hold.release();
    let rows =
        query.finish_after_release(context, phase, released, "finish actual MV rewrite query")?;
    ensure!(
        rows == [(1, 98_000), (2, 100_000)],
        "actual MV query returned {rows:?}"
    );
    context.action("actual query froze and consumed its completed MV plan");
    Ok(())
}

fn require_rewrite(context: &mut ScenarioContext, conn: &mut SqlSession) -> Result<()> {
    context.remaining("explain base aggregate rewrite")?;
    context.action("verify the base aggregate rewrites onto the published MV");
    let plan: Vec<(String,)> = mv_text_lines(
        &conn
            .execute("EXPLAIN SELECT k1, SUM(v2) FROM orders GROUP BY k1 ORDER BY k1")
            .context("explain aggregate over the MV source")?,
    )?;
    ensure!(
        plan.iter()
            .any(|(line,)| line.contains("rewritten with mv: orders_mv")),
        "published MV did not rewrite the base aggregate: {plan:?}; {}",
        context.diagnostics()
    );
    Ok(())
}

fn assert_aggregate_publication(
    result: &Value,
    state: &Value,
    source: &Value,
    state_uuid: &str,
) -> Result<()> {
    let s = result["current-snapshot-id"]
        .as_i64()
        .context("missing result head")?;
    let t = state["current-snapshot-id"]
        .as_i64()
        .context("missing state head")?;
    let w = source["current-snapshot-id"]
        .as_i64()
        .context("missing source head")?;
    let (private, input) = publication_points(summary(result, s)?)?;
    ensure!((private, input) == (t, w) && state["table-uuid"].as_str() == Some(state_uuid));
    ensure!(
        summary(state, t)?["novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state"]
            .is_string()
    );
    Ok(())
}

fn assert_aggregate_full_result(before: &Value, after: &Value) -> Result<()> {
    let snapshots = after["snapshots"]
        .as_array()
        .context("missing result history")?;
    let prior = before["current-snapshot-id"].as_i64().filter(|id| *id > 0);
    let head = after["current-snapshot-id"]
        .as_i64()
        .context("missing result head")?;
    let append = snapshots
        .iter()
        .find(|s| s["snapshot-id"].as_i64() == Some(head))
        .context("missing result append snapshot")?;
    let delete = snapshots
        .iter()
        .find(|s| s["snapshot-id"] == append["parent-snapshot-id"])
        .context("missing paired result delete snapshot")?;
    let uuid = before["table-uuid"]
        .as_str()
        .context("missing result UUID")?;
    ensure!(after["table-uuid"].as_str() == Some(uuid));
    assert_full_refresh_snapshots(uuid, prior, delete, append)
}

pub(super) fn assert_full_refresh_snapshots(
    table_uuid: &str,
    previous: Option<i64>,
    delete: &Value,
    append: &Value,
) -> Result<()> {
    use super::mv_uea7_documents::wire::RECORD;
    const STAGE: &str = "novarocks.mv.full-refresh-stage.v1";
    ensure!(
        delete["summary"]["operation"] == "delete"
            && append["summary"]["operation"] == "append"
            && delete["parent-snapshot-id"].as_i64() == previous
            && append["parent-snapshot-id"] == delete["snapshot-id"]
            && delete["sequence-number"]
                .as_i64()
                .and_then(|seq| seq.checked_add(1))
                == append["sequence-number"].as_i64(),
        "FULL did not publish consecutive delete and append snapshots rooted at its original main"
    );
    let delete_summary = delete["summary"]
        .as_object()
        .context("FULL delete summary missing")?;
    ensure!(
        ["total-records", "total-data-files", "total-delete-files"]
            .iter()
            .all(|key| delete["summary"][*key].as_str() == Some("0"))
            && delete_summary
                .keys()
                .all(|key| key == STAGE || !key.starts_with("novarocks.")),
        "FULL delete must be empty and carry only its private stage witness"
    );
    let append_summary = &append["summary"];
    let session = append_summary[WRITE_SESSION_MARKER]
        .as_str()
        .context("FULL append session missing")?;
    let witness: Value = serde_json::from_str(
        delete_summary
            .get(STAGE)
            .and_then(Value::as_str)
            .context("FULL delete stage witness missing")?,
    )
    .context("FULL delete stage witness is invalid JSON")?;
    let operation: [u8; 16] = serde_json::from_value(witness["operation_id"].clone())
        .context("FULL delete stage witness has no operation ID")?;
    let nonce: [u8; 16] = serde_json::from_value(witness["attempt_nonce"].clone())
        .context("FULL delete stage witness has no attempt nonce")?;
    let operation_hex: String = operation.iter().map(|byte| format!("{byte:02x}")).collect();
    ensure!(
        witness["version"] == 1
            && witness.as_object().is_some_and(|fields| fields.len() == 8)
            && witness["table_uuid"].as_str() == Some(table_uuid)
            && witness.get("asserted_parent") == Some(&serde_json::json!(previous))
            && witness["delete_snapshot"] == delete["snapshot-id"]
            && witness["append_snapshot"] == append["snapshot-id"]
            && u32::try_from(witness["attempt_ordinal"].as_u64().unwrap_or(u64::MAX)).is_ok()
            && nonce[6] >> 4 == 7
            && nonce[8] >> 6 == 2
            && operation_hex == session.replace('-', "")
            && append_summary[RECORD].as_str().is_some(),
        "FULL delete stage witness does not bind the exact dispatch"
    );
    Ok(())
}

fn connect(context: &mut ScenarioContext) -> Result<SqlSession> {
    SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())
        .map_err(Into::into)
}
