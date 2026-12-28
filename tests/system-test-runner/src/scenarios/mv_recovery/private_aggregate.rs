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

mod avg_conformance;
mod binding;
mod conformance;

pub(super) use conformance::AggregateConformance;
mod distinct_all_null;
mod distinct_fixture;
mod distinct_present;
mod floating_extrema_full;
mod hll_conformance;
mod join_empty_scope;
mod l3_cold;
pub(super) use l3_cold::AggregateResetColdRecovery;
mod scoped_extrema;
mod state_pause;

use super::physical_table::Compaction;
use super::*;
use crate::scenarios::mv_uea7_documents::wire::{
    AGGREGATE_STATE_RECORD, RECORD, ROOT, Version, aggregate_state_evidence,
    aggregate_state_update, binding_view_anchor, proto_fields, record,
};
use novarocks_cluster_harness::s3_write_fault::{S3Operation, S3WriteEvent};
use serde_json::Value;

pub(super) const RESULT: &str = "aggregate_orders_mv";
const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv";
pub(super) const COLD_STOPS: [(&str, &str); 16] = [
    ("first-full", "aggregate-state-committed"),
    ("incremental", "aggregate-state-committed"),
    ("before-state", "aggregate-state-precommit"),
    ("after-result", "publication-committed"),
    ("expire-published", "aggregate-state-committed"),
    ("rewrite-and-expire", "aggregate-state-committed"),
    ("rewrite-expire-drop-proof", "aggregate-state-committed"),
    ("leading-plus-seven", "aggregate-state-committed"),
    ("published-plus-seven", "publication-committed"),
    ("mapping-b", "aggregate-state-committed"),
    ("mapping-forced", "aggregate-state-committed"),
    ("mapping-c", "aggregate-state-committed"),
    ("mapping-a", "aggregate-state-committed"),
    ("group-field", "aggregate-state-committed"),
    ("mapping-twice", "aggregate-state-committed"),
    ("mapping-resume", "data-prepared"),
];

pub(super) fn hold_directory(root: &Path, phase: &str) -> PathBuf {
    root.join(format!("aggregate-cold-{phase}"))
}

pub(super) fn with_successor<T>(
    context: &mut ScenarioContext,
    fixture: &ManagedMvRestFixture,
    token: &str,
    incremental_default: Option<bool>,
    run: impl FnOnce(
        &mut ScenarioContext,
        &novarocks_cluster_harness::CrossProcessCluster,
        &mut SqlSession,
        &FixtureControl,
        &S3WriteFault,
    ) -> Result<T>,
) -> Result<T> {
    let peer_name = format!("aggregate-cold-b-{token}");
    let mut catalog =
        TwoStagePublicationProxy::start(fixture.rest_uri(), context.scenario_root(), &peer_name)?;
    let mut objects = fixture.object_proxy()?;
    let outcome = (|| -> Result<T> {
        let proxy = catalog.entry.control()?;
        let mut launch = fixture.static_launch_with_properties(
            &context.scenario_root().join(format!("{peer_name}-catalog")),
            MvExternallyTriggeredRefresh::CATALOG,
            catalog.entry.uri(),
            objects.endpoint(),
            incremental_default
                .map(|enabled| {
                    (
                        "iceberg.incremental-refresh-enabled".into(),
                        enabled.to_string(),
                    )
                })
                .into_iter()
                .collect(),
        )?;
        disable_observation_caches(&mut launch);
        launch.rpc_trust_fixture = launch
            .rpc_trust_fixture
            .with_deployment_id(&peer_name.replace('-', "_"))?;
        let mut peer = context.launch_peer_cluster(&peer_name, launch)?;
        let run_result = (|| {
            let mut sql = SqlSession::new(
                peer.sql_user(),
                peer.runtime().fe_trino_port,
                context.deadline(),
            )?;
            run(context, &peer, &mut sql, &proxy, &objects)
        })();
        if run_result.is_err() {
            peer.retain_runtime_artifacts();
        }
        control_plan::with_cleanup(run_result, peer.shutdown())
    })();
    let cleanup = control_plan::with_cleanup(catalog.shutdown(), objects.shutdown().map(|_| ()));
    control_plan::with_cleanup(outcome, cleanup)
}

pub(super) fn verify_cold(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<SqlSession> {
    calibrate(context, &mut conn, fixture, proxy, objects)?;
    verify_cold_successors(context, conn, fixture, proxy, objects)
}

fn calibrate(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let (source, historical) = seed_source(context, conn, rest, objects, "west")?;
    let positive_start = objects.events().len();
    let positive = query(
        context,
        conn,
        "SELECT SUM(amount) FROM system_mv_external.ns.aggregate_orders WHERE region = 'west'",
        "calibrate the object relay with a read of the unchanged source history",
    )?;
    ensure!(
        positive.rows
            == [vec![TrinoValue::Integer(
                (1..=196608).map(|n| n % 8191).sum()
            )]]
    );
    let recorded = objects.events();
    let positive_reads = data_requests(&recorded[positive_start..], &source, S3Operation::Get)?;
    ensure!(
        historical
            .iter()
            .all(|path| positive_reads.contains(path.as_str()))
    );
    let (state, _) = create_result(context, conn, rest)?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    execute(
        context,
        conn,
        "calibrate the initial state and result",
        REFRESH,
    )?;
    let prior_s = load_metadata(context, rest, "ns", &storage)?;
    let prior_t = load_metadata(context, rest, "ns", &state)?;
    let from = window_snapshot(&load_metadata(context, rest, "ns", "aggregate_orders")?)?;
    binding::reorder(context, rest, "aggregate_orders", "amount")?;
    let append_start = objects.events().len();
    execute(
        context,
        conn,
        "calibrate an independent appended window",
        "INSERT INTO system_mv_external.ns.aggregate_orders (region, amount) VALUES ('east', 30)",
    )?;
    let delta = written_files(&objects.events()[append_start..], &source)?;
    ensure!(!delta.is_empty() && delta.is_disjoint(&historical));
    let explain = mv_text_lines(&query(
        context,
        conn,
        "EXPLAIN REFRESH MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv",
        "record the private aggregate candidate cost",
    )?)?;
    ensure!(
        explain
            .iter()
            .any(|(line,)| line == "MV refresh: AggregateIncremental"),
        "calibration did not qualify the ordinary aggregate incremental strategy: {explain:?}"
    );
    let start = objects.events().len();
    let s_count = proxy.mutation_counts("ns", &storage);
    let t_count = proxy.mutation_counts("ns", &state);
    let result = query(
        context,
        conn,
        REFRESH,
        "run the ordinary refresh in the calibration replica",
    )?;
    let observed = objects.events();
    let files: std::collections::BTreeSet<_> =
        data_requests(&observed[start..], &source, S3Operation::Get)?
            .into_iter()
            .map(str::to_owned)
            .collect();
    ensure!(files == delta);
    let current_t = load_metadata(context, rest, "ns", &state)?;
    let current_s = load_metadata(context, rest, "ns", &storage)?;
    let current_source = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let to = window_snapshot(&current_source)?;
    let t = window_snapshot(&current_t)?;
    ensure!(t != window_snapshot(&prior_t)? && state_update(&current_t, t)? == [1]);
    ensure!(
        state_window(&current_t, t, distinct_fixture::uuid(&current_source)?)? == (Some(from), to)
    );
    ensure!(publication_points(summary(&current_s, window_snapshot(&current_s)?)?)? == (t, to));
    require_delta(&current_s, window_snapshot(&prior_s)?)?;
    require_content_commit_count(t_count, proxy.mutation_counts("ns", &state), 1)?;
    require_content_commit_count(s_count, proxy.mutation_counts("ns", &storage), 1)?;
    fs::write(
        context
            .scenario_root()
            .join("private-aggregate-calibration.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "history_rows": 196608, "old_east_amounts": [10, 20], "batch_amount": 30, "selected": explain,
            "historical_source_paths": historical, "positive_read_paths": positive_reads,
            "expected_source_paths": delta, "actual_source_paths": files, "pages": result.pages,
            "positive_control": &recorded[positive_start..], "ordinary_refresh": &observed[start..],
        }))?,
    )?;
    drop_case(context, conn, rest, &state)
}

fn verify_cold_successors(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<SqlSession> {
    let rest = fixture.rest_uri();
    require_incremental_default(&mut conn, true)?;
    let (source_storage, historical_files) =
        seed_source(context, &mut conn, rest, objects, "west")?;
    let (state, uuid) = create_result(context, &mut conn, rest)?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;

    for (phase, add) in [("first-full", false), ("incremental", true)] {
        let mut selected_delta = None;
        if add {
            let delta_offset = objects.events().len();
            execute(
                context,
                &mut conn,
                "append a separately stored source window",
                "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 30)",
            )?;
            let trace = objects.events();
            let files = written_files(&trace[delta_offset..], &source_storage)?;
            ensure!(!files.is_empty() && files.is_disjoint(&historical_files));
            selected_delta = Some(files);
        }
        let before_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
        let before_t = load_metadata(context, rest, "ns", &state)?;
        let source_table = load_metadata(context, rest, "ns", "aggregate_orders")?;
        let source = window_snapshot(&source_table)?;
        let before_original_objects = objects.events().len();
        let s_before_original = proxy.mutation_counts("ns", &storage);
        let (trigger, original) =
            hold_original_refresh(context, phase, "aggregate-state-committed")?;
        let ahead = load_metadata(context, rest, "ns", &state)?;
        let t = window_snapshot(&ahead)?;
        ensure!(
            ahead["table-uuid"].as_str() == Some(uuid.as_str()) && ahead != before_t
                && summary(&ahead, t)?["novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state"].is_string()
                && ahead["properties"]["novarocks.doc.v2.slot.novarocks.mv.aggregate-state~latest-state"].is_string(),
            "held S did not follow a proved T commit"
        );
        ensure!(
            state_update(&ahead, t)? == if add { [1] } else { [2] },
            "the original refresh selected a different T strategy"
        );
        ensure!(
            before_s == load_mv_storage_metadata(context, rest, "ns", RESULT)?
                && s_before_original == proxy.mutation_counts("ns", &storage)
        );
        drop(conn);
        context.handle().kill_fe()?;
        expect_refresh_failure_after_fe_exit(context, original, "join held aggregate refresh")?;
        trigger.remove()?;
        let between_objects = objects.events();
        let original_trace = &between_objects[before_original_objects..];
        let original_read_files = data_requests(original_trace, &source_table, S3Operation::Get)?;
        ensure!(
            !original_read_files.is_empty(),
            "aggregate source data read did not reach the object recording proxy"
        );
        if let Some(expected_delta) = selected_delta.as_ref() {
            ensure!(
                original_read_files
                    .iter()
                    .copied()
                    .map(str::to_owned)
                    .collect::<std::collections::BTreeSet<_>>()
                    == *expected_delta,
                "incremental T read different source data files from its exact appended window"
            );
        }
        ensure!(
            original_trace.iter().any(|event| matches!(
                event.operation,
                S3Operation::Put | S3Operation::Complete
            ) && data_path(&ahead)
                .is_ok_and(|prefix| event.object_path.starts_with(&prefix))
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))),
            "aggregate T write did not reach the object recording proxy"
        );
        with_successor(
            context,
            fixture,
            phase,
            add.then_some(false),
            |context, peer, conn, proxy, successor_objects| {
                let t_before = proxy.mutation_counts("ns", &state);
                let s_before = proxy.mutation_counts("ns", &storage);
                let terminal = query(
                    context,
                    conn,
                    REFRESH,
                    "resume T as the first business statement",
                )?;
                let selected_strategy = require_strategy(
                    peer,
                    if add {
                        "FullReplace"
                    } else {
                        "StateContinuation"
                    },
                )?;
                require_incremental_default(conn, !add)?;
                let requests = proxy.request_observations()?;
                let successor = successor_objects.events();
                let current = load_metadata(context, rest, "ns", &state)?;
                let t = window_snapshot(&current)?;
                ensure!(
                    data_requests(&successor, &source_table, S3Operation::Get)?.is_empty() != add
                );
                ensure!(!data_requests(&successor, &current, S3Operation::Get)?.is_empty());
                if add {
                    ensure!(current != ahead && state_update(&current, t)? == [2]);
                } else {
                    ensure!(current == ahead);
                }
                let ahead = current;
                let result = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
                let s = window_snapshot(&result)?;
                ensure!(publication_points(summary(&result, s)?)? == (t, source));
                if add {
                    require_full(&result, window_snapshot(&before_s)?)?;
                }
                require_content_commit_count(s_before, proxy.mutation_counts("ns", &storage), 1)?;
                require_content_commit_count(
                    t_before,
                    proxy.mutation_counts("ns", &state),
                    usize::from(add),
                )?;
                let read = query(
                    context,
                    conn,
                    "SELECT region, orders, total FROM system_mv_external.ns.aggregate_orders_mv ORDER BY region",
                    "verify the complete visible bag",
                )?;
                conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
                let oracle = query(
                    context,
                    conn,
                    &format!(
                        "SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders FOR VERSION AS OF {source} GROUP BY region ORDER BY region"
                    ),
                    "evaluate the source definition at P's exact endpoint",
                )?;
                let expected = [
                    vec![
                        TrinoValue::Text("east".into()),
                        TrinoValue::Integer(if add { 3 } else { 2 }),
                        TrinoValue::Integer(if add { 60 } else { 30 }),
                    ],
                    vec![
                        TrinoValue::Text("west".into()),
                        TrinoValue::Integer(196608),
                        TrinoValue::Integer((1..=196608).map(|n| n % 8191).sum()),
                    ],
                ];
                ensure!(read.rows == expected && oracle.rows == expected);
                if add {
                    conn.execute(
                        "SET SESSION system_mv_external.incremental_refresh_enabled = true",
                    )?;
                }
                let before = task_counts(peer)?;
                let before_t_mutations = proxy.mutation_counts("ns", &state);
                let before_s_mutations = proxy.mutation_counts("ns", &storage);
                let noop_object_offset = successor_objects.events().len();
                let noop = require_no_change_refresh(context, conn, REFRESH)?;
                let no_change_strategy =
                    mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
                ensure!(
                    no_change_strategy
                        .iter()
                        .any(|(line,)| line == "MV refresh: NoChange")
                );
                let after = task_counts(peer)?;
                let noop_objects = successor_objects.events();
                require_no_change_object_io(
                    &noop_objects[noop_object_offset..],
                    [&source_table, &ahead, &result],
                )?;
                ensure!(
                    before == after
                        && before_t_mutations == proxy.mutation_counts("ns", &state)
                        && before_s_mutations == proxy.mutation_counts("ns", &storage)
                        && ahead == load_metadata(context, rest, "ns", &state)?
                        && result == load_mv_storage_metadata(context, rest, "ns", RESULT)?
                );
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("private-aggregate-{phase}.json")),
                    serde_json::to_vec_pretty(&serde_json::json!({
                        "state_table": state, "state_uuid": uuid,
                        "state_snapshot": t, "result_snapshot": s, "source_snapshot": source,
                        "t_generation": aggregate_generation(&ahead, t, distinct_fixture::uuid(&source_table)?)?,
                        "catalog_requests": requests, "tasks_before_nochange": before,
                        "tasks_after_nochange": after, "resume_pages": terminal.pages, "nochange_pages": noop.pages,
                        "original_object_requests": original_trace, "successor_object_requests": successor,
                        "no_change_object_requests": &noop_objects[noop_object_offset..],
                        "historical_source_files": historical_files, "expected_delta_files": selected_delta,
                        "original_source_read_files": original_read_files,
                        "selected_strategy": selected_strategy, "no_change_strategy": no_change_strategy,
                        "original_incremental_default": true,
                        "successor_incremental_default": !add,
                    }))?,
                )?;
                if add {
                    conn.execute("RESET SESSION system_mv_external.incremental_refresh_enabled")?;
                    require_incremental_default(conn, false)?;
                    verify_fresh_full_refresh(context, peer, conn, rest, proxy, &state)?;
                }
                Ok(())
            },
        )?;
        restart_coordinator(context, "start the next original aggregate process")?;
        conn = connect(context)?;
    }
    drop_case(context, &mut conn, rest, &state)?;
    let conn = verify_pre_state_and_confirmed_result(context, conn, fixture, objects)?;
    let conn = verify_maintenance(context, conn, fixture, objects)?;
    let conn = verify_new_window(context, conn, fixture, objects)?;
    let mut conn = binding::interrupted(context, conn, fixture, proxy)?;
    for expire_parent in [false, true] {
        for progress in [false, true] {
            conn = verify_compacted_progress(
                context,
                conn,
                fixture,
                objects,
                expire_parent,
                progress,
            )?;
        }
    }
    Ok(conn)
}

fn require_incremental_default(conn: &mut SqlSession, enabled: bool) -> Result<()> {
    let name = "system_mv_external.incremental_refresh_enabled";
    let result = conn.execute(format!("SHOW SESSION LIKE '{name}'"))?;
    let expected = TrinoValue::Text(enabled.to_string());
    ensure!(
        result.rows.len() == 1
            && result.rows[0].len() == 5
            && result.rows[0][0] == TrinoValue::Text(name.to_owned())
            && result.rows[0][1] == expected
            && result.rows[0][2] == expected,
        "expected deployment default and effective {name} to be {enabled}: {:?}",
        result.rows
    );
    Ok(())
}

fn verify_fresh_full_refresh(
    context: &mut ScenarioContext,
    peer: &novarocks_cluster_harness::CrossProcessCluster,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    state: &str,
) -> Result<()> {
    let previous_t = window_snapshot(&load_metadata(context, rest, "ns", state)?)?;
    let previous_s = window_snapshot(&load_mv_storage_metadata(context, rest, "ns", RESULT)?)?;
    let source = window_snapshot(&load_metadata(context, rest, "ns", "aggregate_orders")?)?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let t_before = proxy.mutation_counts("ns", state);
    let s_before = proxy.mutation_counts("ns", &storage);
    let explain = mv_text_lines(&query(
        context,
        conn,
        "EXPLAIN REFRESH MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv",
        "choose a refresh using the successor deployment default",
    )?)?;
    ensure!(
        explain
            .iter()
            .any(|(line,)| line == "MV refresh: FullReplace"),
        "fresh refresh ignored the successor default: {explain:?}"
    );
    ensure!(
        t_before == proxy.mutation_counts("ns", state)
            && s_before == proxy.mutation_counts("ns", &storage)
            && storage == current_mv_storage_name(context, rest, "ns", RESULT)?
    );
    query(
        context,
        conn,
        REFRESH,
        "run a fresh complete refresh on the successor",
    )?;
    let strategy = require_strategy(peer, "FullReplace")?;
    let t = load_metadata(context, rest, "ns", state)?;
    let t_snapshot = window_snapshot(&t)?;
    let s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let s_snapshot = window_snapshot(&s)?;
    require_content_commit_count(t_before, proxy.mutation_counts("ns", state), 1)?;
    require_content_commit_count(s_before, proxy.mutation_counts("ns", &storage), 1)?;
    ensure!(previous_t != t_snapshot && previous_s != s_snapshot);
    ensure!(
        state_update(&t, t_snapshot)? == [2]
            && publication_points(summary(&s, s_snapshot)?)? == (t_snapshot, source),
        "fresh complete refresh did not publish the state and exact source snapshot"
    );
    let east = conn.execute(
        "SELECT orders, total FROM system_mv_external.ns.aggregate_orders_mv WHERE region = 'east'",
    )?;
    ensure!(
        east.rows == [vec![TrinoValue::Integer(3), TrinoValue::Integer(60)]],
        "fresh complete refresh returned the wrong visible row: {:?}",
        east.rows
    );
    fs::write(
        context
            .scenario_root()
            .join("private-aggregate-successor-full.json"),
        serde_json::to_vec_pretty(&serde_json::json!({
            "source_snapshot": source, "state_snapshot": t_snapshot, "result_snapshot": s_snapshot,
            "explain": explain, "strategy": strategy, "east": [3, 60],
            "previous_state_snapshot": previous_t, "previous_result_snapshot": previous_s,
        }))?,
    )?;
    Ok(())
}

fn seed_source(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    objects: &S3WriteFault,
    cold_key: &str,
) -> Result<(Value, std::collections::BTreeSet<String>)> {
    let history = seed_history(context, conn, rest, objects, cold_key)?;
    execute(
        context,
        conn,
        "seed independent east orders",
        "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 10), ('east', 20)",
    )?;
    Ok(history)
}

pub(super) fn seed_history(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    objects: &S3WriteFault,
    cold_key: &str,
) -> Result<(Value, std::collections::BTreeSet<String>)> {
    execute(
        context,
        conn,
        "create the isolated source table",
        "CREATE TABLE system_mv_external.ns.aggregate_orders (region VARCHAR, amount BIGINT) WITH (format_version=3)",
    )?;
    let source_storage = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let history_offset = objects.events().len();
    execute(
        context,
        conn,
        "seed unchanged history into independent files",
        &format!(
            "INSERT INTO system_mv_external.ns.aggregate_orders SELECT '{cold_key}', mod(n, 8191) FROM TABLE(sequence(1, 196608)) AS history(n)"
        ),
    )?;
    let history_events = objects.events();
    let historical_files = written_files(&history_events[history_offset..], &source_storage)?;
    ensure!(
        !historical_files.is_empty(),
        "no historical source file write reached the object proxy"
    );
    Ok((source_storage, historical_files))
}

fn create_result(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
) -> Result<(String, String)> {
    select_catalog_and_database(context, conn, MvExternallyTriggeredRefresh::CATALOG)?;
    execute(
        context,
        conn,
        "create the public result and private state",
        "CREATE MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv AS SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders GROUP BY region",
    )?;
    let created = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let (state, uuid) = state_binding(&created)?;
    let initial_state = load_metadata(context, rest, "ns", &state)?;
    ensure!(
        initial_state["table-uuid"].as_str() == Some(uuid.as_str())
            && initial_state["format-version"] == 3
            && initial_state["properties"]["novarocks.doc.v2.slot.novarocks.mv.aggregate-state~owner"].is_string(),
        "CREATE did not bind its Iceberg v3 state table and original ownership slot"
    );
    ensure!(schema_names(&created)? == ["region", "orders", "total"]);
    ensure!(schema_names(&initial_state)?.len() > 3);
    Ok((state, uuid))
}

fn drop_case(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    state: &str,
) -> Result<()> {
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    execute(
        context,
        conn,
        "drop the public result and its owned state",
        "DROP MATERIALIZED VIEW system_mv_external.ns.aggregate_orders_mv",
    )?;
    execute(
        context,
        conn,
        "drop the isolated source",
        "DROP TABLE system_mv_external.ns.aggregate_orders",
    )?;
    for table in [storage.as_str(), state, "aggregate_orders"] {
        let refusal = load_metadata(context, rest, "ns", table)
            .err()
            .with_context(|| format!("table {table} is still reachable after DROP"))?;
        ensure!(
            refusal
                .downcast_ref::<reqwest::Error>()
                .and_then(reqwest::Error::status)
                == Some(reqwest::StatusCode::NOT_FOUND),
            "table {table} absence did not produce a 404: {refusal:#}"
        );
    }
    Ok(())
}

fn publish_case(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    objects: &S3WriteFault,
) -> Result<(String, String)> {
    publish_case_with_cold_key(context, conn, rest, objects, "west")
}

fn publish_case_with_cold_key(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    objects: &S3WriteFault,
    cold_key: &str,
) -> Result<(String, String)> {
    seed_source(context, conn, rest, objects, cold_key)?;
    let identity = create_result(context, conn, rest)?;
    execute(
        context,
        conn,
        "publish the initial aggregate state and result",
        REFRESH,
    )?;
    Ok(identity)
}

fn verify_maintenance(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    original_objects: &S3WriteFault,
) -> Result<SqlSession> {
    use super::private_aggregate_maintenance::{MaintenanceCase, prepare_case};
    let rest = fixture.rest_uri();
    for case in [
        MaintenanceCase::ExpirePublished,
        MaintenanceCase::RewriteAndExpire,
        MaintenanceCase::RewriteExpireDropProof,
    ] {
        let (state, state_uuid) = publish_case(context, &mut conn, rest, original_objects)?;
        let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
        let before_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
        let before_t = window_snapshot(&load_metadata(context, rest, "ns", &state)?)?;
        execute(
            context,
            &mut conn,
            "produce one incremental group update",
            "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 30)",
        )?;
        let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
        let token = case.label();
        let (trigger, original) =
            hold_original_refresh(context, token, "aggregate-state-committed")?;
        let ahead = load_metadata(context, rest, "ns", &state)?;
        ensure!(before_s == load_mv_storage_metadata(context, rest, "ns", RESULT)?);
        drop(conn);
        context.handle().kill_fe()?;
        expect_refresh_failure_after_fe_exit(
            context,
            original,
            "reap the aggregate writer before external maintenance",
        )?;
        trigger.remove()?;
        let maintenance = prepare_case(context, fixture, "ns", &state, before_t, &ahead, case)?;
        with_successor(
            context,
            fixture,
            token,
            None,
            |context, peer, conn, proxy, objects| {
                let t_writes = proxy.mutation_counts("ns", &state);
                let s_writes = proxy.mutation_counts("ns", &storage);
                let response = query(
                    context,
                    conn,
                    REFRESH,
                    "run first REFRESH after external state maintenance",
                )?;
                let trace = objects.events();
                let reads = data_requests(&trace, &source, S3Operation::Get)?;
                let new_t = load_metadata(context, rest, "ns", &state)?;
                let new_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
                let new_state_head = window_snapshot(&new_t)?;
                let needs_source = maintenance.requires_source_rebuild();
                let strategy = require_strategy(
                    peer,
                    if needs_source {
                        "FullReplace"
                    } else {
                        "StateContinuation"
                    },
                )?;
                ensure!((new_state_head != maintenance.expected_state_head()) == needs_source);
                ensure!((!reads.is_empty()) == needs_source);
                if !needs_source {
                    ensure!(new_t == *maintenance.expected_state());
                }
                ensure!(state_binding(&new_s)? == (state.clone(), state_uuid));
                require_content_commit_count(
                    t_writes,
                    proxy.mutation_counts("ns", &state),
                    usize::from(needs_source),
                )?;
                require_content_commit_count(s_writes, proxy.mutation_counts("ns", &storage), 1)?;
                let source_head = window_snapshot(&source)?;
                ensure!(
                    publication_points(summary(&new_s, window_snapshot(&new_s)?)?)?
                        == (new_state_head, source_head)
                );
                conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
                ensure!(conn.execute("SELECT region, orders, total FROM system_mv_external.ns.aggregate_orders_mv ORDER BY region")?.rows == conn.execute(format!(
            "SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders FOR VERSION AS OF {source_head} GROUP BY region ORDER BY region"))?.rows);
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("private-aggregate-{token}-successor.json")),
                    serde_json::to_vec_pretty(
                        &serde_json::json!({"source_head":source_head, "state_head":new_state_head,
                "requires_source_rebuild":needs_source, "actual_source_files": reads, "strategy": strategy,
                "object_requests": trace, "pages": response.pages, "update_count": response.update_count}),
                    )?,
                )?;
                drop_case(context, conn, rest, &state)
            },
        )?;
        restart_coordinator(context, "start the next original aggregate process")?;
        conn = connect(context)?;
    }
    Ok(conn)
}

pub(super) const DRAIN_STOP: (&str, &str) = ("drain-after-state", "aggregate-state-committed");

pub(super) fn verify_graceful_drain(
    context: &mut ScenarioContext,
    rest: &str,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    use crate::scenarios::coordinator_lifecycle::{
        assert_new_statement_is_rejected_during_drain, wait_for_drain_observation,
    };

    context.handle().kill_fe()?;
    restart_coordinator(
        context,
        "start the separately authorized aggregate drain coordinator",
    )?;
    let mut conn = connect(context)?;
    seed_source(context, &mut conn, rest, objects, "west")?;
    let (state, uuid) = create_result(context, &mut conn, rest)?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let source = window_snapshot(&load_metadata(context, rest, "ns", "aggregate_orders")?)?;
    let before_t = load_metadata(context, rest, "ns", &state)?;
    let before_s = load_metadata(context, rest, "ns", &storage)?;
    let t_count = proxy.mutation_counts("ns", &state);
    let s_count = proxy.mutation_counts("ns", &storage);

    let (token, phase) = DRAIN_STOP;
    let (trigger, held) = hold_original_refresh(context, token, phase)?;
    let mut observed = None;
    let during = (|| -> Result<()> {
        let ahead = load_metadata(context, rest, "ns", &state)?;
        let t = window_snapshot(&ahead)?;
        ensure!(
            ahead["table-uuid"].as_str() == Some(uuid.as_str())
                && ahead["current-snapshot-id"] != before_t["current-snapshot-id"]
                && state_update(&ahead, t)? == [2]
        );
        require_content_commit_count(t_count, proxy.mutation_counts("ns", &state), 1)?;
        ensure!(before_s == load_metadata(context, rest, "ns", &storage)?);
        require_content_commit_count(s_count, proxy.mutation_counts("ns", &storage), 0)?;
        observed = Some(t);
        context.handle().begin_fe_drain()?;
        wait_for_drain_observation(context)?;
        assert_new_statement_is_rejected_during_drain(&mut conn)
    })();
    finish_source_hold(context, trigger, held, during)??;
    let t = observed.context("missing the state snapshot observed before drain")?;
    let deadline = context.deadline();
    context.handle().wait_fe_exit_until(deadline)?;
    let current_t = load_metadata(context, rest, "ns", &state)?;
    let current_s = load_metadata(context, rest, "ns", &storage)?;
    ensure!(window_snapshot(&current_t)? == t);
    ensure!(publication_points(summary(&current_s, window_snapshot(&current_s)?)?)? == (t, source));
    require_content_commit_count(t_count, proxy.mutation_counts("ns", &state), 1)?;
    require_content_commit_count(s_count, proxy.mutation_counts("ns", &storage), 1)?;
    context.action(
        "original aggregate refresh published the held state and source once during graceful drain",
    );
    restart_coordinator(context, "clean up the completed refresh on its successor")?;
    let mut successor = connect(context)?;
    drop_case(context, &mut successor, rest, &state)
}

fn hold_original_refresh(
    context: &mut ScenarioContext,
    token: &str,
    phase: &str,
) -> Result<(FileTrigger, JoinedSqlResult)> {
    let trigger = FileTrigger::create(
        &hold_directory(context.scenario_root(), token)
            .join(format!("mv-refresh-at-{phase}.trigger")),
        &format!("token={token}\n"),
    )?;
    let original = spawn_refresh(
        context.sql_user().to_owned(),
        context.trino_port(),
        MvExternallyTriggeredRefresh::CATALOG,
        RESULT,
        context.deadline(),
    );
    let hit = wait_for_fe_marker(
        context,
        &original,
        &format!(
            "{} phase={phase} token={token}",
            novarocks_observation_markers::MV_RECOVERY_PHASE
        ),
        "hold the original aggregate refresh",
    );
    if let Err(error) = hit {
        finish_source_hold(context, trigger, original, Err(error))??;
        bail!("missing original aggregate refresh marker");
    }
    Ok((trigger, original))
}

fn verify_pre_state_and_confirmed_result(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    objects: &S3WriteFault,
) -> Result<SqlSession> {
    let rest = fixture.rest_uri();
    for (token, phase) in [
        ("before-state", "aggregate-state-precommit"),
        ("after-result", "publication-committed"),
    ] {
        let committed = token == "after-result";
        let (state, _) = publish_case(context, &mut conn, rest, objects)?;
        let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
        let state = state.as_str();
        let before_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
        let before_t = load_metadata(context, rest, "ns", state)?;
        let seed_offset = objects.events().len();
        execute(
            context,
            &mut conn,
            "advance the original source in its own file",
            "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 30)",
        )?;
        let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
        let expected_files = written_files(&objects.events()[seed_offset..], &source)?;
        let (trigger, original) = hold_original_refresh(context, token, phase)?;
        let held_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
        let held_t = load_metadata(context, rest, "ns", state)?;
        ensure!(
            (before_s != held_s) == committed && (before_t != held_t) == committed,
            "the original statement did not stop on the required T/S commit boundary"
        );
        drop(conn);
        context.handle().kill_fe()?;
        expect_refresh_failure_after_fe_exit(
            context,
            original,
            "reap the original refresh at its commit boundary",
        )?;
        trigger.remove()?;
        with_successor(
            context,
            fixture,
            token,
            None,
            |context, peer, conn, proxy, objects| {
                let s_count = proxy.mutation_counts("ns", &storage);
                let t_count = proxy.mutation_counts("ns", state);
                let initial_tasks = task_counts(peer)?;
                let object_start = objects.events().len();
                let terminal = if committed {
                    require_no_change_refresh(context, conn, REFRESH)?
                } else {
                    query(
                        context,
                        conn,
                        REFRESH,
                        "execute the original pending source window from the lake",
                    )?
                };
                let final_tasks = task_counts(peer)?;
                let strategy = if committed {
                    let lines = mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
                    ensure!(lines.iter().any(|(line,)| line == "MV refresh: NoChange"));
                    "NoChange".to_string()
                } else {
                    require_strategy(peer, "AggregateIncremental")?
                };
                let trace = objects.events();
                let b_io = &trace[object_start..];
                let read_files = data_requests(b_io, &source, S3Operation::Get)?;
                let s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
                let t = load_metadata(context, rest, "ns", state)?;
                if committed {
                    ensure!(initial_tasks == final_tasks);
                    ensure!(s == held_s && t == held_t);
                    ensure!(
                        s_count == proxy.mutation_counts("ns", &storage)
                            && t_count == proxy.mutation_counts("ns", state),
                        "cold NoChange issued a catalog mutation"
                    );
                    require_no_change_object_io(b_io, [&source, &s, &t])?;
                } else {
                    ensure!(
                        read_files
                            .iter()
                            .copied()
                            .map(str::to_owned)
                            .collect::<std::collections::BTreeSet<_>>()
                            == expected_files
                    );
                    ensure!(s != held_s && t != held_t);
                }
                require_content_commit_count(
                    s_count,
                    proxy.mutation_counts("ns", &storage),
                    usize::from(!committed),
                )?;
                require_content_commit_count(
                    t_count,
                    proxy.mutation_counts("ns", state),
                    usize::from(!committed),
                )?;
                let exact_source = window_snapshot(&source)?;
                ensure!(
                    publication_points(summary(&s, window_snapshot(&s)?)?)?
                        == (window_snapshot(&t)?, exact_source)
                );
                conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
                let visible = query(
                    context,
                    conn,
                    "SELECT region, orders, total FROM system_mv_external.ns.aggregate_orders_mv ORDER BY region",
                    "verify the entire result at the observed publication",
                )?;
                let oracle = query(
                    context,
                    conn,
                    &format!(
                        "SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders FOR VERSION AS OF {exact_source} GROUP BY region ORDER BY region"
                    ),
                    "evaluate the original definition at the exact source snapshot",
                )?;
                ensure!(
                    visible.rows == oracle.rows
                        && visible.rows.first()
                            == Some(&vec![
                                TrinoValue::Text("east".into()),
                                TrinoValue::Integer(3),
                                TrinoValue::Integer(60)
                            ])
                );
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("private-aggregate-{token}.json")),
                    serde_json::to_vec_pretty(&serde_json::json!({
                        "object_requests": b_io, "expected_delta_files": expected_files,
                        "tasks_before": initial_tasks, "tasks_after": final_tasks,
                        "terminal_pages": terminal.pages, "terminal_count": terminal.update_count, "strategy": strategy,
                        "result_snapshot": s["current-snapshot-id"], "state_snapshot": t["current-snapshot-id"],
                    }))?,
                )?;
                drop_case(context, conn, rest, state)
            },
        )?;
        restart_coordinator(context, "start the next original aggregate process")?;
        conn = connect(context)?;
    }
    Ok(conn)
}

fn verify_new_window(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    original_objects: &S3WriteFault,
) -> Result<SqlSession> {
    let rest = fixture.rest_uri();
    // The mapping stops belong to binding::interrupted. Only these two
    // windows publish a second source batch while the first FE is down.
    for (label, gate) in [
        ("leading-plus-seven", "aggregate-state-committed"),
        ("published-plus-seven", "publication-committed"),
    ] {
        let token = label;
        let leading = label == "leading-plus-seven";
        let (state, _) = publish_case(context, &mut conn, rest, original_objects)?;
        let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
        let before_result = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
        let before_t = load_metadata(context, rest, "ns", &state)?;
        execute(
            context,
            &mut conn,
            "insert the first source batch",
            "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 30)",
        )?;
        let (trigger, original) = hold_original_refresh(context, token, gate)?;
        let held_s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
        let held_t = load_metadata(context, rest, "ns", &state)?;
        ensure!((held_s == before_result) == leading && held_t != before_t);
        let first_source = load_metadata(context, rest, "ns", "aggregate_orders")?;
        let held_t_id = window_snapshot(&held_t)?;
        ensure!(state_update(&held_t, held_t_id)? == [1]);
        drop(conn);
        context.handle().kill_fe()?;
        expect_refresh_failure_after_fe_exit(
            context,
            original,
            "reap A before the next source window",
        )?;
        trigger.remove()?;

        let (source, files) = with_successor(
            context,
            fixture,
            &format!("seed-{token}"),
            None,
            |context, _peer, conn, _proxy, objects| {
                execute(
                    context,
                    conn,
                    "write the second source batch through an independent deployment",
                    "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 7)",
                )?;
                let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
                let written = written_files(&objects.events(), &source)?;
                ensure!(
                    !written.is_empty(),
                    "no second-batch source object was written"
                );
                Ok((source, written))
            },
        )?;
        with_successor(
            context,
            fixture,
            token,
            None,
            |context, peer, conn, proxy, objects| {
                let s_count = proxy.mutation_counts("ns", &storage);
                let t_count = proxy.mutation_counts("ns", &state);

                let terminal = query(
                    context,
                    conn,
                    REFRESH,
                    "freeze the second window in the first business statement",
                )?;
                let strategy = require_strategy(peer, "AggregateIncremental")?;
                let trace = objects.events();
                let read_paths = data_requests(&trace, &source, S3Operation::Get)?
                    .into_iter()
                    .map(str::to_owned)
                    .collect::<std::collections::BTreeSet<_>>();
                ensure!(
                    read_paths == files,
                    "B source scan did not match the second-batch file set"
                );
                require_content_commit_count(s_count, proxy.mutation_counts("ns", &storage), 1)?;
                require_content_commit_count(t_count, proxy.mutation_counts("ns", &state), 1)?;
                let result = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
                let current_t = load_metadata(context, rest, "ns", &state)?;
                let new_t = window_snapshot(&current_t)?;
                let endpoint = window_snapshot(&source)?;
                ensure!(
                    state_update(&current_t, new_t)? == [1]
                        && publication_points(summary(&result, window_snapshot(&result)?)?)?
                            == (new_t, endpoint)
                );

                let original_s = window_snapshot(&held_s)?;
                if leading {
                    require_full(&result, original_s)?;
                } else {
                    require_delta(&result, original_s)?;
                }
                ensure!(
                    !written_files(&trace, &result)?.is_empty()
                        && !written_files(&trace, &current_t)?.is_empty()
                );
                ensure!(
                    state_window(&current_t, new_t, distinct_fixture::uuid(&source)?)?.0
                        == Some(window_snapshot(&first_source)?)
                );
                conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
                let visible = conn.execute("SELECT region, orders, total FROM system_mv_external.ns.aggregate_orders_mv ORDER BY region")?;
                let oracle = conn.execute(format!("SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM system_mv_external.ns.aggregate_orders FOR VERSION AS OF {endpoint} GROUP BY region ORDER BY region"))?;
                let expected_east = vec![
                    TrinoValue::Text("east".into()),
                    TrinoValue::Integer(4),
                    TrinoValue::Integer(67),
                ];
                ensure!(
                    visible.rows == oracle.rows && visible.rows.first() == Some(&expected_east)
                );
                fs::write(
                    context
                        .scenario_root()
                        .join(format!("private-aggregate-{token}.json")),
                    serde_json::to_vec_pretty(&serde_json::json!({
                        "pages": terminal.pages, "update_count": terminal.update_count, "source_read_paths": read_paths, "strategy": strategy,
                        "full_result": leading, "object_requests": trace, "catalog_requests": proxy.request_observations()?,
                        "current_state": new_t, "frozen_source": endpoint,
                    }))?,
                )?;
                drop_case(context, conn, rest, &state)
            },
        )?;
        restart_coordinator(context, "start the next original aggregate process")?;
        conn = connect(context)?;
    }
    Ok(conn)
}

pub(super) fn require_full(metadata: &Value, parent: i64) -> Result<()> {
    super::private_aggregate_concurrent::verify_result_topology(
        metadata,
        parent,
        window_snapshot(metadata)?,
        super::private_aggregate_concurrent::ResultPublicationShape::Full,
    )?;
    Ok(())
}
pub(super) fn require_delta(metadata: &Value, parent: i64) -> Result<()> {
    let current = window_snapshot(metadata)?;
    super::private_aggregate_concurrent::verify_result_topology(
        metadata,
        parent,
        current,
        super::private_aggregate_concurrent::ResultPublicationShape::Direct,
    )?;
    let summary = summary(metadata, current)?;
    let count = |key: &str| -> Result<u64> {
        Ok(summary[key]
            .as_str()
            .map(str::parse)
            .transpose()?
            .unwrap_or_default())
    };
    ensure!(
        count("added-records")? == 1
            && count("added-position-deletes")? + count("deleted-records")? == 1,
        "expected one actual S retraction and insert: {summary}"
    );
    Ok(())
}

fn verify_compacted_progress(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    original_objects: &S3WriteFault,
    expire_parent: bool,
    progress: bool,
) -> Result<SqlSession> {
    use super::private_aggregate_maintenance::compact_state;
    use crate::scenarios::mv_uea7_documents::commit_updates;

    let rest = fixture.rest_uri();
    let continuation = if progress { "progress" } else { "delta" };
    let parent = if expire_parent {
        "expired-t5"
    } else {
        "present-t5"
    };
    let token = format!("compacted-{continuation}-{parent}");
    let (state, _) = publish_case_with_cold_key(
        context,
        &mut conn,
        rest,
        original_objects,
        super::private_aggregate_concurrent::rewrite_oracle::COMPACTION_COLD_KEY,
    )?;
    let initial_t = load_metadata(context, rest, "ns", &state)?;
    let t5 = window_snapshot(&initial_t)?;
    let initial_source = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let source_uuid = distinct_fixture::uuid(&initial_source)?;
    let (initial_from, w8) = state_window(&initial_t, t5, source_uuid)?;
    ensure!(initial_from.is_none() && w8 == window_snapshot(&initial_source)?);
    for sql in [
        "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 30)",
        "DELETE FROM system_mv_external.ns.aggregate_orders WHERE region = 'east' AND amount = 30",
    ] {
        execute(
            context,
            &mut conn,
            "advance and cancel a source window",
            sql,
        )?;
    }
    let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let w10 = window_snapshot(&source)?;
    execute(
        context,
        &mut conn,
        "publish the net-zero source progress",
        REFRESH,
    )?;
    let current = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let s10 = window_snapshot(&current)?;
    ensure!(publication_points(summary(&current, s10)?)? == (t5, w10));
    ensure!(window_snapshot(&load_metadata(context, rest, "ns", &state)?)? == t5);

    drop(conn);
    context.handle().begin_fe_drain()?;
    let deadline = context.deadline();
    context.handle().wait_fe_exit_until(deadline)?;
    let artifacts = context.scenario_root().join(format!("aggregate-{token}"));
    fs::create_dir_all(&artifacts)?;
    let compaction = compact_state(context, fixture, "ns", &state, t5, &artifacts)?;
    let replacement = compaction.after;
    ensure!(load_mv_storage_metadata(context, rest, "ns", RESULT)? == current);
    let expired = commit_updates(
        context,
        rest,
        "ns",
        "aggregate_orders",
        &source,
        vec![serde_json::json!({"action":"remove-snapshots","snapshot-ids":[w8]})],
        &format!("expire-source-{token}"),
    )?;
    ensure!(window_snapshot(&expired)? == w10 && summary(&expired, w8).is_err());
    if expire_parent {
        let t6 = load_metadata(context, rest, "ns", &state)?;
        let pruned = commit_updates(
            context,
            rest,
            "ns",
            &state,
            &t6,
            vec![serde_json::json!({"action":"remove-snapshots","snapshot-ids":[t5]})],
            &format!("expire-state-{token}"),
        )?;
        ensure!(
            summary(&pruned, t5).is_err()
                && window_snapshot(&pruned)? == replacement
                && pruned["snapshots"]
                    .as_array()
                    .context("missing T snapshots")?
                    .iter()
                    .any(|s| s["snapshot-id"] == replacement
                        && s["parent-snapshot-id"] == t5
                        && s["summary"]["operation"] == "replace")
        );
    }
    let from = if progress {
        with_successor(
            context,
            fixture,
            &format!("progress-{token}"),
            None,
            |context, _peer, conn, proxy, objects| {
                let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
                let counts = || {
                    (
                        proxy.mutation_counts("ns", &state),
                        proxy.mutation_counts("ns", &storage),
                    )
                };
                let before = counts();
                require_no_change_refresh(context, conn, REFRESH)?;
                ensure!(
                    counts() == before
                        && current == load_mv_storage_metadata(context, rest, "ns", RESULT)?
                );
                conn.execute(
                    "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 30)",
                )?;
                conn.execute("DELETE FROM system_mv_external.ns.aggregate_orders WHERE region='east' AND amount=30")?;
                let endpoint =
                    window_snapshot(&load_metadata(context, rest, "ns", "aggregate_orders")?)?;
                let start = objects.events().len();
                require_no_change_refresh(context, conn, REFRESH)?;
                let after = counts();
                require_content_commit_count(before.0, after.0, 0)?;
                require_content_commit_count(before.1, after.1, 1)?;
                let s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
                let t = load_metadata(context, rest, "ns", &state)?;
                ensure!(window_snapshot(&t)? == replacement && endpoint != w10);
                ensure!(
                    publication_points(summary(&s, window_snapshot(&s)?)?)?
                        == (replacement, endpoint)
                );
                let trace = objects.events();
                ensure!(
                    written_files(&trace[start..], &s)?.is_empty()
                        && written_files(&trace[start..], &t)?.is_empty()
                );
                let physical = CapturedStorage::capture(context, rest, RESULT)?;
                physical.assert_aggregate_rows(
                    context,
                    &StorageRowOracle::new(fixture),
                    &s,
                    "orders",
                    &[
                        ("east", 2, 30),
                        ("west-1", 196608, (1..=196608).map(|n| n % 8191).sum()),
                    ],
                    &token,
                )?;
                require_no_change_refresh(context, conn, REFRESH)?;
                ensure!(counts() == after);
                fs::write(
                    artifacts.join("progress.json"),
                    serde_json::to_vec_pretty(
                        &serde_json::json!({"s":s,"t":t,"source":endpoint,"io":&trace[start..],"requests":proxy.request_observations()?}),
                    )?,
                )?;
                Ok(endpoint)
            },
        )?
    } else {
        w10
    };

    prove_compacted_successor(
        context,
        fixture,
        &token,
        &state,
        (source_uuid, [w8, from]),
        &compaction,
        &artifacts,
    )?;
    restart_coordinator(context, "start the next original aggregate process")?;
    connect(context)
}

fn prove_compacted_successor(
    context: &mut ScenarioContext,
    fixture: &ManagedMvRestFixture,
    token: &str,
    state: &str,
    (source_uuid, [w8, w10]): (&str, [i64; 2]),
    compaction: &Compaction,
    artifacts: &Path,
) -> Result<()> {
    use super::private_aggregate_concurrent::rewrite_oracle::{
        COMPACTION_COLD_KEY, CompactionOracle, prove_positions,
    };
    let replacement = compaction.after;
    let rest = fixture.rest_uri();
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let (source, expected_files) = with_successor(
        context,
        fixture,
        &format!("seed-{token}"),
        None,
        |context, _peer, conn, _proxy, objects| {
            execute(
                context,
                conn,
                "seed a known W11 file after source history expiry",
                "INSERT INTO system_mv_external.ns.aggregate_orders VALUES ('east', 7)",
            )?;
            let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
            let files = written_files(&objects.events(), &source)?;
            ensure!(!files.is_empty());
            Ok((source, files))
        },
    )?;
    ensure!(distinct_fixture::uuid(&source)? == source_uuid);
    let w11 = window_snapshot(&source)?;
    with_successor(
        context,
        fixture,
        token,
        None,
        |context, peer, conn, proxy, objects| {
            let t_count = proxy.mutation_counts("ns", state);
            let s_count = proxy.mutation_counts("ns", &storage);
            let prior_s = window_snapshot(&load_metadata(context, rest, "ns", &storage)?)?;
            let plan = mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
            ensure!(plan.iter().any(|(line,)|line==&format!("Aggregate result publication: ApplyChanges {{ from_state_snapshot: {replacement} }}")),"wrong applied T range: {plan:?}");
            let terminal = query(
                context,
                conn,
                REFRESH,
                "continue from P after state compaction and source expiry",
            )?;
            let strategy = require_strategy(peer, "AggregateIncremental")?;
            let io = objects.events();
            let files = data_requests(&io, &source, S3Operation::Get)?;
            ensure!(
                files
                    .iter()
                    .copied()
                    .eq(expected_files.iter().map(String::as_str))
            );
            require_content_commit_count(t_count, proxy.mutation_counts("ns", state), 1)?;
            require_content_commit_count(s_count, proxy.mutation_counts("ns", &storage), 1)?;
            let t = load_metadata(context, rest, "ns", state)?;
            let t_head = window_snapshot(&t)?;
            ensure!(
                state_update(&t, t_head)? == [1]
                    && state_window(&t, t_head, source_uuid)? == (Some(w10), w11)
            );
            let s = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
            let s_head = window_snapshot(&s)?;
            ensure!(publication_points(summary(&s, s_head)?)? == (t_head, w11));
            fs::write(
                artifacts.join("before-oracle.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "state_metadata": t, "result_metadata": s,
                    "state_snapshot": t_head, "result_snapshot": s_head,
                    "object_requests": io, "catalog_requests": proxy.request_observations()?,
                }))?,
            )?;
            require_delta(&s, prior_s)?;
            let before_noop = (
                proxy.mutation_counts("ns", state),
                proxy.mutation_counts("ns", &storage),
            );
            require_no_change_refresh(context, conn, REFRESH)?;
            ensure!(
                before_noop
                    == (
                        proxy.mutation_counts("ns", state),
                        proxy.mutation_counts("ns", &storage)
                    )
            );
            let proof = prove_positions(
                context,
                fixture,
                CompactionOracle {
                    state,
                    result: &storage,
                    compaction,
                    applied_state: t_head,
                    result_snapshot: s_head,
                    count_column: "orders",
                    cold_key: COMPACTION_COLD_KEY,
                    east_count: 3,
                    east_total: 37,
                    west_count: 196608,
                    west_total: (1..=196608).map(|n| n % 8191).sum(),
                },
                artifacts,
            )?;
            let location = strict_replay_marker_field(&proof, "file")
                .context("the position proof has no data path")?;
            ensure!(
                io.iter().any(|event| event.completed_get_for(location)),
                "B did not complete a read of the exact compacted T data file"
            );
            fs::write(
                artifacts.join("successor.json"),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "state_base_record_source": w8, "published_source": w10, "source": w11,
                    "state_compacted": replacement, "state_applied": t_head, "result": s_head,
                    "sources_read": files, "terminal_pages": terminal.pages, "strategy": strategy,
                    "object_requests": io, "catalog_requests": proxy.request_observations()?, "position": proof,
                }))?,
            )?;
            drop_case(context, conn, rest, state)
        },
    )
}

fn task_counts(cluster: &novarocks_cluster_harness::CrossProcessCluster) -> Result<Vec<f64>> {
    (0..cluster.be_count())
        .map(|index| cluster.worker_task_execution_tasks_created(index))
        .collect()
}

pub(super) fn require_strategy(
    cluster: &novarocks_cluster_harness::CrossProcessCluster,
    expected: &str,
) -> Result<String> {
    let log = cluster.fe_server_info_log()?;
    let line = log
        .lines()
        .rev()
        .find(|line| {
            line.contains(novarocks_observation_markers::MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(RESULT)
        })
        .context("ordinary REFRESH has no recorded aggregate strategy")?;
    ensure!(
        strict_replay_marker_field(line, "strategy") == Some(expected),
        "ordinary REFRESH selected a different aggregate strategy: {line}"
    );
    Ok(line.to_owned())
}

pub(super) fn state_update(metadata: &Value, snapshot: i64) -> Result<Vec<u8>> {
    aggregate_state_update(state_record_frame(metadata, snapshot)?)
}

fn state_record_frame(metadata: &Value, snapshot: i64) -> Result<&str> {
    summary(metadata, snapshot)?[AGGREGATE_STATE_RECORD]
        .as_str()
        .context("T has no compact state record")
}

pub(super) fn state_window(
    metadata: &Value,
    snapshot: i64,
    source_uuid: &str,
) -> Result<(Option<i64>, i64)> {
    let evidence = aggregate_state_evidence(
        state_record_frame(metadata, snapshot)?,
        &[(0, source_uuid.as_bytes())],
    )?;
    Ok((evidence.from.map(|from| from[0]), evidence.to[0]))
}

fn aggregate_generation(metadata: &Value, snapshot: i64, source_uuid: &str) -> Result<Value> {
    let evidence = aggregate_state_evidence(
        state_record_frame(metadata, snapshot)?,
        &[(0, source_uuid.as_bytes())],
    )?;
    Ok(serde_json::json!({
        "format": evidence.format,
        "reset_operation_id": evidence.reset_operation_id,
    }))
}

fn require_no_change_object_io(events: &[S3WriteEvent], storage: [&Value; 3]) -> Result<()> {
    let prefixes = storage.map(data_path);
    let [source, state, result] = prefixes;
    let prefixes = [source?, state?, result?];
    for event in events {
        ensure!(
            matches!(event.operation, S3Operation::Get | S3Operation::Head),
            "NoChange issued an object mutation or an unclassified request: {event:?}"
        );
        ensure!(
            event.operation != S3Operation::Get
                || !prefixes
                    .iter()
                    .any(|prefix| event.object_path.starts_with(prefix)),
            "NoChange attempted to read a data or delete object: {event:?}"
        );
    }
    Ok(())
}

pub(super) fn written_files(
    events: &[S3WriteEvent],
    storage: &Value,
) -> Result<std::collections::BTreeSet<String>> {
    let prefix = data_path(storage)?;
    Ok(events
        .iter()
        .filter(|event| {
            matches!(event.operation, S3Operation::Put | S3Operation::Complete)
                && event.object_path.starts_with(&prefix)
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
        })
        .map(|event| event.object_path.clone())
        .collect())
}

fn data_path(storage: &Value) -> Result<String> {
    let location = storage["location"]
        .as_str()
        .context("Iceberg table has no location")?;
    let (_, object) = location
        .split_once("://")
        .context("Iceberg location has no scheme")?;
    Ok(format!("/{}/data/", object.trim_end_matches('/')))
}

pub(super) fn data_requests<'a>(
    events: &'a [S3WriteEvent],
    storage: &Value,
    operation: S3Operation,
) -> Result<std::collections::BTreeSet<&'a str>> {
    let prefix = data_path(storage)?;
    Ok(events
        .iter()
        .filter(|event| {
            event.operation == operation
                && event.object_path.starts_with(&prefix)
                && event
                    .status
                    .is_some_and(|status| (200..300).contains(&status))
        })
        .map(|event| event.object_path.as_str())
        .collect())
}

pub(in crate::scenarios) fn state_binding(storage: &Value) -> Result<(String, String)> {
    owned_state_binding(storage, true)
}

fn owned_state_binding(storage: &Value, active: bool) -> Result<(String, String)> {
    let root = storage["properties"][ROOT]
        .as_str()
        .context("S has no binding root")?;
    let version: Version = serde_json::from_str(
        storage["properties"][format!("novarocks.doc.v2.rev.{root}")]
            .as_str()
            .context("S binding version is absent")?,
    )?;
    let body = version.bytes()?;
    ensure!(version.id == root && version.identity()? == root && version.format.version == 7);
    ensure!(
        binding_view_anchor(&body)?.active_layout == active,
        "B has an unexpected T layout status, expected active={active}"
    );
    let nested = proto_fields(&body)?
        .into_iter()
        .find(|(tag, _)| *tag == 7)
        .context("binding has no private T")?
        .1;
    let fields = proto_fields(&nested)?;
    let field = |tag| {
        fields
            .iter()
            .find_map(|(key, value)| (*key == tag).then_some(value.as_slice()))
            .context("T binding field is missing")
    };
    let name = String::from_utf8(field(1)?.to_vec())?;
    ensure!(novarocks_connector_api::connector::is_aggregate_state_table_name(&name));
    let target_uuid = |value: &[u8]| -> Result<String> {
        ensure!(value.len() == 16);
        let hex: String = value.iter().map(|byte| format!("{byte:02x}")).collect();
        Ok(format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        ))
    };
    ensure!(storage["table-uuid"].as_str() == Some(target_uuid(field(3)?)?.as_str()));
    Ok((name, target_uuid(field(2)?)?))
}

fn schema_names(metadata: &Value) -> Result<Vec<String>> {
    let schema = metadata["schemas"]
        .as_array()
        .context("Iceberg schemas missing")?
        .iter()
        .find(|schema| schema["schema-id"] == metadata["current-schema-id"])
        .context("current schema is absent")?;
    schema["fields"]
        .as_array()
        .context("current schema has no fields")?
        .iter()
        .map(|field| {
            field["name"]
                .as_str()
                .map(str::to_owned)
                .context("field has no name")
        })
        .collect()
}

pub(in crate::scenarios) fn summary(metadata: &Value, id: i64) -> Result<&Value> {
    metadata["snapshots"]
        .as_array()
        .context("snapshot history is missing")?
        .iter()
        .find(|snapshot| snapshot["snapshot-id"].as_i64() == Some(id))
        .and_then(|snapshot| snapshot.get("summary"))
        .context("selected snapshot summary is missing")
}

pub(in crate::scenarios) fn publication_points(snapshot_summary: &Value) -> Result<(i64, i64)> {
    let p = record(
        snapshot_summary[RECORD]
            .as_str()
            .context("S has no publication record")?,
    )?;
    use novarocks_cluster_harness::mv_snapshot_oracle::{
        RefreshState, SourceState, compact_publication,
    };
    let publication = compact_publication(&p.payload, true)?;
    let t = publication
        .state_snapshot
        .context("aggregate P is missing its T snapshot")?;
    let refresh = RefreshState::from_summary(snapshot_summary)?
        .context("S publication has no standard refresh-state")?;
    let [
        SourceState::Table {
            snapshot_id: Some(source),
            ..
        },
    ] = refresh.source_states.as_slice()
    else {
        bail!("S refresh-state has no single exact table source snapshot");
    };
    Ok((t, *source))
}
