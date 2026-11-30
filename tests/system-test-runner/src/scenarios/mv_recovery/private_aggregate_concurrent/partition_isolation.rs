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

use super::*;

const SOURCE: &str = "aggregate_partition_source";
const ISOLATED: &str = "aggregate_partition_isolated";
const CROSSING: &str = "aggregate_partition_crossing";
const STORE: &str = "shared-14";
const PARTITION_COST: &str = "Aggregate partition replacement scan bytes:";

#[derive(serde::Serialize)]
struct PhysicalScope {
    state: String,
    state_uuid: String,
    result_uuid: String,
    original_state: i64,
    leading_state: i64,
    applied_state: i64,
    published_result: i64,
    leading_source: i64,
    applied_source: i64,
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    primary: &mut SqlSession,
    peer: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    peer_cluster: &novarocks_cluster_harness::CrossProcessCluster,
    a: &Actor<'_>,
    b: &Actor<'_>,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let source = qualified(SOURCE);
    let isolated = qualified(ISOLATED);
    let crossing = qualified(CROSSING);
    let cold_total = (1..=COLD_ROWS).map(|id| id % 8191).sum::<i64>();
    for sql in [
        "SET SESSION enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {source} (region VARCHAR, store VARCHAR, amount BIGINT) WITH (format_version=3, partitioning=ARRAY['region'])"
        ),
        format!(
            "INSERT INTO {source} SELECT 'east', '{STORE}', mod(id, 8191) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(id)"
        ),
        format!("INSERT INTO {source} VALUES ('west', '{STORE}', 14)"),
        format!(
            "CREATE MATERIALIZED VIEW {isolated} AS SELECT region, store, COUNT(*) AS n, SUM(amount) AS total FROM {source} GROUP BY region, store"
        ),
        format!(
            "CREATE MATERIALIZED VIEW {crossing} AS SELECT store, COUNT(*) AS n, SUM(amount) AS total FROM {source} GROUP BY store"
        ),
        format!("REFRESH MATERIALIZED VIEW {isolated}"),
        format!("REFRESH MATERIALIZED VIEW {crossing}"),
    ] {
        execute(
            context,
            primary,
            "prepare the same-bucket partition race",
            &sql,
        )?;
    }
    peer.execute("SET SESSION enable_materialized_view_rewrite = false")?;
    let s8 = load_metadata(context, rest, "ns", ISOLATED)?;
    let s8_id = window_snapshot(&s8)?;
    let w8 = window_snapshot(&load_metadata(context, rest, "ns", SOURCE)?)?;
    let (state, state_uuid) = state_binding(&s8)?;
    let baseline_state = load_metadata(context, rest, "ns", &state)?;
    let t5 = window_snapshot(&baseline_state)?;
    ensure!(publication_points(summary(&s8, s8_id)?)? == (t5, w8));
    let crossing_before = load_metadata(context, rest, "ns", CROSSING)?;
    let crossing_before_s = window_snapshot(&crossing_before)?;
    let (crossing_before_t, crossing_before_source) =
        publication_points(summary(&crossing_before, crossing_before_s)?)?;
    ensure!(crossing_before_source == w8);
    let baseline_visible = vec![
        result_row("east", COLD_ROWS, cold_total),
        result_row("west", 1, 14),
    ];
    require_grouped_result(context, peer, w8, &baseline_visible)?;

    execute(
        context,
        primary,
        "give A only an east update",
        &format!("INSERT INTO {source} VALUES ('east', '{STORE}', 7)"),
    )?;
    let w9 = window_snapshot(&load_metadata(context, rest, "ns", SOURCE)?)?;
    let a_plan = explain(primary, &isolated)?;
    ensure!(
        a_plan
            .first()
            .is_some_and(|(line,)| line == "MV refresh: AggregateIncremental"),
        "A must produce a signed incremental T before partition recovery: {a_plan:?}"
    );
    let a_offset = a.offset()?;
    let held = a
        .proxy
        .retain_mv_commit("ns", ISOLATED, RetainedMvCommit::Publication)?;
    let original = a.start(ISOLATED, context);
    wait_for_retained_mv_commit(
        context,
        &original,
        &held,
        "leave A's east T state ahead of S",
    )?;
    let leading_state = load_metadata(context, rest, "ns", &state)?;
    let t6 = window_snapshot(&leading_state)?;
    ensure!(snapshot_parent(&leading_state, t6)? == t5);
    ensure!(state_windows(&leading_state, t6)? == (w8, w9));
    let original_a = a.trace(a_offset)?;
    require_state_commit(&original_a, &state, &state_uuid, t5, t6)?;
    let (_, a_publication) = one_commit(&original_a, ISOLATED, RetainedMvCommit::Publication)?;
    ensure!(
        a_publication.expected_main_snapshot == Some(s8_id)
            && a_publication
                .aggregate_publication
                .is_some_and(|p| p.state_snapshot == t6)
    );
    ensure!(load_metadata(context, rest, "ns", ISOLATED)? == s8);
    context.handle().kill_fe()?;
    expect_refresh_failure_after_fe_exit(context, original, "reap A after its east-only T update")?;

    execute(
        context,
        peer,
        "discard the last row of the west partition",
        &format!("DELETE FROM {source} WHERE region = 'west'"),
    )?;
    let source_after = load_metadata(context, rest, "ns", SOURCE)?;
    let w10 = window_snapshot(&source_after)?;
    ensure!(
        snapshot_parent(&source_after, w10)? == w9
            && load_metadata(context, rest, "ns", ISOLATED)? == s8
    );
    let b_plan = explain(peer, &isolated)?;
    ensure!(
        b_plan
            .first()
            .is_some_and(|(line,)| line == "MV refresh: PartitionReplace")
            && b_plan
                .iter()
                .any(|(line,)| line.starts_with(PARTITION_COST)),
        "B must have an admitted cheaper partition candidate over leading T: {b_plan:?}"
    );
    let crossing_plan = explain(peer, &crossing)?;
    ensure!(
        crossing_plan
            .iter()
            .any(|(line,)| line.starts_with("Aggregate incremental scan bytes:"))
            && crossing_plan
                .iter()
                .all(|(line,)| line != "MV refresh: PartitionReplace"
                    && !line.starts_with(PARTITION_COST)),
        "a store spanning east and west appeared in the partition cost comparison: {crossing_plan:?}"
    );

    let b_offset = b.offset()?;
    let before_b_log = peer_cluster.fe_server_info_log()?;
    let terminal = peer.execute(format!("REFRESH MATERIALIZED VIEW {isolated}"))?;
    let after_b_log = peer_cluster.fe_server_info_log()?;
    let original_plan = actual_plan(&before_b_log, &after_b_log, ISOLATED, s8_id, t6)?;
    ensure!(
        strict_replay_marker_field(&original_plan, "strategy") == Some("PartitionReplace")
            && strict_replay_marker_field(&original_plan, "partition_bytes")
                .is_some_and(|bytes| bytes != "None")
    );
    let prefix = actual_prefix(&before_b_log, &after_b_log, s8_id, t5, t6)?;
    let b_trace = b.trace(b_offset)?;
    let applied_state = load_metadata(context, rest, "ns", &state)?;
    let t7 = window_snapshot(&applied_state)?;
    let applied_result = load_metadata(context, rest, "ns", ISOLATED)?;
    let s9 = window_snapshot(&applied_result)?;
    ensure!(
        applied_state["table-uuid"] == leading_state["table-uuid"]
            && snapshot_parent(&applied_state, t7)? == t6
            && snapshot_parent(&applied_result, s9)? == s8_id
    );
    ensure!(state_windows(&applied_state, t7)? == (w9, w10));
    ensure!(
        publication_points(summary(&applied_result, s9)?)? == (t7, w10)
            && state_binding(&applied_result)? == (state.clone(), state_uuid.clone())
    );
    require_state_commit(&b_trace, &state, &state_uuid, t6, t7)?;
    let (s_request, published) = one_commit(&b_trace, ISOLATED, RetainedMvCommit::Publication)?;
    let request_publication = published
        .aggregate_publication
        .as_ref()
        .context("B's actual request has no aggregate P")?;
    let actual_publication = summary(&applied_result, s9)?[RECORD]
        .as_str()
        .context("B's published S has no P")?;
    ensure!(
        response(&b_trace, s_request)? == 200
            && published.expected_main_snapshot == Some(s8_id)
            && published.new_main_snapshot == Some(s9)
            && request_publication.state_snapshot == t7
            && published.snapshot_record_sha256.get(RECORD)
                == Some(&hex_digest(actual_publication))
            && strict_replay_marker_field(&original_plan, "publication_id")
                == Some(format_uuid(&request_publication.publication_id).as_str())
    );
    let late = held.finish()?;
    ensure!(late.summary().contains("downstream-conflict"));
    ensure!(load_metadata(context, rest, "ns", ISOLATED)? == applied_result);
    let final_visible = vec![result_row("east", COLD_ROWS + 1, cold_total + 7)];
    require_grouped_result(context, peer, w10, &final_visible)?;

    let crossing_offset = b.offset()?;
    let before_crossing_log = peer_cluster.fe_server_info_log()?;
    let crossing_terminal = peer.execute(format!("REFRESH MATERIALIZED VIEW {crossing}"))?;
    let actual_crossing = actual_plan(
        &before_crossing_log,
        &peer_cluster.fe_server_info_log()?,
        CROSSING,
        crossing_before_s,
        crossing_before_t,
    )?;
    ensure!(
        strict_replay_marker_field(&actual_crossing, "strategy")
            .is_some_and(|value| value != "PartitionReplace")
            && strict_replay_marker_field(&actual_crossing, "partition_bytes") == Some("None")
    );
    let crossing_trace = b.trace(crossing_offset)?;
    let cross_after = load_metadata(context, rest, "ns", CROSSING)?;
    let cross_id = window_snapshot(&cross_after)?;
    ensure!(publication_points(summary(&cross_after, cross_id)?)?.1 == w10);
    let observed_crossing = query(
        context,
        peer,
        &format!("SELECT store, n, total FROM {crossing} ORDER BY store"),
        "read the crossing group's complete result",
    )?;
    let independent_crossing = query(
        context,
        peer,
        &format!(
            "SELECT store, COUNT(*), SUM(amount) FROM {source} FOR VERSION AS OF {w10} GROUP BY store ORDER BY store"
        ),
        "compute the crossing group independently at the exact To",
    )?;
    ensure!(
        observed_crossing.rows == independent_crossing.rows
            && observed_crossing.rows
                == [vec![
                    TrinoValue::Text(STORE.into()),
                    TrinoValue::Integer(COLD_ROWS + 1),
                    TrinoValue::Integer(cold_total + 7),
                ]]
    );

    let proof = PhysicalScope {
        state,
        state_uuid,
        result_uuid: applied_result["table-uuid"]
            .as_str()
            .context("S has no UUID")?
            .to_owned(),
        original_state: t5,
        leading_state: t6,
        applied_state: t7,
        published_result: s9,
        leading_source: w9,
        applied_source: w10,
    };
    let source_paths = verify_physical_scope(context, fixture, &proof)?;
    // The exact affected To slice is empty. Signed delta would have to reopen
    // the removed west data file to recover keys and SUM, while a source-wide
    // replacement would open east. Exclude both on B's own real object lane.
    let source_payload_reads: Vec<_> = b_trace
        .objects
        .iter()
        .filter(|event| {
            event.operation == S3Operation::Get && source_paths.contains(&event.object_path)
        })
        .collect();
    ensure!(
        source_payload_reads.is_empty(),
        "B did not consume the proved empty west slice: {source_payload_reads:?}"
    );
    write_json(
        context,
        "aggregate-same-bucket-partition",
        &json!({
            "scope": proof, "a_plan": a_plan, "b_plan": b_plan, "crossing_plan": crossing_plan,
            "a": a.trace(a_offset)?, "b": b_trace, "crossing": crossing_trace, "late_a": late.trace(),
            "actual_plan": original_plan, "prefix": prefix, "actual_crossing": actual_crossing,
            "p8_source": w8, "source_paths": source_paths,
        "visible_bag": [["east", STORE, COLD_ROWS + 1, cold_total + 7]],
            "terminal": {"query_id": terminal.query_id, "pages": terminal.pages, "update_count": terminal.update_count},
            "crossing_terminal": {"query_id": crossing_terminal.query_id, "pages": crossing_terminal.pages},
        }),
    )?;
    for view in [isolated, crossing] {
        execute(
            context,
            peer,
            "remove the finished partition MV",
            &format!("DROP MATERIALIZED VIEW {view}"),
        )?;
    }
    ensure!(load_metadata(context, rest, "ns", &proof.state).is_err());
    execute(
        context,
        peer,
        "remove the finished partition source",
        &format!("DROP TABLE {source}"),
    )
}

fn explain(session: &mut SqlSession, target: &str) -> Result<Vec<(String,)>> {
    mv_text_lines(&session.execute(format!("EXPLAIN REFRESH MATERIALIZED VIEW {target}"))?)
}

fn result_row(region: &str, count: i64, total: i64) -> Vec<TrinoValue> {
    vec![
        TrinoValue::Text(region.into()),
        TrinoValue::Text(STORE.into()),
        TrinoValue::Integer(count),
        TrinoValue::Integer(total),
    ]
}

fn require_grouped_result(
    context: &mut ScenarioContext,
    peer: &mut SqlSession,
    version: i64,
    expected: &[Vec<TrinoValue>],
) -> Result<()> {
    let stored = query(
        context,
        peer,
        &format!(
            "SELECT region, store, n, total FROM {} ORDER BY region, store",
            qualified(ISOLATED)
        ),
        "read the complete partition-isolated result",
    )?;
    let recomputed = query(
        context,
        peer,
        &format!(
            "SELECT region, store, COUNT(*), SUM(amount) FROM {} FOR VERSION AS OF {version} GROUP BY region, store ORDER BY region, store",
            qualified(SOURCE)
        ),
        "independently recompute the result at the exact source snapshot",
    )?;
    ensure!(stored.rows == recomputed.rows && stored.rows == expected);
    Ok(())
}

fn require_state_commit(
    trace: &Trace,
    state: &str,
    uuid: &str,
    expected_parent: i64,
    expected_output: i64,
) -> Result<()> {
    let (id, commit) = one_commit(trace, state, RetainedMvCommit::AggregateState)?;
    ensure!(
        response(trace, id)? == 200
            && commit.aggregate_state_update == Some(AggregateStateUpdate::Incremental)
            && commit.expected_table_uuid.as_deref() == Some(uuid)
            && commit.expected_main_snapshot == Some(expected_parent)
            && commit.new_main_snapshot == Some(expected_output)
    );
    Ok(())
}

fn state_windows(metadata: &Value, id: i64) -> Result<(i64, i64)> {
    let record = record(
        summary(metadata, id)?[STATE_RECORD]
            .as_str()
            .context("T has no state update record")?,
    )?;
    let fields = proto_fields(&record.payload)?;
    let read = |tag| -> Result<i64> {
        let vector = fields
            .iter()
            .find(|(field, _)| *field == tag)
            .context("missing T endpoint vector")?;
        let vector = proto_fields(&vector.1)?;
        let [(1, occurrence)] = vector.as_slice() else {
            bail!("T does not have its one exact source occurrence")
        };
        let fields = proto_fields(occurrence)?;
        let version = &fields
            .iter()
            .find(|(tag, _)| *tag == 3)
            .context("missing exact T source native version")?
            .1;
        ensure!(version.len() == 9 && version[0] == 1);
        Ok(i64::from_be_bytes(version[1..].try_into()?))
    };
    Ok((read(7)?, read(8)?))
}

fn actual_plan(before: &str, after: &str, name: &str, result: i64, state: i64) -> Result<String> {
    let delta = after
        .strip_prefix(before)
        .context("the peer FE log changed during refresh")?;
    let (result, state) = (format!("Some({result})"), format!("Some({state})"));
    let mut plans = delta.lines().filter(|line| {
        line.contains(novarocks_failpoint::observation_marker::MV_AGGREGATE_REFRESH_PLANNED)
            && strict_replay_marker_field(line, "catalog") == Some(CATALOG)
            && strict_replay_marker_field(line, "namespace") == Some("ns")
            && strict_replay_marker_field(line, "table") == Some(name)
            && strict_replay_marker_field(line, "result_snapshot") == Some(result.as_str())
            && strict_replay_marker_field(line, "state_snapshot") == Some(state.as_str())
    });
    let observed = plans
        .next()
        .context("the original refresh did not report its chosen strategy")?;
    ensure!(
        plans.next().is_none(),
        "the refresh planned {name} more than once on the same exact basis"
    );
    Ok(observed.to_owned())
}

fn actual_prefix(before: &str, after: &str, result: i64, from: i64, to: i64) -> Result<String> {
    let delta = after
        .strip_prefix(before)
        .context("the peer FE log changed during verification")?;
    let (result, from, to) = (result.to_string(), from.to_string(), to.to_string());
    let mut receipts = delta.lines().filter(|line| {
        line.contains(novarocks_failpoint::observation_marker::MV_AGGREGATE_PREFIX_VERIFIED)
            && strict_replay_marker_field(line, "result_snapshot") == Some(result.as_str())
            && strict_replay_marker_field(line, "state_from") == Some(from.as_str())
            && strict_replay_marker_field(line, "state_to") == Some(to.as_str())
    });
    let receipt = receipts
        .next()
        .context("the actual leading-state prefix was not verified")?;
    ensure!(
        receipts.next().is_none()
            && strict_replay_marker_field(receipt, "requested") == Some("1")
            && strict_replay_marker_field(receipt, "matched") == Some("1")
            && strict_replay_marker_field(receipt, "insufficient_keys") == Some("0")
    );
    Ok(receipt.to_owned())
}

#[cfg(unix)]
fn verify_physical_scope(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    point: &PhysicalScope,
) -> Result<BTreeSet<String>> {
    use novarocks_test_support::{ManagedCommand, capture_command_until};
    use std::os::unix::fs::OpenOptionsExt;

    let artifacts = context
        .scenario_root()
        .join("aggregate-same-bucket-manifests");
    fs::create_dir(&artifacts)?;
    let scala = artifacts.join("partition-isolation.scala");
    let source = include_str!("partition_isolation.scala")
        .replace("__STATE__", &point.state)
        .replace("__STATE_UUID__", &point.state_uuid)
        .replace("__RESULT_UUID__", &point.result_uuid)
        .replace("__T5__", &point.original_state.to_string())
        .replace("__T6__", &point.leading_state.to_string())
        .replace("__T7__", &point.applied_state.to_string())
        .replace("__S9__", &point.published_result.to_string())
        .replace("__W9__", &point.leading_source.to_string())
        .replace("__W10__", &point.applied_source.to_string())
        .replace("__COLD_ROWS__", &COLD_ROWS.to_string());
    fs::write(&scala, source)?;
    let program =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../docker/iceberg-rest/spark-shell.sh");
    let rest = fixture.rest_fixture();
    let environment = rest.runtime_env_file()?;
    let workspace = rest.workspace_root();
    let mut command = ManagedCommand::new(&program);
    command
        .arg(&scala)
        .env("NOVA_ENV_REST_ENV_FILE", &environment)
        .env("NOVAROCKS_WORKSPACE_ROOT", workspace);
    fs::write(
        artifacts.join("oracle-command.json"),
        serde_json::to_vec_pretty(&json!({
            "program": program, "arguments": [scala], "environment_locators": {
                "NOVA_ENV_REST_ENV_FILE": environment, "NOVAROCKS_WORKSPACE_ROOT": workspace,
            }
        }))?,
    )?;
    let log = |name| {
        fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(artifacts.join(name))
    };
    let out = capture_command_until(
        command,
        log("oracle.stdout")?,
        log("oracle.stderr")?,
        context.deadline(),
    )?;
    let stdout = String::from_utf8_lossy(&out.output.stdout);
    let mut proven = stdout
        .lines()
        .map(str::trim)
        .filter(|line| line.starts_with("MV_PARTITION_SCOPE_PROVED "));
    let proof = proven.next().filter(|_| proven.next().is_none());
    let paths = stdout
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_prefix("MV_PARTITION_SOURCE_FILE "))
        .map(|path| {
            let (_, object) = path
                .split_once("://")
                .context("manifest data file lacks an object URI")?;
            Ok(format!("/{object}"))
        })
        .collect::<Result<BTreeSet<_>>>()?;
    fs::write(
        artifacts.join("oracle-exit.json"),
        serde_json::to_vec_pretty(&json!({
            "exit": out.output.status.code(), "timed_out": out.timed_out, "failures": out.failures,
            "local_group_exited": out.group_exit_observed(), "scope_proof": proof, "source_files": paths,
        }))?,
    )?;
    ensure!(
        out.output.status.success()
            && !out.timed_out
            && out.group_exit_observed()
            && out.failures.is_empty()
            && proof.is_some()
            && paths.len() >= 2,
        "Spark did not prove both bucket assignments, the exact T withdrawal and the published S bag"
    );
    out.release_diagnostics()?;
    Ok(paths)
}

#[cfg(not(unix))]
fn verify_physical_scope(
    _: &ScenarioContext,
    _: &ManagedMvRestFixture,
    _: &PhysicalScope,
) -> Result<BTreeSet<String>> {
    bail!("independent Iceberg partition evidence requires the Unix fixture runner")
}
