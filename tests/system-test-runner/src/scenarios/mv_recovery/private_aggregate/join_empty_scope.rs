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

use super::super::physical_table::{Cell, PhysicalTable, TableReader, total_rows};
use super::super::private_aggregate_concurrent::join_vector::{
    SourcePair, initial_state_inputs, publication_inputs, require_source_ids, state_inputs,
};
use super::distinct_fixture::{
    Publication, long_rows, object_paths, require_parent, retain_proof, uuid,
};
use super::*;
use novarocks_observation_markers::{
    MV_AGGREGATE_REFRESH_PLANNED, MV_AGGREGATE_SCOPE_RESOLVED, MV_AGGREGATE_SCOPE_SCAN_SKIPPED,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const LEFT: &str = "aggregate_empty_join_left";
const RIGHT: &str = "aggregate_empty_join_right";
const RESULT: &str = "aggregate_empty_join_mv";
const STRATEGY: &str = "AggregateScopedJoinDistinctRepair";
const COLD_ROWS: i64 = 196_608;

fn qualified(table: &str) -> String {
    format!("system_mv_external.ns.{table}")
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let (left, right, result) = (qualified(LEFT), qualified(RIGHT), qualified(RESULT));
    let refresh = format!("REFRESH MATERIALIZED VIEW {result}");
    let artifact = context.scenario_root().join("join-empty");
    fs::create_dir(&artifact)?;
    for statement in [
        "SET SESSION enable_dynamic_filtering = false".to_owned(),
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {left} (k BIGINT, operand BIGINT, ballast VARBINARY) WITH (format_version=3)"
        ),
        format!("CREATE TABLE {right} (k BIGINT) WITH (format_version=3)"),
    ] {
        execute(
            context,
            &mut sql,
            "declare the two original Iceberg JOIN occurrences",
            &statement,
        )?;
    }
    let left_offset = objects.events().len();
    execute(
        context,
        &mut sql,
        "write an independently measurable all-NULL left history",
        &format!(
            "INSERT INTO {left} SELECT mod(n, 2) + BIGINT '1', CAST(NULL AS BIGINT), sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(n)"
        ),
    )?;
    let left_before = load_metadata(context, rest, "ns", LEFT)?;
    let left_events = objects.events();
    let left_history = written_files(&left_events[left_offset..], &left_before)?;
    ensure!(!left_history.is_empty());
    execute(
        context,
        &mut sql,
        "seed small right context with duplicate matches for the incoming left row",
        &format!("INSERT INTO {right} VALUES (BIGINT '1'), (BIGINT '2'), (BIGINT '2')"),
    )?;
    let right_before = load_metadata(context, rest, "ns", RIGHT)?;
    let right_history = written_files(&objects.events()[left_events.len()..], &right_before)?;
    ensure!(!right_history.is_empty() && left_history.is_disjoint(&right_history));
    let from = SourcePair {
        left: window_snapshot(&left_before)?,
        right: window_snapshot(&right_before)?,
    };
    let left_uuid = uuid(&left_before)?;
    let right_uuid = uuid(&right_before)?;
    let calibrate_offset = objects.events().len();
    let left_calibration = query(
        context,
        &mut sql,
        &format!(
            "SELECT SUM(length(ballast)) FROM {left} FOR VERSION AS OF {}",
            from.left
        ),
        "prove the relay can observe every old left data file",
    )?;
    let right_calibration = query(
        context,
        &mut sql,
        &format!(
            "SELECT SUM(k) FROM {right} FOR VERSION AS OF {}",
            from.right
        ),
        "prove the relay can observe the permitted right-context objects",
    )?;
    ensure!(left_calibration.rows == [vec![TrinoValue::Integer(COLD_ROWS * 64)]]);
    ensure!(right_calibration.rows == [vec![TrinoValue::Integer(5)]]);
    let events = objects.events();
    let calibration = &events[calibrate_offset..];
    fs::write(
        artifact.join("calibration-s3.json"),
        serde_json::to_vec_pretty(calibration)?,
    )?;
    let calibrated_left = data_requests(calibration, &left_before, S3Operation::Get)?;
    let calibrated_right = data_requests(calibration, &right_before, S3Operation::Get)?;
    ensure!(
        left_history
            .iter()
            .all(|path| calibrated_left.contains(path.as_str()))
            && right_history
                .iter()
                .all(|path| calibrated_right.contains(path.as_str())),
        "the relay did not independently calibrate the left history and right context files"
    );

    execute(
        context,
        &mut sql,
        "register a direct INNER definition with exactly one direct left DISTINCT operand",
        &format!(
            "CREATE MATERIALIZED VIEW {result} AS SELECT l.k, COUNT(DISTINCT l.operand) AS n FROM {left} l JOIN {right} r ON l.k = r.k GROUP BY l.k"
        ),
    )?;
    execute(
        context,
        &mut sql,
        "publish the initial complete JOIN state",
        &refresh,
    )?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let s_before = load_metadata(context, rest, "ns", &storage)?;
    let s0 = window_snapshot(&s_before)?;
    let (state, state_uuid) = state_binding(&s_before)?;
    let t_before = load_metadata(context, rest, "ns", &state)?;
    let h = window_snapshot(&t_before)?;
    let (initial_t, initial_inputs, original_bound) = publication_inputs(&s_before, s0)?;
    require_source_ids(&original_bound, [LEFT, RIGHT], [left_uuid, right_uuid])?;
    ensure!(
        uuid(&t_before)? == state_uuid
            && initial_t == h
            && initial_inputs == from
            && initial_state_inputs(&t_before, h, &original_bound)? == from,
        "initial complete T and S did not freeze both original occurrences"
    );

    let append_offset = objects.events().len();
    execute(
        context,
        &mut sql,
        "append exactly one left NULL operand for k=2",
        &format!(
            "INSERT INTO {left} VALUES (BIGINT '2', CAST(NULL AS BIGINT), sha512(to_utf8('append-null')))"
        ),
    )?;
    let left_after = load_metadata(context, rest, "ns", LEFT)?;
    let right_after = load_metadata(context, rest, "ns", RIGHT)?;
    let to = SourcePair {
        left: window_snapshot(&left_after)?,
        right: window_snapshot(&right_after)?,
    };
    require_parent(&left_after, to.left, from.left)?;
    ensure!(
        to.right == from.right
            && uuid(&left_after)? == left_uuid
            && uuid(&right_after)? == right_uuid
    );
    let appended = written_files(&objects.events()[append_offset..], &left_after)?;
    ensure!(!appended.is_empty() && left_history.is_disjoint(&appended));

    let explained = mv_text_lines(&query(
        context,
        &mut sql,
        &format!("EXPLAIN {refresh}"),
        "prove the ordinary two-source cost selects the exact all-NULL repair",
    )?)?;
    fs::write(
        artifact.join("explain.json"),
        serde_json::to_vec_pretty(&explained)?,
    )?;
    ensure!(
        explained
            .iter()
            .any(|(line,)| line == &format!("MV refresh: {STRATEGY}"))
            && explained
                .iter()
                .any(|(line,)| line == "Aggregate scoped DISTINCT To scan bytes: Some(0)")
            && explained.iter().any(|(line,)| line
                == &format!(
                    "Aggregate scoped DISTINCT To basis: AllNullAppend {{ rows: {} }}",
                    COLD_ROWS + 1
                ))
            && explained
                .iter()
                .all(|(line,)| !line.starts_with("Aggregate scoped DISTINCT candidate excluded:")),
        "ordinary cost did not qualify the exact joined all-NULL R: {explained:?}"
    );

    let before_log = context.handle().fe_server_info_log()?;
    let source_offset = objects.events().len();
    let t_start = proxy.mutation_counts("ns", &state);
    let s_start = proxy.mutation_counts("ns", &storage);
    let completed = query(context, &mut sql, &refresh, "run the two-To JOIN repair");
    let actual = objects.events();
    let trace = &actual[source_offset..];
    fs::write(
        artifact.join("refresh-s3.json"),
        serde_json::to_vec_pretty(trace)?,
    )?;
    let after_log = context.handle().fe_server_info_log()?;
    let log = after_log
        .strip_prefix(before_log.as_str())
        .context("original FE log replaced during joined repair")?;
    fs::write(artifact.join("refresh-fe.log"), log)?;
    let completed = completed?;
    let left_reads = data_requests(trace, &left_after, S3Operation::Get)?;
    let right_context_reads = data_requests(trace, &right_after, S3Operation::Get)?;
    ensure!(
        left_reads
            .iter()
            .copied()
            .eq(appended.iter().map(String::as_str))
            && trace
                .iter()
                .filter(|event| event.operation == S3Operation::Get)
                .all(|event| !left_history.contains(&event.object_path)),
        "joined incremental source read escaped the exact left append: {left_reads:?}"
    );
    ensure!(
        !right_context_reads.is_empty()
            && right_context_reads
                .iter()
                .all(|path| right_history.contains(*path)),
        "the legitimate right context was absent or opened an unrelated right object: {right_context_reads:?}"
    );

    let planned_s = format!("Some({s0})");
    let planned_t = format!("Some({h})");
    let plans: Vec<_> = log
        .lines()
        .filter(|line| {
            line.contains(MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(RESULT)
                && strict_replay_marker_field(line, "result_snapshot") == Some(planned_s.as_str())
                && strict_replay_marker_field(line, "state_snapshot") == Some(planned_t.as_str())
        })
        .collect();
    let [plan] = plans.as_slice() else {
        bail!("expected one compiled plan at the frozen S and T");
    };
    ensure!(strict_replay_marker_field(plan, "strategy") == Some(STRATEGY));
    let resolutions: Vec<_> = log
        .lines()
        .filter(|line| line.contains(MV_AGGREGATE_SCOPE_RESOLVED))
        .collect();
    let [resolution] = resolutions.as_slice() else {
        bail!("expected one authenticated joined scope publication: {resolutions:?}");
    };
    ensure!(
        strict_replay_marker_field(resolution, "present") == Some("false")
            && strict_replay_marker_field(resolution, "task").is_some()
            && strict_replay_marker_field(resolution, "channel").is_some(),
        "the original build did not authenticate exact Empty: {resolution}"
    );
    let execution = strict_replay_marker_field(resolution, "execution_id")
        .context("scope execution ID is missing")?;
    let skipped: Vec<_> = log
        .lines()
        .filter(|line| line.contains(MV_AGGREGATE_SCOPE_SCAN_SKIPPED))
        .collect();
    let scans = skipped
        .iter()
        .map(|line| {
            ensure!(strict_replay_marker_field(line, "execution_id") == Some(execution));
            let fragment = strict_replay_marker_field(line, "fragment_id")
                .context("missing scope scan fragment")?
                .parse::<u32>()?;
            let node = strict_replay_marker_field(line, "plan_node_id")
                .context("missing scope scan node")?
                .parse::<i32>()?;
            Ok((fragment, node))
        })
        .collect::<Result<BTreeSet<_>>>()?;
    ensure!(
        skipped.len() == 2 && scans.len() == 2,
        "both original To leaves must skip opening after authorized Empty: {skipped:?}"
    );

    require_content_commit_count(t_start, proxy.mutation_counts("ns", &state), 1)?;
    require_content_commit_count(s_start, proxy.mutation_counts("ns", &storage), 1)?;
    let t_after = load_metadata(context, rest, "ns", &state)?;
    let s_after = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let t = window_snapshot(&t_after)?;
    let s = window_snapshot(&s_after)?;
    require_parent(&t_after, t, h)?;
    require_parent(&s_after, s, s0)?;
    let (published_t, published_inputs, bound) = publication_inputs(&s_after, s)?;
    require_source_ids(&bound, [LEFT, RIGHT], [left_uuid, right_uuid])?;
    ensure!(
        uuid(&s_after)? == uuid(&s_before)?
            && uuid(&t_after)? == state_uuid
            && state_binding(&s_after)? == (state.clone(), state_uuid.clone())
            && bound == original_bound
            && published_t == t
            && published_inputs == to
            && state_inputs(&t_after, t, &bound)? == (from, to),
        "S, T and P do not establish one exact fixed two-source refresh"
    );

    let expected = [
        vec![TrinoValue::Integer(1), TrinoValue::Integer(0)],
        vec![TrinoValue::Integer(2), TrinoValue::Integer(0)],
    ];
    let visible = query(
        context,
        &mut sql,
        &format!("SELECT k, n FROM {result} ORDER BY k"),
        "read the updated visible grouped bag",
    )?;
    let baseline = query(
        context,
        &mut sql,
        &format!(
            "SELECT l.k, COUNT(DISTINCT l.operand) FROM {left} FOR VERSION AS OF {} l JOIN {right} FOR VERSION AS OF {} r ON l.k=r.k GROUP BY l.k ORDER BY l.k",
            to.left, to.right
        ),
        "compute the independent rewrite-disabled original JOIN at the exact pair",
    )?;
    ensure!(visible.rows == expected && baseline.rows == expected);
    let publication = Publication {
        storage: &storage,
        source_uuid: left_uuid,
        state: &state,
        state_uuid: &state_uuid,
        result_uuid: uuid(&s_after)?,
        source_from: from.left,
        source_to: to.left,
        state_from: h,
        state_to: t,
        result_from: s0,
        result_to: s,
    };
    fs::write(
        artifact.join("publication.json"),
        serde_json::to_vec_pretty(&json!({
            "left_state_result": publication, "right_uuid": right_uuid, "source_from": from, "source_to": to,
            "plan": plan, "resolution": resolution, "unopened_scan_keys": scans,
            "left_cold_files": left_history, "left_appended_files": appended, "right_context_files": right_history,
            "left_reads": left_reads, "right_context_reads": right_context_reads,
            "query_id": completed.query_id, "pages": completed.pages, "update_count": completed.update_count,
            "visible_bag": [[1, 0], [2, 0]],
        }))?,
    )?;
    independent_oracle(
        context,
        fixture,
        &publication,
        right_uuid,
        to.right,
        [&left_history, &appended, &right_history],
    )?;

    execute(
        context,
        &mut sql,
        "drop the isolated empty JOIN MV",
        &format!("DROP MATERIALIZED VIEW {result}"),
    )?;
    for name in [left, right] {
        execute(
            context,
            &mut sql,
            "drop one original joined source",
            &format!("DROP TABLE {name}"),
        )?;
    }
    for table in [storage.as_str(), state.as_str(), LEFT, RIGHT] {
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

fn independent_oracle(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    publication: &Publication<'_>,
    right_uuid: &str,
    right_snapshot: i64,
    expected: [&BTreeSet<String>; 3],
) -> Result<()> {
    retain_proof(context, "join-empty-manifests", || {
        let reader = TableReader::new(fixture);
        let tables = publication.open(context, &reader, LEFT)?;
        let left = &tables.source;
        left.require_window(publication.source_to, publication.source_from)?;
        let right = reader.open(context, "ns", RIGHT)?;
        right.require_uuid(right_uuid)?;
        right.require_head(right_snapshot)?;
        let operand = left.long_field("operand")?;
        let history = left.files(publication.source_from)?;
        let to = left.files(publication.source_to)?;
        let context_files = right.files(right_snapshot)?;
        let mut appended = to.clone();
        appended.retain(|path, _| !history.contains_key(path));
        ensure!(
            !history.is_empty()
                && !appended.is_empty()
                && !context_files.is_empty()
                && history.keys().all(|path| to.contains_key(path)),
            "the left window is not a pure append to the frozen history"
        );
        ensure!(
            to.values().all(|file| file.deletes.is_empty()
                && file.rows() > 0
                && file.null_count(operand) == Some(file.rows()))
                && context_files.values().all(|file| file.deletes.is_empty()),
            "manifest facts do not prove the exact all-NULL left operand"
        );
        ensure!(
            total_rows(history.values()) == u64::try_from(COLD_ROWS)?
                && total_rows(appended.values()) == 1
                && total_rows(context_files.values()) == 3,
            "observed source rows differ from the exact JOIN fixture"
        );

        let half = COLD_ROWS / 2;
        const STATE: [&str; 3] = ["_mv_key_0", "_mv_group_count", "_mv_state_0_0"];
        ensure!(
            tables.state.bag(publication.state_from, &STATE)?
                == long_rows(&[[1, half, 0], [2, COLD_ROWS, 0]])
                && tables.state.bag(publication.state_to, &STATE)?
                    == long_rows(&[[1, half, 0], [2, COLD_ROWS + 2, 0]]),
            "T lost or duplicated the right duplicate contribution to the exactly appended left row"
        );
        for (source, result) in [
            (publication.source_from, publication.result_from),
            (publication.source_to, publication.result_to),
        ] {
            let visible = tables.result.bag(result, &["k", "n"])?;
            ensure!(
                visible.len() == 2
                    && visible == joined_distinct(left, source, &right, right_snapshot)?,
                "the published bag at {result} differs from the JOIN of the exact two inputs"
            );
        }
        let rosters = [
            object_paths(history.keys())?,
            object_paths(appended.keys())?,
            object_paths(context_files.keys())?,
        ];
        ensure!(
            rosters
                .iter()
                .zip(expected)
                .all(|(actual, expected)| actual == expected),
            "the manifests do not name the exact two source rosters the relay observed"
        );
        Ok((
            (),
            json!({
                "publication": publication, "right_snapshot": right_snapshot,
                "left_history": rosters[0], "left_append": rosters[1], "right_context": rosters[2],
            }),
        ))
    })
}

/// `COUNT(DISTINCT l.operand)` by `l.k` over `l JOIN r ON l.k = r.k`, computed
/// from the stored rows of both inputs.
fn joined_distinct(
    left: &PhysicalTable,
    left_snapshot: i64,
    right: &PhysicalTable,
    right_snapshot: i64,
) -> Result<Vec<Vec<Cell>>> {
    let matches = right
        .rows(right_snapshot, &["k"])?
        .into_iter()
        .map(|row| row.cells[0].clone())
        .collect::<BTreeSet<_>>();
    let mut groups = BTreeMap::<Cell, BTreeSet<Cell>>::new();
    for row in left.rows(left_snapshot, &["k", "operand"])? {
        let key = &row.cells[0];
        if *key == Cell::Null || !matches.contains(key) {
            continue;
        }
        let values = groups.entry(key.clone()).or_default();
        if row.cells[1] != Cell::Null {
            values.insert(row.cells[1].clone());
        }
    }
    groups
        .into_iter()
        .map(|(key, values)| Ok(vec![key, Cell::Long(i64::try_from(values.len())?)]))
        .collect()
}
