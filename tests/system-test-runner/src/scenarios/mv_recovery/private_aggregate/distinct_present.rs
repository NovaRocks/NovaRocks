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

use super::super::physical_table::{Cell, Files, TableReader, total_bytes, total_rows};
use super::distinct_fixture::{
    Publication, distinct_by_key, integral_k_paths, long_rows, object_paths, require_parent,
    retain_proof, uuid,
};
use super::*;
use novarocks_observation_markers::{MV_AGGREGATE_REFRESH_PLANNED, MV_AGGREGATE_SCOPE_RESOLVED};
use serde_json::json;
use std::collections::BTreeSet;

const SOURCE: &str = "aggregate_distinct_present_source";
const RESULT: &str = "aggregate_distinct_present_mv";
const FULL_SOURCE: &str = "system_mv_external.ns.aggregate_distinct_present_source";
const FULL_RESULT: &str = "system_mv_external.ns.aggregate_distinct_present_mv";
const COLD_ROWS: i64 = 196_608;

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let artifact = context.scenario_root().join("distinct-present");
    fs::create_dir(&artifact)?;
    for command in [
        "SET SESSION enable_dynamic_filtering = false".to_owned(),
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {FULL_SOURCE} (k BIGINT, operand BIGINT, ballast VARBINARY) WITH (format_version=3, partitioning=ARRAY['k'])"
        ),
    ] {
        execute(
            context,
            &mut sql,
            "declare an exact identity-partitioned DISTINCT source",
            &command,
        )?;
    }

    let seed_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "seed the cold partition with measurable high-entropy data",
        &format!(
            "INSERT INTO {FULL_SOURCE} SELECT BIGINT '2', BIGINT '21', sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(n)"
        ),
    )?;
    let cold_metadata = load_metadata(context, rest, "ns", SOURCE)?;
    let cold_snapshot = window_snapshot(&cold_metadata)?;
    let cold_events = objects.events();
    let cold = written_files(&cold_events[seed_start..], &cold_metadata)?;
    ensure!(
        !cold.is_empty(),
        "no cold source data file was written through the relay"
    );

    execute(
        context,
        &mut sql,
        "seed four independent historical rows in the future hot partition",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES (BIGINT '1', BIGINT '7', sha512(to_utf8('old-1'))), (BIGINT '1', BIGINT '7', sha512(to_utf8('old-2'))), (BIGINT '1', BIGINT '9', sha512(to_utf8('old-3'))), (BIGINT '1', CAST(NULL AS BIGINT), sha512(to_utf8('old-4')))"
        ),
    )?;
    let source_from = load_metadata(context, rest, "ns", SOURCE)?;
    let from = window_snapshot(&source_from)?;
    require_parent(&source_from, from, cold_snapshot)?;
    let hot_events = objects.events();
    let hot = written_files(&hot_events[cold_events.len()..], &source_from)?;
    ensure!(!hot.is_empty() && hot.is_disjoint(&cold));

    let calibration_start = objects.events().len();
    calibrate(context, &mut sql, objects, &source_from, from, 1, 4, &hot)?;
    calibrate(
        context,
        &mut sql,
        objects,
        &source_from,
        from,
        2,
        COLD_ROWS,
        &cold,
    )?;
    let calibrated_events = objects.events();
    fs::write(
        artifact.join("calibration-s3.json"),
        serde_json::to_vec_pretty(&calibrated_events[calibration_start..])?,
    )?;

    let refresh = format!("REFRESH MATERIALIZED VIEW {FULL_RESULT}");
    execute(
        context,
        &mut sql,
        "declare direct BIGINT grouping and DISTINCT operands",
        &format!(
            "CREATE MATERIALIZED VIEW {FULL_RESULT} AS SELECT k, COUNT(DISTINCT operand) AS n FROM {FULL_SOURCE} GROUP BY k"
        ),
    )?;
    execute(
        context,
        &mut sql,
        "publish the original state and visible result",
        &refresh,
    )?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let s_before = load_metadata(context, rest, "ns", &storage)?;
    let s0 = window_snapshot(&s_before)?;
    let (state, state_uuid) = state_binding(&s_before)?;
    let t_before = load_metadata(context, rest, "ns", &state)?;
    let h = window_snapshot(&t_before)?;
    ensure!(
        uuid(&t_before)? == state_uuid
            && state_window(&t_before, h, uuid(&source_from)?)? == (None, from)
            && publication_points(summary(&s_before, s0)?)? == (h, from)
    );

    let append_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "append a duplicate and a new non-NULL operand in only the hot group",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES (BIGINT '1', BIGINT '7', sha512(to_utf8('new-1'))), (BIGINT '1', BIGINT '11', sha512(to_utf8('new-2')))"
        ),
    )?;
    let source_to = load_metadata(context, rest, "ns", SOURCE)?;
    let to = window_snapshot(&source_to)?;
    require_parent(&source_to, to, from)?;
    ensure!(uuid(&source_from)? == uuid(&source_to)?);
    let appended = written_files(&objects.events()[append_start..], &source_to)?;
    ensure!(!appended.is_empty() && appended.is_disjoint(&cold) && appended.is_disjoint(&hot));

    let explained = mv_text_lines(&query(
        context,
        &mut sql,
        &format!("EXPLAIN {refresh}"),
        "compare the exact hot partition cost with full To",
    )?)?;
    fs::write(
        artifact.join("explain.json"),
        serde_json::to_vec_pretty(&explained)?,
    )?;
    let quoted: Vec<u64> = explained
        .iter()
        .filter_map(|(line,)| {
            line.strip_prefix("Aggregate scoped DISTINCT To scan bytes: Some(")
                .and_then(|value| value.strip_suffix(')'))
                .and_then(|value| value.parse().ok())
        })
        .collect();
    let [quoted_bytes] = quoted.as_slice() else {
        bail!("EXPLAIN did not produce one exact scoped To byte estimate: {explained:?}");
    };
    ensure!(
        *quoted_bytes > 0
            && explained
                .iter()
                .any(|(line,)| line == "MV refresh: AggregateScopedDistinctRepair")
            && explained.iter().any(|(line,)| line
                == "Aggregate scoped DISTINCT To basis: IdentityPartitionSlice { partitions: 1 }")
            && explained
                .iter()
                .all(|(line,)| !line.starts_with("Aggregate scoped DISTINCT candidate excluded:")),
        "the ordinary cost decision did not select a nonempty identity partition slice: {explained:?}"
    );

    let before_log = context.handle().fe_server_info_log()?;
    let object_start = objects.events().len();
    let t_start = proxy.mutation_counts("ns", &state);
    let s_start = proxy.mutation_counts("ns", &storage);
    let outcome = query(
        context,
        &mut sql,
        &refresh,
        "execute nonempty DISTINCT scope with optional RF off",
    );
    let actual_files = objects.events();
    let refresh_trace = &actual_files[object_start..];
    fs::write(
        artifact.join("refresh-s3.json"),
        serde_json::to_vec_pretty(refresh_trace)?,
    )?;
    let after_log = context.handle().fe_server_info_log()?;
    let actual_log = after_log
        .strip_prefix(before_log.as_str())
        .context("the original FE log was replaced during scoped repair")?;
    fs::write(artifact.join("refresh-fe.log"), actual_log)?;
    let outcome = outcome?;
    let successful = data_requests(refresh_trace, &source_to, S3Operation::Get)?;
    let attempted: BTreeSet<_> = refresh_trace
        .iter()
        .filter(|event| event.operation == S3Operation::Get)
        .map(|event| event.object_path.as_str())
        .collect();
    let expected_reads: BTreeSet<_> = hot.union(&appended).map(String::as_str).collect();
    ensure!(
        successful == expected_reads && cold.iter().all(|path| !attempted.contains(path.as_str())),
        "scope must read the calibrated hot old files and the new files, and never fetch calibrated cold history: successful={successful:?}, expected={expected_reads:?}"
    );

    let expected_s0 = format!("Some({s0})");
    let expected_h = format!("Some({h})");
    let plans: Vec<_> = actual_log
        .lines()
        .filter(|line| {
            line.contains(MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(RESULT)
                && strict_replay_marker_field(line, "result_snapshot") == Some(expected_s0.as_str())
                && strict_replay_marker_field(line, "state_snapshot") == Some(expected_h.as_str())
        })
        .collect();
    ensure!(
        plans.len() == 1
            && strict_replay_marker_field(plans[0], "strategy")
                == Some("AggregateScopedDistinctRepair"),
        "actual REFRESH did not use the strategy on the frozen S/T pair: {plans:?}"
    );
    let resolutions: Vec<_> = actual_log
        .lines()
        .filter(|line| line.contains(MV_AGGREGATE_SCOPE_RESOLVED))
        .collect();
    let [resolution] = resolutions.as_slice() else {
        bail!("the exact producer did not close its required Scope once: {resolutions:?}");
    };
    ensure!(
        strict_replay_marker_field(resolution, "present") == Some("true")
            && ["execution_id", "task", "channel"]
                .into_iter()
                .all(|field| strict_replay_marker_field(resolution, field).is_some()),
        "the required scope was not authenticated as Present: {resolution}"
    );

    require_content_commit_count(t_start, proxy.mutation_counts("ns", &state), 1)?;
    require_content_commit_count(s_start, proxy.mutation_counts("ns", &storage), 1)?;
    let t_after = load_metadata(context, rest, "ns", &state)?;
    let s_after = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let t = window_snapshot(&t_after)?;
    let s = window_snapshot(&s_after)?;
    require_parent(&t_after, t, h)?;
    require_parent(&s_after, s, s0)?;
    ensure!(
        state_update(&t_after, t)? == [1]
            && state_window(&t_after, t, uuid(&source_to)?)? == (Some(from), to)
            && uuid(&t_after)? == state_uuid
            && uuid(&s_before)? == uuid(&s_after)?
            && state_binding(&s_after)? == (state.clone(), state_uuid.clone())
            && publication_points(summary(&s_after, s)?)? == (t, to),
        "the refreshed S publication does not freeze the new T and precise source endpoints"
    );

    let bag = [
        vec![TrinoValue::Integer(1), TrinoValue::Integer(3)],
        vec![TrinoValue::Integer(2), TrinoValue::Integer(1)],
    ];
    let visible = query(
        context,
        &mut sql,
        &format!("SELECT k, n FROM {FULL_RESULT} ORDER BY k"),
        "read the newly published complete grouped DISTINCT bag",
    )?;
    let full = query(
        context,
        &mut sql,
        &format!(
            "SELECT k, COUNT(DISTINCT operand) FROM {FULL_SOURCE} FOR VERSION AS OF {to} GROUP BY k ORDER BY k"
        ),
        "compute a rewrite-disabled full query on exact To",
    )?;
    ensure!(visible.rows == bag && full.rows == bag);
    let publication = Publication {
        storage: &storage,
        source_uuid: uuid(&source_to)?,
        state: &state,
        state_uuid: &state_uuid,
        result_uuid: uuid(&s_after)?,
        source_from: from,
        source_to: to,
        state_from: h,
        state_to: t,
        result_from: s0,
        result_to: s,
    };
    let topology_bes = context.handle().be_count();
    fs::write(
        artifact.join("publication.json"),
        serde_json::to_vec_pretty(&json!({
            "worker_process_count": topology_bes, "physical_endpoints": publication,
            "plan": plans, "scope_resolution": resolution, "source_hot_history": hot,
            "source_cold_history": cold, "source_appended": appended, "source_successful_reads": successful,
            "quoted_hot_to_bytes": quoted_bytes, "query_id": outcome.query_id, "pages": outcome.pages,
            "update_count": outcome.update_count, "visible_bag": [[1, 3], [2, 1]],
        }))?,
    )?;
    independent_manifests(
        context,
        fixture,
        &publication,
        &hot,
        &cold,
        &appended,
        *quoted_bytes,
    )?;
    execute(
        context,
        &mut sql,
        "drop the isolated nonempty DISTINCT MV",
        &format!("DROP MATERIALIZED VIEW {FULL_RESULT}"),
    )?;
    ensure!(load_metadata(context, rest, "ns", &state).is_err());
    execute(
        context,
        &mut sql,
        "drop the isolated nonempty DISTINCT source",
        &format!("DROP TABLE {FULL_SOURCE}"),
    )
}

fn calibrate(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    objects: &S3WriteFault,
    metadata: &Value,
    from: i64,
    key: i64,
    rows: i64,
    files: &BTreeSet<String>,
) -> Result<()> {
    let start = objects.events().len();
    let result = query(
        context,
        sql,
        &format!(
            "SELECT SUM(length(ballast)) FROM {FULL_SOURCE} FOR VERSION AS OF {from} WHERE k = BIGINT '{key}'"
        ),
        "calibrate physical GET attribution for one exact historical partition",
    )?;
    ensure!(result.rows == [vec![TrinoValue::Integer(64 * rows)]]);
    let actual = objects.events();
    let reads = data_requests(&actual[start..], metadata, S3Operation::Get)?;
    ensure!(
        files.iter().all(|path| reads.contains(path.as_str())),
        "S3 calibration missed known history for k={key}: expected={files:?}, observed={reads:?}"
    );
    Ok(())
}

fn independent_manifests(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    publication: &Publication<'_>,
    hot: &BTreeSet<String>,
    cold: &BTreeSet<String>,
    appended: &BTreeSet<String>,
    quoted_bytes: u64,
) -> Result<()> {
    retain_proof(context, "distinct-present-manifests", || {
        let tables = publication.open(context, &TableReader::new(fixture), SOURCE)?;
        let source = &tables.source;
        source.require_window(publication.source_to, publication.source_from)?;
        let key = source.long_field("k")?;
        source.long_field("operand")?;
        let history = source.files(publication.source_from)?;
        let to = source.files(publication.source_to)?;
        for (path, file) in history.iter().chain(&to) {
            ensure!(
                file.deletes.is_empty() && file.rows() > 0 && file.bytes() > 0,
                "the calibrated pure append must have positive data files and no deletes: {path}"
            );
        }
        let partition = |files: &Files, value: i64| -> Result<Files> {
            let mut selected = Files::new();
            for (path, file) in files {
                if file.sole_identity(key)? == Cell::Long(value) {
                    selected.insert(path.clone(), file.clone());
                }
            }
            Ok(selected)
        };
        let old_hot = partition(&history, 1)?;
        let old_cold = partition(&history, 2)?;
        let hot_to = partition(&to, 1)?;
        let mut added = to.clone();
        added.retain(|path, _| !history.contains_key(path));
        ensure!(
            !old_hot.is_empty()
                && !old_cold.is_empty()
                && !added.is_empty()
                && old_hot.len() + old_cold.len() == history.len()
                && history.keys().all(|path| to.contains_key(path))
                && added.keys().all(|path| hot_to.contains_key(path)),
            "independent manifests did not prove exact hot and cold history plus a pure hot append"
        );
        ensure!(
            total_rows(old_hot.values()) == 4
                && total_rows(old_cold.values()) == u64::try_from(COLD_ROWS)?
                && total_rows(added.values()) == 2,
            "independent file coordinates disagree with the authored hot/cold row counts"
        );
        let hot_bytes = total_bytes(hot_to.values());
        let cold_bytes = total_bytes(old_cold.values());
        ensure!(
            hot_to.keys().collect::<BTreeSet<_>>() == old_hot.keys().chain(added.keys()).collect()
                && cold_bytes > hot_bytes,
            "the real To cost control must have large omitted history and a complete hot partition"
        );

        const STATE: [&str; 3] = ["_mv_key_0", "_mv_group_count", "_mv_state_0_0"];
        ensure!(
            tables.state.bag(publication.state_from, &STATE)?
                == long_rows(&[[1, 4, 2], [2, COLD_ROWS, 1]])
                && tables.state.bag(publication.state_to, &STATE)?
                    == long_rows(&[[1, 6, 3], [2, COLD_ROWS, 1]]),
            "the physical state did not preserve cold keys and repair the exact hot state"
        );
        for (from, result, expected) in [
            (
                publication.source_from,
                publication.result_from,
                [[1, 2], [2, 1]],
            ),
            (
                publication.source_to,
                publication.result_to,
                [[1, 3], [2, 1]],
            ),
        ] {
            let visible = tables.result.bag(result, &["k", "n"])?;
            ensure!(
                visible == distinct_by_key(source, from)? && visible == long_rows(&expected),
                "the grouped bag at {result} differs from the full source at {from}: {visible:?}"
            );
        }

        let proved_hot = object_paths(old_hot.keys())?;
        let proved_cold = object_paths(old_cold.keys())?;
        let proved_appended = object_paths(added.keys())?;
        ensure!(
            integral_k_paths(&proved_hot) == integral_k_paths(hot)
                && integral_k_paths(&proved_cold) == integral_k_paths(cold)
                && integral_k_paths(&proved_appended) == integral_k_paths(appended)
                && hot_bytes == quoted_bytes,
            "the exact To quote {quoted_bytes} or file calibration disagrees with the pinned manifests: hot {hot_bytes} {proved_hot:?}, cold {proved_cold:?}, appended {proved_appended:?}"
        );
        Ok((
            (),
            json!({
                "publication": publication, "hot_history": proved_hot, "cold_history": proved_cold,
                "appended": proved_appended, "hot_to_bytes": hot_bytes, "cold_bytes": cold_bytes,
                "full_to_bytes": total_bytes(to.values()),
            }),
        ))
    })
}
