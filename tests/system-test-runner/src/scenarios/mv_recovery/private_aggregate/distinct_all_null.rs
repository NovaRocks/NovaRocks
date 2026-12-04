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

use super::distinct_fixture::{
    Publication, manifest_paths, require_parent, run_manifest_oracle, uuid,
};
use super::*;
use novarocks_failpoint::observation_marker::{
    MV_AGGREGATE_REFRESH_PLANNED, MV_AGGREGATE_SCOPE_RESOLVED,
};
use serde_json::json;
use std::collections::BTreeSet;

const SOURCE: &str = "aggregate_distinct_null_source";
const RESULT: &str = "aggregate_distinct_null_mv";
const FULL_SOURCE: &str = "system_mv_external.ns.aggregate_distinct_null_source";
const FULL_RESULT: &str = "system_mv_external.ns.aggregate_distinct_null_mv";
const COLD_ROWS: i64 = 196_608;

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    for command in [
        "SET SESSION enable_dynamic_filtering = false".to_owned(),
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {FULL_SOURCE} (k BIGINT, operand BIGINT, ballast VARBINARY) WITH (format_version=3)"
        ),
    ] {
        execute(
            context,
            &mut sql,
            "declare the all-NULL scoped DISTINCT replica",
            &command,
        )?;
    }
    let historical_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "seed independently measurable source history",
        &format!(
            "INSERT INTO {FULL_SOURCE} SELECT CASE WHEN mod(n, 2)=0 THEN CAST(NULL AS BIGINT) ELSE BIGINT '1' END, CAST(NULL AS BIGINT), sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(n)"
        ),
    )?;
    let source_from = load_metadata(context, rest, "ns", SOURCE)?;
    let from = window_snapshot(&source_from)?;
    let historical = written_files(&objects.events()[historical_start..], &source_from)?;
    ensure!(!historical.is_empty());
    let positive_offset = objects.events().len();
    let calibrated = query(
        context,
        &mut sql,
        &format!("SELECT SUM(length(ballast)) FROM {FULL_SOURCE} FOR VERSION AS OF {from}"),
        "calibrate reads of every actual history file through the native S3 relay",
    )?;
    ensure!(calibrated.rows == [vec![TrinoValue::Integer(64 * COLD_ROWS)]]);
    let actual_history = objects.events();
    let calibration_reads = data_requests(
        &actual_history[positive_offset..],
        &source_from,
        S3Operation::Get,
    )?;
    ensure!(
        historical
            .iter()
            .all(|file| calibration_reads.contains(file.as_str()))
    );
    let refresh = format!("REFRESH MATERIALIZED VIEW {FULL_RESULT}");
    execute(
        context,
        &mut sql,
        "declare a direct COUNT(DISTINCT BIGINT) operand and nullable key",
        &format!(
            "CREATE MATERIALIZED VIEW {FULL_RESULT} AS SELECT k, COUNT(DISTINCT operand) AS n FROM {FULL_SOURCE} GROUP BY k"
        ),
    )?;
    execute(
        context,
        &mut sql,
        "publish the cold all-NULL state and result",
        &refresh,
    )?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let s_before = load_metadata(context, rest, "ns", &storage)?;
    let s0 = window_snapshot(&s_before)?;
    let (state, state_uuid) = state_binding(&s_before)?;
    let t_before = load_metadata(context, rest, "ns", &state)?;
    let h = window_snapshot(&t_before)?;
    ensure!(
        state_window(&t_before, h, uuid(&source_from)?)? == (None, from)
            && publication_points(summary(&s_before, s0)?)? == (h, from)
    );

    let append_offset = objects.events().len();
    execute(
        context,
        &mut sql,
        "append one NULL operand to the original NULL-key group",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES (NULL, NULL, sha512(to_utf8('new-null-operand')))"
        ),
    )?;
    let source_to = load_metadata(context, rest, "ns", SOURCE)?;
    let to = window_snapshot(&source_to)?;
    require_parent(&source_to, to, from)?;
    let appended = written_files(&objects.events()[append_offset..], &source_to)?;
    ensure!(!appended.is_empty() && appended.is_disjoint(&historical));
    let explained = mv_text_lines(&query(
        context,
        &mut sql,
        &format!("EXPLAIN {refresh}"),
        "compare the ordinary scoped DISTINCT cost with full To",
    )?)?;
    ensure!(
        explained
            .iter()
            .any(|(line,)| line == "MV refresh: AggregateScopedDistinctRepair")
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
        "an ordinary all-NULL append did not qualify the exact scoped repair: {explained:?}"
    );

    let before_log = context.handle().fe_server_info_log()?;
    let object_start = objects.events().len();
    let t_start = proxy.mutation_counts("ns", &state);
    let s_start = proxy.mutation_counts("ns", &storage);
    let outcome = query(
        context,
        &mut sql,
        &refresh,
        "run native scoped DISTINCT under ordinary cost selection and optional RF off",
    )?;
    let actual_files = objects.events();
    let observed_reads =
        data_requests(&actual_files[object_start..], &source_to, S3Operation::Get)?;
    let attempted_reads: BTreeSet<_> = actual_files[object_start..]
        .iter()
        .filter(|event| event.operation == S3Operation::Get)
        .map(|event| event.object_path.as_str())
        .collect();
    ensure!(
        observed_reads
            .iter()
            .copied()
            .eq(appended.iter().map(String::as_str))
            && historical
                .iter()
                .all(|file| !attempted_reads.contains(file.as_str())),
        "scoped refresh did not consume exactly the independent appended source files: {observed_reads:?}"
    );
    let after_log = context.handle().fe_server_info_log()?;
    let actual_log = after_log
        .strip_prefix(before_log.as_str())
        .context("the original FE log was replaced during scoped repair")?;
    let plans: Vec<_> = actual_log
        .lines()
        .filter(|line| {
            line.contains(MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(RESULT)
                && strict_replay_marker_field(line, "result_snapshot")
                    == Some(format!("Some({s0})").as_str())
                && strict_replay_marker_field(line, "state_snapshot")
                    == Some(format!("Some({h})").as_str())
        })
        .collect();
    ensure!(
        plans.len() == 1
            && strict_replay_marker_field(plans[0], "strategy")
                == Some("AggregateScopedDistinctRepair")
    );
    let closures: Vec<_> = actual_log
        .lines()
        .filter(|line| line.contains(MV_AGGREGATE_SCOPE_RESOLVED))
        .collect();
    let executions: BTreeSet<_> = closures
        .iter()
        .filter_map(|line| strict_replay_marker_field(line, "execution_id"))
        .collect();
    let channels: BTreeSet<_> = closures
        .iter()
        .filter_map(|line| strict_replay_marker_field(line, "channel"))
        .collect();
    let tasks: BTreeSet<_> = closures
        .iter()
        .filter_map(|line| strict_replay_marker_field(line, "task"))
        .collect();
    ensure!(
        !closures.is_empty()
            && executions.len() == 1
            && channels.len() == 1
            && tasks.len() == closures.len()
            && closures
                .iter()
                .all(|line| strict_replay_marker_field(line, "present") == Some("false")),
        "the required native scope did not close cleanly as empty on every observed receiver: {closures:?}"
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
            && state_window(&t_after, t, uuid(&source_from)?)? == (Some(from), to)
            && t_before["table-uuid"] == t_after["table-uuid"]
            && state_binding(&s_after)? == (state.clone(), state_uuid.clone())
            && publication_points(summary(&s_after, s)?)? == (t, to)
    );
    let bag = [
        vec![TrinoValue::Null, TrinoValue::Integer(0)],
        vec![TrinoValue::Integer(1), TrinoValue::Integer(0)],
    ];
    let published = query(
        context,
        &mut sql,
        &format!("SELECT k, n FROM {FULL_RESULT} ORDER BY k NULLS FIRST"),
        "read the published complete DISTINCT bag",
    )?;
    let independent = query(
        context,
        &mut sql,
        &format!(
            "SELECT k, COUNT(DISTINCT operand) FROM {FULL_SOURCE} FOR VERSION AS OF {to} GROUP BY k ORDER BY k NULLS FIRST"
        ),
        "compute the same DISTINCT SQL without rewrite at exact To",
    )?;
    ensure!(published.rows == independent.rows && published.rows == bag);
    let proof = Publication {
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
    independent_manifests(context, fixture, &proof, &historical, &appended)?;
    fs::write(
        context
            .scenario_root()
            .join("distinct-all-null-native.json"),
        serde_json::to_vec_pretty(&json!({
            "physical_endpoints": proof, "explain": explained, "actual_plan": plans, "required_empty": closures,
            "source_historical_files": historical, "source_appended_files": appended, "source_actual_reads": observed_reads,
            "actual_object_trace": &actual_files[object_start..], "query_id": outcome.query_id, "pages": outcome.pages,
            "update_count": outcome.update_count, "visible_bag": [[null, 0], [1, 0]],
        }))?,
    )?;
    execute(
        context,
        &mut sql,
        "drop the isolated all-NULL MV",
        &format!("DROP MATERIALIZED VIEW {FULL_RESULT}"),
    )?;
    ensure!(load_metadata(context, rest, "ns", &state).is_err());
    execute(
        context,
        &mut sql,
        "drop the isolated all-NULL source",
        &format!("DROP TABLE {FULL_SOURCE}"),
    )
}

fn independent_manifests(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    publication: &Publication<'_>,
    historical: &BTreeSet<String>,
    appended: &BTreeSet<String>,
) -> Result<()> {
    let scala = publication
        .render(include_str!("distinct_all_null.scala"))?
        .replace("__COLD_ROWS__", &COLD_ROWS.to_string());
    run_manifest_oracle(
        context,
        fixture,
        "distinct-all-null-manifests",
        &scala,
        |stdout| {
            let spark_history = manifest_paths(stdout, "MV_DISTINCT_NULL_HISTORY_FILE ")?;
            let spark_appended = manifest_paths(stdout, "MV_DISTINCT_NULL_APPENDED_FILE ")?;
            let witnesses: Vec<_> = stdout
                .lines()
                .map(str::trim)
                .filter(|line| line.starts_with("MV_DISTINCT_NULL_MANIFEST_PROVED "))
                .collect();
            ensure!(
                witnesses.len() == 1 && &spark_history == historical && &spark_appended == appended,
                "Spark did not independently prove complete NULL coverage and the exact native files"
            );
            Ok((
                (),
                json!({"witnesses": witnesses, "historical": spark_history, "appended": spark_appended}),
            ))
        },
    )
}
