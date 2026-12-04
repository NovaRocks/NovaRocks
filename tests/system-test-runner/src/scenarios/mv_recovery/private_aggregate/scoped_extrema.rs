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
    Publication, integral_k_paths, manifest_paths, require_parent, run_manifest_oracle, uuid,
};
use super::*;
use novarocks_failpoint::observation_marker::{
    MV_AGGREGATE_REFRESH_PLANNED, MV_AGGREGATE_SCOPE_RESOLVED,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const SOURCE: &str = "aggregate_extrema_source";
const FULL_SOURCE: &str = "system_mv_external.ns.aggregate_extrema_source";
const STRATEGY: &str = "AggregateScopedExtremaRepair";
const COLD_ROWS: i64 = 196_608;

#[derive(Clone, Copy)]
struct Case {
    function: &'static str,
    result: &'static str,
    old_value: i64,
    surviving: i64,
}
const CASES: [Case; 2] = [
    Case {
        function: "MIN",
        result: "aggregate_scoped_min_mv",
        old_value: 0,
        surviving: 11,
    },
    Case {
        function: "MAX",
        result: "aggregate_scoped_max_mv",
        old_value: 100,
        surviving: 90,
    },
];

impl Case {
    fn qualified(self) -> String {
        format!("system_mv_external.ns.{}", self.result)
    }
    fn refresh(self) -> String {
        format!("REFRESH MATERIALIZED VIEW {}", self.qualified())
    }
}

struct Initial {
    case: Case,
    storage: String,
    state: String,
    state_uuid: String,
    result_uuid: String,
    h: i64,
    s0: i64,
}

struct Published {
    initial: Initial,
    t: i64,
    s: i64,
    to_bytes: u64,
}

#[derive(Default)]
struct Files {
    cold: BTreeSet<String>,
    surviving: BTreeSet<String>,
    retired: BTreeSet<String>,
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let artifact = context.scenario_root().join("scoped-extrema-native");
    fs::create_dir(&artifact)?;
    for command in [
        "SET SESSION enable_dynamic_filtering = false".to_owned(),
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {FULL_SOURCE} (k BIGINT NOT NULL, id BIGINT NOT NULL, operand BIGINT, ballast VARBINARY) WITH (format_version=3, partitioning=ARRAY['k'])"
        ),
    ] {
        execute(
            context,
            &mut sql,
            "declare the direct BIGINT extrema source",
            &command,
        )?;
    }

    let seeds = [
        (
            "write large calibrated data in unchanged cold k=2",
            format!(
                "INSERT INTO {FULL_SOURCE} SELECT BIGINT '2', n + BIGINT '1000', BIGINT '50', sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(n)"
            ),
        ),
        (
            "write all four hot rows, including both unique witnesses, in one data file",
            format!(
                "INSERT INTO {FULL_SOURCE} VALUES (BIGINT '1', BIGINT '200', BIGINT '11', sha512(to_utf8('survivor-1'))), (BIGINT '1', BIGINT '201', BIGINT '90', sha512(to_utf8('survivor-2'))), (BIGINT '1', BIGINT '100', BIGINT '0', sha512(to_utf8('witness-1'))), (BIGINT '1', BIGINT '100', BIGINT '100', sha512(to_utf8('witness-2')))"
            ),
        ),
    ];
    let mut written = Vec::new();
    for (label, command) in seeds {
        let before = objects.events().len();
        execute(context, &mut sql, label, &command)?;
        let metadata = load_metadata(context, rest, "ns", SOURCE)?;
        written.push(written_files(&objects.events()[before..], &metadata)?);
    }
    let [cold, retired]: [BTreeSet<_>; 2] =
        written.try_into().expect("two independent source writes");
    let mut files = Files {
        cold,
        retired,
        ..Default::default()
    };
    ensure!(
        !files.cold.is_empty()
            && files.retired.len() == 1
            && files.cold.is_disjoint(&files.retired),
        "the native fixture needs one exact complete hot file and distinct cold files"
    );
    let source_from = load_metadata(context, rest, "ns", SOURCE)?;
    let from = window_snapshot(&source_from)?;
    let calibration_start = objects.events().len();
    for (key, rows, expected) in [
        (1, 4, files.retired.iter().map(String::as_str).collect()),
        (
            2,
            COLD_ROWS,
            files
                .cold
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
        ),
    ] {
        let start = objects.events().len();
        let calibrated = query(
            context,
            &mut sql,
            &format!(
                "SELECT SUM(length(ballast)) FROM {FULL_SOURCE} FOR VERSION AS OF {from} WHERE k=BIGINT '{key}'"
            ),
            "calibrate native object GETs for one exact historical partition",
        )?;
        ensure!(calibrated.rows == [vec![TrinoValue::Integer(64 * rows)]]);
        let actual = objects.events();
        let reads = data_requests(&actual[start..], &source_from, S3Operation::Get)?;
        ensure!(
            expected.is_subset(&reads),
            "native S3 calibration missed known history for k={key}: expected={expected:?}, observed={reads:?}"
        );
    }
    fs::write(
        artifact.join("calibration-s3.json"),
        serde_json::to_vec_pretty(&objects.events()[calibration_start..])?,
    )?;

    // The scoped native SQL author currently admits one original extrema call per view.
    let mut initial = Vec::new();
    for case in CASES {
        execute(
            context,
            &mut sql,
            "create one exact private integral extremum",
            &format!(
                "CREATE MATERIALIZED VIEW {} AS SELECT k, {}(operand) AS n FROM {FULL_SOURCE} GROUP BY k",
                case.qualified(),
                case.function
            ),
        )?;
        execute(
            context,
            &mut sql,
            "publish the original extremum witnesses",
            &case.refresh(),
        )?;
        let storage = current_mv_storage_name(context, rest, "ns", case.result)?;
        let result = load_metadata(context, rest, "ns", &storage)?;
        let s0 = window_snapshot(&result)?;
        let (state, state_uuid) = state_binding(&result)?;
        let t_before = load_metadata(context, rest, "ns", &state)?;
        let h = window_snapshot(&t_before)?;
        ensure!(
            uuid(&t_before)? == state_uuid
                && state_window(&t_before, h, uuid(&source_from)?)? == (None, from)
                && publication_points(summary(&result, s0)?)? == (h, from)
        );
        initial.push(Initial {
            case,
            storage,
            state,
            state_uuid,
            result_uuid: uuid(&result)?.to_owned(),
            h,
            s0,
        });
    }

    let removal_start = objects.events().len();
    let removed = query(
        context,
        &mut sql,
        &format!("DELETE FROM {FULL_SOURCE} WHERE k=BIGINT '1'"),
        "remove the complete file that held both original extrema",
    )?;
    ensure!(removed.update_count == Some(4));
    let removed_metadata = load_metadata(context, rest, "ns", SOURCE)?;
    let removed_head = window_snapshot(&removed_metadata)?;
    require_parent(&removed_metadata, removed_head, from)?;
    let removal_events = objects.events();
    ensure!(
        written_files(&removal_events[removal_start..], &removed_metadata)?.is_empty(),
        "the identity metadata DELETE must remove the complete hot file"
    );
    let deletion = summary(&removed_metadata, removed_head)?;
    ensure!(
        deletion["operation"].as_str() == Some("delete")
            && deletion["deleted-data-files"].as_str() == Some("1")
            && deletion["deleted-records"].as_str() == Some("4")
            && zero_or_absent(deletion, "added-delete-files"),
        "the original commit did not establish an exact removed-file partition window: {deletion:?}"
    );
    let replacement_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "restore only the two surviving hot rows as a replacement file in the same From to To window",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES (BIGINT '1', BIGINT '200', BIGINT '11', sha512(to_utf8('survivor-1'))), (BIGINT '1', BIGINT '201', BIGINT '90', sha512(to_utf8('survivor-2')))"
        ),
    )?;
    let source_to = load_metadata(context, rest, "ns", SOURCE)?;
    let to = window_snapshot(&source_to)?;
    require_parent(&source_to, to, removed_head)?;
    ensure!(
        uuid(&source_from)? == uuid(&source_to)? && uuid(&source_from)? == uuid(&removed_metadata)?
    );
    let replacement_events = objects.events();
    files.surviving = written_files(&replacement_events[replacement_start..], &source_to)?;
    ensure!(
        files.surviving.len() == 1
            && files.surviving.is_disjoint(&files.retired)
            && files.surviving.is_disjoint(&files.cold),
        "the two restored rows need exactly one new, independently mutable hot file"
    );
    let replacement = summary(&source_to, to)?;
    ensure!(
        replacement["operation"].as_str() == Some("append")
            && replacement["added-data-files"].as_str() == Some("1")
            && replacement["added-records"].as_str() == Some("2")
            && zero_or_absent(replacement, "added-delete-files"),
        "the complete hot file replacement did not restore exactly the intended rows: {replacement:?}"
    );
    fs::write(
        artifact.join("whole-file-replacement.json"),
        serde_json::to_vec_pretty(&json!({
            "source_from": from, "source_after_remove": removed_head, "source_to": to,
            "removal": deletion, "replacement": replacement, "removed_file": files.retired,
            "replacement_file": files.surviving, "actual_object_trace": &replacement_events[removal_start..],
        }))?,
    )?;

    let mut published = Vec::new();
    for prior in initial {
        published.push(refresh(
            context, &mut sql, fixture, proxy, objects, &artifact, &source_to, from, to, &files,
            prior,
        )?);
    }

    // A second independent window mutates a row within the surviving data file.
    // The current change impact only has a row-delete flag and cannot cover this slice.
    let dv = query(
        context,
        &mut sql,
        &format!("DELETE FROM {FULL_SOURCE} WHERE k=BIGINT '1' AND id=BIGINT '200'"),
        "withdraw one row from the retained hot file to publish a real delete vector",
    )?;
    ensure!(dv.update_count == Some(1));
    let dv_metadata = load_metadata(context, rest, "ns", SOURCE)?;
    let dv_to = window_snapshot(&dv_metadata)?;
    require_parent(&dv_metadata, dv_to, to)?;
    let dv_summary = summary(&dv_metadata, dv_to)?;
    ensure!(
        zero_or_absent(dv_summary, "deleted-data-files")
            && zero_or_absent(dv_summary, "added-data-files")
            && dv_summary["added-delete-files"]
                .as_str()
                .and_then(|value| value.parse::<u64>().ok())
                .is_some_and(|count| count > 0),
        "the negative control must change the retained file's actual DV closure: {dv_summary:?}"
    );
    let mut dv_plans = BTreeMap::new();
    for item in &published {
        let lines = mv_text_lines(&query(
            context,
            &mut sql,
            &format!("EXPLAIN {}", item.initial.case.refresh()),
            "confirm a row-delete closure does not receive an exact identity To slice",
        )?)?;
        ensure!(
            lines
                .iter()
                .any(|(line,)| line == "Aggregate scoped MIN/MAX To basis: FullManifest")
                && lines.iter().all(|(line,)| !line
                    .starts_with("Aggregate scoped MIN/MAX To basis: IdentityPartitionSlice")),
            "a boolean-only retained-file DV change acquired a false exact slice: {lines:?}"
        );
        dv_plans.insert(item.initial.case.function, lines);
    }
    fs::write(
        artifact.join("dv-no-slice.json"),
        serde_json::to_vec_pretty(
            &json!({"source_from": to, "source_to": dv_to, "summary": dv_summary, "explain": dv_plans}),
        )?,
    )?;

    independent_oracle(
        context,
        fixture,
        uuid(&source_to)?,
        from,
        removed_head,
        to,
        dv_to,
        &files,
        &published,
    )?;

    for item in &published {
        execute(
            context,
            &mut sql,
            "drop the independent scoped extremum MV",
            &format!("DROP MATERIALIZED VIEW {}", item.initial.case.qualified()),
        )?;
        ensure!(load_metadata(context, rest, "ns", &item.initial.state).is_err());
    }
    execute(
        context,
        &mut sql,
        "drop the scoped extrema source",
        &format!("DROP TABLE {FULL_SOURCE}"),
    )
}

fn zero_or_absent(summary: &Value, key: &str) -> bool {
    summary
        .get(key)
        .is_none_or(|value| value.as_str() == Some("0"))
}

#[allow(clippy::too_many_arguments)]
fn refresh(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
    artifact: &Path,
    source: &Value,
    from: i64,
    to: i64,
    files: &Files,
    initial: Initial,
) -> Result<Published> {
    let case = initial.case;
    let rest = fixture.rest_uri();
    let artifact = artifact.join(case.function.to_ascii_lowercase());
    fs::create_dir(&artifact)?;
    let statement = case.refresh();
    let explained = mv_text_lines(&query(
        context,
        sql,
        &format!("EXPLAIN {statement}"),
        "prove the ordinary planner selected a nonempty extrema repair",
    )?)?;
    fs::write(
        artifact.join("explain.json"),
        serde_json::to_vec_pretty(&explained)?,
    )?;
    let bytes: Vec<u64> = explained
        .iter()
        .filter_map(|(line,)| {
            line.strip_prefix("Aggregate scoped MIN/MAX To scan bytes: Some(")
                .and_then(|value| value.strip_suffix(')'))
                .and_then(|value| value.parse().ok())
        })
        .collect();
    let [to_bytes] = bytes.as_slice() else {
        bail!("no unique scoped extrema To quote: {explained:?}");
    };
    ensure!(
        *to_bytes > 0
            && explained
                .iter()
                .any(|(line,)| line == &format!("MV refresh: {STRATEGY}"))
            && explained.iter().any(|(line,)| line
                == "Aggregate scoped MIN/MAX To basis: IdentityPartitionSlice { partitions: 1 }")
            && explained
                .iter()
                .all(|(line,)| !line.starts_with("Aggregate scoped MIN/MAX candidate excluded:")),
        "ordinary cost did not choose the exact hot extrema slice: {explained:?}"
    );

    let before_log = context.handle().fe_server_info_log()?;
    let object_start = objects.events().len();
    let t_start = proxy.mutation_counts("ns", &initial.state);
    let s_start = proxy.mutation_counts("ns", &initial.storage);
    let outcome = query(
        context,
        sql,
        &statement,
        "repair exhausted extrema through the native scope",
    );
    let events = objects.events();
    let trace = &events[object_start..];
    fs::write(
        artifact.join("refresh-s3.json"),
        serde_json::to_vec_pretty(trace)?,
    )?;
    let after_log = context.handle().fe_server_info_log()?;
    let actual_log = after_log
        .strip_prefix(before_log.as_str())
        .context("FE log replaced during scoped extrema")?;
    fs::write(artifact.join("refresh-fe.log"), actual_log)?;
    let outcome = outcome?;
    let reads = data_requests(trace, source, S3Operation::Get)?;
    let attempted: BTreeSet<_> = trace
        .iter()
        .filter(|event| event.operation == S3Operation::Get)
        .map(|event| event.object_path.as_str())
        .collect();
    ensure!(
        reads
            == files
                .surviving
                .union(&files.retired)
                .map(String::as_str)
                .collect::<BTreeSet<_>>()
            && files
                .cold
                .iter()
                .all(|file| !attempted.contains(file.as_str())),
        "scope must read the old E file and the replacement hot To file, with no cold file GET: {reads:?}"
    );
    let previous_s = format!("Some({})", initial.s0);
    let previous_t = format!("Some({})", initial.h);
    let plans: Vec<_> = actual_log
        .lines()
        .filter(|line| {
            line.contains(MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(case.result)
                && strict_replay_marker_field(line, "result_snapshot") == Some(previous_s.as_str())
                && strict_replay_marker_field(line, "state_snapshot") == Some(previous_t.as_str())
        })
        .collect();
    let resolutions: Vec<_> = actual_log
        .lines()
        .filter(|line| line.contains(MV_AGGREGATE_SCOPE_RESOLVED))
        .collect();
    let ([plan], [resolution]) = (plans.as_slice(), resolutions.as_slice()) else {
        bail!("native run did not publish exactly one scoped plan and one producer closure");
    };
    ensure!(
        strict_replay_marker_field(plan, "strategy") == Some(STRATEGY)
            && strict_replay_marker_field(resolution, "present") == Some("true")
            && ["execution_id", "task", "channel"]
                .into_iter()
                .all(|field| strict_replay_marker_field(resolution, field).is_some()),
        "actual native extrema execution did not prove the exact nonempty R: {plan} {resolution}"
    );
    require_content_commit_count(t_start, proxy.mutation_counts("ns", &initial.state), 1)?;
    require_content_commit_count(s_start, proxy.mutation_counts("ns", &initial.storage), 1)?;
    let t_after = load_metadata(context, rest, "ns", &initial.state)?;
    let s_after = load_metadata(context, rest, "ns", &initial.storage)?;
    let t = window_snapshot(&t_after)?;
    let s = window_snapshot(&s_after)?;
    require_parent(&t_after, t, initial.h)?;
    require_parent(&s_after, s, initial.s0)?;
    ensure!(
        uuid(&t_after)? == initial.state_uuid
            && uuid(&s_after)? == initial.result_uuid
            && state_binding(&s_after)? == (initial.state.clone(), initial.state_uuid.clone())
            && state_update(&t_after, t)? == [1]
            && state_window(&t_after, t, uuid(source)?)? == (Some(from), to)
            && publication_points(summary(&s_after, s)?)? == (t, to)
    );
    let visible = query(
        context,
        sql,
        &format!("SELECT k, n FROM {} ORDER BY k", case.qualified()),
        "read the published complete extrema bag",
    )?;
    let full = query(
        context,
        sql,
        &format!(
            "SELECT k, {}(operand) FROM {FULL_SOURCE} FOR VERSION AS OF {to} GROUP BY k ORDER BY k",
            case.function
        ),
        "compute the same value in an independent rewrite-disabled native full To query",
    )?;
    let known = [
        vec![TrinoValue::Integer(1), TrinoValue::Integer(case.surviving)],
        vec![TrinoValue::Integer(2), TrinoValue::Integer(50)],
    ];
    ensure!(visible.rows == known && full.rows == known);
    let backend_process_count = context.handle().be_count();
    fs::write(
        artifact.join("publication.json"),
        serde_json::to_vec_pretty(&json!({
            "backend_process_count": backend_process_count, "function": case.function,
            "source_uuid": uuid(source)?, "source_from": from, "source_to": to,
            "t_uuid": initial.state_uuid, "t_from": initial.h, "t_to": t,
            "s_uuid": initial.result_uuid, "s_from": initial.s0, "s_to": s, "p": [t, to],
            "plan": plan, "scope": resolution, "native_reads": reads,
            "cold_files": files.cold, "removed_files": files.retired, "replacement_hot_files": files.surviving,
            "query_id": outcome.query_id, "pages": outcome.pages, "to_bytes": to_bytes,
            "visible_bag": [[1, case.surviving], [2, 50]],
        }))?,
    )?;
    Ok(Published {
        initial,
        t,
        s,
        to_bytes: *to_bytes,
    })
}

#[allow(clippy::too_many_arguments)]
fn independent_oracle(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    source_uuid: &str,
    source_from: i64,
    removed_head: i64,
    source_to: i64,
    dv_to: i64,
    files: &Files,
    published: &[Published],
) -> Result<()> {
    let mut sections = Vec::new();
    for item in published {
        let initial = &item.initial;
        let publication = Publication {
            storage: &initial.storage,
            source_uuid,
            state: &initial.state,
            state_uuid: &initial.state_uuid,
            result_uuid: &initial.result_uuid,
            source_from,
            source_to,
            state_from: initial.h,
            state_to: item.t,
            result_from: initial.s0,
            result_to: item.s,
        };
        sections.push(
            publication
                .render(include_str!("scoped_extrema.scala"))?
                .replace("__FUNCTION__", initial.case.function)
                .replace("__DV_TO__", &dv_to.to_string())
                .replace("__REMOVE_HEAD__", &removed_head.to_string())
                .replace("__OLD__", &initial.case.old_value.to_string())
                .replace("__SURVIVING__", &initial.case.surviving.to_string())
                .replace("__COLD_ROWS__", &COLD_ROWS.to_string()),
        );
    }
    run_manifest_oracle(
        context,
        fixture,
        "scoped-extrema-manifests",
        &sections.join("\n"),
        |stdout| {
            let mut evidence = BTreeMap::new();
            for item in published {
                let function = item.initial.case.function;
                let removed = manifest_paths(stdout, &format!("MV_EXTREMA_{function}_REMOVED "))?;
                let surviving =
                    manifest_paths(stdout, &format!("MV_EXTREMA_{function}_SURVIVING "))?;
                let cold = manifest_paths(stdout, &format!("MV_EXTREMA_{function}_COLD "))?;
                let marker = format!("MV_EXTREMA_{function}_PROVED ");
                let witnesses: Vec<_> = stdout
                    .lines()
                    .map(str::trim)
                    .filter(|line| line.starts_with(&marker))
                    .collect();
                let [witness] = witnesses.as_slice() else {
                    bail!("missing exact independent {function} manifest witness");
                };
                let hot_bytes = strict_replay_marker_field(witness, "hot_to_bytes")
                    .context("missing Spark hot To byte quote")?
                    .parse::<u64>()?;
                ensure!(
                    integral_k_paths(&removed) == integral_k_paths(&files.retired)
                        && integral_k_paths(&surviving) == integral_k_paths(&files.surviving)
                        && integral_k_paths(&cold) == integral_k_paths(&files.cold)
                        && hot_bytes == item.to_bytes,
                    "Spark physical file proof differs from native relay or scoped quote: {witness}",
                );
                evidence.insert(function, json!({"witness": witness, "removed": removed, "surviving": surviving, "cold": cold}));
            }
            Ok(((), json!(evidence)))
        },
    )
}
