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

use super::super::physical_table::{
    self, Cell, PhysicalTable, TableReader, total_bytes, total_rows,
};
use super::distinct_fixture::{
    PhysicalPublication, Publication, integral_k_paths, long_rows, object_paths, require_parent,
    retain_proof, uuid,
};
use super::*;
use novarocks_observation_markers::{MV_AGGREGATE_REFRESH_PLANNED, MV_AGGREGATE_SCOPE_RESOLVED};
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
    let artifact = context.scenario_root().join("scoped-extrema");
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
        "the fixture needs one exact complete hot file and distinct cold files"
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
            "calibrate object GETs for one exact historical partition",
        )?;
        ensure!(calibrated.rows == [vec![TrinoValue::Integer(64 * rows)]]);
        let actual = objects.events();
        let reads = data_requests(&actual[start..], &source_from, S3Operation::Get)?;
        ensure!(
            expected.is_subset(&reads),
            "S3 calibration missed known history for k={key}: expected={expected:?}, observed={reads:?}"
        );
    }
    fs::write(
        artifact.join("calibration-s3.json"),
        serde_json::to_vec_pretty(&objects.events()[calibration_start..])?,
    )?;

    // The scoped SQL author currently admits one original extrema call per view.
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

    super::binding::reorder(context, rest, SOURCE, "operand")?;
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
        "repair exhausted extrema through the scope",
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
        bail!("run did not publish exactly one scoped plan and one producer closure");
    };
    ensure!(
        strict_replay_marker_field(plan, "strategy") == Some(STRATEGY)
            && strict_replay_marker_field(resolution, "present") == Some("true")
            && ["execution_id", "task", "channel"]
                .into_iter()
                .all(|field| strict_replay_marker_field(resolution, field).is_some()),
        "actual extrema execution did not prove the exact nonempty R: {plan} {resolution}"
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
        "compute the same value in an independent rewrite-disabled full To query",
    )?;
    let known = [
        vec![TrinoValue::Integer(1), TrinoValue::Integer(case.surviving)],
        vec![TrinoValue::Integer(2), TrinoValue::Integer(50)],
    ];
    ensure!(visible.rows == known && full.rows == known);
    let worker_process_count = context.handle().be_count();
    fs::write(
        artifact.join("publication.json"),
        serde_json::to_vec_pretty(&json!({
            "worker_process_count": worker_process_count, "function": case.function,
            "source_uuid": uuid(source)?, "source_from": from, "source_to": to,
            "t_uuid": initial.state_uuid, "t_from": initial.h, "t_to": t,
            "s_uuid": initial.result_uuid, "s_from": initial.s0, "s_to": s, "p": [t, to],
            "plan": plan, "scope": resolution, "reads": reads,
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
    let tables = TableReader::new(fixture);
    retain_proof(context, "scoped-extrema-manifests", || {
        let mut evidence = BTreeMap::new();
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
            let physical = publication.open(context, &tables, SOURCE)?;
            let proof = prove_one(&physical, &publication, removed_head, dv_to, files, item)
                .with_context(|| format!("prove {}", initial.case.function))?;
            evidence.insert(initial.case.function, proof);
        }
        Ok(((), json!(evidence)))
    })
}

fn prove_one(
    tables: &PhysicalPublication,
    publication: &Publication<'_>,
    removed_head: i64,
    dv_to: i64,
    files: &Files,
    item: &Published,
) -> Result<Value> {
    let source = &tables.source;
    source.require_window(dv_to, publication.source_to)?;
    source.require_parent(publication.source_to, removed_head)?;
    source.require_parent(removed_head, publication.source_from)?;
    let key = source.long_field("k")?;
    source.long_field("operand")?;
    let partition = |files: &physical_table::Files, value: i64| -> Result<physical_table::Files> {
        let mut selected = physical_table::Files::new();
        for (path, file) in files {
            if file.sole_identity(key)? == Cell::Long(value) {
                selected.insert(path.clone(), file.clone());
            }
        }
        Ok(selected)
    };
    let old = source.files(publication.source_from)?;
    let after_remove = source.files(removed_head)?;
    let repaired = source.files(publication.source_to)?;
    let with_dv = source.files(dv_to)?;
    let mut removed = old.clone();
    removed.retain(|path, _| !repaired.contains_key(path));
    let survivor = partition(&repaired, 1)?;
    let cold = partition(&repaired, 2)?;
    ensure!(
        old.values()
            .chain(repaired.values())
            .all(|file| file.deletes.is_empty()),
        "the positive window must have no row-level deletes"
    );
    let united = |hot: &physical_table::Files| {
        cold.keys()
            .chain(hot.keys())
            .cloned()
            .collect::<BTreeSet<_>>()
    };
    ensure!(
        after_remove.keys().eq(cold.keys())
            && old.keys().cloned().collect::<BTreeSet<_>>() == united(&removed)
            && repaired.keys().cloned().collect::<BTreeSet<_>>() == united(&survivor)
            && survivor.keys().all(|path| !old.contains_key(path))
            && removed.len() == 1
            && survivor.len() == 1
            && !cold.is_empty()
            && partition(&removed, 1)?.len() == removed.len(),
        "the rosters did not observe a whole old hot file removed and a new hot file added"
    );
    ensure!(
        total_rows(removed.values()) == 4
            && total_rows(survivor.values()) == 2
            && total_rows(cold.values()) == u64::try_from(COLD_ROWS)?,
        "the old and new data files differ from the declared complete and single-row controls"
    );
    let hot_bytes = total_bytes(survivor.values());
    let cold_bytes = total_bytes(cold.values());
    ensure!(hot_bytes > 0 && cold_bytes > hot_bytes);
    // The physical reader accepts no delete other than a Puffin vector.
    ensure!(
        with_dv.keys().eq(repaired.keys())
            && cold.keys().all(|path| with_dv[path].deletes.is_empty())
            && survivor.keys().all(|path| {
                matches!(with_dv[path].deletes.as_slice(), [vector] if vector.file.record_count() == 1)
            }),
        "the later window did not change just the preserved hot file's real v3 DV closure"
    );

    let case = &item.initial.case;
    const STATE: [&str; 5] = [
        "_mv_key_0",
        "_mv_group_count",
        "_mv_state_0_0",
        "_mv_state_0_1",
        "_mv_state_0_2",
    ];
    let cold_state = [2, COLD_ROWS, 50, COLD_ROWS, COLD_ROWS];
    ensure!(
        tables.state.bag(publication.state_from, &STATE)?
            == long_rows(&[[1, 4, case.old_value, 1, 4], cold_state])
            && tables.state.bag(publication.state_to, &STATE)?
                == long_rows(&[[1, 2, case.surviving, 1, 2], cold_state]),
        "the stored representative, row count, witness multiplicity or repaired state is wrong"
    );
    for (from, result, hot) in [
        (
            publication.source_from,
            publication.result_from,
            case.old_value,
        ),
        (publication.source_to, publication.result_to, case.surviving),
    ] {
        let visible = tables.result.bag(result, &["k", "n"])?;
        ensure!(
            visible == extrema_by_key(source, from, case.function)?
                && visible == long_rows(&[[1, hot], [2, 50]]),
            "the visible bag at {result} differs from the full source at {from}: {visible:?}"
        );
    }

    let removed = object_paths(removed.keys())?;
    let survivor = object_paths(survivor.keys())?;
    let cold = object_paths(cold.keys())?;
    ensure!(
        integral_k_paths(&removed) == integral_k_paths(&files.retired)
            && integral_k_paths(&survivor) == integral_k_paths(&files.surviving)
            && integral_k_paths(&cold) == integral_k_paths(&files.cold)
            && hot_bytes == item.to_bytes,
        "the physical files differ from the relay or the scoped quote {}: hot {hot_bytes}, removed {removed:?}, surviving {survivor:?}, cold {cold:?}",
        item.to_bytes
    );
    Ok(json!({
        "publication": publication, "dv_to": dv_to, "hot_to_bytes": hot_bytes,
        "cold_bytes": cold_bytes, "removed": removed, "surviving": survivor, "cold": cold,
    }))
}

/// `MIN(operand)` or `MAX(operand)` by `k`, computed from the stored rows.
fn extrema_by_key(source: &PhysicalTable, snapshot: i64, function: &str) -> Result<Vec<Vec<Cell>>> {
    let minimum = match function {
        "MIN" => true,
        "MAX" => false,
        other => bail!("unknown extremum {other}"),
    };
    let mut groups = BTreeMap::<Cell, Option<i64>>::new();
    for row in source.rows(snapshot, &["k", "operand"])? {
        let best = groups.entry(row.cells[0].clone()).or_default();
        if row.cells[1] != Cell::Null {
            let value = row.cells[1].as_long()?;
            *best = Some(best.map_or(value, |best| {
                if minimum {
                    best.min(value)
                } else {
                    best.max(value)
                }
            }));
        }
    }
    Ok(groups
        .into_iter()
        .map(|(key, best)| vec![key, best.map_or(Cell::Null, Cell::Long)])
        .collect())
}
