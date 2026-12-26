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

use super::super::physical_table::{Cell, PhysicalTable, TableReader, total_bytes};
use super::distinct_fixture::{Publication, object_paths, require_parent, retain_proof, uuid};
use super::*;
use crate::{actors::trino_protocol::TrinoClient, scenarios::trino_protocol as raw_trino};
use novarocks_observation_markers::MV_AGGREGATE_REFRESH_PLANNED;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const SOURCE: &str = "aggregate_bigint_avg_source";
const RESULT: &str = "aggregate_bigint_avg_mv";
const FULL_SOURCE: &str = "system_mv_external.ns.aggregate_bigint_avg_source";
const FULL_RESULT: &str = "system_mv_external.ns.aggregate_bigint_avg_mv";
const COLD_ROWS: i64 = 196_608;
const ROUNDING_INPUT: i64 = 9_007_199_254_740_993;
const CANCELLATION_INPUT: i64 = -9_007_199_254_740_992;

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let artifact = context.scenario_root().join("bigint-avg");
    fs::create_dir(&artifact)?;
    for command in [
        "SET SESSION enable_dynamic_filtering = false".to_owned(),
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {FULL_SOURCE} (k VARCHAR, v BIGINT, ballast VARBINARY) WITH (format_version=3, partitioning=ARRAY['k'])"
        ),
    ] {
        execute(
            context,
            &mut sql,
            "declare the isolated ordinary AVG source",
            &command,
        )?;
    }

    let cold_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "write the large unchanged identity partition",
        &format!(
            "INSERT INTO {FULL_SOURCE} SELECT 'cold', BIGINT '1', sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(n)"
        ),
    )?;
    let cold_events = objects.events();
    let original = load_metadata(context, rest, "ns", SOURCE)?;
    let cold = written_files(&cold_events[cold_start..], &original)?;
    ensure!(!cold.is_empty());
    execute(
        context,
        &mut sql,
        "write one ordinary BIGINT AVG contribution",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES ('hot', BIGINT '{ROUNDING_INPUT}', sha512(to_utf8('hot-old')))"
        ),
    )?;
    let hot_events = objects.events();
    let hot = written_files(&hot_events[cold_events.len()..], &original)?;
    ensure!(!hot.is_empty() && hot.is_disjoint(&cold));
    execute(
        context,
        &mut sql,
        "seed a distinct live group with only NULL contributions",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES ('all_null', CAST(NULL AS BIGINT), sha512(to_utf8('null-group')))"
        ),
    )?;
    let seeded = objects.events();
    let null_group = written_files(&seeded[hot_events.len()..], &original)?;
    ensure!(
        !null_group.is_empty() && null_group.is_disjoint(&cold) && null_group.is_disjoint(&hot)
    );
    let source_from = load_metadata(context, rest, "ns", SOURCE)?;
    let from = window_snapshot(&source_from)?;
    let calibrated = query(
        context,
        &mut sql,
        &format!(
            "SELECT SUM(length(ballast)) FROM {FULL_SOURCE} FOR VERSION AS OF {from} WHERE k = 'cold'"
        ),
        "calibrate historical cold data GETs at the original snapshot",
    )?;
    ensure!(calibrated.rows == [vec![TrinoValue::Integer(64 * COLD_ROWS)]]);
    let calibration = objects.events();
    let historical = data_requests(&calibration[seeded.len()..], &source_from, S3Operation::Get)?;
    ensure!(cold.iter().all(|file| historical.contains(file.as_str())));

    // The last read checks the published result after a deliberately refused
    // refresh. Zero grace would inline the changed source and evaluate the
    // ambiguous AVG again. Fail if the stored result cannot be read.
    let refresh = format!("REFRESH MATERIALIZED VIEW {FULL_RESULT}");
    execute(
        context,
        &mut sql,
        "declare the ordinary BIGINT AVG without a rewrite",
        &format!(
            "CREATE MATERIALIZED VIEW {FULL_RESULT} GRACE PERIOD INTERVAL '1' DAY WHEN STALE FAIL AS SELECT k, AVG(v) AS mean FROM {FULL_SOURCE} GROUP BY k"
        ),
    )?;
    execute(
        context,
        &mut sql,
        "publish the first exact AVG state and result",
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
    let first = visible_bits(context, &mut sql)?;
    let old_bits = 9_007_199_254_740_992_f64.to_bits();
    ensure!(first == expected_bits(old_bits));

    let append_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "append the cancelland and a NULL hot contribution",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES ('hot', BIGINT '{CANCELLATION_INPUT}', sha512(to_utf8('hot-new'))), ('hot', CAST(NULL AS BIGINT), sha512(to_utf8('hot-null')))"
        ),
    )?;
    let source_to = load_metadata(context, rest, "ns", SOURCE)?;
    let to = window_snapshot(&source_to)?;
    require_parent(&source_to, to, from)?;
    let appended = written_files(&objects.events()[append_start..], &source_to)?;
    ensure!(!appended.is_empty() && appended.is_disjoint(&hot) && appended.is_disjoint(&cold));
    let explained = mv_text_lines(&query(
        context,
        &mut sql,
        &format!("EXPLAIN {refresh}"),
        "compare the ordinary exact AVG partition candidate",
    )?)?;
    ensure!(
        explained
            .iter()
            .any(|(line,)| line == "MV refresh: PartitionReplace"),
        "normal costing did not select the exact AVG group partition: {explained:?}"
    );

    let log_start = context.handle().fe_server_info_log()?;
    let refresh_start = objects.events().len();
    let tc = proxy.mutation_counts("ns", &state);
    let sc = proxy.mutation_counts("ns", &storage);
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &artifact.join("trino-refresh"),
    )?
    .with_session(&[(
        "X-Trino-Session",
        "enable_dynamic_filtering=false,novarocks_enable_materialized_view_rewrite=false",
    )]);
    context.action("recompute the changed AVG group through ordinary REFRESH");
    let pages = raw_trino::success(&client, &refresh)?;
    let terminal = raw_trino::terminal(&pages)?.assert_success()?;
    let query_id = terminal["id"]
        .as_str()
        .context("REFRESH omitted its query id")?;
    let events = objects.events();
    let reads = data_requests(&events[refresh_start..], &source_to, S3Operation::Get)?;
    let expected_files: BTreeSet<_> = hot.union(&appended).map(String::as_str).collect();
    ensure!(
        reads == expected_files,
        "the AVG branch read different source data: {reads:?}"
    );
    let excluded = |path: &str| cold.contains(path) || null_group.contains(path);
    ensure!(
        events[refresh_start..]
            .iter()
            .all(|event| event.operation != S3Operation::Get || !excluded(&event.object_path))
    );
    let plan = observed_plan(context, &log_start, s0, h)?;
    require_content_commit_count(tc, proxy.mutation_counts("ns", &state), 1)?;
    require_content_commit_count(sc, proxy.mutation_counts("ns", &storage), 1)?;
    let t_after = load_metadata(context, rest, "ns", &state)?;
    let s_after = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let t = window_snapshot(&t_after)?;
    let s = window_snapshot(&s_after)?;
    require_parent(&t_after, t, h)?;
    require_parent(&s_after, s, s0)?;
    ensure!(
        uuid(&t_after)? == state_uuid
            && state_update(&t_after, t)? == [1]
            && state_window(&t_after, t, uuid(&source_from)?)? == (Some(from), to)
            && uuid(&s_before)? == uuid(&s_after)?
            && state_binding(&s_after)? == (state.clone(), state_uuid.clone())
            && publication_points(summary(&s_after, s)?)? == (t, to)
    );
    let writes = &events[refresh_start..];
    let written_bytes = |table: &Value| -> Result<u64> {
        let files = written_files(writes, table)?;
        ensure!(
            !files.is_empty(),
            "REFRESH did not write its original data files"
        );
        writes
            .iter()
            .filter(|event| {
                files.contains(&event.object_path)
                    && matches!(event.operation, S3Operation::Put | S3Operation::Part)
            })
            .try_fold(0_u64, |sum, event| {
                let len = event
                    .write_length
                    .context("REFRESH data write omitted byte length")?;
                sum.checked_add(len)
                    .context("REFRESH data write total overflowed")
            })
    };
    let state_bytes = written_bytes(&t_after)?;
    let result_bytes = written_bytes(&s_after)?;
    let stats = &terminal["stats"];
    ensure!(
        state_bytes > 0
            && result_bytes > 0
            && stats["physicalWrittenBytes"].as_u64() == state_bytes.checked_add(result_bytes)
            && stats["rootStage"].is_object(),
        "REFRESH did not retain both committed graphs' physical writes and an output stage: {stats}"
    );
    let visible = visible_bits(context, &mut sql)?;
    let ordinary = bag_bits(&query(
        context,
        &mut sql,
        &format!(
            "SELECT k, AVG(v) FROM {FULL_SOURCE} FOR VERSION AS OF {to} GROUP BY k ORDER BY k"
        ),
        "compute the rewrite-disabled ordinary AVG bag at exact To",
    )?)?;
    ensure!(visible == ordinary && visible == expected_bits(0.0_f64.to_bits()));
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
    let files = physical_proof(context, fixture, &publication)?;
    // The relay records URL paths for the direct ASCII k partition, while
    // manifests hold the original Iceberg object locations.
    let relayed = |paths: &BTreeSet<String>| {
        paths
            .iter()
            .map(|path| path.replace("/k%3D", "/k=").replace("/k%3d", "/k="))
            .collect::<BTreeSet<_>>()
    };
    ensure!(
        files.hot == relayed(&hot)
            && files.cold == relayed(&cold)
            && files.all_null == relayed(&null_group)
            && files.appended == relayed(&appended),
        "independent AVG proof differs: {files:?}, hot {hot:?}, cold {cold:?}, all NULL {null_group:?}, appended {appended:?}"
    );
    fs::write(
        artifact.join("publication.json"),
        serde_json::to_vec_pretty(&json!({
            "physical_endpoints": publication, "actual_plan": plan, "explain": explained,
            "source_reads": reads, "s3_trace": &events[refresh_start..], "cold_calibration": historical,
            "original_s_bag_bits": first, "published_s_bag_bits": visible,
            "ordinary_source_bag_bits": ordinary, "query_id": query_id, "pages": pages.len(),
            "state_written_bytes": state_bytes, "result_written_bytes": result_bytes, "trino_terminal": terminal,
        }))?,
    )?;

    // A third non-NULL value can be added before or after exact cancellation.
    // Its legal binary64 merge orders no longer have a common visible result.
    execute(
        context,
        &mut sql,
        "create an AVG group without a reproducible ordinary order",
        &format!(
            "INSERT INTO {FULL_SOURCE} VALUES ('hot', BIGINT '1', sha512(to_utf8('ambiguous-hot')))"
        ),
    )?;
    let refused_source = load_metadata(context, rest, "ns", SOURCE)?;
    let refused_to = window_snapshot(&refused_source)?;
    require_parent(&refused_source, refused_to, to)?;
    let before_refusal = context.handle().fe_server_info_log()?;
    let tc = proxy.mutation_counts("ns", &state);
    let sc = proxy.mutation_counts("ns", &storage);
    let failure = match query(
        context,
        &mut sql,
        &refresh,
        "reject a non-reproducible ordinary AVG before either publication",
    ) {
        Err(failure) => failure,
        Ok(result) => bail!("the unreproducible ordinary AVG was published: {result:?}"),
    };
    let original = failure
        .chain()
        .find_map(|error| error.downcast_ref::<StatementFailure>())
        .context("AVG refusal did not retain the original SQL result")?;
    let public = mv_public_error(original)?;
    ensure!(
        public.message.contains("(reason 1:611)"),
        "unexpected BIGINT AVG proof refusal: {public:?}"
    );
    let refused_plan = observed_plan(context, &before_refusal, s, t)?;
    let t_unchanged = load_metadata(context, rest, "ns", &state)?;
    let s_unchanged = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    ensure!(
        window_snapshot(&t_unchanged)? == t
            && window_snapshot(&s_unchanged)? == s
            && publication_points(summary(&s_unchanged, s)?)? == (t, to)
    );
    let after_refusal = visible_bits(context, &mut sql)?;
    ensure!(
        after_refusal == visible,
        "published AVG changed after refusal: {visible:?} -> {after_refusal:?}"
    );
    require_content_commit_count(tc, proxy.mutation_counts("ns", &state), 0)?;
    require_content_commit_count(sc, proxy.mutation_counts("ns", &storage), 0)?;
    fs::write(
        artifact.join("refusal.json"),
        serde_json::to_vec_pretty(&json!({
            "published_s_bag_bits":after_refusal,
            "source_to":refused_to,"visible_source_to":to,"state_snapshot":t,"result_snapshot":s,
            "error_code":public.error_code,"error_name":public.error_name,"error_type":public.error_type,
            "error_message":public.message,"actual_plan":refused_plan,
        }))?,
    )?;
    execute(
        context,
        &mut sql,
        "drop the isolated AVG MV",
        &format!("DROP MATERIALIZED VIEW {FULL_RESULT}"),
    )?;
    ensure!(load_metadata(context, rest, "ns", &state).is_err());
    execute(
        context,
        &mut sql,
        "drop the isolated AVG source",
        &format!("DROP TABLE {FULL_SOURCE}"),
    )
}

#[derive(Debug, serde::Serialize)]
struct ProvedFiles {
    hot: BTreeSet<String>,
    cold: BTreeSet<String>,
    all_null: BTreeSet<String>,
    appended: BTreeSet<String>,
}

/// Prove the append window, T's binary64 state and the ordinary AVG of S from
/// the stored files alone.
fn physical_proof(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    publication: &Publication<'_>,
) -> Result<ProvedFiles> {
    retain_proof(context, "bigint-avg-physical", || {
        let tables = publication.open(context, &TableReader::new(fixture), SOURCE)?;
        let source = &tables.source;
        source.require_window(publication.source_to, publication.source_from)?;
        let key = source.field("k")?.id;
        let history = source.files(publication.source_from)?;
        let to = source.files(publication.source_to)?;
        let mut groups = BTreeMap::<Cell, BTreeSet<String>>::new();
        let mut appended = BTreeSet::new();
        let mut hot_to = Vec::new();
        for (path, file) in history.iter().chain(&to) {
            ensure!(
                file.deletes.is_empty(),
                "the observed AVG group slice has row-level deletes: {path}"
            );
            file.sole_identity(key)?;
        }
        for (path, file) in &history {
            groups
                .entry(file.sole_identity(key)?)
                .or_default()
                .insert(path.clone());
        }
        for (path, file) in &to {
            let hot = file.sole_identity(key)? == Cell::text("hot");
            if hot {
                hot_to.push(file);
            }
            if !history.contains_key(path) {
                ensure!(hot, "the actual AVG window is not a hot append: {path}");
                appended.insert(path.clone());
            }
        }
        ensure!(
            groups
                .keys()
                .eq(["all_null", "cold", "hot"].map(Cell::text).iter())
                && history.keys().all(|path| to.contains_key(path))
                && !appended.is_empty(),
            "the actual AVG window is not an append to three known groups"
        );
        let cold_bytes = total_bytes(
            groups[&Cell::text("cold")]
                .iter()
                .map(|path| &history[path]),
        );
        let hot_bytes = total_bytes(hot_to);
        ensure!(
            cold_bytes > hot_bytes && hot_bytes > 0,
            "cold history did not provide a real physical cost distinction"
        );

        let [all_null, cold, hot] = ["all_null", "cold", "hot"].map(Cell::text);
        let state = |hot_rows, mean: f64| {
            vec![
                vec![all_null.clone(), Cell::Long(1), Cell::Null],
                vec![cold.clone(), Cell::Long(COLD_ROWS), Cell::double(1.0)],
                vec![hot.clone(), Cell::Long(hot_rows), Cell::double(mean)],
            ]
        };
        const STATE: [&str; 3] = ["_mv_key_0", "_mv_group_count", "_mv_state_0_0"];
        let initial_hot = 9_007_199_254_740_992.0;
        ensure!(
            tables.state.bag(publication.state_from, &STATE)? == state(1, initial_hot)
                && tables.state.bag(publication.state_to, &STATE)? == state(3, 0.0),
            "private T did not preserve ordinary DOUBLE and complete group cardinality"
        );
        let result = |mean: f64| {
            vec![
                vec![all_null.clone(), Cell::Null],
                vec![cold.clone(), Cell::double(1.0)],
                vec![hot.clone(), Cell::double(mean)],
            ]
        };
        let visible = tables.result.bag(publication.result_to, &["k", "mean"])?;
        ensure!(
            tables.result.bag(publication.result_from, &["k", "mean"])? == result(initial_hot)
                && visible == ordinary_average(source, publication.source_to)?
                && visible == result(0.0),
            "ordinary exact AVG did not keep its binary64 result and NULL group: {visible:?}"
        );
        let files = ProvedFiles {
            hot: object_paths(&groups[&hot])?,
            cold: object_paths(&groups[&cold])?,
            all_null: object_paths(&groups[&all_null])?,
            appended: object_paths(&appended)?,
        };
        let evidence = json!({
            "files": files, "cold_bytes": cold_bytes, "hot_bytes": hot_bytes, "visible": visible,
        });
        Ok((files, evidence))
    })
}

/// `AVG(v)` by `k` as an ordinary engine computes it: a binary64 running sum
/// over the stored source rows, divided by the count of non-NULL values.
fn ordinary_average(source: &PhysicalTable, snapshot: i64) -> Result<Vec<Vec<Cell>>> {
    let mut groups = BTreeMap::<Cell, (f64, u32)>::new();
    for row in source.rows(snapshot, &["k", "v"])? {
        let (sum, count) = groups.entry(row.cells[0].clone()).or_default();
        if row.cells[1] != Cell::Null {
            *sum += row.cells[1].as_long()? as f64;
            *count += 1;
        }
    }
    Ok(groups
        .into_iter()
        .map(|(key, (sum, count))| {
            let mean = if count == 0 {
                Cell::Null
            } else {
                Cell::double(sum / f64::from(count))
            };
            vec![key, mean]
        })
        .collect())
}

fn visible_bits(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
) -> Result<Vec<(String, Option<u64>)>> {
    bag_bits(&query(
        context,
        sql,
        &format!("SELECT k, mean FROM {FULL_RESULT} ORDER BY k"),
        "read the complete published AVG bag",
    )?)
}

fn bag_bits(rows: &StatementResult) -> Result<Vec<(String, Option<u64>)>> {
    ensure!(rows.columns.len() == 2 && rows.columns[1].type_signature.raw_type == "double");
    rows.rows
        .iter()
        .map(|row| match row.as_slice() {
            [TrinoValue::Text(key), TrinoValue::Double(value)] => {
                Ok((key.clone(), Some(value.to_bits())))
            }
            [TrinoValue::Text(key), TrinoValue::Null] => Ok((key.clone(), None)),
            _ => bail!("the AVG oracle returned a different row carrier: {row:?}"),
        })
        .collect()
}

fn expected_bits(hot: u64) -> [(String, Option<u64>); 3] {
    [
        ("all_null".into(), None),
        ("cold".into(), Some(1.0_f64.to_bits())),
        ("hot".into(), Some(hot)),
    ]
}

fn observed_plan(context: &mut ScenarioContext, before: &str, s: i64, t: i64) -> Result<String> {
    let after = context.handle().fe_server_info_log()?;
    let log = after
        .strip_prefix(before)
        .context("the original FE log was replaced during AVG refresh")?;
    let (s, t) = (format!("Some({s})"), format!("Some({t})"));
    let plans: Vec<_> = log
        .lines()
        .filter(|line| {
            line.contains(MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(RESULT)
                && strict_replay_marker_field(line, "result_snapshot") == Some(s.as_str())
                && strict_replay_marker_field(line, "state_snapshot") == Some(t.as_str())
        })
        .collect();
    ensure!(
        plans.len() == 1
            && strict_replay_marker_field(plans[0], "strategy") == Some("PartitionReplace"),
        "ordinary AVG did not execute the exact affected-partition plan: {plans:?}"
    );
    Ok(plans[0].to_owned())
}
