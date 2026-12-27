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

use super::super::physical_table::{Cell, PhysicalTable, TableReader};
use super::distinct_fixture::{require_parent, retain_proof, uuid};
use super::*;
use novarocks_iceberg::iceberg::spec::{PrimitiveType, Type};
use novarocks_observation_markers::{MV_AGGREGATE_REFRESH_PLANNED, MV_AGGREGATE_SCOPE_RESOLVED};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

const SOURCE: &str = "aggregate_sketch_source";
const RESULT: &str = "aggregate_sketch_mv";
const SOURCE_SQL: &str = "system_mv_external.ns.aggregate_sketch_source";
const RESULT_SQL: &str = "system_mv_external.ns.aggregate_sketch_mv";
const REFRESH: &str = "REFRESH MATERIALIZED VIEW system_mv_external.ns.aggregate_sketch_mv";
const COLD_ROWS: i64 = 196_608;
const APPENDED_ROWS: u64 = 8_192;

#[derive(Clone, Copy)]
pub(super) enum Overload {
    Default,
    Explicit,
    ExplicitP14,
}

impl Overload {
    pub(super) fn scenario(self) -> &'static str {
        match self {
            Self::Default => "mv/private-aggregate-conformance/hll-default",
            Self::Explicit => "mv/private-aggregate-conformance/hll-explicit",
            Self::ExplicitP14 => "mv/private-aggregate-conformance/hll-explicit-p14",
        }
    }

    fn invocation(self) -> &'static str {
        match self {
            Self::Default => "approx_distinct(v)",
            Self::Explicit => "approx_distinct(v, DOUBLE '0.023')",
            Self::ExplicitP14 => "approx_distinct(v, DOUBLE '0.01')",
        }
    }

    fn header(self) -> (u8, u8) {
        match self {
            Self::Default => (11, 1),
            Self::Explicit => (11, 2),
            Self::ExplicitP14 => (14, 2),
        }
    }
}

struct Publication {
    metadata: Value,
    t: i64,
    s: i64,
}

fn publication(
    context: &ScenarioContext,
    rest: &str,
    state: &str,
    identities: (&str, &str, &str),
    source: (Option<i64>, i64),
    previous: Option<&Publication>,
) -> Result<Publication> {
    let visible = load_mv_storage_metadata(context, rest, "ns", RESULT)?;
    let s = window_snapshot(&visible)?;
    let state_meta = load_metadata(context, rest, "ns", state)?;
    let t = window_snapshot(&state_meta)?;
    ensure!(
        uuid(&visible)? == identities.0
            && uuid(&state_meta)? == identities.1
            && state_binding(&visible)? == (state.to_owned(), identities.1.to_owned())
            && state_window(&state_meta, t, identities.2)? == source
            && state_update(&state_meta, t)? == if previous.is_some() { [1] } else { [2] }
            && publication_points(summary(&visible, s)?)? == (t, source.1)
    );
    if let Some(previous) = previous {
        require_parent(&visible, s, previous.s)?;
        require_parent(&state_meta, t, previous.t)?;
    }
    Ok(Publication {
        metadata: visible,
        t,
        s,
    })
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut sql: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
    overload: Overload,
) -> Result<()> {
    let rest = fixture.rest_uri();
    sql.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    execute(
        context,
        &mut sql,
        "create the exact INTEGER grouping and nullable BIGINT input",
        &format!(
            "CREATE TABLE {SOURCE_SQL} (k INTEGER, v BIGINT, ballast VARBINARY) WITH (format_version=3, partitioning=ARRAY['k'])"
        ),
    )?;

    let cold_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "write independently measured unchanged history",
        &format!(
            "INSERT INTO {SOURCE_SQL} SELECT INTEGER '2', BIGINT '21', sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {COLD_ROWS})) AS cold(n)"
        ),
    )?;
    let cold_meta = load_metadata(context, rest, "ns", SOURCE)?;
    let cold_files = written_files(&objects.events()[cold_start..], &cold_meta)?;
    ensure!(!cold_files.is_empty());
    let seed_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "seed a sparse hot sketch and all-NULL group",
        &format!(
            "INSERT INTO {SOURCE_SQL} VALUES (1, BIGINT '7', sha512(to_utf8('old-seven'))), (1, BIGINT '9', sha512(to_utf8('old-nine'))), (3, CAST(NULL AS BIGINT), sha512(to_utf8('all-null')))"
        ),
    )?;
    let source_initial = load_metadata(context, rest, "ns", SOURCE)?;
    let initial_to = window_snapshot(&source_initial)?;
    require_parent(&source_initial, initial_to, window_snapshot(&cold_meta)?)?;
    let seeded_files = written_files(&objects.events()[seed_start..], &source_initial)?;
    ensure!(!seeded_files.is_empty() && seeded_files.is_disjoint(&cold_files));
    execute(
        context,
        &mut sql,
        "admit the original public Trino sketch overload",
        &format!(
            "CREATE MATERIALIZED VIEW {RESULT_SQL} AS SELECT k, {} AS n FROM {SOURCE_SQL} GROUP BY k",
            overload.invocation(),
        ),
    )?;
    execute(
        context,
        &mut sql,
        "publish first private sketch and visible result",
        REFRESH,
    )?;
    let storage = current_mv_storage_name(context, rest, "ns", RESULT)?;
    let visible = load_metadata(context, rest, "ns", &storage)?;
    let result_uuid = uuid(&visible)?;
    let (state, state_uuid) = state_binding(&visible)?;
    let identities = (result_uuid, state_uuid.as_str(), uuid(&source_initial)?);
    let initial = publication(context, rest, &state, identities, (None, initial_to), None)?;
    let initial_bag = compare_to(context, &mut sql, overload, initial_to)?;
    ensure!(
        initial_bag == [2, 1, 0],
        "unexpected sparse or all-NULL estimate"
    );

    let append_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "append enough distinct hot values to densify the original sketch",
        &format!(
            "INSERT INTO {SOURCE_SQL} SELECT INTEGER '1', n + BIGINT '1000', sha512(to_utf8(CAST(n AS VARCHAR))) FROM TABLE(sequence(1, {APPENDED_ROWS})) AS hot(n)"
        ),
    )?;
    let source_append = load_metadata(context, rest, "ns", SOURCE)?;
    let append_to = window_snapshot(&source_append)?;
    require_parent(&source_append, append_to, initial_to)?;
    let appended_files = written_files(&objects.events()[append_start..], &source_append)?;
    ensure!(
        !appended_files.is_empty()
            && appended_files.is_disjoint(&cold_files)
            && appended_files.is_disjoint(&seeded_files)
    );
    explain(context, &mut sql, "AggregateIncremental")?;
    let (before_reads, before_log) = (
        objects.events().len(),
        context.handle().fe_server_info_log()?,
    );
    let t_counts = proxy.mutation_counts("ns", &state);
    let s_counts = proxy.mutation_counts("ns", &storage);
    execute(
        context,
        &mut sql,
        "merge the signed positive sketch in the original private lane",
        REFRESH,
    )?;
    require_content_commit_count(t_counts, proxy.mutation_counts("ns", &state), 1)?;
    require_content_commit_count(s_counts, proxy.mutation_counts("ns", &storage), 1)?;
    let written = objects.events();
    let append_reads = data_requests(&written[before_reads..], &source_append, S3Operation::Get)?
        .into_iter()
        .map(str::to_owned)
        .collect::<BTreeSet<_>>();
    ensure!(
        append_reads == appended_files,
        "append read outside its original files: {append_reads:?}"
    );
    let append_plan = observed_plan(
        &before_log,
        &context.handle().fe_server_info_log()?,
        "AggregateIncremental",
        &initial,
    )?;
    let append = publication(
        context,
        rest,
        &state,
        identities,
        (Some(initial_to), append_to),
        Some(&initial),
    )?;
    let append_bag = compare_to(context, &mut sql, overload, append_to)?;
    ensure!(append_bag[0] > initial_bag[0] && append_bag[1..] == initial_bag[1..]);

    // File removal proves exact partition impact. Same-key insertion keeps
    // the original To group live, so this case must rebuild its durable sketch.
    let delete = query(
        context,
        &mut sql,
        &format!("DELETE FROM {SOURCE_SQL} WHERE k = INTEGER '1'"),
        "remove the original hot files by metadata DELETE",
    )?;
    ensure!(delete.update_count == Some(APPENDED_ROWS + 2));
    let source_delete = load_metadata(context, rest, "ns", SOURCE)?;
    let deleted = window_snapshot(&source_delete)?;
    require_parent(&source_delete, deleted, append_to)?;
    let delete_summary = summary(&source_delete, deleted)?;
    let removed_files: u64 = delete_summary["deleted-data-files"]
        .as_str()
        .context("metadata delete removed no data files")?
        .parse()?;
    ensure!(
        removed_files > 0
            && delete_summary["operation"].as_str() == Some("delete")
            && delete_summary["deleted-records"]
                .as_str()
                .and_then(|count| count.parse::<u64>().ok())
                == Some(APPENDED_ROWS + 2)
            && !delete_summary["added-delete-files"]
                .as_str()
                .is_some_and(|count| count != "0"),
        "the DELETE did not establish the required file-removal window"
    );
    let replacement_start = objects.events().len();
    execute(
        context,
        &mut sql,
        "reinsert a changed non-empty hot group before cold activation",
        &format!(
            "INSERT INTO {SOURCE_SQL} VALUES (1, BIGINT '7', sha512(to_utf8('surviving-seven'))), (1, CAST(NULL AS BIGINT), sha512(to_utf8('new-null')))"
        ),
    )?;
    let source_fixed = load_metadata(context, rest, "ns", SOURCE)?;
    let fixed_to = window_snapshot(&source_fixed)?;
    require_parent(&source_fixed, fixed_to, deleted)?;
    ensure!(
        uuid(&source_initial)? == uuid(&source_fixed)?
            && uuid(&source_delete)? == uuid(&source_fixed)?
    );
    let replacement = written_files(&objects.events()[replacement_start..], &source_fixed)?;
    ensure!(
        !replacement.is_empty()
            && replacement.is_disjoint(&seeded_files)
            && replacement.is_disjoint(&appended_files)
    );
    ensure!(
        load_mv_storage_metadata(context, rest, "ns", RESULT)? == append.metadata
            && window_snapshot(&load_metadata(context, rest, "ns", &state)?)? == append.t,
        "source mutation advanced an existing publication"
    );

    drop(sql);
    context.handle().kill_fe()?;
    let (fixed, fixed_bag, repair_plan, resolved, repair_reads) = with_successor(
        context,
        fixture,
        "hll-delete",
        None,
        |context, peer, sql, proxy, objects| {
            ensure!(peer.be_count() == 3);
            let before = peer.fe_server_info_log()?;
            let t_counts = proxy.mutation_counts("ns", &state);
            let s_counts = proxy.mutation_counts("ns", &storage);
            execute(
                context,
                sql,
                "cold FE first business statement repairs exact non-NULL removals",
                REFRESH,
            )?;
            let after = peer.fe_server_info_log()?;
            let plan = observed_plan(&before, &after, "AggregateScopedSketchRepair", &append)?;
            let observations = after
                .strip_prefix(&before)
                .context("cold FE observation log changed prefix")?;
            let scope = observations
                .lines()
                .filter(|line| line.contains(MV_AGGREGATE_SCOPE_RESOLVED))
                .collect::<Vec<_>>();
            let [resolution] = scope.as_slice() else {
                bail!("expected one required sketch scope: {scope:?}")
            };
            ensure!(
                strict_replay_marker_field(resolution, "present") == Some("true")
                    && ["execution_id", "task", "channel"]
                        .into_iter()
                        .all(|field| strict_replay_marker_field(resolution, field).is_some()),
                "cold scoped repair lacked original authenticated Present: {resolution}"
            );
            require_content_commit_count(t_counts, proxy.mutation_counts("ns", &state), 1)?;
            require_content_commit_count(s_counts, proxy.mutation_counts("ns", &storage), 1)?;
            let events = objects.events();
            let reads = data_requests(&events, &source_fixed, S3Operation::Get)?
                .into_iter()
                .map(str::to_owned)
                .collect::<BTreeSet<_>>();
            ensure!(
                replacement.is_subset(&reads) && cold_files.is_disjoint(&reads),
                "cold repair read a different partition domain: {reads:?}"
            );
            let fixed = publication(
                context,
                rest,
                &state,
                identities,
                (Some(append_to), fixed_to),
                Some(&append),
            )?;
            sql.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
            let repaired = compare_to(context, sql, overload, fixed_to)?;
            ensure!(repaired == [1, 1, 0]);
            Ok((fixed, repaired, plan, (*resolution).to_owned(), reads))
        },
    )?;

    let (precision, arity) = overload.header();
    let source_uuid = uuid(&source_fixed)?;
    retain_proof(context, "hll-external-state", || {
        let tables = TableReader::new(fixture);
        let source = tables.open(context, "ns", SOURCE)?;
        let physical_state = tables.open(context, "ns", &state)?;
        let physical_result = tables.open(context, "ns", &storage)?;
        source.require_uuid(source_uuid)?;
        physical_state.require_uuid(&state_uuid)?;
        physical_result.require_uuid(result_uuid)?;
        source.require_head(fixed_to)?;
        physical_state.require_head(fixed.t)?;
        physical_result.require_head(fixed.s)?;
        let sketch = physical_state.field("_mv_state_0_0")?;
        ensure!(
            sketch.required && *sketch.field_type == Type::Primitive(PrimitiveType::Binary),
            "Trino sketch must be required Iceberg binary"
        );
        let first = sketches(&physical_state, initial.t)?;
        let appended = sketches(&physical_state, append.t)?;
        let repaired = sketches(&physical_state, fixed.t)?;
        for lanes in [&first, &appended, &repaired] {
            ensure!(lanes.keys().eq([1, 2, 3].map(Cell::Int).iter()));
            for (_, bytes) in lanes.values() {
                ensure!(
                    bytes.len() >= 6 && bytes[..5] == [78, 72, 2, precision, arity],
                    "private T changed the ordinary overload's sketch encoding"
                );
            }
            let [two, three] = [2, 3].map(Cell::Int);
            ensure!(
                lanes[&two].0 == COLD_ROWS
                    && lanes[&three].0 == 1
                    && lanes[&two].1 == first[&two].1
                    && lanes[&three].1 == first[&three].1,
                "unchanged cold and all-NULL groups changed durable bytes"
            );
        }
        let hot = |lanes: &BTreeMap<Cell, (i64, Vec<u8>)>| {
            let (rows, bytes) = &lanes[&Cell::Int(1)];
            (*rows, bytes[5])
        };
        ensure!(
            hot(&first) == (2, 0)
                && hot(&appended) == (i64::try_from(APPENDED_ROWS)? + 2, 1)
                && hot(&repaired) == (2, 0),
            "hot sketch did not transition sparse to dense and back through original full To"
        );
        Ok((
            (),
            json!({
                "state": fixed.t, "result": fixed.s, "to": fixed_to,
                "precision": precision, "arity": arity,
            }),
        ))
    })?;
    fs::write(
        context.scenario_root().join("hll-publication.json"),
        serde_json::to_vec_pretty(&json!({
            "overload": overload.invocation(), "precision": precision, "arity": arity,
            "source_uuid": source_uuid, "state_uuid": state_uuid, "result_uuid": result_uuid,
            "initial": {"to": initial_to, "t": initial.t, "s": initial.s, "oracle":initial_bag},
            "append": {"to": append_to, "t": append.t, "s": append.s, "oracle":append_bag, "plan":append_plan, "source_reads":append_reads},
            "cold_repair": {"delete":deleted, "to":fixed_to, "t":fixed.t, "s":fixed.s, "oracle":fixed_bag, "plan":repair_plan, "scope":resolved, "source_reads":repair_reads}
        }))?,
    )?;
    Ok(())
}

/// Row count and sketch bytes of every group in one exact T snapshot.
fn sketches(state: &PhysicalTable, snapshot: i64) -> Result<BTreeMap<Cell, (i64, Vec<u8>)>> {
    let mut lanes = BTreeMap::new();
    for row in state.rows(snapshot, &["_mv_key_0", "_mv_group_count", "_mv_state_0_0"])? {
        let lane = (row.cells[1].as_long()?, row.cells[2].as_bytes()?.to_vec());
        ensure!(
            lanes.insert(row.cells[0].clone(), lane).is_none(),
            "duplicate sketch group at exact T {snapshot}"
        );
    }
    Ok(lanes)
}

fn compare_to(
    context: &mut ScenarioContext,
    sql: &mut SqlSession,
    overload: Overload,
    snapshot: i64,
) -> Result<[i64; 3]> {
    let visible = query(
        context,
        sql,
        &format!("SELECT k, n FROM {RESULT_SQL} ORDER BY k"),
        "read the complete visible sketch estimates",
    )?;
    let oracle = query(
        context,
        sql,
        &format!(
            "SELECT k, {} FROM {SOURCE_SQL} FOR VERSION AS OF {snapshot} GROUP BY k ORDER BY k",
            overload.invocation(),
        ),
        "compute the original selected overload at fixed To without rewrite",
    )?;
    ensure!(
        visible.rows == oracle.rows,
        "visible estimates differ from the original overload"
    );
    let [one, two, three] = oracle.rows.as_slice() else {
        bail!("incorrect ordinary group roster: {:?}", oracle.rows)
    };
    let estimate = |row: &[TrinoValue], key| match row {
        [TrinoValue::Integer(group), TrinoValue::Integer(estimate)] if *group == key => {
            Ok(*estimate)
        }
        _ => bail!("unexpected ordinary group: {row:?}"),
    };
    Ok([estimate(one, 1)?, estimate(two, 2)?, estimate(three, 3)?])
}

fn explain(context: &mut ScenarioContext, sql: &mut SqlSession, strategy: &str) -> Result<()> {
    let result = mv_text_lines(&query(
        context,
        sql,
        &format!("EXPLAIN {REFRESH}"),
        "select the normal HLL strategy from actual Iceberg volumes",
    )?)?;
    ensure!(
        result
            .iter()
            .any(|(line,)| line == &format!("MV refresh: {strategy}")),
        "the candidate selected another maintenance branch: {result:?}"
    );
    Ok(())
}

fn observed_plan(
    before: &str,
    after: &str,
    strategy: &str,
    previous: &Publication,
) -> Result<String> {
    let appended = after
        .strip_prefix(before)
        .context("FE plan log changed prefix")?;
    let s = format!("Some({})", previous.s);
    let t = format!("Some({})", previous.t);
    let matching = appended
        .lines()
        .filter(|line| {
            line.contains(MV_AGGREGATE_REFRESH_PLANNED)
                && strict_replay_marker_field(line, "table") == Some(RESULT)
                && strict_replay_marker_field(line, "state_snapshot") == Some(t.as_str())
                && strict_replay_marker_field(line, "result_snapshot") == Some(s.as_str())
        })
        .collect::<Vec<_>>();
    let [plan] = matching.as_slice() else {
        bail!("expected one plan on the exact old T/S: {matching:?}")
    };
    ensure!(
        strict_replay_marker_field(plan, "strategy") == Some(strategy),
        "REFRESH executed a different HLL strategy: {plan}"
    );
    Ok((*plan).to_owned())
}
