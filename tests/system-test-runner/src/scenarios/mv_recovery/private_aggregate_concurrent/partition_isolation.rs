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

use super::super::physical_table::{Cell, PhysicalTable, Row, TableReader};
use super::super::private_aggregate::state_window;
use super::*;
use novarocks_iceberg::iceberg::spec::Transform;
use std::collections::BTreeMap;

const SOURCE: &str = "aggregate_partition_source";
const ISOLATED: &str = "aggregate_partition_isolated";
const CROSSING: &str = "aggregate_partition_crossing";
const STORE: &str = "shared-14";
const PARTITION_COST: &str = "Aggregate partition replacement scan bytes:";

#[derive(serde::Serialize)]
struct PhysicalScope {
    state: String,
    state_uuid: String,
    storage: String,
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
        "SET SESSION novarocks_enable_materialized_view_rewrite = false".to_owned(),
        format!(
            "CREATE TABLE {source} (region VARCHAR, store VARCHAR, amount DECIMAL(20,0)) WITH (format_version=3, partitioning=ARRAY['region'])"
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
    peer.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let storage = current_mv_storage_name(context, rest, "ns", ISOLATED)?;
    let crossing_storage = current_mv_storage_name(context, rest, "ns", CROSSING)?;
    let s8 = load_metadata(context, rest, "ns", &storage)?;
    let s8_id = window_snapshot(&s8)?;
    let original_source = load_metadata(context, rest, "ns", SOURCE)?;
    let source_uuid = original_source["table-uuid"]
        .as_str()
        .context("partition source has no UUID")?;
    let w8 = window_snapshot(&original_source)?;
    let (state, state_uuid) = state_binding(&s8)?;
    let baseline_state = load_metadata(context, rest, "ns", &state)?;
    let t5 = window_snapshot(&baseline_state)?;
    ensure!(publication_points(summary(&s8, s8_id)?)? == (t5, w8));
    let crossing_before = load_metadata(context, rest, "ns", &crossing_storage)?;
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
        .retain_mv_commit("ns", &storage, RetainedMvCommit::Publication)?;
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
    ensure!(state_window(&leading_state, t6, source_uuid)? == (Some(w8), w9));
    let original_a = a.trace(a_offset)?;
    require_state_commit(&original_a, &state, &state_uuid, t5, t6)?;
    let (_, a_publication) = one_commit(&original_a, &storage, RetainedMvCommit::Publication)?;
    ensure!(
        a_publication.expected_main_snapshot == Some(s8_id)
            && a_publication
                .aggregate_publication
                .is_some_and(|p| p.state_snapshot == t6)
    );
    ensure!(load_metadata(context, rest, "ns", &storage)? == s8);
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
            && load_metadata(context, rest, "ns", &storage)? == s8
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

    let b_trace = b.trace(b_offset)?;
    let applied_state = load_metadata(context, rest, "ns", &state)?;
    let t7 = window_snapshot(&applied_state)?;
    let applied_result = load_metadata(context, rest, "ns", &storage)?;
    let s9 = window_snapshot(&applied_result)?;
    ensure!(
        applied_state["table-uuid"] == leading_state["table-uuid"]
            && snapshot_parent(&applied_state, t7)? == t6
            && verify_result_topology(&applied_result, s8_id, s9, ResultPublicationShape::Full)?
                .is_some()
    );
    ensure!(state_window(&applied_state, t7, source_uuid)? == (Some(w9), w10));
    ensure!(
        publication_points(summary(&applied_result, s9)?)? == (t7, w10)
            && state_binding(&applied_result)? == (state.clone(), state_uuid.clone())
    );
    require_state_commit(&b_trace, &state, &state_uuid, t6, t7)?;
    let (s_request, published) = one_commit(&b_trace, &storage, RetainedMvCommit::Publication)?;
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
    ensure!(load_metadata(context, rest, "ns", &storage)? == applied_result);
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
    let cross_after = load_metadata(context, rest, "ns", &crossing_storage)?;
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
                    TrinoValue::Text((cold_total + 7).to_string()),
                ]]
    );

    let proof = PhysicalScope {
        state,
        state_uuid,
        storage,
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
            source_paths
                .iter()
                .any(|location| event.requested_get_for(location))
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
            "actual_plan": original_plan,  "actual_crossing": actual_crossing,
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
        TrinoValue::Text(total.to_string()),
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

fn actual_plan(before: &str, after: &str, name: &str, result: i64, state: i64) -> Result<String> {
    let delta = after
        .strip_prefix(before)
        .context("the peer FE log changed during refresh")?;
    let (result, state) = (format!("Some({result})"), format!("Some({state})"));
    let mut plans = delta.lines().filter(|line| {
        line.contains(novarocks_observation_markers::MV_AGGREGATE_REFRESH_PLANNED)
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

/// Prove from the stored files that both keys share one bucket and that B
/// withdrew only west. Returns the source files A read, all of which B avoided.
fn verify_physical_scope(
    context: &ScenarioContext,
    fixture: &ManagedMvRestFixture,
    point: &PhysicalScope,
) -> Result<BTreeSet<String>> {
    let artifacts = context
        .scenario_root()
        .join("aggregate-same-bucket-manifests");
    fs::create_dir(&artifacts)?;
    let proof = prove_physical_scope(context, &TableReader::new(fixture), point);
    fs::write(
        artifacts.join("physical-proof.json"),
        serde_json::to_vec_pretty(&json!({
            "point": point,
            "source_files": proof.as_ref().ok().map(|(paths, _)| paths),
            "scope_proof": proof.as_ref().ok().map(|(_, evidence)| evidence),
            "failure": proof.as_ref().err().map(|error| format!("{error:#}")),
        }))?,
    )?;
    let (paths, _) = proof.context("prove the exact T withdrawal and the published S bag")?;
    ensure!(
        paths.len() >= 2 && paths.iter().all(|path| path.starts_with("s3://")),
        "the source roster is not two or more S3 files: {paths:?}"
    );
    Ok(paths)
}

fn prove_physical_scope(
    context: &ScenarioContext,
    tables: &TableReader,
    point: &PhysicalScope,
) -> Result<(BTreeSet<String>, Value)> {
    let state = tables.open(context, "ns", &point.state)?;
    let source = tables.open(context, "ns", SOURCE)?;
    let result = tables.open(context, "ns", &point.storage)?;
    state.require_uuid(&point.state_uuid)?;
    state.require_window(point.applied_state, point.leading_state)?;
    result.require_uuid(&point.result_uuid)?;
    result.require_head(point.published_result)?;
    source.require_head(point.applied_source)?;

    let original = state_groups(&state, point.original_state)?;
    let leading = state_groups(&state, point.leading_state)?;
    let applied = state_groups(&state, point.applied_state)?;
    let leading_files = state.files(point.leading_state)?;
    let applied_files = state.files(point.applied_state)?;
    let hash_field = state.long_field("_mv_group_hash")?;
    for (groups, files) in [
        (&original, &state.files(point.original_state)?),
        (&leading, &leading_files),
    ] {
        ensure!(
            groups.keys().eq(["east", "west"].iter())
                && format!("{:016x}", groups["east"].cells[2].as_long()?) == "04ba025a3168cf21"
                && format!("{:016x}", groups["west"].cells[2].as_long()?) == "a73726308f652047",
            "the rows do not contain the independent full hashes at their exact T: {groups:?}"
        );
        for row in groups.values() {
            ensure!(
                files[&row.file].partition(hash_field, Transform::Bucket(16))? == Cell::Int(8),
                "the manifest data tuples did not place both full keys in bucket 8: {row:?}"
            );
        }
    }
    let (east, west) = (&leading["east"], &leading["west"]);
    ensure!(
        original["east"].cells[3] == Cell::Long(COLD_ROWS)
            && east.cells[3] == Cell::Long(COLD_ROWS + 1)
            && original["west"] == *west
            && west.cells[3] == Cell::Long(1),
        "A did not move exactly the east state while keeping west"
    );
    ensure!(
        applied.len() == 1 && applied.get("east") == Some(east),
        "B rewrote the other same-bucket group or retained west: {applied:?}"
    );
    ensure!(
        applied_files
            .keys()
            .all(|path| leading_files.contains_key(path))
            && leading_files
                .keys()
                .all(|path| applied_files.contains_key(path) || *path == west.file),
        "B installed new state data or retired an unrelated file"
    );
    let withdrawal = match applied_files.get(&west.file) {
        None => json!({"retired_file": west.file, "position": west.position}),
        // The physical reader accepts only a Puffin vector that references
        // this file and has a blob range.
        Some(file) => {
            let previous = state.deleted_positions(&leading_files[&west.file])?;
            let current = state.deleted_positions(file)?;
            ensure!(
                !file.deletes.is_empty()
                    && !previous.contains(west.position)
                    && current.contains(west.position)
                    && current.cardinality() == previous.cardinality() + 1,
                "B did not add exactly west's actual row position"
            );
            json!({
                "dv_file": file.deletes[0].file.file_path(),
                "west_file": west.file,
                "position": west.position,
            })
        }
    };

    let region_field = source.field("region")?.id;
    let before = source.files(point.leading_source)?;
    let after = source.files(point.applied_source)?;
    let mut regions = BTreeMap::<Cell, BTreeSet<&String>>::new();
    for (path, file) in &before {
        regions
            .entry(file.partition(region_field, Transform::Identity)?)
            .or_default()
            .insert(path);
    }
    ensure!(
        regions.keys().eq(["east", "west"].map(Cell::text).iter())
            && after
                .keys()
                .eq(regions[&Cell::text("east")].iter().copied()),
        "the exact west To slice was not empty or its complement changed"
    );

    let visible = result.bag(point.published_result, &["region", "store", "n", "total"])?;
    let cold_total = (1..=COLD_ROWS).map(|n| n % 8191).sum::<i64>();
    ensure!(
        visible
            == [vec![
                Cell::text("east"),
                Cell::text(STORE),
                Cell::Long(COLD_ROWS + 1),
                Cell::Decimal(38, 0, i128::from(cold_total + 7)),
            ]],
        "externally pinned S did not contain the complete final east-only bag: {visible:?}"
    );
    let evidence = json!({"bucket": 8, "east": east, "withdrawal": withdrawal, "visible": visible});
    Ok((before.into_keys().collect(), evidence))
}

/// The rows of one exact T snapshot by region.
fn state_groups(state: &PhysicalTable, snapshot: i64) -> Result<BTreeMap<String, Row>> {
    const COLUMNS: [&str; 4] = [
        "_mv_key_0",
        "_mv_key_1",
        "_mv_group_hash",
        "_mv_group_count",
    ];
    let mut groups = BTreeMap::new();
    for row in state.rows(snapshot, &COLUMNS)? {
        ensure!(
            row.cells[1] == Cell::text(STORE),
            "unexpected group key at exact T {snapshot}: {row:?}"
        );
        let region = row.cells[0].as_text()?.to_owned();
        ensure!(
            groups.insert(region, row).is_none(),
            "duplicate persisted group at exact T {snapshot}"
        );
    }
    Ok(groups)
}
