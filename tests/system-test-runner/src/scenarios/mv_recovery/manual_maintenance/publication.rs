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
use crate::scenarios::mv_recovery::private_aggregate_concurrent::rewrite_oracle::COMPACTION_COLD_KEY;
use novarocks_cluster_harness::mv_snapshot_oracle::REFRESH_STATE;

pub(super) fn run(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    objects: &S3WriteFault,
    tables: &Tables,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let view = view_metadata(context, rest, RESULT)?;
    let [_, original] = tables.load(context, rest)?;
    let t5 = window_snapshot(&original)?;
    let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let uuid = source["table-uuid"]
        .as_str()
        .context("source UUID absent")?;
    let w8 = window_snapshot(&source)?;
    ensure!(state_window(&original, t5, uuid)?.1 == w8);
    conn.execute("INSERT INTO aggregate_orders VALUES ('east',30)")?;
    conn.execute("DELETE FROM aggregate_orders WHERE region='east' AND amount=30")?;
    let advanced = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let w10 = window_snapshot(&advanced)?;
    ensure!(w8 != w10);
    let before = tables.counts(proxy);
    conn.execute(REFRESH)?;
    let [published, t] = tables.load(context, rest)?;
    let s10 = window_snapshot(&published)?;
    let publication = summary(&published, s10)?;
    ensure!(
        publication_points(publication)? == (t5, w10) && t == original,
        "net-zero progress rewrote T or failed to advance P"
    );
    let commits = tables.counts(proxy);
    require_content_commit_count(before[0], commits[0], 1)?;
    require_content_commit_count(before[1], commits[1], 0)?;
    let compacted = optimize(context, &mut conn, fixture, proxy, tables)?;
    let t6 = window_snapshot(&compacted[1])?;
    let s11 = window_snapshot(&compacted[0])?;
    ensure!(
        summary(&compacted[0], s10)? == publication
            && summary(&compacted[0], s11)?[wire::RECORD].is_null()
    );
    // The source endpoint in T5 is now absent. P is the only correct
    // continuation, even after expiry removes the direct T parent.
    let source = commit_updates(
        context,
        rest,
        "ns",
        "aggregate_orders",
        &advanced,
        vec![json!({"action":"remove-snapshots","snapshot-ids":[w8]})],
        "retire-source-anchor",
    )?;
    ensure!(summary(&source, w8).is_err() && window_snapshot(&source)? == w10);
    require_metrics(&conn.execute(EXPIRE)?, &[])?;
    let [retained_s, retained_t] = tables.load(context, rest)?;
    ensure!(window_snapshot(&retained_s)? == s11 && summary(&retained_s, s10)? == publication);
    ensure!(
        window_snapshot(&retained_t)? == t6 && summary(&retained_t, t5).is_err(),
        "T retained an unnecessary direct parent"
    );
    ensure!(view_metadata(context, rest, RESULT)? == view);
    save(
        context,
        "retained",
        &json!({"S":retained_s,"T":retained_t,"source":source,"T5":t5,"T6":t6,"W8":w8,"W10":w10}),
    )?;
    let counts = tables.counts(proxy);
    require_no_change_refresh(context, &mut conn, REFRESH)?;
    ensure!(counts == tables.counts(proxy));
    assert_visible(context, &mut conn, fixture, objects, tables, w10, 30)?;
    drop(conn);
    let mut conn = reopen(
        context,
        CATALOG,
        "reopen the original storage following public expiry",
    )?;
    assert_visible(context, &mut conn, fixture, objects, tables, w10, 30)?;
    conn.execute("UPDATE aggregate_orders SET amount=26 WHERE region='east' AND amount=20")?;
    let updated = load_metadata(context, rest, "ns", "aggregate_orders")?;
    let w11 = window_snapshot(&updated)?;
    ensure!(w11 != w10);
    let explain = mv_text_lines(&conn.execute(format!("EXPLAIN {REFRESH}"))?)?;
    let expected =
        format!("Aggregate result publication: ApplyChanges {{ from_state_snapshot: {t6} }}");
    ensure!(
        explain.iter().any(|(line,)| line == &expected),
        "expected {expected}: {explain:?}"
    );
    let start = objects.events().len();
    let before = tables.counts(proxy);
    let refresh = conn.execute(REFRESH)?;
    let strategy = private_aggregate::require_strategy(context.handle(), "AggregateIncremental")?;
    for (a, b) in before.into_iter().zip(tables.counts(proxy)) {
        require_content_commit_count(a, b, 1)?;
    }
    let [s, t] = tables.load(context, rest)?;
    let head = window_snapshot(&t)?;
    ensure!(
        private_aggregate::state_update(&t, head)? == [1]
            && state_window(&t, head, uuid)? == (Some(w10), w11),
        "T did not continue at P's endpoint"
    );
    TableReader::new(fixture)
        .open(context, "ns", &tables.state)?
        .require_window(head, t6)?;
    private_aggregate::require_delta(&s, s11)?;
    ensure!(publication_points(summary(&s, window_snapshot(&s)?)?)? == (head, w11));
    let trace = objects.events();
    let reads = &trace[start..];
    let source_reads = private_aggregate::data_requests(reads, &updated, S3Operation::Get)?;
    ensure!(
        !source_reads.is_empty()
            && tables
                .cold_files
                .iter()
                .all(|path| !source_reads.contains(path.as_str())),
        "the incremental refresh scanned the unchanged history"
    );
    let compacted_t = TableReader::new(fixture)
        .open(context, "ns", &tables.state)?
        .files(t6)?;
    ensure!(
        compacted_t
            .keys()
            .any(|file| reads.iter().any(|event| event.completed_get_for(file))),
        "the original refresh did not consume the compacted T"
    );
    save(
        context,
        "incremental",
        &json!({"S":s,"T":t,"source":updated,"W11":w11,"strategy":strategy,"explain":explain,"reads":reads,"query":refresh.query_id}),
    )?;
    let counts = tables.counts(proxy);
    require_no_change_refresh(context, &mut conn, REFRESH)?;
    ensure!(counts == tables.counts(proxy));
    assert_visible(context, &mut conn, fixture, objects, tables, w11, 36)
}

/// Measure both deltas from independent manifest traversal. A statement
/// reporting successful no-work for either table cannot satisfy this oracle.
pub(super) fn optimize(
    context: &ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    proxy: &FixtureControl,
    tables: &Tables,
) -> Result<[Value; 2]> {
    let reader = TableReader::new(fixture);
    let before = tables.load(context, fixture.rest_uri())?;
    let counts = tables.counts(proxy);
    let result = conn.execute(OPTIMIZE)?;
    let after = tables.load(context, fixture.rest_uri())?;
    let mut replaced = 0;
    let mut added = 0;
    for (index, name) in tables.names().into_iter().enumerate() {
        let table = reader.open(context, "ns", name)?;
        let prior = window_snapshot(&before[index])?;
        let head = window_snapshot(&after[index])?;
        table.require_window(head, prior)?;
        ensure!(
            summary(&after[index], head)?["operation"] == "replace"
                && after[index]["table-uuid"] == before[index]["table-uuid"]
        );
        let old = table.files(prior)?;
        let new = table.files(head)?;
        ensure!(
            new.len() < old.len() && old.values().all(|file| file.deletes.is_empty()),
            "expected mergeable small files on {name}, found {} -> {}",
            old.len(),
            new.len()
        );
        replaced += i64::try_from(old.keys().filter(|path| !new.contains_key(*path)).count())?;
        added += i64::try_from(new.keys().filter(|path| !old.contains_key(*path)).count())?;
        require_content_commit_count(counts[index], proxy.mutation_counts("ns", name), 1)?;
    }
    require_metrics(
        &result,
        &[
            ("rewritten_data_files_count", replaced),
            ("removed_delete_files_count", 0),
            ("added_data_files_count", added),
        ],
    )?;
    save(
        context,
        "optimized",
        &json!({"before":before,"after":after,"replaced":replaced,"added":added,"query":result.query_id}),
    )?;
    Ok(after)
}

pub(super) fn assert_visible(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    fixture: &ManagedMvRestFixture,
    objects: &S3WriteFault,
    tables: &Tables,
    endpoint: i64,
    east: i64,
) -> Result<()> {
    let rest = fixture.rest_uri();
    let s = load_metadata(context, rest, "ns", &tables.result)?;
    let mut oracle = connect(context)?;
    oracle.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let expected = oracle.execute(format!(
        "SELECT region,COUNT(*) AS orders,SUM(amount) AS total FROM {CATALOG}.ns.aggregate_orders FOR VERSION AS OF {endpoint} GROUP BY region ORDER BY region"
    ))?;
    let start = objects.events().len();
    let visible =
        conn.execute("SELECT region,orders,total FROM aggregate_orders_mv ORDER BY region")?;
    let events = objects.events();
    let trace = &events[start..];
    let source = load_metadata(context, rest, "ns", "aggregate_orders")?;
    ensure!(
        visible.rows == expected.rows
            && !private_aggregate::data_requests(trace, &s, S3Operation::Get)?.is_empty()
            && private_aggregate::data_requests(trace, &source, S3Operation::Get)?.is_empty(),
        "point read must scan S, not expand the query"
    );
    let east_count = 2;
    let label = format!("visible-{}", visible.query_id);
    CapturedStorage::capture(context, rest, RESULT)?.assert_aggregate_rows(
        context,
        &StorageRowOracle::new(fixture),
        &s,
        "orders",
        &[
            ("east", east_count, east),
            ("west", 1, 7),
            (
                COMPACTION_COLD_KEY,
                196608,
                (1..=196608).map(|n| n % 8191).sum(),
            ),
        ],
        &label,
    )?;
    conn.execute("SET SESSION novarocks_enable_materialized_view_rewrite = true")?;
    let explain = mv_text_lines(
        &conn.execute("EXPLAIN SELECT region,SUM(amount) FROM aggregate_orders GROUP BY region")?,
    )?;
    ensure!(
        explain
            .iter()
            .any(|(line,)| line.contains("rewritten with mv: aggregate_orders_mv")),
        "aggregate rewrite missed: {explain:?}"
    );
    save(
        context,
        &label,
        &json!({"endpoint":endpoint,"east":east,"rows":format!("{:?}",visible.rows),"query":visible.query_id,"explain":explain,"record_on_head":summary(&s,window_snapshot(&s)?)?[REFRESH_STATE].is_string(),"snapshot":window_snapshot(&s)?}),
    )
}
