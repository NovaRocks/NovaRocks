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

use super::private_aggregate::{publication_points, state_binding, summary};
use super::*;
use crate::scenarios::mv_uea7_documents::wire::{proto_fields, record};
use crate::scenarios::sql_execution_controls::{SqlIntentOwner, StatementSpec};
use novarocks_cluster_harness::publication_catalog::{
    CatalogRequestEvent, CatalogRequestObservation,
};
use novarocks_dev_controls::QueryLifecycleFaultKind;
use serde_json::{Value, json};

const CATALOG: &str = "system_mv_external";
const NS: &str = "ns";
const HISTORY_ROWS: i64 = 196_608;
const STATE_RECORD: &str = "novarocks.doc.v2.record.novarocks.mv.aggregate-state~aggregate-state";
const HEALTHY_TOKEN: &str = "withdrawal-healthy";
const HEALTHY_PHASE: &str = "aggregate-state-committed";

const SUMMARY_TOKEN: &str = "omit-original-state-summary";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Reuse,
    ForceFull,
    ScanCost,
    Healthy,
    MissingSummary,
}

impl Case {
    fn label(self) -> &'static str {
        match self {
            Self::Reuse => "reuse",
            Self::ForceFull => "forced",
            Self::ScanCost => "cost",
            Self::Healthy => "healthy",
            Self::MissingSummary => "no_summary",
        }
    }
    fn source(self) -> &'static str {
        match self {
            Self::Reuse => "reuse_orders",
            Self::ForceFull => "forced_orders",
            Self::ScanCost => "cost_orders",
            Self::Healthy => "healthy_orders",
            Self::MissingSummary => "no_summary_orders",
        }
    }
    fn target(self) -> &'static str {
        match self {
            Self::Reuse => "reuse_mv",
            Self::ForceFull => "forced_mv",
            Self::ScanCost => "cost_mv",
            Self::Healthy => "healthy_mv",
            Self::MissingSummary => "no_summary_mv",
        }
    }
    fn refresh(self) -> String {
        format!("REFRESH MATERIALIZED VIEW {}", qualified(self.target()))
    }

    fn add_east(self, rows: &str) -> String {
        format!("INSERT INTO {} VALUES {rows}", qualified(self.source()))
    }

    fn cancel(self) -> String {
        format!(
            "DELETE FROM {} WHERE region = 'east' AND amount = 30",
            qualified(self.source())
        )
    }
}

pub(super) fn fault_specs(cluster_size: usize) -> Vec<StatementSpec> {
    [Case::Reuse, Case::ForceFull, Case::ScanCost]
        .into_iter()
        .map(|case| StatementSpec {
            sql: case.refresh(),
            faults: (0..cluster_size)
                .map(|index| {
                    (
                        index,
                        QueryLifecycleFaultKind::MvContentApplyDropInsert.as_str(),
                    )
                })
                .collect(),
            observations: vec![],
        })
        .collect()
}

pub(super) fn summary_grant() -> novarocks_dev_controls::session::DomainGrant {
    control_plan::omit_state_summary(CATALOG, NS, Case::MissingSummary.target(), SUMMARY_TOKEN)
}
pub(super) fn healthy_grant(root: &Path) -> Result<novarocks_dev_controls::session::DomainGrant> {
    let hold = healthy_hold(root);
    fs::create_dir_all(&hold)?;
    control_plan::recovery(
        HEALTHY_TOKEN,
        CATALOG,
        NS,
        Case::Healthy.target(),
        HEALTHY_PHASE,
        HEALTHY_TOKEN,
        &hold,
    )
}

fn healthy_hold(root: &Path) -> PathBuf {
    root.join(HEALTHY_TOKEN)
}

struct PreparedCase {
    case: Case,
    artifact: PathBuf,
    storage: String,
    state: String,
    state_uuid: String,
    old_s: Value,
    old_t: Value,
    old_source: i64,
    s8: i64,
    t5: i64,
}

pub(super) struct PreparedCases {
    missing: [PreparedCase; 3],
    summary: PreparedCase,
    healthy: PreparedCase,
}

/// The exact selected fault belongs to the initial FE. Prepare the disjoint
/// instances before changing FE processes in the rest of this scenario.
pub(super) fn prepare(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    faults: &SqlIntentOwner,
) -> Result<PreparedCases> {
    Ok(PreparedCases {
        missing: [
            prepare_case(
                context,
                conn,
                rest,
                proxy,
                Case::Reuse,
                Some(faults.take(0)?),
            )?,
            prepare_case(
                context,
                conn,
                rest,
                proxy,
                Case::ForceFull,
                Some(faults.take(1)?),
            )?,
            prepare_case(
                context,
                conn,
                rest,
                proxy,
                Case::ScanCost,
                Some(faults.take(2)?),
            )?,
        ],
        summary: prepare_case(context, conn, rest, proxy, Case::MissingSummary, None)?,
        healthy: prepare_case(context, conn, rest, proxy, Case::Healthy, None)?,
    })
}

fn prepare_case(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    case: Case,
    fault: Option<SelectedStatement>,
) -> Result<PreparedCase> {
    let artifact = context
        .scenario_root()
        .join(format!("aggregate-withdrawal-{}", case.label()));
    fs::create_dir(&artifact)?;
    let source = qualified(case.source());
    let target = qualified(case.target());
    execute(
        context,
        conn,
        "create an independent signed-window source",
        &format!("CREATE TABLE {source} (region VARCHAR, amount BIGINT) WITH (format_version=3)"),
    )?;
    execute(
        context,
        conn,
        "populate separately stored unchanged history",
        &format!(
            "INSERT INTO {source} SELECT 'west', mod(n, 8191) FROM TABLE(sequence(1, {HISTORY_ROWS})) AS history(n)"
        ),
    )?;
    execute(
        context,
        conn,
        "create the independent aggregate result",
        &format!(
            "CREATE MATERIALIZED VIEW {target} AS SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM {source} GROUP BY region"
        ),
    )?;
    execute(
        context,
        conn,
        "publish the west-only starting state",
        &case.refresh(),
    )?;
    let storage = current_mv_storage_name(context, rest, NS, case.target())?;
    let baseline_s = load_metadata(context, rest, NS, &storage)?;
    let (state, state_uuid) = state_binding(&baseline_s)?;
    let original_t = load_metadata(context, rest, NS, &state)?;
    let before_source = window_snapshot(&load_metadata(context, rest, NS, case.source())?)?;
    ensure!(
        publication_points(summary(&baseline_s, window_snapshot(&baseline_s)?)?)?
            == (window_snapshot(&original_t)?, before_source)
    );

    execute(
        context,
        conn,
        "add a new east group with visible total thirty",
        &case.add_east("('east', 10), ('east', 20)"),
    )?;
    let old_source = window_snapshot(&load_metadata(context, rest, NS, case.source())?)?;
    let baseline_offset = proxy.request_observations()?.len();
    let s_before_update = proxy.mutation_counts(NS, &storage);
    let t_before_update = proxy.mutation_counts(NS, &state);
    let inject_missing = fault.is_some();
    let (terminal, hits) = if let Some(selected) = fault {
        let (terminal, hits) = run_missing_insert(context, conn, &case.refresh(), selected)?;
        (terminal, Some(hits))
    } else {
        (
            query(
                context,
                conn,
                &case.refresh(),
                "publish the healthy east group",
            )?,
            None,
        )
    };
    let old_s = load_metadata(context, rest, NS, &storage)?;
    let old_t = load_metadata(context, rest, NS, &state)?;
    let s8 = window_snapshot(&old_s)?;
    let t5 = window_snapshot(&old_t)?;
    let requests = proxy.request_observations()?;
    write_json(
        &artifact,
        "01-prepared.json",
        &json!({
            "setup_reply": {"pages":terminal.pages,"update_count":terminal.update_count},
            "fault_hits":hits,"catalog_requests":&requests[baseline_offset..],
            "original_s":baseline_s,"original_t":original_t,"prepared_s":old_s,"prepared_t":old_t,
            "source_endpoint":old_source,
        }),
    )?;
    require_content_commit_count(t_before_update, proxy.mutation_counts(NS, &state), 1)?;
    require_content_commit_count(s_before_update, proxy.mutation_counts(NS, &storage), 1)?;
    ensure!(
        s8 != window_snapshot(&baseline_s)?
            && publication_points(summary(&old_s, s8)?)? == (t5, old_source)
    );
    require_incremental_child(&old_t, window_snapshot(&original_t)?)?;
    compare_visible(
        context,
        conn,
        case,
        old_source,
        if inject_missing { None } else { Some((2, 30)) },
        Some((2, 30)),
    )?;
    Ok(PreparedCase {
        case,
        artifact,
        storage,
        state,
        state_uuid,
        old_s,
        old_t,
        old_source,
        s8,
        t5,
    })
}

fn run_missing_insert(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    sql: &str,
    selected: SelectedStatement,
) -> Result<(StatementResult, usize)> {
    let submitted = conn.submit(sql)?;
    let (pending, observation) = selected.arm_pending(context, submitted, sql)?;
    let cancel = pending.cancel_handle();
    let updated = conn.run_pending(pending);
    let hits = (|| {
        let mut hits = 0;
        for &(index, kind) in &selected.faults {
            hits += usize::from(context.handle().selected_query_lifecycle_fault_hit(
                index,
                kind,
                &selected.token,
            )?);
        }
        ensure!(
            hits == 1,
            "the selected east insertion had {hits} original fault hits"
        );
        Ok(hits)
    })();
    let mut cleanup = if mv_response_needs_cancel(&updated) {
        cancel
            .delete(selected.deadline)
            .map_err(anyhow::Error::from)
    } else {
        Ok(())
    };
    for &(index, kind) in &selected.faults {
        cleanup = control_plan::with_cleanup(
            cleanup,
            context
                .handle()
                .end_selected_query_lifecycle_fault(index, kind, &selected.token),
        );
    }
    cleanup = control_plan::with_cleanup(
        cleanup,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, selected.deadline),
    );
    let mut count = None;
    let checks = control_plan::with_cleanup(
        hits.map(|hits| {
            count = Some(hits);
        }),
        cleanup,
    );
    let response = mv_response_with_cleanup(updated, checks)??;
    Ok((
        response,
        count.context("no observed east insertion fault count")?,
    ))
}

pub(super) fn verify(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    row_reader: &StorageRowOracle,
    objects: &novarocks_cluster_harness::s3_write_fault::S3WriteFault,
    cases: PreparedCases,
) -> Result<()> {
    for prepared in cases.missing {
        conn = verify_missing(context, conn, rest, proxy, row_reader, objects, prepared)?;
    }
    verify_missing_summary(context, &mut conn, rest, proxy, cases.summary)?;
    verify_healthy(context, conn, rest, proxy, cases.healthy)
}

fn verify_missing(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    row_reader: &StorageRowOracle,
    objects: &novarocks_cluster_harness::s3_write_fault::S3WriteFault,
    prepared: PreparedCase,
) -> Result<SqlSession> {
    let case = prepared.case;
    let statement = case.refresh();
    let w9 = append_window(context, &mut conn, rest, &prepared)?;
    let a_before = observation(proxy, &prepared)?;
    let (original, original_pages) = observe_refresh(&mut conn, &statement);
    let a_after = observation(proxy, &prepared)?;
    let ahead = load_metadata(context, rest, NS, &prepared.state)?;
    let t6 = window_snapshot(&ahead)?;
    let a_requests = proxy.request_observations()?;
    write_json(
        &prepared.artifact,
        "02-a-withdrawal-failure.json",
        &json!({
            "client_receipts":original_pages, "source_endpoint":w9,
            "confirmed_state":ahead, "result":load_metadata(context, rest, NS, &prepared.storage)?,
            "mutations_before":a_before.receipt(),"mutations_after":a_after.receipt(),
            "requests":&a_requests[a_before.requests..],
        }),
    )?;
    require_insufficiency(original, "the result table")?;
    a_before.require(a_after, 1, 0)?;
    require_no_markers(&a_requests[a_before.requests..], &prepared)?;
    require_incremental_child(&ahead, prepared.t5)?;
    ensure!(
        prepared.old_s == load_metadata(context, rest, NS, &prepared.storage)?
            && ahead["table-uuid"].as_str() == Some(prepared.state_uuid.as_str())
    );

    let storage = CapturedStorage::capture(context, rest, case.target())?;
    ensure!(storage.name == prepared.storage);
    storage.assert_aggregate_rows(
        context,
        row_reader,
        &prepared.old_s,
        "orders",
        &[("west", HISTORY_ROWS, history_total())],
        case.label(),
    )?;
    let mut successor = restart_with_empty_store(context, conn)?;
    let cost = case == Case::ScanCost;
    let complete = case != Case::Reuse;
    let endpoint = if cost {
        let to = cancel_window(context, &mut successor, rest, case, w9)?;
        let source = load_metadata(context, rest, NS, case.source())?;
        ensure!(window_snapshot(&source)? == to);
        let update = query(
            context,
            &mut successor,
            &format!(
                "UPDATE {} SET amount = amount + 1 WHERE region = 'west'",
                qualified(case.source()),
            ),
            "advance the default-strategy source by rewriting every west contribution",
        )?;
        let updated_source = load_metadata(context, rest, NS, case.source())?;
        let updated_to = window_snapshot(&updated_source)?;
        write_json(
            &prepared.artifact,
            "06-cost-source-update.json",
            &json!({
                "from":w9,"prior_endpoint":to,"to":updated_to,
                "pages":update.pages,"update_count":update.update_count,
                "previous_source":source,"current_source":updated_source,
            }),
        )?;
        ensure!(
            updated_to != to
                && update.update_count == Some(HISTORY_ROWS as u64)
                && source["table-uuid"] == updated_source["table-uuid"]
                && updated_source["snapshots"]
                    .as_array()
                    .is_some_and(|snapshots| {
                        snapshots.iter().any(|snapshot| {
                            snapshot["snapshot-id"].as_i64() == Some(updated_to)
                                && snapshot["parent-snapshot-id"].as_i64() == Some(to)
                        })
                    }),
            "bulk UPDATE did not publish the direct source child for every west row: {update:?}"
        );

        updated_to
    } else {
        w9
    };
    if case == Case::ForceFull {
        successor.execute(format!(
            "SET SESSION {CATALOG}.incremental_refresh_enabled=false"
        ))?;
    }
    ensure!(
        prepared.old_s == load_metadata(context, rest, NS, &prepared.storage)?
            && ahead == load_metadata(context, rest, NS, &prepared.state)?
    );
    let before = observation(proxy, &prepared)?;
    let lines = mv_text_lines(&successor.execute(format!("EXPLAIN {statement}"))?)?;
    let chosen = if complete { "Complete" } else { "None" };
    ensure!(
        lines
            .iter()
            .any(|(line,)| line == &format!("Aggregate state write: {chosen}"))
            && lines
                .iter()
                .any(|(line,)| line == "Aggregate result publication: Replace"),
        "unexpected plan: {lines:?}"
    );
    if cost {
        let delta = explained_scan_bytes(&lines, "Aggregate incremental scan bytes: ");
        let full = explained_scan_bytes(&lines, "Aggregate complete scan bytes: ");
        ensure!(
            delta.zip(full).is_some_and(|(d, f)| d > f),
            "missing cost crossover: {lines:?}"
        );
    }
    before.require(observation(proxy, &prepared)?, 0, 0)?;
    let io_offset = objects.events().len();
    let (terminal, receipts) = observe_refresh(&mut successor, &statement);
    let terminal = terminal?;
    crate::actors::sql::expect_update_count(&terminal, 2)?;
    let after = observation(proxy, &prepared)?;
    before.require(after, usize::from(complete), 1)?;
    let requests = proxy.request_observations()?;
    let trace = &requests[before.requests..];
    require_no_markers(trace, &prepared)?;
    let result = load_metadata(context, rest, NS, &prepared.storage)?;
    let state = load_metadata(context, rest, NS, &prepared.state)?;
    let source = load_metadata(context, rest, NS, case.source())?;
    let events = objects.events();
    let io = &events[io_offset..];
    use novarocks_cluster_harness::s3_write_fault::S3Operation;
    let source_reads = private_aggregate::data_requests(io, &source, S3Operation::Get)?;
    let state_reads = private_aggregate::data_requests(io, &state, S3Operation::Get)?;
    let t = window_snapshot(&state)?;
    ensure!(source_reads.is_empty() != complete && !state_reads.is_empty());
    ensure!(
        state["table-uuid"] == prepared.old_t["table-uuid"]
            && result["table-uuid"] == prepared.old_s["table-uuid"]
    );
    if complete {
        ensure!(t != t6 && private_aggregate::state_update(&state, t)? == [2]);
    } else {
        ensure!(ahead == state);
    }
    let s = window_snapshot(&result)?;
    private_aggregate_concurrent::verify_result_topology(
        &result,
        prepared.s8,
        s,
        private_aggregate_concurrent::ResultPublicationShape::Full,
    )?;
    ensure!(publication_points(summary(&result, s)?)? == (t, endpoint));
    let east = if cost { (2, 30) } else { (3, 60) };
    let west = history_total() + if cost { HISTORY_ROWS } else { 0 };
    storage.assert_aggregate_rows(
        context,
        row_reader,
        &result,
        "orders",
        &[("east", east.0, east.1), ("west", HISTORY_ROWS, west)],
        &format!("{}-published", case.label()),
    )?;
    successor.execute("SET SESSION novarocks_enable_materialized_view_rewrite=false")?;
    let oracle=successor.execute(format!("SELECT region,COUNT(*),SUM(amount) FROM {} FOR VERSION AS OF {endpoint} GROUP BY region ORDER BY region",qualified(case.source())))?;
    let mut expected = expected_bag(Some(east));
    expected[1][2] = TrinoValue::Integer(west);
    ensure!(oracle.rows == expected);
    write_json(
        &prepared.artifact,
        "03-successor.json",
        &json!({"plan":lines,"requests":trace,"receipts":receipts,"state":state,"result":result,"io":io}),
    )?;
    require_no_change_refresh(context, &mut successor, &statement)?;
    after.require(observation(proxy, &prepared)?, 0, 0)?;
    if case == Case::ForceFull {
        successor.execute(format!(
            "RESET SESSION {CATALOG}.incremental_refresh_enabled"
        ))?;
    }
    clean_case(context, &mut successor, rest, &prepared)?;
    Ok(successor)
}

fn verify_missing_summary(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    prepared: PreparedCase,
) -> Result<()> {
    let endpoint = append_window(context, conn, rest, &prepared)?;
    let sql = prepared.case.refresh();
    let before = observation(proxy, &prepared)?;
    let plan = mv_text_lines(&conn.execute(format!("EXPLAIN {sql}"))?)?;
    ensure!(
        plan.iter()
            .any(|(line,)| line == "Aggregate state write: Incremental")
    );
    let (terminal, pages) = observe_refresh(conn, &sql);
    let failure = terminal.expect_err("missing T withdrawal summary must fail");
    let error = mv_public_error(&failure)?;
    ensure!(
        error
            .message
            .contains("Aggregate MV computation lacks withdrawal verification for the state table"),
        "unexpected failure: {error:?}"
    );
    let marker = format!(
        "{} catalog={CATALOG} namespace={NS} mv={} token={SUMMARY_TOKEN}",
        novarocks_observation_markers::MV_AGGREGATE_STATE_SUMMARY_OMITTED,
        prepared.case.target()
    );
    ensure!(
        context
            .handle()
            .fe_log_contents()?
            .matches(marker.as_str())
            .count()
            == 1
    );
    before.require(observation(proxy, &prepared)?, 0, 0)?;
    let requests = proxy.request_observations()?;
    let trace = &requests[before.requests..];
    for table in [&prepared.state, &prepared.storage] {
        ensure!(trace.iter().all(|e|!matches!(&e.event,CatalogRequestEvent::Received{method,path,..} if method=="POST" && path.ends_with(&format!("/namespaces/{NS}/tables/{table}")))));
    }
    ensure!(
        prepared.old_s == load_metadata(context, rest, NS, &prepared.storage)?
            && prepared.old_t == load_metadata(context, rest, NS, &prepared.state)?
    );
    write_json(
        &prepared.artifact,
        "02-omitted-summary.json",
        &json!({"marker":marker,"plan":plan,"terminal":pages,"requests":trace}),
    )?;
    conn.execute(&sql)?;
    before.require(observation(proxy, &prepared)?, 1, 1)?;
    let state = load_metadata(context, rest, NS, &prepared.state)?;
    require_incremental_child(&state, prepared.t5)?;
    let result = load_metadata(context, rest, NS, &prepared.storage)?;
    ensure!(
        publication_points(summary(&result, window_snapshot(&result)?)?)?
            == (window_snapshot(&state)?, endpoint)
    );
    compare_visible(
        context,
        conn,
        prepared.case,
        endpoint,
        Some((3, 60)),
        Some((3, 60)),
    )?;
    clean_case(context, conn, rest, &prepared)
}

fn explained_scan_bytes(lines: &[(String,)], prefix: &str) -> Option<u128> {
    let mut lines = lines.iter().filter_map(|(line,)| line.strip_prefix(prefix));
    let value = lines
        .next()?
        .strip_prefix("Some(")?
        .strip_suffix(')')?
        .parse()
        .ok()?;
    lines.next().is_none().then_some(value)
}

fn verify_healthy(
    context: &mut ScenarioContext,
    mut conn: SqlSession,
    rest: &str,
    proxy: &FixtureControl,
    prepared: PreparedCase,
) -> Result<()> {
    let case = prepared.case;
    let w9 = append_window(context, &mut conn, rest, &prepared)?;
    let a_before = observation(proxy, &prepared)?;
    let trigger = FileTrigger::create(
        &healthy_hold(context.scenario_root())
            .join(format!("mv-refresh-at-{HEALTHY_PHASE}.trigger")),
        &format!("token={HEALTHY_TOKEN}\n"),
    )?;
    let original = spawn_refresh(
        context.sql_user().to_owned(),
        context.trino_port(),
        CATALOG,
        case.target(),
        context.deadline(),
    );
    wait_for_fe_marker(
        context,
        &original,
        &format!(
            "{} phase={HEALTHY_PHASE} token={HEALTHY_TOKEN}",
            novarocks_observation_markers::MV_RECOVERY_PHASE,
        ),
        "hold healthy A after T and before S",
    )?;
    let ahead = load_metadata(context, rest, NS, &prepared.state)?;
    require_incremental_child(&ahead, prepared.t5)?;
    let t6 = window_snapshot(&ahead)?;
    ensure!(prepared.old_s == load_metadata(context, rest, NS, &prepared.storage)?);
    let a_after = observation(proxy, &prepared)?;
    a_before.require(a_after, 1, 0)?;
    let to = cancel_window(context, &mut conn, rest, case, w9)?;
    drop(conn);
    context.handle().kill_fe()?;
    expect_refresh_failure_after_fe_exit(context, original, "reap healthy A while withholding S")?;
    trigger.remove()?;
    context.handle().remove_stopped_fe_state_store()?;
    restart_coordinator(context, "start healthy B with an empty StateStore")?;
    let mut successor = connect(context)?;
    let b_before = observation(proxy, &prepared)?;
    let terminal = query(
        context,
        &mut successor,
        &case.refresh(),
        "replace S from the exact T after cancellation",
    )?;
    let b_after = observation(proxy, &prepared)?;
    let state = load_metadata(context, rest, NS, &prepared.state)?;
    let result = load_metadata(context, rest, NS, &prepared.storage)?;
    private_aggregate_concurrent::verify_result_topology(
        &result,
        prepared.s8,
        window_snapshot(&result)?,
        private_aggregate_concurrent::ResultPublicationShape::Full,
    )?;
    let requests = proxy.request_observations()?;
    write_json(
        &prepared.artifact,
        "02-healthy-replay.json",
        &json!({
            "source_enters":w9,"source_cancels":to,"a_committed_t":ahead,"final_t":state,"final_s":result,
            "terminal_pages":terminal.pages,"update_count":terminal.update_count,
            "a_mutations_before":a_before.receipt(),"a_mutations_after":a_after.receipt(),
            "b_mutations_before":b_before.receipt(),"b_mutations_after":b_after.receipt(),
            "a_requests":&requests[a_before.requests..a_after.requests],"b_requests":&requests[b_before.requests..],
        }),
    )?;
    b_before.require(b_after, 1, 1)?;
    require_no_markers(&requests[a_before.requests..a_after.requests], &prepared)?;
    require_no_markers(&requests[b_before.requests..], &prepared)?;
    require_incremental_child(&state, t6)?;
    let t7 = window_snapshot(&state)?;
    let s9 = window_snapshot(&result)?;
    ensure!(
        s9 != prepared.s8
            && publication_points(summary(&result, s9)?)? == (t7, to)
            && state_binding(&result)? == (prepared.state.clone(), prepared.state_uuid.clone())
            && state["table-uuid"].as_str() == Some(prepared.state_uuid.as_str())
    );
    compare_visible(
        context,
        &mut successor,
        case,
        to,
        Some((2, 30)),
        Some((2, 30)),
    )?;
    clean_case(context, &mut successor, rest, &prepared)
}

#[derive(Clone, Copy)]
struct Observation {
    result: MutationCounts,
    state: MutationCounts,
    requests: usize,
}

impl Observation {
    fn require(self, after: Self, t_writes: usize, s_writes: usize) -> Result<()> {
        require_content_commit_count(self.state, after.state, t_writes)?;
        require_content_commit_count(self.result, after.result, s_writes)
    }

    fn receipt(self) -> Value {
        let writes = |table: MutationCounts| {
            json!({
                "commits_forwarded":table.table_commit_forwarded,
                "commits_succeeded":table.table_commit_succeeded,
                "commits_pending":table.table_commit_pending,
            })
        };
        json!({"state":writes(self.state),"result":writes(self.result)})
    }
}

fn observation(proxy: &FixtureControl, prepared: &PreparedCase) -> Result<Observation> {
    Ok(Observation {
        result: proxy.mutation_counts(NS, &prepared.storage),
        state: proxy.mutation_counts(NS, &prepared.state),
        requests: proxy.request_observations()?.len(),
    })
}

fn require_no_markers(trace: &[CatalogRequestObservation], prepared: &PreparedCase) -> Result<()> {
    let result_path = format!("/namespaces/{NS}/tables/{}", prepared.storage);
    let state_path = format!("/namespaces/{NS}/tables/{}", prepared.state);
    for request in trace {
        if let CatalogRequestEvent::Received {
            path,
            mv_commit: Some(commit),
            ..
        } = &request.event
            && (path.ends_with(&result_path) || path.ends_with(&state_path))
        {
            ensure!(
                commit
                    .set_marker_keys
                    .iter()
                    .all(|key| !key.contains("~pending~") && !key.contains("~invalid~")),
                "private aggregate recovery issued an old Pending or Invalid mutation: {request:?}"
            );
        }
    }
    Ok(())
}

fn append_window(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    prepared: &PreparedCase,
) -> Result<i64> {
    let case = prepared.case;
    ensure!(
        prepared.old_s == load_metadata(context, rest, NS, &prepared.storage)?
            && prepared.old_t == load_metadata(context, rest, NS, &prepared.state)?
            && window_snapshot(&load_metadata(context, rest, NS, case.source())?)?
                == prepared.old_source
    );
    execute(
        context,
        conn,
        "append a separate thirty-unit source change",
        &case.add_east("('east', 30)"),
    )?;
    let source = load_metadata(context, rest, NS, case.source())?;
    let w9 = window_snapshot(&source)?;
    ensure!(w9 != prepared.old_source);
    Ok(w9)
}

fn cancel_window(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    case: Case,
    previous: i64,
) -> Result<i64> {
    let deleted = query(
        context,
        conn,
        &case.cancel(),
        "cancel the one newly added source order",
    )?;
    ensure!(
        deleted.update_count == Some(1),
        "cancellation must delete exactly the newly added row: {deleted:?}"
    );
    let to = window_snapshot(&load_metadata(context, rest, NS, case.source())?)?;
    ensure!(to != previous);
    Ok(to)
}

fn restart_with_empty_store(context: &mut ScenarioContext, conn: SqlSession) -> Result<SqlSession> {
    drop(conn);
    context.handle().kill_fe()?;
    context.handle().remove_stopped_fe_state_store()?;
    restart_coordinator(
        context,
        "restart B from external T and S with no saved StateStore",
    )?;
    connect(context)
}

fn require_incremental_child(metadata: &Value, parent: i64) -> Result<()> {
    let id = window_snapshot(metadata)?;
    let latest = metadata["snapshots"]
        .as_array()
        .context("T history is absent")?
        .iter()
        .find(|row| row["snapshot-id"].as_i64() == Some(id))
        .context("current T is absent")?;
    let state = record(
        latest["summary"][STATE_RECORD]
            .as_str()
            .context("T did not publish its original state record")?,
    )?;
    ensure!(
        id != parent
            && latest["parent-snapshot-id"].as_i64() == Some(parent)
            && proto_fields(&state.payload)?
                .iter()
                .any(|(tag, bytes)| *tag == 4 && bytes == &[1]),
        "the statement did not publish one incremental state child"
    );
    Ok(())
}

fn observe_refresh(
    conn: &mut SqlSession,
    statement: &str,
) -> (
    std::result::Result<StatementResult, StatementFailure>,
    Vec<Value>,
) {
    let mut receipts = Vec::new();
    let result = conn.execute_observed(statement, |phase, trace| {
        receipts.push(json!({
            "phase":phase,"query_id":trace.query_id,"pages":trace.pages,
            "statement_state":trace.state,"update_count":trace.update_count,
            "failure":trace.failure,
        }));
    });
    (result, receipts)
}

fn require_insufficiency(
    result: std::result::Result<StatementResult, StatementFailure>,
    input: &str,
) -> Result<()> {
    let failure = match result {
        Err(error) => error,
        Ok(terminal) => bail!("expected a withdrawal refusal for {input}, received {terminal:?}"),
    };
    let error = mv_public_error(&failure)?;
    ensure!(error.error_name == "GENERIC_USER_ERROR" && error.error_type == "USER_ERROR"
        && error.message.contains(&format!("Aggregate MV withdrawal verification failed for {input}: requested 1, matched 0, insufficient keys 1")),
        "unexpected original withdrawal refusal: {error:?}"
    );
    Ok(())
}

fn compare_visible(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    case: Case,
    endpoint: i64,
    visible_east: Option<(i64, i64)>,
    source_east: Option<(i64, i64)>,
) -> Result<()> {
    let result = query(
        context,
        conn,
        &format!(
            "SELECT region, orders, total FROM {} ORDER BY region",
            qualified(case.target())
        ),
        "read the actual aggregate result bag",
    )?;
    let mut oracle_session = connect(context)?;
    oracle_session.execute("SET SESSION novarocks_enable_materialized_view_rewrite = false")?;
    let oracle = query(
        context,
        &mut oracle_session,
        &format!(
            "SELECT region, COUNT(*) AS orders, SUM(amount) AS total FROM {} FOR VERSION AS OF {endpoint} GROUP BY region ORDER BY region",
            qualified(case.source())
        ),
        "verify the exact frozen input aggregate bag",
    )?;
    ensure!(
        result.rows == expected_bag(visible_east) && oracle.rows == expected_bag(source_east),
        "visible or source bag is different: {result:?} versus {oracle:?}"
    );
    Ok(())
}

fn expected_bag(east: Option<(i64, i64)>) -> Vec<Vec<TrinoValue>> {
    let row = |region: &str, count, sum| {
        vec![
            TrinoValue::Text(region.into()),
            TrinoValue::Integer(count),
            TrinoValue::Integer(sum),
        ]
    };
    let mut rows = Vec::new();
    if let Some((count, sum)) = east {
        rows.push(row("east", count, sum));
    }
    rows.push(row("west", HISTORY_ROWS, history_total()));
    rows
}

fn history_total() -> i64 {
    (1..=HISTORY_ROWS).map(|n| n % 8191).sum()
}

fn clean_case(
    context: &mut ScenarioContext,
    conn: &mut SqlSession,
    rest: &str,
    prepared: &PreparedCase,
) -> Result<()> {
    let case = prepared.case;
    execute(
        context,
        conn,
        "drop the isolated result and its owned aggregate state",
        &format!("DROP MATERIALIZED VIEW {}", qualified(case.target())),
    )?;
    execute(
        context,
        conn,
        "drop the independently owned order source",
        &format!("DROP TABLE {}", qualified(case.source())),
    )?;
    let client = Client::builder()
        .no_proxy()
        .timeout(context.remaining("observe withdrawal fixture cleanup")?)
        .build()?;
    let mut statuses = Vec::new();
    let mut present = Vec::new();
    for table in [
        prepared.storage.as_str(),
        prepared.state.as_str(),
        case.source(),
    ] {
        let response = client
            .get(format!(
                "{}/v1/namespaces/{NS}/tables/{table}",
                rest.trim_end_matches('/')
            ))
            .send()?;
        statuses.push(json!({"table":table,"http_status":response.status().as_u16()}));
        if response.status() != reqwest::StatusCode::NOT_FOUND {
            present.push((table, response.status()));
        }
    }
    write_json(
        &prepared.artifact,
        "cleanup.json",
        &json!({"owned_state_uuid":prepared.state_uuid,"direct_catalog_absence":statuses}),
    )?;
    ensure!(
        present.is_empty(),
        "withdrawal fixture table absence is unproved: {present:?}"
    );
    Ok(())
}

fn qualified(table: &str) -> String {
    format!("{CATALOG}.{NS}.{table}")
}

fn write_json(root: &Path, name: &str, value: &Value) -> Result<()> {
    fs::write(root.join(name), serde_json::to_vec_pretty(value)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Int64Array};
    use arrow_schema::DataType;
    use novarocks_builtin_functions::builtin_engine_function_catalog;
    use novarocks_functions::AggregateMaintenanceContract;
    use novarocks_functions::AggregateMaintenanceError;
    use novarocks_functions::AggregateMaintenanceValue;
    use novarocks_functions::AggregateNumericResult;
    use novarocks_functions::AggregateStateInconsistency;
    use novarocks_functions::FunctionArgument;
    use novarocks_functions::FunctionBindingRequest;
    use novarocks_functions::FunctionKind;
    use novarocks_functions::FunctionValueType;
    use novarocks_functions::KernelEvaluationControl;
    use novarocks_functions::KernelFailure;
    use novarocks_scalar_types::{
        CompileControlError, CompilePhase, DecimalOverflowPolicy, PureCompileControl,
    };
    use std::{sync::Arc, time::Duration};

    struct Control;

    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }

    impl KernelEvaluationControl for Control {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            Ok(())
        }

        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("the aggregate maintenance owner does not wait")
        }
    }

    #[test]
    fn t_side_excess_retraction_precedes_group_retirement() {
        let values = Arc::new(Int64Array::from(vec![30, 7])) as ArrayRef;
        let amount = AggregateMaintenanceValue::try_new(&values, 0).unwrap();
        let distinct_amount = AggregateMaintenanceValue::try_new(&values, 1).unwrap();
        let args = [FunctionArgument::Value {
            value_type: FunctionValueType::new(DataType::Int64, true),
            constant: None,
        }];
        for (name, visible) in [
            ("count", AggregateNumericResult::Count(1)),
            ("sum", AggregateNumericResult::BigInt(Some(30))),
        ] {
            let binding = builtin_engine_function_catalog()
                .resolve_bound_user(
                    name,
                    FunctionKind::Aggregate,
                    FunctionBindingRequest {
                        arguments: &args,
                        logical_argument_count: 1,
                        expected_result_type: None,
                    },
                    &Control,
                )
                .unwrap();
            let owner = AggregateMaintenanceContract::for_binding(
                &binding,
                false,
                DecimalOverflowPolicy::ReportError,
                None,
            )
            .unwrap();
            let mut seed = owner.numeric_delta().unwrap();
            seed.add(Some(amount), 1, &Control).unwrap();
            let old = seed
                .apply(owner.numeric_empty_state().unwrap(), 0, 1)
                .unwrap();
            let mut signed = owner.numeric_delta().unwrap();
            signed.add(Some(amount), -2, &Control).unwrap();
            signed.add(Some(distinct_amount), 1, &Control).unwrap();
            // The proposed 1 + 1 - 2 == 0 group count could retire the group.
            // The original arithmetic must verify both old withdrawals first.
            assert_eq!(
                signed.apply(old, 1, 0),
                Err(AggregateMaintenanceError::Inconsistent(
                    AggregateStateInconsistency::ExcessRetraction {
                        required: 2,
                        available: 1
                    },
                )),
                "{name} must retain the proved excess retraction"
            );
            assert_eq!(owner.finish_numeric(old, 1).unwrap(), visible);
        }
    }
}
