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

//! Original client IDs, control receipts and SQL history in 1FE+3BE.

use super::{
    await_idle, failed_query, require_error, require_original_statement_held,
    result_rows_and_columns, success,
};
use crate::{
    actors::trino_protocol::{QueryDetails, RawResponse, TrinoClient},
    scenario::ScenarioContext,
};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    thread,
    time::{Duration, Instant},
};

const CLIENT_TIMEOUT_MS: u64 = 6_000;
const HISTORY_MIN_AGE_MS: u64 = 20_000;
const HISTORY_CASE_MIN_AGE: Duration = Duration::from_secs(8);
const REPORTED_RULES: usize = 2;
const POLL: Duration = Duration::from_millis(100);
const ADMINISTRATIVE: (i64, &str, &str) = (38, "ADMINISTRATIVELY_KILLED", "USER_ERROR");
const NOT_FOUND: (i64, &str, &str) = (5, "NOT_FOUND", "USER_ERROR");
const NOT_SUPPORTED: (i64, &str, &str) = (13, "NOT_SUPPORTED", "USER_ERROR");

pub(super) fn apply_coordinator_overrides(
    overlay: &mut novarocks_cluster_harness::CrossProcessConfigOverlay,
) {
    use novarocks_cluster_harness::{RoleFile, RoleTarget};
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.client.timeout",
        format!("{CLIENT_TIMEOUT_MS}ms"),
    );
    overlay.set(RoleTarget::Fe, RoleFile::Config, "query.max-history", "0");
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.min-expire-age",
        format!("{HISTORY_MIN_AGE_MS}ms"),
    );
}

pub(super) fn apply_history_overrides(
    overlay: &mut novarocks_cluster_harness::CrossProcessConfigOverlay,
) {
    use novarocks_cluster_harness::{RoleFile, RoleTarget};
    overlay.set(RoleTarget::Fe, RoleFile::Config, "query.max-history", "2");
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.min-expire-age",
        format!("{}ms", HISTORY_CASE_MIN_AGE.as_millis()),
    );
    overlay.set(
        RoleTarget::Fe,
        RoleFile::Config,
        "query.reported-rule-stats-limit",
        REPORTED_RULES.to_string(),
    );
}

/// The optimizer rules and steps one query detail reports, most expensive
/// first.
fn rule_summaries(detail: &Value) -> Result<Vec<&Value>> {
    let rules = detail["queryStats"]["optimizerRulesSummaries"]
        .as_array()
        .with_context(|| format!("query detail lacks optimizer rules: {detail}"))?;
    let times = rules
        .iter()
        .map(|rule| {
            ensure!(
                rule["rule"].is_string()
                    && ["invocations", "applied", "failures"]
                        .iter()
                        .all(|count| rule[count].is_u64()),
                "malformed optimizer rule summary: {rule}"
            );
            rule["totalTime"]
                .as_u64()
                .with_context(|| format!("optimizer rule lacks its total time: {rule}"))
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        times.is_sorted_by(|left, right| left >= right),
        "optimizer rules are not ordered by total time: {rules:?}"
    );
    Ok(rules.iter().collect())
}

/// Leave VALUES without a physical implementation for this statement only.
/// The failed search must retain the rules recorded before it stopped.
fn failed_planning(actor: &TrinoClient) -> Result<()> {
    let pages = actor.execute(
        "WITH SESSION novarocks_disable_optimizer_rules = 'ValuesToPhysical' \
         SELECT sum(x) FROM (VALUES 1, 2, 3) t(x)",
    )?;
    let query = actor.bind_query_details(pages.first().context("missing failed POST")?)?;
    let page = super::terminal(&pages)?.json()?;
    ensure!(
        page["error"]["message"]
            .as_str()
            .is_some_and(|message| message.contains("no feasible plan for group")),
        "disabling the VALUES implementation did not fail physical search: {page}"
    );
    let detail = super::require_detail_error(&query, &page)?;
    ensure!(
        !rule_summaries(&detail)?.is_empty(),
        "a planning failure lost its optimizer rules: {detail}"
    );
    Ok(())
}

pub(in crate::scenarios) struct OriginalQuery {
    pub(in crate::scenarios) id: String,
    pub(in crate::scenarios) details: QueryDetails,
    pub(in crate::scenarios) uri: String,
    pub(in crate::scenarios) open: bool,
    /// Present while an authorized observation of this statement is armed.
    pub(in crate::scenarios) observation:
        Option<novarocks_cluster_harness::QueryLifecycleStatementObservation>,
}

impl OriginalQuery {
    pub(in crate::scenarios) fn get(&mut self, actor: &TrinoClient) -> Result<RawResponse> {
        let page = actor.get(&self.uri)?;
        if page.status == 200 {
            if let Some(uri) = page.next_uri()? {
                self.uri = uri;
            } else {
                self.open = false;
            }
        } else if page.status == 404 {
            self.open = false;
        }
        Ok(page)
    }

    pub(in crate::scenarios) fn heartbeat(&self, actor: &TrinoClient) -> Result<()> {
        let response = actor.head(&self.uri)?;
        ensure!(
            response.status == 200 && response.body.is_empty(),
            "HEAD heartbeat for {} returned HTTP {} or a body",
            self.id,
            response.status
        );
        Ok(())
    }

    pub(in crate::scenarios) fn cancel(&self, actor: &TrinoClient) -> Result<()> {
        let response = actor.delete(&self.uri)?;
        ensure!(
            response.status == 204,
            "DELETE returned HTTP {}",
            response.status
        );
        Ok(())
    }
}

pub(in crate::scenarios) fn with_original_query<T>(
    actor: &TrinoClient,
    sql: &str,
    body: impl FnOnce(&mut OriginalQuery) -> Result<T>,
) -> Result<T> {
    let post = actor.submit(sql)?;
    let initial = post.assert_success()?;
    let mut query = OriginalQuery {
        id: initial["id"]
            .as_str()
            .context("POST omitted original query ID")?
            .to_owned(),
        details: actor.bind_query_details(&post)?,
        uri: post.next_uri()?.context("POST omitted original nextUri")?,
        open: true,
        observation: None,
    };
    let outcome = (|| {
        ensure!(
            initial["stats"]["state"] == "QUEUED",
            "POST state changed: {initial}"
        );
        let value = body(&mut query)?;
        ensure!(!query.open, "scenario left its original HTTP query open");
        Ok(value)
    })();
    if query.open {
        let cleanup = (|| -> Result<()> {
            let cancelled = actor.delete(&query.uri)?;
            match cancelled.status {
                204 => {
                    let page = query.get(actor)?;
                    ensure!(
                        page.status == 404 || page.status == 200 && page.next_uri()?.is_none(),
                        "cleanup did not observe original URI retirement or terminal response",
                    );
                }
                404 => {}
                other => anyhow::bail!("original cleanup DELETE returned HTTP {other}"),
            }
            Ok(())
        })();
        if let Err(cleanup) = cleanup {
            return match outcome {
                Err(cause) => {
                    Err(cause.context(format!("original HTTP cleanup failed: {cleanup:#}")))
                }
                Ok(_) => Err(cleanup),
            };
        }
    }
    outcome
}

const QUERY_COLUMNS: [&str; 15] = [
    "query_id",
    "state",
    "user",
    "source",
    "query",
    "resource_group_id",
    "queued_time_ms",
    "analysis_time_ms",
    "planning_time_ms",
    "created",
    "started",
    "last_heartbeat",
    "end",
    "error_type",
    "error_code",
];
pub(in crate::scenarios) type QueryRow = BTreeMap<&'static str, Value>;

pub(in crate::scenarios) fn observe(actor: &TrinoClient, id: &str) -> Result<Option<QueryRow>> {
    let row = observe_where(actor, &format!("query_id = {}", sql_string(id)))?;
    if let Some(row) = &row {
        ensure!(
            row["query_id"] == id,
            "observation returned another query: {row:?}"
        );
    }
    Ok(row)
}

pub(in crate::scenarios) fn observe_client_statement(
    actor: &TrinoClient,
    user: &str,
    source: &str,
    statement: &str,
) -> Result<Option<QueryRow>> {
    let row = observe_where(
        actor,
        &format!(
            "\"user\" = {} AND source = {} AND query = {}",
            sql_string(user),
            sql_string(source),
            sql_string(statement)
        ),
    )?;
    if let Some(row) = &row {
        ensure!(
            row["user"] == user && row["source"] == source && row["query"] == statement,
            "observation returned another client statement: {row:?}"
        );
    }
    Ok(row)
}

fn sql_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn observe_where(actor: &TrinoClient, predicate: &str) -> Result<Option<QueryRow>> {
    let select = QUERY_COLUMNS.map(|name| format!(r#""{name}""#)).join(", ");
    let sql = format!("SELECT {select} FROM system.runtime.queries WHERE {predicate}");
    let (columns, mut rows) = result_rows_and_columns(actor, &sql)?;
    let contents = columns
        .as_array()
        .context("query system table omitted column metadata")?;
    ensure!(
        contents.len() == QUERY_COLUMNS.len(),
        "query observation changed width"
    );
    for (column, name) in contents.iter().zip(QUERY_COLUMNS) {
        ensure!(
            column["name"] == name,
            "query observation label changed: {column}"
        );
        if matches!(name, "created" | "started" | "last_heartbeat" | "end") {
            ensure!(
                column["type"] == "timestamp(3) with time zone"
                    && column["typeSignature"]
                        == json!({
                            "rawType": "timestamp with time zone",
                            "arguments": [{"kind": "LONG", "value": 3}],
                        }),
                "unexpected time signature: {column}"
            );
        }
    }
    ensure!(
        rows.len() < 2,
        "query observation selected multiple runtime rows"
    );
    let Some(row) = rows.pop() else {
        return Ok(None);
    };
    let values = row.as_array().context("invalid observed query row")?;
    ensure!(
        values.len() == QUERY_COLUMNS.len() && values[0].as_str().is_some_and(|id| !id.is_empty()),
        "query table did not return the exact projection with an identity: {row}"
    );
    Ok(Some(
        QUERY_COLUMNS
            .into_iter()
            .zip(values.iter().cloned())
            .collect(),
    ))
}

fn present(actor: &TrinoClient, id: &str) -> Result<QueryRow> {
    observe(actor, id)?.with_context(|| format!("query {id} absent from observation"))
}

fn await_state(
    context: &ScenarioContext,
    actor: &TrinoClient,
    id: &str,
    state: &str,
    ready: impl Fn(&QueryRow) -> bool,
) -> Result<QueryRow> {
    loop {
        context.remaining("await original query state")?;
        let row = present(actor, id)?;
        if row["state"] == state && ready(&row) {
            return Ok(row);
        }
        ensure!(
            row["state"] != "FINISHED" && row["state"] != "FAILED",
            "expected {state}, query reached a different terminal state: {row:?}"
        );
        thread::sleep(POLL);
    }
}

pub(in crate::scenarios) fn expect_terminal(
    row: &QueryRow,
    state: &str,
    error: Option<&str>,
) -> Result<()> {
    ensure!(row["state"] == state && row["end"].is_string(), "{row:?}");
    let kind = error.map(|_| "USER_ERROR");
    ensure!(
        row["error_type"] == json!(kind) && row["error_code"] == json!(error),
        "{row:?}"
    );
    Ok(())
}

fn kill_sql(id: &str, message: Option<&str>) -> String {
    let target = format!("query_id => '{}'", id.replace('\'', "''"));
    let arguments = message.map_or_else(
        || target.clone(),
        |message| format!("{target}, message => '{}'", message.replace('\'', "''")),
    );
    format!("CALL system.runtime.kill_query({arguments})")
}

fn require_admin_result(
    actor: &TrinoClient,
    query: &mut OriginalQuery,
    user: &str,
    message: &str,
) -> Result<()> {
    let page = query.get(actor)?;
    let value = require_error(&page, ADMINISTRATIVE)?;
    let expected = format!("Query killed by user '{user}'. Message: {message}");
    ensure!(
        value["id"] == query.id && value["error"]["message"] == expected,
        "target terminal page did not preserve the management receipt: {value}"
    );
    let replay = actor.get(&query.uri)?;
    ensure!(
        page.status == replay.status
            && page.body == replay.body
            && page.semantic_headers() == replay.semantic_headers(),
        "management failure terminal page changed during replay"
    );
    let row = present(actor, &query.id)?;
    super::require_detail_error(&query.details, &value)?;
    expect_terminal(&row, "FAILED", Some("ADMINISTRATIVELY_KILLED"))
}

fn queued_cancel(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    const SQL: &str = "SELECT BIGINT '231' AS queued_probe";
    let queued_actor = actor.with_session(&[("x-trino-source", "queued-observation")]);
    with_original_query(&queued_actor, SQL, |query| {
        let queued = present(actor, &query.id)?;
        super::require_detail_state(&query.details, "QUEUED")?;
        ensure!(
            queued["state"] == "QUEUED"
                && queued["user"] == context.sql_user()
                && queued["source"] == "queued-observation"
                && queued["query"] == SQL
                && queued["created"].is_string()
                && queued["last_heartbeat"].is_string()
                && queued["queued_time_ms"].as_u64().is_some(),
            "POST facts were lost before the original GET: {queued:?}"
        );
        for column in [
            "resource_group_id",
            "analysis_time_ms",
            "planning_time_ms",
            "started",
            "end",
            "error_type",
            "error_code",
        ] {
            ensure!(
                queued[column].is_null(),
                "queued observation invented {column}: {queued:?}"
            );
        }
        let message = "queued cancellation receipt";
        success(actor, &kill_sql(&query.id, Some(message)))?;
        require_admin_result(actor, query, context.sql_user(), message)?;
        let ended = present(actor, &query.id)?;
        ensure!(
            ended["started"].is_null()
                && ended["analysis_time_ms"].is_null()
                && ended["planning_time_ms"].is_null()
                && ended["query"] == SQL,
            "pre-GET cancellation started work or lost the original SQL: {ended:?}"
        );
        failed_query(actor, &kill_sql(&query.id, None), NOT_SUPPORTED)?;
        context.action("observed unclaimed SQL, canceled its original ID, and replayed the immutable failure page");
        Ok(())
    })
}

fn expiry(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<QueryDetails> {
    with_original_query(actor, "SELECT BIGINT '232' AS expired_probe", |query| {
        let abandoned = await_state(context, actor, &query.id, "FAILED", |_| true)?;
        expect_terminal(&abandoned, "FAILED", Some("ABANDONED_QUERY"))?;
        ensure!(
            abandoned["started"].is_null(),
            "unclaimed expiry started work"
        );
        ensure!(
            query.get(actor)?.status == 404,
            "expired original URI did not return HTTP 404"
        );
        failed_query(actor, &kill_sql(&query.id, None), NOT_SUPPORTED)?;
        let detail = super::require_detail_state(&query.details, "FAILED")?;
        ensure!(
            detail["errorCode"]["name"] == "ABANDONED_QUERY",
            "details lost the unclaimed query failure: {detail}"
        );
        context.action("observed expired unclaimed URI return HTTP 404 while SQL history retained ABANDONED_QUERY");
        Ok(query.details.clone())
    })
}

fn running_cancel(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    with_original_query(actor, "SELECT sleep(60)", |query| {
        let started = query.get(actor)?;
        started.assert_success()?;
        ensure!(
            query.open,
            "running target reached its terminal page before cancellation"
        );
        query.heartbeat(actor)?;
        let running = await_state(context, actor, &query.id, "RUNNING", |row| {
            row["started"].is_string()
        })?;
        ensure!(
            running["analysis_time_ms"].as_u64().is_some()
                && running["planning_time_ms"].as_u64().is_some()
                && running["last_heartbeat"].is_string(),
            "running query lost original compiler or heartbeat facts: {running:?}"
        );
        require_original_statement_held(context, "query-observation-running")?;
        // Every reader names the phase of the same statement. An older page
        // keeps what it said.
        let uri = query.uri.clone();
        let page = query.get(actor)?;
        ensure!(
            page.assert_success()?["stats"]["state"] == "RUNNING" && query.open,
            "a new page disagrees with the running query"
        );
        ensure!(
            actor.get(&uri)?.body == page.body,
            "the running page changed on replay"
        );
        let pruned = query.details.read(Some(true))?.assert_success()?;
        ensure!(
            pruned["state"] == "RUNNING",
            "pruned details disagree with the running query: {pruned}"
        );
        with_original_query(
            actor,
            "SELECT BIGINT '233' AS independent_probe",
            |independent| {
                ensure!(
                    query.id != independent.id,
                    "overlapping queries shared an ID"
                );
                super::require_detail_state(&query.details, "RUNNING")?;
                let mut rows = Vec::new();
                while independent.open {
                    query.heartbeat(actor)?;
                    let page = independent.get(actor)?;
                    let body = page.assert_success()?;
                    if let Some(data) = body["data"].as_array() {
                        rows.extend(data.iter().cloned());
                    }
                    if !independent.open {
                        ensure!(
                            body["stats"]["state"] == "FINISHED",
                            "independent query failed"
                        );
                    }
                }
                ensure!(
                    rows == [json!([233])],
                    "wrong independent query rows {rows:?}"
                );
                super::require_detail_state(&independent.details, "FINISHED")?;
                super::require_detail_state(&query.details, "RUNNING")?;
                query.heartbeat(actor)?;
                let message = "running cancellation receipt";
                let runtime = actor
                    .with_session(&[("x-trino-catalog", "system"), ("x-trino-schema", "runtime")]);
                success(
                    &runtime,
                    &format!(
                        "EXECUTE IMMEDIATE 'CALL kill_query(query_id => ?, message => ?)' USING '{}', '{message}'",
                        query.id,
                    ),
                )?;
                query.cancel(actor)?;
                require_admin_result(actor, query, context.sql_user(), message)?;
                // A system-table SELECT can share the BE running the suspended
                // query. Read its history once the original cancellation settles.
                expect_terminal(&present(actor, &independent.id)?, "FINISHED", None)?;
                failed_query(actor, &kill_sql(&independent.id, None), NOT_SUPPORTED)?;
                Ok(())
            },
        )?;
        context.action("finished and inspected an independent read while the first read was running, then observed management win its original cancellation receipt before DELETE");
        Ok(())
    })
}

fn finishing_delivery(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    with_original_query(
        actor,
        "INSERT INTO trc1_catalog.first.items VALUES (91)",
        |query| {
            loop {
                let page = query.get(actor)?;
                let body = page.assert_success()?;
                ensure!(
                    query.open,
                    "insertion omitted the terminal continuation for its count row"
                );
                if let Some(data) = body.get("data") {
                    ensure!(
                        *data == json!([[1]]) && body["updateType"] == "INSERT",
                        "{body}"
                    );
                    break;
                }
            }
            let finishing = await_state(context, actor, &query.id, "FINISHED", |_| true)?;
            expect_terminal(&finishing, "FINISHED", None)?;
            let detail = super::require_detail_state(&query.details, "FINISHED")?;
            ensure!(
                detail["resourceGroupId"] == json!(["global"])
                    && detail["nova"]["releaseReason"] == "FINISHED"
                    && detail["nova"]["releasedAt"].is_string(),
                "committed statement did not release its group: {detail}"
            );
            ensure!(
                finishing["resource_group_id"] == json!(["global"])
                    && finishing["queued_time_ms"].is_u64(),
                "{finishing:?}"
            );
            failed_query(actor, &kill_sql(&query.id, None), NOT_SUPPORTED)?;
            ensure!(
                actor
                    .request(
                        reqwest::Method::PUT,
                        &format!("{}/killed", query.details.uri()),
                        Some("late kill"),
                        &[]
                    )?
                    .status
                    == 409,
                "completed write accepted administrative kill"
            );
            ensure!(actor.delete(query.details.uri())?.status == 204);
            let terminal = query.get(actor)?.assert_success()?;
            ensure!(terminal["stats"]["state"] == "FINISHED" && !query.open);
            expect_terminal(&present(actor, &query.id)?, "FINISHED", None)?;
            let (_, rows) = result_rows_and_columns(
                actor,
                "SELECT id FROM trc1_catalog.first.items WHERE id = 91",
            )?;
            ensure!(
                rows == [json!([91])],
                "DELETE overturned the sealed Iceberg insert"
            );
            context.action("verified early permit release, immutable success and one published insert across late management cancellation");
            Ok(())
        },
    )
}

fn memory_statistics(context: &mut ScenarioContext, actor: &TrinoClient) -> Result<()> {
    const TABLE: &str = "trc1_catalog.first.query_observation_memory";
    let bytes = |stats: &Value, name: &str| -> Result<u64> {
        Ok(stats[name]
            .as_str()
            .and_then(|value| value.strip_suffix('B'))
            .with_context(|| format!("expected exact byte count for {name}: {stats}"))?
            .parse()?)
    };

    success(actor, &format!("CREATE TABLE {TABLE} (n BIGINT)"))?;
    let primary = (|| -> Result<()> {
        success(
            actor,
            &format!("INSERT INTO {TABLE} VALUES (1), (2), (3), (4)"),
        )?;
        let pages = success(
            actor,
            &format!("EXPLAIN ANALYZE SELECT n, count(*) FROM {TABLE} GROUP BY n"),
        )?;
        let mut group_indent = None;
        let mut positive = false;
        for page in pages {
            let body = page.json()?;
            for row in body["data"].as_array().into_iter().flatten() {
                for line in row[0].as_str().context("expected EXPLAIN text")?.lines() {
                    let content = line.trim_start();
                    let indent = line.len() - content.len();
                    if content.contains(" [fragment=") && content.contains(", node=") {
                        group_indent = content.starts_with("HASH AGGREGATE (").then_some(indent);
                    } else if content.starts_with("act={")
                        && group_indent.take().is_some_and(|group| group + 2 == indent)
                    {
                        positive |= content
                            .split_once("peak-mem=")
                            .and_then(|(_, value)| value.split_once("B,"))
                            .and_then(|(bytes, _)| bytes.parse::<u64>().ok())
                            .is_some_and(|peak| peak > 0);
                    }
                }
            }
        }
        ensure!(
            positive,
            "no grouped HASH AGGREGATE reported a positive instance peak"
        );
        let sql = format!(
            "SELECT sum(length(rpad('x', n * 8192, 'x'))) FROM {TABLE} \
             WHERE CASE WHEN n = 1 THEN sleep(4) ELSE true END",
        );
        with_original_query(actor, &sql, |query| {
            let mut running = None;
            let mut rows = Vec::new();
            let terminal = loop {
                context.remaining("collect original Query memory statistics")?;
                let page = query.get(actor)?.assert_success()?;
                if let Some(data) = page["data"].as_array() {
                    rows.extend(data.iter().cloned());
                }
                if !query.open {
                    break page;
                }
                let detail = query.details.read(None)?.assert_success()?;
                let stats = &detail["queryStats"];
                if detail["state"] == "RUNNING"
                    && bytes(stats, "userMemoryReservation").is_ok_and(|value| value > 0)
                {
                    running.get_or_insert(detail);
                }
            };
            let running =
                running.context("distributed query never reported nonzero running memory")?;
            ensure!(
                rows == [json!([81920])],
                "wrong distributed memory probe result: {rows:?}"
            );
            ensure!(
                rule_summaries(&running)?
                    .iter()
                    .any(|rule| rule["rule"] == "CostBasedSearch" && rule["applied"] == 1),
                "running query does not report its plan search: {running}"
            );
            let detail = super::require_detail_state(&query.details, "FINISHED")?;
            let pruned = query.details.read(Some(true))?.assert_success()?;
            let stats = &detail["queryStats"];
            let query_peak = bytes(stats, "peakUserMemoryReservation")?;
            let task_peak = bytes(stats, "peakTaskUserMemory")?;
            ensure!(
                query_peak > 0
                    && task_peak > 0
                    && stats["cumulativeUserMemory"]
                        .as_f64()
                        .is_some_and(|value| value > 0.0)
                    && terminal["stats"]["peakMemoryBytes"].as_u64() == Some(query_peak),
                "terminal page and original history disagree about memory: {terminal}, {stats}"
            );
            for metric in [
                "userMemoryReservation",
                "peakUserMemoryReservation",
                "peakTaskUserMemory",
                "cumulativeUserMemory",
            ] {
                ensure!(
                    stats[metric] == pruned["queryStats"][metric],
                    "pruned query history changed {metric}"
                );
            }
            std::fs::write(
                context.scenario_root().join("query-memory-statistics.json"),
                serde_json::to_vec_pretty(&json!({
                    "query_id": query.id,
                    "rows": rows,
                    "running": running["queryStats"],
                    "terminal": terminal["stats"],
                    "history": stats,
                    "pruned": pruned["queryStats"],
                }))?,
            )?;
            Ok(())
        })
    })();
    crate::scenarios::paimon::scan_statement_actor::combine(
        primary,
        success(actor, &format!("DROP TABLE IF EXISTS {TABLE}")).map(|_| ()),
    )
}

pub(super) fn run(
    context: &mut ScenarioContext,
    client: &TrinoClient,
    epoch: Instant,
) -> Result<()> {
    let actor = client.with_session(&[
        ("x-trino-client-capabilities", "PARAMETRIC_DATETIME"),
        ("x-trino-time-zone", "UTC"),
    ]);
    queued_cancel(context, &actor)?;
    running_cancel(context, &actor)?;
    await_idle(
        context,
        "trino-query-observation",
        "after-running-kill",
        epoch,
    )?;
    finishing_delivery(context, &actor)?;
    memory_statistics(context, &actor)?;
    with_original_query(
        &actor,
        "DROP CATALOG IF EXISTS trc7_absent_timing_probe",
        |query| {
            while query.open {
                context.remaining("observe catalog control command")?;
                query.get(&actor)?.assert_success()?;
            }
            let row = present(&actor, &query.id)?;
            expect_terminal(&row, "FINISHED", None)?;
            ensure!(
                row["started"].is_string()
                    && row["analysis_time_ms"].is_null()
                    && row["planning_time_ms"].is_null(),
                "catalog control action lost its own start or invented a SQL phase: {row:?}"
            );
            Ok(())
        },
    )?;
    let expired = expiry(context, &actor)?;

    failed_query(
        &actor,
        &kill_sql("20000101_000000_00000_aaaaa", None),
        NOT_FOUND,
    )?;
    failed_query(
        &actor,
        "CALL system.runtime.kill_query(query_id => 'invalid query id')",
        (30, "INVALID_PROCEDURE_ARGUMENT", "USER_ERROR"),
    )?;
    await_detail_expiry(context, &expired)?;
    ensure!(
        observe(&actor, expired.id())?.is_none(),
        "an evicted infoUri still has a system.runtime.queries row"
    );
    failed_query(&actor, &kill_sql(expired.id(), None), NOT_FOUND)?;
    context.action("distinguished invalid, never registered, retained terminal and evicted IDs");
    Ok(())
}

fn await_detail_expiry(context: &ScenarioContext, query: &QueryDetails) -> Result<()> {
    loop {
        let remaining = context.remaining("observe bounded history expiry")?;
        let response = query.read(None)?;
        match response.status {
            410 => return Ok(()),
            200 => thread::sleep(POLL.min(remaining)),
            status => anyhow::bail!("history GET for {} returned HTTP {status}", query.id()),
        }
    }
}

pub(super) fn history(
    context: &mut ScenarioContext,
    actor: &TrinoClient,
    selected: &super::SelectedStatement,
) -> Result<()> {
    let (age_only, full) = complete_history_probe(context, actor)?;
    let requested = age_only.read(Some(true))?;
    ensure!(
        requested.status == 200,
        "pruned GET returned HTTP {}",
        requested.status
    );
    require_pruned_summary(&requested.json()?, &full)?;
    let full_again = super::require_detail_state(&age_only, "FINISHED")?;
    ensure!(
        full_again["pruned"] == false && full_again["stages"] == full["stages"],
        "request pruning changed the retained full detail: {full_again}"
    );
    let retained_since = Instant::now();
    ensure!(
        context.remaining("observe the age-only history window")? > HISTORY_CASE_MIN_AGE,
        "scenario deadline does not allow the configured minimum history age"
    );
    thread::sleep(HISTORY_CASE_MIN_AGE);
    let aged = super::require_detail_state(&age_only, "FINISHED")?;
    ensure!(
        retained_since.elapsed() >= HISTORY_CASE_MIN_AGE && aged["pruned"] == false,
        "age-only target was compacted without overflow: {aged}"
    );
    // The system-table probe itself becomes the second completed statement.
    expect_terminal(&present(actor, age_only.id())?, "FINISHED", None)?;
    context.action(format!(
        "retained aged query {} below the history count and cross-checked its SQL row",
        age_only.id()
    ));
    // Completed statements count towards the history limit, so this one waits
    // until the aged query is no longer observed.
    failed_planning(actor)?;

    let submitted = Instant::now();
    let (overflow, full) = complete_history_probe(context, actor)?;
    for value in [408, 409] {
        success(actor, &format!("SELECT {value}"))?;
    }
    loop {
        context.remaining("observe history count-only pruning")?;
        ensure!(
            submitted.elapsed() < HISTORY_CASE_MIN_AGE,
            "target {} reached minimum history age before count-only pruning",
            overflow.id()
        );
        let response = overflow.read(Some(false))?;
        ensure!(
            response.status == 200,
            "count-only history GET returned HTTP {}",
            response.status
        );
        let detail = response.json()?;
        if detail["pruned"] == true {
            require_pruned_summary(&detail, &full)?;
            break;
        }
        thread::sleep(POLL);
    }
    context.action(format!(
        "observed permanently pruned query {} while still younger than the retention age",
        overflow.id()
    ));
    // Count this same-owner SQL probe as one more completed later statement.
    expect_terminal(&present(actor, overflow.id())?, "FINISHED", None)?;
    await_detail_expiry(context, &overflow)?;
    ensure!(
        submitted.elapsed() >= HISTORY_CASE_MIN_AGE && observe(actor, overflow.id())?.is_none(),
        "history returned 410 before the minimum age or kept its SQL row"
    );
    context.action(format!(
        "evicted query {} in both detail and SQL views after count and age conditions held",
        overflow.id()
    ));
    super::fail_running_statement(context, actor, selected, Some(HISTORY_CASE_MIN_AGE))
}

fn complete_history_probe(
    context: &ScenarioContext,
    actor: &TrinoClient,
) -> Result<(QueryDetails, Value)> {
    let pages = success(
        actor,
        "SELECT SUM(sequential_number) FROM TABLE(sequence(1, 101))",
    )?;
    let query = actor.bind_query_details(pages.first().context("missing history probe POST")?)?;
    ensure!(
        pages.iter().any(|page| {
            page.json()
                .is_ok_and(|body| body["data"] == json!([[5151]]))
        }),
        "history probe changed its distributed SELECT result"
    );
    loop {
        context.remaining("observe finalized history probe detail")?;
        let detail = super::require_detail_state(&query, "FINISHED")?;
        ensure!(
            detail["pruned"] == false,
            "new history probe already pruned: {detail}"
        );
        if detail["nova"]["observation"]["state"] == "settled" {
            ensure!(
                detail["nova"]["nodes"]
                    .as_u64()
                    .is_some_and(|nodes| nodes >= 1)
                    && super::query_detail_tasks(&detail)
                        .any(|task| task["acceptance"] == "accepted"
                            && task["operatorSummaries"].is_array()),
                "history probe lacks its actual distributed detail: {detail}"
            );
            ensure!(
                rule_summaries(&detail)?.len() == REPORTED_RULES,
                "history ignores the configured number of optimizer rules: {detail}"
            );
            return Ok((query, detail));
        }
        thread::sleep(POLL);
    }
}

fn output_stage(detail: &Value) -> Result<&Value> {
    let output = detail["stages"]["outputStageId"]
        .as_str()
        .context("missing output stage summary")?;
    detail["stages"]["stages"]
        .as_array()
        .context("missing stages")?
        .iter()
        .find(|stage| stage["stageId"] == output)
        .context("output stage absent from its graph")
}

fn require_pruned_summary(pruned: &Value, full: &Value) -> Result<()> {
    let stage = output_stage(pruned)?;
    ensure!(
        rule_summaries(pruned)?.is_empty(),
        "pruned detail still lists optimizer rules: {pruned}"
    );
    let mut full_stats = full["queryStats"].clone();
    full_stats["optimizerRulesSummaries"] = json!([]);
    ensure!(
        pruned["pruned"] == true
            && pruned["state"] == full["state"]
            && pruned["queryStats"] == full_stats
            && pruned["nova"]["nodes"] == full["nova"]["nodes"]
            && pruned["nova"].get("executions").is_none()
            && stage["stageId"] == output_stage(full)?["stageId"]
            && stage["stageStats"] == output_stage(full)?["stageStats"]
            && stage["subStages"] == json!([])
            && stage.get("tasks").is_none()
            && stage["nova"].get("planNodes").is_none(),
        "pruning did not preserve the output summary and omit heavy detail: {pruned}"
    );
    Ok(())
}
