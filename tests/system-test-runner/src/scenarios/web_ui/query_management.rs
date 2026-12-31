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

//! One query ID followed through JDBC, SQL, the UI answers and the Workers'
//! own reports, from the queue until its physical exit.

use super::*;
use crate::{
    actors::{
        auth_sources::{TlsFixture, submit_labelled},
        trino_protocol::TrinoClient,
    },
    scenario::{ScenarioFeatures, ScenarioFixture, ScenarioLaunchConfig, ScenarioObservation},
    scenarios::{
        declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
        mv_uea7::ManagedMvRestFixture,
        paimon::scan_statement_actor::combine,
        query_concurrency::statement_work,
        sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec},
        statement_usage,
        trino_protocol::query_observation::with_original_query,
    },
};
use novarocks_cluster_harness::{
    RoleFile, RoleTarget, TestClusterOwner, reference_inputs::ReferenceInput,
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::ObservationAction;
use serde_json::json;
use std::{sync::Mutex, time::Duration};
use tempfile::TempDir;

const CATALOG: &str = "lake";
const COUNTERS: &str = "task-final-counters-hold";
const POLL: Duration = Duration::from_millis(50);
/// Two scans meet in a join, so the scan, join and root stages are separate.
const JOIN: &str =
    "SELECT count(*), sum(a.v) FROM lake.ui.facts a JOIN lake.ui.facts b ON a.k = b.k";

#[derive(Default)]
pub(super) struct QueryManagement {
    state: Mutex<Option<State>>,
    intent: SqlIntentOwner,
}

struct State {
    rest: ManagedMvRestFixture,
    private: TempDir,
}

impl Scenario for QueryManagement {
    fn name(&self) -> &'static str {
        "web-ui/query-management"
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn private_installation(&self) -> bool {
        true
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "trino.client",
            secondary: &["query.cancel", "query.admission", "trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_fixture(ScenarioFixture::PrivateMvRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_references(&[ReferenceInput::TrinoImage, ReferenceInput::TrinoJdbcDriver])
            .with_observation(ScenarioObservation::Prelaunch(
                "Authorize one statement's final counter barrier and its Task usage",
            ))
            .with_observation(ScenarioObservation::DuringExecution(
                "Compare one query ID between the UI, SQL and the Workers before and after its physical exit",
            ));
        inputs(&mut declaration);
        for path in [
            "src/scenarios/web_ui/proxy.py",
            "src/scenarios/web_ui/LabelledQuery.java",
            "src/scenarios/auth_g5/edge.py",
            "src/scenarios/auth_g5/https_client.py",
            "src/actors/auth_sources/docker.rs",
        ] {
            shared(&mut declaration, path);
        }
        statement_work::declare(&mut declaration);
        statement_usage::declare(declaration)
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.state.lock().unwrap();
        ensure!(slot.is_none(), "one launch per scenario");
        install_minimal(&package_root(root))?;
        let private = tempfile::tempdir()?;
        TlsFixture::new(private.path())?;
        let (rest, mut launch) = ManagedMvRestFixture::start(root, CATALOG, deadline)?;
        let state = slot.insert(State { rest, private });
        let private = state.private.path();
        fs::write(
            private.join("rules.json"),
            json!({
                "catalogs": [{"allow": "all"}],
                "system_information": [{"allow": ["read"]}],
                "queries": [
                    {"user": "operator", "allow": ["execute", "view", "kill"]},
                    {"user": "auditor", "allow": ["view"]},
                    {"allow": ["execute"]},
                ],
            })
            .to_string(),
        )?;
        fs::write(
            private.join("access"),
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                private.join("rules.json").display()
            ),
        )?;
        let access = private.join("access").display().to_string();
        for (key, value) in [
            ("access-control.config-files", access.as_str()),
            ("http-server.process-forwarded", "ACCEPT"),
            ("query.max-concurrent-queries", "1"),
            ("query.max-queued-queries", "4"),
        ] {
            launch
                .config_overlay
                .set(RoleTarget::Fe, RoleFile::Config, key, value);
        }
        statement_work::configure(&mut launch);
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let held = StatementSpec {
            // The sleep follows the gather, so every earlier report is in.
            sql: "SELECT sleep(count(*)) FROM TABLE(sequence(1, 1))".into(),
            faults: (0..cluster_size).map(|index| (index, COUNTERS)).collect(),
            observations: (0..cluster_size)
                .map(|index| (index, ObservationAction::TaskProtocol.as_str(), Some(1)))
                .collect(),
        };
        let plan = self
            .intent
            .freeze_subscription_liveness(vec![held], cluster_size, deadline)?;
        plan.validate_selected_intents(cluster_size)?;
        Ok(Some(plan))
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let slot = self.state.lock().unwrap();
        let private = slot.as_ref().context("missing fixture")?.private.path();
        let ui = Ui::new(cx)?;
        settled(cx, &self.intent.take(0)?, &ui)?;
        queued_and_running(cx, &ui)?;
        failed(cx, &ui)?;
        written_and_scanned(cx, &ui)?;
        referenced(cx, &ui)?;
        labelled(cx, &ui)?;
        workers(cx, &ui)?;
        proxied(cx, private)?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        match self.state.lock().unwrap().take() {
            Some(mut state) => state.rest.shutdown(),
            None => Ok(()),
        }
    }
}

struct Ui {
    /// Runs and may stop everything.
    operator: Browser,
    /// Sees everything and stops nothing.
    auditor: Browser,
    /// Sees only its own queries.
    stranger: Browser,
}

impl Ui {
    fn new(cx: &ScenarioContext) -> Result<Self> {
        let browser = Browser::plain(cx.fe_http_port(), cx.deadline())?;
        Ok(Self {
            operator: browser.logged_in("operator")?,
            auditor: browser.logged_in("auditor")?,
            stranger: browser.logged_in("stranger")?,
        })
    }

    fn detail(&self, id: &str) -> Result<Value> {
        let path = format!("/ui/api/query/{id}");
        let detail = self.auditor.expect(&path, 200)?.json()?;
        ensure!(detail["queryId"] == id, "a detail names another query");
        self.stranger.expect(&path, 403)?;
        Ok(detail)
    }

    fn listed(browser: &Browser, id: &str) -> Result<Option<Value>> {
        let rows = browser.expect("/ui/api/query", 200)?.json()?;
        let rows = rows.as_array().context("the query list")?;
        Ok(rows.iter().find(|row| row["queryId"] == id).cloned())
    }

    fn summary(&self, id: &str) -> Result<Value> {
        ensure!(
            Self::listed(&self.stranger, id)?.is_none(),
            "a list shows a query without its right"
        );
        Self::listed(&self.auditor, id)?.context("the list lost a visible query")
    }

    fn stats(&self) -> Result<Value> {
        self.auditor.expect("/ui/api/stats", 200)?.json()
    }
}

fn client(cx: &ScenarioContext, user: &str, step: &str) -> Result<TrinoClient> {
    let root = cx.scenario_root().join(step);
    Ok(TrinoClient::new(cx.trino_port(), user, cx.deadline(), &root)?.expecting_web_ui_links())
}

/// Read until `done` accepts an answer.
fn until(
    cx: &ScenarioContext,
    what: &'static str,
    mut read: impl FnMut() -> Result<Value>,
    done: impl Fn(&Value) -> bool,
) -> Result<Value> {
    loop {
        cx.remaining(what)?;
        let value = read()?;
        if done(&value) {
            return Ok(value);
        }
        std::thread::sleep(POLL);
    }
}

/// A duration in its largest whole unit, rounded to two decimals.
fn shows(text: &str, nanos: f64) -> bool {
    const UNITS: [(&str, f64); 7] = [
        ("ns", 1.0),
        ("us", 1e3),
        ("ms", 1e6),
        ("s", 1e9),
        ("m", 60e9),
        ("h", 3600e9),
        ("d", 86_400e9),
    ];
    let at = text.find(|c: char| c.is_ascii_alphabetic());
    let Some((value, unit)) = at.map(|at| text.split_at(at)) else {
        return false;
    };
    let largest = UNITS.iter().rfind(|(_, size)| nanos >= *size);
    let (Ok(shown), Some(&(name, size))) = (value.parse::<f64>(), largest.or(UNITS.first())) else {
        return false;
    };
    let two_decimals = value
        .split_once('.')
        .is_some_and(|(_, part)| part.len() == 2);
    unit == name && two_decimals && (shown * size - nanos).abs() <= 0.005 * size + 1.0
}

/// The page of a settled query adds up what the coordinator accepted from
/// every Task, read here from the raw reports.
fn reported(cx: &mut ScenarioContext, token: &str, detail: &Value) -> Result<()> {
    let stages = statement_usage::stage_work(&cx.handle().fe_log_contents()?, token)?;
    ensure!(!stages.is_empty(), "no Task of the statement was accepted");
    let total = |key| -> u64 { stages.values().filter_map(|stage| stage.get(key)).sum() };
    let stats = &detail["queryStats"];
    for (field, key) in [
        ("physicalInputPositions", "input_rows"),
        ("internalNetworkInputPositions", "network_rows"),
        ("writtenPositions", "written_rows"),
    ] {
        ensure!(
            stats[field].as_u64() == Some(total(key)),
            "{field} differs from {} of {key}: {stats}",
            total(key)
        );
    }
    for (field, key) in [
        ("totalCpuTime", "cpu_ns"),
        ("totalScheduledTime", "scheduled_ns"),
        ("physicalInputReadTime", "read_ns"),
    ] {
        let text = stats[field].as_str().unwrap_or_default();
        ensure!(
            shows(text, total(key) as f64),
            "{field} differs from {} of {key}: {stats}",
            total(key)
        );
    }
    ensure!(
        stats["outputPositions"] == 1,
        "one row reached the client: {stats}"
    );
    Ok(())
}

/// The user has every row while one Task has not reported its stop. The
/// query is over and its successor runs, but its figures are not final.
fn settled(cx: &mut ScenarioContext, selected: &SelectedStatement, ui: &Ui) -> Result<()> {
    let mut active = selected.faults.clone();
    let user = cx.sql_user().to_owned();
    let actor = client(cx, &user, "settled")?;
    let result = statement_work::with_selected_client(
        cx,
        "settled",
        selected,
        actor,
        |cx, actor, query, first| {
            let id = query.id.clone();
            let mut page = first;
            while page.assert_success()?.get("data").is_none() {
                page = query.get(actor)?;
            }
            let open = until(
                cx,
                "observe the settled query",
                || ui.detail(&id),
                |detail| detail["state"] == "FINISHED",
            )?;
            ensure!(
                open["finalQueryInfo"] == false,
                "figures are final before the last stop: {open}"
            );
            let row = ui.summary(&id)?;
            ensure!(row["state"] == "FINISHED" && row["queryStats"]["fullyBlocked"].is_boolean());
            let stats = ui.stats()?;
            ensure!(
                stats["runningQueries"] == 0 && stats["queuedQueries"] == 0,
                "a settled query still counts as active: {stats}"
            );
            // The sole permit is back, so a successor runs to its end.
            client(cx, "operator", "successor")?.execute("SELECT 1")?;
            for (index, kind) in std::mem::take(&mut active) {
                cx.handle()
                    .end_selected_query_lifecycle_fault(index, kind, &selected.token)?;
            }
            while query.open {
                query.get(actor)?.assert_success()?;
            }
            let last = until(
                cx,
                "observe final figures",
                || ui.detail(&id),
                |detail| detail["finalQueryInfo"] == true,
            )?;
            std::thread::sleep(Duration::from_millis(200));
            ensure!(
                ui.detail(&id)? == last,
                "a final answer changed after it was marked final"
            );
            reported(cx, &selected.token, &last)?;
            Ok(())
        },
    );
    let mut cleanup = Ok(());
    for (index, kind) in active {
        let ended = cx
            .handle()
            .end_selected_query_lifecycle_fault(index, kind, &selected.token);
        cleanup = combine(cleanup, ended);
    }
    combine(result, cleanup)?;
    cx.action("A returned permit, a successor and late figures stay separate facts of one query");
    Ok(())
}

fn queued_and_running(cx: &mut ScenarioContext, ui: &Ui) -> Result<()> {
    let holder = client(cx, "holder", "holder")?;
    let waiter = client(cx, "waiter", "waiter")?;
    with_original_query(&holder, "SELECT sleep(600)", |running| {
        running.get(&holder)?.assert_success()?;
        until(
            cx,
            "observe the running query",
            || ui.detail(&running.id),
            |detail| detail["state"] == "RUNNING",
        )?;
        with_original_query(&waiter, "SELECT 2", |queued| {
            let detail = ui.detail(&queued.id)?;
            ensure!(detail["state"] == "QUEUED" && detail["finalQueryInfo"] == false);
            ensure!(ui.summary(&queued.id)?["state"] == "QUEUED");
            let stats = ui.stats()?;
            ensure!(
                stats["runningQueries"] == 1 && stats["queuedQueries"] == 1,
                "unexpected activity {stats}"
            );
            // Seeing a query is no right to stop it. An own query needs none.
            ensure!(ui.auditor.kill(&queued.id)? == 403);
            ensure!(ui.stranger.kill(&queued.id)? == 403);
            let own = ui.auditor.logged_in("waiter")?;
            stopped_twice(&own, &queued.id)?;
            let page = queued.get(&waiter)?;
            ensure!(!queued.open, "a stopped query kept its cursor");
            ended(&page.json()?, &ui.detail(&queued.id)?)
        })?;
        stopped_twice(&ui.operator, &running.id)?;
        while running.open {
            let page = running.get(&holder)?;
            if !running.open {
                ended(&page.json()?, &ui.detail(&running.id)?)?;
            }
        }
        ensure!(ui.operator.kill(&running.id)? == 409);
        Ok(())
    })?;
    ensure!(ui.operator.kill("20260101_000000_00000_aaaaa")? == 410);
    cx.action("Stopped a queued and a running query from the UI, once each");
    Ok(())
}

/// The first request stands. A second one may still meet a running query.
fn stopped_twice(browser: &Browser, id: &str) -> Result<()> {
    ensure!(browser.kill(id)? == 202, "the stop was not received");
    let repeated = browser.kill(id)?;
    ensure!(
        matches!(repeated, 202 | 409),
        "a repeated stop got {repeated}"
    );
    Ok(())
}

/// The client and the UI tell the same end.
fn ended(page: &Value, detail: &Value) -> Result<()> {
    let error = &page["error"];
    ensure!(
        error["errorName"] == "ADMINISTRATIVELY_KILLED",
        "the client saw another end: {error}"
    );
    same_failure(error, detail)
}

fn same_failure(error: &Value, detail: &Value) -> Result<()> {
    ensure!(
        detail["state"] == "FAILED"
            && detail["errorType"] == error["errorType"]
            && detail["errorCode"]["name"] == error["errorName"]
            && detail["errorCode"]["code"] == error["errorCode"]
            && detail["failureInfo"]["message"] == error["message"],
        "the UI tells another failure: {error} {detail}"
    );
    Ok(())
}

fn failed(cx: &mut ScenarioContext, ui: &Ui) -> Result<()> {
    let actor = client(cx, "operator", "failed")?;
    for sql in ["SELECT 1 / 0", "SELECT missing_column", "SELECT FROM"] {
        let pages = actor.execute(sql)?;
        let id = id(&pages[0].json()?)?;
        let last = pages.last().context("no page")?.json()?;
        let detail = ui.detail(&id)?;
        ensure!(detail["query"] == sql, "the detail shows another text");
        same_failure(&last["error"], &detail)?;
        ensure!(ui.summary(&id)?["errorCode"] == detail["errorCode"]);
        // A failed query cannot be stopped again.
        ensure!(ui.operator.kill(&id)? == 409);
    }
    cx.action("Runtime, analysis and syntax failures read the same through SQL and the UI");
    Ok(())
}

fn id(page: &Value) -> Result<String> {
    Ok(page["id"]
        .as_str()
        .context("a page without an ID")?
        .to_owned())
}

/// Wait for final figures and return the detail with its first page's ID.
fn finished(
    cx: &ScenarioContext,
    ui: &Ui,
    actor: &TrinoClient,
    sql: &str,
) -> Result<(Value, Value)> {
    let pages = actor.execute(sql)?;
    for page in &pages {
        page.assert_success()?;
    }
    let id = id(&pages[0].json()?)?;
    let last = pages.last().context("no page")?.json()?;
    let detail = until(
        cx,
        "observe final figures",
        || ui.detail(&id),
        |detail| detail["finalQueryInfo"] == true,
    )?;
    ensure!(detail["state"] == "FINISHED");
    Ok((detail, last))
}

fn number(detail: &Value, key: &str) -> Result<u64> {
    detail["queryStats"][key]
        .as_u64()
        .with_context(|| format!("missing {key} in {}", detail["queryStats"]))
}

fn written_and_scanned(cx: &mut ScenarioContext, ui: &Ui) -> Result<()> {
    let actor = client(cx, "operator", "tables")?;
    actor.execute("CREATE SCHEMA lake.ui")?;
    actor.execute("CREATE TABLE lake.ui.facts (k BIGINT, v BIGINT)")?;
    let (written, page) = finished(
        cx,
        ui,
        &actor,
        "INSERT INTO lake.ui.facts SELECT sequential_number, sequential_number * 2 FROM TABLE(sequence(1, 5000))",
    )?;
    ensure!(
        page["updateCount"] == 5000 && number(&written, "writtenPositions")? == 5000,
        "the UI counts other written rows"
    );
    ensure!(
        written["updateType"] == "INSERT",
        "{}",
        written["updateType"]
    );

    // A broadcast join would share a stage, and so its input, with a scan.
    let apart = actor.with_session(&[("x-trino-session", "join_distribution_type=PARTITIONED")]);
    let (read, page) = finished(cx, ui, &apart, JOIN)?;
    // Each side reads the table once. The join's input is not a scan.
    ensure!(
        number(&read, "processedInputPositions")? == 10_000,
        "unexpected scan input {}",
        read["queryStats"]
    );
    ensure!(
        number(&read, "outputPositions")? == 1,
        "the root returned another row count"
    );
    ensure!(
        number(&read, "physicalInputPositions")? == 10_000
            && page["stats"]["physicalInputBytes"].is_u64(),
        "the scan lost its physical input"
    );
    let tables = read["referencedTables"]
        .as_array()
        .context("missing referenced tables")?;
    ensure!(
        tables.iter().any(|table| table["catalog"] == CATALOG
            && table["schema"] == "ui"
            && table["table"] == "facts"),
        "the join lost its table: {tables:?}"
    );
    ensure!(
        number(&read, "completedDrivers")? == number(&read, "totalDrivers")?
            && number(&read, "completedDrivers")? > 0,
        "a finished query keeps open drivers"
    );
    // The same query through SQL.
    let sql = format!(
        "SELECT state, \"user\" FROM system.runtime.queries WHERE query_id = '{}'",
        id_of(&read)?
    );
    let rows = actor
        .execute(&sql)?
        .iter()
        .map(|page| Ok(page.assert_success()?["data"].clone()))
        .collect::<Result<Vec<_>>>()?;
    ensure!(
        rows.iter()
            .any(|rows| *rows == json!([["FINISHED", "operator"]])),
        "SQL tells another story: {rows:?}"
    );
    cx.action("Written rows, the scan input of a join and its tables match the statement");
    Ok(())
}

/// What each statement read, by the names and users of its own analysis, and
/// still so after the objects are gone.
fn referenced(cx: &mut ScenarioContext, ui: &Ui) -> Result<()> {
    // A view stores the catalog and schema of the session that created it.
    let session = [("x-trino-catalog", CATALOG), ("x-trino-schema", "ui")];
    let owner = client(cx, "operator", "own the referenced objects")?.with_session(&session);
    let reader = client(cx, "visitor", "read through a view")?.with_session(&session);
    owner.execute("CREATE TABLE lake.ui.notes (k BIGINT, v BIGINT)")?;
    owner.execute("INSERT INTO lake.ui.notes VALUES (-1, 10), (2, 20)")?;
    let mut kept = Vec::new();
    for (actor, sql, tables, routines) in [
        (
            &owner,
            "CREATE VIEW lake.ui.noted AS SELECT abs(k) AS k FROM lake.ui.notes",
            vec![("notes", "operator", true)],
            vec![("abs", "operator")],
        ),
        (
            &reader,
            "SELECT max(k) FROM lake.ui.noted",
            vec![("noted", "visitor", true), ("notes", "operator", false)],
            vec![("abs", "operator"), ("max", "visitor")],
        ),
        (
            &owner,
            "CREATE MATERIALIZED VIEW lake.ui.totals AS SELECT k, sum(v) AS v FROM lake.ui.notes GROUP BY k",
            vec![("notes", "operator", true)],
            vec![("sum", "operator")],
        ),
        (
            &owner,
            "REFRESH MATERIALIZED VIEW lake.ui.totals",
            vec![("notes", "operator", true)],
            vec![("sum", "operator")],
        ),
        (
            &owner,
            "SELECT k FROM lake.ui.totals",
            vec![("totals", "operator", true)],
            vec![],
        ),
        (&owner, "ANALYZE lake.ui.notes", vec![], vec![]),
    ] {
        let (detail, _) = finished(cx, ui, actor, sql)?;
        let expected = json!([
            tables
                .iter()
                .map(|(table, user, direct)| json!({
                    "catalog": CATALOG, "schema": "ui", "table": table,
                    "authorization": user, "directlyReferenced": direct,
                }))
                .collect::<Vec<_>>(),
            routines
                .iter()
                .map(|(routine, user)| json!({"routine": routine, "authorization": user}))
                .collect::<Vec<_>>(),
        ]);
        let actual = json!([detail["referencedTables"], detail["routines"]]);
        ensure!(
            actual == expected,
            "{sql} references {actual}, not {expected}"
        );
        kept.push((id_of(&detail)?.to_owned(), actual));
    }
    for sql in [
        "DROP MATERIALIZED VIEW lake.ui.totals",
        "DROP VIEW lake.ui.noted",
        "DROP TABLE lake.ui.notes",
    ] {
        for page in owner.execute(sql)? {
            page.assert_success()?;
        }
    }
    for (id, before) in kept {
        let detail = ui.detail(&id)?;
        ensure!(
            json!([detail["referencedTables"], detail["routines"]]) == before,
            "dropping an object rewrote the references of {id}"
        );
    }
    cx.action("Views, materialized views and ANALYZE listed their own sources, and dropping them changed nothing");
    Ok(())
}

fn id_of(detail: &Value) -> Result<&str> {
    detail["queryId"].as_str().context("a detail without an ID")
}

/// The driver's source and tags are text the user typed. They must return.
fn labelled(cx: &mut ScenarioContext, ui: &Ui) -> Result<()> {
    let id = submit_labelled(cx, "operator", "ui-check", "nightly,ui", cx.deadline())?;
    let detail = ui.detail(&id)?;
    let session = &detail["session"];
    ensure!(
        session["source"] == "ui-check"
            && session["user"] == "operator"
            && session["clientTags"] == json!(["nightly", "ui"])
            && session["remoteUserAddress"].is_string(),
        "the session lost what the driver sent: {session}"
    );
    ensure!(ui.summary(&id)?["sessionSource"] == "ui-check");
    cx.action("A JDBC query kept its source and tags");
    Ok(())
}

fn workers(cx: &mut ScenarioContext, ui: &Ui) -> Result<()> {
    let nodes = ui.auditor.expect("/ui/api/worker", 200)?.json()?;
    let nodes = nodes.as_array().context("the node list")?;
    let mut workers = Vec::new();
    for node in nodes {
        let id = node["nodeId"].as_str().context("a node without an ID")?;
        let path = format!("/ui/api/worker/{id}");
        let coordinator = node["coordinator"] == true;
        // The Worker's allocator and its memory pool are sampled periodically.
        let page = until(
            cx,
            "observe the readings of a node",
            || ui.auditor.expect(&format!("{path}/status"), 200)?.json(),
            |page| {
                page.get("heapUsed").is_some()
                    && (coordinator || page["memoryInfo"].get("pool").is_some())
            },
        )?;
        ensure!(
            page["nodeId"] == id
                && page["coordinator"] == coordinator
                && page["nodeVersion"]["version"] == node["nodeVersion"]
                && page["internalAddress"] == node["nodeIp"],
            "a page describes another node {page}"
        );
        let positive = |value: &Value| value.as_f64().is_some_and(|value| value > 0.0);
        let share = |value: &Value| {
            value
                .as_f64()
                .is_some_and(|value| (0.0..=1.0).contains(&value))
        };
        ensure!(
            positive(&page["processors"])
                && positive(&page["heapUsed"])
                && positive(&page["heapAvailable"])
                // The allocator can report more than the process keeps resident.
                && page["nonHeapUsed"].is_u64()
                && share(&page["processCpuLoad"])
                && share(&page["systemCpuLoad"]),
            "unexpected readings {page}"
        );
        let pool = page["memoryInfo"].get("pool");
        ensure!(
            pool.is_some() != coordinator && pool.is_none_or(|pool| positive(&pool["maxBytes"])),
            "unexpected memory pool {page}"
        );
        // Java threads are never shown as an empty list.
        ui.auditor.expect(&format!("{path}/thread"), 501)?;
        if !coordinator {
            workers.push(path);
        }
    }
    ensure!(
        nodes.len() == 4 && workers.len() == 3,
        "unexpected nodes {nodes:?}"
    );

    let holder = client(cx, "holder", "memory-holder")?;
    // The smaller side stays in memory for as long as the join runs.
    let join = "SELECT sum(a.n * b.n % 7) FROM TABLE(sequence(1, 10000000)) a(n) \
                CROSS JOIN TABLE(sequence(1, 1000000)) b(n)";
    with_original_query(&holder, join, |running| {
        let pool = |browser: &Browser, path: &str| -> Result<Value> {
            let page = browser.expect(&format!("{path}/status"), 200)?.json()?;
            Ok(page["memoryInfo"]["pool"].clone())
        };
        let mut place = "";
        until(
            cx,
            "observe the memory of a running query",
            || {
                running.get(&holder)?.assert_success()?;
                for path in &workers {
                    let seen = pool(&ui.auditor, path)?;
                    let held = &seen["queryMemoryReservations"][&running.id];
                    if held.as_i64().is_some_and(|held| held > 1 << 20) {
                        place = path;
                        return Ok(seen);
                    }
                }
                Ok(Value::Null)
            },
            |seen| !seen.is_null(),
        )?;
        let hidden = pool(&ui.stranger, place)?;
        ensure!(
            hidden["queryMemoryReservations"] == json!({})
                && hidden["reservedBytes"]
                    .as_i64()
                    .is_some_and(|held| held > 1 << 20),
            "a node page shows a query without its right {hidden}"
        );
        stopped_twice(&ui.operator, &running.id)?;
        while running.open {
            running.get(&holder)?;
        }
        Ok(())
    })?;
    cx.action("Read one coordinator and three Workers, and a query's memory only with its right");
    Ok(())
}

/// The same coordinator behind a TLS edge, at its root and below a prefix.
fn proxied(cx: &mut ScenarioContext, private: &Path) -> Result<()> {
    let mut command = ManagedCommand::new("python3");
    command
        .arg("-B")
        .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/scenarios/web_ui/proxy.py"))
        .arg(private)
        .arg(cx.fe_http_port().to_string());
    command.observe_group_exit_until(cx.deadline());
    let run = capture_command_until(
        command,
        tempfile::tempfile()?,
        tempfile::tempfile()?,
        cx.deadline(),
    )?;
    let ok = run.group_exit_observed()
        && !run.timed_out
        && run.failures.is_empty()
        && run.output.status.success();
    let detail = String::from_utf8_lossy(&run.output.stderr).into_owned();
    run.release_diagnostics()?;
    ensure!(ok, "read the UI through its proxy: {detail}");
    cx.action("Every page of a proxied query linked to the UI under its public prefix");
    Ok(())
}
