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

//! What the stage pages read, over three Workers of different widths that keep
//! no public Task details once a Task ended.

use super::*;
use crate::{
    actors::trino_protocol::TrinoClient,
    scenario::{ScenarioFeatures, ScenarioFixture, ScenarioLaunchConfig, ScenarioObservation},
    scenarios::{
        declarations::{DOCKER_ENVIRONMENT, EXPLICIT_DISTRIBUTED},
        mv_uea7::ManagedMvRestFixture,
        trino_protocol::query_observation::with_original_query,
    },
};
use novarocks_cluster_harness::{RoleFile, RoleTarget, TestClusterOwner};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
    time::Duration,
};
use tempfile::TempDir;

const CATALOG: &str = "lake";
const POLL: Duration = Duration::from_millis(50);
const FILES: u64 = 24;
const ROWS: u64 = 2_400;
const GROUPED: &str = "SELECT k % 17, count(*), sum(v) FROM lake.diag.facts GROUP BY 1";
/// Scan and compute width of each Worker.
const WIDTHS: [(u64, u64); 3] = [(1, 1), (4, 1), (4, 4)];
/// Only the policy of one user knows this number.
const POLICY_VALUE: &str = "424242";

#[derive(Default)]
pub(super) struct ExecutionDiagnostics {
    state: Mutex<Option<State>>,
}

struct State {
    rest: ManagedMvRestFixture,
    _private: TempDir,
}

impl Scenario for ExecutionDiagnostics {
    fn name(&self) -> &'static str {
        "web-ui/execution-diagnostics"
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
            secondary: &["task.lifecycle", "optimizer.plan", "trino.protocol"],
        }
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(WIDTHS.len())
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_fixture(ScenarioFixture::PrivateMvRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::DuringExecution(
                "Compare the stage graph with the Workers' widths and open one running Task",
            ));
        inputs(&mut declaration);
        declaration
    }

    fn launch_config_until(&self, root: &Path, deadline: Instant) -> Result<ScenarioLaunchConfig> {
        let mut slot = self.state.lock().unwrap();
        ensure!(slot.is_none(), "one launch per scenario");
        install_minimal(&package_root(root))?;
        let private = tempfile::tempdir()?;
        let (rest, mut launch) = ManagedMvRestFixture::start(root, CATALOG, deadline)?;
        fs::write(
            private.path().join("rules.json"),
            json!({
                "catalogs": [{"allow": "all"}],
                "tables": [
                    {
                        "user": "filtered", "catalog": CATALOG, "privileges": ["SELECT"],
                        "filter": format!("k <> {POLICY_VALUE}"),
                    },
                    {"privileges": ["SELECT", "INSERT", "DELETE", "UPDATE", "OWNERSHIP"]},
                ],
                "queries": [
                    {"user": "operator", "allow": ["execute", "view", "kill"]},
                    {"allow": ["execute"]},
                ],
            })
            .to_string(),
        )?;
        fs::write(
            private.path().join("access"),
            format!(
                "access-control.name=file\nsecurity.config-file={}\n",
                private.path().join("rules.json").display()
            ),
        )?;
        let access = private.path().join("access").display().to_string();
        let mut set = |role, key: &str, value: String| {
            launch
                .config_overlay
                .set(role, RoleFile::Config, key, value);
        };
        set(RoleTarget::Fe, "access-control.config-files", access);
        set(
            RoleTarget::Fe,
            "task.info-update-interval",
            "100ms".to_owned(),
        );
        // The internal record that completes a query is independent of this.
        set(RoleTarget::AllBe, "task.info.max-age", "0s".to_owned());
        set(RoleTarget::AllBe, "task.max-worker-threads", "4".to_owned());
        for (index, (scan, compute)) in WIDTHS.into_iter().enumerate() {
            let role = || RoleTarget::Be(index);
            set(role(), "task.max-drivers-per-task", scan.to_string());
            set(role(), "task.concurrency", compute.to_string());
        }
        *slot = Some(State {
            rest,
            _private: private,
        });
        Ok(launch)
    }

    fn run(&self, cx: &mut ScenarioContext) -> Result<()> {
        let ui = Browser::plain(cx.fe_http_port(), cx.deadline())?;
        let pages = Pages {
            operator: ui.logged_in("operator")?,
            stranger: ui.logged_in("stranger")?,
            anonymous: ui,
        };
        prepared(cx)?;
        widths(cx, &pages)?;
        opened(cx, &pages)?;
        restricted(cx, &pages)?;
        optimized(cx, &pages)?;
        Ok(())
    }

    fn teardown(&self) -> Result<()> {
        match self.state.lock().unwrap().take() {
            Some(mut state) => state.rest.shutdown(),
            None => Ok(()),
        }
    }
}

struct Pages {
    operator: Browser,
    stranger: Browser,
    anonymous: Browser,
}

impl Pages {
    fn detail(&self, id: &str) -> Result<Value> {
        self.operator
            .expect(&format!("/ui/api/query/{id}"), 200)?
            .json()
    }

    /// Run a statement and wait for its last figures.
    fn finished(&self, cx: &ScenarioContext, actor: &TrinoClient, sql: &str) -> Result<Value> {
        let answers = actor.execute(sql)?;
        for answer in &answers {
            answer.assert_success()?;
        }
        let first = answers[0].json()?;
        let id = first["id"].as_str().context("a page without an ID")?;
        until(
            cx,
            "observe final figures",
            || self.detail(id),
            |detail| detail["finalQueryInfo"] == true,
        )
    }
}

fn client(cx: &ScenarioContext, user: &str, step: &str) -> Result<TrinoClient> {
    let root = cx.scenario_root().join(step);
    Ok(TrinoClient::new(cx.trino_port(), user, cx.deadline(), &root)?.expecting_web_ui_links())
}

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

fn list(value: &Value) -> Result<&[Value]> {
    let list = value.as_array().context("a list is missing")?;
    Ok(list)
}

fn text(value: &Value) -> Result<&str> {
    value.as_str().context("a text is missing")
}

fn prepared(cx: &mut ScenarioContext) -> Result<()> {
    let actor = client(cx, "operator", "prepare")?;
    let run = |sql: String| -> Result<()> {
        for page in actor.execute(&sql)? {
            page.assert_success()?;
        }
        Ok(())
    };
    run("CREATE SCHEMA lake.diag".into())?;
    run("CREATE TABLE lake.diag.facts (k BIGINT, v BIGINT)".into())?;
    let rows = ROWS / FILES;
    for file in 0..FILES {
        let first = file * rows + 1;
        run(format!(
            "INSERT INTO lake.diag.facts SELECT sequential_number, 1 FROM TABLE(sequence({first}, {}))",
            first + rows - 1
        ))?;
    }
    cx.action(format!("Wrote {ROWS} rows as {FILES} files"));
    Ok(())
}

/// Every fragment that the plan of a stage reads from, and every node ID.
fn plan(node: &Value, sources: &mut BTreeSet<String>, ids: &mut BTreeSet<String>) -> Result<()> {
    ids.insert(text(&node["id"])?.to_owned());
    if let Some(own) = node.get("sourceFragmentIds") {
        for id in list(own)? {
            sources.insert(text(id)?.to_owned());
        }
    }
    for field in ["source", "left", "right", "filteringSource"] {
        if let Some(input) = node.get(field) {
            plan(input, sources, ids)?;
        }
    }
    if let Some(inputs) = node.get("sources") {
        for input in list(inputs)? {
            plan(input, sources, ids)?;
        }
    }
    Ok(())
}

/// The edges reach every stage but the root, and each operator of a stage
/// names a node of its own plan.
fn linked(detail: &Value) -> Result<&[Value]> {
    let stages =
        list(&detail["stages"]["stages"]).with_context(|| format!("no graph: {detail}"))?;
    ensure!(
        stages[0]["stageId"] == detail["stages"]["outputStageId"],
        "the root is not first"
    );
    let query = text(&detail["queryId"])?;
    let mut sources = BTreeSet::new();
    let mut numbers = BTreeSet::new();
    for stage in stages {
        let number = text(&stage["plan"]["id"])?;
        ensure!(
            stage["stageId"] == format!("{query}.{number}"),
            "a stage and its plan have different numbers"
        );
        let mut ids = BTreeSet::new();
        plan(&stage["plan"]["root"], &mut sources, &mut ids)?;
        let drawn: Value = serde_json::from_str(text(&stage["plan"]["jsonRepresentation"])?)?;
        ensure!(
            ids.contains(text(&drawn["id"])?),
            "the two plans of a stage name other nodes"
        );
        for operator in list(&stage["stageStats"]["operatorSummaries"])? {
            if let Some(node) = operator.get("planNodeId") {
                ensure!(
                    ids.contains(text(node)?),
                    "an operator names a foreign node: {operator}"
                );
            }
        }
        numbers.insert(number.to_owned());
    }
    numbers.remove(text(&stages[0]["plan"]["id"])?);
    ensure!(
        sources == numbers,
        "the edges {sources:?} do not reach exactly {numbers:?}"
    );
    Ok(stages)
}

/// Nodes in the order of the Workers' configuration.
fn nodes(cx: &mut ScenarioContext) -> Result<Vec<String>> {
    let rows = cx.handle().coordinator_worker_topology()?;
    (0..WIDTHS.len())
        .map(|index| {
            let process = cx.handle().worker_process_id(index)?.to_string();
            rows.iter()
                .find(|row| row.process_id.as_ref() == Some(&process))
                .and_then(|row| row.node_id.clone())
                .with_context(|| format!("BE[{index}] is not a known node"))
        })
        .collect()
}

/// The widths that the Workers themselves report for one statement.
fn reported_widths(cx: &ScenarioContext, actor: &TrinoClient) -> Result<BTreeMap<(u64, u64), u64>> {
    let mut widths = BTreeMap::new();
    for page in actor.execute(&format!("EXPLAIN ANALYZE VERBOSE {GROUPED}"))? {
        let body = page.assert_success()?;
        let Some(rows) = body.get("data") else {
            continue;
        };
        for line in list(rows)?.iter().filter_map(|row| row[0].as_str()) {
            for line in line
                .lines()
                .filter(|line| line.contains("ScanParallelism:"))
            {
                let value = |name: &str| -> Result<u64> {
                    line.split_whitespace()
                        .find_map(|item| item.strip_prefix(name)?.strip_prefix('='))
                        .with_context(|| format!("{name} is missing: {line}"))?
                        .parse()
                        .map_err(Into::into)
                };
                *widths
                    .entry((
                        value("ConnectorScanWidth")?,
                        value("ConnectorComputeWidth")?,
                    ))
                    .or_default() += 1;
            }
        }
    }
    cx.remaining("read the reported widths")?;
    Ok(widths)
}

fn widths(cx: &mut ScenarioContext, pages: &Pages) -> Result<()> {
    let nodes = nodes(cx)?;
    let actor = client(cx, "operator", "widths")?;
    let wide = actor.with_session(&[("x-trino-session", "task_concurrency=4")]);
    for (actor, widths, first) in [
        (&actor, WIDTHS, [0, 1, 2]),
        (&wide, [(1, 4), (4, 4), (4, 4)], [2, 2, 2]),
    ] {
        let mut expected = BTreeMap::new();
        for width in widths {
            *expected.entry(width).or_default() += 1;
        }
        let reported = reported_widths(cx, actor)?;
        ensure!(
            reported == expected,
            "the Workers ran {reported:?} instead of {expected:?}"
        );
        let detail = pages.finished(cx, actor, GROUPED)?;
        ensure!(detail["state"] == "FINISHED" && detail["pruned"] == false);
        let stages = linked(&detail)?;
        let scan = stages
            .iter()
            .find(|stage| {
                stage["plan"]["jsonRepresentation"]
                    .as_str()
                    .is_some_and(|plan| plan.contains("TableScan") || plan.contains("lake.diag"))
            })
            .context("no stage scans the table")?;
        let tasks = list(&scan["tasks"])?;
        ensure!(
            tasks.len() == nodes.len(),
            "the scan ran on {} Workers",
            tasks.len()
        );
        let mut rows = 0;
        for task in tasks {
            let node = text(&task["taskStatus"]["nodeId"])?;
            let index = nodes
                .iter()
                .position(|known| known == node)
                .with_context(|| format!("a Task ran on the unknown node {node}"))?;
            let pipelines = list(&task["stats"]["pipelines"])?;
            let ids: BTreeSet<_> = pipelines
                .iter()
                .filter_map(|pipeline| pipeline["pipelineId"].as_u64())
                .collect();
            ensure!(
                ids.first() == Some(&first[index]) && ids.iter().all(|id| id % 4 == first[index]),
                "BE[{index}] shows the pipelines {ids:?}"
            );
            rows += pipelines[0]["operatorSummaries"][0]["outputPositions"]
                .as_u64()
                .context("the scan lost its output")?;
        }
        // Different kinds of pipelines stay apart, and the same kind adds up.
        let sums: u64 = list(&scan["stageStats"]["operatorSummaries"])?
            .iter()
            .filter(|sum| {
                sum["operatorId"] == 0 && sum["pipelineId"].as_u64().is_some_and(|id| id < 4)
            })
            .filter_map(|sum| sum["outputPositions"].as_u64())
            .sum();
        ensure!(
            rows == ROWS && sums == ROWS,
            "the scans returned {rows} rows, their sum {sums}"
        );
    }
    cx.action("Three widths kept three pipeline numbers, and equal ones shared a number");
    Ok(())
}

/// A running Task answers from the process that runs it, and only to a viewer
/// of its query.
fn opened(cx: &mut ScenarioContext, pages: &Pages) -> Result<()> {
    let holder = client(cx, "holder", "opened")?;
    let join = "SELECT sum(a.n * b.n % 7) FROM TABLE(sequence(1, 10000000)) a(n) \
                CROSS JOIN TABLE(sequence(1, 1000000)) b(n)";
    let (id, path) = with_original_query(&holder, join, |running| {
        let id = running.id.clone();
        let detail = until(
            cx,
            "observe a running Task",
            || {
                running.get(&holder)?.assert_success()?;
                pages.detail(&id)
            },
            |detail| running_task(detail).is_some(),
        )?;
        let status = running_task(&detail).context("the running Task")?;
        let (node, task) = (text(&status["nodeId"])?, text(&status["taskId"])?);
        let path = format!("/ui/api/worker/{node}/task/{task}");
        let open = until(
            cx,
            "observe a registered driver",
            || pages.operator.expect(&path, 200)?.json(),
            |open| {
                open["stats"]["pipelines"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|pipeline| {
                        pipeline["drivers"]
                            .as_array()
                            .is_some_and(|drivers| !drivers.is_empty())
                    })
            },
        )?;
        ensure!(
            open["taskStatus"]["taskId"] == task && open["taskStatus"]["nodeId"] == node,
            "another Task answered: {open}"
        );
        pages.anonymous.expect(&path, 401)?;
        pages.stranger.expect(&path, 403)?;
        for other in nodes(cx)?.iter().filter(|other| *other != node) {
            pages
                .operator
                .expect(&format!("/ui/api/worker/{other}/task/{task}"), 404)?;
        }
        let prefix = task.strip_suffix(".0").context("a first attempt")?;
        for (other, status) in [
            (format!("{prefix}.1"), 404),
            (format!("{id}.999.0.0"), 404),
            ("nonsense".to_owned(), 400),
        ] {
            pages
                .operator
                .expect(&format!("/ui/api/worker/{node}/task/{other}"), status)?;
        }
        ensure!(
            pages.operator.kill(&id)? == 202,
            "the stop was not received"
        );
        while running.open {
            running.get(&holder)?;
        }
        Ok((id, path))
    })?;
    // No Task stays open after its end, while its query keeps every figure.
    until(
        cx,
        "observe the withdrawn Task details",
        || Ok(json!(pages.operator.get(&path)?.status)),
        |status| *status == 404,
    )?;
    let last = until(
        cx,
        "observe the last figures of the stopped query",
        || pages.detail(&id),
        |detail| detail["finalQueryInfo"] == true,
    )?;
    linked(&last)?;
    ensure!(pages.detail(&id)? == last, "final figures changed again");
    cx.action("A running Task opened on its own Worker, and its end withdrew only that answer");
    Ok(())
}

fn running_task(detail: &Value) -> Option<Value> {
    detail["stages"]["stages"]
        .as_array()?
        .iter()
        .flat_map(|stage| stage["tasks"].as_array().into_iter().flatten())
        .map(|task| &task["taskStatus"])
        .find(|status| status["state"] == "RUNNING")
        .cloned()
}

/// A plan below a policy names its table and tells nothing else.
fn restricted(cx: &mut ScenarioContext, pages: &Pages) -> Result<()> {
    let filtered = client(cx, "filtered", "restricted")?;
    let detail = pages.finished(
        cx,
        &filtered,
        "SELECT v, count(*) FROM lake.diag.facts WHERE k > 1000 GROUP BY v",
    )?;
    let stages = serde_json::to_string(linked(&detail)?)?;
    ensure!(
        stages.contains("facts"),
        "the restricted scan lost its public table: {stages}"
    );
    for hidden in [POLICY_VALUE, "1000"] {
        ensure!(
            !stages.contains(&format!("{hidden})")) && !stages.contains(&format!(" {hidden}")),
            "a restricted plan shows {hidden}: {stages}"
        );
    }
    cx.action("A filtered table kept its name and figures, and no predicate");
    Ok(())
}

/// The page shows the last output. The native details keep every one.
fn optimized(cx: &mut ScenarioContext, pages: &Pages) -> Result<()> {
    let actor = client(cx, "operator", "optimize")?;
    for sql in [
        "CREATE TABLE lake.diag.parts (k BIGINT, p BIGINT) WITH (partitioning = ARRAY['p'])",
        "INSERT INTO lake.diag.parts VALUES (1, 1), (2, 2)",
        "INSERT INTO lake.diag.parts VALUES (3, 1), (4, 2)",
    ] {
        for page in actor.execute(sql)? {
            page.assert_success()?;
        }
    }
    let sql = "ALTER TABLE lake.diag.parts EXECUTE optimize";
    let (id, native) = with_original_query(&actor, sql, |query| {
        while query.open {
            query.get(&actor)?.assert_success()?;
        }
        let native = query.details.read(None)?.assert_success()?;
        Ok((query.id.clone(), native))
    })?;
    let detail = until(
        cx,
        "observe the rewritten groups",
        || pages.detail(&id),
        |detail| detail["finalQueryInfo"] == true,
    )?;
    let stages = linked(&detail)?;
    let executions = list(&native["nova"]["executions"])?.len();
    ensure!(executions >= 2, "one execution rewrote both groups");
    ensure!(
        stages[0]["plan"]["id"] != "0",
        "the page shows the first group: {}",
        stages[0]["stageId"]
    );
    cx.action(format!(
        "{executions} executions rewrote two groups, and the page shows the last output"
    ));
    Ok(())
}
