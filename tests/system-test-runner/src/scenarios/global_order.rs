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

//! Compare a global order with the work of the original Tasks and lanes that
//! built it.
use super::connector::{create_catalog, create_warehouse, with_cleanup};
use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use super::observation_records::{num, records};
use super::query_output::{observe_statement, read_typed_pages, require_three_backends};
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use crate::actors::sql::{self, SqlSession};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::{ObservationAction, TASK_OPERATOR_LANE};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    time::Instant,
};

const TABLE: &str = "global_order.fixture.events";
const FILES: u64 = 12;
const PER_FILE: u64 = 300;
const ROWS: u64 = FILES * PER_FILE;
const DOP: u64 = 4;

/// Every file holds each twelfth key, so neighbours never share a file.
fn events(session: &mut SqlSession) -> Result<()> {
    session.execute(format!("CREATE TABLE {TABLE} (k BIGINT, file BIGINT)"))?;
    for file in 0..FILES {
        let write = session.execute(format!(
            "INSERT INTO {TABLE} SELECT ({PER_FILE} - i) * {FILES} + {file}, {file}
             FROM TABLE(sequence(1, {PER_FILE})) s(i)"
        ))?;
        sql::expect_update_count(&write, PER_FILE)?;
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Work {
    /// Every producer orders its own rows and merges its lanes.
    Lanes { limit: Option<u64> },
    /// One driver orders all rows after they were gathered.
    Central,
}

struct Trial {
    name: &'static str,
    sql: String,
    session: &'static str,
    expected: Vec<Value>,
    work: Work,
}

fn trials() -> Vec<Trial> {
    let order = |name, session, work| Trial {
        name,
        sql: format!("SELECT k FROM {TABLE} ORDER BY k"),
        session,
        expected: (0..ROWS).map(|k| json!([k])).collect(),
        work,
    };
    vec![
        order("complete", "", Work::Lanes { limit: None }),
        order("central", "distributed_sort=false", Work::Central),
        Trial {
            name: "leading",
            sql: format!("SELECT k FROM {TABLE} ORDER BY k OFFSET 20 LIMIT 10"),
            session: "distributed_sort=false",
            expected: (20..30).map(|k| json!([k])).collect(),
            work: Work::Lanes { limit: Some(30) },
        },
        Trial {
            name: "offset",
            sql: format!(
                "SELECT k FROM {TABLE} ORDER BY k DESC OFFSET {} ROWS",
                ROWS - 2
            ),
            session: "",
            expected: vec![json!([1]), json!([0])],
            work: Work::Lanes { limit: None },
        },
        Trial {
            name: "window",
            sql: format!(
                "SELECT k, before FROM (SELECT k, lag(file) OVER (ORDER BY k) AS before
                 FROM {TABLE}) w WHERE k < 14"
            ),
            session: "",
            expected: (0..14_u64)
                .map(|k| json!([k, k.checked_sub(1).map(|k| k % FILES)]))
                .collect(),
            work: Work::Lanes { limit: None },
        },
        // Both rows of each match come from different files.
        Trial {
            name: "pattern",
            sql: format!(
                "SELECT count(*), sum(IF(b = a + 1 AND x <> y, 1, 0)), min(a), max(b)
                 FROM {TABLE} MATCH_RECOGNIZE (ORDER BY k
                 MEASURES A.k AS a, B.k AS b, A.file AS x, B.file AS y
                 PATTERN (A B) DEFINE B AS B.k = A.k + 1)"
            ),
            session: "",
            expected: vec![json!([ROWS / 2, ROWS / 2, 0, ROWS - 1])],
            work: Work::Lanes { limit: None },
        },
    ]
}

impl Trial {
    fn analyze(&self) -> String {
        format!("EXPLAIN ANALYZE VERBOSE {}", self.sql)
    }
}

#[derive(Default)]
pub(super) struct GlobalOrder(SqlIntentOwner);

impl Scenario for GlobalOrder {
    fn name(&self) -> &'static str {
        "sort/global-order"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("sort")
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "rows of every sorting lane and local merge of the selected statement",
            ))
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let specs = trials()
            .iter()
            .map(|trial| StatementSpec {
                sql: trial.analyze(),
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|be| (be, ObservationAction::TaskProtocol.as_str(), None))
                    .collect(),
            })
            .collect();
        Ok(Some(self.0.freeze(specs, &[], cluster_size, deadline)?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let baseline = context
            .handle()
            .query_execution_resource_snapshot()?
            .context("missing resource baseline")?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "global-order")?;
        let result = (|| -> Result<()> {
            create_catalog(&mut session, "global_order", &warehouse)?;
            session.execute("CREATE SCHEMA global_order.fixture")?;
            events(&mut session)?;
            for (index, trial) in trials().iter().enumerate() {
                self.observe(context, index, trial)
                    .with_context(|| format!("global order trial {}", trial.name))?;
            }
            Ok(())
        })();
        let cleanup = session
            .execute("DROP CATALOG IF EXISTS global_order")
            .map(|_| ())
            .context("drop global order catalog");
        let deadline = context.deadline();
        with_cleanup(
            with_cleanup(result, cleanup),
            context
                .handle()
                .await_query_execution_resource_convergence(&baseline, deadline),
        )
    }
}

impl GlobalOrder {
    fn observe(&self, context: &mut ScenarioContext, index: usize, trial: &Trial) -> Result<()> {
        let root = context
            .scenario_root()
            .join(format!("global-order-{}", trial.name));
        fs::create_dir_all(&root)?;
        let mut settings = format!("task_concurrency={DOP}");
        if !trial.session.is_empty() {
            settings.push(',');
            settings.push_str(trial.session);
        }
        let client = TrinoClient::new(
            context.trino_port(),
            context.sql_user(),
            context.deadline(),
            &root,
        )?
        .with_session(&[("x-trino-session", &settings)]);
        let (_, mut rows) = read_typed_pages(&client.execute(&trial.sql)?, trial.name)?;
        if trial.name == "window" {
            // This statement has no order of its own.
            rows.sort_by_key(|row| row[0].as_u64());
        }
        ensure!(rows == trial.expected, "unexpected rows: {rows:?}");
        let selected = self.0.take(index)?;
        let pages = observe_statement(context, &client, &selected, &trial.analyze())?;
        let (_, output) = read_typed_pages(&pages, "global order profile")?;
        let profile = output
            .iter()
            .map(|row| row[0].as_str().context("missing profile text"))
            .collect::<Result<Vec<_>>>()?
            .join("\n");
        fs::write(root.join("analyze.txt"), &profile)?;
        let lanes = lanes(context, &selected)?;
        fs::write(root.join("lanes.json"), serde_json::to_vec(&lanes)?)?;
        verify_work(&lanes, trial.work, &profile)
    }
}

/// The operator instances of this exact execution on every Worker.
fn lanes(context: &mut ScenarioContext, selected: &SelectedStatement) -> Result<Vec<Value>> {
    let owner = context.handle();
    let mut lanes = Vec::new();
    for worker in 0..owner.be_count() {
        let Some(binding) = owner.selected_execution_observation_binding(
            worker,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            None,
        )?
        else {
            continue;
        };
        let execution = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        let log = owner.be_stdout_contents(worker, usize::MAX)?;
        lanes.extend(
            records(&log, &[TASK_OPERATOR_LANE])
                .into_iter()
                .filter(|lane| lane["execution_id"] == execution),
        );
    }
    ensure!(!lanes.is_empty(), "missing original operator measurements");
    Ok(lanes)
}

/// A source has no input and a sink no output.
fn rows(lane: &Value, side: &str) -> Result<u64> {
    if lane[side] == "none" {
        return Ok(0);
    }
    num(lane, side)
}

type Task = (String, u64, u64);

/// Rows of the operator by Task, one entry for each of its drivers.
fn by_task(lanes: &[Value], operator: &str) -> Result<BTreeMap<Task, Vec<(u64, u64)>>> {
    let mut tasks = BTreeMap::<Task, Vec<_>>::new();
    for lane in lanes {
        let label = lane["operator"].as_str().context("missing operator")?;
        if !label.starts_with(operator) {
            continue;
        }
        let task = (
            lane["backend"].as_str().context("backend")?.to_owned(),
            num(lane, "stage")?,
            num(lane, "task")?,
        );
        tasks
            .entry(task)
            .or_default()
            .push((rows(lane, "input_rows")?, rows(lane, "output_rows")?));
    }
    Ok(tasks)
}

fn verify_work(lanes: &[Value], work: Work, profile: &str) -> Result<()> {
    let sinks = by_task(lanes, "LOCAL_MERGE_SINK")?;
    let sources = by_task(lanes, "LOCAL_MERGE_SOURCE")?;
    let limit = match work {
        Work::Central => {
            ensure!(sinks.is_empty() && sources.is_empty(), "unexpected merge");
            let sorts = by_task(lanes, "COMPILED_SORT")?;
            let counts = sorts.values().flatten().collect::<Vec<_>>();
            ensure!(
                counts == [&(ROWS, ROWS)],
                "expected one sorting driver: {sorts:?}"
            );
            return Ok(());
        }
        Work::Lanes { limit } => limit,
    };
    let sorts = by_task(
        lanes,
        if limit.is_some() {
            "COMPILED_TOP_N"
        } else {
            "COMPILED_SORT"
        },
    )?;
    let total = |tasks: &BTreeMap<Task, Vec<(u64, u64)>>| {
        tasks
            .values()
            .flatten()
            .fold((0, 0), |sum, lane| (sum.0 + lane.0, sum.1 + lane.1))
    };
    let workers = sorts
        .iter()
        .filter(|(_, lanes)| lanes.iter().any(|lane| lane.0 > 0))
        .map(|((backend, ..), _)| backend)
        .collect::<BTreeSet<_>>();
    ensure!(workers.len() > 1, "one Worker sorted every row: {sorts:?}");
    ensure!(
        sorts
            .values()
            .any(|lanes| lanes.iter().filter(|lane| lane.0 > 0).count() > 1),
        "every Task sorted on one lane: {sorts:?}"
    );
    let sorted = total(&sorts);
    let merged = (total(&sinks).0, total(&sources).1);
    ensure!(
        sorted.0 == ROWS,
        "rows were lost before the sort: {sorted:?}"
    );
    ensure!(
        sorts.keys().eq(sinks.keys()) && sinks.keys().eq(sources.keys()),
        "each sorting Task merges its own lanes"
    );
    ensure!(sources.values().all(|readers| readers.len() == 1));
    ensure!(sinks.values().all(|lanes| lanes.len() as u64 == DOP));
    match limit {
        None => ensure!(
            sorted.1 == ROWS && merged == (ROWS, ROWS),
            "a complete order lost rows: {sorted:?} {merged:?}"
        ),
        Some(limit) => {
            ensure!(
                sorts.values().flatten().all(|lane| lane.1 <= limit),
                "a lane kept more than {limit} candidates: {sorts:?}"
            );
            ensure!(
                sources.values().flatten().all(|reader| reader.1 <= limit),
                "a Task sent more than {limit} candidates: {sources:?}"
            );
        }
    }
    let lanes = sinks.values().map(Vec::len).sum::<usize>();
    let line = format!(
        "local-merge: lanes={lanes}, input-rows={}, output-rows={}",
        merged.0, merged.1
    );
    ensure!(profile.contains(&line), "missing {line} in {profile}");
    Ok(())
}
