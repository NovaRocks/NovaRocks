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

//! The same join under both execution policies, while the coordinator may not
//! read the first splits of its build table. Only the policy decides whether the
//! probe table gets splits meanwhile. Its Tasks are installed either way, and
//! the details of the running query say what the probe waits for.
use super::connector::{
    await_resource_convergence, create_catalog, create_warehouse, require_three_backends,
    resource_baseline, with_cleanup,
};
use super::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use super::native_stages::NativeStages;
use super::observation_records::{num, records};
use super::paimon::scan_statement_actor::ScanActor;
use super::sql_execution_controls::{
    ManifestSplitOpenTarget, SPLIT_OPEN_TRIGGER, SelectedStatement, SplitHold, SqlIntentOwner,
    StatementSpec,
};
use super::web_ui::{Browser, install_minimal, package_root};
use crate::actors::sql::{SqlSession, StatementFailure, StatementResult, TrinoValue};
use crate::actors::trino_protocol::TrinoClient;
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation, definition_input,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    LaunchProfile, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers::{
    FIRST_SPLIT_BATCH_HELD, ObservationAction, TASK_PREPARED_DOP, TASK_SPLIT_PLACEMENT,
};
use novarocks_test_functional_catalog::InputKind;
use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path, thread, time::Duration, time::Instant};

const CATALOG: &str = "scan_order";
const SCHEMA: &str = "fixture";
/// Every table has this many files, and a small file is one split.
const FILES: u64 = 3;
const PROBE_ROWS: i64 = 300;
const QUERY: &str = "SELECT count(*), sum(p.id) FROM scan_order.fixture.probe p \
                     JOIN scan_order.fixture.build b ON p.k = b.k";
const POLL: Duration = Duration::from_millis(20);
/// The probe gets its splits within this time when nothing withholds them.
const QUIET: Duration = Duration::from_secs(1);

#[derive(Clone, Copy)]
struct Trial {
    name: &'static str,
    policy: &'static str,
    cancelled: bool,
}

/// The first trial also says which stage and node read the probe table.
const TRIALS: [Trial; 3] = [
    Trial {
        name: "all-at-once",
        policy: "all-at-once",
        cancelled: false,
    },
    Trial {
        name: "phased",
        policy: "phased",
        cancelled: false,
    },
    Trial {
        name: "phased-cancelled",
        policy: "phased",
        cancelled: true,
    },
];

pub(super) struct ScanOrder(SqlIntentOwner);

impl Default for ScanOrder {
    fn default() -> Self {
        Self(SqlIntentOwner::for_large_reads())
    }
}

impl Scenario for ScanOrder {
    fn name(&self) -> &'static str {
        "scan/build-before-probe"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("scan.parallelism")
    }

    /// The coordinator serves query details only from an installation with UI
    /// files.
    fn private_installation(&self) -> bool {
        true
    }

    fn launch_config_until(&self, root: &Path, _: Instant) -> Result<ScenarioLaunchConfig> {
        install_minimal(&package_root(root))?;
        Ok(ScenarioLaunchConfig::default())
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::member(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "hold the first splits of the build table and watch where splits go",
            ));
        declaration.owned_inputs.push(definition_input(
            "src/scenarios/sql_execution_controls.rs",
            InputKind::Container,
        ));
        super::web_ui::inputs(&mut declaration);
        declaration
    }

    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let mut specs = Vec::new();
        let mut targets = Vec::new();
        for trial in TRIALS {
            specs.push(StatementSpec {
                sql: QUERY.into(),
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|be| (be, ObservationAction::TaskProtocol.as_str(), None))
                    .collect(),
            });
            let directory = root.join(trial.name);
            fs::create_dir(&directory)?;
            targets.push(ManifestSplitOpenTarget {
                hold: SplitHold::FirstBatch,
                catalog: CATALOG.into(),
                namespace: SCHEMA.into(),
                table: "build".into(),
                barrier_directory: directory.canonicalize()?,
            });
        }
        Ok(Some(self.0.freeze_manifest_split_open(
            specs,
            &targets,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let warehouse = create_warehouse(context, "scan-order")?;
        create_catalog(&mut session, CATALOG, &warehouse)?;
        prepare(&mut session)?;
        let mut probe = None;
        for (index, trial) in TRIALS.into_iter().enumerate() {
            let baseline = resource_baseline(context)?;
            let selected = self.0.take(index)?;
            let result = run(context, trial, selected, &mut probe)
                .with_context(|| format!("scan order trial {}", trial.name));
            let settled = await_resource_convergence(context, &baseline, trial.name);
            with_cleanup(result, settled)?;
        }
        Ok(())
    }
}

fn prepare(session: &mut SqlSession) -> Result<()> {
    session.execute(format!("CREATE SCHEMA {CATALOG}.{SCHEMA}"))?;
    session.execute(format!(
        "CREATE TABLE {CATALOG}.{SCHEMA}.probe (id BIGINT, k BIGINT)"
    ))?;
    session.execute(format!("CREATE TABLE {CATALOG}.{SCHEMA}.build (k BIGINT)"))?;
    let rows = PROBE_ROWS as u64 / FILES;
    for file in 0..FILES {
        let first = file * rows + 1;
        session.execute(format!(
            "INSERT INTO {CATALOG}.{SCHEMA}.probe SELECT n, n FROM TABLE(sequence({first}, {})) t(n)",
            first + rows - 1
        ))?;
        // One key of every probe file.
        session.execute(format!(
            "INSERT INTO {CATALOG}.{SCHEMA}.build VALUES ({first})"
        ))?;
    }
    Ok(())
}

/// A scan in the plan both policies share. Fragments number their nodes alone.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Scan {
    fragment: u64,
    node: u64,
}

/// The probe scan and the stage its Tasks belong to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Probe {
    scan: Scan,
    stage: u64,
    /// Known once a trial has placed the build splits as well.
    build_stage: Option<u64>,
}

fn run(
    context: &mut ScenarioContext,
    trial: Trial,
    selected: SelectedStatement,
    probe: &mut Option<Probe>,
) -> Result<()> {
    let trigger = context
        .scenario_root()
        .join(trial.name)
        .join(SPLIT_OPEN_TRIGGER);
    let token = selected.token.clone();
    fs::write(&trigger, format!("token={token}\n"))?;
    let started = ScanActor::start_with_setup(
        context,
        QUERY.into(),
        Some(selected),
        move |session| {
            for setting in [
                format!("execution_policy = '{}'", trial.policy),
                // The build is the written right side, read in its own stage.
                "join_reordering_strategy = 'NONE'".into(),
                "join_distribution_type = 'BROADCAST'".into(),
                // No filter may hold the probe back.
                "enable_dynamic_filtering = false".into(),
            ] {
                session.execute(format!("SET SESSION {setting}"))?;
            }
            Ok(())
        },
        Ok,
    );
    let actor = match started {
        Ok(actor) => actor,
        Err(error) => {
            return with_cleanup(Err(error), fs::remove_file(&trigger).map_err(Into::into));
        }
    };
    let outcome = observe(context, trial, &actor, &token, &trigger, probe);
    // Nothing may keep waiting for the source when this trial has failed.
    let released = match fs::remove_file(&trigger) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error.into()),
        _ => Ok(()),
    };
    actor.settle(context, with_cleanup(outcome, released))
}

fn observe(
    context: &mut ScenarioContext,
    trial: Trial,
    actor: &ScanActor<StatementResult>,
    token: &str,
    trigger: &Path,
    probe: &mut Option<Probe>,
) -> Result<()> {
    let build = until(context, actor, "hold the build splits", |context| {
        let log = context.handle().fe_log_contents()?;
        records(&log, &[FIRST_SPLIT_BATCH_HELD])
            .iter()
            .find(|line| line["token"] == token)
            .map(|line| {
                Ok(Scan {
                    fragment: num(line, "fragment_id")?,
                    node: num(line, "plan_node_id")?,
                })
            })
            .transpose()
    })?;
    match *probe {
        None => {
            let placed = until(context, actor, "place the probe splits", |context| {
                let placed = placements(context, token)?;
                Ok((placed.len() as u64 == FILES).then_some(placed))
            })?;
            let probes = placed
                .iter()
                .map(|line| {
                    Ok(Probe {
                        scan: scan(line)?,
                        stage: num(line, "stage")?,
                        build_stage: None,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            ensure!(
                probes.iter().all(|probe| *probe == probes[0]) && probes[0].scan != build,
                "expected only splits of the probe: {placed:?}"
            );
            *probe = Some(probes[0]);
            let scan = details(context, probes[0].stage, |scan| scan["source"] == "CLOSED")?.scan;
            ensure!(
                scan["buildWait"]["state"] == "NONE" && scan["waitingFor"] == json!([]),
                "nothing may hold this scan back: {scan}"
            );
        }
        Some(probe) => {
            until(context, actor, "install the probe Tasks", |context| {
                let tasks = prepared(context, token, probe.stage)?;
                Ok((tasks.len() == context.handle().be_count()).then_some(()))
            })?;
            let waits = |scan: &Value| scan["buildWait"]["state"] == "WAITING";
            let shown = details(context, probe.stage, waits)?;
            let build_stage = probe.build_stage.context("missing the build stage")?;
            let build_stage = shown.stage_id(build_stage)?;
            let before = shown.scan;
            let builds = before["waitingFor"].as_array();
            ensure!(
                builds.is_some_and(|builds| matches!(builds.as_slice(), [build]
                    if build["stageId"] == build_stage && build["planNodeId"].is_string()))
                    && before["allSplitsEnumerated"] == false,
                "the details name another reason than {build_stage}: {before}"
            );
            let end = Instant::now() + QUIET;
            while Instant::now() < end {
                let placed = placements(context, token)?;
                ensure!(
                    placed.is_empty(),
                    "splits were placed before the build got any: {placed:?}"
                );
                context.remaining("watch the withheld probe")?;
                thread::sleep(POLL);
            }
            // Nothing happened to the scan, and its open wait still grows.
            let after = details(context, probe.stage, waits)?.scan;
            ensure!(
                after["buildWait"]["duration"] != before["buildWait"]["duration"],
                "the wait does not grow: {before} and {after}"
            );
        }
    }
    if trial.cancelled {
        // The source is still held, so the end cannot depend on it.
        actor.cancel()?;
        let ended = receive(context, actor)?;
        ensure!(
            matches!(&ended, Err(StatementFailure::Trino(error))
                if error.error_name == "USER_CANCELED"),
            "the cancelled statement returned {ended:?}"
        );
        ensure!(
            placements(context, token)?.is_empty(),
            "a cancelled scan got splits"
        );
        return Ok(());
    }
    fs::remove_file(trigger)?;
    let result = receive(context, actor)?.map_err(anyhow::Error::new)?;
    let sum = (0..FILES as i64)
        .map(|file| file * PROBE_ROWS / FILES as i64 + 1)
        .sum::<i64>();
    ensure!(
        matches!(result.rows.as_slice(), [row]
            if matches!(row.as_slice(), [TrinoValue::Integer(count), TrinoValue::Integer(total)]
                if *count == FILES as i64 && *total == sum)),
        "expected {FILES} rows with the sum {sum}: {:?}",
        result.rows
    );
    let order = placements(context, token)?;
    fs::write(
        context
            .scenario_root()
            .join(trial.name)
            .join("placements.json"),
        serde_json::to_vec_pretty(&order)?,
    )?;
    let scans = order.iter().map(scan).collect::<Result<Vec<_>>>()?;
    let known = probe.as_mut().context("missing the probe scan")?;
    if known.build_stage.is_none() {
        let placed = order.iter().zip(&scans).find(|(_, scan)| **scan == build);
        let (line, _) = placed.context("the build got no splits")?;
        known.build_stage = Some(num(line, "stage")?);
    }
    let probe = known.scan;
    let (first, last) = if trial.policy == "phased" {
        (build, probe)
    } else {
        (probe, build)
    };
    let expected = [[first; FILES as usize], [last; FILES as usize]].concat();
    ensure!(
        scans == expected,
        "expected the splits of {first:?} before those of {last:?}: {scans:?}"
    );
    context.action(format!(
        "{}: {first:?} got its {FILES} splits before {last:?}",
        trial.name
    ));
    Ok(())
}

fn scan(placement: &Value) -> Result<Scan> {
    Ok(Scan {
        fragment: num(placement, "fragment")?,
        node: num(placement, "plan_node")?,
    })
}

/// One scan as the details of its query show it.
struct Shown {
    scan: Value,
    query: String,
    stages: NativeStages,
}

impl Shown {
    fn stage_id(&self, native: u64) -> Result<String> {
        Ok(format!("{}.{}", self.query, self.stages.public(native)?))
    }
}

/// What the details of the only running query say about the scan of one stage.
fn details(
    context: &mut ScenarioContext,
    stage: u64,
    done: impl Fn(&Value) -> bool,
) -> Result<Shown> {
    let client = TrinoClient::new(
        context.trino_port(),
        context.sql_user(),
        context.deadline(),
        &context.scenario_root().join("query-details"),
    )?;
    let pages = Browser::plain(context.fe_http_port(), context.deadline())?
        .logged_in(context.sql_user())?;
    loop {
        let queries = pages.expect("/ui/api/query", 200)?.json()?;
        let running = queries
            .as_array()
            .context("the query list")?
            .iter()
            .filter(|query| query["state"] != "FINISHED" && query["state"] != "FAILED")
            .collect::<Vec<_>>();
        ensure!(
            running.len() == 1,
            "expected one running query: {running:?}"
        );
        let id = running[0]["queryId"].as_str().context("a query ID")?;
        let detail = pages.expect(&format!("/ui/api/query/{id}"), 200)?.json()?;
        let mut shown = Shown {
            scan: Value::Null,
            query: id.to_owned(),
            stages: NativeStages::read(context, &client.query_details(id))?,
        };
        let wanted = shown.stage_id(stage)?;
        let found = detail["scans"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|scan| scan["stageId"] == wanted);
        if let Some(scan) = found.filter(|scan| done(scan)) {
            shown.scan = scan.clone();
            return Ok(shown);
        }
        let left = context
            .remaining("read the waits of a scan")
            .with_context(|| format!("last answer: {}", detail["scans"]))?;
        thread::sleep(left.min(POLL));
    }
}

/// The splits of this statement in the order the coordinator placed them.
fn placements(context: &mut ScenarioContext, token: &str) -> Result<Vec<Value>> {
    let log = context.handle().fe_log_contents()?;
    Ok(records(&log, &[TASK_SPLIT_PLACEMENT])
        .into_iter()
        .filter(|line| line["token"] == token)
        .collect())
}

/// The Tasks of one stage that are ready to run on some Worker.
fn prepared(
    context: &mut ScenarioContext,
    token: &str,
    stage: u64,
) -> Result<BTreeSet<(usize, u64)>> {
    let mut tasks = BTreeSet::new();
    for worker in 0..context.handle().be_count() {
        let Some(binding) = context.handle().selected_execution_observation_binding(
            worker,
            ObservationAction::TaskProtocol.as_str(),
            token,
            None,
        )?
        else {
            continue;
        };
        let execution = format!(
            "{}:{}:{}",
            binding.query_id_hi, binding.query_id_lo, binding.attempt_id
        );
        let log = context.handle().be_stdout_contents(worker, usize::MAX)?;
        for line in records(&log, &[TASK_PREPARED_DOP]) {
            if line["execution_id"] == execution && num(&line, "stage")? == stage {
                tasks.insert((worker, num(&line, "task")?));
            }
        }
    }
    Ok(tasks)
}

/// Looks again until the running statement shows the expected fact.
fn until<T>(
    context: &mut ScenarioContext,
    actor: &ScanActor<StatementResult>,
    what: &'static str,
    mut look: impl FnMut(&mut ScenarioContext) -> Result<Option<T>>,
) -> Result<T> {
    loop {
        if let Some(found) = look(context)? {
            return Ok(found);
        }
        ensure!(!actor.is_finished(), "the statement ended first: {what}");
        thread::sleep(context.remaining(what)?.min(POLL));
    }
}

fn receive(
    context: &ScenarioContext,
    actor: &ScanActor<StatementResult>,
) -> Result<std::result::Result<StatementResult, StatementFailure>> {
    actor
        .done
        .recv_timeout(context.remaining("await the statement")?)
        .context("the statement did not end")
}
