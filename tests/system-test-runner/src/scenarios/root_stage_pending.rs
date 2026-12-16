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

//! Exercise the real single-thread Root pool with one pending cleanup callback.

use super::declarations::EXPLICIT_DISTRIBUTED;
use super::independent_root_target::{CoordinatorIdentitySource, IndependentRootObserver};
use super::query_lifecycle::await_token_scoped_marker;
use super::result_delivery_support::await_idle;
use super::sql_execution_controls::{SelectedStatement, SqlIntentOwner, StatementSpec};
use super::trino_protocol::{marker_value, release_selected_faults};
use super::writer_statement_actor::combine;
use crate::actors::sql::{SqlSession, StatementResult, integer_column};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioLaunchConfig,
    ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleStatementObservation, RoleFile, RoleTarget, TestClusterOwner,
    test_sessions::ClusterTestSessionPlan,
};
use novarocks_execution_types::TaskIdentity;
use novarocks_observation_markers::{
    ObservationAction, ROOT_STAGE_ASSIGNED, ROOT_STAGE_COMPLETED, ROOT_STAGE_PENDING,
};
use serde_json::json;
use std::{path::Path, thread, time::Instant};

const WORKERS: usize = 3;
const HOLD: &str = novarocks_dev_controls::QueryLifecycleFaultKind::RootStagePending.as_str();
const ROWS: i64 = 4096;

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![Box::new(RootStagePending::default())]
}

#[derive(Default)]
struct RootStagePending {
    intent: SqlIntentOwner,
}

impl Scenario for RootStagePending {
    fn name(&self) -> &'static str {
        "work-termination/root-stage-pending"
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(WORKERS)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "Original client Roots and the first Root cleanup phase",
            ))
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        launch.config_overlay.set(
            RoleTarget::AllBe,
            RoleFile::Config,
            "task.termination-timeout",
            "1s",
        );
        Ok(launch)
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(
            cluster_size == WORKERS,
            "Root stage scenario requires 1FE+3BE"
        );
        let specs = ["held", "sibling", "reuse"].into_iter().map(|label| StatementSpec {
            sql: format!("SELECT sequential_number AS {label} FROM TABLE(sequence(1, {ROWS})) ORDER BY sequential_number"),
            faults: (0..cluster_size).filter(|_| label == "held").map(|index| (index, HOLD)).collect(),
            observations: (0..cluster_size).map(|index| (index, ObservationAction::TaskProtocol.as_str(), None)).collect(),
        }).collect();
        Ok(Some(self.intent.freeze_root_observation(
            specs,
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        ensure!(
            context.handle().be_count() == WORKERS,
            "Root stage scenario requires 1FE+3BE"
        );
        let epoch = Instant::now();
        let deadline = context.deadline();
        await_idle(context, "root-stage", "before", epoch)?;
        let roles = context.recheck_live_process_launch_identities()?;
        let baseline = context.detached_work("root-stage-before")?;
        let selected = self.intent.take(0)?;
        let original = capture(context)?;
        let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
        let pending = session.submit(&selected.sql)?;
        let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
        let actor = thread::spawn(move || session.run_pending(pending));
        let primary = (|| -> Result<RootSlot> {
            let backend = await_token_scoped_marker(
                context,
                ROOT_STAGE_PENDING,
                std::slice::from_ref(&selected.token),
            )?;
            let held = locate(context, &original, &observation, "held")?;
            ensure!(held.index == backend, "cleanup hold names another BE");
            for index in 0..WORKERS {
                ensure!(
                    context.handle().selected_query_lifecycle_fault_hit(
                        index,
                        HOLD,
                        &selected.token
                    )? == (index == backend),
                    "the selected hold did not hit exactly the original Root"
                );
            }
            held.check_phase(context, &selected.token, false)?;
            context.wait_detached_work(
                "root-stage-held",
                &baseline,
                Some(backend),
                "root_producer",
                1,
                1,
            )?;
            let sibling = run_unheld(context, &self.intent.take(1)?, "sibling")?;
            ensure!(
                sibling.index == backend
                    && sibling.root.worker_process_id() == held.root.worker_process_id()
                    && sibling.slot != held.slot,
                "sibling Root missed the single-thread pool or reused a retained slot"
            );
            held.check_phase(context, &selected.token, false)?;
            context.wait_detached_work(
                "root-stage-sibling-finished",
                &baseline,
                Some(backend),
                "root_producer",
                1,
                1,
            )?;
            context.action(format!("BE[{backend}] delivered all {ROWS} sibling rows on its one Root thread while the original cleanup was pending"));
            Ok(held)
        })();
        let released =
            release_selected_faults(context, &selected.token, selected.faults.iter().copied());
        let joined = actor
            .join()
            .map_err(|_| anyhow::anyhow!("held Root client panicked"))
            .and_then(|result| check_rows(&result?));
        let drained = context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline);
        let held = combine(primary, combine(released, combine(joined, drained)))?;
        await_idle(context, "root-stage", "released", epoch)?;
        context.wait_detached_work(
            "root-stage-released",
            &baseline,
            Some(held.index),
            "root_producer",
            0,
            1,
        )?;
        held.check_phase(context, &selected.token, true)?;
        let reuse = run_unheld(context, &self.intent.take(2)?, "reuse")?;
        ensure!(
            reuse.index == held.index
                && reuse.root.worker_process_id() == held.root.worker_process_id()
                && reuse.slot == held.slot
                && reuse.generation == held.generation + 1,
            "released Root slot did not accept a fresh generation"
        );
        await_idle(context, "root-stage", "reused", epoch)?;
        held.check_phase(context, &selected.token, true)?;
        context.wait_detached_work(
            "root-stage-reused",
            &baseline,
            Some(held.index),
            "root_producer",
            0,
            1,
        )?;
        ensure!(
            context.recheck_live_process_launch_identities()? == roles,
            "Root cleanup replaced a role"
        );
        context.action("the original callback completed once and its physical slot served the next generation with no remaining detached work");
        Ok(())
    }
}

fn capture(context: &mut ScenarioContext) -> Result<IndependentRootObserver> {
    let deadline = context.deadline();
    let coordinator = context
        .handle()
        .original_root_observation_coordinator_identity(deadline)?;
    IndependentRootObserver::capture_baseline_until(
        context,
        coordinator,
        deadline,
        CoordinatorIdentitySource::RootObservation,
    )
}

fn run_unheld(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    label: &str,
) -> Result<RootSlot> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    // Root preference advances once per execution across the live backends.
    // Exercise the intervening placements before taking the next baseline.
    // The observed Task and process still have to prove the original pool.
    for _ in 1..context.handle().be_count() {
        let rows = session.execute(format!(
            "SELECT sequential_number FROM TABLE(sequence(1, {ROWS})) ORDER BY sequential_number"
        ))?;
        check_rows(&rows)?;
    }
    let original = capture(context)?;
    let pending = session.submit(&selected.sql)?;
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let result = (|| {
        check_rows(&session.run_pending(pending)?)?;
        locate(context, &original, &observation, label)
    })();
    combine(
        result,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    )
}

fn check_rows(result: &StatementResult) -> Result<()> {
    ensure!(
        integer_column(result)?.into_iter().eq(1..=ROWS),
        "Root did not deliver all ordered rows for {}",
        result.query_id
    );
    Ok(())
}

struct RootSlot {
    index: usize,
    root: TaskIdentity,
    slot: usize,
    generation: u64,
}

fn matches_root(line: &str, root: TaskIdentity) -> Result<bool> {
    let execution = root.query_execution_id();
    let key = format!(
        "{}:{}:{}",
        execution.query_id().high(),
        execution.query_id().low(),
        execution.attempt_id().get()
    );
    Ok(marker_value(line, "execution_id=")? == key
        && marker_value(line, "backend=")? == root.worker_process_id().to_string()
        && marker_value(line, "stage=")?.parse::<u32>()? == root.stage_id().get()
        && marker_value(line, "task=")?.parse::<u32>()? == root.task_id().get())
}

fn locate(
    context: &mut ScenarioContext,
    original: &IndependentRootObserver,
    observation: &QueryLifecycleStatementObservation,
    label: &str,
) -> Result<RootSlot> {
    let deadline = context.deadline();
    let installed = context
        .handle()
        .await_statement_root_installed(observation, deadline)?;
    let target = original.observe_ready_until(context, deadline)?;
    ensure!(
        target.root == installed.root,
        "original FE and BE disagree on client Root"
    );
    let index = target.root_backend_index;
    let log = context.handle().be_log_contents(index)?;
    let mut assignment = None;
    for line in log
        .lines()
        .filter(|line| line.contains(ROOT_STAGE_ASSIGNED))
    {
        if matches_root(line, target.root)? {
            ensure!(
                assignment.replace(line).is_none(),
                "Root had duplicate slot assignments"
            );
        }
    }
    let line = assignment.context("original Root slot assignment missing")?;
    ensure!(
        marker_value(line, "threads=")? == "1",
        "Root producer was not single-threaded"
    );
    let slot = marker_value(line, "slot=")?.parse()?;
    let generation = marker_value(line, "generation=")?.parse()?;
    let evidence = json!({"source": original.source_evidence(&target)?, "slot":slot, "generation":generation,
        "installed_version":installed.status_version.get(), "threads":1});
    std::fs::write(
        context
            .scenario_root()
            .join(format!("root-stage-{label}.json")),
        serde_json::to_vec_pretty(&evidence)?,
    )?;
    Ok(RootSlot {
        index,
        root: target.root,
        slot,
        generation,
    })
}

impl RootSlot {
    fn check_phase(
        &self,
        context: &mut ScenarioContext,
        token: &str,
        completed: bool,
    ) -> Result<()> {
        let log = context.handle().be_log_contents(self.index)?;
        let mut counts = [0, 0];
        for (i, marker) in [ROOT_STAGE_PENDING, ROOT_STAGE_COMPLETED]
            .into_iter()
            .enumerate()
        {
            for line in log.lines().filter(|line| line.contains(marker)) {
                ensure!(
                    matches_root(line, self.root)?
                        && marker_value(line, "token=")? == token
                        && marker_value(line, "phase=")? == "0"
                        && marker_value(line, "slot=")?.parse::<usize>()? == self.slot
                        && marker_value(line, "generation=")?.parse::<u64>()? == self.generation,
                    "cleanup phase changed its original ticket"
                );
                counts[i] += 1;
            }
        }
        ensure!(
            counts == [1, usize::from(completed)],
            "unexpected original cleanup phase counts {counts:?}"
        );
        Ok(())
    }
}
