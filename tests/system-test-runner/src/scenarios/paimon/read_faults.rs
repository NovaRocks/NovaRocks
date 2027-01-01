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

//! Kill a worker only after its original consumption hold is independently visible.
use super::*;
use novarocks_cluster_harness::{
    LaunchProfile,
    native_fault::{NativeFaultWindow, Requirement},
};
use novarocks_dev_controls::QueryLifecycleFaultKind;
use scan_statement_actor::combine;

const HOLD: &str = QueryLifecycleFaultKind::SplitConsumptionHold.as_str();
const DROP_ACK: &str = QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop.as_str();

#[derive(Default)]
pub(super) struct Faults(PaimonSnapshotAndSchema);

impl Scenario for Faults {
    fn name(&self) -> &'static str {
        "connector/paimon-read-faults"
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("paimon")
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn required_launch_profile(&self) -> Option<LaunchProfile> {
        Some(LaunchProfile::FaultScenario)
    }
    fn declaration(&self) -> crate::scenario::ScenarioDeclaration {
        crate::scenario::ScenarioDeclaration::container(file!())
            .with_workers(crate::scenarios::connector::ACCEPTANCE_WORKERS)
            .with_fixture(ScenarioFixture::PrivatePaimonWithSpark)
            .with_heavy(PREPARED_DATASET)
            .with_environment(&[
                FIXTURE_ENV_FILE_INPUT,
                PAIMON_S3_ACCESS_KEY,
                PAIMON_S3_SECRET_KEY,
            ])
            .with_environment(DOCKER_ENVIRONMENT)
            .with_observation(ScenarioObservation::Prelaunch(
                "one terminal acknowledgement drop and held Paimon split consumption",
            ))
    }
    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        self.0.launch_config(root)
    }
    fn teardown(&self) -> Result<()> {
        self.0.teardown()
    }
    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut replay = reader_spec(
            "SELECT id FROM paimon_snapshot.fixture.split_scale ORDER BY id".into(),
            cluster_size,
        );
        replay.faults = vec![(0, DROP_ACK), (1, HOLD)];
        let mut stopped = reader_spec(
            "SELECT id FROM paimon_snapshot.fixture.append_none ORDER BY id".into(),
            cluster_size,
        );
        stopped.faults = (0..cluster_size).map(|i| (i, HOLD)).collect();
        Ok(Some(self.0.intent.freeze_terminal_split_replay(
            vec![replay, stopped],
            0,
            cluster_size,
            deadline,
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        replay(context, self.0.intent.take(0)?)?;
        let owned = self
            .0
            .fixture
            .lock()
            .expect("fixture lock")
            .clone()
            .context("missing S1")?;
        lost(context, self.0.intent.take(1)?, &owned)
    }
}

fn release(
    context: &mut ScenarioContext,
    token: &str,
    live: &mut Vec<(usize, &'static str)>,
) -> Result<()> {
    let mut cleanup = Ok(());
    for (be, action) in live.drain(..) {
        cleanup = combine(
            cleanup,
            context
                .handle()
                .end_selected_query_lifecycle_fault(be, action, token),
        );
    }
    cleanup
}

fn replay(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<()> {
    let actor = start_query(context, selected.clone())?;
    let mut live = selected.faults.clone();
    let result = (|| {
        let mut window =
            NativeFaultWindow::new(DROP_ACK, &selected.token, [0], Requirement::MatchedReplay);
        loop {
            ensure!(
                !actor.is_finished(),
                "Paimon query ended before matched terminal replay"
            );
            if window.poll(context.handle())?
                && context
                    .handle()
                    .selected_split_hold(1, &selected.token)?
                    .is_some()
            {
                break;
            }
            thread::sleep(
                context
                    .remaining("await Paimon replay")?
                    .min(Duration::from_millis(25)),
            );
        }
        let hits = window.finish(context.handle())?;
        let observation = actor
            .observation
            .as_ref()
            .context("missing replay observation")?;
        context
            .handle()
            .verify_statement_execution(observation, &hits, selected.deadline)?;
        release(context, &selected.token, &mut live)?;
        let rows = actor
            .done
            .recv_timeout(context.remaining("finish replay")?)??;
        ensure!(
            rows.into_iter().eq(0..4096),
            "lost or duplicated Paimon rows on replay"
        );
        Ok(())
    })();
    let cleanup = release(context, &selected.token, &mut live);
    actor.settle(context, combine(result, cleanup))
}

fn lost(
    context: &mut ScenarioContext,
    selected: SelectedStatement,
    fixture: &OwnedFixture,
) -> Result<()> {
    let actor = start_query(context, selected.clone())?;
    let mut live = selected.faults.clone();
    let mut victim = None;
    let result = (|| {
        let be = 'wait: loop {
            ensure!(
                !actor.is_finished(),
                "S1 ended before the selected worker had unread input"
            );
            for &(index, _) in &live {
                if context
                    .handle()
                    .selected_split_hold(index, &selected.token)?
                    .is_some()
                {
                    break 'wait index;
                }
            }
            thread::sleep(
                context
                    .remaining("hold Paimon S1")?
                    .min(Duration::from_millis(25)),
            );
        };
        advance_owned_fixture(fixture, "s2", selected.deadline)?;
        verify_fixture(&fixture.root)?;
        ensure!(
            !actor.is_finished()
                && context
                    .handle()
                    .selected_split_hold(be, &selected.token)?
                    .is_some(),
            "no held S1 input at S2"
        );
        victim = Some(be);
        context.handle().kill_be(be)?;
        live.retain(|(index, _)| *index != be);
        release(context, &selected.token, &mut live)?;
        let failure = actor
            .done
            .recv_timeout(context.remaining("original S1 failure")?)?
            .expect_err("partial S1 success after worker loss");
        ensure!(
            matches!(failure, StatementFailure::Trino(_)),
            "missing server failure for {}",
            actor.client_query_id
        );
        context.action(format!(
            "Paimon S1 {} failed after required BE[{be}] exited: {failure}",
            actor.client_query_id
        ));
        Ok(())
    })();
    let cleanup = release(context, &selected.token, &mut live);
    let result = actor.settle(context, combine(result, cleanup));
    let restored = victim.map_or(Ok(()), |be| {
        context.handle().restart_be_until(be, selected.deadline)
    });
    combine(result, restored)?;
    let rows = connect(context, "fresh Paimon statement after worker recovery")?
        .execute("SELECT id FROM paimon_snapshot.fixture.append_none ORDER BY id")
        .and_then(paimon_integer_rows)?;
    ensure!(rows == [1, 2, 3], "fresh query missed S2");
    Ok(())
}
