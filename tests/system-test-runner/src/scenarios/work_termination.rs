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

use super::{declarations::EXPLICIT_DISTRIBUTED, role_startup::RoleRendezvous};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::{
    TestClusterOwner,
    test_sessions::{ClusterTestSessionPlan, RoleSlot},
};
use novarocks_dev_controls::{
    ROLE_LIFECYCLE_DOMAIN, ROLE_LISTENER_JOIN, ROLE_SHARED_PANIC, session::DomainGrant,
};
use novarocks_observation_markers::{PROCESS_STOP, ROLE_FINAL_TIMEOUT, ROLE_LIFECYCLE_HELD};
use std::{
    path::Path,
    sync::Mutex,
    time::{Duration, Instant},
};

// Each scenario owns one process generation and one socket. Closing the peer
// releases the grant, including on an early return from the scenario.
#[derive(Default)]
pub(super) struct Gate(Mutex<Option<RoleRendezvous>>);
impl Gate {
    pub(super) fn arm(
        &self,
        plan: &ClusterTestSessionPlan,
        point: &'static str,
    ) -> Result<DomainGrant> {
        let token = plan.fresh_domain_secret()?;
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.is_none(), "role gate already armed");
        *slot = Some(RoleRendezvous::bind(&token)?);
        Ok(DomainGrant {
            domain: ROLE_LIFECYCLE_DOMAIN.into(),
            grant_id: point.into(),
            parameters: serde_json::json!({"point":point,"token":token}),
        })
    }
    fn take(&self) -> Result<RoleRendezvous> {
        self.0.lock().unwrap().take().context("missing role gate")
    }
    pub(super) fn plan(
        &self,
        cluster_size: usize,
        deadline: Instant,
        target: RoleSlot,
        point: &'static str,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(cluster_size == 3, "expected 1FE+3BE");
        let mut plan = ClusterTestSessionPlan::new(deadline)?;
        for role in
            std::iter::once(RoleSlot::Coordinator).chain((0..cluster_size).map(RoleSlot::Backend))
        {
            let launch = plan.reserve_launch(role)?;
            if role == target {
                let owner = if role == RoleSlot::Coordinator {
                    "novarocks-coordinator"
                } else {
                    "novarocks-native-adapter"
                };
                let grant = self.arm(&plan, point)?;
                plan.authorize_launch(
                    &launch,
                    vec![grant],
                    vec![
                        ("novarocks-server".into(), "test-controls".into()),
                        (owner.into(), "test-controls".into()),
                    ],
                )?;
            } else {
                plan.authorize_ordinary_launch(&launch)?;
            }
        }
        Ok(Some(plan))
    }

    pub(super) fn wait_for_bounded_stop(
        &self,
        context: &mut ScenarioContext,
        worker: Option<usize>,
        signal: Instant,
        drain: Duration,
        cleanup: Duration,
    ) -> Result<()> {
        let end = context
            .deadline()
            .min(signal + drain + cleanup + Duration::from_secs(3));
        let gate = self.take()?;
        let held = gate.accept(end)?;
        let joined = Instant::now();
        let log = match worker {
            Some(i) => {
                context.handle().wait_be_exit_until(i, end)?;
                context.handle().be_current_log_contents(i)?
            }
            None => {
                context.handle().wait_fe_exit_until(end)?;
                context.handle().fe_log_contents()?
            }
        };
        let elapsed = signal.elapsed();
        drop(held);
        ensure!(
            log.contains(&format!(
                "{ROLE_LIFECYCLE_HELD} point={ROLE_LISTENER_JOIN} pid="
            )) && log.contains(&format!("{ROLE_FINAL_TIMEOUT} status=0")),
            "missing held listener and successful final timeout diagnostics"
        );
        ensure!(elapsed >= cleanup, "premature final exit at {elapsed:?}");
        context.action(format!("worker={worker:?} held original listener before join at {:?}, final deadline status=0 after {elapsed:?}",joined.duration_since(signal)));
        Ok(())
    }
}

pub(super) fn listener_join(mut declaration: ScenarioDeclaration) -> ScenarioDeclaration {
    declaration
        .owned_inputs
        .push(crate::scenario::definition_input(
            file!(),
            novarocks_test_functional_catalog::InputKind::Container,
        ));
    declaration.with_observation(ScenarioObservation::Prelaunch(
        "authorized listener join blocked until the original final deadline",
    ))
}

pub(super) fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(SharedPanic {
            worker: None,
            gate: Gate::default(),
        }),
        Box::new(SharedPanic {
            worker: Some(0),
            gate: Gate::default(),
        }),
    ]
}

struct SharedPanic {
    worker: Option<usize>,
    gate: Gate,
}
impl Scenario for SharedPanic {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "role.health",
            secondary: &["query.recovery"],
        }
    }
    fn name(&self) -> &'static str {
        if self.worker.is_some() {
            "work-termination/worker-control-panic"
        } else {
            "work-termination/fe-root-panic"
        }
    }
    fn is_explicit_stage(&self) -> bool {
        true
    }
    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_fixture(ScenarioFixture::None)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "original shared supervisor or poller panic, signal and process diagnostic",
            ))
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        _root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        self.gate.plan(
            cluster_size,
            deadline,
            self.worker.map_or(RoleSlot::Coordinator, RoleSlot::Backend),
            ROLE_SHARED_PANIC,
        )
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let gate = self.gate.take()?;
        let deadline = context.deadline();
        let held = gate.accept(deadline)?;
        let launches = context.handle().recheck_live_process_launch_identities()?;
        let launch = &launches[self.worker.map_or(0, |i| i + 1)];
        let component = if self.worker.is_some() {
            "control_poller"
        } else {
            "logical_execution_supervisor"
        };
        context.detached_work("before shared failure")?;
        context.action(format!(
            "armed {component} on pid={} start={}",
            launch.pid, launch.process_start_token
        ));
        drop(held);
        let exit = context
            .handle()
            .observe_original_exit(self.worker, deadline)?;
        let log = match self.worker {
            None => context.handle().fe_log_contents()?,
            Some(i) => context.handle().be_current_log_contents(i)?,
        };
        let diagnostic =
            format!("{PROCESS_STOP} category=shared_corruption component={component} detail=");
        let matched = log.lines().find(|line| line.contains(&diagnostic));
        std::fs::write(
            context.scenario_root().join("original-exit.txt"),
            format!("{exit:?}\n{matched:?}\n"),
        )?;
        ensure!(
            exit.pid == launch.pid
                && exit.signal == Some(libc::SIGABRT)
                && exit.cleanup_complete
                && !exit.owner_lost
                && !exit.lifetime_expired
                && exit.errors.is_empty(),
            "expected SIGABRT before teardown, got {exit:?}"
        );
        ensure!(
            matched.is_some()
                && log.contains(&format!(
                    "{ROLE_LIFECYCLE_HELD} point={ROLE_SHARED_PANIC} pid={}",
                    exit.pid
                )),
            "missing original {component} panic evidence"
        );
        context.action(format!(
            "{component} shared_corruption observed SIGABRT on original pid={}",
            exit.pid
        ));
        Ok(())
    }
}
