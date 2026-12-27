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
                    "novarocks-worker-server"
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
        #[cfg(unix)]
        Box::new(SlowCleanupShutdown::default()),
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
                "original shared supervisor or Worker control panic, signal and process diagnostic",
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
            "worker_control"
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

#[cfg(unix)]
#[derive(Default)]
struct SlowCleanupShutdown {
    intent: super::direct_execution_controls::DirectIntentOwner,
}

#[cfg(unix)]
impl Scenario for SlowCleanupShutdown {
    fn name(&self) -> &'static str {
        "work-termination/worker-shutdown-pending-cleanup"
    }

    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures {
            primary: "worker.membership",
            secondary: &["task.lifecycle", "query.timeout"],
        }
    }

    fn is_explicit_stage(&self) -> bool {
        true
    }

    fn declaration(&self) -> ScenarioDeclaration {
        let mut declaration = ScenarioDeclaration::container(file!())
            .with_workers(3)
            .with_heavy(EXPLICIT_DISTRIBUTED)
            .with_observation(ScenarioObservation::Prelaunch(
                "hold a failed prepared kernel through SIGTERM and observe the original Worker exit",
            ));
        declaration
            .owned_inputs
            .push(crate::scenario::definition_input(
                super::execution_failure_prepared::PREPARED_INPUT,
                novarocks_test_functional_catalog::InputKind::Container,
            ));
        declaration
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        ensure!(cluster_size == 3, "Worker shutdown requires 1FE+3BE");
        Ok(Some(self.intent.freeze(
            super::execution_failure_prepared::ACTION,
            1,
            &[(0, 0, Some(1))],
            false,
            cluster_size,
            deadline,
        )?))
    }

    fn launch_config(&self, root: &Path) -> Result<ScenarioLaunchConfig> {
        use novarocks_cluster_harness::{RoleFile, RoleTarget};
        let mut launch = ScenarioLaunchConfig::default();
        let overlay = &mut launch.config_overlay;
        // The failure starts the termination clock before we can send SIGTERM.
        // Its covered status needs a first bookmark (250..999 ms) and a
        // metrics read. Allow those observations and the signal to precede
        // detachment. The exit gate stays held for the full interval.
        overlay.set(
            RoleTarget::Be(0),
            RoleFile::Config,
            "task.termination-timeout",
            "3s",
        );
        overlay.set(
            RoleTarget::Be(0),
            RoleFile::Config,
            "log.path",
            root.join("worker-shutdown/novarocks.INFO")
                .to_string_lossy()
                .as_ref(),
        );
        overlay.set(RoleTarget::Be(0), RoleFile::Log, "", "INFO");
        Ok(launch)
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        use super::task_creation::RawBackendSession;
        use novarocks_observation_markers::{
            DETACHED_WORK, DETACHED_WORK_EXITED, PREPARED_FAILURE_EXIT_RELEASED,
            ROLE_TERMINATION_OBSERVED, WORKER_RPC_LISTENERS_CLOSED,
        };
        let deadline = context.deadline();
        let intent = self.intent.get()?;
        ensure!(
            context.handle().be_count() == 3 && deadline == intent.deadline,
            "Worker shutdown lost the original 1FE+3BE session"
        );
        let pid = context.recheck_live_process_launch_identities()?[1].pid;
        let query = &intent.queries[0];
        let session =
            RawBackendSession::establish_declared(context, 0, query.query_id, query.coordinator)?;
        intent.verify_worker(0, session.backend)?;
        let token = intent.token(0)?;
        let gate = super::execution_failure_prepared::hold_for_shutdown(context, &session, token)?;
        let id = novarocks_execution_types::QueryId::new(query.query_id.hi, query.query_id.lo);
        context.action(format!("BE {} pid={pid} retained prepared Task 1 for {id} in Failing without final counters at SIGTERM", session.backend));
        context.handle().begin_be_drain(0)?;

        // The role revokes its test grants when the local wait ends. Keep the
        // peer alive until the monitor records the original process exit.
        let exit = context.handle().observe_original_exit(Some(0), deadline)?;
        drop(gate);
        std::fs::write(
            context.scenario_root().join("original-exit.txt"),
            format!("{exit:?}\n"),
        )?;
        // Role launches monitor the original child. This launch has no
        // additional process-group deadline or group-exit observation.
        ensure!(
            exit.pid == pid
                && exit.status_raw == 0
                && exit.signal.is_none()
                && exit.cleanup_complete
                && !exit.owner_lost
                && !exit.lifetime_expired
                && exit.errors.is_empty(),
            "Worker did not exit cleanly after SIGTERM: {exit:?}"
        );
        let stderr = context.handle().be_stderr_contents(0, usize::MAX)?;
        let released = format!(
            "{PREPARED_FAILURE_EXIT_RELEASED} backend={} execution_id={}:{}:1 stage=1 task=1 token={token} reason=owner-ended",
            session.backend, session.query_id.hi, session.query_id.lo
        );
        ensure!(
            stderr
                .lines()
                .filter(|line| line.trim_end() == released)
                .count()
                == 1
                && !stderr.contains(ROLE_FINAL_TIMEOUT)
                && !stderr.contains(PROCESS_STOP),
            "the original grant did not end cleanly before process exit"
        );

        // Only the application log orders these events. The independent
        // monitor proves that this same process subsequently exited.
        let log = std::fs::read_to_string(
            context
                .scenario_root()
                .join("worker-shutdown/novarocks.INFO"),
        )?;
        let unique = |marker: &str| -> Result<usize> {
            let mut matches = log.match_indices(marker);
            let (at, _) = matches
                .next()
                .with_context(|| format!("missing {marker}"))?;
            ensure!(matches.next().is_none(), "duplicate {marker}");
            Ok(at)
        };
        let signal = unique(ROLE_TERMINATION_OBSERVED)?;
        let detached = unique(&format!(
            "{DETACHED_WORK} query_id={id} kind=task reason=deadline "
        ))?;
        let closed = unique(&format!("{WORKER_RPC_LISTENERS_CLOSED} pid={pid}"))?;
        let exited = unique(&format!(
            "{DETACHED_WORK_EXITED} query_id={id} kind=task outcome=physical_exit"
        ))?;
        ensure!(
            signal < detached && detached < closed && detached < exited,
            "unexpected shutdown order: signal={signal}, detach={detached}, listeners={closed}, task exit={exited}"
        );
        context.action(format!(
            "Worker {pid} detached Task 1 at its deadline before both RPC listeners closed. The Task physically exited and the monitor confirmed a clean original process exit"
        ));
        Ok(())
    }
}
