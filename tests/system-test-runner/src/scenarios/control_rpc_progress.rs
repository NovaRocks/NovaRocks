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

//! Original SQL, FE process and BE node execution witnesses for control RPC progress.
use super::{
    declarations::DOCKER_ENVIRONMENT,
    query_lifecycle as lifecycle, runtime_filter,
    sql_execution_controls::{ControlRpcAction, SelectedStatement, SqlIntentOwner, StatementSpec},
};
use crate::actors::sql::{self, SqlSession, StatementFailure, StatementResult};
use crate::scenario::{
    Scenario, ScenarioContext, ScenarioDeclaration, ScenarioFeatures, ScenarioFixture,
    ScenarioLaunchConfig, ScenarioObservation,
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleStatementObservation, TestClusterOwner, test_sessions::ClusterTestSessionPlan,
};
use novarocks_observation_markers as markers;
use std::{
    fs,
    path::{Path, PathBuf},
    sync::OnceLock,
    thread,
    time::{Duration, Instant},
};

mod attempt_panic;
const WORKERS: usize = 3;
const SELECT: &str = "SELECT SUM(i) FROM TABLE(sequence(1, 1000)) AS t(i)";
const SIBLING: &str = "SELECT COUNT(v) FROM (SELECT sleep(3) AS v UNION ALL SELECT sleep(3)) t";
const RELEASE: &str = "release-short-dial";
#[derive(Default, Clone, Copy, PartialEq, Eq)]
enum Case {
    #[default]
    Refusal,
    Observation,
    AttemptPanic,
}
#[derive(Default)]
struct Progress {
    intent: SqlIntentOwner,
    case: Case,
    directory: OnceLock<PathBuf>,
}
pub fn scenarios() -> Vec<Box<dyn Scenario>> {
    vec![
        Box::new(Progress::default()),
        Box::new(Progress {
            case: Case::AttemptPanic,
            ..Progress::default()
        }),
        Box::new(Progress {
            case: Case::Observation,
            ..Progress::default()
        }),
    ]
}
impl Scenario for Progress {
    fn name(&self) -> &'static str {
        match self.case {
            Case::AttemptPanic => "control-rpc/attempt-panic",
            Case::Observation => "control-rpc/observation-isolation",
            Case::Refusal => "control-rpc/local-refusal",
        }
    }
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary(if self.case == Case::Observation {
            "rpc.ingress"
        } else {
            "task.lifecycle"
        })
    }
    fn declaration(&self) -> ScenarioDeclaration {
        let mut base = ScenarioDeclaration::container(file!())
            .with_workers(WORKERS)
            .with_observation(ScenarioObservation::Prelaunch(
                "Scope FE control RPC actions and Task observations to their exact SQL statements",
            ));
        if self.case == Case::AttemptPanic {
            attempt_panic::declare(&mut base);
        }
        if self.case == Case::Observation {
            base.with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
                .with_environment(DOCKER_ENVIRONMENT)
        } else {
            base
        }
    }
    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        let mut launch = ScenarioLaunchConfig::default();
        if self.case == Case::Refusal {
            // The refusal must follow actual header acceptance. Refusing a
            // combined first batch locally would leave nothing to abort.
            super::task_creation::constant_capacity::isolate_creation_header(&mut launch)?;
        }
        Ok(launch)
    }
    fn test_session_plan(
        &self,
        _launch: &ScenarioLaunchConfig,
        root: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<ClusterTestSessionPlan>> {
        let root = root.canonicalize()?;
        let barrier = root.join(RELEASE);
        self.directory
            .set(root)
            .map_err(|_| anyhow::anyhow!("duplicate control RPC launch"))?;
        let sql = if self.case == Case::Observation {
            let profile = format!(
                "EXPLAIN ANALYZE {}",
                runtime_filter::control_rpc_filter_query()
            );
            vec![
                runtime_filter::control_rpc_profile_query(),
                profile.clone(),
                profile,
            ]
        } else {
            vec![SELECT.into(), SIBLING.into()]
        };
        let specs = sql
            .into_iter()
            .map(|sql| StatementSpec {
                sql,
                faults: vec![],
                observations: (0..cluster_size)
                    .map(|i| (i, markers::ObservationAction::TaskProtocol.as_str(), None))
                    .collect(),
            })
            .collect();
        Ok(Some(self.intent.freeze_control_rpc(
            specs,
            cluster_size,
            deadline,
            match self.case {
                Case::Observation => ControlRpcAction::HoldDial(&barrier),
                Case::Refusal => ControlRpcAction::RefuseCreate,
                Case::AttemptPanic => ControlRpcAction::AttemptPanic,
            },
        )?))
    }
    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        let original = context.process_ids();
        ensure!(
            original.backends.len() == WORKERS,
            "control RPC requires three live workers"
        );
        let baseline = lifecycle::resource_snapshot(context)?;
        let mut session =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        let outcome = match self.case {
            Case::Observation => self.observe(context, &mut session),
            Case::AttemptPanic => self.attempt_panic(context, &mut session),
            Case::Refusal => self.refuse(context, &mut session),
        };
        let cleanup = lifecycle::await_resource_convergence(context, &baseline);
        combine(outcome, cleanup)?;
        context.recheck_live_process_launch_identities()?;
        ensure!(
            context.process_ids().coordinator == original.coordinator,
            "coordinator changed during control RPC scenario"
        );
        ensure!(
            sql::single_integer(&session.execute(SELECT)?)? == 500500,
            "successor query returned a wrong sum"
        );
        context.action("The original FE served the successor query with sum 500500".to_string());
        context.recheck_live_process_launch_identities()?;
        lifecycle::await_resource_convergence(context, &baseline)?;
        if self.case == Case::AttemptPanic {
            attempt_panic::check_shutdown(context)?;
        }
        Ok(())
    }
}
fn combine<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Err(error), Err(cleanup)) => bail!("{error:#}. Cleanup failed: {cleanup:#}"),
        (Err(e), _) | (_, Err(e)) => Err(e),
        (Ok(value), Ok(())) => Ok(value),
    }
}
type Outcome = std::result::Result<StatementResult, StatementFailure>;
struct Running {
    job: thread::JoinHandle<Outcome>,
    observation: QueryLifecycleStatementObservation,
}
impl Running {
    fn start(
        context: &mut ScenarioContext,
        mut session: SqlSession,
        selected: &SelectedStatement,
    ) -> Result<Self> {
        let pending = session.submit(&selected.sql)?;
        let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
        Ok(Self {
            job: thread::spawn(move || session.run_pending(pending)),
            observation,
        })
    }
    fn finish(self, context: &mut ScenarioContext) -> Result<Outcome> {
        let deadline = context.deadline();
        let outcome = self
            .job
            .join()
            .map_err(|_| anyhow::anyhow!("control RPC query thread panicked"));
        combine(
            outcome,
            context
                .handle()
                .drain_query_lifecycle_statement_binding(&self.observation, deadline),
        )
    }
}
fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    line.split_whitespace()
        .find_map(|part| {
            part.split_once('=')
                .filter(|(name, _)| *name == key)
                .map(|(_, v)| v)
        })
        .with_context(|| format!("missing {key} in {line}"))
}
fn read_fe(
    context: &mut ScenarioContext,
    marker: &str,
    selected: &SelectedStatement,
) -> Result<Vec<String>> {
    Ok(context
        .handle()
        .fe_log_contents()?
        .lines()
        .filter(|line| {
            line.contains(marker) && field(line, "token").ok() == Some(selected.token.as_str())
        })
        .map(str::to_owned)
        .collect())
}
fn wait(context: &ScenarioContext, label: &str) -> Result<()> {
    thread::sleep(context.remaining(label)?.min(Duration::from_millis(10)));
    Ok(())
}
impl Progress {
    fn with_sibling(
        &self,
        context: &mut ScenarioContext,
        session: &mut SqlSession,
        verify: impl FnOnce(&mut ScenarioContext, &SelectedStatement, StatementFailure) -> Result<()>,
    ) -> Result<()> {
        let target = self.intent.take(0)?;
        let sibling = self.intent.take(1)?;
        let counts = (0..WORKERS)
            .map(|i| {
                context
                    .handle()
                    .be_log_count(i, markers::TASK_CREATE_APPLIED)
            })
            .collect::<Result<Vec<_>>>()?;
        let q2 = Running::start(context, session.clone(), &sibling)?;
        let result = (|| {
            lifecycle::await_fresh_task_create(context, &counts)?;
            ensure!(
                !q2.job.is_finished(),
                "sibling query completed before the target"
            );
            let failure = Running::start(context, session.clone(), &target)?
                .finish(context)?
                .err()
                .context("the nominated statement unexpectedly succeeded")?;
            verify(context, &target, failure)
        })();
        let sibling = q2
            .finish(context)
            .and_then(|r| sql::single_integer(&r?))
            .and_then(|rows| {
                ensure!(rows == 2, "concurrent query returned {rows}");
                Ok(())
            });
        combine(result, sibling)?;
        context.action("The concurrent sibling returned its two expected rows".to_string());
        Ok(())
    }
    fn refuse(&self, context: &mut ScenarioContext, session: &mut SqlSession) -> Result<()> {
        self.with_sibling(context, session, |context, target, failure| {
            ensure!(
                matches!(&failure, StatementFailure::Trino(error)
                    if error.message.contains("[query.execution.control]")
                        && error.message.contains("Executor is not ready")),
                "expected original local RPC refusal, got {failure:?}"
            );
            let hits = read_fe(context, markers::CONTROL_RPC_CREATE_REFUSAL, target)?;
            ensure!(hits.len() == 1, "expected one Create refusal, got {hits:?}");
            let execution = field(&hits[0], "execution_id")?;
            let backend = field(&hits[0], "backend")?;
            let operation = field(&hits[0], "operation")?;
            let stage = field(&hits[0], "stage")?;
            let task = field(&hits[0], "task")?;
            loop {
                for index in 0..WORKERS {
                    let log = context.handle().be_log_contents(index)?;
                    let belongs = |line: &str| {
                        field(line, "execution_id").ok() == Some(execution)
                            && field(line, "backend").ok() == Some(backend)
                    };
                    let matching = |marker: &str| {
                        log.lines()
                            .position(|line| line.contains(marker) && belongs(line))
                    };
                    if let (Some(header), Some(abort)) = (
                        matching(markers::NODE_EXECUTION_HEADER_APPLIED),
                        matching(markers::NODE_EXECUTION_ABORT_APPLIED),
                    ) {
                        let applied = log.lines().nth(header).context("missing applied header")?;
                        let aborted = log.lines().nth(abort).context("missing applied Abort")?;
                        ensure!(
                            header < abort
                                && field(applied, "coordinator")? == field(aborted, "coordinator")?,
                            "Abort did not follow the original coordinator's header"
                        );
                        // Sibling Tasks on this BE may already be in flight.
                        for line in log.lines().filter(|line| {
                            line.contains(markers::TASK_CREATE_APPLIED) && belongs(line)
                        }) {
                            ensure!(
                                field(line, "stage")? != stage || field(line, "task")? != task,
                                "BE accepted locally refused Create {operation}"
                            );
                        }
                        let batch = matching(markers::NODE_EXECUTION_FIRST_BATCH)
                            .and_then(|offset| log.lines().nth(offset))
                            .context("missing first batch for the refused Create")?;
                        ensure!(
                            field(batch, "requested_backend")? == backend
                                && field(batch, "tasks")? == "0",
                            "expected a header-only first batch for the original Worker: {batch}"
                        );
                        context.action(format!("BE[{index}] accepted the header and aborted execution {execution} after Create {operation} was refused locally"));
                        return Ok(());
                    }
                }
                wait(context, "matching worker header and Abort")?;
            }
        })
    }
    fn observe(&self, context: &mut ScenarioContext, session: &mut SqlSession) -> Result<()> {
        let _warehouse = runtime_filter::control_rpc_tables(context, session)?;
        let target = self.intent.take(0)?;
        let partitioned = self.intent.take(1)?;
        let broadcast = self.intent.take(2)?;
        let first = Running::start(context, session.clone(), &target)?;
        let paused = (|| loop {
            let log = context.handle().fe_log_contents()?;
            let mut held = None;
            let mut dials = Vec::new();
            for line in log
                .lines()
                .filter(|line| field(line, "token").ok() == Some(&target.token))
            {
                if line.contains(markers::CONTROL_RPC_DIAL_HELD) {
                    held = Some(field(line, "backend")?);
                } else if line.contains(markers::CONTROL_RPC_SHORT_DIAL) && held.is_some() {
                    dials.push(field(line, "backend")?);
                } else if line.contains(markers::CONTROL_RPC_SHORT_READ)
                    && let Some(peer) = held
                    && field(line, "method")? == "statistics"
                {
                    let healthy = field(line, "backend")?;
                    if healthy != peer && dials.contains(&healthy) {
                        ensure!(!first.job.is_finished(), "held query already finished");
                        context.action(format!("BE {healthy} returned statistics while the cold dial to {peer} was held"));
                        return Ok(peer.to_owned());
                    }
                }
            }
            ensure!(
                !first.job.is_finished(),
                "no independent statistics response before held query exit"
            );
            wait(context, "independent FE cold read")?;
        })();
        let release = fs::write(
            self.directory
                .get()
                .context("missing control RPC test root")?
                .join(RELEASE),
            &target.token,
        )
        .map_err(Into::into);
        let completed = first.finish(context).and_then(|r| {
            ensure!(!r?.rows.is_empty(), "missing first profile");
            Ok(())
        });
        let held = combine(paused, combine(release, completed))?;
        let log = context.handle().fe_log_contents()?;
        ensure!(
            log.lines()
                .skip_while(|line| !line.contains(markers::CONTROL_RPC_DIAL_HELD))
                .any(|line| line.contains(markers::CONTROL_RPC_SHORT_READ)
                    && field(line, "token").ok() == Some(&target.token)
                    && field(line, "backend").ok() == Some(&held)
                    && field(line, "method").ok() == Some("statistics")),
            "missing retained statistics from released dial"
        );
        let root = self.directory.get().context("missing test directory")?;
        ensure!(
            fs::read_to_string(root.join(RELEASE).with_extension("resumed"))? == target.token,
            "held dial did not resume on explicit release"
        );

        // A partitioned join may skip the initial wait to avoid a dependency
        // cycle. Keep its statistics check, then exercise nonempty feedback
        // with a direct broadcast source, as in the pruning scenario.
        Self::check_profile(context, session, &partitioned, &["statistics"])?;
        context.action("Received statistics for the partitioned join");
        session.execute("SET SESSION join_distribution_type = 'BROADCAST'")?;
        Self::check_profile(context, session, &broadcast, &["statistics", "filter"])?;
        context.action("Received statistics and filter feedback for the broadcast join");
        Ok(())
    }

    fn check_profile(
        context: &mut ScenarioContext,
        session: &SqlSession,
        profile: &SelectedStatement,
        methods: &[&str],
    ) -> Result<()> {
        let result = Running::start(context, session.clone(), profile)?.finish(context)??;
        ensure!(!result.rows.is_empty(), "missing Runtime Filter profile");
        let reads = read_fe(context, markers::CONTROL_RPC_SHORT_READ, profile)?;
        for &method in methods {
            ensure!(
                reads
                    .iter()
                    .any(|line| field(line, "method").ok() == Some(method)
                        && field(line, "records")
                            .ok()
                            .and_then(|s| s.parse::<usize>().ok())
                            .is_some_and(|n| n > 0)),
                "missing {method} reply: {reads:?}"
            );
        }
        Ok(())
    }
}
