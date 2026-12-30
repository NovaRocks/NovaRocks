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

//! A scan survives a Data outage on its original Worker and attempt.
use super::*;
use crate::scenario::ScenarioFixture;
use crate::scenarios::connector::{create_catalog, create_warehouse};
use crate::scenarios::declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST};
use crate::scenarios::paimon::scan_statement_actor::combine;
use novarocks_observation_markers::{
    NODE_EXECUTION_SUBSCRIPTION, ObservationAction, TASK_CREATE_APPLIED, TASK_PREPARED_CLIENT_ROOT,
    TASK_SPLIT_ASSIGNMENT_ACCEPTED,
};

const QUERY: &str = "SELECT count(*) FROM outage.db.files WHERE sleep(delay_s)";
const OUTAGE: Duration = Duration::from_secs(10);
const FILES: usize = 3;

#[derive(Default)]
pub(super) struct DataOutage {
    intent: SqlIntentOwner,
}

impl Scenario for DataOutage {
    fn features(&self) -> ScenarioFeatures {
        ScenarioFeatures::primary("task.lifecycle")
    }

    fn declaration(&self) -> ScenarioDeclaration {
        ScenarioDeclaration::member(file!())
            .with_workers(REQUIRED_BACKENDS)
            .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
            .with_environment(DOCKER_ENVIRONMENT)
            .with_heavy(PRIVATE_REST)
            .with_observation(ScenarioObservation::Prelaunch(
                "Bind the original scan, Root, accepted splits and subscription generations",
            ))
    }

    fn name(&self) -> &'static str {
        "task-status/data-outage-recovers"
    }

    fn launch_config(&self, _: &Path) -> Result<ScenarioLaunchConfig> {
        Ok(ScenarioLaunchConfig {
            fault_proxies: CrossProcessRpcFaultProxyConfig {
                backend_retained_byte_limits: (0..REQUIRED_BACKENDS)
                    .map(|i| (i, 64 * 1024))
                    .collect(),
            },
            ..Default::default()
        })
    }

    fn test_session_plan(
        &self,
        _: &ScenarioLaunchConfig,
        _: &Path,
        cluster_size: usize,
        deadline: Instant,
    ) -> Result<Option<novarocks_cluster_harness::test_sessions::ClusterTestSessionPlan>> {
        let mut statement = observed_statement(QUERY);
        statement
            .observations
            .extend((0..cluster_size).map(|i| (i, ObservationAction::ReaderMarker.as_str(), None)));
        Ok(Some(self.intent.freeze_subscription_liveness(
            vec![statement],
            cluster_size,
            deadline,
        )?))
    }

    fn run(&self, context: &mut ScenarioContext) -> Result<()> {
        require_three_backends(context)?;
        let warehouse = create_warehouse(context, "data-outage")?;
        let mut setup =
            SqlSession::new(context.sql_user(), context.trino_port(), context.deadline())?;
        create_catalog(&mut setup, "outage", &warehouse)?;
        setup.execute("CREATE SCHEMA outage.db")?;
        setup.execute("SET SESSION outage.collect_extended_statistics_on_write = false")?;
        setup.execute("CREATE TABLE outage.db.files (delay_s BIGINT)")?;
        let result = (|| {
            // Each write creates a separate one-row file. No outstanding
            // Split or incoming Exchange should depend on the cut Data port.
            for _ in 0..FILES {
                setup.execute("INSERT INTO outage.db.files VALUES ROW(16)")?;
            }
            exercise(context, self.intent.take(0)?)
        })();
        combine(
            result,
            setup
                .execute("DROP TABLE outage.db.files")
                .map(|_| ())
                .map_err(Into::into),
        )
    }
}

pub(super) fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    line.split_whitespace()
        .filter_map(|part| part.split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value))
}

fn generation(log: &str, execution: &str) -> Option<u64> {
    log.lines()
        .filter(|line| {
            line.contains(NODE_EXECUTION_SUBSCRIPTION)
                && field(line, "execution_id") == Some(execution)
                && field(line, "event") == Some("caught_up")
        })
        .filter_map(|line| field(line, "generation")?.parse().ok())
        .max()
}

struct Target {
    index: usize,
    execution: String,
    generation: u64,
}

/// The execution a statement's Tasks reported, once one of them did.
pub(super) fn selected_execution(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<Option<String>> {
    for index in 0..REQUIRED_BACKENDS {
        if let Some(binding) = context.handle().selected_execution_observation_binding(
            index,
            ObservationAction::TaskProtocol.as_str(),
            &selected.token,
            None,
        )? {
            let id = binding.execution()?;
            return Ok(Some(format!(
                "{}:{}:{}",
                id.query_id().high(),
                id.query_id().low(),
                id.attempt_id().get()
            )));
        }
    }
    Ok(None)
}

fn find_target(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
) -> Result<Option<Target>> {
    let Some(execution) = selected_execution(context, selected)? else {
        return Ok(None);
    };
    let roots =
        task_evidence::backends_with_marker(context, TASK_PREPARED_CLIENT_ROOT, &execution)?;
    let Some(&root) = roots.first() else {
        return Ok(None);
    };
    let participants =
        task_evidence::backends_with_marker(context, TASK_CREATE_APPLIED, &execution)?;
    let mut total = 0;
    let mut target = None;
    for index in participants {
        let log = context.handle().be_log_contents(index)?;
        let mut assigned = 0;
        for line in log.lines().filter(|line| {
            line.contains(TASK_SPLIT_ASSIGNMENT_ACCEPTED)
                && field(line, "execution_id") == Some(&execution)
        }) {
            assigned += field(line, "enqueued")
                .context("missing enqueued split count")?
                .parse::<usize>()?;
        }
        total += assigned;
        if index != root
            && assigned > 0
            && let Some(first) = generation(&log, &execution)
        {
            target = Some(Target {
                index,
                execution: execution.clone(),
                generation: first,
            });
        }
    }
    if total < FILES {
        return Ok(None);
    }
    ensure!(
        total == FILES && roots.len() == 1,
        "unexpected read placement: roots={roots:?} splits={total}"
    );
    if let Some(ref target) = target {
        if single_attempt::participant(context, selected, target.index)?.is_none() {
            return Ok(None);
        }
        context.action(format!("attempt {execution} Root BE[{root}], {total} accepted splits, scan BE[{}] caught up at generation {}",target.index,target.generation));
    }
    Ok(target)
}

fn exercise(context: &mut ScenarioContext, selected: SelectedStatement) -> Result<()> {
    let deadline = context.deadline();
    let before = context.process_ids().backends.clone();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    let pending = session.submit(QUERY)?;
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, QUERY)?;
    let result = thread::scope(|scope| -> Result<()> {
        let reader = scope.spawn(move || session.run_pending(pending));
        let outage = (|| -> Result<Target> {
            let target = loop {
                ensure!(
                    !reader.is_finished(),
                    "scan ended before observing all accepted splits and the original stream"
                );
                if let Some(target) = find_target(context, &selected)? {
                    break target;
                }
                thread::sleep(
                    RESOURCE_POLL_INTERVAL.min(context.remaining("await scan placement")?),
                );
            };
            let proxy = context.handle().rpc_data_fault_proxy(target.index)?;
            let start = proxy.rejected_connections();
            ensure!(context.remaining("inject Data outage")? > OUTAGE);
            proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Drop);
            let cut = Instant::now();
            thread::sleep(OUTAGE);
            proxy.set_mode(ProxyDirection::ClientToUpstream, ProxyMode::Forward);
            let rejected = proxy.rejected_connections() - start;
            context.action(format!(
                "restored BE[{}] Data after {:?}, rejected {rejected} new connections",
                target.index,
                cut.elapsed()
            ));
            ensure!(
                rejected > 0,
                "no reconnect reached the dropped Data listener"
            );
            Ok(target)
        })();
        let cleanup = if outage.is_err() && !reader.is_finished() {
            cancel.delete(deadline).map_err(anyhow::Error::from)
        } else {
            Ok(())
        };
        let result = reader
            .join()
            .map_err(|_| anyhow::anyhow!("scan reader panicked"))?
            .map_err(anyhow::Error::from);
        let target = match combine(outage, cleanup) {
            Ok(target) => target,
            Err(error) => return combine(Err(error), result.map(|_| ())),
        };
        let answer = result?;
        ensure!(
            answer.rows == [vec![TrinoValue::Integer(FILES as i64)]],
            "wrong count after outage: {answer:?}"
        );
        let terminal = context
            .handle()
            .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
        ensure!(
            terminal.attempt_id == 1 && terminal.execution_id.as_ref() == Some(&target.execution),
            "scan changed attempt: {terminal:?}"
        );
        ensure!(
            context.process_ids().backends == before,
            "worker process changed during the outage"
        );
        let later = loop {
            let log = context.handle().be_log_contents(target.index)?;
            if let Some(later) = generation(&log, &target.execution)
                && later > target.generation
            {
                break later;
            }
            thread::sleep(
                RESOURCE_POLL_INTERVAL.min(context.remaining("await recovered stream evidence")?),
            );
        };
        context.action(format!("count={FILES} attempt=1 unchanged BE pids={before:?}, BE[{}] subscription generation {} -> {later}",target.index,target.generation));
        Ok(())
    });
    let drain = context
        .handle()
        .drain_query_lifecycle_statement_binding(&observation, deadline);
    combine(result, drain)
}
