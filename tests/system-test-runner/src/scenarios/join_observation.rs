// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Cross-check frozen join edges against positive receiver handoffs in
//! the original execution. Use the participating workers to check release.
use super::{
    connector::connector_launch_config,
    declarations::{DOCKER_ENVIRONMENT, PRIVATE_REST},
    exchange_flow::{ExplainedPlan, ExplainedReceiver},
    sql_execution_controls::SelectedStatement,
    writer_statement_actor::combine,
};
use crate::{
    actors::sql::{SqlSession, StatementResult},
    scenario::{ScenarioContext, ScenarioDeclaration, ScenarioFixture},
};
use anyhow::{Context, Result, bail, ensure};
use novarocks_cluster_harness::{
    QueryLifecycleStructuredSnapshot, RoleFile, RoleTarget, TestClusterOwner,
};
use novarocks_execution_types::QueryId;
use novarocks_observation_markers::{
    EXCHANGE_SNAPSHOT, EXCHANGE_SOURCE_HANDOFF, QUERY_MEMORY_RELEASED, ROOT_OUTPUT_COMPLETED,
    TASK_CREATE_APPLIED, WRITER_DIAGNOSTIC,
};
use serde::Serialize;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

pub(super) const WITNESS_BACKENDS: usize = 3;

pub(super) fn declaration(member: &str) -> ScenarioDeclaration {
    let mut declaration = ScenarioDeclaration::member(member);
    declaration
        .owned_inputs
        .extend(ScenarioDeclaration::container(file!()).owned_inputs);
    declaration
        .owned_inputs
        .extend(ExplainedPlan::declaration().owned_inputs);
    declaration
        .with_workers(WITNESS_BACKENDS)
        .with_fixture(ScenarioFixture::PrivateLocalWarehouseRest)
        .with_environment(DOCKER_ENVIRONMENT)
        .with_heavy(PRIVATE_REST)
}

pub(super) fn launch_config(scenario_root: &Path) -> Result<crate::scenario::ScenarioLaunchConfig> {
    let mut config = connector_launch_config();
    configure_work_logs(&mut config, scenario_root)?;
    Ok(config)
}

pub(super) fn configure_work_logs(
    config: &mut crate::scenario::ScenarioLaunchConfig,
    scenario_root: &Path,
) -> Result<()> {
    for index in 0..WITNESS_BACKENDS {
        let log_dir = work_log_dir(scenario_root, index);
        std::fs::create_dir_all(&log_dir)?;
        let path = log_dir.canonicalize()?.join("novarocks.log");
        config.config_overlay.set(
            RoleTarget::Be(index),
            RoleFile::Config,
            "log.path",
            path.to_string_lossy().into_owned(),
        );
        config
            .config_overlay
            .set(RoleTarget::Be(index), RoleFile::Log, "", "INFO");
        config.config_overlay.set(
            RoleTarget::Be(index),
            RoleFile::Log,
            "novarocks::query_memory",
            "DEBUG",
        );
    }
    Ok(())
}

pub(super) fn observed_query(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    settings: &[String],
) -> Result<(StatementResult, QueryLifecycleStructuredSnapshot)> {
    let deadline = context.deadline();
    let mut session = SqlSession::new(context.sql_user(), context.trino_port(), deadline)?;
    for setting in settings {
        session.execute(setting)?;
    }
    let pending = session.submit(&selected.sql)?;
    let original_query = pending.query_id.clone();
    let cancel = pending.cancel_handle();
    let (pending, observation) = selected.arm_pending(context, pending, &selected.sql)?;
    let primary = match session.run_pending(pending) {
        Ok(result) => (|| {
            ensure!(
                result.query_id == original_query,
                "terminal page changed the original query"
            );
            let terminal = context
                .handle()
                .await_query_lifecycle_statement_observation(&observation, true, deadline)?;
            ensure!(
                terminal.worker_node_executions_converged && terminal.failure_fact.is_none(),
                "original physical attempt did not converge successfully: {terminal:?}"
            );
            Ok((result, terminal))
        })(),
        Err(error) => combine(
            Err(error.into()),
            cancel.delete(deadline).map_err(Into::into),
        ),
    };
    combine(
        primary,
        context
            .handle()
            .drain_query_lifecycle_statement_binding(&observation, deadline),
    )
}

pub(super) struct BackendLog {
    process: String,
    managed: String,
    work: String,
}

fn work_log_dir(root: &Path, index: usize) -> PathBuf {
    root.join("work-logs").join(format!("be-{index}"))
}

pub(super) fn backend_logs(context: &mut ScenarioContext) -> Result<Vec<BackendLog>> {
    let root = context.scenario_root().to_path_buf();
    let cluster = context.handle();
    (0..cluster.be_count())
        .map(|index| {
            // Exact test grants write Task and exchange observations to the
            // role's managed output. Work retirement uses the role's original
            // tracing writer in its private log directory.
            let work_path = work_log_dir(&root, index).join("novarocks.log");
            let work = fs::read_to_string(&work_path)
                .with_context(|| format!("read original BE Work at {}", work_path.display()))?;
            Ok(BackendLog {
                process: cluster.worker_process_id(index)?.to_string(),
                managed: cluster.be_log_contents(index)?,
                work,
            })
        })
        .collect()
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub(super) struct Task {
    pub(super) backend: String,
    pub(super) stage: u64,
    pub(super) id: u64,
}

impl Task {
    fn read(line: &str, role: &str, stage: &str, id: &str) -> Result<Self> {
        Ok(Self {
            backend: field(line, role)?.into(),
            stage: number(line, stage)?,
            id: number(line, id)?,
        })
    }

    fn display(&self, query_id: &str) -> String {
        format!(
            "{query_id}/stage-{}/task-{}@{}",
            self.stage, self.id, self.backend
        )
    }
}

#[derive(Debug, Serialize)]
pub(super) struct Handoff {
    pub(super) source: Task,
    pub(super) destination: Task,
    edge: u32,
    source_fragment: u32,
    receiver_node: i32,
    driver: u64,
    binding_task_key: String,
    sender_ordinal: u64,
    rows: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct Work {
    backend: String,
    pub(super) query_generation: u64,
    accounted_bytes: u64,
    peak_bytes: u64,
    limit_bytes: u64,
}

/// The exact ClientRows Task and query_generation observed when the Root published End.
#[derive(Debug, Serialize)]
struct RootWork {
    task: Task,
    query_generation: u64,
    limit_bytes: u64,
    queued_bytes: u64,
    accounted_bytes: u64,
    end_sequence: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct RootDelivery {
    task: Task,
    query_generation: u64,
    committed_at_scope_retirement: u64,
}

pub(super) fn observe_root_delivery_backing(
    context: &mut ScenarioContext,
    observed: &Observed,
) -> Result<Vec<RootDelivery>> {
    ensure!(
        !observed.client_roots.is_empty(),
        "completed Trino result omitted its original ClientRows Work completion"
    );
    let mut delivery = Vec::new();
    for root in &observed.client_roots {
        let work = observed.require_work(&root.task.backend)?;
        let cluster = context.handle();
        let mut worker_present = false;
        for index in 0..cluster.be_count() {
            if cluster.worker_process_id(index)?.to_string() == root.task.backend {
                worker_present = true;
                break;
            }
        }
        ensure!(
            worker_present,
            "actual ClientRows worker disappeared before delivery settlement"
        );
        delivery.push(RootDelivery {
            task: root.task.clone(),
            query_generation: root.query_generation,
            committed_at_scope_retirement: work.accounted_bytes,
        });
    }
    Ok(delivery)
}

#[derive(Debug, Serialize)]
pub(super) struct MarkKey {
    pub(super) task: Task,
    pub(super) rows: u64,
    pub(super) query_generation: u64,
}

#[derive(Debug, Serialize)]
pub(super) struct Observed {
    pub(super) execution_id: String,
    pub(super) tasks: BTreeSet<Task>,
    client_roots: Vec<RootWork>,
    handoffs: Vec<Handoff>,
    work: Vec<Work>,
    pub(super) mark_keys: Vec<MarkKey>,
}

impl Observed {
    pub(super) fn from_logs(
        logs: &[BackendLog],
        terminal: &QueryLifecycleStructuredSnapshot,
    ) -> Result<Self> {
        let query = QueryId::new(
            terminal.process_namespace as i64,
            terminal.local_sequence as i64,
        );
        let execution = format!("{}:{}:{}", query.high(), query.low(), terminal.attempt_id);
        let query_id = query.to_string();
        let attempt_id = terminal.attempt_id.to_string();
        let mut observed = Self {
            execution_id: execution.clone(),
            tasks: BTreeSet::new(),
            client_roots: vec![],
            handoffs: vec![],
            work: vec![],
            mark_keys: vec![],
        };

        for BackendLog {
            process,
            managed,
            work,
        } in logs
        {
            for line in managed
                .lines()
                .filter(|line| value(line, "execution_id") == Some(&execution))
            {
                if line.contains(TASK_CREATE_APPLIED) {
                    let task = Task::read(line, "backend", "stage", "task")?;
                    ensure!(
                        task.backend == *process && observed.tasks.insert(task),
                        "original Task creation did not identify one unique live BE and Task: {line}"
                    );
                } else if line.contains(ROOT_OUTPUT_COMPLETED) {
                    let task = Task::read(line, "backend", "stage", "task")?;
                    let end_sequence = number(line, "end_sequence")?;
                    ensure!(
                        task.backend == *process && number(line, "produced")? == end_sequence,
                        "client result owner did not end the original Task stream: {line}"
                    );
                    observed.client_roots.push(RootWork {
                        task,
                        end_sequence,
                        query_generation: number(line, "query_generation")?,
                        limit_bytes: number(line, "limit")?,
                        queued_bytes: number(line, "queued")?,
                        accounted_bytes: number(line, "accounted")?,
                    });
                } else if line.contains(EXCHANGE_SNAPSHOT)
                    && value(line, "event") == Some(EXCHANGE_SOURCE_HANDOFF)
                {
                    let source = Task::read(line, "source", "source_stage", "source_task")?;
                    let destination =
                        Task::read(line, "destination", "destination_stage", "destination_task")?;
                    let rows = number(line, "rows")?;
                    ensure!(
                        destination.backend == *process && rows > 0,
                        "exchange witness did not carry positive data at its original destination: {line}"
                    );
                    observed.handoffs.push(Handoff {
                        source,
                        destination,
                        rows,
                        edge: field(line, "edge")?.parse()?,
                        source_fragment: field(line, "source_fragment")?.parse()?,
                        receiver_node: field(line, "node_id")?.parse()?,
                        driver: number(line, "driver_id")?,
                        binding_task_key: field(line, "task_key")?.into(),
                        sender_ordinal: number(line, "sender_ordinal")?,
                    });
                }
            }
            // The managed stderr may mirror this tracing record. Only the
            // original Work file supplies the single retirement receipt.
            for line in work.lines().filter(|line| {
                line.contains(QUERY_MEMORY_RELEASED)
                    && value(line, "query") == Some(&query_id)
                    && value(line, "attempt") == Some(&attempt_id)
            }) {
                ensure!(
                    field(line, "backend")? == process,
                    "Work retirement did not identify its actual original backend"
                );
                observed.work.push(Work {
                    backend: process.clone(),
                    query_generation: number(line, "query_generation")?,
                    accounted_bytes: number(line, "accounted_bytes")?,
                    peak_bytes: number(line, "peak_bytes")?,
                    limit_bytes: number(line, "limit_bytes")?,
                });
            }
        }

        for BackendLog {
            process, managed, ..
        } in logs
        {
            for line in managed.lines().filter(|line| {
                line.contains(WRITER_DIAGNOSTIC)
                    && value(line, "event") == Some("join_build_keys_retained")
                    && value(line, "attempt") == Some(&attempt_id)
                    && value(line, "task").is_some_and(|task| task.starts_with(&query_id))
            }) {
                let task = observed
                    .tasks
                    .iter()
                    .find(|task| {
                        task.backend == *process
                            && value(line, "task") == Some(task.display(&query_id).as_str())
                    })
                    .context("retained mark key did not identify its exact original Task")?;
                observed.mark_keys.push(MarkKey {
                    task: task.clone(),
                    rows: number(line, "retained_rows")?,
                    query_generation: number(line, "query_generation")?,
                });
            }
        }

        ensure!(
            !observed.tasks.is_empty(),
            "no Task creation belongs to determined execution {execution}"
        );
        for root in &observed.client_roots {
            ensure!(
                observed.tasks.contains(&root.task),
                "ClientRows Work lost its original same-attempt Task: {root:?}"
            );
        }
        for handoff in &observed.handoffs {
            ensure!(
                observed.tasks.contains(&handoff.source)
                    && observed.tasks.contains(&handoff.destination),
                "positive exchange handoff lost the same-attempt source or destination Task: {handoff:?}"
            );
        }
        Ok(observed)
    }

    pub(super) fn edge(&self, edge: &ExplainedReceiver) -> impl Iterator<Item = &Handoff> {
        // An edge ID names one edge of the whole plan. Logs number fragments
        // differently from EXPLAIN.
        let edge = (edge.edge, edge.node);
        self.handoffs
            .iter()
            .filter(move |handoff| (handoff.edge, handoff.receiver_node) == edge)
    }

    /// Both inputs contain a single known key for this observation.
    pub(super) fn require_colocated(
        &self,
        probe: &ExplainedReceiver,
        build: &ExplainedReceiver,
        destination: &Task,
    ) -> Result<()> {
        ensure!(
            self.edge(probe)
                .chain(self.edge(build))
                .all(|handoff| &handoff.destination == destination),
            "the same correlation key reached multiple join Tasks"
        );
        Ok(())
    }

    pub(super) fn join(
        &self,
        probe: &ExplainedReceiver,
        build: &ExplainedReceiver,
    ) -> Result<(&Handoff, Option<&Handoff>)> {
        for left in self.edge(probe) {
            if let Some(right) = self.edge(build).find(|right| {
                left.destination == right.destination && left.source.backend != right.source.backend
            }) {
                return Ok((left, Some(right)));
            }
        }
        bail!(
            "equivalent values from distinct probe/build BEs never handed off to the same actual join Task"
        )
    }

    pub(super) fn group(&self, edge: &ExplainedReceiver) -> Result<(&Handoff, Option<&Handoff>)> {
        for left in self.edge(edge) {
            if let Some(right) = self.edge(edge).find(|right| {
                left.destination == right.destination && left.source.backend != right.source.backend
            }) {
                return Ok((left, Some(right)));
            }
        }
        bail!(
            "two local partials from distinct BEs never handed off to the same actual final-group Task"
        )
    }

    pub(super) fn broadcast(
        &self,
        build: &ExplainedReceiver,
        result: &ExplainedReceiver,
        mark: bool,
    ) -> Result<(&Handoff, Option<&Handoff>)> {
        for input in self.edge(build) {
            if input.source.backend != input.destination.backend
                && (!mark || input.rows == 2)
                && let Some(output) = self
                    .edge(result)
                    .find(|out| out.source == input.destination)
            {
                // Both LEFT OUTER and LeftMark emit a row only after a probe.
                // Match the computed result stream to the exact original
                // Task that received the remote build's DATA.
                return Ok((input, Some(output)));
            }
        }
        bail!(
            "remote nonempty broadcast build never reached an actual Task that produced probe rows"
        )
    }

    pub(super) fn actual_count(&self, stage: u64) -> usize {
        self.tasks.iter().filter(|task| task.stage == stage).count()
    }

    pub(super) fn require_work(&self, backend: &str) -> Result<&Work> {
        let mut work = self.work.iter().filter(|work| work.backend == backend);
        let original = work
            .next()
            .with_context(|| format!("original participating {backend} omitted Work retirement"))?;
        ensure!(
            work.next().is_none()
                && original.query_generation > 0
                && (1..=original.limit_bytes).contains(&original.peak_bytes)
                && original.accounted_bytes <= original.peak_bytes,
            "original Work failed to demonstrate live charging and its balance at retirement: {original:?}"
        );
        // Scope retirement fences active work. Memory keeps the charge for
        // actual backing until its final owner releases it.
        for root in self
            .client_roots
            .iter()
            .filter(|root| root.task.backend == backend)
        {
            ensure!(
                root.query_generation == original.query_generation
                    && root.limit_bytes == original.limit_bytes
                    && root.queued_bytes <= root.accounted_bytes
                    && root.accounted_bytes <= original.peak_bytes,
                "ClientRows completion and Work retirement disagree: {root:?}, {original:?}"
            );
        }
        Ok(original)
    }
}

fn value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace().find_map(|token| {
        let (name, value) = token.split_once('=')?;
        (name == key).then_some(value.trim_matches('"'))
    })
}

fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    value(line, key).with_context(|| format!("observation omitted {key}: {line}"))
}

fn number(line: &str, key: &str) -> Result<u64> {
    field(line, key)?
        .parse()
        .with_context(|| format!("invalid observation field {key}: {line}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn join_positive_receiver_requires_actual_attempt_and_both_tasks() {
        let terminal = QueryLifecycleStructuredSnapshot {
            execution_id: None,
            process_namespace: u64::MAX,
            local_sequence: 9,
            attempt_id: 2,
            failure_fact: None,
            failure_detail: None,
            failure_site: None,
            worker_node_executions_converged: true,
            runtime_filter: novarocks_cluster_harness::RuntimeFilterTerminalRollup::Unavailable {
                reason: novarocks_cluster_harness::RuntimeFilterTerminalRollupUnavailable::TerminalOutcomesIncomplete,
            },
        };
        let retirement = format!(
            "{QUERY_MEMORY_RELEASED} query={} attempt=2 backend=b query_generation=56 accounted_bytes=1504 peak_bytes=1922396 limit_bytes=3913788948",
            QueryId::new(-1, 9)
        );
        let source = BackendLog {
            process: "a".into(),
            managed: format!("{TASK_CREATE_APPLIED} execution_id=-1:9:2 stage=6 task=3 backend=a"),
            work: String::new(),
        };
        let destination = BackendLog {
            process: "b".into(),
            managed: format!(
                "{TASK_CREATE_APPLIED} execution_id=-1:9:2 stage=9 task=4 backend=b\n\
            {EXCHANGE_SNAPSHOT} event=source_data_handoff execution_id=-1:9:1 edge=11 source_fragment=2 source=a source_stage=6 source_task=3 destination=b destination_stage=9 destination_task=4 node_id=2 driver_id=1 task_key=b-4 sender_ordinal=0 rows=999\n\
            {EXCHANGE_SNAPSHOT} event=source_data_handoff execution_id=-1:9:2 edge=11 source_fragment=2 source=a source_stage=6 source_task=3 destination=b destination_stage=9 destination_task=4 node_id=2 driver_id=1 task_key=b-4 sender_ordinal=0 rows=2\n{retirement}"
            ),
            work: retirement.clone(),
        };
        let mut logs = [source, destination];
        let actual = Observed::from_logs(&logs, &terminal).unwrap();
        assert_eq!(actual.work.len(), 1);
        assert_eq!(actual.require_work("b").unwrap().query_generation, 56);
        assert_eq!(actual.handoffs.len(), 1);
        assert_eq!(actual.handoffs[0].rows, 2);
        assert_eq!(actual.actual_count(9), 1);
        let mut expected = ExplainedReceiver {
            destination_fragment: 1,
            node: 2,
            edge: 11,
            source_fragment: 2,
        };
        assert_eq!(actual.edge(&expected).count(), 1);
        expected.edge = 12;
        assert_eq!(actual.edge(&expected).count(), 0);

        logs[1].work.push_str(&format!("\n{retirement}"));
        let repeated = Observed::from_logs(&logs, &terminal).unwrap();
        assert_eq!(repeated.work.len(), 2);
        assert!(repeated.require_work("b").is_err());

        let destination = BackendLog {
            process: "b".into(),
            managed: format!(
                "{TASK_CREATE_APPLIED} execution_id=-1:9:2 stage=9 task=4 backend=b\n\
            {EXCHANGE_SNAPSHOT} event=source_data_handoff execution_id=-1:9:2 edge=11 source_fragment=2 source=a source_stage=6 source_task=3 destination=b destination_stage=9 destination_task=4 node_id=2 driver_id=1 task_key=b-4 sender_ordinal=0 rows=2"
            ),
            work: String::new(),
        };
        assert!(Observed::from_logs(&[destination], &terminal).is_err());
    }

    #[test]
    fn join_retained_work_keeps_bounds_and_exact_client_root() {
        let task = Task {
            backend: "client-root".into(),
            stage: 1,
            id: 2,
        };
        let mut observed = Observed {
            execution_id: "1:9:2".into(),
            tasks: BTreeSet::from([task.clone()]),
            client_roots: vec![],
            handoffs: vec![],
            work: vec![Work {
                backend: task.backend.clone(),
                query_generation: 3,
                accounted_bytes: 3668,
                peak_bytes: 450_000,
                limit_bytes: 100_000_000,
            }],
            mark_keys: vec![],
        };
        assert_eq!(
            observed
                .require_work(&task.backend)
                .unwrap()
                .accounted_bytes,
            3668
        );
        observed.work[0].accounted_bytes = 450_001;
        assert!(observed.require_work(&task.backend).is_err());
        observed.work[0].accounted_bytes = 3668;
        observed.work[0].peak_bytes = 0;
        assert!(observed.require_work(&task.backend).is_err());
        observed.work[0].peak_bytes = 450_000;
        observed.client_roots.push(RootWork {
            task: task.clone(),
            query_generation: 3,
            limit_bytes: 100_000_000,
            queued_bytes: 200,
            accounted_bytes: 22_000,
            end_sequence: 4,
        });
        assert_eq!(
            observed
                .require_work(&task.backend)
                .unwrap()
                .accounted_bytes,
            3668
        );
        observed.client_roots[0].query_generation = 4;
        assert!(observed.require_work(&task.backend).is_err());
    }
}
