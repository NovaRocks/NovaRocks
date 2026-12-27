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
//! Join the FE decision and wire operation to a fresh BE enqueue/dequeue.
//! The receiver's exchange task_key never identifies the sending queue.

use super::*;
use novarocks_observation_markers::{
    EXCHANGE_SNAPSHOT, EXCHANGE_SOURCE_HANDOFF, TASK_SPLIT_ASSIGNMENT_ACCEPTED as ACCEPTED,
    TASK_SPLIT_QUEUE_DEQUEUE as DEQUEUE, TASK_SPLIT_WINDOW_SEND as SEND,
    TASK_SPLIT_WINDOW_WIRE as WIRE,
};
use serde::Serialize;

fn value<'a>(line: &'a str, key: &str) -> Option<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|part| part.split_once('='))
        .find_map(|(k, v)| (k == key).then_some(v))
}

fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    value(line, key).with_context(|| format!("missing {key} in {line}"))
}

fn same(a: &str, b: &str, keys: &[&str]) -> bool {
    keys.iter()
        .all(|key| value(a, key).is_some_and(|v| value(b, key) == Some(v)))
}

fn handoff(line: &str) -> bool {
    line.contains(EXCHANGE_SNAPSHOT) && value(line, "event") == Some(EXCHANGE_SOURCE_HANDOFF)
}

#[derive(Serialize)]
pub(super) struct Destination {
    pub process: String,
    pub stage: u32,
    pub task: u32,
}

#[derive(Serialize)]
pub(super) struct Trace {
    pub execution: String,
    pub root: Destination,
    pub frontend: Vec<String>,
    pub backends: BTreeMap<String, Vec<String>>,
}

#[derive(Serialize)]
struct Queue {
    dequeue: String,
    accepted: String,
    send: String,
    wire: String,
}

#[derive(Serialize)]
pub(super) struct Delivery {
    pub execution: String,
    queues: Vec<Queue>,
    remote: Option<(usize, String)>,
}

pub(super) fn observe(
    context: &mut ScenarioContext,
    selected: &SelectedStatement,
    observation: &QueryLifecycleStatementObservation,
    cross: bool,
    path: &Path,
) -> Result<Delivery> {
    let root = context
        .handle()
        .await_statement_root_installed(observation, selected.deadline)?
        .root;
    let id = root.query_execution_id();
    let execution = format!(
        "{}:{}:{}",
        id.query_id().high(),
        id.query_id().low(),
        id.attempt_id().get()
    );
    loop {
        let cluster = context.handle();
        let matches = |line: &str| value(line, "execution_id") == Some(execution.as_str());
        let frontend = cluster
            .fe_log_contents()?
            .lines()
            .filter(|line| {
                matches(line)
                    && value(line, "token") == Some(selected.token.as_str())
                    && (line.contains(SEND) || line.contains(WIRE))
            })
            .map(str::to_owned)
            .collect();
        let mut backends = BTreeMap::new();
        let mut bindings = Vec::new();
        for index in 0..cluster.be_count() {
            let process = cluster.worker_process_id(index)?.to_string();
            let lines = cluster
                .be_log_contents(index)?
                .lines()
                .filter(|line| {
                    matches(line)
                        && (line.contains(ACCEPTED) || line.contains(DEQUEUE) || handoff(line))
                })
                .map(str::to_owned)
                .collect::<Vec<_>>();
            for (action, relevant) in [
                (
                    ObservationAction::ReaderMarker,
                    lines
                        .iter()
                        .any(|line| line.contains(ACCEPTED) || line.contains(DEQUEUE)),
                ),
                (
                    ObservationAction::ExchangeSnapshot,
                    lines.iter().any(|line| handoff(line)),
                ),
            ] {
                if relevant {
                    let binding = cluster
                        .selected_execution_observation_binding(
                            index,
                            action.as_str(),
                            &selected.token,
                            None,
                        )?
                        .context("worker witness has no statement binding")?;
                    ensure!(
                        binding.backend_index == index && binding.worker_process_id == process,
                        "foreign Worker in statement binding"
                    );
                    bindings.push(binding);
                }
            }
            backends.insert(process, lines);
        }
        let trace = Trace {
            execution: execution.clone(),
            root: Destination {
                process: root.worker_process_id().to_string(),
                stage: root.stage_id().get(),
                task: root.task_id().get(),
            },
            frontend,
            backends,
        };
        let ready = trace
            .backends
            .values()
            .filter(|lines| {
                lines.iter().any(|l| l.contains(DEQUEUE))
                    && lines.iter().any(|l| l.contains(ACCEPTED))
            })
            .count()
            >= if cross { 2 } else { 1 }
            && (!cross
                || trace.backends.values().flatten().any(|line| {
                    handoff(line) && value(line, "source") != value(line, "destination")
                }));
        if ready {
            save(&path.join("held.json"), json!(trace))?;
            cluster.verify_statement_execution(observation, &bindings, selected.deadline)?;
            return trace.delivery(cross);
        }
        if let Err(error) = poll(
            context,
            "observe M1 assignment and remote Gather before releasing M2",
        ) {
            save(&path.join("held.json"), json!(trace))?;
            return Err(error);
        }
    }
}

const FE_KEY: &[&str] = &[
    "execution_id",
    "backend",
    "stage",
    "task",
    "attempt",
    "plan_node",
];
const BE_KEY: &[&str] = &["execution_id", "task_key", "plan_node"];

pub(super) fn sealed(lines: &[String], dequeue: &str) -> bool {
    lines.iter().any(|line| {
        line.contains(ACCEPTED)
            && same(dequeue, line, BE_KEY)
            && value(line, "logical_seal") == Some("true")
    })
}

impl Trace {
    // The fixture supplies exactly one split per participating Worker. The
    // first two SEND decisions are recorded before the first wire operation
    // leaves that scheduling turn, while the only other manifest is held.
    fn queue(&self, process: &str, lines: &[String], dequeue: &str) -> Result<Queue> {
        ensure!(
            field(dequeue, "backend")? == process
                && field(dequeue, "execution_id")? == self.execution
                && field(dequeue, "closed")? == "false"
                && field(dequeue, "sealed")? == "false"
                && !sealed(lines, dequeue),
            "dequeued on a foreign, closed or sealed queue: {dequeue}"
        );
        let sequence = field(dequeue, "dequeued")?
            .strip_prefix("Some(")
            .and_then(|s| s.strip_suffix(')'))
            .context("missing original dequeue sequence")?;
        let accepted = lines
            .iter()
            .find(|line| {
                line.contains(ACCEPTED)
                    && same(dequeue, line, BE_KEY)
                    && value(line, "duplicate") == Some("0")
                    && value(line, "enqueued") == Some("1")
                    && value(line, "logical_seal") == Some("false")
                    && value(line, "accepted_through") == Some(sequence)
            })
            .context("dequeue has no fresh M1 acceptance")?;
        let wire = self
            .frontend
            .iter()
            .find(|line| {
                line.contains(WIRE)
                    && same(dequeue, line, FE_KEY)
                    && same(accepted, line, &["operation"])
                    && value(line, "first") == Some(sequence)
                    && value(line, "last") == Some(sequence)
                    && value(line, "sealed") == Some("false")
            })
            .context("fresh acceptance lacks its FE operation")?;
        let send = self
            .frontend
            .iter()
            .take_while(|line| !line.contains(WIRE))
            .find(|line| {
                line.contains(SEND)
                    && same(dequeue, line, FE_KEY)
                    && same(wire, line, &["first", "last", "sealed"])
                    && ["selected", "remaining"]
                        .iter()
                        .all(|name| value(line, name) == Some("1"))
                    && ["queued_items", "used_items", "used_weight", "suffix"]
                        .iter()
                        .all(|name| value(line, name) == Some("0"))
                    && value(line, "closed") == Some("false")
            })
            .context("M1 was not placed on idle queues in the initial scheduling turn")?;
        Ok(Queue {
            dequeue: dequeue.into(),
            accepted: accepted.clone(),
            send: send.clone(),
            wire: wire.clone(),
        })
    }

    pub(super) fn delivery(&self, cross: bool) -> Result<Delivery> {
        let mut queues = Vec::new();
        for (process, lines) in &self.backends {
            for dequeue in lines.iter().filter(|line| line.contains(DEQUEUE)) {
                queues.push(self.queue(process, lines, dequeue)?);
            }
        }
        ensure!(
            queues.len() == if cross { 2 } else { 1 },
            "wrong number of M1 split dequeues: {}",
            queues.len()
        );
        let mut remote = None;
        if cross {
            let (a, b) = (&queues[0].dequeue, &queues[1].dequeue);
            ensure!(
                same(a, b, &["stage", "plan_node"]) && field(a, "backend")? != field(b, "backend")?,
                "M1 did not reach independent scan workers"
            );
            let mut edges = BTreeSet::new();
            for (process, lines) in &self.backends {
                for line in lines.iter().filter(|line| handoff(line)) {
                    ensure!(
                        process == &self.root.process
                            && field(line, "execution_id")? == self.execution
                            && field(line, "destination")? == process
                            && field(line, "destination_stage")?.parse::<u32>()? == self.root.stage
                            && field(line, "destination_task")?.parse::<u32>()? == self.root.task
                            && field(line, "rows")?.parse::<u64>()? > 0,
                        "expected a positive handoff to the installed root: {line}"
                    );
                    edges.insert((
                        field(line, "edge")?.parse::<u32>()?,
                        field(line, "source_fragment")?.parse::<u32>()?,
                        field(line, "node_id")?.parse::<i32>()?,
                    ));
                    let sender = queues
                        .iter()
                        .position(|queue| {
                            [
                                ("backend", "source"),
                                ("stage", "source_stage"),
                                ("task", "source_task"),
                            ]
                            .iter()
                            .all(|(left, right)| {
                                value(&queue.dequeue, left)
                                    .is_some_and(|v| value(line, right) == Some(v))
                            })
                        })
                        .context("handoff sender did not dequeue M1 on the same scan")?;
                    if field(line, "source")? != process {
                        remote = Some((sender, line.clone()));
                    }
                }
            }
            ensure!(
                edges.len() == 1 && remote.is_some(),
                "expected a remote, positive handoff on one Gather edge"
            );
        }
        Ok(Delivery {
            execution: self.execution.clone(),
            queues,
            remote,
        })
    }
}

impl Delivery {
    pub(super) fn verify_seal(&self, context: &mut ScenarioContext, path: &Path) -> Result<()> {
        let (sender, _) = self.remote.as_ref().context("no remote queue to seal")?;
        let queue = &self.queues[*sender];
        let cluster = context.handle();
        let process = field(&queue.dequeue, "backend")?;
        for i in 0..cluster.be_count() {
            if cluster.worker_process_id(i)?.to_string() == process {
                let lines = cluster
                    .be_log_contents(i)?
                    .lines()
                    .filter(|line| line.contains(ACCEPTED) && same(&queue.dequeue, line, BE_KEY))
                    .map(str::to_owned)
                    .collect::<Vec<_>>();
                save(&path.join("sender-after-release.json"), json!(lines))?;
                ensure!(
                    sealed(&lines, &queue.dequeue),
                    "original Gather sender queue never sealed"
                );
                return Ok(());
            }
        }
        anyhow::bail!("original Gather sender process disappeared")
    }
}
