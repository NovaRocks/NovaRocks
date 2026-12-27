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

//! Reconcile versioned observations without using engine counter arithmetic.

use crate::scenario::{ScenarioContext, ScenarioDeclaration};
use anyhow::{Context, Result, ensure};
use novarocks_cluster_harness::TestClusterOwner;
use novarocks_observation_markers as markers;
use std::collections::{BTreeMap, BTreeSet};

pub(super) fn declare(mut declaration: ScenarioDeclaration) -> ScenarioDeclaration {
    declaration
        .owned_inputs
        .push(crate::scenario::definition_input(
            file!(),
            novarocks_test_functional_catalog::InputKind::Container,
        ));
    declaration
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, serde::Serialize)]
struct Task<'a> {
    execution: &'a str,
    backend: &'a str,
    stage: u32,
    task: u32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
struct Sample {
    nanos: Option<u64>,
    input: Option<u64>,
    written: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default)]
struct Latest {
    nanos: Option<u64>,
    input: Option<u64>,
    written: Option<u64>,
    stopped: bool,
    terminal_cpu: Option<u64>,
}

impl Latest {
    fn accept(&mut self, source: &str, sample: Sample) -> Result<()> {
        if self.stopped {
            return Ok(());
        }
        for (last, value) in [
            (&mut self.nanos, sample.nanos),
            (&mut self.input, sample.input),
        ] {
            if let Some(value) = value {
                ensure!(
                    last.is_none_or(|old| old <= value),
                    "regressing {source} counter: {last:?} to {value}"
                );
                *last = Some(value);
            }
        }
        self.written = sample.written.or(self.written);
        if source == "terminal" {
            self.terminal_cpu = sample.nanos;
        }
        self.stopped = source == "stop";
        Ok(())
    }
}

fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|s| s.split_once('='))
        .find_map(|(k, v)| (k == key).then_some(v))
        .with_context(|| format!("missing {key} in counter evidence"))
}

fn sample(line: &str) -> Result<(Task<'_>, &str, u64, Sample)> {
    let counter = |key| -> Result<Option<u64>> {
        let text = field(line, key)?;
        if text == "None" {
            return Ok(None);
        }
        Ok(Some(
            text.strip_prefix("Some(")
                .and_then(|s| s.strip_suffix(')'))
                .context("malformed optional counter")?
                .parse()?,
        ))
    };
    Ok((
        Task {
            execution: field(line, "execution_id")?,
            backend: field(line, "backend")?,
            stage: field(line, "stage")?.parse()?,
            task: field(line, "task")?.parse()?,
        },
        field(line, "source")?,
        field(line, "version")?.parse()?,
        Sample {
            nanos: counter("cpu_ns")?,
            input: counter("input_bytes")?,
            written: counter("written_bytes")?,
        },
    ))
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
pub(super) struct Total {
    pub cpu_ms: u64,
    pub bytes: u64,
}

impl Total {
    fn from_line(line: &str) -> Result<Self> {
        Ok(Self {
            cpu_ms: field(line, "cpu_ms")?.parse()?,
            bytes: field(line, "total_bytes")?.parse()?,
        })
    }
    pub(super) fn covers(self, earlier: Self) -> bool {
        self.cpu_ms >= earlier.cpu_ms && self.bytes >= earlier.bytes
    }
    fn sum(tasks: &BTreeMap<Task<'_>, Latest>) -> Self {
        let sum = |value: fn(&Latest) -> Option<u64>| {
            tasks
                .values()
                .filter_map(value)
                .map(u128::from)
                .sum::<u128>()
                .min(u128::from(u64::MAX))
        };
        Self {
            cpu_ms: ((sum(|row| row.nanos) + 500_000) / 1_000_000) as u64,
            bytes: sum(|row| row.input) as u64,
        }
    }
}

pub(super) fn running(context: &mut ScenarioContext, token: &str) -> Result<bool> {
    for line in context
        .handle()
        .fe_log_contents()?
        .lines()
        .filter(|line| line.contains(markers::TASK_USAGE_ACCEPTED))
    {
        if field(line, "token")? != token || field(line, "source")? != "running" {
            continue;
        }
        let (_, _, _, sample) = sample(line)?;
        if sample.nanos.is_some_and(|n| n > 0) && sample.input.is_some_and(|b| b > 0) {
            return Ok(true);
        }
    }
    Ok(false)
}

#[derive(Debug)]
pub(super) enum Check<'a> {
    Scan,
    Canceled,
    Insert,
    Update,
    Refresh,
    Held {
        execution: &'a str,
        backend: &'a str,
        delivered: &'a BTreeSet<(u32, u32)>,
        after_gather: bool,
    },
    Complete,
}

pub(super) struct Summary {
    pub statement: (u64, u64),
    pub execution: String,
    pub workers: BTreeSet<String>,
    pub before_return: Total,
    pub settled: Total,
}

pub(super) fn verify(context: &mut ScenarioContext, token: &str, check: Check<'_>) -> Result<()> {
    reconcile(context, token, check).map(drop)
}

pub(super) fn reconcile(
    context: &mut ScenarioContext,
    token: &str,
    check: Check<'_>,
) -> Result<Summary> {
    let fe = context.handle().fe_log_contents()?;
    let logs = (0..context.handle().be_count())
        .map(|i| context.handle().be_log_contents(i))
        .collect::<Result<Vec<_>>>()?;
    let mut emitted = BTreeMap::new();
    for line in logs
        .iter()
        .flat_map(|log| log.lines())
        .filter(|line| line.contains(markers::TASK_USAGE_SAMPLED))
    {
        let (task, source, version, values) = sample(line)?;
        let old = emitted.insert((task, source, version), values);
        ensure!(
            old.is_none_or(|old| old == values),
            "BE changed {task:?} {source} version {version}"
        );
    }
    let mut tasks = BTreeMap::<Task<'_>, Latest>::new();
    let mut observations = Vec::new();
    let mut generation = None;
    let mut returned = None;
    let mut terminal_at_return = BTreeSet::new();
    let mut current = Total::default();
    let mut selected = BTreeSet::new();
    let mut batches = BTreeSet::new();
    let mut previous = None;
    let mut boundaries = Vec::new();
    for line in fe.lines().filter(|line| {
        line.contains(markers::TASK_USAGE_ACCEPTED)
            || line.contains(markers::STATEMENT_USAGE_RETURNED)
    }) {
        if field(line, "token")? != token {
            continue;
        }
        let identity = (
            field(line, "session_key")?,
            field(line, "statement_generation")?,
        );
        ensure!(
            *generation.get_or_insert(identity) == identity,
            "mixed statement generations"
        );
        let direct = Total::from_line(line)?;
        if line.contains(markers::STATEMENT_USAGE_RETURNED) {
            observations.push(serde_json::json!({"source": "return", "total": direct}));
            ensure!(returned.replace(direct).is_none(), "repeated permit return");
            terminal_at_return.extend(
                tasks
                    .iter()
                    .filter_map(|(task, row)| row.terminal_cpu.map(|_| *task)),
            );
            continue;
        }
        let (task, source, version, values) = sample(line)?;
        let exact = field(line, "selected")? == "true";
        let batch = field(line, "batch")?.parse::<u64>()?;
        observations.push(serde_json::json!({
            "task":task, "source":source, "version":version, "values":values,
            "selected":exact, "batch":batch, "total":direct,
        }));
        if exact {
            selected.insert(task.execution);
            ensure!(
                emitted.get(&(task, source, version)) == Some(&values),
                "missing or different BE sample for {task:?} {source} version {version}: {values:?}"
            );
        }
        // One status publication may change several Tasks. Its direct
        // read includes all rows, so compare only at the batch boundary.
        let group = (source != "stop").then_some((task.execution, batch));
        if let Some(group) = group {
            batches.insert(group);
        }
        if !tasks.is_empty() && (group.is_none() || previous != group) {
            boundaries.push((current, Total::sum(&tasks)));
        }
        previous = group;
        tasks.entry(task).or_default().accept(source, values)?;
        current = direct;
    }
    // Preserve every accepted row and the matching execution's original
    // samples, including versions coalesced before delivery. Omit grant tokens.
    let (session, generation) = generation.context("no usage observations")?;
    let phase = if matches!(check, Check::Held { .. }) {
        "held"
    } else {
        "settled"
    };
    let path = context.scenario_root().join(format!(
        "usage-{}-{}-{phase}.json",
        session.parse::<u64>()?,
        generation.parse::<u64>()?
    ));
    let backend = emitted
        .iter()
        .filter(|((task, _, _), _)| selected.contains(task.execution))
        .map(|((task, source, version), values)| {
            serde_json::json!({
                "task":task, "source":source, "version":version, "values":values,
            })
        })
        .collect::<Vec<_>>();
    std::fs::write(
        path,
        serde_json::to_vec_pretty(&serde_json::json!({
            "session":session, "generation":generation, "coordinator":observations, "backend":backend,
        }))?,
    )?;
    let released = returned.context("missing actual permit return")?;
    ensure!(
        selected.len() == 1 && !tasks.is_empty(),
        "missing exact selected execution: {selected:?}"
    );
    let expected = Total::sum(&tasks);
    ensure!(
        current == expected
            && expected.covers(released)
            && boundaries.iter().all(|(direct, sum)| {
                if matches!(check, Check::Refresh) {
                    // Independent execution writers can commit before the
                    // other writer logs. Only the settled sum is exact.
                    expected.covers(*direct)
                } else {
                    direct == sum
                }
            }),
        "{check:?} totals disagree: latest={current:?}, recomputed={expected:?}, return={released:?}, tasks={tasks:?}"
    );
    let positive = |n: Option<u64>| n.is_some_and(|n| n > 0);
    ensure!(
        tasks.values().any(|row| positive(row.nanos)),
        "no measured CPU: {tasks:?}"
    );
    match check {
        Check::Scan => {
            let scans = tasks
                .iter()
                .filter(|(_, row)| positive(row.input))
                .map(|(task, _)| task.backend)
                .collect::<BTreeSet<_>>();
            let stages = tasks.keys().map(|task| task.stage).collect::<BTreeSet<_>>();
            ensure!(
                scans.len() > 1 && stages.len() > 1,
                "missing distributed scan or stage: {tasks:?}"
            );
        }
        Check::Canceled => ensure!(
            released.bytes > 0,
            "cancellation lost physical input: {tasks:?}"
        ),
        Check::Insert | Check::Update => {
            ensure!(
                tasks.values().any(|row| positive(row.written)),
                "no physical output: {tasks:?}"
            );
            if matches!(check, Check::Insert) {
                ensure!(
                    expected.bytes == 0 && tasks.values().all(|row| row.input == Some(0)),
                    "VALUES input missing or nonzero: {tasks:?}"
                );
            } else {
                ensure!(
                    expected.bytes > 0,
                    "UPDATE lost its physical input: {tasks:?}"
                );
            }
        }
        Check::Refresh => {
            let contributing = tasks
                .iter()
                .filter(|(_, row)| positive(row.nanos))
                .map(|(task, _)| task.execution)
                .collect::<BTreeSet<_>>();
            ensure!(
                contributing.len() >= 2 && selected.is_subset(&contributing),
                "missing auxiliary or output work: {tasks:?}"
            );
        }
        Check::Held {
            execution,
            backend,
            delivered,
            after_gather,
        } => {
            let missing: Vec<_> = tasks
                .iter()
                .filter(|(task, _)| {
                    task.execution == execution
                        && task.backend == backend
                        && !delivered.contains(&(task.stage, task.task))
                })
                .collect();
            ensure!(
                missing.len() == 1 && !missing[0].1.stopped,
                "missing or unexpected held stop: {tasks:?}"
            );
            let held = missing[0].0;
            ensure!(
                emitted.iter().any(|((task, source, _), sample)| {
                    task == held && *source == "terminal" && sample.nanos.is_some()
                }),
                "held Task has no BE terminal CPU: {held:?}"
            );
            if after_gather {
                ensure!(
                    terminal_at_return.contains(held) && released == expected,
                    "Held terminal or permit disagrees behind the stop barrier: {released:?} vs {expected:?}, {tasks:?}"
                );
            }
        }
        Check::Complete => ensure!(
            tasks.values().all(|row| row.stopped),
            "missing delivered stop: {tasks:?}"
        ),
    }
    context.action(format!(
        "{check:?} matched {} Tasks, {} status batches, permit={released:?}, latest={expected:?}",
        tasks.len(),
        batches.len()
    ));
    let execution = selected.first().context("missing selected execution")?;
    Ok(Summary {
        statement: (session.parse()?, generation.parse()?),
        execution: (*execution).to_owned(),
        workers: tasks
            .keys()
            .filter(|task| task.execution == *execution)
            .map(|task| task.backend.to_owned())
            .collect(),
        before_return: released,
        settled: expected,
    })
}
