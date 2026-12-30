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
use novarocks_cluster_harness::{
    QueryLifecycleStatementObservation, StatementUsageSummary, TestClusterOwner,
};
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
    network: Option<u64>,
    rows: Option<u64>,
    total: Option<u64>,
    queued: Option<u64>,
    started: Option<u64>,
    blocked: Option<u64>,
    completed: Option<u64>,
    memory_waiting: Option<bool>,
    memory: Option<u64>,
    page: [Option<u64>; PAGE.len()],
}

/// Work that only a statement's own page shows, under its marker keys.
const PAGE: [&str; 9] = [
    "scheduled_ns",
    "read_ns",
    "input_rows",
    "network_rows",
    "processed_bytes",
    "output_rows",
    "output_bytes",
    "written_rows",
    "logical_written_bytes",
];

#[derive(Clone, Copy, Debug, Default, PartialEq)]
struct Latest {
    nanos: Option<u64>,
    input: Option<u64>,
    written: Option<u64>,
    network: Option<u64>,
    rows: Option<u64>,
    total: Option<u64>,
    completed: Option<u64>,
    memory: Option<u64>,
    page: [Option<u64>; PAGE.len()],
    /// The last reading's queued, started and blocked drivers.
    drivers: [Option<u64>; 3],
    memory_waiting: bool,
    ended: bool,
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
            (&mut self.network, sample.network),
            (&mut self.rows, sample.rows),
        ]
        .into_iter()
        .chain(self.page.iter_mut().zip(sample.page))
        {
            if let Some(value) = value {
                ensure!(
                    last.is_none_or(|old| old <= value),
                    "regressing {source} counter: {last:?} to {value}"
                );
                *last = Some(value);
            }
        }
        self.written = sample.written.or(self.written);
        self.total = sample.total.or(self.total);
        self.completed = sample.completed.or(self.completed);
        self.memory = sample.memory.or(self.memory);
        self.drivers = [sample.queued, sample.started, sample.blocked];
        self.memory_waiting = sample.memory_waiting == Some(true);
        self.ended |= source != "running";
        if source == "terminal" {
            self.terminal_cpu = sample.nanos;
        }
        self.stopped = source == "stop";
        Ok(())
    }
}

/// The accepted samples of a log that is still being written. A marker reaches
/// it in pieces, so its unterminated last line is not a sample yet.
fn accepted(log: &str) -> impl Iterator<Item = &str> {
    log.split_inclusive('\n')
        .filter(|line| line.ends_with('\n') && line.contains(markers::TASK_USAGE_ACCEPTED))
}

fn field<'a>(line: &'a str, key: &str) -> Result<&'a str> {
    line.split_ascii_whitespace()
        .filter_map(|s| s.split_once('='))
        .find_map(|(k, v)| (k == key).then_some(v))
        .with_context(|| format!("missing {key} in counter evidence"))
}

fn sample(line: &str) -> Result<(Task<'_>, &str, u64, Sample)> {
    let reported = |key| -> Result<Option<&str>> {
        let text = field(line, key)?;
        if text == "None" {
            return Ok(None);
        }
        text.strip_prefix("Some(")
            .and_then(|s| s.strip_suffix(')'))
            .context("malformed optional counter")
            .map(Some)
    };
    let counter = |key| -> Result<Option<u64>> { Ok(reported(key)?.map(str::parse).transpose()?) };
    let mut page = [None; PAGE.len()];
    for (value, key) in page.iter_mut().zip(PAGE) {
        *value = counter(key)?;
    }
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
            network: counter("network_bytes")?,
            rows: counter("processed_rows")?,
            total: counter("total_drivers")?,
            queued: counter("queued_drivers")?,
            started: counter("running_drivers")?,
            blocked: counter("blocked_drivers")?,
            completed: counter("completed_drivers")?,
            memory_waiting: reported("memory_waiting")?.map(str::parse).transpose()?,
            memory: counter("user_memory")?,
            page,
        },
    ))
}

/// Totals by marker key, for each execution and stage.
pub(super) type StageWork = BTreeMap<(String, u32), BTreeMap<&'static str, u64>>;

/// What the accepted samples say of each stage of one statement. The keys are
/// those of the markers, and a stage holds only what its Tasks reported.
pub(super) fn stage_work(log: &str, token: &str) -> Result<StageWork> {
    let mut tasks = BTreeMap::<Task<'_>, Latest>::new();
    for line in accepted(log) {
        if field(line, "token")? == token {
            let (task, source, _, values) = sample(line)?;
            tasks.entry(task).or_default().accept(source, values)?;
        }
    }
    let mut stages = BTreeMap::new();
    for (task, row) in tasks {
        let stage: &mut BTreeMap<_, _> = stages
            .entry((task.execution.to_owned(), task.stage))
            .or_default();
        let shared = [
            ("cpu_ns", row.nanos),
            ("input_bytes", row.input),
            ("written_bytes", row.written),
            ("network_bytes", row.network),
            ("processed_rows", row.rows),
        ];
        for (key, value) in shared.into_iter().chain(PAGE.into_iter().zip(row.page)) {
            if let Some(value) = value {
                *stage.entry(key).or_default() += value;
            }
        }
    }
    Ok(stages)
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

/// What the accepted samples say of the whole statement.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, serde::Serialize)]
struct Expected {
    nanos: u64,
    input: u64,
    network: u64,
    rows: u64,
    memory: u64,
    total: u64,
    completed: u64,
    queued: u64,
    runnable: u64,
    blocked: u64,
    unfinished: u64,
    fully_blocked: u64,
    memory_waiting: bool,
}

impl Expected {
    fn of(log: &str, token: &str) -> Result<Self> {
        let mut tasks = BTreeMap::<Task<'_>, Latest>::new();
        for line in accepted(log) {
            if field(line, "token")? == token {
                let (task, source, _, values) = sample(line)?;
                tasks.entry(task).or_default().accept(source, values)?;
            }
        }
        let mut sum = Self::default();
        for row in tasks.values() {
            let known = |value: Option<u64>| value.unwrap_or(0);
            sum.nanos += known(row.nanos);
            sum.input += known(row.input);
            sum.network += known(row.network);
            sum.rows += known(row.rows);
            sum.total += known(row.total);
            sum.completed += known(row.completed);
            if row.ended {
                continue;
            }
            let [queued, started, blocked] = row.drivers;
            sum.unfinished += 1;
            sum.memory += known(row.memory);
            sum.queued += known(queued);
            sum.memory_waiting |= row.memory_waiting;
            if let Some((started, blocked)) = started.zip(blocked) {
                ensure!(blocked <= started, "more blocked than started: {row:?}");
                sum.runnable += started - blocked;
                sum.blocked += blocked;
                sum.fully_blocked +=
                    u64::from(blocked > 0 && blocked == started && queued == Some(0));
            }
        }
        Ok(sum)
    }

    fn work(&self) -> [u64; 4] {
        [self.nanos, self.input, self.network, self.rows]
    }

    /// Percentages appear only when every Task has reported, so the samples
    /// then also decide whether all of them wait.
    fn is(&self, summary: &StatementUsageSummary) -> bool {
        let percentage = |part: u64| Some(part as f64 * 100.0 / self.total as f64);
        self.work() == work(summary)
            && self.memory == summary.user_memory_bytes
            && self.memory <= summary.peak_user_memory_bytes
            && self.total == summary.total_drivers
            && self.completed == summary.completed_drivers
            && self.queued == summary.queued_drivers
            && self.runnable == summary.runnable_drivers
            && self.blocked == summary.blocked_drivers
            && self.memory_waiting == summary.waiting_for_memory
            && summary.scheduled
            && summary.progress_percentage == percentage(self.completed)
            && summary.running_percentage == percentage(self.runnable)
            && summary.fully_blocked
                == (self.unfinished > 0 && self.fully_blocked == self.unfinished)
    }
}

fn work(summary: &StatementUsageSummary) -> [u64; 4] {
    [
        summary.cpu_time_nanos,
        summary.physical_input_bytes,
        summary.network_input_bytes,
        summary.processed_rows,
    ]
}

/// Compare the original statement's summary with its accepted samples. A
/// sample is logged after its commit, so wait until both describe one instant.
fn await_summary(
    context: &mut ScenarioContext,
    observation: &QueryLifecycleStatementObservation,
    token: &str,
    phase: &str,
    agrees: impl Fn(&Expected, &StatementUsageSummary) -> bool,
) -> Result<StatementUsageSummary> {
    let deadline = context.deadline();
    let mut last = None;
    loop {
        let before = Expected::of(&context.handle().fe_log_contents()?, token)?;
        let summary = context
            .handle()
            .statement_usage_summary(observation, deadline)?;
        let expected = Expected::of(&context.handle().fe_log_contents()?, token)?;
        if before == expected && agrees(&expected, &summary) {
            std::fs::write(
                context
                    .scenario_root()
                    .join(format!("usage-summary-{token}-{phase}.json")),
                serde_json::to_vec_pretty(
                    &serde_json::json!({"summary": summary, "samples": expected}),
                )?,
            )?;
            context.action(format!(
                "{phase} statement summary matched its samples: {summary:?}"
            ));
            return Ok(summary);
        }
        context
            .remaining("compare the statement summary with its samples")
            .with_context(|| format!("{phase} summary never matched: {last:?}"))?;
        last = Some((expected, summary));
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

/// Call this while the scenario holds the statement's Tasks still.
pub(super) fn verify_running_summary(
    context: &mut ScenarioContext,
    observation: &QueryLifecycleStatementObservation,
    token: &str,
) -> Result<StatementUsageSummary> {
    await_summary(
        context,
        observation,
        token,
        "running",
        |expected, summary| {
            summary.state == "RUNNING" && expected.unfinished > 0 && expected.is(summary)
        },
    )
}

/// The settled summary keeps its work. A sample accepted afterwards may only
/// add to the original samples, unless the scenario proves there was none.
pub(super) fn verify_settled_summary(
    context: &mut ScenarioContext,
    observation: &QueryLifecycleStatementObservation,
    token: &str,
    state: &str,
    complete: bool,
) -> Result<StatementUsageSummary> {
    await_summary(
        context,
        observation,
        token,
        "settled",
        |expected, summary| {
            let pairs = std::iter::zip(work(summary), expected.work());
            summary.state == state
                && if complete {
                    pairs.into_iter().all(|(kept, all)| kept == all)
                } else {
                    pairs.into_iter().all(|(kept, all)| kept <= all)
                }
        },
    )
}

/// Every kind of work in one summary covers the same work in an earlier one.
pub(super) fn covers(later: &StatementUsageSummary, earlier: &StatementUsageSummary) -> bool {
    std::iter::zip(work(later), work(earlier)).all(|(later, earlier)| later >= earlier)
}

pub(super) fn running(context: &mut ScenarioContext, token: &str) -> Result<bool> {
    for line in accepted(&context.handle().fe_log_contents()?) {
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
