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

//! The output graph as Trino's stage pages read it. Everything comes from one
//! reading of the original statement; no worker is asked.

use super::query::{Bytes64, duration, timestamp};
use novarocks_execution_types::{
    DriverStats, OperatorStats, TaskDiagnostics, TaskExecutionCounters, TaskInfo, TaskState,
    TaskStatus, UnixMillis,
};
use novarocks_physical_plan::FragmentId;
use novarocks_query::query_control::{
    ClientQueryDescription, OperatorTotal, StatementDetailAttempt, StatementDetailOperators,
    StatementDetailStage, StatementDetailTask, StatementDetailWorker, StatementTaskAcceptance,
};
use novarocks_sql::compiler::{DisplayFragment, DisplayTree};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

#[cfg(test)]
mod tests;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Stages<'a> {
    output_stage_id: String,
    stages: Vec<Stage<'a>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Stage<'a> {
    stage_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'static str>,
    /// Every Task of this engine runs on a worker.
    coordinator_only: bool,
    plan: Plan<'a>,
    stage_stats: StageStats,
    tasks: Vec<Task>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Plan<'a> {
    id: String,
    json_representation: String,
    root: DisplayTree<'a>,
}

/// The graph with its root first, or nothing when a part of it is missing.
/// The pages follow every plan and Task without checking that it is there.
pub(super) async fn project<'a>(
    query: &ClientQueryDescription,
    output: &'a StatementDetailAttempt,
) -> Option<Stages<'a>> {
    let output = Output::new(query, output)?;
    let mut order: Vec<_> = output.attempt.stages.iter().collect();
    order.sort_by_key(|stage| (stage.id != output.attempt.root, stage.output_number));
    let output_stage_id = output.stage_id(order.first()?);
    let mut stages = Vec::with_capacity(order.len());
    for stage in order {
        stages.push(output.stage(stage)?);
        // SQL is served by the same threads, and a plan can be large.
        tokio::task::yield_now().await;
    }
    Some(Stages {
        output_stage_id,
        stages,
    })
}

/// One output execution under its public numbers.
pub(super) struct Output<'a> {
    query: String,
    base: u32,
    attempt: &'a StatementDetailAttempt,
    /// `None` once the statement ended. A Task that never reported its own end
    /// has no known length then.
    now: Option<SystemTime>,
}

impl<'a> Output<'a> {
    pub(super) fn new(
        query: &ClientQueryDescription,
        attempt: &'a StatementDetailAttempt,
    ) -> Option<Self> {
        let row = &query.observation;
        Some(Self {
            query: row.query_id.as_str().to_owned(),
            base: attempt.output_base?,
            attempt,
            now: row.end.is_none().then(SystemTime::now),
        })
    }

    fn stage_id(&self, stage: &StatementDetailStage) -> String {
        format!("{}.{}", self.query, stage.output_number)
    }

    fn fragment(&self, stage: &StatementDetailStage) -> Option<&'a DisplayFragment> {
        let display = self.attempt.display.as_ref().ok()?;
        display.fragment(FragmentId::new(stage.fragment))
    }

    fn stage(&self, stage: &'a StatementDetailStage) -> Option<Stage<'a>> {
        let fragment = self.fragment(stage)?;
        let json_representation = fragment
            .render(self.base)
            .inspect_err(|error| tracing::debug!(%error, "Stage plan was not rendered"))
            .ok()?;
        let mut stats = StageStats::new(stage, fragment);
        let mut tasks = Vec::with_capacity(stage.tasks.len());
        for row in &stage.tasks {
            let seen = Seen::of(row, self.now.is_none());
            stats.add(&seen);
            let operators = match &row.operators {
                StatementDetailOperators::Available(info) => info.operator_stats(),
                StatementDetailOperators::Missing(_) => &[],
            };
            tasks.push(self.task(stage, fragment, row, &seen, operators, None)?);
        }
        Some(Stage {
            stage_id: self.stage_id(stage),
            state: stage.state.map(|state| state.as_str()),
            coordinator_only: false,
            plan: Plan {
                id: stage.output_number.to_string(),
                json_representation,
                root: fragment.tree(self.base),
            },
            stage_stats: stats,
            tasks,
        })
    }

    /// The Task as its worker describes it now.
    pub(super) fn detailed_task(
        &self,
        stage: &StatementDetailStage,
        row: &StatementDetailTask,
        info: &TaskInfo,
    ) -> Option<Task> {
        let status = &info.status;
        let counters = status.execution_counters().unwrap_or_default();
        let seen = Seen::new(status.state(), counters, Some(status), self.now.is_none());
        let fragment = self.fragment(stage)?;
        self.task(
            stage,
            fragment,
            row,
            &seen,
            &info.operators,
            Some(&info.drivers),
        )
    }

    fn task(
        &self,
        stage: &StatementDetailStage,
        fragment: &DisplayFragment,
        row: &StatementDetailTask,
        seen: &Seen,
        operators: &[OperatorStats],
        drivers: Option<&[DriverStats]>,
    ) -> Option<Task> {
        let worker = self.attempt.worker(row.identity.worker_process_id())?;
        let task_id = format!("{}.{}.0", self.stage_id(stage), row.partition);
        Some(Task {
            task_status: PublicStatus::new(task_id, worker, seen.state),
            output_buffers: OutputBuffers {
                total_buffered_bytes: seen.work.buffered_bytes,
            },
            stats: TaskStats::new(seen, self.now, pipelines(fragment, operators, drivers)),
        })
    }
}

/// The last report of one Task.
struct Seen {
    state: TaskState,
    work: Work,
    times: TaskDiagnostics,
    peak_user_memory_bytes: u64,
    fully_blocked: bool,
}

impl Seen {
    fn of(row: &StatementDetailTask, statement_ended: bool) -> Self {
        let status = row.status.as_deref();
        if row.acceptance == Some(StatementTaskAcceptance::Rejected) {
            let nothing = TaskExecutionCounters::no_work();
            return Self::new(TaskState::Aborted, nothing, None, statement_ended);
        }
        let counters = match &row.final_counters {
            Some(counters) => counters.final_counters(),
            None => status
                .and_then(TaskStatus::execution_counters)
                .unwrap_or_default(),
        };
        let state = status.map_or(TaskState::Planned, TaskStatus::state);
        Self::new(state, counters, status, statement_ended)
    }

    fn new(
        state: TaskState,
        counters: TaskExecutionCounters,
        status: Option<&TaskStatus>,
        statement_ended: bool,
    ) -> Self {
        let resources = status.map(TaskStatus::resources).unwrap_or_default();
        let times = status.and_then(TaskStatus::diagnostics).unwrap_or_default();
        let mut work = Work::new(&counters);
        work.blocked_nanos = nanos(times.blocked.unwrap_or_default());
        work.cumulative_user_memory = resources
            .cumulative_user_memory_byte_millis()
            .unwrap_or_default();
        if state.is_terminal() {
            // The last sample of a stopped Task can precede its last drivers.
            work.queued_drivers = 0;
            work.running_drivers = 0;
            work.blocked_drivers = 0;
        } else {
            work.user_memory_bytes = resources.memory_reservation_bytes().unwrap_or_default();
        }
        // A Task ends only after it owes no output, and its last sample can
        // precede the delivery. A lost Task never reports its end.
        if !state.is_terminal() && !statement_ended {
            work.buffered_bytes = times.buffered_bytes.unwrap_or_default();
        }
        Self {
            state,
            fully_blocked: work.blocked_drivers > 0
                && work.running_drivers == 0
                && counters.queued_drivers == Some(0),
            work,
            times,
            peak_user_memory_bytes: resources
                .peak_memory_reservation_bytes()
                .unwrap_or_default(),
        }
    }
}

fn nanos(time: Duration) -> u64 {
    u64::try_from(time.as_nanos()).unwrap_or(u64::MAX)
}

fn time(nanos: u64) -> String {
    duration(Duration::from_nanos(nanos))
}

fn moment(time: UnixMillis) -> Option<SystemTime> {
    SystemTime::UNIX_EPOCH.checked_add(Duration::from_millis(time.0))
}

/// Reported amounts in their original units. A count nobody reported adds
/// nothing.
#[derive(Clone, Copy, Default)]
struct Work {
    total_drivers: u64,
    queued_drivers: u64,
    /// Started drivers that are not blocked.
    running_drivers: u64,
    blocked_drivers: u64,
    completed_drivers: u64,
    cpu_nanos: u64,
    scheduled_nanos: u64,
    blocked_nanos: u64,
    user_memory_bytes: u64,
    cumulative_user_memory: f64,
    physical_input_bytes: u64,
    physical_input_rows: u64,
    physical_input_read_nanos: u64,
    network_input_bytes: u64,
    network_input_rows: u64,
    processed_bytes: u64,
    processed_rows: u64,
    output_bytes: u64,
    output_rows: u64,
    physical_written_bytes: u64,
    buffered_bytes: u64,
}

impl Work {
    fn new(counters: &TaskExecutionCounters) -> Self {
        let known = |count: Option<u64>| count.unwrap_or_default();
        let blocked_drivers = known(counters.blocked_drivers);
        Self {
            total_drivers: known(counters.total_drivers),
            queued_drivers: known(counters.queued_drivers),
            running_drivers: known(counters.running_drivers).saturating_sub(blocked_drivers),
            blocked_drivers,
            completed_drivers: known(counters.completed_drivers),
            cpu_nanos: known(counters.cpu_time_nanos),
            scheduled_nanos: known(counters.scheduled_nanos),
            physical_input_bytes: known(counters.physical_input_bytes),
            physical_input_rows: known(counters.physical_input_rows),
            physical_input_read_nanos: known(counters.physical_input_read_nanos),
            network_input_bytes: known(counters.internal_network_input_bytes),
            network_input_rows: known(counters.internal_network_input_rows),
            processed_bytes: known(counters.processed_bytes),
            processed_rows: known(counters.processed_rows),
            output_bytes: known(counters.output_bytes),
            output_rows: known(counters.output_rows),
            physical_written_bytes: known(counters.physical_written_bytes),
            ..Self::default()
        }
    }

    fn add(&mut self, other: &Self) {
        for (sum, value) in [
            (&mut self.total_drivers, other.total_drivers),
            (&mut self.queued_drivers, other.queued_drivers),
            (&mut self.running_drivers, other.running_drivers),
            (&mut self.blocked_drivers, other.blocked_drivers),
            (&mut self.completed_drivers, other.completed_drivers),
            (&mut self.cpu_nanos, other.cpu_nanos),
            (&mut self.scheduled_nanos, other.scheduled_nanos),
            (&mut self.blocked_nanos, other.blocked_nanos),
            (&mut self.user_memory_bytes, other.user_memory_bytes),
            (&mut self.physical_input_bytes, other.physical_input_bytes),
            (&mut self.physical_input_rows, other.physical_input_rows),
            (
                &mut self.physical_input_read_nanos,
                other.physical_input_read_nanos,
            ),
            (&mut self.network_input_bytes, other.network_input_bytes),
            (&mut self.network_input_rows, other.network_input_rows),
            (&mut self.processed_bytes, other.processed_bytes),
            (&mut self.processed_rows, other.processed_rows),
            (&mut self.output_bytes, other.output_bytes),
            (&mut self.output_rows, other.output_rows),
            (
                &mut self.physical_written_bytes,
                other.physical_written_bytes,
            ),
            (&mut self.buffered_bytes, other.buffered_bytes),
        ] {
            *sum = sum.saturating_add(value);
        }
        self.cumulative_user_memory += other.cumulative_user_memory;
    }
}

/// The fields a stage and a Task share. The amounts are written once, after
/// everything was added.
impl Serialize for Work {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Fields {
            total_drivers: u64,
            queued_drivers: u64,
            running_drivers: u64,
            blocked_drivers: u64,
            completed_drivers: u64,
            total_cpu_time: String,
            total_scheduled_time: String,
            total_blocked_time: String,
            user_memory_reservation: Bytes64,
            cumulative_user_memory: f64,
            physical_input_data_size: Bytes64,
            physical_input_positions: u64,
            physical_input_read_time: String,
            internal_network_input_data_size: Bytes64,
            internal_network_input_positions: u64,
            processed_input_data_size: Bytes64,
            processed_input_positions: u64,
            output_data_size: Bytes64,
            output_positions: u64,
            physical_written_data_size: Bytes64,
        }
        Fields {
            total_drivers: self.total_drivers,
            queued_drivers: self.queued_drivers,
            running_drivers: self.running_drivers,
            blocked_drivers: self.blocked_drivers,
            completed_drivers: self.completed_drivers,
            total_cpu_time: time(self.cpu_nanos),
            total_scheduled_time: time(self.scheduled_nanos),
            total_blocked_time: time(self.blocked_nanos),
            user_memory_reservation: Bytes64(self.user_memory_bytes),
            cumulative_user_memory: self.cumulative_user_memory,
            physical_input_data_size: Bytes64(self.physical_input_bytes),
            physical_input_positions: self.physical_input_rows,
            physical_input_read_time: time(self.physical_input_read_nanos),
            internal_network_input_data_size: Bytes64(self.network_input_bytes),
            internal_network_input_positions: self.network_input_rows,
            processed_input_data_size: Bytes64(self.processed_bytes),
            processed_input_positions: self.processed_rows,
            output_data_size: Bytes64(self.output_bytes),
            output_positions: self.output_rows,
            physical_written_data_size: Bytes64(self.physical_written_bytes),
        }
        .serialize(serializer)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct StageStats {
    #[serde(flatten)]
    work: Work,
    total_tasks: u64,
    running_tasks: u64,
    completed_tasks: u64,
    failed_tasks: u64,
    fully_blocked: bool,
    #[serde(serialize_with = "nanos_text")]
    failed_cpu_time: u64,
    #[serde(serialize_with = "nanos_text")]
    failed_scheduled_time: u64,
    failed_cumulative_user_memory: f64,
    peak_user_memory_reservation: Bytes64,
    buffered_data_size: Bytes64,
    total_buffered_bytes: u64,
    operator_summaries: Vec<Operator>,
}

fn nanos_text<S: serde::Serializer>(nanos: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&time(*nanos))
}

impl StageStats {
    fn new(stage: &StatementDetailStage, fragment: &DisplayFragment) -> Self {
        // The native details keep the reason why the sums are missing.
        let operators = stage.operators().unwrap_or_default();
        Self {
            work: Work::default(),
            total_tasks: 0,
            running_tasks: 0,
            completed_tasks: 0,
            failed_tasks: 0,
            fully_blocked: false,
            failed_cpu_time: 0,
            failed_scheduled_time: 0,
            failed_cumulative_user_memory: 0.0,
            peak_user_memory_reservation: Bytes64(stage.peak_user_memory_bytes),
            buffered_data_size: Bytes64(0),
            total_buffered_bytes: 0,
            operator_summaries: operators
                .iter()
                .map(|total| Operator::new(total, fragment))
                .collect(),
        }
    }

    fn add(&mut self, task: &Seen) {
        self.work.add(&task.work);
        self.total_tasks += 1;
        if task.state.is_terminal() {
            self.completed_tasks += 1;
        } else {
            self.fully_blocked =
                task.fully_blocked && (self.fully_blocked || self.running_tasks == 0);
            self.running_tasks += 1;
        }
        if task.state == TaskState::Failed {
            self.failed_tasks += 1;
            self.failed_cpu_time = self.failed_cpu_time.saturating_add(task.work.cpu_nanos);
            self.failed_scheduled_time = self
                .failed_scheduled_time
                .saturating_add(task.work.scheduled_nanos);
            self.failed_cumulative_user_memory += task.work.cumulative_user_memory;
        }
        self.buffered_data_size = Bytes64(self.work.buffered_bytes);
        self.total_buffered_bytes = self.work.buffered_bytes;
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Task {
    task_status: PublicStatus,
    output_buffers: OutputBuffers,
    stats: TaskStats,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PublicStatus {
    task_id: String,
    node_id: String,
    /// The page shows the host of this address. A browser reads the Task from
    /// the coordinator.
    #[serde(rename = "self")]
    uri: String,
    state: &'static str,
}

impl PublicStatus {
    fn new(task_id: String, worker: &StatementDetailWorker, state: TaskState) -> Self {
        Self {
            uri: format!("http://{}/v1/task/{task_id}", worker.data_endpoint),
            task_id,
            node_id: worker.node_id.to_string(),
            state: state.as_str(),
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OutputBuffers {
    total_buffered_bytes: u64,
}

/// A moment that was not reported is left out. The page would draw a null in
/// 1970.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TaskStats {
    #[serde(skip_serializing_if = "Option::is_none")]
    create_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    first_start_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_start_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_end_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    end_time: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    elapsed_time: Option<String>,
    #[serde(flatten)]
    work: Work,
    fully_blocked: bool,
    peak_user_memory_reservation: Bytes64,
    pipelines: Vec<Pipeline>,
}

impl TaskStats {
    fn new(seen: &Seen, now: Option<SystemTime>, pipelines: Vec<Pipeline>) -> Self {
        let times = &seen.times;
        let text = |time: Option<UnixMillis>| time.and_then(moment).map(timestamp);
        let end = times.ended_at.and_then(moment).or(now);
        Self {
            create_time: text(times.created_at),
            first_start_time: text(times.first_start_at),
            last_start_time: text(times.last_start_at),
            last_end_time: text(times.last_end_at),
            end_time: text(times.ended_at),
            elapsed_time: times
                .created_at
                .and_then(moment)
                .zip(end)
                .map(|(created, end)| duration(end.duration_since(created).unwrap_or_default())),
            work: seen.work,
            fully_blocked: seen.fully_blocked,
            peak_user_memory_reservation: Bytes64(seen.peak_user_memory_bytes),
            pipelines,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Pipeline {
    pipeline_id: u64,
    operator_summaries: Vec<Operator>,
    #[serde(skip_serializing_if = "Option::is_none")]
    drivers: Option<Vec<Driver>>,
}

/// Only the drivers that have not finished. The others count in the sums.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Driver {
    #[serde(skip_serializing_if = "Option::is_none")]
    start_time: Option<String>,
    total_cpu_time: String,
    total_scheduled_time: String,
    total_blocked_time: String,
    operator_stats: Vec<Operator>,
}

fn pipelines(
    fragment: &DisplayFragment,
    operators: &[OperatorStats],
    drivers: Option<&[DriverStats]>,
) -> Vec<Pipeline> {
    fn of(
        pipelines: &mut BTreeMap<u64, Pipeline>,
        pipeline_id: u64,
        drivers: Option<Vec<Driver>>,
    ) -> &mut Pipeline {
        pipelines.entry(pipeline_id).or_insert_with(|| Pipeline {
            pipeline_id,
            operator_summaries: Vec::new(),
            drivers,
        })
    }

    let none_yet = || drivers.map(|_| Vec::new());
    let mut pipelines = BTreeMap::new();
    let mut totals: Vec<_> = operators.iter().filter_map(OperatorTotal::new).collect();
    totals.sort_by_key(|total| total.position);
    for total in &totals {
        of(&mut pipelines, total.position.pipeline_id, none_yet())
            .operator_summaries
            .push(Operator::new(total, fragment));
    }
    for driver in drivers.unwrap_or_default() {
        let row = Driver {
            start_time: driver.started_at.and_then(moment).map(timestamp),
            total_cpu_time: duration(driver.cpu),
            total_scheduled_time: duration(driver.scheduled),
            total_blocked_time: duration(driver.blocked),
            operator_stats: driver
                .operators
                .iter()
                .filter_map(OperatorTotal::new)
                .map(|total| Operator::new(&total, fragment))
                .collect(),
        };
        of(&mut pipelines, driver.pipeline_id, none_yet())
            .drivers
            .get_or_insert_default()
            .push(row);
    }
    pipelines.into_values().collect()
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Operator {
    pipeline_id: u64,
    operator_id: u32,
    /// The id of this node in both forms of the plan.
    #[serde(skip_serializing_if = "Option::is_none")]
    plan_node_id: Option<String>,
    operator_type: String,
    total_drivers: u64,
    input_positions: u64,
    input_data_size: Bytes64,
    output_positions: u64,
    output_data_size: Bytes64,
    add_input_cpu: String,
    add_input_wall: String,
    get_output_cpu: String,
    get_output_wall: String,
    finish_cpu: String,
    finish_wall: String,
    blocked_wall: String,
}

impl Operator {
    fn new(total: &OperatorTotal, fragment: &DisplayFragment) -> Self {
        let node = u32::try_from(total.plan_node_id)
            .ok()
            .and_then(|local| fragment.operator_node(local));
        let times = &total.times;
        Self {
            pipeline_id: total.position.pipeline_id,
            operator_id: total.position.operator_id,
            plan_node_id: node.map(|node| node.id.to_string()),
            operator_type: total.operator.as_str().to_owned(),
            total_drivers: total.instances,
            input_positions: total.input_rows,
            input_data_size: Bytes64(total.input_bytes),
            output_positions: total.output_rows,
            output_data_size: Bytes64(total.output_bytes),
            add_input_cpu: duration(times.add_input.cpu),
            add_input_wall: duration(times.add_input.wall),
            get_output_cpu: duration(times.get_output.cpu),
            get_output_wall: duration(times.get_output.wall),
            finish_cpu: duration(times.finish.cpu),
            finish_wall: duration(times.finish.wall),
            blocked_wall: duration(times.blocked),
        }
    }
}
