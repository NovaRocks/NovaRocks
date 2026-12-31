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
//! Measurements of one original local Task, independent of profile capture.
// Design: ADR-0306 (docs/adr/ADR-0306-statement-execution-statistics-follow-original-task-work.md)

use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

// Match the Worker's original metric publication cadence. Sampling is
// best-effort and stays independent of the user-selected profile cadence.
const SAMPLE_INTERVAL_NS: i64 = 100_000_000;

use novarocks_connector_api::connector::{ConnectorIoBytes, write_stack::ConnectorWriteEffects};
use novarocks_execution_types::{
    DriverStats, OPERATOR_COUNTER_BUDGET, OperatorCounter, OperatorPosition, OperatorStats,
    OperatorTime, PlanNodeId, SafeDetail, TaskDiagnostics, TaskExecutionCounters,
    TaskResourceFacts,
};
use novarocks_functions::{KernelDiagnostic, KernelFailure};

mod pipelines;
use pipelines::{BlockedTotal, DriverInventory, Timeline};
pub(crate) use pipelines::{
    CallClock, DriverMeasurement, OperatorCall, OperatorInstanceMeasurement, PipelineShape,
};

/// Which thread CPU clocks a Task reads. Elapsed time is always measured.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TaskCpuTimers {
    /// Without it the Task reports no CPU time at all.
    pub task: bool,
    /// Split the CPU time by operator call. It needs `task` as well.
    pub operators: bool,
}

impl Default for TaskCpuTimers {
    fn default() -> Self {
        Self {
            task: true,
            operators: true,
        }
    }
}

/// A Task output that can say how much payload it holds now.
pub trait OutputBuffer: Send + Sync {
    fn buffered_bytes(&self) -> u64;
}

pub struct TaskExecutionMeasurements {
    timers: TaskCpuTimers,
    counters: Mutex<LiveCounters>,
    cpu_time_nanos: AtomicU64,
    scheduled_nanos: AtomicU64,
    #[cfg(test)]
    cpu_readings: OnceLock<Mutex<std::collections::VecDeque<Option<u64>>>>,
    physical_input: ConnectorIoBytes,
    physical_written: ConnectorIoBytes,
    write_effects: OnceLock<ConnectorWriteEffects>,
    last_sample_ns: AtomicI64,
    operators: Mutex<TaskOperators>,
    drivers: Mutex<DriverInventory>,
    timeline: Mutex<Timeline>,
    blocked: Mutex<BlockedTotal>,
    output_buffers: Mutex<Vec<Weak<dyn OutputBuffer>>>,
    multicast_sink: OnceLock<PlanNodeId>,
    memory: OnceLock<novarocks_memory::MemoryTrackingObservation>,
    memory_samples: Mutex<MemorySamples>,
}

impl Default for TaskExecutionMeasurements {
    fn default() -> Self {
        Self::new(TaskCpuTimers::default())
    }
}

impl TaskExecutionMeasurements {
    pub fn new(timers: TaskCpuTimers) -> Self {
        Self {
            timers,
            counters: Mutex::new(LiveCounters {
                reported: TaskExecutionCounters::no_work(),
                memory_waits: 0,
            }),
            cpu_time_nanos: AtomicU64::new(0),
            scheduled_nanos: AtomicU64::new(0),
            #[cfg(test)]
            cpu_readings: OnceLock::new(),
            physical_input: ConnectorIoBytes::default(),
            physical_written: ConnectorIoBytes::default(),
            write_effects: OnceLock::new(),
            last_sample_ns: AtomicI64::new(-SAMPLE_INTERVAL_NS),
            operators: Mutex::default(),
            drivers: Mutex::default(),
            timeline: Mutex::default(),
            blocked: Mutex::default(),
            output_buffers: Mutex::default(),
            multicast_sink: OnceLock::new(),
            memory: OnceLock::new(),
            memory_samples: Mutex::new(MemorySamples::default()),
        }
    }
}

/// Rows together with the logical bytes of exactly those rows.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct DataVolume {
    pub(crate) rows: u64,
    pub(crate) bytes: u64,
}

impl DataVolume {
    pub(crate) fn of(chunk: &crate::exec::chunk::Chunk) -> Self {
        Self {
            rows: chunk.len() as u64,
            bytes: crate::exec::chunk::value_bytes(chunk.columns(), 0..chunk.len()),
        }
    }
}

fn grow(total: &mut Option<u64>, amount: u64) {
    *total = total.and_then(|total| total.checked_add(amount));
}

/// Driver positions change together, so one lock covers them all.
struct LiveCounters {
    reported: TaskExecutionCounters,
    /// Blocked drivers that wait for memory.
    memory_waits: u64,
}

#[derive(Default)]
struct MemorySamples {
    previous: Option<(Instant, u64)>,
    byte_millis: f64,
    measured: bool,
}

impl MemorySamples {
    fn sample(&mut self, now: Instant, current: Option<u64>, peak: u64) -> TaskResourceFacts {
        let mut sample = TaskResourceFacts::empty().with_peak_memory_reservation_bytes(peak);
        if let Some(current) = current {
            if let Some((previous_at, previous)) = self.previous {
                let elapsed_ms = now.duration_since(previous_at).as_secs_f64() * 1000.0;
                self.byte_millis += (previous as f64 + current as f64) * 0.5 * elapsed_ms;
            }
            self.previous = Some((now, current));
            self.measured = true;
            sample = sample.with_memory_reservation_bytes(current);
        } else {
            self.previous = None;
        }
        if self.measured {
            sample = sample
                .try_with_cumulative_user_memory_byte_millis(self.byte_millis)
                .expect("Task duration and byte counts fit finite byte milliseconds");
        }
        sample
    }
}

// Design: ADR-0416 (docs/adr/ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)
/// Time one synchronous invocation, including its existing unwind boundary.
/// The same invocation contributes its CPU time and its elapsed time.
/// Never hold a start reading across suspension. Returning the two outcomes
/// separately lets the owner finish cleanup and retain its original failure.
pub(crate) fn measure_call<T>(
    measurements: Option<&TaskExecutionMeasurements>,
    body: impl FnOnce() -> T,
) -> (T, Result<(), KernelFailure>, OperatorTime) {
    let mut time = OperatorTime::default();
    let Some(measurements) = measurements else {
        return (body(), Ok(()), time);
    };
    let began = Instant::now();
    if !measurements.timers.task {
        let outcome = body();
        time.wall = began.elapsed();
        measurements.add_scheduled_time(time.wall);
        return (outcome, Ok(()), time);
    }
    let start = measurements.thread_cpu_nanos();
    let outcome = body();
    time.wall = began.elapsed();
    measurements.add_scheduled_time(time.wall);
    let timing = start.and_then(|start| {
        let elapsed = measurements
            .thread_cpu_nanos()?
            .checked_sub(start)
            .ok_or_else(|| {
                KernelFailure::Operational(KernelDiagnostic::new(
                    "thread CPU clock moved backwards",
                ))
            })?;
        measurements.add_cpu_time(elapsed)?;
        time.cpu = Duration::from_nanos(elapsed);
        Ok(())
    });
    (outcome, timing, time)
}

fn add_nanos(total: &AtomicU64, amount: Duration) {
    let nanos = u64::try_from(amount.as_nanos()).unwrap_or(u64::MAX);
    let _ = total.try_update(Ordering::Relaxed, Ordering::Relaxed, |sum| {
        Some(sum.saturating_add(nanos))
    });
}

impl TaskExecutionMeasurements {
    fn thread_cpu_nanos(&self) -> Result<u64, KernelFailure> {
        #[cfg(test)]
        if let Some(readings) = self.cpu_readings.get() {
            return readings
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected thread CPU clock call")
                .ok_or_else(|| {
                    KernelFailure::Operational(KernelDiagnostic::new(
                        "injected thread CPU clock failure",
                    ))
                });
        }
        super::host_clock::thread_cpu_nanos()
    }

    /// The clock of a split by operator call. The enclosing invocation reads
    /// the same clock and reports its failure.
    fn operator_cpu(&self) -> Option<Duration> {
        #[cfg(test)]
        if self.cpu_readings.get().is_some() {
            // Scripted readings belong to the enclosing invocation.
            return None;
        }
        (self.timers.task && self.timers.operators)
            .then(|| super::host_clock::thread_cpu_nanos().ok())
            .flatten()
            .map(Duration::from_nanos)
    }

    #[cfg(test)]
    pub(crate) fn set_cpu_readings(&self, readings: impl IntoIterator<Item = Option<u64>>) {
        self.cpu_readings
            .set(Mutex::new(readings.into_iter().collect()))
            .unwrap();
    }

    fn add_scheduled_time(&self, elapsed: Duration) {
        add_nanos(&self.scheduled_nanos, elapsed);
    }

    /// Count the payload `buffer` holds for as long as it lives. Several
    /// drivers of one sink share a buffer, which counts once.
    pub fn bind_output_buffer(&self, buffer: Weak<dyn OutputBuffer>) {
        let mut buffers = self.output_buffers.lock().expect("Task output buffers");
        if !buffers
            .iter()
            .any(|bound| std::ptr::addr_eq(bound.as_ptr(), buffer.as_ptr()))
        {
            buffers.push(buffer);
        }
    }

    /// What this execution knows of the diagnostics. The owner of the Task
    /// adds when it was accepted and when it ended.
    pub fn diagnostics(&self) -> TaskDiagnostics {
        let buffers = self
            .output_buffers
            .lock()
            .expect("Task output buffers")
            .clone();
        let buffered = buffers
            .iter()
            .filter_map(Weak::upgrade)
            .fold(0_u64, |sum, buffer| {
                sum.saturating_add(buffer.buffered_bytes())
            });
        let blocked = self
            .blocked
            .lock()
            .expect("Task blocked time")
            .at(Instant::now());
        let timeline = self.timeline.lock().expect("Task timeline");
        TaskDiagnostics {
            first_start_at: timeline.first_start_at,
            last_start_at: timeline.last_start_at,
            last_end_at: timeline.last_end_at,
            blocked: Some(blocked),
            buffered_bytes: Some(buffered),
            ..TaskDiagnostics::default()
        }
    }

    fn add_cpu_time(&self, nanos: u64) -> Result<(), KernelFailure> {
        self.cpu_time_nanos
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |sum| {
                sum.checked_add(nanos)
            })
            .map(drop)
            .map_err(|_| {
                KernelFailure::Operational(KernelDiagnostic::new("Task CPU time overflow"))
            })
    }

    /// Advance the original Task counters at a controlled retirement boundary.
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn add_cpu_time_for_test(&self, nanos: u64) -> Result<(), KernelFailure> {
        self.add_cpu_time(nanos)
    }

    pub fn bind_memory(&self, memory: novarocks_memory::MemoryTrackingObservation) {
        assert!(
            self.memory.set(memory).is_ok(),
            "one memory observer per Task"
        );
    }

    pub fn observes_memory(&self) -> bool {
        self.memory.get().is_some()
    }

    pub fn sample_memory(&self) -> Option<TaskResourceFacts> {
        let memory = self.memory.get()?;
        let mut samples = self.memory_samples.lock().expect("Task memory samples");
        Some(samples.sample(
            Instant::now(),
            u64::try_from(memory.accounted_bytes()).ok(),
            memory.peak_bytes(),
        ))
    }

    pub(crate) fn claim_sample(&self, now_ns: i64) -> bool {
        let last = self.last_sample_ns.load(Ordering::Relaxed);
        now_ns.saturating_sub(last) >= SAMPLE_INTERVAL_NS
            && self
                .last_sample_ns
                .compare_exchange(last, now_ns, Ordering::Relaxed, Ordering::Relaxed)
                .is_ok()
    }

    pub fn physical_input_bytes(&self) -> ConnectorIoBytes {
        self.physical_input.clone()
    }

    pub fn physical_written_bytes(&self) -> ConnectorIoBytes {
        self.physical_written.clone()
    }

    pub fn write_effects(&self) -> ConnectorWriteEffects {
        self.write_effects
            .get_or_init(ConnectorWriteEffects::default)
            .clone()
    }

    pub fn snapshot(&self) -> TaskExecutionCounters {
        let mut counters = {
            let live = self.counters.lock().expect("Task execution counters");
            TaskExecutionCounters {
                waiting_for_memory: Some(live.memory_waits > 0),
                ..live.reported
            }
        };
        counters.cpu_time_nanos = Some(self.cpu_time_nanos.load(Ordering::Relaxed));
        counters.scheduled_nanos = Some(self.scheduled_nanos.load(Ordering::Relaxed));
        counters.physical_input_bytes = self.physical_input.snapshot();
        counters.physical_input_read_nanos = self.physical_input.read_nanos();
        counters.physical_input_rows = self.physical_input.rows();
        counters.physical_written_bytes = self.physical_written.snapshot();
        if let Some(effects) = self.write_effects.get() {
            let (committed, unknown) = effects.snapshot();
            counters.committed_write_rows = Some(committed);
            counters.unknown_write_rows = Some(unknown);
        }
        counters
    }

    pub(crate) fn driver_created(&self) {
        let counters = &mut self.counters.lock().expect("Task driver counters").reported;
        counters.total_drivers = counters
            .total_drivers
            .and_then(|total| total.checked_add(1));
    }

    pub(crate) fn driver_queued(&self) {
        let counters = &mut self.counters.lock().expect("Task driver counters").reported;
        counters.queued_drivers = counters
            .queued_drivers
            .and_then(|queued| queued.checked_add(1));
    }

    pub(crate) fn driver_started(&self, was_queued: bool) {
        let counters = &mut self.counters.lock().expect("Task driver counters").reported;
        if was_queued {
            counters.queued_drivers = counters
                .queued_drivers
                .and_then(|queued| queued.checked_sub(1));
        }
        counters.running_drivers = counters
            .running_drivers
            .and_then(|running| running.checked_add(1));
    }

    pub(crate) fn driver_retired(&self, started: bool, completed: bool) {
        let counters = &mut self.counters.lock().expect("Task driver counters").reported;
        if started {
            counters.running_drivers = counters
                .running_drivers
                .and_then(|running| running.checked_sub(1));
        } else {
            counters.queued_drivers = counters
                .queued_drivers
                .and_then(|queued| queued.checked_sub(1));
        }
        if completed {
            counters.completed_drivers = counters
                .completed_drivers
                .and_then(|total| total.checked_add(1));
        }
    }

    /// A started driver parked without a page read of its own.
    pub(crate) fn driver_blocked(&self, for_memory: bool) {
        let mut live = self.counters.lock().expect("Task driver counters");
        live.reported.blocked_drivers = live
            .reported
            .blocked_drivers
            .and_then(|blocked| blocked.checked_add(1));
        live.memory_waits += u64::from(for_memory);
    }

    /// Withdraws exactly one earlier `driver_blocked` with the same reason.
    pub(crate) fn driver_unblocked(&self, for_memory: bool) {
        let mut live = self.counters.lock().expect("Task driver counters");
        live.reported.blocked_drivers = live
            .reported
            .blocked_drivers
            .and_then(|blocked| blocked.checked_sub(1));
        live.memory_waits -= u64::from(for_memory);
    }

    fn add(&self, amounts: impl FnOnce(&mut TaskExecutionCounters)) {
        amounts(&mut self.counters.lock().expect("Task data counters").reported);
    }

    /// Rows the Task's own source edge handed over, with their logical bytes.
    pub(crate) fn record_input(&self, input: DataVolume) {
        self.add(|counters| {
            grow(&mut counters.processed_rows, input.rows);
            grow(&mut counters.processed_bytes, input.bytes);
        });
    }

    /// Rows accepted once by the Task's output, whatever its fan-out.
    pub(crate) fn record_output(&self, output: DataVolume) {
        self.add(|counters| {
            grow(&mut counters.output_rows, output.rows);
            grow(&mut counters.output_bytes, output.bytes);
        });
    }

    /// Rows a table writer accepted. Its files report physical bytes.
    pub(crate) fn record_written(&self, written: DataVolume) {
        self.add(|counters| {
            grow(&mut counters.written_rows, written.rows);
            grow(&mut counters.logical_written_bytes, written.bytes);
        });
    }

    pub(crate) fn record_exchange_rows(&self, rows: u64) {
        self.add(|counters| grow(&mut counters.internal_network_input_rows, rows));
    }

    pub fn record_exchange_bytes(&self, bytes: u64) {
        let counters = &mut self.counters.lock().expect("Task input counters").reported;
        counters.internal_network_input_bytes = counters
            .internal_network_input_bytes
            .and_then(|total| total.checked_add(bytes));
    }

    pub fn bind_multicast_sink(&self, node: PlanNodeId) {
        assert_eq!(*self.multicast_sink.get_or_init(|| node), node);
    }

    pub(crate) fn multicast_measurement(&self) -> Option<Arc<OperatorMeasurement>> {
        let node = self.multicast_sink.get()?;
        let measurement = self.register(node.get(), "multicastSink")?;
        measurement.published.enable();
        Some(measurement)
    }

    pub fn scan_reader_measurement(&self, node: i32) -> Option<Arc<OperatorMeasurement>> {
        let measurement = self.register(node, "scan")?;
        measurement.reader_opens.enable();
        measurement.reader_closes.enable();
        measurement.read_sources.get_or_init(ReadSources::default);
        Some(measurement)
    }

    pub(crate) fn receiver_measurement(&self, node: i32) -> Option<Arc<OperatorMeasurement>> {
        let measurement = self.register(node, "remoteSource")?;
        measurement.received.enable();
        Some(measurement)
    }

    pub(crate) fn register_profile_operator(
        &self,
        identity: &crate::runtime::profile::CompiledOperatorProfile,
    ) {
        if let Some(node) = identity.single_plan_node_id() {
            self.register(node, &identity.label);
        }
    }

    /// Attach optional diagnostics produced by the original requested profile.
    /// No profile counter supplies the independently measured row positions.
    pub fn attach_profile_diagnostics(&self, rows: Vec<OperatorStats>) {
        self.operators
            .lock()
            .expect("Task operator inventory")
            .profile_diagnostics = rows;
    }

    fn register(&self, node: i32, name: &str) -> Option<Arc<OperatorMeasurement>> {
        let mut operators = self.operators.lock().expect("Task operator inventory");
        let Ok(label) = SafeDetail::new(name) else {
            operators.truncated = true;
            return None;
        };
        let key = (node, label);
        let entry = match operators.entries.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Arc::default()),
        };
        Some(entry.clone())
    }

    /// One row for each operator that has instances, over drivers that left
    /// and drivers that are still registered. Shared producers add their
    /// counters to the first row of their operator, or a row of their own.
    /// The original Task completion owner calls this after its work actually
    /// stopped.
    pub fn operator_snapshot(&self) -> (Vec<OperatorStats>, bool) {
        let totals = self.drivers.lock().expect("Task driver inventory").totals();
        self.operator_rows(totals)
    }

    /// The operators and the registered drivers at one moment.
    pub fn details(&self) -> (Vec<OperatorStats>, Vec<DriverStats>) {
        let (totals, drivers) = {
            let inventory = self.drivers.lock().expect("Task driver inventory");
            (inventory.totals(), inventory.drivers())
        };
        (self.operator_rows(totals).0, drivers)
    }

    fn operator_rows(
        &self,
        totals: BTreeMap<pipelines::OperatorKey, pipelines::OperatorTotals>,
    ) -> (Vec<OperatorStats>, bool) {
        let operators = self.operators.lock().expect("Task operator inventory");
        let mut shared: BTreeMap<_, _> = operators.entries.iter().collect();
        let mut diagnostics = ProfileDiagnostics::new(&operators.profile_diagnostics);
        let mut rows = Vec::with_capacity(totals.len() + shared.len());
        for (key, total) in &totals {
            let mut row = total.row(key);
            if let Some(measurement) = shared.remove(&(key.node, key.label.clone())) {
                row = measurement.add_counters(row);
            }
            if let Some(profile) =
                diagnostics.take(key.node, &total.profile_label, Some(key.position))
            {
                row = attach_diagnostics(row, profile);
            }
            rows.push(row);
        }
        for ((node, label), measurement) in shared {
            let mut row = measurement.add_counters(OperatorStats::new(*node, label.clone()));
            if let Some(profile) = diagnostics.take(*node, label, None) {
                row = attach_diagnostics(row, profile);
            }
            rows.push(row);
        }
        rows.sort_by(|a, b| {
            (a.plan_node_id(), a.operator(), a.position()).cmp(&(
                b.plan_node_id(),
                b.operator(),
                b.position(),
            ))
        });
        (rows, operators.truncated)
    }
}

#[derive(Default)]
struct TaskOperators {
    /// Producers that no single driver owns, by plan node and operator.
    entries: BTreeMap<(i32, SafeDetail), Arc<OperatorMeasurement>>,
    truncated: bool,
    profile_diagnostics: Vec<OperatorStats>,
}

/// Each profile row describes one operator, by its position when the profile
/// recorded one.
struct ProfileDiagnostics<'a> {
    positioned: BTreeMap<OperatorPosition, &'a OperatorStats>,
    named: BTreeMap<(i32, &'a SafeDetail), &'a OperatorStats>,
}

impl<'a> ProfileDiagnostics<'a> {
    fn new(rows: &'a [OperatorStats]) -> Self {
        let mut this = Self {
            positioned: BTreeMap::new(),
            named: BTreeMap::new(),
        };
        for row in rows {
            match row.position() {
                Some(position) => {
                    this.positioned.insert(position, row);
                }
                None => {
                    this.named.insert((row.plan_node_id(), row.operator()), row);
                }
            }
        }
        this
    }

    fn take(
        &mut self,
        node: i32,
        label: &'a SafeDetail,
        position: Option<OperatorPosition>,
    ) -> Option<&'a OperatorStats> {
        position
            .and_then(|position| self.positioned.remove(&position))
            .or_else(|| self.named.remove(&(node, label)))
    }
}

/// Counters of producers that no single driver owns, such as the readers of a
/// scan or the receiver of an exchange. A label and node have one set per Task.
#[derive(Default)]
pub struct OperatorMeasurement {
    reader_opens: Counter,
    reader_closes: Counter,
    read_sources: OnceLock<ReadSources>,
    published: Counter,
    received: Counter,
    merged: Counter,
    skipped: Counter,
}

#[derive(Default)]
struct ReadSources {
    cache: ConnectorIoBytes,
    external: ConnectorIoBytes,
}

fn attach_diagnostics(mut row: OperatorStats, profile: &OperatorStats) -> OperatorStats {
    if let Some(inputs) = profile.lane_inputs() {
        row = row.with_lane_inputs(inputs);
    }
    let mut counters = row.counters().to_vec();
    let mut truncated = row.counters_truncated() || profile.counters_truncated();
    for counter in profile.counters() {
        if matches!(
            counter.name().as_str(),
            "bytesReadExternally"
                | "bytesReadFromCache"
                | "mergedRows"
                | "readerCloses"
                | "readerOpens"
                | "receivedRows"
                | "rowsPublished"
                | "skippedRows"
        ) {
            continue;
        }
        if counters.len() == OPERATOR_COUNTER_BUDGET {
            truncated = true;
            break;
        }
        counters.push(counter.clone());
    }
    counters.sort_unstable_by(|a, b| a.name().cmp(b.name()));
    row = row.with_counters(counters);
    if truncated {
        row = row.with_counters_truncated();
    }
    row
}

#[derive(Default)]
struct Counter {
    enabled: AtomicBool,
    overflowed: AtomicBool,
    value: AtomicU64,
}

impl Counter {
    fn enable(&self) {
        self.enabled.store(true, Ordering::Relaxed);
    }

    fn add(&self, amount: u64) {
        if self
            .value
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
                value.checked_add(amount)
            })
            .is_err()
        {
            self.overflowed.store(true, Ordering::Relaxed);
        }
    }

    fn final_value(&self) -> Result<Option<u64>, ()> {
        if self.overflowed.load(Ordering::Relaxed) {
            return Err(());
        }
        Ok(self
            .enabled
            .load(Ordering::Relaxed)
            .then(|| self.value.load(Ordering::Relaxed)))
    }
}

impl OperatorMeasurement {
    /// Each binding contributes its own physical input to the Task, while all
    /// readers of this scan update the same pair of source counters.
    pub fn bind_reader_input(&self, task_input: &ConnectorIoBytes) -> ConnectorIoBytes {
        let sources = self.read_sources.get_or_init(ReadSources::default);
        task_input.child_with_read_sources(sources.cache.clone(), sources.external.clone())
    }

    pub fn reader_opened(&self) {
        self.reader_opens.add(1);
    }

    pub fn reader_close_returned(&self) {
        self.reader_closes.add(1);
    }

    pub(crate) fn multicast_published(&self, rows: u64) {
        self.published.add(rows);
    }

    pub(crate) fn merge_rows(&self, merged: u64, skipped: u64) {
        self.merged.enable();
        self.skipped.enable();
        self.merged.add(merged);
        self.skipped.add(skipped);
    }

    pub(crate) fn received_rows(&self, rows: u64) {
        self.received.add(rows);
    }

    fn add_counters(&self, mut row: OperatorStats) -> OperatorStats {
        let mut metrics = Vec::new();
        let mut unavailable = false;
        if let Some(sources) = self.read_sources.get() {
            for (name, counter) in [
                ("bytesReadExternally", &sources.external),
                ("bytesReadFromCache", &sources.cache),
            ] {
                match counter
                    .snapshot()
                    .and_then(|bytes| i64::try_from(bytes).ok())
                {
                    Some(value) => metrics.push(OperatorCounter::new(
                        SafeDetail::new(name).expect("bounded static metric name"),
                        value,
                    )),
                    None => unavailable = true,
                }
            }
        }
        for (name, counter) in [
            ("mergedRows", &self.merged),
            ("readerCloses", &self.reader_closes),
            ("readerOpens", &self.reader_opens),
            ("receivedRows", &self.received),
            ("rowsPublished", &self.published),
            ("skippedRows", &self.skipped),
        ] {
            match counter.final_value() {
                Ok(Some(value)) => match i64::try_from(value) {
                    Ok(value) => metrics.push(OperatorCounter::new(
                        SafeDetail::new(name).expect("bounded static metric name"),
                        value,
                    )),
                    Err(_) => unavailable = true,
                },
                Ok(None) => {}
                Err(()) => unavailable = true,
            }
        }
        row = row.with_counters(metrics);
        if unavailable {
            row = row.with_counters_truncated();
        }
        row
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod instance_tests;
