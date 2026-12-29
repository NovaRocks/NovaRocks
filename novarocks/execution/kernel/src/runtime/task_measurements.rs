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
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

// Match the Worker's original metric publication cadence. Sampling is
// best-effort and stays independent of the user-selected profile cadence.
const SAMPLE_INTERVAL_NS: i64 = 100_000_000;

use novarocks_connector_api::connector::ConnectorIoBytes;
use novarocks_execution_types::{
    FINAL_TASK_INFO_MAX_OPERATORS, OPERATOR_COUNTER_BUDGET, OperatorCounter, OperatorStats,
    PlanNodeId, SAFE_DETAIL_MAX_BYTES, SafeDetail, TaskExecutionCounters, TaskResourceFacts,
    result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
};
use novarocks_functions::{KernelDiagnostic, KernelFailure};

pub struct TaskExecutionMeasurements {
    counters: Mutex<LiveCounters>,
    cpu_time_nanos: AtomicU64,
    #[cfg(test)]
    cpu_readings: OnceLock<Mutex<std::collections::VecDeque<Option<u64>>>>,
    physical_input: ConnectorIoBytes,
    physical_written: ConnectorIoBytes,
    last_sample_ns: AtomicI64,
    operators: Mutex<TaskOperators>,
    multicast_sink: OnceLock<PlanNodeId>,
    memory: OnceLock<novarocks_memory::MemoryTrackingObservation>,
    memory_samples: Mutex<MemorySamples>,
}

impl Default for TaskExecutionMeasurements {
    fn default() -> Self {
        Self {
            counters: Mutex::new(LiveCounters {
                reported: TaskExecutionCounters::no_work(),
                memory_waits: 0,
            }),
            cpu_time_nanos: AtomicU64::new(0),
            #[cfg(test)]
            cpu_readings: OnceLock::new(),
            physical_input: ConnectorIoBytes::default(),
            physical_written: ConnectorIoBytes::default(),
            last_sample_ns: AtomicI64::new(-SAMPLE_INTERVAL_NS),
            operators: Mutex::new(TaskOperators::default()),
            multicast_sink: OnceLock::new(),
            memory: OnceLock::new(),
            memory_samples: Mutex::new(MemorySamples::default()),
        }
    }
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
/// Never hold a start reading across suspension. Returning the two outcomes
/// separately lets the owner finish cleanup and retain its original failure.
pub(crate) fn measure_cpu<T>(
    measurements: Option<&TaskExecutionMeasurements>,
    body: impl FnOnce() -> T,
) -> (T, Result<(), KernelFailure>) {
    let Some(measurements) = measurements else {
        return (body(), Ok(()));
    };
    let start = measurements.thread_cpu_nanos();
    let outcome = body();
    let timing = start.and_then(|start| {
        let elapsed = measurements
            .thread_cpu_nanos()?
            .checked_sub(start)
            .ok_or_else(|| {
                KernelFailure::Operational(KernelDiagnostic::new(
                    "thread CPU clock moved backwards",
                ))
            })?;
        measurements.add_cpu_time(elapsed)
    });
    (outcome, timing)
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

    #[cfg(test)]
    pub(crate) fn set_cpu_readings(&self, readings: impl IntoIterator<Item = Option<u64>>) {
        self.cpu_readings
            .set(Mutex::new(readings.into_iter().collect()))
            .unwrap();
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

    pub fn snapshot(&self) -> TaskExecutionCounters {
        let mut counters = {
            let live = self.counters.lock().expect("Task execution counters");
            TaskExecutionCounters {
                waiting_for_memory: Some(live.memory_waits > 0),
                ..live.reported
            }
        };
        counters.cpu_time_nanos = Some(self.cpu_time_nanos.load(Ordering::Relaxed));
        counters.physical_input_bytes = self.physical_input.snapshot();
        counters.physical_written_bytes = self.physical_written.snapshot();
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

    pub(crate) fn record_input_rows(&self, rows: u64) {
        let counters = &mut self.counters.lock().expect("Task input counters").reported;
        counters.processed_rows = counters
            .processed_rows
            .and_then(|total| total.checked_add(rows));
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
        Some(measurement)
    }

    pub(crate) fn receiver_measurement(&self, node: i32) -> Option<Arc<OperatorMeasurement>> {
        let measurement = self.register(node, "remoteSource")?;
        measurement.received.enable();
        Some(measurement)
    }

    pub(crate) fn driver_operator(
        &self,
        node: i32,
        name: &str,
        profile_name: &str,
    ) -> Option<Arc<OperatorMeasurement>> {
        let measurement = self.register(node, name)?;
        if profile_name != name
            && let Ok(label) = SafeDetail::new(profile_name)
        {
            measurement.profile_alias.get_or_init(|| label);
        }
        measurement.input.enable();
        measurement.output.enable();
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
        let mut operators = self.operators.lock().expect("Task operator inventory");
        let mut projected: BTreeMap<_, _> = rows
            .into_iter()
            .map(|row| ((row.plan_node_id(), row.operator().clone()), row))
            .collect();
        operators.profile_diagnostics = operators
            .entries
            .iter()
            .filter_map(|((node, name), measurement)| {
                let profile_name = measurement.profile_alias.get().unwrap_or(name);
                let diagnostics = projected.remove(&(*node, profile_name.clone()))?;
                Some(((*node, name.clone()), diagnostics))
            })
            .collect();
    }

    fn register(&self, node: i32, name: &str) -> Option<Arc<OperatorMeasurement>> {
        let mut operators = self.operators.lock().expect("Task operator inventory");
        let Ok(label) = SafeDetail::new(name) else {
            operators.truncated = true;
            return None;
        };
        let key = (node, label);
        let full = operators.entries.len() == FINAL_TASK_INFO_MAX_OPERATORS;
        if full && !operators.entries.contains_key(&key) {
            operators.truncated = true;
            if operators
                .entries
                .last_key_value()
                .is_some_and(|(last, _)| last < &key)
            {
                return None;
            }
            operators.entries.pop_last();
        }
        let entry = match operators.entries.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Arc::default()),
        };
        Some(entry.clone())
    }

    /// The original Task completion owner calls this after its work actually
    /// stopped. Only the kept physical operator prefix is copied out.
    pub fn operator_snapshot(&self) -> (Vec<OperatorStats>, bool) {
        let operators = self.operators.lock().expect("Task operator inventory");
        // Protobuf base row: one-byte tags, up to ten bytes per varint
        // (signed node ID, input/output rows, time and peak), label with
        // two-byte length, counter truncation flag, and the row's own tag
        // and up to three length bytes at the 64-counter limit. Static
        // counter names fit in 24 bytes. Each counter's additional 24 bytes
        // cover both nested headers and the largest signed value.
        // Lane inputs: message tag and length, state tag and value, then
        // six fixed64 fields with one-byte tags. No per-instance payload.
        const LANE_INPUT_BOUND: usize = 2 + 2 + 6 * 9;
        const BASE_ROW_BOUND: usize =
            LANE_INPUT_BOUND + 5 * 11 + (3 + SAFE_DETAIL_MAX_BYTES) + 2 + 4 + 6 * (24 + 24);
        let mut diagnostic_bytes = RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
            .saturating_sub(1024 + FINAL_TASK_INFO_MAX_OPERATORS * BASE_ROW_BOUND);
        let statistics = operators
            .entries
            .iter()
            .map(|(key, measurement)| {
                let row = measurement.snapshot(key.0, key.1.clone());
                match operators.profile_diagnostics.get(key) {
                    Some(profile) => attach_diagnostics(row, profile, &mut diagnostic_bytes),
                    None => row,
                }
            })
            .collect();
        (statistics, operators.truncated)
    }
}

#[derive(Default)]
struct TaskOperators {
    entries: BTreeMap<(i32, SafeDetail), Arc<OperatorMeasurement>>,
    truncated: bool,
    profile_diagnostics: BTreeMap<(i32, SafeDetail), OperatorStats>,
}

/// A label and node have one set of accumulators per original Task. Driver
/// copies and shared I/O producers update the same row from their own events.
#[derive(Default)]
pub struct OperatorMeasurement {
    input: Counter,
    output: Counter,
    reader_opens: Counter,
    reader_closes: Counter,
    published: Counter,
    received: Counter,
    merged: Counter,
    skipped: Counter,
    profile_alias: OnceLock<SafeDetail>,
    instances: Mutex<Option<Vec<novarocks_memory::MemoryTrackingObservation>>>,
}

fn attach_diagnostics(
    mut row: OperatorStats,
    profile: &OperatorStats,
    remaining_bytes: &mut usize,
) -> OperatorStats {
    if let Some(inputs) = profile.lane_inputs() {
        row = row.with_lane_inputs(inputs);
    }
    if let Some(wall_time) = profile.wall_time() {
        row = row.with_wall_time(wall_time);
    }
    let mut counters = row.counters().to_vec();
    let mut truncated = row.counters_truncated() || profile.counters_truncated();
    for counter in profile.counters() {
        if matches!(
            counter.name().as_str(),
            "mergedRows"
                | "readerCloses"
                | "readerOpens"
                | "receivedRows"
                | "rowsPublished"
                | "skippedRows"
        ) {
            continue;
        }
        let bound = counter.name().as_str().len() + 24;
        if counters.len() == OPERATOR_COUNTER_BUDGET || bound > *remaining_bytes {
            truncated = true;
            break;
        }
        *remaining_bytes -= bound;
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
    pub(crate) fn register_instance(&self) {
        self.instances
            .lock()
            .expect("operator instances")
            .get_or_insert_with(Vec::new);
    }

    pub(crate) fn observe_instance(&self, sample: novarocks_memory::MemoryTrackingObservation) {
        self.instances
            .lock()
            .expect("operator instances")
            .as_mut()
            .expect("registered operator instance")
            .push(sample);
    }

    pub(crate) fn input_rows(&self, rows: u64) {
        self.input.add(rows);
    }

    pub(crate) fn output_rows(&self, rows: u64) {
        self.output.add(rows);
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

    fn snapshot(&self, node: i32, label: SafeDetail) -> OperatorStats {
        let mut row = OperatorStats::new(node, label);
        if let Some(instances) = self.instances.lock().expect("operator instances").as_ref() {
            let peak = instances
                .iter()
                .map(|scope| scope.peak_bytes())
                .max()
                .unwrap_or(0);
            row = row.with_peak_memory_bytes(peak);
        }
        if let Ok(Some(value)) = self.input.final_value() {
            row = row.with_input_rows(value);
        }
        if let Ok(Some(value)) = self.output.final_value() {
            row = row.with_output_rows(value);
        }
        let mut metrics = Vec::new();
        let mut unavailable = false;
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
mod tests {
    use super::*;

    #[test]
    fn memory_samples_integrate_known_intervals_and_preserve_absent_current() {
        let now = Instant::now();
        let mut samples = MemorySamples::default();
        let initial = samples.sample(now, Some(8), 8);
        let later = samples.sample(now + std::time::Duration::from_millis(2), Some(4), 10);
        let missing = samples.sample(now + std::time::Duration::from_millis(4), None, 10);
        let resumed = samples.sample(now + std::time::Duration::from_millis(6), Some(1), 10);
        assert_eq!(initial.cumulative_user_memory_byte_millis(), Some(0.0));
        assert_eq!(later.cumulative_user_memory_byte_millis(), Some(12.0));
        assert_eq!(missing.memory_reservation_bytes(), None);
        assert_eq!(missing.cumulative_user_memory_byte_millis(), Some(12.0));
        assert_eq!(resumed.cumulative_user_memory_byte_millis(), Some(12.0));
        assert_eq!(resumed.peak_memory_reservation_bytes(), Some(10));
    }

    fn counter(name: &str, value: i64) -> OperatorCounter {
        OperatorCounter::new(SafeDetail::new(name).unwrap(), value)
    }

    #[test]
    fn profile_diagnostics_cannot_replace_actual_operator_measurements() {
        let task = TaskExecutionMeasurements::default();
        let reader = task.scan_reader_measurement(2).unwrap();
        let first = task.driver_operator(2, "scan", "ScanSource").unwrap();
        let second = task.driver_operator(2, "scan", "ScanSource").unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(Arc::ptr_eq(&first, &reader));
        reader.reader_opened();
        first.output_rows(2);
        second.output_rows(7);

        let (without_profile, _) = task.operator_snapshot();
        task.attach_profile_diagnostics(vec![
            OperatorStats::new(2, SafeDetail::new("ScanSource").unwrap())
                .with_rows(99, 99)
                .with_lane_inputs(novarocks_execution_types::LaneInputStats::NotApplicable)
                .with_peak_memory_bytes(99)
                .with_counters(vec![
                    counter("readerOpens", 99),
                    counter("ConnectorWholeFilesPruned", 3),
                ]),
        ]);
        let (with_profile, truncated) = task.operator_snapshot();
        assert!(!truncated);
        assert_eq!(without_profile[0].lane_inputs(), None);
        assert_eq!(
            with_profile[0].lane_inputs(),
            Some(novarocks_execution_types::LaneInputStats::NotApplicable)
        );
        assert_eq!(without_profile[0].input_rows(), Some(0));
        assert_eq!(
            with_profile[0].peak_memory_bytes(),
            without_profile[0].peak_memory_bytes()
        );
        assert_eq!(without_profile[0].output_rows(), Some(9));
        assert_eq!(
            with_profile[0].input_rows(),
            without_profile[0].input_rows()
        );
        assert_eq!(
            with_profile[0].output_rows(),
            without_profile[0].output_rows()
        );
        assert_eq!(
            with_profile[0].counters(),
            &[
                counter("ConnectorWholeFilesPruned", 3),
                counter("readerCloses", 0),
                counter("readerOpens", 1),
            ]
        );
    }

    #[test]
    fn auxiliary_registration_cannot_invent_an_instance_peak() {
        let task = TaskExecutionMeasurements::default();
        task.receiver_measurement(1).unwrap().received_rows(7);
        task.register_profile_operator(&crate::runtime::profile::CompiledOperatorProfile {
            label: "profile".to_owned(),
            sources: Box::from([novarocks_local_program::DiagnosticSourceNodeId::new(2)]),
        });
        task.attach_profile_diagnostics(vec![
            OperatorStats::new(2, SafeDetail::new("profile").unwrap()).with_peak_memory_bytes(12),
        ]);
        let (rows, truncated) = task.operator_snapshot();
        assert!(!truncated);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.peak_memory_bytes().is_none()));
    }

    #[test]
    fn counter_clipping_preserves_the_independently_measured_peak() {
        let sample =
            OperatorStats::new(1, SafeDetail::new("scan").unwrap()).with_peak_memory_bytes(64);
        let diagnostics = OperatorStats::new(1, SafeDetail::new("scan").unwrap())
            .with_peak_memory_bytes(128)
            .with_lane_inputs(novarocks_execution_types::LaneInputStats::single(7))
            .with_counters(vec![counter("optional", 7)]);
        let mut remaining = 0;
        let actual = attach_diagnostics(sample, &diagnostics, &mut remaining);
        assert_eq!(actual.peak_memory_bytes(), Some(64));
        assert_eq!(actual.lane_inputs(), diagnostics.lane_inputs());
        assert!(actual.counters().is_empty());
        assert!(actual.counters_truncated());
    }

    #[test]
    fn bounded_operator_inventory_keeps_the_stable_prefix_and_reports_missing_metrics() {
        let task = TaskExecutionMeasurements::default();
        for node in (1..=FINAL_TASK_INFO_MAX_OPERATORS as i32).rev() {
            task.driver_operator(node, "scan", "scan").unwrap();
        }
        let reader = task.receiver_measurement(0).unwrap();
        reader.received_rows(u64::MAX);
        reader.received_rows(1);
        let (rows, truncated) = task.operator_snapshot();
        assert!(truncated);
        assert_eq!(rows.len(), FINAL_TASK_INFO_MAX_OPERATORS);
        assert_eq!(rows[0].plan_node_id(), 0);
        assert!(rows[0].counters_truncated());
        assert!(rows[0].counters().is_empty());
        assert_eq!(
            rows.last().unwrap().plan_node_id(),
            FINAL_TASK_INFO_MAX_OPERATORS as i32 - 1
        );
    }
}

#[cfg(test)]
mod instance_tests;
