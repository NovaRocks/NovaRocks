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
//! What every driver and operator instance of one Task did.
//!
//! A registered driver keeps its own readings. When it retires, its share
//! moves into the totals of each position under the same lock every reader
//! takes, so no reading counts a share twice or misses it.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use novarocks_execution_types::{
    DriverStats, OperatorPosition, OperatorStats, OperatorTime, OperatorTimes, SafeDetail,
    UnixMillis,
};

use super::{Counter, DataVolume, TaskExecutionMeasurements};

/// How the widths of one Task shape its pipelines. Tasks of the same stage may
/// differ, and a local pipeline number then names different work.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum PipelineShape {
    /// One compute driver, and no scan with several drivers.
    Serial,
    /// One compute driver behind at least one scan with several drivers.
    ParallelScan,
    /// Several compute drivers. Every scan hands its rows to them.
    ParallelCompute,
}

impl PipelineShape {
    pub(crate) fn of(compute_width: i32, parallel_scan: bool) -> Self {
        if compute_width > 1 {
            Self::ParallelCompute
        } else if parallel_scan {
            Self::ParallelScan
        } else {
            Self::Serial
        }
    }

    /// The number diagnostics show for a pipeline this worker built. Equal
    /// numbers in one stage name the same place in equally shaped Tasks.
    pub(crate) fn pipeline_id(self, local: i32) -> u64 {
        let shape = match self {
            Self::Serial => 0,
            Self::ParallelScan => 1,
            Self::ParallelCompute => 2,
        };
        u64::try_from(local).expect("a local pipeline number is not negative") * 4 + shape
    }
}

/// The kind of call one step of an operator belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum OperatorCall {
    AddInput,
    GetOutput,
    Finish,
}

/// Thread CPU and elapsed time read at the boundaries of consecutive operator
/// calls. It never outlives the turn that started it.
pub(crate) struct CallClock {
    wall: Instant,
    cpu: Option<Duration>,
}

impl CallClock {
    pub(crate) fn start(task: &TaskExecutionMeasurements) -> Self {
        Self {
            wall: Instant::now(),
            cpu: task.operator_cpu(),
        }
    }

    /// The time since the previous boundary. This one starts the next call.
    pub(crate) fn lap(&mut self, task: &TaskExecutionMeasurements) -> OperatorTime {
        let now = Self::start(task);
        let time = OperatorTime {
            cpu: now
                .cpu
                .zip(self.cpu)
                .map_or(Duration::ZERO, |(now, start)| now.saturating_sub(start)),
            wall: now.wall.saturating_duration_since(self.wall),
        };
        *self = now;
        time
    }
}

#[derive(Default)]
struct Nanos(AtomicU64);

impl Nanos {
    fn add(&self, amount: Duration) {
        super::add_nanos(&self.0, amount);
    }

    fn get(&self) -> Duration {
        Duration::from_nanos(self.0.load(Ordering::Relaxed))
    }
}

#[derive(Default)]
struct CallTime {
    cpu: Nanos,
    wall: Nanos,
}

impl CallTime {
    fn get(&self) -> OperatorTime {
        OperatorTime {
            cpu: self.cpu.get(),
            wall: self.wall.get(),
        }
    }
}

#[derive(Default)]
struct Volume {
    rows: Counter,
    bytes: Counter,
}

impl Volume {
    fn enable(&self) {
        self.rows.enable();
        self.bytes.enable();
    }

    fn add(&self, volume: DataVolume) {
        self.rows.add(volume.rows);
        self.bytes.add(volume.bytes);
    }

    fn get(&self) -> VolumeTotal {
        VolumeTotal {
            rows: self.rows.final_value().ok().flatten(),
            bytes: self.bytes.final_value().ok().flatten(),
        }
    }
}

/// An absent side was not observed, or no longer fits its counter.
#[derive(Clone, Copy, Default)]
struct VolumeTotal {
    rows: Option<u64>,
    bytes: Option<u64>,
}

impl VolumeTotal {
    fn plus(self, other: Self) -> Self {
        let sum = |a: Option<u64>, b: Option<u64>| a?.checked_add(b?);
        Self {
            rows: sum(self.rows, other.rows),
            bytes: sum(self.bytes, other.bytes),
        }
    }
}

/// One operator of the built pipelines, shared by all its instances.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct OperatorKey {
    pub(super) node: i32,
    pub(super) label: SafeDetail,
    pub(super) position: OperatorPosition,
}

/// One operator on one driver.
pub(crate) struct OperatorInstanceMeasurement {
    key: OperatorKey,
    /// The label the requested profile files this operator under.
    profile_label: SafeDetail,
    local_handoff: bool,
    input: Volume,
    output: Volume,
    add_input: CallTime,
    get_output: CallTime,
    finish: CallTime,
    blocked: Nanos,
    memory: Mutex<Option<Vec<novarocks_memory::MemoryTrackingObservation>>>,
}

impl OperatorInstanceMeasurement {
    pub(crate) fn register_memory(&self) {
        self.memory
            .lock()
            .expect("operator instance memory")
            .get_or_insert_with(Vec::new);
    }

    pub(crate) fn observe_memory(&self, sample: novarocks_memory::MemoryTrackingObservation) {
        self.memory
            .lock()
            .expect("operator instance memory")
            .as_mut()
            .expect("registered operator instance")
            .push(sample);
    }

    pub(crate) fn record_input(&self, volume: DataVolume) {
        self.input.add(volume);
    }

    pub(crate) fn record_output(&self, volume: DataVolume) {
        self.output.add(volume);
    }

    pub(crate) fn record_call(&self, call: OperatorCall, time: OperatorTime) {
        let total = match call {
            OperatorCall::AddInput => &self.add_input,
            OperatorCall::GetOutput => &self.get_output,
            OperatorCall::Finish => &self.finish,
        };
        total.cpu.add(time.cpu);
        total.wall.add(time.wall);
    }

    /// `open` is the part of a wait which has not ended.
    fn totals(&self, open: OperatorTimes) -> OperatorTotals {
        let peak = self
            .memory
            .lock()
            .expect("operator instance memory")
            .as_ref()
            .map(|scopes| {
                scopes
                    .iter()
                    .map(|scope| scope.peak_bytes())
                    .max()
                    .unwrap_or(0)
            });
        OperatorTotals {
            profile_label: self.profile_label.clone(),
            local_handoff: self.local_handoff,
            instances: 1,
            input: self.input.get(),
            output: self.output.get(),
            times: OperatorTimes {
                add_input: self.add_input.get(),
                get_output: self.get_output.get(),
                finish: self.finish.get(),
                blocked: self.blocked.get(),
            }
            .plus(open),
            peak_memory_bytes: peak,
        }
    }
}

#[derive(Clone)]
pub(super) struct OperatorTotals {
    pub(super) profile_label: SafeDetail,
    local_handoff: bool,
    instances: u64,
    input: VolumeTotal,
    output: VolumeTotal,
    times: OperatorTimes,
    peak_memory_bytes: Option<u64>,
}

impl OperatorTotals {
    fn plus(self, other: Self) -> Self {
        Self {
            profile_label: self.profile_label,
            local_handoff: self.local_handoff,
            instances: self.instances + other.instances,
            input: self.input.plus(other.input),
            output: self.output.plus(other.output),
            times: self.times.plus(other.times),
            // The peaks of two instances need not be simultaneous.
            peak_memory_bytes: self.peak_memory_bytes.max(other.peak_memory_bytes),
        }
    }

    pub(super) fn row(&self, key: &OperatorKey) -> OperatorStats {
        let mut row = OperatorStats::new(key.node, key.label.clone())
            .with_position(key.position)
            .with_local_handoff(self.local_handoff)
            .with_instances(self.instances)
            .with_times(self.times);
        if let Some(rows) = self.input.rows {
            row = row.with_input_rows(rows);
        }
        if let Some(bytes) = self.input.bytes {
            row = row.with_input_bytes(bytes);
        }
        if let Some(rows) = self.output.rows {
            row = row.with_output_rows(rows);
        }
        if let Some(bytes) = self.output.bytes {
            row = row.with_output_bytes(bytes);
        }
        if let Some(peak) = self.peak_memory_bytes {
            row = row.with_peak_memory_bytes(peak);
        }
        row
    }
}

/// What a parked driver waits for.
struct OpenWait {
    since: Instant,
    /// The first operator reads its current page. Only that read counts.
    page: bool,
    operators: Vec<Arc<OperatorInstanceMeasurement>>,
}

impl OpenWait {
    fn share(&self, elapsed: Duration) -> OperatorTimes {
        if self.page {
            OperatorTimes {
                get_output: OperatorTime {
                    cpu: Duration::ZERO,
                    wall: elapsed,
                },
                ..OperatorTimes::default()
            }
        } else {
            OperatorTimes {
                blocked: elapsed,
                ..OperatorTimes::default()
            }
        }
    }
}

/// One driver of the Task, from preparation until it leaves.
pub(crate) struct DriverMeasurement {
    id: i32,
    pipeline_id: u64,
    started_at: OnceLock<UnixMillis>,
    cpu: Nanos,
    scheduled: Nanos,
    blocked: Nanos,
    operators: Mutex<Vec<Arc<OperatorInstanceMeasurement>>>,
    wait: Mutex<Option<OpenWait>>,
}

impl DriverMeasurement {
    fn new(id: i32, pipeline_id: u64) -> Self {
        Self {
            id,
            pipeline_id,
            started_at: OnceLock::new(),
            cpu: Nanos::default(),
            scheduled: Nanos::default(),
            blocked: Nanos::default(),
            operators: Mutex::default(),
            wait: Mutex::default(),
        }
    }

    /// `index` is the place of the factory in its pipeline, whether or not
    /// the factories before it are measured. `local_handoff` marks the end of
    /// a pipeline that only feeds another pipeline of this Task.
    pub(crate) fn add_operator(
        &self,
        index: usize,
        node: i32,
        name: &str,
        profile_name: &str,
        local_handoff: bool,
    ) -> Option<Arc<OperatorInstanceMeasurement>> {
        let label = SafeDetail::truncating(name);
        let instance = Arc::new(OperatorInstanceMeasurement {
            key: OperatorKey {
                node,
                label,
                position: OperatorPosition {
                    pipeline_id: self.pipeline_id,
                    operator_id: u32::try_from(index).ok()?,
                },
            },
            profile_label: SafeDetail::truncating(profile_name),
            local_handoff,
            input: Volume::default(),
            output: Volume::default(),
            add_input: CallTime::default(),
            get_output: CallTime::default(),
            finish: CallTime::default(),
            blocked: Nanos::default(),
            memory: Mutex::default(),
        });
        instance.input.enable();
        instance.output.enable();
        self.operators
            .lock()
            .expect("driver operators")
            .push(Arc::clone(&instance));
        Some(instance)
    }

    /// One synchronous run on an execution thread.
    pub(crate) fn record_run(&self, time: OperatorTime) {
        self.cpu.add(time.cpu);
        self.scheduled.add(time.wall);
    }

    fn stats(&self, now: Instant) -> DriverStats {
        let wait = self.wait.lock().expect("driver wait");
        let open = wait
            .as_ref()
            .map(|wait| (wait, now.saturating_duration_since(wait.since)));
        let (scheduled, blocked) = match open {
            Some((wait, elapsed)) if wait.page => (elapsed, Duration::ZERO),
            Some((_, elapsed)) => (Duration::ZERO, elapsed),
            None => (Duration::ZERO, Duration::ZERO),
        };
        DriverStats {
            pipeline_id: self.pipeline_id,
            started_at: self.started_at.get().copied(),
            cpu: self.cpu.get(),
            scheduled: self.scheduled.get().saturating_add(scheduled),
            blocked: self.blocked.get().saturating_add(blocked),
            operators: self
                .totals(open)
                .into_iter()
                .map(|(key, totals)| totals.row(&key))
                .collect(),
        }
    }

    fn totals(&self, open: Option<(&OpenWait, Duration)>) -> Vec<(OperatorKey, OperatorTotals)> {
        let operators = self.operators.lock().expect("driver operators").clone();
        operators
            .into_iter()
            .map(|instance| {
                let share = open
                    .filter(|(wait, _)| wait.operators.iter().any(|op| Arc::ptr_eq(op, &instance)))
                    .map_or_else(OperatorTimes::default, |(wait, elapsed)| {
                        wait.share(elapsed)
                    });
                (instance.key.clone(), instance.totals(share))
            })
            .collect()
    }

    fn current(&self, now: Instant) -> Vec<(OperatorKey, OperatorTotals)> {
        let wait = self.wait.lock().expect("driver wait");
        self.totals(
            wait.as_ref()
                .map(|wait| (wait, now.saturating_duration_since(wait.since))),
        )
    }
}

/// Drivers which are still registered beside the totals of those that left.
#[derive(Default)]
pub(super) struct DriverInventory {
    registered: BTreeMap<i32, Arc<DriverMeasurement>>,
    completed: BTreeMap<OperatorKey, OperatorTotals>,
}

impl DriverInventory {
    pub(super) fn totals(&self) -> BTreeMap<OperatorKey, OperatorTotals> {
        let mut totals = self.completed.clone();
        let now = Instant::now();
        for driver in self.registered.values() {
            for (key, share) in driver.current(now) {
                add(&mut totals, key, share);
            }
        }
        totals
    }

    pub(super) fn drivers(&self) -> Vec<DriverStats> {
        let now = Instant::now();
        self.registered
            .values()
            .map(|driver| driver.stats(now))
            .collect()
    }
}

fn add(
    totals: &mut BTreeMap<OperatorKey, OperatorTotals>,
    key: OperatorKey,
    share: OperatorTotals,
) {
    use std::collections::btree_map::Entry;
    match totals.entry(key) {
        Entry::Vacant(entry) => {
            entry.insert(share);
        }
        Entry::Occupied(mut entry) => {
            let total = entry.get().clone().plus(share);
            entry.insert(total);
        }
    }
}

/// The wall clock times a person reads. Only the first start of each driver
/// and the end of a started one move them.
#[derive(Default)]
pub(super) struct Timeline {
    /// The Task got as far as an execution context.
    built: bool,
    pub(super) first_start_at: Option<UnixMillis>,
    pub(super) last_start_at: Option<UnixMillis>,
    pub(super) last_end_at: Option<UnixMillis>,
}

/// Blocked time over all drivers, readable while some of them still wait.
pub(super) struct BlockedTotal {
    origin: Instant,
    closed: Duration,
    open: u32,
    /// Sum of the start offsets of the open waits.
    open_since: Duration,
}

impl Default for BlockedTotal {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            closed: Duration::ZERO,
            open: 0,
            open_since: Duration::ZERO,
        }
    }
}

impl BlockedTotal {
    fn begin(&mut self, since: Instant) {
        self.open += 1;
        self.open_since += since.saturating_duration_since(self.origin);
    }

    fn end(&mut self, since: Instant, elapsed: Duration) {
        self.open -= 1;
        self.open_since -= since.saturating_duration_since(self.origin);
        self.closed = self.closed.saturating_add(elapsed);
    }

    pub(super) fn at(&self, now: Instant) -> Duration {
        let open = now
            .saturating_duration_since(self.origin)
            .saturating_mul(self.open)
            .saturating_sub(self.open_since);
        self.closed.saturating_add(open)
    }
}

fn unix_now() -> UnixMillis {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    UnixMillis(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX))
}

impl TaskExecutionMeasurements {
    /// The Task owns an execution context from here on, even if none of its
    /// drivers ever starts.
    pub(crate) fn execution_context_built(&self) {
        self.timeline.lock().expect("Task timeline").built = true;
    }

    /// The execution stopped for good. A context whose drivers never started,
    /// or never finished one, takes that moment for what is missing.
    pub fn settle_timeline(&self) {
        self.settle_timeline_at(unix_now());
    }

    pub(super) fn settle_timeline_at(&self, ended_at: UnixMillis) {
        let mut timeline = self.timeline.lock().expect("Task timeline");
        if timeline.built {
            timeline.first_start_at.get_or_insert(ended_at);
            timeline.last_start_at.get_or_insert(ended_at);
            timeline.last_end_at.get_or_insert(ended_at);
        }
    }

    pub(crate) fn register_driver(&self, id: i32, pipeline_id: u64) -> Arc<DriverMeasurement> {
        let driver = Arc::new(DriverMeasurement::new(id, pipeline_id));
        self.drivers
            .lock()
            .expect("Task driver inventory")
            .registered
            .insert(id, Arc::clone(&driver));
        driver
    }

    /// The first run of a driver. Later runs of the same one do not count.
    pub(crate) fn driver_first_run(&self, driver: &DriverMeasurement) {
        self.driver_first_run_at(driver, unix_now());
    }

    pub(super) fn driver_first_run_at(&self, driver: &DriverMeasurement, at: UnixMillis) {
        if driver.started_at.set(at).is_err() {
            return;
        }
        let mut timeline = self.timeline.lock().expect("Task timeline");
        let first = timeline.first_start_at.map_or(at, |first| first.min(at));
        timeline.first_start_at = Some(first);
        timeline.last_start_at = timeline.last_start_at.max(Some(at));
    }

    /// The driver left. Its share moves into the totals exactly once.
    pub(crate) fn retire_driver(&self, driver: &DriverMeasurement) {
        self.retire_driver_at(driver, Instant::now(), unix_now());
    }

    pub(super) fn retire_driver_at(
        &self,
        driver: &DriverMeasurement,
        now: Instant,
        at: UnixMillis,
    ) {
        self.end_wait(driver, now);
        {
            let mut inventory = self.drivers.lock().expect("Task driver inventory");
            if inventory.registered.remove(&driver.id).is_none() {
                return;
            }
            for (key, share) in driver.totals(None) {
                add(&mut inventory.completed, key, share);
            }
        }
        if driver.started_at.get().is_some() {
            let mut timeline = self.timeline.lock().expect("Task timeline");
            timeline.last_end_at = timeline.last_end_at.max(Some(at));
        }
    }

    /// The driver parks because every operator in `operators` waits. With
    /// `page`, its source reads the current page and nothing is blocked.
    pub(crate) fn begin_wait(
        &self,
        driver: &DriverMeasurement,
        since: Instant,
        page: bool,
        operators: Vec<Arc<OperatorInstanceMeasurement>>,
    ) {
        let mut wait = driver.wait.lock().expect("driver wait");
        if wait.is_some() {
            return;
        }
        if !page {
            self.blocked.lock().expect("Task blocked time").begin(since);
        }
        *wait = Some(OpenWait {
            since,
            page,
            operators,
        });
    }

    /// The driver could continue, or stopped, at `at`. A wait ends once.
    pub(crate) fn end_wait(&self, driver: &DriverMeasurement, at: Instant) {
        let mut open = driver.wait.lock().expect("driver wait");
        let Some(wait) = open.take() else {
            return;
        };
        let elapsed = at.saturating_duration_since(wait.since);
        if wait.page {
            driver.scheduled.add(elapsed);
            self.add_scheduled_time(elapsed);
            for operator in &wait.operators {
                operator.get_output.wall.add(elapsed);
            }
        } else {
            driver.blocked.add(elapsed);
            self.blocked
                .lock()
                .expect("Task blocked time")
                .end(wait.since, elapsed);
            for operator in &wait.operators {
                operator.blocked.add(elapsed);
            }
        }
    }

    /// An instance outside any driver, for tests of a single operator.
    #[cfg(test)]
    pub(crate) fn operator_for_test(
        &self,
        node: i32,
        name: &str,
    ) -> Arc<OperatorInstanceMeasurement> {
        let id = i32::try_from(self.drivers.lock().unwrap().registered.len()).unwrap();
        self.register_driver(id, 0)
            .add_operator(0, node, name, name, false)
            .unwrap()
    }
}

#[cfg(test)]
mod tests;
