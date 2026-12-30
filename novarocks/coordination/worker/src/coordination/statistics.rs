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

//! One overwriteable sample per Task. The inbox carries only an edge-triggered
//! wakeup. The terminal owner also sees the most recent unsent operator sample.

use super::message::{NodeMessage, Sender};
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatisticsSubmission {
    Pending,
    Sealed,
}

use novarocks_execution_types::{
    DriverStats, OperatorStats, SplitProgressSnapshot, TaskDiagnostics, TaskExecutionCounters,
    TaskIdentity, TaskResourceFacts,
};
use novarocks_worker_decisions::node_execution::{Statistics, TerminalStatistics};
use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

type SplitSampler = Arc<dyn Fn() -> SplitProgressSnapshot + Send + Sync>;

// Split and memory sampling can call other owners. Do that work without
// the producer lock and defer reading cumulative counters until acceptance.
struct PendingExecution {
    ordinal: u64,
    split_progress: SplitProgressSnapshot,
    memory: Option<TaskResourceFacts>,
}

#[derive(Clone, Eq, PartialEq)]
struct ExecutionSample {
    split_progress: SplitProgressSnapshot,
    counters: TaskExecutionCounters,
    memory: Option<TaskResourceFacts>,
}

#[derive(Default)]
struct State {
    split_sampler: Option<SplitSampler>,
    initialized: bool,
    latest_operators: Option<Arc<TerminalStatistics>>,
    latest_execution: Option<ExecutionSample>,
    info_source: Option<Arc<dyn TaskInfoSource>>,
    // Kept after the seal for the terminal status.
    latest_diagnostics: Option<TaskDiagnostics>,
    pending_diagnostics: bool,
    pending_operators: bool,
    pending_execution: bool,
    sealed: bool,
    // Samplers can overlap. A slow return must not regress queue progress.
    issued: u64,
    applied: u64,
}

impl State {
    fn pending(&self) -> bool {
        self.pending_operators || self.pending_execution || self.pending_diagnostics
    }
}

/// Observations from the original execution. They cannot stop or complete it.
pub trait TaskMeasurements: Send + Sync {
    fn observes_memory(&self) -> bool;
    fn sample_memory(&self) -> Option<TaskResourceFacts>;
    fn snapshot(&self) -> TaskExecutionCounters;
}

/// Read on demand for one viewer. A finished driver counts only in the
/// operators, so both parts must come from one moment. The source must not own
/// the statistics producer it is bound to.
pub trait TaskInfoSource: Send + Sync {
    fn details(&self) -> (Vec<OperatorStats>, Vec<DriverStats>);
}

#[cfg(novarocks_dev_controls)]
pub(super) struct IdleMeasurements;
#[cfg(novarocks_dev_controls)]
impl TaskMeasurements for IdleMeasurements {
    fn observes_memory(&self) -> bool {
        false
    }
    fn sample_memory(&self) -> Option<TaskResourceFacts> {
        None
    }
    fn snapshot(&self) -> TaskExecutionCounters {
        TaskExecutionCounters::no_work()
    }
}

/// Bind the execution's counters once, before queue admission.
pub struct TaskStatisticsRegistration {
    pub(super) task: TaskIdentity,
    pub(super) sender: Arc<Sender>,
    pub(super) info_update_interval: Duration,
}

impl TaskStatisticsRegistration {
    /// How often the coordinator wants new diagnostics of a running Task.
    pub fn info_update_interval(&self) -> Duration {
        self.info_update_interval
    }

    pub fn bind(
        self,
        measurements: Arc<dyn TaskMeasurements>,
    ) -> (TaskStatisticsProducer, TaskStatisticsFinalizer) {
        TaskStatisticsProducer::new(self.task, self.sender, measurements)
    }
}

struct Producer {
    task: TaskIdentity,
    sender: Arc<Sender>,
    measurements: Arc<dyn TaskMeasurements>,
    state: Mutex<State>,
}

// Design: ADR-0416 (docs/adr/ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)
#[derive(Clone)]
pub struct TaskStatisticsProducer(Arc<Producer>);

#[must_use = "Transfer the statistics finalizer to the terminal owner"]
pub struct TaskStatisticsFinalizer {
    producer: TaskStatisticsProducer,
}

impl TaskStatisticsProducer {
    pub(crate) fn new(
        task: TaskIdentity,
        sender: Arc<Sender>,
        measurements: Arc<dyn TaskMeasurements>,
    ) -> (Self, TaskStatisticsFinalizer) {
        let producer = Self(Arc::new(Producer {
            task,
            sender,
            measurements,
            state: Mutex::default(),
        }));
        let finalizer = TaskStatisticsFinalizer {
            producer: producer.clone(),
        };
        (producer, finalizer)
    }

    pub fn identity(&self) -> TaskIdentity {
        self.0.task
    }

    pub fn bind_split_sampler(
        &self,
        sampler: impl Fn() -> SplitProgressSnapshot + Send + Sync + 'static,
    ) {
        let mut state = self.0.state.lock().expect("Task statistics");
        assert!(!state.initialized && state.split_sampler.is_none() && !state.sealed);
        state.split_sampler = Some(Arc::new(sampler));
    }

    pub fn bind_info_source(&self, source: Arc<dyn TaskInfoSource>) {
        let mut state = self.0.state.lock().expect("Task statistics");
        assert!(state.info_source.is_none());
        state.info_source = Some(source);
    }

    pub(super) fn details(&self) -> (Vec<OperatorStats>, Vec<DriverStats>) {
        let source = {
            let state = self.0.state.lock().expect("Task statistics");
            state.info_source.clone()
        };
        source.map(|source| source.details()).unwrap_or_default()
    }

    /// The writer fills in when the Task was accepted and when it ended.
    /// The last sample before the seal reaches the terminal status.
    pub fn submit_diagnostics(&self, sample: TaskDiagnostics) -> StatisticsSubmission {
        let mut state = self.0.state.lock().expect("Task statistics");
        if state.sealed {
            return StatisticsSubmission::Sealed;
        }
        let was_empty = !state.pending();
        if state.latest_diagnostics.replace(sample) != Some(sample) {
            state.pending_diagnostics = true;
        }
        let notify = was_empty && state.pending();
        drop(state);
        self.notify(notify)
    }

    pub(super) fn latest_diagnostics(&self) -> Option<TaskDiagnostics> {
        self.0
            .state
            .lock()
            .expect("Task statistics")
            .latest_diagnostics
    }

    pub(crate) fn initial_split_progress(&self) -> SplitProgressSnapshot {
        let sampler = {
            let mut state = self.0.state.lock().expect("Task statistics");
            state.initialized = true;
            state.split_sampler.clone()
        };
        sampler.map(|sample| sample()).unwrap_or_default()
    }

    pub(super) fn counters(&self) -> TaskExecutionCounters {
        self.0.measurements.snapshot()
    }

    pub fn memory_sampler(&self) -> Option<TaskMemorySampler> {
        (self.0.measurements.observes_memory()
            || self
                .0
                .state
                .lock()
                .expect("Task statistics")
                .split_sampler
                .is_some())
        .then(|| TaskMemorySampler(Arc::downgrade(&self.0)))
    }

    pub fn submit(&self, snapshot: TerminalStatistics) -> StatisticsSubmission {
        self.record(Some(snapshot), None)
    }

    /// A split can leave the queue without producing any rows or counters.
    pub fn sample_execution(&self, operators: Option<TerminalStatistics>) -> StatisticsSubmission {
        let Some(pending) = self.collect_execution() else {
            return StatisticsSubmission::Sealed;
        };
        self.record(operators, Some(pending))
    }

    fn collect_execution(&self) -> Option<PendingExecution> {
        let (ordinal, sampler) = {
            let mut state = self.0.state.lock().expect("Task statistics");
            if state.sealed {
                return None;
            }
            state.issued = state
                .issued
                .checked_add(1)
                .expect("Task sampling ordinal exhausted");
            (
                state.issued,
                if state.initialized {
                    state.split_sampler.clone()
                } else {
                    None
                },
            )
        };
        Some(PendingExecution {
            ordinal,
            split_progress: sampler.map(|sample| sample()).unwrap_or_default(),
            memory: self.0.measurements.sample_memory(),
        })
    }

    fn record(
        &self,
        operators: Option<TerminalStatistics>,
        mut execution: Option<PendingExecution>,
    ) -> StatisticsSubmission {
        let mut state = self.0.state.lock().expect("Task statistics");
        if state.sealed {
            return StatisticsSubmission::Sealed;
        }
        let was_empty = !state.pending();
        let mut discarded = None;
        if let Some(pending) = execution.take_if(|pending| pending.ordinal > state.applied) {
            // Two samplers can finish collecting in either order. The short
            // counters lock never calls back into this producer.
            let sample = ExecutionSample {
                split_progress: pending.split_progress,
                counters: self.0.measurements.snapshot(),
                memory: pending.memory,
            };
            state.applied = pending.ordinal;
            discarded = if state.latest_execution.as_ref() != Some(&sample) {
                state.pending_execution = true;
                state.latest_execution.replace(sample)
            } else {
                Some(sample)
            };
        }
        let previous = operators.and_then(|mut snapshot| {
            snapshot.truncated |= state
                .latest_operators
                .as_ref()
                .is_some_and(|old| old.truncated);
            state.pending_operators = true;
            state.latest_operators.replace(Arc::new(snapshot))
        });
        let notify = was_empty && state.pending();
        drop(state);
        drop((previous, discarded, execution));
        self.notify(notify)
    }

    fn notify(&self, needed: bool) -> StatisticsSubmission {
        if needed
            && self
                .0
                .sender
                .send(NodeMessage::SnapshotReady {
                    task: self.identity(),
                })
                .is_err()
        {
            self.0.state.lock().expect("Task statistics").sealed = true;
            return StatisticsSubmission::Sealed;
        }
        StatisticsSubmission::Pending
    }

    /// A notification can race the terminal seal, which already took the
    /// latest sample for the execution outcome.
    pub(crate) fn take(&self) -> Option<Statistics> {
        let (execution, operators, diagnostics) = {
            let mut state = self.0.state.lock().expect("Task statistics");
            if !state.pending() {
                return None;
            }
            let execution = if state.pending_execution {
                state.latest_execution.clone()
            } else {
                None
            };
            let operators = if state.pending_operators {
                state.latest_operators.clone()
            } else {
                None
            };
            let diagnostics = if state.pending_diagnostics {
                state.latest_diagnostics
            } else {
                None
            };
            state.pending_execution = false;
            state.pending_operators = false;
            state.pending_diagnostics = false;
            (execution, operators, diagnostics)
        };
        let mut statistics = Statistics {
            operators: operators.as_deref().cloned(),
            diagnostics,
            ..Default::default()
        };
        if let Some(sample) = execution {
            statistics.split_progress = sample.split_progress;
            statistics.counters = Some(sample.counters);
            statistics.memory = sample.memory;
        }
        Some(statistics)
    }

    fn seal(
        &self,
        final_snapshot: Option<TerminalStatistics>,
    ) -> (
        Option<TerminalStatistics>,
        Option<TaskResourceFacts>,
        SplitProgressSnapshot,
        TaskExecutionCounters,
    ) {
        let (latest, sampler) = {
            let mut state = self.0.state.lock().expect("Task statistics");
            state.sealed = true;
            state.pending_operators = false;
            state.pending_execution = false;
            state.pending_diagnostics = false;
            (state.latest_operators.take(), state.split_sampler.take())
        };
        let operators = match final_snapshot {
            Some(mut snapshot) => {
                snapshot.truncated |= latest.is_some_and(|old| old.truncated);
                Some(snapshot)
            }
            None => latest.map(Arc::unwrap_or_clone),
        };
        (
            operators,
            self.0.measurements.sample_memory(),
            sampler.map(|sample| sample()).unwrap_or_default(),
            self.counters(),
        )
    }
}

impl TaskStatisticsFinalizer {
    pub fn identity(&self) -> TaskIdentity {
        self.producer.identity()
    }

    pub fn seal_for_terminal(
        self,
        final_snapshot: Option<TerminalStatistics>,
    ) -> Option<TerminalStatistics> {
        self.producer.seal(final_snapshot).0
    }

    pub fn seal_execution(
        self,
        snapshot: TerminalStatistics,
    ) -> (
        Option<TerminalStatistics>,
        Option<TaskResourceFacts>,
        SplitProgressSnapshot,
        TaskExecutionCounters,
    ) {
        self.producer.seal(Some(snapshot))
    }
}

#[derive(Clone)]
pub struct TaskMemorySampler(Weak<Producer>);

impl TaskMemorySampler {
    pub fn sample(&self) {
        if let Some(producer) = self.0.upgrade() {
            TaskStatisticsProducer(producer).sample_execution(None);
        }
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[derive(Default)]
pub(super) struct TestMeasurements(std::sync::atomic::AtomicU64);
#[cfg(test)]
impl TestMeasurements {
    pub(super) fn advance(&self, amount: u64) {
        self.0
            .fetch_add(amount, std::sync::atomic::Ordering::SeqCst);
    }
}
#[cfg(test)]
impl TaskMeasurements for TestMeasurements {
    fn observes_memory(&self) -> bool {
        false
    }
    fn sample_memory(&self) -> Option<TaskResourceFacts> {
        None
    }
    fn snapshot(&self) -> TaskExecutionCounters {
        let v = Some(self.0.load(std::sync::atomic::Ordering::SeqCst));
        TaskExecutionCounters {
            cpu_time_nanos: v,
            physical_input_bytes: v,
            ..TaskExecutionCounters::no_work()
        }
    }
}
