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

use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};

// Match the Worker's original metric publication cadence. Sampling is
// best-effort and stays independent of the user-selected profile cadence.
const SAMPLE_INTERVAL_NS: i64 = 100_000_000;

use novarocks_execution_contract::TaskExecutionCounters;
use novarocks_spi::connector::ConnectorIoBytes;

pub struct TaskExecutionMeasurements {
    counters: Mutex<TaskExecutionCounters>,
    physical_input: ConnectorIoBytes,
    physical_written: ConnectorIoBytes,
    last_sample_ns: AtomicI64,
}

impl Default for TaskExecutionMeasurements {
    fn default() -> Self {
        Self {
            counters: Mutex::new(TaskExecutionCounters::no_work()),
            physical_input: ConnectorIoBytes::default(),
            physical_written: ConnectorIoBytes::default(),
            last_sample_ns: AtomicI64::new(-SAMPLE_INTERVAL_NS),
        }
    }
}

impl TaskExecutionMeasurements {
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
        let mut counters = *self.counters.lock().expect("Task execution counters");
        counters.physical_input_bytes = self.physical_input.snapshot();
        counters.physical_written_bytes = self.physical_written.snapshot();
        counters
    }

    pub(crate) fn driver_created(&self) {
        let mut counters = self.counters.lock().expect("Task driver counters");
        counters.total_drivers = counters
            .total_drivers
            .and_then(|total| total.checked_add(1));
    }

    pub(crate) fn driver_queued(&self) {
        let mut counters = self.counters.lock().expect("Task driver counters");
        counters.queued_drivers = counters
            .queued_drivers
            .and_then(|queued| queued.checked_add(1));
    }

    pub(crate) fn driver_started(&self, was_queued: bool) {
        let mut counters = self.counters.lock().expect("Task driver counters");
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
        let mut counters = self.counters.lock().expect("Task driver counters");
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

    pub(crate) fn record_input_rows(&self, rows: u64) {
        let mut counters = self.counters.lock().expect("Task input counters");
        counters.processed_rows = counters
            .processed_rows
            .and_then(|total| total.checked_add(rows));
    }

    pub fn record_exchange_bytes(&self, bytes: u64) {
        let mut counters = self.counters.lock().expect("Task input counters");
        counters.internal_network_input_bytes = counters
            .internal_network_input_bytes
            .and_then(|total| total.checked_add(bytes));
    }
}
