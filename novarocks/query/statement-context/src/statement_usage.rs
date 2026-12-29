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

//! Cumulative resource use across all executions of one statement generation.

use novarocks_query_admission::{Usage, UsageSource};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

// Design: ADR-0416 (docs/adr/ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)
#[derive(Default, Debug)]
struct Totals {
    cpu_time_nanos: AtomicU64,
    physical_input_bytes: AtomicU64,
}

/// Executions retain only the counters, independent of the statement's permit.
#[derive(Clone, Debug, Default)]
pub struct StatementUsageWriter(Arc<Totals>);

#[derive(Clone)]
pub struct StatementUsageReader(Arc<Totals>);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatementUsage {
    pub cpu_time_millis: u64,
    pub physical_input_bytes: u64,
}

impl StatementUsageWriter {
    pub fn new() -> Self {
        Self(Arc::default())
    }

    pub fn reader(&self) -> StatementUsageReader {
        StatementUsageReader(Arc::clone(&self.0))
    }

    /// Add validated deltas from a single Task. Only the statement sum saturates.
    pub fn add(&self, cpu_time_nanos: u64, physical_input_bytes: u64) {
        add_delta(&self.0.cpu_time_nanos, cpu_time_nanos);
        add_delta(&self.0.physical_input_bytes, physical_input_bytes);
    }
}

fn add_delta(counter: &AtomicU64, delta: u64) {
    if delta != 0 {
        counter.update(Ordering::Relaxed, Ordering::Relaxed, |total| {
            total.saturating_add(delta)
        });
    }
}

impl StatementUsageReader {
    /// The two totals advance independently and can reflect different instants.
    /// Round the whole statement once, without adding to a possibly saturated sum.
    pub fn read(&self) -> StatementUsage {
        let nanos = self.0.cpu_time_nanos.load(Ordering::Relaxed);
        StatementUsage {
            cpu_time_millis: nanos / 1_000_000 + u64::from(nanos % 1_000_000 >= 500_000),
            physical_input_bytes: self.0.physical_input_bytes.load(Ordering::Relaxed),
        }
    }
}

/// Standalone contexts with no associated executions. SQL submission uses
/// the original decision's reader, which also holds the execution set.
impl UsageSource for StatementUsageReader {
    fn memory_bytes(&self, _: &dyn Fn(i64, i64) -> u128) -> u128 {
        0
    }

    fn read_usage(&self) -> Usage {
        let totals = self.read();
        Usage {
            cpu_ms: totals.cpu_time_millis,
            physical_bytes: totals.physical_input_bytes,
        }
    }
}

#[cfg(test)]
mod tests;
