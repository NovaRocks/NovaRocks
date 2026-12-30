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

//! What the Tasks of one statement generation used, hold and wait for, across
//! all of its executions.

// Design: ADR-0465 (docs/adr/ADR-0465-describe-client-queries-from-facts-fixed-on-the-original-statement.md)
use novarocks_query_admission::{Usage, UsageSource};
use std::sync::{Arc, Mutex, MutexGuard};

/// Sums over Tasks, also used for one Task's share and for the net change of
/// an accepted batch. A share only ever withdraws what it added before.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct UsageSums {
    // Work already done. It stays when its Task or attempt leaves.
    pub cpu_time_nanos: i128,
    pub physical_input_bytes: i128,
    pub network_input_bytes: i128,
    pub processed_rows: i128,
    // Destination changes outlive the writers and the original attempt.
    pub committed_write_rows: i128,
    pub unknown_write_rows: i128,
    pub lost_tasks: i128,
    pub total_drivers: i128,
    pub completed_drivers: i128,
    pub cumulative_user_memory_byte_millis: f64,
    /// Coordinator threads, apart from the Tasks' own CPU.
    pub planning_cpu_nanos: i128,
    pub scheduled_nanos: i128,
    pub physical_input_read_nanos: i128,
    pub physical_input_rows: i128,
    pub network_input_rows: i128,
    /// Processed by stages that scan. Other stages see the same rows again.
    pub scanned_rows: i128,
    pub scanned_bytes: i128,
    /// Output of the stage that delivers rows to the client.
    pub output_rows: i128,
    pub output_bytes: i128,
    pub written_rows: i128,
    pub logical_written_bytes: i128,
    pub physical_written_bytes: i128,
    // Held only while the Task runs.
    pub user_memory_bytes: i128,
    pub queued_drivers: i128,
    pub runnable_drivers: i128,
    pub blocked_drivers: i128,
    pub unfinished_tasks: i128,
    pub fully_blocked_tasks: i128,
    pub memory_waiting_tasks: i128,
    // Tasks whose reports cannot support the corresponding value yet.
    pub tasks_without_progress: i128,
    pub tasks_without_activity: i128,
    pub tasks_without_cumulative_memory: i128,
    /// Tasks whose final counters can still arrive. A logical end does not
    /// settle this, so it differs from `unfinished_tasks`.
    pub awaited_tasks: i128,
    pub stages: i128,
    pub unscheduled_stages: i128,
}

impl UsageSums {
    fn combine(&mut self, other: &Self, sign: i8) {
        macro_rules! each {
            ($($field:ident),+ $(,)?) => {
                $(self.$field += other.$field * i128::from(sign);)+
            };
        }
        each!(
            cpu_time_nanos,
            physical_input_bytes,
            network_input_bytes,
            processed_rows,
            committed_write_rows,
            unknown_write_rows,
            lost_tasks,
            total_drivers,
            completed_drivers,
            planning_cpu_nanos,
            scheduled_nanos,
            physical_input_read_nanos,
            physical_input_rows,
            network_input_rows,
            scanned_rows,
            scanned_bytes,
            output_rows,
            output_bytes,
            written_rows,
            logical_written_bytes,
            physical_written_bytes,
            user_memory_bytes,
            queued_drivers,
            runnable_drivers,
            blocked_drivers,
            unfinished_tasks,
            fully_blocked_tasks,
            memory_waiting_tasks,
            tasks_without_progress,
            tasks_without_activity,
            tasks_without_cumulative_memory,
            awaited_tasks,
            stages,
            unscheduled_stages,
        );
        self.cumulative_user_memory_byte_millis +=
            other.cumulative_user_memory_byte_millis * f64::from(sign);
    }

    /// Exchange one share for its successor in this change.
    pub fn replace(&mut self, previous: &Self, next: &Self) {
        self.combine(previous, -1);
        self.combine(next, 1);
    }
}

// Design: ADR-0416 (docs/adr/ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)
#[derive(Default, Debug)]
struct Totals {
    sums: UsageSums,
    peak_user_memory_bytes: u64,
    advanced: bool,
    settled: bool,
    /// Taken once, when the statement has settled and nothing is awaited.
    fixed: Option<Box<StatementSample>>,
}

impl Totals {
    /// Two executions can leave a moment with nothing awaited, so only a
    /// settled statement is complete.
    fn fix_when_complete(&mut self) {
        if self.settled && self.sums.awaited_tasks == 0 && self.fixed.is_none() {
            self.fixed = Some(Box::new(self.sample()));
        }
    }

    fn sample(&self) -> StatementSample {
        let sums = &self.sums;
        let scheduled = sums.stages > 0 && sums.unscheduled_stages == 0;
        let percentage = |part: i128, unknown: i128| {
            (scheduled && unknown == 0 && sums.total_drivers > 0)
                .then(|| (part as f64 * 100.0 / sums.total_drivers as f64).min(100.0))
        };
        StatementSample {
            work: StatementWork {
                cpu_time_nanos: project(sums.cpu_time_nanos),
                physical_input_bytes: project(sums.physical_input_bytes),
                network_input_bytes: project(sums.network_input_bytes),
                processed_rows: project(sums.processed_rows),
            },
            query: QueryWork {
                planning_cpu_nanos: project(sums.planning_cpu_nanos),
                scheduled_nanos: project(sums.scheduled_nanos),
                physical_input_read_nanos: project(sums.physical_input_read_nanos),
                physical_input_rows: project(sums.physical_input_rows),
                network_input_rows: project(sums.network_input_rows),
                scanned_rows: project(sums.scanned_rows),
                scanned_bytes: project(sums.scanned_bytes),
                output_rows: project(sums.output_rows),
                output_bytes: project(sums.output_bytes),
                written_rows: project(sums.written_rows),
                logical_written_bytes: project(sums.logical_written_bytes),
                physical_written_bytes: project(sums.physical_written_bytes),
            },
            awaited_tasks: project(sums.awaited_tasks),
            user_memory_bytes: project(sums.user_memory_bytes),
            peak_user_memory_bytes: self.peak_user_memory_bytes,
            cumulative_user_memory_byte_millis: (sums.tasks_without_cumulative_memory == 0)
                .then_some(sums.cumulative_user_memory_byte_millis),
            reported_user_memory_byte_millis: sums.cumulative_user_memory_byte_millis,
            total_drivers: project(sums.total_drivers),
            completed_drivers: project(sums.completed_drivers),
            queued_drivers: project(sums.queued_drivers),
            runnable_drivers: project(sums.runnable_drivers),
            blocked_drivers: project(sums.blocked_drivers),
            fully_blocked: sums.unfinished_tasks > 0
                && sums.fully_blocked_tasks == sums.unfinished_tasks,
            waiting_for_memory: sums.memory_waiting_tasks > 0,
            scheduled,
            progress_percentage: percentage(sums.completed_drivers, sums.tasks_without_progress),
            running_percentage: percentage(
                sums.runnable_drivers,
                sums.tasks_without_progress + sums.tasks_without_activity,
            ),
            advanced: self.advanced,
        }
    }
}

/// Executions retain only the counters, independent of the statement's permit.
#[derive(Clone, Debug, Default)]
pub struct StatementUsageWriter(Arc<Mutex<Totals>>);

#[derive(Clone)]
pub struct StatementUsageReader(Arc<Mutex<Totals>>);

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatementUsage {
    pub cpu_time_millis: u64,
    pub physical_input_bytes: u64,
}

/// Evidence for an action whose writers can commit before statement completion.
/// Lost observations leave a possible additional effect of unknown size. None
/// of these quantities is the SQL completion count or permission to publish.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatementWriteEffects {
    pub committed_rows: u64,
    pub unknown_rows: u64,
    pub lost_tasks: u64,
}

/// One consistent reading of everything the statement's Tasks reported.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StatementSample {
    pub work: StatementWork,
    pub query: QueryWork,
    /// Tasks whose final counters can still arrive.
    pub awaited_tasks: u64,
    pub user_memory_bytes: u64,
    pub peak_user_memory_bytes: u64,
    /// Unknown while a Task that may hold memory has not reported any.
    pub cumulative_user_memory_byte_millis: Option<f64>,
    /// The part that was reported, for a page that cannot show an unknown.
    pub reported_user_memory_byte_millis: f64,
    pub total_drivers: u64,
    pub completed_drivers: u64,
    pub queued_drivers: u64,
    pub runnable_drivers: u64,
    pub blocked_drivers: u64,
    /// Every unfinished Task is parked. Says nothing of a statement phase.
    pub fully_blocked: bool,
    pub waiting_for_memory: bool,
    pub scheduled: bool,
    /// Percentages need every stage scheduled and every Task's own counts.
    pub progress_percentage: Option<f64>,
    pub running_percentage: Option<f64>,
    /// A Task was seen past `Planned`.
    pub advanced: bool,
}

/// Work in its original units, ready to be added across statements.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StatementWork {
    pub cpu_time_nanos: u64,
    pub physical_input_bytes: u64,
    pub network_input_bytes: u64,
    pub processed_rows: u64,
}

/// What a query page reports about one statement. Unlike `StatementWork`, its
/// input counts only stages that scan and its output only the client's rows.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct QueryWork {
    pub planning_cpu_nanos: u64,
    pub scheduled_nanos: u64,
    pub physical_input_read_nanos: u64,
    pub physical_input_rows: u64,
    pub network_input_rows: u64,
    pub scanned_rows: u64,
    pub scanned_bytes: u64,
    pub output_rows: u64,
    pub output_bytes: u64,
    pub written_rows: u64,
    pub logical_written_bytes: u64,
    pub physical_written_bytes: u64,
}

impl StatementUsageWriter {
    pub fn new() -> Self {
        Self(Arc::default())
    }

    pub fn reader(&self) -> StatementUsageReader {
        StatementUsageReader(Arc::clone(&self.0))
    }

    pub fn write_effects(&self) -> StatementWriteEffects {
        self.reader().write_effects()
    }

    /// Publish one accepted batch. The peak sees the memory of the whole batch
    /// together, across every execution sharing this statement.
    pub fn apply(&self, change: &UsageSums, advanced: bool) {
        let mut totals = lock(&self.0);
        totals.sums.combine(change, 1);
        totals.advanced |= advanced;
        totals.peak_user_memory_bytes = totals
            .peak_user_memory_bytes
            .max(project(totals.sums.user_memory_bytes));
        totals.fix_when_complete();
    }

    /// Called once, when the statement's conclusion is chosen. The home page
    /// adds up what this returns.
    pub fn settle(&self) -> StatementSample {
        let mut totals = lock(&self.0);
        totals.settled = true;
        totals.fix_when_complete();
        totals.sample()
    }

    /// Add coordinator CPU. It never enters the CPU that quotas read.
    pub fn add_planning_cpu(&self, nanos: u64) {
        let work = UsageSums {
            planning_cpu_nanos: nanos.into(),
            ..Default::default()
        };
        self.apply(&work, false);
    }

    /// Add work alone. Only a reading saturates, never the sum.
    pub fn add(&self, cpu_time_nanos: u64, physical_input_bytes: u64) {
        let work = UsageSums {
            cpu_time_nanos: cpu_time_nanos.into(),
            physical_input_bytes: physical_input_bytes.into(),
            ..Default::default()
        };
        self.apply(&work, false);
    }
}

fn lock(totals: &Mutex<Totals>) -> MutexGuard<'_, Totals> {
    totals.lock().expect("statement usage")
}

fn project(sum: i128) -> u64 {
    debug_assert!(sum >= 0, "a Task withdrew more than its own share");
    u64::try_from(sum.max(0)).unwrap_or(u64::MAX)
}

impl StatementUsageReader {
    pub fn write_effects(&self) -> StatementWriteEffects {
        let totals = lock(&self.0);
        StatementWriteEffects {
            committed_rows: project(totals.sums.committed_write_rows),
            unknown_rows: project(totals.sums.unknown_write_rows),
            lost_tasks: project(totals.sums.lost_tasks),
        }
    }

    /// Round the whole statement once, without adding to a possibly saturated sum.
    pub fn read(&self) -> StatementUsage {
        let (nanos, bytes) = {
            let totals = lock(&self.0);
            (
                project(totals.sums.cpu_time_nanos),
                project(totals.sums.physical_input_bytes),
            )
        };
        StatementUsage {
            cpu_time_millis: nanos / 1_000_000 + u64::from(nanos % 1_000_000 >= 500_000),
            physical_input_bytes: bytes,
        }
    }

    pub fn sample(&self) -> StatementSample {
        lock(&self.0).sample()
    }

    /// The reading a query page keeps, and whether it can still change. Once
    /// fixed it ignores reports that quotas and diagnostics still take.
    pub fn page_sample(&self) -> (StatementSample, bool) {
        let totals = lock(&self.0);
        match &totals.fixed {
            Some(fixed) => (**fixed, true),
            None => (totals.sample(), false),
        }
    }

    /// The totals and a fixed reading, which outlive the statement in history.
    pub fn retained_bytes(&self) -> usize {
        size_of::<Mutex<Totals>>() + size_of::<StatementSample>()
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
