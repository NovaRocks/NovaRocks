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

//! Task details for a person looking at one Task. An entry outlives neither
//! its public age nor this process, and reading it renews nothing. The protocol
//! record of the same Task has its own deadline.
use super::{publication::TaskReadBinding, statistics::TaskStatisticsProducer};
use crate::MonotonicInstant;
use novarocks_execution_types::{
    FinalTaskInfo, OperatorStats, TaskIdentity, TaskInfo, TaskInfoUnavailable,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Clone)]
enum Detail {
    /// The execution may still register or finish drivers.
    Live(TaskStatisticsProducer),
    /// The totals of the actual stop. None when the execution left none.
    Stopped(Option<Arc<FinalTaskInfo>>),
}

pub(crate) struct Entry {
    binding: Arc<TaskReadBinding>,
    detail: Detail,
    /// Fixed when the Task first becomes terminal.
    public_until: Option<MonotonicInstant>,
}

#[derive(Default)]
struct Entries {
    tasks: BTreeMap<TaskIdentity, Entry>,
    deadlines: BTreeSet<(MonotonicInstant, TaskIdentity)>,
}

pub(crate) struct TaskInfoIndex {
    max_age: Duration,
    /// The control loop removes expired entries.
    wake: Arc<Notify>,
    entries: Mutex<Entries>,
}

impl TaskInfoIndex {
    pub fn new(max_age: Duration, wake: Arc<Notify>) -> Self {
        Self {
            max_age,
            wake,
            entries: Mutex::default(),
        }
    }

    pub fn accept(
        &self,
        task: TaskIdentity,
        binding: Arc<TaskReadBinding>,
        statistics: TaskStatisticsProducer,
    ) {
        let entry = Entry {
            binding,
            detail: Detail::Live(statistics),
            public_until: None,
        };
        let mut entries = self.entries.lock().expect("Task info index");
        let previous = entries.tasks.insert(task, entry);
        if let Some(until) = previous.as_ref().and_then(|entry| entry.public_until) {
            entries.deadlines.remove(&(until, task));
        }
        drop(entries);
        drop(previous);
    }

    /// Start the public age. Only the first settlement counts.
    pub fn settle(&self, task: TaskIdentity, now: MonotonicInstant) {
        let mut entries = self.entries.lock().expect("Task info index");
        let Some(entry) = entries.tasks.get_mut(&task) else {
            return;
        };
        if entry.public_until.is_some() {
            return;
        }
        let until = now.saturating_add(self.max_age);
        entry.public_until = Some(until);
        entries.deadlines.insert((until, task));
        drop(entries);
        self.wake.notify_one();
    }

    /// Exchange the execution for its totals at the actual stop. This neither
    /// restarts the public age nor brings back an expired entry.
    pub fn stop(&self, task: TaskIdentity, totals: Option<Arc<FinalTaskInfo>>) {
        let mut entries = self.entries.lock().expect("Task info index");
        let Some(entry) = entries.tasks.get_mut(&task) else {
            return;
        };
        if matches!(entry.detail, Detail::Stopped(_)) {
            return;
        }
        let live = std::mem::replace(&mut entry.detail, Detail::Stopped(totals));
        drop(entries);
        drop(live);
    }

    pub fn read(
        &self,
        task: TaskIdentity,
        now: MonotonicInstant,
    ) -> Result<TaskInfo, TaskInfoUnavailable> {
        let (binding, detail) = {
            let entries = self.entries.lock().expect("Task info index");
            let entry = entries
                .tasks
                .get(&task)
                .filter(|entry| entry.public_until.is_none_or(|until| now < until))
                .ok_or(TaskInfoUnavailable::NotFound)?;
            (entry.binding.clone(), entry.detail.clone())
        };
        // The live reader takes the locks of the execution, so ask it here.
        let (operators, drivers) = match detail {
            Detail::Live(statistics) => statistics.details(),
            Detail::Stopped(totals) => (
                totals.map_or_else(Vec::new, |info| info.operator_stats().to_vec()),
                Vec::new(),
            ),
        };
        // Accepted, but the writer has not published the first status yet.
        let snapshot = binding
            .snapshot()
            .map_err(|_| TaskInfoUnavailable::NotReadable)?;
        let mut status = snapshot.status.clone();
        if let Some(counters) = snapshot.counters {
            status = status.with_execution_counters(counters.final_counters());
        }
        Ok(TaskInfo {
            status,
            operators,
            drivers,
        })
    }

    pub fn next_due(&self) -> Option<MonotonicInstant> {
        let entries = self.entries.lock().expect("Task info index");
        entries.deadlines.first().map(|&(until, _)| until)
    }

    /// The caller drops the entries away from the control loop.
    #[must_use]
    pub fn take_expired(&self, now: MonotonicInstant) -> Vec<Entry> {
        let mut entries = self.entries.lock().expect("Task info index");
        let mut expired = Vec::new();
        while let Some(&(until, task)) = entries.deadlines.first() {
            if now < until {
                break;
            }
            entries.deadlines.pop_first();
            expired.extend(entries.tasks.remove(&task));
        }
        expired
    }

    /// Inline sizes of the entries and their operator rows.
    pub fn try_bytes_estimate(&self) -> Option<usize> {
        let entries = self.entries.try_lock().ok()?;
        let row = size_of::<TaskIdentity>() + size_of::<Entry>() + size_of::<TaskReadBinding>();
        entries.tasks.values().try_fold(0_usize, |sum, entry| {
            let operators = match &entry.detail {
                Detail::Stopped(Some(info)) => info.operator_stats().len(),
                _ => 0,
            };
            sum.checked_add(row)?
                .checked_add(operators.checked_mul(size_of::<OperatorStats>())?)
        })
    }
}
