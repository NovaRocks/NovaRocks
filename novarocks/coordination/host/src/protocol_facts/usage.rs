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

//! One attempt's share of its statement's usage, kept by frozen Task slot.

use std::collections::BTreeMap;

use novarocks_coordination_types::CounterObservation;
use novarocks_execution_types::{TaskExecutionCounters, TaskIdentity, TaskState, TaskStatus};
use novarocks_statement_context::statement_usage::{StatementUsageWriter, UsageSums};

use super::{FrozenAttemptProtocol, protocol_error};
use crate::error::TaskExecutionError;

/// Task counts that decide whether a stage's original scheduling finished.
#[derive(Clone, Copy, Debug, Default)]
pub struct StageProgress {
    pub tasks: usize,
    /// Never taken by a Worker.
    pub rejected: usize,
    pub installed: usize,
    /// Seen in any state past `Planned`, including every terminal one.
    pub advanced: usize,
}

impl StageProgress {
    /// One Task past `Planned` shows its stage was released. Until then every
    /// Task that a Worker took has to be installed.
    pub const fn scheduled(self) -> bool {
        self.advanced != 0 || self.rejected + self.installed == self.tasks
    }
}

// Design: ADR-0416 (docs/adr/ADR-0416-accumulate-task-cpu-and-physical-input-on-the-original-statement.md)
/// Private to the attempt writer. Both publication paths use the exact
/// frozen Task index, without retaining histories or a second identity map.
#[derive(Debug)]
pub(super) struct AttemptUsage {
    writer: StatementUsageWriter,
    /// Until the attempt starts its Tasks are a plan rather than work.
    started: bool,
    tasks: Box<[TaskUsage]>,
    stage_of: Box<[usize]>,
    stages: Box<[StageProgress]>,
}

#[derive(Clone, Copy, Debug, Default)]
pub(super) struct TaskUsage {
    /// The last accepted reading. A missing item keeps its earlier value.
    counters: TaskExecutionCounters,
    user_memory_bytes: Option<u64>,
    cumulative_memory: Option<f64>,
    accepted: Option<bool>,
    installed: bool,
    advanced: bool,
    /// Holds nothing and waits for nothing any more.
    ended: bool,
    /// The actual stop was counted, so a delayed status adds no work.
    stopped: bool,
}

impl TaskUsage {
    pub(super) fn accept(&mut self, accepted: bool) -> Result<(), TaskExecutionError> {
        if *self.accepted.get_or_insert(accepted) != accepted {
            return Err(protocol_error("Task creation evidence conflicts"));
        }
        self.ended |= !accepted;
        Ok(())
    }

    pub(super) fn observe_status(&mut self, status: &TaskStatus) -> Result<(), TaskExecutionError> {
        if status.installed() || status.is_terminal() {
            self.accept(true)?;
        }
        self.installed |= status.installed() || status.is_terminal();
        self.advanced |= status.state() != TaskState::Planned;
        self.ended |= status.is_terminal();
        if self.stopped {
            return Ok(());
        }
        let resources = status.resources();
        self.user_memory_bytes = resources
            .memory_reservation_bytes()
            .or(self.user_memory_bytes);
        self.cumulative_memory = resources
            .cumulative_user_memory_byte_millis()
            .or(self.cumulative_memory);
        status
            .execution_counters()
            .map_or(Ok(()), |counters| self.count(counters))
    }

    fn observe_stop(&mut self, counters: TaskExecutionCounters) -> Result<(), TaskExecutionError> {
        if self.stopped {
            return Ok(());
        }
        self.accept(true)?;
        self.count(counters)?;
        self.stopped = true;
        self.ended = true;
        Ok(())
    }

    fn count(&mut self, next: TaskExecutionCounters) -> Result<(), TaskExecutionError> {
        let last = &mut self.counters;
        for (last, next, regressed) in [
            (
                &mut last.cpu_time_nanos,
                next.cpu_time_nanos,
                "Task execution CPU time regressed",
            ),
            (
                &mut last.physical_input_bytes,
                next.physical_input_bytes,
                "Task physical input bytes regressed",
            ),
            (
                &mut last.internal_network_input_bytes,
                next.internal_network_input_bytes,
                "Task network input bytes regressed",
            ),
            (
                &mut last.processed_rows,
                next.processed_rows,
                "Task processed rows regressed",
            ),
        ] {
            if next.is_some_and(|next| last.is_some_and(|last| next < last)) {
                return Err(protocol_error(regressed));
            }
            *last = next.or(*last);
        }
        last.total_drivers = next.total_drivers.or(last.total_drivers);
        last.completed_drivers = next.completed_drivers.or(last.completed_drivers);
        // These describe one instant together, so an absent one is unknown.
        last.queued_drivers = next.queued_drivers;
        last.running_drivers = next.running_drivers;
        last.blocked_drivers = next.blocked_drivers;
        last.waiting_for_memory = next.waiting_for_memory;
        Ok(())
    }

    fn share(&self) -> UsageSums {
        let known = |value: Option<u64>| i128::from(value.unwrap_or(0));
        let counters = &self.counters;
        let mut share = UsageSums {
            cpu_time_nanos: known(counters.cpu_time_nanos),
            physical_input_bytes: known(counters.physical_input_bytes),
            network_input_bytes: known(counters.internal_network_input_bytes),
            processed_rows: known(counters.processed_rows),
            total_drivers: known(counters.total_drivers),
            completed_drivers: known(counters.completed_drivers),
            cumulative_user_memory_byte_millis: self.cumulative_memory.unwrap_or(0.0),
            ..Default::default()
        };
        if self.accepted != Some(false) {
            share.tasks_without_progress = i128::from(
                counters.total_drivers.is_none() || counters.completed_drivers.is_none(),
            );
            share.tasks_without_cumulative_memory = i128::from(self.cumulative_memory.is_none());
        }
        if self.ended {
            return share;
        }
        // A started driver is either parked or able to run.
        let activity = counters
            .running_drivers
            .zip(counters.blocked_drivers)
            .and_then(|(started, blocked)| Some((started.checked_sub(blocked)?, blocked)));
        let (runnable, blocked) = activity.unwrap_or((0, 0));
        UsageSums {
            user_memory_bytes: known(self.user_memory_bytes),
            queued_drivers: known(counters.queued_drivers),
            runnable_drivers: runnable.into(),
            blocked_drivers: blocked.into(),
            unfinished_tasks: 1,
            fully_blocked_tasks: i128::from(
                blocked > 0 && runnable == 0 && counters.queued_drivers == Some(0),
            ),
            memory_waiting_tasks: i128::from(counters.waiting_for_memory == Some(true)),
            tasks_without_activity: i128::from(activity.is_none()),
            ..share
        }
    }
}

impl AttemptUsage {
    pub(super) fn new(writer: StatementUsageWriter, tasks: &[TaskIdentity]) -> Self {
        let mut stages = Vec::<StageProgress>::new();
        let mut ordinals = BTreeMap::new();
        let stage_of = tasks
            .iter()
            .map(|task| {
                let stage = *ordinals.entry(task.stage_id()).or_insert_with(|| {
                    stages.push(StageProgress::default());
                    stages.len() - 1
                });
                stages[stage].tasks += 1;
                stage
            })
            .collect();
        Self {
            writer,
            started: false,
            tasks: vec![TaskUsage::default(); tasks.len()].into(),
            stage_of,
            stages: stages.into(),
        }
    }

    /// From here a silent Task is unfinished work rather than no work.
    pub(super) fn start(&mut self) {
        if std::mem::replace(&mut self.started, true) {
            return;
        }
        let stages = self.stages.len() as i128;
        let mut change = UsageSums {
            stages,
            unscheduled_stages: stages,
            ..Default::default()
        };
        for task in &self.tasks {
            change.replace(&UsageSums::default(), &task.share());
        }
        self.writer.apply(&change, false);
    }

    pub(super) fn task(&self, index: usize) -> TaskUsage {
        self.tasks[index]
    }

    /// The batch contains each slot at most once, and no other writer can
    /// advance it between checking the counters and committing the change.
    pub(super) fn commit(&mut self, batch: impl IntoIterator<Item = (usize, TaskUsage)>) {
        // Only a started attempt has facts.
        self.start();
        let mut change = UsageSums::default();
        let mut advanced = false;
        for (index, next) in batch {
            advanced |= next.advanced;
            self.replace(index, next, &mut change);
        }
        self.writer.apply(&change, advanced);
    }

    fn replace(&mut self, index: usize, next: TaskUsage, change: &mut UsageSums) {
        let previous = std::mem::replace(&mut self.tasks[index], next);
        change.replace(&previous.share(), &next.share());
        let stage = &mut self.stages[self.stage_of[index]];
        let scheduled = stage.scheduled();
        let rejected = |task: &TaskUsage| task.accepted == Some(false);
        stage.rejected += usize::from(rejected(&next)) - usize::from(rejected(&previous));
        stage.installed += usize::from(next.installed) - usize::from(previous.installed);
        stage.advanced += usize::from(next.advanced) - usize::from(previous.advanced);
        change.unscheduled_stages += i128::from(scheduled) - i128::from(stage.scheduled());
    }

    /// The same facts that discharge a contributor of the original counters.
    pub(super) fn observe_counter(
        &mut self,
        frozen: &FrozenAttemptProtocol,
        observation: &CounterObservation,
    ) -> Result<(), TaskExecutionError> {
        let mut batch = Vec::new();
        match observation {
            CounterObservation::Expected(expected) => {
                let mut included = vec![false; self.tasks.len()];
                for &task in expected.iter() {
                    included[frozen.index(task)?] = true;
                }
                for index in (0..included.len()).filter(|&index| !included[index]) {
                    let mut next = self.task(index);
                    next.accept(false)?;
                    batch.push((index, next));
                }
            }
            CounterObservation::NotTaken(task) => {
                let index = frozen.index(*task)?;
                let mut next = self.task(index);
                next.accept(false)?;
                batch.push((index, next));
            }
            CounterObservation::Stopped(receipt) => {
                let index = frozen.index(receipt.identity())?;
                let mut next = self.task(index);
                next.observe_stop(receipt.final_counters())?;
                batch.push((index, next));
            }
            // Lost counters prove neither an exit nor idleness.
            CounterObservation::Unavailable(task) => {
                frozen.index(*task)?;
            }
        }
        self.commit(batch);
        Ok(())
    }
}

/// The attempt left, so nothing more will report what its Tasks still hold.
impl Drop for AttemptUsage {
    fn drop(&mut self) {
        if !self.started {
            return;
        }
        let held = (self.tasks.iter().copied().enumerate())
            .filter(|(_, task)| !task.ended)
            .map(|(index, task)| {
                (
                    index,
                    TaskUsage {
                        ended: true,
                        ..task
                    },
                )
            })
            .collect::<Vec<_>>();
        self.commit(held);
    }
}
