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

//! Latest execution samples are coalesced. Only the execution outcome and
//! the actual join author final operator statistics and final counters.
use super::*;

impl NodeExecutionCore {
    pub(super) fn snapshot(
        &mut self,
        task: TaskIdentity,
        statistics: Statistics,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let Some(record) = self.tasks.get_mut(&task) else {
            return Ok(());
        };
        if record.outcome_received || record.published.is_terminal() {
            return Ok(());
        }
        if let Some(operators) = statistics.operators {
            record.set_final_statistics(Some(operators))?;
        }
        let mut changed = false;
        if !statistics.split_progress.is_empty() && statistics.split_progress != record.progress {
            record.progress = statistics.split_progress;
            changed = true;
        }
        if statistics.counters.is_some() && statistics.counters != record.counters {
            record.counters = statistics.counters;
            changed = true;
        }
        if statistics.writer.is_some() && statistics.writer != record.writer {
            record.writer = statistics.writer;
            changed = true;
        }
        let previous = record.resources;
        if let Some(memory) = statistics.memory {
            record.resources = record.resources.with_memory_report(memory);
        }
        if let Some(resources) = statistics.resources {
            record.resources = record.resources.with_non_memory_report(resources);
        }
        if !changed && previous == record.resources {
            return Ok(());
        }
        if self.now >= record.metric_due {
            self.metric_deadlines.remove(&(record.metric_due, task));
            record.publish_metrics(
                self.now.saturating_add(self.config.metric_publish_interval),
                effects,
            )?;
        } else {
            self.metric_deadlines.insert((record.metric_due, task));
        }
        Ok(())
    }

    pub(super) fn publish_due_statistics(
        &mut self,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        while let Some(&(due, task)) = self.metric_deadlines.first() {
            if self.now < due {
                break;
            }
            self.metric_deadlines.pop_first();
            if let Some(record) = self.tasks.get_mut(&task)
                && !record.published.is_terminal()
                && !record.outcome_received
            {
                record.publish_metrics(
                    self.now.saturating_add(self.config.metric_publish_interval),
                    effects,
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn expire_details(&mut self) {
        while let Some(&(due, task)) = self.detail_deadlines.first() {
            if self.now < due {
                break;
            }
            self.detail_deadlines.pop_first();
            if let Some(info) = self
                .decided
                .get_mut(&task)
                .and_then(|d| d.final_info.as_mut())
                .or_else(|| {
                    self.tasks
                        .get_mut(&task)
                        .and_then(|r| r.final_info.as_mut())
                })
            {
                info.info = None;
            }
        }
    }
}

impl TaskRecord {
    pub(super) fn set_final_statistics(
        &mut self,
        sample: Option<TerminalStatistics>,
    ) -> Result<(), CoreError> {
        if sample
            .as_ref()
            .is_some_and(|s| s.statistics.len() > FINAL_TASK_INFO_MAX_OPERATORS)
        {
            return Err(CoreError::IllegalFact);
        }
        self.operators = sample;
        Ok(())
    }
    fn publish_metrics(
        &mut self,
        next: MonotonicInstant,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.compose(self.published.state())?;
        self.metric_due = next;
        effects.push(Effect::PublishMetrics {
            task: self.task,
            snapshot: self.published.clone(),
        });
        Ok(())
    }
}
