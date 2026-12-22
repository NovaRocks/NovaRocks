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

//! Actual custody exit compacts Task rows independently of protocol expiry.
use super::*;
use crate::retention::DecidedTask;
impl NodeExecutionCore {
    pub fn is_compact_retained(&self) -> bool {
        self.compact
    }
    pub fn identity(&self) -> NodeExecutionRef {
        self.identity
    }
    pub fn generation(&self) -> NonZeroU64 {
        self.generation
    }
    pub fn header(&self) -> HeaderClaim {
        self.header
    }
    pub fn current_credential(&self) -> Option<CredentialState> {
        self.node_execution_domains.credential()
    }
    pub fn state(&self) -> NodeExecutionState {
        if self.retention_expired {
            NodeExecutionState::Gone
        } else {
            self.state
        }
    }
    pub fn task(&self, task: TaskIdentity) -> Option<&TaskRecord> {
        self.tasks.get(&task)
    }
    pub fn decided_task(&self, task: TaskIdentity) -> Option<&DecidedTask> {
        self.decided_tasks.get(&task)
    }
    pub fn tasks(&self) -> impl Iterator<Item = &TaskRecord> {
        self.tasks.values()
    }
    pub fn decided_tasks(&self) -> impl Iterator<Item = &DecidedTask> {
        self.decided_tasks.values()
    }

    fn clear_task_indexes(&mut self, task: TaskIdentity) {
        self.dynamic_filters.remove(&task);
        if let Some(due) = self.metric_due.remove(&task) {
            self.metric_deadlines.remove(&(due, task));
        }
        self.metrics.remove(&task);
    }
    pub(super) fn begin_rejected_creation_retirement(
        &mut self,
        task: TaskIdentity,
        payload: PayloadId,
        _step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let record = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;
        if record.payload != payload
            || record.accepted()
            || record.phase != CreationPhase::Retained
            || !record.retirement_ready()
            || record.scheduled_close_generation.is_some()
            || self.pending_task_updates.contains_key(&task)
            || self.task_domain_waiters.contains_key(&task)
            || !record.proposals.is_empty()
        {
            return Err(CoreError::IllegalFact);
        }
        self.clear_task_indexes(task);
        self.task_domains.remove(&task);
        self.tasks.remove(&task);
        Ok(())
    }
    pub(super) fn note_task_custody_retired(
        &mut self,
        task: TaskIdentity,
        payload: PayloadId,
        close_epoch: NonZeroU64,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if let Some(record) = self.decided_tasks.get(&task) {
            return if record.custody_payload == payload && record.custody_epoch == close_epoch {
                Ok(())
            } else {
                Err(CoreError::WrongIdentity)
            };
        }
        let record = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;
        if record.payload != payload || record.applied_close_generation != close_epoch {
            return Err(CoreError::WrongIdentity);
        }
        if !record.accepted() {
            return self.begin_rejected_creation_retirement(task, payload, step);
        }
        if record.phase != CreationPhase::Retained
            || !record.retirement_ready()
            || !record.proposals.is_empty()
            || self.pending_task_updates.contains_key(&task)
            || self.task_domain_waiters.contains_key(&task)
            || record.scheduled_close_generation.is_some()
        {
            return Err(CoreError::IllegalFact);
        }

        let status = record.published.clone();
        self.clear_task_indexes(task);
        let task_record = self.tasks.remove(&task).expect("same exiting Task");
        let watermarks = self
            .task_domains
            .remove(&task)
            .map(TaskDomains::into_watermarks);
        let decided =
            task_record.into_decided(status, self.final_info.remove(&task), watermarks)?;
        self.decided_tasks.insert(task, decided);
        Ok(())
    }
    pub(super) fn expire_retention(&mut self, step: &mut NodeExecutionStep) {
        while let Some(&(due, task)) = self.detail_deadlines.first() {
            if self.now < due {
                break;
            }
            self.detail_deadlines.pop_first();
            if let Some(info) = self.final_info.get_mut(&task).or_else(|| {
                self.decided_tasks
                    .get_mut(&task)
                    .and_then(|row| row.final_info.as_mut())
            }) {
                info.info = None;
            }
        }
        if !self.retention_expired
            && self
                .retention_origin
                .is_some_and(|origin| origin.has_expired(self.now))
        {
            self.retention_expired = true;
            step.effects.push(NodeExecutionEffect::Expired {
                decision: self.closing.expect("retention follows the original close"),
                node_execution: self.identity,
                close_epoch: self.generation,
            });
        }
    }
    pub(super) fn finish_compaction(&mut self, step: &mut NodeExecutionStep) {
        if !self.compact && self.custody_retired && self.tasks.is_empty() {
            self.compact = true;
            step.effects.push(NodeExecutionEffect::RetainNodeExecution {
                decision: self.closing.expect("retention follows the original close"),
                node_execution: self.identity,
                close_epoch: self.generation,
                inventory: crate::retention::RetainedNodeExecutionInventory {
                    decided_task_records: self.decided_tasks.len(),
                    metadata_bytes_estimate: self
                        .decided_tasks
                        .len()
                        .checked_mul(std::mem::size_of::<(TaskIdentity, DecidedTask)>())
                        .and_then(|n| n.checked_add(std::mem::size_of::<Self>())),
                },
            });
        }
    }
}
