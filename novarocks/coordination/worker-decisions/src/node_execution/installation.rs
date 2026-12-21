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

//! Loading binds static exchange membership. Only the prepared Task
//! supplies the scan queues that are published with installation.

use super::{CoreError, NodeExecutionCore, NodeExecutionStep, TaskShape};
use crate::{
    creation::{AdmissionPort, AdmissionRefusal, CreationCost},
    domain::TaskDomains,
    task::CreationPhase,
};
use novarocks_execution_types::{
    TaskConclusion, TaskFailurePhase, TaskIdentity, TerminationDetail,
};

impl NodeExecutionCore {
    pub(super) fn loaded_task(
        &mut self,
        task: TaskIdentity,
        result: Result<CreationCost, AdmissionRefusal>,
        shape: TaskShape,
        capacity: &mut impl AdmissionPort,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.flush(task, step)?;
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if record.phase != CreationPhase::Loading || self.task_domains.contains_key(&task) {
            return Err(CoreError::IllegalFact);
        }

        self.task_domains.insert(
            task,
            TaskDomains::from_frozen_shape(shape.edges, shape.destinations),
        );
        self.loaded(task, result, capacity, step)
    }

    pub(super) fn installed_task(
        &mut self,
        task: TaskIdentity,
        split_progress: novarocks_execution_types::SplitProgressSnapshot,
        withdrawable_edges: std::collections::BTreeSet<novarocks_execution_types::ExchangeEdgeId>,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.flush(task, step)?;
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if record.phase != CreationPhase::Accepted {
            return Err(CoreError::IllegalFact);
        }
        // A late preparation still drains its physical captures. It cannot
        // reopen ingress or expose the unpublished queues after a stop.
        if record.conclusion.accepted.is_some() || record.scheduled_close_generation.is_some() {
            return Ok(());
        }

        if record.installed {
            return Err(CoreError::IllegalFact);
        }
        self.task_domains
            .get_mut(&task)
            .ok_or(CoreError::IllegalFact)?
            .install(&split_progress, &withdrawable_edges);
        // The execution sampler is enabled only after capturing the initial
        // queue set. An already delivered periodic sample is therefore newer.
        record.pending_split_progress.get_or_insert(split_progress);

        self.publish_installation(task, step)
    }

    pub(super) fn validate_installation(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.flush(task, step)?;
        let record = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;
        if record.phase != CreationPhase::Accepted {
            return Err(CoreError::IllegalFact);
        }
        if !record.installed
            && (record.state.is_terminal()
                || matches!(record.conclusion.accepted.as_ref(),
                Some(TaskConclusion::Terminated(TerminationDetail::Failed(failure)))
                    if failure.phase() == TaskFailurePhase::Preparation))
        {
            return Err(CoreError::IllegalFact);
        }
        Ok(())
    }

    /// A later close cannot erase an observed installation.
    pub(super) fn publish_installation(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if record.phase != CreationPhase::Accepted {
            return Err(CoreError::IllegalFact);
        }
        if !record.installed {
            record.installed = true;
            record.bump_version();
            Self::publish(record, step)?;
        }
        self.try_finish_completion_intent(task, step)?;
        Ok(())
    }
}
