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

//! The original Task row owns the initial domain journal. Accepted publication
//! precedes classification; actual installation supplies queued depths before
//! the prepared domain journal commits. No separate host-side domain authority exists.

use super::{CoreError, NodeExecutionCore, NodeExecutionEffect, NodeExecutionStep, TaskShape};
use crate::{
    creation::{AdmissionPort, AdmissionRefusal, CreationCost},
    domain::{TaskDomainInput, TaskDomainTransaction, TaskDomains},
    task::CreationPhase,
};
use novarocks_execution_types::{
    TaskConclusion, TaskFailurePhase, TaskIdentity, TerminationDetail,
};
use std::sync::Arc;

#[derive(Debug)]
pub(crate) enum InitialCreation {
    AwaitingPreparationFailure,
    // The Task row outlives installation. Keep its temporary projection off
    // the row once the host has committed or discarded it.
    AwaitingInstallation {
        transaction: Box<TaskDomainTransaction>,
    },
}
impl NodeExecutionCore {
    pub(super) fn loaded_task(
        &mut self,
        task: TaskIdentity,
        result: Result<CreationCost, AdmissionRefusal>,
        shape: TaskShape,
        initial_domains: Vec<TaskDomainInput>,
        capacity: &mut impl AdmissionPort,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.flush(task, step)?;
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if record.phase != CreationPhase::Loading
            || record.initial_creation.is_some()
            || self.task_domains.contains_key(&task)
        {
            return Err(CoreError::IllegalFact);
        }
        let domains =
            TaskDomains::from_frozen_shape(shape.split_nodes, shape.edges, shape.destinations);
        let transaction = Box::new(TaskDomainTransaction::new(domains, initial_domains));
        // Publish the original Accepted decision before the initial projection.
        // A conflict is a preparation failure and cannot retract that decision.
        record.initial_creation = Some(InitialCreation::AwaitingInstallation { transaction });
        self.loaded(task, result, Arc::new(Vec::new()), capacity, step)?;
        let record = self.tasks.get_mut(&task).expect("original loading Task");
        let Some(InitialCreation::AwaitingInstallation { mut transaction }) =
            record.initial_creation.take()
        else {
            return Err(CoreError::IllegalFact);
        };
        if !record.accepted() {
            self.task_domains.insert(task, transaction.rollback());
            self.finish_initial_creation(task, step)?;
            return Ok(());
        }
        let (progressions, refusal) = match transaction.project() {
            Ok(()) => {
                let progressions = transaction.progressions();
                record.initial_creation =
                    Some(InitialCreation::AwaitingInstallation { transaction });
                (progressions, None)
            }
            Err(conflict) => {
                self.task_domains.insert(task, transaction.rollback());
                record.initial_creation = Some(InitialCreation::AwaitingPreparationFailure);
                (Arc::new(Vec::new()), Some(conflict))
            }
        };
        step.effects
            .push(NodeExecutionEffect::InitialPreparationReady {
                task,
                progressions,
                refusal,
            });
        Ok(())
    }

    pub(super) fn installed_task(
        &mut self,
        task: TaskIdentity,
        initial_queued: Vec<Option<u64>>,
        split_progress: novarocks_execution_types::SplitProgressSnapshot,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.validate_installation(task, step)?;
        let record = self.tasks.get_mut(&task).expect("validated original Task");
        let initial = record
            .initial_creation
            .take()
            .ok_or(CoreError::IllegalFact)?;
        let InitialCreation::AwaitingInstallation { transaction } = initial else {
            record.initial_creation = Some(initial);
            return Err(CoreError::IllegalFact);
        };
        if !transaction.can_commit(&initial_queued) {
            record.initial_creation = Some(InitialCreation::AwaitingInstallation { transaction });
            return Err(CoreError::IllegalFact);
        }
        // The execution sampler is enabled only after capturing the initial
        // queue set. An already delivered periodic sample is therefore newer.
        record.pending_split_progress.get_or_insert(split_progress);
        let (domains, receipts, _) = transaction.commit(initial_queued);
        self.task_domains.insert(task, domains);
        record.initial_domain_receipts = Arc::new(receipts);
        self.publish_installation(task, step)?;
        self.finish_initial_creation(task, step)
    }

    /// Only actual preparation exit permits discarding an uninstalled projection.
    pub(super) fn resume_initial_after_preparation_exit(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if !record.preparation_exited {
            return Ok(());
        }
        let Some(initial) = record.initial_creation.take() else {
            return Ok(());
        };
        if let InitialCreation::AwaitingInstallation { transaction } = initial {
            self.task_domains.insert(task, transaction.rollback());
        }
        self.finish_initial_creation(task, step)
    }

    fn finish_initial_creation(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.refresh_task_domain_waiter(task);
        step.effects
            .push(NodeExecutionEffect::WakeTaskDomains { task });
        self.retire_if_ready(task, step)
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
