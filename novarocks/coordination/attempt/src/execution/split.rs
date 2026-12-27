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

//! Correlate each submitted split update with the Task's immutable Update.

use super::{QueryTaskExecution, RemoteTask};
use crate::{
    effect::TaskDomainIntent,
    error::TaskExecutionError,
    input::{OperationReply, UpdateAdmission},
    split_delivery::{
        self, SplitDeliverySettlement, SplitOutcome, SplitSubmission, TaskSplitSnapshot,
    },
};
use novarocks_execution_types::{TaskIdentity, TaskOperationId};
use std::collections::{BTreeMap, VecDeque};

/// Only moves forward. A failure still being decided already stops the
/// supply, because a later fetch error must not replace the first cause.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
enum Supply {
    #[default]
    Dormant,
    Open,
    Stopped,
}

#[derive(Debug)]
struct Active {
    submission: SplitSubmission,
    released: bool,
}

#[derive(Debug, Default)]
pub(super) struct SplitDeliveries {
    supply: Supply,
    by_task: BTreeMap<TaskIdentity, TaskOperationId>,
    active: BTreeMap<TaskOperationId, Active>,
    outcomes: VecDeque<SplitOutcome>,
    /// Tasks whose queue facts changed since the host last took them.
    progress: BTreeMap<TaskIdentity, TaskSplitSnapshot>,
}

impl SplitDeliveries {
    fn settle(&mut self, submission: SplitSubmission, settlement: SplitDeliverySettlement) {
        self.outcomes.push_back(SplitOutcome {
            task: submission.task,
            payload: submission.payload,
            settlement,
        });
    }
}

impl QueryTaskExecution {
    pub(super) fn note_split_snapshot(&mut self, task: TaskIdentity) {
        if self.split.supply == Supply::Stopped {
            return;
        }
        let Some(status) = self.task_by_identity_ref(task).and_then(RemoteTask::status) else {
            return;
        };
        if !status.installed() && !status.is_terminal() {
            return;
        }
        if status.split_progress().is_empty()
            && self
                .graph
                .task(task.task_id())
                .is_none_or(|seed| seed.split_plan_nodes().is_empty())
        {
            return;
        }
        let snapshot = TaskSplitSnapshot {
            task,
            version: status.version(),
            queues: status.split_progress().clone(),
            terminal: status.is_terminal(),
            operation_limit: self.split_operation_limit,
            update_wait: self.split_update_wait,
        };
        self.split.progress.insert(task, snapshot);
    }

    pub(crate) fn permit_split_supply(&mut self, running: bool) {
        match (self.split.supply, running) {
            (Supply::Dormant, true) => self.split.supply = Supply::Open,
            (Supply::Open, false) => {
                self.split.supply = Supply::Stopped;
                self.split.progress.clear();
            }
            _ => {}
        }
    }

    pub(crate) fn split_supply_allowed(&self) -> bool {
        self.split.supply == Supply::Open
    }

    pub(crate) fn next_split_outcome(&mut self) -> Option<SplitOutcome> {
        self.split.outcomes.pop_front()
    }

    pub(crate) fn next_split_progress(&mut self) -> Option<TaskSplitSnapshot> {
        self.split_supply_allowed()
            .then(|| self.split.progress.pop_first())
            .flatten()
            .map(|(_, snapshot)| snapshot)
    }

    pub(crate) fn submit_split(
        &mut self,
        submission: SplitSubmission,
    ) -> Result<(), TaskExecutionError> {
        let task = submission.task;
        if self.split.supply == Supply::Dormant {
            return Err(TaskExecutionError::Schedule(
                "split update precedes the running attempt".to_owned(),
            ));
        }
        if self.task_by_identity_ref(task).is_none() {
            return Err(TaskExecutionError::UnknownOperation);
        }
        if self.split.by_task.contains_key(&task) {
            return Err(TaskExecutionError::Schedule(
                "this Task already owns an unsettled split update".to_owned(),
            ));
        }
        if self.normal_drain_started {
            // The first normal stand-down is final even if cleanup has since
            // stopped the supply or another Task has failed.
            let settlement =
                split_delivery::admission(task, Ok(UpdateAdmission::DiscardedNoLongerNeeded))
                    .expect("normal input closure");
            self.split.settle(submission, settlement);
            return Ok(());
        }
        if self.terminal_cleanup_started || !self.split_supply_allowed() {
            self.split.settle(
                submission,
                SplitDeliverySettlement::Local(
                    "split assignment stopped before Admission".to_owned(),
                ),
            );
            return Ok(());
        }
        let result = self.enqueue(
            task,
            TaskDomainIntent::SplitAssignment {
                node: submission.node,
                offer: submission.offer,
                payload: submission.payload,
                queued_bytes: submission.queued_bytes,
            },
        );
        let disposition = result.as_ref().map(|(_, admission)| *admission);
        if let Some(settlement) = split_delivery::admission(task, disposition) {
            self.split.settle(submission, settlement);
            return Ok(());
        }
        let (operation, _) = result.expect("an admitted split update");
        let previous = self.split.active.insert(
            operation,
            Active {
                submission,
                released: false,
            },
        );
        assert!(previous.is_none());
        self.split.by_task.insert(task, operation);
        Ok(())
    }

    pub(super) fn split_operation_for(&self, task: TaskIdentity) -> Option<TaskOperationId> {
        self.split.by_task.get(&task).copied()
    }

    pub(crate) fn note_split_released(&mut self, operation: TaskOperationId) {
        let Some(row) = self.split.active.get_mut(&operation) else {
            return;
        };
        if !row.released {
            row.released = true;
            let SplitSubmission {
                task, node, offer, ..
            } = row.submission;
            self.task_by_identity(task)
                .expect("released split target")
                .note_split_release(node, offer);
        }
    }

    /// A terminal, a demand withdrawal or a business stop retires the
    /// delivery unless its current call can still supply an exact receipt.
    pub(crate) fn finish_stopped_split(&mut self, operation: TaskOperationId) {
        let Some(row) = self.split.active.get(&operation) else {
            return;
        };
        let identity = row.submission.task;
        let task = self
            .task_by_identity_ref(identity)
            .expect("original split target");
        if task.update_in_flight(operation) {
            return;
        }
        let settlement = if task.input_finished_normally() {
            split_delivery::admission(identity, Ok(UpdateAdmission::DiscardedNoLongerNeeded))
                .expect("normal input closure")
        } else {
            SplitDeliverySettlement::Local(format!(
                "split delivery stopped for task {}",
                identity.task_id()
            ))
        };
        self.settle_split(operation, settlement);
    }

    pub(super) fn note_split_reply(
        &mut self,
        reply: &OperationReply,
        error: Option<&TaskExecutionError>,
    ) {
        let operation = reply.operation_id();
        if !self
            .split
            .active
            .get(&operation)
            .is_some_and(|row| row.released)
        {
            return;
        }
        if let Some(error) = error
            && reply.is_applied()
        {
            self.settle_split(operation, SplitDeliverySettlement::Local(error.to_string()));
        } else if let Some(settlement) = split_delivery::settle(reply) {
            self.settle_split(operation, settlement);
        }
        // Otherwise the original delivery stays active. The task's drain
        // decision may already be known or may arrive after this reply.
    }

    fn settle_split(&mut self, operation: TaskOperationId, settlement: SplitDeliverySettlement) {
        let row = self
            .split
            .active
            .remove(&operation)
            .expect("original split");
        self.split.by_task.remove(&row.submission.task);
        self.split.settle(row.submission, settlement);
    }

    pub(crate) fn stop_split_deliveries(&mut self) {
        for op in self.split.active.keys().copied().collect::<Vec<_>>() {
            self.finish_stopped_split(op);
        }
    }

    /// Local convergence waits for submitted updates, not for split sources.
    pub(crate) fn splits_settled(&self) -> bool {
        self.split.active.is_empty()
    }
}
