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

//! Correlate the original split delivery with the Task's immutable Update.

use super::{QueryTaskExecution, RemoteTask};
use crate::{
    effect::{EffectBody, PumpKind, TaskDomainIntent},
    error::TaskExecutionError,
    input::{OperationReply, SplitDeliveryRef, UpdateAdmission},
    split_delivery::{self, SplitDeliverySettlement},
    start::PayloadRef,
};
use novarocks_execution_types::{TaskIdentity, TaskOperationId};
use std::collections::{BTreeMap, VecDeque};

#[derive(Debug, Default, Eq, PartialEq)]
enum PumpState {
    #[default]
    Dormant,
    Running,
    Closing,
    Finished,
}

#[derive(Debug)]
struct Active {
    task: TaskIdentity,
    delivery: SplitDeliveryRef,
    released: bool,
    node: novarocks_execution_types::PlanNodeId,
    offer: novarocks_execution_types::SplitOffer,
}

#[derive(Debug, Default)]
pub(super) struct SplitDeliveries {
    source: Option<PayloadRef>,
    state: PumpState,
    tasks: BTreeMap<TaskIdentity, SplitDeliveryRef>,
    by_task: BTreeMap<TaskIdentity, TaskOperationId>,
    active: BTreeMap<TaskOperationId, Active>,
    notices: VecDeque<EffectBody>,
    progress: BTreeMap<TaskIdentity, EffectBody>,
    local_close: bool,
}

impl SplitDeliveries {
    fn notice(&mut self, body: EffectBody) {
        if !self.local_close {
            self.notices.push_back(body);
        }
    }

    fn admission(
        &mut self,
        delivery: SplitDeliveryRef,
        settlement: Option<SplitDeliverySettlement>,
    ) {
        self.notice(EffectBody::PumpUpdateAdmitted {
            pump: self.source.expect("registered split pump"),
            delivery,
            settlement,
        });
    }

    fn discard(
        &mut self,
        task: TaskIdentity,
        delivery: SplitDeliveryRef,
        settlement: SplitDeliverySettlement,
    ) {
        self.tasks.remove(&task);
        self.admission(delivery, Some(settlement));
    }
}

impl QueryTaskExecution {
    pub(crate) fn bind_split_pump(&mut self, source: Option<PayloadRef>) {
        self.split.source = source;
        if source.is_some() {
            // Catch up if installation preceded source attachment.
            let installed: Vec<_> = self
                .graph
                .tasks()
                .filter(|seed| {
                    !seed.split_plan_nodes().is_empty()
                        && self
                            .task_by_identity_ref(seed.identity())
                            .and_then(RemoteTask::status)
                            .is_some()
                })
                .map(|seed| seed.identity())
                .collect();
            for identity in installed {
                self.note_split_snapshot(identity);
            }
        }
    }

    pub(super) fn note_split_snapshot(&mut self, task: TaskIdentity) {
        let Some(pump) = self.split.source else {
            return;
        };
        if self.split.local_close
            || matches!(self.split.state, PumpState::Closing | PumpState::Finished)
        {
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
        let notice = EffectBody::PumpSplitProgress {
            pump,
            task,
            version: status.version(),
            queues: status.split_progress().clone(),
            terminal: status.is_terminal(),
            operation_limit: self.split_operation_limit,
            update_wait: self.split_update_wait,
        };
        self.split.progress.insert(task, notice);
    }

    pub(crate) fn split_pump_lifecycle(&mut self, running: bool) -> Option<EffectBody> {
        let pump = self.split.source?;
        match (&self.split.state, running) {
            (PumpState::Dormant, true) => {
                self.split.state = PumpState::Running;
                Some(EffectBody::StartPump {
                    pump,
                    kind: PumpKind::SplitAssignment,
                })
            }
            (PumpState::Running, false) => {
                self.split.state = PumpState::Closing;
                self.split.progress.clear();
                Some(EffectBody::StopPump { pump })
            }
            _ => None,
        }
    }

    pub(crate) fn finish_split_pump(&mut self, source: PayloadRef) -> bool {
        if self.split.source == Some(source)
            && matches!(self.split.state, PumpState::Running | PumpState::Closing)
        {
            self.split.state = PumpState::Finished;
            self.split.progress.clear();
            return true;
        }
        false
    }

    pub(crate) fn is_split_pump(&self, source: PayloadRef) -> bool {
        self.split.source == Some(source) && self.split.state != PumpState::Dormant
    }

    pub(crate) fn accept_split_delivery(
        &mut self,
        source: PayloadRef,
        delivery: SplitDeliveryRef,
        task: TaskIdentity,
        domain: TaskDomainIntent,
    ) -> Result<(), TaskExecutionError> {
        if !self.is_split_pump(source) {
            return Err(TaskExecutionError::Schedule(
                "delivery has no original split pump".to_owned(),
            ));
        }
        if !matches!(domain, TaskDomainIntent::SplitAssignment { .. }) {
            return Err(TaskExecutionError::Schedule(
                "split delivery has no original assignment".to_owned(),
            ));
        };
        if self.task_by_identity_ref(task).is_none() {
            return Err(TaskExecutionError::UnknownOperation);
        }
        if self.split.local_close {
            // The local owner retains any late original payload for disposal.
            return Ok(());
        }
        if let Some(previous) = self.split.tasks.get(&task) {
            if *previous == delivery {
                return Ok(());
            }
            return Err(TaskExecutionError::Schedule(
                "split producer already owns a delivery for this Task".to_owned(),
            ));
        }
        self.split.tasks.insert(task, delivery);
        let stopping = self.terminal_cleanup_started || self.split.state != PumpState::Running;
        if stopping || self.normal_drain_started {
            // The first normal stand-down is final for the producer even if
            // cleanup has since closed the pump or another Task has failed.
            let settlement = if !self.normal_drain_started {
                SplitDeliverySettlement::Local(
                    "split assignment stopped before Admission".to_owned(),
                )
            } else {
                split_delivery::admission(task, Ok(UpdateAdmission::DiscardedNoLongerNeeded))
                    .expect("normal input closure")
            };
            self.split.discard(task, delivery, settlement);
            return Ok(());
        }
        let TaskDomainIntent::SplitAssignment { node, offer, .. } = domain else {
            unreachable!()
        };

        let operation = match self.enqueue(task, domain) {
            Ok((op, UpdateAdmission::Queued)) => op,
            result => {
                let disposition = result.as_ref().map(|(_, a)| *a);
                let settlement =
                    split_delivery::admission(task, disposition).expect("discarded split");
                self.split.discard(task, delivery, settlement);
                return Ok(());
            }
        };
        let previous = self.split.active.insert(
            operation,
            Active {
                task,
                delivery,
                node,
                offer,
                released: false,
            },
        );
        assert!(previous.is_none());
        self.split.by_task.insert(task, operation);
        self.split.admission(delivery, None);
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
            let (task, node, offer) = (row.task, row.node, row.offer);
            let delivery = row.delivery;
            self.task_by_identity(task)
                .expect("released split target")
                .note_split_release(node, offer);
            self.split.notice(EffectBody::PumpOperationReleased {
                pump: self.split.source.expect("registered split pump"),
                delivery,
                operation,
            });
        }
    }

    /// A terminal, a demand withdrawal or a business stop retires the
    /// delivery unless its current call can still supply an exact receipt.
    pub(crate) fn finish_stopped_split(&mut self, operation: TaskOperationId) {
        let Some(row) = self.split.active.get(&operation) else {
            return;
        };
        let task = self
            .task_by_identity_ref(row.task)
            .expect("original split target");
        if task.update_in_flight(operation) {
            return;
        }
        let settlement = if task.input_finished_normally() {
            split_delivery::admission(row.task, Ok(UpdateAdmission::DiscardedNoLongerNeeded))
                .expect("normal input closure")
        } else {
            SplitDeliverySettlement::Local(format!(
                "split delivery stopped for task {}",
                row.task.task_id()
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
        self.split.by_task.remove(&row.task);
        if row.released {
            self.split.tasks.remove(&row.task);
            self.split.notice(EffectBody::PumpOperationSettled {
                pump: self.split.source.expect("registered split pump"),
                delivery: row.delivery,
                operation,
                settlement,
            });
        } else {
            self.split.discard(row.task, row.delivery, settlement);
        }
    }

    pub(crate) fn stop_split_deliveries(&mut self) {
        for op in self.split.active.keys().copied().collect::<Vec<_>>() {
            self.finish_stopped_split(op);
        }
    }

    pub(crate) fn split_local_close_ready(&self) -> bool {
        matches!(self.split.state, PumpState::Dormant | PumpState::Finished)
            && self.split.active.is_empty()
            && self.split.notices.is_empty()
    }

    pub(crate) fn close_local_split_notices(&mut self) {
        assert!(self.split_local_close_ready());
        self.split.local_close = true;
        self.split.progress.clear();
    }

    pub(crate) fn take_split_notice(&mut self) -> Option<EffectBody> {
        self.split.notices.pop_front().or_else(|| {
            (self.split.state == PumpState::Running)
                .then(|| self.split.progress.pop_first().map(|(_, notice)| notice))
                .flatten()
        })
    }
}
