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

//! The original split-producer delivery verdict, selected once by the core.
use crate::error::TaskExecutionError;
use crate::input::{AckPayload, OperationReply, UpdateAdmission};
use crate::operation::{CoordinatorAction, coordinator_action};
use crate::start::PayloadRef;
use novarocks_execution_types::{
    MaxWait, PlanNodeId, SplitOffer, SplitProgressSnapshot, SplitSequence, TaskDomainReceipt,
    TaskIdentity, TaskStatusVersion,
};

/// One frozen split update for one Task. A Task holds at most one of these
/// until its [`SplitOutcome`].
#[derive(Clone, Copy, Debug)]
pub struct SplitSubmission {
    pub task: TaskIdentity,
    pub node: PlanNodeId,
    pub offer: SplitOffer,
    pub payload: PayloadRef,
    pub queued_bytes: usize,
}

/// The single final verdict of a submission. No later send can read its
/// payload, so the host may release it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SplitOutcome {
    pub task: TaskIdentity,
    pub payload: PayloadRef,
    pub settlement: SplitDeliverySettlement,
}

/// The latest accepted queue facts of one installed or finished Task. The
/// operation limit is net of the response limit field.
#[derive(Clone, Debug)]
pub struct TaskSplitSnapshot {
    pub task: TaskIdentity,
    pub version: TaskStatusVersion,
    pub queues: SplitProgressSnapshot,
    pub terminal: bool,
    pub operation_limit: usize,
    pub update_wait: MaxWait,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AcceptedPlanNode {
    pub plan_node_id: i32,
    pub accepted_through_sequence: u64,
    pub no_more_splits: bool,
    pub no_demand: bool,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SplitDeliverySettlement {
    Accepted(AcceptedPlanNode),
    DestinationFinished(String),
    Rejected { reason: String, detail: String },
    Local(String),
}

pub fn admission(
    task: TaskIdentity,
    result: Result<UpdateAdmission, &TaskExecutionError>,
) -> Option<SplitDeliverySettlement> {
    use SplitDeliverySettlement as S;
    match result {
        // A different update can stop sends before the terminal status
        // arrives. Retain this submission without sending it. The original
        // Task's drain or business stop settles it just like an unresolved
        // reply to an already released split (ADR-0379).
        Ok(UpdateAdmission::Queued | UpdateAdmission::AwaitingTerminalStatus) => None,
        Ok(UpdateAdmission::DiscardedNoLongerNeeded) => Some(S::DestinationFinished(format!(
            "the original owner no longer needs input for task {}",
            task.task_id()
        ))),
        Ok(UpdateAdmission::DiscardedTerminal) => Some(S::Local(format!(
            "task update discarded: task {} is terminal",
            task.task_id()
        ))),
        Err(error) => Some(S::Local(format!(
            "task update refused by the coordinator: {error}"
        ))),
    }
}

/// Called only after the core matched the original UpdateTask operation.
/// A retry or a request to wait for terminal status has no delivery verdict.
pub fn settle(ack: &OperationReply) -> Option<SplitDeliverySettlement> {
    use SplitDeliverySettlement as S;
    Some(if ack.is_applied() {
        let AckPayload::Update(receipt) = ack.payload() else {
            return Some(S::Local(
                "an applied task update carried no update receipt".into(),
            ));
        };
        let TaskDomainReceipt::SplitAssignment(node) = receipt.receipt() else {
            return Some(S::Local(
                "an applied split update carried no split receipt".into(),
            ));
        };
        S::Accepted(AcceptedPlanNode {
            plan_node_id: node.node().get(),
            accepted_through_sequence: node
                .watermark()
                .accepted_through()
                .map_or(0, SplitSequence::get),
            no_more_splits: node.watermark().no_more_splits(),
            no_demand: node.no_demand(),
        })
    } else if matches!(
        coordinator_action(ack.kind(), ack.dispatch_result()),
        CoordinatorAction::RetryExactRequest | CoordinatorAction::StopSendingAndReconcile
    ) {
        return None;
    } else if let Some(outcome) = ack.worker_outcome() {
        S::Rejected {
            reason: format!("{outcome:?}"),
            detail: format!("the task update was answered with {outcome:?}"),
        }
    } else {
        S::Local(format!(
            "the task update failed locally: {:?}",
            ack.dispatch_result()
        ))
    })
}
