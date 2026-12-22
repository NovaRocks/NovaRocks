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
use novarocks_execution_types::{SplitSequence, TaskDomainReceipt, TaskIdentity};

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
    Unknown(String),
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
        Ok(UpdateAdmission::Queued) => None,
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
pub fn settle(ack: &OperationReply) -> SplitDeliverySettlement {
    use SplitDeliverySettlement as S;
    if ack.is_applied() {
        let AckPayload::Update(receipt) = ack.payload() else {
            return S::Local("an applied task update carried no update receipt".into());
        };
        let TaskDomainReceipt::SplitAssignment(node) = receipt.receipt() else {
            return S::Local("an applied split update carried no split receipt".into());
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
    } else if ack.dispatch_result() == crate::operation::OperationDispatchResult::TransportUnknown {
        S::Unknown("task update transport outcome is unknown".to_owned())
    } else if matches!(
        coordinator_action(ack.kind(), ack.dispatch_result()),
        CoordinatorAction::StopSendingAndReconcile | CoordinatorAction::Settled
    ) {
        S::DestinationFinished(format!(
            "the task update was answered with {:?}",
            ack.worker_outcome()
        ))
    } else {
        let rejection = ack.worker_outcome().map_or_else(
            || format!("{:?}", ack.dispatch_result()),
            |outcome| format!("{outcome:?}"),
        );
        S::Rejected {
            reason: rejection.clone(),
            detail: format!("the task update was answered with {rejection}"),
        }
    }
}
