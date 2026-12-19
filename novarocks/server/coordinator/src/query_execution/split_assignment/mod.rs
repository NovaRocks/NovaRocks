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

//! Coordinator-side runtime split assignment.
//!
//! Aborting the original scheduler closes all its split sources and senders.
//! Sequence spaces belong to the tasks of this execution.

mod round;
mod scheduler;
mod supervised_source;
mod transport;

#[cfg(novarocks_dev_controls)]
pub(crate) use supervised_source::ContentTargetEarlyClose;
pub(crate) use supervised_source::SupervisedSplitSource;

pub(crate) use round::{
    RoundSplitAssignment, RoundSplitAssignmentStop, RoundSplitEnumeration,
    RoundSplitEnumerationRequest, RoundSplitEnumerationResult, RoundSplitSource,
};
pub(crate) use scheduler::{
    AssignmentTarget, ScanNodeKey, SplitAssignmentSchedulerError, SplitAssignmentStop,
    SplitEnumerationReceipts,
};
#[cfg(test)]
pub(crate) use transport::TaskUpdateTransportErrorKind;
#[cfg(novarocks_dev_controls)]
pub(crate) use transport::WindowDecision;
pub(crate) use transport::{
    AcceptedPlanNode, TargetProgress, TaskUpdateOutcome, TaskUpdateTicket, TaskUpdateTransport,
    TaskUpdateTransportError,
};

// The synchronous test ports have no remote status stream. Give them an
// explicit installed zero-occupancy snapshot for each fixture scan.
#[cfg(test)]
pub(crate) fn installed_test_progress(node: i32) -> Option<TargetProgress> {
    use novarocks_execution_types::*;
    Some(TargetProgress {
        task: TaskIdentity::new(
            QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
            StageId::new(1).unwrap(),
            TaskId::new(1).unwrap(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        version: TaskStatusVersion::FIRST,
        terminal: false,
        operation_limit: 64 << 20,
        update_wait: novarocks_execution_types::MaxWait::default_for(
            novarocks_execution_types::OperationKind::UpdateTask,
        ),
        queues: std::sync::Arc::from([SplitProgress {
            plan_node_id: PlanNodeId::new(node).unwrap(),
            received_through: None,
            dequeued_through: None,
            queued_items: 0,
            queued_bytes: 0,
            window_bytes: 64 << 20,
            closed: false,
        }]),
    })
}
