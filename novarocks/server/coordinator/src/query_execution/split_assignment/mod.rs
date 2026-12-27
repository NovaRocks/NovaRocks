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

#[cfg(test)]
mod scheduler;
pub(crate) mod source;
#[cfg(novarocks_dev_controls)]
pub(crate) mod window;

use novarocks_coordination::split::{ScanNodeKey, SplitAssignmentSchedulerError};
pub(crate) fn open_failure(
    scan: ScanNodeKey,
    cause: novarocks_query::preparation::contract::DistributedQueryError,
) -> SplitAssignmentSchedulerError {
    SplitAssignmentSchedulerError::DeferredOpen {
        scan,
        input: cause.clone().into_execution_failure_input(),
        cause: std::sync::Arc::new(cause),
    }
}

/// An installed Task with an empty queue.
#[cfg(test)]
pub(crate) fn installed_test_progress(
    node: i32,
) -> novarocks_attempt::split_delivery::TaskSplitSnapshot {
    use novarocks_execution_types::*;
    novarocks_attempt::split_delivery::TaskSplitSnapshot {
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
    }
}
