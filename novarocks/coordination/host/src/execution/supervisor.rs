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

use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError, QueryFailureReason,
};
use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
use novarocks_query_admission::CancellationReason;
use novarocks_query_admission::CancellationReason as WorkCancellationReason;
use novarocks_query_admission::PlanningTimeLimit;
use novarocks_statement_context::statement_error::StatementError;
use std::{num::NonZeroUsize, time::Duration};
/// Explicit process bounds used by the logical execution supervisor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalExecutionSupervisorConfig {
    pub(super) operation_wait_caps: novarocks_execution_types::OperationWaitCaps,
    pub(super) rows: LogicalExecutionRowsConfig,
    pub(super) remote_cleanup_timeout: Duration,
    pub(super) task_info_update_interval: Duration,
}

/// Process-fixed bounds for every row-producing logical execution.
///
/// The carrier capacity is fixed by role composition.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalExecutionRowsConfig {
    pub(super) delivery_capacity: NonZeroUsize,
}

impl LogicalExecutionRowsConfig {
    pub const fn new(delivery_capacity: NonZeroUsize) -> Self {
        Self { delivery_capacity }
    }
}

impl LogicalExecutionSupervisorConfig {
    /// Cleanup starts with its own full remote error budget. The client
    /// counter window has its own clock. Every other observation of the
    /// attempt ends with this same budget.
    pub const fn new(
        max_error_duration: Duration,
        operation_wait_caps: novarocks_execution_types::OperationWaitCaps,
        task_info_update_interval: Duration,
        rows: LogicalExecutionRowsConfig,
    ) -> Self {
        assert!(
            !max_error_duration.is_zero(),
            "remote error duration must be nonzero"
        );
        Self {
            operation_wait_caps,
            rows,
            remote_cleanup_timeout: max_error_duration,
            task_info_update_interval,
        }
    }

    pub const fn operation_wait_caps(self) -> novarocks_execution_types::OperationWaitCaps {
        self.operation_wait_caps
    }

    pub const fn task_info_update_interval(self) -> Duration {
        self.task_info_update_interval
    }

    pub const fn remote_cleanup_timeout(self) -> Duration {
        self.remote_cleanup_timeout
    }
}

pub fn planning_time_message(limit: &PlanningTimeLimit) -> String {
    format!("Query exceeded the maximum planning time limit of {limit}")
}

/// Keep workload-owned cancellation facts on the same neutral result boundary
/// as statement cancellation, including its original safe diagnostic.
pub fn governed_cancellation_failure_input(
    reason: WorkCancellationReason,
) -> ExecutionFailureInput {
    let (reason, message) = match reason {
        WorkCancellationReason::ClusterMemory(reason) => {
            return ExecutionFailureInput::cluster_memory(reason);
        }
        WorkCancellationReason::DeadlineExceeded => (
            QueryFailureReason::DeadlineExceeded,
            "query deadline exceeded".to_string(),
        ),
        WorkCancellationReason::PlanningTimeExceeded { limit } => (
            QueryFailureReason::DeadlineExceeded,
            planning_time_message(&limit),
        ),
        WorkCancellationReason::CoordinatorDrainDeadlineExceeded => (
            QueryFailureReason::DeadlineExceeded,
            "COORDINATOR_DRAIN_DEADLINE_EXCEEDED: coordinator drain deadline exceeded".to_string(),
        ),
        WorkCancellationReason::ExplicitKill { .. } => (
            QueryFailureReason::Cancelled,
            "Query execution was interrupted".to_string(),
        ),
        WorkCancellationReason::ExplicitKillConnection { .. } => (
            QueryFailureReason::Cancelled,
            "Query execution was interrupted because the connection was killed".to_string(),
        ),
        WorkCancellationReason::ClientCancelRequested
        | WorkCancellationReason::ClientDisconnected => (
            QueryFailureReason::Cancelled,
            "Query execution was interrupted because the client disconnected".to_string(),
        ),
        WorkCancellationReason::ServerShutdown => (
            QueryFailureReason::Cancelled,
            "Query execution was interrupted because the server is shutting down".to_string(),
        ),
        WorkCancellationReason::StatementAbandoned => (
            QueryFailureReason::Cancelled,
            "Query execution protocol owner was dropped".to_string(),
        ),
        WorkCancellationReason::Requested => (
            QueryFailureReason::Cancelled,
            "Query execution cancellation was requested".to_string(),
        ),
    };
    ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(&message),
        ExecutionFailureSite::Coordinator,
    )
}

/// Project only the actual workload cancellation verdict, without inventing a Task phase.
pub fn cancellation_error(reason: CancellationReason, detail: &'static str) -> QueryExecutionError {
    let reason = match reason {
        CancellationReason::ClusterMemory(_)
        | CancellationReason::PlanningTimeExceeded { .. }
        | CancellationReason::CoordinatorDrainDeadlineExceeded => {
            return QueryExecutionError::from_execution(governed_cancellation_failure_input(
                reason,
            ));
        }
        CancellationReason::DeadlineExceeded => QueryFailureReason::DeadlineExceeded,
        _ => QueryFailureReason::Cancelled,
    };
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        reason.failure_fact(),
        SafeDetail::truncating(detail),
        ExecutionFailureSite::Coordinator,
    ))
}

pub fn work_error(error: StatementError) -> QueryExecutionError {
    if let StatementError::Cancelled(CancellationReason::ClusterMemory(reason)) = error {
        return QueryExecutionError::from_execution(ExecutionFailureInput::cluster_memory(reason));
    }
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        SafeDetail::truncating("query workload control refused the operation"),
        ExecutionFailureSite::Coordinator,
    ))
}
