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

//! The coordinator task-protocol owners' closed failure set.
//!
//! Every variant is a fail-closed protocol or capacity fact. None of them is
//! a hint to try something weaker: there is no fallback path, no guessed
//! default, and no message-text classification anywhere in this module.

#[cfg(test)]
use novarocks_execution_types::OperationOutcome;
use std::fmt;
#[cfg(test)]
use std::time::Duration;

use crate::task_execution::intent::attempt_receipt::failure_site;
use novarocks_attempt::failure::{
    AttemptFailure, HostFailureKind, HostFailureRef, HostProjectedFailure,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution::task_execution::{DescriptorError, RequestError};
#[cfg(test)]
use novarocks_execution::task_execution::{DomainConflict, NodeExecutionRef, OperationKind};

/// Why a task-status subscription can no longer represent its frozen
/// node execution. Identity violations are not transport uncertainty and must
/// never select attempt recovery.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionObservationFailure {
    Transport(&'static str),
    ConnectionLost,
    ForeignProcess,
    IdentityViolation(&'static str),
}

impl NodeExecutionObservationFailure {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Transport(state) | Self::IdentityViolation(state) => state,
            Self::ForeignProcess => "foreign_process",
            Self::ConnectionLost => "connection_lost",
        }
    }
}

/// Why the coordinator task-protocol owners refuse to continue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskExecutionError {
    Workload(novarocks_query::statement_error::StatementError),
    /// A local owner has already projected its own fact and safe detail.
    SplitAssignment(crate::query_execution::split_assignment::SplitAssignmentSchedulerError),
    /// The static schedule cannot be turned into a legal task graph.
    Schedule(String),
    /// A descriptor built from the static schedule is not a legal value.
    Descriptor(DescriptorError),
    /// A request built from the static schedule is not a legal value.
    Request(RequestError),
    /// A backend's status subscription settled somewhere resubscribing cannot
    /// repair, so this attempt has no observation of that backend left.
    NodeExecutionUnobservable {
        backend: WorkerProcessId,
        state: NodeExecutionObservationFailure,
    },
}

impl fmt::Display for TaskExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SplitAssignment(error) => write!(formatter, "split assignment failed: {error}"),
            Self::Workload(error) => std::fmt::Display::fmt(error, formatter),
            Self::Schedule(detail) => write!(
                formatter,
                "static schedule is not schedulable as a task graph: {detail}"
            ),
            Self::Descriptor(error) => {
                write!(formatter, "task descriptor is not a legal value: {error}")
            }
            Self::Request(error) => write!(
                formatter,
                "task protocol request is not a legal value: {error}"
            ),

            Self::NodeExecutionUnobservable { backend, state } => write!(
                formatter,
                "node execution on worker {backend} is no longer observable: task status subscription {}",
                state.as_str()
            ),
        }
    }
}

impl std::error::Error for TaskExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Workload(error) => Some(error),
            _ => None,
        }
    }
}

impl From<DescriptorError> for TaskExecutionError {
    fn from(error: DescriptorError) -> Self {
        Self::Descriptor(error)
    }
}

impl From<RequestError> for TaskExecutionError {
    fn from(error: RequestError) -> Self {
        Self::Request(error)
    }
}

/// The original TaskExecutionError remains in its canonical host record.
/// Projection uses its existing typed author, preserving the original site.
pub(crate) fn project_task_error(
    original: HostFailureRef,
    error: &TaskExecutionError,
) -> AttemptFailure {
    let input = error.preparation_input();
    AttemptFailure::Host(HostProjectedFailure {
        original,
        kind: HostFailureKind::Execution,
        class: input.attempt_class(),
        site: failure_site(input.site()),
    })
}

impl TaskExecutionError {
    /// Boundary projection, not a second Task conclusion or a recovery gate.
    pub(crate) fn preparation_input(
        &self,
    ) -> novarocks_query::execution_error::ExecutionFailureInput {
        use novarocks_execution_types::SafeDetail;
        use novarocks_execution_types::failure::FailureProjection;
        use novarocks_query::execution_error::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        match self {
            Self::Workload(error) => {
                return ExecutionFailureInput::new(
                    error.failure_fact(),
                    // StatementError contains only producer-defined scalar facts,
                    // not Backend payloads or arbitrary exception messages.
                    SafeDetail::truncating_display(format_args!(
                        "workload admission failed: {error}"
                    )),
                    ExecutionFailureSite::Coordinator,
                );
            }
            Self::SplitAssignment(error) => {
                return error.execution_failure().unwrap_or_else(|| {
                    ExecutionFailureInput::new(
                        QueryFailureReason::SplitAssignmentFailed.failure_fact(),
                        SafeDetail::truncating(
                            "split assignment could not deliver the frozen input",
                        ),
                        ExecutionFailureSite::Coordinator,
                    )
                });
            }
            _ => {}
        }
        let (reason, site) = match self {
            Self::Descriptor(error) => {
                return ExecutionFailureInput::new(
                    error.failure_fact(),
                    SafeDetail::truncating("task descriptor violates its frozen contract"),
                    ExecutionFailureSite::Coordinator,
                );
            }
            Self::Request(error) => {
                return ExecutionFailureInput::new(
                    error.failure_fact(),
                    SafeDetail::truncating("task operation request violates its frozen contract"),
                    ExecutionFailureSite::Coordinator,
                );
            }
            Self::NodeExecutionUnobservable {
                backend,
                state:
                    NodeExecutionObservationFailure::ConnectionLost
                    | NodeExecutionObservationFailure::ForeignProcess,
            } => (
                QueryFailureReason::BackendLost,
                ExecutionFailureSite::Backend { process: *backend },
            ),
            Self::NodeExecutionUnobservable {
                backend,
                state: NodeExecutionObservationFailure::Transport(_),
            } => (
                QueryFailureReason::ObservationLost,
                ExecutionFailureSite::Backend { process: *backend },
            ),
            _ => (
                QueryFailureReason::PreparationProtocol,
                ExecutionFailureSite::Coordinator,
            ),
        };
        ExecutionFailureInput::new(
            reason.failure_fact(),
            SafeDetail::truncating("coordinator task protocol could not continue"),
            site,
        )
    }
}

#[cfg(test)]
mod tests;
