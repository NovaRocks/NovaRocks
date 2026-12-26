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

use crate::intent::attempt_receipt::failure_site;
use novarocks_attempt::failure::{
    AttemptFailure, HostFailureKind, HostFailureRef, HostProjectedFailure,
};
use std::fmt;

use novarocks_execution_types::{DescriptorError, RequestError};
/// Why the coordinator task-protocol owners refuse to continue.
#[derive(Clone, Debug)]
pub enum TaskExecutionError {
    /// A local owner has already projected its own fact and safe detail.
    SplitAssignment(Box<crate::split::SplitAssignmentSchedulerError>),
    /// The static schedule cannot be turned into a legal task graph.
    Schedule(String),
    /// A descriptor built from the static schedule is not a legal value.
    Descriptor(DescriptorError),
    /// A request built from the static schedule is not a legal value.
    Request(RequestError),
}

impl fmt::Display for TaskExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SplitAssignment(error) => write!(formatter, "split assignment failed: {error}"),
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
        }
    }
}

impl std::error::Error for TaskExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::SplitAssignment(error) => Some(error.as_ref()),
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
pub fn project_task_error(original: HostFailureRef, error: &TaskExecutionError) -> AttemptFailure {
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
    pub fn preparation_input(&self) -> novarocks_coordination_types::ExecutionFailureInput {
        use novarocks_coordination_types::{
            ExecutionFailureInput, ExecutionFailureSite, QueryFailureReason,
        };
        use novarocks_execution_types::SafeDetail;
        use novarocks_execution_types::failure::FailureProjection;
        match self {
            Self::SplitAssignment(error) => error.execution_failure().unwrap_or_else(|| {
                ExecutionFailureInput::new(
                    QueryFailureReason::SplitAssignmentFailed.failure_fact(),
                    SafeDetail::truncating("split assignment could not deliver the frozen input"),
                    ExecutionFailureSite::Coordinator,
                )
            }),

            Self::Descriptor(error) => ExecutionFailureInput::new(
                error.failure_fact(),
                SafeDetail::truncating("task descriptor violates its frozen contract"),
                ExecutionFailureSite::Coordinator,
            ),
            Self::Request(error) => ExecutionFailureInput::new(
                error.failure_fact(),
                SafeDetail::truncating("task operation request violates its frozen contract"),
                ExecutionFailureSite::Coordinator,
            ),
            Self::Schedule(_) => ExecutionFailureInput::new(
                QueryFailureReason::PreparationProtocol.failure_fact(),
                SafeDetail::truncating("coordinator task protocol could not continue"),
                ExecutionFailureSite::Coordinator,
            ),
        }
    }
}

impl From<crate::creation::GraphError> for TaskExecutionError {
    fn from(error: crate::creation::GraphError) -> Self {
        use crate::creation::GraphError;
        match error {
            GraphError::Schedule(detail) => Self::Schedule(detail),
            GraphError::Descriptor(error) => Self::Descriptor(error),
        }
    }
}
