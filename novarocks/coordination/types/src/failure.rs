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
//! Passive execution failures shared by the logical execution and attempt owners.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptFailureClass {
    ExecutionFailure,
    Unsupported,
    ResourceGovernance,
    ContractViolation,
    Cancelled,
    DeadlineExceeded,
    CommitUnknown,
}
use novarocks_cluster_types::WorkerProcessId;
pub use novarocks_execution_types::failure::ClusterMemoryFailure;
use novarocks_execution_types::{
    NodeExecutionRef, SafeDetail, TaskFailurePhase, TaskIdentity, TaskOperationId,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
    operation::OperationKind,
};
use std::{error::Error, fmt, num::NonZeroU16, sync::Arc};

/// Shared identity-refusal reason authored by the FE Task protocol projector.
/// It describes identity-refusal semantics, not remote provenance, a specific
/// identity field, pre-ready state, or independent process replacement.
pub const TASK_PROTOCOL_IDENTITY_MISMATCH_REASON: FailureReason =
    FailureReason::new(domain::QUERY, NonZeroU16::new(15).unwrap());

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutionFailureSite {
    Task {
        identity: TaskIdentity,
        phase: TaskFailurePhase,
    },
    /// A control termination reports no fabricated preparation/execution phase.
    TaskControl {
        identity: TaskIdentity,
    },
    Operation {
        node_execution: NodeExecutionRef,
        operation_id: TaskOperationId,
        kind: OperationKind,
    },
    RootRead {
        root: TaskIdentity,
    },
    Backend {
        process: WorkerProcessId,
    },
    /// A local coordinator failure with no Task/operation acceptance claim.
    Coordinator,
}

/// Facts and the bounded safe rendering cross the boundary together exactly
/// once. No caller can replace only the class or reconstruct facts from text.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionFailureInput {
    fact: FailureFact,
    detail: SafeDetail,
    site: ExecutionFailureSite,
}
impl ExecutionFailureInput {
    pub const fn new(fact: FailureFact, detail: SafeDetail, site: ExecutionFailureSite) -> Self {
        Self { fact, detail, site }
    }
    pub fn from_selected_task(selected: &crate::SelectedTaskTermination) -> Option<Self> {
        use novarocks_execution_types::{AbortCause, TerminationDetail};
        let identity = selected.identity();
        let (fact, detail, site) = match selected.detail() {
            TerminationDetail::Failed(failure) => (
                failure.fact(),
                failure.detail().clone(),
                ExecutionFailureSite::Task {
                    identity,
                    phase: failure.phase(),
                },
            ),
            TerminationDetail::Aborted(cause) => {
                let reason = match cause {
                    AbortCause::PeerTaskFailed => return None,
                    AbortCause::Abandoned => QueryFailureReason::TaskAbandoned,
                    AbortCause::QueryFailed => QueryFailureReason::TaskAborted,
                };
                (
                    reason.failure_fact(),
                    SafeDetail::truncating(cause.as_str()),
                    ExecutionFailureSite::TaskControl { identity },
                )
            }
            TerminationDetail::Canceled(reason) => (
                QueryFailureReason::TaskCancelled.failure_fact(),
                SafeDetail::truncating(reason.as_str()),
                ExecutionFailureSite::TaskControl { identity },
            ),
        };
        Some(Self::new(fact, detail, site))
    }

    pub const fn fact(&self) -> FailureFact {
        self.fact
    }
    pub const fn detail(&self) -> &SafeDetail {
        &self.detail
    }
    pub const fn site(&self) -> ExecutionFailureSite {
        self.site
    }
    pub fn cluster_memory(reason: ClusterMemoryFailure) -> Self {
        let detail = match reason {
            ClusterMemoryFailure::UserLimit(_) => "Distributed user memory limit exceeded",
            ClusterMemoryFailure::TotalLimit(_) => "Distributed total memory limit exceeded",
            ClusterMemoryFailure::Pressure => "Query killed because the cluster is out of memory.",
        };
        Self::new(
            reason.failure_fact(),
            SafeDetail::truncating(detail),
            ExecutionFailureSite::Coordinator,
        )
    }

    pub fn cluster_memory_failure(&self) -> Option<ClusterMemoryFailure> {
        use novarocks_execution_types::failure::memory_reason::*;
        if self.site != ExecutionFailureSite::Coordinator {
            return None;
        }
        let reason = match self.fact.reason() {
            DISTRIBUTED_USER_LIMIT => ClusterMemoryFailure::UserLimit(self.fact.resource()?.limit?),
            DISTRIBUTED_TOTAL_LIMIT => {
                ClusterMemoryFailure::TotalLimit(self.fact.resource()?.limit?)
            }
            CLUSTER_OUT_OF_MEMORY => ClusterMemoryFailure::Pressure,
            _ => return None,
        };
        (self.fact == reason.failure_fact()).then_some(reason)
    }

    pub fn is_no_nodes_available(&self) -> bool {
        self.site == ExecutionFailureSite::Coordinator
            && self.fact == QueryFailureReason::NoNodesAvailable.failure_fact()
    }

    pub fn is_insufficient_workers(&self) -> bool {
        self.site == ExecutionFailureSite::Coordinator
            && self.fact == QueryFailureReason::InsufficientWorkers.failure_fact()
    }
    pub fn attempt_class(&self) -> AttemptFailureClass {
        if self.fact.evidence() == novarocks_execution_types::failure::FailureEvidence::Originating
            && matches!(self.site, ExecutionFailureSite::Coordinator)
            && self.fact.class() == QueryFailureReason::Cancelled.failure_fact().class()
            && self.fact.reason() == QueryFailureReason::Cancelled.failure_fact().reason()
        {
            return AttemptFailureClass::Cancelled;
        }
        if self.fact.evidence() == novarocks_execution_types::failure::FailureEvidence::Originating
            && matches!(self.site, ExecutionFailureSite::Coordinator)
            && self.fact.class() == QueryFailureReason::DeadlineExceeded.failure_fact().class()
            && self.fact.reason() == QueryFailureReason::DeadlineExceeded.failure_fact().reason()
        {
            return AttemptFailureClass::DeadlineExceeded;
        }
        if self.fact.evidence() == novarocks_execution_types::failure::FailureEvidence::Originating
            && matches!(self.site, ExecutionFailureSite::Coordinator)
            && self.fact.class() == QueryFailureReason::CommitUnknown.failure_fact().class()
            && self.fact.reason() == QueryFailureReason::CommitUnknown.failure_fact().reason()
        {
            return AttemptFailureClass::CommitUnknown;
        }
        match self.fact.class() {
            FailureClass::Unsupported => AttemptFailureClass::Unsupported,
            FailureClass::Resource => AttemptFailureClass::ResourceGovernance,
            FailureClass::Invariant => AttemptFailureClass::ContractViolation,
            FailureClass::Unexpected
            | FailureClass::Data
            | FailureClass::Dependency
            | FailureClass::Representation
            | FailureClass::Control => AttemptFailureClass::ExecutionFailure,
        }
    }
    pub fn error_kind(&self) -> QueryExecutionErrorKind {
        match self.attempt_class() {
            AttemptFailureClass::Cancelled => QueryExecutionErrorKind::Cancelled,
            AttemptFailureClass::DeadlineExceeded => QueryExecutionErrorKind::DeadlineExceeded,
            AttemptFailureClass::ResourceGovernance => QueryExecutionErrorKind::Rejected,
            _ => QueryExecutionErrorKind::Failed,
        }
    }
}
/// Owners of elastic coordinator work, used in observations and failures.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ExecutorKind {
    Dispatcher,
    ConnectorIo,
}

impl ExecutorKind {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Dispatcher => "dispatcher",
            Self::ConnectorIo => "connector_io",
        }
    }
}

/// Reasons produced by query coordination itself. Domain errors arriving from
/// Task, operation or root owners retain their original fact without wrapping.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryFailureReason {
    Cancelled,
    DeadlineExceeded,
    /// An actual failed backend connection/process observation. Never a local
    /// read deadline, observation budget, Preparing or plain remote Unavailable.
    BackendLost,
    TransportDeadline,
    TransportRefused,
    TransportCapacity,
    ResultProtocol,
    ActorProtocol,
    ObservationLost,
    PreparationProtocol,
    CommitUnknown,
    TaskAborted,
    TaskAbandoned,
    TaskCancelled,
    BackendFuturePanicked,
    InternalConsumerPanicked,
    SplitAssignmentFailed,
    PreparationFailed,
    LogicalFailureUnspecified,
    LogicalOwnerStopped,
    ExecutorWorkerPanicked,
    DispatchExecutorClosed,
    ExecutorSourceContract,
    NoNodesAvailable,
    ExecutorThreadSpawnFailed,
    InsufficientWorkers,
}
impl FailureProjection for QueryFailureReason {
    fn failure_fact(&self) -> FailureFact {
        let (class, code) = match self {
            Self::Cancelled => (FailureClass::Control, 1),
            Self::DeadlineExceeded => (FailureClass::Control, 2),
            Self::BackendLost => (FailureClass::Dependency, 3),
            Self::TransportDeadline => (FailureClass::Dependency, 4),
            Self::TransportRefused => (FailureClass::Dependency, 5),
            Self::TransportCapacity => (FailureClass::Resource, 13),
            Self::ResultProtocol => (FailureClass::Invariant, 6),
            Self::ActorProtocol => (FailureClass::Invariant, 7),
            Self::ObservationLost => (FailureClass::Dependency, 8),
            Self::PreparationProtocol => (FailureClass::Invariant, 9),
            Self::CommitUnknown => (FailureClass::Unexpected, 10),
            Self::TaskAborted => (FailureClass::Control, 11),
            Self::TaskAbandoned => (FailureClass::Control, 12),
            Self::TaskCancelled => (FailureClass::Control, 27),
            Self::BackendFuturePanicked => (FailureClass::Unexpected, 33),
            Self::InternalConsumerPanicked => (FailureClass::Unexpected, 175),
            Self::SplitAssignmentFailed => (FailureClass::Unexpected, 176),
            Self::PreparationFailed => (FailureClass::Unexpected, 34),
            Self::LogicalFailureUnspecified => (FailureClass::Unexpected, 172),
            Self::LogicalOwnerStopped => (FailureClass::Control, 174),
            Self::ExecutorWorkerPanicked => (FailureClass::Unexpected, 177),
            Self::DispatchExecutorClosed => (FailureClass::Dependency, 178),
            Self::ExecutorSourceContract => (FailureClass::Invariant, 179),
            // Reason 180 was the retired bounded blocking queue refusal.
            Self::NoNodesAvailable => (FailureClass::Dependency, 181),
            Self::ExecutorThreadSpawnFailed => (FailureClass::Resource, 182),
            Self::InsufficientWorkers => (FailureClass::Resource, 183),
        };
        let reason = FailureReason::new(domain::QUERY, NonZeroU16::new(code).unwrap());
        if matches!(self, Self::LogicalOwnerStopped) {
            FailureFact::stop_observation(reason)
        } else {
            FailureFact::new(class, reason)
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryExecutionErrorKind {
    InvalidRequest,
    Rejected,
    Cancelled,
    DeadlineExceeded,
    Failed,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum QueryExecutionErrorBody {
    Application {
        kind: QueryExecutionErrorKind,
        message: Arc<str>,
    },
    Execution(Box<crate::failure::ExecutionFailureInput>),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QueryExecutionError {
    body: QueryExecutionErrorBody,
}
impl QueryExecutionError {
    /// Application/control errors with no domain execution conclusion.
    pub fn new(kind: QueryExecutionErrorKind, message: impl Into<Arc<str>>) -> Self {
        Self {
            body: QueryExecutionErrorBody::Application {
                kind,
                message: message.into(),
            },
        }
    }
    pub fn from_execution(input: crate::failure::ExecutionFailureInput) -> Self {
        Self {
            body: QueryExecutionErrorBody::Execution(Box::new(input)),
        }
    }
    pub fn execution_failure(&self) -> Option<&crate::failure::ExecutionFailureInput> {
        match &self.body {
            QueryExecutionErrorBody::Execution(input) => Some(input.as_ref()),
            QueryExecutionErrorBody::Application { .. } => None,
        }
    }
    pub fn kind(&self) -> QueryExecutionErrorKind {
        match &self.body {
            QueryExecutionErrorBody::Application { kind, .. } => *kind,
            QueryExecutionErrorBody::Execution(input) => input.error_kind(),
        }
    }
    pub fn message(&self) -> &str {
        match &self.body {
            QueryExecutionErrorBody::Application { message, .. } => message,
            QueryExecutionErrorBody::Execution(input) => input.detail().as_str(),
        }
    }
}
impl fmt::Display for QueryExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.message())
    }
}

impl Error for QueryExecutionError {}

/// Runtime failure while preparing one physical attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionFailure {
    error: QueryExecutionError,
}
impl ExecutionFailure {
    pub fn from_input(input: crate::failure::ExecutionFailureInput) -> Self {
        Self {
            error: QueryExecutionError::from_execution(input),
        }
    }
    pub fn input(&self) -> &crate::failure::ExecutionFailureInput {
        self.error
            .execution_failure()
            .expect("typed constructor retains its original failure input")
    }
    pub fn class(&self) -> AttemptFailureClass {
        self.input().attempt_class()
    }
    pub const fn error(&self) -> &QueryExecutionError {
        &self.error
    }
}

impl fmt::Display for ExecutionFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(formatter)
    }
}

impl std::error::Error for ExecutionFailure {}
