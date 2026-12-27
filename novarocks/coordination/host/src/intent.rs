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

//! Immutable operation intents, their acknowledgements, and the transport
//! seam.
//!
//! An intent is one frozen request an owner has decided to make. It is minted
//! once, kept behind a shared handle, and replayed verbatim after an unknown
//! transport outcome, so a retry can never be a different request wearing the
//! same operation id. Nothing here touches a wire.

pub mod attempt_receipt;

use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
use std::sync::Arc;
/// One item this transport actually put on the wire.
#[derive(Copy, Clone, Debug)]
pub struct SentOperation {
    pub operation_id: TaskOperationId,
    pub kind: OperationKind,
    pub address: AckAddress,
}

/// What an acknowledgement body must be addressed to.
///
/// A receipt that agrees with itself proves nothing. This is the address the
/// coordinator actually sent to, so a body naming a different task or node execution is
/// refused rather than read as this request's proof.
#[derive(Clone, Copy, Debug)]
pub enum AckAddress {
    Task(TaskIdentity),
    NodeExecution(NodeExecutionRef),
    /// The kind carries no acknowledgement body.
    None,
}

impl From<&OperationIntent> for AckAddress {
    fn from(intent: &OperationIntent) -> Self {
        match intent {
            OperationIntent::CreationHeader(request) => {
                Self::NodeExecution(request.node_execution())
            }
            OperationIntent::CreateTask(request) => Self::Task(request.identity()),
            OperationIntent::UpdateTask(request) => Self::Task(request.identity()),
            OperationIntent::CancelTask(request) => Self::Task(request.identity()),
            OperationIntent::AdvanceNodeExecutionDomain(request) => {
                Self::NodeExecution(request.node_execution())
            }
            OperationIntent::AbortNodeExecution(request) => {
                Self::NodeExecution(request.node_execution())
            }
            OperationIntent::ReleaseNodeExecution(request) => {
                Self::NodeExecution(request.node_execution())
            }
        }
    }
}

impl From<&OperationIntent> for SentOperation {
    fn from(intent: &OperationIntent) -> Self {
        Self {
            operation_id: intent.operation_id(),
            kind: intent.kind(),
            address: AckAddress::from(intent),
        }
    }
}

pub use novarocks_attempt::input::AckPayload;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::{OperationDispatchResult, WorkerReceiptOutcome};
use novarocks_execution_types::{
    AbortNodeExecution, AdvanceNodeExecutionDomain, CancelTask, NodeExecutionCreationHeader,
    OperationKind, OperationOutcome, ReleaseNodeExecution, SafeDetail, TaskDomainUpdate,
    TaskOperationId, UpdateTask,
};
/// One immutable request an owner has decided to make.
#[derive(Clone, Debug)]
pub enum OperationIntent {
    CreationHeader(Arc<NodeExecutionCreationHeader>),
    /// One task's create, holding its frozen parts. Every send of the create
    /// holds the same parts.
    CreateTask(crate::creation::CreateTaskIntent),
    UpdateTask(Arc<UpdateTask>),
    AdvanceNodeExecutionDomain(Arc<AdvanceNodeExecutionDomain>),
    CancelTask(CancelTask),
    AbortNodeExecution(AbortNodeExecution),
    ReleaseNodeExecution(ReleaseNodeExecution),
}

impl OperationIntent {
    pub fn reduce_wait(&mut self, remaining: novarocks_execution_types::MaxWait) {
        match self {
            Self::CreationHeader(request) => {
                if remaining < request.envelope().max_wait() {
                    *request = Arc::new(request.as_ref().clone().with_max_wait(remaining))
                }
            }
            Self::CreateTask(request) => {
                if remaining < request.envelope().max_wait() {
                    *request = request.with_wait(remaining)
                }
            }
            Self::UpdateTask(request) => {
                if remaining < request.envelope().max_wait() {
                    *request = Arc::new(request.as_ref().clone().with_max_wait(remaining))
                }
            }
            Self::AdvanceNodeExecutionDomain(request) => {
                if remaining < request.envelope().max_wait() {
                    *request = Arc::new(request.as_ref().clone().with_max_wait(remaining))
                }
            }
            Self::CancelTask(request) => {
                *request = request.with_max_wait(request.envelope().max_wait().min(remaining))
            }
            Self::AbortNodeExecution(request) => {
                *request = request.with_max_wait(request.envelope().max_wait().min(remaining))
            }
            Self::ReleaseNodeExecution(request) => {
                *request = request.with_max_wait(request.envelope().max_wait().min(remaining))
            }
        }
    }
    pub fn envelope(&self) -> novarocks_execution_types::OperationEnvelope {
        match self {
            Self::CreationHeader(request) => request.envelope(),
            Self::CreateTask(request) => request.envelope(),
            Self::UpdateTask(request) => request.envelope(),
            Self::AdvanceNodeExecutionDomain(request) => request.envelope(),
            Self::CancelTask(request) => request.envelope(),
            Self::AbortNodeExecution(request) => request.envelope(),
            Self::ReleaseNodeExecution(request) => request.envelope(),
        }
    }

    pub fn kind(&self) -> OperationKind {
        self.envelope().kind()
    }
    pub fn operation_id(&self) -> TaskOperationId {
        self.envelope().operation_id()
    }
    pub fn requires_control_progress(&self) -> bool {
        match self {
            Self::UpdateTask(request) => task_domain_requires_control(request.domain()),
            Self::CancelTask(_) | Self::AbortNodeExecution(_) | Self::ReleaseNodeExecution(_) => {
                true
            }
            Self::CreationHeader(_) | Self::CreateTask(_) | Self::AdvanceNodeExecutionDomain(_) => {
                false
            }
        }
    }

    /// The backend process this request is addressed to.
    pub fn worker_process_id(&self) -> WorkerProcessId {
        match self {
            Self::CreationHeader(request) => request.node_execution().worker_process_id(),
            Self::CreateTask(request) => request.identity().worker_process_id(),
            Self::UpdateTask(request) => request.identity().worker_process_id(),
            Self::AdvanceNodeExecutionDomain(request) => {
                request.node_execution().worker_process_id()
            }
            Self::CancelTask(request) => request.identity().worker_process_id(),
            Self::AbortNodeExecution(request) => request.node_execution().worker_process_id(),
            Self::ReleaseNodeExecution(request) => request.node_execution().worker_process_id(),
        }
    }
}

fn task_domain_requires_control(domain: &TaskDomainUpdate) -> bool {
    matches!(domain, TaskDomainUpdate::CloseExchangeDestination { .. })
}

/// One settled operation. A domain failure never fabricates a positive ACK.
#[derive(Debug, Clone)]
pub struct OperationAcknowledgement {
    operation_id: TaskOperationId,
    kind: OperationKind,
    result: std::sync::Arc<OperationAcknowledgementResult>,
}
#[derive(Clone, Debug, PartialEq)]
enum OperationAcknowledgementResult {
    Worker(novarocks_execution_types::operation::OperationResult<AckPayload>),
    NonWorker {
        dispatch: OperationDispatchResult,
        payload: AckPayload,
        detail: Option<SafeDetail>,
        local_failure: Option<LocalAcknowledgementFailure>,
    },
}
#[derive(Clone, Debug, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "The existing paid acknowledgement slot already retains the protocol failure inline; boxing would add a separate allocation on that path."
)]
enum LocalAcknowledgementFailure {
    Protocol(novarocks_coordination_types::ExecutionFailureInput),
    Governance(novarocks_statement_context::statement_error::StatementError),
}
static NO_ACK_PAYLOAD: AckPayload = AckPayload::None;
impl PartialEq for OperationAcknowledgement {
    fn eq(&self, other: &Self) -> bool {
        self.operation_id == other.operation_id
            && self.kind == other.kind
            && self.original_result() == other.original_result()
    }
}
impl OperationAcknowledgement {
    /// Borrow the original local dispatch refusal from its receipt owner.
    pub fn governance_failure(
        &self,
    ) -> Option<&novarocks_statement_context::statement_error::StatementError> {
        match self.original_result() {
            OperationAcknowledgementResult::NonWorker {
                local_failure: Some(LocalAcknowledgementFailure::Governance(error)),
                ..
            } => Some(error),
            _ => None,
        }
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn shares_original_canonical_with(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.result, &other.result)
    }
    fn original_result(&self) -> &OperationAcknowledgementResult {
        &self.result
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
        operation_id: TaskOperationId,
        kind: OperationKind,
        outcome: OperationOutcome,
        payload: AckPayload,
    ) -> Self {
        Self::worker_receipt(operation_id, kind, outcome, payload)
    }
    /// A local refusal is not a Worker receipt. Its original typed failure
    /// travels with the existing non-Worker dispatch result.
    pub fn local_refusal(
        operation_id: TaskOperationId,
        kind: OperationKind,
        failure: novarocks_coordination_types::ExecutionFailureInput,
    ) -> Self {
        Self::local_rejection(
            operation_id,
            kind,
            LocalAcknowledgementFailure::Protocol(failure),
        )
    }

    pub fn local_governance_refusal(
        operation_id: TaskOperationId,
        kind: OperationKind,
        error: novarocks_statement_context::statement_error::StatementError,
    ) -> Self {
        Self::local_rejection(
            operation_id,
            kind,
            LocalAcknowledgementFailure::Governance(error),
        )
    }

    fn local_rejection(
        operation_id: TaskOperationId,
        kind: OperationKind,
        failure: LocalAcknowledgementFailure,
    ) -> Self {
        Self {
            operation_id,
            kind,
            result: std::sync::Arc::new(OperationAcknowledgementResult::NonWorker {
                dispatch: OperationDispatchResult::NonWorkerRejected,
                payload: AckPayload::None,
                detail: None,
                local_failure: Some(failure),
            }),
        }
    }

    pub fn local_failure(&self) -> Option<&novarocks_coordination_types::ExecutionFailureInput> {
        match self.original_result() {
            OperationAcknowledgementResult::NonWorker {
                local_failure: Some(LocalAcknowledgementFailure::Protocol(failure)),
                ..
            } => Some(failure),
            _ => None,
        }
    }

    pub fn worker_receipt(
        operation_id: TaskOperationId,
        kind: OperationKind,
        outcome: OperationOutcome,
        payload: AckPayload,
    ) -> Self {
        Self::from_dispatch_result(
            operation_id,
            kind,
            OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(outcome)),
            payload,
        )
    }
    pub fn worker_domain_failure(
        operation_id: TaskOperationId,
        kind: OperationKind,
        outcome: novarocks_execution_types::operation::DomainFailureOutcome,
        failure: novarocks_execution_types::operation::OperationDomainFailure,
    ) -> Self {
        Self {
            operation_id,
            kind,
            result: std::sync::Arc::new(OperationAcknowledgementResult::Worker(
                novarocks_execution_types::operation::OperationResult::DomainFailure {
                    outcome,
                    failure,
                },
            )),
        }
    }
    #[cfg(any(test, feature = "test-support"))]
    pub fn transport_unknown(operation_id: TaskOperationId, kind: OperationKind) -> Self {
        Self::from_dispatch_result(
            operation_id,
            kind,
            OperationDispatchResult::TransportUnknown,
            AckPayload::None,
        )
    }

    pub fn from_dispatch_result(
        operation_id: TaskOperationId,
        kind: OperationKind,
        dispatch_result: OperationDispatchResult,
        payload: AckPayload,
    ) -> Self {
        let result = match dispatch_result {
            OperationDispatchResult::WorkerReceipt(receipt) => {
                OperationAcknowledgementResult::Worker(
                    novarocks_execution_types::operation::OperationResult::Verdict {
                        outcome: receipt.outcome(),
                        detail: None,
                        acknowledgement: Some(payload),
                    },
                )
            }
            dispatch => OperationAcknowledgementResult::NonWorker {
                dispatch,
                payload,
                detail: None,
                local_failure: (dispatch == OperationDispatchResult::ApplyReplyContractViolation)
                    .then(|| {
                        LocalAcknowledgementFailure::Protocol(apply_reply_contract_violation())
                    }),
            },
        };
        Self {
            operation_id,
            kind,
            result: std::sync::Arc::new(result),
        }
    }
    /// Protocol diagnostics cannot replace a producer's domain failure.
    pub fn with_detail(mut self, detail: Option<SafeDetail>) -> Self {
        match std::sync::Arc::make_mut(&mut self.result) {
            OperationAcknowledgementResult::Worker(
                novarocks_execution_types::operation::OperationResult::Verdict {
                    detail: held, ..
                },
            )
            | OperationAcknowledgementResult::NonWorker { detail: held, .. } => *held = detail,
            OperationAcknowledgementResult::Worker(
                novarocks_execution_types::operation::OperationResult::DomainFailure { .. },
            ) => panic!("a domain failure cannot be rewritten as a protocol diagnostic"),
        }
        self
    }
    pub const fn operation_id(&self) -> TaskOperationId {
        self.operation_id
    }
    pub const fn kind(&self) -> OperationKind {
        self.kind
    }
    pub fn worker_outcome(&self) -> Option<OperationOutcome> {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => Some(result.outcome()),
            OperationAcknowledgementResult::NonWorker { .. } => None,
        }
    }
    pub fn dispatch_result(&self) -> OperationDispatchResult {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => {
                OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                    result.outcome(),
                ))
            }
            OperationAcknowledgementResult::NonWorker { dispatch, .. } => *dispatch,
        }
    }
    pub fn payload(&self) -> &AckPayload {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(
                novarocks_execution_types::operation::OperationResult::Verdict {
                    acknowledgement: Some(payload),
                    ..
                },
            )
            | OperationAcknowledgementResult::NonWorker { payload, .. } => payload,
            _ => &NO_ACK_PAYLOAD,
        }
    }
    pub fn detail(&self) -> Option<&SafeDetail> {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => result.detail(),
            OperationAcknowledgementResult::NonWorker { detail, .. } => detail.as_ref(),
        }
    }
    /// Exact result branch with the acknowledgement body left with its original owner.
    pub fn worker_header(
        &self,
    ) -> Option<novarocks_execution_types::operation::OperationResult<std::convert::Infallible>>
    {
        use novarocks_execution_types::operation::OperationResult;
        match self.original_result() {
            OperationAcknowledgementResult::Worker(OperationResult::Verdict {
                outcome,
                detail,
                ..
            }) => Some(OperationResult::Verdict {
                outcome: *outcome,
                detail: detail.clone(),
                acknowledgement: None,
            }),
            OperationAcknowledgementResult::Worker(OperationResult::DomainFailure {
                outcome,
                failure,
            }) => Some(OperationResult::DomainFailure {
                outcome: *outcome,
                failure: failure.clone(),
            }),
            OperationAcknowledgementResult::NonWorker { .. } => None,
        }
    }
    pub fn is_applied(&self) -> bool {
        matches!(
            self.worker_outcome(),
            Some(OperationOutcome::Accepted | OperationOutcome::Idempotent)
        )
    }
}
fn apply_reply_contract_violation() -> novarocks_coordination_types::ExecutionFailureInput {
    use novarocks_coordination_types::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_execution_types::{
        SafeDetail,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    let reason = FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(106).unwrap());
    ExecutionFailureInput::new(
        FailureFact::new(FailureClass::Invariant, reason),
        SafeDetail::truncating("Apply response violated the negotiated reply limit"),
        ExecutionFailureSite::Coordinator,
    )
}

pub fn workload_failure(
    error: &novarocks_statement_context::statement_error::StatementError,
) -> novarocks_coordination_types::ExecutionFailureInput {
    use novarocks_execution_types::failure::FailureProjection;
    novarocks_coordination_types::ExecutionFailureInput::new(
        error.failure_fact(),
        SafeDetail::truncating_display(format_args!("workload admission failed: {error}")),
        novarocks_coordination_types::ExecutionFailureSite::Coordinator,
    )
}

#[cfg(test)]
mod tests;
