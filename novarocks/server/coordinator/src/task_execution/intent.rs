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

pub(super) mod attempt_receipt;

use std::sync::Arc;

use crate::task_execution::operation::{OperationDispatchResult, WorkerReceiptOutcome};
pub use novarocks_attempt::input::AckPayload;
use novarocks_cluster_types::WorkerProcessId;
#[cfg(test)]
use novarocks_execution::task_execution::FetchTaskDynamicFilters;
use novarocks_execution_types::{
    AbortParticipation, AdvanceParticipationDomain, CancelTask, OperationKind, OperationOutcome,
    ParticipationCreationHeader, ReleaseParticipation, SafeDetail, TaskDomainUpdate,
    TaskOperationId, UpdateTask,
};
/// One immutable request an owner has decided to make.
#[derive(Clone, Debug)]
pub enum OperationIntent {
    CreationHeader(Arc<ParticipationCreationHeader>),
    /// One task's create, holding its frozen parts. Every send of the create
    /// holds the same parts.
    CreateTask(super::creation::CreateTaskIntent),
    UpdateTask(Arc<UpdateTask>),
    AdvanceParticipationDomain(Arc<AdvanceParticipationDomain>),
    CancelTask(CancelTask),
    AbortParticipation(AbortParticipation),
    ReleaseParticipation(ReleaseParticipation),
    #[cfg(test)]
    FetchTaskDynamicFilters(FetchTaskDynamicFilters),
}

impl OperationIntent {
    pub(crate) fn reduce_wait(&mut self, remaining: novarocks_execution_types::MaxWait) {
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
            Self::AdvanceParticipationDomain(request) => {
                if remaining < request.envelope().max_wait() {
                    *request = Arc::new(request.as_ref().clone().with_max_wait(remaining))
                }
            }
            Self::CancelTask(request) => {
                *request = request.with_max_wait(request.envelope().max_wait().min(remaining))
            }
            Self::AbortParticipation(request) => {
                *request = request.with_max_wait(request.envelope().max_wait().min(remaining))
            }
            Self::ReleaseParticipation(request) => {
                *request = request.with_max_wait(request.envelope().max_wait().min(remaining))
            }
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(_) => {}
        }
    }
    pub fn kind(&self) -> OperationKind {
        match self {
            Self::CreationHeader(request) => request.envelope().kind(),
            Self::CreateTask(request) => request.envelope().kind(),
            Self::UpdateTask(request) => request.envelope().kind(),
            Self::AdvanceParticipationDomain(request) => request.envelope().kind(),
            Self::CancelTask(request) => request.envelope().kind(),
            Self::AbortParticipation(request) => request.envelope().kind(),
            Self::ReleaseParticipation(request) => request.envelope().kind(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(request) => request.envelope().kind(),
        }
    }

    pub fn operation_id(&self) -> TaskOperationId {
        match self {
            Self::CreationHeader(request) => request.envelope().operation_id(),
            Self::CreateTask(request) => request.envelope().operation_id(),
            Self::UpdateTask(request) => request.envelope().operation_id(),
            Self::AdvanceParticipationDomain(request) => request.envelope().operation_id(),
            Self::CancelTask(request) => request.envelope().operation_id(),
            Self::AbortParticipation(request) => request.envelope().operation_id(),
            Self::ReleaseParticipation(request) => request.envelope().operation_id(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(request) => request.envelope().operation_id(),
        }
    }
    pub(crate) fn method(&self) -> novarocks_rpc_codec::rpc::RpcMethod {
        let only_close = match self {
            Self::UpdateTask(request) => {
                !request.domains().is_empty()
                    && request.domains().iter().all(task_domain_requires_control)
            }
            _ => false,
        };
        novarocks_rpc_codec::rpc::operation_method(self.kind(), only_close)
    }
    pub(crate) fn requires_control_progress(&self) -> bool {
        use novarocks_rpc_codec::rpc::{CoordinatorRpcLane, RpcTrafficClass};
        self.method().contract().traffic
            == RpcTrafficClass::Coordinator(CoordinatorRpcLane::LifecycleControl)
    }

    /// The backend process this request is addressed to.
    pub fn worker_process_id(&self) -> WorkerProcessId {
        match self {
            Self::CreationHeader(request) => request.participation().worker_process_id(),
            Self::CreateTask(request) => request.identity().worker_process_id(),
            Self::UpdateTask(request) => request.identity().worker_process_id(),
            Self::AdvanceParticipationDomain(request) => {
                request.participation().worker_process_id()
            }
            Self::CancelTask(request) => request.identity().worker_process_id(),
            Self::AbortParticipation(request) => request.participation().worker_process_id(),
            Self::ReleaseParticipation(request) => request.participation().worker_process_id(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(request) => request.identity().worker_process_id(),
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
#[expect(
    clippy::large_enum_variant,
    reason = "Canonical replies use the original boxed cell array and intake messages box the whole acknowledgement; keeping the complete result inline preserves by-value construction and clone paths without an additional result allocation."
)]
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
    Protocol(novarocks_query::execution_error::ExecutionFailureInput),
    Governance(novarocks_workload_control::WorkError),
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
    pub fn governance_failure(&self) -> Option<&novarocks_workload_control::WorkError> {
        match self.original_result() {
            OperationAcknowledgementResult::NonWorker {
                local_failure: Some(LocalAcknowledgementFailure::Governance(error)),
                ..
            } => Some(error),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) fn shares_original_canonical_with(&self, other: &Self) -> bool {
        std::sync::Arc::ptr_eq(&self.result, &other.result)
    }
    fn original_result(&self) -> &OperationAcknowledgementResult {
        &self.result
    }
    #[cfg(test)]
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
    pub(crate) fn local_refusal(
        operation_id: TaskOperationId,
        kind: OperationKind,
        failure: novarocks_query::execution_error::ExecutionFailureInput,
    ) -> Self {
        Self::local_rejection(
            operation_id,
            kind,
            LocalAcknowledgementFailure::Protocol(failure),
        )
    }

    pub(crate) fn local_governance_refusal(
        operation_id: TaskOperationId,
        kind: OperationKind,
        error: novarocks_workload_control::WorkError,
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

    pub(crate) fn local_failure(
        &self,
    ) -> Option<&novarocks_query::execution_error::ExecutionFailureInput> {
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
    #[cfg(test)]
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
                        LocalAcknowledgementFailure::Protocol(
                            super::protocol_facts::apply_reply_contract_violation(),
                        )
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
