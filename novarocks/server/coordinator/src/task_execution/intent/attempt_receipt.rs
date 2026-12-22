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

use super::{AckPayload, OperationAcknowledgement, OperationAcknowledgementResult};
use crate::task_execution::operation::OperationDispatchResult;
use novarocks_attempt::{
    failure::{
        AttemptFailureSite, HostFailureKind, HostFailureRef, HostProjectedFailure, ProtocolFailure,
    },
    input::{LocalDispatchResult, OperationObservation, OperationReply, OperationReplyResult},
};
use novarocks_execution_types::TaskOperationId;
use novarocks_query::execution_error::ExecutionFailureSite;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AttemptReceiptError {
    WrongOperation,
    WrongWorkloadFailure,
    InvalidDispatchResult,
}

impl OperationAcknowledgement {
    /// Project the retained original on its executor. The Source supplies the
    /// already-retained error/contribution references and owns the passive
    /// input's backing through its actual retirement.
    pub(crate) fn attempt_observation(
        &self,
        operation: TaskOperationId,
        generation: novarocks_coordination_types::AttemptActionId,
        reply_contract_violation: bool,
        retained_workload: Option<HostFailureRef>,
    ) -> Result<OperationObservation, AttemptReceiptError> {
        if self.operation_id() != operation {
            return Err(AttemptReceiptError::WrongOperation);
        }
        let workload = match self.dispatch_result() {
            OperationDispatchResult::NonWorkerRejected if self.local_failure().is_none() => {
                self.governance_failure()
            }
            _ => None,
        };
        if workload.is_some() != retained_workload.is_some() {
            return Err(AttemptReceiptError::WrongWorkloadFailure);
        }

        let result = match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => {
                OperationReplyResult::Worker(result.clone())
            }
            OperationAcknowledgementResult::NonWorker {
                dispatch,
                payload: AckPayload::None,
                detail,
                ..
            } => {
                let result = match dispatch {
                    OperationDispatchResult::IngressRejected(rejection) => {
                        LocalDispatchResult::IngressRejected(*rejection)
                    }
                    OperationDispatchResult::UnclassifiedRejection => {
                        LocalDispatchResult::UnclassifiedRejection
                    }
                    OperationDispatchResult::DefinitelyUnsent => {
                        LocalDispatchResult::DefinitelyUnsent
                    }
                    OperationDispatchResult::NonWorkerRejected => {
                        LocalDispatchResult::NonWorkerRejected
                    }
                    OperationDispatchResult::ApplyReplyContractViolation => {
                        LocalDispatchResult::ApplyReplyContractViolation
                    }
                    OperationDispatchResult::TransportUnknown => {
                        LocalDispatchResult::TransportUnknown
                    }
                    OperationDispatchResult::WorkerReceipt(_) => {
                        return Err(AttemptReceiptError::InvalidDispatchResult);
                    }
                };
                let failure = workload.zip(retained_workload).map(|(error, original)| {
                    let typed =
                        crate::task_execution::error::TaskExecutionError::Workload(error.clone())
                            .preparation_input();
                    HostProjectedFailure {
                        original,
                        kind: HostFailureKind::Workload,
                        class: typed.attempt_class(),
                        site: failure_site(typed.site()),
                    }
                });
                let protocol_failure = self.local_failure().map(|typed| ProtocolFailure {
                    fact: typed.fact(),
                    detail: typed.detail().clone(),
                    site: failure_site(typed.site()),
                });
                OperationReplyResult::Local {
                    result,
                    failure,
                    protocol_failure,
                    detail: detail.clone(),
                }
            }
            OperationAcknowledgementResult::NonWorker { .. } => {
                return Err(AttemptReceiptError::InvalidDispatchResult);
            }
        };
        Ok(OperationObservation {
            generation,
            reply_contract_violation,
            reply: OperationReply {
                operation_id: operation,
                kind: self.kind(),
                result,
            },
        })
    }
}

pub(in crate::task_execution) fn failure_site(site: ExecutionFailureSite) -> AttemptFailureSite {
    match site {
        ExecutionFailureSite::Task { identity, phase } => {
            AttemptFailureSite::Task { identity, phase }
        }
        ExecutionFailureSite::TaskControl { identity } => {
            AttemptFailureSite::TaskControl { identity }
        }
        ExecutionFailureSite::Operation {
            node_execution,
            operation_id,
            kind,
        } => AttemptFailureSite::Operation {
            node_execution,
            operation_id,
            kind,
        },
        ExecutionFailureSite::RootRead { root } => AttemptFailureSite::RootRead { root },
        ExecutionFailureSite::Backend { process } => AttemptFailureSite::Backend { process },
        ExecutionFailureSite::Coordinator => AttemptFailureSite::Attempt,
    }
}

#[cfg(test)]
mod tests;
