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

//! Immutable neutral NodeExecution decisions retained with each exact request.
//! Shared receipts are borrowed by Arc, never reconstructed from later state.

use super::{DomainRefusal, RequestResult, RequestSettlement, RootDrainVerdict};
use crate::creation::{PayloadId, RequestReplyTag};
use novarocks_execution_types::{
    AbortCause, CreateTaskReceipt, DomainVersion, FinalTaskInfo, NodeExecutionDomainReceipt,
    NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationOutcome, ReleaseOutcome,
    TaskDomainReceipt, TaskIdentity, TaskStatus,
};
use std::sync::Arc;

/// One actual NodeExecution decision, including its
/// first-wins termination cause. It is never reconstructed from a host view.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeExecutionAcknowledgement {
    pub outcome: OperationOutcome,
    pub receipt: Arc<NodeExecutionReceipt>,
    pub termination_cause: Option<AbortCause>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionReplyBody {
    Verdict(RequestResult),
    Create {
        outcome: OperationOutcome,
        receipt: Arc<CreateTaskReceipt>,
    },
    Task {
        outcome: OperationOutcome,
        status: Arc<TaskStatus>,
    },
    NodeExecution(NodeExecutionAcknowledgement),
    Release {
        node_execution: NodeExecutionRef,
        release: ReleaseOutcome,
        state: NodeExecutionState,
        termination_cause: Option<AbortCause>,
    },
    FinalInfo(Arc<FinalTaskInfo>),
    RootDrain(RootDrainVerdict),
    TaskDomain {
        outcome: OperationOutcome,
        receipts: Arc<Vec<TaskDomainReceipt>>,
    },
    NodeExecutionDomain {
        outcome: OperationOutcome,
        receipt: NodeExecutionDomainReceipt,
        acknowledgement: NodeExecutionAcknowledgement,
    },
    Domain(DomainRefusal),
    ReadPayload {
        version: DomainVersion,
        payload: PayloadId,
        outcome: OperationOutcome,
    },
}
impl NodeExecutionReplyBody {
    pub fn matches(&self, result: RequestResult) -> bool {
        self.result() == result
    }
    pub(crate) fn result(&self) -> RequestResult {
        match self {
            Self::Verdict(result) => *result,
            Self::Create { outcome, .. } | Self::Task { outcome, .. } => {
                RequestResult::Outcome(*outcome)
            }
            Self::NodeExecution(ack) => RequestResult::Outcome(ack.outcome),
            Self::Release { release, .. } => RequestResult::Outcome(match release {
                ReleaseOutcome::Released => OperationOutcome::Accepted,
                ReleaseOutcome::AlreadyTerminal => OperationOutcome::NodeExecutionTerminalReceipt,
            }),
            Self::FinalInfo(_) => RequestResult::Outcome(OperationOutcome::Accepted),
            Self::RootDrain(verdict) => RequestResult::Outcome(match verdict {
                RootDrainVerdict::Published(_) | RootDrainVerdict::AlreadyTerminal(_) => {
                    OperationOutcome::Accepted
                }
                RootDrainVerdict::Illegal | RootDrainVerdict::VersionExhausted => {
                    OperationOutcome::InvalidStateOrRequest
                }
            }),
            Self::TaskDomain { outcome, .. }
            | Self::NodeExecutionDomain { outcome, .. }
            | Self::ReadPayload { outcome, .. } => RequestResult::Outcome(*outcome),
            Self::Domain(refusal) => RequestResult::Outcome(refusal.outcome.outcome()),
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeExecutionRequestSettlement {
    pub settlement: RequestSettlement,
    pub task: Option<TaskIdentity>,
    pub body: Arc<NodeExecutionReplyBody>,
}
impl std::ops::Deref for NodeExecutionRequestSettlement {
    type Target = RequestSettlement;
    fn deref(&self) -> &Self::Target {
        &self.settlement
    }
}
impl NodeExecutionRequestSettlement {
    pub(super) fn new(
        request: RequestReplyTag,
        task: Option<TaskIdentity>,
        body: Arc<NodeExecutionReplyBody>,
    ) -> Self {
        Self {
            settlement: RequestSettlement {
                request,
                result: body.result(),
            },
            task,
            body,
        }
    }
    pub(super) fn verdict(
        request: RequestReplyTag,
        task: Option<TaskIdentity>,
        result: RequestResult,
    ) -> Self {
        Self::new(
            request,
            task,
            Arc::new(NodeExecutionReplyBody::Verdict(result)),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::retention::MonotonicInstant;
    use novarocks_execution_types::{DomainProgression, TaskOperationId, TaskState};
    use std::num::NonZeroU64;
    use std::time::Duration;

    fn operation() -> TaskOperationId {
        let mut bytes = [71; 16];
        bytes[6] = 0x70;
        bytes[8] = 0x80;
        TaskOperationId::try_from_bytes(bytes).unwrap()
    }

    #[test]
    fn root_drain_preserves_typed_verdict_and_its_exact_operation_result() {
        for (verdict, outcome) in [
            (RootDrainVerdict::Published(19), OperationOutcome::Accepted),
            (
                RootDrainVerdict::AlreadyTerminal(TaskState::Finished),
                OperationOutcome::Accepted,
            ),
            (
                RootDrainVerdict::Illegal,
                OperationOutcome::InvalidStateOrRequest,
            ),
            (
                RootDrainVerdict::VersionExhausted,
                OperationOutcome::InvalidStateOrRequest,
            ),
        ] {
            let body = NodeExecutionReplyBody::RootDrain(verdict);
            assert!(
                matches!(body, NodeExecutionReplyBody::RootDrain(original) if original == verdict)
            );
            assert!(body.matches(RequestResult::Outcome(outcome)));
            assert!(!body.matches(RequestResult::TimeoutWhileAccepted));
        }
    }

    #[test]
    fn domain_receipts_share_the_original_arc_and_payload_reads_keep_the_exact_version() {
        let receipts = Arc::new(vec![TaskDomainReceipt::TaskDynamicFilter {
            accepted_version: Some(DomainVersion::FIRST),
            progression: DomainProgression::Apply,
        }]);
        let original = NodeExecutionReplyBody::TaskDomain {
            outcome: OperationOutcome::Idempotent,
            receipts: receipts.clone(),
        };
        let body = original.clone();
        let NodeExecutionReplyBody::TaskDomain {
            receipts: same_receipts,
            ..
        } = &body
        else {
            panic!("the original typed receipt must survive")
        };
        assert!(
            Arc::ptr_eq(same_receipts, &receipts),
            "cloning a reply body preserves the original receipt allocation"
        );
        assert!(body.matches(RequestResult::Outcome(OperationOutcome::Idempotent)));
        let version = DomainVersion::new(31).unwrap();
        let payload = PayloadId(37);
        let body = NodeExecutionReplyBody::ReadPayload {
            version,
            payload,
            outcome: OperationOutcome::Accepted,
        };
        assert!(
            matches!(body, NodeExecutionReplyBody::ReadPayload { version: same_version, payload: same_payload, outcome: OperationOutcome::Accepted } if same_version == version && same_payload == payload)
        );
        assert!(body.matches(RequestResult::Outcome(OperationOutcome::Accepted)));
    }

    #[test]
    fn settlement_result_is_derived_from_its_same_body_and_keeps_the_original_request() {
        let request = RequestReplyTag {
            token: NonZeroU64::new(41).unwrap(),
            operation: operation(),
            deadline: MonotonicInstant::from_origin(Duration::from_nanos(43)),
        };
        let body = Arc::new(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
            OperationOutcome::TerminalRejected,
        )));
        let settlement = NodeExecutionRequestSettlement::new(request, None, body.clone());
        assert!(Arc::ptr_eq(&settlement.body, &body));
        assert_eq!(settlement.request, request);
        assert_eq!(settlement.task, None);
        assert_eq!(
            settlement.result,
            RequestResult::Outcome(OperationOutcome::TerminalRejected)
        );
        assert!(settlement.body.matches(settlement.result));
        let timeout = NodeExecutionRequestSettlement::verdict(
            request,
            None,
            RequestResult::TimeoutWhileAccepted,
        );
        assert_eq!(timeout.request, request);
        assert_eq!(timeout.result, RequestResult::TimeoutWhileAccepted);
        assert!(timeout.body.matches(timeout.result));
        assert!(
            !timeout
                .body
                .matches(RequestResult::Outcome(OperationOutcome::Accepted))
        );
    }
}
