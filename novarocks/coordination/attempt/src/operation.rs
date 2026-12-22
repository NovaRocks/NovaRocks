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

use novarocks_execution_types::OperationOutcome;

pub use novarocks_coordination_types::{
    IngressRejection, OperationDispatchResult, WorkerReceiptOutcome,
};
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum CoordinatorAction {
    Settled,
    RetryExactRequest,
    FailOperationClosed,
    FailAttempt,
    RetryAfterProgress,
    StopSendingAndReconcile,
}

pub fn coordinator_action(
    kind: novarocks_execution_types::OperationKind,
    result: OperationDispatchResult,
) -> CoordinatorAction {
    use novarocks_execution_types::OperationKind::{AbortNodeExecution, ReleaseNodeExecution};
    let closing = matches!(kind, AbortNodeExecution | ReleaseNodeExecution);

    let receipt = match result {
        OperationDispatchResult::WorkerReceipt(receipt) => receipt,
        // This tagged rejection precedes Worker admission. The original
        // operation retains its deadline and backs off without a new identity.
        OperationDispatchResult::IngressRejected(reason) if reason.is_busy() => {
            return CoordinatorAction::RetryExactRequest;
        }
        OperationDispatchResult::TransportUnknown => return CoordinatorAction::RetryExactRequest,
        OperationDispatchResult::DefinitelyUnsent if closing => {
            return CoordinatorAction::RetryExactRequest;
        }
        OperationDispatchResult::DefinitelyUnsent
        | OperationDispatchResult::IngressRejected(_)
        | OperationDispatchResult::NonWorkerRejected
        | OperationDispatchResult::UnclassifiedRejection
        | OperationDispatchResult::ApplyReplyContractViolation => {
            return CoordinatorAction::FailAttempt;
        }
    };
    match receipt.outcome() {
        OperationOutcome::Accepted | OperationOutcome::Idempotent => CoordinatorAction::Settled,
        OperationOutcome::OperationTimedOut if closing => CoordinatorAction::RetryExactRequest,
        OperationOutcome::OperationTimedOut => CoordinatorAction::FailOperationClosed,
        OperationOutcome::NotReady => CoordinatorAction::RetryAfterProgress,
        OperationOutcome::NodeExecutionTerminalReceipt
        | OperationOutcome::Gone
        | OperationOutcome::TerminalRejected => CoordinatorAction::StopSendingAndReconcile,
        OperationOutcome::OwnerFailed
        | OperationOutcome::IdentityMismatch
        | OperationOutcome::NodeExecutionNotEstablished
        | OperationOutcome::NodeExecutionConflict
        | OperationOutcome::DomainConflict
        | OperationOutcome::InvalidStateOrRequest
        | OperationOutcome::ReplyCapacityExceeded
        | OperationOutcome::ResourceExhausted => CoordinatorAction::FailAttempt,
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    fn receipt(outcome: OperationOutcome) -> OperationDispatchResult {
        OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(outcome))
    }

    #[test]
    fn terminal_receipts_reconcile_instead_of_overriding_task_status() {
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                receipt(OperationOutcome::NodeExecutionTerminalReceipt)
            ),
            CoordinatorAction::StopSendingAndReconcile
        );
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                receipt(OperationOutcome::TerminalRejected)
            ),
            CoordinatorAction::StopSendingAndReconcile
        );
    }

    #[test]
    fn owner_failure_fails_the_attempt_without_replaying_or_reconciling() {
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                receipt(OperationOutcome::OwnerFailed)
            ),
            CoordinatorAction::FailAttempt
        );
    }

    #[test]
    fn transport_unknown_and_explicit_ingress_busy_replay_the_exact_operation() {
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                OperationDispatchResult::TransportUnknown
            ),
            CoordinatorAction::RetryExactRequest
        );
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                receipt(OperationOutcome::ResourceExhausted)
            ),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                receipt(OperationOutcome::ReplyCapacityExceeded)
            ),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                OperationDispatchResult::IngressRejected(IngressRejection::HandoffBlocked,)
            ),
            CoordinatorAction::RetryExactRequest
        );
        for reason in [
            IngressRejection::BodyLimit,
            IngressRejection::UnclassifiedCapacity,
        ] {
            assert_eq!(
                coordinator_action(
                    novarocks_execution_types::OperationKind::UpdateTask,
                    OperationDispatchResult::IngressRejected(reason)
                ),
                CoordinatorAction::FailAttempt
            );
        }
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                OperationDispatchResult::UnclassifiedRejection
            ),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(
                novarocks_execution_types::OperationKind::UpdateTask,
                receipt(OperationOutcome::NotReady)
            ),
            CoordinatorAction::RetryAfterProgress
        );
    }
}
