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

use novarocks_execution_contract::OperationOutcome;

/// A verdict that was actually produced by a Worker operation.
///
/// The execution contract now contains only the closed Worker verdict set.
/// This wrapper keeps receipt settlement distinct from coordinator transport and
/// observation results at the query coordination boundary.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct WorkerReceiptOutcome(OperationOutcome);

impl WorkerReceiptOutcome {
    pub const fn from_contract(outcome: OperationOutcome) -> Self {
        Self(outcome)
    }

    pub const fn outcome(self) -> OperationOutcome {
        self.0
    }
}

/// A rejection before Worker admission has no Worker verdict for this send.
/// An earlier send of the same operation may still have an unknown outcome.
/// Its category is carried by RPC ingress metadata.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum IngressRejection {
    WaitingCapacity,
    BodyLimit,
    UnclassifiedCapacity,
}

/// The results of dispatching one immutable Worker operation.
///
/// A Worker receipt carries a validated Worker verdict. An ingress refusal
/// settles only its own send. Losing the transport response leaves the remote
/// effect unknown and authorizes replaying only that exact request.
/// Observation and destination delivery have separate event types.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum OperationDispatchResult {
    WorkerReceipt(WorkerReceiptOutcome),
    IngressRejected(IngressRejection),
    NonWorkerRejected,
    TransportUnknown,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum CoordinatorAction {
    Settled,
    RetryExactRequest,
    FailOperationClosed,
    FailAttempt,
    RetryAfterProgress,
    StopSendingAndReconcile,
}

pub fn coordinator_action(result: OperationDispatchResult) -> CoordinatorAction {
    let receipt = match result {
        OperationDispatchResult::WorkerReceipt(receipt) => receipt,
        // Current Task admission fails this attempt closed. D06 may retry a
        // provably pre-admission busy response only with a bounded owner.
        OperationDispatchResult::IngressRejected(_) => return CoordinatorAction::FailAttempt,
        OperationDispatchResult::NonWorkerRejected => return CoordinatorAction::FailAttempt,
        OperationDispatchResult::TransportUnknown => return CoordinatorAction::RetryExactRequest,
    };
    match receipt.outcome() {
        OperationOutcome::Accepted | OperationOutcome::Idempotent => CoordinatorAction::Settled,
        OperationOutcome::OperationTimedOut => CoordinatorAction::FailOperationClosed,
        OperationOutcome::ReleaseNotReady
        | OperationOutcome::AdmissionTicketStillActive
        | OperationOutcome::NotReady
        | OperationOutcome::PreparationBusy => CoordinatorAction::RetryAfterProgress,
        OperationOutcome::ParticipationTerminalReceipt
        | OperationOutcome::Gone
        | OperationOutcome::TerminalRejected => CoordinatorAction::StopSendingAndReconcile,
        OperationOutcome::OwnerFailed
        | OperationOutcome::IdentityMismatch
        | OperationOutcome::ParticipationNotEstablished
        | OperationOutcome::ParticipationConflict
        | OperationOutcome::DomainConflict
        | OperationOutcome::LeaseExpired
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
            coordinator_action(receipt(OperationOutcome::ParticipationTerminalReceipt)),
            CoordinatorAction::StopSendingAndReconcile
        );
        assert_eq!(
            coordinator_action(receipt(OperationOutcome::TerminalRejected)),
            CoordinatorAction::StopSendingAndReconcile
        );
    }

    #[test]
    fn owner_failure_fails_the_attempt_without_replaying_or_reconciling() {
        assert_eq!(
            coordinator_action(receipt(OperationOutcome::OwnerFailed)),
            CoordinatorAction::FailAttempt
        );
    }

    #[test]
    fn only_transport_unknown_replays_the_exact_operation() {
        assert_eq!(
            coordinator_action(OperationDispatchResult::TransportUnknown),
            CoordinatorAction::RetryExactRequest
        );
        assert_eq!(
            coordinator_action(receipt(OperationOutcome::ResourceExhausted)),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(receipt(OperationOutcome::ReplyCapacityExceeded)),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(OperationDispatchResult::IngressRejected(
                IngressRejection::WaitingCapacity,
            )),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(OperationDispatchResult::NonWorkerRejected),
            CoordinatorAction::FailAttempt
        );
        assert_eq!(
            coordinator_action(receipt(OperationOutcome::AdmissionTicketStillActive)),
            CoordinatorAction::RetryAfterProgress
        );
    }
}
