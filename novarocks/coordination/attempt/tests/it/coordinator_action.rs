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

use novarocks_attempt::operation::{
    CoordinatorAction::*, IngressRejection, OperationDispatchResult as Result,
    WorkerReceiptOutcome, coordinator_action,
};
use novarocks_execution_types::{OperationKind as Kind, OperationOutcome as Outcome};

fn worker(outcome: Outcome) -> Result {
    Result::WorkerReceipt(WorkerReceiptOutcome::from_contract(outcome))
}

#[test]
fn only_idempotent_close_methods_retry_a_pre_application_expiry_or_an_unsent_call() {
    for kind in [Kind::AbortNodeExecution, Kind::ReleaseNodeExecution] {
        for result in [
            worker(Outcome::OperationTimedOut),
            Result::DefinitelyUnsent,
            Result::TransportUnknown,
            Result::IngressRejected(IngressRejection::HandoffBlocked),
            Result::IngressRejected(IngressRejection::DataJobsFull),
        ] {
            assert_eq!(coordinator_action(kind, result), RetryExactRequest);
        }
        for result in [
            worker(Outcome::OwnerFailed),
            worker(Outcome::IdentityMismatch),
            worker(Outcome::ResourceExhausted),
            worker(Outcome::NodeExecutionNotEstablished),
            Result::IngressRejected(IngressRejection::BodyLimit),
            Result::NonWorkerRejected,
            Result::ApplyReplyContractViolation,
            Result::UnclassifiedRejection,
        ] {
            assert_eq!(coordinator_action(kind, result), FailAttempt);
        }
    }
    for kind in [
        Kind::CreateTask,
        Kind::UpdateTask,
        Kind::UpdateNodeExecution,
        Kind::CreationHeader,
        Kind::CancelTask,
    ] {
        assert_eq!(
            coordinator_action(kind, worker(Outcome::OperationTimedOut)),
            FailOperationClosed
        );
        assert_ne!(
            coordinator_action(kind, Result::DefinitelyUnsent),
            RetryExactRequest
        );
    }
}
