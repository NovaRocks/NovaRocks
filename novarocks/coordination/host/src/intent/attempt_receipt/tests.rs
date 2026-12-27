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

//! Raw worker receipts and projected local failures must preserve the original send identity.

use novarocks_coordination_types::IngressRejection;
use novarocks_execution_types::operation::OperationResult;

use super::*;
use novarocks_attempt::port_projection::local_protocol_refusal;
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{
    OperationKind, OperationOutcome, SafeDetail,
    operation::{DomainFailureOutcome, OperationDomainFailure},
};
use std::num::NonZeroU64;

fn generation(value: u64) -> AttemptActionId {
    AttemptActionId::new(NonZeroU64::new(value).unwrap())
}

#[test]
fn exact_send_projects_its_original_worker_and_local_branches() {
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let kind = OperationKind::CreateTask;
    let error = local_protocol_refusal(kind, OperationOutcome::ResourceExhausted);
    let detail = SafeDetail::truncating("original worker failure");
    let domain = OperationDomainFailure::new(error.fact(), detail.clone());
    let worker = OperationAcknowledgement::worker_domain_failure(
        operation,
        kind,
        DomainFailureOutcome::ResourceExhausted,
        domain.clone(),
    );
    let local = OperationAcknowledgement::local_refusal(operation, kind, error.clone());
    let projected = worker
        .attempt_observation(operation, generation(2), false, None)
        .unwrap();
    assert_eq!(projected.generation, generation(2));
    assert_eq!(projected.reply.operation_id, operation);
    assert_eq!(projected.reply.kind, kind);
    assert!(matches!(
        projected.reply.result,
        OperationReplyResult::Worker(OperationResult::DomainFailure {
            outcome: DomainFailureOutcome::ResourceExhausted,
            failure,
        }) if failure == domain
    ));

    let projected = local
        .attempt_observation(operation, generation(3), false, None)
        .unwrap();
    assert_eq!(projected.generation, generation(3));
    assert_eq!(projected.reply.worker_outcome(), None);
    assert!(matches!(
        projected.reply.result,
        OperationReplyResult::Local {
            result: LocalDispatchResult::NonWorkerRejected,
            failure: None,
            protocol_failure: Some(ProtocolFailure {
                fact, detail, site: AttemptFailureSite::Attempt,
            }),
            ..
        } if fact == error.fact() && detail == *error.detail()
    ));
    assert!(matches!(
        worker.attempt_observation(
            novarocks_execution_types::testkit::task_operation_id(),
            generation(2),
            false,
            None
        ),
        Err(AttemptReceiptError::WrongOperation)
    ));
    assert!(matches!(
        worker.attempt_observation(
            operation,
            generation(2),
            false,
            Some(HostFailureRef(NonZeroU64::MIN))
        ),
        Err(AttemptReceiptError::WrongWorkloadFailure)
    ));
    let malformed = worker
        .attempt_observation(operation, generation(2), true, None)
        .unwrap();
    assert!(malformed.reply_contract_violation);
    assert_eq!(
        malformed.reply.worker_outcome(),
        Some(OperationOutcome::ResourceExhausted)
    );
}

#[test]
fn original_local_governance_refusal_maps_to_its_retained_host_error() {
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let kind = OperationKind::CreationHeader;
    let original = novarocks_statement_context::statement_error::StatementError::Cancelled(
        novarocks_query_admission::CancellationReason::Requested,
    );
    let refusal =
        OperationAcknowledgement::local_governance_refusal(operation, kind, original.clone());
    assert_eq!(refusal.governance_failure(), Some(&original));
    assert!(refusal.local_failure().is_none());
    assert!(matches!(
        refusal.attempt_observation(operation, generation(2), false, None),
        Err(AttemptReceiptError::WrongWorkloadFailure),
    ));
    let retained = HostFailureRef(NonZeroU64::MIN);
    let observation = refusal
        .attempt_observation(operation, generation(2), false, Some(retained))
        .unwrap();
    assert_eq!(observation.reply.worker_outcome(), None);
    assert_eq!(observation.reply.local_failure(), None);
    assert_eq!(observation.reply.host_failure().unwrap().original, retained);
}

#[test]
fn preflight_refusal_and_transport_unknown_keep_distinct_send_generations() {
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let kind = OperationKind::UpdateTask;
    let unknown = OperationAcknowledgement::transport_unknown(operation, kind);
    let refused = OperationAcknowledgement::from_dispatch_result(
        operation,
        kind,
        OperationDispatchResult::IngressRejected(IngressRejection::RequestPreflight),
        AckPayload::None,
    );
    let unknown = unknown
        .attempt_observation(operation, generation(1), false, None)
        .unwrap();
    let refused = refused
        .attempt_observation(operation, generation(2), false, None)
        .unwrap();
    assert_eq!(unknown.generation, generation(1));
    assert_eq!(refused.generation, generation(2));
    assert_eq!(unknown.reply.worker_outcome(), None);
    assert_eq!(refused.reply.worker_outcome(), None);
    assert!(matches!(
        unknown.reply.result,
        OperationReplyResult::Local {
            result: LocalDispatchResult::TransportUnknown,
            ..
        }
    ));
    assert!(matches!(
        refused.reply.result,
        OperationReplyResult::Local {
            result: LocalDispatchResult::IngressRejected(IngressRejection::RequestPreflight),
            ..
        }
    ));
}
