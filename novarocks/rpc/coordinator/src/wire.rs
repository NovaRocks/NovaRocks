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

//! Pure coordinator RPC wire projections. No scheduling, metrics or logging.

use novarocks_coordination_types::OperationDispatchResult;
use novarocks_execution_types::{
    AdvanceNodeExecutionDomain, NodeExecutionCreationHeader, OperationKind,
};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::domain::{stored_credential, stored_message};
use novarocks_rpc_codec::operation as codec;
use novarocks_rpc_codec::operation::{
    ReceiptHeader, encode_abort_node_execution, encode_advance_node_execution_domain,
    encode_cancel_task, encode_control_operation_batch_with_response_limit, encode_create_task,
    encode_operation_batch_with_response_limit, encode_release_node_execution, encode_update_task,
};
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_codec::{TransportBudget, domain as codec_domain};
use std::time::Duration;

use novarocks_coordination::intent::{AckPayload, OperationAcknowledgement, OperationIntent};
use novarocks_proto::catalog::NodeExecutionCatalogAssignment;

/// Encodes one intent, projecting its own payloads back to the wire.
///
/// Nothing is handed in from outside: an intent carries its payloads behind a
/// fingerprint, and the codec that produced them is the only thing that can
/// recover them. Query options come from the immutable creation header.
pub fn encode_operation(intent: &OperationIntent) -> Result<proto::TaskOperation, String> {
    match intent {
        OperationIntent::CreationHeader(_) => {
            Err("creation header belongs to the Apply envelope".into())
        }
        // The two carriers were frozen once; a send only wraps them in this
        // operation's envelope.
        OperationIntent::CreateTask(request) => Ok(encode_create_task(
            request.envelope(),
            request.parts().fragment().content(),
            request.parts().deployment(),
        )),
        OperationIntent::UpdateTask(request) => {
            let update = codec_domain::encode_neutral_task_domain(
                request.domain(),
                FieldPath::root("update_task"),
            )
            .map_err(|error| error.to_string())?;
            Ok(encode_update_task(request, update))
        }
        OperationIntent::AdvanceNodeExecutionDomain(request) => {
            encode_node_execution_operation(request)
        }
        OperationIntent::CancelTask(request) => Ok(encode_cancel_task(*request)),
        OperationIntent::AbortNodeExecution(request) => Ok(encode_abort_node_execution(*request)),
        OperationIntent::ReleaseNodeExecution(request) => {
            Ok(encode_release_node_execution(*request))
        }
    }
}

fn encode_control(intent: &OperationIntent) -> Result<proto::TaskControlOperation, String> {
    match intent {
        OperationIntent::UpdateTask(request) => codec::encode_withdrawal(request),
        _ => codec::control_operation(encode_operation(intent)?),
    }
    .map_err(|error| error.to_string())
}

pub fn encode_node_execution_operation(
    advance: &AdvanceNodeExecutionDomain,
) -> Result<proto::TaskOperation, String> {
    let domain = codec_domain::encode_neutral_node_execution_domain(
        advance.domain(),
        FieldPath::root("advance_domain"),
    )
    .map_err(|error| error.to_string())?;
    Ok(encode_advance_node_execution_domain(advance, domain))
}

pub fn encode_header(
    header: &NodeExecutionCreationHeader,
) -> Result<proto::NodeExecutionCreationHeader, String> {
    let assignment =
        stored_message::<NodeExecutionCatalogAssignment>(header.catalog_binding().as_ref())
            .ok_or("header catalog assignment is not codec-produced")?;
    let filter = stored_message::<proto::RuntimeFilterContribution>(
        header.initial_runtime_filter().as_ref(),
    )
    .ok_or("header runtime filter is not a codec-produced contribution")?;
    let query_options = stored_message::<proto::QueryOptions>(header.query_options().as_ref())
        .ok_or("header query options are not codec-produced")?;
    let credential = stored_credential(header.initial_credential().material().as_ref())
        .ok_or("header credential is not codec-produced material")?;
    Ok(codec::encode_creation_header(
        header,
        assignment,
        filter.clone(),
        proto::NodeExecutionCredentialDomain {
            credential_domain_id: header.initial_credential().credential_domain_id().get(),
            epoch: header.initial_credential().epoch().get(),
            descriptors: credential.descriptors().to_vec(),
        },
        *query_options,
        std::time::Instant::now(),
    ))
}

pub use crate::apply::{
    self, AckAddress, AckTerminationDiagnostic, EncodedMethodRequest, SentOperation,
};
use crate::apply::{ReceiptFact, ReceiptPayload};
#[cfg(novarocks_dev_controls)]
pub use crate::apply::{
    apply_status_for_test as classify_apply_status, consumes_ack_body_for_outcome,
    h2_source_for_test as task_operation_h2_source,
};

pub fn operation_method(intent: &OperationIntent) -> RpcMethod {
    novarocks_rpc_codec::rpc::operation_method(intent.kind(), intent.requires_control_progress())
}

pub fn apply_method(control: bool) -> RpcMethod {
    if control {
        RpcMethod::ApplyTaskControlOperations
    } else {
        RpcMethod::ApplyTaskOperations
    }
}

pub struct EncodedMethodBatch {
    pub request: EncodedMethodRequest,
    pub items: usize,
    pub deadline: Duration,
}

impl EncodedMethodBatch {
    #[cfg(novarocks_dev_controls)]
    pub fn expires_at(&self, submitted_at: tokio::time::Instant) -> tokio::time::Instant {
        submitted_at + self.deadline
    }
}

fn apply_control(method: RpcMethod) -> Result<bool, String> {
    match method {
        RpcMethod::ApplyTaskControlOperations => Ok(true),
        RpcMethod::ApplyTaskOperations => Ok(false),
        _ => Err("Apply batch crosses RPC methods".into()),
    }
}

#[test]
fn an_observation_read_is_refused_before_the_wire() {
    let method =
        novarocks_rpc_codec::rpc::operation_method(OperationKind::FetchTaskDynamicFilters, false);
    assert!(apply_control(method).is_err());
}

/// A dispatch batch is a single physical request. A creation header has
/// its own budget and reply slot, even when no Task can share the request.
pub fn encode_apply_batch(
    intents: &[OperationIntent],
    budget: TransportBudget,
) -> Result<EncodedMethodBatch, String> {
    let first = intents.first().ok_or("empty Apply request")?;
    let method = operation_method(first);
    let control = apply_control(method)?;
    if intents.iter().any(|i| operation_method(i) != method) {
        return Err("Apply batch crosses RPC methods".into());
    }
    let (header, items) = match first {
        OperationIntent::CreationHeader(header) => (Some(encode_header(header)?), &intents[1..]),
        _ => (None, intents),
    };
    let response = crate::transport::apply_response_limit(budget.message_limits(), method);
    let request = if control {
        if header.is_some() {
            return Err("creation header cannot use the control method".into());
        }
        let operations = items
            .iter()
            .map(encode_control)
            .collect::<Result<Vec<_>, _>>()?;
        EncodedMethodRequest::Control(
            encode_control_operation_batch_with_response_limit(operations, budget, response)
                .map_err(|e| e.to_string())?,
        )
    } else {
        let operations = items
            .iter()
            .map(encode_operation)
            .collect::<Result<Vec<_>, _>>()?;
        EncodedMethodRequest::Ordinary(
            match header {
                Some(header) => codec::encode_creation_batch(header, operations, budget, response),
                None => encode_operation_batch_with_response_limit(operations, budget, response),
            }
            .map_err(|e| e.to_string())?,
        )
    };
    let wait = intents
        .iter()
        .map(|item| item.envelope().max_wait().get().as_millis() as u64)
        .min()
        .ok_or("empty Apply request")?;
    if wait == 0 {
        return Err("expired Apply budget".into());
    }
    Ok(EncodedMethodBatch {
        request,
        items: intents.len(),
        deadline: Duration::from_millis(wait),
    })
}
pub use crate::subscription::{CoveredEventValidationError, validate_covered_event_node_execution};
pub struct AckPayloadProjection {
    pub payload: AckPayload,
    pub termination: Option<AckTerminationDiagnostic>,
}
/// Decode one covered frame with the same strict shared codec as production.
pub use novarocks_rpc_codec::operation::decode_revision_status_event as decode_covered_status_event;
pub struct AcknowledgementProjection {
    pub acknowledgement: OperationAcknowledgement,
    pub termination: Option<AckTerminationDiagnostic>,
    pub reply_contract_violation: bool,
    pub unreadable_ack: Option<String>,
}

fn payload(value: ReceiptPayload) -> AckPayload {
    match value {
        ReceiptPayload::Create(v) => AckPayload::Create(v),
        ReceiptPayload::Update(v) => AckPayload::Update(v),
        ReceiptPayload::NodeExecution(v) => AckPayload::NodeExecution(v),
    }
}

pub fn project_ack_payload(
    kind: OperationKind,
    address: AckAddress,
    receipt: &proto::TaskOperationReceipt,
) -> Result<AckPayloadProjection, String> {
    let projection = apply::project_ack_payload(kind, address, receipt)?;
    Ok(AckPayloadProjection {
        payload: payload(projection.payload),
        termination: projection.termination,
    })
}

pub fn project_acknowledgement(
    item: &SentOperation,
    header: &ReceiptHeader,
    receipt: &proto::TaskOperationReceipt,
) -> AcknowledgementProjection {
    project_receipt(apply::project_acknowledgement(item, header, receipt))
}

pub fn project_apply_response(
    sent: &[SentOperation],
    response: &proto::ApplyTaskOperationsResponse,
) -> Vec<AcknowledgementProjection> {
    apply::project_apply_response(sent, response)
        .into_iter()
        .map(project_receipt)
        .collect()
}

pub fn project_receipt(fact: ReceiptFact) -> AcknowledgementProjection {
    use novarocks_execution_types::OperationResult;
    let ReceiptFact {
        item,
        result,
        termination,
        reply_contract_violation,
    } = fact;
    let mut unreadable_ack = None;
    let acknowledgement = match result {
        Ok(OperationResult::DomainFailure { outcome, failure }) => {
            OperationAcknowledgement::worker_domain_failure(
                item.operation_id,
                item.kind,
                outcome,
                failure,
            )
        }
        Ok(OperationResult::Verdict {
            outcome,
            detail,
            acknowledgement,
        }) => OperationAcknowledgement::worker_receipt(
            item.operation_id,
            item.kind,
            outcome,
            acknowledgement.map_or(AckPayload::None, payload),
        )
        .with_detail(detail),
        Err(detail) => {
            unreadable_ack = Some(detail);
            OperationAcknowledgement::from_dispatch_result(
                item.operation_id,
                item.kind,
                OperationDispatchResult::ApplyReplyContractViolation,
                AckPayload::None,
            )
        }
    };
    AcknowledgementProjection {
        acknowledgement,
        termination,
        unreadable_ack,
        reply_contract_violation,
    }
}
