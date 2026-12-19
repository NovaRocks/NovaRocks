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

//! Strict batch validation and independently attributable Worker effects.
use novarocks_execution_types::{
    CreateTaskReceipt, NodeExecutionReceipt, NodeExecutionRef, OperationKind, OperationOutcome,
    OperationResult, ReleaseOutcome, TaskIdentity, TaskOperationId, UpdateTaskReceipt,
};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{self as codec, ReceiptHeader, decode_receipt_batch};

/// Only payloads actually present on a receipt. The FE maps absence to
/// its own acknowledgement representation.
pub enum ReceiptPayload {
    Create(Box<CreateTaskReceipt>),
    Update(UpdateTaskReceipt),
    NodeExecution(NodeExecutionReceipt),
    Release {
        receipt: NodeExecutionReceipt,
        outcome: ReleaseOutcome,
    },
}

/// Whether an owner consumes this kind's acknowledgement body.
///
/// `CancelTask` is deliberately absent even though its receipt carries a task
/// status on the wire. Per-task snapshots have exactly one publisher — the
/// status subscription — and reading the same fact from a second path would
/// let two producers publish status with no ordering between them, so a
/// cancel's status is observed through the subscription like every other.
pub(super) const fn consumes_ack_body(kind: OperationKind) -> bool {
    matches!(
        kind,
        OperationKind::CreationHeader
            | OperationKind::CreateTask
            | OperationKind::UpdateTask
            | OperationKind::UpdateNodeExecution
            | OperationKind::AbortNodeExecution
            | OperationKind::ReleaseNodeExecution
    )
}

pub(super) const fn is_applied(outcome: OperationOutcome) -> bool {
    matches!(
        outcome,
        OperationOutcome::Accepted | OperationOutcome::Idempotent
    )
}

/// Whether this exact operation result must carry its typed acknowledgement.
///
/// A repeated Release or Abort can confirm closure without applying
/// anything new. Both need the original node execution's closing state.
pub const fn consumes_ack_body_for_outcome(kind: OperationKind, outcome: OperationOutcome) -> bool {
    if matches!(kind, OperationKind::ReleaseNodeExecution)
        && matches!(outcome, OperationOutcome::NodeExecutionTerminalReceipt)
    {
        return true;
    }
    if matches!(kind, OperationKind::AbortNodeExecution) {
        return matches!(
            outcome,
            OperationOutcome::Accepted
                | OperationOutcome::Idempotent
                | OperationOutcome::NodeExecutionTerminalReceipt
                | OperationOutcome::Gone
        );
    }
    is_applied(outcome) && consumes_ack_body(kind)
}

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

/// Decode the required acknowledgement for the exact operation and address.
pub fn project_ack_payload(
    kind: OperationKind,
    address: AckAddress,
    receipt: &proto::TaskOperationReceipt,
) -> Result<ReceiptPayloadProjection, String> {
    let path = || FieldPath::root("apply_task_operations").field("receipts");
    let Some(proto::task_operation_receipt::Result::Verdict(verdict)) = &receipt.result else {
        return Err(format!(
            "{kind} requires a protocol verdict acknowledgement"
        ));
    };
    let body = verdict
        .ack
        .as_ref()
        .ok_or_else(|| format!("{kind} requires an acknowledgement body for this outcome"))?;
    let mut termination = None;
    let payload = match (kind, body, address) {
        (
            OperationKind::CreateTask,
            proto::task_operation_verdict::Ack::CreateTask(ack),
            AckAddress::Task(identity),
        ) => codec::decode_create_task_ack(ack, identity, path())
            .map(|receipt| ReceiptPayload::Create(Box::new(receipt)))
            .map_err(|error| error.to_string()),
        (
            OperationKind::UpdateTask,
            proto::task_operation_verdict::Ack::UpdateTask(ack),
            AckAddress::Task(identity),
        ) => codec::decode_update_task_ack(ack, identity, path())
            .map(ReceiptPayload::Update)
            .map_err(|error| error.to_string()),
        (
            OperationKind::CreationHeader
            | OperationKind::UpdateNodeExecution
            | OperationKind::AbortNodeExecution,
            proto::task_operation_verdict::Ack::NodeExecution(ack),
            AckAddress::NodeExecution(node_execution),
        ) => codec::decode_node_execution_ack(ack, node_execution, path())
            .map(|(receipt, cause)| {
                termination = cause.map(|cause| AckTerminationDiagnostic {
                    node_execution,
                    cause,
                    release: false,
                });
                ReceiptPayload::NodeExecution(receipt)
            })
            .map_err(|error| error.to_string()),
        (
            OperationKind::ReleaseNodeExecution,
            proto::task_operation_verdict::Ack::ReleaseNodeExecution(ack),
            AckAddress::NodeExecution(node_execution),
        ) => {
            let decoded =
                codec::decode_release_ack(ack, path()).map_err(|error| error.to_string())?;
            termination = decoded
                .termination_cause
                .map(|cause| AckTerminationDiagnostic {
                    node_execution,
                    cause,
                    release: true,
                });
            release_payload(decoded, node_execution)
        }

        (kind, _, _) => Err(format!(
            "an applied {kind} carries an acknowledgement body of another kind"
        )),
    }?;
    Ok(ReceiptPayloadProjection {
        payload,
        termination,
    })
}

pub(super) fn release_payload(
    decoded: codec::DecodedReleaseAck,
    node_execution: NodeExecutionRef,
) -> Result<ReceiptPayload, String> {
    if decoded.node_execution != node_execution {
        return Err(
            "a release acknowledgement names a different node execution than the request"
                .to_owned(),
        );
    }
    Ok(ReceiptPayload::Release {
        receipt: NodeExecutionReceipt::new(decoded.node_execution, decoded.state),
        outcome: decoded.outcome,
    })
}
/// A passive diagnostic fact; only the executor logs it.
#[derive(Clone, Debug)]
pub struct AckTerminationDiagnostic {
    pub node_execution: NodeExecutionRef,
    pub cause: novarocks_execution_types::task_execution::status::AbortCause,
    pub release: bool,
}
pub struct ReceiptPayloadProjection {
    pub payload: ReceiptPayload,
    pub termination: Option<AckTerminationDiagnostic>,
}

pub struct ReceiptFact {
    pub item: SentOperation,
    pub result: Result<OperationResult<ReceiptPayload>, String>,
    pub termination: Option<AckTerminationDiagnostic>,
    pub reply_contract_violation: bool,
}
impl ReceiptFact {
    pub fn worker_outcome(&self) -> Option<OperationOutcome> {
        self.result.as_ref().ok().map(OperationResult::outcome)
    }
}
/// Return exactly one settlement per original position. The strict codec
/// validates order and multiplicity. On a malformed batch, keep independently
/// provable effects by their original IDs, without accepting the batch.
pub fn project_apply_response(
    sent: &[SentOperation],
    response: &proto::ApplyTaskOperationsResponse,
) -> Vec<ReceiptFact> {
    let header = sent
        .first()
        .filter(|s| s.kind == OperationKind::CreationHeader);
    let items = &sent[usize::from(header.is_some())..];
    let ids = items.iter().map(|s| s.operation_id).collect::<Vec<_>>();
    let path = FieldPath::root("apply_task_operations_response");
    let mut projected = Vec::with_capacity(sent.len());
    let mut violation = false;
    match decode_receipt_batch(response, &ids, header.map(|s| s.operation_id), path.clone()) {
        Ok(decoded) => {
            if let (Some(s), Some(h), Some(r)) = (
                header,
                decoded.header_receipt.as_ref(),
                response.header_receipt.as_ref(),
            ) {
                projected.push(project_acknowledgement(s, h, r));
            }
            for ((s, h), r) in items.iter().zip(&decoded.receipts).zip(&response.receipts) {
                projected.push(project_acknowledgement(s, h, r));
            }
        }
        Err(_) => {
            violation = true;
            if let Some(s) = header {
                let exact = response.header_receipt.as_ref().and_then(|r| {
                    let h = codec::decode_receipt_header(r, path.clone().field("header_receipt"))
                        .ok()?;
                    (h.operation_id() == s.operation_id).then(|| project_acknowledgement(s, &h, r))
                });
                projected
                    .push(exact.unwrap_or_else(|| invalid(s, "unusable creation header receipt")));
            }
            // Index the identity even when the result or its acknowledgement
            // is unusable. Only decode a result for a unique expected ID.
            let mut by_id = std::collections::HashMap::new();
            for (index, r) in response.receipts.iter().enumerate() {
                if let Ok(id) =
                    codec::decode_receipt_id(r, path.clone().field("receipts").index(index))
                {
                    by_id
                        .entry(id)
                        .and_modify(|entry| *entry = None)
                        .or_insert(Some((index, r)));
                }
            }
            for s in items {
                let exact = by_id
                    .remove(&s.operation_id)
                    .flatten()
                    .and_then(|(index, r)| {
                        let h = codec::decode_receipt_header(
                            r,
                            path.clone().field("receipts").index(index),
                        )
                        .ok()?;
                        Some(project_acknowledgement(s, &h, r))
                    });
                projected.push(
                    exact.unwrap_or_else(|| {
                        invalid(s, "missing, ambiguous or invalid Apply receipt")
                    }),
                );
            }
        }
    }
    if let Some(h) = header
        && projected[0]
            .worker_outcome()
            .is_some_and(|v| !is_applied(v))
        && projected[1..]
            .iter()
            .any(|p| p.worker_outcome().is_some_and(is_applied))
    {
        // A positive Task receipt contradicts a rejected header. A rejection
        // cannot clear the caller's responsibility for this node execution.
        projected[0] = invalid(h, "rejected creation header with an admitted Task");
    }
    if violation || projected.iter().any(|p| p.result.is_err()) {
        for p in &mut projected {
            p.reply_contract_violation = true;
        }
    }
    projected
}

fn invalid(item: &SentOperation, detail: &str) -> ReceiptFact {
    ReceiptFact {
        item: *item,
        result: Err(detail.to_owned()),
        termination: None,
        reply_contract_violation: true,
    }
}

pub fn project_acknowledgement(
    item: &SentOperation,
    header: &ReceiptHeader,
    receipt: &proto::TaskOperationReceipt,
) -> ReceiptFact {
    let outcome = header.outcome();
    let (result, termination) = if consumes_ack_body_for_outcome(item.kind, outcome) {
        let projected = match project_ack_payload(item.kind, item.address, receipt) {
            Ok(value) => value,
            Err(detail) => return invalid(item, &detail),
        };
        (
            OperationResult::Verdict {
                outcome,
                detail: header.detail().cloned(),
                acknowledgement: Some(projected.payload),
            },
            projected.termination,
        )
    } else {
        (
            header.result().clone().map_ack(|never| match never {}),
            None,
        )
    };
    ReceiptFact {
        item: *item,
        result: Ok(result),
        termination,
        reply_contract_violation: false,
    }
}
