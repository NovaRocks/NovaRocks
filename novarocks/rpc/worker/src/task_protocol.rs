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

//! task-protocol RPC boundary.
//!
//! This is the adapter-owned contract between generated GRPC handlers
//! and a role-local task owner. The RPC service stays thin: it hands a wire
//! request to this port and encodes what comes back, so nothing above it
//! interprets a wire shape and nothing below it names one.
//!
//! Ordinary and small-control mutation methods, one status subscription, and
//! two typed observation reads. The bounded Root data plane has its own reader.

use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use novarocks_execution_types::task_execution::identity::{TaskIdentity, TaskOperationId};

use novarocks_execution_types::task_execution::operation::OperationOutcome;
use novarocks_execution_types::task_execution::status::TaskFailureCategory;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::TransportBudget;

use novarocks_rpc_codec::operation::{
    DecodedCreationHeader, DecodedOperation, decode_apply_response_limit,
    decode_control_operation_batch, decode_ordinary_operation_batch, decode_receipt_header,
    encode_receipt, encode_reply_capacity_refusal, wire_size,
};
use novarocks_rpc_codec::{
    domain::encode_task_dynamic_filter_domain, identity::encode_task_identity,
};
use prost::Message;
use tokio_stream::Stream;

use crate::rpc_ingress::RpcIngressOwnership;
use crate::static_package_admission::StaticPackageAdmission;
use novarocks_worker::{HostRejection, OperationReceipt, TaskDynamicFilterRead};

/// The Tower-owned request clock carried into task operation dispatch.
#[derive(Clone, Copy, Debug)]
pub struct TaskIngressTiming {
    arrival: Instant,
    deadline: Instant,
}

impl TaskIngressTiming {
    pub fn new(arrival: Instant, deadline: Instant) -> Self {
        Self { arrival, deadline }
    }

    pub fn starting_now() -> Self {
        let arrival = Instant::now();
        Self::new(arrival, arrival + Duration::from_secs(300))
    }

    #[cfg(test)]
    pub(crate) fn test_deadline() -> Instant {
        Self::starting_now().deadline
    }

    pub(crate) fn operation_deadline(self, max_wait: Duration) -> Instant {
        self.deadline.min(self.arrival + max_wait)
    }
}

/// Server-side status event stream of one logical query-by-backend
/// subscription.
pub type TaskStatusEventStream =
    Pin<Box<dyn Stream<Item = Result<proto::TaskStatusStreamEvent, tonic::Status>> + Send>>;

/// The acknowledgement body carried by one task-operation receipt.
pub type TaskOperationReceiptAck = proto::task_operation_verdict::Ack;

/// Role-local authority that linearly applies one already decoded task
/// operation. It never receives a raw RPC request.
#[tonic::async_trait]
pub trait TaskOperationBatchApplier: Send + Sync {
    /// Read pending original handoffs without acquiring Worker resources.
    fn ingress_pressure(&self) -> novarocks_worker::WorkerIngressPressure;

    /// Only owner-free codec recorders may accept the component helpers
    /// without a real RPC context. Production owners require that context
    /// before any header preflight or operation handoff can occur.
    fn validate_ingress_ownership(
        &self,
        ownership: Option<&Arc<RpcIngressOwnership>>,
    ) -> Result<(), tonic::Status>;

    /// Applies one domain operation and returns its role-owned receipt.
    ///
    /// The operation is handed over by value because a create carries a
    /// short-lived creation input that is moved, never cloned, to whichever
    /// owner wins that identity's creation, and is otherwise dropped unread.
    /// `deadline` is the original ingress deadline, never a fresh wait granted
    /// when this future eventually gets polled.
    async fn apply_task_operation(
        &self,
        operation: DecodedOperation,
        deadline: Instant,
        ownership: Option<Arc<RpcIngressOwnership>>,
    ) -> Result<proto::TaskOperationReceipt, tonic::Status>;

    /// The receiving process clamps the original wire wait to its own policy.
    fn wait_caps(&self) -> novarocks_execution_types::OperationWaitCaps;

    /// Validate this header before any Task in the same call enters Worker.
    async fn apply_creation_header(
        &self,
        header: DecodedCreationHeader,
        deadline: Instant,
        ownership: Option<Arc<RpcIngressOwnership>>,
    ) -> Result<proto::TaskOperationReceipt, tonic::Status>;

    /// The compiled-package resource gate this process composed. A plan-tree
    /// process composes none, and its creates pass with their carrier unread.
    fn static_package_admission(&self) -> Option<&StaticPackageAdmission> {
        None
    }
}

/// Decodes one bounded operation batch and delegates each item in request
/// order to its role-local owner.
///
/// There is no longer a confidentiality gate in front of this. It existed
/// because vended material crossed here and was legal only on an encrypted
/// transport; material no longer crosses at all, so the gate had nothing left
/// to guard (CAD-1 D1).
pub async fn apply_task_operations(
    applier: &dyn TaskOperationBatchApplier,
    request: proto::ApplyTaskOperationsRequest,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    apply_task_operations_at(applier, request, TaskIngressTiming::starting_now()).await
}

pub async fn apply_task_operations_at(
    applier: &dyn TaskOperationBatchApplier,
    request: proto::ApplyTaskOperationsRequest,
    timing: TaskIngressTiming,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    apply_task_operations_with_ownership_at(applier, request, timing, None).await
}

pub(crate) async fn apply_task_operations_with_ownership_at(
    applier: &dyn TaskOperationBatchApplier,
    request: proto::ApplyTaskOperationsRequest,
    timing: TaskIngressTiming,
    ownership: Option<Arc<RpcIngressOwnership>>,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    applier.validate_ingress_ownership(ownership.as_ref())?;
    let budget = apply_budget(ownership.as_deref())?;
    let root = FieldPath::root("apply_task_operations");
    let decoded = decode_ordinary_operation_batch(&request, budget, root.clone(), timing.arrival)
        .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    let response = ApplyResponseBudget::new(
        request.response_max_bytes,
        decoded.operations.len() + usize::from(decoded.creation_header.is_some()),
        false,
        budget,
        root,
    )?;
    let operations = decoded.operations;
    // A compiled-package process bounds every create's package here, before
    // any owner classifies its identity, so a replay is gated like a winner.

    if let Some(admission) = applier.static_package_admission() {
        admission
            .admit_ordinary_batch(&operations, FieldPath::root("apply_task_operations"))
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    }
    // Control batches never enter this check. Once any item has been
    // dispatched only the ordered, per-item receipts can describe its effect.
    if let Some(owner) = &ownership {
        crate::rpc_ingress::check_deadline(owner.deadline())?;
    }
    let pressure = applier.ingress_pressure();
    if pressure != Default::default() {
        let blocked = |pressure| {
            response.blocked_dispatch(
                pressure,
                decoded.creation_header.as_ref(),
                &operations,
                timing,
                applier.wait_caps(),
            )
        };
        if blocked(pressure)? && blocked(applier.ingress_pressure())? {
            crate::rpc_ingress::check_deadline(timing.deadline)?;
            return Err(
                novarocks_rpc_transport::ingress::IngressRejection::HandoffBlocked
                    .status("Worker is waiting to hand off an original request"),
            );
        }
    }
    apply_decoded_operations(
        applier,
        decoded.creation_header,
        operations,
        timing,
        ownership,
        response,
    )
    .await
}

/// Validates the closed control schema and awaits each original owner in order.
/// Its RPC ingress class remains independently admitted.
pub async fn apply_task_control_operations(
    applier: &dyn TaskOperationBatchApplier,
    request: proto::ApplyTaskControlOperationsRequest,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    apply_task_control_operations_at(applier, request, TaskIngressTiming::starting_now()).await
}

pub async fn apply_task_control_operations_at(
    applier: &dyn TaskOperationBatchApplier,
    request: proto::ApplyTaskControlOperationsRequest,
    timing: TaskIngressTiming,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    apply_task_control_operations_with_ownership_at(applier, request, timing, None).await
}

pub(crate) async fn apply_task_control_operations_with_ownership_at(
    applier: &dyn TaskOperationBatchApplier,
    request: proto::ApplyTaskControlOperationsRequest,
    timing: TaskIngressTiming,
    ownership: Option<Arc<RpcIngressOwnership>>,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    applier.validate_ingress_ownership(ownership.as_ref())?;
    let budget = apply_budget(ownership.as_deref())?;
    let operations = decode_control_operation_batch(
        &request,
        budget,
        FieldPath::root("apply_task_control_operations"),
    )
    .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    let response = ApplyResponseBudget::new(
        request.response_max_bytes,
        operations.len(),
        true,
        budget,
        FieldPath::root("apply_task_control_operations"),
    )?;
    apply_decoded_operations(applier, None, operations, timing, ownership, response).await
}

fn apply_budget(owner: Option<&RpcIngressOwnership>) -> Result<TransportBudget, tonic::Status> {
    match owner {
        Some(ingress) => ingress.apply_budget(),
        // Only component recorders can pass validation without an ingress owner.
        None => Ok(TransportBudget::DEFAULT),
    }
}

struct ApplyResponseBudget {
    method: &'static str,
    declared: usize,
    limit: usize,
    refusal_bytes: usize,
    remaining_refusal_bytes: usize,
    used: usize,
}

impl ApplyResponseBudget {
    fn new(
        declared: u64,
        count: usize,
        control: bool,
        budget: TransportBudget,
        path: FieldPath,
    ) -> Result<Self, tonic::Status> {
        let declared = decode_apply_response_limit(declared, path)
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?
            .get() as usize;
        let server_limit = budget.message_limits().response_max_bytes(control);
        let limit = declared.min(server_limit);
        let refusal_bytes =
            wire_size::minimum_reply_capacity_refusal().map_err(receipt_size_error)?;
        let remaining_refusal_bytes = count
            .checked_mul(refusal_bytes)
            .ok_or_else(|| tonic::Status::internal("Apply refusal reservation overflowed"))?;
        if remaining_refusal_bytes > limit {
            return Err(tonic::Status::invalid_argument(
                "Apply reply limit cannot hold one minimum refusal per operation",
            ));
        }
        Ok(Self {
            method: if control {
                "ApplyTaskControlOperations"
            } else {
                "ApplyTaskOperations"
            },
            declared,
            limit,
            refusal_bytes,
            remaining_refusal_bytes,
            used: 0,
        })
    }

    // Other positions need at least their refusal. A preceding receipt
    // can be shorter than its bound, so do not spend that bound here.
    fn blocked_dispatch(
        &self,
        pressure: novarocks_worker::WorkerIngressPressure,
        header: Option<&DecodedCreationHeader>,
        operations: &[DecodedOperation],
        timing: TaskIngressTiming,
        caps: novarocks_execution_types::OperationWaitCaps,
    ) -> Result<bool, tonic::Status> {
        let available = self.limit - self.remaining_refusal_bytes + self.refusal_bytes;
        let now = Instant::now();
        if let Some(header) = header {
            let envelope = header.envelope();
            if now >= timing.operation_deadline(caps.clamp(envelope.kind(), envelope.max_wait()))
                || wire_size::creation_header_reply_bound().map_err(receipt_size_error)? > available
            {
                // The codec permits only dependent creates behind a header.
                return Ok(false);
            }
            if pressure.creation_header {
                return Ok(true);
            }
        }
        for op in operations {
            let affected = match op {
                DecodedOperation::CreateTask(_) => pressure.process_rejection || pressure.create,
                DecodedOperation::UpdateTask(_) | DecodedOperation::UpdateNodeExecution(_) => {
                    pressure.process_rejection || pressure.rejected_update || pressure.update
                }
                DecodedOperation::CancelTask(_)
                | DecodedOperation::AbortNodeExecution(_)
                | DecodedOperation::ReleaseNodeExecution(_) => false,
            };
            let envelope = op.envelope();
            if affected
                && now < timing.operation_deadline(caps.clamp(envelope.kind(), envelope.max_wait()))
                && wire_size::scalar_operation_reply_bound(op).map_err(receipt_size_error)?
                    <= available
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn take_item(&mut self, index: usize, id: TaskOperationId, bound: usize) -> bool {
        self.remaining_refusal_bytes -= self.refusal_bytes;
        let fits = bound <= self.limit - self.used - self.remaining_refusal_bytes;
        if !fits {
            tracing::debug!(method = self.method, outcome = "reply_capacity_exceeded",
                operation = ?id, item_index = index, declared_response_max_bytes = self.declared,
                response_max_bytes = self.limit, used_bytes = self.used, receipt_bound_bytes = bound,
                "Apply item refused before operation execution");
        }
        fits
    }

    fn note_receipt(
        &mut self,
        receipt: &proto::TaskOperationReceipt,
        bound: usize,
    ) -> Result<(), tonic::Status> {
        let bytes = wire_size::batch_item(receipt.encoded_len()).map_err(receipt_size_error)?;
        if bytes > bound {
            return Err(tonic::Status::internal(
                "Apply receipt exceeded its preflight size bound",
            ));
        }
        self.used += bytes;
        Ok(())
    }
}

fn receipt_size_error(error: wire_size::WireSizeError) -> tonic::Status {
    tonic::Status::internal(format!("Apply receipt size estimation failed: {error:?}"))
}

/// Applies each decoded item in request order.
///
/// The batch owns its decoded items, and each is handed to the applier by
/// value. An item that is refused here, before the applier, drops whatever it
/// carried unread -- including a create's input -- exactly as an item the
/// Worker answers from an existing identity does.
async fn apply_decoded_operations(
    applier: &dyn TaskOperationBatchApplier,
    header: Option<DecodedCreationHeader>,
    operations: Vec<DecodedOperation>,
    timing: TaskIngressTiming,
    ownership: Option<Arc<RpcIngressOwnership>>,
    mut response: ApplyResponseBudget,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    if let Some(owner) = &ownership {
        crate::rpc_ingress::check_deadline(owner.deadline())?;
    }
    let caps = applier.wait_caps();
    let mut admitted = true;
    let mut header_receipt = None;
    if let Some(header) = header {
        let envelope = header.envelope();
        let id = envelope.operation_id();
        let deadline = timing.operation_deadline(caps.clamp(envelope.kind(), envelope.max_wait()));
        let expired = Instant::now() >= deadline;
        let immediate = expired.then(|| refusal(id, OperationOutcome::OperationTimedOut));
        let bound = match &immediate {
            Some(receipt) => wire_size::batch_item(receipt.encoded_len()),
            None => wire_size::creation_header_reply_bound(),
        }
        .map_err(receipt_size_error)?;
        let receipt = if response.take_item(0, id, bound) {
            let receipt = match immediate {
                Some(receipt) => receipt,
                None => {
                    applier
                        .apply_creation_header(header, deadline, ownership.clone())
                        .await?
                }
            };
            response.note_receipt(&receipt, bound)?;
            receipt
        } else {
            let receipt = encode_reply_capacity_refusal(id);
            response.note_receipt(&receipt, response.refusal_bytes)?;
            receipt
        };
        let decoded = decode_receipt_header(&receipt, FieldPath::root("header_receipt"))
            .map_err(|err| tonic::Status::internal(err.to_string()))?;
        admitted = matches!(
            decoded.outcome(),
            OperationOutcome::Accepted | OperationOutcome::Idempotent
        );
        header_receipt = Some(receipt);
    }
    let mut receipts = Vec::with_capacity(operations.len());
    for (index, operation) in operations.into_iter().enumerate() {
        let envelope = operation.envelope();
        let id = envelope.operation_id();
        let deadline = timing.operation_deadline(caps.clamp(envelope.kind(), envelope.max_wait()));
        let immediate = if !admitted {
            Some(refusal(id, OperationOutcome::NodeExecutionNotEstablished))
        } else if Instant::now() >= deadline {
            Some(refusal(id, OperationOutcome::OperationTimedOut))
        } else {
            None
        };
        let bound = match &immediate {
            Some(receipt) => wire_size::batch_item(receipt.encoded_len()),
            None => wire_size::scalar_operation_reply_bound(&operation),
        }
        .map_err(receipt_size_error)?;
        if !response.take_item(index + usize::from(header_receipt.is_some()), id, bound) {
            let receipt = encode_reply_capacity_refusal(id);
            response.note_receipt(&receipt, response.refusal_bytes)?;
            receipts.push(receipt);
            continue;
        }
        let receipt = match immediate {
            Some(receipt) => receipt,
            None => {
                applier
                    .apply_task_operation(operation, deadline, ownership.clone())
                    .await?
            }
        };
        response.note_receipt(&receipt, bound)?;
        receipts.push(receipt);
    }
    Ok(proto::ApplyTaskOperationsResponse {
        receipts,
        header_receipt,
    })
}

pub(crate) fn refusal(
    id: TaskOperationId,
    outcome: OperationOutcome,
) -> proto::TaskOperationReceipt {
    encode_receipt(
        id,
        novarocks_execution_types::operation::OperationResult::Verdict {
            outcome,
            detail: None,
            acknowledgement: None,
        },
    )
}

/// Maps a role-owner rejection onto the status code of a wire read that has no
/// in-band outcome field.
pub fn host_rejection_status(rejection: HostRejection) -> tonic::Status {
    let detail = rejection.detail().as_str().to_owned();
    match rejection.category() {
        TaskFailureCategory::Protocol => tonic::Status::invalid_argument(detail),
        TaskFailureCategory::ResourceExhausted => tonic::Status::resource_exhausted(detail),
        TaskFailureCategory::Unsupported => tonic::Status::unimplemented(detail),
        TaskFailureCategory::Execution
        | TaskFailureCategory::Exchange
        | TaskFailureCategory::Internal => tonic::Status::internal(detail),
    }
}

/// Projects one task's dynamic-filter advertisement onto its RPC read
/// response without treating an unprojectable payload as an empty version.
pub fn encode_dynamic_filter_read(
    identity: TaskIdentity,
    read: Option<&TaskDynamicFilterRead>,
) -> Result<proto::FetchTaskDynamicFiltersResponse, HostRejection> {
    let (version, domains) = match read {
        Some(read) => {
            let domain = encode_task_dynamic_filter_domain(read.version(), read.payload().as_ref())
                .map_err(|error| {
                    HostRejection::from_domain(TaskFailureCategory::Internal, error)
                })?;
            (read.version().get(), vec![domain])
        }
        None => (0, Vec::new()),
    };
    Ok(proto::FetchTaskDynamicFiltersResponse {
        identity: Some(encode_task_identity(identity)),
        version,
        domains,
    })
}

/// Encodes one role-owner receipt without inventing an acknowledgement whose
/// state the RPC wire cannot represent.
pub fn encode_operation_receipt<T>(
    receipt: &OperationReceipt<T>,
    encode_ack: impl FnOnce(&T) -> Option<TaskOperationReceiptAck>,
) -> Result<proto::TaskOperationReceipt, tonic::Status> {
    use novarocks_execution_types::operation::OperationResult;
    let result = match receipt.result() {
        OperationResult::Verdict {
            outcome,
            detail,
            acknowledgement,
        } => {
            let acknowledgement = match acknowledgement {
                Some(body) => Some(encode_ack(body).ok_or_else(|| {
                    tonic::Status::internal(
                        "operation acknowledgement reports a state with no wire representation",
                    )
                })?),
                None => None,
            };
            OperationResult::Verdict {
                outcome: *outcome,
                detail: detail.clone(),
                acknowledgement,
            }
        }
        OperationResult::DomainFailure { outcome, failure } => OperationResult::DomainFailure {
            outcome: *outcome,
            failure: failure.clone(),
        },
    };
    Ok(encode_receipt(receipt.operation_id(), result))
}

/// The task-protocol ingress port.
///
/// Every method takes the wire request and returns the wire response, because
/// this is the wire boundary. A `tonic::Status` here means the request could
/// not be understood at all; a request that was understood and refused comes
/// back as a typed receipt or outcome inside a successful response, which is
/// what lets a coordinator classify it without reading an error message.
#[tonic::async_trait]
pub trait TaskExecutionIngress: Send + Sync {
    /// Test-only rendezvous under the actual Worker registry mutex.
    #[cfg(novarocks_dev_controls)]
    fn with_registry_lock_for_test(
        &self,
        callback: &mut dyn FnMut() -> Result<(), tonic::Status>,
    ) -> Result<(), tonic::Status>;

    /// Applies a per-backend batch, one receipt per item in request order.
    ///
    /// A batch gives its items no atomicity and no shared verdict: a partial
    /// failure leaves every other item exactly as its own receipt reports.
    async fn apply_task_operations(
        &self,
        request: proto::ApplyTaskOperationsRequest,
    ) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status>;

    async fn apply_task_operations_at(
        &self,
        request: proto::ApplyTaskOperationsRequest,
        timing: TaskIngressTiming,
        ownership: Arc<RpcIngressOwnership>,
    ) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status>;

    /// Applies the closed, bounded control operation schema using the same
    /// per-item role owner and receipt semantics as the ordinary method.
    async fn apply_task_control_operations(
        &self,
        request: proto::ApplyTaskControlOperationsRequest,
    ) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status>;

    async fn apply_task_control_operations_at(
        &self,
        request: proto::ApplyTaskControlOperationsRequest,
        timing: TaskIngressTiming,
        ownership: Arc<RpcIngressOwnership>,
    ) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status>;

    /// Opens one logical subscription, resuming from the last applied source
    /// revision.
    ///
    /// Observation only: it creates nothing, freezes no task set, and owns no
    /// admission, edge-open, terminal, or cancel authority.
    fn subscribe_task_status(
        &self,
        request: proto::SubscribeTaskStatusRequest,
        deadline: Instant,
        ownership: Arc<RpcIngressOwnership>,
    ) -> Result<TaskStatusEventStream, tonic::Status>;

    async fn fetch_task_dynamic_filters(
        &self,
        request: proto::FetchTaskDynamicFiltersRequest,
        deadline: Instant,
    ) -> Result<proto::FetchTaskDynamicFiltersResponse, tonic::Status>;

    async fn get_final_node_execution_info(
        &self,
        request: proto::GetFinalNodeExecutionInfoRequest,
        timing: TaskIngressTiming,
        max_bytes: usize,
    ) -> Result<proto::GetFinalNodeExecutionInfoResponse, tonic::Status>;

    async fn get_final_task_info(
        &self,
        request: proto::GetFinalTaskInfoRequest,
        deadline: Instant,
    ) -> Result<proto::GetFinalTaskInfoResponse, tonic::Status>;
}

#[cfg(test)]
mod tests;
