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

use novarocks_execution_types::task_execution::identity::{
    AdmissionTicketId, ParticipationRef, TaskIdentity, TaskOperationId,
};
use novarocks_execution_types::task_execution::operation::OperationKind;
use novarocks_execution_types::task_execution::operation::OperationOutcome;
use novarocks_execution_types::task_execution::status::{SafeDetail, TaskFailureCategory};
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_codec::identity::{decode_admission_ticket_id, decode_participation_ref};
use novarocks_rpc_codec::operation::{
    DecodedOperation, decode_apply_response_limit, decode_control_operation_batch, decode_envelope,
    decode_ordinary_operation_batch, decode_ordinary_operation_batch_with_skip, encode_receipt,
    encode_reply_capacity_refusal, wire_size,
};
use novarocks_rpc_codec::{
    domain::encode_task_dynamic_filter_domain, identity::encode_task_identity,
};
use prost::Message;
use tokio_stream::Stream;

use crate::rpc_ingress::RpcIngressOwnership;
use crate::static_package_admission::StaticPackageAdmission;
use novarocks_worker::{
    HostRejection, NodeAdmissionTicketObservation, OperationReceipt, TaskDynamicFilterRead,
};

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

    fn operation_deadline(self, max_wait: Duration) -> Instant {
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
    /// Only owner-free codec recorders may accept the component helpers
    /// without a real RPC permit. Production owners require that permit
    /// before any ticket preflight or operation handoff can occur.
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

    /// A response bound from the exact Participation's terminal profile.
    fn release_reply_bound(&self, participation: ParticipationRef) -> wire_size::SizeResult;

    /// The Worker owner's participation-bound, read-only ticket observation.
    async fn observe_admission_ticket(
        &self,
        operation: TaskOperationId,
        ticket_id: AdmissionTicketId,
        participation: ParticipationRef,
        deadline: Instant,
    ) -> Result<NodeAdmissionTicketObservation, tonic::Status>;

    /// A narrow Worker-authored refusal only when an absent participation would
    /// reach expiry redemption next. All ambiguous states return None.
    async fn preflight_expired_establish_ticket(
        &self,
        operation_id: TaskOperationId,
        ticket_id: AdmissionTicketId,
        participation: ParticipationRef,
        deadline: Instant,
    ) -> Result<Option<proto::TaskOperationReceipt>, tonic::Status>;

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
    let root = FieldPath::root("apply_task_operations");
    let budget = TransportBudget::DEFAULT;
    if !budget.batch_fits(request.operations.len(), request.encoded_len())
        || request
            .operations
            .iter()
            .any(|item| item.envelope.is_none())
    {
        // The authoritative decoder supplies the exact rejection without
        // touching the Worker ticket owner.
        return match decode_ordinary_operation_batch(&request, budget, root, Instant::now()) {
            Err(error) => Err(tonic::Status::invalid_argument(error.to_string())),
            Ok(_) => unreachable!("the batch or envelope precondition was false"),
        };
    }
    let response = ApplyResponseBudget::new(
        request.response_max_bytes,
        request.operations.len(),
        false,
        ownership.as_deref(),
        root,
    )?;
    let mut envelopes = Vec::with_capacity(request.operations.len());
    for (index, item) in request.operations.iter().enumerate() {
        // `decode_envelope` validates identity and wait independently of the
        // kind; the full typed decoder supplies the real kind below.
        let envelope = decode_envelope(
            item.envelope.as_ref().expect("checked envelope"),
            OperationKind::UpdateParticipation,
            FieldPath::root("apply_task_operations")
                .field("operations")
                .index(index)
                .field("envelope"),
        )
        .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        envelopes.push(envelope);
    }
    // Read only the formal participation and ticket identities before the full
    // Establish content is decoded. The observation is advisory: the Worker
    // still owns every final verdict and atomically redeems the ticket.
    let mut ticket_preflight = Vec::with_capacity(request.operations.len());
    let mut early_receipts = vec![None; request.operations.len()];
    for (index, item) in request.operations.iter().enumerate() {
        let Some(proto::task_operation::Operation::UpdateParticipation(update)) = &item.operation
        else {
            ticket_preflight.push(None);
            continue;
        };
        let Some(proto::update_participation_request::Command::Establish(establish)) =
            &update.command
        else {
            ticket_preflight.push(None);
            continue;
        };
        let Some(participation) = &establish.participation else {
            ticket_preflight.push(None);
            continue;
        };
        let Some(ticket_id) = &establish.admission_ticket_id else {
            ticket_preflight.push(None);
            continue;
        };
        let path = FieldPath::root("apply_task_operations")
            .field("operations")
            .index(index)
            .field("update_participation")
            .field("establish");
        let participation =
            decode_participation_ref(participation, path.clone().field("participation"))
                .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        let ticket_id = decode_admission_ticket_id(ticket_id, path.field("admission_ticket_id"))
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
        ticket_preflight.push(
            match applier
                .observe_admission_ticket(
                    envelopes[index].operation_id(),
                    ticket_id,
                    participation,
                    timing.operation_deadline(envelopes[index].max_wait().get()),
                )
                .await?
            {
                NodeAdmissionTicketObservation::Issued { remaining } => {
                    Some((ticket_id, participation, Instant::now() + remaining))
                }
                NodeAdmissionTicketObservation::Expired
                    if index == 0
                        && Instant::now()
                            < timing.operation_deadline(envelopes[index].max_wait().get()) =>
                {
                    // The Worker supplies the only early verdict. The codec still
                    // validates every other item before any item is applied.
                    if let Some(receipt) = applier
                        .preflight_expired_establish_ticket(
                            envelopes[index].operation_id(),
                            ticket_id,
                            participation,
                            timing.operation_deadline(envelopes[index].max_wait().get()),
                        )
                        .await?
                    {
                        early_receipts[index] = Some(receipt);
                    }
                    None
                }
                _ => None,
            },
        );
    }
    // Every non-skipped item is fully decoded and method-classified before
    // any operation is applied. Skipped Establish items have Worker receipts.
    let skip = early_receipts
        .iter()
        .map(Option::is_some)
        .collect::<Vec<_>>();
    let operations = decode_ordinary_operation_batch_with_skip(
        &request,
        TransportBudget::DEFAULT,
        &skip,
        FieldPath::root("apply_task_operations"),
        Instant::now(),
    )
    .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    // A compiled-package process bounds every create's package here, before
    // any owner classifies its identity, so a replay is gated like a winner.
    // The batch decoder above is the only successful decode on this path:
    // the earlier one only renders a refusal.
    if let Some(admission) = applier.static_package_admission() {
        admission
            .admit_ordinary_batch(&operations, FieldPath::root("apply_task_operations"))
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    }
    // The neutral operation constructors currently carry their default wait.
    // The validated wire envelopes retain each caller's actual max_wait.
    let placements = envelopes
        .iter()
        .map(|item| (item.operation_id(), item.max_wait().get()))
        .collect::<Vec<_>>();
    apply_decoded_operations(
        applier,
        operations,
        &early_receipts,
        &placements,
        &ticket_preflight,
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
    let operations = decode_control_operation_batch(
        &request,
        TransportBudget::DEFAULT,
        FieldPath::root("apply_task_control_operations"),
        Instant::now(),
    )
    .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
    let response = ApplyResponseBudget::new(
        request.response_max_bytes,
        operations.len(),
        true,
        ownership.as_deref(),
        FieldPath::root("apply_task_control_operations"),
    )?;
    let placements = operations
        .iter()
        .zip(&request.operations)
        .map(|(decoded, wire)| {
            (
                decoded.envelope().operation_id(),
                Duration::from_millis(
                    wire.envelope
                        .as_ref()
                        .expect("decoded envelope")
                        .max_wait_millis,
                ),
            )
        })
        .collect::<Vec<_>>();
    let operations = operations.into_iter().map(Some).collect::<Vec<_>>();
    let early_receipts = vec![None; operations.len()];
    apply_decoded_operations(
        applier,
        operations,
        &early_receipts,
        &placements,
        &[],
        timing,
        ownership,
        response,
    )
    .await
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
        owner: Option<&RpcIngressOwnership>,
        path: FieldPath,
    ) -> Result<Self, tonic::Status> {
        let declared = decode_apply_response_limit(declared, path)
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?
            .get() as usize;
        let server_limit = owner.map_or(
            TransportBudget::DEFAULT
                .message_limits()
                .response_max_bytes(control),
            RpcIngressOwnership::response_max_bytes,
        );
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
#[allow(clippy::too_many_arguments)]
async fn apply_decoded_operations(
    applier: &dyn TaskOperationBatchApplier,
    operations: Vec<Option<DecodedOperation>>,
    early_receipts: &[Option<proto::TaskOperationReceipt>],
    placements: &[(TaskOperationId, Duration)],
    ticket_preflight: &[Option<(AdmissionTicketId, ParticipationRef, Instant)>],
    timing: TaskIngressTiming,
    ownership: Option<Arc<RpcIngressOwnership>>,
    mut response: ApplyResponseBudget,
) -> Result<proto::ApplyTaskOperationsResponse, tonic::Status> {
    let mut receipts = Vec::with_capacity(operations.len());
    for (index, (operation, (id, max_wait))) in operations
        .into_iter()
        .zip(placements.iter().copied())
        .enumerate()
    {
        let now = Instant::now();
        let operation_deadline = timing.operation_deadline(max_wait);
        let immediate = early_receipts[index].clone().or_else(|| {
            (now >= operation_deadline).then(|| {
                encode_receipt(
                    id,
                    novarocks_execution_types::operation::OperationResult::Verdict {
                        outcome: OperationOutcome::OperationTimedOut,
                        detail: Some(SafeDetail::truncating(
                            "operation exceeded its original ingress deadline",
                        )),
                        acknowledgement: None,
                    },
                )
            })
        });
        let bound = if let Some(receipt) = &immediate {
            wire_size::batch_item(receipt.encoded_len())
        } else {
            let operation = operation.as_ref().expect("unskipped item was decoded");
            match operation {
                DecodedOperation::ReleaseParticipation(release) => {
                    applier.release_reply_bound(release.participation())
                }
                operation => wire_size::scalar_operation_reply_bound(operation)
                    .map(|bound| bound.expect("scalar operation quote")),
            }
        }
        .map_err(receipt_size_error)?;
        if !response.take_item(index, id, bound) {
            let receipt = encode_reply_capacity_refusal(id);
            response.note_receipt(&receipt, response.refusal_bytes)?;
            receipts.push(receipt);
            continue;
        }
        if let Some(receipt) = immediate {
            response.note_receipt(&receipt, bound)?;
            receipts.push(receipt);
            continue;
        }
        let operation = operation.expect("unskipped item was decoded");
        let mut deadline = operation_deadline;
        if let Some((ticket_id, participation, first_deadline)) =
            ticket_preflight.get(index).copied().flatten()
            && let NodeAdmissionTicketObservation::Issued {
                remaining: ticket_remaining,
            } = applier
                .observe_admission_ticket(
                    operation.envelope().operation_id(),
                    ticket_id,
                    participation,
                    operation_deadline,
                )
                .await?
        {
            // The Worker owns the current state. Once redeemed, the original
            // issuance deadline no longer limits exact Establish replay.
            deadline = deadline.min(now + ticket_remaining).min(first_deadline);
        }
        // Every item shares the batch's actual permit. The wrapper handed
        // to a rich Worker operation cannot mint another admission position.
        let receipt = applier
            .apply_task_operation(operation, deadline, ownership.clone())
            .await?;
        response.note_receipt(&receipt, bound)?;
        receipts.push(receipt);
    }
    Ok(proto::ApplyTaskOperationsResponse { receipts })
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

/// Trailers-only refusal of a status subscription addressed to another Worker.
/// The details are the existing WorkerProcessId protobuf for the actual responder.
pub fn status_subscription_foreign_process(
    actual: novarocks_cluster_types::WorkerProcessId,
) -> tonic::Status {
    let actual = novarocks_rpc_codec::membership::WorkerProcessId::from_domain(actual);
    tonic::Status::with_details(
        tonic::Code::FailedPrecondition,
        "status subscription targets another Worker process",
        actual.as_proto().encode_to_vec().into(),
    )
}

/// Read the authenticated responder carried by this method's opening refusal.
pub fn status_subscription_refusing_process(
    status: &tonic::Status,
) -> Option<novarocks_cluster_types::WorkerProcessId> {
    if status.code() != tonic::Code::FailedPrecondition {
        return None;
    }
    let raw = proto::WorkerProcessId::decode(status.details()).ok()?;
    novarocks_rpc_codec::membership::WorkerProcessId::parse(raw)
        .ok()?
        .domain()
        .ok()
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

    async fn get_final_task_info(
        &self,
        request: proto::GetFinalTaskInfoRequest,
        deadline: Instant,
    ) -> Result<proto::GetFinalTaskInfoResponse, tonic::Status>;
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;
    use std::sync::Arc;

    use super::proto;
    use crate::worker_node_projection::{encode_frame, observation_projection};
    use novarocks_execution_types::task_execution::identity::{ParticipationRef, TaskIdentity};
    use novarocks_execution_types::task_execution::operation::QuiesceParticipationReceipt;
    use novarocks_execution_types::task_execution::status::TaskStatus;
    use novarocks_execution_types::task_execution::transition::ParticipationState;
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_rpc_codec::FieldPath;
    use novarocks_rpc_codec::operation::{
        CoveredObservationBookmark, CoveredStatusStreamEvent, CoveredStatusStreamFact,
        RPC_GRPC_DECODED_MESSAGE_MAX_BYTES, RevisionStatusSubscription,
        decode_revision_status_event, decode_revision_status_subscription,
        encode_revision_status_event, encode_revision_status_subscription,
    };
    use novarocks_rpc_codec::resource_preflight::check_root_result_reply;
    use novarocks_worker_decisions::observation::{
        CoveredObservationFact, CoveredObservationFrame, ObservationSource, SubscriptionId,
    };

    use prost::Message;

    #[test]
    fn rpc_root_payload_ceiling_fits_the_actual_grpc_response_envelope() {
        let payload_bytes = novarocks_result_types::RootProfileV1::SEGMENT_BYTES;
        let response = proto::FetchRootResultResponse {
            root_task: Some(novarocks_rpc_codec::identity::encode_task_identity(
                TaskIdentity::new(
                    QueryExecutionId::new(
                        QueryId::new(i64::MIN, i64::MIN),
                        AttemptId::new(u64::MAX).unwrap(),
                    )
                    .unwrap(),
                    StageId::new(u32::MAX).unwrap(),
                    TaskId::new(u32::MAX).unwrap(),
                    novarocks_cluster_types::testkit::worker_process_id(),
                ),
            )),
            profile_id: novarocks_result_types::RootProfileId::V1.get(),
            output_kind: Some(novarocks_rpc_codec::root_result::encode_kind(
                novarocks_result_types::RootOutputKind::ClientRows,
            )),
            result: Some(proto::fetch_root_result_response::Result::Reply(
                proto::RootReadReceipt {
                    accepted_consumed_sequence: u64::MAX,
                    outcome: Some(proto::root_read_receipt::Outcome::Data(
                        novarocks_proto::result::RootData {
                            sequence: u64::MAX,
                            body: bytes::Bytes::from(vec![0_u8; payload_bytes]),
                            end_after_data: Some(novarocks_proto::result::RootEnd {
                                sequence: u64::MAX,
                                output_rows: u64::MAX,
                            }),
                        },
                    )),
                },
            )),
        };
        check_root_result_reply(&response.encode_to_vec()).unwrap();
    }

    struct CoveredFixture {
        participation: ParticipationRef,
        source: ObservationSource,
        next_subscription: u64,
    }

    impl CoveredFixture {
        fn publish(&mut self, status: TaskStatus) {
            let fact = CoveredObservationFact::Status(status);
            let bytes = (observation_projection().fact_bytes)(&fact).expect("bounded neutral fact");
            self.source.publish(fact, bytes).expect("valid publication");
            while !self.source.continue_publication(1).complete {}
        }

        // The wire oracle uses the production decoder, pure source and actual
        // RPC projection. It creates no second production subscription port.
        fn subscribe(
            &mut self,
            request: proto::SubscribeTaskStatusRequest,
        ) -> Result<SubscriptionId, tonic::Status> {
            let decoded = decode_revision_status_subscription(
                &request,
                FieldPath::root("subscribe_task_status"),
            )
            .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
            let id = SubscriptionId(self.next_subscription);
            self.next_subscription += 1;
            self.source
                .begin_covered_subscription(id, decoded.generation.get(), decoded.resume_revision)
                .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
            loop {
                let progress = self
                    .source
                    .continue_subscribe(id, 1)
                    .map_err(|error| tonic::Status::invalid_argument(error.to_string()))?;
                assert!(progress.work <= 1);
                if progress.complete {
                    return Ok(id);
                }
            }
        }

        fn next(&mut self, id: SubscriptionId) -> CoveredStatusStreamEvent {
            let selected = self
                .source
                .select_next(id)
                .expect("source selection")
                .expect("owed frame");
            let wire = encode_frame(&selected.frame, 7).expect("actual projection");
            assert!(wire.encoded_len() <= RPC_GRPC_DECODED_MESSAGE_MAX_BYTES);
            let event = decode_revision_status_event(&wire, FieldPath::root("covered_stream"))
                .expect("the RPC stream emits a valid covered frame");
            // Selection alone does not advance the source's delivered prefix.
            self.source
                .note_delivered(id, selected.delivery_id)
                .expect("ordered delivery");
            event
        }
    }

    fn covered_fixture() -> (CoveredFixture, TaskIdentity, TaskIdentity) {
        let execution = QueryExecutionId::new(
            QueryId::new(31, 32),
            AttemptId::new(1).expect("nonzero attempt"),
        )
        .expect("nonzero query");
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let participation = ParticipationRef::new(
            execution,
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        );
        let identity = |task| {
            TaskIdentity::new(
                execution,
                StageId::new(1).expect("nonzero stage"),
                TaskId::new(task).expect("nonzero task"),
                backend,
            )
        };
        let projection = observation_projection();
        (
            CoveredFixture {
                participation,
                source: ObservationSource::new(participation, 8, projection.max_frame_bytes.get()),
                next_subscription: 1,
            },
            identity(1),
            identity(2),
        )
    }

    fn revision_request(
        participation: ParticipationRef,
        resume_revision: u64,
    ) -> proto::SubscribeTaskStatusRequest {
        encode_revision_status_subscription(RevisionStatusSubscription {
            participation,
            generation: NonZeroU64::new(7).unwrap(),
            resume_revision,
        })
    }

    #[test]
    fn revision_stream_catches_up_and_reconnects_from_the_applied_bookmark() {
        let (mut fixture, a, b) = covered_fixture();
        fixture.publish(TaskStatus::created(a));
        let id = fixture
            .subscribe(revision_request(fixture.participation, 0))
            .expect("covered subscription opens");
        let mut saw_status = false;
        for _ in 0..2 {
            let frame = fixture.next(id);
            match frame.fact {
                CoveredStatusStreamFact::Status(status) => {
                    assert_eq!(status.identity(), a);
                    assert_eq!(frame.source_revision, None);
                    saw_status = true;
                }
                CoveredStatusStreamFact::CatchUpComplete(complete) => {
                    assert_eq!(complete.generation, 7);
                    assert_eq!(complete.initial_cut, 1);
                    assert!(saw_status);
                }
                other => panic!("unexpected catch-up fact: {other:?}"),
            }
        }
        fixture.publish(TaskStatus::created(b));
        let live = fixture.next(id);
        assert!(
            matches!(&live.fact, CoveredStatusStreamFact::Status(status) if status.identity() == b)
        );
        assert_eq!(live.source_revision, Some(2));
        assert!(
            fixture
                .source
                .select_next(id)
                .expect("quiet source")
                .is_none()
        );
        let bookmark = fixture
            .source
            .bookmark(id)
            .expect("same-source quiet bookmark");
        let wire = encode_revision_status_event(&CoveredStatusStreamEvent {
            fact: CoveredStatusStreamFact::Bookmark(CoveredObservationBookmark {
                generation: bookmark.generation,
                sequence: bookmark.sequence,
                covered_prefix: bookmark.covered_prefix,
                source_cut: bookmark.source_cut,
            }),
            source_revision: None,
        })
        .expect("RPC bookmark projection");
        let frame = decode_revision_status_event(&wire, FieldPath::root("covered_stream"))
            .expect("valid bookmark wire");
        let CoveredStatusStreamFact::Bookmark(bookmark) = frame.fact else {
            panic!("expected same-source bookmark");
        };
        assert_eq!(bookmark.generation, 7);
        assert!(bookmark.sequence > 0);
        assert_eq!(bookmark.covered_prefix, 2);
        assert_eq!(bookmark.source_cut, 2);
        let next = fixture
            .subscribe(revision_request(
                fixture.participation,
                bookmark.covered_prefix,
            ))
            .unwrap();
        assert!(
            matches!(fixture.next(next).fact, CoveredStatusStreamFact::CatchUpComplete(complete)
            if complete.initial_cut == 2)
        );
        assert!(fixture.source.select_next(next).unwrap().is_none());
    }

    #[test]
    fn revision_subscription_refuses_future_cut_and_invalid_generation() {
        let (mut fixture, a, _) = covered_fixture();
        fixture.publish(TaskStatus::created(a));
        let future = revision_request(fixture.participation, 2);
        let mut missing = revision_request(fixture.participation, 0);
        missing.generation = 0;
        for request in [future, missing] {
            assert_eq!(
                fixture.subscribe(request).unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
    }

    #[test]
    fn revision_quiesce_count_stays_within_one_frame_at_maximum_width() {
        let (fixture, _, _) = covered_fixture();
        let receipt = QuiesceParticipationReceipt::new_with_fence(
            fixture.participation,
            NonZeroU64::MAX,
            u64::MAX,
            ParticipationState::Quiescing,
        );
        let expected = (observation_projection().fact_bytes)(&CoveredObservationFact::Quiesce(
            Arc::new(receipt.clone()),
        ))
        .unwrap();
        let wire = encode_frame(
            &CoveredObservationFrame::Live {
                revision: u64::MAX,
                fact: CoveredObservationFact::Quiesce(Arc::new(receipt.clone())),
            },
            7,
        )
        .unwrap();
        assert!(wire.encoded_len() <= expected && expected <= RPC_GRPC_DECODED_MESSAGE_MAX_BYTES);
        let decoded = decode_revision_status_event(&wire, FieldPath::root("revision")).unwrap();
        assert!(
            matches!(decoded.fact, CoveredStatusStreamFact::Quiesce(actual) if actual == receipt)
        );
    }
}

#[cfg(test)]
mod tests_batch;
