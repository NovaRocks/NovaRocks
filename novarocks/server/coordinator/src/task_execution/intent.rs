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

//! Immutable operation intents, their acknowledgements, and the transport
//! seam.
//!
//! An intent is one frozen request an owner has decided to make. It is minted
//! once, kept behind a shared handle, and replayed verbatim after an unknown
//! transport outcome, so a retry can never be a different request wearing the
//! same operation id. Nothing here touches a wire.

pub(super) mod attempt_receipt;

use std::sync::Arc;

use crate::task_execution::operation::{OperationDispatchResult, WorkerReceiptOutcome};
use novarocks_attempt::config::{DispatchBudget, DispatchLane};
#[cfg(test)]
use novarocks_execution::task_execution::FetchTaskDynamicFilters;
use novarocks_execution::task_execution::{
    AbortParticipation, AcquireParticipationAdmissionTicket, CancelTask, CreateTaskReceipt,
    EstablishParticipation, OperationKind, OperationOutcome, OperationShape,
    ParticipationAdmissionTicketReceipt, ParticipationDomainUpdate, ParticipationReceipt,
    QuiesceParticipation, QuiesceParticipationReceipt, ReleaseOutcome, ReleaseParticipation,
    RenewParticipationLease, TaskDomainUpdate, TaskOperationId, UpdateParticipation, UpdateTask,
    UpdateTaskReceipt, status::SafeDetail,
};
use novarocks_proto_codec::lifecycle::terminal::QueryTerminalProfileContributionTelemetry;
use novarocks_types::identity::WorkerProcessId;

/// What one queued operation costs in queue bytes on top of its payload.
///
/// The exact wire size belongs to the codec, which this layer deliberately
/// cannot reach. This is the coordinator's own accounting of a request's fixed
/// fields, and it is what keeps a queue of small operations bounded in bytes
/// rather than only in items.
pub const OPERATION_FIXED_BYTES: usize = 256;

/// Proven queued-carrier bounds from the original intent author. Each
/// request has at most the codec's existing operation/domain/edge counts;
/// payload bytes occur inside its protobuf bytes, while backend arrays and
/// per-operation queue metadata may be larger than their wire representation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestWindows {
    pub ordinary_queued_max_bytes: usize,
    pub control_queued_max_bytes: usize,
    pub ordinary_request_max_bytes: usize,
    pub control_request_max_bytes: usize,
    pub control_reserved_bytes: usize,
    pub process_retained_bytes: usize,
    pub target_retained_bytes: usize,
}

impl RequestWindows {
    pub fn for_transport(transport: novarocks_task_codec::TransportBudget) -> Result<Self, String> {
        use novarocks_task_codec::domain::{MAX_DOMAIN_UPDATES, MAX_OPEN_EDGES};
        let limits = transport.message_limits();
        let overflow = || "Request window arithmetic overflow".to_owned();
        let close = size_of::<novarocks_execution::task_execution::TaskIdentity>()
            .checked_add(size_of::<u32>())
            .ok_or_else(overflow)?;
        let open = MAX_OPEN_EDGES
            .checked_mul(size_of::<u32>())
            .ok_or_else(overflow)?;
        let quote = |message: usize, domain: usize| -> Result<usize, String> {
            let per_operation = MAX_DOMAIN_UPDATES
                .checked_mul(domain)
                .and_then(|v| v.checked_add(OPERATION_FIXED_BYTES))
                .ok_or_else(overflow)?;
            message
                .checked_add(
                    transport
                        .max_batch_items()
                        .checked_mul(per_operation)
                        .ok_or_else(overflow)?,
                )
                .ok_or_else(overflow)
        };
        let ordinary_queued_max_bytes = quote(limits.ordinary_request_max_bytes, open.max(close))?;
        // The closed control grammar carries destination closes, never edge opens.
        let control_queued_max_bytes = quote(limits.control_request_max_bytes, close)?;
        let control_reserved_bytes = control_queued_max_bytes
            .checked_add(limits.control_request_max_bytes)
            .ok_or_else(overflow)?;
        let ordinary = ordinary_queued_max_bytes
            .checked_add(limits.ordinary_request_max_bytes)
            .ok_or_else(overflow)?;
        let process = ordinary
            .checked_add(control_reserved_bytes)
            .ok_or_else(overflow)?;
        if transport.max_backend_queued_bytes() < process
            || transport.max_query_backend_queued_bytes() < ordinary
        {
            return Err("Request windows must fit queued and encoded forms of one maximum ordinary request and one reserved control request".to_owned());
        }
        Ok(Self {
            ordinary_queued_max_bytes,
            control_queued_max_bytes,
            ordinary_request_max_bytes: limits.ordinary_request_max_bytes,
            control_request_max_bytes: limits.control_request_max_bytes,
            control_reserved_bytes,
            process_retained_bytes: transport.max_backend_queued_bytes(),
            target_retained_bytes: transport.max_query_backend_queued_bytes(),
        })
    }

    /// A permanently impossible operation fails; an occupied window waits.
    pub fn empty_queue_capacity(self, control: bool) -> usize {
        if control {
            self.control_reserved_bytes - self.control_request_max_bytes
        } else {
            (self.process_retained_bytes
                - self.control_reserved_bytes
                - self.ordinary_request_max_bytes)
                .min(self.target_retained_bytes - self.ordinary_request_max_bytes)
        }
    }
}

/// One immutable request an owner has decided to make.
#[derive(Clone, Debug)]
pub enum OperationIntent {
    AcquireParticipationAdmissionTicket(AcquireParticipationAdmissionTicket),
    /// The exact allocation authorized by the logical-execution actor and
    /// transferred to RPC transport.
    EstablishParticipation(Arc<EstablishParticipation>),
    /// One task's create, holding its frozen parts. Every send of the create
    /// holds the same parts.
    CreateTask(super::creation::CreateTaskIntent),
    UpdateTask(Arc<UpdateTask>),
    UpdateParticipation(Arc<UpdateParticipation>),
    RenewParticipationLease(RenewParticipationLease),
    CancelTask(CancelTask),
    QuiesceParticipation(QuiesceParticipation),
    AbortParticipation(AbortParticipation),
    ReleaseParticipation(ReleaseParticipation),
    #[cfg(test)]
    FetchTaskDynamicFilters(FetchTaskDynamicFilters),
}

impl OperationIntent {
    pub fn kind(&self) -> OperationKind {
        match self {
            Self::AcquireParticipationAdmissionTicket(request) => request.envelope().kind(),
            Self::EstablishParticipation(request) => request.envelope().kind(),
            Self::CreateTask(request) => request.envelope().kind(),
            Self::UpdateTask(request) => request.envelope().kind(),
            Self::UpdateParticipation(request) => request.envelope().kind(),
            Self::RenewParticipationLease(request) => request.envelope().kind(),
            Self::CancelTask(request) => request.envelope().kind(),
            Self::QuiesceParticipation(request) => request.envelope().kind(),
            Self::AbortParticipation(request) => request.envelope().kind(),
            Self::ReleaseParticipation(request) => request.envelope().kind(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(request) => request.envelope().kind(),
        }
    }

    pub fn operation_id(&self) -> TaskOperationId {
        match self {
            Self::AcquireParticipationAdmissionTicket(request) => request.envelope().operation_id(),
            Self::EstablishParticipation(request) => request.envelope().operation_id(),
            Self::CreateTask(request) => request.envelope().operation_id(),
            Self::UpdateTask(request) => request.envelope().operation_id(),
            Self::UpdateParticipation(request) => request.envelope().operation_id(),
            Self::RenewParticipationLease(request) => request.envelope().operation_id(),
            Self::CancelTask(request) => request.envelope().operation_id(),
            Self::QuiesceParticipation(request) => request.envelope().operation_id(),
            Self::AbortParticipation(request) => request.envelope().operation_id(),
            Self::ReleaseParticipation(request) => request.envelope().operation_id(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(request) => request.envelope().operation_id(),
        }
    }

    pub fn lane(&self) -> DispatchLane {
        DispatchBudget::lane_of(self.shape())
    }

    pub fn shape(&self) -> OperationShape {
        match self {
            Self::AcquireParticipationAdmissionTicket(_) => {
                OperationShape::AcquireParticipationAdmissionTicket
            }
            Self::EstablishParticipation(_) => OperationShape::EstablishParticipation,
            Self::CreateTask(_) => OperationShape::CreateTask,
            Self::UpdateTask(_) => OperationShape::UpdateTask,
            Self::UpdateParticipation(request) => request.shape(),
            Self::RenewParticipationLease(_) => OperationShape::RenewParticipationLease,
            Self::CancelTask(_) => OperationShape::CancelTask,
            Self::QuiesceParticipation(_) => OperationShape::QuiesceParticipation,
            Self::AbortParticipation(_) => OperationShape::AbortParticipation,
            Self::ReleaseParticipation(_) => OperationShape::ReleaseParticipation,
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(_) => OperationShape::FetchTaskDynamicFilters,
        }
    }

    /// Whether this operation must retain progress when ordinary RPC I/O
    /// is saturated.
    ///
    /// Lifecycle operations and `CancelTask` consume the process transport's
    /// control reserve even though they retain independent dispatcher lanes.
    /// Exact destination closes keep the Task's one-at-a-time Update lane.
    pub(crate) fn method(&self) -> novarocks_proto_codec::rpc::RpcMethod {
        let only_close = match self {
            Self::UpdateTask(request) => {
                !request.domains().is_empty()
                    && request.domains().iter().all(task_domain_requires_control)
            }
            _ => false,
        };
        novarocks_proto_codec::rpc::operation_method(self.shape(), only_close)
    }
    /// Original immutable grouping fact before dispatcher dequeue. This
    /// neither encodes a DTO nor reserves any local or Joint capacity.
    pub(crate) fn backend_run_key(
        &self,
    ) -> (novarocks_proto_codec::rpc::RpcMethod, std::time::Duration) {
        let wait = match self {
            Self::AcquireParticipationAdmissionTicket(request) => {
                request.envelope().max_wait().get()
            }
            Self::EstablishParticipation(request) => request.envelope().max_wait().get(),
            Self::CreateTask(request) => request.envelope().max_wait().get(),
            Self::UpdateTask(request) => request.envelope().max_wait().get(),
            Self::UpdateParticipation(request) => request.envelope().max_wait().get(),
            Self::RenewParticipationLease(request) => request.envelope().max_wait().get(),
            Self::CancelTask(request) => request.envelope().max_wait().get(),
            Self::QuiesceParticipation(request) => request.envelope().max_wait().get(),
            Self::AbortParticipation(request) => request.envelope().max_wait().get(),
            Self::ReleaseParticipation(request) => request.envelope().max_wait().get(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(_) => std::time::Duration::ZERO,
        };
        (self.method(), wait)
    }
    pub(crate) fn requires_control_progress(&self) -> bool {
        use novarocks_proto_codec::rpc::{CoordinatorRpcLane, RpcTrafficClass};
        self.method().contract().traffic
            == RpcTrafficClass::Coordinator(CoordinatorRpcLane::LifecycleControl)
    }

    /// The backend process this request is addressed to.
    pub fn worker_process_id(&self) -> WorkerProcessId {
        match self {
            Self::AcquireParticipationAdmissionTicket(request) => {
                request.participation().worker_process_id()
            }
            Self::EstablishParticipation(request) => request.participation().worker_process_id(),
            Self::CreateTask(request) => request.identity().worker_process_id(),
            Self::UpdateTask(request) => request.identity().worker_process_id(),
            Self::UpdateParticipation(request) => request.participation().worker_process_id(),
            Self::RenewParticipationLease(request) => request.participation().worker_process_id(),
            Self::CancelTask(request) => request.identity().worker_process_id(),
            Self::QuiesceParticipation(request) => request.participation().worker_process_id(),
            Self::AbortParticipation(request) => request.participation().worker_process_id(),
            Self::ReleaseParticipation(request) => request.participation().worker_process_id(),
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(request) => request.identity().worker_process_id(),
        }
    }

    /// Exact protobuf length of this operation as a one-item method request.
    /// The codec's allocation-free author is also used for the final batch.
    pub(crate) fn encoded_protobuf_bytes(
        &self,
    ) -> novarocks_task_codec::operation::wire_size::SizeResult {
        use novarocks_task_codec::operation::wire_size as size;
        let control = self.requires_control_progress();
        let item = match self {
            OperationIntent::AcquireParticipationAdmissionTicket(value) => size::acquire(*value),
            OperationIntent::EstablishParticipation(value) => size::establish(value),
            OperationIntent::CreateTask(value) => size::create(
                value.envelope(),
                value.parts().fragment().content().len(),
                value.parts().metadata().len(),
            ),
            OperationIntent::UpdateTask(value) => size::update(value, control),
            OperationIntent::UpdateParticipation(value) => match value.as_ref() {
                UpdateParticipation::Establish(value) => size::establish(value),
                UpdateParticipation::AdvanceDomain(value) => size::advance(value),
                UpdateParticipation::RenewLease(value) => size::renew(value, control),
            },
            OperationIntent::RenewParticipationLease(value) => size::renew(value, control),
            OperationIntent::CancelTask(value) => size::cancel(*value, control),
            OperationIntent::QuiesceParticipation(value) => size::quiesce(*value, control),
            OperationIntent::AbortParticipation(value) => size::abort(*value, control),
            OperationIntent::ReleaseParticipation(value) => size::release(*value, control),
            #[cfg(test)]
            OperationIntent::FetchTaskDynamicFilters(_) => {
                return Err(size::WireSizeError::NotCodecProduced);
            }
        }?;
        size::batch_item(item)
    }

    /// What this request occupies in a bounded coordinator queue.
    pub fn queued_bytes(&self) -> usize {
        let payload = match self {
            Self::AcquireParticipationAdmissionTicket(_) => 0,
            Self::EstablishParticipation(request) => {
                request.catalog_binding().encoded_len()
                    + request.initial_runtime_filter().encoded_len()
                    + request.query_options().encoded_len()
                    + request.initial_credential().material().encoded_len()
            }
            // Exact: the create's own encoded length, computed from its two
            // frozen carriers, already includes its fixed allowance.
            Self::CreateTask(request) => return request.queued_bytes(),
            Self::UpdateTask(request) => request
                .domains()
                .iter()
                .map(task_domain_bytes)
                .sum::<usize>(),
            Self::UpdateParticipation(request) => match request.as_ref() {
                UpdateParticipation::Establish(_) => {
                    unreachable!("Establish must use its exact actor-owned intent variant")
                }
                UpdateParticipation::AdvanceDomain(request) => {
                    participation_domain_bytes(request.domain())
                }
                UpdateParticipation::RenewLease(_) => 0,
            },
            Self::RenewParticipationLease(_)
            | Self::CancelTask(_)
            | Self::QuiesceParticipation(_)
            | Self::AbortParticipation(_)
            | Self::ReleaseParticipation(_) => 0,
            #[cfg(test)]
            Self::FetchTaskDynamicFilters(_) => 0,
        };
        payload.saturating_add(OPERATION_FIXED_BYTES)
    }

    /// The process reservation this exact operation needs before any owner
    /// retains it as queued or in flight.
    #[cfg(test)]
    pub fn queue_request(&self) -> TaskOperationQueueRequest {
        TaskOperationQueueRequest {
            backend: self.worker_process_id(),
            lane: self.lane(),
            control_progress: self.requires_control_progress(),
            queued_bytes: self.queued_bytes(),
            encoded_bytes: self.encoded_protobuf_bytes(),
            input: crate::rpc::task_transport::queued_intent_quote(self).ok(),
        }
    }
}

fn task_domain_bytes(domain: &TaskDomainUpdate) -> usize {
    match domain {
        TaskDomainUpdate::SplitAssignment(intent) => intent.payload().encoded_len(),
        TaskDomainUpdate::TaskDynamicFilter { payload, .. } => payload.encoded_len(),
        TaskDomainUpdate::OpenExchangeEdges { edges, .. } => edges.len() * size_of::<u32>(),
        TaskDomainUpdate::CloseExchangeDestination { .. } => {
            size_of::<novarocks_execution::task_execution::TaskIdentity>() + size_of::<u32>()
        }
    }
}

fn task_domain_requires_control(domain: &TaskDomainUpdate) -> bool {
    matches!(domain, TaskDomainUpdate::CloseExchangeDestination { .. })
}

fn participation_domain_bytes(domain: &ParticipationDomainUpdate) -> usize {
    match domain {
        ParticipationDomainUpdate::CatalogBinding { payload, .. }
        | ParticipationDomainUpdate::SharedDynamicFilter { payload, .. } => payload.encoded_len(),
        ParticipationDomainUpdate::Credential(update) => update.material().encoded_len(),
    }
}

/// One process-wide queue reservation request.
///
/// This carries only the frozen target identity and bounded size/class facts,
/// not an attempt-owned request. Producers reserve before mutating a
/// `RemoteTask` or participation owner, so one slow target cannot bypass process
/// admission by entering a different attempt's queue.
#[cfg(test)]
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct TaskOperationQueueRequest {
    backend: WorkerProcessId,
    lane: DispatchLane,
    control_progress: bool,
    queued_bytes: usize,
    encoded_bytes: novarocks_task_codec::operation::wire_size::SizeResult,
    pub(crate) input: Option<novarocks_workload_control::joint_admission::RpcQueuedInputQuote>,
}

#[cfg(test)]
impl TaskOperationQueueRequest {
    #[cfg(test)]
    /// The reservation for one task create, priced before the create is
    /// frozen. `queued_bytes` is the create's exact queued size.
    pub(crate) const fn create_task(
        backend: WorkerProcessId,
        queued_bytes: usize,
        encoded_bytes: novarocks_task_codec::operation::wire_size::SizeResult,
    ) -> Self {
        Self {
            backend,
            lane: DispatchLane::Create,
            control_progress: false,
            queued_bytes,
            encoded_bytes,
            input: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_input(
        mut self,
        quote: novarocks_workload_control::joint_admission::RpcQueuedInputQuote,
    ) -> Self {
        self.input = Some(quote);
        self
    }

    #[cfg(test)]
    pub const fn lane(self) -> DispatchLane {
        self.lane
    }

    pub const fn worker_process_id(self) -> WorkerProcessId {
        self.backend
    }

    pub const fn requires_control_progress(self) -> bool {
        self.control_progress
    }

    pub(crate) const fn encoded_bytes(
        self,
    ) -> novarocks_task_codec::operation::wire_size::SizeResult {
        self.encoded_bytes
    }

    pub const fn queued_bytes(self) -> usize {
        self.queued_bytes
    }
}

#[cfg(test)]
/// Inline preparation state in the original request producer. It owns only
/// the original paid ticket/receipt; it is not a second queue or capacity.
#[derive(Default)]
pub struct TaskOperationQueuePreparation {
    pub(crate) request: Option<TaskOperationQueueRequest>,
    pub(crate) admission:
        Option<novarocks_workload_control::joint_admission::RpcQueuedInputAdmission>,
    pub(crate) ready: Option<novarocks_workload_control::joint_admission::RpcQueuedInputReady>,
    pub(crate) grant: Option<novarocks_workload_control::joint_admission::RpcQueuedInputGrant>,
    pub(crate) failure: Option<novarocks_workload_control::WorkError>,
}
#[cfg(test)]
impl std::fmt::Debug for TaskOperationQueuePreparation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OriginalQueuePreparation")
            .field("request", &self.request)
            .field("waiting", &self.admission.is_some())
            .field("granted", &self.grant.is_some())
            .field("failure", &self.failure)
            .finish()
    }
}
#[cfg(test)]
impl TaskOperationQueuePreparation {
    pub const fn new() -> Self {
        Self {
            request: None,
            admission: None,
            ready: None,
            grant: None,
            failure: None,
        }
    }

    /// Withdraws this producer's never-published queue responsibility. A
    /// successful process reservation takes `grant` out of this cell, so this
    /// cannot retire a dispatched row or an independent payload alias.
    /// The caller must first finish dropping its original unpublished input.
    pub(crate) fn withdraw_unpublished(&mut self) {
        let grant = self.grant.take();
        let admission = self.admission.take();
        let ready = self.ready.take();
        self.request = None;
        self.failure = None;
        let dropped = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            drop(ready);
            drop(admission);
        }));
        if let Err(cause) = dropped {
            std::panic::resume_unwind(Box::new(UnpublishedQueueCleanupFailure {
                _cause: cause,
                _grant: grant,
            }));
        }
        let Some(grant) = grant else {
            return;
        };
        match grant.queue_exited_in() {
            Ok(notification) => {
                drop(grant);
                notification.notify();
            }
            Err(error) => {
                std::panic::resume_unwind(Box::new(UnpublishedQueueCleanupFailure {
                    _cause: Box::new(error),
                    _grant: Some(grant),
                }));
            }
        }
    }
}

#[cfg(test)]
struct UnpublishedQueueCleanupFailure {
    // Same original grant remains queued if cleanup did not prove exit.
    _cause: Box<dyn std::any::Any + Send>,
    _grant: Option<novarocks_workload_control::joint_admission::RpcQueuedInputGrant>,
}

/// The receipt an acknowledgement carries.
///
/// Not `Eq`: a release carries the backend's sealed runtime-filter
/// contribution, and the generated wire model of those counters is only
/// `PartialEq`.
#[derive(Clone, Debug, PartialEq)]
pub enum AckPayload {
    /// The outcome carries no receipt, either because the operation kind has
    /// none or because it failed closed.
    None,
    AdmissionTicket(ParticipationAdmissionTicketReceipt),
    Create(Box<CreateTaskReceipt>),
    Update(UpdateTaskReceipt),
    Participation(ParticipationReceipt),
    Quiesce(QuiesceParticipationReceipt),
    Release {
        receipt: ParticipationReceipt,
        outcome: ReleaseOutcome,
        /// The releasing backend's sealed runtime-filter observation.
        ///
        /// `None` means this backend installed no participant for the query.
        /// An unavailable variant means it held one and could not publish its
        /// contribution; neither is an empty contribution.
        runtime_filter: Option<QueryTerminalProfileContributionTelemetry>,
    },
}

/// One settled operation. A domain failure never fabricates a positive ACK.
#[derive(Debug)]
pub struct OperationAcknowledgement {
    operation_id: TaskOperationId,
    kind: OperationKind,
    result: OperationAcknowledgementResult,
    canonical: Option<crate::rpc::apply_send_owner::CanonicalAcknowledgement>,
}
#[derive(Clone, Debug, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "Canonical replies use the original boxed cell array and intake messages box the whole acknowledgement; keeping the complete result inline preserves by-value construction and clone paths without an additional result allocation."
)]
enum OperationAcknowledgementResult {
    Worker(novarocks_execution_contract::operation::OperationResult<AckPayload>),
    NonWorker {
        dispatch: OperationDispatchResult,
        payload: AckPayload,
        detail: Option<SafeDetail>,
        local_failure: Option<LocalAcknowledgementFailure>,
    },
}
#[derive(Clone, Debug, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "The existing paid acknowledgement slot already retains the protocol failure inline; boxing would add a separate allocation on that path."
)]
enum LocalAcknowledgementFailure {
    Protocol(novarocks_query::execution_error::ExecutionFailureInput),
    Governance(novarocks_workload_control::WorkError),
}
static NO_ACK_PAYLOAD: AckPayload = AckPayload::None;
impl Clone for OperationAcknowledgement {
    fn clone(&self) -> Self {
        if let Some(canonical) = &self.canonical {
            return Self {
                operation_id: self.operation_id,
                kind: self.kind,
                result: OperationAcknowledgementResult::NonWorker {
                    dispatch: OperationDispatchResult::TransportUnknown,
                    payload: AckPayload::None,
                    detail: None,
                    local_failure: None,
                },
                canonical: Some(canonical.clone()),
            };
        }
        Self {
            operation_id: self.operation_id,
            kind: self.kind,
            result: self.result.clone(),
            canonical: None,
        }
    }
}
impl PartialEq for OperationAcknowledgement {
    fn eq(&self, other: &Self) -> bool {
        self.operation_id == other.operation_id
            && self.kind == other.kind
            && self.original_result() == other.original_result()
    }
}
impl OperationAcknowledgement {
    /// Borrow the original local dispatch refusal from its receipt owner.
    pub fn governance_failure(&self) -> Option<&novarocks_workload_control::WorkError> {
        if let Some(canonical) = &self.canonical {
            return canonical.governance_failure();
        }
        match &self.result {
            OperationAcknowledgementResult::NonWorker {
                local_failure: Some(LocalAcknowledgementFailure::Governance(error)),
                ..
            } => Some(error),
            _ => None,
        }
    }
    #[cfg(test)]
    pub(crate) fn shares_original_canonical_with(&self, other: &Self) -> bool {
        self.canonical
            .as_ref()
            .zip(other.canonical.as_ref())
            .is_some_and(|(a, b)| std::ptr::eq(a.original(), b.original()))
    }
    fn original_result(&self) -> &OperationAcknowledgementResult {
        self.canonical
            .as_ref()
            .map_or(&self.result, |canonical| &canonical.original().result)
    }
    pub(crate) fn bind_canonical_telemetry(
        &mut self,
        owner: std::sync::Weak<
            dyn novarocks_proto_codec::lifecycle::terminal::CanonicalTerminalTelemetry,
        >,
        ordinal: usize,
    ) {
        assert!(
            self.canonical.is_none(),
            "the canonical cell receives an original acknowledgement"
        );
        let payload = match &mut self.result {
            OperationAcknowledgementResult::Worker(
                novarocks_execution_contract::operation::OperationResult::Verdict {
                    acknowledgement: Some(payload),
                    ..
                },
            )
            | OperationAcknowledgementResult::NonWorker { payload, .. } => Some(payload),
            _ => None,
        };
        if let Some(AckPayload::Release {
            runtime_filter: Some(telemetry),
            ..
        }) = payload
        {
            telemetry.bind_canonical_owner(owner, ordinal);
        }
    }
    pub(crate) fn from_canonical(
        original: &Self,
        canonical: crate::rpc::apply_send_owner::CanonicalAcknowledgement,
    ) -> Self {
        Self {
            operation_id: original.operation_id,
            kind: original.kind,
            result: OperationAcknowledgementResult::NonWorker {
                dispatch: OperationDispatchResult::TransportUnknown,
                payload: AckPayload::None,
                detail: None,
                local_failure: None,
            },
            canonical: Some(canonical),
        }
    }
    #[cfg(test)]
    pub fn new(
        operation_id: TaskOperationId,
        kind: OperationKind,
        outcome: OperationOutcome,
        payload: AckPayload,
    ) -> Self {
        Self::worker_receipt(operation_id, kind, outcome, payload)
    }
    /// A local refusal is not a Worker receipt. Its original typed failure
    /// travels with the existing non-Worker dispatch result.
    pub(crate) fn local_refusal(
        operation_id: TaskOperationId,
        kind: OperationKind,
        failure: novarocks_query::execution_error::ExecutionFailureInput,
    ) -> Self {
        Self::local_rejection(
            operation_id,
            kind,
            LocalAcknowledgementFailure::Protocol(failure),
        )
    }

    pub(crate) fn local_governance_refusal(
        operation_id: TaskOperationId,
        kind: OperationKind,
        error: novarocks_workload_control::WorkError,
    ) -> Self {
        Self::local_rejection(
            operation_id,
            kind,
            LocalAcknowledgementFailure::Governance(error),
        )
    }

    fn local_rejection(
        operation_id: TaskOperationId,
        kind: OperationKind,
        failure: LocalAcknowledgementFailure,
    ) -> Self {
        Self {
            operation_id,
            kind,
            canonical: None,
            result: OperationAcknowledgementResult::NonWorker {
                dispatch: OperationDispatchResult::NonWorkerRejected,
                payload: AckPayload::None,
                detail: None,
                local_failure: Some(failure),
            },
        }
    }

    pub(crate) fn local_failure(
        &self,
    ) -> Option<&novarocks_query::execution_error::ExecutionFailureInput> {
        match self.original_result() {
            OperationAcknowledgementResult::NonWorker {
                local_failure: Some(LocalAcknowledgementFailure::Protocol(failure)),
                ..
            } => Some(failure),
            _ => None,
        }
    }

    pub fn worker_receipt(
        operation_id: TaskOperationId,
        kind: OperationKind,
        outcome: OperationOutcome,
        payload: AckPayload,
    ) -> Self {
        Self::from_dispatch_result(
            operation_id,
            kind,
            OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(outcome)),
            payload,
        )
    }
    pub fn worker_domain_failure(
        operation_id: TaskOperationId,
        kind: OperationKind,
        outcome: novarocks_execution_contract::operation::DomainFailureOutcome,
        failure: novarocks_execution_contract::operation::OperationDomainFailure,
    ) -> Self {
        Self {
            operation_id,
            kind,
            canonical: None,
            result: OperationAcknowledgementResult::Worker(
                novarocks_execution_contract::operation::OperationResult::DomainFailure {
                    outcome,
                    failure,
                },
            ),
        }
    }
    #[cfg(test)]
    pub const fn transport_unknown(operation_id: TaskOperationId, kind: OperationKind) -> Self {
        Self::from_dispatch_result(
            operation_id,
            kind,
            OperationDispatchResult::TransportUnknown,
            AckPayload::None,
        )
    }

    pub fn from_dispatch_result(
        operation_id: TaskOperationId,
        kind: OperationKind,
        dispatch_result: OperationDispatchResult,
        payload: AckPayload,
    ) -> Self {
        let result = match dispatch_result {
            OperationDispatchResult::WorkerReceipt(receipt) => {
                OperationAcknowledgementResult::Worker(
                    novarocks_execution_contract::operation::OperationResult::Verdict {
                        outcome: receipt.outcome(),
                        detail: None,
                        acknowledgement: Some(payload),
                    },
                )
            }
            dispatch => OperationAcknowledgementResult::NonWorker {
                dispatch,
                payload,
                detail: None,
                local_failure: (dispatch == OperationDispatchResult::ApplyReplyContractViolation)
                    .then(|| {
                        LocalAcknowledgementFailure::Protocol(
                            super::protocol_facts::apply_reply_contract_violation(),
                        )
                    }),
            },
        };
        Self {
            operation_id,
            kind,
            result,
            canonical: None,
        }
    }
    /// Protocol diagnostics cannot replace a producer's domain failure.
    pub fn with_detail(mut self, detail: Option<SafeDetail>) -> Self {
        assert!(
            self.canonical.is_none(),
            "diagnostics freeze before canonical publication"
        );
        match &mut self.result {
            OperationAcknowledgementResult::Worker(
                novarocks_execution_contract::operation::OperationResult::Verdict {
                    detail: held,
                    ..
                },
            )
            | OperationAcknowledgementResult::NonWorker { detail: held, .. } => *held = detail,
            OperationAcknowledgementResult::Worker(
                novarocks_execution_contract::operation::OperationResult::DomainFailure { .. },
            ) => panic!("a domain failure cannot be rewritten as a protocol diagnostic"),
        }
        self
    }
    pub const fn operation_id(&self) -> TaskOperationId {
        self.operation_id
    }
    pub const fn kind(&self) -> OperationKind {
        self.kind
    }
    pub fn worker_outcome(&self) -> Option<OperationOutcome> {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => Some(result.outcome()),
            OperationAcknowledgementResult::NonWorker { .. } => None,
        }
    }
    pub fn dispatch_result(&self) -> OperationDispatchResult {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => {
                OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                    result.outcome(),
                ))
            }
            OperationAcknowledgementResult::NonWorker { dispatch, .. } => *dispatch,
        }
    }
    pub fn payload(&self) -> &AckPayload {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(
                novarocks_execution_contract::operation::OperationResult::Verdict {
                    acknowledgement: Some(payload),
                    ..
                },
            )
            | OperationAcknowledgementResult::NonWorker { payload, .. } => payload,
            _ => &NO_ACK_PAYLOAD,
        }
    }
    pub fn detail(&self) -> Option<&SafeDetail> {
        match self.original_result() {
            OperationAcknowledgementResult::Worker(result) => result.detail(),
            OperationAcknowledgementResult::NonWorker { detail, .. } => detail.as_ref(),
        }
    }
    /// Exact result branch with the acknowledgement body left with its original owner.
    pub fn worker_header(
        &self,
    ) -> Option<novarocks_execution_contract::operation::OperationResult<std::convert::Infallible>>
    {
        use novarocks_execution_contract::operation::OperationResult;
        match self.original_result() {
            OperationAcknowledgementResult::Worker(OperationResult::Verdict {
                outcome,
                detail,
                ..
            }) => Some(OperationResult::Verdict {
                outcome: *outcome,
                detail: detail.clone(),
                acknowledgement: None,
            }),
            OperationAcknowledgementResult::Worker(OperationResult::DomainFailure {
                outcome,
                failure,
            }) => Some(OperationResult::DomainFailure {
                outcome: *outcome,
                failure: failure.clone(),
            }),
            OperationAcknowledgementResult::NonWorker { .. } => None,
        }
    }
    pub fn is_applied(&self) -> bool {
        matches!(
            self.worker_outcome(),
            Some(OperationOutcome::Accepted | OperationOutcome::Idempotent)
        )
    }
}

#[cfg(test)]
/// One batch of intents the dispatcher released for one backend and lane.
#[derive(Debug)]
pub struct DispatchBatch {
    pub(crate) backend_pending: Option<crate::rpc::task_transport::RpcBatchAdmission>,
    backend: WorkerProcessId,
    lane: DispatchLane,
    operations: Vec<OperationIntent>,
    queue_permits: Vec<Box<dyn TaskOperationQueuePermit>>,
    queued_bytes: usize,
}

#[cfg(test)]
impl DispatchBatch {
    /// Actual resident element backing for the two fixture batch vectors.
    /// Their Vec headers and scalar batch fields stay in the enclosing value;
    /// there is no per-operation dispatcher node in this final carrier.
    pub(crate) fn queued_entry_layouts() -> [std::alloc::Layout; 2] {
        [
            std::alloc::Layout::new::<OperationIntent>(),
            std::alloc::Layout::new::<Box<dyn TaskOperationQueuePermit>>(),
        ]
    }

    fn assert_exact_queued_capacity(&self) {
        assert_eq!(
            self.operations.len(),
            self.operations.capacity(),
            "the actual queued operation array must match its per-entry invoice"
        );
        assert_eq!(
            self.queue_permits.len(),
            self.queue_permits.capacity(),
            "the actual original permit array must match its per-entry invoice"
        );
    }

    #[cfg(test)]
    pub(crate) fn test_fixture(
        backend: WorkerProcessId,
        lane: DispatchLane,
        operations: Vec<OperationIntent>,
        queued_bytes: usize,
    ) -> Self {
        let queue_permits = operations
            .iter()
            .map(|_| Box::new(TestQueuePermit) as Box<dyn TaskOperationQueuePermit>)
            .collect();
        Self::with_queue_permits(backend, lane, operations, queue_permits, queued_bytes)
    }

    pub(crate) fn with_queue_permits(
        backend: WorkerProcessId,
        lane: DispatchLane,
        operations: Vec<OperationIntent>,
        queue_permits: Vec<Box<dyn TaskOperationQueuePermit>>,
        queued_bytes: usize,
    ) -> Self {
        assert_eq!(
            operations.len(),
            queue_permits.len(),
            "every queued operation must retain one process reservation"
        );
        // Strip spare capacity before these exact entries become the queued
        // carrier. Box<[T]> -> Vec<T> retains the same elements with cap=len;
        // no intent, permit or original payload is cloned or replaced.
        let operations = operations.into_boxed_slice().into_vec();
        let queue_permits = queue_permits.into_boxed_slice().into_vec();
        let batch = Self {
            backend,
            lane,
            backend_pending: None,
            operations,
            queue_permits,
            queued_bytes,
        };
        batch.assert_exact_queued_capacity();
        batch
    }

    #[cfg(test)]
    pub(crate) fn replace_fixture_permits(
        &mut self,
        permits: Vec<Box<dyn TaskOperationQueuePermit>>,
    ) {
        assert_eq!(self.operations.len(), permits.len());
        // Preserve the SAME actual governed permit objects while removing
        // spare pointer slots which have no corresponding per-entry grant.
        self.queue_permits = permits.into_boxed_slice().into_vec();
        self.assert_exact_queued_capacity();
    }

    pub const fn backend(&self) -> WorkerProcessId {
        self.backend
    }

    pub const fn lane(&self) -> DispatchLane {
        self.lane
    }

    pub fn operations(&self) -> &[OperationIntent] {
        &self.operations
    }

    pub const fn queued_bytes(&self) -> usize {
        self.queued_bytes
    }

    /// Transfers every queue reservation into accepted RPC I/O ownership.
    pub(crate) fn commit_queue_permits(mut self) -> Vec<Box<dyn TaskOperationQueuePermit>> {
        self.assert_exact_queued_capacity();
        for permit in &mut self.queue_permits {
            permit.mark_in_flight();
        }
        std::mem::take(&mut self.queue_permits)
    }
}

#[cfg(test)]
/// The result of one non-blocking transport admission attempt.
#[derive(Debug)]
pub enum TaskOperationSubmit {
    AdmissionFailed {
        batch: DispatchBatch,
        error: novarocks_workload_control::WorkError,
    },
    /// The transport owns the batch and will settle every operation.
    Accepted,
    /// No transport capacity was consumed; the caller still owns the exact
    /// batch and may restore it without recreating any intent.
    Backpressured(DispatchBatch),
    /// The asynchronous actor gate permanently refused this exact batch
    /// before RPC transport ownership. The caller still owns the carrier
    /// and must roll every operation back as definitely unsent.
    Rejected {
        batch: DispatchBatch,
        reason: String,
    },
}

/// One process-level reservation attached to an operation while it is queued.
///
/// The reservation moves with the exact operation through dequeue, transport
/// backpressure and replay. Once the transport accepts the batch it becomes an
/// in-flight reservation and remains held until that send settles or drops.
#[cfg(test)]
pub trait TaskOperationQueuePermit: std::fmt::Debug + Send {
    fn mark_in_flight(&mut self);
    /// Borrow the original Backend queue capability for the same batch's
    /// actual dispatch cut. Absence is not permission to omit governance.
    /// Call outside WC State while the original queue holder stays stable.
    fn rpc_dispatch_input(
        &self,
    ) -> Option<&novarocks_workload_control::joint_admission::RpcQueuedInputGrant> {
        None
    }
}

#[cfg(test)]
/// Result of reserving process capacity before an operation enters an attempt
/// queue.
///
/// The two refusals are different facts and their callers treat them
/// differently. A full target says nothing about any other target, so an
/// admission pass skips only that target's later candidates. A full process
/// window refuses every target alike, so the pass stops.
#[derive(Debug)]
pub enum TaskOperationQueueAdmission {
    Admitted(Box<dyn TaskOperationQueuePermit>),
    /// This target's own window is full; other targets may still admit.
    TargetFull,
    /// A process-wide window is full; no target can admit until capacity is
    /// released.
    ProcessFull,
    /// The original paid source failed before any physical queue publication.
    Rejected(novarocks_workload_control::WorkError),
}

#[cfg(test)]
#[derive(Debug)]
struct TestQueuePermit;

#[cfg(test)]
impl TaskOperationQueuePermit for TestQueuePermit {
    fn mark_in_flight(&mut self) {}
}

#[cfg(test)]
/// The seam a later transport owner implements.
///
/// A submission must not block on a wire round trip: acknowledgements come
/// back separately, which is what lets the coordinator keep one serial runner.
pub trait TaskOperationSink: std::fmt::Debug + Send + Sync {
    fn try_reserve_queue(
        &self,
        request: TaskOperationQueueRequest,
        preparation: &mut TaskOperationQueuePreparation,
    ) -> TaskOperationQueueAdmission;

    fn try_submit(&self, batch: DispatchBatch) -> TaskOperationSubmit;
}
