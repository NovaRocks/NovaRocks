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

//! The closed typed operation surface, its receipts, and the machine-readable
//! outcome classification.
//!
//! Eight typed operations and one logical status subscription are the whole
//! control and observation surface of a task; the root result keeps its own
//! data plane. Every operation carries its own identity and deadline, and
//! every one produces its own receipt, so batching several onto one wire
//! request never gives them shared atomicity, a shared revision, or a shared
//! success.
//!
//! Endpoint retry, dispatch, admission, and resource policy belongs to the
//! query application, Worker, or RPC adapter rather than this contract.

pub use novarocks_connector_types::OperationIdentity;
use std::fmt;
use std::num::NonZeroU64;
use std::time::Duration;

use std::sync::Arc;

use crate::task_execution::descriptor::TaskDescriptor;
use crate::task_execution::domain::{
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, DomainProgression, DomainVersion, EdgeOpenVersion, ExchangeEdgeId, PlanNodeId,
    SplitOffer, SplitWatermark, TaskDomainKind,
};
use crate::task_execution::identity::{
    AdmissionEpochCapability, AdmissionTicketId, IdentityMismatch, ParticipationRef, TaskIdentity,
    TaskOperationId,
};
use crate::task_execution::lease::{LeaseReceipt, LeaseSequence, LeaseValidFor};
use crate::task_execution::status::{AbortCause, CancelReason, TaskStatus};
use crate::task_execution::task_convergence::FinalTaskInfoKey;
use crate::task_execution::transition::ParticipationState;

/// The operations that make up the task control and observation surface.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum OperationKind {
    AcquireParticipationAdmissionTicket,
    CreateTask,
    UpdateTask,
    UpdateParticipation,
    CancelTask,
    AbortParticipation,
    QuiesceParticipation,
    ReleaseParticipation,
    FetchTaskDynamicFilters,
    GetFinalTaskInfo,
}

/// Closed semantic shape used by independent dispatch, transport, and BE
/// method policies. It separates the three UpdateParticipation commands that
/// intentionally share one receipt kind.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum OperationShape {
    AcquireParticipationAdmissionTicket,
    EstablishParticipation,
    CreateTask,
    UpdateTask,
    AdvanceParticipationDomain,
    RenewParticipationLease,
    CancelTask,
    AbortParticipation,
    QuiesceParticipation,
    ReleaseParticipation,
    FetchTaskDynamicFilters,
    GetFinalTaskInfo,
}

impl OperationShape {
    pub const fn kind(self) -> OperationKind {
        match self {
            Self::AcquireParticipationAdmissionTicket => {
                OperationKind::AcquireParticipationAdmissionTicket
            }
            Self::EstablishParticipation
            | Self::AdvanceParticipationDomain
            | Self::RenewParticipationLease => OperationKind::UpdateParticipation,
            Self::CreateTask => OperationKind::CreateTask,
            Self::UpdateTask => OperationKind::UpdateTask,
            Self::CancelTask => OperationKind::CancelTask,
            Self::AbortParticipation => OperationKind::AbortParticipation,
            Self::QuiesceParticipation => OperationKind::QuiesceParticipation,
            Self::ReleaseParticipation => OperationKind::ReleaseParticipation,
            Self::FetchTaskDynamicFilters => OperationKind::FetchTaskDynamicFilters,
            Self::GetFinalTaskInfo => OperationKind::GetFinalTaskInfo,
        }
    }
}

impl OperationKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AcquireParticipationAdmissionTicket => "AcquireParticipationAdmissionTicket",
            Self::CreateTask => "CreateTask",
            Self::UpdateTask => "UpdateTask",
            Self::UpdateParticipation => "UpdateParticipation",
            Self::CancelTask => "CancelTask",
            Self::AbortParticipation => "AbortParticipation",
            Self::QuiesceParticipation => "QuiesceParticipation",
            Self::ReleaseParticipation => "ReleaseParticipation",
            Self::FetchTaskDynamicFilters => "FetchTaskDynamicFilters",
            Self::GetFinalTaskInfo => "GetFinalTaskInfo",
        }
    }
}

impl fmt::Display for OperationKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Why a requested wait is not representable.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum MaxWaitError {
    Zero,
    Overflow,
}

impl fmt::Display for MaxWaitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Zero => "max_wait must be greater than zero",
            Self::Overflow => "max_wait exceeds the representable range",
        })
    }
}

impl std::error::Error for MaxWaitError {}

/// Why a requested result payload byte limit is not representable.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ResultByteLimitError;

impl fmt::Display for ResultByteLimitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("max_result_bytes must be greater than zero")
    }
}

impl std::error::Error for ResultByteLimitError {}

/// Positive payload bytes one root-result poll is willing to receive.
///
/// This value is transport-neutral. A concrete transport may impose a lower
/// ceiling to leave room for its response envelope and framing.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ResultByteLimit(u64);

impl ResultByteLimit {
    pub const fn new(value: u64) -> Result<Self, ResultByteLimitError> {
        if value == 0 {
            Err(ResultByteLimitError)
        } else {
            Ok(Self(value))
        }
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Zero-based sequence of one root result packet.
///
/// Acknowledgements use this type so the absence of an acknowledgement stays
/// distinct from acknowledging packet zero.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct ResultPacketSequence(u64);

impl ResultPacketSequence {
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(value) => Some(Self(value)),
            None => None,
        }
    }
}

/// How long a backend may spend on one operation.
///
/// This is a duration, never a cross-host absolute deadline: the backend
/// starts counting from its own monotonic clock when the operation arrives.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct MaxWait(Duration);

impl MaxWait {
    /// What a coordinator requests for an establish or a create, which may wait
    /// on the creation gate.
    pub const DEFAULT_CREATE: Duration = Duration::from_secs(15);

    /// What a coordinator requests for an update, a read, a cancel, an abort, or
    /// a release.
    pub const DEFAULT_UPDATE: Duration = Duration::from_secs(5);

    /// The largest wait this contract represents before clamping.
    pub const MAX_REPRESENTABLE: Duration = Duration::from_secs(300);

    pub fn new(value: Duration) -> Result<Self, MaxWaitError> {
        if value.is_zero() {
            return Err(MaxWaitError::Zero);
        }
        if value > Self::MAX_REPRESENTABLE {
            return Err(MaxWaitError::Overflow);
        }
        Ok(Self(value))
    }

    /// The default wait for one operation kind.
    pub fn default_for(kind: OperationKind) -> Self {
        let value = match kind {
            OperationKind::AcquireParticipationAdmissionTicket | OperationKind::CreateTask => {
                Self::DEFAULT_CREATE
            }
            OperationKind::UpdateParticipation => Self::DEFAULT_CREATE,
            _ => Self::DEFAULT_UPDATE,
        };
        Self(value)
    }

    pub const fn get(self) -> Duration {
        self.0
    }
}

/// Identity and deadline carried by every operation.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct OperationEnvelope {
    operation_id: TaskOperationId,
    kind: OperationKind,
    max_wait: MaxWait,
}

impl OperationEnvelope {
    pub const fn new(
        operation_id: TaskOperationId,
        kind: OperationKind,
        max_wait: MaxWait,
    ) -> Self {
        Self {
            operation_id,
            kind,
            max_wait,
        }
    }

    /// An envelope with the default wait for its kind.
    pub fn with_default_wait(operation_id: TaskOperationId, kind: OperationKind) -> Self {
        Self::new(operation_id, kind, MaxWait::default_for(kind))
    }

    pub const fn operation_id(self) -> TaskOperationId {
        self.operation_id
    }

    pub const fn kind(self) -> OperationKind {
        self.kind
    }

    pub const fn max_wait(self) -> MaxWait {
        self.max_wait
    }
}

/// The machine-readable outcome categories of one operation.
///
/// Every category is a Worker-produced receipt verdict with an exact wire
/// representation. Transport failure, observation loss, and destination
/// delivery are query-side port results and do not enter this enum.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum OperationOutcome {
    /// The operation owner failed locally. This is fatal to the attempt and
    /// proves neither Task termination nor physical resource convergence.
    /// Previously published receipts remain valid.
    OwnerFailed,
    /// The operation was applied.
    Accepted,
    /// An exact replay of an already applied operation.
    Idempotent,
    /// The operation exceeded its effective wait while queued or waiting on
    /// the creation gate. Nothing was created and nothing partial remains.
    OperationTimedOut,
    /// A different task, stage, query, or backend process.
    IdentityMismatch,
    /// Advance or renew reached a genuinely absent participation with no
    /// retirement fence.
    ParticipationNotEstablished,
    /// An establish conflicted with the participation that already exists.
    ParticipationConflict,
    /// A domain token was replayed with different content, skipped a value, or
    /// arrived after a seal.
    DomainConflict,
    /// The application lease was not renewed before its backend-local expiry.
    LeaseExpired,
    /// A release found tasks, output, reads, or operations still draining.
    ReleaseNotReady,
    /// A late operation reached a retained terminal participation without
    /// conflicting.
    ParticipationTerminalReceipt,
    /// Malformed, out of bounds, or an illegal state transition.
    InvalidStateOrRequest,
    /// A terminal task received a new update it never applied.
    TerminalRejected,
    /// The retained record was reaped, or a retirement fence rejected it.
    Gone,
    /// A per-participation or per-backend capacity bound was reached. This fails
    /// closed rather than degrading: there is no older path to fall back to.
    ResourceExhausted,
    /// Create arrived before its exact Participation establishment became Active.
    /// No task was accepted; wait for the Establish receipt before retrying.
    NotReady,
    /// The bounded preparation queue is full while charged work can still
    /// leave it. No task was accepted by this operation.
    PreparationBusy,
    /// Admission found an older unredeemed ticket for the same participation. The
    /// new operation created no grant and may retry after bounded backoff.
    AdmissionTicketStillActive,
    /// This item's reply would exceed the negotiated limit. It was not applied.
    ReplyCapacityExceeded,
}

/// The split receipt of one plan node.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct PlanNodeSplitReceipt {
    node: PlanNodeId,
    watermark: SplitWatermark,
    queued_splits: Option<u64>,
}

impl PlanNodeSplitReceipt {
    pub const fn new(node: PlanNodeId, watermark: SplitWatermark) -> Self {
        Self {
            node,
            watermark,
            queued_splits: None,
        }
    }

    pub const fn with_queued_splits(mut self, value: u64) -> Self {
        self.queued_splits = Some(value);
        self
    }

    pub const fn node(self) -> PlanNodeId {
        self.node
    }

    pub const fn watermark(self) -> SplitWatermark {
        self.watermark
    }

    pub const fn queued_splits(self) -> Option<u64> {
        self.queued_splits
    }
}

/// The receipt of one task-scoped domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskDomainReceipt {
    /// One receipt entry per plan node the request covered. There is no
    /// task-global split sequence.
    SplitAssignment {
        nodes: Vec<PlanNodeSplitReceipt>,
        progression: DomainProgression,
    },
    TaskDynamicFilter {
        accepted_version: Option<DomainVersion>,
        progression: DomainProgression,
    },
    OpenExchangeEdges {
        accepted_version: EdgeOpenVersion,
        opened: Vec<ExchangeEdgeId>,
        progression: DomainProgression,
    },
    CloseExchangeDestination {
        accepted_version: DomainVersion,
        progression: DomainProgression,
    },
}

impl TaskDomainReceipt {
    pub const fn kind(&self) -> TaskDomainKind {
        match self {
            Self::SplitAssignment { .. } => TaskDomainKind::SplitAssignment,
            Self::TaskDynamicFilter { .. } => TaskDomainKind::TaskDynamicFilter,
            Self::OpenExchangeEdges { .. } => TaskDomainKind::OpenExchangeEdges,
            Self::CloseExchangeDestination { .. } => TaskDomainKind::CloseExchangeDestination,
        }
    }

    pub const fn progression(&self) -> DomainProgression {
        match self {
            Self::SplitAssignment { progression, .. }
            | Self::TaskDynamicFilter { progression, .. }
            | Self::OpenExchangeEdges { progression, .. }
            | Self::CloseExchangeDestination { progression, .. } => *progression,
        }
    }
}

/// The receipt of one participation domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ParticipationDomainReceipt {
    CatalogBinding {
        accepted_version: Option<DomainVersion>,
        progression: DomainProgression,
    },
    SharedDynamicFilter {
        accepted_version: Option<DomainVersion>,
        progression: DomainProgression,
    },
    /// Only the lease and the accepted epoch are reported. No credential
    /// material, and no digest of any, ever appears in a receipt.
    Credential {
        credential_domain_id: CredentialDomainId,
        accepted_epoch: CredentialEpoch,
        progression: DomainProgression,
    },
}

impl ParticipationDomainReceipt {
    pub const fn progression(&self) -> DomainProgression {
        match self {
            Self::CatalogBinding { progression, .. }
            | Self::SharedDynamicFilter { progression, .. }
            | Self::Credential { progression, .. } => *progression,
        }
    }
}

/// The acknowledgement of a task creation.
///
/// The acknowledgement proves Worker accepted this exact identity and owns
/// its bounded preparation and eventual terminal record. Installation is a
/// later versioned status fact; the initial domain receipts are absent until
/// that fact, and the current snapshot closes the Create/observe race.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CreateTaskReceipt {
    identity: TaskIdentity,
    domains: Arc<Vec<TaskDomainReceipt>>,
    current_status: TaskStatus,
}

impl CreateTaskReceipt {
    pub fn new(
        identity: TaskIdentity,
        domains: Vec<TaskDomainReceipt>,
        current_status: TaskStatus,
    ) -> Self {
        Self {
            identity,
            domains: Arc::new(domains),
            current_status,
        }
    }

    /// Share the original bounded receipt vector without traversing its
    /// members in a single protocol actor step.
    pub fn from_shared(
        identity: TaskIdentity,
        domains: Arc<Vec<TaskDomainReceipt>>,
        current_status: TaskStatus,
    ) -> Self {
        Self {
            identity,
            domains,
            current_status,
        }
    }

    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub fn domains(&self) -> &[TaskDomainReceipt] {
        &self.domains
    }

    pub const fn current_status(&self) -> &TaskStatus {
        &self.current_status
    }
}

/// The acknowledgement of a task update.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct UpdateTaskReceipt {
    identity: TaskIdentity,
    domains: Vec<TaskDomainReceipt>,
}

impl UpdateTaskReceipt {
    pub const fn new(identity: TaskIdentity, domains: Vec<TaskDomainReceipt>) -> Self {
        Self { identity, domains }
    }

    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub fn domains(&self) -> &[TaskDomainReceipt] {
        &self.domains
    }
}

/// The acknowledgement of a participation operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParticipationReceipt {
    participation: ParticipationRef,
    state: ParticipationState,
    lease: Option<LeaseReceipt>,
    domains: Vec<ParticipationDomainReceipt>,
}

impl ParticipationReceipt {
    pub const fn new(participation: ParticipationRef, state: ParticipationState) -> Self {
        Self {
            participation,
            state,
            lease: None,
            domains: Vec::new(),
        }
    }

    pub const fn with_lease(mut self, receipt: LeaseReceipt) -> Self {
        self.lease = Some(receipt);
        self
    }

    pub fn with_domains(mut self, domains: Vec<ParticipationDomainReceipt>) -> Self {
        self.domains = domains;
        self
    }

    pub const fn participation(&self) -> ParticipationRef {
        self.participation
    }

    pub const fn state(&self) -> ParticipationState {
        self.state
    }

    pub const fn lease(&self) -> Option<LeaseReceipt> {
        self.lease
    }

    pub fn domains(&self) -> &[ParticipationDomainReceipt] {
        &self.domains
    }
}

/// The immutable admission grant returned by the issuing worker.
///
/// The participation and validity are repeated deliberately. A caller validates the
/// receipt against its exact request instead of treating possession of an
/// opaque ticket id as proof that it was issued for the right attempt.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct ParticipationAdmissionTicketReceipt {
    ticket_id: AdmissionTicketId,
    participation: ParticipationRef,
    valid_for: LeaseValidFor,
}

impl ParticipationAdmissionTicketReceipt {
    pub const fn new(
        ticket_id: AdmissionTicketId,
        participation: ParticipationRef,
        valid_for: LeaseValidFor,
    ) -> Self {
        Self {
            ticket_id,
            participation,
            valid_for,
        }
    }

    pub const fn ticket_id(self) -> AdmissionTicketId {
        self.ticket_id
    }

    pub const fn participation(self) -> ParticipationRef {
        self.participation
    }

    pub const fn valid_for(self) -> LeaseValidFor {
        self.valid_for
    }
}

/// How a release request was answered.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ReleaseOutcome {
    /// Shared resources were released and the participation is retained terminal.
    Released,
    /// Local tasks, output, reads, or operations are still draining. The
    /// participation stays active, this operation was not applied, and it does not
    /// occupy the first-wins position, so the identical request may be
    /// retried once state advances.
    NotReady,
    /// The participation was already terminal. The receipt reports the original
    /// cause.
    AlreadyTerminal,
}

/// One split-domain offer for one plan node: a contiguous batch, or the
/// standalone terminal marker that names no range.
///
/// The tokens are neutral and the connector payload is codec-owned, so this
/// layer can validate the watermark contract of ADR-0123 without ever
/// interpreting a connector split. [`SplitOffer`] carries the range invariant,
/// so an intent cannot be built around a descending or invented range.
#[derive(Clone, Debug)]
pub struct SplitAssignmentIntent {
    node: PlanNodeId,
    offer: SplitOffer,
    payload: Arc<dyn CodecOwnedContent>,
}

impl SplitAssignmentIntent {
    pub const fn new(
        node: PlanNodeId,
        offer: SplitOffer,
        payload: Arc<dyn CodecOwnedContent>,
    ) -> Self {
        Self {
            node,
            offer,
            payload,
        }
    }

    pub const fn node(&self) -> PlanNodeId {
        self.node
    }

    pub const fn offer(&self) -> SplitOffer {
        self.offer
    }

    pub const fn no_more_splits(&self) -> bool {
        self.offer.no_more_splits()
    }

    pub fn payload(&self) -> &Arc<dyn CodecOwnedContent> {
        &self.payload
    }
}

/// A closed task-scoped domain change.
#[derive(Clone, Debug)]
pub enum TaskDomainUpdate {
    SplitAssignment(SplitAssignmentIntent),
    TaskDynamicFilter {
        version: DomainVersion,
        payload: Arc<dyn CodecOwnedContent>,
    },
    /// Grants send permission on edges the descriptor already froze. It can
    /// neither add a destination nor widen an inbound authorization.
    OpenExchangeEdges {
        version: EdgeOpenVersion,
        edges: Vec<ExchangeEdgeId>,
    },
    /// Withdraws one frozen destination's send need without changing its
    /// edge's other destinations or claiming that the receiver has stopped.
    CloseExchangeDestination {
        version: DomainVersion,
        edge: ExchangeEdgeId,
        destination: TaskIdentity,
    },
}

impl TaskDomainUpdate {
    pub const fn kind(&self) -> TaskDomainKind {
        match self {
            Self::SplitAssignment(_) => TaskDomainKind::SplitAssignment,
            Self::TaskDynamicFilter { .. } => TaskDomainKind::TaskDynamicFilter,
            Self::OpenExchangeEdges { .. } => TaskDomainKind::OpenExchangeEdges,
            Self::CloseExchangeDestination { .. } => TaskDomainKind::CloseExchangeDestination,
        }
    }
}

/// A credential rotation of one participation.
///
/// The material is confidential, so this type has a hand-written `Debug` that
/// renders a placeholder. Nothing here can fingerprint or print the secret.
#[derive(Clone)]
pub struct CredentialUpdate {
    credential_domain_id: CredentialDomainId,
    epoch: CredentialEpoch,
    material: Arc<dyn ConfidentialContent>,
}

impl CredentialUpdate {
    pub const fn new(
        credential_domain_id: CredentialDomainId,
        epoch: CredentialEpoch,
        material: Arc<dyn ConfidentialContent>,
    ) -> Self {
        Self {
            credential_domain_id,
            epoch,
            material,
        }
    }

    pub const fn credential_domain_id(&self) -> CredentialDomainId {
        self.credential_domain_id
    }

    pub const fn epoch(&self) -> CredentialEpoch {
        self.epoch
    }

    /// Whether this rotation carries the same material as `installed`.
    pub fn matches_installed(&self, installed: &dyn ConfidentialContent) -> bool {
        self.material.matches(installed)
    }

    pub fn material(&self) -> &Arc<dyn ConfidentialContent> {
        &self.material
    }
}

impl fmt::Debug for CredentialUpdate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CredentialUpdate")
            .field("credential_domain_id", &self.credential_domain_id)
            .field("epoch", &self.epoch)
            .field("material", &"<redacted>")
            .finish()
    }
}

/// A closed participation domain change.
#[derive(Clone, Debug)]
pub enum ParticipationDomainUpdate {
    CatalogBinding {
        version: DomainVersion,
        payload: Arc<dyn CodecOwnedContent>,
    },
    SharedDynamicFilter {
        version: DomainVersion,
        payload: Arc<dyn CodecOwnedContent>,
    },
    Credential(CredentialUpdate),
}

/// Why a request is not a legal value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RequestError {
    /// A create request's participation reference does not address the same query
    /// and backend process as its descriptor.
    ParticipationMismatch(IdentityMismatch),
    /// An update carrying no domain change at all.
    EmptyUpdate,
    /// An edge-open naming no edge.
    EmptyEdgeSet,
}

impl fmt::Display for RequestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ParticipationMismatch(mismatch) => write!(formatter, "create request {mismatch}"),
            Self::EmptyUpdate => formatter.write_str("update request carries no domain change"),
            Self::EmptyEdgeSet => formatter.write_str("edge-open request names no edge"),
        }
    }
}

impl std::error::Error for RequestError {}

impl crate::failure::FailureProjection for RequestError {
    fn failure_fact(&self) -> crate::failure::FailureFact {
        use crate::failure::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::ParticipationMismatch(_) => 1032,
            Self::EmptyUpdate => 1033,
            Self::EmptyEdgeSet => 1034,
        };
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::PROTOCOL, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// Create one task.
///
/// The descriptor is a required field of this type and of no other. There is
/// no optional descriptor anywhere in the protocol, so no request can be
/// ambiguous about whether it creates or updates.
#[derive(Clone, Debug)]
pub struct CreateTask {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
    descriptor: TaskDescriptor,
    initial_domains: Vec<TaskDomainUpdate>,
}

impl CreateTask {
    pub fn try_new(
        operation_id: TaskOperationId,
        participation: ParticipationRef,
        descriptor: TaskDescriptor,
        initial_domains: Vec<TaskDomainUpdate>,
    ) -> Result<Self, RequestError> {
        descriptor
            .identity()
            .verify_participation(participation)
            .map_err(RequestError::ParticipationMismatch)?;
        Ok(Self {
            envelope: OperationEnvelope::with_default_wait(operation_id, OperationKind::CreateTask),
            participation,
            descriptor,
            initial_domains,
        })
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub fn identity(&self) -> TaskIdentity {
        self.descriptor.identity()
    }

    pub const fn participation(&self) -> ParticipationRef {
        self.participation
    }

    pub const fn descriptor(&self) -> &TaskDescriptor {
        &self.descriptor
    }

    pub fn initial_domains(&self) -> &[TaskDomainUpdate] {
        &self.initial_domains
    }
}

/// Advance one task's own domains.
///
/// This type has no descriptor field and never will: creating a task and
/// updating one are different types, not different modes of one request.
#[derive(Clone, Debug)]
pub struct UpdateTask {
    envelope: OperationEnvelope,
    identity: TaskIdentity,
    domains: Vec<TaskDomainUpdate>,
}

impl UpdateTask {
    /// Transfer the original domain vector without cloning its rich members.
    pub fn into_parts(self) -> (OperationEnvelope, TaskIdentity, Vec<TaskDomainUpdate>) {
        (self.envelope, self.identity, self.domains)
    }
    pub fn try_new(
        operation_id: TaskOperationId,
        identity: TaskIdentity,
        domains: Vec<TaskDomainUpdate>,
    ) -> Result<Self, RequestError> {
        if domains.is_empty() {
            return Err(RequestError::EmptyUpdate);
        }
        for domain in &domains {
            if let TaskDomainUpdate::OpenExchangeEdges { edges, .. } = domain
                && edges.is_empty()
            {
                return Err(RequestError::EmptyEdgeSet);
            }
        }
        Ok(Self {
            envelope: OperationEnvelope::with_default_wait(operation_id, OperationKind::UpdateTask),
            identity,
            domains,
        })
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn identity(&self) -> TaskIdentity {
        self.identity
    }

    pub fn domains(&self) -> &[TaskDomainUpdate] {
        &self.domains
    }
}

/// Acquire worker-local capacity before creating a participation.
#[derive(Copy, Clone, Debug)]
pub struct AcquireParticipationAdmissionTicket {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
    valid_for: LeaseValidFor,
    admission_epoch_capability: AdmissionEpochCapability,
}

impl AcquireParticipationAdmissionTicket {
    pub fn new(
        operation_id: TaskOperationId,
        participation: ParticipationRef,
        valid_for: LeaseValidFor,
        admission_epoch_capability: AdmissionEpochCapability,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::AcquireParticipationAdmissionTicket,
            ),
            participation,
            valid_for,
            admission_epoch_capability,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(self) -> ParticipationRef {
        self.participation
    }

    pub const fn valid_for(self) -> LeaseValidFor {
        self.valid_for
    }

    pub const fn admission_epoch_capability(self) -> AdmissionEpochCapability {
        self.admission_epoch_capability
    }
}

/// Both ends project the canonical operation identity independently. Length
/// prefixes preserve user and group boundaries, including embedded punctuation.
pub fn operation_identity_fingerprint(identity: &OperationIdentity) -> ContentFingerprint {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"novarocks.task_execution.establish.identity.v1");
    match identity {
        OperationIdentity::Background => digest.update([0]),
        OperationIdentity::Statement(subject) => {
            digest.update([1]);
            for name in std::iter::once(subject.user().as_ref())
                .chain(subject.groups().iter().map(String::as_str))
            {
                digest.update((name.len() as u64).to_be_bytes());
                digest.update(name.as_bytes());
            }
        }
    }
    let mut result = [0; 16];
    result.copy_from_slice(&digest.finalize()[..16]);
    ContentFingerprint::from_bytes(result)
}

/// Secret-free, typed equality projection for the semantic content of one
/// establish request.
///
/// Operation, participation, and admission ticket remain separate identities. Credential material is deliberately absent.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct EstablishSemanticIdentity {
    identity: ContentFingerprint,
    catalog_binding: ContentFingerprint,
    requires_task_catalogs: bool,
    initial_runtime_filter: ContentFingerprint,
    query_options: ContentFingerprint,
    credential_domain_id: CredentialDomainId,
    credential_epoch: CredentialEpoch,
    initial_lease_valid_for: LeaseValidFor,
}

impl EstablishSemanticIdentity {
    /// Project already-frozen, secret-free content facts. This passive value
    /// grants no admission, credential access, transport or publication right.
    pub const fn from_facts(
        catalog_binding: ContentFingerprint,
        initial_runtime_filter: ContentFingerprint,
        query_options: ContentFingerprint,
        credential_domain_id: CredentialDomainId,
        credential_epoch: CredentialEpoch,
        initial_lease_valid_for: LeaseValidFor,
        identity: ContentFingerprint,
    ) -> Self {
        Self {
            identity,
            catalog_binding,
            requires_task_catalogs: false,
            initial_runtime_filter,
            query_options,
            credential_domain_id,
            credential_epoch,
            initial_lease_valid_for,
        }
    }

    pub const fn with_required_task_catalogs(mut self, required: bool) -> Self {
        self.requires_task_catalogs = required;
        self
    }

    pub const fn requires_task_catalogs(self) -> bool {
        self.requires_task_catalogs
    }

    pub const fn identity(self) -> ContentFingerprint {
        self.identity
    }

    pub const fn catalog_binding(self) -> ContentFingerprint {
        self.catalog_binding
    }

    pub const fn initial_runtime_filter(self) -> ContentFingerprint {
        self.initial_runtime_filter
    }

    pub const fn query_options(self) -> ContentFingerprint {
        self.query_options
    }

    pub const fn credential_domain_id(self) -> CredentialDomainId {
        self.credential_domain_id
    }

    pub const fn credential_epoch(self) -> CredentialEpoch {
        self.credential_epoch
    }

    pub const fn initial_lease_valid_for(self) -> LeaseValidFor {
        self.initial_lease_valid_for
    }
}

/// Create one participation and install its shared facts atomically.
///
/// The initial lease is not a parameter of this type beyond its duration: its
/// sequence is always zero, so an establish cannot carry any other.
#[derive(Clone, Debug)]
pub struct EstablishParticipation {
    identity: OperationIdentity,
    envelope: OperationEnvelope,
    participation: ParticipationRef,
    admission_ticket_id: AdmissionTicketId,
    catalog_binding: Arc<dyn CodecOwnedContent>,
    requires_task_catalogs: bool,
    initial_runtime_filter: Arc<dyn CodecOwnedContent>,
    query_options: Arc<dyn CodecOwnedContent>,
    initial_credential: CredentialUpdate,
    initial_lease_valid_for: LeaseValidFor,
    query_deadline: Option<std::time::Instant>,
}

/// Owned transport fields before the application attaches source custody.
/// Moving these fields performs no opaque getter, clone or destructor. The
/// carrier itself grants no admission, execution or retirement authority.
/// Consumers must supervise each external field independently during disposal.
pub struct EstablishParticipationParts {
    pub identity: OperationIdentity,
    pub envelope: OperationEnvelope,
    pub participation: ParticipationRef,
    pub admission_ticket_id: AdmissionTicketId,
    pub catalog_binding: Arc<dyn CodecOwnedContent>,
    pub requires_task_catalogs: bool,
    pub initial_runtime_filter: Arc<dyn CodecOwnedContent>,
    pub query_options: Arc<dyn CodecOwnedContent>,
    pub initial_credential: CredentialUpdate,
    pub initial_lease_valid_for: LeaseValidFor,
    pub query_deadline: Option<std::time::Instant>,
}

impl EstablishParticipation {
    pub fn into_owned_parts(self) -> EstablishParticipationParts {
        let Self {
            identity,
            envelope,
            participation,
            admission_ticket_id,
            catalog_binding,
            requires_task_catalogs,
            initial_runtime_filter,
            query_options,
            initial_credential,
            initial_lease_valid_for,
            query_deadline,
        } = self;
        EstablishParticipationParts {
            identity,
            envelope,
            participation,
            admission_ticket_id,
            catalog_binding,
            requires_task_catalogs,
            initial_runtime_filter,
            query_options,
            initial_credential,
            initial_lease_valid_for,
            query_deadline,
        }
    }
    pub fn new(
        operation_id: TaskOperationId,
        participation: ParticipationRef,
        admission_ticket_id: AdmissionTicketId,
        catalog_binding: Arc<dyn CodecOwnedContent>,
        initial_runtime_filter: Arc<dyn CodecOwnedContent>,
        query_options: Arc<dyn CodecOwnedContent>,
        initial_credential: CredentialUpdate,
        initial_lease_valid_for: LeaseValidFor,
        identity: OperationIdentity,
    ) -> Self {
        Self {
            identity,
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::UpdateParticipation,
            ),
            participation,
            admission_ticket_id,
            catalog_binding,
            requires_task_catalogs: false,
            initial_runtime_filter,
            query_options,
            initial_credential,
            initial_lease_valid_for,
            query_deadline: None,
        }
    }

    pub fn with_required_task_catalogs(mut self, required: bool) -> Self {
        self.requires_task_catalogs = required;
        self
    }

    pub fn with_query_deadline(mut self, deadline: Option<std::time::Instant>) -> Self {
        self.query_deadline = deadline;
        self
    }

    pub const fn query_deadline(&self) -> Option<std::time::Instant> {
        self.query_deadline
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(&self) -> ParticipationRef {
        self.participation
    }

    pub const fn admission_ticket_id(&self) -> AdmissionTicketId {
        self.admission_ticket_id
    }

    pub fn identity(&self) -> &OperationIdentity {
        &self.identity
    }

    pub fn catalog_binding(&self) -> &Arc<dyn CodecOwnedContent> {
        &self.catalog_binding
    }

    pub fn initial_runtime_filter(&self) -> &Arc<dyn CodecOwnedContent> {
        &self.initial_runtime_filter
    }

    /// The immutable execution options shared by every task in this participation.
    pub fn query_options(&self) -> &Arc<dyn CodecOwnedContent> {
        &self.query_options
    }

    pub const fn initial_credential(&self) -> &CredentialUpdate {
        &self.initial_credential
    }

    /// Always zero. The type makes any other initial sequence unconstructible.
    pub const fn initial_lease_sequence(&self) -> LeaseSequence {
        LeaseSequence::INITIAL
    }

    pub const fn initial_lease_valid_for(&self) -> LeaseValidFor {
        self.initial_lease_valid_for
    }

    /// The typed, secret-free facts that decide whether two Establish
    /// requests have the same execution semantics.
    ///
    /// Routing and replay coordinates remain separate: operation, participation,
    /// and admission ticket are deliberately absent.
    /// Credential material is confidential and therefore cannot participate.
    pub fn semantic_identity(&self) -> EstablishSemanticIdentity {
        EstablishSemanticIdentity {
            identity: operation_identity_fingerprint(&self.identity),
            catalog_binding: self.catalog_binding.fingerprint(),
            requires_task_catalogs: self.requires_task_catalogs,
            initial_runtime_filter: self.initial_runtime_filter.fingerprint(),
            query_options: self.query_options.fingerprint(),
            credential_domain_id: self.initial_credential.credential_domain_id(),
            credential_epoch: self.initial_credential.epoch(),
            initial_lease_valid_for: self.initial_lease_valid_for,
        }
    }
}

/// Advance one shared domain of an existing participation.
///
/// This type cannot create a participation. A backend that receives it against a
/// genuinely absent participation fails closed rather than establishing one.
#[derive(Clone, Debug)]
pub struct AdvanceParticipationDomain {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
    domain: ParticipationDomainUpdate,
}

impl AdvanceParticipationDomain {
    /// Transfer the original shared-domain capability to its admitted owner.
    pub fn into_parts(
        self,
    ) -> (
        OperationEnvelope,
        ParticipationRef,
        ParticipationDomainUpdate,
    ) {
        (self.envelope, self.participation, self.domain)
    }
    pub fn new(
        operation_id: TaskOperationId,
        participation: ParticipationRef,
        domain: ParticipationDomainUpdate,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::UpdateParticipation,
            ),
            participation,
            domain,
        }
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(&self) -> ParticipationRef {
        self.participation
    }

    pub const fn domain(&self) -> &ParticipationDomainUpdate {
        &self.domain
    }
}

/// Renew the application lease of one participation.
#[derive(Clone, Debug)]
pub struct RenewParticipationLease {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
    sequence: LeaseSequence,
    valid_for: LeaseValidFor,
}

impl RenewParticipationLease {
    pub fn new(
        operation_id: TaskOperationId,
        participation: ParticipationRef,
        sequence: LeaseSequence,
        valid_for: LeaseValidFor,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::UpdateParticipation,
            ),
            participation,
            sequence,
            valid_for,
        }
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(&self) -> ParticipationRef {
        self.participation
    }

    pub const fn sequence(&self) -> LeaseSequence {
        self.sequence
    }

    pub const fn valid_for(&self) -> LeaseValidFor {
        self.valid_for
    }
}

/// The closed command set of `UpdateParticipation`.
#[derive(Clone, Debug)]
pub enum UpdateParticipation {
    Establish(EstablishParticipation),
    AdvanceDomain(AdvanceParticipationDomain),
    RenewLease(RenewParticipationLease),
}

impl UpdateParticipation {
    pub const fn shape(&self) -> OperationShape {
        match self {
            Self::Establish(_) => OperationShape::EstablishParticipation,
            Self::AdvanceDomain(_) => OperationShape::AdvanceParticipationDomain,
            Self::RenewLease(_) => OperationShape::RenewParticipationLease,
        }
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        match self {
            Self::Establish(request) => request.envelope(),
            Self::AdvanceDomain(request) => request.envelope(),
            Self::RenewLease(request) => request.envelope(),
        }
    }

    pub const fn participation(&self) -> ParticipationRef {
        match self {
            Self::Establish(request) => request.participation(),
            Self::AdvanceDomain(request) => request.participation(),
            Self::RenewLease(request) => request.participation(),
        }
    }

    /// Whether this command may create the participation. Only an establish may.
    pub const fn may_create(&self) -> bool {
        matches!(self, Self::Establish(_))
    }
}

/// Stand one task down normally.
#[derive(Copy, Clone, Debug)]
pub struct CancelTask {
    envelope: OperationEnvelope,
    identity: TaskIdentity,
    reason: CancelReason,
}

impl CancelTask {
    pub fn new(
        operation_id: TaskOperationId,
        identity: TaskIdentity,
        reason: CancelReason,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(operation_id, OperationKind::CancelTask),
            identity,
            reason,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn identity(self) -> TaskIdentity {
        self.identity
    }

    pub const fn reason(self) -> CancelReason {
        self.reason
    }
}

/// Force one participation and all its tasks down.
#[derive(Copy, Clone, Debug)]
pub struct AbortParticipation {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
    cause: AbortCause,
}

impl AbortParticipation {
    pub fn new(
        operation_id: TaskOperationId,
        participation: ParticipationRef,
        cause: AbortCause,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::AbortParticipation,
            ),
            participation,
            cause,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(self) -> ParticipationRef {
        self.participation
    }

    pub const fn cause(self) -> AbortCause {
        self.cause
    }
}

/// Fence future task admission without claiming that owned work has stopped.
#[derive(Copy, Clone, Debug)]
pub struct QuiesceParticipation {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
}

impl QuiesceParticipation {
    pub fn new(operation_id: TaskOperationId, participation: ParticipationRef) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::QuiesceParticipation,
            ),
            participation,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(self) -> ParticipationRef {
        self.participation
    }
}

/// An immutable admission cut and its current closing state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct QuiesceParticipationReceipt {
    participation: ParticipationRef,
    state: ParticipationState,
    fence_revision: Option<NonZeroU64>,
    accepted_count: u64,
}

impl QuiesceParticipationReceipt {
    /// Records the original accepted count before the source commits the fence.
    pub fn new_pending_fence(
        participation: ParticipationRef,
        accepted_count: u64,
        state: ParticipationState,
    ) -> Self {
        Self {
            participation,
            state,
            fence_revision: None,
            accepted_count,
        }
    }

    pub fn new_with_fence(
        participation: ParticipationRef,
        fence_revision: NonZeroU64,
        accepted_count: u64,
        state: ParticipationState,
    ) -> Self {
        Self {
            fence_revision: Some(fence_revision),
            ..Self::new_pending_fence(participation, accepted_count, state)
        }
    }

    pub const fn fence_revision(&self) -> Option<NonZeroU64> {
        self.fence_revision
    }

    pub const fn accepted_count(&self) -> u64 {
        self.accepted_count
    }

    /// Seals a count-only receipt at its first observation revision.
    pub fn with_fence_revision(mut self, revision: NonZeroU64) -> Option<Self> {
        if self
            .fence_revision
            .is_some_and(|original| original != revision)
        {
            return None;
        }
        self.fence_revision = Some(revision);
        Some(self)
    }

    pub const fn participation(&self) -> ParticipationRef {
        self.participation
    }
    pub const fn state(&self) -> ParticipationState {
        self.state
    }

    pub fn with_state(mut self, state: ParticipationState) -> Self {
        self.state = state;
        self
    }
}

/// Declare that no legal create can follow and close the shared participation.
///
/// It carries no task manifest and no digest. The backend verifies only what
/// it can observe locally, and answers `NotReady` while anything still drains.
#[derive(Copy, Clone, Debug)]
pub struct ReleaseParticipation {
    envelope: OperationEnvelope,
    participation: ParticipationRef,
}

impl ReleaseParticipation {
    pub fn new(operation_id: TaskOperationId, participation: ParticipationRef) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::ReleaseParticipation,
            ),
            participation,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn participation(self) -> ParticipationRef {
        self.participation
    }
}

/// Read one task's dynamic filter domains.
///
/// This is an observation read: it creates nothing, advances no status, and
/// renews no lease.
#[derive(Copy, Clone, Debug)]
pub struct FetchTaskDynamicFilters {
    envelope: OperationEnvelope,
    identity: TaskIdentity,
    acknowledged_version: Option<DomainVersion>,
}

impl FetchTaskDynamicFilters {
    pub fn new(
        operation_id: TaskOperationId,
        identity: TaskIdentity,
        acknowledged_version: Option<DomainVersion>,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::FetchTaskDynamicFilters,
            ),
            identity,
            acknowledged_version,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn identity(self) -> TaskIdentity {
        self.identity
    }

    pub const fn acknowledged_version(self) -> Option<DomainVersion> {
        self.acknowledged_version
    }
}

/// Read the bounded operator summary at an exact actual-stop address.
#[derive(Copy, Clone, Debug)]
pub struct GetFinalTaskInfo {
    envelope: OperationEnvelope,
    key: FinalTaskInfoKey,
}

impl GetFinalTaskInfo {
    pub fn new(operation_id: TaskOperationId, key: FinalTaskInfoKey) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::GetFinalTaskInfo,
            ),
            key,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn identity(self) -> TaskIdentity {
        self.key.identity()
    }

    pub const fn key(self) -> FinalTaskInfoKey {
        self.key
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MaxWait, MaxWaitError, OperationEnvelope, OperationKind, PlanNodeSplitReceipt,
        ResultByteLimit, ResultByteLimitError, TaskDomainReceipt,
    };
    use crate::{DomainProgression, PlanNodeId, SplitSequence, SplitWatermark, TaskDomainKind};
    use std::time::Duration;

    #[test]
    fn operation_envelope_carries_exact_identity_kind_and_wait() {
        let operation_id = crate::testkit::task_operation_id();
        let envelope =
            OperationEnvelope::with_default_wait(operation_id, OperationKind::CancelTask);
        assert_eq!(envelope.operation_id(), operation_id);
        assert_eq!(envelope.kind(), OperationKind::CancelTask);
        assert_eq!(envelope.max_wait().get(), Duration::from_secs(5));
        assert_eq!(MaxWait::new(Duration::ZERO), Err(MaxWaitError::Zero));
        assert_eq!(ResultByteLimit::new(0), Err(ResultByteLimitError));
        assert_eq!(
            ResultByteLimit::new(17)
                .expect("positive result byte limit")
                .get(),
            17
        );
    }

    #[test]
    fn split_receipt_preserves_the_exact_plan_node_watermark() {
        let node = PlanNodeId::new(4).expect("plan node");
        let watermark =
            SplitWatermark::empty().apply_batch(SplitSequence::new(9).expect("sequence"), true);
        let receipt = PlanNodeSplitReceipt::new(node, watermark).with_queued_splits(3);
        let domain = TaskDomainReceipt::SplitAssignment {
            nodes: vec![receipt],
            progression: DomainProgression::Apply,
        };
        assert_eq!(domain.kind(), TaskDomainKind::SplitAssignment);
        assert_eq!(domain.progression(), DomainProgression::Apply);
    }
}

#[cfg(test)]
mod request_tests {
    use super::{
        AbortParticipation, AcquireParticipationAdmissionTicket, AdvanceParticipationDomain,
        CancelTask, CreateTask, CredentialUpdate, EstablishParticipation, FetchTaskDynamicFilters,
        GetFinalTaskInfo, OperationKind, ParticipationAdmissionTicketReceipt,
        ParticipationDomainUpdate, ReleaseParticipation, RenewParticipationLease, RequestError,
        SplitAssignmentIntent, TaskDomainUpdate, UpdateParticipation, UpdateTask,
    };
    use crate::task_execution::descriptor::{ExchangeTopology, TaskDescriptor};
    use crate::task_execution::domain::{
        CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
        CredentialEpoch, DomainVersion, EdgeOpenVersion, ExchangeEdgeId, PlanNodeId, SplitOffer,
        SplitSequence, TaskDomainKind,
    };
    use crate::task_execution::identity::{
        AdmissionEpochCapability, AdmissionTicketId, IdentityField, IdentityMismatch,
        ParticipationRef, TaskIdentity,
    };
    use crate::task_execution::lease::{LeaseSequence, LeaseValidFor};
    use crate::task_execution::status::{AbortCause, CancelReason};
    use crate::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
    use novarocks_cluster_types::UniqueId;
    use novarocks_cluster_types::WorkerProcessId;
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Debug)]
    struct FakeContent(u8);

    impl CodecOwnedContent for FakeContent {
        fn fingerprint(&self) -> ContentFingerprint {
            ContentFingerprint::from_bytes([self.0; 16])
        }

        fn encoded_len(&self) -> usize {
            64
        }
    }

    /// A stand-in secret. The sentinel must never appear in any rendering.
    struct FakeSecret(&'static str);

    const SECRET_SENTINEL: &str = "NOVAROCKS_SECRET_SENTINEL";

    impl ConfidentialContent for FakeSecret {
        fn encoded_len(&self) -> usize {
            self.0.len()
        }

        fn matches(&self, other: &dyn ConfidentialContent) -> bool {
            self.encoded_len() == other.encoded_len()
        }
    }

    fn content() -> Arc<dyn CodecOwnedContent> {
        content_with(5)
    }

    fn content_with(fingerprint: u8) -> Arc<dyn CodecOwnedContent> {
        Arc::new(FakeContent(fingerprint))
    }

    fn execution() -> QueryExecutionId {
        QueryExecutionId::new(QueryId::new(7, 9), AttemptId::new(1).expect("nonzero"))
            .expect("nonzero query")
    }

    fn task(id: u32, backend: WorkerProcessId) -> TaskIdentity {
        TaskIdentity::new(
            execution(),
            StageId::new(1).expect("nonzero stage"),
            TaskId::new(id).expect("nonzero task"),
            backend,
        )
    }

    fn descriptor(identity: TaskIdentity) -> TaskDescriptor {
        TaskDescriptor::try_new(
            identity,
            UniqueId::new(1, 2),
            NonZeroUsize::new(1).expect("nonzero"),
            Vec::new(),
            ExchangeTopology::default(),
        )
        .expect("legal descriptor")
    }

    fn credential() -> CredentialUpdate {
        CredentialUpdate::new(
            CredentialDomainId::new(1),
            CredentialEpoch::FIRST,
            Arc::new(FakeSecret(SECRET_SENTINEL)),
        )
    }

    fn valid_for() -> LeaseValidFor {
        LeaseValidFor::new(Duration::from_secs(30)).expect("representable")
    }

    #[test]
    fn a_create_request_takes_its_identity_from_its_required_descriptor() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let identity = task(1, backend);
        let participation = ParticipationRef::new(execution(), coordinator, backend);

        let request = CreateTask::try_new(
            crate::testkit::task_operation_id(),
            participation,
            descriptor(identity),
            Vec::new(),
        )
        .expect("matching participation");
        assert_eq!(request.identity(), identity);
        assert_eq!(request.participation(), participation);
        assert_eq!(request.envelope().kind(), OperationKind::CreateTask);
        assert_eq!(request.envelope().max_wait().get(), Duration::from_secs(15));
        assert!(request.initial_domains().is_empty());
    }

    #[test]
    fn a_create_request_rejects_a_participation_for_another_backend() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let identity = task(1, backend);
        let wrong = ParticipationRef::new(
            execution(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        assert_eq!(
            CreateTask::try_new(
                crate::testkit::task_operation_id(),
                wrong,
                descriptor(identity),
                Vec::new()
            )
            .expect_err("mismatched backend must fail closed"),
            RequestError::ParticipationMismatch(IdentityMismatch::new(
                IdentityField::BackendProcess
            ))
        );
    }

    #[test]
    fn an_update_must_carry_at_least_one_domain_change() {
        let identity = task(1, novarocks_cluster_types::testkit::worker_process_id());
        assert_eq!(
            UpdateTask::try_new(crate::testkit::task_operation_id(), identity, Vec::new())
                .expect_err("an empty update is meaningless"),
            RequestError::EmptyUpdate
        );
        assert_eq!(
            UpdateTask::try_new(
                crate::testkit::task_operation_id(),
                identity,
                vec![TaskDomainUpdate::OpenExchangeEdges {
                    version: EdgeOpenVersion::FIRST,
                    edges: Vec::new(),
                }]
            )
            .expect_err("an edge-open must name an edge"),
            RequestError::EmptyEdgeSet
        );

        let request = UpdateTask::try_new(
            crate::testkit::task_operation_id(),
            identity,
            vec![TaskDomainUpdate::OpenExchangeEdges {
                version: EdgeOpenVersion::FIRST,
                edges: vec![ExchangeEdgeId::new(1).expect("nonzero")],
            }],
        )
        .expect("legal update");
        assert_eq!(request.identity(), identity);
        assert_eq!(request.envelope().kind(), OperationKind::UpdateTask);
        assert_eq!(request.envelope().max_wait().get(), Duration::from_secs(5));
        assert_eq!(
            request.domains()[0].kind(),
            TaskDomainKind::OpenExchangeEdges
        );
    }

    #[test]
    fn a_split_intent_carries_neutral_tokens_and_a_codec_owned_payload() {
        let node = PlanNodeId::new(4).expect("nonnegative");
        let first = SplitSequence::new(1).expect("nonzero");
        let last = SplitSequence::new(3).expect("nonzero");
        assert!(
            SplitOffer::batch(last, first, false).is_none(),
            "a descending batch is not a batch"
        );
        let offer = SplitOffer::batch(first, last, true).expect("legal batch");
        let intent = SplitAssignmentIntent::new(node, offer, content());
        assert_eq!(intent.node(), node);
        assert_eq!(intent.offer().range(), Some((first, last)));
        assert!(intent.no_more_splits());

        // A standalone terminal marker names no range at all, so nothing about
        // it can be read as a claim to have delivered sequence 1.
        let seal = SplitAssignmentIntent::new(node, SplitOffer::Seal, content());
        assert_eq!(seal.offer().range(), None);
        assert!(seal.no_more_splits());
        assert_eq!(intent.payload().encoded_len(), 64);
        assert_eq!(
            TaskDomainUpdate::SplitAssignment(intent).kind(),
            TaskDomainKind::SplitAssignment
        );
    }

    #[test]
    fn only_establish_may_create_a_participation() {
        let participation = ParticipationRef::new(
            execution(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let establish = UpdateParticipation::Establish(EstablishParticipation::new(
            crate::testkit::task_operation_id(),
            participation,
            AdmissionTicketId::try_from_bytes([0x51; 16]).expect("nonzero ticket"),
            content(),
            content(),
            content(),
            credential(),
            valid_for(),
            crate::OperationIdentity::Background,
        ));
        let advance = UpdateParticipation::AdvanceDomain(AdvanceParticipationDomain::new(
            crate::testkit::task_operation_id(),
            participation,
            ParticipationDomainUpdate::SharedDynamicFilter {
                version: DomainVersion::FIRST,
                payload: content(),
            },
        ));
        let renew = UpdateParticipation::RenewLease(RenewParticipationLease::new(
            crate::testkit::task_operation_id(),
            participation,
            LeaseSequence::new(1),
            valid_for(),
        ));

        assert!(establish.may_create());
        assert!(!advance.may_create());
        assert!(!renew.may_create());
        for request in [&establish, &advance, &renew] {
            assert_eq!(request.participation(), participation);
            assert_eq!(
                request.envelope().kind(),
                OperationKind::UpdateParticipation
            );
        }
    }

    #[test]
    fn an_establish_can_only_ever_carry_lease_sequence_zero() {
        let participation = ParticipationRef::new(
            execution(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let establish = EstablishParticipation::new(
            crate::testkit::task_operation_id(),
            participation,
            AdmissionTicketId::try_from_bytes([0x52; 16]).expect("nonzero ticket"),
            content(),
            content(),
            content(),
            credential(),
            valid_for(),
            crate::OperationIdentity::Background,
        );
        assert_eq!(establish.initial_lease_sequence(), LeaseSequence::INITIAL);
        assert!(establish.initial_lease_sequence().is_initial());
        assert_eq!(establish.initial_lease_valid_for(), valid_for());
        assert_eq!(
            establish.initial_credential().epoch(),
            CredentialEpoch::FIRST
        );
    }

    #[test]
    fn establish_semantic_identity_tracks_each_public_semantic_fact() {
        let participation = ParticipationRef::new(
            execution(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let operation = crate::testkit::task_operation_id();
        let ticket = AdmissionTicketId::try_from_bytes([0x61; 16]).expect("nonzero ticket");
        let establish = |catalog,
                         runtime_filter,
                         query_options,
                         credential_domain_id,
                         credential_epoch,
                         secret,
                         lease_seconds| {
            EstablishParticipation::new(
                operation,
                participation,
                ticket,
                content_with(catalog),
                content_with(runtime_filter),
                content_with(query_options),
                CredentialUpdate::new(
                    credential_domain_id,
                    credential_epoch,
                    Arc::new(FakeSecret(secret)),
                ),
                LeaseValidFor::new(Duration::from_secs(lease_seconds))
                    .expect("a legal lease duration"),
                crate::OperationIdentity::Background,
            )
        };
        let baseline = establish(
            1,
            2,
            3,
            CredentialDomainId::new(4),
            CredentialEpoch::FIRST,
            "a",
            30,
        )
        .semantic_identity();

        assert_ne!(
            baseline,
            establish(
                9,
                2,
                3,
                CredentialDomainId::new(4),
                CredentialEpoch::FIRST,
                "a",
                30,
            )
            .semantic_identity()
        );
        assert_ne!(
            baseline,
            establish(
                1,
                9,
                3,
                CredentialDomainId::new(4),
                CredentialEpoch::FIRST,
                "a",
                30,
            )
            .semantic_identity()
        );
        assert_ne!(
            baseline,
            establish(
                1,
                2,
                9,
                CredentialDomainId::new(4),
                CredentialEpoch::FIRST,
                "a",
                30,
            )
            .semantic_identity()
        );
        assert_ne!(
            baseline,
            establish(
                1,
                2,
                3,
                CredentialDomainId::new(9),
                CredentialEpoch::FIRST,
                "a",
                30,
            )
            .semantic_identity()
        );
        assert_ne!(
            baseline,
            establish(
                1,
                2,
                3,
                CredentialDomainId::new(4),
                CredentialEpoch::new(2).expect("nonzero"),
                "a",
                30,
            )
            .semantic_identity()
        );
        assert_ne!(
            baseline,
            establish(
                1,
                2,
                3,
                CredentialDomainId::new(4),
                CredentialEpoch::FIRST,
                "a",
                31,
            )
            .semantic_identity()
        );

        let same_facts_different_secret = establish(
            1,
            2,
            3,
            CredentialDomainId::new(4),
            CredentialEpoch::FIRST,
            SECRET_SENTINEL,
            30,
        );
        assert_eq!(baseline, same_facts_different_secret.semantic_identity());

        let different_routing_identity = EstablishParticipation::new(
            crate::testkit::task_operation_id(),
            ParticipationRef::new(
                QueryExecutionId::new(
                    QueryId::new(8, 10),
                    AttemptId::new(2).expect("nonzero attempt"),
                )
                .expect("nonzero query"),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            ),
            AdmissionTicketId::try_from_bytes([0x62; 16]).expect("nonzero ticket"),
            content_with(1),
            content_with(2),
            content_with(3),
            CredentialUpdate::new(
                CredentialDomainId::new(4),
                CredentialEpoch::FIRST,
                Arc::new(FakeSecret("different secret")),
            ),
            LeaseValidFor::new(Duration::from_secs(30)).expect("a legal lease duration"),
            crate::OperationIdentity::Background,
        );
        assert_eq!(baseline, different_routing_identity.semantic_identity());

        assert_eq!(
            baseline.catalog_binding(),
            ContentFingerprint::from_bytes([1; 16])
        );
        assert_eq!(
            baseline.initial_runtime_filter(),
            ContentFingerprint::from_bytes([2; 16])
        );
        assert_eq!(
            baseline.query_options(),
            ContentFingerprint::from_bytes([3; 16])
        );
        assert_eq!(baseline.credential_domain_id(), CredentialDomainId::new(4));
        assert_eq!(baseline.credential_epoch(), CredentialEpoch::FIRST);
        assert_eq!(
            baseline.initial_lease_valid_for().get(),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn admission_ticket_request_and_receipt_bind_exact_participation_and_validity() {
        let participation = ParticipationRef::new(
            execution(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        );
        let valid_for = valid_for();
        let request = AcquireParticipationAdmissionTicket::new(
            crate::testkit::task_operation_id(),
            participation,
            valid_for,
            AdmissionEpochCapability::try_from_bytes([0x51; 16]).expect("nonzero epoch"),
        );
        assert_eq!(
            request.envelope().kind(),
            OperationKind::AcquireParticipationAdmissionTicket
        );
        assert_eq!(request.participation(), participation);
        assert_eq!(request.valid_for(), valid_for);

        let ticket_id = AdmissionTicketId::try_from_bytes([0x53; 16]).expect("nonzero ticket");
        let receipt = ParticipationAdmissionTicketReceipt::new(ticket_id, participation, valid_for);
        assert_eq!(receipt.ticket_id(), ticket_id);
        assert_eq!(receipt.participation(), participation);
        assert_eq!(receipt.valid_for(), valid_for);
    }

    #[test]
    fn credential_material_never_appears_in_any_rendering() {
        let update = credential();
        let rendered = format!("{update:?}");
        assert!(
            !rendered.contains(SECRET_SENTINEL),
            "credential material leaked into Debug: {rendered}"
        );
        assert!(rendered.contains("<redacted>"), "{rendered}");
        assert!(rendered.contains("epoch"), "{rendered}");

        let domain = ParticipationDomainUpdate::Credential(credential());
        let rendered = format!("{domain:?}");
        assert!(!rendered.contains(SECRET_SENTINEL), "{rendered}");

        // Same-epoch equality is answered by the owner of the live material,
        // never by a digest of it.
        assert!(update.matches_installed(&FakeSecret(SECRET_SENTINEL)));
        assert!(!update.matches_installed(&FakeSecret("shorter")));
    }

    #[test]
    fn the_remaining_requests_carry_their_own_kind_and_deadline() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let identity = task(1, backend);
        let participation = ParticipationRef::new(
            execution(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            backend,
        );

        let cancel = CancelTask::new(
            crate::testkit::task_operation_id(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        );
        assert_eq!(cancel.envelope().kind(), OperationKind::CancelTask);
        assert_eq!(cancel.reason(), CancelReason::UpstreamNoLongerNeeded);

        let abort = AbortParticipation::new(
            crate::testkit::task_operation_id(),
            participation,
            AbortCause::LeaseExpired,
        );
        assert_eq!(abort.envelope().kind(), OperationKind::AbortParticipation);
        assert_eq!(abort.cause(), AbortCause::LeaseExpired);

        let release = ReleaseParticipation::new(crate::testkit::task_operation_id(), participation);
        assert_eq!(
            release.envelope().kind(),
            OperationKind::ReleaseParticipation
        );
        assert_eq!(release.participation(), participation);

        let fetch = FetchTaskDynamicFilters::new(
            crate::testkit::task_operation_id(),
            identity,
            Some(DomainVersion::FIRST),
        );
        assert_eq!(
            fetch.envelope().kind(),
            OperationKind::FetchTaskDynamicFilters
        );
        assert_eq!(fetch.acknowledged_version(), Some(DomainVersion::FIRST));
        assert_eq!(
            FetchTaskDynamicFilters::new(crate::testkit::task_operation_id(), identity, None)
                .acknowledged_version(),
            None
        );

        let key = crate::FinalTaskInfoKey::new(identity, crate::TaskConvergenceVersion::FIRST);
        let info = GetFinalTaskInfo::new(crate::testkit::task_operation_id(), key);
        assert_eq!(info.envelope().kind(), OperationKind::GetFinalTaskInfo);
        assert_eq!(info.identity(), identity);
        assert_eq!(info.key(), key);

        for wait in [
            cancel.envelope().max_wait(),
            abort.envelope().max_wait(),
            release.envelope().max_wait(),
            fetch.envelope().max_wait(),
            info.envelope().max_wait(),
        ] {
            assert_eq!(wait.get(), Duration::from_secs(5));
        }
    }

    #[test]
    fn every_request_carries_a_distinct_operation_id() {
        let backend = novarocks_cluster_types::testkit::worker_process_id();
        let identity = task(1, backend);
        let first = CancelTask::new(
            crate::testkit::task_operation_id(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        );
        let second = CancelTask::new(
            crate::testkit::task_operation_id(),
            identity,
            CancelReason::UpstreamNoLongerNeeded,
        );
        assert_ne!(
            first.envelope().operation_id(),
            second.envelope().operation_id()
        );
    }
}

/// A producer's bounded neutral failure. It proves no Task acceptance or exit.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct OperationDomainFailure {
    fact: crate::failure::FailureFact,
    detail: crate::status::SafeDetail,
}
impl OperationDomainFailure {
    pub const fn new(fact: crate::failure::FailureFact, detail: crate::status::SafeDetail) -> Self {
        Self { fact, detail }
    }
    pub const fn fact(&self) -> crate::failure::FailureFact {
        self.fact
    }
    pub const fn detail(&self) -> &crate::status::SafeDetail {
        &self.detail
    }
}
impl crate::failure::FailureProjection for OperationDomainFailure {
    fn failure_fact(&self) -> crate::failure::FailureFact {
        self.fact
    }
}
/// The operation verdict remains separate from the originating failure's facts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DomainFailureOutcome {
    InvalidStateOrRequest,
    ResourceExhausted,
    DomainConflict,
}
impl DomainFailureOutcome {
    pub const fn outcome(self) -> OperationOutcome {
        match self {
            Self::InvalidStateOrRequest => OperationOutcome::InvalidStateOrRequest,
            Self::ResourceExhausted => OperationOutcome::ResourceExhausted,
            Self::DomainConflict => OperationOutcome::DomainConflict,
        }
    }
}
/// One mandatory result branch. Normal protocol/deferred verdicts invent no failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum OperationResult<T> {
    Verdict {
        outcome: OperationOutcome,
        detail: Option<crate::status::SafeDetail>,
        acknowledgement: Option<T>,
    },
    DomainFailure {
        outcome: DomainFailureOutcome,
        failure: OperationDomainFailure,
    },
}
impl<T> OperationResult<T> {
    pub const fn outcome(&self) -> OperationOutcome {
        match self {
            Self::Verdict { outcome, .. } => *outcome,
            Self::DomainFailure { outcome, .. } => outcome.outcome(),
        }
    }
    pub const fn detail(&self) -> Option<&crate::status::SafeDetail> {
        match self {
            Self::Verdict { detail, .. } => detail.as_ref(),
            Self::DomainFailure { failure, .. } => Some(failure.detail()),
        }
    }
    pub const fn acknowledgement(&self) -> Option<&T> {
        match self {
            Self::Verdict {
                acknowledgement, ..
            } => acknowledgement.as_ref(),
            Self::DomainFailure { .. } => None,
        }
    }
    pub fn map_ack<U>(self, map: impl FnOnce(T) -> U) -> OperationResult<U> {
        match self {
            Self::Verdict {
                outcome,
                detail,
                acknowledgement,
            } => OperationResult::Verdict {
                outcome,
                detail,
                acknowledgement: acknowledgement.map(map),
            },
            Self::DomainFailure { outcome, failure } => {
                OperationResult::DomainFailure { outcome, failure }
            }
        }
    }
}

#[cfg(test)]
mod request_failure_projection_tests {
    use super::*;
    use crate::failure::{FailureClass, FailureProjection, domain};
    use crate::identity::IdentityField;
    #[test]
    fn request_shapes_keep_distinct_owner_reasons_without_task_acceptance() {
        for (error, code) in [
            (
                RequestError::ParticipationMismatch(IdentityMismatch::new(
                    IdentityField::BackendProcess,
                )),
                1032,
            ),
            (RequestError::EmptyUpdate, 1033),
            (RequestError::EmptyEdgeSet, 1034),
        ] {
            let fact = error.failure_fact();
            assert_eq!(fact.class(), FailureClass::Invariant);
            assert_eq!(fact.reason().domain(), domain::PROTOCOL.get());
            assert_eq!(fact.reason().code(), code);
            assert_eq!(fact.resource(), None);
        }
    }
}
