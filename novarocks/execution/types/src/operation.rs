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
//! The Root result has its own data plane. Each operation carries an identity and deadline, and
//! every one produces its own receipt, so batching several onto one wire
//! request never gives them shared atomicity, a shared revision, or a shared
//! success.
//!
//! Endpoint retry, dispatch, admission, and resource policy belongs to the
//! query application, Worker, or RPC adapter rather than this contract.

pub use novarocks_connector_types::OperationIdentity;
use std::fmt;
use std::time::Duration;

use std::sync::Arc;

use crate::task_execution::descriptor::TaskDescriptor;
use crate::task_execution::domain::{
    CodecOwnedContent, ConfidentialContent, ContentFingerprint, CredentialDomainId,
    CredentialEpoch, DomainProgression, DomainVersion, EdgeOpenVersion, ExchangeEdgeId, PlanNodeId,
    SplitOffer, SplitWatermark, TaskDomainKind,
};
use crate::task_execution::identity::{
    IdentityMismatch, NodeExecutionRef, TaskIdentity, TaskOperationId,
};
use crate::task_execution::status::{AbortCause, CancelReason, TaskStatus};
use crate::task_execution::task_stop::FinalTaskInfoKey;
use crate::task_execution::transition::NodeExecutionState;

/// The operations that make up the task control and observation surface.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum OperationKind {
    CreationHeader,
    CreateTask,
    UpdateTask,
    UpdateNodeExecution,
    CancelTask,
    AbortNodeExecution,
    ReleaseNodeExecution,
    FetchTaskDynamicFilters,
    GetFinalTaskInfo,
    GetFinalNodeExecutionInfo,
}

impl OperationKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::CreationHeader => "CreationHeader",
            Self::CreateTask => "CreateTask",
            Self::UpdateTask => "UpdateTask",
            Self::UpdateNodeExecution => "UpdateNodeExecution",
            Self::CancelTask => "CancelTask",
            Self::AbortNodeExecution => "AbortNodeExecution",
            Self::ReleaseNodeExecution => "ReleaseNodeExecution",
            Self::FetchTaskDynamicFilters => "FetchTaskDynamicFilters",
            Self::GetFinalTaskInfo => "GetFinalTaskInfo",
            Self::GetFinalNodeExecutionInfo => "GetFinalNodeExecutionInfo",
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
    /// Creation headers and Tasks share the heavy call budget.
    pub const DEFAULT_CREATE: Duration = Duration::from_secs(15);

    /// What a coordinator requests for an update, a read, a cancel, an abort, or
    /// a release.
    pub const DEFAULT_UPDATE: Duration = Duration::from_secs(5);

    /// The upper bound of TaskOperationEnvelope.max_wait_millis.
    pub const MAX_REPRESENTABLE: Duration = Duration::from_secs(300);

    pub fn new(value: Duration) -> Result<Self, MaxWaitError> {
        if value.as_millis() == 0 {
            return Err(MaxWaitError::Zero);
        }
        if value > Self::MAX_REPRESENTABLE {
            return Err(MaxWaitError::Overflow);
        }
        Ok(Self(Duration::from_millis(value.as_millis() as u64)))
    }

    /// The default wait for one operation kind.
    pub fn default_for(kind: OperationKind) -> Self {
        OperationWaitCaps::DEFAULT.for_kind(kind)
    }

    pub const fn get(self) -> Duration {
        self.0
    }
}

/// Role-local call caps. The coordinator limits every send by the remaining
/// operation budget. The worker applies its own caps on the receiving clock.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct OperationWaitCaps {
    create: MaxWait,
    update: MaxWait,
}
impl OperationWaitCaps {
    pub const DEFAULT: Self = Self {
        create: MaxWait(MaxWait::DEFAULT_CREATE),
        update: MaxWait(MaxWait::DEFAULT_UPDATE),
    };

    pub fn new(create: Duration, update: Duration) -> Option<Self> {
        Some(Self {
            create: MaxWait::new(create).ok()?,
            update: MaxWait::new(update).ok()?,
        })
    }

    pub const fn for_kind(self, kind: OperationKind) -> MaxWait {
        match kind {
            OperationKind::CreationHeader | OperationKind::CreateTask => self.create,
            _ => self.update,
        }
    }

    pub fn clamp(self, kind: OperationKind, requested: MaxWait) -> Duration {
        self.for_kind(kind).min(requested).get()
    }

    /// Round down to the wire precision. A sub-millisecond remainder is spent.
    pub fn remaining(self, kind: OperationKind, remaining: Duration) -> Option<MaxWait> {
        MaxWait::new(remaining.min(self.for_kind(kind).get())).ok()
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
    /// The operation requires a previously admitted node execution.
    NodeExecutionNotEstablished,
    /// The creation header conflicts with the original shared facts.
    NodeExecutionConflict,
    /// A domain token was replayed with different content, skipped a value, or
    /// arrived after a seal.
    DomainConflict,
    /// A late operation reached a retained terminal node execution without
    /// conflicting.
    NodeExecutionTerminalReceipt,
    /// Malformed, out of bounds, or an illegal state transition.
    InvalidStateOrRequest,
    /// A terminal task received a new update it never applied.
    TerminalRejected,
    /// The retained record is gone.
    Gone,
    /// A per-node-execution or per-backend capacity bound was reached. This fails
    /// closed rather than degrading: there is no older path to fall back to.
    ResourceExhausted,
    /// The original creation is being installed. No new work was accepted.
    NotReady,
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

/// The receipt of one node execution domain.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionDomainReceipt {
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

impl NodeExecutionDomainReceipt {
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

/// The acknowledgement of a node execution operation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeExecutionReceipt {
    node_execution: NodeExecutionRef,
    state: NodeExecutionState,
    domains: Vec<NodeExecutionDomainReceipt>,
}

impl NodeExecutionReceipt {
    pub const fn new(node_execution: NodeExecutionRef, state: NodeExecutionState) -> Self {
        Self {
            node_execution,
            state,
            domains: Vec::new(),
        }
    }

    pub fn with_domains(mut self, domains: Vec<NodeExecutionDomainReceipt>) -> Self {
        self.domains = domains;
        self
    }

    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn state(&self) -> NodeExecutionState {
        self.state
    }

    pub fn domains(&self) -> &[NodeExecutionDomainReceipt] {
        &self.domains
    }
}

/// How a release request was answered.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum ReleaseOutcome {
    /// Admission closed and the Worker took responsibility for cleanup.
    Released,
    /// The node execution was already terminal. The receipt reports the original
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

/// A credential rotation of one node execution.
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

/// A closed node execution domain change.
#[derive(Clone, Debug)]
pub enum NodeExecutionDomainUpdate {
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
    /// A create request's node execution reference does not address the same query
    /// and backend process as its descriptor.
    NodeExecutionMismatch(IdentityMismatch),
    /// An update carrying no domain change at all.
    EmptyUpdate,
    /// An edge-open naming no edge.
    EmptyEdgeSet,
}

impl fmt::Display for RequestError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NodeExecutionMismatch(mismatch) => write!(formatter, "create request {mismatch}"),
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
            Self::NodeExecutionMismatch(_) => 1032,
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
    node_execution: NodeExecutionRef,
    descriptor: TaskDescriptor,
    initial_domains: Vec<TaskDomainUpdate>,
}

impl CreateTask {
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

    pub fn try_new(
        operation_id: TaskOperationId,
        node_execution: NodeExecutionRef,
        descriptor: TaskDescriptor,
        initial_domains: Vec<TaskDomainUpdate>,
    ) -> Result<Self, RequestError> {
        descriptor
            .identity()
            .verify_node_execution(node_execution)
            .map_err(RequestError::NodeExecutionMismatch)?;
        Ok(Self {
            envelope: OperationEnvelope::with_default_wait(operation_id, OperationKind::CreateTask),
            node_execution,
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

    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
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
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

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
/// creation header. Credential material and routing identities are excluded.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct CreationHeaderIdentity {
    identity: ContentFingerprint,
    catalog_binding: ContentFingerprint,
    requires_task_catalogs: bool,
    initial_runtime_filter: ContentFingerprint,
    query_options: ContentFingerprint,
    credential_domain_id: CredentialDomainId,
    credential_epoch: CredentialEpoch,
}

impl CreationHeaderIdentity {
    /// Project already-frozen, secret-free content facts. This passive value
    /// grants no admission, credential access, transport or publication right.
    pub const fn from_facts(
        catalog_binding: ContentFingerprint,
        initial_runtime_filter: ContentFingerprint,
        query_options: ContentFingerprint,
        credential_domain_id: CredentialDomainId,
        credential_epoch: CredentialEpoch,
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
}

/// Create one node execution and install its shared facts atomically.
#[derive(Clone, Debug)]
pub struct NodeExecutionCreationHeader {
    identity: OperationIdentity,
    envelope: OperationEnvelope,
    node_execution: NodeExecutionRef,
    catalog_binding: Arc<dyn CodecOwnedContent>,
    requires_task_catalogs: bool,
    initial_runtime_filter: Arc<dyn CodecOwnedContent>,
    query_options: Arc<dyn CodecOwnedContent>,
    initial_credential: CredentialUpdate,
    query_deadline: Option<std::time::Instant>,
}

/// Owned transport fields before the application attaches source custody.
/// Moving these fields performs no opaque getter, clone or destructor. The
/// carrier itself grants no admission, execution or retirement authority.
/// Consumers must supervise each external field independently during disposal.
pub struct NodeExecutionCreationHeaderParts {
    pub identity: OperationIdentity,
    pub envelope: OperationEnvelope,
    pub node_execution: NodeExecutionRef,
    pub catalog_binding: Arc<dyn CodecOwnedContent>,
    pub requires_task_catalogs: bool,
    pub initial_runtime_filter: Arc<dyn CodecOwnedContent>,
    pub query_options: Arc<dyn CodecOwnedContent>,
    pub initial_credential: CredentialUpdate,
    pub query_deadline: Option<std::time::Instant>,
}

impl NodeExecutionCreationHeader {
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

    pub fn into_owned_parts(self) -> NodeExecutionCreationHeaderParts {
        let Self {
            identity,
            envelope,
            node_execution,
            catalog_binding,
            requires_task_catalogs,
            initial_runtime_filter,
            query_options,
            initial_credential,
            query_deadline,
        } = self;
        NodeExecutionCreationHeaderParts {
            identity,
            envelope,
            node_execution,
            catalog_binding,
            requires_task_catalogs,
            initial_runtime_filter,
            query_options,
            initial_credential,
            query_deadline,
        }
    }
    pub fn new(
        operation_id: TaskOperationId,
        node_execution: NodeExecutionRef,
        catalog_binding: Arc<dyn CodecOwnedContent>,
        initial_runtime_filter: Arc<dyn CodecOwnedContent>,
        query_options: Arc<dyn CodecOwnedContent>,
        initial_credential: CredentialUpdate,
        identity: OperationIdentity,
    ) -> Self {
        Self {
            identity,
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::CreationHeader,
            ),
            node_execution,
            catalog_binding,
            requires_task_catalogs: false,
            initial_runtime_filter,
            query_options,
            initial_credential,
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

    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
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

    /// The immutable execution options shared by every task in this node execution.
    pub fn query_options(&self) -> &Arc<dyn CodecOwnedContent> {
        &self.query_options
    }

    pub const fn initial_credential(&self) -> &CredentialUpdate {
        &self.initial_credential
    }

    /// Shared content identity excludes secrets, timing and routing.
    pub fn semantic_identity(&self) -> CreationHeaderIdentity {
        CreationHeaderIdentity {
            identity: operation_identity_fingerprint(&self.identity),
            catalog_binding: self.catalog_binding.fingerprint(),
            requires_task_catalogs: self.requires_task_catalogs,
            initial_runtime_filter: self.initial_runtime_filter.fingerprint(),
            query_options: self.query_options.fingerprint(),
            credential_domain_id: self.initial_credential.credential_domain_id(),
            credential_epoch: self.initial_credential.epoch(),
        }
    }
}

/// Advance one shared domain of an existing node execution.
///
/// This type cannot create a node execution. A backend that receives it against a
/// genuinely absent node execution fails closed rather than establishing one.
#[derive(Clone, Debug)]
pub struct AdvanceNodeExecutionDomain {
    envelope: OperationEnvelope,
    node_execution: NodeExecutionRef,
    domain: NodeExecutionDomainUpdate,
}

impl AdvanceNodeExecutionDomain {
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

    /// Transfer the original shared-domain capability to its admitted owner.
    pub fn into_parts(
        self,
    ) -> (
        OperationEnvelope,
        NodeExecutionRef,
        NodeExecutionDomainUpdate,
    ) {
        (self.envelope, self.node_execution, self.domain)
    }
    pub fn new(
        operation_id: TaskOperationId,
        node_execution: NodeExecutionRef,
        domain: NodeExecutionDomainUpdate,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::UpdateNodeExecution,
            ),
            node_execution,
            domain,
        }
    }

    pub const fn envelope(&self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn node_execution(&self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn domain(&self) -> &NodeExecutionDomainUpdate {
        &self.domain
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
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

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

/// Force one node execution and all its tasks down.
#[derive(Copy, Clone, Debug)]
pub struct AbortNodeExecution {
    envelope: OperationEnvelope,
    node_execution: NodeExecutionRef,
    cause: AbortCause,
}

impl AbortNodeExecution {
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

    pub fn new(
        operation_id: TaskOperationId,
        node_execution: NodeExecutionRef,
        cause: AbortCause,
    ) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::AbortNodeExecution,
            ),
            node_execution,
            cause,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn node_execution(self) -> NodeExecutionRef {
        self.node_execution
    }

    pub const fn cause(self) -> AbortCause {
        self.cause
    }
}

/// Close admission and transfer cleanup responsibility to the Worker.
#[derive(Copy, Clone, Debug)]
pub struct ReleaseNodeExecution {
    envelope: OperationEnvelope,
    node_execution: NodeExecutionRef,
}

impl ReleaseNodeExecution {
    /// Set the remaining call budget without changing the original operation identity.
    pub fn with_max_wait(mut self, wait: MaxWait) -> Self {
        self.envelope.max_wait = wait;
        self
    }

    pub fn new(operation_id: TaskOperationId, node_execution: NodeExecutionRef) -> Self {
        Self {
            envelope: OperationEnvelope::with_default_wait(
                operation_id,
                OperationKind::ReleaseNodeExecution,
            ),
            node_execution,
        }
    }

    pub const fn envelope(self) -> OperationEnvelope {
        self.envelope
    }

    pub const fn node_execution(self) -> NodeExecutionRef {
        self.node_execution
    }
}

/// Read one task's dynamic filter domains.
///
/// Observation never creates work or advances Task status.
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
                RequestError::NodeExecutionMismatch(IdentityMismatch::new(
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
