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

//! One node execution's pure protocol authority. Capacity is synchronously reserved
//! in the same actor step; host work and publication are ordered effects.
use crate::control::HeaderFacts;
use crate::creation::RequestReplyTag;
use crate::domain::{
    CredentialState, NodeExecutionDomainInput, NodeExecutionDomains, TaskDomainInput, TaskDomains,
};
use crate::{
    conclusion::{adjudicate, terminal_state, terminating_state},
    creation::{AdmissionNeed, AdmissionPort, AdmissionRefusal, CreationCost, PayloadId},
    observation::SubscriptionId,
    proposal_summary::{CutId, Proposal, ProposalSummary, SourceId},
    retention::MonotonicInstant,
    task::{CreationPhase, TaskRecord},
};
use novarocks_execution_types::operation::DomainFailureOutcome;
use novarocks_execution_types::{
    AbortCause, NodeExecutionRef, NodeExecutionState, OperationOutcome, TaskConclusion,
    TaskFinalCounters, TaskIdentity, TaskOperationId, TaskState, TerminationDetail,
};
use novarocks_execution_types::{
    CancelReason, DomainProgression, DomainVersion, ExchangeEdgeId, OperationDomainFailure,
    PlanNodeId, TaskOutputFacts, TaskResourceFacts,
};
use novarocks_execution_types::{
    DynamicFilterAdvertisement, FINAL_TASK_INFO_MAX_OPERATORS, FinalTaskInfo, FinalTaskInfoKey,
    OperatorStats, TaskStatus, TaskStopVersion, TaskWriterFacts,
};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroU64;
use std::sync::Arc;

mod initial_creation;
pub(crate) use initial_creation::InitialCreation;

mod answers;
mod compact;
mod domain_waiters;
mod requests;

mod reply;
pub use reply::{
    NodeExecutionAcknowledgement, NodeExecutionReplyBody, NodeExecutionRequestSettlement,
};

mod terminal;
pub use terminal::{TerminalIntent, TerminalObservation, TerminalStatistics};

/// Shared creation facts frozen by the process directory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeaderClaim {
    pub operation: TaskOperationId,
    pub payload: PayloadId,
    pub semantics: HeaderFacts,
    /// Admission starts the first unobserved interval.
    pub elected_at: MonotonicInstant,
}

/// A finite original NodeExecution-close decision, frozen before its Task prefix is sealed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskCloseIntent {
    Release,
    Abort(AbortCause),
}

// Design: ADR-0291 (docs/adr/ADR-0291-node-execution-observations-follow-original-close-facts.md)
/// The origin of the winning NodeExecution Abort decision.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeExecutionAbortOrigin {
    RequestOrPolicy { cause: AbortCause },
    LocalAbandonment,
}

impl NodeExecutionAbortOrigin {
    pub const fn cause(self) -> AbortCause {
        match self {
            Self::RequestOrPolicy { cause } => cause,
            Self::LocalAbandonment => AbortCause::Abandoned,
        }
    }
}

/// The original close decision that requires fencing external admission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NodeExecutionClose {
    Release,
    Abort(NodeExecutionAbortOrigin),
}

impl NodeExecutionClose {
    fn intent(self) -> TaskCloseIntent {
        match self {
            Self::Release => TaskCloseIntent::Release,
            Self::Abort(origin) => TaskCloseIntent::Abort(origin.cause()),
        }
    }
    pub const fn abort_cause(self) -> Option<AbortCause> {
        match self {
            Self::Release => None,
            Self::Abort(origin) => Some(origin.cause()),
        }
    }
}

/// Actual neutral facts supplied by the successful materialization owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeExecutionMaterialized {
    pub initial_credential_resource: u64,
}

/// Correlation with the original Root request; this probe creates no new RPC.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeaderReplayRequest {
    pub request: RequestReplyTag,
    pub payload: PayloadId,
    pub semantics: HeaderFacts,
}

/// The credential owner measured material against this exact current resource.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeaderCredentialComparison {
    pub current: CredentialState,
    pub same_material: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HeaderReplayResult {
    AwaitMaterialization,
    CompareCredential { expected: CredentialState },
    Decided(NodeExecutionAcknowledgement),
}

#[derive(Clone, Copy, Debug)]
pub struct NodeExecutionConfig {
    pub client_timeout: std::time::Duration,
    pub metric_publish_interval: std::time::Duration,
    pub info_max_age: std::time::Duration,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CoreError {
    TimeRegressed,
    WrongIdentity,
    CloseEpochExhausted,
    InvalidConfiguration,
    UnknownTask,
    IllegalFact,
    VersionExhausted,
}
/// The four pre-existing preparation body/publication roles. A hold is
/// admitted before its author may publish a failure that starts cleanup; it
/// exits only after original invocation, capture disposal and publication exit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PreparationExitOwner {
    Admission,
    Preparation,
    Input,
    Tail,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PhysicalFact {
    LoaderExited,
    PreparationBodyExited,
    PreparationExited,
    ActualStopped,
    OutputReleased,
    ResourcesConverged,
    RootIdle,
    /// The original NodeExecution owns this exact Root after real encoder exit.
    /// Retained data and read aliases remain funded there; this is not an ACK.
    RootTransferredToNodeExecution,
    /// The same real Root has closed issuance, disposed retiring output and
    /// reached complete physical idle. This also releases its output custody.
    RootRetentionReleased,
}
#[derive(Clone, Debug, Default)]
pub struct TaskShape {
    pub split_nodes: BTreeSet<PlanNodeId>,
    pub edges: BTreeSet<ExchangeEdgeId>,
    pub destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
}
#[derive(Debug)]
struct PendingTaskUpdate {
    request: NonZeroU64,
    payload: PayloadId,
    transaction: crate::domain::TaskDomainTransaction,
}
#[derive(Debug)]
struct PendingNodeExecutionUpdate {
    request: NonZeroU64,
    payload: PayloadId,
    domains: NodeExecutionDomains,
    update: NodeExecutionDomainInput,
    progression: DomainProgression,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskUpdateRefusal {
    Domain(Box<DomainRefusal>),
    /// The original Task reached terminal before a pending application could finish.
    Terminal,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DomainRefusal {
    pub outcome: DomainFailureOutcome,
    pub failure: OperationDomainFailure,
}
impl DomainRefusal {
    fn policy(conflict: novarocks_execution_types::DomainConflict) -> Self {
        use novarocks_execution_types::{
            DomainConflict, SafeDetail,
            failure::{FailureClass, FailureFact, FailureReason, domain},
        };
        let code = match conflict {
            DomainConflict::SameTokenDifferentContent => 60,
            DomainConflict::Gap => 61,
            DomainConflict::AfterSeal => 62,
            DomainConflict::UnknownMember => 63,
            DomainConflict::NotMonotonic => 64,
        };
        Self {
            outcome: DomainFailureOutcome::DomainConflict,
            failure: OperationDomainFailure::new(
                FailureFact::new(
                    FailureClass::Invariant,
                    FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(code).unwrap()),
                ),
                SafeDetail::truncating(&conflict.to_string()),
            ),
        }
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootDrainVerdict {
    Published(u64),
    AlreadyTerminal(TaskState),
    Illegal,
    VersionExhausted,
}
/// A neutral RPC body. Its original request token is supplied only by the
/// actor consuming the admitted input; wire operation IDs never join RPCs.
#[derive(Debug)]
pub enum NodeExecutionCommand {
    Cancel {
        task: TaskIdentity,
        reason: CancelReason,
    },
    UpdateTask {
        task: TaskIdentity,
        payload: PayloadId,
        updates: Vec<TaskDomainInput>,
    },
    UpdateNodeExecution {
        payload: PayloadId,
        update: NodeExecutionDomainInput,
    },
    GetFinalInfo {
        task: TaskIdentity,
        stop_version: TaskStopVersion,
    },
    GetDynamicFilters {
        task: TaskIdentity,
        acknowledged: Option<DomainVersion>,
    },
    /// Register the original read R while its Task's causal admission is
    /// closed and the original neutral read seal has not yet been published.
    AwaitTaskReadSeal {
        task: TaskIdentity,
        command: TaskReadCommand,
    },
    Subscribe {
        generation: u64,
        resume_revision: u64,
    },
    Create {
        task: TaskIdentity,
        payload: PayloadId,
    },
    /// Read the original entity/rejection after business intake has closed.
    /// This cannot elect a Task, capture its input, or reserve preparation.
    InspectCreation {
        task: TaskIdentity,
    },
    /// Read only the original Task's update refusal. The host retains the rich
    /// input in this same R; this command cannot apply or complete a domain.
    InspectTaskUpdate {
        task: TaskIdentity,
    },
    Abort {
        cause: AbortCause,
    },
    Release,
}
impl NodeExecutionCommand {
    pub fn task(&self) -> Option<TaskIdentity> {
        match self {
            Self::Create { task, .. }
            | Self::InspectCreation { task }
            | Self::InspectTaskUpdate { task }
            | Self::Cancel { task, .. }
            | Self::UpdateTask { task, .. }
            | Self::GetFinalInfo { task, .. }
            | Self::GetDynamicFilters { task, .. }
            | Self::AwaitTaskReadSeal { task, .. } => Some(*task),
            _ => None,
        }
    }
}
/// A neutral read continuation for an already registered original R. It
/// carries no request admission, Task borrowing or read-seal authority.
#[derive(Clone, Copy, Debug)]
pub enum TaskReadCommand {
    FinalInfo {
        stop_version: TaskStopVersion,
    },
    DynamicFilters {
        acknowledged: Option<DomainVersion>,
    },
    /// Replay the original cancellation only after the actual Task read seal.
    Cancel {
        reason: CancelReason,
    },
}
impl TaskReadCommand {
    pub fn into_command(self, task: TaskIdentity) -> NodeExecutionCommand {
        match self {
            Self::FinalInfo { stop_version } => {
                NodeExecutionCommand::GetFinalInfo { task, stop_version }
            }
            Self::DynamicFilters { acknowledged } => {
                NodeExecutionCommand::GetDynamicFilters { task, acknowledged }
            }
            Self::Cancel { reason } => NodeExecutionCommand::Cancel { task, reason },
        }
    }
}
#[expect(
    clippy::large_enum_variant,
    reason = "The finite preparation failure cut carries two neutral bounded projections of one source; neither owns a callback or confidential resource."
)]
#[derive(Debug)]
pub enum NodeExecutionInput {
    /// Only actual stream admission and disconnection change the binding.
    SubscriptionOpened {
        node_execution: NodeExecutionRef,
        generation: u64,
        id: SubscriptionId,
    },
    SubscriptionEnded {
        node_execution: NodeExecutionRef,
        generation: u64,
        id: SubscriptionId,
    },
    /// An authenticated access outside the operation RPCs, observed by its original host.
    Accessed {
        node_execution: NodeExecutionRef,
    },
    /// The host now owns an immutable seal result, including explicit unavailability.
    RuntimeFiltersSealed {
        node_execution: NodeExecutionRef,
    },

    /// The original never-Accepted Task owner has actually destroyed its
    /// captures and returned its payment. Only the NodeExecution self-source emits it.
    RejectedCreationRetired {
        task: TaskIdentity,
        payload: PayloadId,
    },
    /// Transport-only neutral body. `handle_request` binds its original token;
    /// the lifecycle-only `handle` entry rejects this wrapper.
    Request(NodeExecutionCommand),
    /// The host's original paid self-source resumes this same waiting R only
    /// after observing its Task's actual neutral read seal.
    ResumeTaskRead {
        request: NonZeroU64,
        task: TaskIdentity,
    },
    /// A channel-locked End ACK already belongs to this original R. Its
    /// reply correlation is supplied by the actor, not by another RPC.
    RootEndAcknowledged {
        task: TaskIdentity,
    },
    /// The owning coordinator process was fenced. The original lifecycle role
    /// binds the target NodeExecution; no RPC token or directory epoch is supplied.
    OwnerFenced,
    /// An original local holder failed. This requests query failure without
    /// asserting a coordinator fence, work exit, or release acknowledgement.
    HostWorkFailed,
    /// The driver has consumed this Task's already-admitted summary/cut
    /// predecessors. Source/capture actual exit is a separate obligation.
    ApplyTaskClose {
        task: TaskIdentity,
        generation: NonZeroU64,
        intent: TaskCloseIntent,
    },
    NodeExecutionCredentialCompared {
        request: NonZeroU64,
        expected: CredentialState,
        result: Result<bool, DomainRefusal>,
    },
    RequestCompleted {
        operation: NonZeroU64,
        outcome: OperationOutcome,
    },
    PreparationBodyFailure {
        task: TaskIdentity,
        preparing: Proposal,
        executing: Proposal,
    },
    Summary {
        task: TaskIdentity,
        generation: NonZeroU64,
        cut: Option<CutId>,
        summary: ProposalSummary,
    },
    PreparationExitHold {
        task: TaskIdentity,
        preparation_exit_owner: PreparationExitOwner,
        held: bool,
    },
    OutputFacts {
        task: TaskIdentity,
        facts: TaskOutputFacts,
    },
    /// The original terminal action observed successful production. This
    /// stores one bounded intent without accepting success or claiming exit.
    /// `None` leaves output responsibility with the original result owner.
    CompletionIntent {
        task: TaskIdentity,
        completed_output: Option<TaskOutputFacts>,
    },
    /// Facts co-observed by one original terminal action. Its own actual
    /// exit remains the separate CompletionExited input below.
    TerminalObservation {
        task: TaskIdentity,
        observation: TerminalObservation,
    },
    /// The original terminal action, its captures and its fact have actually
    /// exited after receiving the runtime's real retired-resource proof.
    /// Neither a Task terminal nor preparation whole-exit supplies this fact.
    CompletionExited {
        task: TaskIdentity,
        counters: novarocks_execution_types::TaskExecutionCounters,
        operators: Option<TerminalStatistics>,
    },
    BindTaskShape {
        task: TaskIdentity,
        shape: TaskShape,
    },
    TaskUpdateApplied {
        request: NonZeroU64,
        task: TaskIdentity,
        result: Result<Vec<Option<u64>>, TaskUpdateRefusal>,
    },
    NodeExecutionUpdateApplied {
        request: NonZeroU64,
        result: Result<(), DomainRefusal>,
    },
    DynamicFilterPublished {
        task: TaskIdentity,
        version: DomainVersion,
        payload: PayloadId,
        domain_count: u32,
    },
    OperatorStats {
        task: TaskIdentity,
        statistics: Vec<OperatorStats>,
        truncated: bool,
    },
    ExecutionCounters {
        split_progress: novarocks_execution_types::SplitProgressSnapshot,
        task: TaskIdentity,
        counters: novarocks_execution_types::TaskExecutionCounters,
        operators: Option<TerminalStatistics>,
        memory: Option<TaskResourceFacts>,
    },
    Metrics {
        task: TaskIdentity,
        facts: TaskResourceFacts,
        writer: Option<TaskWriterFacts>,
    },
    MaterializationFinished {
        result: Result<NodeExecutionMaterialized, AdmissionRefusal>,
    },
    /// The original admitted M returned all captures without invoking the
    /// materialization I/O because the NodeExecution's release fence had already won.
    MaterializationWithdrawn,
    /// A pure entity-owner probe. Its original Root R owns waiting, comparison
    /// custody, deadline handling and the single external reply.
    ProbeHeader {
        node_execution: NodeExecutionRef,
        request: HeaderReplayRequest,
        comparison: Option<HeaderCredentialComparison>,
    },
    Loaded {
        task: TaskIdentity,
        result: Result<CreationCost, AdmissionRefusal>,
    },
    /// The same original Loader reports its complete frozen neutral shape and
    /// initial domains. No independent host-side domain authority is created.
    LoadedTask {
        task: TaskIdentity,
        result: Result<CreationCost, AdmissionRefusal>,
        shape: TaskShape,
        initial_domains: Vec<TaskDomainInput>,
    },
    Installed {
        task: TaskIdentity,
    },
    /// Real queued depths from applying the Core's original initial plan.
    InstalledTask {
        split_progress: novarocks_execution_types::SplitProgressSnapshot,
        task: TaskIdentity,
        initial_queued: Vec<Option<u64>>,
    },
    Running {
        task: TaskIdentity,
    },
    Flushing {
        task: TaskIdentity,
    },
    Proposal {
        task: TaskIdentity,
        proposal: Proposal,
    },
    Adjudicate {
        task: TaskIdentity,
    },
    /// The admitted role's causal prefix has reached this same Task FIFO.
    /// Work and callback custody remain outside the pure protocol owner.
    Settle {
        task: TaskIdentity,
        work: NonZeroU64,
    },
    Finish {
        task: TaskIdentity,
    },
    /// Completion of an already handed-off termination, preserving only
    /// positive independent output facts from the original terminal action.
    /// Its proposal/source precedes this event in the same Task causal FIFO.
    FinishWithOutput {
        task: TaskIdentity,
        output: Option<TaskOutputFacts>,
    },
    Physical {
        task: TaskIdentity,
        fact: PhysicalFact,
    },
    HostReleased,
    /// Actual Task ownership, source/cut reports and captures have retired.
    /// Only the original custody owner may publish this neutral fact.
    TaskExecutionCustodyRetired {
        task: TaskIdentity,
        payload: PayloadId,
        close_epoch: NonZeroU64,
    },
    /// Actual execution custody is gone. Visible terminal state or an RPC
    /// deadline cannot supply this independent physical handoff.
    ExecutionCustodyRetired {
        node_execution: NodeExecutionRef,
        close_epoch: NonZeroU64,
    },
    Tick,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionEffect {
    /// The original NodeExecution's own retention horizon elapsed. This is no
    /// physical host-removal proof; Control continues its actual cleanup.
    Expired {
        node_execution: NodeExecutionRef,
        close_epoch: NonZeroU64,
    },
    HeaderProbed {
        node_execution: NodeExecutionRef,
        request: RequestReplyTag,
        result: HeaderReplayResult,
        /// Time of this owner observation. Only Decided is a final verdict.
        decided_at: MonotonicInstant,
    },
    HeaderDecided {
        node_execution: NodeExecutionRef,
        /// Protocol close epoch, not the runtime scope incarnation.
        close_epoch: NonZeroU64,
        decision: HeaderDecision,
    },
    /// Admit one finite Task-close role and order it after this Task's cuts;
    /// another Task's pending predecessor cannot block the node execution scan.
    ApplyTaskClose {
        task: TaskIdentity,
        generation: NonZeroU64,
        intent: TaskCloseIntent,
    },
    CancelLoader {
        task: TaskIdentity,
        generation: NonZeroU64,
    },
    SummaryConsumed {
        task: TaskIdentity,
        generation: NonZeroU64,
        cut: Option<CutId>,
        diagnostics: crate::proposal_summary::Diagnostics,
    },

    /// Publish only the first actual stop. Physical disposal remains local.
    PublishFinalCounters(TaskFinalCounters),
    /// A local wake-up for the output and teardown owners. Never sent to the coordinator.
    LocalTaskProgress {
        task: TaskIdentity,
        version: u64,
        snapshot: crate::convergence::TaskConvergenceSnapshot,
        first_actual_stop: bool,
    },
    SealRuntimeFilters {
        node_execution: NodeExecutionRef,
    },

    ApplyTaskDomains {
        request: NonZeroU64,
        task: TaskIdentity,
        payload: PayloadId,
        progressions: Arc<Vec<DomainProgression>>,
    },
    WaitTaskDomain {
        request: NonZeroU64,
        task: TaskIdentity,
        payload: PayloadId,
    },
    WakeTaskDomains {
        task: TaskIdentity,
    },
    ApplyNodeExecutionDomain {
        request: NonZeroU64,
        payload: PayloadId,
        progression: DomainProgression,
    },
    WaitNodeExecutionDomain {
        request: NonZeroU64,
        payload: PayloadId,
    },
    WakeNodeExecutionDomains,
    RecompareNodeExecutionCredential {
        request: NonZeroU64,
        payload: PayloadId,
        expected: CredentialState,
    },
    DomainRequestCompleted {
        request: NonZeroU64,
        payload: PayloadId,
        task: Option<TaskIdentity>,
    },
    /// Pin the selected version through the original request's paid read role.
    /// This is synchronous metadata preparation, never a getter or wire action.
    PrepareReadPayload {
        request: NonZeroU64,
        task: TaskIdentity,
        version: DomainVersion,
        payload: PayloadId,
    },
    Subscribe {
        request: NonZeroU64,
        generation: u64,
        resume_revision: u64,
    },
    PublishMetrics {
        task: TaskIdentity,
        version: u64,
        facts: TaskResourceFacts,
        writer: Option<TaskWriterFacts>,
        snapshot: TaskStatus,
    },
    LoadInput {
        task: TaskIdentity,
        payload: PayloadId,
    },
    /// The original measured Create was refused before preparation admission.
    /// Dispose its original loader-owned input on the physical cleanup host.
    DisposeLoadedInput {
        task: TaskIdentity,
        payload: PayloadId,
    },
    EnqueuePreparation {
        measured_bytes: u64,
        task: TaskIdentity,
        payload: PayloadId,
        reservation: NonZeroU64,
        initial_progressions: Arc<Vec<DomainProgression>>,
        initial_pending: bool,
    },
    /// Complete the original Accepted preparation's neutral initial plan.
    /// This grants no second Work, reservation, or Task acceptance.
    InitialPreparationReady {
        task: TaskIdentity,
        progressions: Arc<Vec<DomainProgression>>,
        refusal: Option<novarocks_execution_types::DomainConflict>,
    },
    PublishTask {
        task: TaskIdentity,
        version: u64,
        state: TaskState,
        installed: bool,
        snapshot: TaskStatus,
        convergence: crate::convergence::TaskConvergenceSnapshot,
    },
    PublishConclusion {
        task: TaskIdentity,
        generation: u64,
        conclusion: TaskConclusion,
        source: Option<SourceId>,
    },
    SettlementBarrier {
        task: TaskIdentity,
        work: NonZeroU64,
    },
    DisposeSource {
        task: TaskIdentity,
        source: SourceId,
    },
    /// The logical conclusion is sealed. Close actual execution borrowers and
    /// finalize rich local sources before waiting for whole preparation exit.
    /// This grants no physical convergence or capacity-release fact.
    FinalizeTaskExecution {
        task: TaskIdentity,
        /// Frozen by this exact terminal decision; later close cannot grant it.
        normally_stopped: bool,
    },
    StopTask {
        task: TaskIdentity,
        generation: NonZeroU64,
    },
    SealRoot {
        node_execution: NodeExecutionRef,
        generation: NonZeroU64,
        reason: novarocks_execution_types::root_lifetime::RootRetentionClose,
    },
    CloseExternalAdmission {
        node_execution: NodeExecutionRef,
        generation: NonZeroU64,
        close: NodeExecutionClose,
    },
    /// All per-Task close decisions have been scheduled.
    CloseFanoutPrepared {
        node_execution: NodeExecutionRef,
        generation: NonZeroU64,
        reason: Option<AbortCause>,
        targets: usize,
    },
    /// The real host acknowledged its release after local Task retirement.
    /// No scope removal, remote acknowledgement or wire observation is implied.
    LocalHostReleased {
        node_execution: NodeExecutionRef,
        close_epoch: NonZeroU64,
        abort_observation: Option<NodeExecutionAbortOrigin>,
    },
    ReleaseHost {
        node_execution: NodeExecutionRef,
        generation: NonZeroU64,
    },
    RetireTask {
        task: TaskIdentity,
        /// The original Task close epoch, independent of a later NodeExecution fence.
        close_epoch: NonZeroU64,
        /// Frozen entity decision; Retained alone does not prove non-admission.
        never_accepted: bool,
        payload: PayloadId,
        state: TaskState,
        preparation: Option<NonZeroU64>,
        convergence: crate::convergence::TaskConvergenceSnapshot,
    },
    RetainNodeExecution {
        node_execution: NodeExecutionRef,
        close_epoch: NonZeroU64,
        inventory: crate::retention::RetainedNodeExecutionInventory,
    },
}
#[derive(Debug, Default)]
pub struct NodeExecutionStep {
    // Consumed before this step is handed to the runtime. These are pure
    // decisions, not independently dispatched body-publication actions.
    decisions: Vec<(NonZeroU64, Arc<NodeExecutionReplyBody>)>,
    pub effects: Vec<NodeExecutionEffect>,
    pub requests: Vec<NodeExecutionRequestSettlement>,
}
impl NodeExecutionStep {
    fn confirmed_access(&self, token: NonZeroU64) -> bool {
        self.requests.iter().any(|reply| {
            reply.request.token == token
                && matches!(
                    reply.result,
                    RequestResult::Outcome(
                        OperationOutcome::Accepted | OperationOutcome::Idempotent
                    )
                )
        }) || self.effects.iter().any(|effect| {
            matches!(
                effect,
                NodeExecutionEffect::ApplyNodeExecutionDomain { request, .. }
                    | NodeExecutionEffect::ApplyTaskDomains { request, .. }
                    if *request == token
            )
        })
    }

    fn reply(&mut self, request: NonZeroU64, body: NodeExecutionReplyBody) {
        self.decisions.push((request, Arc::new(body)));
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RequestSettlement {
    pub request: RequestReplyTag,
    pub result: RequestResult,
}
/// An actual Worker lookup refusal before any Task command is admitted.
/// This fact creates no Task, NodeExecution, cancellation latch or reply owner.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskControlRefusal {
    NotOwned,
}
impl TaskControlRefusal {
    pub const fn outcome(self) -> OperationOutcome {
        match self {
            Self::NotOwned => OperationOutcome::InvalidStateOrRequest,
        }
    }
    pub const fn cancel_safe_detail(self) -> &'static str {
        match self {
            Self::NotOwned => "cancel names a task this backend does not own",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestResult {
    Outcome(OperationOutcome),
    /// Only this reply role expires. The owner still holds the admitted work.
    TimeoutWhileAccepted,
}
/// The actual NodeExecution step authors both lifecycle state and the complete
/// operation decision. Host success alone is never evidence of Active.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeaderDecision {
    pub state: NodeExecutionState,
    pub outcome: Result<OperationOutcome, DomainRefusal>,
    pub acknowledgement: Option<NodeExecutionAcknowledgement>,
    pub decided_at: MonotonicInstant,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FilterSeal {
    Open,
    Requested,
    Sealed,
}

#[derive(Debug)]
// Design: ADR-0350 (docs/adr/ADR-0350-create-node-executions-with-tasks-and-confirm-closure-independently.md)
pub struct NodeExecutionCore {
    identity: NodeExecutionRef,
    generation: NonZeroU64,
    header: HeaderClaim,
    config: NodeExecutionConfig,
    state: NodeExecutionState,
    now: MonotonicInstant,

    last_generation: u64,
    subscription: Option<SubscriptionId>,
    unobserved_since: Option<MonotonicInstant>,
    producers: BTreeSet<TaskIdentity>,
    filter_seal: FilterSeal,
    detail_deadlines: BTreeSet<(MonotonicInstant, TaskIdentity)>,

    tasks: BTreeMap<TaskIdentity, TaskRecord>,
    decided_tasks: BTreeMap<TaskIdentity, crate::retention::DecidedTask>,
    custody_retired: bool,
    compact: bool,
    retention_origin: Option<crate::retention::RetentionOrigin>,
    retention_expired: bool,
    materialization_decided: bool,
    unretired_tasks: usize,
    closing: Option<NodeExecutionClose>,
    scheduled_closes: usize,
    host_releasing: bool,
    task_domains: BTreeMap<TaskIdentity, TaskDomains>,
    pending_task_updates: BTreeMap<TaskIdentity, PendingTaskUpdate>,
    node_execution_domains: NodeExecutionDomains,
    pending_node_execution_update: Option<PendingNodeExecutionUpdate>,
    task_domain_waiters:
        BTreeMap<TaskIdentity, std::collections::VecDeque<domain_waiters::TaskDomainWaiter>>,
    node_execution_domain_waiters:
        std::collections::VecDeque<domain_waiters::NodeExecutionDomainWaiter>,
    node_execution_domain_comparison: Option<domain_waiters::NodeExecutionDomainComparison>,
    dynamic_filters: BTreeMap<TaskIdentity, (DomainVersion, PayloadId)>,
    final_info: BTreeMap<TaskIdentity, crate::retention::FrozenFinalTaskInfo>,
    metrics: BTreeMap<TaskIdentity, TaskResourceFacts>,
    metric_deadlines: BTreeSet<(MonotonicInstant, TaskIdentity)>,
    metric_due: BTreeMap<TaskIdentity, MonotonicInstant>,
    replies: requests::RequestState,
    runnable_task_domains: BTreeSet<TaskIdentity>,
}
impl NodeExecutionCore {
    pub fn new(
        identity: NodeExecutionRef,
        generation: NonZeroU64,
        header: HeaderClaim,
        config: NodeExecutionConfig,
    ) -> Result<Self, CoreError> {
        if config.client_timeout.is_zero() || config.info_max_age <= config.client_timeout {
            return Err(CoreError::InvalidConfiguration);
        }
        let now = header.elected_at;
        Ok(Self {
            identity,
            generation,
            header,
            config,
            state: NodeExecutionState::Establishing,
            now,

            last_generation: 0,
            subscription: None,
            unobserved_since: Some(now),
            producers: BTreeSet::new(),
            filter_seal: FilterSeal::Open,
            detail_deadlines: BTreeSet::new(),

            tasks: BTreeMap::new(),
            decided_tasks: BTreeMap::new(),
            custody_retired: false,
            compact: false,
            retention_origin: None,
            retention_expired: false,
            materialization_decided: false,
            unretired_tasks: 0,
            closing: None,
            scheduled_closes: 0,
            host_releasing: false,
            task_domains: BTreeMap::new(),
            pending_task_updates: BTreeMap::new(),
            node_execution_domains: NodeExecutionDomains::default(),
            pending_node_execution_update: None,
            task_domain_waiters: BTreeMap::new(),
            node_execution_domain_waiters: std::collections::VecDeque::new(),
            node_execution_domain_comparison: None,
            dynamic_filters: BTreeMap::new(),
            final_info: BTreeMap::new(),
            metrics: BTreeMap::new(),
            metric_deadlines: BTreeSet::new(),
            metric_due: BTreeMap::new(),
            replies: requests::RequestState::default(),
            runnable_task_domains: BTreeSet::new(),
        })
    }
    /// Accepted neutral domain facts, never host material or an access right.
    /// The public observer projection excludes Creating and rejected entities.
    pub fn status(&self, task: TaskIdentity) -> Option<&TaskStatus> {
        self.tasks
            .get(&task)
            .filter(|record| record.accepted())
            .map(|record| &record.published)
            .or_else(|| self.decided_tasks.get(&task).map(|record| &record.status))
    }
    pub fn next_deadline(&self) -> Option<MonotonicInstant> {
        self.abandonment_deadline()
            .into_iter()
            .chain(self.metric_deadlines.first().map(|(at, _)| *at))
            .chain(self.replies.request_deadlines.first().map(|(at, _)| *at))
            .chain(
                self.retention_origin
                    .filter(|_| !self.retention_expired)
                    .map(|origin| origin.expires_at()),
            )
            .chain(self.detail_deadlines.first().map(|(at, _)| *at))
            .min()
    }

    pub fn abandonment_deadline(&self) -> Option<MonotonicInstant> {
        self.unobserved_since
            .map(|at| at.saturating_add(self.config.client_timeout))
    }
    pub fn unobserved_since(&self) -> Option<MonotonicInstant> {
        self.unobserved_since
    }
    pub fn current_subscription(&self) -> Option<(u64, SubscriptionId)> {
        self.subscription.map(|id| (self.last_generation, id))
    }
    pub fn filter_seal(&self) -> FilterSeal {
        self.filter_seal
    }
    pub fn close(&self) -> Option<NodeExecutionClose> {
        self.closing
    }
    pub fn retention_origin(&self) -> Option<crate::retention::RetentionOrigin> {
        self.retention_origin
    }
    fn accessed(&mut self) {
        if self.unobserved_since.is_some() {
            self.unobserved_since = Some(self.now);
        }
    }

    pub fn handle_request(
        &mut self,
        now: MonotonicInstant,
        request: RequestReplyTag,
        command: NodeExecutionCommand,
        capacity: &mut impl AdmissionPort,
    ) -> Result<NodeExecutionStep, CoreError> {
        if now < self.now {
            return Err(CoreError::TimeRegressed);
        }
        if self.replies.requests.contains_key(&request.token) {
            return Err(CoreError::WrongIdentity);
        }
        self.now = now;
        let task = command.task();
        let refused_domain = match &command {
            NodeExecutionCommand::UpdateTask { task, payload, .. } => {
                Some(NodeExecutionEffect::DomainRequestCompleted {
                    request: request.token,
                    payload: *payload,
                    task: Some(*task),
                })
            }
            NodeExecutionCommand::UpdateNodeExecution { payload, .. } => {
                Some(NodeExecutionEffect::DomainRequestCompleted {
                    request: request.token,
                    payload: *payload,
                    task: None,
                })
            }
            _ => None,
        };
        if self
            .retention_origin
            .is_some_and(|origin| origin.has_expired(now))
        {
            let mut step = NodeExecutionStep::default();
            self.expire_retention(&mut step);
            step.requests.push(NodeExecutionRequestSettlement::verdict(
                request,
                task,
                RequestResult::Outcome(OperationOutcome::Gone),
            ));
            step.effects.extend(refused_domain);
            return Ok(step);
        }
        if now.has_reached(request.deadline) {
            let mut step = self.handle(now, NodeExecutionInput::Tick, capacity)?;
            let body = answers::AnswerView::from_live(self).expired_request(&command);
            step.requests.push(NodeExecutionRequestSettlement::new(
                request,
                task,
                Arc::new(body),
            ));
            step.effects.extend(refused_domain);
            return Ok(step);
        }
        if let Some(task) = task {
            self.replies.request_tasks.insert(request.token, task);
        }
        self.replies.requests.insert(request.token, request);
        self.replies
            .request_deadlines
            .insert((request.deadline, request.token));
        let eligible = !matches!(
            command,
            NodeExecutionCommand::Subscribe { .. }
                | NodeExecutionCommand::GetFinalInfo { .. }
                | NodeExecutionCommand::AwaitTaskReadSeal { .. }
        );
        let creating = matches!(command, NodeExecutionCommand::Create { .. });
        let step = self.handle_bound(
            now,
            NodeExecutionInput::Request(command),
            Some(request.token),
            None,
            capacity,
        )?;
        // A rejected domain, an invalid target and diagnostics are not visits.
        // Only a validated request can refresh A at its original arrival time.
        let pending_create = creating && self.replies.requests.contains_key(&request.token);
        if eligible && (pending_create || step.confirmed_access(request.token)) {
            self.accessed();
        }
        Ok(step)
    }
    pub fn handle(
        &mut self,
        now: MonotonicInstant,
        input: NodeExecutionInput,
        capacity: &mut impl AdmissionPort,
    ) -> Result<NodeExecutionStep, CoreError> {
        if matches!(
            input,
            NodeExecutionInput::Request(_) | NodeExecutionInput::RootEndAcknowledged { .. }
        ) {
            return Err(CoreError::WrongIdentity);
        }
        self.handle_bound(now, input, None, None, capacity)
    }
    /// Commit an already accepted channel fact through its original input.
    /// The data wait deadline cannot revoke an ACK; it is not business
    /// request admission. Common consumes this exact input once, and this
    /// step returns its one correlated reply after the actual publications.
    pub fn handle_root_end_acknowledged(
        &mut self,
        now: MonotonicInstant,
        original: RequestReplyTag,
        task: TaskIdentity,
        capacity: &mut impl AdmissionPort,
    ) -> Result<NodeExecutionStep, CoreError> {
        if self.replies.requests.contains_key(&original.token) {
            return Err(CoreError::WrongIdentity);
        }
        self.handle_bound(
            now,
            NodeExecutionInput::RootEndAcknowledged { task },
            None,
            Some(original),
            capacity,
        )
    }
    fn handle_bound(
        &mut self,
        now: MonotonicInstant,
        input: NodeExecutionInput,
        request_token: Option<NonZeroU64>,
        root_ack_request: Option<RequestReplyTag>,
        capacity: &mut impl AdmissionPort,
    ) -> Result<NodeExecutionStep, CoreError> {
        if now < self.now {
            return Err(CoreError::TimeRegressed);
        }
        if let NodeExecutionInput::ProbeHeader { node_execution, .. } = &input
            && *node_execution != self.identity
        {
            return Err(CoreError::WrongIdentity);
        }
        self.now = now;
        let mut step = NodeExecutionStep::default();
        self.expire_retention(&mut step);
        if self.abandonment_deadline().is_some_and(|at| now >= at) {
            self.begin_abort(None, NodeExecutionAbortOrigin::LocalAbandonment, &mut step)?;
        }

        match input {
            NodeExecutionInput::SubscriptionOpened {
                node_execution,
                generation,
                id,
            } => {
                if node_execution != self.identity {
                    return Err(CoreError::WrongIdentity);
                }
                if !self.retention_expired && generation > self.last_generation {
                    self.last_generation = generation;
                    self.subscription = Some(id);
                    self.unobserved_since = None;
                }
            }
            NodeExecutionInput::SubscriptionEnded {
                node_execution,
                generation,
                id,
            } => {
                if node_execution != self.identity {
                    return Err(CoreError::WrongIdentity);
                }
                if self.current_subscription() == Some((generation, id)) {
                    self.subscription = None;
                    if self.closing.is_none() {
                        self.unobserved_since = Some(now);
                    }
                }
            }
            NodeExecutionInput::Accessed { node_execution } => {
                if node_execution != self.identity {
                    return Err(CoreError::WrongIdentity);
                }
                self.accessed();
            }
            NodeExecutionInput::RuntimeFiltersSealed { node_execution } => {
                if node_execution != self.identity {
                    return Err(CoreError::WrongIdentity);
                }
                if self.filter_seal == FilterSeal::Open {
                    return Err(CoreError::IllegalFact);
                }
                self.filter_seal = FilterSeal::Sealed;
            }

            NodeExecutionInput::Request(command) => self.handle_command(
                now,
                request_token.ok_or(CoreError::WrongIdentity)?,
                command,
                &mut step,
            )?,
            NodeExecutionInput::ResumeTaskRead { request, task } => {
                if let Some((original, command)) = self.replies.take_task_read(request, task) {
                    if self
                        .retention_origin
                        .is_some_and(|origin| origin.has_expired(now))
                    {
                        self.complete_request(
                            request,
                            Arc::new(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                                OperationOutcome::Gone,
                            ))),
                            &mut step,
                        );
                    } else if now.has_reached(original.deadline) {
                        self.complete_request(
                            request,
                            Arc::new(NodeExecutionReplyBody::Verdict(
                                RequestResult::TimeoutWhileAccepted,
                            )),
                            &mut step,
                        );
                    } else {
                        self.handle_command(now, request, command.into_command(task), &mut step)?;
                    }
                }
            }
            NodeExecutionInput::RootEndAcknowledged { task } => {
                let original = root_ack_request.ok_or(CoreError::WrongIdentity)?;
                let body = self.root_end_acknowledged(task, &mut step)?;
                // No request_deadlines entry: the owner fact already happened.
                // This is the same bounded reply correlation, not another R.
                step.requests.push(NodeExecutionRequestSettlement::new(
                    original,
                    Some(task),
                    Arc::new(body),
                ));
            }
            NodeExecutionInput::RejectedCreationRetired { task, payload } => {
                self.begin_rejected_creation_retirement(task, payload, &mut step)?;
            }
            NodeExecutionInput::OwnerFenced | NodeExecutionInput::HostWorkFailed => {
                self.begin_abort(
                    None,
                    NodeExecutionAbortOrigin::RequestOrPolicy {
                        cause: AbortCause::QueryFailed,
                    },
                    &mut step,
                )?;
            }
            NodeExecutionInput::ApplyTaskClose {
                task,
                generation,
                intent,
            } => {
                let record = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;

                if generation != self.generation
                    || self.closing.map(NodeExecutionClose::intent) != Some(intent)
                {
                    return Err(CoreError::WrongIdentity);
                }
                if record.scheduled_close_generation != Some(generation)
                    && record.applied_close_generation != generation
                {
                    return Err(CoreError::IllegalFact);
                }

                self.apply_close_to(task, generation, intent, &mut step)?;
                self.try_finish_completion_intent(task, &mut step)?;
                self.retire_if_ready(task, &mut step)?;
            }
            NodeExecutionInput::NodeExecutionCredentialCompared {
                request,
                expected,
                result,
            } => {
                self.node_execution_credential_compared(request, expected, result, &mut step)?;
            }
            NodeExecutionInput::RequestCompleted { operation, outcome } => {
                self.complete_request(
                    operation,
                    Arc::new(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                        outcome,
                    ))),
                    &mut step,
                );
            }
            NodeExecutionInput::PreparationBodyFailure {
                task,
                preparing,
                executing,
            } => {
                self.flush(task, &mut step)?;
                if preparing.source != executing.source || preparing.evidence != executing.evidence
                {
                    return Err(CoreError::IllegalFact);
                }
                let (
                    TaskConclusion::Terminated(TerminationDetail::Failed(prepare)),
                    TaskConclusion::Terminated(TerminationDetail::Failed(execute)),
                ) = (&preparing.conclusion, &executing.conclusion)
                else {
                    return Err(CoreError::IllegalFact);
                };
                if prepare.phase() != novarocks_execution_types::TaskFailurePhase::Preparation
                    || execute.phase() != novarocks_execution_types::TaskFailurePhase::Execution
                    || prepare.fact() != execute.fact()
                    || prepare.detail() != execute.detail()
                {
                    return Err(CoreError::IllegalFact);
                }
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                let chosen = if record.installed {
                    executing
                } else {
                    preparing
                };
                if let Some(source) = record.proposals.push(chosen) {
                    step.effects
                        .push(NodeExecutionEffect::DisposeSource { task, source });
                }
                self.flush(task, &mut step)?;
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::Summary {
                task,
                generation,
                cut,
                summary,
            } => {
                let record = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;
                // Runtime must deliver sealed Task segments before the next
                // Task predecessor. A generation already crossed by this
                // Task is a causal-order violation, never a late new winner.
                if generation != record.applied_close_generation {
                    return Err(CoreError::WrongIdentity);
                }
                self.flush(task, &mut step)?;
                self.consume_summary(task, summary, &mut step)?;
                self.try_finish_completion_intent(task, &mut step)?;
                step.effects.push(NodeExecutionEffect::SummaryConsumed {
                    task,
                    generation,
                    cut,
                    diagnostics: self
                        .tasks
                        .get(&task)
                        .ok_or(CoreError::UnknownTask)?
                        .diagnostics
                        .clone(),
                });
            }
            NodeExecutionInput::PreparationExitHold {
                task,
                preparation_exit_owner,
                held,
            } => {
                self.flush(task, &mut step)?;
                let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if (held && t.actual_stopped)
                    || t.preparation_exit_holds[preparation_exit_owner as usize] == held
                {
                    return Err(CoreError::IllegalFact);
                }
                t.preparation_exit_holds[preparation_exit_owner as usize] = held;
                let before = t.convergence.snapshot().version();
                Self::apply_runtime_exit_receipts(
                    &mut self.producers,
                    &mut self.detail_deadlines,
                    now.saturating_add(self.config.info_max_age),
                    t,
                    &mut self.final_info,
                    before,
                    &mut step,
                )?;
                self.try_finish_completion_intent(task, &mut step)?;
                self.retire_if_ready(task, &mut step)?;
            }
            NodeExecutionInput::OutputFacts { task, facts } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if record.output.responsibility_complete() && !facts.responsibility_complete() {
                    return Err(CoreError::IllegalFact);
                }
                record.output = facts;
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::CompletionIntent {
                task,
                completed_output,
            } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if !record.accepted()
                    || !record.installed
                    || completed_output.is_some_and(|facts| !facts.responsibility_complete())
                {
                    return Err(CoreError::IllegalFact);
                }
                if let Some(facts) = completed_output {
                    record.output = facts;
                }
                record.completion_success_pending = !record.state.is_terminal();
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::TerminalObservation { task, observation } => {
                self.observe_terminal(task, observation, &mut step)?;
            }
            NodeExecutionInput::CompletionExited {
                task,
                counters,
                operators,
            } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if !record.accepted() {
                    return Err(CoreError::IllegalFact);
                }
                if let Some(previous) = record.final_execution_counters
                    && previous != counters
                {
                    return Err(CoreError::IllegalFact);
                }
                if record.final_execution_counters.is_none() && !record.actual_stopped {
                    if operators.as_ref().is_some_and(|snapshot| {
                        snapshot.statistics.len() > FINAL_TASK_INFO_MAX_OPERATORS
                    }) {
                        return Err(CoreError::IllegalFact);
                    }
                    record.final_operator_stats = operators;
                }
                record.runtime_actual_stopped_received = true;
                record.runtime_resources_converged_received = true;
                record.final_execution_counters = Some(counters);
                if !record.state.is_terminal() {
                    record.pending_execution_counters = Some(counters);
                }
                let before = record.convergence.snapshot().version();
                Self::apply_runtime_exit_receipts(
                    &mut self.producers,
                    &mut self.detail_deadlines,
                    now.saturating_add(self.config.info_max_age),
                    record,
                    &mut self.final_info,
                    before,
                    &mut step,
                )?;
                self.try_finish_completion_intent(task, &mut step)?;
                self.retire_if_ready(task, &mut step)?;
            }
            NodeExecutionInput::BindTaskShape { task, shape } => {
                let record = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;
                if record.phase != CreationPhase::Loading
                    || self.task_domains.contains_key(&task)
                    || record.initial_creation.is_some()
                {
                    return Err(CoreError::IllegalFact);
                }
                self.task_domains.insert(
                    task,
                    TaskDomains::from_frozen_shape(
                        shape.split_nodes,
                        shape.edges,
                        shape.destinations,
                    ),
                );
            }
            NodeExecutionInput::TaskUpdateApplied {
                request,
                task,
                result,
            } => self.task_update_applied(request, task, result, &mut step)?,
            NodeExecutionInput::NodeExecutionUpdateApplied { request, result } => {
                let pending = self
                    .pending_node_execution_update
                    .take()
                    .ok_or(CoreError::IllegalFact)?;
                if pending.request != request {
                    self.pending_node_execution_update = Some(pending);
                    return Err(CoreError::WrongIdentity);
                }
                match result {
                    Ok(()) => {
                        self.node_execution_domains = pending.domains;
                        let outcome = if pending.progression == DomainProgression::Apply {
                            OperationOutcome::Accepted
                        } else {
                            OperationOutcome::Idempotent
                        };
                        let receipt = self
                            .node_execution_domains
                            .receipt(pending.update, pending.progression);
                        let mut acknowledgement = self.node_execution_acknowledgement(outcome);
                        acknowledgement.receipt = Arc::new(
                            acknowledgement
                                .receipt
                                .as_ref()
                                .clone()
                                .with_domains(vec![receipt.clone()]),
                        );
                        step.reply(
                            request,
                            NodeExecutionReplyBody::NodeExecutionDomain {
                                outcome,
                                receipt,
                                acknowledgement,
                            },
                        );
                    }
                    Err(failure) => {
                        // A host refusal cannot prove that its shared-domain
                        // call had no external prefix. Fence this NodeExecution
                        // before returning the original refusal; never keep
                        // using a host whose state may have advanced.
                        self.begin_abort(
                            None,
                            NodeExecutionAbortOrigin::RequestOrPolicy {
                                cause: AbortCause::QueryFailed,
                            },
                            &mut step,
                        )?;
                        step.reply(request, NodeExecutionReplyBody::Domain(failure));
                    }
                }
                step.effects
                    .push(NodeExecutionEffect::DomainRequestCompleted {
                        request,
                        payload: pending.payload,
                        task: None,
                    });
                step.effects
                    .push(NodeExecutionEffect::WakeNodeExecutionDomains);
            }
            NodeExecutionInput::DynamicFilterPublished {
                task,
                version,
                payload,
                domain_count,
            } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if !record.state.is_terminal() {
                    if !record.accepted() {
                        return Err(CoreError::IllegalFact);
                    }
                    if self
                        .dynamic_filters
                        .get(&task)
                        .is_some_and(|(accepted, _)| *accepted > version)
                    {
                        return Err(CoreError::IllegalFact);
                    }
                    self.dynamic_filters.insert(task, (version, payload));
                    record.filter_advertisement =
                        Some(DynamicFilterAdvertisement::new(version, domain_count));
                    record.bump_version();
                    Self::publish(record, &mut step)?;
                }
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::OperatorStats {
                task,
                statistics,
                truncated,
            } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                Self::record_operator_stats(
                    record,
                    TerminalStatistics {
                        statistics,
                        truncated,
                    },
                )?;
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::ExecutionCounters {
                split_progress,
                task,
                counters,
                operators,
                memory,
            } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if !record.accepted() {
                    return Err(CoreError::IllegalFact);
                }
                if let Some(operators) = operators {
                    Self::record_operator_stats(record, operators)?;
                }
                let progress_changed = !record.statistics_sealed
                    && !split_progress.is_empty()
                    && record
                        .pending_split_progress
                        .as_ref()
                        .unwrap_or(&record.split_progress)
                        != &split_progress;
                let resources = memory.map_or(record.resources, |sample| {
                    record.resources.with_memory_report(sample)
                });
                if !record.state.is_terminal()
                    && !record.runtime_actual_stopped_received
                    && (record
                        .pending_execution_counters
                        .or(record.execution_counters)
                        != Some(counters)
                        || progress_changed
                        || record.resources != resources)
                {
                    if progress_changed {
                        record.pending_split_progress = Some(split_progress);
                    }
                    record.pending_execution_counters = Some(counters);
                    record.resources = resources;
                    let due = self.metric_due.entry(task).or_insert(now);
                    if now.has_reached(*due) {
                        self.metric_deadlines.remove(&(*due, task));
                        record.bump_version();
                        Self::publish_metrics(record, &mut step)?;
                        *due = now.saturating_add(self.config.metric_publish_interval);
                    } else {
                        self.metric_deadlines.insert((*due, task));
                    }
                }
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::Metrics {
                task,
                facts,
                writer,
            } => {
                self.flush(task, &mut step)?;
                if !self.tasks[&task].accepted() {
                    return Err(CoreError::IllegalFact);
                }
                if self.metrics.get(&task) != Some(&facts)
                    || writer.is_some_and(|value| self.tasks[&task].writer != Some(value))
                {
                    self.metrics.insert(task, facts);
                    let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                    if !record.state.is_terminal() {
                        record.resources = record.resources.with_non_memory_report(facts);
                        if writer.is_some() {
                            record.writer = writer;
                        }
                        let due = self.metric_due.entry(task).or_insert(now);
                        if now.has_reached(*due) {
                            self.metric_deadlines.remove(&(*due, task));
                            record.bump_version();
                            Self::publish_metrics(record, &mut step)?;
                            *due = now.saturating_add(self.config.metric_publish_interval);
                        } else {
                            self.metric_deadlines.insert((*due, task));
                        }
                    }
                }
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::MaterializationWithdrawn => {
                if !matches!(
                    self.state,
                    NodeExecutionState::Aborting
                        | NodeExecutionState::Releasing
                        | NodeExecutionState::TerminalRetained
                ) {
                    return Err(CoreError::IllegalFact);
                }
                self.materialization_decided = true;
                step.effects.push(NodeExecutionEffect::HeaderDecided {
                    node_execution: self.identity,
                    close_epoch: self.generation,
                    decision: HeaderDecision {
                        state: self.state,
                        outcome: Ok(self.closed_outcome()),
                        acknowledgement: Some(self.header_acknowledgement(self.closed_outcome())),
                        decided_at: self.now,
                    },
                });
            }
            NodeExecutionInput::MaterializationFinished { result } => {
                if result.as_ref().err().is_some_and(|refusal| {
                    matches!(
                        refusal.outcome(),
                        OperationOutcome::Accepted | OperationOutcome::Idempotent
                    )
                }) {
                    return Err(CoreError::IllegalFact);
                }
                let outcome = match result {
                    Ok(materialized) => {
                        if self.state == NodeExecutionState::Establishing {
                            let initial = self.header.semantics;
                            self.node_execution_domains = NodeExecutionDomains::install_initial(
                                initial.catalog,
                                initial.shared_filter,
                                CredentialState {
                                    credential_domain_id: initial.credential_domain_id,
                                    epoch: initial.credential_epoch,
                                    resource: materialized.initial_credential_resource,
                                },
                            );
                            self.state = NodeExecutionState::Active;
                        }
                        Ok(if self.state == NodeExecutionState::Active {
                            OperationOutcome::Accepted
                        } else {
                            self.closed_outcome()
                        })
                    }
                    Err(refusal) => {
                        // Preserve an existing first-wins closing cause.
                        // The operation's domain facts remain independent.
                        if self.state != NodeExecutionState::Releasing {
                            self.begin_abort(
                                None,
                                NodeExecutionAbortOrigin::RequestOrPolicy {
                                    cause: AbortCause::QueryFailed,
                                },
                                &mut step,
                            )?;
                        }
                        match refusal {
                            AdmissionRefusal::Verdict(outcome) => Ok(outcome),
                            AdmissionRefusal::Domain(outcome, failure) => {
                                Err(DomainRefusal { outcome, failure })
                            }
                        }
                    }
                };
                self.materialization_decided = true;
                step.effects.push(NodeExecutionEffect::HeaderDecided {
                    node_execution: self.identity,
                    close_epoch: self.generation,
                    decision: HeaderDecision {
                        state: self.state,
                        acknowledgement: outcome
                            .as_ref()
                            .ok()
                            .map(|outcome| self.header_acknowledgement(*outcome)),
                        outcome,
                        decided_at: self.now,
                    },
                });
            }
            NodeExecutionInput::ProbeHeader {
                node_execution: _,
                request,
                comparison,
            } => {
                let result = self.probe_header(request, comparison)?;
                if let HeaderReplayResult::Decided(ref ack) = result
                    && ack.outcome == OperationOutcome::Idempotent
                    && now < request.request.deadline
                {
                    self.accessed();
                }
                step.effects.push(NodeExecutionEffect::HeaderProbed {
                    node_execution: self.identity,
                    request: request.request,
                    result,
                    decided_at: now,
                });
            }
            NodeExecutionInput::Loaded { task, result } => {
                if self
                    .tasks
                    .get(&task)
                    .is_some_and(|record| record.initial_creation.is_some())
                {
                    return Err(CoreError::IllegalFact);
                }
                self.loaded(task, result, Arc::new(Vec::new()), capacity, &mut step)?
            }
            NodeExecutionInput::LoadedTask {
                task,
                result,
                shape,
                initial_domains,
            } => {
                self.loaded_task(task, result, shape, initial_domains, capacity, &mut step)?;
            }
            NodeExecutionInput::Installed { task } => {
                if self
                    .tasks
                    .get(&task)
                    .is_some_and(|record| record.initial_creation.is_some())
                {
                    return Err(CoreError::IllegalFact);
                }
                self.validate_installation(task, &mut step)?;
                self.publish_installation(task, &mut step)?;
            }
            NodeExecutionInput::InstalledTask {
                split_progress,
                task,
                initial_queued,
            } => {
                self.installed_task(task, initial_queued, split_progress, &mut step)?;
            }
            NodeExecutionInput::Running { task } | NodeExecutionInput::Flushing { task } => {
                let target = if matches!(input, NodeExecutionInput::Running { .. }) {
                    TaskState::Running
                } else {
                    TaskState::Flushing
                };
                self.flush(task, &mut step)?;
                let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if !t.installed {
                    return Err(CoreError::IllegalFact);
                }
                if t.conclusion
                    .accepted
                    .as_ref()
                    .is_none_or(|v| matches!(v, TaskConclusion::Succeeded))
                {
                    match crate::lifecycle::classify_task_transition(t.state, target) {
                        crate::lifecycle::TaskTransition::Apply => {
                            t.state = target;
                            t.bump_version();
                            Self::publish(t, &mut step)?;
                        }
                        crate::lifecycle::TaskTransition::SameState => {}
                        _ => return Err(CoreError::IllegalFact),
                    }
                }
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::Proposal { task, proposal } => {
                let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if matches!(proposal.conclusion, TaskConclusion::Succeeded)
                    && (!t.actual_stopped || !t.output.responsibility_complete())
                {
                    return Err(CoreError::IllegalFact);
                }
                if let Some(source) = t.proposals.push(proposal) {
                    step.effects
                        .push(NodeExecutionEffect::DisposeSource { task, source });
                }
            }
            NodeExecutionInput::Adjudicate { task } => {
                self.flush(task, &mut step)?;
                self.try_finish_completion_intent(task, &mut step)?;
            }
            NodeExecutionInput::Settle { task, work } => {
                self.flush(task, &mut step)?;
                self.try_finish_completion_intent(task, &mut step)?;
                step.effects
                    .push(NodeExecutionEffect::SettlementBarrier { task, work });
            }
            NodeExecutionInput::Finish { task } => {
                self.flush(task, &mut step)?;
                self.finish_task(task, &mut step)?;
            }
            NodeExecutionInput::FinishWithOutput { task, output } => {
                self.flush(task, &mut step)?;
                let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                if let Some(facts) = output {
                    if !facts.responsibility_complete() {
                        return Err(CoreError::IllegalFact);
                    }
                    record.output = facts;
                }
                self.finish_task(task, &mut step)?;
            }
            NodeExecutionInput::Physical { task, fact } => {
                self.flush(task, &mut step)?;
                let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                let before = t.convergence.snapshot().version();
                match fact {
                    PhysicalFact::LoaderExited => t.loader_exited = true,
                    PhysicalFact::PreparationBodyExited => t.preparation_body_exited = true,
                    PhysicalFact::PreparationExited => {
                        t.preparation_exited = true;
                    }
                    PhysicalFact::ActualStopped => t.runtime_actual_stopped_received = true,
                    PhysicalFact::OutputReleased => {
                        t.convergence
                            .note_output_released()
                            .map_err(|_| CoreError::IllegalFact)?;
                        t.output_released = true;
                    }
                    PhysicalFact::ResourcesConverged => {
                        if !t.runtime_actual_stopped_received {
                            return Err(CoreError::IllegalFact);
                        }
                        t.runtime_resources_converged_received = true;
                    }
                    PhysicalFact::RootIdle => t.root_idle = true,
                    PhysicalFact::RootTransferredToNodeExecution => {
                        t.root_transferred = true;
                        t.convergence
                            .note_output_transferred()
                            .map_err(|_| CoreError::IllegalFact)?;
                    }
                    PhysicalFact::RootRetentionReleased => {
                        t.root_idle = true;
                        t.convergence
                            .note_output_released()
                            .map_err(|_| CoreError::IllegalFact)?;
                        t.output_released = true;
                    }
                }
                Self::apply_runtime_exit_receipts(
                    &mut self.producers,
                    &mut self.detail_deadlines,
                    now.saturating_add(self.config.info_max_age),
                    t,
                    &mut self.final_info,
                    before,
                    &mut step,
                )?;
                self.resume_initial_after_preparation_exit(task, &mut step)?;
                self.try_finish_completion_intent(task, &mut step)?;
                self.retire_if_ready(task, &mut step)?;
            }
            NodeExecutionInput::TaskExecutionCustodyRetired {
                task,
                payload,
                close_epoch,
            } => {
                self.note_task_custody_retired(task, payload, close_epoch, &mut step)?;
            }
            NodeExecutionInput::ExecutionCustodyRetired {
                node_execution,
                close_epoch,
            } => {
                if node_execution != self.identity || close_epoch != self.generation {
                    return Err(CoreError::WrongIdentity);
                }
                if self.state != NodeExecutionState::TerminalRetained
                    || !self.materialization_decided
                {
                    return Err(CoreError::IllegalFact);
                }
                self.custody_retired = true;
            }
            NodeExecutionInput::HostReleased => {
                if !self.host_releasing || self.unretired_tasks != 0 {
                    return Err(CoreError::IllegalFact);
                }
                self.host_releasing = false;
                self.state = NodeExecutionState::TerminalRetained;
                step.effects.push(NodeExecutionEffect::LocalHostReleased {
                    node_execution: self.identity,
                    close_epoch: self.generation,
                    abort_observation: match self.closing {
                        Some(NodeExecutionClose::Abort(origin)) => Some(origin),
                        _ => None,
                    },
                });
            }
            NodeExecutionInput::Tick => {
                while let Some((due, task)) = self.metric_deadlines.first().copied() {
                    if now < due {
                        break;
                    }
                    self.metric_deadlines.pop_first();
                    self.flush(task, &mut step)?;
                    let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
                    if !record.state.is_terminal() {
                        record.bump_version();
                        Self::publish_metrics(record, &mut step)?;
                        self.metric_due.insert(
                            task,
                            now.saturating_add(self.config.metric_publish_interval),
                        );
                    }
                    self.try_finish_completion_intent(task, &mut step)?;
                }
            }
        }

        // Resolve the affected domain journals before handing unrelated work to the host.
        while let Some(task) = self.runnable_task_domains.pop_first() {
            self.advance_task_domain_waiter(task, &mut step)?;
        }
        while self.node_execution_domain_runnable() {
            self.advance_node_execution_domain_waiter(&mut step)?;
        }
        self.settle_request_decisions(&mut step);
        self.expire_requests(&mut step);
        if self.closing.is_some()
            && self.materialization_decided
            && self.producers.is_empty()
            && self.filter_seal == FilterSeal::Open
            && self.pending_node_execution_update.is_none()
            && self.pending_task_updates.is_empty()
        {
            self.filter_seal = FilterSeal::Requested;
            step.effects.push(NodeExecutionEffect::SealRuntimeFilters {
                node_execution: self.identity,
            });
        }
        if matches!(
            self.state,
            NodeExecutionState::Aborting | NodeExecutionState::Releasing
        ) && self.filter_seal == FilterSeal::Sealed
            && self.scheduled_closes == 0
            && self.unretired_tasks == 0
            && !self.host_releasing
            && self.pending_node_execution_update.is_none()
            && self.node_execution_domain_comparison.is_none()
            && self.node_execution_domain_waiters.is_empty()
        {
            self.host_releasing = true;
            step.effects.push(NodeExecutionEffect::ReleaseHost {
                node_execution: self.identity,
                generation: self.generation,
            });
        }
        self.finish_compaction(&mut step);
        Ok(step)
    }
    fn handle_command(
        &mut self,
        _now: MonotonicInstant,
        request: NonZeroU64,
        mut command: NodeExecutionCommand,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if let NodeExecutionCommand::Subscribe { generation, .. } = &command
            && *generation <= self.last_generation
        {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::InvalidStateOrRequest,
                )),
            );
            return Ok(());
        }

        // Waiting is not a business read, including after Task/NodeExecution
        // compaction. Only a validated continuation may select that read.
        if let NodeExecutionCommand::AwaitTaskReadSeal { task, command } = command {
            if let Some(outcome) = answers::AnswerView::from_live(self).task_read_refusal(task)? {
                step.reply(
                    request,
                    NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
                );
            } else {
                self.replies.await_task_read(request, command)?;
            }
            return Ok(());
        }
        if self.state == NodeExecutionState::TerminalRetained {
            if let NodeExecutionCommand::Cancel { task, .. }
            | NodeExecutionCommand::GetFinalInfo { task, .. }
            | NodeExecutionCommand::GetDynamicFilters { task, .. } = &command
                && self.tasks.contains_key(task)
            {
                if !self.task_request_cut(request, *task, step)? {
                    return Ok(());
                }
                self.try_finish_completion_intent(*task, step)?;
            }
            answers::AnswerView::from_live(self)
                .terminal_command(request, &mut command)?
                .emit(request, step);
            return Ok(());
        }
        if let Some(answer) =
            answers::AnswerView::from_live(self).decided_task_command(request, &command)?
        {
            answer.emit(request, step);
            return Ok(());
        }
        match command {
            NodeExecutionCommand::AwaitTaskReadSeal { .. } => {
                unreachable!("registered before read dispatch")
            }
            NodeExecutionCommand::Cancel { task, reason } => {
                if self.task_request_cut(request, task, step)? {
                    let record = self.tasks.get_mut(&task).expect("cut located task");
                    if !record.state.is_terminal() {
                        record.proposals.push(Proposal {
                            conclusion: TaskConclusion::Terminated(TerminationDetail::Canceled(
                                reason,
                            )),
                            evidence: None,
                            source: None,
                            diagnostic: None,
                        });
                        self.flush(task, step)?;
                        self.try_finish_completion_intent(task, step)?;
                    }
                    step.reply(
                        request,
                        NodeExecutionReplyBody::Task {
                            outcome: OperationOutcome::Accepted,
                            status: Arc::new(self.tasks[&task].published.clone()),
                        },
                    );
                }
            }
            NodeExecutionCommand::UpdateTask {
                task,
                payload,
                updates,
            } => self.update_task(request, task, payload, updates, step)?,
            NodeExecutionCommand::UpdateNodeExecution { payload, update } => {
                self.update_node_execution(request, payload, update, step)?
            }
            NodeExecutionCommand::GetFinalInfo { task, stop_version } => {
                if self.task_request_cut(request, task, step)? {
                    self.try_finish_completion_intent(task, step)?;
                    step.reply(
                        request,
                        crate::retention::FrozenFinalTaskInfo::answer(
                            self.final_info.get(&task),
                            stop_version,
                        ),
                    );
                }
            }
            NodeExecutionCommand::GetDynamicFilters { task, acknowledged } => {
                if self.task_request_cut(request, task, step)? {
                    self.try_finish_completion_intent(task, step)?;
                    if let Some((version, payload)) = self
                        .dynamic_filters
                        .get(&task)
                        .filter(|_| self.tasks[&task].phase != CreationPhase::Retained)
                    {
                        step.effects.push(NodeExecutionEffect::PrepareReadPayload {
                            request,
                            task,
                            version: *version,
                            payload: *payload,
                        });
                        step.reply(
                            request,
                            NodeExecutionReplyBody::ReadPayload {
                                version: *version,
                                payload: *payload,
                                outcome: if acknowledged.is_none_or(|ack| ack < *version) {
                                    OperationOutcome::Accepted
                                } else {
                                    OperationOutcome::Idempotent
                                },
                            },
                        );
                    } else {
                        step.reply(
                            request,
                            NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                                OperationOutcome::Idempotent,
                            )),
                        );
                    }
                }
            }
            NodeExecutionCommand::Subscribe {
                generation,
                resume_revision,
            } => {
                if generation == 0 {
                    step.reply(
                        request,
                        NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                            OperationOutcome::InvalidStateOrRequest,
                        )),
                    );
                } else {
                    step.effects.push(NodeExecutionEffect::Subscribe {
                        request,
                        generation,
                        resume_revision,
                    });
                    // Intake commits only this original R. Catch-up coverage
                    // and revision validation belong to ObservationSource.
                    step.reply(
                        request,
                        NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                            OperationOutcome::Accepted,
                        )),
                    );
                }
            }
            NodeExecutionCommand::Create { task, payload } => {
                self.create(request, task, payload, step)?
            }
            NodeExecutionCommand::InspectCreation { task } => {
                self.inspect_creation(request, task, step)?
            }
            NodeExecutionCommand::InspectTaskUpdate { task } => {
                let outcome =
                    answers::AnswerView::from_live(self).inspect_task_update_outcome(task)?;
                step.reply(
                    request,
                    NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
                );
            }
            NodeExecutionCommand::Abort { cause } => self.begin_abort(
                Some(request),
                NodeExecutionAbortOrigin::RequestOrPolicy { cause },
                step,
            )?,
            NodeExecutionCommand::Release => {
                let first = self.closing.is_none();
                if first {
                    self.begin_close(NodeExecutionClose::Release, step)?;
                }
                step.reply(
                    request,
                    self.release_reply(if first {
                        novarocks_execution_types::ReleaseOutcome::Released
                    } else {
                        novarocks_execution_types::ReleaseOutcome::AlreadyTerminal
                    }),
                );
            }
        }
        Ok(())
    }
    fn compose(task: &TaskRecord) -> Result<TaskStatus, CoreError> {
        task.compose_status()
    }
    fn record_operator_stats(
        record: &mut TaskRecord,
        snapshot: TerminalStatistics,
    ) -> Result<(), CoreError> {
        if !record.state.is_terminal() && !record.statistics_sealed {
            if !record.accepted() || snapshot.statistics.len() > FINAL_TASK_INFO_MAX_OPERATORS {
                return Err(CoreError::IllegalFact);
            }
            record.operator_stats_truncated |= snapshot.truncated;
            record.operator_stats = snapshot.statistics;
        }
        Ok(())
    }
    fn publish_metrics(
        record: &mut TaskRecord,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        record.adopt_execution_sample();
        let snapshot = Self::compose(record)?;
        record.published = snapshot.clone();
        step.effects.push(NodeExecutionEffect::PublishMetrics {
            task: record.identity,
            version: record.version,
            facts: record.resources,
            writer: record.writer,
            snapshot,
        });
        Ok(())
    }
    fn publish(task: &mut TaskRecord, step: &mut NodeExecutionStep) -> Result<(), CoreError> {
        if !task.accepted() {
            return Err(CoreError::IllegalFact);
        }
        task.adopt_execution_sample();
        let snapshot = Self::compose(task)?;
        task.published = snapshot.clone();
        step.effects.push(NodeExecutionEffect::PublishTask {
            task: task.identity,
            version: task.version,
            state: task.state,
            installed: task.installed,
            snapshot,
            convergence: task.convergence.snapshot(),
        });
        Ok(())
    }
    fn node_execution_acknowledgement(
        &self,
        outcome: OperationOutcome,
    ) -> NodeExecutionAcknowledgement {
        answers::AnswerView::from_live(self).acknowledgement(outcome)
    }
    fn header_acknowledgement(&self, outcome: OperationOutcome) -> NodeExecutionAcknowledgement {
        answers::AnswerView::from_live(self).header_acknowledgement(outcome)
    }
    fn release_reply(
        &self,
        release: novarocks_execution_types::ReleaseOutcome,
    ) -> NodeExecutionReplyBody {
        answers::AnswerView::from_live(self).release(release)
    }
    fn closed_outcome(&self) -> OperationOutcome {
        answers::AnswerView::from_live(self).closed_outcome()
    }
    /// Preserve Create's exact identity/entity priority for the business and
    /// read-only entries. A closed NodeExecution still owes existing Task replays.
    fn replay_creation(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<bool, CoreError> {
        if task.verify_node_execution(self.identity).is_err() {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::IdentityMismatch,
                )),
            );
            return Ok(true);
        }
        if let Some(t) = self.tasks.get_mut(&task) {
            if t.phase == CreationPhase::Loading {
                t.waiting_replies.insert(request);
            } else if let Some(refusal) = &t.creation_refusal {
                Self::refusal_reply(request, refusal.clone(), step);
            } else {
                let body = if t
                    .pending_reply_outcome
                    .is_some_and(|outcome| outcome != OperationOutcome::Accepted)
                {
                    Self::creation_reply_body(t)
                } else {
                    NodeExecutionReplyBody::Create {
                        outcome: OperationOutcome::Idempotent,
                        receipt: Arc::new(
                            novarocks_execution_types::CreateTaskReceipt::from_shared(
                                t.identity,
                                t.initial_domain_receipts.clone(),
                                t.published.clone(),
                            ),
                        ),
                    }
                };
                step.reply(request, body);
            }
            return Ok(true);
        }
        Ok(false)
    }
    fn inspect_creation(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if self.replay_creation(request, task, step)? {
            return Ok(());
        }
        let outcome = if matches!(
            self.state,
            NodeExecutionState::Active | NodeExecutionState::Establishing
        ) {
            OperationOutcome::NotReady
        } else {
            self.closed_outcome()
        };
        step.reply(
            request,
            NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
        );
        Ok(())
    }
    fn create(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        payload: PayloadId,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if self.replay_creation(request, task, step)? {
            return Ok(());
        }
        let rejection = if self.state != NodeExecutionState::Active {
            Some(if self.state == NodeExecutionState::Establishing {
                OperationOutcome::NotReady
            } else {
                self.closed_outcome()
            })
        } else {
            None
        };
        if let Some(outcome) = rejection {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
            );
            return Ok(());
        }
        self.tasks.insert(
            task,
            TaskRecord::loading(task, payload, request, self.generation),
        );
        self.unretired_tasks += 1;
        step.effects
            .push(NodeExecutionEffect::LoadInput { task, payload });
        Ok(())
    }
    fn loaded(
        &mut self,
        task: TaskIdentity,
        result: Result<CreationCost, AdmissionRefusal>,
        initial_progressions: Arc<Vec<DomainProgression>>,
        capacity: &mut impl AdmissionPort,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.flush(task, step)?;
        let t = self.tasks.get(&task).ok_or(CoreError::UnknownTask)?;
        if t.phase != CreationPhase::Loading {
            return Err(CoreError::IllegalFact);
        }
        let cost = result.and_then(|c| {
            c.preparation_bytes().ok_or(AdmissionRefusal::Verdict(
                OperationOutcome::ResourceExhausted,
            ))
        });
        let measured_bytes = cost.as_ref().ok().copied();
        let reserved = if self.state != NodeExecutionState::Active {
            Err(AdmissionRefusal::Verdict(self.closed_outcome()))
        } else {
            cost.and_then(|bytes| {
                capacity.try_reserve(AdmissionNeed::Preparation {
                    node_execution: self.identity,
                    task,
                    generation: self.generation,
                    bytes,
                })
            })
        };
        let t = self.tasks.get_mut(&task).expect("checked task");
        let outcome = match reserved {
            Ok(reservation) => {
                t.phase = CreationPhase::Accepted;
                t.preparation_reservation = Some(reservation);
                self.producers.insert(task);
                OperationOutcome::Accepted
            }
            Err(refusal) => {
                let outcome = refusal.outcome();
                t.creation_refusal = Some(refusal);
                t.phase = CreationPhase::Rejected;
                // The decision survives RPC timeout/removal. Its original
                // loader child still owns opaque input and must really Drop
                // before the independent LoaderExited author can publish.
                step.effects.push(NodeExecutionEffect::DisposeLoadedInput {
                    task,
                    payload: t.payload,
                });
                // No preparation/runtime holder was ever admitted. Only the
                // original loader/captures still owe a real exit fact.
                t.preparation_body_exited = true;
                t.preparation_exited = true;
                t.actual_stopped = true;
                t.output_released = true;
                t.resources_converged = true;
                t.root_idle = true;
                t.runtime_actual_stopped_received = true;
                t.runtime_resources_converged_received = true;
                t.convergence
                    .note_actual_stopped()
                    .map_err(|_| CoreError::IllegalFact)?;
                t.convergence
                    .note_output_released()
                    .map_err(|_| CoreError::IllegalFact)?;
                t.convergence
                    .note_resources_converged()
                    .map_err(|_| CoreError::IllegalFact)?;
                t.convergence
                    .note_conclusion_stable()
                    .map_err(|_| CoreError::IllegalFact)?;
                outcome
            }
        };
        t.pending_reply_outcome = Some(outcome);
        t.creation_decided_at = Some(self.now);
        if outcome == OperationOutcome::Accepted {
            Self::publish(t, step)?;
            // The runtime must bind this action's started dependency to the
            // preceding publication's actual commit/completion evidence.
            // The same batch transfers its actual Accepted reservation.
            // Initial-domain classification may finish later; the original
            // queued holder parks until that neutral plan is ready.
            step.effects.push(NodeExecutionEffect::EnqueuePreparation {
                measured_bytes: measured_bytes.expect("Accepted with a measured input"),
                task,
                payload: t.payload,
                reservation: t
                    .preparation_reservation
                    .expect("accepted preparation reservation"),
                initial_progressions,
                initial_pending: t.initial_creation.is_some(),
            });
        }
        t.creation_reply = Some(Arc::new(match &t.creation_refusal {
            Some(AdmissionRefusal::Domain(outcome, failure)) => {
                NodeExecutionReplyBody::Domain(DomainRefusal {
                    outcome: *outcome,
                    failure: failure.clone(),
                })
            }
            _ if outcome == OperationOutcome::Accepted => NodeExecutionReplyBody::Create {
                outcome,
                receipt: Arc::new(novarocks_execution_types::CreateTaskReceipt::from_shared(
                    t.identity,
                    t.initial_domain_receipts.clone(),
                    t.published.clone(),
                )),
            },
            _ => NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
        }));
        self.reply_creation(task, step)?;
        self.retire_if_ready(task, step)?;
        Ok(())
    }
    fn refusal_reply(request: NonZeroU64, refusal: AdmissionRefusal, step: &mut NodeExecutionStep) {
        match refusal {
            AdmissionRefusal::Verdict(outcome) => step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
            ),
            AdmissionRefusal::Domain(outcome, failure) => step.reply(
                request,
                NodeExecutionReplyBody::Domain(DomainRefusal { outcome, failure }),
            ),
        }
    }
    fn reply_creation(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        t.pending_reply_outcome.ok_or(CoreError::IllegalFact)?;
        let decided_at = t.creation_decided_at.ok_or(CoreError::IllegalFact)?;
        let waiting = std::mem::take(&mut t.waiting_replies);
        let body = Arc::new(Self::creation_reply_body(t));
        for token in waiting {
            self.complete_request_at(token, body.clone(), decided_at, step);
        }
        Ok(())
    }
    fn creation_reply_body(task: &TaskRecord) -> NodeExecutionReplyBody {
        task.creation_reply
            .as_deref()
            .expect("original complete entity Create decision")
            .clone()
    }
    fn retire_if_ready(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if t.phase != CreationPhase::Retained
            && t.retirement_ready()
            && !self.pending_task_updates.contains_key(&task)
            && !self.task_domain_waiters.contains_key(&task)
            && t.initial_creation.is_none()
            && t.scheduled_close_generation.is_none()
        {
            t.convergence.retire().map_err(|_| CoreError::IllegalFact)?;
            t.phase = CreationPhase::Retained;
            self.unretired_tasks -= 1;
            step.effects.push(NodeExecutionEffect::RetireTask {
                task,
                close_epoch: t.applied_close_generation,
                never_accepted: !t.accepted(),
                payload: t.payload,
                state: t.state,
                preparation: t.preparation_reservation,
                convergence: t.convergence.snapshot(),
            });
        }
        Ok(())
    }
    /// A single original completion intent has no admission or conclusion
    /// authority of its own. Try it only after the causal prefix was flushed
    /// and after applying each independent stop/output/publication-hold fact.
    fn try_finish_completion_intent(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if record.state.is_terminal() {
            record.completion_success_pending = false;
            record.completion_termination_generation = None;
            return Ok(());
        }
        if let Some(generation) = record.completion_termination_generation {
            if generation != self.generation || self.closing.is_none() {
                return Err(CoreError::WrongIdentity);
            }
            if record.applied_close_generation != generation {
                return Ok(());
            }
            if !matches!(
                record.conclusion.accepted,
                Some(TaskConclusion::Terminated(_))
            ) {
                return Err(CoreError::IllegalFact);
            }
            // Only the original applied close can resume this observation.
            // CompletionExited may arrive first, but grants no success intent.
            return self.finish_task(task, step);
        }
        if !record.completion_success_pending || !record.actual_stopped {
            return Ok(());
        }
        if !matches!(
            record.conclusion.accepted,
            Some(TaskConclusion::Terminated(_))
        ) {
            if !record.output.responsibility_complete() {
                return Ok(());
            }
            // The same strict preconditions as a direct Succeeded proposal
            // apply. This is the original intent's first legal handoff, not a
            // success accepted before physical stop and applied retroactively.
            record.proposals.push(Proposal {
                conclusion: TaskConclusion::Succeeded,
                evidence: None,
                source: None,
                diagnostic: None,
            });
            self.flush(task, step)?;
        }
        // A winning cancellation/failure is completed as itself. In
        // particular a stopped canceled root need not finish producing output
        // merely to settle a successful-production intent that lost the race.
        self.finish_task(task, step)
    }
    fn finish_task(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        let accepted = record
            .conclusion
            .accepted
            .as_ref()
            .ok_or(CoreError::IllegalFact)?;
        let normal_cancellation = matches!(
            accepted,
            TaskConclusion::Terminated(TerminationDetail::Canceled(_))
        );
        if matches!(accepted, TaskConclusion::Succeeded)
            && (!record.actual_stopped || !record.output.responsibility_complete())
        {
            return Err(CoreError::IllegalFact);
        }
        if !record.state.is_terminal() {
            if record.version == u64::MAX {
                return Err(CoreError::VersionExhausted);
            }
            record.state = terminal_state(accepted);
            record.conclusion.sealed = true;
            record
                .convergence
                .note_conclusion_stable()
                .map_err(|_| CoreError::IllegalFact)?;
            record.bump_version();
            let normally_stopped = record.installed
                && record.normal_close_validated
                && self.state != NodeExecutionState::Aborting
                && matches!(
                    self.state,
                    NodeExecutionState::Active | NodeExecutionState::Releasing
                )
                && (record.state == TaskState::Finished
                    || (record.state == TaskState::Canceled && normal_cancellation));
            Self::publish(record, step)?;
            step.effects
                .push(NodeExecutionEffect::FinalizeTaskExecution {
                    task,
                    normally_stopped,
                });
        }
        record.completion_success_pending = false;
        record.completion_termination_generation = None;
        self.retire_if_ready(task, step)
    }
    fn flush(&mut self, task: TaskIdentity, step: &mut NodeExecutionStep) -> Result<(), CoreError> {
        let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        let summary = std::mem::take(&mut t.proposals);
        self.consume_summary(task, summary, step)
    }
    fn consume_summary(
        &mut self,
        task: TaskIdentity,
        summary: ProposalSummary,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        if !t.accepted() {
            return if summary.is_empty() {
                Ok(())
            } else {
                Err(CoreError::IllegalFact)
            };
        }
        if let Some(publication) = adjudicate(summary, &mut t.conclusion, &mut t.diagnostics) {
            if matches!(publication.conclusion, TaskConclusion::Succeeded)
                && (!t.actual_stopped || !t.output.responsibility_complete())
            {
                return Err(CoreError::IllegalFact);
            }
            if matches!(
                publication.conclusion,
                TaskConclusion::Terminated(TerminationDetail::Failed(_))
            ) && publication.source.is_none()
            {
                return Err(CoreError::IllegalFact);
            }
            if publication.changed {
                step.effects.push(NodeExecutionEffect::PublishConclusion {
                    task,
                    generation: publication.generation,
                    conclusion: publication.conclusion.clone(),
                    source: publication.source,
                });
            }
            for source in publication.released {
                step.effects
                    .push(NodeExecutionEffect::DisposeSource { task, source });
            }
            if let Some(state) = terminating_state(&publication.conclusion)
                && publication.changed
                && !t.state.is_terminal()
            {
                t.state = state;
                t.bump_version();
                Self::publish(t, step)?;
                if !t.stop_effect_issued {
                    t.stop_effect_issued = true;
                    step.effects.push(NodeExecutionEffect::StopTask {
                        task,
                        generation: self.generation,
                    });
                }
            }
        }
        Ok(())
    }
    fn begin_abort(
        &mut self,
        request: Option<NonZeroU64>,
        origin: NodeExecutionAbortOrigin,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let first = self.closing.is_none();
        if first {
            self.begin_close(NodeExecutionClose::Abort(origin), step)?;
        }
        if let Some(token) = request {
            let outcome = if first {
                OperationOutcome::Accepted
            } else {
                OperationOutcome::NodeExecutionTerminalReceipt
            };
            step.reply(
                token,
                NodeExecutionReplyBody::NodeExecution(self.node_execution_acknowledgement(outcome)),
            );
        }
        Ok(())
    }
    fn begin_close(
        &mut self,
        close: NodeExecutionClose,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        use novarocks_execution_types::root_lifetime::RootRetentionClose;
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or(CoreError::CloseEpochExhausted)?;
        self.closing = Some(close);
        self.retention_origin = Some(crate::retention::RetentionOrigin::new(
            self.now,
            self.config.info_max_age,
        ));
        self.unobserved_since = None;
        self.state = match close {
            NodeExecutionClose::Release => NodeExecutionState::Releasing,
            NodeExecutionClose::Abort(_) => NodeExecutionState::Aborting,
        };
        step.effects
            .push(NodeExecutionEffect::CloseExternalAdmission {
                node_execution: self.identity,
                generation: self.generation,
                close,
            });
        step.effects.push(NodeExecutionEffect::SealRoot {
            node_execution: self.identity,
            generation: self.generation,
            reason: match close {
                NodeExecutionClose::Release => RootRetentionClose::NodeExecutionReleased,
                NodeExecutionClose::Abort(NodeExecutionAbortOrigin::LocalAbandonment) => {
                    RootRetentionClose::Abandoned
                }
                NodeExecutionClose::Abort(_) => RootRetentionClose::NodeExecutionAborted,
            },
        });
        for (&task, record) in &mut self.tasks {
            if record.state.is_terminal()
                || matches!(
                    record.phase,
                    CreationPhase::Retained | CreationPhase::Rejected
                )
            {
                continue;
            }
            record.scheduled_close_generation = Some(self.generation);
            self.scheduled_closes += 1;
            step.effects.push(NodeExecutionEffect::ApplyTaskClose {
                task,
                generation: self.generation,
                intent: close.intent(),
            });
        }
        step.effects.push(NodeExecutionEffect::CloseFanoutPrepared {
            node_execution: self.identity,
            generation: self.generation,
            reason: close.abort_cause(),
            targets: self.scheduled_closes,
        });
        Ok(())
    }
    fn apply_close_to(
        &mut self,
        task: TaskIdentity,
        generation: NonZeroU64,
        intent: TaskCloseIntent,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let t = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;

        if t.applied_close_generation == generation {
            return Ok(());
        }
        if t.scheduled_close_generation.take() != Some(generation) {
            return Err(CoreError::WrongIdentity);
        }
        t.applied_close_generation = generation;
        self.scheduled_closes = self
            .scheduled_closes
            .checked_sub(1)
            .ok_or(CoreError::IllegalFact)?;
        let conclusion = TaskConclusion::Terminated(match intent {
            TaskCloseIntent::Release => {
                TerminationDetail::Canceled(CancelReason::UpstreamNoLongerNeeded)
            }
            TaskCloseIntent::Abort(cause) => TerminationDetail::Aborted(cause),
        });

        if !t.accepted() {
            // Unaccepted loading owns no public Task conclusion or runtime exit.
            if !t.loader_exited {
                step.effects
                    .push(NodeExecutionEffect::CancelLoader { task, generation });
            }
        } else {
            let proposal = Proposal {
                conclusion,
                evidence: None,
                source: None,
                diagnostic: None,
            };
            if let Some(source) = t.proposals.push(proposal) {
                step.effects
                    .push(NodeExecutionEffect::DisposeSource { task, source });
            }
            self.flush(task, step)?;
        }
        Ok(())
    }
    fn task_request_cut(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<bool, CoreError> {
        let outcome = if task.verify_node_execution(self.identity).is_err() {
            Some(OperationOutcome::IdentityMismatch)
        } else if !self.tasks.contains_key(&task) {
            Some(TaskControlRefusal::NotOwned.outcome())
        } else {
            None
        };
        if let Some(outcome) = outcome {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome)),
            );
            return Ok(false);
        }
        self.flush(task, step)?;
        if !self.tasks[&task].accepted() {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::InvalidStateOrRequest,
                )),
            );
            return Ok(false);
        }
        Ok(true)
    }
    fn update_task(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        payload: PayloadId,
        updates: Vec<TaskDomainInput>,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if !matches!(self.state, NodeExecutionState::Active) {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(self.closed_outcome())),
            );
            step.effects
                .push(NodeExecutionEffect::DomainRequestCompleted {
                    request,
                    payload,
                    task: Some(task),
                });
            return Ok(());
        }
        if !self.task_request_cut(request, task, step)? {
            step.effects
                .push(NodeExecutionEffect::DomainRequestCompleted {
                    request,
                    payload,
                    task: Some(task),
                });
            return Ok(());
        }
        self.try_finish_completion_intent(task, step)?;
        if self.tasks[&task].state.is_terminal() {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::TerminalRejected,
                )),
            );
            step.effects
                .push(NodeExecutionEffect::DomainRequestCompleted {
                    request,
                    payload,
                    task: Some(task),
                });
            return Ok(());
        }
        if self.pending_task_updates.contains_key(&task)
            || self.tasks[&task].initial_creation.is_some()
            || self.task_domain_waiters.contains_key(&task)
        {
            self.task_domain_waiters.entry(task).or_default().push_back(
                domain_waiters::TaskDomainWaiter::Request {
                    request,
                    payload,
                    updates,
                },
            );
            step.effects.push(NodeExecutionEffect::WaitTaskDomain {
                request,
                task,
                payload,
            });
            self.refresh_task_domain_waiter(task);
            return Ok(());
        }
        self.start_task_domain(request, task, payload, updates, step)
    }
    fn start_task_domain(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        payload: PayloadId,
        updates: Vec<TaskDomainInput>,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let Some(domains) = self.task_domains.remove(&task) else {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::InvalidStateOrRequest,
                )),
            );
            step.effects
                .push(NodeExecutionEffect::DomainRequestCompleted {
                    request,
                    payload,
                    task: Some(task),
                });
            return Ok(());
        };

        let record = &self.tasks[&task];
        let refusal = if record.state.is_terminal() || record.conclusion.accepted.is_some() {
            Some(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::TerminalRejected,
            )))
        } else if self.state != NodeExecutionState::Active {
            Some(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                self.closed_outcome(),
            )))
        } else {
            None
        };
        let mut transaction = crate::domain::TaskDomainTransaction::new(domains, updates);
        let refusal = if let Some(blocked) = refusal {
            blocked
        } else {
            match transaction.project() {
                Ok(()) => {
                    step.effects.push(NodeExecutionEffect::ApplyTaskDomains {
                        request,
                        task,
                        payload,
                        progressions: transaction.progressions(),
                    });
                    self.pending_task_updates.insert(
                        task,
                        PendingTaskUpdate {
                            request,
                            payload,
                            transaction,
                        },
                    );
                    return Ok(());
                }
                Err(conflict) => NodeExecutionReplyBody::Domain(DomainRefusal::policy(conflict)),
            }
        };
        self.task_domains.insert(task, transaction.rollback());
        step.reply(request, refusal);
        self.complete_task_domain_source(task, request, payload);
        step.effects
            .push(NodeExecutionEffect::WakeTaskDomains { task });
        Ok(())
    }

    fn task_update_applied(
        &mut self,
        request: NonZeroU64,
        task: TaskIdentity,
        result: Result<Vec<Option<u64>>, TaskUpdateRefusal>,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        self.flush(task, step)?;
        self.try_finish_completion_intent(task, step)?;
        let pending = self
            .pending_task_updates
            .get(&task)
            .ok_or(CoreError::IllegalFact)?;
        if pending.request != request {
            return Err(CoreError::WrongIdentity);
        }
        if matches!(result, Err(TaskUpdateRefusal::Terminal))
            && !self.tasks[&task].state.is_terminal()
        {
            return Err(CoreError::IllegalFact);
        }
        if result
            .as_ref()
            .is_ok_and(|q| !pending.transaction.can_commit(q))
        {
            return Err(CoreError::IllegalFact);
        }
        let original = self
            .pending_task_updates
            .remove(&task)
            .expect("validated update");
        let (domains, body) = match result {
            Ok(queued) => {
                let (domains, receipts, applied) = original.transaction.commit(queued);
                let outcome = if applied {
                    OperationOutcome::Accepted
                } else {
                    OperationOutcome::Idempotent
                };
                (
                    domains,
                    NodeExecutionReplyBody::TaskDomain {
                        outcome,
                        receipts: Arc::new(receipts),
                    },
                )
            }
            Err(TaskUpdateRefusal::Terminal) => (
                original.transaction.rollback(),
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::TerminalRejected,
                )),
            ),
            Err(TaskUpdateRefusal::Domain(failure)) => (
                original.transaction.rollback(),
                NodeExecutionReplyBody::Domain(*failure),
            ),
        };
        self.task_domains.insert(task, domains);
        step.reply(request, body);
        self.complete_task_domain_source(task, request, original.payload);
        step.effects
            .push(NodeExecutionEffect::WakeTaskDomains { task });
        Ok(())
    }

    fn probe_header(
        &self,
        candidate: HeaderReplayRequest,
        comparison: Option<HeaderCredentialComparison>,
    ) -> Result<HeaderReplayResult, CoreError> {
        if self
            .retention_origin
            .is_some_and(|origin| origin.has_expired(self.now))
        {
            return Ok(HeaderReplayResult::Decided(
                self.header_acknowledgement(OperationOutcome::Gone),
            ));
        }
        // A retained acknowledgement still belongs to the original subject.
        // After expiry the retirement fence above wins over every replay.
        if candidate.semantics.identity != self.header.semantics.identity {
            return Ok(HeaderReplayResult::Decided(
                self.header_acknowledgement(OperationOutcome::NodeExecutionConflict),
            ));
        }
        match self.state {
            NodeExecutionState::TerminalRetained
            | NodeExecutionState::Aborting
            | NodeExecutionState::Releasing => {
                return Ok(HeaderReplayResult::Decided(self.header_acknowledgement(
                    OperationOutcome::NodeExecutionTerminalReceipt,
                )));
            }
            NodeExecutionState::Establishing | NodeExecutionState::Active => {}
            _ => return Err(CoreError::IllegalFact),
        }
        if candidate.request.operation != self.header.operation
            || candidate.semantics != self.header.semantics
        {
            return Ok(HeaderReplayResult::Decided(
                self.header_acknowledgement(OperationOutcome::NodeExecutionConflict),
            ));
        }
        // A new carrier's payload identity is not part of entity equality.
        if self.state == NodeExecutionState::Establishing {
            return Ok(HeaderReplayResult::AwaitMaterialization);
        }
        let current = self
            .node_execution_domains
            .credential()
            .ok_or(CoreError::IllegalFact)?;
        let Some(comparison) = comparison.filter(|fact| fact.current == current) else {
            return Ok(HeaderReplayResult::CompareCredential { expected: current });
        };
        Ok(HeaderReplayResult::Decided(self.header_acknowledgement(
            if candidate.semantics.credential_domain_id == current.credential_domain_id
                && candidate.semantics.credential_epoch == current.epoch
                && comparison.same_material
            {
                OperationOutcome::Idempotent
            } else {
                OperationOutcome::NodeExecutionConflict
            },
        )))
    }
    fn update_node_execution(
        &mut self,
        request: NonZeroU64,
        payload: PayloadId,
        update: NodeExecutionDomainInput,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if !matches!(self.state, NodeExecutionState::Active) {
            step.reply(
                request,
                NodeExecutionReplyBody::Verdict(RequestResult::Outcome(self.closed_outcome())),
            );
            step.effects
                .push(NodeExecutionEffect::DomainRequestCompleted {
                    request,
                    payload,
                    task: None,
                });
            return Ok(());
        }
        if self.pending_node_execution_update.is_some()
            || self.node_execution_domain_comparison.is_some()
            || !self.node_execution_domain_waiters.is_empty()
        {
            self.node_execution_domain_waiters.push_back(
                domain_waiters::NodeExecutionDomainWaiter {
                    request,
                    payload,
                    update,
                },
            );
            step.effects
                .push(NodeExecutionEffect::WaitNodeExecutionDomain { request, payload });
            return Ok(());
        }
        self.start_node_execution_domain(request, payload, update, step)
    }
    fn start_node_execution_domain(
        &mut self,
        request: NonZeroU64,
        payload: PayloadId,
        update: NodeExecutionDomainInput,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        if self.recompare_node_execution_credential(request, payload, update, step)? {
            return Ok(());
        }
        let mut domains = self.node_execution_domains.clone();
        let progression = match domains.apply(update) {
            Ok(value) => value,
            Err(conflict) => {
                step.reply(
                    request,
                    NodeExecutionReplyBody::Domain(DomainRefusal::policy(conflict)),
                );
                step.effects
                    .push(NodeExecutionEffect::DomainRequestCompleted {
                        request,
                        payload,
                        task: None,
                    });
                return Ok(());
            }
        };
        self.pending_node_execution_update = Some(PendingNodeExecutionUpdate {
            request,
            payload,
            domains,
            update,
            progression,
        });
        step.effects
            .push(NodeExecutionEffect::ApplyNodeExecutionDomain {
                request,
                payload,
                progression,
            });
        Ok(())
    }
    fn root_end_acknowledged(
        &mut self,
        task: TaskIdentity,
        step: &mut NodeExecutionStep,
    ) -> Result<NodeExecutionReplyBody, CoreError> {
        if task.verify_node_execution(self.identity).is_err() {
            return Ok(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::IdentityMismatch,
            )));
        }
        // The original terminal publication remains immutable on a late Root ACK.
        if let Some(record) = self.decided_tasks.get(&task) {
            return Ok(NodeExecutionReplyBody::RootDrain(
                RootDrainVerdict::AlreadyTerminal(record.status.state()),
            ));
        }
        if !self.tasks.contains_key(&task) {
            return Ok(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::InvalidStateOrRequest,
            )));
        }
        self.flush(task, step)?;
        if !self.tasks[&task].accepted() {
            return Ok(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::InvalidStateOrRequest,
            )));
        }
        let record = self.tasks.get_mut(&task).expect("located root");
        let result = match crate::lifecycle::classify_root_drain(record.state) {
            crate::lifecycle::RootDrainAction::Illegal => RootDrainVerdict::Illegal,
            crate::lifecycle::RootDrainAction::AlreadyTerminal => {
                record.output = TaskOutputFacts::new(true);
                RootDrainVerdict::AlreadyTerminal(record.state)
            }
            crate::lifecycle::RootDrainAction::Finish
            | crate::lifecycle::RootDrainAction::RecordOnly => {
                if record.version == u64::MAX {
                    RootDrainVerdict::VersionExhausted
                } else {
                    record.output = TaskOutputFacts::new(true);
                    let before = record.version;
                    self.try_finish_completion_intent(task, step)?;
                    let record = self.tasks.get_mut(&task).expect("located root");
                    // A finished completion intent already published this
                    // exact output fact with the final status. Otherwise
                    // retain the existing output-only publication behavior.
                    if record.version == before {
                        record.bump_version();
                        Self::publish(record, step)?;
                    }
                    RootDrainVerdict::Published(record.version)
                }
            }
        };
        self.retire_if_ready(task, step)?;
        Ok(NodeExecutionReplyBody::RootDrain(result))
    }
    fn apply_runtime_exit_receipts(
        producers: &mut BTreeSet<TaskIdentity>,
        detail_deadlines: &mut BTreeSet<(MonotonicInstant, TaskIdentity)>,
        expires_at: MonotonicInstant,
        task: &mut TaskRecord,
        final_info: &mut BTreeMap<TaskIdentity, crate::retention::FrozenFinalTaskInfo>,
        before: u64,
        step: &mut NodeExecutionStep,
    ) -> Result<(), CoreError> {
        let was_actually_stopped = task.convergence.snapshot().actual_stopped();
        let runtime_unheld = !task.preparation_exit_holds.iter().any(|held| *held);
        if runtime_unheld && task.runtime_actual_stopped_received {
            // A stop with no measured sample leaves every counter unknown.
            let counters = task.final_execution_counters.unwrap_or_default();
            task.convergence
                .note_actual_stopped_with_counters(counters)
                .map_err(|_| CoreError::IllegalFact)?;
            task.actual_stopped = true;
        }
        if runtime_unheld && task.runtime_resources_converged_received {
            task.convergence
                .note_resources_converged()
                .map_err(|_| CoreError::IllegalFact)?;
            task.resources_converged = true;
        }
        if task.actual_stopped && (task.preparation_body_exited || task.preparation_exited) {
            producers.remove(&task.identity);
        }
        let snapshot = task.convergence.snapshot();
        if snapshot.version() != before {
            let first_actual_stop = !was_actually_stopped && snapshot.actual_stopped();
            if first_actual_stop {
                let version =
                    TaskStopVersion::new(snapshot.version()).map_err(|_| CoreError::IllegalFact)?;
                let key = FinalTaskInfoKey::new(task.identity, version);
                let info = task
                    .final_operator_stats
                    .take()
                    .map(|original| {
                        FinalTaskInfo::try_new(key, original.statistics, original.truncated)
                            .map(Arc::new)
                    })
                    .transpose()
                    .map_err(|_| CoreError::IllegalFact)?;
                task.operator_stats.clear();
                task.statistics_sealed = true;
                let info_present = info.is_some();
                if final_info
                    .insert(
                        task.identity,
                        crate::retention::FrozenFinalTaskInfo { key, info },
                    )
                    .is_some()
                {
                    return Err(CoreError::IllegalFact);
                }

                if info_present {
                    detail_deadlines.insert((expires_at, task.identity));
                }
                step.effects.push(NodeExecutionEffect::PublishFinalCounters(
                    TaskFinalCounters::actual_stopped(
                        task.identity,
                        version,
                        snapshot.final_counters().ok_or(CoreError::IllegalFact)?,
                    ),
                ));
            }
            step.effects.push(NodeExecutionEffect::LocalTaskProgress {
                task: task.identity,
                version: snapshot.version(),
                snapshot,
                first_actual_stop,
            });
        }
        Ok(())
    }
    fn complete_request(
        &mut self,
        token: NonZeroU64,
        body: Arc<NodeExecutionReplyBody>,
        step: &mut NodeExecutionStep,
    ) {
        self.complete_request_at(token, body, self.now, step);
    }
    fn complete_request_at(
        &mut self,
        token: NonZeroU64,
        body: Arc<NodeExecutionReplyBody>,
        settled_at: MonotonicInstant,
        step: &mut NodeExecutionStep,
    ) {
        let before = step.requests.len();
        self.replies.complete(token, body, settled_at, step);
        self.cleanup_emitted_request(before, step);
    }
    fn cleanup_emitted_request(&mut self, before: usize, step: &NodeExecutionStep) {
        if let Some(reply) = step.requests.get(before) {
            self.cleanup_request_membership(reply.request.token, reply.task);
        }
    }
    fn cleanup_request_membership(&mut self, token: NonZeroU64, task: Option<TaskIdentity>) {
        if let Some(task) = task
            && let Some(record) = self.tasks.get_mut(&task)
        {
            record.waiting_replies.remove(&token);
        }
    }

    fn expire_requests(&mut self, step: &mut NodeExecutionStep) {
        while let Some(&(due, token)) = self.replies.request_deadlines.first() {
            if self.now < due {
                break;
            }
            self.complete_request(
                token,
                Arc::new(NodeExecutionReplyBody::Verdict(
                    RequestResult::TimeoutWhileAccepted,
                )),
                step,
            );
        }
    }

    fn settle_request_decisions(&mut self, step: &mut NodeExecutionStep) {
        let decisions = std::mem::take(&mut step.decisions);
        for (token, body) in decisions {
            self.complete_request(token, body, step);
        }
    }
}

#[cfg(test)]
mod tests;
