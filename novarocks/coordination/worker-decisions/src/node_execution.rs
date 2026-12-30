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

//! Synchronous decisions for one worker-side node execution.
//! Every input is applied at its own decision time. The embedding writer
//! executes the returned effects in order, including replies.

mod close;
mod completion;
mod requests;
mod statistics;
mod task;
mod updates;

use crate::{
    conclusion::{adjudicate, terminal_state, terminating_state},
    control::HeaderFacts,
    convergence::{TaskConvergence, TaskConvergenceSnapshot},
    creation::{AdmissionRefusal, CreationCost, PayloadId, RequestReplyTag},
    domain::{
        CredentialState, NodeExecutionDomainInput, NodeExecutionDomains, TaskDomainDecision,
        TaskDomainInput, TaskDomains,
    },
    observation::SubscriptionId,
    proposal_summary::{ConclusionState, Diagnostics, Proposal, ProposalSummary, SourceId},
    retention::{DecidedTask, FrozenFinalTaskInfo, MonotonicInstant, RetentionOrigin},
};
use novarocks_execution_types::{
    AbortCause, CancelReason, DomainProgression, DomainVersion, DynamicFilterAdvertisement,
    ExchangeEdgeId, FinalTaskInfo, FinalTaskInfoKey, NodeExecutionRef, NodeExecutionState,
    NodeExecutionTiming, OperationOutcome, ProtocolRetention, SplitProgressSnapshot,
    TaskConclusion, TaskDiagnostics, TaskDomainApplication, TaskExecutionCounters,
    TaskFinalCounters, TaskIdentity, TaskOutputFacts, TaskResourceFacts, TaskState, TaskStatus,
    TaskStopVersion, TaskWriterFacts, TerminationDetail, UnixMillis,
    root_lifetime::RootRetentionClose,
};
use novarocks_execution_types::{
    OperationDomainFailure, TaskOperationId, operation::DomainFailureOutcome,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
    sync::Arc,
};
use task::TaskRecord;
use updates::{SharedUpdates, TaskUpdates};

/// How a Task's Exchange inputs close, decided only after all of its
/// application jobs have exited.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskIngressRetirement {
    /// Late requests still learn how each stream ended.
    NormalClose,
    FailureStop,
}

#[derive(Debug, Default)]
pub struct Statistics {
    pub split_progress: SplitProgressSnapshot,
    pub counters: Option<TaskExecutionCounters>,
    pub operators: Option<TerminalStatistics>,
    pub memory: Option<TaskResourceFacts>,
    pub writer: Option<TaskWriterFacts>,
    pub diagnostics: Option<TaskDiagnostics>,
}

#[derive(Debug)]
pub enum Command {
    ReplayHeader {
        semantics: HeaderFacts,
        same_material: bool,
    },
    Create {
        task: TaskIdentity,
        payload: PayloadId,
        cost: CreationCost,
        shape: TaskShape,
        must_drain: bool,
    },
    InspectCreation {
        task: TaskIdentity,
    },
    InspectTaskUpdate {
        task: TaskIdentity,
    },
    Cancel {
        task: TaskIdentity,
        reason: CancelReason,
    },
    UpdateTask {
        task: TaskIdentity,
        payload: PayloadId,
        update: TaskDomainInput,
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
    Subscribe {
        generation: u64,
        resume_revision: u64,
    },
    Abort {
        cause: AbortCause,
        retention: ProtocolRetention,
    },
    Release {
        retention: ProtocolRetention,
    },
}

#[derive(Debug)]
pub enum JobPanic {
    Execute {
        task: TaskIdentity,
        failure: Box<Proposal>,
        counters: Box<TaskExecutionCounters>,
    },
    Apply {
        task: TaskIdentity,
        failure: Box<Proposal>,
        refusal: Box<DomainRefusal>,
    },
    ApplyShared {
        refusal: Box<DomainRefusal>,
    },
    Materialize {
        refusal: Box<AdmissionRefusal>,
    },
}

#[derive(Debug)]
pub enum Input {
    Request {
        request: RequestReplyTag,
        command: Command,
    },
    Materialized {
        result: Result<NodeExecutionMaterialized, AdmissionRefusal>,
    },
    MaterializationExited,
    SubscriptionOpened {
        generation: u64,
        id: SubscriptionId,
    },
    SubscriptionEnded {
        id: SubscriptionId,
    },
    Installed {
        task: TaskIdentity,
        withdrawable_edges: BTreeSet<ExchangeEdgeId>,
        split_progress: SplitProgressSnapshot,
    },
    ReadyToRun {
        task: TaskIdentity,
    },
    Proposals {
        task: TaskIdentity,
        batch: Box<ProposalSummary>,
    },
    DriversStopped {
        task: TaskIdentity,
    },
    /// The last sample before an execution result. It publishes nothing by
    /// itself, so the terminal status is the version that carries it.
    FinalDiagnostics {
        task: TaskIdentity,
        diagnostics: TaskDiagnostics,
    },
    ExecutionOutcome {
        task: TaskIdentity,
        outcome: Box<ExecutionOutcome>,
    },
    ExecutionExited {
        task: TaskIdentity,
        counters: Option<TaskExecutionCounters>,
    },
    UpdateApplied {
        task: TaskIdentity,
        operation: NonZeroU64,
        result: Result<TaskDomainApplication, TaskUpdateRefusal>,
    },
    ApplyExited {
        task: TaskIdentity,
    },
    SharedUpdateApplied {
        operation: NonZeroU64,
        result: Result<(), Box<DomainRefusal>>,
    },
    SharedApplyExited,
    CredentialCompared {
        operation: NonZeroU64,
        same_material: bool,
    },
    FilterPublished {
        task: TaskIdentity,
        version: DomainVersion,
        payload: PayloadId,
        domain_count: u32,
    },
    Snapshot {
        task: TaskIdentity,
        statistics: Box<Statistics>,
    },
    /// Each task owns a separate reference to the delivery failure.
    DeliveryFailed {
        failure: Box<Proposal>,
    },
    HostWorkFailed,
    JobPanicked(JobPanic),
    OwnerFenced,
    Drain,
    IngressClosed,
    HostReleased,
    Due {
        last_access: MonotonicInstant,
        check_abandonment: bool,
    },
}

/// The operation in an apply result is the local request token. Repeated
/// RPCs with the same wire operation ID have distinct waiting slots.
#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "a published Task status moves by value into the host that applies the effect"
)]
pub enum Effect {
    Reply(NodeExecutionRequestSettlement),
    HeaderDecided {
        decision: HeaderDecision,
    },
    Subscribe {
        request: NonZeroU64,
        generation: u64,
        resume_revision: u64,
    },
    Accept {
        task: TaskIdentity,
        payload: PayloadId,
        measured_bytes: u64,
    },
    PermitStart {
        task: TaskIdentity,
    },
    AcknowledgeStopped {
        task: TaskIdentity,
    },
    PermitRetirement {
        task: TaskIdentity,
        mode: TaskIngressRetirement,
    },
    PublishTask {
        task: TaskIdentity,
        snapshot: TaskStatus,
        convergence: TaskConvergenceSnapshot,
    },
    /// Assign one retained event to the live roster at the decision point.
    /// Even an empty roster consumes the event before aborting the node.
    AssignDeliverySource {
        source: SourceId,
        tasks: Vec<TaskIdentity>,
    },
    PublishConclusion {
        task: TaskIdentity,
        generation: u64,
        conclusion: TaskConclusion,
        source: Option<SourceId>,
        /// The conclusion was decided by a cleanup error.
        cleanup: bool,
    },
    PublishDiagnostics {
        task: TaskIdentity,
        diagnostics: Diagnostics,
    },
    PublishMetrics {
        task: TaskIdentity,
        snapshot: TaskStatus,
    },
    PublishFinalCounters(TaskFinalCounters),
    LocalTaskProgress {
        task: TaskIdentity,
        snapshot: TaskConvergenceSnapshot,
        first_actual_stop: bool,
    },
    DisposeSource {
        task: TaskIdentity,
        source: SourceId,
    },
    StopTask {
        task: TaskIdentity,
    },
    ApplyTaskDomain {
        request: NonZeroU64,
        task: TaskIdentity,
        payload: PayloadId,
        change: TaskDomainInput,
    },
    ApplyNodeExecutionDomain {
        request: NonZeroU64,
        payload: PayloadId,
        progression: DomainProgression,
    },
    /// A queued credential is compared inline against the newly current one.
    CompareCredential {
        request: NonZeroU64,
        payload: PayloadId,
        expected: CredentialState,
    },
    CloseExternalAdmission {
        close: NodeExecutionClose,
        retention: RetentionOrigin,
    },
    SealRoot {
        reason: RootRetentionClose,
    },
    /// The release job seals and joins filter senders before retiring the host.
    ReleaseHost,
    Expired,
    Remove,
}

#[derive(Debug)]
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
    closing: Option<NodeExecutionClose>,
    retention: Option<RetentionOrigin>,
    expired: bool,
    draining: bool,
    ingress_closed: bool,
    removing: bool,
    materialized: bool,
    materialization_exited: bool,
    releasing: bool,
    header_waiters: BTreeMap<NonZeroU64, bool>,
    replies: requests::Replies,
    domains: NodeExecutionDomains,
    shared: SharedUpdates,
    tasks: BTreeMap<TaskIdentity, TaskRecord>,
    decided: BTreeMap<TaskIdentity, DecidedTask>,
    metric_deadlines: BTreeSet<(MonotonicInstant, TaskIdentity)>,
}

impl NodeExecutionCore {
    pub fn new(
        identity: NodeExecutionRef,
        generation: NonZeroU64,
        header: HeaderClaim,
        config: NodeExecutionConfig,
    ) -> Result<Self, CoreError> {
        if config.client_timeout.is_zero() {
            return Err(CoreError::InvalidConfiguration);
        }
        let now = header.elected_at;
        Ok(Self {
            identity,
            generation,
            header,
            config,
            now,
            state: NodeExecutionState::Establishing,
            last_generation: 0,
            subscription: None,
            unobserved_since: Some(now),
            closing: None,
            retention: None,
            expired: false,
            draining: false,
            ingress_closed: false,
            removing: false,
            materialized: false,
            materialization_exited: false,
            releasing: false,
            header_waiters: BTreeMap::new(),
            replies: Default::default(),
            domains: NodeExecutionDomains::default(),
            shared: Default::default(),
            tasks: BTreeMap::new(),
            decided: BTreeMap::new(),
            metric_deadlines: BTreeSet::new(),
        })
    }
    pub fn identity(&self) -> NodeExecutionRef {
        self.identity
    }
    pub fn generation(&self) -> NonZeroU64 {
        self.generation
    }
    pub fn header(&self) -> HeaderClaim {
        self.header
    }
    pub fn current_credential(&self) -> Option<CredentialState> {
        self.domains.credential()
    }
    pub fn state(&self) -> NodeExecutionState {
        if self.expired {
            NodeExecutionState::Gone
        } else {
            self.state
        }
    }
    pub fn status(&self, task: TaskIdentity) -> Option<&TaskStatus> {
        self.tasks
            .get(&task)
            .map(|t| &t.published)
            .or_else(|| self.decided.get(&task).map(DecidedTask::status))
    }
    pub fn decided_task(&self, task: TaskIdentity) -> Option<&DecidedTask> {
        self.decided.get(&task)
    }
    pub fn current_subscription(&self) -> Option<(u64, SubscriptionId)> {
        self.subscription.map(|id| (self.last_generation, id))
    }
    pub fn close(&self) -> Option<NodeExecutionClose> {
        self.closing
    }
    pub fn retention_origin(&self) -> Option<RetentionOrigin> {
        self.retention
    }
    /// The totals frozen at the actual stop. The public Task index shares them.
    pub fn final_task_info(&self, task: TaskIdentity) -> Option<&Arc<FinalTaskInfo>> {
        match self.tasks.get(&task) {
            Some(record) => record.final_info.as_ref()?.info.as_ref(),
            None => self.decided.get(&task)?.final_info(),
        }
    }
    fn wall_now(&self) -> UnixMillis {
        self.header.wall_at(self.now)
    }

    /// Only the writer calls this method. No effects may run after a failed turn.
    pub fn handle(
        &mut self,
        now: MonotonicInstant,
        input: Input,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if now < self.now {
            return Err(CoreError::TimeRegressed);
        }
        self.now = now;
        match input {
            Input::Request { request, command } => self.request(request, command, effects)?,
            Input::Materialized { result } => self.materialize(result, effects)?,
            Input::MaterializationExited => self.materialization_exited = true,
            Input::SubscriptionOpened { generation, id } => {
                if !self.expired && generation > self.last_generation {
                    self.last_generation = generation;
                    self.subscription = Some(id);
                    self.unobserved_since = None;
                }
            }
            Input::SubscriptionEnded { id } => {
                if self.subscription == Some(id) {
                    self.subscription = None;
                    if self.closing.is_none() {
                        self.unobserved_since = Some(now);
                    }
                }
            }
            Input::Installed {
                task,
                withdrawable_edges,
                split_progress,
            } => {
                self.record(task)?
                    .install(withdrawable_edges, split_progress, effects)?;
            }
            Input::ReadyToRun { task } => {
                if self.state == NodeExecutionState::Active {
                    self.record(task)?.start(effects)?;
                }
            }
            Input::Proposals { task, batch } => self.proposals(task, *batch, effects)?,
            Input::DriversStopped { task } => {
                self.record(task)?.drivers_stopped = true;
                effects.push(Effect::AcknowledgeStopped { task });
            }
            Input::FinalDiagnostics { task, diagnostics } => {
                self.record(task)?.observe(diagnostics);
            }
            Input::ExecutionOutcome { task, outcome } => self.outcome(task, *outcome, effects)?,
            Input::ExecutionExited { task, counters } => {
                self.execution_exited(task, counters, effects)?
            }
            Input::UpdateApplied {
                task,
                operation,
                result,
            } => self.update_applied(task, operation, result, effects)?,
            Input::ApplyExited { task } => self.apply_exited(task, effects)?,
            Input::SharedUpdateApplied { operation, result } => {
                self.shared_applied(operation, result, effects)?
            }
            Input::SharedApplyExited => self.shared_exited(effects)?,
            Input::CredentialCompared {
                operation,
                same_material,
            } => self.credential_compared(operation, same_material, effects)?,
            Input::FilterPublished {
                task,
                version,
                payload,
                domain_count,
            } => {
                if let Some(record) = self.tasks.get_mut(&task) {
                    record.filter_published(version, payload, domain_count, effects)?;
                }
            }
            Input::Snapshot { task, statistics } => self.snapshot(task, *statistics, effects)?,
            Input::DeliveryFailed { failure } => self.delivery_failed(*failure, effects)?,
            Input::JobPanicked(panic) => self.job_panicked(panic, effects)?,
            Input::Drain => {
                self.draining = true;
                self.abort(effects)?;
            }
            Input::OwnerFenced | Input::HostWorkFailed => self.abort(effects)?,
            Input::IngressClosed => self.ingress_closed = true,
            Input::HostReleased => {
                if !self.releasing {
                    return Err(CoreError::IllegalFact);
                }
                self.state = NodeExecutionState::TerminalRetained;
            }
            Input::Due {
                last_access,
                check_abandonment,
            } => self.due(last_access, check_abandonment, effects)?,
        }
        self.advance_close(effects);
        Ok(())
    }

    fn record(&mut self, task: TaskIdentity) -> Result<&mut TaskRecord, CoreError> {
        self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)
    }
}

mod reply;
pub use reply::{
    NodeExecutionAcknowledgement, NodeExecutionReplyBody, NodeExecutionRequestSettlement,
};

mod terminal;
pub use terminal::{ExecutionOutcome, TerminalIntent, TerminalStatistics};

/// Shared creation facts frozen by the process directory.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HeaderClaim {
    pub operation: TaskOperationId,
    pub payload: PayloadId,
    pub semantics: HeaderFacts,
    /// Admission starts the first unobserved interval.
    pub elected_at: MonotonicInstant,
    /// The wall clock at election. Task event times add the monotonic interval.
    pub elected_wall: UnixMillis,
    pub timing: NodeExecutionTiming,
}
impl HeaderClaim {
    fn wall_at(&self, now: MonotonicInstant) -> UnixMillis {
        let elapsed = now.saturating_duration_since(self.elected_at).as_millis();
        UnixMillis(
            self.elected_wall
                .0
                .saturating_add(u64::try_from(elapsed).unwrap_or(u64::MAX)),
        )
    }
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
#[derive(Clone, Copy, Debug)]
pub struct NodeExecutionConfig {
    pub client_timeout: std::time::Duration,
    pub metric_publish_interval: std::time::Duration,
    /// How long the public Task info outlives the first terminal settlement.
    /// Zero is legal. No protocol decision reads it.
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
#[derive(Clone, Debug, Default)]
pub struct TaskShape {
    pub edges: BTreeSet<ExchangeEdgeId>,
    pub destinations: BTreeSet<(ExchangeEdgeId, TaskIdentity)>,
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
