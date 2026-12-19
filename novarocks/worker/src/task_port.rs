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

//! Runtime work sees only published core facts and finite proposal custody.
//! This port has no conclusion latch, host action, or settlement issuer.

use std::{
    num::NonZeroU64,
    sync::{
        Arc, Condvar, Mutex, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

#[cfg(test)]
use novarocks_control_runtime::transaction::ScopeHandle;
use novarocks_control_runtime::{actor_turn::ActorRegistration, publication::PublishedSnapshot};
use novarocks_execution::runtime::{
    execution_health::{
        ExecutionExitFault, ExecutionExitNotice, ExecutionExitOrigin, ExecutionExitRegistration,
        ExecutionHealth,
    },
    observable::Observable,
    task::ExecutionFailure,
};
use novarocks_execution_types::{
    AcceptedConclusion, AcceptedTaskConclusion, ConclusionSourceError, SafeDetail, TaskConclusion,
    TaskConclusionProposal, TaskFailurePhase, TaskIdentity, TaskStatus, failure::FailureFact,
};
use novarocks_worker_decisions::{
    convergence::TaskConvergenceSnapshot,
    proposal_summary::{Diagnostic, Diagnostics, SourceId},
};

use crate::{
    task_diagnostics::TaskSecondaryDiagnosticsSnapshot, task_proposal_ingress::TaskProposalIngress,
};

/// One prepaid/coalesced ready position. Implementations only mark this exact
/// Task pending; they never wait for its actor, run an observer, or execute I/O.
/// An admitted role keeps waking its live host custodian after Core failure;
/// that custodian routes work to failure cleanup instead of the dead Core.
/// Ignoring late registration/revocation/exit would strand original duties.
pub(crate) trait TaskPendingNotice: Send + Sync {
    fn pending(&self);
    fn node_execution_failed(&self) {
        self.pending();
    }
}

struct ProposalReadyAfterHandoff<'a>(&'a dyn TaskPendingNotice);
impl Drop for ProposalReadyAfterHandoff<'_> {
    fn drop(&mut self) {
        // The ingress's local guards have already unlocked, including on a
        // failed bind. Its original custodian must observe Pending/Unknown.
        self.0.pending();
    }
}

/// Read-only metadata for the exact Task's published producer-stop intent.
/// Clones cannot clear it, notify observers, or claim any physical exit.
#[derive(Clone)]
pub(crate) struct TaskStopSignal {
    identity: TaskIdentity,
    stopped: Arc<AtomicBool>,
}
impl TaskStopSignal {
    /// Initial read-only metadata. This carries no Task execution authority,
    /// source position, admission credit or lifecycle registration right.
    pub(crate) fn initial(identity: TaskIdentity) -> Self {
        Self {
            identity,
            stopped: Arc::new(AtomicBool::new(false)),
        }
    }
    pub(crate) fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub(crate) fn is_set(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }
}

/// An immutable projection, authored only by ordered core publication effects.
/// Rich sources are immutable shared references, never inputs to adjudication.
#[derive(Clone)]
pub(crate) struct TaskProjection {
    status: TaskStatus,
    // The bootstrap status looks like Planned, but loading has not yet
    // earned a Task conclusion. Only an actual status publication has.
    status_published: bool,
    accepted: Option<Arc<AcceptedTaskConclusion<ExecutionFailure>>>,
    // This is the same accepted receipt's neutral identity and watermark, not
    // another adjudicator. It outlives disposal of its original rich source.
    neutral_accepted: Option<AcceptedConclusion>,
    convergence: TaskConvergenceSnapshot,
    diagnostics: TaskSecondaryDiagnosticsSnapshot,
}
/// Immutable metadata only. Copying this observation never borrows a rich
/// conclusion/source or transfers responsibility to its reading thread.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct TaskNeutralObservation {
    pub status: TaskStatus,
    pub convergence: TaskConvergenceSnapshot,
    pub diagnostics: TaskSecondaryDiagnosticsSnapshot,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ProjectionError {
    WrongTask,
    StatusRegressed,
    SameVersionDifferentStatus,
    ConclusionGeneration,
    MissingSource(SourceId),
    SourcePosition(crate::control_runtime::source_positions::SourcePositionError),
    InvalidSource(ConclusionSourceError),
    StatusVersionExhausted,
    ConvergenceRegressed,
    SameVersionDifferentConvergence,
    DiagnosticsCapacity,
    DiagnosticsRegressed,
    DiagnosticsPrefixChanged,
    SourceStillBorrowed,
}

/// A host publication attempt keeps the same original source on refusal.
/// The executor disposes it only in its original supervised teardown lane.
pub(crate) struct TaskConclusionRefusal {
    pub error: ProjectionError,
    pub source: Option<ExecutionFailure>,
}
impl std::fmt::Debug for TaskConclusionRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskConclusionRefusal")
            .field("error", &self.error)
            .field("retains_source", &self.source.is_some())
            .finish()
    }
}
impl TaskConclusionRefusal {
    fn metadata(error: ProjectionError) -> Self {
        Self {
            error,
            source: None,
        }
    }
}
impl TaskProjection {
    fn bootstrap(identity: TaskIdentity) -> Self {
        Self {
            status: TaskStatus::created(identity),
            status_published: false,
            accepted: None,
            neutral_accepted: None,
            convergence: novarocks_worker_decisions::convergence::TaskConvergence::new().snapshot(),
            diagnostics: TaskSecondaryDiagnosticsSnapshot::from_protocol(&Diagnostics::default())
                .expect("the initial diagnostic history is empty"),
        }
    }
    pub(crate) fn status(&self) -> &TaskStatus {
        &self.status
    }
    pub(crate) fn accepted(&self) -> Option<Arc<AcceptedTaskConclusion<ExecutionFailure>>> {
        self.accepted.clone()
    }
    pub(crate) fn has_rich_source(&self) -> bool {
        self.accepted
            .as_ref()
            .is_some_and(|accepted| accepted.originating_failure().is_some())
    }
    pub(crate) fn neutral_accepted(&self) -> Option<&AcceptedConclusion> {
        self.neutral_accepted.as_ref()
    }
    fn with_detached_source(&self) -> Self {
        Self {
            accepted: None,
            ..self.clone()
        }
    }
    pub(crate) fn convergence(&self) -> TaskConvergenceSnapshot {
        self.convergence
    }
    #[cfg(test)]
    pub(crate) fn secondary_diagnostics(&self) -> &TaskSecondaryDiagnosticsSnapshot {
        &self.diagnostics
    }
    pub(crate) fn neutral_observation(&self) -> TaskNeutralObservation {
        TaskNeutralObservation {
            status: self.status.clone(),
            convergence: self.convergence,
            diagnostics: self.diagnostics.clone(),
        }
    }
    /// Copy a real Core-authored observation without replaying convergence
    /// transitions or inferring physical exit from the Task status.
    pub(crate) fn with_convergence(
        &self,
        next: TaskConvergenceSnapshot,
    ) -> Result<Self, ProjectionError> {
        if next.version() < self.convergence.version() {
            return Err(ProjectionError::ConvergenceRegressed);
        }
        if next.version() == self.convergence.version() && next != self.convergence {
            return Err(ProjectionError::SameVersionDifferentConvergence);
        }
        if (self.convergence.conclusion_stable() && !next.conclusion_stable())
            || (self.convergence.actual_stopped() && !next.actual_stopped())
            || (self.convergence.output_released() && !next.output_released())
            || (self.convergence.output_transferred() && !next.output_transferred())
            || (self.convergence.resources_converged() && !next.resources_converged())
            || (self.convergence.retired() && !next.retired())
        {
            return Err(ProjectionError::ConvergenceRegressed);
        }
        Ok(Self {
            convergence: next,
            ..self.clone()
        })
    }
    /// Diagnostics have no conclusion-generation clock: cleanup can extend
    /// their history while the accepted conclusion remains unchanged. The
    /// actual retained prefix and saturated count are their ordering facts.
    pub(crate) fn with_diagnostics(&self, next: &Diagnostics) -> Result<Self, ProjectionError> {
        let next = TaskSecondaryDiagnosticsSnapshot::from_protocol(next)
            .ok_or(ProjectionError::DiagnosticsCapacity)?;
        if next.entries().len() < self.diagnostics.entries().len()
            || next.dropped() < self.diagnostics.dropped()
        {
            return Err(ProjectionError::DiagnosticsRegressed);
        }
        if self
            .diagnostics
            .entries()
            .zip(next.entries())
            .any(|(previous, next)| previous != next)
        {
            return Err(ProjectionError::DiagnosticsPrefixChanged);
        }
        Ok(Self {
            diagnostics: next,
            ..self.clone()
        })
    }
    /// This verifies publication ordering, not lifecycle/conclusion policy.
    /// The host must serialize this Task's publications across actor batches.
    pub(crate) fn with_status(&self, next: TaskStatus) -> Result<Self, ProjectionError> {
        if next.identity() != self.status.identity() {
            return Err(ProjectionError::WrongTask);
        }
        if next.version().get() < self.status.version().get() {
            return Err(ProjectionError::StatusRegressed);
        }
        if next.version() == self.status.version() && next != self.status {
            return Err(ProjectionError::SameVersionDifferentStatus);
        }
        Ok(Self {
            status: next,
            status_published: true,
            ..self.clone()
        })
    }
    pub(crate) fn with_conclusion(
        &self,
        next: Arc<AcceptedTaskConclusion<ExecutionFailure>>,
    ) -> Result<Self, ProjectionError> {
        if next.neutral().identity() != self.status.identity() {
            return Err(ProjectionError::WrongTask);
        }
        let previous = self
            .neutral_accepted
            .as_ref()
            .map_or(0, |accepted| accepted.generation().get());
        // One exact compressed summary may accept a peer placeholder and
        // refine it before its single final publication, advancing by two.
        if next.neutral().generation().get() <= previous {
            return Err(ProjectionError::ConclusionGeneration);
        }
        Ok(Self {
            neutral_accepted: Some(next.neutral().clone()),
            accepted: Some(next),
            ..self.clone()
        })
    }
}

/// Staging is lock-free because passive reporters may run during disposal
/// under a source/cut lock. The Task host submits the proposal on its own turn.
struct TaskExitNotice {
    first: std::sync::OnceLock<ExecutionExitFault>,
    observed: AtomicBool,
    retired: Arc<AtomicBool>,
    pending: Weak<dyn TaskPendingNotice>,
}
impl ExecutionExitNotice for TaskExitNotice {
    fn unresolved(&self, fault: ExecutionExitFault) {
        if self.first.set(fault).is_ok()
            && let Some(pending) = self.pending.upgrade()
        {
            if self.retired.load(Ordering::Acquire) {
                pending.node_execution_failed();
            } else {
                pending.pending();
            }
        }
    }
}

pub(crate) struct TaskRuntimePort {
    local_work: std::sync::OnceLock<crate::WorkerLocalWork>,
    identity: TaskIdentity,
    proposals: Arc<TaskProposalIngress>,
    published: PublishedSnapshot<TaskProjection>,
    pending: Arc<dyn TaskPendingNotice>,
    health: Arc<ExecutionHealth>,
    _exit_registration: ExecutionExitRegistration,
    exit_notice: Arc<TaskExitNotice>,
    stop: Arc<Observable>,
    // Presence hint installed only by the post-publication host effect. It
    // selects no conclusion and keeps rich Arc destruction out of wait locks.
    stop_published: Arc<AtomicBool>,
    wait: Mutex<()>,
    changed: Condvar,
    execution_retired: Arc<AtomicBool>,
    measurements: Arc<novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements>,
}

/// The actual Task host/scope retains the strong port. Executing work may
/// retain this detached view in an error source without forming a cycle back
/// from the published accepted source to its own owner.
pub(crate) struct TaskExecutionView {
    owner: Weak<TaskRuntimePort>,
    identity: TaskIdentity,
    health: Arc<ExecutionHealth>,
    stop: Arc<Observable>,
    retired: Arc<AtomicBool>,
    measurements: Arc<novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements>,
}
impl TaskExecutionView {
    pub(crate) fn begin_cleanup(&self) {
        if let Some(owner) = self.owner() {
            owner.begin_cleanup();
        }
    }
    fn owner(&self) -> Option<Arc<TaskRuntimePort>> {
        if self.retired.load(Ordering::Acquire) {
            return None;
        }
        let owner = self.owner.upgrade()?;
        // Retirement can close admission while the temporary metadata loan
        // upgrades. It grants no new Work, callback or capacity authority.
        if self.retired.load(Ordering::Acquire) {
            None
        } else {
            Some(owner)
        }
    }
    fn observe_retired(&self, phase: TaskFailurePhase) {
        use novarocks_execution_types::failure::FailureProjection;
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.identity,
                phase,
            },
            novarocks_execution::runtime::task_control::TaskExecutionOwnerRetired::new(
                self.identity,
            )
            .failure_fact(),
        );
    }
}
#[derive(Debug)]
struct ProtocolOwnerFailed;
impl std::fmt::Display for ProtocolOwnerFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Task protocol owner failed")
    }
}
impl std::error::Error for ProtocolOwnerFailed {}
impl novarocks_execution_types::failure::FailureProjection for ProtocolOwnerFailed {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(
            novarocks_execution_types::failure::FailureClass::Invariant,
            crate::failure_reason::WorkerFailureReason::ProtocolOwnerFailed.reason(),
        )
    }
}
impl TaskRuntimePort {
    pub(crate) fn bind_activity(&self, role: crate::WorkerLocalActivity) {
        self.local_work.get_or_init(|| role.task(self.identity));
    }
    pub(crate) fn local_work(&self) -> Option<crate::WorkerLocalWork> {
        self.local_work.get().cloned()
    }
    pub(crate) fn begin_cleanup(&self) {
        if let Some(work) = self.local_work.get() {
            work.begin_cleanup();
        }
    }
    /// The admission owner retains the role and its storage reservation. This
    /// constructor grants no authority to admit another role or callback.
    pub(crate) fn from_admitted(
        identity: TaskIdentity,
        owner: &ActorRegistration,
        proposals: Arc<TaskProposalIngress>,
        pending: Arc<dyn TaskPendingNotice>,
        health: Arc<ExecutionHealth>,
    ) -> Self {
        let stop = TaskStopSignal::initial(identity);
        let execution_retired = Arc::new(AtomicBool::new(false));
        let exit_notice = Arc::new(TaskExitNotice {
            first: std::sync::OnceLock::new(),
            observed: AtomicBool::new(false),
            retired: execution_retired.clone(),
            pending: Arc::downgrade(&pending),
        });
        let weak = Arc::downgrade(&exit_notice);
        let Some(registration) = health.register_task(identity, weak) else {
            novarocks_process_stop::stop(
                novarocks_process_stop::Category::SharedCorruption,
                "execution_exit_routes",
                "Duplicate live Task exit route",
            );
        };
        Self {
            local_work: std::sync::OnceLock::new(),
            identity,
            proposals,
            pending,
            health,
            published: PublishedSnapshot::new_for_actor(
                owner,
                Arc::new(TaskProjection::bootstrap(identity)),
            ),
            stop: Arc::new(Observable::new()),
            stop_published: stop.stopped,
            wait: Mutex::new(()),
            changed: Condvar::new(),
            execution_retired,
            _exit_registration: registration,
            exit_notice,
            measurements: Arc::default(),
        }
    }
    pub(crate) fn identity(&self) -> TaskIdentity {
        self.identity
    }
    pub(crate) fn accepted(&self) -> Option<Arc<AcceptedTaskConclusion<ExecutionFailure>>> {
        self.published.read().accepted()
    }
    pub(crate) fn current(&self) -> TaskStatus {
        self.published.borrow().status().clone()
    }
    pub(crate) fn measurements(
        &self,
    ) -> &Arc<novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements> {
        &self.measurements
    }
    pub(crate) fn observe_neutral(&self) -> TaskNeutralObservation {
        self.published.borrow().neutral_observation()
    }
    pub(crate) fn publication(&self) -> &PublishedSnapshot<TaskProjection> {
        &self.published
    }
    pub(crate) fn ingress(&self) -> &Arc<TaskProposalIngress> {
        &self.proposals
    }
    pub(crate) fn live_failure_phase(&self) -> Option<TaskFailurePhase> {
        let current = self.published.borrow();
        if !current.status_published
            || current.status.is_terminal()
            || self.execution_retired.load(Ordering::Acquire)
        {
            None
        } else if current.status.installed() {
            Some(TaskFailurePhase::Execution)
        } else {
            Some(TaskFailurePhase::Preparation)
        }
    }
    pub(crate) fn observe_execution_exit_failure(&self) {
        let Some(&fault) = self.exit_notice.first.get() else {
            return;
        };
        if self.exit_notice.observed.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(current_phase) = self.live_failure_phase() else {
            // Loading, rejected and retired rows cannot consume a non-empty
            // Task summary. Failure still belongs to their NodeExecution.
            self.pending.node_execution_failed();
            return;
        };
        let phase = match fault.origin() {
            ExecutionExitOrigin::Task {
                phase: TaskFailurePhase::Execution,
                ..
            } => TaskFailurePhase::Execution,
            ExecutionExitOrigin::Task { .. } | ExecutionExitOrigin::TaskWithoutPhase(_) => {
                current_phase
            }
            ExecutionExitOrigin::Local | ExecutionExitOrigin::NodeExecution(_) => {
                unreachable!("Task route")
            }
        };
        if let Some(work) = self.local_work.get() {
            work.unresolved();
        }
        self.submit(TaskConclusionProposal::Failed {
            cause: ExecutionFailure::from_domain(fault),
            phase,
        });
    }
    pub(crate) fn process_memory_phase(&self) -> Option<TaskFailurePhase> {
        use novarocks_execution_types::TaskState;
        if self.execution_retired.load(Ordering::Acquire)
            || self.is_stopped()
            || self
                .local_work
                .get()
                .is_some_and(crate::WorkerLocalWork::cleanup_started)
            || !self.proposals.accepting_sources()
        {
            return None;
        }
        let current = self.published.borrow();
        if !current.status_published
            || current.neutral_accepted().is_some()
            || !matches!(
                current.status.state(),
                TaskState::Planned | TaskState::Running | TaskState::Flushing
            )
        {
            return None;
        }
        Some(if current.status.installed() {
            TaskFailurePhase::Execution
        } else {
            TaskFailurePhase::Preparation
        })
    }

    pub(crate) fn submit_process_memory(
        &self,
        cause: ExecutionFailure,
        still_open: impl FnOnce() -> bool,
    ) -> Result<crate::ProcessMemorySubmission, crate::ProcessMemoryOutcome> {
        let phase = self
            .process_memory_phase()
            .ok_or(crate::ProcessMemoryOutcome::Stale)?;
        if !still_open() {
            return Err(crate::ProcessMemoryOutcome::Stopping);
        }
        Ok(self
            .submit_handoff(TaskConclusionProposal::Failed { cause, phase }, true)
            .expect("observed process memory submission"))
    }

    pub(crate) fn submit(&self, proposal: TaskConclusionProposal<ExecutionFailure>) {
        let _ = self.submit_handoff(proposal, false);
    }

    fn submit_handoff(
        &self,
        proposal: TaskConclusionProposal<ExecutionFailure>,
        observe: bool,
    ) -> Option<crate::ProcessMemorySubmission> {
        if !matches!(&proposal, TaskConclusionProposal::Succeeded) {
            self.begin_cleanup();
        }
        let _ready = ProposalReadyAfterHandoff(self.pending.as_ref());
        let at = observe.then(std::time::Instant::now);
        let handoff = self.proposals.submit(proposal);
        let receipt = at.map(|at| crate::ProcessMemorySubmission {
            at,
            transferred: handoff.transferred,
            discarded: handoff.discarded.is_some(),
            error: handoff.error.is_some(),
        });
        // Any rejected source destructor runs on the submitting host after
        // both handoff and wake metadata locks have been released.
        drop(handoff.discarded);
        receipt
    }
    pub(crate) fn report_cleanup(&self, cause: &ExecutionFailure, phase: TaskFailurePhase) {
        let mut prepared = crate::PreparedCleanupDiagnostic::from_failure(cause, phase);
        let record = prepared.record_mut().take().expect("prepared cleanup fact");
        let transferred = self.proposals.cleanup(Diagnostic {
            phase,
            fact: record.fact(),
            detail: SafeDetail::truncating(record.detail()),
            cleanup: true,
        });
        if transferred {
            self.pending.pending();
        }
    }
    #[cfg(test)]
    pub(crate) fn report_unresolved(&self, fact: FailureFact, phase: TaskFailurePhase) {
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.identity,
                phase,
            },
            fact,
        );
    }
    #[cfg(test)]
    pub(crate) fn health(&self) -> Arc<ExecutionHealth> {
        self.health.clone()
    }
    /// This is the only execution trait projection. The concrete owning port
    /// deliberately does not implement either public execution trait.
    pub(crate) fn execution_port(
        self: &Arc<Self>,
    ) -> Arc<dyn novarocks_execution::runtime::task_control::TaskExecutionPort> {
        self.execution_view()
    }
    pub(crate) fn execution_view(self: &Arc<Self>) -> Arc<TaskExecutionView> {
        Arc::new(TaskExecutionView {
            owner: Arc::downgrade(self),
            identity: self.identity,
            health: self.health.clone(),
            stop: self.stop.clone(),
            retired: self.execution_retired.clone(),
            measurements: self.measurements.clone(),
        })
    }
    /// The real host closes new execution/control borrowing after its actual
    /// borrowers finish, before disposing rich sources if necessary. It keeps
    /// owning this port and its original inventory throughout cleanup. This
    /// gate grants no conclusion, physical-exit or capacity-release evidence.
    /// In particular source cleanup need not precede this close operation.
    pub(crate) fn retire_execution_port(&self) {
        let first = {
            let _wait = self.wait.lock().expect("Task stop wait metadata");
            let first = !self.execution_retired.swap(true, Ordering::AcqRel);
            self.changed.notify_all();
            first
        };
        if first {
            self.observe_execution_exit_failure();
            self.stop.notify_observers();
        }
    }

    /// Prepare source detachment only after the execution borrowing gate has
    /// closed. That gate is necessary, not a proof that every existing borrower
    /// or registered settlement has exited: the real service verifies those
    /// independent obligations before running its original host cleanup Work.
    ///
    /// This changes no publication, stop/exit fact or capacity. The host must
    /// commit this candidate through its actual runtime failure fence, then
    /// dispose the returned old projection on its cleanup executor outside
    /// every runtime, publication and ingress lock. Neutral accepted identity,
    /// generation, status, convergence and diagnostics stay in the same cell.
    pub(crate) fn prepare_source_retirement(&self) -> Result<TaskProjection, ProjectionError> {
        if !self.execution_retired.load(Ordering::Acquire) {
            return Err(ProjectionError::SourceStillBorrowed);
        }
        Ok(self.published.read().with_detached_source())
    }

    /// Fixed failure projection from the actual published inventory. This
    /// cannot revoke an existing result or inspect the failed protocol Core.
    /// The host still commits through its original failure publication session
    /// before publishing producer stop or running registered continuations.
    pub(crate) fn prepare_owner_failure(&self) -> Result<TaskProjection, ProjectionError> {
        let current = self.published.read();
        if current.neutral_accepted.is_some() {
            return Ok((*current).clone());
        }
        let version = current
            .status
            .version()
            .next()
            .ok_or(ProjectionError::StatusVersionExhausted)?;
        let cause = ExecutionFailure::from_domain(ProtocolOwnerFailed);
        let (proposal, original) =
            crate::task_conclusion::PreparedTaskConclusion::new(TaskConclusionProposal::Failed {
                cause,
                phase: if current.status.installed() {
                    TaskFailurePhase::Execution
                } else {
                    TaskFailurePhase::Preparation
                },
            })
            .into_protocol();
        let accepted = Arc::new(
            AcceptedTaskConclusion::new(
                AcceptedConclusion::new(
                    self.identity,
                    NonZeroU64::new(1).unwrap(),
                    proposal.conclusion,
                ),
                original,
            )
            .expect("fixed owner failure has its original cause"),
        );
        let TaskConclusion::Terminated(termination) = accepted.neutral().conclusion() else {
            unreachable!("fixed owner failure is a termination");
        };
        let mut status = TaskStatus::try_new_with_installed(
            self.identity,
            version,
            novarocks_execution_types::TaskState::Failing,
            Some(termination.clone()),
            current.status.output(),
            current.status.installed(),
        )
        .expect("fixed owner failure preserves the installed and output facts")
        .with_resources(current.status.resources());
        if let Some(filters) = current.status.dynamic_filters() {
            status = status.with_dynamic_filters(filters);
        }
        if let Some(writer) = current.status.writer() {
            status = status.with_writer(writer);
        }
        current.with_conclusion(accepted)?.with_status(status)
    }

    /// Only a host publication job takes a rich source. It must commit the
    /// resulting snapshot through the runtime generation fence, then dispose
    /// its old/rejected Arc outside every actor, inbox and ledger lock.
    pub(crate) fn prepare_conclusion(
        &self,
        generation: NonZeroU64,
        conclusion: TaskConclusion,
        source: Option<SourceId>,
    ) -> Result<Arc<AcceptedTaskConclusion<ExecutionFailure>>, TaskConclusionRefusal> {
        let neutral = AcceptedConclusion::new(self.identity, generation, conclusion);
        let Some(id) = source else {
            return AcceptedTaskConclusion::new(neutral, None)
                .map(Arc::new)
                .map_err(|error| {
                    TaskConclusionRefusal::metadata(ProjectionError::InvalidSource(error))
                });
        };
        let retained = self.proposals.take_source(id).map_err(|error| {
            use crate::control_runtime::source_positions::SourcePositionError;
            TaskConclusionRefusal::metadata(match error {
                SourcePositionError::UnknownSource => ProjectionError::MissingSource(id),
                other => ProjectionError::SourcePosition(other),
            })
        })?;
        AcceptedTaskConclusion::with_original_failure(neutral, retained)
            .map(Arc::new)
            .map_err(|(error, source)| TaskConclusionRefusal {
                error: ProjectionError::InvalidSource(error),
                source: Some(source),
            })
    }
    pub(crate) fn is_stopped(&self) -> bool {
        self.stop_published.load(Ordering::Acquire)
    }
    pub(crate) fn stop_signal(&self) -> TaskStopSignal {
        TaskStopSignal {
            identity: self.identity,
            stopped: self.stop_published.clone(),
        }
    }
    #[cfg(test)]
    pub(crate) fn stop_observable(&self) -> Arc<Observable> {
        self.stop.clone()
    }
    /// This part of the committed Stop handoff cannot call foreign code.
    /// Waiting producers see the conclusion before the stop bit, even when
    /// every physical disposal worker is still inside a destructor.
    pub(crate) fn signal_stopped(&self) {
        self.begin_cleanup();
        assert!(
            self.published.borrow().neutral_accepted().is_some(),
            "stop notification follows actual conclusion publication"
        );
        let _wait = self.wait.lock().expect("Task stop wait metadata");
        if !self.stop_published.swap(true, Ordering::AcqRel) {
            self.changed.notify_all();
        }
    }
    /// Run arbitrary observers only on the physical, generation-fenced host.
    pub(crate) fn notify_stop_observers(&self) {
        assert!(
            self.is_stopped(),
            "the original stop signal must precede observation"
        );
        self.stop.notify_observers();
    }
    #[cfg(test)]
    pub(crate) fn notify_stopped(&self) {
        self.signal_stopped();
        self.notify_stop_observers();
    }
    pub(crate) fn wait_until_stopped(&self, duration: Duration) -> bool {
        let wait = self.wait.lock().expect("Task stop wait metadata");
        let (_wait, _) = self
            .changed
            .wait_timeout_while(wait, duration, |()| {
                !self.is_stopped() && !self.execution_retired.load(Ordering::Acquire)
            })
            .expect("Task stop wait metadata");
        self.is_stopped() || self.execution_retired.load(Ordering::Acquire)
    }
}
impl novarocks_execution_types::TaskConclusionPort<ExecutionFailure> for TaskExecutionView {
    fn identity(&self) -> TaskIdentity {
        self.identity
    }
    fn submit(&self, proposal: TaskConclusionProposal<ExecutionFailure>) {
        if let Some(owner) = self.owner() {
            owner.submit(proposal);
        } else {
            let phase = match &proposal {
                TaskConclusionProposal::Failed { phase, .. } => *phase,
                _ => TaskFailurePhase::Execution,
            };
            self.observe_retired(phase);
            // The caller's original supervised stack owns this rejected
            // source, including its destructor. No port/ingress lock is held.
            drop(proposal);
        }
    }
    fn accepted(&self) -> Option<Arc<AcceptedTaskConclusion<ExecutionFailure>>> {
        self.owner().and_then(|owner| owner.accepted())
    }
}
impl novarocks_execution::runtime::task_control::TaskExecutionPort for TaskExecutionView {
    fn execution_health(&self) -> Arc<ExecutionHealth> {
        self.health.clone()
    }
    fn execution_measurements(
        &self,
    ) -> Option<&novarocks_execution::runtime::task_measurements::TaskExecutionMeasurements> {
        Some(&self.measurements)
    }
    fn report_cleanup(&self, cause: &ExecutionFailure, phase: TaskFailurePhase) {
        if let Some(owner) = self.owner() {
            owner.report_cleanup(cause, phase);
        } else {
            self.observe_retired(phase);
        }
    }
    fn report_unresolved_failure(&self, cause: &ExecutionFailure, phase: TaskFailurePhase) {
        if let Some(owner) = self.owner()
            && let Some(current_phase) = owner.live_failure_phase()
        {
            let phase = if phase == TaskFailurePhase::Preparation {
                current_phase
            } else {
                phase
            };
            owner.submit(TaskConclusionProposal::Failed {
                cause: cause.clone(),
                phase,
            });
        } else {
            use novarocks_execution_types::failure::FailureProjection;
            self.report_unresolved_exit(cause.failure_fact(), phase);
        }
    }
    fn report_unresolved_exit(&self, fact: FailureFact, phase: TaskFailurePhase) {
        self.health.report_unresolved(
            ExecutionExitOrigin::Task {
                identity: self.identity,
                phase,
            },
            fact,
        );
    }
    fn is_stopped(&self) -> bool {
        self.owner().is_none_or(|owner| owner.is_stopped())
    }
    fn stop_observable(&self) -> Arc<Observable> {
        self.stop.clone()
    }
    fn wait_until_stopped(&self, duration: Duration) -> bool {
        self.owner()
            .is_none_or(|owner| owner.wait_until_stopped(duration))
    }
}

#[cfg(test)]
mod tests;
