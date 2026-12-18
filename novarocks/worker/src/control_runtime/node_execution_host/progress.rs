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

//! One bounded turn over the original Context's M/R/H owners. Pending slots
//! hold the actual admitted jobs, including every capture and return sender;
//! they are neither new work admission nor a second obligation ledger.

use super::NodeExecutionHostRecord;
use crate::control_runtime::{
    actors::WorkerAction,
    host_executor::HostSubmitError,
    node_execution_executors::{
        NodeExecutionCancelError, NodeExecutionExecutorHandles, NodeExecutionSubmitError,
    },
    node_execution_host_jobs::{NodeExecutionHostJob, NodeExecutionHostJobError},
    task_capacity::TaskCapacityError,
};
use novarocks_control_runtime::actor_turn::{
    ActorTurnError, EffectCompletionRefusal, EffectTicket,
};
use novarocks_control_runtime_core::fair_queue::FairQueueError;

#[derive(Default)]
pub(super) struct PendingHostJobs {
    // The bootstrap admits exactly one of each original role before capture.
    jobs: [Option<NodeExecutionHostJob>; 3],
    materialization_submitted: bool,
    materialization_cancel_checked: bool,
    // The same original claimed ticket stays in its owner across refusal.
    // This is not a copy of runtime obligations or a second work queue.
    pub(super) actor_effect: Option<EffectTicket<WorkerAction>>,
    /// The single source fence awaiting all already accepted Task statuses.
    #[cfg(test)]
    pub(super) hold_status_for_test: Option<(novarocks_execution_types::TaskIdentity, bool)>,
    #[cfg(test)]
    pub(super) deferred_status_fact_for_test: Option<(
        novarocks_worker_decisions::observation::CoveredObservationFact,
        usize,
    )>,
    #[cfg(test)]
    pub(super) delayed_status_for_test: Option<EffectTicket<WorkerAction>>,
    #[cfg(test)]
    pub(super) first_status_revision_for_test: Option<u64>,

    // The original close action can await its real host job
    // without blocking unrelated stop/release effects in the same batch.
    pub(super) close_fanout:
        Option<super::task_io::node_execution_admission::NodeExecutionCloseFanout>,
    pub(super) actor_seal: Option<EffectTicket<WorkerAction>>,
    pub(super) root_release_after: Option<novarocks_execution_types::TaskIdentity>,
    pub(super) root_release_finished: bool,
    pub(super) effect_scan_remaining: usize,
    pub(super) effect_scan_version: Option<u64>,
    pub(super) failure_after: Option<novarocks_control_runtime_core::identity::BatchId>,
    pub(super) route_sweep_version: Option<u64>,
    pub(super) route_sweep_complete: bool,
    pub(super) route_after: Option<novarocks_control_runtime_core::identity::InputId>,
    pub(super) route_until: Option<novarocks_control_runtime_core::identity::InputId>,
}

#[derive(Debug)]
pub(crate) enum NodeExecutionHostProgressError {
    Host(NodeExecutionHostJobError),
    Submit(NodeExecutionSubmitError),
    Capacity(TaskCapacityError),
    Cancel(NodeExecutionCancelError),
}
impl std::fmt::Display for NodeExecutionHostProgressError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Host(error) => write!(f, "NodeExecution host progress failed: {error}"),
            Self::Submit(error) => {
                write!(f, "NodeExecution original job submission failed: {error:?}")
            }
            Self::Capacity(error) => {
                write!(f, "NodeExecution capacity notification failed: {error:?}")
            }
            Self::Cancel(error) => write!(
                f,
                "NodeExecution original queued job cancellation failed: {error:?}"
            ),
        }
    }
}
impl std::error::Error for NodeExecutionHostProgressError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Host(error) => Some(error),
            Self::Submit(NodeExecutionSubmitError::Runtime(error)) => Some(error),
            Self::Capacity(TaskCapacityError::ActorTurn(error)) => Some(error),
            Self::Cancel(NodeExecutionCancelError::Runtime(error)) => Some(error),
            Self::Submit(
                NodeExecutionSubmitError::WrongOwner
                | NodeExecutionSubmitError::StopRequired
                | NodeExecutionSubmitError::Host(_),
            )
            | Self::Capacity(
                TaskCapacityError::WrongOwner
                | TaskCapacityError::ForeignRegistration
                | TaskCapacityError::FutureRevision
                | TaskCapacityError::Queue(_),
            )
            | Self::Cancel(
                NodeExecutionCancelError::WrongOwner
                | NodeExecutionCancelError::StopRequired
                | NodeExecutionCancelError::Queue(_),
            ) => None,
        }
    }
}
impl From<NodeExecutionHostJobError> for NodeExecutionHostProgressError {
    fn from(error: NodeExecutionHostJobError) -> Self {
        Self::Host(error)
    }
}
#[derive(Debug, Default)]
pub(crate) struct NodeExecutionHostProgress {
    pub returned: usize,
    pub submitted: usize,
    pub callbacks_retired: bool,
    pub holder_retired: bool,
    pub owner_control_retired: bool,
    pub internal: Option<super::NodeExecutionInternalAdvance>,
    pub internal_source_retired: bool,
}

impl NodeExecutionHostRecord {
    /// The real action owner calls this after completion, including Direct
    /// and Reply actions at the end of an M/R callback batch. Wake the same
    /// Context inventory so its original input/report/header can retire.
    /// Publication and metadata FIFO handoffs remain their separate facts.
    pub(crate) fn complete_host_effect(
        &self,
        ticket: EffectTicket<WorkerAction>,
    ) -> Result<(), EffectCompletionRefusal<WorkerAction>> {
        let input = ticket.input;
        let task = match self.effect_producer_task(&ticket) {
            Ok(task) => task,
            Err(error) => return Err(EffectCompletionRefusal { error, ticket }),
        };
        let registration = self
            .resources
            .registration
            .as_ref()
            .expect("the original completion observer validated this registration");
        self.control_runtime
            .effect_completed_for(registration, ticket)?;
        self.notify_effect_producer_task(task);
        // A late close/seal body can outlive its already delivered reply.
        // Wake that exact original R when its own batch changes; waking only
        // the Context would leave its drained ready slot parked indefinitely.
        if let Some(request) = self
            .request_inputs
            .get(&input)
            .and_then(|work| self.resources.requests.get(work))
        {
            request.note_input_progress();
        }
        self.notify_host_progress();
        Ok(())
    }

    /// Save the exact original input's Task address before its last physical
    /// completion may retire the batch. This is observation, not publication
    /// authority, and never derives Task ownership from an R financial Scope.
    pub(crate) fn effect_producer_task(
        &self,
        ticket: &EffectTicket<WorkerAction>,
    ) -> Result<Option<novarocks_execution_types::TaskIdentity>, ActorTurnError> {
        let registration = self
            .resources
            .registration
            .as_ref()
            .ok_or(ActorTurnError::PublicationTargetMismatch)?;
        self.control_runtime.validate_registration(registration)?;
        if registration.actor() != self.actor || ticket.actor != self.actor {
            return Err(ActorTurnError::PublicationTargetMismatch);
        }
        self.control_runtime.effect_completion_observer(ticket)?;
        Ok(self
            .control_runtime
            .input_custody(self.actor, ticket.input)?
            .and_then(|custody| self.task_io.sources.get(&custody.source).copied()))
    }

    /// Call only after the same original completion succeeds. Deferred Reply
    /// owners use the saved address; this does not complete an effect twice.
    pub(crate) fn notify_effect_producer_task(
        &self,
        task: Option<novarocks_execution_types::TaskIdentity>,
    ) {
        if let Some(task) = task {
            self.notify_task_io_progress(task);
        }
    }

    /// Record an actual Task producer/Core/state transition, including a
    /// notification coalesced while its finite retirement round is running.
    pub(super) fn notify_task_io_progress(&self, task: novarocks_execution_types::TaskIdentity) {
        if let Some(
            super::TaskHostOwner::Ready(owner) | super::TaskHostOwner::Initializing(owner),
        ) = self.tasks.get(&task)
        {
            owner.pending_notice().pending();
        }
    }

    /// Move the same captured M into this original owner before submitting to
    /// physical workers. Refusal returns it untouched to the caller. Recovery
    /// through into_resources preserves this slot along with the other roles.
    pub(crate) fn stage_materialization(
        &mut self,
        job: NodeExecutionHostJob,
    ) -> Result<(), (NodeExecutionHostJobError, NodeExecutionHostJob)> {
        let Some(jobs) = &self.resources.host_jobs else {
            return Err((NodeExecutionHostJobError::WrongPhase, job));
        };
        if !job.is_materialization() || !job.belongs_to_jobs(jobs) {
            return Err((NodeExecutionHostJobError::WrongOwner, job));
        }
        let pending = &mut self.resources.pending_host_jobs;
        if pending.jobs[0].is_some() || pending.materialization_submitted {
            return Err((NodeExecutionHostJobError::WrongPhase, job));
        }
        pending.jobs[0] = Some(job);
        self.notify_host_progress();
        Ok(())
    }

    /// Permission to execute the already instructed R, not a new authority.
    /// Every condition is read from this same Context's original inventory;
    /// advancing one positive Root-idle cursor is the only self-notification.
    fn advance_release_execution_gate(&mut self, budget: usize) -> bool {
        if budget == 0
            || !self
                .resources
                .host_jobs
                .as_ref()
                .is_some_and(|jobs| jobs.release_pending())
            || !self.task_io_roots_sealed()
            || self.resources.pending_host_jobs.actor_seal.is_some()
        {
            return false;
        }
        if !self.resources.pending_host_jobs.root_release_finished {
            match self
                .resources
                .root_reads
                .next_release_root(self.resources.pending_host_jobs.root_release_after)
            {
                Some((task, true)) => {
                    self.resources.pending_host_jobs.root_release_after = Some(task);
                    self.notify_host_progress();
                    return false;
                }
                Some((_, false)) => return false,
                None => self.resources.pending_host_jobs.root_release_finished = true,
            }
        }
        // R snapshots normal-close retention only after Finalize/Retire and
        // actual Task disposal, never from Core intent or a Task's terminal.
        self.tasks.is_empty() && self.task_io.is_idle()
    }

    pub(super) fn notify_host_progress(&self) {
        if let Some(notice) = &self.resources.notice {
            notice.notify();
        }
    }

    /// Called by this Context's host owner after an original ready notice or
    /// Context effect completion. No foreign getter, destructor or host call
    /// runs here. A failure retains all original pending jobs in this owner.
    /// This turn does not remove an actor/Scope or assert whole Context exit.
    /// Physical Full retains the same job and waits for the original capacity
    /// revision. Closure, failure and invariant refusals remain typed errors.
    pub(crate) fn advance_host_io(
        &mut self,
        handles: &NodeExecutionExecutorHandles,
        ports: &super::task_io::TaskIoPorts,
    ) -> Result<NodeExecutionHostProgress, NodeExecutionHostProgressError> {
        self.advance_host_io_for_owner(handles, ports, None, 3)
    }

    pub(super) fn advance_host_io_for_owner(
        &mut self,
        handles: &NodeExecutionExecutorHandles,
        ports: &super::task_io::TaskIoPorts,
        failed: Option<&super::failure::ScopePublicationsDrained<'_>>,
        budget: usize,
    ) -> Result<NodeExecutionHostProgress, NodeExecutionHostProgressError> {
        {
            let jobs = self
                .resources
                .host_jobs
                .as_ref()
                .ok_or(NodeExecutionHostJobError::WrongPhase)?;
            if !handles.accepts_owner(jobs) {
                return Err(NodeExecutionHostJobError::WrongOwner.into());
            }
        }
        if failed.is_some() {
            crate::control_runtime::lifecycle_read::publish_final_node_execution(
                &self.final_info,
                Err(novarocks_execution_types::OperationOutcome::OwnerFailed),
            );
        } else if !self.seal_reported && self.final_info.borrow().is_some() {
            self.seal_reported = true;
            self.resources
                .internal
                .note_observation(super::internal::ObservationEvent::FiltersSealed);
        }
        let release_ready = self.advance_release_execution_gate(budget);
        let jobs = self
            .resources
            .host_jobs
            .as_ref()
            .expect("same original NodeExecution jobs after metadata progress");
        let mut progress = NodeExecutionHostProgress::default();
        if let Some(stage) = failed {
            let returns = jobs.poll_failed_returns(stage, budget)?;
            progress.returned = returns.observed;
        } else {
            progress.returned = jobs.poll_returns()?;
        }
        if let Some(registry) = &self.resources.work_registry {
            registry
                .retire_ready(budget)
                .map_err(NodeExecutionHostJobError::Work)?;
        }
        if failed.is_none() && !jobs.release_delivered() {
            if let Some(cause) = self
                .resources
                .work_registry
                .as_ref()
                .and_then(super::work_issuer::NodeExecutionWorkRegistry::take_delivery_failure)
            {
                let mut submitted = false;
                for original in self.tasks.values() {
                    let (super::TaskHostOwner::Ready(task)
                    | super::TaskHostOwner::Initializing(task)) = original
                    else {
                        continue;
                    };
                    let port = task.port();
                    if let Some(phase) = port.live_failure_phase() {
                        port.submit(novarocks_execution_types::TaskConclusionProposal::Failed {
                            cause:
                                novarocks_execution::runtime::task::ExecutionFailure::from_domain(
                                    cause.clone(),
                                ),
                            phase,
                        });
                        submitted = true;
                    }
                }
                if !submitted {
                    self.resources.internal.note_work_failure();
                }
            }
            if jobs.fault().is_some() || self.ready_notice().has_work_failure() {
                self.resources.internal.note_work_failure();
            }
        }
        progress.callbacks_retired = match failed {
            Some(stage) => jobs.retire_failed_callbacks(stage, budget)?,
            None => jobs.retire_callbacks()?,
        };
        progress.holder_retired = jobs.retire_holder()?;
        progress.owner_control_retired = self
            .resources
            .owner_control
            .close()
            .map_err(NodeExecutionHostJobError::ActorTurn)?;
        progress.internal = Some(
            self.resources
                .internal
                .advance()
                .map_err(NodeExecutionHostJobError::ActorTurn)?,
        );

        if let Some(super::NodeExecutionInternalAdvance::Opened(work)) = progress.internal {
            if let Some(request) = self.resources.requests.get_mut(&work) {
                request.observation_bound();
            }
            // A disconnect or replacement may already be queued behind it.
            self.notify_host_progress();
        }

        let stopped = jobs
            .scope_stopped()
            .map_err(NodeExecutionHostJobError::Runtime)?;
        if let Some(stage) = failed {
            // The actual drained failure stage authorizes only R's original
            // instruction. Its body still crosses the same physical gate.
            jobs.request_failed_release(stage)?;
        }
        let registration = self.registration().clone();
        let capacity = handles.capacity_signal();
        let pending = &mut self.resources.pending_host_jobs;
        if stopped && pending.materialization_submitted && !pending.materialization_cancel_checked {
            // Cancel and physical pop arbitrate in the original queue. A pop
            // win supplies no exit fact and requires no replacement job.
            match handles.cancel_materialization(jobs) {
                Ok(original) => {
                    assert!(pending.jobs[0].is_none());
                    pending.jobs[0] = Some(original);
                    pending.materialization_submitted = false;
                }
                Err(NodeExecutionCancelError::Queue(FairQueueError::UnknownWork)) => {}
                Err(error) => return Err(NodeExecutionHostProgressError::Cancel(error)),
            }
            pending.materialization_cancel_checked = true;
        }
        if release_ready && pending.jobs[1].is_none() {
            pending.jobs[1] = jobs.take_release_job()?;
        }
        if pending.jobs[2].is_none()
            && pending.actor_seal.is_none()
            && self.tasks.is_empty()
            && self.task_io.is_idle()
        {
            // Process-owned R metadata can remain live. M/R retirement and
            // the original Root/capture gates, rather than an R map census,
            // decide whether this hot holder can actually be destroyed.
            pending.jobs[2] =
                jobs.take_holder_disposal_with_roots(&mut self.resources.root_reads)?;
        }
        for (index, slot) in pending.jobs.iter_mut().enumerate() {
            let Some(original) = slot.take() else {
                continue;
            };
            // Observe before submission: a physical tail racing the returned
            // Full is retained by register_waiter's post-insertion check.
            let before = capacity.revision();
            let submitted = if index == 0 && stopped {
                handles.try_submit_stopped(original)
            } else {
                handles.try_submit(original, ports.lifecycle.as_ref())
            };
            if let Err((error, original)) = submitted {
                *slot = Some(original);
                if matches!(
                    error,
                    NodeExecutionSubmitError::Host(HostSubmitError::Queue(
                        FairQueueError::Full | FairQueueError::GroupFull
                    ))
                ) {
                    capacity
                        .register_waiter(&registration, before)
                        .map_err(NodeExecutionHostProgressError::Capacity)?;
                    // Independent cleanup jobs may still enter their pool.
                    continue;
                }
                return Err(NodeExecutionHostProgressError::Submit(error));
            }
            if index == 0 && !stopped {
                pending.materialization_submitted = true;
            }
            progress.submitted += 1;
        }
        progress.internal_source_retired = self
            .retire_internal_source()
            .map_err(NodeExecutionHostJobError::ActorTurn)?;
        Ok(progress)
    }
}
