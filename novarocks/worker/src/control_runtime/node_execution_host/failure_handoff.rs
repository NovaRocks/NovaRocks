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

//! Failed Core cleanup drives the same Task, request and M/R/H originals.
//! The live supervisor owns one serial physical-disposal capture position.

use super::*;
use crate::control_runtime::node_execution_host::{
    NodeExecutionIoHandoffError,
    task_io::{TaskIoHostJob, TaskIoPorts},
};

impl NodeExecutionHostRecord {
    pub(in crate::control_runtime::node_execution_host) fn failed_owner_completed(&self) -> bool {
        self.resources.teardown.failed_owner_completed
    }

    pub(in crate::control_runtime::node_execution_host) fn failure_tail_started(&self) -> bool {
        self.resources.failure.as_ref().is_some_and(|original| {
            original.completed_tail_input.is_some()
                || original
                    .physical
                    .as_ref()
                    .is_some_and(|(purpose, _)| *purpose == FailurePhysicalPurpose::FinalCarrier)
        })
    }

    /// One original rich/neutral capture is physically disposed at a time.
    /// Queue refusal preserves the original job in the existing physical lane.
    fn queue_failed_capture(
        &mut self,
        original: &mut ScopeFailureOwner,
        purpose: FailurePhysicalPurpose,
        capture: super::super::failure_tail::FailureTail,
        job: super::super::failure_tail::FailureTailJob,
        ports: &TaskIoPorts,
    ) -> Result<(), NodeExecutionIoHandoffError> {
        assert!(original.physical.is_none(), "one prepaid failure capture");
        original.physical = Some((purpose, capture));
        self.queue_task_cleanup(TaskIoHostJob::FailureTail(job), ports)
            .map_err(NodeExecutionIoHandoffError::Task)
    }

    fn observe_failed_capture(
        &mut self,
        original: &mut ScopeFailureOwner,
    ) -> Result<bool, NodeExecutionIoHandoffError> {
        let Some((purpose, capture)) = &original.physical else {
            return Ok(true);
        };
        if !capture.actual_exit_observed() || *purpose == FailurePhysicalPurpose::FinalCarrier {
            return Ok(false);
        }
        let task = match purpose {
            FailurePhysicalPurpose::Projection(task) | FailurePhysicalPurpose::Neutral(task) => {
                *task
            }
            FailurePhysicalPurpose::RetirementProjection(task) => {
                let task = *task;
                self.complete_failed_retirement_projection(task)
                    .map_err(NodeExecutionIoHandoffError::Task)?;
                task
            }
            FailurePhysicalPurpose::FinalCarrier => unreachable!("checked final carrier"),
        };
        original.physical = None;
        if let Some(TaskHostOwner::Ready(owner) | TaskHostOwner::Initializing(owner)) =
            self.tasks.get(&task)
        {
            owner.pending_notice().pending();
        }
        Ok(true)
    }

    pub(in crate::control_runtime::node_execution_host) fn advance_failed_task_cleanup(
        &mut self,
        ports: &TaskIoPorts,
        budget: usize,
    ) -> Result<bool, NodeExecutionIoHandoffError> {
        let mut original =
            self.resources
                .failure
                .take()
                .ok_or(NodeExecutionIoHandoffError::Failure(
                    FailurePublicationError::NotStarted,
                ))?;
        let result = self.advance_failed_tasks_owned(&mut original, ports, budget);
        self.resources.failure = Some(original);
        result
    }

    fn advance_failed_tasks_owned(
        &mut self,
        original: &mut ScopeFailureOwner,
        ports: &TaskIoPorts,
        budget: usize,
    ) -> Result<bool, NodeExecutionIoHandoffError> {
        original
            .drained()
            .map_err(NodeExecutionIoHandoffError::Failure)?
            .validate(&self.control_runtime, self.actor)
            .map_err(NodeExecutionIoHandoffError::ActorTurn)?;
        // Attach original cleanup tickets before a Source header can leave
        // its original bank. This finite pass invokes no foreign body.
        if !self.bind_failed_cleanup(original, budget)? {
            return Ok(true);
        }
        self.settle_failed_actor_effect(original, budget)?;
        self.flush_task_cleanup_pending(ports, budget)
            .map_err(NodeExecutionIoHandoffError::Task)?;
        if !self.observe_failed_capture(original)? {
            return Ok(false);
        }
        let health = ports
            .protocol_events
            .as_ref()
            .ok_or(NodeExecutionIoHandoffError::WrongOwner)?
            .execution_health();
        let author = original
            .ticket
            .as_ref()
            .ok_or(NodeExecutionIoHandoffError::WrongOwner)?
            .descriptor
            .work;
        let key = (author.scope, author.work);
        let mut after = original.refused_request_input_after;
        let request_inputs_runnable = {
            let stage = original
                .drained()
                .map_err(NodeExecutionIoHandoffError::Failure)?;
            self.advance_refused_neutral_inputs(&stage, &mut after, budget)
                .map_err(NodeExecutionIoHandoffError::Request)?
        };
        original.refused_request_input_after = after;
        if let Some((task, candidate)) = self
            .failed_retirement_candidate()
            .map_err(NodeExecutionIoHandoffError::Task)?
        {
            let port = self
                .task(task)
                .ok_or(NodeExecutionIoHandoffError::WrongOwner)?
                .port();
            let old = original
                .session_mut()
                .map_err(NodeExecutionIoHandoffError::Failure)?
                .commit_snapshot(port.publication(), candidate)
                .map_err(|(error, candidate)| {
                    drop(candidate);
                    NodeExecutionIoHandoffError::ActorTurn(error)
                })?;
            self.failed_retirement_projection_committed(task);
            let (capture, job) = super::super::failure_tail::FailureTail::projection(
                key,
                old,
                self.ready_notice().clone(),
                health.clone(),
            );
            self.queue_failed_capture(
                original,
                FailurePhysicalPurpose::RetirementProjection(task),
                capture,
                job,
                ports,
            )?;
            return Ok(false);
        }
        let mut runnable = request_inputs_runnable;
        for _ in 0..budget {
            let next = if let Some(task) = original.pending_projection_task {
                let next = original
                    .pending_projection
                    .take()
                    .expect("original refused detached projection");
                Some((
                    task,
                    crate::control_runtime::task::FailedTaskStep {
                        detached_projection: Some(next),
                        ..Default::default()
                    },
                ))
            } else {
                let stage = original
                    .drained()
                    .map_err(NodeExecutionIoHandoffError::Failure)?;
                self.next_failed_task_step(&stage, ports, budget)
                    .map_err(NodeExecutionIoHandoffError::Task)?
            };
            let Some((task, mut step)) = next else {
                break;
            };
            runnable |= step.runnable;
            if let Some(action) = step.action.take() {
                self.queue_task_cleanup(TaskIoHostJob::FailedTask(action), ports)
                    .map_err(NodeExecutionIoHandoffError::Task)?;
            }
            if let Some(root) = step.root.take() {
                let scope = self.scope().clone();
                if let Err((error, root)) =
                    self.resources
                        .root_reads
                        .adopt_installed_root(self.identity, &scope, root)
                {
                    let restored = match self.tasks.get_mut(&task) {
                        Some(TaskHostOwner::Ready(owner) | TaskHostOwner::Initializing(owner)) => {
                            owner.restore_root_node_execution_retention(root)
                        }
                        _ => Err(root),
                    };
                    if let Err(root) = restored {
                        std::mem::forget(root);
                        std::process::abort();
                    }
                    return Err(NodeExecutionIoHandoffError::Metadata(
                        NodeExecutionHostError::RootRead(error),
                    ));
                }
                self.notify_host_progress();
                runnable = true;
            }
            if let Some(neutral) = step.neutral.take() {
                let (capture, job) = super::super::failure_tail::FailureTail::neutral(
                    key,
                    neutral,
                    self.ready_notice().clone(),
                    health.clone(),
                );
                self.queue_failed_capture(
                    original,
                    FailurePhysicalPurpose::Neutral(task),
                    capture,
                    job,
                    ports,
                )?;
                break;
            }
            if let Some(next) = step.detached_projection.take() {
                let port = match self.tasks.get(&task) {
                    Some(TaskHostOwner::Ready(owner) | TaskHostOwner::Initializing(owner)) => {
                        owner.port()
                    }
                    _ => return Err(NodeExecutionIoHandoffError::WrongOwner),
                };
                let old = match original
                    .session_mut()
                    .map_err(NodeExecutionIoHandoffError::Failure)?
                    .commit_snapshot(port.publication(), next)
                {
                    Ok(old) => old,
                    Err((error, next)) => {
                        original.pending_projection_task = Some(task);
                        original.pending_projection = Some(next);
                        return Err(NodeExecutionIoHandoffError::ActorTurn(error));
                    }
                };
                original.pending_projection_task = None;
                let (capture, job) = super::super::failure_tail::FailureTail::projection(
                    key,
                    old,
                    self.ready_notice().clone(),
                    health.clone(),
                );
                self.queue_failed_capture(
                    original,
                    FailurePhysicalPurpose::Projection(task),
                    capture,
                    job,
                    ports,
                )?;
                break;
            }
            if step.ready_for_disposal {
                let stage = original
                    .drained()
                    .map_err(NodeExecutionIoHandoffError::Failure)?;
                runnable |= self
                    .retire_failed_task_owner(&stage, task, ports)
                    .map_err(NodeExecutionIoHandoffError::Task)?;
            }
        }
        let stage = original
            .drained()
            .map_err(NodeExecutionIoHandoffError::Failure)?;
        runnable |= self
            .advance_failed_task_disposals(&stage, ports, budget)
            .map_err(NodeExecutionIoHandoffError::Task)?;
        Ok(runnable || self.failed_task_ready())
    }

    pub(in crate::control_runtime::node_execution_host) fn advance_failed_cleanup_tail(
        &mut self,
        ports: &TaskIoPorts,
        budget: usize,
    ) -> Result<bool, NodeExecutionIoHandoffError> {
        if budget == 0 || self.failed_owner_completed() {
            return Ok(false);
        }
        let Some(mut original) = self.resources.failure.take() else {
            return Ok(false);
        };
        let result = self.advance_failed_tail_owned(&mut original, ports, budget);
        if result.as_ref().is_ok_and(|(_, completed)| *completed) {
            self.resources.teardown.failed_owner_completed = true;
        } else {
            self.resources.failure = Some(original);
        }
        result.map(|(runnable, _)| runnable)
    }

    fn advance_failed_tail_owned(
        &mut self,
        original: &mut ScopeFailureOwner,
        ports: &TaskIoPorts,
        budget: usize,
    ) -> Result<(bool, bool), NodeExecutionIoHandoffError> {
        self.flush_task_cleanup_pending(ports, budget)
            .map_err(NodeExecutionIoHandoffError::Task)?;
        if let Some(input) = original.completed_tail_input {
            self.control_runtime
                .retire_input(self.actor, input)
                .map_err(NodeExecutionIoHandoffError::ActorTurn)?;
            original.completed_tail_input = None;
            self.notify_host_progress();
            return Ok((true, true));
        }
        if let Some((FailurePhysicalPurpose::FinalCarrier, capture)) = &original.physical {
            if !capture.actual_exit_observed() {
                return Ok((false, false));
            }
            original
                .close_session()
                .map_err(NodeExecutionIoHandoffError::Failure)?;
            let ticket = original
                .ticket
                .take()
                .ok_or(NodeExecutionIoHandoffError::WrongOwner)?;
            let input = ticket.input;
            if let Err(refusal) = self.complete_host_effect(ticket) {
                original.ticket = Some(refusal.ticket);
                return Err(NodeExecutionIoHandoffError::ActorTurn(refusal.error));
            }
            original.completed_tail_input = Some(input);
            self.control_runtime
                .retire_input(self.actor, input)
                .map_err(NodeExecutionIoHandoffError::ActorTurn)?;
            original.completed_tail_input = None;
            original.physical = None;
            self.notify_host_progress();
            return Ok((true, true));
        }
        self.start_failed_tail(original, ports, budget)
    }

    fn start_failed_tail(
        &mut self,
        original: &mut ScopeFailureOwner,
        ports: &TaskIoPorts,
        budget: usize,
    ) -> Result<(bool, bool), NodeExecutionIoHandoffError> {
        original
            .drained()
            .map_err(NodeExecutionIoHandoffError::Failure)?
            .validate(&self.control_runtime, self.actor)
            .map_err(NodeExecutionIoHandoffError::ActorTurn)?;
        if !self.tasks.is_empty()
            || !self.task_io.is_idle()
            || !self.resources.requests.is_empty()
            || !self.resources.request_partials.is_empty()
            || !self.resources.routes.is_empty()
            || original.physical.is_some()
            || original.pending_projection.is_some()
            || self.resources.pending_host_jobs.actor_effect.is_some()
            || self
                .resources
                .pending_host_jobs
                .close_fanout
                .iter()
                .any(|f| f.ticket.is_some())
            || self.resources.pending_host_jobs.actor_seal.is_some()
        {
            return Ok((false, false));
        }
        let jobs = self
            .resources
            .host_jobs
            .as_ref()
            .ok_or(NodeExecutionIoHandoffError::WrongOwner)?;
        if !jobs
            .holder_disposed(
                &self.control_runtime,
                self.actor,
                self.identity,
                self.scope(),
            )
            .map_err(NodeExecutionIoHandoffError::Host)?
        {
            return Ok((false, false));
        }
        let stage = original
            .drained()
            .map_err(NodeExecutionIoHandoffError::Failure)?;
        if !self
            .resources
            .owner_control
            .withdraw_failed(&stage)
            .map_err(NodeExecutionIoHandoffError::ActorTurn)?
        {
            return Ok((false, false));
        }
        let ticket = original
            .ticket
            .as_ref()
            .ok_or(NodeExecutionIoHandoffError::WrongOwner)?;
        if !self
            .resources
            .internal
            .ready_for_failure_tail(ticket.input)
            .map_err(NodeExecutionIoHandoffError::ActorTurn)?
        {
            return Ok((false, false));
        }
        if !self
            .dispatch
            .drain_failed_index_turn(&self.control_runtime, budget)
            .map_err(NodeExecutionIoHandoffError::Dispatch)?
        {
            return Ok((true, false));
        }
        let key = (ticket.descriptor.work.scope, ticket.descriptor.work.work);
        let health = ports
            .protocol_events
            .as_ref()
            .ok_or(NodeExecutionIoHandoffError::WrongOwner)?
            .execution_health();
        let payload = self
            .control_runtime
            .take_failure_payload(self.actor)
            .map_err(NodeExecutionIoHandoffError::ActorTurn)?
            .ok_or(NodeExecutionIoHandoffError::WrongOwner)?;
        let (capture, job) = super::super::failure_tail::FailureTail::original(
            key,
            payload,
            self.ready_notice().clone(),
            health,
        );
        self.queue_failed_capture(
            original,
            FailurePhysicalPurpose::FinalCarrier,
            capture,
            job,
            ports,
        )?;
        Ok((false, false))
    }

    fn settle_failed_actor_effect(
        &mut self,
        original: &ScopeFailureOwner,
        budget: usize,
    ) -> Result<(), NodeExecutionIoHandoffError> {
        if budget == 0 {
            return Ok(());
        }
        let Some(ticket) = self.resources.pending_host_jobs.actor_effect.take() else {
            return Ok(());
        };
        let stage = original
            .drained()
            .map_err(NodeExecutionIoHandoffError::Failure)?;
        if let WorkerAction::NodeExecution(
            novarocks_worker_decisions::node_execution::NodeExecutionEffect::LoadInput {
                task,
                payload,
                ..
            },
        ) = &ticket.effect
        {
            let (task, payload, input) = (*task, *payload, ticket.input);
            if ticket.actor != self.actor {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                return Err(NodeExecutionIoHandoffError::WrongOwner);
            }
            // Verify the original ticket origin and Started/Published record
            // before any same-number descriptor can select an unused holder.
            if let Err(error) = self.control_runtime.effect_completion_observer(&ticket) {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                return Err(NodeExecutionIoHandoffError::ActorTurn(error));
            }
            if let Some(TaskHostOwner::Initializing(owner)) = self.tasks.get(&task) {
                // The original constructor variant and monotonic factory bit
                // prove no loader admission was entered. Its real port and
                // Source4 continue through the general failed Task pipeline.
                if let Err(error) = owner.validate_initializing_load(&stage, &ticket) {
                    self.resources.pending_host_jobs.actor_effect = Some(ticket);
                    return Err(NodeExecutionIoHandoffError::Task(
                        task_io::TaskIoError::Host(error),
                    ));
                }
                if let Err(error) =
                    self.validate_failed_unpublished_create(&stage, input, task, payload)
                {
                    self.resources.pending_host_jobs.actor_effect = Some(ticket);
                    return Err(NodeExecutionIoHandoffError::Request(error));
                }
                if let Err(refusal) = self.complete_host_effect(ticket) {
                    self.resources.pending_host_jobs.actor_effect = Some(refusal.ticket);
                    return Err(NodeExecutionIoHandoffError::ActorTurn(refusal.error));
                }
                self.retire_failed_unpublished_create_input(&stage, input, task, payload)
                    .map_err(NodeExecutionIoHandoffError::Request)?;
                self.notify_task_io_progress(task);
                return Ok(());
            }
            // The constructor retains its exact unpublished loading origin.
            // Its local storage may have failed to bind before any port existed.
            let Some(TaskHostOwner::Unpublished(owner)) = self.tasks.get(&task) else {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                return Ok(());
            };
            if !owner.matches_loading(&ticket) {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                return Err(NodeExecutionIoHandoffError::WrongOwner);
            }
            if let Err(error) =
                self.validate_failed_unpublished_create(&stage, input, task, payload)
            {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                return Err(NodeExecutionIoHandoffError::Request(error));
            }
            let Some(TaskHostOwner::Unpublished(owner)) = self.tasks.get_mut(&task) else {
                unreachable!("same exclusively held unpublished Task");
            };
            let ready = match owner.advance_failed_unused(
                &stage,
                &self.control_runtime,
                self.actor,
                &self.ledger,
                budget,
            ) {
                Ok(ready) => ready,
                Err(error) => {
                    self.resources.pending_host_jobs.actor_effect = Some(ticket);
                    return Err(NodeExecutionIoHandoffError::Task(
                        task_io::TaskIoError::Host(error),
                    ));
                }
            };
            if !ready {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                // Only a finite set of unexposed metadata remains here.
                self.task_io.queue_owned_task(task);
                self.notify_host_progress();
                return Ok(());
            }
            // Body/captures and unused inventory really exited. Completing
            // this same LoadInput that never reached a loader does not invent
            // a TaskPhysicalExit, publication or callback return.
            if let Err(refusal) = self.complete_host_effect(ticket) {
                self.resources.pending_host_jobs.actor_effect = Some(refusal.ticket);
                return Err(NodeExecutionIoHandoffError::ActorTurn(refusal.error));
            }
            self.retire_failed_unpublished_create_input(&stage, input, task, payload)
                .map_err(NodeExecutionIoHandoffError::Request)?;
            self.task_io.queue_owned_task(task);
            self.notify_host_progress();
            return Ok(());
        }
        if matches!(
            &ticket.effect,
            WorkerAction::NodeExecution(
                novarocks_worker_decisions::node_execution::NodeExecutionEffect::RetireTask { .. }
                    | novarocks_worker_decisions::node_execution::NodeExecutionEffect::FinalizeTaskExecution { .. }
            )
        ) {
            return match self.retain_failed_retirement_ticket(ticket) {
                Ok(()) => Ok(()),
                Err((error, ticket)) => {
                    self.resources.pending_host_jobs.actor_effect = Some(ticket);
                    if matches!(
                        error,
                        task_io::TaskIoError::EffectRequiresOriginalOwner
                    ) {
                        Ok(())
                    } else {
                        Err(NodeExecutionIoHandoffError::Task(error))
                    }
                }
            };
        }
        let result = match &ticket.effect {
            WorkerAction::Reply(_) => self.finish_failed_reply_effect(&stage, ticket),
            WorkerAction::NodeExecution(
                novarocks_worker_decisions::node_execution::NodeExecutionEffect::Subscribe { .. },
            ) => self.settle_failed_subscribe(&stage, ticket),
            // A refused mechanical read preparation never ran a getter.
            // Its reply was superseded by this real failure session; any
            // already-installed Ready pin remains with the original R cell.
            // The Started ticket could not have released its dependent reply.
            WorkerAction::NodeExecution(
                novarocks_worker_decisions::node_execution::NodeExecutionEffect::PrepareReadPayload { .. },
            ) => self.complete_host_effect(ticket).map_err(|refusal| {
                (
                    crate::control_runtime::node_execution_host::requests::NodeExecutionRequestError::ActorTurn(
                        refusal.error,
                    ),
                    refusal.ticket,
                )
            }),
            // Every Task publication was positively superseded by the same
            // failure session before this stage. These never-dispatched
            // metadata handlers own no foreign body; original Source custody
            // remains in the Task and is independently drained above.
            WorkerAction::NodeExecution(
                novarocks_worker_decisions::node_execution::NodeExecutionEffect::PublishTask { .. }
                | novarocks_worker_decisions::node_execution::NodeExecutionEffect::PublishMetrics { .. }
                | novarocks_worker_decisions::node_execution::NodeExecutionEffect::LocalTaskProgress {
                    ..
                }
                | novarocks_worker_decisions::node_execution::NodeExecutionEffect::PublishConclusion { .. }
                | novarocks_worker_decisions::node_execution::NodeExecutionEffect::LocalHostReleased {
                    ..
                },
            ) => self.complete_host_effect(ticket).map_err(|refusal| {
                (
                    crate::control_runtime::node_execution_host::requests::NodeExecutionRequestError::ActorTurn(
                        refusal.error,
                    ),
                    refusal.ticket,
                )
            }),
            _ => {
                self.resources.pending_host_jobs.actor_effect = Some(ticket);
                return Ok(());
            }
        };
        if let Err((error, ticket)) = result {
            self.resources.pending_host_jobs.actor_effect = Some(ticket);
            return Err(NodeExecutionIoHandoffError::Request(error));
        }
        Ok(())
    }
}
