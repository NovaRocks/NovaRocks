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

use super::super::execution_job::Accepted;
use super::*;
use novarocks_execution_types::{TaskConclusion, TerminationDetail};
use novarocks_worker_decisions::convergence::TaskConvergenceSnapshot;

impl NodeTask {
    pub(super) fn perform(&mut self) -> Result<(), CoreError> {
        while !self.effects.is_empty() {
            for effect in std::mem::take(&mut self.effects) {
                match effect {
                    Effect::HeaderDecided { decision } => {
                        self.report(Report::HeaderDecided);
                        let body = match decision.outcome {
                            Ok(_) => WorkerControlReplyBody::NodeExecution(
                                decision.acknowledgement.ok_or(CoreError::IllegalFact)?,
                            ),
                            Err(refusal) => WorkerControlReplyBody::Domain(refusal),
                        };
                        let reply = Reply::Control(Arc::new(body));
                        let slot = self.initial.as_ref().ok_or(CoreError::IllegalFact)?.clone();
                        self.answer_slot(
                            self.route.published.header.operation,
                            OperationKind::CreationHeader,
                            slot,
                            reply,
                        );
                        self.initial = None;
                    }
                    Effect::Reply(settlement) => self.answer(settlement)?,
                    Effect::Subscribe {
                        request,
                        generation,
                        resume_revision,
                    } => {
                        let result = self.subscriptions.open(generation, resume_revision);
                        if let Ok(stream) = &result {
                            self.decide(Input::SubscriptionOpened {
                                generation,
                                id: stream.id(),
                            })?;
                        }
                        if let Err(unobserved) = self.streams[&request].commit(result) {
                            drop(unobserved)
                        }
                    }
                    Effect::Accept {
                        task,
                        payload,
                        measured_bytes,
                    } => self.accept(task, payload, measured_bytes)?,
                    Effect::PermitStart { task } => {
                        tracing::debug!(%task,"Task start permitted");
                        if let Some(start) = self
                            .tasks
                            .get_mut(&task)
                            .unwrap()
                            .execution
                            .waits
                            .start
                            .take()
                        {
                            let _ = start.send(());
                        }
                    }
                    Effect::AcknowledgeStopped { task } => {
                        if let Some(ack) = self
                            .tasks
                            .get_mut(&task)
                            .unwrap()
                            .execution
                            .waits
                            .stopped
                            .take()
                        {
                            let _ = ack.send(());
                        }
                    }
                    Effect::PermitRetirement { task, mode } => {
                        if let Some(tx) = self
                            .tasks
                            .get_mut(&task)
                            .unwrap()
                            .execution
                            .waits
                            .retirement
                            .take()
                        {
                            let _ = tx.send(mode);
                        }
                    }
                    Effect::PublishTask {
                        task,
                        snapshot,
                        convergence,
                    } => self.status(task, snapshot, convergence)?,
                    Effect::PublishMetrics { task, snapshot } => {
                        let previous = self.snapshot(task)?;
                        self.status(task, snapshot, previous.convergence)?;
                    }
                    Effect::PublishConclusion {
                        task,
                        generation,
                        conclusion,
                        source,
                        cleanup,
                    } => {
                        if cleanup
                            && let TaskConclusion::Terminated(TerminationDetail::Failed(failure)) =
                                &conclusion
                        {
                            tracing::warn!(%task,decided=true,fact=?failure.fact(),detail=%failure.detail(),"Task cleanup error reported");
                        }
                        match &conclusion {
                            TaskConclusion::Terminated(TerminationDetail::Failed(failure)) => {
                                tracing::debug!(%task,generation,?source,phase=?failure.phase(), category=?failure.category(),"Task failure committed");
                            }
                            other => {
                                tracing::debug!(%task,generation,?other,"Task conclusion committed")
                            }
                        }
                        if let Some(previous) = self.tasks[&task]
                            .execution
                            .control
                            .publish(generation, conclusion, source)
                        {
                            self.dispose(previous);
                        }
                    }
                    Effect::PublishDiagnostics { task, diagnostics } => {
                        let mut snapshot = self.snapshot(task)?;
                        let known = snapshot.diagnostics.entries().len();
                        for entry in diagnostics.entries.iter().skip(known) {
                            if entry.cleanup {
                                tracing::warn!(%task,decided=false,fact=?entry.fact,detail=%entry.detail,"Task cleanup error reported");
                            }
                        }
                        snapshot.diagnostics =
                            TaskSecondaryDiagnosticsSnapshot::from_protocol(&diagnostics)
                                .ok_or(CoreError::IllegalFact)?;
                        self.tasks[&task].binding.commit(snapshot);
                    }
                    Effect::PublishFinalCounters(counters) => {
                        let task = counters.identity();
                        let mut snapshot = self.snapshot(task)?;
                        snapshot.counters = Some(counters);
                        self.tasks[&task].binding.commit(snapshot);
                        let totals = self.core().final_task_info(task).cloned();
                        self.services.task_info.stop(task, totals);
                        #[cfg(novarocks_dev_controls)]
                        publication::observe(
                            &self.services.execution.ports,
                            crate::TaskProtocolEvent::TaskUsage {
                                identity: task,
                                source: "stop",
                                version: counters.version().get(),
                                counters: counters.final_counters(),
                                user_memory: None,
                            },
                        );
                        self.publish(CoveredObservationFact::FinalCounters(counters))?;
                    }
                    Effect::LocalTaskProgress {
                        task,
                        snapshot: progress,
                        ..
                    } => {
                        let mut snapshot = self.snapshot(task)?;
                        snapshot.convergence = progress;
                        self.tasks[&task].binding.commit(snapshot);
                    }
                    Effect::AssignDeliverySource { source, tasks } => {
                        for task in tasks {
                            self.tasks[&task]
                                .execution
                                .control
                                .port
                                .claim_delivery(source);
                        }
                        self.dispose(self.task_jobs.finish_delivery(source));
                    }
                    Effect::DisposeSource { task, source } => {
                        self.dispose(self.tasks[&task].execution.control.port.discard(source))
                    }
                    Effect::StopTask { task } => self.tasks[&task].execution.control.signal(),
                    Effect::ApplyTaskDomain {
                        request,
                        task,
                        change,
                        ..
                    } => self.apply(request, task, change)?,
                    Effect::ApplyNodeExecutionDomain {
                        request,
                        progression,
                        ..
                    } => self.apply_shared(request, progression)?,
                    Effect::CompareCredential { request, .. } => {
                        let Some(RequestKind::Advance(update, ..)) =
                            self.replies[&request].body.as_deref()
                        else {
                            return Err(CoreError::IllegalFact);
                        };
                        let NodeExecutionDomainUpdate::Credential(credential) = update.domain()
                        else {
                            return Err(CoreError::IllegalFact);
                        };
                        self.decide(Input::CredentialCompared {
                            operation: request,
                            same_material: self.matches_credential(credential),
                        })?;
                    }
                    Effect::CloseExternalAdmission { close, retention } => {
                        self.close_admission(close, retention);
                    }
                    Effect::SealRoot { reason } => self.seal_all(reason),
                    Effect::ReleaseHost => self.release(),
                    Effect::Expired => {
                        if let Some(filters) = self.final_filters.take() {
                            self.dispose(filters);
                        }
                        self.report(Report::RetentionExpired)
                    }
                    Effect::Remove => self.removing = true,
                }
            }
            // Conclusions of the same decision are published by now, so a
            // source woken by its endpoint finds why its Task ended.
            let board = &self.route.published;
            if let Some(&close) = board.closed.get() {
                board.data.seal_endpoints(close.into());
            }
        }
        Ok(())
    }
    fn accept(
        &mut self,
        task: TaskIdentity,
        payload: PayloadId,
        bytes: u64,
    ) -> Result<(), CoreError> {
        let token = NonZeroU64::new(payload.0).ok_or(CoreError::IllegalFact)?;
        let waiting = self.replies.get_mut(&token).ok_or(CoreError::IllegalFact)?;
        let RequestKind::Create {
            request,
            input,
            ingress,
            ..
        } = *waiting.body.take().ok_or(CoreError::IllegalFact)?
        else {
            return Err(CoreError::IllegalFact);
        };
        let descriptor = Arc::new(request.descriptor().clone());
        let binding = Arc::new(TaskReadBinding::new(task));
        let execution = self.services.execution.accept(
            &self.inbox.sender,
            self.task_jobs.as_ref(),
            &mut self.business,
            Accepted {
                #[cfg(novarocks_dev_controls)]
                binding: binding.clone(),
                descriptor,
                input,
                ingress,
                bytes,
                info_update_interval: self.route.published.header.timing.task_info_update_interval,
            },
        )?;
        self.services
            .task_info
            .accept(task, binding.clone(), execution.statistics.clone());
        self.route
            .published
            .controls
            .write()
            .expect("execution controls")
            .insert(task, (payload, Arc::downgrade(&execution.control)));
        self.tasks.insert(
            task,
            Task {
                execution,
                binding: binding.clone(),
                endpoints: None,
                exited: false,
            },
        );
        self.route
            .published
            .tasks
            .write()
            .expect("published Tasks")
            .insert(task, binding);
        tracing::debug!(%task,bytes,"Task accepted for preparation");
        Ok(())
    }
    pub(super) fn snapshot(&self, task: TaskIdentity) -> Result<TaskReadSnapshot, CoreError> {
        self.tasks[&task]
            .binding
            .snapshot()
            .map(|s| (*s).clone())
            .map_err(|_| CoreError::IllegalFact)
    }
    fn status(
        &mut self,
        task: TaskIdentity,
        status: TaskStatus,
        convergence: TaskConvergenceSnapshot,
    ) -> Result<(), CoreError> {
        let row = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
        let mut snapshot = TaskReadSnapshot::new(status.clone(), convergence);
        if let Ok(previous) = row.binding.snapshot() {
            snapshot.counters = previous.counters;
            snapshot.diagnostics = previous.diagnostics.clone();
        }
        let commit = status
            .dynamic_filters()
            .and_then(|filter| row.execution.filters.commit(filter.version()));
        if status.is_terminal()
            && let Some(read) = row.execution.filters.seal()
            && let Some(final_filters) = self.final_filters.as_mut()
        {
            final_filters.insert(task, read);
        }
        let event = row.binding.commit(snapshot);
        #[cfg(novarocks_dev_controls)]
        if let Some(counters) = status.execution_counters() {
            publication::observe(
                &self.services.execution.ports,
                crate::TaskProtocolEvent::TaskUsage {
                    identity: task,
                    source: if status.is_terminal() {
                        "terminal"
                    } else {
                        "running"
                    },
                    version: status.version().get(),
                    counters,
                    user_memory: status.resources().memory_reservation_bytes(),
                },
            );
        }
        self.publish(CoveredObservationFact::Status(status))?;
        if let Some(commit) = commit {
            self.cleanup_job(move || commit.finish())
        }
        if let Some(event) = event {
            self.services
                .task_info
                .settle(task, self.services.clock.now());
            publication::observe(&self.services.execution.ports, event)
        }
        Ok(())
    }
    fn publish(&mut self, fact: CoveredObservationFact) -> Result<(), CoreError> {
        self.subscriptions.publish(fact).map(drop).map_err(|error| {
            tracing::error!(node=?self.instance.node,%error,"Task observation publication failed");
            CoreError::IllegalFact
        })
    }
    pub(super) fn blocking(&mut self, key: NodeJob, step: impl FnOnce() + Send + 'static) {
        if matches!(key, NodeJob::Apply(_) | NodeJob::ApplyShared) {
            self.route
                .published
                .applying
                .lock()
                .expect("node update times")
                .insert(key, Instant::now());
        }
        assert!(
            self.business
                .spawn_blocking(&self.services.execution.executor, key, step)
                .is_ok(),
            "node accepts work before close"
        )
    }
    pub fn dispose<T: Send + 'static>(&mut self, value: T) {
        self.cleanup_job(move || drop(value))
    }
    fn cleanup_job(&mut self, step: impl FnOnce() + Send + 'static) {
        let key = NodeJob::Dispose(self.next_id().get());
        assert!(
            self.cleanup
                .spawn_blocking(&self.services.execution.executor, key, step)
                .is_ok()
        );
    }
    pub fn seal(&mut self, seal: RootSeal) {
        assert!(
            self.cleanup
                .spawn_blocking(
                    &self.services.execution.executor,
                    NodeJob::SealRoot(seal.task),
                    seal.finish
                )
                .is_ok()
        );
    }
    pub fn seal_all(&mut self, reason: RootRetentionClose) {
        for seal in self.route.published.data.seal_roots(reason) {
            self.seal(seal)
        }
    }
    pub fn close_admission(&mut self, close: NodeExecutionClose, retention: RetentionOrigin) {
        let board = &self.route.published;
        let _ = board.retention.set(retention);
        let first_close = board.closed.set(close).is_ok();
        let abandoned = matches!(
            close,
            NodeExecutionClose::Abort(crate::NodeExecutionAbortOrigin::LocalAbandonment)
        );
        if first_close {
            let since_last_access_ms = abandoned.then(|| {
                let idle = self
                    .services
                    .clock
                    .now()
                    .saturating_duration_since(self.route.access.load());
                u64::try_from(idle.as_millis()).unwrap_or(u64::MAX)
            });
            tracing::debug!(node=?self.instance.node,?close,since_last_access_ms,"Worker node execution closing");
        }
        self.local.begin_cleanup();
        self.observe_node_cleanup();
        if first_close && abandoned {
            self.observe_lifecycle(crate::NodeExecutionLifecycleFact::LocalAbandoned);
        }
        self.business.close(tokio::time::Instant::now());
    }
    // A Task owns its preparation, execution and receiver cleanup. Waiting
    // for it alone must not also detach its parent. A shared update can
    // still be in flight, and release starts its own work after the join.
    pub(super) fn observe_node_cleanup(&self) {
        let board = &self.route.published;
        let child = !board
            .controls
            .read()
            .expect("execution controls")
            .is_empty();
        let updating = board
            .applying
            .lock()
            .expect("node update times")
            .contains_key(&NodeJob::ApplyShared);
        self.local.set_own_activity(!child || updating, !child);
    }
    fn observe_lifecycle(&self, fact: crate::NodeExecutionLifecycleFact) {
        self.services.execution.ports.try_observe_node_execution(
            crate::NodeExecutionLifecycleEvent {
                node_execution: self.instance.node,
                close_epoch: self.instance.id.get(),
                fact,
            },
        );
    }
    pub fn release(&mut self) {
        if self.release_started {
            return;
        }
        let host = self.shared.clone();
        let data = self.route.published.data.clone();
        let executor = self.services.execution.executor.clone();
        let released = self.released.clone();
        self.local.set_own_activity(true, true);
        assert!(
            self.cleanup
                .spawn(&self.services.coordinator, NodeJob::Release, async move {
                    let _ = released.set(host.release(executor, data).await);
                })
                .is_ok()
        );
        self.release_started = true;
    }
    // The sealing message and release (including supervisor recovery)
    // can carry the same evidence. Only the first publication is observable.
    pub(super) fn publish_final_info(&self, result: publication::FinalNodeExecutionResult) {
        let runtime_filter = result
            .as_ref()
            .map(|evidence| evidence.runtime_filter_observation())
            .unwrap_or(crate::RuntimeFilterSealObservation::Unavailable);
        if publication::publish_final_node_execution(&self.route.published.final_info, result) {
            publication::observe(
                &self.services.execution.ports,
                crate::TaskProtocolEvent::RuntimeFiltersSealed {
                    node_execution: self.instance.node,
                    runtime_filter,
                },
            );
        }
    }
    pub fn publish_release(&mut self) {
        let board = &self.route.published;
        let result = self
            .released
            .get()
            .and_then(|released| released.evidence.clone())
            .ok_or(OperationOutcome::Gone);
        self.publish_final_info(result);
        let credential = board.credential.write().expect("node credential").take();
        // Decided Tasks answer reads from protocol snapshots. Release producers and controls now.
        let retired = std::mem::take(&mut self.tasks);
        self.dispose((credential, retired));
        self.local.exited();
        self.release_published = true;
        if let Some(&NodeExecutionClose::Abort(origin)) = self.route.published.closed.get() {
            self.observe_lifecycle(crate::NodeExecutionLifecycleFact::AbortConverged(origin));
        }
        self.route.published.retired.store(true, Ordering::Release);
        let execution = self.instance.node.query_execution_id();
        tracing::debug!(
            query_high=execution.query_id().high(),
            query_low=execution.query_id().low(),
            attempt=execution.attempt_id().get(),
            backend=%self.instance.node.worker_process_id(),
            node=?self.instance.node,
            normal_close_retained=?self.released.get().map(|released| released.normal_close),
            "{}", novarocks_observation_markers::NODE_RESOURCES_RETIRED
        );
    }
}
