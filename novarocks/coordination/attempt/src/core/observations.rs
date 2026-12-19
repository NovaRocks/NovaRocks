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

use super::*;
use crate::observation::controller::ObservationDisposition;
use subscriptions::SubscriptionExhaustion;

impl Core {
    pub(super) fn close_counter_observation(&mut self) -> Result<(), Error> {
        if self.counters_closed {
            return Ok(());
        }
        self.counters_closed = true;
        self.failure_counters = false;
        if self.closed_business {
            self.info_candidates.extend(self.headers.keys().copied());
        }
        Ok(())
    }
    pub(super) fn unavailable(&mut self, p: Part) -> Result<(), Error> {
        let row = self
            .execution
            .remote_node_execution_mut(p)
            .ok_or(Error::UnknownOperation)?;
        if row.observation_lost {
            return Ok(());
        }
        row.observation_lost = true;
        let tasks = std::mem::take(&mut row.counts);
        for task in tasks {
            self.emit(
                EffectClass::Publication,
                EffectBody::Publish(Publication::Counter(CounterObservation::Unavailable(task))),
            )?;
            self.execution.with_diagnostics(|c, _| c.unavailable(task));
        }
        if self.headers[&p].material.has_runtime_filter && !self.info_requests.contains_key(&p) {
            self.execution.diagnostic_sources.unavailable(p)?;
        }
        self.subscriptions.stop(self.now, p)
    }
    pub(super) fn exhaustion(&mut self, ex: SubscriptionExhaustion) -> Result<(), Error> {
        let p = ex.node_execution;
        self.unavailable(p)?;
        // A transport break and an authoritative Task failure can be
        // delivered in either order within the same original receiver pass.
        // Apply every accepted entity before choosing the terminal cause.
        self.observation_losses.push(ex);
        Ok(())
    }

    pub(super) fn settle_observation_losses(&mut self) -> Result<(), Error> {
        use crate::root_control::{FailureReadiness, RootCompletion};
        let losses = std::mem::take(&mut self.observation_losses);
        if losses.is_empty() || self.closed_business || self.terminal.terminal().is_some() {
            return Ok(());
        }
        let root = self.execution.root_seal_facts(false);
        for ex in losses {
            let p = ex.node_execution;
            let needs_control = self
                .execution
                .result_terminal_control_recovery_deadline()
                .is_some()
                && p.worker_process_id()
                    == self.execution.graph().root_identity().worker_process_id();
            if !needs_control
                && root.failure == FailureReadiness::Empty
                && ((!root.terminal_control_required
                    && root.root == RootCompletion::ExactFinished
                    && root.normal_drain_can_start)
                    || !self.execution.requires_task_observation(p))
            {
                continue;
            }
            return Err(Error::NodeExecutionUnobservable {
                backend: p.worker_process_id(),
                state: ex.state,
            });
        }
        Ok(())
    }
    pub(super) fn observe(&mut self, batch: ObservationBatch) -> Result<(), Error> {
        for item in batch.into_items() {
            let p = item.node_execution;
            if !self
                .execution
                .remote_node_execution(p)
                .is_some_and(|o| o.acknowledged())
            {
                return Err(Error::UnknownOperation);
            }
            let (disposition, ex) = match self.subscriptions.observe(self.now, item) {
                Ok(result) => result,
                Err(e) => {
                    self.unavailable(p)?;
                    return Err(e);
                }
            };
            if let Some(ex) = ex {
                self.exhaustion(ex)?;
            }
            if let ObservationDisposition::ApplyEntity(accepted) = disposition {
                self.execution.apply_covered_observation(accepted)?;
                // Seal exactly this ordered prefix, including the demand
                // withdrawn by the newly observed consumer state.
                if !self.closed_business && self.root.pending() {
                    self.execution.propagate_demand()?;
                }
                self.evaluate_root()?;
            }
        }
        Ok(())
    }
    pub(super) fn counters(&mut self) -> Result<(), Error> {
        for counters in self.execution.take_counter_changes() {
            let task = counters.identity();
            let p = self
                .execution
                .task(task.task_id())
                .unwrap()
                .node_execution();
            self.execution
                .remote_node_execution_mut(p)
                .unwrap()
                .counts
                .remove(&task);
            self.info_candidates.insert(p);
            self.emit(
                EffectClass::Publication,
                EffectBody::Publish(Publication::Counter(CounterObservation::Stopped(counters))),
            )?;
        }
        if self.closed_business && !self.expected_sent {
            self.expected_sent = true;
            let expected = self
                .execution
                .graph()
                .tasks()
                .filter_map(|node| {
                    let task = self.execution.task(node.task_id())?;
                    task.may_contribute().then_some(node.identity())
                })
                .collect::<Arc<[_]>>();
            self.emit(
                EffectClass::Publication,
                EffectBody::Publish(Publication::Counter(CounterObservation::Expected(expected))),
            )?;
            for node in self
                .execution
                .graph()
                .tasks()
                .map(|n| n.identity())
                .collect::<Vec<_>>()
            {
                if !self
                    .execution
                    .task(node.task_id())
                    .unwrap()
                    .may_contribute()
                {
                    self.execution.with_diagnostics(|c, _| c.unavailable(node));
                }
            }
        }
        Ok(())
    }
    pub(super) fn drive_observation(&mut self) -> Result<(), Error> {
        self.counters()?;
        for p in self.execution.take_status_reconciliations() {
            self.subscriptions.reconcile(self.now, p)?;
        }
        if self.failure_counters && self.convergence.end.is_some_and(|end| self.now >= end) {
            self.close_counter_observation()?;
        }
        // The statement counter window and the diagnostic windows have
        // independent owners. Revisit pending streams when either diagnostic
        // consumer leaves, even on a timer turn with no new Task facts.
        let profile = self
            .execution
            .diagnostics()
            .deadline()
            .filter(|&end| end > self.now);
        let lifecycle = self
            .convergence
            .end
            .filter(|&end| self.lifecycle_diagnostics && end > self.now);
        let demand = (profile, lifecycle);
        if self.observation_windows != demand {
            self.observation_windows = demand;
            self.info_candidates.extend(self.headers.keys().copied());
        }
        // Completion may precede BeginConvergence. A profile needs the
        // original Task stops even without RF or a client counter writer.
        // Preserve the stream until the owner supplies its cut or cancels.
        let awaiting_profile_cut = self.convergence.end.is_none()
            && self.execution.diagnostics().profile_requested()
            && matches!(self.terminal.terminal(), Some(AttemptTerminal::Completed))
            && self.terminal.stop_reason().is_none();
        for p in std::mem::take(&mut self.info_candidates) {
            let row = self
                .execution
                .remote_node_execution(p)
                .ok_or(Error::UnknownOperation)?;
            let diagnostics =
                profile.max(lifecycle.filter(|_| self.headers[&p].material.has_runtime_filter));
            // Stop and counter closure can precede the logical owner's
            // deadline. Keep an already requested RF observation alive
            // until that original deadline arrives. It cannot start a read.
            let awaiting_lifecycle_window = self.lifecycle_diagnostics
                && self.headers[&p].material.has_runtime_filter
                && self.convergence.end.is_none();
            if self.closed_business
                && self.counters_closed
                && !awaiting_profile_cut
                && profile.is_none()
                && (self.execution.diagnostics().observes_statement_details()
                    || (!awaiting_lifecycle_window && diagnostics.is_none()))
                && !row.counts.is_empty()
            {
                self.unavailable(p)?;
                continue;
            }
            if !row.counts.is_empty() || row.observation_lost {
                continue;
            }
            if self.closed_business || self.closure_started.contains_key(&p) {
                self.subscriptions.stop(self.now, p)?;
            }
            if !row.closed()
                || !self.headers[&p].material.has_runtime_filter
                || self.info_requests.contains_key(&p)
            {
                continue;
            }
            let Some(end) = diagnostics else {
                continue;
            };
            let (id, request) = self.issue()?;
            self.info_requests.insert(p, request);
            self.info_flights.insert(id);
            let deadline = end.min(
                self.now
                    .saturating_add(self.caps.for_kind(Kind::GetFinalNodeExecutionInfo).get()),
            );
            self.effects.push(AttemptEffect {
                id,
                class: EffectClass::Settlement,
                body: EffectBody::CollectNodeExecutionInfo {
                    request,
                    node_execution: p,
                    deadline,
                },
            });
        }
        while self
            .subscriptions
            .next_deadline()
            .is_some_and(|t| t <= self.now)
        {
            let (id, token) = self.issue()?;
            match self
                .subscriptions
                .advance(&mut self.execution, self.now, id, token)?
            {
                SubscriptionStep::Effect(effect) => self.effects.push(effect),
                SubscriptionStep::Idle => break,
            }
        }
        Ok(())
    }
    pub(super) fn drive_diagnostics(&mut self) -> Result<(), Error> {
        let now = self.now;
        self.execution
            .with_diagnostics(|c, s| c.after_input(now, s));
        while let Some(summary) = self
            .execution
            .with_diagnostics(|c, _| c.take_task_summary())
        {
            self.emit(
                EffectClass::Publication,
                EffectBody::Publish(Publication::TaskSummary(summary)),
            )?;
        }
        if self.execution.diagnostics().read_ready() {
            let (id, token) = self.issue()?;
            if let Some(read) = self.execution.with_diagnostics(|c, _| c.next_read(token)) {
                self.diagnostic_read = Some((id, token));
                let cap = now.saturating_add(self.caps.for_kind(Kind::GetFinalTaskInfo).get());
                let deadline = Some(read.deadline.map_or(cap, |end| end.min(cap)));
                self.effects.push(AttemptEffect {
                    id,
                    class: EffectClass::Settlement,
                    body: EffectBody::CollectDiagnostics {
                        request: read.request,
                        task: read.task,
                        stop_version: read.key.stop_version(),
                        deadline,
                    },
                });
            }
        }
        if let Some(cut) = self.execution.with_diagnostics(|c, s| {
            while c.advance(s) {}
            c.take_publication()
        }) {
            self.diagnostic_publication = Some(self.emit(
                EffectClass::Publication,
                EffectBody::Publish(Publication::Diagnostics(cut)),
            )?);
        }
        Ok(())
    }
    pub(super) fn begin_convergence(&mut self, end: Time) -> Result<(), Error> {
        let first = self.convergence.end.is_none();
        self.convergence.begin(end);
        if first {
            for p in self.convergence.exact.clone().iter().copied() {
                if !self
                    .execution
                    .remote_node_execution(p)
                    .unwrap()
                    .may_have_started()
                {
                    self.convergence.observe(p, Evidence::NeverEstablished);
                }
                self.info_candidates.insert(p);
            }
        }
        Ok(())
    }
    // The refusal of a replay does not answer the earlier, possibly sent
    // header. Membership changes may prompt another sample, but never extend
    // that header's original deadline. Expiration removes its progress row.
    pub(super) fn original_horizon(
        &self,
        original: novarocks_cluster_types::WorkerProcessId,
    ) -> OriginalHorizon {
        let remaining = self
            .execution
            .graph()
            .node_execution_on_backend(original)
            .and_then(|p| {
                self.dispatch
                    .remaining(self.headers[&p].operation, self.now)
            });
        OriginalHorizon::new(original, remaining)
    }
    pub(super) fn process(
        &mut self,
        request: Token,
        p: Part,
        at: Time,
        observation: MembershipObservation,
    ) -> Result<(), Error> {
        if let Some(&(expected, start)) = self.convergence.requests.get(&request) {
            if p != expected || at < start || at > self.now {
                return Err(schedule(
                    "process snapshot differs from its original request",
                ));
            }
            self.convergence.requests.remove(&request);
            if let MembershipObservation::ExactReplacement(other) = observation
                && other != p.worker_process_id()
            {
                self.convergence.observe(p, Evidence::WorkerProcessReplaced);
                self.unavailable(p)?;
            }
        } else {
            let original = p.worker_process_id();
            self.terminal.process_reply(
                self.now,
                request,
                original,
                at,
                observation,
                self.original_horizon(original),
            )?;
        }
        Ok(())
    }
    pub(super) fn drive_convergence(&mut self) -> Result<(), Error> {
        let Some(end) = self.convergence.end else {
            return Ok(());
        };
        if !self.closed_business {
            return Ok(());
        }
        if !self.convergence.local_requested && self.execution.split_local_close_ready() {
            self.execution.close_local_split_notices();
            self.convergence.local_requested = true;
            for p in self.convergence.exact.clone().iter().copied() {
                if !self.convergence.resolved(p) && self.now < end {
                    let (id, request) = self.issue()?;
                    self.convergence.requests.insert(request, (p, self.now));
                    self.effects.push(AttemptEffect {
                        id,
                        class: EffectClass::Settlement,
                        body: EffectBody::ObserveProcess {
                            request,
                            node_execution: p,
                        },
                    });
                }
            }
            self.emit(EffectClass::Cleanup, EffectBody::PrepareLocalConvergence)?;
        }
        let closure = self.convergence.take_closure(self.now);

        let lifecycle_runtime_filters =
            if self.lifecycle_diagnostics
                && (self.execution.diagnostic_sources.info_resolved() || self.now >= end)
            {
                self.lifecycle_diagnostics = false;
                Some(self.lifecycle_snapshot.take().unwrap_or_else(|| {
                    Arc::new(self.execution.diagnostic_sources.snapshot(self.now))
                }))
            } else {
                None
            };
        // The local pump fence must not close status streams or a diagnostic
        // reader that can still serve a consumer. Final handoff is separate
        // from both the remote acknowledgement and the local exit report.
        if self.convergence.local_requested
            && !self.convergence.observations_closing
            && !self.lifecycle_diagnostics
            && self.execution.diagnostics().deadline().is_none()
            && self.info_flights.is_empty()
            && self.diagnostic_read.is_none()
            && self.diagnostic_publication.is_none()
            && self.convergence.exact.iter().all(|p| {
                self.execution
                    .remote_node_execution(*p)
                    .unwrap()
                    .counts
                    .is_empty()
            })
        {
            self.convergence.observations_closing = true;
            self.emit(EffectClass::Cleanup, EffectBody::CloseObservations)?;
        }
        // The snapshot freezes independently of the underlying read's actual exit.
        let local_exited = self.convergence.local_exited
            && !self.lifecycle_diagnostics
            && self.info_flights.is_empty()
            && self.diagnostic_read.is_none()
            && self.diagnostic_publication.is_none();
        if closure.is_some()
            || (local_exited && !self.convergence.local_reported)
            || lifecycle_runtime_filters.is_some()
        {
            self.convergence.local_reported |= local_exited;
            self.port(Output::ConvergenceProgress {
                local_exited,
                closure,
                lifecycle_runtime_filters,
            })?;
        }
        Ok(())
    }
}
