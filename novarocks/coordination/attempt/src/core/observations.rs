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
use crate::publication::{NodeFact, NodeInfo};
use std::sync::Arc;
use subscriptions::SubscriptionExhaustion;

impl Core {
    pub(super) fn close_counter_observation(&mut self) -> Result<(), Error> {
        if self.counters_closed {
            return Ok(());
        }
        self.counters_closed = true;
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
        }
        self.info_candidates.insert(p);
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
        // A consumer that finished in this prefix may have ended the need to
        // observe a lost node.
        self.execution.propagate_demand()?;
        let root = self.execution.root_seal_facts(false);
        for ex in losses {
            let p = ex.node_execution;
            let needs_control = root.terminal_control_required
                && root.failure != FailureReadiness::Authoritative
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
        }
        Ok(())
    }
    pub(super) fn drive_observation(&mut self) -> Result<(), Error> {
        self.counters()?;
        for p in self.execution.take_status_reconciliations() {
            self.subscriptions.reconcile(self.now, p)?;
        }
        if !self.expired && self.convergence.end.is_some_and(|end| self.now >= end) {
            self.expire_observation()?;
        }
        let abandoned = self.closed_business && self.counters_closed;
        while let Some(p) = self.info_candidates.pop_first() {
            let row = self
                .execution
                .remote_node_execution(p)
                .ok_or(Error::UnknownOperation)?;
            if row.observation_lost {
                self.settle_node(p, NodeInfo::Unreadable)?;
                continue;
            }
            if !row.counts.is_empty() {
                if abandoned && !self.keeps_counters(p) {
                    // Losing the stream also decides what its node reports.
                    self.unavailable(p)?;
                }
                continue;
            }
            let (closed, closing) = (row.closed(), row.close.is_some());
            if self.closed_business || closing {
                self.subscriptions.stop(self.now, p)?;
            }
            if self.convergence.never_established(p) {
                self.settle_node(p, NodeInfo::NeverEstablished)?;
            } else if closed {
                self.settle_node(p, NodeInfo::Readable)?;
            }
        }
        while self
            .subscriptions
            .next_deadline()
            .is_some_and(|t| t <= self.now)
        {
            let (id, _) = self.issue()?;
            match self
                .subscriptions
                .advance(&mut self.execution, self.now, id)?
            {
                SubscriptionStep::Effect(effect) => self.effects.push(effect),
                SubscriptionStep::Idle => break,
            }
        }
        Ok(())
    }
    /// Only a successful EXPLAIN ANALYZE has a plan to explain.
    fn explains(&self) -> bool {
        self.demand.profile && self.business_succeeded
    }
    /// An EXPLAIN ANALYZE waits for the counters its plan shows. A development
    /// rollup waits for the nodes it covers, unless the statement counter
    /// window already decides for it. Everything ends at the cleanup deadline.
    fn keeps_counters(&self, p: Part) -> bool {
        !self.expired
            && (self.explains()
                || (self.demand.rollup
                    && !self.demand.details
                    && self.headers[&p].material.has_runtime_filter))
    }
    fn wants_node(&self, p: Part) -> bool {
        !self.expired
            && self.headers[&p].material.has_runtime_filter
            && !self.settled_nodes.contains(&p)
            && (self.demand.rollup || self.explains())
    }
    fn settle_node(&mut self, node: Part, info: NodeInfo) -> Result<(), Error> {
        if self.wants_node(node) {
            self.settled_nodes.insert(node);
            self.emit(
                EffectClass::Publication,
                EffectBody::Publish(Publication::Node(NodeFact { node, info })),
            )?;
        }
        Ok(())
    }
    /// The cleanup deadline also ends observation, once, for every outcome.
    fn expire_observation(&mut self) -> Result<(), Error> {
        let nodes = self.headers.keys().copied().collect::<Vec<_>>();
        for &p in &nodes {
            self.settle_node(p, NodeInfo::Unreadable)?;
        }
        self.expired = true;
        self.counters_closed = true;
        self.info_candidates.extend(nodes);
        Ok(())
    }
    pub(super) fn begin_convergence(&mut self, end: Time) -> Result<(), Error> {
        let first = self.convergence.end.is_none();
        self.convergence.begin(end);
        for p in self.convergence.exact.clone().iter().copied() {
            self.shorten_close(p, end);
            if first {
                self.info_candidates.insert(p);
            }
        }
        Ok(())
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
                self.stop_close(p);
                self.unavailable(p)?;
            }
        } else {
            let original = p.worker_process_id();
            self.terminal
                .process_reply(self.now, request, original, at, observation)?;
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
        if !self.convergence.local_requested && self.execution.splits_settled() {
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
        // The local job fence must not close a status stream that still owes
        // a fact. What a read returns is never awaited here.
        if self.convergence.local_requested
            && !self.convergence.observations_closing
            && self.convergence.exact.iter().all(|&p| {
                self.execution
                    .remote_node_execution(p)
                    .unwrap()
                    .counts
                    .is_empty()
                    && !self.wants_node(p)
            })
        {
            self.convergence.observations_closing = true;
            self.emit(EffectClass::Cleanup, EffectBody::CloseObservations)?;
        }
        let local_exited = self.convergence.local_exited;
        if closure.is_some() || (local_exited && !self.convergence.local_reported) {
            self.convergence.local_reported |= local_exited;
            self.port(Output::ConvergenceProgress {
                local_exited,
                closure,
            })?;
        }
        Ok(())
    }
}
