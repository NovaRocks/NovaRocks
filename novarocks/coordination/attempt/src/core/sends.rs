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

//! Each send references its original operation, including after an unknown reply.
use super::*;
use crate::dispatch::{OperationKey, TaskSlot};
use crate::operation::{CoordinatorAction, OperationDispatchResult as D, coordinator_action};
use crate::port_projection::worker_closure;
use crate::{remote_node_execution::HeaderRequest, remote_operation::RemoteOperation};

impl Core {
    // Run on the installed attempt before issuing any sends. A request or
    // reply that cannot fit alone is a normal query failure, so it needs
    // the same terminal publication and cleanup as a transport refusal.
    pub(super) fn check_creation_sizes(&self) -> Result<(), Error> {
        for header in self.headers.values() {
            Geometry::ordinary(self.limits).add(header.material.size)?;
            for identity in &header.pending {
                let task = self
                    .execution
                    .task(identity.task_id())
                    .ok_or(Error::UnknownOperation)?;
                if let Some(size) = task.creation_size() {
                    Geometry::ordinary(self.limits).add(size)?;
                }
            }
        }
        Ok(())
    }

    fn send(
        &mut self,
        operations: Vec<OperationIntent>,
        cleanup: Option<Time>,
    ) -> Result<Action, Error> {
        // The port publishes the send identity before the host may submit
        // this batch. Allocate the two actions in their handoff order.
        let publication = matches!(
            operations.first(),
            Some(OperationIntent::CreationHeader { .. })
        )
        .then(|| self.issue())
        .transpose()?;
        let (send, _) = self.issue()?;
        let batch = self.dispatch.batch(
            self.now,
            send,
            operations,
            cleanup,
            |key, first| match key {
                OperationKey::Task(identity, slot) => self
                    .execution
                    .task_by_identity(identity)
                    .and_then(|mut t| {
                        t.operation(slot)
                            .map(|(_, state)| state.dispatch(send, first))
                    })
                    .ok_or(Error::UnknownOperation)?,
                OperationKey::Header(p) => self
                    .execution
                    .remote_node_execution_mut(p)
                    .and_then(|node| node.header.as_mut())
                    .ok_or(Error::UnknownOperation)?
                    .state
                    .dispatch(send, first),
                OperationKey::Close(_) => unreachable!(),
            },
        )?;
        if let Some(OperationIntent::CreationHeader {
            node_execution,
            envelope,
            ..
        }) = batch.header()
        {
            self.push_port(
                publication.expect("header batch has a publication").0,
                Output::HeaderDispatch {
                    send,
                    node_execution: *node_execution,
                    operation_id: envelope.operation_id(),
                    settlement: Settlement::TransportOwned,
                },
            );
        }
        for item in batch.items() {
            match item {
                OperationIntent::CreateTask { identity, .. } => {
                    let p = self
                        .execution
                        .task(identity.task_id())
                        .unwrap()
                        .node_execution();
                    // A replay is another send for the same Task. Neither an
                    // actual stop nor permanent loss of its original source
                    // can be undone by reserving a new transport position.
                    if self.execution.accepted_task_counters(*identity).is_none() {
                        let remote_node_execution =
                            self.execution.remote_node_execution_mut(p).unwrap();
                        if !remote_node_execution.observation_lost {
                            remote_node_execution.counts.insert(*identity);
                        }
                    }
                }
                OperationIntent::UpdateTask { .. } => {
                    self.execution.note_split_released(item.operation_id())
                }
                _ => {}
            }
        }
        self.effects.push(AttemptEffect {
            id: send,
            class: if cleanup.is_some() {
                EffectClass::Cleanup
            } else {
                EffectClass::Business
            },
            body: EffectBody::SendBatch { batch },
        });
        Ok(send)
    }
    // Design: ADR-0350 (docs/adr/ADR-0350-create-participations-with-tasks-and-confirm-closure-independently.md)
    pub(super) fn create(&mut self, p: Part) -> Result<(), Error> {
        if self.closed_business || self.closure_started.contains_key(&p) {
            return Ok(());
        }
        let confirmed = self
            .execution
            .remote_node_execution(p)
            .ok_or(Error::UnknownOperation)?
            .acknowledged();
        let header = self.headers.get_mut(&p).ok_or(Error::UnknownOperation)?;
        let mut pending = std::mem::take(&mut header.pending);
        let mut batches = Vec::new();
        if !confirmed {
            let mut size = Geometry::ordinary(self.limits);
            size.add(header.material.size)?;
            let original = self
                .execution
                .remote_node_execution_mut(p)
                .unwrap()
                .header
                .take();
            let operation = if let Some(mut original) = original {
                // Reuse the same roster, dropping only Tasks whose owner has
                // already retired creation (e.g. withdrawn and proven unsent).
                original.request.members.retain(|task| {
                    self.execution
                        .task(task.task_id())
                        .unwrap()
                        .creation_size()
                        .is_some()
                });
                original
            } else {
                let mut chosen = Vec::new();
                let mut eligible = false;
                for &task in &pending {
                    let row = self
                        .execution
                        .task(task.task_id())
                        .ok_or(Error::UnknownOperation)?;
                    if let Some(cost) = row.creation_size() {
                        eligible = true;
                        if size.add(cost).is_ok() {
                            chosen.push(task);
                        }
                    }
                }
                if !eligible {
                    return Ok(());
                }
                for task in &chosen {
                    pending.remove(task);
                }
                RemoteOperation::new(HeaderRequest {
                    id: self.execution.issue_operation_id(),
                    members: chosen,
                })
            };
            let mut members = vec![OperationIntent::CreationHeader {
                envelope: OperationEnvelope::new(
                    operation.request.id,
                    Kind::CreationHeader,
                    self.caps.for_kind(Kind::CreationHeader),
                ),
                node_execution: p,
                material: header.material.material,
            }];
            for &task in &operation.request.members {
                members.push(
                    self.execution
                        .task_by_identity(task)
                        .unwrap()
                        .release_create()?,
                );
            }
            self.execution.remote_node_execution_mut(p).unwrap().header = Some(operation);
            header.pending = pending;
            batches.push(members);
        } else {
            // Reconsider only members that still owe a send after confirmation.
            let mut size = Geometry::ordinary(self.limits);
            let mut members = Vec::new();
            for identity in pending {
                let task = self
                    .execution
                    .task_by_identity(identity)
                    .ok_or(Error::UnknownOperation)?;
                let Some(cost) = task.creation_size() else {
                    continue;
                };
                if size.add(cost).is_err() {
                    if !members.is_empty() {
                        batches.push(std::mem::take(&mut members));
                    }
                    size = Geometry::ordinary(self.limits);
                    size.add(cost)?;
                }
                members.push(task.release_create()?);
            }
            if !members.is_empty() {
                batches.push(members);
            }
        }
        for members in batches {
            self.send(members, None)?;
        }
        Ok(())
    }
    pub(super) fn drive_dirty(&mut self) -> Result<(), Error> {
        let budget = crate::dispatch::TaskBatchLimits {
            limits: self.limits,
            price: self.price,
        };
        let mut batches = BTreeMap::new();
        for task in self.execution.take_dirty() {
            let mut row = self
                .execution
                .task_by_identity(task)
                .ok_or(Error::UnknownOperation)?;
            let p = row.node_execution();
            let possible = row.may_contribute();
            let payload = row.take_released_payload();
            let terminal = row.is_terminal();
            let withdrawn = row.normally_stood_down();
            drop(row);
            if let Some(payload) = payload {
                self.emit(
                    EffectClass::Cleanup,
                    EffectBody::ReleaseCreationPayload { task, payload },
                )?;
            }
            if !possible {
                self.execution
                    .remote_node_execution_mut(p)
                    .unwrap()
                    .counts
                    .remove(&task);
            }
            if terminal || withdrawn {
                self.info_candidates.insert(p);
            }
            if self.closed_business || self.closure_started.contains_key(&p) {
                continue;
            }
            // With no remaining demand, fence a possibly sent, unresolved
            // header with Abort. Confirmed participants still need the normal
            // drain cut before Release. Withdraw only the affected Task here.
            if withdrawn
                && !self.execution.requires_task_observation(p)
                && !self
                    .execution
                    .remote_node_execution(p)
                    .ok_or(Error::UnknownOperation)?
                    .acknowledged()
            {
                self.close_part(p, true)?;
                continue;
            }
            for (intent, cost) in self.execution.priced_intents(task, budget)? {
                let key = (
                    intent.worker_process_id(),
                    intent.requires_control_progress(),
                );
                let empty = Geometry::for_lane(self.limits, intent.lane());
                let (geometry, items) = batches.entry(key).or_insert_with(|| (empty, Vec::new()));
                if geometry.add(cost).is_err() {
                    let mut next = empty;
                    next.add(cost)?;
                    self.send(std::mem::take(items), None)?;
                    *geometry = next;
                }
                items.push(intent);
            }
        }
        for (_, items) in batches.into_values() {
            self.send(items, None)?;
        }
        Ok(())
    }
    fn cleanup_end(&mut self, p: Part) -> Time {
        let deadline = self.now.saturating_add(self.budget);
        let deadline = self
            .convergence
            .end
            .map_or(deadline, |end| end.min(deadline));
        *self
            .closure_started
            .entry(p)
            .and_modify(|end| *end = (*end).min(deadline))
            .or_insert(deadline)
    }
    fn close_part(&mut self, p: Part, abort: bool) -> Result<(), Error> {
        if self.closure_started.contains_key(&p) {
            return Ok(());
        }
        self.stop_node_business(p)?;
        let row = self
            .execution
            .remote_node_execution(p)
            .ok_or(Error::UnknownOperation)?;
        let admitted = row.acknowledged();
        if !row.may_have_started() {
            self.cleanup_end(p);
            if self.headers[&p].material.has_runtime_filter {
                self.execution
                    .diagnostic_sources
                    .observe_info(p, true, None)?;
            }
            return Ok(());
        }
        let id = self.execution.issue_operation_id();
        let op = if admitted && !abort {
            OperationIntent::ReleaseNodeExecution(ReleaseNodeExecution::new(id, p))
        } else {
            OperationIntent::AbortNodeExecution(AbortNodeExecution::new(
                id,
                p,
                AbortCause::QueryFailed,
            ))
        };
        let end = self.cleanup_end(p);
        self.send(vec![op], Some(end))?;
        Ok(())
    }
    pub(super) fn actor_abort(
        &mut self,
        action: Action,
        request: AbortNodeExecution,
    ) -> Result<(), Error> {
        let p = request.node_execution();
        let id = request.envelope().operation_id();
        if !self.headers.contains_key(&p) || self.aborts.contains_key(&id) {
            return Err(Error::UnknownOperation);
        }
        let end = self.cleanup_end(p);
        let send = match self.send(
            vec![OperationIntent::AbortNodeExecution(request)],
            Some(end),
        ) {
            Ok(send) => send,
            Err(e) => {
                let (generation, _) = self.issue()?;
                self.port(Output::AbortSettlement {
                    abort_action: action,
                    generation,
                    receipt_generation: None,
                    node_execution: p,
                    operation_id: id,
                    settlement: AbortIssueSettlement::DefinitelyUnsent,
                })?;
                self.diagnostic_failure.get_or_insert(protocol(e));
                return Ok(());
            }
        };
        debug_assert_eq!(self.dispatch.nodes[&id].state.in_flight, Some(send));
        self.aborts.insert(id, action);
        Ok(())
    }
    // Logical convergence follows the original Root read's final ACK.
    // It can arrive before or after the final local demand disappears.
    pub(super) fn allow_normal_release(&mut self) {
        if !std::mem::replace(&mut self.normal_release_permitted, true) && self.closed_business {
            self.close_node_executions();
        }
    }
    fn close_node_executions(&mut self) {
        for p in self.headers.keys().copied().collect::<Vec<_>>() {
            if let Err(error) = self.close_part(p, false) {
                self.diagnostic_failure.get_or_insert(protocol(error));
            }
        }
    }
    pub(super) fn stop_business(&mut self, success: bool) -> Result<(), Error> {
        if self.closed_business {
            return Ok(());
        }
        self.closed_business = true;
        self.execution.stop_split_deliveries();
        if !success {
            self.execution.begin_terminal_cleanup();
            // The failed page is final immediately. A retained statement
            // may still receive the original stop facts during cleanup.
            if self.execution.diagnostics().observes_statement_details() && !self.counters_closed {
                self.failure_counters = true;
            } else {
                self.close_counter_observation()?;
            }
        }
        for effect in self.dispatch.withdrawable().collect::<Vec<_>>() {
            self.emit(EffectClass::Cleanup, EffectBody::Withdraw { effect })?;
        }
        if success && self.normal_release_permitted {
            self.close_node_executions();
        }
        for p in self.headers.keys().copied().collect::<Vec<_>>() {
            self.stop_node_business(p)?;
            self.info_candidates.insert(p);
        }
        Ok(())
    }

    pub(super) fn retire_timers(&mut self) {
        for (id, key, replay) in self.execution.retired_timers.drain(..) {
            self.dispatch.retire(id, key, replay);
        }
    }

    fn stop_header(&mut self, p: Part) {
        if let Some((id, replay)) = self
            .execution
            .remote_node_execution_mut(p)
            .unwrap()
            .stop_header()
        {
            self.dispatch.retire(id, OperationKey::Header(p), replay);
        }
    }
    fn stop_node_business(&mut self, p: Part) -> Result<(), Error> {
        self.stop_header(p);
        for task in self.execution.tasks_for_node_execution(p).to_vec() {
            let mut row = self.execution.task_by_identity(task).unwrap();
            row.stop_business();
            for (id, key, replay) in row.take_retired() {
                self.dispatch.retire(id, key, replay);
            }
            let payload = row.take_released_payload();
            drop(row);
            if let Some(payload) = payload {
                self.emit(
                    EffectClass::Cleanup,
                    EffectBody::ReleaseCreationPayload { task, payload },
                )?;
            }
        }
        Ok(())
    }

    pub(super) fn tick_sends(&mut self) -> Result<(), Error> {
        while let Some((id, key)) = self.dispatch.expired(self.now) {
            match key {
                OperationKey::Task(task, slot) => {
                    let mut row = self
                        .execution
                        .task_by_identity(task)
                        .ok_or(Error::UnknownOperation)?;
                    let (_, state) = row.operation(slot).ok_or(Error::UnknownOperation)?;
                    let replay = state.replay.take().ok_or(Error::UnknownOperation)?;
                    let err = replay.expired(self.now, id, slot.kind());
                    self.dispatch.retire(id, key, replay);
                    row.stop(slot);
                    drop(row);
                    self.fail(protocol(err));
                }
                OperationKey::Header(p) => {
                    let node = self.execution.remote_node_execution(p).unwrap();
                    let replay = node.header.as_ref().unwrap().state.replay.as_ref().unwrap();
                    let err = if node.may_have_started() {
                        Error::PreReadyHeaderTransportUnknown {
                            backend: p.worker_process_id(),
                        }
                    } else {
                        replay.expired(self.now, id, Kind::CreationHeader)
                    };
                    let deadline = replay.deadline;
                    self.stop_header(p);
                    self.fail_until(protocol(err), Some(deadline));
                }
                OperationKey::Close(_) => {
                    let op = &self.dispatch.nodes[&id];
                    let err =
                        op.state
                            .replay
                            .as_ref()
                            .unwrap()
                            .expired(self.now, id, op.request.kind());
                    let send = op.state.in_flight;
                    self.dispatch.finish_node(id);
                    if let Some(effect) = send {
                        self.emit(EffectClass::Cleanup, EffectBody::Withdraw { effect })?;
                    }
                    self.diagnostic_failure.get_or_insert(protocol(err));
                }
            }
        }
        while let Some((id, key)) = self.dispatch.retry_due(self.now) {
            if self.failure.is_some() && !matches!(key, OperationKey::Close(_)) {
                // Failure stops business. Leave no retry alive while publishing it.
                match key {
                    OperationKey::Task(task, slot) => {
                        let mut row = self.execution.task_by_identity(task).unwrap();
                        row.stop(slot);
                        for (id, key, replay) in row.take_retired() {
                            self.dispatch.retire(id, key, replay);
                        }
                    }
                    OperationKey::Header(p) => self.stop_header(p),
                    OperationKey::Close(_) => unreachable!(),
                }
                continue;
            }
            match key {
                OperationKey::Task(task, slot) => {
                    let next = self
                        .execution
                        .task(task.task_id())
                        .and_then(|row| row.original(slot))
                        .ok_or(Error::UnknownOperation)?;
                    self.send(vec![next], None)?;
                }
                OperationKey::Header(p) => self.create(p)?,
                OperationKey::Close(p) => {
                    if self.convergence.resolved(p)
                        || self.execution.remote_node_execution(p).unwrap().closed()
                    {
                        self.dispatch.finish_node(id);
                    } else {
                        let op = self.dispatch.nodes[&id].request.clone();
                        self.send(vec![op], Some(self.closure_started[&p]))?;
                    }
                }
            }
        }
        Ok(())
    }

    fn activate_node_execution(&mut self, p: Part) -> Result<(), Error> {
        if !self.closed_business && !self.closure_started.contains_key(&p) {
            self.subscriptions.activate(self.now, p)?;
            self.confirmed_headers.insert(p);
        }
        Ok(())
    }
    pub(super) fn retire_late_closure(&mut self, generation: Action, id: Op) -> Result<(), Error> {
        if let Some(OperationKey::Close(p)) = self.dispatch.take(generation, id) {
            self.dispatch
                .nodes
                .get_mut(&id)
                .ok_or(Error::UnknownOperation)?
                .state
                .receive(generation)?;
            self.dispatch.finish_node(id);
            if let Some(abort_action) = self.aborts.remove(&id) {
                self.port(Output::AbortSettlement {
                    abort_action,
                    generation,
                    receipt_generation: None,
                    node_execution: p,
                    operation_id: id,
                    settlement: AbortIssueSettlement::FailedClosed,
                })?;
            }
        } else {
            return Err(Error::UnknownOperation);
        }
        Ok(())
    }
    pub(super) fn receive(
        &mut self,
        send: Action,
        id: Op,
        reply: Option<OperationReply>,
    ) -> Result<(), Error> {
        let key = self
            .dispatch
            .take(send, id)
            .ok_or(Error::UnknownOperation)?;
        if let OperationKey::Header(p) = key {
            return self.receive_header(send, id, p, reply.as_ref());
        }
        if let OperationKey::Task(task, slot) = key {
            return self.receive_task(send, id, task, slot, reply);
        }
        let node = self
            .dispatch
            .nodes
            .get_mut(&id)
            .ok_or(Error::UnknownOperation)?;
        node.state.receive(send)?;
        let op = &node.request.clone();
        if reply
            .as_ref()
            .is_some_and(|r| r.kind != op.kind() || r.operation_id != id)
        {
            return Err(Error::UnknownOperation);
        }
        let unknown = reply
            .as_ref()
            .is_some_and(|r| r.dispatch_result() == D::TransportUnknown);
        let mut retry = reply.as_ref().is_none_or(|r| {
            coordinator_action(r.kind, r.dispatch_result()) == CoordinatorAction::RetryExactRequest
        });
        match op {
            OperationIntent::AbortNodeExecution(_) | OperationIntent::ReleaseNodeExecution(_) => {
                let p = self
                    .execution
                    .graph()
                    .node_execution_on_backend(op.worker_process_id())
                    .ok_or(Error::UnknownOperation)?;
                let closure = reply.as_ref().and_then(|r| closure(p, r));
                if self.execution.remote_node_execution(p).unwrap().closed() {
                    retry = false;
                }
                if let Some((_, fact)) = closure {
                    self.execution
                        .remote_node_execution_mut(p)
                        .unwrap()
                        .confirm_closure(fact)?;
                    self.convergence.ack(p);
                    self.info_candidates.insert(p);
                }
                let replayable = retry;
                if let Some(action) = self.aborts.remove(&id) {
                    let settlement = if let Some((verdict, _)) = closure {
                        AbortIssueSettlement::Worker(verdict)
                    } else if unknown {
                        AbortIssueSettlement::TransportUnknown
                    } else if retry {
                        AbortIssueSettlement::DefinitelyUnsent
                    } else {
                        AbortIssueSettlement::FailedClosed
                    };
                    self.port(Output::AbortSettlement {
                        abort_action: action,
                        generation: send,
                        receipt_generation: closure.map(|_| send),
                        node_execution: p,
                        operation_id: id,
                        settlement,
                    })?;
                    retry = false;
                }
                if !replayable
                    && closure.is_none()
                    && let Some(r) = &reply
                    && !unknown
                {
                    if r.kind == Kind::AbortNodeExecution
                        && r.worker_outcome() == Some(OperationOutcome::OwnerFailed)
                    {
                        self.record_abort_failure(p, r)?;
                    } else {
                        self.diagnostic_failure.get_or_insert_with(|| {
                            protocol(crate::error::dispatch_rejection(r, r.kind))
                        });
                    }
                }
            }
            _ => return Err(Error::UnknownOperation),
        }
        if retry
            && (!self.closed_business || matches!(key, OperationKey::Close(_)))
            && let Some(mut replay) = self
                .dispatch
                .nodes
                .get_mut(&id)
                .unwrap()
                .state
                .replay
                .take()
        {
            self.dispatch.backoff(self.now, id, key, &mut replay);
            self.dispatch.nodes.get_mut(&id).unwrap().state.replay = Some(replay);
            return Ok(());
        }
        self.dispatch.finish_node(id);
        Ok(())
    }

    fn receive_header(
        &mut self,
        send: Action,
        id: Op,
        p: Part,
        reply: Option<&OperationReply>,
    ) -> Result<(), Error> {
        let node = self.execution.remote_node_execution_mut(p).unwrap();
        let prior_unknown = node.has_unknown_dispatch();
        let settlement = node.settle(send, reply);
        let replay = node.header.as_mut().unwrap().state.replay.take();
        let retry = settlement.is_ok()
            && reply.is_none_or(|r| {
                coordinator_action(r.kind, r.dispatch_result())
                    == CoordinatorAction::RetryExactRequest
            });
        let deadline = replay.as_ref().map(|r| r.deadline);
        let mut confirmed_members = Vec::new();
        if retry && replay.is_some() {
            let state = &mut node.header.as_mut().unwrap().state;
            state.replay = replay;
            self.dispatch
                .header_retry(send, p, id, state, Some(self.now));
        } else {
            let header = node.header.take().unwrap();
            if let Some(timer) = replay {
                self.dispatch.retire(id, OperationKey::Header(p), timer);
            }
            if node.acknowledged() && deadline.is_some() {
                confirmed_members = header.request.members;
            }
        }
        if self.convergence.end.is_some() && !node.may_have_started() {
            self.convergence.observe(p, Evidence::NeverEstablished);
        }
        // A member that reported first was waiting for the header. Other
        // creates will schedule their own retry when their reply arrives.
        for task in confirmed_members {
            let mut row = self.execution.task_by_identity(task).unwrap();
            if let Some((op, state)) = row.operation(TaskSlot::Create)
                && state.in_flight.is_none()
                && let Some(timer) = &mut state.replay
            {
                self.dispatch.backoff(
                    self.now,
                    op,
                    OperationKey::Task(task, TaskSlot::Create),
                    timer,
                );
            }
        }
        self.port(Output::HeaderDispatch {
            send,
            node_execution: p,
            operation_id: id,
            settlement: settlement.clone().unwrap_or(Settlement::TransportUnknown),
        })?;
        settlement?;
        if let Some(r) = reply
            && !retry
        {
            if r.is_applied() {
                self.activate_node_execution(p)?;
            } else if let Some(rejection) = r.worker_header() {
                self.fail_until(
                    protocol(Error::PreReadyHeaderRejected {
                        prior_unknown,
                        node_execution: p,
                        operation_id: id,
                        rejection,
                    }),
                    deadline,
                );
            } else {
                return Err(crate::error::dispatch_rejection(r, r.kind));
            }
        }
        Ok(())
    }
    fn receive_task(
        &mut self,
        send: Action,
        id: Op,
        task: Task,
        slot: TaskSlot,
        reply: Option<OperationReply>,
    ) -> Result<(), Error> {
        let mut row = self
            .execution
            .task_by_identity(task)
            .ok_or(Error::UnknownOperation)?;
        let p = row.node_execution();
        let (original, state) = row.operation(slot).ok_or(Error::UnknownOperation)?;
        state.receive(send)?;
        let replay = state.replay.take();
        drop(row);
        let result = match &reply {
            _ if original != id
                || reply
                    .as_ref()
                    .is_some_and(|r| r.kind != slot.kind() || r.operation_id != id) =>
            {
                Err(Error::UnknownOperation)
            }
            Some(r) => self
                .execution
                .acknowledge_task_reply(task.stage_id(), task.task_id(), r),
            None => Ok(()),
        };
        let retry = result.is_ok()
            && reply.as_ref().is_none_or(|r| {
                coordinator_action(r.kind, r.dispatch_result())
                    == CoordinatorAction::RetryExactRequest
                    || (slot == TaskSlot::Create
                        && r.worker_outcome() == Some(OperationOutcome::NotReady))
            });
        let with_header = slot == TaskSlot::Create
            && !self
                .execution
                .remote_node_execution(p)
                .unwrap()
                .acknowledged();
        let mut row = self.execution.task_by_identity(task).unwrap();
        if let Some(mut replay) = replay {
            let key = OperationKey::Task(task, slot);
            if retry && let Some((_, state)) = row.operation(slot) {
                if !with_header {
                    self.dispatch.backoff(self.now, id, key, &mut replay);
                }
                state.replay = Some(replay);
            } else {
                self.dispatch.retire(id, key, replay);
                row.stop(slot);
            }
        } else {
            row.stop(slot);
        }
        drop(row);
        if slot == TaskSlot::Create {
            if retry {
                self.execution.retire_unneeded_creation(task)?;
            }
            if with_header
                && let Some(header) =
                    &mut self.execution.remote_node_execution_mut(p).unwrap().header
            {
                self.dispatch
                    .header_retry(send, p, header.request.id, &mut header.state, None);
            }
            self.reconcile_contributor(task, p)?;
        }
        if slot == TaskSlot::Update
            && (self.closed_business
                || self.closure_started.contains_key(&p)
                || (reply.is_none()
                    && self
                        .execution
                        .task(task.task_id())
                        .is_some_and(|task| task.is_terminal() || task.normally_stood_down())))
        {
            self.execution.finish_stopped_split(id);
        }
        result
    }

    fn reconcile_contributor(&mut self, task: Task, p: Part) -> Result<(), Error> {
        if !self
            .execution
            .task(task.task_id())
            .unwrap()
            .may_contribute()
        {
            self.execution
                .remote_node_execution_mut(p)
                .unwrap()
                .counts
                .remove(&task);
            if self.expected_sent {
                self.emit(
                    EffectClass::Publication,
                    EffectBody::Publish(Publication::Counter(CounterObservation::NotTaken(task))),
                )?;
                self.execution.with_diagnostics(|c, _| c.unavailable(task));
            }
            self.info_candidates.insert(p);
        }
        Ok(())
    }
    fn record_abort_failure(&mut self, p: Part, reply: &OperationReply) -> Result<(), Error> {
        // Preserve the exact failure as a diagnostic after the terminal cut.
        let rejection = reply.worker_header().ok_or(Error::UnknownOperation)?;
        self.fail(protocol(Error::OperationFailed {
            task: None,
            create_rejected_without_custody: false,
            node_execution: p,
            operation_id: reply.operation_id,
            kind: reply.kind,
            rejection,
        }));
        Ok(())
    }
}
fn closure(
    p: Part,
    r: &OperationReply,
) -> Option<(
    OperationOutcome,
    novarocks_coordination_types::logical_port::WorkerClosure,
)> {
    let verdict = r.worker_outcome()?;
    let AckPayload::NodeExecution(receipt) = r.payload() else {
        return None;
    };
    worker_closure(r.kind, p, verdict, receipt)
        .ok()
        .map(|fact| (verdict, fact))
}
