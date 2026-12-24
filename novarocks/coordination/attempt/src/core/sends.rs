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
use crate::operation::{CoordinatorAction, coordinator_action};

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

    pub(super) fn send(
        &mut self,
        operations: Vec<OperationIntent>,
        cleanup: Option<Time>,
    ) -> Result<Action, Error> {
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
                OperationKey::Close(p) => self
                    .execution
                    .remote_node_execution_mut(p)
                    .and_then(|node| node.close.as_mut())
                    .and_then(|close| close.operation.as_mut())
                    .ok_or(Error::UnknownOperation)?
                    .state
                    .dispatch(send, first),
            },
        )?;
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
        if self.closed_business
            || self
                .execution
                .remote_node_execution(p)
                .unwrap()
                .close
                .is_some()
        {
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
            if self.closed_business
                || self
                    .execution
                    .remote_node_execution(p)
                    .unwrap()
                    .close
                    .is_some()
            {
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
    pub(super) fn stop_business(&mut self, success: bool) -> Result<(), Error> {
        if self.closed_business {
            return Ok(());
        }
        self.closed_business = true;
        self.business_succeeded = success;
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
        for p in self.headers.keys().copied().collect::<Vec<_>>() {
            self.stop_node_business(p)?;
            self.info_candidates.insert(p);
        }
        self.select_closes();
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
    pub(super) fn stop_node_business(&mut self, p: Part) -> Result<(), Error> {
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
                OperationKey::Close(p) => self.expire_close(p)?,
            }
        }
        while let Some((_, key)) = self.dispatch.retry_due(self.now) {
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
                OperationKey::Close(p) => self.send_close(p)?,
            }
        }
        Ok(())
    }

    fn activate_node_execution(&mut self, p: Part) -> Result<(), Error> {
        if !self.closed_business
            && !self
                .execution
                .remote_node_execution(p)
                .unwrap()
                .close
                .is_some()
        {
            self.subscriptions.activate(self.now, p)?;
            self.confirmed_headers.insert(p);
        }
        Ok(())
    }
    pub(super) fn receive(
        &mut self,
        send: Action,
        id: Op,
        reply: Option<OperationReply>,
    ) -> Result<(), Error> {
        let (key, expected) = self
            .dispatch
            .take(send, id)
            .ok_or(Error::UnknownOperation)?;
        match key {
            OperationKey::Header(p) => self.receive_header(send, id, p, reply.as_ref()),
            OperationKey::Task(task, slot) => {
                self.receive_task(send, id, task, slot, reply, expected)
            }
            OperationKey::Close(p) => self.receive_close(p, send, id, reply.as_ref()),
        }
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
        let overtaken = node.early_abort()
            && reply.is_some_and(|r| {
                r.worker_outcome() == Some(OperationOutcome::NodeExecutionTerminalReceipt)
            });
        if !overtaken && !node.may_have_started() && (self.closed_business || node.close.is_some())
        {
            self.convergence.observe(p, Evidence::NeverEstablished);
            self.stop_close(p);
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
        settlement?;
        if let Some(r) = reply
            && !retry
        {
            if r.is_applied() {
                self.header_ready(p)?;
                self.activate_node_execution(p)?;
            } else if overtaken {
                self.dispatch.reject_header_after_abort(send);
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
        early_abort_header_rejected: bool,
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
            Some(r) => self.execution.acknowledge_send_member(
                task.stage_id(),
                task.task_id(),
                r,
                early_abort_header_rejected,
            ),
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
                || self
                    .execution
                    .remote_node_execution(p)
                    .unwrap()
                    .close
                    .is_some()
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
}
