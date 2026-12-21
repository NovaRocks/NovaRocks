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
use crate::dispatch::Flight;
use crate::operation::{CoordinatorAction, OperationDispatchResult as D, coordinator_action};
use crate::port_projection::worker_closure;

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
        let batch = self.dispatch.batch(self.now, send, operations, cleanup)?;
        if let Some(OperationIntent::CreationHeader { node_execution, .. }) = batch.header() {
            let p = *node_execution;
            let id = self.headers[&p].operation;
            self.execution
                .remote_node_execution_mut(p)
                .ok_or(Error::UnknownOperation)?
                .dispatch(id, send)?;
            self.push_port(
                publication.expect("header batch has a publication").0,
                Output::HeaderDispatch {
                    send,
                    node_execution: p,
                    operation_id: id,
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
    // Design: ADR-0350 (docs/adr/ADR-0350-create-node-executions-with-tasks-and-confirm-closure-independently.md)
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
            let id = header.operation;
            let mut size = Geometry::ordinary(self.limits);
            size.add(header.material.size)?;
            let replay = header.replay.is_some();
            let candidates = header
                .replay
                .take()
                .unwrap_or_else(|| pending.iter().copied().collect());
            let mut chosen = Vec::new();
            let mut eligible = false;
            for task in candidates {
                let row = self
                    .execution
                    .task(task.task_id())
                    .ok_or(Error::UnknownOperation)?;
                if let Some(cost) = row.creation_size() {
                    eligible = true;
                    if size.add(cost).is_ok() {
                        chosen.push(task);
                        pending.remove(&task);
                    }
                }
            }
            if !eligible && !replay {
                return Ok(());
            }
            if !eligible && pending.is_empty() && !self.execution.requires_task_observation(p) {
                return Ok(());
            }
            let mut members = vec![OperationIntent::CreationHeader {
                envelope: OperationEnvelope::new(
                    id,
                    Kind::CreationHeader,
                    self.caps.for_kind(Kind::CreationHeader),
                ),
                node_execution: p,
                material: header.material.material,
            }];
            for &task in &chosen {
                members.push(
                    self.execution
                        .task_by_identity(task)
                        .unwrap()
                        .release_create()?,
                );
            }
            header.replay = Some(chosen);
            header.pending = pending;
            batches.push(members);
        } else {
            // A late header success may arrive after its first items reported
            // unknown. Reconsider those same items without duplicating sends
            // still awaiting a reply or items with a definitive receipt.
            pending.extend(header.replay.take().into_iter().flatten());
            let mut size = Geometry::ordinary(self.limits);
            let mut members = Vec::new();
            for identity in pending {
                let mut task = self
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
            let create = row.create_operation();
            let payload = row.take_released_payload();
            let terminal = row.is_terminal();
            let withdrawn = row.normally_stood_down();
            drop(row);
            if let Some(payload) = payload {
                self.emit(
                    EffectClass::Cleanup,
                    EffectBody::ReleaseCreationPayload { task, payload },
                )?;
                self.dispatch.finish(create);
                self.retries.remove(&create);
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
                if self.retries.contains_key(&intent.operation_id()) {
                    continue;
                }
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
        self.dispatch.finish(self.headers[&p].operation);
        self.retries.remove(&self.headers[&p].operation);
        for &task in self.execution.tasks_for_node_execution(p) {
            let create = self
                .execution
                .task(task.task_id())
                .unwrap()
                .create_operation();
            self.dispatch.finish(create);
            self.retries.remove(&create);
        }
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
        debug_assert_eq!(self.dispatch.active[&id].generation, send);
        self.aborts.insert(id, action);
        Ok(())
    }
    // Logical convergence follows the original Root read's final ACK.
    // It can arrive before or after the final local demand disappears.
    pub(super) fn allow_normal_release(&mut self) {
        if !std::mem::replace(&mut self.normal_release_permitted, true) && self.closed_business {
            self.close_node_executions(false);
        }
    }
    pub(super) fn close_node_executions(&mut self, abort: bool) {
        for p in self.headers.keys().copied().collect::<Vec<_>>() {
            if let Err(error) = self.close_part(p, abort) {
                self.diagnostic_failure.get_or_insert(protocol(error));
            }
        }
    }
    pub(super) fn stop_business(&mut self, success: bool) -> Result<(), Error> {
        if self.closed_business {
            return Ok(());
        }
        self.closed_business = true;
        self.dispatch.stop_business();
        self.execution.stop_split_deliveries(success);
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
            self.close_node_executions(false);
        }
        for p in self.headers.keys().copied().collect::<Vec<_>>() {
            for task in self.execution.tasks_for_node_execution(p).to_vec() {
                let mut row = self.execution.task_by_identity(task).unwrap();
                row.discard_creation_after_attempt_failure();
                let op = row.create_operation();
                let payload = row.take_released_payload();
                drop(row);
                self.dispatch.finish(op);
                if let Some(payload) = payload {
                    self.emit(
                        EffectClass::Cleanup,
                        EffectBody::ReleaseCreationPayload { task, payload },
                    )?;
                }
            }
            self.info_candidates.insert(p);
        }
        self.retries.retain(|_, op| {
            matches!(
                op.kind(),
                Kind::AbortNodeExecution | Kind::ReleaseNodeExecution
            )
        });
        Ok(())
    }
    pub(super) fn tick_sends(&mut self) -> Result<(), Error> {
        while let Some((id, err)) = self.dispatch.expire(self.now) {
            self.retries.remove(&id);
            let header = self.header_owner.get(&id).copied();
            if let Some(p) = header
                && self
                    .execution
                    .remote_node_execution(p)
                    .is_some_and(|o| o.may_have_started())
            {
                self.fail(protocol(Error::PreReadyHeaderTransportUnknown {
                    backend: p.worker_process_id(),
                }));
            } else if matches!(
                err,
                Error::OperationDeadlineExpired {
                    kind: Kind::AbortNodeExecution | Kind::ReleaseNodeExecution,
                    ..
                }
            ) {
                if let Some(send) = self.dispatch.active.get(&id) {
                    self.emit(
                        EffectClass::Cleanup,
                        EffectBody::Withdraw {
                            effect: send.generation,
                        },
                    )?;
                }
                self.diagnostic_failure.get_or_insert(protocol(err));
            } else {
                self.fail(protocol(err));
            }
        }
        while let Some(id) = self.dispatch.retry_due(self.now) {
            let Some(op) = self.retries.remove(&id) else {
                continue;
            };
            if self.failure.is_some()
                && !matches!(
                    op.kind(),
                    Kind::AbortNodeExecution | Kind::ReleaseNodeExecution
                )
            {
                self.dispatch.finish(id);
                continue;
            }
            if matches!(
                op.kind(),
                Kind::AbortNodeExecution | Kind::ReleaseNodeExecution
            ) && let Some(p) = self
                .execution
                .graph()
                .node_execution_on_backend(op.worker_process_id())
                && (self.convergence.resolved(p)
                    || self
                        .execution
                        .remote_node_execution(p)
                        .is_some_and(|row| row.closed()))
            {
                self.dispatch.finish(id);
                continue;
            }
            let cleanup = match &op {
                OperationIntent::CreationHeader { node_execution, .. } => {
                    self.create(*node_execution)?;
                    continue;
                }
                OperationIntent::ReleaseNodeExecution(r) => {
                    Some(self.closure_started[&r.node_execution()])
                }
                OperationIntent::AbortNodeExecution(r) => {
                    Some(self.closure_started[&r.node_execution()])
                }
                _ if self.closed_business => continue,
                OperationIntent::CreateTask { identity, .. } => {
                    let mut t = self.execution.task_by_identity(*identity).unwrap();
                    if t.creation_size().is_none() {
                        continue;
                    }
                    let p = t.node_execution();
                    if self.closure_started.contains_key(&p) {
                        continue;
                    }
                    let next = t.release_create()?;
                    drop(t);
                    self.send(vec![next], None)?;
                    continue;
                }
                OperationIntent::UpdateTask { identity, .. } => {
                    let mut t = self.execution.task_by_identity(*identity).unwrap();
                    if !t.update_request_matches(id)
                        || t.is_terminal()
                        || self.closure_started.contains_key(&t.node_execution())
                    {
                        continue;
                    }
                    t.resume_update_receipt(id);
                    None
                }
                OperationIntent::CancelTask(r) => {
                    let mut t = self.execution.task_by_identity(r.identity()).unwrap();
                    if t.is_terminal() || self.closure_started.contains_key(&t.node_execution()) {
                        continue;
                    }
                    if t.tracks_unknown_cancel(id) {
                        t.resume_cancel_receipt(id);
                    }
                    None
                }
                _ => None,
            };
            self.send(vec![op], cleanup)?;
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
        if let Some(flight) = self.dispatch.take(generation, id) {
            self.dispatch.finish(id);
            self.retries.remove(&id);
            if let Some(abort_action) = self.aborts.remove(&id) {
                let OperationIntent::AbortNodeExecution(request) = flight.operation else {
                    return Err(Error::UnknownOperation);
                };
                self.port(Output::AbortSettlement {
                    abort_action,
                    generation,
                    receipt_generation: None,
                    node_execution: request.node_execution(),
                    operation_id: id,
                    settlement: AbortIssueSettlement::FailedClosed,
                })?;
            }
        } else {
            self.dispatch.late(generation, id);
            self.late_aborts.remove(&(generation, id));
        }
        Ok(())
    }
    pub(super) fn receive(
        &mut self,
        send: Action,
        id: Op,
        reply: Option<OperationReply>,
    ) -> Result<(), Error> {
        let Some(flight) = self.dispatch.take(send, id) else {
            if let Some(reply) = reply
                && (reply.is_applied()
                    || matches!(
                        reply.kind,
                        Kind::ReleaseNodeExecution | Kind::AbortNodeExecution
                    ) && reply.worker_outcome().is_some())
                && let Some(op) = self.dispatch.late(send, id)
            {
                self.late_receipt(send, op, &reply)?;
            }
            return Ok(());
        };
        let op = &flight.operation;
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
            OperationIntent::CreationHeader {
                node_execution: p, ..
            } => {
                let remote_node_execution = self.execution.remote_node_execution(*p).unwrap();
                let already = remote_node_execution.acknowledged();
                let prior_unknown = remote_node_execution.has_unknown_dispatch();
                let settlement = self
                    .execution
                    .remote_node_execution_mut(*p)
                    .unwrap()
                    .settle(send, reply.as_ref());
                self.port(Output::HeaderDispatch {
                    send,
                    node_execution: *p,
                    operation_id: id,
                    settlement: settlement.clone().unwrap_or(Settlement::TransportUnknown),
                })?;
                let _ = settlement?;
                if self.convergence.end.is_some()
                    && !self
                        .execution
                        .remote_node_execution(*p)
                        .unwrap()
                        .may_have_started()
                {
                    self.convergence.observe(*p, Evidence::NeverEstablished);
                }
                if already {
                    retry = false;
                } else if let Some(r) = &reply
                    && !retry
                {
                    if r.is_applied() {
                        self.activate_node_execution(*p)?;
                    } else if let Some(rejection) = r.worker_header() {
                        return Err(Error::PreReadyHeaderRejected {
                            prior_unknown,
                            node_execution: *p,
                            operation_id: id,
                            rejection,
                        });
                    } else {
                        return Err(crate::error::dispatch_rejection(r, r.kind));
                    }
                }
            }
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
                    if unknown {
                        self.late_aborts.insert((send, id), action);
                        self.dispatch.remember_unknown(Flight {
                            generation: send,
                            operation: op.clone(),
                        });
                    }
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
            _ => {
                let task = target(op).ok_or(Error::UnknownOperation)?;
                let p = self
                    .execution
                    .task(task.task_id())
                    .unwrap()
                    .node_execution();
                if let Some(r) = &reply {
                    let result = self.execution.acknowledge_task_reply(
                        task.stage_id(),
                        task.task_id(),
                        r,
                        false,
                    );
                    if r.kind == Kind::CreateTask {
                        self.reconcile_contributor(task, p)?;
                    }
                    result?;
                    retry |= r.kind == Kind::CreateTask
                        && r.worker_outcome() == Some(OperationOutcome::NotReady);
                } else {
                    // Keep ownership of the same pending update or cancel
                    // through backoff. A new operation must not overtake it.
                    if op.kind() == Kind::CreateTask
                        || self.closed_business
                        || self.closure_started.contains_key(&p)
                    {
                        self.execution
                            .task_by_identity(task)
                            .unwrap()
                            .rollback_unsent(id);
                    }
                    if op.kind() == Kind::CreateTask {
                        self.reconcile_contributor(task, p)?;
                    }
                    if self.closed_business && op.kind() == Kind::UpdateTask {
                        self.execution.finish_split_no_more_input(id);
                    }
                }
                if self.closure_started.contains_key(&p)
                    || self.closed_business
                    || (op.kind() == Kind::UpdateTask
                        && !self
                            .execution
                            .task(task.task_id())
                            .is_some_and(|row| row.update_request_matches(id)))
                {
                    retry = false;
                }
                if op.kind() == Kind::CreateTask
                    && !self
                        .execution
                        .remote_node_execution(p)
                        .unwrap()
                        .acknowledged()
                {
                    // Header and item share a physical send. Replay is driven by that header.
                    if retry {
                        if unknown {
                            self.dispatch.remember_unknown(flight);
                        }
                        return Ok(());
                    }
                }
            }
        }
        if retry
            && (!self.closed_business
                || matches!(
                    op.kind(),
                    Kind::ReleaseNodeExecution | Kind::AbortNodeExecution
                ))
        {
            self.retries.insert(id, op.clone());
            self.dispatch.backoff(self.now, flight, unknown);
        } else {
            self.dispatch.finish(id);
        }
        Ok(())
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
    fn late_receipt(
        &mut self,
        send: Action,
        op: OperationIntent,
        reply: &OperationReply,
    ) -> Result<(), Error> {
        let id = op.operation_id();
        if let OperationIntent::CreationHeader {
            node_execution: p, ..
        } = op
        {
            let remote_node_execution = self
                .execution
                .remote_node_execution_mut(p)
                .ok_or(Error::UnknownOperation)?;
            let already = remote_node_execution.acknowledged();
            let settlement = remote_node_execution.record_reply(reply)?;
            self.port(Output::HeaderDispatch {
                send,
                node_execution: p,
                operation_id: id,
                settlement,
            })?;
            self.retries.remove(&id);
            self.dispatch.finish(id);
            if !already {
                self.activate_node_execution(p)?;
            }
        } else if matches!(
            op.kind(),
            Kind::ReleaseNodeExecution | Kind::AbortNodeExecution
        ) {
            let p = self
                .execution
                .graph()
                .node_execution_on_backend(op.worker_process_id())
                .ok_or(Error::UnknownOperation)?;
            if reply.kind != op.kind() || reply.operation_id != id {
                return Err(Error::UnknownOperation);
            }
            let Some((verdict, fact)) = closure(p, reply) else {
                // A definitive owner failure retires the original Abort and
                // withdraws its replay, without proving remote closure.
                if coordinator_action(reply.kind, reply.dispatch_result())
                    == CoordinatorAction::RetryExactRequest
                {
                    return Ok(());
                }
                if let Some(action) = self.late_aborts.remove(&(send, id)) {
                    self.port(Output::AbortSettlement {
                        abort_action: action,
                        generation: send,
                        receipt_generation: None,
                        node_execution: p,
                        operation_id: id,
                        settlement: AbortIssueSettlement::FailedClosed,
                    })?;
                }
                self.retries.remove(&id);
                self.dispatch.finish(id);
                if let Some(current) = self.dispatch.active.get(&id).map(|s| s.generation) {
                    self.emit(
                        EffectClass::Cleanup,
                        EffectBody::Withdraw { effect: current },
                    )?;
                }
                if reply.worker_outcome() == Some(OperationOutcome::OwnerFailed) {
                    self.record_abort_failure(p, reply)?;
                } else {
                    self.diagnostic_failure.get_or_insert_with(|| {
                        protocol(crate::error::dispatch_rejection(reply, reply.kind))
                    });
                }
                return Ok(());
            };
            self.execution
                .remote_node_execution_mut(p)
                .unwrap()
                .confirm_closure(fact)?;
            self.convergence.ack(p);
            self.info_candidates.insert(p);
            self.retries.remove(&id);
            self.dispatch.finish(id);
            if let Some(action) = self.late_aborts.remove(&(send, id)) {
                self.port(Output::AbortSettlement {
                    abort_action: action,
                    generation: send,
                    receipt_generation: Some(send),
                    node_execution: p,
                    operation_id: id,
                    settlement: AbortIssueSettlement::Worker(verdict),
                })?;
            }
            if let Some(current) = self.dispatch.active.get(&id).map(|s| s.generation) {
                self.emit(
                    EffectClass::Cleanup,
                    EffectBody::Withdraw { effect: current },
                )?;
            }
        } else if let Some(task) = target(&op) {
            let row = self
                .execution
                .task(task.task_id())
                .ok_or(Error::UnknownOperation)?;
            if reply.kind != op.kind() {
                return Err(Error::UnknownOperation);
            }
            let active = self.dispatch.active.get(&id).map(|f| f.generation);
            match op.kind() {
                Kind::CreateTask if row.create_result_is_unresolved() => {}
                Kind::UpdateTask if row.update_request_matches(id) => self
                    .execution
                    .task_by_identity(task)
                    .unwrap()
                    .resume_update_receipt(id),
                Kind::CancelTask if row.tracks_unknown_cancel(id) => self
                    .execution
                    .task_by_identity(task)
                    .unwrap()
                    .resume_cancel_receipt(id),
                _ => return Ok(()),
            }
            self.execution.acknowledge_task_reply(
                task.stage_id(),
                task.task_id(),
                reply,
                active.is_none(),
            )?;
            self.retries.remove(&id);
            self.dispatch.finish(id);
            if let Some(send) = active {
                self.dispatch.take(send, id);
                if self.dispatch.members(send).is_empty() {
                    self.emit(EffectClass::Cleanup, EffectBody::Withdraw { effect: send })?;
                }
            }
        }
        Ok(())
    }
}
fn target(op: &OperationIntent) -> Option<Task> {
    match op {
        OperationIntent::CreateTask { identity, .. }
        | OperationIntent::UpdateTask { identity, .. } => Some(*identity),
        OperationIntent::CancelTask(r) => Some(r.identity()),
        _ => None,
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
