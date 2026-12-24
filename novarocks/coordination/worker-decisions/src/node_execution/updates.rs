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

//! Updates keep committed watermarks visible until the application returns.
//! A destination withdrawal has a separate slot and never waits for decoding.
use super::requests::verdict;
use super::*;
use novarocks_execution_types::{
    DomainConflict, OperationDomainFailure, operation::DomainFailureOutcome,
};

#[derive(Debug)]
struct Update<T> {
    request: RequestReplyTag,
    payload: PayloadId,
    update: T,
}

#[derive(Debug)]
struct Pending<T> {
    original: Update<T>,
    replays: Vec<NonZeroU64>,
}

impl<T: PartialEq> Pending<T> {
    fn start(
        original: Update<T>,
        queue: &mut VecDeque<Update<T>>,
        now: MonotonicInstant,
        replies: &mut requests::Replies,
        effects: &mut Vec<Effect>,
    ) -> Self {
        replies.admit(original.request.token);
        let mut pending = Self {
            original,
            replays: Vec::new(),
        };
        // Replays may arrive before this update reaches the head. They
        // share its actual result, even when only a split prefix is accepted.
        queue.retain(|candidate| {
            let token = candidate.request.token;
            if !replies.ready(now, token, effects) {
                return false;
            }
            if pending.replay(candidate) {
                replies.admit(token);
                false
            } else {
                true
            }
        });
        pending
    }
    fn operation(&self) -> NonZeroU64 {
        self.original.request.token
    }
    fn replay(&mut self, change: &Update<T>) -> bool {
        if self.original.request.operation == change.request.operation
            && self.original.update == change.update
        {
            self.replays.push(change.request.token);
            true
        } else {
            false
        }
    }
    fn answer(
        self,
        body: NodeExecutionReplyBody,
        now: MonotonicInstant,
        replies: &mut requests::Replies,
        effects: &mut Vec<Effect>,
    ) {
        let body = Arc::new(body);
        replies.finish(now, self.operation(), body.clone(), effects);
        for token in self.replays {
            replies.finish(now, token, body.clone(), effects);
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct TaskUpdates {
    ordinary: Option<Pending<TaskDomainInput>>,
    withdrawal: Option<Pending<TaskDomainInput>>,
    applying: bool,
    queue: VecDeque<Update<TaskDomainInput>>,
}

impl TaskUpdates {
    pub(super) fn busy(&self) -> bool {
        self.applying || self.ordinary.is_some() || self.withdrawal.is_some()
    }
    pub(super) fn applying_operation(&self) -> Option<NonZeroU64> {
        self.ordinary.as_ref().map(Pending::operation)
    }
    pub(super) fn expire(&mut self, token: NonZeroU64) {
        self.queue.retain(|change| change.request.token != token);
        for pending in self.ordinary.iter_mut().chain(self.withdrawal.iter_mut()) {
            pending.replays.retain(|&replay| replay != token);
        }
    }
}

impl NodeExecutionCore {
    pub(super) fn update_refusal(&self, task: TaskIdentity) -> Option<OperationOutcome> {
        if self.state != NodeExecutionState::Active {
            return Some(self.unavailable());
        }
        match self.status(task) {
            Some(status) if status.is_terminal() || status.termination().is_some() => {
                Some(OperationOutcome::TerminalRejected)
            }
            Some(status) if status.installed() => None,
            _ => Some(OperationOutcome::InvalidStateOrRequest),
        }
    }

    pub(super) fn update(
        &mut self,
        request: RequestReplyTag,
        task: TaskIdentity,
        payload: PayloadId,
        update: TaskDomainInput,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.replies.wait(request, Some(task), false);
        let change = Update {
            request,
            payload,
            update,
        };
        if let Some(record) = self.tasks.get_mut(&task) {
            let pending = if matches!(change.update, TaskDomainInput::Close { .. }) {
                record.updates.withdrawal.as_mut()
            } else {
                record.updates.ordinary.as_mut()
            };
            if pending.is_some_and(|pending| pending.replay(&change)) {
                self.replies.admit(request.token);
                return Ok(());
            }
        }
        if let Some(outcome) = self.update_refusal(task) {
            self.replies
                .finish(self.now, request.token, Arc::new(verdict(outcome)), effects);
            return Ok(());
        }
        let updates = &mut self.record(task)?.updates;
        let withdrawal = matches!(change.update, TaskDomainInput::Close { .. });
        if withdrawal && updates.withdrawal.is_none() {
            self.start_update(task, change, effects)?;
        } else {
            updates.queue.push_back(change);
            self.advance_updates(task, effects)?;
        }
        Ok(())
    }

    fn advance_updates(
        &mut self,
        task: TaskIdentity,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        loop {
            let updates = &mut self.record(task)?.updates;
            let ordinary_ready = !updates.applying && updates.ordinary.is_none();
            let index = updates.queue.iter().position(|change| {
                if matches!(change.update, TaskDomainInput::Close { .. }) {
                    updates.withdrawal.is_none()
                } else {
                    ordinary_ready
                }
            });
            let Some(index) = index else {
                return Ok(());
            };
            let change = updates.queue.remove(index).expect("located ready update");
            self.start_update(task, change, effects)?;
        }
    }

    fn start_update(
        &mut self,
        task: TaskIdentity,
        change: Update<TaskDomainInput>,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let token = change.request.token;
        if !self.replies.ready(self.now, token, effects) {
            return Ok(());
        }
        let body = if let Some(outcome) = self.update_refusal(task) {
            verdict(outcome)
        } else {
            let record = self.tasks.get_mut(&task).ok_or(CoreError::UnknownTask)?;
            match record.domains.decide(&change.update) {
                Ok(TaskDomainDecision::Apply(delta)) => {
                    let payload = change.payload;
                    let pending = Pending::start(
                        change,
                        &mut record.updates.queue,
                        self.now,
                        &mut self.replies,
                        effects,
                    );
                    match delta {
                        TaskDomainInput::Close { .. } => record.updates.withdrawal = Some(pending),
                        _ => {
                            record.updates.applying = matches!(
                                delta,
                                TaskDomainInput::Split { .. } | TaskDomainInput::Filter { .. }
                            );
                            record.updates.ordinary = Some(pending);
                        }
                    }
                    effects.push(Effect::ApplyTaskDomain {
                        request: token,
                        task,
                        payload,
                        change: delta,
                    });
                    return Ok(());
                }
                Ok(TaskDomainDecision::Replay(receipt)) => NodeExecutionReplyBody::TaskDomain {
                    outcome: OperationOutcome::Idempotent,
                    receipt: Arc::new(receipt),
                },
                Err(conflict) => conflict_reply(conflict),
            }
        };
        self.replies
            .finish(self.now, token, Arc::new(body), effects);
        Ok(())
    }

    pub(super) fn update_applied(
        &mut self,
        task: TaskIdentity,
        token: NonZeroU64,
        result: Result<TaskDomainApplication, TaskUpdateRefusal>,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let record = self.record(task)?;
        let updates = &mut record.updates;
        let pending = if updates
            .withdrawal
            .as_ref()
            .is_some_and(|pending| pending.operation() == token)
        {
            updates.withdrawal.take()
        } else if updates.applying_operation() == Some(token) {
            updates.ordinary.take()
        } else {
            return Err(CoreError::WrongIdentity);
        }
        .expect("matched original update");
        let body = match result {
            Ok(applied) => {
                let receipt = record
                    .domains
                    .commit(pending.original.update.clone(), applied)
                    .ok_or(CoreError::IllegalFact)?;
                NodeExecutionReplyBody::TaskDomain {
                    outcome: OperationOutcome::Accepted,
                    receipt: Arc::new(receipt),
                }
            }
            Err(TaskUpdateRefusal::Terminal) => verdict(OperationOutcome::TerminalRejected),
            Err(TaskUpdateRefusal::Domain(failure)) => NodeExecutionReplyBody::Domain(*failure),
        };
        pending.answer(body, self.now, &mut self.replies, effects);
        self.after_update(task, effects)
    }

    pub(super) fn apply_exited(
        &mut self,
        task: TaskIdentity,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.record(task)?.updates.applying = false;
        self.after_update(task, effects)
    }

    fn after_update(
        &mut self,
        task: TaskIdentity,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.advance_updates(task, effects)?;
        self.finish_if_ready(task, effects)?;
        self.compact(task, effects)
    }

    pub(super) fn reject_queued(&mut self, task: TaskIdentity, effects: &mut Vec<Effect>) {
        let outcome = self
            .update_refusal(task)
            .unwrap_or(OperationOutcome::TerminalRejected);
        let record = self.tasks.get_mut(&task).expect("terminating task");
        for change in record.updates.queue.drain(..) {
            self.replies.finish(
                self.now,
                change.request.token,
                Arc::new(verdict(outcome)),
                effects,
            );
        }
    }
}

#[derive(Debug, Default)]
pub(super) struct SharedUpdates {
    pending: Option<(Pending<NodeExecutionDomainInput>, DomainProgression)>,
    comparing: Option<Update<NodeExecutionDomainInput>>,
    applying: bool,
    queue: VecDeque<Update<NodeExecutionDomainInput>>,
}

impl SharedUpdates {
    pub(super) fn busy(&self) -> bool {
        self.applying || self.pending.is_some() || self.comparing.is_some()
    }
    pub(super) fn applying_operation(&self) -> Option<NonZeroU64> {
        self.pending
            .as_ref()
            .map(|(pending, _)| pending.operation())
    }
    pub(super) fn expire(&mut self, token: NonZeroU64) {
        self.queue.retain(|change| change.request.token != token);
        if let Some((pending, _)) = &mut self.pending {
            pending.replays.retain(|&replay| replay != token);
        }
    }
}

impl NodeExecutionCore {
    pub(super) fn update_shared(
        &mut self,
        request: RequestReplyTag,
        payload: PayloadId,
        update: NodeExecutionDomainInput,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.replies.wait(request, None, false);
        let change = Update {
            request,
            payload,
            update,
        };
        if self
            .shared
            .pending
            .as_mut()
            .is_some_and(|(pending, _)| pending.replay(&change))
        {
            self.replies.admit(request.token);
            return Ok(());
        }
        if self.state != NodeExecutionState::Active {
            self.replies.finish(
                self.now,
                request.token,
                Arc::new(verdict(self.unavailable())),
                effects,
            );
            return Ok(());
        }
        self.shared.queue.push_back(change);
        self.advance_shared(effects)
    }

    fn advance_shared(&mut self, effects: &mut Vec<Effect>) -> Result<(), CoreError> {
        while !self.shared.busy() {
            let Some(change) = self.shared.queue.pop_front() else {
                break;
            };
            let request = change.request.token;
            if !self.replies.ready(self.now, request, effects) {
                continue;
            }
            if self.state != NodeExecutionState::Active {
                self.replies.finish(
                    self.now,
                    request,
                    Arc::new(verdict(self.unavailable())),
                    effects,
                );
                continue;
            }
            let payload = change.payload;
            if let NodeExecutionDomainInput::Credential(credential) = change.update {
                let expected = self.domains.credential().ok_or(CoreError::IllegalFact)?;
                if credential.current_resource != expected.resource {
                    self.shared.comparing = Some(change);
                    effects.push(Effect::CompareCredential {
                        request,
                        payload,
                        expected,
                    });
                    break;
                }
            }
            let progression = self.domains.classify(change.update);
            if let DomainProgression::Conflict(conflict) = progression {
                self.replies.finish(
                    self.now,
                    request,
                    Arc::new(conflict_reply(conflict)),
                    effects,
                );
                continue;
            }
            let pending = Pending::start(
                change,
                &mut self.shared.queue,
                self.now,
                &mut self.replies,
                effects,
            );
            self.shared.pending = Some((pending, progression));
            self.shared.applying = true;
            effects.push(Effect::ApplyNodeExecutionDomain {
                request,
                payload,
                progression,
            });
        }
        Ok(())
    }

    pub(super) fn credential_compared(
        &mut self,
        operation: NonZeroU64,
        same_material: bool,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let mut change = self.shared.comparing.take().ok_or(CoreError::IllegalFact)?;
        if change.request.token != operation {
            return Err(CoreError::WrongIdentity);
        }
        let NodeExecutionDomainInput::Credential(ref mut credential) = change.update else {
            return Err(CoreError::IllegalFact);
        };
        credential.current_resource = self
            .domains
            .credential()
            .ok_or(CoreError::IllegalFact)?
            .resource;
        credential.same_material = same_material;
        self.shared.queue.push_front(change);
        self.advance_shared(effects)
    }

    pub(super) fn shared_applied(
        &mut self,
        operation: NonZeroU64,
        result: Result<(), Box<DomainRefusal>>,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        let (pending, progression) = self.shared.pending.take().ok_or(CoreError::IllegalFact)?;
        if pending.operation() != operation {
            return Err(CoreError::WrongIdentity);
        }
        let body = match result {
            Ok(()) => {
                let update = pending.original.update;
                self.domains
                    .apply(update)
                    .map_err(|_| CoreError::IllegalFact)?;
                let outcome = if progression == DomainProgression::Apply {
                    OperationOutcome::Accepted
                } else {
                    OperationOutcome::Idempotent
                };
                let receipt = self.domains.receipt(update, progression);
                let mut acknowledgement = self.acknowledgement(outcome);
                acknowledgement.receipt = Arc::new(
                    (*acknowledgement.receipt)
                        .clone()
                        .with_domains(vec![receipt.clone()]),
                );
                NodeExecutionReplyBody::NodeExecutionDomain {
                    outcome,
                    receipt,
                    acknowledgement,
                }
            }
            Err(failure) => {
                // The shared host may have applied a prefix before refusing.
                self.abort(effects)?;
                NodeExecutionReplyBody::Domain(*failure)
            }
        };
        pending.answer(body, self.now, &mut self.replies, effects);
        Ok(())
    }

    pub(super) fn shared_exited(&mut self, effects: &mut Vec<Effect>) -> Result<(), CoreError> {
        self.shared.applying = false;
        self.advance_shared(effects)
    }

    pub(super) fn reject_shared_queue(&mut self, effects: &mut Vec<Effect>) {
        for change in self.shared.queue.drain(..) {
            self.replies.finish(
                self.now,
                change.request.token,
                Arc::new(verdict(OperationOutcome::NodeExecutionTerminalReceipt)),
                effects,
            );
        }
    }
}

fn conflict_reply(conflict: DomainConflict) -> NodeExecutionReplyBody {
    use novarocks_execution_types::{
        SafeDetail,
        failure::{FailureClass, FailureFact, FailureReason, domain},
    };
    let code = match conflict {
        DomainConflict::SameTokenDifferentContent => 60,
        DomainConflict::Gap => 61,
        DomainConflict::AfterSeal => 62,
        DomainConflict::UnknownMember => 63,
        DomainConflict::NotMonotonic => 64,
    };
    NodeExecutionReplyBody::Domain(DomainRefusal {
        outcome: DomainFailureOutcome::DomainConflict,
        failure: OperationDomainFailure::new(
            FailureFact::new(
                FailureClass::Invariant,
                FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(code).unwrap()),
            ),
            SafeDetail::truncating(&conflict.to_string()),
        ),
    })
}
