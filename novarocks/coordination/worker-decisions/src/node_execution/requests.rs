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

//! A token belongs to one RPC. Its expiry never cancels an accepted job.
use super::*;
use novarocks_execution_types::{CreateTaskReceipt, NodeExecutionReceipt};

#[derive(Debug)]
struct Waiting {
    request: RequestReplyTag,
    task: Option<TaskIdentity>,
    accepted: bool,
}

#[derive(Debug, Default)]
pub(super) struct Replies {
    pending: BTreeMap<NonZeroU64, Waiting>,
    deadlines: BTreeSet<(MonotonicInstant, NonZeroU64)>,
}

pub(super) fn verdict(outcome: OperationOutcome) -> NodeExecutionReplyBody {
    NodeExecutionReplyBody::Verdict(RequestResult::Outcome(outcome))
}

impl Replies {
    pub(super) fn next_deadline(&self) -> Option<MonotonicInstant> {
        self.deadlines.first().map(|(at, _)| *at)
    }

    pub(super) fn wait(
        &mut self,
        request: RequestReplyTag,
        task: Option<TaskIdentity>,
        accepted: bool,
    ) {
        self.deadlines.insert((request.deadline, request.token));
        self.pending.insert(
            request.token,
            Waiting {
                request,
                task,
                accepted,
            },
        );
    }

    pub(super) fn admit(&mut self, token: NonZeroU64) {
        self.pending
            .get_mut(&token)
            .expect("pending update")
            .accepted = true;
    }

    pub(super) fn ready(
        &mut self,
        now: MonotonicInstant,
        token: NonZeroU64,
        effects: &mut Vec<Effect>,
    ) -> bool {
        if let Some(waiter) = self.pending.get(&token) {
            if now < waiter.request.deadline {
                return true;
            }
            self.finish(
                now,
                token,
                Arc::new(verdict(OperationOutcome::OperationTimedOut)),
                effects,
            );
        }
        false
    }

    pub(super) fn finish(
        &mut self,
        now: MonotonicInstant,
        token: NonZeroU64,
        body: Arc<NodeExecutionReplyBody>,
        effects: &mut Vec<Effect>,
    ) {
        let Some(Waiting {
            request,
            task,
            accepted,
        }) = self.pending.remove(&token)
        else {
            return;
        };
        self.deadlines.remove(&(request.deadline, token));
        let body = if now < request.deadline {
            body
        } else if accepted {
            Arc::new(NodeExecutionReplyBody::Verdict(
                RequestResult::TimeoutWhileAccepted,
            ))
        } else {
            Arc::new(verdict(OperationOutcome::OperationTimedOut))
        };
        reply(request, task, body, effects);
    }
}

fn reply(
    request: RequestReplyTag,
    task: Option<TaskIdentity>,
    body: Arc<NodeExecutionReplyBody>,
    effects: &mut Vec<Effect>,
) {
    effects.push(Effect::Reply(NodeExecutionRequestSettlement::new(
        request, task, body,
    )));
}

impl Command {
    pub fn task(&self) -> Option<TaskIdentity> {
        match self {
            Self::Create { task, .. }
            | Self::InspectCreation { task }
            | Self::InspectTaskUpdate { task }
            | Self::UpdateTask { task, .. }
            | Self::Cancel { task, .. }
            | Self::GetFinalInfo { task, .. }
            | Self::GetDynamicFilters { task, .. } => Some(*task),
            _ => None,
        }
    }
}

impl NodeExecutionCore {
    pub(super) fn expire_requests(&mut self, effects: &mut Vec<Effect>) {
        while let Some(&(deadline, token)) = self.replies.deadlines.first() {
            if self.now < deadline {
                break;
            }
            let task = self.replies.pending[&token].task;
            self.replies.finish(
                self.now,
                token,
                Arc::new(verdict(OperationOutcome::OperationTimedOut)),
                effects,
            );
            if let Some(task) = task {
                if let Some(record) = self.tasks.get_mut(&task) {
                    record.updates.expire(token);
                }
            } else {
                self.header_waiters.remove(&token);
                self.shared.expire(token);
            }
        }
    }

    pub(super) fn request(
        &mut self,
        request: RequestReplyTag,
        command: Command,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        self.expire_retention(effects);
        let task = command.task();
        if self.replies.pending.contains_key(&request.token) {
            return Err(CoreError::WrongIdentity);
        }
        let body = if self.expired
            || (self.draining && matches!(command, Command::ReplayHeader { .. }))
        {
            match command {
                Command::Abort { .. } | Command::Release { .. } | Command::ReplayHeader { .. } => {
                    NodeExecutionReplyBody::NodeExecution(
                        self.acknowledgement(OperationOutcome::Gone),
                    )
                }
                _ => verdict(OperationOutcome::Gone),
            }
        } else if self.now >= request.deadline {
            // A duplicate of an accepted creation cannot promise absence.
            if matches!(
                command,
                Command::Create { .. } | Command::InspectCreation { .. }
            ) && task.is_some_and(|identity| self.status(identity).is_some())
            {
                verdict(OperationOutcome::Idempotent)
            } else {
                verdict(OperationOutcome::OperationTimedOut)
            }
        } else if task.is_some_and(|task| task.verify_node_execution(self.identity).is_err()) {
            verdict(OperationOutcome::IdentityMismatch)
        } else {
            match command {
                Command::Create {
                    task,
                    payload,
                    cost,
                    shape,
                    must_drain,
                } => {
                    if let Some(status) = self.status(task) {
                        Self::creation(status, OperationOutcome::Idempotent)
                    } else if self.state != NodeExecutionState::Active {
                        verdict(self.unavailable())
                    } else if let Some(measured_bytes) = cost.preparation_bytes() {
                        let record = TaskRecord::new(task, shape, must_drain, self.wall_now());
                        effects.push(Effect::Accept {
                            task,
                            payload,
                            measured_bytes,
                        });
                        record.publish_current(effects);
                        let body = Self::creation(&record.published, OperationOutcome::Accepted);
                        self.tasks.insert(task, record);
                        body
                    } else {
                        verdict(OperationOutcome::ResourceExhausted)
                    }
                }
                Command::InspectCreation { task } => self.status(task).map_or_else(
                    || verdict(self.unavailable()),
                    |status| Self::creation(status, OperationOutcome::Idempotent),
                ),
                Command::InspectTaskUpdate { task } => verdict(
                    self.update_refusal(task)
                        .unwrap_or(OperationOutcome::InvalidStateOrRequest),
                ),
                Command::Cancel { task, reason } => {
                    if self.tasks.contains_key(&task) {
                        self.proposals(
                            task,
                            completion::stop(TerminationDetail::Canceled(reason)),
                            effects,
                        )?;
                    }
                    match self.status(task) {
                        Some(status) => NodeExecutionReplyBody::Task {
                            outcome: OperationOutcome::Accepted,
                            status: Arc::new(status.clone()),
                        },
                        None => verdict(TaskControlRefusal::NotOwned.outcome()),
                    }
                }
                Command::UpdateTask {
                    task,
                    payload,
                    update,
                } => return self.update(request, task, payload, update, effects),
                Command::UpdateNodeExecution { payload, update } => {
                    return self.update_shared(request, payload, update, effects);
                }
                Command::ReplayHeader {
                    semantics,
                    same_material,
                } => {
                    let outcome = if semantics.identity != self.header.semantics.identity {
                        OperationOutcome::NodeExecutionConflict
                    } else if self.closing.is_some() {
                        OperationOutcome::NodeExecutionTerminalReceipt
                    } else if request.operation != self.header.operation
                        || semantics != self.header.semantics
                    {
                        OperationOutcome::NodeExecutionConflict
                    } else if !self.materialized {
                        self.replies.wait(request, None, true);
                        self.header_waiters.insert(request.token, same_material);
                        return Ok(());
                    } else {
                        self.replay_outcome(same_material)?
                    };
                    NodeExecutionReplyBody::NodeExecution(self.header_acknowledgement(outcome))
                }
                Command::GetFinalInfo { task, stop_version } => {
                    let frozen = self
                        .tasks
                        .get(&task)
                        .and_then(|record| record.final_info.as_ref())
                        .or_else(|| {
                            self.decided
                                .get(&task)
                                .and_then(|record| record.final_info.as_ref())
                        });
                    FrozenFinalTaskInfo::answer(frozen, stop_version)
                }
                Command::GetDynamicFilters { task, acknowledged } => {
                    let filter = self
                        .tasks
                        .get(&task)
                        .map(|record| record.filter)
                        .or_else(|| self.decided.get(&task).map(|record| record.filter));
                    match filter {
                        None => verdict(TaskControlRefusal::NotOwned.outcome()),
                        Some(None) if acknowledged.is_none() => {
                            verdict(OperationOutcome::Idempotent)
                        }
                        Some(Some((advertisement, payload)))
                            if acknowledged.is_none_or(|v| v <= advertisement.version()) =>
                        {
                            let version = advertisement.version();
                            let outcome = if acknowledged == Some(version) {
                                OperationOutcome::Idempotent
                            } else {
                                OperationOutcome::Accepted
                            };
                            NodeExecutionReplyBody::ReadPayload {
                                version,
                                payload,
                                outcome,
                            }
                        }
                        _ => verdict(OperationOutcome::InvalidStateOrRequest),
                    }
                }
                Command::Subscribe {
                    generation,
                    resume_revision,
                } => {
                    if generation <= self.last_generation {
                        verdict(OperationOutcome::InvalidStateOrRequest)
                    } else {
                        effects.push(Effect::Subscribe {
                            request: request.token,
                            generation,
                            resume_revision,
                        });
                        verdict(OperationOutcome::Accepted)
                    }
                }
                Command::Release { retention } => {
                    self.close_request(NodeExecutionClose::Release, retention, effects)?
                }
                Command::Abort { cause, retention } => self.close_request(
                    NodeExecutionClose::Abort(NodeExecutionAbortOrigin::RequestOrPolicy { cause }),
                    retention,
                    effects,
                )?,
            }
        };
        reply(request, task, Arc::new(body), effects);
        Ok(())
    }

    fn creation(status: &TaskStatus, outcome: OperationOutcome) -> NodeExecutionReplyBody {
        NodeExecutionReplyBody::Create {
            outcome,
            receipt: Arc::new(CreateTaskReceipt::new(status.identity(), status.clone())),
        }
    }

    pub(super) fn unavailable(&self) -> OperationOutcome {
        if self.closing.is_some() {
            OperationOutcome::NodeExecutionTerminalReceipt
        } else {
            OperationOutcome::NotReady
        }
    }

    fn close_request(
        &mut self,
        close: NodeExecutionClose,
        retention: ProtocolRetention,
        effects: &mut Vec<Effect>,
    ) -> Result<NodeExecutionReplyBody, CoreError> {
        let outcome = if self.closing.is_none() {
            self.begin_close(close, retention, effects)?;
            OperationOutcome::Accepted
        } else {
            OperationOutcome::NodeExecutionTerminalReceipt
        };
        Ok(NodeExecutionReplyBody::NodeExecution(
            self.acknowledgement(outcome),
        ))
    }

    pub(super) fn acknowledgement(
        &self,
        outcome: OperationOutcome,
    ) -> NodeExecutionAcknowledgement {
        let state = if outcome == OperationOutcome::Gone {
            NodeExecutionState::Gone
        } else {
            self.state
        };
        let cause = self.closing.and_then(NodeExecutionClose::abort_cause);
        NodeExecutionAcknowledgement {
            outcome,
            receipt: Arc::new(
                NodeExecutionReceipt::new(self.identity, state).with_termination_cause(cause),
            ),
        }
    }

    fn replay_outcome(&self, same_material: bool) -> Result<OperationOutcome, CoreError> {
        let current = self.domains.credential().ok_or(CoreError::IllegalFact)?;
        Ok(
            if same_material
                && current.credential_domain_id == self.header.semantics.credential_domain_id
                && current.epoch == self.header.semantics.credential_epoch
            {
                OperationOutcome::Idempotent
            } else {
                OperationOutcome::NodeExecutionConflict
            },
        )
    }

    fn header_acknowledgement(&self, outcome: OperationOutcome) -> NodeExecutionAcknowledgement {
        let mut ack = self.acknowledgement(outcome);
        if let Some(current) = self.domains.credential() {
            let initial = self.header.semantics;
            let domains = [
                NodeExecutionDomainInput::Catalog {
                    version: DomainVersion::FIRST,
                    fingerprint: initial.catalog,
                },
                NodeExecutionDomainInput::Filter {
                    version: DomainVersion::FIRST,
                    fingerprint: initial.shared_filter,
                },
                NodeExecutionDomainInput::Credential(crate::domain::CredentialInput {
                    credential_domain_id: current.credential_domain_id,
                    epoch: current.epoch,
                    current_resource: current.resource,
                    replacement_resource: current.resource,
                    same_material: true,
                }),
            ]
            .into_iter()
            .map(|input| {
                let progression = if outcome == OperationOutcome::Accepted {
                    DomainProgression::Apply
                } else {
                    self.domains.classify(input)
                };
                self.domains.receipt(input, progression)
            })
            .collect();
            ack.receipt = Arc::new((*ack.receipt).clone().with_domains(domains));
        }
        ack
    }

    pub(super) fn materialize(
        &mut self,
        result: Result<NodeExecutionMaterialized, AdmissionRefusal>,
        effects: &mut Vec<Effect>,
    ) -> Result<(), CoreError> {
        if self.materialized {
            return Err(CoreError::IllegalFact);
        }
        let outcome = match result {
            Ok(material) if self.state == NodeExecutionState::Establishing => {
                let initial = self.header.semantics;
                self.domains = NodeExecutionDomains::install_initial(
                    initial.catalog,
                    initial.shared_filter,
                    CredentialState {
                        credential_domain_id: initial.credential_domain_id,
                        epoch: initial.credential_epoch,
                        resource: material.initial_credential_resource,
                    },
                );
                self.state = NodeExecutionState::Active;
                Ok(OperationOutcome::Accepted)
            }
            Ok(_) => Ok(OperationOutcome::NodeExecutionTerminalReceipt),
            Err(refusal) => {
                if matches!(
                    refusal.outcome(),
                    OperationOutcome::Accepted | OperationOutcome::Idempotent
                ) {
                    return Err(CoreError::IllegalFact);
                }
                self.abort(effects)?;
                match refusal {
                    AdmissionRefusal::Verdict(outcome) => Ok(outcome),
                    AdmissionRefusal::Domain(outcome, failure) => {
                        Err(DomainRefusal { outcome, failure })
                    }
                }
            }
        };
        self.materialized = true;
        let decision = HeaderDecision {
            state: self.state,
            decided_at: self.now,
            acknowledgement: outcome
                .as_ref()
                .ok()
                .map(|outcome| self.header_acknowledgement(*outcome)),
            outcome: outcome.clone(),
        };
        effects.push(Effect::HeaderDecided { decision });
        for (token, same_material) in std::mem::take(&mut self.header_waiters) {
            let body = match &outcome {
                Ok(OperationOutcome::Accepted) => NodeExecutionReplyBody::NodeExecution(
                    self.header_acknowledgement(self.replay_outcome(same_material)?),
                ),
                Ok(other) => {
                    NodeExecutionReplyBody::NodeExecution(self.header_acknowledgement(*other))
                }
                Err(refusal) => NodeExecutionReplyBody::Domain(refusal.clone()),
            };
            self.replies
                .finish(self.now, token, Arc::new(body), effects);
        }
        Ok(())
    }
}
