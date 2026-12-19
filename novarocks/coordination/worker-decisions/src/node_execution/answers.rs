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

//! One read-only answer author for live final facts and compact facts.

use super::*;
use crate::retention::DecidedTask;

pub(super) struct Answer {
    pub(super) body: NodeExecutionReplyBody,
    pub(super) effect: Option<NodeExecutionEffect>,
}
impl Answer {
    fn body(body: NodeExecutionReplyBody) -> Self {
        Self { body, effect: None }
    }
    pub(super) fn emit(self, token: NonZeroU64, step: &mut NodeExecutionStep) {
        if let Some(effect) = self.effect {
            step.effects.push(effect);
        }
        step.reply(token, self.body);
    }
}
#[derive(Clone, Copy)]
pub(super) enum TaskAnswerRef<'a> {
    Live(&'a TaskRecord),
    Decided(&'a DecidedTask),
}
impl TaskAnswerRef<'_> {
    fn accepted(self) -> bool {
        match self {
            Self::Live(task) => task.accepted(),
            Self::Decided(_) => true,
        }
    }
    // Staged output and metrics can change before the next publication.
    // A replay of this version must agree with the subscription snapshot.
    fn status(self) -> TaskStatus {
        match self {
            Self::Live(task) => task.published.clone(),
            Self::Decided(task) => task.status().clone(),
        }
    }
    fn initial_domains(self) -> Arc<Vec<novarocks_execution_types::TaskDomainReceipt>> {
        match self {
            Self::Live(task) => task.initial_domain_receipts.clone(),
            Self::Decided(task) => task.initial_domains.clone(),
        }
    }
    fn replay_creation(self) -> Result<NodeExecutionReplyBody, CoreError> {
        match self {
            Self::Live(task) => {
                if let Some(refusal) = &task.creation_refusal {
                    return Ok(match refusal {
                        AdmissionRefusal::Verdict(outcome) => {
                            NodeExecutionReplyBody::Verdict(RequestResult::Outcome(*outcome))
                        }
                        AdmissionRefusal::Domain(outcome, failure) => {
                            NodeExecutionReplyBody::Domain(DomainRefusal {
                                outcome: *outcome,
                                failure: failure.clone(),
                            })
                        }
                    });
                }
                if task
                    .pending_reply_outcome
                    .is_some_and(|outcome| outcome != OperationOutcome::Accepted)
                {
                    return Ok(NodeExecutionCore::creation_reply_body(task));
                }
            }
            Self::Decided(_) => {}
        }
        let status = self.status();
        Ok(NodeExecutionReplyBody::Create {
            outcome: OperationOutcome::Idempotent,
            receipt: Arc::new(novarocks_execution_types::CreateTaskReceipt::from_shared(
                status.identity(),
                self.initial_domains(),
                status,
            )),
        })
    }
    fn expired_creation(self) -> NodeExecutionReplyBody {
        match self {
            Self::Decided(_) => NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::Idempotent,
            )),
            Self::Live(record) => {
                if let Some(AdmissionRefusal::Domain(outcome, failure)) = &record.creation_refusal {
                    return NodeExecutionReplyBody::Domain(DomainRefusal {
                        outcome: *outcome,
                        failure: failure.clone(),
                    });
                }
                NodeExecutionReplyBody::Verdict(match record.pending_reply_outcome {
                    Some(OperationOutcome::Accepted) => {
                        RequestResult::Outcome(OperationOutcome::Idempotent)
                    }
                    Some(outcome) => RequestResult::Outcome(outcome),
                    None => RequestResult::TimeoutWhileAccepted,
                })
            }
        }
    }
}

pub(super) struct AnswerView<'a> {
    pub(super) identity: NodeExecutionRef,
    pub(super) state: NodeExecutionState,
    pub(super) header: HeaderClaim,
    pub(super) cause: Option<AbortCause>,
    pub(super) domains: &'a NodeExecutionDomains,
    pub(super) live_tasks: Option<&'a BTreeMap<TaskIdentity, TaskRecord>>,
    pub(super) decided_tasks: &'a BTreeMap<TaskIdentity, DecidedTask>,
    pub(super) final_info:
        Option<&'a BTreeMap<TaskIdentity, crate::retention::FrozenFinalTaskInfo>>,
}
impl<'a> AnswerView<'a> {
    pub(super) fn from_live(core: &'a NodeExecutionCore) -> Self {
        Self {
            identity: core.identity,
            state: core.state,
            header: core.header,
            cause: core.closing.and_then(NodeExecutionClose::abort_cause),
            domains: &core.node_execution_domains,
            live_tasks: Some(&core.tasks),
            decided_tasks: &core.decided_tasks,
            final_info: Some(&core.final_info),
        }
    }
    fn task(&self, identity: TaskIdentity) -> Option<TaskAnswerRef<'a>> {
        if let Some(task) = self.live_tasks.and_then(|tasks| tasks.get(&identity)) {
            return Some(TaskAnswerRef::Live(task));
        }
        self.decided_tasks
            .get(&identity)
            .map(TaskAnswerRef::Decided)
    }
    pub(super) fn expired_request(&self, command: &NodeExecutionCommand) -> NodeExecutionReplyBody {
        match command {
            NodeExecutionCommand::Create { task, .. }
            | NodeExecutionCommand::InspectCreation { task } => self.task(*task).map_or_else(
                || {
                    NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                        OperationOutcome::OperationTimedOut,
                    ))
                },
                TaskAnswerRef::expired_creation,
            ),
            _ => NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                OperationOutcome::OperationTimedOut,
            )),
        }
    }
    pub(super) fn closed_outcome(&self) -> OperationOutcome {
        OperationOutcome::NodeExecutionTerminalReceipt
    }
    pub(super) fn acknowledgement(
        &self,
        outcome: OperationOutcome,
    ) -> NodeExecutionAcknowledgement {
        NodeExecutionAcknowledgement {
            outcome,
            receipt: Arc::new(novarocks_execution_types::NodeExecutionReceipt::new(
                self.identity,
                self.state,
            )),
            termination_cause: self.cause,
        }
    }
    pub(super) fn header_acknowledgement(
        &self,
        outcome: OperationOutcome,
    ) -> NodeExecutionAcknowledgement {
        let mut ack = self.acknowledgement(outcome);
        if let Some(current) = self.domains.credential() {
            let initial = self.header.semantics;
            let catalog = NodeExecutionDomainInput::Catalog {
                version: DomainVersion::FIRST,
                fingerprint: initial.catalog,
            };
            let filter = NodeExecutionDomainInput::Filter {
                version: DomainVersion::FIRST,
                fingerprint: initial.shared_filter,
            };
            let credential = NodeExecutionDomainInput::Credential(crate::domain::CredentialInput {
                credential_domain_id: current.credential_domain_id,
                epoch: current.epoch,
                current_resource: current.resource,
                replacement_resource: current.resource,
                same_material: true,
            });
            let progression = |input| {
                if outcome == OperationOutcome::Accepted {
                    DomainProgression::Apply
                } else {
                    self.domains.classify(input)
                }
            };
            let domains = vec![
                self.domains.receipt(catalog, progression(catalog)),
                self.domains.receipt(filter, progression(filter)),
                self.domains.receipt(credential, progression(credential)),
            ];
            ack.receipt = Arc::new(
                novarocks_execution_types::NodeExecutionReceipt::new(self.identity, self.state)
                    .with_domains(domains),
            );
        }
        ack
    }
    pub(super) fn release(
        &self,
        release: novarocks_execution_types::ReleaseOutcome,
    ) -> NodeExecutionReplyBody {
        NodeExecutionReplyBody::Release {
            node_execution: self.identity,
            release,
            state: self.state,
            termination_cause: self.cause,
        }
    }
    fn accepted_task(
        &self,
        identity: TaskIdentity,
    ) -> Result<Result<TaskAnswerRef<'a>, OperationOutcome>, CoreError> {
        if identity.verify_node_execution(self.identity).is_err() {
            return Ok(Err(OperationOutcome::IdentityMismatch));
        }
        match self.task(identity) {
            Some(task) if task.accepted() => Ok(Ok(task)),
            Some(_) => Ok(Err(OperationOutcome::InvalidStateOrRequest)),
            None => Ok(Err(TaskControlRefusal::NotOwned.outcome())),
        }
    }
    /// Admission checks only identity and the original Accepted decision;
    /// this does not inspect or publish the deferred read's business facts.
    pub(super) fn task_read_refusal(
        &self,
        task: TaskIdentity,
    ) -> Result<Option<OperationOutcome>, CoreError> {
        Ok(self.accepted_task(task)?.err())
    }
    /// A metadata inspection can refuse an update but never acquire the
    /// original Task's causal predecessor or authorize a domain application.
    pub(super) fn inspect_task_update_outcome(
        &self,
        task: TaskIdentity,
    ) -> Result<OperationOutcome, CoreError> {
        if task.verify_node_execution(self.identity).is_err() {
            return Ok(OperationOutcome::IdentityMismatch);
        }
        if !matches!(self.state, NodeExecutionState::Active) {
            return Ok(self.closed_outcome());
        }
        Ok(match self.accepted_task(task)? {
            Err(outcome) => outcome,
            Ok(TaskAnswerRef::Decided(_)) => OperationOutcome::TerminalRejected,
            Ok(TaskAnswerRef::Live(record)) if record.state.is_terminal() => {
                OperationOutcome::TerminalRejected
            }
            Ok(TaskAnswerRef::Live(_)) => OperationOutcome::InvalidStateOrRequest,
        })
    }
    pub(super) fn terminal_command(
        &self,
        token: NonZeroU64,
        command: &mut NodeExecutionCommand,
    ) -> Result<Answer, CoreError> {
        let cancel = matches!(command, NodeExecutionCommand::Cancel { .. });
        let verdict = |outcome| {
            Answer::body(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                outcome,
            )))
        };
        Ok(match command {
            NodeExecutionCommand::AwaitTaskReadSeal { .. } => return Err(CoreError::IllegalFact),
            NodeExecutionCommand::InspectTaskUpdate { task } => {
                verdict(self.inspect_task_update_outcome(*task)?)
            }
            NodeExecutionCommand::Create { task, .. }
            | NodeExecutionCommand::InspectCreation { task } => {
                if task.verify_node_execution(self.identity).is_err() {
                    verdict(OperationOutcome::IdentityMismatch)
                } else if let Some(record) = self.task(*task) {
                    Answer::body(record.replay_creation()?)
                } else {
                    verdict(self.closed_outcome())
                }
            }
            NodeExecutionCommand::Cancel { task, .. }
            | NodeExecutionCommand::GetDynamicFilters { task, .. } => {
                match self.accepted_task(*task)? {
                    Err(outcome) => verdict(outcome),
                    Ok(record) => {
                        if cancel {
                            Answer::body(NodeExecutionReplyBody::Task {
                                outcome: OperationOutcome::Accepted,
                                status: Arc::new(record.status()),
                            })
                        } else {
                            verdict(OperationOutcome::Idempotent)
                        }
                    }
                }
            }
            NodeExecutionCommand::GetFinalInfo { task, stop_version } => {
                match self.accepted_task(*task)? {
                    Err(outcome) => verdict(outcome),
                    Ok(_) => Answer::body(crate::retention::FrozenFinalTaskInfo::answer(
                        self.decided_tasks
                            .get(task)
                            .and_then(|task| task.final_info.as_ref())
                            .or_else(|| self.final_info.and_then(|infos| infos.get(task))),
                        *stop_version,
                    )),
                }
            }
            NodeExecutionCommand::UpdateTask { task, payload, .. } => Answer {
                body: NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    self.closed_outcome(),
                )),
                effect: Some(NodeExecutionEffect::DomainRequestCompleted {
                    request: token,
                    payload: *payload,
                    task: Some(*task),
                }),
            },
            NodeExecutionCommand::UpdateNodeExecution { payload, .. } => Answer {
                body: NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    self.closed_outcome(),
                )),
                effect: Some(NodeExecutionEffect::DomainRequestCompleted {
                    request: token,
                    payload: *payload,
                    task: None,
                }),
            },
            NodeExecutionCommand::Subscribe {
                generation,
                resume_revision,
            } => {
                if *generation == 0 {
                    verdict(OperationOutcome::InvalidStateOrRequest)
                } else {
                    Answer {
                        body: NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                            OperationOutcome::Accepted,
                        )),
                        effect: Some(NodeExecutionEffect::Subscribe {
                            request: token,
                            generation: *generation,
                            resume_revision: *resume_revision,
                        }),
                    }
                }
            }
            NodeExecutionCommand::Abort { .. } => {
                Answer::body(NodeExecutionReplyBody::NodeExecution(
                    self.acknowledgement(OperationOutcome::NodeExecutionTerminalReceipt),
                ))
            }
            NodeExecutionCommand::Release => Answer::body(
                self.release(novarocks_execution_types::ReleaseOutcome::AlreadyTerminal),
            ),
        })
    }
    pub(super) fn decided_task_command(
        &self,
        token: NonZeroU64,
        command: &NodeExecutionCommand,
    ) -> Result<Option<Answer>, CoreError> {
        let Some(identity) = command.task() else {
            return Ok(None);
        };
        let Some(task) = self.decided_tasks.get(&identity) else {
            return Ok(None);
        };
        let answer = match command {
            NodeExecutionCommand::UpdateTask { payload, .. }
                if matches!(self.state, NodeExecutionState::Active) =>
            {
                Answer {
                    body: NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                        OperationOutcome::TerminalRejected,
                    )),
                    effect: Some(NodeExecutionEffect::DomainRequestCompleted {
                        request: token,
                        payload: *payload,
                        task: Some(identity),
                    }),
                }
            }
            NodeExecutionCommand::Create { .. } | NodeExecutionCommand::InspectCreation { .. } => {
                Answer::body(TaskAnswerRef::Decided(task).replay_creation()?)
            }
            NodeExecutionCommand::Cancel { .. } => Answer::body(NodeExecutionReplyBody::Task {
                outcome: OperationOutcome::Accepted,
                status: Arc::new(task.status().clone()),
            }),
            NodeExecutionCommand::GetFinalInfo { stop_version, .. } => {
                Answer::body(crate::retention::FrozenFinalTaskInfo::answer(
                    task.final_info.as_ref(),
                    *stop_version,
                ))
            }
            NodeExecutionCommand::GetDynamicFilters { .. } => {
                Answer::body(NodeExecutionReplyBody::Verdict(RequestResult::Outcome(
                    OperationOutcome::Idempotent,
                )))
            }
            _ => return Ok(None),
        };
        Ok(Some(answer))
    }
}
