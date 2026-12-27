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
use novarocks_execution_types::{ExchangeDeliveryRequirement, TaskConclusionPort};

impl RequestKind {
    fn operation_kind(&self) -> OperationKind {
        match self {
            Self::Header(_) => OperationKind::CreationHeader,
            Self::Create { .. } => OperationKind::CreateTask,
            Self::Update(..) => OperationKind::UpdateTask,
            Self::Advance(..) => OperationKind::UpdateNodeExecution,
            Self::Cancel(_) => OperationKind::CancelTask,
            Self::Abort(_) => OperationKind::AbortNodeExecution,
            Self::Release => OperationKind::ReleaseNodeExecution,
            Self::FinalInfo { .. } => OperationKind::GetFinalTaskInfo,
            Self::DynamicFilters { .. } => OperationKind::FetchTaskDynamicFilters,
        }
    }
}
impl NodeTask {
    pub(super) fn request(&mut self, request: Box<NodeRequest>) -> Result<(), CoreError> {
        #[cfg(novarocks_dev_controls)]
        let inject_panic = request.inject_panic;
        let NodeRequest {
            operation,
            deadline,
            kind,
            reply,
            ..
        } = *request;
        let token = self.next_id();
        let payload = PayloadId(token.get());
        let waiting = Waiting {
            operation,
            kind: kind.operation_kind(),
            reply,
            body: Some(Box::new(kind)),
        };
        self.replies.insert(token, waiting);
        #[cfg(novarocks_dev_controls)]
        if inject_panic {
            panic!(
                "{} node_execution={:?} operation={}",
                novarocks_observation_markers::NODE_WRITER_PANIC,
                self.instance.node,
                operation
            );
        }
        let kind = self.replies[&token]
            .body
            .as_deref()
            .expect("original request");
        let command = match kind {
            RequestKind::Header(header) => {
                let semantics = header.semantic_identity().into();
                Command::ReplayHeader {
                    semantics,
                    same_material: self.route.published.exact_header(operation, header),
                }
            }
            RequestKind::Create {
                request,
                projection,
                ..
            } => Command::Create {
                task: request.descriptor().identity(),
                payload,
                cost: projection.cost,
                shape: projection.shape.clone(),
                must_drain: request
                    .descriptor()
                    .topology()
                    .inbound()
                    .iter()
                    .any(|input| input.delivery() == ExchangeDeliveryRequirement::MustDrain),
            },
            RequestKind::Update(update, ..) => Command::UpdateTask {
                task: update.identity(),
                payload,
                update: task_input(update.domain()),
            },
            RequestKind::Advance(update, ..) => {
                let update = match update.domain() {
                    NodeExecutionDomainUpdate::CatalogBinding { version, payload } => {
                        NodeExecutionDomainInput::Catalog {
                            version: *version,
                            fingerprint: payload.fingerprint(),
                        }
                    }
                    NodeExecutionDomainUpdate::SharedDynamicFilter { version, payload } => {
                        NodeExecutionDomainInput::Filter {
                            version: *version,
                            fingerprint: payload.fingerprint(),
                        }
                    }
                    NodeExecutionDomainUpdate::Credential(update) => {
                        NodeExecutionDomainInput::Credential(CredentialInput {
                            credential_domain_id: update.credential_domain_id(),
                            epoch: update.epoch(),
                            current_resource: self
                                .core()
                                .current_credential()
                                .map_or(self.core().header().payload.0, |current| current.resource),
                            replacement_resource: token.get(),
                            same_material: self.matches_credential(update),
                        })
                    }
                };
                Command::UpdateNodeExecution { payload, update }
            }
            RequestKind::Cancel(cancel) => Command::Cancel {
                task: cancel.identity(),
                reason: cancel.reason(),
            },
            RequestKind::Abort(abort) => Command::Abort {
                cause: abort.cause(),
            },
            RequestKind::Release => Command::Release,
            RequestKind::FinalInfo { task, stop_version } => Command::GetFinalInfo {
                task: *task,
                stop_version: *stop_version,
            },
            RequestKind::DynamicFilters { task, acknowledged } => Command::GetDynamicFilters {
                task: *task,
                acknowledged: *acknowledged,
            },
        };
        self.decide(Input::Request {
            request: RequestReplyTag {
                token,
                operation,
                deadline,
            },
            command,
        })
    }

    pub(super) fn matches_credential(&self, update: &CredentialUpdate) -> bool {
        let current = self
            .route
            .published
            .credential
            .read()
            .expect("node credential")
            .clone();
        current.is_some_and(|credential| update.matches_installed(credential.material().as_ref()))
    }
    pub(super) fn answer(
        &mut self,
        settlement: novarocks_worker_decisions::node_execution::NodeExecutionRequestSettlement,
    ) -> Result<(), CoreError> {
        let token = settlement.request.token;
        if let Some(stream) = self.streams.remove(&token) {
            if !settlement.body.matches(
                novarocks_worker_decisions::node_execution::RequestResult::Outcome(
                    OperationOutcome::Accepted,
                ),
            ) {
                let _ = stream.commit(Err(WorkerObservationError::IntakeRejected(settlement.body)));
            }
            return Ok(());
        }
        let waiting = &self.replies[&token];
        let reply = match settlement.body.as_ref() {
            Body::ReadPayload {
                version, payload, ..
            } => {
                let task = settlement.task.ok_or(CoreError::UnknownTask)?;
                let Some(RequestKind::DynamicFilters { acknowledged, .. }) =
                    waiting.body.as_deref()
                else {
                    return Err(CoreError::IllegalFact);
                };
                let read = if let Some(read) =
                    self.final_filters.as_ref().and_then(|map| map.get(&task))
                {
                    if read.version() != *version || payload.0 != version.get() {
                        return Err(CoreError::IllegalFact);
                    }
                    read.clone()
                } else {
                    self.tasks
                        .get_mut(&task)
                        .ok_or(CoreError::UnknownTask)?
                        .execution
                        .filters
                        .read(*version, *payload, *acknowledged)
                        .ok_or(CoreError::IllegalFact)?
                };
                Reply::DynamicFilters(settlement.body, read)
            }
            _ if waiting.kind == OperationKind::CreationHeader => {
                Reply::Control(Arc::new(match settlement.body.as_ref() {
                    Body::NodeExecution(ack) => WorkerControlReplyBody::NodeExecution(ack.clone()),
                    Body::Domain(failure) => WorkerControlReplyBody::Domain(failure.clone()),
                    Body::Verdict(result) => WorkerControlReplyBody::Verdict(*result),
                    _ => return Err(CoreError::IllegalFact),
                }))
            }
            _ => Reply::Node(settlement.body),
        };
        self.answer_slot(
            waiting.operation,
            waiting.kind,
            waiting.reply.clone(),
            reply,
        );
        let request = self.replies.remove(&token).expect("settled request");
        if let Some(body) = request.body {
            self.dispose(body)
        }
        Ok(())
    }
    pub(super) fn answer_slot(
        &mut self,
        operation: TaskOperationId,
        kind: OperationKind,
        slot: ReplySlot<RequestReply>,
        reply: Reply,
    ) {
        let event = publication::protocol_event(operation, kind, &reply);
        if let Err(value) = slot.commit(Ok(reply)) {
            self.dispose(value)
        }
        if let Some(event) = event {
            publication::observe(&self.services.execution.ports, event)
        }
    }
    pub(super) fn apply(
        &mut self,
        token: NonZeroU64,
        task: TaskIdentity,
        change: TaskDomainInput,
    ) -> Result<(), CoreError> {
        let waiting = &self.replies[&token];
        let operation = waiting.operation;
        let target = &self.tasks[&task];
        let endpoints = target
            .endpoints
            .as_ref()
            .ok_or(CoreError::IllegalFact)?
            .clone();
        let control = target.execution.control.clone();
        let result = match change {
            TaskDomainInput::Open { edges } => {
                endpoints.open_edges(&TaskDomainUpdate::OpenExchangeEdges { edges }, operation)
            }
            TaskDomainInput::Close { destinations } => endpoints.withdraw(
                &TaskDomainUpdate::CloseExchangeDestination { destinations },
                operation,
            ),
            TaskDomainInput::Filter { .. } | TaskDomainInput::Split { .. } => {
                let Some(RequestKind::Update(update, ..)) = waiting.body.as_deref() else {
                    return Err(CoreError::IllegalFact);
                };
                let domain = update.domain().clone();
                let sender = self.inbox.sender.clone();
                let binding = target.binding.clone();
                self.blocking(NodeJob::Apply(task), move || {
                    let result = if binding.snapshot().is_ok_and(|row| row.status.is_terminal()) {
                        Err(TaskUpdateRefusal::Terminal)
                    } else {
                        let result = match change {
                            TaskDomainInput::Filter { .. } => {
                                endpoints.apply_filter(&domain, operation)
                            }
                            _ => endpoints.apply_splits(&domain, operation),
                        };
                        result.map_err(|failure| {
                            let refusal = refusal(&failure);
                            control.submit(TaskConclusionProposal::Failed {
                                phase: TaskFailurePhase::Execution,
                                cause: failure.into_failure(),
                            });
                            refusal
                        })
                    };
                    let _ = sender.send(NodeMessage::UpdateApplied {
                        task,
                        operation: token,
                        result,
                    });
                });
                return Ok(());
            }
        };
        let result = match result {
            Ok(value) => Ok(value),
            Err(failure) => {
                let refusal = refusal(&failure);
                let proposal = control.prepare(TaskConclusionProposal::Failed {
                    cause: failure.into_failure(),
                    phase: TaskFailurePhase::Execution,
                });
                let mut batch =
                    Box::<novarocks_worker_decisions::proposal_summary::ProposalSummary>::default();
                batch.push(proposal);
                self.decide(Input::Proposals { task, batch })?;
                Err(refusal)
            }
        };
        self.decide(Input::UpdateApplied {
            task,
            operation: token,
            result,
        })
    }
    pub(super) fn apply_shared(
        &mut self,
        token: NonZeroU64,
        progression: novarocks_execution_types::DomainProgression,
    ) -> Result<(), CoreError> {
        let Some(RequestKind::Advance(update, ..)) = self.replies[&token].body.as_deref() else {
            return Err(CoreError::IllegalFact);
        };
        let domain = update.domain().clone();
        if let NodeExecutionDomainUpdate::Credential(update) = &domain
            && progression == novarocks_execution_types::DomainProgression::Apply
        {
            self.updating_credential = Some(update.clone());
        }
        let shared = self.shared.clone();
        self.blocking(NodeJob::ApplyShared, move || shared.apply(token, &domain));
        Ok(())
    }
}
fn refusal(failure: &HostRejection) -> TaskUpdateRefusal {
    TaskUpdateRefusal::Domain(Box::new(DomainRefusal {
        outcome: crate::task_domain_execution::failure_outcome(failure),
        failure: failure.operation_failure(),
    }))
}
pub(super) fn task_input(update: &TaskDomainUpdate) -> TaskDomainInput {
    match update {
        TaskDomainUpdate::SplitAssignment(intent) => TaskDomainInput::Split {
            node: intent.node(),
            offer: intent.offer(),
        },
        TaskDomainUpdate::TaskDynamicFilter { version, payload } => TaskDomainInput::Filter {
            version: *version,
            fingerprint: payload.fingerprint(),
        },
        TaskDomainUpdate::OpenExchangeEdges { edges } => TaskDomainInput::Open {
            edges: edges.clone(),
        },
        TaskDomainUpdate::CloseExchangeDestination { destinations } => TaskDomainInput::Close {
            destinations: destinations.clone(),
        },
    }
}
