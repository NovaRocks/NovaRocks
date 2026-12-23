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

//! Bind exact payloads before dispatch. Materialize task creations only after readiness.
use super::{AttemptCreationHeaderMaterial, SendPayloads, payloads::CreationSource};
use crate::task_execution::{closing::CleanupRequest, intent::OperationIntent};
use novarocks_attempt::{
    effect::{DispatchBatch, OperationIntent as ProtocolIntent, TaskDomainIntent},
    start::PayloadRef,
};
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};
use novarocks_execution_types::{
    OperationEnvelope, OperationKind, SplitAssignmentIntent, TaskDomainUpdate, TaskIdentity,
    TaskOperationId, UpdateTask,
};
use std::{
    collections::{BTreeMap, BTreeSet, btree_map::Entry},
    sync::{Arc, OnceLock},
};
/// Holds each frozen rich request once for its logical operation. Physical
/// replays borrow the same backing by cloning the original intent handle.
#[derive(Default)]
pub(crate) struct FrozenSendRequests {
    pub(in crate::task_execution) split_payloads: BTreeMap<PayloadRef, FrozenSplitPayload>,
    creation_header: Option<Arc<AttemptCreationHeaderMaterial>>,
}

pub(crate) struct FrozenSplitPayload {
    task: TaskIdentity,
    pub(in crate::task_execution) assignment: SplitAssignmentIntent,
    pub(in crate::task_execution) request: OnceLock<Arc<UpdateTask>>,
}

impl FrozenSendRequests {
    pub(crate) fn with_creation_header(
        creation_header: Arc<AttemptCreationHeaderMaterial>,
    ) -> Self {
        Self {
            creation_header: Some(creation_header),
            ..Self::default()
        }
    }

    pub(crate) fn install_split_payload(
        &mut self,
        reference: PayloadRef,
        task: TaskIdentity,
        assignment: SplitAssignmentIntent,
    ) -> Result<(), SendBindingError> {
        let Entry::Vacant(slot) = self.split_payloads.entry(reference) else {
            return Err(SendBindingError::WrongRequest);
        };
        slot.insert(FrozenSplitPayload {
            task,
            assignment,
            request: OnceLock::new(),
        });
        Ok(())
    }

    pub(crate) fn take_split_payload(
        &mut self,
        reference: PayloadRef,
    ) -> Option<FrozenSplitPayload> {
        self.split_payloads.remove(&reference)
    }

    fn resolve_split_payload(
        &self,
        envelope: OperationEnvelope,
        identity: TaskIdentity,
        domain: &TaskDomainIntent,
    ) -> Result<OperationIntent, SendBindingError> {
        let TaskDomainIntent::SplitAssignment {
            node,
            offer,
            payload,
            queued_bytes,
        } = domain
        else {
            unreachable!("original split domain");
        };
        let original = self
            .split_payloads
            .get(payload)
            .ok_or(SendBindingError::MissingRequest)?;
        if original.task != identity
            || original.assignment.node() != *node
            || original.assignment.offer() != *offer
            || original.assignment.payload().encoded_len() != *queued_bytes
        {
            return Err(SendBindingError::WrongRequest);
        }
        if original.request.get().is_none() {
            let request = UpdateTask::try_new(
                envelope.operation_id(),
                identity,
                TaskDomainUpdate::SplitAssignment(original.assignment.clone()),
            )
            .map_err(|_| SendBindingError::WrongRequest)?;
            let request = request.with_max_wait(envelope.max_wait());
            if request.envelope() != envelope {
                return Err(SendBindingError::WrongRequest);
            }
            assert!(original.request.set(Arc::new(request)).is_ok());
        }
        let request = original
            .request
            .get()
            .expect("original frozen split request");
        if request.envelope().operation_id() != envelope.operation_id() {
            return Err(SendBindingError::WrongRequest);
        }
        if request.envelope() == envelope {
            return Ok(OperationIntent::UpdateTask(request.clone()));
        }
        Ok(OperationIntent::UpdateTask(Arc::new(
            request.as_ref().clone().with_max_wait(envelope.max_wait()),
        )))
    }

    #[cfg(test)]
    pub(in crate::task_execution) fn is_empty(&self) -> bool {
        self.split_payloads.is_empty() && self.creation_header.is_none()
    }
    pub(in crate::task_execution) fn resolve(
        &self,
        passive: &ProtocolIntent,
    ) -> Result<OperationIntent, SendBindingError> {
        let original = match passive {
            ProtocolIntent::CancelTask(request) => OperationIntent::CancelTask(*request),
            ProtocolIntent::AbortNodeExecution(request) => {
                OperationIntent::AbortNodeExecution(*request)
            }
            ProtocolIntent::ReleaseNodeExecution(request) => {
                OperationIntent::ReleaseNodeExecution(*request)
            }
            ProtocolIntent::CreationHeader { .. } => OperationIntent::CreationHeader(
                self.creation_header
                    .as_ref()
                    .ok_or(SendBindingError::MissingRequest)?
                    .resolve(passive)?,
            ),
            ProtocolIntent::UpdateTask {
                envelope,
                identity,
                domain,
            } if matches!(domain.as_ref(), TaskDomainIntent::SplitAssignment { .. }) => {
                self.resolve_split_payload(*envelope, *identity, domain)?
            }
            ProtocolIntent::UpdateTask {
                envelope,
                identity,
                domain,
            } => {
                let value = match domain.as_ref() {
                    TaskDomainIntent::OpenExchangeEdges { edges } => {
                        TaskDomainUpdate::OpenExchangeEdges {
                            edges: edges.clone(),
                        }
                    }
                    TaskDomainIntent::CloseExchangeDestination { destinations } => {
                        TaskDomainUpdate::CloseExchangeDestination {
                            destinations: destinations.clone(),
                        }
                    }
                    _ => return Err(SendBindingError::MissingRequest),
                };
                let request = UpdateTask::try_new(envelope.operation_id(), *identity, value)
                    .map_err(|_| SendBindingError::WrongRequest)?;
                let request = request.with_max_wait(envelope.max_wait());
                if request.envelope() != *envelope {
                    return Err(SendBindingError::WrongRequest);
                }
                OperationIntent::UpdateTask(Arc::new(request))
            }

            _ => return Err(SendBindingError::MissingRequest),
        };
        Ok(original)
    }
}
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum SendBindingError {
    WrongBatch,
    MissingRequest,
    WrongRequest,
}

enum Original {
    Ready(OperationIntent),
    Creation(OperationEnvelope, Arc<CreationSource>),
}

pub(crate) struct PreparedSendBatch {
    pub(super) generation: AttemptActionId,
    pub(super) operations: Arc<[(TaskOperationId, OperationKind)]>,
    pub(super) deadline: MonotonicInstant,
    pub(super) control: bool,
    pub(super) header: Option<novarocks_execution_types::NodeExecutionRef>,
    pub(super) closing: Option<CleanupRequest>,
    originals: Vec<Original>,
}

impl PreparedSendBatch {
    pub(crate) fn resolve(
        generation: AttemptActionId,
        batch: &DispatchBatch,
        requests: &FrozenSendRequests,
        payloads: &SendPayloads,
    ) -> Result<Self, SendBindingError> {
        if batch.operations.is_empty() {
            return Err(SendBindingError::WrongBatch);
        }
        let mut seen = BTreeSet::new();
        let mut originals = Vec::with_capacity(batch.operations.len());
        let mut operations = Vec::with_capacity(batch.operations.len());
        for (index, passive) in batch.operations.iter().enumerate() {
            let operation = passive.operation_id();
            if !seen.insert(operation)
                || passive.lane() != batch.lane
                || passive.worker_process_id() != batch.backend
                || passive.requires_control_progress() != batch.control_progress
                || (index != 0 && matches!(passive, ProtocolIntent::CreationHeader { .. }))
            {
                return Err(SendBindingError::WrongBatch);
            }
            originals.push(match passive {
                ProtocolIntent::CreateTask {
                    identity,
                    creation,
                    envelope,
                } => Original::Creation(
                    *envelope,
                    payloads
                        .get(*identity, *creation)
                        .ok_or(SendBindingError::MissingRequest)?,
                ),
                _ => {
                    let intent = requests.resolve(passive)?;
                    if intent.kind() != passive.kind()
                        || intent.operation_id() != operation
                        || intent.worker_process_id() != batch.backend
                        || intent.requires_control_progress() != batch.control_progress
                    {
                        return Err(SendBindingError::WrongRequest);
                    }
                    Original::Ready(intent)
                }
            });

            operations.push((operation, passive.kind()));
        }
        let header = match batch.operations.first() {
            Some(ProtocolIntent::CreationHeader { node_execution, .. }) => Some(*node_execution),
            _ => None,
        };
        let closing = match batch.operations.as_ref() {
            [ProtocolIntent::AbortNodeExecution(r)] => Some(CleanupRequest::Abort(*r)),
            [ProtocolIntent::ReleaseNodeExecution(r)] => Some(CleanupRequest::Release(*r)),
            _ => None,
        };
        Ok(Self {
            generation,
            operations: operations.into(),
            deadline: batch.deadline,
            control: batch.control_progress,
            header,
            closing,
            originals,
        })
    }

    pub(super) fn cleanup(
        request: CleanupRequest,
        generation: AttemptActionId,
        deadline: MonotonicInstant,
    ) -> Self {
        let intent = match request {
            CleanupRequest::Release(r) => OperationIntent::ReleaseNodeExecution(r),
            CleanupRequest::Abort(r) => OperationIntent::AbortNodeExecution(r),
        };
        Self {
            generation,
            operations: Arc::new([(intent.operation_id(), intent.kind())]),
            deadline,
            control: true,
            header: None,
            closing: Some(request),
            originals: vec![Original::Ready(intent)],
        }
    }

    #[cfg(novarocks_dev_controls)]
    pub(super) fn create(&self) -> Option<(TaskIdentity, TaskOperationId)> {
        self.originals.iter().find_map(|original| match original {
            Original::Creation(envelope, source) => Some((source.task, envelope.operation_id())),
            _ => None,
        })
    }

    pub(super) fn materialize(
        self,
    ) -> Result<Vec<OperationIntent>, crate::task_execution::error::TaskExecutionError> {
        self.originals
            .into_iter()
            .map(|original| match original {
                Original::Ready(intent) => Ok(intent),
                Original::Creation(envelope, source) => source
                    .materialize(envelope)
                    .map(OperationIntent::CreateTask),
            })
            .collect()
    }
}
