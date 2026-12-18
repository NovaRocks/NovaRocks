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

use super::{AttemptCreationHeaderMaterial, SendKey, SendPayloads};
use crate::{
    control_runtime::transport_withdrawal::AttemptEffectEnvelope,
    task_execution::{
        host::pumps::{
            split::SplitPayloadRegistration,
            split_source::{SplitPayloadError, SplitPayloadStore},
        },
        intent::OperationIntent,
    },
};
use novarocks_attempt::{
    effect::{EffectBody, OperationIntent as ProtocolIntent, TaskDomainIntent},
    start::PayloadRef,
};
use novarocks_execution_types::{
    OperationEnvelope, SplitAssignmentIntent, TaskDomainUpdate, TaskIdentity, UpdateTask,
};
use std::{
    any::Any,
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

/// Holds each frozen rich request once for its logical operation. Physical
/// replays borrow the same backing by cloning the original intent handle.
#[derive(Default)]
pub(crate) struct FrozenSendRequests {
    split_payloads: BTreeMap<PayloadRef, FrozenSplitPayload>,
    creation_header: Option<Arc<AttemptCreationHeaderMaterial>>,
}

struct FrozenSplitPayload {
    task: TaskIdentity,
    assignment: SplitAssignmentIntent,
    request: OnceLock<Arc<UpdateTask>>,
}

pub(super) struct BackendSplitPayloadStore<'a> {
    pub(super) requests: &'a mut FrozenSendRequests,
    pub(super) next: &'a mut NonZeroU64,
}

struct DetachedSplitPayload {
    _request: FrozenSplitPayload,
}

impl SplitPayloadStore for BackendSplitPayloadStore<'_> {
    fn install(
        &mut self,
        original: &SplitPayloadRegistration,
    ) -> Result<Option<PayloadRef>, SplitPayloadError> {
        let reference = PayloadRef(*self.next);
        let next = self
            .next
            .checked_add(1)
            .ok_or(SplitPayloadError::ReferenceExhausted)?;
        if !self.requests.payload_ref_is_unused(reference) {
            return Err(SplitPayloadError::DuplicateReference);
        }
        self.requests.install_split_payload(reference, original);
        *self.next = next;
        Ok(Some(reference))
    }

    fn detach(
        &mut self,
        reference: PayloadRef,
    ) -> Result<Option<Box<dyn Any + Send>>, SplitPayloadError> {
        let unaliased = self
            .requests
            .split_payload_unaliased(reference)
            .ok_or(SplitPayloadError::MissingReference)?;
        if !unaliased {
            return Ok(None);
        }
        Ok(Some(Box::new(DetachedSplitPayload {
            _request: self.requests.take_split_payload(reference),
        })))
    }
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

    fn payload_ref_is_unused(&self, reference: PayloadRef) -> bool {
        !self.split_payloads.contains_key(&reference)
    }
    fn install_split_payload(
        &mut self,
        reference: PayloadRef,
        original: &SplitPayloadRegistration,
    ) {
        assert!(self.payload_ref_is_unused(reference));
        self.split_payloads.insert(
            reference,
            FrozenSplitPayload {
                task: original.task,
                assignment: original.assignment.clone(),
                request: OnceLock::new(),
            },
        );
    }

    fn split_payload_unaliased(&self, reference: PayloadRef) -> Option<bool> {
        let payload = self.split_payloads.get(&reference)?;
        // Only this host can clone the canonical request once the executor
        // has returned its final alias. Existing send owners keep it live.
        Some(
            payload
                .request
                .get()
                .is_none_or(|request| Arc::strong_count(request) == 1),
        )
    }

    fn take_split_payload(&mut self, reference: PayloadRef) -> FrozenSplitPayload {
        assert_eq!(self.split_payload_unaliased(reference), Some(true));
        self.split_payloads
            .remove(&reference)
            .expect("original split payload")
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
                vec![TaskDomainUpdate::SplitAssignment(
                    original.assignment.clone(),
                )],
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

    pub(super) fn is_empty(&self) -> bool {
        self.split_payloads.is_empty() && self.creation_header.is_none()
    }
    fn resolve(&self, passive: &ProtocolIntent) -> Result<OperationIntent, SendBindingError> {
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
                domains,
            } if matches!(domains.as_ref(), [TaskDomainIntent::SplitAssignment { .. }]) => {
                self.resolve_split_payload(*envelope, *identity, &domains[0])?
            }
            ProtocolIntent::UpdateTask {
                envelope,
                identity,
                domains,
            } if domains.iter().all(|domain| {
                matches!(
                    domain,
                    TaskDomainIntent::OpenExchangeEdges { .. }
                        | TaskDomainIntent::CloseExchangeDestination { .. }
                )
            }) =>
            {
                // Exchange updates have no external payload to recover. The
                // frozen Core values are the complete immutable request.
                let domains = domains
                    .iter()
                    .map(|domain| match domain {
                        TaskDomainIntent::OpenExchangeEdges { version, edges } => {
                            TaskDomainUpdate::OpenExchangeEdges {
                                version: *version,
                                edges: edges.clone(),
                            }
                        }
                        TaskDomainIntent::CloseExchangeDestination {
                            version,
                            edge,
                            destination,
                        } => TaskDomainUpdate::CloseExchangeDestination {
                            version: *version,
                            edge: *edge,
                            destination: *destination,
                        },
                        _ => unreachable!("original inline exchange domains"),
                    })
                    .collect();
                let request = UpdateTask::try_new(envelope.operation_id(), *identity, domains)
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
    Creation(OperationEnvelope, Arc<super::payloads::CreationSource>),
}
pub(crate) struct PreparedSendBatch {
    pub(super) effect: Arc<AttemptEffectEnvelope>,
    pub(super) keys: Arc<[SendKey]>,
    originals: Vec<Original>,
}
impl PreparedSendBatch {
    pub(super) fn resolve(
        effect: Arc<AttemptEffectEnvelope>,
        requests: &FrozenSendRequests,
        payloads: &SendPayloads,
    ) -> Result<Self, SendBindingError> {
        let EffectBody::SendBatch { batch } = &effect.protocol.body else {
            return Err(SendBindingError::WrongBatch);
        };
        if batch.operations.is_empty() {
            return Err(SendBindingError::WrongBatch);
        }
        let mut seen = BTreeSet::new();
        let mut originals = Vec::with_capacity(batch.operations.len());
        let mut keys = Vec::with_capacity(batch.operations.len());
        for (index, passive) in batch.operations.iter().enumerate() {
            let operation = passive.operation_id();
            if !seen.insert(operation)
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
            keys.push(SendKey {
                operation,
                generation: effect.protocol.id,
            });
        }
        Ok(Self {
            effect,
            keys: keys.into(),
            originals,
        })
    }
    pub(super) fn materialize(
        self,
    ) -> Result<Vec<OperationIntent>, crate::task_execution::error::TaskExecutionError> {
        self.originals
            .into_iter()
            .zip(self.keys.iter().copied())
            .map(|(original, _key)| match original {
                Original::Ready(intent) => Ok(intent),
                Original::Creation(envelope, source) => source
                    .materialize(
                        envelope,
                        #[cfg(test)]
                        _key,
                    )
                    .map(OperationIntent::CreateTask),
            })
            .collect()
    }
}
#[cfg(test)]
mod tests;
