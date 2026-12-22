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

use super::{SendKey, SendPayloads};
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
    effect::{EffectBody, OperationIntent as ProtocolIntent},
    start::PayloadRef,
};
use novarocks_execution_types::OperationEnvelope;
use std::{any::Any, collections::BTreeSet, num::NonZeroU64, sync::Arc};

use crate::task_execution::send::plan::FrozenSplitPayload;
pub(crate) use crate::task_execution::send::{FrozenSendRequests, SendBindingError};
#[cfg(test)]
use novarocks_attempt::effect::TaskDomainIntent;
#[cfg(test)]
use novarocks_execution_types::{
    SplitAssignmentIntent, TaskDomainUpdate, TaskIdentity, UpdateTask,
};
#[cfg(test)]
use std::collections::BTreeMap;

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
        self.requests
            .install_split_payload(reference, original.task, original.assignment.clone())
            .map_err(|_| SplitPayloadError::DuplicateReference)?;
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
            _request: self
                .requests
                .take_split_payload(reference)
                .expect("original split payload"),
        })))
    }
}

impl FrozenSendRequests {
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
