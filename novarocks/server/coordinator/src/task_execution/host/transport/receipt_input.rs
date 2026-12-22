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

//! Own the original paid Backend input and its one physical send's receipt.
use super::SendKey;
use crate::{
    control_runtime::actor::{CoordinatorActor, CoordinatorInput},
    task_execution::intent::{OperationAcknowledgement, attempt_receipt::AttemptReceiptError},
};
use novarocks_attempt::{
    failure::HostFailureRef,
    input::{AttemptInput, ExecutorFact},
};
use novarocks_control_runtime::actor_turn::{
    ActorRegistration, ActorTurnError, StandingInputObligation,
};
use novarocks_control_runtime_core::identity::InputId;
use novarocks_execution_types::OperationKind;
use std::task::Poll;

#[derive(Debug)]
pub(crate) enum BackendReceiptError {
    WrongSend,
    AlreadyRecorded,
    #[allow(
        dead_code,
        reason = "Receipt projection retains the typed reason with the original rejected reply."
    )]
    Projection(AttemptReceiptError),
}

enum Receipt {
    Prepared {
        original: OperationAcknowledgement,
        value: CoordinatorInput,
    },
    Submitted {
        original: OperationAcknowledgement,
        input: InputId,
    },
}
impl Receipt {
    fn into_retired(self) -> RetiredBackendReceipt {
        match self {
            Self::Prepared { original, value } => RetiredBackendReceipt {
                original,
                unpublished: Some(value),
            },
            Self::Submitted { original, .. } => RetiredBackendReceipt {
                original,
                unpublished: None,
            },
        }
    }
}

/// Carry the same raw acknowledgement and any rejected passive backing to
/// their actual final owner. Closing the mailbox position drops neither here.
#[must_use]
#[allow(
    dead_code,
    reason = "The original ACK and refused projection retain their aliases through physical disposal."
)]
pub(crate) struct RetiredBackendReceipt {
    pub(crate) original: OperationAcknowledgement,
    pub(crate) unpublished: Option<CoordinatorInput>,
}

/// The original Source must keep this row through actual producer exit and
/// input retirement. One row can submit at most one original receipt.
#[must_use]
pub(crate) struct BackendReceiptInput {
    key: SendKey,
    kind: OperationKind,
    position: StandingInputObligation<CoordinatorActor>,
    receipt: Option<Receipt>,
}
impl BackendReceiptInput {
    pub(super) fn matches_receiver(&self, registration: &ActorRegistration) -> bool {
        self.position
            .author()
            .is_ok_and(|author| registration.matches_input_author(&author))
    }

    pub(super) fn key(&self) -> SendKey {
        self.key
    }
    pub(super) fn kind(&self) -> OperationKind {
        self.kind
    }
    pub(in crate::task_execution::host) fn new(
        key: SendKey,
        kind: OperationKind,
        position: StandingInputObligation<CoordinatorActor>,
    ) -> Self {
        Self {
            key,
            kind,
            position,
            receipt: None,
        }
    }

    /// Freeze the passive fact on the executor before filling the mailbox.
    /// Refusal returns the same raw acknowledgement without changing the row.
    pub(crate) fn record(
        &mut self,
        key: SendKey,
        original: OperationAcknowledgement,
        reply_contract_violation: bool,
        workload: Option<HostFailureRef>,
    ) -> Result<(), (BackendReceiptError, OperationAcknowledgement)> {
        if key != self.key
            || original.operation_id() != self.key.operation
            || original.kind() != self.kind
        {
            return Err((BackendReceiptError::WrongSend, original));
        }
        if self.receipt.is_some() {
            return Err((BackendReceiptError::AlreadyRecorded, original));
        }
        let observation = match original.attempt_observation(
            self.key.operation,
            self.key.generation,
            reply_contract_violation,
            workload,
        ) {
            Ok(observation) => observation,
            Err(error) => return Err((BackendReceiptError::Projection(error), original)),
        };
        self.receipt = Some(Receipt::Prepared {
            original,
            value: CoordinatorInput::Attempt(Box::new(AttemptInput::Executor(
                ExecutorFact::Operation(observation),
            ))),
        });
        Ok(())
    }

    pub(super) fn prepared_ack(&self) -> Option<&OperationAcknowledgement> {
        match &self.receipt {
            Some(Receipt::Prepared { original, .. }) => Some(original),
            _ => None,
        }
    }

    pub(super) fn original_ack(&self) -> &OperationAcknowledgement {
        match self.receipt.as_ref().expect("recorded receipt") {
            Receipt::Prepared { original, .. } | Receipt::Submitted { original, .. } => original,
        }
    }

    /// The actual fill decides Backend FIFO order. On runtime refusal retain
    /// both originals, including the already materialized passive input.
    pub(crate) fn submit(
        &mut self,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<InputId, ActorTurnError> {
        let Some(receipt) = self.receipt.take() else {
            return Err(ActorTurnError::InputNotReserved);
        };
        match receipt {
            Receipt::Prepared { original, value } => {
                let delivery = if let Some(end) = deadline {
                    let late = CoordinatorInput::Attempt(Box::new(AttemptInput::Executor(
                        ExecutorFact::LateClosure {
                            generation: self.key.generation,
                            operation_id: self.key.operation,
                        },
                    )));
                    if tokio::time::Instant::now() >= end {
                        self.position.fill(late)
                    } else {
                        self.position.fill_before(end.into_std(), value, late)
                    }
                } else {
                    self.position.fill(value)
                };
                match delivery {
                    Ok(input) => {
                        self.receipt = Some(Receipt::Submitted { original, input });
                        Ok(input)
                    }
                    Err((error, value)) => {
                        self.receipt = Some(Receipt::Prepared { original, value });
                        Err(error)
                    }
                }
            }
            Receipt::Submitted { input, .. } => {
                self.receipt = Some(receipt);
                Ok(input)
            }
        }
    }

    /// The caller already owns proof of producer and capture exit. The
    /// original standing position independently requires input retirement.
    /// The raw ACK can outlive this mailbox role in the original error owner.
    pub(in crate::task_execution::host) fn retire_ready_after_exit(
        &mut self,
    ) -> Result<Poll<Option<RetiredBackendReceipt>>, ActorTurnError> {
        if !retire_passive_report_position(&self.position)? {
            return Ok(Poll::Pending);
        }
        self.position.close_after_exit()?;
        Ok(Poll::Ready(self.receipt.take().map(Receipt::into_retired)))
    }
}

/// Called by the original report custodian after the actual sender Join.
pub(super) fn retire_passive_report_position(
    position: &StandingInputObligation<CoordinatorActor>,
) -> Result<bool, ActorTurnError> {
    if position.retire_ready_after_exit()? {
        return Ok(true);
    }
    match position.take_failed_role_payload() {
        Ok(Some(original)) => {
            original.dispose()?;
            position.retire_ready_after_exit()
        }
        Ok(None) | Err(ActorTurnError::ActorNotRetired | ActorTurnError::InputAuthorMismatch) => {
            Ok(false)
        }
        Err(error) => Err(error),
    }
}
