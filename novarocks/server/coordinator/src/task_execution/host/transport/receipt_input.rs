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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control_runtime::actor::{CoordinatorEffect, TestActor};
    use crate::task_execution::intent::AckPayload;
    use novarocks_control_runtime::{
        actor::{ActorConfig, ActorStep},
        actor_turn::ActorRuntime,
        transaction::RuntimeLedger,
    };
    use novarocks_control_runtime_core::{
        capacity::{ReservationResources, ResourceVector},
        identity::{ActorId, Generation, Tick},
        mailbox::{InputClass, InputEnvelope},
        scope::{WorkAdmission, WorkKind},
    };
    use novarocks_coordination_types::AttemptActionId;
    use novarocks_execution_types::OperationOutcome;
    use std::{
        num::NonZeroU64,
        sync::{Arc, Mutex},
    };

    type Record = (
        InputEnvelope,
        Option<InputId>,
        AttemptActionId,
        Option<OperationOutcome>,
    );
    struct Recorder(Arc<Mutex<Vec<Record>>>);
    impl TestActor for Recorder {
        fn handle(
            &mut self,
            _: Tick,
            envelope: InputEnvelope,
            value: CoordinatorInput,
            step: &mut ActorStep<'_, CoordinatorEffect>,
        ) {
            let CoordinatorInput::Attempt(value) = value else {
                panic!("expected a backend receipt")
            };
            let (generation, outcome) = match *value {
                AttemptInput::Executor(ExecutorFact::Operation(receipt)) => {
                    (receipt.generation, receipt.reply.worker_outcome())
                }
                AttemptInput::Executor(ExecutorFact::LateClosure { generation, .. }) => {
                    (generation, None)
                }
                _ => panic!("expected a backend receipt"),
            };
            let cut = step.input_source_cut().expect("original backend cut");
            self.0
                .lock()
                .unwrap()
                .push((envelope, cut.tail, generation, outcome));
        }
    }

    #[test]
    fn exact_backend_input_keeps_fill_order_and_original_ack_until_retirement() {
        observe_receipt_order(None);
    }
    #[tokio::test(start_paused = true)]
    async fn the_mailbox_fill_selects_close_evidence_before_the_timer_is_polled() {
        observe_receipt_order(Some(tokio::time::Instant::now()));
    }
    fn observe_receipt_order(cut: Option<tokio::time::Instant>) {
        let ledger = RuntimeLedger::new(ResourceVector::default());
        let epoch = Generation::new(1).unwrap();
        let scope = ledger.open_scope_next(None, epoch).unwrap();
        let (mut work, mut capacity) = scope
            .reserve_next(
                epoch,
                ReservationResources::for_work(ResourceVector::default()),
                WorkKind::Settlement,
                WorkAdmission::External,
            )
            .unwrap()
            .bind(WorkKind::Settlement)
            .unwrap();
        work.start().unwrap();
        let runtime = ActorRuntime::new();
        let actor = ActorId::new(1).unwrap();
        let source = ActorId::new(2).unwrap();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let registration = runtime
            .register_bound_with_source_cut(
                actor,
                scope.clone(),
                CoordinatorActor::Test(Box::new(Recorder(observed.clone()))),
                ActorConfig {
                    mailbox: [4; 4],
                    max_batches: 4,
                    max_effects_per_step: 1,
                    max_dependencies_per_effect: 0,
                    turn_budget: 8,
                    max_step_work: 1,
                },
                source,
            )
            .unwrap_or_else(|(error, _)| panic!("{error}"));
        let operation = novarocks_execution_types::testkit::task_operation_id();
        let kind = if cut.is_some() {
            OperationKind::ReleaseNodeExecution
        } else {
            OperationKind::CreateTask
        };
        let key = |n| SendKey {
            operation,
            generation: AttemptActionId::new(NonZeroU64::new(n).unwrap()),
        };
        let reserve = |key| {
            let position = runtime
                .reserve_admitted_input_for(&registration, source, InputClass::Lifecycle, &work)
                .unwrap()
                .into_standing_input()
                .unwrap();
            BackendReceiptInput::new(key, kind, position)
        };
        let mut old = reserve(key(1));
        let mut latest = reserve(key(2));
        let positive = OperationAcknowledgement::worker_receipt(
            operation,
            kind,
            OperationOutcome::Accepted,
            AckPayload::None,
        );
        let unknown = OperationAcknowledgement::transport_unknown(operation, kind);
        let (refused, returned) = latest
            .record(key(1), unknown.clone(), false, None)
            .unwrap_err();
        assert!(matches!(refused, BackendReceiptError::WrongSend));
        let first = if cut.is_some() {
            positive.clone()
        } else {
            returned
        };
        old.record(key(1), first.clone(), false, None).unwrap();
        latest
            .record(key(2), positive.clone(), false, None)
            .unwrap();
        let latest_input = latest
            .submit(cut.map(|t| t + std::time::Duration::from_secs(1)))
            .unwrap();
        let old_input = old.submit(cut).unwrap();
        assert_eq!(latest.submit(None).unwrap(), latest_input);
        assert_ne!(latest_input, old_input);
        work.body_exited().unwrap();
        work.captures_exited().unwrap();
        assert!(latest.retire_ready_after_exit().unwrap().is_pending());
        assert!(runtime.poll_one(Tick(1)).unwrap());
        {
            let seen = observed.lock().unwrap();
            assert_eq!(seen.len(), 2);
            let expected = [
                (
                    latest_input,
                    key(2).generation,
                    Some(OperationOutcome::Accepted),
                ),
                (old_input, key(1).generation, None),
            ];
            for ((envelope, cut, generation, verdict), (input, exact_generation, exact_verdict)) in
                seen.iter().zip(expected)
            {
                assert_eq!(envelope.source, source);
                assert_eq!(envelope.class, InputClass::Lifecycle);
                assert_eq!((envelope.input, *cut), (input, Some(old_input)));
                assert_eq!((*generation, *verdict), (exact_generation, exact_verdict));
            }
        }
        for (mut receipt, expected) in [(latest, positive), (old, first)] {
            let Poll::Ready(Some(retired)) = receipt.retire_ready_after_exit().unwrap() else {
                panic!("the same committed original acknowledgement");
            };
            assert_eq!(retired.original, expected);
            assert!(retired.unpublished.is_none());
        }
        capacity.finish().unwrap();
        scope.close_external().unwrap();
        ledger.reap_scope_ready(scope.id(), 8).unwrap();
        while let Some(turn) = runtime.claim_host_actor() {
            turn.release(false).unwrap();
        }
        runtime.remove_actor(actor).unwrap();
        ledger.remove_scope(scope.id()).unwrap();
        assert!(runtime.is_empty() && ledger.is_empty());
    }
}
