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

use super::{
    BackendReceiptInput, SendKey,
    payloads::FailureRecords,
    prepare::PreparationFailure,
    receipt_input::{BackendReceiptError, RetiredBackendReceipt, retire_passive_report_position},
    source_ports::BodyOutcome,
};
use crate::task_execution::host::port::abort::AbortReceiptSlot;
use crate::{
    control_runtime::actor::{CoordinatorActor, CoordinatorInput},
    task_execution::{
        error::TaskExecutionError,
        intent::{AckPayload, OperationAcknowledgement},
        operation::OperationDispatchResult,
    },
};
use novarocks_attempt::{
    failure::HostFailureRef,
    input::{AttemptInput, ExecutorFact},
};
use novarocks_control_runtime::actor_turn::{
    ActorRegistration, ActorTurnError, StandingInputObligation,
};
use novarocks_control_runtime_core::identity::InputId;
use novarocks_coordination_types::{AttemptActionId, MonotonicInstant};
use novarocks_execution_types::{NodeExecutionRef, TaskOperationId};
#[cfg(test)]
use novarocks_workload_control::WorkError;
use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
    task::Poll,
};

pub(crate) struct BackendProgressInput {
    pub(crate) position: StandingInputObligation<CoordinatorActor>,
    pub(crate) delivery: Option<Result<InputId, (ActorTurnError, CoordinatorInput)>>,
}
impl BackendProgressInput {
    pub(crate) fn new(position: StandingInputObligation<CoordinatorActor>) -> Self {
        Self {
            position,
            delivery: None,
        }
    }
    fn fill(&mut self, fact: ExecutorFact) {
        assert!(
            self.delivery.is_none(),
            "one original transport progress fact"
        );
        self.delivery = Some(self.position.fill(CoordinatorInput::Attempt(Box::new(
            AttemptInput::Executor(fact),
        ))));
    }

    fn retire_after_exit(&mut self) -> Result<Poll<Option<SendReportReturn>>, ActorTurnError> {
        if !retire_passive_report_position(&self.position)? {
            return Ok(Poll::Pending);
        }
        self.position.close_after_exit()?;
        Ok(Poll::Ready(match self.delivery.take() {
            Some(Err((error, value))) => Some(SendReportReturn::ProgressRefused { error, value }),
            _ => None,
        }))
    }
}

pub(crate) struct SendMemberReport {
    lifecycle: Option<super::super::failure_lifecycle::LifecycleReport>,
    receipt: Option<BackendReceiptInput>,
    abort_receipt: Option<Arc<AbortReceiptSlot>>,
    failures: FailureRecords,
    pub(crate) receipt_delivery: Option<Result<InputId, ActorTurnError>>,
    pub(crate) refused_receipt: Option<(BackendReceiptError, OperationAcknowledgement)>,
}
impl SendMemberReport {
    pub(crate) fn new(receipt: BackendReceiptInput, failures: FailureRecords) -> Self {
        Self {
            lifecycle: None,
            receipt: Some(receipt),
            abort_receipt: None,
            failures,
            receipt_delivery: None,
            refused_receipt: None,
        }
    }

    pub(super) fn retain_abort_receipt(&mut self, node_execution: NodeExecutionRef) {
        let key = self
            .receipt
            .as_ref()
            .expect("original Abort report position")
            .key();
        assert!(
            self.abort_receipt
                .replace(Arc::new(AbortReceiptSlot::new(key, node_execution)))
                .is_none()
        );
    }

    fn record(&mut self, key: SendKey, ack: OperationAcknowledgement, violation: bool) {
        assert!(self.receipt_delivery.is_none() && self.refused_receipt.is_none());
        let workload = if ack.dispatch_result() == OperationDispatchResult::NonWorkerRejected
            && ack.local_failure().is_none()
        {
            ack.governance_failure().map(|cause| {
                let reference = HostFailureRef(
                    NonZeroU64::new(key.generation.get()).expect("original send action"),
                );
                (reference, TaskExecutionError::Workload(cause.clone()))
            })
        } else {
            None
        };
        let receipt = self
            .receipt
            .as_mut()
            .expect("live original receipt position");
        match receipt.record(
            key,
            ack,
            violation,
            workload.as_ref().map(|(reference, _)| *reference),
        ) {
            Ok(()) => {
                if let Some(original) = &self.abort_receipt {
                    original
                        .record(
                            receipt
                                .prepared_ack()
                                .expect("original prepared Abort receipt"),
                        )
                        .expect("same original physical Abort acknowledgement");
                }
                // Core can select this exact failure immediately after fill.
                // The canonical ACK itself stays in the original report.
                if let Some((reference, cause)) = workload {
                    // One original local refusal applies to the entire physical batch.
                    self.failures
                        .lock()
                        .unwrap()
                        .entry(reference)
                        .or_insert(cause);
                }
                let delivery =
                    receipt.submit(self.lifecycle.as_ref().and_then(|report| report.deadline()));
                if let Some(report) = self.lifecycle.take() {
                    report.complete(receipt.original_ack(), delivery.is_ok());
                }
                self.receipt_delivery = Some(delivery);
            }
            Err(refusal) => {
                if let Some(report) = self.lifecycle.take() {
                    report.complete(&refusal.1, false);
                }
                self.refused_receipt = Some(refusal);
            }
        }
    }
}

pub(crate) struct SendReportRows {
    pub(crate) started: BackendProgressInput,
    pub(crate) members: Box<[SendMemberReport]>,
}
pub(super) fn close_unlaunched(reports: Arc<ActorSendReports>) {
    let mut retirement = SendReportRetirement::after_join(reports)
        .unwrap_or_else(|reports| std::panic::resume_unwind(Box::new(reports)));
    for _ in 0..=2 * retirement.positions() {
        match retirement
            .advance()
            .expect("unlaunched original report positions")
        {
            SendReportRetirementStep::Advanced(None) | SendReportRetirementStep::Pending => {}
            SendReportRetirementStep::Retired => return,
            SendReportRetirementStep::Advanced(Some(report)) => {
                std::panic::resume_unwind(Box::new(report))
            }
        }
    }
    std::panic::resume_unwind(Box::new(retirement));
}

/// The actual sender has exclusive access to the original prepaid positions
/// while reporting. The Source retains this same record through real Join
/// and consumes its raw or rejected payloads after their actual input exit.
pub(crate) struct ActorSendReports {
    effect: AttemptActionId,
    index: Box<[(TaskOperationId, usize)]>,
    rows: Mutex<Option<SendReportRows>>,
}

/// A non-actor send has one original reply cell.
pub(super) struct SingleSendReply {
    pub(super) key: SendKey,
    pub(super) kind: novarocks_execution_types::OperationKind,
    pub(super) reports: crate::task_execution::host::failure_lifecycle::CloseReports,
    pub(super) value: Mutex<Option<(OperationAcknowledgement, bool)>>,
    pub(super) outcome: Mutex<Option<super::source_ports::BodyOutcome>>,
}

#[derive(Clone)]
pub(super) enum SendReports {
    Actor(Arc<ActorSendReports>),
    Single(Arc<SingleSendReply>),
}

impl SendReports {
    pub(super) fn actor(&self) -> Option<&Arc<ActorSendReports>> {
        match self {
            Self::Actor(reports) => Some(reports),
            Self::Single(_) => None,
        }
    }

    pub(super) fn record_ack(&self, key: SendKey, ack: OperationAcknowledgement, violation: bool) {
        match self {
            Self::Actor(reports) => reports.record_ack(key, ack, violation),
            Self::Single(reply) => {
                assert_eq!(key, reply.key);
                assert_eq!(ack.operation_id(), key.operation);
                assert_eq!(ack.kind(), reply.kind);
                let mut original = reply.value.lock().unwrap();
                let eligible = !violation && reply.reports.submit(&ack);
                assert!(original.replace((ack, eligible)).is_none());
            }
        }
    }

    pub(super) fn preparation_failed(
        &self,
        operations: &[novarocks_attempt::effect::OperationIntent],
        keys: &[SendKey],
        failure: PreparationFailure,
    ) -> BodyOutcome {
        assert_eq!(operations.len(), keys.len());
        // Preserve local dispatch refusals on the original operation.
        let stopped = match &failure {
            PreparationFailure::WorkloadAdmission(original)
                if super::send_key::is_local_rpc_refusal(original) =>
            {
                Some(original)
            }
            _ => None,
        };
        let channel_dispatch = match (self, &failure) {
            (Self::Actor(_), PreparationFailure::Channel(error)) => {
                tracing::warn!(%error, "task operation channel acquisition failed before submission");
                let Some(rejection) = error.apply_rejection() else {
                    // No transport submission occurred. Report this generation's
                    // unused batch on its original start position. The Core
                    // retains prior unknown sends and all original identities.
                    let actor = self.actor().unwrap();
                    actor.report_unused();
                    let mut loan = actor.loan();
                    loan.rows
                        .as_mut()
                        .unwrap()
                        .started
                        .fill(ExecutorFact::Withdrawn {
                            effect: actor.effect,
                            outcome: novarocks_attempt::input::WithdrawalOutcome::DefinitelyUnsent,
                        });
                    return BodyOutcome::ReceiptsRecorded;
                };
                Some(rejection)
            }
            _ => None,
        };
        for (intent, &key) in operations.iter().zip(keys) {
            let acknowledgement = match stopped {
                Some(original) => OperationAcknowledgement::local_governance_refusal(
                    intent.operation_id(),
                    intent.kind(),
                    original.clone(),
                ),
                None => OperationAcknowledgement::from_dispatch_result(
                    intent.operation_id(),
                    intent.kind(),
                    channel_dispatch.unwrap_or(OperationDispatchResult::NonWorkerRejected),
                    AckPayload::None,
                ),
            };
            self.record_ack(key, acknowledgement, false);
        }
        // Typed refusal and actor channel paths recorded every exact original receipt.
        // All other failures retain their original raw custody. Source still
        // waits for actual Join/result/header retirement for every generation.
        if channel_dispatch.is_some() || stopped.is_some() {
            BodyOutcome::ReceiptsRecorded
        } else {
            BodyOutcome::RawFailure(Box::new(failure))
        }
    }

    pub(super) fn send_started(&self, at: MonotonicInstant) {
        if let Some(actor) = self.actor() {
            actor.send_started(at);
        }
    }
}

struct RowLoan<'a> {
    owner: &'a Mutex<Option<SendReportRows>>,
    rows: Option<SendReportRows>,
}
impl Drop for RowLoan<'_> {
    fn drop(&mut self) {
        *self.owner.lock().unwrap_or_else(|e| e.into_inner()) = self.rows.take();
    }
}

impl ActorSendReports {
    pub(super) fn matches_receiver(&self, registration: &ActorRegistration) -> bool {
        let matches = |input: &BackendProgressInput| {
            input
                .position
                .author()
                .is_ok_and(|author| registration.matches_input_author(&author))
        };
        self.rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .is_some_and(|rows| {
                matches(&rows.started)
                    && rows.members.iter().all(|row| {
                        row.receipt
                            .as_ref()
                            .is_some_and(|input| input.matches_receiver(registration))
                    })
            })
    }

    pub(crate) fn new(effect: AttemptActionId, rows: SendReportRows) -> Self {
        let mut index = rows
            .members
            .iter()
            .enumerate()
            .map(|(index, row)| (row.receipt.as_ref().unwrap().key().operation, index))
            .collect::<Vec<_>>();
        index.sort_unstable_by_key(|&(operation, _)| operation);
        assert!(index.windows(2).all(|pair| pair[0].0 != pair[1].0));
        Self {
            effect,
            index: index.into_boxed_slice(),
            rows: Mutex::new(Some(rows)),
        }
    }

    pub(crate) fn matches(
        &self,
        effect: AttemptActionId,
        keys: &[SendKey],
        operations: &[novarocks_attempt::effect::OperationIntent],
    ) -> bool {
        self.effect == effect
            && self
                .rows
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .is_some_and(|rows| {
                    rows.members.len() == keys.len()
                        && rows.members.len() == operations.len()
                        && rows.members.iter().zip(keys).zip(operations).all(
                            |((row, key), operation)| {
                                let receipt = row.receipt.as_ref().expect("live original receipt");
                                receipt.key() == *key && receipt.kind() == operation.kind()
                            },
                        )
                })
    }

    fn into_rows(self) -> SendReportRows {
        self.rows
            .into_inner()
            .unwrap_or_else(|e| e.into_inner())
            .expect("original sender has exited")
    }

    pub(super) fn abort_receipts(&self) -> Vec<(SendKey, std::sync::Weak<AbortReceiptSlot>)> {
        self.rows
            .lock()
            .unwrap()
            .as_ref()
            .expect("unlaunched original send reports")
            .members
            .iter()
            .filter_map(|member| {
                let original = member.abort_receipt.as_ref()?;
                Some((
                    member.receipt.as_ref().unwrap().key(),
                    Arc::downgrade(original),
                ))
            })
            .collect()
    }

    pub(super) fn bind_lifecycle(
        &self,
        lifecycle: &mut super::super::failure_lifecycle::FailureLifecycle,
        batch: &novarocks_attempt::effect::DispatchBatch,
        clock: &dyn novarocks_coordination_types::MonotonicClock,
    ) {
        let mut loan = self.loan();
        let rows = loan.rows.as_mut().unwrap();
        for (member, operation) in rows.members.iter_mut().zip(&batch.operations) {
            member.lifecycle = lifecycle.bind(operation, batch.deadline, clock, self.effect.get());
        }
    }

    pub(super) fn report_unused(&self) {
        let mut loan = self.loan();
        for member in &mut loan.rows.as_mut().unwrap().members {
            if let Some(report) = member.lifecycle.take() {
                report.unused();
            }
        }
    }

    fn loan(&self) -> RowLoan<'_> {
        let rows = self
            .rows
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .expect("one reporting body for this send");
        RowLoan {
            owner: &self.rows,
            rows: Some(rows),
        }
    }

    fn member(&self, operation: TaskOperationId) -> Option<usize> {
        let index = self
            .index
            .binary_search_by_key(&operation, |&(id, _)| id)
            .ok()?;
        Some(self.index[index].1)
    }

    pub(super) fn record_ack(&self, key: SendKey, ack: OperationAcknowledgement, violation: bool) {
        let Some(index) = self.member(key.operation) else {
            std::panic::resume_unwind(Box::new(ack));
        };
        let mut loan = self.loan();
        loan.rows.as_mut().unwrap().members[index].record(key, ack, violation);
    }

    pub(super) fn send_started(&self, at: MonotonicInstant) {
        let mut loan = self.loan();
        loan.rows
            .as_mut()
            .unwrap()
            .started
            .fill(ExecutorFact::SendStarted {
                effect: self.effect,
                started_at: at,
            });
    }
}

/// Original values for the Source's domain or failure consumer. The
/// canonical Backend reply remains live through that consumer's actual exit.
#[must_use = "transfer the original report to its final consumer"]
#[allow(
    dead_code,
    reason = "Returned reports retain their exact keys, original acknowledgements and rejected payloads through disposal."
)]
pub(crate) enum SendReportReturn {
    Receipt {
        key: SendKey,
        delivery_error: Option<ActorTurnError>,
        receipt: RetiredBackendReceipt,
        abort_receipt: Option<Arc<AbortReceiptSlot>>,
    },
    ReceiptRefused {
        key: SendKey,
        error: BackendReceiptError,
        receipt: OperationAcknowledgement,
    },
    ProgressRefused {
        error: ActorTurnError,
        value: CoordinatorInput,
    },
}

impl SendReportReturn {
    pub(super) fn is_disposable(&self) -> bool {
        match self {
            Self::Receipt { delivery_error, .. } => matches!(
                delivery_error,
                None | Some(ActorTurnError::ActorFailed | ActorTurnError::Closed)
            ),
            Self::ProgressRefused { error, .. } => {
                matches!(error, ActorTurnError::ActorFailed | ActorTurnError::Closed)
            }
            Self::ReceiptRefused { .. } => false,
        }
    }
}

pub(crate) enum SendReportRetirementStep {
    Advanced(Option<SendReportReturn>),
    Pending,
    Retired,
}

/// Bounded walk of the same original send's paid positions. Core commits
/// and effect completions wake the host when a position can be revisited.
pub(crate) struct SendReportRetirement {
    started: Option<BackendProgressInput>,
    members: Box<[SendMemberReport]>,
    next: usize,
    remaining: usize,
}

impl SendReportRetirement {
    pub(crate) fn after_join(
        reports: Arc<ActorSendReports>,
    ) -> Result<Self, Arc<ActorSendReports>> {
        let SendReportRows { started, members } = Arc::try_unwrap(reports)?.into_rows();
        let remaining = members.len() + 1;
        Ok(Self {
            started: Some(started),
            members,
            next: 0,
            remaining,
        })
    }

    pub(crate) fn positions(&self) -> usize {
        self.members.len() + 1
    }

    /// Visit one member or the batch-start role. A visit advances at most
    /// one actual position and returns at most one original value.
    pub(crate) fn advance(&mut self) -> Result<SendReportRetirementStep, ActorTurnError> {
        use SendReportRetirementStep::{Advanced, Pending, Retired};
        if self.remaining == 0 {
            return Ok(Retired);
        }
        let index = self.next;
        self.next = (index + 1) % self.positions();
        if index == 0 {
            let Some(started) = &mut self.started else {
                return Ok(Pending);
            };
            return match started.retire_after_exit()? {
                Poll::Pending => Ok(Pending),
                Poll::Ready(returned) => {
                    self.started = None;
                    self.remaining -= 1;
                    Ok(Advanced(returned))
                }
            };
        }
        let member = &mut self.members[index - 1];
        let Some(receipt) = &mut member.receipt else {
            return Ok(Pending);
        };
        let key = receipt.key();
        let Poll::Ready(returned) = receipt.retire_ready_after_exit()? else {
            return Ok(Pending);
        };
        member.receipt = None;
        self.remaining -= 1;
        let delivery_error = member.receipt_delivery.take().and_then(Result::err);
        let returned = match member.refused_receipt.take() {
            Some((error, receipt)) => Some(SendReportReturn::ReceiptRefused {
                key,
                error,
                receipt,
            }),
            None => returned.map(|receipt| SendReportReturn::Receipt {
                key,
                delivery_error,
                receipt,
                abort_receipt: member.abort_receipt.take(),
            }),
        };
        Ok(Advanced(returned))
    }
}

#[cfg(test)]
mod tests;
