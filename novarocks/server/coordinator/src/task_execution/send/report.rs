// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Physical progress and exact, ordered operation results. The writer keeps
//! the remaining operation identities even when the send future unwinds.

use super::{PreparedSendBatch, gate::SendGate};
use crate::task_execution::{
    closing::{CleanupRequest, CloseRecord, Delivery, Disposition, disposition},
    error::TaskExecutionError,
    intent::{OperationAcknowledgement, attempt_receipt::failure_site},
};
use novarocks_attempt::{
    failure::{HostFailureKind, HostFailureRef, HostProjectedFailure},
    input::{
        ExecutorFact, LocalDispatchResult, OperationObservation, OperationReply,
        OperationReplyResult, WithdrawalOutcome,
    },
};
use novarocks_coordination_types::{AttemptActionId, ExecutionFailureInput, MonotonicInstant};
use novarocks_execution_types::{OperationKind, TaskOperationId};
use novarocks_workload_control::WorkError;
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct SendKey {
    pub(crate) operation: TaskOperationId,
    pub(crate) generation: AttemptActionId,
}

#[derive(Debug)]
pub(crate) struct SendReport {
    pub(crate) generation: AttemptActionId,
    pub(crate) at: Option<MonotonicInstant>,
    pub(crate) outcome: SendOutcome,
    delivery: Option<Delivery>,
}

#[derive(Debug)]
pub(crate) enum SendOutcome {
    Started,
    Submitted,
    Withdrawn {
        unlaunched: bool,
    },
    Operation {
        acknowledgement: OperationAcknowledgement,
        violation: bool,
    },
}

enum OriginalFailure {
    Workload(WorkError),
    Execution(Box<ExecutionFailureInput>),
}

#[derive(Default)]
pub(crate) struct SendFailures(BTreeMap<HostFailureRef, OriginalFailure>);

impl SendFailures {
    pub(crate) fn project_failure(
        &self,
        reference: HostFailureRef,
    ) -> Option<ExecutionFailureInput> {
        Some(match self.0.get(&reference)? {
            OriginalFailure::Workload(error) => {
                TaskExecutionError::Workload(error.clone()).preparation_input()
            }
            OriginalFailure::Execution(input) => input.as_ref().clone(),
        })
    }
}

pub(crate) struct SendState {
    generation: AttemptActionId,
    gate: Arc<SendGate>,
    operations: Arc<[(TaskOperationId, OperationKind)]>,
    settled: usize,
    close: Option<(CleanupRequest, Arc<CloseRecord>)>,
}

impl SendState {
    pub(super) fn new(
        batch: &PreparedSendBatch,
        gate: Arc<SendGate>,
        record: Option<Arc<CloseRecord>>,
    ) -> Self {
        Self {
            generation: batch.generation,
            gate,
            operations: batch.operations.clone(),
            settled: 0,
            close: batch.closing.zip(record),
        }
    }

    pub(crate) fn withdraw(&self) -> bool {
        self.gate.withdraw()
    }

    pub(crate) fn complete(&self) -> bool {
        self.settled == self.operations.len()
    }

    fn reference(&self) -> HostFailureRef {
        HostFailureRef(NonZeroU64::new(self.generation.get()).expect("nonzero send effect"))
    }

    fn late(&self) -> ExecutorFact {
        ExecutorFact::LateClosure {
            generation: self.generation,
            operation_id: self.operations[0].0,
        }
    }

    pub(super) fn withdrawn(
        &mut self,
        delivery: Option<Delivery>,
        unlaunched: bool,
    ) -> ExecutorFact {
        let decision = if unlaunched {
            Disposition::Unlaunched
        } else {
            Disposition::Retry
        };
        self.settled = self.operations.len();
        if let Some((_, record)) = &self.close
            && !record.settle(self.generation, delivery, decision, None)
        {
            return self.late();
        }
        ExecutorFact::Withdrawn {
            effect: self.generation,
            outcome: WithdrawalOutcome::DefinitelyUnsent,
        }
    }

    /// The same settlement is used during takeover. The supervisor discards
    /// the returned core input and keeps the node decision.
    pub(crate) fn settle(
        &mut self,
        report: SendReport,
        failures: &mut SendFailures,
    ) -> Option<ExecutorFact> {
        assert_eq!(report.generation, self.generation);
        Some(match report.outcome {
            SendOutcome::Started => return None,
            SendOutcome::Submitted => ExecutorFact::SendStarted {
                effect: self.generation,
                started_at: report.at.expect("submission time"),
            },
            SendOutcome::Withdrawn { unlaunched } => self.withdrawn(report.delivery, unlaunched),
            SendOutcome::Operation {
                acknowledgement: ack,
                violation,
            } => {
                let (operation, kind) = self.operations[self.settled];
                assert_eq!((ack.operation_id(), ack.kind()), (operation, kind));
                let original = ack.governance_failure().map(|error| {
                    let reference = self.reference();
                    failures
                        .0
                        .entry(reference)
                        .or_insert_with(|| OriginalFailure::Workload(error.clone()));
                    reference
                });
                let observation = ack
                    .attempt_observation(operation, self.generation, violation, original)
                    .expect("typed acknowledgement for the original operation");
                self.settled += 1;
                if let Some((request, record)) = &self.close
                    && !record.settle(
                        self.generation,
                        report.delivery,
                        disposition(*request, &ack, violation),
                        Some(&ack),
                    )
                {
                    self.late()
                } else {
                    ExecutorFact::Operation(observation)
                }
            }
        })
    }

    /// Call after consuming the result prefix and observing the actual job exit.
    /// A missing submission callback cannot prove that the RPC was unsent.
    pub(crate) fn missing(
        &mut self,
        failures: &mut SendFailures,
        failure: ExecutionFailureInput,
    ) -> Vec<ExecutorFact> {
        if self.complete() {
            return Vec::new();
        }
        if self.gate.withdrawn() {
            return vec![self.withdrawn(None, false)];
        }
        let original = self.reference();
        let projection = HostProjectedFailure {
            original,
            kind: HostFailureKind::Execution,
            class: failure.attempt_class(),
            site: failure_site(failure.site()),
        };
        failures
            .0
            .entry(original)
            .or_insert_with(|| OriginalFailure::Execution(Box::new(failure)));
        let remaining = &self.operations[self.settled..];
        self.settled = self.operations.len();
        if let Some((_, record)) = &self.close
            && !record.settle(self.generation, None, Disposition::Unconfirmed, None)
        {
            return vec![self.late()];
        }
        remaining
            .iter()
            .map(|&(operation_id, kind)| {
                ExecutorFact::Operation(OperationObservation {
                    generation: self.generation,
                    reply_contract_violation: false,
                    reply: OperationReply {
                        operation_id,
                        kind,
                        result: OperationReplyResult::Local {
                            result: LocalDispatchResult::UnclassifiedRejection,
                            failure: Some(projection),
                            protocol_failure: None,
                            detail: None,
                        },
                    },
                })
            })
            .collect()
    }
}

pub(super) struct Reporter {
    generation: AttemptActionId,
    close: Option<Arc<CloseRecord>>,
    enqueue: Box<dyn Fn(SendReport) + Send + Sync>,
    polled: bool,
}

impl Reporter {
    pub(super) fn new(
        generation: AttemptActionId,
        close: Option<Arc<CloseRecord>>,
        enqueue: impl Fn(SendReport) + Send + Sync + 'static,
    ) -> Self {
        Self {
            generation,
            close,
            enqueue: Box::new(enqueue),
            polled: false,
        }
    }

    pub(super) fn begin(&mut self) {
        self.polled = true;
    }

    pub(super) fn progress(&self, outcome: SendOutcome, at: MonotonicInstant) {
        (self.enqueue)(SendReport {
            generation: self.generation,
            outcome,
            at: Some(at),
            delivery: None,
        });
    }

    pub(super) fn result(&self, outcome: SendOutcome) {
        let submit = |delivery: Option<Delivery>| {
            (self.enqueue)(SendReport {
                generation: self.generation,
                at: delivery.map(|stamp| stamp.at),
                outcome,
                delivery,
            })
        };
        if let Some(record) = &self.close {
            record.publish(self.generation, |stamp| submit(Some(stamp)));
        } else {
            submit(None);
        }
    }

    pub(super) fn deadline(&self, original: MonotonicInstant) -> MonotonicInstant {
        self.close
            .as_ref()
            .map_or(original, |record| record.deadline().min(original))
    }
}

impl Drop for Reporter {
    fn drop(&mut self) {
        if !self.polled {
            self.result(SendOutcome::Withdrawn { unlaunched: true });
        }
    }
}
