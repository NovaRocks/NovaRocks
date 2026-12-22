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

use crate::task_execution::intent::{AckPayload, OperationAcknowledgement};
use novarocks_attempt::port_output::{AbortIssueSettlement, AttemptToLogicalBody};
use novarocks_attempt::{
    AttemptCore, AttemptStep, Core,
    effect::{AttemptEffect, EffectBody},
    error::TaskExecutionError,
    failure::AttemptFailure,
    input::{
        AttemptInput, AttemptInputClaim, AttemptInputId, AttemptSourceCut, AttemptSourceId,
        ExecutorFact, PublicationApplied,
    },
    start::{AttemptSources, AttemptStart},
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, LogicalToAttempt, LogicalToAttemptBody,
    MonotonicInstant,
};
use novarocks_execution_types::{
    AbortNodeExecution, NodeExecutionReceipt, NodeExecutionState, OperationKind, OperationOutcome,
    SafeDetail,
};
use std::num::NonZeroU64;

fn positive(value: u64) -> NonZeroU64 {
    NonZeroU64::new(value).unwrap()
}

// Drive the exact abort identity through a real host and a delayed peer verdict.
pub(super) struct LateAbortCore {
    core: Core,
    sources: AttemptSources,
    activation: AttemptActivationIdentity,
    request: AbortNodeExecution,
    now: MonotonicInstant,
    ordinal: u64,
}

impl LateAbortCore {
    pub(super) fn new(
        mut start: AttemptStart,
        activation: AttemptActivationIdentity,
        request: AbortNodeExecution,
    ) -> Self {
        start.activation.identity = activation;
        let mut trace = Self {
            sources: start.sources,
            activation,
            request,
            now: start.initial_now,
            core: Core::new(
                start,
                crate::task_execution::manifest_projection::price_task,
            )
            .unwrap(),
            ordinal: 100,
        };
        // A late backend verdict belongs to an active protocol round.
        // Leave its first ordinary send outstanding while exercising Abort.
        let start = trace.step(trace.sources.actor, AttemptInput::StartProtocol);
        let [initial] = start.effects.as_slice() else {
            panic!("expected the initial publication")
        };
        let running = trace.step(
            trace.sources.publication,
            AttemptInput::Executor(ExecutorFact::PublicationApplied {
                effect: initial.id,
                result: Ok(PublicationApplied::ProtocolBatch { published: true }),
            }),
        );
        assert!(running.effects.iter().any(
            |effect| matches!(&effect.body,EffectBody::SendBatch{batch} if batch.header().is_some())
        ));
        trace
    }

    fn step(&mut self, source: AttemptSourceId, input: AttemptInput) -> AttemptStep {
        self.ordinal += 1;
        let input_id = AttemptInputId(positive(self.ordinal));
        self.core
            .handle(
                self.now,
                AttemptInputClaim {
                    source,
                    input: input_id,
                    backend_cut: Some(AttemptSourceCut {
                        source: self.sources.backend_source,
                        tail: (source == self.sources.backend_source).then_some(input_id),
                    }),
                    selected_cut: Some(AttemptSourceCut {
                        source: self.sources.observation,
                        tail: None,
                    }),
                },
                input,
            )
            .unwrap()
    }

    pub(super) fn begin(&mut self, number: u64) -> AttemptEffect {
        let step = self.step(
            self.sources.owner,
            AttemptInput::Port(LogicalToAttempt {
                activation: self.activation,
                body: LogicalToAttemptBody::Abort {
                    action: AttemptActionId::new(positive(number)),
                    request: self.request,
                },
            }),
        );
        step.effects
            .into_iter()
            .find(|e| matches!(e.body, EffectBody::SendBatch { .. }))
            .expect("Abort issues its own control send")
    }
    pub(super) fn observe_first(
        &mut self,
        started: ExecutorFact,
        unknown: ExecutorFact,
        generation: AttemptActionId,
    ) {
        let ExecutorFact::SendStarted { started_at, .. } = started else {
            panic!("the first Send physically started");
        };
        self.now = started_at;
        let first = self.step(self.sources.transport, AttemptInput::Executor(started));
        assert!(!first.round_result.is_some_and(|r| r.is_err()));
        let settled = self.step(self.sources.backend_source, AttemptInput::Executor(unknown));
        self.assert_abort_settlement(
            &settled,
            generation,
            None,
            AbortIssueSettlement::TransportUnknown,
        );
    }

    pub(super) fn resolve_older(
        &mut self,
        first_generation: AttemptActionId,
        replay_send: AttemptActionId,
        verdict: OperationOutcome,
    ) -> AttemptEffect {
        let operation = self.request.envelope().operation_id();
        let ack = OperationAcknowledgement::worker_receipt(
            operation,
            OperationKind::AbortNodeExecution,
            verdict,
            if verdict == OperationOutcome::OwnerFailed {
                AckPayload::None
            } else {
                assert_eq!(verdict, OperationOutcome::NodeExecutionTerminalReceipt);
                AckPayload::NodeExecution(NodeExecutionReceipt::new(
                    self.request.node_execution(),
                    NodeExecutionState::TerminalRetained,
                ))
            },
        )
        .with_detail(Some(SafeDetail::truncating("original late Abort receipt")));
        // A passive Core fixture input. The actual unary row already
        // returned its one original result, TransportUnknown.
        let late = ack
            .attempt_observation(operation, first_generation, false, None)
            .unwrap();
        let mut selected = self.step(
            self.sources.backend_source,
            AttemptInput::Executor(ExecutorFact::Operation(late)),
        );
        if verdict == OperationOutcome::OwnerFailed {
            assert!(selected.stop_producing);
            self.assert_abort_settlement(
                &selected,
                first_generation,
                None,
                AbortIssueSettlement::FailedClosed,
            );
        } else {
            assert!(!selected.stop_producing);
            self.assert_abort_settlement(
                &selected,
                first_generation,
                Some(first_generation),
                AbortIssueSettlement::Worker(verdict),
            );
        }
        let withdrawal = selected.effects.remove(
            selected
                .effects
                .iter()
                .position(
                    |e| matches!(e.body, EffectBody::Withdraw { effect } if effect == replay_send),
                )
                .expect("withdraw pending replay"),
        );
        assert!(
            matches!(withdrawal.body, EffectBody::Withdraw { effect } if effect == replay_send)
        );
        if verdict == OperationOutcome::OwnerFailed {
            let expected =
                AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::OperationFailed {
                    task: None,
                    create_rejected_without_custody: false,
                    node_execution: self.request.node_execution(),
                    operation_id: operation,
                    kind: OperationKind::AbortNodeExecution,
                    rejection: ack.worker_header().unwrap(),
                }));
            assert_eq!(selected.round_result, Some(Err(expected)));
        }
        withdrawal
    }

    fn assert_abort_settlement(
        &self,
        step: &AttemptStep,
        generation: AttemptActionId,
        receipt_generation: Option<AttemptActionId>,
        expected: AbortIssueSettlement,
    ) {
        let port = step
            .effects
            .iter()
            .find_map(|effect| match &effect.body {
                EffectBody::Port(port)
                    if matches!(port.body, AttemptToLogicalBody::AbortSettlement { .. }) =>
                {
                    Some(port)
                }
                _ => None,
            })
            .expect("original Abort settlement");
        assert_eq!(port.activation, self.activation);
        assert!(matches!(port.body,
            AttemptToLogicalBody::AbortSettlement {
                abort_action, generation: actual, receipt_generation: receipt,
                node_execution, operation_id, settlement,
            } if abort_action == AttemptActionId::new(positive(1))
                && actual == generation
                && receipt == receipt_generation
                && node_execution == self.request.node_execution()
                && operation_id == self.request.envelope().operation_id()
                && settlement == expected
        ));
    }
}
