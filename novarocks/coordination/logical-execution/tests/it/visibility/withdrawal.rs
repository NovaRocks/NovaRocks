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

use crate::fixtures::attempt::*;
use crate::support::*;
use novarocks_coordination_types::{
    AttemptIssueSettlement, ExecutionFailure, ResultNodeExecutionWithdrawal,
};
use novarocks_execution_types::OperationOutcome;
use novarocks_logical_execution::{CoreFault, facts::NodeExecutionClosureState};
use std::{num::NonZeroU64, sync::Arc};

fn stream() -> AttemptFixture {
    AttemptFixture::new(LogicalOutputMode::ResultStream)
}
fn root_issue(r: &mut AttemptFixture) -> Issued {
    let p = participant(1, 1);
    r.issue(activation(1), p, 61)
}
fn end_and_seal_request(r: &mut AttemptFixture) -> AttemptRequestToken {
    r.f.finished_root();
    r.relay(
        activation(1),
        RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(false),
        },
    );
    let schema = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
        )
    });
    r.f.ack(
        schema.action,
        ActionResult::Consumer(ConsumerFact::SchemaWritten),
    );
    r.relay(
        activation(1),
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 0),
            accepted_packets: 0,
            delivered_through: None,
        },
    );
    let seal = r.f.take(|b| {
        matches!(
            b, LogicalEffectBody::AttemptPort(p)
                if matches!(p.body, LogicalToAttemptBody::SealRequest { .. })
        )
    });
    let LogicalEffectBody::AttemptPort(seal) = seal.body else {
        unreachable!()
    };
    let LogicalToAttemptBody::SealRequest { token } = seal.body else {
        unreachable!()
    };
    token
}
fn seal_peer(r: &mut AttemptFixture, token: AttemptRequestToken) {
    r.send_port(
        activation(1),
        AttemptToLogicalBody::SealResult {
            token,
            result: Ok(Arc::from([ResultNodeExecutionWithdrawal::new(
                activation(1),
                root(1),
                participant(1, 2),
            )])),
        },
    );
}
fn no_end(r: &AttemptFixture) {
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(
            ConsumerEffect::ReserveEndSlot { .. } | ConsumerEffect::EnqueueEnd { .. }
        )
    )));
}
fn commit_end(r: &mut AttemptFixture) {
    let slot = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    assert_eq!(r.f.core.facts().conclusion(), None);
    r.f.ack(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
    assert!(!r.f.core.facts().protocol_join_ready());
}

#[test]
fn exact_seal_withdrawal_keeps_uncontacted_unsent_and_unknown_original_responsibility() {
    for mode in 0..3 {
        let mut r = stream();
        let root = root_issue(&mut r);
        let peer = participant(1, 2);
        let peer_issue = if mode == 0 {
            None
        } else {
            let issue = r.issue(activation(1), peer, 62);
            r.settle(
                issue,
                if mode == 1 {
                    AttemptIssueSettlement::DefinitelyUnsent
                } else {
                    AttemptIssueSettlement::TransportUnknown
                },
            )
            .unwrap();
            Some(issue)
        };
        let seal = end_and_seal_request(&mut r);
        seal_peer(&mut r, seal);
        assert_eq!(r.f.core.facts().conclusion(), None);
        no_end(&r);
        r.settle(
            root,
            AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
        )
        .unwrap();
        commit_end(&mut r);
        let state =
            r.f.core
                .facts()
                .node_execution(activation(1), peer)
                .unwrap();
        assert_eq!(
            state.closure,
            if mode != 2 {
                NodeExecutionClosureState::NoRemoteResponsibility
            } else {
                NodeExecutionClosureState::AbortPending
            }
        );
        assert!(state.current_abort_action.is_none());
        assert!(!r.f.core.facts().attempt().cleanup_complete);
        if let Some(issue) = peer_issue {
            if mode == 1 {
                // Withdrawal did not turn DefinitelyUnsent into an invented
                // original Worker receipt or a transport-owned issue.
                assert!(
                    r.settle(
                        issue,
                        AttemptIssueSettlement::Worker(OperationOutcome::Accepted)
                    )
                    .is_err()
                );
            } else {
                r.settle(
                    issue,
                    AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
                )
                .unwrap();
            }
            assert_eq!(
                r.f.core.facts().conclusion(),
                Some(LogicalConclusion::Succeeded)
            );
        }
    }
}

#[test]
fn eof_and_success_seal_still_wait_for_the_original_required_header_receipt() {
    let mut r = stream();
    let root = root_issue(&mut r);
    let peer = r.issue(activation(1), participant(1, 2), 63);
    r.settle(
        peer,
        AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
    )
    .unwrap();
    let token = end_and_seal_request(&mut r);
    r.send_port(
        activation(1),
        AttemptToLogicalBody::SealResult {
            token,
            result: Ok(Arc::from([])),
        },
    );
    assert_eq!(r.f.core.facts().conclusion(), None);
    no_end(&r);
    r.settle(
        root,
        AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
    )
    .unwrap();
    commit_end(&mut r);
}

#[test]
fn late_refusal_for_withdrawn_peer_cannot_hide_an_original_protocol_fault() {
    for fail in [true, false] {
        let mut r = stream();
        let root = root_issue(&mut r);
        let peer = r.issue(activation(1), participant(1, 2), 64);
        r.settle(
            root,
            AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
        )
        .unwrap();
        let seal = end_and_seal_request(&mut r);
        seal_peer(&mut r, seal);
        r.settle(peer, AttemptIssueSettlement::PreWorkerRejected)
            .unwrap();
        if fail {
            let failure = backend_failure(1, "original protocol error");
            r.fail(activation(1), failure.clone());
            assert_eq!(r.f.core.facts().failure(), Some(failure.error()));
            assert!(!r.f.effects.iter().any(|e| matches!(
                e.body,
                LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
            )));
        } else {
            commit_end(&mut r);
        }
    }
}
#[derive(Default)]
struct Effects(Vec<LogicalEffect>);
impl EffectSink for Effects {
    fn emit(&mut self, e: LogicalEffect) {
        self.0.push(e);
    }
}
#[test]
fn root_foreign_and_stale_seal_withdrawals_are_core_faults_without_success_authority() {
    for mode in 0..4 {
        let mut r = stream();
        let peer = r.issue(activation(1), participant(1, 2), 68);
        r.settle(
            peer,
            AttemptIssueSettlement::Worker(OperationOutcome::Accepted),
        )
        .unwrap();
        let token = end_and_seal_request(&mut r);
        let bad = match mode {
            0 => ResultNodeExecutionWithdrawal::new(activation(1), root(1), participant(1, 1)),
            1 => ResultNodeExecutionWithdrawal::new(activation(1), root(1), participant(1, 99)),
            2 => ResultNodeExecutionWithdrawal::new(
                AttemptActivationIdentity::from_parts(
                    activation(1).actor().get(),
                    activation(1).execution(),
                    activation(1).generation() + 1,
                ),
                root(1),
                participant(1, 2),
            ),
            _ => ResultNodeExecutionWithdrawal::new(activation(1), root(2), participant(1, 2)),
        };
        let mut out = Effects::default();
        let result = r.f.core.handle(
            r.f.now,
            LogicalInput::AttemptPort(Box::new(AttemptToLogical {
                activation: activation(1),
                action: AttemptActionId::new(NonZeroU64::new(9000).unwrap()),
                body: AttemptToLogicalBody::SealResult {
                    token,
                    result: Ok(Arc::from([bad])),
                },
            })),
            &mut out,
        );
        assert_eq!(
            result,
            Err(CoreFault::UnexpectedInput),
            "bad original author mode {mode}"
        );
        assert_eq!(r.f.core.facts().conclusion(), None);
        assert!(!r.f.core.facts().output_visible());
        assert!(out.0.iter().all(|e| !matches!(
            e.body,
            LogicalEffectBody::Consumer(
                ConsumerEffect::ReserveEndSlot { .. } | ConsumerEffect::EnqueueEnd { .. }
            )
        )));
        no_end(&r);
    }
}

#[test]
fn current_header_refusal_waits_for_original_authoritative_task_terminal() {
    use novarocks_coordination_types::{
        ExecutionFailureInput, QueryFailureReason, SelectedTaskTermination,
    };
    use novarocks_execution_types::{
        SafeDetail, TaskFailure, TerminationDetail, failure::FailureProjection,
    };
    let mut r = stream();
    let root_send = root_issue(&mut r);
    r.settle(
        root_send,
        AttemptIssueSettlement::Worker(OperationOutcome::NodeExecutionConflict),
    )
    .unwrap();
    assert_eq!(r.f.core.facts().conclusion(), None);
    assert!(r.f.core.facts().failure().is_none());
    let selected = SelectedTaskTermination::new(
        root(1),
        TerminationDetail::Failed(TaskFailure::new(
            QueryFailureReason::BackendLost.failure_fact(),
            SafeDetail::truncating("original Task terminal after current header refusal"),
        )),
    );
    let input = ExecutionFailureInput::from_selected_task(&selected).unwrap();
    let original = ExecutionFailure::from_input(input.clone());
    r.fail(activation(1), original.clone());
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Failed)
    );
    assert_eq!(r.f.core.facts().failure(), Some(original.error()));
    assert_eq!(r.f.core.facts().attempt().accepted_failure, Some(&input),);
    assert_eq!(
        r.f.effects
            .iter()
            .filter_map(|e| match &e.body {
                LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error)) => Some(error),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![original.error()],
    );
    no_end(&r);
}

fn published_result_errors(
    r: &AttemptFixture,
) -> Vec<novarocks_coordination_types::QueryExecutionError> {
    r.f.effects
        .iter()
        .filter_map(|effect| match &effect.body {
            LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(error)) => {
                Some(error.clone())
            }
            _ => None,
        })
        .collect()
}
fn mandatory_failure() -> novarocks_coordination_types::QueryExecutionError {
    novarocks_logical_execution::failure::query_failure(
        novarocks_coordination_types::QueryFailureReason::PreparationProtocol,
        "original mandatory supervision operation failed",
    )
}
#[test]
fn supervision_failure_after_committed_success_keeps_the_original_queued_end_obligation() {
    let mut r = AttemptFixture::new(LogicalOutputMode::ResultStream);
    r.dispatch_initial(AttemptIssueSettlement::Worker(OperationOutcome::Accepted));
    let status = TaskStatus::try_new(
        root(1),
        TaskStatusVersion::new(6).unwrap(),
        TaskState::Finished,
        None,
        TaskOutputFacts::new(true),
    )
    .unwrap();
    r.send_port(
        activation(1),
        AttemptToLogicalBody::RootStatus(Box::new(
            novarocks_coordination_types::AttemptRootProjection {
                status,
                failure: novarocks_coordination_types::AttemptRootFailure::None,
            },
        )),
    );
    r.relay(
        activation(1),
        RelayRequest::OpenDelivery {
            root: root(1),
            carrier: carrier(false),
        },
    );
    let schema = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::WriteSchema { .. })
        )
    });
    r.f.ack(
        schema.action,
        ActionResult::Consumer(ConsumerFact::SchemaWritten),
    );
    r.relay(
        activation(1),
        RelayRequest::EndConsumed {
            root: root(1),
            end: end(0, 0),
            accepted_packets: 0,
            delivered_through: None,
        },
    );
    let seal=r.f.take(|b|matches!(b,LogicalEffectBody::AttemptPort(message)if matches!(message.body,LogicalToAttemptBody::SealRequest{..})));
    let LogicalEffectBody::AttemptPort(message) = seal.body else {
        unreachable!()
    };
    let LogicalToAttemptBody::SealRequest { token } = message.body else {
        unreachable!()
    };
    r.send_port(
        activation(1),
        AttemptToLogicalBody::SealResult {
            token,
            result: Ok(Arc::from([])),
        },
    );
    let slot = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Consumer(ConsumerEffect::ReserveEndSlot { .. })
        )
    });
    r.f.result(
        slot.action,
        ActionResult::Consumer(ConsumerFact::EndSlotReady),
    );
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    let record = r.f.take(|b| {
        matches!(
            b,
            LogicalEffectBody::Backend(BackendEffect::RecordStreamingSuccess { .. })
        )
    });
    let error = mandatory_failure();
    r.f.ack(
        record.action,
        ActionResult::Backend(BackendFact::Failed {
            execution: activation(1).execution(),
            failure: FailureReport {
                error: error.clone(),
                original_attempt_failure: None,
            },
        }),
    );
    let enqueue=r.f.take(|b|matches!(b,LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd{activation:a})if *a==activation(1)));
    r.f.ack(
        enqueue.action,
        ActionResult::Consumer(ConsumerFact::EndSettled),
    );
    r.f.exit(slot.action);
    assert_eq!(
        r.f.core.facts().conclusion(),
        Some(LogicalConclusion::Succeeded)
    );
    assert!(r.f.core.facts().failure().is_none());
    assert_eq!(r.f.core.facts().supervision_failure(), Some(&error));
    assert!(published_result_errors(&r).is_empty());
    assert!(!r.f.effects.iter().any(|e| matches!(
        e.body,
        LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. })
    )));
}
