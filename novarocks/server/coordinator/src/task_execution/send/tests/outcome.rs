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

//! Inspect local dispatch evidence before it reaches the pure attempt, then
//! drive the real protocol to distinguish an internal failure from a bad reply.

use super::*;
use crate::{
    rpc::{
        task_transport::wire::{self, SentOperation},
        transport::{ApplyEvent, ChannelAcquisitionError},
    },
    task_execution::{
        closing::{
            CleanupRequest,
            resend::{NodeResult, run},
        },
        intent::{AckPayload, OperationAcknowledgement},
        operation::OperationDispatchResult,
    },
};
use futures::FutureExt;
use job::{PreparationFailure, preparation_failed};
use novarocks_attempt::{
    failure::{HostFailureKind, HostFailureRef},
    input::{LocalDispatchResult, OperationReplyResult, WithdrawalOutcome},
    operation::{CoordinatorAction, coordinator_action},
    port_output::AttemptToLogicalBody,
    port_projection::{owner_failure, project_failure},
};
use novarocks_coordination_types::{AttemptIssueSettlement, QueryFailureReason};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionReceipt, NodeExecutionState, OperationOutcome,
    failure::FailureProjection, testkit::task_operation_id,
};
use novarocks_workload_control::WorkError;
use report::Reporter;
use std::panic::AssertUnwindSafe;

fn scripted(
    batch: &PreparedSendBatch,
    roster: &mut ClosingRoster,
) -> (SendState, Reporter, mpsc::UnboundedReceiver<SendReport>) {
    let (tx, rx) = mpsc::unbounded_channel();
    let record = batch
        .closing
        .map(|request| roster.bind_close(request, batch.deadline, batch.generation));
    let state = SendState::new(batch, Arc::default(), record.clone());
    let mut report = Reporter::new(batch.generation, record, move |event| {
        tx.send(event).unwrap()
    });
    report.begin();
    (state, report, rx)
}

fn signal(
    state: &mut SendState,
    rx: &mut mpsc::UnboundedReceiver<SendReport>,
    failures: &mut SendFailures,
) -> ExecutorFact {
    state
        .settle(rx.try_recv().unwrap(), failures)
        .expect("executor fact")
}

fn node(dispatch: &DispatchBatch) -> NodeExecutionRef {
    match dispatch.header().unwrap() {
        ProtocolIntent::CreationHeader { node_execution, .. } => *node_execution,
        _ => unreachable!(),
    }
}

#[test]
fn local_refusals_preserve_the_original_workload_type_for_every_operation() {
    let (_, effect, dispatch, requests, payloads) = creation();
    let batch = PreparedSendBatch::resolve(effect, &dispatch, &requests, &payloads).unwrap();
    let mut roster = roster(
        node(&dispatch),
        Arc::new(crate::task_execution::clock::ManualClock::new()),
    );
    for error in [
        WorkError::Released,
        WorkError::Closed,
        WorkError::NotReady,
        WorkError::Cancelled(novarocks_workload_control::CancellationReason::Requested),
        WorkError::CapacityWaitTimeout,
        WorkError::Conflict,
    ] {
        let mut failures = SendFailures::default();
        let (mut state, report, mut rx) = scripted(&batch, &mut roster);
        preparation_failed(
            &batch,
            &report,
            PreparationFailure::WorkloadAdmission(error.clone()),
        );
        for op in &dispatch.operations {
            let ExecutorFact::Operation(observation) = signal(&mut state, &mut rx, &mut failures)
            else {
                panic!("missing refusal")
            };
            assert_eq!(observation.reply.operation_id, op.operation_id());
            assert_eq!(
                observation.reply.dispatch_result(),
                OperationDispatchResult::NonWorkerRejected
            );
            if error == WorkError::Conflict {
                assert!(observation.reply.host_failure().is_none());
            } else {
                let original = observation.reply.host_failure().unwrap();
                assert_eq!(original.kind, HostFailureKind::Workload);
                assert_eq!(original.original, HostFailureRef(positive(effect.get())));
                assert_eq!(
                    failures.project_failure(original.original).unwrap(),
                    crate::task_execution::error::TaskExecutionError::Workload(error.clone())
                        .preparation_input()
                );
            }
        }
        assert!(state.complete() && rx.try_recv().is_err());
    }
}

#[tokio::test]
async fn channel_failures_distinguish_fatal_rejection_from_retryable_unsent() {
    let target = *start().plan.headers.keys().next().unwrap();
    let request = CleanupRequest::Abort(AbortNodeExecution::new(
        task_operation_id(),
        target,
        AbortCause::QueryFailed,
    ));
    let batch = PreparedSendBatch::cleanup(
        request,
        action(11),
        MonotonicInstant::from_origin(Duration::from_secs(12)),
    );
    for (error, retry) in [
        (ChannelAcquisitionError::fatal("deterministic"), false),
        (
            ChannelAcquisitionError::retryable_network("dial failed"),
            true,
        ),
    ] {
        let mut peer = Loopback::start().await;
        let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let env = env(&peer, target, &runtime);
        let mut roster = roster(target, env.clock.clone());
        let mut failures = SendFailures::default();
        let (mut state, report, mut rx) = scripted(&batch, &mut roster);
        preparation_failed(&batch, &report, PreparationFailure::Channel(error));
        let outcome = signal(&mut state, &mut rx, &mut failures);
        if retry {
            assert!(
                matches!(outcome,ExecutorFact::Withdrawn{effect,outcome:WithdrawalOutcome::DefinitelyUnsent} if effect==action(11))
            );
        } else {
            assert!(
                matches!(outcome,ExecutorFact::Operation(ref op) if op.reply.dispatch_result()==OperationDispatchResult::NonWorkerRejected)
            );
        }
        assert!(state.complete());
        let node = roster.transfer().pop().unwrap();
        if retry {
            peer.accept_abort(target);
        }
        let result = run(node, env).await;
        assert_eq!(matches!(result, NodeResult::Confirmed(_)), retry);
        assert_eq!(peer.control_requests(), usize::from(retry));
        shutdown(&mut peer, &mut runtime).await;
    }
}

#[test]
fn operation_unsent_after_start_is_permanent_for_business_and_preserves_preceding_results() {
    let (_, effect, dispatch, requests, payloads) = creation();
    let mut roster = roster(
        node(&dispatch),
        Arc::new(crate::task_execution::clock::ManualClock::new()),
    );
    let batch = PreparedSendBatch::resolve(effect, &dispatch, &requests, &payloads).unwrap();
    let mut failures = SendFailures::default();
    let (mut state, report, mut rx) = scripted(&batch, &mut roster);
    let header = dispatch.header().unwrap();
    report.result(SendOutcome::Operation {
        acknowledgement: OperationAcknowledgement::from_dispatch_result(
            header.operation_id(),
            header.kind(),
            OperationDispatchResult::DefinitelyUnsent,
            AckPayload::None,
        ),
        violation: false,
    });
    let ExecutorFact::Operation(original) = signal(&mut state, &mut rx, &mut failures) else {
        panic!("header result")
    };
    assert_eq!(
        original.reply.dispatch_result(),
        OperationDispatchResult::DefinitelyUnsent
    );
    assert_eq!(
        coordinator_action(original.reply.kind, original.reply.dispatch_result()),
        CoordinatorAction::FailAttempt
    );
    let missing = state.missing(&mut failures, owner_failure());
    assert!(
        matches!(missing.as_slice(),[ExecutorFact::Operation(op)] if op.reply.operation_id==dispatch.items()[0].operation_id() && op.reply.kind==OperationKind::CreateTask)
    );
    assert!(state.missing(&mut failures, owner_failure()).is_empty());
}

#[test]
fn a_missing_worker_reply_in_an_actual_apply_response_is_a_protocol_violation() {
    let (mut core, effect, dispatch, requests, payloads) = creation();
    let mut roster = roster(
        node(&dispatch),
        Arc::new(crate::task_execution::clock::ManualClock::new()),
    );
    let batch = PreparedSendBatch::resolve(effect, &dispatch, &requests, &payloads).unwrap();
    let (mut state, report, mut rx) = scripted(&batch, &mut roster);
    let intents = batch.materialize().unwrap();
    let sent: Vec<_> = intents.iter().map(SentOperation::from).collect();
    let malformed = novarocks_proto::novarocks::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: Vec::new(),
    };
    let mut failures = SendFailures::default();
    for projection in wire::project_apply_response(&sent, &malformed) {
        assert!(projection.reply_contract_violation);
        report.result(SendOutcome::Operation {
            acknowledgement: projection.acknowledgement,
            violation: projection.reply_contract_violation,
        });
        let fact = signal(&mut state, &mut rx, &mut failures);
        core.apply(MonotonicInstant::ORIGIN, AttemptInput::Executor(fact))
            .unwrap();
    }
    assert!(state.complete());
    let failure = core
        .drive(MonotonicInstant::ORIGIN)
        .unwrap()
        .round_result
        .unwrap()
        .unwrap_err();
    let projected = project_failure(&failure, &mut |_| None).unwrap();
    assert_eq!(
        projected.input().fact(),
        QueryFailureReason::PreparationProtocol.failure_fact()
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PanicAt {
    Rpc(ApplyEvent),
    AfterSubmission,
}

async fn panicked_send(
    batch: PreparedSendBatch,
    roster: &mut ClosingRoster,
    mut env: SendEnv,
    stage: PanicAt,
) -> (SendState, SendFailures, Vec<ExecutorFact>) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    env.client.observe = Some(Arc::new(move |event| {
        if stage == PanicAt::Rpc(event) {
            panic!("injected Apply failure");
        }
    }));
    let (mut state, job) = SendJob::new(batch, roster, env, move |report| {
        let submitted = matches!(report.outcome, SendOutcome::Submitted);
        tx.send(report).unwrap();
        if submitted && stage == PanicAt::AfterSubmission {
            panic!("injected Apply failure");
        }
    });
    let err = AssertUnwindSafe(job.run())
        .catch_unwind()
        .await
        .unwrap_err();
    assert_eq!(err.downcast_ref::<&str>(), Some(&"injected Apply failure"));
    let mut failures = SendFailures::default();
    let mut started = false;
    let mut submitted = false;
    while let Ok(report) = rx.try_recv() {
        match report.outcome {
            SendOutcome::Started => {
                started = true;
            }
            SendOutcome::Submitted => {
                assert!(started);
                submitted = true;
            }
            _ => panic!("an unwinding job must not synthesize a receipt"),
        }
        let _ = state.settle(report, &mut failures);
    }
    assert_eq!(started, stage != PanicAt::Rpc(ApplyEvent::Waiting));
    assert_eq!(submitted, stage == PanicAt::AfterSubmission);
    let facts = state.missing(&mut failures, owner_failure());
    assert!(state.complete());
    (state, failures, facts)
}

#[tokio::test]
async fn panic_during_readiness_materialization_or_submission_keeps_the_fe_cause_and_abort_eligibility()
 {
    for stage in [
        PanicAt::Rpc(ApplyEvent::Waiting),
        PanicAt::Rpc(ApplyEvent::Materialize),
        PanicAt::Rpc(ApplyEvent::Submitted),
        PanicAt::AfterSubmission,
    ] {
        let (mut core, effect, dispatch, requests, payloads) = creation();
        let target = node(&dispatch);
        let batch = PreparedSendBatch::resolve(effect, &dispatch, &requests, &payloads).unwrap();
        let mut peer = Loopback::start().await;
        let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let env = env(&peer, target, &runtime);
        let mut roster = roster(target, env.clock.clone());
        let (_, failures, facts) = panicked_send(batch, &mut roster, env, stage).await;
        assert_eq!(facts.len(), 2);
        for (op, fact) in dispatch.operations.iter().zip(facts) {
            let ExecutorFact::Operation(observation) = &fact else {
                panic!("original operation")
            };
            assert!(!observation.reply_contract_violation);
            assert_eq!(
                (
                    observation.generation,
                    observation.reply.operation_id,
                    observation.reply.kind
                ),
                (effect, op.operation_id(), op.kind())
            );
            assert!(matches!(
                &observation.reply.result,
                OperationReplyResult::Local {
                    result: LocalDispatchResult::UnclassifiedRejection,
                    failure: Some(_),
                    protocol_failure: None,
                    ..
                }
            ));
            assert_eq!(
                coordinator_action(op.kind(), observation.reply.dispatch_result()),
                CoordinatorAction::FailAttempt
            );
            let original = observation.reply.host_failure().unwrap();
            assert_eq!(
                (original.kind, original.original),
                (
                    HostFailureKind::Execution,
                    HostFailureRef(positive(effect.get()))
                )
            );
            assert_eq!(
                failures.project_failure(original.original),
                Some(owner_failure())
            );
            core.apply(MonotonicInstant::ORIGIN, AttemptInput::Executor(fact))
                .unwrap();
        }
        let step = core.drive(MonotonicInstant::ORIGIN).unwrap();
        let first = step.round_result.unwrap().unwrap_err();
        assert_eq!(
            project_failure(&first, &mut |r| failures.project_failure(r))
                .unwrap()
                .input(),
            &owner_failure()
        );
        assert!(step.effects.iter().any(|e|matches!(&e.body,EffectBody::Port(message) if matches!(message.body,AttemptToLogicalBody::HeaderDispatch{settlement:AttemptIssueSettlement::TransportUnknown,..}))));
        assert!(
            !step
                .effects
                .iter()
                .any(|e| matches!(&e.body, EffectBody::SendBatch { .. }))
        );
        let cleanup = roster.transfer();
        assert!(
            matches!(cleanup.as_slice(),[n] if matches!(n.request,CleanupRequest::Abort(r) if r.node_execution()==target))
        );
        shutdown(&mut peer, &mut runtime).await;
    }
}

#[tokio::test]
async fn a_panicked_close_neither_confirms_nor_replays_the_original() {
    for stage in [
        PanicAt::Rpc(ApplyEvent::Waiting),
        PanicAt::Rpc(ApplyEvent::Materialize),
        PanicAt::AfterSubmission,
    ] {
        let mut peer = Loopback::start().await;
        let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let target = *start().plan.headers.keys().next().unwrap();
        let env = env(&peer, target, &runtime);
        let mut roster = roster(target, env.clock.clone());
        let request = CleanupRequest::Abort(AbortNodeExecution::new(
            task_operation_id(),
            target,
            AbortCause::QueryFailed,
        ));
        let batch = PreparedSendBatch::cleanup(
            request,
            action(1),
            MonotonicInstant::from_origin(Duration::from_secs(20)),
        );
        let (_, _, facts) = panicked_send(batch, &mut roster, env.clone(), stage).await;
        assert!(
            matches!(facts.as_slice(),[ExecutorFact::Operation(op)] if !op.reply_contract_violation && op.reply.dispatch_result()==OperationDispatchResult::UnclassifiedRejection)
        );
        let before = peer.control_requests();
        let cleanup = roster.transfer().pop().unwrap();
        let result = run(cleanup, env).await;
        assert!(
            matches!(result,NodeResult::Unconfirmed(original) if original.envelope()==request.envelope())
        );
        assert_eq!(before, peer.control_requests());
        shutdown(&mut peer, &mut runtime).await;
    }
}

#[test]
fn an_old_worker_receipt_is_addressed_by_operation_and_generation_even_after_a_new_unknown() {
    use novarocks_attempt::{
        port_output::{AbortIssueSettlement, AttemptToLogical},
        port_projection::project_abort_settlement,
    };
    use novarocks_coordination_types::logical_port as lp;
    let target = *start().plan.headers.keys().next().unwrap();
    let mut roster = roster(
        target,
        Arc::new(crate::task_execution::clock::ManualClock::new()),
    );
    let id = task_operation_id();
    let request =
        CleanupRequest::Abort(AbortNodeExecution::new(id, target, AbortCause::QueryFailed));
    let mut failures = SendFailures::default();
    for (generation, outcome) in [
        (5, Some(OperationOutcome::Accepted)),
        (6, None),
        (7, Some(OperationOutcome::OwnerFailed)),
    ] {
        let batch = PreparedSendBatch::cleanup(
            request,
            action(generation),
            MonotonicInstant::from_origin(Duration::from_secs(10)),
        );
        let (mut state, report, mut rx) = scripted(&batch, &mut roster);
        let kind = OperationKind::AbortNodeExecution;
        let ack = match outcome {
            Some(outcome) => OperationAcknowledgement::worker_receipt(
                id,
                kind,
                outcome,
                AckPayload::NodeExecution(
                    NodeExecutionReceipt::new(target, NodeExecutionState::Aborting)
                        .with_termination_cause(Some(AbortCause::QueryFailed)),
                ),
            ),
            None => OperationAcknowledgement::transport_unknown(id, kind),
        };
        report.result(SendOutcome::Operation {
            acknowledgement: ack.clone(),
            violation: false,
        });
        let event = rx.try_recv().unwrap();
        assert!(
            matches!(&event.outcome,SendOutcome::Operation{acknowledgement,..} if acknowledgement.shares_original_canonical_with(&ack))
        );
        assert!(matches!(
            state.settle(event, &mut failures),
            Some(ExecutorFact::Operation(_))
        ));
        assert_eq!(
            roster
                .abort_receipt(target, id, action(generation))
                .map(|r| r.outcome),
            outcome
        );
    }
    let port = AttemptToLogical {
        activation: AttemptActivationIdentity::from_parts(71, target.query_execution_id(), 8),
        action: action(31),
        body: AttemptToLogicalBody::AbortSettlement {
            abort_action: action(21),
            generation: action(6),
            receipt_generation: Some(action(5)),
            node_execution: target,
            operation_id: id,
            settlement: AbortIssueSettlement::Worker(OperationOutcome::Accepted),
        },
    };
    let fact =
        project_abort_settlement(&port, &mut |p, op, g| roster.abort_receipt(p, op, g)).unwrap();
    assert!(matches!(
        fact,
        lp::AttemptToLogicalBody::AbortSettlement {
            settlement: lp::AbortIssueSettlement::Worker {
                closure: lp::WorkerClosure::Aborting(AbortCause::QueryFailed),
                ..
            },
            ..
        }
    ));
    assert!(
        roster
            .abort_receipt(target, task_operation_id(), action(5))
            .is_none()
    );
    assert!(roster.abort_receipt(target, id, action(6)).is_none());
}
