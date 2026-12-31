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
use futures::FutureExt;
use novarocks_attempt::{
    failure::{HostFailureKind, HostFailureRef},
    input::{LocalDispatchResult, OperationReplyResult, WithdrawalOutcome},
    operation::{CoordinatorAction, coordinator_action},
    port_projection::{owner_failure, project_failure},
};
use novarocks_coordination::closing::CleanupRequest;
use novarocks_coordination::closing::resend::NodeResult;
use novarocks_coordination::closing::resend::run;
use novarocks_coordination::intent::{AckPayload, OperationAcknowledgement};
use novarocks_coordination::send::job::{PreparationFailure, preparation_failed};
use novarocks_coordination_types::OperationDispatchResult;
use novarocks_coordination_types::QueryFailureReason;
use novarocks_coordinator_rpc::transport::{ApplyEvent, ChannelAcquisitionError};
use novarocks_coordinator_rpc::wire::{self, SentOperation};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, OperationOutcome, failure::FailureProjection,
    testkit::task_operation_id,
};
use novarocks_query::statement_error::StatementError;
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
        StatementError::Released,
        StatementError::Closed,
        StatementError::NotReady,
        StatementError::Cancelled(novarocks_query_admission::CancellationReason::Requested),
        StatementError::Conflict,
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
            if error == StatementError::Conflict {
                assert!(observation.reply.host_failure().is_none());
            } else {
                let original = observation.reply.host_failure().unwrap();
                assert_eq!(original.kind, HostFailureKind::Workload);
                assert_eq!(original.original, HostFailureRef(positive(effect.get())));
                assert_eq!(
                    failures.project_failure(original.original).unwrap(),
                    novarocks_coordination::intent::workload_failure(&error)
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
        novarocks_execution_types::testkit::protocol_retention(),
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
        preparation_failed(
            &batch,
            &report,
            novarocks_coordinator_rpc::send::channel_failure(error),
        );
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

#[tokio::test]
async fn a_connection_lost_after_selection_resends_the_original_operations() {
    let (mut core, effect, dispatch, requests, payloads) = creation();
    let target = node(&dispatch);
    let batch = PreparedSendBatch::resolve(effect, &dispatch, &requests, &payloads).unwrap();
    let mut peer = Loopback::start().await;
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut env = env(&peer, target, &runtime);
    let method = wire::apply_method(false);
    let client = env.client.clone();
    // Dial every pooled connection, so that the job selects one of these.
    let mut pool = Vec::new();
    for _ in 0..16 {
        let (_, acquired) = client
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        pool.push(acquired);
    }
    // Another send on the same connection observes its loss while this one
    // encodes its request.
    env.client.observe = Some(Arc::new(move |event| match event {
        ApplyEvent::Encode => {
            for acquired in &pool {
                client.invalidate_channel_if_current(method, acquired);
                assert!(acquired.is_retired());
            }
        }
        ApplyEvent::Submitted => panic!("a lost connection cannot carry the request"),
        _ => {}
    }));
    let mut roster = roster(target, env.clock.clone());
    let (mut state, job, mut rx) = bind(batch, &mut roster, env);
    job.run().await;
    assert!(peer.applied_requests().is_empty());
    let mut failures = SendFailures::default();
    let mut facts = Vec::new();
    while let Ok(report) = rx.try_recv() {
        facts.extend(state.settle(report, &mut failures));
    }
    assert!(state.complete());
    assert!(matches!(
        facts.as_slice(),
        [ExecutorFact::Withdrawn { effect: sent, outcome: WithdrawalOutcome::DefinitelyUnsent }]
            if *sent == effect
    ));
    for fact in facts {
        core.apply(MonotonicInstant::ORIGIN, AttemptInput::Executor(fact))
            .unwrap();
    }
    let settled = core.drive(MonotonicInstant::ORIGIN).unwrap();
    assert!(matches!(settled.round_result, None | Some(Ok(()))));
    let step = core.drive(core.next_deadline().unwrap()).unwrap();
    assert!(matches!(step.round_result, None | Some(Ok(()))));
    let resent = step
        .effects
        .iter()
        .find_map(|effect| match &effect.body {
            EffectBody::SendBatch { batch } => Some(batch),
            _ => None,
        })
        .expect("the original operations are sent again");
    let ids = |batch: &DispatchBatch| {
        batch
            .operations
            .iter()
            .map(|op| (op.operation_id(), op.kind()))
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(resent), ids(&dispatch));
    assert_eq!(resent.deadline, dispatch.deadline);
    shutdown(&mut peer, &mut runtime).await;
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
        assert!(
            !step
                .effects
                .iter()
                .any(|e| matches!(&e.body, EffectBody::SendBatch { .. }))
        );
        use novarocks_coordination_types::{
            AttemptConvergenceMode, LogicalToAttempt, LogicalToAttemptBody,
        };
        let now = MonotonicInstant::ORIGIN;
        core.apply(
            now,
            AttemptInput::Port(LogicalToAttempt {
                activation: AttemptActivationIdentity::from_parts(
                    92,
                    target.query_execution_id(),
                    1,
                ),
                body: LogicalToAttemptBody::BeginConvergence {
                    mode: AttemptConvergenceMode::Cleanup,
                    remote_deadline: now.saturating_add(std::time::Duration::from_secs(1)),
                },
            }),
        )
        .unwrap();
        let closing = core.drive(now).unwrap();
        assert!(closing.effects.iter().any(|e|matches!(&e.body,EffectBody::SendBatch{batch} if matches!(batch.items(),[ProtocolIntent::AbortNodeExecution(r)] if r.node_execution()==target))));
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
            novarocks_execution_types::testkit::protocol_retention(),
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

fn paired_batches() -> (NodeExecutionRef, [PreparedSendBatch; 2]) {
    use crate::task_execution::creation::tests::paired_creation_seeds;
    use novarocks_attempt::effect::TaskDomainIntent;
    use novarocks_coordination::creation::PricedTaskCreation;
    use novarocks_execution_types::ExchangeEdgeId;
    let pair = paired_creation_seeds();
    let target = pair[0].node_execution();
    let (headers, requests) = header_material(target);
    let envelope = |kind| OperationEnvelope::with_default_wait(task_operation_id(), kind);
    let mut creates = vec![ProtocolIntent::CreationHeader {
        envelope: envelope(OperationKind::CreationHeader),
        node_execution: target,
        material: headers[&target].material,
    }];
    let mut updates = Vec::new();
    let mut payloads = BTreeMap::new();
    for (i, seed) in pair.into_iter().enumerate() {
        let identity = seed.identity();
        let creation = PayloadRef(positive(10 + i as u64));
        let request = envelope(OperationKind::CreateTask);
        let (_, original) = PricedTaskCreation::quote(seed, creation, request.max_wait()).unwrap();
        payloads.insert(creation, original);
        creates.push(ProtocolIntent::CreateTask {
            envelope: request,
            identity,
            creation,
        });
        updates.push(ProtocolIntent::UpdateTask {
            envelope: envelope(OperationKind::UpdateTask),
            identity,
            domain: Arc::new(TaskDomainIntent::OpenExchangeEdges {
                edges: vec![ExchangeEdgeId::new(1).unwrap()],
            }),
        });
    }
    let payloads = SendPayloads::new(payloads);
    (
        target,
        [creates, updates].map(|ops| {
            PreparedSendBatch::resolve(action(1), &batch(ops), &requests, &payloads).unwrap()
        }),
    )
}

fn accepted(sent: &SentOperation) -> novarocks_proto::novarocks::TaskOperationReceipt {
    use novarocks_execution_types::{
        CreateTaskReceipt, ExchangeEdgeId, NodeExecutionReceipt, NodeExecutionState,
        TaskDomainReceipt, TaskStatus, UpdateTaskReceipt, operation::OperationResult,
    };
    use novarocks_proto::novarocks::task_operation_verdict::Ack;
    use novarocks_rpc_codec::operation as codec;
    use wire::AckAddress;
    let ack = match (sent.kind, sent.address) {
        (OperationKind::CreationHeader, AckAddress::NodeExecution(node)) => Ack::NodeExecution(
            codec::encode_node_execution_ack(&NodeExecutionReceipt::new(
                node,
                NodeExecutionState::Active,
            ))
            .unwrap(),
        ),
        (OperationKind::CreateTask, AckAddress::Task(task)) => Ack::CreateTask(
            codec::encode_create_task_ack(&CreateTaskReceipt::new(task, TaskStatus::created(task))),
        ),
        (OperationKind::UpdateTask, AckAddress::Task(task)) => Ack::UpdateTask(
            codec::encode_update_task_ack(&UpdateTaskReceipt::new(
                task,
                TaskDomainReceipt::OpenExchangeEdges {
                    opened: vec![ExchangeEdgeId::new(1).unwrap()],
                },
            ))
            .unwrap(),
        ),
        _ => unreachable!(),
    };
    codec::encode_receipt(
        sent.operation_id,
        OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: Some(ack),
        },
    )
}

#[tokio::test]
async fn a_send_reports_each_operation_once() {
    use novarocks_coordination::send::settlement::AcceptedReceipts;
    use novarocks_proto::novarocks::ApplyTaskOperationsResponse;
    enum Response {
        Full,
        Partial,
        Disconnect,
        Timeout,
        Panic,
    }
    for response in [
        Response::Full,
        Response::Partial,
        Response::Disconnect,
        Response::Timeout,
        Response::Panic,
    ] {
        let (target, batches) = paired_batches();
        for batch in batches {
            let expected = batch.operations.clone();
            let generation = batch.generation;
            let mut roster = roster(
                target,
                Arc::new(crate::task_execution::clock::ManualClock::new()),
            );
            let (mut state, mut failures, facts) = if matches!(response, Response::Panic) {
                let mut peer = Loopback::start().await;
                let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
                let result = panicked_send(
                    batch,
                    &mut roster,
                    env(&peer, target, &runtime),
                    PanicAt::AfterSubmission,
                )
                .await;
                shutdown(&mut peer, &mut runtime).await;
                result
            } else {
                let (mut state, reporter, mut rx) = scripted(&batch, &mut roster);
                let sent: Vec<_> = batch
                    .materialize()
                    .unwrap()
                    .iter()
                    .map(SentOperation::from)
                    .collect();
                match response {
                    Response::Full | Response::Partial => {
                        let mut replies = sent.iter().map(accepted);
                        let header_receipt = (sent[0].kind == OperationKind::CreationHeader)
                            .then(|| replies.next().unwrap());
                        let mut receipts: Vec<_> = replies.collect();
                        let partial = matches!(response, Response::Partial);
                        if partial {
                            receipts.pop();
                        }
                        for projected in wire::project_apply_response(
                            &sent,
                            &ApplyTaskOperationsResponse {
                                header_receipt,
                                receipts,
                            },
                        ) {
                            assert_eq!(projected.reply_contract_violation, partial);
                            reporter.result(SendOutcome::Operation {
                                acknowledgement: projected.acknowledgement,
                                violation: projected.reply_contract_violation,
                            });
                        }
                    }
                    Response::Disconnect | Response::Timeout => {
                        let status = if matches!(response, Response::Timeout) {
                            tonic::Status::deadline_exceeded("deadline")
                        } else {
                            tonic::Status::unavailable("disconnect")
                        };
                        let mut pending = AcceptedReceipts::new(sent, &reporter);
                        pending.uniform(novarocks_coordinator_rpc::apply::apply_status_for_test(
                            &status,
                        ));
                        assert_eq!(pending.len(), 0);
                    }
                    Response::Panic => unreachable!(),
                }
                let mut failures = SendFailures::default();
                let mut facts = Vec::new();
                while let Ok(report) = rx.try_recv() {
                    facts.extend(state.settle(report, &mut failures));
                }
                (state, failures, facts)
            };
            assert!(state.complete());
            assert!(state.missing(&mut failures, owner_failure()).is_empty());
            let received: Vec<_> = facts
                .iter()
                .map(|fact| {
                    let ExecutorFact::Operation(op) = fact else {
                        panic!("missing operation report")
                    };
                    assert_eq!(op.generation, generation);
                    (op.reply.operation_id, op.reply.kind)
                })
                .collect();
            assert_eq!(received.as_slice(), expected.as_ref());
        }
    }
}

#[test]
fn a_rejected_header_precedes_its_own_create_refusals_and_a_contradiction_invalidates_the_batch() {
    use novarocks_execution_types::operation::OperationResult;
    use novarocks_proto::novarocks::ApplyTaskOperationsResponse;
    use novarocks_rpc_codec::operation::encode_receipt;
    let refusal = |op: &SentOperation, outcome| {
        encode_receipt(
            op.operation_id,
            OperationResult::Verdict {
                outcome,
                detail: None,
                acknowledgement: None,
            },
        )
    };
    for contradiction in [false, true] {
        let (target, [batch, _]) = paired_batches();
        let mut roster = roster(
            target,
            Arc::new(crate::task_execution::clock::ManualClock::new()),
        );
        let (mut state, reporter, mut rx) = scripted(&batch, &mut roster);
        let generation = batch.generation;
        let sent: Vec<_> = batch
            .materialize()
            .unwrap()
            .iter()
            .map(SentOperation::from)
            .collect();
        let mut response = ApplyTaskOperationsResponse {
            header_receipt: Some(refusal(
                &sent[0],
                OperationOutcome::NodeExecutionTerminalReceipt,
            )),
            receipts: sent[1..]
                .iter()
                .map(|op| refusal(op, OperationOutcome::NodeExecutionNotEstablished))
                .collect(),
        };
        if contradiction {
            response.receipts[1] = accepted(&sent[2]);
        }
        for projected in wire::project_apply_response(&sent, &response) {
            reporter.result(SendOutcome::Operation {
                acknowledgement: projected.acknowledgement,
                violation: projected.reply_contract_violation,
            });
        }
        let mut failures = SendFailures::default();
        for (index, op) in sent.iter().enumerate() {
            let Some(ExecutorFact::Operation(fact)) =
                state.settle(rx.try_recv().unwrap(), &mut failures)
            else {
                panic!("missing original receipt")
            };
            assert_eq!(fact.generation, generation);
            assert_eq!(fact.reply.operation_id, op.operation_id);
            assert_eq!(fact.reply_contract_violation, contradiction);
            if !contradiction {
                assert_eq!(
                    fact.reply.worker_outcome(),
                    Some(if index == 0 {
                        OperationOutcome::NodeExecutionTerminalReceipt
                    } else {
                        OperationOutcome::NodeExecutionNotEstablished
                    })
                );
            }
        }
        assert!(state.complete() && rx.try_recv().is_err());
    }
}
