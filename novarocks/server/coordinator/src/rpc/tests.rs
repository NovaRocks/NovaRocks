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

mod late_abort;
mod send_progress;
use crate::rpc::transport::ApplyEvent;
use crate::rpc::{data_runtime::CoordinatorDataRuntime, transport::Client};

mod ordinary_mass;

use crate::{
    rpc::task_transport::tests::Loopback,
    task_execution::{
        closing::resend::{self, NodeResult},
        creation::{PricedTaskCreation, tests::original_creation_seed},
        send::{
            FrozenSendRequests, PreparedSendBatch, SendPayloads,
            report::{SendFailures, SendOutcome, SendState},
            tests::{action, batch, bind, env, record_header, roster, shutdown},
        },
    },
};
use novarocks_attempt::{
    effect::OperationIntent as ProtocolIntent, input::ExecutorFact,
    operation::OperationDispatchResult as PassiveDispatch, start::PayloadRef,
};
use novarocks_coordination_types::{AttemptActivationIdentity, logical_port::WorkerClosure};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, AttemptId, NodeExecutionRef, OperationEnvelope, OperationKind,
    OperationOutcome, QueryExecutionId, QueryId,
};
use novarocks_rpc_codec::{TransportBudget, rpc::RpcMethod};
use std::{
    future::poll_fn,
    num::NonZeroU64,
    sync::{Arc, Mutex, OnceLock},
    task::{Context, Waker},
    time::Duration,
};
use tokio::runtime::Handle;

#[tokio::test]
async fn normal_close_receives_original_fence_on_the_control_channel() {
    run_send(SendMode::NormalClose, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn writer_control_withdraws_without_an_ordinary_reservation() {
    run_send(SendMode::Withdraw, None).await;
}

#[tokio::test]
async fn writer_control_delivers_the_original_receipt_without_an_apply_row() {
    run_send(SendMode::Send, None).await;
}

#[tokio::test]
async fn writer_identity_mismatch_retires_only_the_replying_channel_generation() {
    for replace_pending_channel in [false, true] {
        run_send(
            SendMode::IdentityMismatch {
                replace_pending_channel,
            },
            None,
        )
        .await;
    }
}

#[tokio::test(flavor = "current_thread")]
async fn send_wakes_when_its_first_warm_sdk_wait_is_retired() {
    run_send(SendMode::RetireWarmPreparation, None).await;
}

#[tokio::test]
async fn failed_attempt_replays_only_its_original_release_and_skips_a_confirmed_close() {
    use novarocks_execution_types::OperationOutcome;
    for verdict in [
        OperationOutcome::Accepted,
        OperationOutcome::NodeExecutionTerminalReceipt,
    ] {
        run_send(SendMode::NormalClose, Some(verdict)).await;
    }
    run_send(SendMode::UnusedRelease, Some(OperationOutcome::Accepted)).await;
    run_send(SendMode::Closed, Some(OperationOutcome::Accepted)).await;
}

#[tokio::test]
async fn send_failure_after_control_exit_keeps_the_original_node_execution() {
    run_send(
        SendMode::Send,
        Some(novarocks_execution_types::OperationOutcome::Accepted),
    )
    .await;
}

#[tokio::test]
async fn send_failure_retains_worker_owner_failure_and_unknown_residual() {
    run_send(
        SendMode::Send,
        Some(novarocks_execution_types::OperationOutcome::OwnerFailed),
    )
    .await;
}

#[tokio::test]
async fn writer_release_retires_preflight_without_starting_a_send() {
    run_send(SendMode::Release, None).await;
}

#[tokio::test]
async fn control_replay_preserves_the_same_rpc_and_retires_both_sends() {
    run_send(SendMode::Replay, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn writer_withdraws_a_fresh_replay_after_job_handoff_and_before_send_start() {
    run_send(SendMode::WithdrawReplay, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn writer_replays_the_same_create_and_releases_exact_payload() {
    run_send(SendMode::CreateReplay, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn late_owner_failed_abort_withdraws_the_original_control_replay() {
    run_send(SendMode::LateOwnerFailed, None).await;
}

#[tokio::test(flavor = "current_thread")]
async fn late_terminal_abort_withdraws_the_original_control_replay() {
    run_send(SendMode::LateTerminal, None).await;
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum SendMode {
    Closed,
    UnusedRelease,
    NormalClose,
    Send,
    IdentityMismatch { replace_pending_channel: bool },
    RetireWarmPreparation,
    Replay,
    CreateReplay,
    LateOwnerFailed,
    LateTerminal,
    WithdrawReplay,
    Withdraw,
    WithdrawAt(ApplyEvent),
    Release,
}

async fn run_send(
    mode: SendMode,
    failure_verdict: Option<novarocks_execution_types::OperationOutcome>,
) {
    run_send_on(mode, failure_verdict, None).await
}

async fn run_send_on(
    mode: SendMode,
    failure_verdict: Option<novarocks_execution_types::OperationOutcome>,
    isolated: Option<&send_progress::Isolated>,
) {
    let late_verdict = match mode {
        SendMode::LateOwnerFailed => Some(OperationOutcome::OwnerFailed),
        SendMode::LateTerminal => Some(OperationOutcome::NodeExecutionTerminalReceipt),
        _ => None,
    };
    let withdraw_replay = mode == SendMode::WithdrawReplay || late_verdict.is_some();
    let create_replay = mode == SendMode::CreateReplay;
    let replay = mode == SendMode::Replay || withdraw_replay || create_replay;
    let retire_warm_preparation = mode == SendMode::RetireWarmPreparation;
    let fail_core = failure_verdict.is_some();
    let closed = mode == SendMode::Closed;
    let lost_reply = fail_core && !closed;
    let identity_mismatch = match mode {
        SendMode::IdentityMismatch {
            replace_pending_channel,
        } => Some(replace_pending_channel),
        _ => None,
    };
    let expected_receipt = if identity_mismatch.is_some() {
        OperationOutcome::IdentityMismatch
    } else {
        OperationOutcome::Accepted
    };
    let unused_release = mode == SendMode::UnusedRelease;
    let normal_close = mode == SendMode::NormalClose || unused_release;
    let cut = match mode {
        SendMode::UnusedRelease => Some(ApplyEvent::Ready),
        SendMode::WithdrawAt(stage) => Some(stage),
        _ => None,
    };
    let stopped = matches!(cut, Some(ApplyEvent::Waiting | ApplyEvent::Ready));
    let sends = closed
        || normal_close
        || cut.is_some()
        || mode == SendMode::Send
        || replay
        || identity_mismatch.is_some()
        || retire_warm_preparation;
    let withdraw = mode == SendMode::Withdraw;
    let release = mode == SendMode::Release;
    let mut peer = Some(Loopback::start().await);
    let creation_seed = create_replay.then(original_creation_seed);
    let frozen = late_verdict.map(|_| crate::task_execution::tests::start());
    let frozen_node_execution = frozen
        .as_ref()
        .map(|start| *start.plan.headers.keys().next().unwrap());
    let backend = creation_seed
        .as_ref()
        .map(|seed| seed.identity().worker_process_id())
        .or_else(|| frozen_node_execution.map(NodeExecutionRef::worker_process_id))
        .unwrap_or_else(novarocks_cluster_types::testkit::worker_process_id);
    let peer_endpoint = peer.as_ref().map(|peer| {
        if create_replay {
            peer.descriptor(backend).endpoint().clone()
        } else {
            peer.control_endpoint.clone()
        }
    });
    let handle = isolated.map_or_else(Handle::current, |role| role.data.clone());
    let mut runtime = match isolated {
        None => CoordinatorDataRuntime::new(handle.clone()),
        Some(role) => CoordinatorDataRuntime::new_with_executors(
            handle.clone(),
            role.control.clone(),
            TransportBudget::DEFAULT,
        ),
    };
    let held_mismatch = if let Some(replace_pending_channel) = identity_mismatch {
        let method = RpcMethod::ApplyTaskControlOperations;
        let client = Client::for_endpoint(
            peer_endpoint.as_ref().unwrap().rpc_endpoint().clone(),
            method.contract().endpoint,
            backend,
            runtime.clone(),
        );
        // The lifecycle lane has one slot, so the original physical send must
        // borrow this exact warm generation.
        let (_, original) = client
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        let release = Arc::new(tokio::sync::Notify::new());
        peer.as_ref()
            .unwrap()
            .reject_identity_mismatch_after(release.clone());
        Some((replace_pending_channel, client, method, original, release))
    } else {
        None
    };
    let warm_preparation = if retire_warm_preparation {
        let method = RpcMethod::ApplyTaskControlOperations;
        let client = Client::for_endpoint(
            peer_endpoint.as_ref().unwrap().rpc_endpoint().clone(),
            method.contract().endpoint,
            backend,
            runtime.clone(),
        );
        let (_, original) = client
            .grpc_with_channel_identity_for_test(method)
            .await
            .unwrap();
        let sdk_positions = novarocks_rpc_transport::rpc_lane::TONIC_PENDING_PER_CONNECTION;
        assert!(sdk_positions < original.channel_for_test().stream_limit());
        let mut held = Vec::with_capacity(sdk_positions);
        for _ in 0..sdk_positions {
            let selected = original.channel_for_test().select_local_call();
            held.push(
                tokio::time::timeout(
                    Duration::from_secs(2),
                    poll_fn(|cx| selected.try_reserve(cx)),
                )
                .await
                .expect("each original SDK position is available")
                .unwrap(),
            );
        }
        assert_eq!(
            original.channel_for_test().available_streams(),
            original.channel_for_test().stream_limit() - sdk_positions
        );
        let mut selected = original.channel_for_test().select_local_call();
        assert!(
            selected
                .poll_sdk_ready(&mut Context::from_waker(Waker::noop()))
                .is_pending(),
            "the exact original Tonic Buffer is full"
        );
        drop(selected);
        Some((client, method, original, held))
    } else {
        None
    };
    let node_execution = creation_seed
        .as_ref()
        .map(|seed| seed.node_execution())
        .or(frozen_node_execution)
        .unwrap_or_else(|| {
            NodeExecutionRef::new(
                QueryExecutionId::new(QueryId::new(0x7a5c, 6), AttemptId::new(1).unwrap()).unwrap(),
                novarocks_cluster_types::testkit::coordinator_process_id(),
                backend,
            )
        });
    let execution = node_execution.query_execution_id();
    let activation = AttemptActivationIdentity::from_parts(1, execution, 1);
    if let Some(peer) = &peer {
        if replay || (lost_reply && !unused_release) {
            peer.expect_transport_unknown();
        }
        if lost_reply {
            match failure_verdict.unwrap() {
                OperationOutcome::Accepted if normal_close => peer.accept_release(node_execution),
                OperationOutcome::NodeExecutionTerminalReceipt if normal_close => {
                    peer.terminal_release(node_execution)
                }
                OperationOutcome::Accepted => peer.accept_abort(node_execution),
                OperationOutcome::OwnerFailed => peer.fail_abort_owner(),
                other => panic!("unsupported fixture failure verdict {other:?}"),
            }
        } else if let Some(seed) = creation_seed.as_ref() {
            peer.accept_create(seed.identity());
        } else if normal_close {
            peer.accept_release(node_execution);
        } else if sends
            && !withdraw_replay
            && identity_mismatch.is_none()
            && !stopped
            && !retire_warm_preparation
        {
            peer.accept_abort(node_execution);
        }
    }
    let payload = PayloadRef(NonZeroU64::MIN);
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let creation = creation_seed.map(|seed| {
        PricedTaskCreation::quote(
            seed,
            payload,
            OperationEnvelope::with_default_wait(operation, OperationKind::CreateTask).max_wait(),
        )
        .unwrap()
    });
    let creation_task = creation
        .as_ref()
        .map(|(_, original)| original.seed.identity());
    let abort_request = AbortNodeExecution::new(operation, node_execution, AbortCause::QueryFailed);
    let mut late_core =
        frozen.map(|start| late_abort::LateAbortCore::new(start, activation, abort_request));
    let protocol = if normal_close {
        ProtocolIntent::ReleaseNodeExecution(novarocks_execution_types::ReleaseNodeExecution::new(
            operation,
            node_execution,
        ))
    } else if let Some((_, original)) = &creation {
        ProtocolIntent::CreateTask {
            envelope: OperationEnvelope::with_default_wait(operation, OperationKind::CreateTask),
            identity: original.seed.identity(),
            creation: payload,
        }
    } else {
        ProtocolIntent::AbortNodeExecution(abort_request)
    };
    let control = protocol.requires_control_progress();

    let peer = peer.as_mut().unwrap();
    let environment = env(peer, node_execution, &runtime);
    let mut roster = roster(node_execution, environment.clock.clone());
    if fail_core {
        record_header(&mut roster, node_execution);
    }
    let mut payloads = SendPayloads::new(
        creation
            .into_iter()
            .map(|(_, original)| (payload, original))
            .collect(),
    );
    let dispatch = batch(vec![protocol]);
    let plan = |id| {
        PreparedSendBatch::resolve(id, &dispatch, &FrozenSendRequests::default(), &payloads)
            .unwrap()
    };
    let first = late_core
        .as_mut()
        .map_or_else(|| action(1), |core| core.begin(1).id);
    let mut first_environment = environment.clone();
    let original = Arc::new(OnceLock::<Arc<SendState>>::new());
    let stages = Arc::new(Mutex::new(Vec::new()));
    if let Some(stage) = cut {
        let observed = stages.clone();
        let handoff = original.clone();
        first_environment.client.observe = Some(Arc::new(move |event| {
            let mut events = observed.lock().unwrap();
            if event == stage && !events.contains(&event) {
                assert_eq!(handoff.get().unwrap().withdraw(), stopped);
            }
            events.push(event);
        }));
    }
    let (state, mut job, mut results) = bind(plan(first), &mut roster, first_environment);
    if release {
        let fact = job.cancel_before_launch(state);
        assert!(matches!(fact, ExecutorFact::Withdrawn{effect,..} if effect==first));
        drop(job);
        assert!(results.try_recv().is_err());
        assert!(peer.applied_requests().is_empty());
        shutdown(peer, &mut runtime).await;
        return;
    }
    let state = Arc::new(state);
    assert!(original.set(state.clone()).is_ok());
    if withdraw {
        assert!(state.withdraw());
    }
    let running = tokio::spawn(job.run());
    let mismatch_channels =
        if let Some((replace_pending_channel, client, method, original, release)) = held_mismatch {
            tokio::time::timeout(Duration::from_secs(3), async {
                while peer.applied_requests().is_empty() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("the original send started the RPC on the warm generation");
            assert!(!original.is_retired());
            let replacement = if replace_pending_channel {
                assert!(client.invalidate_channel_if_current(method, &original));
                let (_, replacement) = client
                    .grpc_with_channel_identity_for_test(method)
                    .await
                    .unwrap();
                assert_eq!(original.slot(), replacement.slot());
                Some(replacement)
            } else {
                None
            };
            release.notify_one();
            Some((original, replacement))
        } else {
            None
        };
    if let Some((client, method, original, held)) = &warm_preparation {
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::task::yield_now().await;
            assert!(!running.is_finished());
        })
        .await
        .expect("control handoff independent of SDK pressure");
        tokio::task::yield_now().await;
        assert_eq!(
            held.len(),
            original.channel_for_test().stream_limit()
                - original.channel_for_test().available_streams()
        );
        assert!(peer.applied_requests().is_empty());
        assert!(client.invalidate_channel_if_current(*method, original));
        assert!(original.is_retired());
    }

    tokio::time::timeout(Duration::from_secs(4), running)
        .await
        .unwrap()
        .unwrap();
    drop(warm_preparation);
    drop(original);
    let mut state = Arc::into_inner(state).expect("only the test still owns the completed send");
    let mut failures = SendFailures::default();
    let mut facts = Vec::new();
    let mut receipt = None;
    while let Ok(report) = results.try_recv() {
        if let SendOutcome::Operation {
            acknowledgement, ..
        } = &report.outcome
        {
            assert!(receipt.replace(acknowledgement.clone()).is_none());
        }
        facts.extend(state.settle(report, &mut failures));
    }
    assert!(state.complete());
    if let Some((original, replacement)) = mismatch_channels {
        assert!(original.is_retired());
        let current = runtime.cached_channel_for_test(original.slot());
        if let Some(replacement) = replacement {
            assert!(current.unwrap().same_generation_for_test(&replacement));
        } else {
            assert!(current.is_none());
        }
    }
    let expected_requests = usize::from(sends && !retire_warm_preparation && !stopped);
    if expected_requests == 0 {
        assert!(matches!(facts.as_slice(),[ExecutorFact::Withdrawn{effect,..}] if *effect==first));
        assert!(receipt.is_none());
    } else {
        assert!(
            matches!(facts.as_slice(),[ExecutorFact::SendStarted{effect,..}, ExecutorFact::Operation(observation)] if *effect==first && observation.generation==first)
        );
        let ack = receipt.unwrap();
        assert_eq!(ack.operation_id(), operation);
        if lost_reply || replay {
            assert_eq!(
                ack.dispatch_result(),
                crate::task_execution::operation::OperationDispatchResult::TransportUnknown
            );
        } else {
            assert_eq!(ack.worker_outcome(), Some(expected_receipt));
            if normal_close {
                assert!(
                    matches!(ack.payload(),crate::task_execution::intent::AckPayload::NodeExecution(receipt) if receipt.node_execution()==node_execution && receipt.state()==novarocks_execution_types::NodeExecutionState::Releasing)
                );
            }
        }
    }
    if let Some(stage) = cut {
        let actual = stages.lock().unwrap();
        assert!(actual.contains(&stage));
        let count = |event| actual.iter().filter(|e| **e == event).count();
        assert_eq!(
            count(ApplyEvent::Ready),
            usize::from(stage != ApplyEvent::Waiting)
        );
        for event in [
            ApplyEvent::Materialize,
            ApplyEvent::Encode,
            ApplyEvent::Submitted,
        ] {
            assert_eq!(count(event), expected_requests);
        }
    }
    assert_eq!(peer.applied_requests().len(), expected_requests);
    assert_eq!(
        peer.control_requests(),
        expected_requests * usize::from(control)
    );

    if replay {
        let lifetime =
            creation_task.map(|_| payloads.frozen_for_test(payload).weak_original_lifetimes());
        let next = if let Some(core) = &mut late_core {
            let mut facts = facts.into_iter();
            core.observe_first(facts.next().unwrap(), facts.next().unwrap(), first);
            core.begin(2).id
        } else {
            action(4)
        };
        assert_ne!(first, next);
        let (mut replay, job, mut rx) = bind(plan(next), &mut roster, environment.clone());
        if withdraw_replay {
            if let Some(core) = &mut late_core {
                core.resolve_older(first, next, late_verdict.unwrap());
            }
            assert!(replay.withdraw());
        }
        tokio::spawn(job.run()).await.unwrap();
        let mut facts = Vec::new();
        while let Ok(report) = rx.try_recv() {
            facts.extend(replay.settle(report, &mut failures));
        }
        assert!(replay.complete());
        let requests = peer.applied_requests();
        if withdraw_replay {
            assert!(
                matches!(facts.as_slice(),[ExecutorFact::Withdrawn{effect,..}] if *effect==next)
            );
            assert_eq!(requests.len(), 1);
        } else {
            assert!(
                matches!(facts.as_slice(),[ExecutorFact::SendStarted{effect,..},ExecutorFact::Operation(observed)] if *effect==next && observed.generation==next && observed.reply.operation_id()==operation && observed.reply.worker_outcome()==Some(OperationOutcome::Accepted))
            );
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0], requests[1]);
        }
        if let Some((body, parts)) = lifetime {
            let (other_body, other_parts) =
                payloads.frozen_for_test(payload).weak_original_lifetimes();
            assert!(body.ptr_eq(&other_body) && parts.ptr_eq(&other_parts));
            assert!(body.strong_count() > 0 && parts.strong_count() > 0);
            drop(payloads.take(creation_task.unwrap(), payload).unwrap());
            assert_eq!((body.strong_count(), parts.strong_count()), (0, 0));
        }
    }
    if let Some(verdict) = failure_verdict {
        if isolated.is_some_and(|role| !role.warm) {
            let method = RpcMethod::ApplyTaskControlOperations;
            let client = &environment.client;
            let (_, channel) = client
                .grpc_with_channel_identity_for_test(method)
                .await
                .unwrap();
            assert!(client.invalidate_channel_if_current(method, &channel));
        }
        let mut pending = roster.transfer();
        if closed {
            assert!(pending.is_empty());
            assert_eq!(peer.control_requests(), 1);
        } else {
            assert_eq!(pending.len(), 1);
            let pending = pending.pop().unwrap();
            let original = pending.request;
            assert_eq!(original.node_execution(), node_execution);
            assert_eq!(original.envelope().operation_id(), operation);
            let outcome = resend::run(pending, environment).await;
            match (outcome, verdict) {
                (
                    NodeResult::Confirmed(WorkerClosure::Aborting(AbortCause::QueryFailed)),
                    OperationOutcome::Accepted,
                ) if !normal_close => {}
                (NodeResult::Confirmed(WorkerClosure::Releasing), OperationOutcome::Accepted)
                    if normal_close => {}
                (
                    NodeResult::Confirmed(WorkerClosure::TerminalRetained(None)),
                    OperationOutcome::NodeExecutionTerminalReceipt,
                ) => {}
                (NodeResult::Unconfirmed(residual), OperationOutcome::OwnerFailed) => {
                    assert_eq!(residual.node_execution(), node_execution)
                }
                _ => panic!("unexpected supervised closure"),
            }
            assert_eq!(peer.control_requests(), if unused_release { 1 } else { 2 });
        }
    }
    shutdown(peer, &mut runtime).await;
}
