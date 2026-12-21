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

//! Inspect the private pool generation, stream position and exact Tonic handoff.

use super::super::{RpcEndpoint, RpcEndpointDomain, RpcLane, RpcLaneChannel, WorkerCalls};
use super::*;
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_rpc_transport::rpc_lane::coordinator_lane_connections;
use std::time::Duration;

const SHORT: RpcMethod = RpcMethod::GetFinalTaskInfo;
const FILTER: RpcMethod = RpcMethod::FetchTaskDynamicFilters;
const LONG: RpcMethod = RpcMethod::SubscribeTaskStatus;

fn client(runtime: &WorkerCalls, address: std::net::SocketAddr) -> Client {
    Client::for_endpoint(
        RpcEndpoint::from_socket_addr(address),
        RpcEndpointDomain::WorkerData,
        worker_process_id(),
        runtime.clone(),
    )
}

#[tokio::test]
async fn independent_dials_waiter_cancellation_and_one_physical_publication() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = client(&runtime, listener.local_addr().unwrap());
    let other_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = client(&runtime, other_listener.local_addr().unwrap());
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut blocked = Box::pin(second.ready_call(SHORT, deadline));
    let long_client = client(&runtime, other_listener.local_addr().unwrap());
    let mut long = Box::pin(long_client.ready_call(LONG, deadline));
    let mut initial = Box::pin(first.ready_call(SHORT, deadline));
    assert!(futures::poll!(&mut blocked).is_pending());
    assert!(futures::poll!(&mut long).is_pending());
    assert!(futures::poll!(&mut initial).is_pending());
    // No job runs on this current-thread executor until we yield. Every
    // original waiter already owns interest in its exact generation.
    for (client, method) in [(&first, SHORT), (&second, SHORT), (&long_client, LONG)] {
        let key = client.channel_key(method).unwrap();
        let slot = crate::data_runtime::RpcChannelSlot { key, index: 0 };
        assert!(runtime.reserve_test_dial(slot).unwrap().job.is_none());
    }
    let mut cancelled = Box::pin(first.ready_call(SHORT, deadline));
    let mut second_waiter = Box::pin(first.ready_call(FILTER, deadline));
    assert!(futures::poll!(&mut cancelled).is_pending());
    assert!(futures::poll!(&mut second_waiter).is_pending());
    drop(cancelled);
    let (_, published) = timeout_at(deadline, initial).await.unwrap().unwrap();
    let (socket, _) = timeout_at(deadline, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let (_, acquired) = second_waiter.await.unwrap();
    assert!(published.same_generation_for_test(&acquired));
    let (_, other_short) = timeout_at(deadline, blocked).await.unwrap().unwrap();
    let (_, other_long) = timeout_at(deadline, long).await.unwrap().unwrap();
    assert!(!other_short.same_generation_for_test(&other_long));
    let a = timeout_at(deadline, other_listener.accept())
        .await
        .unwrap()
        .unwrap();
    let b = timeout_at(deadline, other_listener.accept())
        .await
        .unwrap()
        .unwrap();
    assert!(futures::poll!(Box::pin(other_listener.accept())).is_pending());
    assert!(futures::poll!(Box::pin(listener.accept())).is_pending());
    drop((acquired, published, socket, a, b, other_short, other_long));
    runtime.close_rpc_outgoing().unwrap();
}

fn publish(client: &Client, method: RpcMethod, queue: usize) -> CachedRpcChannel {
    let runtime = &client.data_runtime;
    let slot = runtime
        .select_slot(&client.channel_key(method).unwrap())
        .unwrap();
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1")
        .buffer_size(queue)
        .connect_lazy();
    runtime
        .reserve_test_dial(slot)
        .unwrap()
        .publish(
            runtime,
            RpcLaneChannel::new(
                channel,
                RpcLane::Observation,
                Some(runtime.transport_admission()),
            ),
        )
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_waiting_subscription_observes_a_later_sibling_publication() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let client = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let key = client.channel_key(LONG).unwrap();
    let mut held = Vec::new();
    for _ in 1..coordinator_lane_connections(key.lane) {
        let lane = publish(&client, LONG, 128);
        for _ in 0..lane.channel().stream_limit() {
            held.push(
                lane.channel()
                    .select_local_call()
                    .reserve(LONG)
                    .await
                    .unwrap(),
            );
        }
    }
    let slot = runtime.select_slot(&key).unwrap();
    let initial = runtime.reserve_test_dial(slot).unwrap();
    assert!(initial.job.is_some());
    let mut opening = Box::pin(client.covered_subscription_for_test());
    assert!(futures::poll!(&mut opening).is_pending());
    let connection = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    let ready = initial
        .publish(
            &runtime,
            RpcLaneChannel::new(
                connection,
                RpcLane::Observation,
                Some(runtime.transport_admission()),
            ),
        )
        .unwrap();
    let (_, acquired) = timeout_at(Instant::now() + Duration::from_secs(1), opening)
        .await
        .unwrap()
        .unwrap();
    assert!(ready.same_generation_for_test(&acquired));
    drop(held);
    runtime.close_rpc_outgoing().unwrap();
}

#[tokio::test]
async fn every_long_slot_can_fill_and_release_a_non_primary_waiter() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let client = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let connections = coordinator_lane_connections(client.channel_key(LONG).unwrap().lane);
    let mut held = Vec::new();
    for _ in 0..connections {
        let lane = publish(&client, LONG, 128);
        for _ in 0..lane.channel().stream_limit() {
            held.push(
                lane.channel()
                    .select_local_call()
                    .reserve(LONG)
                    .await
                    .unwrap(),
            );
        }
    }
    let key = client.channel_key(LONG).unwrap();
    let expanding = runtime.open_subscription(key.clone()).unwrap();
    let crate::data_runtime::SubscriptionRoute::Dial(expansion, _) = expanding.route().unwrap()
    else {
        panic!("no free base position")
    };
    assert_eq!(expansion.wait.slot().index, connections);

    let mut opening = Box::pin(client.covered_subscription_for_test());
    assert!(futures::poll!(&mut opening).is_pending());

    let short = publish(&client, SHORT, 1);
    let deadline = Instant::now() + Duration::from_secs(5);
    for method in [SHORT, FILTER] {
        let (_, acquired) = client.ready_call(method, deadline).await.unwrap();
        assert!(short.same_generation_for_test(&acquired));
    }
    drop(held.pop());
    let (_, acquired) = timeout_at(deadline, opening).await.unwrap().unwrap();
    assert_eq!(acquired.slot().index, connections - 1);
    drop(expanding);
    drop(expansion.wait);
    expansion
        .job
        .unwrap()
        .finish(Err(ChannelAcquisitionError::retryable_network(
            "fixture dial refused",
        )));
    drop(held);
    for _ in 0..connections {
        let slot = runtime
            .select_slot(&client.channel_key(LONG).unwrap())
            .unwrap();
        let lane = runtime.cached_channel(&slot).unwrap();
        assert_eq!(
            lane.channel().available_streams(),
            lane.channel().stream_limit()
        );
    }
    runtime.close_rpc_outgoing().unwrap();
}

#[tokio::test(start_paused = true)]
async fn queue_expiry_cancellation_and_stale_ready_never_submit() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let client = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let short = publish(&client, SHORT, 1);
    let now = Instant::now();
    let deadline = now + Duration::from_secs(5);
    let (holder, _) = client.ready_call(SHORT, deadline).await.unwrap();
    let mut cancelled = Box::pin(client.ready_call(FILTER, deadline));
    let mut expires = Box::pin(client.ready_call(SHORT, now + Duration::from_secs(1)));
    assert!(futures::poll!(&mut cancelled).is_pending());
    assert!(futures::poll!(&mut expires).is_pending());
    drop(cancelled);
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(expires.await.is_err());
    drop(holder);
    for retire in [false, true] {
        let (call, acquired) = client.ready_call(SHORT, deadline).await.unwrap();
        assert!(short.same_generation_for_test(&acquired));
        if retire {
            assert!(runtime.invalidate_channel_if_current(&acquired));
        }
        let submitted = std::cell::Cell::new(false);
        let mut service = RpcSubmission {
            call,
            acquired,
            method: SHORT,
            deadline: Some(if retire { deadline } else { Instant::now() }),
            submitted: Some(|| submitted.set(true)),
        };
        let request = http::Request::builder()
            .uri(SHORT.contract().path)
            .body(tonic::body::empty_body())
            .unwrap();
        assert!(service.call(request).await.is_err());
        assert!(!submitted.get());
    }
    runtime.close_rpc_outgoing().unwrap();
    assert!(
        runtime
            .transport_admission()
            .coordinator_outgoing_snapshot()
            .unwrap()
            .is_drained()
    );
}

#[tokio::test(start_paused = true)]
async fn original_deadline_covers_shared_cold_dial_wait_and_cancellation() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let client = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let admission = runtime.transport_admission();
    let key = client.channel_key(SHORT).unwrap();
    let stock = runtime
        .reserve_test_dial(runtime.select_slot(&key).unwrap())
        .unwrap();
    let deadline = Instant::now() + Duration::from_millis(400);
    let mut first = Box::pin(client.ready_call(SHORT, deadline));
    assert!(futures::poll!(&mut first).is_pending());
    let mut second_waiter =
        Box::pin(client.ready_call(FILTER, deadline + Duration::from_millis(100)));
    assert!(futures::poll!(&mut second_waiter).is_pending());
    tokio::time::advance(Duration::from_millis(300)).await;
    assert!(futures::poll!(&mut first).is_pending());
    tokio::time::advance(Duration::from_millis(100)).await;
    assert!(first.await.is_err());
    assert!(futures::poll!(&mut second_waiter).is_pending());
    drop(second_waiter);
    assert_eq!(runtime.cached_connections(&key), 0);
    drop(stock);
    runtime.close_rpc_outgoing().unwrap();
    assert!(
        admission
            .coordinator_outgoing_snapshot()
            .unwrap()
            .is_drained()
    );
}

#[derive(Clone)]
struct DeadlineProbe(novarocks_rpc_trust::RpcServerAdmission);
impl tonic::server::NamedService for DeadlineProbe {
    const NAME: &'static str = "novarocks.WorkerService";
}

impl Service<http::Request<BoxBody>> for DeadlineProbe {
    type Response = http::Response<BoxBody>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<BoxBody>) -> Self::Future {
        let caller = self.0.admit_headers(request.headers()).unwrap();
        assert!(matches!(
            caller.process_identity(),
            Some(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(_))
        ));
        let mut response = tonic::Status::failed_precondition("probe").into_http();
        if request.uri().path() == LONG.contract().path {
            assert!(!request.headers().contains_key("grpc-timeout"));
        } else {
            response
                .headers_mut()
                .insert("x-peer-timeout", request.headers()["grpc-timeout"].clone());
        }
        std::future::ready(Ok(response))
    }
}

#[tokio::test]
async fn generated_short_reads_sign_and_forward_only_the_remaining_budget() {
    use novarocks_proto::novarocks::{FetchTaskDynamicFiltersRequest, GetFinalTaskInfoRequest};
    use novarocks_rpc_trust::RpcProcessIdentity;
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(&runtime, listener.local_addr().unwrap());
    let identity = novarocks_cluster_types::testkit::coordinator_process_id();
    runtime
        .rpc_trust()
        .bind_process_identity(RpcProcessIdentity::Coordinator(identity))
        .unwrap();
    let incoming = futures::stream::unfold(listener, |listener| async move {
        let socket = listener.accept().await.map(|(socket, _)| socket);
        Some((socket, listener))
    });
    let probe = DeadlineProbe(runtime.rpc_trust().server_admission());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let server = tonic::transport::Server::builder()
        .add_service(probe)
        .serve_with_incoming_shutdown(incoming, async move {
            let _ = stopped.await;
        });
    let reads = async {
        let deadline = Instant::now() + Duration::from_secs(20);
        for (method, budget_us) in [(SHORT, 17_000_000), (FILTER, 14_000_000)] {
            let mut grpc = client.grpc_for_short_read(method, deadline).await.unwrap();
            // Advance the same client clock after readiness, before Channel.call.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(3)).await;
            tokio::time::resume();
            let status = if method == SHORT {
                grpc.get_final_task_info(GetFinalTaskInfoRequest::default())
                    .await
                    .unwrap_err()
            } else {
                grpc.fetch_task_dynamic_filters(FetchTaskDynamicFiltersRequest::default())
                    .await
                    .unwrap_err()
            };
            assert_eq!(status.code(), tonic::Code::FailedPrecondition);
            let observed = status
                .metadata()
                .get("x-peer-timeout")
                .unwrap()
                .to_str()
                .unwrap();
            let us: u64 = observed.strip_suffix('u').unwrap().parse().unwrap();
            assert!(us > 0 && us <= budget_us, "{observed}");
        }
        let (mut subscription, _) = client
            .grpc_for_covered_subscription_until(deadline)
            .await
            .unwrap();
        let status = subscription
            .subscribe_task_status(
                novarocks_proto::novarocks::SubscribeTaskStatusRequest::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        drop(subscription);
        runtime.close_rpc_outgoing().unwrap();
        stop.send(()).unwrap();
    };
    let (_, result) = tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(reads, server)
    })
    .await
    .unwrap();
    result.unwrap();
}

#[tokio::test(start_paused = true)]
async fn opening_deadline_is_rechecked_after_ready_without_submitting() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let client = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let lane = publish(&client, LONG, 1);
    let deadline = Instant::now() + Duration::from_secs(1);
    let call = lane
        .channel()
        .select_local_call()
        .reserve(LONG)
        .await
        .unwrap();
    let submitted = std::cell::Cell::new(false);
    let mut service = RpcSubmission {
        call,
        acquired: lane,
        method: LONG,
        deadline: Some(deadline),
        submitted: Some(|| submitted.set(true)),
    };
    tokio::time::advance(Duration::from_secs(1)).await;
    let request = http::Request::builder()
        .uri(LONG.contract().path)
        .body(tonic::body::empty_body())
        .unwrap();
    assert!(service.call(request).await.is_err());
    assert!(!submitted.get());
    assert!(
        client
            .grpc_for_covered_subscription_until(deadline)
            .await
            .is_err()
    );
    runtime.close_rpc_outgoing().unwrap();
    assert!(
        runtime
            .transport_admission()
            .coordinator_outgoing_snapshot()
            .unwrap()
            .is_drained()
    );
}

#[tokio::test]
async fn two_waiters_observe_the_same_typed_tcp_failure() {
    let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(&runtime, listener.local_addr().unwrap());
    drop(listener);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut initial = Box::pin(client.ready_call(SHORT, deadline));
    assert!(futures::poll!(&mut initial).is_pending());
    let mut second_waiter = Box::pin(client.ready_call(FILTER, deadline));
    assert!(futures::poll!(&mut second_waiter).is_pending());
    let failed = initial.await.err().expect("the original TCP dial failed");
    let observed = second_waiter
        .await
        .err()
        .expect("the shared generation failed");
    assert!(failed.observed_connection_loss());
    assert!(observed.observed_connection_loss());
    assert_eq!(failed.to_string(), observed.to_string());
    assert_eq!(
        runtime.cached_connections(&client.channel_key(SHORT).unwrap()),
        0
    );
    runtime.close_rpc_outgoing().unwrap();
}

use super::super::{
    HeartbeatError, MemoryInfoError, cold_dial::ControlPeer, get_memory_info, heartbeat,
};

#[derive(Clone, Copy, Debug)]
enum MemoryWait {
    Cancelled,
    Expired,
    Published,
}

#[tokio::test]
async fn heartbeat_uses_the_original_control_dial_after_the_memory_wait_ends() {
    for order in [
        MemoryWait::Cancelled,
        MemoryWait::Expired,
        MemoryWait::Published,
    ] {
        let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        let until = if matches!(order, MemoryWait::Expired) {
            Instant::now() + Duration::from_millis(350)
        } else {
            deadline
        };
        let mut memory = Box::pin(get_memory_info(
            &peer.calls,
            peer.descriptor.control_endpoint(),
            peer.descriptor.process_id(),
            until.into_std(),
        ));
        assert!(futures::poll!(&mut memory).is_pending());
        let (first, _) = timeout_at(deadline, peer.listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut probe = Box::pin(peer.probe());
        assert!(futures::poll!(&mut probe).is_pending());
        let mut memory = Some(memory);
        match order {
            MemoryWait::Cancelled => drop(memory.take()),
            MemoryWait::Expired => {
                tokio::time::pause();
                tokio::time::advance(Duration::from_millis(351)).await;
                assert_eq!(memory.take().unwrap().await, Err(MemoryInfoError::Timeout));
                tokio::time::resume();
            }
            MemoryWait::Published => {}
        }
        let snapshot = peer
            .calls
            .transport_admission()
            .coordinator_outgoing_snapshot()
            .unwrap();
        assert_eq!(
            (snapshot.control_connections, snapshot.control_handshakes),
            (1, 1)
        );
        let acquired = tokio::select! {
            _ = peer.serve(first, &[RpcMethod::Heartbeat]) => unreachable!(),
            result = timeout_at(deadline, probe) => result.unwrap(),
        };
        drop(memory);
        assert!(
            acquired.same_generation_for_test(&peer.calls.cached_channel(acquired.slot()).unwrap())
        );
        assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
        drop(acquired);
        peer.drain().await;
    }
}

#[tokio::test]
async fn a_heartbeat_waiter_timing_out_does_not_retire_the_memory_dial() {
    let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut memory = Box::pin(get_memory_info(
        &peer.calls,
        peer.descriptor.control_endpoint(),
        peer.descriptor.process_id(),
        deadline.into_std(),
    ));
    assert!(futures::poll!(&mut memory).is_pending());
    let (socket, _) = timeout_at(deadline, peer.listener.accept())
        .await
        .unwrap()
        .unwrap();
    tokio::time::pause();
    let result = heartbeat(
        &peer.calls,
        peer.address(),
        peer.generation.clone(),
        Duration::from_millis(50),
        peer.descriptor.node_version(),
        false,
    )
    .await;
    tokio::time::resume();
    assert!(matches!(result, Err(HeartbeatError::Failed(_))));
    tokio::select! {
        _ = peer.serve(socket, &[RpcMethod::GetMemoryInfo]) => unreachable!(),
        result = timeout_at(deadline, memory) => assert_eq!(result.unwrap().unwrap().capacity_bytes, 2048),
    }
    peer.drain().await;
}

#[tokio::test]
async fn a_control_dial_panic_is_local_for_all_waiters_and_only_a_fresh_call_redials() {
    let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    let mut fault = peer.calls.clone();
    fault.before_control_dial = Some(|| panic!("control dial fixture"));
    let client = Client::for_backend(peer.descriptor.clone(), fault);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut initial = Box::pin(client.ready_apply(RpcMethod::ApplyTaskControlOperations, deadline));
    assert!(futures::poll!(&mut initial).is_pending());
    let mut second_waiter = Box::pin(heartbeat(
        &peer.calls,
        peer.address(),
        peer.generation.clone(),
        Duration::from_secs(5),
        peer.descriptor.node_version(),
        false,
    ));
    assert!(futures::poll!(&mut second_waiter).is_pending());
    // The original caller is not polled while the other caller observes the
    // panic. No JoinError handling in that caller can supply its evidence.
    let Err(HeartbeatError::LocalInternal(detail)) = second_waiter.await else {
        panic!("heartbeat lost the local failure");
    };
    let error = initial
        .await
        .err()
        .expect("the first caller observed the panic");
    assert!(matches!(&error, ChannelAcquisitionError::LocalInternal(reason) if reason == &detail));
    assert!(!error.observed_connection_loss());
    assert_eq!(error.apply_rejection(), None);
    assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
    let fresh = async {
        let (socket, _) = peer.listener.accept().await.unwrap();
        peer.serve(socket, &[RpcMethod::Heartbeat]).await;
    };
    tokio::select! {
        _ = fresh => unreachable!(),
        result = timeout_at(deadline, peer.probe()) => drop(result.unwrap()),
    }
    peer.drain().await;
}

#[tokio::test]
async fn a_shared_control_connection_refusal_preserves_the_original_tcp_failure() {
    let calls = WorkerCalls::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let generation = super::super::HeartbeatChannelGeneration::new();
    calls.register_heartbeat_channel(&address, &generation);
    let client = Client::for_endpoint(
        address,
        RpcEndpointDomain::WorkerControl,
        worker_process_id(),
        calls.clone(),
    );
    drop(listener);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut initial = Box::pin(client.ready_call(RpcMethod::GetMemoryInfo, deadline));
    assert!(futures::poll!(&mut initial).is_pending());
    let mut second_waiter =
        Box::pin(client.ready_apply(RpcMethod::ApplyTaskControlOperations, deadline));
    assert!(futures::poll!(&mut second_waiter).is_pending());
    let failure = initial.await.err().unwrap();
    let observed = second_waiter.await.err().unwrap();
    assert!(failure.observed_connection_loss() && observed.observed_connection_loss());
    assert_eq!(failure.to_string(), observed.to_string());
    assert_eq!(observed.apply_rejection(), None);
    calls
        .drain_rpc_outgoing_until(deadline.into_std())
        .await
        .unwrap();
}

#[tokio::test]
async fn retirement_or_close_ends_all_control_waiters_without_redialing() {
    for close in [true, false] {
        let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
        let deadline = Instant::now() + Duration::from_secs(5);
        let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
        let mut initial =
            Box::pin(client.ready_apply(RpcMethod::ApplyTaskControlOperations, deadline));
        assert!(futures::poll!(&mut initial).is_pending());
        let (socket, _) = timeout_at(deadline, peer.listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut second_waiter = Box::pin(client.ready_call(RpcMethod::GetMemoryInfo, deadline));
        assert!(futures::poll!(&mut second_waiter).is_pending());
        if close {
            peer.calls.close_rpc_outgoing().unwrap();
        } else {
            peer.calls
                .invalidate_heartbeat_channel(peer.generation.clone(), true);
            peer.calls.register_heartbeat_channel(
                &peer.address(),
                &super::super::HeartbeatChannelGeneration::new(),
            );
        }
        assert!(second_waiter.await.is_err());
        assert!(initial.await.is_err());
        assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
        drop(socket);
        peer.drain().await;
    }
}
