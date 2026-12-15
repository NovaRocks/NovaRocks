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

//! Private cache elections and the exact handoff into Tonic are visible here.

use super::super::{
    CoordinatorDataRuntime, RpcChannelSource, RpcDialAttempt, RpcDialHandoff, RpcEndpoint,
    RpcEndpointDomain, RpcLane, RpcLaneChannel,
};
use super::*;
use novarocks_cluster_types::testkit::worker_process_id;
use novarocks_native_adapter::rpc_lane::coordinator_lane_connections;
use std::time::Duration;

const SHORT: RpcMethod = RpcMethod::GetFinalTaskInfo;
const FILTER: RpcMethod = RpcMethod::FetchTaskDynamicFilters;
const LONG: RpcMethod = RpcMethod::SubscribeTaskStatus;

fn client(runtime: &CoordinatorDataRuntime, address: std::net::SocketAddr) -> Client {
    Client::for_endpoint(
        RpcEndpoint::from_socket_addr(address),
        RpcEndpointDomain::WorkerData,
        worker_process_id(),
        runtime.clone(),
    )
}

fn reserve_dial(client: &Client, method: RpcMethod) -> RpcDialHandoff {
    let mut selected = Some(client.prepare_channel_source(method).unwrap());
    let mut handoff = None;
    assert_eq!(
        RpcChannelSource::try_reserve_in(&mut selected, &mut handoff).unwrap(),
        RpcDialAttempt::Installed
    );
    assert!(selected.is_none());
    handoff.unwrap()
}

#[tokio::test]
async fn independent_dials_follower_cancellation_and_one_physical_publication() {
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = client(&runtime, listener.local_addr().unwrap());
    let second = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let blocked = reserve_dial(&second, SHORT);
    let long = reserve_dial(&first, LONG);
    let RpcDialHandoff::Reserved(leader) = reserve_dial(&first, SHORT) else {
        panic!("the short group has an independent leader");
    };
    let admission = runtime.transport_admission();
    assert_eq!(
        admission
            .coordinator_outgoing_snapshot()
            .unwrap()
            .data_handshakes,
        3
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut cancelled = Box::pin(first.ready_call(SHORT, deadline));
    let mut follower = Box::pin(first.ready_call(FILTER, deadline));
    assert!(futures::poll!(&mut cancelled).is_pending());
    assert!(futures::poll!(&mut follower).is_pending());
    drop(cancelled);
    assert_eq!(
        admission
            .coordinator_outgoing_snapshot()
            .unwrap()
            .data_handshakes,
        3
    );

    let mut published = None;
    timeout_at(deadline, leader.connect_in(&mut published))
        .await
        .unwrap()
        .unwrap();
    let (socket, _) = timeout_at(deadline, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let (_, acquired) = follower.await.unwrap();
    assert!(published.unwrap().same_generation_for_test(&acquired));
    assert_eq!(
        admission
            .coordinator_outgoing_snapshot()
            .unwrap()
            .data_handshakes,
        2
    );
    assert!(futures::poll!(Box::pin(listener.accept())).is_pending());
    drop((acquired, socket, long, blocked));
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
        .begin_dial(slot)
        .unwrap()
        .publish(RpcLaneChannel::new(
            channel,
            RpcLane::Observation,
            Some(runtime.transport_admission()),
        ))
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_waiting_subscription_observes_a_later_sibling_publication() {
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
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
    let leader = runtime.begin_dial(slot).unwrap();
    assert!(leader.is_leader());
    let mut opening = Box::pin(client.grpc_for_covered_subscription());
    assert!(futures::poll!(&mut opening).is_pending());
    let connection = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    let ready = leader
        .publish(RpcLaneChannel::new(
            connection,
            RpcLane::Observation,
            Some(runtime.transport_admission()),
        ))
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
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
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
    assert_eq!(held.len(), 4 * 128);
    let mut opening = Box::pin(client.grpc_for_covered_subscription());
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
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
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
async fn original_deadline_covers_cold_physical_wait_and_cancellation() {
    use novarocks_native_adapter::rpc_transport_admission::TransportClass;
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let client = client(&runtime, "127.0.0.1:1".parse().unwrap());
    let admission = runtime.transport_admission();
    let key = client.channel_key(SHORT).unwrap();
    let stock = (0..admission.handshake_positions(TransportClass::Data))
        .map(|_| admission.try_reserve_coordinator_dial(key.lane).unwrap())
        .collect::<Vec<_>>();
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut leader = Box::pin(client.ready_call(SHORT, deadline));
    assert!(futures::poll!(&mut leader).is_pending());
    let mut follower = Box::pin(client.ready_call(FILTER, deadline + Duration::from_secs(1)));
    assert!(futures::poll!(&mut follower).is_pending());
    // The 2s network timer has not started while waiting on handshake stock.
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(futures::poll!(&mut leader).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(leader.await.is_err());
    assert!(matches!(futures::poll!(&mut follower), Poll::Ready(Err(_))));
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
    const NAME: &'static str = "novarocks.NovaRocksGrpc";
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
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(&runtime, listener.local_addr().unwrap());
    let identity = novarocks_cluster_types::testkit::coordinator_process_id();
    runtime
        .native_trust()
        .bind_process_identity(RpcProcessIdentity::Coordinator(identity))
        .unwrap();
    let incoming = futures::stream::unfold(listener, |listener| async move {
        let socket = listener.accept().await.map(|(socket, _)| socket);
        Some((socket, listener))
    });
    let probe = DeadlineProbe(runtime.native_trust().server_admission());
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
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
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
async fn a_follower_observes_the_same_typed_tcp_failure_as_the_leader() {
    let runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = client(&runtime, listener.local_addr().unwrap());
    drop(listener);
    let RpcDialHandoff::Reserved(leader) = reserve_dial(&client, SHORT) else {
        panic!("the first request must lead the cold dial");
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut follower = Box::pin(client.ready_call(FILTER, deadline));
    assert!(futures::poll!(&mut follower).is_pending());
    let mut published = None;
    let failed = timeout_at(deadline, leader.connect_in(&mut published))
        .await
        .unwrap()
        .unwrap_err();
    let observed = follower.await.err().expect("the shared generation failed");
    assert!(failed.observed_connection_loss());
    assert!(observed.observed_connection_loss());
    assert_eq!(failed.to_string(), observed.to_string());
    assert!(published.is_none());
    runtime.close_rpc_outgoing().unwrap();
}
