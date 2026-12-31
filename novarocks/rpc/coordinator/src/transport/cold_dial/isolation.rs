// SPDX-License-Identifier: Apache-2.0

//! The private cache slot and generation must stay identical through a
//! reconnect, even while all workers of the calling runtime are parked.

use super::*;
use novarocks_coordination_runtime::CoordinationExecutor;
use novarocks_proto::novarocks as wire;
use novarocks_rpc_transport::rpc_lane::coordinator_lane_connections;
use novarocks_rpc_trust::{AutomaticTlsMaterial, RpcIncomingAdapter, RpcProcessIdentity};
use std::panic::{catch_unwind, resume_unwind};
use tokio::runtime::{Builder, Runtime};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

fn runtime() -> Runtime {
    Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// Join all real worker blockers, including when the test body unwinds.
/// The calling thread retains the independent peer driver for the watchdog.
fn parked(target: &Runtime, observer: &Runtime, body: impl FnOnce()) {
    let mut blockers = JoinSet::new();
    let mut release = Vec::new();
    let result = catch_unwind(AssertUnwindSafe(|| {
        for _ in 0..target.handle().metrics().num_workers() {
            let (started, entered) = std::sync::mpsc::channel();
            let (open, gate) = std::sync::mpsc::channel::<()>();
            release.push(open);
            #[expect(
                clippy::disallowed_methods,
                reason = "The test releases and joins every worker blocker on the independent observer."
            )]
            blockers.spawn_on(
                async move {
                    started.send(()).unwrap();
                    let _ = gate.recv();
                },
                target.handle(),
            );
            entered.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        body();
    }));
    drop(release);
    observer.block_on(async {
        while let Some(join) = blockers.join_next().await {
            join.unwrap();
        }
    });
    if let Err(error) = result {
        resume_unwind(error);
    }
}

async fn serve(
    listener: tokio::net::TcpListener,
    tls: RpcIncomingAdapter,
    trust: Arc<RpcTrust>,
    method: RpcMethod,
    close: [oneshot::Receiver<()>; 2],
) {
    for (socket_number, closed) in close.into_iter().enumerate() {
        let (socket, _) = listener.accept().await.unwrap();
        let io = tls.accept(socket).await.unwrap();
        let mut connection = h2::server::handshake(io).await.unwrap();
        let rounds = if socket_number == 0 { 0..2 } else { 2..3 };
        for round in rounds {
            let (request, mut reply) = connection.accept().await.unwrap().unwrap();
            assert_eq!(request.uri().path(), method.contract().path);
            let source = trust
                .server_admission()
                .admit_headers(request.headers())
                .unwrap();
            assert!(matches!(
                source.process_identity(),
                Some(RpcProcessIdentity::Coordinator(_))
            ));
            // Deliberate application rejection lets the same transport probe
            // cover both unary and streaming methods without a domain fixture.
            let response = http::Response::builder()
                .header("content-type", "application/grpc")
                .header("grpc-status", "9")
                .header("x-test-round", round.to_string())
                .body(())
                .unwrap();
            reply.send_response(response, true).unwrap();
        }
        tokio::select! {
            biased;
            done = closed => done.unwrap(),
            _ = connection.accept() => panic!("unexpected request or early disconnect"),
        }
    }
    assert!(futures::poll!(Box::pin(listener.accept())).is_pending());
}

async fn request(client: &Client, method: RpcMethod, round: usize) -> CachedRpcChannel {
    let (mut grpc, channel) = client.grpc_with_channel_identity(method).await.unwrap();
    let result = match method {
        RpcMethod::GetMemoryInfo => grpc
            .get_memory_info(wire::GetMemoryInfoRequest::default())
            .await
            .err(),
        RpcMethod::GetFinalTaskInfo => grpc
            .get_final_task_info(wire::GetFinalTaskInfoRequest::default())
            .await
            .err(),
        RpcMethod::GetTaskInfo => grpc
            .get_task_info(wire::GetTaskInfoRequest::default())
            .await
            .err(),
        RpcMethod::SubscribeTaskStatus => grpc
            .subscribe_task_status(wire::SubscribeTaskStatusRequest::default())
            .await
            .err(),
        RpcMethod::ApplyTaskOperations => grpc
            .apply_task_operations(wire::ApplyTaskOperationsRequest::default())
            .await
            .err(),
        RpcMethod::FetchRootResult => grpc
            .fetch_root_result(wire::FetchRootResultRequest::default())
            .await
            .err(),
        _ => unreachable!("method outside the physical pool matrix"),
    };
    let status = result.expect("the peer rejects each probe explicitly");
    assert_eq!(
        status.code(),
        tonic::Code::FailedPrecondition,
        "{method:?} round {round}: {status:?}"
    );
    assert_eq!(
        status
            .metadata()
            .get("x-test-round")
            .unwrap()
            .to_str()
            .unwrap(),
        round.to_string()
    );
    channel
}

fn check(method: RpcMethod, data: &Runtime, control: &Runtime, observer: &Runtime) {
    let (expected, other) = match method {
        RpcMethod::GetMemoryInfo | RpcMethod::SubscribeTaskStatus => (control, data),
        _ => (data, control),
    };
    let listener = observer
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let address = RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let trust = Arc::new(RpcTrust::new(
        DeploymentId::parse("rpc-isolation").unwrap(),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef")).unwrap(),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").unwrap(),
        RpcTransportMode::Automatic,
    ));
    trust
        .bind_process_identity(RpcProcessIdentity::Coordinator(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        ))
        .unwrap();
    let material =
        AutomaticTlsMaterial::for_endpoint(trust.as_ref().clone(), address.clone()).unwrap();
    let incoming = RpcIncomingAdapter::automatic(&material);
    let (calls, mut owner) = WorkerCalls::with_admission(
        data.handle().clone(),
        CoordinationExecutor::for_test(control.handle().clone()).transport(),
        trust.clone(),
        material.client_transport(),
        novarocks_rpc_codec::TransportBudget::DEFAULT,
        RpcTransportAdmission::coordinator(None).unwrap(),
    );
    let client = Client::for_endpoint(
        address,
        method.contract().endpoint,
        novarocks_cluster_types::testkit::worker_process_id(),
        calls.clone(),
    );
    let key = client.channel_key(method).unwrap();
    let positions = if key.short_read {
        1
    } else {
        coordinator_lane_connections(key.lane)
    };
    // Rotate the untouched positions without opening extra connections.
    // Each actual request still enters through the normal channel selection.
    let advance = || {
        for _ in 1..positions {
            calls.select_slot(&key).unwrap();
        }
    };
    // The opposite direction is a negative control: with the owner parked,
    // polling the call on the other runtime must not itself enter the dial.
    parked(expected, observer, || {
        other.block_on(async {
            let mut blocked = Box::pin(client.grpc_with_channel_identity(method));
            assert!(futures::poll!(&mut blocked).is_pending());
            assert_eq!(
                calls
                    .transport_admission()
                    .coordinator_outgoing_snapshot()
                    .unwrap(),
                OPEN_IDLE
            );
            assert!(futures::poll!(Box::pin(listener.accept())).is_pending());
            calls.invalidate_peer(client.worker_process_id());
            assert!(blocked.await.is_err());
        });
    });
    let mut peer = JoinSet::new();
    let (hangup, closed) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let primary = catch_unwind(AssertUnwindSafe(|| {
        parked(other, observer, || {
            #[expect(
                clippy::disallowed_methods,
                reason = "This test joins the original independent TLS peer after success, timeout or panic."
            )]
            peer.spawn_on(
                async move {
                    tokio::time::timeout(
                        Duration::from_secs(10),
                        serve(listener, incoming, trust, method, [closed, stopped]),
                    )
                    .await
                    .unwrap();
                },
                observer.handle(),
            );
            // Multi-thread block_on polls this caller on the test thread.
            // Neither its worker pool nor its IO and timer drivers can run.
            let progress = async {
                let original = request(&client, method, 0).await;
                advance();
                let hot = request(&client, method, 1).await;
                assert!(hot.same_generation_for_test(&original));
                hangup.send(()).unwrap();
                let until = DialDeadline::now() + Duration::from_secs(10);
                wait_for_open_idle(calls.transport_admission(), until).await;
                // Dropping the socket releases admission before Hyper necessarily
                // retires its sender. Only the cached Tonic buffer worker should
                // remain on this dedicated runtime before testing reconnection.
                while expected.metrics().num_alive_tasks() > 1 {
                    assert!(
                        DialDeadline::now() < until,
                        "connection driver did not exit"
                    );
                    tokio::task::yield_now().await;
                }
                let cached = calls.cached_channel(original.slot()).unwrap();
                assert!(cached.same_generation_for_test(&original));
                advance();
                let reopened = request(&client, method, 2).await;
                assert!(reopened.same_generation_for_test(&original));
                assert_eq!(calls.cached_connections(&key), 1);
            };
            other.block_on(async {
                tokio::select! {
                    () = progress => {},
                    exit = peer.join_next() => panic!("independent peer exited during {method:?}: {exit:?}"),
                }
            });
            stop.send(()).unwrap();
        });
    }));
    if primary.is_err() {
        peer.abort_all();
    }
    let cleanup = observer.block_on(async {
        let result = peer.join_next().await;
        assert!(peer.is_empty());
        let deadline = DialDeadline::now() + Duration::from_secs(5);
        calls.close_rpc_outgoing().unwrap();
        owner.drain_until(deadline).await.unwrap();
        calls
            .wait_rpc_outgoing_until(deadline.into_std())
            .await
            .unwrap();
        result
    });
    if let Err(error) = primary {
        resume_unwind(error);
    }
    cleanup.unwrap().unwrap();
}

#[test]
fn all_connection_groups_run_cold_cached_and_reconnected_rpc_on_their_assigned_runtime() {
    let data = runtime();
    let control = runtime();
    let observer = runtime();
    for method in [
        RpcMethod::GetMemoryInfo,
        RpcMethod::SubscribeTaskStatus,
        RpcMethod::GetFinalTaskInfo,
        RpcMethod::GetTaskInfo,
        RpcMethod::ApplyTaskOperations,
        RpcMethod::FetchRootResult,
    ] {
        check(method, &data, &control, &observer);
    }
}
