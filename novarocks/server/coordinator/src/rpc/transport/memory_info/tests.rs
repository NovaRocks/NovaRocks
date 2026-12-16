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

use super::super::cold_dial::original_runtime;
use super::*;
use crate::rpc::task_transport::tests::Loopback;
use novarocks_cluster_types::testkit::worker_process_id;
use prost::Message;
use std::time::Duration;
use tokio::net::TcpListener;
use tonic::codegen::http;

fn client(
    runtime: &CoordinatorDataRuntime,
    endpoint: &RuntimeEndpoint,
    process: WorkerProcessId,
) -> Client {
    Client::for_endpoint(
        endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerControl,
        process,
        runtime.clone(),
    )
}

#[tokio::test]
async fn a_completed_capacity_refusal_keeps_the_control_connection() {
    let runtime = original_runtime();
    let mut peer = Loopback::start().await;
    let process = worker_process_id();
    let endpoint = &peer.control_endpoint;
    let key = client(&runtime, endpoint, process)
        .channel_key(RpcMethod::GetMemoryInfo)
        .unwrap();
    let slot = runtime.select_slot(&key).unwrap();
    let read = || {
        get_memory_info(
            &runtime,
            endpoint,
            process,
            Instant::now() + Duration::from_secs(10),
        )
    };
    let first = read().await;
    let cached = runtime.cached_channel(&slot);
    let second = read().await;
    let reused = cached
        .as_ref()
        .zip(runtime.cached_channel(&slot))
        .is_some_and(|(a, b)| a.same_generation_for_test(&b));
    drop(cached);
    let drained = runtime
        .drain_rpc_outgoing_until(Instant::now() + Duration::from_secs(5))
        .await;
    let settled = peer.settle().await;
    for result in [first, second] {
        assert!(
            matches!(result, Err(MemoryInfoError::Rejected(ref why)) if why.contains("complete memory report too large")),
            "{result:?}"
        );
    }
    assert!(reused);
    drained.unwrap();
    assert!(settled);
}

#[derive(Clone, Copy, Debug)]
enum Stall {
    WaitingForDial,
    Handshake,
    Headers,
    Body,
    Trailers,
}

#[tokio::test(start_paused = true)]
async fn the_original_deadline_covers_every_unary_phase_including_trailers() {
    for phase in [
        Stall::WaitingForDial,
        Stall::Handshake,
        Stall::Headers,
        Stall::Body,
        Stall::Trailers,
    ] {
        let runtime = original_runtime();
        // Keep simulated time from advancing automatically during real socket I/O.
        tokio::select! {
            () = stall_read(&runtime, phase) => {}
            () = async {
                let watchdog = Instant::now() + Duration::from_secs(10);
                while Instant::now() < watchdog { tokio::task::yield_now().await; }
            } => panic!("memory read stalled at {phase:?}"),
        }
        tokio::time::resume();
        // Resuming retains the elapsed virtual offset used by timeout_at.
        runtime
            .drain_rpc_outgoing_until((Clock::now() + Duration::from_secs(5)).into_std())
            .await
            .unwrap();
        tokio::time::pause();
    }
}

async fn stall_read(runtime: &CoordinatorDataRuntime, phase: Stall) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = RuntimeEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let process = worker_process_id();
    let deadline = Clock::now() + Duration::from_secs(10);
    let mut read = Box::pin(get_memory_info(
        runtime,
        &endpoint,
        process,
        deadline.into_std(),
    ));
    // Consume seven seconds of the caller's budget before the read is scheduled.
    tokio::time::advance(Duration::from_secs(7)).await;
    let _leader = matches!(phase, Stall::WaitingForDial).then(|| {
        let key = client(runtime, &endpoint, process)
            .channel_key(RpcMethod::GetMemoryInfo)
            .unwrap();
        runtime
            .begin_dial(runtime.select_slot(&key).unwrap())
            .unwrap()
    });
    let (ready, reached) = tokio::sync::oneshot::channel();
    let stall = async {
        if matches!(phase, Stall::WaitingForDial) {
            ready.send(()).unwrap();
            return futures::future::pending::<()>().await;
        }
        let (socket, _) = listener.accept().await.unwrap();
        if matches!(phase, Stall::Handshake) {
            ready.send(()).unwrap();
            return futures::future::pending::<()>().await;
        }
        let mut connection = h2::server::handshake(socket).await.unwrap();
        let (request, mut reply) = connection.accept().await.unwrap().unwrap();
        let mut expected = Request::new(());
        expected.set_timeout(Duration::from_secs(3));
        assert_eq!(
            request.headers()["grpc-timeout"],
            expected
                .metadata()
                .get("grpc-timeout")
                .unwrap()
                .to_str()
                .unwrap()
        );
        let headers = http::Response::builder()
            .header("content-type", "application/grpc")
            .body(())
            .unwrap();
        let mut stream = reply.send_response(headers, false).unwrap();
        if !matches!(phase, Stall::Headers) {
            let message = MemoryInfoRequest::new(process, NonZeroUsize::new(2048).unwrap())
                .respond(0, 0, 0, [])
                .unwrap();
            let mut frame = vec![0];
            frame.extend_from_slice(&(message.encoded_len() as u32).to_be_bytes());
            message.encode(&mut frame).unwrap();
            if matches!(phase, Stall::Body) {
                frame.pop();
            }
            stream.send_data(frame.into(), false).unwrap();
        }
        let mut ping = connection.ping_pong().unwrap();
        tokio::select! {
            _ = connection.accept() => panic!("unexpected connection exit or second request"),
            result = ping.ping(h2::Ping::opaque()) => {result.unwrap();},
        }
        ready.send(()).unwrap();
        futures::future::pending::<()>().await
    };
    tokio::pin!(stall);
    // Drive the real peer up to the selected phase before expiring the read.
    tokio::select! {
        biased;
        result = &mut read => panic!("read completed early at {phase:?}: {result:?}"),
        () = &mut stall => unreachable!(),
        result = reached => result.unwrap(),
    }
    assert!(futures::poll!(&mut read).is_pending());
    tokio::time::advance(Duration::from_millis(3001)).await;
    assert_eq!(read.await, Err(MemoryInfoError::Timeout), "{phase:?}");
}
