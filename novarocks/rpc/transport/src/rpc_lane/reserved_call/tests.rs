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

//! Observe the SDK handoff separately from peer stream creation and the
//! independent local lane semaphore and outgoing response holder.

use super::*;
use hyper::http::{Request, Response};
use std::time::Duration;

const SHORT: RpcMethod = RpcMethod::GetFinalTaskInfo;
const LONG: RpcMethod = RpcMethod::SubscribeTaskStatus;

#[derive(Default)]
struct OpenStreams(std::sync::atomic::AtomicI64);

impl OpenStreams {
    fn count(&self) -> i64 {
        self.0.load(std::sync::atomic::Ordering::Acquire)
    }
}

impl RpcTransportObserver for OpenStreams {
    fn lane_streams(&self, lane: RpcLane, direction: StreamDirection, delta: i64) {
        assert_eq!(
            (lane, direction),
            (RpcLane::Observation, StreamDirection::Outgoing)
        );
        self.0.fetch_add(delta, std::sync::atomic::Ordering::AcqRel);
    }
}

fn request(method: RpcMethod) -> Request<BoxBody> {
    Request::builder()
        .method("POST")
        .uri(method.contract().path)
        .body(tonic::body::empty_body())
        .unwrap()
}

#[tokio::test]
async fn a_full_h2_peer_postpones_stream_open_after_tower_handoff() {
    for method in [SHORT, LONG] {
        full_h2_peer_postpones(method).await;
    }
}

async fn full_h2_peer_postpones(method: RpcMethod) {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (client, server) = tokio::io::duplex(64 * 1024);
        let mut socket = Some(client);
        let connector = tower::service_fn(move |_| {
            let client = socket.take().expect("one physical connection");
            std::future::ready(Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(
                client,
            )))
        });
        let endpoint = configure_rpc_endpoint(tonic::transport::Endpoint::from_static(
            "http://test.invalid",
        ));
        let handshake = h2::server::Builder::new()
            .max_concurrent_streams(1)
            .handshake::<_, Bytes>(server);
        let (channel, server) = tokio::join!(endpoint.connect_with_connector(connector), handshake);
        let mut server = server.unwrap();
        let mut ping = server.ping_pong().unwrap();
        let streams = Arc::new(OpenStreams::default());
        let admission = RpcTransportAdmission::coordinator(Some(streams.clone())).unwrap();
        // Subscriptions stay visible in the stream metric without a position.
        let counted = |calls: i64| if method == LONG { calls } else { 0 };
        let lane = RpcLaneChannel::new(channel.unwrap(), RpcLane::Observation, Some(&admission));
        let active = || {
            admission.coordinator_outgoing_snapshot().unwrap().requests
                [RpcLane::Observation.index()]
        };

        let mut submitted = 0;
        let mut first = lane.select_local_call().reserve(method).await.unwrap();
        let mut reply = first.submit(request(method), |_| Ok(()), || submitted += 1);
        assert_eq!(submitted, 1);
        let (request_one, mut response) = tokio::select! {
            request = server.accept() => request.unwrap().unwrap(),
            result = &mut reply => panic!("reply before request: {result:?}"),
        };
        assert_eq!(request_one.uri().path(), method.contract().path);
        let mut first_stream = response.send_response(Response::new(()), false).unwrap();
        let first_reply = tokio::select! {
            result = reply => result.unwrap(),
            _ = server.accept() => panic!("unexpected request before second submission"),
        };
        assert_eq!(active(), 1, "headers must not release the response holder");

        assert_eq!(streams.count(), counted(1));

        // Exhaust only the local positions. An observation takes none of
        // them and should still reach the SDK.
        let _local = lane
            .gate
            .semaphore
            .clone()
            .acquire_many_owned(u32::try_from(lane.stream_limit()).unwrap())
            .await
            .unwrap();
        let mut second = lane.select_local_call().reserve(method).await.unwrap();
        assert_eq!(submitted, 1, "local readiness did not submit");
        let mut second_reply = second.submit(request(method), |_| Ok(()), || submitted += 1);
        assert_eq!(
            submitted, 2,
            "already handed to Tonic before opening a stream"
        );
        assert_eq!(active(), 2);
        assert_eq!(streams.count(), counted(2));
        // Require a complete transport round trip while the peer advertises
        // a single open stream. No wall-clock delay stands in for progress.
        tokio::select! {
            result = ping.ping(h2::Ping::opaque()) => { result.unwrap(); },
            _ = &mut second_reply => panic!("completed without a second stream"),
            _ = server.accept() => panic!("opened while peer stream capacity was full"),
        }
        first_stream.send_data(Bytes::new(), true).unwrap();
        let (request_two, mut response) = tokio::select! {
            request = server.accept() => request.unwrap().unwrap(),
            result = &mut second_reply => panic!("reply before second stream: {result:?}"),
        };
        assert_eq!(request_two.uri().path(), method.contract().path);
        response.send_response(Response::new(()), true).unwrap();
        let second_reply = tokio::select! {
            result = second_reply => result.unwrap(),
            _ = server.accept() => panic!("one submission opened multiple streams"),
        };
        assert_eq!(submitted, 2);
        assert_eq!(active(), 2, "the application still owns both responses");
        drop(first_reply);
        assert_eq!(active(), 1);
        drop(second_reply);
        assert_eq!(active(), 0);
        assert_eq!(streams.count(), 0);
    })
    .await
    .expect("the H2 exchange must progress");
}

#[tokio::test]
async fn ready_isolated_call_cannot_submit_after_close() {
    for method in [SHORT, LONG] {
        ready_call_cannot_submit_after_close(method).await;
    }
}

async fn ready_call_cannot_submit_after_close(method: RpcMethod) {
    let admission = RpcTransportAdmission::coordinator(None).unwrap();
    let channel = tonic::transport::Endpoint::from_static("http://test.invalid").connect_lazy();
    let lane = RpcLaneChannel::new(channel, RpcLane::Observation, Some(&admission));
    let _local = lane
        .gate
        .semaphore
        .clone()
        .acquire_many_owned(u32::try_from(lane.stream_limit()).unwrap())
        .await
        .unwrap();
    let mut ready = lane.select_local_call().reserve(method).await.unwrap();
    admission.close_coordinator_outgoing().unwrap();
    let result = ready
        .submit(
            request(method),
            |_| Ok(()),
            || panic!("closed before submission"),
        )
        .await;
    assert!(result.is_err());
    assert!(
        admission
            .coordinator_outgoing_snapshot()
            .unwrap()
            .is_drained()
    );
}

#[tokio::test]
async fn worker_keeps_unary_response_custody_alongside_open_subscriptions() {
    let worker = RpcTransportAdmission::new().unwrap();
    for method in [
        SHORT,
        RpcMethod::FetchTaskDynamicFilters,
        RpcMethod::ApplyTaskControlOperations,
    ] {
        let lane = RpcLane::of(method.contract().traffic);
        let held: Vec<_> = (0..256)
            .map(|_| worker.incoming_stream(RpcMethod::SubscribeTaskStatus))
            .collect();
        let response = worker.incoming_stream(method);
        assert_eq!(response.lane, lane);
        assert!(response.permit.is_none());
        drop(held);
        drop(response);
    }
}
