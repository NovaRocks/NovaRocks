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

//! CR2 lane tests: served and client stream positions held to the response
//! body's public exit, bootstrap and physical positions over real sockets,
//! and dial admission on every connector attempt.

use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;

use hyper::http::{Request, Response};
use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod};
use tokio::sync::mpsc;
use tower::ServiceExt;

use super::*;
use crate::rpc_transport_admission::TransportRole;

const WATCHDOG: Duration = Duration::from_secs(8);

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(WATCHDOG, future)
        .await
        .expect("lane fixture exceeded its failure watchdog")
}

#[derive(Default)]
struct Recorder(Mutex<Vec<String>>);

impl Recorder {
    fn events(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl RpcTransportObserver for Recorder {
    fn lane_connections(&self, lane: RpcLane, delta: i64) {
        self.0
            .lock()
            .unwrap()
            .push(format!("connections:{}:{delta}", lane.label()));
    }
    fn lane_streams(&self, lane: RpcLane, direction: StreamDirection, delta: i64) {
        self.0.lock().unwrap().push(format!(
            "streams:{}:{}:{delta}",
            lane.label(),
            direction.label()
        ));
    }
}

// ---------------------------------------------------------------------------
// Served stream positions through the ingress layer.
// ---------------------------------------------------------------------------

/// A response body whose frames the test sends, then ends or fails.
struct ChannelBody(mpsc::UnboundedReceiver<Result<Bytes, tonic::Status>>);

impl HttpBody for ChannelBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.0
            .poll_recv(cx)
            .map(|frame| frame.map(|frame| frame.map(Frame::data)))
    }
}

type Frames = mpsc::UnboundedSender<Result<Bytes, tonic::Status>>;

async fn next_frame(body: &mut BoxBody) -> Option<Result<Frame<Bytes>, tonic::Status>> {
    bounded(std::future::poll_fn(|cx| {
        Pin::new(&mut *body).poll_frame(cx)
    }))
    .await
}

// ---------------------------------------------------------------------------
// Client stream positions.
// ---------------------------------------------------------------------------

/// A plain HTTP/2 peer whose response bodies the test drives.
struct BodyServer {
    address: SocketAddr,
    bodies: mpsc::UnboundedReceiver<Frames>,
    task: tokio::task::JoinHandle<()>,
}

impl BodyServer {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (bodies_tx, bodies) = mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                let Ok((io, _)) = listener.accept().await else {
                    return;
                };
                let bodies_tx = bodies_tx.clone();
                let service =
                    hyper::service::service_fn(move |_request: Request<hyper::body::Incoming>| {
                        let (frames_tx, frames) = mpsc::unbounded_channel();
                        bodies_tx.send(frames_tx).unwrap();
                        async move { Ok::<_, Infallible>(Response::new(ChannelBody(frames))) }
                    });
                tokio::spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(hyper_util::rt::TokioIo::new(io), service)
                    .await;
                });
            }
        });
        Self {
            address,
            bodies,
            task,
        }
    }

    async fn channel(&self) -> Channel {
        bounded(
            tonic::transport::Endpoint::from_shared(format!("http://{}", self.address))
                .unwrap()
                .connect(),
        )
        .await
        .unwrap()
    }
}

impl Drop for BodyServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn client_request() -> Request<BoxBody> {
    Request::builder()
        .method("POST")
        .uri("/novarocks.WorkerService/FetchRootResult")
        .body(tonic::body::empty_body())
        .unwrap()
}

#[tokio::test]
async fn outgoing_exchange_data_and_control_share_a_connection_with_separate_capacity() {
    let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
    let exchange = RpcLaneChannel::new(channel, RpcLane::Exchange, None);
    let data = exchange.clone().for_method(RpcMethod::DeliverExchangeUnit);
    let register = exchange
        .clone()
        .for_method(RpcMethod::RegisterExchangeDemand);
    let subscribe = exchange.for_method(RpcMethod::SubscribeExchangeGrants);
    assert_eq!(
        data.stream_limit() + register.stream_limit(),
        super::client_streams_per_connection()
    );
    let data_held = (0..data.stream_limit())
        .map(|_| data.gate.try_acquire().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(data.available_streams(), 0);
    let register_held = register.gate.try_acquire().unwrap();
    assert_eq!(subscribe.available_streams(), subscribe.stream_limit() - 1);
    let subscribe_held = subscribe.gate.try_acquire().unwrap();
    assert_eq!(register.available_streams(), register.stream_limit() - 2);
    drop(register_held);
    drop(subscribe_held);
    assert_eq!(register.available_streams(), register.stream_limit());
    assert_eq!(data.available_streams(), 0);
    drop(data_held);
    assert_eq!(data.available_streams(), data.stream_limit());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_lane_stream_position_is_held_until_the_response_body_ends_or_drops() {
    let mut server = BodyServer::start().await;
    let recorder: Arc<dyn RpcTransportObserver> = Arc::new(Recorder::default());
    let mut lane = RpcLaneChannel::with_streams(
        server.channel().await,
        RpcLane::ResultData,
        1,
        Some(recorder),
    );

    // EOF: the position is held after the response headers resolve and
    // returns when the body ends.
    let response = bounded(lane.ready().await.unwrap().call(client_request()))
        .await
        .unwrap();
    let frames = bounded(server.bodies.recv()).await.unwrap();
    assert_eq!(lane.available_streams(), 0, "returned at response headers");
    // The only position is held: the next call waits before reaching Tonic.
    let mut waiting = lane.clone();
    let mut ready = Box::pin(async move {
        waiting.ready().await.unwrap();
        waiting
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut ready)
            .await
            .is_err()
    );
    let mut body = response.into_body();
    frames.send(Ok(Bytes::from_static(b"row"))).unwrap();
    assert!(next_frame(&mut body).await.unwrap().is_ok());
    assert_eq!(lane.available_streams(), 0, "returned before EOF");
    drop(frames);
    // Hyper may surface END_STREAM as one empty DATA frame before the end.
    loop {
        match next_frame(&mut body).await {
            None => break,
            Some(Ok(frame)) => {
                assert!(frame.data_ref().is_some_and(Bytes::is_empty), "{frame:?}");
                assert_eq!(lane.available_streams(), 0, "returned before EOF");
            }
            Some(Err(error)) => panic!("unexpected body error: {error}"),
        }
    }
    let mut waiting = bounded(ready).await;
    // The waiter now owns the only position.
    assert_eq!(lane.available_streams(), 0);

    // Drop: the caller abandons the body early.
    let response = bounded(waiting.call(client_request())).await.unwrap();
    let _frames = bounded(server.bodies.recv()).await.unwrap();
    assert_eq!(lane.available_streams(), 0);
    drop(response);
    assert_eq!(lane.available_streams(), 1, "kept after body drop");
    drop(body);
}

// ---------------------------------------------------------------------------
// Dial admission.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn coordinator_reconnect_can_overlap_live_io() {
    let recorder = Arc::new(Recorder::default());
    let admission =
        RpcTransportAdmission::with_parts(TransportRole::Coordinator, Some(recorder.clone()))
            .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint =
        novarocks_cluster_types::RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let connector = coordinator_lane_connector(
        novarocks_rpc_trust::RpcEndpointConnector::plaintext(endpoint),
        admission.clone(),
        CoordinatorRpcLane::ResultData,
    );
    let uri: hyper::http::Uri = "http://lane.invalid".parse().unwrap();
    let first = bounded(connector.clone().oneshot(uri.clone()))
        .await
        .unwrap();
    let (_accepted, _) = bounded(listener.accept()).await.unwrap();
    assert_eq!(admission.connections(TransportClass::Data), 1);
    let second = bounded(connector.oneshot(uri)).await.unwrap();
    let (_accepted2, _) = bounded(listener.accept()).await.unwrap();
    assert_eq!(admission.connections(TransportClass::Data), 2);
    assert_eq!(admission.handshakes(TransportClass::Data), 0);
    assert_eq!(admission.connections(TransportClass::Control), 0);
    drop(first);
    assert_eq!(admission.connections(TransportClass::Data), 1);
    drop(second);
    assert_eq!(admission.connections(TransportClass::Data), 0);
    assert_eq!(
        recorder.events(),
        vec![
            "connections:result_data:1".to_owned(),
            "connections:result_data:1".to_owned(),
            "connections:result_data:-1".to_owned(),
            "connections:result_data:-1".to_owned(),
        ]
    );
}

#[test]
fn lane_manifest_mapping_and_classes_are_exact() {
    use novarocks_rpc_codec::rpc::RPC_METHODS;
    for contract in RPC_METHODS {
        let lane = RpcLane::of(contract.traffic);
        assert_eq!(
            lane.class() == TransportClass::Control,
            contract.endpoint == RpcEndpointDomain::WorkerControl,
            "{:?}",
            contract.method
        );
    }
    let indices: std::collections::BTreeSet<_> =
        RpcLane::ALL.iter().map(|lane| lane.index()).collect();
    assert_eq!(indices.len(), RpcLane::COUNT);
    assert_eq!(
        coordinator_lane_connections(CoordinatorRpcLane::ResultData),
        4
    );
    assert_eq!(
        coordinator_lane_connections(CoordinatorRpcLane::Observation),
        4
    );
    assert_eq!(
        coordinator_lane_connections(CoordinatorRpcLane::Submission),
        2
    );
    assert_eq!(
        coordinator_lane_connections(CoordinatorRpcLane::LifecycleControl),
        1
    );
}

mod stream_ownership;
