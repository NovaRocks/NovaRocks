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

use axum::body::Body;
use hyper::http::{Request, Response};
use novarocks_proto::{catalog, filter, novarocks as proto};
use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod};
use novarocks_rpc_trust::{RpcIncomingAdapter, RpcProcessIdentity, RpcTrust};
use tokio::sync::mpsc;
use tower::ServiceExt;

use crate::rpc_ingress::RpcIngressService;
use crate::rpc_server::{RpcIngressConfig, RpcListener};
use bytes::Bytes;
use hyper::body::Frame;
use novarocks_rpc_transport::generated::worker_service_server::WorkerService;
use novarocks_rpc_transport::rpc_lane::*;
use novarocks_rpc_transport::rpc_transport_admission::{RpcTransportAdmission, TransportClass};
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tonic::{
    body::BoxBody,
    codegen::{Body as HttpBody, Service},
};

const WATCHDOG: Duration = Duration::from_secs(8);

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(WATCHDOG, future)
        .await
        .expect("lane fixture exceeded its failure watchdog")
}

async fn eventually(mut condition: impl FnMut() -> bool, what: &str) {
    tokio::time::timeout(WATCHDOG, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

/// Records every observer notification.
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

/// A handler that returns at once with a body the test drives; each call
/// hands its body sender to the test.
#[derive(Clone)]
struct DrivenHandler(mpsc::UnboundedSender<Frames>);

impl Service<Request<Body>> for DrivenHandler {
    type Response = Response<BoxBody>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Response<BoxBody>, Infallible>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _request: Request<Body>) -> Self::Future {
        let (frames_tx, frames) = mpsc::unbounded_channel();
        self.0.send(frames_tx).unwrap();
        std::future::ready(Ok(Response::new(tonic::body::boxed(ChannelBody(frames)))))
    }
}

fn ingress(
    admission: &RpcTransportAdmission,
) -> (
    RpcIngressService<DrivenHandler>,
    mpsc::UnboundedReceiver<Frames>,
) {
    let (senders_tx, senders) = mpsc::unbounded_channel();
    let service = RpcIngressService::new(
        DrivenHandler(senders_tx),
        RpcIngressConfig::default(),
        "lane-test",
        false,
        RpcEndpointDomain::WorkerData,
    )
    .with_lane_streams(Some(admission.clone()));
    (service, senders)
}

fn request(method: RpcMethod) -> Request<Body> {
    Request::builder()
        .uri(method.contract().path)
        .body(Body::empty())
        .unwrap()
}

async fn next_frame(body: &mut BoxBody) -> Option<Result<Frame<Bytes>, tonic::Status>> {
    bounded(std::future::poll_fn(|cx| {
        Pin::new(&mut *body).poll_frame(cx)
    }))
    .await
}

fn held(recorder: &Recorder, lane: RpcLane) -> i64 {
    let prefix = format!("streams:{}:incoming:", lane.label());
    recorder
        .events()
        .iter()
        .filter_map(|e| e.strip_prefix(&prefix))
        .map(|s| s.parse::<i64>().unwrap())
        .sum()
}

#[tokio::test]
async fn served_stream_position_outlives_the_handler_and_returns_at_body_eof() {
    let recorder = Arc::new(Recorder::default());
    let admission = RpcTransportAdmission::backend(Some(recorder.clone())).unwrap();
    for (method, lane) in [
        (RpcMethod::ApplyTaskOperations, RpcLane::Submission),
        (RpcMethod::FetchRootResult, RpcLane::ResultData),
        (RpcMethod::SubscribeTaskStatus, RpcLane::Observation),
        (RpcMethod::DeliverExchangeUnit, RpcLane::Exchange),
    ] {
        let (service, mut senders) = ingress(&admission);
        // The handler has returned and Tonic's response future resolved.
        let response = bounded(service.oneshot(request(method))).await.unwrap();
        let frames = senders.recv().await.unwrap();
        assert_eq!(
            held(&recorder, lane),
            1,
            "{lane:?} returned at handler exit"
        );
        let mut body = response.into_body();
        frames.send(Ok(Bytes::from_static(b"payload"))).unwrap();
        assert!(next_frame(&mut body).await.unwrap().is_ok());
        assert_eq!(held(&recorder, lane), 1, "{lane:?} returned before EOF");
        drop(frames);
        assert!(next_frame(&mut body).await.is_none());
        assert_eq!(held(&recorder, lane), 0, "{lane:?} kept after EOF");
        drop(body);
        assert_eq!(held(&recorder, lane), 0);
    }
    let events = recorder.events();
    for lane in ["submission", "result_data", "observation", "exchange"] {
        assert!(events.contains(&format!("streams:{lane}:incoming:1")));
        assert!(events.contains(&format!("streams:{lane}:incoming:-1")));
    }
}

#[tokio::test]
async fn served_stream_position_returns_on_reset_or_error_and_on_early_body_drop() {
    let recorder = Arc::new(Recorder::default());
    let admission = RpcTransportAdmission::backend(Some(recorder.clone())).unwrap();
    for method in [RpcMethod::FetchRootResult, RpcMethod::SubscribeTaskStatus] {
        let lane = RpcLane::of(method.contract().traffic);
        // A reset surfaces to the body as an error frame.
        let (service, mut senders) = ingress(&admission);
        let response = bounded(service.oneshot(request(method))).await.unwrap();
        let frames = senders.recv().await.unwrap();
        let mut body = response.into_body();
        frames.send(Err(tonic::Status::cancelled("reset"))).unwrap();
        assert!(next_frame(&mut body).await.unwrap().is_err());
        assert_eq!(held(&recorder, lane), 0, "{lane:?} kept after reset");
        drop((body, frames));

        // The connection or client went away before the body ended.
        let (service, mut senders) = ingress(&admission);
        let response = bounded(service.oneshot(request(method))).await.unwrap();
        let _frames = senders.recv().await.unwrap();
        assert_eq!(held(&recorder, lane), 1);
        drop(response);
        assert_eq!(held(&recorder, lane), 0, "{lane:?} kept after drop");

        // A call whose future is cancelled returns the position it took.
        let (mut service, _senders) = ingress(&admission);
        bounded(service.ready()).await.unwrap();
        let pending = service.call(request(method));
        assert_eq!(held(&recorder, lane), 1);
        drop(pending);
        assert_eq!(held(&recorder, lane), 0, "{lane:?} kept after cancel");
    }
}

#[tokio::test]
async fn incoming_subscriptions_do_not_cap_unary_response_holders() {
    use RpcMethod::*;
    let recorder = Arc::new(Recorder::default());
    let admission = RpcTransportAdmission::backend(Some(recorder.clone())).unwrap();
    let held_subscriptions: Vec<_> = (0..2048)
        .map(|_| admission.incoming_stream(SubscribeTaskStatus))
        .collect();
    let (service, mut senders) = ingress(&admission);
    let response = bounded(service.oneshot(request(GetFinalTaskInfo)))
        .await
        .unwrap();
    let _frames = senders.recv().await.unwrap();
    assert_eq!(held(&recorder, RpcLane::Observation), 2049);
    let (service, mut senders) = ingress(&admission);
    let rf_response = bounded(service.oneshot(request(GetFinalNodeExecutionInfo)))
        .await
        .unwrap();
    let _frames = senders.recv().await.unwrap();
    assert_eq!(held(&recorder, RpcLane::Observation), 2050);
    drop(rf_response);
    assert_eq!(held(&recorder, RpcLane::Observation), 2049);
    drop(held_subscriptions);
    assert_eq!(held(&recorder, RpcLane::Observation), 1);
    drop(response);
    assert_eq!(held(&recorder, RpcLane::Observation), 0);
}
// ---------------------------------------------------------------------------
// Real listener: bootstrap, physical positions and client reset.
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct LaneProbe(Arc<std::sync::atomic::AtomicUsize>);

impl LaneProbe {
    fn dispatched(&self) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

type TaskStatusEvents = Pin<
    Box<
        dyn tokio_stream::Stream<Item = Result<proto::TaskStatusStreamEvent, tonic::Status>> + Send,
    >,
>;

#[tonic::async_trait]
impl WorkerService for LaneProbe {
    type SubscribeExchangeGrantsStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<proto::ExchangeGrantBatch, tonic::Status>>
                + Send
                + 'static,
        >,
    >;

    async fn deliver_exchange_unit(
        &self,
        _request: tonic::Request<proto::DeliverExchangeUnitRequest>,
    ) -> Result<tonic::Response<proto::DeliverExchangeUnitResponse>, tonic::Status> {
        self.dispatched();
        Err(tonic::Status::unimplemented(
            "Exchange unit delivery is not installed",
        ))
    }

    async fn register_exchange_demand(
        &self,
        _request: tonic::Request<proto::RegisterExchangeDemandRequest>,
    ) -> Result<tonic::Response<proto::RegisterExchangeDemandResponse>, tonic::Status> {
        self.dispatched();
        Err(tonic::Status::unimplemented(
            "Exchange demand registration is not installed",
        ))
    }

    async fn subscribe_exchange_grants(
        &self,
        _request: tonic::Request<proto::SubscribeExchangeGrantsRequest>,
    ) -> Result<tonic::Response<Self::SubscribeExchangeGrantsStream>, tonic::Status> {
        self.dispatched();
        Err(tonic::Status::unimplemented(
            "Exchange grant subscription is not installed",
        ))
    }

    type SubscribeTaskStatusStream = TaskStatusEvents;

    async fn transmit_runtime_filter_envelope(
        &self,
        _request: tonic::Request<filter::RuntimeFilterEnvelope>,
    ) -> Result<tonic::Response<filter::RuntimeFilterEnvelopeResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("probe"))
    }
    async fn prune_catalogs(
        &self,
        _request: tonic::Request<catalog::PruneCatalogsRequest>,
    ) -> Result<tonic::Response<catalog::PruneCatalogsResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("probe"))
    }
    async fn get_memory_info(
        &self,
        _request: tonic::Request<proto::GetMemoryInfoRequest>,
    ) -> Result<tonic::Response<proto::GetMemoryInfoResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "memory sampling is not installed in this probe",
        ))
    }

    async fn get_node_status(
        &self,
        _request: tonic::Request<proto::GetNodeStatusRequest>,
    ) -> Result<tonic::Response<proto::GetNodeStatusResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "memory sampling is not installed in this probe",
        ))
    }

    async fn fetch_catalog_manifest_page(
        &self,
        _request: tonic::Request<proto::FetchCatalogManifestPageRequest>,
    ) -> Result<tonic::Response<proto::FetchCatalogManifestPageResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "catalog manifest paging is unavailable in this test service",
        ))
    }

    async fn heartbeat(
        &self,
        _request: tonic::Request<proto::HeartbeatRequest>,
    ) -> Result<tonic::Response<proto::HeartbeatResponse>, tonic::Status> {
        Ok(tonic::Response::new(proto::HeartbeatResponse::default()))
    }
    async fn apply_task_operations(
        &self,
        _request: tonic::Request<proto::ApplyTaskOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        self.dispatched();
        Ok(tonic::Response::new(
            proto::ApplyTaskOperationsResponse::default(),
        ))
    }
    async fn apply_task_control_operations(
        &self,
        _request: tonic::Request<proto::ApplyTaskControlOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        self.dispatched();
        Ok(tonic::Response::new(
            proto::ApplyTaskOperationsResponse::default(),
        ))
    }
    async fn subscribe_task_status(
        &self,
        _request: tonic::Request<proto::SubscribeTaskStatusRequest>,
    ) -> Result<tonic::Response<Self::SubscribeTaskStatusStream>, tonic::Status> {
        self.dispatched();
        // One event, then a subscription that stays open.
        let events = tokio_stream::StreamExt::chain(
            tokio_stream::once(Ok(proto::TaskStatusStreamEvent::default())),
            tokio_stream::pending(),
        );
        Ok(tonic::Response::new(Box::pin(events)))
    }
    async fn fetch_task_dynamic_filters(
        &self,
        _request: tonic::Request<proto::FetchTaskDynamicFiltersRequest>,
    ) -> Result<tonic::Response<proto::FetchTaskDynamicFiltersResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("probe"))
    }
    async fn get_task_info(
        &self,
        _request: tonic::Request<proto::GetTaskInfoRequest>,
    ) -> Result<tonic::Response<proto::GetTaskInfoResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("probe"))
    }
    async fn get_final_task_info(
        &self,
        _request: tonic::Request<proto::GetFinalTaskInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalTaskInfoResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("probe"))
    }
    async fn get_final_node_execution_info(
        &self,
        _request: tonic::Request<proto::GetFinalNodeExecutionInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalNodeExecutionInfoResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("probe"))
    }
    async fn fetch_root_result(
        &self,
        _request: tonic::Request<proto::FetchRootResultRequest>,
    ) -> Result<tonic::Response<proto::FetchRootResultResponse>, tonic::Status> {
        self.dispatched();
        Err(tonic::Status::unimplemented("probe"))
    }
}

fn coordinator_trust() -> Arc<RpcTrust> {
    let trust = crate::worker_test_support::test_backend_rpc_trust();
    trust
        .bind_process_identity(RpcProcessIdentity::Coordinator(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        ))
        .unwrap();
    trust
}

fn data_listener(admission: &RpcTransportAdmission, trust: &Arc<RpcTrust>) -> RpcListener {
    listener_with_limits(
        admission,
        trust,
        LaneProbe(Default::default()),
        RpcEndpointDomain::WorkerData,
        RpcIngressConfig::default(),
    )
}

fn listener_with_limits(
    admission: &RpcTransportAdmission,
    trust: &Arc<RpcTrust>,
    probe: LaneProbe,
    domain: RpcEndpointDomain,
    limits: RpcIngressConfig,
) -> RpcListener {
    RpcListener::start_with_admission(
        "127.0.0.1",
        0,
        probe,
        trust.clone(),
        RpcIncomingAdapter::plaintext(),
        "lane-test",
        domain,
        "rpc-lane-test",
        || {},
        || {},
        RpcIngressConfig {
            worker_threads: 1,
            control_worker_threads: 1,
            ..limits
        },
        admission.clone(),
        match domain {
            RpcEndpointDomain::WorkerData => TransportClass::Data,
            RpcEndpointDomain::WorkerControl => TransportClass::Control,
        },
        None,
    )
    .unwrap()
}

struct H2Client {
    sender: h2::client::SendRequest<Bytes>,
    connection: tokio::task::JoinHandle<Result<(), h2::Error>>,
    address: SocketAddr,
}

impl H2Client {
    async fn connect(address: SocketAddr) -> Self {
        let stream = bounded(tokio::net::TcpStream::connect(address))
            .await
            .unwrap();
        let (sender, connection) = bounded(h2::client::handshake(stream)).await.unwrap();
        Self {
            sender,
            connection: tokio::spawn(connection),
            address,
        }
    }

    /// Send one authenticated request with an empty protobuf message.
    async fn send(&mut self, trust: &RpcTrust, method: RpcMethod) -> h2::client::ResponseFuture {
        let (response, mut body) = self.open(trust, method).await;
        body.send_data(Bytes::from_static(b"\0\0\0\0\0"), true)
            .unwrap();
        response
    }
    async fn open(
        &mut self,
        trust: &RpcTrust,
        method: RpcMethod,
    ) -> (h2::client::ResponseFuture, h2::SendStream<Bytes>) {
        bounded(std::future::poll_fn(|cx| self.sender.poll_ready(cx)))
            .await
            .unwrap();
        let mut metadata = tonic::metadata::MetadataMap::new();
        trust.apply_client_authorization(&mut metadata).unwrap();
        let mut request = Request::builder()
            .method("POST")
            .uri(format!("http://{}{}", self.address, method.contract().path))
            .body(())
            .unwrap();
        *request.headers_mut() = metadata.into_headers();
        request.headers_mut().insert(
            "content-type",
            hyper::http::HeaderValue::from_static("application/grpc"),
        );
        request
            .headers_mut()
            .insert("te", hyper::http::HeaderValue::from_static("trailers"));
        self.sender.send_request(request, false).unwrap()
    }
}

async fn drain(mut body: h2::RecvStream) {
    while let Some(frame) = bounded(body.data()).await {
        let frame = frame.unwrap();
        body.flow_control().release_capacity(frame.len()).unwrap();
    }
    let _ = bounded(body.trailers()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_authenticated_head_ends_bootstrap_and_a_silent_connection_closes_at_its_deadline() {
    let admission = RpcTransportAdmission::new().unwrap();
    let trust = coordinator_trust();
    let mut listener = data_listener(&admission, &trust);
    let class = TransportClass::Data;
    // A connection that completes H2 but never sends a request keeps its
    // handshake position until the bootstrap deadline closes it.
    let silent = H2Client::connect(listener.bound_addr()).await;
    eventually(
        || admission.handshakes(class) == 1,
        "the silent connection holds a handshake position",
    )
    .await;
    let opened = tokio::time::Instant::now();

    // The first authenticated request ends another connection's bootstrap:
    // its handshake position returns while its physical position stays.
    let mut live = H2Client::connect(listener.bound_addr()).await;
    let response = live.send(&trust, RpcMethod::ApplyTaskOperations).await;
    let response = bounded(response).await.unwrap();
    assert_eq!(response.status(), 200);
    drain(response.into_body()).await;
    assert_eq!(admission.handshakes(class), 1);
    assert_eq!(admission.connections(class), 2);

    // The server closes the silent connection at the deadline.
    let closed = bounded(silent.connection).await.unwrap();
    let elapsed = opened.elapsed();
    assert!(
        elapsed
            >= Duration::from_millis(HANDSHAKE_DEADLINE_MS)
                .saturating_sub(Duration::from_millis(500)),
        "closed after {elapsed:?}: {closed:?}"
    );
    let returned = tokio::time::timeout(WATCHDOG, async {
        while admission.handshakes(class) != 0 || admission.connections(class) != 1 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await;
    assert!(
        returned.is_ok(),
        "silent connection positions did not return: handshakes {}, positions {}",
        admission.handshakes(class),
        admission.connections(class)
    );

    // The authenticated connection outlives the bootstrap deadline.
    let response = live.send(&trust, RpcMethod::ApplyTaskOperations).await;
    let response = bounded(response).await.unwrap();
    assert_eq!(response.status(), 200);
    drain(response.into_body()).await;
    assert_eq!(admission.connections(class), 1);

    // Dropping the live connection returns its physical position.
    drop(live.sender);
    let _ = bounded(live.connection).await;
    eventually(
        || admission.connections(class) == 0,
        "the live connection's physical position returns",
    )
    .await;
    bounded(tokio::task::spawn_blocking(move || {
        listener.stop().unwrap()
    }))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn served_subscription_holds_its_position_until_the_client_resets_the_stream() {
    let recorder = Arc::new(Recorder::default());
    let admission = RpcTransportAdmission::backend(Some(recorder.clone())).unwrap();
    let trust = coordinator_trust();
    let mut listener = data_listener(&admission, &trust);
    let mut client = H2Client::connect(listener.bound_addr()).await;
    let response = client.send(&trust, RpcMethod::SubscribeTaskStatus).await;
    let response = bounded(response).await.unwrap();
    assert_eq!(response.status(), 200);
    let mut body = response.into_body();
    let first = bounded(body.data()).await.unwrap().unwrap();
    body.flow_control().release_capacity(first.len()).unwrap();
    // The subscription is established and its handler long returned.
    assert_eq!(held(&recorder, RpcLane::Observation), 1);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(held(&recorder, RpcLane::Observation), 1);
    // Dropping every handle of an open stream resets it (RST_STREAM CANCEL).
    drop(body);
    eventually(
        || held(&recorder, RpcLane::Observation) == 0,
        "the reset subscription returns its position",
    )
    .await;

    // A unary request on its own connection returns at EOF.
    let mut unary = H2Client::connect(listener.bound_addr()).await;
    let response = unary.send(&trust, RpcMethod::ApplyTaskOperations).await;
    drain(bounded(response).await.unwrap().into_body()).await;
    eventually(
        || held(&recorder, RpcLane::Submission) == 0,
        "the unary position returns at EOF",
    )
    .await;
    drop((client.sender, unary.sender));
    bounded(tokio::task::spawn_blocking(move || {
        listener.stop().unwrap()
    }))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_the_control_listener_limits_the_streams_of_one_connection() {
    let admission = RpcTransportAdmission::new().unwrap();
    let trust = coordinator_trust();
    let [mut data, mut control] = [
        RpcEndpointDomain::WorkerData,
        RpcEndpointDomain::WorkerControl,
    ]
    .map(|domain| {
        listener_with_limits(
            &admission,
            &trust,
            LaneProbe(Default::default()),
            domain,
            RpcIngressConfig::default(),
        )
    });

    let mut client = H2Client::connect(data.bound_addr()).await;
    let mut subscriptions = Vec::new();
    for _ in 0..=STREAMS_PER_CONNECTION {
        let response = client.send(&trust, RpcMethod::SubscribeTaskStatus).await;
        let response = bounded(response).await.unwrap();
        assert_eq!(response.status(), 200);
        subscriptions.push(response);
    }
    drop((subscriptions, client.sender));

    let mut client = H2Client::connect(control.bound_addr()).await;
    let response = client
        .send(&trust, RpcMethod::ApplyTaskControlOperations)
        .await;
    drain(bounded(response).await.unwrap().into_body()).await;
    assert_eq!(client.sender.current_max_send_streams(), 128);
    drop(client.sender);
    bounded(tokio::task::spawn_blocking(move || {
        data.stop().unwrap();
        control.stop().unwrap();
    }))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn split_length_header_alone_rejects_before_the_method_reads_a_payload() {
    use RpcMethod::*;
    use novarocks_rpc_codec::rpc::RpcDirection;
    let admission = RpcTransportAdmission::new().unwrap();
    let coordinator = coordinator_trust();
    let worker = crate::worker_test_support::test_backend_rpc_trust();
    worker
        .bind_process_identity(RpcProcessIdentity::Worker(
            novarocks_cluster_types::testkit::worker_process_id(),
        ))
        .unwrap();
    let above_default = RpcIngressConfig::default().ordinary_request_max_bytes + 1024;
    let limits = RpcIngressConfig {
        control_request_max_bytes: 512,
        ordinary_request_max_bytes: above_default,
        exchange: novarocks_rpc_codec::budget::ExchangeReceiveLimits {
            content_length: 4096,
            ..crate::TransportMessageLimits::DEFAULT.exchange
        },
        ..Default::default()
    };
    let small = RpcIngressConfig {
        control_request_max_bytes: 32,
        ordinary_request_max_bytes: 64,
        ..Default::default()
    };
    for (config, domain, cases) in [
        (
            limits,
            RpcEndpointDomain::WorkerData,
            &[
                (DeliverExchangeUnit, 4096),
                (RegisterExchangeDemand, 512),
                (SubscribeExchangeGrants, 512),
                (SubscribeTaskStatus, 128),
                (ApplyTaskOperations, above_default),
                (
                    FetchRootResult,
                    novarocks_rpc_codec::resource_preflight::ROOT_READ_PROTOBUF_MAX_BYTES,
                ),
            ][..],
        ),
        (
            small,
            RpcEndpointDomain::WorkerData,
            &[
                (SubscribeTaskStatus, 64),
                (DeliverExchangeUnit, 64 * 1024 * 1024),
            ][..],
        ),
        (
            limits,
            RpcEndpointDomain::WorkerControl,
            &[(ApplyTaskControlOperations, 512)][..],
        ),
    ] {
        let probe = LaneProbe(Default::default());
        let mut listener =
            listener_with_limits(&admission, &coordinator, probe.clone(), domain, config);
        for &(method, maximum) in cases {
            let caller = match method.contract().direction {
                RpcDirection::WorkerToWorker => &worker,
                RpcDirection::CoordinatorToWorker => &coordinator,
            };
            let mut client = H2Client::connect(listener.bound_addr()).await;
            let (response, mut body) = client.open(caller, method).await;
            let mut header = vec![0];
            header.extend_from_slice(&u32::try_from(maximum + 1).unwrap().to_be_bytes());
            body.send_data(Bytes::copy_from_slice(&header[..2]), false)
                .unwrap();
            body.send_data(Bytes::copy_from_slice(&header[2..]), false)
                .unwrap();
            // No END_STREAM, Content-Length or payload. Only the Tonic
            // length check can reject this declaration before reserve.
            let reply = bounded(response).await.unwrap();
            assert_eq!(reply.headers()["grpc-status"], "11", "{method:?}");
            assert_eq!(probe.0.load(std::sync::atomic::Ordering::SeqCst), 0);
            drop((body, reply, client.sender));
            let _ = bounded(client.connection).await;
        }
        bounded(tokio::task::spawn_blocking(move || {
            listener.stop().unwrap()
        }))
        .await
        .unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscription_request_exact_wire_size_reaches_the_handler_only_after_preflight() {
    use novarocks_execution_types::{AttemptId, NodeExecutionRef, QueryExecutionId, QueryId};
    use novarocks_rpc_codec::operation::{
        RevisionStatusSubscription, encode_revision_status_subscription,
    };
    use prost::Message;
    let subscription = encode_revision_status_subscription(RevisionStatusSubscription {
        node_execution: NodeExecutionRef::new(
            QueryExecutionId::new(QueryId::new(9, 1), AttemptId::new(1).unwrap()).unwrap(),
            novarocks_cluster_types::testkit::coordinator_process_id(),
            novarocks_cluster_types::testkit::worker_process_id(),
        ),
        generation: std::num::NonZeroU64::new(1).unwrap(),
        resume_revision: 0,
    });
    let limits = RpcIngressConfig {
        ordinary_request_max_bytes: subscription.encoded_len(),
        control_request_max_bytes: 1,
        ..Default::default()
    };
    let admission = RpcTransportAdmission::new().unwrap();
    let trust = coordinator_trust();
    let probe = LaneProbe(Default::default());
    let mut listener = listener_with_limits(
        &admission,
        &trust,
        probe.clone(),
        RpcEndpointDomain::WorkerData,
        limits,
    );
    let mut client = H2Client::connect(listener.bound_addr()).await;
    for valid in [false, true] {
        let (response, mut body) = client.open(&trust, RpcMethod::SubscribeTaskStatus).await;
        let raw = if valid {
            subscription.encode_to_vec()
        } else {
            // A repeated generation fails the fixed-layout scan before prost.
            vec![32, 1, 32, 1]
        };
        let mut frame = vec![0];
        frame.extend_from_slice(&u32::try_from(raw.len()).unwrap().to_be_bytes());
        frame.extend(raw);
        body.send_data(Bytes::from(frame), true).unwrap();
        let reply = bounded(response).await.unwrap();
        if valid {
            assert!(!reply.headers().contains_key("grpc-status"));
            let mut stream = reply.into_body();
            bounded(stream.data()).await.unwrap().unwrap();
        } else {
            assert_eq!(reply.headers()["grpc-status"], "8");
            assert_eq!(
                reply.headers()["x-novarocks-ingress-rejection"],
                "request_preflight"
            );
        }
        assert_eq!(
            probe.0.load(std::sync::atomic::Ordering::SeqCst),
            usize::from(valid)
        );
    }
    drop(client.sender);
    bounded(tokio::task::spawn_blocking(move || {
        listener.stop().unwrap()
    }))
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exchange_requests_reach_the_data_handler_at_the_exact_method_limit() {
    use crate::exchange_grant_subscription::tests::{backlog, subscription, unit_range};
    use novarocks_rpc_codec::{FieldPath, exchange_unit_codec as codec};
    use prost::Message;

    let stream = crate::exchange_transmitter::tests::unit_frame()
        .receiver
        .stream;
    let demand = codec::encode_demand_request(
        &[codec::DecodedExchangeDemandEntry {
            stream,
            operation: codec::ExchangeDemandOperation::Backlog(backlog(unit_range(1, 0, 3))),
        }],
        FieldPath::root("demand"),
    )
    .unwrap();
    let grants = codec::encode_grant_subscription(subscription(stream, 1));
    let trust = crate::worker_test_support::test_backend_rpc_trust();
    trust
        .bind_process_identity(RpcProcessIdentity::Worker(
            stream.source().task().worker_process_id(),
        ))
        .unwrap();
    let admission = RpcTransportAdmission::new().unwrap();
    for (method, raw) in [
        (
            RpcMethod::DeliverExchangeUnit,
            codec::encode_delivery_request(crate::exchange_grant_subscription::tests::delivery(
                stream,
                unit_range(1, 0, 4096),
                Bytes::from(vec![3; 4096]),
            ))
            .encode_to_vec(),
        ),
        (RpcMethod::RegisterExchangeDemand, demand.encode_to_vec()),
        (RpcMethod::SubscribeExchangeGrants, grants.encode_to_vec()),
    ] {
        let probe = LaneProbe(Default::default());
        let mut listener = listener_with_limits(
            &admission,
            &trust,
            probe.clone(),
            RpcEndpointDomain::WorkerData,
            RpcIngressConfig {
                exchange: novarocks_rpc_codec::budget::ExchangeReceiveLimits {
                    content_length: if method == RpcMethod::DeliverExchangeUnit {
                        raw.len()
                    } else {
                        4096
                    },
                    ..crate::TransportMessageLimits::DEFAULT.exchange
                },
                ordinary_request_max_bytes: 1,
                control_request_max_bytes: raw.len(),
                ..Default::default()
            },
        );
        let mut client = H2Client::connect(listener.bound_addr()).await;
        let (response, mut body) = client.open(&trust, method).await;
        let mut frame = vec![0];
        frame.extend_from_slice(&u32::try_from(raw.len()).unwrap().to_be_bytes());
        frame.extend(raw);
        let mut frame = Bytes::from(frame);
        body.send_data(frame.split_to(2), false).unwrap();
        body.send_data(frame.split_to(4), false).unwrap();
        body.send_data(frame, true).unwrap();
        let reply = bounded(response).await.unwrap();
        // The probe reports Unimplemented only from the actual method.
        assert_eq!(reply.headers()["grpc-status"], "12");
        assert_eq!(probe.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        drop((body, reply, client.sender));
        let _ = bounded(client.connection).await;
        bounded(tokio::task::spawn_blocking(move || {
            listener.stop().unwrap()
        }))
        .await
        .unwrap();
    }
}
