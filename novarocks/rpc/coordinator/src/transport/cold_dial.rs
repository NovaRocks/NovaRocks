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

//! Real HTTP/2 bootstrap and cached channel reuse.
use super::*;
use futures::{FutureExt, StreamExt, TryStreamExt};
use novarocks_proto::novarocks as wire;
use novarocks_rpc_transport::rpc_transport_admission::{
    CoordinatorOutgoingSnapshot, RpcTransportAdmission,
};
use novarocks_rpc_trust::RpcClientTransport;
use novarocks_rpc_trust::{
    DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
};
use novarocks_secret::SecretValue;
use std::any::Any;
use std::convert::Infallible;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use tonic::codegen::{Service, http};
use tower::ServiceExt;

type TestError = Box<dyn std::error::Error + Send + Sync>;

// is_drained() requires role closure. These probes instead need an open
// admission with every public connection, handshake and call returned.
const OPEN_IDLE: CoordinatorOutgoingSnapshot = CoordinatorOutgoingSnapshot {
    closed: false,
    data_connections: 0,
    control_connections: 0,
    data_handshakes: 0,
    control_handshakes: 0,
    requests: [0; 4],
};

pub(super) async fn wait_for_open_idle(admission: &RpcTransportAdmission, until: DialDeadline) {
    loop {
        let changed = admission.coordinator_outgoing_notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let state = admission.coordinator_outgoing_snapshot().unwrap();
        assert!(
            !state.closed && DialDeadline::now() < until,
            "outgoing state: {state:?}"
        );
        if state == OPEN_IDLE {
            return;
        }
        if tokio::time::timeout_at(until, changed).await.is_err() {
            panic!(
                "outgoing state at deadline: {:?}",
                admission.coordinator_outgoing_snapshot()
            );
        }
    }
}

// Same unstarted/empty-owner pattern as eager_tls_reconnect_tests. No Apply
// job/subscription is submitted and neither original reaper is started.
pub(super) fn original_runtime() -> WorkerCalls {
    let trust = RpcTrust::new(
        DeploymentId::parse("cold-dial-fa-test").unwrap(),
        ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef")).unwrap(),
        RpcCallerSubject::parse("fe@127.0.0.1:19040").unwrap(),
        RpcTransportMode::Disabled,
    );
    WorkerCalls::new_with_rpc_trust(
        tokio::runtime::Handle::current(),
        Arc::new(trust),
        RpcClientTransport::plaintext(),
        novarocks_rpc_codec::TransportBudget::DEFAULT,
    )
    .unwrap()
}

#[derive(Clone)]
struct H2Probe(Arc<AtomicUsize>);
impl tonic::server::NamedService for H2Probe {
    const NAME: &'static str = "cold.dial.Probe";
}
impl Service<http::Request<tonic::body::BoxBody>> for H2Probe {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, _: http::Request<tonic::body::BoxBody>) -> Self::Future {
        self.0.fetch_add(1, Ordering::SeqCst);
        let mut response = http::Response::new(tonic::body::empty_body());
        response
            .headers_mut()
            .insert("x-original-cold-peer", http::HeaderValue::from_static("h2"));
        std::future::ready(Ok(response))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_cold_handoff_bootstraps_endpoint_h2_and_reuses_exact_ready_generation() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = RpcEndpoint::from_socket_addr(listener.local_addr().unwrap());
    let runtime = original_runtime();
    let client = Client::for_endpoint(
        endpoint.clone(),
        RpcEndpointDomain::WorkerControl,
        novarocks_cluster_types::testkit::worker_process_id(),
        runtime.clone(),
    );
    let requests = Arc::new(AtomicUsize::new(0));
    let probe = H2Probe(Arc::clone(&requests));
    let (stop, stopped) = tokio::sync::oneshot::channel();
    // One accepted socket, then no further accepts and no EOF until shutdown.
    // Reuse the existing Tonic component peer/one-original-handle pattern; no
    // new runtime, unbounded peer task set or detached test task is created.
    let incoming =
        futures::stream::once(async move { listener.accept().await.map(|(socket, _)| socket) })
            .chain(futures::stream::pending::<
                Result<tokio::net::TcpStream, std::io::Error>,
            >());
    #[expect(
        clippy::disallowed_methods,
        reason = "This test joins its one HTTP/2 peer after bounded shutdown. See ADR-0406."
    )]
    let mut peer = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(probe)
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = stopped.await;
            })
            .await
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let operation = async {
        let method = RpcMethod::FetchCatalogManifestPage;
        let original = super::channel(&runtime, client.channel_key(method)?).await?;
        let cached = runtime
            .cached_channel(original.slot())
            .ok_or("same published cache row missing")?;
        if !original.same_generation_for_test(&cached) {
            return Err("Endpoint publication changed original generation".into());
        }
        let mut channel = original.channel().clone();
        let request = http::Request::builder()
            .method("POST")
            .uri("/cold.dial.Probe/Ping")
            .body(tonic::body::empty_body())?;
        let response = channel.ready().await?.call(request).await?;
        if response.version() != http::Version::HTTP_2
            || response.headers().get("x-original-cold-peer")
                != Some(&http::HeaderValue::from_static("h2"))
            || requests.load(Ordering::SeqCst) != 1
        {
            return Err("actual Endpoint did not complete the original H2 round trip".into());
        }
        drop(response);
        drop(channel);
        let ready = super::channel(&runtime, client.channel_key(method)?).await?;
        if !original.same_generation_for_test(&ready) {
            return Err("ready handoff changed generation".into());
        }
        drop(ready);
        Ok::<_, TestError>(())
    };
    let primary: Result<Result<(), TestError>, Box<dyn Any + Send>> =
        match tokio::time::timeout_at(deadline, AssertUnwindSafe(operation).catch_unwind()).await {
            Ok(primary) => primary,
            Err(error) => Ok(Err(Box::new(error))),
        };
    let close = runtime.close_rpc_outgoing();
    let stop_sent = stop.send(());
    // Borrow the same original JoinHandle into the one absolute deadline.
    // Timeout keeps it here; abort is followed by actual join, never detach.
    let (peer_exit, cleanup_timeout) = match tokio::time::timeout_at(deadline, &mut peer).await {
        Ok(exit) => (exit, None),
        Err(timeout) => {
            peer.abort();
            (peer.await, Some(timeout))
        }
    };
    let public_exit = runtime.drain_rpc_outgoing_until(deadline.into_std()).await;
    // Keep the exact primary, all cleanup causes and original empty role
    // owner together before inspecting success. A new assertion panic would
    // otherwise unwind and ordinarily drop those opaque original causes.
    struct ColdH2Failure {
        primary: Result<Result<(), TestError>, Box<dyn Any + Send>>,
        close: Result<(), String>,
        stop_sent: Result<(), ()>,
        peer_exit: Result<Result<(), tonic::transport::Error>, tokio::task::JoinError>,
        cleanup_timeout: Option<tokio::time::error::Elapsed>,
        public_exit: Result<(), String>,
        // In particular a failed public drain must not drop the original
        // runtime merely because this test is reporting another failure.
        _runtime: WorkerCalls,
    }
    let failure = ColdH2Failure {
        primary,
        close,
        stop_sent,
        peer_exit,
        cleanup_timeout,
        public_exit,
        _runtime: runtime,
    };
    // Borrow every result. Keep the same four success predicates and never
    // format or destructure away an arbitrary panic payload or JoinError.
    let operation_ok = matches!(&failure.primary, Ok(Ok(())));
    let close_stop_ok = failure.close.is_ok() && failure.stop_sent.is_ok();
    let peer_ok = failure.cleanup_timeout.is_none() && matches!(&failure.peer_exit, Ok(Ok(())));
    let public_exit_ok = failure.public_exit.is_ok();
    if operation_ok && close_stop_ok && peer_ok && public_exit_ok {
        return;
    }
    // The Rust test harness receives this whole concrete custody packet.
    // No replacement assert unwinds across the original opaque causes here.
    std::panic::panic_any(failure);
}

/// A real Tonic server that advertises no stream limit. It reports each
/// observation together with the connection that carried it.
#[derive(Clone)]
struct ObservationService {
    streams: tokio::sync::mpsc::UnboundedSender<ServedStream>,
    reads: tokio::sync::mpsc::UnboundedSender<std::net::SocketAddr>,
}

struct ServedStream {
    connection: std::net::SocketAddr,
    events: tokio::sync::mpsc::Sender<wire::TaskStatusStreamEvent>,
}

impl tonic::server::NamedService for ObservationService {
    const NAME: &'static str = "novarocks.WorkerService";
}

impl Service<http::Request<tonic::body::BoxBody>> for ObservationService {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = futures::future::BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let connection = request
            .extensions()
            .get::<tonic::transport::server::TcpConnectInfo>()
            .and_then(|info| info.remote_addr())
            .unwrap();
        if request.uri().path() != RpcMethod::SubscribeTaskStatus.contract().path {
            self.reads.send(connection).unwrap();
            let refused = tonic::Status::failed_precondition("probe").into_http();
            return Box::pin(std::future::ready(Ok(refused)));
        }
        // The sender waits for each event to be taken, so every small event
        // leaves in its own DATA frame.
        let (events, queued) = tokio::sync::mpsc::channel(1);
        self.streams
            .send(ServedStream { connection, events })
            .unwrap();
        let mut queued = Some(tokio_stream::wrappers::ReceiverStream::new(queued).map(Ok));
        let subscribe =
            tower::service_fn(move |_: tonic::Request<wire::SubscribeTaskStatusRequest>| {
                std::future::ready(Ok::<_, tonic::Status>(tonic::Response::new(
                    queued.take().unwrap(),
                )))
            });
        let codec = tonic::codec::ProstCodec::<wire::TaskStatusStreamEvent, _>::default();
        Box::pin(async move {
            Ok(tonic::server::Grpc::new(codec)
                .server_streaming(subscribe, request)
                .await)
        })
    }
}

pub(super) struct ObservationPeer {
    pub(super) client: Client,
    streams: tokio::sync::mpsc::UnboundedReceiver<ServedStream>,
    pub(super) reads: tokio::sync::mpsc::UnboundedReceiver<std::net::SocketAddr>,
}

/// One subscription as both ends see it.
pub(super) struct ObservedStream {
    pub(super) status: tonic::Streaming<wire::TaskStatusStreamEvent>,
    pub(super) events: tokio::sync::mpsc::Sender<wire::TaskStatusStreamEvent>,
    pub(super) connection: std::net::SocketAddr,
    pub(super) channel: CachedRpcChannel,
}

pub(super) fn bookmark(sequence: u64) -> wire::TaskStatusStreamEvent {
    wire::TaskStatusStreamEvent {
        event: Some(wire::task_status_stream_event::Event::Bookmark(
            wire::ObservationBookmark {
                generation: 1,
                sequence,
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

impl ObservationPeer {
    /// Run `scenario` against a fresh peer through the ordinary connection
    /// pool, then observe the real exit of every call and connection.
    pub(super) async fn run(scenario: impl AsyncFnOnce(&WorkerCalls, &mut Self)) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let runtime = original_runtime();
        runtime
            .rpc_trust()
            .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ))
            .unwrap();
        let client = Client::for_endpoint(
            RpcEndpoint::from_socket_addr(listener.local_addr().unwrap()),
            RpcEndpointDomain::WorkerData,
            novarocks_cluster_types::testkit::worker_process_id(),
            runtime.clone(),
        );
        let (streams_tx, streams) = tokio::sync::mpsc::unbounded_channel();
        let (reads_tx, reads) = tokio::sync::mpsc::unbounded_channel();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tonic::transport::Server::builder()
            .add_service(ObservationService {
                streams: streams_tx,
                reads: reads_tx,
            })
            .serve_with_incoming_shutdown(
                // Small frames must not wait for a delayed acknowledgement.
                tokio_stream::wrappers::TcpListenerStream::new(listener)
                    .inspect_ok(|socket| socket.set_nodelay(true).unwrap()),
                async move {
                    let _ = stopped.await;
                },
            );
        let until = tokio::time::Instant::now() + Duration::from_secs(30);
        let observed = async {
            let mut peer = Self {
                client,
                streams,
                reads,
            };
            scenario(&runtime, &mut peer).await;
            runtime
                .drain_rpc_outgoing_until(until.into_std())
                .await
                .unwrap();
            stop.send(()).unwrap();
        };
        let (_, served) = tokio::time::timeout_at(until, async { tokio::join!(observed, server) })
            .await
            .expect("the observation peer scenario exceeded its watchdog");
        served.unwrap();
    }

    pub(super) async fn open(&mut self) -> ObservedStream {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let (mut grpc, channel) = self
            .client
            .grpc_for_covered_subscription_until(deadline)
            .await
            .unwrap();
        let status = grpc
            .subscribe_task_status(wire::SubscribeTaskStatusRequest::default())
            .await
            .unwrap()
            .into_inner();
        let served = self.streams.recv().await.unwrap();
        ObservedStream {
            status,
            events: served.events,
            connection: served.connection,
            channel,
        }
    }
}

impl ObservedStream {
    /// Deliver one event from the server to the subscriber.
    pub(super) async fn advance(&mut self, sequence: u64) {
        let event = bookmark(sequence);
        self.events.send(event.clone()).await.unwrap();
        assert_eq!(self.status.message().await.unwrap(), Some(event));
    }
}

/// A single admitted socket per round. The peer is polled beside the
/// callers, so ending the round closes the original IO even on panic.
pub(super) struct ControlPeer {
    pub(super) listener: tokio::net::TcpListener,
    pub(super) descriptor: FrozenBackendDescriptor,
    pub(super) generation: HeartbeatChannelGeneration,
    pub(super) incoming: novarocks_rpc_trust::RpcIncomingAdapter,
    pub(super) calls: WorkerCalls,
    owner: crate::data_runtime::DialOwner,
}

impl ControlPeer {
    pub(super) async fn new(data: tokio::runtime::Handle) -> Self {
        use novarocks_rpc_trust::{AutomaticTlsMaterial, RpcIncomingAdapter};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = RuntimeEndpoint::from_socket_addr(listener.local_addr().unwrap());
        let address = endpoint.rpc_endpoint();
        let trust = RpcTrust::new(
            DeploymentId::parse("control-dial").unwrap(),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .unwrap(),
            RpcCallerSubject::parse("fe@127.0.0.1:19040").unwrap(),
            RpcTransportMode::Automatic,
        );
        let material = AutomaticTlsMaterial::for_endpoint(trust.clone(), address.clone()).unwrap();
        let incoming = RpcIncomingAdapter::automatic(&material);
        let (calls, owner) = WorkerCalls::with_admission(
            data,
            novarocks_coordination_runtime::CoordinationExecutor::for_test(
                tokio::runtime::Handle::current(),
            )
            .transport(),
            Arc::new(trust),
            material.client_transport(),
            novarocks_rpc_codec::TransportBudget::DEFAULT,
            novarocks_rpc_transport::rpc_transport_admission::RpcTransportAdmission::coordinator(
                None,
            )
            .unwrap(),
        );
        let descriptor = FrozenBackendDescriptor::try_new(
            novarocks_cluster_types::testkit::worker_process_id(),
            RuntimeEndpoint::new("data.test.invalid", 19060).unwrap(),
            endpoint.clone(),
            calls.rpc_trust().deployment_id().as_str(),
            "control-dial-test",
            NodeVersion::try_new("control-test").unwrap(),
            Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-test").unwrap()),
        )
        .unwrap();
        let generation = HeartbeatChannelGeneration::new();
        calls.register_heartbeat_channel(address, &generation);
        let client = Client::for_backend(descriptor.clone(), calls.clone());
        let key = client.channel_key(RpcMethod::GetMemoryInfo).unwrap();
        assert_eq!(key.peer, RpcChannelPeer::Heartbeat(generation.clone()));
        assert_eq!(
            key,
            client
                .channel_key(RpcMethod::ApplyTaskControlOperations)
                .unwrap()
        );
        assert_eq!(calls.cached_connections(&key), 0);
        Self {
            listener,
            descriptor,
            generation,
            incoming,
            calls,
            owner,
        }
    }

    pub(super) fn address(&self) -> RpcEndpoint {
        self.descriptor.control_endpoint().rpc_endpoint().clone()
    }

    pub(super) async fn probe(&self) -> CachedRpcChannel {
        let reply = heartbeat(
            &self.calls,
            self.address(),
            self.generation.clone(),
            Duration::from_secs(5),
            self.descriptor.node_version(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(reply.descriptor, self.descriptor);
        reply.channel.unwrap()
    }

    pub(super) async fn serve(&self, socket: tokio::net::TcpStream, expected: &[RpcMethod]) {
        use novarocks_rpc_codec::memory_info::MemoryInfoRequest;
        use prost::Message;
        use std::num::NonZeroUsize;

        let io = self.incoming.accept(socket).await.unwrap();
        let mut connection = h2::server::handshake(io).await.unwrap();
        for &method in expected {
            let (request, mut reply) = connection.accept().await.unwrap().unwrap();
            assert_eq!(request.uri().path(), method.contract().path);
            assert!(request.headers().contains_key("grpc-timeout"));
            let payload = match method {
                RpcMethod::Heartbeat => wire::HeartbeatResponse {
                    descriptor: Some(
                        WorkerProcessDescriptor::from_contract(self.descriptor.clone())
                            .as_proto()
                            .clone(),
                    ),
                    num_cores: 8,
                    reported_state: wire::WorkerReportedState::Running as i32,
                }
                .encode_to_vec(),
                RpcMethod::GetMemoryInfo => MemoryInfoRequest::new(
                    self.descriptor.process_id(),
                    NonZeroUsize::new(2048).unwrap(),
                )
                .respond(2048, 0, 0, [])
                .unwrap()
                .encode_to_vec(),
                RpcMethod::ApplyTaskControlOperations => {
                    // A submitted request with no receipt has an unknown effect.
                    let headers = http::Response::builder()
                        .header("content-type", "application/grpc")
                        .header("grpc-status", "14")
                        .body(())
                        .unwrap();
                    reply.send_response(headers, true).unwrap();
                    continue;
                }
                _ => panic!("unexpected control call"),
            };
            let headers = http::Response::builder()
                .header("content-type", "application/grpc")
                .body(())
                .unwrap();
            let mut stream = reply.send_response(headers, false).unwrap();
            let mut frame = vec![0];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(&payload);
            stream.send_data(frame.into(), false).unwrap();
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
            stream.send_trailers(trailers).unwrap();
        }
        // Continue flushing the last response until its caller has observed it.
        if let Some(next) = connection.accept().await {
            assert!(
                next.is_err(),
                "the same business request was submitted twice"
            );
        }
        std::future::pending::<()>().await;
    }

    pub(super) async fn drain(mut self) {
        let until = DialDeadline::now() + Duration::from_secs(5);
        self.calls.close_rpc_outgoing().unwrap();
        self.owner.drain_until(until).await.unwrap();
        self.calls
            .wait_rpc_outgoing_until(until.into_std())
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn control_apply_reports_one_submission_and_preserves_unknown_effect() {
    use crate::apply::EncodedMethodRequest;
    use novarocks_coordination_types::OperationDispatchResult;
    let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
    let method = RpcMethod::ApplyTaskControlOperations;
    let deadline = DialDeadline::now() + Duration::from_secs(5);
    let count = AtomicUsize::new(0);
    let operation = async {
        let ready = client.ready_apply(method, deadline).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 0);
        let request = EncodedMethodRequest::Control(wire::ApplyTaskControlOperationsRequest {
            operations: vec![wire::TaskControlOperation {
                control: Some(wire::task_control_operation::Control::CancelTask(
                    Default::default(),
                )),
                ..Default::default()
            }],
            response_max_bytes: client.method_message_limits(method).1 as u64,
        });
        let outcome = ready
            .submit(request, 1, deadline, || {
                count.fetch_add(1, Ordering::SeqCst);
            })
            .await;
        assert!(matches!(
            outcome,
            Err(OperationDispatchResult::TransportUnknown)
        ));
        assert_eq!(count.load(Ordering::SeqCst), 1);
        assert_eq!(
            peer.calls
                .cached_connections(&client.channel_key(method).unwrap()),
            0
        );
    };
    let server = async {
        let (socket, _) = peer.listener.accept().await.unwrap();
        peer.serve(socket, &[method]).await;
    };
    tokio::select! {
        _ = server => unreachable!(),
        _ = operation => {}
        _ = tokio::time::sleep_until(deadline) => panic!("control Apply stalled"),
    }
    peer.drain().await;
}

#[tokio::test(start_paused = true)]
async fn the_initial_connection_budget_starts_at_registration_before_any_poll_or_io() {
    use novarocks_rpc_transport::rpc_lane::CONNECT_DEADLINE_MS;
    let mut peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    peer.calls.before_control_dial =
        Some(|| panic!("expired dial attempted endpoint construction"));
    let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
    let key = client.channel_key(RpcMethod::GetMemoryInfo).unwrap();
    let crate::data_runtime::ChannelRoute::Dial(dial) = peer.calls.channel_route(&key).unwrap()
    else {
        panic!("cold slot")
    };
    let registered = DialDeadline::now();
    let duration = Duration::from_millis(CONNECT_DEADLINE_MS);
    assert_eq!(dial.job.as_ref().unwrap().deadline, registered + duration);
    let wait = super::dial::start(&peer.calls, *dial);
    // advance changes this runtime's clock before yielding to the queued job.
    tokio::time::advance(duration).await;
    let error = wait.acquire(&peer.calls).await.err().unwrap();
    assert!(matches!(
        error,
        ChannelAcquisitionError::RetryableNetwork(_)
    ));
    assert!(error.to_string().contains("deadline"));
    assert!(!error.observed_connection_loss());
    assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
    assert_eq!(
        peer.calls
            .transport_admission()
            .coordinator_outgoing_snapshot()
            .unwrap(),
        OPEN_IDLE
    );
    peer.drain().await;
}

#[tokio::test]
async fn rejected_job_returns_the_same_local_error_to_existing_waiters() {
    let mut peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
    let key = client.channel_key(RpcMethod::GetMemoryInfo).unwrap();
    let ChannelRoute::Dial(first) = peer.calls.channel_route(&key).unwrap() else {
        panic!("cold")
    };
    let ChannelRoute::Dial(second) = peer.calls.channel_route(&key).unwrap() else {
        panic!("in flight")
    };
    assert!(second.job.is_none());
    peer.owner
        .drain_until(DialDeadline::now() + Duration::from_secs(1))
        .await
        .unwrap();
    let a = super::dial::start(&peer.calls, *first)
        .acquire(&peer.calls)
        .await
        .err()
        .unwrap();
    let b = second.wait.acquire(&peer.calls).await.err().unwrap();
    assert!(matches!(a, ChannelAcquisitionError::LocalInternal(_)));
    assert_eq!(a.to_string(), b.to_string());
    assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
    assert_eq!(peer.calls.cached_connections(&key), 0);
    peer.drain().await;
}

#[tokio::test]
async fn stalled_tls_expires_the_slot_with_or_without_waiters_and_a_fresh_heartbeat_connects() {
    for abandon in [false, true] {
        let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
        let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
        let until = DialDeadline::now() + Duration::from_secs(10);
        let method = RpcMethod::GetMemoryInfo;
        let mut first = Box::pin(client.ready_call(method, until));
        let mut second = Box::pin(client.ready_call(RpcMethod::ApplyTaskControlOperations, until));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        let (socket, _) = tokio::time::timeout_at(until, peer.listener.accept())
            .await
            .unwrap()
            .unwrap();
        let calls = peer.calls.transport_admission();
        assert_eq!(
            calls
                .coordinator_outgoing_snapshot()
                .unwrap()
                .control_handshakes,
            1
        );
        let waits = if abandon {
            drop((first, second));
            None
        } else {
            Some((first, second))
        };
        tokio::time::pause();
        tokio::time::advance(Duration::from_millis(
            novarocks_rpc_transport::rpc_lane::CONNECT_DEADLINE_MS + 1,
        ))
        .await;
        tokio::time::resume();
        if let Some((first, second)) = waits {
            let a = first.await.err().unwrap();
            let b = second.await.err().unwrap();
            assert!(matches!(a, ChannelAcquisitionError::RetryableNetwork(_)));
            assert_eq!(a.to_string(), b.to_string());
            assert!(!a.observed_connection_loss());
        }
        wait_for_open_idle(calls, until).await;
        assert_eq!(
            peer.calls
                .cached_connections(&client.channel_key(method).unwrap()),
            0
        );
        assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
        drop(socket);
        let fresh = async {
            let (socket, _) = peer.listener.accept().await.unwrap();
            peer.serve(socket, &[RpcMethod::Heartbeat]).await;
        };
        tokio::select! {
            _ = fresh => unreachable!(),
            result = tokio::time::timeout_at(until, peer.probe()) => drop(result.unwrap()),
        }
        peer.drain().await;
    }
}

#[tokio::test]
async fn an_unused_successful_connection_exits_without_a_synthetic_request_or_another_registration()
{
    let peer = ControlPeer::new(tokio::runtime::Handle::current()).await;
    let client = Client::for_backend(peer.descriptor.clone(), peer.calls.clone());
    let until = DialDeadline::now() + Duration::from_secs(5);
    let method = RpcMethod::GetMemoryInfo;
    let mut waiting = Box::pin(client.ready_call(method, until));
    assert!(futures::poll!(&mut waiting).is_pending());
    let (socket, _) = tokio::time::timeout_at(until, peer.listener.accept())
        .await
        .unwrap()
        .unwrap();
    drop(waiting);
    let witness = async {
        let tls = peer.incoming.accept(socket).await.unwrap();
        // The stream may end before the peer reads a full HTTP/2 preface.
        if let Ok(mut h2) = h2::server::handshake(tls).await
            && let Some(next) = h2.accept().await
        {
            assert!(
                next.is_err(),
                "an abandoned dial wrote an application request"
            );
        }
    };
    tokio::time::timeout_at(until, witness).await.unwrap();
    wait_for_open_idle(peer.calls.transport_admission(), until).await;
    assert_eq!(
        peer.calls
            .cached_connections(&client.channel_key(method).unwrap()),
        0
    );
    assert!(futures::poll!(Box::pin(peer.listener.accept())).is_pending());
    peer.drain().await;
}

mod isolation;
