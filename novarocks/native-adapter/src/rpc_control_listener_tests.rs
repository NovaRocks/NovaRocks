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

//! Actual independent authenticated Data/Control listener actors sharing one
//! process admission. External client buffers/tasks are fixture-owned; these
//! tests do not establish BackendHost deployment.

use super::*;
use bytes::Bytes;
use hyper::http::Request;
use novarocks_proto::{catalog, filter, novarocks as proto};
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_trust::RpcTrust;
use std::future::Future;
use std::io;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use tokio::io::AsyncReadExt;
use tonic::metadata::{Ascii, MetadataMap, MetadataValue};

const WATCHDOG: Duration = Duration::from_secs(8);
const ORIGINAL_FIELD: &str = "actual-authenticated-listener-original-field";

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(WATCHDOG, future)
        .await
        .expect("independent listener fixture exceeded its failure watchdog")
}

#[derive(Default)]
struct Observation {
    heartbeat: AtomicUsize,
    control: AtomicUsize,
    data: AtomicUsize,
    aliases: Mutex<Vec<MetadataValue<Ascii>>>,
}
#[derive(Clone)]
struct ProbeService(Arc<Observation>);
impl ProbeService {
    fn capture<T>(&self, request: &tonic::Request<T>) {
        assert!(
            request
                .extensions()
                .get::<Arc<crate::rpc_ingress::RpcIngressOwnership>>()
                .is_some()
        );
        let original = request.metadata().get("x-rpc-original").unwrap();
        assert_eq!(original.as_encoded_bytes(), ORIGINAL_FIELD.as_bytes());
        let alias = original.clone();
        assert_eq!(
            alias.as_encoded_bytes().as_ptr(),
            original.as_encoded_bytes().as_ptr()
        );
        self.0.aliases.lock().unwrap().push(alias);
    }
}

#[tonic::async_trait]
impl NovaRocksGrpc for ProbeService {
    type ExchangeStream = tokio_stream::Empty<Result<proto::ExchangeResponse, tonic::Status>>;

    async fn exchange(
        &self,
        _request: tonic::Request<tonic::Streaming<proto::ExchangeRequest>>,
    ) -> Result<tonic::Response<Self::ExchangeStream>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange is retired; use DeliverExchangeUnit",
        ))
    }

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
        Err(tonic::Status::unimplemented(
            "Exchange unit delivery is not installed",
        ))
    }

    async fn register_exchange_demand(
        &self,
        _request: tonic::Request<proto::RegisterExchangeDemandRequest>,
    ) -> Result<tonic::Response<proto::RegisterExchangeDemandResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange demand registration is not installed",
        ))
    }

    async fn subscribe_exchange_grants(
        &self,
        _request: tonic::Request<proto::SubscribeExchangeGrantsRequest>,
    ) -> Result<tonic::Response<Self::SubscribeExchangeGrantsStream>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange grant subscription is not installed",
        ))
    }

    type SubscribeTaskStatusStream =
        tokio_stream::Empty<Result<proto::TaskStatusStreamEvent, tonic::Status>>;

    async fn transmit_runtime_filter_envelope(
        &self,
        _request: tonic::Request<filter::RuntimeFilterEnvelope>,
    ) -> Result<tonic::Response<filter::RuntimeFilterEnvelopeResponse>, tonic::Status> {
        panic!("unexpected generated handler: transmit_runtime_filter_envelope")
    }
    async fn fetch_result(
        &self,
        _request: tonic::Request<proto::FetchResultRequest>,
    ) -> Result<tonic::Response<proto::FetchResultResponse>, tonic::Status> {
        panic!("unexpected generated handler: fetch_result")
    }
    async fn prune_catalogs(
        &self,
        _request: tonic::Request<catalog::PruneCatalogsRequest>,
    ) -> Result<tonic::Response<catalog::PruneCatalogsResponse>, tonic::Status> {
        panic!("unexpected generated handler: prune_catalogs")
    }
    async fn get_memory_info(
        &self,
        _request: tonic::Request<proto::GetMemoryInfoRequest>,
    ) -> Result<tonic::Response<proto::GetMemoryInfoResponse>, tonic::Status> {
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
        request: tonic::Request<proto::HeartbeatRequest>,
    ) -> Result<tonic::Response<proto::HeartbeatResponse>, tonic::Status> {
        self.capture(&request);
        self.0.heartbeat.fetch_add(1, Ordering::SeqCst);
        Ok(tonic::Response::new(proto::HeartbeatResponse::default()))
    }
    async fn apply_task_operations(
        &self,
        request: tonic::Request<proto::ApplyTaskOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        self.capture(&request);
        self.0.data.fetch_add(1, Ordering::SeqCst);
        Ok(tonic::Response::new(
            proto::ApplyTaskOperationsResponse::default(),
        ))
    }
    async fn apply_task_control_operations(
        &self,
        request: tonic::Request<proto::ApplyTaskControlOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        self.capture(&request);
        self.0.control.fetch_add(1, Ordering::SeqCst);
        Ok(tonic::Response::new(
            proto::ApplyTaskOperationsResponse::default(),
        ))
    }
    async fn subscribe_task_status(
        &self,
        _request: tonic::Request<proto::SubscribeTaskStatusRequest>,
    ) -> Result<tonic::Response<Self::SubscribeTaskStatusStream>, tonic::Status> {
        panic!("unexpected generated handler: subscribe_task_status")
    }
    async fn fetch_task_dynamic_filters(
        &self,
        _request: tonic::Request<proto::FetchTaskDynamicFiltersRequest>,
    ) -> Result<tonic::Response<proto::FetchTaskDynamicFiltersResponse>, tonic::Status> {
        panic!("unexpected generated handler: fetch_task_dynamic_filters")
    }
    async fn get_final_node_execution_info(
        &self,
        _request: tonic::Request<proto::GetFinalNodeExecutionInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalNodeExecutionInfoResponse>, tonic::Status> {
        panic!("unexpected generated handler: get_final_node_execution_info")
    }
    async fn get_final_task_info(
        &self,
        _request: tonic::Request<proto::GetFinalTaskInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalTaskInfoResponse>, tonic::Status> {
        panic!("unexpected generated handler: get_final_task_info")
    }
    async fn fetch_task_result(
        &self,
        _request: tonic::Request<proto::FetchTaskResultRequest>,
    ) -> Result<tonic::Response<proto::FetchResultResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "FetchTaskResult is retired; use FetchRootResult",
        ))
    }
    async fn fetch_root_result(
        &self,
        _request: tonic::Request<proto::FetchRootResultRequest>,
    ) -> Result<tonic::Response<proto::FetchRootResultResponse>, tonic::Status> {
        panic!("unexpected generated handler: fetch_root_result")
    }
}

fn stock() -> (RpcTransportAdmission, (), ()) {
    (RpcTransportAdmission::new().unwrap(), (), ())
}
fn start(
    factory: &RpcTransportAdmission,
    trust: &Arc<RpcTrust>,
    observation: &Arc<Observation>,
    domain: RpcEndpointDomain,
) -> RpcListener {
    let class = match domain {
        RpcEndpointDomain::WorkerData => TransportClass::Data,
        RpcEndpointDomain::WorkerControl => TransportClass::Control,
    };
    RpcListener::start_with_admission(
        "127.0.0.1",
        0,
        ProbeService(observation.clone()),
        trust.clone(),
        RpcIncomingAdapter::plaintext(),
        "diagnostic-test-label",
        domain,
        "independent-rpc-listener-test",
        || {},
        || {},
        RpcIngressConfig {
            worker_threads: 1,
            control_worker_threads: 1,
            ..RpcIngressConfig::default()
        },
        factory.clone(),
        class,
        None,
    )
    .unwrap()
}

struct Client {
    sender: h2::client::SendRequest<Bytes>,
    connection_job: tokio::task::JoinHandle<Result<(), h2::Error>>,
    address: SocketAddr,
}
impl Client {
    async fn connect(address: SocketAddr) -> Self {
        let stream = bounded(tokio::net::TcpStream::connect(address))
            .await
            .unwrap();
        let (sender, connection) = bounded(h2::client::handshake(stream)).await.unwrap();
        let connection_job = tokio::spawn(connection);
        Self {
            sender,
            connection_job,
            address,
        }
    }
    async fn rpc(
        &mut self,
        trust: Option<&RpcTrust>,
        method: RpcMethod,
        payload: bool,
    ) -> (u16, String) {
        bounded(std::future::poll_fn(|cx| self.sender.poll_ready(cx)))
            .await
            .unwrap();
        let mut metadata = MetadataMap::new();
        if let Some(trust) = trust {
            trust.apply_client_authorization(&mut metadata).unwrap();
        }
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
        request.headers_mut().insert(
            "x-rpc-original",
            hyper::http::HeaderValue::from_static(ORIGINAL_FIELD),
        );
        let (response, mut body) = self.sender.send_request(request, false).unwrap();
        if payload {
            // Actual protobuf decoder receives one complete empty message.
            body.send_data(Bytes::from_static(b"\0\0\0\0\0"), true)
                .unwrap();
        }
        // With payload=false the peer never sends any body byte; domain/auth
        // refusal must complete while the request's decoder would be Pending.
        let response = bounded(response).await.unwrap();
        let http = response.status().as_u16();
        let header_status = response.headers().get("grpc-status").cloned();
        let mut response_body = response.into_body();
        let legal_unread_reset = |error: &h2::Error, response_bytes: usize| {
            !payload
                && response_bytes == 0
                && header_status.as_ref().is_some_and(|value| {
                    value
                        .to_str()
                        .ok()
                        .and_then(|text| text.parse::<u8>().ok())
                        .is_some_and(|code| code <= 16)
                })
                && error.is_remote()
                && error.is_reset()
                && error.reason() == Some(h2::Reason::NO_ERROR)
        };
        let mut response_bytes = 0_usize;
        let mut unread_reset = false;
        while let Some(bytes) = bounded(response_body.data()).await {
            match bytes {
                Ok(bytes) => {
                    response_bytes = response_bytes.checked_add(bytes.len()).unwrap();
                    response_body
                        .flow_control()
                        .release_capacity(bytes.len())
                        .unwrap();
                }
                Err(error) => {
                    // Hyper may close the deliberately unread request after
                    // publishing a complete trailers-only gRPC refusal. Only
                    // that remote NO_ERROR reset may finish this empty reply.
                    assert!(
                        legal_unread_reset(&error, response_bytes),
                        "unexpected response body error: {error}"
                    );
                    unread_reset = true;
                    break;
                }
            }
        }
        let trailers = if unread_reset {
            None
        } else {
            match bounded(response_body.trailers()).await {
                Ok(trailers) => trailers,
                Err(error) => {
                    assert!(
                        legal_unread_reset(&error, response_bytes),
                        "unexpected response trailers error: {error}"
                    );
                    None
                }
            }
        };
        let status = header_status
            .or_else(|| {
                trailers
                    .as_ref()
                    .and_then(|headers| headers.get("grpc-status").cloned())
            })
            .unwrap();
        drop((body, response_body));
        (http, status.to_str().unwrap().to_owned())
    }
    async fn join(self) {
        drop(self.sender);
        let _ = bounded(self.connection_job).await.unwrap();
    }
}

async fn initial_settings(peer: &mut tokio::net::TcpStream) {
    let mut header = [0; 9];
    bounded(peer.read_exact(&mut header)).await.unwrap();
    assert_eq!(header[3], 4);
    assert_eq!(header[4], 0);
    let len =
        (usize::from(header[0]) << 16) | (usize::from(header[1]) << 8) | usize::from(header[2]);
    assert!(len <= 256);
    let mut payload = vec![0; len];
    bounded(peer.read_exact(&mut payload)).await.unwrap();
}
async fn half_open(address: SocketAddr) -> tokio::net::TcpStream {
    let mut peer = bounded(tokio::net::TcpStream::connect(address))
        .await
        .unwrap();
    initial_settings(&mut peer).await;
    peer
}
async fn acquisition_at(factory: &RpcTransportAdmission, class: TransportClass, expected: usize) {
    bounded(async {
        while factory.handshakes(class) != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn positions_at(factory: &RpcTransportAdmission, class: TransportClass, expected: usize) {
    bounded(async {
        while factory.connections(class) != expected {
            tokio::task::yield_now().await;
        }
    })
    .await;
}
async fn peer_exited(mut peer: tokio::net::TcpStream) {
    let mut bytes = Vec::new();
    if let Err(error) = bounded(peer.read_to_end(&mut bytes)).await {
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
    }
}
async fn saturated(blocked: TransportClass, expected: usize) {
    let (factory, _, _) = stock();
    let trust = crate::worker_test_support::test_backend_rpc_trust();
    trust
        .bind_process_identity(novarocks_rpc_trust::RpcProcessIdentity::Coordinator(
            novarocks_cluster_types::testkit::coordinator_process_id(),
        ))
        .unwrap();
    let data_observation = Arc::new(Observation::default());
    let control_observation = Arc::new(Observation::default());
    let mut data = start(
        &factory,
        &trust,
        &data_observation,
        RpcEndpointDomain::WorkerData,
    );
    let mut control = start(
        &factory,
        &trust,
        &control_observation,
        RpcEndpointDomain::WorkerControl,
    );
    let mut data_client = Client::connect(data.bound_addr()).await;
    let mut control_client = Client::connect(control.bound_addr()).await;
    // Real outer authentication runs before the exact domain guard.
    assert_eq!(
        data_client.rpc(None, RpcMethod::Heartbeat, false).await,
        (200, "16".into())
    );
    assert_eq!(
        data_client
            .rpc(Some(&trust), RpcMethod::Heartbeat, false)
            .await,
        (200, "12".into())
    );
    assert_eq!(
        control_client
            .rpc(Some(&trust), RpcMethod::ApplyTaskOperations, false)
            .await,
        (200, "12".into())
    );
    assert_eq!(data_observation.data.load(Ordering::SeqCst), 0);
    assert_eq!(control_observation.heartbeat.load(Ordering::SeqCst), 0);
    assert_eq!(control_observation.control.load(Ordering::SeqCst), 0);
    // A connection's bootstrap ends with its first authenticated request on
    // its own endpoint; until then it holds a handshake position and is closed
    // at the bootstrap deadline. Each live client completes it now.
    assert_eq!(
        data_client
            .rpc(Some(&trust), RpcMethod::ApplyTaskOperations, true)
            .await,
        (200, "0".into())
    );
    assert_eq!(
        control_client
            .rpc(Some(&trust), RpcMethod::Heartbeat, true)
            .await,
        (200, "0".into())
    );
    acquisition_at(&factory, TransportClass::Data, 0).await;
    acquisition_at(&factory, TransportClass::Control, 0).await;

    let (address, opposite, live, observation) = match blocked {
        TransportClass::Data => (
            data.bound_addr(),
            TransportClass::Control,
            &mut control_client,
            &control_observation,
        ),
        TransportClass::Control => (
            control.bound_addr(),
            TransportClass::Data,
            &mut data_client,
            &data_observation,
        ),
    };
    // Every position below is an actual accepted TCP socket withholding the
    // H2 preface, rather than an unpolled configuration standing in for IO.
    let mut pending = tokio::task::JoinSet::new();
    for _ in 0..expected {
        pending.spawn(half_open(address));
    }
    let mut peers = Vec::with_capacity(expected);
    while let Some(peer) = bounded(pending.join_next()).await {
        peers.push(peer.unwrap());
    }
    acquisition_at(&factory, blocked, expected).await;
    assert_eq!(factory.handshakes(opposite), 0);
    peers.push(half_open(address).await);
    acquisition_at(&factory, blocked, expected + 1).await;
    match opposite {
        TransportClass::Control => {
            assert_eq!(
                live.rpc(Some(&trust), RpcMethod::Heartbeat, true).await,
                (200, "0".into())
            );
            assert_eq!(
                live.rpc(Some(&trust), RpcMethod::ApplyTaskControlOperations, true)
                    .await,
                (200, "0".into())
            );
            assert_eq!(observation.heartbeat.load(Ordering::SeqCst), 2);
            assert_eq!(observation.control.load(Ordering::SeqCst), 1);
        }
        TransportClass::Data => {
            assert_eq!(
                live.rpc(Some(&trust), RpcMethod::ApplyTaskOperations, true)
                    .await,
                (200, "0".into())
            );
            assert_eq!(observation.data.load(Ordering::SeqCst), 2);
        }
    }
    // Both entrypoints receive their stop signal before either actor join.
    data.begin_stop();
    control.begin_stop();
    assert!(data.shutdown_tx.is_none() && control.shutdown_tx.is_none());
    bounded(tokio::task::spawn_blocking(move || {
        data.stop().unwrap();
        control.stop().unwrap();
    }))
    .await
    .unwrap();
    data_client.join().await;
    control_client.join().await;
    for peer in peers {
        peer_exited(peer).await;
    }
    acquisition_at(&factory, TransportClass::Data, 0).await;
    acquisition_at(&factory, TransportClass::Control, 0).await;
    positions_at(&factory, blocked, 0).await;
    positions_at(&factory, opposite, 0).await;
    assert_eq!(data_observation.heartbeat.load(Ordering::SeqCst), 0);
    assert_eq!(control_observation.data.load(Ordering::SeqCst), 0);
    data_observation.aliases.lock().unwrap().clear();
    control_observation.aliases.lock().unwrap().clear();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_data_32_half_open_and_one_more_preserve_authenticated_control_listener_progress() {
    saturated(TransportClass::Data, 32).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_control_8_half_open_and_one_more_preserve_data_listener() {
    saturated(TransportClass::Control, 8).await;
}

#[test]
fn mismatched_domain_and_stock_class_refuse_before_address_resolution() {
    let (factory, _, _) = stock();
    let trust = crate::worker_test_support::test_backend_rpc_trust();
    for (domain, class) in [
        (RpcEndpointDomain::WorkerData, TransportClass::Control),
        (RpcEndpointDomain::WorkerControl, TransportClass::Data),
    ] {
        let outcome = RpcListener::start_with_admission(
            "not-a-real-rpc-endpoint.invalid",
            0,
            ProbeService(Arc::new(Observation::default())),
            trust.clone(),
            RpcIncomingAdapter::plaintext(),
            "backend",
            domain,
            "unused-test-thread",
            || {},
            || {},
            RpcIngressConfig::default(),
            factory.clone(),
            class,
            None,
        );
        assert_eq!(
            outcome.err().unwrap(),
            "RPC endpoint domain and transport admission class disagree"
        );
    }
    assert_eq!(factory.connections(TransportClass::Data), 0);
    assert_eq!(factory.connections(TransportClass::Control), 0);
}

#[cfg(novarocks_dev_controls)]
#[tokio::test(start_paused = true)]
async fn descriptor_exhaustion_only_pauses_accept_and_shutdown_interrupts_backoff() {
    use novarocks_transport_io::accept::testkit::{drive_io, exhausted};
    use std::sync::atomic::Ordering;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::watch;
    use tokio::time::{Duration, Instant, advance};

    async fn request(socket: TcpStream) {
        let (mut sender, connection) = h2::client::handshake::<_>(socket).await.unwrap();
        let driver = tokio::spawn(connection);
        let request = Request::builder()
            .uri("http://localhost/test")
            .method("POST")
            .body(())
            .unwrap();
        let (response, stream) = sender.send_request(request, true).unwrap();
        let response = response.await.unwrap();
        assert_eq!(response.status(), 200);
        drop((response, sender, stream));
        driver.await.unwrap().unwrap();
    }
    for recover in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let first = TcpStream::connect(address).await.unwrap();
        let (listener, attempts) = exhausted(listener, 66);
        let (stop, shutdown) = watch::channel(false);
        let serving = tokio::spawn(serve_rpc_listener(
            listener,
            tower::service_fn(|_| async {
                Ok::<_, std::convert::Infallible>(tonic::Status::ok("").into_http())
            }),
            RpcIncomingAdapter::plaintext(),
            shutdown,
            Arc::new(|| {}),
            "test",
            None,
            None,
        ));
        drive_io(request(first)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        if recover {
            let second = drive_io(TcpStream::connect(address)).await.unwrap();
            for expected in 1..=66 {
                advance(Duration::from_millis(99)).await;
                tokio::task::yield_now().await;
                assert_eq!(attempts.load(Ordering::SeqCst), expected);
                advance(Duration::from_millis(1)).await;
                tokio::task::yield_now().await;
            }
            drive_io(request(second)).await;
        }
        let now = Instant::now();
        stop.send(true).unwrap();
        drive_io(serving).await.unwrap().unwrap();
        assert_eq!(Instant::now(), now);
        TcpListener::bind(address).await.unwrap();
    }
}
#[cfg(novarocks_dev_controls)]
#[tokio::test(start_paused = true)]
async fn ordinary_accept_error_retains_listener_policy() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listener = novarocks_transport_io::accept::testkit::broken(listener);
    let (_stop, shutdown) = tokio::sync::watch::channel(false);
    let error = serve_rpc_listener(
        listener,
        tower::service_fn(|_| async {
            Ok::<_, std::convert::Infallible>(tonic::Status::ok("").into_http())
        }),
        RpcIncomingAdapter::plaintext(),
        shutdown,
        Arc::new(|| {}),
        "test",
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(error.contains("64 times in a row"));
}
