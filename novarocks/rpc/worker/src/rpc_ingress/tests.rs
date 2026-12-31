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

//! Ingress ownership and DATA backings have separate release points.

mod endpoint_domain;
mod streams;

use super::*;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

struct OneDataFrame(Option<Bytes>);

impl HttpBody for OneDataFrame {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Ready(self.0.take().map(|bytes| Ok(Frame::data(bytes))))
    }
}

#[test]
fn method_manifest_is_the_only_ingress_classification_source() {
    let data = RpcIngressService::new(
        (),
        RpcIngressConfig::default(),
        "Ignored",
        false,
        RpcEndpointDomain::WorkerData,
    );
    let control = RpcIngressService::new(
        (),
        RpcIngressConfig::default(),
        "Ignored",
        false,
        RpcEndpointDomain::WorkerControl,
    );
    for method in [RpcMethod::Heartbeat, RpcMethod::ApplyTaskControlOperations] {
        assert!(matches!(control.classify(method), MethodClass::Control));
    }
    for method in [
        RpcMethod::ApplyTaskOperations,
        RpcMethod::DeliverExchangeUnit,
    ] {
        assert!(matches!(data.classify(method), MethodClass::Ordinary));
    }
    assert!(matches!(
        data.classify(RpcMethod::RegisterExchangeDemand),
        MethodClass::Control
    ));
    assert!(matches!(
        data.classify(RpcMethod::FetchRootResult),
        MethodClass::RootResult
    ));
    assert!(matches!(
        data.classify(RpcMethod::SubscribeTaskStatus),
        MethodClass::Stream
    ));
    assert!(matches!(
        data.classify(RpcMethod::SubscribeExchangeGrants),
        MethodClass::ControlStream
    ));
    assert_eq!(RpcMethod::from_path("/Other/Heartbeat"), None);
}

#[tokio::test]
async fn exchange_subscription_releases_execution_at_establishment_and_stream_on_final_frame_drop()
{
    use novarocks_rpc_transport::rpc_lane::{RpcLane, RpcTransportObserver, StreamDirection};
    use std::sync::atomic::AtomicI64;

    #[derive(Default)]
    struct Positions(AtomicI64);
    impl RpcTransportObserver for Positions {
        fn lane_streams(&self, lane: RpcLane, direction: StreamDirection, delta: i64) {
            if lane == RpcLane::Exchange && direction == StreamDirection::Incoming {
                self.0.fetch_add(delta, Ordering::AcqRel);
            }
        }
    }
    let positions = Arc::new(Positions::default());
    let admission = RpcTransportAdmission::backend(Some(positions.clone())).unwrap();
    let service = tower::service_fn(|request: Request<Body>| async move {
        assert!(
            request
                .extensions()
                .get::<Arc<RpcIngressOwnership>>()
                .is_some()
        );
        Ok::<_, Infallible>(Response::new(tonic::body::boxed(OneDataFrame(Some(
            Bytes::from_static(b"grant snapshot"),
        )))))
    });
    let ingress = RpcIngressService::new(
        service,
        RpcIngressConfig {
            ..RpcIngressConfig::default()
        },
        "exchange",
        false,
        RpcEndpointDomain::WorkerData,
    )
    .with_lane_streams(Some(admission));
    let request = Request::builder()
        .uri(RpcMethod::SubscribeExchangeGrants.contract().path)
        .body(Body::empty())
        .unwrap();
    let mut body = ingress.clone().oneshot(request).await.unwrap().into_body();
    assert_eq!(positions.0.load(Ordering::Acquire), 1);
    let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    let held = frame.slice(6..);
    drop(frame);
    drop(body);
    assert_eq!(positions.0.load(Ordering::Acquire), 1);
    assert_eq!(held, Bytes::from_static(b"snapshot"));
    drop(held);
    assert_eq!(positions.0.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn root_ingress_progresses_past_200_with_other_methods_active() {
    let admission = RpcTransportAdmission::new().unwrap();
    let holders = Arc::new(Mutex::new(Vec::new()));
    let observed = holders.clone();
    let service = tower::service_fn(move |request: Request<Body>| {
        if request.uri().path() == RpcMethod::SubscribeTaskStatus.contract().path {
            let owner = request
                .extensions()
                .get::<Arc<RpcIngressOwnership>>()
                .unwrap();
            assert_eq!(owner.listener_connection.map(|id| id.0), Some(17));
        }
        if request.uri().path() == RpcMethod::FetchRootResult.contract().path {
            let owner = request
                .extensions()
                .get::<Arc<RpcIngressOwnership>>()
                .unwrap();
            observed.lock().unwrap().push(Arc::downgrade(owner));
        }
        async {
            Ok::<_, Infallible>(Response::new(tonic::body::boxed(OneDataFrame(Some(
                Bytes::from_static(b"payload"),
            )))))
        }
    });
    let config = RpcIngressConfig {
        ..Default::default()
    };
    let data = RpcIngressService::new(
        service.clone(),
        config,
        "test",
        false,
        RpcEndpointDomain::WorkerData,
    )
    .with_lane_streams(Some(admission.clone()));
    let request = |method: RpcMethod| {
        Request::builder()
            .uri(method.contract().path)
            .extension(ListenerConnectionId(17))
            .body(Body::empty())
            .unwrap()
    };
    let ordinary = data
        .clone()
        .oneshot(request(RpcMethod::ApplyTaskOperations))
        .await
        .unwrap();
    for method in [
        RpcMethod::SubscribeTaskStatus,
        RpcMethod::FetchTaskDynamicFilters,
        RpcMethod::GetFinalTaskInfo,
        RpcMethod::GetTaskInfo,
        RpcMethod::GetFinalNodeExecutionInfo,
    ] {
        let response = data.clone().oneshot(request(method)).await.unwrap();
        assert!(response.headers().get("grpc-status").is_none());
    }
    let mut bodies = Vec::new();
    for _ in 0..256 {
        let response = data
            .clone()
            .oneshot(request(RpcMethod::FetchRootResult))
            .await
            .unwrap();
        assert_eq!(response.status(), axum::http::StatusCode::OK);
        assert!(response.headers().get("grpc-status").is_none());
        bodies.push(response.into_body());
    }
    let control = RpcIngressService::new(
        service,
        config,
        "test",
        false,
        RpcEndpointDomain::WorkerControl,
    )
    .with_lane_streams(Some(admission.clone()));
    let response = control
        .clone()
        .oneshot(request(RpcMethod::Heartbeat))
        .await
        .unwrap();
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let mut data_frames = Vec::new();
    for mut body in bodies {
        let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
            .await
            .unwrap()
            .unwrap();
        data_frames.push(frame);
        assert!(
            std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
                .await
                .is_none()
        );
        drop(body);
    }
    assert_eq!(holders.lock().unwrap().len(), 256);
    assert!(
        holders
            .lock()
            .unwrap()
            .iter()
            .all(|h| h.upgrade().is_some())
    );
    drop(data_frames);
    assert!(
        holders
            .lock()
            .unwrap()
            .iter()
            .all(|h| h.upgrade().is_none())
    );
    drop(ordinary);
    drop(response);
}

#[tokio::test]
async fn oversized_root_request_refuses_before_handler_dispatch() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let service = tower::service_fn(move |_request: Request<Body>| {
        let calls = Arc::clone(&observed);
        async move {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok::<_, Infallible>(Response::new(tonic::body::empty_body()))
        }
    });
    let ingress = RpcIngressService::new(
        service,
        RpcIngressConfig::default(),
        "test",
        false,
        RpcEndpointDomain::WorkerData,
    );
    let response = ingress
        .clone()
        .oneshot(
            Request::builder()
                .uri(RpcMethod::FetchRootResult.contract().path)
                .header(
                    header::CONTENT_LENGTH,
                    novarocks_result_types::RootProfileV1::ENVELOPE_BYTES
                        + GRPC_FRAME_HEADER_BYTES
                        + 1,
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.headers().get("grpc-status").unwrap(), "8");
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    drop(response);
}

#[test]
fn grpc_timeout_parser_preserves_units_and_rejects_bad_headers() {
    assert_eq!(
        parse_grpc_timeout(&"10S".parse().unwrap()).unwrap(),
        Duration::from_secs(10)
    );
    assert_eq!(
        parse_grpc_timeout(&"250m".parse().unwrap()).unwrap(),
        Duration::from_millis(250)
    );
    assert!(parse_grpc_timeout(&"123456789S".parse().unwrap()).is_err());
    assert!(parse_grpc_timeout(&"10x".parse().unwrap()).is_err());
    assert!(parse_grpc_timeout(&"0".parse().unwrap()).is_err());
}

#[tokio::test]
async fn deliver_counts_the_frame_prefix_against_declared_and_streamed_body_lengths() {
    let config = RpcIngressConfig {
        exchange: novarocks_rpc_codec::budget::ExchangeReceiveLimits {
            content_length: 4096,
            ..crate::TransportMessageLimits::DEFAULT.exchange
        },
        ..Default::default()
    };
    let service = tower::service_fn(|request: Request<Body>| async move {
        let mut body = request.into_body();
        while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
        {
            if let Err(error) = frame {
                return Ok::<_, Infallible>(Status::from_error(error.into_inner()).into_http());
            }
        }
        Ok(Status::unimplemented("reached").into_http())
    });
    let ingress = RpcIngressService::new(
        service,
        config,
        "test",
        false,
        RpcEndpointDomain::WorkerData,
    );
    for declared in [true, false] {
        for bytes in [4101, 4102] {
            let mut request =
                Request::builder().uri(RpcMethod::DeliverExchangeUnit.contract().path);
            if declared {
                request = request.header(header::CONTENT_LENGTH, bytes);
            }
            let body = if declared && bytes == 4102 {
                Body::empty()
            } else {
                Body::from(vec![0u8; bytes])
            };
            let reply = ingress
                .clone()
                .oneshot(request.body(body).unwrap())
                .await
                .unwrap();
            assert_eq!(
                reply.headers()["grpc-status"],
                if bytes == 4101 { "12" } else { "8" }
            );
            if bytes == 4102 {
                assert_eq!(
                    reply.headers()["x-novarocks-ingress-rejection"],
                    "body_limit"
                );
            }
        }
    }
}

#[tokio::test]
async fn over_limit_request_body_stops_before_decoder() {
    let mut body = LimitedRequestBody::new(Body::from("123456"), 5, "ordinary", false);
    let first = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
    assert!(matches!(first, Some(Err(status)) if status.code() == tonic::Code::ResourceExhausted));
    let second = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
    assert!(
        second.is_none(),
        "an over-limit body must not resume reading"
    );
}

#[tokio::test]
async fn admitted_empty_grpc_refusal_ends_in_headers_without_data() {
    let inner = tower::service_fn(|_request: Request<Body>| async {
        Ok::<_, Infallible>(Status::not_found("unknown context root").into_http())
    });
    let ingress = RpcIngressService::new(
        inner,
        RpcIngressConfig::default(),
        "test",
        false,
        RpcEndpointDomain::WorkerData,
    );
    let service = hyper::service::service_fn(move |request: Request<hyper::body::Incoming>| {
        let ingress = ingress.clone();
        async move { ingress.oneshot(request.map(Body::new)).await }
    });
    let (client_io, server_io) = tokio::io::duplex(65536);
    let server = tokio::spawn(async move {
        hyper::server::conn::http2::Builder::new(hyper_util::rt::TokioExecutor::new())
            .serve_connection(hyper_util::rt::TokioIo::new(server_io), service)
            .await
    });
    let (mut client, connection) = h2::client::handshake(client_io).await.unwrap();
    let connection_job = tokio::spawn(connection);
    let request = Request::builder()
        .method("POST")
        .uri(RpcMethod::FetchRootResult.contract().path)
        .header(header::CONTENT_TYPE, "application/grpc")
        .body(())
        .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let response = tokio::time::timeout(Duration::from_secs(2), response)
        .await
        .unwrap()
        .unwrap();
    let status = response.headers().get("grpc-status").unwrap().clone();
    let mut body = response.into_body();
    let ended_in_headers = body.is_end_stream();
    let data = tokio::time::timeout(Duration::from_secs(2), body.data())
        .await
        .unwrap();
    drop(body);
    drop(client);
    connection_job.abort();
    server.abort();
    let _ = connection_job.await;
    let _ = server.await;
    assert_eq!(status, "5");
    assert!(
        ended_in_headers,
        "empty gRPC refusal lost HEADERS END_STREAM through the owner wrapper"
    );
    assert!(data.is_none(), "empty gRPC refusal emitted a DATA frame");
}

#[tokio::test]
async fn response_data_backing_retains_original_context_until_last_alias_exits() {
    let class = "test_response_owner";
    worker_metrics::initialize_rpc_messages(class, 1024);
    let registry = prometheus::Registry::new();
    worker_metrics::register(&registry).unwrap();
    let check = |kind: &str, count: u64| {
        let text = worker_metrics::render_metrics(&registry).unwrap();
        assert!(
            text.lines()
                .any(|line| line.starts_with("novarocks_rpc_response_backings{")
                    && line.contains(class)
                    && line.contains(kind)
                    && line.ends_with(&format!(" {count}")))
        );
    };
    let ownership = Arc::new(RpcIngressOwnership {
        _activity: None,
        listener_connection: None,
        arrival: Instant::now(),
        deadline: Instant::now() + Duration::from_secs(1),
        control: false,
        response_limit: RpcIngressConfig::default().ordinary_response_max_bytes,
        message_limits: RpcIngressConfig::default().message_limits(),
    });
    let mut body = OwnedResponseBody::new(
        tonic::body::boxed(OneDataFrame(Some(Bytes::from_static(b"payload")))),
        Arc::clone(&ownership),
        class,
        true,
    );
    let original = Arc::downgrade(&ownership);
    drop(ownership);
    check("body", 1);
    let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx))
        .await
        .unwrap()
        .unwrap();
    drop(body);
    check("body", 0);
    let alias = frame.data_ref().unwrap().clone();
    drop(frame);
    check("data_backing", 1);
    assert!(original.upgrade().is_some());
    drop(alias);
    check("data_backing", 0);
    assert!(original.upgrade().is_none());
}

#[tokio::test]
async fn deadline_starts_at_call_and_stops_a_stalled_body() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&calls);
    let service = tower::service_fn(move |request: Request<Body>| {
        let observed = Arc::clone(&observed);
        async move {
            observed.fetch_add(1, Ordering::Relaxed);
            let mut body = Box::pin(request.into_body());
            let _ = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx)).await;
            Ok::<_, Infallible>(Response::new(tonic::body::empty_body()))
        }
    });
    let config = RpcIngressConfig::default();
    let mut request = Request::new(Body::new(PendingBody));
    *request.uri_mut() = RpcMethod::ApplyTaskOperations
        .contract()
        .path
        .parse()
        .unwrap();
    request
        .headers_mut()
        .insert("grpc-timeout", "10m".parse().unwrap());
    let mut ingress = RpcIngressService::new(
        service,
        config,
        "Ignored",
        true,
        RpcEndpointDomain::WorkerData,
    );
    let future = ingress.call(request);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let response = tokio::time::timeout(Duration::from_millis(200), future)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        response.headers().get("grpc-status").unwrap(),
        "4",
        "an already-expired request must not reach the decoder"
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

struct PendingBody;

impl HttpBody for PendingBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Poll::Pending
    }
}

#[tokio::test(start_paused = true)]
async fn a_partial_frame_expires_at_the_original_deadline_and_releases_the_reader() {
    let config = RpcIngressConfig {
        ..Default::default()
    };
    let inner = tower::service_fn(|request: Request<Body>| async {
        axum::body::to_bytes(request.into_body(), usize::MAX)
            .await
            .unwrap();
        Ok::<_, Infallible>(Response::new(tonic::body::empty_body()))
    });
    let mut service = RpcIngressService::new(
        inner,
        config,
        "partial",
        false,
        RpcEndpointDomain::WorkerData,
    );
    let request = |body| {
        Request::builder()
            .uri(RpcMethod::ApplyTaskOperations.contract().path)
            .header("grpc-timeout", "1S")
            .body(body)
            .unwrap()
    };
    let (writer, reader) = tokio::sync::mpsc::channel(1);
    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(reader));
    writer
        .try_send(Ok::<_, Infallible>(Bytes::from_static(&[0, 0, 0, 0, 2])))
        .unwrap();
    let mut call = service.call(request(body));
    assert!(futures::poll!(&mut call).is_pending());
    tokio::time::advance(Duration::from_millis(750)).await;
    writer.try_send(Ok(Bytes::from_static(&[8]))).unwrap();
    assert!(futures::poll!(&mut call).is_pending());
    tokio::time::advance(Duration::from_millis(500)).await;
    let Poll::Ready(Ok(reply)) = futures::poll!(&mut call) else {
        panic!("a partial frame refreshed the deadline")
    };
    assert_eq!(reply.headers()["grpc-status"], "4");
    assert!(writer.is_closed());
    let reply = service.call(request(Body::empty())).await.unwrap();
    assert!(!reply.headers().contains_key("grpc-status"));
}
