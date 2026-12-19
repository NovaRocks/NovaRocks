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

//! Exact manifest admission before body, handler or gate admission.

use super::super::*;
use hyper::http::HeaderValue;
use novarocks_rpc_codec::rpc::RPC_METHODS;
use std::future::{Ready, ready};
use std::sync::atomic::AtomicUsize;

const CONTROL_RESPONSE_CAP: usize = 1729;

#[derive(Default)]
struct Observed {
    clones: AtomicUsize,
    calls: AtomicUsize,
    polls: AtomicUsize,
    exits: AtomicUsize,
}
struct UnreadBody(Arc<Observed>);
impl HttpBody for UnreadBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        self.0.polls.fetch_add(1, Ordering::SeqCst);
        panic!("endpoint refusal and fixture handlers must not poll the body")
    }
}
impl Drop for UnreadBody {
    fn drop(&mut self) {
        self.0.exits.fetch_add(1, Ordering::SeqCst);
    }
}
struct Handler {
    observed: Arc<Observed>,
    forbidden: bool,
    expected_gate: Option<&'static str>,
    expected_control_response_max_bytes: Option<usize>,
}
impl Clone for Handler {
    fn clone(&self) -> Self {
        self.observed.clones.fetch_add(1, Ordering::SeqCst);
        assert!(
            !self.forbidden,
            "refused request must not clone the service"
        );
        Self {
            observed: self.observed.clone(),
            forbidden: false,
            expected_gate: self.expected_gate,
            expected_control_response_max_bytes: self.expected_control_response_max_bytes,
        }
    }
}
impl Service<Request<Body>> for Handler {
    type Response = Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        assert!(!self.forbidden, "refused request must not poll the handler");
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, request: Request<Body>) -> Self::Future {
        assert!(
            !self.forbidden,
            "refused request must not dispatch a handler"
        );
        self.observed.calls.fetch_add(1, Ordering::SeqCst);
        let ownership = request.extensions().get::<Arc<RpcIngressOwnership>>();
        assert_eq!(
            ownership.map(|owner| owner._permit.class),
            self.expected_gate
        );
        assert_eq!(
            ownership.and_then(|owner| owner.control_response_max_bytes()),
            self.expected_control_response_max_bytes,
        );
        drop(request);
        ready(Ok(Response::new(tonic::body::empty_body())))
    }
}
fn config(domain: RpcEndpointDomain) -> RpcIngressConfig {
    RpcIngressConfig {
        ordinary_running: usize::from(domain == RpcEndpointDomain::WorkerData),
        ordinary_waiting: 0,
        ordinary_response_max_bytes: 2048,
        control_response_max_bytes: CONTROL_RESPONSE_CAP,
        ..RpcIngressConfig::default()
    }
}
fn request(path: &str, observed: &Arc<Observed>) -> Request<Body> {
    Request::builder()
        .uri(path)
        .body(Body::new(UnreadBody(observed.clone())))
        .unwrap()
}
fn forbidden(domain: RpcEndpointDomain, observed: &Arc<Observed>) -> RpcIngressService<Handler> {
    RpcIngressService::new(
        Handler {
            observed: observed.clone(),
            forbidden: true,
            expected_gate: None,
            expected_control_response_max_bytes: None,
        },
        config(domain),
        "diagnostic-name-is-not-a-routing-prefix",
        false,
        domain,
    )
}

#[tokio::test]
async fn wrong_domain_requests_refuse_before_body_handler_and_gates() {
    for domain in [
        RpcEndpointDomain::WorkerData,
        RpcEndpointDomain::WorkerControl,
    ] {
        for contract in RPC_METHODS {
            if contract.method.is_allowed_at(domain) {
                continue;
            }
            let observed = Arc::new(Observed::default());
            let mut ingress = forbidden(domain, &observed);
            let mut input = request(contract.path, &observed);
            // Exact domain refusal wins over deadline/body-limit validation.
            input
                .headers_mut()
                .insert("grpc-timeout", HeaderValue::from_static("invalid"));
            input.headers_mut().insert(
                header::CONTENT_LENGTH,
                HeaderValue::from_static("18446744073709551615"),
            );
            let capacities = (ingress.ordinary.running.available_permits(),);
            let response = ingress.call(input);
            assert_eq!(
                observed.exits.load(Ordering::SeqCst),
                1,
                "body exits synchronously at refusal"
            );
            assert_eq!(observed.clones.load(Ordering::SeqCst), 0);
            assert_eq!(capacities, (ingress.ordinary.running.available_permits(),));
            assert_eq!(response.await.unwrap().headers()["grpc-status"], "12");
            assert_eq!(observed.calls.load(Ordering::SeqCst), 0);
            assert_eq!(observed.polls.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn unknown_paths_and_service_name_aliases_refuse_before_coordinator_bypass() {
    for domain in [
        RpcEndpointDomain::WorkerData,
        RpcEndpointDomain::WorkerControl,
    ] {
        for path in [
            "/Other/Heartbeat",
            "/novarocks.WorkerService/Unknown",
            "/novarocks.WorkerService/AnnounceBackend",
            "/",
        ] {
            let observed = Arc::new(Observed::default());
            let mut ingress = forbidden(domain, &observed);
            let response = ingress.call(request(path, &observed)).await.unwrap();
            assert_eq!(response.headers()["grpc-status"], "12");
            assert_eq!(observed.exits.load(Ordering::SeqCst), 1);
            assert_eq!(observed.polls.load(Ordering::SeqCst), 0);
            assert_eq!(observed.clones.load(Ordering::SeqCst), 0);
        }
    }
}

#[tokio::test]
async fn every_allowed_manifest_method_uses_its_domain_even_without_metrics() {
    for domain in [
        RpcEndpointDomain::WorkerData,
        RpcEndpointDomain::WorkerControl,
    ] {
        for contract in RPC_METHODS {
            if !contract.method.is_allowed_at(domain) {
                continue;
            }
            let observed = Arc::new(Observed::default());
            let mut ingress = RpcIngressService::new(
                Handler {
                    observed: observed.clone(),
                    forbidden: false,
                    expected_gate: match domain {
                        RpcEndpointDomain::WorkerData => {
                            Some(if contract.method == RpcMethod::FetchRootResult {
                                "root_result"
                            } else if matches!(
                                contract.method,
                                RpcMethod::SubscribeTaskStatus
                                    | RpcMethod::FetchTaskDynamicFilters
                                    | RpcMethod::GetFinalTaskInfo
                                    | RpcMethod::GetFinalNodeExecutionInfo
                            ) {
                                "observation"
                            } else if contract.method.is_exchange_control() {
                                "exchange_control"
                            } else {
                                "ordinary"
                            })
                        }
                        RpcEndpointDomain::WorkerControl => Some("control"),
                    },
                    expected_control_response_max_bytes: (domain
                        == RpcEndpointDomain::WorkerControl
                        || contract.method.is_exchange_control())
                    .then_some(CONTROL_RESPONSE_CAP),
                },
                config(domain),
                "Ignored",
                false,
                domain,
            );
            let response = ingress
                .call(request(contract.path, &observed))
                .await
                .unwrap();
            assert_eq!(response.status(), axum::http::StatusCode::OK);
            assert_eq!(observed.calls.load(Ordering::SeqCst), 1);
            assert_eq!(observed.polls.load(Ordering::SeqCst), 0);
            assert_eq!(observed.exits.load(Ordering::SeqCst), 1);
            drop(response);
            assert_eq!(
                ingress.ordinary.running.available_permits(),
                config(domain).ordinary_running
            );
        }
    }
}

#[tokio::test]
async fn heartbeat_uses_control_body_limit_and_never_ordinary_gate() {
    let observed = Arc::new(Observed::default());
    let mut limits = config(RpcEndpointDomain::WorkerControl);
    limits.control_request_max_bytes = 1;
    limits.ordinary_request_max_bytes = 1024;
    let mut ingress = RpcIngressService::new(
        Handler {
            observed: observed.clone(),
            forbidden: false,
            expected_gate: Some("control"),
            expected_control_response_max_bytes: Some(CONTROL_RESPONSE_CAP),
        },
        limits,
        "Ignored",
        false,
        RpcEndpointDomain::WorkerControl,
    );
    let mut input = request(RpcMethod::Heartbeat.contract().path, &observed);
    input
        .headers_mut()
        .insert(header::CONTENT_LENGTH, HeaderValue::from_static("7"));
    let response = ingress.call(input).await.unwrap();
    assert_eq!(response.headers()["grpc-status"], "8");
    assert_eq!(observed.calls.load(Ordering::SeqCst), 0);
    assert_eq!(observed.polls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn expired_first_poll_refuses_ready_bodies_before_handlers_in_every_class() {
    for contract in RPC_METHODS {
        let observed = Arc::new(Observed::default());
        let mut ingress = RpcIngressService::new(
            Handler {
                observed: observed.clone(),
                forbidden: false,
                expected_gate: None,
                expected_control_response_max_bytes: None,
            },
            config(contract.endpoint),
            "deadline",
            false,
            contract.endpoint,
        );
        let mut input = request(contract.path, &observed);
        input
            .headers_mut()
            .insert("grpc-timeout", HeaderValue::from_static("1n"));
        let future = ingress.call(input);
        tokio::time::sleep(Duration::from_micros(1)).await;
        let response = future.await.unwrap();
        assert_eq!(
            response.headers()["grpc-status"],
            "4",
            "{:?}",
            contract.method
        );
        assert_eq!(observed.calls.load(Ordering::SeqCst), 0);
        assert_eq!(observed.polls.load(Ordering::SeqCst), 0);
        assert_eq!(observed.exits.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn status_establishment_enforces_both_advertised_and_cumulative_request_length() {
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let service = tower::service_fn(move |request: Request<Body>| {
        observed.fetch_add(1, Ordering::SeqCst);
        async move {
            let mut body = Box::pin(request.into_body());
            let first = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(first.data_ref().unwrap().len(), GRPC_FRAME_HEADER_BYTES);
            let error = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx))
                .await
                .unwrap()
                .unwrap_err();
            let error = error.into_inner().downcast::<Status>().unwrap();
            Ok::<_, Infallible>((*error).into_http())
        }
    });
    let ingress = RpcIngressService::new(
        service,
        RpcIngressConfig::default(),
        "status",
        false,
        RpcEndpointDomain::WorkerData,
    );
    for advertised in [true, false] {
        let mut input = Request::builder().uri(RpcMethod::SubscribeTaskStatus.contract().path);
        if advertised {
            input = input.header(header::CONTENT_LENGTH, 128 + GRPC_FRAME_HEADER_BYTES + 1);
        }
        let chunks = tokio_stream::iter([
            Ok::<_, Infallible>(Bytes::from_static(&[0, 0, 0, 0, 128])),
            Ok(Bytes::from(vec![0; 129])),
        ]);
        let response = ingress
            .clone()
            .oneshot(input.body(Body::from_stream(chunks)).unwrap())
            .await
            .unwrap();
        assert_eq!(response.headers()["grpc-status"], "8");
        assert_eq!(
            response.headers()["x-novarocks-ingress-rejection"],
            "body_limit"
        );
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(!advertised));
    }
}
