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

//! Per-listener admission before Tonic reads or decodes a request body.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::http::{Request, Response, header};
use bytes::Bytes;
use hyper::body::Frame;
use novarocks_rpc_codec::rpc::{RpcBodyKind, RpcEndpointDomain, RpcMethod};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::codegen::Body as HttpBody;
use tonic::{Code, Status};
use tower::{Service, ServiceExt};

use crate::metrics as worker_metrics;
use crate::rpc_server::RpcIngressConfig;
use novarocks_rpc_transport::ingress::IngressRejection;
use novarocks_rpc_transport::rpc_lane::RpcLaneStreamBody;
use novarocks_rpc_transport::rpc_transport_admission::RpcTransportAdmission;

const LOCAL_ENTRY_CAP: Duration = Duration::from_secs(300);
const GRPC_FRAME_HEADER_BYTES: usize = 5;

/// Listener-local diagnostic identity. It does not authorize the caller,
/// lane, stream admission, or any NodeExecution operation.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ListenerConnectionId(pub u64);

/// A request's original arrival and its locally bounded header deadline.
/// The permit follows every clone held by a handler, closure, or response.
pub struct RpcIngressOwnership {
    pub(crate) listener_connection: Option<ListenerConnectionId>,
    _permit: RunningPermit,
    arrival: Instant,
    deadline: Instant,
    control: bool,
    response_limit: usize,
    message_limits: crate::TransportMessageLimits,
}

impl novarocks_worker::WorkerIngressBacking for RpcIngressOwnership {}

pub(crate) fn check_deadline(deadline: Instant) -> Result<(), Status> {
    if Instant::now() >= deadline {
        return Err(Status::deadline_exceeded(
            "RPC ingress deadline elapsed before dispatch",
        ));
    }
    Ok(())
}

/// Created once per data listener, before the service is cloned. Merely
/// receiving a request never occupies the blocking executor.
#[derive(Clone)]
pub(crate) struct DataJobs(Arc<Semaphore>);

impl DataJobs {
    pub(crate) fn new(threads: usize) -> Self {
        Self(Arc::new(Semaphore::new(threads)))
    }

    pub(crate) fn close(&self) {
        self.0.close();
    }

    pub(crate) fn try_submit(
        &self,
        method: &'static str,
        deadline: Instant,
    ) -> Result<DataJob, Status> {
        use tokio::sync::TryAcquireError;
        check_deadline(deadline)?;
        let permit = match self.0.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::Closed) => {
                return Err(Status::unavailable("data executor closed"));
            }
            Err(TryAcquireError::NoPermits) => {
                check_deadline(deadline)?;
                worker_metrics::data_job_event(method, "full");
                return Err(
                    novarocks_rpc_transport::ingress::IngressRejection::DataJobsFull
                        .status("data executor busy"),
                );
            }
        };
        worker_metrics::data_job_change(method, 1);
        Ok(DataJob {
            method,
            _permit: permit,
        })
    }
}

pub(crate) struct DataJob {
    method: &'static str,
    _permit: OwnedSemaphorePermit,
}

impl Drop for DataJob {
    fn drop(&mut self) {
        worker_metrics::data_job_change(self.method, -1);
        worker_metrics::data_job_event(self.method, "exited");
    }
}

impl RpcIngressOwnership {
    pub fn arrival(&self) -> Instant {
        self.arrival
    }

    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    pub(crate) const fn response_max_bytes(&self) -> usize {
        self.response_limit
    }

    pub(crate) const fn control_response_max_bytes(&self) -> Option<usize> {
        if self.control {
            Some(self.response_max_bytes())
        } else {
            None
        }
    }

    /// Both Apply decoders use the same role-local limits as the listener.
    pub(crate) fn apply_budget(&self) -> Result<novarocks_rpc_codec::TransportBudget, Status> {
        novarocks_rpc_codec::TransportBudget::new(self.message_limits)
            .ok_or_else(|| Status::internal("invalid Apply ingress message limits"))
    }
}

#[derive(Clone)]
struct Gate {
    running: Arc<Semaphore>,
    waiting: Arc<Semaphore>,
    class: &'static str,
    metrics: bool,
    wait_started: Arc<Mutex<BTreeMap<u64, i64>>>,
    next_wait_id: Arc<AtomicU64>,
}

impl Gate {
    fn new(
        running: usize,
        waiting: usize,
        class: &'static str,
        metrics: bool,
        request_limit: usize,
    ) -> Self {
        if metrics {
            worker_metrics::initialize_rpc_ingress_class(class, running, waiting, request_limit);
        }
        Self {
            running: Arc::new(Semaphore::new(running)),
            waiting: Arc::new(Semaphore::new(waiting)),
            class,
            metrics,
            wait_started: Arc::new(Mutex::new(BTreeMap::new())),
            next_wait_id: Arc::new(AtomicU64::new(0)),
        }
    }

    async fn acquire(&self, deadline: Instant) -> Result<RunningPermit, Status> {
        if Instant::now() >= deadline {
            self.reject("waiting_deadline");
            return Err(Status::new(
                Code::DeadlineExceeded,
                "RPC ingress deadline elapsed",
            ));
        }
        if let Ok(permit) = Arc::clone(&self.running).try_acquire_owned() {
            if Instant::now() >= deadline {
                self.reject("waiting_deadline");
                return Err(Status::new(
                    Code::DeadlineExceeded,
                    "RPC ingress deadline elapsed",
                ));
            }
            return Ok(RunningPermit::new(permit, self.class, self.metrics));
        }
        let wait_permit = Arc::clone(&self.waiting).try_acquire_owned().map_err(|_| {
            self.reject("waiting_capacity");
            IngressRejection::WaitingCapacity.status("RPC ingress waiting capacity exhausted")
        })?;
        let _wait = WaitingPermit::new(wait_permit, self.clone());
        let permit =
            tokio::time::timeout_at(deadline.into(), Arc::clone(&self.running).acquire_owned())
                .await
                .map_err(|_| {
                    self.reject("waiting_deadline");
                    Status::new(
                        Code::DeadlineExceeded,
                        "RPC ingress waiting deadline elapsed",
                    )
                })?
                .map_err(|_| {
                    self.reject("closed");
                    Status::new(Code::Unavailable, "RPC ingress admission closed")
                })?;
        if Instant::now() >= deadline {
            self.reject("waiting_deadline");
            return Err(Status::new(
                Code::DeadlineExceeded,
                "RPC ingress deadline elapsed",
            ));
        }
        drop(_wait);
        Ok(RunningPermit::new(permit, self.class, self.metrics))
    }

    fn reject(&self, reason: &'static str) {
        if self.metrics {
            worker_metrics::rpc_ingress_rejected(self.class, reason);
        }
    }
}

fn unix_time_seconds() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs().min(i64::MAX as u64) as i64)
}

struct RunningPermit {
    _permit: Option<OwnedSemaphorePermit>,
    class: &'static str,
    metrics: bool,
}

impl RunningPermit {
    fn new(
        permit: impl Into<Option<OwnedSemaphorePermit>>,
        class: &'static str,
        metrics: bool,
    ) -> Self {
        if metrics {
            worker_metrics::rpc_ingress_slot_change(class, "running", 1);
        }
        Self {
            _permit: permit.into(),
            class,
            metrics,
        }
    }
}

impl Drop for RunningPermit {
    fn drop(&mut self) {
        if self.metrics {
            worker_metrics::rpc_ingress_slot_change(self.class, "running", -1);
        }
    }
}

struct WaitingPermit {
    _permit: OwnedSemaphorePermit,
    gate: Gate,
    id: u64,
    started: Instant,
}

impl WaitingPermit {
    fn new(permit: OwnedSemaphorePermit, gate: Gate) -> Self {
        let id = gate.next_wait_id.fetch_add(1, Ordering::Relaxed);
        let started = Instant::now();
        if gate.metrics {
            let mut started_waits = gate.wait_started.lock().expect("RPC metrics wait lock");
            started_waits.insert(id, unix_time_seconds());
            worker_metrics::rpc_ingress_slot_change(gate.class, "waiting", 1);
            let oldest = started_waits.values().copied().min().unwrap_or(0);
            worker_metrics::rpc_ingress_oldest_wait_since(gate.class, oldest);
        }
        Self {
            _permit: permit,
            gate,
            id,
            started,
        }
    }
}

impl Drop for WaitingPermit {
    fn drop(&mut self) {
        if self.gate.metrics {
            let mut started_waits = self
                .gate
                .wait_started
                .lock()
                .expect("RPC metrics wait lock");
            started_waits.remove(&self.id);
            worker_metrics::rpc_ingress_slot_change(self.gate.class, "waiting", -1);
            let oldest = started_waits.values().copied().min().unwrap_or(0);
            worker_metrics::rpc_ingress_oldest_wait_since(self.gate.class, oldest);
            worker_metrics::rpc_ingress_waited(self.gate.class, self.started.elapsed());
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum MethodClass {
    Ordinary,
    Observation,
    RootResult,
    Control,
    ControlStream,
    Stream,
}

impl MethodClass {
    fn is_control(self) -> bool {
        matches!(self, Self::Control | Self::ControlStream)
    }
}

/// Sits after RPC authentication and before the generated Tonic service.
///
/// The response holder survives until the body ends, errors (including a
/// client reset), or is dropped. For lanes with local stream positions the
/// holder carries a position for the same lifetime. Isolated FE unary calls
/// rely on HTTP/2 for stream concurrency. All methods keep their original
/// execution gate and message limits.
// Design: ADR-0157 (docs/adr/ADR-0157-native-rpc-ingress-cost-boundaries.md)
#[derive(Clone)]
pub struct RpcIngressService<S> {
    data_jobs: Option<DataJobs>,
    inner: S,
    ordinary: Gate,
    config: RpcIngressConfig,
    domain: RpcEndpointDomain,
    worker_metrics: bool,
    lane_streams: Option<RpcTransportAdmission>,
}

impl<S> RpcIngressService<S> {
    pub(crate) fn data_jobs(&self) -> Option<DataJobs> {
        self.data_jobs.clone()
    }

    /// Install one explicit endpoint domain. The service name is diagnostic;
    /// only exact frozen manifest paths admit requests. Metrics never select
    /// admission behavior.
    pub fn new(
        inner: S,
        config: RpcIngressConfig,
        _service_name: &str,
        worker_metrics: bool,
        domain: RpcEndpointDomain,
    ) -> Self {
        if worker_metrics {
            if domain == RpcEndpointDomain::WorkerControl {
                worker_metrics::initialize_rpc_activity(
                    "control",
                    config.control_request_max_bytes,
                );
            } else if domain == RpcEndpointDomain::WorkerData {
                worker_metrics::initialize_rpc_activity(
                    "root_result",
                    novarocks_result_types::RootProfileV1::ENVELOPE_BYTES,
                );
                worker_metrics::initialize_rpc_activity(
                    "exchange_control",
                    config.control_request_max_bytes,
                );
            }
        }
        Self {
            data_jobs: (domain == RpcEndpointDomain::WorkerData)
                .then(|| DataJobs::new(config.max_blocking_threads)),
            inner,
            ordinary: Gate::new(
                if domain == RpcEndpointDomain::WorkerData {
                    config.ordinary_running
                } else {
                    0
                },
                if domain == RpcEndpointDomain::WorkerData {
                    config.ordinary_waiting
                } else {
                    0
                },
                "ordinary",
                worker_metrics && domain == RpcEndpointDomain::WorkerData,
                config.ordinary_request_max_bytes,
            ),
            config,
            domain,
            worker_metrics,
            lane_streams: None,
        }
    }

    /// Retain the response holder from `admission` until body exit.
    pub fn with_lane_streams(mut self, admission: Option<RpcTransportAdmission>) -> Self {
        self.lane_streams = admission;
        self
    }

    fn classify(&self, method: RpcMethod) -> MethodClass {
        if self.domain == RpcEndpointDomain::WorkerControl {
            MethodClass::Control
        } else if method.is_exchange_control() {
            match method.contract().body {
                RpcBodyKind::ServerStream => MethodClass::ControlStream,
                _ => MethodClass::Control,
            }
        } else if method == RpcMethod::FetchRootResult {
            MethodClass::RootResult
        } else if method.contract().body == RpcBodyKind::ServerStream {
            MethodClass::Stream
        } else if matches!(
            method.contract().traffic,
            novarocks_rpc_codec::rpc::RpcTrafficClass::Coordinator(
                novarocks_rpc_codec::rpc::CoordinatorRpcLane::Observation
            )
        ) {
            MethodClass::Observation
        } else {
            MethodClass::Ordinary
        }
    }
}

impl<S> Service<Request<Body>> for RpcIngressService<S>
where
    S: Service<Request<Body>, Response = Response<tonic::body::BoxBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
{
    type Response = Response<tonic::body::BoxBody>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        // Exact endpoint admission precedes every clone, gate, decoder, and
        // response-position claim. Authentication wraps this service.
        let Some(method) = RpcMethod::from_path(request.uri().path())
            .filter(|method| method.is_allowed_at(self.domain))
        else {
            drop(request);
            let response = Status::new(
                Code::Unimplemented,
                "RPC method is unavailable on this endpoint",
            )
            .into_http();
            return Box::pin(async move { Ok(response) });
        };
        // Record arrival synchronously: an async worker may not poll the
        // returned future immediately, and that delay consumes the request's
        // original ingress deadline, including response capacity preparation.
        let arrival = Instant::now();
        let class = self.classify(method);
        let label = match class {
            MethodClass::Control | MethodClass::ControlStream
                if self.domain == RpcEndpointDomain::WorkerData =>
            {
                "exchange_control"
            }
            MethodClass::Control | MethodClass::ControlStream => "control",
            MethodClass::RootResult => "root_result",
            MethodClass::Stream | MethodClass::Observation => "observation",
            MethodClass::Ordinary => "ordinary",
        };
        let stream = self
            .lane_streams
            .as_ref()
            .map(|role| role.incoming_stream(method));
        let gate = (class == MethodClass::Ordinary).then(|| self.ordinary.clone());
        let config = self.config;
        let data_jobs = match method {
            RpcMethod::DeliverExchangeUnit
            | RpcMethod::TransmitRuntimeFilterEnvelope
            | RpcMethod::PruneCatalogs => self.data_jobs.clone(),
            _ => None,
        };
        let worker_metrics = self.worker_metrics;
        let mut inner = self.inner.clone();
        let admitted = async move {
            let reject = |reason| {
                if worker_metrics {
                    worker_metrics::rpc_ingress_rejected(label, reason);
                }
            };
            if worker_metrics {
                worker_metrics::rpc_async_first_poll_lag(label, arrival.elapsed());
            }
            let deadline = match entry_deadline(request.headers(), arrival) {
                Ok(deadline) => deadline,
                Err(status) => {
                    reject("invalid_deadline");
                    return Ok(status.into_http());
                }
            };
            let permit = match gate {
                Some(gate) => match gate.acquire(deadline).await {
                    Ok(permit) => permit,
                    Err(failure) => return Ok(failure.into_http()),
                },
                None if Instant::now() >= deadline => {
                    reject("running_deadline");
                    return Ok(
                        Status::new(Code::DeadlineExceeded, "RPC ingress deadline elapsed")
                            .into_http(),
                    );
                }
                None => RunningPermit::new(None, label, worker_metrics),
            };
            let limits = method.limits(config.message_limits());
            let ownership = Arc::new(RpcIngressOwnership {
                _permit: permit,
                listener_connection: request.extensions().get::<ListenerConnectionId>().copied(),
                arrival,
                deadline,
                control: class.is_control(),
                response_limit: limits.response_max_bytes,
                message_limits: config.message_limits(),
            });
            // Server streams still start with exactly one bounded request.
            let limit = limits.request_max_bytes;
            let Some(total_limit) = limit.checked_add(GRPC_FRAME_HEADER_BYTES) else {
                return Ok(
                    Status::new(Code::Internal, "RPC ingress frame limit overflow").into_http(),
                );
            };
            if request
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<usize>().ok())
                .is_some_and(|length| length > total_limit)
            {
                reject("body_limit");
                return Ok(IngressRejection::BodyLimit
                    .status("RPC request body exceeds method limit")
                    .into_http());
            }
            let (parts, body) = request.into_parts();
            let mut request = Request::from_parts(
                parts,
                Body::new(LimitedRequestBody::new(
                    body,
                    total_limit,
                    label,
                    worker_metrics,
                )),
            );
            if let Some(jobs) = data_jobs {
                request.extensions_mut().insert(jobs);
            }
            request.extensions_mut().insert(Arc::clone(&ownership));
            // Bound the complete receive and unary dispatch, including a
            // client that stops sending body frames after acquiring a slot.
            let response = match tokio::time::timeout_at(deadline.into(), async {
                let ready = inner.ready().await?;
                // timeout_at may poll an immediately ready service even after
                // the deadline elapsed while waiting for readiness.
                if Instant::now() >= deadline {
                    reject("running_deadline");
                    return Ok(
                        Status::deadline_exceeded("RPC ingress deadline elapsed").into_http()
                    );
                }
                ready.call(request).await
            })
            .await
            {
                Ok(result) => result?,
                Err(_) => {
                    reject("running_deadline");
                    return Ok(
                        Status::new(Code::DeadlineExceeded, "RPC ingress deadline elapsed")
                            .into_http(),
                    );
                }
            };
            if matches!(class, MethodClass::Stream | MethodClass::ControlStream) {
                // Stream establishment is bounded, while its long-lived data
                // follows the Exchange/status owners' separate frame limits.
                return Ok(response);
            }
            Ok::<_, Infallible>(response.map(|body| {
                tonic::body::boxed(OwnedResponseBody::new(
                    body,
                    ownership,
                    label,
                    worker_metrics,
                ))
            }))
        };
        Box::pin(async move {
            // Until the response exists the stream position is held by this
            // future; afterwards by the body, to the body's public exit.
            let response = admitted.await?;
            Ok(response.map(|body| {
                if class == MethodClass::ControlStream {
                    RpcLaneStreamBody::boxed_with_retained_backing(body, stream)
                } else {
                    RpcLaneStreamBody::boxed(body, stream)
                }
            }))
        })
    }
}

fn entry_deadline(headers: &axum::http::HeaderMap, arrival: Instant) -> Result<Instant, Status> {
    let mut timeouts = headers.get_all("grpc-timeout").iter();
    let timeout = match (timeouts.next(), timeouts.next()) {
        (None, None) => LOCAL_ENTRY_CAP,
        (Some(value), None) => parse_grpc_timeout(value)?.min(LOCAL_ENTRY_CAP),
        _ => {
            return Err(Status::new(
                Code::InvalidArgument,
                "duplicate grpc-timeout header",
            ));
        }
    };
    arrival.checked_add(timeout).ok_or_else(|| {
        Status::new(
            Code::InvalidArgument,
            "grpc-timeout exceeds local time range",
        )
    })
}

fn parse_grpc_timeout(value: &axum::http::HeaderValue) -> Result<Duration, Status> {
    let text = value
        .to_str()
        .map_err(|_| Status::new(Code::InvalidArgument, "invalid grpc-timeout header"))?;
    if !(2..=9).contains(&text.len()) {
        return Err(Status::new(
            Code::InvalidArgument,
            "invalid grpc-timeout header",
        ));
    }
    let (digits, unit) = text.split_at(text.len() - 1);
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Status::new(
            Code::InvalidArgument,
            "invalid grpc-timeout header",
        ));
    }
    let amount = digits
        .parse::<u64>()
        .map_err(|_| Status::new(Code::InvalidArgument, "invalid grpc-timeout header"))?;
    let nanos = match unit {
        "H" => 3_600_000_000_000_u64,
        "M" => 60_000_000_000_u64,
        "S" => 1_000_000_000_u64,
        "m" => 1_000_000_u64,
        "u" => 1_000_u64,
        "n" => 1_u64,
        _ => {
            return Err(Status::new(
                Code::InvalidArgument,
                "invalid grpc-timeout header",
            ));
        }
    };
    let duration = amount
        .checked_mul(nanos)
        .ok_or_else(|| Status::new(Code::InvalidArgument, "grpc-timeout is too large"))?;
    Ok(Duration::from_nanos(duration))
}

struct LimitedRequestBody {
    inner: Pin<Box<Body>>,
    remaining: usize,
    observed: usize,
    class: &'static str,
    metrics: bool,
    outcome: &'static str,
    terminal: bool,
}

impl LimitedRequestBody {
    fn new(inner: Body, limit: usize, class: &'static str, metrics: bool) -> Self {
        Self {
            inner: Box::pin(inner),
            remaining: limit,
            observed: 0,
            class,
            metrics,
            outcome: "dropped",
            terminal: false,
        }
    }
}

impl Drop for LimitedRequestBody {
    fn drop(&mut self) {
        if self.metrics {
            worker_metrics::rpc_ingress_request_body_bytes(self.class, self.outcome, self.observed);
        }
    }
}

impl HttpBody for LimitedRequestBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.terminal {
            return Poll::Ready(None);
        }
        match self.inner.as_mut().poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    if data.len() > self.remaining {
                        self.outcome = "over_limit";
                        self.terminal = true;
                        if self.metrics {
                            worker_metrics::rpc_ingress_rejected(self.class, "body_limit");
                        }
                        return Poll::Ready(Some(Err(IngressRejection::BodyLimit
                            .status("RPC request body exceeds method limit"))));
                    }
                    self.remaining -= data.len();
                    self.observed += data.len();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                self.outcome = "error";
                self.terminal = true;
                Poll::Ready(Some(Err(Status::internal(error.to_string()))))
            }
            Poll::Ready(None) => {
                self.outcome = "complete";
                self.terminal = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

struct OwnedResponseBody {
    inner: Pin<Box<tonic::body::BoxBody>>,
    ownership: Arc<RpcIngressOwnership>,
    class: &'static str,
    metrics: bool,
}

impl OwnedResponseBody {
    fn new(
        inner: tonic::body::BoxBody,
        ownership: Arc<RpcIngressOwnership>,
        class: &'static str,
        metrics: bool,
    ) -> Self {
        if metrics {
            worker_metrics::rpc_response_backing_change(class, "body", 1);
        }
        Self {
            inner: Box::pin(inner),
            ownership,
            class,
            metrics,
        }
    }
}

impl Drop for OwnedResponseBody {
    fn drop(&mut self) {
        if self.metrics {
            worker_metrics::rpc_response_backing_change(self.class, "body", -1);
        }
    }
}

impl HttpBody for OwnedResponseBody {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.inner.as_mut().poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                Ok(bytes) => Poll::Ready(Some(Ok(Frame::data(Bytes::from_owner(
                    OwnedResponseBytes::new(
                        bytes,
                        Arc::clone(&self.ownership),
                        self.class,
                        self.metrics,
                    ),
                ))))),
                Err(frame) => Poll::Ready(Some(Ok(frame))),
            },
            Poll::Ready(Some(Err(error))) => Poll::Ready(Some(Err(error))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
    // Preserve the inner protocol's empty/trailers-only response. Ownership
    // still exits through Drop; inspecting these facts releases no permit.
    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().get_ref().is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.as_ref().get_ref().size_hint()
    }
}

/// The h2 writer may retain a DATA `Bytes` after the response Body ends. The
/// owner follows the actual backing without copying the payload.
struct OwnedResponseBytes {
    bytes: Bytes,
    _ownership: Arc<RpcIngressOwnership>,
    class: &'static str,
    metrics: bool,
}

impl OwnedResponseBytes {
    fn new(
        bytes: Bytes,
        ownership: Arc<RpcIngressOwnership>,
        class: &'static str,
        metrics: bool,
    ) -> Self {
        if metrics {
            worker_metrics::rpc_response_backing_change(class, "data_backing", 1);
        }
        Self {
            bytes,
            _ownership: ownership,
            class,
            metrics,
        }
    }
}

impl AsRef<[u8]> for OwnedResponseBytes {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

impl Drop for OwnedResponseBytes {
    fn drop(&mut self) {
        if self.metrics {
            worker_metrics::rpc_response_backing_change(self.class, "data_backing", -1);
        }
    }
}

#[cfg(test)]
mod tests;
