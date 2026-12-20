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

//! RPC outbound RPC transport over the Server-resolved backend capability.

use novarocks_rpc_transport::ingress::IngressRejection;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;
use tonic::{
    Code, Status,
    body::BoxBody,
    codegen::{Service, StdError, http},
};

use hyper_util::rt::TokioIo;
use novarocks_cluster_types::{RpcEndpoint, WorkerProcessId};
use novarocks_proto::{filter, novarocks as proto};
use novarocks_rpc_codec::rpc::{RpcMethod, RpcTrafficClass};
use novarocks_rpc_trust::{RpcClientAuthInterceptor, RpcTrust};
use tokio_util::sync::CancellationToken;
use tonic::Request;
use tonic::service::interceptor::InterceptedService;

use crate::WorkerDataRuntime;
use novarocks_rpc_transport::generated::worker_service_client::WorkerServiceClient;
use novarocks_rpc_transport::rpc_lane::{
    RpcDial, RpcLane, RpcLaneChannel, admitted_connector_service,
};
use novarocks_rpc_transport::rpc_transport_admission::TransportClass;

#[cfg(test)]
#[path = "rpc_peer_key_tests.rs"]
mod peer_key_tests;

#[cfg(test)]
#[path = "rpc_peer_key_capacity_tests.rs"]
mod peer_key_capacity_tests;

type AuthenticatedWorkerServiceClient<'a> =
    WorkerServiceClient<InterceptedService<PeerSubmission<'a>, RpcClientAuthInterceptor>>;

/// A stalled SDK or lane reservation can expire before any channel submission.
/// The lane invokes this callback synchronously after the local handoff.
struct PeerSubmission<'a> {
    channel: RpcLaneChannel,
    submitted: &'a AtomicBool,
}

impl Service<http::Request<BoxBody>> for PeerSubmission<'_> {
    type Response = http::Response<BoxBody>;
    type Error = StdError;
    type Future = <RpcLaneChannel as Service<http::Request<BoxBody>>>::Future;
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.channel.poll_ready(cx)
    }
    fn call(&mut self, request: http::Request<BoxBody>) -> Self::Future {
        self.channel
            .submit_worker(request, || self.submitted.store(true, Ordering::Relaxed))
    }
}

pub struct RpcClient {
    runtime: WorkerDataRuntime,
    endpoint: RpcEndpoint,
    worker_process_id: Option<WorkerProcessId>,
}

/// The original sender alone decides when to retry. A permanent failure
/// after submission cannot establish whether the peer accepted the input.
#[derive(Debug)]
pub(crate) enum PeerRpcFailure {
    NotProcessed(Box<str>),
    Unknown(Box<str>),
    Refused { submitted: bool, status: Status },
}

pub(crate) fn transient_status(status: &Status) -> bool {
    matches!(
        status.code(),
        Code::Cancelled | Code::DeadlineExceeded | Code::Unavailable | Code::Unknown
    ) || (status.code() == Code::Internal && std::error::Error::source(status).is_some())
        || IngressRejection::from_status(status).is_some_and(IngressRejection::is_busy)
}

impl PeerRpcFailure {
    fn interrupted(submitted: &AtomicBool, detail: impl Into<Box<str>>) -> Self {
        if submitted.load(Ordering::Relaxed) {
            Self::Unknown(detail.into())
        } else {
            Self::NotProcessed(detail.into())
        }
    }
    pub(crate) fn from_status(submitted: &AtomicBool, status: Status) -> Self {
        if !transient_status(&status) {
            return Self::Refused {
                submitted: submitted.load(Ordering::Relaxed),
                status,
            };
        }
        if let Some(marker) = IngressRejection::from_status(&status) {
            return Self::NotProcessed(format!("peer busy: {marker:?}").into());
        }
        Self::interrupted(submitted, status.to_string())
    }
}

/// BE-origin methods use this role-local cache. Exchange unit methods share a
/// physical connection owner; manifest routing still names the exact RPC.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct RpcChannelKey {
    worker_process_id: Option<WorkerProcessId>,
    endpoint: RpcEndpoint,
    method: RpcMethod,
}

impl RpcChannelKey {
    pub(crate) fn inline_identity(
        &self,
    ) -> io::Result<novarocks_rpc_transport::rpc_channel_identity::InlineRpcChannelIdentity> {
        novarocks_rpc_transport::rpc_channel_identity::InlineRpcChannelIdentity::from_parts(
            self.worker_process_id,
            &self.endpoint,
            self.method,
        )
    }
    fn new(
        worker_process_id: Option<WorkerProcessId>,
        endpoint: RpcEndpoint,
        method: RpcMethod,
    ) -> Result<Self, String> {
        match (method.contract().traffic, worker_process_id) {
            (RpcTrafficClass::Exchange | RpcTrafficClass::RuntimeFilter, Some(_)) => Ok(Self {
                worker_process_id,
                endpoint,
                method: novarocks_rpc_transport::rpc_channel_identity::connection_owner_method(
                    method,
                ),
            }),
            _ => Err("RPC outbound method requires its exact frozen peer domain".to_owned()),
        }
    }
}

impl RpcClient {
    pub(crate) async fn deliver_exchange_unit_async(
        &self,
        value: proto::DeliverExchangeUnitRequest,
        timeout: Duration,
        stop: CancellationToken,
    ) -> Result<proto::DeliverExchangeUnitResponse, PeerRpcFailure> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let submitted = AtomicBool::new(false);
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| {
                    PeerRpcFailure::NotProcessed("exchange deadline cannot be represented".into())
                })?;
            let mut client = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(PeerRpcFailure::NotProcessed("exchange stopped before send".into())),
                result = self.make_deadline_async_client("exchange unit", RpcMethod::DeliverExchangeUnit, deadline, &submitted) => {
                    result.map_err(|status| PeerRpcFailure::from_status(&submitted,status))?
                }
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(PeerRpcFailure::NotProcessed(
                    "exchange deadline elapsed before send".into(),
                ));
            }
            let mut request = Request::new(value);
            request.set_timeout(remaining);
            // This future owns this local request. Cancellation drops it in this
            // scope; no detached subrequest outlives the outer activity owner.
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(PeerRpcFailure::interrupted(&submitted,"exchange stopped during send")),
                result = tokio::time::timeout_at(deadline, client.deliver_exchange_unit(request)) => {
                    result.map_err(|_| PeerRpcFailure::interrupted(&submitted,"exchange unit transmission deadline elapsed"))?
                        .map(|response| response.into_inner()).map_err(|status| PeerRpcFailure::from_status(&submitted,status))
                }
            }
        };
        crate::rpc_server::observe_rpc_work(owner, || call).await
    }

    pub(crate) async fn register_exchange_demand_async(
        &self,
        value: proto::RegisterExchangeDemandRequest,
        timeout: Duration,
        stop: CancellationToken,
    ) -> Result<proto::RegisterExchangeDemandResponse, PeerRpcFailure> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let submitted = AtomicBool::new(false);
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| {
                    PeerRpcFailure::NotProcessed("exchange deadline cannot be represented".into())
                })?;
            let mut client = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(PeerRpcFailure::NotProcessed("exchange demand stopped before send".into())),
                result = self.make_deadline_async_client("exchange demand", RpcMethod::RegisterExchangeDemand, deadline, &submitted) => {
                    result.map_err(|status| PeerRpcFailure::from_status(&submitted,status))?
                }
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(PeerRpcFailure::NotProcessed(
                    "exchange deadline elapsed before send".into(),
                ));
            }
            let mut request = Request::new(value);
            request.set_timeout(remaining);
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(PeerRpcFailure::interrupted(&submitted,"exchange demand stopped during send")),
                result = tokio::time::timeout_at(deadline, client.register_exchange_demand(request)) => {
                    result.map_err(|_| PeerRpcFailure::interrupted(&submitted,"exchange demand transmission deadline elapsed"))?
                        .map(|response| response.into_inner()).map_err(|status| PeerRpcFailure::from_status(&submitted,status))
                }
            }
        };
        crate::rpc_server::observe_rpc_work(owner, || call).await
    }

    pub(crate) async fn subscribe_exchange_grants_async(
        &self,
        value: proto::SubscribeExchangeGrantsRequest,
        timeout: Duration,
        stop: CancellationToken,
    ) -> Result<tonic::Streaming<proto::ExchangeGrantBatch>, tonic::Status> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let submitted = AtomicBool::new(false);
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| {
                    tonic::Status::invalid_argument(
                        "exchange subscription deadline cannot be represented",
                    )
                })?;
            let mut client = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(tonic::Status::cancelled("exchange subscription stopped before send")),
                result = self.make_deadline_async_client("exchange grant subscription", RpcMethod::SubscribeExchangeGrants, deadline, &submitted) => {
                    result?
                }
            };
            // The deadline bounds establishment only. Sending grpc-timeout would
            // incorrectly turn an otherwise healthy observation stream into an
            // input-idle timer after its headers had already arrived.
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(tonic::Status::cancelled("exchange subscription stopped during establishment")),
                result = tokio::time::timeout_at(deadline, client.subscribe_exchange_grants(Request::new(value))) => {
                    result.map_err(|_| tonic::Status::deadline_exceeded("exchange subscription establishment deadline elapsed"))?
                        .map(|response| response.into_inner())
                }
            }
        };
        crate::rpc_server::observe_rpc_work(owner, || call).await
    }

    pub fn new_backend_endpoint(
        runtime: WorkerDataRuntime,
        endpoint: RpcEndpoint,
        worker_process_id: WorkerProcessId,
    ) -> Self {
        Self {
            runtime,
            endpoint,
            worker_process_id: Some(worker_process_id),
        }
    }

    async fn make_deadline_async_client<'a>(
        &self,
        operation: &str,
        method: RpcMethod,
        deadline_at: tokio::time::Instant,
        submitted: &'a AtomicBool,
    ) -> Result<AuthenticatedWorkerServiceClient<'a>, Status> {
        let key = RpcChannelKey::new(self.worker_process_id, self.endpoint.clone(), method)
            .map_err(Status::invalid_argument)?;
        tokio::time::timeout_at(deadline_at, get_or_create_channel(&self.runtime, key))
            .await
            .map_err(|_| {
                Status::deadline_exceeded(format!(
                    "{operation} deadline exceeded during channel acquisition"
                ))
            })?
            .map(|channel| {
                client_from_channel(
                    channel.for_method(method),
                    self.runtime.rpc_trust().as_ref(),
                    self.runtime.message_limits(),
                    method,
                    submitted,
                )
            })
    }

    pub(crate) async fn transmit_runtime_filter_envelope_async(
        &self,
        request: filter::RuntimeFilterEnvelope,
        deadline_at: tokio::time::Instant,
    ) -> Result<filter::RuntimeFilterEnvelopeResponse, PeerRpcFailure> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let submitted = AtomicBool::new(false);
            let mut client = self
                .make_deadline_async_client(
                    "runtime filter envelope",
                    RpcMethod::TransmitRuntimeFilterEnvelope,
                    deadline_at,
                    &submitted,
                )
                .await
                .map_err(|status| PeerRpcFailure::from_status(&submitted, status))?;
            let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(PeerRpcFailure::NotProcessed(
                    "runtime filter deadline elapsed before submission".into(),
                ));
            }
            let mut request = Request::new(request);
            request.set_timeout(remaining);
            tokio::time::timeout_at(
                deadline_at,
                client.transmit_runtime_filter_envelope(request),
            )
            .await
            .map_err(|_| {
                PeerRpcFailure::interrupted(
                    &submitted,
                    "runtime filter transmission deadline elapsed",
                )
            })?
            .map(|response| response.into_inner())
            .map_err(|status| PeerRpcFailure::from_status(&submitted, status))
        };
        crate::rpc_server::observe_rpc_work(owner, || call).await
    }
}

fn channel_endpoint(
    endpoint: &RpcEndpoint,
) -> Result<tonic::transport::Endpoint, tonic::transport::Error> {
    format!("http://{endpoint}").parse()
}

/// Endpoint settings for an outgoing RPC connection. An admitted runtime
/// applies the frozen public HTTP/2 limits; the counts and per-item sizes they
/// set bound what Hyper/H2 allocate, and the transport measurement gate covers
/// the rest (spec v6 §5.9).
pub(crate) fn rpc_endpoint(
    runtime: &WorkerDataRuntime,
    endpoint: &RpcEndpoint,
) -> Result<tonic::transport::Endpoint, String> {
    let endpoint =
        channel_endpoint(endpoint).map_err(|error| format!("invalid endpoint: {error}"))?;
    let endpoint = endpoint.executor(crate::rpc_server::TransportExecutor(
        runtime.transport_memory_observation().cloned(),
    ));
    if runtime.transport_admission().is_some() {
        Ok(novarocks_rpc_transport::rpc_lane::configure_rpc_endpoint(
            endpoint,
        ))
    } else {
        Ok(endpoint
            .tcp_keepalive(Some(Duration::from_secs(60)))
            .connect_timeout(Duration::from_secs(10))
            .http2_adaptive_window(true)
            .initial_stream_window_size(Some(32 * 1024 * 1024))
            .initial_connection_window_size(Some(128 * 1024 * 1024)))
    }
}

/// The transport connector, preceded by this runtime's dial admission. The
/// admission is taken again on every attempt, including Tonic's internal
/// reconnect; a refused attempt opens no socket, and the physical position of
/// an established connection follows its IO until the IO is dropped.
pub(crate) fn admitted_connector(
    runtime: &WorkerDataRuntime,
    endpoint: &RpcEndpoint,
    class: TransportClass,
    key: Option<novarocks_rpc_transport::rpc_channel_identity::InlineRpcChannelIdentity>,
) -> Result<
    impl tower::Service<
        tonic::codegen::http::Uri,
        Response = TokioIo<novarocks_transport_io::BoxedIo>,
        Error = io::Error,
        Future = impl Send,
    > + Clone
    + Send
    + 'static,
    String,
> {
    let connector = runtime.rpc_transport().connector_for(endpoint.clone())?;
    Ok(admitted_connector_service(
        connector,
        runtime.transport_admission().cloned(),
        RpcDial::Worker(class, key),
    ))
}

fn client_from_channel<'a>(
    channel: RpcLaneChannel,
    trust: &RpcTrust,
    limits: crate::TransportMessageLimits,
    method: RpcMethod,
    submitted: &'a AtomicBool,
) -> AuthenticatedWorkerServiceClient<'a> {
    let limits = method.limits(limits);
    WorkerServiceClient::with_interceptor(
        PeerSubmission { channel, submitted },
        trust.client_interceptor(),
    )
    .max_encoding_message_size(limits.request_max_bytes)
    .max_decoding_message_size(limits.response_max_bytes)
}

async fn get_or_create_channel(
    runtime: &WorkerDataRuntime,
    key: RpcChannelKey,
) -> Result<RpcLaneChannel, Status> {
    let identity = key.inline_identity().map_err(|error| {
        Status::invalid_argument(format!("RPC channel identity refused: {error}"))
    })?;
    let leader = match runtime
        .channels()
        .acquire(identity)
        .await
        .map_err(|error| Status::unavailable(format!("RPC channel election refused: {error}")))?
    {
        novarocks_rpc_transport::rpc_channel_cache::Election::Ready(channel) => return Ok(channel),
        novarocks_rpc_transport::rpc_channel_cache::Election::Leader(leader) => leader,
    };
    let connector =
        admitted_connector(runtime, &key.endpoint, TransportClass::Data, Some(identity))
            .map_err(Status::invalid_argument)?;
    let channel = rpc_endpoint(runtime, &key.endpoint)
        .map_err(Status::invalid_argument)?
        .timeout(Duration::from_secs(600))
        .connect_with_connector(connector)
        .await
        .map_err(|error| {
            Status::unavailable(format!("connect exchange endpoint failed: {error}"))
        })?;
    let lane = RpcLane::of(key.method.contract().traffic);
    // One Channel is one connection; its stream positions live with it.
    let channel = RpcLaneChannel::new(channel, lane, runtime.transport_admission());
    leader
        .publish(channel)
        .map_err(|error| Status::unavailable(format!("RPC channel publication refused: {error}")))
}

#[cfg(test)]
mod tests;
