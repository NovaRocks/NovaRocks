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

use std::io;
use std::time::Duration;

use hyper_util::rt::TokioIo;
use novarocks_proto::{filter, novarocks as proto};
use novarocks_proto_codec::rpc::{RpcMethod, RpcTrafficClass};
use novarocks_rpc_trust::{RpcClientAuthInterceptor, RpcTrust};
use novarocks_types::{BackendProcessId, RpcEndpoint};
use tokio_util::sync::CancellationToken;
use tonic::Request;
use tonic::service::interceptor::InterceptedService;

use crate::BackendDataRuntime;
use crate::generated::nova_rocks_grpc_client::NovaRocksGrpcClient;
use crate::rpc_lane::{RpcDial, RpcLane, RpcLaneChannel, admitted_connector_service};
use crate::rpc_transport_admission::TransportClass;

#[cfg(test)]
#[path = "rpc_peer_key_tests.rs"]
mod peer_key_tests;

#[cfg(test)]
#[path = "rpc_peer_key_capacity_tests.rs"]
mod peer_key_capacity_tests;

type AuthenticatedNovaRocksGrpcClient =
    NovaRocksGrpcClient<InterceptedService<RpcLaneChannel, RpcClientAuthInterceptor>>;

pub struct RpcClient {
    runtime: BackendDataRuntime,
    endpoint: RpcEndpoint,
    backend_process_id: Option<BackendProcessId>,
}

/// Classification is made at the local dispatch boundary, never by parsing
/// an error string. Receiver-authored refusals travel in the typed response.
#[derive(Clone, Debug)]
pub(crate) enum ExchangeRpcFailure {
    NotProcessed(Box<str>),
    Unknown(Box<str>),
}

fn exchange_rpc_status(status: tonic::Status) -> ExchangeRpcFailure {
    let detail = format!("exchange RPC returned {:?}", status.code()).into_boxed_str();
    match status.code() {
        // These unit methods carry every application refusal in their DTO.
        // These statuses therefore come from pre-execution admission/auth.
        tonic::Code::ResourceExhausted
        | tonic::Code::Unauthenticated
        | tonic::Code::PermissionDenied => ExchangeRpcFailure::NotProcessed(detail),
        _ => ExchangeRpcFailure::Unknown(detail),
    }
}

/// BE-origin methods use this role-local cache. Exchange unit methods share a
/// physical connection owner; manifest routing still names the exact RPC.
/// Membership has no BE peer identity.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct RpcChannelKey {
    backend_process_id: Option<BackendProcessId>,
    endpoint: RpcEndpoint,
    method: RpcMethod,
}

impl RpcChannelKey {
    pub(crate) fn inline_identity(
        &self,
    ) -> io::Result<crate::rpc_channel_identity::InlineRpcChannelIdentity> {
        crate::rpc_channel_identity::InlineRpcChannelIdentity::from_parts(
            self.backend_process_id,
            &self.endpoint,
            self.method,
        )
    }
    fn new(
        backend_process_id: Option<BackendProcessId>,
        endpoint: RpcEndpoint,
        method: RpcMethod,
    ) -> Result<Self, String> {
        match (method.contract().traffic, backend_process_id) {
            (RpcTrafficClass::Exchange | RpcTrafficClass::RuntimeFilter, Some(_))
            | (RpcTrafficClass::Membership, None) => Ok(Self {
                backend_process_id,
                endpoint,
                method: crate::rpc_channel_identity::connection_owner_method(method),
            }),
            _ => Err("RPC outbound method requires its exact frozen peer domain".to_owned()),
        }
    }

    #[cfg(test)]
    pub(crate) fn membership(endpoint: RpcEndpoint) -> Self {
        Self::new(None, endpoint, RpcMethod::AnnounceBackend)
            .expect("the RPC manifest assigns announcement to membership")
    }
}

impl RpcClient {
    pub(crate) async fn deliver_exchange_unit_async(
        &self,
        value: proto::DeliverExchangeUnitRequest,
        timeout: Duration,
        stop: CancellationToken,
    ) -> Result<proto::DeliverExchangeUnitResponse, ExchangeRpcFailure> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| {
                    ExchangeRpcFailure::NotProcessed(
                        "exchange deadline cannot be represented".into(),
                    )
                })?;
            let mut client = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(ExchangeRpcFailure::NotProcessed("exchange stopped before dispatch".into())),
                result = self.make_deadline_async_client("exchange unit", RpcMethod::DeliverExchangeUnit, deadline) => {
                    result.map_err(|error| ExchangeRpcFailure::NotProcessed(error.into_boxed_str()))?
                }
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ExchangeRpcFailure::NotProcessed(
                    "exchange deadline elapsed before dispatch".into(),
                ));
            }
            let mut request = Request::new(value);
            request.set_timeout(remaining);
            // This future owns this local request. Cancellation drops it in this
            // scope; no detached subrequest outlives the outer activity owner.
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(ExchangeRpcFailure::Unknown("exchange stopped after dispatch".into())),
                result = tokio::time::timeout_at(deadline, client.deliver_exchange_unit(request)) => {
                    result.map_err(|_| ExchangeRpcFailure::Unknown("exchange unit transmission deadline elapsed".into()))?
                        .map(|response| response.into_inner()).map_err(exchange_rpc_status)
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
    ) -> Result<proto::RegisterExchangeDemandResponse, ExchangeRpcFailure> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| {
                    ExchangeRpcFailure::NotProcessed(
                        "exchange deadline cannot be represented".into(),
                    )
                })?;
            let mut client = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(ExchangeRpcFailure::NotProcessed("exchange demand stopped before dispatch".into())),
                result = self.make_deadline_async_client("exchange demand", RpcMethod::RegisterExchangeDemand, deadline) => {
                    result.map_err(|error| ExchangeRpcFailure::NotProcessed(error.into_boxed_str()))?
                }
            };
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(ExchangeRpcFailure::NotProcessed(
                    "exchange deadline elapsed before dispatch".into(),
                ));
            }
            let mut request = Request::new(value);
            request.set_timeout(remaining);
            tokio::select! {
                biased;
                _ = stop.cancelled() => Err(ExchangeRpcFailure::Unknown("exchange demand stopped after dispatch".into())),
                result = tokio::time::timeout_at(deadline, client.register_exchange_demand(request)) => {
                    result.map_err(|_| ExchangeRpcFailure::Unknown("exchange demand transmission deadline elapsed".into()))?
                        .map(|response| response.into_inner()).map_err(exchange_rpc_status)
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
            let deadline = tokio::time::Instant::now()
                .checked_add(timeout)
                .ok_or_else(|| {
                    tonic::Status::invalid_argument(
                        "exchange subscription deadline cannot be represented",
                    )
                })?;
            let mut client = tokio::select! {
                biased;
                _ = stop.cancelled() => return Err(tonic::Status::cancelled("exchange subscription stopped before dispatch")),
                result = self.make_deadline_async_client("exchange grant subscription", RpcMethod::SubscribeExchangeGrants, deadline) => {
                    result.map_err(tonic::Status::unavailable)?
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

    pub fn new_membership_endpoint(runtime: BackendDataRuntime, endpoint: RpcEndpoint) -> Self {
        Self {
            runtime,
            endpoint,
            backend_process_id: None,
        }
    }

    pub fn new_backend_endpoint(
        runtime: BackendDataRuntime,
        endpoint: RpcEndpoint,
        backend_process_id: BackendProcessId,
    ) -> Self {
        Self {
            runtime,
            endpoint,
            backend_process_id: Some(backend_process_id),
        }
    }

    async fn make_deadline_async_client(
        &self,
        operation: &str,
        method: RpcMethod,
        deadline_at: tokio::time::Instant,
    ) -> Result<AuthenticatedNovaRocksGrpcClient, String> {
        let key = RpcChannelKey::new(self.backend_process_id, self.endpoint.clone(), method)?;
        tokio::time::timeout_at(deadline_at, get_or_create_channel(&self.runtime, key))
            .await
            .map_err(|_| format!("{operation} deadline exceeded during channel acquisition"))?
            .map(|channel| {
                client_from_channel(
                    channel.for_method(method),
                    self.runtime.native_trust().as_ref(),
                    self.runtime.message_limits(),
                    method,
                )
            })
            .map_err(|error| format!("{operation} channel acquisition failed: {error}"))
    }

    pub async fn transmit_runtime_filter_envelope_async(
        &self,
        request: filter::RuntimeFilterEnvelope,
        deadline: Duration,
    ) -> Result<filter::RuntimeFilterEnvelopeResponse, String> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async move {
            let deadline_at = tokio::time::Instant::now() + deadline;
            let mut client = self
                .make_deadline_async_client(
                    "runtime filter envelope",
                    RpcMethod::TransmitRuntimeFilterEnvelope,
                    deadline_at,
                )
                .await?;
            let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(
                    "runtime filter envelope deadline exceeded before unary RPC submission"
                        .to_string(),
                );
            }
            let mut request = Request::new(request);
            request.set_timeout(remaining);
            tokio::time::timeout_at(
                deadline_at,
                client.transmit_runtime_filter_envelope(request),
            )
            .await
            .map_err(|_| "runtime filter envelope deadline exceeded during unary RPC".to_string())?
            .map(|response| response.into_inner())
            .map_err(|error| format!("transmit_runtime_filter_envelope rpc failed: {error}"))
        };
        crate::rpc_server::observe_rpc_work(owner, || call).await
    }

    pub fn blocking_announce_backend_with_timeout(
        &self,
        request: proto::AnnounceBackendRequest,
        timeout: Duration,
    ) -> Result<proto::AnnounceBackendResponse, String> {
        let owner = self.runtime.transport_memory_observation().cloned();
        let call = async {
            let deadline_at = tokio::time::Instant::now() + timeout;
            let mut client = self
                .make_deadline_async_client(
                    "announce_backend",
                    RpcMethod::AnnounceBackend,
                    deadline_at,
                )
                .await?;
            let remaining = deadline_at.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(
                    "announce_backend deadline exceeded before unary RPC submission".to_string(),
                );
            }
            let mut request = Request::new(request);
            request.set_timeout(remaining);
            let response = tokio::time::timeout_at(deadline_at, client.announce_backend(request))
                .await
                .map_err(|_| "announce_backend deadline exceeded during unary RPC".to_string())?
                .map_err(|error| format!("announce_backend rpc failed: {error}"))?
                .into_inner();
            Ok(response)
        };
        self.runtime
            .block_on(crate::rpc_server::observe_rpc_work(owner, || call))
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
    runtime: &BackendDataRuntime,
    endpoint: &RpcEndpoint,
) -> Result<tonic::transport::Endpoint, String> {
    let endpoint =
        channel_endpoint(endpoint).map_err(|error| format!("invalid endpoint: {error}"))?;
    let endpoint = endpoint.executor(crate::rpc_server::TransportExecutor(
        runtime.transport_memory_observation().cloned(),
    ));
    if runtime.transport_admission().is_some() {
        Ok(crate::rpc_lane::configure_rpc_endpoint(endpoint))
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
    runtime: &BackendDataRuntime,
    endpoint: &RpcEndpoint,
    class: TransportClass,
    key: Option<crate::rpc_channel_identity::InlineRpcChannelIdentity>,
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
        RpcDial::Backend(class, key),
    ))
}

fn client_from_channel(
    channel: RpcLaneChannel,
    trust: &RpcTrust,
    limits: crate::TransportMessageLimits,
    method: RpcMethod,
) -> AuthenticatedNovaRocksGrpcClient {
    let (request_limit, response_limit) = if method.is_exchange_control() {
        (
            limits.control_request_max_bytes,
            limits.control_response_max_bytes,
        )
    } else {
        (
            limits.ordinary_request_max_bytes,
            limits.ordinary_response_max_bytes,
        )
    };
    NovaRocksGrpcClient::with_interceptor(channel, trust.client_interceptor())
        .max_encoding_message_size(request_limit)
        .max_decoding_message_size(response_limit)
}

async fn get_or_create_channel(
    runtime: &BackendDataRuntime,
    key: RpcChannelKey,
) -> Result<RpcLaneChannel, String> {
    let identity = key
        .inline_identity()
        .map_err(|error| format!("RPC channel identity refused: {error}"))?;
    let leader = match runtime
        .channels()
        .acquire(identity)
        .await
        .map_err(|error| format!("RPC channel election refused: {error}"))?
    {
        crate::rpc_channel_cache::Election::Ready(channel) => return Ok(channel),
        crate::rpc_channel_cache::Election::Leader(leader) => leader,
    };
    let connector =
        admitted_connector(runtime, &key.endpoint, TransportClass::Data, Some(identity))?;
    let channel = rpc_endpoint(runtime, &key.endpoint)?
        .timeout(Duration::from_secs(600))
        .connect_with_connector(connector)
        .await
        .map_err(|error| format!("connect exchange endpoint failed: {error}"))?;
    let lane = RpcLane::of(key.method.contract().traffic)
        .ok_or_else(|| "retired RPC method has no lane".to_owned())?;
    // One Channel is one connection; its stream positions live with it.
    let channel = RpcLaneChannel::new(channel, lane, runtime.transport_admission());
    leader
        .publish(channel.clone())
        .map_err(|error| format!("RPC channel publication refused: {error}"))?;
    Ok(channel)
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use std::time::{Duration, Instant};

    use tokio_util::sync::CancellationToken;

    use super::{ExchangeRpcFailure, RpcClient, channel_endpoint};

    fn send_to_test_endpoint(
        port: u16,
        timeout: Duration,
        stop: CancellationToken,
    ) -> Result<(), ExchangeRpcFailure> {
        use novarocks_execution_contract::ordered_retained_stream::exchange::{
            ExchangeUnitRange, ExchangeUnitSequence,
        };
        use novarocks_task_codec::exchange_unit_codec::{
            DecodedExchangeUnit, DecodedExchangeUnitFrame, encode_delivery_request,
        };

        let client = RpcClient::new_backend_endpoint(
            crate::backend_test_support::test_backend_data_runtime(),
            novarocks_types::RpcEndpoint::from_host_port("127.0.0.1", port).unwrap(),
            novarocks_types::BackendProcessId::new_v7(),
        );
        let frame = DecodedExchangeUnitFrame {
            stream: crate::exchange_transmitter::tests::unit_frame()
                .receiver
                .stream,
            sender_count: 2,
            sender_id: 0,
            backend_number: 0,
            units: vec![DecodedExchangeUnit {
                range: ExchangeUnitRange {
                    sequence: ExchangeUnitSequence::FIRST,
                    start_offset: 0,
                    wire_bytes: 1,
                },
                payload: bytes::Bytes::from_static(b"x"),
            }],
            terminal_end: None,
            backlog: None,
        };
        client
            .runtime
            .block_on(client.deliver_exchange_unit_async(
                encode_delivery_request(frame),
                timeout,
                stop,
            ))
            .map(|_| ())
    }

    #[test]
    fn task_stop_interrupts_exchange_before_channel_acquisition() {
        let stop = CancellationToken::new();
        stop.cancel();
        let started = Instant::now();
        let error = send_to_test_endpoint(1, Duration::from_secs(10), stop)
            .expect_err("cancelled task cannot start a send");
        assert!(
            matches!(error, ExchangeRpcFailure::NotProcessed(_)),
            "{error:?}"
        );
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn task_stop_interrupts_a_stalled_exchange_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind blackhole endpoint");
        listener
            .set_nonblocking(true)
            .expect("set blackhole nonblocking");
        let port = listener.local_addr().expect("blackhole address").port();
        let stop = CancellationToken::new();
        let worker_stop = stop.clone();
        let send =
            thread::spawn(move || send_to_test_endpoint(port, Duration::from_secs(3), worker_stop));
        let accept_deadline = Instant::now() + Duration::from_secs(1);
        let mut accepted = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < accept_deadline, "exchange did not connect");
                    thread::sleep(Duration::from_millis(1));
                }
                Err(error) => panic!("blackhole accept failed: {error}"),
            }
        };
        // Accepted sockets can inherit the listener's nonblocking mode.
        accepted
            .set_nonblocking(false)
            .expect("restore bounded blocking request observation");
        accepted
            .set_read_timeout(Some(Duration::from_secs(1)))
            .expect("bound blackhole request observation");
        let mut preface = [0; 24];
        accepted.read_exact(&mut preface).expect("HTTP/2 preface");
        assert_eq!(&preface, b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
        accepted
            .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
            .expect("accept HTTP/2 setup without answering the RPC");
        // Observe the actual request stream before stopping; accepting TCP
        // alone would still race cancellation during channel acquisition.
        loop {
            let mut header = [0; 9];
            accepted
                .read_exact(&mut header)
                .expect("HTTP/2 frame header");
            let length = u32::from_be_bytes([0, header[0], header[1], header[2]]);
            let mut payload = vec![0; length as usize];
            accepted
                .read_exact(&mut payload)
                .expect("HTTP/2 frame payload");
            let stream_id = u32::from_be_bytes(header[5..9].try_into().unwrap()) & 0x7fff_ffff;
            if header[3] == 1 && stream_id != 0 {
                break;
            }
        }
        let started = Instant::now();
        stop.cancel();
        let error = send
            .join()
            .expect("exchange worker did not panic")
            .expect_err("stalled exchange should stop");
        drop(accepted);
        assert!(matches!(error, ExchangeRpcFailure::Unknown(_)), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn exchange_deadline_covers_a_stalled_connection() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind blackhole endpoint");
        let port = listener.local_addr().expect("blackhole address").port();
        let started = Instant::now();
        let error =
            send_to_test_endpoint(port, Duration::from_millis(30), CancellationToken::new())
                .expect_err("blackhole exchange must time out");
        assert!(matches!(error, ExchangeRpcFailure::Unknown(_)), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(1));
    }

    #[test]
    fn channel_endpoint_formats_ipv4_and_ipv6_hosts() {
        assert_eq!(
            channel_endpoint(&"127.0.0.1:9070".parse().expect("IPv4 endpoint"))
                .expect("IPv4 endpoint")
                .uri()
                .to_string(),
            "http://127.0.0.1:9070/"
        );
        assert_eq!(
            channel_endpoint(&"[::1]:9070".parse().expect("IPv6 endpoint"))
                .expect("IPv6 endpoint")
                .uri()
                .to_string(),
            "http://[::1]:9070/"
        );
    }
}

#[cfg(test)]
mod exchange_unit_call_tests {
    use super::*;

    #[test]
    fn admission_statuses_are_not_processed_and_ambiguous_transport_is_unknown() {
        for code in [
            tonic::Code::ResourceExhausted,
            tonic::Code::Unauthenticated,
            tonic::Code::PermissionDenied,
        ] {
            assert!(matches!(
                exchange_rpc_status(tonic::Status::new(code, "bounded test")),
                ExchangeRpcFailure::NotProcessed(_)
            ));
        }
        for code in [
            tonic::Code::Cancelled,
            tonic::Code::DeadlineExceeded,
            tonic::Code::Unavailable,
            tonic::Code::Internal,
            tonic::Code::DataLoss,
        ] {
            assert!(matches!(
                exchange_rpc_status(tonic::Status::new(code, "bounded test")),
                ExchangeRpcFailure::Unknown(_)
            ));
        }
    }

    #[tokio::test]
    async fn connection_refusal_before_dispatch_is_not_processed() {
        let endpoint = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            novarocks_types::RpcEndpoint::from_socket_addr(listener.local_addr().unwrap())
        };
        let client = RpcClient::new_backend_endpoint(
            crate::backend_test_support::test_backend_data_runtime(),
            endpoint,
            BackendProcessId::new_v7(),
        );
        let result = client
            .deliver_exchange_unit_async(
                proto::DeliverExchangeUnitRequest::default(),
                Duration::from_millis(500),
                CancellationToken::new(),
            )
            .await;
        assert!(matches!(result, Err(ExchangeRpcFailure::NotProcessed(_))));
    }
}
