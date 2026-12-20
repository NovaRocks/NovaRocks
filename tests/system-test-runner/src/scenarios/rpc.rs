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

//! Shared RPC fixtures for authorized local cluster scenarios.

use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use h2::client;
use http::{Request, header};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_execution_types::CatalogManagementMode;
use novarocks_proto::{catalog, common, novarocks as proto};
use novarocks_rpc_trust::{RpcEndpointConnector, RpcTrust};
use prost::Message;
use std::sync::Arc;

pub(super) const HEARTBEAT_PATH: &str = "/novarocks.WorkerService/Heartbeat";

pub(super) const RAW_ORDINARY_RESPONSE_MAX_BYTES: u64 =
    novarocks_rpc_codec::TransportMessageLimits::DEFAULT.ordinary_response_max_bytes as u64;
pub(super) const RAW_CONTROL_RESPONSE_MAX_BYTES: u64 =
    novarocks_rpc_codec::TransportMessageLimits::DEFAULT.control_response_max_bytes as u64;

pub(super) fn raw_node_execution(backend: WorkerProcessId) -> proto::NodeExecutionRef {
    proto::NodeExecutionRef {
        query_execution_id: Some(proto::QueryExecutionId {
            query_id: Some(common::UniqueId { hi: 91, lo: 92 }),
            attempt_id: 1,
        }),
        coordinator_process_id: Some(proto::CoordinatorProcessId {
            value: CoordinatorProcessId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid CoordinatorProcessId")
                .to_bytes()
                .to_vec(),
        }),
        worker_process_id: Some(proto::WorkerProcessId {
            value: backend.to_bytes().to_vec(),
        }),
    }
}

pub(super) fn raw_operation_envelope(max_wait_millis: u64) -> proto::TaskOperationEnvelope {
    proto::TaskOperationEnvelope {
        operation_id: Some(proto::TaskOperationId {
            value: CoordinatorProcessId::try_from_uuid(uuid::Uuid::now_v7())
                .expect("fresh UUIDv7 is a valid CoordinatorProcessId")
                .to_bytes()
                .to_vec(),
        }),
        max_wait_millis,
    }
}

fn raw_query_options() -> proto::QueryOptions {
    proto::QueryOptions {
        pipeline_dop: 2,
        ..Default::default()
    }
}

pub(super) fn raw_creation_header(
    target_node_execution: proto::NodeExecutionRef,
    catalog_mode: CatalogManagementMode,
) -> proto::NodeExecutionCreationHeader {
    use catalog::node_execution_catalog_assignment::Mode;
    let mode = match catalog_mode {
        CatalogManagementMode::Static => Mode::StaticHandles(Default::default()),
        CatalogManagementMode::DevMemory => {
            Mode::DevMemory(catalog::DevelopmentCatalogAssignment {
                required_handles: Some(Default::default()),
                definitions: Vec::new(),
            })
        }
    };
    proto::NodeExecutionCreationHeader {
        envelope: Some(raw_operation_envelope(15_000)),
        identity: Some(proto::node_execution_creation_header::Identity::Background(
            proto::NodeExecutionBackgroundIdentity {},
        )),
        catalog_assignment: Some(catalog::NodeExecutionCatalogAssignment { mode: Some(mode) }),
        node_execution: Some(target_node_execution),
        initial_runtime_filter: Some(Default::default()),
        initial_credential: Some(proto::NodeExecutionCredentialDomain {
            credential_domain_id: 1,
            epoch: 1,
            descriptors: Vec::new(),
        }),
        query_options: Some(raw_query_options()),
        query_deadline_remaining_ms: None,
    }
}

pub(super) fn verify_heartbeat_process(
    heartbeat: &proto::HeartbeatResponse,
    expected: WorkerProcessId,
) -> Result<()> {
    let process = heartbeat
        .descriptor
        .as_ref()
        .and_then(|descriptor| descriptor.process_id.as_ref())
        .context("heartbeat omitted the worker process ID")?;
    ensure!(
        process.value == expected.to_bytes(),
        "heartbeat came from a different worker process than {expected}"
    );
    Ok(())
}

pub(super) fn heartbeat_catalog_mode(
    heartbeat: &proto::HeartbeatResponse,
) -> Result<CatalogManagementMode> {
    let commitment = heartbeat
        .descriptor
        .as_ref()
        .and_then(|descriptor| descriptor.catalog_manifest.as_ref())
        .context("heartbeat omitted the catalog commitment")?;
    match catalog::CatalogManagementMode::try_from(commitment.mode)? {
        catalog::CatalogManagementMode::Static => Ok(CatalogManagementMode::Static),
        catalog::CatalogManagementMode::DevMemory => Ok(CatalogManagementMode::DevMemory),
        catalog::CatalogManagementMode::Unspecified => {
            anyhow::bail!("heartbeat omitted the catalog mode")
        }
    }
}

pub(super) fn only_header_receipt(
    response: RawUnaryResponse<proto::ApplyTaskOperationsResponse>,
    header: &proto::NodeExecutionCreationHeader,
    subject: &str,
) -> Result<proto::TaskOperationReceipt> {
    ensure!(
        response.grpc_status == tonic::Code::Ok as u16,
        "{subject} returned grpc-status={} message={:?}",
        response.grpc_status,
        response.grpc_message
    );
    let message = response.message.context("missing Apply response")?;
    ensure!(
        message.receipts.is_empty(),
        "{subject} returned unexpected Task receipts"
    );
    let receipt = message.header_receipt.context("missing header receipt")?;
    let id = header
        .envelope
        .as_ref()
        .and_then(|e| e.operation_id.as_ref())
        .context("missing creation header ID")?;
    ensure!(
        receipt.operation_id.as_ref() == Some(id),
        "{subject} returned a foreign header receipt"
    );
    novarocks_rpc_codec::operation::decode_receipt_header(
        &receipt,
        novarocks_rpc_codec::FieldPath::root("scenario_header_receipt"),
    )?;
    Ok(receipt)
}
pub(super) fn only_successful_receipt(
    response: RawUnaryResponse<proto::ApplyTaskOperationsResponse>,
    subject: &str,
) -> Result<proto::TaskOperationReceipt> {
    ensure!(
        response.grpc_status == tonic::Code::Ok as u16,
        "{subject} returned grpc-status={} message={:?}",
        response.grpc_status,
        response.grpc_message
    );
    let message = response
        .message
        .with_context(|| format!("{subject} returned no response message"))?;
    ensure!(
        message.header_receipt.is_none(),
        "{subject} returned an unexpected header receipt"
    );
    let mut receipts = message.receipts;
    ensure!(
        receipts.len() == 1,
        "{subject} must return exactly one receipt, got {}",
        receipts.len()
    );
    let receipt = receipts.remove(0);
    novarocks_rpc_codec::operation::decode_receipt_header(
        &receipt,
        novarocks_rpc_codec::FieldPath::root("scenario_receipt"),
    )?;
    Ok(receipt)
}

pub(super) fn raw_apply_task_operations_until(
    connector: &RpcEndpointConnector,
    authorization: &str,
    operations: Vec<proto::TaskOperation>,
    deadline: std::time::Instant,
) -> Result<RawUnaryResponse<proto::ApplyTaskOperationsResponse>> {
    raw_apply_until(connector, authorization, None, operations, deadline)
}

pub(super) fn raw_apply_until(
    connector: &RpcEndpointConnector,
    authorization: &str,
    creation_header: Option<proto::NodeExecutionCreationHeader>,
    operations: Vec<proto::TaskOperation>,
    deadline: std::time::Instant,
) -> Result<RawUnaryResponse<proto::ApplyTaskOperationsResponse>> {
    raw_unary_response_until(
        connector,
        "/novarocks.WorkerService/ApplyTaskOperations",
        authorization,
        proto::ApplyTaskOperationsRequest {
            creation_header,
            response_max_bytes: RAW_ORDINARY_RESPONSE_MAX_BYTES,
            operations,
        },
        deadline,
    )
}

pub(super) fn authorization_header(trust: &RpcTrust) -> Result<String> {
    let mut request = tonic::Request::new(());
    trust
        .apply_client_authorization(request.metadata_mut())
        .map_err(anyhow::Error::msg)?;
    request
        .metadata()
        .get("authorization")
        .context("RPC trust omitted authorization")?
        .to_str()
        .context("RPC trust authorization is not ASCII")
        .map(ToOwned::to_owned)
}

pub(super) fn raw_unary<M: Message, R: Message + Default>(
    connector: RpcEndpointConnector,
    path: &str,
    authorization: &str,
    message: M,
    deadline: std::time::Instant,
) -> Result<R> {
    raw_unary_until(connector, path, authorization, message, deadline)
}

pub(super) fn raw_unary_until<M: Message, R: Message + Default>(
    connector: RpcEndpointConnector,
    path: &str,
    authorization: &str,
    message: M,
    deadline: std::time::Instant,
) -> Result<R> {
    let response = raw_unary_response_until(&connector, path, authorization, message, deadline)?;
    ensure!(
        response.grpc_status == tonic::Code::Ok as u16,
        "raw RPC returned non-OK grpc-status={} message={:?}",
        response.grpc_status,
        response.grpc_message
    );
    response
        .message
        .context("raw RPC returned no response message")
}

pub(super) struct RawUnaryResponse<R> {
    pub(super) grpc_status: u16,
    pub(super) grpc_message: Option<String>,
    pub(super) ingress_rejection: Option<String>,
    pub(super) message: Option<R>,
}

pub(super) fn raw_unary_response<M: Message, R: Message + Default>(
    connector: &RpcEndpointConnector,
    path: &str,
    authorization: &str,
    message: M,
    deadline: std::time::Instant,
) -> Result<RawUnaryResponse<R>> {
    raw_unary_response_until(connector, path, authorization, message, deadline)
}

/// One explicit fixture-owned physical connection. Cloned clients multiplex
/// streams on this connection; they never create another peer incarnation.
pub(super) struct RawUnaryConnection {
    runtime: Arc<tokio::runtime::Runtime>,
    sender: Option<client::SendRequest<Bytes>>,
    connection_job: Option<tokio::task::JoinHandle<Result<(), h2::Error>>>,
    close_failure: Option<String>,
    original_deadline: Option<std::time::Instant>,
}

#[derive(Clone)]
pub(super) struct RawUnaryClient {
    runtime: Arc<tokio::runtime::Runtime>,
    sender: client::SendRequest<Bytes>,
    original_deadline: Option<std::time::Instant>,
}

impl RawUnaryConnection {
    pub(super) fn connect_until(
        connector: &RpcEndpointConnector,
        deadline: std::time::Instant,
    ) -> Result<Self> {
        Self::connect_with_deadline(connector, Some(deadline))
    }
    fn connect_with_deadline(
        connector: &RpcEndpointConnector,
        deadline: Option<std::time::Instant>,
    ) -> Result<Self> {
        if let Some(deadline) = deadline {
            ensure!(
                std::time::Instant::now() < deadline,
                "raw RPC original connect deadline expired"
            );
        }
        let runtime = Arc::new(tokio::runtime::Runtime::new()?);
        let connect = async {
            let stream = connector.connect().await.map_err(anyhow::Error::msg)?;
            let (sender, connection) = client::handshake(stream).await?;
            let connection_job = tokio::spawn(connection);
            Ok::<_, anyhow::Error>((sender, connection_job))
        };
        let (sender, connection_job) = runtime.block_on(async {
            match deadline {
                Some(deadline) => {
                    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), connect)
                        .await
                        .context("raw RPC original TCP/TLS/H2 deadline expired")?
                }
                None => connect.await,
            }
        })?;
        let mut connection = Self {
            runtime,
            sender: Some(sender),
            connection_job: Some(connection_job),
            close_failure: None,
            original_deadline: deadline,
        };
        if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            return combine_raw_cleanup(
                Err(anyhow::anyhow!(
                    "raw RPC connection completed after its original deadline"
                )),
                connection.close(),
            );
        }
        Ok(connection)
    }

    /// Hold the original response until the caller drops the body. Opening
    /// headers alone do not prove the server installed the subscription.
    pub(super) fn hold_subscription(
        &self,
        authorization: &str,
        node_execution: proto::NodeExecutionRef,
        generation: u64,
    ) -> Result<h2::RecvStream> {
        use bytes::BytesMut;
        let sender = self.sender.as_ref().context("connection closed")?.clone();
        let deadline = self
            .original_deadline
            .context("subscription requires a deadline")?;
        self.runtime.block_on(async {
            tokio::time::timeout_at(deadline.into(),async {
                let request=Request::builder().method("POST").uri("/novarocks.WorkerService/SubscribeTaskStatus")
                    .header(header::CONTENT_TYPE,"application/grpc").header("te","trailers")
                    .header(header::AUTHORIZATION,authorization).body(())?;
                let mut sender=sender.ready().await?;
                let (reply,mut stream)=sender.send_request(request,false)?;
                let bytes=proto::SubscribeTaskStatusRequest{node_execution:Some(node_execution),generation,resume_revision:0}.encode_to_vec();
                let mut frame=vec![0];
                frame.extend_from_slice(&u32::try_from(bytes.len())?.to_be_bytes());
                frame.extend_from_slice(&bytes);
                stream.send_data(frame.into(),true)?;
                let mut body=reply.await?.into_body();
                let mut pending=BytesMut::new();
                while let Some(bytes)=body.data().await{
                    let bytes=bytes?;
                    body.flow_control().release_capacity(bytes.len())?;
                    pending.extend_from_slice(&bytes);
                    if pending.len()<5{continue}
                    ensure!(pending[0]==0,"unexpected compression");
                    let len=u32::from_be_bytes(pending[1..5].try_into()?) as usize;
                    if pending.len()<len+5{continue}
                    let frame=proto::TaskStatusStreamEvent::decode(&pending[5..5+len])?;
                    ensure!(matches!(frame.event,Some(proto::task_status_stream_event::Event::CatchUpComplete(cut)) if cut.generation==generation),"empty node execution did not reach catch-up");
                    return Ok(body);
                }
                anyhow::bail!("subscription closed before catch-up: {:?}",body.trailers().await?)
            }).await.context("subscription deadline expired")?
        })
    }

    pub(super) fn client(&self) -> RawUnaryClient {
        RawUnaryClient {
            runtime: Arc::clone(&self.runtime),
            sender: self.sender.as_ref().expect("live raw H2 fixture").clone(),
            original_deadline: self.original_deadline,
        }
    }

    /// Cancellation is explicit and joined: dropping a task handle alone would
    /// detach the IO connection job and leave a physical closing generation alive.
    pub(super) fn close(&mut self) -> Result<()> {
        drop(self.sender.take());
        if let Some(connection_job) = self.connection_job.take() {
            connection_job.abort();
            let failure = match self.runtime.block_on(connection_job) {
                Ok(Ok(())) => None,
                Err(error) if error.is_cancelled() => None,
                Ok(Err(error)) => Some(format!(
                    "original raw RPC H2 connection job failed during actual join: {error}"
                )),
                Err(error) => Some(format!(
                    "original raw RPC H2 connection job panicked during actual join: {error}"
                )),
            };
            if failure.is_some() {
                self.close_failure = failure;
            }
        }
        match &self.close_failure {
            Some(failure) => Err(anyhow::anyhow!(failure.clone())),
            None => Ok(()),
        }
    }
}

impl Drop for RawUnaryConnection {
    fn drop(&mut self) {
        if let Err(error) = self.close() {
            eprintln!("Raw RPC actual exit failed: {error:#}");
        }
    }
}

/// An authenticated HTTP/2 stream with the final DATA byte still at the sender.
pub(super) struct PartialUnary {
    stream: h2::SendStream<Bytes>,
    response: client::ResponseFuture,
    tail: Bytes,
    runtime: Arc<tokio::runtime::Runtime>,
    deadline: std::time::Instant,
}

async fn decode_unary_response<R: Message + Default>(
    response: client::ResponseFuture,
) -> Result<RawUnaryResponse<R>> {
    let response = response.await?;
    ensure!(
        response.status().as_u16() == 200,
        "raw RPC returned HTTP {}",
        response.status()
    );
    let header_status = grpc_status(response.headers());
    let header_message = grpc_message(response.headers());
    let (head, mut body) = response.into_parts();
    let mut bytes = Vec::new();
    while let Some(chunk) = body.data().await {
        let chunk = chunk?;
        bytes.extend_from_slice(&chunk);
        body.flow_control().release_capacity(chunk.len())?;
    }
    let trailers = body.trailers().await?;
    let mut rejections = std::iter::once(&head.headers)
        .chain(trailers.iter())
        .flat_map(|headers| headers.get_all("x-novarocks-ingress-rejection"));
    let ingress_rejection = rejections
        .next()
        .map(|v| v.to_str().map(str::to_owned))
        .transpose()?;
    ensure!(
        rejections.next().is_none(),
        "ambiguous RPC ingress rejection"
    );
    let status = header_status
        .or_else(|| trailers.as_ref().and_then(grpc_status))
        .context("raw RPC omitted grpc-status")?;
    let message = header_message.or_else(|| trailers.as_ref().and_then(grpc_message));
    let decoded = if bytes.is_empty() {
        None
    } else {
        ensure!(
            bytes.len() >= 5 && bytes[0] == 0,
            "raw RPC response lacks uncompressed gRPC frame"
        );
        let length =
            u32::from_be_bytes(bytes[1..5].try_into().expect("frame header width")) as usize;
        ensure!(
            bytes.len() == length + 5,
            "raw RPC response frame length mismatch"
        );
        Some(R::decode(&bytes[5..]).context("decode raw gRPC response")?)
    };
    Ok(RawUnaryResponse {
        grpc_status: status,
        ingress_rejection,
        grpc_message: message,
        message: decoded,
    })
}

impl PartialUnary {
    pub(super) fn send_tail(&mut self) -> Result<()> {
        self.runtime.block_on(async {
            tokio::time::timeout_at(self.deadline.into(), async {
                self.stream.reserve_capacity(self.tail.len());
                while self.stream.capacity() < self.tail.len() {
                    std::future::poll_fn(|cx| self.stream.poll_capacity(cx))
                        .await
                        .context("stream ended before tail")??;
                }
                self.stream
                    .send_data(std::mem::take(&mut self.tail), true)?;
                Ok(())
            })
            .await
            .context("original partial RPC tail deadline")?
        })
    }

    pub(super) fn finish<R: Message + Default>(self) -> Result<RawUnaryResponse<R>> {
        self.runtime.block_on(async {
            tokio::time::timeout_at(self.deadline.into(), decode_unary_response(self.response))
                .await
                .context("original partial RPC deadline")?
        })
    }

    pub(super) fn cancel(mut self) {
        self.stream.send_reset(h2::Reason::CANCEL);
    }
}

impl RawUnaryClient {
    pub(super) fn send_prefix(
        &self,
        path: &str,
        authorization: &str,
        message: impl Message,
        token: Option<&str>,
        timeout: Option<std::time::Duration>,
        deadline: std::time::Instant,
    ) -> Result<PartialUnary> {
        let deadline = self
            .original_deadline
            .map_or(deadline, |original| original.min(deadline));
        let mut request = Request::builder()
            .method("POST")
            .uri(path)
            .header(header::CONTENT_TYPE, "application/grpc")
            .header("te", "trailers")
            .header(header::AUTHORIZATION, authorization);
        let len = u32::try_from(message.encoded_len())?;
        let mut frame = Vec::with_capacity(len as usize + 5);
        frame.push(0);
        frame.extend_from_slice(&len.to_be_bytes());
        message.encode(&mut frame)?;
        let mut prefix = Bytes::from(frame);
        let tail = prefix.split_off(prefix.len() - 1);
        if let Some(timeout) = timeout {
            request = request.header("grpc-timeout", format!("{}m", timeout.as_millis()));
        }
        if let Some(token) = token {
            request = request
                .header("x-novarocks-receive-token", token)
                .header("x-novarocks-receive-prefix", prefix.len().to_string());
        }
        let sender = self.sender.clone();
        self.runtime.block_on(async {
            tokio::time::timeout_at(deadline.into(), async {
                let (response, mut stream) = sender
                    .ready()
                    .await?
                    .send_request(request.body(())?, false)?;
                while !prefix.is_empty() {
                    stream.reserve_capacity(prefix.len());
                    let available = std::future::poll_fn(|cx| stream.poll_capacity(cx))
                        .await
                        .context("stream closed before final DATA")??;
                    if available != 0 {
                        stream.send_data(prefix.split_to(available.min(prefix.len())), false)?;
                    }
                }
                Ok(PartialUnary {
                    stream,
                    response,
                    tail,
                    runtime: self.runtime.clone(),
                    deadline,
                })
            })
            .await
            .context("RPC prefix send deadline")?
        })
    }

    /// Header-only rejection on this same physical connection and its original
    /// deadline. The caller closes/joins the original owner on either outcome.
    pub(super) fn header_rejection_until(
        &self,
        path: &str,
        authorization: &str,
        extra_name: &str,
        extra_value: &str,
        original_deadline: std::time::Instant,
    ) -> Result<tonic::Status> {
        let deadline = self
            .original_deadline
            .map_or(original_deadline, |original| {
                original.min(original_deadline)
            });
        ensure!(
            std::time::Instant::now() < deadline,
            "raw RPC original header deadline expired"
        );
        let mut sender = self.sender.clone();
        let outcome = self.runtime.block_on(async move {
            tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), async move {
                let request = Request::builder()
                    .method("POST")
                    .uri(path)
                    .header(header::CONTENT_TYPE, "application/grpc")
                    .header("te", "trailers")
                    .header(header::AUTHORIZATION, authorization)
                    .header(extra_name, extra_value)
                    .body(())?;
                sender = sender.ready().await?;
                let (response, unwritten_body) = sender.send_request(request, false)?;
                let response = response.await?;
                let status = tonic::Status::from_header_map(response.headers())
                    .context("early RPC ingress rejection omitted grpc-status")?;
                drop(unwritten_body);
                Ok::<_, anyhow::Error>(status)
            })
            .await
            .context("raw RPC original ready/header deadline expired")?
        })?;
        ensure!(
            std::time::Instant::now() < deadline,
            "raw RPC header response completed after its original deadline"
        );
        Ok(outcome)
    }
    pub(super) fn response_with_hold_until<M: Message, R: Message + Default>(
        &self,
        path: &str,
        authorization: &str,
        message: M,
        hold_token: Option<&str>,
        original_deadline: std::time::Instant,
    ) -> Result<RawUnaryResponse<R>> {
        self.response_with_deadline(
            path,
            authorization,
            message,
            hold_token,
            Some(original_deadline),
        )
    }
    fn response_with_deadline<M: Message, R: Message + Default>(
        &self,
        path: &str,
        authorization: &str,
        message: M,
        hold_token: Option<&str>,
        deadline: Option<std::time::Instant>,
    ) -> Result<RawUnaryResponse<R>> {
        let deadline = match (self.original_deadline, deadline) {
            (Some(original), Some(request)) => Some(original.min(request)),
            (original, request) => original.or(request),
        };
        if let Some(deadline) = deadline {
            ensure!(
                std::time::Instant::now() < deadline,
                "raw RPC original request deadline expired"
            );
        }
        let mut payload = Vec::new();
        message.encode(&mut payload)?;
        let mut frame = Vec::with_capacity(payload.len() + 5);
        frame.push(0);
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&payload);
        let mut sender = self.sender.clone();
        let response = async move {
            let mut request = Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/grpc")
                .header("te", "trailers")
                .header(header::AUTHORIZATION, authorization);
            if let Some(token) = hold_token {
                request = request.header("x-novarocks-ingress-hold-token", token);
            }
            let request = request.body(())?;
            // Readiness belongs to each sender handle, including concurrent
            // streams approaching the peer's advertised stream limit.
            sender = sender.ready().await?;
            let (response, mut send_stream) = sender.send_request(request, false)?;
            send_stream.send_data(Bytes::from(frame), true)?;
            decode_unary_response(response).await
        };
        let result = self.runtime.block_on(async move {
            match deadline {
                Some(deadline) => {
                    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), response)
                        .await
                        .context("raw RPC original ready/response/body/trailers deadline expired")?
                }
                None => response.await,
            }
        })?;
        ensure!(
            deadline.is_none_or(|deadline| std::time::Instant::now() < deadline),
            "raw RPC response completed after its original deadline"
        );
        Ok(result)
    }
}

pub(super) fn raw_unary_response_until<M: Message, R: Message + Default>(
    connector: &RpcEndpointConnector,
    path: &str,
    authorization: &str,
    message: M,
    original_deadline: std::time::Instant,
) -> Result<RawUnaryResponse<R>> {
    raw_unary_response_with_hold_until(
        connector,
        path,
        authorization,
        message,
        None,
        original_deadline,
    )
}
fn raw_unary_response_with_hold_until<M: Message, R: Message + Default>(
    connector: &RpcEndpointConnector,
    path: &str,
    authorization: &str,
    message: M,
    hold_token: Option<&str>,
    original_deadline: std::time::Instant,
) -> Result<RawUnaryResponse<R>> {
    let mut connection = RawUnaryConnection::connect_until(connector, original_deadline)?;
    let primary = connection.client().response_with_hold_until(
        path,
        authorization,
        message,
        hold_token,
        original_deadline,
    );
    combine_raw_cleanup(primary, connection.close())
}

pub(super) fn combine_raw_cleanup<T>(primary: Result<T>, cleanup: Result<()>) -> Result<T> {
    match (primary, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(primary), Err(cleanup)) => {
            anyhow::bail!("{primary:#}; raw RPC actual exit: {cleanup:#}")
        }
        (Err(error), _) | (_, Err(error)) => Err(error),
    }
}

fn grpc_status(headers: &http::HeaderMap) -> Option<u16> {
    headers
        .get("grpc-status")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse().ok())
}

fn grpc_message(headers: &http::HeaderMap) -> Option<String> {
    headers
        .get("grpc-message")
        .and_then(|value| value.to_str().ok())
        .map(ToOwned::to_owned)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};
    #[test]
    fn raw_connection_job_actual_exit_retains_failure_and_panic_across_repeated_close() {
        let runtime = Arc::new(tokio::runtime::Runtime::new().unwrap());
        for panic in [false, true] {
            let connection_job = runtime.spawn(async move {
                if panic {
                    panic!("intentional raw connection job regression panic");
                }
                Err(h2::Error::from(h2::Reason::INTERNAL_ERROR))
            });
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_secs(2), async {
                    while !connection_job.is_finished() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            });
            let mut connection = RawUnaryConnection {
                runtime: Arc::clone(&runtime),
                sender: None,
                connection_job: Some(connection_job),
                close_failure: None,
                original_deadline: Some(Instant::now() + Duration::from_secs(2)),
            };
            let original = connection.close().unwrap_err().to_string();
            assert!(original.contains(if panic { "panicked" } else { "failed" }));
            assert!(connection.connection_job.is_none());
            assert_eq!(connection.close().unwrap_err().to_string(), original);
            let combined = combine_raw_cleanup::<()>(
                Err(anyhow::anyhow!("original RPC failed")),
                connection.close(),
            )
            .unwrap_err()
            .to_string();
            assert!(combined.contains("original RPC failed") && combined.contains(&original));
        }
    }
    #[test]
    fn raw_connection_job_cancellation_is_actually_joined_and_has_no_failure_verdict() {
        let runtime = Arc::new(tokio::runtime::Runtime::new().unwrap());
        let connection_job = runtime.spawn(std::future::pending::<Result<(), h2::Error>>());
        let mut connection = RawUnaryConnection {
            runtime,
            sender: None,
            connection_job: Some(connection_job),
            close_failure: None,
            original_deadline: Some(Instant::now() + Duration::from_secs(2)),
        };
        connection.close().unwrap();
        assert!(connection.connection_job.is_none());
        connection.close().unwrap();
    }

    use super::*;

    #[test]
    fn grpc_status_accepts_initial_response_headers() {
        let mut headers = http::HeaderMap::new();
        headers.insert("grpc-status", http::HeaderValue::from_static("0"));

        assert_eq!(grpc_status(&headers), Some(0));
    }
}
