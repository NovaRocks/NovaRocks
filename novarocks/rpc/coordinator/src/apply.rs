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

//! Readiness and exactly one Apply RPC on its selected connection.
//! The original FE owner records local submission synchronously.
use crate::{
    data_runtime::CachedRpcChannel,
    transport::{ChannelAcquisitionError, Client},
};
use novarocks_coordination_types::OperationDispatchResult;
use novarocks_execution_types::OperationOutcome;
use novarocks_proto::novarocks as proto;
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_transport::rpc_codec::{RpcProstCodec, UnaryEncodingPlan};
use novarocks_rpc_transport::rpc_lane::ReservedRpcCall;
use std::fmt;
use tokio::time::Instant;
mod receipts;
pub use receipts::*;

#[cfg(novarocks_dev_controls)]
pub fn apply_status_for_test(status: &tonic::Status) -> OperationDispatchResult {
    classify_apply_status(status)
}

fn classify_apply_status(status: &tonic::Status) -> OperationDispatchResult {
    if novarocks_rpc_transport::rpc_codec::is_operation_reply_preflight_failure(status) {
        // A reply arrived but its generated tree exceeded the original reply
        // grammar. This is a local refusal, never a Worker verdict or proof
        // of no remote effect. It must not authorize another dispatch.
        return OperationDispatchResult::ApplyReplyContractViolation;
    }
    // Remote NO_ERROR GOAWAY leaves this immutable operation's outcome unknown.
    if status.code() == tonic::Code::Internal
        && task_operation_h2_source(status).is_some_and(|source| {
            source.is_go_away
                && source.is_remote
                && source.reason == Some(u32::from(h2::Reason::NO_ERROR))
        })
    {
        return OperationDispatchResult::TransportUnknown;
    }
    match status.code() {
        tonic::Code::Unavailable
        | tonic::Code::DeadlineExceeded
        | tonic::Code::Cancelled
        | tonic::Code::Unknown => OperationDispatchResult::TransportUnknown,
        // A gRPC failure is never a Worker receipt. RPC ingress marks its
        // pre-admission category in metadata; an unmarked limit fails closed.
        tonic::Code::ResourceExhausted => {
            use novarocks_coordination_types::IngressRejection as Reason;
            use novarocks_rpc_transport::ingress::IngressRejection as Marker;
            OperationDispatchResult::IngressRejected(match Marker::from_status(status) {
                Some(Marker::DataJobsFull) => Reason::DataJobsFull,
                Some(Marker::BodyLimit) => Reason::BodyLimit,
                Some(Marker::RequestPreflight) => Reason::RequestPreflight,
                None => Reason::UnclassifiedCapacity,
            })
        }
        _ => OperationDispatchResult::UnclassifiedRejection,
    }
}

pub struct TaskOperationH2Source {
    pub reason: Option<u32>,
    pub is_go_away: bool,
    pub is_reset: bool,
    pub is_remote: bool,
    pub is_library: bool,
    pub is_io: bool,
    pub io_kind: Option<std::io::ErrorKind>,
    pub io_raw_os_error: Option<i32>,
}

impl fmt::Debug for TaskOperationH2Source {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TaskOperationH2Source")
            .field("reason", &self.reason)
            .field("is_go_away", &self.is_go_away)
            .field("is_reset", &self.is_reset)
            .field("is_remote", &self.is_remote)
            .field("is_library", &self.is_library)
            .field("is_io", &self.is_io)
            .field("io_kind", &self.io_kind)
            .field("io_raw_os_error", &self.io_raw_os_error)
            .finish()
    }
}

// Diagnostics borrow only the original typed source; messages grant no facts.
#[cfg(novarocks_dev_controls)]
pub fn h2_source_for_test(status: &tonic::Status) -> Option<TaskOperationH2Source> {
    task_operation_h2_source(status)
}

fn task_operation_h2_source(status: &tonic::Status) -> Option<TaskOperationH2Source> {
    let mut source = std::error::Error::source(status);
    while let Some(error) = source {
        if let Some(error) = error.downcast_ref::<h2::Error>() {
            let io = error.get_io();
            return Some(TaskOperationH2Source {
                reason: error.reason().map(u32::from),
                is_go_away: error.is_go_away(),
                is_reset: error.is_reset(),
                is_remote: error.is_remote(),
                is_library: error.is_library(),
                is_io: error.is_io(),
                io_kind: io.map(std::io::Error::kind),
                io_raw_os_error: io.and_then(std::io::Error::raw_os_error),
            });
        }
        source = error.source();
    }
    None
}

#[expect(
    clippy::large_enum_variant,
    reason = "A single transient request moves directly into tonic. Boxing the ordinary variant would allocate on every ordinary batch."
)]
pub enum EncodedMethodRequest {
    Ordinary(proto::ApplyTaskOperationsRequest),
    Control(proto::ApplyTaskControlOperationsRequest),
}

impl EncodedMethodRequest {
    pub fn response_max_bytes(&self) -> u64 {
        match self {
            Self::Ordinary(value) => value.response_max_bytes,
            Self::Control(value) => value.response_max_bytes,
        }
    }
}

pub struct ReadyApply {
    call: ReservedRpcCall,
    acquired: CachedRpcChannel,
    method: RpcMethod,
    client: Client,
    deadline: Instant,
}

impl Client {
    pub async fn ready_apply(
        &self,
        method: RpcMethod,
        deadline: Instant,
    ) -> Result<ReadyApply, ChannelAcquisitionError> {
        if !matches!(
            method,
            RpcMethod::ApplyTaskOperations | RpcMethod::ApplyTaskControlOperations
        ) {
            return Err(ChannelAcquisitionError::fatal("expected Apply RPC method"));
        }
        let (call, acquired) = self.ready_call(method, deadline).await?;
        Ok(ReadyApply {
            call,
            acquired,
            method,
            client: self.clone(),
            deadline,
        })
    }
}

impl ReadyApply {
    pub async fn submit(
        self,
        request: EncodedMethodRequest,
        original_count: usize,
        expires_at: Instant,
        submitted: impl FnOnce() + Send,
    ) -> Result<ApplyReply, OperationDispatchResult> {
        let ReadyApply {
            call: reserved,
            acquired,
            method,
            client,
            deadline,
        } = self;
        // The submission interceptor authenticates each RPC. Require a bound
        // coordinator and TLS before handing any login fields to that service.
        if let EncodedMethodRequest::Ordinary(batch) = &request
            && batch
                .creation_header
                .as_ref()
                .is_some_and(|header| !header.query_credentials.is_empty())
            && !client.protects_query_credentials()
        {
            tracing::warn!("Query credentials require authenticated coordinator RPC over TLS");
            return Err(OperationDispatchResult::NonWorkerRejected);
        }
        let expires_at = deadline.min(expires_at);
        let (actual_method, count) = match &request {
            EncodedMethodRequest::Ordinary(batch) => (
                RpcMethod::ApplyTaskOperations,
                batch.operations.len() + usize::from(batch.creation_header.is_some()),
            ),
            EncodedMethodRequest::Control(batch) => (
                RpcMethod::ApplyTaskControlOperations,
                batch.operations.len(),
            ),
        };
        let limit = client.method_message_limits(method).1;
        let bytes = match &request {
            EncodedMethodRequest::Ordinary(batch) => prost::Message::encoded_len(batch),
            EncodedMethodRequest::Control(batch) => prost::Message::encoded_len(batch),
        };
        if bytes > client.method_message_limits(method).0
            || actual_method != method
            || original_count != count
            || request.response_max_bytes() != limit as u64
        {
            return Err(OperationDispatchResult::NonWorkerRejected);
        }
        let reply_plan =
            novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan::for_response(
                count, limit,
            )
            .map_err(|_| OperationDispatchResult::NonWorkerRejected)?;
        if Instant::now() >= expires_at {
            return Err(OperationDispatchResult::NonWorkerRejected);
        }
        let mut handed_off = false;
        let call = async {
            let mut grpc =
                client.grpc_for_submission(reserved, &acquired, method, expires_at, || {
                    handed_off = true;
                    submitted();
                });
            match request {
                EncodedMethodRequest::Ordinary(request) => {
                    let encoding = UnaryEncodingPlan::for_original_operation(bytes)
                        .expect("the encoded batch passed its method size check");
                    let wire = tonic::Request::new(request);
                    let codec = RpcProstCodec::with_original_operation_plans(reply_plan, encoding);
                    grpc.unary(
                        wire,
                        tonic::codegen::http::uri::PathAndQuery::from_static(
                            method.contract().path,
                        ),
                        codec,
                    )
                    .await
                }
                EncodedMethodRequest::Control(request) => {
                    let codec = RpcProstCodec::for_control_reply(
                        request.operations.len(),
                        client.method_message_limits(method).1,
                    );
                    grpc.unary(
                        tonic::Request::new(request),
                        tonic::codegen::http::uri::PathAndQuery::from_static(
                            method.contract().path,
                        ),
                        codec,
                    )
                    .await
                }
            }
        };
        let result = tokio::time::timeout_at(expires_at, call).await;
        // A retired generation, local deadline or auth failure cannot
        // evict a connection or turn this unsubmitted send into an unknown.
        if !handed_off {
            // Another call can observe the loss of a shared connection after
            // this one selected it. That says nothing about this request.
            return Err(if acquired.is_retired() {
                OperationDispatchResult::DefinitelyUnsent
            } else {
                OperationDispatchResult::NonWorkerRejected
            });
        }
        let outcome = match result {
            Ok(result) => result.map(tonic::Response::into_inner).map_err(|status| {
                let outcome = classify_apply_status(&status);
                tracing::warn!(
                    method = ?method,
                    channel_slot = ?acquired.slot(),
                    worker = ?client.worker_process_id(),
                    response_max_bytes = client.method_message_limits(method).1,
                    dispatch = ?outcome,
                    code = ?status.code(),
                    detail = status.message(),
                    "task operation rpc failed"
                );
                outcome
            }),
            Err(_) => Err(OperationDispatchResult::TransportUnknown),
        };
        match outcome {
            Ok(response) => Ok(ApplyReply {
                response,
                client,
                acquired,
                method,
            }),
            Err(dispatch) => {
                if dispatch == OperationDispatchResult::TransportUnknown {
                    // An old response cannot evict an already-replaced channel.
                    client.invalidate_channel_if_current(method, &acquired);
                }
                Err(dispatch)
            }
        }
    }
}

/// Carries the generation that actually replied through identity validation.
pub struct ApplyReply {
    response: proto::ApplyTaskOperationsResponse,
    client: Client,
    acquired: CachedRpcChannel,
    method: RpcMethod,
}
impl ApplyReply {
    pub fn project(self, sent: &[SentOperation]) -> Vec<ReceiptFact> {
        let facts = project_apply_response(sent, &self.response);
        if facts
            .iter()
            .any(|f| f.worker_outcome() == Some(OperationOutcome::IdentityMismatch))
        {
            self.client
                .invalidate_channel_if_current(self.method, &self.acquired);
        }
        facts
    }
}
