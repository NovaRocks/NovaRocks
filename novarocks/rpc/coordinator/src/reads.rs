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

//! Single RPC reads from a frozen Worker process. These futures do not
//! decide which observations are due, replay a request or advance a cursor.
use crate::data_runtime::WorkerCalls;
use crate::transport::{ChannelAcquisitionError, Client};
use novarocks_execution_types::{
    DomainVersion, FetchTaskDynamicFilters, FinalTaskInfoKey, OperationOutcome, QueryId,
    RuntimeEndpoint, TaskIdentity, TaskInfo, TaskInfoUnavailable, TaskOperationId,
};
use novarocks_rpc_codec::FieldPath;
use novarocks_rpc_codec::operation::{
    decode_operation_outcome, encode_fetch_dynamic_filters, encode_get_final_task_info,
    encode_get_task_info,
};
use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod};
use novarocks_rpc_codec::status::{decode_final_task_info, decode_task_info_response};
use novarocks_rpc_transport::process_refusal::refusing_process;
use std::sync::Arc;
pub mod terminal;
pub use novarocks_coordination::diagnostics::{
    FinalNodeExecutionInfoRead, FinalReadError, FinalTaskInfoRead,
};
use tokio::time::Instant;

mod filter;
use filter::classify_dynamic_filter_status;
pub use filter::{decode_dynamic_filter_response, encode_dynamic_filter_request};
pub use novarocks_coordination::filters::DynamicFilterReadError;
use novarocks_coordination::filters::FilterRead as DynamicFilterRead;
use novarocks_execution_types::NodeExecutionRef;

use novarocks_execution_types::filter_feedback::{TaskFeedbackOutcome, TaskRuntimeFilterFeedback};
/// Recovers one channel's feedback from the envelope a task advertised.
///
/// Every field is required. A kind this carrier does not use, a digest of
/// the wrong width, or a canonical domain with no payload is refused rather
/// than read as an empty or default statement: an unusable envelope is a
/// disagreement about the carrier, not a channel that reported nothing.
pub fn parse_feedback(
    envelope: &novarocks_proto::filter::RuntimeFilterEnvelope,
) -> Result<TaskRuntimeFilterFeedback, String> {
    use novarocks_proto::filter::RuntimeFilterEnvelopeKind;

    let kind = RuntimeFilterEnvelopeKind::try_from(envelope.kind).map_err(|_| {
        format!(
            "task runtime filter feedback kind {} is unknown",
            envelope.kind
        )
    })?;
    let outcome = match kind {
        RuntimeFilterEnvelopeKind::DegradedLogical => {
            if envelope.payload.is_empty() {
                return Err(
                    "task runtime filter feedback claims a canonical domain but carries no \
                         payload"
                        .into(),
                );
            }
            TaskFeedbackOutcome::CanonicalDomain(envelope.payload.clone())
        }
        RuntimeFilterEnvelopeKind::Unavailable => TaskFeedbackOutcome::Unavailable,
        other => {
            return Err(format!(
                "task runtime filter feedback carries envelope kind {other:?}, which is not a \
                     terminal logical outcome"
            ));
        }
    };
    let query_id = envelope
        .query_id
        .as_ref()
        .map(|id| QueryId::new(id.hi, id.lo))
        .ok_or("task runtime filter feedback carries no query id")?;
    let contract_digest: [u8; 32] = envelope
        .schema_digest
        .as_slice()
        .try_into()
        .map_err(|_| "task runtime filter feedback contract digest is not 32 bytes")?;
    Ok(TaskRuntimeFilterFeedback {
        query_id,
        channel_id: envelope.channel_id,
        deployment_epoch: envelope.deployment_epoch,
        contract_digest,
        outcome,
    })
}

impl From<ChannelAcquisitionError> for FinalReadError {
    fn from(error: ChannelAcquisitionError) -> Self {
        match error {
            ChannelAcquisitionError::Fatal(detail) => Self::Refused(detail),
            other => Self::Unanswered(other.to_string()),
        }
    }
}

/// Codes that report a lost read, not a verdict on the request.
fn read_was_lost(code: tonic::Code) -> bool {
    matches!(
        code,
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
            | tonic::Code::Unknown
    )
}

fn classify_final_read_status(method: &str, status: &tonic::Status) -> FinalReadError {
    let detail = format!("{method} rpc failed: {status}");
    if read_was_lost(status.code()) {
        FinalReadError::Unanswered(detail)
    } else {
        FinalReadError::Refused(detail)
    }
}

/// The Worker holds this read until the record is sealed, and reports a wait
/// that ended first as a timeout. Every other outcome is its real answer.
fn classify_node_outcome(
    outcome: OperationOutcome,
) -> Result<FinalNodeExecutionInfoRead, FinalReadError> {
    match outcome {
        OperationOutcome::OperationTimedOut => Err(FinalReadError::Unanswered(
            "the node execution record was not sealed in time".into(),
        )),
        outcome => Ok(FinalNodeExecutionInfoRead::Unavailable(outcome)),
    }
}

/// Read one Task for a person. The request names the original process, and it
/// uses a connection of its own choice, not one an execution froze.
pub async fn read_task_info(
    calls: &WorkerCalls,
    data_endpoint: &RuntimeEndpoint,
    task: TaskIdentity,
    deadline: std::time::Instant,
) -> Result<Result<TaskInfo, TaskInfoUnavailable>, FinalReadError> {
    Client::for_endpoint(
        data_endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerData,
        task.worker_process_id(),
        calls.clone(),
    )
    .task_info(task, Instant::from_std(deadline))
    .await
}

impl Client {
    pub async fn dynamic_filters(
        &self,
        operation: TaskOperationId,
        identity: TaskIdentity,
        acknowledged: Option<DomainVersion>,
        address: &str,
        expires_at: Instant,
    ) -> Result<DynamicFilterRead, DynamicFilterReadError> {
        if !self.matches_backend(identity.worker_process_id()) {
            return Err(DynamicFilterReadError::Refused(
                "dynamic filter request addresses another process".into(),
            ));
        }
        let request = encode_dynamic_filter_request(operation, identity, acknowledged);
        let mut grpc = tokio::time::timeout_at(
            expires_at,
            self.grpc_for_short_read(RpcMethod::FetchTaskDynamicFilters, expires_at),
        )
        .await
        .map_err(|_| {
            DynamicFilterReadError::Unavailable(format!(
                "{address}: dynamic filter read could not acquire a channel in time"
            ))
        })?
        .map_err(|error| match error {
            crate::transport::ChannelAcquisitionError::Fatal(detail) => {
                DynamicFilterReadError::Refused(detail)
            }
            other => DynamicFilterReadError::Unavailable(other.to_string()),
        })?;
        let response =
            tokio::time::timeout_at(expires_at, grpc.fetch_task_dynamic_filters(request))
                .await
                .map_err(|_| {
                    DynamicFilterReadError::Unavailable(format!(
                        "{address}: dynamic filter read did not answer in time"
                    ))
                })?
                .map(tonic::Response::into_inner)
                .map_err(|error| classify_dynamic_filter_status(address, &error))?;

        decode_dynamic_filter_response(address, identity, response)
    }
    pub async fn final_node_execution_info(
        &self,
        node_execution: NodeExecutionRef,
        deadline: Instant,
    ) -> Result<FinalNodeExecutionInfoRead, FinalReadError> {
        if !self.matches_backend(node_execution.worker_process_id()) {
            return Err(FinalReadError::Refused(
                "node execution request addresses another process".into(),
            ));
        }
        use novarocks_rpc_codec::operation::{
            FinalNodeExecutionRead, decode_final_node_execution_info,
            encode_final_node_execution_read,
        };
        let method = RpcMethod::GetFinalNodeExecutionInfo;
        // One attempt, bounded by the caller from connection to reply. Every
        // Task of the node execution shares this record.
        let (call, acquired) = self.ready_call(method, deadline).await?;
        let mut grpc = self.grpc_for_submission(call, &acquired, method, deadline, || {});
        let limit = self.method_message_limits(method).1;
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        // Acquisition can use up the attempt's last millisecond.
        let max_wait = novarocks_execution_types::MaxWait::new(remaining)
            .map_err(|err| FinalReadError::Unanswered(err.to_string()))?;
        let response_max_bytes = self.reply_limit(method)?;
        let request = encode_final_node_execution_read(FinalNodeExecutionRead {
            node_execution,
            max_wait,
            response_max_bytes,
        });
        let response = tokio::time::timeout_at(
            deadline,
            grpc.unary(
                tonic::Request::new(request),
                tonic::codegen::http::uri::PathAndQuery::from_static(method.contract().path),
                novarocks_rpc_transport::rpc_codec::RpcProstCodec::for_final_node_reply(limit),
            ),
        )
        .await
        .map_err(|_| FinalReadError::Unanswered("final node execution read expired".into()))?
        .map_err(|err| classify_final_read_status("get_final_node_execution_info", &err))?
        .into_inner();
        match decode_final_node_execution_info(
            &response,
            node_execution,
            FieldPath::root("final_node_execution_info"),
        )
        .map_err(|e| FinalReadError::Refused(e.to_string()))?
        {
            Ok(info) => Ok(FinalNodeExecutionInfoRead::Available(
                terminal::contribution(&info),
            )),
            Err(outcome) => classify_node_outcome(outcome),
        }
    }
    pub async fn final_task_info(
        &self,
        key: FinalTaskInfoKey,
        address: &str,
        deadline: Instant,
    ) -> Result<FinalTaskInfoRead, FinalReadError> {
        let identity = key.identity();
        if !self.matches_backend(identity.worker_process_id()) {
            return Err(FinalReadError::Refused(
                "task info request addresses another process".into(),
            ));
        }
        let request =
            encode_get_final_task_info(key, self.reply_limit(RpcMethod::GetFinalTaskInfo)?);
        let mut grpc = tokio::time::timeout_at(
            deadline,
            self.grpc_for_short_read(RpcMethod::GetFinalTaskInfo, deadline),
        )
        .await
        .map_err(|_| {
            FinalReadError::Unanswered(format!(
                "{address}: final info read for task {identity} could not acquire a channel in time"
            ))
        })??;
        let response = tokio::time::timeout_at(deadline, grpc.get_final_task_info(request))
            .await
            .map_err(|_| {
                FinalReadError::Unanswered(format!(
                    "{address}: final info read for task {identity} did not answer in time"
                ))
            })?
            .map_err(|error| classify_final_read_status("get_final_task_info", &error))?
            .into_inner();
        let result = response.result.ok_or_else(|| {
            FinalReadError::Refused(format!("{address}: final info response carries no result"))
        })?;
        match result {
            novarocks_proto::novarocks::get_final_task_info_response::Result::Info(info) => {
                decode_final_task_info(key, &info, FieldPath::root("final_task_info"))
                    .map(|info| FinalTaskInfoRead::Available(Arc::new(info)))
                    .map_err(|error| format!("{address}: {error}"))
            }
            novarocks_proto::novarocks::get_final_task_info_response::Result::Unavailable(
                outcome,
            ) => decode_operation_outcome(outcome, FieldPath::root("final_task_info"))
                .map(FinalTaskInfoRead::Unavailable)
                .map_err(|error| format!("{address}: {error}")),
        }
        .map_err(FinalReadError::Refused)
    }

    /// One read of one Task as it is now. The caller owns the deadline and
    /// decides whether a person still waits for it.
    pub async fn task_info(
        &self,
        identity: TaskIdentity,
        deadline: Instant,
    ) -> Result<Result<TaskInfo, TaskInfoUnavailable>, FinalReadError> {
        let method = RpcMethod::GetTaskInfo;
        if !self.matches_backend(identity.worker_process_id()) {
            return Err(FinalReadError::Refused(
                "task info request addresses another process".into(),
            ));
        }
        let request = encode_get_task_info(identity, self.reply_limit(method)?);
        let response = tokio::time::timeout_at(deadline, async {
            let mut grpc = self.grpc_for_short_read(method, deadline).await?;
            grpc.get_task_info(request)
                .await
                .map_err(|error| classify_final_read_status("get_task_info", &error))
        })
        .await
        .map_err(|_| FinalReadError::Unanswered("task info read expired".into()))??
        .into_inner();
        decode_task_info_response(identity, &response, FieldPath::root("task_info"))
            .map_err(|error| FinalReadError::Refused(error.to_string()))
    }

    fn reply_limit(&self, method: RpcMethod) -> Result<std::num::NonZeroU64, FinalReadError> {
        std::num::NonZeroU64::new(self.method_message_limits(method).1 as u64)
            .ok_or_else(|| FinalReadError::Refused("zero reply limit".into()))
    }
}
/// What a `tonic::Status` is hiding, which its own `Display` never prints.
///
/// The classification below already reads `source()` to tell an HTTP/2
/// failure from a service-readiness one, and then the message threw it away.
/// So a broken connection reached every log and every client as the fixed
/// text `transport error`, and the io or h2 error that actually broke it --
/// a reset, a refused connection, a TLS alert -- was not recoverable from
/// outside the process. Whoever hits this next should not have to guess.
///
/// Transport-layer sources carry addresses and syscall errors, never
/// credential material; the status message itself is unchanged, so nothing
/// that was already redacted becomes visible here.
fn transport_error_chain(error: &tonic::Status) -> String {
    /// Enough to reach the io error under tonic and h2, bounded so a cyclic
    /// or pathological chain cannot turn one diagnostic into a flood.
    const MAX_DEPTH: usize = 8;

    let mut chain = String::new();
    let mut source = std::error::Error::source(error);
    for _ in 0..MAX_DEPTH {
        let Some(current) = source else {
            break;
        };
        chain.push_str(&format!("; caused by: {current}"));
        source = current.source();
    }
    if source.is_some() {
        chain.push_str("; caused by: ...");
    }
    chain
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum RootFailureKind {
    BackendLost,
    TransportDeadline,
    TransportCapacity,
    TransportRefused,
    ResultProtocol,
}
/// One Root read that produced no reply, classified where it was observed.
#[derive(Debug)]
pub struct RootReadFailure {
    pub kind: RootFailureKind,
    /// Whether asking for the same segment again may still succeed.
    pub retryable: bool,
    pub detail: &'static str,
}
impl RootReadFailure {
    const fn fatal(kind: RootFailureKind, detail: &'static str) -> Self {
        Self {
            kind,
            retryable: false,
            detail,
        }
    }
    const fn transient(kind: RootFailureKind, detail: &'static str) -> Self {
        Self {
            kind,
            retryable: true,
            detail,
        }
    }
}

#[cfg(novarocks_dev_controls)]
pub fn root_status_for_test(error: tonic::Status, root: TaskIdentity) -> RootReadFailure {
    classify_fetch_root_result_rpc_status(error, root)
}
fn classify_fetch_root_result_rpc_status(
    error: tonic::Status,
    root: TaskIdentity,
) -> RootReadFailure {
    // Private transport diagnostics are not a credential-redaction contract.
    tracing::warn!(task = %root, error = %error, chain = %transport_error_chain(&error), "Root result RPC failed");
    // The responder is authenticated, so its own answer precedes any guess
    // from the status code. Either way the original execution is gone.
    if let Some(responder) = refusing_process(&error) {
        return RootReadFailure::fatal(
            RootFailureKind::BackendLost,
            if responder == root.worker_process_id() {
                "the original node execution is no longer on its backend"
            } else {
                "the original backend process was replaced"
            },
        );
    }
    let mut source = std::error::Error::source(&error);
    for _ in 0..16 {
        let Some(current) = source else {
            break;
        };
        if current.is::<super::root_result_codec::RootWireProtocolError>() {
            return RootReadFailure::fatal(
                RootFailureKind::ResultProtocol,
                "root response violates its wire contract",
            );
        }
        source = current.source();
    }
    if super::transport::is_observed_connection_loss(&error) {
        return RootReadFailure::transient(
            RootFailureKind::BackendLost,
            "the original backend connection was lost",
        );
    }
    let detail = "the root result transport did not complete the read";
    match error.code() {
        tonic::Code::DeadlineExceeded => {
            RootReadFailure::transient(RootFailureKind::TransportDeadline, detail)
        }
        // The same codes a status subscription recovers from.
        tonic::Code::Unavailable | tonic::Code::Cancelled | tonic::Code::Unknown => {
            RootReadFailure::transient(RootFailureKind::TransportRefused, detail)
        }
        // Mostly a size limit, which another read meets again. A busy Worker
        // answers with a deferral instead.
        tonic::Code::ResourceExhausted => {
            RootReadFailure::fatal(RootFailureKind::TransportCapacity, detail)
        }
        // Application-owned admission/refusal travels in the closed response
        // sum. These codes therefore report a broken request, framing, codec
        // or service contract, whether authored locally or by this endpoint.
        // Tonic can reject framing before the custom decoder supplies a source.
        tonic::Code::InvalidArgument
        | tonic::Code::FailedPrecondition
        | tonic::Code::Internal
        | tonic::Code::OutOfRange
        | tonic::Code::DataLoss
        | tonic::Code::Unimplemented
        | tonic::Code::NotFound => RootReadFailure::fatal(RootFailureKind::ResultProtocol, detail),
        // Authentication and authorization do not heal by asking again.
        _ => RootReadFailure::fatal(RootFailureKind::TransportRefused, detail),
    }
}

fn root_channel_failure(error: &super::transport::ChannelAcquisitionError) -> RootReadFailure {
    if error.observed_connection_loss() {
        return RootReadFailure::transient(
            RootFailureKind::BackendLost,
            "the original backend connection was lost",
        );
    }
    match error {
        super::transport::ChannelAcquisitionError::Fatal(_) => RootReadFailure::fatal(
            RootFailureKind::ResultProtocol,
            "root read channel binding violates its contract",
        ),
        super::transport::ChannelAcquisitionError::LocalInternal(_)
        | super::transport::ChannelAcquisitionError::RetryableNetwork(_) => {
            RootReadFailure::transient(
                RootFailureKind::TransportRefused,
                "root read channel acquisition was refused",
            )
        }
    }
}

fn root_unready_failure(error: &(dyn std::error::Error + 'static)) -> RootReadFailure {
    if super::transport::is_observed_connection_loss(error) {
        RootReadFailure::transient(
            RootFailureKind::BackendLost,
            "the original backend connection was lost",
        )
    } else {
        RootReadFailure::transient(
            RootFailureKind::TransportRefused,
            "root read channel was not ready",
        )
    }
}

impl Client {
    pub async fn fetch_root_result(
        &self,
        request: &novarocks_execution_types::root_result::RootResultRead,
        address: &str,
        expires_at: Instant,
    ) -> Result<novarocks_execution_types::root_result::RootReadResponse, RootReadFailure> {
        let root = request.root_task();
        if !self.matches_backend(root.worker_process_id()) {
            return Err(RootReadFailure::fatal(
                RootFailureKind::ResultProtocol,
                "root read addresses another process",
            ));
        }
        let wire = novarocks_rpc_codec::root_result::transport::encode_read(request);
        if Instant::now() >= expires_at {
            return Err(RootReadFailure::transient(
                RootFailureKind::TransportDeadline,
                "root read expired before channel selection",
            ));
        }
        let (mut grpc, acquired) = tokio::time::timeout_at(
            expires_at,
            self.root_result_grpc_with_channel_identity(),
        )
        .await
        .map_err(|_| {
            RootReadFailure::transient(
                RootFailureKind::TransportDeadline,
                "root read channel acquisition exceeded its transport window",
            )
        })?
        .map_err(|error| {
            tracing::warn!(task = %root, address = %address, error = %error, "Root read channel acquisition failed");
            root_channel_failure(&error)
        })?;
        // A silently dropped connection only ever times out. Keeping it would
        // send later reads into the same hole, so the next use of this
        // position dials again. Other reads on this connection are unaffected.
        let expired = |detail| {
            self.invalidate_channel_if_current(RpcMethod::FetchRootResult, &acquired);
            RootReadFailure::transient(RootFailureKind::TransportDeadline, detail)
        };
        // Cancelling a read only releases its HTTP/2 stream. Other roots
        // can still hold this multiplexed connection and its peer charge.
        let response = tokio::time::timeout_at(expires_at, async {
            grpc.ready().await.map_err(|error| {
                tracing::warn!(task = %root, error = %error, "Root read channel was not ready");
                let failure = root_unready_failure(error.as_ref());
                if matches!(failure.kind, RootFailureKind::BackendLost) {
                    self.invalidate_channel_if_current(RpcMethod::FetchRootResult, &acquired);
                }
                failure
            })?;
            // timeout_at polls a ready future first, even after a scheduler
            // pause. Do not submit a late read after the original window.
            if Instant::now() >= expires_at {
                return Err(expired("root read expired before submission"));
            }
            let mut wire = tonic::Request::new(wire);
            wire.extensions_mut().insert(tonic::GrpcMethod::new(
                "novarocks.WorkerService",
                "FetchRootResult",
            ));
            let path = tonic::codegen::http::uri::PathAndQuery::from_static(
                RpcMethod::FetchRootResult.contract().path,
            );
            grpc.unary(wire, path, super::root_result_codec::RootResultCodec)
                .await
                .map(tonic::Response::into_inner)
                .map_err(|status| {
                    let replaced = refusing_process(&status)
                        .is_some_and(|actual| actual != root.worker_process_id());
                    if replaced || super::transport::is_observed_connection_loss(&status) {
                        self.invalidate_channel_if_current(RpcMethod::FetchRootResult, &acquired);
                    }
                    classify_fetch_root_result_rpc_status(status, root)
                })
        })
        .await
        .map_err(|_| expired("root read exceeded its transport window"))??;
        let response = novarocks_rpc_codec::root_result::transport::decode_response(
            response,
            request,
            request.consumed(),
            FieldPath::root("fetch_root_result"),
        )
        .map_err(|error| {
            tracing::warn!(task = %root, error = %error, "Invalid root response");
            RootReadFailure::fatal(
                RootFailureKind::ResultProtocol,
                "root response violates its contract",
            )
        })?;

        Ok(response)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod feedback_wire_tests {
    use super::*;
    use novarocks_execution_types::{AttemptId, QueryExecutionId};
    fn execution_id() -> QueryExecutionId {
        QueryExecutionId::new(
            QueryId::new(11, 12),
            AttemptId::new(3).expect("valid attempt"),
        )
        .expect("valid execution id")
    }

    fn task_envelope(
        execution_id: QueryExecutionId,
        channel_id: u32,
        digest: [u8; 32],
        payload: Vec<u8>,
    ) -> novarocks_proto::filter::RuntimeFilterEnvelope {
        use novarocks_proto::filter;

        filter::RuntimeFilterEnvelope {
            kind: filter::RuntimeFilterEnvelopeKind::DegradedLogical as i32,
            query_id: Some(novarocks_proto::common::UniqueId {
                hi: execution_id.query_id().high(),
                lo: execution_id.query_id().low(),
            }),
            channel_id,
            deployment_epoch: execution_id.attempt_id().get(),
            route_identity: None,
            schema_digest: digest.to_vec(),
            payload,
            producer_open: None,
        }
    }

    #[test]
    fn a_task_envelope_this_carrier_cannot_mean_is_refused_rather_than_read_as_empty() {
        use novarocks_proto::filter;

        // Every field is required. An artifact envelope, a canonical domain
        // with no payload, or a digest of the wrong width is a disagreement
        // about the carrier, not a channel that reported nothing.
        let execution_id = execution_id();
        let mut artifact = task_envelope(execution_id, 7, [9; 32], vec![1]);
        artifact.kind = filter::RuntimeFilterEnvelopeKind::Artifact as i32;
        assert!(parse_feedback(&artifact).is_err());

        let empty_domain = task_envelope(execution_id, 7, [9; 32], Vec::new());
        let error = parse_feedback(&empty_domain)
            .expect_err("a canonical domain with no payload says nothing");
        assert!(error.contains("carries no payload"), "{error}");

        let mut short_digest = task_envelope(execution_id, 7, [9; 32], vec![1]);
        short_digest.schema_digest = vec![9; 16];
        assert!(parse_feedback(&short_digest).is_err());

        let mut no_query = task_envelope(execution_id, 7, [9; 32], vec![1]);
        no_query.query_id = None;
        assert!(parse_feedback(&no_query).is_err());
    }

    #[test]
    fn feedback_preserves_the_original_identity_and_terminal_outcome() {
        let id = execution_id();
        let mut envelope = task_envelope(id, 7, [9; 32], vec![1]);
        let parsed = parse_feedback(&envelope).unwrap();
        assert_eq!(parsed.query_id(), id.query_id());
        assert_eq!(parsed.channel_id(), 7);
        assert_eq!(parsed.deployment_epoch(), id.attempt_id().get());
        assert_eq!(parsed.contract_digest(), &[9; 32]);
        assert_eq!(
            parsed.outcome(),
            &TaskFeedbackOutcome::CanonicalDomain(vec![1])
        );
        envelope.kind = novarocks_proto::filter::RuntimeFilterEnvelopeKind::Unavailable as i32;
        envelope.payload.clear();
        assert_eq!(
            parse_feedback(&envelope).unwrap().outcome(),
            &TaskFeedbackOutcome::Unavailable
        );
    }
}
