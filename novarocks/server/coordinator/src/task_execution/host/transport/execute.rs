// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Actual Backend unary execution, copied from the original author. Cold dial
//! and local call custody stay on the same authenticated role client stack.
//! P05 classifies wire evidence; this module makes no retry/terminal decision.

use super::settlement::AcceptedReceipts;
use crate::rpc::{
    task_transport::{
        RpcCallSource,
        wire::{self, EncodedMethodRequest},
    },
    transport::{ChannelAcquisitionError, Client},
};
use crate::task_execution::{
    host::failure_lifecycle::LifecycleStarts, operation::OperationDispatchResult,
};
use novarocks_coordination_types::MonotonicClock;
use novarocks_rpc_codec::rpc::RpcMethod;

pub(super) fn classify_channel_error(error: &ChannelAcquisitionError) -> OperationDispatchResult {
    wire::classify_channel_failure(match error {
        ChannelAcquisitionError::Fatal(_) => wire::ChannelFailureClass::Fatal,
        ChannelAcquisitionError::RetryableNetwork(_) => wire::ChannelFailureClass::RetryableNetwork,
    })
}
fn classify_apply_status(status: &tonic::Status) -> OperationDispatchResult {
    wire::classify_apply_status(status)
}
pub(super) async fn ready_source(
    client: &Client,
    method: RpcMethod,
    expires_at: tokio::time::Instant,
    source: RpcCallSource,
) -> Result<RpcCallSource, ChannelAcquisitionError> {
    let (reserved, acquired) = match source {
        RpcCallSource::Warm { acquired, call } => (call, acquired),
        RpcCallSource::Cold(handoff) => {
            let acquired = match handoff {
                crate::rpc::transport::RpcDialHandoff::Ready(acquired) => acquired,
                crate::rpc::transport::RpcDialHandoff::Reserved(dial) => {
                    let mut acquired = None;
                    tokio::time::timeout_at(expires_at, dial.connect_in(&mut acquired))
                        .await
                        .map_err(|_| {
                            ChannelAcquisitionError::retryable_network("Apply dial timed out")
                        })??;
                    acquired
                        .ok_or_else(|| ChannelAcquisitionError::fatal("missing selected channel"))?
                }
            };
            let call = client
                .reserve_acquired(&acquired, method, expires_at)
                .await?;
            (call, acquired)
        }
    };
    Ok(RpcCallSource::Warm {
        call: reserved,
        acquired,
    })
}

pub(crate) async fn send_operations_in(
    client: &Client,
    request: EncodedMethodRequest,
    expires_at: tokio::time::Instant,
    receipts: &mut AcceptedReceipts,
    clock: &dyn MonotonicClock,
    lifecycle: Option<&LifecycleStarts>,
    selected: &mut Option<RpcCallSource>,
    action_tail: &mut Option<novarocks_resource_api::ExistingOwnerRetentionPin>,
    reply_plan: Option<novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan>,
) -> Result<(), OperationDispatchResult> {
    let method = match &request {
        EncodedMethodRequest::Ordinary(_) => RpcMethod::ApplyTaskOperations,
        EncodedMethodRequest::Control(_) => RpcMethod::ApplyTaskControlOperations,
    };
    let source = selected
        .take()
        .ok_or(OperationDispatchResult::NonWorkerRejected)?;
    let RpcCallSource::Warm {
        call: reserved,
        acquired,
    } = source
    else {
        unreachable!("only ready instances pass the handoff")
    };
    let call = async {
        let mut grpc = client.grpc_for_submission(reserved, &acquired, method, expires_at, || {
            if let Some(starts) = lifecycle {
                receipts.record_lifecycle_starts(starts);
            }
            receipts.report_submission(clock);
        });
        match request {
            EncodedMethodRequest::Ordinary(request) => {
                let encoding =
                    novarocks_native_adapter::rpc_codec::UnaryEncodingPlan::for_original_operation(
                        prost::Message::encoded_len(&request),
                    )
                    .expect("the admitted method still fits the original invoice");
                let mut wire = tonic::Request::new(request);
                wire.extensions_mut().insert(
                    novarocks_native_adapter::rpc_lane::RpcRequestCustody::from_retained_action(
                        action_tail
                            .take()
                            .expect("ordinary Apply keeps its action tail"),
                    ),
                );
                let codec = novarocks_native_adapter::rpc_codec::RpcProstCodec::with_original_operation_plans(reply_plan.expect("ordinary reply claim"), encoding);
                grpc.unary(
                    wire,
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/novarocks.NovaRocksGrpc/ApplyTaskOperations",
                    ),
                    codec,
                )
                .await
            }
            EncodedMethodRequest::Control(request) => {
                let codec = novarocks_native_adapter::rpc_codec::RpcProstCodec::for_control_reply(
                    request.operations.len(),
                    client.method_message_limits(method).1,
                );
                grpc.unary(
                    tonic::Request::new(request),
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/novarocks.NovaRocksGrpc/ApplyTaskControlOperations",
                    ),
                    codec,
                )
                .await
            }
        }
    };
    let outcome = match tokio::time::timeout_at(expires_at, call).await {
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
        Ok(response) => {
            receipts.response(response, || {
                // A stale target can already have occupied a lane on the
                // replacement listener. Retire this cache generation while
                // the exact Worker verdict continues to its original owner.
                client.invalidate_channel_if_current(method, &acquired);
            });
            Ok(())
        }
        Err(dispatch) => {
            if dispatch == OperationDispatchResult::TransportUnknown {
                // An old response cannot evict an already-replaced channel.
                client.invalidate_channel_if_current(method, &acquired);
            }
            Err(dispatch)
        }
    }
}
