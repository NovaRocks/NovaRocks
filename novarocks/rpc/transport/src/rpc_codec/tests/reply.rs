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

use super::super::is_operation_reply_preflight_failure;
use crate::generated::worker_service_client::WorkerServiceClient;
use novarocks_proto::novarocks as wire;
use prost::Message;

// Exercise the original caller's real Tonic Codec path. The in-memory
// transport returns one gRPC frame, without replacing the decoder or peer task.
async fn decode_through_original_codec(
    response: wire::ApplyTaskOperationsResponse,
    original_count: Option<usize>,
) -> Result<wire::ApplyTaskOperationsResponse, tonic::Status> {
    let payload = response.encode_to_vec();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&u32::try_from(payload.len()).unwrap().to_be_bytes());
    frame.extend_from_slice(&payload);
    let frame = bytes::Bytes::from(frame);
    let service = tower::service_fn(move |_request: hyper::Request<tonic::body::BoxBody>| {
        let frame = frame.clone();
        async move {
            Ok::<_, std::convert::Infallible>(
                hyper::Response::builder()
                    .header("content-type", "application/grpc")
                    .header("grpc-status", "0")
                    .body(axum::body::Body::from(frame))
                    .unwrap(),
            )
        }
    });
    let Some(original_count) = original_count else {
        return WorkerServiceClient::new(service)
            .apply_task_operations(wire::ApplyTaskOperationsRequest::default())
            .await
            .map(tonic::Response::into_inner);
    };
    let request = wire::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 0,
        operations: vec![wire::TaskOperation::default(); original_count],
    };
    let maximum = novarocks_rpc_codec::TransportMessageLimits::DEFAULT.ordinary_response_max_bytes;
    let reply = novarocks_rpc_codec::resource_preflight::OperationReplyDecodePlan::for_response(
        original_count,
        maximum,
    )
    .unwrap();
    let encoding =
        super::super::UnaryEncodingPlan::for_original_operation(request.encoded_len()).unwrap();
    let mut client = tonic::client::Grpc::new(service).max_decoding_message_size(maximum);
    client
        .ready()
        .await
        .expect("the in-memory transport is ready");
    client
        .unary(
            tonic::Request::new(request),
            tonic::codegen::http::uri::PathAndQuery::from_static(
                "/novarocks.WorkerService/ApplyTaskOperations",
            ),
            super::super::RpcProstCodec::with_original_operation_plans(reply, encoding),
        )
        .await
        .map(tonic::Response::into_inner)
}

#[tokio::test]
async fn original_request_bounds_apply_reply_before_prost_expands_receipts() {
    let maximum = 41;
    let allowed = wire::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: vec![wire::TaskOperationReceipt::default(); maximum],
    };
    assert_eq!(
        decode_through_original_codec(allowed, Some(maximum))
            .await
            .unwrap()
            .receipts
            .len(),
        maximum
    );
    let error = decode_through_original_codec(
        wire::ApplyTaskOperationsResponse {
            header_receipt: None,
            receipts: vec![wire::TaskOperationReceipt::default(); maximum + 1],
        },
        Some(maximum),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    assert!(is_operation_reply_preflight_failure(&error));
    assert!(!is_operation_reply_preflight_failure(
        &tonic::Status::data_loss("remote error")
    ));
}

#[tokio::test]
async fn original_request_bounds_nested_ack_and_final_node_execution_telemetry() {
    use wire::{task_operation_receipt::Result, task_operation_verdict::Ack};
    let create_ack = Ack::CreateTask(wire::CreateTaskAck {
        current_status: Some(wire::TaskStatus {
            split_progress: vec![wire::SplitProgress::default(); 4097],
            ..Default::default()
        }),
        ..Default::default()
    });
    let reply=wire::GetFinalNodeExecutionInfoResponse {
        node_execution:None,
        result:Some(wire::get_final_node_execution_info_response::Result::RuntimeFilter(wire::QueryTerminalProfileContributionTelemetry{
            telemetry:Some(wire::query_terminal_profile_contribution_telemetry::Telemetry::Available(wire::QueryTerminalProfileContributionV1{
                version:1,
                channels:vec![wire::QueryTerminalRuntimeFilterChannelV1::default();novarocks_rpc_codec::lifecycle::terminal::QUERY_TERMINAL_PROFILE_SECTION_MAX_ENTRIES+1],
                ..Default::default()
            })),
        })),
    };
    let error = super::super::check_resource_shape::<wire::GetFinalNodeExecutionInfoResponse>(
        &reply.encode_to_vec(),
        super::super::RpcProstCodec::for_final_node_reply(reply.encoded_len()).reply_plan,
    )
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DataLoss);
    {
        let ack = create_ack;
        let error = decode_through_original_codec(
            wire::ApplyTaskOperationsResponse {
                header_receipt: None,
                receipts: vec![wire::TaskOperationReceipt {
                    result: Some(Result::Verdict(wire::TaskOperationVerdict {
                        ack: Some(ack),
                        ..Default::default()
                    })),
                    ..Default::default()
                }],
            },
            Some(1),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::DataLoss);
        assert!(is_operation_reply_preflight_failure(&error));
    }
}

#[tokio::test]
async fn a_default_generated_client_cannot_invent_the_original_reply_plan() {
    let error = decode_through_original_codec(wire::ApplyTaskOperationsResponse::default(), None)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert!(error.message().contains("original request layout plan"));
    assert!(!is_operation_reply_preflight_failure(&error));
}

#[test]
fn final_node_decoder_keeps_the_callers_limit_and_checks_it_before_prost() {
    use super::super::{ReplyPlan, RpcProstCodec, check_resource_shape};
    use tonic::codec::Codec;
    let bytes = wire::GetFinalNodeExecutionInfoResponse {
        node_execution: Some(wire::NodeExecutionRef {
            query_execution_id: Some(wire::QueryExecutionId {
                query_id: Some(novarocks_proto::common::UniqueId { hi: 1, lo: 2 }),
                attempt_id: 1,
            }),
            coordinator_process_id: Some(
                novarocks_rpc_codec::identity::encode_coordinator_process_id(
                    novarocks_cluster_types::testkit::coordinator_process_id(),
                ),
            ),
            worker_process_id: Some(wire::WorkerProcessId {
                value: novarocks_cluster_types::testkit::worker_process_id()
                    .to_bytes()
                    .to_vec(),
            }),
        }),
        result: Some(
            wire::get_final_node_execution_info_response::Result::Unavailable(
                wire::TaskOperationOutcome::NotReady as i32,
            ),
        ),
    }
    .encode_to_vec();
    let above_default =
        novarocks_rpc_codec::TransportMessageLimits::DEFAULT.ordinary_response_max_bytes + 1;
    for limit in [bytes.len() - 1, bytes.len(), above_default] {
        let decoder = RpcProstCodec::for_final_node_reply(limit).decoder();
        assert!(
            matches!(decoder.reply_plan, Some(ReplyPlan::FinalNode {max_bytes}) if max_bytes == limit)
        );
        let checked = check_resource_shape::<wire::GetFinalNodeExecutionInfoResponse>(
            &bytes,
            decoder.reply_plan,
        );
        if limit < bytes.len() {
            assert!(is_operation_reply_preflight_failure(&checked.unwrap_err()));
        } else {
            checked.unwrap();
        }
    }
    assert_eq!(
        check_resource_shape::<wire::GetFinalNodeExecutionInfoResponse>(&bytes, None)
            .unwrap_err()
            .code(),
        tonic::Code::Internal
    );
}

#[tokio::test]
async fn dynamic_filter_response_must_fit_both_roles_as_one_message() {
    use novarocks_rpc_codec::TransportMessageLimits;
    use wire::{
        FetchTaskDynamicFiltersRequest as Request, FetchTaskDynamicFiltersResponse as Reply,
    };

    struct Fetch(Reply);
    impl tonic::server::UnaryService<Request> for Fetch {
        type Response = Reply;
        type Future = std::future::Ready<Result<tonic::Response<Reply>, tonic::Status>>;
        fn call(&mut self, _: tonic::Request<Request>) -> Self::Future {
            std::future::ready(Ok(tonic::Response::new(self.0.clone())))
        }
    }

    let limits = |max| {
        TransportMessageLimits {
            control_response_max_bytes: max,
            ordinary_response_max_bytes: max,
            ..TransportMessageLimits::DEFAULT
        }
        .validate()
        .unwrap()
        .response_max_bytes(false)
    };

    let mut response = Reply {
        identity: Some(wire::TaskIdentity {
            stage_id: 1,
            task_id: 1,
            ..Default::default()
        }),
        version: 2,
        domains: (1..=2)
            .map(|channel_id| wire::TaskDynamicFilterDomain {
                version: u64::from(channel_id),
                envelope: Some(novarocks_proto::filter::RuntimeFilterEnvelope {
                    channel_id,
                    payload: vec![3; 1050],
                    ..Default::default()
                }),
            })
            .collect(),
    };
    let default = TransportMessageLimits::DEFAULT.ordinary_response_max_bytes;
    let len = response.encode_to_vec().len();
    assert!(len > 2048);
    for domain in &response.domains {
        assert!(
            Reply {
                domains: vec![domain.clone()],
                ..response.clone()
            }
            .encoded_len()
                < 2048
        );
    }
    for (be, fe) in [
        (default, default),
        (len, default),
        (default, len),
        (len - 1, default),
        (default, len - 1),
        (2048, default),
        (default, 2048),
    ] {
        response.domains.reverse();
        let expected = response.clone();
        let service = tower::service_fn(move |request| {
            let fetch = Fetch(expected.clone());
            async move {
                let codec = super::super::RpcProstCodec::<Reply, Request>::default();
                let reply = tonic::server::Grpc::new(codec)
                    .max_encoding_message_size(limits(be))
                    .unary(fetch, request)
                    .await;
                Ok::<_, std::convert::Infallible>(reply)
            }
        });
        let result = WorkerServiceClient::new(service)
            .max_decoding_message_size(limits(fe))
            .fetch_task_dynamic_filters(Request::default())
            .await;
        if len <= be.min(fe) {
            assert_eq!(result.unwrap().into_inner(), response);
        } else {
            assert_eq!(result.unwrap_err().code(), tonic::Code::OutOfRange);
        }
    }
}
