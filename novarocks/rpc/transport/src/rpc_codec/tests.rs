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

//! Check preflight against the actual decoder and original caller metadata.

use super::*;

#[tokio::test]
async fn original_unary_plan_encodes_a_real_frame_and_keeps_its_backing_after_body_exit() {
    use hyper::body::Body;
    use tonic::codec::EncodeBody;
    let request = proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 0,
        operations: vec![proto::TaskOperation {
            envelope: Some(proto::TaskOperationEnvelope {
                operation_id: Some(proto::TaskOperationId {
                    value: vec![0x71; 16],
                }),
                max_wait_millis: 1000,
            }),
            operation: Some(proto::task_operation::Operation::CreateTask(
                proto::CreateTaskRequest {
                    frozen_fragment: bytes::Bytes::from(vec![0x31; 9000]),
                    creation_metadata: bytes::Bytes::from(vec![0x42; 128]),
                },
            )),
        }],
    };
    let expected = request.encode_to_vec();
    let plan = UnaryEncodingPlan::for_original_operation(expected.len()).unwrap();
    assert_eq!(plan.retained_bytes(), expected.len() + 5);
    let reply = resource_preflight::OperationReplyDecodePlan::for_response(
        1,
        novarocks_rpc_codec::TransportBudget::DEFAULT
            .message_limits()
            .ordinary_response_max_bytes,
    )
    .unwrap();
    let mut codec = RpcProstCodec::<
        proto::ApplyTaskOperationsRequest,
        proto::ApplyTaskOperationsResponse,
    >::with_original_operation_plans(reply, plan);
    let encoder = codec.encoder();
    let source = tokio_stream::iter([Ok::<_, Status>(request)]);
    let mut body = Box::pin(EncodeBody::new_client(
        encoder,
        source,
        None,
        Some(expected.len()),
    ));
    let frame = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx))
        .await
        .unwrap()
        .unwrap()
        .into_data()
        .unwrap();
    assert_eq!(frame.len(), plan.retained_bytes());
    assert_eq!(&frame[5..], expected.as_slice());
    let retained = frame.clone();
    let pointer = retained.as_ptr();
    drop(body);
    drop(frame);
    assert_eq!(retained.as_ptr(), pointer);
    assert_eq!(&retained[5..], expected.as_slice());
    assert_eq!(
        proto::ApplyTaskOperationsRequest::decode(retained.slice(5..))
            .unwrap()
            .operations
            .len(),
        1
    );
    drop(retained);
}

#[tokio::test]
async fn original_unary_plan_rejects_a_different_message_before_any_encoding_growth() {
    use hyper::body::Body;
    use tonic::codec::EncodeBody;
    let plan = UnaryEncodingPlan::for_original_operation(1).unwrap();
    let reply = resource_preflight::OperationReplyDecodePlan::for_response(
        1,
        novarocks_rpc_codec::TransportBudget::DEFAULT
            .message_limits()
            .ordinary_response_max_bytes,
    )
    .unwrap();
    let mut codec = RpcProstCodec::<
        proto::ApplyTaskOperationsRequest,
        proto::ApplyTaskOperationsResponse,
    >::with_original_operation_plans(reply, plan);
    let request = proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 0,
        operations: vec![proto::TaskOperation::default(); 32],
    };
    let mut body = Box::pin(EncodeBody::new_client(
        codec.encoder(),
        tokio_stream::iter([Ok::<_, Status>(request)]),
        None,
        None,
    ));
    let error = std::future::poll_fn(|cx| body.as_mut().poll_frame(cx))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    // The original unary caller drops a failed body; it does not repoll
    // a failed encoder or publish any partial gRPC frame.
    drop(body);
}

#[test]
fn decoder_dispatches_resource_checks_by_message_type() {
    let raw = proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 0,
        operations: vec![proto::TaskOperation::default(); 33],
    }
    .encode_to_vec();
    // Empty messages lack even the mandatory UUID bytes. A numerically
    // identical batch with real envelopes is valid on the same path.
    let status = check_resource_shape::<proto::ApplyTaskOperationsRequest>(&raw, None).unwrap_err();
    assert_eq!(
        crate::ingress::IngressRejection::from_status(&status),
        Some(crate::ingress::IngressRejection::RequestPreflight),
    );
    assert!(!is_operation_reply_preflight_failure(&status));
    let envelope = proto::TaskOperationEnvelope {
        operation_id: Some(proto::TaskOperationId { value: vec![1; 16] }),
        max_wait_millis: 1000,
    };
    let valid = proto::ApplyTaskOperationsRequest {
        creation_header: None,
        response_max_bytes: 1 << 20,
        operations: vec![
            proto::TaskOperation {
                envelope: Some(envelope.clone()),
                ..Default::default()
            };
            33
        ],
    }
    .encode_to_vec();
    assert!(check_resource_shape::<proto::ApplyTaskOperationsRequest>(&valid, None).is_ok());
    assert!(check_resource_shape::<proto::HeartbeatRequest>(&raw, None).is_ok());

    let control = proto::ApplyTaskControlOperationsRequest {
        response_max_bytes: 0,
        operations: vec![proto::TaskControlOperation::default(); 33],
    }
    .encode_to_vec();
    assert!(
        check_resource_shape::<proto::ApplyTaskControlOperationsRequest>(&control, None).is_err()
    );
    let valid = proto::ApplyTaskControlOperationsRequest {
        response_max_bytes: 1 << 20,
        operations: vec![
            proto::TaskControlOperation {
                envelope: Some(envelope),
                ..Default::default()
            };
            33
        ],
    }
    .encode_to_vec();
    assert!(check_resource_shape::<proto::ApplyTaskControlOperationsRequest>(&valid, None).is_ok());
    // The resource scanner leaves malformed wire syntax to the real decoder.
    let malformed = [10u8, 255];
    assert!(
        check_resource_shape::<proto::ApplyTaskControlOperationsRequest>(&malformed, None).is_ok()
    );
    assert!(proto::ApplyTaskControlOperationsRequest::decode(malformed.as_slice()).is_err());
}

mod reply;
