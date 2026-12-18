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

use novarocks_execution_types::OperationResult;
use novarocks_execution_types::{FrozenBytes, OperationEnvelope, OperationKind, OperationOutcome};
use novarocks_proto::novarocks;
use novarocks_proto::novarocks as wire;
use novarocks_rpc_codec::{
    FieldPath,
    operation::{wire_size::*, *},
};
use novarocks_rpc_codec::{domain::MAX_DOMAIN_UPDATES, resource_preflight::check_operation_reply};
use prost::Message;
#[test]
fn bare_reply_capacity_refusals_match_prost_in_the_batch() {
    let refused = [
        encode_reply_capacity_refusal(novarocks_execution_types::testkit::task_operation_id()),
        encode_reply_capacity_refusal(novarocks_execution_types::testkit::task_operation_id()),
    ];
    let reply = novarocks::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: refused.to_vec(),
    };
    let bytes = reply.encode_to_vec();
    assert_eq!(
        bytes.len(),
        refused.len() * minimum_reply_capacity_refusal().unwrap()
    );
    let mut decoded = novarocks::ApplyTaskOperationsResponse::decode(bytes.as_slice()).unwrap();
    for (receipt, original) in decoded.receipts.iter().zip(&refused) {
        let receipt = decode_receipt_header(receipt, FieldPath::root("receipt")).unwrap();
        let original = decode_receipt_header(original, FieldPath::root("receipt")).unwrap();
        assert_eq!(receipt.operation_id(), original.operation_id());
        assert!(matches!(
            receipt.result(),
            OperationResult::Verdict {
                outcome: OperationOutcome::ReplyCapacityExceeded,
                detail: None,
                acknowledgement: None,
            }
        ));
    }

    let Some(novarocks::task_operation_receipt::Result::Verdict(verdict)) =
        &mut decoded.receipts[0].result
    else {
        panic!("expected a capacity refusal verdict");
    };
    verdict.safe_detail = "extra bytes".to_owned();
    assert!(decode_receipt_header(&decoded.receipts[0], FieldPath::root("receipt")).is_err());
}
#[test]
fn short_read_profile_bound_matches_prost_for_all_retained_sections() {
    use novarocks_proto::novarocks as wire;
    use wire::query_terminal_profile_contribution_telemetry::Telemetry;

    let max = u64::MAX;
    let small = u32::MAX;
    let identity = || {
        Some(novarocks_proto::common::UniqueId {
            hi: i64::MIN,
            lo: i64::MIN,
        })
    };
    let telemetry = wire::QueryTerminalProfileContributionTelemetry {
        telemetry: Some(Telemetry::Available(
            wire::QueryTerminalProfileContributionV1 {
                version: 1,
                channels: vec![wire::QueryTerminalRuntimeFilterChannelV1 {
                    channel_binding_id: small,
                    channel_id: small,
                    install_state: 1,
                    terminal_state: 2,
                    latest_published_logical_version: Some(max),
                    published_count: max,
                    completed_count: max,
                    unavailable_count: max,
                    cancelled_count: max,
                }],
                producer_streams: vec![wire::QueryTerminalRuntimeFilterProducerStreamV1 {
                    channel_binding_id: small,
                    channel_id: small,
                    producer_task_key: identity(),
                    partition_id: small,
                    latest_accepted_sequence: Some(max),
                    accepted_count: max,
                    duplicate_count: max,
                    stale_count: max,
                    conflict_count: max,
                    resource_limit_count: max,
                }],
                transport_routes: vec![wire::QueryTerminalRuntimeFilterTransportRouteV1 {
                    channel_binding_id: small,
                    channel_id: small,
                    route_edge_id: max,
                    sent_count: max,
                    sent_bytes: max,
                    retried_count: max,
                    retried_bytes: max,
                    acked_count: max,
                    acked_bytes: max,
                    fail_open_count: max,
                    fail_open_bytes: max,
                }],
                consumers: vec![wire::QueryTerminalRuntimeFilterConsumerV1 {
                    channel_binding_id: small,
                    channel_id: small,
                    consumer_binding_id: small,
                    task_key: identity(),
                    latest_delivered_logical_version: Some(max),
                    latest_applied_logical_version: Some(max),
                    subscription_terminal: 2,
                    row_evaluations: max,
                    input_rows: max,
                    output_rows: max,
                }],
            },
        )),
    };
    let size = terminal_runtime_filter_reply_bound(1, 1, 1, 1, 32, 32).unwrap();
    assert_eq!(telemetry.encode_to_vec().len(), size);

    let unavailable = wire::QueryTerminalProfileContributionTelemetry {
        telemetry: Some(Telemetry::Unavailable(wire::TerminalTelemetryUnavailable {
            stage: "s".repeat(128),
            code: "c".repeat(128),
        })),
    };
    assert_eq!(
        unavailable.encode_to_vec().len(),
        terminal_runtime_filter_reply_bound(0, 0, 0, 0, 128, 128).unwrap()
    );
}
#[test]
fn borrowed_create_uses_the_original_codec_at_length_prefix_boundaries() {
    let envelope = OperationEnvelope::with_default_wait(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationKind::CreateTask,
    );
    for (fragment, metadata) in [(0, 0), (1, 1), (127, 128), (16384, 3), (70000, 200000)] {
        let fragment = FrozenBytes::freeze(bytes::Bytes::from(vec![7; fragment]));
        let metadata = FrozenBytes::freeze(bytes::Bytes::from(vec![9; metadata]));
        let actual = encode_create_task(envelope, &fragment, &metadata);
        assert_eq!(
            create(envelope, fragment.len(), metadata.len()).unwrap(),
            actual.encoded_len()
        );
        assert_eq!(
            pending_create(envelope.max_wait(), fragment.len(), metadata.len()).unwrap(),
            batch_item(actual.encoded_len()).unwrap()
        );
    }
    assert_eq!(
        create(envelope, usize::MAX, 1),
        Err(WireSizeError::Overflow)
    );
}

#[test]
fn preflight_prices_the_header_once_and_keeps_the_last_response_limit() {
    use novarocks_rpc_codec::resource_preflight::check_operation_batch;
    let minimum = minimum_reply_capacity_refusal().unwrap();
    let mut raw = novarocks::ApplyTaskOperationsRequest {
        operations: vec![],
        response_max_bytes: (minimum - 1) as u64,
        creation_header: Some(Default::default()),
    }
    .encode_to_vec();
    assert!(check_operation_batch(&raw).is_err());
    raw.extend(
        novarocks::ApplyTaskOperationsRequest {
            operations: vec![],
            response_max_bytes: minimum as u64,
            creation_header: Some(Default::default()),
        }
        .encode_to_vec(),
    );
    check_operation_batch(&raw).unwrap();
    assert!(check_operation_batch(&[10, 0].repeat(33)).is_err());
}

#[test]
fn grouping_target_does_not_reject_large_operations() {
    let budget = novarocks_rpc_codec::TransportBudget::DEFAULT;
    assert!(budget.batch_fits(false, 48 * 1024 * 1024 + 1));
    assert!(!budget.batch_fits(false, 0));
    for control in [false, true] {
        let max = budget.message_limits().request_max_bytes(control);
        assert!(budget.batch_fits(control, max));
        assert!(!budget.batch_fits(control, max + 1));
    }
}
#[test]
fn split_receipt_keeps_all_nodes_in_one_domain() {
    use novarocks_execution_types::task_execution::operation::TaskDomainReceipt;
    use novarocks_rpc_codec::FieldPath;

    let domain = wire::TaskDomainReceipt {
        receipt: Some(wire::task_domain_receipt::Receipt::SplitAssignment(
            wire::TaskSplitAssignmentReceipt {
                nodes: (0..1_025)
                    .map(|plan_node_id| wire::TaskSplitPlanNodeReceipt {
                        plan_node_id,
                        accepted_through_sequence: 1,
                        ..Default::default()
                    })
                    .collect(),
            },
        )),
        progression: wire::AcceptedDomainProgression::Apply as i32,
    };
    let reply = wire::ApplyTaskOperationsResponse {
        header_receipt: None,
        receipts: vec![wire::TaskOperationReceipt {
            result: Some(wire::task_operation_receipt::Result::Verdict(
                wire::TaskOperationVerdict {
                    ack: Some(wire::task_operation_verdict::Ack::UpdateTask(
                        wire::UpdateTaskAck {
                            accepted_domains: vec![domain.clone()],
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }],
    };
    check_operation_reply(
        &reply.encode_to_vec(),
        1,
        novarocks_rpc_codec::TransportBudget::DEFAULT
            .message_limits()
            .ordinary_response_max_bytes,
    )
    .unwrap();
    let bound = reply.encoded_len() - 1;
    assert!(check_operation_reply(&reply.encode_to_vec(), 1, bound).is_err());

    let decoded = novarocks_rpc_codec::operation::decode_task_domain_receipt(
        &domain,
        FieldPath::root("domain"),
    )
    .unwrap();
    assert!(
        matches!(decoded, TaskDomainReceipt::SplitAssignment { nodes, .. } if nodes.len() == 1_025)
    );
}

#[test]
fn repeated_singular_ack_messages_share_the_original_domain_bound() {
    // Two occurrences of the same oneof message are merged by prost.
    // Each is below the bound; the actual decoded union exceeds it.
    let ack = wire::UpdateTaskAck {
        accepted_domains: vec![wire::TaskDomainReceipt::default(); MAX_DOMAIN_UPDATES / 2 + 1],
        ..Default::default()
    }
    .encode_to_vec();
    fn message(field: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![field << 3 | 2];
        let mut length = payload.len();
        while length >= 128 {
            out.push((length as u8) | 128);
            length >>= 7;
        }
        out.push(length as u8);
        out.extend_from_slice(payload);
        out
    }
    let mut verdict = message(6, &ack);
    verdict.extend(message(6, &ack));
    let raw = message(1, &message(2, &verdict));
    let decoded = wire::ApplyTaskOperationsResponse::decode(raw.as_slice()).unwrap();
    let Some(wire::task_operation_receipt::Result::Verdict(verdict)) = &decoded.receipts[0].result
    else {
        panic!("verdict");
    };
    let Some(wire::task_operation_verdict::Ack::UpdateTask(ack)) = &verdict.ack else {
        panic!("update");
    };
    assert_eq!(ack.accepted_domains.len(), MAX_DOMAIN_UPDATES + 2);
    assert!(
        check_operation_reply(
            &raw,
            1,
            novarocks_rpc_codec::TransportBudget::DEFAULT
                .message_limits()
                .ordinary_response_max_bytes
        )
        .is_err()
    );
}
