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

// Verify the private size invoice against the actual protobuf encoder.
use super::*;
#[test]
fn bare_reply_capacity_refusals_match_prost_in_the_batch() {
    let refused = [
        encode_reply_capacity_refusal(novarocks_execution_types::testkit::task_operation_id()),
        encode_reply_capacity_refusal(novarocks_execution_types::testkit::task_operation_id()),
    ];
    let reply = novarocks::ApplyTaskOperationsResponse {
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
fn both_apply_encoders_include_the_decoding_limit_and_reject_item_33() {
    use crate::ProtocolErrorKind;
    use crate::budget::TransportMessageLimits;
    use std::time::Duration;

    let budget = TransportBudget::new(
        MAX_APPLY_BATCH_ITEMS,
        1024,
        TransportMessageLimits::DEFAULT,
        64,
        1024,
        128,
        4096,
        Duration::from_secs(1),
    )
    .unwrap();
    let (participation, _) = super::super::observation_test_identity();
    let ticket = AcquireParticipationAdmissionTicket::new(
        novarocks_execution_types::testkit::task_operation_id(),
        participation,
        LeaseValidFor::new(std::time::Duration::from_secs(1)).unwrap(),
        novarocks_execution_types::task_execution::identity::AdmissionEpochCapability::try_from_bytes([42; 16]).unwrap(),
    );
    let ordinary = encode_acquire_participation_admission_ticket(ticket);
    let control = encode_quiesce_participation(QuiesceParticipation::new(
        novarocks_execution_types::testkit::task_operation_id(),
        participation,
    ));
    let path = FieldPath::root("request");
    let oversized = novarocks::ApplyTaskOperationsRequest {
        response_max_bytes: 16_384,
        operations: vec![novarocks::TaskOperation::default(); 33],
    };
    let oversized_control = novarocks::ApplyTaskControlOperationsRequest {
        response_max_bytes: 16_384,
        operations: vec![novarocks::TaskControlOperation::default(); 33],
    };
    assert_eq!(
        decode_operation_batch(&oversized, budget, path.clone(), std::time::Instant::now())
            .expect_err("reject 33 items before inspecting a malformed operation")
            .kind(),
        &ProtocolErrorKind::OutOfRange
    );
    assert_eq!(
        decode_control_operation_batch(
            &oversized_control,
            budget,
            path.clone(),
            std::time::Instant::now()
        )
        .expect_err("reject 33 items before inspecting a malformed control operation")
        .kind(),
        &ProtocolErrorKind::OutOfRange
    );
    assert!(decode_apply_response_limit(0, path.clone()).is_err());
    assert!(decode_apply_response_limit(u32::MAX as u64 + 1, path.clone()).is_err());
    for size in [1, 127, 128, 16_384, u32::MAX as u64] {
        let limit = NonZeroU64::new(size).unwrap();
        let data =
            encode_operation_batch_with_response_limit(vec![ordinary.clone(); 32], budget, limit)
                .unwrap();
        let ctl = encode_control_operation_batch_with_response_limit(
            vec![control.clone(); 32],
            budget,
            limit,
        )
        .unwrap();
        let bytes = data.encode_to_vec();
        let data = novarocks::ApplyTaskOperationsRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_apply_response_limit(data.response_max_bytes, path.clone()).unwrap(),
            limit
        );
        assert_eq!(
            bytes.len(),
            apply_response_limit_size(limit) + 32 * batch_item(ordinary.encoded_len()).unwrap()
        );
        let bytes = ctl.encode_to_vec();
        let ctl = novarocks::ApplyTaskControlOperationsRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(
            decode_apply_response_limit(ctl.response_max_bytes, path.clone()).unwrap(),
            limit
        );
        assert_eq!(
            bytes.len(),
            apply_response_limit_size(limit)
                + 32 * batch_item(ctl.operations[0].encoded_len()).unwrap()
        );
        assert!(
            encode_operation_batch_with_response_limit(vec![ordinary.clone(); 33], budget, limit)
                .is_err()
        );
        assert!(
            encode_control_operation_batch_with_response_limit(
                vec![control.clone(); 33],
                budget,
                limit
            )
            .is_err()
        );
    }
}

#[test]
fn scalar_bound_covers_a_quiesce_with_maximum_fence_and_count() {
    use novarocks_execution_types::status::{SAFE_DETAIL_MAX_BYTES, SafeDetail};
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    let execution = QueryExecutionId::new(
        QueryId::new(i64::MIN, i64::MIN),
        AttemptId::new(u64::MAX).unwrap(),
    )
    .unwrap();
    let participation = ParticipationRef::new(
        execution,
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let decoded = DecodedOperation::QuiesceParticipation(QuiesceParticipation::new(
        operation_id,
        participation,
    ));
    let pending = QuiesceParticipationReceipt::new_pending_fence(
        participation,
        u64::MAX,
        ParticipationState::TerminalRetained,
    );
    let sealed = pending
        .clone()
        .with_fence_revision(NonZeroU64::MAX)
        .unwrap();
    let frame = CoveredStatusStreamEvent {
        fact: CoveredStatusStreamFact::Quiesce(sealed.clone()),
        source_revision: Some(u64::MAX),
    };
    let encoded = encode_revision_status_event(&frame)
        .unwrap()
        .encode_to_vec();
    assert_eq!(
        Some(encoded.len()),
        revision_quiesce_fact_size_bound(&pending)
    );
    assert_eq!(
        Some(encoded.len()),
        revision_quiesce_fact_size_bound(&sealed)
    );
    let ack = encode_revision_quiesce_ack(&sealed).unwrap();
    let receipt = encode_receipt(
        operation_id,
        OperationResult::Verdict {
            outcome: OperationOutcome::Idempotent,
            detail: Some(SafeDetail::new("q".repeat(SAFE_DETAIL_MAX_BYTES)).unwrap()),
            acknowledgement: Some(
                novarocks::task_operation_verdict::Ack::QuiesceParticipation(ack),
            ),
        },
    );
    let reply = novarocks::ApplyTaskOperationsResponse {
        receipts: vec![receipt],
    };
    assert!(
        reply.encode_to_vec().len() <= scalar_operation_reply_bound(&decoded).unwrap().unwrap()
    );
}

#[test]
fn release_profile_bound_matches_prost_for_all_retained_sections() {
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

    let (participation, _) = super::super::observation_test_identity();
    let receipt = encode_receipt(
        novarocks_execution_types::testkit::task_operation_id(),
        OperationResult::Verdict {
            outcome: OperationOutcome::Accepted,
            detail: None,
            acknowledgement: Some(wire::task_operation_verdict::Ack::ReleaseParticipation(
                wire::ReleaseParticipationAck {
                    participation: Some(encode_participation_ref(participation)),
                    outcome: wire::ReleaseParticipationOutcome::Released as i32,
                    state: wire::ParticipationState::TerminalRetained as i32,
                    termination_cause: Some(wire::ParticipationAbortCause::QueryFailed as i32),
                    runtime_filter: Some(telemetry),
                },
            )),
        },
    );
    let response = wire::ApplyTaskOperationsResponse {
        receipts: vec![receipt],
    };
    let ack_bound = release_ack_body_bound(participation, Some(size)).unwrap();
    assert!(response.encode_to_vec().len() <= release_operation_reply_bound(ack_bound).unwrap());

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
            pending_create(fragment.len(), metadata.len()).unwrap(),
            batch_item(actual.encoded_len()).unwrap()
        );
    }
    assert_eq!(
        create(envelope, usize::MAX, 1),
        Err(WireSizeError::Overflow)
    );
}

#[test]
fn status_bound_includes_every_scan_and_peak_memory() {
    let progress = (0..novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES)
        .map(|index| novarocks::SplitProgress {
            plan_node_id: i32::MAX
                - (novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES - index) as i32,
            received_through: Some(u64::MAX),
            dequeued_through: Some(u64::MAX - 1),
            queued_items: 1,
            queued_bytes: u64::MAX,
            window_bytes: u64::MAX,
            closed: false,
        })
        .collect();
    let status = novarocks::TaskStatus {
        installed: Some(true),
        split_progress: progress,
        resources: Some(novarocks::TaskResourceFacts {
            running_drivers: Some(u32::MAX),
            memory_reservation_bytes: Some(u64::MAX),
            peak_memory_reservation_bytes: Some(u64::MAX),
            cumulative_user_memory_byte_millis: Some(f64::MAX),
            cpu_time_millis: Some(u64::MAX),
        }),
        ..Default::default()
    };
    assert!(task_status_reply_bound().unwrap() >= status.encoded_len());
    assert!(create_ack_bound().unwrap() >= message(3, status.encoded_len()).unwrap());
}

#[test]
fn create_replay_and_cancel_pay_for_the_status_backing_before_decode() {
    use crate::resource_preflight::OperationReplyDecodePlan;
    use novarocks::task_operation_verdict::Ack;
    let mut status = novarocks::TaskStatus {
        installed: Some(true),
        split_progress: (0..novarocks_execution_types::MAX_SPLIT_PROGRESS_NODES)
            .map(|i| novarocks::SplitProgress {
                plan_node_id: i as i32,
                window_bytes: 64 << 20,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    for valid in [true, false] {
        for ack in [
            Ack::CreateTask(novarocks::CreateTaskAck {
                current_status: Some(status.clone()),
                ..Default::default()
            }),
            Ack::CancelTask(status.clone()),
        ] {
            let wire = novarocks::ApplyTaskOperationsResponse {
                receipts: vec![novarocks::TaskOperationReceipt {
                    result: Some(novarocks::task_operation_receipt::Result::Verdict(
                        novarocks::TaskOperationVerdict {
                            ack: Some(ack),
                            ..Default::default()
                        },
                    )),
                    ..Default::default()
                }],
            }
            .encode_to_vec();
            let plan = OperationReplyDecodePlan::for_response(1, wire.len()).unwrap();
            assert_eq!(plan.check(&wire).is_ok(), valid);
            let short = OperationReplyDecodePlan::for_response(1, wire.len() - 1).unwrap();
            assert!(short.check(&wire).is_err());
        }
        status.split_progress.push(novarocks::SplitProgress {
            plan_node_id: status.split_progress.len() as i32,
            window_bytes: 64 << 20,
            ..Default::default()
        });
    }
}
