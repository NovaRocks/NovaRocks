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

use bytes::Bytes;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::exchange_flow::ExchangeStreamIdentity;
use novarocks_execution_types::failure::FailureFact;
use novarocks_execution_types::failure::{FailureClass, FailureReason, domain};
use novarocks_execution_types::ordered_retained_stream::exchange::{
    ExchangeAdmissionVerdict, ExchangeBacklog, ExchangeBatchRange, ExchangeEnd,
    ExchangeStreamFacts, ExchangeUnitCloseDisposition, ExchangeUnitRange, ExchangeUnitSequence,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{ExchangeSource, FragmentNodeId, TaskIdentity};
use novarocks_proto::novarocks as wire;
use novarocks_rpc_codec::{FieldPath, exchange_flow_codec::encode_stream, exchange_unit_codec::*};
use novarocks_rpc_codec::{ProtocolErrorKind, TransportMessageLimits};
use prost::Message;
use std::num::NonZeroU16;
use std::num::NonZeroU64;

fn path() -> FieldPath {
    FieldPath::root("exchange_unit")
}

fn pair() -> ExchangeProcessPair {
    ExchangeProcessPair {
        sender: novarocks_cluster_types::testkit::worker_process_id(),
        receiver: novarocks_cluster_types::testkit::worker_process_id(),
    }
}

fn task(process: WorkerProcessId, ordinal: u32) -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(ordinal).unwrap(),
        TaskId::new(ordinal).unwrap(),
        process,
    )
}

fn stream(pair: ExchangeProcessPair, ordinal: u32) -> ExchangeStreamIdentity {
    ExchangeStreamIdentity::try_new(
        ExchangeSource::new(task(pair.sender, 1), ordinal),
        task(pair.receiver, 2),
        FragmentNodeId::new(7),
    )
    .unwrap()
}

fn sequence(value: u64) -> ExchangeUnitSequence {
    ExchangeUnitSequence::try_new(value).unwrap()
}

fn backlog(sequence_number: u64, offset: u64) -> ExchangeBacklog {
    ExchangeBacklog {
        next_sequence: sequence(sequence_number),
        start_offset: offset,
        pending_wire_bytes: 15,
        head_wire_bytes: 3,
        following_wire_lengths: vec![5, 7],
    }
}

fn frame() -> DecodedExchangeUnitFrame {
    DecodedExchangeUnitFrame {
        stream: stream(pair(), 1),
        sender_count: 2,
        units: vec![
            DecodedExchangeUnit {
                range: ExchangeUnitRange {
                    sequence: sequence(1),
                    start_offset: 0,
                    wire_bytes: 3,
                },
                payload: Bytes::from_static(b"ipc"),
            },
            DecodedExchangeUnit {
                range: ExchangeUnitRange {
                    sequence: sequence(2),
                    start_offset: 3,
                    wire_bytes: 5,
                },
                payload: Bytes::from_static(b"other"),
            },
        ],
        terminal_end: None,
        backlog: Some(backlog(3, 8)),
    }
}

fn facts() -> ExchangeStreamFacts {
    ExchangeStreamFacts {
        custody_through: 1,
        credit_end_offset: 8,
        ..Default::default()
    }
}

fn refusal() -> FailureFact {
    FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::EXCHANGE, NonZeroU16::new(7).unwrap()),
    )
}

#[test]
fn batch_delivery_preserves_payload_aliases_and_exact_size() {
    let value = frame();
    let wire = encode_delivery_request(value.clone());
    let ranges = value
        .units
        .iter()
        .map(|unit| unit.range)
        .collect::<Vec<_>>();
    let size = delivery_encoded_len(
        value.stream,
        value.sender_count,
        &ranges,
        value.terminal_end,
        value.backlog.as_ref(),
    )
    .unwrap();
    assert_eq!(size, wire.encoded_len());
    assert!(
        delivery_encoded_len(value.stream, value.sender_count, &ranges[..1], None, None).unwrap()
            < size
    );
    let decoded = decode_delivery_request(wire, path()).unwrap();
    assert_eq!(decoded, value);
    for (a, b) in decoded.units.iter().zip(&value.units) {
        assert_eq!(a.payload.as_ptr(), b.payload.as_ptr());
    }

    let mut terminal = frame();
    terminal.backlog = None;
    terminal.terminal_end = Some(ExchangeEnd {
        sequence: sequence(3),
        end_offset: 8,
    });
    let wire = encode_delivery_request(terminal.clone());
    assert_eq!(
        wire.encoded_len(),
        delivery_encoded_len(
            terminal.stream,
            terminal.sender_count,
            &ranges,
            terminal.terminal_end,
            None
        )
        .unwrap()
    );
    assert_eq!(decode_delivery_request(wire, path()).unwrap(), terminal);
}

#[test]
fn delivery_rejects_noncontiguous_or_invalid_shapes_before_exposing_any_unit() {
    for change in [
        |wire: &mut wire::DeliverExchangeUnitRequest| wire.units.clear(),
        |wire: &mut wire::DeliverExchangeUnitRequest| wire.units[1].wire_bytes = 0,
        |wire: &mut wire::DeliverExchangeUnitRequest| wire.units[1].start_offset = 5,
        |wire: &mut wire::DeliverExchangeUnitRequest| wire.units[0].sequence = 0,
        |wire: &mut wire::DeliverExchangeUnitRequest| wire.units[1].sequence = u64::MAX,
        |wire: &mut wire::DeliverExchangeUnitRequest| wire.sender_count = 1,
        |wire: &mut wire::DeliverExchangeUnitRequest| {
            wire.stream.as_mut().unwrap().source_task = None
        },
        |wire: &mut wire::DeliverExchangeUnitRequest| {
            wire.backlog.as_mut().unwrap().start_offset = 7
        },
        |wire: &mut wire::DeliverExchangeUnitRequest| {
            wire.backlog.as_mut().unwrap().pending_wire_bytes = 14
        },
        |wire: &mut wire::DeliverExchangeUnitRequest| {
            wire.backlog.as_mut().unwrap().following_wire_lengths = vec![u64::MAX]
        },
    ] {
        let mut wire = encode_delivery_request(frame());
        change(&mut wire);
        assert!(decode_delivery_request(wire, path()).is_err());
    }
}

#[test]
fn delivery_receipts_match_exact_batch_and_preserve_partial_custody_and_refusals() {
    let value = frame();
    let range = value.request_range();
    let result = DecodedExchangeDeliveryOutcome::Observed {
        verdict: ExchangeAdmissionVerdict::Applied,
        facts: facts(),
    };
    let wire = encode_delivery_response(value.stream, range, result);
    assert_eq!(
        decode_delivery_response(&wire, value.stream, range, path()).unwrap(),
        result
    );
    let wrong = ExchangeBatchRange {
        first: range.first,
        last: sequence(3),
    };
    assert!(decode_delivery_response(&wire, value.stream, wrong, path()).is_err());
    let refused = DecodedExchangeDeliveryOutcome::Refused(refusal());
    let wire = encode_delivery_response(value.stream, range, refused);
    assert_eq!(
        decode_delivery_response(&wire, value.stream, range, path()).unwrap(),
        refused
    );
}

#[test]
fn close_requires_observed_end_and_contiguous_custody() {
    let value = DecodedExchangeStreamState {
        stream: frame().stream,
        facts: ExchangeStreamFacts {
            custody_through: u64::MAX,
            credit_end_offset: u64::MAX,
            observed_end_sequence: Some(sequence(u64::MAX)),
            receiver_closed: Some(ExchangeUnitCloseDisposition::Consumed {
                final_sequence: sequence(u64::MAX),
            }),
        },
    };
    let mut wire = encode_stream_state(value);
    assert_eq!(decode_stream_state(&wire, path()).unwrap(), value);
    wire.observed_end_sequence = None;
    assert!(decode_stream_state(&wire, path()).is_err());
}

#[test]
fn register_validates_exact_duplicate_before_any_operation_and_accepts_independent_end() {
    let stream = frame().stream;
    let end = DecodedExchangeDemandEntry {
        stream,
        operation: ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
            sequence: sequence(1),
            end_offset: 0,
        }),
    };
    let backlog = DecodedExchangeDemandEntry {
        stream,
        operation: ExchangeDemandOperation::Backlog(backlog(1, 0)),
    };
    let one = encode_demand_request(std::slice::from_ref(&end), path()).unwrap();
    assert_eq!(
        decode_demand_request(&one, path())
            .unwrap()
            .entries
            .as_slice(),
        std::slice::from_ref(&end)
    );
    for second in [end.clone(), backlog] {
        let mut duplicate = one.clone();
        duplicate
            .entries
            .extend(encode_demand_request(&[second], path()).unwrap().entries);
        assert_eq!(
            decode_demand_request(&duplicate, path())
                .unwrap_err()
                .kind(),
            &ProtocolErrorKind::DuplicateField
        );
    }
}

#[test]
fn demand_batches_accept_more_than_a_publication_page_and_preserve_identity_checks() {
    let pair = pair();
    let entries = (0..257)
        .map(|index| DecodedExchangeDemandEntry {
            stream: stream(pair, u32::try_from(index).unwrap()),
            operation: if index == 0 {
                ExchangeDemandOperation::TerminalEnd(ExchangeEnd {
                    sequence: sequence(1),
                    end_offset: 0,
                })
            } else {
                ExchangeDemandOperation::Backlog(backlog(1, 0))
            },
        })
        .collect::<Vec<_>>();
    let encoded = encode_demand_request(&entries, path()).unwrap();
    let decoded = decode_demand_request(&encoded, path()).unwrap();
    assert_eq!(decoded.pair, pair);
    assert_eq!(decoded.entries, entries);
    let responses = entries
        .iter()
        .map(|entry| DecodedExchangeDemandResult {
            stream: entry.stream,
            outcome: Ok(facts()),
        })
        .collect::<Vec<_>>();
    let streams = entries.iter().map(|entry| entry.stream).collect::<Vec<_>>();
    assert_eq!(
        decode_demand_response(
            &encode_demand_response(
                TransportMessageLimits::DEFAULT.exchange.target_bytes(),
                &responses
            ),
            &streams,
            path()
        )
        .unwrap()
        .results,
        responses
    );
    let mut duplicate = encoded.clone();
    duplicate.entries[1] = duplicate.entries[0].clone();
    assert_eq!(
        decode_demand_request(&duplicate, path())
            .unwrap_err()
            .kind(),
        &ProtocolErrorKind::DuplicateField
    );
    let mut crossed = encoded.clone();
    crossed.entries[1].stream = Some(encode_stream(stream(
        ExchangeProcessPair {
            sender: novarocks_cluster_types::testkit::worker_process_id(),
            ..pair
        },
        1,
    )));
    assert!(decode_demand_request(&crossed, path()).is_err());
    assert!(
        decode_demand_request(
            &wire::RegisterExchangeDemandRequest { entries: vec![] },
            path()
        )
        .is_err()
    );
}

#[test]
fn demand_responses_cover_exact_requested_streams_and_each_typed_outcome() {
    let pair = pair();
    let streams = [stream(pair, 0), stream(pair, 1)];
    let values = [
        DecodedExchangeDemandResult {
            stream: streams[0],
            outcome: Ok(facts()),
        },
        DecodedExchangeDemandResult {
            stream: streams[1],
            outcome: Err(refusal()),
        },
    ];
    let target = TransportMessageLimits::DEFAULT.exchange.target_bytes();
    let encoded = encode_demand_response(target, &values);
    let mut absent = encoded.clone();
    absent.target_bytes = 0;
    let bytes = absent.encode_to_vec();
    let decoded = wire::RegisterExchangeDemandResponse::decode(bytes.as_slice()).unwrap();
    assert!(decode_demand_response(&decoded, &streams, path()).is_err());
    assert!(decode_demand_response(&absent, &streams, path()).is_err());
    for (size, overhead) in [(target, 5), (std::num::NonZeroU32::MAX, 6)] {
        let response = encode_demand_response(size, &values);
        assert_eq!(response.encode_to_vec().len(), bytes.len() + overhead);
        let decoded = decode_demand_response(&response, &streams, path()).unwrap();
        assert_eq!(decoded.target_bytes.get(), size.get() as usize);
        assert_eq!(decoded.results, values);
    }
    let mut duplicate = encoded.clone();
    duplicate.results[1] = duplicate.results[0].clone();
    assert!(decode_demand_response(&duplicate, &streams, path()).is_err());
    assert!(decode_demand_response(&encoded, &streams[..1], path()).is_err());
    let mut contradictory = encoded;
    let Some(wire::exchange_demand_result::Outcome::State(state)) =
        contradictory.results[0].outcome.as_mut()
    else {
        panic!("state expected");
    };
    state.stream = Some(encode_stream(streams[1]));
    assert!(decode_demand_response(&contradictory, &streams, path()).is_err());
}

#[test]
fn subscription_requires_exact_process_identities_and_nonzero_generation() {
    let expected = DecodedExchangeGrantSubscription {
        pair: pair(),
        generation: NonZeroU64::new(7).unwrap(),
    };
    let mut encoded = encode_grant_subscription(expected);
    assert_eq!(
        decode_grant_subscription(&encoded, path()).unwrap(),
        expected
    );
    encoded.generation = 0;
    assert!(decode_grant_subscription(&encoded, path()).is_err());
    encoded.sender.as_mut().unwrap().value.truncate(15);
    let error = decode_grant_subscription(&encoded, path()).unwrap_err();
    assert_eq!(
        error.kind(),
        &novarocks_rpc_codec::ProtocolErrorKind::InvalidValue
    );
    assert_eq!(error.path(), &path().field("sender").field("value"));
    assert_eq!(
        error.detail(),
        "process identity must contain exactly 16 bytes"
    );
    encoded.generation = 7;
    encoded.sender.as_mut().unwrap().value = vec![0; 16];
    assert!(decode_grant_subscription(&encoded, path()).is_err());
    encoded.sender = None;
    assert!(decode_grant_subscription(&encoded, path()).is_err());
}

#[test]
fn grant_batches_accept_more_than_a_publication_page_and_preserve_snapshot_fences() {
    let expected = DecodedExchangeGrantSubscription {
        pair: pair(),
        generation: NonZeroU64::new(7).unwrap(),
    };
    let value = DecodedExchangeGrantBatch {
        generation: expected.generation,
        snapshot: true,
        snapshot_complete: true,
        states: (0..257)
            .map(|ordinal| DecodedExchangeStreamState {
                stream: stream(expected.pair, ordinal),
                facts: facts(),
            })
            .collect(),
    };
    let encoded = encode_grant_batch(&value, expected.pair, path()).unwrap();
    assert_eq!(
        decode_grant_batch(&encoded, expected, path()).unwrap(),
        value
    );
    let mut empty = value.clone();
    empty.states.clear();
    assert_eq!(
        decode_grant_batch(
            &encode_grant_batch(&empty, expected.pair, path()).unwrap(),
            expected,
            path()
        )
        .unwrap(),
        empty
    );
    let mut invalid = encoded.clone();
    invalid.generation += 1;
    assert!(decode_grant_batch(&invalid, expected, path()).is_err());
    invalid = encoded.clone();
    invalid.states.push(invalid.states[0].clone());
    assert!(decode_grant_batch(&invalid, expected, path()).is_err());
    invalid = encoded.clone();
    invalid.states[0].stream = Some(encode_stream(stream(pair(), 1)));
    assert!(decode_grant_batch(&invalid, expected, path()).is_err());
    invalid = encoded;
    invalid.snapshot = false;
    assert!(decode_grant_batch(&invalid, expected, path()).is_err());
}
