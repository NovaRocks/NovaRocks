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

use novarocks_execution_types::stream::StreamError;
use novarocks_worker_execution::ordered_retained_stream::*;

#[test]
fn data_and_end_offer_is_atomic_and_replay_is_immutable() {
    let mut s = OrderedRetainedStream::new();
    s.publish_data(7, true).unwrap();
    let first = s.offer(1).unwrap();
    assert!(matches!(
        first,
        OfferOutcome::Ready {
            end: Some(RetainedStreamItem { sequence: 2, .. }),
            replay: false,
            ..
        }
    ));
    assert_eq!(s.snapshot().offered_through, 2);
    assert!(matches!(
        s.offer(1).unwrap(),
        OfferOutcome::Ready { replay: true, .. }
    ));
    let retirement = s.acknowledge(2).unwrap();
    assert_eq!(retirement.retired_payload_bytes, 7);
    assert!(retirement.retired_end);
    assert_eq!(s.snapshot().payload_bytes, 0);
    assert!(matches!(
        s.offer(1).unwrap(),
        OfferOutcome::Retired {
            accepted_consumed: 2,
            ..
        }
    ));
}

#[test]
fn ack_cannot_cross_unoffered_data_and_remains_applied_on_not_ready() {
    let mut s = OrderedRetainedStream::new();
    s.publish_data(5, false).unwrap();
    s.publish_data(5, false).unwrap();
    assert_eq!(s.offer(2), Err(StreamError::OfferGap));
    assert_eq!(
        s.acknowledge(1),
        Err(StreamError::AcknowledgementBeyondOffered)
    );
    s.offer(1).unwrap();
    assert_eq!(
        s.acknowledge(2),
        Err(StreamError::AcknowledgementBeyondOffered)
    );
    s.acknowledge(1).unwrap();
    s.offer(2).unwrap();
    s.acknowledge(2).unwrap();
    assert_eq!(
        s.offer(3).unwrap(),
        OfferOutcome::NotReady {
            wanted: 3,
            accepted_consumed: 2
        }
    );
    assert_eq!(
        s.acknowledge(1).unwrap().transition,
        AcknowledgementTransition::Older
    );
}

#[test]
fn late_end_never_modifies_a_published_data_flag() {
    let mut s = OrderedRetainedStream::new();
    s.publish_data(1, false).unwrap();
    let first = s.offer(1).unwrap();
    s.publish_end().unwrap();
    let replay = s.offer(1).unwrap();
    assert!(matches!(first, OfferOutcome::Ready { end: None, .. }));
    assert!(matches!(replay, OfferOutcome::Ready { end: None, .. }));
    assert_eq!(s.snapshot().offered_through, 1);
    assert!(matches!(
        s.offer(2).unwrap(),
        OfferOutcome::Ready {
            item: RetainedStreamItem {
                kind: RetainedItemKind::End,
                ..
            },
            ..
        }
    ));
}

#[test]
fn empty_terminal_and_seal_do_not_forge_consumption() {
    let mut s = OrderedRetainedStream::new();
    s.publish_end().unwrap();
    s.offer(1).unwrap();
    s.seal();
    assert_eq!(s.snapshot().consumed_through, 0);
    assert_eq!(s.offer(1), Err(StreamError::Sealed));
    assert_eq!(s.acknowledge(1), Err(StreamError::Sealed));
    assert_eq!(s.publish_data(1, false), Err(StreamError::Sealed));
}

#[test]
fn preparing_the_tail_allows_prefix_retirement_and_preserves_replay() {
    let mut s = OrderedRetainedStream::new();
    for bytes in [2, 3, 5, 7, 11] {
        s.publish_data(bytes, false).unwrap();
    }
    for sequence in 1..=5 {
        assert!(matches!(
            s.offer(sequence).unwrap(),
            OfferOutcome::Ready { replay: false, .. }
        ));
    }
    let before = s.snapshot();
    assert_eq!((before.data_positions, before.payload_bytes), (5, 28));
    let prepared = s.prepare_data(13, true).unwrap();
    let range = prepared.range();
    assert_eq!(range.data_sequence, Some(6));
    assert_eq!(range.end_sequence, Some(7));
    assert_eq!(s.snapshot(), before);
    assert_eq!(
        s.offer(6).unwrap(),
        OfferOutcome::NotReady {
            wanted: 6,
            accepted_consumed: 0,
        }
    );

    // The consumer runs between preparation and the owner's commit.
    let prefix = s.acknowledge(2).unwrap();
    assert_eq!(prefix.retired_data_positions, 2);
    assert_eq!(prefix.retired_payload_bytes, 5);
    let duplicate = s.acknowledge(2).unwrap();
    assert_eq!(duplicate.transition, AcknowledgementTransition::Idempotent);
    assert_eq!(duplicate.retired_data_positions, 0);
    assert_eq!(duplicate.retired_payload_bytes, 0);
    assert_eq!(s.commit(prepared).unwrap(), range);
    let live = s.snapshot();
    assert_eq!((live.data_positions, live.payload_bytes), (4, 36));
    assert_eq!(live.consumed_through, 2);
    assert_eq!(live.offered_through, 5);
    assert_eq!(live.produced_through, 7);
    assert!(matches!(
        s.offer(3).unwrap(),
        OfferOutcome::Ready {
            item: RetainedStreamItem {
                sequence: 3,
                kind: RetainedItemKind::Data {
                    payload_bytes: 5,
                    end_after_data: false
                },
            },
            replay: true,
            ..
        }
    ));
    assert!(matches!(
        s.offer(6).unwrap(),
        OfferOutcome::Ready {
            end: Some(RetainedStreamItem { sequence: 7, .. }),
            replay: false,
            ..
        }
    ));
    let tail = s.acknowledge(7).unwrap();
    assert_eq!(tail.retired_data_positions, 4);
    assert_eq!(tail.retired_payload_bytes, 36);
    assert!(tail.retired_end);
    assert_eq!(s.snapshot().payload_bytes, 0);
    assert_eq!(s.snapshot().data_positions, 0);
}

#[test]
fn abandoned_data_and_refused_end_leave_the_next_sequence_available() {
    let mut s = OrderedRetainedStream::new();
    let before = s.snapshot();
    {
        let _unused = s.prepare_data(13, true).unwrap();
    }
    assert_eq!(s.snapshot(), before);
    assert_eq!(
        s.publish_data_with(2, false, || Err("stopped")),
        Ok(Err("stopped"))
    );
    assert_eq!(s.snapshot(), before);
    assert_eq!(s.publish_data(1, false).unwrap().data_sequence, Some(1));
    s.offer(1).unwrap();
    let before_end = s.snapshot();
    assert_eq!(s.publish_end_with(|| Err("limit")), Ok(Err("limit")));
    assert_eq!(s.snapshot(), before_end);
    let end = s.prepare_end().unwrap();
    assert_eq!(s.snapshot(), before_end);
    assert_eq!(s.acknowledge(1).unwrap().retired_payload_bytes, 1);
    assert_eq!(s.commit(end).unwrap().end_sequence, Some(2));
    assert_eq!(s.snapshot().payload_bytes, 0);
    s.offer(2).unwrap();
    assert!(s.acknowledge(2).unwrap().retired_end);
}

#[test]
fn seal_cancels_prepared_publications_without_acknowledging_data() {
    for data in [false, true] {
        let mut s = OrderedRetainedStream::new();
        s.publish_data(3, false).unwrap();
        s.offer(1).unwrap();
        let prepared = if data {
            s.prepare_data(2, true).unwrap()
        } else {
            s.prepare_end().unwrap()
        };
        s.seal();
        assert_eq!(s.commit(prepared), Err(StreamError::Sealed));
        let snapshot = s.snapshot();
        assert_eq!(snapshot.produced_through, 1);
        assert_eq!(snapshot.consumed_through, 0);
        assert_eq!(snapshot.end_sequence, None);
        assert_eq!(snapshot.payload_bytes, 0);
    }
}

#[test]
fn logical_byte_overflow_leaves_the_suffix_unchanged() {
    let mut s = OrderedRetainedStream::new();
    s.publish_data(usize::MAX, false).unwrap();
    let before = s.snapshot();
    assert_eq!(
        s.prepare_data(1, true).unwrap_err(),
        StreamError::MetadataArithmetic
    );
    assert_eq!(s.snapshot(), before);
    s.offer(1).unwrap();
    assert_eq!(s.acknowledge(1).unwrap().retired_payload_bytes, usize::MAX);
    assert_eq!(s.publish_data(1, true).unwrap().end_sequence, Some(3));
}

#[test]
fn an_unoffered_tail_grows_and_takes_end_without_a_new_sequence() {
    let mut s = OrderedRetainedStream::new();
    s.publish_data(3, false).unwrap();
    s.publish_data(5, false).unwrap();
    s.offer(1).unwrap();
    // Offering an earlier item does not freeze the newest one.
    let grown = s.extend_tail(7, false).unwrap();
    assert_eq!((grown.data_sequence, grown.end_sequence), (Some(2), None));
    let live = s.snapshot();
    assert_eq!((live.data_positions, live.payload_bytes), (2, 15));
    assert_eq!((live.produced_through, live.end_sequence), (2, None));
    // End can join without more bytes and takes the next sequence.
    let ended = s.extend_tail(0, true).unwrap();
    assert_eq!(
        (ended.data_sequence, ended.end_sequence),
        (Some(2), Some(3))
    );
    assert_eq!(s.snapshot().produced_through, 3);
    assert_eq!(s.extend_tail(1, false), Err(StreamError::ProducerEnded));
    let OfferOutcome::Ready { item, end, replay } = s.offer(2).unwrap() else {
        panic!("extended tail is readable")
    };
    assert_eq!(
        item.kind,
        RetainedItemKind::Data {
            payload_bytes: 12,
            end_after_data: true
        }
    );
    assert_eq!(end.map(|end| end.sequence), Some(3));
    assert!(!replay);
    assert_eq!(s.acknowledge(3).unwrap().retired_payload_bytes, 15);
    assert_eq!(s.snapshot().payload_bytes, 0);
}

#[test]
fn a_tail_that_was_offered_retired_or_sealed_cannot_be_extended() {
    let mut s = OrderedRetainedStream::new();
    assert_eq!(
        s.extend_tail(1, false),
        Err(StreamError::PublicationChanged)
    );
    s.publish_data(3, false).unwrap();
    s.offer(1).unwrap();
    let offered = s.snapshot();
    assert_eq!(s.extend_tail(1, true), Err(StreamError::PublicationChanged));
    assert_eq!(s.snapshot(), offered);
    s.acknowledge(1).unwrap();
    assert_eq!(
        s.extend_tail(1, false),
        Err(StreamError::PublicationChanged)
    );
    // A refused extension leaves the ordinary next sequence available.
    assert_eq!(s.publish_data(1, false).unwrap().data_sequence, Some(2));
    s.seal();
    assert_eq!(s.extend_tail(1, false), Err(StreamError::Sealed));
}
