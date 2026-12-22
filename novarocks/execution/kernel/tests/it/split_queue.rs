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

use novarocks_execution::connector::scan_queue::*;
use novarocks_execution_types::{SplitOffer, SplitSequence};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// A neutral stand-in for one scheduled split.
///
/// The wire type requires a present connector variant, so building it here
/// would put a connector name into a file that must stay connector-free. The
/// queue only ever sees [`ScheduledSplitFacts`], so exercising it through
/// this view tests exactly the production code path.
#[derive(Clone, Debug)]
struct TestSplit {
    sequence_id: u64,
    plan_node_id: i32,
    retained: u64,
}

impl TestSplit {
    fn new(sequence_id: u64, plan_node_id: i32, payload: &[u8]) -> Self {
        Self {
            sequence_id,
            plan_node_id,
            retained: payload.len() as u64,
        }
    }

    fn with_retained(mut self, retained: u64) -> Self {
        self.retained = retained;
        self
    }
}

impl ScheduledSplitFacts for TestSplit {
    fn sequence_id(&self) -> u64 {
        self.sequence_id
    }

    fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }

    fn retained_size_in_bytes(&self) -> u64 {
        self.retained
    }
}

const NODE: i32 = 7;

fn queue() -> Arc<SplitQueue<TestSplit>> {
    SplitQueue::new(NODE, SplitQueueConfig::default())
}

fn counting_observer(queue: &SplitQueue<TestSplit>) -> Arc<AtomicUsize> {
    let counter = Arc::new(AtomicUsize::new(0));
    let observed = Arc::clone(&counter);
    queue.observable().add_observer(Arc::new(move || {
        observed.fetch_add(1, Ordering::AcqRel);
    }));
    counter
}
#[test]
fn zero_splits_then_no_more_splits_is_a_clean_end_of_stream() {
    let queue = queue();
    assert!(matches!(queue.poll(), SplitPoll::Blocked));

    let outcome = queue
        .offer_splits(NODE, Vec::new(), true)
        .expect("terminal marker only");
    assert!(outcome.enqueued == 0);
    assert!(outcome.duplicates == 0);
    assert_eq!(
        outcome.watermark.accepted_through().map(SplitSequence::get),
        None
    );
    assert!(outcome.watermark.no_more_splits());

    // No synthetic empty split is manufactured to carry the marker.
    assert_eq!(queue.stats().queued_splits, 0);
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
    assert!(queue.is_exhausted());
}

#[test]
fn an_empty_queue_is_blocked_and_a_later_offer_wakes_it() {
    let queue = queue();
    let woken = counting_observer(&queue);
    assert!(matches!(queue.poll(), SplitPoll::Blocked));
    assert_eq!(woken.load(Ordering::Acquire), 0);

    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], false)
        .expect("first split");
    assert_eq!(woken.load(Ordering::Acquire), 1);

    match queue.poll() {
        SplitPoll::Ready(split) => assert_eq!(split.sequence_id(), 1),
        SplitPoll::Blocked | SplitPoll::Exhausted => panic!("the offered split must be ready"),
    }
    // Still not end of stream: no terminal marker has arrived.
    assert!(matches!(queue.poll(), SplitPoll::Blocked));
}

#[test]
fn a_duplicate_offer_does_not_wake_waiters_or_consume_bytes() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], false)
        .expect("first split");
    let before = queue.stats();
    let woken = counting_observer(&queue);
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"different")], false)
        .expect("duplicate with rewritten payload");
    assert_eq!(woken.load(Ordering::Acquire), 0);
    let after = queue.stats();
    assert_eq!(after.queued_splits, before.queued_splits);
    assert_eq!(after.queued_bytes, before.queued_bytes);
    assert_eq!(after.duplicate_splits_skipped, 1);
}

#[test]
fn duplicate_classification_uses_the_sequence_watermark_not_payload_bytes() {
    let queue = queue();
    let first = queue
        .offer_splits(
            NODE,
            vec![TestSplit::new(1, NODE, b"a"), TestSplit::new(2, NODE, b"b")],
            false,
        )
        .expect("first offer");
    assert_eq!(first.enqueued, 2);

    let duplicate = queue
        .offer_splits(
            NODE,
            vec![
                TestSplit::new(1, NODE, b"rewritten-one"),
                TestSplit::new(2, NODE, b"rewritten-two"),
            ],
            false,
        )
        .expect("duplicate batch");
    assert!(duplicate.enqueued == 0);
    assert_eq!(duplicate.duplicates, 2);
    assert_eq!(
        duplicate
            .watermark
            .accepted_through()
            .map(SplitSequence::get),
        Some(2)
    );
    assert_eq!(queue.stats().queued_splits, 2);
    assert_eq!(queue.stats().duplicate_splits_skipped, 2);
}

#[test]
fn a_mixed_duplicate_and_new_batch_enqueues_only_the_new_tail() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], false)
        .expect("first offer");
    let outcome = queue
        .offer_splits(
            NODE,
            vec![TestSplit::new(1, NODE, b"a"), TestSplit::new(2, NODE, b"b")],
            false,
        )
        .expect("retransmission with a new tail");
    assert_eq!(outcome.duplicates, 1);
    assert_eq!(outcome.enqueued, 1);
}

#[test]
fn a_batch_whose_sequences_do_not_increase_is_a_conflict() {
    let queue = queue();
    let error = queue
        .offer_splits(
            NODE,
            vec![TestSplit::new(2, NODE, b"a"), TestSplit::new(2, NODE, b"b")],
            false,
        )
        .expect_err("a repeated sequence inside one batch is a conflict");
    assert_eq!(error.kind(), SplitQueueErrorKind::SequenceConflict);
    assert_eq!(queue.stats().max_accepted_sequence, None);
}

#[test]
fn a_new_split_after_the_terminal_marker_is_rejected() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .expect("terminal batch");
    let error = queue
        .offer_splits(NODE, vec![TestSplit::new(2, NODE, b"b")], false)
        .expect_err("a split after the terminal marker must be rejected");
    assert_eq!(error.kind(), SplitQueueErrorKind::AfterNoMoreSplits);
    assert_eq!(error.sequence_id(), Some(2));
    assert_eq!(queue.stats().queued_splits, 1);
}

#[test]
fn no_more_splits_is_idempotent_and_terminal_retransmission_is_a_duplicate() {
    let queue = queue();
    let first = queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .expect("terminal batch");
    assert!(first.watermark.no_more_splits());

    let woken = counting_observer(&queue);
    // Retransmitting the terminal batch stays legal and changes nothing,
    // even if its payload differs: the watermark is the acknowledgement.
    let again = queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"rewritten")], true)
        .expect("terminal batch retransmission");
    assert!(again.watermark.no_more_splits());
    assert!(again.enqueued == 0);
    assert_eq!(again.duplicates, 1);
    assert_eq!(woken.load(Ordering::Acquire), 0);

    // A bare repeated marker is equally idempotent.
    let bare = queue
        .offer_splits(NODE, Vec::new(), true)
        .expect("bare terminal marker retransmission");
    assert!(bare.watermark.no_more_splits());
    assert_eq!(woken.load(Ordering::Acquire), 0);
}

#[test]
fn draining_the_last_split_of_a_terminated_node_is_exhaustion() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .expect("terminal batch");
    let woken = counting_observer(&queue);
    assert!(matches!(queue.poll(), SplitPoll::Ready(_)));
    // Siblings parked on "blocked" must learn that the queue is now done.
    assert_eq!(woken.load(Ordering::Acquire), 1);
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
}

#[test]
fn close_is_idempotent_and_wakes_every_waiter_exactly_once() {
    let queue = queue();
    let first = counting_observer(&queue);
    let second = counting_observer(&queue);
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], false)
        .expect("one queued split");
    assert_eq!(first.load(Ordering::Acquire), 1);
    assert_eq!(second.load(Ordering::Acquire), 1);

    queue.close();
    queue.close();
    queue.close();
    assert_eq!(first.load(Ordering::Acquire), 2);
    assert_eq!(second.load(Ordering::Acquire), 2);

    assert!(queue.is_closed());
    assert!(queue.is_exhausted());
    assert_eq!(queue.stats().queued_bytes, 0);
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));

    let error = queue
        .offer_splits(NODE, vec![TestSplit::new(2, NODE, b"b")], false)
        .expect_err("a closed queue accepts nothing");
    assert_eq!(error.kind(), SplitQueueErrorKind::Closed);
    use novarocks_failure_types::{FailureEvidence, FailureProjection};
    assert_eq!(
        error.failure_fact().evidence(),
        FailureEvidence::StopObservation
    );
}

#[test]
fn an_assignment_for_another_plan_node_is_rejected() {
    let queue = queue();
    let error = queue
        .offer_splits(NODE + 1, Vec::new(), false)
        .expect_err("plan node mismatch");
    assert_eq!(error.kind(), SplitQueueErrorKind::PlanNodeMismatch);
}

#[test]
fn an_offer_above_the_counter_range_is_rejected_without_saturation() {
    use novarocks_failure_types::{FailureClass, FailureProjection};
    let queue: Arc<SplitQueue<TestSplit>> = SplitQueue::new(
        NODE,
        SplitQueueConfig {
            window_bytes: u64::MAX,
        },
    );
    let error = queue
        .offer_splits(
            NODE,
            vec![
                TestSplit::new(1, NODE, b"a").with_retained(u64::MAX),
                TestSplit::new(2, NODE, b"b").with_retained(u64::MAX),
            ],
            false,
        )
        .unwrap_err();
    assert_eq!(error.failure_fact().class(), FailureClass::Resource);
    let resource = error.failure_fact().resource().unwrap();
    assert_eq!(resource.requested, None);
    assert_eq!(resource.required_growth, None);
    assert_eq!(resource.committed, Some(0));
    assert_eq!(resource.limit, Some(u64::MAX));
    assert_eq!(queue.stats().queued_splits, 0);
    assert_eq!(queue.stats().queued_bytes, 0);
    assert_eq!(
        queue
            .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], false)
            .unwrap()
            .enqueued,
        1
    );
}

#[test]
fn crossing_the_window_accepts_the_whole_fresh_suffix_and_keeps_real_watermarks() {
    let node = novarocks_execution_types::PlanNodeId::new(NODE).unwrap();
    const MIB: u64 = 1 << 20;
    for sizes in [vec![30], vec![70], vec![30, 70]] {
        let queue = queue();
        let item = |seq, size| TestSplit::new(seq, NODE, b"x").with_retained(size * MIB);
        assert_eq!(queue.progress(node).received_through, None);
        queue.offer_splits(NODE, vec![item(1, 60)], false).unwrap();
        let batch = || {
            std::iter::once(item(1, 60))
                .chain(
                    sizes
                        .iter()
                        .enumerate()
                        .map(|(i, &size)| item(2 + i as u64, size)),
                )
                .collect()
        };
        queue.offer_splits(NODE, batch(), false).unwrap();
        let full = queue.progress(node);
        assert_eq!(full.queued_bytes, (60 + sizes.iter().sum::<u64>()) * MIB);
        assert_eq!(full.queued_items, sizes.len() as u64 + 1);
        assert_eq!(full.received_through, Some(1 + sizes.len() as u64));
        assert_eq!(full.dequeued_through, None);
        queue.offer_splits(NODE, batch(), false).unwrap();
        queue.offer_splits(NODE, vec![], true).unwrap();
        assert_eq!(queue.progress(node), full);
        assert!(matches!(queue.poll(), SplitPoll::Ready(_)));
        assert_eq!(queue.progress(node).dequeued_through, Some(1));
        queue.close();
        let closed = queue.progress(node);
        assert!(closed.closed);
        assert_eq!(closed.dequeued_through, Some(1));
        assert_eq!(closed.received_through, full.received_through);
        assert_eq!((closed.queued_items, closed.queued_bytes), (0, 0));
    }
}

fn items(range: std::ops::RangeInclusive<u64>) -> Vec<TestSplit> {
    range
        .map(|seq| TestSplit::new(seq, NODE, b"item"))
        .collect()
}

fn accepted_through(through: u64) -> Arc<SplitQueue<TestSplit>> {
    let q = queue();
    q.offer_splits(NODE, items(1..=through), false).unwrap();
    q
}

#[test]
fn overlap_decodes_only_the_fresh_suffix_and_replays_the_commit_after_close() {
    let q = accepted_through(100);
    let offer = SplitOffer::from_sequences(81..=120, true).unwrap();
    let outcome = q
        .offer_with(
            offer,
            |skip| {
                assert_eq!(skip, 20);
                Ok::<_, ()>(items(101..=120))
            },
            || Ok(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!((outcome.enqueued, outcome.duplicates), (20, 20));
    assert_eq!(outcome.watermark.accepted_through().unwrap().get(), 120);
    assert!(outcome.newly_sealed && !outcome.no_demand);
    assert_eq!(q.stats().queued_splits, 120);
    q.finish_demand();
    let again = q
        .offer_with(
            offer,
            |_| panic!("accepted input must not be decoded"),
            || Ok::<_, ()>(()),
        )
        .unwrap()
        .unwrap();
    assert_eq!(again.watermark, outcome.watermark);
    assert!(!again.newly_sealed && !again.no_demand);
    assert_eq!(again.enqueued, 0);
    assert_eq!(q.stats().dequeued_through, None);
}

#[test]
fn sealing_duplicates_requires_the_actual_prefix_and_never_decodes_them() {
    let q = accepted_through(100);
    assert_eq!(
        q.offer_splits(NODE, items(81..=99), true)
            .unwrap_err()
            .kind(),
        SplitQueueErrorKind::SequenceConflict
    );
    assert!(!q.no_more_splits());
    let at_end = SplitOffer::from_sequences(81..=100, true).unwrap();
    let ack = q
        .offer_with(at_end, |_| panic!("seal alone"), || Ok::<_, ()>(()))
        .unwrap()
        .unwrap();
    assert_eq!((ack.enqueued, ack.duplicates), (0, 20));
    assert!(ack.newly_sealed && ack.watermark.no_more_splits());
    assert_eq!(q.stats().queued_splits, 100);
    let q = accepted_through(100);
    let ack = q.offer_splits(NODE, vec![], true).unwrap();
    assert_eq!(ack.watermark.accepted_through().unwrap().get(), 100);
    assert!(ack.newly_sealed);
    assert!(!q.offer_splits(NODE, vec![], true).unwrap().newly_sealed);
    assert_eq!(
        q.offer_splits(NODE, items(101..=101), false)
            .unwrap_err()
            .kind(),
        SplitQueueErrorKind::AfterNoMoreSplits
    );
}

#[test]
fn missing_sequences_never_advance_the_queue() {
    let q = accepted_through(8);
    for ids in [[9, 11], [10, 11], [5, 7], [0, 1]] {
        let input = ids.map(|i| TestSplit::new(i, NODE, b"new"));
        let before = q.stats();
        assert_eq!(
            q.offer_splits(NODE, input.into(), true).unwrap_err().kind(),
            SplitQueueErrorKind::SequenceConflict
        );
        assert_eq!(q.stats(), before);
    }
}

#[test]
fn normal_early_stop_before_or_during_decode_reports_only_the_original_prefix() {
    for during in [false, true] {
        let q = accepted_through(100);
        if !during {
            q.finish_demand();
        }
        let offer = SplitOffer::from_sequences(81..=120, true).unwrap();
        let outcome = q
            .offer_with(
                offer,
                |skip| {
                    assert!(during);
                    assert_eq!(skip, 20);
                    q.finish_demand();
                    Ok::<_, ()>(items(101..=120))
                },
                || Ok(()),
            )
            .unwrap()
            .unwrap();
        assert_eq!(outcome.watermark.accepted_through().unwrap().get(), 100);
        assert!(outcome.no_demand && !outcome.watermark.no_more_splits());
        assert_eq!(outcome.enqueued, 0);
        let seal = q.offer_splits(NODE, vec![], true).unwrap();
        assert!(seal.no_demand && !seal.watermark.no_more_splits());
        let replay = q.offer_splits(NODE, items(81..=100), false).unwrap();
        assert!(!replay.no_demand);
    }
}

#[test]
fn an_original_stop_and_a_provider_failure_cannot_confirm_the_suffix() {
    let q = accepted_through(100);
    let before = q.stats();
    let offer = SplitOffer::from_sequences(81..=120, true).unwrap();
    assert_eq!(
        q.offer_with(offer, |_| Err("decoder"), || Ok(())).unwrap(),
        Err("decoder")
    );
    assert_eq!(q.stats(), before);
    q.close();
    q.finish_demand();
    assert_eq!(
        q.offer_splits(NODE, vec![], true).unwrap_err().kind(),
        SplitQueueErrorKind::Closed
    );
}

#[test]
fn owner_panic_before_decode_or_after_publication_never_exposes_a_partial_suffix() {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    for published in [false, true] {
        let queue = queue();
        let wake = counting_observer(&queue);
        let offer = SplitOffer::from_sequences(1..=3, true).unwrap();
        let failure = catch_unwind(AssertUnwindSafe(|| {
            let _reply = queue
                .offer_with(
                    offer,
                    |skip| {
                        assert_eq!(skip, 0);
                        let decoded = items(1..=3);
                        if !published {
                            panic!("decoder failed before returning the suffix");
                        }
                        Ok::<_, ()>(decoded)
                    },
                    || Ok(()),
                )
                .unwrap()
                .unwrap();
            panic!("caller failed before reporting the committed offer");
        }));
        assert!(failure.is_err());
        assert_eq!(queue.no_more_splits(), published);
        assert_eq!(queue.stats().max_accepted_sequence, published.then_some(3));
        assert_eq!(queue.stats().queued_splits, if published { 3 } else { 0 });
        assert_eq!(wake.load(Ordering::Acquire), usize::from(published));
        let reply = queue.offer_splits(NODE, items(1..=3), true).unwrap();
        assert_eq!(reply.enqueued, if published { 0 } else { 3 });
        assert_eq!(wake.load(Ordering::Acquire), 1);
        for id in 1..=3 {
            assert!(matches!(queue.poll(),SplitPoll::Ready(split) if split.sequence_id()==id));
        }
        assert!(matches!(queue.poll(), SplitPoll::Exhausted));
    }
}
