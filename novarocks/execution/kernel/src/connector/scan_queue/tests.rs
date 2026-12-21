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

// Inspect queue accounting and FIFO consumption under the queue lock.
use std::sync::atomic::AtomicUsize;

use novarocks_execution_types::{AttemptId, QueryId};

use super::*;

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

fn attempt_key(attempt: u64) -> SplitQueueKey {
    SplitQueueKey::new(
        QueryExecutionId::new(
            QueryId::new(1, 2),
            AttemptId::new(attempt).expect("attempt"),
        )
        .expect("execution id"),
        UniqueId::new(3, 4),
    )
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
    assert!(outcome.enqueued.is_empty());
    assert!(outcome.duplicate_sequences.is_empty());
    assert_eq!(outcome.max_accepted_sequence, None);
    assert!(outcome.no_more_splits);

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
    assert_eq!(first.enqueued, vec![1, 2]);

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
    assert!(duplicate.enqueued.is_empty());
    assert_eq!(duplicate.duplicate_sequences, vec![1, 2]);
    assert_eq!(duplicate.max_accepted_sequence, Some(2));
    assert_eq!(queue.stats().queued_splits, 2);
    assert_eq!(queue.stats().duplicate_splits_skipped, 2);
}

#[test]
fn sequence_preflight_classifies_duplicates_without_mutating_the_queue() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"one")], false)
        .expect("first offer");

    let preflight = queue
        .preflight_sequences(
            NODE,
            &[
                SplitSequenceEvidence::new(1, NODE),
                SplitSequenceEvidence::new(2, NODE),
            ],
        )
        .expect("duplicate and new tail are admissible");
    assert_eq!(preflight.duplicate_sequences(), &[1]);
    assert_eq!(preflight.new_sequences(), &[2]);
    assert_eq!(queue.stats().queued_splits, 1);
    assert_eq!(queue.stats().duplicate_splits_skipped, 0);
    queue.record_preflight_duplicate_splits(preflight.duplicate_sequences().len());
    assert_eq!(queue.stats().duplicate_splits_skipped, 1);
}

#[test]
fn sequence_preflight_treats_a_watermark_hole_as_a_duplicate() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(5, NODE, b"five")], false)
        .expect("first offer");

    let preflight = queue
        .preflight_sequences(
            NODE,
            &[
                SplitSequenceEvidence::new(3, NODE),
                SplitSequenceEvidence::new(6, NODE),
            ],
        )
        .expect("watermark hole is duplicate and tail is new");
    assert_eq!(preflight.duplicate_sequences(), &[3]);
    assert_eq!(preflight.new_sequences(), &[6]);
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
    assert_eq!(outcome.duplicate_sequences, vec![1]);
    assert_eq!(outcome.enqueued, vec![2]);
}

#[test]
fn a_sequence_below_the_watermark_is_a_duplicate_even_when_never_queued() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(5, NODE, b"a")], false)
        .expect("first offer");
    let outcome = queue
        .offer_splits(NODE, vec![TestSplit::new(3, NODE, b"hole")], false)
        .expect("sequence below the watermark is duplicate");
    assert_eq!(outcome.duplicate_sequences, vec![3]);
    assert!(outcome.enqueued.is_empty());
    assert_eq!(queue.stats().queued_splits, 1);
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

#[cfg(novarocks_dev_controls)]
#[test]
fn reserved_consumption_keeps_original_input_for_live_duplicate_then_wakes_once() {
    let queue = queue();
    let gate = queue.reserve_test_consumption_gate().unwrap();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"abc")], true)
        .unwrap();
    let wake = counting_observer(&queue);
    let before = queue.stats();
    // Both ordinary and speculative callers use this same poll seam.
    assert!(matches!(queue.poll(), SplitPoll::Blocked));
    assert!(matches!(queue.poll(), SplitPoll::Blocked));
    assert_eq!(queue.stats().queued_splits, 1);
    assert_eq!(queue.stats().queued_bytes, before.queued_bytes);
    let duplicate = queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"ignored")], true)
        .unwrap();
    assert_eq!(duplicate.duplicate_sequences, vec![1]);
    assert!(duplicate.enqueued.is_empty());
    assert_eq!(queue.stats().duplicate_splits_skipped, 1);
    assert!(matches!(queue.poll(), SplitPoll::Blocked));
    gate.release();
    gate.release();
    assert_eq!(wake.load(Ordering::Acquire), 1);
    let SplitPoll::Ready(original) = queue.poll() else {
        panic!("original input is released once");
    };
    assert_eq!(original.retained_size_in_bytes(), 3);
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
    assert!(!queue.is_closed());
}

#[cfg(novarocks_dev_controls)]
#[test]
fn consumption_gate_cannot_delay_close_or_reopen_closed_input() {
    let queue = queue();
    let gate = queue.reserve_test_consumption_gate().unwrap();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .unwrap();
    queue.close();
    assert!(!gate.is_held());
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
    assert!(queue.reserve_test_consumption_gate().is_err());
    assert_eq!(queue.stats().queued_splits, 0);
    gate.release();
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
}

#[cfg(novarocks_dev_controls)]
#[test]
fn a_reservation_precedes_enqueue_even_when_the_consumer_is_already_polling() {
    let queue = queue();
    let gate = queue.reserve_test_consumption_gate().unwrap();
    let ready = Arc::new(std::sync::Barrier::new(2));
    let consumer = {
        let queue = Arc::clone(&queue);
        let ready = Arc::clone(&ready);
        std::thread::spawn(move || {
            ready.wait();
            for _ in 0..100 {
                assert!(matches!(queue.poll(), SplitPoll::Blocked));
            }
        })
    };
    ready.wait();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .unwrap();
    consumer.join().unwrap();
    assert_eq!(queue.stats().queued_splits, 1);
    gate.release();
    assert!(matches!(queue.poll(), SplitPoll::Ready(_)));
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
}

#[test]
fn no_more_splits_is_idempotent_and_terminal_retransmission_is_a_duplicate() {
    let queue = queue();
    let first = queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .expect("terminal batch");
    assert!(first.no_more_splits);

    let woken = counting_observer(&queue);
    // Retransmitting the terminal batch stays legal and changes nothing,
    // even if its payload differs: the watermark is the acknowledgement.
    let again = queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"rewritten")], true)
        .expect("terminal batch retransmission");
    assert!(again.no_more_splits);
    assert!(again.enqueued.is_empty());
    assert_eq!(again.duplicate_sequences, vec![1]);
    assert_eq!(woken.load(Ordering::Acquire), 0);

    // A bare repeated marker is equally idempotent.
    let bare = queue
        .offer_splits(NODE, Vec::new(), true)
        .expect("bare terminal marker retransmission");
    assert!(bare.no_more_splits);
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
        vec![1]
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
        queue.offer_splits(NODE, vec![item(0, 60)], false).unwrap();
        let batch = || {
            std::iter::once(item(0, 60))
                .chain(
                    sizes
                        .iter()
                        .enumerate()
                        .map(|(i, &size)| item(7 + i as u64, size)),
                )
                .collect()
        };
        queue.offer_splits(NODE, batch(), false).unwrap();
        let full = queue.progress(node);
        assert_eq!(full.queued_bytes, (60 + sizes.iter().sum::<u64>()) * MIB);
        assert_eq!(full.queued_items, sizes.len() as u64 + 1);
        assert_eq!(full.received_through, Some(6 + sizes.len() as u64));
        assert_eq!(full.dequeued_through, None);
        queue.offer_splits(NODE, batch(), false).unwrap();
        queue.offer_splits(NODE, vec![], true).unwrap();
        assert_eq!(queue.progress(node), full);
        assert!(matches!(queue.poll(), SplitPoll::Ready(_)));
        assert_eq!(queue.progress(node).dequeued_through, Some(0));
        queue.close();
        let closed = queue.progress(node);
        assert!(closed.closed);
        assert_eq!(closed.dequeued_through, Some(0));
        assert_eq!(closed.received_through, full.received_through);
        assert_eq!((closed.queued_items, closed.queued_bytes), (0, 0));
    }
}

#[test]
fn two_attempts_are_isolated() {
    let registry: SplitQueueRegistry<TestSplit> = SplitQueueRegistry::new();
    let first = registry.open_attempt(
        attempt_key(1),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    let second = registry.open_attempt(
        attempt_key(2),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    assert!(!Arc::ptr_eq(&first, &second));
    assert_eq!(registry.len(), 2);

    first
        .queue(NODE)
        .unwrap()
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], true)
        .expect("first attempt");
    // Sequence watermarks are per attempt, so each attempt starts with a
    // fresh sequence space.
    second
        .queue(NODE)
        .unwrap()
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"different")], false)
        .expect("second attempt has a fresh sequence space");
    assert!(first.queue(NODE).unwrap().no_more_splits());
    assert!(!second.queue(NODE).unwrap().no_more_splits());

    // Closing one attempt leaves the other untouched, and the closed handle
    // can never be revived.
    assert!(registry.close_attempt(attempt_key(1)));
    assert!(!registry.close_attempt(attempt_key(1)));
    assert!(first.is_closed());
    assert!(first.queue(NODE).unwrap().is_closed());
    assert!(!second.is_closed());
    assert!(!second.queue(NODE).unwrap().is_closed());
    assert_eq!(registry.len(), 1);
    assert!(registry.attempt(attempt_key(1)).is_none());

    // Reopening the key allocates a fresh, empty attempt rather than
    // resurrecting the closed one.
    let reopened = registry.open_attempt(
        attempt_key(1),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    assert!(!Arc::ptr_eq(&reopened, &first));
    assert!(!reopened.is_closed());
    assert_eq!(
        reopened.queue(NODE).unwrap().stats(),
        SplitQueueStats::default()
    );
}

#[test]
fn closing_an_execution_releases_all_of_its_attempts_only() {
    let registry: SplitQueueRegistry<TestSplit> = SplitQueueRegistry::new();
    let execution_id = attempt_key(1).execution_id();
    let first = registry.open_attempt(
        attempt_key(1),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    let sibling = registry.open_attempt(
        SplitQueueKey::new(execution_id, UniqueId::new(3, 5)),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    let other = registry.open_attempt(
        attempt_key(2),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );

    assert_eq!(registry.close_execution(execution_id), 2);
    assert!(first.is_closed());
    assert!(sibling.is_closed());
    assert!(!other.is_closed());
    assert_eq!(registry.len(), 1);
}

#[test]
fn one_attempt_keeps_one_queue_per_plan_node() {
    let registry: SplitQueueRegistry<TestSplit> = SplitQueueRegistry::new();
    let attempt = registry.open_attempt(
        attempt_key(1),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    assert!(Arc::ptr_eq(
        &attempt.queue(NODE).unwrap(),
        &attempt.queue(NODE).unwrap()
    ));
    assert!(attempt.queue(NODE + 2).is_none());
    let other = attempt.queue(NODE + 1).unwrap();
    assert_eq!(other.plan_node_id(), NODE + 1);
    assert_eq!(
        attempt.queues().map(|(node, _)| node).collect::<Vec<_>>(),
        vec![NODE, NODE + 1]
    );

    // Reopening a live attempt is idempotent: the same key keeps the same
    // queues, so a second registration never resets a running scan.
    let again = registry.open_attempt(
        attempt_key(1),
        SplitQueueConfig::default(),
        [NODE, NODE + 1],
    );
    assert!(Arc::ptr_eq(&attempt, &again));
    assert_eq!(registry.len(), 1);
}

#[test]
fn closing_an_attempt_closes_every_plan_node_queue_once() {
    let registry: SplitQueueRegistry<TestSplit> = SplitQueueRegistry::new();
    let attempt = registry.open_attempt(attempt_key(9), SplitQueueConfig::default(), [1, 2]);
    let first = attempt.queue(1).unwrap();
    let second = attempt.queue(2).unwrap();
    let first_woken = counting_observer(&first);
    let second_woken = counting_observer(&second);

    attempt.close();
    attempt.close();
    assert_eq!(first_woken.load(Ordering::Acquire), 1);
    assert_eq!(second_woken.load(Ordering::Acquire), 1);
    assert!(first.is_closed());
    assert!(second.is_closed());

    assert!(attempt.queue(3).is_none());
    assert!(Arc::ptr_eq(&first, &attempt.queue(1).unwrap()));
    assert!(matches!(first.poll(), SplitPoll::Exhausted));
}

#[test]
fn publication_refusal_after_reservation_keeps_the_open_queue_and_original_watermark() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"a")], false)
        .unwrap();
    let notified = counting_observer(&queue);
    let before = queue.stats();
    let rejection = queue
        .offer_splits_checked(
            NODE,
            (1..100).map(|id| TestSplit::new(id, NODE, b"b")).collect(),
            true,
            || Err("original control cause"),
        )
        .unwrap()
        .unwrap_err();
    assert_eq!(rejection, "original control cause");
    assert_eq!(queue.stats(), before);
    assert!(!queue.no_more_splits());
    assert_eq!(notified.load(Ordering::Acquire), 0);
    queue
        .offer_splits(NODE, vec![TestSplit::new(2, NODE, b"b")], true)
        .unwrap();
    assert_eq!(queue.stats().max_accepted_sequence, Some(2));
}
