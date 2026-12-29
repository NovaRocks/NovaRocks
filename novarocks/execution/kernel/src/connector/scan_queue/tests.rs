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
fn a_group_dequeue_commits_progress_before_notifying_outside_admission() {
    let queue = queue();
    queue
        .offer_splits(NODE, vec![TestSplit::new(1, NODE, b"abc")], true)
        .unwrap();
    let lock = Arc::new(Mutex::new(()));
    let admission = Arc::clone(&lock);
    let observed = counting_observer(&queue);
    let _subscription = queue.observable().subscribe(Arc::new(move || {
        assert!(admission.try_lock().is_ok(), "dequeue re-entered admission");
    }));
    let guard = lock.lock().unwrap();
    let (next, notification) = queue.poll_deferred();
    assert!(matches!(next, SplitPoll::Ready(_)));
    assert_eq!(queue.stats().dequeued_through, Some(1));
    assert_eq!(queue.stats().queued_bytes, 0);
    assert_eq!(observed.load(Ordering::Acquire), 0);
    drop(guard);
    drop(notification);
    assert_eq!(observed.load(Ordering::Acquire), 1);
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
    assert_eq!(observed.load(Ordering::Acquire), 1);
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
    assert_eq!(duplicate.duplicates, 1);
    assert!(duplicate.enqueued == 0);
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
        .offer_with(
            SplitOffer::from_sequences(1..100, true).unwrap(),
            |skip| {
                Ok((1..100)
                    .skip(skip)
                    .map(|id| TestSplit::new(id, NODE, b"b"))
                    .collect())
            },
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
