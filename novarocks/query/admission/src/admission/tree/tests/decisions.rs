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

//! Admission order is controlled by recording a decision separately from
//! removing its indexed entry. No sleeps or thread timing determine the winner.
use super::*;

#[test]
fn cancellation_remains_a_local_waiter_until_actual_removal() {
    let g = ("g", settings(1, 1));
    let child = [g, ("c", settings(1, 1))];
    for first in ["attach", "withdraw", "return"] {
        let q = scheduler();
        let mut a = submit(&q, &[g], 1);
        let mut b = submit(&q, &[g], 1);
        b.pending();
        assert!(b.place.record_cancel(CancellationReason::Requested, None).0);
        counts(&q, &[g], 1, 1);
        assert_eq!(b.place.observation().dequeued_at(), None);
        match first {
            "attach" => {
                reject(&q, &child, 1, AdmissionError::ParentHasWaiters);
                reject(&q, &[g], 1, full(1));
                assert!(!group(&q.0.queue.lock().unwrap(), &[g]).attached);
                b.place.withdraw_failed();
                counts(&q, &[g], 1, 0);
                let mut next = submit(&q, &[g], 1);
                next.pending();
                a.finish();
                next.finish();
            }
            "withdraw" => {
                b.place.withdraw_failed();
                let mut c = submit(&q, &child, 1);
                c.pending();
                counts(&q, &[g], 1, 1);
                counts(&q, &child, 0, 1);
                reject(&q, &[g], 1, AdmissionError::NonLeaf);
                a.finish();
                counts(&q, &child, 1, 0);
                counts(&q, &[g], 1, 0);
                c.finish();
            }
            _ => {
                a.finish();
                counts(&q, &[g], 0, 0);
            }
        }
        let removed = b.place.observation().dequeued_at().unwrap();
        b.place.withdraw_failed();
        assert_eq!(b.place.observation().dequeued_at(), Some(removed));
        assert_eq!(b.place.observation().granted_at(), None);
        assert_eq!(b.count.get(), 0);
        assert!(matches!(
            b.poll(),
            Poll::Ready(Err(AdmissionError::Cancelled(
                CancellationReason::Requested
            )))
        ));
        counts(&q, &[g], 0, 0);
    }
}

#[test]
fn sibling_can_use_ancestor_queue_space_only_after_unlink() {
    let q = scheduler();
    let g = ("g", settings(1, 1));
    let a = [g, ("a", settings(1, 2))];
    let b = [g, ("b", settings(1, 2))];
    let mut running = submit(&q, &a, 1);
    let first = submit(&q, &a, 1);
    let kill = CancellationReason::ExplicitKill {
        requester_session: 9,
    };
    assert!(first.place.record_cancel(kill.clone(), None).0);
    let cancelled = q.statement();
    assert!(cancelled.record_cancel(kill.clone(), None).0);
    assert_eq!(
        cancelled
            .submit(Binding::new(&b).schedule(1), None, idle_usage())
            .err(),
        Some(AdmissionError::Cancelled(kill.clone()))
    );
    assert!(cancelled.observation().group().is_none());
    let full_first = reject(&q, &b, 1, full(1));
    let original = full_first.outcome();
    assert_eq!(full_first.record_cancel(kill, None), (false, original));
    counts(&q, &[g], 1, 1);
    counts(&q, &a, 1, 1);
    counts(&q, &b, 0, 0);
    first.place.withdraw_failed();
    counts(&q, &[g], 1, 0);
    let mut next = submit(&q, &b, 1);
    first.place.withdraw_failed();
    counts(&q, &[g], 1, 1);
    counts(&q, &b, 0, 1);
    running.finish();
    next.finish();
    counts(&q, &[g], 0, 0);
}

#[test]
fn selected_cancellation_rotates_but_direct_withdrawal_preserves_the_turn() {
    for withdraw in [true, false] {
        let q = scheduler();
        let g = ("g", settings(1, 3));
        let a = [g, ("a", settings(2, 2))];
        let b = [g, ("b", settings(1, 1))];
        let mut c1 = submit(&q, &[g, ("c", settings(1, 1))], 1);
        let a1 = submit(&q, &a, 1);
        let mut a2 = submit(&q, &a, 9);
        let mut b1 = submit(&q, &b, 1);
        assert!(
            a1.place
                .record_cancel(CancellationReason::Requested, None)
                .0
        );
        counts(&q, &[g], 1, 3);
        if withdraw {
            a1.place.withdraw_failed();
            counts(&q, &[g], 1, 2);
        }
        c1.finish();
        let removed = a1.place.observation().dequeued_at().unwrap();
        a1.place.withdraw_failed();
        assert_eq!(a1.place.observation().dequeued_at(), Some(removed));
        assert_eq!(a1.place.observation().granted_at(), None);
        assert_eq!(a1.count.get(), 0);
        assert_eq!(a2.place.is_granted(), withdraw);
        assert_eq!(b1.place.is_granted(), !withdraw);
        counts(&q, &[g], 1, 1);
        if withdraw {
            a2.finish();
            b1.finish();
        } else {
            b1.finish();
            a2.finish();
        }
        counts(&q, &[g], 0, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn one_return_checks_a_fresh_time_for_each_waiter_and_charges_only_the_grant() {
    let q = scheduler();
    let g = [("g", settings(1, 3))];
    let mut held = submit(&q, &g, 1);
    let position = held.claim();
    let mut a1 = submit(&q, &g, 1);
    let mut a2 = submit(&q, &g, 1);
    let mut a3 = submit(&q, &g, 1);
    let at = |ms| Instant::now() + Duration::from_millis(ms);
    let cut = at(0);
    let deadline = at(2);
    let checks = [at(1), at(3), at(4)];
    a2.place.bind_deadline(Some(deadline));
    assert!(
        a1.place
            .record_cancel(CancellationReason::Requested, Some(cut))
            .0
    );
    counts(&q, &g, 1, 3);
    let mut timeline = vec![];
    let sample = held.place.claimed_sample().unwrap();
    q.update(|queue, pending| {
        let root = held.place.return_claimed(queue, pending, sample).unwrap();
        QueryAdmission::advance(
            queue,
            root,
            pending,
            crate::admission::uniform_draw,
            |queue| {
                let node = group(queue, &g);
                timeline.push((node.usage.running, node.queued));
                checks[timeline.len() - 1]
            },
        );
    });
    drop(position);
    assert_eq!(timeline, [(0, 3), (0, 2), (0, 1)]);
    counts(&q, &g, 1, 0);
    for (entry, reason, decided_at, removed) in [
        (&mut a1, CancellationReason::Requested, cut, checks[0]),
        (
            &mut a2,
            CancellationReason::DeadlineExceeded,
            deadline,
            checks[1],
        ),
    ] {
        let error = AdmissionError::Cancelled(reason);
        assert_eq!(
            entry.place.outcome(),
            DecisionOutcome::Failed(error.clone(), decided_at)
        );
        let snapshot = entry.place.observation().snapshot();
        assert_eq!(snapshot.rejection(), Some((&error, decided_at)));
        assert_eq!(snapshot.dequeued_at(), Some(removed));
        assert_eq!(snapshot.wait_duration(checks[2]), removed - cut);
        assert_eq!(snapshot.granted_at(), None);
        assert_eq!(entry.count.get(), 0);
        assert!(matches!(entry.poll(), Poll::Ready(Err(actual)) if actual == error));
    }
    assert_eq!(a3.place.observation().dequeued_at(), Some(checks[2]));
    assert_eq!(a3.place.observation().granted_at(), Some(checks[2]));
    assert_eq!(a3.count.get(), 1);
    tokio::time::advance(Duration::from_millis(5)).await;
    a3.finish();
    counts(&q, &g, 0, 0);
}

#[test]
fn a_claimed_run_keeps_its_ancestors_until_settlement_even_after_failure() {
    for counted in [true, false] {
        let q = scheduler();
        let g = ("g", settings(1, 2));
        let path = [g, ("leaf", settings(1, 2))];
        let place = q.statement();
        let count = PositionCount::default();
        let mut claim = place
            .submit(
                Binding::new(&path).schedule(1),
                counted.then(|| count.clone()),
                idle_usage(),
            )
            .unwrap();
        let Poll::Ready(Ok(position)) =
            Pin::new(&mut claim).poll(&mut Context::from_waker(Waker::noop()))
        else {
            panic!("expected grant");
        };
        assert_eq!(position.is_some(), counted);
        let mut next = submit(&q, &path, 1);
        assert!(
            place
                .record_cancel(CancellationReason::ClientDisconnected, None)
                .0
        );
        place.withdraw_failed();
        counts(&q, &[g], 1, 1);
        counts(&q, &path, 1, 1);
        assert!(place.settle());
        assert!(!place.settle());
        assert_eq!(count.get(), usize::from(counted));
        drop(position);
        assert_eq!(count.get(), 0);
        counts(&q, &path, 1, 0);
        next.finish();
        counts(&q, &[g], 0, 0);
    }
}

#[tokio::test(start_paused = true)]
async fn original_clock_includes_dispatch_and_stops_on_first_outcome() {
    use std::time::Duration;
    use tokio::time::{Instant, advance};
    let seconds = Duration::from_secs;
    for cancel in [false, true] {
        let q = scheduler();
        let path = [("batch", settings(1, 1))];
        let mut first = submit(&q, &path, 1);
        let mut next = submit(&q, &path, 1);
        let events = next.place.observation();
        advance(seconds(5)).await;
        first.finish();
        advance(seconds(1)).await;
        let pending = events.snapshot();
        assert!(pending.granted_at().is_some());
        assert_eq!(pending.claimed_at(), None);
        assert_eq!(pending.queued_duration(Instant::now()), seconds(6));
        assert_eq!(pending.wait_duration(Instant::now()), seconds(5));
        if cancel {
            assert!(
                next.place
                    .record_cancel(CancellationReason::Requested, None)
                    .0
            );
        }
        advance(seconds(1)).await;
        if cancel {
            assert!(matches!(next.poll(), Poll::Ready(Err(_))));
        } else {
            next.finish();
        }
        advance(seconds(2)).await;
        let done = events.snapshot();
        assert_eq!(done.claimed_at().is_some(), !cancel);
        assert_eq!(
            done.queued_duration(Instant::now()),
            seconds(if cancel { 6 } else { 7 })
        );
        assert_eq!(done.wait_duration(Instant::now()), seconds(5));
    }
}

#[tokio::test(start_paused = true)]
async fn expiry_freezes_dispatch_before_actual_removal() {
    use std::time::Duration;
    use tokio::time::{Instant, advance};
    let seconds = Duration::from_secs;
    let q = scheduler();
    let path = [("batch", settings(1, 1))];
    let mut first = submit(&q, &path, 1);
    let next = q.statement();
    next.bind_deadline(Some(Instant::now() + seconds(5)));
    let claim = next
        .submit(Binding::new(&path).schedule(1), None, idle_usage())
        .unwrap();
    let events = next.observation();
    advance(seconds(6)).await;
    assert_eq!(
        events.snapshot().queued_duration(Instant::now()),
        seconds(5)
    );
    assert_eq!(events.wait_duration(Instant::now()), seconds(6));
    advance(seconds(1)).await;
    first.finish();
    assert!(claim.await.is_err());
    assert_eq!(
        events.snapshot().queued_duration(Instant::now()),
        seconds(5)
    );
    assert_eq!(events.wait_duration(Instant::now()), seconds(7));
}
