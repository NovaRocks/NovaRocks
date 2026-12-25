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

//! Which target a split goes to, and when a target counts as full.
//!
//! Splits are written as `(weight, bytes)`; the bytes double as their name.
use super::fixtures::*;

/// One split of this weight fills a window on its own.
const FULL: u64 = 256 * STANDARD;

#[test]
fn a_target_that_reports_no_progress_stops_receiving_new_splits() {
    let mut bench = Bench::new(3);
    bench.give(1, &[1, 2, 3, 4, 5, 6].map(|id| (STANDARD, id)), false);
    bench.settle();
    bench.port.dequeue(1, 1, 2);
    bench.port.dequeue(2, 1, 2);
    bench.give(1, &[7, 8, 9, 10].map(|id| (STANDARD, id)), false);
    bench.settle();
    assert_eq!(bench.port.received(0, 1), [1, 4]);
    assert_eq!(bench.port.received(1, 1), [2, 5, 7, 9]);
    assert_eq!(bench.port.received(2, 1), [3, 6, 8, 10]);
}

#[test]
fn splits_arriving_one_at_a_time_rotate_over_idle_targets() {
    let mut bench = Bench::new(3);
    for id in 1..=6 {
        bench.give(1, &[(STANDARD, id)], false);
        bench.settle();
        bench
            .port
            .dequeue((id as usize - 1) % 3, 1, (id - 1) / 3 + 1);
    }
    assert_eq!(bench.port.received(0, 1), [1, 4]);
    assert_eq!(bench.port.received(1, 1), [2, 5]);
    assert_eq!(bench.port.received(2, 1), [3, 6]);
}

#[test]
fn a_lone_split_lands_by_query_and_stays_put_for_the_same_query() {
    let landing = |low| {
        let mut bench = Bench::with(query(low), 3, 8, 64 << 20);
        bench.give(1, &[(STANDARD, 1)], false);
        bench.settle();
        (0..3)
            .find(|index| !bench.port.sent(*index).is_empty())
            .unwrap()
    };
    let expected = [2, 1, 1, 2, 2, 1];
    assert_eq!([1, 2, 3, 4, 5, 6].map(landing), expected);
    assert_eq!([1, 2, 3, 4, 5, 6].map(landing), expected);
}

#[test]
fn the_heavier_split_counts_for_more() {
    let mut bench = Bench::new(2);
    bench.give(
        1,
        &[(300, 1), (100, 2), (100, 3), (100, 4), (100, 5)],
        false,
    );
    bench.settle();
    // After the fourth split both hold 300, and the turn is back at the first.
    assert_eq!(bench.port.received(0, 1), [1, 5]);
    assert_eq!(bench.port.received(1, 1), [2, 3, 4]);
}

#[test]
fn full_windows_leave_the_rest_with_the_scan_until_one_target_dequeues() {
    let mut bench = Bench::new(3);
    bench.give(1, &[1, 2, 3, 4].map(|id| (FULL, id)), false);
    bench.settle();
    assert_eq!(bench.suffix(1), 1);
    // Every receipt has arrived. A receipt is not a dequeue.
    assert!(!bench.scheduler.drive_delivery().unwrap());
    bench.port.dequeue(1, 1, 1);
    bench.settle();
    assert_eq!(bench.suffix(1), 0);
    assert_eq!(bench.port.received(0, 1), [1]);
    assert_eq!(bench.port.received(1, 1), [2, 4]);
    assert_eq!(bench.port.received(2, 1), [3]);
}

#[test]
fn small_files_are_limited_by_weight_rather_than_by_count() {
    let mut bench = Bench::new(1);
    let small: Vec<_> = (1..=5_121).map(|id| (STANDARD / 20, id)).collect();
    bench.give(1, &small, false);
    bench.settle();
    assert_eq!(bench.port.received(0, 1).len(), 5_120);
    assert_eq!(bench.suffix(1), 1);
}

#[test]
fn a_split_larger_than_the_byte_window_enters_a_queue_with_room() {
    let mut bench = Bench::new(1);
    bench.port.dequeue(0, 1, 9);
    bench.give(
        1,
        &[60 * MIB, 70 * MIB, 1].map(|bytes| (STANDARD, bytes)),
        false,
    );
    bench.settle();
    let first = sent(1, &[10, 11], &[60 * MIB, 70 * MIB], false);
    assert_eq!(bench.port.sent(0), std::slice::from_ref(&first));
    // The large one alone still fills the window.
    bench.port.dequeue(0, 1, 10);
    bench.settle();
    assert_eq!(bench.port.sent(0), std::slice::from_ref(&first));
    assert_eq!(bench.suffix(1), 1);
    // No target needs the scan any more, so its suffix goes nowhere.
    bench.port.queue(0, 1, |queue| queue.closed = true);
    bench.settle();
    assert_eq!(bench.suffix(1), 0);
    assert!(!bench.scheduler.delivery_in_progress());
    assert_eq!(bench.port.sent(0), [first]);
}

#[test]
fn a_target_that_is_not_installed_still_gets_its_share() {
    let mut bench = Bench::new(3);
    let late = bench.port.uninstall(0);
    bench.give(1, &[1, 2, 3, 4, 5, 6].map(|id| (STANDARD, id)), true);
    bench.settle();
    assert!(bench.port.sent(0).is_empty());
    assert_eq!(bench.port.sent(1), [sent(1, &[1, 2], &[2, 5], true)]);
    assert_eq!(bench.port.sent(2), [sent(1, &[1, 2], &[3, 6], true)]);
    bench.port.install(0, late);
    bench.settle();
    assert_eq!(bench.port.sent(0), [sent(1, &[1, 2], &[1, 4], true)]);
    assert!(bench.scheduler.is_terminal_for(scan(1)));
}

#[test]
fn a_receipt_keeps_the_window_occupied_and_a_dequeue_frees_it() {
    let mut bench = Bench::new(1);
    bench.give(1, &[30 * MIB; 4].map(|bytes| (STANDARD, bytes)), true);
    bench.settle();
    let first = sent(1, &[1, 2, 3], &[30 * MIB; 3], false);
    assert_eq!(bench.port.sent(0), std::slice::from_ref(&first));
    // The other scan of the same task has its own window.
    bench.give(2, &[(STANDARD, 1)], true);
    bench.settle();
    let other = sent(2, &[1], &[1], true);
    assert_eq!(bench.port.sent(0), [first.clone(), other.clone()]);
    assert!(bench.scheduler.is_terminal_for(scan(2)));
    assert!(!bench.scheduler.is_terminal_for(scan(1)));
    // Reported received, but still queued.
    bench
        .port
        .queue(0, 1, |queue| queue.received_through = Some(3));
    bench.settle();
    assert_eq!(bench.port.sent(0).len(), 2);
    bench.port.dequeue(0, 1, 1);
    bench.settle();
    assert_eq!(
        bench.port.sent(0),
        [first, other, sent(1, &[4], &[30 * MIB], true)]
    );
    assert!(bench.scheduler.is_terminal_for(scan(1)));
}

#[test]
fn progress_counts_once_whether_it_precedes_or_follows_the_receipt() {
    for progress_first in [true, false] {
        let mut bench = Bench::new(2);
        bench.port.hold(0);
        bench.give(1, &[1, 2, 3, 4].map(|id| (STANDARD, id)), false);
        bench.settle();
        if progress_first {
            bench.port.dequeue(0, 1, 2);
        } else {
            bench.port.release(0);
        }
        bench.settle();
        if progress_first {
            bench.port.release(0);
        } else {
            bench.port.dequeue(0, 1, 2);
        }
        bench.settle();
        // The first target is empty and the second still holds two.
        bench.give(1, &[5, 6].map(|id| (STANDARD, id)), false);
        bench.settle();
        assert_eq!(bench.port.received(0, 1), [1, 3, 5, 6]);
        assert_eq!(bench.port.received(1, 1), [2, 4]);
    }
}

#[test]
fn a_scan_that_leaves_a_target_gives_its_weight_back_to_the_task() {
    let mut bench = Bench::new(2);
    bench.give(1, &[(300, 1), (100, 2)], false);
    bench.give(2, &[(100, 3)], false);
    bench.settle();
    // The other scan's 300 kept this one away from the first target.
    assert_eq!(bench.port.received(1, 2), [3]);
    bench.port.queue(0, 1, |queue| queue.closed = true);
    bench.give(2, &[(100, 4), (100, 5)], false);
    bench.settle();
    assert_eq!(bench.port.received(0, 2), [4, 5]);
    assert_eq!(bench.port.received(1, 2), [3]);
}
