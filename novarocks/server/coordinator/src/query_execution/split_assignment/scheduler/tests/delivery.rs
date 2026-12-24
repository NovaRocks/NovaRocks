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

//! What each target is sent, when it is sealed and how it leaves.
use super::super::*;
use super::fixtures::*;

#[test]
fn a_withheld_receipt_delays_only_its_own_target() {
    let mut bench = Bench::new(3);
    bench.port.hold(0);
    bench.give(1, &[1, 2, 3].map(|id| (STANDARD, id)), false);
    bench.settle();
    bench.give(1, &[4, 5, 6].map(|id| (STANDARD, id)), true);
    bench.settle();
    assert_eq!(bench.port.sent(0), [sent(1, &[1], &[1], false)]);
    for (target, sizes) in [(1, [2, 5]), (2, [3, 6])] {
        assert_eq!(
            bench.port.sent(target),
            [
                sent(1, &[1], &sizes[..1], false),
                sent(1, &[2], &sizes[1..], true)
            ]
        );
    }
    assert!(!bench.scheduler.is_terminal_for(scan(1)));
    bench.port.release(0);
    bench.settle();
    // What was placed on the slow target never moved elsewhere.
    assert_eq!(
        bench.port.sent(0),
        [sent(1, &[1], &[1], false), sent(1, &[2], &[4], true)]
    );
    assert!(bench.scheduler.is_terminal_for(scan(1)));
}

#[test]
fn one_round_puts_an_even_share_in_flight_to_every_target() {
    let mut bench = Bench::new(3);
    (0..3).for_each(|target| bench.port.hold(target));
    bench.give(1, &[1, 2, 3, 4, 5, 6, 7].map(|id| (STANDARD, id)), false);
    assert!(bench.scheduler.drive_delivery().unwrap());
    assert_eq!(bench.port.sent(0), [sent(1, &[1, 2, 3], &[1, 4, 7], false)]);
    assert_eq!(bench.port.sent(1), [sent(1, &[1, 2], &[2, 5], false)]);
    assert_eq!(bench.port.sent(2), [sent(1, &[1, 2], &[3, 6], false)]);
    // Nothing changed since, so another round must not claim progress.
    assert!(!bench.scheduler.drive_delivery().unwrap());
    assert!(bench.scheduler.delivery_in_progress());
}

#[test]
fn a_target_with_nothing_pending_is_sealed_even_with_a_full_window() {
    let mut bench = Bench::new(3);
    bench.give(1, &[(256 * STANDARD, 1)], false);
    bench.settle();
    assert!(!bench.scheduler.delivery_in_progress());
    bench.give(1, &[], true);
    bench.settle();
    assert_eq!(
        bench.port.sent(0),
        [sent(1, &[1], &[1], false), sent(1, &[], &[], true)]
    );
    for target in [1, 2] {
        assert_eq!(bench.port.sent(target), [sent(1, &[], &[], true)]);
    }
    assert!(bench.scheduler.is_terminal_for(scan(1)));
}

#[test]
fn a_message_too_small_for_every_split_is_sent_in_ordered_parts() {
    let mut bench = Bench::with(query(2), 1, 6 << 20, 16 << 20);
    bench.port.hold(0);
    bench.give(1, &[1, 2, 3].map(|id| (STANDARD, id)), true);
    bench.settle();
    let first = sent(1, &[1, 2], &[1, 2], false);
    assert_eq!(bench.port.sent(0), std::slice::from_ref(&first));
    bench.port.release(0);
    assert!(bench.scheduler.drive_delivery().unwrap());
    bench.port.hold(0);
    // Reported received, but the terminal receipt is still missing.
    bench
        .port
        .queue(0, 1, |queue| queue.received_through = Some(3));
    bench.settle();
    assert_eq!(bench.port.sent(0), [first, sent(1, &[3], &[3], true)]);
    assert!(!bench.scheduler.is_terminal_for(scan(1)));
    bench.port.release(0);
    bench.settle();
    assert!(bench.scheduler.is_terminal_for(scan(1)));
    assert_eq!(bench.port.sent(0).len(), 2);
}

#[test]
fn a_split_that_no_message_can_carry_fails_before_any_request() {
    let mut bench = Bench::with(query(2), 1, 1024, 1024);
    bench.give(1, &[(STANDARD, 1)], true);
    assert!(matches!(
        bench.scheduler.drive_delivery(),
        Err(SplitAssignmentSchedulerError::Codec(_))
    ));
    assert!(bench.port.sent(0).is_empty());
}

#[test]
fn the_seal_goes_alone_when_the_last_message_is_full() {
    let mut bench = Bench::with(query(2), 1, 200, 64 << 20);
    let only = Split::new(bench.splits.split(STANDARD, 64 * MIB));
    bench.port.change(0, |progress| {
        progress.operation_limit = quote_target(
            progress.task,
            progress.queues[0].plan_node_id,
            progress.operation_limit,
            progress.update_wait,
            std::iter::once(
                bench
                    .splits
                    .encoder()
                    .encode_scheduled_split(1, 1, only.split()),
            ),
            false,
        )
        .unwrap()
        .operation_bytes;
    });
    bench.give(1, &[(STANDARD, 64 * MIB)], true);
    bench.settle();
    assert_eq!(
        bench.port.sent(0),
        [sent(1, &[1], &[64 * MIB], false), sent(1, &[], &[], true)]
    );

    let mut bench = Bench::with(query(2), 1, 49 << 20, 64 << 20);
    bench.give(1, &[(STANDARD, 49 * MIB)], true);
    bench.settle();
    assert_eq!(bench.port.sent(0), [sent(1, &[1], &[49 * MIB], true)]);
}

#[test]
fn a_rejected_sequence_gap_is_reported_as_the_backend_stated_it() {
    let mut bench = Bench::new(2);
    bench.port.answer(0, Answer::Reject);
    bench.give(1, &[1, 2, 3].map(|id| (STANDARD, id)), true);
    assert!(bench.scheduler.drive_delivery().unwrap());
    let error = bench.scheduler.drive_delivery().unwrap_err();
    assert_eq!(
        error,
        SplitAssignmentSchedulerError::Rejected {
            target: target(0),
            reason: "split_sequence_gap".into(),
            detail: "expected 1, received 2".into(),
        }
    );
    assert_eq!(bench.port.sent(0).len(), 1);
    assert_eq!(bench.port.received(1, 1), [2]);
}

#[test]
fn original_failure_ends_the_delivery_without_a_second_submission() {
    let mut bench = Bench::new(1);
    bench.port.answer(0, Answer::Malformed);
    bench.give(1, &[(STANDARD, 64)], true);
    assert!(bench.scheduler.drive_delivery().unwrap());
    let error = bench.scheduler.drive_delivery().unwrap_err();
    assert!(
        matches!(error, SplitAssignmentSchedulerError::Transport { detail, .. } if detail.contains("malformed original"))
    );
    assert_eq!(bench.port.sent(0).len(), 1);
}

#[test]
fn two_scans_of_one_task_take_turns_in_its_only_slot() {
    let mut bench = Bench::new(1);
    bench.port.hold(0);
    bench.give(1, &[(STANDARD, 1)], false);
    bench.give(2, &[(STANDARD, 2)], false);
    bench.settle();
    bench.give(1, &[(STANDARD, 3)], false);
    bench.settle();
    assert_eq!(bench.port.sent(0), [sent(1, &[1], &[1], false)]);
    bench.port.release(0);
    bench.settle();
    assert_eq!(
        bench.port.sent(0),
        [
            sent(1, &[1], &[1], false),
            sent(2, &[1], &[2], false),
            sent(1, &[2], &[3], false)
        ]
    );
}

#[test]
fn no_demand_retires_only_one_scan_even_without_a_new_snapshot() {
    let mut bench = Bench::with(query(2), 1, 6 << 20, 16 << 20);
    bench.port.answer(0, Answer::NoDemand);
    bench.give(1, &[1, 2, 3].map(|id| (STANDARD, id)), true);
    bench.settle();
    let first = sent(1, &[1, 2], &[1, 2], false);
    assert_eq!(bench.port.sent(0), std::slice::from_ref(&first));
    assert!(!bench.scheduler.has_demand(scan(1)));
    assert!(bench.scheduler.has_demand(scan(2)));
    bench.give(2, &[], true);
    bench.settle();
    assert_eq!(bench.port.sent(0), [first, sent(2, &[], &[], true)]);
}

#[test]
fn a_finished_target_receives_nothing_more_and_its_update_still_settles() {
    let mut bench = Bench::new(2);
    bench.port.hold(0);
    bench.give(1, &[1, 2, 3, 4].map(|id| (STANDARD, id)), false);
    bench.settle();
    bench.port.change(0, |progress| progress.terminal = true);
    bench.give(1, &[5, 6].map(|id| (STANDARD, id)), true);
    bench.settle();
    assert_eq!(bench.port.received(1, 1), [2, 4, 5, 6]);
    assert!(bench.scheduler.is_terminal_for(scan(1)));
    // The attempt still owns the outstanding update.
    assert!(bench.scheduler.delivery_in_progress());
    bench.port.answer(0, Answer::Finished);
    bench.port.release(0);
    bench.settle();
    assert!(!bench.scheduler.delivery_in_progress());
    assert_eq!(bench.port.received(0, 1), [1, 3]);
}

#[test]
fn pending_split_uses_the_original_ticket() {
    let mut bench = Bench::new(1);
    bench.port.hold(0);
    bench.give(1, &[(STANDARD, 64)], true);
    assert!(bench.scheduler.drive_delivery().unwrap());
    for _ in 0..3 {
        assert!(!bench.scheduler.drive_delivery().unwrap());
        assert_eq!(bench.port.sent(0).len(), 1);
    }
    bench.port.release(0);
    bench.settle();
    assert!(bench.scheduler.is_terminal_for(scan(1)));
    assert_eq!(bench.port.sent(0).len(), 1);
}

#[test]
fn stopping_a_pending_split_does_not_restart_it() {
    let mut bench = Bench::new(1);
    bench.port.hold(0);
    bench.give(1, &[1, 2].map(|id| (256 * STANDARD, id)), true);
    assert!(bench.scheduler.drive_delivery().unwrap());
    assert!(!bench.scheduler.drive_delivery().unwrap());
    bench.scheduler.stop.stop();
    // A receipt that arrives after the stop frees nothing for the suffix.
    bench.port.release(0);
    bench.port.dequeue(0, 1, 1);
    assert!(matches!(
        bench.scheduler.drive_delivery(),
        Err(SplitAssignmentSchedulerError::Closed)
    ));
    assert_eq!(bench.port.sent(0).len(), 1);
    bench.scheduler.close();
    assert!(!bench.scheduler.delivery_in_progress());
}
