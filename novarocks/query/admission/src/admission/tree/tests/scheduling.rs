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

//! Drive private settlement with exact ticket numbers. Inspect the per-level
//! counters after each turn, before another release can change the winner.
use super::*;

const M: u128 = i32::MAX as u128;

fn root(policy: SchedulingPolicy, hard: u32) -> Level<'static> {
    (
        "g",
        GroupSettings {
            scheduling_policy: Some(policy),
            ..settings(hard, 10)
        },
    )
}

fn weighted(hard: u32, soft: u32, weight: u32) -> GroupSettings {
    GroupSettings {
        soft_concurrency_limit: Some(soft),
        scheduling_weight: Some(weight),
        ..settings(hard, 10)
    }
}

fn draw(entry: &mut Entry, tickets: &[u128], expected: &[u128]) {
    let position = entry.claim();
    let mut totals = Vec::new();
    assert!(entry.place.settle_with_draw(|total| {
        totals.push(total);
        tickets.get(totals.len() - 1).copied().unwrap_or(0)
    }));
    drop(position);
    assert_eq!(totals, expected);
    assert_eq!(totals.len(), tickets.len());
}

#[test]
fn leaf_order_and_ties_depend_on_the_local_policy() {
    for policy in [Fair, WeightedFair, QueryPriority] {
        let q = scheduler();
        let path = [root(policy, 1)];
        let mut held = submit(&q, &path, 1);
        reject(&q, &path, -1, AdmissionError::NonPositiveQueryPriority);
        let mut low = submit(&q, &path, 1);
        let mut high = submit(&q, &path, 9);
        let mut tied = submit(&q, &path, 9);
        held.finish();
        counts(&q, &path, 1, 2);
        if policy == Fair {
            low.finish();
            high.finish();
            tied.finish();
        } else {
            high.finish();
            tied.finish();
            low.finish();
        }
        counts(&q, &path, 0, 0);
    }
}

#[test]
fn fairness_rotates_a_selected_child_and_appends_a_recovered_child() {
    for capacity in [1, 2] {
        let q = scheduler();
        let g = root(Fair, 1);
        let a = [g, ("a", settings(capacity, 3))];
        let b = [g, ("b", settings(1, 2))];
        let mut held = submit(&q, &[g, ("other", settings(1, 1))], 1);
        let mut first = submit(&q, &a, 1);
        let mut next = submit(&q, &a, 9);
        let mut sibling = submit(&q, &b, 1);
        held.finish();
        counts(&q, &a, 1, 1);
        assert_eq!(
            group(&q.0.queue.lock().unwrap(), &a).slot.is_some(),
            capacity == 2
        );
        first.finish();
        counts(&q, &b, 1, 0);
        next.pending();
        sibling.finish();
        next.finish();
        counts(&q, &[g], 0, 0);
    }
}

#[test]
fn weighted_parent_and_leaf_use_distinct_integer_intervals() {
    for (ticket, local, winner) in [
        (0, None, 0),
        (M - 1, None, 0),
        (M, Some(0), 1),
        (M + 1, Some(1), 2),
        (M + 2, Some(3), 2),
    ] {
        let q = scheduler();
        let g = root(Weighted, 1);
        let a = [g, ("a", weighted(1, 1, 1))];
        let b = [
            g,
            (
                "b",
                GroupSettings {
                    scheduling_policy: Some(Weighted),
                    ..weighted(1, 0, 3)
                },
            ),
        ];
        let mut held = submit(&q, &[g, ("c", settings(1, 1))], 1);
        reject(&q, &b, 0, AdmissionError::NonPositiveQueryPriority);
        let entries = [submit(&q, &a, 1), submit(&q, &b, 1), submit(&q, &b, 3)];
        if let Some(local) = local {
            draw(&mut held, &[ticket, local], &[M + 3, 4]);
        } else {
            draw(&mut held, &[ticket], &[M + 3]);
        }
        for (n, entry) in entries.iter().enumerate() {
            assert_eq!(entry.place.is_granted(), n == winner);
        }
        counts(&q, &[g], 1, 2);
        q.close();
    }
}

#[test]
fn weights_cross_the_soft_line_in_both_directions_while_still_eligible() {
    let q = scheduler();
    let g = root(Weighted, 2);
    let a = [g, ("a", weighted(3, 1, 3))];
    let c = [g, ("c", settings(2, 2))];
    let mut c1 = submit(&q, &c, 1);
    let mut c2 = submit(&q, &c, 1);
    let mut a1 = submit(&q, &a, 1);
    let mut a2 = submit(&q, &a, 1);
    let mut a3 = submit(&q, &a, 1);
    let a4 = submit(&q, &a, 1);
    draw(&mut c1, &[0], &[3 * M]);
    counts(&q, &a, 1, 3);
    draw(&mut c2, &[2], &[3]);
    counts(&q, &a, 2, 2);
    draw(&mut a1, &[0], &[3]);
    counts(&q, &a, 2, 1);
    // Withdraw the remaining waiter, then repeat with one active sibling
    // so A falls below its soft limit on return while still eligible.
    a4.place.record_cancel(CancellationReason::Requested, None);
    a4.place.withdraw_failed();
    a2.finish();
    counts(&q, &a, 1, 0);
    let mut sibling = submit(&q, &c, 1);
    let mut a5 = submit(&q, &a, 1);
    draw(&mut a3, &[3 * M - 1], &[3 * M]);
    counts(&q, &a, 1, 0);
    sibling.finish();
    a5.finish();
    counts(&q, &[g], 0, 0);
}

#[test]
fn three_maximal_groups_keep_the_last_ticket_and_recheck_cancelled_turns() {
    let q = scheduler();
    let g = root(Weighted, 1);
    let mut held = submit(&q, &[g, ("held", settings(1, 1))], 1);
    let child = weighted(1, 1, i32::MAX as u32);
    let mut a = submit(&q, &[g, ("a", child)], 1);
    let b = submit(&q, &[g, ("b", child)], 1);
    let c = submit(&q, &[g, ("c", child)], 1);
    for entry in [&b, &c] {
        entry
            .place
            .record_cancel(CancellationReason::Requested, None);
    }
    let width = M * M;
    draw(
        &mut held,
        &[3 * width - 1, width, 0],
        &[3 * width, 2 * width, width],
    );
    assert!(b.place.observation().dequeued_at().is_some());
    assert!(c.place.observation().dequeued_at().is_some());
    assert_eq!(b.count.get() + c.count.get(), 0);
    counts(&q, &[g], 1, 0);
    a.finish();
}

#[test]
fn weighted_fair_preserves_float_rounding_and_true_ties_use_entry_order() {
    // With R and w equal to (1, 3) the ratios round to 0.8 and
    // 0.7999999999999999. Comparing cross-products would select A.
    for (b_running, b_weight, a_wins) in [(3, 3, false), (1, 1, true), (1, 3, false)] {
        let q = scheduler();
        let g = root(WeightedFair, b_running + 2);
        let a = [g, ("a", weighted(2, 2, 1))];
        let b = [g, ("b", weighted(4, 1, b_weight))];
        let mut held = submit(&q, &[g, ("held", settings(1, 1))], 1);
        let mut running = vec![submit(&q, &a, 1)];
        for _ in 0..b_running {
            running.push(submit(&q, &b, 1));
        }
        let mut a_next = submit(&q, &a, 1);
        let mut b_next = submit(&q, &b, 1);
        held.finish();
        assert_eq!(a_next.place.is_granted(), a_wins);
        assert_eq!(b_next.place.is_granted(), !a_wins);
        counts(&q, &a, 1 + u32::from(a_wins), u32::from(!a_wins));
        counts(&q, &b, b_running + u32::from(!a_wins), u32::from(a_wins));
        if a_wins {
            a_next.finish();
            b_next.finish();
        } else {
            b_next.finish();
            a_next.finish();
        }
        for entry in &mut running {
            entry.finish();
        }
        counts(&q, &[g], 0, 0);
    }
}

#[test]
fn priority_compares_local_heads_only_and_preserves_tied_child_order_on_update() {
    let q = scheduler();
    let g = root(QueryPriority, 1);
    let a = [g, ("a", settings(2, 2)), ("nested", settings(2, 2))];
    let b = [g, ("b", settings(2, 3))];
    let c = [g, ("c", settings(2, 2))];
    let mut held = submit(&q, &[g, ("held", settings(1, 1))], 1);
    let mut nested = submit(&q, &a, 9);
    let mut first = submit(&q, &b, 1);
    let mut second = submit(&q, &c, 1);
    let mut high = submit(&q, &b, 5);
    let removed = submit(&q, &c, 6);
    removed
        .place
        .record_cancel(CancellationReason::Requested, None);
    removed.place.withdraw_failed();
    held.finish();
    counts(&q, &b, 1, 1);
    nested.pending();
    high.finish();
    // B was taken and reinserted behind C. A's only waiting descendant
    // contributes no local priority, even though its own priority is nine.
    counts(&q, &c, 1, 0);
    second.finish();
    first.finish();
    counts(&q, &a, 1, 0);
    nested.finish();
    counts(&q, &[g], 0, 0);
}
