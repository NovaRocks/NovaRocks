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

use super::*;
use crate::cluster_memory::{ClusterMemoryLimits, MemoryInfo};
use novarocks_cluster_types::testkit::worker_process_id;

#[derive(Default)]
struct Queries {
    candidates: Vec<MemoryCandidate>,
    submitted: Vec<(QueryId, Reason)>,
    refuse: bool,
    ready_after_limits: Option<QueryId>,
    traversals: Vec<(Stage, Vec<QueryId>)>,
}

impl Originals for Queries {
    type Observation = ();
    fn open(&mut self, stage: Stage, _: &Scores) -> Vec<MemoryCandidate> {
        let open = self.candidates.clone();
        self.traversals
            .push((stage, open.iter().map(|c| c.query).collect()));
        if stage == Stage::Limit
            && let Some(ready) = self.ready_after_limits
        {
            self.candidates.retain(|c| c.query != ready);
        }
        open
    }
    fn submit(&mut self, candidate: MemoryCandidate, reason: Reason, _: Balance) -> Option<()> {
        self.submitted.push((candidate.query, reason));
        if self.refuse {
            return None;
        }
        self.candidates.retain(|c| c.query != candidate.query);
        Some(())
    }
}

fn id(q: i64) -> QueryId {
    QueryId::new(10, q)
}
fn candidate(q: i64, user_bytes: u64, total_bytes: u64) -> MemoryCandidate {
    MemoryCandidate {
        query: id(q),
        generation: 1,
        limits: ClusterMemoryLimits {
            user_bytes,
            total_bytes,
        },
    }
}
fn live() -> Queries {
    Queries {
        candidates: vec![candidate(2, 100, 100), candidate(1, 100, 100)],
        ..Default::default()
    }
}
fn include(
    scores: &mut Scores,
    fresh: bool,
    capacity: u64,
    accounted: i64,
    entries: &[(i64, i64)],
) {
    scores.include(
        &MemoryInfo {
            process_id: worker_process_id(),
            capacity_bytes: capacity,
            accounted_bytes: accounted,
            residual_bytes: accounted - entries.iter().map(|&(_, v)| v).sum::<i64>(),
            balances: entries.iter().map(|&(k, v)| (id(k), v)).collect(),
        },
        fresh,
    );
}
const BLOCKED: Policy = Policy::TotalReservationOnBlockedNodes;
const ALL: Policy = Policy::TotalReservation;
fn winner(scores: &Scores, policy: Policy) -> Option<QueryId> {
    match arbitrate(scores, policy, false, &mut live()) {
        Decision::Pressure(q, ()) => Some(q),
        Decision::NoTrigger => None,
        _ => panic!("unexpected decision"),
    }
}

#[test]
fn cluster_memory_pressure_uses_the_second_live_traversal_of_the_same_scores() {
    let mut scores = Scores::default();
    include(&mut scores, true, 10, 10, &[(1, 7), (2, 3)]);
    let mut q = live();
    q.ready_after_limits = Some(id(1));
    assert!(matches!(arbitrate(&scores, BLOCKED, false, &mut q),
        Decision::Pressure(winner, ()) if winner == id(2)));
    assert_eq!(
        q.traversals,
        [
            (Stage::Limit, vec![id(2), id(1)]),
            (Stage::Pressure, vec![id(2)])
        ]
    );
    assert_eq!(q.submitted, [(id(2), Reason::Pressure)]);
}

#[test]
fn cluster_memory_only_the_reported_capacity_changes_pressure_for_the_same_accounting() {
    const G: i64 = 1 << 30;
    let entries = [(1, 4 * G), (2, 7 * G / 2), (3, 2 * G)];
    for capacity in [10 * G, 17 * G / 2, 19 * G / 2, 10 * G, 0] {
        let mut scores = Scores::default();
        include(&mut scores, true, capacity as u64, 19 * G / 2, &entries);
        let mut q = Queries {
            candidates: (1..=3)
                .map(|id| candidate(id, u64::MAX, u64::MAX))
                .collect(),
            ..Default::default()
        };
        let decision = arbitrate(&scores, BLOCKED, false, &mut q);
        if capacity > 19 * G / 2 {
            assert!(matches!(decision, Decision::NoTrigger));
        } else {
            // FE sees all 4 GiB of Q1 including its pending growth.
            assert!(matches!(decision, Decision::Pressure(winner, ()) if winner == id(1)));
        }
    }
    for (capacity, accounted, entries) in
        [(0, 0, &[][..]), (0, 4, &[][..]), (0, -1, &[(1, -1)][..])]
    {
        for policy in [ALL, BLOCKED] {
            let mut scores = Scores::default();
            include(&mut scores, true, capacity, accounted, entries);
            assert_eq!(scores.full, usize::from(accounted >= 0));
            include(&mut scores, false, 10, 10, &[(1, 8)]);
            include(&mut scores, true, 10, 9, &[(2, 9)]);
            assert_eq!(winner(&scores, policy), None);
        }
    }
}

#[test]
fn cluster_memory_fresh_pool_triggers_both_policies_but_accepted_limits_skip_pressure() {
    let mut scores = Scores::default();
    include(&mut scores, true, 9, 9, &[(1, 6), (2, 3)]);
    include(&mut scores, false, 6, 6, &[(1, 1), (2, 5)]);
    include(&mut scores, false, 10, 9, &[(3, 9)]);
    for (policy, expected) in [(BLOCKED, id(2)), (ALL, id(3))] {
        let mut q = live();
        q.candidates.push(candidate(3, 100, 100));
        assert!(matches!(arbitrate(&scores, policy, false, &mut q),
            Decision::Pressure(winner, ()) if winner == expected));
        let mut q = live();
        q.candidates.push(candidate(3, 8, 100));
        assert!(matches!(
            arbitrate(&scores, policy, false, &mut q),
            Decision::Limit
        ));
        assert_eq!(q.submitted, [(id(3), Reason::UserLimit(8))]);
        assert_eq!(q.traversals, [(Stage::Limit, vec![id(2), id(1), id(3)])]);
    }
}

#[test]
fn cluster_memory_trigger_and_ranking_use_different_sets() {
    for b in [8, 6] {
        let mut scores = Scores::default();
        let a = if b == 8 { 3 } else { 0 };
        include(&mut scores, true, 10, 10, &[(1, 7), (2, a)]);
        include(&mut scores, true, 10, 1 + b, &[(1, 1), (2, b)]);
        include(&mut scores, true, 10, 11 - b - a, &[(2, 11 - b - a)]);
        assert_eq!(winner(&scores, BLOCKED), Some(id(1)));
        assert_eq!(winner(&scores, ALL), Some(id(2)));
    }
    for (first, second) in [(true, true), (true, false), (false, true), (false, false)] {
        let mut scores = Scores::default();
        include(&mut scores, first, 10, 10, &[(1, 6), (2, 3)]);
        assert_eq!(winner(&scores, BLOCKED), first.then_some(id(1)));
        include(&mut scores, second, 10, 10, &[(1, 1), (2, 5)]);
        assert_eq!(winner(&scores, BLOCKED), (first || second).then_some(id(2)));
    }
}

#[test]
fn cluster_memory_no_new_intervenable_balance_never_authorizes_a_kill() {
    for (capacity, accounted, amount) in [(0, 0, 0), (10, 10, 0), (10, 10, 10)] {
        for policy in [BLOCKED, ALL] {
            let mut scores = Scores::default();
            include(&mut scores, true, capacity, accounted, &[(3, amount)]);
            include(&mut scores, false, 10, 10, &[(1, 5)]);
            include(&mut scores, true, 10, 4, &[(2, 4)]);
            assert_eq!(winner(&scores, policy), None);
            let mut q = live();
            q.candidates[0].limits.total_bytes = 3;
            assert!(matches!(
                arbitrate(&scores, policy, false, &mut q),
                Decision::Limit
            ));
            assert_eq!(q.submitted, [(id(2), Reason::TotalLimit(3))]);
        }
    }
}

#[test]
fn cluster_memory_all_limits_before_pressure_and_during_wait() {
    let mut scores = Scores::default();
    include(&mut scores, true, 10, 15, &[(1, 5), (2, 5), (3, 5)]);
    include(&mut scores, true, 40, 30, &[(4, 10), (5, 20), (1, -4)]);
    let mut q = live();
    q.candidates.push(candidate(3, 5, 5));
    q.candidates.push(candidate(4, 9, 8));
    q.candidates.push(candidate(5, 20, 19));
    assert!(matches!(
        arbitrate(&scores, BLOCKED, false, &mut q),
        Decision::Limit
    ));
    assert_eq!(
        q.submitted,
        [
            (id(4), Reason::UserLimit(9)),
            (id(5), Reason::TotalLimit(19))
        ]
    );
    assert!(matches!(arbitrate(&scores,BLOCKED,false,&mut q),Decision::Pressure(k,()) if k==id(1)));
    q.candidates.push(candidate(4, 10, 9));
    assert!(matches!(
        arbitrate(&scores, BLOCKED, true, &mut q),
        Decision::Limit
    ));
    assert!(matches!(
        arbitrate(&scores, BLOCKED, true, &mut q),
        Decision::Waiting
    ));
    let mut q = live();
    q.refuse = true;
    assert!(matches!(
        arbitrate(&scores, BLOCKED, false, &mut q),
        Decision::Refused
    ));
    assert_eq!(q.submitted, [(id(1), Reason::Pressure)]);
}

#[test]
fn cluster_memory_d2_begins_at_business_failure_and_requires_strictly_more_than_sixty_seconds() {
    let start = Instant::now();
    let at = |s| start + Duration::from_secs(s);
    let end = Some(MemoryEnd::Business {
        at: at(100),
        failure: Some(Reason::Pressure),
    });
    assert_eq!(previous(None, true, at(999)), Wait::Pending);
    assert_eq!(previous(end, true, at(160)), Wait::Positive);
    let after = at(160) + Duration::from_nanos(1);
    assert_eq!(previous(end, true, after), Wait::SuspectedLeak);
    let mut scores = Scores::default();
    include(&mut scores, false, 1, 1, &[(1, 1)]);
    assert_eq!(winner(&scores, BLOCKED), None);
    include(&mut scores, true, 1, 1, &[(2, 1)]);
    let mut q = live();
    assert!(matches!(
        arbitrate(&scores, BLOCKED, true, &mut q),
        Decision::Waiting
    ));
    assert_eq!(q.traversals.len(), 1);
    assert_eq!(winner(&scores, BLOCKED), Some(id(1)));
    assert_eq!(previous(end, true, at(161)), Wait::SuspectedLeak);
    assert_eq!(previous(end, false, at(101)), Wait::Cleared);
    assert_eq!(
        previous(Some(MemoryEnd::Supervised), true, at(161)),
        Wait::Supervised
    );
    assert_eq!(
        previous(
            Some(MemoryEnd::Business {
                at: at(100),
                failure: None
            }),
            true,
            at(161)
        ),
        Wait::Other
    );
}

#[test]
fn cluster_memory_prepare_then_trigger_preserves_cross_rank_for_each_arrival_order() {
    // B and C first contribute the second query's non-full reservations.
    // A's actual trigger is the only point at which the policies diverge.
    for order in [[0, 1, 2], [1, 2, 0], [2, 0, 1]] {
        let mut a_full = false;
        for arrival in order {
            a_full |= arrival == 0;
            let mut scores = Scores::default();
            if a_full {
                include(&mut scores, arrival == 0, 12, 13, &[(1, 8), (2, 5)]);
            } else {
                include(&mut scores, false, 12, 0, &[]);
            }
            for peer in [1, 2] {
                include(&mut scores, arrival == peer, 12, 6, &[(2, 6)]);
            }
            assert_eq!(scores.full, usize::from(a_full));
            assert_eq!(scores.queries[&id(2)].total, if a_full { 17 } else { 12 });
            assert_eq!(winner(&scores, BLOCKED), (arrival == 0).then_some(id(1)));
            assert_eq!(winner(&scores, ALL), (arrival == 0).then_some(id(2)));
        }
    }
}

#[test]
fn cluster_memory_two_peers_at_equality_need_a_third_for_either_limit() {
    for (user, total, expected) in [
        (14, 22, Some(Reason::UserLimit(14))),
        (22, 14, Some(Reason::TotalLimit(14))),
        (22, 22, None),
    ] {
        for reports in [1, 2, 3] {
            let mut scores = Scores::default();
            for peer in 1..=reports {
                let amount = if peer == 3 { 5 } else { 7 };
                include(&mut scores, peer == reports, 12, amount, &[(1, amount)]);
            }
            let mut originals = Queries {
                candidates: vec![candidate(1, user, total)],
                ..Default::default()
            };
            let decision = arbitrate(&scores, BLOCKED, false, &mut originals);
            if let Some(reason) = expected.filter(|_| reports == 3) {
                assert!(matches!(decision, Decision::Limit));
                assert_eq!(originals.submitted, [(id(1), reason)]);
                assert_eq!(originals.traversals, [(Stage::Limit, vec![id(1)])]);
            } else {
                assert!(matches!(decision, Decision::NoTrigger));
                assert!(originals.submitted.is_empty());
            }
        }
    }
}
