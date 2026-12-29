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

fn worker(node: &str, process: u8) -> WorkerRankInput {
    let mut bytes = [0; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes[15] = process;
    WorkerRankInput {
        worker_process_id: WorkerProcessId::try_from_bytes(bytes).unwrap(),
        node_id: InstallationNodeId::try_new(node).unwrap(),
    }
}

fn scan(count: usize, targets: impl IntoIterator<Item = WorkerRankInput>) -> ScanAffinity {
    ScanAffinity::new(
        SplitAffinityPolicy {
            optimized: true,
            preferred_count: count,
        },
        targets,
    )
}

fn preferred(scan: &mut ScanAffinity, key: &str) -> Vec<usize> {
    let candidates = (0..scan.worker_by_target.len())
        .map(|index| (0, index))
        .collect::<Vec<_>>();
    scan.select(Some(key), &candidates, 0).unwrap();
    (0..candidates.len())
        .filter(|&index| scan.is_preferred(index))
        .collect()
}

#[test]
fn range_scores_and_membership_survive_permutation_restart_and_membership_changes() {
    let a = worker("A", 3);
    let b = worker("B", 2);
    let c = worker("C", 1);
    let d = worker("D", 4);
    let workers = [a.clone(), b.clone(), c.clone(), d.clone()];
    // Fixed XXH3 vectors for the big-endian framed pair. Order: A, D, B, C.
    assert_eq!(
        scores(&workers, "range-1", &mut Vec::new()).collect::<Vec<_>>(),
        [
            0xd9c1_1d03_8e79_6d0b,
            0xab1a_7e8f_0878_b863,
            0x3fd2_a3be_3638_0665,
            0xb97d_282a_1c38_51a9,
        ]
    );
    let mut original = scan(2, [c.clone(), b.clone(), a]);
    assert_eq!(preferred(&mut original, "range-1"), [1, 2]);
    let mut expanded = scan(2, workers);
    assert_eq!(preferred(&mut expanded, "range-1"), [0, 3]);
    let mut reduced = scan(2, [d, b, c.clone()]);
    assert_eq!(preferred(&mut reduced, "range-1"), [0, 1]);

    let replacement = worker("A", 8);
    assert_eq!(
        scores(
            std::slice::from_ref(&replacement),
            "range-1",
            &mut Vec::new()
        )
        .next(),
        Some(0xd9c1_1d03_8e79_6d0b)
    );
    let mut restarted = scan(1, [c, replacement]);
    assert_eq!(preferred(&mut restarted, "range-1"), [1]);
    assert_eq!(preferred(&mut restarted, "range-2"), [1]);
    assert_eq!(preferred(&mut restarted, "range-5"), [0]);
}

#[test]
fn one_process_gets_one_rank_but_every_task_keeps_its_own_position() {
    let first = worker("A", 1);
    let second = worker("A", 2);
    for (targets, winner) in [
        ([first.clone(), second.clone()], 0),
        ([second.clone(), first.clone()], 1),
    ] {
        assert_eq!(
            preferred(&mut scan(1, targets.clone()), "range-1"),
            [winner]
        );
        assert_eq!(preferred(&mut scan(2, targets), "range-1"), [0, 1]);
    }
    let mut shared = scan(2, [second, first.clone(), worker("B", 3), first]);
    assert_eq!(shared.workers.len(), 3);
    assert_eq!(preferred(&mut shared, "range-1"), [0, 1, 3]);
    assert_eq!(
        shared.select(Some("range-1"), &[(5, 1), (0, 2), (2, 3)], 0),
        Some(2)
    );
}

#[test]
fn equal_scores_break_by_node_then_process_at_the_heap_boundary() {
    let mut scan = scan(2, [worker("C", 1), worker("B", 2), worker("A", 3)]);
    // A and B tie while C must displace one of them. The original target
    // order and the process ordering both put B before A.
    scan.ranking
        .as_mut()
        .unwrap()
        .retain_best([5, 5, 6].into_iter());
    assert!(scan.is_preferred(0));
    assert!(!scan.is_preferred(1));
    assert!(scan.is_preferred(2));
}

#[test]
fn unrestricted_choices_skip_ranking_even_for_maximum_configuration() {
    let workers = [worker("A", 1), worker("B", 2), worker("C", 3)];
    let mut wide = scan(i32::MAX as usize, workers.clone());
    let mut off = ScanAffinity::new(
        SplitAffinityPolicy {
            optimized: false,
            preferred_count: 1,
        },
        workers,
    );
    for unrestricted in [&mut wide, &mut off] {
        assert_eq!(
            unrestricted.select(Some("range-1"), &[(3, 0), (0, 2)], 0),
            Some(1)
        );
        assert!(unrestricted.ranking.is_none());
        assert_eq!(unrestricted.input.capacity(), 0);
    }
}

#[test]
fn a_full_first_choice_does_not_promote_the_second_rank_over_a_lighter_worker() {
    let mut scan = scan(1, [worker("A", 1), worker("B", 2), worker("C", 3)]);
    assert_eq!(scan.select(Some("range-1"), &[], 0), None);
    assert_eq!(scan.input.capacity(), 0);
    assert_eq!(scan.select(Some("range-1"), &[(2, 1), (0, 2)], 0), Some(1));
    assert!(scan.is_preferred(0));
    assert!(!scan.is_preferred(1));
    let capacity = scan.ranking.as_ref().unwrap().best.capacity();
    let candidates = [(0, 2), (0, 0), (0, 1)];
    assert_eq!(scan.select(Some("range-5"), &candidates, 0), Some(0));
    assert_eq!(scan.select(Some("range-1"), &candidates, 1), Some(1));
    assert_eq!(scan.select(None, &candidates, 1), Some(2));
    assert_eq!(scan.ranking.as_ref().unwrap().best.capacity(), capacity);
    assert!((0..3).all(|index| scan.is_preferred(index)));
}
