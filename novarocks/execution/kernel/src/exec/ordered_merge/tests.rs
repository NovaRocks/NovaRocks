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

//! Exercise the private head, comparison and acceptance protocol. Absolute
//! source positions expose stable ties without using the production comparator.

use super::*;
use MergePoll::{End, NeedHead, Winner, Yield};
use novarocks_value_arrays::ordered::Order;

struct Batch {
    start: usize,
    keys: Vec<(Vec<u8>, Vec<u8>)>,
    end: bool,
}

fn batch(start: usize, values: impl IntoIterator<Item = u16>, end: bool) -> Batch {
    Batch {
        start,
        keys: values
            .into_iter()
            .map(|v| (vec![], v.to_be_bytes().to_vec()))
            .collect(),
        end,
    }
}

impl<const N: usize> Sources for [Batch; N] {
    fn head(&self, source: usize, position: usize) -> Head<'_> {
        let batch = &self[source];
        match batch.keys.get(position - batch.start) {
            Some((p, o)) => Head::Key(p, o),
            None if batch.end => Head::End,
            None => Head::Pending,
        }
    }
}

fn merge(count: usize, remaining: Option<usize>) -> OrderedMerge {
    let key = (
        "SMALLINT",
        Order {
            descending: false,
            nulls_first: false,
        },
    );
    OrderedMerge::new(std::iter::repeat_n(key, count), remaining).unwrap()
}

fn next(merge: &mut OrderedMerge, sources: &impl Sources) -> MergePoll {
    merge.poll(sources, &mut StepWork::default(), usize::MAX)
}

fn winner(source: usize, start: usize, count: usize) -> MergePoll {
    Winner {
        source,
        start,
        count,
    }
}

#[test]
fn rejects_different_tuple_declarations_before_reading_any_heads() {
    let asc = Order {
        descending: false,
        nulls_first: false,
    };
    let key = ("CHAR(4)", asc);
    for other in [
        ("CHAR(5)", asc),
        (
            "CHAR(4)",
            Order {
                descending: true,
                ..asc
            },
        ),
        (
            "CHAR(4)",
            Order {
                nulls_first: true,
                ..asc
            },
        ),
    ] {
        assert!(OrderedMerge::new([[key, key], [key, other]].into_iter(), None).is_err());
    }
}

#[test]
fn one_shared_declaration_merges_like_equal_separate_declarations() {
    let sources = [
        batch(0, [1, 3, 3, 9], true),
        batch(0, [], true),
        batch(0, [3, 4], true),
    ];
    let drain = |mut merge: OrderedMerge| {
        let mut winners = Vec::new();
        loop {
            match next(&mut merge, &sources) {
                End => return winners,
                Winner {
                    source,
                    start,
                    count,
                } => {
                    winners.push((source, start, count));
                    merge.accept(count);
                }
                other => panic!("complete local runs cannot report {other:?}"),
            }
        }
    };
    for remaining in [None, Some(4)] {
        let winners = drain(OrderedMerge::shared(3, remaining).unwrap());
        assert_eq!(winners, drain(merge(3, remaining)));
        assert_eq!(
            winners.iter().map(|winner| winner.2).sum::<usize>(),
            remaining.unwrap_or(6)
        );
    }
}

#[test]
fn zero_and_partial_acceptance_replay_only_the_uncommitted_range() {
    let sources = [batch(0, [1, 2, 5], true), batch(0, [4], true)];
    let mut m = merge(2, Some(3));
    assert_eq!(next(&mut m, &sources), winner(0, 0, 2));
    // An empty directory fails if a repeated poll touches any source.
    m.accept(0);
    assert_eq!(m.poll(&[], &mut StepWork::default(), 0), winner(0, 0, 2));
    m.accept(1);
    assert_eq!(next(&mut m, &[]), winner(0, 1, 1));
    m.accept(1);
    assert_eq!(next(&mut m, &sources), winner(1, 0, 1));
    m.accept(1);
    assert_eq!(next(&mut m, &[]), End);
}

#[test]
fn late_head_blocks_larger_keys_and_finite_demand_never_waits_for_a_successor() {
    let mut sources = [batch(0, [2, 4], true), batch(0, [], false)];
    let mut m = merge(2, Some(1));
    assert_eq!(next(&mut m, &sources), NeedHead(1));
    sources[1] = batch(0, [1], false);
    assert_eq!(next(&mut m, &sources), winner(1, 0, 1));
    m.accept(1);
    assert_eq!(next(&mut m, &[]), End);
    assert_eq!(next(&mut merge(2, Some(0)), &[]), End);
}

#[test]
fn caller_can_flush_or_keep_the_same_page_at_a_missing_head() {
    for prompt in [false, true] {
        let mut m = merge(2, None);
        let mut sources = [batch(0, [2, 4], true), batch(0, [], false)];
        let mut page = Vec::new();
        let mut delivered = Vec::new();
        assert_eq!(next(&mut m, &sources), NeedHead(1));
        sources[1] = batch(0, [1], false);
        loop {
            match next(&mut m, &sources) {
                Winner {
                    source,
                    start,
                    count,
                } => {
                    let run = &sources[source];
                    let offset = start - run.start;
                    for (_, bytes) in &run.keys[offset..offset + count] {
                        page.push(u16::from_be_bytes(bytes.as_slice().try_into().unwrap()));
                    }
                    m.accept(count);
                }
                NeedHead(1) => {
                    assert_eq!(page, [1]);
                    if prompt {
                        delivered.push(std::mem::take(&mut page));
                    }
                    // Retire the old batch. All positions stay absolute.
                    sources[1] = batch(1, [3], true);
                }
                End => {
                    delivered.push(page);
                    break;
                }
                other => panic!("unexpected poll {other:?}"),
            }
        }
        if prompt {
            assert_eq!(delivered, [vec![1], vec![2, 3, 4]]);
        } else {
            assert_eq!(delivered, [vec![1, 2, 3, 4]]);
        }
    }
}

fn collect<const N: usize>(sources: &[Batch; N], limit: usize) -> Vec<(usize, usize)> {
    let mut m = merge(N, None);
    let mut result = vec![];
    loop {
        let mut work = StepWork::default();
        match m.poll(sources, &mut work, limit) {
            Winner {
                source,
                start,
                count,
            } => {
                assert_ne!(count, 0);
                result.extend((start..start + count).map(|i| (source, i)));
                m.accept(count);
            }
            Yield => assert_eq!(work.visits(), limit),
            End => return result,
            NeedHead(source) => panic!("source {source} is complete"),
        }
    }
}

#[test]
fn single_source_and_empty_inputs() {
    assert_eq!(OrderedMerge::allocation_bytes(1), 0);
    assert!(collect(&[], 1).is_empty());
    assert!(collect(&[batch(0, [], true), batch(0, [], true)], 1).is_empty());
    let sources = [batch(0, [1, 1, 2], true)];
    assert_eq!(collect(&sources, 1), [(0, 0), (0, 1), (0, 2)]);
    assert_eq!(next(&mut merge(1, Some(2)), &sources), winner(0, 0, 2));
}

#[test]
fn odd_even_and_contiguous_sources_cover_the_same_order() {
    for sources in [
        [
            batch(0, (1..=8192).step_by(2), true),
            batch(0, (2..=8192).step_by(2), true),
        ],
        [batch(0, 1..=4096, true), batch(0, 4097..=8192, true)],
    ] {
        for limit in [1, 7, 8192] {
            let positions = collect(&sources, limit);
            let values = positions.iter().map(|&(s, i)| {
                u16::from_be_bytes(sources[s].keys[i].1.as_slice().try_into().unwrap())
            });
            assert!(values.eq(1..=8192));
        }
    }
}

#[test]
fn equal_runner_up_uses_frozen_source_order_at_both_ends_of_a_run() {
    let sources = [batch(0, [3, 3, 5], true), batch(0, [1, 2, 3, 5], true)];
    let mut m = merge(2, None);
    assert_eq!(next(&mut m, &sources), winner(1, 0, 2));
    m.accept(2);
    assert_eq!(next(&mut m, &sources), winner(0, 0, 2));
    assert_eq!(
        collect(&sources, 1),
        [(1, 0), (1, 1), (0, 0), (0, 1), (1, 2), (0, 2), (1, 3)]
    );
}

#[test]
fn wide_partition_and_order_resume_during_heapify_sifts_and_range_extension() {
    let wide = |values: &[(u8, u8)]| Batch {
        start: 0,
        keys: values
            .iter()
            .map(|&(p, o)| {
                let mut prefix = vec![7; 257];
                prefix.push(p);
                let mut suffix = vec![2; 513];
                suffix.push(o);
                (prefix, suffix)
            })
            .collect(),
        end: true,
    };
    let sources = [
        wide(&[(1, 2), (1, 3), (2, 0)]),
        wide(&[(1, 3), (2, 1)]),
        wide(&[(1, 0), (1, 2)]),
        wide(&[(0, 9), (1, 2), (1, 2)]),
        wide(&[]),
        wide(&[(0, 1), (1, 1)]),
        wide(&[(0, 2), (0, 3), (1, 0)]),
    ];
    let expected = [
        (5, 0),
        (6, 0),
        (6, 1),
        (3, 0),
        (2, 0),
        (6, 2),
        (5, 1),
        (0, 0),
        (2, 1),
        (3, 1),
        (3, 2),
        (0, 1),
        (1, 0),
        (0, 2),
        (1, 1),
    ];
    for limit in [1, 5, 127, 8192] {
        assert_eq!(collect(&sources, limit), expected);
    }
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "ordered merge source moved backwards")]
fn debug_check_crosses_a_batch_boundary() {
    let mut m = merge(1, None);
    assert_eq!(next(&mut m, &[batch(0, [2], false)]), winner(0, 0, 1));
    m.accept(1);
    next(&mut m, &[batch(1, [1], true)]);
}
