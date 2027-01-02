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
//! Regions, registered splits, fixed statistics and the refresh above them.

mod control;
mod projection;
mod semi_anti;

use super::*;
use crate::common::{BinOp, OutputColumn};
use crate::optimizer::join_graph::fixtures::*;
use crate::optimizer::operator::{CTEAnchorOp, CTEConsumeOp, CTEProduceOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::options::JoinReorderingStrategy;
use crate::optimizer::scalar::ScalarArena;
use crate::optimizer::statistics::{ColumnStatistic, Confidence, GroundedColumn, GroundedRows};
use crate::optimizer::stats_input::StatsSource;
use crate::optimizer::test_optimizer_control;
use std::collections::HashMap;

fn no_statistics() -> OptimizerStatsInput {
    OptimizerStatsInput::from_test_table_statistics(&HashMap::new())
}

/// Rows of a scan and the NDV of each of its columns.
type Facts<'a> = (f64, &'a [(u32, Option<f64>)]);

/// Give the scans their statistics and derive everything above them.
fn with_facts(memo: &mut Memo, facts: &[Facts<'_>]) {
    let input = no_statistics();
    crate::optimizer::stats::derive_group_statistics(memo, &input, test_optimizer_control())
        .unwrap();
    for &(rows, columns) in facts {
        let first = id(columns[0].0);
        let group = memo
            .groups
            .iter_mut()
            .find(|group| {
                matches!(&group.logical_exprs[0].op,
                    Operator::LogicalScan(scan) if scan.columns[0].column_id == first)
            })
            .unwrap();
        let props = group.logical_props.as_mut().unwrap();
        props.row_count = rows;
        props.grounded_rows = GroundedRows::known(rows);
        props.row_count_confidence = Confidence::Exact;
        for &(column, ndv) in columns {
            let stat = props.column_statistics.entry(id(column)).or_default();
            if let Some(ndv) = ndv {
                stat.set_known_ndv(ndv, Confidence::Exact, StatsSource::TestFixture);
            }
            stat.base_rows = Some(rows);
            stat.grounded = GroundedColumn {
                ndv,
                ..Default::default()
            };
        }
    }
    let scans: Vec<_> = (0..memo.groups.len())
        .filter(|&group| {
            matches!(
                memo.groups[group].logical_exprs[0].op,
                Operator::LogicalScan(_)
            )
        })
        .collect();
    for group in 0..memo.groups.len() {
        if !scans.contains(&group) {
            crate::optimizer::stats::derive_group_statistics_for(
                memo,
                group,
                &input,
                test_optimizer_control(),
            )
            .unwrap();
        }
    }
}

/// The only partition of a region without projections between its joins.
fn only(report: &RegionReport) -> &PartitionReport {
    let [partition] = report.partitions.as_slice() else {
        panic!("{report:?}")
    };
    partition
}

fn reorder(memo: &mut Memo, root: GroupId, max_joins: usize) -> Vec<RegionReport> {
    reorder_joins(
        memo,
        root,
        max_joins,
        true,
        &no_statistics(),
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap()
}

/// Left-deep join of single-column scans `1..=n` in the given order. Each term
/// is placed where its inputs first meet.
fn left_deep(
    arena: &mut ScalarArena,
    order: &[u32],
    owner: impl Fn(u32) -> u32,
    scans: &HashMap<u32, OptExpr>,
    keys: &[(u32, u32)],
) -> OptExpr {
    let mut plan = scans[&order[0]].clone();
    for position in 1..order.len() {
        let here = order[position];
        let terms: Vec<_> = keys
            .iter()
            .filter(|&&(a, b)| {
                let (a, b) = (owner(a), owner(b));
                (a == here && order[..position].contains(&b))
                    || (b == here && order[..position].contains(&a))
            })
            .map(|&(a, b)| equal(arena, a, b))
            .collect();
        plan = join(arena, plan, scans[&here].clone(), &terms);
    }
    plan
}

/// Every table `t` has the key columns `t * 100 + k`, so a term names its owner.
fn keyed(arena: &mut ScalarArena, tables: u32, keys: &[(u32, u32)]) -> OptExpr {
    let scans = (1..=tables)
        .map(|table| {
            let mut ids: Vec<_> = keys
                .iter()
                .flat_map(|&(a, b)| [a, b])
                .filter(|column| column / 100 == table)
                .collect();
            ids.sort();
            ids.dedup();
            (table, scan(&ids))
        })
        .collect();
    let order: Vec<_> = (1..=tables).collect();
    left_deep(arena, &order, |column| column / 100, &scans, keys)
}

fn known_rows(memo: &mut Memo, rows: f64) {
    let columns: Vec<Vec<_>> = memo
        .groups
        .iter()
        .filter_map(|group| match &group.logical_exprs[0].op {
            Operator::LogicalScan(scan) => Some(
                scan.columns
                    .iter()
                    .map(|column| (column.column_id.0, Some(rows)))
                    .collect(),
            ),
            _ => None,
        })
        .collect();
    let facts: Vec<_> = columns.iter().map(|c| (rows, c.as_slice())).collect();
    with_facts(memo, &facts);
}

fn chain(n: u32) -> Vec<(u32, u32)> {
    (1..n).map(|t| (t * 100 + 2, (t + 1) * 100 + 1)).collect()
}

fn star(n: u32) -> Vec<(u32, u32)> {
    (2..=n).map(|t| (100 + t, t * 100 + 1)).collect()
}

fn same_key(n: u32) -> Vec<(u32, u32)> {
    (2..=n).map(|t| (101, t * 100 + 1)).collect()
}

fn enumerated(
    keys: &[(u32, u32)],
    tables: u32,
    max_joins: usize,
) -> (Memo, GroupId, RegionOutcome) {
    let mut arena = ScalarArena::new();
    let plan = keyed(&mut arena, tables, keys);
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 1000.);
    let reports = reorder(&mut memo, root, max_joins);
    (memo, root, only(reports.last().unwrap()).outcome)
}

/// Scans below a group, as a bit set over tables.
fn members(memo: &Memo, group: GroupId) -> u64 {
    let expr = &memo.groups[group].logical_exprs[0];
    match &expr.op {
        Operator::LogicalScan(scan) => 1 << (scan.columns[0].column_id.0 / 100 - 1),
        _ => expr
            .children
            .iter()
            .fold(0, |all, &child| all | members(memo, child)),
    }
}

/// Unordered splits of every subset reachable from the root, except through
/// the original plan.
fn reachable_splits(memo: &Memo, root: GroupId) -> BTreeSet<(u64, u64)> {
    let mut found = BTreeSet::new();
    let mut pending = vec![root];
    let mut seen = HashSet::new();
    while let Some(group) = pending.pop() {
        if !seen.insert(group) {
            continue;
        }
        let skip = usize::from(group == root);
        for expr in joins_of(memo, group).into_iter().skip(skip) {
            let [l, r] = [0, 1].map(|side| members(memo, expr.children[side]));
            assert!(found.insert((l.min(r), l.max(r))), "a split appears once");
            pending.extend(&expr.children);
        }
    }
    found
}

/// Connected splits by trying every pair of bit sets.
fn brute_force_splits(tables: u32, edges: &BTreeSet<(u32, u32)>) -> BTreeSet<(u64, u64)> {
    let connected = |set: u64| {
        let mut reached = set.isolate_lowest_one();
        for _ in 0..tables {
            for &(a, b) in edges {
                let (a, b) = (1 << (a - 1), 1 << (b - 1));
                if set & a != 0 && set & b != 0 && reached & (a | b) != 0 {
                    reached |= a | b;
                }
            }
        }
        set != 0 && reached == set
    };
    let mut found = BTreeSet::new();
    for left in 1..1u64 << tables {
        for right in left + 1..1 << tables {
            if left & right == 0 && connected(left) && connected(right) && connected(left | right) {
                found.insert((left, right));
            }
        }
    }
    found
}

fn table_edges(keys: &[(u32, u32)]) -> BTreeSet<(u32, u32)> {
    keys.iter().map(|&(a, b)| (a / 100, b / 100)).collect()
}

#[test]
fn the_memo_holds_exactly_the_connected_splits() {
    for tables in 3..=7 {
        let ring: Vec<_> = chain(tables)
            .into_iter()
            .chain([(tables * 100 + 2, 101)])
            .collect();
        let complete = (1..=tables)
            .flat_map(|a| (a + 1..=tables).map(move |b| (a, b)))
            .collect();
        for (name, keys, edges) in [
            ("chain", chain(tables), table_edges(&chain(tables))),
            ("star", star(tables), table_edges(&star(tables))),
            ("ring", ring.clone(), table_edges(&ring)),
            ("same key", same_key(tables), complete),
        ] {
            let (memo, root, outcome) = enumerated(&keys, tables, 9);
            let expected = brute_force_splits(tables, &edges);
            let found = reachable_splits(&memo, root);
            assert_eq!(found, expected, "{name} of {tables}");
            let RegionOutcome::Enumerated { splits, .. } = outcome else {
                panic!("{outcome:?}")
            };
            assert_eq!(splits, expected.len(), "{name} of {tables}");
        }
    }
}

#[test]
fn known_shapes_have_known_sizes() {
    // Two filtered dimensions and their fact table hang on a chain of joins.
    let q2_1 = [(102, 201), (103, 301), (104, 401)];
    for (keys, tables, max_joins, subsets, splits) in [
        (q2_1.to_vec(), 4, 9, 7, 12),
        (chain(9), 9, 9, 36, 120),
        (star(9), 9, 9, 255, 1024),
        (same_key(9), 9, 9, 502, 9330),
        (star(14), 14, 13, 8191, 53248),
    ] {
        let (_, _, outcome) = enumerated(&keys, tables, max_joins);
        assert_eq!(
            outcome,
            RegionOutcome::Enumerated { subsets, splits },
            "{tables}"
        );
    }
}

#[test]
fn a_chain_of_sixty_three_inputs_is_enumerated_along_its_edges() {
    let neighbors: Vec<u64> = (0..63u32)
        .map(|i| (if i > 0 { 1 << (i - 1) } else { 0 }) | (if i < 62 { 1 << (i + 1) } else { 0 }))
        .collect();
    let mut work =
        CompileCheckpoints::try_new(test_optimizer_control(), CompilePhase::Validate).unwrap();
    let sets = JoinSets::new(&neighbors, &[]);
    let mut level = sets.seeds();
    let mut ready: HashSet<_> = level.iter().copied().collect();
    let mut total = 0;
    while !level.is_empty() {
        level = sets
            .next_level(&level, &mut work)
            .unwrap()
            .into_iter()
            .collect();
        for &subset in &level {
            total += sets
                .splits(subset, |side| ready.contains(&side), &mut work)
                .unwrap()
                .len();
            ready.insert(subset);
        }
    }
    assert_eq!(ready.len(), 2016);
    assert_eq!(total, 41_664);
}

#[test]
fn a_long_left_deep_tree_keeps_its_bottom_joins_as_one_input() {
    let (memo, root, _) = {
        let mut arena = ScalarArena::new();
        let plan = keyed(&mut arena, 10, &star(10));
        let (mut memo, root) = memo_of(arena, &plan);
        known_rows(&mut memo, 1000.);
        let reports = reorder(&mut memo, root, 8);
        assert_eq!(reports.len(), 2);
        assert_eq!(only(&reports[0]).outcome, RegionOutcome::TooFewInputs);
        let tables: Vec<_> = only(&reports[1])
            .inputs
            .iter()
            .map(|&g| members(&memo, g))
            .collect();
        let expected: Vec<u64> = std::iter::once(0b11)
            .chain((2..10).map(|t| 1 << t))
            .collect();
        assert_eq!(tables, expected);
        (memo, root, ())
    };
    let whole = (1 << 10) - 1;
    for (left, right) in reachable_splits(&memo, root) {
        assert!(left & right == 0 && (left | right) & !whole == 0);
        if left | right == 0b11 {
            continue;
        }
        assert!(
            [left, right]
                .iter()
                .all(|side| side & 0b11 == 0 || side & 0b11 == 0b11)
        );
    }
}

/// `a(1,2) JOIN b(3,4) ON p JOIN c(5) ON a.k = c.k AND b.k = c.k`. The written
/// group of a and b compares only `p`; the new one must also compare `k`.
#[test]
fn a_new_subset_never_uses_the_written_intermediate_group() {
    let mut arena = ScalarArena::new();
    let tables = Tables::default()
        .with([1, 2], &[[Some(7), Some(1)], [Some(7), Some(2)]])
        .with([3, 4], &[[Some(7), Some(1)], [Some(7), Some(3)]])
        .with([5], &[[Some(1)]]);
    let p = equal(&mut arena, 1, 3);
    let ab = join(&mut arena, scan(&[1, 2]), scan(&[3, 4]), &[p]);
    let keys = [equal(&mut arena, 2, 5), equal(&mut arena, 4, 5)];
    let plan = join(&mut arena, ab, scan(&[5]), &keys);
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 4.);
    let written = memo.groups[root].logical_exprs[0].clone();
    reorder(&mut memo, root, 8);
    assert_eq!(
        format!("{:?}", memo.groups[root].logical_exprs[0]),
        format!("{written:?}")
    );
    let old = written.children[0];
    for expr in &memo.groups[root].logical_exprs[1..] {
        assert!(!expr.children.contains(&old));
    }
    let mut done = HashMap::new();
    assert_eq!(tables.run_group(&memo, root, &mut done).len(), 1);
    assert_eq!(done[&old].len(), 4);
    let new = memo.groups[root].logical_exprs[1..]
        .iter()
        .flat_map(|expr| expr.children.clone())
        .find(|group| done[group][0].len() == 4)
        .unwrap();
    assert_eq!(done[&new].len(), 1);
}

/// Each group's expressions must return the same rows as the filtered product
/// of its inputs, whatever the last split is.
#[test]
fn every_split_returns_the_same_rows() {
    let (one, two) = (Some(1), Some(2));
    let tables = Tables::default()
        .with(
            [1, 2, 3],
            &[
                [one, one, one],
                [one, two, one],
                [two, one, one],
                [one, one, two],
                [one, one, None],
                [None, one, one],
                [one, one, one],
            ],
        )
        .with([4], &[[one], [one], [two], [None]])
        .with([5, 6], &[[one, two], [one, one], [one, None]])
        .with([7, 8], &[[two, one], [two, two], [None, None], [one, None]]);
    let mut arena = ScalarArena::new();
    let first = [equal(&mut arena, 1, 4), equal(&mut arena, 4, 2)];
    let second = [
        equal(&mut arena, 4, 5),
        compared(&mut arena, 4, BinOp::Lt, 6),
    ];
    let third = [
        compared(&mut arena, 6, BinOp::EqForNull, 7),
        compared(&mut arena, 3, BinOp::Le, 8),
    ];
    let ab = join(&mut arena, scan(&[1, 2, 3]), scan(&[4]), &first);
    let abc = join(&mut arena, ab, scan(&[5, 6]), &second);
    let plan = join(&mut arena, abc, scan(&[7, 8]), &third);
    let expected = tables.run(&arena, &plan);
    assert_eq!(expected.len(), 10);
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 10.);
    let reports = reorder(&mut memo, root, 8);
    assert!(
        matches!(only(&reports[0]).outcome, RegionOutcome::Enumerated { splits, .. } if splits > 6)
    );
    assert_eq!(tables.run_group(&memo, root, &mut HashMap::new()), expected);
}

#[test]
fn a_fallible_term_filters_the_complete_region() {
    let mut arena = ScalarArena::new();
    let ab = {
        let key = equal(&mut arena, 1, 2);
        join(&mut arena, scan(&[1]), scan(&[2]), &[key])
    };
    let (key, fallible) = (equal(&mut arena, 2, 3), shifted(&mut arena, 1, 3, 52));
    let plan = join(&mut arena, ab, scan(&[3]), &[key, fallible]);
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 1000.);
    reorder(&mut memo, root, 8);
    let [written, added] = memo.groups[root].logical_exprs.as_slice() else {
        panic!("{:?}", memo.groups[root].logical_exprs)
    };
    assert!(matches!(written.op, Operator::LogicalJoin(_)));
    assert!(matches!(&added.op, Operator::LogicalFilter(f) if f.predicate == fallible));
    let full = added.children[0];
    assert_eq!(joins_of(&memo, full).len(), 3);
    let rows = |group: GroupId| memo.groups[group].logical_props.as_ref().unwrap().row_count;
    assert!((rows(full) - 1000.).abs() < 1e-6, "{}", rows(full));
    assert!(rows(root) < rows(full));
}

fn permutations(items: &[u32]) -> Vec<Vec<u32>> {
    if items.is_empty() {
        return vec![vec![]];
    }
    let mut all = Vec::new();
    for (position, &item) in items.iter().enumerate() {
        let mut rest = items.to_vec();
        rest.remove(position);
        for mut tail in permutations(&rest) {
            tail.insert(0, item);
            all.push(tail);
        }
    }
    all
}

/// Three tables that share one key get the same estimate in every order.
#[test]
fn the_estimate_does_not_depend_on_the_written_order() {
    let mut seen = Vec::new();
    for order in permutations(&[1, 2, 3]) {
        let mut arena = ScalarArena::new();
        let scans = [1, 2, 3].map(|t| (t, scan(&[t * 100]))).into();
        let keys = [(100, 200), (200, 300), (100, 300)];
        let plan = left_deep(&mut arena, &order, |column| column / 100, &scans, &keys);
        let (mut memo, root) = memo_of(arena, &plan);
        with_facts(
            &mut memo,
            &[
                (1000., &[(100, Some(100.))]),
                (500., &[(200, Some(100.))]),
                (100., &[(300, Some(100.))]),
            ],
        );
        reorder(&mut memo, root, 8);
        seen.push(memo.groups[root].logical_props.as_ref().unwrap().row_count);
    }
    assert_eq!(seen, [5000.; 6]);
}

/// Customers, orders, line items and suppliers of TPC-H Q5 without filters.
/// Their splits estimate 2.7 million, 240 million and 1.8 billion rows.
#[test]
fn a_cycle_of_keys_keeps_its_smallest_estimate_in_every_written_order() {
    let keys = [(101, 201), (202, 301), (302, 401), (102, 402)];
    for order in permutations(&[1, 2, 3, 4]) {
        let mut arena = ScalarArena::new();
        let scans = [1, 2, 3, 4]
            .map(|t| (t, scan(&[t * 100 + 1, t * 100 + 2])))
            .into();
        let plan = left_deep(&mut arena, &order, |column| column / 100, &scans, &keys);
        // Two of the pairs share no key, so some orders start with a product.
        let (plan, _) = run_with(&mut arena, plan, JoinReorderingStrategy::Automatic);
        let (mut memo, root) = memo_of(arena, &plan);
        with_facts(
            &mut memo,
            &[
                (150_000., &[(101, Some(150_000.)), (102, Some(25.))]),
                (
                    1_500_000.,
                    &[(201, Some(100_000.)), (202, Some(1_500_000.))],
                ),
                (6_000_000., &[(301, Some(1_500_000.)), (302, Some(10_000.))]),
                (10_000., &[(401, Some(10_000.)), (402, Some(25.))]),
            ],
        );
        reorder(&mut memo, root, 8);
        let rows = memo.groups[root].logical_props.as_ref().unwrap().row_count;
        assert!((rows - 2_683_282.).abs() < 1., "{order:?}: {rows}");
    }
}

/// The cheapest split of a, b and c rests on a stand-in for a missing distinct
/// count. Its numbers must not reach the grounded side.
#[test]
fn cost_and_grounded_numbers_come_from_their_own_splits() {
    let million = 16_000_000.;
    let mut arena = ScalarArena::new();
    let known = Some(million);
    let ab = {
        let key = equal(&mut arena, 101, 201);
        join(&mut arena, scan(&[101, 102]), scan(&[201, 202]), &[key])
    };
    let keys = [equal(&mut arena, 102, 301), equal(&mut arena, 202, 302)];
    let plan = join(&mut arena, ab, scan(&[301, 302]), &keys);
    let (mut memo, root) = memo_of(arena, &plan);
    with_facts(
        &mut memo,
        &[
            (million, &[(101, known), (102, known)]),
            (million, &[(201, known), (202, None)]),
            (million, &[(301, known), (302, None)]),
        ],
    );
    reorder(&mut memo, root, 8);
    let props = memo.groups[root].logical_props.as_ref().unwrap();
    assert!(
        (props.row_count - 252_982.).abs() < 1.,
        "{}",
        props.row_count
    );
    assert_eq!(props.grounded_rows.value(), Some(million));
    let key = &props.column_statistics[&id(101)];
    assert_eq!(key.grounded.ndv, Some(million));
    assert!(key.trusted_ndv_value().unwrap() < 252_983.);
}

#[test]
fn ties_merge_the_same_way_in_every_order() {
    let split = |ndv: Option<f64>, bounds: (f64, f64), base: f64| {
        let mut stat = ColumnStatistic::unknown();
        if let Some(ndv) = ndv {
            stat.set_known_ndv(ndv, Confidence::Estimated, StatsSource::Derived);
        }
        (stat.min_value, stat.max_value) = bounds;
        stat.base_rows = Some(base);
        stat.grounded = GroundedColumn {
            ndv,
            bounds: Some(bounds),
            nulls: None,
        };
        Statistics {
            output_row_count: 100.,
            grounded_rows: GroundedRows::known(100.),
            column_statistics: HashMap::from([(id(1), stat)]),
            ..Default::default()
        }
    };
    let splits = [
        split(Some(40.), (0., 50.), 900.),
        split(None, (10., 90.), 500.),
        split(Some(30.), (5., 60.), 700.),
    ];
    for order in permutations(&[0, 1, 2]) {
        let mut estimate = SubsetEstimate::default();
        for position in order {
            estimate.add(splits[position as usize].clone());
        }
        let merged = estimate.finish().unwrap();
        let stat = &merged.column_statistics[&id(1)];
        assert_eq!(stat.trusted_ndv_value(), Some(30.));
        assert_eq!((stat.min_value, stat.max_value), (10., 50.));
        assert_eq!(stat.base_rows, Some(500.));
        assert_eq!(stat.grounded.ndv, Some(30.));
        assert_eq!(stat.grounded.bounds, Some((10., 50.)));
    }
}

#[test]
fn a_region_without_base_rows_is_skipped_and_another_is_not() {
    let mut arena = ScalarArena::new();
    let known = keyed(&mut arena, 3, &chain(3));
    let unknown = {
        let keys = [(402, 501), (502, 601)];
        let scans = [(4, scan(&[402])), (5, scan(&[501, 502])), (6, scan(&[601]))].into();
        left_deep(&mut arena, &[4, 5, 6], |c| c / 100, &scans, &keys)
    };
    let plan = join(&mut arena, known, unknown, &[]);
    let (mut memo, root) = memo_of(arena, &plan);
    with_facts(
        &mut memo,
        &[
            (1000., &[(102, Some(10.))]),
            (1000., &[(201, Some(10.)), (202, Some(10.))]),
            (1000., &[(301, Some(10.))]),
        ],
    );
    let before = memo.groups.len();
    let outcomes: BTreeSet<_> = reorder(&mut memo, root, 8)
        .iter()
        .map(|report| format!("{:?}", only(report).outcome))
        .collect();
    assert_eq!(
        outcomes,
        BTreeSet::from([
            "Enumerated { subsets: 3, splits: 4 }".to_string(),
            "MissingBaseRows".to_string(),
            // What is left on the side without rows.
            "TooFewInputs".to_string(),
        ])
    );
    assert_eq!(memo.groups.len(), before + 2);
}

/// A CTE body is a region, and its consumer has no child to follow.
#[test]
fn parents_and_cte_consumers_see_the_new_estimate() {
    let output = |column: u32| OutputColumn {
        column_id: id(column),
        name: format!("c{column}"),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            arrow::datatypes::DataType::Int64,
            true,
        ),
        is_internal: false,
    };
    let mut arena = ScalarArena::new();
    let body = {
        let keys = [(101, 201), (202, 301), (102, 302)];
        let scans = [
            (1, scan(&[101, 102])),
            (2, scan(&[201, 202])),
            (3, scan(&[301, 302])),
        ]
        .into();
        left_deep(&mut arena, &[1, 2, 3], |c| c / 100, &scans, &keys)
    };
    let produce = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id: 7,
            output_columns: vec![output(101)],
        }),
        vec![body],
    );
    let consume = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id: 7,
        alias: "t".into(),
        output_columns: vec![output(900)],
        producer_column_ids: vec![id(101)],
    }));
    let own = equal(&mut arena, 900, 900);
    let above = filter(&mut arena, &[own], consume);
    let plan = OptExpr::new(
        Operator::LogicalCTEAnchor(CTEAnchorOp { cte_id: 7 }),
        vec![produce, above],
    );
    let (mut memo, root) = memo_of(arena, &plan);
    with_facts(
        &mut memo,
        &[
            (10_000., &[(101, Some(10.)), (102, Some(5000.))]),
            (10_000., &[(201, Some(10.)), (202, Some(5000.))]),
            (10_000., &[(301, Some(5000.)), (302, Some(5000.))]),
        ],
    );
    let rows =
        |memo: &Memo, group: GroupId| memo.groups[group].logical_props.as_ref().unwrap().row_count;
    let produced = memo.cte_produce_groups[&7];
    let before = [produced, root].map(|group| rows(&memo, group));
    reorder(&mut memo, root, 8);
    let body = memo.groups[produced].logical_exprs[0].children[0];
    let after = [produced, root].map(|group| rows(&memo, group));
    assert_eq!(after[0], rows(&memo, body));
    assert!(after[0] < before[0], "{after:?} {before:?}");
    assert!(after[1] < before[1], "{after:?} {before:?}");
}

#[test]
fn an_outer_region_uses_the_estimate_of_the_region_inside() {
    let mut arena = ScalarArena::new();
    let inner = keyed(&mut arena, 3, &[(101, 201), (201, 301), (102, 302)]);
    let grouped = OptExpr::new(
        Operator::LogicalLimit(crate::optimizer::operator::LimitOp {
            requires_order: false,
            limit: Some(1_000_000_000),
            offset: None,
            with_ties: false,
        }),
        vec![inner],
    );
    let scans = [(1, grouped), (4, scan(&[401, 402])), (5, scan(&[501]))].into();
    let plan = left_deep(
        &mut arena,
        &[1, 4, 5],
        |c| if c < 400 { 1 } else { c / 100 },
        &scans,
        &[(101, 401), (402, 501)],
    );
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 1000.);
    let reports = reorder(&mut memo, root, 8);
    assert_eq!(reports.len(), 2);
    assert_eq!(reports[1].root, root);
    let limited = only(&reports[1]).inputs[0];
    let inside = memo.groups[limited].logical_exprs[0].children[0];
    assert_eq!(reports[0].root, inside);
    let rows = |group: GroupId| memo.groups[group].logical_props.as_ref().unwrap().row_count;
    assert_eq!(rows(limited), rows(inside));
}

/// No limit on groups or rounds may cut the exploration of a large region short.
#[test]
fn exploration_adds_the_mirror_of_every_split_of_a_wide_star() {
    let (mut memo, root, outcome) = enumerated(&star(14), 14, 13);
    let RegionOutcome::Enumerated { splits, .. } = outcome else {
        panic!("{outcome:?}")
    };
    assert_eq!(splits, 53_248);
    crate::optimizer::explore(
        &mut memo,
        &crate::optimizer::cascades_rules::all_transformation_rules(),
        &crate::optimizer::options::OptimizerOptions::default_settings(),
        test_optimizer_control(),
        &RuleRecorder::default(),
    )
    .unwrap();
    let mut pending = vec![root];
    let mut seen = HashSet::from([root]);
    let mut directed = 0;
    while let Some(group) = pending.pop() {
        let sides: HashSet<_> = joins_of(&memo, group)
            .iter()
            .map(|join| (join.children[0], join.children[1]))
            .collect();
        for &(left, right) in &sides {
            assert!(sides.contains(&(right, left)));
            pending.extend([left, right].into_iter().filter(|&side| seen.insert(side)));
        }
        directed += sides.len();
    }
    // The written tree adds its own intermediate groups.
    assert!(directed >= 2 * splits, "{directed}");
}

/// A root selection after logical pruning, including repeated occurrences.
fn select_join(mut plan: OptExpr, ids: &[u32]) -> OptExpr {
    let Operator::LogicalScan(output) = scan(ids).op else {
        unreachable!()
    };
    let Operator::LogicalJoin(join) = &mut plan.op else {
        unreachable!()
    };
    join.output_columns = Some(output.columns.into());
    plan
}

#[test]
fn every_split_publishes_only_live_columns_and_visible_equalities() {
    // A.k=B.k=C.k. D reads B.t. Once A,B,C meet, A.k is spent, but the
    // transitive equality between B.k and C.k still holds in every split.
    let data = Tables::default()
        .with([101], &[[Some(1)], [Some(1)]])
        .with([201, 202], &[[Some(1), Some(7)], [Some(1), Some(8)]])
        .with([301], &[[Some(1)], [None]])
        .with([401], &[[Some(7)]]);
    for mut order in permutations(&[1, 2, 3]) {
        order.push(4);
        let mut arena = ScalarArena::new();
        let scans = [
            (1, scan(&[101])),
            (2, scan(&[201, 202])),
            (3, scan(&[301])),
            (4, scan(&[401])),
        ]
        .into();
        let keys = [(101, 201), (201, 301), (101, 301), (202, 401)];
        let plan = left_deep(&mut arena, &order, |column| column / 100, &scans, &keys);
        let plan = select_join(plan, &[301, 201, 301]);
        let (mut memo, root) = memo_of(arena, &plan);
        known_rows(&mut memo, 10.);
        let first = memo.groups.len();
        reorder(&mut memo, root, 8);
        let root_props = props(&memo, root);
        assert_eq!(root_props.row_layout, [id(301), id(201), id(301)]);
        let stats = root_props.statistics();
        assert_eq!(stats.column_statistics.len(), 2);
        assert!(stats.compute_size() > stats.compute_size_for_columns(&[id(201), id(301)]));
        let abc = (first..memo.groups.len())
            .find(|&g| members(&memo, g) == 0b0111)
            .unwrap();
        let visible = props(&memo, abc);
        let expected: Vec<_> = order
            .iter()
            .flat_map(|table| match table {
                2 => vec![id(201), id(202)],
                3 => vec![id(301)],
                _ => vec![],
            })
            .collect();
        assert_eq!(visible.row_layout, expected);
        assert!(!visible.column_statistics.contains_key(&id(101)));
        let joins = joins_of(&memo, abc);
        assert_eq!(joins.len(), 3);
        for expr in joins {
            let Operator::LogicalJoin(join) = &expr.op else {
                unreachable!()
            };
            assert_eq!(
                join.output_columns.as_deref(),
                Some(visible.output_columns.as_slice())
            );
            let derive = |expr: &MExpr| {
                logical_props::derive_for_expr(
                    expr,
                    &memo,
                    visible.output_columns.clone(),
                    visible.statistics(),
                )
                .equivalence_classes
            };
            let classes = derive(expr);
            let class = classes.class_containing(id(201)).unwrap();
            assert!(class.contains(id(301)));
            assert!(!class.contains(id(101)));

            // Where B and C first meet, their equivalence depends on the
            // current comparison and on both sides supplying matched rows.
            if expr.children.iter().any(|&g| members(&memo, g) == 0b0110) {
                continue;
            }
            for (join_type, condition) in [
                (JoinKind::Cross, None),
                (JoinKind::LeftOuter, join.condition),
                (JoinKind::RightOuter, join.condition),
            ] {
                let mut changed = expr.clone();
                changed.op = Operator::LogicalJoin(LogicalJoinOp {
                    join_type,
                    condition,
                    ..join.clone()
                });
                assert!(
                    !derive(&changed)
                        .class_containing(id(201))
                        .is_some_and(|class| class.contains(id(301)))
                );
            }
        }
        let result = data.run_group(&memo, root, &mut HashMap::new());
        let row = Row::from([(id(201), Some(1)), (id(301), Some(1))]);
        assert_eq!(result, vec![row; 2]);
    }
}

#[test]
fn late_filter_inputs_end_before_the_empty_root_layout() {
    let mut arena = ScalarArena::new();
    let first = equal(&mut arena, 1, 2);
    let ab = join(&mut arena, scan(&[1, 4]), scan(&[2]), &[first]);
    let key = equal(&mut arena, 2, 3);
    let late = shifted(&mut arena, 4, 5, 52);
    let plan = select_join(join(&mut arena, ab, scan(&[3, 5]), &[key, late]), &[]);
    let (mut memo, root) = memo_of(arena, &plan);
    known_rows(&mut memo, 10.);
    reorder(&mut memo, root, 8);
    let project = &memo.groups[root].logical_exprs[1];
    assert!(matches!(&project.op, Operator::LogicalProject(p) if p.items.is_empty()));
    let filter = &memo.groups[project.children[0]].logical_exprs[0];
    assert!(matches!(&filter.op, Operator::LogicalFilter(f) if f.predicate == late));
    assert_eq!(props(&memo, filter.children[0]).row_layout, [id(4), id(5)]);
    let data = Tables::default()
        .with([1, 4], &[[Some(1), Some(3)], [Some(1), Some(4)]])
        .with([2], &[[Some(1)], [Some(1)]])
        .with([3, 5], &[[Some(1), Some(55)]]);
    assert_eq!(
        data.run_group(&memo, root, &mut HashMap::new()),
        vec![Row::new(); 2]
    );
}
