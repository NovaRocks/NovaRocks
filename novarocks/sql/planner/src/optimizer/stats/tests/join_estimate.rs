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

//! One join, and one fixed join tree, against hand-computed estimates.

use super::*;
use crate::optimizer::operator::{
    HashJoinBuildSide, HashJoinKeyFacts, JoinDistribution, PhysicalHashJoinEqCondition,
    PhysicalHashJoinOp,
};
use crate::optimizer::property::EquivalenceClasses;
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

#[derive(Clone, Default)]
struct Side {
    stats: Statistics,
    classes: EquivalenceClasses,
}

type Column = (u32, Option<f64>, Option<f64>);

fn id(id: u32) -> ColumnId {
    ColumnId::new_for_test(id)
}

/// Every column starts with the same facts in both estimates.
fn relation(rows: f64, columns: &[Column]) -> Side {
    let mut stats = Statistics {
        output_row_count: rows,
        grounded_rows: GroundedRows::known(rows),
        row_count_confidence: Confidence::Exact,
        ..Default::default()
    };
    for &(column, ndv, nulls) in columns {
        let mut stat = ColumnStatistic::for_type(&DataType::Int64);
        if let Some(ndv) = ndv {
            stat.set_known_ndv(ndv, Confidence::Exact, StatsSource::TestFixture);
        }
        stat.nulls_fraction = nulls.unwrap_or(0.);
        stat.nulls_estimated = nulls.is_some();
        stat.grounded = GroundedColumn {
            ndv,
            nulls,
            bounds: None,
        };
        stat.base_rows = Some(rows);
        stats.column_statistics.insert(id(column), stat);
        stats.row_layout.push(id(column));
    }
    Side {
        stats,
        classes: Default::default(),
    }
}

impl Side {
    fn register(&self, memo: &mut Memo) -> GroupId {
        let columns = self
            .stats
            .row_layout
            .iter()
            .map(|c| stats_output_column(c.0, "c"))
            .collect();
        let mut props =
            crate::optimizer::memo::LogicalProperties::from_statistics(columns, self.stats.clone());
        props.equivalence_classes = self.classes.clone();
        let group = memo.new_group(MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
                rows: vec![],
                columns: props.output_columns.clone(),
            }),
            children: vec![],
        });
        memo.groups[group].logical_props = Some(props);
        group
    }

    fn equal(mut self, left: u32, right: u32) -> Self {
        self.classes.merge_pair(id(left), id(right));
        self
    }
    fn filtered_from(mut self, rows: f64) -> Self {
        for stat in self.stats.column_statistics.values_mut() {
            stat.base_rows = Some(rows);
        }
        self
    }
    fn input(&self) -> JoinInput<'_> {
        JoinInput {
            stats: &self.stats,
            classes: &self.classes,
        }
    }
    fn stat(&self, column: u32) -> &ColumnStatistic {
        &self.stats.column_statistics[&id(column)]
    }
    fn grounded(&self) -> Option<f64> {
        self.stats.grounded_rows.value()
    }
}

fn column(arena: &mut ScalarArena, column: u32) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(id(column)),
        FunctionValueType::new(DataType::Int64, true),
    )
}

fn compare(arena: &mut ScalarArena, op: BinOp, left: ScalarId, right: ScalarId) -> ScalarId {
    arena.test_intern_operator(op, left, right, DecimalOverflowPolicy::OutputNull)
}

fn keys(arena: &mut ScalarArena, op: BinOp, pairs: &[(u32, u32)]) -> Vec<ScalarId> {
    pairs
        .iter()
        .map(|&(l, r)| {
            let (l, r) = (column(arena, l), column(arena, r));
            compare(arena, op, l, r)
        })
        .collect()
}

fn estimate(
    arena: &ScalarArena,
    kind: JoinKind,
    left: &Side,
    right: &Side,
    conjuncts: &[ScalarId],
) -> Side {
    let control = crate::optimizer::test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let stats = estimate_join(
        arena,
        kind,
        left.input(),
        right.input(),
        conjuncts,
        &mut work,
    )
    .unwrap();
    for stat in stats.column_statistics.values() {
        assert!(stat.nulls_fraction.is_finite());
        assert!(stat.ndv_value().is_none_or(f64::is_finite));
        assert!(stat.grounded.nulls.is_none_or(f64::is_finite));
        assert!(stat.grounded.ndv.is_none_or(f64::is_finite));
    }
    let mut classes = left.classes.clone();
    classes.extend_from(&right.classes);
    if kind == JoinKind::Inner {
        for &expr in conjuncts {
            for (l, r) in
                crate::optimizer::logical_props::collect_strict_column_equalities(arena, expr)
            {
                classes.merge_pair(l, r);
            }
        }
    }
    Side { stats, classes }
}

fn on(op: BinOp, left: &Side, right: &Side, pairs: &[(u32, u32)]) -> Side {
    let mut arena = ScalarArena::new();
    let conjuncts = keys(&mut arena, op, pairs);
    estimate(&arena, JoinKind::Inner, left, right, &conjuncts)
}

fn filtered(side: &Side, op: BinOp, left: u32, right: u32) -> Side {
    let mut arena = ScalarArena::new();
    let predicate = keys(&mut arena, op, &[(left, right)]);
    filtered_by(&arena, side, &predicate)
}

fn filtered_by(arena: &ScalarArena, side: &Side, predicates: &[ScalarId]) -> Side {
    let control = crate::optimizer::test_optimizer_control();
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
    let mut stats = filter_statistics(arena, side.stats.clone(), predicates, &mut work).unwrap();
    stats.filter = None;
    Side {
        stats,
        classes: side.classes.clone(),
    }
}

fn close(actual: f64, expected: f64) {
    assert!(
        (actual - expected).abs() <= expected.abs() * 1e-6,
        "{actual} != {expected}"
    );
}

fn both(side: &Side, expected: f64) {
    close(side.stats.output_row_count, expected);
    close(side.grounded().expect("grounded rows"), expected);
}

#[test]
fn one_key_discounts_its_nulls() {
    let left = relation(100., &[(1, Some(10.), Some(0.2))]);
    let right = relation(50., &[(2, Some(10.), Some(0.))]);
    let joined = on(BinOp::Eq, &left, &right, &[(1, 2)]);
    both(&joined, 400.);
    for column in [1, 2] {
        assert_eq!(joined.stat(column).estimated_null_fraction(), Some(0.));
        assert_eq!(joined.stat(column).grounded.nulls, Some(0.));
        assert_eq!(joined.stat(column).base_rows, Some(50.));
    }
}

#[test]
fn q9_two_keys_use_the_quarter_power() {
    let lineitem = relation(
        6_000_000.,
        &[(1, Some(200_000.), Some(0.)), (2, Some(10_000.), Some(0.))],
    );
    let partsupp = relation(
        800_000.,
        &[(3, Some(200_000.), Some(0.)), (4, Some(10_000.), Some(0.))],
    );
    both(
        &on(BinOp::Eq, &lineitem, &partsupp, &[(1, 3), (2, 4)]),
        2_400_000.,
    );
}

#[test]
fn same_input_equality_reduces_rows_once() {
    let a = relation(
        10_000.,
        &[(1, Some(10.), Some(0.)), (2, Some(100.), Some(0.))],
    );
    let b = relation(100., &[(3, Some(50.), Some(0.))]);
    let a = filtered(&a, BinOp::Eq, 1, 2).equal(1, 2);
    both(&a, 100.);
    assert_eq!(a.stat(2).trusted_ndv_value(), Some(10.));
    both(&on(BinOp::Eq, &a, &b, &[(1, 3), (2, 3)]), 200.);
    both(&on(BinOp::Eq, &a, &b, &[(2, 3)]), 200.);
}

#[test]
fn chained_and_repeated_equalities_count_every_ndv_but_the_smallest() {
    let input = relation(
        1_000_000.,
        &[
            (1, Some(10.), Some(0.)),
            (2, Some(100.), Some(0.)),
            (3, Some(1000.), Some(0.)),
        ],
    );
    for pairs in [
        &[(1, 2), (2, 3)][..],
        &[(3, 1), (2, 1)],
        &[(1, 2), (2, 1), (2, 3), (1, 3)],
    ] {
        let mut arena = ScalarArena::new();
        let predicates = keys(&mut arena, BinOp::Eq, pairs);
        both(&filtered_by(&arena, &input, &predicates), 10.);
    }
}

#[test]
fn same_input_equality_without_a_count_keeps_grounded_rows() {
    for missing in [1, 2] {
        let ndv = |column| (column != missing).then_some(100.);
        let a = relation(10_000., &[(1, ndv(1), Some(0.)), (2, ndv(2), Some(0.))]);
        let a = filtered(&a, BinOp::Eq, 1, 2);
        close(a.stats.output_row_count, 2500.);
        assert_eq!(a.grounded(), Some(10_000.));
    }
}

#[test]
fn null_pairs_survive_a_null_safe_join() {
    let left = relation(1000., &[(1, Some(500.), Some(0.5))]);
    let right = relation(1000., &[(2, Some(500.), Some(0.5))]);
    let joined = on(BinOp::EqForNull, &left, &right, &[(1, 2)]);
    close(joined.stats.output_row_count, 250_500.);
    assert_eq!(joined.grounded(), None);
    let mut arena = ScalarArena::new();
    let child = column(&mut arena, 1);
    let is_null = arena.intern(
        ScalarNode::IsNull {
            child,
            negated: false,
        },
        FunctionValueType::new(DataType::Boolean, false),
    );
    let nulls = filtered_by(&arena, &joined, &[is_null]);
    close(nulls.stats.output_row_count, 250_000.);
}

#[test]
fn null_safe_boundaries_stay_finite() {
    let join = |l: Option<f64>, r: Option<f64>, op| {
        let left = relation(1000., &[(1, Some(100.), l)]);
        let right = relation(1000., &[(2, Some(100.), r)]);
        on(op, &left, &right, &[(1, 2)])
    };
    let none = join(Some(1.), Some(0.), BinOp::EqForNull);
    assert_eq!(none.stats.output_row_count, 0.);
    close(
        join(Some(1.), Some(1.), BinOp::EqForNull)
            .stats
            .output_row_count,
        1_000_000.,
    );
    for other in [Some(0.25), None] {
        let safe = join(Some(0.), other, BinOp::EqForNull);
        let plain = join(Some(0.), other, BinOp::Eq);
        assert_eq!(safe.stats.output_row_count, plain.stats.output_row_count);
        assert_eq!(safe.stats.grounded_rows, plain.stats.grounded_rows);
        assert_eq!(safe.stat(2).grounded.nulls, Some(0.));
        assert_eq!(safe.stats.row_count_confidence, Confidence::Estimated);
    }
    let unknown = join(Some(0.25), None, BinOp::EqForNull);
    assert_eq!(unknown.stats.row_count_confidence, Confidence::Fallback);
    assert_eq!(unknown.stat(1).estimated_null_fraction(), None);
    assert_eq!(unknown.grounded(), None);
}

#[test]
fn a_key_without_counts_adds_one_discount_to_counted_keys() {
    let left = relation(
        100_000.,
        &[(1, Some(100_000.), Some(0.)), (2, None, Some(0.))],
    );
    let right = relation(
        100_000.,
        &[(3, Some(100_000.), Some(0.)), (4, None, Some(0.))],
    );
    let joined = on(BinOp::Eq, &left, &right, &[(1, 3), (2, 4)]);
    close(joined.stats.output_row_count, 90_000.);
    close(joined.grounded().unwrap(), 100_000.);
    assert_eq!(joined.stats.row_count_confidence, Confidence::Fallback);
}

#[test]
fn every_missing_count_uses_the_unfiltered_relation() {
    for (orders, customers) in [
        (None, None),
        (Some(1_000_000.), None),
        (None, Some(100_000.)),
    ] {
        let o = relation(10_000_000., &[(1, orders, Some(0.))]);
        let c = relation(100_000., &[(2, customers, Some(0.))]).filtered_from(1_000_000.);
        let joined = on(BinOp::Eq, &o, &c, &[(1, 2)]);
        close(joined.stats.output_row_count, 1_000_000.);
        assert_eq!(joined.grounded(), None);
        assert_eq!(joined.stats.row_count_confidence, Confidence::Fallback);
    }
}

#[test]
fn the_unfiltered_size_survives_joins_and_renames() {
    let side = |column| relation(100_000., &[(column, None, Some(0.))]).filtered_from(1_000_000.);
    let ab = on(BinOp::Eq, &side(1), &side(2), &[(1, 2)]);
    close(ab.stats.output_row_count, 10_000.);
    let c = relation(1_000_000., &[(3, None, Some(0.))]);
    close(
        on(BinOp::Eq, &ab, &c, &[(2, 3)]).stats.output_row_count,
        10_000.,
    );

    let mut arena = ScalarArena::new();
    let expr = column(&mut arena, 1);
    let renamed = Side {
        stats: project_statistics(
            &arena,
            ab.stats.clone(),
            &[crate::optimizer::operator::ScalarProjectItem {
                expr,
                output_name: "renamed".into(),
                output_column_id: id(9),
                expr_display: None,
            }],
        ),
        classes: Default::default(),
    };
    close(
        on(BinOp::Eq, &renamed, &c, &[(9, 3)])
            .stats
            .output_row_count,
        10_000.,
    );
}

#[test]
fn a_computed_key_uses_its_largest_relation_and_is_never_grounded() {
    let mut arena = ScalarArena::new();
    let (x, y, k) = (
        column(&mut arena, 1),
        column(&mut arena, 2),
        column(&mut arena, 3),
    );
    let sum = compare(&mut arena, BinOp::Add, x, y);
    let key = compare(&mut arena, BinOp::Eq, sum, k);
    let mut left = relation(1000., &[(1, Some(10.), Some(0.)), (2, Some(10.), Some(0.))]);
    left.stats
        .column_statistics
        .get_mut(&id(2))
        .unwrap()
        .base_rows = Some(5000.);
    let right = relation(8000., &[(3, Some(100.), Some(0.))]);
    let joined = estimate(&arena, JoinKind::Inner, &left, &right, &[key]);
    close(joined.stats.output_row_count, 1000. * 8000. / 5000.);
    assert_eq!(joined.grounded(), None);
}

#[test]
fn joined_keys_share_bounds_counts_and_their_whole_class() {
    let bounded = |side: &mut Side, column, bounds: (f64, f64)| {
        let stat = side.stats.column_statistics.get_mut(&id(column)).unwrap();
        (stat.min_value, stat.max_value) = bounds;
        stat.grounded.bounds = Some(bounds);
    };
    let mut left = relation(
        1000.,
        &[(1, Some(100.), Some(0.)), (2, Some(100.), Some(0.))],
    )
    .equal(1, 2);
    bounded(&mut left, 1, (0., 100.));
    bounded(&mut left, 2, (0., 100.));
    let mut right = relation(1000., &[(3, Some(80.), Some(0.))]);
    bounded(&mut right, 3, (50., 150.));
    let joined = on(BinOp::Eq, &left, &right, &[(1, 3)]);
    for column in [1, 2, 3] {
        let stat = joined.stat(column);
        assert_eq!((stat.min_value, stat.max_value), (50., 100.));
        assert_eq!(stat.trusted_ndv_value(), Some(40.));
        assert_eq!(stat.grounded.ndv, Some(40.));
        assert_eq!(stat.grounded.bounds, Some((50., 100.)));
    }
}

#[test]
fn outer_joins_keep_their_preserved_rows_and_values() {
    let left = relation(1000., &[(1, Some(1000.), Some(0.))]);
    let right = relation(10., &[(2, Some(10.), Some(0.))]);
    let mut arena = ScalarArena::new();
    let conjuncts = keys(&mut arena, BinOp::Eq, &[(1, 2)]);
    for (kind, rows) in [
        (JoinKind::Inner, 10.),
        (JoinKind::LeftOuter, 1000.),
        (JoinKind::RightOuter, 10.),
        (JoinKind::FullOuter, 1000.),
    ] {
        both(&estimate(&arena, kind, &left, &right, &conjuncts), rows);
    }
    let outer = estimate(&arena, JoinKind::LeftOuter, &left, &right, &conjuncts);
    assert_eq!(outer.stat(1).trusted_ndv_value(), Some(1000.));
    assert_eq!(outer.stat(1).grounded.nulls, Some(0.));
    assert_eq!(outer.stat(2).grounded.nulls, None);
}

#[test]
fn saturated_products_are_low_confidence_and_never_grounded() {
    let left = relation(1e12, &[(1, Some(10.), Some(0.))]);
    let right = relation(1e12, &[(2, Some(10.), Some(0.))]);
    let joined = on(BinOp::Eq, &left, &right, &[(1, 2)]);
    assert!(joined.stats.output_row_count.is_finite());
    assert_eq!(joined.stats.row_count_confidence, Confidence::Fallback);
    assert_eq!(joined.grounded(), None);
    // The cross product alone would saturate, the join does not.
    let left = relation(1e12, &[(1, Some(1e12), Some(0.))]);
    let right = relation(1e12, &[(2, Some(1e12), Some(0.))]);
    both(&on(BinOp::Eq, &left, &right, &[(1, 2)]), 1e12);
}

/// Compare the split's private statistics with the full Memo path, including
/// the column estimates that will be read by the next join.
#[test]
fn written_and_enumerated_joins_agree_on_matches_and_pair_counts() {
    let mut memo = Memo::new();
    let left = relation(
        100.,
        &[(1, Some(100.), Some(0.)), (2, Some(100.), Some(0.))],
    );
    let right = relation(
        1000.,
        &[(3, Some(10.), Some(0.)), (4, Some(100.), Some(0.))],
    );
    let key = keys(&mut memo.scalars, BinOp::Eq, &[(1, 3)])[0];
    let different = keys(&mut memo.scalars, BinOp::Ne, &[(2, 4)])[0];
    let complete = memo.scalars.test_intern_operator(
        crate::common::BooleanOp::And,
        key,
        different,
        DecimalOverflowPolicy::OutputNull,
    );
    let left_group = left.register(&mut memo);
    let mut check = |kind, right: &Side, on, cost, grounded| {
        let expr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalJoin(crate::optimizer::operator::LogicalJoinOp {
                join_type: kind,
                output_columns: None,
                condition: Some(on),
                naa_author: (kind == JoinKind::NullAwareLeftAnti).then_some(
                    crate::common::naa::NaaAuthorFacts {
                        update_target: false,
                        canonical_json: false,
                        member_relation: novarocks_scalar_types::KeyRelation::Equal,
                        comparison: key,
                        eligibility: None,
                    },
                ),
            }),
            children: vec![left_group, right.register(&mut memo)],
        };
        let written = derive_statistics(&expr, &memo, &empty_stats_input());
        let control = crate::optimizer::test_optimizer_control();
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate).unwrap();
        let split = estimate_logical_join(
            &memo.scalars,
            kind,
            left.input(),
            right.input(),
            Some(on),
            &mut work,
        )
        .unwrap();
        work.finish().unwrap();
        close(split.output_row_count, cost);
        close(split.grounded_rows.value().unwrap(), grounded);
        assert_eq!(written.output_row_count, split.output_row_count);
        assert_eq!(written.row_count_confidence, split.row_count_confidence);
        assert_eq!(written.grounded_rows, split.grounded_rows);
        assert_eq!(written.row_layout, split.row_layout);
        for column in &written.row_layout {
            let a = &written.column_statistics[column];
            let b = &split.column_statistics[column];
            assert_eq!(a.ndv, b.ndv);
            assert_eq!(a.grounded.ndv, b.grounded.ndv);
            assert_eq!(a.base_rows, b.base_rows);
        }
        split
    };
    // A thousand matching pairs cannot increase the hundred retained rows.
    check(JoinKind::Inner, &right, key, 1000., 1000.);
    let semi = check(JoinKind::LeftSemi, &right, key, 100., 100.);
    assert_eq!(semi.row_layout, [id(1), id(2)]);
    // The unknown comparison discounts cost once and supplies no row evidence.
    check(JoinKind::LeftSemi, &right, complete, 25., 100.);
    for kind in [JoinKind::LeftAnti, JoinKind::NullAwareLeftAnti] {
        let anti = check(kind, &right, key, 40., 100.);
        assert_eq!(anti.row_layout, [id(1), id(2)]);
        assert_eq!(anti.row_count_confidence, Confidence::Fallback);
    }
    let mark = JoinKind::LeftMark {
        mark: id(5),
        nullable: true,
    };
    assert_eq!(
        check(mark, &right, key, 100., 100.).row_layout,
        [id(1), id(2), id(5)]
    );
    let small = relation(10., &[(3, Some(10.), Some(0.))]);
    let filtered = check(JoinKind::LeftSemi, &small, key, 10., 10.);
    assert_eq!(filtered.column_statistics[&id(2)].grounded.ndv, Some(10.));
}

#[test]
fn logical_hash_and_nested_loop_joins_agree() {
    let mut memo = Memo::new();
    let left =
        relation(5000., &[(1, Some(500.), Some(0.1)), (2, None, Some(0.2))]).register(&mut memo);
    let right =
        relation(800., &[(3, Some(700.), Some(0.)), (4, Some(9.), Some(0.5))]).register(&mut memo);
    let arena = &mut memo.scalars;
    let (a, b, c, d) = (
        column(arena, 1),
        column(arena, 2),
        column(arena, 3),
        column(arena, 4),
    );
    let (equal, safe) = (
        compare(arena, BinOp::Eq, a, c),
        compare(arena, BinOp::EqForNull, d, b),
    );
    let less = compare(arena, BinOp::Lt, a, d);
    let mut and = |l, r| {
        arena.test_intern_operator(
            crate::common::BooleanOp::And,
            l,
            r,
            DecimalOverflowPolicy::OutputNull,
        )
    };
    let tail = and(safe, less);
    let condition = and(equal, tail);
    let hash_key = PhysicalHashJoinEqCondition {
        facts: HashJoinKeyFacts::new(true),
        left: a,
        right: c,
        null_safe: false,
        match_relation: novarocks_scalar_types::JoinKeyMatch::Grouping,
    };
    for kind in [JoinKind::Inner, JoinKind::LeftOuter, JoinKind::FullOuter] {
        let ops = [
            Operator::LogicalJoin(crate::optimizer::operator::LogicalJoinOp {
                output_columns: None,
                naa_author: None,
                join_type: kind,
                condition: Some(condition),
            }),
            Operator::PhysicalNestLoopJoin(crate::optimizer::operator::PhysicalNestLoopJoinOp {
                member: None,
                join_type: kind,
                condition: Some(condition),
            }),
            Operator::PhysicalHashJoin(PhysicalHashJoinOp {
                join_type: kind,
                build_side: HashJoinBuildSide::Right,
                distribution: JoinDistribution::Broadcast,
                condition: novarocks_physical_plan::HashJoinCondition::Ordinary {
                    keys: vec![hash_key.clone()],
                    residual: Some(tail),
                },
            }),
        ];
        let results = ops.map(|op| {
            let expr = MExpr {
                id: 0,
                op,
                children: vec![left, right],
            };
            let stats = derive_statistics(&expr, &memo, &empty_stats_input());
            let mut columns: Vec<_> = stats
                .column_statistics
                .iter()
                .map(|(id, stat)| (*id, format!("{stat:?}")))
                .collect();
            columns.sort();
            (stats.output_row_count, stats.grounded_rows, columns)
        });
        assert_eq!(results[0], results[1]);
        assert_eq!(results[0], results[2]);
    }
}
