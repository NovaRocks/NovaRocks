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
use crate::optimizer::{scalar::HashableLiteral, test_optimizer_control};
use arrow::datatypes::DataType;
use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType};

fn work() -> CompileCheckpoints<'static> {
    CompileCheckpoints::try_new(test_optimizer_control(), CompilePhase::Validate).unwrap()
}

fn column(arena: &mut ScalarArena, n: u32, ty: DataType) -> ScalarId {
    arena.intern(
        ScalarNode::ColumnRef(ColumnId::new_for_test(n)),
        FunctionValueType::new(ty, true),
    )
}

fn compare(arena: &mut ScalarArena, col: ScalarId, op: BinOp, v: LiteralValue) -> ScalarId {
    let lit = arena.intern(
        ScalarNode::Literal(HashableLiteral(v)),
        arena.value_type(col).clone(),
    );
    arena.test_intern_operator(op, col, lit, DecimalOverflowPolicy::OutputNull)
}

fn or(arena: &mut ScalarArena, left: ScalarId, right: ScalarId) -> ScalarId {
    arena.intern(
        ScalarNode::BooleanConnective {
            op: BooleanOp::Or,
            left,
            right,
        },
        FunctionValueType::new(DataType::Boolean, true),
    )
}

#[test]
fn merge_sets_only_within_their_column_and_boolean_scope() {
    let mut a = ScalarArena::new();
    let c = column(&mut a, 1, DataType::Int64);
    let d = column(&mut a, 2, DataType::Int64);
    let x = compare(&mut a, c, BinOp::Eq, LiteralValue::Int(1));
    let y = compare(&mut a, c, BinOp::Eq, LiteralValue::Int(2));
    let z = compare(&mut a, d, BinOp::Eq, LiteralValue::Int(2));
    let pair = or(&mut a, x, y);
    let repeated = or(&mut a, pair, y);
    let range = compare(&mut a, c, BinOp::Gt, LiteralValue::Int(1));
    for ids in [[range, repeated], [repeated, range], [pair, y]] {
        let Term::Column(t, Rule::Set(set)) = normalize(&a, &ids, &mut work()).unwrap() else {
            panic!()
        };
        assert_eq!(t.column, ColumnId::new_for_test(1));
        assert_eq!(set, Members::from([(Key::Integer(2), Some(2.))]));
    }
    let cross = or(&mut a, x, z);
    assert!(matches!(
        parse(&a, cross, &mut work()).unwrap(),
        Term::Or(..)
    ));
    let mixed = or(&mut a, pair, range);
    assert!(matches!(
        parse(&a, mixed, &mut work()).unwrap(),
        Term::Or(..)
    ));
    let txt = column(&mut a, 3, DataType::Utf8);
    let asia = compare(&mut a, txt, BinOp::Eq, LiteralValue::String("ASIA".into()));
    let eu = compare(
        &mut a,
        txt,
        BinOp::Eq,
        LiteralValue::String("EUROPE".into()),
    );
    let union = or(&mut a, asia, eu);
    let Term::Column(_, Rule::Set(set)) = parse(&a, union, &mut work()).unwrap() else {
        panic!()
    };
    assert_eq!(set.len(), 2);
    assert_eq!(Point::float(-0.).key, Point::float(0.).key);
    assert_eq!(Point::float(f64::NAN).key, Point::float(-f64::NAN).key);
}

fn estimate_rule(lane: Lane, c: GroundedColumn, r: Rule) -> Estimate {
    let mut arena = ScalarArena::new();
    let expr = column(&mut arena, 1, DataType::Int64);
    estimate::column(
        &arena,
        lane,
        Target::new(&arena, expr).unwrap(),
        &r,
        c,
        &mut work(),
    )
    .unwrap()
}
fn set(items: &[i128]) -> Members {
    items
        .iter()
        .map(|&n| (Key::Integer(n), Some(n as f64)))
        .collect()
}
fn interval(lo: Option<i128>, hi: Option<i128>) -> Rule {
    Rule::Interval(Range {
        low: lo.map(|n| Bound {
            point: Point::integer(n),
            inclusive: true,
        }),
        high: hi.map(|n| Bound {
            point: Point::integer(n),
            inclusive: false,
        }),
    })
}
fn close(a: f64, b: f64) {
    assert!((a - b).abs() < 1e-10, "actual {a}, expected {b}");
}

#[test]
fn sets_and_negations_only_charge_nulls_once() {
    let c = GroundedColumn {
        ndv: Some(10.),
        bounds: None,
        nulls: Some(0.2),
    };
    for (rule, cost, grounded) in [
        (Rule::Set(set(&[1])), 0.08, 0.08),
        (Rule::Set(set(&[1, 1, 2])), 0.16, 0.16),
        (
            Rule::Exclude {
                values: set(&[1]),
                list: false,
                has_null: false,
            },
            0.72,
            0.8,
        ),
        (
            Rule::Exclude {
                values: set(&[1, 1]),
                list: true,
                has_null: false,
            },
            0.72,
            1.,
        ),
        (
            Rule::Exclude {
                values: set(&[1]),
                list: true,
                has_null: true,
            },
            0.,
            1.,
        ),
        (Rule::Null(false), 0.8, 0.8),
        (Rule::Null(true), 0.2, 0.2),
    ] {
        close(estimate_rule(Lane::Cost, c, rule.clone()).ratio, cost);
        close(estimate_rule(Lane::Grounded, c, rule).ratio, grounded);
    }
    for (z, cost, g) in [(None, 0.9, 1.), (Some(0.), 1., 1.), (Some(0.2), 0.8, 0.8)] {
        let facts = GroundedColumn {
            nulls: z,
            ..Default::default()
        };
        close(
            estimate_rule(Lane::Cost, facts, Rule::Null(false)).ratio,
            cost,
        );
        close(
            estimate_rule(Lane::Grounded, facts, Rule::Null(false)).ratio,
            g,
        );
        for (values, d, fraction) in [(set(&[1]), Some(1.), 0.25), (set(&[1, 2]), None, 0.5)] {
            for (lane, ratio) in [(Lane::Cost, fraction), (Lane::Grounded, g)] {
                let result = estimate_rule(lane, facts, Rule::Set(values.clone()));
                close(result.ratio, ratio);
                assert_eq!(result.columns[&ColumnId::new_for_test(1)].ndv, d);
            }
        }
    }
}

#[test]
fn ranges_interpolate_after_intersection_and_use_the_strict_density_threshold() {
    for lane in [Lane::Cost, Lane::Grounded] {
        for (width, lo, hi, d, ratio) in [
            (100, Some(20), Some(50), Some(101.), 0.3),
            (2525, Some(0), Some(365), None, 365. / 2525.),
            (2525, Some(0), Some(28), Some(2526.), 28. / 2525.),
            (1_000_000, None, Some(10), Some(2.), 1.),
            (1_000_000, None, Some(10), None, 1e-5),
            (
                864_000_000_000_i64,
                Some(86_400_000_000),
                Some(172_800_000_000),
                Some(864000.),
                1.,
            ),
            (
                864_000_000,
                Some(86_400_000),
                Some(172_800_000),
                Some(864000.),
                0.1,
            ),
            (
                864_000_000_000_i64,
                Some(86_400_000_000),
                Some(172_800_000_000),
                None,
                0.1,
            ),
            (100, Some(101), None, Some(101.), 0.),
            (100, Some(100), None, Some(101.), 1. / 101.),
            (100, Some(3), Some(3), None, 0.),
        ] {
            let c = GroundedColumn {
                ndv: d,
                bounds: Some((0., width as f64)),
                nulls: Some(0.),
            };
            close(estimate_rule(lane, c, interval(lo, hi)).ratio, ratio);
        }
    }
}

#[test]
fn mixed_union_uses_original_members_in_both_orders() {
    let mut a = ScalarArena::new();
    let id = column(&mut a, 1, DataType::Int64);
    let t = Target::new(&a, id).unwrap();
    let mut stat = ColumnStatistic::for_test_with_ndv(4., Confidence::Exact);
    stat.min_value = 1.;
    stat.max_value = 4.;
    stat.grounded = GroundedColumn {
        bounds: Some((1., 4.)),
        ndv: Some(4.),
        nulls: Some(0.),
    };
    let columns = HashMap::from([(t.column, stat)]);
    for (items, expected) in [([1, 4], 5. / 6.), ([1, 2], 7. / 12.)] {
        for reverse in [false, true] {
            let mut x = AstBox::new(Term::Column(t, Rule::Set(set(&items))));
            let mut y = AstBox::new(Term::Column(
                t,
                Rule::Interval(Range {
                    low: Some(Bound {
                        point: Point::integer(2),
                        inclusive: true,
                    }),
                    high: Some(Bound {
                        point: Point::integer(3),
                        inclusive: true,
                    }),
                }),
            ));
            if reverse {
                std::mem::swap(&mut x, &mut y);
            }
            let term = Term::Or(x, y);
            for lane in [Lane::Grounded, Lane::Cost] {
                let e = group::Input {
                    arena: &a,
                    lane,
                    columns: &columns,
                }
                .evaluate(&term, &HashMap::new(), &mut work())
                .unwrap();
                close(e.ratio, expected);
            }
        }
    }
}
