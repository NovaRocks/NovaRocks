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
//! Taking projections apart and computing them on the inputs of a join.

use super::*;
use crate::common::BinOp;
use crate::optimizer::join_graph::fixtures::*;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::rules::subquery::assert_true;
use crate::optimizer::test_optimizer_control as control;
use arrow::datatypes::DataType;
use novarocks_scalar_types::FunctionValueType;

fn ids(layers: &[Layer]) -> Vec<Vec<u32>> {
    layers
        .iter()
        .map(|layer| layer.iter().map(|item| item.output_column_id.0).collect())
        .collect()
}

fn output_columns(ids: &[u32]) -> Vec<OutputColumn> {
    ids.iter()
        .map(|&column| OutputColumn {
            column_id: id(column),
            name: format!("c{column}"),
            value_type: FunctionValueType::new(DataType::Int64, true),
            is_internal: false,
        })
        .collect()
}

/// `column op value`.
fn bound(arena: &mut ScalarArena, column: u32, op: BinOp, value: i64) -> ScalarId {
    let (left, right) = (self::column(arena, column), int(arena, value));
    compare(arena, op, left, right)
}

/// `value / column`.
fn share(arena: &mut ScalarArena, value: i64, column: u32) -> ScalarId {
    let (left, right) = (int(arena, value), self::column(arena, column));
    compare(arena, BinOp::Div, left, right)
}

/// The row check of a scalar subquery.
fn internal_assertion(arena: &mut ScalarArena, column: u32) -> ScalarId {
    let checked = bound(arena, column, BinOp::Le, 1);
    let catalog = sql_catalog![System].snapshot();
    let policy = novarocks_scalar_types::DecimalOverflowPolicy::OutputNull;
    assert_true(
        catalog.as_ref(),
        arena,
        checked,
        "one row",
        policy,
        control(),
    )
    .unwrap()
}

/// Put the steps above a plan.
fn build(arena: &mut ScalarArena, input: OptExpr, steps: &[InputStep]) -> OptExpr {
    steps.iter().fold(input, |plan, step| match step {
        InputStep::Filter(terms) => filter(arena, terms, plan),
        InputStep::Project(items) => project(items.clone(), plan),
    })
}

fn outline(steps: &[InputStep]) -> Vec<Result<Vec<u32>, usize>> {
    steps
        .iter()
        .map(|step| match step {
            InputStep::Filter(terms) => Err(terms.len()),
            InputStep::Project(items) => {
                Ok(items.iter().map(|item| item.output_column_id.0).collect())
            }
        })
        .collect()
}

#[test]
fn renamed_columns_are_followed_to_the_bottom() {
    let mut arena = ScalarArena::new();
    let nullable = column(&mut arena, 1);
    let required = |arena: &mut ScalarArena, column| {
        arena.intern(
            ScalarNode::ColumnRef(id(column)),
            FunctionValueType::new(DataType::Int64, false),
        )
    };
    let second = column(&mut arena, 11);
    // SELECT 1 AS c11, 1 AS c12, 2 FROM ..., then SELECT 11 AS c21
    let kept = item(2, column(&mut arena, 2));
    let lower = cross(
        &arena,
        &[item(11, nullable), item(12, nullable), kept],
        &columns(&[1, 2]),
    )
    .unwrap();
    let upper = cross(&arena, &[item(21, second)], &columns(&[11, 12, 2])).unwrap();
    assert!(lower.computed.is_empty() && upper.computed.is_empty());
    let mut renames = Renames::default();
    renames.add(&lower);
    let before = renames.len();
    renames.add(&upper);
    assert_eq!(renames.len(), 3);
    for (from, to) in [(21, 1), (12, 1), (11, 1), (2, 2), (7, 7)] {
        assert_eq!(renames.base(&arena, id(from)), id(to));
        // The reference stays non-null, whatever the projection said.
        let (read, expected) = (required(&mut arena, from), required(&mut arena, to));
        let restored = renames.restore(&mut arena, read, control()).unwrap();
        assert_eq!(restored, expected);
    }
    let read = compared(&mut arena, 21, BinOp::Lt, 2);
    let expected = compared(&mut arena, 1, BinOp::Lt, 2);
    assert_eq!(
        renames.restore(&mut arena, read, control()).unwrap(),
        expected
    );
    renames.truncate(before);
    assert_eq!(renames.base(&arena, id(21)), id(21));
    assert_eq!(renames.base(&arena, id(11)), id(1));
}

#[test]
fn a_rename_that_changes_the_type_is_an_error() {
    let mut arena = ScalarArena::new();
    let source = column(&mut arena, 1);
    let crossing = cross(&arena, &[item(11, source)], &columns(&[1])).unwrap();
    let mut renames = Renames::default();
    renames.add(&crossing);
    let read = typed_column(&mut arena, 11, DataType::Utf8);
    assert!(renames.restore(&mut arena, read, control()).is_err());
}

#[test]
fn one_unmovable_item_keeps_the_whole_projection() {
    let mut arena = ScalarArena::new();
    let below = columns(&[1, 2]);
    let renamed = item(11, column(&mut arena, 1));
    let random = item(12, random_below_one(&mut arena));
    let outside = item(12, column(&mut arena, 3));
    // An output that reuses the id of another column below.
    let reused = item(1, column(&mut arena, 2));
    let unnamed = ScalarProjectItem {
        output_column_id: ColumnId::UNSET,
        ..renamed.clone()
    };
    for blocked in [random, outside, reused, unnamed, renamed.clone()] {
        assert!(cross(&arena, &[renamed.clone(), blocked], &below).is_none());
    }
    assert!(cross(&arena, &[renamed], &below).is_some());
}

#[test]
fn an_internal_assertion_keeps_the_whole_projection() {
    let mut arena = ScalarArena::with_test_catalog(sql_catalog![Numeric, System, Value]);
    let renamed = item(11, column(&mut arena, 1));
    let asserted = item(12, internal_assertion(&mut arena, 1));
    assert!(cross(&arena, &[renamed, asserted], &columns(&[1])).is_none());
}

#[test]
fn computed_columns_follow_what_they_read() {
    let mut arena = ScalarArena::new();
    let (left, right) = (columns(&[1, 2]), columns(&[5]));
    let two = int(&mut arena, 2);
    let weight = column(&mut arena, 2);
    let double = item(11, compare(&mut arena, BinOp::Mul, weight, two));
    let next = {
        let (w1, one) = (column(&mut arena, 11), int(&mut arena, 1));
        item(12, compare(&mut arena, BinOp::Add, w1, one))
    };
    let far = item(13, share(&mut arena, 100, 5));
    let constant = item(14, two);
    let split = |arena: &ScalarArena, layers| {
        split_layers(arena, layers, &Renames::default(), &left, &right)
            .map(|[left, right]| (ids(&left), ids(&right)))
    };
    let layers = vec![
        vec![double.clone(), far.clone()],
        vec![constant],
        vec![next.clone()],
    ];
    assert_eq!(
        split(&arena, layers),
        Some((vec![vec![11], vec![14], vec![12]], vec![vec![13]]))
    );
    // Reads one computed column of each side.
    let both = {
        let (a, b) = (column(&mut arena, 12), column(&mut arena, 13));
        item(15, compare(&mut arena, BinOp::Add, a, b))
    };
    let layers = vec![vec![double, far], vec![next], vec![both]];
    assert_eq!(split(&arena, layers), None);
}

#[test]
fn computed_columns_read_through_renamed_ones() {
    let mut arena = ScalarArena::new();
    let source = column(&mut arena, 5);
    let crossing = cross(&arena, &[item(11, source)], &columns(&[1, 5])).unwrap();
    let mut renames = Renames::default();
    renames.add(&crossing);
    let layers = vec![vec![item(12, share(&mut arena, 100, 11))]];
    let split = split_layers(&arena, layers, &renames, &columns(&[1]), &columns(&[5]));
    let [left, right] = split.unwrap();
    assert!(left.is_empty());
    assert_eq!(ids(&right), [[12]]);
}

/// The orders of the running example: from, to, weight.
fn orders() -> Tables {
    Tables::default().with(
        [1, 2, 3],
        &[
            [Some(1), Some(1), Some(1)],
            [Some(2), Some(2), Some(1)],
            [Some(3), Some(3), Some(1)],
            [Some(3), Some(1), Some(0)],
        ],
    )
}

fn steps(
    arena: &mut ScalarArena,
    layers: Vec<Layer>,
    conditions: Vec<ScalarId>,
    needed: &[u32],
) -> Vec<InputStep> {
    let input = output_columns(&[1, 2, 3]);
    let needed = columns(needed);
    input_steps(arena, input, layers, conditions, &needed, control()).unwrap()
}

#[test]
fn a_filter_runs_before_the_columns_it_does_not_read() {
    let mut arena = ScalarArena::new();
    let same_city = equal(&mut arena, 1, 2);
    let ratio = item(11, share(&mut arena, 100, 3));
    let small = bound(&mut arena, 11, BinOp::Lt, 500);
    let steps = steps(
        &mut arena,
        vec![vec![ratio]],
        vec![small, same_city],
        &[1, 11],
    );
    // The destination ends at the first filter and weight at the ratio.
    assert_eq!(outline(&steps), [Err(1), Ok(vec![1, 11]), Err(1)]);
    assert_eq!(steps[0], InputStep::Filter(vec![same_city]));
    let plan = build(&mut arena, scan(&[1, 2, 3]), &steps);
    let rows = orders().try_run(&arena, &plan).unwrap();
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|row| row[&id(11)] == Some(100)));
}

#[test]
fn a_filter_between_two_projections_protects_the_upper_one() {
    for reads_inner in [true, false] {
        let mut arena = ScalarArena::new();
        // SELECT 100 / v.weight FROM (SELECT coalesce(weight, 0) AS weight,
        // weight AS raw FROM o) v WHERE v.weight <> 0, or 100 / v.raw
        let weight = item(11, or_else(&mut arena, 3, 0));
        let ratio = item(12, share(&mut arena, 100, if reads_inner { 11 } else { 3 }));
        let guard = bound(&mut arena, 11, BinOp::Ne, 0);
        let steps = steps(
            &mut arena,
            vec![vec![weight.clone()], vec![ratio.clone()]],
            vec![guard],
            &[1, 12],
        );
        let after_weight = if reads_inner {
            vec![1, 11]
        } else {
            vec![1, 3, 11]
        };
        assert_eq!(outline(&steps), [Ok(after_weight), Err(1), Ok(vec![1, 12])]);
        let plan = build(&mut arena, scan(&[1, 2, 3]), &steps);
        let rows = orders().try_run(&arena, &plan).unwrap();
        let total: i64 = rows.iter().map(|row| row[&id(12)].unwrap()).sum();
        assert_eq!((rows.len(), total), (3, 300));
        // Computing everything first divides by zero.
        let all = project(
            vec![weight, ratio],
            project(
                vec![
                    item(1, column(&mut arena, 1)),
                    item(3, column(&mut arena, 3)),
                    item(11, column(&mut arena, 3)),
                ],
                scan(&[1, 2, 3]),
            ),
        );
        assert_eq!(orders().try_run(&arena, &all), Err(DivisionByZero));
    }
}

#[test]
fn an_input_without_layers_drops_spent_columns_after_filtering() {
    let mut arena = ScalarArena::new();
    let same_city = equal(&mut arena, 1, 2);
    assert!(steps(&mut arena, vec![], vec![], &[1, 2, 3]).is_empty());
    assert_eq!(
        outline(&steps(&mut arena, vec![], vec![], &[1])),
        [Ok(vec![1])]
    );
    let filtered = steps(&mut arena, vec![], vec![same_city], &[1]);
    assert_eq!(outline(&filtered), [Err(1), Ok(vec![1])]);
    assert_eq!(filtered[0], InputStep::Filter(vec![same_city]));
    let plan = build(&mut arena, scan(&[1, 2, 3]), &filtered);
    let rows = orders().run(&arena, &plan);
    assert_eq!(rows.len(), 3);
    assert!(
        rows.iter()
            .all(|row| row.len() == 1 && row.contains_key(&id(1)))
    );
    // Nobody reads the computed column, so nothing computes it.
    let unused = item(11, share(&mut arena, 100, 3));
    assert_eq!(
        outline(&steps(&mut arena, vec![vec![unused]], vec![], &[1])),
        [Ok(vec![1])]
    );
}

#[test]
fn a_projection_keeps_only_columns_the_input_still_has() {
    let mut arena = ScalarArena::new();
    let ratio = item(11, share(&mut arena, 100, 3));
    let steps = steps(&mut arena, vec![vec![ratio]], vec![], &[1, 9, 11]);
    // Column 9 is needed by some other input.
    assert_eq!(outline(&steps), [Ok(vec![1, 11])]);
}
