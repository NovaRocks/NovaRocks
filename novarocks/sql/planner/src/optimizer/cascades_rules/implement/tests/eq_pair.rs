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

use super::super::*;
use crate::analysis::{ExprKind, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarId};

use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use arrow::datatypes::DataType;

fn col_id(name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId(id),
            qualifier: None,
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

fn ids(values: &[u32]) -> HashSet<ColumnId> {
    values.iter().copied().map(ColumnId).collect()
}

fn eq_pair(
    arena: &mut ScalarArena,
    left: TypedExpr,
    right: TypedExpr,
) -> ScalarHashJoinEqCondition {
    let expression = crate::common::binary_operator::test_operator(
        crate::common::BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let origin = intern_typed(
        arena,
        &expression,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    comparison_key(arena, origin).expect("fixture equality")
}

fn assert_column_name(arena: &ScalarArena, expr: ScalarId, expected: &str) {
    let expr = materialize(arena, expr, crate::optimizer::test_optimizer_control()).unwrap();
    match &expr.kind {
        ExprKind::ColumnRef { column, .. } => assert_eq!(column, expected),
        _ => panic!("expected ColumnRef"),
    }
}

fn assert_column_id(arena: &ScalarArena, expr: ScalarId, expected: ColumnId) {
    let expr = materialize(arena, expr, crate::optimizer::test_optimizer_control()).unwrap();
    match &expr.kind {
        ExprKind::ColumnRef { column_id, .. } => assert_eq!(*column_id, expected),
        _ => panic!("expected ColumnRef"),
    }
}

#[test]
fn orient_natural_order_keeps_order() {
    let mut arena = ScalarArena::new();
    let left_ids = ids(&[10]);
    let right_ids = ids(&[20]);
    let pair = eq_pair(&mut arena, col_id("a_id", 10), col_id("b_id", 20));
    let out = orient_eq_pair(pair, &arena, &left_ids, &right_ids).expect("should orient");
    assert_column_name(&arena, out.left, "a_id");
    assert_column_name(&arena, out.right, "b_id");
}

#[test]
fn orient_swapped_pair_returns_swapped() {
    let mut arena = ScalarArena::new();
    let left_ids = ids(&[10]);
    let right_ids = ids(&[20]);
    let pair = eq_pair(&mut arena, col_id("b_id", 20), col_id("a_id", 10));
    let out = orient_eq_pair(pair, &arena, &left_ids, &right_ids).expect("should orient");
    assert_column_name(&arena, out.left, "a_id");
    assert_column_name(&arena, out.right, "b_id");
}

#[test]
fn orient_single_side_pair_returns_none() {
    let mut arena = ScalarArena::new();
    let left_ids = ids(&[10, 11]);
    let right_ids = ids(&[20]);
    let pair = eq_pair(&mut arena, col_id("a_id", 10), col_id("a_name", 11));
    assert!(orient_eq_pair(pair, &arena, &left_ids, &right_ids).is_none());
}

#[test]
fn orient_uses_column_ids_when_names_are_ambiguous() {
    let mut arena = ScalarArena::new();
    let left_ids = ids(&[10]);
    let right_ids = ids(&[20]);
    let pair = eq_pair(&mut arena, col_id("id", 20), col_id("id", 10));
    let out = orient_eq_pair(pair, &arena, &left_ids, &right_ids)
        .expect("column ids should disambiguate the join sides");

    assert_column_id(&arena, out.left, ColumnId(10));
    assert_column_id(&arena, out.right, ColumnId(20));
}
