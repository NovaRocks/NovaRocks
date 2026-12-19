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

//! Trace predicates and their column bindings across the internal rewrite.

use super::*;
use crate::analysis::{BinOp, ExprKind, JoinKind, LiteralValue, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::rewrite::rules::predicate_pushdown::predicate_group::{
    PredicateDerivedKind, PredicateGroup, PredicateOrigin,
};
use crate::optimizer::scalar::ScalarArena;

use crate::planner::optimizer_bridge::scalar::intern_typed;
use arrow::datatypes::DataType;
use std::collections::HashSet;

fn col(name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: Some(name.chars().next().unwrap().to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn eq(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn group(arena: &mut ScalarArena, expr: TypedExpr) -> PredicateGroup {
    let expr = intern_typed(
        arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    PredicateGroup::new(
        arena,
        expr,
        PredicateOrigin::Filter,
        PredicateDerivedKind::None,
    )
}

fn ids(values: &[u32]) -> HashSet<ColumnId> {
    values.iter().copied().map(ColumnId::new_for_test).collect()
}

#[test]
fn inner_join_classifies_left_right_and_join_groups_by_column_id() {
    let mut arena = ScalarArena::new();
    let placement = classify_predicate_groups(
        JoinKind::Inner,
        &ids(&[1]),
        &ids(&[2]),
        vec![
            group(&mut arena, eq(col("a", 1), int_lit(10))),
            group(&mut arena, eq(col("b", 2), int_lit(20))),
            group(&mut arena, eq(col("a", 1), col("b", 2))),
        ],
    );

    assert_eq!(placement.left_pushdown.len(), 1);
    assert_eq!(placement.right_pushdown.len(), 1);
    assert_eq!(placement.join_residual.len(), 1);
    assert!(placement.remain_above_join.is_empty());
}

#[test]
fn left_outer_keeps_right_filter_above_join() {
    let mut arena = ScalarArena::new();
    let placement = classify_predicate_groups(
        JoinKind::LeftOuter,
        &ids(&[1]),
        &ids(&[2]),
        vec![group(&mut arena, eq(col("b", 2), int_lit(20)))],
    );

    assert!(placement.right_pushdown.is_empty());
    assert_eq!(placement.remain_above_join.len(), 1);
}

#[test]
fn full_outer_keeps_single_side_filters_above_join() {
    let mut arena = ScalarArena::new();
    let placement = classify_predicate_groups(
        JoinKind::FullOuter,
        &ids(&[1]),
        &ids(&[2]),
        vec![
            group(&mut arena, eq(col("a", 1), int_lit(10))),
            group(&mut arena, eq(col("b", 2), int_lit(20))),
        ],
    );

    assert_eq!(placement.remain_above_join.len(), 2);
}

#[test]
fn null_aware_left_anti_pushes_left_filter_to_probe_side() {
    let mut arena = ScalarArena::new();
    let placement = classify_predicate_groups(
        JoinKind::NullAwareLeftAnti,
        &ids(&[1]),
        &ids(&[2]),
        vec![group(&mut arena, eq(col("a", 1), int_lit(10)))],
    );

    assert_eq!(placement.left_pushdown.len(), 1);
    assert!(placement.remain_above_join.is_empty());
}

#[test]
fn constants_follow_left_pushdown_guard() {
    let mut arena = ScalarArena::new();
    let inner = classify_predicate_groups(
        JoinKind::Inner,
        &ids(&[1]),
        &ids(&[2]),
        vec![group(&mut arena, eq(int_lit(1), int_lit(1)))],
    );
    assert_eq!(inner.left_pushdown.len(), 1);
    assert!(inner.remain_above_join.is_empty());

    let left_outer = classify_predicate_groups(
        JoinKind::LeftOuter,
        &ids(&[1]),
        &ids(&[2]),
        vec![group(&mut arena, eq(int_lit(1), int_lit(1)))],
    );
    assert_eq!(left_outer.left_pushdown.len(), 1);
    assert!(left_outer.remain_above_join.is_empty());

    let full_outer = classify_predicate_groups(
        JoinKind::FullOuter,
        &ids(&[1]),
        &ids(&[2]),
        vec![group(&mut arena, eq(int_lit(1), int_lit(1)))],
    );
    assert!(full_outer.left_pushdown.is_empty());
    assert_eq!(full_outer.remain_above_join.len(), 1);
}

#[test]
fn unknown_and_overlapping_column_ids_remain_above_join() {
    let mut arena = ScalarArena::new();
    let unknown = classify_predicate_groups(
        JoinKind::Inner,
        &ids(&[1]),
        &ids(&[2]),
        vec![group(&mut arena, eq(col("c", 3), int_lit(30)))],
    );
    assert_eq!(unknown.remain_above_join.len(), 1);
    assert!(unknown.left_pushdown.is_empty());
    assert!(unknown.right_pushdown.is_empty());
    assert!(unknown.join_residual.is_empty());

    let overlapping = classify_predicate_groups(
        JoinKind::Inner,
        &ids(&[1]),
        &ids(&[1]),
        vec![group(&mut arena, eq(col("a", 1), int_lit(10)))],
    );
    assert_eq!(overlapping.remain_above_join.len(), 1);
    assert!(overlapping.left_pushdown.is_empty());
    assert!(overlapping.right_pushdown.is_empty());
    assert!(overlapping.join_residual.is_empty());
}
