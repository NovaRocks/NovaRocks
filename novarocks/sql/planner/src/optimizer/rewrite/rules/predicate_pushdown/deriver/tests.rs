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

//! Check the domain and type of constraints derived across equalities.

// Inspect rule-local scalar identities and residual locations before further rewrites.

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ValuesOp};
use crate::optimizer::rewrite::rules::predicate_pushdown::predicate_group::{
    PredicateDerivedKind, PredicateGroup, PredicateOrigin,
};
use crate::optimizer::scalar::ScalarArena;

use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use arrow::datatypes::DataType;
use std::collections::HashSet;

fn col(alias: &str, name: &str, id: u32) -> TypedExpr {
    col_ty(alias, name, id, DataType::Int32)
}

fn col_ty(alias: &str, name: &str, id: u32, data_type: DataType) -> TypedExpr {
    col_meta(alias, name, id, data_type, true)
}

fn col_meta(alias: &str, name: &str, id: u32, data_type: DataType, nullable: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: Some(alias.to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, nullable),
    }
}

fn int_lit(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn int32_lit(v: i32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(i64::from(v))),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

fn large_int_lit(v: i128) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::LargeInt(v)),
        value_type: novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            false,
            novarocks_scalar_types::ValueLogicalType::LargeInt,
        )
        .unwrap(),
    }
}

fn decimal_lit(v: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Decimal(v.to_string())),
        value_type: novarocks_scalar_types::FunctionValueType::new(
            DataType::Decimal128(38, 2),
            false,
        ),
    }
}

fn string_lit(v: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(v.to_string())),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    }
}

fn bool_expr(
    left: TypedExpr,
    op: impl Into<crate::common::binary_operator::TestOperator>,
    right: TypedExpr,
) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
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

fn nondeterministic_group(arena: &mut ScalarArena) -> PredicateGroup {
    group(
        arena,
        TypedExpr {
            kind: ExprKind::FunctionCall {
                binding: crate::analysis::test_function_binding(
                    "rand",
                    &[],
                    DataType::Float64,
                    false,
                    crate::functions::FunctionVolatility::Volatile,
                ),
                volatility: crate::functions::FunctionVolatility::Volatile,
                name: "rand".to_string(),
                args: (vec![]).into(),
                distinct: false,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
        },
    )
}

/// An input that guarantees nothing, for tests of the derivation alone.
fn unfiltered() -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    }))
}

fn ids(values: &[u32]) -> HashSet<ColumnId> {
    values.iter().copied().map(ColumnId::new_for_test).collect()
}

fn rendered_exprs(arena: &ScalarArena, groups: &[PredicateGroup]) -> String {
    groups
        .iter()
        .map(|group| {
            format!(
                "{:?}",
                materialize(
                    arena,
                    group.expr,
                    crate::optimizer::test_optimizer_control()
                )
                .unwrap()
                .kind
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn derives_equality_across_join_key() {
    let mut arena = ScalarArena::new();
    let join_eq = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
    );
    let left_filter = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(7)),
    );

    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[join_eq],
        &[left_filter],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"b\""));
    assert!(rendered.contains("Int(7)"));
}

#[test]
fn derives_equality_from_filter_group_join_key() {
    let mut arena = ScalarArena::new();
    let filter_eq = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
    );
    let left_filter = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(7)),
    );

    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[],
        &[filter_eq, left_filter],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"b\""));
    assert!(rendered.contains("Int(7)"));
}

#[test]
fn skips_equivalence_derivation_for_keys_compared_in_a_wider_domain() {
    let mut arena = ScalarArena::new();
    let join_eq = group(
        &mut arena,
        bool_expr(
            col_ty("l", "a", 1, DataType::Int32),
            BinOp::Eq,
            col_ty("r", "b", 2, DataType::Int64),
        ),
    );
    let left_filter = group(
        &mut arena,
        bool_expr(
            col_ty("l", "a", 1, DataType::Int32),
            BinOp::Eq,
            int32_lit(7),
        ),
    );

    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[join_eq],
        &[left_filter],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    assert!(
        derived.is_empty(),
        "equality of widened keys must not assign the original INTEGER predicate to BIGINT: {:?}",
        derived
    );
}

#[test]
fn derives_equality_when_same_column_has_different_scalar_metadata() {
    let mut arena = ScalarArena::new();
    let join_eq = group(
        &mut arena,
        bool_expr(
            col_meta("l", "a", 1, DataType::Int32, true),
            BinOp::Eq,
            col_meta("r", "b", 2, DataType::Int32, true),
        ),
    );
    let left_filter = group(
        &mut arena,
        bool_expr(
            col_meta("l", "a", 1, DataType::Int32, false),
            BinOp::Eq,
            int32_lit(7),
        ),
    );

    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[join_eq],
        &[left_filter],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"b\""));
    assert!(rendered.contains("Int(7)"));
}

#[test]
fn derives_or_side_filter_from_branch_equalities() {
    let mut arena = ScalarArena::new();
    let or_pred = bool_expr(
        bool_expr(
            bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
            crate::common::BooleanOp::And,
            bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(1)),
        ),
        crate::common::BooleanOp::Or,
        bool_expr(
            bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
            crate::common::BooleanOp::And,
            bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(2)),
        ),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"b\""));
    assert!(rendered.contains("InList") || rendered.contains("Or"));
    assert!(rendered.contains("Int(1)"));
    assert!(rendered.contains("Int(2)"));
}

#[test]
fn derives_or_side_filter_for_different_columns_on_same_side() {
    let mut arena = ScalarArena::new();
    let or_pred = bool_expr(
        bool_expr(
            bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
            crate::common::BooleanOp::And,
            bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(1)),
        ),
        crate::common::BooleanOp::Or,
        bool_expr(
            bool_expr(col("l", "c", 3), BinOp::Eq, col("r", "d", 4)),
            crate::common::BooleanOp::And,
            bool_expr(col("l", "c", 3), BinOp::Eq, int_lit(2)),
        ),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1, 3]),
        &ids(&[2, 4]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"b\""));
    assert!(rendered.contains("\"d\""));
    assert!(rendered.contains("Int(1)"));
    assert!(rendered.contains("Int(2)"));
    assert!(rendered.contains("Or"));
}

#[test]
fn nondeterministic_group_does_not_hide_independent_equality_derivation() {
    let mut arena = ScalarArena::new();
    let join_eq = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
    );
    let left_filter = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(7)),
    );
    let nondeterministic = nondeterministic_group(&mut arena);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[join_eq],
        &[left_filter, nondeterministic],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    assert_eq!(derived.len(), 1);
    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"b\""));
    assert!(rendered.contains("Int(7)"));
    assert!(!rendered.contains("rand"));
}

#[test]
fn or_branch_missing_same_side_constraint_derives_nothing() {
    let mut arena = ScalarArena::new();
    let or_pred = bool_expr(
        bool_expr(
            bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
            crate::common::BooleanOp::And,
            bool_expr(col("l", "a", 1), BinOp::Eq, int_lit(1)),
        ),
        crate::common::BooleanOp::Or,
        bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    assert!(
        derived.is_empty(),
        "missing branch side constraint must not derive: {:?}",
        derived
    );
}

#[test]
fn derives_range_envelope_from_or_branches() {
    let mut arena = ScalarArena::new();
    let or_pred = bool_expr(
        crate::common::binary_operator::test_inclusive_range(
            col("s", "price", 3),
            int_lit(100),
            int_lit(150),
        ),
        crate::common::BooleanOp::Or,
        crate::common::binary_operator::test_inclusive_range(
            col("s", "price", 3),
            int_lit(50),
            int_lit(200),
        ),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[3]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("\"price\""));
    assert!(rendered.contains("Int(50)"));
    assert!(rendered.contains("Int(200)"));
}

#[test]
fn range_envelope_compares_large_int_bounds_exactly() {
    let mut arena = ScalarArena::new();
    let probe = || {
        let mut column = col("s", "price", 3);
        column.value_type = novarocks_scalar_types::FunctionValueType::try_with_logical_type(
            DataType::FixedSizeBinary(16),
            false,
            novarocks_scalar_types::ValueLogicalType::LargeInt,
        )
        .unwrap();
        column
    };
    let or_pred = bool_expr(
        crate::common::binary_operator::test_inclusive_range(
            probe(),
            large_int_lit(9_007_199_254_740_993),
            large_int_lit(9_007_199_254_741_500),
        ),
        crate::common::BooleanOp::Or,
        crate::common::binary_operator::test_inclusive_range(
            probe(),
            large_int_lit(9_007_199_254_740_992),
            large_int_lit(9_007_199_254_741_600),
        ),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[3]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("LargeInt(9007199254740992)"));
    assert!(!rendered.contains("LargeInt(9007199254740993)"));
}

#[test]
fn range_envelope_compares_decimal_bounds_exactly() {
    let mut arena = ScalarArena::new();
    let probe = || col_ty("s", "price", 3, DataType::Decimal128(38, 2));
    let or_pred = bool_expr(
        crate::common::binary_operator::test_inclusive_range(
            probe(),
            decimal_lit("10.25"),
            decimal_lit("20.00"),
        ),
        crate::common::BooleanOp::Or,
        crate::common::binary_operator::test_inclusive_range(
            probe(),
            decimal_lit("9.50"),
            decimal_lit("30.00"),
        ),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[3]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let rendered = rendered_exprs(&arena, &derived);
    assert!(rendered.contains("Decimal(\"9.50\")"));
}

#[test]
fn unsupported_range_literal_skips_range_envelope() {
    let mut arena = ScalarArena::new();
    let probe = || {
        let mut column = col("s", "price", 3);
        column.value_type = novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false);
        column
    };
    let or_pred = bool_expr(
        crate::common::binary_operator::test_inclusive_range(
            probe(),
            string_lit("a"),
            string_lit("z"),
        ),
        crate::common::BooleanOp::Or,
        crate::common::binary_operator::test_inclusive_range(
            probe(),
            string_lit("b"),
            string_lit("y"),
        ),
    );

    let or_group = group(&mut arena, or_pred);
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[3]),
        &[],
        &[or_group],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    assert!(
        derived
            .iter()
            .all(|group| group.derived != PredicateDerivedKind::RangeEnvelope),
        "unsupported literals must not produce range envelope: {:?}",
        derived
    );
}

#[test]
fn range_crosses_every_step_of_an_equality_chain() {
    let mut arena = ScalarArena::new();
    let first = group(
        &mut arena,
        bool_expr(col("a", "k", 1), BinOp::Eq, col("b", "k", 2)),
    );
    let second = group(
        &mut arena,
        bool_expr(col("c", "k", 3), BinOp::Eq, col("b", "k", 2)),
    );
    let bound = group(
        &mut arena,
        bool_expr(int32_lit(9), BinOp::Lt, col("c", "k", 3)),
    );
    let expected = [("a", 1), ("b", 2)].map(|(alias, id)| {
        group(
            &mut arena,
            bool_expr(int32_lit(9), BinOp::Lt, col(alias, "k", id)),
        )
        .expr
    });

    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1, 2]),
        &ids(&[3]),
        &[second],
        &[first, bound],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    assert_eq!(
        derived.iter().map(|group| group.expr).collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn constant_written_on_both_sides_of_an_equality_is_not_repeated() {
    let mut arena = ScalarArena::new();
    let key = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, col("r", "b", 2)),
    );
    let left = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, int32_lit(7)),
    );
    let right = group(
        &mut arena,
        bool_expr(int32_lit(7), BinOp::Eq, col("r", "b", 2)),
    );
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1]),
        &ids(&[2]),
        &[key],
        &[left, right],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    assert!(derived.is_empty(), "{}", rendered_exprs(&arena, &derived));
}

#[test]
fn columns_of_one_input_are_linked_with_the_fewest_equalities() {
    let mut arena = ScalarArena::new();
    let keys = [1, 2, 4].map(|id| {
        group(
            &mut arena,
            bool_expr(col("l", "a", id), BinOp::Eq, col("r", "b", 3)),
        )
    });
    // The second and the third column are already equal on this input.
    let written = group(
        &mut arena,
        bool_expr(col("l", "a", 2), BinOp::Eq, col("l", "a", 4)),
    );
    let expected = group(
        &mut arena,
        bool_expr(col("l", "a", 1), BinOp::Eq, col("l", "a", 2)),
    );
    let derived = derive_inner_join_predicates(
        sql_catalog![Value],
        &mut arena,
        [&unfiltered(), &unfiltered()],
        &ids(&[1, 2, 4]),
        &ids(&[3]),
        &keys,
        &[written],
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    assert_eq!(
        derived.iter().map(|group| group.expr).collect::<Vec<_>>(),
        vec![expected.expr]
    );
}

#[test]
fn keys_without_substitution_link_no_columns() {
    // A widened key and a floating-point key both compare in a domain where
    // one column cannot stand for the other.
    for (own, opposite) in [
        (DataType::Int32, DataType::Int64),
        (DataType::Float64, DataType::Float64),
    ] {
        let mut arena = ScalarArena::new();
        let keys = [1, 2].map(|id| {
            group(
                &mut arena,
                bool_expr(
                    col_ty("l", "a", id, own.clone()),
                    BinOp::Eq,
                    col_ty("r", "b", 3, opposite.clone()),
                ),
            )
        });
        let derived = derive_inner_join_predicates(
            sql_catalog![Value],
            &mut arena,
            [&unfiltered(), &unfiltered()],
            &ids(&[1, 2]),
            &ids(&[3]),
            &keys,
            &[],
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap();
        assert!(derived.is_empty(), "{}", rendered_exprs(&arena, &derived));
    }
}

mod checked_integer;
mod comparison_domain;
