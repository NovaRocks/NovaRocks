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

//! Check how the optimizer separates conjuncts while retaining disjunctions.

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::scalar::ScalarArena;

use crate::optimizer::scalar_expr;
use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use arrow::datatypes::DataType;

fn col(name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: Some("t".to_string()),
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

fn func(
    name: &str,
    args: Vec<TypedExpr>,
    volatility: crate::functions::FunctionVolatility,
) -> TypedExpr {
    let binding =
        crate::analysis::test_function_binding(name, &args, DataType::Int64, true, volatility);
    TypedExpr {
        kind: ExprKind::FunctionCall {
            binding,
            volatility,
            name: name.to_string(),
            args: (args).into(),
            distinct: false,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    }
}

fn groups_from_typed(arena: &mut ScalarArena, expr: TypedExpr) -> Vec<PredicateGroup> {
    let id = intern_typed(
        arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    PredicateGroup::from_predicate(arena, id, PredicateOrigin::Filter)
}

fn group_from_typed(
    arena: &mut ScalarArena,
    expr: TypedExpr,
    origin: PredicateOrigin,
    derived: PredicateDerivedKind,
) -> PredicateGroup {
    let id = intern_typed(
        arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    PredicateGroup::new(arena, id, origin, derived)
}

#[test]
fn top_level_and_is_split_but_or_stays_atomic() {
    let expr = bool_expr(
        bool_expr(col("a", 1), BinOp::Eq, int_lit(1)),
        crate::common::BooleanOp::And,
        bool_expr(
            bool_expr(col("b", 2), BinOp::Eq, int_lit(2)),
            crate::common::BooleanOp::Or,
            bool_expr(col("b", 2), BinOp::Eq, int_lit(3)),
        ),
    );

    let mut arena = ScalarArena::new();
    let groups = groups_from_typed(&mut arena, expr);

    assert_eq!(groups.len(), 2);
    assert!(
        groups[0]
            .referenced_ids
            .contains(&ColumnId::new_for_test(1))
    );
    assert!(
        groups[1]
            .referenced_ids
            .contains(&ColumnId::new_for_test(2))
    );
    let second_expr = materialize(
        &arena,
        groups[1].expr,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    assert!(matches!(
        second_expr.kind,
        ExprKind::BooleanConnective {
            op: crate::common::BooleanOp::Or,
            ..
        }
    ));
}

#[test]
fn nested_top_level_and_is_split_into_groups() {
    let expr = TypedExpr {
        kind: ExprKind::Nested(novarocks_sql_parser::ast::AstBox::new(bool_expr(
            bool_expr(col("a", 1), BinOp::Eq, int_lit(1)),
            crate::common::BooleanOp::And,
            bool_expr(col("b", 2), BinOp::Eq, int_lit(2)),
        ))),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    };

    let mut arena = ScalarArena::new();
    let groups = groups_from_typed(&mut arena, expr);

    assert_eq!(groups.len(), 2);
}

#[test]
fn dedupe_retains_the_same_display_shape_with_different_complete_types() {
    let comparison = |carrier| {
        let mut input = col("a", 1);
        input.value_type = novarocks_scalar_types::FunctionValueType::new(carrier, true);
        TypedExpr {
            kind: ExprKind::IsNull {
                expr: novarocks_sql_parser::ast::AstBox::new(input),
                negated: false,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        }
    };
    let mut arena = ScalarArena::new();
    let groups = [DataType::Int32, DataType::Int64].map(|carrier| {
        group_from_typed(
            &mut arena,
            comparison(carrier),
            PredicateOrigin::JoinCondition,
            PredicateDerivedKind::None,
        )
    });
    assert_eq!(groups[0].key, groups[1].key);
    assert!(groups.iter().all(|group| group.effects.can_share()));
    assert_ne!(groups[0].expr, groups[1].expr);
    assert_eq!(dedupe_groups(&arena, groups.into()).len(), 2);
}

#[test]
fn dedupe_keeps_first_group_for_same_canonical_key() {
    let mut arena = ScalarArena::new();
    let first = group_from_typed(
        &mut arena,
        bool_expr(col("a", 1), BinOp::Eq, int_lit(1)),
        PredicateOrigin::Filter,
        PredicateDerivedKind::None,
    );
    let second = group_from_typed(
        &mut arena,
        bool_expr(col("a", 1), BinOp::Eq, int_lit(1)),
        PredicateOrigin::Derived,
        PredicateDerivedKind::Equivalence,
    );

    let deduped = dedupe_groups(&arena, vec![first.clone(), second]);

    assert_eq!(deduped.len(), 1);
    assert_eq!(deduped[0].origin, first.origin);
}

#[test]
fn split_or_refs_flattens_nested_or() {
    let expr = bool_expr(
        bool_expr(col("a", 1), BinOp::Eq, int_lit(1)),
        crate::common::BooleanOp::Or,
        bool_expr(
            bool_expr(col("a", 1), BinOp::Eq, int_lit(2)),
            crate::common::BooleanOp::Or,
            bool_expr(col("a", 1), BinOp::Eq, int_lit(3)),
        ),
    );

    let mut arena = ScalarArena::new();
    let id = intern_typed(
        &mut arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let mut branches = Vec::new();
    scalar_expr::split_disjuncts(&arena, id, &mut branches);
    assert_eq!(branches.len(), 3);
}

#[test]
fn combine_or_round_trips_to_left_to_right_or_branches() {
    let mut arena = ScalarArena::new();
    let exprs = vec![
        intern_typed(
            &mut arena,
            &bool_expr(col("a", 1), BinOp::Eq, int_lit(1)),
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap(),
        intern_typed(
            &mut arena,
            &bool_expr(col("a", 1), BinOp::Eq, int_lit(2)),
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap(),
        intern_typed(
            &mut arena,
            &bool_expr(col("a", 1), BinOp::Eq, int_lit(3)),
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap(),
    ];
    let expr = scalar_expr::combine_disjuncts(
        &mut arena,
        exprs,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
    .unwrap();
    let mut branches = Vec::new();
    scalar_expr::split_disjuncts(&arena, expr, &mut branches);
    let branch_debugs: Vec<String> = branches
        .into_iter()
        .map(|branch| {
            format!(
                "{:?}",
                materialize(&arena, branch, crate::optimizer::test_optimizer_control())
                    .unwrap()
                    .kind
            )
        })
        .collect();

    assert_eq!(branch_debugs.len(), 3);
    assert!(branch_debugs[0].contains("Int(1)"));
    assert!(branch_debugs[1].contains("Int(2)"));
    assert!(branch_debugs[2].contains("Int(3)"));
}

#[test]
fn non_deterministic_function_is_detected() {
    let expr = TypedExpr {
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
    };

    let mut arena = ScalarArena::new();
    let id = intern_typed(
        &mut arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    assert!(arena.effects(id).expression.value_stability.is_volatile());
}

#[test]
fn curdate_is_detected_as_non_deterministic() {
    let mut arena = ScalarArena::new();
    let id = intern_typed(
        &mut arena,
        &func(
            "curdate",
            vec![],
            crate::functions::FunctionVolatility::Volatile,
        ),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    assert!(arena.effects(id).expression.value_stability.is_volatile());
}

#[test]
fn nested_scalar_function_argument_is_checked_for_non_determinism() {
    let expr = func(
        "if",
        vec![
            col("a", 1),
            func(
                "curdate",
                vec![],
                crate::functions::FunctionVolatility::Volatile,
            ),
            int_lit(1),
        ],
        crate::functions::FunctionVolatility::Immutable,
    );

    let mut arena = ScalarArena::new();
    let id = intern_typed(
        &mut arena,
        &expr,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    assert!(arena.effects(id).expression.value_stability.is_volatile());
}
