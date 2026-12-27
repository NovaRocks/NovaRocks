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

//! Inspect where explicit and inferred predicates land on a join.

// Inspect rule-local scalar identities and residual locations before further rewrites.

use std::cell::RefCell;
use std::rc::Rc;

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::optimizer::operator::ScanOp;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::planner::optimizer_bridge::scalar::{intern_typed, materialize};
use crate::planner::table::TableDef;
use novarocks_catalog_types::schema::ColumnDef;

fn col_id(id: u32) -> ColumnId {
    ColumnId::new_for_test(id)
}

fn col(alias: &str, name: &str, id: u32) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: col_id(id),
            qualifier: Some(alias.to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    }
}

fn int_lit(value: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(value)),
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

fn and(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    }
}

fn output_col(name: &str, id: u32) -> OutputColumn {
    OutputColumn {
        column_id: col_id(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn scan(alias: &str, cols: &[(&str, u32)]) -> OptExpr {
    let table = TableDef {
        name: alias.to_string(),
        columns: cols
            .iter()
            .map(|(name, _)| ColumnDef {
                name: name.to_string(),
                data_type: DataType::Int64,
                nullable: true,
                write_default: None,
                logical_type: None,
            })
            .collect(),
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    };
    OptExpr::leaf(Operator::LogicalScan(ScanOp {
        database: "db".to_string(),
        table,
        alias: Some(alias.to_string()),
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(name, id)| output_col(name, *id))
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    ctx.set_function_catalog(sql_catalog![Numeric, Value].snapshot());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

fn predicate_debug(ctx: &RewriteContext, predicate: ScalarId) -> String {
    let arena_rc = ctx.scalar_arena();
    let arena = arena_rc.borrow();
    format!(
        "{:?}",
        materialize(
            &arena,
            predicate,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .kind
    )
}

fn extract_filter_predicate(expr: &OptExpr) -> ScalarId {
    let Operator::LogicalFilter(filter) = &expr.op else {
        panic!("expected LogicalFilter, got {:?}", expr.op);
    };
    filter.predicate
}

fn join_condition(expr: &OptExpr) -> Option<ScalarId> {
    let Operator::LogicalJoin(join) = &expr.op else {
        panic!("expected LogicalJoin, got {:?}", expr.op);
    };
    join.condition
}

#[test]
fn filter_join_pushes_filter_and_derived_opposite_side_predicate() {
    let mut arena = ScalarArena::new();
    let join_condition = intern_typed(
        &mut arena,
        &eq(col("l", "a", 1), col("r", "b", 2)),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let join = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(join_condition),
        }),
        vec![scan("l", &[("a", 1)]), scan("r", &[("b", 2)])],
    );
    let filter_id = intern_typed(
        &mut arena,
        &eq(col("l", "a", 1), int_lit(7)),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let input = OptExpr::new(
        Operator::LogicalFilter(FilterOp {
            predicate: filter_id,
        }),
        vec![join],
    );

    let mut ctx = make_ctx(arena);
    let result = PushDownPredicateJoin.apply(input, &mut ctx).unwrap();
    let RewriteResult::Changed(out) = result else {
        panic!("expected Changed result");
    };

    assert!(matches!(out.op, Operator::LogicalJoin(_)));
    assert!(matches!(out.left().op, Operator::LogicalFilter(_)));
    assert!(matches!(out.right().op, Operator::LogicalFilter(_)));

    let left_pred = predicate_debug(&ctx, extract_filter_predicate(out.left()));
    let right_pred = predicate_debug(&ctx, extract_filter_predicate(out.right()));
    assert!(left_pred.contains("\"a\""));
    assert!(left_pred.contains("Int(7)"));
    assert!(right_pred.contains("\"b\""));
    assert!(right_pred.contains("Int(7)"));
}

#[test]
fn join_condition_pushdown_keeps_cross_side_residual_and_pushes_side_filters() {
    let mut arena = ScalarArena::new();
    let condition = intern_typed(
        &mut arena,
        &and(
            eq(col("l", "a", 1), col("r", "b", 2)),
            eq(col("l", "a", 1), int_lit(7)),
        ),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let input = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(condition),
        }),
        vec![scan("l", &[("a", 1)]), scan("r", &[("b", 2)])],
    );

    let mut ctx = make_ctx(arena);
    let result = PushDownPredicateJoin.apply(input, &mut ctx).unwrap();
    let RewriteResult::Changed(out) = result else {
        panic!("expected Changed result");
    };

    assert!(matches!(out.left().op, Operator::LogicalFilter(_)));
    assert!(matches!(out.right().op, Operator::LogicalFilter(_)));

    let residual = join_condition(&out).expect("cross-side equality should remain on join");
    let residual = predicate_debug(&ctx, residual);
    assert!(residual.contains("\"a\""));
    assert!(residual.contains("\"b\""));
    assert!(!residual.contains("Int(7)"));

    let left_pred = predicate_debug(&ctx, extract_filter_predicate(out.left()));
    let right_pred = predicate_debug(&ctx, extract_filter_predicate(out.right()));
    assert!(left_pred.contains("\"a\""));
    assert!(left_pred.contains("Int(7)"));
    assert!(right_pred.contains("\"b\""));
    assert!(right_pred.contains("Int(7)"));
}
#[test]
fn inner_keeps_fallible_terms_at_their_original_pair_or_filter_site() {
    let control = crate::optimizer::rewrite::context::unbounded_rewrite_test_control();
    for on in [true, false] {
        let mut arena = ScalarArena::new();
        let key = eq(col("l", "a", 1), col("r", "b", 2));
        let guard = eq(col("l", "a", 1), int_lit(7));
        let risk = eq(
            crate::common::binary_operator::test_operator(
                BinOp::Div,
                int_lit(12),
                col("l", "a", 1),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
            int_lit(4),
        );
        let terms = and(risk.clone(), and(guard, risk));
        let condition = if on { and(key, terms.clone()) } else { key };
        let condition = intern_typed(&mut arena, &condition, control).unwrap();
        let join = OptExpr::new(
            Operator::LogicalJoin(LogicalJoinOp {
                output_columns: None,
                naa_author: None,
                join_type: JoinKind::Inner,
                condition: Some(condition),
            }),
            vec![scan("l", &[("a", 1)]), scan("r", &[("b", 2)])],
        );
        let input = if on {
            join
        } else {
            OptExpr::new(
                Operator::LogicalFilter(FilterOp {
                    predicate: intern_typed(&mut arena, &terms, control).unwrap(),
                }),
                vec![join],
            )
        };
        let mut ctx = make_ctx(arena);
        let RewriteResult::Changed(out) = PushDownPredicateJoin.apply(input, &mut ctx).unwrap()
        else {
            panic!("safe guard must move")
        };
        let (join, residual) = if on {
            (&out, join_condition(&out).unwrap())
        } else {
            (out.unary_input(), extract_filter_predicate(&out))
        };
        let rc = ctx.scalar_arena();
        let arena = rc.borrow();
        for side in [&join.children[0], &join.children[1]] {
            assert!(arena.effects(extract_filter_predicate(side)).can_share());
        }
        let mut parts = Vec::new();
        scalar_expr::split_conjuncts(&arena, residual, &mut parts);
        assert_eq!(parts.len(), if on { 3 } else { 2 });
        assert_eq!(
            parts
                .iter()
                .filter(|&&id| arena.effects(id).may_fail())
                .count(),
            2
        );
    }
}

#[test]
fn throwing_decimal_filter_stays_above_join_while_try_cast_can_push() {
    use novarocks_scalar_types::{DecimalOverflowPolicy::OutputNull, TrinoCastMode};
    for (cast_mode, may_raise) in [(TrinoCastMode::Explicit, true), (TrinoCastMode::Try, false)] {
        let mut arena = ScalarArena::new();
        let source = arena.intern(
            ScalarNode::ColumnRef(col_id(1)),
            novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        );
        let cast = arena.intern(
            ScalarNode::Cast {
                cast_mode: Some(cast_mode),
                child: source,
                target: DataType::Decimal128(9, 0),
                decimal_overflow_policy: OutputNull,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(9, 0), true),
        );
        let literal = arena.intern(
            ScalarNode::Literal(crate::optimizer::scalar::HashableLiteral(
                LiteralValue::Decimal("1".to_string()),
            )),
            novarocks_scalar_types::FunctionValueType::new(DataType::Decimal128(9, 0), false),
        );
        let predicate = arena.test_intern_operator(BinOp::Eq, cast, literal, OutputNull);
        let join = OptExpr::new(
            Operator::LogicalJoin(LogicalJoinOp {
                output_columns: None,
                naa_author: None,
                join_type: JoinKind::Inner,
                condition: None,
            }),
            vec![scan("l", &[("a", 1)]), scan("r", &[("b", 2)])],
        );
        let input = OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![join]);
        let result = PushDownPredicateJoin
            .apply(input, &mut make_ctx(arena))
            .unwrap();
        assert_eq!(matches!(result, RewriteResult::Unchanged), may_raise);
    }
}

fn binary(op: BinOp, left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        op,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

/// `column * 2 > 3`, which can overflow.
fn risky_product(column: TypedExpr) -> TypedExpr {
    binary(
        BinOp::Gt,
        binary(BinOp::Mul, column, int_lit(2)),
        int_lit(3),
    )
}

/// `100 / column > 10`, which can divide by zero.
fn risky_quotient(column: TypedExpr) -> TypedExpr {
    binary(
        BinOp::Gt,
        binary(BinOp::Div, int_lit(100), column),
        int_lit(10),
    )
}

fn is_null(column: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(column),
            negated: false,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    }
}

fn intern_all<const N: usize>(arena: &mut ScalarArena, terms: [TypedExpr; N]) -> [ScalarId; N] {
    terms.map(|term| {
        intern_typed(
            arena,
            &term,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap()
    })
}

fn all_of(arena: &mut ScalarArena, terms: &[ScalarId]) -> Option<ScalarId> {
    scalar_expr::combine_conjuncts(
        arena,
        terms.to_vec(),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
}

fn join_on(
    arena: &mut ScalarArena,
    join_type: JoinKind,
    on: &[ScalarId],
    left: OptExpr,
    right: OptExpr,
) -> OptExpr {
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type,
            condition: all_of(arena, on),
        }),
        vec![left, right],
    )
}

fn filter_by(arena: &mut ScalarArena, terms: &[ScalarId], input: OptExpr) -> OptExpr {
    let predicate = all_of(arena, terms).expect("a filter has terms");
    OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![input])
}

fn terms(arena: &ScalarArena, predicate: Option<ScalarId>) -> Vec<ScalarId> {
    let mut terms = Vec::new();
    if let Some(predicate) = predicate {
        scalar_expr::split_conjuncts(arena, predicate, &mut terms);
    }
    terms
}

/// Terms of the filter at `expr`, or none when another node is there.
fn filter_terms(arena: &ScalarArena, expr: &OptExpr) -> Vec<ScalarId> {
    match &expr.op {
        Operator::LogicalFilter(filter) => terms(arena, Some(filter.predicate)),
        _ => Vec::new(),
    }
}

fn push_once(arena: ScalarArena, input: OptExpr) -> (Option<OptExpr>, RewriteContext<'static>) {
    let mut ctx = make_ctx(arena);
    let out = match PushDownPredicateJoin.apply(input, &mut ctx).unwrap() {
        RewriteResult::Changed(out) => Some(out),
        RewriteResult::Unchanged => None,
        RewriteResult::Rejected(_) => panic!("the rule never rejects"),
    };
    (out, ctx)
}

fn push_to_fixpoint(input: OptExpr, ctx: &mut RewriteContext<'static>) -> OptExpr {
    use crate::optimizer::rewrite::tree::rewrite_with_rule;
    let mut current = input;
    for _ in 0..8 {
        let mut changed = false;
        for rule in super::super::predicate_pushdown_rules() {
            let (next, moved) = rewrite_with_rule(current, rule.as_ref(), ctx).unwrap();
            current = next;
            changed |= moved;
        }
        if !changed {
            return current;
        }
    }
    panic!("predicate pushdown must reach a fixpoint");
}

#[test]
fn outer_join_moves_only_the_safe_terms_of_its_preserved_side() {
    for (join_type, preserved) in [
        (JoinKind::LeftOuter, Some(0)),
        (JoinKind::RightOuter, Some(1)),
        (JoinKind::FullOuter, None),
    ] {
        let mut arena = ScalarArena::new();
        let [on] = intern_all(&mut arena, [eq(col("a", "k", 1), col("b", "k", 3))]);
        let (x, k) = match join_type {
            JoinKind::RightOuter => (col("b", "x", 4), col("b", "k", 3)),
            _ => (col("a", "x", 2), col("a", "k", 1)),
        };
        let [product, key] = intern_all(&mut arena, [risky_product(x), eq(k, int_lit(5))]);
        let join = join_on(
            &mut arena,
            join_type,
            &[on],
            scan("a", &[("k", 1), ("x", 2)]),
            scan("b", &[("k", 3), ("x", 4)]),
        );
        let input = filter_by(&mut arena, &[product, key], join);
        let (out, ctx) = push_once(arena, input);
        let Some(side) = preserved else {
            assert!(out.is_none(), "FULL JOIN keeps every WHERE term");
            continue;
        };
        let out = out.expect("the key filter must move");
        let arena = ctx.scalar_arena();
        let arena = arena.borrow();
        assert_eq!(filter_terms(&arena, &out), vec![product]);
        let join = out.unary_input();
        assert!(matches!(&join.op, Operator::LogicalJoin(op) if op.join_type == join_type));
        assert_eq!(terms(&arena, join_condition(join)), vec![on]);
        assert_eq!(filter_terms(&arena, join.child(side)), vec![key]);
        assert!(matches!(join.child(1 - side).op, Operator::LogicalScan(_)));
    }
}

#[test]
fn right_join_keeps_unmovable_terms_in_written_order() {
    let mut arena = ScalarArena::new();
    let [on, unmatched, quotient, key] = intern_all(
        &mut arena,
        [
            eq(col("a", "k", 1), col("b", "k", 3)),
            is_null(col("a", "x", 2)),
            risky_quotient(col("b", "w", 4)),
            eq(col("b", "k", 3), int_lit(5)),
        ],
    );
    let join = join_on(
        &mut arena,
        JoinKind::RightOuter,
        &[on],
        scan("a", &[("k", 1), ("x", 2)]),
        scan("b", &[("k", 3), ("w", 4)]),
    );
    let input = filter_by(&mut arena, &[unmatched, quotient, key], join);
    let (out, ctx) = push_once(arena, input);
    let out = out.expect("the key filter must move");
    let arena = ctx.scalar_arena();
    let arena = arena.borrow();
    assert_eq!(filter_terms(&arena, &out), vec![unmatched, quotient]);
    assert_eq!(filter_terms(&arena, out.unary_input().right()), vec![key]);
    assert!(filter_terms(&arena, out.unary_input().left()).is_empty());
}

#[test]
fn full_join_keeps_interleaved_terms_untouched() {
    let mut arena = ScalarArena::new();
    let [on, a_key, quotient, a_null, b_key] = intern_all(
        &mut arena,
        [
            eq(col("a", "k", 1), col("b", "k", 3)),
            eq(col("a", "k", 1), int_lit(5)),
            risky_quotient(col("b", "w", 4)),
            is_null(col("a", "x", 2)),
            eq(col("b", "k", 3), int_lit(5)),
        ],
    );
    let join = join_on(
        &mut arena,
        JoinKind::FullOuter,
        &[on],
        scan("a", &[("k", 1), ("x", 2)]),
        scan("b", &[("k", 3), ("w", 4)]),
    );
    let input = filter_by(&mut arena, &[a_key, quotient, a_null, b_key], join);
    assert!(push_once(arena, input).0.is_none());
}

#[test]
fn comma_join_keys_reach_their_joins_past_a_fallible_term() {
    let mut arena = ScalarArena::new();
    let [ab, bc, product] = intern_all(
        &mut arena,
        [
            eq(col("a", "k", 1), col("b", "k", 3)),
            eq(col("b", "k", 3), col("c", "k", 4)),
            risky_product(col("a", "x", 2)),
        ],
    );
    let pair = join_on(
        &mut arena,
        JoinKind::Cross,
        &[],
        scan("a", &[("k", 1), ("x", 2)]),
        scan("b", &[("k", 3)]),
    );
    let triple = join_on(
        &mut arena,
        JoinKind::Cross,
        &[],
        pair,
        scan("c", &[("k", 4)]),
    );
    let input = filter_by(&mut arena, &[ab, product, bc], triple);
    let mut ctx = make_ctx(arena);
    let out = push_to_fixpoint(input, &mut ctx);

    let arena = ctx.scalar_arena();
    let arena = arena.borrow();
    assert_eq!(filter_terms(&arena, &out), vec![product]);
    let top = out.unary_input();
    let bottom = top.left();
    for (join, key) in [(top, bc), (bottom, ab)] {
        assert!(matches!(&join.op, Operator::LogicalJoin(op) if op.join_type == JoinKind::Inner));
        assert_eq!(terms(&arena, join_condition(join)), vec![key]);
    }
}

#[test]
fn unshareable_on_keeps_the_join_and_its_filter_as_written() {
    for join_type in [
        JoinKind::LeftOuter,
        JoinKind::RightOuter,
        JoinKind::FullOuter,
        JoinKind::Cross,
    ] {
        let mut arena = ScalarArena::new();
        let [on, quotient, a_key, b_key] = intern_all(
            &mut arena,
            [
                eq(col("a", "k", 1), col("b", "k", 3)),
                risky_quotient(col("b", "w", 4)),
                eq(col("a", "k", 1), int_lit(5)),
                eq(col("b", "k", 3), int_lit(5)),
            ],
        );
        let join = join_on(
            &mut arena,
            join_type,
            &[on, quotient],
            scan("a", &[("k", 1)]),
            scan("b", &[("k", 3), ("w", 4)]),
        );
        let input = filter_by(&mut arena, &[a_key, b_key], join);
        assert!(push_once(arena, input).0.is_none(), "{join_type:?}");
    }
}

#[test]
fn semi_join_filter_is_still_judged_as_a_whole() {
    let mut arena = ScalarArena::new();
    let [on, product, key] = intern_all(
        &mut arena,
        [
            eq(col("a", "k", 1), col("b", "k", 3)),
            risky_product(col("a", "x", 2)),
            eq(col("a", "k", 1), int_lit(5)),
        ],
    );
    let join = join_on(
        &mut arena,
        JoinKind::LeftSemi,
        &[on],
        scan("a", &[("k", 1), ("x", 2)]),
        scan("b", &[("k", 3)]),
    );
    let input = filter_by(&mut arena, &[product, key], join);
    assert!(push_once(arena, input).0.is_none());
}

#[test]
fn two_keys_against_one_column_filter_their_own_input_once() {
    // The equality may already be there in either spelling.
    for existing in [None, Some(false), Some(true)] {
        let mut arena = ScalarArena::new();
        let [xk, yk, xy, yx] = intern_all(
            &mut arena,
            [
                eq(col("a", "x", 1), col("b", "k", 3)),
                eq(col("a", "y", 2), col("b", "k", 3)),
                eq(col("a", "x", 1), col("a", "y", 2)),
                eq(col("a", "y", 2), col("a", "x", 1)),
            ],
        );
        let mut a = scan("a", &[("x", 1), ("y", 2)]);
        if let Some(swapped) = existing {
            a = filter_by(&mut arena, &[if swapped { yx } else { xy }], a);
        }
        let join = join_on(
            &mut arena,
            JoinKind::Inner,
            &[xk, yk],
            a,
            scan("b", &[("k", 3)]),
        );
        let mut ctx = make_ctx(arena);
        let out = push_to_fixpoint(join, &mut ctx);

        let arena = ctx.scalar_arena();
        let arena = arena.borrow();
        assert_eq!(terms(&arena, join_condition(&out)), vec![xk, yk]);
        let Operator::LogicalScan(a) = &out.left().op else {
            panic!("the equality must end in the scan");
        };
        let expected = if existing == Some(true) { yx } else { xy };
        assert_eq!(a.predicates, vec![expected]);
        let Operator::LogicalScan(b) = &out.right().op else {
            panic!("nothing is implied for the other input");
        };
        assert!(b.predicates.is_empty());
    }
}

mod selected_boolean_factor;
