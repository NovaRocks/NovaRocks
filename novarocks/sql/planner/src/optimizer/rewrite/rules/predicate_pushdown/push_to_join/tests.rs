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
    format!("{:?}", materialize(&arena, predicate).kind)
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

mod selected_boolean_factor;
