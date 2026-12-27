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

//! Check which inferred constraints are visible across nested joins.

use std::cell::RefCell;
use std::rc::Rc;

use super::*;
use crate::analysis::{BinOp, ExprKind, OutputColumn, TypedExpr};
use crate::optimizer::operator::{LogicalJoinOp, ProjectOp, ScalarProjectItem, ScanOp};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::table::TableDef;
use novarocks_catalog_types::schema::ColumnDef;

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(std::iter::empty::<String>());
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

fn scan_opt(alias: &str, table: &str, cols: &[(&str, u32, bool)]) -> OptExpr {
    let scan = ScanOp {
        database: "default".to_string(),
        table: TableDef {
            name: table.to_string(),
            columns: cols
                .iter()
                .map(|(name, _, nullable)| ColumnDef {
                    name: name.to_string(),
                    data_type: DataType::Int32,
                    nullable: *nullable,
                    write_default: None,
                    logical_type: None,
                })
                .collect(),
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: Some(alias.to_string()),
        stats_ref: None,
        columns: cols
            .iter()
            .map(|(name, id, nullable)| OutputColumn {
                column_id: ColumnId::new_for_test(*id),
                name: name.to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Int32,
                    *nullable,
                ),

                is_internal: false,
            })
            .collect(),
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    };
    OptExpr::leaf(Operator::LogicalScan(scan))
}

fn col_typed(qualifier: &str, name: &str, id: u32, nullable: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: ColumnId::new_for_test(id),
            qualifier: Some(qualifier.to_string()),
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, nullable),
    }
}

fn eq_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn and_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(left),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(right),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),
    }
}

fn join_opt(
    arena: &mut ScalarArena,
    jt: JoinKind,
    left: OptExpr,
    right: OptExpr,
    cond: Option<TypedExpr>,
) -> OptExpr {
    let condition = cond.map(|c| {
        crate::planner::optimizer_bridge::scalar::intern_typed(
            arena,
            &c,
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap()
    });
    OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: jt,
            condition,
        }),
        vec![left, right],
    )
}

/// Returns (left_child_is_filter, right_child_is_filter) for the rule's output.
fn side_filters(out: Result<RewriteResult, SqlCompileError>) -> (bool, bool) {
    match out.unwrap() {
        RewriteResult::Unchanged => (false, false),
        RewriteResult::Changed(plan) => {
            let Operator::LogicalJoin(_) = &plan.op else {
                panic!("rule must return a Join");
            };
            (
                matches!(&plan.left().op, Operator::LogicalFilter(_)),
                matches!(&plan.right().op, Operator::LogicalFilter(_)),
            )
        }
        RewriteResult::Rejected(_) => (false, false),
    }
}

/// Count IS NOT NULL conjuncts in a Filter's predicate (0 if not a Filter).
fn not_null_count(expr: &OptExpr, arena: &ScalarArena) -> usize {
    let Operator::LogicalFilter(f) = &expr.op else {
        return 0;
    };
    not_null_count_scalar(arena, f.predicate)
}

fn not_null_count_scalar(arena: &ScalarArena, expr: ScalarId) -> usize {
    match arena.node(expr) {
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => not_null_count_scalar(arena, *left) + not_null_count_scalar(arena, *right),
        ScalarNode::IsNull { negated: true, .. } => 1,
        _ => 0,
    }
}

fn inner_eq_join_opt(
    arena: &mut ScalarArena,
    left_nullable: bool,
    right_nullable: bool,
) -> OptExpr {
    join_opt(
        arena,
        JoinKind::Inner,
        scan_opt("l", "tl", &[("a", 1, left_nullable)]),
        scan_opt("r", "tr", &[("b", 2, right_nullable)]),
        Some(eq_expr(
            col_typed("l", "a", 1, left_nullable),
            col_typed("r", "b", 2, right_nullable),
        )),
    )
}

fn filtered_scan_opt(arena: &mut ScalarArena, alias: &str, id: u32) -> OptExpr {
    let operand = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &col_typed(alias, "k", id, true),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    wrap_not_null(
        scan_opt(alias, alias, &[("k", id, true)]),
        vec![operand],
        arena,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap()
}

#[test]
fn pushed_not_null_below_inner_join_is_visible_to_outer_derivation() {
    let mut arena = ScalarArena::new();
    // Predicate pushdown has moved both facts below the nested join. An
    // outer join still sees those filtered values, even though its child
    // no longer has a Filter immediately at the root.
    let left = filtered_scan_opt(&mut arena, "l", 1);
    let right = filtered_scan_opt(&mut arena, "r", 2);
    let nested = join_opt(
        &mut arena,
        JoinKind::Inner,
        left,
        right,
        Some(eq_expr(
            col_typed("l", "k", 1, true),
            col_typed("r", "k", 2, true),
        )),
    );
    let outer = join_opt(
        &mut arena,
        JoinKind::Inner,
        nested,
        scan_opt("s", "s", &[("k", 3, false)]),
        Some(eq_expr(
            col_typed("l", "k", 1, true),
            col_typed("s", "k", 3, false),
        )),
    );
    let mut ctx = make_ctx(arena);
    assert!(matches!(
        DeriveJoinNotNullPredicate.apply(outer, &mut ctx).unwrap(),
        RewriteResult::Unchanged
    ));
}

#[test]
fn projected_predicate_facts_follow_exact_alias_ids_only() {
    let mut arena = ScalarArena::new();
    let source = filtered_scan_opt(&mut arena, "l", 1);
    let item = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &col_typed("l", "k", 1, true),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let computed = is_not_null(
        &mut arena,
        item,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let projected = OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: vec![
                ScalarProjectItem {
                    expr: item,
                    output_name: "renamed".into(),
                    output_column_id: ColumnId::new_for_test(11),
                    expr_display: None,
                },
                ScalarProjectItem {
                    expr: computed,
                    output_name: "computed".into(),
                    output_column_id: ColumnId::new_for_test(12),
                    expr_display: None,
                },
            ],
            output_qualifier: None,
        }),
        vec![source],
    );
    assert_eq!(
        spine_not_null(&projected, &arena),
        HashSet::from([ColumnId::new_for_test(11)])
    );
}

#[test]
fn outer_join_null_extension_does_not_inherit_filtered_side_facts() {
    for (kind, expected) in [
        (JoinKind::LeftOuter, vec![1]),
        (JoinKind::RightOuter, vec![2]),
        (JoinKind::FullOuter, vec![]),
    ] {
        let mut arena = ScalarArena::new();
        let left = filtered_scan_opt(&mut arena, "l", 1);
        let right = filtered_scan_opt(&mut arena, "r", 2);
        let joined = join_opt(
            &mut arena,
            kind,
            left,
            right,
            Some(eq_expr(
                col_typed("l", "k", 1, true),
                col_typed("r", "k", 2, true),
            )),
        );
        assert_eq!(
            spine_not_null(&joined, &arena),
            expected.into_iter().map(ColumnId::new_for_test).collect(),
            "{kind:?} must discard facts for null-extended output values"
        );
    }
}

#[test]
fn join_type_safety_table() {
    let cases = [
        (JoinKind::Inner, true, true),
        (JoinKind::LeftSemi, false, true),
        (JoinKind::RightSemi, true, false),
        (JoinKind::LeftAnti, false, false),
        (JoinKind::RightAnti, false, false),
        (JoinKind::NullAwareLeftAnti, false, false),
        (JoinKind::LeftOuter, false, false),
        (JoinKind::RightOuter, false, false),
        (JoinKind::FullOuter, false, false),
        (JoinKind::Cross, false, false),
    ];
    for (jt, exp_l, exp_r) in cases {
        let mut arena = ScalarArena::new();
        let cond = if matches!(jt, JoinKind::Cross) {
            None
        } else {
            Some(eq_expr(
                col_typed("l", "a", 1, true),
                col_typed("r", "b", 2, true),
            ))
        };
        let plan = join_opt(
            &mut arena,
            jt,
            scan_opt("l", "tl", &[("a", 1, true)]),
            scan_opt("r", "tr", &[("b", 2, true)]),
            cond,
        );
        let mut ctx = make_ctx(arena);
        assert_eq!(
            side_filters(DeriveJoinNotNullPredicate.apply(plan, &mut ctx)),
            (exp_l, exp_r),
            "join type {jt:?}"
        );
    }
}

#[test]
fn non_nullable_keys_are_skipped() {
    {
        let mut arena = ScalarArena::new();
        let plan = inner_eq_join_opt(&mut arena, false, false);
        let mut ctx = make_ctx(arena);
        assert_eq!(
            side_filters(DeriveJoinNotNullPredicate.apply(plan, &mut ctx)),
            (false, false)
        );
    }
    {
        // Only the nullable side gets a filter.
        let mut arena = ScalarArena::new();
        let plan = inner_eq_join_opt(&mut arena, true, false);
        let mut ctx = make_ctx(arena);
        assert_eq!(
            side_filters(DeriveJoinNotNullPredicate.apply(plan, &mut ctx)),
            (true, false)
        );
    }
}

#[test]
fn composite_inner_key_derives_all_columns_on_each_side() {
    let mut arena = ScalarArena::new();
    let plan = join_opt(
        &mut arena,
        JoinKind::Inner,
        scan_opt("l", "tl", &[("a", 1, true), ("a2", 3, true)]),
        scan_opt("r", "tr", &[("b", 2, true), ("b2", 4, true)]),
        Some(and_expr(
            eq_expr(col_typed("l", "a", 1, true), col_typed("r", "b", 2, true)),
            eq_expr(col_typed("l", "a2", 3, true), col_typed("r", "b2", 4, true)),
        )),
    );
    let mut ctx = make_ctx(arena);
    let result = DeriveJoinNotNullPredicate.apply(plan, &mut ctx).unwrap();
    let RewriteResult::Changed(rewritten) = result else {
        panic!("expected Changed");
    };
    let Operator::LogicalJoin(_) = &rewritten.op else {
        panic!("expected join");
    };
    let arena_ref = ctx.scalar_arena();
    let arena = arena_ref.borrow();
    assert_eq!(not_null_count(rewritten.left(), &arena), 2);
    assert_eq!(not_null_count(rewritten.right(), &arena), 2);
}

#[test]
fn idempotent_second_apply_is_noop() {
    let mut arena = ScalarArena::new();
    let plan = inner_eq_join_opt(&mut arena, true, true);
    let mut ctx = make_ctx(arena);
    let first = DeriveJoinNotNullPredicate.apply(plan, &mut ctx).unwrap();
    let RewriteResult::Changed(once) = first else {
        panic!("first apply expected Changed");
    };
    // Second application over the already-derived plan must not change it.
    let second = DeriveJoinNotNullPredicate.apply(once, &mut ctx).unwrap();
    assert!(matches!(second, RewriteResult::Unchanged));
}

#[test]
fn idempotent_when_not_null_already_in_scan_predicates() {
    // State B: IS NOT NULL already pushed into scan.predicates (as
    // PushDownPredicateScan would do). The rule must NOT re-derive.
    let mut arena = ScalarArena::new();
    let not_null_pred_l = TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(col_typed("l", "a", 1, true)),
            negated: true,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    let not_null_pred_r = TypedExpr {
        kind: ExprKind::IsNull {
            expr: novarocks_sql_parser::ast::AstBox::new(col_typed("r", "b", 2, true)),
            negated: true,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };
    let pred_l_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &not_null_pred_l,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let pred_r_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &not_null_pred_r,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();

    let left_scan = ScanOp {
        database: "default".to_string(),
        table: TableDef {
            name: "tl".to_string(),
            columns: vec![ColumnDef {
                name: "a".to_string(),
                data_type: DataType::Int32,
                nullable: true,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: Some("l".to_string()),
        stats_ref: None,
        columns: vec![OutputColumn {
            column_id: ColumnId::new_for_test(1),
            name: "a".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),

            is_internal: false,
        }],
        predicates: vec![pred_l_id],
        required_columns: None,
        mv_rewritten_from: None,
    };
    let right_scan = ScanOp {
        database: "default".to_string(),
        table: TableDef {
            name: "tr".to_string(),
            columns: vec![ColumnDef {
                name: "b".to_string(),
                data_type: DataType::Int32,
                nullable: true,
                write_default: None,
                logical_type: None,
            }],
            iceberg_row_lineage_metadata_columns: vec![],
            source: crate::compiler::mv_rewrite::test_scan_source(
                crate::planner::table::SqlScanKind::ConnectorRead,
            ),
        },
        alias: Some("r".to_string()),
        stats_ref: None,
        columns: vec![OutputColumn {
            column_id: ColumnId::new_for_test(2),
            name: "b".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),

            is_internal: false,
        }],
        predicates: vec![pred_r_id],
        required_columns: None,
        mv_rewritten_from: None,
    };

    let cond = eq_expr(col_typed("l", "a", 1, true), col_typed("r", "b", 2, true));
    let cond_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &cond,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let plan = OptExpr::new(
        Operator::LogicalJoin(LogicalJoinOp {
            output_columns: None,
            naa_author: None,
            join_type: JoinKind::Inner,
            condition: Some(cond_id),
        }),
        vec![
            OptExpr::leaf(Operator::LogicalScan(left_scan)),
            OptExpr::leaf(Operator::LogicalScan(right_scan)),
        ],
    );
    let mut ctx = make_ctx(arena);
    let result = DeriveJoinNotNullPredicate.apply(plan, &mut ctx).unwrap();
    assert!(matches!(result, RewriteResult::Unchanged));
}

#[test]
fn a_later_equality_does_not_derive_not_null_before_a_checked_on_term() {
    let mut arena = ScalarArena::new();
    let left = col_typed("l", "a", 1, true);
    let right = col_typed("r", "b", 2, true);
    let checked = crate::common::binary_operator::test_operator(
        BinOp::Div,
        right.clone(),
        right.clone(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let on = and_expr(eq_expr(checked, right.clone()), eq_expr(left, right));
    let plan = join_opt(
        &mut arena,
        JoinKind::Inner,
        scan_opt("l", "tl", &[("a", 1, true)]),
        scan_opt("r", "tr", &[("b", 2, true)]),
        Some(on),
    );
    let Operator::LogicalJoin(join) = &plan.op else {
        unreachable!()
    };
    assert!(
        arena
            .effects(join.condition.unwrap())
            .expression
            .may_raise_row_error
    );
    assert!(matches!(
        DeriveJoinNotNullPredicate
            .apply(plan, &mut make_ctx(arena))
            .unwrap(),
        RewriteResult::Unchanged
    ));
}

#[test]
fn non_equi_and_missing_condition_skipped() {
    {
        let mut arena = ScalarArena::new();
        let plan = join_opt(
            &mut arena,
            JoinKind::Inner,
            scan_opt("l", "tl", &[("a", 1, true)]),
            scan_opt("r", "tr", &[("b", 2, true)]),
            None,
        );
        let mut ctx = make_ctx(arena);
        assert!(matches!(
            DeriveJoinNotNullPredicate.apply(plan, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
    }
    {
        let mut arena = ScalarArena::new();
        let gt = crate::common::binary_operator::test_operator(
            BinOp::Gt,
            col_typed("l", "a", 1, true),
            col_typed("r", "b", 2, true),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        let plan = join_opt(
            &mut arena,
            JoinKind::Inner,
            scan_opt("l", "tl", &[("a", 1, true)]),
            scan_opt("r", "tr", &[("b", 2, true)]),
            Some(gt),
        );
        let mut ctx = make_ctx(arena);
        assert!(matches!(
            DeriveJoinNotNullPredicate.apply(plan, &mut ctx).unwrap(),
            RewriteResult::Unchanged
        ));
    }
}
