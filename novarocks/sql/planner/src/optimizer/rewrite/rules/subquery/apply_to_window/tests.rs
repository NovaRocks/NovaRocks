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

//! Inspect the correlated Apply patterns that qualify for a window rewrite.

use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{
    BinOp, ExprKind, JoinKind, LiteralValue, OutputColumn, ProjectItem, TypedExpr,
};
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::common::ApplyKind;
use crate::optimizer::operator::Operator;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::subquery::bridge::opt_expr_to_plan;
use crate::optimizer::rewrite::rules::utils::{collect_column_id_refs, split_and};
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{
    LogicalAggregateNode, LogicalApplyNode, LogicalJoinNode, LogicalPlanKind, LogicalPlanNode,
};
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use crate::planner::payload::{
    AggregateCall, PlanFilterNode, PlanLimitNode, PlanProjectNode, PlanScanNode,
};
use crate::planner::table::TableDef;

fn check_preconditions(
    where_pred: &TypedExpr,
    apply: &LogicalApplyNode,
    apply_left: &LogicalPlanNode,
    apply_right: &LogicalPlanNode,
) -> Option<()> {
    let apply_plan = LogicalPlanNode::new(
        LogicalPlanKind::apply(apply.clone()),
        vec![apply_left.clone(), apply_right.clone()],
        None,
    );
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: where_pred.clone(),
        }),
        vec![apply_plan],
        None,
    );
    let mut arena = ScalarArena::new();
    let opt = to_optimizer_expr(&plan, &mut arena);
    let Operator::LogicalFilter(filter) = &opt.op else {
        return None;
    };
    let apply_expr = opt.unary_input();
    let Operator::LogicalApply(apply_op) = &apply_expr.op else {
        return None;
    };
    super::check_preconditions_opt(
        filter.predicate,
        apply_op,
        apply_expr.left(),
        apply_expr.right(),
        &arena,
    )
    .map(|_| ())
}

// ---- Column ID constants -------------------------------------------------
// Outer lineitem scan (table_id=1, first instance)
const L_ORDERKEY: ColumnId = ColumnId(1);
const L_PARTKEY: ColumnId = ColumnId(2);
const L_QUANTITY: ColumnId = ColumnId(3);
// part scan (table_id=2)
const P_PARTKEY: ColumnId = ColumnId(10);
const P_BRAND: ColumnId = ColumnId(11);
// Inner lineitem scan (table_id=1, second instance — same physical table, different ColumnIds)
const INNER_L_PARTKEY: ColumnId = ColumnId(20);
const INNER_L_QUANTITY: ColumnId = ColumnId(21);
// AVG result
const AVG_RESULT: ColumnId = ColumnId(30);
// Apply output
const APPLY_OUT: ColumnId = ColumnId(50);

fn col_ref(id: ColumnId, name: &str, dt: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(dt, false),
    }
}

fn col_ref_nullable(id: ColumnId, name: &str, dt: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(dt, true),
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

fn lt_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Lt,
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
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    }
}

fn mul_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Mul,
        left,
        right,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn str_lit(s: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::String(s.to_string())),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
    }
}

fn float_lit(v: f64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Float(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
    }
}

/// Build `Scan(lineitem, table_id=1)` for the outer left side (first instance).
fn make_outer_lineitem_scan() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: "lineitem".to_string(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "test_catalog",
                    "default",
                    "lineitem",
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: vec![
                OutputColumn {
                    column_id: L_ORDERKEY,
                    name: "l_orderkey".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: L_PARTKEY,
                    name: "l_partkey".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: L_QUANTITY,
                    name: "l_quantity".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Float64,
                        false,
                    ),

                    is_internal: false,
                },
            ],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

/// Build `Scan(part, table_id=2)`.
fn make_part_scan() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: "part".to_string(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "test_catalog",
                    "default",
                    "part",
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: vec![
                OutputColumn {
                    column_id: P_PARTKEY,
                    name: "p_partkey".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: P_BRAND,
                    name: "p_brand".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Utf8,
                        false,
                    ),

                    is_internal: false,
                },
            ],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

/// Build inner `Scan(lineitem, table_id=1)` — second instance with INNER_ ColumnIds.
fn make_inner_lineitem_scan() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: "lineitem".to_string(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "test_catalog",
                    "default",
                    "lineitem",
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: vec![
                OutputColumn {
                    column_id: INNER_L_PARTKEY,
                    name: "l_partkey".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: INNER_L_QUANTITY,
                    name: "l_quantity".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Float64,
                        false,
                    ),

                    is_internal: false,
                },
            ],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

/// Build outer left plan: `CrossJoin(lineitem_scan, part_scan)`.
fn make_outer_join() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![make_outer_lineitem_scan(), make_part_scan()],
        None,
    )
}

/// Build inner aggregate: `Agg{group_by:[inner_l_partkey], avg(l_quantity)}(inner_scan)`.
/// This is the post-PushDownApplyAggFilter shape.
fn make_inner_avg_agg() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64)],
            aggregates: vec![AggregateCall {
                name: "avg".to_string(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Float64,
                    true,
                ),
                output_column_id: AVG_RESULT,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col_ref(INNER_L_QUANTITY, "l_quantity", DataType::Float64)],
                    vec![],
                    crate::functions::test_resolved_aggregate("avg", &[DataType::Float64], false),
                ),
            }],
            output_columns: vec![
                OutputColumn {
                    column_id: INNER_L_PARTKEY,
                    name: "l_partkey".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: AVG_RESULT,
                    name: "avg(l_quantity)".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Float64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![make_inner_lineitem_scan()],
        None,
    )
}

/// Build the q17-shaped `Filter(Apply(...))` plan.
///
/// WHERE predicate:
///   (part.p_partkey == lineitem.l_partkey)
///   AND (part.p_brand == 'x')
///   AND (lineitem.l_quantity < APPLY_OUT)
///
/// Apply: left = CrossJoin(lineitem, part), right = avg_agg(inner_lineitem),
///        correlation_conjuncts = [part.p_partkey == inner.l_partkey],
///        need_check_max_rows = false.
fn winmagic_filter_apply() -> LogicalPlanNode {
    // Correlation conjunct: part.p_partkey == inner.l_partkey
    let corr_conj = eq_expr(
        col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
        col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
    );

    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "avg_subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: true,
            },
            inner_output_column_id: AVG_RESULT,
            correlation_column_ids: vec![P_PARTKEY],
            correlation_conjuncts: vec![corr_conj],
            residual_predicate: None,
            need_check_max_rows: false,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_outer_join(), make_inner_avg_agg()],
        None,
    );

    // WHERE: (p_partkey == l_partkey) AND (p_brand == 'x') AND (l_quantity < APPLY_OUT)
    let pred = and_expr(
        and_expr(
            // corr twin: outer p_partkey == outer l_partkey
            eq_expr(
                col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
                col_ref(L_PARTKEY, "l_partkey", DataType::Int64),
            ),
            // extra: p_brand == 'x'  (references only correlated_outer_table=part)
            eq_expr(col_ref(P_BRAND, "p_brand", DataType::Utf8), str_lit("x")),
        ),
        // subquery comparison: l_quantity < APPLY_OUT
        lt_expr(
            col_ref(L_QUANTITY, "l_quantity", DataType::Float64),
            col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
        ),
    );

    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate: pred }),
        vec![apply],
        None,
    )
}

/// Variant of the base fixture but with a leading Project above the agg:
/// `Project[inner_output_col_id := 2.0 * AVG_RESULT](Agg)`.
/// Here `inner_output_column_id` is VAL_ID (100), not AVG_RESULT.
fn winmagic_filter_apply_with_project() -> (LogicalPlanNode, ColumnId) {
    const VAL_ID: ColumnId = ColumnId(100);
    let corr_conj = eq_expr(
        col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
        col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
    );
    // Project: VAL_ID := 2.0 * AVG_RESULT
    let project_expr = mul_expr(
        float_lit(2.0),
        col_ref_nullable(AVG_RESULT, "avg(l_quantity)", DataType::Float64),
    );
    let projected_right = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![
                // passthrough: l_partkey
                ProjectItem {
                    expr: col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
                    output_name: "l_partkey".to_string(),
                    output_column_id: INNER_L_PARTKEY,
                },
                // computed: 2.0 * avg -> VAL_ID
                ProjectItem {
                    expr: project_expr,
                    output_name: "val".to_string(),
                    output_column_id: VAL_ID,
                },
            ],
            output_qualifier: None,
        }),
        vec![make_inner_avg_agg()],
        None,
    );
    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "val_subq", DataType::Float64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "val_subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: true,
            },
            inner_output_column_id: VAL_ID,
            correlation_column_ids: vec![P_PARTKEY],
            correlation_conjuncts: vec![corr_conj],
            residual_predicate: None,
            need_check_max_rows: false,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_outer_join(), projected_right],
        None,
    );
    let pred = and_expr(
        and_expr(
            eq_expr(
                col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
                col_ref(L_PARTKEY, "l_partkey", DataType::Int64),
            ),
            eq_expr(col_ref(P_BRAND, "p_brand", DataType::Utf8), str_lit("x")),
        ),
        lt_expr(
            col_ref(L_QUANTITY, "l_quantity", DataType::Float64),
            col_ref_nullable(APPLY_OUT, "val_subq", DataType::Float64),
        ),
    );
    (
        LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate: pred }),
            vec![apply],
            None,
        ),
        VAL_ID,
    )
}

fn ctx() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    ctx
}

fn column_ref_factory_for_fixtures() -> Rc<RefCell<ColumnRefFactory>> {
    let factory = Rc::new(RefCell::new(ColumnRefFactory::new()));
    factory.borrow_mut().reserve_until(101);
    factory
}

fn ctx_with_factory() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_function_catalog(sql_catalog![Numeric, Value, System, Aggregate].snapshot());
    ctx.set_column_ref_factory(column_ref_factory_for_fixtures());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    ctx
}

fn to_opt_expr(plan: &LogicalPlanNode, ctx: &mut RewriteContext) -> OptExpr {
    to_optimizer_expr(plan, &mut ctx.scalar_arena().borrow_mut())
}

fn mat_plan(expr: &OptExpr, ctx: &RewriteContext) -> LogicalPlanNode {
    opt_expr_to_plan(expr, &ctx.scalar_arena().borrow())
}

// ---- matches() tests --------------------------------------------------------

#[test]
fn matches_returns_true_for_q17_shape() {
    let rule = ApplyToWindow;
    let plan = winmagic_filter_apply();
    let mut ctx = ctx();
    let expr = to_opt_expr(&plan, &mut ctx);
    assert!(
        bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );
    assert!(rule.matches(&expr, &ctx));
}

#[test]
fn pattern_rejects_bare_apply() {
    let rule = ApplyToWindow;
    // Apply without Filter wrapper → should not match
    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "subq", DataType::Float64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: true,
            },
            inner_output_column_id: AVG_RESULT,
            correlation_column_ids: vec![P_PARTKEY],
            correlation_conjuncts: vec![eq_expr(
                col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
                col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
            )],
            residual_predicate: None,
            need_check_max_rows: false,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_outer_join(), make_inner_avg_agg()],
        None,
    );
    let mut ctx = ctx();
    let expr = to_opt_expr(&apply, &mut ctx);
    assert!(
        bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn pattern_rejects_filter_over_non_apply_child() {
    let rule = ApplyToWindow;
    let filter_over_join = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: TypedExpr {
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Boolean,
                    false,
                ),

                kind: ExprKind::Literal(LiteralValue::Bool(true)),
            },
        }),
        vec![make_outer_join()],
        None,
    );
    let mut ctx = ctx();
    let expr = to_opt_expr(&filter_over_join, &mut ctx);

    assert!(
        bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none()
    );
}

#[test]
fn matches_checks_apply_field_predicates_after_pattern_gate() {
    fn matches_with_apply(apply_mutator: impl FnOnce(&mut LogicalApplyNode)) -> bool {
        let rule = ApplyToWindow;
        let plan = winmagic_filter_apply();
        let (predicate, apply, left, right) = extract_filter_apply(&plan);
        let mut apply = apply.clone();
        apply_mutator(&mut apply);
        let plan = make_filter_apply(predicate.clone(), apply, left.clone(), right.clone());
        let mut ctx = ctx();
        let expr = to_opt_expr(&plan, &mut ctx);
        assert!(
            bind_tree(
                &rule.pattern(),
                &expr,
                crate::optimizer::test_optimizer_control()
            )
            .unwrap()
            .is_some()
        );
        rule.matches(&expr, &ctx)
    }

    assert!(matches_with_apply(|_| {}));
    assert!(!matches_with_apply(|apply| {
        apply.kind = ApplyKind::Exists { negated: false };
    }));
    assert!(!matches_with_apply(|apply| {
        apply.need_check_max_rows = true;
    }));
    assert!(!matches_with_apply(|apply| {
        apply.correlation_conjuncts.clear();
    }));
}

// ---- transform tests --------------------------------------------------------

/// The transform must emit a Window with exactly one WindowExpr (avg),
/// with partition_by pointing to the OUTER p_partkey, args[0] pointing
/// to the OUTER l_quantity (NOT inner INNER_L_QUANTITY), and no Apply
/// anywhere in the result tree.
#[test]
fn transform_emits_window_over_outer() {
    let rule = ApplyToWindow;
    let plan = winmagic_filter_apply();
    let mut ctx = ctx_with_factory();
    let expr = to_opt_expr(&plan, &mut ctx);

    let result = rule.apply(expr, &mut ctx).expect("apply must not error");
    let RewriteResult::Changed(result_expr) = result else {
        panic!("expected Changed, got Unchanged");
    };
    let result = mat_plan(&result_expr, &ctx);

    // No Apply anywhere.
    assert!(
        super::super::find_residual_apply(&result_expr).is_none(),
        "Apply must be gone after transform"
    );

    // after-window Filter at the top.
    let LogicalPlanKind::Filter(_after_filter) = &result.kind else {
        panic!("expected after-window Filter at root, got: {:?}", result);
    };

    // Window inside.
    let window_plan = result.unary_input();
    let LogicalPlanKind::Window(window_node) = &window_plan.kind else {
        panic!("expected Window under after-filter");
    };
    assert_eq!(window_node.window_exprs.len(), 1);
    let win_expr = &window_node.window_exprs[0];
    assert_eq!(win_expr.name, "avg");
    assert_eq!(
        win_expr.aggregate_binding.as_ref(),
        Some(&crate::functions::test_resolved_aggregate(
            "avg",
            &[DataType::Float64],
            false,
        )),
        "ApplyToWindow must preserve the exact aggregate overload selected before rewrite"
    );

    // Partition-by: one ColumnRef pointing to OUTER p_partkey (P_PARTKEY = 10).
    assert_eq!(win_expr.partition_by.len(), 1);
    let ExprKind::ColumnRef {
        column_id: pb_id, ..
    } = &win_expr.partition_by[0].kind
    else {
        panic!("expected ColumnRef in partition_by");
    };
    assert_eq!(
        *pb_id, P_PARTKEY,
        "partition_by must reference outer p_partkey"
    );

    // args[0] must reference OUTER l_quantity (L_QUANTITY = 3, NOT INNER_L_QUANTITY = 21).
    assert_eq!(win_expr.args.len(), 1);
    let ExprKind::ColumnRef {
        column_id: arg_id, ..
    } = &win_expr.args[0].kind
    else {
        panic!("expected ColumnRef in window args");
    };
    assert_eq!(
        *arg_id, L_QUANTITY,
        "window arg must reference outer lineitem.l_quantity (id=3), not inner (id=21)"
    );

    // Sort under Window.
    let sort_plan = window_plan.unary_input();
    let LogicalPlanKind::Sort(sort_node) = &sort_plan.kind else {
        panic!("expected Sort under Window");
    };
    assert_eq!(sort_node.items.len(), 1);
    assert_eq!(sort_node.analytic_partition_by.len(), 1);

    // before-window Filter under Sort.
    let before_filter_plan = sort_plan.unary_input();
    let LogicalPlanKind::Filter(before_filter) = &before_filter_plan.kind else {
        panic!("expected before-window Filter under Sort");
    };
    // before-filter predicate must contain p_partkey == l_partkey AND p_brand == 'x'
    // (NOT the l_quantity < APPLY_OUT conjunct).
    let before_conjuncts = split_and(before_filter.predicate.clone());
    // Should not contain any reference to APPLY_OUT.
    for c in &before_conjuncts {
        let ids = collect_column_id_refs(c);
        assert!(
            !ids.contains(&APPLY_OUT),
            "before-window filter must not reference APPLY_OUT"
        );
    }
    // before-filter input is the original CrossJoin.
    assert!(
        matches!(
            &before_filter_plan.unary_input().kind,
            LogicalPlanKind::Join(_)
        ),
        "before-window filter input must be the original Join"
    );
}

/// The after-window Filter predicate must reference WIN_ID (the minted window
/// output column), not APPLY_OUT and not the inner AVG_RESULT.
///
/// Two sub-cases:
/// (a) bare aggregate (no leading Project): value_expr == ColumnRef(WIN_ID).
/// (b) with leading Project (`2 * avg`): value_expr == `2.0 * ColumnRef(WIN_ID)`.
#[test]
fn transform_rewrites_subquery_comparison_to_window_col() {
    let rule = ApplyToWindow;

    // --- (a) Bare aggregate (no leading Project) ---
    {
        let plan = winmagic_filter_apply();
        let mut ctx = ctx_with_factory();
        let expr = to_opt_expr(&plan, &mut ctx);
        let result = rule.apply(expr, &mut ctx).unwrap();
        let RewriteResult::Changed(result_expr) = result else {
            panic!("expected Changed")
        };
        let result = mat_plan(&result_expr, &ctx);
        let LogicalPlanKind::Filter(after) = &result.kind else {
            panic!("expected Filter")
        };
        let LogicalPlanKind::Window(win) = &result.unary_input().kind else {
            panic!("expected Window")
        };
        let win_id = win.window_exprs[0].output_column_id;

        // The after-filter predicate must reference win_id, not APPLY_OUT, not AVG_RESULT.
        let refs = collect_column_id_refs(&after.predicate);
        assert!(
            refs.contains(&win_id),
            "after-window predicate must reference WIN_ID (bare agg case)"
        );
        assert!(
            !refs.contains(&APPLY_OUT),
            "after-window predicate must NOT reference APPLY_OUT"
        );
        assert!(
            !refs.contains(&AVG_RESULT),
            "after-window predicate must NOT reference inner AVG_RESULT"
        );
    }

    // --- (b) With leading Project (2 * avg) ---
    {
        let (plan, _val_id) = winmagic_filter_apply_with_project();
        let mut ctx = ctx_with_factory();
        let expr = to_opt_expr(&plan, &mut ctx);
        let result = rule.apply(expr, &mut ctx).unwrap();
        let RewriteResult::Changed(result_expr) = result else {
            panic!("expected Changed")
        };
        let result = mat_plan(&result_expr, &ctx);
        let LogicalPlanKind::Filter(after) = &result.kind else {
            panic!("expected Filter")
        };
        let LogicalPlanKind::Window(win) = &result.unary_input().kind else {
            panic!("expected Window")
        };
        let win_id = win.window_exprs[0].output_column_id;

        let refs = collect_column_id_refs(&after.predicate);
        assert!(
            refs.contains(&win_id),
            "after-window predicate must reference WIN_ID (project case)"
        );
        assert!(
            !refs.contains(&APPLY_OUT),
            "after-window predicate must NOT reference APPLY_OUT (project case)"
        );
        assert!(
            !refs.contains(&AVG_RESULT),
            "after-window predicate must NOT reference inner AVG_RESULT (project case)"
        );
        // The value expression must be `2.0 * WIN_ID`, i.e. the BinaryOp must be Mul.
        // Walk the predicate: find the BinaryOp whose right (or left) is ColumnRef(win_id).
        fn contains_mul_with_win(expr: &TypedExpr, win_id: ColumnId) -> bool {
            if let Some((novarocks_scalar_types::OperatorFunction::Multiply, [left, right])) =
                crate::common::binary_operator::typed_operands(expr)
                && [left, right]
                    .into_iter()
                    .any(|part| collect_column_id_refs(part).contains(&win_id))
            {
                return true;
            }
            match &expr.kind {
                ExprKind::FunctionCall { args, .. } => {
                    args.iter().any(|arg| contains_mul_with_win(arg, win_id))
                }
                ExprKind::BooleanConnective { left, right, .. }
                | ExprKind::Let {
                    initializer: left,
                    body: right,
                    ..
                } => contains_mul_with_win(left, win_id) || contains_mul_with_win(right, win_id),
                _ => false,
            }
        }
        assert!(
            contains_mul_with_win(&after.predicate, win_id),
            "after-window predicate for project case must contain (2.0 * WIN_ID)"
        );
    }
}

/// When preconditions fail (e.g. self-join on outer), the rule must return Unchanged.
#[test]
fn transform_unchanged_when_precondition_fails() {
    let rule = ApplyToWindow;
    // Self-join outer: CrossJoin(lineitem(table_id=1), lineitem(table_id=1))
    let plan = winmagic_filter_apply();
    let (pred, a_orig, _, right) = extract_filter_apply(&plan);
    let bad_left = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![make_outer_lineitem_scan(), make_outer_lineitem_scan()],
        None,
    );
    let bad_plan = make_filter_apply(pred.clone(), a_orig.clone(), bad_left, right.clone());

    let mut ctx = ctx_with_factory();
    let expr = to_opt_expr(&bad_plan, &mut ctx);
    let result = rule.apply(expr, &mut ctx).expect("must not error");
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "self-join fixture must produce Unchanged"
    );
}

// ---- precondition tests -----------------------------------------------------

/// Helper: extract the LogicalApplyNode and predicate from the canonical Filter(Apply) fixture.
fn extract_filter_apply(
    plan: &LogicalPlanNode,
) -> (
    &TypedExpr,
    &LogicalApplyNode,
    &LogicalPlanNode,
    &LogicalPlanNode,
) {
    let LogicalPlanKind::Filter(f) = &plan.kind else {
        panic!("expected Filter")
    };
    let apply_plan = plan.unary_input();
    let LogicalPlanKind::Apply(a) = &apply_plan.kind else {
        panic!("expected Apply")
    };
    (&f.predicate, a, apply_plan.left(), apply_plan.right())
}

fn make_apply_plan(
    apply: LogicalApplyNode,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
) -> LogicalPlanNode {
    LogicalPlanNode::new(LogicalPlanKind::apply(apply), vec![left, right], None)
}

fn make_filter_apply(
    predicate: TypedExpr,
    apply: LogicalApplyNode,
    left: LogicalPlanNode,
    right: LogicalPlanNode,
) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate }),
        vec![make_apply_plan(apply, left, right)],
        None,
    )
}

fn with_kind_like(original: &LogicalPlanNode, kind: LogicalPlanKind) -> LogicalPlanNode {
    LogicalPlanNode::new(
        kind,
        original.children.clone(),
        original.required_output_columns.clone(),
    )
}

#[test]
fn precond_accepts_q17_shape() {
    let plan = winmagic_filter_apply();
    let (pred, a, left, right) = extract_filter_apply(&plan);
    assert!(
        check_preconditions(pred, a, left, right).is_some(),
        "q17-shaped Filter(Apply) must pass all preconditions"
    );
}

#[test]
fn precond_reads_inner_aggregate_output_from_layout_when_group_key_is_hidden() {
    let plan = winmagic_filter_apply();
    let mut arena = ScalarArena::new();
    let opt = to_optimizer_expr(&plan, &mut arena);
    let Operator::LogicalFilter(filter) = &opt.op else {
        panic!("expected Filter");
    };
    let apply_expr = opt.unary_input();
    let Operator::LogicalApply(apply) = &apply_expr.op else {
        panic!("expected Apply");
    };
    let left = apply_expr.left().clone();
    let mut right = apply_expr.right().clone();
    let Operator::LogicalAggregate(agg) = &mut right.op else {
        panic!("expected right Aggregate");
    };
    agg.output_columns = agg.output_layout.aggregate_columns.clone();

    let matched = super::check_preconditions_opt(filter.predicate, apply, &left, &right, &arena)
        .expect("hidden group-key layout aggregate should satisfy preconditions");

    assert_eq!(matched.inner_agg_output.column_id, AVG_RESULT);
}

#[test]
fn precond_rejects_non_whitelist_agg() {
    let plan = winmagic_filter_apply();
    let (pred, a, left, right) = extract_filter_apply(&plan);
    let orig_agg = right.as_aggregate().unwrap();
    // `part` may repeat a key, and with it every row a sum or a count reads.
    for name in ["array_agg", "sum", "count"] {
        let bad_agg = LogicalAggregateNode {
            aggregates: vec![AggregateCall {
                name: name.to_string(),
                ..orig_agg.aggregates[0].clone()
            }],
            ..orig_agg.clone()
        };
        let bad_right = with_kind_like(right, LogicalPlanKind::Aggregate(bad_agg));
        assert!(
            check_preconditions(pred, a, left, &bad_right).is_none(),
            "{name} must reject"
        );
    }
}

#[test]
fn precond_rejects_distinct_agg() {
    let plan = winmagic_filter_apply();
    let (pred, a_orig, left, right) = extract_filter_apply(&plan);
    let a = a_orig.clone();
    let orig_agg = right.as_aggregate().unwrap();
    let bad_agg = LogicalAggregateNode {
        aggregates: vec![AggregateCall {
            distinct: true,
            ..orig_agg.aggregates[0].clone()
        }],
        ..orig_agg.clone()
    };
    let bad_right = with_kind_like(right, LogicalPlanKind::Aggregate(bad_agg));
    assert!(
        check_preconditions(pred, &a, left, &bad_right).is_none(),
        "distinct agg must reject"
    );
}

#[test]
fn precond_rejects_two_aggregates() {
    let plan = winmagic_filter_apply();
    let (pred, a_orig, left, right) = extract_filter_apply(&plan);
    let a = a_orig.clone();
    let orig_agg = right.as_aggregate().unwrap();
    let mut output_columns = orig_agg.output_columns.clone();
    let mut second_output = output_columns
        .last()
        .expect("aggregate output column")
        .clone();
    second_output.column_id = ColumnId(99);
    second_output.name = "min".to_string();
    output_columns.push(second_output);
    let two_agg = LogicalAggregateNode {
        aggregates: vec![
            orig_agg.aggregates[0].clone(),
            AggregateCall {
                name: "min".to_string(),
                output_column_id: ColumnId(99),
                ..orig_agg.aggregates[0].clone()
            },
        ],
        output_columns,
        ..orig_agg.clone()
    };
    let bad_right = with_kind_like(right, LogicalPlanKind::Aggregate(two_agg));
    assert!(
        check_preconditions(pred, &a, left, &bad_right).is_none(),
        "two aggregates must reject"
    );
}

#[test]
fn precond_rejects_self_join_outer() {
    // Outer: CrossJoin(lineitem(table_id=1), lineitem(table_id=1)) — two same-table scans
    let plan = winmagic_filter_apply();
    let (pred, a_orig, _, right) = extract_filter_apply(&plan);
    let a = a_orig.clone();
    // Replace part scan with another lineitem scan (same table_id=1)
    let dup_lineitem = make_outer_lineitem_scan();
    let bad_left = LogicalPlanNode::new(
        LogicalPlanKind::Join(LogicalJoinNode {
            naa_author: None,
            join_type: JoinKind::Cross,
            condition: None,
        }),
        vec![make_outer_lineitem_scan(), dup_lineitem],
        None,
    );
    assert!(
        check_preconditions(pred, &a, &bad_left, right).is_none(),
        "self-join (duplicate table) on outer must reject"
    );
}

#[test]
fn precond_rejects_table_set_mismatch() {
    // Subquery scans a table_id=99 absent from outer (outer has table_id=1 and 2)
    let plan = winmagic_filter_apply();
    let (pred, a_orig, left, right) = extract_filter_apply(&plan);
    let a = a_orig.clone();
    // Replace inner scan with one from table_id=99
    let foreign_scan = LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: "other".to_string(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source_for(
                    "test_catalog",
                    "default",
                    "other",
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: vec![
                OutputColumn {
                    column_id: INNER_L_PARTKEY,
                    name: "l_partkey".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: INNER_L_QUANTITY,
                    name: "l_quantity".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Float64,
                        false,
                    ),

                    is_internal: false,
                },
            ],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    );
    let orig_agg = right.as_aggregate().unwrap();
    let foreign_agg = LogicalAggregateNode { ..orig_agg.clone() };
    let bad_right = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(foreign_agg),
        vec![foreign_scan],
        right.required_output_columns.clone(),
    );
    assert!(
        check_preconditions(pred, &a, left, &bad_right).is_none(),
        "subquery with foreign table must reject"
    );
}

#[test]
fn precond_rejects_limit_in_subtree() {
    // Wrap outer left in a Limit node (not whitelisted)
    let plan = winmagic_filter_apply();
    let (pred, a_orig, left, right) = extract_filter_apply(&plan);
    let a = a_orig.clone();
    let bad_left = LogicalPlanNode::new(
        LogicalPlanKind::Limit(PlanLimitNode {
            requires_order: false,
            limit: Some(10),
            offset: None,
            with_ties: false,
        }),
        vec![left.clone()],
        None,
    );
    assert!(
        check_preconditions(pred, &a, &bad_left, right).is_none(),
        "Limit in outer subtree must reject"
    );
}

#[test]
fn precond_rejects_predicate_mismatch() {
    // Add a residual Filter inside the subquery aggregate's input that
    // has no twin in the outer WHERE predicate.
    let plan = winmagic_filter_apply();
    let (pred, a_orig, left, right) = extract_filter_apply(&plan);
    let a = a_orig.clone();
    // Add a Filter below the aggregate input: l_quantity > 0
    let residual_pred = crate::common::binary_operator::test_operator(
        BinOp::Gt,
        col_ref(INNER_L_QUANTITY, "l_quantity", DataType::Float64),
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Float(0.0)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let inner_with_filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: residual_pred,
        }),
        vec![make_inner_lineitem_scan()],
        None,
    );
    let orig_agg = right.as_aggregate().unwrap();
    let agg_with_residual = LogicalAggregateNode { ..orig_agg.clone() };
    let bad_right = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(agg_with_residual),
        vec![inner_with_filter],
        right.required_output_columns.clone(),
    );
    assert!(
        check_preconditions(pred, &a, left, &bad_right).is_none(),
        "residual Filter conjunct without outer twin must reject"
    );
}

/// `quantity > 0` over either lineitem instance.
fn positive_quantity(quantity: ColumnId, input: LogicalPlanNode) -> LogicalPlanNode {
    let predicate = crate::common::binary_operator::test_operator(
        BinOp::Gt,
        col_ref(quantity, "l_quantity", DataType::Float64),
        float_lit(0.0),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate }),
        vec![input],
        None,
    )
}

/// The inner lineitem columns, with the quantity under the given id.
fn project_inner(expr: TypedExpr, quantity: ColumnId, input: LogicalPlanNode) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
                    output_name: "l_partkey".to_string(),
                    output_column_id: INNER_L_PARTKEY,
                },
                ProjectItem {
                    expr,
                    output_name: "l_quantity".to_string(),
                    output_column_id: quantity,
                },
            ],
            output_qualifier: None,
        }),
        vec![input],
        None,
    )
}

fn inner_quantity() -> TypedExpr {
    col_ref(INNER_L_QUANTITY, "l_quantity", DataType::Float64)
}

#[test]
fn precond_compares_filters_at_any_depth_of_both_sides() {
    let plan = winmagic_filter_apply();
    let (pred, a, left, right) = extract_filter_apply(&plan);
    // SELECT avg(l_quantity) FROM (SELECT ... FROM lineitem WHERE l_quantity > 0)
    let mut filtered_right = right.clone();
    filtered_right.children = vec![project_inner(
        inner_quantity(),
        INNER_L_QUANTITY,
        positive_quantity(INNER_L_QUANTITY, make_inner_lineitem_scan()),
    )];
    // FROM (SELECT ... FROM lineitem WHERE l_quantity > 0), part
    let mut filtered_left = left.clone();
    filtered_left.children[0] = positive_quantity(L_QUANTITY, make_outer_lineitem_scan());

    for (left, right, accepted) in [
        (left, &filtered_right, false),
        (&filtered_left, right, false),
        (&filtered_left, &filtered_right, true),
    ] {
        assert_eq!(
            check_preconditions(pred, a, left, right).is_some(),
            accepted
        );
    }
}

#[test]
fn precond_rejects_another_version_of_the_table() {
    let plan = winmagic_filter_apply();
    let (pred, a, left, right) = extract_filter_apply(&plan);
    // SELECT avg(l_quantity) FROM lineitem FOR VERSION AS OF ...
    let mut versioned = right.clone();
    let LogicalPlanKind::Scan(scan) = &mut versioned.children[0].kind else {
        panic!("expected Scan")
    };
    let crate::planner::table::ScanSource::Sql(source) = &mut scan.table.source;
    source.binding = crate::binding::SqlTableBindingId::new_for_test(2);
    assert!(check_preconditions(pred, a, left, &versioned).is_none());
}

#[test]
fn precond_rejects_an_aggregate_below_the_subquery_aggregate() {
    let plan = winmagic_filter_apply();
    let (pred, a, left, right) = extract_filter_apply(&plan);
    // SELECT avg(l_quantity) FROM (SELECT DISTINCT l_partkey, l_quantity FROM lineitem)
    let orig_agg = right.as_aggregate().unwrap();
    let mut output_columns = orig_agg.output_columns.clone();
    output_columns[1].column_id = INNER_L_QUANTITY;
    let distinct = LogicalAggregateNode {
        group_by: vec![
            col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
            inner_quantity(),
        ],
        aggregates: vec![],
        output_columns,
        already_pushed: false,
        empty_groups: vec![],
        determined_keys: vec![],
    };
    let mut bad_right = right.clone();
    bad_right.children = vec![LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(distinct),
        vec![make_inner_lineitem_scan()],
        None,
    )];
    assert!(check_preconditions(pred, a, left, &bad_right).is_none());
}

#[test]
fn transform_unchanged_when_the_argument_is_computed_in_the_subquery() {
    const DOUBLED: ColumnId = ColumnId(60);
    let plan = winmagic_filter_apply();
    let (pred, a, left, right) = extract_filter_apply(&plan);
    // SELECT avg(y) FROM (SELECT l_partkey, 2 * l_quantity AS y FROM lineitem)
    let mut agg = right.as_aggregate().unwrap().clone();
    agg.aggregates[0].source = crate::binding::AggregateArgumentSource::uncertified(
        vec![col_ref(DOUBLED, "y", DataType::Float64)],
        vec![],
        crate::functions::test_resolved_aggregate("avg", &[DataType::Float64], false),
    );
    let doubled = project_inner(
        mul_expr(float_lit(2.0), inner_quantity()),
        DOUBLED,
        make_inner_lineitem_scan(),
    );
    let right = LogicalPlanNode::new(LogicalPlanKind::Aggregate(agg), vec![doubled], None);
    let plan = make_filter_apply(pred.clone(), a.clone(), left.clone(), right);
    let mut ctx = ctx_with_factory();
    let expr = to_opt_expr(&plan, &mut ctx);
    let result = ApplyToWindow.apply(expr, &mut ctx).unwrap();
    assert!(matches!(result, RewriteResult::Unchanged));
}

#[test]
fn precond_rejects_no_subquery_conjunct() {
    // WHERE predicate doesn't reference APPLY_OUT at all
    let plan = winmagic_filter_apply();
    let (_, a, left, right) = extract_filter_apply(&plan);
    // Build a predicate that has no APPLY_OUT reference
    let pred_without_apply = eq_expr(
        col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
        col_ref(L_PARTKEY, "l_partkey", DataType::Int64),
    );
    assert!(
        check_preconditions(&pred_without_apply, a, left, right).is_none(),
        "WHERE predicate without APPLY_OUT reference must reject"
    );
}

/// Step 3(b): exercises the 4d per-conjunct mismatch branch directly.
/// A subquery with a residual Filter that has the SAME number of conjuncts
/// as the outer-side remainders but a DIFFERENT conjunct (non-phys-eq) must
/// reject.
#[test]
fn precond_rejects_4d_differing_residual_same_count() {
    // Build a plan where:
    // - outer WHERE has one "extra" conjunct beyond corr-twin and subquery-comparison:
    //   l_orderkey > 100  (references outer lineitem, not only part)
    // - subquery has a residual Filter with one conjunct, but different:
    //   inner l_quantity < 999.0  (does NOT phys-match l_orderkey > 100)
    let corr_conj = eq_expr(
        col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
        col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
    );
    // Residual inside subquery: l_quantity < 999
    let inner_residual = crate::common::binary_operator::test_operator(
        BinOp::Lt,
        col_ref(INNER_L_QUANTITY, "l_quantity", DataType::Float64),
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Float(999.0)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, false),
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let inner_with_filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: inner_residual,
        }),
        vec![make_inner_lineitem_scan()],
        None,
    );
    let agg_with_residual = LogicalAggregateNode {
        group_by: vec![col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64)],
        aggregates: vec![AggregateCall {
            name: "avg".to_string(),
            distinct: false,
            result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),
            output_column_id: AVG_RESULT,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![col_ref(INNER_L_QUANTITY, "l_quantity", DataType::Float64)],
                vec![],
                crate::functions::test_resolved_aggregate("avg", &[DataType::Float64], false),
            ),
        }],
        output_columns: vec![
            OutputColumn {
                column_id: INNER_L_PARTKEY,
                name: "l_partkey".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

                is_internal: false,
            },
            OutputColumn {
                column_id: AVG_RESULT,
                name: "avg(l_quantity)".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: false,
            },
        ],
        already_pushed: false,
        empty_groups: vec![],
        determined_keys: vec![],
    };
    let right = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(agg_with_residual),
        vec![inner_with_filter],
        None,
    );
    let apply = LogicalApplyNode {
        kind: ApplyKind::Scalar,
        subquery_expr: col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
        output_column: OutputColumn {
            column_id: APPLY_OUT,
            name: "avg_subq".to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

            is_internal: true,
        },
        inner_output_column_id: AVG_RESULT,
        correlation_column_ids: vec![P_PARTKEY],
        correlation_conjuncts: vec![corr_conj],
        residual_predicate: None,
        need_check_max_rows: false,
        use_semi_anti: false,
        uncorrelated_outer_predicate_columns: HashSet::new(),
    };
    let left = make_outer_join();
    // Outer WHERE: (p_partkey == l_partkey) AND (l_orderkey > 100) AND (l_quantity < APPLY_OUT)
    // l_orderkey > 100 references outer lineitem (not only "part"), so 4c does NOT drop it.
    // After 4a (removes corr-twin) and 4b (removes subquery-comparison), outer_conjuncts = [l_orderkey > 100].
    // sub_residual = [inner l_quantity < 999].  Same count (1), but non-phys-eq → None.
    let outer_extra = crate::common::binary_operator::test_operator(
        BinOp::Gt,
        col_ref(L_ORDERKEY, "l_orderkey", DataType::Int64),
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(100)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let pred = and_expr(
        and_expr(
            eq_expr(
                col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
                col_ref(L_PARTKEY, "l_partkey", DataType::Int64),
            ),
            outer_extra,
        ),
        lt_expr(
            col_ref(L_QUANTITY, "l_quantity", DataType::Float64),
            col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
        ),
    );
    assert!(
        check_preconditions(&pred, &apply, &left, &right).is_none(),
        "differing residual conjunct (same count, non-phys-eq) must reject (4d branch)"
    );
}

/// Regression test for the Between-wrapped subquery comparison bug.
///
/// Builds a q17-shaped fixture where the subquery comparison conjunct is:
///   `l_quantity BETWEEN (APPLY_OUT - 1.0) AND (APPLY_OUT + 1.0)`
///
/// Before the fix, `replace_column_ref` did not recurse into `Between` children,
/// so APPLY_OUT survived as a dangling reference. After the fix the transform must
/// SUCCEED: result has a Window, no Apply, and the after-window predicate no longer
/// references APPLY_OUT (it references win_id instead).
#[test]
fn transform_rewrites_subquery_comparison_inside_between() {
    // The subquery conjunct: l_quantity BETWEEN (APPLY_OUT - 1.0) AND (APPLY_OUT + 1.0)
    // low  = APPLY_OUT - 1.0
    let low_expr = crate::common::binary_operator::test_operator(
        BinOp::Sub,
        col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
        float_lit(1.0),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    // high = APPLY_OUT + 1.0
    let high_expr = crate::common::binary_operator::test_operator(
        BinOp::Add,
        col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
        float_lit(1.0),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let between_conjunct = crate::common::binary_operator::test_inclusive_range(
        col_ref(L_QUANTITY, "l_quantity", DataType::Float64),
        low_expr,
        high_expr,
    );

    // Build the corr conjunct and Apply/Filter plan mirroring winmagic_filter_apply().
    let corr_conj = eq_expr(
        col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
        col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
    );
    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "avg_subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: true,
            },
            inner_output_column_id: AVG_RESULT,
            correlation_column_ids: vec![P_PARTKEY],
            correlation_conjuncts: vec![corr_conj],
            residual_predicate: None,
            need_check_max_rows: false,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_outer_join(), make_inner_avg_agg()],
        None,
    );

    // WHERE: (p_partkey == l_partkey) AND (p_brand == 'x') AND BETWEEN(...)
    let pred = and_expr(
        and_expr(
            eq_expr(
                col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
                col_ref(L_PARTKEY, "l_partkey", DataType::Int64),
            ),
            eq_expr(col_ref(P_BRAND, "p_brand", DataType::Utf8), str_lit("x")),
        ),
        between_conjunct.clone(),
    );
    let plan = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate: pred }),
        vec![apply],
        None,
    );

    let rule = ApplyToWindow;
    let mut ctx = ctx_with_factory();
    let expr = to_opt_expr(&plan, &mut ctx);
    let result = rule.apply(expr, &mut ctx).expect("apply must not error");
    let RewriteResult::Changed(result_expr) = result else {
        panic!("expected Changed — Between-wrapped APPLY_OUT should now be handled");
    };
    let result = mat_plan(&result_expr, &ctx);

    // Structural assertions.
    assert!(
        super::super::find_residual_apply(&result_expr).is_none(),
        "Apply must be gone after transform"
    );
    let LogicalPlanKind::Filter(after_filter) = &result.kind else {
        panic!("expected after-window Filter at root");
    };
    assert!(
        matches!(&result.unary_input().kind, LogicalPlanKind::Window(_)),
        "expected Window under after-filter"
    );

    // Key correctness check: APPLY_OUT is gone from the after-window predicate.
    let refs = collect_column_id_refs(&after_filter.predicate);
    assert!(
        !refs.contains(&APPLY_OUT),
        "after-window predicate must NOT reference APPLY_OUT after Between rewrite"
    );
    // win_id is present instead.
    let LogicalPlanKind::Window(win) = &result.unary_input().kind else {
        unreachable!()
    };
    let win_id = win.window_exprs[0].output_column_id;
    assert!(
        refs.contains(&win_id),
        "after-window predicate must reference the minted WIN_ID"
    );
}

// ---- full-pipeline integration tests ----------------------------------------

/// Build the PRE-pushdown shape: Apply{need_check_max_rows=true,
/// correlation_column_ids=[P_PARTKEY], correlation_conjuncts=[]} where the inner
/// is Agg{group_by:[]}(Filter(inner.l_partkey==outer.p_partkey)(inner_scan)).
/// This is the shape the planner emits before PushDownApplyAggFilter fires.
fn winmagic_pre_pushdown_filter_apply() -> LogicalPlanNode {
    // Correlation predicate inside the inner filter: inner.l_partkey == outer.p_partkey
    let inner_corr_pred = eq_expr(
        col_ref(INNER_L_PARTKEY, "l_partkey", DataType::Int64),
        col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
    );
    // Inner: Agg{group_by:[]}(Filter(corr_pred)(inner_scan))
    let inner_filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: inner_corr_pred,
        }),
        vec![make_inner_lineitem_scan()],
        None,
    );
    let inner_agg = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![],
            aggregates: vec![AggregateCall {
                name: "avg".to_string(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Float64,
                    true,
                ),
                output_column_id: AVG_RESULT,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col_ref(INNER_L_QUANTITY, "l_quantity", DataType::Float64)],
                    vec![],
                    crate::functions::test_resolved_aggregate("avg", &[DataType::Float64], false),
                ),
            }],
            output_columns: vec![OutputColumn {
                column_id: AVG_RESULT,
                name: "avg(l_quantity)".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: false,
            }],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![inner_filter],
        None,
    );

    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "avg_subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true),

                is_internal: true,
            },
            // inner_output_column_id == AVG_RESULT (no leading Project)
            inner_output_column_id: AVG_RESULT,
            correlation_column_ids: vec![P_PARTKEY],
            // correlation_conjuncts is EMPTY — PushDownApplyAggFilter has not run yet
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            // pre-pushdown flag
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_outer_join(), inner_agg],
        None,
    );

    // WHERE: (p_partkey == l_partkey) AND (p_brand == 'x') AND (l_quantity < APPLY_OUT)
    let pred = and_expr(
        and_expr(
            eq_expr(
                col_ref(P_PARTKEY, "p_partkey", DataType::Int64),
                col_ref(L_PARTKEY, "l_partkey", DataType::Int64),
            ),
            eq_expr(col_ref(P_BRAND, "p_brand", DataType::Utf8), str_lit("x")),
        ),
        lt_expr(
            col_ref(L_QUANTITY, "l_quantity", DataType::Float64),
            col_ref_nullable(APPLY_OUT, "avg_subq", DataType::Float64),
        ),
    );

    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate: pred }),
        vec![apply],
        None,
    )
}

/// Recursively find any Window node in the plan tree.
///
/// Test-only walker. Covers only the plan shapes the SubqueryRewrite stage can
/// emit (Filter/Sort/Project/Aggregate/Join/Limit inputs). The Apply case is
/// intentionally omitted: every caller asserts `find_residual_apply(..).is_none()`
/// first, so no Apply is present when this runs. Extend if a future rule emits a
/// Window under a variant not traversed here.
fn find_window(plan: &LogicalPlanNode) -> bool {
    match &plan.kind {
        LogicalPlanKind::Window(_) => true,
        LogicalPlanKind::Filter(_)
        | LogicalPlanKind::Sort(_)
        | LogicalPlanKind::Project(_)
        | LogicalPlanKind::Aggregate(_)
        | LogicalPlanKind::Limit(_) => find_window(plan.unary_input()),
        LogicalPlanKind::Join(_) => find_window(plan.left()) || find_window(plan.right()),
        _ => false,
    }
}

/// Recursively find any LeftOuter Join node in the plan tree.
///
/// Test-only walker. Covers only the plan shapes the SubqueryRewrite stage can
/// emit (Join/Filter/Sort/Project/Aggregate/Limit/Window inputs). The Apply case
/// is intentionally omitted: every caller asserts `find_residual_apply(..).is_none()`
/// first, so no Apply is present when this runs. Extend if a future rule emits a
/// LeftOuter join under a variant not traversed here.
fn find_left_outer_join(plan: &LogicalPlanNode) -> bool {
    match &plan.kind {
        LogicalPlanKind::Join(n) if n.join_type == JoinKind::LeftOuter => true,
        LogicalPlanKind::Join(_) => {
            find_left_outer_join(plan.left()) || find_left_outer_join(plan.right())
        }
        LogicalPlanKind::Filter(_)
        | LogicalPlanKind::Sort(_)
        | LogicalPlanKind::Project(_)
        | LogicalPlanKind::Aggregate(_)
        | LogicalPlanKind::Limit(_)
        | LogicalPlanKind::Window(_) => find_left_outer_join(plan.unary_input()),
        _ => false,
    }
}

/// Full-pipeline integration test (SubqueryRewrite stage only — the full query
/// pipeline's later stages such as ColumnPruning require `required_output_columns`
/// wiring that synthetic fixtures lack).
///
/// Variant 1: ApplyToWindow enabled.
///   A PRE-pushdown correlated scalar-aggregate Apply (need_check_max_rows=true,
///   correlation_conjuncts=[]) fed through the SubqueryRewrite stage must emerge
///   as a Window node with no Apply remaining in the tree.
#[test]
fn full_pipeline_pre_pushdown_becomes_window() {
    use crate::optimizer::rewrite::phase::RewritePhase;
    use crate::optimizer::rewrite::pipeline::{RewritePipeline, RewriteStage};
    use crate::optimizer::rewrite::rules::subquery::subquery_rewrite_rules;

    let plan = winmagic_pre_pushdown_filter_apply();

    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_function_catalog(sql_catalog![Value, Aggregate].snapshot());
    ctx.set_column_ref_factory(column_ref_factory_for_fixtures());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    let expr = to_opt_expr(&plan, &mut ctx);

    // Run only the SubqueryRewrite stage so the fixture doesn't need full column wiring.
    let pipeline = RewritePipeline::from_stages(vec![RewriteStage::new(
        "SubqueryRewrite",
        RewritePhase::StructuralRewrite,
        subquery_rewrite_rules(),
    )]);
    let result_expr = pipeline
        .rewrite(expr, &mut ctx)
        .expect("SubqueryRewrite stage must succeed for decorrelatable Apply");
    let result = mat_plan(&result_expr, &ctx);

    // No Apply must survive.
    assert!(
        super::super::find_residual_apply(&result_expr).is_none(),
        "no Apply must survive after SubqueryRewrite stage"
    );

    // A Window node must be present (ApplyToWindow fired).
    assert!(
        find_window(&result),
        "expected a Window node in the result — ApplyToWindow must have fired"
    );
}

/// Full-pipeline integration test (SubqueryRewrite stage only).
///
/// Variant 2: ApplyToWindow disabled via `disable_optimizer_rules='ApplyToWindow'`.
///   The same PRE-pushdown fixture must fall back to the M1 LEFT OUTER JOIN form
///   produced by ScalarApplyToJoin, with no Window node in the tree.
#[test]
fn full_pipeline_pre_pushdown_disabled_falls_back_to_join() {
    use crate::optimizer::rewrite::phase::RewritePhase;
    use crate::optimizer::rewrite::pipeline::{RewritePipeline, RewriteStage};
    use crate::optimizer::rewrite::rules::subquery::subquery_rewrite_rules;

    let plan = winmagic_pre_pushdown_filter_apply();

    // Disable ApplyToWindow → should fall back to ScalarApplyToJoin (LEFT OUTER JOIN form).
    let mut ctx = RewriteContext::for_query(vec!["ApplyToWindow".to_string()]);
    ctx.set_function_catalog(sql_catalog![Value, Aggregate].snapshot());
    ctx.set_column_ref_factory(column_ref_factory_for_fixtures());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    let expr = to_opt_expr(&plan, &mut ctx);

    let pipeline = RewritePipeline::from_stages(vec![RewriteStage::new(
        "SubqueryRewrite",
        RewritePhase::StructuralRewrite,
        subquery_rewrite_rules(),
    )]);
    let result_expr = pipeline
        .rewrite(expr, &mut ctx)
        .expect("SubqueryRewrite stage must succeed when ApplyToWindow is disabled");
    let result = mat_plan(&result_expr, &ctx);

    // No Apply must survive.
    assert!(
        super::super::find_residual_apply(&result_expr).is_none(),
        "no Apply must survive after SubqueryRewrite stage (disabled-ApplyToWindow path)"
    );

    // No Window — ApplyToWindow was disabled.
    assert!(
        !find_window(&result),
        "no Window must be present when ApplyToWindow is disabled"
    );

    // ScalarApplyToJoin must have produced a LEFT OUTER JOIN form.
    assert!(
        find_left_outer_join(&result),
        "expected a LEFT OUTER JOIN when ApplyToWindow is disabled (M1 join form)"
    );
}

// Helper trait to make test code more readable — extracts LogicalAggregateNode from plan.
trait AsAggregate {
    fn as_aggregate(&self) -> Option<&LogicalAggregateNode>;
}

impl AsAggregate for LogicalPlanNode {
    fn as_aggregate(&self) -> Option<&LogicalAggregateNode> {
        match &self.kind {
            LogicalPlanKind::Aggregate(a) => Some(a),
            _ => None,
        }
    }
}
