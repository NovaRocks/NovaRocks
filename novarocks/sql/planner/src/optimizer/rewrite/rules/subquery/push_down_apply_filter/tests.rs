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

//! Check which predicates remain below Apply after decorrelation.

use crate::planner::payload::*;
use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, ProjectItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::common::ApplyKind;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rules::subquery::bridge::opt_expr_to_plan;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{
    LogicalAggregateNode, LogicalApplyNode, LogicalPlanKind, LogicalPlanNode,
};
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use crate::planner::payload::{AggregateCall, PlanFilterNode, PlanScanNode, PlanValuesNode};
use crate::planner::table::TableDef;

// ---- Column ID constants -------------------------------------------------
const T2_K: ColumnId = ColumnId(1); // t2.k  (inner correlation column)
const T2_V2: ColumnId = ColumnId(2); // t2.v2 (inner value column)
const OUTER_K: ColumnId = ColumnId(100); // t1.k as seen inside the subquery
const APPLY_OUT: ColumnId = ColumnId(20); // the Apply's output column

fn ctx_with_arena() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    ctx
}

fn to_opt_expr(
    plan: LogicalPlanNode,
    ctx: &mut RewriteContext,
) -> crate::optimizer::opt_expr::OptExpr {
    let arena = ctx.scalar_arena();
    to_optimizer_expr(&plan, &mut arena.borrow_mut())
}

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

fn gt_expr(left: TypedExpr, right: TypedExpr) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Gt,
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

fn make_t2_scan() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: "t2".to_string(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: vec![
                OutputColumn {
                    column_id: T2_K,
                    name: "k".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: T2_V2,
                    name: "v2".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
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

/// Build the inner plan with a leading Project:
///   Project(v2) -> Filter(t2.k == OUTER AND v2 > 5)(Scan t2)
fn inner_project_over_corr_filter_with_residual() -> LogicalPlanNode {
    let corr_pred = eq_expr(
        col_ref(T2_K, "k", DataType::Int64),
        col_ref(OUTER_K, "k", DataType::Int64),
    );
    let residual_pred = gt_expr(
        col_ref(T2_V2, "v2", DataType::Int64),
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(5)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
    );
    let combined_pred = and_expr(corr_pred, residual_pred);

    let filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: combined_pred,
        }),
        vec![make_t2_scan()],
        None,
    );

    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: col_ref(T2_V2, "v2", DataType::Int64),
                output_name: "v2".to_string(),
                output_column_id: T2_V2,
            }],
            output_qualifier: None,
        }),
        vec![filter],
        None,
    )
}

fn correlated_nonagg_apply() -> LogicalPlanNode {
    let outer_values = LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![],
            columns: vec![OutputColumn {
                column_id: OUTER_K,
                name: "k".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

                is_internal: false,
            }],
        }),
        vec![],
        None,
    );

    LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "subq", DataType::Int64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: true,
            },
            inner_output_column_id: T2_V2,
            correlation_column_ids: vec![OUTER_K],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![outer_values, inner_project_over_corr_filter_with_residual()],
        None,
    )
}

/// Core correctness test: the rule hoists the correlated EQ and keeps the residual.
/// Input:  Apply{ right: Project(v2)(Filter(t2.k==OUTER AND v2>5)(Scan t2)),
///                correlation_column_ids={OUTER}, correlation_conjuncts=[],
///                need_check_max_rows=true }
/// Output: Apply{ right: Project(v2)(Filter(v2>5)(Scan t2)),
///                correlation_conjuncts=[OUTER==t2.k],
///                need_check_max_rows=true (UNCHANGED) }
#[test]
fn push_down_apply_filter_hoists_correlated_eq_keeps_residual() {
    use crate::optimizer::rewrite::rules::utils::collect_column_id_refs;

    let rule = PushDownApplyFilter;
    let plan = correlated_nonagg_apply();
    let mut ctx = ctx_with_arena();

    let expr = to_opt_expr(plan, &mut ctx);

    assert!(
        rule.matches(&expr, &ctx),
        "rule must match a correlated non-agg Apply with a Filter"
    );

    let result = rule
        .apply(expr, &mut ctx)
        .expect("rule apply must not error");
    let new_expr = match result {
        RewriteResult::Changed(e) => e,
        other => panic!("expected Changed, got: {other:?}"),
    };

    let arena = ctx.scalar_arena();
    let new_plan = opt_expr_to_plan(&new_expr, &arena.borrow());

    let LogicalPlanKind::Apply(new_apply) = &new_plan.kind else {
        panic!("expected Apply, got: {new_plan:?}");
    };

    // need_check_max_rows must stay TRUE (non-agg path, row-check required).
    assert!(
        new_apply.need_check_max_rows,
        "need_check_max_rows must remain true for non-agg correlated Apply"
    );

    // correlation_conjuncts must contain the OUTER == t2.k EQ.
    assert_eq!(
        new_apply.correlation_conjuncts.len(),
        1,
        "must have exactly 1 correlation conjunct"
    );
    let conj = &new_apply.correlation_conjuncts[0];
    let Some((BinOp::Eq, [left, right])) = crate::common::binary_operator::typed_comparison(conj)
    else {
        panic!("correlation conjunct must be a BinaryOp(Eq), got: {conj:?}");
    };
    let all_ids: HashSet<ColumnId> = collect_column_id_refs(left)
        .union(&collect_column_id_refs(right))
        .copied()
        .collect();
    assert!(all_ids.contains(&OUTER_K), "must reference OUTER_K");
    assert!(all_ids.contains(&T2_K), "must reference T2_K");

    // The inner is Project(v2)(Filter(v2>5)(Scan t2)).
    let right_plan = new_plan.right();
    let LogicalPlanKind::Project(proj) = &right_plan.kind else {
        panic!("right child must be Project, got: {:?}", right_plan);
    };
    // Project passes v2 through.
    assert_eq!(proj.items.len(), 1);
    assert_eq!(proj.items[0].output_column_id, T2_V2);

    // Project's input: Filter with residual only (v2 > 5).
    let residual_plan = right_plan.unary_input();
    let LogicalPlanKind::Filter(residual_filter) = &residual_plan.kind else {
        panic!(
            "project input must be Filter (residual), got: {:?}",
            residual_plan
        );
    };
    // The residual filter predicate must NOT reference OUTER_K.
    let residual_ids = collect_column_id_refs(&residual_filter.predicate);
    assert!(
        !residual_ids.contains(&OUTER_K),
        "residual filter must not reference OUTER_K; got ids: {residual_ids:?}"
    );

    // Residual filter's input must be the Scan.
    assert!(
        matches!(&residual_plan.unary_input().kind, LogicalPlanKind::Scan(_)),
        "residual filter input must be Scan"
    );
}

/// Test: when the inner Filter has ONLY the correlated conjunct (no residual),
/// the Filter is removed entirely and the Project sits directly over the Scan.
#[test]
fn push_down_apply_filter_removes_filter_when_no_residual() {
    // Filter: only t2.k == OUTER (no residual)
    let corr_pred = eq_expr(
        col_ref(T2_K, "k", DataType::Int64),
        col_ref(OUTER_K, "k", DataType::Int64),
    );

    let filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: corr_pred,
        }),
        vec![make_t2_scan()],
        None,
    );

    let inner = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: col_ref(T2_V2, "v2", DataType::Int64),
                output_name: "v2".to_string(),
                output_column_id: T2_V2,
            }],
            output_qualifier: None,
        }),
        vec![filter],
        None,
    );

    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "subq", DataType::Int64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: true,
            },
            inner_output_column_id: T2_V2,
            correlation_column_ids: vec![OUTER_K],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![
            LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![OutputColumn {
                        column_id: OUTER_K,
                        name: "k".to_string(),
                        value_type: novarocks_scalar_types::FunctionValueType::new(
                            DataType::Int64,
                            false,
                        ),

                        is_internal: false,
                    }],
                }),
                vec![],
                None,
            ),
            inner,
        ],
        None,
    );

    let rule = PushDownApplyFilter;
    let mut ctx = ctx_with_arena();

    let expr = to_opt_expr(apply, &mut ctx);
    let result = rule
        .apply(expr, &mut ctx)
        .expect("rule apply must not error");
    let new_expr = match result {
        RewriteResult::Changed(e) => e,
        other => panic!("expected Changed, got: {other:?}"),
    };

    let arena = ctx.scalar_arena();
    let new_plan = opt_expr_to_plan(&new_expr, &arena.borrow());

    let LogicalPlanKind::Apply(new_apply) = &new_plan.kind else {
        panic!("expected Apply");
    };

    // need_check_max_rows must stay true.
    assert!(new_apply.need_check_max_rows);
    // One correlation conjunct hoisted.
    assert_eq!(new_apply.correlation_conjuncts.len(), 1);

    // Inner: Project sits directly over the Scan (Filter removed).
    let right_plan = new_plan.right();
    let LogicalPlanKind::Project(_) = &right_plan.kind else {
        panic!("right child must be Project");
    };
    assert!(
        matches!(&right_plan.unary_input().kind, LogicalPlanKind::Scan(_)),
        "project input must be Scan when all filter conjuncts were correlated; got: {:?}",
        right_plan.unary_input()
    );
}

/// No-match test: an Apply whose inner is Aggregate(Filter(...)) must NOT match
/// PushDownApplyFilter — that belongs to PushDownApplyAggFilter (mutual exclusion).
#[test]
fn push_down_apply_filter_no_match_aggregate_shape() {
    // Inner: Aggregate{group_by:[]}(Filter(t2.k==OUTER)(Scan t2))
    // This is the AGGREGATE shape — PushDownApplyAggFilter owns it.
    const MAX_RESULT: ColumnId = ColumnId(10);

    let corr_pred = eq_expr(
        col_ref(T2_K, "k", DataType::Int64),
        col_ref(OUTER_K, "k", DataType::Int64),
    );
    let filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: corr_pred,
        }),
        vec![make_t2_scan()],
        None,
    );
    let inner = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![],
            aggregates: vec![AggregateCall {
                name: "max".to_string(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
                output_column_id: MAX_RESULT,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col_ref(T2_V2, "v2", DataType::Int64)],
                    vec![],
                    crate::functions::test_resolved_aggregate("max", &[DataType::Int64], false),
                ),
            }],
            output_columns: vec![OutputColumn {
                column_id: MAX_RESULT,
                name: "max(v2)".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            }],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![filter],
        None,
    );

    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "subq", DataType::Int64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: true,
            },
            inner_output_column_id: MAX_RESULT,
            correlation_column_ids: vec![OUTER_K],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![
            LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![],
                }),
                vec![],
                None,
            ),
            inner,
        ],
        None,
    );

    let rule = PushDownApplyFilter;
    let mut ctx = ctx_with_arena();

    let expr = to_opt_expr(apply, &mut ctx);

    // MUST NOT match: the aggregate shape belongs to PushDownApplyAggFilter.
    assert!(
        !rule.matches(&expr, &ctx),
        "PushDownApplyFilter must NOT match the aggregate-inner shape (mutual exclusion with PushDownApplyAggFilter)"
    );
}

/// No-match test: an uncorrelated Apply must not match.
#[test]
fn push_down_apply_filter_no_match_uncorrelated() {
    let rule = PushDownApplyFilter;
    let mut ctx = ctx_with_arena();

    let plan = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref(APPLY_OUT, "subq", DataType::Int64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: true,
            },
            inner_output_column_id: APPLY_OUT,
            correlation_column_ids: vec![],
            // uncorrelated
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![
            LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![],
                }),
                vec![],
                None,
            ),
            LogicalPlanNode::new(
                LogicalPlanKind::Values(PlanValuesNode {
                    rows: vec![],
                    columns: vec![],
                }),
                vec![],
                None,
            ),
        ],
        None,
    );

    let expr = to_opt_expr(plan, &mut ctx);

    assert!(
        !rule.matches(&expr, &ctx),
        "must not match uncorrelated Apply"
    );
}
