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

//! Check correlation bindings after pushing a filter through an aggregate.

use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{BinOp, ExprKind, OutputColumn, TypedExpr};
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

// ---- Column ID constants ------------------------------------------------
const T2_K: ColumnId = ColumnId(1); // t2.k  (inner correlation column)
const T2_V2: ColumnId = ColumnId(2); // t2.v2 (inner value column)
const OUTER_K: ColumnId = ColumnId(100); // t1.k as seen inside the subquery
const MAX_RESULT: ColumnId = ColumnId(10); // output_column_id for max(v2)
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

/// Build the inner plan: Aggregate{group_by:[], max(v2)}(Filter(t2.k==OUTER)(Scan t2))
fn inner_correlated_agg() -> LogicalPlanNode {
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

    LogicalPlanNode::new(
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
    )
}

fn correlated_scalar_agg_apply() -> LogicalPlanNode {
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
            inner_output_column_id: MAX_RESULT,
            correlation_column_ids: vec![OUTER_K],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![outer_values, inner_correlated_agg()],
        None,
    )
}

/// Core correctness test: the rule decorrelates a scalar agg Apply.
/// Input:  Apply{ right: Agg{group_by:[]}(Filter(t2.k==OUTER)(Scan t2)), need_check=true }
/// Output: Apply{ right: Agg{group_by:[t2.k]}(Scan t2), need_check=false,
///                correlation_conjuncts=[OUTER==t2.k] }
#[test]
fn push_down_apply_agg_filter_decorrelates_scalar_agg() {
    let rule = PushDownApplyAggFilter;
    let plan = correlated_scalar_agg_apply();
    let mut ctx = ctx_with_arena();

    let expr = to_opt_expr(plan, &mut ctx);

    assert!(
        rule.matches(&expr, &ctx),
        "rule must match a correlated scalar agg Apply"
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

    // need_check_max_rows must be false.
    assert!(
        !new_apply.need_check_max_rows,
        "need_check_max_rows must be false after pushdown"
    );

    // correlation_conjuncts must be the OUTER == t2.k EQ.
    assert_eq!(new_apply.correlation_conjuncts.len(), 1);
    let conj = &new_apply.correlation_conjuncts[0];
    let Some((BinOp::Eq, [left, right])) = crate::common::binary_operator::typed_comparison(conj)
    else {
        panic!("correlation conjunct must be a BinaryOp(Eq), got: {conj:?}");
    };
    use crate::optimizer::rewrite::rules::utils::collect_column_id_refs;
    let all_ids: HashSet<ColumnId> = collect_column_id_refs(left)
        .union(&collect_column_id_refs(right))
        .copied()
        .collect();
    assert!(all_ids.contains(&OUTER_K), "must reference OUTER_K");
    assert!(all_ids.contains(&T2_K), "must reference T2_K");

    // right child: Aggregate{group_by:[t2.k]}(Scan t2)
    let right_plan = new_plan.right();
    let LogicalPlanKind::Aggregate(new_agg) = &right_plan.kind else {
        panic!("right child must be Aggregate, got: {:?}", right_plan);
    };

    // group_by must be [t2.k].
    assert_eq!(
        new_agg.group_by.len(),
        1,
        "group_by must have exactly one key"
    );
    let ExprKind::ColumnRef { column_id, .. } = &new_agg.group_by[0].kind else {
        panic!("group_by expression must be a ColumnRef");
    };
    assert_eq!(*column_id, T2_K, "group_by key must be T2_K");

    // max(v2) aggregate is preserved.
    assert_eq!(new_agg.aggregates.len(), 1);
    assert_eq!(new_agg.aggregates[0].name, "max");
    assert_eq!(new_agg.aggregates[0].output_column_id, MAX_RESULT);

    // output_columns: [T2_K (group key), MAX_RESULT (agg result)].
    assert_eq!(new_agg.output_columns.len(), 2);
    assert_eq!(new_agg.output_columns[0].column_id, T2_K);
    assert_eq!(new_agg.output_columns[1].column_id, MAX_RESULT);

    // Correlated Filter was removed; agg input is the Scan directly.
    let LogicalPlanKind::Scan(scan) = &right_plan.unary_input().kind else {
        panic!(
            "agg input must be a Scan (correlated Filter removed), got: {:?}",
            right_plan.unary_input()
        );
    };
    assert_eq!(scan.table.name, "t2");
}

/// Residual-filter test: when the inner Filter has both correlated AND residual
/// conjuncts, only the correlated ones are hoisted; residual stays as a Filter.
#[test]
fn push_down_apply_agg_filter_keeps_residual_filter() {
    use crate::analysis::LiteralValue;

    // Filter: (t2.k == OUTER) AND (t2.v2 > 5)
    let corr_pred = eq_expr(
        col_ref(T2_K, "k", DataType::Int64),
        col_ref(OUTER_K, "k", DataType::Int64),
    );
    let residual_pred = crate::common::binary_operator::test_operator(
        BinOp::Gt,
        col_ref(T2_V2, "v2", DataType::Int64),
        TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(5)),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        },
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    let combined_pred = TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(corr_pred),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(residual_pred),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };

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
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: combined_pred,
            }),
            vec![make_t2_scan()],
            None,
        )],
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

    let rule = PushDownApplyAggFilter;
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
    assert!(!new_apply.need_check_max_rows);
    assert_eq!(new_apply.correlation_conjuncts.len(), 1);

    let right_plan = new_plan.right();
    let LogicalPlanKind::Aggregate(_) = &right_plan.kind else {
        panic!("right must be Aggregate");
    };
    // Residual filter must remain below the agg.
    let residual_plan = right_plan.unary_input();
    let LogicalPlanKind::Filter(_) = &residual_plan.kind else {
        panic!("agg input must be a Filter (residual) when there are non-correlated preds");
    };
    // The residual filter's input must be the scan.
    assert!(matches!(
        &residual_plan.unary_input().kind,
        LogicalPlanKind::Scan(_)
    ));
}

#[test]
fn push_down_apply_agg_filter_no_match_uncorrelated() {
    let rule = PushDownApplyAggFilter;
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

#[test]
fn push_down_apply_agg_filter_no_match_already_decorrelated() {
    let rule = PushDownApplyAggFilter;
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
            inner_output_column_id: MAX_RESULT,
            correlation_column_ids: vec![OUTER_K],
            correlation_conjuncts: vec![eq_expr(
                col_ref(OUTER_K, "k", DataType::Int64),
                col_ref(T2_K, "k", DataType::Int64),
            )],
            residual_predicate: None,
            need_check_max_rows: false,
            // already decorrelated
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
            inner_correlated_agg(),
        ],
        None,
    );

    let expr = to_opt_expr(plan, &mut ctx);
    assert!(
        !rule.matches(&expr, &ctx),
        "must not match when need_check_max_rows is already false"
    );
}

/// Multi-correlated-conjunct test: when the inner Filter has TWO correlated EQ
/// conjuncts (`t2.a == OUTER1 AND t2.b == OUTER2`), the rule must:
///   - add both `t2.a` and `t2.b` to `group_by`
///   - include both group keys plus the original agg result in `output_columns`
///   - set `correlation_conjuncts.len() == 2`
#[test]
fn push_down_apply_agg_filter_promotes_multiple_correlation_keys() {
    use crate::optimizer::rewrite::rules::utils::collect_column_id_refs;

    // Additional column IDs for the two-key scenario.
    const T2_A: ColumnId = ColumnId(3); // t2.a  (first correlation key)
    const T2_B: ColumnId = ColumnId(4); // t2.b  (second correlation key)
    const OUTER1: ColumnId = ColumnId(101); // outer ref for t2.a
    const OUTER2: ColumnId = ColumnId(102); // outer ref for t2.b
    const SUM_RESULT: ColumnId = ColumnId(11); // output_column_id for sum(v2)

    // Build an inner plan:
    //   Aggregate{group_by:[]}(Filter(t2.a==OUTER1 AND t2.b==OUTER2)(Scan t2))
    let corr_pred_a = eq_expr(
        col_ref(T2_A, "a", DataType::Int64),
        col_ref(OUTER1, "a", DataType::Int64),
    );
    let corr_pred_b = eq_expr(
        col_ref(T2_B, "b", DataType::Int64),
        col_ref(OUTER2, "b", DataType::Int64),
    );
    let combined = TypedExpr {
        kind: ExprKind::BooleanConnective {
            left: novarocks_sql_parser::ast::AstBox::new(corr_pred_a),
            op: crate::common::BooleanOp::And,
            right: novarocks_sql_parser::ast::AstBox::new(corr_pred_b),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    };

    // Extend make_t2_scan() with the two extra columns.
    let scan = LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: crate::planner::table::TableDef {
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
                    column_id: T2_A,
                    name: "a".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: T2_B,
                    name: "b".to_string(),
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
    );

    let filter = LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: combined,
        }),
        vec![scan],
        None,
    );

    let inner = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![],
            aggregates: vec![AggregateCall {
                name: "sum".to_string(),
                distinct: false,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
                output_column_id: SUM_RESULT,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col_ref(T2_V2, "v2", DataType::Int64)],
                    vec![],
                    crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                ),
            }],
            output_columns: vec![OutputColumn {
                column_id: SUM_RESULT,
                name: "sum(v2)".to_string(),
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

    let outer_values = LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![],
            columns: vec![
                OutputColumn {
                    column_id: OUTER1,
                    name: "a".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: OUTER2,
                    name: "b".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
            ],
        }),
        vec![],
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
            inner_output_column_id: SUM_RESULT,
            correlation_column_ids: vec![OUTER1, OUTER2],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![outer_values, inner],
        None,
    );

    let rule = PushDownApplyAggFilter;
    let mut ctx = ctx_with_arena();

    let expr = to_opt_expr(apply, &mut ctx);

    assert!(rule.matches(&expr, &ctx), "rule must match two-key Apply");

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

    // correlation_conjuncts must carry both correlated EQ predicates.
    assert_eq!(
        new_apply.correlation_conjuncts.len(),
        2,
        "must have exactly 2 correlation conjuncts"
    );

    let right_plan = new_plan.right();
    let LogicalPlanKind::Aggregate(new_agg) = &right_plan.kind else {
        panic!("right child must be Aggregate");
    };

    // group_by must contain both T2_A and T2_B.
    let group_ids: HashSet<ColumnId> = new_agg
        .group_by
        .iter()
        .filter_map(|e| {
            if let ExprKind::ColumnRef { column_id, .. } = &e.kind {
                Some(*column_id)
            } else {
                None
            }
        })
        .collect();
    assert!(group_ids.contains(&T2_A), "group_by must include T2_A");
    assert!(group_ids.contains(&T2_B), "group_by must include T2_B");
    assert_eq!(group_ids.len(), 2, "group_by must have exactly 2 keys");

    // output_columns must include both group keys plus the original agg result.
    let out_ids: HashSet<ColumnId> = new_agg.output_columns.iter().map(|c| c.column_id).collect();
    assert!(out_ids.contains(&T2_A), "output_columns must include T2_A");
    assert!(out_ids.contains(&T2_B), "output_columns must include T2_B");
    assert!(
        out_ids.contains(&SUM_RESULT),
        "output_columns must include SUM_RESULT"
    );
    assert_eq!(
        new_agg.output_columns.len(),
        3,
        "output_columns must have 3 entries (2 group keys + 1 agg)"
    );

    // need_check_max_rows must be false after the rewrite.
    assert!(!new_apply.need_check_max_rows);

    // Each correlation conjunct must reference one outer id and one inner id.
    let outer_ids: HashSet<ColumnId> = [OUTER1, OUTER2].into();
    let inner_ids: HashSet<ColumnId> = [T2_A, T2_B].into();
    for conj in &new_apply.correlation_conjuncts {
        assert!(matches!(
            crate::common::binary_operator::typed_comparison(conj),
            Some((BinOp::Eq, _))
        ));
        let all_refs = collect_column_id_refs(conj);
        assert!(
            all_refs.iter().any(|id| outer_ids.contains(id)),
            "conjunct must reference an outer id"
        );
        assert!(
            all_refs.iter().any(|id| inner_ids.contains(id)),
            "conjunct must reference an inner id"
        );
    }
}
