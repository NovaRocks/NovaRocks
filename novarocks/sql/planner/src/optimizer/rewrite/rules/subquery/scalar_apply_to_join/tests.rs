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

// Observe the private Apply output and count check before subsequent rewrites.

use crate::planner::payload::*;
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
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rules::subquery::bridge::opt_expr_to_plan;
use crate::optimizer::rewrite::rules::utils::collect_column_id_refs;
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{
    LogicalAggregateNode, LogicalApplyNode, LogicalPlanKind, LogicalPlanNode,
};
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use crate::planner::payload::{AggregateCall, PlanScanNode, PlanValuesNode};
use crate::planner::table::TableDef;

// ---- Column ID constants --------------------------------------------------
const T1_K: ColumnId = ColumnId(1); // left (outer) key column
const T2_K: ColumnId = ColumnId(2); // inner correlation column
const T2_V2: ColumnId = ColumnId(3); // inner value column
const MAX_RESULT: ColumnId = ColumnId(10); // output_column_id for max(v2)
const APPLY_OUT: ColumnId = ColumnId(20); // the Apply's output column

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

fn ctx_with_factory() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_function_catalog(sql_catalog![Numeric, Value, System, Aggregate].snapshot());
    ctx.set_column_ref_factory(Rc::new(RefCell::new(ColumnRefFactory::new())));
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::with_test_catalog(
        sql_catalog![Numeric, Value, System, Aggregate],
    ))));
    ctx
}

fn to_opt_expr(
    plan: LogicalPlanNode,
    ctx: &mut RewriteContext,
) -> crate::optimizer::opt_expr::OptExpr {
    let arena = ctx.scalar_arena();
    to_optimizer_expr(&plan, &mut arena.borrow_mut())
}

fn make_left_values() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Values(PlanValuesNode {
            rows: vec![],
            columns: vec![OutputColumn {
                column_id: T1_K,
                name: "k".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

                is_internal: false,
            }],
        }),
        vec![],
        None,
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

#[test]
fn pattern_rejects_non_apply_structure() {
    let rule = ScalarApplyToJoin;
    let mut ctx = ctx_with_factory();
    let expr = to_opt_expr(make_left_values(), &mut ctx);

    assert!(
        bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none(),
        "ScalarApplyToJoin pattern must only match Apply roots"
    );
}

/// Build a scalar-aggregate inner: `Aggregate{group_by:[], max(v2)}(Scan t2)`.
fn make_scalar_agg_inner() -> LogicalPlanNode {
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
        vec![make_t2_scan()],
        None,
    )
}

// ---- Test (a): uncorrelated scalar-agg → CrossJoin (no AssertOneRow) -----

/// An uncorrelated scalar aggregate Apply should rewrite to a CROSS JOIN
/// directly (no AssertOneRow because the scalar agg is provably ≤1 row),
/// wrapped in a Project mapping `output_column` → inner agg result.
#[test]
fn scalar_apply_to_join_uncorrelated_agg_no_assert_one_row() {
    let rule = ScalarApplyToJoin;
    let mut ctx = ctx_with_factory();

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
            correlation_column_ids: vec![],
            // uncorrelated
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_left_values(), make_scalar_agg_inner()],
        None,
    );

    let expr = to_opt_expr(apply, &mut ctx);

    assert!(rule.matches(&expr, &ctx));
    let result = rule.apply(expr, &mut ctx).expect("apply must not error");

    let new_expr = match result {
        RewriteResult::Changed(e) => e,
        other => panic!("expected Changed, got: {other:?}"),
    };

    let arena = ctx.scalar_arena();
    let plan = opt_expr_to_plan(&new_expr, &arena.borrow());

    // Outer shape: Project
    let LogicalPlanKind::Project(proj) = &plan.kind else {
        panic!("expected Project, got: {plan:?}");
    };

    // Project input: CrossJoin
    let join_plan = plan.unary_input();
    let LogicalPlanKind::Join(join) = &join_plan.kind else {
        panic!("expected Join under Project, got: {:?}", join_plan);
    };
    assert_eq!(join.join_type, JoinKind::Cross, "must be CROSS JOIN");
    assert!(
        join.condition.is_none(),
        "CROSS JOIN must have no condition"
    );

    // The join's right side must be the Aggregate directly (no AssertOneRow).
    assert!(
        matches!(&join_plan.right().kind, LogicalPlanKind::Aggregate(_)),
        "right side must be Aggregate (no AssertOneRow for scalar agg); got: {:?}",
        join_plan.right()
    );

    // Project items: T1_K (pass-through) + APPLY_OUT → MAX_RESULT
    assert_eq!(proj.items.len(), 2, "project must have 2 items");
    assert_eq!(proj.items[0].output_column_id, T1_K);
    assert_eq!(proj.items[1].output_column_id, APPLY_OUT);
    let ExprKind::ColumnRef { column_id, .. } = &proj.items[1].expr.kind else {
        panic!("scalar project item must be ColumnRef");
    };
    assert_eq!(
        *column_id, MAX_RESULT,
        "scalar item must reference MAX_RESULT"
    );
}

// ---- Test (b): uncorrelated non-agg → LeftOuterJoin + AssertOneRow -----------

/// An uncorrelated non-aggregate inner should be wrapped in AssertOneRow
/// before the left join supplies NULL when no row matches.
#[test]
fn scalar_apply_to_join_uncorrelated_nonagg_wraps_assert_one_row() {
    let rule = ScalarApplyToJoin;
    let mut ctx = ctx_with_factory();

    // Inner: Project(v2) over Scan — not provably ≤1 row.
    let inner = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: col_ref(T2_V2, "v2", DataType::Int64),
                output_name: "v2".to_string(),
                output_column_id: T2_V2,
            }],
            output_qualifier: None,
        }),
        vec![make_t2_scan()],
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
            correlation_column_ids: vec![],
            // uncorrelated
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_left_values(), inner],
        None,
    );

    let expr = to_opt_expr(apply, &mut ctx);

    assert!(rule.matches(&expr, &ctx));
    let result = rule.apply(expr, &mut ctx).expect("apply must not error");

    let new_expr = match result {
        RewriteResult::Changed(e) => e,
        other => panic!("expected Changed, got: {other:?}"),
    };

    let arena = ctx.scalar_arena();
    let plan = opt_expr_to_plan(&new_expr, &arena.borrow());

    let LogicalPlanKind::Project(proj) = &plan.kind else {
        panic!("expected Project, got: {plan:?}");
    };

    let join_plan = plan.unary_input();
    let LogicalPlanKind::Join(join) = &join_plan.kind else {
        panic!("expected Join, got: {:?}", join_plan);
    };
    assert_eq!(join.join_type, JoinKind::LeftOuter);
    assert!(join.condition.is_none());
    assert!(proj.items[1].expr.value_type.nullable());

    // The right side must be AssertOneRow wrapping the Project.
    let assert_plan = join_plan.right();
    let LogicalPlanKind::AssertOneRow(_assert_node) = &assert_plan.kind else {
        panic!("right side must be AssertOneRow; got: {:?}", assert_plan);
    };
    assert!(
        matches!(&assert_plan.unary_input().kind, LogicalPlanKind::Project(_)),
        "AssertOneRow input must be Project; got: {:?}",
        assert_plan.unary_input()
    );

    // Project items: T1_K + APPLY_OUT → T2_V2
    assert_eq!(proj.items.len(), 2);
    assert_eq!(proj.items[1].output_column_id, APPLY_OUT);
    let ExprKind::ColumnRef { column_id, .. } = &proj.items[1].expr.kind else {
        panic!("scalar project item must be ColumnRef");
    };
    assert_eq!(*column_id, T2_V2);
}

// ---- Test (c): correlated, no-check → LeftOuterJoin + Project ------------

/// A correlated Apply with `need_check_max_rows=false` (after PushDownApplyAggFilter)
/// should produce: `Project(LeftOuterJoin(left, vector_agg, ON cond))`.
#[test]
fn scalar_apply_to_join_correlated_without_check() {
    let rule = ScalarApplyToJoin;
    let mut ctx = ctx_with_factory();

    // The vector aggregate after PushDownApplyAggFilter:
    // Aggregate{group_by:[t2.k], max(v2)}(Scan t2)
    let vector_agg = LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by: vec![col_ref(T2_K, "k", DataType::Int64)],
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
            output_columns: vec![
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
                    column_id: MAX_RESULT,
                    name: "max(v2)".to_string(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![make_t2_scan()],
        None,
    );

    // Correlation conjunct: T1_K == T2_K
    let corr_conjunct = eq_expr(
        col_ref(T1_K, "k", DataType::Int64),
        col_ref(T2_K, "k", DataType::Int64),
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
            correlation_column_ids: vec![T1_K],
            correlation_conjuncts: vec![corr_conjunct],
            residual_predicate: None,
            need_check_max_rows: false,
            // PushDownApplyAggFilter already ran
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_left_values(), vector_agg],
        None,
    );

    let expr = to_opt_expr(apply, &mut ctx);

    assert!(rule.matches(&expr, &ctx));
    let result = rule.apply(expr, &mut ctx).expect("apply must not error");

    let new_expr = match result {
        RewriteResult::Changed(e) => e,
        other => panic!("expected Changed, got: {other:?}"),
    };

    let arena = ctx.scalar_arena();
    let plan = opt_expr_to_plan(&new_expr, &arena.borrow());

    let LogicalPlanKind::Project(proj) = &plan.kind else {
        panic!("expected Project, got: {plan:?}");
    };

    let join_plan = plan.unary_input();
    let LogicalPlanKind::Join(join) = &join_plan.kind else {
        panic!("expected Join, got: {:?}", join_plan);
    };
    assert_eq!(
        join.join_type,
        JoinKind::LeftOuter,
        "must be LEFT OUTER JOIN"
    );
    assert!(join.condition.is_some(), "join must have a condition");

    // Condition references T1_K and T2_K.
    let cond = join.condition.as_ref().unwrap();
    let cond_ids = collect_column_id_refs(cond);
    assert!(cond_ids.contains(&T1_K), "condition must reference T1_K");
    assert!(cond_ids.contains(&T2_K), "condition must reference T2_K");

    // Project items: T1_K (pass-through) + APPLY_OUT → MAX_RESULT
    assert_eq!(proj.items.len(), 2, "project must have 2 items");
    assert_eq!(proj.items[0].output_column_id, T1_K);
    assert_eq!(proj.items[1].output_column_id, APPLY_OUT);
    let ExprKind::ColumnRef { column_id, .. } = &proj.items[1].expr.kind else {
        panic!("scalar project item must be ColumnRef");
    };
    assert_eq!(
        *column_id, MAX_RESULT,
        "scalar item must reference MAX_RESULT"
    );
}

// ---- Test (d): correlated, with-check → LeftOuterJoin over Agg + assert_true

/// The most complex arm: correlated, `need_check_max_rows=true`.
/// Input: Apply{ left=Values(t1.k), right=Scan(t2.k, t2.v2),
///               correlation_conjuncts=[T1_K==T2_K], need_check_max_rows=true }
/// Expected output:
///   Project(
///     LeftOuterJoin(left, Agg{group_by:[t2.k], count(1)→cnt, any_value(v2)→anyval}(Scan)),
///     items: [T1_K, APPLY_OUT→anyval, __assertion→assert_true(cnt IS NULL OR cnt<=1, msg)]
///   )
#[test]
fn scalar_apply_to_join_correlated_with_check() {
    let rule = ScalarApplyToJoin;
    let mut ctx = ctx_with_factory();

    // Inner after PushDownApplyFilter: Scan(t2.k, t2.v2) directly
    // (the filter was removed since only the correlation conjunct was there).
    // inner_output_column_id = T2_V2 (the scalar we want).
    let corr_conjunct = eq_expr(
        col_ref(T1_K, "k", DataType::Int64),
        col_ref(T2_K, "k", DataType::Int64),
    );

    let apply = LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            // simple scan, no agg
            kind: ApplyKind::Scalar,
            subquery_expr: col_ref_nullable(APPLY_OUT, "subq", DataType::Int64),
            output_column: OutputColumn {
                column_id: APPLY_OUT,
                name: "subq".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: true,
            },
            inner_output_column_id: T2_V2,
            correlation_column_ids: vec![T1_K],
            correlation_conjuncts: vec![corr_conjunct],
            residual_predicate: None,
            need_check_max_rows: true,
            // PushDownApplyFilter ran; non-agg needs row check
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_left_values(), make_t2_scan()],
        None,
    );

    let expr = to_opt_expr(apply, &mut ctx);

    assert!(rule.matches(&expr, &ctx));
    let result = rule.apply(expr, &mut ctx).expect("apply must not error");

    let new_expr = match result {
        RewriteResult::Changed(e) => e,
        other => panic!("expected Changed, got: {other:?}"),
    };

    let arena = ctx.scalar_arena();
    // Only an outer input may bypass the count assertion. The sibling
    // any_value reference would incorrectly hide an error on multiple rows.
    for (key, movable) in [
        (col_ref(T1_K, "k", DataType::Int64), true),
        (col_ref_nullable(APPLY_OUT, "subq", DataType::Int64), false),
    ] {
        use crate::optimizer::operator::{FilterOp, Operator};
        use crate::optimizer::rewrite::rules::predicate_pushdown::push_through_project::PushDownPredicateProject;
        let predicate = crate::planner::optimizer_bridge::scalar::intern_typed(
            &mut arena.borrow_mut(),
            &eq_expr(
                key,
                TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Int(2)),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                },
            ),
            &ctx.control_view(),
        )
        .unwrap();
        let filtered = OptExpr::new(
            Operator::LogicalFilter(FilterOp { predicate }),
            vec![new_expr.clone()],
        );
        let result = PushDownPredicateProject.apply(filtered, &mut ctx).unwrap();
        assert_eq!(matches!(result, RewriteResult::Changed(_)), movable);
    }
    let plan = opt_expr_to_plan(&new_expr, &arena.borrow());

    // Outer shape: Project
    let LogicalPlanKind::Project(proj) = &plan.kind else {
        panic!("expected Project, got: {plan:?}");
    };

    // Join: LeftOuter
    let join_plan = plan.unary_input();
    let LogicalPlanKind::Join(join) = &join_plan.kind else {
        panic!("expected Join, got: {:?}", join_plan);
    };
    assert_eq!(
        join.join_type,
        JoinKind::LeftOuter,
        "must be LEFT OUTER JOIN"
    );
    assert!(join.condition.is_some(), "join must have condition");

    let cond = join.condition.as_ref().unwrap();
    let cond_ids = collect_column_id_refs(cond);
    assert!(cond_ids.contains(&T1_K), "condition must reference T1_K");
    assert!(cond_ids.contains(&T2_K), "condition must reference T2_K");

    // Right side: Aggregate with group_by=[T2_K], count(1), any_value(T2_V2)
    let LogicalPlanKind::Aggregate(agg) = &join_plan.right().kind else {
        panic!("right side must be Aggregate; got: {:?}", join_plan.right());
    };

    // group_by must contain T2_K.
    assert_eq!(agg.group_by.len(), 1, "group_by must have 1 key");
    let ExprKind::ColumnRef {
        column_id: gk_id, ..
    } = &agg.group_by[0].kind
    else {
        panic!("group_by must be ColumnRef");
    };
    assert_eq!(*gk_id, T2_K, "group_by key must be T2_K");

    // Aggregates: count(1) and any_value(T2_V2).
    assert_eq!(agg.aggregates.len(), 2, "must have 2 aggregates");
    let cnt_call = &agg.aggregates[0];
    let anyval_call = &agg.aggregates[1];
    assert_eq!(cnt_call.name, "count", "first agg must be count");
    assert_eq!(
        anyval_call.name, "any_value",
        "second agg must be any_value"
    );

    // any_value's arg must reference T2_V2 (inner_output_column_id).
    let ExprKind::ColumnRef {
        column_id: av_arg_id,
        ..
    } = &anyval_call.source.arguments()[0].kind
    else {
        panic!("any_value arg must be ColumnRef");
    };
    assert_eq!(
        *av_arg_id, T2_V2,
        "any_value must aggregate inner_output_column_id (T2_V2)"
    );

    let cnt_id = cnt_call.output_column_id;
    let anyval_id = anyval_call.output_column_id;

    // output_columns: [T2_K (group key), cnt, anyval]
    assert_eq!(
        agg.output_columns.len(),
        3,
        "output_columns must have 3 entries"
    );
    let out_ids: Vec<ColumnId> = agg.output_columns.iter().map(|c| c.column_id).collect();
    assert_eq!(out_ids[0], T2_K, "first output must be group key T2_K");
    assert_eq!(out_ids[1], cnt_id, "second output must be cnt");
    assert_eq!(out_ids[2], anyval_id, "third output must be anyval");

    // Project items: T1_K (pass-through) + APPLY_OUT→anyval + __assertion
    assert_eq!(proj.items.len(), 3, "project must have 3 items");

    // Pass-through
    assert_eq!(proj.items[0].output_column_id, T1_K);

    // Scalar output: APPLY_OUT → anyval
    assert_eq!(
        proj.items[1].output_column_id, APPLY_OUT,
        "second item must map APPLY_OUT"
    );
    let ExprKind::ColumnRef {
        column_id: scalar_id,
        ..
    } = &proj.items[1].expr.kind
    else {
        panic!(
            "scalar item must be ColumnRef; got: {:?}",
            proj.items[1].expr.kind
        );
    };
    assert_eq!(*scalar_id, anyval_id, "scalar item must reference anyval");

    // Internal assertion item
    let assert_item = &proj.items[2];
    assert_eq!(assert_item.output_name, "__subquery_assertion");
    // Expression must be assert_true(...)
    let ExprKind::FunctionCall { binding, args, .. } = &assert_item.expr.kind else {
        panic!(
            "assertion item must be FunctionCall; got: {:?}",
            assert_item.expr.kind
        );
    };
    assert_eq!(
        binding.function_id.as_str(),
        crate::functions::ASSERT_TRUE_ID
    );
    assert_eq!(args.len(), 2, "assert_true must have 2 args");

    // First arg: cnt IS NULL OR cnt <= 1
    let cond_arg = &args[0];
    let ExprKind::BooleanConnective {
        op: crate::common::BooleanOp::Or,
        left: left_or,
        right: right_or,
        ..
    } = &cond_arg.kind
    else {
        panic!("assert_true first arg must be OR; got: {:?}", cond_arg.kind);
    };
    // Left: cnt IS NULL
    let ExprKind::IsNull {
        expr: isnull_expr,
        negated: false,
    } = &left_or.kind
    else {
        panic!("left OR branch must be IS NULL; got: {:?}", left_or.kind);
    };
    let ExprKind::ColumnRef {
        column_id: isnull_id,
        ..
    } = &isnull_expr.kind
    else {
        panic!("IS NULL expr must be ColumnRef");
    };
    assert_eq!(*isnull_id, cnt_id, "IS NULL must check cnt column");
    assert!(
        isnull_expr.value_type.nullable(),
        "LEFT OUTER JOIN can null-extend count(1), so the row-check reference must be nullable"
    );

    // Right: cnt <= 1
    let Some((novarocks_scalar_types::OperatorFunction::LessThanOrEqual, [le_left, le_right])) =
        crate::common::binary_operator::typed_operands(right_or)
    else {
        panic!(
            "right OR branch must use the installed <= binding; got: {:?}",
            right_or.kind
        );
    };
    let ExprKind::ColumnRef {
        column_id: le_id, ..
    } = &le_left.kind
    else {
        panic!("<= left must be ColumnRef");
    };
    assert_eq!(*le_id, cnt_id, "<= must check cnt column");
    assert!(
        le_left.value_type.nullable(),
        "LEFT OUTER JOIN can null-extend count(1), so the comparison reference must be nullable"
    );
    let ExprKind::Literal(LiteralValue::Int(1)) = &le_right.kind else {
        panic!("<= right must be Literal(1)");
    };

    // Second arg: the error message string
    let ExprKind::Literal(LiteralValue::String(msg)) = &args[1].kind else {
        panic!(
            "assert_true second arg must be String literal; got: {:?}",
            args[1].kind
        );
    };
    assert_eq!(
        msg, "correlate scalar subquery result must 1 row",
        "error message must match StarRocks' message"
    );
}

// ---- Guard test: correlated but conjuncts not yet hoisted → Unchanged ----

#[test]
fn scalar_apply_to_join_guard_correlation_not_hoisted_returns_unchanged() {
    let rule = ScalarApplyToJoin;
    let mut ctx = ctx_with_factory();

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
            // correlation_column_ids non-empty but correlation_conjuncts is empty
            // (push-down rule hasn't run yet)
            correlation_column_ids: vec![T1_K],
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: true,
            use_semi_anti: false,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![make_left_values(), make_t2_scan()],
        None,
    );

    let expr = to_opt_expr(apply, &mut ctx);

    assert!(rule.matches(&expr, &ctx));
    let result = rule.apply(expr, &mut ctx).expect("apply must not error");
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must return Unchanged when correlation not yet hoisted"
    );
}
