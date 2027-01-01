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

//! Check how the ranking rule recognizes window and predicate shapes.

use std::cell::RefCell;
use std::rc::Rc;

use arrow::datatypes::DataType;

use super::{RankingWindowPredicatePushdownRule, rank_upper_bound};
use crate::analysis::{BinOp, ExprKind, LiteralValue, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    FilterOp, Operator, ProjectOp, ScalarProjectItem, ScalarWindowSpec, SortOp, ValuesOp, WindowOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::options::SessionOptimizerSettings;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, SortKey};

fn make_ctx(arena: ScalarArena) -> RewriteContext<'static> {
    make_ctx_with_settings(arena, SessionOptimizerSettings::default())
}

fn make_ctx_with_settings(
    arena: ScalarArena,
    settings: SessionOptimizerSettings,
) -> RewriteContext<'static> {
    let mut ctx = RewriteContext::new(
        RewriteConsumer::Query,
        settings,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    );
    ctx.set_scalar_arena(Rc::new(RefCell::new(arena)));
    ctx
}

fn col_typed(id: ColumnId) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: format!("rk_{}", id.0),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn int_typed(v: i64) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Int(v)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn binop_typed(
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

fn le_typed(col: TypedExpr, v: i64) -> TypedExpr {
    binop_typed(col, BinOp::Le, int_typed(v))
}

fn lt_typed(col: TypedExpr, v: i64) -> TypedExpr {
    binop_typed(col, BinOp::Lt, int_typed(v))
}

fn eq_typed(col: TypedExpr, v: i64) -> TypedExpr {
    binop_typed(col, BinOp::Eq, int_typed(v))
}

fn ge_typed(col: TypedExpr, v: i64) -> TypedExpr {
    binop_typed(col, BinOp::Ge, int_typed(v))
}

fn between_typed(expr: TypedExpr, low_v: i64, high_v: i64) -> TypedExpr {
    crate::common::binary_operator::test_inclusive_range(expr, int_typed(low_v), int_typed(high_v))
}

fn in_list_typed(expr: TypedExpr, values: &[i64]) -> TypedExpr {
    crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::InList,
        std::iter::once(expr)
            .chain(values.iter().map(|&v| int_typed(v)))
            .collect(),
    )
}

fn rank_upper_bound_typed(predicate: TypedExpr, rank_col: ColumnId) -> Option<usize> {
    let mut arena = ScalarArena::new();
    let predicate = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &predicate,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    rank_upper_bound(&arena, predicate, rank_col)
}

fn empty_values_opt() -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns: vec![],
    }))
}

fn output_col(id: ColumnId, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn make_sort_key(arena: &mut ScalarArena, id: ColumnId) -> SortKey {
    SortKey {
        expr: crate::planner::optimizer_bridge::scalar::intern_typed(
            arena,
            &col_typed(id),
            crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
        )
        .unwrap(),
        asc: true,
        nulls_first: true,
        display: None,
    }
}

fn make_sort_opt(arena: &mut ScalarArena, p_id: ColumnId) -> OptExpr {
    let partition_expr = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &col_typed(p_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sort_key = make_sort_key(arena, p_id);
    OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![sort_key.clone(), sort_key],
            analytic_partition_exprs: vec![partition_expr],
            partition_limit: None,
            topn_type: None,
        }),
        vec![empty_values_opt()],
    )
}

fn make_sort_opt_with_limit(arena: &mut ScalarArena, p_id: ColumnId, limit: usize) -> OptExpr {
    use crate::common::SqlTopNType;
    let partition_expr = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &col_typed(p_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sort_key = make_sort_key(arena, p_id);
    OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![sort_key.clone(), sort_key],
            analytic_partition_exprs: vec![partition_expr],
            partition_limit: Some(limit),
            topn_type: Some(SqlTopNType::Rank),
        }),
        vec![empty_values_opt()],
    )
}

fn make_sort_no_partition_opt(arena: &mut ScalarArena, p_id: ColumnId) -> OptExpr {
    let sort_key = make_sort_key(arena, p_id);
    OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![sort_key],
            analytic_partition_exprs: vec![],
            partition_limit: None,
            topn_type: None,
        }),
        vec![empty_values_opt()],
    )
}

fn make_window_spec_opt(
    arena: &mut ScalarArena,
    fn_name: &str,
    output_column_id: ColumnId,
    p_id: ColumnId,
) -> ScalarWindowSpec {
    let partition_expr = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &col_typed(p_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sort_key = make_sort_key(arena, p_id);
    ScalarWindowSpec {
        output_column_id,
        name: fn_name.to_string(),
        args: vec![],
        distinct: false,
        binding: crate::analysis::test_window_binding(fn_name, &[], DataType::Int64, false),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![partition_expr],
        order_by: vec![sort_key],
        window_frame: None,
        ignore_nulls: false,
    }
}

fn make_window_spec_opt_with_order(
    arena: &mut ScalarArena,
    fn_name: &str,
    output_column_id: ColumnId,
    p_id: ColumnId,
    order_id: ColumnId,
) -> ScalarWindowSpec {
    let partition_expr = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &col_typed(p_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let order_key = make_sort_key(arena, order_id);
    ScalarWindowSpec {
        output_column_id,
        name: fn_name.to_string(),
        args: vec![],
        distinct: false,
        binding: crate::analysis::test_window_binding(fn_name, &[], DataType::Int64, false),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![partition_expr],
        order_by: vec![order_key],
        window_frame: None,
        ignore_nulls: false,
    }
}

fn window_opt(
    input: OptExpr,
    window_exprs: Vec<ScalarWindowSpec>,
    output_columns: Vec<OutputColumn>,
) -> OptExpr {
    OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs,
            output_columns,
        }),
        vec![input],
    )
}

fn filter_opt(arena: &mut ScalarArena, input: OptExpr, predicate: TypedExpr) -> OptExpr {
    let pred_id = crate::planner::optimizer_bridge::scalar::intern_typed(
        arena,
        &predicate,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate: pred_id }),
        vec![input],
    )
}

fn project_opt(
    arena: &mut ScalarArena,
    input: OptExpr,
    items: Vec<(TypedExpr, ColumnId)>,
) -> OptExpr {
    let scalar_items = items
        .into_iter()
        .map(|(expr, out_id)| {
            let expr_id = crate::planner::optimizer_bridge::scalar::intern_typed(
                arena,
                &expr,
                crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
            )
            .unwrap();
            ScalarProjectItem {
                expr: expr_id,
                output_name: format!("c_{}", out_id.0),
                output_column_id: out_id,
                expr_display: None,
            }
        })
        .collect();
    OptExpr::new(
        Operator::LogicalProject(ProjectOp {
            items: scalar_items,
            output_qualifier: None,
        }),
        vec![input],
    )
}

fn make_filter_window_sort_opt(
    arena: &mut ScalarArena,
    fn_name: &str,
    rk_id: ColumnId,
    p_id: ColumnId,
    k: i64,
) -> OptExpr {
    let sort = make_sort_opt(arena, p_id);
    let w_spec = make_window_spec_opt(arena, fn_name, rk_id, p_id);
    let window = window_opt(sort, vec![w_spec], vec![output_col(rk_id, fn_name)]);
    filter_opt(
        arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(k)),
    )
}

fn extract_sort_from_changed(result: RewriteResult) -> SortOp {
    if let RewriteResult::Changed(plan) = result {
        let Operator::LogicalFilter(_) = &plan.op else {
            panic!("expected Changed(Filter(...)), got op {:?}", plan.op);
        };
        let filter_child = plan.children.first().expect("filter must have child");
        let window_expr = match &filter_child.op {
            Operator::LogicalWindow(_) => filter_child,
            Operator::LogicalProject(_) => {
                let w = filter_child
                    .children
                    .first()
                    .expect("project must have child");
                assert!(
                    matches!(&w.op, Operator::LogicalWindow(_)),
                    "expected Window under Project"
                );
                w
            }
            _ => panic!("expected Window or Project under Filter"),
        };
        let sort_expr = window_expr
            .children
            .first()
            .expect("window must have child");
        let Operator::LogicalSort(sort) = &sort_expr.op else {
            panic!("expected Sort under Window");
        };
        sort.clone()
    } else {
        panic!("expected Changed(...), got {:?}", result);
    }
}

// -----------------------------------------------------------------------
// Test 1: rule is recognized by the registry
// -----------------------------------------------------------------------

#[test]
fn ranking_window_rule_is_known() {
    assert!(
        crate::optimizer::rewrite::registry::is_known_rewrite_rule_name(
            "RankingWindowPredicatePushdown"
        )
    );
}

// -----------------------------------------------------------------------
// Test 2: rank_upper_bound extracts <=, <, =, BETWEEN, IN correctly
//         and returns None for lower-bound-only / K<=0 / other column
// -----------------------------------------------------------------------

#[test]
fn rank_upper_bound_extracts_le_lt_eq_between_in() {
    let rk = ColumnId::new_for_test(7);
    let other = ColumnId::new_for_test(99);

    assert_eq!(
        rank_upper_bound_typed(le_typed(col_typed(rk), 5), rk),
        Some(5)
    );
    assert_eq!(
        rank_upper_bound_typed(lt_typed(col_typed(rk), 5), rk),
        Some(4)
    );
    assert_eq!(
        rank_upper_bound_typed(eq_typed(col_typed(rk), 3), rk),
        Some(3)
    );
    assert_eq!(
        rank_upper_bound_typed(between_typed(col_typed(rk), 2, 9), rk),
        Some(9)
    );
    assert_eq!(
        rank_upper_bound_typed(in_list_typed(col_typed(rk), &[1, 3, 5]), rk),
        Some(5)
    );
    assert_eq!(rank_upper_bound_typed(ge_typed(col_typed(rk), 5), rk), None);
    assert_eq!(rank_upper_bound_typed(le_typed(col_typed(rk), 0), rk), None);
    assert_eq!(
        rank_upper_bound_typed(le_typed(col_typed(other), 5), rk),
        None
    );
}

#[test]
fn ranking_window_predicate_pushdown_rule_is_constructable() {
    let _ = RankingWindowPredicatePushdownRule;
}

// -----------------------------------------------------------------------
// Test 3: fires on rank() per group — sets partition_limit + topn_type
// -----------------------------------------------------------------------

#[test]
fn fires_on_rank_per_group_sets_partition_limit() {
    use crate::common::SqlTopNType;
    let rk_id = ColumnId::new_for_test(1);
    let p_id = ColumnId::new_for_test(2);
    let mut arena = ScalarArena::new();
    let plan = make_filter_window_sort_opt(&mut arena, "rank", rk_id, p_id, 2);

    let rule = RankingWindowPredicatePushdownRule;
    let mut ctx = make_ctx(arena);
    assert!(rule.matches(&plan, &ctx), "matches() must return true");

    let result = rule.apply(plan, &mut ctx).unwrap();
    let sort = extract_sort_from_changed(result);
    assert_eq!(sort.partition_limit, Some(2));
    assert_eq!(sort.topn_type, Some(SqlTopNType::Rank));
}

#[test]
fn maps_window_expr_to_trailing_output_column() {
    use crate::common::SqlTopNType;
    let rk_id = ColumnId::new_for_test(1);
    let p_id = ColumnId::new_for_test(2);
    let mut arena = ScalarArena::new();
    let sort = make_sort_opt(&mut arena, p_id);
    let w_spec = make_window_spec_opt(&mut arena, "rank", rk_id, p_id);
    let window = window_opt(
        sort,
        vec![w_spec],
        vec![output_col(p_id, "p"), output_col(rk_id, "rk")],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(2)),
    );

    let mut ctx = make_ctx(arena);
    let result = RankingWindowPredicatePushdownRule
        .apply(plan, &mut ctx)
        .unwrap();
    let sort = extract_sort_from_changed(result);
    assert_eq!(sort.partition_limit, Some(2));
    assert_eq!(sort.topn_type, Some(SqlTopNType::Rank));
}

#[test]
fn fires_when_window_output_columns_include_passthrough_columns() {
    use crate::common::SqlTopNType;
    let region_id = ColumnId::new_for_test(10);
    let amount_id = ColumnId::new_for_test(11);
    let rank_id = ColumnId::new_for_test(12);

    let mut arena = ScalarArena::new();
    let mut sort = make_sort_opt(&mut arena, region_id);
    let Operator::LogicalSort(sort_op) = &mut sort.op else {
        unreachable!()
    };
    sort_op.items[1] = make_sort_key(&mut arena, amount_id);
    let window_spec =
        make_window_spec_opt_with_order(&mut arena, "rank", rank_id, region_id, amount_id);
    let window = window_opt(
        sort,
        vec![window_spec],
        vec![
            output_col(region_id, "region"),
            output_col(amount_id, "amount"),
            output_col(rank_id, "rk"),
        ],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rank_id), BinOp::Le, int_typed(2)),
    );

    let mut ctx = make_ctx(arena);
    let sort = extract_sort_from_changed(
        RankingWindowPredicatePushdownRule
            .apply(plan, &mut ctx)
            .unwrap(),
    );
    assert_eq!(sort.partition_limit, Some(2));
    assert_eq!(sort.topn_type, Some(SqlTopNType::Rank));
}

// -----------------------------------------------------------------------
// Test 4: fires for row_number and dense_rank too
// -----------------------------------------------------------------------

#[test]
fn fires_for_row_number_and_dense_rank() {
    use crate::common::SqlTopNType;
    let rk_id = ColumnId::new_for_test(10);
    let p_id = ColumnId::new_for_test(11);

    {
        let mut arena = ScalarArena::new();
        let plan = make_filter_window_sort_opt(&mut arena, "row_number", rk_id, p_id, 3);
        let mut ctx = make_ctx(arena);
        let sort = extract_sort_from_changed(
            RankingWindowPredicatePushdownRule
                .apply(plan, &mut ctx)
                .unwrap(),
        );
        assert_eq!(sort.partition_limit, Some(3));
        assert_eq!(sort.topn_type, Some(SqlTopNType::RowNumber));
    }
    {
        let mut arena = ScalarArena::new();
        let plan = make_filter_window_sort_opt(&mut arena, "dense_rank", rk_id, p_id, 5);
        let mut ctx = make_ctx(arena);
        let sort = extract_sort_from_changed(
            RankingWindowPredicatePushdownRule
                .apply(plan, &mut ctx)
                .unwrap(),
        );
        assert_eq!(sort.partition_limit, Some(5));
        assert_eq!(sort.topn_type, Some(SqlTopNType::DenseRank));
    }
}

// -----------------------------------------------------------------------
// Test 5: rejects when window has a non-ranking aggregate window expr
// -----------------------------------------------------------------------

#[test]
fn rejects_when_window_has_aggregate_over() {
    let rk_id = ColumnId::new_for_test(20);
    let p_id = ColumnId::new_for_test(21);
    let avg_id = ColumnId::new_for_test(22);
    let mut arena = ScalarArena::new();
    let sort = make_sort_opt(&mut arena, p_id);

    let window = window_opt(
        sort,
        vec![
            make_window_spec_opt(&mut arena, "rank", rk_id, p_id),
            make_window_spec_opt(&mut arena, "avg", avg_id, p_id),
        ],
        vec![output_col(rk_id, "rank"), output_col(avg_id, "avg")],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(2)),
    );
    let mut ctx = make_ctx(arena);
    assert!(matches!(
        RankingWindowPredicatePushdownRule
            .apply(plan, &mut ctx)
            .unwrap(),
        RewriteResult::Unchanged
    ));
}

// -----------------------------------------------------------------------
// Test 6: rejects when sort.analytic_partition_exprs is empty
// -----------------------------------------------------------------------

#[test]
fn rejects_empty_partition_by() {
    let rk_id = ColumnId::new_for_test(30);
    let p_id = ColumnId::new_for_test(31);
    let mut arena = ScalarArena::new();
    let sort = make_sort_no_partition_opt(&mut arena, p_id);
    let window = window_opt(
        sort,
        vec![make_window_spec_opt(&mut arena, "rank", rk_id, p_id)],
        vec![output_col(rk_id, "rank")],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(2)),
    );

    let rule = RankingWindowPredicatePushdownRule;
    let ctx = make_ctx(arena);
    assert!(
        !rule.matches(&plan, &ctx),
        "matches() must return false for empty partition"
    );
}

// -----------------------------------------------------------------------
// Test 7: rejects when predicate has no finite upper bound (rk >= 2)
// -----------------------------------------------------------------------

#[test]
fn rejects_no_upper_bound() {
    let rk_id = ColumnId::new_for_test(40);
    let p_id = ColumnId::new_for_test(41);
    let mut arena = ScalarArena::new();
    let sort = make_sort_opt(&mut arena, p_id);
    let window = window_opt(
        sort,
        vec![make_window_spec_opt(&mut arena, "rank", rk_id, p_id)],
        vec![output_col(rk_id, "rank")],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Ge, int_typed(2)),
    );
    let mut ctx = make_ctx(arena);
    assert!(matches!(
        RankingWindowPredicatePushdownRule
            .apply(plan, &mut ctx)
            .unwrap(),
        RewriteResult::Unchanged
    ));
}

// -----------------------------------------------------------------------
// Test 8: idempotent — sort already has partition_limit set
// -----------------------------------------------------------------------

#[test]
fn idempotent_when_sort_already_has_partition_limit() {
    let rk_id = ColumnId::new_for_test(50);
    let p_id = ColumnId::new_for_test(51);
    let mut arena = ScalarArena::new();
    let sort = make_sort_opt_with_limit(&mut arena, p_id, 2);
    let window = window_opt(
        sort,
        vec![make_window_spec_opt(&mut arena, "rank", rk_id, p_id)],
        vec![output_col(rk_id, "rank")],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(2)),
    );
    let mut ctx = make_ctx(arena);
    assert!(matches!(
        RankingWindowPredicatePushdownRule
            .apply(plan, &mut ctx)
            .unwrap(),
        RewriteResult::Unchanged
    ));
}

// -----------------------------------------------------------------------
// Test 9: sees through a bare passthrough Project
// -----------------------------------------------------------------------

#[test]
fn sees_through_bare_passthrough_project() {
    use crate::common::SqlTopNType;
    let rk_id = ColumnId::new_for_test(60);
    let proj_rk_id = ColumnId::new_for_test(61);
    let p_id = ColumnId::new_for_test(62);
    let mut arena = ScalarArena::new();

    let sort = make_sort_opt(&mut arena, p_id);
    let window = window_opt(
        sort,
        vec![make_window_spec_opt(&mut arena, "rank", rk_id, p_id)],
        vec![output_col(rk_id, "rank")],
    );
    // Project: proj_rk_id <- rk_id (bare passthrough)
    let project = project_opt(&mut arena, window, vec![(col_typed(rk_id), proj_rk_id)]);
    // Filter references the projected column (proj_rk_id)
    let plan = filter_opt(
        &mut arena,
        project,
        binop_typed(col_typed(proj_rk_id), BinOp::Le, int_typed(3)),
    );

    let rule = RankingWindowPredicatePushdownRule;
    let mut ctx = make_ctx(arena);
    assert!(
        rule.matches(&plan, &ctx),
        "matches() must fire on Filter->Project->Window->Sort"
    );

    let result = rule.apply(plan, &mut ctx).unwrap();
    let sort = extract_sort_from_changed(result);
    assert_eq!(sort.partition_limit, Some(3));
    assert_eq!(sort.topn_type, Some(SqlTopNType::Rank));
}

// -----------------------------------------------------------------------
// Test: rejects mixed ranking+aggregate window (tpc-ds q47/q57 shape)
// -----------------------------------------------------------------------

#[test]
fn rejects_mixed_ranking_and_aggregate_window() {
    let rk_id = ColumnId::new_for_test(80);
    let avg_id = ColumnId::new_for_test(81);
    let p_id = ColumnId::new_for_test(82);
    let mut arena = ScalarArena::new();

    let sort = make_sort_opt(&mut arena, p_id);
    let window = window_opt(
        sort,
        vec![
            make_window_spec_opt(&mut arena, "rank", rk_id, p_id),
            make_window_spec_opt(&mut arena, "avg", avg_id, p_id),
        ],
        vec![output_col(rk_id, "rank"), output_col(avg_id, "avg")],
    );
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(2)),
    );

    let rule = RankingWindowPredicatePushdownRule;
    let mut ctx = make_ctx(arena);
    assert!(
        rule.matches(&plan, &ctx),
        "matches() should fire — the structural shape is valid"
    );
    assert!(
        matches!(
            RankingWindowPredicatePushdownRule
                .apply(plan, &mut ctx)
                .unwrap(),
            RewriteResult::Unchanged
        ),
        "apply() must return Unchanged when window contains a non-ranking expr"
    );
}

// -----------------------------------------------------------------------
// Test 10: rejects when the Project transforms the rank column (not bare)
// -----------------------------------------------------------------------

#[test]
fn rejects_when_project_transforms_rank_col() {
    let rk_id = ColumnId::new_for_test(70);
    let proj_rk_id = ColumnId::new_for_test(71);
    let p_id = ColumnId::new_for_test(72);
    let mut arena = ScalarArena::new();

    let sort = make_sort_opt(&mut arena, p_id);
    let window = window_opt(
        sort,
        vec![make_window_spec_opt(&mut arena, "rank", rk_id, p_id)],
        vec![output_col(rk_id, "rank")],
    );
    // Project: proj_rk_id <- rk_id + 1 (NOT a bare passthrough)
    let transformed_expr = binop_typed(col_typed(rk_id), BinOp::Add, int_typed(1));
    let project = project_opt(&mut arena, window, vec![(transformed_expr, proj_rk_id)]);
    let plan = filter_opt(
        &mut arena,
        project,
        binop_typed(col_typed(proj_rk_id), BinOp::Le, int_typed(3)),
    );
    let mut ctx = make_ctx(arena);
    assert!(matches!(
        RankingWindowPredicatePushdownRule
            .apply(plan, &mut ctx)
            .unwrap(),
        RewriteResult::Unchanged
    ));
}

// -----------------------------------------------------------------------
// Test: rejects multiple ranking fns with DIFFERENT ORDER BY (C1 bug shape)
// -----------------------------------------------------------------------

#[test]
fn rejects_multiple_ranking_signatures_different_order() {
    let rka_id = ColumnId::new_for_test(90);
    let rkb_id = ColumnId::new_for_test(91);
    let p_id = ColumnId::new_for_test(92);
    let a_id = ColumnId::new_for_test(93);
    let b_id = ColumnId::new_for_test(94);
    let mut arena = ScalarArena::new();

    // Sort keyed on partition=[p_id], order=[a_id]
    let partition_expr = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &col_typed(p_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sort_key_p = make_sort_key(&mut arena, p_id);
    let sort_key_a = make_sort_key(&mut arena, a_id);
    let sort = OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![sort_key_p, sort_key_a],
            analytic_partition_exprs: vec![partition_expr],
            partition_limit: None,
            topn_type: None,
        }),
        vec![empty_values_opt()],
    );

    let w_a = make_window_spec_opt_with_order(&mut arena, "rank", rka_id, p_id, a_id);
    let w_b = make_window_spec_opt_with_order(&mut arena, "rank", rkb_id, p_id, b_id);

    let window = window_opt(
        sort,
        vec![w_a, w_b],
        vec![output_col(rka_id, "rka"), output_col(rkb_id, "rkb")],
    );
    // Filter on the SECOND ranking expr's column (rkb <= 2)
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rkb_id), BinOp::Le, int_typed(2)),
    );

    let rule = RankingWindowPredicatePushdownRule;
    let mut ctx = make_ctx(arena);
    assert!(
        rule.matches(&plan, &ctx),
        "matches() should fire on this structural shape"
    );
    assert!(
        matches!(
            RankingWindowPredicatePushdownRule
                .apply(plan, &mut ctx)
                .unwrap(),
            RewriteResult::Unchanged
        ),
        "apply() must return Unchanged when ranking fns have different ORDER BY"
    );
}

// -----------------------------------------------------------------------
// Test: fires when two ranking fns share the SAME (partition_by, order_by)
// -----------------------------------------------------------------------

#[test]
fn fires_for_same_signature_multi_fn() {
    use crate::common::SqlTopNType;
    let rk_id = ColumnId::new_for_test(100);
    let drk_id = ColumnId::new_for_test(101);
    let p_id = ColumnId::new_for_test(102);
    let o_id = ColumnId::new_for_test(103);
    let mut arena = ScalarArena::new();

    let partition_expr = crate::planner::optimizer_bridge::scalar::intern_typed(
        &mut arena,
        &col_typed(p_id),
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
    .unwrap();
    let sort_key_p = make_sort_key(&mut arena, p_id);
    let sort_key_o = make_sort_key(&mut arena, o_id);
    let sort = OptExpr::new(
        Operator::LogicalSort(SortOp {
            items: vec![sort_key_p, sort_key_o],
            analytic_partition_exprs: vec![partition_expr],
            partition_limit: None,
            topn_type: None,
        }),
        vec![empty_values_opt()],
    );

    let w_rank = make_window_spec_opt_with_order(&mut arena, "rank", rk_id, p_id, o_id);
    let w_dense = make_window_spec_opt_with_order(&mut arena, "dense_rank", drk_id, p_id, o_id);

    let window = window_opt(
        sort,
        vec![w_rank, w_dense],
        vec![output_col(rk_id, "rk"), output_col(drk_id, "drk")],
    );
    // Filter on the rank column (rk <= 3)
    let plan = filter_opt(
        &mut arena,
        window,
        binop_typed(col_typed(rk_id), BinOp::Le, int_typed(3)),
    );
    let mut ctx = make_ctx(arena);

    let result = RankingWindowPredicatePushdownRule
        .apply(plan, &mut ctx)
        .unwrap();
    let sort_node = extract_sort_from_changed(result);
    assert_eq!(sort_node.partition_limit, Some(3));
    assert_eq!(sort_node.topn_type, Some(SqlTopNType::Rank));
}

#[test]
fn rejects_sort_keys_that_differ_from_the_ranking_window_signature() {
    for mismatch in 0..8 {
        let rank = ColumnId::new_for_test(1);
        let partition = ColumnId::new_for_test(2);
        let other = ColumnId::new_for_test(3);
        let mut arena = ScalarArena::new();
        let mut sort = make_sort_opt(&mut arena, partition);
        let other_key = make_sort_key(&mut arena, other);
        let Operator::LogicalSort(sort_op) = &mut sort.op else {
            unreachable!()
        };
        match mismatch {
            0 => sort_op.items.push(other_key),
            1 => sort_op.items[1].asc = false,
            2 => sort_op.items[1].nulls_first = false,
            3 => sort_op.analytic_partition_exprs[0] = other_key.expr,
            4 => sort_op.items[0].asc = false,
            5 => sort_op.items[0].nulls_first = false,
            6 => sort_op.items[1] = other_key,
            7 => sort_op.items[0] = other_key,
            _ => unreachable!(),
        }
        let spec = make_window_spec_opt(&mut arena, "rank", rank, partition);
        let window = window_opt(sort, vec![spec], vec![output_col(rank, "rk")]);
        let plan = filter_opt(&mut arena, window, le_typed(col_typed(rank), 2));
        let mut ctx = make_ctx(arena);
        assert!(
            matches!(
                RankingWindowPredicatePushdownRule
                    .apply(plan, &mut ctx)
                    .unwrap(),
                RewriteResult::Unchanged
            ),
            "mismatch {mismatch}"
        );
    }
}

fn decimal_cast_typed(
    value: TypedExpr,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
) -> TypedExpr {
    let target = DataType::Decimal128(2, 0);
    TypedExpr {
        kind: ExprKind::Cast {
            cast_mode: Some(match policy {
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull => {
                    novarocks_scalar_types::TrinoCastMode::Try
                }
                novarocks_scalar_types::DecimalOverflowPolicy::ReportError => {
                    novarocks_scalar_types::TrinoCastMode::Explicit
                }
            }),
            expr: novarocks_sql_parser::ast::AstBox::new(value),
            target: target.clone(),
            decimal_overflow_policy: policy,
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(target, true),
    }
}

#[test]
fn throwing_rank_residual_preserves_complete_window_input() {
    use novarocks_scalar_types::DecimalOverflowPolicy as Policy;
    for policy in [Policy::OutputNull, Policy::ReportError] {
        let rank = ColumnId::new_for_test(1);
        let partition = ColumnId::new_for_test(2);
        let amount = ColumnId::new_for_test(3);
        let mut arena = ScalarArena::new();
        let sort = make_sort_opt(&mut arena, partition);
        let spec = make_window_spec_opt(&mut arena, "row_number", rank, partition);
        let window = window_opt(
            sort,
            vec![spec],
            vec![
                output_col(partition, "p"),
                output_col(amount, "amount"),
                output_col(rank, "rn"),
            ],
        );
        // A finite rank bound must not hide a CAST overflow on a later row.
        let checked = TypedExpr {
            kind: ExprKind::IsNull {
                expr: novarocks_sql_parser::ast::AstBox::new(decimal_cast_typed(
                    col_typed(amount),
                    policy,
                )),
                negated: true,
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        };
        let predicate = binop_typed(
            le_typed(col_typed(rank), 1),
            crate::common::BooleanOp::And,
            checked,
        );
        let plan = filter_opt(&mut arena, window, predicate);
        let original_sort = &plan.children[0].children[0];
        let Operator::LogicalSort(original_sort) = &original_sort.op else {
            panic!("Sort expected")
        };
        assert_eq!(original_sort.partition_limit, None);
        let mut ctx = make_ctx(arena);
        let rule = RankingWindowPredicatePushdownRule;
        assert!(rule.matches(&plan, &ctx));
        let result = rule.apply(plan, &mut ctx).unwrap();
        if policy == Policy::ReportError {
            assert!(matches!(result, RewriteResult::Unchanged));
        } else {
            assert_eq!(extract_sort_from_changed(result).partition_limit, Some(1));
        }
    }
}

#[test]
fn throwing_intermediate_project_preserves_complete_window_input() {
    use novarocks_scalar_types::DecimalOverflowPolicy as Policy;
    for policy in [Policy::OutputNull, Policy::ReportError] {
        let rank = ColumnId::new_for_test(1);
        let partition = ColumnId::new_for_test(2);
        let amount = ColumnId::new_for_test(3);
        let rank_alias = ColumnId::new_for_test(4);
        let checked_alias = ColumnId::new_for_test(5);
        let mut arena = ScalarArena::new();
        let sort = make_sort_opt(&mut arena, partition);
        let spec = make_window_spec_opt(&mut arena, "row_number", rank, partition);
        let window = window_opt(
            sort,
            vec![spec],
            vec![
                output_col(partition, "p"),
                output_col(amount, "amount"),
                output_col(rank, "rn"),
            ],
        );
        let project = project_opt(
            &mut arena,
            window,
            vec![
                (col_typed(rank), rank_alias),
                (decimal_cast_typed(col_typed(amount), policy), checked_alias),
            ],
        );
        let plan = filter_opt(&mut arena, project, le_typed(col_typed(rank_alias), 1));
        let mut ctx = make_ctx(arena);
        let rule = RankingWindowPredicatePushdownRule;
        assert!(rule.matches(&plan, &ctx));
        let result = rule.apply(plan, &mut ctx).unwrap();
        if policy == Policy::ReportError {
            assert!(matches!(result, RewriteResult::Unchanged));
        } else {
            assert_eq!(extract_sort_from_changed(result).partition_limit, Some(1));
        }
    }
}

#[test]
fn pure_rank_bound_still_pushes_partition_limit() {
    let mut arena = ScalarArena::new();
    let plan = make_filter_window_sort_opt(
        &mut arena,
        "row_number",
        ColumnId::new_for_test(1),
        ColumnId::new_for_test(2),
        1,
    );
    let mut ctx = make_ctx(arena);
    let sort = extract_sort_from_changed(
        RankingWindowPredicatePushdownRule
            .apply(plan, &mut ctx)
            .unwrap(),
    );
    assert_eq!(sort.partition_limit, Some(1));
    assert_eq!(sort.topn_type, Some(crate::common::SqlTopNType::RowNumber));
}

#[test]
fn optimize_top_n_ranking_distinguishes_window_order_from_the_partition_prefix() {
    let partition = ColumnId(1);
    let rank = ColumnId(2);
    let dense = ColumnId(3);
    for enabled in [false, true] {
        for (ordered, grouped) in [(true, false), (false, false), (false, true)] {
            let mut arena = ScalarArena::new();
            let mut sort = make_sort_opt(&mut arena, partition);
            let mut calls = vec![make_window_spec_opt(&mut arena, "rank", rank, partition)];
            let mut outputs = vec![output_col(rank, "rank")];
            if grouped {
                calls.push(make_window_spec_opt(
                    &mut arena,
                    "dense_rank",
                    dense,
                    partition,
                ));
                outputs.push(output_col(dense, "dense_rank"));
            }
            if !ordered {
                let Operator::LogicalSort(sort) = &mut sort.op else {
                    unreachable!()
                };
                sort.items.truncate(1);
                for call in &mut calls {
                    call.order_by.clear();
                }
            }
            let window = window_opt(sort, calls, outputs);
            let filter = filter_opt(&mut arena, window, le_typed(col_typed(rank), 2));
            let mut ctx = make_ctx_with_settings(
                arena,
                SessionOptimizerSettings {
                    optimize_top_n_ranking: Some(enabled),
                    ..Default::default()
                },
            );
            let rewritten = RankingWindowPredicatePushdownRule
                .apply(filter, &mut ctx)
                .unwrap();
            if ordered && !enabled {
                assert!(matches!(rewritten, RewriteResult::Unchanged));
            } else {
                let sort = extract_sort_from_changed(rewritten);
                assert_eq!(sort.partition_limit, Some(2));
                assert_eq!(sort.topn_type, Some(crate::common::SqlTopNType::Rank));
            }
        }
    }
}

#[test]
fn unordered_counter_needs_no_sort_and_checks_the_complete_surviving_group() {
    let partition = ColumnId(1);
    let result = ColumnId(2);
    let alias = ColumnId(3);
    let other = ColumnId(4);
    for keep_lag in [false, true] {
        let mut arena = ScalarArena::new();
        let mut row = make_window_spec_opt(&mut arena, "row_number", result, partition);
        row.order_by.clear();
        row.binding = crate::binding::SqlFunctionBinding::from_test(
            sql_catalog![Window]
                .resolve_window_binding(
                    "row_number",
                    &[],
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        let mut calls = vec![row];
        let mut outputs = vec![output_col(result, "rn"), output_col(partition, "p")];
        if keep_lag {
            let mut lag = make_window_spec_opt(&mut arena, "lag", other, partition);
            lag.order_by.clear();
            calls.push(lag);
            outputs.push(output_col(other, "previous"));
        }
        let input = window_opt(empty_values_opt(), calls, outputs);
        let projected = project_opt(&mut arena, input, vec![(col_typed(result), alias)]);
        let filter = filter_opt(&mut arena, projected, le_typed(col_typed(alias), 3));
        let mut context = make_ctx(arena);
        let rule = RankingWindowPredicatePushdownRule;
        assert_eq!(rule.matches(&filter, &context), !keep_lag);
        let rewritten = rule.apply(filter, &mut context).unwrap();
        if keep_lag {
            assert!(matches!(rewritten, RewriteResult::Unchanged));
            continue;
        }
        let RewriteResult::Changed(filter) = rewritten else {
            panic!("expected a bounded counter");
        };
        assert!(matches!(filter.op, Operator::LogicalFilter(_)));
        let project = &filter.children[0];
        assert!(matches!(project.op, Operator::LogicalProject(_)));
        let Operator::LogicalWindow(window) = &project.children[0].op else {
            panic!("expected the original window");
        };
        assert_eq!(
            window.planning.row_number_limit,
            std::num::NonZeroU64::new(3)
        );
        assert_eq!(window.output_columns[0].column_id, result);
        assert_eq!(window.output_columns[1].column_id, partition);
    }
}
