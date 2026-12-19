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

//! Inspect correlation and apply nodes before physical planning.

use crate::planner::logical::*;

use std::cell::RefCell;
use std::collections::HashSet;
use std::rc::Rc;

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{
    BinOp, ExprKind, JoinKind, LiteralValue, OutputColumn, ProjectItem, TypedExpr,
};
use crate::column_id::ColumnId;
use crate::common::ApplyKind;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rules::subquery::bridge::opt_expr_to_plan;
use crate::optimizer::rewrite::rules::utils::split_and;
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{LogicalApplyNode, LogicalJoinNode, LogicalPlanKind};
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use crate::planner::payload::{PlanFilterNode, PlanProjectNode, PlanScanNode};
use crate::planner::table::TableDef;

const OUTER_A: ColumnId = ColumnId(1);
const OUTER_K: ColumnId = ColumnId(2);
const INNER_B: ColumnId = ColumnId(3);
const INNER_K: ColumnId = ColumnId(4);
const IN_OUT: ColumnId = ColumnId(5);

fn ctx_with_arena() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_function_catalog(sql_catalog![Value].snapshot());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    ctx
}

fn to_opt_expr(plan: &LogicalPlanNode, ctx: &mut RewriteContext) -> OptExpr {
    to_optimizer_expr(plan, &mut ctx.scalar_arena().borrow_mut())
}

fn output_column(id: ColumnId, name: &str, nullable: bool) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, nullable),

        is_internal: false,
    }
}

fn table_def(name: &str) -> TableDef {
    TableDef {
        name: name.to_string(),
        columns: vec![],
        iceberg_row_lineage_metadata_columns: vec![],
        source: crate::compiler::mv_rewrite::test_scan_source(
            crate::planner::table::SqlScanKind::ConnectorRead,
        ),
    }
}

fn scan(table: &str, columns: Vec<OutputColumn>) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: table_def(table),
            alias: None,
            columns,
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

fn outer_scan(outer_a_nullable: bool) -> LogicalPlanNode {
    scan(
        "outer",
        vec![
            output_column(OUTER_A, "a", outer_a_nullable),
            output_column(OUTER_K, "k", false),
        ],
    )
}

fn inner_scan(inner_b_nullable: bool, inner_k_nullable: bool) -> LogicalPlanNode {
    scan(
        "inner",
        vec![
            output_column(INNER_B, "b", inner_b_nullable),
            output_column(INNER_K, "k", inner_k_nullable),
        ],
    )
}

fn col_ref(id: ColumnId, name: &str, nullable: bool) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, nullable),
    }
}

fn bool_output() -> OutputColumn {
    OutputColumn {
        column_id: IN_OUT,
        name: "in_result".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, true),

        is_internal: true,
    }
}

fn correlation_predicate(nullable: bool) -> TypedExpr {
    crate::common::binary_operator::test_predicate(
        novarocks_scalar_types::OperatorFunction::Equal,
        vec![
            col_ref(INNER_K, "k", nullable),
            col_ref(OUTER_K, "k", false),
        ],
    )
}

fn projected_correlated_inner(
    inner_b_nullable: bool,
    inner_k_nullable: bool,
    predicate_nullable: bool,
    include_inner_k_projection: bool,
) -> LogicalPlanNode {
    let mut items = vec![ProjectItem {
        expr: col_ref(INNER_B, "b", inner_b_nullable),
        output_name: "b".to_string(),
        output_column_id: INNER_B,
    }];
    if include_inner_k_projection {
        items.push(ProjectItem {
            expr: col_ref(INNER_K, "k", inner_k_nullable),
            output_name: "k".to_string(),
            output_column_id: INNER_K,
        });
    }

    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: correlation_predicate(predicate_nullable),
            }),
            vec![inner_scan(inner_b_nullable, inner_k_nullable)],
            None,
        )],
        None,
    )
}

fn in_apply(
    negated: bool,
    outer_a_nullable: bool,
    right: LogicalPlanNode,
    correlated: bool,
) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::In { negated },
            subquery_expr: col_ref(OUTER_A, "a", outer_a_nullable),
            output_column: bool_output(),
            inner_output_column_id: INNER_B,
            correlation_column_ids: if correlated { vec![OUTER_K] } else { vec![] },
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: false,
            use_semi_anti: true,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![outer_scan(outer_a_nullable), right],
        None,
    )
}

fn set_inner_output_column_id(plan: &mut LogicalPlanNode, inner_output_column_id: ColumnId) {
    let LogicalPlanKind::Apply(apply) = &mut plan.kind else {
        panic!("expected Apply plan, got: {plan:?}");
    };
    apply.inner_output_column_id = inner_output_column_id;
}

fn set_use_semi_anti(plan: &mut LogicalPlanNode, use_semi_anti: bool) {
    let LogicalPlanKind::Apply(apply) = &mut plan.kind else {
        panic!("expected Apply plan, got: {plan:?}");
    };
    apply.use_semi_anti = use_semi_anti;
}

fn rewrite(plan: LogicalPlanNode) -> LogicalPlanNode {
    let rule = QuantifiedApplyToJoin;
    let mut ctx = ctx_with_arena();
    let expr = to_opt_expr(&plan, &mut ctx);
    assert!(rule.matches(&expr, &ctx));
    match rule.apply(expr, &mut ctx).expect("rewrite must not error") {
        RewriteResult::Changed(new_expr) => {
            opt_expr_to_plan(&new_expr, &ctx.scalar_arena().borrow())
        }
        other => panic!("expected Changed, got: {other:?}"),
    }
}

#[test]
fn pattern_rejects_non_apply_structure() {
    let rule = QuantifiedApplyToJoin;
    let mut ctx = ctx_with_arena();
    let expr = to_opt_expr(
        &scan("outer", vec![output_column(OUTER_K, "k", false)]),
        &mut ctx,
    );

    assert!(
        bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none(),
        "QuantifiedApplyToJoin pattern must only match Apply roots"
    );
}

fn assert_join(plan: &LogicalPlanNode, expected_kind: JoinKind) -> &LogicalJoinNode {
    assert!(
        !contains_apply(plan),
        "result must not contain Apply: {plan:?}"
    );
    let LogicalPlanKind::Join(join) = &plan.kind else {
        panic!("expected Join, got: {plan:?}");
    };
    assert_eq!(join.join_type, expected_kind);
    assert!(join.condition.is_some(), "join condition must exist");
    join
}

fn assert_eq_condition(condition: &TypedExpr, expected_a: ColumnId, expected_b: ColumnId) {
    let Some((novarocks_scalar_types::OperatorFunction::Equal, [left, right])) =
        crate::common::binary_operator::typed_operands(condition)
    else {
        panic!("expected installed Eq condition, got: {condition:?}");
    };
    let left_id = match &left.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        other => panic!("expected column ref on left, got: {other:?}"),
    };
    let right_id = match &right.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        other => panic!("expected column ref on right, got: {other:?}"),
    };
    let pair = (left_id, right_id);
    assert_eq!(pair, (expected_a, expected_b));
}

/// Recognize the original comparison and both relation columns.
fn eq_condition_has_pair(condition: &TypedExpr, a: ColumnId, b: ColumnId) -> bool {
    let Some((BinOp::Eq, [left, right])) =
        crate::common::binary_operator::typed_comparison(condition)
    else {
        return false;
    };
    let left_id = match &left.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        _ => return false,
    };
    let right_id = match &right.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        _ => return false,
    };
    let pair = (left_id, right_id);
    pair == (a, b) || pair == (b, a)
}

fn assert_coalesce_false(condition: &TypedExpr, expected_left: ColumnId, expected_right: ColumnId) {
    let ExprKind::FunctionCall {
        name,
        args,
        distinct,
        ..
    } = &condition.kind
    else {
        panic!("expected coalesce predicate, got: {condition:?}");
    };
    assert_eq!(name, "coalesce");
    assert!(!distinct);
    assert_eq!(args.len(), 2);
    assert_eq_condition(&args[0], expected_left, expected_right);
    assert!(matches!(
        args[1].kind,
        ExprKind::Literal(LiteralValue::Bool(false))
    ));
    assert!(!condition.value_type.nullable());
}

fn contains_apply(plan: &LogicalPlanNode) -> bool {
    match &plan.kind {
        LogicalPlanKind::Apply(_) => true,
        LogicalPlanKind::Filter(_) | LogicalPlanKind::Project(_) => {
            contains_apply(plan.unary_input())
        }
        LogicalPlanKind::Join(_) => contains_apply(plan.left()) || contains_apply(plan.right()),
        _ => false,
    }
}

fn project_outputs_column(plan: &LogicalPlanNode, expected: ColumnId) -> bool {
    let LogicalPlanKind::Project(project) = &plan.kind else {
        return false;
    };
    project
        .items
        .iter()
        .any(|item| item.output_column_id == expected)
}

#[test]
fn in_uncorrelated_emits_left_semi() {
    let plan = rewrite(in_apply(false, false, inner_scan(false, false), false));
    let join = assert_join(&plan, JoinKind::LeftSemi);

    assert_eq_condition(join.condition.as_ref().unwrap(), OUTER_A, INNER_B);
    assert!(matches!(&plan.right().kind, LogicalPlanKind::Scan(_)));
}

#[test]
fn not_in_nullable_emits_null_aware_left_anti() {
    let plan = rewrite(in_apply(true, false, inner_scan(true, false), false));
    let join = assert_join(&plan, JoinKind::NullAwareLeftAnti);

    assert_eq_condition(join.condition.as_ref().unwrap(), OUTER_A, INNER_B);
    assert!(matches!(&plan.right().kind, LogicalPlanKind::Scan(_)));
}

#[test]
fn not_in_lhs_nullable_emits_null_aware_left_anti() {
    let plan = rewrite(in_apply(true, true, inner_scan(false, false), false));
    let join = assert_join(&plan, JoinKind::NullAwareLeftAnti);

    assert_eq_condition(join.condition.as_ref().unwrap(), OUTER_A, INNER_B);
    assert!(matches!(&plan.right().kind, LogicalPlanKind::Scan(_)));
}

#[test]
fn not_in_non_nullable_downgrades_to_left_anti() {
    let plan = rewrite(in_apply(true, false, inner_scan(false, false), false));
    let join = assert_join(&plan, JoinKind::LeftAnti);

    assert_eq_condition(join.condition.as_ref().unwrap(), OUTER_A, INNER_B);
    assert!(matches!(&plan.right().kind, LogicalPlanKind::Scan(_)));
}

#[test]
fn in_correlated_emits_semi_with_lifted_on() {
    let plan = rewrite(in_apply(
        false,
        false,
        projected_correlated_inner(false, false, false, true),
        true,
    ));
    let join = assert_join(&plan, JoinKind::LeftSemi);
    let conjuncts = split_and(join.condition.as_ref().unwrap().clone());

    assert_eq!(conjuncts.len(), 2);
    // The arena normalizes AND by ScalarId order, so conjunct order may
    // differ from the original. Assert that each expected pair appears
    // somewhere in the conjunct list.
    let has_outer_a_inner_b = conjuncts
        .iter()
        .any(|c| eq_condition_has_pair(c, OUTER_A, INNER_B));
    let has_outer_k_inner_k = conjuncts
        .iter()
        .any(|c| eq_condition_has_pair(c, OUTER_K, INNER_K));
    assert!(has_outer_a_inner_b, "expected OUTER_A=INNER_B conjunct");
    assert!(has_outer_k_inner_k, "expected OUTER_K=INNER_K conjunct");
    let right = plan.right();
    let LogicalPlanKind::Project(_project) = &right.kind else {
        panic!("expected Project right, got: {:?}", right);
    };
    assert!(matches!(
        &right.unary_input().kind,
        LogicalPlanKind::Scan(_)
    ));
}

#[test]
fn not_in_correlated_nullable_coalesces_lifted_pred() {
    let plan = rewrite(in_apply(
        true,
        false,
        projected_correlated_inner(true, true, true, true),
        true,
    ));
    let join = assert_join(&plan, JoinKind::NullAwareLeftAnti);
    let conjuncts = split_and(join.condition.as_ref().unwrap().clone());

    assert_eq!(conjuncts.len(), 2);
    // The arena normalizes AND by ScalarId order; find each expected conjunct
    // without relying on its position in the list.
    let outer_a_inner_b_idx = conjuncts
        .iter()
        .position(|c| eq_condition_has_pair(c, OUTER_A, INNER_B))
        .expect("expected OUTER_A=INNER_B conjunct");
    let coalesce_idx = if outer_a_inner_b_idx == 0 { 1 } else { 0 };
    assert_coalesce_false(&conjuncts[coalesce_idx], INNER_K, OUTER_K);
    let right = plan.right();
    let LogicalPlanKind::Project(_project) = &right.kind else {
        panic!("expected Project right, got: {:?}", right);
    };
    assert!(matches!(
        &right.unary_input().kind,
        LogicalPlanKind::Scan(_)
    ));
}

#[test]
fn in_correlated_project_exposes_lifted_predicate_inner_column() {
    let plan = rewrite(in_apply(
        false,
        false,
        projected_correlated_inner(false, false, false, false),
        true,
    ));
    let _join = assert_join(&plan, JoinKind::LeftSemi);

    assert!(
        project_outputs_column(plan.right(), INNER_K),
        "right child must expose INNER_K referenced by the join ON"
    );
}

#[test]
fn missing_inner_output_column_id_errors() {
    let rule = QuantifiedApplyToJoin;
    let mut ctx = ctx_with_arena();
    let mut plan = in_apply(false, false, inner_scan(false, false), false);
    let missing = ColumnId(999);
    set_inner_output_column_id(&mut plan, missing);
    let expr = to_opt_expr(&plan, &mut ctx);

    let err = rule
        .apply(expr, &mut ctx)
        .expect_err("missing inner output column id must error");
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("c999"), "unexpected error: {err}");
    assert!(err.contains("c3"), "unexpected error: {err}");
    assert!(err.contains("c4"), "unexpected error: {err}");
}

#[test]
fn use_semi_anti_false_is_not_rewritten() {
    let rule = QuantifiedApplyToJoin;
    let mut ctx = ctx_with_arena();
    let mut plan = in_apply(false, false, inner_scan(false, false), false);
    set_use_semi_anti(&mut plan, false);
    let expr = to_opt_expr(&plan, &mut ctx);

    assert!(
        !rule.matches(&expr, &ctx),
        "use_semi_anti=false must not match"
    );
    let result = rule.apply(expr, &mut ctx).expect("rewrite must not error");
    assert!(matches!(result, RewriteResult::Unchanged));
}
