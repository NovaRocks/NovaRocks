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
use crate::optimizer::rewrite::tree_binder::bind_tree;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::logical::{LogicalApplyNode, LogicalJoinNode, LogicalPlanKind};
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use crate::planner::payload::{PlanFilterNode, PlanProjectNode, PlanScanNode};
use crate::planner::table::TableDef;

const OUTER_K: ColumnId = ColumnId(1);
const INNER_K: ColumnId = ColumnId(2);
const EXISTS_OUT: ColumnId = ColumnId(3);
const CONST_ONE: ColumnId = ColumnId(4);

fn ctx_with_arena() -> RewriteContext<'static> {
    let mut ctx = RewriteContext::for_query(Vec::<String>::new());
    ctx.set_scalar_arena(Rc::new(RefCell::new(ScalarArena::new())));
    ctx
}

fn to_opt_expr(plan: &LogicalPlanNode, ctx: &mut RewriteContext) -> OptExpr {
    to_optimizer_expr(plan, &mut ctx.scalar_arena().borrow_mut())
}

fn output_column(id: ColumnId, name: &str, data_type: DataType) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, false),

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

fn scan(table: &str, id: ColumnId) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: table_def(table),
            alias: None,
            columns: vec![output_column(id, "k", DataType::Int64)],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        vec![],
        None,
    )
}

fn col_ref(id: ColumnId, name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn bool_expr() -> TypedExpr {
    TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Bool(true)),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
    }
}

fn exists_output() -> OutputColumn {
    OutputColumn {
        column_id: EXISTS_OUT,
        name: "exists".to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),

        is_internal: true,
    }
}

fn correlation_predicate() -> TypedExpr {
    crate::common::binary_operator::test_operator(
        BinOp::Eq,
        col_ref(INNER_K, "k"),
        col_ref(OUTER_K, "k"),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn correlated_inner() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: col_ref(INNER_K, "k"),
                output_name: "k".to_string(),
                output_column_id: INNER_K,
            }],
            output_qualifier: None,
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: correlation_predicate(),
            }),
            vec![scan("inner", INNER_K)],
            None,
        )],
        None,
    )
}

fn correlated_select_one_inner() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: TypedExpr {
                    kind: ExprKind::Literal(LiteralValue::Int(1)),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                },
                output_name: "1".to_string(),
                output_column_id: CONST_ONE,
            }],
            output_qualifier: None,
        }),
        vec![LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode {
                predicate: correlation_predicate(),
            }),
            vec![scan("inner", INNER_K)],
            None,
        )],
        None,
    )
}

fn correlated_project_scan_inner() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: col_ref(INNER_K, "k"),
                output_name: "k".to_string(),
                output_column_id: INNER_K,
            }],
            output_qualifier: None,
        }),
        vec![scan("inner", INNER_K)],
        None,
    )
}

fn exists_apply(negated: bool, right: LogicalPlanNode, correlated: bool) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::apply(LogicalApplyNode {
            kind: ApplyKind::Exists { negated },
            subquery_expr: bool_expr(),
            output_column: exists_output(),
            inner_output_column_id: INNER_K,
            correlation_column_ids: if correlated { vec![OUTER_K] } else { vec![] },
            correlation_conjuncts: vec![],
            residual_predicate: None,
            need_check_max_rows: false,
            use_semi_anti: true,
            uncorrelated_outer_predicate_columns: HashSet::new(),
        }),
        vec![scan("outer", OUTER_K), right],
        None,
    )
}

fn rewrite(plan: LogicalPlanNode) -> LogicalPlanNode {
    let rule = ExistentialApplyToJoin;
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
    let rule = ExistentialApplyToJoin;
    let mut ctx = ctx_with_arena();
    let expr = to_opt_expr(&scan("outer", OUTER_K), &mut ctx);

    assert!(
        bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_none(),
        "ExistentialApplyToJoin pattern must only match Apply roots"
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

fn assert_correlation_condition(condition: &TypedExpr) {
    let Some((BinOp::Eq, [left, right])) =
        crate::common::binary_operator::typed_comparison(condition)
    else {
        panic!("expected binary condition, got: {condition:?}");
    };
    // The arena normalizes commutative Eq by ScalarId order, so the
    // left/right assignment is an implementation detail rather than a
    // semantic guarantee. Assert that the two expected column ids appear
    // somewhere in the condition, regardless of which side is "left".
    let left_id = match &left.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        other => panic!("expected column ref on left, got: {other:?}"),
    };
    let right_id = match &right.kind {
        ExprKind::ColumnRef { column_id, .. } => *column_id,
        other => panic!("expected column ref on right, got: {other:?}"),
    };
    let pair = (left_id, right_id);
    assert!(
        pair == (OUTER_K, INNER_K) || pair == (INNER_K, OUTER_K),
        "expected correlation condition to reference OUTER_K and INNER_K; got {pair:?}"
    );
}

fn assert_true_condition(condition: &TypedExpr) {
    assert!(matches!(
        condition.kind,
        ExprKind::Literal(LiteralValue::Bool(true))
    ));
    assert_eq!(condition.value_type.data_type().clone(), DataType::Boolean);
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
fn exists_correlated_emits_left_semi() {
    let plan = rewrite(exists_apply(false, correlated_inner(), true));
    let join = assert_join(&plan, JoinKind::LeftSemi);

    assert_correlation_condition(join.condition.as_ref().unwrap());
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
fn exists_correlated_select_one_exposes_inner_key_for_join_on() {
    let plan = rewrite(exists_apply(false, correlated_select_one_inner(), true));
    let join = assert_join(&plan, JoinKind::LeftSemi);

    assert_correlation_condition(join.condition.as_ref().unwrap());
    assert!(
        project_outputs_column(plan.right(), INNER_K),
        "right child must expose INNER_K referenced by the join ON"
    );
}

#[test]
fn exists_correlated_project_scan_returns_unchanged() {
    let rule = ExistentialApplyToJoin;
    let mut ctx = ctx_with_arena();
    let plan = exists_apply(false, correlated_project_scan_inner(), true);
    let expr = to_opt_expr(&plan, &mut ctx);

    let result = rule.apply(expr, &mut ctx).expect("rewrite must not error");

    assert!(matches!(result, RewriteResult::Unchanged));
}

#[test]
fn not_exists_correlated_emits_left_anti() {
    let plan = rewrite(exists_apply(true, correlated_inner(), true));
    let join = assert_join(&plan, JoinKind::LeftAnti);

    assert_correlation_condition(join.condition.as_ref().unwrap());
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
fn exists_uncorrelated_emits_left_semi_on_true() {
    let plan = rewrite(exists_apply(false, scan("inner", INNER_K), false));
    let join = assert_join(&plan, JoinKind::LeftSemi);

    assert_true_condition(join.condition.as_ref().unwrap());
    assert!(matches!(&plan.right().kind, LogicalPlanKind::Scan(_)));
}

#[test]
fn not_exists_uncorrelated_emits_left_anti_on_true() {
    let plan = rewrite(exists_apply(true, scan("inner", INNER_K), false));
    let join = assert_join(&plan, JoinKind::LeftAnti);

    assert_true_condition(join.condition.as_ref().unwrap());
    assert!(matches!(&plan.right().kind, LogicalPlanKind::Scan(_)));
}
