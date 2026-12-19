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

use arrow::datatypes::DataType;

use super::*;
use crate::analysis::{ExprKind, LiteralValue, OutputColumn, ProjectItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::planner::logical::LogicalPlanKind;
use crate::planner::payload::{PlanFilterNode, PlanProjectNode, PlanScanNode};
use crate::planner::table::TableDef;

const INNER_K: ColumnId = ColumnId(1);
const OUTER_K: ColumnId = ColumnId(2);
const CONST_ONE: ColumnId = ColumnId(3);
const MISSING_INNER: ColumnId = ColumnId(4);

fn scan() -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::scan(PlanScanNode {
            database: "default".to_string(),
            table: TableDef {
                name: "t".to_string(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            columns: vec![OutputColumn {
                column_id: INNER_K,
                name: "k".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

                is_internal: false,
            }],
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

fn typed_col_ref(id: ColumnId, name: &str, data_type: DataType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: name.to_string(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(data_type, false),
    }
}

fn predicate() -> TypedExpr {
    crate::common::binary_operator::test_operator(
        crate::common::BinOp::Eq,
        col_ref(INNER_K, "k"),
        col_ref(OUTER_K, "k"),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn typed_inner_left_predicate(inner_type: DataType, outer_type: DataType) -> TypedExpr {
    crate::common::binary_operator::test_operator(
        crate::common::BinOp::Eq,
        typed_col_ref(INNER_K, "k", inner_type),
        typed_col_ref(OUTER_K, "k", outer_type),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn missing_inner_predicate() -> TypedExpr {
    crate::common::binary_operator::test_operator(
        crate::common::BinOp::Eq,
        col_ref(MISSING_INNER, "missing_k"),
        col_ref(OUTER_K, "k"),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    )
}

fn project(input: LogicalPlanNode) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items: vec![ProjectItem {
                expr: col_ref(INNER_K, "k"),
                output_name: "k".to_string(),
                output_column_id: INNER_K,
            }],
            output_qualifier: None,
        }),
        vec![input],
        None,
    )
}

fn project_literal(input: LogicalPlanNode) -> LogicalPlanNode {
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
        vec![input],
        None,
    )
}

fn filter(input: LogicalPlanNode) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: predicate(),
        }),
        vec![input],
        None,
    )
}

fn filter_missing_inner(input: LogicalPlanNode) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode {
            predicate: missing_inner_predicate(),
        }),
        vec![input],
        None,
    )
}

fn filter_with_predicate(input: LogicalPlanNode, predicate: TypedExpr) -> LogicalPlanNode {
    LogicalPlanNode::new(
        LogicalPlanKind::Filter(PlanFilterNode { predicate }),
        vec![input],
        None,
    )
}

#[test]
fn lift_project_filter_returns_rel_and_pred() {
    let lifted =
        lift_correlated_inner(project(filter(scan())), &[OUTER_K]).expect("inner must lift");

    assert!(lifted.on_predicate.is_some());
    let LogicalPlanKind::Project(_) = &lifted.right.kind else {
        panic!("expected project");
    };
    assert!(matches!(
        &lifted.right.unary_input().kind,
        LogicalPlanKind::Scan(_)
    ));
}

#[test]
fn lift_project_filter_adds_missing_inner_predicate_columns() {
    let lifted = lift_correlated_inner(project_literal(filter(scan())), &[OUTER_K])
        .expect("inner must lift");

    let LogicalPlanKind::Project(project) = &lifted.right.kind else {
        panic!("expected project");
    };
    assert!(
        project
            .items
            .iter()
            .any(|item| item.output_column_id == INNER_K),
        "lifted right project must expose INNER_K for the join ON"
    );
}

#[test]
fn lift_project_scan_returns_none() {
    assert!(lift_correlated_inner(project(scan()), &[OUTER_K]).is_none());
}

#[test]
fn lift_bare_filter() {
    let lifted = lift_correlated_inner(filter(scan()), &[OUTER_K]).expect("inner must lift");

    assert!(lifted.on_predicate.is_some());
    assert!(matches!(&lifted.right.kind, LogicalPlanKind::Scan(_)));
}

#[test]
fn lift_preserves_selected_correlation_order_and_cast() {
    let lifted = lift_correlated_inner(
        filter_with_predicate(
            scan(),
            typed_inner_left_predicate(DataType::Int32, DataType::Int64),
        ),
        &[OUTER_K],
    )
    .expect("inner must lift");
    let predicate = lifted.on_predicate.expect("lifted predicate");
    let Some((crate::common::BinOp::Eq, [left, right])) =
        crate::common::binary_operator::typed_comparison(&predicate)
    else {
        panic!("expected selected equality, got: {predicate:?}");
    };
    let ExprKind::Cast { expr, target, .. } = &left.kind else {
        panic!("expected original inner key cast, got: {left:?}");
    };
    assert_eq!(target, &DataType::Int64);
    assert_column_ref(expr, INNER_K);
    assert_column_ref(right, OUTER_K);
}

#[test]
fn lift_bare_filter_missing_inner_ref_returns_none() {
    assert!(lift_correlated_inner(filter_missing_inner(scan()), &[OUTER_K]).is_none());
}

#[test]
fn lift_scan_returns_none() {
    assert!(lift_correlated_inner(scan(), &[OUTER_K]).is_none());
}

fn assert_column_ref(expr: &TypedExpr, expected: ColumnId) {
    let ExprKind::ColumnRef { column_id, .. } = &expr.kind else {
        panic!("expected ColumnRef, got: {expr:?}");
    };
    assert_eq!(*column_id, expected);
}
