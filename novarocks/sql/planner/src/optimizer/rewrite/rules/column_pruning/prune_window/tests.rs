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

//! Check which window expressions survive column pruning.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ScalarWindowSpec, ScanOp, WindowOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use crate::planner::table::TableDef;
use arrow::datatypes::DataType;
use novarocks_catalog_types::schema::ColumnDef;
use std::collections::HashSet;

fn ctx() -> RewriteContext<'static> {
    RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
}

fn make_output_column(id: ColumnId, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: id,
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn make_window_spec(output_column_id: ColumnId, name: &str) -> ScalarWindowSpec {
    ScalarWindowSpec {
        output_column_id,
        name: name.to_string(),
        args: vec![],
        distinct: false,
        binding: crate::analysis::test_window_binding(name, &[], DataType::Int64, false),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: vec![],
        order_by: vec![],
        window_frame: None,
        ignore_nulls: false,
    }
}

fn dummy_input_with_columns(columns: Vec<OutputColumn>) -> OptExpr {
    let table = TableDef {
        name: "t".to_string(),
        columns: columns
            .iter()
            .map(|column| ColumnDef {
                name: column.name.clone(),
                data_type: column.value_type.data_type().clone(),
                nullable: column.value_type.nullable(),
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
        alias: None,
        stats_ref: None,
        columns,
        predicates: vec![],
        required_columns: None,
        mv_rewritten_from: None,
    }))
}

#[test]
fn prune_window_keeps_required_window_expr_and_drops_unrequired_expr() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_rn1 = ColumnId::new_for_test(101);
    let id_rn2 = ColumnId::new_for_test(102);
    let mut needed = HashSet::new();
    needed.insert(id_a);
    needed.insert(id_rn1);

    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![
                make_window_spec(id_rn1, "row_number"),
                make_window_spec(id_rn2, "rank"),
            ],
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_b, "b"),
                make_output_column(id_rn1, "rn1"),
                make_output_column(id_rn2, "rn2"),
            ],
        }),
        vec![dummy_input_with_columns(vec![
            make_output_column(id_a, "a"),
            make_output_column(id_b, "b"),
        ])],
    );
    expr.required_output_columns = Some(needed);

    let rule = PruneWindowColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();
    let RewriteResult::Changed(changed) = result else {
        panic!("expected PruneWindowColumns to change the Window node");
    };
    let Operator::LogicalWindow(window) = changed.op else {
        panic!("expected the changed node to remain LogicalWindow");
    };

    assert_eq!(window.window_exprs.len(), 1);
    assert_eq!(window.window_exprs[0].output_column_id, id_rn1);
    let output_ids: Vec<_> = window.output_columns.iter().map(|c| c.column_id).collect();
    assert_eq!(output_ids, vec![id_a, id_rn1]);
}

#[test]
fn prune_window_eliminates_node_when_no_window_expr_is_required() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_rn = ColumnId::new_for_test(101);
    let mut needed = HashSet::new();
    needed.insert(id_a);

    let input = dummy_input_with_columns(vec![
        make_output_column(id_a, "a"),
        make_output_column(id_b, "b"),
    ]);
    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(id_rn, "row_number")],
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_b, "b"),
                make_output_column(id_rn, "rn"),
            ],
        }),
        vec![input],
    );
    expr.required_output_columns = Some(needed);

    let result = PruneWindowColumns.apply(expr, &mut ctx()).unwrap();
    let RewriteResult::Changed(changed) = result else {
        panic!("expected the Window node to be eliminated");
    };
    assert!(
        !matches!(changed.op, Operator::LogicalWindow(_)),
        "Window must be removed when no window output is required"
    );
    let Operator::LogicalScan(scan) = changed.op else {
        panic!("expected the replacement to be the child scan");
    };
    let scan_output_ids: Vec<_> = scan.columns.iter().map(|c| c.column_id).collect();
    assert_eq!(scan_output_ids, vec![id_a, id_b]);
    let mut child_needed = HashSet::new();
    child_needed.insert(id_a);
    assert_eq!(changed.required_output_columns, Some(child_needed));
}

#[test]
fn prune_window_errors_when_required_id_is_not_produced_by_window() {
    let id_a = ColumnId::new_for_test(1);
    let id_rn = ColumnId::new_for_test(101);
    let id_missing = ColumnId::new_for_test(999);
    let mut needed = HashSet::new();
    needed.insert(id_missing);

    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(id_rn, "row_number")],
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_rn, "rn"),
            ],
        }),
        vec![dummy_input_with_columns(vec![make_output_column(
            id_a, "a",
        )])],
    );
    expr.required_output_columns = Some(needed);

    let err = PruneWindowColumns.apply(expr, &mut ctx()).unwrap_err();
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("required window output column id 999 is not produced by WindowOp"));
}

#[test]
fn prune_window_errors_when_required_child_id_is_missing_from_window_outputs() {
    let id_a = ColumnId::new_for_test(1);
    let id_rn = ColumnId::new_for_test(101);
    let mut needed = HashSet::new();
    needed.insert(id_a);
    needed.insert(id_rn);

    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(id_rn, "row_number")],
            output_columns: vec![make_output_column(id_rn, "rn")],
        }),
        vec![dummy_input_with_columns(vec![make_output_column(
            id_a, "a",
        )])],
    );
    expr.required_output_columns = Some(needed);

    let err = PruneWindowColumns.apply(expr, &mut ctx()).unwrap_err();
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("required window output column id 1 is missing from retained WindowOp"));
}

#[test]
fn prune_window_errors_when_expr_id_is_unset() {
    let id_a = ColumnId::new_for_test(1);
    let mut needed = HashSet::new();
    needed.insert(id_a);
    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(ColumnId::UNSET, "row_number")],
            output_columns: vec![make_output_column(id_a, "a")],
        }),
        vec![dummy_input_with_columns(vec![make_output_column(
            id_a, "a",
        )])],
    );
    expr.required_output_columns = Some(needed);

    let err = PruneWindowColumns.apply(expr, &mut ctx()).unwrap_err();
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("PruneWindowColumns found UNSET window output_column_id"));
}

#[test]
fn prune_window_errors_when_expr_id_is_missing_from_output_columns() {
    let id_a = ColumnId::new_for_test(1);
    let id_rn = ColumnId::new_for_test(101);
    let mut needed = HashSet::new();
    needed.insert(id_rn);
    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(id_rn, "row_number")],
            output_columns: vec![make_output_column(id_a, "a")],
        }),
        vec![dummy_input_with_columns(vec![make_output_column(
            id_a, "a",
        )])],
    );
    expr.required_output_columns = Some(needed);

    let err = PruneWindowColumns.apply(expr, &mut ctx()).unwrap_err();
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("window output column id 101 missing from WindowOp.output_columns"));
}

#[test]
fn prune_window_errors_when_window_expr_ids_are_duplicate() {
    let id_rn = ColumnId::new_for_test(101);
    let mut needed = HashSet::new();
    needed.insert(id_rn);
    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![
                make_window_spec(id_rn, "row_number"),
                make_window_spec(id_rn, "rank"),
            ],
            output_columns: vec![make_output_column(id_rn, "rn")],
        }),
        vec![dummy_input_with_columns(vec![])],
    );
    expr.required_output_columns = Some(needed);

    let err = PruneWindowColumns.apply(expr, &mut ctx()).unwrap_err();
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("duplicate window output column id 101"));
}

#[test]
fn prune_window_errors_when_output_columns_have_duplicate_window_id() {
    let id_rn = ColumnId::new_for_test(101);
    let mut needed = HashSet::new();
    needed.insert(id_rn);
    let mut expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(id_rn, "row_number")],
            output_columns: vec![
                make_output_column(id_rn, "rn_a"),
                make_output_column(id_rn, "rn_b"),
            ],
        }),
        vec![dummy_input_with_columns(vec![])],
    );
    expr.required_output_columns = Some(needed);

    let err = PruneWindowColumns.apply(expr, &mut ctx()).unwrap_err();
    let SqlCompileError::Compilation(err) = err else {
        panic!("expected an ordinary rewrite error");
    };

    assert!(err.contains("duplicate window output column id 101"));
}

#[test]
fn prune_window_noop_when_required_output_columns_is_none() {
    let id_a = ColumnId::new_for_test(1);
    let id_rn = ColumnId::new_for_test(101);

    let expr = OptExpr::new(
        Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs: vec![make_window_spec(id_rn, "row_number")],
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_rn, "rn"),
            ],
        }),
        vec![dummy_input_with_columns(vec![make_output_column(
            id_a, "a",
        )])],
    );
    // required_output_columns = None (default)

    let rule = PruneWindowColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must be no-op when required_output_columns is None"
    );
}
