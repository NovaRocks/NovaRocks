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

use super::super::*;
use crate::analysis::{OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::planner::optimizer_bridge::scalar::intern_window_exprs;
use crate::planner::payload::WindowExpr;
use arrow::datatypes::DataType;

fn window_output_id(name: &str) -> ColumnId {
    let id = match name {
        "w1" => 1001,
        "w2" => 1002,
        "w3" => 1003,
        "w" => 1004,
        other => panic!("unexpected window fixture name {other}"),
    };
    ColumnId::new_for_test(id)
}

fn mk_window_expr(name: &str, partition: Vec<TypedExpr>) -> WindowExpr {
    WindowExpr {
        name: name.into(),
        args: vec![],
        distinct: false,
        binding: crate::analysis::test_window_binding(name, &[], DataType::Int64, true),
        function_order_by: vec![],
        aggregate_binding: None,
        partition_by: partition,
        order_by: vec![],
        window_frame: None,
        result_type: DataType::Int64,
        output_name: name.into(),
        output_column_id: window_output_id(name),
        ignore_nulls: false,
    }
}

fn window_output_column(name: &str) -> OutputColumn {
    OutputColumn {
        column_id: window_output_id(name),
        name: name.into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

#[test]
fn window_to_physical_skips_sort_when_empty_signature() {
    let mut memo = Memo::new();

    let values_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    };
    let child_group = memo.new_group(values_mexpr);

    // Single window with no partition and no order => single group, no sort.
    let window_exprs = intern_window_exprs(
        &mut memo.scalars,
        &[mk_window_expr("w1", vec![])],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let logical_window_mexpr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalWindow(WindowOp {
            planning: Default::default(),
            owns_sort: false,
            window_exprs,
            output_columns: vec![window_output_column("w1")],
        }),
        children: vec![child_group],
    };

    let rule = WindowToPhysical;
    let out = rule
        .apply(
            &logical_window_mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1);
    let terminal = &out[0];
    match &terminal.op {
        Operator::PhysicalWindow(p) => {
            assert_eq!(
                p.window_exprs.len(),
                1,
                "should have exactly one window expr"
            );
        }
        other => panic!("expected PhysicalWindow, got {:?}", other),
    }
    // Single-group path with empty signature: child is the original child_group,
    // no PhysicalSort inserted.
    assert_eq!(
        terminal.children,
        vec![child_group],
        "no sort should be inserted for empty signature"
    );
}
