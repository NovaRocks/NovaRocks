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
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::memo::{LogicalProperties, MExpr, Memo};
use crate::optimizer::operator::ValuesOp;
use arrow::datatypes::DataType;

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn values_group_with_outputs(memo: &mut Memo, columns: Vec<OutputColumn>) -> usize {
    let id = memo.next_expr_id();
    let group = memo.new_group(MExpr {
        id,
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: columns.clone(),
        }),
        children: vec![],
    });
    memo.groups[group].logical_props = Some(LogicalProperties::new(columns, 0.0));
    group
}

#[test]
fn union_to_physical_refreshes_child_outputs_from_child_groups() {
    let mut memo = Memo::new();
    let left_current = output_column(101, "total");
    let right_current = output_column(201, "total");
    let left_group = values_group_with_outputs(&mut memo, vec![left_current.clone()]);
    let right_group = values_group_with_outputs(&mut memo, vec![right_current.clone()]);

    let logical = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalUnion(UnionOp {
            all: true,
            output_columns: vec![output_column(301, "total")],
            child_output_columns: vec![
                vec![output_column(11, "total")],
                vec![output_column(21, "total")],
            ],
        }),
        children: vec![left_group, right_group],
    };

    let out = UnionToPhysical
        .apply(
            &logical,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let Operator::PhysicalUnion(union) = &out[0].op else {
        panic!("expected PhysicalUnion");
    };
    assert_eq!(union.child_output_columns.len(), 2);
    assert_eq!(union.child_output_columns[0].len(), 1);
    assert_eq!(union.child_output_columns[1].len(), 1);
    assert_eq!(
        union.child_output_columns[0][0].column_id,
        left_current.column_id
    );
    assert_eq!(union.child_output_columns[0][0].name, left_current.name);
    assert_eq!(
        union.child_output_columns[1][0].column_id,
        right_current.column_id
    );
    assert_eq!(union.child_output_columns[1][0].name, right_current.name);
}
