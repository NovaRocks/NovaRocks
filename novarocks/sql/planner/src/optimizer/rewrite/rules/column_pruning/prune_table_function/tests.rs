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

//! Check that pruning leaves the table function node unchanged.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, TableFunctionOp, ValuesOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use arrow::datatypes::DataType;

fn ctx() -> RewriteContext<'static> {
    RewriteContext::new(
        RewriteConsumer::Query,
        crate::optimizer::options::SessionOptimizerSettings::default(),
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        crate::optimizer::rewrite::context::unbounded_rewrite_test_control(),
    )
}

#[test]
fn prune_table_function_is_always_unchanged() {
    let expr = OptExpr::new(
        Operator::LogicalTableFunction(TableFunctionOp {
            function_name: "generate_series".to_string(),
            args: vec![],
            binding: crate::optimizer::scalar::test_table_binding(
                &crate::optimizer::scalar::ScalarArena::new(),
                "generate_series",
                &[],
                &[novarocks_functions::FunctionValueType::new(
                    DataType::Int64,
                    false,
                )],
            ),
            output_columns: vec![OutputColumn {
                column_id: ColumnId::new_for_test(1),
                name: "v".to_string(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

                is_internal: false,
            }],
            alias: None,
            ordinality: None,
            is_left_join: false,
        }),
        vec![OptExpr::leaf(Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }))],
    );

    let rule = PruneTableFunctionColumns;

    // pattern gates the structural operator kind.
    assert!(
        crate::optimizer::rewrite::tree_binder::bind_tree(
            &rule.pattern(),
            &expr,
            crate::optimizer::test_optimizer_control()
        )
        .unwrap()
        .is_some()
    );

    // apply always returns Unchanged
    let result = rule.apply(expr, &mut ctx()).unwrap();
    assert!(
        matches!(result, RewriteResult::Unchanged),
        "PruneTableFunctionColumns must always return Unchanged"
    );
}
