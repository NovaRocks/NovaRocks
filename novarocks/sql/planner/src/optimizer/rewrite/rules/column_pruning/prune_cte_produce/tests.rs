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

//! Check private column requirements and child projections in the pruning rule.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    AggregateOutputLayout, CTEProduceOp, LogicalAggregateOp, Operator, ValuesOp,
};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::{RewriteConsumer, RewriteContext};
use arrow::datatypes::DataType;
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
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

        is_internal: false,
    }
}

fn values_input(columns: Vec<OutputColumn>) -> OptExpr {
    OptExpr::leaf(Operator::LogicalValues(ValuesOp {
        rows: vec![],
        columns,
    }))
}

fn aggregate_input(output_columns: Vec<OutputColumn>) -> OptExpr {
    OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![],
            vec![],
            AggregateOutputLayout::new(output_columns.clone(), vec![]),
            output_columns,
        )),
        vec![values_input(vec![])],
    )
}

#[test]
fn prune_cte_produce_keeps_required_producer_columns() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);

    let mut needed = HashSet::new();
    needed.insert(id_a);
    needed.insert(id_c);

    let mut expr = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id: 42u32,
            output_columns: vec![
                make_output_column(id_a, "a"),
                make_output_column(id_b, "b"),
                make_output_column(id_c, "c"),
            ],
        }),
        vec![values_input(vec![
            make_output_column(id_a, "a"),
            make_output_column(id_c, "c"),
        ])],
    );
    expr.required_output_columns = Some(needed);

    let result = PruneCTEProduceColumns.apply(expr, &mut ctx()).unwrap();
    let RewriteResult::Changed(new_expr) = result else {
        panic!("expected changed CTE produce");
    };
    let Operator::LogicalCTEProduce(op) = new_expr.op else {
        panic!("expected CTEProduce");
    };
    assert_eq!(
        op.output_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        vec![id_a, id_c]
    );
}

#[test]
fn prune_cte_produce_noop_when_required_output_columns_is_none() {
    let id_a = ColumnId::new_for_test(1);
    let expr = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id: 5u32,
            output_columns: vec![make_output_column(id_a, "a")],
        }),
        vec![values_input(vec![make_output_column(id_a, "a")])],
    );
    // required_output_columns = None (default)

    let rule = PruneCTEProduceColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must be no-op when required_output_columns is None"
    );
}

#[test]
fn prune_cte_produce_empty_needed_keeps_first_column() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);

    let mut expr = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id: 7u32,
            output_columns: vec![make_output_column(id_a, "a"), make_output_column(id_b, "b")],
        }),
        vec![values_input(vec![make_output_column(id_a, "a")])],
    );
    expr.required_output_columns = Some(HashSet::new());

    let result = PruneCTEProduceColumns.apply(expr, &mut ctx()).unwrap();
    let RewriteResult::Changed(new_expr) = result else {
        panic!("expected fallback changed CTE produce");
    };
    let Operator::LogicalCTEProduce(op) = new_expr.op else {
        panic!("expected CTEProduce");
    };
    assert_eq!(op.output_columns[0].column_id, id_a);
}

#[test]
fn prune_cte_produce_noop_when_child_keeps_unpruned_outputs() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let output_columns = vec![make_output_column(id_a, "a"), make_output_column(id_b, "b")];

    let mut needed = HashSet::new();
    needed.insert(id_a);

    let mut expr = OptExpr::new(
        Operator::LogicalCTEProduce(CTEProduceOp {
            cte_id: 9u32,
            output_columns: output_columns.clone(),
        }),
        vec![aggregate_input(output_columns)],
    );
    expr.required_output_columns = Some(needed);

    let result = PruneCTEProduceColumns.apply(expr, &mut ctx()).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "CTE produce must not trim declared outputs when its child still emits the full schema"
    );
}
