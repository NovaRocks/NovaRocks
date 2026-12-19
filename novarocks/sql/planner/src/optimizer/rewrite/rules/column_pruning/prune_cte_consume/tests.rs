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
use crate::optimizer::operator::{CTEConsumeOp, Operator};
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

#[test]
fn prune_cte_consume_keeps_required_output_and_parallel_producer_mapping() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let id_c = ColumnId::new_for_test(3);
    let p_a = ColumnId::new_for_test(11);
    let p_b = ColumnId::new_for_test(12);
    let p_c = ColumnId::new_for_test(13);

    let mut needed = HashSet::new();
    needed.insert(id_b);

    let mut expr = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id: 1,
        alias: "cte1".to_string(),
        output_columns: vec![
            make_output_column(id_a, "a"),
            make_output_column(id_b, "b"),
            make_output_column(id_c, "c"),
        ],
        producer_column_ids: vec![p_a, p_b, p_c],
    }));
    expr.required_output_columns = Some(needed);

    let result = PruneCTEConsumeColumns.apply(expr, &mut ctx()).unwrap();
    let RewriteResult::Changed(new_expr) = result else {
        panic!("expected changed CTE consume");
    };
    let Operator::LogicalCTEConsume(op) = new_expr.op else {
        panic!("expected CTEConsume");
    };
    assert_eq!(
        op.output_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        vec![id_b]
    );
    assert_eq!(op.producer_column_ids, vec![p_b]);
}

#[test]
fn prune_cte_consume_noop_when_required_output_columns_is_none() {
    let id_a = ColumnId::new_for_test(1);
    let expr = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id: 2u32,
        alias: "cte2".to_string(),
        output_columns: vec![make_output_column(id_a, "a")],
        producer_column_ids: vec![id_a],
    }));
    // required_output_columns = None (default)

    let rule = PruneCTEConsumeColumns;
    let result = rule.apply(expr, &mut ctx()).unwrap();

    assert!(
        matches!(result, RewriteResult::Unchanged),
        "must be no-op when required_output_columns is None"
    );
}

#[test]
fn prune_cte_consume_empty_needed_keeps_first_mapping_pair() {
    let id_a = ColumnId::new_for_test(1);
    let id_b = ColumnId::new_for_test(2);
    let p_a = ColumnId::new_for_test(11);
    let p_b = ColumnId::new_for_test(12);

    let mut expr = OptExpr::leaf(Operator::LogicalCTEConsume(CTEConsumeOp {
        cte_id: 3,
        alias: "cte3".to_string(),
        output_columns: vec![make_output_column(id_a, "a"), make_output_column(id_b, "b")],
        producer_column_ids: vec![p_a, p_b],
    }));
    expr.required_output_columns = Some(HashSet::new());

    let result = PruneCTEConsumeColumns.apply(expr, &mut ctx()).unwrap();
    let RewriteResult::Changed(new_expr) = result else {
        panic!("expected fallback changed CTE consume");
    };
    let Operator::LogicalCTEConsume(op) = new_expr.op else {
        panic!("expected CTEConsume");
    };
    assert_eq!(op.output_columns[0].column_id, id_a);
    assert_eq!(op.producer_column_ids, vec![p_a]);
}
