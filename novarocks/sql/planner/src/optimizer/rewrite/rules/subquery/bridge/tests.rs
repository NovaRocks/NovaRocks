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

//! Check how hidden grouping columns survive the subquery bridge.

use super::*;
use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{
    AggregateOutputLayout, LogicalAggregateOp, ScalarAggregateSpec, ValuesOp,
};
use crate::optimizer::scalar::ScalarNode;
use crate::planner::optimizer_bridge::logical::to_optimizer_expr;
use arrow::datatypes::DataType;

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

#[test]
fn aggregate_hidden_group_layout_round_trips_through_subquery_bridge() {
    let mut arena = ScalarArena::new();
    let group_output = output_column(1, "k");
    let value_output = output_column(2, "v");
    let sum_output = output_column(3, "sum_v");
    let group = arena.intern(
        ScalarNode::ColumnRef(group_output.column_id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let value = arena.intern(
        ScalarNode::ColumnRef(value_output.column_id),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    let aggregate = OptExpr::new(
        Operator::LogicalAggregate(LogicalAggregateOp::single(
            vec![group],
            vec![ScalarAggregateSpec {
                output_column_id: sum_output.column_id,
                name: "sum".to_string(),
                distinct: false,
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![value],
                    vec![],
                    crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                ),
            }],
            AggregateOutputLayout::new(vec![group_output.clone()], vec![sum_output.clone()]),
            vec![sum_output.clone()],
        )),
        vec![OptExpr::leaf(Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![group_output.clone(), value_output],
        }))],
    );

    let plan = opt_expr_to_plan(&aggregate, &arena);
    let mut round_trip_arena = ScalarArena::new();
    let round_tripped = to_optimizer_expr(&plan, &mut round_trip_arena);
    let Operator::LogicalAggregate(round_tripped_agg) = round_tripped.op else {
        panic!("expected LogicalAggregate after round trip");
    };
    assert_eq!(
        round_tripped_agg
            .output_layout
            .group_key_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        vec![group_output.column_id]
    );
    assert_eq!(
        round_tripped_agg
            .output_layout
            .aggregate_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        vec![sum_output.column_id]
    );
}
