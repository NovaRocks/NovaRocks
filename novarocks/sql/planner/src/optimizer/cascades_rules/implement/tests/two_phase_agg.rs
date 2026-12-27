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
use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
use crate::column_id::ColumnId;
use crate::optimizer::memo::{MExpr, Memo};
use crate::planner::optimizer_bridge::scalar::{intern_aggregate_calls, intern_exprs};
use crate::planner::payload::AggregateCall;
use arrow::datatypes::DataType;

fn test_col_id(name: &str) -> ColumnId {
    match name {
        "k" => ColumnId::new_for_test(1),
        "v" => ColumnId::new_for_test(2),
        "city" => ColumnId::new_for_test(4),
        "id" => ColumnId::new_for_test(5),
        _ => ColumnId::new_for_test(100),
    }
}

fn col(name: &str) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: test_col_id(name),
            qualifier: None,
            column: name.into(),
        },
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
    }
}

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.into(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),

        is_internal: false,
    }
}

fn count_call(arg: &str, distinct: bool) -> AggregateCall {
    AggregateCall {
        name: "count".into(),
        distinct,
        result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        output_column_id: ColumnId::new_for_test(3),
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col(arg)],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int64], distinct),
        ),
    }
}

fn single_agg(
    memo: &mut Memo,
    group_by: Vec<TypedExpr>,
    aggregates: Vec<AggregateCall>,
    output_columns: Vec<OutputColumn>,
) -> LogicalAggregateOp {
    let group_by = intern_exprs(
        &mut memo.scalars,
        &group_by,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let aggregates = intern_aggregate_calls(
        &mut memo.scalars,
        &aggregates,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let output_layout = AggregateOutputLayout::new(
        output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    LogicalAggregateOp::single(group_by, aggregates, output_layout, output_columns)
}

fn staged_agg(
    memo: &mut Memo,
    stage: AggStage,
    group_by: Vec<TypedExpr>,
    aggregates: Vec<AggregateCall>,
    output_columns: Vec<OutputColumn>,
    state_inputs: Vec<Option<ColumnId>>,
    is_split: bool,
) -> LogicalAggregateOp {
    let group_by = intern_exprs(
        &mut memo.scalars,
        &group_by,
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let aggregates = intern_aggregate_calls(
        &mut memo.scalars,
        &aggregates,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let output_layout = AggregateOutputLayout::new(
        output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    LogicalAggregateOp::staged(
        stage,
        group_by,
        aggregates,
        output_layout,
        output_columns,
        state_inputs,
        is_split,
    )
}

fn values_group(memo: &mut Memo) -> usize {
    let id = memo.next_expr_id();
    memo.new_group(MExpr {
        id,
        op: Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        }),
        children: vec![],
    })
}

#[test]
fn agg_to_hash_agg_lowers_single_to_one_physical_single() {
    let mut memo = Memo::new();
    let child_group = values_group(&mut memo);
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("k")],
            vec![count_call("v", false)],
            vec![output_column(1, "k"), output_column(3, "count(v)")],
        )),
        children: vec![child_group],
    };

    let out = AggToHashAgg
        .apply(
            &expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let Operator::PhysicalHashAggregate(op) = &out[0].op else {
        panic!("expected physical hash aggregate");
    };
    assert_eq!(op.mode, AggMode::Single);
    assert_eq!(op.state_inputs, vec![None]);
    assert_eq!(out[0].children, vec![child_group]);
}

#[test]
fn agg_to_hash_agg_lowers_split_stages_without_creating_extra_alternatives() {
    let mut memo = Memo::new();
    let child_group = values_group(&mut memo);
    let local_expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(staged_agg(
            &mut memo,
            AggStage::Local,
            vec![col("k")],
            vec![count_call("v", false)],
            vec![output_column(1, "k"), output_column(3, "count(v)")],
            vec![None],
            true,
        )),
        children: vec![child_group],
    };
    let local_out = AggToHashAgg
        .apply(
            &local_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(local_out.len(), 1);
    let Operator::PhysicalHashAggregate(local) = &local_out[0].op else {
        panic!("expected local physical aggregate");
    };
    assert_eq!(local.mode, AggMode::Local);
    assert_eq!(local.state_inputs, vec![None]);
    assert_eq!(local_out[0].children, vec![child_group]);

    let local_group = values_group(&mut memo);
    let global_expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(staged_agg(
            &mut memo,
            AggStage::Global,
            vec![col("k")],
            vec![count_call("v", false)],
            vec![output_column(1, "k"), output_column(3, "count(v)")],
            vec![Some(ColumnId(3))],
            true,
        )),
        children: vec![local_group],
    };
    let global_out = AggToHashAgg
        .apply(
            &global_expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(global_out.len(), 1);
    let Operator::PhysicalHashAggregate(global) = &global_out[0].op else {
        panic!("expected global physical aggregate");
    };
    assert_eq!(global.mode, AggMode::Global);
    assert_eq!(global.state_inputs, vec![Some(ColumnId(3))]);
    assert_eq!(global_out[0].children, vec![local_group]);
}

#[test]
fn agg_to_hash_agg_skips_two_phase_for_distinct() {
    let mut memo = Memo::new();
    let child_group = values_group(&mut memo);

    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("city")],
            vec![AggregateCall {
                name: "count".into(),
                distinct: true,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                output_column_id: ColumnId::new_for_test(6),
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col("id")],
                    vec![],
                    crate::functions::test_resolved_aggregate("count", &[DataType::Int64], true),
                ),
            }],
            vec![
                OutputColumn {
                    column_id: test_col_id("city"),
                    name: "city".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int32,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::new_for_test(6),
                    name: "count(distinct id)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
        )),
        children: vec![child_group],
    };

    let rule = AggToHashAgg;
    let out = rule
        .apply(
            &expr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();

    assert_eq!(out.len(), 1, "DISTINCT agg should only produce Single");
    match &out[0].op {
        Operator::PhysicalHashAggregate(p) => {
            assert!(matches!(p.mode, AggMode::Single));
        }
        other => panic!("expected PhysicalHashAggregate(Single), got {:?}", other),
    }
}
