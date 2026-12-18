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

use super::super::super::fixtures::{column, stats, values};
use super::super::*;
use super::fixtures::{column_ref, finish_for_test};
use novarocks_physical_plan::{NodeKind, ValueOrigin};

fn aggregate_call(
    argument: TypedExpr,
    output_column_id: ColumnId,
) -> crate::planner::payload::AggregateCall {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let arguments = vec![argument];
    let request = arguments
        .iter()
        .map(|arg| {
            crate::analysis::function_argument(
                arg,
                crate::constant::test_constant_policy(),
                &control,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let resolved = sql_catalog![Aggregate]
        .resolve_aggregate_binding("sum", arguments.len(), &request, &control)
        .unwrap();
    let novarocks_functions::FunctionResultType::Scalar(result) = &resolved.selected.result_type
    else {
        unreachable!()
    };
    let result = result.clone();
    let binding = crate::binding::SqlFunctionBinding::from_plan(
        crate::planner::BINDING_AUTHORITY,
        resolved,
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
    );
    crate::planner::payload::AggregateCall {
        name: "sum".into(),
        source: crate::binding::AggregateArgumentSource::logical_update(arguments, vec![], binding),
        distinct: false,
        result_type: result,
        output_column_id,
    }
}

#[test]
fn lowers_single_aggregate_with_exact_result_binding() {
    let input = column(1, "number", DataType::Int64, true);
    let resolved = crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false);
    let novarocks_functions::FunctionResultType::Scalar(result) = &resolved.selected.result_type
    else {
        unreachable!();
    };
    let output = column(2, "total", result.data_type().clone(), result.nullable());
    let aggregate = PhysicalPlanNode {
        kind: PhysicalPlanKind::HashAggregate(Box::new(
            crate::planner::physical::PhysicalHashAggregateNode {
                mode: AggMode::Single,
                group_by: Vec::new(),
                aggregates: vec![aggregate_call(column_ref(&input), output.column_id)],
                is_merge: vec![false],
                output_layout: crate::planner::physical::AggregateOutputLayout::new(
                    Vec::new(),
                    vec![output.clone()],
                ),
                output_columns: vec![output.clone()],
                topn_runtime_filter_builds: Vec::new(),
            },
        )),
        children: vec![values(
            vec![input],
            vec![vec![TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Null),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            }]],
        )],
        output_columns: vec![output],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&aggregate).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Aggregate { calls, .. } = &root.kind else {
        panic!("expected Aggregate root");
    };
    assert!(matches!(calls[0].binding.phase, AggregatePhase::Single));
    assert!(matches!(
        fragment.values().get(&calls[0].output).unwrap().origin,
        ValueOrigin::AggregateResult { call } if call == calls[0].id
    ));
}

#[test]
fn local_and_global_aggregate_share_exact_per_call_sequence() {
    let input = column(1, "number", DataType::Int64, true);
    let resolved = crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false);
    let aggregate_selection = resolved.selected.aggregate.as_ref().unwrap();
    let state = column(
        2,
        "sum_state",
        aggregate_selection.intermediate_type.data_type().clone(),
        aggregate_selection.intermediate_type.nullable(),
    );
    let novarocks_functions::FunctionResultType::Scalar(result) = &resolved.selected.result_type
    else {
        unreachable!();
    };
    let output = column(3, "total", result.data_type().clone(), result.nullable());
    let local = PhysicalPlanNode {
        kind: PhysicalPlanKind::HashAggregate(Box::new(
            crate::planner::physical::PhysicalHashAggregateNode {
                mode: AggMode::Local,
                group_by: Vec::new(),
                aggregates: vec![aggregate_call(column_ref(&input), state.column_id)],
                is_merge: vec![false],
                output_layout: crate::planner::physical::AggregateOutputLayout::new(
                    Vec::new(),
                    vec![state.clone()],
                ),
                output_columns: vec![state.clone()],
                topn_runtime_filter_builds: Vec::new(),
            },
        )),
        children: vec![values(
            vec![input],
            vec![vec![TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Null),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            }]],
        )],
        output_columns: vec![state.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let PhysicalPlanKind::HashAggregate(local_spec) = &local.kind else {
        unreachable!()
    };
    let original_source = local_spec.aggregates[0].source.clone();
    let gather = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode: RedistributeMode::Gather,
            partition_exprs: Vec::new(),
            output_columns: vec![state.clone()],
        }),
        children: vec![local],
        output_columns: vec![state.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let global = PhysicalPlanNode {
        kind: PhysicalPlanKind::HashAggregate(Box::new(
            crate::planner::physical::PhysicalHashAggregateNode {
                mode: AggMode::Global,
                group_by: Vec::new(),
                aggregates: vec![crate::planner::payload::AggregateCall {
                    name: "sum".into(),
                    source: original_source,
                    distinct: false,
                    result_type: output.value_type.clone(),
                    output_column_id: output.column_id,
                }],
                is_merge: vec![true],
                output_layout: crate::planner::physical::AggregateOutputLayout::new(
                    Vec::new(),
                    vec![output.clone()],
                ),
                output_columns: vec![output.clone()],
                topn_runtime_filter_builds: Vec::new(),
            },
        )),
        children: vec![gather],
        output_columns: vec![output],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let final_plan = finish_for_test(&global).unwrap();
    let phases = final_plan
        .fragments()
        .values()
        .flat_map(|fragment| fragment.nodes().values())
        .filter_map(|node| match &node.kind {
            NodeKind::Aggregate { calls, .. } => Some(calls[0].binding.phase),
            _ => None,
        })
        .collect::<Vec<_>>();
    let partial = phases.iter().find_map(|phase| match phase {
        AggregatePhase::Partial { sequence } => Some(*sequence),
        _ => None,
    });
    let final_sequence = phases.iter().find_map(|phase| match phase {
        AggregatePhase::Final { sequence } => Some(*sequence),
        _ => None,
    });
    assert_eq!(partial, final_sequence);
    assert!(partial.is_some());
}
