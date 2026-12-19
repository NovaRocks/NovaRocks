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
                state_inputs: vec![None],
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
fn merge_reads_named_states_after_project_and_gather_reorder_two_sums() {
    use crate::analysis::ProjectItem;
    use crate::planner::payload::PlanProjectNode;
    use crate::planner::physical::{AggregateOutputLayout, PhysicalHashAggregateNode};
    let inputs = [
        column(1, "a", DataType::Int64, true),
        column(2, "b", DataType::Int64, true),
    ];
    let mut sums = vec![
        aggregate_call(column_ref(&inputs[0]), ColumnId(3)),
        aggregate_call(column_ref(&inputs[1]), ColumnId(4)),
    ];
    let state_ty = &sums[0]
        .source
        .binding()
        .selected
        .aggregate
        .as_ref()
        .unwrap()
        .intermediate_type;
    let states = sums
        .iter()
        .map(|sum| {
            let mut state = column(
                sum.output_column_id.0,
                "state",
                state_ty.data_type().clone(),
                state_ty.nullable(),
            );
            state.value_type = state_ty.clone();
            state
        })
        .collect::<Vec<_>>();
    let row = |a, b| {
        [a, b]
            .into_iter()
            .map(|v| TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Int(v)),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
            })
            .collect()
    };
    let local = PhysicalPlanNode {
        kind: PhysicalPlanKind::HashAggregate(Box::new(PhysicalHashAggregateNode {
            mode: AggMode::Local,
            group_by: vec![],
            aggregates: sums.clone(),
            state_inputs: vec![None, None],
            output_layout: AggregateOutputLayout::new(vec![], states.clone()),
            output_columns: states.clone(),
            topn_runtime_filter_builds: vec![],
        })),
        children: vec![values(inputs.to_vec(), vec![row(1, 10), row(2, 20)])],
        output_columns: states.clone(),
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    let mut aliases = vec![states[1].clone(), states[0].clone()];
    aliases[0].column_id = ColumnId(5);
    aliases[1].column_id = ColumnId(6);
    let project = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: states
                .iter()
                .rev()
                .zip(&aliases)
                .map(|(input, output)| ProjectItem {
                    expr: column_ref(input),
                    output_name: output.name.clone(),
                    output_column_id: output.column_id,
                })
                .collect(),
            output_qualifier: None,
        }),
        children: vec![local],
        output_columns: aliases.clone(),
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    let gather = PhysicalPlanNode {
        kind: PhysicalPlanKind::Redistribute(crate::planner::physical::RedistributeNode {
            mode: RedistributeMode::Gather,
            partition_exprs: vec![],
            output_columns: aliases.clone(),
        }),
        children: vec![project],
        output_columns: aliases,
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    let mut outputs = inputs.to_vec();
    for (i, (sum, output)) in sums.iter_mut().zip(&mut outputs).enumerate() {
        sum.output_column_id = ColumnId(7 + i as u32);
        output.column_id = sum.output_column_id;
        output.value_type = sum.result_type.clone();
    }
    let mut global = PhysicalPlanNode {
        kind: PhysicalPlanKind::HashAggregate(Box::new(PhysicalHashAggregateNode {
            mode: AggMode::Global,
            group_by: vec![],
            aggregates: sums,
            state_inputs: vec![Some(ColumnId(6)), Some(ColumnId(5))],
            output_layout: AggregateOutputLayout::new(vec![], outputs.clone()),
            output_columns: outputs.clone(),
            topn_runtime_filter_builds: vec![],
        })),
        children: vec![gather],
        output_columns: outputs,
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    let plan = finish_for_test(&global).unwrap();
    let edge = plan.edges().values().next().unwrap();
    let fragment = &plan.fragments()[&edge.destination.fragment];
    let root = &fragment.nodes()[&fragment.root()];
    let NodeKind::Aggregate { calls, .. } = &root.kind else {
        panic!("expected merge")
    };
    assert_eq!(calls.len(), 2);
    for (index, call) in calls.iter().enumerate() {
        assert!(matches!(call.binding.phase, AggregatePhase::Final { .. }));
        let argument = fragment
            .root_expression(root.id, call.arguments[0])
            .unwrap();
        assert_eq!(
            argument.kind.input_value(),
            Some(edge.destination.receive_mapping[1 - index].1)
        );
    }
    let PhysicalPlanKind::HashAggregate(spec) = &mut global.kind else {
        unreachable!()
    };
    spec.state_inputs[0] = Some(ColumnId(99));
    assert!(matches!(
        finish_for_test(&global),
        Err(ContractLoweringError::UnknownColumnReference(ColumnId(99)))
    ));
}
