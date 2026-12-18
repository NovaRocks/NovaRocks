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

use super::super::super::fixtures::{column, dop, literal_int, stats, values, version};
use super::super::*;
use super::fixtures::{column_ref, finish_for_test, scalar_call, sort_item};
use crate::analysis::ProjectItem;
use crate::planner::payload::{
    PlanFilterNode, PlanProjectNode, PlanRepeatNode, PlanTableFunctionNode, PlanUnpivotNode,
    PlanUnpivotPassthroughColumn, PlanUnpivotValueMapping, PlanWindowNode, WindowExpr,
};
use crate::planner::physical::PlannerCostEstimate;
use novarocks_physical_plan::{NodeKind, ValueOrigin};

fn repeat_over_identity_aliases(
    projected_columns: Vec<OutputColumn>,
    keys: Vec<OutputColumn>,
    sets: Vec<Vec<ColumnId>>,
    grouping_ids: Vec<u64>,
) -> PhysicalPlanNode {
    let source = column(1, "source", DataType::Int64, false);
    let project = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: projected_columns
                .iter()
                .map(|column| ProjectItem {
                    expr: column_ref(&source),
                    output_name: column.name.clone(),
                    output_column_id: column.column_id,
                })
                .collect(),
            output_qualifier: None,
        }),
        children: vec![values(vec![source], vec![vec![literal_int(7)]])],
        output_columns: projected_columns.clone(),
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let grouping = column(4, "grouping", DataType::Int64, false);
    let mut output_columns = projected_columns;
    for column in &mut output_columns {
        if keys.iter().any(|key| key.column_id == column.column_id) {
            column.value_type = column.value_type.with_nullable(true).unwrap();
        }
    }
    output_columns.push(grouping.clone());
    PhysicalPlanNode {
        kind: PhysicalPlanKind::Repeat(PlanRepeatNode {
            repeat_column_ref_list: sets
                .iter()
                .map(|set| {
                    set.iter()
                        .map(|id| {
                            keys.iter()
                                .find(|key| key.column_id == *id)
                                .unwrap()
                                .name
                                .clone()
                        })
                        .collect()
                })
                .collect(),
            repeat_column_ref_ids: sets,
            grouping_ids,
            all_rollup_columns: keys.iter().map(|key| key.name.clone()).collect(),
            all_rollup_column_ids: keys.iter().map(|key| key.column_id).collect(),
            grouping_key_aliases: Vec::new(),
            grouping_fn_args: vec![(
                "grouping".to_string(),
                keys.iter().map(|key| key.name.clone()).collect(),
            )],
            grouping_fn_arg_ids: vec![keys.iter().map(|key| key.column_id).collect()],
            grouping_fn_ids: vec![("grouping".to_string(), grouping.column_id)],
            virtual_tuple_id: None,
        }),
        children: vec![project],
        output_columns,
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    }
}

#[test]
fn completed_plan_freezes_costs_as_node_annotations() {
    let output = column(1, "number", DataType::Int64, false);
    let mut plan = values(vec![output], vec![vec![literal_int(7)]]);
    plan.stats.output_row_count = 3.0;
    plan.stats.cost_estimate = Some(PlannerCostEstimate {
        cpu_cost: 1.0,
        memory_cost: 2.0,
        network_cost: 4.0,
    });

    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let annotation = final_plan
        .annotations()
        .iter()
        .find(|annotation| {
            annotation.subject
                == novarocks_physical_plan::AnnotationSubject::Node(
                    ROOT_FRAGMENT_ID,
                    fragment.root(),
                )
        })
        .expect("root cost annotation");

    assert_eq!(annotation.key.as_ref(), "optimizer.statistics");
    assert_eq!(
        annotation.value.as_ref(),
        "rows=3, cpu=1, memory=2, network=4"
    );
}

#[test]
fn filter_preserves_repeated_input_occurrences_and_display_names() {
    let input = column(1, "number", DataType::Int64, false);
    let repeated_project = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "first".to_string(),
                    output_column_id: input.column_id,
                },
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "second".to_string(),
                    output_column_id: input.column_id,
                },
            ],
            output_qualifier: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(7)]])],
        output_columns: vec![input.clone(), input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let filter = PhysicalPlanNode {
        kind: PhysicalPlanKind::Filter(PlanFilterNode {
            predicate: crate::common::binary_operator::test_operator(
                crate::common::BinOp::Gt,
                column_ref(&input),
                literal_int(0),
                novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
            ),
        }),
        children: vec![repeated_project],
        output_columns: vec![input.clone(), input],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&filter).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    assert_eq!(root.output.columns[0], root.output.columns[1]);
    assert_eq!(
        final_plan.result_port().unwrap().fields[0].name.as_ref(),
        "number"
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[1].name.as_ref(),
        "number"
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[0].alias.as_deref(),
        Some("first")
    );
    assert_eq!(
        final_plan.result_port().unwrap().fields[1].alias.as_deref(),
        Some("second")
    );
}

#[test]
fn unpivot_preserves_exact_mapping_constants_and_budget() {
    let passthrough_input = column(1, "tenant", DataType::Int64, false);
    let value_input = column(2, "metric", DataType::Int64, true);
    let passthrough_output = column(3, "tenant_out", DataType::Int64, false);
    let value_output = column(4, "metric_value", DataType::Int64, true);
    let literal_output = column(5, "metric_name", DataType::Utf8, false);
    let child = values(
        vec![passthrough_input.clone(), value_input.clone()],
        vec![vec![
            literal_int(7),
            TypedExpr {
                kind: ExprKind::Literal(LiteralValue::Null),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
            },
        ]],
    );
    let payload = PlanUnpivotNode::try_new(
        &child.output_columns,
        vec![PlanUnpivotPassthroughColumn {
            input_column_id: passthrough_input.column_id,
            output_column_id: passthrough_output.column_id,
        }],
        value_output.column_id,
        vec![literal_output.column_id],
        vec![PlanUnpivotValueMapping {
            input_value_column_id: value_input.column_id,
            constants: vec![crate::analysis::UnpivotConstant::Scalar(TypedExpr {
                kind: ExprKind::Literal(LiteralValue::String("metric".to_string())),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Utf8, false),
            })],
        }],
        vec![
            passthrough_output.clone(),
            value_output.clone(),
            literal_output.clone(),
        ],
        512,
        65_536,
        crate::constant::test_constant_policy(),
        &crate::compiler::SqlCompileControl::unbounded(),
    )
    .unwrap();
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::Unpivot(payload),
        children: vec![child],
        output_columns: vec![passthrough_output, value_output, literal_output],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Unpivot { spec } = &root.kind else {
        panic!("expected Unpivot");
    };
    assert_eq!(spec.max_output_rows, 512);
    assert_eq!(spec.max_output_bytes, 65_536);
    assert_eq!(spec.passthrough.len(), 1);
    assert_eq!(spec.mappings.len(), 1);
    assert!(matches!(
        spec.mappings[0].constants[0],
        ContractUnpivotConstant::Scalar(_)
    ));
}

#[test]
fn unpivot_collection_producer_publishes_actual_checked_sources() {
    let first = column(1, "first", DataType::Int64, false);
    let second = column(2, "second", DataType::Int64, false);
    let value_output = column(3, "value", DataType::Int64, false);
    let list = crate::analysis::UnpivotConstant::Int32List(vec![7, -3]);
    let map = crate::analysis::UnpivotConstant::Utf8Map(vec![
        ("a".into(), "雪\0".into()),
        ("z".into(), "tail".into()),
    ]);
    let list_output = column(4, "list", list.data_type(), true);
    let map_output = column(5, "map", map.data_type(), false);
    let child = values(
        vec![first.clone(), second.clone()],
        vec![vec![literal_int(1), literal_int(2)]],
    );
    let output_columns = vec![
        value_output.clone(),
        list_output.clone(),
        map_output.clone(),
    ];
    let control = crate::compiler::SqlCompileControl::unbounded();
    let payload = PlanUnpivotNode::try_new(
        &child.output_columns,
        vec![],
        value_output.column_id,
        vec![list_output.column_id, map_output.column_id],
        vec![
            PlanUnpivotValueMapping {
                input_value_column_id: first.column_id,
                constants: vec![list.clone(), map.clone()],
            },
            PlanUnpivotValueMapping {
                input_value_column_id: second.column_id,
                constants: vec![
                    crate::analysis::UnpivotConstant::Scalar(TypedExpr {
                        kind: ExprKind::Literal(LiteralValue::Null),
                        value_type: ValueType::new(list.data_type(), true),
                    }),
                    map,
                ],
            },
        ],
        output_columns.clone(),
        512,
        65_536,
        crate::constant::test_constant_policy(),
        &control,
    )
    .unwrap();
    let input = PhysicalPlanNode {
        kind: PhysicalPlanKind::Unpivot(payload),
        children: vec![child],
        output_columns,
        stats: stats(),
        probe_runtime_filters: vec![],
    };
    let plan = finish_for_test(&input).unwrap();
    let fragment = plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let NodeKind::Unpivot { spec } = &fragment.nodes().get(&fragment.root()).unwrap().kind else {
        panic!("expected actual Unpivot");
    };
    assert!(
        fragment
            .values()
            .get(&spec.literal_outputs[0])
            .unwrap()
            .ty
            .nullable()
    );
    let ContractUnpivotConstant::Int32List(reference) = spec.mappings[0].constants[0] else {
        panic!("expected checked list address");
    };
    let mut work = CompileCheckpoints::try_new(&control, CompilePhase::Validate).unwrap();
    let source = plan
        .constants()
        .resolve_source_observed(reference, &mut work)
        .unwrap();
    assert!(!source.value_type().nullable());
    assert_eq!(source.pool().field().name(), "unpivot_literal");
    let view = source
        .int32_list_observed(CompilePhase::Validate, &control)
        .unwrap()
        .unwrap();
    assert_eq!(view.len(), 2);
    assert_eq!(view.item_observed(0, &mut work).unwrap(), Some(7));
    assert_eq!(view.item_observed(1, &mut work).unwrap(), Some(-3));
    for mapping in &spec.mappings {
        let ContractUnpivotConstant::Utf8Map(reference) = mapping.constants[1] else {
            panic!("expected checked map address");
        };
        let source = plan
            .constants()
            .resolve_source_observed(reference, &mut work)
            .unwrap();
        let view = source
            .utf8_map_observed(CompilePhase::Validate, &control)
            .unwrap()
            .unwrap();
        assert_eq!(view.len(), 2);
        assert_eq!(
            view.item_observed(0, &mut work).unwrap(),
            (Some("a"), Some("雪\0"))
        );
        assert_eq!(
            view.item_observed(1, &mut work).unwrap(),
            (Some("z"), Some("tail"))
        );
    }
    work.finish().unwrap();
    assert!(matches!(
        spec.mappings[1].constants[0],
        ContractUnpivotConstant::Scalar(_)
    ));
}

#[test]
fn repeat_keeps_original_input_and_repeated_alias_in_independent_null_domains() {
    let source = column(1, "source", DataType::Int64, false);
    let key = column(2, "key", DataType::Int64, false);
    let plan = repeat_over_identity_aliases(
        vec![source, key.clone(), key.clone()],
        vec![key.clone()],
        vec![vec![key.column_id], Vec::new()],
        vec![0, 1],
    );
    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let repeat = fragment.nodes().get(&fragment.root()).unwrap();
    let copied = fragment.nodes().get(&repeat.inputs[0]).unwrap();
    let original = fragment.nodes().get(&copied.inputs[0]).unwrap();
    assert!(matches!(copied.kind, NodeKind::Project { .. }));
    assert_eq!(original.output.columns[0], original.output.columns[1]);
    assert_eq!(original.output.columns[1], original.output.columns[2]);
    assert_eq!(copied.output.columns[0], original.output.columns[0]);
    assert_ne!(copied.output.columns[0], copied.output.columns[1]);
    assert_eq!(copied.output.columns[1], copied.output.columns[2]);
    assert_eq!(repeat.output.columns[0], copied.output.columns[0]);
    assert_ne!(repeat.output.columns[1], copied.output.columns[1]);
    assert_eq!(repeat.output.columns[1], repeat.output.columns[2]);
    assert!(!fragment.values()[&repeat.output.columns[0]].ty.nullable());
    assert!(fragment.values()[&repeat.output.columns[1]].ty.nullable());
    assert!(matches!(
        fragment.values()[&copied.output.columns[1]].origin,
        ValueOrigin::Expr { node, .. } if node == copied.id
    ));
    let NodeKind::Repeat {
        rollup_keys,
        grouping_sets,
        grouping_values,
        grouping_outputs,
    } = &repeat.kind
    else {
        panic!("expected Repeat");
    };
    assert_eq!(rollup_keys.as_ref(), &[copied.output.columns[1]]);
    assert_eq!(grouping_sets[0].as_ref(), &[copied.output.columns[1]]);
    assert!(grouping_sets[1].is_empty());
    assert_eq!(
        grouping_values.as_ref(),
        &[(copied.output.columns[1], repeat.output.columns[1])]
    );
    assert_eq!(
        grouping_outputs[0].arguments.as_ref(),
        &[copied.output.columns[1]]
    );
}

#[test]
fn repeat_same_source_keys_with_different_presence_have_independent_values() {
    let source = column(1, "source", DataType::Int64, false);
    let left = column(2, "left_key", DataType::Int64, false);
    let right = column(3, "right_key", DataType::Int64, false);
    let plan = repeat_over_identity_aliases(
        vec![source, left.clone(), right.clone()],
        vec![left.clone(), right.clone()],
        vec![vec![left.column_id], vec![right.column_id], Vec::new()],
        vec![1, 2, 3],
    );
    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let repeat = fragment.nodes().get(&fragment.root()).unwrap();
    let copied = fragment.nodes().get(&repeat.inputs[0]).unwrap();
    assert_ne!(copied.output.columns[0], copied.output.columns[1]);
    assert_ne!(copied.output.columns[0], copied.output.columns[2]);
    assert_ne!(copied.output.columns[1], copied.output.columns[2]);
    assert_eq!(repeat.output.columns[0], copied.output.columns[0]);
    assert_ne!(repeat.output.columns[1], repeat.output.columns[2]);
    let NodeKind::Repeat {
        grouping_sets,
        grouping_values,
        grouping_outputs,
        ..
    } = &repeat.kind
    else {
        panic!("expected Repeat");
    };
    assert_eq!(grouping_sets[0].as_ref(), &[copied.output.columns[1]]);
    assert_eq!(grouping_sets[1].as_ref(), &[copied.output.columns[2]]);
    assert!(grouping_sets[2].is_empty());
    assert_eq!(
        grouping_values.as_ref(),
        &[
            (copied.output.columns[1], repeat.output.columns[1]),
            (copied.output.columns[2], repeat.output.columns[2])
        ]
    );
    assert_eq!(
        grouping_outputs[0].arguments.as_ref(),
        &copied.output.columns[1..3]
    );
}

#[test]
fn repeat_reuses_one_nullable_value_for_repeated_grouping_occurrences() {
    let input = column(1, "k", DataType::Int64, false);
    let repeated = PhysicalPlanNode {
        kind: PhysicalPlanKind::Project(PlanProjectNode {
            items: vec![
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "k_first".to_string(),
                    output_column_id: input.column_id,
                },
                ProjectItem {
                    expr: column_ref(&input),
                    output_name: "k_second".to_string(),
                    output_column_id: input.column_id,
                },
            ],
            output_qualifier: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(1)]])],
        output_columns: vec![input.clone(), input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    let nullable_key = column(1, "k", DataType::Int64, true);
    let grouping = column(2, "grouping", DataType::Int64, false);
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::Repeat(PlanRepeatNode {
            repeat_column_ref_list: vec![vec!["k".to_string()], Vec::new()],
            repeat_column_ref_ids: vec![vec![input.column_id], Vec::new()],
            grouping_ids: vec![0, 1],
            all_rollup_columns: vec!["k".to_string()],
            all_rollup_column_ids: vec![input.column_id],
            grouping_key_aliases: Vec::new(),
            grouping_fn_args: vec![("grouping".to_string(), vec!["k".to_string()])],
            grouping_fn_arg_ids: vec![vec![input.column_id]],
            grouping_fn_ids: vec![("grouping".to_string(), grouping.column_id)],
            virtual_tuple_id: None,
        }),
        children: vec![repeated],
        output_columns: vec![nullable_key.clone(), nullable_key, grouping],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Repeat {
        grouping_values,
        grouping_outputs,
        ..
    } = &root.kind
    else {
        panic!("expected Repeat");
    };
    assert_eq!(root.output.columns[0], root.output.columns[1]);
    assert_eq!(grouping_values.len(), 1);
    assert_eq!(grouping_outputs.len(), 1);
    assert!(matches!(
        fragment.values().get(&root.output.columns[0]).unwrap().origin,
        ValueOrigin::NullExtended { node, .. } if node == root.id
    ));
}

#[test]
fn table_function_separates_outer_passthrough_from_relation_results() {
    let outer = column(1, "outer", DataType::Int64, false);
    let result = column(2, "item", DataType::Utf8View, true);
    let result_types = [novarocks_functions::FunctionValueType::new(
        DataType::Utf8View,
        true,
    )];
    // Use the installed UNNEST owner and a real List input. An empty
    // argument list or invented nonnullable relation is not its contract.
    let args = vec![scalar_call(
        "__array_literal",
        vec![TypedExpr {
            kind: ExprKind::Literal(LiteralValue::String("item".into())),
            value_type: ValueType::new(DataType::Utf8View, false),
        }],
    )];
    let control = crate::compiler::SqlCompileControl::unbounded();
    let arguments = args
        .iter()
        .map(|argument| {
            crate::analysis::function_argument(
                argument,
                crate::constant::test_constant_policy(),
                &control,
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let resolved = sql_catalog![Collection]
        .resolve_table_binding("unnest", &arguments, &control)
        .unwrap();
    let binding = SqlFunctionBinding::from_plan(
        crate::planner::BINDING_AUTHORITY,
        resolved,
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
    );
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::TableFunction(PlanTableFunctionNode {
            function_name: "unnest".to_string(),
            args,
            binding,
            output_columns: vec![result.clone()],
            alias: None,
            is_left_join: true,
        }),
        children: vec![values(vec![outer.clone()], vec![vec![literal_int(3)]])],
        output_columns: vec![outer, result],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::TableFunction {
        outputs,
        left_outer,
        function,
        ..
    } = &root.kind
    else {
        panic!("expected TableFunction");
    };
    assert!(*left_outer);
    assert_eq!(function.result_types.as_ref(), result_types);
    assert!(matches!(outputs[0], TableFunctionOutput::PassThrough(_)));
    assert!(matches!(
        outputs[1],
        TableFunctionOutput::FunctionResult {
            result_ordinal: 0,
            ..
        }
    ));
}

#[test]
fn window_preserves_exact_function_order_and_frame() {
    let input = column(1, "k", DataType::Int64, false);
    let result = column(2, "rn", DataType::Int64, true);
    let resolved = sql_catalog![Window]
        .resolve_window_binding(
            "row_number",
            &[],
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    let binding = SqlFunctionBinding::from_plan(
        crate::planner::BINDING_AUTHORITY,
        resolved,
        novarocks_scalar_types::DecimalOverflowPolicy::ReportError,
    );
    let plan = PhysicalPlanNode {
        kind: PhysicalPlanKind::Window(PlanWindowNode {
            window_exprs: vec![WindowExpr {
                name: "row_number".to_string(),
                args: Vec::new(),
                distinct: false,
                binding: binding.clone(),
                function_order_by: Vec::new(),
                aggregate_binding: None,
                partition_by: Vec::new(),
                order_by: vec![sort_item(&input, false, true)],
                window_frame: Some(crate::analysis::WindowFrame {
                    frame_type: crate::analysis::WindowFrameType::Rows,
                    start: crate::analysis::WindowBound::UnboundedPreceding,
                    end: crate::analysis::WindowBound::CurrentRow,
                }),
                result_type: DataType::Int64,
                output_name: result.name.clone(),
                output_column_id: result.column_id,
                ignore_nulls: false,
            }],
            output_columns: vec![input.clone(), result.clone()],
        }),
        children: vec![values(vec![input], vec![vec![literal_int(9)]])],
        output_columns: vec![column(1, "k", DataType::Int64, false), result],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };

    let final_plan = finish_for_test(&plan).unwrap();
    let fragment = final_plan.fragments().get(&ROOT_FRAGMENT_ID).unwrap();
    let root = fragment.nodes().get(&fragment.root()).unwrap();
    let NodeKind::Window(spec) = &root.kind else {
        panic!("expected Window");
    };
    let sort = fragment.nodes().get(&root.inputs[0]).unwrap();
    assert!(matches!(
        &sort.kind,
        NodeKind::Sort {
            mode: SortMode::Global,
            order_by,
        } if order_by.len() == 1
    ));
    assert_eq!(spec.order_by.len(), 1);
    assert_eq!(spec.order_by[0].direction, SortDirection::Descending);
    assert_eq!(spec.order_by[0].null_ordering, NullOrdering::First);
    let novarocks_physical_plan::WindowCallSpec {
        binding: function,
        frame,
        ..
    } = &spec.calls[0];
    assert_eq!(function.function_id, binding.function_id);
    assert!(matches!(
        frame,
        Some(ContractWindowFrame {
            units: WindowFrameUnits::Rows,
            start: ContractWindowBound::UnboundedPreceding,
            end: ContractWindowBound::CurrentRow,
            ..
        })
    ));
}

#[test]
fn relational_nodes_reject_inexact_identity_and_mapping_facts() {
    let installation = installation![Identity];

    let input = column(1, "k", DataType::Int64, false);

    let unpivot_output = column(2, "value", DataType::Int64, false);
    let unpivot = PhysicalPlanNode {
        kind: PhysicalPlanKind::Unpivot(PlanUnpivotNode {
            passthrough_columns: Vec::new(),
            value_output_column_id: unpivot_output.column_id,
            literal_output_column_ids: Vec::new(),
            value_mappings: vec![PlanUnpivotValueMapping {
                input_value_column_id: ColumnId::new_for_test(99),
                constants: Vec::new(),
            }],
            output_columns: vec![unpivot_output.clone()],
            max_output_rows: 1,
            max_output_bytes: 1,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(1)]])],
        output_columns: vec![unpivot_output],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    assert!(matches!(
        lower_final_physical_plan(
            &unpivot,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        ),
        Err(ContractLoweringError::InvalidUnpivot { .. })
    ));

    let repeat = PhysicalPlanNode {
        kind: PhysicalPlanKind::Repeat(PlanRepeatNode {
            repeat_column_ref_list: vec![vec!["k".to_string()]],
            repeat_column_ref_ids: vec![vec![input.column_id]],
            grouping_ids: vec![1],
            all_rollup_columns: vec!["k".to_string()],
            all_rollup_column_ids: vec![input.column_id],
            grouping_key_aliases: Vec::new(),
            grouping_fn_args: Vec::new(),
            grouping_fn_arg_ids: Vec::new(),
            grouping_fn_ids: Vec::new(),
            virtual_tuple_id: None,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(1)]])],
        output_columns: vec![input.clone()],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    assert!(matches!(
        lower_final_physical_plan(
            &repeat,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        ),
        Err(ContractLoweringError::InvalidRepeat { .. })
    ));

    let table_result = column(3, "item", DataType::Int64, false);
    let scalar_binding = crate::analysis::test_function_binding(
        "not_a_table_function",
        &[],
        DataType::Int64,
        false,
        novarocks_functions::FunctionVolatility::Immutable,
    );
    let table_function = PhysicalPlanNode {
        kind: PhysicalPlanKind::TableFunction(PlanTableFunctionNode {
            function_name: "not_a_table_function".to_string(),
            args: Vec::new(),
            binding: scalar_binding.clone(),
            output_columns: vec![table_result.clone()],
            alias: None,
            is_left_join: false,
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(1)]])],
        output_columns: vec![input.clone(), table_result],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    assert!(matches!(
        lower_final_physical_plan(
            &table_function,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        ),
        Err(ContractLoweringError::InvalidTableFunction { .. })
    ));

    let window_result = column(4, "rn", DataType::Int64, false);
    let window = PhysicalPlanNode {
        kind: PhysicalPlanKind::Window(PlanWindowNode {
            window_exprs: vec![WindowExpr {
                name: "not_a_window_function".to_string(),
                args: Vec::new(),
                distinct: false,
                binding: scalar_binding,
                function_order_by: Vec::new(),
                aggregate_binding: None,
                partition_by: Vec::new(),
                order_by: Vec::new(),
                window_frame: None,
                result_type: DataType::Int64,
                output_name: window_result.name.clone(),
                output_column_id: window_result.column_id,
                ignore_nulls: false,
            }],
            output_columns: vec![input.clone(), window_result.clone()],
        }),
        children: vec![values(vec![input.clone()], vec![vec![literal_int(1)]])],
        output_columns: vec![input, window_result],
        stats: stats(),
        probe_runtime_filters: Vec::new(),
    };
    assert!(matches!(
        lower_final_physical_plan(
            &window,
            version(),
            dop(),
            crate::compiler::SqlFunctionCatalog::snapshot(installation.metadata()),
            installation.clone(),
            crate::constant::test_constant_policy(),
            &crate::compiler::SqlCompileControl::unbounded()
        ),
        Err(ContractLoweringError::InvalidWindow { .. })
    ));
}
