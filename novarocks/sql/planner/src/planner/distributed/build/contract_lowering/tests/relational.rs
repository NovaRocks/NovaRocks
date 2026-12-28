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
    PlanFilterNode, PlanProjectNode, PlanRepeatNode, PlanTableFunctionNode, PlanWindowNode,
    WindowExpr,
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
    plan.stats.output_size_bytes = Some(27.0);
    plan.stats.rows_known = true;
    plan.stats.cost_estimate = Some(PlannerCostEstimate {
        cpu_cost: 1.0,
        memory_cost: 2.0,
        network_cost: 4.0,
        known: crate::optimizer::statistics::KnownCosts::ALL,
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

    assert_eq!(annotation.key.as_ref(), "optimizer.estimates");
    assert_eq!(
        annotation.value.as_ref(),
        "{rows: 3 (27B), cpu: 1, memory: 2B, network: 4B}"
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
            ordinality: None,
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
            planning: Default::default(),
            local: super::fixtures::direct_window(),
            owns_sort: false,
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
                    exclusion: novarocks_scalar_types::WindowFrameExclusion::NoOthers,
                    source: None,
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
        children: vec![super::fixtures::sorted_input(
            values(vec![input.clone()], vec![vec![literal_int(9)]]),
            vec![],
            vec![sort_item(&input, false, true)],
        )],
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
            ordinality: None,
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
            planning: Default::default(),
            local: super::fixtures::direct_window(),
            owns_sort: false,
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

#[test]
fn standalone_unnest_preserves_unit_input_and_argument_occurrences() {
    use novarocks_physical_plan::StagePlacementPolicy;
    for (sql, expected) in [
        (
            "SELECT pos FROM UNNEST(ARRAY[7,7,9],ARRAY[1,2]) WITH ORDINALITY AS u(x,y,pos)",
            1,
        ),
        (
            "SELECT count(*) FROM UNNEST(ARRAY[7,7,9],ARRAY[1,2]) AS u(x,y)",
            1,
        ),
        (
            "SELECT k FROM UNNEST(MAP(ARRAY[1],ARRAY[random()])) AS u(k,v)",
            1,
        ),
        (
            "SELECT k,v FROM UNNEST(MAP(ARRAY[1],ARRAY[random()])) AS u(k,v)",
            1,
        ),
        ("SELECT * FROM UNNEST(ARRAY[random()]) AS u(x)", 1),
        (
            "SELECT * FROM UNNEST(ARRAY[1,2]) u(x) CROSS JOIN (SELECT * FROM UNNEST(ARRAY[3,4]) v(y)) t",
            2,
        ),
    ] {
        use crate::compiler::{SqlCompileControl, SqlCompileIntent, SqlCompiler};
        let request = crate::testkit::completion::request(
            installed![Collection, Numeric, Aggregate, Value],
            sql,
            SqlCompileIntent::Query,
        );
        let owner = SqlCompiler::start(
            request.try_into_completion().unwrap(),
            &SqlCompileControl::unbounded(),
        )
        .and_then(|progress| progress.into_complete())
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
        let mut units = 0;
        let mut calls = 0;
        for fragment in owner.plan().fragments().values() {
            for node in fragment.nodes().values() {
                match &node.kind {
                    NodeKind::Values { rows } => {
                        assert_eq!(rows.len(), 1, "{sql}");
                        assert!(rows[0].is_empty(), "{sql}");
                        assert!(
                            matches!(fragment.stage_placement(), StagePlacementPolicy::Singleton),
                            "{sql}"
                        );
                        units += 1;
                    }
                    NodeKind::TableFunction {
                        arguments, outputs, ..
                    } => {
                        calls += 1;
                        if sql.contains("UNNEST(MAP(") {
                            assert_eq!(arguments.len(), 1);
                            assert_eq!(outputs.len(), 2);
                        }
                        if sql.contains("7,7,9") {
                            assert_eq!(arguments.len(), 2);
                        }
                    }
                    _ => {}
                }
            }
        }
        assert_eq!((units, calls), (expected, expected), "{sql}");
    }
}
