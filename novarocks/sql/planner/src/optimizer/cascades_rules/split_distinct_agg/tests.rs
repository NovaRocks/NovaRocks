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

//! Inspect the aggregate channels created when the rule splits DISTINCT calls.

use super::*;
use crate::analysis::{ExprKind, OutputColumn, TypedExpr};
use crate::optimizer::memo::Memo;
use crate::optimizer::operator::{AggMode, LogicalAggregateOp, ScanOp};
use crate::planner::optimizer_bridge::scalar::materialize;
use crate::planner::optimizer_bridge::scalar::{
    intern_aggregate_calls, intern_exprs, materialize_aggregate_calls,
};
use crate::planner::payload::AggregateCall;
use arrow::datatypes::DataType;
use std::sync::Arc;

fn test_col_id(name: &str) -> ColumnId {
    match name {
        "x" => ColumnId::new_for_test(1),
        "y" => ColumnId::new_for_test(7),
        "count_distinct_y" => ColumnId::new_for_test(107),
        "a" => ColumnId::new_for_test(2),
        "b" => ColumnId::new_for_test(3),
        "g" => ColumnId::new_for_test(4),
        "name" => ColumnId::new_for_test(5),
        "id" => ColumnId::new_for_test(6),
        "count_distinct_x" => ColumnId::new_for_test(101),
        "count_distinct_a" => ColumnId::new_for_test(102),
        "count_distinct_b" => ColumnId::new_for_test(103),
        "count_distinct_name" => ColumnId::new_for_test(104),
        "array_agg_distinct_x" => ColumnId::new_for_test(105),
        "sum_a" => ColumnId::new_for_test(106),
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
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    }
}

fn col_with_id(name: &str, id: u32) -> TypedExpr {
    let mut expr = col(name);
    let ExprKind::ColumnRef { column_id, .. } = &mut expr.kind else {
        unreachable!("col() must build a ColumnRef");
    };
    *column_id = ColumnId::new_for_test(id);
    expr
}

fn scan_group(memo: &mut Memo) -> usize {
    let m = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalScan(ScanOp {
            database: "db".into(),
            table: crate::planner::table::TableDef {
                name: "t".into(),
                columns: vec![],
                iceberg_row_lineage_metadata_columns: vec![],
                source: crate::compiler::mv_rewrite::test_scan_source(
                    crate::planner::table::SqlScanKind::ConnectorRead,
                ),
            },
            alias: None,
            stats_ref: None,
            columns: vec![],
            predicates: vec![],
            required_columns: None,
            mv_rewritten_from: None,
        }),
        children: vec![],
    };
    memo.new_group(m)
}

fn single_agg(
    memo: &mut Memo,
    group_by: Vec<TypedExpr>,
    aggregates: Vec<AggregateCall>,
    output_columns: Vec<OutputColumn>,
) -> LogicalAggregateOp {
    let mut aggregates = aggregates;
    let mut output_columns = if output_columns.is_empty() {
        default_output_columns(&group_by, &aggregates)
    } else {
        output_columns
    };
    for (idx, expr) in group_by.iter().enumerate() {
        let Some(output) = output_columns.get_mut(idx) else {
            continue;
        };
        if output.column_id == ColumnId::UNSET {
            output.column_id = match &expr.kind {
                ExprKind::ColumnRef { column_id, .. } => *column_id,
                _ => fallback_output_id(idx),
            };
        }
    }
    for (idx, call) in aggregates.iter_mut().enumerate() {
        let output_idx = group_by.len() + idx;
        let Some(output) = output_columns.get_mut(output_idx) else {
            continue;
        };
        let output_id = if output.column_id == ColumnId::UNSET {
            if call.output_column_id == ColumnId::UNSET {
                fallback_output_id(output_idx)
            } else {
                call.output_column_id
            }
        } else {
            output.column_id
        };
        output.column_id = output_id;
        call.output_column_id = output_id;
    }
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

fn count_distinct(arg_name: &str) -> AggregateCall {
    AggregateCall {
        name: "count".into(),
        distinct: true,
        result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        output_column_id: test_col_id(&format!("count_distinct_{arg_name}")),
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col(arg_name)],
            vec![],
            crate::functions::test_resolved_aggregate("count", &[DataType::Int64], true),
        ),
    }
}

fn array_agg_distinct(arg_name: &str) -> AggregateCall {
    AggregateCall {
        name: "array_agg".into(),
        distinct: true,
        result_type: novarocks_scalar_types::FunctionValueType::new(
            DataType::List(Arc::new(arrow::datatypes::Field::new(
                "item",
                DataType::Int64,
                true,
            ))),
            true,
        ),
        output_column_id: test_col_id(&format!("array_agg_distinct_{arg_name}")),
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col(arg_name)],
            vec![],
            crate::functions::test_resolved_aggregate("array_agg", &[DataType::Int64], true),
        ),
    }
}

fn sum_non_distinct(arg_name: &str) -> AggregateCall {
    AggregateCall {
        name: "sum".into(),
        distinct: false,
        result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        output_column_id: test_col_id(&format!("sum_{arg_name}")),
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col(arg_name)],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    }
}

fn fallback_output_id(offset: usize) -> ColumnId {
    ColumnId::new_for_test(1000 + offset as u32)
}

fn default_output_columns(
    group_by: &[TypedExpr],
    aggregates: &[AggregateCall],
) -> Vec<OutputColumn> {
    let mut outputs = Vec::with_capacity(group_by.len() + aggregates.len());
    for (idx, expr) in group_by.iter().enumerate() {
        let (column_id, name) = match &expr.kind {
            ExprKind::ColumnRef {
                column_id, column, ..
            } => (*column_id, column.clone()),
            _ => (fallback_output_id(idx), format!("group_{idx}")),
        };
        outputs.push(OutputColumn {
            column_id,
            name,
            value_type: expr.value_type.clone(),

            is_internal: false,
        });
    }
    for (idx, call) in aggregates.iter().enumerate() {
        outputs.push(OutputColumn {
            column_id: if call.output_column_id == ColumnId::UNSET {
                fallback_output_id(group_by.len() + idx)
            } else {
                call.output_column_id
            },
            name: format!("agg_{idx}"),
            value_type: call.result_type.clone(),

            is_internal: false,
        });
    }
    outputs
}

fn output_column(id: u32, name: &str) -> OutputColumn {
    OutputColumn {
        column_id: ColumnId::new_for_test(id),
        name: name.to_string(),
        value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

        is_internal: false,
    }
}

fn single_agg_with_layout(
    memo: &mut Memo,
    group_by: Vec<TypedExpr>,
    aggregates: Vec<AggregateCall>,
    full_output_columns: Vec<OutputColumn>,
    public_output_columns: Vec<OutputColumn>,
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
        full_output_columns
            .iter()
            .take(group_by.len())
            .cloned()
            .collect(),
        full_output_columns
            .iter()
            .skip(group_by.len())
            .cloned()
            .collect(),
    );
    LogicalAggregateOp::single(group_by, aggregates, output_layout, public_output_columns)
}

fn phase_output_ids(op: &PhysicalHashAggregateOp) -> Vec<ColumnId> {
    op.output_columns
        .iter()
        .map(|output| output.column_id)
        .collect()
}

fn aggregate_call_output_ids(memo: &Memo, op: &PhysicalHashAggregateOp) -> Vec<ColumnId> {
    materialize_aggregate_calls(
        &memo.scalars,
        &op.aggregates,
        &op.output_layout,
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap()
    .iter()
    .map(|call| call.output_column_id)
    .collect()
}

fn assert_hash_aggregate_layout(memo: &Memo, op: &PhysicalHashAggregateOp) {
    assert_eq!(
        op.output_layout.group_key_columns.len(),
        op.group_by.len(),
        "PhysicalHashAggregate group layout must match group_by"
    );
    assert_eq!(
        op.output_layout.aggregate_columns.len(),
        op.aggregates.len(),
        "PhysicalHashAggregate aggregate layout must match aggregate calls"
    );
    assert_eq!(
        op.output_layout
            .aggregate_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        aggregate_call_output_ids(memo, op)
    );
}

#[test]
fn matches_when_any_distinct() {
    let mut memo = Memo::new();
    let op = Operator::LogicalAggregate(single_agg(
        &mut memo,
        vec![],
        vec![count_distinct("x"), sum_non_distinct("a")],
        vec![],
    ));
    assert!(SplitDistinctAgg.matches(&op));
}

#[test]
fn does_not_match_when_no_distinct() {
    let mut memo = Memo::new();
    let op = Operator::LogicalAggregate(single_agg(
        &mut memo,
        vec![],
        vec![sum_non_distinct("a")],
        vec![],
    ));
    assert!(!SplitDistinctAgg.matches(&op));
}

#[test]
fn scalar_json_count_distinct_reuses_the_projected_key_through_four_phases() {
    use novarocks_functions::{FunctionArgument, FunctionArgumentType};
    use novarocks_scalar_types::{DecimalOverflowPolicy, FunctionValueType, ValueLogicalType};

    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut memo = Memo::new();
    memo.function_catalog = Some(sql_catalog![Json, Aggregate].snapshot());
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let input = OutputColumn {
        column_id: memo.factory.create(None, "j".into(), json.clone()),
        name: "j".into(),
        value_type: json.clone(),
        is_internal: false,
    };
    let filter_type = FunctionValueType::new(DataType::Boolean, true);
    let filter = OutputColumn {
        column_id: memo.factory.create(None, "p".into(), filter_type.clone()),
        name: "p".into(),
        value_type: filter_type,
        is_internal: false,
    };
    let column = |output: &OutputColumn| TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: output.column_id,
            qualifier: None,
            column: output.name.clone(),
        },
        value_type: output.value_type.clone(),
    };
    let columns = vec![input.clone(), filter.clone()];
    let child = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
            rows: vec![],
            columns: columns.clone(),
        }),
        children: vec![],
    });
    memo.groups[child].logical_props =
        Some(crate::optimizer::memo::LogicalProperties::new(columns, 0.0));
    let arguments = [FunctionArgument::Value {
        value_type: json.clone(),
        constant: None,
    }];
    let request = novarocks_functions::FunctionBindingRequest {
        arguments: &arguments,
        logical_argument_count: 1,
        expected_result_type: None,
    };
    let count = memo
        .function_catalog()
        .resolve_distinct_aggregate("count", request, &control)
        .unwrap();
    let sibling = memo
        .function_catalog()
        .resolve_aggregate_binding_trusted("count", 1, &arguments, &control)
        .unwrap();
    let create_call = |name: &str, distinct, resolved, output_column_id| {
        let binding = crate::binding::SqlFunctionBinding::from_plan(
            crate::optimizer::BINDING_AUTHORITY,
            resolved,
            DecimalOverflowPolicy::ReportError,
        );
        AggregateCall {
            name: name.into(),
            distinct,
            result_type: crate::functions::aggregate_result_type(&binding).clone(),
            output_column_id,
            source: crate::binding::AggregateArgumentSource::logical_update(
                vec![column(&input)],
                vec![],
                binding,
            ),
        }
    };
    let count = create_call("count", true, count, fallback_output_id(0));
    let sibling = create_call("count", false, sibling, fallback_output_id(1));
    let sibling_binding = sibling.source.binding().clone();
    let agg = single_agg(&mut memo, vec![], vec![count, sibling], vec![]);
    let original_outputs = agg.output_columns.clone();
    let expr = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(agg),
        children: vec![child],
    };
    let mut filtered = expr.clone();
    let Operator::LogicalAggregate(filtered_agg) = &mut filtered.op else {
        unreachable!();
    };
    filtered_agg.aggregates[0]
        .source
        .set_filter(Some(&column(&filter)));
    let previous_groups = memo.groups.len();
    assert!(
        SplitDistinctAgg
            .apply(&filtered, &mut memo, &control)
            .unwrap()
            .is_empty()
    );
    assert_eq!(memo.groups.len(), previous_groups);
    let alternatives = SplitDistinctAgg.apply(&expr, &mut memo, &control).unwrap();
    assert_eq!(alternatives.len(), 1);
    let result = &alternatives[0];
    let Operator::PhysicalHashAggregate(global) = &result.op else {
        panic!("expected GLOBAL aggregate");
    };
    assert_eq!(global.mode, AggMode::Global);
    assert_eq!(
        global.state_inputs,
        [
            Some(global.output_layout.aggregate_columns[0].column_id),
            Some(global.output_layout.aggregate_columns[1].column_id)
        ]
    );
    assert_eq!(global.output_columns.len(), original_outputs.len());
    for (actual, expected) in global.output_columns.iter().zip(&original_outputs) {
        assert_eq!(actual.column_id, expected.column_id);
        assert_eq!(actual.name, expected.name);
        assert_eq!(actual.value_type, expected.value_type);
        assert_eq!(actual.is_internal, expected.is_internal);
    }
    let assert_count = |agg: &PhysicalHashAggregateOp| {
        let selected = &agg.aggregates[0].source.binding().selected;
        let [FunctionArgumentType::Value(value)] = selected.argument_types.as_ref() else {
            panic!("expected one selected key");
        };
        assert_eq!(value.data_type(), &DataType::BinaryView);
        assert_eq!(value.logical_type(), ValueLogicalType::Physical);
        assert!(value.nullable());
    };
    assert_count(global);
    let local_distinct = &memo.groups[result.children[0]].physical_exprs[0];
    let Operator::PhysicalHashAggregate(distinct_local) = &local_distinct.op else {
        panic!("expected DISTINCT_LOCAL aggregate");
    };
    assert_eq!(distinct_local.mode, AggMode::DistinctLocal);
    assert_eq!(
        distinct_local.state_inputs,
        [
            None,
            Some(distinct_local.output_layout.aggregate_columns[1].column_id)
        ]
    );
    assert_count(distinct_local);
    let [key_ref] = distinct_local.aggregates[0].source.arguments() else {
        panic!("expected one DISTINCT_LOCAL update key");
    };
    let ScalarNode::ColumnRef(key_id) = memo.scalars.node(*key_ref) else {
        panic!("expected projected JSON key reference");
    };
    assert_ne!(*key_id, input.column_id);
    let mut phase_group = local_distinct.children[0];
    for mode in [AggMode::DistinctGlobal, AggMode::Local] {
        let expression = &memo.groups[phase_group].physical_exprs[0];
        let Operator::PhysicalHashAggregate(phase) = &expression.op else {
            panic!("expected grouping aggregate");
        };
        assert_eq!(phase.mode, mode);
        let [group_key] = phase.group_by.as_slice() else {
            panic!("expected one grouping key");
        };
        assert!(matches!(memo.scalars.node(*group_key), ScalarNode::ColumnRef(id) if id == key_id));
        assert_eq!(
            memo.scalars.value_type(*group_key).data_type(),
            &DataType::BinaryView
        );
        assert!(std::ptr::eq(
            phase.aggregates[0].source.binding().resolved(),
            sibling_binding.resolved(),
        ));
        phase_group = expression.children[0];
    }
    let project = &memo.groups[phase_group].physical_exprs[0];
    let Operator::PhysicalProject(projection) = &project.op else {
        panic!("expected canonical key projection");
    };
    assert_eq!(project.children, [child]);
    let item = projection
        .items
        .iter()
        .find(|item| item.output_column_id == *key_id)
        .unwrap();
    let ScalarNode::FunctionCall { args, binding, .. } = memo.scalars.node(item.expr) else {
        panic!("expected the installed JSON key projection");
    };
    assert_eq!(
        binding.function_id.as_str(),
        novarocks_functions::json_canonical::VIEW_FUNCTION_ID
    );
    assert!(
        matches!(memo.scalars.node(args[0]), ScalarNode::ColumnRef(id) if *id == input.column_id)
    );
}

#[test]
fn apply_skips_multi_arg_distinct() {
    let mut memo = Memo::new();
    let scan_group = scan_group(&mut memo);
    let resolved = crate::functions::test_resolved_aggregate(
        "regr_slope",
        &[DataType::Float64, DataType::Float64],
        true,
    );
    let arguments = ["y", "x"].map(|name| {
        let mut argument = col(name);
        argument.value_type =
            novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true);
        argument
    });
    let aggregate = AggregateCall {
        name: "regr_slope".to_string(),
        distinct: true,
        result_type: crate::functions::aggregate_result_type(&resolved).clone(),
        output_column_id: test_col_id("regr_slope_y_x"),
        source: crate::binding::AggregateArgumentSource::uncertified(
            arguments.to_vec(),
            Vec::new(),
            resolved,
        ),
    };
    let expression = MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            Vec::new(),
            vec![aggregate],
            Vec::new(),
        )),
        children: vec![scan_group],
    };

    assert!(
        SplitDistinctAgg
            .apply(
                &expression,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn apply_skips_distinct_on_different_cols() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![],
            vec![count_distinct("a"), count_distinct("b")],
            vec![],
        )),
        children: vec![sg],
    };
    assert!(
        SplitDistinctAgg
            .apply(
                &mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn mixed_distinct_only_merges_the_declared_ordinary_extremum() {
    use crate::binding::{AggregateArgumentSource, SqlFunctionBinding};
    use crate::functions::{aggregate_result_type, test_resolved_aggregate};
    // SELECT [g,] count(DISTINCT y), min(x[, 2]) FROM t [GROUP BY g]
    for grouped in [true, false] {
        for (top_n, foreign) in [(false, false), (true, false), (false, true)] {
            let mut memo = Memo::new();
            let child = scan_group(&mut memo);
            let mut args = vec![col("x")];
            if top_n {
                args.push(TypedExpr {
                    kind: ExprKind::Literal(crate::analysis::LiteralValue::Int(2)),
                    value_type: novarocks_functions::FunctionValueType::new(DataType::Int64, false),
                });
            }
            let mut binding =
                test_resolved_aggregate("min", &vec![DataType::Int64; args.len()], false);
            if foreign {
                let mut selected = binding.resolved().clone();
                selected.function_id =
                    novarocks_functions::FunctionId::try_new("foreign.aggregate/min/v1").unwrap();
                binding =
                    SqlFunctionBinding::from_test(selected, binding.decimal_overflow_policy());
            }
            let min = AggregateCall {
                name: "min".into(),
                distinct: false,
                result_type: aggregate_result_type(&binding).clone(),
                output_column_id: ColumnId::new_for_test(203),
                source: AggregateArgumentSource::uncertified(args, vec![], binding),
            };
            let expr = MExpr {
                id: memo.next_expr_id(),
                op: Operator::LogicalAggregate(single_agg(
                    &mut memo,
                    if grouped { vec![col("g")] } else { Vec::new() },
                    vec![count_distinct("y"), min],
                    Vec::new(),
                )),
                children: vec![child],
            };
            let candidates = SplitDistinctAgg
                .apply(
                    &expr,
                    &mut memo,
                    &crate::compiler::SqlCompileControl::unbounded(),
                )
                .unwrap();
            assert_eq!(
                candidates.len(),
                usize::from(!foreign && !top_n),
                "grouped={grouped} top_n={top_n} foreign={foreign}"
            );
        }
    }
}

#[test]
fn mixed_distinct_preserves_both_regression_coordinates_before_merging() {
    use crate::functions::{aggregate_result_type, test_resolved_aggregate};
    for name in ["regr_slope", "regr_intercept"] {
        let mut memo = Memo::new();
        let child = scan_group(&mut memo);
        let mut y = col("y");
        let mut x = col("x");
        for coordinate in [&mut y, &mut x] {
            coordinate.value_type =
                novarocks_scalar_types::FunctionValueType::new(DataType::Float64, true);
        }
        let mut count = count_distinct("y");
        count.source = crate::binding::AggregateArgumentSource::uncertified(
            vec![y.clone()],
            vec![],
            test_resolved_aggregate("count", &[DataType::Float64], true),
        );
        let binding = test_resolved_aggregate(name, &[DataType::Float64, DataType::Float64], false);
        let regression = AggregateCall {
            name: name.into(),
            distinct: false,
            result_type: aggregate_result_type(&binding).clone(),
            output_column_id: ColumnId::new_for_test(203),
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![y, x],
                vec![],
                binding,
            ),
        };
        let expr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalAggregate(single_agg(
                &mut memo,
                vec![col("g")],
                vec![count, regression],
                Vec::new(),
            )),
            children: vec![child],
        };
        let alternatives = SplitDistinctAgg
            .apply(
                &expr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        let [root] = alternatives.as_slice() else {
            panic!("expected one grouped split")
        };
        let merge = &memo.groups[root.children[0]].physical_exprs[0];
        let update = &memo.groups[merge.children[0]].physical_exprs[0];
        let Operator::LogicalAggregate(original) = &expr.op else {
            unreachable!()
        };
        let arguments = original.aggregates[1].source.arguments();
        assert_eq!(arguments.len(), 2);
        assert_ne!(arguments[0], arguments[1]);
        for (node, mode, index) in [
            (&update.op, AggMode::Local, 0),
            (&merge.op, AggMode::DistinctGlobal, 0),
            (&root.op, AggMode::Global, 1),
        ] {
            let Operator::PhysicalHashAggregate(stage) = node else {
                panic!("expected aggregate")
            };
            assert_eq!(stage.mode, mode);
            assert_eq!(stage.aggregates[index].name, name);
            assert_eq!(stage.aggregates[index].source.arguments(), arguments);
            assert_eq!(stage.state_inputs[index].is_some(), mode != AggMode::Local);
        }
    }
}

#[test]
fn apply_skips_non_distinct_order_sensitive_aggregate() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("g")],
            vec![
                AggregateCall {
                    name: "array_agg".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::List(Arc::new(arrow::datatypes::Field::new(
                            "item",
                            DataType::Int64,
                            true,
                        ))),
                        true,
                    ),
                    output_column_id: fallback_output_id(1),
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![col("name")],
                        vec![crate::analysis::SortItem {
                            expr: col("id"),
                            asc: true,
                            nulls_first: true,
                        }],
                        crate::functions::test_resolved_aggregate(
                            "array_agg",
                            &[DataType::Int64],
                            false,
                        ),
                    ),
                },
                count_distinct("name"),
            ],
            vec![],
        )),
        children: vec![sg],
    };
    assert!(
        SplitDistinctAgg
            .apply(
                &mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn apply_skips_distinct_order_sensitive_aggregate() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("g")],
            vec![AggregateCall {
                name: "array_agg".into(),
                distinct: true,
                result_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::List(Arc::new(arrow::datatypes::Field::new(
                        "item",
                        DataType::Int64,
                        true,
                    ))),
                    true,
                ),
                output_column_id: fallback_output_id(1),
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![col("name")],
                    vec![crate::analysis::SortItem {
                        expr: col("id"),
                        asc: true,
                        nulls_first: true,
                    }],
                    crate::functions::test_resolved_aggregate(
                        "array_agg",
                        &[DataType::Int64],
                        true,
                    ),
                ),
            }],
            vec![],
        )),
        children: vec![sg],
    };
    assert!(
        SplitDistinctAgg
            .apply(
                &mexpr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded()
            )
            .unwrap()
            .is_empty()
    );
}

#[test]
fn extracts_distinct_col_for_same_col_multi_distinct() {
    // count(distinct x) + sum(distinct x) -- same col. Accepts both.
    let sum_distinct_x = AggregateCall {
        name: "sum".into(),
        distinct: true,
        result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
        output_column_id: fallback_output_id(1),
        source: crate::binding::AggregateArgumentSource::uncertified(
            vec![col("x")],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], true),
        ),
    };
    let mut memo = Memo::new();
    let calls = intern_aggregate_calls(
        &mut memo.scalars,
        &[count_distinct("x"), sum_distinct_x],
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let col_out = extract_single_distinct_col(&memo.scalars, &calls);
    assert!(
        col_out.is_some(),
        "expected Some for same-column multi-DISTINCT"
    );
    let col_out = materialize(
        &memo.scalars,
        col_out.unwrap(),
        crate::optimizer::test_optimizer_control(),
    )
    .unwrap();
    let ExprKind::ColumnRef { column, .. } = &col_out.kind else {
        panic!("expected ColumnRef");
    };
    assert_eq!(column, "x");
}

#[test]
fn three_phase_chain_with_group_by() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("g")],
            vec![count_distinct("x"), sum_non_distinct("a")],
            vec![
                OutputColumn {
                    column_id: ColumnId::UNSET,
                    name: "g".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::UNSET,
                    name: "count(distinct x)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::UNSET,
                    name: "sum(a)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
        )),
        children: vec![sg],
    };
    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1, "expected one multi-phase alternative");

    // Top: GLOBAL, group_by=[g], aggregates[0] = count(distinct x), aggregates[1] = sum(a) (merge)
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL PhysicalHashAggregate, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(top.group_by.len(), 1, "GLOBAL group_by is just [g]");
    assert_eq!(top.aggregates.len(), 2);
    assert_eq!(top.aggregates[0].name, "count");
    // distinct=true is preserved so the display name matches what PROJECT looks up.
    assert!(top.aggregates[0].distinct);
    assert_eq!(
        top.state_inputs,
        [None, Some(top.output_layout.aggregate_columns[1].column_id)]
    );

    let Operator::LogicalAggregate(original) = &mexpr.op else {
        unreachable!();
    };
    // Final phases publish the statement's complete bound results. COUNT
    // remains required even when its input is empty; SUM remains nullable.
    assert_eq!(
        top.output_layout.aggregate_columns[0].value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    assert_eq!(
        top.output_layout.aggregate_columns[1].value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    for (actual, declared) in top
        .output_layout
        .aggregate_columns
        .iter()
        .zip(&original.output_layout.aggregate_columns)
    {
        assert_eq!(actual.value_type, declared.value_type);
        assert_eq!(actual.column_id, declared.column_id);
    }

    // Follow chain: GLOBAL -> DISTINCT_GLOBAL -> LOCAL -> scan
    assert_eq!(out[0].children.len(), 1);
    let dg_group = &memo.groups[out[0].children[0]];
    let dg = match &dg_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_GLOBAL, got {:?}", other),
    };
    assert!(matches!(dg.mode, AggMode::DistinctGlobal));
    assert_eq!(dg.group_by.len(), 2, "DG group_by is [g, x]");
    assert_eq!(dg.aggregates.len(), 1); // only sum(a); count(distinct x) is folded into grouping
    assert_eq!(
        dg.state_inputs,
        [Some(dg.output_layout.aggregate_columns[0].column_id)]
    );
    assert_eq!(dg_group.physical_exprs[0].children.len(), 1);

    let local_group = &memo.groups[dg_group.physical_exprs[0].children[0]];
    let local = match &local_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected LOCAL, got {:?}", other),
    };
    assert!(matches!(local.mode, AggMode::Local));
    assert_eq!(local.group_by.len(), 2, "LOCAL group_by is [g, x]");
    assert_eq!(local.aggregates.len(), 1);
    assert_eq!(local.state_inputs, [None]);
    assert_eq!(local_group.physical_exprs[0].children, vec![sg]);
}

#[test]
fn three_phase_deduplicates_group_key_that_is_distinct_arg() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("x")],
            vec![count_distinct("x")],
            vec![],
        )),
        children: vec![sg],
    };
    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1, "expected one multi-phase alternative");

    let dg_group = &memo.groups[out[0].children[0]];
    let dg = match &dg_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_GLOBAL, got {:?}", other),
    };
    assert!(matches!(dg.mode, AggMode::DistinctGlobal));
    assert_eq!(dg.group_by.len(), 1);
    assert_eq!(dg.output_layout.group_key_columns.len(), 1);
    let dg_ids = dg
        .output_columns
        .iter()
        .map(|column| column.column_id)
        .collect::<std::collections::HashSet<_>>();
    assert_eq!(dg_ids.len(), dg.output_columns.len());

    let local_group = &memo.groups[dg_group.physical_exprs[0].children[0]];
    let local = match &local_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected LOCAL, got {:?}", other),
    };
    assert!(matches!(local.mode, AggMode::Local));
    assert_eq!(local.group_by.len(), 1);
    assert_eq!(local.output_layout.group_key_columns.len(), 1);
}

#[test]
fn three_phase_rebinds_existing_distinct_key_by_position() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("x"), col("g")],
            vec![count_distinct("x")],
            vec![],
        )),
        children: vec![sg],
    };
    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1, "expected one multi-phase alternative");

    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL PhysicalHashAggregate, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(top.group_by.len(), 2);
    assert_eq!(top.aggregates.len(), 1);
    let arg = top.aggregates[0]
        .source
        .arguments()
        .first()
        .copied()
        .expect("distinct arg");
    let ScalarNode::ColumnRef(column_id) = memo.scalars.node(arg) else {
        panic!("expected distinct arg to be ColumnRef");
    };
    assert_eq!(
        *column_id,
        test_col_id("x"),
        "count(distinct x) must not rebind to the trailing group key"
    );
}

#[test]
fn three_phase_top_preserves_pruned_public_outputs() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let group_output = output_column(40, "g_hidden");
    let count_output = output_column(41, "count_distinct_x");
    let sum_output = output_column(42, "sum_a_hidden");
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg_with_layout(
            &mut memo,
            vec![col_with_id("g", 4)],
            vec![
                AggregateCall {
                    name: "count".into(),
                    distinct: true,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: count_output.column_id,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![col_with_id("x", 5)],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            true,
                        ),
                    ),
                },
                AggregateCall {
                    name: "sum".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                    output_column_id: sum_output.column_id,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![col_with_id("a", 6)],
                        vec![],
                        crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                    ),
                },
            ],
            vec![
                group_output.clone(),
                count_output.clone(),
                sum_output.clone(),
            ],
            vec![count_output.clone()],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL PhysicalHashAggregate, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(phase_output_ids(top), vec![count_output.column_id]);
    assert_eq!(
        top.output_layout
            .group_key_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        vec![group_output.column_id]
    );
    assert_eq!(
        top.output_layout
            .aggregate_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        vec![count_output.column_id, sum_output.column_id]
    );
}

#[test]
fn three_phase_intermediate_outputs_use_group_layout_id_and_distinct_input_id() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let g = col_with_id("g", 4);
    let x = col_with_id("x", 5);
    let a = col_with_id("a", 6);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![g],
            vec![
                AggregateCall {
                    name: "count".into(),
                    distinct: true,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: ColumnId::new_for_test(7),
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![x],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            true,
                        ),
                    ),
                },
                AggregateCall {
                    name: "sum".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                    output_column_id: ColumnId::new_for_test(8),
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![a],
                        vec![],
                        crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                    ),
                },
            ],
            vec![
                OutputColumn {
                    column_id: ColumnId::new_for_test(9),
                    name: "g_alias".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::new_for_test(7),
                    name: "count(distinct x)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::new_for_test(8),
                    name: "sum(a)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL, got {:?}", other),
    };
    let dg_group = &memo.groups[out[0].children[0]];
    let dg = match &dg_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_GLOBAL, got {:?}", other),
    };
    let local_group = &memo.groups[dg_group.physical_exprs[0].children[0]];
    let local = match &local_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected LOCAL, got {:?}", other),
    };

    let expected = vec![
        ColumnId::new_for_test(9),
        ColumnId::new_for_test(5),
        ColumnId::new_for_test(8),
    ];
    let top_group_id = match memo.scalars.node(top.group_by[0]) {
        ScalarNode::ColumnRef(column_id) => *column_id,
        other => panic!("expected top group_by ColumnRef, got {other:?}"),
    };
    assert_eq!(top_group_id, ColumnId::new_for_test(9));
    assert_eq!(
        dg.output_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(
        local
            .output_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        expected
    );
}

#[test]
fn three_phase_preserves_same_column_multi_distinct_outputs() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![col("g")],
            vec![
                array_agg_distinct("x"),
                count_distinct("x"),
                sum_non_distinct("a"),
            ],
            vec![],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL PhysicalHashAggregate, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(top.aggregates.len(), 3);
    assert_eq!(top.aggregates[0].name, "array_agg");
    assert!(top.aggregates[0].distinct);
    assert_eq!(top.aggregates[1].name, "sum");
    assert!(!top.aggregates[1].distinct);
    assert_eq!(top.aggregates[2].name, "count");
    assert!(top.aggregates[2].distinct);
    assert_eq!(
        top.state_inputs,
        [
            None,
            Some(top.output_layout.aggregate_columns[1].column_id),
            None
        ]
    );
    assert_hash_aggregate_layout(&memo, top);
}

#[test]
fn four_phase_rejects_unproven_states_and_preserves_count_and_largeint_states() {
    use novarocks_functions::FunctionArgument;
    use novarocks_scalar_types::{FunctionValueType, ValueLogicalType};

    for (name, source) in [
        ("count", FunctionValueType::new(DataType::Int64, false)),
        ("count", FunctionValueType::new(DataType::Int64, true)),
        (
            "any_value",
            FunctionValueType::try_with_logical_type(
                DataType::LargeBinary,
                false,
                ValueLogicalType::Json,
            )
            .unwrap(),
        ),
        (
            "sum",
            FunctionValueType::try_with_logical_type(
                DataType::FixedSizeBinary(16),
                false,
                ValueLogicalType::LargeInt,
            )
            .unwrap(),
        ),
    ] {
        let arguments = [FunctionArgument::Value {
            value_type: source.clone(),
            constant: None,
        }];
        let resolved = sql_catalog![Aggregate]
            .resolve_aggregate_binding_trusted(
                name,
                1,
                &arguments,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        let resolved = crate::binding::SqlFunctionBinding::from_plan(
            crate::binding::PlanBindingAuthority::Optimizer(crate::optimizer::BindingAuthority(())),
            resolved,
            novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        );
        let result = crate::functions::aggregate_result_type(&resolved).clone();
        let state = crate::functions::aggregate_selection(&resolved)
            .intermediate_type
            .clone();
        if name == "count" {
            assert_eq!(state, FunctionValueType::new(DataType::Int64, false));
        }
        let input = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: test_col_id("a"),
                qualifier: None,
                column: "a".into(),
            },
            value_type: source.clone(),
        };
        let call = AggregateCall {
            name: name.into(),
            distinct: false,
            result_type: result.clone(),
            output_column_id: ColumnId(202),
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![input],
                vec![],
                resolved.clone(),
            ),
        };
        let count = count_distinct("x");
        let count_result = crate::functions::aggregate_result_type(count.source.binding()).clone();
        let columns = vec![
            OutputColumn {
                column_id: count.output_column_id,
                name: "count(distinct x)".into(),
                value_type: count_result,
                is_internal: false,
            },
            OutputColumn {
                column_id: ColumnId(202),
                name: format!("{name}(a)"),
                value_type: result.clone(),
                is_internal: false,
            },
        ];
        let mut memo = Memo::new();
        let id = memo.next_expr_id();
        let child = memo.new_group(MExpr {
            id,
            op: Operator::LogicalValues(crate::optimizer::operator::ValuesOp {
                rows: vec![],
                columns: vec![
                    output_column(1, "x"),
                    OutputColumn {
                        column_id: test_col_id("a"),
                        name: "a".into(),
                        value_type: source,
                        is_internal: false,
                    },
                ],
            }),
            children: vec![],
        });
        let aggregate = single_agg(&mut memo, vec![], vec![count, call], columns);
        let expr = MExpr {
            id: memo.next_expr_id(),
            op: Operator::LogicalAggregate(aggregate.clone()),
            children: vec![child],
        };
        let alternatives = SplitDistinctAgg
            .apply(
                &expr,
                &mut memo,
                &crate::compiler::SqlCompileControl::unbounded(),
            )
            .unwrap();
        if name == "any_value" {
            // An opaque state without an ordinary merge law cannot cross phases.
            assert!(alternatives.is_empty());
            continue;
        }
        assert_eq!(alternatives.len(), 1);
        let Operator::PhysicalHashAggregate(global) = &alternatives[0].op else {
            panic!("GLOBAL");
        };
        assert_eq!(global.output_layout.aggregate_columns[1].value_type, result);
        assert_eq!(global.output_columns[1].value_type, result);
        let mut group = alternatives[0].children[0];
        for (mode, ordinal) in [
            (AggMode::DistinctLocal, 1),
            (AggMode::DistinctGlobal, 0),
            (AggMode::Local, 0),
        ] {
            let expression = &memo.groups[group].physical_exprs[0];
            let Operator::PhysicalHashAggregate(phase) = &expression.op else {
                panic!("aggregate phase");
            };
            assert_eq!(phase.mode, mode);
            assert_eq!(
                phase.output_layout.aggregate_columns[ordinal].value_type,
                state
            );
            assert!(std::ptr::eq(
                phase.aggregates[ordinal].source.binding().resolved(),
                resolved.resolved()
            ));
            group = expression.children[0];
        }
        // Even when the public result is pruned, the selected result has
        // an exact domain; absence of a layout name never becomes Null.
        let mut pruned = aggregate.clone();
        pruned.output_layout.aggregate_columns.clear();
        let projected = aggregate_output_columns(
            &memo.scalars,
            &pruned,
            &aggregate.aggregates[1..],
            &[1],
            PhaseOutput::Result,
        );
        assert_eq!(projected[0].value_type, result);
    }
}

#[test]
fn four_phase_chain_when_scalar() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![],
            vec![count_distinct("x"), sum_non_distinct("a")],
            vec![
                OutputColumn {
                    column_id: ColumnId::UNSET,
                    name: "count(distinct x)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::UNSET,
                    name: "sum(a)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
        )),
        children: vec![sg],
    };
    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);

    // Top: GLOBAL, scalar, [count(x) merge, sum(a) merge]
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(top.group_by.len(), 0);
    assert_eq!(top.aggregates.len(), 2);
    assert_eq!(
        top.state_inputs,
        [
            Some(top.output_layout.aggregate_columns[0].column_id),
            Some(top.output_layout.aggregate_columns[1].column_id)
        ]
    );

    let Operator::LogicalAggregate(original) = &mexpr.op else {
        unreachable!();
    };
    // Final phases publish the statement's complete bound results. COUNT
    // remains required even when its input is empty; SUM remains nullable.
    assert_eq!(
        top.output_layout.aggregate_columns[0].value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
    );
    assert_eq!(
        top.output_layout.aggregate_columns[1].value_type,
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),
    );
    for (actual, declared) in top
        .output_layout
        .aggregate_columns
        .iter()
        .zip(&original.output_layout.aggregate_columns)
    {
        assert_eq!(actual.value_type, declared.value_type);
        assert_eq!(actual.column_id, declared.column_id);
    }

    // DISTINCT_LOCAL: scalar, [count(x) update, sum(a) merge]
    let dl_group = &memo.groups[out[0].children[0]];
    let dl = match &dl_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_LOCAL, got {:?}", other),
    };
    assert!(matches!(dl.mode, AggMode::DistinctLocal));
    assert_eq!(dl.group_by.len(), 0);
    assert_eq!(
        dl.state_inputs,
        [None, Some(dl.output_layout.aggregate_columns[1].column_id)]
    );

    // DISTINCT_GLOBAL: group_by=[x], [sum(a) merge]
    let dg_group = &memo.groups[dl_group.physical_exprs[0].children[0]];
    let dg = match &dg_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_GLOBAL, got {:?}", other),
    };
    assert!(matches!(dg.mode, AggMode::DistinctGlobal));
    assert_eq!(dg.group_by.len(), 1);
    assert_eq!(
        dg.state_inputs,
        [Some(dg.output_layout.aggregate_columns[0].column_id)]
    );

    // LOCAL: group_by=[x], [sum(a) update]
    let local_group = &memo.groups[dg_group.physical_exprs[0].children[0]];
    let local = match &local_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected LOCAL, got {:?}", other),
    };
    assert!(matches!(local.mode, AggMode::Local));
    assert_eq!(local.group_by.len(), 1);
    assert_eq!(local.state_inputs, [None]);
    assert_eq!(local_group.physical_exprs[0].children, vec![sg]);
}

#[test]
fn four_phase_top_preserves_pruned_public_outputs() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let count_output = output_column(51, "count_distinct_x");
    let sum_output = output_column(52, "sum_a_hidden");
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg_with_layout(
            &mut memo,
            vec![],
            vec![
                AggregateCall {
                    name: "count".into(),
                    distinct: true,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: count_output.column_id,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![col_with_id("x", 5)],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            true,
                        ),
                    ),
                },
                AggregateCall {
                    name: "sum".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                    output_column_id: sum_output.column_id,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![col_with_id("a", 6)],
                        vec![],
                        crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                    ),
                },
            ],
            vec![count_output.clone(), sum_output.clone()],
            vec![count_output.clone()],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL PhysicalHashAggregate, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(phase_output_ids(top), vec![count_output.column_id]);
    assert!(top.output_layout.group_key_columns.is_empty());
    assert_eq!(
        top.output_layout
            .aggregate_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        vec![count_output.column_id, sum_output.column_id]
    );
}

#[test]
fn four_phase_layout_tracks_phase_aggregate_order_when_distinct_is_last() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let x = col_with_id("x", 5);
    let a = col_with_id("a", 6);
    let b = col_with_id("b", 7);
    let sum_output = ColumnId::new_for_test(20);
    let count_output = ColumnId::new_for_test(21);
    let distinct_output = ColumnId::new_for_test(22);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![],
            vec![
                AggregateCall {
                    name: "sum".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                    output_column_id: sum_output,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![a],
                        vec![],
                        crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                    ),
                },
                AggregateCall {
                    name: "count".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: count_output,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![b],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            false,
                        ),
                    ),
                },
                AggregateCall {
                    name: "count".into(),
                    distinct: true,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: distinct_output,
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![x],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            true,
                        ),
                    ),
                },
            ],
            vec![
                OutputColumn {
                    column_id: sum_output,
                    name: "sum(a)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: count_output,
                    name: "count(b)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: distinct_output,
                    name: "count(distinct x)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let top = match &out[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected GLOBAL, got {:?}", other),
    };
    assert!(matches!(top.mode, AggMode::Global));
    assert_eq!(
        top.state_inputs,
        [
            Some(top.output_layout.aggregate_columns[0].column_id),
            Some(top.output_layout.aggregate_columns[1].column_id),
            Some(top.output_layout.aggregate_columns[2].column_id)
        ]
    );
    assert_hash_aggregate_layout(&memo, top);
    assert_eq!(
        aggregate_call_output_ids(&memo, top),
        vec![distinct_output, sum_output, count_output]
    );
    assert_eq!(
        top.output_layout
            .aggregate_columns
            .iter()
            .map(|output| output.column_id)
            .collect::<Vec<_>>(),
        vec![distinct_output, sum_output, count_output]
    );
    assert_eq!(
        phase_output_ids(top),
        vec![sum_output, count_output, distinct_output]
    );

    let dl_group = &memo.groups[out[0].children[0]];
    let dl = match &dl_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_LOCAL, got {:?}", other),
    };
    assert_hash_aggregate_layout(&memo, dl);
    assert_eq!(
        phase_output_ids(dl),
        vec![distinct_output, sum_output, count_output]
    );

    let dg_group = &memo.groups[dl_group.physical_exprs[0].children[0]];
    let dg = match &dg_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_GLOBAL, got {:?}", other),
    };
    assert_hash_aggregate_layout(&memo, dg);
    assert_eq!(
        phase_output_ids(dg),
        vec![ColumnId::new_for_test(5), sum_output, count_output]
    );

    let local_group = &memo.groups[dg_group.physical_exprs[0].children[0]];
    let local = match &local_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected LOCAL, got {:?}", other),
    };
    assert_hash_aggregate_layout(&memo, local);
    assert_eq!(
        phase_output_ids(local),
        vec![ColumnId::new_for_test(5), sum_output, count_output]
    );
}

#[test]
fn four_phase_intermediate_outputs_preserve_distinct_input_id() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let x = col_with_id("x", 5);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![],
            vec![AggregateCall {
                name: "count".into(),
                distinct: true,
                result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
                output_column_id: ColumnId::new_for_test(8),
                source: crate::binding::AggregateArgumentSource::uncertified(
                    vec![x],
                    vec![],
                    crate::functions::test_resolved_aggregate("count", &[DataType::Int64], true),
                ),
            }],
            vec![OutputColumn {
                column_id: ColumnId::new_for_test(8),
                name: "count(distinct x)".into(),
                value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int64, true),

                is_internal: false,
            }],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let dl_group = &memo.groups[out[0].children[0]];
    let dg_group = &memo.groups[dl_group.physical_exprs[0].children[0]];
    let dg = match &dg_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_GLOBAL, got {:?}", other),
    };
    let local_group = &memo.groups[dg_group.physical_exprs[0].children[0]];
    let local = match &local_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected LOCAL, got {:?}", other),
    };

    assert_eq!(
        dg.output_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        vec![ColumnId::new_for_test(5)]
    );
    assert_eq!(
        local
            .output_columns
            .iter()
            .map(|c| c.column_id)
            .collect::<Vec<_>>(),
        vec![ColumnId::new_for_test(5)]
    );
}

#[test]
fn four_phase_rebinds_distinct_update_args_to_phase_output_id() {
    let mut memo = Memo::new();
    let sg = scan_group(&mut memo);
    let x_phase = col_with_id("x", 5);
    let x_duplicate = col_with_id("x", 5);
    let a = col_with_id("a", 6);
    let id = memo.next_expr_id();
    let mexpr = MExpr {
        id,
        op: Operator::LogicalAggregate(single_agg(
            &mut memo,
            vec![],
            vec![
                AggregateCall {
                    name: "count".into(),
                    distinct: true,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: ColumnId::new_for_test(8),
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![x_phase],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            true,
                        ),
                    ),
                },
                AggregateCall {
                    name: "sum".into(),
                    distinct: false,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),
                    output_column_id: ColumnId::new_for_test(9),
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![a],
                        vec![],
                        crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
                    ),
                },
                AggregateCall {
                    name: "count".into(),
                    distinct: true,
                    result_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        false,
                    ),
                    output_column_id: ColumnId::new_for_test(10),
                    source: crate::binding::AggregateArgumentSource::uncertified(
                        vec![x_duplicate],
                        vec![],
                        crate::functions::test_resolved_aggregate(
                            "count",
                            &[DataType::Int64],
                            true,
                        ),
                    ),
                },
            ],
            vec![
                OutputColumn {
                    column_id: ColumnId::new_for_test(8),
                    name: "count(distinct x)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::new_for_test(9),
                    name: "sum(a)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
                OutputColumn {
                    column_id: ColumnId::new_for_test(10),
                    name: "count(distinct x)".into(),
                    value_type: novarocks_scalar_types::FunctionValueType::new(
                        DataType::Int64,
                        true,
                    ),

                    is_internal: false,
                },
            ],
        )),
        children: vec![sg],
    };

    let out = SplitDistinctAgg
        .apply(
            &mexpr,
            &mut memo,
            &crate::compiler::SqlCompileControl::unbounded(),
        )
        .unwrap();
    assert_eq!(out.len(), 1);
    let dl_group = &memo.groups[out[0].children[0]];
    let dl = match &dl_group.physical_exprs[0].op {
        Operator::PhysicalHashAggregate(p) => p,
        other => panic!("expected DISTINCT_LOCAL, got {:?}", other),
    };

    let distinct_arg_ids = dl
        .aggregates
        .iter()
        .filter(|call| call.distinct)
        .map(|call| {
            match materialize(
                &memo.scalars,
                call.source.arguments()[0],
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap()
            .kind
            {
                ExprKind::ColumnRef { column_id, .. } => column_id,
                other => panic!("expected ColumnRef arg, got {:?}", other),
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        distinct_arg_ids,
        vec![ColumnId::new_for_test(5), ColumnId::new_for_test(5)]
    );
}

#[test]
fn distinct_rebind_preserves_authored_origin_and_never_certifies_state_only() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut arena = crate::optimizer::scalar::ScalarArena::with_constant_policy(
        crate::constant::test_constant_policy(),
    );
    let arguments = intern_exprs(&mut arena, &[col("x"), col("a")], &control).unwrap();
    let original = arguments[0];
    let phase_output = arguments[1];
    let binding = crate::functions::test_resolved_aggregate("count", &[DataType::Int64], true);
    for authored in [false, true] {
        let source = if authored {
            crate::binding::AggregateArgumentSource::logical_update(
                vec![original],
                vec![],
                binding.clone(),
            )
        } else {
            crate::binding::AggregateArgumentSource::uncertified(
                vec![original],
                vec![],
                binding.clone(),
            )
        };
        let original_binding = source.binding().clone();
        let rebound = rebind_distinct_arg_to_phase_output(
            ScalarAggregateSpec {
                output_column_id: test_col_id("count_distinct_x"),
                name: "count".to_string(),
                distinct: true,
                source,
            },
            phase_output,
        );
        assert_eq!(rebound.source.arguments(), &[phase_output]);
        assert_eq!(rebound.source.logical_parts().is_some(), authored);
        assert!(std::ptr::eq(
            rebound.source.binding().resolved(),
            original_binding.resolved()
        ));
        assert_eq!(
            rebound.source.binding().decimal_overflow_policy(),
            original_binding.decimal_overflow_policy()
        );
    }
}

#[test]
fn non_distinct_rebind_keeps_original_logical_channel() {
    let control = crate::compiler::SqlCompileControl::unbounded();
    let mut arena = crate::optimizer::scalar::ScalarArena::with_constant_policy(
        crate::constant::test_constant_policy(),
    );
    let arguments = intern_exprs(&mut arena, &[col("x"), col("a")], &control).unwrap();
    let call = ScalarAggregateSpec {
        output_column_id: test_col_id("sum_a"),
        name: "sum".to_string(),
        distinct: false,
        source: crate::binding::AggregateArgumentSource::logical_update(
            vec![arguments[0]],
            vec![],
            crate::functions::test_resolved_aggregate("sum", &[DataType::Int64], false),
        ),
    };
    let rebound = rebind_distinct_arg_to_phase_output(call, arguments[1]);
    assert_eq!(rebound.source.arguments(), &[arguments[0]]);
    assert!(rebound.source.logical_parts().is_some());
}
