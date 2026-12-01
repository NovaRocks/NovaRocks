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

//! Transitional helpers between analyzer/planner expression wrappers and
//! memo-native `ScalarId` wrappers.

use std::{cell::RefCell, collections::HashSet, convert::Infallible};

use novarocks_type_contract::{CompileCheckpoints, FunctionValueType};

use crate::analysis::{ExprKind, OutputColumn, ProjectItem, SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{
    AggregateOutputLayout, ScalarAggregateSpec, ScalarProjectItem, ScalarWindowSpec,
};
use crate::optimizer::scalar::{
    ColumnDisplay, HashableLiteral, ScalarArena, ScalarId, ScalarNode, SortKey,
};
use crate::planner::payload::{AggregateCall, WindowExpr};

pub(crate) fn intern_exprs(
    arena: &mut ScalarArena,
    exprs: &[TypedExpr],
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<Vec<ScalarId>, crate::compiler::SqlCompileError> {
    exprs
        .iter()
        .map(|expr| intern_typed(arena, expr, control))
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()
}

pub(crate) fn materialize_exprs(arena: &ScalarArena, exprs: &[ScalarId]) -> Vec<TypedExpr> {
    infallible(unobserved_materializer(arena).exprs(exprs))
}

pub(crate) fn intern_sort_item(
    arena: &mut ScalarArena,
    item: &SortItem,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<SortKey, crate::compiler::SqlCompileError> {
    Ok(SortKey {
        expr: intern_typed(arena, &item.expr, control)?,
        asc: item.asc,
        nulls_first: item.nulls_first,
        display: column_display_from_expr(&item.expr),
    })
}

pub(crate) fn intern_sort_items(
    arena: &mut ScalarArena,
    items: &[SortItem],
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<Vec<SortKey>, crate::compiler::SqlCompileError> {
    items
        .iter()
        .map(|item| intern_sort_item(arena, item, control))
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()
}

#[cfg(test)]
pub(crate) fn materialize_sort_key(arena: &ScalarArena, key: &SortKey) -> SortItem {
    infallible(unobserved_materializer(arena).sort_key(key))
}

pub(crate) fn materialize_sort_keys(arena: &ScalarArena, keys: &[SortKey]) -> Vec<SortItem> {
    infallible(unobserved_materializer(arena).sort_keys(keys))
}

pub(crate) fn intern_project_item(
    arena: &mut ScalarArena,
    item: &ProjectItem,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<ScalarProjectItem, crate::compiler::SqlCompileError> {
    let scalar_item = ScalarProjectItem {
        expr: intern_typed(arena, &item.expr, control)?,
        output_name: item.output_name.clone(),
        output_column_id: item.output_column_id,
        expr_display: column_display_from_expr(&item.expr),
    };
    arena.remember_project_output_display(item.output_column_id, None, item.output_name.clone());
    Ok(scalar_item)
}

pub(crate) fn intern_project_items(
    arena: &mut ScalarArena,
    items: &[ProjectItem],
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<Vec<ScalarProjectItem>, crate::compiler::SqlCompileError> {
    items
        .iter()
        .map(|item| intern_project_item(arena, item, control))
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()
}

#[cfg(test)]
pub(crate) fn materialize_project_item(
    arena: &ScalarArena,
    item: &ScalarProjectItem,
) -> ProjectItem {
    infallible(unobserved_materializer(arena).project_item(item))
}

pub(crate) fn materialize_project_items(
    arena: &ScalarArena,
    items: &[ScalarProjectItem],
) -> Vec<ProjectItem> {
    infallible(unobserved_materializer(arena).project_items(items))
}

pub(crate) fn intern_aggregate_call(
    arena: &mut ScalarArena,
    call: &AggregateCall,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<ScalarAggregateSpec, crate::compiler::SqlCompileError> {
    assert!(
        call.output_column_id != ColumnId::UNSET,
        "AggregateCall {} must carry output_column_id before optimizer bridge",
        call.name
    );
    let arguments = intern_exprs(arena, call.source.arguments(), control)?;
    let order_by = intern_sort_items(arena, call.source.order_by(), control)?;
    let source = call.source.try_map_parts(
        |_| Ok::<_, crate::compiler::SqlCompileError>(arguments),
        |_| Ok::<_, crate::compiler::SqlCompileError>(order_by),
    )?;
    Ok(ScalarAggregateSpec {
        output_column_id: call.output_column_id,
        name: call.name.clone(),
        source,
        distinct: call.distinct,
    })
}

pub(crate) fn intern_aggregate_calls(
    arena: &mut ScalarArena,
    calls: &[AggregateCall],
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<Vec<ScalarAggregateSpec>, crate::compiler::SqlCompileError> {
    calls
        .iter()
        .map(|call| intern_aggregate_call(arena, call, control))
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()
}

fn aggregate_output_column<'a>(
    call: &ScalarAggregateSpec,
    output_layout: &'a AggregateOutputLayout,
) -> &'a OutputColumn {
    assert!(
        call.output_column_id != ColumnId::UNSET,
        "ScalarAggregateSpec {} must carry output_column_id before materialization",
        call.name
    );
    let mut matches = output_layout
        .aggregate_columns
        .iter()
        .filter(|column| column.column_id == call.output_column_id);
    let Some(output_column) = matches.next() else {
        panic!(
            "aggregate output column id {} missing from AggregateOutputLayout.aggregate_columns",
            call.output_column_id.0
        );
    };
    assert!(
        matches.next().is_none(),
        "duplicate aggregate output column id {}",
        call.output_column_id.0
    );
    output_column
}

#[cfg(test)]
pub(crate) fn materialize_aggregate_call(
    arena: &ScalarArena,
    call: &ScalarAggregateSpec,
    output_layout: &AggregateOutputLayout,
) -> AggregateCall {
    infallible(unobserved_materializer(arena).aggregate_call(call, output_layout))
}

pub(crate) fn materialize_aggregate_calls(
    arena: &ScalarArena,
    calls: &[ScalarAggregateSpec],
    output_layout: &AggregateOutputLayout,
) -> Vec<AggregateCall> {
    infallible(unobserved_materializer(arena).aggregate_calls(calls, output_layout))
}

pub(crate) fn intern_window_expr(
    arena: &mut ScalarArena,
    expr: &WindowExpr,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<ScalarWindowSpec, crate::compiler::SqlCompileError> {
    assert!(
        expr.output_column_id != ColumnId::UNSET,
        "WindowExpr {} must carry output_column_id before optimizer bridge",
        expr.output_name
    );
    Ok(ScalarWindowSpec {
        output_column_id: expr.output_column_id,
        name: expr.name.clone(),
        args: intern_exprs(arena, &expr.args, control)?,
        distinct: expr.distinct,
        binding: expr.binding.clone(),
        function_order_by: intern_sort_items(arena, &expr.function_order_by, control)?,
        aggregate_binding: expr.aggregate_binding.clone(),
        partition_by: intern_exprs(arena, &expr.partition_by, control)?,
        order_by: intern_sort_items(arena, &expr.order_by, control)?,
        window_frame: expr.window_frame.clone(),
        ignore_nulls: expr.ignore_nulls,
    })
}

pub(crate) fn intern_window_exprs(
    arena: &mut ScalarArena,
    exprs: &[WindowExpr],
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<Vec<ScalarWindowSpec>, crate::compiler::SqlCompileError> {
    exprs
        .iter()
        .map(|expr| intern_window_expr(arena, expr, control))
        .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()
}

fn window_output_column<'a>(
    expr: &ScalarWindowSpec,
    output_columns: &'a [OutputColumn],
) -> &'a OutputColumn {
    assert!(
        expr.output_column_id != ColumnId::UNSET,
        "ScalarWindowSpec {} must carry output_column_id before materialization",
        expr.name
    );
    let mut matches = output_columns
        .iter()
        .filter(|column| column.column_id == expr.output_column_id);
    let output_column = matches.next().unwrap_or_else(|| {
        panic!(
            "window output column id {} missing from WindowOp.output_columns",
            expr.output_column_id.0
        )
    });
    assert!(
        matches.next().is_none(),
        "duplicate window output column id {}",
        expr.output_column_id.0
    );
    output_column
}

#[cfg(test)]
pub(crate) fn materialize_window_expr(
    arena: &ScalarArena,
    expr: &ScalarWindowSpec,
    output_columns: &[OutputColumn],
) -> WindowExpr {
    infallible(unobserved_materializer(arena).window_expr(expr, output_columns))
}

pub(crate) fn materialize_window_exprs(
    arena: &ScalarArena,
    exprs: &[ScalarWindowSpec],
    output_columns: &[OutputColumn],
) -> Vec<WindowExpr> {
    infallible(unobserved_materializer(arena).window_exprs(exprs, output_columns))
}

#[allow(
    dead_code,
    reason = "Column sort-key interning is retained for optimizer bridge callers enabled in feature-specific targets."
)]
pub(crate) fn intern_column_sort_key(
    arena: &mut ScalarArena,
    key: &crate::optimizer::property::SortKey,
    value_type: FunctionValueType,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<SortKey, crate::compiler::SqlCompileError> {
    let expr = TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: key.column,
            qualifier: None,
            column: format!("{}", key.column),
        },
        value_type,
    };
    Ok(SortKey {
        expr: intern_typed(arena, &expr, control)?,
        asc: key.asc,
        nulls_first: key.nulls_first,
        display: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::DataType;

    fn window_expr(output_column_id: ColumnId, output_name: &str) -> WindowExpr {
        WindowExpr {
            name: "row_number".to_string(),
            args: vec![],
            distinct: false,
            binding: crate::analysis::test_window_binding(
                "row_number",
                &[],
                DataType::Int64,
                false,
            ),
            function_order_by: vec![],
            aggregate_binding: None,
            partition_by: vec![],
            order_by: vec![],
            window_frame: None,
            result_type: DataType::Int64,
            output_name: output_name.to_string(),
            output_column_id,
            ignore_nulls: false,
        }
    }

    fn aggregate_call(output_column_id: ColumnId, name: &str) -> AggregateCall {
        AggregateCall {
            name: name.to_string(),
            distinct: false,
            result_type: novarocks_type_contract::FunctionValueType::new(DataType::Int64, true),
            output_column_id,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![],
                vec![],
                crate::functions::test_resolved_aggregate(
                    name,
                    if name == "count" {
                        &[]
                    } else {
                        &[DataType::Int64]
                    },
                    false,
                ),
            ),
        }
    }

    fn aggregate_spec(output_column_id: ColumnId, name: &str) -> ScalarAggregateSpec {
        ScalarAggregateSpec {
            output_column_id,
            name: name.to_string(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![],
                vec![],
                crate::functions::test_resolved_aggregate(
                    name,
                    if name == "count" {
                        &[]
                    } else {
                        &[DataType::Int64]
                    },
                    false,
                ),
            ),
        }
    }

    fn aggregate_output_column(id: ColumnId, name: &str) -> OutputColumn {
        OutputColumn {
            column_id: id,
            name: name.to_string(),
            value_type: novarocks_type_contract::FunctionValueType::new(DataType::Int64, true),

            is_internal: false,
        }
    }

    fn output_column(id: ColumnId, name: &str, data_type: DataType) -> OutputColumn {
        OutputColumn {
            column_id: id,
            name: name.to_string(),
            value_type: novarocks_type_contract::FunctionValueType::new(data_type, true),

            is_internal: false,
        }
    }

    fn window_spec(output_column_id: ColumnId, name: &str) -> ScalarWindowSpec {
        ScalarWindowSpec {
            output_column_id,
            name: name.to_string(),
            args: vec![],
            distinct: false,
            binding: crate::optimizer::scalar::test_window_binding(
                &ScalarArena::new(),
                name,
                &[],
                DataType::Int64,
                true,
            ),
            function_order_by: vec![],
            aggregate_binding: None,
            partition_by: vec![],
            order_by: vec![],
            window_frame: None,
            ignore_nulls: false,
        }
    }

    #[test]
    fn intern_aggregate_call_preserves_output_column_id() {
        let output_id = ColumnId::new_for_test(701);
        let mut arena = ScalarArena::new();

        let spec = intern_aggregate_call(
            &mut arena,
            &aggregate_call(output_id, "sum"),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert_eq!(spec.output_column_id, output_id);
        assert_eq!(spec.name, "sum");
    }

    #[test]
    #[should_panic(
        expected = "AggregateCall sum must carry output_column_id before optimizer bridge"
    )]
    fn intern_aggregate_call_rejects_unset_output_column_id() {
        let mut arena = ScalarArena::new();

        let _ = intern_aggregate_call(
            &mut arena,
            &aggregate_call(ColumnId::UNSET, "sum"),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    }

    #[test]
    fn materialize_aggregate_calls_matches_outputs_by_id_not_position() {
        let id_sum = ColumnId::new_for_test(801);
        let id_count = ColumnId::new_for_test(802);
        let layout = AggregateOutputLayout::new(
            vec![],
            vec![
                aggregate_output_column(id_count, "count_b"),
                aggregate_output_column(id_sum, "sum_a"),
            ],
        );
        let arena = ScalarArena::new();

        let calls = materialize_aggregate_calls(
            &arena,
            &[
                aggregate_spec(id_sum, "sum"),
                aggregate_spec(id_count, "count"),
            ],
            &layout,
        );

        assert_eq!(calls[0].output_column_id, id_sum);
        assert_eq!(calls[0].result_type.data_type().clone(), DataType::Int64);
        assert_eq!(calls[1].output_column_id, id_count);
    }

    #[test]
    fn aggregate_bridge_keeps_selected_binding_and_actual_intermediate_output_carrier() {
        use novarocks_functions::FunctionArgumentType;

        let binding = crate::functions::test_resolved_aggregate("avg", &[DataType::Int64], false);
        let intermediate = binding
            .selected
            .aggregate
            .as_ref()
            .unwrap()
            .intermediate_type
            .clone();
        let final_type = crate::functions::aggregate_result_type(&binding);
        assert_ne!(intermediate.data_type(), final_type.data_type());
        let FunctionArgumentType::Value(argument_type) = &binding.selected.argument_types[0] else {
            panic!("avg must select a value argument");
        };
        let input_id = ColumnId::new_for_test(811);
        let output_id = ColumnId::new_for_test(812);
        let argument = column_id_expr(input_id, argument_type.clone());
        let mut arena = ScalarArena::new();
        let argument_id = intern_typed(
            &mut arena,
            &argument,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        let spec = ScalarAggregateSpec {
            output_column_id: output_id,
            name: "avg".into(),
            distinct: false,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![argument_id],
                vec![],
                binding.clone(),
            ),
        };
        let layout = AggregateOutputLayout::new(
            vec![OutputColumn {
                column_id: input_id,
                name: "group".into(),
                value_type: argument_type.clone(),
                is_internal: false,
            }],
            vec![OutputColumn {
                column_id: output_id,
                name: "avg_state".into(),
                value_type: intermediate.clone(),
                is_internal: true,
            }],
        );
        let materialized = materialize_aggregate_call(&arena, &spec, &layout);
        assert_eq!(materialized.output_column_id, output_id);
        assert_eq!(materialized.result_type, intermediate.clone());
        assert_eq!(
            materialized.source.arguments()[0].value_type,
            *argument_type
        );
        assert!(std::ptr::eq(
            materialized.source.binding().as_ref(),
            binding.as_ref()
        ));
        assert_eq!(
            super::aggregate_output_column(&spec, &layout).value_type,
            intermediate
        );
    }

    #[test]
    #[should_panic(
        expected = "aggregate output column id 803 missing from AggregateOutputLayout.aggregate_columns"
    )]
    fn materialize_aggregate_calls_rejects_missing_output_id() {
        let missing_id = ColumnId::new_for_test(803);
        let layout = AggregateOutputLayout::new(vec![], vec![]);
        let arena = ScalarArena::new();

        let _ = materialize_aggregate_calls(&arena, &[aggregate_spec(missing_id, "sum")], &layout);
    }

    #[test]
    #[should_panic(expected = "duplicate aggregate output column id 804")]
    fn materialize_aggregate_calls_rejects_duplicate_output_id() {
        let duplicate_id = ColumnId::new_for_test(804);
        let layout = AggregateOutputLayout::new(
            vec![],
            vec![
                aggregate_output_column(duplicate_id, "sum_a"),
                aggregate_output_column(duplicate_id, "sum_a_duplicate"),
            ],
        );
        let arena = ScalarArena::new();

        let _ =
            materialize_aggregate_calls(&arena, &[aggregate_spec(duplicate_id, "sum")], &layout);
    }

    #[test]
    #[should_panic(expected = "duplicate ScalarAggregateSpec output_column_id 806")]
    fn materialize_aggregate_calls_rejects_duplicate_spec_output_id() {
        let duplicate_id = ColumnId::new_for_test(806);
        let layout = AggregateOutputLayout::new(
            vec![],
            vec![aggregate_output_column(duplicate_id, "sum_a")],
        );
        let arena = ScalarArena::new();

        let _ = materialize_aggregate_calls(
            &arena,
            &[
                aggregate_spec(duplicate_id, "sum"),
                aggregate_spec(duplicate_id, "count"),
            ],
            &layout,
        );
    }

    #[test]
    #[should_panic(
        expected = "ScalarAggregateSpec sum must carry output_column_id before materialization"
    )]
    fn materialize_aggregate_calls_rejects_unset_output_id() {
        let layout = AggregateOutputLayout::new(vec![], vec![]);
        let arena = ScalarArena::new();

        let _ =
            materialize_aggregate_calls(&arena, &[aggregate_spec(ColumnId::UNSET, "sum")], &layout);
    }

    #[test]
    fn intern_window_expr_preserves_output_column_id() {
        let output_id = ColumnId::new_for_test(701);
        let mut arena = ScalarArena::new();

        let spec = intern_window_expr(
            &mut arena,
            &window_expr(output_id, "rn"),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();

        assert_eq!(spec.output_column_id, output_id);
    }

    #[test]
    fn window_bridge_preserves_function_order_and_aggregate_binding() {
        let output_id = ColumnId::new_for_test(702);
        let argument = TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: ColumnId::new_for_test(7),
                qualifier: None,
                column: "value".to_string(),
            },
            value_type: novarocks_type_contract::FunctionValueType::new(DataType::Int64, true),
        };
        let aggregate_binding =
            crate::functions::test_resolved_aggregate("array_agg", &[DataType::Int64], false);
        let source = WindowExpr {
            name: "array_agg".to_string(),
            args: vec![argument.clone()],
            distinct: false,
            binding: aggregate_binding.clone(),
            function_order_by: vec![SortItem {
                expr: argument,
                asc: false,
                nulls_first: true,
            }],
            aggregate_binding: Some(aggregate_binding.clone()),
            partition_by: vec![],
            order_by: vec![],
            window_frame: None,
            result_type: crate::functions::aggregate_result_type(&aggregate_binding)
                .data_type()
                .clone(),
            output_name: "ordered_values".to_string(),
            output_column_id: output_id,
            ignore_nulls: false,
        };
        let mut arena = ScalarArena::new();

        let spec = intern_window_expr(
            &mut arena,
            &source,
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
        assert_eq!(spec.aggregate_binding.as_ref(), Some(&aggregate_binding));
        assert_eq!(spec.function_order_by.len(), 1);
        let materialized = materialize_window_expr(
            &arena,
            &spec,
            &[output_column(
                output_id,
                "ordered_values",
                crate::functions::aggregate_result_type(&aggregate_binding)
                    .data_type()
                    .clone(),
            )],
        );

        assert_eq!(materialized.aggregate_binding, Some(aggregate_binding));
        assert_eq!(materialized.function_order_by.len(), 1);
        assert!(!materialized.function_order_by[0].asc);
        assert!(materialized.function_order_by[0].nulls_first);
    }

    #[test]
    #[should_panic(expected = "WindowExpr rn must carry output_column_id before optimizer bridge")]
    fn intern_window_expr_rejects_unset_output_id() {
        let mut arena = ScalarArena::new();

        let _ = intern_window_expr(
            &mut arena,
            &window_expr(ColumnId::UNSET, "rn"),
            crate::optimizer::test_optimizer_control(),
        )
        .unwrap();
    }

    #[test]
    fn materialize_window_exprs_matches_outputs_by_id_not_position() {
        let arena = ScalarArena::new();
        let id_rn = ColumnId::new_for_test(801);
        let id_rank = ColumnId::new_for_test(802);
        let output_columns = vec![
            output_column(ColumnId::new_for_test(1), "a", DataType::Int32),
            output_column(id_rank, "rk", DataType::Int64),
            output_column(ColumnId::new_for_test(2), "b", DataType::Int32),
            output_column(id_rn, "rn", DataType::UInt64),
        ];

        let exprs = materialize_window_exprs(
            &arena,
            &[
                window_spec(id_rn, "row_number"),
                window_spec(id_rank, "rank"),
            ],
            &output_columns,
        );

        assert_eq!(exprs[0].output_column_id, id_rn);
        assert_eq!(exprs[0].output_name, "rn");
        assert_eq!(exprs[0].result_type, DataType::UInt64);
        assert_eq!(exprs[1].output_column_id, id_rank);
        assert_eq!(exprs[1].output_name, "rk");
        assert_eq!(exprs[1].result_type, DataType::Int64);
    }

    #[test]
    #[should_panic(expected = "window output column id 803 missing from WindowOp.output_columns")]
    fn materialize_window_exprs_rejects_missing_output_id() {
        let arena = ScalarArena::new();
        let missing_id = ColumnId::new_for_test(803);

        let _ = materialize_window_exprs(&arena, &[window_spec(missing_id, "row_number")], &[]);
    }

    #[test]
    #[should_panic(expected = "duplicate window output column id 804")]
    fn materialize_window_exprs_rejects_duplicate_output_id() {
        let arena = ScalarArena::new();
        let duplicate_id = ColumnId::new_for_test(804);
        let output_columns = vec![
            output_column(duplicate_id, "rn_a", DataType::Int64),
            output_column(duplicate_id, "rn_b", DataType::Int64),
        ];

        let _ = materialize_window_exprs(
            &arena,
            &[window_spec(duplicate_id, "row_number")],
            &output_columns,
        );
    }

    #[test]
    #[should_panic(expected = "duplicate ScalarWindowSpec output_column_id 805")]
    fn materialize_window_exprs_rejects_duplicate_expr_output_id() {
        let arena = ScalarArena::new();
        let duplicate_id = ColumnId::new_for_test(805);
        let output_columns = vec![output_column(duplicate_id, "rn", DataType::Int64)];

        let _ = materialize_window_exprs(
            &arena,
            &[
                window_spec(duplicate_id, "row_number"),
                window_spec(duplicate_id, "rank"),
            ],
            &output_columns,
        );
    }
}

fn apply_column_display(expr: &mut TypedExpr, display: Option<&ColumnDisplay>) {
    if let (
        Some(display),
        ExprKind::ColumnRef {
            qualifier, column, ..
        },
    ) = (display, &mut expr.kind)
    {
        *qualifier = display.qualifier.clone();
        *column = display.column.clone();
    }
}

fn column_display_from_expr(expr: &TypedExpr) -> Option<ColumnDisplay> {
    match &expr.kind {
        ExprKind::ColumnRef {
            qualifier, column, ..
        } => Some(ColumnDisplay::new(qualifier.clone(), column.clone())),
        _ => None,
    }
}

/// Recursively intern an analyzer `TypedExpr` into the arena, returning its id.
#[recursive::recursive]
pub(crate) fn intern_typed(
    arena: &mut ScalarArena,
    expr: &TypedExpr,
    control: &dyn novarocks_type_contract::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_type_contract::CompilePhase::Validate, 0)?;
    let node = match &expr.kind {
        ExprKind::ColumnRef {
            column_id,
            qualifier,
            column,
        } => {
            if *column_id == ColumnId::UNSET {
                let display_name = qualifier
                    .as_deref()
                    .map(|qualifier| format!("{qualifier}.{column}"))
                    .unwrap_or_else(|| column.clone());
                panic!(
                    "ColumnId::UNSET cannot be interned into ScalarArena; resolve column '{display_name}' before optimizer scalar interning"
                );
            }
            arena.remember_source_column_display(*column_id, qualifier.clone(), column.clone());
            ScalarNode::ColumnRef(*column_id)
        }
        ExprKind::Let {
            binding,
            initializer,
            body,
        } => ScalarNode::Let {
            binding: *binding,
            initializer: intern_typed(arena, initializer, control)?,
            body: intern_typed(arena, body, control)?,
        },
        ExprKind::LocalValue(binding) => ScalarNode::LocalValue(*binding),
        ExprKind::LambdaParamRef { name, slot_id } => ScalarNode::LambdaParamRef {
            name: name.clone(),
            slot_id: *slot_id,
        },
        ExprKind::Literal(v) => ScalarNode::Literal(HashableLiteral(v.clone())),
        ExprKind::Constant(value) => ScalarNode::Constant(value.clone()),
        ExprKind::BooleanConnective { left, op, right } => {
            let l = intern_typed(arena, left, control)?;
            let r = intern_typed(arena, right, control)?;
            ScalarNode::BooleanConnective {
                op: *op,
                left: l,
                right: r,
            }
        }
        ExprKind::FunctionCall {
            name,
            args,
            distinct,
            binding,
            volatility,
        } => {
            let arg_ids: Vec<ScalarId> =
                args.iter()
                    .map(|a| intern_typed(arena, a, control))
                    .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
            ScalarNode::FunctionCall {
                name: name.clone(),
                args: arg_ids,
                distinct: *distinct,
                binding: binding.clone(),
                volatility: *volatility,
            }
        }
        ExprKind::LambdaFunction { params, body } => ScalarNode::LambdaFunction {
            params: params.clone(),
            body: intern_typed(arena, body, control)?,
        },
        ExprKind::AggregateCall {
            occurrence,
            filter,
            name,
            args,
            distinct,
            order_by,
            resolved,
        } => ScalarNode::AggregateCall {
            occurrence: Some(occurrence.clone()),
            filter: filter
                .as_deref()
                .map(|expr| intern_typed(arena, expr, control))
                .transpose()?,
            name: name.clone(),
            args: args
                .iter()
                .map(|a| intern_typed(arena, a, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            distinct: *distinct,
            order_by: order_by
                .iter()
                .map(|item| intern_sort_item(arena, item, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            resolved: resolved.clone(),
        },
        ExprKind::Cast {
            cast_mode,
            expr,
            target,
            decimal_overflow_policy,
        } => ScalarNode::Cast {
            cast_mode: *cast_mode,
            child: intern_typed(arena, expr, control)?,
            target: target.clone(),
            decimal_overflow_policy: *decimal_overflow_policy,
        },
        ExprKind::IsNull { expr, negated } => ScalarNode::IsNull {
            child: intern_typed(arena, expr, control)?,
            negated: *negated,
        },
        ExprKind::Case {
            ieee_float_equality,
            operand,
            when_then,
            else_expr,
        } => ScalarNode::Case {
            ieee_float_equality: *ieee_float_equality,
            operand: operand
                .as_ref()
                .map(|item| intern_typed(arena, item, control))
                .transpose()?,
            when_then: when_then
                .iter()
                .map(|(when, then)| {
                    Ok((
                        intern_typed(arena, when, control)?,
                        intern_typed(arena, then, control)?,
                    ))
                })
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            else_expr: else_expr
                .as_ref()
                .map(|item| intern_typed(arena, item, control))
                .transpose()?,
        },
        ExprKind::Nested(expr) => ScalarNode::Nested(intern_typed(arena, expr, control)?),
        ExprKind::WindowCall {
            name,
            args,
            distinct,
            binding,
            function_order_by,
            aggregate_binding,
            partition_by,
            order_by,
            window_frame,
            ignore_nulls,
        } => ScalarNode::WindowCall {
            name: name.clone(),
            args: args
                .iter()
                .map(|a| intern_typed(arena, a, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            distinct: *distinct,
            binding: binding.clone(),
            function_order_by: function_order_by
                .iter()
                .map(|item| intern_sort_item(arena, item, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            aggregate_binding: aggregate_binding.clone(),
            partition_by: partition_by
                .iter()
                .map(|expr| intern_typed(arena, expr, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            order_by: order_by
                .iter()
                .map(|item| intern_sort_item(arena, item, control))
                .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?,
            window_frame: window_frame.clone(),
            ignore_nulls: *ignore_nulls,
        },
        ExprKind::SubqueryPlaceholder { .. } => {
            unreachable!("SubqueryPlaceholder must be rewritten before the optimizer")
        }
        ExprKind::Lambda { params, body } => ScalarNode::Lambda {
            params: params.clone(),
            body: intern_typed(arena, body, control)?,
        },
    };
    arena.intern_observed(node, expr.value_type.clone(), control)
}

/// Rebuild an analyzer `TypedExpr` from an interned id.
pub(crate) fn materialize(arena: &ScalarArena, id: ScalarId) -> TypedExpr {
    infallible(unobserved_materializer(arena).expr(id))
}

fn infallible<T>(result: Result<T, Infallible>) -> T {
    match result {
        Ok(value) => value,
        Err(never) => match never {},
    }
}

fn unobserved_materializer(
    arena: &ScalarArena,
) -> ScalarMaterializer<'_, impl Fn() -> Result<(), Infallible>> {
    ScalarMaterializer {
        arena,
        observe: || Ok(()),
    }
}

pub(crate) fn observed_materializer<'a>(
    arena: &'a ScalarArena,
    work: &'a mut CompileCheckpoints<'_>,
) -> ScalarMaterializer<'a, impl Fn() -> Result<(), SqlCompileError> + 'a> {
    let work = RefCell::new(work);
    ScalarMaterializer {
        arena,
        observe: move || Ok(work.borrow_mut().step()?),
    }
}

pub(crate) struct ScalarMaterializer<'a, C> {
    arena: &'a ScalarArena,
    observe: C,
}

impl<C, E> ScalarMaterializer<'_, C>
where
    C: Fn() -> Result<(), E>,
{
    pub(crate) fn step(&self) -> Result<(), E> {
        (self.observe)()
    }

    #[recursive::recursive]
    pub(crate) fn expr(&self, id: ScalarId) -> Result<TypedExpr, E> {
        (self.observe)()?;
        let kind = match self.arena.node(id) {
            ScalarNode::ColumnRef(cid) => {
                let display = self.arena.column_display(*cid);
                ExprKind::ColumnRef {
                    column_id: *cid,
                    qualifier: display.and_then(|item| item.qualifier.clone()),
                    column: display
                        .map(|item| item.column.clone())
                        .unwrap_or_else(|| format!("col{}", cid.0)),
                }
            }
            ScalarNode::Let {
                binding,
                initializer,
                body,
            } => ExprKind::Let {
                binding: *binding,
                initializer: novarocks_parser::ast::AstBox::new(self.expr(*initializer)?),
                body: novarocks_parser::ast::AstBox::new(self.expr(*body)?),
            },
            ScalarNode::LocalValue(binding) => ExprKind::LocalValue(*binding),
            ScalarNode::LambdaParamRef { name, slot_id } => ExprKind::LambdaParamRef {
                name: name.clone(),
                slot_id: *slot_id,
            },
            ScalarNode::Literal(HashableLiteral(v)) => ExprKind::Literal(v.clone()),
            ScalarNode::Constant(value) => ExprKind::Constant(value.clone()),
            ScalarNode::BooleanConnective { op, left, right } => ExprKind::BooleanConnective {
                left: novarocks_parser::ast::AstBox::new(self.expr(*left)?),
                op: *op,
                right: novarocks_parser::ast::AstBox::new(self.expr(*right)?),
            },
            ScalarNode::FunctionCall {
                name,
                args,
                distinct,
                binding,
                volatility,
            } => ExprKind::FunctionCall {
                name: name.clone(),
                args: self.exprs(args)?.into(),
                distinct: *distinct,
                binding: binding.clone(),
                volatility: *volatility,
            },
            ScalarNode::LambdaFunction { params, body } => ExprKind::LambdaFunction {
                params: params.clone(),
                body: novarocks_parser::ast::AstBox::new(self.expr(*body)?),
            },
            ScalarNode::AggregateCall {
                occurrence,
                filter,
                name,
                args,
                distinct,
                order_by,
                resolved,
            } => ExprKind::AggregateCall {
                occurrence: occurrence
                    .clone()
                    .unwrap_or_else(crate::analysis::AggregateOccurrence::new),
                filter: self.optional_box(*filter)?,
                name: name.clone(),
                args: self.exprs(args)?.into(),
                distinct: *distinct,
                order_by: self.sort_keys(order_by)?.into(),
                resolved: resolved.clone(),
            },
            ScalarNode::Cast {
                cast_mode,
                child,
                target,
                decimal_overflow_policy,
            } => ExprKind::Cast {
                cast_mode: *cast_mode,
                expr: novarocks_parser::ast::AstBox::new(self.expr(*child)?),
                target: target.clone(),
                decimal_overflow_policy: *decimal_overflow_policy,
            },
            ScalarNode::IsNull { child, negated } => ExprKind::IsNull {
                expr: novarocks_parser::ast::AstBox::new(self.expr(*child)?),
                negated: *negated,
            },
            ScalarNode::Case {
                ieee_float_equality,
                operand,
                when_then,
                else_expr,
            } => ExprKind::Case {
                ieee_float_equality: *ieee_float_equality,
                operand: self.optional_box(*operand)?,
                when_then: when_then
                    .iter()
                    .map(|(when, then)| Ok((self.expr(*when)?, self.expr(*then)?)))
                    .collect::<Result<_, E>>()?,
                else_expr: self.optional_box(*else_expr)?,
            },
            ScalarNode::Nested(child) => {
                ExprKind::Nested(novarocks_parser::ast::AstBox::new(self.expr(*child)?))
            }
            ScalarNode::WindowCall {
                name,
                args,
                distinct,
                binding,
                function_order_by,
                aggregate_binding,
                partition_by,
                order_by,
                window_frame,
                ignore_nulls,
            } => ExprKind::WindowCall {
                name: name.clone(),
                args: self.exprs(args)?.into(),
                distinct: *distinct,
                binding: binding.clone(),
                function_order_by: self.sort_keys(function_order_by)?.into(),
                aggregate_binding: aggregate_binding.clone(),
                partition_by: self.exprs(partition_by)?.into(),
                order_by: self.sort_keys(order_by)?.into(),
                window_frame: window_frame.clone(),
                ignore_nulls: *ignore_nulls,
            },
            ScalarNode::Lambda { params, body } => ExprKind::Lambda {
                params: params.clone(),
                body: novarocks_parser::ast::AstBox::new(self.expr(*body)?),
            },
        };
        Ok(TypedExpr {
            kind,
            value_type: self.arena.value_type(id).clone(),
        })
    }

    fn optional_box(
        &self,
        id: Option<ScalarId>,
    ) -> Result<Option<novarocks_parser::ast::AstBox<TypedExpr>>, E> {
        id.map(|id| self.expr(id).map(novarocks_parser::ast::AstBox::new))
            .transpose()
    }

    pub(crate) fn exprs(&self, ids: &[ScalarId]) -> Result<Vec<TypedExpr>, E> {
        ids.iter().map(|&id| self.expr(id)).collect()
    }

    fn sort_key(&self, key: &SortKey) -> Result<SortItem, E> {
        let mut expr = self.expr(key.expr)?;
        apply_column_display(&mut expr, key.display.as_ref());
        Ok(SortItem {
            expr,
            asc: key.asc,
            nulls_first: key.nulls_first,
        })
    }

    pub(crate) fn sort_keys(&self, keys: &[SortKey]) -> Result<Vec<SortItem>, E> {
        keys.iter().map(|key| self.sort_key(key)).collect()
    }

    fn project_item(&self, item: &ScalarProjectItem) -> Result<ProjectItem, E> {
        let mut expr = self.expr(item.expr)?;
        apply_column_display(&mut expr, item.expr_display.as_ref());
        Ok(ProjectItem {
            expr,
            output_name: item.output_name.clone(),
            output_column_id: item.output_column_id,
        })
    }

    pub(crate) fn project_items(&self, items: &[ScalarProjectItem]) -> Result<Vec<ProjectItem>, E> {
        items.iter().map(|item| self.project_item(item)).collect()
    }

    fn aggregate_call(
        &self,
        call: &ScalarAggregateSpec,
        output_layout: &AggregateOutputLayout,
    ) -> Result<AggregateCall, E> {
        (self.observe)()?;
        let output_column = aggregate_output_column(call, output_layout);
        let source = call.source.try_map_parts(
            |arguments| self.exprs(arguments),
            |order_by| self.sort_keys(order_by),
        )?;
        Ok(AggregateCall {
            name: call.name.clone(),
            source,
            distinct: call.distinct,
            result_type: output_column.value_type.clone(),
            output_column_id: call.output_column_id,
        })
    }

    pub(crate) fn aggregate_calls(
        &self,
        calls: &[ScalarAggregateSpec],
        output_layout: &AggregateOutputLayout,
    ) -> Result<Vec<AggregateCall>, E> {
        let mut seen = HashSet::new();
        calls
            .iter()
            .map(|call| {
                assert!(
                    seen.insert(call.output_column_id),
                    "duplicate ScalarAggregateSpec output_column_id {}",
                    call.output_column_id.0
                );
                self.aggregate_call(call, output_layout)
            })
            .collect()
    }

    fn window_expr(
        &self,
        expr: &ScalarWindowSpec,
        output_columns: &[OutputColumn],
    ) -> Result<WindowExpr, E> {
        (self.observe)()?;
        let output_column = window_output_column(expr, output_columns);
        Ok(WindowExpr {
            name: expr.name.clone(),
            args: self.exprs(&expr.args)?,
            distinct: expr.distinct,
            binding: expr.binding.clone(),
            function_order_by: self.sort_keys(&expr.function_order_by)?,
            aggregate_binding: expr.aggregate_binding.clone(),
            partition_by: self.exprs(&expr.partition_by)?,
            order_by: self.sort_keys(&expr.order_by)?,
            window_frame: expr.window_frame.clone(),
            result_type: output_column.value_type.data_type().clone(),
            output_name: output_column.name.clone(),
            output_column_id: expr.output_column_id,
            ignore_nulls: expr.ignore_nulls,
        })
    }

    pub(crate) fn window_exprs(
        &self,
        exprs: &[ScalarWindowSpec],
        output_columns: &[OutputColumn],
    ) -> Result<Vec<WindowExpr>, E> {
        let mut seen = HashSet::new();
        exprs
            .iter()
            .map(|expr| {
                assert!(
                    seen.insert(expr.output_column_id),
                    "duplicate ScalarWindowSpec output_column_id {}",
                    expr.output_column_id.0
                );
                self.window_expr(expr, output_columns)
            })
            .collect()
    }
}

#[cfg(test)]
#[test]
fn deep_scalar_materialization_unwinds_completed_left_branch_on_original_control() {
    use novarocks_parser::ast::AstBox;
    use novarocks_type_contract::{CompileControlError, CompilePhase, PureCompileControl};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Control {
        trace: Mutex<Vec<(CompilePhase, u32)>>,
        refuse: Option<usize>,
    }
    impl PureCompileControl for Control {
        fn checkpoint(&self, phase: CompilePhase, units: u32) -> Result<(), CompileControlError> {
            let mut trace = self.trace.lock().unwrap();
            let index = trace.len();
            assert!(self.refuse.is_none_or(|stop| index <= stop));
            trace.push((phase, units));
            if self.refuse == Some(index) {
                return Err(CompileControlError::DeadlineExceeded);
            }
            Ok(())
        }
    }

    const DEPTH: usize = 1_024;
    std::thread::Builder::new()
        .stack_size(256 * 1024)
        .spawn(|| {
            let ty = FunctionValueType::new(arrow::datatypes::DataType::Boolean, false);
            let mut branch = TypedExpr {
                kind: ExprKind::Literal(crate::analysis::LiteralValue::Bool(true)),
                value_type: ty.clone(),
            };
            for _ in 0..DEPTH {
                branch = TypedExpr {
                    kind: ExprKind::Nested(AstBox::new(branch)),
                    value_type: ty.clone(),
                };
            }
            let value = TypedExpr {
                kind: ExprKind::BooleanConnective {
                    left: AstBox::new(branch.clone()),
                    op: crate::common::BooleanOp::And,
                    right: AstBox::new(branch),
                },
                value_type: ty,
            };
            let mut arena = ScalarArena::new();
            let id = intern_typed(
                &mut arena,
                &value,
                crate::optimizer::test_optimizer_control(),
            )
            .unwrap();
            let materialize = |control: &Control| {
                let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
                let result = observed_materializer(&arena, &mut work).expr(id);
                work.finish_result(result, SqlCompileError::from)
            };
            let observed = Control::default();
            let expression = materialize(&observed).unwrap();
            let ExprKind::BooleanConnective { left, right, .. } = &expression.kind else {
                panic!("original root");
            };
            for root in [left, right] {
                let mut expr = &**root;
                for _ in 0..DEPTH {
                    let ExprKind::Nested(child) = &expr.kind else {
                        panic!("original nested operand");
                    };
                    expr = child;
                }
                assert!(matches!(
                    expr.kind,
                    ExprKind::Literal(crate::analysis::LiteralValue::Bool(true))
                ));
            }
            drop(expression);
            let baseline = observed.trace.into_inner().unwrap();
            let refusing = Control {
                refuse: Some(6),
                ..Control::default()
            };
            assert!(matches!(
                materialize(&refusing),
                Err(SqlCompileError::DeadlineExceeded)
            ));
            assert_eq!(refusing.trace.into_inner().unwrap(), baseline[..=6]);
            drop(value);
        })
        .unwrap()
        .join()
        .unwrap();
}

#[allow(
    dead_code,
    reason = "Column-id expression materialization remains available to optimizer bridge fixture and rewrite paths."
)]
pub(crate) fn column_id_expr(id: ColumnId, value_type: FunctionValueType) -> TypedExpr {
    TypedExpr {
        kind: ExprKind::ColumnRef {
            column_id: id,
            qualifier: None,
            column: format!("col{}", id.0),
        },
        value_type,
    }
}
