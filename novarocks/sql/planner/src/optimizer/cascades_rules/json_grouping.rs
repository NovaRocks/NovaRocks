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

use arrow::datatypes::DataType;
use novarocks_functions::{FunctionBindingRequest, FunctionId, FunctionResultType};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, DecimalOverflowPolicy, FunctionValueType,
    JSON_GROUP_REPRESENTATIVE_NAME, PureCompileControl, ValueLogicalType,
};

use crate::analysis::{ExprKind, TypedExpr};
use crate::binding::{AggregateArgumentSource, SqlFunctionBinding, SqlResultConstraintOrigin};
use crate::common::{LiteralValue, OutputColumn};
use crate::compiler::SqlCompileError;
use crate::optimizer::BINDING_AUTHORITY;
use crate::optimizer::logical_props::make_column_ref_expr;
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::{
    AggStage, AggregateOutputLayout, LogicalAggregateOp, Operator, ProjectOp, ScalarAggregateSpec,
    ScalarProjectItem,
};
use crate::optimizer::rule::NewExpr;
use crate::optimizer::scalar::{
    ScalarId, ScalarNode, function_argument, intern_json_canonical_key_projection,
    resolve_aggregate_binding,
};
use crate::planner::optimizer_bridge::scalar::intern_typed;

/// Normalize the original groups once, before splitting and deriving physical
/// properties. The public columns retain their original complete declarations.
// Design: ADR-0288 (docs/adr/ADR-0288-json-relations-use-canonical-keys-and-original-representatives.md)
pub(crate) fn prepare_json_grouping(
    memo: &mut Memo,
    stats_input: &crate::optimizer::stats_input::OptimizerStatsInput,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    // The original groups are in child-before-parent order. New groups are
    // derived immediately and are not candidates for this normalization.
    let mut rederived = vec![false; memo.groups.len()];
    for group in 0..rederived.len() {
        let mut changed = false;
        for ordinal in 0..memo.groups[group].logical_exprs.len() {
            control.checkpoint(CompilePhase::Validate, 1)?;
            let input = &memo.groups[group].logical_exprs[ordinal];
            for &child in &input.children {
                control.checkpoint(CompilePhase::Validate, 1)?;
                changed |= rederived[child];
            }
            let (Operator::LogicalAggregate(aggregate), [child]) =
                (&input.op, input.children.as_slice())
            else {
                continue;
            };
            if !has_json_group_keys(memo, aggregate) {
                continue;
            }
            let (aggregate, child) = (aggregate.clone(), *child);
            let first_new_group = memo.groups.len();
            let prepared = prepare_group(memo, &aggregate, child, control)?;
            for created in first_new_group..memo.groups.len() {
                crate::optimizer::stats::derive_group_statistics_for(
                    memo,
                    created,
                    stats_input,
                    control,
                )?;
            }
            memo.replace_logical_expr(group, ordinal, prepared);
            changed = true;
        }
        if changed {
            crate::optimizer::stats::derive_group_statistics_for(
                memo,
                group,
                stats_input,
                control,
            )?;
            rederived[group] = true;
        }
    }
    Ok(())
}

fn prepare_group(
    memo: &mut Memo,
    aggregate: &LogicalAggregateOp,
    child: GroupId,
    control: &dyn PureCompileControl,
) -> Result<NewExpr, SqlCompileError> {
    if aggregate.stage != AggStage::Single {
        return Err(SqlCompileError::Compilation(
            "JSON grouping requires the original aggregate before phase splitting".into(),
        ));
    }
    let columns = memo.groups[child]
        .logical_props
        .as_ref()
        .ok_or_else(|| {
            SqlCompileError::Compilation("JSON grouping input lacks its columns".into())
        })?
        .output_columns
        .clone();
    let (input, columns, originals) =
        materialize_group_expressions(memo, child, columns, &aggregate.group_by, control)?;

    let mut projection = passthrough_items(memo, &columns, control)?;
    let mut group_by = Vec::with_capacity(originals.len());
    let mut group_outputs = Vec::with_capacity(originals.len());
    for (ordinal, &key) in originals.iter().enumerate() {
        control.checkpoint(CompilePhase::Validate, 1)?;
        let key = if memo.scalars.value_type(key).logical_type() == ValueLogicalType::Json {
            let key = canonical_json_key(memo, key, control)?;
            project_hidden(
                memo,
                &mut projection,
                key,
                format!("__json_group_key_{ordinal}"),
                control,
            )?
        } else {
            if memo
                .scalars
                .value_type(key)
                .value_type()
                .contains_json_leaf()
            {
                return Err(SqlCompileError::Compilation(
                    "Grouping keys cannot contain a nested JSON value".into(),
                ));
            }
            key
        };
        let ty = memo.scalars.value_type(key).clone();
        group_outputs.push(hidden_column(
            memo,
            format!("__group_identity_{ordinal}"),
            ty,
        ));
        group_by.push(key);
    }

    // The tuple is constructed after any Repeat null extension. One
    // aggregate state takes the entire actual row and merges it intact.
    let row_type = {
        let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
        let ty = novarocks_expression::typing::row_constructor_result(
            originals
                .iter()
                .map(|&key| (None, memo.scalars.value_type(key))),
            &mut work,
        )
        .map_err(typing_failure)?;
        work.finish()?;
        ty
    };
    let tuple = trusted_scalar(
        memo,
        "row",
        "builtin.scalar/row/v1",
        originals,
        Some(&row_type),
        control,
    )?;
    let tuple = project_hidden(
        memo,
        &mut projection,
        tuple,
        "__group_input_row".into(),
        control,
    )?;
    let input = project_group(memo, input, projection);
    // An empty group has no row to represent it, so its row is NULL.
    let empty_groups = aggregate.output_layout.empty_groups.clone();
    let representative_name = if empty_groups.is_empty() {
        JSON_GROUP_REPRESENTATIVE_NAME
    } else {
        "any_value"
    };
    let representative = resolve_aggregate_binding(
        memo.function_catalog(),
        &memo.scalars,
        representative_name,
        &[tuple],
        &[],
        true,
        DecimalOverflowPolicy::ReportError,
        control,
    )?;
    let FunctionResultType::Scalar(result) = &representative.selected.result_type else {
        return Err(SqlCompileError::Compilation(
            "Group representative is not a row result".into(),
        ));
    };
    let required = row_type
        .with_nullable(!empty_groups.is_empty())
        .expect("validated root NULL contract");
    if result != &required {
        return Err(SqlCompileError::Compilation(
            "Group representative differs from its required input row declaration".into(),
        ));
    }
    let representative_column = hidden_column(memo, "__group_output_row".into(), result.clone());
    let mut calls = aggregate.aggregates.clone();
    calls.push(ScalarAggregateSpec {
        name: representative_name.into(),
        output_column_id: representative_column.column_id,
        distinct: false,
        source: AggregateArgumentSource::logical_update(vec![tuple], Vec::new(), representative),
    });
    let mut call_outputs = aggregate.output_layout.aggregate_columns.clone();
    call_outputs.push(representative_column.clone());
    let constants = (0..group_outputs.len())
        .map(|key| empty_groups.iter().any(|group| group[key].is_some()))
        .collect::<Vec<_>>();
    let key_columns = group_outputs.clone();
    let layout =
        AggregateOutputLayout::new(group_outputs, call_outputs).with_empty_groups(empty_groups);
    let output = layout.full_output_columns();
    let aggregate_group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalAggregate(LogicalAggregateOp::single(group_by, calls, layout, output)),
        children: vec![input],
    });

    let row = make_column_ref_expr(&mut memo.scalars, &representative_column, control)?;
    let mut items = Vec::with_capacity(aggregate.output_columns.len());
    for output in &aggregate.output_columns {
        let value = if let Some(ordinal) = aggregate
            .output_layout
            .group_key_columns
            .iter()
            .position(|column| column.column_id == output.column_id)
        {
            if constants[ordinal] {
                make_column_ref_expr(&mut memo.scalars, &key_columns[ordinal], control)?
            } else {
                representative_field(memo, row, ordinal, &output.value_type, control)?
            }
        } else {
            make_column_ref_expr(&mut memo.scalars, output, control)?
        };
        items.push(project_item(value, output));
    }
    Ok(NewExpr {
        op: Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        children: vec![aggregate_group],
    })
}

pub(super) fn has_json_group_keys(memo: &Memo, aggregate: &LogicalAggregateOp) -> bool {
    aggregate.group_by.iter().any(|&key| {
        memo.scalars
            .value_type(key)
            .value_type()
            .contains_json_leaf()
    })
}

fn materialize_group_expressions(
    memo: &mut Memo,
    input: GroupId,
    mut columns: Vec<OutputColumn>,
    group_by: &[ScalarId],
    control: &dyn PureCompileControl,
) -> Result<(GroupId, Vec<OutputColumn>, Vec<ScalarId>), SqlCompileError> {
    let mut items = Vec::new();
    let mut keys = Vec::with_capacity(group_by.len());
    for (ordinal, &key) in group_by.iter().enumerate() {
        if matches!(memo.scalars.node(key), ScalarNode::ColumnRef(_)) {
            keys.push(key);
            continue;
        }
        let name = format!("__group_input_{ordinal}");
        let ty = memo.scalars.value_type(key).clone();
        let column = hidden_column(memo, name, ty);
        items.push(project_item(key, &column));
        keys.push(make_column_ref_expr(&mut memo.scalars, &column, control)?);
        columns.push(column);
    }
    if items.is_empty() {
        return Ok((input, columns, keys));
    }
    let mut passthrough =
        passthrough_items(memo, &columns[..columns.len() - items.len()], control)?;
    passthrough.extend(items);
    Ok((project_group(memo, input, passthrough), columns, keys))
}

pub(super) fn canonical_json_key(
    memo: &mut Memo,
    input: ScalarId,
    control: &dyn PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    let catalog = memo
        .function_catalog
        .as_ref()
        .expect("installed function catalog");
    intern_json_canonical_key_projection(catalog.as_ref(), &mut memo.scalars, input, control)
}

pub(super) fn project_canonical_json_key(
    memo: &mut Memo,
    input: GroupId,
    value: ScalarId,
    control: &dyn PureCompileControl,
) -> Result<(GroupId, ScalarId), SqlCompileError> {
    let columns = memo.groups[input]
        .logical_props
        .as_ref()
        .ok_or_else(|| {
            SqlCompileError::Compilation("JSON distinct input lacks its columns".into())
        })?
        .output_columns
        .clone();
    let mut items = passthrough_items(memo, &columns, control)?;
    let key = canonical_json_key(memo, value, control)?;
    let key = project_hidden(memo, &mut items, key, "__json_distinct_key".into(), control)?;
    let group = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        children: vec![input],
    });
    Ok((group, key))
}

fn trusted_scalar(
    memo: &mut Memo,
    name: &str,
    id: &str,
    args: Vec<ScalarId>,
    result_constraint: Option<&FunctionValueType>,
    control: &dyn PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    let arguments = args
        .iter()
        .map(|&arg| function_argument(&memo.scalars, arg, control))
        .collect::<Result<Vec<_>, _>>()?;
    let resolved = memo.function_catalog().resolve_trusted_scalar_binding(
        &FunctionId::try_new(id).expect("valid internal grouping scalar identity"),
        FunctionBindingRequest {
            arguments: &arguments,
            logical_argument_count: arguments.len(),
            expected_result_type: result_constraint,
        },
        control,
    )?;
    let FunctionResultType::Scalar(result) = &resolved.selected.result_type else {
        return Err(SqlCompileError::Compilation(
            "Group representative projection is not scalar".into(),
        ));
    };
    let result = result.clone();
    let binding = if let Some(constraint) = result_constraint {
        SqlFunctionBinding::from_plan_with_constraint(
            BINDING_AUTHORITY,
            resolved,
            DecimalOverflowPolicy::ReportError,
            SqlResultConstraintOrigin::RowConstructor,
            Some(constraint.clone()),
        )
    } else {
        SqlFunctionBinding::from_plan(
            BINDING_AUTHORITY,
            resolved,
            DecimalOverflowPolicy::ReportError,
        )
    };
    intern_call(memo, name, args, binding, result, control)
}

fn representative_field(
    memo: &mut Memo,
    row: ScalarId,
    ordinal: usize,
    declared: &FunctionValueType,
    control: &dyn PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    let ordinal = i32::try_from(ordinal)
        .map_err(|_| SqlCompileError::Compilation("Group key ordinal exceeds INTEGER".into()))?;
    let ordinal = intern_typed(
        &mut memo.scalars,
        &TypedExpr {
            kind: ExprKind::Literal(LiteralValue::Int(i64::from(ordinal))),
            value_type: FunctionValueType::new(DataType::Int32, false),
        },
        control,
    )?;
    let field = trusted_scalar(
        memo,
        "__row_field",
        "builtin.scalar/__row_field/v1",
        vec![row, ordinal],
        None,
        control,
    )?;
    if memo.scalars.value_type(field) != declared {
        return Err(SqlCompileError::Compilation(
            "Group representative field differs from its original output declaration".into(),
        ));
    }
    Ok(field)
}

fn intern_call(
    memo: &mut Memo,
    name: &str,
    args: Vec<ScalarId>,
    binding: SqlFunctionBinding,
    result: FunctionValueType,
    control: &dyn PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    memo.scalars.intern_observed(
        ScalarNode::FunctionCall {
            name: name.into(),
            args,
            distinct: false,
            volatility: binding.semantics.volatility,
            binding,
        },
        result,
        control,
    )
}

fn typing_failure(error: novarocks_expression::typing::TypingError) -> SqlCompileError {
    match error {
        novarocks_expression::typing::TypingError::Control(error) => error.into(),
        error => SqlCompileError::Compilation(error.to_string()),
    }
}

fn hidden_column(memo: &mut Memo, name: String, value_type: FunctionValueType) -> OutputColumn {
    OutputColumn {
        column_id: memo.factory.create(None, name.clone(), value_type.clone()),
        name,
        value_type,
        is_internal: true,
    }
}

fn project_hidden(
    memo: &mut Memo,
    items: &mut Vec<ScalarProjectItem>,
    value: ScalarId,
    name: String,
    control: &dyn PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    let column = hidden_column(memo, name, memo.scalars.value_type(value).clone());
    items.push(project_item(value, &column));
    make_column_ref_expr(&mut memo.scalars, &column, control)
}

fn project_item(expr: ScalarId, output: &OutputColumn) -> ScalarProjectItem {
    ScalarProjectItem {
        expr,
        output_name: output.name.clone(),
        output_column_id: output.column_id,
        expr_display: None,
    }
}

fn passthrough_items(
    memo: &mut Memo,
    columns: &[OutputColumn],
    control: &dyn PureCompileControl,
) -> Result<Vec<ScalarProjectItem>, SqlCompileError> {
    columns
        .iter()
        .map(|column| {
            let expr = make_column_ref_expr(&mut memo.scalars, column, control)?;
            Ok(project_item(expr, column))
        })
        .collect()
}

fn project_group(memo: &mut Memo, input: GroupId, items: Vec<ScalarProjectItem>) -> GroupId {
    memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::LogicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        children: vec![input],
    })
}
