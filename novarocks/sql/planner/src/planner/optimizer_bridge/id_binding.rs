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

use std::collections::HashSet;

use novarocks_scalar_types::PureCompileControl;

use crate::analysis::{ExprKind, SortItem, TypedExpr};
use crate::column_id::ColumnId;
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{
    ChangeEventExpandOp, GenerateSeriesOp, Operator, PhysicalDistributionOp,
    PhysicalHashAggregateOp, PhysicalHashJoinOp, PhysicalNestLoopJoinOp, ProjectOp, RepeatOp,
    RowPatternOp, TableFunctionOp, WindowOp,
};
use crate::optimizer::optimized_tree::OptimizedOperatorNode;
use crate::optimizer::property::DistributionSpec;
use crate::optimizer::scalar::ScalarArena;
use crate::planner::optimizer_bridge::scalar::{
    materialize, materialize_aggregate_calls, materialize_exprs, materialize_project_items,
    materialize_row_pattern, materialize_sort_keys, materialize_window_exprs,
};

pub(crate) fn verify_optimized_tree_id_binding(
    plan: &OptimizedOperatorNode,
    control: &dyn PureCompileControl,
) -> Result<(), SqlCompileError> {
    let scalars = plan
        .execution_props
        .scalar_arena
        .as_deref()
        .ok_or_else(|| {
            "OptimizedOperatorNode missing scalar arena for optimizer id binding verification"
                .to_string()
        })?;
    verify_node(plan, scalars, control).map(|_| ())
}

fn verify_node(
    node: &OptimizedOperatorNode,
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let child_outputs = node
        .children
        .iter()
        .map(|child| verify_node(child, scalars, control))
        .collect::<Result<Vec<_>, _>>()?;

    let derived = match &node.op {
        Operator::PhysicalSystemTable(op) => {
            Ok(output_ids(op.columns.iter().map(|column| column.column_id)))
        }
        Operator::PhysicalScan(op) => Ok(output_ids(op.columns.iter().map(|c| c.column_id))),
        Operator::PhysicalValues(op) => {
            let empty = HashSet::new();
            for row in &op.rows {
                for expr in row {
                    let expr = materialize(scalars, *expr, control)?;
                    verify_expr(&expr, &empty, "PhysicalValues row")?;
                }
            }
            Ok(output_ids(op.columns.iter().map(|c| c.column_id)))
        }
        Operator::PhysicalGenerateSeries(op) => Ok(verify_generate_series(op)?),
        Operator::PhysicalCTEConsume(op) => {
            op.validate_mapping()?;
            for producer_id in &op.producer_column_ids {
                verify_output_id(*producer_id, "PhysicalCTEConsume producer mapping")?;
            }
            Ok(output_ids(op.output_columns.iter().map(|c| c.column_id)))
        }

        Operator::PhysicalFilter(op) => {
            let input = only_child(&child_outputs, "PhysicalFilter")?;
            let predicate = materialize(scalars, op.predicate, control)?;
            verify_expr(&predicate, input, "PhysicalFilter predicate")?;
            Ok(input.clone())
        }
        Operator::PhysicalSort(op) => {
            let input = only_child(&child_outputs, "PhysicalSort")?;
            let items = materialize_sort_keys(scalars, &op.items, control)?;
            verify_sort_items(&items, input, "PhysicalSort item")?;
            let analytic_partition_exprs =
                materialize_exprs(scalars, &op.analytic_partition_exprs, control)?;
            for expr in &analytic_partition_exprs {
                verify_expr(expr, input, "PhysicalSort analytic partition")?;
            }
            Ok(input.clone())
        }
        Operator::PhysicalTopN(op) => {
            let input = only_child(&child_outputs, "PhysicalTopN")?;
            let items = materialize_sort_keys(scalars, &op.items, control)?;
            verify_sort_items(&items, input, "PhysicalTopN item")?;
            Ok(input.clone())
        }
        Operator::PhysicalLimit(_)
        | Operator::PhysicalDistribution(_)
        | Operator::PhysicalAssertOneRow(_) => {
            let input = only_child(&child_outputs, "pass-through physical node")?;
            if let Operator::PhysicalDistribution(op) = &node.op {
                verify_distribution(op, input)?;
            }
            Ok(input.clone())
        }

        Operator::PhysicalProject(op) => verify_project(op, &child_outputs, scalars, control),
        Operator::PhysicalHashAggregate(op) => {
            verify_hash_aggregate(op, &child_outputs, scalars, control)
        }
        Operator::PhysicalWindow(op) => verify_window(op, &child_outputs, scalars, control),
        Operator::PhysicalRowPattern(op) => {
            verify_row_pattern(op, &child_outputs, scalars, control)
        }
        Operator::PhysicalHashJoin(op) => verify_hash_join(op, &child_outputs, scalars, control),
        Operator::PhysicalNestLoopJoin(op) => {
            verify_nested_loop_join(op, &child_outputs, scalars, control)
        }
        Operator::PhysicalTableFunction(op) => {
            verify_table_function(op, &child_outputs, scalars, control)
        }
        Operator::PhysicalRepeat(op) => Ok(verify_repeat(op, &child_outputs)?),
        Operator::PhysicalPersistentGroupingHash(op) => {
            let [child] = child_outputs.as_slice() else {
                return Err("PersistentGroupingHash requires one input"
                    .to_string()
                    .into());
            };
            if op.key_columns.iter().any(|column| !child.contains(column)) {
                return Err("PersistentGroupingHash input key is absent"
                    .to_string()
                    .into());
            }
            for column in &op.output_columns {
                verify_output_id(column.column_id, "PersistentGroupingHash output")?;
            }
            Ok(output_ids(
                op.output_columns.iter().map(|column| column.column_id),
            ))
        }
        Operator::PhysicalContentApply(op) => {
            if child_outputs.len() != 2 {
                return Err("PhysicalContentApply requires two inputs"
                    .to_string()
                    .into());
            }
            let outputs = output_ids(op.output_columns.iter().map(|column| column.column_id));
            for column in &op.output_columns {
                verify_output_id(column.column_id, "PhysicalContentApply output")?;
            }
            Ok(outputs)
        }
        Operator::PhysicalChangeEventExpand(op) => {
            verify_change_event_expand(op, &child_outputs, scalars, control)
        }

        Operator::PhysicalUnion(op) => {
            Ok(output_ids(op.output_columns.iter().map(|c| c.column_id)))
        }
        Operator::PhysicalIntersect(op) => {
            Ok(output_ids(op.output_columns.iter().map(|c| c.column_id)))
        }
        Operator::PhysicalExcept(op) => {
            Ok(output_ids(op.output_columns.iter().map(|c| c.column_id)))
        }
        Operator::PhysicalCTEProduce(op) => {
            let input = only_child(&child_outputs, "PhysicalCTEProduce")?;
            for column in &op.output_columns {
                verify_output_id(column.column_id, "PhysicalCTEProduce output")?;
            }
            if !op.output_columns.is_empty() {
                let child = node
                    .children
                    .first()
                    .ok_or_else(|| "PhysicalCTEProduce expected one child".to_string())?;
                if child.output_columns.len() != op.output_columns.len() {
                    return Err(format!(
                        "PhysicalCTEProduce output arity mismatch: child has {}, declared has {}",
                        child.output_columns.len(),
                        op.output_columns.len()
                    )
                    .into());
                }
                for (idx, (child_col, declared_col)) in child
                    .output_columns
                    .iter()
                    .zip(op.output_columns.iter())
                    .enumerate()
                {
                    if child_col.column_id != declared_col.column_id {
                        return Err(format!(
                            "PhysicalCTEProduce output ColumnId mismatch at index {}: child={}, declared={}",
                            idx, child_col.column_id, declared_col.column_id
                        ).into());
                    }
                }
            }
            Ok(if op.output_columns.is_empty() {
                input.clone()
            } else {
                output_ids(op.output_columns.iter().map(|c| c.column_id))
            })
        }
        Operator::PhysicalCTEAnchor(_) => {
            if child_outputs.len() != 2 {
                return Err(format!(
                    "PhysicalCTEAnchor expected 2 children, got {}",
                    child_outputs.len()
                )
                .into());
            }
            Ok(child_outputs[1].clone())
        }
        other => Err(format!(
            "non-physical operator reached optimizer id binding verifier: {:?}",
            other
        )
        .into()),
    }?;
    if matches!(
        node.op,
        Operator::PhysicalHashJoin(_) | Operator::PhysicalNestLoopJoin(_)
    ) {
        // Conditions bind against both inputs. Only the selected occurrences
        // (including an explicit empty selection) are visible to the parent.
        let output = declared_node_output_ids(node)?;
        for &id in &output {
            verify_declared_output_id(id, &derived, "Join")?;
        }
        return Ok(output);
    }
    let declared = if uses_declared_node_outputs(&node.op) {
        declared_node_output_ids(node)?
    } else {
        HashSet::new()
    };
    if declared.is_empty() {
        Ok(derived)
    } else {
        Ok(declared)
    }
}

fn verify_project(
    op: &ProjectOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let input = only_child(child_outputs, "PhysicalProject")?;
    let items = materialize_project_items(scalars, &op.items, control)?;
    for item in &items {
        verify_expr(&item.expr, input, "PhysicalProject item")?;
        verify_output_id(item.output_column_id, "PhysicalProject output")?;
    }
    Ok(output_ids(items.iter().map(|item| item.output_column_id)))
}

fn verify_hash_aggregate(
    op: &PhysicalHashAggregateOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let input = only_child(child_outputs, "PhysicalHashAggregate")?;
    let group_by = materialize_exprs(scalars, &op.group_by, control)?;
    for expr in &group_by {
        verify_expr(expr, input, "PhysicalHashAggregate group-by")?;
    }
    op.output_layout
        .validate_aggregate_calls(&op.aggregates, op.state_inputs.len())
        .map_err(|err| format!("PhysicalHashAggregate layout contract: {err}"))?;
    op.output_layout
        .validate_visible_outputs(&op.output_columns)
        .map_err(|err| format!("PhysicalHashAggregate visible outputs contract: {err}"))?;
    let aggregates =
        materialize_aggregate_calls(scalars, &op.aggregates, &op.output_layout, control)?;
    for (idx, aggregate) in aggregates.iter().enumerate() {
        if let Some(state) = op.state_inputs[idx] {
            verify_input_id(state, input, "PhysicalHashAggregate state")?;
        } else {
            if let Some(column) = aggregate.source.filter_input() {
                verify_input_id(column, input, "PhysicalHashAggregate aggregate filter")?;
            }
            for (ordinal, arg) in aggregate.source.arguments().iter().enumerate() {
                let context = "PhysicalHashAggregate aggregate arg";
                if let Some(column) = aggregate.source.projected_argument(ordinal) {
                    verify_input_id(column, input, context)?;
                } else {
                    verify_expr(arg, input, context)?;
                }
            }
            for (ordinal, sort) in aggregate.source.order_by().iter().enumerate() {
                let context = "PhysicalHashAggregate aggregate order-by";
                if let Some(column) = aggregate.source.projected_order_key(ordinal) {
                    verify_input_id(column, input, context)?;
                } else {
                    verify_expr(&sort.expr, input, context)?;
                }
            }
        }
        verify_output_id(
            aggregate.output_column_id,
            "PhysicalHashAggregate aggregate output",
        )?;
    }
    let mut out = HashSet::new();
    for column in &op.output_columns {
        verify_output_id(column.column_id, "PhysicalHashAggregate visible output")?;
        out.insert(column.column_id);
    }
    for column in &op.output_layout.group_key_columns {
        verify_output_id(
            column.column_id,
            "PhysicalHashAggregate group layout output",
        )?;
        out.insert(column.column_id);
    }
    for aggregate in &aggregates {
        verify_output_id(
            aggregate.output_column_id,
            "PhysicalHashAggregate aggregate output",
        )?;
        out.insert(aggregate.output_column_id);
    }
    Ok(out)
}

fn verify_window(
    op: &WindowOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let input = only_child(child_outputs, "PhysicalWindow")?;
    let window_exprs =
        materialize_window_exprs(scalars, &op.window_exprs, &op.output_columns, control)?;
    for window in &window_exprs {
        for arg in &window.args {
            verify_expr(arg, input, "PhysicalWindow arg")?;
        }
        for expr in &window.partition_by {
            verify_expr(expr, input, "PhysicalWindow partition")?;
        }
        verify_sort_items(&window.order_by, input, "PhysicalWindow order-by")?;
        verify_output_id(window.output_column_id, "PhysicalWindow output")?;
    }
    Ok(output_ids(op.output_columns.iter().map(|c| c.column_id)))
}

fn verify_row_pattern(
    op: &RowPatternOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let input = only_child(child_outputs, "PhysicalRowPattern")?;
    let spec = materialize_row_pattern(scalars, &op.spec, control)?;
    for expr in &spec.partition_by {
        verify_expr(expr, input, "PhysicalRowPattern partition")?;
    }
    verify_sort_items(&spec.order_by, input, "PhysicalRowPattern order-by")?;
    for source in spec.read_sources() {
        verify_input_id(source, input, "PhysicalRowPattern read")?;
    }
    for created in spec.created_columns() {
        verify_output_id(created, "PhysicalRowPattern output")?;
    }
    let rows = output_ids(spec.rows.iter().map(|read| read.output));
    for (call, _) in &spec.aggregates {
        for argument in call.source.arguments() {
            verify_expr(argument, &rows, "PhysicalRowPattern aggregate argument")?;
        }
    }
    let visible = output_ids(spec.condition_columns());
    for (_, condition) in &spec.definitions {
        verify_expr(condition, &visible, "PhysicalRowPattern condition")?;
    }
    let measures = output_ids(spec.measure_columns());
    let outputs = output_ids(op.output_columns.iter().map(|column| column.column_id));
    for &output in &outputs {
        if !measures.contains(&output) {
            verify_input_id(output, input, "PhysicalRowPattern output")?;
        }
    }
    Ok(outputs)
}

fn verify_hash_join(
    op: &PhysicalHashJoinOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let (left, right) = two_children(child_outputs, "PhysicalHashJoin")?;
    for eq in op
        .condition
        .keys()
        .iter()
        .chain(op.condition.scope_keys().into_iter().flatten())
    {
        let left_key = materialize(scalars, eq.left, control)?;
        let right_key = materialize(scalars, eq.right, control)?;
        verify_expr(&left_key, left, "PhysicalHashJoin left key")?;
        verify_expr(&right_key, right, "PhysicalHashJoin right key")?;
    }
    if let Some(condition) = op.condition.residual() {
        let condition = materialize(scalars, *condition, control)?;
        verify_expr(
            &condition,
            &union_ids(left, right),
            "PhysicalHashJoin other condition",
        )?;
    }
    Ok(verify_join_output(
        op.join_type,
        left,
        right,
        "PhysicalHashJoin mark output",
    )?)
}

fn verify_nested_loop_join(
    op: &PhysicalNestLoopJoinOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let (left, right) = two_children(child_outputs, "PhysicalNestLoopJoin")?;
    if let Some(member) = op.member {
        verify_expr(
            &materialize(scalars, member.probe, control)?,
            left,
            "nested-loop probe member",
        )?;
        verify_expr(
            &materialize(scalars, member.build, control)?,
            right,
            "nested-loop build member",
        )?;
    }
    if let Some(condition) = &op.condition {
        let condition = materialize(scalars, *condition, control)?;
        verify_expr(
            &condition,
            &union_ids(left, right),
            "PhysicalNestLoopJoin condition",
        )?;
    }
    Ok(verify_join_output(
        op.join_type,
        left,
        right,
        "PhysicalNestLoopJoin mark output",
    )?)
}

fn verify_join_output(
    kind: crate::common::JoinKind,
    left: &HashSet<ColumnId>,
    right: &HashSet<ColumnId>,
    mark_context: &str,
) -> Result<HashSet<ColumnId>, String> {
    if let crate::common::JoinKind::LeftMark { mark, .. } = kind {
        verify_output_id(mark, mark_context)?;
        if left.contains(&mark) || right.contains(&mark) {
            return Err("mark output reuses an input ColumnId".into());
        }
        let mut output = left.clone();
        output.insert(mark);
        return Ok(output);
    }
    use crate::common::JoinKind;
    Ok(match kind {
        JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::NullAwareLeftAnti => left.clone(),
        JoinKind::RightSemi | JoinKind::RightAnti => right.clone(),
        _ => union_ids(left, right),
    })
}

fn verify_table_function(
    op: &TableFunctionOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let input = only_child(child_outputs, "PhysicalTableFunction")?;
    let args = materialize_exprs(scalars, &op.args, control)?;
    for arg in &args {
        verify_expr(arg, input, "PhysicalTableFunction arg")?;
    }
    let mut out = input.clone();
    out.extend(op.output_columns.iter().map(|c| c.column_id));
    verify_ids(&out, "PhysicalTableFunction output")?;
    Ok(out)
}

fn verify_repeat(
    op: &RepeatOp,
    child_outputs: &[HashSet<ColumnId>],
) -> Result<HashSet<ColumnId>, String> {
    let input = only_child(child_outputs, "PhysicalRepeat")?;
    for column_id in &op.all_rollup_column_ids {
        verify_input_id(*column_id, input, "PhysicalRepeat rollup key")?;
    }
    for column_id in op.repeat_column_ref_ids.iter().flatten() {
        verify_input_id(*column_id, input, "PhysicalRepeat non-null key")?;
    }
    if op.grouping_fn_arg_ids.len() != op.grouping_fn_args.len() {
        return Err(format!(
            "PhysicalRepeat grouping function id metadata mismatch: args={}, ids={}",
            op.grouping_fn_args.len(),
            op.grouping_fn_arg_ids.len()
        ));
    }
    for column_id in op.grouping_fn_arg_ids.iter().flatten() {
        verify_input_id(*column_id, input, "PhysicalRepeat grouping arg")?;
    }
    let mut out = input.clone();
    for (_, column_id) in &op.grouping_fn_ids {
        verify_output_id(*column_id, "PhysicalRepeat grouping output")?;
        out.insert(*column_id);
    }
    Ok(out)
}

fn verify_change_event_expand(
    op: &ChangeEventExpandOp,
    child_outputs: &[HashSet<ColumnId>],
    scalars: &ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<HashSet<ColumnId>, SqlCompileError> {
    let input = only_child(child_outputs, "PhysicalChangeEventExpand")?;
    let outputs = output_ids(op.output_columns.iter().map(|c| c.column_id));
    verify_declared_output_id(
        op.effect_column_id,
        &outputs,
        "PhysicalChangeEventExpand effect column",
    )?;
    for event in &op.events {
        if let Some(predicate) = event.predicate {
            let predicate = materialize(scalars, predicate, control)?;
            verify_expr(&predicate, input, "PhysicalChangeEventExpand predicate")?;
        }
        for assignment in &event.assignments {
            verify_declared_output_id(
                assignment.output_column_id,
                &outputs,
                "PhysicalChangeEventExpand assignment output",
            )?;
            if let Some(expr) = assignment.expr {
                let expr = materialize(scalars, expr, control)?;
                verify_expr(&expr, input, "PhysicalChangeEventExpand assignment")?;
            }
        }
    }
    Ok(outputs)
}

fn verify_generate_series(op: &GenerateSeriesOp) -> Result<HashSet<ColumnId>, String> {
    verify_output_id(op.output_column_id, "PhysicalGenerateSeries output")?;
    Ok(output_ids(std::iter::once(op.output_column_id)))
}

fn verify_distribution(
    op: &PhysicalDistributionOp,
    input: &HashSet<ColumnId>,
) -> Result<(), String> {
    if let DistributionSpec::HashPartitioned { cols, .. } = &op.spec {
        for column_id in cols {
            verify_input_id(*column_id, input, "PhysicalDistribution hash column")?;
        }
    }
    Ok(())
}

#[recursive::recursive]
fn verify_expr(expr: &TypedExpr, input: &HashSet<ColumnId>, context: &str) -> Result<(), String> {
    match &expr.kind {
        ExprKind::ColumnRef {
            column_id, column, ..
        } => {
            if *column_id == ColumnId::UNSET {
                return Err(format!("{context}: UNSET ColumnRef `{column}`"));
            }
            verify_input_id(*column_id, input, &format!("{context} `{column}`"))
        }
        ExprKind::StaticMark
        | ExprKind::LocalValue(_)
        | ExprKind::LambdaParamRef { .. }
        | ExprKind::Literal(_)
        | ExprKind::Constant(_) => Ok(()),
        ExprKind::BooleanConnective { left, right, .. }
        | ExprKind::Let {
            initializer: left,
            body: right,
            ..
        } => {
            verify_expr(left, input, context)?;
            verify_expr(right, input, context)
        }
        ExprKind::Cast { expr, .. } | ExprKind::IsNull { expr, .. } | ExprKind::Nested(expr) => {
            verify_expr(expr, input, context)
        }
        ExprKind::FunctionCall { args, .. } | ExprKind::AggregateCall { args, .. } => {
            for arg in args {
                verify_expr(arg, input, context)?;
            }
            if let ExprKind::AggregateCall {
                order_by, filter, ..
            } = &expr.kind
            {
                verify_sort_items(order_by, input, context)?;
                if let Some(predicate) = filter {
                    verify_expr(predicate, input, context)?;
                }
            }
            Ok(())
        }
        ExprKind::LambdaFunction { body, .. } | ExprKind::Lambda { body, .. } => {
            verify_expr(body, input, context)
        }
        ExprKind::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                verify_expr(operand, input, context)?;
            }
            for (when, then) in when_then {
                verify_expr(when, input, context)?;
                verify_expr(then, input, context)?;
            }
            if let Some(else_expr) = else_expr {
                verify_expr(else_expr, input, context)?;
            }
            Ok(())
        }
        ExprKind::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                verify_expr(arg, input, context)?;
            }
            for expr in partition_by {
                verify_expr(expr, input, context)?;
            }
            verify_sort_items(order_by, input, context)
        }
        ExprKind::SubqueryPlaceholder { .. } => Err(format!(
            "{context}: subquery placeholder reached executable physical plan"
        )),
    }
}

fn verify_sort_items(
    items: &[SortItem],
    input: &HashSet<ColumnId>,
    context: &str,
) -> Result<(), String> {
    for item in items {
        verify_expr(&item.expr, input, context)?;
    }
    Ok(())
}

fn only_child<'a>(
    child_outputs: &'a [HashSet<ColumnId>],
    context: &str,
) -> Result<&'a HashSet<ColumnId>, String> {
    if child_outputs.len() != 1 {
        return Err(format!(
            "{context} expected 1 child, got {}",
            child_outputs.len()
        ));
    }
    Ok(&child_outputs[0])
}

fn two_children<'a>(
    child_outputs: &'a [HashSet<ColumnId>],
    context: &str,
) -> Result<(&'a HashSet<ColumnId>, &'a HashSet<ColumnId>), String> {
    if child_outputs.len() != 2 {
        return Err(format!(
            "{context} expected 2 children, got {}",
            child_outputs.len()
        ));
    }
    Ok((&child_outputs[0], &child_outputs[1]))
}

fn output_ids(ids: impl IntoIterator<Item = ColumnId>) -> HashSet<ColumnId> {
    ids.into_iter()
        .filter(|id| *id != ColumnId::UNSET)
        .collect()
}

fn declared_node_output_ids(node: &OptimizedOperatorNode) -> Result<HashSet<ColumnId>, String> {
    let mut out = HashSet::new();
    for column in &node.output_columns {
        verify_output_id(
            column.column_id,
            &format!(
                "OptimizedOperatorNode output `{}` on {:?}",
                column.name, node.op
            ),
        )?;
        out.insert(column.column_id);
    }
    Ok(out)
}

fn uses_declared_node_outputs(op: &Operator) -> bool {
    !matches!(
        op,
        Operator::PhysicalFilter(_)
            | Operator::PhysicalProject(_)
            | Operator::PhysicalSort(_)
            | Operator::PhysicalTopN(_)
            | Operator::PhysicalLimit(_)
            | Operator::PhysicalDistribution(_)
            | Operator::PhysicalAssertOneRow(_)
            | Operator::PhysicalHashAggregate(_)
            | Operator::PhysicalRepeat(_)
    )
}

fn verify_ids(ids: &HashSet<ColumnId>, context: &str) -> Result<(), String> {
    for column_id in ids {
        verify_output_id(*column_id, context)?;
    }
    Ok(())
}

fn verify_output_id(column_id: ColumnId, context: &str) -> Result<(), String> {
    if column_id == ColumnId::UNSET {
        return Err(format!("{context}: output ColumnId::UNSET"));
    }
    Ok(())
}

fn verify_input_id(
    column_id: ColumnId,
    input: &HashSet<ColumnId>,
    context: &str,
) -> Result<(), String> {
    verify_output_id(column_id, context)?;
    if !input.contains(&column_id) {
        let mut available = input.iter().map(|id| id.0).collect::<Vec<_>>();
        available.sort_unstable();
        return Err(format!(
            "{context}: ColumnId({}) is not produced by child scope; available={:?}",
            column_id.0, available
        ));
    }
    Ok(())
}

fn verify_declared_output_id(
    column_id: ColumnId,
    outputs: &HashSet<ColumnId>,
    context: &str,
) -> Result<(), String> {
    verify_output_id(column_id, context)?;
    if !outputs.contains(&column_id) {
        let mut available = outputs.iter().map(|id| id.0).collect::<Vec<_>>();
        available.sort_unstable();
        return Err(format!(
            "{context}: ColumnId({}) is not declared by operator output columns; available={:?}",
            column_id.0, available
        ));
    }
    Ok(())
}

fn union_ids(left: &HashSet<ColumnId>, right: &HashSet<ColumnId>) -> HashSet<ColumnId> {
    let mut out = left.clone();
    out.extend(right.iter().copied());
    out
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::DataType;

    use super::*;
    use crate::analysis::{ExprKind, OutputColumn, ProjectItem, TypedExpr};
    use crate::optimizer::operator::{
        AggMode, AggregateOutputLayout, CTEConsumeOp, PhysicalHashAggregateOp, ProjectOp, RepeatOp,
        ValuesOp,
    };
    use crate::optimizer::optimized_tree::{PlanExecutionProps, attach_scalar_arena};
    use crate::optimizer::scalar::ScalarArena;
    use crate::optimizer::statistics::Statistics;
    use crate::planner::optimizer_bridge::scalar::{
        intern_aggregate_calls, intern_exprs, intern_project_items,
    };
    use crate::planner::payload::AggregateCall;

    fn int_col(column_id: ColumnId, name: &str) -> OutputColumn {
        OutputColumn {
            column_id,
            name: name.to_string(),
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),

            is_internal: false,
        }
    }

    fn column_ref(column_id: ColumnId, name: &str) -> TypedExpr {
        TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id,
                qualifier: None,
                column: name.to_string(),
            },
            value_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, false),
        }
    }

    fn values_node(columns: Vec<OutputColumn>) -> OptimizedOperatorNode {
        OptimizedOperatorNode {
            op: Operator::PhysicalValues(ValuesOp {
                rows: vec![],
                columns: columns.clone(),
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: columns,
            execution_props: PlanExecutionProps::default(),
        }
    }

    fn project_over(
        child: OptimizedOperatorNode,
        expr: TypedExpr,
        output_id: ColumnId,
    ) -> OptimizedOperatorNode {
        let mut scalars = child
            .execution_props
            .scalar_arena
            .as_deref()
            .cloned()
            .unwrap_or_else(ScalarArena::new);
        let items = vec![ProjectItem {
            expr,
            output_name: "p".to_string(),
            output_column_id: output_id,
        }];
        let mut plan = OptimizedOperatorNode {
            op: Operator::PhysicalProject(ProjectOp {
                items: intern_project_items(
                    &mut scalars,
                    &items,
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                output_qualifier: None,
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![int_col(output_id, "p")],
            execution_props: PlanExecutionProps::default(),
        };
        attach_scalar_arena(&mut plan, Arc::new(scalars));
        plan
    }

    fn hash_aggregate_over(
        child: OptimizedOperatorNode,
        aggregate_output_id: ColumnId,
        declared_visible_id: ColumnId,
    ) -> OptimizedOperatorNode {
        let mut scalars = child
            .execution_props
            .scalar_arena
            .as_deref()
            .cloned()
            .unwrap_or_else(ScalarArena::new);
        let aggregate_calls = vec![AggregateCall {
            name: "max".to_string(),
            distinct: false,
            result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
            output_column_id: aggregate_output_id,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![column_ref(ColumnId::new_for_test(1), "a")],
                vec![],
                crate::functions::test_resolved_aggregate("max", &[DataType::Int32], false),
            ),
        }];
        let mut plan = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by: vec![],
                aggregates: intern_aggregate_calls(
                    &mut scalars,
                    &aggregate_calls,
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                output_layout: AggregateOutputLayout::new(
                    vec![],
                    vec![int_col(aggregate_output_id, "sum(a)")],
                ),
                output_columns: vec![int_col(aggregate_output_id, "sum(a)")],
                state_inputs: vec![None],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![int_col(declared_visible_id, "sum(a) + 1")],
            execution_props: PlanExecutionProps::default(),
        };
        attach_scalar_arena(&mut plan, Arc::new(scalars));
        plan
    }

    fn repeat_over(
        child: OptimizedOperatorNode,
        grouping_output_id: ColumnId,
    ) -> OptimizedOperatorNode {
        let rollup_id = ColumnId::new_for_test(1);
        OptimizedOperatorNode {
            op: Operator::PhysicalRepeat(RepeatOp {
                repeat_column_ref_list: vec![vec!["a".to_string()], vec![]],
                repeat_column_ref_ids: vec![vec![rollup_id], vec![]],
                all_rollup_columns: vec!["a".to_string()],
                all_rollup_column_ids: vec![rollup_id],
                grouping_key_aliases: vec![],
                grouping_fn_args: vec![("__grouping_fn_0".to_string(), vec!["a".to_string()])],
                grouping_fn_arg_ids: vec![vec![rollup_id]],
                grouping_fn_ids: vec![("__grouping_fn_0".to_string(), grouping_output_id)],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![int_col(rollup_id, "a")],
            execution_props: PlanExecutionProps::default(),
        }
    }

    #[test]
    fn p3_verify_optimized_tree_id_binding_rejects_unset_columnref() {
        let err = verify_expr(
            &column_ref(ColumnId::UNSET, "a"),
            &std::collections::HashSet::new(),
            "test expr",
        )
        .expect_err("UNSET ColumnRef must fail");
        assert!(err.contains("UNSET ColumnRef"), "unexpected err={err}");
    }

    #[test]
    fn p3_verify_optimized_tree_id_binding_rejects_missing_input_binding() {
        let input_id = ColumnId::new_for_test(1);
        let missing_id = ColumnId::new_for_test(99);
        let output_id = ColumnId::new_for_test(2);
        let plan = project_over(
            values_node(vec![int_col(input_id, "a")]),
            column_ref(missing_id, "a"),
            output_id,
        );

        let err =
            verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
                .expect_err("missing ColumnId must fail");
        assert!(
            err.to_string().contains("not produced by child scope"),
            "unexpected err={err}"
        );
    }

    #[test]
    fn p3_verify_optimized_tree_id_binding_rejects_logical_operator_with_planner_bridge_label() {
        let mut plan = values_node(vec![]);
        plan.op = Operator::LogicalValues(ValuesOp {
            rows: vec![],
            columns: vec![],
        });
        attach_scalar_arena(&mut plan, Arc::new(ScalarArena::new()));

        let err =
            verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
                .expect_err("logical op must fail");
        assert!(
            err.to_string().contains("optimizer id binding verifier"),
            "unexpected err={err}"
        );
        let stale_label = ["codegen", "id", "verifier"].join(" ");
        assert!(
            !err.to_string().contains(&stale_label),
            "unexpected err={err}"
        );
    }

    #[test]
    fn p3_hash_aggregate_outputs_aggregate_call_ids_not_declared_visible_ids() {
        let input_id = ColumnId::new_for_test(1);
        let aggregate_output_id = ColumnId::new_for_test(4);
        let visible_output_id = ColumnId::new_for_test(5);
        let project_output_id = ColumnId::new_for_test(6);
        let aggregate = hash_aggregate_over(
            values_node(vec![int_col(input_id, "a")]),
            aggregate_output_id,
            visible_output_id,
        );
        let plan = project_over(
            aggregate,
            column_ref(aggregate_output_id, "sum(a)"),
            project_output_id,
        );

        verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
            .expect("project should bind aggregate call output id");
    }

    #[test]
    fn p3_verify_optimized_tree_id_binding_accepts_hidden_group_key_layout_output() {
        let input_id = ColumnId::new_for_test(1);
        let group_output_id = ColumnId::new_for_test(4);
        let aggregate_output_id = ColumnId::new_for_test(5);
        let project_output_id = ColumnId::new_for_test(6);
        let child = values_node(vec![int_col(input_id, "a")]);
        let mut scalars = ScalarArena::new();
        let aggregate_calls = vec![AggregateCall {
            name: "max".to_string(),
            distinct: false,
            result_type: novarocks_scalar_types::FunctionValueType::new(DataType::Int32, true),
            output_column_id: aggregate_output_id,
            source: crate::binding::AggregateArgumentSource::uncertified(
                vec![column_ref(input_id, "a")],
                vec![],
                crate::functions::test_resolved_aggregate("max", &[DataType::Int32], false),
            ),
        }];
        let mut aggregate = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by: intern_exprs(
                    &mut scalars,
                    &[column_ref(input_id, "a")],
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                aggregates: intern_aggregate_calls(
                    &mut scalars,
                    &aggregate_calls,
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                output_layout: AggregateOutputLayout::new(
                    vec![int_col(group_output_id, "a")],
                    vec![int_col(aggregate_output_id, "sum(a)")],
                ),
                output_columns: vec![int_col(aggregate_output_id, "sum(a)")],
                state_inputs: vec![None],
            }),
            children: vec![child],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![int_col(aggregate_output_id, "sum(a)")],
            execution_props: PlanExecutionProps::default(),
        };
        attach_scalar_arena(&mut aggregate, Arc::new(scalars));
        let plan = project_over(
            aggregate,
            column_ref(group_output_id, "a"),
            project_output_id,
        );

        verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
            .expect("project should bind hidden group layout output id");
    }

    #[test]
    fn p3_repeat_outputs_grouping_function_ids_not_declared_passthrough_ids() {
        let input_id = ColumnId::new_for_test(1);
        let grouping_output_id = ColumnId::new_for_test(4);
        let project_output_id = ColumnId::new_for_test(5);
        let repeat = repeat_over(
            values_node(vec![int_col(input_id, "a")]),
            grouping_output_id,
        );
        let plan = project_over(
            repeat,
            column_ref(grouping_output_id, "__grouping_fn_0"),
            project_output_id,
        );

        verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
            .expect("project should bind Repeat grouping output id");
    }

    #[test]
    fn p3_distribution_over_repeat_preserves_grouping_outputs() {
        let input_id = ColumnId::new_for_test(1);
        let grouping_output_id = ColumnId::new_for_test(4);
        let repeat = repeat_over(
            values_node(vec![int_col(input_id, "a")]),
            grouping_output_id,
        );
        let distribution = OptimizedOperatorNode {
            op: Operator::PhysicalDistribution(PhysicalDistributionOp {
                spec: DistributionSpec::Gather,
            }),
            children: vec![repeat],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![int_col(input_id, "a")],
            execution_props: PlanExecutionProps::default(),
        };
        let mut scalars = ScalarArena::new();
        let aggregate_output_columns = vec![
            int_col(input_id, "a"),
            int_col(grouping_output_id, "__grouping_fn_0"),
        ];
        let mut aggregate = OptimizedOperatorNode {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: AggMode::Single,
                group_by: intern_exprs(
                    &mut scalars,
                    &[
                        column_ref(input_id, "a"),
                        column_ref(grouping_output_id, "__grouping_fn_0"),
                    ],
                    crate::optimizer::test_optimizer_control(),
                )
                .unwrap(),
                aggregates: vec![],
                output_layout: AggregateOutputLayout::new(aggregate_output_columns.clone(), vec![]),
                output_columns: aggregate_output_columns,
                state_inputs: vec![],
            }),
            children: vec![distribution],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns: vec![
                int_col(input_id, "a"),
                int_col(grouping_output_id, "__grouping_fn_0"),
            ],
            execution_props: PlanExecutionProps::default(),
        };
        attach_scalar_arena(&mut aggregate, Arc::new(scalars));

        verify_optimized_tree_id_binding(&aggregate, crate::optimizer::test_optimizer_control())
            .expect("distribution must preserve Repeat grouping output id for aggregate grouping");
    }

    #[test]
    fn p3_cte_consume_rejects_mapping_arity_mismatch() {
        let consumer_a = ColumnId::new_for_test(1);
        let consumer_b = ColumnId::new_for_test(2);
        let producer_a = ColumnId::new_for_test(11);
        let output_columns = vec![int_col(consumer_a, "a"), int_col(consumer_b, "b")];
        let mut plan = OptimizedOperatorNode {
            op: Operator::PhysicalCTEConsume(CTEConsumeOp {
                cte_id: 9,
                alias: "cte9".to_string(),
                output_columns: output_columns.clone(),
                producer_column_ids: vec![producer_a],
            }),
            children: vec![],
            stats: Statistics::default(),
            explain_stats: crate::optimizer::optimized_tree::OptimizerExplainStats::default(),
            output_columns,
            execution_props: PlanExecutionProps::default(),
        };
        attach_scalar_arena(&mut plan, Arc::new(ScalarArena::new()));

        let err =
            verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
                .expect_err("CTEConsume arity mismatch must fail");
        assert!(
            err.to_string()
                .contains("CTEConsume output/producers arity mismatch for cte_id=9"),
            "unexpected err={err}"
        );
    }
    #[test]
    fn a_join_condition_input_is_not_a_parent_binding() {
        let left = ColumnId::new_for_test(1);
        let right = ColumnId::new_for_test(2);
        let result = ColumnId::new_for_test(3);
        for columns in [vec![], vec![int_col(left, "a")]] {
            let mut join = values_node(columns);
            join.op = Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                member: None,
                join_type: crate::common::JoinKind::Cross,
                condition: None,
            });
            join.children = vec![
                values_node(vec![int_col(left, "a")]),
                values_node(vec![int_col(right, "b")]),
            ];
            let plan = project_over(join, column_ref(right, "b"), result);
            let err =
                verify_optimized_tree_id_binding(&plan, crate::optimizer::test_optimizer_control())
                    .unwrap_err();
            assert!(
                err.to_string().contains("not produced by child scope"),
                "{err}"
            );
        }
    }
}
