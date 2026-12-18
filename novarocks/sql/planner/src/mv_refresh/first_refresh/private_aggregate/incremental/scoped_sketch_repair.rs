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

use super::scoped_average_repair::direct_source_columns;
use super::scoped_distinct_repair::{
    CheckedScopeInput, RepairSourceRequest, ScopedRepairPlan, assemble_repair_scope,
    bound_aggregate, identity_column, original_grouped_input, prepare_repair_sources,
};
use super::scoped_extrema_repair::project_value;
use super::*;
use crate::{
    analysis::cte::CteId,
    planner::{logical::LogicalUnionNode, physical::required_repair_scope::RepairStateCheck},
};

pub(super) fn author_candidate(
    author: &mut Author<'_>,
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: RepairSourceRequest<'_>,
    cte: CteId,
    target: &SqlMvContentApplyTarget,
) -> Result<ScopedRepairPlan, SqlCompileError> {
    let relation = relation(layout)?;
    if !sketch::supports_append_layout(layout) {
        return Err(invalid(
            "scoped sketch requires one BIGINT HLL with an INTEGER or BIGINT key",
        ));
    }
    let declaration = &relation.calls[0];
    let [state_slot] = declaration.columns.as_slice() else {
        return Err(invalid("scoped sketch lost its original state slot"));
    };
    if layout.state_columns.get(*state_slot).is_none_or(|column| {
        column.value_type != FunctionValueType::new(DataType::BinaryView, false)
    }) {
        return Err(invalid(
            "scoped sketch requires its exact required BinaryView carrier",
        ));
    }
    let (output, grouped, raw) = original_grouped_input(input)?;
    let output_name = format!("{OPERAND}0");
    let result = output
        .items
        .iter()
        .find(|item| item.output_name == output_name)
        .and_then(|item| identity_column(&item.expr))
        .ok_or_else(|| invalid("scoped sketch lost its original result"))?;
    let original = grouped
        .aggregates
        .iter()
        .find(|call| call.output_column_id == result)
        .ok_or_else(|| invalid("scoped sketch lost its exact bound call"))?;
    let (arguments, order, binding) = original
        .source
        .logical_parts()
        .ok_or_else(|| invalid("scoped sketch lost its original arguments"))?;
    let (Some(argument), [group]) = (arguments.first(), grouped.group_by.as_slice()) else {
        return Err(invalid(
            "scoped sketch requires one original operand and group key",
        ));
    };
    let accuracy = sketch::verify_original_accuracy(declaration, arguments)?;
    let observed = novarocks_functions::AggregateMaintenanceContract::for_binding(
        binding.resolved(),
        original.distinct,
        author.overflow,
        accuracy.as_ref(),
    )
    .map_err(|cause| invalid(cause.to_string()))?;
    if original.distinct
        || !order.is_empty()
        || original.source.filter().is_some()
        || observed != declaration.contract
    {
        return Err(invalid(
            "scoped sketch changed the selected original aggregate",
        ));
    }
    let operand = original
        .source
        .projected_argument(0)
        .or_else(|| identity_column(argument))
        .ok_or_else(|| invalid("scoped sketch operand is not materialized"))?;
    let group_id = identity_column(group)
        .ok_or_else(|| invalid("scoped sketch key is not a direct source field"))?;
    if !direct_source_columns(raw, vec![operand, group_id], author.control)? {
        return Err(invalid(
            "scoped sketch requires one unfiltered source and direct fields",
        ));
    }
    let group_fields = vec![(
        layout.state_columns[relation.group_keys[0].column]
            .ddl
            .name
            .clone(),
        group.clone(),
    )];
    let sources = prepare_repair_sources(author, input, grouped, raw, source)?;
    let mut operands = OperandBindings::new(1);
    operands.insert(0, operand, argument, declaration)?;
    let normalized = operands.normalized(author, sources.delta, group_fields, &sources.action)?;
    let ReducedOperands {
        plan,
        keys,
        plus,
        minus,
        sketch_delta,
        ..
    } = normalized.reduce(author, &relation.calls, &operands.call_operands)?;
    let delta = sketch_delta.ok_or_else(|| invalid("scoped sketch lacks its signed receipt"))?;
    let old = author.match_old_group(plan, &keys, layout, target)?;
    let old_rows = column(&old.old[relation.row_count_column]);
    let old_value = column(&old.old[*state_slot]);
    let new_rows = author.apply_group_rows(old_rows.clone(), &plus, &minus)?;
    let (checked, checked_rows) = project_value(author, old.plan, "checked_sketch_rows", new_rows)?;
    let mut args = vec![
        old_value.clone(),
        column(&delta),
        old_rows.clone(),
        author.coalesce(column(&minus))?,
        column(&checked_rows),
        sketch::input_witness(declaration)?,
    ];
    sketch::append_accuracy(declaration, &mut args);
    let kernel = MvSketchKernel::TrinoSignedApply;
    let receipt = scalar(
        author.sketch_kernel(kernel, declaration, &args)?,
        kernel.name(),
        args,
        author.overflow,
    )?;
    let (checked, checked_state) = project_value(author, checked, "checked_sketch_state", receipt)?;
    let component = |index| {
        complete_component(
            &checked_state,
            index,
            author.installed,
            author.overflow,
            author.constants,
            author.control,
        )
    };
    let mut fields = vec![
        ("relation".into(), old.relation),
        ("hash".into(), column(&old.hash)),
    ];
    fields.extend(keys.iter().map(|key| (key.name.clone(), column(key))));
    let identity_count = fields.len();
    fields.extend([
        ("old_rows".into(), old_rows),
        ("new_rows".into(), column(&checked_rows)),
        ("old_sketch".into(), old_value),
        ("ready_sketch".into(), component(0)?),
        ("needs_repair".into(), component(1)?),
    ]);
    let touched = project(checked, fields, author.factory);
    assemble_repair_scope(
        author,
        layout,
        CheckedScopeInput {
            reads: sources.scope,
            cte,
            touched,
            identity_count,
            repair_flag: identity_count + 4,
            checked_rows: checked_rows.column_id,
            checked_states: Box::new([RepairStateCheck::Sketch(checked_state.column_id)]),
        },
        |author, checked, repaired| stitch(author, checked, repaired, layout, *state_slot),
    )
}

fn stitch(
    author: &mut Author<'_>,
    touched: LogicalPlanNode,
    repaired: LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    state_slot: usize,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let declaration = &relation.calls[0];
    let identity = [
        layout.relation_id_column,
        layout.group_hash_column,
        relation.group_keys[0].column,
    ];
    let count = identity.len();
    let touched_columns = crate::planner::plan_output_columns(&touched)?;
    let repair_columns = crate::planner::plan_output_columns(&repaired)?;
    let Some([old_rows, expected_rows, old_value, ready_value, demand]) =
        touched_columns.get(count..)
    else {
        return Err(invalid(
            "scoped sketch has a different checked delta layout",
        ));
    };
    if repair_columns.len() != layout.state_columns.len() {
        return Err(invalid(
            "scoped sketch has a different ordinary repair layout",
        ));
    }
    let mut left = touched_columns[..count]
        .iter()
        .map(|field| (field.name.clone(), column(field)))
        .collect::<Vec<_>>();
    let mut right = identity
        .iter()
        .zip(&touched_columns)
        .map(|(slot, label)| (label.name.clone(), column(&repair_columns[*slot])))
        .collect::<Vec<_>>();
    let mut output = touched_columns[..count]
        .iter()
        .map(|field| author.output(&field.name, field.value_type.clone()))
        .collect::<Vec<_>>();
    let ints = FunctionValueType::new(DataType::Int64, true);
    let binary = layout.state_columns[state_slot]
        .value_type
        .with_nullable(true)
        .map_err(|cause| invalid(cause.to_string()))?;
    let empty = |value_type: &FunctionValueType| TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: value_type.clone(),
    };
    let lanes = [
        ("touched", int(1), empty(&ints), &ints, MvReduction::Count),
        ("repaired", empty(&ints), int(1), &ints, MvReduction::Count),
        (
            "old_rows",
            column(old_rows),
            empty(&ints),
            &ints,
            MvReduction::Min,
        ),
        (
            "expected_rows",
            column(expected_rows),
            empty(&ints),
            &ints,
            MvReduction::Min,
        ),
        (
            "repair_demand",
            case(
                column(demand),
                int(1),
                int(0),
                FunctionValueType::new(DataType::Int64, false),
            ),
            empty(&ints),
            &ints,
            MvReduction::Min,
        ),
        (
            "repair_rows",
            empty(&ints),
            column(&repair_columns[relation.row_count_column]),
            &ints,
            MvReduction::Min,
        ),
        // The row receipt independently proves each singleton. Binary lanes
        // preserve the exact HLL bytes from each actual producer.
        (
            "old_sketch",
            column(old_value),
            empty(&binary),
            &binary,
            MvReduction::AnyValue,
        ),
        (
            "ready_sketch",
            column(ready_value),
            empty(&binary),
            &binary,
            MvReduction::AnyValue,
        ),
        (
            "repair_sketch",
            empty(&binary),
            column(&repair_columns[state_slot]),
            &binary,
            MvReduction::AnyValue,
        ),
    ];
    let mut reductions = Vec::new();
    for (name, before, after, ty, operation) in lanes {
        left.push((name.into(), before));
        right.push((name.into(), after));
        let lane = author.output(name, ty.clone());
        reductions.push(bound_aggregate(author, operation, &[column(&lane)])?);
        output.push(lane);
    }
    let left = project(touched, left, author.factory);
    let right = project(repaired, right, author.factory);
    let union = LogicalPlanNode::new(
        LogicalPlanKind::Union(LogicalUnionNode {
            all: true,
            output_columns: output.clone(),
        }),
        vec![left, right],
        None,
    );
    let keys = &output[..count];
    let reduced = reductions
        .iter()
        .map(|(_, output)| output.clone())
        .collect::<Vec<_>>();
    let grouped = author.group(union, keys, reductions);
    let [
        touched,
        repaired,
        old_rows,
        new_rows,
        demand,
        repair_rows,
        before,
        ready,
        after,
    ] = reduced.as_slice()
    else {
        return Err(invalid("scoped sketch has a different row receipt layout"));
    };
    if [before, ready, after]
        .iter()
        .any(|lane| lane.value_type != binary)
    {
        return Err(invalid(
            "scoped sketch changed its nullable stitch channels",
        ));
    }
    let args = vec![
        boolean(false),
        column(touched),
        column(repaired),
        column(new_rows),
        column(demand),
        column(repair_rows),
    ];
    let kernel = MvNumericKernel::RepairRowsReceipt;
    let receipt = scalar(
        author.typed_kernel(kernel, &args)?,
        kernel.name(),
        args,
        author.overflow,
    )?;
    let (grouped, receipt) = project_value(author, grouped, "checked_sketch_choice", receipt)?;
    let chosen = case(
        author.operator(OperatorFunction::Identical, vec![column(&receipt), int(1)])?,
        column(after),
        column(ready),
        binary,
    );
    let mut args = vec![chosen, sketch::input_witness(declaration)?];
    sketch::append_accuracy(declaration, &mut args);
    let selected = MvSketchKernel::TrinoRequireBinary;
    let chosen = scalar(
        author.sketch_kernel(selected, declaration, &args)?,
        selected.name(),
        args,
        author.overflow,
    )?;
    let new_rows = author.coalesce(column(new_rows))?;
    let mut old = vec![None; layout.state_columns.len()];
    let mut new = vec![None; layout.state_columns.len()];
    for (slot, key) in identity.into_iter().zip(keys) {
        old[slot] = Some(key.clone());
        new[slot] = Some(column(key));
    }
    old[relation.row_count_column] = Some(old_rows.clone());
    old[state_slot] = Some(before.clone());
    new[relation.row_count_column] = Some(new_rows.clone());
    new[state_slot] = Some(chosen);
    let old = old
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid("scoped sketch lost a physical T value"))?;
    author.events(grouped, layout, &old, new, column(old_rows), new_rows)
}
