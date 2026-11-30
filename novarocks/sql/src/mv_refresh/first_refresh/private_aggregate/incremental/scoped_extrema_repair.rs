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

//! Signed integral extrema with a scoped fallback for exhausted witnesses.

use super::*;
use crate::{
    analysis::cte::CteId,
    planner::{logical::LogicalUnionNode, physical::required_repair_scope::RepairStateCheck},
};
use scoped_distinct_repair::{
    CheckedScopeInput, RepairSourceRequest, ScopedRepairPlan, assemble_repair_scope,
    bound_aggregate, identity_column, original_grouped_input, prepare_repair_sources,
};

pub(in super::super) fn admits_layout(layout: &SqlMvAggregateStateTableLayout) -> bool {
    let [relation] = layout.relations.as_slice() else {
        return false;
    };
    !relation.calls.is_empty()
        && relation
            .calls
            .iter()
            .all(|call| AppendExtremum::for_call(call).is_some())
        && relation.group_keys.iter().all(|key| {
            layout.state_columns.get(key.column).is_some_and(|column| {
                matches!(
                    column.value_type.data_type(),
                    DataType::Int32 | DataType::Int64 | DataType::Utf8 | DataType::Boolean
                )
            })
        })
}

pub(super) fn author_candidate(
    author: &mut Author<'_>,
    input: &LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    source: RepairSourceRequest<'_>,
    cte: CteId,
    target: &SqlMvContentApplyTarget,
) -> Result<ScopedRepairPlan, SqlCompileError> {
    let relation = relation(layout)?;
    if !admits_layout(layout) {
        return Err(invalid(
            "scoped extrema requires original integral MIN or MAX calls",
        ));
    }
    let (output, grouped, raw) = original_grouped_input(input)?;
    if grouped.group_by.len() != relation.group_keys.len() {
        return Err(invalid("scoped extrema changed the complete group tuple"));
    }
    let mut operands = OperandBindings::new(relation.calls.len());
    let calls = relation
        .calls
        .iter()
        .enumerate()
        .map(|(ordinal, declaration)| {
            let (family, slots, operand, argument) =
                bind_extremum(ordinal, declaration, output, grouped, author.overflow)?;
            operands.insert(ordinal, operand, argument, declaration)?;
            Ok(ExtremumCall { family, slots })
        })
        .collect::<Result<Vec<_>, SqlCompileError>>()?;
    let group_fields = grouped
        .group_by
        .iter()
        .zip(&relation.group_keys)
        .map(|(expression, key)| {
            (
                layout.state_columns[key.column].ddl.name.clone(),
                expression.clone(),
            )
        })
        .collect();
    let sources = prepare_repair_sources(author, input, grouped, raw, source)?;
    let normalized = operands.normalized(author, sources.delta, group_fields, &sources.action)?;
    let ReducedOperands {
        plan: delta,
        keys,
        plus,
        minus,
        extrema_deltas,
        ..
    } = normalized.reduce(author, &relation.calls, &operands.call_operands)?;
    let old = author.match_old_group(delta, &keys, layout, target)?;
    let old_rows = column(&old.old[relation.row_count_column]);
    let new_rows = author.apply_group_rows(old_rows.clone(), &plus, &minus)?;
    let (checked, checked_rows) =
        project_value(author, old.plan, "checked_extremum_rows", new_rows)?;
    let mut checks = Vec::with_capacity(calls.len());
    let mut witnesses = Vec::with_capacity(calls.len());
    for (ordinal, (call, operand)) in calls.iter().zip(operands.call_operands).enumerate() {
        let operand = operand.ok_or_else(|| invalid("scoped extrema lost a signed operand"))?;
        let delta = extrema_deltas
            .get(&(operand, call.family))
            .ok_or_else(|| invalid("scoped extrema lost a signed witness reduction"))?;
        let kernel = match call.family {
            AppendExtremum::Min => MvExtremumKernel::MinApply,
            AppendExtremum::Max => MvExtremumKernel::MaxApply,
        };
        let args = call
            .slots
            .iter()
            .map(|slot| column(&old.old[*slot]))
            .chain([old_rows.clone(), column(delta), column(&checked_rows)])
            .collect::<Vec<_>>();
        let witness = scalar(
            author.typed_extremum(kernel, &args)?,
            kernel.name(),
            args,
            author.overflow,
        )?;
        let out = author.output(
            &format!("checked_extremum_witness_{ordinal}"),
            witness.value_type.clone(),
        );
        checks.push(match call.family {
            AppendExtremum::Min => RepairStateCheck::Min(out.column_id),
            AppendExtremum::Max => RepairStateCheck::Max(out.column_id),
        });
        witnesses.push((out, witness));
    }
    let mut fields = vec![
        ("relation".into(), old.relation),
        ("hash".into(), column(&old.hash)),
    ];
    fields.extend(keys.iter().map(|key| (key.name.clone(), column(key))));
    let identity_count = fields.len();
    fields.push(("old_rows".into(), old_rows));
    fields.push(("new_rows".into(), column(&checked_rows)));

    let mut flags = Vec::with_capacity(calls.len());
    let mut lanes = Vec::new();
    for (call, (witness, _)) in calls.iter().zip(&witnesses) {
        let component = |index| {
            complete_component(
                witness,
                index,
                author.installed,
                author.overflow,
                author.constants,
                author.control,
            )
        };
        flags.push(component(0)?);
        for (index, slot) in call.slots.iter().copied().enumerate() {
            let name = &layout.state_columns[slot].ddl.name;
            lanes.push((format!("old_{name}"), column(&old.old[slot])));
            lanes.push((format!("ready_{name}"), component(index + 1)?));
        }
    }
    let needs_repair = flags
        .into_iter()
        .reduce(or)
        .ok_or_else(|| invalid("scoped extrema has no checked repair flags"))?;
    fields.push(("needs_repair".into(), needs_repair));
    fields.extend(lanes);
    let checked = project_adding(checked, witnesses)?;
    let touched = project(checked, fields, author.factory);
    assemble_repair_scope(
        author,
        layout,
        CheckedScopeInput {
            reads: sources.scope,
            cte,
            touched,
            identity_count,
            repair_flag: identity_count + 2,
            checked_rows: checked_rows.column_id,
            checked_states: checks.into_boxed_slice(),
        },
        |author, checked, repaired| stitch(author, checked, repaired, layout, &calls),
    )
}

struct ExtremumCall {
    family: AppendExtremum,
    slots: [usize; 3],
}

fn bind_extremum<'a>(
    ordinal: usize,
    declaration: &SqlMvAggregateStateCall,
    output: &PlanProjectNode,
    grouped: &'a LogicalAggregateNode,
    overflow: DecimalOverflowPolicy,
) -> Result<(AppendExtremum, [usize; 3], ColumnId, &'a TypedExpr), SqlCompileError> {
    let slots = declaration
        .columns
        .as_slice()
        .try_into()
        .map_err(|_| invalid("scoped extrema lacks its original witness lanes"))?;
    let family = AppendExtremum::for_call(declaration)
        .ok_or_else(|| invalid("scoped extrema lacks its selected original family"))?;
    let name = format!("{OPERAND}{ordinal}");
    let result = output
        .items
        .iter()
        .find(|item| item.output_name == name)
        .and_then(|item| identity_column(&item.expr))
        .ok_or_else(|| invalid("scoped extrema lost its original result"))?;
    let original = grouped
        .aggregates
        .iter()
        .find(|call| call.output_column_id == result)
        .ok_or_else(|| invalid("scoped extrema lost its exact bound call"))?;
    let (arguments, order, binding) = original
        .source
        .logical_parts()
        .ok_or_else(|| invalid("scoped extrema lost its original arguments"))?;
    let [argument] = arguments else {
        return Err(invalid(
            "scoped extrema requires one original operand per call",
        ));
    };
    let observed = novarocks_functions::AggregateMaintenanceContract::for_binding(
        binding.resolved(),
        original.distinct,
        overflow,
        None,
    )
    .map_err(|cause| invalid(cause.to_string()))?;
    if original.distinct
        || !order.is_empty()
        || original.source.filter().is_some()
        || observed != declaration.contract
    {
        return Err(invalid("scoped extrema changed the selected original call"));
    }
    let operand = original
        .source
        .projected_argument(0)
        .or_else(|| identity_column(argument))
        .ok_or_else(|| invalid("scoped extrema operand is not materialized"))?;
    Ok((family, slots, operand, argument))
}

pub(super) fn project_value(
    author: &mut Author<'_>,
    input: LogicalPlanNode,
    label: &str,
    expression: TypedExpr,
) -> Result<(LogicalPlanNode, OutputColumn), SqlCompileError> {
    let output = author.output(label, expression.value_type.clone());
    Ok((
        project_adding(input, [(output.clone(), expression)])?,
        output,
    ))
}

fn project_adding(
    input: LogicalPlanNode,
    additions: impl IntoIterator<Item = (OutputColumn, TypedExpr)>,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut items = crate::planner::plan_output_columns(&input)?
        .into_iter()
        .map(|column_decl| ProjectItem {
            output_column_id: column_decl.column_id,
            output_name: column_decl.name.clone(),
            expr: column(&column_decl),
        })
        .collect::<Vec<_>>();
    items.extend(additions.into_iter().map(|(output, expr)| ProjectItem {
        output_column_id: output.column_id,
        output_name: output.name,
        expr,
    }));
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![input],
        None,
    ))
}

fn null(ty: &FunctionValueType) -> Result<TypedExpr, SqlCompileError> {
    Ok(TypedExpr {
        kind: ExprKind::Literal(LiteralValue::Null),
        value_type: ty
            .with_nullable(true)
            .map_err(|cause| invalid(cause.to_string()))?,
    })
}

fn stitch(
    author: &mut Author<'_>,
    checked: LogicalPlanNode,
    repaired: LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    calls: &[ExtremumCall],
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let identity = [layout.relation_id_column, layout.group_hash_column]
        .into_iter()
        .chain(relation.group_keys.iter().map(|key| key.column))
        .collect::<Vec<_>>();
    let state_slots = calls
        .iter()
        .flat_map(|call| call.slots.into_iter().enumerate())
        .collect::<Vec<_>>();
    let checked_columns = crate::planner::plan_output_columns(&checked)?;
    let repaired_columns = crate::planner::plan_output_columns(&repaired)?;
    let count = identity.len();
    let Some((keys, checked_fields)) = checked_columns.split_at_checked(count) else {
        return Err(invalid(
            "scoped extrema does not carry its full group identity",
        ));
    };
    let [old_rows, new_rows, needs_repair, witnesses @ ..] = checked_fields else {
        return Err(invalid(
            "scoped extrema checked tuple has a different declaration",
        ));
    };
    let pairs = witnesses.chunks_exact(2);
    if pairs.len() != state_slots.len() || !pairs.remainder().is_empty() {
        return Err(invalid(
            "scoped extrema does not carry all checked witness lanes",
        ));
    }
    let mut left = keys
        .iter()
        .map(|key| (key.name.clone(), column(key)))
        .collect::<Vec<_>>();
    let mut right = identity
        .iter()
        .zip(keys)
        .map(|(slot, key)| (key.name.clone(), column(&repaired_columns[*slot])))
        .collect::<Vec<_>>();
    let mut union_output = keys
        .iter()
        .map(|key| author.output(&key.name, key.value_type.clone()))
        .collect::<Vec<_>>();

    let missing_count = null(&int(0).value_type)?;
    let mut payload = vec![
        ("touched".into(), int(1), missing_count.clone()),
        ("repaired".into(), missing_count.clone(), int(1)),
        ("old_rows".into(), column(old_rows), missing_count.clone()),
        (
            "expected_rows".into(),
            column(new_rows),
            missing_count.clone(),
        ),
        (
            "needs_repair".into(),
            case(column(needs_repair), int(1), int(0), int(0).value_type),
            missing_count.clone(),
        ),
        (
            "repair_rows".into(),
            missing_count,
            column(&repaired_columns[relation.row_count_column]),
        ),
    ];
    for ((_, slot), pair) in state_slots.iter().zip(pairs) {
        let [prior, ready] = pair else {
            unreachable!("checked pairs have two columns")
        };
        let repaired = &repaired_columns[*slot];
        payload.extend([
            (prior.name.clone(), column(prior), null(&prior.value_type)?),
            (ready.name.clone(), column(ready), null(&ready.value_type)?),
            (
                format!("repair_{}", repaired.name),
                null(&repaired.value_type)?,
                column(repaired),
            ),
        ]);
    }
    for (name, from_delta, from_repair) in payload {
        let ty = null(&from_delta.value_type)?.value_type;
        if ty != null(&from_repair.value_type)?.value_type {
            return Err(invalid("scoped extrema widened a durable witness lane"));
        }
        union_output.push(author.output(&name, ty));
        left.push((name.clone(), from_delta));
        right.push((name, from_repair));
    }
    let left = project(checked, left, author.factory);
    let right = project(repaired, right, author.factory);
    let union = LogicalPlanNode::new(
        LogicalPlanKind::Union(LogicalUnionNode {
            all: true,
            output_columns: union_output.clone(),
        }),
        vec![left, right],
        None,
    );
    let (keys, values) = union_output.split_at(count);
    let mut reductions = Vec::new();
    for (index, field) in values.iter().enumerate() {
        let operation = if index < 2 { "count" } else { "min" };
        reductions.push(bound_aggregate(author, operation, &[column(field)])?);
    }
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
        states @ ..,
    ] = reduced.as_slice()
    else {
        return Err(invalid(
            "scoped extrema has a different repair receipt layout",
        ));
    };
    let lanes = states.chunks_exact(3);
    if lanes.len() != state_slots.len() || !lanes.remainder().is_empty() {
        return Err(invalid(
            "scoped extrema has a different reconstructed witness layout",
        ));
    }
    let args = vec![
        boolean(relation.group_keys.is_empty()),
        column(touched),
        column(repaired),
        column(new_rows),
        column(demand),
        column(repair_rows),
    ];
    let receipt = scalar(
        author.typed_kernel(MvNumericKernel::RepairRowsReceipt, &args)?,
        "__mv_repair_rows_receipt",
        args,
        author.overflow,
    )?;
    let (grouped, receipt) = project_value(author, grouped, "checked_repair_choice", receipt)?;
    let candidate = filter(grouped, is_null(column(&receipt), true));
    let select_repair =
        author.operator(OperatorFunction::Identical, vec![column(&receipt), int(1)])?;
    let new_rows = author.coalesce(column(new_rows))?;
    let empty = author.operator(OperatorFunction::Equal, vec![new_rows.clone(), int(0)])?;
    let mut old = vec![None; layout.state_columns.len()];
    let mut new = vec![None; layout.state_columns.len()];
    for (slot, key) in identity.into_iter().zip(keys) {
        old[slot] = Some(key.clone());
        new[slot] = Some(column(key));
    }
    old[relation.row_count_column] = Some(old_rows.clone());
    new[relation.row_count_column] = Some(new_rows.clone());
    for ((component, slot), columns) in state_slots.into_iter().zip(lanes) {
        let [prior, ready, computed] = columns else {
            unreachable!("checked witness lanes have three columns")
        };
        old[slot] = Some(prior.clone());
        let declaration = &layout.state_columns[slot].value_type;
        // The group choice applies to every call, including one whose signed
        // witness was already provably Ready.
        let chosen = case(
            select_repair.clone(),
            column(computed),
            column(ready),
            ready.value_type.clone(),
        );
        let replacement = if component == 0 {
            case(
                empty.clone(),
                null(declaration)?,
                chosen,
                declaration.clone(),
            )
        } else {
            case(
                empty.clone(),
                int(0),
                author.coalesce(chosen)?,
                declaration.clone(),
            )
        };
        new[slot] = Some(replacement);
    }
    let old = old
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid("scoped extrema lost a physical T value"))?;
    author.events(candidate, layout, &old, new, column(old_rows), new_rows)
}
