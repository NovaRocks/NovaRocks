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

use super::scoped_distinct_repair::{
    CheckedScopeInput, RepairSourceRequest, ScopedRepairPlan, assemble_repair_scope,
    bound_aggregate, identity_column, original_grouped_input, prepare_repair_sources,
};
use super::*;
use crate::{
    analysis::cte::CteId,
    planner::{logical::LogicalUnionNode, physical::required_repair_scope::RepairStateCheck},
};
use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};

pub(in super::super) fn admits_layout(layout: &SqlMvAggregateStateTableLayout) -> bool {
    let [relation] = layout.relations.as_slice() else {
        return false;
    };
    let [call] = relation.calls.as_slice() else {
        return false;
    };
    let [slot] = call.columns.as_slice() else {
        return false;
    };
    reproducibility::is_proof_bound_bigint_average(call)
        && layout.state_columns.get(*slot).is_some_and(|column| {
            column.value_type == FunctionValueType::new(DataType::Float64, true)
                && &column.value_type == call.contract.result()
        })
        && relation.group_keys.iter().all(|key| {
            layout.state_columns.get(key.column).is_some_and(|column| {
                matches!(
                    column.value_type.data_type(),
                    DataType::Int32
                        | DataType::Int64
                        | DataType::Utf8
                        | DataType::Utf8View
                        | DataType::Boolean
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
            "scoped AVG requires the exact original nullable BIGINT AVG result",
        ));
    }
    let declaration = &relation.calls[0];
    let state_slot = declaration.columns[0];
    let (output, grouped, raw) = original_grouped_input(input)?;
    let output_name = format!("{OPERAND}0");
    let result = output
        .items
        .iter()
        .find(|item| item.output_name == output_name)
        .and_then(|item| identity_column(&item.expr))
        .ok_or_else(|| invalid("scoped AVG lost its original result"))?;
    let original = grouped
        .aggregates
        .iter()
        .find(|call| call.output_column_id == result)
        .ok_or_else(|| invalid("scoped AVG lost its exact bound call"))?;
    let (arguments, order, binding) = original
        .source
        .logical_parts()
        .ok_or_else(|| invalid("scoped AVG lost its original arguments"))?;
    let [argument] = arguments else {
        return Err(invalid("scoped AVG requires one original operand"));
    };
    let observed = novarocks_functions::AggregateMaintenanceContract::for_binding(
        binding.resolved(),
        original.distinct,
        author.overflow,
        None,
    )
    .map_err(|cause| invalid(cause.to_string()))?;
    if original.distinct
        || !order.is_empty()
        || original.source.filter().is_some()
        || observed != declaration.contract
        || grouped.group_by.len() != relation.group_keys.len()
    {
        return Err(invalid(
            "scoped AVG changed the selected original aggregate",
        ));
    }
    let operand = original
        .source
        .projected_argument(0)
        .or_else(|| identity_column(argument))
        .ok_or_else(|| invalid("scoped AVG operand is not materialized"))?;
    let mut source_columns = vec![operand];
    for group in &grouped.group_by {
        let id = identity_column(group)
            .ok_or_else(|| invalid("scoped AVG group key is not a direct source field"))?;
        source_columns.push(id);
    }
    if !direct_source_columns(raw, source_columns, author.control)? {
        return Err(invalid(
            "scoped AVG requires one unfiltered source and direct fields",
        ));
    }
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
    let mut operands = OperandBindings::new(1);
    operands.insert(0, operand, argument, declaration)?;
    let normalized = operands.normalized(author, sources.delta, group_fields, &sources.action)?;
    let (added, removed) = normalized.row_weights(author)?;
    let plus = author.sum("sum", added)?;
    let minus = author.sum("sum", removed)?;
    let needs_repair = bound_aggregate(
        author,
        MvReduction::BoolOr,
        &[is_null(column(normalized.value(0)), true)],
    )?;
    let (plus_column, minus_column, repair_column) =
        (plus.1.clone(), minus.1.clone(), needs_repair.1.clone());
    let keys = normalized.keys;
    let delta = author.group(normalized.plan, &keys, vec![plus, minus, needs_repair]);
    let old = author.match_old_group(delta, &keys, layout, target)?;
    let old_rows = column(&old.old[relation.row_count_column]);
    let new_rows = author.apply_group_rows(old_rows.clone(), &plus_column, &minus_column)?;
    let previous_args = vec![
        boolean(relation.group_keys.is_empty()),
        old_rows.clone(),
        column(&old.old[state_slot]),
    ];
    let previous = scalar(
        author.typed_kernel(MvNumericKernel::AvgBigintPrevious, &previous_args)?,
        "__mv_avg_bigint_previous",
        previous_args,
        author.overflow,
    )?;
    let needs_repair = author.operator(
        OperatorFunction::Identical,
        vec![column(&repair_column), boolean(true)],
    )?;
    let mut fields = vec![
        ("relation".into(), old.relation),
        ("hash".into(), column(&old.hash)),
    ];
    fields.extend(keys.iter().map(|key| (key.name.clone(), column(key))));
    let identity_count = fields.len();
    fields.extend([
        ("old_rows".into(), old_rows),
        ("new_rows".into(), new_rows),
        ("previous_average".into(), previous),
        ("needs_repair".into(), needs_repair),
    ]);
    let touched = project(old.plan, fields, author.factory);
    let columns = crate::planner::plan_output_columns(&touched)?;
    assemble_repair_scope(
        author,
        layout,
        CheckedScopeInput {
            reads: sources.scope,
            cte,
            touched,
            identity_count,
            repair_flag: identity_count + 3,
            checked_rows: columns[identity_count + 1].column_id,
            checked_states: Box::new([RepairStateCheck::BigintAverage(
                columns[identity_count + 2].column_id,
            )]),
        },
        |author, checked, repaired| stitch(author, checked, repaired, layout, state_slot),
    )
}

pub(super) fn direct_source_columns(
    mut plan: &LogicalPlanNode,
    mut ids: Vec<ColumnId>,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = loop {
        work.step()?;
        match &plan.kind {
            LogicalPlanKind::Scan(scan) => {
                break ids
                    .iter()
                    .all(|id| scan.columns.iter().any(|column| column.column_id == *id));
            }
            LogicalPlanKind::Project(project) => {
                let sources = ids
                    .iter()
                    .map(|id| {
                        project
                            .items
                            .iter()
                            .find(|item| item.output_column_id == *id)
                            .and_then(|item| identity_column(&item.expr))
                    })
                    .collect::<Option<Vec<_>>>();
                let (Some(sources), [child]) = (sources, plan.children.as_slice()) else {
                    break false;
                };
                ids = sources;
                plan = child;
            }
            _ => break false,
        }
    };
    work.finish()?;
    Ok(result)
}

fn stitch(
    author: &mut Author<'_>,
    touched: LogicalPlanNode,
    repaired: LogicalPlanNode,
    layout: &SqlMvAggregateStateTableLayout,
    state_slot: usize,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let relation = relation(layout)?;
    let identity = [layout.relation_id_column, layout.group_hash_column]
        .into_iter()
        .chain(relation.group_keys.iter().map(|key| key.column))
        .collect::<Vec<_>>();
    let count = identity.len();
    let touched_columns = crate::planner::plan_output_columns(&touched)?;
    let repair_columns = crate::planner::plan_output_columns(&repaired)?;
    let Some([old_rows, expected_rows, old_value, demand]) = touched_columns.get(count..) else {
        return Err(invalid("scoped AVG has a different checked delta layout"));
    };
    if repair_columns.len() != layout.state_columns.len() {
        return Err(invalid("scoped AVG has a different ordinary repair layout"));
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
    let average = &layout.state_columns[state_slot].value_type;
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
        // The row receipt rejects duplicates independently. A singleton value
        // projection must retain ordinary DOUBLE bits and SQL NULL.
        (
            "old_value",
            column(old_value),
            empty(average),
            average,
            MvReduction::AnyValue,
        ),
        (
            "repair_value",
            empty(average),
            column(&repair_columns[state_slot]),
            average,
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
        after,
    ] = reduced.as_slice()
    else {
        return Err(invalid("scoped AVG has a different row receipt layout"));
    };
    if before.value_type != *average || after.value_type != *average {
        return Err(invalid(
            "scoped AVG changed the ordinary nullable DOUBLE lane",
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
    let decision = author.output("checked_avg_repair_choice", receipt.value_type.clone());
    let mut items = crate::planner::plan_output_columns(&grouped)?
        .into_iter()
        .map(|field| ProjectItem {
            output_column_id: field.column_id,
            output_name: field.name.clone(),
            expr: column(&field),
        })
        .collect::<Vec<_>>();
    items.push(ProjectItem {
        output_column_id: decision.column_id,
        output_name: decision.name.clone(),
        expr: receipt,
    });
    let ready = LogicalPlanNode::new(
        LogicalPlanKind::Project(PlanProjectNode {
            items,
            output_qualifier: None,
        }),
        vec![grouped],
        None,
    );
    let select_repair =
        author.operator(OperatorFunction::Identical, vec![column(&decision), int(1)])?;
    let candidate = filter(ready, is_null(column(&decision), true));
    let new_rows = author.coalesce(column(new_rows))?;
    let empty_group = author.operator(OperatorFunction::Equal, vec![new_rows.clone(), int(0)])?;
    let chosen = case(
        select_repair,
        column(after),
        column(before),
        average.clone(),
    );
    let mut old = vec![None; layout.state_columns.len()];
    let mut new = vec![None; layout.state_columns.len()];
    for (slot, key) in identity.into_iter().zip(keys) {
        old[slot] = Some(key.clone());
        new[slot] = Some(column(key));
    }
    old[relation.row_count_column] = Some(old_rows.clone());
    old[state_slot] = Some(before.clone());
    new[relation.row_count_column] = Some(new_rows.clone());
    new[state_slot] = Some(case(empty_group, empty(average), chosen, average.clone()));
    let old = old
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| invalid("scoped AVG lost a physical T value"))?;
    author.events(candidate, layout, &old, new, column(old_rows), new_rows)
}
