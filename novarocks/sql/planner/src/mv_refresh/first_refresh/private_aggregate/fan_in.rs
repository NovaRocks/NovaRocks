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

//! Signed input to one aggregate over the original ordered UNION ALL.

use super::*;
use crate::{
    analysis::ProjectItem,
    planner::payload::PlanValuesNode,
    planning::mv::{
        AggregateInput, IncrementalMvShape, classify_incremental_mv_query, flatten_union_all,
    },
};
use join_delta_source::{SqlMvPrivateAggregateSourceWindow, mark_original_occurrence};
use novarocks_scalar_types::CompilePhase;

pub fn private_aggregate_fan_in_incremental_available(
    functions: &dyn SqlFunctionCatalog,
    query: &ast::Query,
    layout: &SqlMvAggregateStateTableLayout,
) -> bool {
    if !private_aggregate_plan_availability(functions, query, layout).can_build_complete() {
        return false;
    }
    let Ok(IncrementalMvShape::Aggregate(shape)) = classify_incremental_mv_query(functions, query)
    else {
        return false;
    };
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if select.selection.is_some() || shape.fan_in_bases.is_empty() {
        return false;
    }
    let Some(from) = &select.from else {
        return false;
    };
    let input = match from {
        ast::Relation::Aliased(alias) => alias.relation.as_ref(),
        other => other,
    };
    let ast::Relation::TableSubquery(input) = input else {
        return false;
    };
    let mut leaves = Vec::new();
    if flatten_union_all(input.query.body.as_ref(), &mut leaves).is_err() {
        return false;
    }
    let Ok(state) = relation(layout) else {
        return false;
    };
    leaves.len() == shape.fan_in_bases.len()
        && leaves.iter().all(|leaf| is_direct_branch(leaf))
        && shape.group_keys.iter().all(|key| direct_column(&key.expr))
        && shape.aggregates.iter().all(|call| match &call.input {
            AggregateInput::Star => true,
            AggregateInput::Expr(operand) => direct_column(operand),
        })
        && state.calls.iter().all(incremental::admits_call)
        && has_exact_incremental_operands(&shape.aggregates, &state.calls)
}

fn is_direct_branch(leaf: &ast::SetExpr) -> bool {
    let ast::SetExpr::Select(select) = leaf else {
        return false;
    };
    !select.distinct
        && select.selection.is_none()
        && select.group_by.is_none()
        && select.having.is_none()
        && select.windows.is_empty()
        && select.projection.iter().all(|item| match item {
            ast::SelectItem::SingleColumn(item) => direct_column(&item.expression),
            ast::SelectItem::AllColumns(item) => item.target.is_none() && item.aliases.is_empty(),
        })
}

fn direct_column(expression: &ast::Expr) -> bool {
    ast::identifier_chain_observed(expression, |_| Ok::<_, std::convert::Infallible>(()))
        .expect("the borrowed AST traversal cannot fail")
        .is_some()
}

pub(super) fn rewrite(
    mut original: LogicalPlanNode,
    windows: &[SqlMvPrivateAggregateSourceWindow],
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<(LogicalPlanNode, OutputColumn), SqlCompileError> {
    if windows.len() < 2 || windows.iter().all(|window| !window.has_delta) {
        return Err(invalid(
            "private fan-in state requires its ordered occurrences and some source change",
        ));
    }
    let mut seen = HashSet::with_capacity(windows.len());
    for window in windows {
        control.checkpoint(CompilePhase::Validate, 0)?;
        window.validate()?;
        if !seen.insert(window.occurrence) {
            return Err(invalid("private fan-in state repeats a source occurrence"));
        }
    }
    let mut remaining = windows.iter();
    let action = rewrite_input(&mut original, &mut remaining, factory, control)?;
    let outputs = crate::planner::plan_output_columns(&original)?;
    if remaining.next().is_some()
        || ImvActionColumn::declared(&outputs)
            .map_err(|_| invalid("private fan-in has an invalid signed output"))?
            .map(|out| out.column_id)
            != Some(action.column_id)
    {
        return Err(invalid(
            "private fan-in differs from its signed input and occurrence declarations",
        ));
    }
    Ok((original, action))
}

#[recursive::recursive]
fn rewrite_input(
    plan: &mut LogicalPlanNode,
    windows: &mut std::slice::Iter<'_, SqlMvPrivateAggregateSourceWindow>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<OutputColumn, SqlCompileError> {
    control.checkpoint(CompilePhase::Validate, 0)?;
    match &mut plan.kind {
        LogicalPlanKind::Project(project) => {
            let [input] = plan.children.as_mut_slice() else {
                return Err(invalid("private fan-in projection has a different arity"));
            };
            let input_action = rewrite_input(input, windows, factory, control)?;
            let action = new_action(factory);
            project.items.push(ProjectItem {
                expr: column(&input_action),
                output_name: action.name.clone(),
                output_column_id: action.column_id,
            });
            Ok(action)
        }
        LogicalPlanKind::Union(union) if union.all => {
            let [left, right] = plan.children.as_mut_slice() else {
                return Err(invalid("private fan-in UNION ALL has a different arity"));
            };
            rewrite_input(left, windows, factory, control)?;
            rewrite_input(right, windows, factory, control)?;
            // The original positional maps and any original coercion steps
            // stay in place. Every child adds its action as the last port.
            let action = new_action(factory);
            union.output_columns.push(action.clone());
            Ok(action)
        }
        LogicalPlanKind::Scan(_) => {
            let window = windows
                .next()
                .ok_or_else(|| invalid("private fan-in lost an ordered source window"))?;
            mark_original_occurrence(plan, window, control)?;
            if window.has_delta {
                return bind_window(
                    plan,
                    &StateWindow {
                        table: window.table.clone(),
                        from: window.from_snapshot,
                        to: window.to_snapshot,
                    },
                    factory,
                    false,
                );
            }
            let mut columns = crate::planner::plan_output_columns(plan)?;
            let action = new_action(factory);
            columns.push(action.clone());
            // A connector-proved zero difference contributes no rows and
            // needs no Delta or context scan. Keep the original set mapping.
            plan.kind = LogicalPlanKind::Values(PlanValuesNode {
                rows: Vec::new(),
                columns,
            });
            Ok(action)
        }
        _ => Err(invalid(
            "private fan-in state requires its original direct UNION ALL input",
        )),
    }
}

fn new_action(factory: &mut ColumnRefFactory) -> OutputColumn {
    ImvActionColumn::output_column(factory.create(
        None,
        ImvActionColumn::NAME.to_owned(),
        FunctionValueType::new(DataType::Int8, false),
    ))
}
