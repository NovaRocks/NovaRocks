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

use crate::analysis::cte::CTERegistry;
use crate::analysis::*;
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::compiler::SqlCompileError;
use crate::optimizer::options::SessionOptimizerSettings;
use crate::planner::logical::*;
use crate::planner::payload::*;
use novarocks_scalar_types::PureCompileControl;
use std::collections::HashSet;

use super::output::{
    adapt_plan_output, adapt_plan_output_with_qualifier, column_ref, pass_through,
    plan_output_columns,
};
use super::read_columns::read_columns;
use super::relation::{plan_set_operation_scoped, plan_values};
use super::select::{OutputPositions, plan_select_scoped};
use super::window::build_window_and_project;

/// The facts of one statement that every query layer reads while its logical
/// tree is built.
#[derive(Clone, Copy)]
pub(super) struct LogicalQueryContext<'a> {
    pub ctes: &'a CTERegistry,
    pub read_columns: &'a HashSet<ColumnId>,
    skip_redundant_sort: bool,
}

// ---------------------------------------------------------------------------
// Public entry
// ---------------------------------------------------------------------------

/// Plan a resolved query into a single logical tree, wrapping CTE definitions
/// as nested anchor/produce pairs around the main query subtree.
pub(crate) fn plan_query(
    resolved: ResolvedQuery,
    cte_registry: CTERegistry,
    settings: &SessionOptimizerSettings,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut work = novarocks_scalar_types::CompileCheckpoints::try_new(
        control,
        novarocks_scalar_types::CompilePhase::LowerProgram,
    )?;
    let skip_redundant_sort = settings.redundant_sort_skipped();
    let read_columns = read_columns(&resolved, &cte_registry, skip_redundant_sort, &mut work)?;
    let context = LogicalQueryContext {
        ctes: &cte_registry,
        read_columns: &read_columns,
        skip_redundant_sort,
    };
    let result = plan_scoped_query(resolved, context, factory, control);
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

#[recursive::recursive]
pub(super) fn plan_scoped_query(
    resolved: ResolvedQuery,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    if resolved.local_cte_ids.is_empty()
        && matches!(&resolved.body, QueryBody::Select(select)
            if matches!(select.from, Some(Relation::Subquery { .. })))
    {
        return plan_nested_subquery_chain(resolved, context, factory, control);
    }
    let ResolvedQuery {
        body,
        mut order_by,
        redundant_order_by,
        limit,
        with_ties,
        offset,
        output_columns,
        local_cte_ids,
    } = resolved;

    let output_columns = crate::analysis::schema::planner_columns(&output_columns);
    let sort_keys = take_computed_sort_keys(&mut order_by);

    // Plan the query body first so we can stamp fresh set-op ColumnIds before
    // the query modifiers read its outputs.
    let is_select = matches!(body, QueryBody::Select(_));
    let (mut body_plan, mut sort_keys) =
        plan_body_scoped(body, sort_keys, &output_columns, context, factory, control)?;

    // Strategy A: if the body produced a set-op node (Union/Intersect/Except),
    // overwrite its output_columns with the fresh ColumnIds that the analyzer
    // allocated for this query's output (stored in `output_columns`).  The
    // planner previously left branch-side ColumnIds in those fields, which
    // disagreed with the fresh IDs that the parent scope uses to reference
    // the set-op output.
    match &mut body_plan.kind {
        LogicalPlanKind::Union(node) => {
            node.output_columns = output_columns.clone();
        }
        LogicalPlanKind::Intersect(node) => {
            node.output_columns = output_columns.clone();
        }
        LogicalPlanKind::Except(node) => {
            node.output_columns = output_columns.clone();
        }
        _ => {}
    }

    if !is_select {
        OutputPositions::new(output_columns.iter().map(|column| column.column_id))
            .bind(&mut sort_keys, &plan_output_columns(&body_plan)?);
    }
    let mut root = apply_query_modifiers(
        body_plan,
        output_columns.len(),
        order_by,
        redundant_order_by && context.skip_redundant_sort,
        sort_keys,
        limit,
        with_ties,
        offset,
        factory,
        control,
    )?;

    for cte_id in local_cte_ids.into_iter().rev() {
        let entry = context
            .ctes
            .get(cte_id)
            .ok_or_else(|| format!("missing CTE entry for id {cte_id}"))?;
        let produce_input =
            plan_scoped_query(entry.resolved_query.clone(), context, factory, control)?;
        let produce_input = adapt_plan_output(
            produce_input,
            &crate::analysis::schema::planner_columns(&entry.output_columns),
        )?;
        let produce = LogicalPlanNode::new(
            LogicalPlanKind::CTEProduce(PlanCTEProduceNode {
                cte_id: entry.id,
                output_columns: crate::analysis::schema::planner_columns(&entry.output_columns),
            }),
            vec![produce_input],
            None,
        );
        root = LogicalPlanNode::new(
            LogicalPlanKind::CTEAnchor(PlanCTEAnchorNode { cte_id: entry.id }),
            vec![produce, root],
            None,
        );
    }

    Ok(root)
}

struct NestedSubqueryLayer {
    select: ResolvedSelect,
    alias: String,
    source_output_columns: Vec<AnalyzedOutputField>,
    order_by: Vec<QuerySortItem>,
    redundant_order_by: bool,
    output_columns: Vec<AnalyzedOutputField>,
    limit: Option<i64>,
    with_ties: bool,
    offset: Option<i64>,
}

/// Plan a derived-table chain from the innermost query outward. Each layer
/// still uses the ordinary SELECT planner and output adaptation; only the
/// traversal ownership changes.
fn plan_nested_subquery_chain(
    mut current: ResolvedQuery,
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let mut layers = Vec::new();
    let base = loop {
        let ResolvedQuery {
            body,
            order_by,
            redundant_order_by,
            limit,
            with_ties,
            offset,
            output_columns,
            local_cte_ids,
        } = current;
        let QueryBody::Select(mut select) = body else {
            break ResolvedQuery {
                body,
                order_by,
                redundant_order_by,
                limit,
                with_ties,
                offset,
                output_columns,
                local_cte_ids,
            };
        };
        match select.from.take() {
            Some(Relation::Subquery {
                query,
                alias,
                output_columns: source_output_columns,
            }) if local_cte_ids.is_empty() => {
                layers.push(NestedSubqueryLayer {
                    select,
                    alias,
                    source_output_columns,
                    order_by,
                    redundant_order_by,
                    output_columns,
                    limit,
                    with_ties,
                    offset,
                });
                current = query.into_inner();
            }
            other => {
                select.from = other;
                break ResolvedQuery {
                    body: QueryBody::Select(select),
                    order_by,
                    redundant_order_by,
                    limit,
                    with_ties,
                    offset,
                    output_columns,
                    local_cte_ids,
                };
            }
        }
    };
    let mut plan = plan_scoped_query(base, context, factory, control)?;
    while let Some(mut layer) = layers.pop() {
        let sort_keys = take_computed_sort_keys(&mut layer.order_by);
        let source = adapt_plan_output_with_qualifier(
            plan,
            &crate::analysis::schema::planner_columns(&layer.source_output_columns),
            Some(&layer.alias),
        )?;
        let (body, sort_keys) = plan_select_scoped(
            layer.select,
            sort_keys,
            Some(source),
            context,
            factory,
            control,
        )?;
        plan = apply_query_modifiers(
            body,
            layer.output_columns.len(),
            layer.order_by,
            layer.redundant_order_by && context.skip_redundant_sort,
            sort_keys,
            layer.limit,
            layer.with_ties,
            layer.offset,
            factory,
            control,
        )?;
    }
    Ok(plan)
}

/// Computed keys are planned with the body that they read. Their items keep
/// the order and direction.
fn take_computed_sort_keys(order_by: &mut [QuerySortItem]) -> Vec<TypedExpr> {
    order_by
        .iter_mut()
        .filter_map(|item| match &mut item.key {
            QuerySortKey::Output(_) => None,
            QuerySortKey::Computed(expr) => {
                let value_type = expr.value_type.clone();
                let taken = TypedExpr {
                    kind: ExprKind::StaticMark,
                    value_type,
                };
                Some(std::mem::replace(expr, taken))
            }
        })
        .collect()
}

/// Sort and limit a body whose first `width` columns are the query outputs.
/// `sort_keys` holds the computed keys in their order. A skipped order has
/// already shaped the body, so an aggregate that only it calls still groups the
/// layer.
fn apply_query_modifiers(
    mut plan: LogicalPlanNode,
    width: usize,
    order_by: Vec<QuerySortItem>,
    skip_order: bool,
    sort_keys: Vec<TypedExpr>,
    limit: Option<i64>,
    with_ties: bool,
    offset: Option<i64>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<LogicalPlanNode, SqlCompileError> {
    let columns = plan_output_columns(&plan)?;
    // LIMIT 0 demands no input, including in a LATERAL query. Keep the
    // analyzed output identities and omit private ORDER BY columns.
    if limit == Some(0) {
        return Ok(LogicalPlanNode::new(
            LogicalPlanKind::Values(PlanValuesNode {
                rows: vec![],
                columns: columns.into_iter().take(width).collect(),
            }),
            vec![],
            None,
        ));
    }
    let mut extended = columns.len() > width;
    let requires_order = !skip_order && !order_by.is_empty();
    if requires_order {
        let mut sort_keys = sort_keys.into_iter();
        let mut computed = Vec::new();
        let mut items = Vec::with_capacity(order_by.len());
        for item in order_by {
            let expr = match item.key {
                QuerySortKey::Output(position) => {
                    column_ref(columns.get(position).ok_or("ORDER BY output is missing")?)
                }
                QuerySortKey::Computed(_) => {
                    let key = sort_keys.next().ok_or("ORDER BY key is missing")?;
                    if matches!(&key.kind, ExprKind::ColumnRef { column_id, .. }
                        if columns.iter().any(|column| column.column_id == *column_id))
                    {
                        key
                    } else {
                        let name = format!("__sort_key_{}", computed.len());
                        let column = OutputColumn {
                            column_id: factory.create(None, name.clone(), key.value_type.clone()),
                            name,
                            value_type: key.value_type.clone(),
                            is_internal: true,
                        };
                        let read = column_ref(&column);
                        computed.push(ProjectItem {
                            expr: key,
                            output_name: column.name,
                            output_column_id: column.column_id,
                        });
                        read
                    }
                }
            };
            items.push(SortItem {
                expr,
                asc: item.asc,
                nulls_first: item.nulls_first,
            });
        }
        if !computed.is_empty() {
            let mut projection = pass_through(&columns);
            projection.append(&mut computed);
            plan = build_window_and_project(plan, projection, factory, control)?;
            extended = true;
        }
        plan = LogicalPlanNode::new(
            LogicalPlanKind::Sort(PlanSortNode {
                for_window: false,
                items,
                // Top-level ORDER BY has no analytic partition.
                analytic_partition_by: Vec::new(),
                output_columns: vec![],
                offset: None,
                partition_limit: None,
                topn_type: None,
                distributed: false,
            }),
            vec![plan],
            None,
        );
    }

    // OFFSET 0 alone skips no row.
    if limit.is_some() || offset.is_some_and(|rows| rows != 0) {
        plan = LogicalPlanNode::new(
            LogicalPlanKind::Limit(PlanLimitNode {
                limit,
                with_ties,
                offset,
                requires_order,
            }),
            vec![plan],
            None,
        );
    }

    // Drop the sort inputs above LIMIT, so that the limit stays directly above
    // the Sort and can become a TopN.
    if extended {
        plan = LogicalPlanNode::new(
            LogicalPlanKind::Project(PlanProjectNode {
                items: pass_through(&columns[..width]),
                output_qualifier: None,
            }),
            vec![plan],
            None,
        );
    }
    Ok(plan)
}

// ---------------------------------------------------------------------------
// Body planning
// ---------------------------------------------------------------------------

fn plan_body_scoped(
    body: QueryBody,
    sort_keys: Vec<TypedExpr>,
    output_columns: &[OutputColumn],
    context: LogicalQueryContext<'_>,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<(LogicalPlanNode, Vec<TypedExpr>), SqlCompileError> {
    let plan = match body {
        QueryBody::Select(select) => {
            return plan_select_scoped(select, sort_keys, None, context, factory, control);
        }
        QueryBody::SetOperation(set_op) => {
            plan_set_operation_scoped(set_op, output_columns, context, factory, control)?
        }
        QueryBody::Values(values) => {
            plan_values(values, factory).map_err(SqlCompileError::Compilation)?
        }
    };
    Ok((plan, sort_keys))
}
