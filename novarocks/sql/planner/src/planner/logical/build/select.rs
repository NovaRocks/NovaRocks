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

use std::collections::HashMap;

use crate::analysis::cte::CTERegistry;
use crate::analysis::walk::{Visit, rewrite_expression, walk_expression};
use crate::analysis::*;
use crate::column_id::{ColumnId, ColumnRefFactory};
use crate::compiler::SqlCompileError;
use crate::planner::logical::*;
use crate::planner::payload::*;
use novarocks_scalar_types::PureCompileControl;

use super::aggregate::{
    collect_non_agg_column_refs, contains_aggregate, dedup_group_by_exprs, empty_groups,
    prepare_repeat_input, project_aggregate_inputs, project_raw_aggregate_group_keys,
    separate_volatile_group_keys, split_projection_for_aggregate,
};
use super::output::{column_ref, plan_output_columns};
use super::relation::plan_relation_scoped;
use super::subquery::{wrap_predicate_applies, wrap_scalar_applies};
use super::window::build_window_and_project;

/// The planner consumes value labels after SQL has frozen presentation.
pub(super) struct PlanningSelect {
    pub from: Option<Relation>,
    pub filter: Option<TypedExpr>,
    pub group_by: Vec<TypedExpr>,
    pub having: Option<TypedExpr>,
    pub projection: Vec<ProjectItem>,
    /// Computed ORDER BY keys, which read SELECT outputs and their input.
    pub sort_keys: Vec<TypedExpr>,
    pub has_aggregation: bool,
    pub distinct: bool,
    pub repeat: Option<RepeatInfo>,
    pub apply_specs: Vec<ApplyScalarSpec>,
    pub predicate_apply_specs: Vec<ApplyPredicateSpec>,
}

impl From<ResolvedSelect> for PlanningSelect {
    fn from(select: ResolvedSelect) -> Self {
        Self {
            from: select.from,
            filter: select.filter,
            group_by: select.group_by,
            having: select.having,
            projection: select
                .projection
                .into_iter()
                .map(AnalyzedProjectItem::into_planner)
                .collect(),
            sort_keys: Vec::new(),
            has_aggregation: select.has_aggregation,
            distinct: select.distinct,
            repeat: select.repeat,
            apply_specs: select.apply_specs.into_inner(),
            predicate_apply_specs: select.predicate_apply_specs.into_inner(),
        }
    }
}

// ---------------------------------------------------------------------------
// SELECT planning
// ---------------------------------------------------------------------------

/// Plan one SELECT with the ORDER BY keys that are computed over it. The plan
/// outputs the SELECT items, then the input columns that only the keys read.
/// The returned keys read those outputs.
pub(super) fn plan_select_scoped(
    select: ResolvedSelect,
    sort_keys: Vec<TypedExpr>,
    source: Option<LogicalPlanNode>,
    cte_registry: &CTERegistry,
    factory: &mut ColumnRefFactory,
    control: &dyn PureCompileControl,
) -> Result<(LogicalPlanNode, Vec<TypedExpr>), SqlCompileError> {
    let mut select = PlanningSelect::from(select);
    let mut outputs =
        OutputPositions::new(select.projection.iter().map(|item| item.output_column_id));
    select.has_aggregation |= sort_keys.iter().any(contains_aggregate);
    select.sort_keys = sort_keys;
    const REPEAT_GROUP_QUALIFIER: &str = "__repeat_group";

    // Keep the analyzer-owned occurrence identities before Repeat/Aggregate
    // substitute their same-value runtime symbols.
    let analyzed_projection_facts: Vec<_> = select
        .projection
        .iter()
        .map(|item| (item.output_column_id, item.expr.value_type.clone()))
        .collect();

    // Take ownership of all apply specs up-front. The wrap points below consume
    // them clause by clause.
    let mut apply_specs = std::mem::take(&mut select.apply_specs);
    let mut predicate_apply_specs = std::mem::take(&mut select.predicate_apply_specs);

    let mut current = match source {
        Some(source) => source,
        None => match select.from.take() {
            Some(relation) => plan_relation_scoped(relation, cte_registry, factory, control)?,
            None => super::relation::unit_relation(),
        },
    };

    // WHERE placement: Apply nodes for WHERE-clause scalar subqueries are
    // inserted between the FROM plan and the WHERE Filter so the output column
    // is visible when the filter expression evaluates.
    current = wrap_scalar_applies(
        current,
        &mut apply_specs,
        &mut predicate_apply_specs,
        ApplyClause::Where,
        cte_registry,
        factory,
        control,
    )?;
    current = wrap_predicate_applies(
        current,
        &mut predicate_apply_specs,
        ApplyClause::Where,
        cte_registry,
        factory,
        control,
    )?;

    if let Some(predicate) = select.filter.take() {
        current = LogicalPlanNode::new(
            LogicalPlanKind::Filter(PlanFilterNode { predicate }),
            vec![current],
            None,
        );
    }

    // Scalar subqueries used by aggregate arguments must run below the
    // Aggregate. A projection Apply would be placed above it and leave the
    // aggregate argument's synthetic column absent from the child layout.
    current = wrap_scalar_applies(
        current,
        &mut apply_specs,
        &mut predicate_apply_specs,
        ApplyClause::AggregateInput,
        cte_registry,
        factory,
        control,
    )?;

    let repeat = if let Some(mut repeat_info) = select.repeat.take() {
        let grouping_key_aliases = prepare_repeat_input(
            &mut current,
            &mut select,
            &mut repeat_info,
            REPEAT_GROUP_QUALIFIER,
            factory,
            control,
        )?;
        Some(PlanRepeatNode {
            repeat_column_ref_list: repeat_info.repeat_column_ref_list,
            repeat_column_ref_ids: repeat_info.repeat_column_ref_ids,
            all_rollup_columns: repeat_info.all_rollup_columns,
            all_rollup_column_ids: repeat_info.all_rollup_column_ids,
            grouping_key_aliases,
            grouping_fn_args: repeat_info.grouping_fn_args,
            grouping_fn_arg_ids: repeat_info.grouping_fn_arg_ids,
            grouping_fn_ids: repeat_info.grouping_fn_ids,
            virtual_tuple_id: None,
        })
    } else {
        current = separate_volatile_group_keys(current, &mut select, factory, control)?;
        None
    };

    if select.has_aggregation || !select.group_by.is_empty() || repeat.is_some() {
        // Apply outputs belong to the original
        // post-aggregate clause. Their presence in a rewritten expression does
        // not make them available as aggregate inputs or grouping keys.
        let mut post_aggregate_apply_columns: std::collections::HashSet<ColumnId> = apply_specs
            .iter()
            .filter(|spec| matches!(spec.clause, ApplyClause::Having | ApplyClause::Projection))
            .map(|spec| spec.output_column.column_id)
            .collect();
        post_aggregate_apply_columns.extend(
            predicate_apply_specs
                .iter()
                .filter(|spec| spec.clause == ApplyClause::Having)
                .map(|spec| spec.output_column.column_id),
        );
        if let Some(ref having_expr) = select.having {
            let mut extra_gb = Vec::new();
            collect_non_agg_column_refs(having_expr, &select.group_by, &mut extra_gb, control)?;
            select.group_by.extend(extra_gb.into_iter().filter(|expr| {
                !matches!(&expr.kind, ExprKind::ColumnRef { column_id, .. } if post_aggregate_apply_columns.contains(column_id))
            }));
        }

        // Mark probes belong to the post-aggregate row domain. Include their
        // roots in the ordinary aggregate extraction, then retain the rewritten
        // expression for the owning mark join instead of projecting it early.
        let projected_count = select.projection.len();
        let mut mark_projection_inputs = Vec::new();
        let mut aggregate_projection = select.projection.clone();
        for (index, spec) in apply_specs.iter().enumerate() {
            if !matches!(spec.clause, ApplyClause::Having | ApplyClause::Projection) {
                continue;
            }
            let Some(probe) = &spec.mark_probe else {
                continue;
            };
            let name = format!("__mark_aggregate_probe_{index}");
            let id = factory.create(None, name.clone(), probe.value_type.clone());
            aggregate_projection.push(ProjectItem {
                expr: probe.clone(),
                output_name: name,
                output_column_id: id,
            });
            mark_projection_inputs.push(index);
            let mut extra = Vec::new();
            collect_non_agg_column_refs(probe, &select.group_by, &mut extra, control)?;
            select.group_by.extend(extra.into_iter().filter(|expr| {
                !matches!(&expr.kind, ExprKind::ColumnRef { column_id, .. } if post_aggregate_apply_columns.contains(column_id))
            }));
        }
        let sort_keys_start = aggregate_projection.len();
        for (index, key) in select.sort_keys.iter().enumerate() {
            let name = format!("__sort_key_{index}");
            let id = factory.create(None, name.clone(), key.value_type.clone());
            aggregate_projection.push(ProjectItem {
                expr: key.clone(),
                output_name: name,
                output_column_id: id,
            });
        }
        let mut aggregate_group_by = dedup_group_by_exprs(&select.group_by, control)?;
        let (mut project_items, mut agg_calls, output_columns, rewritten_having) =
            split_projection_for_aggregate(
                &aggregate_projection,
                &aggregate_group_by,
                select.having.as_ref(),
                factory,
                control,
            )?;

        select.sort_keys = project_items
            .drain(sort_keys_start..)
            .map(|item| item.expr)
            .collect();
        for (index, item) in mark_projection_inputs
            .into_iter()
            .zip(project_items.drain(projected_count..))
        {
            apply_specs[index].mark_probe = Some(item.expr);
        }
        current = project_aggregate_inputs(current, &mut agg_calls, repeat.as_ref(), factory)?;
        let empty_groups = match &repeat {
            Some(repeat) => empty_groups(repeat, &aggregate_group_by)?,
            None => Vec::new(),
        };
        if let Some(repeat) = repeat {
            current = LogicalPlanNode::new(LogicalPlanKind::Repeat(repeat), vec![current], None);
        }
        if agg_calls
            .iter()
            .any(|call| call.source.requires_raw_group_input())
        {
            current = project_raw_aggregate_group_keys(current, &mut aggregate_group_by, factory)?;
        }
        current = LogicalPlanNode::new(
            LogicalPlanKind::Aggregate(LogicalAggregateNode {
                group_by: aggregate_group_by,
                aggregates: agg_calls,
                output_columns,
                already_pushed: false,
                empty_groups,
                determined_keys: vec![],
            }),
            vec![current],
            None,
        );

        // HAVING placement: Apply nodes for HAVING-clause scalar subqueries
        // are inserted above the Aggregate and below the HAVING Filter.
        current = wrap_scalar_applies(
            current,
            &mut apply_specs,
            &mut predicate_apply_specs,
            ApplyClause::Having,
            cte_registry,
            factory,
            control,
        )?;
        current = wrap_predicate_applies(
            current,
            &mut predicate_apply_specs,
            ApplyClause::Having,
            cte_registry,
            factory,
            control,
        )?;

        if let Some(having) = rewritten_having {
            current = LogicalPlanNode::new(
                LogicalPlanKind::Filter(PlanFilterNode { predicate: having }),
                vec![current],
                None,
            );
        }

        // Projection placement (aggregated branch): Apply nodes for
        // Projection-clause scalar subqueries are inserted before the window
        // and project so the output column is available for the SELECT list.
        current = wrap_scalar_applies(
            current,
            &mut apply_specs,
            &mut predicate_apply_specs,
            ApplyClause::Projection,
            cte_registry,
            factory,
            control,
        )?;

        transfer_projection_provenance(&analyzed_projection_facts, &mut project_items, factory)?;
        outputs.add_sort_inputs(&mut select.sort_keys, &mut project_items, &current, factory)?;
        current = build_window_and_project(current, project_items, factory, control)?;
    } else {
        // Projection placement (non-aggregated branch).
        current = wrap_scalar_applies(
            current,
            &mut apply_specs,
            &mut predicate_apply_specs,
            ApplyClause::Projection,
            cte_registry,
            factory,
            control,
        )?;

        let mut project_items = select.projection.clone();
        outputs.add_sort_inputs(&mut select.sort_keys, &mut project_items, &current, factory)?;
        current = build_window_and_project(current, project_items, factory, control)?;
    }

    debug_assert!(
        apply_specs.is_empty() && predicate_apply_specs.is_empty(),
        "unplaced apply specs: scalar={:?} predicate={:?}",
        apply_specs.iter().map(|s| s.clause).collect::<Vec<_>>(),
        predicate_apply_specs
            .iter()
            .map(|s| s.clause)
            .collect::<Vec<_>>()
    );

    // SELECT DISTINCT → Aggregate on all output columns (deduplication)
    if select.distinct {
        current = build_distinct(current, select.projection.len())?;
    }

    outputs.bind(&mut select.sort_keys, &plan_output_columns(&current)?);
    Ok((current, select.sort_keys))
}

/// Where a plan outputs the columns that computed sort keys read. Planning
/// can give an output a new id but keeps its position.
pub(super) struct OutputPositions(HashMap<ColumnId, usize>);

impl OutputPositions {
    pub(super) fn new(ids: impl Iterator<Item = ColumnId>) -> Self {
        let mut positions = HashMap::new();
        for (position, id) in ids.enumerate() {
            if id != ColumnId::UNSET {
                positions.entry(id).or_insert(position);
            }
        }
        Self(positions)
    }

    /// Output the columns of `input` that only the sort keys read. A column of
    /// an enclosing query stays in the key.
    fn add_sort_inputs(
        &mut self,
        keys: &mut [TypedExpr],
        items: &mut Vec<ProjectItem>,
        input: &LogicalPlanNode,
        factory: &mut ColumnRefFactory,
    ) -> Result<(), String> {
        if keys.is_empty() {
            return Ok(());
        }
        let columns: HashMap<ColumnId, OutputColumn> = plan_output_columns(input)?
            .into_iter()
            .map(|column| (column.column_id, column))
            .collect();
        for key in keys {
            // An ORDER BY window on the same input belongs to the SELECT's
            // window groups. References to SELECT outputs must wait for them.
            rewrite_expression(key, &mut |expr| {
                if !matches!(expr.kind, ExprKind::WindowCall { .. }) {
                    return true;
                }
                let local = walk_expression(expr, &mut |child| {
                    if let ExprKind::ColumnRef { column_id, .. } = &child.kind
                        && !columns.contains_key(column_id)
                    {
                        return Visit::Stop;
                    }
                    Visit::Continue
                });
                if local {
                    let name = format!("__sort_window_{}", items.len());
                    let id = factory.create(None, name.clone(), expr.value_type.clone());
                    let reference = TypedExpr {
                        kind: ExprKind::ColumnRef {
                            column_id: id,
                            qualifier: None,
                            column: name.clone(),
                        },
                        value_type: expr.value_type.clone(),
                    };
                    self.0.insert(id, items.len());
                    items.push(ProjectItem {
                        expr: std::mem::replace(expr, reference),
                        output_name: name,
                        output_column_id: id,
                    });
                }
                false
            });
            walk_expression(key, &mut |expr| {
                if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
                    && !self.0.contains_key(column_id)
                    && let Some(column) = columns.get(column_id)
                {
                    let projected = items.iter().position(|item| {
                        matches!(&item.expr.kind, ExprKind::ColumnRef { column_id: id, .. } if id == column_id)
                    });
                    self.0.insert(*column_id, projected.unwrap_or(items.len()));
                    if projected.is_none() {
                        items.push(ProjectItem {
                            expr: column_ref(column),
                            output_name: column.name.clone(),
                            output_column_id: *column_id,
                        });
                    }
                }
                Visit::Continue
            });
        }
        Ok(())
    }

    pub(super) fn bind(&self, keys: &mut [TypedExpr], outputs: &[OutputColumn]) {
        for key in keys {
            rewrite_expression(key, &mut |expr| {
                if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
                    && let Some(output) = self.0.get(column_id).and_then(|at| outputs.get(*at))
                {
                    *expr = column_ref(output);
                }
                true
            });
        }
    }
}

/// The rewrite functions preserve each complete projected value and ordinal.
/// Carry its analyzed facts to the replacement symbol before duplicate output
/// IDs are separated. Repeated symbols must agree even when one fact is None.
fn transfer_projection_provenance(
    analyzed_facts: &[(ColumnId, novarocks_scalar_types::FunctionValueType)],
    rewritten: &mut [ProjectItem],
    factory: &mut ColumnRefFactory,
) -> Result<(), String> {
    if analyzed_facts.len() != rewritten.len() {
        return Err("same-value projection rewrite changed its occurrence count".into());
    }
    let mut sources_by_target = std::collections::HashMap::new();
    for ((source, value_type), item) in analyzed_facts.iter().zip(rewritten.iter()) {
        let source = *source;
        if source == ColumnId::UNSET || item.output_column_id == ColumnId::UNSET {
            // Legacy construction tests may omit analyzer IDs; there is no
            // source fact to transfer from an unset identity.
            continue;
        }
        if value_type.data_type() != item.expr.value_type.data_type() {
            return Err("same-value projection rewrite changed its declared carrier".into());
        }
        if !value_type
            .same_physical_binding_ignoring_root_nullability_observed(&item.expr.value_type, || {
                Ok::<(), std::convert::Infallible>(())
            })
            .expect("infallible checked type comparison")
        {
            return Err("same-value projection rewrite changed its complete declared type".into());
        }
        // A symbol can be nullable at an outer-join boundary while its
        // producing expression is non-null (for example a match indicator).
        // Compare the expressions at this rewrite boundary; symbol transfer
        // and output adaptation separately check their declared contracts.
        if value_type.nullable() && !item.expr.value_type.nullable() {
            return Err("same-value projection rewrite narrowed its declared nullability".into());
        }
        if let Some(previous) = sources_by_target.insert(item.output_column_id, source)
            && (factory.borrowed_logical_type(previous) != factory.borrowed_logical_type(source)
                || factory.has_json_list_provenance(previous)
                    != factory.has_json_list_provenance(source))
        {
            return Err("same-value projection rewrite merged conflicting source domains".into());
        }
    }
    for ((source, _), item) in analyzed_facts.iter().zip(rewritten) {
        let source = *source;
        if source != ColumnId::UNSET && item.output_column_id != ColumnId::UNSET {
            if !factory.same_value_origin(source, item.output_column_id) {
                // Repeat can materialize one group key for several distinct
                // analyzed outputs. Keep each projected occurrence separate;
                // its expression still reads the shared runtime group value.
                item.output_column_id =
                    factory.create(None, item.output_name.clone(), item.expr.value_type.clone());
            }
            factory
                .transfer_value_occurrence(source, item.output_column_id)
                .map_err(str::to_owned)?;
        }
    }
    Ok(())
}

/// Build a deduplication Aggregate for SELECT DISTINCT.
/// Uses all projection columns as GROUP BY keys with no aggregate functions.
fn build_distinct(input: LogicalPlanNode, width: usize) -> Result<LogicalPlanNode, String> {
    // The project separates repeated aliases and may rewrite window or aggregate
    // outputs. Each distinct key must address the resulting occurrence.
    let projection = match (&input.kind, width) {
        (_, 0) => &[][..],
        (LogicalPlanKind::Project(project), _) if project.items.len() == width => {
            &project.items[..]
        }
        _ => return Err("DISTINCT requires the complete projected output".into()),
    };
    let mut group_by = Vec::with_capacity(width);
    let mut output_columns = Vec::with_capacity(width);
    for item in projection {
        let cid = item.output_column_id;
        group_by.push(TypedExpr {
            kind: ExprKind::ColumnRef {
                column_id: cid,
                qualifier: None,
                column: item.output_name.clone(),
            },
            value_type: item.expr.value_type.clone(),
        });
        output_columns.push(OutputColumn {
            column_id: cid,
            name: item.output_name.clone(),
            value_type: item.expr.value_type.clone(),

            is_internal: false,
        });
    }
    Ok(LogicalPlanNode::new(
        LogicalPlanKind::Aggregate(LogicalAggregateNode {
            group_by,
            aggregates: vec![],
            output_columns,
            already_pushed: false,
            empty_groups: vec![],
            determined_keys: vec![],
        }),
        vec![input],
        None,
    ))
}
