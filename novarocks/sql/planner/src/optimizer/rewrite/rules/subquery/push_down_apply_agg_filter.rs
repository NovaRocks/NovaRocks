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

//! `PushDownApplyAggFilter` — ports StarRocks `PushDownApplyAggFilterRule`.
//!
//! Matches a correlated scalar `Apply` whose inner is:
//!   `[Project?] Aggregate{group_by: []}( Filter(corr_pred)(inner_scan) )`
//! Rewrites the inner to a **vector** aggregate grouped by the correlation key,
//! hoists the correlated EQ conjuncts onto `Apply.correlation_conjuncts`, keeps
//! residual conjuncts as a `Filter` below the aggregate, and sets
//! `need_check_max_rows = false`.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use super::decorrelate_util::{all_binary_eq_opt, orient_eq_opt, partition_conjuncts_opt};
use super::scalar_utils;
use crate::column_id::ColumnId;
use crate::common::ApplyKind;
use crate::optimizer::operator::{FilterOp, LogicalAggregateOp, Operator, ProjectOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, ScalarId};

pub(crate) struct PushDownApplyAggFilter;

impl LogicalRewriteRule for PushDownApplyAggFilter {
    fn name(&self) -> &'static str {
        "PushDownApplyAggFilter"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        let arena = ctx.scalar_arena();
        matches_expr(expr, &arena.borrow())
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        match apply_expr(expr, &mut arena, &ctx.control_view())? {
            Some(new_expr) => Ok(RewriteResult::Changed(new_expr)),
            None => Ok(RewriteResult::Unchanged),
        }
    }
}

fn matches_expr(expr: &OptExpr, arena: &ScalarArena) -> bool {
    let Operator::LogicalApply(a) = &expr.op else {
        return false;
    };
    if a.kind != ApplyKind::Scalar {
        return false;
    }
    if a.correlation_column_ids.is_empty() {
        return false;
    }
    if !a.need_check_max_rows {
        return false;
    }
    let corr_ids: HashSet<ColumnId> = a.correlation_column_ids.iter().copied().collect();
    inner_is_correlated_scalar_agg(expr.right(), arena, &corr_ids)
}

fn apply_expr(
    expr: OptExpr,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<OptExpr>, SqlCompileError> {
    let OptExpr {
        op,
        mut children,
        required_output_columns,
    } = expr;
    let Operator::LogicalApply(mut apply) = op else {
        return Ok(None);
    };
    if children.len() != 2 {
        return Ok(None);
    }
    let right = children.remove(1);
    let left = children.remove(0);
    let corr_ids: HashSet<ColumnId> = apply.correlation_column_ids.iter().copied().collect();

    // Peel the optional leading Project and destructure the inner.
    let peeled = peel_inner(right, arena, &corr_ids).ok_or_else(|| {
        SqlCompileError::Compilation("PushDownApplyAggFilter: inner shape mismatch".to_string())
    })?;

    // Split the Filter predicate into (correlated, residual).
    let predicate = peeled.filter.predicate;
    let (correlated, residual) = partition_conjuncts_opt(arena, predicate, &corr_ids);

    if correlated.is_empty() {
        return Err(SqlCompileError::Compilation(
            "correlated subquery without correlation predicate is not supported".to_string(),
        ));
    }
    if !all_binary_eq_opt(arena, &correlated) {
        return Err(SqlCompileError::Compilation(
            "non-EQ correlated predicate in correlated subquery is not supported".to_string(),
        ));
    }

    // For each correlated EQ conjunct, orient it as (outer, inner) and
    // collect distinct inner-side ColumnRef expressions as new group-by keys.
    // Require each inner side to be a ColumnRef (non-column inner is M1c).
    let mut inner_key_exprs: Vec<ScalarId> = Vec::new();
    let mut seen_inner_ids: HashSet<ColumnId> = HashSet::new();
    let filter_input_columns = scalar_utils::opt_output_columns(&peeled.filter_input, arena)
        .map_err(SqlCompileError::Compilation)?;
    let mut new_group_key_output_columns = Vec::new();

    for conj in &correlated {
        let Some((_, inner_side)) = orient_eq_opt(arena, *conj, &corr_ids) else {
            // Cannot orient the EQ — both/neither side is outer — fall through.
            return Ok(None);
        };
        // Require the inner side to be a ColumnRef.
        let Some(column_id) = scalar_utils::is_column_ref(arena, inner_side) else {
            // Non-column inner side — fall back (M1c concern).
            return Ok(None);
        };
        if seen_inner_ids.insert(column_id) {
            let Some(output) = scalar_utils::find_output_column(&filter_input_columns, column_id)
            else {
                return Ok(None);
            };
            inner_key_exprs.push(inner_side);
            new_group_key_output_columns.push(output.clone());
        }
    }

    // Rebuild the filter input: either drop the Filter entirely (all conjuncts
    // were correlated) or keep a Filter with just the residual conjuncts.
    let new_filter_input = if residual.is_empty() {
        peeled.filter_input
    } else {
        let Some(predicate) = scalar_utils::combine_and(arena, residual, control)? else {
            return Ok(None);
        };
        scalar_utils::filter(peeled.filter_input, predicate)
    };

    // Rebuild the Aggregate: group_by = new_key_exprs (since the original was []),
    // output_columns = [group_key_cols..., original_agg_result_cols...].
    let mut new_output_columns = new_group_key_output_columns.clone();
    new_output_columns.extend(peeled.aggregate.output_columns.clone());

    let mut new_aggregate = peeled.aggregate;
    new_aggregate.group_by = inner_key_exprs;
    new_aggregate.output_layout.group_key_columns = new_group_key_output_columns.clone();
    new_aggregate.output_columns = new_output_columns;
    let new_agg = OptExpr::new(
        Operator::LogicalAggregate(new_aggregate),
        vec![new_filter_input],
    );

    // Re-wrap in the leading Project if present, extending it to pass through
    // the new group-key columns so they're visible to the join condition.
    // The join condition (built by ScalarApplyToJoin, Task 3) needs the inner
    // key columns to be in the Project's output.
    let new_inner = if let Some(project) = peeled.leading_project {
        let projected_ids: HashSet<ColumnId> = project
            .items
            .iter()
            .map(|item| item.output_column_id)
            .collect();

        let mut new_items = project.items;
        for out_col in &new_group_key_output_columns {
            if !projected_ids.contains(&out_col.column_id) {
                new_items.push(scalar_utils::project_item_for_column(
                    arena, out_col, control,
                )?);
            }
        }

        OptExpr::new(
            Operator::LogicalProject(ProjectOp {
                items: new_items,
                output_qualifier: project.output_qualifier,
            }),
            vec![new_agg],
        )
    } else {
        new_agg
    };

    // Return the rewritten Apply: correlation_conjuncts = the correlated EQ
    // conjuncts (outer == inner), need_check_max_rows = false.
    apply.correlation_conjuncts = correlated;
    apply.need_check_max_rows = false;
    Ok(Some(OptExpr {
        op: Operator::LogicalApply(apply),
        children: vec![left, new_inner],
        required_output_columns,
    }))
}

/// Returns true iff the given plan has the shape:
///   `[Project?] Aggregate{group_by: []}( Filter{corr_pred}(inner) )`
/// where the Filter's predicate has at least one conjunct referencing `corr_ids`.
fn inner_is_correlated_scalar_agg(
    plan: &OptExpr,
    arena: &ScalarArena,
    corr_ids: &HashSet<ColumnId>,
) -> bool {
    let after_project = if matches!(&plan.op, Operator::LogicalProject(_)) {
        plan.unary_input()
    } else {
        plan
    };
    check_agg_over_corr_filter(after_project, arena, corr_ids)
}

fn check_agg_over_corr_filter(
    plan: &OptExpr,
    arena: &ScalarArena,
    corr_ids: &HashSet<ColumnId>,
) -> bool {
    let Operator::LogicalAggregate(agg) = &plan.op else {
        return false;
    };
    if !agg.group_by.is_empty() {
        return false;
    }
    let filter_input = plan.unary_input();
    let Operator::LogicalFilter(filter) = &filter_input.op else {
        return false;
    };
    // At least one conjunct must reference a corr_id.
    scalar_utils::split_and(arena, filter.predicate)
        .iter()
        .any(|conjunct| scalar_utils::scalar_refs_any(arena, *conjunct, corr_ids))
}

struct PeeledInner {
    leading_project: Option<ProjectOp>,
    aggregate: LogicalAggregateOp,
    filter: FilterOp,
    filter_input: OptExpr,
}

/// Destructures the inner plan into `[Project?] Aggregate(Filter(input))`.
/// Returns `None` if the shape doesn't match (no group-by Aggregate over a Filter).
fn peel_inner(
    plan: OptExpr,
    arena: &ScalarArena,
    corr_ids: &HashSet<ColumnId>,
) -> Option<PeeledInner> {
    let OptExpr {
        op,
        children,
        required_output_columns,
    } = plan;
    match op {
        Operator::LogicalProject(project) => {
            if children.len() != 1 {
                return None;
            }
            let input = children.into_iter().next()?;
            let (agg, filter, filter_input) = peel_agg_over_filter(input, arena, corr_ids)?;
            Some(PeeledInner {
                leading_project: Some(project),
                aggregate: agg,
                filter,
                filter_input,
            })
        }
        _ => {
            let plan = OptExpr {
                op,
                children,
                required_output_columns,
            };
            let (agg, filter, filter_input) = peel_agg_over_filter(plan, arena, corr_ids)?;
            Some(PeeledInner {
                leading_project: None,
                aggregate: agg,
                filter,
                filter_input,
            })
        }
    }
}

fn peel_agg_over_filter(
    plan: OptExpr,
    _arena: &ScalarArena,
    _corr_ids: &HashSet<ColumnId>,
) -> Option<(LogicalAggregateOp, FilterOp, OptExpr)> {
    let OptExpr {
        op,
        mut children,
        required_output_columns: _,
    } = plan;
    let Operator::LogicalAggregate(agg) = op else {
        return None;
    };
    if !agg.group_by.is_empty() {
        return None;
    }
    if children.len() != 1 {
        return None;
    }
    let filter_plan = children.remove(0);
    let OptExpr {
        op,
        mut children,
        required_output_columns: _,
    } = filter_plan;
    let Operator::LogicalFilter(filter) = op else {
        return None;
    };
    if children.len() != 1 {
        return None;
    }
    Some((agg, filter, children.remove(0)))
}

#[cfg(test)]
mod tests;
