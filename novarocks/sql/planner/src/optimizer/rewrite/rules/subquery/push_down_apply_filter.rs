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

//! `PushDownApplyFilter` — ports StarRocks `PushDownApplyFilterRule`.
//!
//! Matches a correlated scalar `Apply` whose inner is:
//!   `[Project?] Filter(corr_pred AND residual_pred)(inner_scan)`
//! where the inner is **NOT** an Aggregate (that case belongs to
//! `PushDownApplyAggFilter`). Rewrites the inner Filter: correlated EQ
//! conjuncts move onto `Apply.correlation_conjuncts`; residual conjuncts
//! stay as the inner Filter (or the Filter is removed if all conjuncts
//! were correlated). `need_check_max_rows` stays `true` — no aggregate
//! means `ScalarApplyToJoin`'s with-check branch must add the row guard.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use super::decorrelate_util::{all_binary_eq_opt, orient_eq_opt, partition_conjuncts_opt};
use super::scalar_utils;
use crate::column_id::ColumnId;
use crate::common::ApplyKind;
use crate::optimizer::operator::{FilterOp, Operator, ProjectOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::ScalarArena;

pub(crate) struct PushDownApplyFilter;

impl LogicalRewriteRule for PushDownApplyFilter {
    fn name(&self) -> &'static str {
        "PushDownApplyFilter"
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
    let corr_ids: HashSet<ColumnId> = a.correlation_column_ids.iter().copied().collect();
    inner_has_correlated_nonagg_filter(expr.right(), arena, &corr_ids)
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

    // Peel the optional leading Project and extract the filter node.
    let peeled = peel_inner(right, arena, &corr_ids).ok_or_else(|| {
        SqlCompileError::Compilation("PushDownApplyFilter: inner shape mismatch".to_string())
    })?;

    // Split the Filter predicate into (correlated, residual).
    let predicate = peeled.filter.predicate;
    let (correlated, residual) = partition_conjuncts_opt(arena, predicate, &corr_ids);

    // If nothing to hoist, leave unchanged.
    if correlated.is_empty() {
        return Ok(None);
    }
    if !all_binary_eq_opt(arena, &correlated) {
        return Err(SqlCompileError::Compilation(
            "non-EQ correlated predicate in correlated subquery is not supported".to_string(),
        ));
    }

    // Require each correlated EQ conjunct's inner side to be a ColumnRef.
    // Non-column inner sides are out of M1b scope — fall back to Unchanged.
    for conj in &correlated {
        let Some((_, inner_side)) = orient_eq_opt(arena, *conj, &corr_ids) else {
            return Ok(None);
        };
        if scalar_utils::is_column_ref(arena, inner_side).is_none() {
            return Ok(None);
        }
    }

    // Rebuild the filter input: drop the Filter if all conjuncts were correlated,
    // or keep a Filter with only the residual conjuncts.
    let new_filter_input = if residual.is_empty() {
        peeled.filter_input
    } else {
        let Some(predicate) = scalar_utils::combine_and(arena, residual, control)? else {
            return Ok(None);
        };
        scalar_utils::filter(peeled.filter_input, predicate)
    };

    // Re-wrap in the leading Project if present (input is updated to the new filter input).
    let new_inner = if let Some(project) = peeled.leading_project {
        OptExpr::new(
            Operator::LogicalProject(ProjectOp {
                items: project.items,
                output_qualifier: project.output_qualifier,
            }),
            vec![new_filter_input],
        )
    } else {
        new_filter_input
    };

    // Append the correlated EQ conjuncts to correlation_conjuncts.
    // need_check_max_rows stays true — ScalarApplyToJoin's with-check branch handles this.
    apply.correlation_conjuncts.extend(correlated);

    Ok(Some(OptExpr {
        op: Operator::LogicalApply(apply),
        children: vec![left, new_inner],
        required_output_columns,
    }))
}

/// Returns true iff the given plan has the shape:
///   `[Project?] Filter{corr_pred}(inner)`
/// where the Filter is **not** underneath an Aggregate (non-agg case),
/// and the predicate has at least one conjunct referencing `corr_ids`.
///
/// If the inner is `Aggregate(Filter(...))` this returns false so that
/// `PushDownApplyAggFilter` can own it (mutual exclusion guarantee).
fn inner_has_correlated_nonagg_filter(
    plan: &OptExpr,
    arena: &ScalarArena,
    corr_ids: &HashSet<ColumnId>,
) -> bool {
    let after_project = if matches!(&plan.op, Operator::LogicalProject(_)) {
        plan.unary_input()
    } else {
        plan
    };
    // The node after the optional project must be a Filter, NOT an Aggregate.
    // An Aggregate (possibly over a Filter) belongs to PushDownApplyAggFilter.
    match &after_project.op {
        Operator::LogicalAggregate(_) => false,
        Operator::LogicalFilter(filter) => {
            // At least one conjunct must reference a corr_id.
            scalar_utils::split_and(arena, filter.predicate)
                .iter()
                .any(|conjunct| scalar_utils::scalar_refs_any(arena, *conjunct, corr_ids))
        }
        _ => false,
    }
}

struct PeeledFilter {
    leading_project: Option<ProjectOp>,
    filter: FilterOp,
    filter_input: OptExpr,
}

/// Destructures the inner plan into `[Project?] Filter(input)`.
/// Returns `None` if the shape doesn't match (non-agg Filter required).
fn peel_inner(
    plan: OptExpr,
    arena: &ScalarArena,
    corr_ids: &HashSet<ColumnId>,
) -> Option<PeeledFilter> {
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
            let (filter, filter_input) = peel_corr_filter(input, arena, corr_ids)?;
            Some(PeeledFilter {
                leading_project: Some(project),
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
            let (filter, filter_input) = peel_corr_filter(plan, arena, corr_ids)?;
            Some(PeeledFilter {
                leading_project: None,
                filter,
                filter_input,
            })
        }
    }
}

fn peel_corr_filter(
    plan: OptExpr,
    arena: &ScalarArena,
    corr_ids: &HashSet<ColumnId>,
) -> Option<(FilterOp, OptExpr)> {
    // Only match a Filter that is NOT an Aggregate-over-Filter (that's PushDownApplyAggFilter).
    // A plain Filter node with a correlated predicate is what we want.
    let OptExpr {
        op,
        mut children,
        required_output_columns: _,
    } = plan;
    let Operator::LogicalFilter(filter) = op else {
        return None;
    };
    if children.len() != 1 {
        return None;
    }
    // Verify at least one conjunct references a corr_id.
    let has_corr = scalar_utils::split_and(arena, filter.predicate)
        .iter()
        .any(|conjunct| scalar_utils::scalar_refs_any(arena, *conjunct, corr_ids));
    if has_corr {
        Some((filter, children.remove(0)))
    } else {
        None
    }
}

#[cfg(test)]
mod tests;
