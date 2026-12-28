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

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::common::BinOp;
use crate::optimizer::operator::{Operator, ScalarWindowSpec, SortOp, WindowOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::scalar_expr;

pub(crate) struct RankingWindowPredicatePushdownRule;

/// Map a window function name to its SQL-owned `SqlTopNType` variant.
/// Returns `None` for non-ranking functions (e.g. avg, sum, lead, lag).
fn ranking_topn_type(name: &str) -> Option<crate::common::SqlTopNType> {
    use crate::common::SqlTopNType::*;
    match name.to_ascii_lowercase().as_str() {
        "row_number" => Some(RowNumber),
        "rank" => Some(Rank),
        "dense_rank" => Some(DenseRank),
        _ => None,
    }
}

#[derive(Debug, Hash, PartialEq, Eq)]
struct WindowSignatureKey {
    partition_by: Vec<ScalarId>,
    order_by: Vec<(ScalarId, bool, bool)>,
    window_frame: String,
}

impl From<&ScalarWindowSpec> for WindowSignatureKey {
    fn from(expr: &ScalarWindowSpec) -> Self {
        Self {
            partition_by: expr.partition_by.clone(),
            order_by: expr
                .order_by
                .iter()
                .map(|item| (item.expr, item.asc, item.nulls_first))
                .collect(),
            window_frame: format!("{:?}", expr.window_frame),
        }
    }
}

/// Returns the number of distinct (partition_by, order_by, frame) groups.
fn count_unique_signatures(window_exprs: &[ScalarWindowSpec]) -> usize {
    window_exprs
        .iter()
        .map(WindowSignatureKey::from)
        .collect::<HashSet<_>>()
        .len()
}

// Design: ADR-0236 (docs/adr/ADR-0236-installed-optimization-domains-and-partition-rank-retention.md)
fn sort_matches_window_signature(sort: &SortOp, signature: &WindowSignatureKey) -> bool {
    let partition_len = signature.partition_by.len();
    sort.analytic_partition_exprs == signature.partition_by
        && sort.items.len() == partition_len + signature.order_by.len()
        && sort.items[..partition_len]
            .iter()
            .zip(&signature.partition_by)
            .all(|(item, partition)| item.expr == *partition && item.asc && item.nulls_first)
        && sort.items[partition_len..]
            .iter()
            .map(|item| (item.expr, item.asc, item.nulls_first))
            .eq(signature.order_by.iter().copied())
}

impl LogicalRewriteRule for RankingWindowPredicatePushdownRule {
    fn name(&self) -> &'static str {
        "RankingWindowPredicatePushdown"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    // Keep the default Leaf pattern: this rule accepts multiple paths
    // (`Filter -> Window` over Sort, or `Filter -> Project -> Window -> Sort`)
    // plus deeper field guards. Pattern has no optional/intermediate
    // alternative for this shape today.
    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        let Operator::LogicalFilter(_) = &expr.op else {
            return false;
        };
        let Some(filter_child) = expr.children.first() else {
            return false;
        };
        let window_expr = match &filter_child.op {
            Operator::LogicalWindow(_) => filter_child,
            Operator::LogicalProject(_) => {
                let Some(w) = filter_child.children.first() else {
                    return false;
                };
                if !matches!(&w.op, Operator::LogicalWindow(_)) {
                    return false;
                }
                w
            }
            _ => return false,
        };
        let Some(sort_child) = window_expr.children.first() else {
            return false;
        };
        let Operator::LogicalSort(sort) = &sort_child.op else {
            return false;
        };
        if sort.analytic_partition_exprs.is_empty() {
            return false;
        }
        // Check all window exprs are ranking functions (need arena for nothing here,
        // the name field is directly on ScalarWindowSpec).
        let Operator::LogicalWindow(window) = &window_expr.op else {
            return false;
        };
        if window.window_exprs.is_empty() {
            return false;
        }
        // matches() is a quick structural check — full all-ranking guard is in apply().
        let _ = ctx;
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        // --- Step 1: Destructure Filter -> optional Project -> Window -> Sort ---
        let Operator::LogicalFilter(ref filter_op) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let filter_predicate_id = filter_op.predicate;

        let filter_child = match expr.children.first() {
            Some(c) => c,
            None => return Ok(RewriteResult::Unchanged),
        };

        // Resolve: Filter -> Window, or Filter -> Project -> Window
        let (has_project, window_expr_ref, project_expr_ref) = match &filter_child.op {
            Operator::LogicalWindow(_) => (false, filter_child, None),
            Operator::LogicalProject(_) => {
                let Some(w) = filter_child.children.first() else {
                    return Ok(RewriteResult::Unchanged);
                };
                if !matches!(&w.op, Operator::LogicalWindow(_)) {
                    return Ok(RewriteResult::Unchanged);
                }
                (true, w, Some(filter_child))
            }
            _ => return Ok(RewriteResult::Unchanged),
        };

        let Operator::LogicalWindow(window_op) = &window_expr_ref.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let sort_expr_ref = match window_expr_ref.children.first() {
            Some(s) => s,
            None => return Ok(RewriteResult::Unchanged),
        };
        let Operator::LogicalSort(sort_op) = &sort_expr_ref.op else {
            return Ok(RewriteResult::Unchanged);
        };

        // A partition limit removes rows before the retained Filter/Project.
        // Preserve throwing expressions at their original evaluation boundary.
        let arena_rc = ctx.scalar_arena();
        {
            let arena = arena_rc.borrow();
            if !arena
                .effects(filter_predicate_id)
                .expression
                .permits_earlier_evaluation()
                || project_expr_ref.is_some_and(|expr| {
                    let Operator::LogicalProject(project) = &expr.op else {
                        return false;
                    };
                    project.items.iter().any(|item| {
                        !arena
                            .effects(item.expr)
                            .expression
                            .permits_earlier_evaluation()
                    })
                })
            {
                return Ok(RewriteResult::Unchanged);
            }
        }

        // --- Step 2: Idempotency guard ---
        if sort_op.partition_limit.is_some() {
            return Ok(RewriteResult::Unchanged);
        }

        // --- Step 3: All-ranking guard ---
        if window_op.window_exprs.is_empty()
            || window_op
                .window_exprs
                .iter()
                .any(|w| ranking_topn_type(&w.name).is_none())
        {
            return Ok(RewriteResult::Unchanged);
        }

        // --- Step 3b: Single-signature guard ---
        if count_unique_signatures(&window_op.window_exprs) != 1 {
            return Ok(RewriteResult::Unchanged);
        }

        // --- Step 4: Non-empty partition guard ---
        if sort_op.analytic_partition_exprs.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        // A finer ordering would split peers before the retained Window ranks
        // them. Only prune with the exact partition and peer signature.
        let signature = WindowSignatureKey::from(&window_op.window_exprs[0]);
        if !sort_matches_window_signature(sort_op, &signature) {
            return Ok(RewriteResult::Unchanged);
        }

        // --- Step 5: Find a ranking window expr with a finite upper bound ---
        // Window output columns are laid out as input columns followed by one
        // result column for each window expression. Keep this in sync with
        // scalar_bridge::materialize_window_exprs.
        let Some(window_output_start) = window_op
            .output_columns
            .len()
            .checked_sub(window_op.window_exprs.len())
        else {
            return Ok(RewriteResult::Unchanged);
        };
        let found = {
            let arena = arena_rc.borrow();
            window_op
                .window_exprs
                .iter()
                .enumerate()
                .find_map(|(i, w_expr)| {
                    let window_output_col_id = window_op
                        .output_columns
                        .get(window_output_start + i)
                        .map(|oc| oc.column_id)
                        .unwrap_or(ColumnId::UNSET);
                    if window_output_col_id == ColumnId::UNSET {
                        return None;
                    }

                    // Determine which ColumnId the filter predicate references for this expr.
                    let filter_col_id = if let Some(project_expr) = project_expr_ref {
                        let Operator::LogicalProject(project_op) = &project_expr.op else {
                            return None;
                        };
                        project_op.items.iter().find_map(|item| {
                            if scalar_expr::column_id(&arena, item.expr)
                                == Some(window_output_col_id)
                            {
                                return Some(item.output_column_id);
                            }
                            None
                        })?
                    } else {
                        window_output_col_id
                    };

                    let k = rank_upper_bound(&arena, filter_predicate_id, filter_col_id)?;
                    Some((
                        k,
                        ranking_topn_type(&w_expr.name).expect("all-ranking guard passed"),
                    ))
                })
        };

        let Some((k, topn_type)) = found else {
            return Ok(RewriteResult::Unchanged);
        };

        // --- Step 6: Rebuild the tree with partition_limit / topn_type on the Sort ---
        // Clone sort's children (the subtree below Sort stays the same).
        let sort_children = sort_expr_ref.children.clone();
        let sort_required = sort_expr_ref.required_output_columns.clone();
        let new_sort = OptExpr {
            op: Operator::LogicalSort(SortOp {
                items: sort_op.items.clone(),
                analytic_partition_exprs: sort_op.analytic_partition_exprs.clone(),
                partition_limit: Some(k),
                topn_type: Some(topn_type),
            }),
            children: sort_children,
            required_output_columns: sort_required,
        };

        // Rebuild Window over the new Sort.
        let window_required = window_expr_ref.required_output_columns.clone();
        let new_window = OptExpr {
            op: Operator::LogicalWindow(WindowOp {
                owns_sort: window_op.owns_sort,
                window_exprs: window_op.window_exprs.clone(),
                output_columns: window_op.output_columns.clone(),
            }),
            children: vec![new_sort],
            required_output_columns: window_required,
        };

        // Rebuild Project (if present) over the new Window.
        let mid = if has_project {
            let project_expr = project_expr_ref.unwrap();
            OptExpr {
                op: project_expr.op.clone(),
                children: vec![new_window],
                required_output_columns: project_expr.required_output_columns.clone(),
            }
        } else {
            new_window
        };

        // Rebuild Filter over mid.
        let new_filter = OptExpr {
            op: expr.op.clone(),
            children: vec![mid],
            required_output_columns: expr.required_output_columns,
        };

        Ok(RewriteResult::Changed(new_filter))
    }
}

/// Smallest finite upper bound K (>= 1) such that the conjunctive predicate can
/// only pass rows with rank_col <= K.  Returns None if no finite positive bound
/// exists (e.g., lower-bound-only predicates, K <= 0, or no reference to rank_col).
pub(crate) fn rank_upper_bound(
    arena: &ScalarArena,
    predicate: ScalarId,
    rank_col: ColumnId,
) -> Option<usize> {
    let mut best: Option<i64> = None;
    let mut conjuncts = Vec::new();
    scalar_expr::split_conjuncts(arena, predicate, &mut conjuncts);
    for conj in conjuncts {
        if let Some(k) = conjunct_upper_bound(arena, conj, rank_col) {
            best = Some(best.map_or(k, |b| b.min(k)));
        }
    }
    match best {
        Some(k) if k >= 1 => usize::try_from(k).ok(),
        _ => None,
    }
}

fn is_rank_col(arena: &ScalarArena, expr: ScalarId, rank_col: ColumnId) -> bool {
    scalar_expr::column_id(arena, expr) == Some(rank_col)
}

fn int_lit(arena: &ScalarArena, expr: ScalarId) -> Option<i64> {
    scalar_expr::signed_integer_literal(arena, expr)
}

fn conjunct_upper_bound(arena: &ScalarArena, expr: ScalarId, rank_col: ColumnId) -> Option<i64> {
    if let Some((op, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    {
        let (lit, col_on_left) = if is_rank_col(arena, left, rank_col) {
            (int_lit(arena, right)?, true)
        } else if is_rank_col(arena, right, rank_col) {
            (int_lit(arena, left)?, false)
        } else {
            return None;
        };
        return match (op, col_on_left) {
            (BinOp::Le, true) | (BinOp::Ge, false) | (BinOp::Eq, _) => Some(lit),
            (BinOp::Lt, true) | (BinOp::Gt, false) => lit.checked_sub(1),
            _ => None,
        };
    }
    if let Some((probe, lower, upper)) =
        crate::common::binary_operator::scalar_inclusive_range(arena, expr)
        && is_rank_col(arena, probe, rank_col)
    {
        int_lit(arena, lower)?;
        return int_lit(arena, upper);
    }
    let (probe, candidates) = crate::common::binary_operator::scalar_in_list(arena, expr)?;
    if !is_rank_col(arena, probe, rank_col) {
        return None;
    }
    candidates.iter().try_fold(i64::MIN, |bound, &item| {
        Some(bound.max(int_lit(arena, item)?))
    })
}

#[cfg(test)]
mod tests;
