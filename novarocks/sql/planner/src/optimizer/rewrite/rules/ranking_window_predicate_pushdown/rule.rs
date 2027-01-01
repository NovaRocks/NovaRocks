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

use crate::column_id::ColumnId;
use crate::common::BinOp;
use crate::optimizer::operator::{Operator, ScalarWindowSpec, SortOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, ScalarId, SortKey};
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

fn same_order(left: &[SortKey], right: &[SortKey]) -> bool {
    let signature = |item: &SortKey| (item.expr, item.asc, item.nulls_first);
    left.iter().map(signature).eq(right.iter().map(signature))
}

// Design: ADR-0236 (docs/adr/ADR-0236-installed-optimization-domains-and-partition-rank-retention.md)
fn sort_matches_window_signature(sort: &SortOp, calls: &[ScalarWindowSpec]) -> bool {
    let Some((first, rest)) = calls.split_first() else {
        return false;
    };
    let partition_len = first.partition_by.len();
    sort.analytic_partition_exprs == first.partition_by
        && sort.items.len() == partition_len + first.order_by.len()
        && sort.items[..partition_len]
            .iter()
            .zip(&first.partition_by)
            .all(|(item, partition)| item.expr == *partition && item.asc && item.nulls_first)
        && same_order(&sort.items[partition_len..], &first.order_by)
        && rest.iter().all(|call| {
            call.partition_by == first.partition_by
                && call.window_frame == first.window_frame
                && same_order(&call.order_by, &first.order_by)
        })
}

impl LogicalRewriteRule for RankingWindowPredicatePushdownRule {
    fn name(&self) -> &'static str {
        "RankingWindowPredicatePushdown"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        let Operator::LogicalFilter(_) = &expr.op else {
            return false;
        };
        let Some(child) = expr.children.first() else {
            return false;
        };
        let window = if matches!(child.op, Operator::LogicalProject(_)) {
            let Some(window) = child.children.first() else {
                return false;
            };
            window
        } else {
            child
        };
        let Operator::LogicalWindow(group) = &window.op else {
            return false;
        };
        group.unordered_row_number(&ctx.scalar_arena().borrow())
            || matches!(window.children.first().map(|node| &node.op),
                Some(Operator::LogicalSort(sort)) if !sort.analytic_partition_exprs.is_empty())
    }

    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Operator::LogicalFilter(filter) = &expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let Some(child) = expr.children.first_mut() else {
            return Ok(RewriteResult::Unchanged);
        };
        let (project, window) = match child {
            OptExpr {
                op: Operator::LogicalProject(project),
                children,
                ..
            } => {
                let Some(window) = children.first_mut() else {
                    return Ok(RewriteResult::Unchanged);
                };
                (Some(&*project), window)
            }
            direct => (None, direct),
        };
        let Operator::LogicalWindow(group) = &mut window.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let arena = ctx.scalar_arena();
        let arena = arena.borrow();
        let counter = group.unordered_row_number(&arena);

        // Dropping a row must not hide effects from any part of the retained
        // predicate or projection. A counter only crosses a direct projection.
        if !arena
            .effects(filter.predicate)
            .expression
            .permits_earlier_evaluation()
            || project.is_some_and(|project| {
                project.items.iter().any(|item| {
                    !arena
                        .effects(item.expr)
                        .expression
                        .permits_earlier_evaluation()
                        || (counter && scalar_expr::column_id(&arena, item.expr).is_none())
                })
            })
        {
            return Ok(RewriteResult::Unchanged);
        }

        let bound = |id: ColumnId| {
            if let Some(project) = project {
                project
                    .items
                    .iter()
                    .filter(|item| scalar_expr::column_id(&arena, item.expr) == Some(id))
                    .filter_map(|item| {
                        rank_upper_bound(&arena, filter.predicate, item.output_column_id)
                    })
                    .min()
            } else {
                rank_upper_bound(&arena, filter.predicate, id)
            }
        };

        if counter {
            if group.planning.row_number_limit.is_some() {
                return Ok(RewriteResult::Unchanged);
            }
            let Some(k) = bound(group.window_exprs[0].output_column_id) else {
                return Ok(RewriteResult::Unchanged);
            };
            group.planning.row_number_limit = std::num::NonZeroU64::new(k as u64);
            return Ok(RewriteResult::Changed(expr));
        }

        // A partition prefix alone does not order the rows of a window.
        if !ctx.session_settings().top_n_ranking_enabled()
            && group
                .window_exprs
                .iter()
                .any(|call| !call.order_by.is_empty())
        {
            return Ok(RewriteResult::Unchanged);
        }

        // Only a blocking, exact ranking operation can discard rows for
        // ordered rankings. A stronger ordinary ordering would split peers.
        let Some(OptExpr {
            op: Operator::LogicalSort(sort),
            ..
        }) = window.children.first_mut()
        else {
            return Ok(RewriteResult::Unchanged);
        };
        if sort.partition_limit.is_some()
            || sort.analytic_partition_exprs.is_empty()
            || group
                .window_exprs
                .iter()
                .any(|call| ranking_topn_type(&call.name).is_none())
            || !sort_matches_window_signature(sort, &group.window_exprs)
        {
            return Ok(RewriteResult::Unchanged);
        }
        let Some((k, kind)) = group.window_exprs.iter().find_map(|call| {
            Some((
                bound(call.output_column_id)?,
                ranking_topn_type(&call.name)?,
            ))
        }) else {
            return Ok(RewriteResult::Unchanged);
        };
        sort.partition_limit = Some(k);
        sort.topn_type = Some(kind);
        Ok(RewriteResult::Changed(expr))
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
