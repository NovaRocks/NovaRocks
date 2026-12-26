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

//! PushSemiAntiRightOnlyCondition — push right-only conjuncts of a
//! SEMI/ANTI join's condition into the right child when pair elimination
//! cannot remove an output row or suppress required evaluation.
//!
//! Example:
//!   LEFT SEMI (store_sales CROSS date_dim)
//!     ON (corr AND ss_sold_date_sk = d_date_sk AND d_year = 2002)
//! becomes:
//!   LEFT SEMI (store_sales INNER date_dim ON ss_sold_date_sk = d_date_sk WHERE d_year = 2002)
//!     ON (corr)
//!
//! Matches `LogicalJoin` with a SEMI/ANTI join_type AND an inner condition
//! from which at least one conjunct is right-only. One step — the rewrite pipeline's
//! fixed-point and other rules (e.g. PushDownPredicateScan) take over on
//! the pushed filter afterwards.
//!
//! Mirrors legacy `push_semi_condition_into_children` from
//! `src/sql/optimizer/predicate_pushdown.rs`. Migrated to `OptExpr` / `LogicalRewriteRule`.

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{FilterOp, LogicalJoinOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::collect_output_ids_opt;
use crate::optimizer::scalar::ScalarId;
use crate::optimizer::scalar_expr;

pub(crate) struct PushSemiAntiRightOnlyCondition;

impl LogicalRewriteRule for PushSemiAntiRightOnlyCondition {
    fn name(&self) -> &'static str {
        "PushSemiAntiRightOnlyCondition"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Join,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        let j = join_payload_after_pattern_gate(expr);
        matches!(
            j.join_type,
            JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::RightSemi
        ) && j.condition.is_some()
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            mut children,
            required_output_columns,
        } = expr;
        let Operator::LogicalJoin(join) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 2
            || !matches!(
                join.join_type,
                JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::RightSemi
            )
        {
            return Ok(RewriteResult::Unchanged);
        }
        let Some(cond_id) = join.condition else {
            return Ok(RewriteResult::Unchanged);
        };
        let right = children.remove(1);
        let left = children.remove(0);

        let arena_rc = ctx.scalar_arena();
        let mut arena = arena_rc.borrow_mut();

        // A retained right row in RightAnti can only be removed by an
        // actual match. On the admitted sides, filtering changes which pairs
        // reach ON, so preserve the full condition if any part can expose
        // errors or observe the original pair domain.
        if !arena.effects(cond_id).can_share() {
            return Ok(RewriteResult::Unchanged);
        }
        let mut conjuncts = Vec::new();
        scalar_expr::split_conjuncts(&arena, cond_id, &mut conjuncts);
        let mut right_ids = collect_output_ids_opt(&right);
        let mut left_ids = collect_output_ids_opt(&left);
        right_ids.remove(&ColumnId::UNSET);
        left_ids.remove(&ColumnId::UNSET);

        let mut keep_in_condition = Vec::new();
        let mut push_to_right = Vec::new();

        for conj in conjuncts {
            let is_right_only =
                classify_right_only_by_column_ids(conj, &left_ids, &right_ids, &arena)
                    .unwrap_or(false);

            if is_right_only {
                push_to_right.push(conj);
            } else {
                keep_in_condition.push(conj);
            }
        }

        if push_to_right.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        let new_condition = if keep_in_condition.is_empty() {
            None
        } else {
            scalar_expr::combine_conjuncts(&mut arena, keep_in_condition, &ctx.control_view())?
        };
        let Some(pushed_id) =
            scalar_expr::combine_conjuncts(&mut arena, push_to_right, &ctx.control_view())?
        else {
            return Ok(RewriteResult::Unchanged);
        };
        let new_right = OptExpr::new(
            Operator::LogicalFilter(FilterOp {
                predicate: pushed_id,
            }),
            vec![right],
        );
        let mut result = OptExpr::new(
            Operator::LogicalJoin(LogicalJoinOp {
                output_columns: join.output_columns.clone(),
                naa_author: None,
                join_type: join.join_type,
                condition: new_condition,
            }),
            vec![left, new_right],
        );
        result.required_output_columns = required_output_columns;
        Ok(RewriteResult::Changed(result))
    }
}

fn join_payload_after_pattern_gate(expr: &OptExpr) -> &LogicalJoinOp {
    let Operator::LogicalJoin(join) = &expr.op else {
        unreachable!("PushSemiAntiRightOnlyCondition::matches requires Join pattern pre-gate");
    };
    join
}

fn classify_right_only_by_column_ids(
    expr: ScalarId,
    left_ids: &std::collections::HashSet<ColumnId>,
    right_ids: &std::collections::HashSet<ColumnId>,
    arena: &crate::optimizer::scalar::ScalarArena,
) -> Option<bool> {
    let ids = scalar_expr::collect_column_ids_strict(arena, expr)?;
    if ids.is_empty() {
        return Some(false);
    }

    for id in ids {
        match (left_ids.contains(&id), right_ids.contains(&id)) {
            (false, true) => {}
            _ => return Some(false),
        }
    }
    Some(true)
}

#[cfg(test)]
mod tests;
