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
use crate::common::JoinKind;
use crate::optimizer::operator::{FilterOp, LogicalJoinOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::predicate_pushdown::deriver::derive_inner_join_predicates;
use crate::optimizer::rewrite::rules::predicate_pushdown::predicate_group::{
    ElidablePredicates, PredicateGroup, PredicateOrigin,
};
use crate::optimizer::rewrite::rules::utils::collect_output_ids_opt;
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::scalar_expr;

pub(crate) struct JoinPredicateMoveAround;

impl LogicalRewriteRule for JoinPredicateMoveAround {
    fn name(&self) -> &'static str {
        "JoinPredicateMoveAround"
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
        let join = join_payload_after_pattern_gate(expr);
        matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) && join.condition.is_some()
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
        if children.len() != 2 {
            return Ok(RewriteResult::Unchanged);
        }
        if !matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) {
            return Ok(RewriteResult::Unchanged);
        }
        let condition_id = match join.condition {
            Some(id) => id,
            None => return Ok(RewriteResult::Unchanged),
        };

        let arena_rc = ctx.scalar_arena();
        let mut arena = arena_rc.borrow_mut();

        let right = children.remove(1);
        let left = children.remove(0);

        let left_ids = collect_output_ids_opt(&left);
        let right_ids = collect_output_ids_opt(&right);

        let join_groups =
            PredicateGroup::from_predicate(&arena, condition_id, PredicateOrigin::JoinCondition);

        let mut child_groups = Vec::new();
        collect_child_predicate_groups(&left, &mut child_groups, &arena);
        collect_child_predicate_groups(&right, &mut child_groups, &arena);

        let derived = derive_inner_join_predicates(
            ctx.function_catalog(),
            &mut arena,
            &left_ids,
            &right_ids,
            &join_groups,
            &child_groups,
            &ctx.control_view(),
        )?;

        let left_existing = existing_child_predicates(&left, &arena);
        let right_existing = existing_child_predicates(&right, &arena);

        let mut left_fresh = Vec::new();
        let mut right_fresh = Vec::new();

        for group in derived {
            match classify_group_side(&group, &left_ids, &right_ids) {
                Some(ChildSide::Left) if !left_existing.contains(&arena, group.expr) => {
                    left_fresh.push(group.expr);
                }
                Some(ChildSide::Right) if !right_existing.contains(&arena, group.expr) => {
                    right_fresh.push(group.expr);
                }
                _ => {}
            }
        }

        if left_fresh.is_empty() && right_fresh.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        let new_left = if left_fresh.is_empty() {
            left
        } else {
            let predicate =
                scalar_expr::combine_conjuncts(&mut arena, left_fresh, &ctx.control_view())?
                    .expect("non-empty");
            OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![left])
        };
        let new_right = if right_fresh.is_empty() {
            right
        } else {
            let predicate =
                scalar_expr::combine_conjuncts(&mut arena, right_fresh, &ctx.control_view())?
                    .expect("non-empty");
            OptExpr::new(Operator::LogicalFilter(FilterOp { predicate }), vec![right])
        };

        let new_join = OptExpr {
            op: Operator::LogicalJoin(LogicalJoinOp {
                naa_author: None,
                join_type: join.join_type,
                condition: join.condition,
            }),
            children: vec![new_left, new_right],
            required_output_columns,
        };

        Ok(RewriteResult::Changed(new_join))
    }
}

fn join_payload_after_pattern_gate(expr: &OptExpr) -> &LogicalJoinOp {
    let Operator::LogicalJoin(join) = &expr.op else {
        unreachable!("JoinPredicateMoveAround::matches requires Join pattern pre-gate");
    };
    join
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ChildSide {
    Left,
    Right,
}

fn classify_group_side(
    group: &PredicateGroup,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
) -> Option<ChildSide> {
    if group.referenced_ids.is_empty() {
        return None;
    }

    let all_left = group.referenced_ids.iter().all(|id| left_ids.contains(id));
    let all_right = group.referenced_ids.iter().all(|id| right_ids.contains(id));
    match (all_left, all_right) {
        (true, false) => Some(ChildSide::Left),
        (false, true) => Some(ChildSide::Right),
        _ => None,
    }
}

fn collect_child_predicate_groups(
    expr: &OptExpr,
    out: &mut Vec<PredicateGroup>,
    arena: &ScalarArena,
) {
    match &expr.op {
        Operator::LogicalFilter(filter) => {
            out.extend(PredicateGroup::from_predicate(
                arena,
                filter.predicate,
                PredicateOrigin::Filter,
            ));
            if !expr.children.is_empty() {
                collect_child_predicate_groups(expr.unary_input(), out, arena);
            }
        }
        Operator::LogicalScan(scan) => {
            for &pred_id in &scan.predicates {
                out.extend(PredicateGroup::from_predicate(
                    arena,
                    pred_id,
                    PredicateOrigin::Filter,
                ));
            }
        }
        Operator::LogicalProject(_) | Operator::LogicalSort(_) | Operator::LogicalLimit(_) => {
            if !expr.children.is_empty() {
                collect_child_predicate_groups(expr.unary_input(), out, arena);
            }
        }
        Operator::LogicalJoin(join)
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
        {
            if let Some(cond_id) = join.condition {
                out.extend(PredicateGroup::from_predicate(
                    arena,
                    cond_id,
                    PredicateOrigin::JoinCondition,
                ));
            }
            if expr.children.len() >= 2 {
                collect_child_predicate_groups(expr.left(), out, arena);
                collect_child_predicate_groups(expr.right(), out, arena);
            }
        }
        _ => {}
    }
}

fn existing_child_predicates(expr: &OptExpr, arena: &ScalarArena) -> ElidablePredicates {
    let mut keys = ElidablePredicates::default();
    collect_existing_child_predicates(expr, &mut keys, arena);
    keys
}

fn collect_existing_child_predicates(
    expr: &OptExpr,
    out: &mut ElidablePredicates,
    arena: &ScalarArena,
) {
    match &expr.op {
        Operator::LogicalFilter(filter) => {
            collect_top_level_conjunct_keys(arena, filter.predicate, out);
            if !expr.children.is_empty() {
                collect_existing_child_predicates(expr.unary_input(), out, arena);
            }
        }
        Operator::LogicalScan(scan) => {
            for &pred_id in &scan.predicates {
                collect_top_level_conjunct_keys(arena, pred_id, out);
            }
        }
        Operator::LogicalProject(_) | Operator::LogicalSort(_) | Operator::LogicalLimit(_) => {
            if !expr.children.is_empty() {
                collect_existing_child_predicates(expr.unary_input(), out, arena);
            }
        }
        Operator::LogicalJoin(join)
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
        {
            if let Some(cond_id) = join.condition {
                collect_top_level_conjunct_keys(arena, cond_id, out);
            }
            if expr.children.len() >= 2 {
                collect_existing_child_predicates(expr.left(), out, arena);
                collect_existing_child_predicates(expr.right(), out, arena);
            }
        }
        _ => {}
    }
}

fn collect_top_level_conjunct_keys(
    arena: &ScalarArena,
    expr: ScalarId,
    out: &mut ElidablePredicates,
) {
    let mut conjuncts = Vec::new();
    scalar_expr::split_conjuncts(arena, expr, &mut conjuncts);
    for conjunct in conjuncts {
        out.insert(arena, conjunct);
    }
}

#[cfg(test)]
mod tests;
