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

//! Aggregate pushdown collector — phase 1 of the rule.

use crate::column_id::ColumnId;
use crate::common::BinOp;
use crate::optimizer::operator::{LogicalAggregateOp, LogicalJoinOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

use super::context::{AggregatePushDownContext, ColumnRefIdentity, PushPlan, Side};

/// Examine the LogicalAggregateOp for entry-level rejections.
/// Returns Some(ctx) when the aggregate is a candidate to push;
/// returns None when an entry-level filter rejects it.
pub(crate) fn entry_safety_check(
    aggregate: &LogicalAggregateOp,
    arena: &ScalarArena,
) -> Option<AggregatePushDownContext> {
    // Idempotency guard.
    if aggregate.is_split {
        return None;
    }
    // Empty group-by: partial collapses to a single row.
    if aggregate.group_by.is_empty() {
        return None;
    }
    // Per-call filters.
    for spec in &aggregate.aggregates {
        // Distinct is SplitDistinctAgg's domain.
        if spec.distinct || spec.source.has_projected_inputs() {
            return None;
        }
        // Order-sensitive aggregate.
        if !spec.source.order_by().is_empty() {
            return None;
        }
        // These exact overloads have the corresponding pushdown/merge rewrite.
        let binding = spec.source.binding();
        use novarocks_functions::AggregateSemantics::*;
        if !matches!(binding.aggregate_semantics(), Some(Sum | Min | Max | Count)) {
            return None;
        }
        // COUNT(*) has no args.
        if binding.aggregate_semantics() == Some(Count) && spec.source.arguments().is_empty() {
            return None;
        }
        // Args must be bare ColumnRefs.
        for arg_id in spec.source.arguments() {
            if !matches!(arena.node(*arg_id), ScalarNode::ColumnRef(_)) {
                return None;
            }
            if !arena
                .effects(*arg_id)
                .expression
                .permits_earlier_evaluation()
            {
                return None;
            }
        }
    }

    Some(AggregatePushDownContext {
        original_groupby: aggregate.group_by.clone(),
        original_aggregates: aggregate.aggregates.clone(),
        required_column_refs: collect_required_column_refs(aggregate, arena),
    })
}

fn collect_required_column_refs(
    aggregate: &LogicalAggregateOp,
    arena: &ScalarArena,
) -> Vec<ColumnRefIdentity> {
    let mut out = Vec::new();
    for gb_id in &aggregate.group_by {
        if let Some(identity) = column_ref_qualified(arena, *gb_id) {
            out.push(identity);
        }
    }
    for spec in &aggregate.aggregates {
        for arg_id in spec.source.arguments() {
            if let Some(identity) = column_ref_qualified(arena, *arg_id) {
                out.push(identity);
            }
        }
    }
    out.sort();
    out.dedup();
    out
}

/// Top-level collector entry.
#[allow(dead_code)]
pub(crate) fn collect_push_plan(
    aggregate: &LogicalAggregateOp,
    aggregate_input: &OptExpr,
    arena: &ScalarArena,
) -> Option<PushPlan> {
    let ctx = entry_safety_check(aggregate, arena)?;
    let join = match &aggregate_input.op {
        Operator::LogicalJoin(j) => j,
        _ => return None,
    };
    split_at_join(
        join,
        aggregate_input.left(),
        aggregate_input.right(),
        ctx,
        arena,
    )
}

fn split_at_join(
    join: &LogicalJoinOp,
    left: &OptExpr,
    right: &OptExpr,
    ctx: AggregatePushDownContext,
    arena: &ScalarArena,
) -> Option<PushPlan> {
    use crate::common::JoinKind;

    // Step 1: join-shape filter.
    match join.join_type {
        JoinKind::Inner | JoinKind::LeftOuter | JoinKind::RightOuter => {}
        _ => return None,
    }
    let cond_id = join.condition?;
    if !crate::optimizer::cascades_rules::implement::safe_key_operand(arena, cond_id) {
        return None;
    }
    let equi_keys = extract_equi_key_pairs(arena, cond_id);
    if equi_keys.is_empty() {
        return None;
    }

    // Step 2: per-side column visibility.
    let left_qcols = collect_qualified_output_names(left);
    let right_qcols = collect_qualified_output_names(right);

    let side = if ctx
        .required_column_refs
        .iter()
        .all(|c| column_ref_belongs_to_side(c, &left_qcols, &right_qcols))
    {
        Side::Left
    } else if ctx
        .required_column_refs
        .iter()
        .all(|c| column_ref_belongs_to_side(c, &right_qcols, &left_qcols))
    {
        Side::Right
    } else {
        return None;
    };

    // Step 3: outer-join amplifier rejection.
    match (join.join_type, side) {
        (JoinKind::RightOuter, Side::Left) => return None,
        (JoinKind::LeftOuter, Side::Right) => return None,
        _ => {}
    }

    // Step 4: chosen-side subtree MUST be a Scan in v1 (no nested joins,
    // no intermediate Filter/Project on the side).
    let side_subtree = match side {
        Side::Left => left,
        Side::Right => right,
    };
    if !matches!(&side_subtree.op, Operator::LogicalScan(_)) {
        return None;
    }
    // Qualified columns of the chosen side (a bare Scan per Step 4), used to
    // disambiguate equi-keys that share a bare name across sides (`a.k = b.k`).
    let (side_qcols, other_qcols) = match side {
        Side::Left => (&left_qcols, &right_qcols),
        Side::Right => (&right_qcols, &left_qcols),
    };

    // Step 5: partial group-by = original group-by cols on this side
    //         + side-bound equi-keys.
    let partial_groupby: Vec<ScalarId> = ctx
        .original_groupby
        .iter()
        .filter(|gb_id| {
            column_ref_qualified(arena, **gb_id).is_some_and(|identity| {
                column_ref_belongs_to_side(&identity, side_qcols, other_qcols)
            })
        })
        .copied()
        .collect();

    let mut partial_extra_groupby: Vec<ScalarId> = Vec::new();
    for (left_key, right_key) in &equi_keys {
        let candidate_expr = side_bound_equi_key(arena, *left_key, *right_key, side_qcols)?;
        // Check if it's already in partial_groupby by ColumnId, falling back
        // to qualified identity only for synthetic/unset test expressions.
        let already = partial_groupby
            .iter()
            .any(|gb_id| same_column_ref_identity(arena, *gb_id, candidate_expr))
            || partial_extra_groupby
                .iter()
                .any(|gb| same_column_ref_identity(arena, *gb, candidate_expr));
        if !already {
            partial_extra_groupby.push(candidate_expr);
        }
    }

    Some(PushPlan {
        side,
        target_subtree: side_subtree.clone(),
        partial_groupby,
        partial_extra_groupby,
        partial_aggregates: ctx.original_aggregates,
    })
}

fn side_bound_equi_key(
    arena: &ScalarArena,
    left_key: ScalarId,
    right_key: ScalarId,
    side_qcols: &[(Option<String>, String)],
) -> Option<ScalarId> {
    // Disambiguate by QUALIFIED identity (qualifier + name). Bare column names
    // are ambiguous when both join keys share a name (the common `a.k = b.k`
    // case): both would test as "in side" and the key would be dropped. Matching
    // on (qualifier, name) keeps the operand actually bound to the chosen side.
    let left_q = column_ref_qualified(arena, left_key)?;
    let right_q = column_ref_qualified(arena, right_key)?;
    let left_in_side = side_qcols.contains(&left_q);
    let right_in_side = side_qcols.contains(&right_q);
    match (left_in_side, right_in_side) {
        (true, false) => Some(left_key),
        (false, true) => Some(right_key),
        _ => None,
    }
}

fn column_ref_qualified(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnRefIdentity> {
    let ScalarNode::ColumnRef(column_id) = arena.node(expr) else {
        return None;
    };
    let Some(display) = arena.column_display(*column_id) else {
        return Some((None, format!("col{}", column_id.0)));
    };
    Some((display.qualifier.clone(), display.column.clone()))
}

fn same_column_ref_identity(arena: &ScalarArena, a: ScalarId, b: ScalarId) -> bool {
    match (arena.node(a), arena.node(b)) {
        (ScalarNode::ColumnRef(a_id), ScalarNode::ColumnRef(b_id)) => {
            if *a_id != ColumnId::UNSET && *b_id != ColumnId::UNSET {
                a_id == b_id
            } else {
                column_ref_qualified(arena, a) == column_ref_qualified(arena, b)
            }
        }
        _ => false,
    }
}

fn column_ref_belongs_to_side(
    column_ref: &ColumnRefIdentity,
    side_qcols: &[ColumnRefIdentity],
    other_qcols: &[ColumnRefIdentity],
) -> bool {
    match &column_ref.0 {
        Some(_) => side_qcols.contains(column_ref),
        None => side_qcols.contains(column_ref) && !other_qcols.contains(column_ref),
    }
}

/// Qualified output column identities `(qualifier, name)` for a plan subtree.
/// Scans contribute their alias (or table name) as the qualifier so equi-join
/// keys that share a bare name across sides can be told apart.
fn collect_qualified_output_names(plan: &OptExpr) -> Vec<(Option<String>, String)> {
    match &plan.op {
        Operator::LogicalScan(s) => {
            // Each column is acceptable unqualified, by alias, and by table
            // name — the equi-key operand may be written any of these ways. A
            // `Some(qualifier)` operand only matches the side whose alias/table
            // equals it, so `a.k` vs `b.k` are told apart; a bare operand
            // matches by name via the unqualified entry.
            let mut out = Vec::new();
            for c in &s.columns {
                let name = c.name.clone();
                out.push((None, name.clone()));
                if let Some(alias) = &s.alias {
                    out.push((Some(alias.clone()), name.clone()));
                }
                out.push((Some(s.table.name.clone()), name));
            }
            out
        }
        Operator::LogicalFilter(_) => collect_qualified_output_names(plan.unary_input()),
        Operator::LogicalProject(p) => p
            .items
            .iter()
            .map(|i| (None, i.output_name.clone()))
            .collect(),
        Operator::LogicalJoin(_) => {
            let mut l = collect_qualified_output_names(plan.left());
            l.extend(collect_qualified_output_names(plan.right()));
            l
        }
        Operator::LogicalAggregate(a) => a
            .output_columns
            .iter()
            .map(|c| (None, c.name.clone()))
            .collect(),
        _ => Vec::new(),
    }
}

fn extract_equi_key_pairs(arena: &ScalarArena, cond: ScalarId) -> Vec<(ScalarId, ScalarId)> {
    let mut out = Vec::new();
    walk_and_collect_equi(arena, cond, &mut out);
    out
}

fn walk_and_collect_equi(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<(ScalarId, ScalarId)>) {
    if let Some((BinOp::Eq, [left, right])) =
        crate::common::binary_operator::scalar_comparison(arena, expr)
    {
        if [left, right].into_iter().all(|operand| {
            matches!(arena.node(operand), ScalarNode::ColumnRef(_))
                && crate::common::binary_operator::permits_equality_substitution(
                    arena.value_type(operand),
                )
        }) {
            out.push((left, right));
        }
        return;
    }
    match arena.node(expr) {
        ScalarNode::Nested(inner) => walk_and_collect_equi(arena, *inner, out),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => {
            walk_and_collect_equi(arena, *left, out);
            walk_and_collect_equi(arena, *right, out);
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests;
