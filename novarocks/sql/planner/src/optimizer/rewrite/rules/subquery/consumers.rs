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

//! Choose comparison semantics at the last point where all consumers are
//! visible. Optional rules must never be able to change NaN membership.
use super::super::{
    column_pruning, fold_constant, predicate_pushdown, utils::wrap_remaining_filter_opt_scalar,
};
use super::scalar_utils as scalar;
use crate::column_id::ColumnId;
use crate::common::{JoinKind, binary_operator::scalar_operands};
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{Operator, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::rewrite::{
    context::RewriteContext, required_columns::tag_required_columns, tree::rewrite_with_rule,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode, intern_scalar_operator};
use crate::optimizer::scalar_expr;
use arrow::datatypes::DataType;
use novarocks_scalar_types::{FunctionValueType, KeyRelation, OperatorFunction};

#[recursive::recursive]
fn contains_mark(plan: &OptExpr) -> bool {
    matches!(&plan.op,Operator::LogicalJoin(join) if matches!(join.join_type,JoinKind::LeftMark {..}))
        || plan.children.iter().any(contains_mark)
}

// Design: ADR-0473 (docs/adr/ADR-0473-plan-subqueries-at-their-consuming-relation.md)
pub(crate) fn resolve_consumers(
    mut plan: OptExpr,
    ctx: &mut RewriteContext,
) -> Result<OptExpr, SqlCompileError> {
    if !contains_mark(&plan) {
        return Ok(plan);
    }
    // A discarded, unmasked aggregate cannot veto a filter on every
    // remaining aggregate. Compute demand before optional pruning.
    let arena = ctx.scalar_arena();
    plan = tag_required_columns(plan, &arena.borrow(), None);
    plan = rewrite_with_rule(
        plan,
        &column_pruning::prune_project::PruneProjectColumns,
        ctx,
    )?
    .0;
    plan = rewrite_with_rule(
        plan,
        &column_pruning::prune_aggregate::PruneAggregateColumns,
        ctx,
    )?
    .0;
    plan = masks(plan, &mut arena.borrow_mut(), ctx)?;
    plan = rewrite_with_rule(plan, &fold_constant::FoldConstant, ctx)?.0;
    // Every iteration consumes a mark or moves a filter down the tree.
    loop {
        let (next, moved) = rewrite_with_rule(
            plan,
            &predicate_pushdown::push_through_project::PushDownPredicateProject,
            ctx,
        )?;
        let (next, grouped) = rewrite_with_rule(
            next,
            &predicate_pushdown::push_to_aggregate::PushDownPredicateAggregate,
            ctx,
        )?;
        // A later mark can separate an earlier mark from the same
        // conjunctive filter. Move only safe terms across these joins.
        let (next, crossed) = rewrite_with_rule(next, &ThroughMark, ctx)?;
        let mut changed = false;
        let next = tag_required_columns(next, &arena.borrow(), None);
        plan = consume(next, &mut arena.borrow_mut(), ctx, &mut changed)?;
        if !changed && !moved && !grouped && !crossed {
            break;
        }
    }
    Ok(plan)
}

/// Aggregate inputs already materialize each FILTER once, including the
/// presence test for null-extended rows. Reuse its projected boolean here.
#[recursive::recursive]
fn masks(
    mut plan: OptExpr,
    arena: &mut ScalarArena,
    ctx: &RewriteContext,
) -> Result<OptExpr, SqlCompileError> {
    plan.required_output_columns = None;
    plan.children = plan
        .children
        .into_iter()
        .map(|child| masks(child, arena, ctx))
        .collect::<Result<_, _>>()?;
    let Operator::LogicalAggregate(op) = &plan.op else {
        return Ok(plan);
    };
    if !op.group_by.is_empty() || op.aggregates.is_empty() {
        return Ok(plan);
    }
    let Some(ids) = op
        .aggregates
        .iter()
        .map(|agg| agg.source.filter_input())
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(plan);
    };
    let input = plan.children.remove(0);
    let columns = scalar::opt_output_columns(&input, arena)?;
    let mut masks = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for id in ids {
        // Per-call projections can have different names for the same
        // already evaluated mark. Its OR with itself is the mark.
        if let Operator::LogicalProject(project) = &input.op
            && let Some(item) = project
                .items
                .iter()
                .find(|item| item.output_column_id == id)
            && let Some(source) = scalar_expr::column_id(arena, item.expr)
            && !seen.insert(source)
        {
            continue;
        }
        let column = columns
            .iter()
            .find(|field| field.column_id == id)
            .ok_or("aggregate mask is absent from its input")?;
        masks.push(scalar::column_ref(arena, column, &ctx.control_view())?);
    }
    let predicate = scalar_expr::combine_disjuncts(arena, masks, &ctx.control_view())?
        .ok_or("missing aggregate masks")?;
    plan.children.push(scalar::filter(input, predicate));
    Ok(plan)
}

fn bare(
    arena: &ScalarArena,
    mut root: ScalarId,
    mark: ColumnId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<bool>, SqlCompileError> {
    let mut positive = true;
    loop {
        match arena.node(root) {
            ScalarNode::Nested(child) => root = *child,
            ScalarNode::ColumnRef(id) if *id == mark => return Ok(Some(positive)),
            // FALSE preserves all three truth values of its sibling. A
            // genuine disjunction still consumes the mark as a value.
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::Or,
                left,
                right,
            } => {
                root = if scalar_expr::boolean_literal_value(arena, *left, control)? == Some(false)
                {
                    *right
                } else if scalar_expr::boolean_literal_value(arena, *right, control)? == Some(false)
                {
                    *left
                } else {
                    return Ok(None);
                };
            }
            ScalarNode::FunctionCall { binding, args, .. }
                if args.len() == 1
                    && OperatorFunction::from_function_id(&binding.function_id)
                        == Some(OperatorFunction::BooleanNot) =>
            {
                positive = !positive;
                root = args[0];
            }
            _ => return Ok(None),
        }
    }
}

#[recursive::recursive]
fn consume(
    mut plan: OptExpr,
    arena: &mut ScalarArena,
    ctx: &RewriteContext,
    changed: &mut bool,
) -> Result<OptExpr, SqlCompileError> {
    let required = plan.required_output_columns.take();
    plan.children = plan
        .children
        .into_iter()
        .map(|child| consume(child, arena, ctx, changed))
        .collect::<Result<_, _>>()?;
    let Operator::LogicalFilter(filter) = &plan.op else {
        return Ok(plan);
    };
    let Operator::LogicalJoin(join) = &plan.unary_input().op else {
        return Ok(plan);
    };
    let JoinKind::LeftMark { mark, .. } = join.join_type else {
        return Ok(plan);
    };
    // A later semi join must not install a runtime filter below the
    // original JSON probe and hide row errors in its normalization.
    if join.naa_author.as_ref().is_some_and(|a| a.canonical_json) {
        return Ok(plan);
    }
    let mut terms = scalar_expr::conjuncts(arena, filter.predicate);
    let control = ctx.control_view();
    let mut consumer = None;
    for (index, &term) in terms.iter().enumerate() {
        if let Some(positive) = bare(arena, term, mark, &control)? {
            consumer = Some((index, positive));
            break;
        }
    }
    let Some((index, positive)) = consumer else {
        return Ok(plan);
    };
    let mut input = plan.children.remove(0);
    let Operator::LogicalJoin(join) = &mut input.op else {
        unreachable!()
    };
    join.output_columns = None;
    join.join_type = match (positive, join.naa_author.take()) {
        (false, Some(author)) => {
            // The original predicate already combines eligibility and
            // the chosen comparison. Without root NULLs it is exactly
            // the blocker. Keep the dedicated index for composite keys.
            let (_, operands) =
                scalar_operands(arena, author.comparison).ok_or("missing member operands")?;
            if operands.iter().all(|&id| {
                let ty = arena.value_type(id);
                !ty.nullable()
                    && crate::optimizer::hash_join_key::hash_join_key_type_is_supported(
                        ty.data_type(),
                    )
            }) {
                JoinKind::LeftAnti
            } else {
                join.naa_author = Some(author);
                JoinKind::NullAwareLeftAnti
            }
        }
        (true, Some(author)) => {
            let (_, operands) =
                scalar_operands(arena, author.comparison).ok_or("missing member operands")?;
            let mut conditions = Vec::new();
            if author.member_relation == KeyRelation::Identical {
                if !author.update_target
                    && ctx.session_settings().rewrite_filtering_semi_join_enabled()
                {
                    conditions.push(intern_scalar_operator(
                        ctx.function_catalog(),
                        arena,
                        OperatorFunction::Equal,
                        operands,
                        ctx.decimal_overflow_policy(),
                        &control,
                    )?);
                } else {
                    for child in operands {
                        conditions.push(arena.intern_observed(
                            ScalarNode::IsNull {
                                child,
                                negated: true,
                            },
                            FunctionValueType::new(DataType::Boolean, false),
                            &control,
                        )?);
                    }
                    conditions.push(author.comparison);
                }
            } else {
                conditions.push(author.comparison);
            }
            conditions.extend(author.eligibility);
            join.condition = scalar_expr::combine_conjuncts(arena, conditions, &control)?;
            JoinKind::LeftSemi
        }
        (true, None) => JoinKind::LeftSemi,
        (false, None) => JoinKind::LeftAnti,
    };
    terms.remove(index);
    *changed = true;
    if required.is_some_and(|ids| !ids.contains(&mark))
        && terms
            .iter()
            .all(|&term| !scalar_expr::collect_column_ids(arena, term).contains(&mark))
    {
        return wrap_remaining_filter_opt_scalar(input, terms, arena, &control);
    }
    let mut outputs = scalar::left_project_items(input.left(), arena, &control)?;
    // Other users, e.g. the original aggregate mask, know the exact value
    // on every surviving row, even when the original mark was nullable.
    outputs.push(ScalarProjectItem {
        expr: scalar::bool_literal(arena, positive, &control)?,
        output_column_id: mark,
        output_name: "__mark".into(),
        expr_display: None,
    });
    wrap_remaining_filter_opt_scalar(
        scalar::simple_project(input, outputs),
        terms,
        arena,
        &control,
    )
}

use crate::optimizer::rewrite::{
    phase::RewritePhase, result::RewriteResult, rule::LogicalRewriteRule,
};

struct ThroughMark;

impl LogicalRewriteRule for ThroughMark {
    fn name(&self) -> &'static str {
        "ThroughMark"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn matches(&self, expr: &OptExpr, _: &RewriteContext) -> bool {
        matches!(expr.op, Operator::LogicalFilter(_))
            && matches!(&expr.unary_input().op, Operator::LogicalJoin(join)
                if matches!(join.join_type, JoinKind::LeftMark { .. }
                    | JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::NullAwareLeftAnti)
                && contains_mark(expr.unary_input().left()))
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        predicate_pushdown::push_to_join::PushDownPredicateJoin.apply(expr, ctx)
    }
}
