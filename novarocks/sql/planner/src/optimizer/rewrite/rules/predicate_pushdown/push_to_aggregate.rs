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

//! PushDownPredicateAggregate — `Filter(Aggregate)` rewrite.
//!
//! Pushes conjuncts whose refs are entirely GROUP BY key columns below
//! the aggregate. Predicates referencing aggregate outputs (computed
//! expressions) remain above. Constant predicates stay above too —
//! legacy does not push them because aggregate pushability requires at
//! least one GROUP-BY-key reference (`!refs.is_empty()` guard, deliberate
//! asymmetry vs. Project/Scan).
//!
//! Mirrors legacy `push_predicates_through_aggregate`. Does not recurse.
//!
//! Migrated to `OptExpr` / `LogicalRewriteRule`.

use crate::compiler::SqlCompileError;
use std::collections::HashMap;

use crate::column_id::ColumnId;
use crate::optimizer::operator::{AggStage, FilterOp, LogicalAggregateOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar::{ScalarArena, ScalarNode};
use crate::optimizer::scalar_expr;

pub(crate) struct PushDownPredicateAggregate;

impl LogicalRewriteRule for PushDownPredicateAggregate {
    fn name(&self) -> &'static str {
        "PushDownPredicateAggregate"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Filter,
            children: vec![Pattern::Op {
                kind: OpKind::Aggregate,
                children: vec![Pattern::MultiLeaf],
            }],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        if expr.children.is_empty() {
            return false;
        }
        let input = expr.unary_input();
        if input.children.is_empty() {
            return false;
        }
        !aggregate_child_is_repeat(input.unary_input())
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            mut children,
            required_output_columns: _,
        } = expr;
        let Operator::LogicalFilter(filter_op) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 1 {
            return Ok(RewriteResult::Unchanged);
        }
        let aggregate_expr = children.remove(0);
        let OptExpr {
            op: agg_op,
            children: agg_children_owned,
            required_output_columns: aggregate_required_output_columns,
        } = aggregate_expr;
        let mut agg_children = agg_children_owned;
        let Operator::LogicalAggregate(agg) = agg_op else {
            return Ok(RewriteResult::Unchanged);
        };
        if agg_children.len() != 1 || agg.stage != AggStage::Single {
            return Ok(RewriteResult::Unchanged);
        }
        let aggregate_input = agg_children.remove(0);

        // ROLLUP/CUBE/GROUPING SETS guard: a Repeat below the aggregate
        // synthesizes subtotal rows where GROUP BY key columns are NULL in the
        // aggregate's *output*. A predicate that holds on the output does NOT
        // hold on the aggregate's input, so pushing it below would drop subtotal
        // rows (wrong results).
        if aggregate_child_is_repeat(&aggregate_input) {
            return Ok(RewriteResult::Unchanged);
        }

        let arena_rc = ctx.scalar_arena();
        let mut arena = arena_rc.borrow_mut();
        // A JSON grouping result publishes one actual input tuple. A
        // predicate over that tuple must be evaluated after it is selected.
        if agg
            .group_by
            .iter()
            .any(|&key| arena.value_type(key).value_type().contains_json_leaf())
        {
            return Ok(RewriteResult::Unchanged);
        }
        if agg.group_by.iter().any(|&key| {
            let effects = arena.effects(key);
            !effects.is_deterministic() || effects.has_internal_assertion
        }) {
            return Ok(RewriteResult::Unchanged);
        }
        for call in &agg.aggregates {
            if let Some(filter) = call.source.filter()
                && !crate::analysis::expr_identity::expression_can_share_evaluation(
                    filter,
                    &ctx.control_view(),
                )?
            {
                return Ok(RewriteResult::Unchanged);
            }
            if call
                .source
                .arguments()
                .iter()
                .chain(call.source.order_by().iter().map(|key| &key.expr))
                .any(|&id| {
                    let effects = arena.effects(id);
                    !effects.is_deterministic() || effects.has_internal_assertion
                })
            {
                return Ok(RewriteResult::Unchanged);
            }
        }

        let group_keys = stable_group_keys(&arena, &agg, &aggregate_input);

        let mut conjuncts = Vec::new();
        scalar_expr::split_conjuncts(&arena, filter_op.predicate, &mut conjuncts);
        let mut pushable = Vec::new();
        let mut remaining = Vec::new();
        let mut blocked = false;
        for conjunct in conjuncts {
            let effects = arena.effects(conjunct);
            let mut uses_group_key = false;
            let matches_input = scalar_expr::all_column_refs_match(&arena, conjunct, |id, ty| {
                uses_group_key = true;
                group_keys.get(&id).is_some_and(|&key_type| key_type == ty)
            });
            // A constant term does not prove which original groups survive.
            if super::can_move_filter(effects, blocked) && matches_input && uses_group_key {
                pushable.push(conjunct);
            } else {
                remaining.push(conjunct);
                blocked = true;
            }
        }

        if pushable.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        let Some(pushed_id) =
            scalar_expr::combine_conjuncts(&mut arena, pushable, &ctx.control_view())?
        else {
            return Ok(RewriteResult::Unchanged);
        };
        let new_child = OptExpr::new(
            Operator::LogicalFilter(FilterOp {
                predicate: pushed_id,
            }),
            vec![aggregate_input],
        );
        let mut new_agg_expr = OptExpr::new(Operator::LogicalAggregate(agg), vec![new_child]);
        new_agg_expr.required_output_columns = aggregate_required_output_columns;

        let result = wrap_remaining_filter_opt_scalar(
            new_agg_expr,
            remaining,
            &mut arena,
            &ctx.control_view(),
        )?;
        Ok(RewriteResult::Changed(result))
    }
}

/// A bare GROUP BY key may be tested on its original input. Require the
/// actual aggregate output occurrence to preserve its identity and complete
/// declaration, including its NULL promise.
pub(super) fn stable_group_keys<'a>(
    arena: &ScalarArena,
    aggregate: &'a LogicalAggregateOp,
    input: &OptExpr,
) -> HashMap<ColumnId, &'a novarocks_scalar_types::FunctionValueType> {
    // An empty group has no input row that a predicate could remove.
    if !aggregate.output_layout.empty_groups.is_empty() {
        return HashMap::new();
    }
    let input_ids = collect_output_ids_opt(input);
    aggregate
        .group_by
        .iter()
        .zip(&aggregate.output_layout.group_key_columns)
        .filter_map(|(&key, output)| match arena.node(key) {
            ScalarNode::ColumnRef(id)
                if *id != ColumnId::UNSET
                    && *id == output.column_id
                    && arena.value_type(key) == &output.value_type
                    && input_ids.contains(id)
                    && !crate::common::group_representative::ambiguous_group_representative(
                        output.value_type.value_type(),
                    ) =>
            {
                Some((*id, &output.value_type))
            }
            _ => None,
        })
        .collect()
}

/// True if the aggregate's input is (or passes through to) a Repeat node —
/// i.e. this is a ROLLUP / CUBE / GROUPING SETS aggregate whose GROUP BY keys
/// can be NULL in its output, so output-level predicates must not be pushed
/// below it.
pub(in crate::optimizer::rewrite::rules) fn aggregate_child_is_repeat(expr: &OptExpr) -> bool {
    match &expr.op {
        Operator::LogicalRepeat(_) => true,
        Operator::LogicalFilter(_) | Operator::LogicalProject(_) => {
            if expr.children.is_empty() {
                false
            } else {
                aggregate_child_is_repeat(expr.unary_input())
            }
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests;
