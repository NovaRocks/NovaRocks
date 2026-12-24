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

//! Join connected inputs before taking a product the query does not need.
//!
//! `(a CROSS JOIN b) JOIN c ON a.k = c.k` pairs every row of `a` with every row
//! of `b` first. The rule expands a whole run of inner joins, including its
//! products, and joins each connected component on its own. Trino 484 does the
//! same in `EliminateCrossJoins`, except that it starts the next component by
//! joining that component's first input to the finished ones.

use std::collections::BTreeSet;
use std::ops::Range;

use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::join_graph::{JoinGraph, JoinLink, conditions_can_move, join_link};
use crate::optimizer::operator::{LogicalJoinOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::options::JoinReorderingStrategy;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::{LogicalRewriteRule, RewriteTraversal};
use crate::optimizer::rewrite::rules::predicate_pushdown::row_guarantee::{
    guaranteed_column_equalities, subtree_guarantees_predicate,
};
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId};
use crate::optimizer::scalar_expr;
use novarocks_scalar_types::PureCompileControl;

pub(crate) struct EliminateCrossJoins;

impl LogicalRewriteRule for EliminateCrossJoins {
    fn name(&self) -> &'static str {
        "EliminateCrossJoins"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    // The largest run decides the order of all its inputs. Rewriting an inner
    // part first would change what "first written" means for the whole.
    fn traversal(&self) -> RewriteTraversal {
        RewriteTraversal::TopDown
    }

    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        ctx.session_settings()
            .join_reordering_strategy
            .unwrap_or_default()
            != JoinReorderingStrategy::None
            && matches!(
                &expr.op,
                Operator::LogicalFilter(_) | Operator::LogicalJoin(_)
            )
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        let control = ctx.control_view();
        let mut run = JoinRun::default();
        run.collect(&arena, &expr, &control)?;
        if run.inputs.len() < 3 || run.products.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        let columns: Vec<_> = run
            .inputs
            .iter()
            .map(|input| collect_output_ids_opt(input))
            .collect();
        let Some(mut graph) = JoinGraph::new(&arena, &columns, &run.terms, &control)? else {
            return Ok(RewriteResult::Unchanged);
        };
        let components = graph.components();
        if !run
            .products
            .iter()
            .any(|[left, right]| splits(&components, left) || splits(&components, right))
        {
            return Ok(RewriteResult::Unchanged);
        }
        let mut plan = rebuild(ctx, &mut arena, &run, &mut graph, &components, &control)?;
        plan.required_output_columns = expr.required_output_columns;
        Ok(RewriteResult::Changed(plan))
    }
}

/// Whether the range holds some, but not all, inputs of a component.
fn splits(components: &[Vec<usize>], range: &Range<usize>) -> bool {
    components.iter().any(|component| {
        let inside = component.iter().filter(|i| range.contains(i)).count();
        inside != 0 && inside != component.len()
    })
}

/// A run of inner joins and the filters directly above them, flattened.
#[derive(Default)]
struct JoinRun<'a> {
    /// In written order, so the inputs below any join are contiguous.
    inputs: Vec<&'a OptExpr>,
    terms: Vec<ScalarId>,
    /// Both sides of every join written without a usable key.
    products: Vec<[Range<usize>; 2]>,
}

impl<'a> JoinRun<'a> {
    fn collect(
        &mut self,
        arena: &ScalarArena,
        expr: &'a OptExpr,
        control: &dyn PureCompileControl,
    ) -> Result<(), SqlCompileError> {
        let Some(link) = expandable(arena, expr, control)? else {
            self.inputs.push(expr);
            return Ok(());
        };
        match &expr.op {
            Operator::LogicalFilter(filter) => {
                self.collect(arena, expr.unary_input(), control)?;
                scalar_expr::split_conjuncts(arena, filter.predicate, &mut self.terms);
            }
            Operator::LogicalJoin(join) => {
                let start = self.inputs.len();
                self.collect(arena, expr.left(), control)?;
                let middle = self.inputs.len();
                self.collect(arena, expr.right(), control)?;
                if link == JoinLink::None {
                    self.products
                        .push([start..middle, middle..self.inputs.len()]);
                }
                if let Some(condition) = join.condition {
                    scalar_expr::split_conjuncts(arena, condition, &mut self.terms);
                }
            }
            _ => unreachable!("only filters and joins expand"),
        }
        Ok(())
    }
}

/// `None` keeps the whole subtree as one input.
fn expandable(
    arena: &ScalarArena,
    expr: &OptExpr,
    control: &dyn PureCompileControl,
) -> Result<Option<JoinLink>, SqlCompileError> {
    let mut terms = Vec::new();
    match &expr.op {
        Operator::LogicalFilter(filter) => {
            scalar_expr::split_conjuncts(arena, filter.predicate, &mut terms);
            if !conditions_can_move(arena, &terms) {
                return Ok(None);
            }
            expandable(arena, expr.unary_input(), control)
        }
        Operator::LogicalJoin(join)
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
        {
            if let Some(condition) = join.condition {
                scalar_expr::split_conjuncts(arena, condition, &mut terms);
            }
            if !conditions_can_move(arena, &terms) {
                return Ok(None);
            }
            let [left, right] = [expr.left(), expr.right()].map(collect_output_ids_opt);
            let link = join_link(arena, &terms, &left, &right, control)?;
            // Above the run this equality could no longer drive a hash join.
            Ok((link != JoinLink::FallibleKey).then_some(link))
        }
        _ => Ok(None),
    }
}

fn rebuild(
    ctx: &RewriteContext,
    arena: &mut ScalarArena,
    run: &JoinRun<'_>,
    graph: &mut JoinGraph,
    components: &[Vec<usize>],
    control: &dyn PureCompileControl,
) -> Result<OptExpr, SqlCompileError> {
    let catalog = ctx.function_catalog();
    let mut joined: Option<(OptExpr, BTreeSet<usize>)> = None;
    for component in components {
        let mut part: Option<(OptExpr, BTreeSet<usize>)> = None;
        for &position in component {
            let input = run.inputs[position];
            let guaranteed = guaranteed_column_equalities(arena, input);
            let mut missing = Vec::new();
            for term in graph.input_conditions(catalog, arena, position, &guaranteed, control)? {
                if !subtree_guarantees_predicate(arena, input, term, control)? {
                    missing.push(term);
                }
            }
            let input = wrap_remaining_filter_opt_scalar(input.clone(), missing, arena, control)?;
            let next = (input, BTreeSet::from([position]));
            part = Some(match part {
                None => next,
                Some(part) => join(ctx, arena, graph, part, next, control)?,
            });
        }
        let part = part.expect("a component has an input");
        joined = Some(match joined {
            None => part,
            Some(joined) => join(ctx, arena, graph, joined, part, control)?,
        });
    }
    let (plan, _) = joined.expect("a run has inputs");
    wrap_remaining_filter_opt_scalar(plan, graph.top().to_vec(), arena, control)
}

fn join(
    ctx: &RewriteContext,
    arena: &mut ScalarArena,
    graph: &mut JoinGraph,
    (left, mut inputs): (OptExpr, BTreeSet<usize>),
    (right, added): (OptExpr, BTreeSet<usize>),
    control: &dyn PureCompileControl,
) -> Result<(OptExpr, BTreeSet<usize>), SqlCompileError> {
    let terms = graph.split_conditions(ctx.function_catalog(), arena, &inputs, &added, control)?;
    let condition = scalar_expr::combine_conjuncts(arena, terms, control)?;
    inputs.extend(added);
    let op = Operator::LogicalJoin(LogicalJoinOp {
        naa_author: None,
        join_type: if condition.is_some() {
            JoinKind::Inner
        } else {
            JoinKind::Cross
        },
        condition,
    });
    Ok((OptExpr::new(op, vec![left, right]), inputs))
}

#[cfg(test)]
mod tests;
