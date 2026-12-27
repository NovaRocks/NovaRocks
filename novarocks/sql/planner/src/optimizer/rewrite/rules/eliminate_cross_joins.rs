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
//!
//! The run continues below a projection. The columns it computes move to the
//! inputs they read.

use std::collections::{BTreeSet, HashSet};
use std::ops::Range;

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::join_graph::{JoinGraph, JoinLink, conditions_can_move, join_link};
use crate::optimizer::join_projection::{
    InputStep, Layer, Levels, Renames, cross, input_steps, split_layers,
};
use crate::optimizer::operator::{LogicalJoinOp, Operator, ProjectOp, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::options::JoinReorderingStrategy;
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::{LogicalRewriteRule, RewriteTraversal};
use crate::optimizer::rewrite::rules::predicate_pushdown::row_guarantee::{
    guaranteed_column_equalities, subtree_guarantees_predicate,
};
use crate::optimizer::rewrite::rules::subquery::opt_output_columns;
use crate::optimizer::rewrite::rules::utils::{
    collect_output_ids_opt, wrap_remaining_filter_opt_scalar,
};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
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
        run.collect(&arena, &expr, Vec::new(), false, &control)?;
        if run.inputs.len() < 3 || run.products.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        run.restore(&mut arena, &control)?;
        let columns: Vec<_> = run.inputs.iter().map(RunInput::columns).collect();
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
        let plan = rebuild(ctx, &mut arena, &run, &mut graph, &components, &control)?;
        let mut plan = with_columns_of(&expr, plan, &run.renames, &mut arena, &control)?;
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

/// A run of inner joins with the filters and projections between them,
/// flattened.
#[derive(Default)]
struct JoinRun<'a> {
    /// In written order, so the inputs below any join are contiguous.
    inputs: Vec<RunInput<'a>>,
    terms: Vec<ScalarId>,
    /// Both sides of every join written without a usable key.
    products: Vec<[Range<usize>; 2]>,
    renames: Renames,
}

struct RunInput<'a> {
    expr: &'a OptExpr,
    /// Columns that projections above it compute from it, bottom-up.
    layers: Vec<Layer>,
}

impl RunInput<'_> {
    fn columns(&self) -> HashSet<ColumnId> {
        let mut columns = collect_output_ids_opt(self.expr);
        let computed = self.layers.iter().flatten();
        columns.extend(computed.map(|item| item.output_column_id));
        columns
    }
}

/// A join and the terms at it and directly above it.
struct Expanded<'a> {
    left: &'a OptExpr,
    right: &'a OptExpr,
    layers: [Vec<Layer>; 2],
    terms: Vec<ScalarId>,
    link: JoinLink,
}

impl<'a> JoinRun<'a> {
    /// `layers` are computed above the expression.
    fn collect(
        &mut self,
        arena: &ScalarArena,
        expr: &'a OptExpr,
        layers: Vec<Layer>,
        below_join: bool,
        control: &dyn PureCompileControl,
    ) -> Result<(), SqlCompileError> {
        let renames = self.renames.len();
        let Some(expanded) = self.expand(arena, expr, &layers, below_join, control)? else {
            self.renames.truncate(renames);
            self.inputs.push(RunInput { expr, layers });
            return Ok(());
        };
        let [left, right] = expanded.layers;
        let start = self.inputs.len();
        self.collect(arena, expanded.left, left, true, control)?;
        let middle = self.inputs.len();
        self.collect(arena, expanded.right, right, true, control)?;
        if expanded.link == JoinLink::None {
            self.products
                .push([start..middle, middle..self.inputs.len()]);
        }
        self.terms.extend(expanded.terms);
        Ok(())
    }

    /// `None` keeps the whole subtree as one input.
    fn expand(
        &mut self,
        arena: &ScalarArena,
        mut expr: &'a OptExpr,
        layers: &[Layer],
        below_join: bool,
        control: &dyn PureCompileControl,
    ) -> Result<Option<Expanded<'a>>, SqlCompileError> {
        // From the top down to a join.
        let mut filters = Vec::new();
        let mut chain = Vec::new();
        let join = loop {
            match &expr.op {
                Operator::LogicalFilter(filter) => filters.push(filter.predicate),
                Operator::LogicalProject(project) if below_join => {
                    let below = collect_output_ids_opt(expr.unary_input());
                    let Some(crossing) = cross(arena, &project.items, &below) else {
                        return Ok(None);
                    };
                    self.renames.add(&crossing);
                    if !crossing.computed.is_empty() {
                        chain.push(crossing.computed);
                    }
                }
                Operator::LogicalJoin(join)
                    if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross) =>
                {
                    break join;
                }
                _ => return Ok(None),
            }
            expr = expr.unary_input();
        };
        let mut terms = Vec::new();
        if let Some(condition) = join.condition {
            scalar_expr::split_conjuncts(arena, condition, &mut terms);
        }
        let (left, right) = (expr.left(), expr.right());
        let columns = [left, right].map(collect_output_ids_opt);
        let link = join_link(arena, &terms, &columns[0], &columns[1], control)?;
        // Above the run this equality could no longer drive a hash join.
        if link == JoinLink::FallibleKey {
            return Ok(None);
        }
        for &filter in filters.iter().rev() {
            scalar_expr::split_conjuncts(arena, filter, &mut terms);
        }
        if !conditions_can_move(arena, &terms) {
            return Ok(None);
        }
        let layers: Vec<_> = chain
            .into_iter()
            .rev()
            .chain(layers.iter().cloned())
            .collect();
        let Some(layers) = split_layers(arena, layers, &self.renames, &columns[0], &columns[1])
        else {
            return Ok(None);
        };
        Ok(Some(Expanded {
            left,
            right,
            layers,
            terms,
            link,
        }))
    }

    /// Let every expression read the columns below the crossed projections.
    fn restore(
        &mut self,
        arena: &mut ScalarArena,
        control: &dyn PureCompileControl,
    ) -> Result<(), SqlCompileError> {
        let layers = self.inputs.iter_mut().flat_map(|input| &mut input.layers);
        let computed = layers.flatten().map(|item| &mut item.expr);
        for expr in computed.chain(&mut self.terms) {
            *expr = self.renames.restore(arena, *expr, control)?;
        }
        Ok(())
    }
}

/// Bring back the columns of `written` that `plan` only has under another id.
/// Column pruning runs later, so additional columns do no harm.
fn with_columns_of(
    written: &OptExpr,
    plan: OptExpr,
    renames: &Renames,
    arena: &mut ScalarArena,
    control: &dyn PureCompileControl,
) -> Result<OptExpr, SqlCompileError> {
    if collect_output_ids_opt(written).is_subset(&collect_output_ids_opt(&plan)) {
        return Ok(plan);
    }
    let mut items = Vec::new();
    for column in opt_output_columns(written, arena).map_err(SqlCompileError::Compilation)? {
        let base = renames.base(arena, column.column_id);
        items.push(ScalarProjectItem {
            expr: arena.intern_observed(ScalarNode::ColumnRef(base), column.value_type, control)?,
            output_name: column.name,
            output_column_id: column.column_id,
            expr_display: None,
        });
    }
    Ok(project(items, plan))
}

fn project(items: Vec<ScalarProjectItem>, input: OptExpr) -> OptExpr {
    let op = Operator::LogicalProject(ProjectOp {
        items,
        output_qualifier: None,
    });
    OptExpr::new(op, vec![input])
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
            let RunInput {
                expr: input,
                layers,
            } = &run.inputs[position];
            let levels = Levels::new(layers);
            let guaranteed = guaranteed_column_equalities(arena, input);
            let mut missing = Vec::new();
            for term in graph.input_conditions(
                catalog,
                arena,
                position,
                &guaranteed,
                |c| levels.of(c),
                control,
            )? {
                if !subtree_guarantees_predicate(arena, input, term, control)? {
                    missing.push(term);
                }
            }
            let mut input = (*input).clone();
            if layers.is_empty() {
                input = wrap_remaining_filter_opt_scalar(input, missing, arena, control)?;
            } else {
                let columns =
                    opt_output_columns(&input, arena).map_err(SqlCompileError::Compilation)?;
                let every = run.inputs[position].columns();
                for step in input_steps(arena, columns, layers.clone(), missing, &every, control)? {
                    input = match step {
                        InputStep::Filter(terms) => {
                            wrap_remaining_filter_opt_scalar(input, terms, arena, control)?
                        }
                        InputStep::Project(items) => project(items, input),
                    };
                }
            }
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
        output_columns: None,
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
