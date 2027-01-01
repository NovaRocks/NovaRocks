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

//! Eliminate a shared DISTINCT input after pruning unused aggregate calls.

use std::collections::{HashMap, HashSet};

use crate::binding::AggregateArgumentSource;
use crate::compiler::SqlCompileError;
use crate::optimizer::logical_props::make_column_ref_expr;
use crate::optimizer::operator::{AggStage, AggregateOutputLayout, LogicalAggregateOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

use super::predicate_pushdown::push_to_aggregate::aggregate_child_is_repeat;
use super::utils::opt_output_columns;

mod binding;
#[cfg(test)]
mod tests;

pub(crate) struct SingleDistinctAggregationToGroupBy;

pub(crate) fn accepts_source<A, O>(source: &AggregateArgumentSource<A, O>) -> bool {
    source.logical_parts().is_some()
        && !source.arguments().is_empty()
        && source.filter().is_none()
        && source.order_by().is_empty()
        && !source.has_projected_inputs()
        && source
            .binding()
            .selected
            .argument_types
            .iter()
            .all(|ty| matches!(ty, novarocks_functions::FunctionArgumentType::Value(_)))
}

fn eligible(agg: &LogicalAggregateOp, child: &OptExpr, arena: &ScalarArena) -> bool {
    agg.stage == AggStage::Single
        && !agg.is_split
        && agg.state_inputs.iter().all(Option::is_none)
        && agg.output_layout.empty_groups.is_empty()
        && !agg.aggregates.is_empty()
        && agg.aggregates.iter().all(|call| call.distinct && accepts_source(&call.source))
        && !aggregate_child_is_repeat(child)
        // JSON grouping captures the entire key tuple in a representative ROW.
        // A finer grouping can change both that value and its type depth.
        && agg.group_by.iter().chain(agg.aggregates.iter().flat_map(|call| call.source.arguments()))
            .all(|&id| !arena.value_type(id).value_type().contains_json_leaf())
}

impl LogicalRewriteRule for SingleDistinctAggregationToGroupBy {
    fn name(&self) -> &'static str {
        "SingleDistinctAggregationToGroupBy"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Aggregate,
            children: vec![Pattern::Leaf],
        }
    }

    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        matches!(&expr.op, Operator::LogicalAggregate(agg) if eligible(agg, expr.unary_input(), &ctx.scalar_arena().borrow()))
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Operator::LogicalAggregate(mut upper) = expr.op else {
            return Ok(RewriteResult::Unchanged);
        };
        let scalars = ctx.scalar_arena();
        let mut arena = scalars.borrow_mut();
        let [child] = expr.children.try_into().expect("aggregate has one input");
        let columns = |values: &[ScalarId]| {
            values
                .iter()
                .map(|&id| match arena.node(id) {
                    ScalarNode::ColumnRef(column) => Some(*column),
                    _ => None,
                })
                .collect::<Option<Vec<_>>>()
        };
        let Some(groups) = columns(&upper.group_by) else {
            return Ok(RewriteResult::Unchanged);
        };
        let Some(args) = upper
            .aggregates
            .iter()
            .map(|call| columns(call.source.arguments()))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(RewriteResult::Unchanged);
        };
        let as_set = |values: &Vec<_>| values.iter().copied().collect::<HashSet<_>>();
        let shared = as_set(&args[0]);
        if args.iter().skip(1).any(|values| as_set(values) != shared) {
            return Ok(RewriteResult::Unchanged);
        }

        let available = opt_output_columns(&child, &arena)
            .map_err(SqlCompileError::Compilation)?
            .into_iter()
            .map(|column| (column.column_id, column))
            .collect::<HashMap<_, _>>();
        let mut keys = Vec::new();
        let mut refs = HashMap::new();
        let mut lower_groups = Vec::new();
        for id in groups.iter().chain(&args[0]) {
            if refs.contains_key(id) {
                continue;
            }
            let column = available.get(id).ok_or_else(|| {
                SqlCompileError::Compilation(format!(
                    "DISTINCT grouping input column {id} is missing"
                ))
            })?;
            let reference = make_column_ref_expr(&mut arena, column, &ctx.control_view())?;
            keys.push(column.clone());
            refs.insert(*id, reference);
            lower_groups.push(reference);
        }

        upper.group_by = groups.iter().map(|id| refs[id]).collect();
        for (call, values) in upper.aggregates.iter_mut().zip(args) {
            let arguments = values.iter().map(|id| refs[id]).collect();
            *call = binding::ordinary_call(call, arguments, &arena, ctx)?;
        }
        let lower = LogicalAggregateOp::single(
            lower_groups,
            Vec::new(),
            AggregateOutputLayout::new(keys.clone(), Vec::new()),
            keys,
        );
        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalAggregate(upper),
            children: vec![OptExpr::new(Operator::LogicalAggregate(lower), vec![child])],
            required_output_columns: expr.required_output_columns,
        }))
    }
}
