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

//! AggregatePushdownRule entry point.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule as RewriteRule;

#[allow(dead_code)]
pub(crate) struct AggregatePushdownRule;

impl RewriteRule for AggregatePushdownRule {
    fn name(&self) -> &'static str {
        "AggregatePushdown"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Aggregate,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        // Extract the aggregate op; return Unchanged if shape doesn't match.
        let agg = match expr.op {
            Operator::LogicalAggregate(ref a) => a.clone(),
            _ => return Ok(RewriteResult::Unchanged),
        };

        let arena_rc = ctx.scalar_arena();
        let stats_input = ctx
            .query_stats_input()
            .cloned()
            .ok_or_else(|| "AggregatePushdown requires OptimizerStatsInput".to_string())
            .map_err(SqlCompileError::Compilation)?;

        // Phase 1: read-only borrow for collection and cost gating.
        let push = {
            let arena = arena_rc.borrow();
            let push = super::collector::collect_push_plan(&agg, expr.unary_input(), &arena);
            if let Some(ref p) = push
                && !super::cost::should_push(p, &arena, &stats_input, &ctx.control_view())?
            {
                return Ok(RewriteResult::Unchanged);
            }
            push
        };
        let Some(push) = push else {
            return Ok(RewriteResult::Unchanged);
        };

        // Phase 2: mutable borrow for rewriting.
        let factory = ctx
            .column_ref_factory()
            .ok_or_else(|| "AggregatePushdown requires ColumnRefFactory".to_string())
            .map_err(SqlCompileError::Compilation)?;
        let mut factory = factory.borrow_mut();
        let mut arena = arena_rc.borrow_mut();

        Ok(RewriteResult::Changed(super::rewriter::rewrite(
            &agg,
            expr.unary_input(),
            push,
            &mut factory,
            &mut arena,
            ctx.function_catalog(),
            &ctx.control_view(),
        )?))
    }
}

#[cfg(test)]
mod tests;
