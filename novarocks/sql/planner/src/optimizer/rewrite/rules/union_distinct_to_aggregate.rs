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
use crate::optimizer::logical_props::make_column_ref_expr;
use crate::optimizer::operator::{AggregateOutputLayout, LogicalAggregateOp, Operator, UnionOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

pub(crate) struct UnionDistinctToAggregate;

impl LogicalRewriteRule for UnionDistinctToAggregate {
    fn name(&self) -> &'static str {
        "UnionDistinctToAggregate"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::LogicalNormalize
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Union,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        matches!(&expr.op, Operator::LogicalUnion(op) if !op.all)
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            children,
            required_output_columns,
        } = expr;
        let Operator::LogicalUnion(union) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if union.all {
            return Ok(RewriteResult::Unchanged);
        }

        let UnionOp {
            all: _,
            output_columns,
            child_output_columns,
        } = union;
        let group_by = {
            let arena = ctx.scalar_arena();
            let mut arena = arena.borrow_mut();
            output_columns
                .iter()
                .map(|column| make_column_ref_expr(&mut arena, column, &ctx.control_view()))
                .collect::<Result<Vec<_>, _>>()?
        };
        let aggregate = LogicalAggregateOp::single(
            group_by,
            vec![],
            AggregateOutputLayout::new(output_columns.clone(), vec![]),
            output_columns.clone(),
        );
        let union_all = OptExpr {
            op: Operator::LogicalUnion(UnionOp {
                all: true,
                output_columns,
                child_output_columns,
            }),
            children,
            required_output_columns: None,
        };

        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalAggregate(aggregate),
            children: vec![union_all],
            required_output_columns,
        }))
    }
}

#[cfg(test)]
mod tests;
