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

//! PruneCTEProduceColumns trims logical CTE produce outputs in producer
//! ColumnId space.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::collect_output_ids_ordered_opt;

pub(crate) struct PruneCTEProduceColumns;

impl LogicalRewriteRule for PruneCTEProduceColumns {
    fn name(&self) -> &'static str {
        "PruneCTEProduceColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::CTEProduce,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        expr: OptExpr,
        _ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            children,
            required_output_columns,
        } = expr;
        let Operator::LogicalCTEProduce(mut node) = op else {
            unreachable!();
        };
        let Some(needed) = required_output_columns.as_ref() else {
            return Ok(RewriteResult::Unchanged);
        };

        let original_output_columns = node.output_columns;
        let original_len = original_output_columns.len();
        let mut output_columns = original_output_columns
            .iter()
            .filter(|column| needed.contains(&column.column_id))
            .cloned()
            .collect::<Vec<_>>();
        if output_columns.is_empty()
            && let Some(first) = original_output_columns.first().cloned()
        {
            output_columns.push(first);
        }
        if output_columns.len() == original_len {
            return Ok(RewriteResult::Unchanged);
        }
        let desired_output_ids = output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        let child_output_ids = children
            .first()
            .map(collect_output_ids_ordered_opt)
            .unwrap_or_default();
        if child_output_ids != desired_output_ids {
            return Ok(RewriteResult::Unchanged);
        }

        node.output_columns = output_columns;

        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalCTEProduce(node),
            children,
            required_output_columns,
        }))
    }
}

#[cfg(test)]
mod tests;
