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

//! PruneCTEConsumeColumns trims logical CTE consume outputs while preserving
//! each consumer output column's mapped producer column id.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

pub(crate) struct PruneCTEConsumeColumns;

impl LogicalRewriteRule for PruneCTEConsumeColumns {
    fn name(&self) -> &'static str {
        "PruneCTEConsumeColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::CTEConsume,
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
        let Operator::LogicalCTEConsume(mut node) = op else {
            unreachable!();
        };
        node.validate_mapping()
            .map_err(SqlCompileError::Compilation)?;
        let Some(needed) = required_output_columns.as_ref() else {
            return Ok(RewriteResult::Unchanged);
        };

        let original_len = node.output_columns.len();
        let original_pairs = node
            .output_columns
            .into_iter()
            .zip(node.producer_column_ids)
            .collect::<Vec<_>>();
        let mut kept = original_pairs
            .iter()
            .filter(|(output, _)| needed.contains(&output.column_id))
            .cloned()
            .collect::<Vec<_>>();
        if kept.is_empty() {
            let Some(first) = original_pairs.first().cloned() else {
                return Err(SqlCompileError::Compilation(format!(
                    "CTEConsume has no output columns for cte_id={}",
                    node.cte_id
                )));
            };
            kept.push(first);
        }
        if kept.len() == original_len {
            return Ok(RewriteResult::Unchanged);
        }

        let (output_columns, producer_column_ids): (Vec<_>, Vec<_>) = kept.into_iter().unzip();
        node.output_columns = output_columns;
        node.producer_column_ids = producer_column_ids;

        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalCTEConsume(node),
            children,
            required_output_columns,
        }))
    }
}

#[cfg(test)]
mod tests;
