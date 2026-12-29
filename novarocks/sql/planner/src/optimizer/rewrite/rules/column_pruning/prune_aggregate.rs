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

//! PruneAggregateColumns — Phase 2 rule for Aggregate nodes.
//!
//! Public `LogicalAggregateOp.output_columns` may be a subset of the internal
//! `AggregateOutputLayout`.  This rule prunes parent-visible outputs and
//! aggregate calls by ColumnId while preserving the group-key layout needed by
//! physical property derivation and codegen. A key that the other keys
//! determine leaves the layout with its last reader.

use crate::compiler::SqlCompileError;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

pub(crate) struct PruneAggregateColumns;

impl LogicalRewriteRule for PruneAggregateColumns {
    fn name(&self) -> &'static str {
        "PruneAggregateColumns"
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
        _ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            children,
            required_output_columns,
        } = expr;
        let Operator::LogicalAggregate(mut node) = op else {
            unreachable!()
        };

        let Some(needed) = required_output_columns.clone() else {
            return Ok(RewriteResult::Unchanged);
        };
        let needed = node.effective_required_outputs(&needed);

        node.output_layout
            .validate_aggregate_calls(&node.aggregates, node.state_inputs.len())
            .map_err(|err| format!("PruneAggregateColumns {err}"))
            .map_err(SqlCompileError::Compilation)?;

        let original_output_ids = node
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        let original_aggregate_ids = node
            .aggregates
            .iter()
            .map(|aggregate| aggregate.output_column_id)
            .collect::<Vec<_>>();

        node.output_columns
            .retain(|column| needed.contains(&column.column_id));

        let original_key_count = node.group_by.len();
        let (group_by, group_key_columns) = std::mem::take(&mut node.group_by)
            .into_iter()
            .zip(std::mem::take(&mut node.output_layout.group_key_columns))
            .filter(|(_, column)| node.output_layout.keeps_key(column.column_id, &needed))
            .unzip();
        node.group_by = group_by;
        node.output_layout.group_key_columns = group_key_columns;

        let mut retained_aggregates = Vec::new();
        let mut retained_state_inputs = Vec::new();
        let mut retained_aggregate_columns = Vec::new();
        for ((aggregate, state_inputs), layout_column) in node
            .aggregates
            .into_iter()
            .zip(node.state_inputs)
            .zip(node.output_layout.aggregate_columns)
        {
            if aggregate.output_column_id != layout_column.column_id {
                return Err(SqlCompileError::Compilation(format!(
                    "aggregate output layout mismatch: spec id {} != layout id {}",
                    aggregate.output_column_id.0, layout_column.column_id.0
                )));
            }
            if needed.contains(&aggregate.output_column_id) {
                retained_aggregate_columns.push(layout_column);
                retained_state_inputs.push(state_inputs);
                retained_aggregates.push(aggregate);
            }
        }

        node.aggregates = retained_aggregates;
        node.state_inputs = retained_state_inputs;
        node.output_layout.aggregate_columns = retained_aggregate_columns;

        if node.output_columns.is_empty() {
            let fallback = node
                .output_layout
                .group_key_columns
                .iter()
                .chain(node.output_layout.aggregate_columns.iter())
                .find(|column| needed.contains(&column.column_id))
                .or_else(|| node.output_layout.group_key_columns.first())
                .or_else(|| node.output_layout.aggregate_columns.first())
                .ok_or_else(|| {
                    "AggregateOutputLayout must expose at least one fallback output".to_string()
                })
                .map_err(SqlCompileError::Compilation)?
                .clone();
            node.output_columns.push(fallback);
        }

        let pruned_output_ids = node
            .output_columns
            .iter()
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        let pruned_aggregate_ids = node
            .aggregates
            .iter()
            .map(|aggregate| aggregate.output_column_id)
            .collect::<Vec<_>>();

        if pruned_output_ids == original_output_ids
            && pruned_aggregate_ids == original_aggregate_ids
            && node.group_by.len() == original_key_count
        {
            return Ok(RewriteResult::Unchanged);
        }

        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalAggregate(node),
            children,
            required_output_columns,
        }))
    }
}

#[cfg(test)]
mod tests;
