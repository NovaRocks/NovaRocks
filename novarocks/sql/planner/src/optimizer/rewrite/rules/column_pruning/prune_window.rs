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

//! PruneWindowColumns — Phase 2 rule for Window nodes.
//!
//! Window expressions are identified by `ScalarWindowSpec.output_column_id`.
//! Parent requirements are ColumnId-based, so the rule can prune unused window
//! expressions without falling back to output names or output layout positions.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use crate::analysis::OutputColumn;
use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, WindowOp};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::collect_output_ids_opt;

pub(crate) struct PruneWindowColumns;

fn validate_window_output_contract(window: &WindowOp) -> Result<HashSet<ColumnId>, String> {
    let mut window_ids = HashSet::new();
    for expr in &window.window_exprs {
        if expr.output_column_id == ColumnId::UNSET {
            return Err("PruneWindowColumns found UNSET window output_column_id".to_string());
        }
        if !window_ids.insert(expr.output_column_id) {
            return Err(format!(
                "duplicate window output column id {}",
                expr.output_column_id.0
            ));
        }
        let count = window
            .output_columns
            .iter()
            .filter(|column| column.column_id == expr.output_column_id)
            .count();
        if count == 0 {
            return Err(format!(
                "window output column id {} missing from WindowOp.output_columns",
                expr.output_column_id.0
            ));
        }
        if count > 1 {
            return Err(format!(
                "duplicate window output column id {}",
                expr.output_column_id.0
            ));
        }
    }
    Ok(window_ids)
}

fn validate_retained_required_outputs(
    needed: &HashSet<ColumnId>,
    output_columns: &[OutputColumn],
) -> Result<(), String> {
    for id in needed {
        let count = output_columns
            .iter()
            .filter(|column| column.column_id == *id)
            .count();
        if count == 0 {
            return Err(format!(
                "required window output column id {} is missing from retained WindowOp.output_columns",
                id.0
            ));
        }
        if count > 1 {
            return Err(format!(
                "required window output column id {} appears multiple times in retained WindowOp.output_columns",
                id.0
            ));
        }
    }
    Ok(())
}

impl LogicalRewriteRule for PruneWindowColumns {
    fn name(&self) -> &'static str {
        "PruneWindowColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Window,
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
            mut children,
            required_output_columns,
        } = expr;
        let Operator::LogicalWindow(mut node) = op else {
            unreachable!()
        };

        let Some(needed) = required_output_columns.clone() else {
            return Ok(RewriteResult::Unchanged);
        };

        let input = children.remove(0);
        let original_window_expr_len = node.window_exprs.len();
        let original_output_len = node.output_columns.len();
        let window_ids =
            validate_window_output_contract(&node).map_err(SqlCompileError::Compilation)?;

        let child_output_ids = collect_output_ids_opt(&input);
        for id in &needed {
            if !child_output_ids.contains(id) && !window_ids.contains(id) {
                return Err(SqlCompileError::Compilation(format!(
                    "required window output column id {} is not produced by WindowOp",
                    id.0
                )));
            }
        }

        let retained_window_exprs: Vec<_> = node
            .window_exprs
            .into_iter()
            .filter(|expr| needed.contains(&expr.output_column_id))
            .collect();

        if retained_window_exprs.is_empty() {
            let mut input = input;
            // A removed group must not leave its ordering requirement
            // between a filter and the next surviving window.
            if matches!(&input.op, Operator::LogicalSort(sort)
                if !sort.analytic_partition_exprs.is_empty() && sort.partition_limit.is_none())
            {
                input = input.children.remove(0);
            }
            input.required_output_columns = Some(
                needed
                    .iter()
                    .copied()
                    .filter(|id| child_output_ids.contains(id))
                    .collect(),
            );
            return Ok(RewriteResult::Changed(input));
        }

        let retained_window_ids: HashSet<_> = retained_window_exprs
            .iter()
            .map(|expr| expr.output_column_id)
            .collect();
        let retained_output_columns: Vec<_> = node
            .output_columns
            .into_iter()
            .filter(|column| {
                retained_window_ids.contains(&column.column_id)
                    || (child_output_ids.contains(&column.column_id)
                        && needed.contains(&column.column_id))
            })
            .collect();
        validate_retained_required_outputs(&needed, &retained_output_columns)
            .map_err(SqlCompileError::Compilation)?;

        if retained_window_exprs.len() == original_window_expr_len
            && retained_output_columns.len() == original_output_len
        {
            return Ok(RewriteResult::Unchanged);
        }

        node.window_exprs = retained_window_exprs;
        node.output_columns = retained_output_columns;
        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalWindow(node),
            children: vec![input],
            required_output_columns,
        }))
    }
}

#[cfg(test)]
mod tests;
