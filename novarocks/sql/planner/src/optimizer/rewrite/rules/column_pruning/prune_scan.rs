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

//! PruneScanColumns — Phase 2 rule for Scan nodes.
//!
//! Freezes the ColumnId-based `required_output_columns` set (written by the
//! Phase-1 tagging pass) as the scan's ordered source-column projection.
//!
//! Also unions in any columns referenced by pushed-down predicates so that
//! predicate evaluation is not broken by column pruning.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::optimizer::operator::Operator;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::{self, ScalarNode};

pub(crate) struct PruneScanColumns;

/// Collect all ColumnIds referenced by a scalar expression tree rooted at `id`.
/// Walks the scalar arena transitively.
fn collect_scalar_column_ids(
    arena: &scalar::ScalarArena,
    id: scalar::ScalarId,
    out: &mut HashSet<ColumnId>,
) {
    match arena.node(id) {
        ScalarNode::ColumnRef(column_id) => {
            out.insert(*column_id);
        }
        ScalarNode::Literal(_) | ScalarNode::Constant(_) => {}
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => {
            collect_scalar_column_ids(arena, *left, out);
            collect_scalar_column_ids(arena, *right, out);
        }
        ScalarNode::FunctionCall { args, .. } => {
            for &arg in args {
                collect_scalar_column_ids(arena, arg, out);
            }
        }
        ScalarNode::LambdaFunction { body, .. } => {
            collect_scalar_column_ids(arena, *body, out);
        }
        ScalarNode::AggregateCall { args, order_by, .. } => {
            for &arg in args {
                collect_scalar_column_ids(arena, arg, out);
            }
            for key in order_by {
                collect_scalar_column_ids(arena, key.expr, out);
            }
        }
        ScalarNode::Cast { child, .. } => {
            collect_scalar_column_ids(arena, *child, out);
        }
        ScalarNode::IsNull { child, .. } => {
            collect_scalar_column_ids(arena, *child, out);
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(op) = operand {
                collect_scalar_column_ids(arena, *op, out);
            }
            for &(when, then) in when_then {
                collect_scalar_column_ids(arena, when, out);
                collect_scalar_column_ids(arena, then, out);
            }
            if let Some(e) = else_expr {
                collect_scalar_column_ids(arena, *e, out);
            }
        }
        ScalarNode::Nested(child) => {
            collect_scalar_column_ids(arena, *child, out);
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for &arg in args {
                collect_scalar_column_ids(arena, arg, out);
            }
            for &pb in partition_by {
                collect_scalar_column_ids(arena, pb, out);
            }
            for key in order_by {
                collect_scalar_column_ids(arena, key.expr, out);
            }
        }
        ScalarNode::Lambda { body, .. } => {
            collect_scalar_column_ids(arena, *body, out);
        }
        ScalarNode::LambdaParamRef { .. } | ScalarNode::StaticMark | ScalarNode::LocalValue(_) => {}
    }
}

impl LogicalRewriteRule for PruneScanColumns {
    fn name(&self) -> &'static str {
        "PruneScanColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Scan,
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
        let OptExpr {
            op,
            children,
            required_output_columns,
        } = expr;
        let Operator::LogicalScan(mut node) = op else {
            unreachable!()
        };

        // None means Phase 1 hasn't tagged this node — no-op.
        let Some(needed) = required_output_columns.clone() else {
            return Ok(RewriteResult::Unchanged);
        };

        // Union in columns referenced by any pushed-down predicates so that
        // predicate evaluation can still access them even if the parent didn't
        // explicitly request them.
        //
        // Predicates are ScalarId handles; use the arena to collect referenced
        // ColumnIds.
        let pred_col_ids: HashSet<ColumnId> = if node.predicates.is_empty() {
            HashSet::new()
        } else {
            let arena_rc = ctx.scalar_arena();
            let arena = arena_rc.borrow();
            let mut ids = HashSet::new();
            for &pred_id in &node.predicates {
                collect_scalar_column_ids(&arena, pred_id, &mut ids);
            }
            ids
        };

        let required_columns = node
            .columns
            .iter()
            .filter(|column| {
                needed.contains(&column.column_id)
                    || pred_col_ids.contains(&column.column_id)
                    || column.is_internal
            })
            .map(|column| column.column_id)
            .collect::<Vec<_>>();
        // Counting rows needs no column, but a read does: the scan source
        // carries an ordered assignment per column and a connector has nothing
        // to return rows from without one. So a read that needs no value still
        // names one, chosen here rather than left to whoever notices the gap.
        // Event scans can count using the final event ordinal column, which
        // does not require an Iceberg data value.
        let required_columns = if required_columns.is_empty() {
            let crate::planner::table::ScanSource::Sql(source) = &node.table.source;
            let column = if matches!(
                source.kind,
                crate::planner::table::SqlScanKind::TableChanges { .. }
            ) {
                node.columns.last()
            } else {
                node.columns.first()
            };
            column
                .map(|column| vec![column.column_id])
                .unwrap_or_default()
        } else {
            required_columns
        };

        let unchanged = node.required_columns.as_ref() == Some(&required_columns);
        if unchanged {
            return Ok(RewriteResult::Unchanged);
        }

        node.required_columns = Some(required_columns);
        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalScan(node),
            children,
            required_output_columns,
        }))
    }
}

#[cfg(test)]
mod tests;
