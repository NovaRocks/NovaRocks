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
use crate::optimizer::scalar_expr::collect_column_ids;

pub(crate) struct PruneScanColumns;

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
                ids.extend(collect_column_ids(&arena, pred_id));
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
            let column = if let Some(name) = &source.row_count_column {
                let factory = ctx.column_ref_factory().ok_or_else(|| {
                    SqlCompileError::Compilation(
                        "Row count projection requires a column factory".into(),
                    )
                })?;
                let mut factory = factory.borrow_mut();
                factory
                    .try_reserve_columns(1)
                    .map_err(|_| SqlCompileError::ResourceExhausted)?;
                let value_type = novarocks_scalar_types::FunctionValueType::new(
                    arrow::datatypes::DataType::Int32,
                    false,
                );
                let column_id = factory.create(None, name.to_string(), value_type.clone());
                node.columns.push(crate::analysis::OutputColumn {
                    column_id,
                    name: name.to_string(),
                    value_type,
                    is_internal: true,
                });
                node.columns.last()
            } else if matches!(
                source.kind,
                crate::planner::table::SqlScanKind::TableFunction
                    | crate::planner::table::SqlScanKind::TableChanges { .. }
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
