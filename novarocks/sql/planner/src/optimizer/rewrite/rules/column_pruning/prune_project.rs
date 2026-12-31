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

//! PruneProjectColumns — Phase 2 rule for Project nodes.
//!
//! Filters `ProjectOp.items` to only those whose `output_column_id` is in
//! `required_output_columns`. When all items would be filtered out, an
//! auto-fill placeholder item (`const 1 AS auto_fill_<id>`) is inserted using
//! a freshly minted ColumnId from the ColumnRefFactory in context (Gap 2).

use crate::compiler::SqlCompileError;
use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::column_pruning::auto_fill_column_id;
use crate::optimizer::scalar::{self, ScalarArena, ScalarId, ScalarNode};

/// Intern `const 1` (Int64) into the arena and return its `ScalarId`.
fn intern_const_one(
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    use crate::common::LiteralValue;
    arena.intern_observed(
        ScalarNode::Literal(scalar::HashableLiteral(LiteralValue::Int(1))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        control,
    )
}

pub(crate) struct PruneProjectColumns;

impl LogicalRewriteRule for PruneProjectColumns {
    fn name(&self) -> &'static str {
        "PruneProjectColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Project,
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
        let Operator::LogicalProject(mut node) = op else {
            unreachable!()
        };

        // None means Phase 1 hasn't tagged this node — no-op.
        let Some(mut needed) = required_output_columns else {
            return Ok(RewriteResult::Unchanged);
        };

        let original_len = node.items.len();

        // Filter items to those whose output_column_id is in needed.
        // Items with UNSET output_column_id are kept (synthetic dict-slot items
        // that are never addressed by pruning — same logic as
        // collect_output_ids_ordered which excludes UNSET).
        // assert_true items are always kept regardless of whether their
        // output_column_id appears in needed: they carry runtime correctness
        // checks (e.g. the per-group scalar subquery cardinality check) that
        // must not be silently dropped when nothing upstream references them.
        let arena_rc = ctx.scalar_arena();
        let arena = arena_rc.borrow();
        let mut new_items: Vec<ScalarProjectItem> = node
            .items
            .into_iter()
            .filter(|item| {
                item.output_column_id == ColumnId::UNSET
                    || needed.contains(&item.output_column_id)
                    || crate::optimizer::scalar_expr::must_retain_projection(&arena, item.expr)
            })
            .collect();
        drop(arena);

        // If all items were filtered out, insert one auto-fill placeholder.
        let was_auto_filled = new_items.is_empty();
        if was_auto_filled {
            let fill_id = auto_fill_column_id(ctx).unwrap_or(ColumnId::UNSET);
            // The placeholder is needed to preserve the row count. Mark
            // it once so a later pruning iteration keeps this same column.
            needed.insert(fill_id);
            let fill_name = format!("auto_fill_{}", fill_id.0);
            let arena_rc = ctx.scalar_arena();
            let const_id = intern_const_one(&mut arena_rc.borrow_mut(), &ctx.control_view())?;
            new_items.push(ScalarProjectItem {
                expr: const_id,
                output_name: fill_name,
                output_column_id: fill_id,
                expr_display: None,
            });
        }

        // Unchanged check: same number of items as before means nothing was pruned.
        // BUT: if auto-fill fired, we must return Changed even when lengths coincidentally
        // match (e.g. single-item Project whose only item was dropped and replaced by the
        // auto-fill const).
        if !was_auto_filled && new_items.len() == original_len {
            return Ok(RewriteResult::Unchanged);
        }

        node.items = new_items;
        Ok(RewriteResult::Changed(OptExpr {
            op: Operator::LogicalProject(node),
            children,
            required_output_columns: Some(needed),
        }))
    }
}

#[cfg(test)]
mod tests;
