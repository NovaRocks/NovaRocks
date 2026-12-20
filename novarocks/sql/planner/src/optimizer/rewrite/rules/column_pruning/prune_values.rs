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

//! Prune unused literal VALUES columns and lift row-invariant literals.
//!
//! Nonliteral cells remain evaluated even when their output is unused. A
//! lifted literal retains the column's exact type and nullability, while one
//! source column always remains to preserve row multiplicity.

use crate::column_id::ColumnId;
use crate::optimizer::operator::{Operator, ProjectOp, ScalarProjectItem};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::ScalarNode;
use novarocks_scalar_types::PureCompileControl;

pub(crate) struct PruneValuesColumns;

impl LogicalRewriteRule for PruneValuesColumns {
    fn name(&self) -> &'static str {
        "PruneValuesColumns"
    }
    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }
    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Values,
            children: vec![],
        }
    }
    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }
    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, crate::compiler::SqlCompileError> {
        let OptExpr {
            op,
            children,
            required_output_columns,
        } = expr;
        let Operator::LogicalValues(mut node) = op else {
            unreachable!()
        };
        let Some(needed) = &required_output_columns else {
            return Ok(RewriteResult::Unchanged);
        };
        if node.columns.is_empty() || node.rows.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }
        if node.rows.iter().any(|row| row.len() != node.columns.len()) {
            return Err("VALUES column pruning requires exact row width".into());
        }
        let arena_rc = ctx.scalar_arena();
        let mut arena = arena_rc.borrow_mut();
        let mut keep = node
            .columns
            .iter()
            .enumerate()
            .map(|(i, column)| {
                column.column_id == ColumnId::UNSET
                    || needed.contains(&column.column_id)
                    || node
                        .rows
                        .iter()
                        .any(|row| !matches!(arena.node(row[i]), ScalarNode::Literal(_)))
            })
            .collect::<Vec<_>>();
        if !keep.iter().any(|keep| *keep) {
            keep[0] = true;
        }
        let mut lifted = keep
            .iter()
            .enumerate()
            .map(|(i, keep)| {
                Ok::<_, crate::compiler::SqlCompileError>(
                    *keep
                        && matches!(arena.node(node.rows[0][i]), ScalarNode::Literal(_))
                        && arena
                            .value_type(node.rows[0][i])
                            .same_physical_binding_ignoring_root_nullability_observed(
                                &node.columns[i].value_type,
                                || {
                                    ctx.control_view()
                                        .checkpoint(
                                            novarocks_scalar_types::CompilePhase::Validate,
                                            1,
                                        )
                                        .map_err(crate::compiler::SqlCompileError::from)
                                },
                            )?
                        && node.rows.iter().all(|row| row[i] == node.rows[0][i]),
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Even an all-constant relation needs one cell per original row.
        if keep.iter().zip(&lifted).all(|(keep, lift)| !keep || *lift) {
            lifted[keep
                .iter()
                .position(|keep| *keep)
                .expect("one column remains")] = false;
        }
        if keep.iter().all(|keep| *keep) && !lifted.iter().any(|lift| *lift) {
            return Ok(RewriteResult::Unchanged);
        }
        let items = node
            .columns
            .iter()
            .enumerate()
            .filter(|(i, _)| keep[*i])
            .map(|(i, column)| {
                let scalar = if lifted[i] {
                    arena.node(node.rows[0][i]).clone()
                } else {
                    ScalarNode::ColumnRef(column.column_id)
                };
                Ok(ScalarProjectItem {
                    expr: arena.intern_observed(
                        scalar,
                        column.value_type.clone(),
                        &ctx.control_view(),
                    )?,
                    output_name: column.name.clone(),
                    output_column_id: column.column_id,
                    expr_display: None,
                })
            })
            .collect::<Result<Vec<_>, crate::compiler::SqlCompileError>>()?;
        drop(arena);
        let source = keep
            .iter()
            .zip(&lifted)
            .map(|(keep, lift)| *keep && !lift)
            .collect::<Vec<_>>();
        node.columns = node
            .columns
            .into_iter()
            .enumerate()
            .filter_map(|(i, column)| source[i].then_some(column))
            .collect();
        node.rows = node
            .rows
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .enumerate()
                    .filter_map(|(i, cell)| source[i].then_some(cell))
                    .collect()
            })
            .collect();
        let inner_required = Some(node.columns.iter().map(|column| column.column_id).collect());
        let inner = OptExpr {
            op: Operator::LogicalValues(node),
            children,
            required_output_columns: inner_required,
        };
        let rewritten = if lifted.iter().any(|lift| *lift) {
            OptExpr {
                op: Operator::LogicalProject(ProjectOp {
                    items,
                    output_qualifier: None,
                }),
                children: vec![inner],
                required_output_columns,
            }
        } else {
            OptExpr {
                required_output_columns,
                ..inner
            }
        };
        Ok(RewriteResult::Changed(rewritten))
    }
}

#[cfg(test)]
mod tests;
