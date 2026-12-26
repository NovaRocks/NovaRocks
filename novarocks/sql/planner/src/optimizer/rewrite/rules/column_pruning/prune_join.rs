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

use crate::common::JoinKind;
use crate::optimizer::operator::{Operator, ProjectOp, ScalarProjectItem};
use crate::optimizer::rewrite::rules::utils::opt_output_columns;
use crate::optimizer::scalar::ScalarNode;

use crate::compiler::SqlCompileError;
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;

pub(crate) struct PruneJoinColumns;

impl LogicalRewriteRule for PruneJoinColumns {
    fn name(&self) -> &'static str {
        "PruneJoinColumns"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Join,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, _expr: &OptExpr, _ctx: &RewriteContext) -> bool {
        true
    }

    fn apply(
        &self,
        mut expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let Some(needed) = &expr.required_output_columns else {
            return Ok(RewriteResult::Unchanged);
        };
        let Operator::LogicalJoin(join) = &expr.op else {
            unreachable!()
        };
        if join.output_columns.is_some() {
            return Ok(RewriteResult::Unchanged);
        }
        let mark = matches!(join.join_type, JoinKind::LeftMark { .. });
        for input in &mut expr.children {
            narrow_filtered_input(input, ctx)?;
        }
        let mut output = opt_output_columns(&expr, &ctx.scalar_arena().borrow())
            .map_err(SqlCompileError::Compilation)?;
        // Mark joins publish their entire pruned probe and exactly one mark.
        if !mark {
            output.retain(|column| needed.contains(&column.column_id));
        }
        let Operator::LogicalJoin(join) = &mut expr.op else {
            unreachable!()
        };
        join.output_columns = Some(output.into());
        Ok(RewriteResult::Changed(expr))
    }
}

/// Drop predicate-only payload before the join chooses a distribution. A scan
/// can still need the original columns for its pushed predicates.
fn narrow_filtered_input(input: &mut OptExpr, ctx: &RewriteContext) -> Result<(), SqlCompileError> {
    if !matches!(
        input.op,
        Operator::LogicalFilter(_) | Operator::LogicalScan(_) | Operator::LogicalCTEConsume(_)
    ) {
        return Ok(());
    }
    let Some(needed) = &input.required_output_columns else {
        return Ok(());
    };
    let arena = ctx.scalar_arena();
    let mut columns =
        opt_output_columns(input, &arena.borrow()).map_err(SqlCompileError::Compilation)?;
    let count = columns.len();
    columns.retain(|col| needed.contains(&col.column_id) || col.is_internal);
    if columns.len() == count || columns.is_empty() {
        return Ok(());
    }
    let mut items = Vec::with_capacity(columns.len());
    for column in columns {
        items.push(ScalarProjectItem {
            expr: arena.borrow_mut().intern_observed(
                ScalarNode::ColumnRef(column.column_id),
                column.value_type,
                &ctx.control_view(),
            )?,
            output_name: column.name,
            output_column_id: column.column_id,
            expr_display: None,
        });
    }
    let mut project = OptExpr::leaf(Operator::LogicalProject(ProjectOp {
        items,
        output_qualifier: None,
    }));
    project.required_output_columns = Some(needed.clone());
    let filtered = std::mem::replace(input, project);
    input.children.push(filtered);
    Ok(())
}

#[cfg(test)]
mod tests;
