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

//! `ExistentialApplyToJoin` - EXISTS / NOT EXISTS -> LeftSemi / LeftAnti join.
//!
//! Self-contained: reads the inner subquery's WHERE directly (no dependency on
//! PushDownApplyFilter). Correlated EXISTS becomes
//! `outer LEFT SEMI JOIN inner ON <normalized correlation predicate>`;
//! NOT EXISTS -> LEFT ANTI; uncorrelated -> semi/anti ON true.

use super::predicate_apply_util::lift_correlated_inner_opt;
use super::scalar_utils;
use crate::common::ApplyKind;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::operator::{ApplyOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::scalar::ScalarArena;

#[allow(dead_code)] // Registered by Task 6.
pub(crate) struct ExistentialApplyToJoin;

impl LogicalRewriteRule for ExistentialApplyToJoin {
    fn name(&self) -> &'static str {
        "ExistentialApplyToJoin"
    }

    fn phase(&self) -> RewritePhase {
        RewritePhase::StructuralRewrite
    }

    fn pattern(&self) -> Pattern {
        Pattern::Op {
            kind: OpKind::Apply,
            children: vec![Pattern::MultiLeaf],
        }
    }

    fn matches(&self, expr: &OptExpr, ctx: &RewriteContext) -> bool {
        let _ = ctx;
        matches_apply_fields(apply_payload_after_pattern_gate(expr))
    }

    fn apply(
        &self,
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        match apply_expr(expr, &mut arena, &ctx.control_view())? {
            Some(new_expr) => Ok(RewriteResult::Changed(new_expr)),
            None => Ok(RewriteResult::Unchanged),
        }
    }
}

fn matches_apply_fields(apply: &ApplyOp) -> bool {
    matches!(apply.kind, ApplyKind::Exists { .. })
}

fn apply_payload_after_pattern_gate(expr: &OptExpr) -> &ApplyOp {
    let Operator::LogicalApply(apply) = &expr.op else {
        unreachable!("ExistentialApplyToJoin::matches requires Apply pattern pre-gate");
    };
    apply
}

fn apply_expr(
    expr: OptExpr,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<OptExpr>, SqlCompileError> {
    let OptExpr {
        op,
        mut children,
        required_output_columns: _,
    } = expr;
    let Operator::LogicalApply(a) = op else {
        return Ok(None);
    };
    if children.len() != 2 {
        return Ok(None);
    }
    let apply_right = children.remove(1);
    let apply_left = children.remove(0);
    let negated = match a.kind {
        ApplyKind::Exists { negated } => negated,
        _ => return Ok(None),
    };
    let join_type = if negated {
        JoinKind::LeftAnti
    } else {
        JoinKind::LeftSemi
    };

    let (right, condition) = if a.correlation_column_ids.is_empty() {
        (
            apply_right,
            scalar_utils::bool_literal(arena, true, control)?,
        )
    } else {
        let Some(lifted) =
            lift_correlated_inner_opt(apply_right, &a.correlation_column_ids, arena, control)?
        else {
            return Ok(None);
        };
        let Some(pred) = lifted.on_predicate else {
            return Ok(None);
        };
        (lifted.right, pred)
    };

    Ok(Some(scalar_utils::join(
        apply_left,
        right,
        join_type,
        Some(condition),
    )))
}

#[cfg(test)]
mod tests;
