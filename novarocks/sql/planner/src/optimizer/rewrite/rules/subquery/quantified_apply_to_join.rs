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

//! `QuantifiedApplyToJoin` — IN / NOT IN → LeftSemi / NullAwareLeftAnti | LeftAnti.
//!
//! Self-contained. The IN key (`lhs = inner_col`) is ALWAYS a bare `Eq` so the
//! Cascades implement phase can extract a hash key; NULL-aware NOT IN semantics
//! live entirely in the JoinKind (NullAwareLeftAnti), never in an IS-NULL-OR
//! wrapper (existing lesson: IS-NULL-OR wrapping degraded NOT IN to a NestLoop
//! join that timed out). For correlated NOT IN with a nullable lifted inner
//! WHERE, that lifted predicate is wrapped coalesce(pred, false).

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
pub(crate) struct QuantifiedApplyToJoin;

impl LogicalRewriteRule for QuantifiedApplyToJoin {
    fn name(&self) -> &'static str {
        "QuantifiedApplyToJoin"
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
        let function_catalog = ctx.function_catalog().snapshot();
        let arena = ctx.scalar_arena();
        let mut arena = arena.borrow_mut();
        match apply_expr(
            expr,
            function_catalog.as_ref(),
            &mut arena,
            ctx.decimal_overflow_policy(),
            &ctx.control_view(),
        )? {
            Some(new_expr) => Ok(RewriteResult::Changed(new_expr)),
            None => Ok(RewriteResult::Unchanged),
        }
    }
}

fn matches_apply_fields(apply: &ApplyOp) -> bool {
    apply.use_semi_anti && matches!(apply.kind, ApplyKind::In { .. })
}

fn apply_payload_after_pattern_gate(expr: &OptExpr) -> &ApplyOp {
    let Operator::LogicalApply(apply) = &expr.op else {
        unreachable!("QuantifiedApplyToJoin::matches requires Apply pattern pre-gate");
    };
    apply
}

fn apply_expr(
    expr: OptExpr,
    function_catalog: &dyn crate::compiler::SqlFunctionCatalog,
    arena: &mut ScalarArena,
    policy: novarocks_scalar_types::DecimalOverflowPolicy,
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
        ApplyKind::In { negated } => negated,
        _ => return Ok(None),
    };
    if !a.use_semi_anti {
        return Ok(None);
    }

    let lhs = a.subquery_expr;
    let inner_cols = scalar_utils::opt_output_columns(&apply_right, arena)
        .map_err(SqlCompileError::Compilation)?;
    let available_output_ids = inner_cols
        .iter()
        .map(|c| c.column_id.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    let inner_col_oc = inner_cols
        .iter()
        .find(|c| c.column_id == a.inner_output_column_id)
        .ok_or_else(|| {
            format!(
                "IN subquery inner output column {} not found in right output columns [{}]",
                a.inner_output_column_id, available_output_ids
            )
        })?;
    let inner_col_ref = scalar_utils::column_ref(arena, inner_col_oc, control)?;

    let operator = crate::common::binary_operator::subquery_equality(
        arena.data_type(lhs),
        arena.data_type(inner_col_ref),
    );
    let in_key = crate::optimizer::scalar::intern_scalar_operator(
        function_catalog,
        arena,
        operator,
        [lhs, inner_col_ref],
        policy,
        control,
    )?;
    let join_type = if negated {
        if arena.nullable(in_key) {
            JoinKind::NullAwareLeftAnti
        } else {
            JoinKind::LeftAnti
        }
    } else {
        JoinKind::LeftSemi
    };

    let (right, condition, eligibility) = if a.correlation_column_ids.is_empty() {
        (apply_right, in_key, None)
    } else {
        let Some(lifted) =
            lift_correlated_inner_opt(apply_right, &a.correlation_column_ids, arena, control)?
        else {
            return Ok(None);
        };
        let Some(lifted_pred) = lifted.on_predicate else {
            return Ok(None);
        };
        let extra = if negated && arena.nullable(lifted_pred) {
            scalar_utils::coalesce_false(function_catalog, arena, lifted_pred, policy, control)?
        } else {
            lifted_pred
        };
        let Some(condition) = scalar_utils::combine_and(arena, vec![in_key, extra], control)?
        else {
            return Ok(None);
        };
        (lifted.right, condition, Some(lifted_pred))
    };

    let mut join = scalar_utils::join(apply_left, right, join_type, Some(condition));
    if join_type == JoinKind::NullAwareLeftAnti {
        let crate::optimizer::operator::Operator::LogicalJoin(op) = &mut join.op else {
            unreachable!()
        };
        op.naa_author = Some(crate::common::naa::NaaAuthorFacts {
            comparison: in_key,
            eligibility,
        });
    }
    Ok(Some(join))
}

#[cfg(test)]
mod tests;
