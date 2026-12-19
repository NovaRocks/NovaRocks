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

//! OQ-2: derive `IS NOT NULL` predicates on equi-join keys for null-rejecting
//! join types (Inner / LeftSemi / RightSemi), mirroring StarRocks
//! `JoinPredicatePushdown.deriveIsNotNullPredicate`. The derived `Filter` is
//! pushed to the scan by the existing PredicatePushdownPostJoin pushdown rules
//! running in the same fixed-point loop.

use crate::compiler::SqlCompileError;
use std::collections::HashSet;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::optimizer::operator::{FilterOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::pattern::{OpKind, Pattern};
use crate::optimizer::rewrite::context::RewriteContext;
use crate::optimizer::rewrite::phase::RewritePhase;
use crate::optimizer::rewrite::result::RewriteResult;
use crate::optimizer::rewrite::rule::LogicalRewriteRule;
use crate::optimizer::rewrite::rules::utils::{collect_output_ids_opt, join_equi_keys_opt};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

pub(crate) struct DeriveJoinNotNullPredicate;

/// `(derive_left, derive_right)`: which sides' equi-keys may receive IS NOT NULL.
/// Mirrors StarRocks: inner -> both; left-semi -> right; right-semi -> left.
/// Anti / null-aware-anti / outer / cross -> neither (see spec §3.1).
fn safe_sides(join_type: JoinKind) -> (bool, bool) {
    match join_type {
        JoinKind::Inner => (true, true),
        JoinKind::LeftSemi => (false, true),
        JoinKind::RightSemi => (true, false),
        JoinKind::LeftMark { .. }
        | JoinKind::LeftAnti
        | JoinKind::RightAnti
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftOuter
        | JoinKind::RightOuter
        | JoinKind::FullOuter
        | JoinKind::Cross => (false, false),
    }
}

impl LogicalRewriteRule for DeriveJoinNotNullPredicate {
    fn name(&self) -> &'static str {
        "DeriveJoinNotNullPredicate"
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
        expr: OptExpr,
        ctx: &mut RewriteContext,
    ) -> Result<RewriteResult, SqlCompileError> {
        let OptExpr {
            op,
            mut children,
            required_output_columns,
        } = expr;
        let Operator::LogicalJoin(join) = op else {
            return Ok(RewriteResult::Unchanged);
        };
        if children.len() != 2 {
            return Ok(RewriteResult::Unchanged);
        }
        let right = children.remove(1);
        let left = children.remove(0);
        let (derive_left, derive_right) = safe_sides(join.join_type);
        if !derive_left && !derive_right {
            return Ok(RewriteResult::Unchanged);
        }
        let arena_rc = ctx.scalar_arena();
        let (left_preds, right_preds) = {
            let arena = arena_rc.borrow();
            let keys = join_equi_keys_opt(&join, &left, &right, &arena);
            let left_preds = if derive_left {
                eligible_not_null(&left, keys.iter().map(|key| key.left), &arena)
            } else {
                Vec::new()
            };
            let right_preds = if derive_right {
                eligible_not_null(&right, keys.iter().map(|key| key.right), &arena)
            } else {
                Vec::new()
            };
            (left_preds, right_preds)
        };
        if left_preds.is_empty() && right_preds.is_empty() {
            return Ok(RewriteResult::Unchanged);
        }

        let new_left = wrap_not_null(
            left,
            left_preds,
            &mut arena_rc.borrow_mut(),
            &ctx.control_view(),
        )?;
        let new_right = wrap_not_null(
            right,
            right_preds,
            &mut arena_rc.borrow_mut(),
            &ctx.control_view(),
        )?;

        let result = OptExpr {
            op: Operator::LogicalJoin(join),
            children: vec![new_left, new_right],
            required_output_columns,
        };
        Ok(RewriteResult::Changed(result))
    }
}

/// For each candidate key operand (a ColumnRef from `child`), build the
/// `IS NOT NULL` predicates to add: keep only operands that are (a) nullable and
/// (b) not already guaranteed non-null by `child`'s predicate spine. Dedupe by
/// column identity within the side.
fn eligible_not_null(
    child: &OptExpr,
    operands: impl Iterator<Item = ScalarId>,
    arena: &ScalarArena,
) -> Vec<ScalarId> {
    let guaranteed_ids = spine_not_null(child, arena);
    let mut seen_ids: HashSet<ColumnId> = HashSet::new();
    let mut preds = Vec::new();
    for operand in operands {
        if !arena.nullable(operand) {
            continue;
        }
        let ScalarNode::ColumnRef(column_id) = arena.node(operand) else {
            continue;
        };
        if *column_id == ColumnId::UNSET {
            continue;
        }
        if guaranteed_ids.contains(column_id) {
            continue; // already guaranteed non-null -> idempotency
        }
        if seen_ids.insert(*column_id) {
            preds.push(operand);
        }
    }
    preds
}

fn is_not_null(
    arena: &mut ScalarArena,
    operand: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    arena.intern_observed(
        ScalarNode::IsNull {
            child: operand,
            negated: true,
        },
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        control,
    )
}

fn combine_and_scalar(
    arena: &mut ScalarArena,
    mut exprs: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, SqlCompileError> {
    assert!(!exprs.is_empty());
    let mut result = exprs.pop().unwrap();
    while let Some(left) = exprs.pop() {
        let nullable = arena.nullable(left) || arena.nullable(result);
        result = arena.intern_observed(
            ScalarNode::BooleanConnective {
                left,
                op: crate::common::BooleanOp::And,
                right: result,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, nullable),
            control,
        )?;
    }
    Ok(result)
}

fn wrap_not_null(
    child: OptExpr,
    operands: Vec<ScalarId>,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<OptExpr, SqlCompileError> {
    if operands.is_empty() {
        return Ok(child);
    }
    let preds = operands
        .into_iter()
        .map(|operand| is_not_null(arena, operand, control))
        .collect::<Result<Vec<_>, _>>()?;
    let predicate = combine_and_scalar(arena, preds, control)?;
    Ok(OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate }),
        vec![child],
    ))
}

/// Collect explicit non-null predicate facts that still hold at this output.
/// A pushed predicate remains a fact through an inner join, but an outer
/// join's null extension and a projection's column mapping are real boundaries.
fn spine_not_null(expr: &OptExpr, arena: &ScalarArena) -> HashSet<ColumnId> {
    let mut ids = HashSet::new();
    spine_not_null_inner(expr, arena, &mut ids);
    ids
}

fn spine_not_null_inner(expr: &OptExpr, arena: &ScalarArena, ids: &mut HashSet<ColumnId>) {
    match &expr.op {
        Operator::LogicalFilter(f) => {
            record_not_null_conjuncts(arena, f.predicate, ids);
            spine_not_null_inner(expr.unary_input(), arena, ids);
        }
        Operator::LogicalScan(s) => {
            for pred_id in &s.predicates {
                record_not_null_conjuncts(arena, *pred_id, ids);
            }
        }
        Operator::LogicalProject(project) => {
            let child_ids = spine_not_null(expr.unary_input(), arena);
            for item in &project.items {
                if let ScalarNode::ColumnRef(source) = arena.node(item.expr)
                    && child_ids.contains(source)
                    && item.output_column_id != ColumnId::UNSET
                {
                    ids.insert(item.output_column_id);
                }
            }
        }
        Operator::LogicalSort(_) | Operator::LogicalLimit(_) => {
            spine_not_null_inner(expr.unary_input(), arena, ids)
        }
        Operator::LogicalJoin(join) if expr.children.len() == 2 => {
            let (preserve_left, preserve_right) = match join.join_type {
                JoinKind::Inner | JoinKind::Cross => (true, true),
                JoinKind::LeftMark { .. }
                | JoinKind::LeftOuter
                | JoinKind::LeftSemi
                | JoinKind::LeftAnti
                | JoinKind::NullAwareLeftAnti => (true, false),
                JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => (false, true),
                JoinKind::FullOuter => (false, false),
            };
            let output_ids = collect_output_ids_opt(expr);
            for (child, preserved) in expr.children.iter().zip([preserve_left, preserve_right]) {
                if preserved {
                    ids.extend(
                        spine_not_null(child, arena)
                            .into_iter()
                            .filter(|column| output_ids.contains(column)),
                    );
                }
            }
        }
        // CTE references and set operations need their own exact output maps;
        // facts from an arbitrary referenced body or one branch do not suffice.
        _ => {}
    }
}

fn record_not_null_conjuncts(arena: &ScalarArena, expr: ScalarId, ids: &mut HashSet<ColumnId>) {
    match arena.node(expr) {
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => {
            record_not_null_conjuncts(arena, *left, ids);
            record_not_null_conjuncts(arena, *right, ids);
        }
        ScalarNode::Nested(inner) => record_not_null_conjuncts(arena, *inner, ids),
        _ => record_not_null_scalar(arena, expr, ids),
    }
}

fn record_not_null_scalar(arena: &ScalarArena, expr: ScalarId, ids: &mut HashSet<ColumnId>) {
    if let ScalarNode::IsNull {
        child,
        negated: true,
    } = arena.node(expr)
        && let ScalarNode::ColumnRef(column_id) = arena.node(*child)
        && *column_id != ColumnId::UNSET
    {
        ids.insert(*column_id);
    }
}

#[cfg(test)]
mod tests;
