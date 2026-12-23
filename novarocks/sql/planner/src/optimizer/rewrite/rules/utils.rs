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

//! Shared expression / plan utilities for the query rewrite rules and any cascades
//! code that needs small AST helpers. Moved from
//! `src/sql/optimizer/expr_utils.rs` in Phase 4 of the optimizer
//! unification; contents unchanged.

use std::collections::HashSet;

use crate::column_id::ColumnId;
use crate::optimizer::operator::{FilterOp, LogicalJoinOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

/// Qualified column reference in the test-only TypedExpr utilities.
#[cfg(test)]
pub(crate) type QualifiedRef = (Option<String>, String);

pub(crate) fn collect_scalar_column_id_refs_strict(
    arena: &ScalarArena,
    expr: ScalarId,
) -> Option<HashSet<ColumnId>> {
    let mut out = HashSet::new();
    collect_scalar_column_id_refs_strict_inner(arena, expr, &mut out)?;
    Some(out)
}

fn collect_scalar_column_id_refs_strict_inner(
    arena: &ScalarArena,
    expr: ScalarId,
    out: &mut HashSet<ColumnId>,
) -> Option<()> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => {
            if *column_id == ColumnId::UNSET {
                return None;
            }
            out.insert(*column_id);
        }
        ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {}
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => {
            collect_scalar_column_id_refs_strict_inner(arena, *left, out)?;
            collect_scalar_column_id_refs_strict_inner(arena, *right, out)?;
        }
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => {
            collect_scalar_column_id_refs_strict_inner(arena, *child, out)?;
        }
        ScalarNode::FunctionCall { args, .. } | ScalarNode::AggregateCall { args, .. } => {
            for arg in args {
                collect_scalar_column_id_refs_strict_inner(arena, *arg, out)?;
            }
            if let ScalarNode::AggregateCall { order_by, .. } = arena.node(expr) {
                for key in order_by {
                    collect_scalar_column_id_refs_strict_inner(arena, key.expr, out)?;
                }
            }
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            collect_scalar_column_id_refs_strict_inner(arena, *body, out)?;
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_scalar_column_id_refs_strict_inner(arena, *operand, out)?;
            }
            for (when, then) in when_then {
                collect_scalar_column_id_refs_strict_inner(arena, *when, out)?;
                collect_scalar_column_id_refs_strict_inner(arena, *then, out)?;
            }
            if let Some(else_expr) = else_expr {
                collect_scalar_column_id_refs_strict_inner(arena, *else_expr, out)?;
            }
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                collect_scalar_column_id_refs_strict_inner(arena, *arg, out)?;
            }
            for expr in partition_by {
                collect_scalar_column_id_refs_strict_inner(arena, *expr, out)?;
            }
            for key in order_by {
                collect_scalar_column_id_refs_strict_inner(arena, key.expr, out)?;
            }
        }
    }
    Some(())
}

/// ScalarId equi-join key pair for the OptExpr rewrite path.
///
/// Operands are column references proven to remain NULL through the original
/// comparison's explicit and implicit conversions.
#[derive(Debug)]
pub(crate) struct ScalarJoinEquiKey {
    pub(crate) left: ScalarId,
    pub(crate) right: ScalarId,
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum JoinSide {
    Left,
    Right,
}

// ---------------------------------------------------------------------------
// OptExpr-based helpers (new rewrite framework)
// ---------------------------------------------------------------------------

/// Return the ordered Vec of [`ColumnId`]s in the output schema of an `OptExpr`.
pub(crate) fn collect_output_ids_ordered_opt(expr: &OptExpr) -> Vec<ColumnId> {
    match &expr.op {
        Operator::LogicalScan(s) => s.columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalProject(p) => p
            .items
            .iter()
            .map(|i| i.output_column_id)
            .filter(|id| *id != ColumnId::UNSET)
            .collect(),
        Operator::LogicalAggregate(a) => a.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalWindow(w) => w.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalCTEProduce(p) => p.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalCTEConsume(c) => c.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalUnion(u) => u.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalIntersect(i) => i.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalExcept(e) => e.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalValues(v) => v.columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalSystemTable(v) => v.columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalGenerateSeries(g) => {
            if g.output_column_id == ColumnId::UNSET {
                vec![]
            } else {
                vec![g.output_column_id]
            }
        }
        // Passthrough: node does not add or rename output ColumnIds.
        Operator::LogicalFilter(_)
        | Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalRepeat(_)
        | Operator::LogicalImvVersion(_) => collect_output_ids_ordered_opt(expr.unary_input()),
        Operator::LogicalImvDelta(delta) => {
            let mut ids = collect_output_ids_ordered_opt(expr.unary_input());
            if let Some(action_column) = delta.action_column
                && !ids.contains(&action_column)
            {
                ids.push(action_column);
            }
            ids
        }
        Operator::LogicalTableFunction(t) => {
            let mut ids = collect_output_ids_ordered_opt(expr.unary_input());
            ids.extend(t.output_columns.iter().map(|c| c.column_id));
            ids
        }
        Operator::LogicalJoin(join) => {
            let mut ids = collect_output_ids_ordered_opt(expr.left());
            if let crate::common::JoinKind::LeftMark { mark } = join.join_type {
                ids.push(mark);
            } else {
                ids.extend(collect_output_ids_ordered_opt(expr.right()));
            }
            ids
        }
        Operator::LogicalCTEAnchor(_) => collect_output_ids_ordered_opt(expr.child(1)),
        Operator::LogicalAssertOneRow(_) => collect_output_ids_ordered_opt(expr.unary_input()),
        // Physical operators and any other variants are not expected during the RBO phase.
        _ => vec![],
    }
}

/// Return the set of [`ColumnId`]s in the output schema of an `OptExpr`.
pub(crate) fn collect_output_ids_opt(expr: &OptExpr) -> HashSet<ColumnId> {
    collect_output_ids_ordered_opt(expr).into_iter().collect()
}

/// Wrap an `OptExpr` in a `LogicalFilter` if scalar conjuncts remain.
pub(crate) fn wrap_remaining_filter_opt_scalar(
    plan: OptExpr,
    remaining: Vec<ScalarId>,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<OptExpr, crate::compiler::SqlCompileError> {
    if remaining.is_empty() {
        return Ok(plan);
    }
    let Some(predicate) =
        crate::optimizer::scalar_expr::combine_conjuncts(arena, remaining, control)?
    else {
        return Ok(plan);
    };
    Ok(OptExpr::new(
        Operator::LogicalFilter(FilterOp { predicate }),
        vec![plan],
    ))
}

/// Find the source columns of the ordinary equalities that reject NULL.
pub(crate) fn join_equi_keys_opt(
    join: &LogicalJoinOp,
    left: &OptExpr,
    right: &OptExpr,
    arena: &ScalarArena,
) -> Vec<ScalarJoinEquiKey> {
    let Some(condition) = join.condition else {
        return Vec::new();
    };
    // Deriving an input filter also removes pairs before ON is evaluated.
    if !arena.effects(condition).can_share() {
        return Vec::new();
    }
    let left_ids = collect_output_ids_opt(left);
    let right_ids = collect_output_ids_opt(right);
    let is_left = |id| left_ids.contains(&id) && !right_ids.contains(&id);
    let is_right = |id| right_ids.contains(&id) && !left_ids.contains(&id);
    let mut conjuncts = Vec::new();
    crate::optimizer::scalar_expr::split_conjuncts(arena, condition, &mut conjuncts);
    conjuncts
        .into_iter()
        .filter_map(|predicate| null_rejecting_columns(arena, predicate))
        .filter_map(|[first, second]| {
            let first_id = crate::optimizer::scalar_expr::column_id(arena, first)?;
            let second_id = crate::optimizer::scalar_expr::column_id(arena, second)?;
            if is_left(first_id) && is_right(second_id) {
                Some(ScalarJoinEquiKey {
                    left: first,
                    right: second,
                })
            } else if is_right(first_id) && is_left(second_id) {
                Some(ScalarJoinEquiKey {
                    left: second,
                    right: first,
                })
            } else {
                None
            }
        })
        .collect()
}

fn null_rejecting_columns(arena: &ScalarArena, predicate: ScalarId) -> Option<[ScalarId; 2]> {
    let [left, right] =
        crate::optimizer::cascades_rules::implement::strict_comparison_operands(arena, predicate)?;
    use crate::compiler::selected_scalar_call::{comparison_target, comparison_type};
    let left_type = arena.value_type(left);
    let right_type = arena.value_type(right);
    let comparison = comparison_type(left_type, right_type).ok()?;
    let can_follow_comparison_cast = |source: &novarocks_scalar_types::FunctionValueType| {
        let target = comparison_target(&comparison, source);
        source == &target
            || crate::optimizer::scalar_expr::lossless_signed_widening(source, &target)
    };
    if !can_follow_comparison_cast(left_type) || !can_follow_comparison_cast(right_type) {
        return None;
    }
    Some([
        nullable_source_column(arena, left)?,
        nullable_source_column(arena, right)?,
    ])
}

pub(crate) fn nullable_source_column(arena: &ScalarArena, operand: ScalarId) -> Option<ScalarId> {
    match arena.node(operand) {
        ScalarNode::ColumnRef(_) => Some(operand),
        ScalarNode::Nested(inner) => nullable_source_column(arena, *inner),
        ScalarNode::Cast {
            child, cast_mode, ..
        } if *cast_mode != Some(novarocks_scalar_types::TrinoCastMode::Try)
            && crate::optimizer::scalar_expr::lossless_signed_widening(
                arena.value_type(*child),
                arena.value_type(operand),
            ) =>
        {
            nullable_source_column(arena, *child)
        }
        _ => None,
    }
}

#[cfg(test)]
pub(crate) use typed_legacy::{
    JoinEquiKey, collect_column_id_refs, collect_output_ids, collect_output_ids_ordered,
    join_equi_keys, split_and,
};

#[cfg(test)]
mod typed_legacy {
    use std::collections::HashSet;

    use arrow::datatypes::DataType;

    use super::{JoinSide, QualifiedRef};
    use crate::analysis::{BinOp, ExprKind, TypedExpr};
    use crate::column_id::ColumnId;
    use crate::planner::logical::*;

    #[derive(Debug)]
    pub(crate) struct JoinEquiKey {
        pub(crate) left: TypedExpr,
        pub(crate) right: TypedExpr,
    }

    pub(crate) fn split_and(expr: TypedExpr) -> Vec<TypedExpr> {
        let mut out = Vec::new();
        split_and_inner(expr, &mut out);
        out
    }

    fn split_and_inner(expr: TypedExpr, out: &mut Vec<TypedExpr>) {
        match expr.kind {
            ExprKind::BooleanConnective {
                left,
                op: crate::common::BooleanOp::And,
                right,
                ..
            } => {
                split_and_inner(left.into_inner(), out);
                split_and_inner(right.into_inner(), out);
            }
            _ => out.push(expr),
        }
    }

    fn combine_and(mut exprs: Vec<TypedExpr>) -> TypedExpr {
        assert!(!exprs.is_empty());
        let mut result = exprs.pop().unwrap();
        while let Some(left) = exprs.pop() {
            result = TypedExpr {
                value_type: novarocks_scalar_types::FunctionValueType::new(
                    DataType::Boolean,
                    left.value_type.nullable() || result.value_type.nullable(),
                ),

                kind: ExprKind::BooleanConnective {
                    left: novarocks_sql_parser::ast::AstBox::new(left),
                    op: crate::common::BooleanOp::And,
                    right: novarocks_sql_parser::ast::AstBox::new(result),
                },
            };
        }
        result
    }

    pub(crate) fn collect_column_id_refs(expr: &TypedExpr) -> HashSet<ColumnId> {
        let mut out = HashSet::new();
        collect_column_id_refs_inner(expr, &mut out);
        out
    }

    fn collect_column_id_refs_inner(expr: &TypedExpr, out: &mut HashSet<ColumnId>) {
        match &expr.kind {
            ExprKind::ColumnRef { column_id, .. } => {
                if *column_id != ColumnId::UNSET {
                    out.insert(*column_id);
                }
            }
            ExprKind::StaticMark
            | ExprKind::LocalValue(_)
            | ExprKind::LambdaParamRef { .. }
            | ExprKind::Literal(_)
            | ExprKind::Constant(_) => {}
            ExprKind::BooleanConnective { left, right, .. }
            | ExprKind::Let {
                initializer: left,
                body: right,
                ..
            } => {
                collect_column_id_refs_inner(left, out);
                collect_column_id_refs_inner(right, out);
            }
            ExprKind::Cast { expr, .. }
            | ExprKind::IsNull { expr, .. }
            | ExprKind::Nested(expr) => collect_column_id_refs_inner(expr, out),
            ExprKind::FunctionCall { args, .. } | ExprKind::AggregateCall { args, .. } => {
                for arg in args {
                    collect_column_id_refs_inner(arg, out);
                }
                if let ExprKind::AggregateCall { order_by, .. } = &expr.kind {
                    for item in order_by {
                        collect_column_id_refs_inner(&item.expr, out);
                    }
                }
            }
            ExprKind::LambdaFunction { body, .. } | ExprKind::Lambda { body, .. } => {
                collect_column_id_refs_inner(body, out);
            }
            ExprKind::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => {
                if let Some(operand) = operand {
                    collect_column_id_refs_inner(operand, out);
                }
                for (when, then) in when_then {
                    collect_column_id_refs_inner(when, out);
                    collect_column_id_refs_inner(then, out);
                }
                if let Some(else_expr) = else_expr {
                    collect_column_id_refs_inner(else_expr, out);
                }
            }
            ExprKind::WindowCall {
                args,
                partition_by,
                order_by,
                ..
            } => {
                for arg in args {
                    collect_column_id_refs_inner(arg, out);
                }
                for expr in partition_by {
                    collect_column_id_refs_inner(expr, out);
                }
                for item in order_by {
                    collect_column_id_refs_inner(&item.expr, out);
                }
            }
            ExprKind::SubqueryPlaceholder { .. } => {}
        }
    }

    pub(crate) fn collect_output_ids_ordered(plan: &LogicalPlanNode) -> Vec<ColumnId> {
        match &plan.kind {
            LogicalPlanKind::Scan(s) => s.columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::Project(p) => p
                .items
                .iter()
                .map(|item| item.output_column_id)
                .filter(|id| *id != ColumnId::UNSET)
                .collect(),
            LogicalPlanKind::Aggregate(a) => a.output_columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::Window(w) => w.output_columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::CTEProduce(p) => {
                p.output_columns.iter().map(|c| c.column_id).collect()
            }
            LogicalPlanKind::CTEConsume(c) => {
                c.output_columns.iter().map(|c| c.column_id).collect()
            }
            LogicalPlanKind::Union(u) => u.output_columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::Intersect(i) => i.output_columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::Except(e) => e.output_columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::Values(v) => v.columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::SystemTable(v) => v.columns.iter().map(|c| c.column_id).collect(),
            LogicalPlanKind::GenerateSeries(g) => {
                if g.output_column_id == ColumnId::UNSET {
                    vec![]
                } else {
                    vec![g.output_column_id]
                }
            }
            LogicalPlanKind::Filter(_)
            | LogicalPlanKind::Sort(_)
            | LogicalPlanKind::Limit(_)
            | LogicalPlanKind::Repeat(_) => collect_output_ids_ordered(plan.unary_input()),
            LogicalPlanKind::TableFunction(t) => {
                let mut ids = collect_output_ids_ordered(plan.unary_input());
                ids.extend(t.output_columns.iter().map(|c| c.column_id));
                ids
            }
            LogicalPlanKind::Join(_) => {
                let mut ids = collect_output_ids_ordered(plan.left());
                ids.extend(collect_output_ids_ordered(plan.right()));
                ids
            }
            LogicalPlanKind::CTEAnchor(_) => collect_output_ids_ordered(plan.child(1)),
            LogicalPlanKind::Apply(a) => {
                let mut ids = collect_output_ids_ordered(plan.left());
                ids.push(a.output_column.column_id);
                ids
            }
            LogicalPlanKind::AssertOneRow(_) => collect_output_ids_ordered(plan.unary_input()),
            LogicalPlanKind::ContentApply(apply) => apply
                .output_columns
                .iter()
                .map(|column| column.column_id)
                .collect(),
            LogicalPlanKind::PersistentGroupingHash(hash) => hash
                .output_columns
                .iter()
                .map(|column| column.column_id)
                .collect(),
            LogicalPlanKind::ImvDelta(_) | LogicalPlanKind::ImvVersion(_) => {
                panic!("imv marker should not appear in non-IMV pruning")
            }
        }
    }

    pub(crate) fn collect_output_ids(plan: &LogicalPlanNode) -> HashSet<ColumnId> {
        collect_output_ids_ordered(plan).into_iter().collect()
    }

    fn collect_qualified_output_columns(plan: &LogicalPlanNode) -> HashSet<QualifiedRef> {
        let mut out = HashSet::new();
        collect_qualified_output_columns_inner(plan, &mut out);
        out
    }

    fn collect_qualified_output_columns_inner(
        plan: &LogicalPlanNode,
        out: &mut HashSet<QualifiedRef>,
    ) {
        match &plan.kind {
            LogicalPlanKind::Scan(s) => {
                let alias = s
                    .alias
                    .as_ref()
                    .map(|a| a.to_lowercase())
                    .or_else(|| Some(s.table.name.to_lowercase()));
                for c in &s.columns {
                    let col = c.name.to_lowercase();
                    if let Some(ref q) = alias {
                        out.insert((Some(q.clone()), col.clone()));
                    }
                    out.insert((None, col));
                }
            }
            LogicalPlanKind::Filter(_) | LogicalPlanKind::Sort(_) | LogicalPlanKind::Limit(_) => {
                collect_qualified_output_columns_inner(plan.unary_input(), out)
            }
            LogicalPlanKind::Project(p) => {
                for item in &p.items {
                    out.insert((None, item.output_name.to_lowercase()));
                }
            }
            LogicalPlanKind::Join(_) => {
                collect_qualified_output_columns_inner(plan.left(), out);
                collect_qualified_output_columns_inner(plan.right(), out);
            }
            LogicalPlanKind::Aggregate(a) => {
                for c in &a.output_columns {
                    out.insert((None, c.name.to_lowercase()));
                }
            }
            LogicalPlanKind::SystemTable(v) => {
                for c in &v.columns {
                    out.insert((None, c.name.to_lowercase()));
                }
            }
            LogicalPlanKind::Values(v) => {
                for c in &v.columns {
                    out.insert((None, c.name.to_lowercase()));
                }
            }
            LogicalPlanKind::CTEAnchor(_) => {
                collect_qualified_output_columns_inner(plan.child(1), out);
            }
            LogicalPlanKind::CTEConsume(c) => {
                let alias_lower = c.alias.to_lowercase();
                for col in &c.output_columns {
                    let col_name = col.name.to_lowercase();
                    out.insert((Some(alias_lower.clone()), col_name.clone()));
                    out.insert((None, col_name));
                }
            }
            LogicalPlanKind::Apply(_) => collect_qualified_output_columns_inner(plan.left(), out),
            LogicalPlanKind::AssertOneRow(_) | LogicalPlanKind::Repeat(_) => {
                collect_qualified_output_columns_inner(plan.unary_input(), out)
            }
            _ => {}
        }
    }

    fn unwrap_column_ref(expr: &TypedExpr) -> Option<&TypedExpr> {
        match &expr.kind {
            ExprKind::ColumnRef { .. } => Some(expr),
            ExprKind::Cast { expr, .. } | ExprKind::Nested(expr) => unwrap_column_ref(expr),
            _ => None,
        }
    }

    fn classify_operand(
        expr: &TypedExpr,
        left_ids: &HashSet<ColumnId>,
        right_ids: &HashSet<ColumnId>,
        left_cols: &HashSet<QualifiedRef>,
        right_cols: &HashSet<QualifiedRef>,
    ) -> Option<(JoinSide, TypedExpr)> {
        let inner = unwrap_column_ref(expr)?;
        let ExprKind::ColumnRef {
            column_id,
            qualifier,
            column,
        } = &inner.kind
        else {
            unreachable!("unwrap_column_ref only returns a ColumnRef expression");
        };
        if *column_id != ColumnId::UNSET {
            match (left_ids.contains(column_id), right_ids.contains(column_id)) {
                (true, false) => return Some((JoinSide::Left, inner.clone())),
                (false, true) => return Some((JoinSide::Right, inner.clone())),
                _ => {}
            }
        }

        let key = (
            qualifier.as_ref().map(|q| q.to_lowercase()),
            column.to_lowercase(),
        );
        match (left_cols.contains(&key), right_cols.contains(&key)) {
            (true, false) => Some((JoinSide::Left, inner.clone())),
            (false, true) => Some((JoinSide::Right, inner.clone())),
            _ => None,
        }
    }

    pub(crate) fn join_equi_keys(
        join: &LogicalJoinNode,
        left: &LogicalPlanNode,
        right: &LogicalPlanNode,
    ) -> Vec<JoinEquiKey> {
        let Some(condition) = join.condition.as_ref() else {
            return Vec::new();
        };
        let left_cols = collect_qualified_output_columns(left);
        let right_cols = collect_qualified_output_columns(right);
        let left_ids = collect_output_ids(left);
        let right_ids = collect_output_ids(right);
        let mut keys = Vec::new();
        collect_join_equi_keys(
            condition,
            &left_ids,
            &right_ids,
            &left_cols,
            &right_cols,
            &mut keys,
        );
        keys
    }

    fn collect_join_equi_keys(
        expr: &TypedExpr,
        left_ids: &HashSet<ColumnId>,
        right_ids: &HashSet<ColumnId>,
        left_cols: &HashSet<QualifiedRef>,
        right_cols: &HashSet<QualifiedRef>,
        keys: &mut Vec<JoinEquiKey>,
    ) {
        match &expr.kind {
            ExprKind::BooleanConnective {
                left,
                op: crate::common::BooleanOp::And,
                right,
                ..
            } => {
                collect_join_equi_keys(left, left_ids, right_ids, left_cols, right_cols, keys);
                collect_join_equi_keys(right, left_ids, right_ids, left_cols, right_cols, keys);
            }
            _ => {
                let Some((BinOp::Eq, [left, right])) =
                    crate::common::binary_operator::typed_comparison(expr)
                else {
                    return;
                };
                match (
                    classify_operand(left, left_ids, right_ids, left_cols, right_cols),
                    classify_operand(right, left_ids, right_ids, left_cols, right_cols),
                ) {
                    (Some((JoinSide::Left, le)), Some((JoinSide::Right, re)))
                    | (Some((JoinSide::Right, re)), Some((JoinSide::Left, le))) => {
                        keys.push(JoinEquiKey {
                            left: le,
                            right: re,
                        });
                    }
                    _ => {}
                }
            }
        }
    }

    #[allow(dead_code)]
    fn _combine_and_for_legacy_tests(exprs: Vec<TypedExpr>) -> TypedExpr {
        combine_and(exprs)
    }
}

#[cfg(test)]
mod tests;
