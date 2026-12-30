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
use crate::common::OutputColumn;
use crate::optimizer::operator::{FilterOp, LogicalJoinOp, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

/// Qualified column reference in the test-only TypedExpr utilities.
#[cfg(test)]
pub(crate) type QualifiedRef = (Option<String>, String);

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

/// The typed occurrences available to the next logical operator.
pub(crate) fn opt_output_columns(
    expr: &OptExpr,
    arena: &ScalarArena,
) -> Result<Vec<OutputColumn>, String> {
    match &expr.op {
        Operator::LogicalSystemTable(table) => Ok(table.columns.clone()),
        Operator::LogicalScan(scan) => scan.output_columns(),
        Operator::LogicalProject(project) => Ok(project
            .items
            .iter()
            .map(|item| OutputColumn {
                column_id: item.output_column_id,
                name: item.output_name.clone(),
                value_type: arena.value_type(item.expr).clone(),

                is_internal: false,
            })
            .collect()),
        Operator::LogicalAggregate(aggregate) => Ok(aggregate.output_columns.clone()),
        Operator::LogicalPersistentGroupingHash(node) => Ok(node.output_columns.clone()),
        Operator::LogicalContentApply(node) => Ok(node.output_columns.clone()),
        Operator::LogicalChangeEventExpand(node) => Ok(node.output_columns.clone()),
        Operator::LogicalRepeat(node) => Ok(crate::optimizer::stats::repeat_output_columns(
            opt_output_columns(expr.unary_input(), arena)?,
            node,
        )),
        Operator::LogicalWindow(window) => Ok(window.output_columns.clone()),
        Operator::LogicalRowPattern(pattern) => Ok(pattern.output_columns.clone()),
        Operator::LogicalUnion(union) => Ok(union.output_columns.clone()),
        Operator::LogicalIntersect(intersect) => Ok(intersect.output_columns.clone()),
        Operator::LogicalExcept(except) => Ok(except.output_columns.clone()),
        Operator::LogicalValues(values) => Ok(values.columns.clone()),
        Operator::LogicalTableFunction(table_fn) => {
            let mut out = opt_output_columns(expr.unary_input(), arena)?;
            out.extend(table_fn.output_columns.clone());
            Ok(out)
        }
        Operator::LogicalGenerateSeries(series) => Ok(vec![OutputColumn {
            column_id: series.output_column_id,
            name: series.column_name.clone(),
            value_type: novarocks_scalar_types::FunctionValueType::new(
                arrow::datatypes::DataType::Int64,
                false,
            ),

            is_internal: false,
        }]),
        Operator::LogicalCTEProduce(produce) => Ok(produce.output_columns.clone()),
        Operator::LogicalCTEConsume(consume) => Ok(consume.output_columns.clone()),
        Operator::LogicalFilter(_)
        | Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalAssertOneRow(_) => opt_output_columns(expr.unary_input(), arena),
        Operator::LogicalJoin(join) => {
            if let Some(output) = &join.output_columns {
                return Ok(output.to_vec());
            }
            let left = opt_output_columns(expr.left(), arena)?;
            let right = opt_output_columns(expr.right(), arena)?;
            Ok(crate::optimizer::stats::widen_for_join_kind(
                join.join_type,
                left,
                right,
            ))
        }
        Operator::LogicalCTEAnchor(_) => opt_output_columns(expr.child(1), arena),
        Operator::LogicalApply(apply) => {
            let mut out = opt_output_columns(expr.left(), arena)?;
            out.push(apply.output_column.clone());
            Ok(out)
        }
        Operator::LogicalImvDelta(_) | Operator::LogicalImvVersion(_) => {
            opt_output_columns(expr.unary_input(), arena)
        }
        other if other.is_physical() => Err(format!(
            "logical rewrite received physical operator {:?}",
            other
        )),
        other => Err(format!(
            "logical rewrite cannot derive output columns for {:?}",
            other
        )),
    }
}

/// Return the ordered Vec of [`ColumnId`]s in the output schema of an `OptExpr`.
pub(crate) fn collect_output_ids_ordered_opt(expr: &OptExpr) -> Vec<ColumnId> {
    match &expr.op {
        Operator::LogicalScan(s) => s
            .required_columns
            .clone()
            .unwrap_or_else(|| s.columns.iter().map(|c| c.column_id).collect()),
        Operator::LogicalProject(p) => p
            .items
            .iter()
            .map(|i| i.output_column_id)
            .filter(|id| *id != ColumnId::UNSET)
            .collect(),
        Operator::LogicalAggregate(a) => a.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalWindow(w) => w.output_columns.iter().map(|c| c.column_id).collect(),
        Operator::LogicalRowPattern(p) => p.output_columns.iter().map(|c| c.column_id).collect(),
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
        | Operator::LogicalTopN(_)
        | Operator::LogicalImvVersion(_) => collect_output_ids_ordered_opt(expr.unary_input()),
        Operator::LogicalRepeat(repeat) => {
            let mut ids = collect_output_ids_ordered_opt(expr.unary_input());
            ids.extend(repeat.grouping_fn_ids.iter().map(|&(_, id)| id));
            ids
        }
        Operator::LogicalChangeEventExpand(node) => {
            node.output_columns.iter().map(|c| c.column_id).collect()
        }
        Operator::LogicalContentApply(node) => {
            node.output_columns.iter().map(|c| c.column_id).collect()
        }
        Operator::LogicalPersistentGroupingHash(node) => {
            node.output_columns.iter().map(|c| c.column_id).collect()
        }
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
            use crate::common::JoinKind;
            if let Some(output) = &join.output_columns {
                return output.iter().map(|c| c.column_id).collect();
            }
            match join.join_type {
                JoinKind::RightSemi | JoinKind::RightAnti => {
                    collect_output_ids_ordered_opt(expr.right())
                }
                JoinKind::LeftSemi | JoinKind::LeftAnti | JoinKind::NullAwareLeftAnti => {
                    collect_output_ids_ordered_opt(expr.left())
                }
                JoinKind::LeftMark { mark } => {
                    let mut ids = collect_output_ids_ordered_opt(expr.left());
                    ids.push(mark);
                    ids
                }
                _ => {
                    let mut ids = collect_output_ids_ordered_opt(expr.left());
                    ids.extend(collect_output_ids_ordered_opt(expr.right()));
                    ids
                }
            }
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
        crate::optimizer::hash_join_key::strict_comparison_operands(arena, predicate)?;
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

#[recursive::recursive]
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
    use crate::analysis::walk::{Visit, walk_expression};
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
        walk_expression(expr, &mut |expr| {
            if let ExprKind::ColumnRef { column_id, .. } = &expr.kind
                && *column_id != ColumnId::UNSET
            {
                out.insert(*column_id);
            }
            Visit::Continue
        });
        out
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
            LogicalPlanKind::RowPattern(p) => {
                p.output_columns.iter().map(|c| c.column_id).collect()
            }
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
