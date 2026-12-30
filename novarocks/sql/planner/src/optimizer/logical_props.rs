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

//! Logical-property derivation for optimizer Memo groups.

use super::memo::{GroupId, LogicalProperties, MExpr, Memo};
use super::operator::Operator;
use super::property::ColumnIdSet;
use super::statistics::Statistics;
use crate::column_id::ColumnId;
use crate::common::{BinOp, JoinKind, OutputColumn};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};

pub(crate) fn derive_for_group(
    memo: &Memo,
    group_idx: GroupId,
    output_columns: Vec<OutputColumn>,
    stats: Statistics,
) -> LogicalProperties {
    let group = &memo.groups[group_idx];
    let expr = group.logical_exprs.first().or(group.physical_exprs.first());
    let Some(expr) = expr else {
        return LogicalProperties::from_statistics(output_columns, stats);
    };
    derive_for_expr(expr, memo, output_columns, stats)
}

pub(crate) fn derive_for_expr(
    expr: &MExpr,
    memo: &Memo,
    output_columns: Vec<OutputColumn>,
    stats: Statistics,
) -> LogicalProperties {
    let output_ids = output_id_set(&output_columns);
    let mut props = LogicalProperties::from_statistics(output_columns, stats);
    // Match estimates use both complete inputs. Publish only the result
    // occurrences, even when the group's representative is commuted.
    if matches!(
        expr.op,
        Operator::LogicalJoin(_)
            | Operator::PhysicalHashJoin(_)
            | Operator::PhysicalNestLoopJoin(_)
    ) {
        props.row_layout = props.output_columns.iter().map(|c| c.column_id).collect();
        props
            .column_statistics
            .retain(|id, _| output_ids.contains(*id));
    }

    match &expr.op {
        Operator::LogicalFilter(filter) => {
            inherit_from_child(memo, expr, 0, &output_ids, &mut props);
            for (left, right) in collect_strict_column_equalities(&memo.scalars, filter.predicate) {
                props.equivalence_classes.merge_pair(left, right);
            }
        }
        Operator::PhysicalFilter(filter) => {
            inherit_from_child(memo, expr, 0, &output_ids, &mut props);
            for (left, right) in collect_strict_column_equalities(&memo.scalars, filter.predicate) {
                props.equivalence_classes.merge_pair(left, right);
            }
        }
        Operator::LogicalScan(scan) | Operator::PhysicalScan(scan) => {
            // Scan predicates are executed for every row, unlike the necessary
            // conditions a connector may use only to skip files.
            for predicate in &scan.predicates {
                for (left, right) in collect_strict_column_equalities(&memo.scalars, *predicate) {
                    props.equivalence_classes.merge_pair(left, right);
                }
            }
        }
        Operator::LogicalJoin(join) => {
            inherit_join_children(memo, expr, join.join_type, &output_ids, &mut props);
            if join.join_type == JoinKind::Inner
                && let Some(condition) = &join.condition
            {
                for (left, right) in collect_strict_column_equalities(&memo.scalars, *condition) {
                    props.equivalence_classes.merge_pair(left, right);
                }
            }
            props.equivalence_classes.retain_subset_of(&output_ids);
        }
        Operator::PhysicalNestLoopJoin(join) => {
            inherit_join_children(memo, expr, join.join_type, &output_ids, &mut props);
            if join.join_type == JoinKind::Inner
                && let Some(condition) = &join.condition
            {
                for (left, right) in collect_strict_column_equalities(&memo.scalars, *condition) {
                    props.equivalence_classes.merge_pair(left, right);
                }
            }
            props.equivalence_classes.retain_subset_of(&output_ids);
        }
        Operator::PhysicalHashJoin(join) => {
            inherit_join_children(memo, expr, join.join_type, &output_ids, &mut props);
            if join.join_type == JoinKind::Inner {
                for eq in join.condition.keys() {
                    if !eq.null_safe
                        && !eq.facts.has_private_columns()
                        && eq.match_relation != novarocks_scalar_types::JoinKeyMatch::JsonCanonical
                        && let Some((left, right)) =
                            substitutable_columns(&memo.scalars, eq.left, eq.right)
                    {
                        props.equivalence_classes.merge_pair(left, right);
                    }
                }
                if let Some(condition) = join.condition.residual() {
                    for (left, right) in collect_strict_column_equalities(&memo.scalars, *condition)
                    {
                        props.equivalence_classes.merge_pair(left, right);
                    }
                }
            }
            props.equivalence_classes.retain_subset_of(&output_ids);
        }
        Operator::LogicalCTEConsume(cte) | Operator::PhysicalCTEConsume(cte) => {
            if let Some(producer) = memo
                .cte_produce_groups
                .get(&cte.cte_id)
                .and_then(|group| memo.groups[*group].logical_props.as_ref())
            {
                for class in producer.equivalence_classes.classes() {
                    let mut columns = cte
                        .producer_column_ids
                        .iter()
                        .zip(&cte.output_columns)
                        .filter(|(from, _)| class.contains(**from))
                        .map(|(_, to)| to.column_id);
                    if let Some(first) = columns.next() {
                        for column in columns {
                            props.equivalence_classes.merge_pair(first, column);
                        }
                    }
                }
            }
        }
        Operator::LogicalAggregate(agg) => {
            let key = ColumnIdSet::from_columns(
                agg.output_columns
                    .iter()
                    .take(agg.group_by.len())
                    .map(|column| column.column_id),
            );
            if !key.is_empty() {
                props.unique_columns.push(key);
            }
        }
        Operator::PhysicalHashAggregate(agg) => {
            let key = ColumnIdSet::from_columns(
                agg.output_columns
                    .iter()
                    .take(agg.group_by.len())
                    .map(|column| column.column_id),
            );
            if !key.is_empty() {
                props.unique_columns.push(key);
            }
        }
        Operator::LogicalProject(_)
        | Operator::PhysicalProject(_)
        | Operator::LogicalSort(_)
        | Operator::PhysicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::PhysicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::PhysicalTopN(_)
        | Operator::LogicalWindow(_)
        | Operator::PhysicalWindow(_)
        // Every match exposes its own first row, so input keys stay unique.
        | Operator::LogicalRowPattern(_)
        | Operator::PhysicalRowPattern(_)
        | Operator::LogicalTableFunction(_)
        | Operator::PhysicalTableFunction(_)
        | Operator::LogicalCTEProduce(_)
        | Operator::PhysicalCTEProduce(_)
        | Operator::PhysicalDistribution(_)
        | Operator::LogicalAssertOneRow(_)
        | Operator::PhysicalAssertOneRow(_) => {
            inherit_from_child(memo, expr, 0, &output_ids, &mut props);
        }
        _ => {}
    }

    props.equivalence_classes.retain_subset_of(&output_ids);
    props
        .unique_columns
        .retain(|key| !key.is_empty() && key.is_subset(&output_ids));
    props
}

/// Only an input whose rows survive unchanged keeps its equalities. A side
/// padded with NULL rows does not.
fn inherit_join_children(
    memo: &Memo,
    expr: &MExpr,
    kind: JoinKind,
    output_ids: &ColumnIdSet,
    props: &mut LogicalProperties,
) {
    if kind == JoinKind::Inner {
        inherit_from_child(memo, expr, 0, output_ids, props);
        inherit_from_child(memo, expr, 1, output_ids, props);
        return;
    }
    let kept: &[usize] = match kind {
        JoinKind::Inner | JoinKind::Cross => &[0, 1],
        JoinKind::LeftOuter
        | JoinKind::LeftSemi
        | JoinKind::LeftAnti
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftMark { .. } => &[0],
        JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => &[1],
        JoinKind::FullOuter => &[],
    };
    for &slot in kept {
        if let Some(child) = expr
            .children
            .get(slot)
            .and_then(|group| memo.groups[*group].logical_props.as_ref())
        {
            props
                .equivalence_classes
                .extend_from(&child.equivalence_classes);
        }
    }
}

fn inherit_from_child(
    memo: &Memo,
    expr: &MExpr,
    child_slot: usize,
    output_ids: &ColumnIdSet,
    props: &mut LogicalProperties,
) {
    let Some(child_group_id) = expr.children.get(child_slot).copied() else {
        return;
    };
    let Some(child_props) = memo.groups[child_group_id].logical_props.as_ref() else {
        return;
    };
    props
        .equivalence_classes
        .extend_from(&child_props.equivalence_classes);
    for key in &child_props.unique_columns {
        if key.is_subset(output_ids) {
            props.unique_columns.push(key.clone());
        }
    }
    // Restrict once, after merging this operator’s strict equalities.
}

fn output_id_set(output_columns: &[OutputColumn]) -> ColumnIdSet {
    ColumnIdSet::from_columns(output_columns.iter().map(|column| column.column_id))
}

#[recursive::recursive]
pub(crate) fn column_id_from_scalar(scalars: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match scalars.node(expr) {
        ScalarNode::ColumnRef(column_id) if *column_id != ColumnId::UNSET => Some(*column_id),
        ScalarNode::Nested(inner) => column_id_from_scalar(scalars, *inner),
        _ => None,
    }
}

pub(crate) fn collect_strict_column_equalities(
    scalars: &ScalarArena,
    expr: ScalarId,
) -> Vec<(ColumnId, ColumnId)> {
    crate::optimizer::scalar_expr::conjuncts(scalars, expr)
        .into_iter()
        .filter_map(|conjunct| {
            let (BinOp::Eq, [left, right]) =
                crate::common::binary_operator::scalar_comparison(scalars, conjunct)?
            else {
                return None;
            };
            substitutable_columns(scalars, left, right)
        })
        .collect()
}

pub(crate) fn substitutable_columns(
    scalars: &ScalarArena,
    left: ScalarId,
    right: ScalarId,
) -> Option<(ColumnId, ColumnId)> {
    if ![left, right].into_iter().all(|operand| {
        crate::common::binary_operator::permits_equality_substitution(scalars.value_type(operand))
    }) {
        return None;
    }
    Some((
        column_id_from_scalar(scalars, left)?,
        column_id_from_scalar(scalars, right)?,
    ))
}

pub(crate) fn make_column_ref_expr(
    arena: &mut ScalarArena,
    column: &OutputColumn,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    let result = arena.intern_observed(
        ScalarNode::ColumnRef(column.column_id),
        column.value_type.clone(),
        control,
    )?;
    arena.remember_source_column_display(column.column_id, None, column.name.clone());
    Ok(result)
}

#[cfg(test)]
mod tests;
