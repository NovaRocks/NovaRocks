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

//! What the rows of an unmemoized subtree already satisfy.
//!
//! Only filters that remove rows count. A scan's `predicates` are such
//! filters; constraints the connector merely uses to skip files are not part
//! of the plan and prove nothing about the surviving rows.

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::compiler::SqlCompileError;
use crate::optimizer::logical_props::collect_strict_column_equalities;
use crate::optimizer::operator::{AggStage, Operator};
use crate::optimizer::opt_expr::OptExpr;
use crate::optimizer::property::{ColumnIdSet, EquivalenceClasses};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;
use novarocks_scalar_types::{OperatorFunction, PureCompileControl};

use super::deriver::{column_id_of, extract_column_literal_constraint};
use super::predicate_group::same_elidable_predicate;
use super::push_through_project::{project_bindings, remap_scalar};
use super::push_to_aggregate::{aggregate_child_is_repeat, stable_group_keys};

/// Whether every row produced by `subtree` already satisfies `predicate`.
///
/// Column equalities are compared up to operand order and transitivity, and
/// comparisons with literals up to operand order and literal storage. `false`
/// only means that no such filter was found. The arena is mutable because a
/// predicate is renamed when the search passes a projection.
pub(crate) fn subtree_guarantees_predicate(
    arena: &mut ScalarArena,
    subtree: &OptExpr,
    predicate: ScalarId,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    if !arena.effects(predicate).can_share() {
        return Ok(false);
    }
    let mut equalities = None;
    for term in row_terms(arena, predicate) {
        if let [(left, right)] = collect_strict_column_equalities(arena, term).as_slice()
            && equalities
                .get_or_insert_with(|| guaranteed_column_equalities(arena, subtree))
                .class_containing(*left)
                .is_some_and(|class| class.contains(*right))
        {
            continue;
        }
        if !subtree_filters_by(arena, subtree, term, control)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Output columns that ordinary equality has proved equal on every row.
pub(crate) fn guaranteed_column_equalities(
    arena: &ScalarArena,
    subtree: &OptExpr,
) -> EquivalenceClasses {
    let mut classes = EquivalenceClasses::default();
    match &subtree.op {
        Operator::LogicalScan(scan) => {
            for &predicate in &scan.predicates {
                merge_equalities(arena, predicate, &mut classes);
            }
        }
        Operator::LogicalFilter(filter) => {
            classes = guaranteed_column_equalities(arena, subtree.unary_input());
            merge_equalities(arena, filter.predicate, &mut classes);
        }
        Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalWindow(_)
        | Operator::LogicalTableFunction(_) => {
            classes = guaranteed_column_equalities(arena, subtree.unary_input());
        }
        Operator::LogicalProject(project) => {
            let input = subtree.unary_input();
            let below = guaranteed_column_equalities(arena, input);
            let mut outputs: Vec<(ColumnId, ColumnId)> =
                project_bindings(arena, &project.items, input)
                    .into_iter()
                    .filter_map(|(output, source)| {
                        Some((output, scalar_expr::column_id(arena, source?)?))
                    })
                    .collect();
            outputs.sort_unstable();
            for class in below.classes() {
                let mut members = outputs
                    .iter()
                    .filter(|(_, source)| class.contains(*source))
                    .map(|(output, _)| *output);
                if let Some(first) = members.next() {
                    members.for_each(|other| classes.merge_pair(first, other));
                }
            }
        }
        Operator::LogicalAggregate(aggregate)
            if aggregate.stage == AggStage::Single
                && !aggregate_child_is_repeat(subtree.unary_input()) =>
        {
            let input = subtree.unary_input();
            classes = guaranteed_column_equalities(arena, input);
            classes.retain_subset_of(&ColumnIdSet::from_columns(
                stable_group_keys(arena, aggregate, input).into_keys(),
            ));
        }
        Operator::LogicalJoin(join) => {
            for child in row_preserving_inputs(join.join_type, subtree) {
                classes.extend_from(&guaranteed_column_equalities(arena, child));
            }
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross)
                && let Some(condition) = join.condition
            {
                merge_equalities(arena, condition, &mut classes);
            }
        }
        _ => {}
    }
    classes
}

fn merge_equalities(arena: &ScalarArena, predicate: ScalarId, classes: &mut EquivalenceClasses) {
    for (left, right) in collect_strict_column_equalities(arena, predicate) {
        classes.merge_pair(left, right);
    }
}

/// Inputs whose own filters still hold on the rows, and for the columns,
/// that this join passes on. A NULL-extended or existence-only side is not one.
fn row_preserving_inputs(join_type: JoinKind, join: &OptExpr) -> Vec<&OptExpr> {
    match join_type {
        JoinKind::Inner | JoinKind::Cross => vec![join.left(), join.right()],
        JoinKind::LeftOuter
        | JoinKind::LeftSemi
        | JoinKind::LeftAnti
        | JoinKind::NullAwareLeftAnti
        | JoinKind::LeftMark { .. } => vec![join.left()],
        JoinKind::RightOuter | JoinKind::RightSemi | JoinKind::RightAnti => vec![join.right()],
        JoinKind::FullOuter => Vec::new(),
    }
}

fn subtree_filters_by(
    arena: &mut ScalarArena,
    subtree: &OptExpr,
    term: ScalarId,
    control: &dyn PureCompileControl,
) -> Result<bool, SqlCompileError> {
    match &subtree.op {
        Operator::LogicalScan(scan) => {
            for &predicate in &scan.predicates {
                if filter_includes(arena, predicate, term) {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Operator::LogicalFilter(filter) => Ok(filter_includes(arena, filter.predicate, term)
            || subtree_filters_by(arena, subtree.unary_input(), term, control)?),
        Operator::LogicalSort(_)
        | Operator::LogicalLimit(_)
        | Operator::LogicalTopN(_)
        | Operator::LogicalWindow(_)
        | Operator::LogicalTableFunction(_) => {
            subtree_filters_by(arena, subtree.unary_input(), term, control)
        }
        Operator::LogicalProject(project) => {
            let input = subtree.unary_input();
            let bindings = project_bindings(arena, &project.items, input);
            match remap_scalar(arena, term, &bindings, control)? {
                Some(renamed) => subtree_filters_by(arena, input, renamed, control),
                None => Ok(false),
            }
        }
        Operator::LogicalAggregate(aggregate)
            if aggregate.stage == AggStage::Single
                && !aggregate_child_is_repeat(subtree.unary_input()) =>
        {
            let input = subtree.unary_input();
            let keys = stable_group_keys(arena, aggregate, input);
            // A term without columns does not decide whether a global
            // aggregate emits its row.
            let on_keys = scalar_expr::collect_column_ids_strict(arena, term).is_some_and(|ids| {
                !ids.is_empty() && ids.iter().all(|column| keys.contains_key(column))
            });
            Ok(on_keys && subtree_filters_by(arena, input, term, control)?)
        }
        Operator::LogicalJoin(join) => {
            if matches!(join.join_type, JoinKind::Inner | JoinKind::Cross)
                && let Some(condition) = join.condition
                && filter_includes(arena, condition, term)
            {
                return Ok(true);
            }
            for child in row_preserving_inputs(join.join_type, subtree) {
                if subtree_filters_by(arena, child, term, control)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        _ => Ok(false),
    }
}

/// Independent terms of a filter. An inclusive range counts as its two bounds,
/// so it is recognized however its bounds were combined.
fn row_terms(arena: &ScalarArena, predicate: ScalarId) -> Vec<ScalarId> {
    let mut conjuncts = Vec::new();
    scalar_expr::split_conjuncts(arena, predicate, &mut conjuncts);
    let mut terms = Vec::with_capacity(conjuncts.len());
    for conjunct in conjuncts {
        match arena.node(conjunct) {
            ScalarNode::BooleanConnective {
                op: crate::common::BooleanOp::ExpandedConjunction,
                left,
                right,
            } => terms.extend([*left, *right]),
            _ => terms.push(conjunct),
        }
    }
    terms
}

fn filter_includes(arena: &ScalarArena, filter: ScalarId, term: ScalarId) -> bool {
    row_terms(arena, filter).into_iter().any(|existing| {
        same_elidable_predicate(arena, existing, term)
            || is_swapped_comparison(arena, existing, term)
            || same_literal_constraint(arena, existing, term)
    })
}

fn is_swapped_comparison(arena: &ScalarArena, existing: ScalarId, term: ScalarId) -> bool {
    use crate::common::binary_operator::scalar_operands;
    let (Some((first, [a, b])), Some((second, [c, d]))) = (
        scalar_operands(arena, existing),
        scalar_operands(arena, term),
    ) else {
        return false;
    };
    first == second
        && matches!(first, OperatorFunction::Equal | OperatorFunction::Identical)
        && a == d
        && b == c
        && arena.effects(existing).can_share()
        && arena.effects(term).can_share()
}

/// The arena interns equal literals once, so their identities can be compared.
fn same_literal_constraint(arena: &ScalarArena, existing: ScalarId, term: ScalarId) -> bool {
    let (Some(existing), Some(term)) = (
        extract_column_literal_constraint(arena, existing),
        extract_column_literal_constraint(arena, term),
    ) else {
        return false;
    };
    // The operand is the column itself or a lossless widening of it, so its
    // column and its type together fix the compared value.
    column_id_of(arena, existing.column) == column_id_of(arena, term.column)
        && arena.data_type(existing.column) == arena.data_type(term.column)
        && existing.kind == term.kind
}

#[cfg(test)]
mod tests;
