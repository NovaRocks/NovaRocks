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

//! Flatten a contiguous inner/cross join chain in the memo into a
//! [`MultiJoinGraph`]. Ported from `join_reorder/reorder.rs::extract_join_graph`,
//! re-expressed over memo `GroupId`s.

use std::collections::{HashMap, HashSet};

use crate::column_id::ColumnId;
use crate::common::JoinKind;
use crate::optimizer::memo::{GroupId, Memo};
use crate::optimizer::operator::{LogicalJoinOp, Operator};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::statistics::{Confidence, Statistics};

use super::super::implement::get_group_column_ids;
use super::{EquiClass, MultiJoinGraph};

/// Flatten the inner/cross join chain rooted at `root`. Descends only through
/// inner/cross `LogicalJoin` groups (and a `LogicalFilter` sitting directly on
/// such a join, whose predicate is absorbed); every other group — outer/semi
/// joins, `LogicalProject`, scans, aggregates, CTE consumes, etc. — is an opaque
/// atom (M4: the chain never descends through a projection or a non-inner/cross
/// join). Returns `None` for fewer than two atoms or more than 32 (mask cap).
pub(crate) fn flatten_join_chain(
    memo: &mut Memo,
    root: GroupId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<MultiJoinGraph>, crate::compiler::SqlCompileError> {
    let mut atoms: Vec<GroupId> = Vec::new();
    let mut raw_predicates: Vec<ScalarId> = Vec::new();
    let mut chain_joins: Vec<GroupId> = Vec::new();
    collect_chain(
        memo,
        root,
        &mut atoms,
        &mut raw_predicates,
        &mut chain_joins,
    );

    if atoms.len() < 2 || atoms.len() > 32 {
        return Ok(None);
    }

    let atom_cols: Vec<HashSet<ColumnId>> = atoms
        .iter()
        .map(|&g| get_group_column_ids(memo, g))
        .collect();
    let atom_stats: Vec<Statistics> = atoms.iter().map(|&g| group_stats(memo, g)).collect();
    let mut predicates: Vec<(ScalarId, u32)> = Vec::new();

    for &pred in &raw_predicates {
        if !memo.scalars.effects(pred).can_share() {
            return Ok(None);
        }
        let mask = relation_mask(&memo.scalars, pred, &atom_cols);
        if mask.count_ones() < 2 {
            // A single-relation or constant predicate left inside a join
            // condition (rare after predicate pushdown). Bail rather than risk
            // dropping it during materialization — this chain keeps its
            // original (un-reordered) join order.
            return Ok(None);
        }
        predicates.push((pred, mask));
    }

    let equi_classes = project_root_equi_classes(memo, root, &atoms, &atom_cols, control)?;

    Ok(Some(MultiJoinGraph {
        atoms,
        atom_stats,
        predicates,
        chain_join_groups: chain_joins,
        equi_classes,
    }))
}

/// Project root strict equivalence facts onto the atoms in this join chain.
/// Representatives are interned from atom output metadata, not borrowed from
/// raw predicate operands, so synthesized edges use the atom's current type and
/// nullability metadata.
fn project_root_equi_classes(
    memo: &mut Memo,
    root: GroupId,
    atoms: &[GroupId],
    atom_cols: &[HashSet<ColumnId>],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Vec<EquiClass>, crate::compiler::SqlCompileError> {
    let classes: Vec<_> = memo
        .groups
        .get(root)
        .and_then(|group| group.logical_props.as_ref())
        .map(|props| props.equivalence_classes.classes().to_vec())
        .unwrap_or_default();

    let mut out = Vec::new();
    for class in &classes {
        let mut reps: Vec<(usize, ScalarId)> = Vec::new();
        let mut has_multi_column_atom = false;
        for (atom_idx, atom) in atoms.iter().enumerate() {
            // ColumnIdSet iterates distinct ids in ascending order. Keep the
            // first as the representative, but check for a second member.
            let mut members = class.iter().filter(|id| atom_cols[atom_idx].contains(id));
            let Some(first) = members.next() else {
                continue;
            };
            has_multi_column_atom |= members.next().is_some();
            if let Some(column) = atom_output_column(memo, *atom, first) {
                let scalar = intern_output_column_ref(memo, &column, control)?;
                reps.push((atom_idx, scalar));
            }
        }
        if reps.len() >= 2 {
            out.push(EquiClass {
                columns: class.iter().collect(),
                reps,
                has_multi_column_atom,
            });
        }
    }
    Ok(out)
}

fn atom_output_column(
    memo: &Memo,
    atom: GroupId,
    column_id: ColumnId,
) -> Option<crate::common::OutputColumn> {
    memo.groups
        .get(atom)
        .and_then(|group| group.logical_props.as_ref())
        .and_then(|props| {
            props
                .output_columns
                .iter()
                .find(|column| column.column_id == column_id)
                .cloned()
        })
}

fn intern_output_column_ref(
    memo: &mut Memo,
    column: &crate::common::OutputColumn,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    memo.scalars
        .remember_source_column_display(column.column_id, None, column.name.clone());
    memo.scalars.intern_observed(
        ScalarNode::ColumnRef(column.column_id),
        column.value_type.clone(),
        control,
    )
}

fn collect_chain(
    memo: &Memo,
    group: GroupId,
    atoms: &mut Vec<GroupId>,
    predicates: &mut Vec<ScalarId>,
    chain_joins: &mut Vec<GroupId>,
) {
    let Some(expr) = memo.groups.get(group).and_then(|g| g.logical_exprs.first()) else {
        atoms.push(group);
        return;
    };
    match &expr.op {
        Operator::LogicalJoin(LogicalJoinOp {
            naa_author: _,
            join_type,
            condition,
        }) if matches!(join_type, JoinKind::Inner | JoinKind::Cross)
            && expr.children.len() == 2 =>
        {
            // This inner/cross join is part of the chain; record it so the
            // reorder pass can mark it reorder-owned (D2).
            chain_joins.push(group);
            collect_chain(memo, expr.children[0], atoms, predicates, chain_joins);
            collect_chain(memo, expr.children[1], atoms, predicates, chain_joins);
            if let Some(cond) = condition {
                predicates.extend(split_and_scalar(&memo.scalars, *cond));
            }
        }
        Operator::LogicalFilter(f)
            if expr.children.len() == 1 && is_inner_cross_join(memo, expr.children[0]) =>
        {
            // Absorb a filter sitting directly on an inner/cross join. The filter
            // group itself is not a join (JoinAssociativity never matches it), so
            // only the join below it is recorded as a chain join.
            predicates.extend(split_and_scalar(&memo.scalars, f.predicate));
            collect_chain(memo, expr.children[0], atoms, predicates, chain_joins);
        }
        // Any other operator (incl. LogicalProject and outer/semi joins) is an
        // opaque atom — the chain stops here.
        _ => atoms.push(group),
    }
}

fn is_inner_cross_join(memo: &Memo, group: GroupId) -> bool {
    memo.groups
        .get(group)
        .and_then(|g| g.logical_exprs.first())
        .is_some_and(|e| {
            matches!(
                &e.op,
                Operator::LogicalJoin(LogicalJoinOp { join_type, .. })
                    if matches!(join_type, JoinKind::Inner | JoinKind::Cross)
            )
        })
}

fn group_stats(memo: &Memo, group: GroupId) -> Statistics {
    memo.groups
        .get(group)
        .and_then(|g| g.logical_props.as_ref())
        .map(|p| Statistics {
            output_row_count: p.row_count,
            row_count_confidence: p.row_count_confidence,
            column_statistics: p.column_statistics.clone(),
        })
        .unwrap_or_else(|| Statistics {
            output_row_count: 1.0,
            row_count_confidence: Confidence::Fallback,
            column_statistics: HashMap::new(),
        })
}

/// Bitmask of atom indices whose columns the predicate references.
fn relation_mask(arena: &ScalarArena, pred: ScalarId, atom_cols: &[HashSet<ColumnId>]) -> u32 {
    let mut ids = HashSet::new();
    collect_scalar_column_ids(arena, pred, &mut ids);
    let mut mask = 0u32;
    for id in ids {
        for (i, cols) in atom_cols.iter().enumerate() {
            if cols.contains(&id) {
                mask |= 1u32 << i;
            }
        }
    }
    mask
}

fn split_and_scalar(arena: &ScalarArena, expr: ScalarId) -> Vec<ScalarId> {
    let mut out = Vec::new();
    split_and_scalar_inner(arena, expr, &mut out);
    out
}

fn split_and_scalar_inner(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ScalarId>) {
    match arena.node(expr) {
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            left,
            right,
            ..
        } => {
            split_and_scalar_inner(arena, *left, out);
            split_and_scalar_inner(arena, *right, out);
        }
        ScalarNode::Nested(inner) => split_and_scalar_inner(arena, *inner, out),
        _ => out.push(expr),
    }
}

fn collect_scalar_column_ids(arena: &ScalarArena, expr: ScalarId, out: &mut HashSet<ColumnId>) {
    match arena.node(expr) {
        ScalarNode::ColumnRef(id) => {
            if *id != ColumnId::UNSET {
                out.insert(*id);
            }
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
            collect_scalar_column_ids(arena, *left, out);
            collect_scalar_column_ids(arena, *right, out);
        }
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => collect_scalar_column_ids(arena, *child, out),
        ScalarNode::FunctionCall { args, .. } | ScalarNode::AggregateCall { args, .. } => {
            for arg in args {
                collect_scalar_column_ids(arena, *arg, out);
            }
            if let ScalarNode::AggregateCall { order_by, .. } = arena.node(expr) {
                for key in order_by {
                    collect_scalar_column_ids(arena, key.expr, out);
                }
            }
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            collect_scalar_column_ids(arena, *body, out);
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                collect_scalar_column_ids(arena, *operand, out);
            }
            for (when, then) in when_then {
                collect_scalar_column_ids(arena, *when, out);
                collect_scalar_column_ids(arena, *then, out);
            }
            if let Some(else_expr) = else_expr {
                collect_scalar_column_ids(arena, *else_expr, out);
            }
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                collect_scalar_column_ids(arena, *arg, out);
            }
            for part in partition_by {
                collect_scalar_column_ids(arena, *part, out);
            }
            for key in order_by {
                collect_scalar_column_ids(arena, key.expr, out);
            }
        }
    }
}

#[cfg(test)]
mod tests;
