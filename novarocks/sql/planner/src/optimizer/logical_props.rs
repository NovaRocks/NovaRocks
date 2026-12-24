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
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode};
use arrow::datatypes::DataType;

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
    props.equivalence_classes.retain_subset_of(output_ids);
}

fn output_id_set(output_columns: &[OutputColumn]) -> ColumnIdSet {
    ColumnIdSet::from_columns(output_columns.iter().map(|column| column.column_id))
}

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
    let mut out = Vec::new();
    collect_strict_column_equalities_inner(scalars, expr, &mut out);
    out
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

fn collect_strict_column_equalities_inner(
    scalars: &ScalarArena,
    expr: ScalarId,
    out: &mut Vec<(ColumnId, ColumnId)>,
) {
    if let Some((BinOp::Eq, [left, right])) =
        crate::common::binary_operator::scalar_comparison(scalars, expr)
        && let Some((left_id, right_id)) = substitutable_columns(scalars, left, right)
    {
        out.push((left_id, right_id));
        return;
    }
    match scalars.node(expr) {
        ScalarNode::Nested(inner) => collect_strict_column_equalities_inner(scalars, *inner, out),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => {
            collect_strict_column_equalities_inner(scalars, *left, out);
            collect_strict_column_equalities_inner(scalars, *right, out);
        }
        _ => {}
    }
}

#[derive(Clone, Debug)]
pub(crate) struct LiteralEquality {
    pub(crate) column_id: ColumnId,
    pub(crate) literal: ScalarId,
}

pub(crate) fn collect_literal_equalities(
    scalars: &ScalarArena,
    expr: ScalarId,
) -> Vec<LiteralEquality> {
    let mut out = Vec::new();
    collect_literal_equalities_inner(scalars, expr, &mut out);
    out
}

fn collect_literal_equalities_inner(
    scalars: &ScalarArena,
    expr: ScalarId,
    out: &mut Vec<LiteralEquality>,
) {
    if let Some((BinOp::Eq, [left, right])) =
        crate::common::binary_operator::scalar_comparison(scalars, expr)
        && [left, right].iter().all(|&operand| {
            crate::common::binary_operator::permits_equality_substitution(
                scalars.value_type(operand),
            )
        })
    {
        match (scalars.node(left), scalars.node(right)) {
            (
                ScalarNode::ColumnRef(column_id),
                ScalarNode::Literal(_) | ScalarNode::Constant(_),
            ) if *column_id != ColumnId::UNSET => {
                out.push(LiteralEquality {
                    column_id: *column_id,
                    literal: right,
                });
            }
            (
                ScalarNode::Literal(_) | ScalarNode::Constant(_),
                ScalarNode::ColumnRef(column_id),
            ) if *column_id != ColumnId::UNSET => {
                out.push(LiteralEquality {
                    column_id: *column_id,
                    literal: left,
                });
            }
            _ => {}
        }
        return;
    }
    match scalars.node(expr) {
        ScalarNode::Nested(inner) => collect_literal_equalities_inner(scalars, *inner, out),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => {
            collect_literal_equalities_inner(scalars, *left, out);
            collect_literal_equalities_inner(scalars, *right, out);
        }

        _ => {}
    }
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

pub(crate) fn make_eq_literal_predicate(
    functions: &dyn crate::compiler::SqlFunctionCatalog,
    arena: &mut ScalarArena,
    column: &OutputColumn,
    literal: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    let left = make_column_ref_expr(arena, column, control)?;
    crate::optimizer::scalar::intern_scalar_operator(
        functions,
        arena,
        novarocks_scalar_types::OperatorFunction::Equal,
        [left, literal],
        novarocks_scalar_types::DecimalOverflowPolicy::OutputNull,
        control,
    )
}

pub(crate) fn combine_with_and(
    arena: &mut ScalarArena,
    predicates: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    let mut predicates = predicates.into_iter();
    let Some(mut left) = predicates.next() else {
        return Ok(None);
    };
    for right in predicates {
        left = arena.intern_observed(
            ScalarNode::BooleanConnective {
                left,
                op: crate::common::BooleanOp::And,
                right,
            },
            novarocks_scalar_types::FunctionValueType::new(
                DataType::Boolean,
                arena.nullable(left) || arena.nullable(right),
            ),
            control,
        )?;
    }
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    Ok(Some(left))
}

/// Compare literal leaves without rendering payloads or source pool identities.
/// Syntax leaves retain their existing representation-sensitive rules; they do
/// not implicitly equal materialized constants during this migration stage.
pub(crate) fn literal_equal_observed(
    left_arena: &ScalarArena,
    left: ScalarId,
    right_arena: &ScalarArena,
    right: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    use crate::compiler::SqlCompileError;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result = (|| {
        let same_type = left_arena
            .value_type(left)
            .exactly_equals_observed::<novarocks_functions::ConstantError>(
                right_arena.value_type(right),
                || work.step().map_err(Into::into),
            )
            .map_err(SqlCompileError::from)?;
        if !same_type {
            return Ok(false);
        }
        let equal = match (left_arena.node(left), right_arena.node(right)) {
            (ScalarNode::Constant(left), ScalarNode::Constant(right)) => {
                work.flush()?;
                left.equals_observed(right, CompilePhase::Validate, work.control())?
            }
            (
                ScalarNode::Literal(HashableLiteral(left)),
                ScalarNode::Literal(HashableLiteral(right)),
            ) => {
                use crate::common::LiteralValue;
                match (left, right) {
                    (LiteralValue::Float(left), LiteralValue::Float(right)) => {
                        // Old syntax signatures rendered every NaN as NaN, but
                        // retained the sign of zero. This is not CV equality.
                        (left.is_nan() && right.is_nan()) || left.to_bits() == right.to_bits()
                    }
                    (LiteralValue::String(left), LiteralValue::String(right))
                    | (LiteralValue::Decimal(left), LiteralValue::Decimal(right)) => {
                        equal_literal_bytes(left.as_bytes(), right.as_bytes(), &mut work)?
                    }
                    (LiteralValue::Binary(left), LiteralValue::Binary(right)) => {
                        equal_literal_bytes(left, right, &mut work)?
                    }
                    (left, right) => left == right,
                }
            }
            _ => false,
        };
        work.step()?;
        Ok(equal)
    })();
    if matches!(
        &result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

fn equal_literal_bytes(
    left: &[u8],
    right: &[u8],
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<bool, crate::compiler::SqlCompileError> {
    let same_len = left.len() == right.len();
    work.step()?;
    if !same_len {
        return Ok(false);
    }
    for (left, right) in left.chunks(1024).zip(right.chunks(1024)) {
        let equal = left == right;
        work.step()?;
        if !equal {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests;
