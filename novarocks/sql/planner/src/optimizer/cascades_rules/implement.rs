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

//! Implementation rules: logical operator -> physical operator(s).
//!
//! Each struct implements the `Rule` trait. The `apply` method constructs the
//! physical variant of the matched logical operator, preserving child GroupIds.

use std::collections::HashSet;

use novarocks_scalar_types::JoinKeyMatch;

use crate::column_id::ColumnId;
use crate::common::{JoinKind, OutputColumn};
use crate::optimizer::derive::check_order_columns;
use crate::optimizer::hash_join_key::{
    KeySource, ScalarHashJoinEqCondition, comparison_key, orient_eq_pair, place_hash_join_key,
    safe_key_operand,
};
use crate::optimizer::memo::{GroupId, MExpr, Memo};
use crate::optimizer::operator::*;
use crate::optimizer::rule::{NewExpr, Rule, RuleType};
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;

pub(super) fn get_group_column_ids(memo: &Memo, group_id: GroupId) -> HashSet<ColumnId> {
    memo.groups
        .get(group_id)
        .and_then(|g| g.logical_props.as_ref())
        .map(|props| {
            props
                .output_columns
                .iter()
                .map(|c| c.column_id)
                .filter(|id| *id != ColumnId::UNSET)
                .collect()
        })
        .unwrap_or_default()
}

/// True if `expr` contains at least one ColumnRef. Used to decide whether a
/// side of an `Eq` predicate could be a join key (vs. a constant filter).
pub(super) fn expr_has_column_ref(arena: &ScalarArena, expr: ScalarId) -> bool {
    scalar_expr::collect_column_ids_strict(arena, expr).is_some_and(|ids| !ids.is_empty())
}

/// Recursively flatten top-level AND nodes and classify each conjunct as
/// either an equality pair or a residual predicate.
fn collect_conjuncts(
    arena: &ScalarArena,
    expr: ScalarId,
    eq_pairs: &mut Vec<ScalarHashJoinEqCondition>,
    others: &mut Vec<ScalarId>,
) {
    for conjunct in crate::optimizer::scalar_expr::conjuncts(arena, expr) {
        match comparison_key(arena, conjunct) {
            Some(pair)
                if expr_has_column_ref(arena, pair.left)
                    && expr_has_column_ref(arena, pair.right) =>
            {
                eq_pairs.push(pair)
            }
            _ => others.push(conjunct),
        }
    }
}

/// The interned definition includes the original comparison binding,
/// ordered operands, and every operand and result type.
fn eq_pair_matches(a: &ScalarHashJoinEqCondition, b: &ScalarHashJoinEqCondition) -> bool {
    a.origin == b.origin
}

/// Try to extract common equality conditions from an OR expression.
///
/// Given `(A AND x=y AND B) OR (C AND x=y AND D)`, extracts `(x, y)` as
/// a common eq pair and rewrites the expression to `(A AND B) OR (C AND D)`.
///
/// Returns `(common_eq_pairs, rewritten_or_condition)`.
fn try_extract_common_eq_from_or(
    arena: &mut ScalarArena,
    expr: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<(Vec<ScalarHashJoinEqCondition>, Option<ScalarId>), crate::compiler::SqlCompileError> {
    let mut branches = Vec::new();
    scalar_expr::split_disjuncts(arena, expr, &mut branches);
    if branches.len() < 2 {
        return Ok((vec![], Some(expr)));
    }

    // For each branch, extract eq pairs and residual.
    let mut branch_eqs: Vec<Vec<ScalarHashJoinEqCondition>> = Vec::new();
    let mut branch_others: Vec<Vec<ScalarId>> = Vec::new();
    for branch in &branches {
        let mut eqs = Vec::new();
        let mut others = Vec::new();
        collect_conjuncts(arena, *branch, &mut eqs, &mut others);
        branch_eqs.push(eqs);
        branch_others.push(others);
    }

    // Find eq pairs that appear in ALL branches.
    let first_eqs = &branch_eqs[0];
    let mut common: Vec<ScalarHashJoinEqCondition> = Vec::new();
    for eq in first_eqs {
        if branch_eqs[1..]
            .iter()
            .all(|branch| branch.iter().any(|b| eq_pair_matches(eq, b)))
        {
            common.push(eq.clone());
        }
    }

    if common.is_empty() {
        return Ok((vec![], Some(expr)));
    }

    // Rewrite each branch: remove the common eq pairs, recombine.
    let mut rewritten_branches = Vec::new();
    for (eqs, others) in branch_eqs.iter().zip(branch_others.iter()) {
        let mut remaining_parts: Vec<ScalarId> = others.clone();
        for eq in eqs {
            if !common.iter().any(|c| eq_pair_matches(c, eq)) {
                // Keep non-common eq pairs as regular conjuncts.
                remaining_parts.push(eq.origin);
            }
        }
        if let Some(branch_expr) = scalar_expr::combine_conjuncts(arena, remaining_parts, control)?
        {
            rewritten_branches.push(branch_expr);
        }
        // If a branch becomes empty (only common eqs), skip it — it
        // effectively becomes TRUE, making the whole OR always true for
        // matched eq keys.  We represent this by omitting the branch.
    }

    let rewritten = if rewritten_branches.len() == branches.len() {
        scalar_expr::combine_disjuncts(arena, rewritten_branches, control)?
    } else {
        // Some branches were pure eq-only; the entire OR condition is
        // satisfied whenever the common equalities hold.
        None
    };

    Ok((common, rewritten))
}

// ===========================================================================
// Implementation rule structs
// ===========================================================================

// ---------------------------------------------------------------------------
// 1. ScanToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct ScanToPhysical;

impl Rule for ScanToPhysical {
    fn name(&self) -> &str {
        "ScanToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalScan(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalScan(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalScan(ScanOp {
                database: op.database.clone(),
                table: op.table.clone(),
                alias: op.alias.clone(),
                stats_ref: op.stats_ref,
                columns: op.columns.clone(),
                predicates: op.predicates.clone(),
                required_columns: op.required_columns.clone(),
                // Propagated from the logical scan so that MvRewrite-injected
                // scans carry the annotation through to the physical plan.
                mv_rewritten_from: op.mv_rewritten_from.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 2. FilterToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct FilterToPhysical;

impl Rule for FilterToPhysical {
    fn name(&self) -> &str {
        "FilterToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalFilter(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalFilter(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalFilter(FilterOp {
                predicate: op.predicate,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 3. ProjectToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct ProjectToPhysical;

impl Rule for ProjectToPhysical {
    fn name(&self) -> &str {
        "ProjectToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalProject(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalProject(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalProject(ProjectOp {
                items: op.items.clone(),
                output_qualifier: op.output_qualifier.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 4. JoinToHashJoin
// ---------------------------------------------------------------------------

pub(crate) struct JoinToHashJoin;

/// Rule name that lets `JoinToHashJoin` also offer the preserved side as the
/// build. Without it every join keeps its default side. Both forms come from
/// one application, so its time is reported under `JoinToHashJoin`.
pub(crate) const CHOOSE_BUILD_SIDE: &str = "ChooseHashJoinBuildSide";

type ScalarJoinCondition =
    novarocks_physical_plan::HashJoinCondition<Vec<PhysicalHashJoinEqCondition>, ScalarId>;

/// Only the bound value comparison can supply member keys. Equality
/// predicates in the eligibility expression partition the candidate set.
fn null_aware_hash_condition(
    op: &LogicalJoinOp,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    arena: &mut ScalarArena,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarJoinCondition>, crate::compiler::SqlCompileError> {
    let Some(author) = &op.naa_author else {
        return Ok(None);
    };
    let mut comparisons = Vec::new();
    let mut comparison_rest = Vec::new();
    collect_conjuncts(
        arena,
        author.comparison,
        &mut comparisons,
        &mut comparison_rest,
    );
    if comparisons.is_empty() || !comparison_rest.is_empty() {
        return Ok(None);
    }
    let mut value_equal_keys = Vec::new();
    for pair in comparisons {
        if !pair.safe_to_derive(arena) {
            return Ok(None);
        }
        let Some(mut pair) =
            crate::optimizer::hash_join_key::orient_eq_pair(pair, arena, left_ids, right_ids)
        else {
            return Ok(None);
        };
        control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
        // The lookup groups identical keys. Equal may need a second check
        // on a matching candidate, especially for NaN and nested NULLs.
        pair.null_safe = false;
        if pair.match_relation == JoinKeyMatch::IeeeFloat {
            pair.match_relation = JoinKeyMatch::Grouping;
        }
        let ty = arena.value_type(pair.left);
        if !pair.match_relation.supports_hash_mark(ty)
            || ty.value_type().kind() != arena.value_type(pair.right).value_type().kind()
        {
            return Ok(None);
        }
        value_equal_keys.push(pair.physical(arena));
    }
    let mut scope_keys = Vec::new();
    let mut remaining = Vec::new();
    if let Some(eligibility) = author.eligibility {
        let mut conjuncts = Vec::new();
        scalar_expr::split_conjuncts(arena, eligibility, &mut conjuncts);
        for conjunct in conjuncts {
            control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
            // Eligibility requires TRUE. An ordinary nullable equality
            // excludes UNKNOWN from the scope without changing C's NULLs.
            if let Some(pair) = comparison_key(arena, conjunct)
                && let Some(pair) = place_hash_join_key(
                    arena,
                    pair,
                    KeySource::DerivedOrNullAware,
                    left_ids,
                    right_ids,
                    control,
                )?
            {
                scope_keys.push(pair.physical(arena));
            } else {
                remaining.push(conjunct);
            }
        }
    }
    let eligibility = if scope_keys.is_empty() {
        author.eligibility
    } else {
        scalar_expr::combine_conjuncts(arena, remaining, control)?
    };
    Ok(Some(
        novarocks_physical_plan::HashJoinCondition::NullAwareEqual {
            member_relation: author.member_relation,
            value_equal_keys,
            scope_keys,
            eligibility,
        },
    ))
}

/// Prove a placement from the original ordinary TruthOnly condition.
fn ordinary_hash_condition(
    condition: ScalarId,
    arena: &mut ScalarArena,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    inputs: [&[OutputColumn]; 2],
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarJoinCondition>, crate::compiler::SqlCompileError> {
    let mut conjuncts = Vec::new();
    scalar_expr::split_conjuncts(arena, condition, &mut conjuncts);
    let mut keys = Vec::new();
    let mut residual = Vec::new();
    for conjunct in conjuncts {
        control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
        let pair = match comparison_key(arena, conjunct) {
            Some(pair) if pair.match_relation == JoinKeyMatch::JsonCanonical => {
                place_json_join_key(arena, pair, left_ids, right_ids, inputs)
            }
            Some(pair) => place_hash_join_key(
                arena,
                pair,
                KeySource::OrdinaryConjunct,
                left_ids,
                right_ids,
                control,
            )?,
            None => None,
        };
        if let Some(pair) = pair {
            keys.push(pair);
        } else {
            residual.push(conjunct);
        }
    }
    // Retain the original total AND/OR path. Factoring inside a condition
    // that can raise is not licensed by the outer TruthOnly proof.
    if keys.is_empty() && arena.effects(condition).can_share() {
        let mut rewritten = Vec::new();
        for part in residual {
            let (common, remaining) = try_extract_common_eq_from_or(arena, part, control)?;
            let mut placed = Vec::new();
            for pair in common {
                let Some(pair) = place_hash_join_key(
                    arena,
                    pair,
                    KeySource::DerivedOrNullAware,
                    left_ids,
                    right_ids,
                    control,
                )?
                else {
                    placed.clear();
                    break;
                };
                placed.push(pair);
            }
            if placed.is_empty() {
                rewritten.push(part);
            } else {
                keys.extend(placed);
                rewritten.extend(remaining);
            }
        }
        residual = rewritten;
    }
    if keys.is_empty() {
        return Ok(None);
    }
    Ok(Some(novarocks_physical_plan::HashJoinCondition::Ordinary {
        keys: keys.into_iter().map(|eq| eq.physical(arena)).collect(),
        residual: scalar_expr::combine_conjuncts(arena, residual, control)?,
    }))
}

/// Ordinary JSON equality may authorize a hidden key only over its two
/// original, already available input values. These projections may run
/// before pairing, so a computed or NULL-widened operand is left residual.
fn place_json_join_key(
    arena: &ScalarArena,
    pair: ScalarHashJoinEqCondition,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    inputs: [&[OutputColumn]; 2],
) -> Option<ScalarHashJoinEqCondition> {
    let pair = orient_eq_pair(pair, arena, left_ids, right_ids)?;
    if !safe_key_operand(arena, pair.origin) {
        return None;
    }
    [pair.left, pair.right]
        .into_iter()
        .zip(inputs)
        .all(|(operand, outputs)| {
            let ScalarNode::ColumnRef(id) = arena.node(operand) else {
                return false;
            };
            let mut columns = outputs
                .iter()
                .filter(|column| column.column_id == *id)
                .peekable();
            columns.peek().is_some()
                && columns.all(|column| &column.value_type == arena.value_type(operand))
        })
        .then_some(pair)
}

fn choose_hash_join(
    op: &LogicalJoinOp,
    children: &[GroupId],
    memo: &mut Memo,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<PhysicalHashJoinOp>, crate::compiler::SqlCompileError> {
    let ([left, right], Some(condition), Some(build_side)) = (
        children,
        op.condition,
        crate::optimizer::operator::default_hash_join_build_side(op.join_type),
    ) else {
        return Ok(None);
    };
    let left_ids = get_group_column_ids(memo, *left);
    let right_ids = get_group_column_ids(memo, *right);
    let condition = if op.naa_author.is_some() {
        null_aware_hash_condition(op, &left_ids, &right_ids, &mut memo.scalars, control)?
    } else {
        let inputs = [*left, *right].map(|input| {
            memo.groups[input]
                .logical_props
                .as_ref()
                .map_or(&[][..], |props| props.output_columns.as_slice())
        });
        ordinary_hash_condition(
            condition,
            &mut memo.scalars,
            &left_ids,
            &right_ids,
            inputs,
            control,
        )?
    };
    Ok(condition.map(|condition| PhysicalHashJoinOp {
        join_type: op.join_type,
        build_side,
        distribution: JoinDistribution::Unknown,
        condition,
    }))
}

fn project_join_side(
    memo: &mut Memo,
    group: GroupId,
    hash: &mut PhysicalHashJoinOp,
    side: novarocks_physical_plan::JoinSide,
    mixed_keys: bool,
    join_output: Option<&[OutputColumn]>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<GroupId, crate::compiler::SqlCompileError> {
    use crate::optimizer::logical_props::{derive_for_group, make_column_ref_expr};
    use novarocks_physical_plan::JoinSide;
    use novarocks_scalar_types::CompilePhase;

    let residual = *hash.condition.residual();
    let keys = hash.condition.keys_mut();
    let needs_projection = |key: &PhysicalHashJoinEqCondition, arena: &ScalarArena| {
        let operand = match side {
            JoinSide::Left => key.left,
            JoinSide::Right => key.right,
        };
        key.match_relation == JoinKeyMatch::JsonCanonical
            || (mixed_keys && !matches!(arena.node(operand), ScalarNode::ColumnRef(_)))
    };
    if !keys.iter().any(|key| needs_projection(key, &memo.scalars)) {
        return Ok(group);
    }
    let Some(props) = memo.groups[group].logical_props.clone() else {
        return Err("Hash join input is missing its proved output columns"
            .to_owned()
            .into());
    };
    let input_stats = props.statistics();
    let mut generated = Vec::new();
    for (ordinal, key) in keys.iter_mut().enumerate() {
        control.checkpoint(CompilePhase::Validate, 1)?;
        if !needs_projection(key, &memo.scalars) {
            continue;
        }
        let (operand, private) = match side {
            JoinSide::Left => (&mut key.left, &mut key.facts.private_left),
            JoinSide::Right => (&mut key.right, &mut key.facts.private_right),
        };
        let (expr, name) = if key.match_relation == JoinKeyMatch::JsonCanonical {
            let catalog = memo
                .function_catalog
                .as_deref()
                .expect("function catalog must be installed before join implementation");
            let expr = crate::optimizer::scalar::intern_json_canonical_key_projection(
                catalog,
                &mut memo.scalars,
                *operand,
                control,
            )?;
            (expr, format!("__json_join_key_{ordinal}"))
        } else {
            (*operand, format!("__join_key_{ordinal}"))
        };
        let value_type = memo.scalars.value_type(expr).clone();
        let column = OutputColumn {
            column_id: memo.factory.create(None, name.clone(), value_type.clone()),
            name,
            value_type,
            is_internal: true,
        };
        *private = Some(column.column_id);
        *operand = make_column_ref_expr(&mut memo.scalars, &column, control)?;
        generated.push((column, expr));
    }

    // Key expressions consume their sources below this projection. Above it,
    // only the actual comparisons, residual and published values need slots.
    let mut needed: HashSet<_> = match join_output {
        Some(output) => output.iter().map(|column| column.column_id).collect(),
        None if matches!(
            (hash.join_type, side),
            (JoinKind::LeftSemi | JoinKind::LeftAnti, JoinSide::Right)
                | (JoinKind::RightSemi | JoinKind::RightAnti, JoinSide::Left)
        ) =>
        {
            HashSet::new()
        }
        None => props.row_layout.iter().copied().collect(),
    };
    if let Some(predicate) = residual {
        needed.extend(scalar_expr::collect_column_ids(&memo.scalars, predicate));
    }
    for key in keys {
        let operand = match side {
            JoinSide::Left => key.left,
            JoinSide::Right => key.right,
        };
        needed.extend(scalar_expr::collect_column_ids(&memo.scalars, operand));
    }
    let mut outputs = props.output_columns;
    outputs.retain(|column| needed.contains(&column.column_id));
    let mut items = Vec::with_capacity(outputs.len() + generated.len());
    for column in &outputs {
        items.push(ScalarProjectItem {
            expr: make_column_ref_expr(&mut memo.scalars, column, control)?,
            output_name: column.name.clone(),
            output_column_id: column.column_id,
            expr_display: None,
        });
    }
    for (column, expr) in generated {
        items.push(ScalarProjectItem {
            expr,
            output_name: column.name.clone(),
            output_column_id: column.column_id,
            expr_display: None,
        });
        outputs.push(column);
    }
    let mut stats = crate::optimizer::stats::project_statistics(&memo.scalars, input_stats, &items);
    stats.row_count_confidence = props.row_count_confidence;
    let projected = memo.new_group(MExpr {
        id: memo.next_expr_id(),
        op: Operator::PhysicalProject(ProjectOp {
            items,
            output_qualifier: None,
        }),
        children: vec![group],
    });
    memo.groups[projected].logical_props = Some(derive_for_group(memo, projected, outputs, stats));
    Ok(projected)
}

impl Rule for JoinToHashJoin {
    fn name(&self) -> &str {
        "JoinToHashJoin"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalJoin(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalJoin(op) = &expr.op else {
            return Ok(vec![]);
        };
        let Some(mut hash) = choose_hash_join(op, &expr.children, memo, control)? else {
            return Ok(vec![]);
        };
        // Design: ADR-0471 (docs/adr/ADR-0471-build-either-side-of-preserving-joins.md)
        // Judge the complete condition before any key moves below the join.
        // Either side meets the same pairs, so an error may surface in both.
        let preserved_build =
            crate::optimizer::operator::preserved_hash_join_build_side(op.join_type).filter(|_| {
                memo.hash_join_build_side_choice
                    && op.condition.is_some_and(|condition| {
                        crate::optimizer::join_graph::conditions_can_move(
                            &memo.scalars,
                            &[condition],
                        )
                    })
            });
        let mut children = expr.children.clone();
        if let novarocks_physical_plan::HashJoinCondition::Ordinary { keys, .. } = &hash.condition {
            use crate::optimizer::derive::hash_join::shuffle_join_eq_condition_is_supported;
            use novarocks_physical_plan::JoinSide;
            // Only materialize ordinary expressions to preserve an existing
            // partitionable key. A lone widening cast keeps its old alternatives.
            let mixed_keys = keys.len() > 1
                && keys.iter().any(|key| {
                    key.match_relation == JoinKeyMatch::JsonCanonical
                        || shuffle_join_eq_condition_is_supported(&memo.scalars, key)
                });
            for (index, side) in [JoinSide::Left, JoinSide::Right].into_iter().enumerate() {
                children[index] = project_join_side(
                    memo,
                    children[index],
                    &mut hash,
                    side,
                    mixed_keys,
                    op.output_columns.as_deref(),
                    control,
                )?;
            }
        }
        let preserved = preserved_build.map(|build_side| NewExpr {
            op: Operator::PhysicalHashJoin(PhysicalHashJoinOp {
                build_side,
                ..hash.clone()
            }),
            children: children.clone(),
        });
        // The default side comes first and keeps equal costs.
        Ok([NewExpr {
            op: Operator::PhysicalHashJoin(hash),
            children,
        }]
        .into_iter()
        .chain(preserved)
        .collect())
    }
}

pub(crate) struct JoinToNestLoop;

impl Rule for JoinToNestLoop {
    fn name(&self) -> &str {
        "JoinToNestLoop"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalJoin(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalJoin(op) = &expr.op else {
            return Ok(vec![]);
        };
        if memo.hash_join_enabled && choose_hash_join(op, &expr.children, memo, control)?.is_some()
        {
            return Ok(vec![]);
        }
        let (member, condition) = if let Some(author) = &op.naa_author {
            let (_, [probe, build]) =
                crate::common::binary_operator::scalar_operands(&memo.scalars, author.comparison)
                    .ok_or("membership requires one complete comparison")?;
            (
                Some(novarocks_physical_plan::NestLoopMember {
                    probe,
                    build,
                    member_relation: author.member_relation,
                }),
                author.eligibility,
            )
        } else {
            (None, op.condition)
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalNestLoopJoin(PhysicalNestLoopJoinOp {
                member,
                join_type: op.join_type,
                condition,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 6. AggToHashAgg
// ---------------------------------------------------------------------------

pub(crate) struct AggToHashAgg;

impl Rule for AggToHashAgg {
    fn name(&self) -> &str {
        "AggToHashAgg"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalAggregate(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalAggregate(op) = &expr.op else {
            return Ok(Vec::new());
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalHashAggregate(PhysicalHashAggregateOp {
                mode: op.stage.to_physical_mode(),
                group_by: op.group_by.clone(),
                aggregates: op.aggregates.clone(),
                output_layout: op.output_layout.clone(),
                output_columns: op.output_columns.clone(),
                state_inputs: op.state_inputs.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 7. SortToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct SortToPhysical;

impl Rule for SortToPhysical {
    fn name(&self) -> &str {
        "SortToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalSort(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalSort(op) = &expr.op else {
            return Ok(vec![]);
        };
        check_order_columns(&memo.scalars, op.items.iter().map(|key| &key.expr))?;
        Ok(vec![NewExpr {
            op: Operator::PhysicalSort(SortOp {
                items: op.items.clone(),
                // Propagate the analytic-partition tag through Logical→Physical
                // so the optimizer's required-distribution logic can see it.
                analytic_partition_exprs: op.analytic_partition_exprs.clone(),
                partition_limit: op.partition_limit,
                topn_type: op.topn_type,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 8. LimitToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct LimitToPhysical;

impl Rule for LimitToPhysical {
    fn name(&self) -> &str {
        "LimitToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalLimit(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalLimit(op) = &expr.op else {
            return Ok(vec![]);
        };
        // Yield only to an implementable equivalent TopN. Diagnostic rule
        // switches and per-partition sorts still require a real Limit.
        if let [child] = expr.children.as_slice()
            && memo.groups[*child].logical_exprs.iter().any(|m| {
                matches!(&m.op, Operator::LogicalSort(sort) if memo.order_policy.can_convert(op.limit, sort.partition_limit))
            })
        {
            return Ok(vec![]);
        }

        Ok(vec![NewExpr {
            op: Operator::PhysicalLimit(LimitOp {
                requires_order: op.requires_order,
                limit: op.limit,
                with_ties: op.with_ties,
                offset: op.offset,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// AssertOneRowToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct AssertOneRowToPhysical;

impl Rule for AssertOneRowToPhysical {
    fn name(&self) -> &str {
        "AssertOneRowToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalAssertOneRow(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalAssertOneRow(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalAssertOneRow(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 8b. TopNToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct TopNToPhysical;

impl Rule for TopNToPhysical {
    fn name(&self) -> &str {
        "TopNToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTopN(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalTopN(op) = &expr.op else {
            return Ok(vec![]);
        };
        check_order_columns(&memo.scalars, op.items.iter().map(|key| &key.expr))?;
        Ok(vec![NewExpr {
            op: Operator::PhysicalTopN(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 9. WindowToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct WindowToPhysical;

impl Rule for WindowToPhysical {
    fn name(&self) -> &str {
        "WindowToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalWindow(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalWindow(op) = &expr.op else {
            return Ok(vec![]);
        };
        if expr.children.len() != 1 {
            return Ok(vec![]);
        }
        if let Some(call) = op.window_exprs.first() {
            check_order_columns(
                &memo.scalars,
                call.partition_by
                    .iter()
                    .chain(call.order_by.iter().map(|key| &key.expr)),
            )?;
        }
        // Search enforces co-location for the surviving group, and the whole
        // order when there is no effective partition. The order inside a
        // partition depends on the selected child and the target Task width.
        Ok(vec![NewExpr {
            op: Operator::PhysicalWindow(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

pub(crate) struct RowPatternToPhysical;

impl Rule for RowPatternToPhysical {
    fn name(&self) -> &str {
        "RowPatternToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalRowPattern(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalRowPattern(op) = &expr.op else {
            return Ok(vec![]);
        };
        check_order_columns(
            &memo.scalars,
            op.spec
                .partition_by
                .iter()
                .chain(op.spec.order_by.iter().map(|key| &key.expr)),
        )?;
        // Like a window group: search colocates each partition and the winner
        // selects the local ordering.
        Ok(vec![NewExpr {
            op: Operator::PhysicalRowPattern(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 10. CTEAnchorToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct CTEAnchorToPhysical;

impl Rule for CTEAnchorToPhysical {
    fn name(&self) -> &str {
        "CTEAnchorToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalCTEAnchor(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalCTEAnchor(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalCTEAnchor(CTEAnchorOp { cte_id: op.cte_id }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 11. CTEProduceToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct CTEProduceToPhysical;

impl Rule for CTEProduceToPhysical {
    fn name(&self) -> &str {
        "CTEProduceToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalCTEProduce(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalCTEProduce(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalCTEProduce(CTEProduceOp {
                cte_id: op.cte_id,
                output_columns: op.output_columns.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 12. CTEConsumeToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct CTEConsumeToPhysical;

impl Rule for CTEConsumeToPhysical {
    fn name(&self) -> &str {
        "CTEConsumeToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalCTEConsume(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalCTEConsume(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalCTEConsume(CTEConsumeOp {
                cte_id: op.cte_id,
                alias: op.alias.clone(),
                output_columns: op.output_columns.clone(),
                producer_column_ids: op.producer_column_ids.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 13. RepeatToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct RepeatToPhysical;

impl Rule for RepeatToPhysical {
    fn name(&self) -> &str {
        "RepeatToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalRepeat(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalRepeat(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalRepeat(RepeatOp {
                repeat_column_ref_list: op.repeat_column_ref_list.clone(),
                repeat_column_ref_ids: op.repeat_column_ref_ids.clone(),
                all_rollup_columns: op.all_rollup_columns.clone(),
                all_rollup_column_ids: op.all_rollup_column_ids.clone(),
                grouping_key_aliases: op.grouping_key_aliases.clone(),
                grouping_fn_args: op.grouping_fn_args.clone(),
                grouping_fn_arg_ids: op.grouping_fn_arg_ids.clone(),
                grouping_fn_ids: op.grouping_fn_ids.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 14. ChangeEventExpandToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct ChangeEventExpandToPhysical;

impl Rule for ChangeEventExpandToPhysical {
    fn name(&self) -> &str {
        "ChangeEventExpandToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalChangeEventExpand(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalChangeEventExpand(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalChangeEventExpand(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// Content application has one exact two-input placement.
pub(crate) struct ContentApplyToPhysical;

impl Rule for ContentApplyToPhysical {
    fn name(&self) -> &str {
        "ContentApplyToPhysical"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalContentApply(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalContentApply(op) = &expr.op else {
            return Ok(Vec::new());
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalContentApply(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

pub(crate) struct PersistentGroupingHashToPhysical;

impl Rule for PersistentGroupingHashToPhysical {
    fn name(&self) -> &str {
        "PersistentGroupingHashToPhysical"
    }

    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }

    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalPersistentGroupingHash(_))
    }

    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalPersistentGroupingHash(op) = &expr.op else {
            return Ok(Vec::new());
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalPersistentGroupingHash(op.clone()),
            children: expr.children.clone(),
        }])
    }
}

// 15. UnionToPhysical
// ---------------------------------------------------------------------------

fn refresh_set_op_child_output_columns(
    memo: &Memo,
    children: &[GroupId],
    output_len: usize,
    fallback: &[Vec<OutputColumn>],
) -> Vec<Vec<OutputColumn>> {
    children
        .iter()
        .enumerate()
        .map(|(idx, child)| {
            let current = memo
                .groups
                .get(*child)
                .and_then(|group| group.logical_props.as_ref())
                .map(|props| props.output_columns.clone());
            match current {
                Some(columns) if columns.len() == output_len => columns,
                _ => fallback.get(idx).cloned().unwrap_or_default(),
            }
        })
        .collect()
}

pub(crate) struct UnionToPhysical;

impl Rule for UnionToPhysical {
    fn name(&self) -> &str {
        "UnionToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalUnion(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalUnion(op) = &expr.op else {
            return Ok(vec![]);
        };
        let child_output_columns = refresh_set_op_child_output_columns(
            memo,
            &expr.children,
            op.output_columns.len(),
            &op.child_output_columns,
        );
        Ok(vec![NewExpr {
            op: Operator::PhysicalUnion(UnionOp {
                all: op.all,
                output_columns: op.output_columns.clone(),
                child_output_columns,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 15. IntersectToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct IntersectToPhysical;

impl Rule for IntersectToPhysical {
    fn name(&self) -> &str {
        "IntersectToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalIntersect(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalIntersect(op) = &expr.op else {
            return Ok(vec![]);
        };
        let child_output_columns = refresh_set_op_child_output_columns(
            memo,
            &expr.children,
            op.output_columns.len(),
            &op.child_output_columns,
        );
        Ok(vec![NewExpr {
            op: Operator::PhysicalIntersect(IntersectOp {
                all: op.all,
                output_columns: op.output_columns.clone(),
                child_output_columns,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 15. ExceptToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct ExceptToPhysical;

impl Rule for ExceptToPhysical {
    fn name(&self) -> &str {
        "ExceptToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalExcept(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalExcept(op) = &expr.op else {
            return Ok(vec![]);
        };
        let child_output_columns = refresh_set_op_child_output_columns(
            memo,
            &expr.children,
            op.output_columns.len(),
            &op.child_output_columns,
        );
        Ok(vec![NewExpr {
            op: Operator::PhysicalExcept(ExceptOp {
                all: op.all,
                output_columns: op.output_columns.clone(),
                child_output_columns,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 16. ValuesToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct ValuesToPhysical;

impl Rule for ValuesToPhysical {
    fn name(&self) -> &str {
        "ValuesToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalValues(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalValues(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalValues(ValuesOp {
                rows: op.rows.clone(),
                columns: op.columns.clone(),
            }),
            children: expr.children.clone(),
        }])
    }
}

/// Declaration-only metadata leaf; connector completion supplies data later.
pub(crate) struct SystemTableToPhysical;
impl Rule for SystemTableToPhysical {
    fn name(&self) -> &str {
        "SystemTableToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalSystemTable(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        _control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let Operator::LogicalSystemTable(table) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalSystemTable(table.clone()),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 17. GenerateSeriesToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct GenerateSeriesToPhysical;

impl Rule for GenerateSeriesToPhysical {
    fn name(&self) -> &str {
        "GenerateSeriesToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalGenerateSeries(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalGenerateSeries(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalGenerateSeries(GenerateSeriesOp {
                start: op.start,
                end: op.end,
                step: op.step,
                column_name: op.column_name.clone(),
                alias: op.alias.clone(),
                output_column_id: op.output_column_id,
            }),
            children: expr.children.clone(),
        }])
    }
}

// ---------------------------------------------------------------------------
// 18. TableFunctionToPhysical
// ---------------------------------------------------------------------------

pub(crate) struct TableFunctionToPhysical;

impl Rule for TableFunctionToPhysical {
    fn name(&self) -> &str {
        "TableFunctionToPhysical"
    }
    fn rule_type(&self) -> RuleType {
        RuleType::Implementation
    }
    fn matches(&self, op: &Operator) -> bool {
        matches!(op, Operator::LogicalTableFunction(_))
    }
    fn apply(
        &self,
        expr: &MExpr,
        _memo: &mut Memo,
        control: &dyn novarocks_scalar_types::PureCompileControl,
    ) -> Result<Vec<NewExpr>, crate::compiler::SqlCompileError> {
        let _ = control;

        let Operator::LogicalTableFunction(op) = &expr.op else {
            return Ok(vec![]);
        };
        Ok(vec![NewExpr {
            op: Operator::PhysicalTableFunction(TableFunctionOp {
                function_name: op.function_name.clone(),
                args: op.args.clone(),
                binding: op.binding.clone(),
                output_columns: op.output_columns.clone(),
                alias: op.alias.clone(),
                ordinality: op.ordinality,
                is_left_join: op.is_left_join,
            }),
            children: expr.children.clone(),
        }])
    }
}

#[cfg(test)]
mod tests;
