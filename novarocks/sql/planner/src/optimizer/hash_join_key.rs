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

//! Which comparisons can be hash join keys, and between which sides.

use std::collections::HashSet;

use arrow::datatypes::DataType;
use novarocks_scalar_types::{JoinKeyMatch, OperatorFunction, ValueLogicalType};

use super::operator::{HashJoinKeyFacts, PhysicalHashJoinEqCondition};
use super::scalar::{ScalarArena, ScalarId, ScalarNode};
use super::scalar_expr;
use crate::column_id::ColumnId;

#[derive(Clone, Debug)]
pub(crate) struct ScalarHashJoinEqCondition {
    pub(crate) left: ScalarId,
    pub(crate) right: ScalarId,
    pub(crate) null_safe: bool,
    pub(crate) match_relation: novarocks_scalar_types::JoinKeyMatch,
    pub(crate) origin: ScalarId,
    pub(crate) operator: OperatorFunction,
}

/// Orient an eq pair so that the first element references the left child's
/// columns and the second references the right. Returns `None` when either side
/// has unresolved ids, cannot be assigned exclusively to one child, or both
/// expressions reference the same child.
pub(crate) fn orient_eq_pair(
    pair: ScalarHashJoinEqCondition,
    arena: &ScalarArena,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
) -> Option<ScalarHashJoinEqCondition> {
    let (a, b) = (pair.left, pair.right);
    let a_ids = scalar_expr::collect_column_ids_strict(arena, a)?;
    let b_ids = scalar_expr::collect_column_ids_strict(arena, b)?;
    if a_ids.is_empty() || b_ids.is_empty() {
        return None;
    }

    let a_in_left = a_ids
        .iter()
        .all(|id| left_ids.contains(id) && !right_ids.contains(id));
    let a_in_right = a_ids
        .iter()
        .all(|id| right_ids.contains(id) && !left_ids.contains(id));
    let b_in_left = b_ids
        .iter()
        .all(|id| left_ids.contains(id) && !right_ids.contains(id));
    let b_in_right = b_ids
        .iter()
        .all(|id| right_ids.contains(id) && !left_ids.contains(id));

    // Unambiguous exclusive assignment: a from left only, b from right only.
    if a_in_left && !a_in_right && b_in_right && !b_in_left {
        return Some(ScalarHashJoinEqCondition {
            left: a,
            right: b,
            ..pair
        });
    }
    // Unambiguous exclusive swap: a from right only, b from left only.
    if a_in_right && !a_in_left && b_in_left && !b_in_right {
        return Some(ScalarHashJoinEqCondition {
            left: b,
            right: a,
            ..pair
        });
    }
    None
}

pub(crate) fn hash_join_key_type_is_supported(data_type: &DataType) -> bool {
    !matches!(
        data_type,
        DataType::Null
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Struct(_)
            | DataType::Union(_, _)
            | DataType::Dictionary(_, _)
            | DataType::Map(_, _)
            | DataType::RunEndEncoded(_, _)
    )
}

impl ScalarHashJoinEqCondition {
    pub(crate) fn safe_to_derive(&self, arena: &ScalarArena) -> bool {
        [self.origin, self.left, self.right]
            .into_iter()
            .all(|id| safe_key_operand(arena, id))
    }

    pub(crate) fn physical(self, arena: &ScalarArena) -> PhysicalHashJoinEqCondition {
        PhysicalHashJoinEqCondition {
            facts: HashJoinKeyFacts::new(self.safe_to_derive(arena)),
            left: self.left,
            right: self.right,
            null_safe: self.null_safe,
            match_relation: self.match_relation,
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum KeySource {
    OrdinaryConjunct,
    DerivedOrNullAware,
}

pub(crate) fn place_hash_join_key(
    arena: &ScalarArena,
    eq: ScalarHashJoinEqCondition,
    source: KeySource,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarHashJoinEqCondition>, crate::compiler::SqlCompileError> {
    // Only an original ordinary equality may evaluate a fallible key
    // before pairing. Keep the stronger proof for every derived use.
    let admitted = match (source, eq.operator) {
        (KeySource::OrdinaryConjunct, OperatorFunction::Equal) => {
            [eq.origin, eq.left, eq.right].into_iter().all(|id| {
                let effects = arena.effects(id);
                effects.is_deterministic() && !effects.has_internal_assertion
            })
        }
        _ => eq.safe_to_derive(arena),
    };
    if !admitted {
        return Ok(None);
    }
    let Some(eq) = orient_eq_pair(eq, arena, left_ids, right_ids) else {
        return Ok(None);
    };
    let left = arena.value_type(eq.left);
    let right = arena.value_type(eq.right);
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    Ok((left.value_type().kind() == right.value_type().kind()
        && left.data_type() == right.data_type()
        && left.logical_type() == right.logical_type()
        && eq.match_relation.supports_typed(left, eq.null_safe)
        && hash_join_key_type_is_supported(left.data_type()))
    .then_some(eq))
}

pub(crate) fn comparison_key(
    arena: &ScalarArena,
    expr: ScalarId,
) -> Option<ScalarHashJoinEqCondition> {
    let (operator, [left, right]) = crate::common::binary_operator::scalar_operands(arena, expr)?;
    let null_safe = match operator {
        OperatorFunction::Equal | OperatorFunction::SubqueryFloatEqual => false,
        OperatorFunction::Identical => true,
        _ => return None,
    };
    let ScalarNode::FunctionCall {
        binding,
        distinct: false,
        ..
    } = arena.node(expr)
    else {
        return None;
    };
    use novarocks_functions::FunctionResultType;
    use novarocks_scalar_types::FunctionArgumentType;
    let (
        [
            FunctionArgumentType::Value(selected_left),
            FunctionArgumentType::Value(selected_right),
        ],
        FunctionResultType::Scalar(result),
    ) = (
        binding.selected.argument_types.as_ref(),
        &binding.selected.result_type,
    )
    else {
        return None;
    };
    if binding.selected_comparison() != Some(operator)
        || selected_left != arena.value_type(left)
        || selected_right != arena.value_type(right)
        || result != arena.value_type(expr)
    {
        return None;
    };
    let match_relation = match (selected_left.logical_type(), selected_right.logical_type()) {
        (ValueLogicalType::Variant, ValueLogicalType::Variant) => JoinKeyMatch::VariantV1,
        (ValueLogicalType::Json, ValueLogicalType::Json)
            if operator == OperatorFunction::Equal
                && selected_left.data_type() == &DataType::LargeBinary
                && selected_right.data_type() == &DataType::LargeBinary =>
        {
            JoinKeyMatch::JsonCanonical
        }
        _ if operator == OperatorFunction::Equal
            && matches!(
                selected_left.data_type(),
                DataType::Float32 | DataType::Float64
            ) =>
        {
            JoinKeyMatch::IeeeFloat
        }
        _ => JoinKeyMatch::Grouping,
    };
    Some(ScalarHashJoinEqCondition {
        left,
        right,
        null_safe,
        match_relation,
        origin: expr,
        operator,
    })
}

pub(crate) fn strict_comparison_operands(
    arena: &ScalarArena,
    expr: ScalarId,
) -> Option<[ScalarId; 2]> {
    let key = comparison_key(arena, expr)?;
    let operands = [key.left, key.right];
    (!key.null_safe
        && operands
            .iter()
            .all(|operand| !arena.value_type(*operand).value_type().contains_json_leaf()))
    .then_some(operands)
}

pub(crate) fn safe_key_operand(arena: &ScalarArena, expression: ScalarId) -> bool {
    arena.effects(expression).can_share()
}

/// Whether a term compares the two sides with a key that cannot fail, so any
/// plan that brings the sides together may hash on it.
pub(crate) fn is_safe_hash_key(
    arena: &ScalarArena,
    term: ScalarId,
    left_ids: &HashSet<ColumnId>,
    right_ids: &HashSet<ColumnId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    let Some(key) = comparison_key(arena, term) else {
        return Ok(false);
    };
    let source = KeySource::DerivedOrNullAware;
    Ok(place_hash_join_key(arena, key, source, left_ids, right_ids, control)?.is_some())
}
