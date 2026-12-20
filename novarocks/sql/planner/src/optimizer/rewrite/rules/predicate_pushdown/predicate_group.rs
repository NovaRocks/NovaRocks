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

use std::collections::{BTreeSet, HashMap};

use crate::column_id::ColumnId;
use crate::optimizer::scalar::{ScalarArena, ScalarId, ScalarNode};
use crate::optimizer::scalar_expr;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct PredicateKey(String);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PredicateOrigin {
    Filter,
    JoinCondition,
    Derived,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PredicateDerivedKind {
    None,
    Equivalence,
    Range,
    RangeEnvelope,
    OrSideFilter,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    NotNull,
}

#[derive(Clone, Debug)]
pub(crate) struct PredicateGroup {
    pub(crate) expr: ScalarId,
    pub(crate) referenced_ids: BTreeSet<ColumnId>,
    pub(crate) key: PredicateKey,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) origin: PredicateOrigin,
    #[allow(
        dead_code,
        reason = "Retained for staged SQL planner migration consumers and test helpers."
    )]
    pub(crate) derived: PredicateDerivedKind,
    pub(crate) effects: crate::analysis::scalar_effects::ScalarEffects,
}

impl PredicateGroup {
    pub(crate) fn new(
        arena: &ScalarArena,
        expr: ScalarId,
        origin: PredicateOrigin,
        derived: PredicateDerivedKind,
    ) -> Self {
        let referenced_ids = scalar_expr::collect_column_ids_strict(arena, expr)
            .unwrap_or_default()
            .into_iter()
            .collect();
        let key = predicate_key(arena, expr);
        Self {
            expr,
            referenced_ids,
            key,
            origin,
            derived,
            effects: arena.effects(expr),
        }
    }

    pub(crate) fn from_predicate(
        arena: &ScalarArena,
        expr: ScalarId,
        origin: PredicateOrigin,
    ) -> Vec<Self> {
        let mut conjuncts = Vec::new();
        scalar_expr::split_conjuncts(arena, expr, &mut conjuncts);
        conjuncts
            .into_iter()
            .map(|expr| Self::new(arena, expr, origin, PredicateDerivedKind::None))
            .collect()
    }
}

pub(crate) fn predicate_key(arena: &ScalarArena, expr: ScalarId) -> PredicateKey {
    PredicateKey(
        signed_column_literal_equality(arena, expr)
            .map(|(column, value)| {
                let ty = arena.value_type(column);
                let result = arena.value_type(expr);
                format!("SignedColumnLiteralEquality({column:?},{ty:?},{result:?},{value})")
            })
            .unwrap_or_else(|| canonical_expr_key(arena, expr)),
    )
}

/// A propagated signed column equality can return in the optimizer's binary
/// representation. Share a meaning only for the original exact, total bound
/// equality or the corresponding primitive on identical signed operands.
fn signed_column_literal_equality(arena: &ScalarArena, expr: ScalarId) -> Option<(ScalarId, i64)> {
    use arrow::datatypes::DataType;
    use novarocks_functions::FunctionResultType;
    use novarocks_scalar_types::{
        FunctionArgumentType, FunctionValueType, OperatorFunction, ValueLogicalType,
    };

    let result = arena.value_type(expr);
    let operands = match arena.node(expr) {
        ScalarNode::FunctionCall {
            args,
            binding,
            distinct: false,
            ..
        } if binding.selected_comparison() == Some(OperatorFunction::Equal)
            && arena.effects(expr).can_share() =>
        {
            let [left, right] = args.as_slice() else {
                return None;
            };
            let [
                FunctionArgumentType::Value(selected_left),
                FunctionArgumentType::Value(selected_right),
            ] = binding.selected.argument_types.as_slice()
            else {
                return None;
            };
            let FunctionResultType::Scalar(selected_result) = &binding.selected.result_type else {
                return None;
            };
            if selected_left != arena.value_type(*left)
                || selected_right != arena.value_type(*right)
                || selected_result != result
            {
                return None;
            }
            [*left, *right]
        }
        _ => return None,
    };

    let [left, right] = operands;
    let (column, literal) = if scalar_expr::column_id(arena, left).is_some() {
        (left, right)
    } else {
        (right, left)
    };
    scalar_expr::column_id(arena, column)?;
    let column_type = arena.value_type(column);
    let literal_type = arena.value_type(literal);
    if column_type.logical_type() != ValueLogicalType::Physical
        || literal_type.logical_type() != ValueLogicalType::Physical
        || column_type.data_type() != literal_type.data_type()
        || result
            != &FunctionValueType::new(
                DataType::Boolean,
                column_type.nullable() || literal_type.nullable(),
            )
        || arena.effects(literal).may_raise_data()
    {
        return None;
    }
    Some((column, scalar_expr::signed_integer_literal(arena, literal)?))
}

fn canonical_expr_key(arena: &ScalarArena, expr: ScalarId) -> String {
    match arena.node(expr) {
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => format!(
            "Let({}, {}, {})",
            binding.0,
            canonical_expr_key(arena, *initializer),
            canonical_expr_key(arena, *body),
        ),
        ScalarNode::StaticMark => "StaticMark".into(),
        ScalarNode::LocalValue(binding) => format!("LocalValue({})", binding.0),
        ScalarNode::Nested(inner) => canonical_expr_key(arena, *inner),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => canonical_bool_key(arena, "AND", *left, *right),
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::Or,
            right,
            ..
        } => canonical_bool_key(arena, "OR", *left, *right),
        ScalarNode::BooleanConnective { left, op, right } => {
            let left = canonical_expr_key(arena, *left);
            let right = canonical_expr_key(arena, *right);
            format!("BooleanConnective({op:?},{left},{right})")
        }
        ScalarNode::FunctionCall {
            name,
            args,
            distinct,
            ..
        } => format!(
            "FunctionCall({name},{distinct},{})",
            canonical_expr_list_key(arena, args)
        ),
        ScalarNode::LambdaFunction { params, body } => {
            format!(
                "LambdaFunction({params:?},{})",
                canonical_expr_key(arena, *body)
            )
        }
        ScalarNode::AggregateCall {
            name,
            args,
            distinct,
            order_by,
            ..
        } => format!(
            "AggregateCall({name},{distinct},{},{order_by:?})",
            canonical_expr_list_key(arena, args)
        ),
        ScalarNode::Cast {
            cast_mode,
            child,
            target,
            decimal_overflow_policy,
        } => {
            format!(
                "Cast({},{target:?},{decimal_overflow_policy:?},{cast_mode:?})",
                canonical_expr_key(arena, *child)
            )
        }
        ScalarNode::IsNull { child, negated } => {
            format!("IsNull({},{negated})", canonical_expr_key(arena, *child))
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            let operand_key = operand
                .as_ref()
                .map(|expr| canonical_expr_key(arena, *expr))
                .unwrap_or_else(|| "None".to_string());
            let when_then_key = when_then
                .iter()
                .map(|(when, then)| {
                    format!(
                        "{}=>{}",
                        canonical_expr_key(arena, *when),
                        canonical_expr_key(arena, *then)
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            let else_key = else_expr
                .as_ref()
                .map(|expr| canonical_expr_key(arena, *expr))
                .unwrap_or_else(|| "None".to_string());
            format!("Case({operand_key},{when_then_key},{else_key})")
        }
        ScalarNode::WindowCall {
            name,
            args,
            distinct,
            binding,
            function_order_by,
            aggregate_binding,
            partition_by,
            order_by,
            window_frame,
            ignore_nulls,
        } => format!(
            "WindowCall({name},{distinct},{binding:?},{},{function_order_by:?},{aggregate_binding:?},{},{order_by:?},{window_frame:?},{ignore_nulls})",
            canonical_expr_list_key(arena, args),
            canonical_expr_list_key(arena, partition_by)
        ),
        ScalarNode::Lambda { params, body } => {
            format!("Lambda({params:?},{})", canonical_expr_key(arena, *body))
        }
        ScalarNode::ColumnRef(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {
            format!("{:?}", arena.node(expr))
        }
    }
}

fn canonical_bool_key(
    arena: &ScalarArena,
    op_name: &str,
    left: ScalarId,
    right: ScalarId,
) -> String {
    let mut terms = Vec::new();
    collect_bool_terms(arena, left, op_name, &mut terms);
    collect_bool_terms(arena, right, op_name, &mut terms);
    if [left, right].into_iter().all(|expr| {
        let effects = arena.effects(expr);
        effects.is_deterministic() && !effects.may_fail()
    }) {
        terms.sort();
    }
    format!("{op_name}({})", terms.join(","))
}

fn collect_bool_terms(arena: &ScalarArena, expr: ScalarId, op_name: &str, out: &mut Vec<String>) {
    match (arena.node(expr), op_name) {
        (
            ScalarNode::BooleanConnective {
                left,
                op: crate::common::BooleanOp::And,
                right,
            },
            "AND",
        )
        | (
            ScalarNode::BooleanConnective {
                left,
                op: crate::common::BooleanOp::Or,
                right,
            },
            "OR",
        ) => {
            collect_bool_terms(arena, *left, op_name, out);
            collect_bool_terms(arena, *right, op_name, out);
        }
        (ScalarNode::Nested(inner), _) => collect_bool_terms(arena, *inner, op_name, out),
        _ => out.push(canonical_expr_key(arena, expr)),
    }
}

fn canonical_expr_list_key(arena: &ScalarArena, exprs: &[ScalarId]) -> String {
    exprs
        .iter()
        .map(|expr| canonical_expr_key(arena, *expr))
        .collect::<Vec<_>>()
        .join(",")
}

/// A structural key indexes candidates. Elision also needs exact identity
/// (or the proven signed comparison equivalence) in the caller's pure region.
#[derive(Default)]
pub(crate) struct ElidablePredicates(HashMap<PredicateKey, Vec<ScalarId>>);

impl ElidablePredicates {
    pub(crate) fn contains(&self, arena: &ScalarArena, expr: ScalarId) -> bool {
        self.0
            .get(&predicate_key(arena, expr))
            .is_some_and(|entries| {
                entries
                    .iter()
                    .any(|&prior| same_elidable_predicate(arena, prior, expr))
            })
    }

    pub(crate) fn insert(&mut self, arena: &ScalarArena, expr: ScalarId) -> bool {
        self.insert_candidate(arena, expr, predicate_key(arena, expr))
    }

    fn insert_candidate(&mut self, arena: &ScalarArena, expr: ScalarId, key: PredicateKey) -> bool {
        if !arena.effects(expr).can_share() {
            return true;
        }
        let entries = self.0.entry(key).or_default();
        if entries
            .iter()
            .any(|&prior| same_elidable_predicate(arena, prior, expr))
        {
            return false;
        }
        entries.push(expr);
        true
    }
}

pub(super) fn same_elidable_predicate(
    arena: &ScalarArena,
    prior: ScalarId,
    next: ScalarId,
) -> bool {
    arena.effects(prior).can_share()
        && arena.effects(next).can_share()
        && (prior == next
            || (arena.value_type(prior) == arena.value_type(next)
                && signed_column_literal_equality(arena, prior).is_some_and(|meaning| {
                    Some(meaning) == signed_column_literal_equality(arena, next)
                })))
}

pub(crate) fn dedupe_groups(
    arena: &ScalarArena,
    groups: Vec<PredicateGroup>,
) -> Vec<PredicateGroup> {
    let mut seen = ElidablePredicates::default();
    groups
        .into_iter()
        .filter(|group| seen.insert_candidate(arena, group.expr, group.key.clone()))
        .collect()
}

#[cfg(test)]
mod tests;
