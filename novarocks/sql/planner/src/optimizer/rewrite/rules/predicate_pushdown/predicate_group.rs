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
use std::fmt::{self, Write as _};
use std::ops::Range;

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
    let mut out = String::new();
    write_expr_key(arena, expr, &mut out).expect("writing to a String never fails");
    out
}

/// Every level appends to one buffer, so a key costs its own length.
#[recursive::recursive]
fn write_expr_key(arena: &ScalarArena, expr: ScalarId, out: &mut String) -> fmt::Result {
    match arena.node(expr) {
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => {
            write!(out, "Let({}, ", binding.0)?;
            write_expr_key(arena, *initializer, out)?;
            out.push_str(", ");
            write_expr_key(arena, *body, out)?;
            out.push(')');
        }
        ScalarNode::StaticMark => out.push_str("StaticMark"),
        ScalarNode::LocalValue(binding) => write!(out, "LocalValue({})", binding.0)?,
        ScalarNode::Nested(inner) => write_expr_key(arena, *inner, out)?,
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::And,
            right,
            ..
        } => write_bool_key(arena, "AND", *left, *right, out)?,
        ScalarNode::BooleanConnective {
            left,
            op: crate::common::BooleanOp::Or,
            right,
            ..
        } => write_bool_key(arena, "OR", *left, *right, out)?,
        ScalarNode::BooleanConnective { left, op, right } => {
            write!(out, "BooleanConnective({op:?},")?;
            write_expr_list_key(arena, &[*left, *right], out)?;
            out.push(')');
        }
        ScalarNode::FunctionCall {
            name,
            args,
            distinct,
            ..
        } => {
            write!(out, "FunctionCall({name},{distinct},")?;
            write_expr_list_key(arena, args, out)?;
            out.push(')');
        }
        ScalarNode::LambdaFunction { params, body } => {
            write!(out, "LambdaFunction({params:?},")?;
            write_expr_key(arena, *body, out)?;
            out.push(')');
        }
        ScalarNode::AggregateCall {
            name,
            args,
            distinct,
            order_by,
            ..
        } => {
            write!(out, "AggregateCall({name},{distinct},")?;
            write_expr_list_key(arena, args, out)?;
            write!(out, ",{order_by:?})")?;
        }
        ScalarNode::Cast {
            cast_mode,
            child,
            target,
            decimal_overflow_policy,
        } => {
            out.push_str("Cast(");
            write_expr_key(arena, *child, out)?;
            write!(
                out,
                ",{target:?},{decimal_overflow_policy:?},{cast_mode:?})"
            )?;
        }
        ScalarNode::IsNull { child, negated } => {
            out.push_str("IsNull(");
            write_expr_key(arena, *child, out)?;
            write!(out, ",{negated})")?;
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            out.push_str("Case(");
            write_optional_key(arena, *operand, out)?;
            out.push(',');
            for (index, (when, then)) in when_then.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_expr_key(arena, *when, out)?;
                out.push_str("=>");
                write_expr_key(arena, *then, out)?;
            }
            out.push(',');
            write_optional_key(arena, *else_expr, out)?;
            out.push(')');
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
        } => {
            write!(out, "WindowCall({name},{distinct},{binding:?},")?;
            write_expr_list_key(arena, args, out)?;
            write!(out, ",{function_order_by:?},{aggregate_binding:?},")?;
            write_expr_list_key(arena, partition_by, out)?;
            write!(out, ",{order_by:?},{window_frame:?},{ignore_nulls})")?;
        }
        ScalarNode::Lambda { params, body } => {
            write!(out, "Lambda({params:?},")?;
            write_expr_key(arena, *body, out)?;
            out.push(')');
        }
        ScalarNode::ColumnRef(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => write!(out, "{:?}", arena.node(expr))?,
    }
    Ok(())
}

fn write_optional_key(
    arena: &ScalarArena,
    expr: Option<ScalarId>,
    out: &mut String,
) -> fmt::Result {
    match expr {
        Some(expr) => write_expr_key(arena, expr, out),
        None => out.write_str("None"),
    }
}

fn write_bool_key(
    arena: &ScalarArena,
    op_name: &str,
    left: ScalarId,
    right: ScalarId,
    out: &mut String,
) -> fmt::Result {
    write!(out, "{op_name}(")?;
    let start = out.len();
    let mut terms = Vec::new();
    write_bool_terms(arena, left, op_name, &mut terms, out)?;
    write_bool_terms(arena, right, op_name, &mut terms, out)?;
    if [left, right].into_iter().all(|expr| {
        let effects = arena.effects(expr);
        effects.is_deterministic() && !effects.may_fail()
    }) {
        let mut texts: Vec<&str> = terms.into_iter().map(|term| &out[term]).collect();
        if !texts.is_sorted() {
            texts.sort_unstable();
            let sorted = texts.join(",");
            out.replace_range(start.., &sorted);
        }
    }
    out.write_str(")")
}

/// Append each flattened term and record where its text lies.
#[recursive::recursive]
fn write_bool_terms(
    arena: &ScalarArena,
    expr: ScalarId,
    op_name: &str,
    terms: &mut Vec<Range<usize>>,
    out: &mut String,
) -> fmt::Result {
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
            write_bool_terms(arena, *left, op_name, terms, out)?;
            write_bool_terms(arena, *right, op_name, terms, out)
        }
        (ScalarNode::Nested(inner), _) => write_bool_terms(arena, *inner, op_name, terms, out),
        _ => {
            if !terms.is_empty() {
                out.push(',');
            }
            let start = out.len();
            write_expr_key(arena, expr, out)?;
            terms.push(start..out.len());
            Ok(())
        }
    }
}

fn write_expr_list_key(arena: &ScalarArena, exprs: &[ScalarId], out: &mut String) -> fmt::Result {
    for (index, expr) in exprs.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        write_expr_key(arena, *expr, out)?;
    }
    Ok(())
}

/// A structural key indexes candidates. Elision also needs exact identity
/// (or the proven signed comparison equivalence) in the caller's pure region.
#[derive(Default)]
pub(crate) struct ElidablePredicates(HashMap<PredicateKey, Vec<ScalarId>>);

impl ElidablePredicates {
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
