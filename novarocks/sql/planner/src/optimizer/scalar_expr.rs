#![allow(dead_code)] // Shared by rule migrations as TypedExpr callers move to ScalarId.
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

use std::collections::HashSet;
use std::fmt;

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::LiteralValue;
use crate::common::negation::{NegatedOperand, scalar_operand, write_negation};
use crate::optimizer::scalar::walk::{Visit, any_scalar, walk_scalar};
use crate::optimizer::scalar::{HashableLiteral, ScalarArena, ScalarId, ScalarNode, SortKey};

pub(crate) fn column_id(arena: &ScalarArena, expr: ScalarId) -> Option<ColumnId> {
    match arena.node(expr) {
        ScalarNode::ColumnRef(id) if *id != ColumnId::UNSET => Some(*id),
        _ => None,
    }
}

pub(crate) fn collect_column_ids_strict(
    arena: &ScalarArena,
    expr: ScalarId,
) -> Option<HashSet<ColumnId>> {
    let mut out = HashSet::new();
    visit_column_refs(arena, expr, &mut |id, _| {
        out.insert(id);
        Some(())
    })?;
    Some(out)
}

/// Prove that every actual bound column use agrees with the destination port.
pub(crate) fn all_column_refs_match(
    arena: &ScalarArena,
    expr: ScalarId,
    mut matches: impl FnMut(ColumnId, &novarocks_scalar_types::FunctionValueType) -> bool,
) -> bool {
    visit_column_refs(arena, expr, &mut |id, ty| matches(id, ty).then_some(())).is_some()
}

fn visit_column_refs(
    arena: &ScalarArena,
    expr: ScalarId,
    visit: &mut impl FnMut(ColumnId, &novarocks_scalar_types::FunctionValueType) -> Option<()>,
) -> Option<()> {
    walk_scalar(arena, expr, &mut |id, node| match node {
        ScalarNode::ColumnRef(column)
            if *column == ColumnId::UNSET || visit(*column, arena.value_type(id)).is_none() =>
        {
            Visit::Stop
        }
        _ => Visit::Continue,
    })
    .then_some(())
}

/// Every bound column an expression reads. Unresolved references are skipped.
pub(crate) fn collect_column_ids(arena: &ScalarArena, expr: ScalarId) -> HashSet<ColumnId> {
    let mut out = HashSet::new();
    walk_scalar(arena, expr, &mut |_, node| {
        if let ScalarNode::ColumnRef(column) = node
            && *column != ColumnId::UNSET
        {
            out.insert(*column);
        }
        Visit::Continue
    });
    out
}

/// The leaf conjuncts of `expr`, with parentheses removed.
pub(crate) fn conjuncts(arena: &ScalarArena, expr: ScalarId) -> Vec<ScalarId> {
    let mut out = Vec::new();
    split_conjuncts(arena, expr, &mut out);
    out
}

pub(crate) fn split_conjuncts(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ScalarId>) {
    walk_scalar(arena, expr, &mut |id, node| match node {
        ScalarNode::Nested(_)
        | ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            ..
        } => Visit::Continue,
        _ => {
            out.push(id);
            Visit::SkipChildren
        }
    });
}

pub(crate) fn combine_conjuncts(
    arena: &mut ScalarArena,
    mut exprs: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    combine_binary_bool(arena, &mut exprs, crate::common::BooleanOp::And, control)
}

pub(crate) fn split_disjuncts(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ScalarId>) {
    walk_scalar(arena, expr, &mut |id, node| match node {
        ScalarNode::Nested(_)
        | ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::Or,
            ..
        } => Visit::Continue,
        _ => {
            out.push(id);
            Visit::SkipChildren
        }
    });
}

pub(crate) fn combine_disjuncts(
    arena: &mut ScalarArena,
    mut exprs: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    combine_binary_bool(arena, &mut exprs, crate::common::BooleanOp::Or, control)
}

fn combine_binary_bool(
    arena: &mut ScalarArena,
    exprs: &mut Vec<ScalarId>,
    op: crate::common::BooleanOp,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    let Some(mut result) = exprs.pop() else {
        return Ok(None);
    };
    while let Some(next) = exprs.pop() {
        let nullable = arena.nullable(next) || arena.nullable(result);
        result = arena.intern_observed(
            ScalarNode::BooleanConnective {
                op,
                left: next,
                right: result,
            },
            novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, nullable),
            control,
        )?;
    }
    control.checkpoint(novarocks_scalar_types::CompilePhase::Validate, 0)?;
    Ok(Some(result))
}

pub(crate) fn bool_literal(
    arena: &mut ScalarArena,
    value: bool,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    arena.intern_observed(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Bool(value))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Boolean, false),
        control,
    )
}

/// Observe a fixed signed widening without changing either original binding.
/// This is the existing six total, order/NULL-preserving signed conversions;
/// narrowing, nominal, unsigned, temporal and floating domains are excluded.
pub(crate) fn lossless_signed_widening(
    source: &novarocks_scalar_types::FunctionValueType,
    result: &novarocks_scalar_types::FunctionValueType,
) -> bool {
    source.nullable() == result.nullable() && signed_widening_domains(source, result)
}

/// A non-null source cannot acquire a NULL value through this total widening.
/// A wider result NULL promise still belongs to its original cast author.
pub(crate) fn nonnull_signed_literal_widening(
    source: &novarocks_scalar_types::FunctionValueType,
    result: &novarocks_scalar_types::FunctionValueType,
) -> bool {
    !source.nullable() && signed_widening_domains(source, result)
}

fn signed_integer_type(value: &novarocks_scalar_types::FunctionValueType) -> Option<&DataType> {
    // Intervals can have the same Arrow storage, but carry different units
    // and overflow rules. Only an actual SQL integer supplies these bounds.
    match value.value_type().kind() {
        novarocks_scalar_types::ValueKind::Scalar(
            ty @ (DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64),
        ) if ty == value.data_type() => Some(ty),
        _ => None,
    }
}

fn signed_widening_domains(
    source: &novarocks_scalar_types::FunctionValueType,
    result: &novarocks_scalar_types::FunctionValueType,
) -> bool {
    matches!(
        (signed_integer_type(source), signed_integer_type(result)),
        (
            Some(DataType::Int8),
            Some(DataType::Int16 | DataType::Int32 | DataType::Int64)
        ) | (
            Some(DataType::Int16),
            Some(DataType::Int32 | DataType::Int64)
        ) | (Some(DataType::Int32), Some(DataType::Int64))
    )
}

pub(crate) fn signed_integer_fits(value: i64, data_type: &DataType) -> bool {
    match data_type {
        DataType::Int8 => i8::try_from(value).is_ok(),
        DataType::Int16 => i16::try_from(value).is_ok(),
        DataType::Int32 => i32::try_from(value).is_ok(),
        DataType::Int64 => true,
        _ => false,
    }
}

/// An optimization fact about an already signed literal/constant, not a fold.
/// Leave the source and every CAST in place. Strict widening permits at most
/// three CAST edges; no expression evaluation, allocation or failure retry.
pub(crate) fn signed_integer_literal(arena: &ScalarArena, mut expression: ScalarId) -> Option<i64> {
    loop {
        let value_type = arena.value_type(expression);
        let integer = signed_integer_type(value_type)?;
        match arena.node(expression) {
            ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value)))
                if !value_type.nullable() && signed_integer_fits(*value, integer) =>
            {
                return Some(*value);
            }
            ScalarNode::Constant(value)
                if !value_type.nullable() && value.value_type() == value_type =>
            {
                return value.try_i64().ok().flatten();
            }
            ScalarNode::Cast { child, target, .. }
                if target == value_type.data_type()
                    && nonnull_signed_literal_widening(arena.value_type(*child), value_type) =>
            {
                expression = *child
            }
            _ => return None,
        }
    }
}

pub(crate) fn int_literal(
    arena: &mut ScalarArena,
    value: i64,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<ScalarId, crate::compiler::SqlCompileError> {
    arena.intern_observed(
        ScalarNode::Literal(HashableLiteral(LiteralValue::Int(value))),
        novarocks_scalar_types::FunctionValueType::new(DataType::Int64, false),
        control,
    )
}

pub(crate) fn literal_count_value(
    arena: &ScalarArena,
    expr: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<i64>, crate::compiler::SqlCompileError> {
    use crate::compiler::SqlCompileError;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result: Result<Option<i64>, SqlCompileError> = (|| {
        let node = arena.node(expr);
        work.step()?;
        match node {
            ScalarNode::Literal(HashableLiteral(LiteralValue::Null)) => Ok(Some(0)),
            ScalarNode::Literal(_) => Ok(Some(1)),
            ScalarNode::Constant(value) => {
                if !arena
                    .value_type(expr)
                    .exactly_equals_observed(value.value_type(), || {
                        work.step()
                            .map_err(novarocks_functions::ConstantError::from)
                    })?
                {
                    return Err(SqlCompileError::InvalidRequest(
                        "COUNT constant source differs from its frozen scalar type".into(),
                    ));
                }
                work.flush()?;
                // COUNT observes logical SQL NULL at the original selected
                // ordinal. Encoded/nested backing and nominal domains remain
                // facts of the sole constant owner, not carrier guesses here.
                let null = value.is_null_observed(CompilePhase::Validate, control)?;
                Ok(Some(i64::from(!null)))
            }
            _ => Ok(None),
        }
    })();
    if matches!(
        result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

pub(crate) fn contains_aggregate(arena: &ScalarArena, expr: ScalarId) -> bool {
    any_scalar(arena, expr, &|_, node| {
        matches!(node, ScalarNode::AggregateCall { .. })
    })
}

pub(crate) fn sort_key_column_id(arena: &ScalarArena, key: &SortKey) -> Option<ColumnId> {
    column_id(arena, key.expr)
}

pub(crate) fn scalar_display_name(arena: &ScalarArena, expr: ScalarId) -> String {
    let mut out = String::new();
    write_display_name(arena, expr, &mut out).expect("writing to a String never fails");
    out
}

/// Every level appends to one buffer, so a name costs its own length.
#[recursive::recursive]
fn write_display_name(
    arena: &ScalarArena,
    expr: ScalarId,
    out: &mut dyn fmt::Write,
) -> fmt::Result {
    if let Some((operator, [left, right])) =
        crate::common::binary_operator::scalar_operands(arena, expr)
    {
        write_grouped_name(arena, left, out)?;
        write!(out, " {} ", operator.sql())?;
        return write_grouped_name(arena, right, out);
    }
    if let Some(operand) = crate::common::negation::scalar_boolean_operand(arena, expr) {
        out.write_str("NOT (")?;
        write_display_name(arena, operand, out)?;
        return out.write_str(")");
    }
    if let Some(operand) = scalar_operand(arena, expr) {
        let position = match arena.node(operand) {
            _ if crate::common::binary_operator::scalar_operands(arena, operand).is_some()
                || scalar_operand(arena, operand).is_some() =>
            {
                NegatedOperand::Grouped
            }
            ScalarNode::ColumnRef(_)
            | ScalarNode::LambdaParamRef { .. }
            | ScalarNode::Literal(_)
            | ScalarNode::Constant(_) => NegatedOperand::Leaf,
            ScalarNode::FunctionCall { .. }
            | ScalarNode::AggregateCall { .. }
            | ScalarNode::Cast { .. } => NegatedOperand::Prefixed,
            _ => NegatedOperand::Grouped,
        };
        return write_negation(out, position, |out| write_display_name(arena, operand, out));
    }
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => match arena.column_display(*column_id) {
            Some(display) => {
                if let Some(qualifier) = &display.qualifier {
                    write!(out, "{qualifier}.")?;
                }
                out.write_str(&display.column)
            }
            None => write!(out, "col{}", column_id.0),
        },
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => {
            write!(out, "LET v{} = ", binding.0)?;
            write_display_name(arena, *initializer, out)?;
            out.write_str(" IN (")?;
            write_display_name(arena, *body, out)?;
            out.write_str(")")
        }
        ScalarNode::StaticMark => out.write_str("static-mark"),
        ScalarNode::LocalValue(binding) => write!(out, "v{}", binding.0),
        ScalarNode::LambdaParamRef { name, .. } => out.write_str(name),
        ScalarNode::Literal(HashableLiteral(value)) => out.write_str(&literal_display_name(value)),
        ScalarNode::FunctionCall { name, args, .. } if name == "__array_literal" => {
            out.write_str("[")?;
            write_display_names(arena, args, out)?;
            out.write_str("]")
        }
        ScalarNode::FunctionCall { name, args, .. } if name == "map" => {
            out.write_str("map{")?;
            for (index, arg) in args.iter().enumerate() {
                if index > 0 {
                    out.write_str(if index % 2 == 1 { ":" } else { "," })?;
                }
                write_display_name(arena, *arg, out)?;
            }
            out.write_str("}")
        }
        ScalarNode::FunctionCall { name, args, .. } => {
            write!(out, "{}(", name.to_ascii_lowercase())?;
            write_display_names(arena, args, out)?;
            out.write_str(")")
        }
        ScalarNode::LambdaFunction { params, body } => {
            out.write_str("(")?;
            for (index, param) in params.iter().enumerate() {
                if index > 0 {
                    out.write_str(", ")?;
                }
                out.write_str(&param.name)?;
            }
            out.write_str(") -> ")?;
            write_display_name(arena, *body, out)
        }
        ScalarNode::AggregateCall {
            name,
            args,
            distinct,
            order_by,
            ..
        } => write_aggregate_name(arena, name, args, *distinct, order_by, out),
        ScalarNode::Cast {
            child,
            target,
            cast_mode,
            ..
        } => {
            out.write_str(
                if *cast_mode == Some(novarocks_scalar_types::TrinoCastMode::Try) {
                    "try_cast("
                } else {
                    "cast("
                },
            )?;
            write_display_name(arena, *child, out)?;
            write!(out, " as {target:?})")
        }
        ScalarNode::IsNull { child, negated } => {
            write_grouped_name(arena, *child, out)?;
            out.write_str(if *negated { " IS NOT NULL" } else { " IS NULL" })
        }
        ScalarNode::BooleanConnective {
            left, op, right, ..
        } => {
            write_grouped_name(arena, *left, out)?;
            write!(out, " {} ", op.sql())?;
            write_grouped_name(arena, *right, out)
        }
        ScalarNode::Nested(child) => write_display_name(arena, *child, out),
        other => write!(out, "{other:?}"),
    }
}

fn write_display_names(
    arena: &ScalarArena,
    exprs: &[ScalarId],
    out: &mut dyn fmt::Write,
) -> fmt::Result {
    for (index, expr) in exprs.iter().enumerate() {
        if index > 0 {
            out.write_str(", ")?;
        }
        write_display_name(arena, *expr, out)?;
    }
    Ok(())
}

pub(crate) fn aggregate_display_name(
    arena: &ScalarArena,
    name: &str,
    args: &[ScalarId],
    distinct: bool,
    order_by: &[SortKey],
) -> String {
    let mut out = String::new();
    write_aggregate_name(arena, name, args, distinct, order_by, &mut out)
        .expect("writing to a String never fails");
    out
}

fn write_aggregate_name(
    arena: &ScalarArena,
    name: &str,
    args: &[ScalarId],
    distinct: bool,
    order_by: &[SortKey],
    out: &mut dyn fmt::Write,
) -> fmt::Result {
    write!(out, "{}(", canonical_agg_display_name(name))?;
    if distinct || matches!(name, "array_agg_distinct") {
        out.write_str("DISTINCT ")?;
    }
    if args.is_empty() {
        out.write_str("*")?;
    } else {
        write_display_names(arena, args, out)?;
    }
    let visible_order_by = order_by.iter().filter(|item| {
        !matches!(
            arena.node(item.expr),
            ScalarNode::Literal(_) | ScalarNode::Constant(_)
        )
    });
    for (index, key) in visible_order_by.enumerate() {
        out.write_str(if index == 0 { " order by " } else { ", " })?;
        write_display_name(arena, key.expr, out)?;
        out.write_str(if key.asc { " asc" } else { " desc" })?;
        if key.nulls_first != key.asc {
            out.write_str(if key.nulls_first {
                " nulls first"
            } else {
                " nulls last"
            })?;
        }
    }
    out.write_str(")")
}

fn literal_display_name(value: &LiteralValue) -> String {
    match value {
        LiteralValue::Null => "NULL".to_string(),
        LiteralValue::Bool(true) => "TRUE".to_string(),
        LiteralValue::Bool(false) => "FALSE".to_string(),
        LiteralValue::Int(value) => value.to_string(),
        LiteralValue::LargeInt(value) => value.to_string(),
        LiteralValue::Float(value) => value.to_string(),
        LiteralValue::Decimal(value) => value.clone(),
        LiteralValue::String(value) => format!("'{value}'"),
        LiteralValue::Binary(value) => format!("X'{}'", hex::encode_upper(value)),
    }
}

fn write_grouped_name(
    arena: &ScalarArena,
    expr: ScalarId,
    out: &mut dyn fmt::Write,
) -> fmt::Result {
    let plain = crate::common::binary_operator::scalar_operands(arena, expr).is_none()
        && matches!(
            arena.node(expr),
            ScalarNode::ColumnRef(_)
                | ScalarNode::LambdaParamRef { .. }
                | ScalarNode::StaticMark
                | ScalarNode::LocalValue(_)
                | ScalarNode::Literal(_)
                | ScalarNode::Constant(_)
                | ScalarNode::FunctionCall { .. }
                | ScalarNode::AggregateCall { .. }
        );
    if plain {
        return write_display_name(arena, expr, out);
    }
    out.write_str("(")?;
    write_display_name(arena, expr, out)?;
    out.write_str(")")
}

fn canonical_agg_display_name(name: &str) -> &str {
    match name {
        "array_agg_distinct" => "array_agg",
        "variance_samp" => "var_samp",
        "variance_pop" => "var_pop",
        other => other,
    }
}

pub(crate) fn literal_cannot_match(
    arena: &ScalarArena,
    predicate: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    match arena.node(predicate) {
        ScalarNode::Literal(HashableLiteral(LiteralValue::Bool(false) | LiteralValue::Null)) => {
            Ok(true)
        }
        ScalarNode::Constant(value)
            if *value.value_type().data_type() == arrow::datatypes::DataType::Boolean =>
        {
            Ok(!is_true_literal(arena, predicate, control)?)
        }
        _ => Ok(false),
    }
}

pub(crate) fn is_true_literal(
    arena: &ScalarArena,
    expr: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    Ok(boolean_literal_value(arena, expr, control)? == Some(true))
}

pub(super) fn boolean_literal_value(
    arena: &ScalarArena,
    expr: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<bool>, crate::compiler::SqlCompileError> {
    use crate::compiler::SqlCompileError;
    use novarocks_scalar_types::{CompileCheckpoints, CompilePhase, ValueLogicalType};
    let mut work = CompileCheckpoints::try_new(control, CompilePhase::Validate)?;
    let result: Result<Option<bool>, SqlCompileError> = (|| {
        let node = arena.node(expr);
        work.step()?;
        match node {
            ScalarNode::Literal(HashableLiteral(LiteralValue::Bool(value))) => Ok(Some(*value)),
            ScalarNode::Constant(value) => {
                if !arena
                    .value_type(expr)
                    .exactly_equals_observed(value.value_type(), || {
                        work.step()
                            .map_err(novarocks_functions::ConstantError::from)
                    })?
                {
                    return Err(SqlCompileError::InvalidRequest(
                        "Boolean constant source differs from its frozen scalar type".into(),
                    ));
                }
                let physical_boolean = value.value_type().logical_type()
                    == ValueLogicalType::Physical
                    && *value.value_type().data_type() == DataType::Boolean;
                work.step()?;
                if !physical_boolean {
                    return Ok(None);
                }
                // Reuse the admitted canonical Boolean array and checked
                // selected ordinal. A wrong type is not a Boolean match;
                // corrupt carrier facts remain typed errors, rather than NULL.
                let selected = value.try_boolean();
                work.step()?;
                selected.map_err(SqlCompileError::from)
            }
            _ => Ok(None),
        }
    })();
    if matches!(
        result,
        Err(SqlCompileError::Cancelled
            | SqlCompileError::DeadlineExceeded
            | SqlCompileError::ResourceExhausted)
    ) {
        return result;
    }
    work.finish()?;
    result
}

/// An unused value has no evaluation demand. Internal checks still enforce
/// the validity of other outputs even when their own result is not requested.
pub(crate) fn must_retain_projection(arena: &ScalarArena, expr: ScalarId) -> bool {
    is_internal_assertion(arena, expr)
}

pub(crate) fn is_internal_assertion(arena: &ScalarArena, expr: ScalarId) -> bool {
    arena.effects(expr).has_internal_assertion
        || matches!(
            arena.node(expr),
            ScalarNode::FunctionCall { binding, .. }
                if crate::functions::is_assertion(binding.function_id.as_str())
        )
}

fn signed_integer_bounds(arena: &ScalarArena, mut expression: ScalarId) -> Option<(i64, i64)> {
    if let Some(literal) = signed_integer_literal(arena, expression) {
        return Some((literal, literal));
    }
    loop {
        let value_type = arena.value_type(expression);
        if let ScalarNode::Cast {
            child,
            target,
            cast_mode:
                None
                | Some(
                    novarocks_scalar_types::TrinoCastMode::Explicit
                    | novarocks_scalar_types::TrinoCastMode::Implicit,
                ),
            ..
        } = arena.node(expression)
            && target == value_type.data_type()
            && lossless_signed_widening(arena.value_type(*child), value_type)
        {
            expression = *child;
            continue;
        }
        return match signed_integer_type(value_type)? {
            DataType::Int8 => Some((i64::from(i8::MIN), i64::from(i8::MAX))),
            DataType::Int16 => Some((i64::from(i16::MIN), i64::from(i16::MAX))),
            DataType::Int32 => Some((i64::from(i32::MIN), i64::from(i32::MAX))),
            DataType::Int64 => Some((i64::MIN, i64::MAX)),
            _ => None,
        };
    }
}

/// Prove that the selected signed operator cannot raise a row arithmetic error.
/// This does not change the selected overload or discharge an operand's effects.
pub(super) fn prove_signed_integer_operator_total(
    arena: &ScalarArena,
    result_type: &novarocks_scalar_types::FunctionValueType,
    binding: &crate::binding::SqlFunctionBinding,
    args: &[ScalarId],
) -> Option<()> {
    use novarocks_functions::FunctionResultType;
    use novarocks_scalar_types::{FunctionArgumentType, OperatorFunction};

    let Some(operator @ (OperatorFunction::Add | OperatorFunction::Modulo)) =
        OperatorFunction::from_function_id(&binding.function_id)
    else {
        return None;
    };
    let [left, right] = args else { return None };
    let [
        FunctionArgumentType::Value(selected_left),
        FunctionArgumentType::Value(selected_right),
    ] = binding.selected.argument_types.as_slice()
    else {
        return None;
    };
    let FunctionResultType::Scalar(result) = &binding.selected.result_type else {
        return None;
    };
    let carrier = signed_integer_type(result)?;
    if result != result_type
        || selected_left != arena.value_type(*left)
        || selected_right != arena.value_type(*right)
        || signed_integer_type(selected_left)? != carrier
        || signed_integer_type(selected_right)? != carrier
    {
        return None;
    }

    if operator == OperatorFunction::Modulo {
        let divisor = signed_integer_literal(arena, *right)?;
        // Keep the exceptional signed min/-1 division pair out of this proof.
        return (divisor != 0 && divisor != -1).then_some(());
    }

    let (left_min, left_max) = signed_integer_bounds(arena, *left)?;
    let (right_min, right_max) = signed_integer_bounds(arena, *right)?;
    let min = left_min.checked_add(right_min)?;
    let max = left_max.checked_add(right_max)?;
    (signed_integer_fits(min, carrier) && signed_integer_fits(max, carrier)).then_some(())
}

#[cfg(test)]
mod tests;
