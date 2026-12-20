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

use arrow::datatypes::DataType;

use crate::column_id::ColumnId;
use crate::common::LiteralValue;
use crate::common::negation::{render_negation, scalar_operand};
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
    match arena.node(expr) {
        ScalarNode::ColumnRef(id) => {
            if *id == ColumnId::UNSET {
                return None;
            }
            visit(*id, arena.value_type(expr))?;
        }
        ScalarNode::LambdaParamRef { .. }
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => {}
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => {
            visit_column_refs(arena, *left, visit)?;
            visit_column_refs(arena, *right, visit)?;
        }
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => visit_column_refs(arena, *child, visit)?,
        ScalarNode::FunctionCall { args, .. } => {
            for arg in args {
                visit_column_refs(arena, *arg, visit)?;
            }
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            visit_column_refs(arena, *body, visit)?;
        }
        ScalarNode::AggregateCall {
            args,
            order_by,
            filter,
            ..
        } => {
            if let Some(predicate) = filter {
                visit_column_refs(arena, *predicate, visit)?;
            }
            for arg in args {
                visit_column_refs(arena, *arg, visit)?;
            }
            for item in order_by {
                visit_column_refs(arena, item.expr, visit)?;
            }
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            if let Some(operand) = operand {
                visit_column_refs(arena, *operand, visit)?;
            }
            for (when, then) in when_then {
                visit_column_refs(arena, *when, visit)?;
                visit_column_refs(arena, *then, visit)?;
            }
            if let Some(else_expr) = else_expr {
                visit_column_refs(arena, *else_expr, visit)?;
            }
        }
        ScalarNode::WindowCall {
            args,
            function_order_by,
            partition_by,
            order_by,
            ..
        } => {
            for arg in args {
                visit_column_refs(arena, *arg, visit)?;
            }
            for item in function_order_by {
                visit_column_refs(arena, item.expr, visit)?;
            }
            for expr in partition_by {
                visit_column_refs(arena, *expr, visit)?;
            }
            for item in order_by {
                visit_column_refs(arena, item.expr, visit)?;
            }
        }
    }
    Some(())
}

pub(crate) fn split_conjuncts(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ScalarId>) {
    match arena.node(expr) {
        ScalarNode::Nested(inner) => split_conjuncts(arena, *inner, out),
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::And,
            left,
            right,
            ..
        } => {
            split_conjuncts(arena, *left, out);
            split_conjuncts(arena, *right, out);
        }
        _ => out.push(expr),
    }
}

pub(crate) fn combine_conjuncts(
    arena: &mut ScalarArena,
    mut exprs: Vec<ScalarId>,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<Option<ScalarId>, crate::compiler::SqlCompileError> {
    combine_binary_bool(arena, &mut exprs, crate::common::BooleanOp::And, control)
}

pub(crate) fn split_disjuncts(arena: &ScalarArena, expr: ScalarId, out: &mut Vec<ScalarId>) {
    match arena.node(expr) {
        ScalarNode::Nested(inner) => split_disjuncts(arena, *inner, out),
        ScalarNode::BooleanConnective {
            op: crate::common::BooleanOp::Or,
            left,
            right,
            ..
        } => {
            split_disjuncts(arena, *left, out);
            split_disjuncts(arena, *right, out);
        }
        _ => out.push(expr),
    }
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
    match arena.node(expr) {
        ScalarNode::AggregateCall { .. } => true,
        ScalarNode::BooleanConnective { left, right, .. }
        | ScalarNode::Let {
            initializer: left,
            body: right,
            ..
        } => contains_aggregate(arena, *left) || contains_aggregate(arena, *right),
        ScalarNode::Cast { child, .. }
        | ScalarNode::IsNull { child, .. }
        | ScalarNode::Nested(child) => contains_aggregate(arena, *child),
        ScalarNode::FunctionCall { args, .. } => {
            args.iter().any(|arg| contains_aggregate(arena, *arg))
        }
        ScalarNode::LambdaFunction { body, .. } | ScalarNode::Lambda { body, .. } => {
            contains_aggregate(arena, *body)
        }
        ScalarNode::Case {
            operand,
            when_then,
            else_expr,
            ..
        } => {
            operand.is_some_and(|expr| contains_aggregate(arena, expr))
                || when_then.iter().any(|(when, then)| {
                    contains_aggregate(arena, *when) || contains_aggregate(arena, *then)
                })
                || else_expr.is_some_and(|expr| contains_aggregate(arena, expr))
        }
        ScalarNode::WindowCall {
            args,
            partition_by,
            order_by,
            ..
        } => {
            args.iter().any(|arg| contains_aggregate(arena, *arg))
                || partition_by
                    .iter()
                    .any(|expr| contains_aggregate(arena, *expr))
                || order_by
                    .iter()
                    .any(|item| contains_aggregate(arena, item.expr))
        }
        ScalarNode::ColumnRef(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_) => false,
    }
}

pub(crate) fn sort_key_column_id(arena: &ScalarArena, key: &SortKey) -> Option<ColumnId> {
    column_id(arena, key.expr)
}

pub(crate) fn scalar_display_name(arena: &ScalarArena, expr: ScalarId) -> String {
    if let Some((operator, [left, right])) =
        crate::common::binary_operator::scalar_operands(arena, expr)
    {
        return format!(
            "{} {} {}",
            scalar_display_name_with_parens(arena, left),
            operator.sql(),
            scalar_display_name_with_parens(arena, right)
        );
    }
    if let Some(operand) = crate::common::negation::scalar_boolean_operand(arena, expr) {
        return format!("NOT ({})", scalar_display_name(arena, operand));
    }
    if let Some(operand) = scalar_operand(arena, expr) {
        let needs_parentheses = crate::common::binary_operator::scalar_operands(arena, operand)
            .is_some()
            || !matches!(
                arena.node(operand),
                ScalarNode::ColumnRef(_)
                    | ScalarNode::LambdaParamRef { .. }
                    | ScalarNode::Literal(_)
                    | ScalarNode::Constant(_)
                    | ScalarNode::FunctionCall { .. }
                    | ScalarNode::AggregateCall { .. }
                    | ScalarNode::Cast { .. }
            );
        return render_negation(&scalar_display_name(arena, operand), needs_parentheses);
    }
    match arena.node(expr) {
        ScalarNode::ColumnRef(column_id) => {
            if let Some(display) = arena.column_display(*column_id) {
                return display
                    .qualifier
                    .as_ref()
                    .map(|qualifier| format!("{qualifier}.{}", display.column))
                    .unwrap_or_else(|| display.column.clone());
            }
            format!("col{}", column_id.0)
        }
        ScalarNode::Let {
            binding,
            initializer,
            body,
        } => format!(
            "LET v{} = {} IN ({})",
            binding.0,
            scalar_display_name(arena, *initializer),
            scalar_display_name(arena, *body),
        ),
        ScalarNode::StaticMark => "static-mark".into(),
        ScalarNode::LocalValue(binding) => format!("v{}", binding.0),
        ScalarNode::LambdaParamRef { name, .. } => name.clone(),
        ScalarNode::Literal(HashableLiteral(value)) => literal_display_name(value),
        ScalarNode::FunctionCall { name, args, .. } if name == "__array_literal" => {
            format!(
                "[{}]",
                args.iter()
                    .map(|arg| scalar_display_name(arena, *arg))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        ScalarNode::FunctionCall { name, args, .. } if name == "map" => {
            let mut parts = Vec::new();
            let mut iter = args.iter();
            while let Some(key) = iter.next() {
                let key_display = scalar_display_name(arena, *key);
                if let Some(value) = iter.next() {
                    parts.push(format!(
                        "{key_display}:{}",
                        scalar_display_name(arena, *value)
                    ));
                } else {
                    parts.push(key_display);
                }
            }
            format!("map{{{}}}", parts.join(","))
        }
        ScalarNode::FunctionCall { name, args, .. } => {
            format!(
                "{}({})",
                name.to_ascii_lowercase(),
                args.iter()
                    .map(|arg| scalar_display_name(arena, *arg))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        }
        ScalarNode::LambdaFunction { params, body } => {
            let params = params
                .iter()
                .map(|param| param.name.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            format!("({params}) -> {}", scalar_display_name(arena, *body))
        }
        ScalarNode::AggregateCall {
            name,
            args,
            distinct,
            order_by,
            ..
        } => aggregate_display_name(arena, name, args, *distinct, order_by),
        ScalarNode::Cast {
            child,
            target,
            cast_mode,
            ..
        } => {
            let name = if *cast_mode == Some(novarocks_scalar_types::TrinoCastMode::Try) {
                "try_cast"
            } else {
                "cast"
            };
            format!(
                "{name}({} as {:?})",
                scalar_display_name(arena, *child),
                target
            )
        }
        ScalarNode::IsNull { child, negated } => {
            let child = scalar_display_name_with_parens(arena, *child);
            if *negated {
                format!("{child} IS NOT NULL")
            } else {
                format!("{child} IS NULL")
            }
        }
        ScalarNode::BooleanConnective {
            left, op, right, ..
        } => {
            format!(
                "{} {} {}",
                scalar_display_name_with_parens(arena, *left),
                op.sql(),
                scalar_display_name_with_parens(arena, *right)
            )
        }
        ScalarNode::Nested(child) => scalar_display_name(arena, *child),
        other => format!("{:?}", other),
    }
}

pub(crate) fn aggregate_display_name(
    arena: &ScalarArena,
    name: &str,
    args: &[ScalarId],
    distinct: bool,
    order_by: &[SortKey],
) -> String {
    let distinct = distinct || matches!(name, "array_agg_distinct");
    let display_name = canonical_agg_display_name(name);
    let args_display = if args.is_empty() {
        "*".to_string()
    } else {
        args.iter()
            .map(|arg| scalar_display_name(arena, *arg))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let mut out = if distinct {
        format!("{display_name}(DISTINCT {args_display}")
    } else {
        format!("{display_name}({args_display}")
    };

    let visible_order_by = order_by
        .iter()
        .filter(|item| {
            !matches!(
                arena.node(item.expr),
                ScalarNode::Literal(_) | ScalarNode::Constant(_)
            )
        })
        .collect::<Vec<_>>();
    if !visible_order_by.is_empty() {
        let order_by_display = visible_order_by
            .iter()
            .map(|item| sort_key_display_name(arena, item))
            .collect::<Vec<_>>()
            .join(", ");
        out.push_str(" order by ");
        out.push_str(&order_by_display);
    }

    out.push(')');
    out
}

fn sort_key_display_name(arena: &ScalarArena, key: &SortKey) -> String {
    let mut out = scalar_display_name(arena, key.expr);
    out.push_str(if key.asc { " asc" } else { " desc" });
    if key.nulls_first != key.asc {
        out.push_str(if key.nulls_first {
            " nulls first"
        } else {
            " nulls last"
        });
    }
    out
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

fn scalar_display_name_with_parens(arena: &ScalarArena, expr: ScalarId) -> String {
    if crate::common::binary_operator::scalar_operands(arena, expr).is_some() {
        return format!("({})", scalar_display_name(arena, expr));
    }
    match arena.node(expr) {
        ScalarNode::ColumnRef(_)
        | ScalarNode::LambdaParamRef { .. }
        | ScalarNode::StaticMark
        | ScalarNode::LocalValue(_)
        | ScalarNode::Literal(_)
        | ScalarNode::Constant(_)
        | ScalarNode::FunctionCall { .. }
        | ScalarNode::AggregateCall { .. } => scalar_display_name(arena, expr),
        _ => format!("({})", scalar_display_name(arena, expr)),
    }
}

fn canonical_agg_display_name(name: &str) -> &str {
    match name {
        "array_agg_distinct" => "array_agg",
        "variance_samp" => "var_samp",
        "variance_pop" => "var_pop",
        other => other,
    }
}

pub(crate) fn is_true_literal(
    arena: &ScalarArena,
    expr: ScalarId,
    control: &dyn novarocks_scalar_types::PureCompileControl,
) -> Result<bool, crate::compiler::SqlCompileError> {
    Ok(boolean_literal_value(arena, expr, control)? == Some(true))
}

fn boolean_literal_value(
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
                if binding.function_id.as_str() == crate::functions::ASSERT_TRUE_ID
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
