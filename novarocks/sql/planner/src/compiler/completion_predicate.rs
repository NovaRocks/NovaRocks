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

//! Pure lowering of scan predicate occurrences into provider needs.
//! Column identity comes from the original scan projection or declaration.
//! Only a separate proof on the physical root can authorize its removal.

mod translation;
use super::SqlCompileError;
use translation::{Environment, checked_intersect, resolve, translate_provider};
pub(super) use translation::{TranslationOutcome, translate_system};

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, TimeUnit};
use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueType, Constraint, Domain, MAX_CONNECTOR_VALUE_BYTES,
    Range, TupleDomain, ValueSet,
};
use novarocks_scalar_types::{CompileCheckpoints, TemporalPrecision, TemporalType};

use super::completion::{ProviderPredicateOccurrenceId, ProviderReadPredicateNeed};
use crate::analysis::scalar_effects::ScalarEffectQuery;
use crate::analysis::{BinOp, ExprKind, LiteralValue, TypedExpr};
use crate::column_id::ColumnId;
use crate::planner::payload::PlanScanNode;

#[derive(Clone, Copy)]
pub(super) struct ProviderPredicateColumn {
    pub(super) ordinal: u32,
    pub(super) value_type: ConnectorValueType,
}

pub(super) fn lower_provider_predicates(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ProviderPredicateColumn>,
    row_mutation_match: bool,
    effects: &ScalarEffectQuery<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Box<[ProviderReadPredicateNeed]>, super::SqlCompileError> {
    lower_provider_conjunction(scan, columns, row_mutation_match, false, effects, work)
}

pub(super) fn lower_delete_provider_predicates(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ProviderPredicateColumn>,
    effects: &ScalarEffectQuery<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Box<[ProviderReadPredicateNeed]>, super::SqlCompileError> {
    lower_provider_conjunction(scan, columns, false, true, effects, work)
}

fn lower_provider_conjunction(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ProviderPredicateColumn>,
    row_mutation_match: bool,
    delete_probe: bool,
    effects: &ScalarEffectQuery<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Box<[ProviderReadPredicateNeed]>, super::SqlCompileError> {
    let mut predicates = Vec::new();
    let mut accepted = TupleDomain::all();
    for (ordinal, predicate) in scan.predicates.iter().enumerate() {
        work.step()?;
        if !effects.typed(predicate)?.is_deterministic() {
            continue;
        }
        let TranslationOutcome::Translated(extracted) =
            translate_provider(scan, columns, predicate, row_mutation_match, work)?
        else {
            continue;
        };
        if extracted.summary.is_all() || (delete_probe && !extracted.exact) {
            continue;
        }
        let fits = |domain: &TupleDomain<u32>| {
            super::completion::provider_domain_fits_scan(domain)
                .map_err(|cause| SqlCompileError::Compilation(cause.to_string()))
        };
        if !fits(&extracted.summary)? {
            continue;
        }
        let TranslationOutcome::Translated(combined) =
            checked_intersect(&accepted, &extracted.summary, work)?
        else {
            continue;
        };
        if !fits(&combined)? {
            continue;
        }
        let occurrence = u32::try_from(ordinal)
            .map_err(|_| SqlCompileError::Compilation("scan predicate ordinal overflow".into()))?;
        // The DELETE probe has a separate proof for complete source coverage.
        // A read may only eliminate the executable root of a physical atom.
        let eligible = extracted.exact && (delete_probe || exact_atom(predicate));
        predicates.push(
            ProviderReadPredicateNeed::new(
                ProviderPredicateOccurrenceId::new(occurrence),
                Constraint::of_summary(extracted.summary),
            )
            .with_exact_eligibility(eligible),
        );
        accepted = combined;
    }
    Ok(predicates.into_boxed_slice())
}

fn connector_error(error: novarocks_connector_types::ConnectorError) -> SqlCompileError {
    SqlCompileError::CompilationSource(novarocks_failure_types::SharedFailureCause::new(error))
}

/// Every accepted comparison was already checked in its actual SQL type.
/// Carry its unchanged bounds at full precision so occurrences with different
/// lossless coercions of the same column can share the exact conjunction.
fn complete_datetime_offer(
    domain: Domain,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Domain, super::SqlCompileError> {
    let ConnectorValueType::Temporal(source) = domain.value_type() else {
        return Ok(domain);
    };
    let picos = TemporalPrecision::PICOSECONDS;
    let target = match source {
        TemporalType::Time(_) => TemporalType::Time(picos),
        TemporalType::TimeWithTimeZone(_) => TemporalType::TimeWithTimeZone(picos),
        TemporalType::Timestamp(_) => TemporalType::Timestamp(picos),
        TemporalType::TimestampWithTimeZone(_) => TemporalType::TimestampWithTimeZone(picos),
        TemporalType::Interval(_) => return Ok(domain),
    };
    if source == target {
        return Ok(domain);
    }

    let promote = |value: &ConnectorValue| match value {
        ConnectorValue::Temporal { data_type, value } if *data_type == source => {
            Ok(ConnectorValue::Temporal {
                data_type: target,
                value: *value,
            })
        }
        _ => Err(super::SqlCompileError::Compilation(
            "provider temporal offer bound differs from its exact SQL declaration".into(),
        )),
    };
    let bound = |bound: &Bound| -> Result<Bound, super::SqlCompileError> {
        Ok(match bound {
            Bound::Unbounded => Bound::Unbounded,
            Bound::Inclusive(value) => Bound::Inclusive(promote(value)?),
            Bound::Exclusive(value) => Bound::Exclusive(promote(value)?),
        })
    };
    let value_type = ConnectorValueType::Temporal(target);
    let mut ranges = Vec::with_capacity(domain.values().ranges().len());
    for range in domain.values().ranges() {
        work.step()?;
        ranges.push(
            Range::try_new(value_type, bound(range.low())?, bound(range.high())?)
                .map_err(connector_error)?,
        );
    }
    Ok(Domain::new(
        ValueSet::of_ranges(value_type, ranges).map_err(connector_error)?,
        domain.null_allowed(),
    ))
}

/// Prove that the original expression, rather than its transported domain,
/// has the closed comparison or intrinsic shape accepted by physical plans.
fn exact_atom(predicate: &TypedExpr) -> bool {
    let predicate = unnest(predicate);
    let is_column = |expr: &TypedExpr| matches!(unnest(expr).kind, ExprKind::ColumnRef { .. });
    let is_literal = |expr: &TypedExpr| {
        !expr.value_type.nullable()
            && matches!(
                unnest(expr).kind,
                ExprKind::Literal(_) | ExprKind::Constant(_)
            )
    };
    if let Some((_, [left, right])) = crate::common::binary_operator::typed_comparison(predicate) {
        return left.value_type.data_type() == right.value_type.data_type()
            && left.value_type.value_type().temporal() == right.value_type.value_type().temporal()
            && ((is_column(left) && is_literal(right)) || (is_literal(left) && is_column(right)));
    }
    if let Some((probe, candidates)) = crate::common::binary_operator::typed_in_list(predicate) {
        return is_column(probe) && candidates.iter().all(is_literal);
    }
    match &predicate.kind {
        ExprKind::IsNull { expr, .. } => is_column(expr),
        _ => false,
    }
}

fn lower_column(
    scan: &PlanScanNode,
    columns: &BTreeMap<ColumnId, ProviderPredicateColumn>,
    expression: &TypedExpr,
    env: Environment<'_>,
) -> Option<ProviderPredicateColumn> {
    let expression = unnest(expression);
    let (source, widened) = if let ExprKind::FunctionCall { binding, args, .. } = &expression.kind {
        let [source] = &args[..] else { return None };
        let original = source.value_type.value_type().temporal()?;
        let widened = expression.value_type.value_type().temporal()?;
        use novarocks_functions::builtin::value_conversion as owner;
        if !original.is_lossless_widening_to(widened)
            || binding.function_id.as_str() != owner::VALUE_CONVERSION_FUNCTION_ID
            || owner::temporal_cast_overload(&source.value_type, &expression.value_type, false)
                != Some(binding.selected.overload.as_str())
        {
            return None;
        }
        (resolve(source, env)?.0, Some((original, widened)))
    } else {
        (expression, None)
    };
    let ExprKind::ColumnRef { column_id, .. } = &source.kind else {
        return None;
    };
    let output = scan
        .columns
        .iter()
        .find(|output| output.column_id == *column_id)?;
    if output.value_type != source.value_type {
        return None;
    }
    // Composite assignments can name a scan column, but the provider domain
    // vocabulary cannot represent even an IS NULL domain over that type.
    // Keep the exact SQL predicate as an engine residual instead of emitting
    // a constraint that the RPC decoder must reject.
    let mut column = *columns.get(column_id)?;
    if let Some((original, widened)) = widened {
        if column.value_type != ConnectorValueType::Temporal(original) {
            return None;
        }
        column.value_type = ConnectorValueType::Temporal(widened);
    }
    column.value_type.is_comparable().then_some(column)
}

fn comparison_domain(
    value_type: ConnectorValueType,
    op: BinOp,
    value: ConnectorValue,
) -> Result<Domain, novarocks_connector_types::ConnectorError> {
    let values = match op {
        BinOp::Eq => ValueSet::of_values(value_type, vec![value])?,
        BinOp::Ne if value_type == ConnectorValueType::Boolean => {
            let ConnectorValue::Boolean(value) = value else {
                return Err(novarocks_connector_types::ConnectorError::new(
                    novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                    "boolean comparison has a non-boolean endpoint",
                ));
            };
            ValueSet::of_values(value_type, vec![ConnectorValue::Boolean(!value)])?
        }
        BinOp::Ne => ValueSet::of_ranges(
            value_type,
            vec![
                Range::try_new(
                    value_type,
                    Bound::Unbounded,
                    Bound::Exclusive(value.clone()),
                )?,
                Range::try_new(value_type, Bound::Exclusive(value), Bound::Unbounded)?,
            ],
        )?,
        BinOp::Lt => single_range(value_type, Bound::Unbounded, Bound::Exclusive(value))?,
        BinOp::Le => single_range(value_type, Bound::Unbounded, Bound::Inclusive(value))?,
        BinOp::Gt => single_range(value_type, Bound::Exclusive(value), Bound::Unbounded)?,
        BinOp::Ge => single_range(value_type, Bound::Inclusive(value), Bound::Unbounded)?,
        BinOp::EqForNull | BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div | BinOp::Mod => {
            return Err(novarocks_connector_types::ConnectorError::new(
                novarocks_connector_types::ConnectorErrorKind::InvalidRequest,
                "predicate comparison requires an ordinary comparison operator",
            ));
        }
    };
    Ok(Domain::new(values, false))
}

fn single_range(
    value_type: ConnectorValueType,
    low: Bound,
    high: Bound,
) -> Result<ValueSet, novarocks_connector_types::ConnectorError> {
    ValueSet::of_ranges(value_type, vec![Range::try_new(value_type, low, high)?])
}

fn lower_row_mutation_literal(
    expression: &TypedExpr,
    expected: ConnectorValueType,
    env: Environment<'_>,
) -> Result<Option<ConnectorValue>, SqlCompileError> {
    let expression = unnest(expression);
    let ExprKind::Constant(value) = &expression.kind else {
        return lower_literal(expression, expected, env);
    };
    lower_signed_constant(value, &expression.value_type, expected)
}

fn lower_signed_constant(
    value: &novarocks_functions::ConstantValue,
    declared: &novarocks_scalar_types::FunctionValueType,
    expected: ConnectorValueType,
) -> Result<Option<ConnectorValue>, SqlCompileError> {
    if declared.logical_type() != novarocks_scalar_types::ValueLogicalType::Physical
        || value.value_type() != declared
        || exact_predicate_value_type(declared.data_type()) != Some(expected)
        || !matches!(
            expected,
            ConnectorValueType::TinyInt
                | ConnectorValueType::SmallInt
                | ConnectorValueType::Integer
                | ConnectorValueType::BigInt
        )
    {
        return Ok(None);
    }
    Ok(value
        .try_i64()?
        .and_then(|integer| signed_integer_value(integer, expected)))
}

fn signed_integer_value(value: i64, expected: ConnectorValueType) -> Option<ConnectorValue> {
    match expected {
        ConnectorValueType::TinyInt => Some(ConnectorValue::TinyInt(i8::try_from(value).ok()?)),
        ConnectorValueType::SmallInt => Some(ConnectorValue::SmallInt(i16::try_from(value).ok()?)),
        ConnectorValueType::Integer => Some(ConnectorValue::Integer(i32::try_from(value).ok()?)),
        ConnectorValueType::BigInt => Some(ConnectorValue::BigInt(value)),
        _ => None,
    }
}

pub(super) fn lower_system_literal(
    expression: &TypedExpr,
) -> Result<Option<ConnectorValue>, SqlCompileError> {
    lower_literal(expression, ConnectorValueType::Varchar, None)
}

fn lower_literal(
    expression: &TypedExpr,
    expected: ConnectorValueType,
    env: Environment<'_>,
) -> Result<Option<ConnectorValue>, SqlCompileError> {
    let Some(source) = literal_source(expression, expected, env) else {
        return Ok(None);
    };
    if let ExprKind::Constant(constant) = &source.kind {
        if expected != ConnectorValueType::Varchar {
            return lower_signed_constant(constant, &source.value_type, expected);
        }
        if constant.value_type() != &source.value_type
            || source.value_type.logical_type()
                != novarocks_scalar_types::ValueLogicalType::Physical
        {
            return Ok(None);
        }
        return Ok(constant
            .try_utf8()?
            .map(|text| ConnectorValue::Varchar(Arc::from(text))));
    }
    Ok(literal_value(source, expected))
}

fn literal_source<'a>(
    expression: &'a TypedExpr,
    expected: ConnectorValueType,
    mut env: Environment<'a>,
) -> Option<&'a TypedExpr> {
    use novarocks_scalar_types::{CharacterKind, ValueKind, trino_can_coerce_scalar};

    let varchar = |kind: &ValueKind| match kind {
        ValueKind::String => true,
        ValueKind::BoundedCharacter(character) => character.kind() == CharacterKind::Varchar,
        _ => false,
    };
    let expression = unnest(expression);
    if (expression.value_type.nullable() && !matches!(expression.kind, ExprKind::Cast { .. }))
        || exact_predicate_value_type(expression.value_type.data_type())? != expected
        || (expected == ConnectorValueType::Varchar
            && !varchar(expression.value_type.value_type().kind()))
    {
        return None;
    }
    // The original analyzer retains the coercion. A non-null signed integer
    // or VARCHAR widening preserves the value in the declared provider domain
    // without evaluating a scalar function.
    let mut source = expression;
    while let ExprKind::Cast { expr, target, .. } = &source.kind {
        if target != source.value_type.data_type() {
            return None;
        }
        let preserving = if expected == ConnectorValueType::Varchar {
            let from = expr.value_type.value_type().kind();
            let to = source.value_type.value_type().kind();
            !expr.value_type.nullable()
                && varchar(from)
                && varchar(to)
                && trino_can_coerce_scalar(from, to)
        } else {
            crate::optimizer::scalar_expr::nonnull_signed_literal_widening(
                &expr.value_type,
                &source.value_type,
            )
        };
        if !preserving {
            return None;
        }
        (source, env) = resolve(expr, env)?;
    }
    if !std::ptr::eq(source, expression) && expected != ConnectorValueType::Varchar {
        let ExprKind::Literal(LiteralValue::Int(value)) = &source.kind else {
            return None;
        };
        if !crate::optimizer::scalar_expr::signed_integer_fits(
            *value,
            source.value_type.data_type(),
        ) {
            return None;
        }
    }
    Some(source)
}

fn literal_value(source: &TypedExpr, expected: ConnectorValueType) -> Option<ConnectorValue> {
    let ExprKind::Literal(literal) = &source.kind else {
        return None;
    };
    let value = match (expected, literal) {
        (ConnectorValueType::Boolean, LiteralValue::Bool(value)) => ConnectorValue::Boolean(*value),
        (ConnectorValueType::TinyInt, LiteralValue::Int(value)) => {
            ConnectorValue::TinyInt(i8::try_from(*value).ok()?)
        }
        (ConnectorValueType::SmallInt, LiteralValue::Int(value)) => {
            ConnectorValue::SmallInt(i16::try_from(*value).ok()?)
        }
        (ConnectorValueType::Integer, LiteralValue::Int(value)) => {
            ConnectorValue::Integer(i32::try_from(*value).ok()?)
        }
        (ConnectorValueType::BigInt, LiteralValue::Int(value)) => ConnectorValue::BigInt(*value),
        (ConnectorValueType::Double, LiteralValue::Float(value)) if !value.is_nan() => {
            ConnectorValue::Double(*value)
        }
        (ConnectorValueType::Date, LiteralValue::Int(value)) => {
            ConnectorValue::Date(i32::try_from(*value).ok()?)
        }
        (ConnectorValueType::TimeMicros, LiteralValue::Int(value)) => {
            ConnectorValue::TimeMicros(*value)
        }
        (ConnectorValueType::TimestampMillis, LiteralValue::Int(value)) => {
            ConnectorValue::TimestampMillis(*value)
        }
        (ConnectorValueType::TimestampMicros, LiteralValue::Int(value)) => {
            ConnectorValue::TimestampMicros(*value)
        }
        (ConnectorValueType::TimestampNanos, LiteralValue::Int(value)) => {
            ConnectorValue::TimestampNanos(*value)
        }
        (ConnectorValueType::TimestampTzMicros, LiteralValue::Int(value)) => {
            ConnectorValue::TimestampTzMicros(*value)
        }
        (ConnectorValueType::TimestampTzNanos, LiteralValue::Int(value)) => {
            ConnectorValue::TimestampTzNanos(*value)
        }
        (ConnectorValueType::Varchar, LiteralValue::String(value)) => {
            ConnectorValue::Varchar(Arc::from(value.as_str()))
        }
        (ConnectorValueType::Varbinary, LiteralValue::Binary(value)) => {
            ConnectorValue::Varbinary(Arc::from(value.as_slice()))
        }
        _ => return None,
    };
    Some(value)
}

fn exact_predicate_value_type(data_type: &DataType) -> Option<ConnectorValueType> {
    match data_type {
        DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, Some(zone))
            if !zone.eq_ignore_ascii_case("UTC") =>
        {
            None
        }
        DataType::LargeUtf8
        | DataType::LargeBinary
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::Struct(_)
        | DataType::Map(_, _) => None,
        _ => super::completion::provider_connector_type_for_engine(data_type),
    }
}
const fn reverse_comparison(op: BinOp) -> BinOp {
    match op {
        BinOp::Lt => BinOp::Gt,
        BinOp::Le => BinOp::Ge,
        BinOp::Gt => BinOp::Lt,
        BinOp::Ge => BinOp::Le,
        BinOp::Eq
        | BinOp::Ne
        | BinOp::EqForNull
        | BinOp::Add
        | BinOp::Sub
        | BinOp::Mul
        | BinOp::Div
        | BinOp::Mod => op,
    }
}

fn unnest(mut expression: &TypedExpr) -> &TypedExpr {
    while let ExprKind::Nested(inner) = &expression.kind {
        expression = inner;
    }
    expression
}

/// A directly bound input or literal needs no scalar operation. An unoffered
/// predicate of this shape can precede a later offer without hiding a body
/// invocation or row error.
pub(super) fn reads_predicate_value(expression: &TypedExpr) -> bool {
    matches!(
        unnest(expression).kind,
        ExprKind::ColumnRef { .. } | ExprKind::Literal(_) | ExprKind::Constant(_)
    )
}

#[cfg(test)]
mod tests;
