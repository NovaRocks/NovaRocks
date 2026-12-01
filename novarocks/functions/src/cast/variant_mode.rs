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

//! Exact explicit SQL casts at the nominal Variant boundary.

use super::{trino, *};
use crate::{
    AggregateStateAllocator, DataFailureReason, SelectedValues, Selection,
    aggregate_host_allocator::HostAggregateAllocator,
    builtin::json_sql_selected::{RowFailure, RowWork, assemble_bytes, assemble_view},
    json_value::{self, FixedText, JsonWork, Scalar as JsonScalar},
    variant_value::{
        conversion,
        presentation::{self, JsonPrimitive},
    },
};
use arrow_array::LargeBinaryArray;
use novarocks_type_contract::{
    CharacterKind, TemporalCarrier, TemporalMicros, TemporalType, TemporalValue, TimeZoneKey,
    ValueKind, ValueTypeRef,
};
use novarocks_value_arrays::variant::{Primitive, VariantError, VariantRef};
use std::sync::Arc;

mod structure;
pub(super) use structure::evaluate_structure_row;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Operation {
    To,
    ToJson,
    From(Target),
    Structure,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Target {
    VarChar(Option<u32>),
    VarBinary,
    Uuid,
    Boolean,
    Numeric(trino::Numeric),
    Date,
    Temporal(TemporalType),
}

impl Operation {
    pub(super) fn uses_selected_output(self) -> bool {
        matches!(
            self,
            Self::To | Self::ToJson | Self::From(Target::VarChar(_) | Target::VarBinary)
        )
    }
}

pub(super) fn bind(
    source: &FunctionValueType,
    target: &FunctionValueType,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Operation, CastPrepareError> {
    if target.logical_type() == ValueLogicalType::Variant {
        admission_to_variant(source.value_type(), work)?;
        return Ok(Operation::To);
    }
    if target.logical_type() == ValueLogicalType::Json {
        return Ok(Operation::ToJson);
    }
    if matches!(
        target.value_type().kind(),
        ValueKind::List(_) | ValueKind::Map { .. } | ValueKind::Struct(_)
    ) {
        structure::admit(target.value_type(), target.data_type(), work)?;
        return Ok(Operation::Structure);
    }
    Ok(Operation::From(
        fixed_or_text_target(target.value_type().kind()).ok_or(CastPrepareError::Illegal)?,
    ))
}

fn fixed_or_text_target(kind: &ValueKind) -> Option<Target> {
    Some(match kind {
        ValueKind::String => Target::VarChar(None),
        ValueKind::BoundedCharacter(value) if value.kind() == CharacterKind::Varchar => {
            Target::VarChar(Some(value.length()))
        }
        ValueKind::Binary => Target::VarBinary,
        ValueKind::Nominal(ValueLogicalType::Uuid) => Target::Uuid,
        ValueKind::Scalar(DataType::Boolean) => Target::Boolean,
        ValueKind::Scalar(DataType::Date32) => Target::Date,
        ValueKind::Temporal(
            ty @ (TemporalType::Time(_)
            | TemporalType::Timestamp(_)
            | TemporalType::TimestampWithTimeZone(_)),
        ) => Target::Temporal(*ty),
        _ => Target::Numeric(trino::Numeric::from_kind(kind)?),
    })
}

fn admission_to_variant(
    source: &ValueTypeRef,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), CastPrepareError> {
    work.step()?;
    match source.kind() {
        ValueKind::List(item) => admission_to_variant(item, work)?,
        ValueKind::Map { key, value } => {
            if !matches!(fixed_or_text_target(key.kind()), Some(Target::VarChar(_))) {
                return Err(CastPrepareError::Illegal);
            }
            admission_to_variant(value, work)?;
        }
        ValueKind::Struct(fields) => {
            for field in fields {
                if field.name().is_empty() {
                    return Err(CastPrepareError::Illegal);
                }
                admission_to_variant(field.value_type(), work)?;
            }
        }
        ValueKind::Nominal(ValueLogicalType::Json | ValueLogicalType::Variant)
        | ValueKind::Scalar(DataType::Null) => {}
        kind if fixed_or_text_target(kind).is_some() => {}
        _ => return Err(CastPrepareError::Illegal),
    }
    Ok(())
}

pub(super) fn evaluate_variable<'a>(
    recipe: &PreparedCastRecipe,
    operation: Operation,
    argument: EvaluatedArgument<'_>,
    selection: Selection<'a>,
    inherited: &[RowDataError],
    control: &dyn KernelEvaluationControl,
    host: Option<&Arc<dyn AggregateStateAllocator>>,
) -> Result<SelectedValues<'a>, KernelFailure> {
    control.checkpoint(0)?;
    let mut work = EvaluationCheckpoints::new(control);
    let result = (|| {
        if let EvaluatedArgument::SelectedColumn(values) = argument {
            if !values
                .selection()
                .same_rows_observed(selection, || work.step())?
                || values.values().len() != selection.len()
                || !std::ptr::eq(inherited, values.errors())
            {
                return Err(invalid(
                    "Variant CAST requires its selected address and inherited journal",
                ));
            }
        } else {
            if !inherited.is_empty() {
                return Err(invalid("Variant CAST has a foreign inherited journal"));
            }
            argument.validate_shape_observed::<KernelFailure>(selection, || work.step())?;
        }
        let host = host.ok_or_else(|| {
            invalid("Variant CAST requires its original expression allocation scope")
        })?;
        work.flush()?;
        let ty = recipe.result_type().data_type();
        let suppress = recipe.cast_mode() == Some(TrinoCastMode::Try);
        let evaluate = |ordinal, logical_row, work: &mut RowWork<'_, '_>| {
            variable_row(recipe, operation, argument, ordinal, logical_row, work)
        };
        if matches!(ty, DataType::Utf8View | DataType::BinaryView) {
            return assemble_view(
                ty, selection, inherited, suppress, host, &mut work, evaluate,
            );
        }
        let allocator = HostAggregateAllocator::try_new(Arc::clone(host))?;
        match ty {
            DataType::LargeBinary => assemble_bytes::<i64, _>(
                ty, selection, inherited, suppress, &allocator, host, &mut work, evaluate,
            ),
            DataType::Utf8 | DataType::Binary => assemble_bytes::<i32, _>(
                ty, selection, inherited, suppress, &allocator, host, &mut work, evaluate,
            ),
            _ => Err(internal(
                "Variant CAST has an unexpected variable output carrier",
            )),
        }
    })();
    work.finish_result(result)
}

fn variable_row(
    recipe: &PreparedCastRecipe,
    operation: Operation,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    work: &mut RowWork<'_, '_>,
) -> Result<Option<Vec<u8>>, RowFailure> {
    let Some(row) = input_row(recipe, argument, ordinal, logical_row, work.work)? else {
        return Ok(None);
    };
    let array = argument.array().as_ref();
    if operation == Operation::To {
        return conversion::encode_sql_row(array, recipe.source.value_type(), row, work).map(Some);
    }
    let root = root(array, row)?;
    if operation == Operation::ToJson {
        return conversion::to_json::encode_variant(root, work)
            .map(Some)
            .map_err(|error| match error {
                json_value::JsonError::Depth => conversion::bad_cast(),
                error => error.into(),
            });
    }
    let value = conversion::primitive(root)?;
    let mut scratch = FixedText::<96>::new();
    let bytes = match (operation, value) {
        (_, Primitive::Null) => return Ok(None),
        (Operation::From(Target::VarBinary), Primitive::Binary(bytes)) => bytes,
        (Operation::From(Target::VarChar(max)), value) => {
            let text = varchar(value, &mut scratch, work.work)?;
            if let Some(limit) = max {
                for (ordinal, _) in text.chars().enumerate() {
                    work.step()?;
                    if ordinal >= limit as usize {
                        return Err(conversion::bad_cast());
                    }
                }
            }
            text.as_bytes()
        }
        _ => return Err(conversion::bad_cast()),
    };
    copy_bytes(bytes, work).map(Some)
}

fn copy_bytes(bytes: &[u8], work: &mut RowWork<'_, '_>) -> Result<Vec<u8>, RowFailure> {
    work.reserve_output(bytes.len())?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(bytes.len())
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    for bytes in bytes.chunks(1024) {
        work.step()?;
        result.extend_from_slice(bytes);
    }
    Ok(result)
}

fn input_row(
    recipe: &PreparedCastRecipe,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Option<usize>, KernelFailure> {
    let row = recipe.checked_row_with_shape(argument, ordinal, logical_row, work, |_| true)?;
    if !logical_is_null(argument.array().as_ref(), row, 1, work)? {
        return Ok(Some(row));
    }
    if recipe.source.nullable() {
        return Ok(None);
    }
    Err(invalid("non-null Variant CAST input contains an SQL NULL"))
}

fn root(array: &dyn Array, row: usize) -> Result<VariantRef<'_>, KernelFailure> {
    let carrier = array
        .as_any()
        .downcast_ref::<LargeBinaryArray>()
        .ok_or_else(|| internal("Variant CAST source has lost its frozen LargeBinary carrier"))?;
    VariantRef::from_serialized(carrier.value(row)).map_err(KernelFailure::from_domain)
}

pub(super) fn evaluate_fixed(
    recipe: &PreparedCastRecipe,
    target: Target,
    argument: EvaluatedArgument<'_>,
    ordinal: usize,
    logical_row: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<CastRowResult, KernelFailure> {
    let Some(row) = input_row(recipe, argument, ordinal, logical_row, work)? else {
        return Ok(CastRowResult::Null);
    };
    let value = root(argument.array().as_ref(), row)?;
    match conversion::primitive(value).and_then(|value| fixed_value(value, target, work)) {
        Ok(value) => Ok(value),
        Err(RowFailure::Outer(error)) => Err(error),
        Err(RowFailure::Data { reason, message }) => Ok(CastRowResult::RowError(
            RowDataError::with_reason(ordinal, DataFailureReason::Domain(reason), message),
        )),
        Err(RowFailure::VariantSubscript(_)) => {
            Err(internal("Variant CAST returned a subscript failure"))
        }
    }
}

fn fixed_value(
    value: Primitive<'_>,
    target: Target,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<CastRowResult, RowFailure> {
    use CastRowResult as R;
    if matches!(value, Primitive::Null) {
        return Ok(R::Null);
    }
    match target {
        Target::Boolean => trino::json_boolean_cast(json_scalar(value, work)?, work)
            .map(R::Boolean)
            .map_err(strict_failure),
        Target::Numeric(trino::Numeric::Integer(width))
            if let Some((coefficient, scale, _)) = conversion::decimal(value) =>
        {
            let factor = 10_i128.pow(u32::from(scale));
            if coefficient % factor != 0 {
                return Err(conversion::bad_cast());
            }
            trino::signed_result(coefficient / factor, width).map_err(strict_failure)
        }
        Target::Numeric(numeric) => {
            trino::json_number_cast(json_scalar(value, work)?, numeric, work)
                .map_err(strict_failure)
        }
        Target::Uuid => match value {
            Primitive::Uuid(bytes) => Ok(R::UuidBytes(bytes)),
            Primitive::String(bytes) => {
                let text = checked_text(bytes, work)?;
                novarocks_value_arrays::uuid::parse_uuid(text)
                    .map(R::UuidBytes)
                    .ok_or_else(conversion::bad_cast)
            }
            _ => Err(conversion::bad_cast()),
        },
        Target::Date => match value {
            Primitive::Date(days) => Ok(R::Signed(i64::from(days))),
            Primitive::String(bytes) => {
                let text = checked_text(bytes, work)?;
                crate::datetime_value::parse_trino_date32_observed(text.trim(), |_| work.step())?
                    .map(|days| R::Signed(i64::from(days)))
                    .ok_or_else(conversion::bad_cast)
            }
            _ => {
                let picos = timestamp_picos(value).ok_or_else(conversion::bad_cast)?;
                i64::try_from(picos.div_euclid(i128::from(novarocks_type_contract::PICOS_PER_DAY)))
                    .map(R::Signed)
                    .map_err(|_| conversion::bad_cast())
            }
        },
        Target::Temporal(ty) => temporal(value, ty, work).and_then(|carrier| match carrier {
            TemporalCarrier::I64(raw) => Ok(R::Signed(raw)),
            TemporalCarrier::TimestampMicros(raw) => Ok(R::Timestamp(raw)),
            TemporalCarrier::Wide(bytes) => {
                let mut fixed = [0; 14];
                fixed[..12].copy_from_slice(&bytes);
                Ok(R::VariantFixed(fixed, 12))
            }
            TemporalCarrier::ZonedTimestamp(bytes) => Ok(R::VariantFixed(bytes, 14)),
            _ => Err(internal("Variant temporal cast selected a foreign result").into()),
        }),
        _ => Err(internal("Variant CAST fixed evaluation received a variable target").into()),
    }
}

fn strict_failure(error: trino::ConversionFailure) -> RowFailure {
    match error {
        trino::ConversionFailure::Outer(error) => RowFailure::Outer(error),
        _ => conversion::bad_cast(),
    }
}

fn checked_text<'a>(
    bytes: &'a [u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<&'a str, RowFailure> {
    json_value::validate_utf8(bytes, &mut || work.step()).map_err(|error| match error {
        json_value::ObservedError::Value(_) => {
            VariantError::Invalid("invalid Variant UTF-8").into()
        }
        json_value::ObservedError::Control(error) => RowFailure::Outer(error),
    })?;
    // SAFETY: the UTF-8 validator checked the complete immutable slice.
    Ok(unsafe { std::str::from_utf8_unchecked(bytes) })
}

fn json_scalar<'a>(
    value: Primitive<'a>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<JsonScalar<'a>, RowFailure> {
    Ok(match value {
        Primitive::String(bytes) => JsonScalar::String(checked_text(bytes, work)?),
        Primitive::Boolean(value) => JsonScalar::Boolean(value),
        Primitive::Int8(value) => JsonScalar::TinyInt(value),
        Primitive::Int16(value) => JsonScalar::SmallInt(value),
        Primitive::Int32(value) => JsonScalar::Integer(value),
        Primitive::Int64(value) => JsonScalar::BigInt(value),
        Primitive::Float(value) => JsonScalar::Real(value),
        Primitive::Double(value) => JsonScalar::Double(value),
        value if let Some((coefficient, scale, _)) = conversion::decimal(value) => {
            JsonScalar::Decimal {
                precision: 38,
                coefficient,
                scale,
            }
        }
        _ => return Err(conversion::bad_cast()),
    })
}

fn varchar<'a>(
    value: Primitive<'a>,
    out: &'a mut FixedText<96>,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<&'a str, RowFailure> {
    match value {
        Primitive::String(bytes) => return checked_text(bytes, work),
        Primitive::Binary(_) => return Err(conversion::bad_cast()),
        Primitive::Float(value) => {
            // Trino applies DoubleOperators to VARIANT FLOAT in a SQL VARCHAR CAST.
            json_value::write_scalar_text(out, JsonScalar::Double(f64::from(value)))
                .map_err(|_| conversion::bad_cast())?;
        }
        value => {
            if !matches!(
                presentation::write_json_primitive(out, value)
                    .map_err(|_| conversion::bad_cast())?,
                JsonPrimitive::Token
            ) {
                return Err(internal(
                    "Variant primitive text presenter returned an unexpected payload",
                )
                .into());
            }
        }
    }
    Ok(out
        .as_str()
        .strip_prefix('"')
        .and_then(|text| text.strip_suffix('"'))
        .unwrap_or(out.as_str()))
}

fn timestamp_picos(value: Primitive<'_>) -> Option<i128> {
    Some(match value {
        Primitive::TimestampUtcMicros(raw) | Primitive::TimestampLocalMicros(raw) => {
            i128::from(raw) * 1_000_000
        }
        Primitive::TimestampUtcNanos(raw) | Primitive::TimestampLocalNanos(raw) => {
            i128::from(raw) * 1000
        }
        _ => return None,
    })
}

impl From<crate::temporal_value::LiteralError> for RowFailure {
    fn from(_: crate::temporal_value::LiteralError) -> Self {
        conversion::bad_cast()
    }
}

fn temporal(
    value: Primitive<'_>,
    ty: TemporalType,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<TemporalCarrier, RowFailure> {
    use novarocks_type_contract::PICOS_PER_DAY;
    let result = if let Primitive::String(bytes) = value {
        let text = checked_text(bytes, work)?;
        work.flush()?;
        let result = match ty {
            TemporalType::Time(precision) => {
                crate::temporal_value::parse_zoned_time_cast(text, precision)
                    .ok()
                    .filter(|(_, offset)| offset.is_none())
                    .map(|(picos, _)| TemporalValue::Time(picos))
                    .ok_or_else(conversion::bad_cast)
            }
            _ => crate::temporal_value::parse_timestamp_cast_observed::<RowFailure>(
                text,
                ty,
                Some(TimeZoneKey::UTC),
                || Ok(work.step()?),
            )
            .map(|parsed| parsed.value),
        };
        work.flush()?;
        result?
    } else {
        let precision = ty.precision();
        match ty {
            TemporalType::Time(_) => {
                let picos = match value {
                    Primitive::TimeMicros(raw) => raw
                        .checked_mul(1_000_000)
                        .filter(|picos| (0..PICOS_PER_DAY).contains(picos)),
                    _ => timestamp_picos(value)
                        .map(|picos| picos.rem_euclid(i128::from(PICOS_PER_DAY)) as i64),
                }
                .ok_or_else(conversion::bad_cast)?;
                TemporalValue::Time(
                    crate::temporal_value::round_time(picos, precision)
                        .map_err(|_| conversion::bad_cast())?,
                )
            }
            TemporalType::Timestamp(_) | TemporalType::TimestampWithTimeZone(_) => {
                let picos = match value {
                    Primitive::Date(days) => i128::from(days) * i128::from(PICOS_PER_DAY),
                    _ => timestamp_picos(value).ok_or_else(conversion::bad_cast)?,
                };
                let timestamp =
                    TemporalMicros::from_picos(picos).ok_or_else(conversion::bad_cast)?;
                let timestamp = crate::temporal_value::round_timestamp(timestamp, precision)
                    .map_err(|_| conversion::bad_cast())?;
                if matches!(ty, TemporalType::TimestampWithTimeZone(_)) {
                    TemporalValue::TimestampWithTimeZone {
                        instant: timestamp,
                        zone: TimeZoneKey::UTC,
                    }
                } else {
                    TemporalValue::Timestamp(timestamp)
                }
            }
            _ => {
                return Err(
                    internal("Variant CAST received an unsupported temporal declaration").into(),
                );
            }
        }
    };
    result.to_carrier(ty).map_err(|_| conversion::bad_cast())
}

#[cfg(test)]
mod tests;
