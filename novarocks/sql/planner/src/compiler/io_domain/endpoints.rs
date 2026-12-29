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

//! Decode bound SQL constants without evaluating an expression or parsing
//! diagnostic text. Keep the semantic type when formatting temporal values.

use super::{Result, SqlCompileError};
use crate::analysis::{ExprKind, LiteralValue, TypedExpr};
use crate::compiler::completion_predicate::{
    read_endpoint,
    translation::{Environment, resolve},
};
use novarocks_connector_types::{
    ConnectorValue as V, ConnectorValueType as T, connector_type_for_value_type,
};
use novarocks_functions::temporal_value::{self, TemporalTextFormat};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, FunctionValueType, TemporalMicros, TemporalPrecision,
    TemporalType, TemporalValue, TimeZoneKey, ValueKind,
};

pub(super) enum Endpoint {
    Null,
    Value(V),
}

pub(super) fn read(
    expression: &TypedExpr,
    expected: T,
    env: Environment<'_>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Option<Endpoint>> {
    let Some((expr, env)) = resolve(expression, env) else {
        return Ok(None);
    };
    if matches!(expr.kind, ExprKind::Literal(LiteralValue::Null))
        || matches!(&expr.kind, ExprKind::Constant(v) if v.is_null_in(work)?)
    {
        return Ok(Some(Endpoint::Null));
    }
    // SQL widening of an authored integer or character literal is already
    // understood by the ordinary connector predicate reader.
    if connector_type_for_value_type(&expr.value_type) != Some(expected) {
        return Ok(None);
    }
    let value = match (&expr.kind, expected) {
        (ExprKind::Constant(v), T::Temporal(data_type)) => {
            work.flush()?;
            v.temporal_observed(CompilePhase::Validate, work.control())?
                .map(|value| V::Temporal { data_type, value })
        }
        (ExprKind::Constant(v), T::Decimal { precision, scale }) => {
            v.try_decimal128()?.map(|unscaled| V::Decimal {
                unscaled,
                precision,
                scale,
            })
        }
        (ExprKind::Literal(LiteralValue::Decimal(text)), T::Decimal { precision, scale }) => {
            let unscaled =
                novarocks_expression::typing::syntax_constant::decimal_coefficient_observed(
                    text, precision, scale, work,
                )?
                .to_i128()
                .ok_or_else(|| {
                    SqlCompileError::Compilation("IO decimal exceeds its declared width".into())
                })?;
            Some(V::Decimal {
                unscaled,
                precision,
                scale,
            })
        }
        (ExprKind::Constant(v), T::Real) => v.try_f32_bits()?.map(f32::from_bits).map(V::Real),
        (ExprKind::Constant(v), T::Double) => v.try_f64_bits()?.map(f64::from_bits).map(V::Double),
        (ExprKind::Literal(LiteralValue::Float(v)), T::Real) => Some(V::Real(
            novarocks_expression::typing::syntax_constant::syntax_float32_value(*v)?,
        )),
        (ExprKind::Constant(v), T::Varchar) => v.try_utf8()?.map(|s| V::Varchar(s.into())),
        (ExprKind::Literal(LiteralValue::String(s)), T::Varchar) => {
            Some(V::Varchar(s.as_str().into()))
        }
        (ExprKind::Constant(v), T::TimeMicros) => v.try_time64()?.map(V::TimeMicros),
        (ExprKind::Constant(v), T::TimestampMillis) => v.try_timestamp()?.map(V::TimestampMillis),
        (ExprKind::Constant(v), T::TimestampMicros) => v.try_timestamp()?.map(V::TimestampMicros),
        (ExprKind::Constant(v), T::TimestampNanos) => v.try_timestamp()?.map(V::TimestampNanos),
        (ExprKind::Constant(v), T::TimestampTzMicros) => {
            v.try_timestamp()?.map(V::TimestampTzMicros)
        }
        (ExprKind::Constant(v), T::TimestampTzNanos) => v.try_timestamp()?.map(V::TimestampTzNanos),
        (ExprKind::Constant(v), T::Uuid) => {
            let values = v
                .pool()
                .array()
                .as_any()
                .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
                .ok_or_else(|| {
                    SqlCompileError::Compilation("UUID constant has no fixed carrier".into())
                })?;
            Some(V::Uuid(
                values.value(v.ordinal() as usize).try_into().map_err(|_| {
                    SqlCompileError::Compilation("Invalid UUID constant width".into())
                })?,
            ))
        }
        _ => read_endpoint(expr, expected, env)?,
    };
    Ok(value.map(Endpoint::Value))
}

fn temporal(ty: TemporalType, value: TemporalValue) -> Result<String> {
    let mut text = String::new();
    temporal_value::format(&mut text, ty, value, TemporalTextFormat::Cast)
        .map_err(|e| SqlCompileError::Compilation(e.to_string()))?;
    Ok(text)
}

fn timestamp(v: i64, precision: TemporalPrecision, zoned: bool) -> Result<String> {
    let picos = i128::from(v) * i128::from(precision.picosecond_step());
    let t = TemporalMicros::from_picos(picos)
        .ok_or_else(|| SqlCompileError::Compilation("IO timestamp outside its SQL range".into()))?;
    if zoned {
        temporal(
            TemporalType::TimestampWithTimeZone(precision),
            TemporalValue::TimestampWithTimeZone {
                instant: t,
                zone: TimeZoneKey::UTC,
            },
        )
    } else {
        temporal(
            TemporalType::Timestamp(precision),
            TemporalValue::Timestamp(t),
        )
    }
}

pub(super) fn render(value: &V, ty: &FunctionValueType) -> Result<String> {
    use TemporalPrecision as P;
    use novarocks_functions::{carrier_text, decimal_text::format_decimal_with_scale};
    Ok(match value {
        V::Boolean(v) => v.to_string(),
        V::TinyInt(v) => v.to_string(),
        V::SmallInt(v) => v.to_string(),
        V::Integer(v) => v.to_string(),
        V::BigInt(v) => v.to_string(),
        V::Real(v) => carrier_text::format_float32_for_varchar(*v),
        V::Double(v) => carrier_text::format_float64_for_varchar(*v),
        V::Decimal {
            unscaled, scale, ..
        } => format_decimal_with_scale(*unscaled, *scale),
        V::Varchar(v) => {
            if let ValueKind::BoundedCharacter(c) = ty.value_type().kind()
                && c.kind() == novarocks_scalar_types::CharacterKind::Char
            {
                format!("{v:<width$}", width = c.length() as usize)
            } else {
                v.to_string()
            }
        }
        V::Date(days) => {
            let (year, month, day) =
                novarocks_functions::datetime_value::date32_to_gregorian(*days);
            if year < 0 {
                format!("-{:04}-{month:02}-{day:02}", year.unsigned_abs())
            } else if year > 9999 {
                format!("+{year}-{month:02}-{day:02}")
            } else {
                format!("{year:04}-{month:02}-{day:02}")
            }
        }
        V::Temporal { data_type, value } => temporal(*data_type, *value)?,
        V::TimeMicros(v) => temporal(
            TemporalType::Time(P::MICROSECONDS),
            TemporalValue::Time(
                v.checked_mul(P::MICROSECONDS.picosecond_step())
                    .ok_or_else(|| SqlCompileError::Compilation("Invalid TIME value".into()))?,
            ),
        )?,
        V::TimestampMillis(v) => timestamp(*v, P::DEFAULT, false)?,
        V::TimestampMicros(v) => timestamp(*v, P::MICROSECONDS, false)?,
        V::TimestampNanos(v) => timestamp(*v, P::NANOSECONDS, false)?,
        V::TimestampTzMicros(v) => timestamp(*v, P::MICROSECONDS, true)?,
        V::TimestampTzNanos(v) => timestamp(*v, P::NANOSECONDS, true)?,
        V::Uuid(v) => {
            let s = hex::encode(v);
            format!(
                "{}-{}-{}-{}-{}",
                &s[..8],
                &s[8..12],
                &s[12..16],
                &s[16..20],
                &s[20..]
            )
        }
        V::Varbinary(_) | V::Fixed(_) => {
            return Err(crate::analyze_error::AnalyzeError::unsupported_query_shape(
                "EXPLAIN cannot display a binary constraint as SQL text",
                novarocks_sql_parser::SYNTHETIC,
            )
            .into());
        }
    })
}
