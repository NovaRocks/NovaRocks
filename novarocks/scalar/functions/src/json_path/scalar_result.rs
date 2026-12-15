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

use super::buffers::{BufferWork, PathBuffer};
use super::{PathItem, PathOutputError};
use crate::cast::{CastRowResult, json_path_fixed_cast};
use crate::json_value::{self, JsonWork, Kind, Scalar};
use crate::kernel_control::internal;
use crate::{EvaluationCheckpoints, KernelEvaluationControl, KernelFailure};
use arrow_schema::DataType;
use novarocks_scalar_types::{CharacterKind, FunctionValueType, TemporalValue, ValueKind};

pub enum PathScalarResult<R> {
    Null,
    Bool(bool),
    Integer(i64),
    Float(f64),
    Decimal(i128),
    Date(i32),
    Temporal(TemporalValue),
    Text(PathBuffer<R>),
}

pub(super) fn convert_path_value<W: json_value::JsonScalarWork>(
    item: &PathItem<'_>,
    target: &FunctionValueType,
    time: crate::temporal_cast::Facts,
    control: &dyn KernelEvaluationControl,
    work: &mut W,
) -> Result<PathScalarResult<W::Reservation>, PathOutputError> {
    let scalar = match item {
        PathItem::Null => return Ok(PathScalarResult::Null),
        PathItem::Scalar(scalar) => *scalar,
        PathItem::Char { text, .. } => Scalar::String(text),
        PathItem::Number(number) => Scalar::Number(number.as_number()),
        PathItem::GeneratedObject(_) => return Err(value_error()),
        PathItem::JsonValue(node) => {
            match node
                .kind_observed(|| work.step())
                .map_err(|error| match error {
                    json_value::ObservedError::Value(error) => KernelFailure::from_domain(error),
                    json_value::ObservedError::Control(error) => error,
                })? {
                Kind::Null => return Ok(PathScalarResult::Null),
                Kind::Scalar(scalar) => scalar,
                _ => return Err(value_error()),
            }
        }
    };
    use crate::temporal_cast::{Input, Output, Pair, Type};
    if let Some(target_type) = Type::project(target)
        && (target_type.temporal().is_some() || matches!(target_type, Type::Date))
    {
        if let (Type::Date, Scalar::String(text)) = (target_type, scalar) {
            return work
                .parse_text(text, crate::datetime_value::parse_trino_date32)?
                .map(PathScalarResult::Date)
                .ok_or_else(value_error);
        }
        let source = match scalar {
            Scalar::Temporal { ty, value } => Some((Type::Temporal(ty), Input::Temporal(value))),
            Scalar::Date(value) => Some((Type::Date, Input::Date(value))),
            Scalar::String(text) => Some((Type::Text, Input::Text(text))),
            _ => None,
        };
        if let Some((source_type, source)) = source
            && let Some(pair) = Pair::bind_types(source_type, target_type)
        {
            let converted = match source {
                Input::Text(text) => {
                    work.parse_text(text, |text| pair.convert(Input::Text(text), time))?
                }
                input => {
                    work.step()?;
                    pair.convert(input, time)
                }
            };
            return match converted? {
                Output::Date(value) => Ok(PathScalarResult::Date(value)),
                Output::Temporal(value) => Ok(PathScalarResult::Temporal(value)),
                _ => Err(internal("path cast returned a different temporal carrier").into()),
            };
        }
        if target_type.temporal().is_some() {
            return Err(value_error());
        }
    }
    if matches!(target.data_type(), DataType::Utf8 | DataType::Utf8View) {
        return render_scalar(scalar, target, control, work).map(PathScalarResult::Text);
    }
    let mut checkpoints = EvaluationCheckpoints::new(control);
    let result = json_path_fixed_cast(scalar, target, &mut checkpoints)?;
    checkpoints.finish()?;
    let value = match result.ok_or_else(value_error)? {
        CastRowResult::Boolean(value) => PathScalarResult::Bool(value),
        CastRowResult::Signed(value) if target.data_type() == &DataType::Date32 => {
            PathScalarResult::Date(
                i32::try_from(value)
                    .map_err(|_| internal("path date cast result exceeds DATE representation"))?,
            )
        }
        CastRowResult::Signed(value) => PathScalarResult::Integer(value),
        CastRowResult::Float32(value) => PathScalarResult::Float(f64::from(value)),
        CastRowResult::Float64(value) => PathScalarResult::Float(value),
        CastRowResult::Decimal128(value) => PathScalarResult::Decimal(value),
        CastRowResult::Null => PathScalarResult::Null,
        _ => return Err(internal("SQL/JSON path selected an unexpected result carrier").into()),
    };
    Ok(value)
}

fn value_error() -> PathOutputError {
    PathOutputError::Data("JSON_VALUE result cannot be converted to RETURNING type")
}

impl From<crate::temporal_value::LiteralError> for PathOutputError {
    fn from(_: crate::temporal_value::LiteralError) -> Self {
        value_error()
    }
}

fn render_scalar<W: JsonWork>(
    scalar: Scalar<'_>,
    target: &FunctionValueType,
    control: &dyn KernelEvaluationControl,
    work: &mut W,
) -> Result<PathBuffer<W::Reservation>, PathOutputError> {
    let mut fixed = json_value::FixedText::<256>::new();
    let text = if let Scalar::String(text) = scalar {
        text
    } else {
        let mut checkpoints = EvaluationCheckpoints::new(control);
        json_value::write_scalar_cast(&mut fixed, scalar, &mut checkpoints)?;
        checkpoints.finish()?;
        fixed.as_str()
    };
    let (width, pad) = match target.value_type().kind() {
        ValueKind::BoundedCharacter(character) => (
            character.length() as usize,
            character.kind() == CharacterKind::Char,
        ),
        _ => (usize::MAX, false),
    };
    let mut bytes = 0;
    let mut chars = 0;
    for ch in text.chars().take(width) {
        work.step()?;
        bytes += ch.len_utf8();
        chars += 1;
    }
    let padding = if pad { width - chars } else { 0 };
    let mut output = BufferWork::new(work);
    let length = bytes
        .checked_add(padding)
        .ok_or(KernelFailure::ResourceExhausted)?;
    output.reserve_output(length)?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(length)
        .map_err(|_| KernelFailure::ResourceExhausted)?;
    for chunk in text.as_bytes()[..bytes].chunks(128) {
        output.step()?;
        result.extend_from_slice(chunk);
    }
    for _ in 0..padding {
        output.step()?;
        result.push(b' ');
    }
    output.finish(result).map_err(Into::into)
}
