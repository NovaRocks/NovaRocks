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

//! Single-node primitive carrier projection for the flat v2 type table.
//! Nested references and complete value-type validation belong to the parent.
//! The parent observes this bounded converter with the original control.

use super::TypeCodecError;
use arrow::datatypes::{DataType, IntervalUnit, TimeUnit};
use novarocks_proto::{physical_type_v2 as wire, plan};
use novarocks_scalar_types::{CarrierParameterError, validate_arrow_carrier_parameters_observed};
use wire::carrier_type_definition::Kind;

type E = TypeCodecError;

fn parameters(data_type: &DataType) -> Result<(), E> {
    // Only a primitive node enters this helper: no nested fields, Union IDs or
    // unbounded traversal. The parent owns observation and full tree checks.
    validate_arrow_carrier_parameters_observed::<CarrierParameterError>(data_type, || Ok(()))
        .map_err(|_| E::InvalidShape("invalid primitive carrier parameters"))
}
fn encode_unit(unit: &TimeUnit) -> i32 {
    match unit {
        TimeUnit::Second => plan::ArrowTimeUnit::Second as i32,
        TimeUnit::Millisecond => plan::ArrowTimeUnit::Millisecond as i32,
        TimeUnit::Microsecond => plan::ArrowTimeUnit::Microsecond as i32,
        TimeUnit::Nanosecond => plan::ArrowTimeUnit::Nanosecond as i32,
    }
}
fn decode_unit(unit: i32) -> Result<TimeUnit, E> {
    match plan::ArrowTimeUnit::try_from(unit) {
        Ok(plan::ArrowTimeUnit::Second) => Ok(TimeUnit::Second),
        Ok(plan::ArrowTimeUnit::Millisecond) => Ok(TimeUnit::Millisecond),
        Ok(plan::ArrowTimeUnit::Microsecond) => Ok(TimeUnit::Microsecond),
        Ok(plan::ArrowTimeUnit::Nanosecond) => Ok(TimeUnit::Nanosecond),
        _ => Err(E::InvalidShape("unknown or unspecified time unit")),
    }
}
fn decimal(precision: u32, scale: i32, constructor: fn(u8, i8) -> DataType) -> Result<DataType, E> {
    let precision = u8::try_from(precision)
        .map_err(|_| E::InvalidShape("decimal precision is not representable"))?;
    let scale =
        i8::try_from(scale).map_err(|_| E::InvalidShape("decimal scale is not representable"))?;
    let data_type = constructor(precision, scale);
    parameters(&data_type)?;
    Ok(data_type)
}

pub(super) fn encode_scalar(data_type: &DataType) -> Result<Option<Kind>, E> {
    encode_scalar_core(data_type, true, None)
}

/// The selector is private to the original source encoder and contains the
/// actual immutable recipe loan. Callers cannot supply a skip-validation flag.
pub(super) fn encode_scalar_from_source(
    data_type: &DataType,
    source: super::encode::SourceLaw<'_>,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<Option<Kind>, E> {
    encode_scalar_core(data_type, source.is_strict(), Some(work))
}

fn encode_scalar_core(
    data_type: &DataType,
    _strict: bool,
    work: Option<&mut novarocks_scalar_types::CompileCheckpoints<'_>>,
) -> Result<Option<Kind>, E> {
    use plan::ArrowPrimitiveType as P;
    let kind = match data_type {
        DataType::Null => Kind::Primitive(P::Null as i32),
        DataType::Boolean => Kind::Primitive(P::Boolean as i32),
        DataType::Int8 => Kind::Primitive(P::Int8 as i32),
        DataType::Int16 => Kind::Primitive(P::Int16 as i32),
        DataType::Int32 => Kind::Primitive(P::Int32 as i32),
        DataType::Int64 => Kind::Primitive(P::Int64 as i32),
        DataType::UInt8 => Kind::Primitive(P::Uint8 as i32),
        DataType::UInt16 => Kind::Primitive(P::Uint16 as i32),
        DataType::UInt32 => Kind::Primitive(P::Uint32 as i32),
        DataType::UInt64 => Kind::Primitive(P::Uint64 as i32),
        DataType::Float16 => Kind::Primitive(P::Float16 as i32),
        DataType::Float32 => Kind::Primitive(P::Float32 as i32),
        DataType::Float64 => Kind::Primitive(P::Float64 as i32),
        DataType::Date32 => Kind::Primitive(P::Date32 as i32),
        DataType::Date64 => Kind::Primitive(P::Date64 as i32),
        DataType::Binary => Kind::Primitive(P::Binary as i32),
        DataType::BinaryView => Kind::Primitive(P::BinaryView as i32),
        DataType::LargeBinary => Kind::Primitive(P::LargeBinary as i32),
        DataType::Utf8 => Kind::Primitive(P::Utf8 as i32),
        DataType::Utf8View => Kind::Primitive(P::Utf8View as i32),
        DataType::LargeUtf8 => Kind::Primitive(P::LargeUtf8 as i32),
        DataType::Timestamp(unit, zone) => Kind::Timestamp(plan::ArrowTimestampType {
            unit: encode_unit(unit),
            timezone: match (zone, work) {
                (Some(zone), Some(work)) => {
                    Some(crate::arrow_metadata_v2::copy_string(zone, work)?)
                }
                (Some(zone), None) => Some(zone.to_string()),
                (None, _) => None,
            },
        }),
        DataType::Time32(unit) => Kind::Time32(plan::ArrowTimeType {
            unit: encode_unit(unit),
        }),
        DataType::Time64(unit) => Kind::Time64(plan::ArrowTimeType {
            unit: encode_unit(unit),
        }),
        DataType::Duration(unit) => Kind::Duration(plan::ArrowTimeType {
            unit: encode_unit(unit),
        }),
        DataType::Interval(unit) => Kind::Interval(match unit {
            IntervalUnit::YearMonth => plan::ArrowIntervalUnit::YearMonth as i32,
            IntervalUnit::DayTime => plan::ArrowIntervalUnit::DayTime as i32,
            IntervalUnit::MonthDayNano => plan::ArrowIntervalUnit::MonthDayNano as i32,
        }),
        DataType::FixedSizeBinary(width) => Kind::FixedSizeBinary(*width),
        DataType::Decimal32(precision, scale) => Kind::Decimal32(plan::ArrowDecimalType {
            precision: u32::from(*precision),
            scale: i32::from(*scale),
        }),
        DataType::Decimal64(precision, scale) => Kind::Decimal64(plan::ArrowDecimalType {
            precision: u32::from(*precision),
            scale: i32::from(*scale),
        }),
        DataType::Decimal128(precision, scale) => Kind::Decimal128(plan::ArrowDecimalType {
            precision: u32::from(*precision),
            scale: i32::from(*scale),
        }),
        DataType::Decimal256(precision, scale) => Kind::Decimal256(plan::ArrowDecimalType {
            precision: u32::from(*precision),
            scale: i32::from(*scale),
        }),
        DataType::List(_)
        | DataType::ListView(_)
        | DataType::FixedSizeList(_, _)
        | DataType::LargeList(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Union(_, _)
        | DataType::Dictionary(_, _)
        | DataType::Map(_, _)
        | DataType::RunEndEncoded(_, _) => return Ok(None),
    };
    parameters(data_type)?;
    Ok(Some(kind))
}

pub(super) fn decode_scalar(kind: &Kind) -> Result<Option<DataType>, E> {
    decode_scalar_core(kind, true)
}

/// This policy is derived only from the sealed original package graph. The
/// primitive/decimal/unit grammar stays with the same converter below.
pub(super) fn decode_scalar_in_package(
    kind: &Kind,
    graph: &super::PreparedPackageTypeGraph<'_>,
    id: u32,
    work: &mut novarocks_scalar_types::CompileCheckpoints<'_>,
) -> Result<Option<DataType>, E> {
    let strict = graph.domain(super::graph::Node::Carrier(id), work)?
        != super::PackageTypeRootDomain::Writer;
    decode_scalar_core(kind, strict)
}

fn decode_scalar_core(kind: &Kind, _strict: bool) -> Result<Option<DataType>, E> {
    use plan::ArrowPrimitiveType as P;
    let data_type = match kind {
        Kind::Primitive(value) => match P::try_from(*value) {
            Ok(P::Null) => DataType::Null,
            Ok(P::Boolean) => DataType::Boolean,
            Ok(P::Int8) => DataType::Int8,
            Ok(P::Int16) => DataType::Int16,
            Ok(P::Int32) => DataType::Int32,
            Ok(P::Int64) => DataType::Int64,
            Ok(P::Uint8) => DataType::UInt8,
            Ok(P::Uint16) => DataType::UInt16,
            Ok(P::Uint32) => DataType::UInt32,
            Ok(P::Uint64) => DataType::UInt64,
            Ok(P::Float16) => DataType::Float16,
            Ok(P::Float32) => DataType::Float32,
            Ok(P::Float64) => DataType::Float64,
            Ok(P::Date32) => DataType::Date32,
            Ok(P::Date64) => DataType::Date64,
            Ok(P::Binary) => DataType::Binary,
            Ok(P::BinaryView) => DataType::BinaryView,
            Ok(P::LargeBinary) => DataType::LargeBinary,
            Ok(P::Utf8) => DataType::Utf8,
            Ok(P::Utf8View) => DataType::Utf8View,
            Ok(P::LargeUtf8) => DataType::LargeUtf8,
            _ => return Err(E::InvalidShape("unknown or unspecified primitive type")),
        },
        Kind::Timestamp(value) => {
            let unit = decode_unit(value.unit)?;
            DataType::Timestamp(unit, value.timezone.as_deref().map(Into::into))
        }
        Kind::Time32(value) => DataType::Time32(decode_unit(value.unit)?),
        Kind::Time64(value) => DataType::Time64(decode_unit(value.unit)?),
        Kind::Duration(value) => DataType::Duration(decode_unit(value.unit)?),
        Kind::Interval(value) => {
            DataType::Interval(match plan::ArrowIntervalUnit::try_from(*value) {
                Ok(plan::ArrowIntervalUnit::YearMonth) => IntervalUnit::YearMonth,
                Ok(plan::ArrowIntervalUnit::DayTime) => IntervalUnit::DayTime,
                Ok(plan::ArrowIntervalUnit::MonthDayNano) => IntervalUnit::MonthDayNano,
                _ => return Err(E::InvalidShape("unknown or unspecified interval unit")),
            })
        }
        Kind::FixedSizeBinary(width) => DataType::FixedSizeBinary(*width),
        Kind::Decimal32(value) => decimal(value.precision, value.scale, DataType::Decimal32)?,
        Kind::Decimal64(value) => decimal(value.precision, value.scale, DataType::Decimal64)?,
        Kind::Decimal128(value) => decimal(value.precision, value.scale, DataType::Decimal128)?,
        Kind::Decimal256(value) => decimal(value.precision, value.scale, DataType::Decimal256)?,
        Kind::ListFieldId(_)
        | Kind::ListViewFieldId(_)
        | Kind::FixedSizeList(_)
        | Kind::LargeListFieldId(_)
        | Kind::LargeListViewFieldId(_)
        | Kind::StructType(_)
        | Kind::UnionType(_)
        | Kind::Dictionary(_)
        | Kind::Map(_)
        | Kind::RunEndEncoded(_) => return Ok(None),
    };
    parameters(&data_type)?;
    Ok(Some(data_type))
}

#[cfg(test)]
mod tests;
