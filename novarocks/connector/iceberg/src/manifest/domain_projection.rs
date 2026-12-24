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

use novarocks_connector_types::{
    Bound, ConnectorValue, ConnectorValueRef, ConnectorValueType, Range,
};
use uuid::Uuid;

use crate::iceberg::expr::PredicateOperator;
use crate::iceberg::spec::{Datum, PrimitiveLiteral, PrimitiveType};

pub(crate) fn range_comparisons(
    range: &Range,
) -> impl Iterator<Item = (PredicateOperator, &ConnectorValue)> {
    use PredicateOperator::*;
    [
        (range.low(), GreaterThanOrEq, GreaterThan),
        (range.high(), LessThanOrEq, LessThan),
    ]
    .into_iter()
    .filter_map(|(bound, inclusive, exclusive)| match bound {
        Bound::Unbounded => None,
        Bound::Inclusive(value) => Some((inclusive, value)),
        Bound::Exclusive(value) => Some((exclusive, value)),
    })
}

/// Source domains and commit predicates use the same lossless carrier conversion.
/// Callers remain responsible for agreeing on the exact original primitive.
pub(crate) fn connector_native_datum(
    value: &ConnectorValue,
    primitive: &PrimitiveType,
) -> Option<Datum> {
    Some(match value {
        ConnectorValue::Boolean(v) => Datum::bool(*v),
        ConnectorValue::TinyInt(v) => Datum::int(*v),
        ConnectorValue::SmallInt(v) => Datum::int(*v),
        ConnectorValue::Integer(v) => Datum::int(*v),
        ConnectorValue::BigInt(v) => Datum::long(*v),
        ConnectorValue::Real(v) => Datum::float(*v),
        ConnectorValue::Double(v) => Datum::double(*v),
        ConnectorValue::Decimal {
            unscaled, scale, ..
        } => {
            let PrimitiveType::Decimal { scale: target, .. } = primitive else {
                return None;
            };
            if i8::try_from(*target).ok()? != *scale {
                return None;
            }
            return Datum::try_from_bytes(&unscaled.to_be_bytes(), primitive.clone()).ok();
        }
        ConnectorValue::Date(v) => Datum::date(*v),
        ConnectorValue::TimeMicros(v) => Datum::time_micros(*v).ok()?,
        ConnectorValue::TimestampMicros(v) => Datum::timestamp_micros(*v),
        ConnectorValue::TimestampMillis(v) => Datum::timestamp_micros(v.checked_mul(1000)?),
        ConnectorValue::TimestampTzMicros(v) => Datum::timestamptz_micros(*v),
        ConnectorValue::TimestampNanos(v) => Datum::timestamp_nanos(*v),
        ConnectorValue::TimestampTzNanos(v) => Datum::timestamptz_nanos(*v),
        ConnectorValue::Temporal { .. } => return None,
        ConnectorValue::Varchar(v) => Datum::string(v),
        ConnectorValue::Varbinary(v) => Datum::binary(v.iter().copied()),
        ConnectorValue::Uuid(v) => Datum::uuid(Uuid::from_bytes(*v)),
        ConnectorValue::Fixed(v) => Datum::fixed(v.iter().copied()),
    })
}

/// The connector type whose values and order represent an Iceberg primitive.
pub(crate) fn connector_value_type(primitive: &PrimitiveType) -> Option<ConnectorValueType> {
    Some(match primitive {
        PrimitiveType::Boolean => ConnectorValueType::Boolean,
        PrimitiveType::Int => ConnectorValueType::Integer,
        PrimitiveType::Long => ConnectorValueType::BigInt,
        PrimitiveType::Float => ConnectorValueType::Real,
        PrimitiveType::Double => ConnectorValueType::Double,
        PrimitiveType::Decimal { precision, scale }
            if *precision <= 38 && *scale <= *precision && *scale <= u32::from(i8::MAX as u8) =>
        {
            ConnectorValueType::Decimal {
                precision: u8::try_from(*precision).ok()?,
                scale: i8::try_from(*scale).ok()?,
            }
        }
        PrimitiveType::Date => ConnectorValueType::Date,
        PrimitiveType::Time => ConnectorValueType::TimeMicros,
        PrimitiveType::Timestamp => ConnectorValueType::TimestampMicros,
        PrimitiveType::Timestamptz => ConnectorValueType::TimestampTzMicros,
        PrimitiveType::TimestampNs => ConnectorValueType::TimestampNanos,
        PrimitiveType::TimestamptzNs => ConnectorValueType::TimestampTzNanos,
        PrimitiveType::String => ConnectorValueType::Varchar,
        PrimitiveType::Uuid => ConnectorValueType::Uuid,
        PrimitiveType::Fixed(length) if *length <= u64::from(u32::MAX) => {
            ConnectorValueType::Fixed {
                length: u32::try_from(*length).ok()?,
            }
        }
        PrimitiveType::Binary => ConnectorValueType::Varbinary,
        PrimitiveType::Decimal { .. } | PrimitiveType::Fixed(_) => {
            return None;
        }
    })
}

/// Borrow a manifest literal as a value of its declared or legally promoted
/// type. NaN has no place in the order used by predicate ranges.
pub(crate) fn connector_value_ref<'a>(
    value: &'a PrimitiveLiteral,
    target: &PrimitiveType,
) -> Option<ConnectorValueRef<'a>> {
    use ConnectorValueRef as Value;
    use PrimitiveLiteral as L;
    use PrimitiveType as P;
    Some(match (target, value) {
        (P::Boolean, L::Boolean(v)) => Value::Boolean(*v),
        (P::Int, L::Int(v)) => Value::Integer(*v),
        (P::Long, L::Long(v)) => Value::BigInt(*v),
        (P::Long, L::Int(v)) => Value::BigInt(i64::from(*v)),
        (P::Float, L::Float(v)) if !v.is_nan() => Value::Real(v.0),
        (P::Double, L::Double(v)) if !v.is_nan() => Value::Double(v.0),
        (P::Double, L::Float(v)) if !v.is_nan() => Value::Double(f64::from(v.0)),
        (P::Decimal { precision, scale }, L::Int128(v)) => Value::Decimal {
            unscaled: *v,
            precision: u8::try_from(*precision).ok()?,
            scale: i8::try_from(*scale).ok()?,
        },
        (P::Date, L::Int(v)) => Value::Date(*v),
        (P::Time, L::Long(v)) => Value::TimeMicros(*v),
        (P::Timestamp, L::Long(v)) => Value::TimestampMicros(*v),
        (P::Timestamptz, L::Long(v)) => Value::TimestampTzMicros(*v),
        (P::TimestampNs, L::Long(v)) => Value::TimestampNanos(*v),
        (P::TimestamptzNs, L::Long(v)) => Value::TimestampTzNanos(*v),
        (P::String, L::String(v)) => Value::Varchar(v),
        (P::Uuid, L::UInt128(v)) => Value::Uuid(v.to_be_bytes()),
        (P::Fixed(n), L::Binary(v)) if usize::try_from(*n).ok() == Some(v.len()) => Value::Fixed(v),
        (P::Binary, L::Binary(v)) => Value::Varbinary(v),
        _ => return None,
    })
}
