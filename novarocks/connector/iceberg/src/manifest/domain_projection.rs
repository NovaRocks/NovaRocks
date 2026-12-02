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

use novarocks_spi::connector::read_stack::{Bound, ConnectorValue, Range};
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

pub(crate) fn shift_legacy_time_bound(literal: &Datum, include_zero: bool) -> Option<Datum> {
    let PrimitiveLiteral::Int(value) = *literal.literal() else {
        return None;
    };
    if value > 0 || (value == 0 && !include_zero) {
        return None;
    }
    Some(match literal.data_type() {
        PrimitiveType::Date => Datum::date(value + 1),
        PrimitiveType::Int => Datum::int(value + 1),
        _ => return None,
    })
}
