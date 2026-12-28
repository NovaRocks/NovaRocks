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

//! Semantic render facts are independent from Arrow's runtime carrier. This
//! preparation check compares the frozen type with its canonical storage
//! schema; dictionary/view hydration remains an execution capability.

use crate::{
    FunctionValueType, IntervalField, IntervalQualifier, TemporalPrecision, TemporalType,
    TemporalTypeError, ValueKind, ValueLogicalType, ValueTypeRef,
};
use novarocks_result_types::{RenderField, RenderIntervalField, RenderTemporalType, RenderType};

impl From<TemporalType> for RenderTemporalType {
    fn from(value: TemporalType) -> Self {
        match value {
            TemporalType::Time(p) => Self::Time(p.digits()),
            TemporalType::TimeWithTimeZone(p) => Self::TimeWithTimeZone(p.digits()),
            TemporalType::Timestamp(p) => Self::Timestamp(p.digits()),
            TemporalType::TimestampWithTimeZone(p) => Self::TimestampWithTimeZone(p.digits()),
            TemporalType::Interval(q) => Self::Interval {
                start: q.start().into(),
                end: q.end().into(),
                leading_precision: q.leading_precision(),
                fractional_precision: q.fractional_precision().digits(),
            },
        }
    }
}

impl TryFrom<RenderTemporalType> for TemporalType {
    type Error = TemporalTypeError;

    fn try_from(value: RenderTemporalType) -> Result<Self, Self::Error> {
        use RenderTemporalType as R;
        Ok(match value {
            R::Time(p) => Self::Time(TemporalPrecision::new(p)?),
            R::TimeWithTimeZone(p) => Self::TimeWithTimeZone(TemporalPrecision::new(p)?),
            R::Timestamp(p) => Self::Timestamp(TemporalPrecision::new(p)?),
            R::TimestampWithTimeZone(p) => Self::TimestampWithTimeZone(TemporalPrecision::new(p)?),
            R::Interval {
                start,
                end,
                leading_precision,
                fractional_precision,
            } => Self::Interval(IntervalQualifier::new(
                start.into(),
                end.into(),
                leading_precision,
                TemporalPrecision::new(fractional_precision)?,
            )?),
        })
    }
}

impl From<IntervalField> for RenderIntervalField {
    fn from(value: IntervalField) -> Self {
        match value {
            IntervalField::Year => Self::Year,
            IntervalField::Month => Self::Month,
            IntervalField::Day => Self::Day,
            IntervalField::Hour => Self::Hour,
            IntervalField::Minute => Self::Minute,
            IntervalField::Second => Self::Second,
        }
    }
}

impl From<RenderIntervalField> for IntervalField {
    fn from(value: RenderIntervalField) -> Self {
        match value {
            RenderIntervalField::Year => Self::Year,
            RenderIntervalField::Month => Self::Month,
            RenderIntervalField::Day => Self::Day,
            RenderIntervalField::Hour => Self::Hour,
            RenderIntervalField::Minute => Self::Minute,
            RenderIntervalField::Second => Self::Second,
        }
    }
}

pub fn render_field_matches_declaration(
    render: &RenderField,
    declaration: &FunctionValueType,
) -> bool {
    render_field_matches_storage(render, declaration.data_type(), declaration.nullable())
        && render_exact_declarations_match(render, declaration.value_type())
}

fn render_exact_declarations_match(render: &RenderField, value: &ValueTypeRef) -> bool {
    use RenderType as R;
    match (&render.render_type, value.kind()) {
        (R::Json, ValueKind::Nominal(ValueLogicalType::Json)) => true,
        (R::Json, _) | (_, ValueKind::Nominal(ValueLogicalType::Json)) => false,
        (R::Uuid, ValueKind::Nominal(ValueLogicalType::Uuid)) => true,
        (R::Uuid, _) | (_, ValueKind::Nominal(ValueLogicalType::Uuid)) => false,
        (R::IpAddress, ValueKind::Nominal(ValueLogicalType::IpAddress)) => true,
        (R::IpAddress, _) | (_, ValueKind::Nominal(ValueLogicalType::IpAddress)) => false,
        (R::Color, ValueKind::Nominal(ValueLogicalType::Color)) => true,
        (R::Color, _) | (_, ValueKind::Nominal(ValueLogicalType::Color)) => false,
        (R::Number, ValueKind::Nominal(ValueLogicalType::Number)) => true,
        (R::Number, _) | (_, ValueKind::Nominal(ValueLogicalType::Number)) => false,
        (R::HyperLogLog, ValueKind::Nominal(ValueLogicalType::HyperLogLog))
        | (R::QDigestBigint, ValueKind::Nominal(ValueLogicalType::QDigestBigint))
        | (R::QDigestReal, ValueKind::Nominal(ValueLogicalType::QDigestReal))
        | (R::QDigestDouble, ValueKind::Nominal(ValueLogicalType::QDigestDouble))
        | (R::TDigest, ValueKind::Nominal(ValueLogicalType::TDigest))
        | (R::SetDigest, ValueKind::Nominal(ValueLogicalType::SetDigest)) => true,
        (
            R::HyperLogLog
            | R::QDigestBigint
            | R::QDigestReal
            | R::QDigestDouble
            | R::TDigest
            | R::SetDigest,
            _,
        )
        | (
            _,
            ValueKind::Nominal(
                ValueLogicalType::HyperLogLog
                | ValueLogicalType::QDigestBigint
                | ValueLogicalType::QDigestReal
                | ValueLogicalType::QDigestDouble
                | ValueLogicalType::TDigest
                | ValueLogicalType::SetDigest,
            ),
        ) => false,
        (R::BoundedCharacter(render), ValueKind::BoundedCharacter(declared)) => render == declared,
        (R::BoundedCharacter(_), _) | (_, ValueKind::BoundedCharacter(_)) => false,
        (R::Temporal(render), ValueKind::Temporal(declared)) => *render == (*declared).into(),
        (R::Temporal(_), _) | (_, ValueKind::Temporal(_)) => false,
        (R::List(render), ValueKind::List(item)) => render_exact_declarations_match(render, item),
        (R::Map { key, value }, ValueKind::Map { key: kt, value: vt }) => {
            render_exact_declarations_match(key, kt) && render_exact_declarations_match(value, vt)
        }
        (R::Struct(render), ValueKind::Struct(fields)) => {
            render.iter().zip(fields).all(|(render, field)| {
                render_exact_declarations_match(&render.field, field.value_type())
            })
        }
        _ => true,
    }
}

pub fn render_field_matches_storage(
    render: &novarocks_result_types::RenderField,
    data_type: &arrow_schema::DataType,
    nullable: bool,
) -> bool {
    render.nullable == nullable && render_carrier_matches(&render.render_type, data_type)
}

fn render_carrier_matches(
    render: &novarocks_result_types::RenderType,
    carrier: &arrow_schema::DataType,
) -> bool {
    use arrow_schema::{DataType as D, TimeUnit as U};
    use novarocks_result_types::{RenderTimeUnit as T, RenderType as R};
    let time_matches = |render: &T, carrier: &U| {
        matches!(
            (render, carrier),
            (T::Second, U::Second)
                | (T::Millisecond, U::Millisecond)
                | (T::Microsecond, U::Microsecond)
                | (T::Nanosecond, U::Nanosecond)
        )
    };
    let field_matches = |render: &novarocks_result_types::RenderField,
                         carrier: &arrow_schema::Field| {
        render.nullable == carrier.is_nullable()
            && render_carrier_matches(&render.render_type, carrier.data_type())
    };
    match (render, carrier) {
        (R::Null, D::Null)
        | (R::Boolean, D::Boolean)
        | (R::SignedInteger(8), D::Int8)
        | (R::SignedInteger(16), D::Int16)
        | (R::SignedInteger(32) | R::Color, D::Int32)
        | (R::SignedInteger(64), D::Int64)
        | (R::UnsignedInteger(8), D::UInt8)
        | (R::UnsignedInteger(16), D::UInt16)
        | (R::UnsignedInteger(32), D::UInt32)
        | (R::UnsignedInteger(64), D::UInt64)
        | (R::LargeInt | R::Uuid | R::IpAddress, D::FixedSizeBinary(16))
        | (R::Float32, D::Float32)
        | (R::Float64, D::Float64)
        | (R::String | R::BoundedCharacter(_), D::Utf8 | D::LargeUtf8 | D::Utf8View)
        | (R::Binary, D::Binary | D::BinaryView)
        | (
            R::HyperLogLog
            | R::QDigestBigint
            | R::QDigestReal
            | R::QDigestDouble
            | R::TDigest
            | R::SetDigest
            | R::Opaque(_),
            D::Binary,
        )
        | (R::Json | R::Variant | R::Number, D::LargeBinary)
        | (R::Date, D::Date32) => true,
        (
            R::Decimal {
                bits: 128,
                precision,
                scale,
            },
            D::Decimal128(p, s),
        )
        | (
            R::Decimal {
                bits: 256,
                precision,
                scale,
            },
            D::Decimal256(p, s),
        ) => precision == p && scale == s,
        (R::Time { unit }, D::Time32(u) | D::Time64(u)) => time_matches(unit, u),
        (R::Timestamp { unit, timezone }, D::Timestamp(u, zone)) => {
            time_matches(unit, u) && timezone.as_deref() == zone.as_deref()
        }
        (R::Temporal(ty), _) => {
            TemporalType::try_from(*ty).is_ok_and(|ty| ty.carrier() == *carrier)
        }
        (R::List(child), D::List(field)) => field_matches(child, field),
        (R::Map { key, value }, D::Map(entries, _)) => match entries.data_type() {
            D::Struct(fields) if fields.len() == 2 => {
                field_matches(key, &fields[0]) && field_matches(value, &fields[1])
            }
            _ => false,
        },
        (R::Struct(render), D::Struct(fields)) => {
            render.len() == fields.len()
                && render
                    .iter()
                    .zip(fields)
                    .all(|(r, f)| r.name == *f.name() && field_matches(&r.field, f))
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::{DataType as D, Field};
    use novarocks_result_types::{OpaqueRenderType, RenderPresentation};
    use std::sync::Arc;

    #[test]
    fn render_occurrences_accept_ordinary_views_and_keep_opaque_storage_exact() {
        let field = |render_type| RenderField {
            presentation: RenderPresentation::TrinoValue,
            render_type,
            nullable: true,
        };
        assert!(render_field_matches_declaration(
            &field(RenderType::String),
            &FunctionValueType::new(D::Utf8View, true),
        ));
        assert!(render_field_matches_declaration(
            &field(RenderType::Binary),
            &FunctionValueType::new(D::BinaryView, true),
        ));
        assert!(render_field_matches_declaration(
            &field(RenderType::List(Box::new(field(RenderType::String)))),
            &FunctionValueType::new(
                D::List(Arc::new(Field::new("item", D::Utf8View, true))),
                true
            ),
        ));
        let opaque = field(RenderType::Opaque(OpaqueRenderType::Percentile));
        assert!(render_field_matches_storage(&opaque, &D::Binary, true));
        assert!(!render_field_matches_storage(&opaque, &D::BinaryView, true));
    }
}
