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

use super::*;
use arrow::datatypes::{DataType, i256};
use novarocks_scalar_types::{TemporalRelationKey, ValueLogicalType};

// Keys retain SQL equality. Coordinates are only for comparison with measured
// bounds and for interpolating lengths, never for deduplication.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) enum Key {
    Integer(i128),
    Decimal(i256),
    Float(u64),
    Bytes(Vec<u8>),
    Temporal(TemporalRelationKey),
}

#[derive(Clone, Debug)]
pub(super) struct Point {
    pub key: Key,
    pub coordinate: Option<f64>,
}

impl Point {
    pub(super) fn integer(n: i128) -> Self {
        Self {
            key: Key::Integer(n),
            coordinate: (n.unsigned_abs() <= 1 << 53).then_some(n as f64),
        }
    }

    pub(super) fn float(n: f64) -> Self {
        // Trino orders every NaN after finite numbers and compares signed zeroes equal.
        let bits = if n.is_nan() {
            f64::NAN
        } else if n == 0. {
            0.
        } else {
            n
        }
        .to_bits();
        let sign = 1 << 63;
        Self {
            key: Key::Float(if bits & sign == 0 { bits ^ sign } else { !bits }),
            coordinate: n.is_finite().then_some(n),
        }
    }

    fn decimal(n: i256, scale: i8) -> Self {
        Self {
            key: Key::Decimal(n),
            coordinate: n
                .to_string()
                .parse::<f64>()
                .ok()
                .map(|v| v * 10f64.powi(-i32::from(scale))),
        }
    }

    fn bytes(bytes: &[u8]) -> Self {
        Self {
            key: Key::Bytes(bytes.to_vec()),
            coordinate: None,
        }
    }
}

pub(super) enum Endpoint {
    Null,
    Value(Point),
    Unsupported,
}

pub(super) fn read(
    arena: &ScalarArena,
    mut id: ScalarId,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Endpoint, SqlCompileError> {
    loop {
        work.step()?;
        let ty = arena.value_type(id);
        let dt = ty.data_type();
        let point = match arena.node(id) {
            ScalarNode::Nested(inner) => {
                id = *inner;
                continue;
            }
            ScalarNode::Cast {
                child, cast_mode, ..
            } if *cast_mode != Some(novarocks_scalar_types::TrinoCastMode::Try)
                && (crate::optimizer::scalar_expr::lossless_signed_widening(
                    arena.value_type(*child),
                    ty,
                ) || (dt.is_string()
                    && arena.data_type(*child).is_string()
                    && matches!(
                        ty.value_type().kind(),
                        novarocks_scalar_types::ValueKind::String
                    ))) =>
            {
                id = *child;
                continue;
            }
            ScalarNode::Literal(l) => match &l.0 {
                LiteralValue::Null => return Ok(Endpoint::Null),
                LiteralValue::Int(v) => Point::integer(i128::from(*v)),
                LiteralValue::LargeInt(v) => Point::integer(*v),
                LiteralValue::Bool(v) => Point::integer(i128::from(*v)),
                LiteralValue::Float(v) => Point::float(if dt == &DataType::Float32 {
                    *v as f32 as f64
                } else {
                    *v
                }),
                LiteralValue::String(v) => Point::bytes(v.as_bytes()),
                LiteralValue::Binary(v) => Point::bytes(v),
                LiteralValue::Decimal(v) => {
                    let (DataType::Decimal128(p, s) | DataType::Decimal256(p, s)) = dt else {
                        return Ok(Endpoint::Unsupported);
                    };
                    use novarocks_expression::typing::syntax_constant::decimal_coefficient_observed;
                    Point::decimal(decimal_coefficient_observed(v, *p, *s, work)?, *s)
                }
            },
            ScalarNode::Constant(v) => {
                validate_constant(arena, id, v, work)?;
                let phase = CompilePhase::Validate;
                let control = work.control();
                if let Some(t) = ty.value_type().temporal() {
                    let Some(value) = v.temporal_observed(phase, control)? else {
                        return Ok(Endpoint::Null);
                    };
                    let key = value.relation_key(t).map_err(|e| {
                        SqlCompileError::InvalidRequest(format!(
                            "Invalid temporal comparison value: {e:?}"
                        ))
                    })?;
                    Point {
                        key: Key::Temporal(key),
                        coordinate: crate::planning::statistics_bounds::timestamp_coordinate(value),
                    }
                } else {
                    if v.is_null_observed(phase, control)? {
                        return Ok(Endpoint::Null);
                    }
                    macro_rules! non_null {
                        ($value:expr) => {
                            $value.ok_or_else(|| {
                                SqlCompileError::InvalidRequest(
                                    "Non-null filter constant has no selected value".into(),
                                )
                            })?
                        };
                    }
                    match (ty.logical_type(), dt) {
                        (ValueLogicalType::LargeInt, _) => {
                            Point::integer(non_null!(v.try_largeint()?))
                        }
                        (
                            ValueLogicalType::Uuid | ValueLogicalType::IpAddress,
                            DataType::FixedSizeBinary(_),
                        ) => {
                            let array = v
                                .pool()
                                .array()
                                .as_any()
                                .downcast_ref::<arrow::array::FixedSizeBinaryArray>()
                                .ok_or_else(|| {
                                    SqlCompileError::InvalidRequest(
                                        "Invalid fixed 16-byte carrier".into(),
                                    )
                                })?;
                            Point::bytes(array.value(v.ordinal() as usize))
                        }
                        (
                            _,
                            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64,
                        ) => Point::integer(i128::from(non_null!(v.try_i64()?))),
                        (
                            _,
                            DataType::UInt8
                            | DataType::UInt16
                            | DataType::UInt32
                            | DataType::UInt64,
                        ) => Point::integer(i128::from(non_null!(v.try_u64()?))),
                        (_, DataType::Date32) => {
                            Point::integer(i128::from(non_null!(v.try_date32()?)))
                        }
                        (_, DataType::Boolean) => {
                            Point::integer(i128::from(non_null!(v.try_boolean()?)))
                        }
                        (_, DataType::Float32) => {
                            Point::float(f32::from_bits(non_null!(v.try_f32_bits()?)) as f64)
                        }
                        (_, DataType::Float64) => {
                            Point::float(f64::from_bits(non_null!(v.try_f64_bits()?)))
                        }
                        (_, DataType::Decimal128(_, s)) => {
                            Point::decimal(i256::from_i128(non_null!(v.try_decimal128()?)), *s)
                        }
                        (_, DataType::Decimal256(_, s)) => {
                            Point::decimal(non_null!(v.try_decimal256()?), *s)
                        }
                        (_, DataType::Utf8 | DataType::Utf8View | DataType::LargeUtf8) => {
                            Point::bytes(non_null!(v.utf8_observed(phase, control)?).as_bytes())
                        }
                        (
                            ValueLogicalType::Physical,
                            DataType::Binary | DataType::LargeBinary | DataType::BinaryView,
                        ) => Point::bytes(non_null!(v.binary_observed(phase, control)?)),
                        _ => return Ok(Endpoint::Unsupported),
                    }
                }
            }
            _ => return Ok(Endpoint::Unsupported),
        };
        work.step()?;
        return Ok(Endpoint::Value(point));
    }
}
