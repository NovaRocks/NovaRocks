// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

use super::*;
use arrow_array as array;
use novarocks_scalar_types::{CharacterKind, TemporalType, TemporalValue, canonical_f32_bits};
use novarocks_value_arrays::decode::PreparedTemporalArray;

#[derive(Clone, Copy, Debug)]
pub(super) enum InputKind {
    Long,
    Real,
    Text { trim_padding: bool },
    Bytes,
    Temporal(TemporalType),
    Digest,
}

impl InputKind {
    pub(super) fn from_type(declaration: &FunctionValueType) -> Option<Self> {
        let kind = declaration.value_type().kind();
        Some(match kind {
            ValueKind::Scalar(
                DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Date32,
            ) => Self::Long,
            // Trino feeds COLOR to the long specialization. Palette names
            // are negative Int32 values, distinct from their RGB equivalents.
            ValueKind::Nominal(ValueLogicalType::Color) => Self::Long,
            ValueKind::Scalar(DataType::Decimal128(p, _)) if *p <= 18 => Self::Long,
            ValueKind::Scalar(DataType::Float32) => Self::Real,
            ValueKind::String => Self::Text {
                trim_padding: false,
            },
            ValueKind::BoundedCharacter(character) => Self::Text {
                trim_padding: matches!(character.kind(), CharacterKind::Char),
            },
            ValueKind::Binary
            | ValueKind::Nominal(
                ValueLogicalType::Uuid
                | ValueLogicalType::IpAddress
                | ValueLogicalType::HyperLogLog
                | ValueLogicalType::SetDigest
                | ValueLogicalType::QDigestBigint
                | ValueLogicalType::QDigestDouble
                | ValueLogicalType::QDigestReal,
            ) => Self::Bytes,
            ValueKind::Temporal(temporal) => match *temporal {
                TemporalType::Time(_) => Self::Temporal(*temporal),
                TemporalType::TimeWithTimeZone(p) if p.digits() <= 9 => Self::Temporal(*temporal),
                TemporalType::Timestamp(p) if p.fits_microseconds() => Self::Temporal(*temporal),
                TemporalType::TimestampWithTimeZone(p) if p.digits() <= 3 => {
                    Self::Temporal(*temporal)
                }
                TemporalType::Interval(q)
                    if q.is_year_month() || q.fractional_precision().fits_microseconds() =>
                {
                    Self::Temporal(*temporal)
                }
                _ => return None,
            },
            _ => return None,
        })
    }
}

pub(crate) fn supports_make_input(declaration: &FunctionValueType) -> bool {
    InputKind::from_type(declaration).is_some()
}

// DISTINCT compares SQL identities but the sketch hashes the original
// representation of the first contributing row, including its zone or sign.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum RowValue<'a> {
    Long { raw: i64, identity: i64 },
    Bytes(&'a [u8]),
}

impl RowValue<'_> {
    fn long(raw: i64) -> Self {
        Self::Long { raw, identity: raw }
    }
}

impl InputKind {
    pub(super) fn read_value<'a>(
        self,
        array: &'a ArrayRef,
        row: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Option<RowValue<'a>>, KernelFailure> {
        if row >= array.len() {
            return Err(invalid(
                "SetDigest argument is outside its original selected rows",
            ));
        }
        if array.is_null(row) {
            return Ok(None);
        }
        let value = match self {
            InputKind::Long => {
                let long = match array.data_type() {
                    DataType::Int8 => i64::from(read::<array::Int8Array>(array)?.value(row)),
                    DataType::Int16 => i64::from(read::<array::Int16Array>(array)?.value(row)),
                    DataType::Int32 => i64::from(read::<array::Int32Array>(array)?.value(row)),
                    DataType::Int64 => read::<array::Int64Array>(array)?.value(row),
                    DataType::Date32 => i64::from(read::<array::Date32Array>(array)?.value(row)),
                    DataType::Decimal128(_, _) => {
                        i64::try_from(read::<array::Decimal128Array>(array)?.value(row)).map_err(
                            |_| invalid("SetDigest short decimal exceeds its checked precision"),
                        )?
                    }
                    _ => return Err(invalid("SetDigest selected type is not a long carrier")),
                };
                RowValue::long(long)
            }
            InputKind::Real => {
                let value = read::<array::Float32Array>(array)?.value(row);

                RowValue::Long {
                    raw: i64::from(value.to_bits() as i32),
                    identity: i64::from(canonical_f32_bits(value) as i32),
                }
            }
            InputKind::Text { trim_padding } => {
                let text = match array.data_type() {
                    DataType::Utf8 => read::<array::StringArray>(array)?.value(row),
                    DataType::LargeUtf8 => read::<array::LargeStringArray>(array)?.value(row),
                    DataType::Utf8View => read::<array::StringViewArray>(array)?.value(row),
                    _ => return Err(invalid("SetDigest selected text has a foreign carrier")),
                };

                let mut bytes = text.as_bytes();
                if trim_padding {
                    let mut work = EvaluationCheckpoints::new(control);
                    while let Some(rest) = bytes.strip_suffix(b" ") {
                        work.step()?;
                        bytes = rest;
                    }
                    work.finish()?;
                }
                RowValue::Bytes(bytes)
            }
            InputKind::Digest | InputKind::Bytes => RowValue::Bytes(match array.data_type() {
                DataType::Binary => read::<BinaryArray>(array)?.value(row),
                DataType::LargeBinary => read::<array::LargeBinaryArray>(array)?.value(row),
                DataType::BinaryView => read::<array::BinaryViewArray>(array)?.value(row),
                DataType::FixedSizeBinary(16) => {
                    read::<array::FixedSizeBinaryArray>(array)?.value(row)
                }
                _ => return Err(invalid("SetDigest selected bytes have a foreign carrier")),
            }),
            InputKind::Temporal(temporal) => {
                let value = PreparedTemporalArray::bind(temporal, array.as_ref(), true)
                    .and_then(|values| values.value(row))
                    .map_err(KernelFailure::from_domain)?
                    .ok_or_else(|| invalid("SetDigest temporal source lost a non-NULL value"))?;

                match value {
                    TemporalValue::Time(picos) => RowValue::long(picos),
                    TemporalValue::TimeWithTimeZone {
                        picos,
                        offset_minutes,
                    } => {
                        let offset = i64::from(offset_minutes);
                        RowValue::Long {
                            raw: ((picos / 1_000) << 11) | (offset & 0x7ff),
                            identity: (picos - offset * 60_000_000_000_000)
                                .rem_euclid(86_400_000_000_000_000),
                        }
                    }
                    TemporalValue::Timestamp(value) | TemporalValue::IntervalDayTime(value) => {
                        RowValue::long(value.micros())
                    }
                    TemporalValue::TimestampWithTimeZone { instant, zone } => RowValue::Long {
                        raw: (instant.floor_millis() << 12) | i64::from(zone.raw()),
                        identity: instant.floor_millis(),
                    },
                    TemporalValue::IntervalYearMonth(value) => RowValue::long(i64::from(value)),
                }
            }
        };
        Ok(Some(value))
    }
}
