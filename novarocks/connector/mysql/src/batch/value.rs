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

//! Write the target's assigned values, with no string interpolation into SQL.
use super::{ConnectorExecutionResources, Error, Kind, SessionOffset, Value};
use crate::{NativeType, columns::BoundColumn};
use arrow_array::{
    Array, BinaryArray, BinaryViewArray, BooleanArray, Date32Array, Decimal128Array,
    DictionaryArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeBinaryArray, LargeStringArray, StringArray, StringViewArray,
    Time64MicrosecondArray, TimestampMicrosecondArray, TimestampNanosecondArray, types::Int32Type,
};
use arrow_schema::{DataType, TimeUnit};
use chrono::{DateTime, Datelike, NaiveDate, TimeDelta, Timelike};
use novarocks_connector_api::connector::{
    ConnectorResourceClass::WriterState, ConnectorResourceReservation,
};
use novarocks_functions::{
    KernelFailure,
    json_value::{self, JsonWork},
};
use novarocks_scalar_types::{
    NumberClass, NumberRef, PICOS_PER_DAY, PICOS_PER_MICROSECOND, TemporalMicros, TemporalType,
    TemporalValue, ValueKind, ValueLogicalType,
};

fn mismatch() -> Error {
    Error::new(Kind::InvalidRequest, "Invalid value for MySQL write column")
}

fn unsupported() -> Error {
    Error::new(Kind::Unsupported, "Unsupported MySQL write type")
}

pub(crate) struct Column {
    kind: ValueKind,
    encoding: Encoding,
}

enum Encoding {
    OldKey,
    NullOnly,
    UnsignedBigInt,
    Assigned,
}

impl Column {
    pub(crate) fn existing(column: BoundColumn) -> Self {
        let encoding = match column.mapping.write_target() {
            None => Encoding::NullOnly,
            Some(NativeType::UnsignedBigInt) => Encoding::UnsignedBigInt,
            Some(_) => Encoding::Assigned,
        };
        Self {
            kind: column.mapping.output,
            encoding,
        }
    }

    pub(crate) fn old_key() -> Self {
        Self {
            kind: ValueKind::Binary,
            encoding: Encoding::OldKey,
        }
    }

    fn null_parameter(&self) -> Result<Value, Error> {
        if matches!(self.encoding, Encoding::OldKey) {
            return Err(Error::new(
                Kind::InvalidRequest,
                "MySQL mutation lost its original primary key",
            ));
        }
        Ok(Value::NULL)
    }

    pub(crate) fn new(kind: ValueKind) -> Self {
        Self {
            kind,
            encoding: Encoding::Assigned,
        }
    }

    pub(super) fn parameter(
        &self,
        array: &dyn Array,
        row: usize,
        offset: SessionOffset,
        work: &mut RowWork<'_>,
    ) -> Result<Value, Error> {
        let (array, row) =
            if let Some(dict) = array.as_any().downcast_ref::<DictionaryArray<Int32Type>>() {
                let Some(index) = dict.key(row) else {
                    return self.null_parameter();
                };
                (dict.values().as_ref(), index)
            } else {
                (array, row)
            };
        // Trino's JdbcPageSink binds SQL NULL before calling the typed writer.
        if array.is_null(row) {
            return self.null_parameter();
        }
        match self.encoding {
            Encoding::NullOnly => {
                return Err(Error::new(
                    Kind::Unsupported,
                    "Cannot write non-NULL values to a MySQL column mapped to VARCHAR",
                ));
            }
            Encoding::UnsignedBigInt => {
                let n = downcast::<Decimal128Array>(array)?.value(row);
                return u64::try_from(n).map(Value::UInt).map_err(|_| mismatch());
            }
            Encoding::Assigned | Encoding::OldKey => {}
        }

        use ValueKind::{Nominal, Scalar};
        macro_rules! at {
            ($ty:ty) => {
                downcast::<$ty>(array)?.value(row)
            };
        }
        Ok(match &self.kind {
            Scalar(DataType::Boolean) => Value::from(at!(BooleanArray)),
            Scalar(DataType::Int8) => Value::from(at!(Int8Array)),
            Scalar(DataType::Int16) => Value::from(at!(Int16Array)),
            Scalar(DataType::Int32) => Value::from(at!(Int32Array)),
            Scalar(DataType::Int64) => Value::from(at!(Int64Array)),
            Scalar(DataType::Float32) => Value::Float(at!(Float32Array)),
            Scalar(DataType::Float64) => Value::Double(at!(Float64Array)),
            Scalar(DataType::Decimal128(_, _)) => {
                Value::from(downcast::<Decimal128Array>(array)?.value_as_string(row))
            }
            Scalar(DataType::Date32) => {
                let date = NaiveDate::default()
                    .checked_add_signed(TimeDelta::days(i64::from(at!(Date32Array))))
                    .ok_or_else(mismatch)?;
                Value::Date(
                    year(date)?,
                    date.month() as u8,
                    date.day() as u8,
                    0,
                    0,
                    0,
                    0,
                )
            }
            Scalar(DataType::Time64(TimeUnit::Microsecond)) => {
                let micros = at!(Time64MicrosecondArray);
                if !(0..PICOS_PER_DAY / PICOS_PER_MICROSECOND).contains(&micros) {
                    return Err(mismatch());
                }
                time(micros)
            }
            Scalar(DataType::Timestamp(TimeUnit::Microsecond, None)) => calendar(
                TemporalMicros::whole_micros(at!(TimestampMicrosecondArray)),
                SessionOffset(0),
            )?,
            Scalar(DataType::Timestamp(TimeUnit::Nanosecond, _)) => {
                let picos = i128::from(at!(TimestampNanosecondArray)) * 1000;
                calendar(
                    TemporalMicros::from_picos(picos).ok_or_else(mismatch)?,
                    SessionOffset(0),
                )?
            }
            ValueKind::Temporal(ty) => {
                let value = match ty {
                    TemporalType::Time(_) => TemporalValue::from_i64_carrier(*ty, at!(Int64Array)),
                    TemporalType::Timestamp(p) if p.fits_microseconds() => {
                        TemporalValue::from_i64_carrier(*ty, at!(TimestampMicrosecondArray))
                    }
                    TemporalType::Timestamp(_) | TemporalType::TimestampWithTimeZone(_) => {
                        TemporalValue::from_fixed_carrier(*ty, at!(FixedSizeBinaryArray))
                    }
                    _ => return Err(unsupported()),
                }
                .map_err(|_| mismatch())?;
                match value {
                    TemporalValue::Time(picos) => {
                        let rounded = (picos + PICOS_PER_MICROSECOND / 2) % PICOS_PER_DAY;
                        time(rounded / PICOS_PER_MICROSECOND)
                    }
                    TemporalValue::Timestamp(wall) => calendar(wall, SessionOffset(0))?,
                    TemporalValue::TimestampWithTimeZone { instant, .. } => {
                        calendar(instant, offset)?
                    }
                    _ => return Err(unsupported()),
                }
            }
            ValueKind::BoundedCharacter(_) | ValueKind::String => {
                let text = match array.data_type() {
                    DataType::Utf8 => at!(StringArray),
                    DataType::LargeUtf8 => at!(LargeStringArray),
                    DataType::Utf8View => at!(StringViewArray),
                    _ => return Err(mismatch()),
                };
                work.bytes(text.as_bytes())?
            }
            ValueKind::Binary => {
                let bytes = match array.data_type() {
                    DataType::Binary => at!(BinaryArray),
                    DataType::LargeBinary => at!(LargeBinaryArray),
                    DataType::BinaryView => at!(BinaryViewArray),
                    _ => return Err(mismatch()),
                };
                work.bytes(bytes)?
            }
            Nominal(ValueLogicalType::Number) => {
                let n = NumberRef::decode(at!(LargeBinaryArray)).map_err(|_| mismatch())?;
                if n.class() != NumberClass::Finite {
                    return Err(mismatch());
                }
                Value::from(n.to_string())
            }
            Nominal(ValueLogicalType::Json) => {
                let json = json_value::format(at!(LargeBinaryArray), work)
                    .map_err(|_| work.error.take().unwrap_or_else(mismatch))?;
                Value::from(json)
            }
            _ => return Err(unsupported()),
        })
    }
}

fn downcast<T: 'static>(array: &dyn Array) -> Result<&T, Error> {
    array.as_any().downcast_ref().ok_or_else(mismatch)
}

fn year(date: NaiveDate) -> Result<u16, Error> {
    match date.year() {
        y @ 1..=9999 => Ok(y as u16),
        _ => Err(mismatch()),
    }
}

fn time(micros: i64) -> Value {
    Value::Time(
        false,
        0,
        (micros / 3_600_000_000) as u8,
        (micros / 60_000_000 % 60) as u8,
        (micros / 1_000_000 % 60) as u8,
        (micros % 1_000_000) as u32,
    )
}

fn calendar(value: TemporalMicros, offset: SessionOffset) -> Result<Value, Error> {
    // The fractional part is nonnegative even for a timestamp before 1970.
    let rounded = value
        .micros()
        .checked_add(i64::from(value.picoseconds_of_microsecond() >= 500_000))
        .ok_or_else(mismatch)?;
    let local = DateTime::from_timestamp_micros(rounded)
        .and_then(|dt| {
            dt.naive_utc()
                .checked_add_signed(TimeDelta::minutes(i64::from(offset.0)))
        })
        .ok_or_else(mismatch)?;
    Ok(Value::Date(
        year(local.date())?,
        local.month() as u8,
        local.day() as u8,
        local.hour() as u8,
        local.minute() as u8,
        local.second() as u8,
        local.nanosecond() / 1000,
    ))
}

/// Retain variable-length parameter memory until the prepared execute returns.
pub(super) struct RowWork<'a> {
    resources: Option<&'a ConnectorExecutionResources>,
    retained: Option<ConnectorResourceReservation>,
    error: Option<Error>,
}

impl<'a> RowWork<'a> {
    pub(super) fn new(resources: Option<&'a ConnectorExecutionResources>) -> Self {
        Self {
            resources,
            retained: None,
            error: None,
        }
    }

    pub(super) fn start(&mut self, width: usize) -> Result<(), Error> {
        if let Some(resources) = self.resources {
            resources.checkpoint()?;
            self.retained =
                Some(resources.try_reserve(WriterState, (width * size_of::<Value>()) as u64)?);
        }
        Ok(())
    }

    fn bytes(&mut self, bytes: &[u8]) -> Result<Value, Error> {
        if let Some(grant) = &mut self.retained {
            grant.try_grow(bytes.len() as u64)?;
        }
        Ok(Value::from(bytes))
    }

    fn preserve(&mut self, error: Error) -> KernelFailure {
        self.error = Some(error);
        KernelFailure::ResourceExhausted
    }
}

impl JsonWork for RowWork<'_> {
    type Reservation = Option<ConnectorResourceReservation>;

    fn step(&mut self) -> Result<(), KernelFailure> {
        if let Some(resources) = self.resources {
            resources.checkpoint().map_err(|e| self.preserve(e))?;
        }
        Ok(())
    }

    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        self.resources
            .filter(|_| bytes != 0)
            .map(|r| r.try_reserve(WriterState, bytes as u64))
            .transpose()
            .map_err(|e| self.preserve(e))
    }

    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        if let Some(grant) = &mut self.retained {
            grant.try_grow(bytes as u64).map_err(|e| self.preserve(e))?;
        }
        Ok(())
    }
}
