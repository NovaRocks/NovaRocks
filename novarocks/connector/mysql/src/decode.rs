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

//! Convert a single pull batch using the interpretation frozen by the FE.
mod decimal;
pub(crate) mod header;
#[cfg(test)]
mod tests;
mod text;

use crate::{ColumnType, Conversion, Row, SessionOffset, Temporal, Value, columns::BoundColumn};
use arrow_array::{
    ArrayRef, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array, Int8Array,
    Int16Array, Int32Array, Int64Array, TimestampMicrosecondArray,
    builder::{BinaryViewBuilder, FixedSizeBinaryBuilder, LargeBinaryBuilder, StringViewBuilder},
};
use arrow_schema::DataType;
use chrono::NaiveDate;
use novarocks_connector_api::connector::{
    ConnectorExecutionResources, ConnectorResourceClass, ConnectorResourceReservation,
    read_stack::SourcePage,
};
use novarocks_connector_types::{ConnectorError as Error, ConnectorErrorKind};
use novarocks_functions::{
    KernelFailure,
    json_value::{self, JsonWork},
};
use novarocks_scalar_types::{
    Number, TemporalCarrier, TemporalMicros, TemporalType, TemporalValue, TimeZoneKey, ValueKind,
    ValueLogicalType,
};
use std::sync::Arc;
use text::utf8;

fn invalid(msg: &str) -> Error {
    Error::new(ConnectorErrorKind::CorruptData, msg)
}
fn mismatch() -> Error {
    invalid("MySQL result does not match its column binding")
}

pub(crate) fn page(
    rows: &[Row],
    columns: &[BoundColumn],
    offset: SessionOffset,
    resources: &ConnectorExecutionResources,
    estimate: u64,
) -> Result<SourcePage, Error> {
    resources.checkpoint()?;
    let mut owner = resources.try_reserve(ConnectorResourceClass::ReaderOutput, estimate)?;
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len().max(1));
    if columns.is_empty() {
        arrays.push(Arc::new(Int32Array::from_iter_values(std::iter::repeat_n(
            1,
            rows.len(),
        ))));
    }
    let mut bytes = 0u64;
    for (i, column) in columns.iter().enumerate() {
        resources.checkpoint()?;
        let a = array(rows, i, column, offset, Some(resources))?;
        bytes = bytes.saturating_add(a.get_array_memory_size() as u64);
        owner.try_grow(bytes.saturating_sub(owner.bytes()))?;
        arrays.push(a);
    }
    if columns.is_empty() {
        bytes = arrays[0].get_array_memory_size() as u64;
        owner.try_grow(bytes.saturating_sub(owner.bytes()))?;
    }
    SourcePage::try_new_accounted(rows.len(), arrays, owner.into_output(bytes)?)
}

fn present<'a>(row: &'a Row, i: usize, c: &BoundColumn) -> Result<Option<&'a Value>, Error> {
    let value = row.as_ref(i).ok_or_else(mismatch)?;
    if matches!(value, Value::NULL) {
        if !c.nullable {
            return Err(invalid("Unexpected NULL for non-nullable MySQL column"));
        }
        return Ok(None);
    }
    if matches!(value, Value::Date(0, 0, 0, ..)) && c.mapping.read != Conversion::ToVarchar {
        if c.mapping.read == Conversion::ZeroDateToNull {
            return Ok(None);
        }
        return Err(invalid("MySQL zero date cannot be converted"));
    }
    Ok(Some(value))
}

fn array(
    rows: &[Row],
    i: usize,
    c: &BoundColumn,
    offset: SessionOffset,
    resources: Option<&ConnectorExecutionResources>,
) -> Result<ArrayRef, Error> {
    use DataType::*;
    use ValueKind::{Nominal, Scalar};
    let values = || rows.iter().map(|row| present(row, i, c));
    macro_rules! primitive {
        ($ty:ty,$pat:pat=>$out:expr) => {{
            let result = values()
                .map(|entry| match entry? {
                    None => Ok(None),
                    Some($pat) => Ok(Some($out)),
                    _ => Err(mismatch()),
                })
                .collect::<Result<Vec<_>, Error>>()?;
            Arc::new(<$ty>::from(result))
        }};
    }
    macro_rules! integer {
        ($array:ty,$ty:ty) => {{
            let result = values()
                .map(|entry| {
                    entry?
                        .map(|v| {
                            integer(v).and_then(|n| <$ty>::try_from(n).map_err(|_| mismatch()))
                        })
                        .transpose()
                })
                .collect::<Result<Vec<_>, Error>>()?;
            Arc::new(<$array>::from(result))
        }};
    }
    let a: ArrayRef = match &c.mapping.output {
        Scalar(Boolean) => {
            primitive!(BooleanArray,Value::Bytes(bits)=>match bits.as_slice(){[0]=>false,[1]=>true,_=>return Err(mismatch())})
        }
        Scalar(Int8) => integer!(Int8Array, i8),
        Scalar(Int16) => integer!(Int16Array, i16),
        Scalar(Int32) => integer!(Int32Array, i32),
        Scalar(Int64)
            if c.original.aggregate == Some(crate::columns::AggregateWire::IntegerSum) =>
        {
            primitive!(Int64Array,Value::Bytes(text)=>utf8(text)?.parse::<i64>().map_err(|_|invalid("MySQL integer sum overflow"))?)
        }
        Scalar(Int64) => integer!(Int64Array, i64),
        Scalar(Float32) => primitive!(Float32Array,Value::Float(n)=>*n),
        Scalar(Float64) => primitive!(Float64Array,Value::Double(n)=>*n),
        Scalar(Date32) => primitive!(Date32Array,Value::Date(y,m,d,0,0,0,0)=> {
            let date=NaiveDate::from_ymd_opt((*y).into(),(*m).into(),(*d).into()).ok_or_else(||invalid("Invalid MySQL DATE"))?;
            (date-NaiveDate::default()).num_days().try_into().map_err(|_|mismatch())?
        }),
        Scalar(Decimal128(p, s)) => {
            let nums = values()
                .map(|entry| {
                    entry?
                        .map(|value| decimal_value(value, c, *p, *s))
                        .transpose()
                })
                .collect::<Result<Vec<_>, Error>>()?;
            Arc::new(
                Decimal128Array::from(nums)
                    .with_precision_and_scale(*p, *s)
                    .map_err(|_| mismatch())?,
            )
        }
        ValueKind::Temporal(ty) => match ty {
            TemporalType::Time(_) => primitive!(Int64Array,Value::Time(negative,days,h,m,s,us)=>{
                if *negative || *days!=0 || *h>23 || *m>59 || *s>59 || *us>=1_000_000 {return Err(invalid("MySQL TIME outside time of day"));}
                let picos=((i64::from(*h)*3600+i64::from(*m)*60+i64::from(*s))*1_000_000+i64::from(*us))*1_000_000;
                TemporalValue::Time(picos).validate(*ty).map_err(|_|mismatch())?;
                picos
            }),
            TemporalType::Timestamp(_) => {
                primitive!(TimestampMicrosecondArray,v @ Value::Date(..)=>{
                    let Temporal::Calendar(local)=offset.decode(ColumnType::MYSQL_TYPE_DATETIME,v).map_err(|_|mismatch())? else {return Err(mismatch())};
                    let micros=local.and_utc().timestamp_micros();
                    TemporalValue::Timestamp(TemporalMicros::whole_micros(micros)).validate(*ty).map_err(|_|mismatch())?;
                    micros
                })
            }
            TemporalType::TimestampWithTimeZone(_) => {
                let mut result = FixedSizeBinaryBuilder::with_capacity(rows.len(), 14);
                for value in values() {
                    let Some(v) = value? else {
                        result.append_null();
                        continue;
                    };
                    let Temporal::Instant(time) = offset
                        .decode(ColumnType::MYSQL_TYPE_TIMESTAMP, v)
                        .map_err(|_| mismatch())?
                    else {
                        return Err(mismatch());
                    };
                    let typed = TemporalValue::TimestampWithTimeZone {
                        instant: TemporalMicros::whole_micros(time.timestamp_micros()),
                        zone: TimeZoneKey::UTC,
                    };
                    let TemporalCarrier::ZonedTimestamp(bytes) =
                        typed.to_carrier(*ty).map_err(|_| mismatch())?
                    else {
                        return Err(mismatch());
                    };
                    result.append_value(bytes).map_err(|_| mismatch())?;
                }
                Arc::new(result.finish())
            }
            _ => return Err(mismatch()),
        },
        ValueKind::String | ValueKind::BoundedCharacter(_) => {
            let mut result = StringViewBuilder::with_capacity(rows.len());
            for value in values() {
                if let Some(v) = value? {
                    result.append_value(text::text(c, v)?.as_ref());
                } else {
                    result.append_null();
                }
            }
            Arc::new(result.finish())
        }
        ValueKind::Binary => {
            let mut result = BinaryViewBuilder::with_capacity(rows.len());
            for value in values() {
                match value? {
                    Some(Value::Bytes(b)) => result.append_value(b),
                    None => result.append_null(),
                    _ => return Err(mismatch()),
                }
            }
            Arc::new(result.finish())
        }
        Nominal(kind @ (ValueLogicalType::Json | ValueLogicalType::Number)) => {
            let mut result = LargeBinaryBuilder::new();
            for value in values() {
                let Some(v) = value? else {
                    result.append_null();
                    continue;
                };
                let Value::Bytes(bytes) = v else {
                    return Err(mismatch());
                };
                let raw = utf8(bytes)?;
                if *kind == ValueLogicalType::Number {
                    result.append_value(
                        raw.parse::<Number>()
                            .map_err(|_| invalid("Invalid MySQL NUMBER"))?
                            .as_bytes(),
                    );
                } else {
                    let mut work = Json {
                        resources,
                        scratch: None,
                        error: None,
                    };
                    let bytes = json_value::parse(raw, &mut work).map_err(|_| {
                        work.error
                            .take()
                            .unwrap_or_else(|| invalid("Invalid MySQL JSON"))
                    })?;
                    result.append_value(bytes);
                }
            }
            Arc::new(result.finish())
        }
        _ => return Err(mismatch()),
    };
    Ok(a)
}

fn integer(v: &Value) -> Result<i128, Error> {
    match v {
        Value::Int(n) => Ok((*n).into()),
        Value::UInt(n) => Ok((*n).into()),
        _ => Err(mismatch()),
    }
}

fn decimal_value(value: &Value, c: &BoundColumn, precision: u8, scale: i8) -> Result<i128, Error> {
    if c.original.kind == "bigint" {
        return u64::try_from(integer(value)?)
            .map(i128::from)
            .map_err(|_| mismatch());
    }
    let Value::Bytes(bytes) = value else {
        return Err(mismatch());
    };
    let mode = match c.mapping.read {
        Conversion::RoundHalfUp { .. } => "HALF_UP",
        Conversion::Decimal { rounding, .. } => rounding,
        _ => "UNNECESSARY",
    };
    decimal::coefficient(
        utf8(bytes)?,
        precision,
        u8::try_from(scale).map_err(|_| mismatch())?,
        mode,
    )
}

struct Json<'a> {
    resources: Option<&'a ConnectorExecutionResources>,
    scratch: Option<ConnectorResourceReservation>,
    error: Option<Error>,
}
impl Json<'_> {
    fn preserve(&mut self, e: Error) -> KernelFailure {
        self.error = Some(e);
        KernelFailure::ResourceExhausted
    }
}
impl JsonWork for Json<'_> {
    type Reservation = Option<ConnectorResourceReservation>;
    fn step(&mut self) -> Result<(), KernelFailure> {
        if let Some(r) = self.resources {
            r.checkpoint().map_err(|e| self.preserve(e))?;
        }
        Ok(())
    }
    fn reserve(&mut self, bytes: usize) -> Result<Self::Reservation, KernelFailure> {
        let Some(r) = self.resources.filter(|_| bytes > 0) else {
            return Ok(None);
        };
        r.try_reserve(ConnectorResourceClass::ReaderState, bytes as u64)
            .map(Some)
            .map_err(|e| self.preserve(e))
    }
    fn reserve_output(&mut self, bytes: usize) -> Result<(), KernelFailure> {
        if let Some(r) = &mut self.scratch {
            r.try_grow(bytes as u64).map_err(|e| self.preserve(e))?;
        } else {
            self.scratch = self.reserve(bytes)?;
        }
        Ok(())
    }
}
