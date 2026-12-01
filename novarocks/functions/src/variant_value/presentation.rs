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

//! Trino JSON primitive projection. Callers own the destination, including
//! segmented escaping and base64 encoding for borrowed variable-width bytes.

use std::fmt::{self, Write};

use arrow_schema::TimeUnit;
use novarocks_value_arrays::variant::Primitive;

use crate::{
    datetime_value::{date32_to_gregorian, timestamp_to_naive},
    json_value::{Scalar, write_scalar_text},
};

#[derive(Debug, Clone, Copy)]
pub enum JsonPrimitive<'a> {
    Token,
    String(&'a [u8]),
    Binary(&'a [u8]),
}

/// Write one bounded token, or return the original string/binary bytes for
/// incremental encoding by the caller.
pub fn write_json_primitive<'a>(
    out: &mut impl Write,
    value: Primitive<'a>,
) -> Result<JsonPrimitive<'a>, fmt::Error> {
    use Primitive::*;
    match value {
        Null => out.write_str("null")?,
        Boolean(value) => write!(out, "{value}")?,
        Int8(value) => write!(out, "{value}")?,
        Int16(value) => write!(out, "{value}")?,
        Int32(value) => write!(out, "{value}")?,
        Int64(value) => write!(out, "{value}")?,
        Float(value) => float(out, f64::from(value), Scalar::Real(value))?,
        Double(value) => float(out, value, Scalar::Double(value))?,
        Decimal4(coefficient, scale) => decimal(out, i128::from(coefficient), scale)?,
        Decimal8(coefficient, scale) => decimal(out, i128::from(coefficient), scale)?,
        Decimal16(coefficient, scale) => decimal(out, coefficient, scale)?,
        Date(days) => {
            let (year, month, day) = date32_to_gregorian(days);
            out.write_char('"')?;
            write_year(out, year)?;
            write!(out, "-{month:02}-{day:02}\"")?;
        }
        TimeMicros(raw) => {
            const DAY: i64 = 86_400_000_000;
            if !(0..DAY).contains(&raw) {
                return Err(fmt::Error);
            }
            let seconds = raw / 1_000_000;
            let fraction = raw % 1_000_000;
            write!(
                out,
                "\"{:02}:{:02}:{:02}.{fraction:06}\"",
                seconds / 3600,
                seconds / 60 % 60,
                seconds % 60
            )?;
        }
        TimestampUtcMicros(raw) => timestamp(out, raw, TimeUnit::Microsecond, true)?,
        TimestampLocalMicros(raw) => timestamp(out, raw, TimeUnit::Microsecond, false)?,
        TimestampUtcNanos(raw) => timestamp(out, raw, TimeUnit::Nanosecond, true)?,
        TimestampLocalNanos(raw) => timestamp(out, raw, TimeUnit::Nanosecond, false)?,
        Uuid(bytes) => {
            let text = novarocks_value_arrays::uuid::format_uuid(bytes);
            let text = std::str::from_utf8(&text).map_err(|_| fmt::Error)?;
            write!(out, "\"{text}\"")?;
        }
        String(bytes) => return Ok(JsonPrimitive::String(bytes)),
        Binary(bytes) => return Ok(JsonPrimitive::Binary(bytes)),
    }
    Ok(JsonPrimitive::Token)
}

fn float(out: &mut impl Write, value: f64, scalar: Scalar<'_>) -> fmt::Result {
    if value.is_finite() {
        write_scalar_text(out, scalar)
    } else {
        out.write_char('"')?;
        write_scalar_text(out, scalar)?;
        out.write_char('"')
    }
}

// BigDecimal.toString keeps the scale and switches to exponent notation for
// an adjusted exponent below -6.
fn decimal(out: &mut impl Write, coefficient: i128, scale: u8) -> fmt::Result {
    if scale > 38 || coefficient.unsigned_abs() >= 10_u128.pow(38) {
        return Err(fmt::Error);
    }
    let mut text = crate::json_value::FixedText::<39>::new();
    write!(text, "{}", coefficient.unsigned_abs())?;
    let digits = text.as_str();
    let exponent = digits.len() as i32 - 1 - i32::from(scale);
    if exponent >= -6 {
        return write_scalar_text(
            out,
            Scalar::Decimal {
                precision: 38,
                coefficient,
                scale,
            },
        );
    }
    if coefficient < 0 {
        out.write_char('-')?;
    }
    out.write_str(&digits[..1])?;
    if digits.len() > 1 {
        out.write_char('.')?;
        out.write_str(&digits[1..])?;
    }
    write!(out, "E{exponent}")
}

fn write_year(out: &mut impl Write, year: i32) -> fmt::Result {
    if year < 0 {
        write!(out, "-{:04}", year.unsigned_abs())
    } else if year > 9999 {
        write!(out, "+{year}")
    } else {
        write!(out, "{year:04}")
    }
}

fn timestamp(out: &mut impl Write, raw: i64, unit: TimeUnit, utc: bool) -> fmt::Result {
    use chrono::{Datelike, Timelike};
    let value = timestamp_to_naive(&unit, raw).ok_or(fmt::Error)?;
    let (fraction, width) = if unit == TimeUnit::Microsecond {
        (value.nanosecond() / 1000, 6)
    } else {
        (value.nanosecond(), 9)
    };
    out.write_char('"')?;
    write_year(out, value.year())?;
    write!(
        out,
        "-{:02}-{:02} {:02}:{:02}:{:02}.{fraction:0width$}",
        value.month(),
        value.day(),
        value.hour(),
        value.minute(),
        value.second()
    )?;
    if utc {
        out.write_str(" UTC")?;
    }
    out.write_char('"')
}
