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

use std::io::Write;

use super::{Error, invalid};
use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{Date, RowFailure, RowFunction, RowResult, RowWork, Temporal, Text, TextWriter},
    },
    datetime_value::date32_to_gregorian,
    temporal_zone_rules::{TemporalZoneSource, offset_seconds},
};
use novarocks_scalar_types::{PICOS_PER_DAY, PICOS_PER_SECOND, TemporalPrecision, TemporalValue};

pub(super) struct DateText;

impl RowFunction for DateText {
    type Inputs = Date;
    type Output = Text;
    type State = ();

    fn prepare(
        &self,
        _: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        _: &(),
        day: Option<i32>,
        writer: &mut TextWriter<'row, 'control>,
        _: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(day) = day else {
            return Ok(RowResult::Null);
        };
        render(writer, |out| write_date(out, day, false))
    }
}

pub(super) struct TimestampText;

impl RowFunction for TimestampText {
    type Inputs = Temporal;
    type Output = Text;
    type State = TemporalPrecision;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        contract
            .value_argument_types()
            .next()
            .and_then(|arg| arg.value_type().temporal())
            .map(|ty| ty.precision())
            .ok_or_else(|| invalid("Expected ISO timestamp input"))
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        precision: &Self::State,
        stamp: Option<TemporalValue>,
        writer: &mut TextWriter<'row, 'control>,
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<()>, RowFailure> {
        let Some(stamp) = stamp else {
            return Ok(RowResult::Null);
        };
        let (local, offset) = match stamp {
            TemporalValue::Timestamp(local) => (local.as_picos(), None),
            TemporalValue::TimestampWithTimeZone { instant, zone } => {
                let seconds = work
                    .opaque(|| {
                        offset_seconds(zone, TemporalZoneSource::Jdk, instant.floor_millis())
                    })?
                    .map_err(|_| RowFailure::data(Error::OutsideCarrier))?;
                // Reject the selected row before publishing any part of it.
                if seconds % 60 != 0 {
                    return Err(RowFailure::data(Error::OffsetSeconds));
                }
                (
                    instant.as_picos() + i128::from(seconds) * i128::from(PICOS_PER_SECOND),
                    Some(seconds / 60),
                )
            }
            _ => return Err(invalid("Expected timestamp for ISO formatting").into()),
        };
        let day = i32::try_from(local.div_euclid(i128::from(PICOS_PER_DAY)))
            .map_err(|_| invalid("ISO timestamp exceeds DATE range"))?;
        let picos = local.rem_euclid(i128::from(PICOS_PER_DAY)) as i64;
        let seconds = picos / PICOS_PER_SECOND;
        render(writer, |out| {
            write_date(out, day, true)?;
            write!(
                out,
                "T{:02}:{:02}:{:02}",
                seconds / 3600,
                seconds / 60 % 60,
                seconds % 60
            )?;
            let width = usize::from(precision.digits());
            if width > 0 {
                let fraction = (picos % PICOS_PER_SECOND) / precision.picosecond_step();
                write!(out, ".{fraction:0width$}")?;
            }
            if let Some(minutes) = offset {
                if minutes == 0 {
                    out.write_all(b"Z")?;
                } else {
                    let sign = if minutes < 0 { '-' } else { '+' };
                    write!(
                        out,
                        "{sign}{:02}:{:02}",
                        minutes.abs() / 60,
                        minutes.abs() % 60
                    )?;
                }
            }
            Ok(())
        })
    }
}

fn write_date(out: &mut &mut [u8], day: i32, timestamp: bool) -> std::io::Result<()> {
    let (year, month, day) = date32_to_gregorian(day);
    // Joda's DATE printer omits the positive sign for extended years.
    let sign = if year < 0 {
        "-"
    } else if timestamp && year >= 10_000 {
        "+"
    } else {
        ""
    };
    write!(out, "{sign}{:04}-{month:02}-{day:02}", year.abs())
}

fn render(
    writer: &mut TextWriter<'_, '_>,
    format: impl FnOnce(&mut &mut [u8]) -> std::io::Result<()>,
) -> Result<RowResult<()>, RowFailure> {
    // Longest result is a signed six-digit year, 12 fractional digits and
    // a numeric offset. Keep the whole row on the stack until validated.
    let mut bytes = [0; 22 + 13 + 6];
    let mut out = &mut bytes[..];
    format(&mut out).map_err(|_| invalid("ISO text exceeds maximum result width"))?;
    let remaining = out.len();
    let text = std::str::from_utf8(&bytes[..bytes.len() - remaining])
        .map_err(|_| invalid("ISO formatter produced invalid text"))?;
    writer.append(text)?;
    Ok(RowResult::Value(()))
}
