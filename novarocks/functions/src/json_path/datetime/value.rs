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

use novarocks_type_contract::{
    PICOS_PER_MINUTE, PICOS_PER_SECOND, TemporalMicros, TemporalType, TemporalValue, TimeZoneKey,
};

use crate::KernelFailure;
use crate::json_value::{JsonWork, Scalar};
use crate::temporal_value::{date_epoch_day, gregorian_epoch_day};

use super::DateKind;
use super::template::{Field, Segment};

pub(super) fn evaluate<'a>(
    kind: DateKind,
    template: &[u8],
    segments: &[Segment],
    text: &str,
    work: &mut impl JsonWork,
) -> Result<Option<Scalar<'a>>, KernelFailure> {
    let mut cursor = Cursor {
        text: text.as_bytes(),
        at: 0,
    };
    let mut parsed = Fields::default();
    for segment in segments {
        work.step()?;
        let consumed = match *segment {
            Segment::Literal { start, end, quoted } => {
                cursor.literal(&template[start..end], quoted, work)?
            }
            Segment::Field {
                field,
                width,
                delimited,
            } => parsed.read(field, width, delimited, &mut cursor, work)?,
        };
        if !consumed {
            return Ok(None);
        }
    }
    if cursor.at < cursor.text.len() {
        return Ok(None);
    }
    Ok(parsed.value(kind))
}

struct Cursor<'a> {
    text: &'a [u8],
    at: usize,
}

impl Cursor<'_> {
    fn literal(
        &mut self,
        literal: &[u8],
        quoted: bool,
        work: &mut impl JsonWork,
    ) -> Result<bool, KernelFailure> {
        let mut template = literal.iter().copied();
        while let Some(byte) = template.next() {
            work.step()?;
            if self.text.get(self.at) != Some(&byte) {
                return Ok(false);
            }
            self.at += 1;
            if quoted && byte == b'"' {
                let escaped = template.next();
                debug_assert_eq!(escaped, Some(b'"'), "checked quoted template literal");
            }
        }
        Ok(true)
    }

    fn marker(&mut self, work: &mut impl JsonWork) -> Result<Option<bool>, KernelFailure> {
        work.step()?;
        let marker = self.text.get(self.at..self.at + 4);
        let Some(marker) = marker else {
            return Ok(None);
        };
        let pm = if marker.eq_ignore_ascii_case(b"P.M.") {
            true
        } else if marker.eq_ignore_ascii_case(b"A.M.") {
            false
        } else {
            return Ok(None);
        };
        self.at += 4;
        Ok(Some(pm))
    }

    fn offset_sign(&mut self, work: &mut impl JsonWork) -> Result<Option<bool>, KernelFailure> {
        work.step()?;
        let negative = match self.text.get(self.at) {
            Some(b'-') => true,
            Some(b'+' | b' ') => false,
            _ => return Ok(None),
        };
        self.at += 1;
        Ok(Some(negative))
    }

    fn digits(
        &mut self,
        minimum: u8,
        width: u8,
        work: &mut impl JsonWork,
    ) -> Result<Option<Number>, KernelFailure> {
        let mut digits = 0;
        let mut value = 0;
        while digits < width {
            let Some(digit) = self.text.get(self.at).filter(|byte| byte.is_ascii_digit()) else {
                break;
            };
            work.step()?;
            value = value * 10 + i64::from(digit - b'0');
            digits += 1;
            self.at += 1;
        }
        Ok((digits >= minimum).then_some(Number { value, digits }))
    }
}

#[derive(Clone, Copy)]
struct Number {
    value: i64,
    digits: u8,
}

#[derive(Default)]
struct Fields {
    parsed: [Option<Number>; Field::COUNT],
    offset_negative: bool,
    pm: bool,
}

impl Fields {
    fn read(
        &mut self,
        field: Field,
        width: u8,
        delimited: bool,
        cursor: &mut Cursor<'_>,
        work: &mut impl JsonWork,
    ) -> Result<bool, KernelFailure> {
        use Field::*;
        if field == AmPm {
            let Some(pm) = cursor.marker(work)? else {
                return Ok(false);
            };
            self.pm = pm;
            return Ok(true);
        }
        if field == ZoneHour {
            let Some(sign) = cursor.offset_sign(work)? else {
                return Ok(false);
            };
            self.offset_negative = sign;
        }
        let minimum = if delimited { 1 } else { width };
        let Some(parsed) = cursor.digits(minimum, width, work)? else {
            return Ok(false);
        };
        let valid = match field {
            Hour12 => (1..=12).contains(&parsed.value),
            Hour24 => parsed.value <= 23,
            SecondOfDay => parsed.value <= 86_399,
            Minute | Second | ZoneMinute => parsed.value <= 59,
            _ => true,
        };
        if valid {
            self.parsed[field as usize] = Some(parsed);
        }
        Ok(valid)
    }

    fn value<'a>(&self, kind: DateKind) -> Option<Scalar<'a>> {
        let ty = match kind {
            DateKind::Date => return Some(Scalar::Date(i32::try_from(self.epoch_day()?).ok()?)),
            DateKind::Temporal(ty) => ty,
        };
        let picos = self.clock_picos();
        let value = match ty {
            TemporalType::Time(_) => TemporalValue::Time(picos),
            TemporalType::TimeWithTimeZone(_) => TemporalValue::TimeWithTimeZone {
                picos,
                offset_minutes: self.offset_minutes()?,
            },
            TemporalType::Timestamp(_) => {
                TemporalValue::Timestamp(TemporalMicros::from_picos(self.day_and_time(picos)?)?)
            }
            TemporalType::TimestampWithTimeZone(_) => {
                let offset_minutes = self.offset_minutes()?;
                let offset_picos = i128::from(offset_minutes) * i128::from(PICOS_PER_MINUTE);
                TemporalValue::TimestampWithTimeZone {
                    instant: TemporalMicros::from_picos(self.day_and_time(picos)? - offset_picos)?,
                    zone: TimeZoneKey::from_offset_minutes(offset_minutes)?,
                }
            }
            TemporalType::Interval(_) => {
                unreachable!("validation produced a date, time, or timestamp")
            }
        };
        Some(Scalar::Temporal {
            ty,
            value: value.validate(ty).ok()?,
        })
    }

    fn get(&self, field: Field) -> Option<Number> {
        self.parsed[field as usize]
    }

    fn number(&self, field: Field) -> Option<i64> {
        self.get(field).map(|number| number.value)
    }

    fn year(&self) -> i64 {
        const EPOCH_YEAR: i64 = 1970;
        if let Some(year) = self.get(Field::Year) {
            let modulus = 10_i64.pow(u32::from(year.digits));
            return EPOCH_YEAR / modulus * modulus + year.value;
        }
        if let Some(year) = self.get(Field::RoundedYear) {
            return if year.digits > 2 {
                year.value
            } else if year.value < 50 {
                2000 + year.value
            } else {
                1900 + year.value
            };
        }
        EPOCH_YEAR
    }

    fn epoch_day(&self) -> Option<i64> {
        let year = self.year();
        if let Some(ordinal) = self.number(Field::DayOfYear) {
            let first = gregorian_epoch_day(year, 1, 1).ok()?;
            let next_year = gregorian_epoch_day(year + 1, 1, 1).ok()?;
            return (1..=next_year - first)
                .contains(&ordinal)
                .then_some(first + ordinal - 1);
        }
        let month = self.number(Field::Month).unwrap_or(1);
        let day = self.number(Field::Day).unwrap_or(1);
        date_epoch_day(year, month, day).ok().map(i64::from)
    }

    fn clock_picos(&self) -> i64 {
        let fraction = self.get(Field::Fraction).map_or(0, |fraction| {
            fraction.value * 10_i64.pow(u32::from(12 - fraction.digits))
        });
        let seconds = self.number(Field::SecondOfDay).unwrap_or_else(|| {
            let hour = self.number(Field::Hour24).unwrap_or_else(|| {
                self.number(Field::Hour12)
                    .map_or(0, |hour| hour % 12 + if self.pm { 12 } else { 0 })
            });
            let minute = self.number(Field::Minute).unwrap_or(0);
            let second = self.number(Field::Second).unwrap_or(0);
            hour * 3600 + minute * 60 + second
        });
        seconds * PICOS_PER_SECOND + fraction
    }

    fn offset_minutes(&self) -> Option<i16> {
        let magnitude = self.number(Field::ZoneHour).unwrap_or(0) * 60
            + self.number(Field::ZoneMinute).unwrap_or(0);
        let minutes = i16::try_from(magnitude).ok()?;
        Some(if self.offset_negative {
            -minutes
        } else {
            minutes
        })
    }

    fn day_and_time(&self, picos: i64) -> Option<i128> {
        let day = self.epoch_day()?;
        Some(i128::from(day) * i128::from(86_400 * PICOS_PER_SECOND) + i128::from(picos))
    }
}
