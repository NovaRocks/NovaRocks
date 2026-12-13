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

use std::sync::LazyLock;

use crate::temporal_zone_rules::{JdkGapPolicy, ZoneRuleError, jdk_local_to_utc};
use novarocks_scalar_types::{
    IntervalField, IntervalQualifier, PICOS_PER_DAY, PICOS_PER_SECOND, TemporalMicros,
    TemporalPrecision, TemporalType, TemporalValue, TimeZoneKey,
};
use regex::{Captures, Regex};

#[path = "temporal_text.rs"]
mod temporal_text;
pub use temporal_text::{TemporalFormatError, TemporalTextFormat, format};

const SECONDS_PER_DAY: i64 = 86_400;
const MICROS_PER_SECOND: i64 = 1_000_000;

// Trino 484 DateTimes.java DATETIME_PATTERN and TIME_PATTERN. Use ASCII digit and
// whitespace classes and Java's default dot exclusions for the region capture.
static TIMESTAMP: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"\A(?<year>[-+]?[0-9]{4,})-(?<month>[0-9]{1,2})-(?<day>[0-9]{1,2})",
        r"( (?:(?<hour>[0-9]{1,2}):(?<minute>[0-9]{1,2})(?::(?<second>[0-9]{1,2})(?:\.(?<fraction>[0-9]+))?)?)?",
        r"[ \t\n\x0B\x0C\r]*(?<zone>[^\r\n\u{0085}\u{2028}\u{2029}]+)?)?\z",
    ))
    .expect("static timestamp lexical grammar")
});

static TIME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(concat!(
        r"\A(?<hour>[0-9]{1,2}):(?<minute>[0-9]{1,2})(?::(?<second>[0-9]{1,2})(?:\.(?<fraction>[0-9]+))?)?",
        r"[ \t\n\x0B\x0C\r]*(?<offset>[+-][0-9]{2}:[0-9]{2})?\z",
    ))
    .expect("static time lexical grammar")
});

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LiteralError {
    Syntax,
    InvalidDate,
    InvalidTime,
    Precision,
    Range,
    IntervalRange,
    NonexistentLocalTime,
    InvalidZone,
    DifferentTemporalFamilies,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ParsedTemporal {
    pub ty: TemporalType,
    pub value: TemporalValue,
}

fn number(groups: &Captures<'_>, name: &str) -> Result<i64, LiteralError> {
    groups.name(name).map_or(Ok(0), |value| {
        value.as_str().parse().map_err(|_| LiteralError::Syntax)
    })
}

fn clock_seconds(groups: &Captures<'_>) -> Result<i64, LiteralError> {
    seconds_from_parts(
        number(groups, "hour")?,
        number(groups, "minute")?,
        number(groups, "second")?,
    )
}

fn seconds_from_parts(hour: i64, minute: i64, second: i64) -> Result<i64, LiteralError> {
    if hour > 23 || minute > 59 || second > 59 {
        return Err(LiteralError::InvalidTime);
    }
    Ok(hour * 3600 + minute * 60 + second)
}

fn clock_parts(groups: &Captures<'_>) -> Result<(i64, TemporalPrecision, i64), LiteralError> {
    let seconds = clock_seconds(groups)?;
    let fraction = groups.name("fraction").map_or("", |m| m.as_str());
    let (precision, fraction) = literal_fraction(fraction)?;
    Ok((seconds, precision, fraction))
}

fn literal_fraction(fraction: &str) -> Result<(TemporalPrecision, i64), LiteralError> {
    let digits = u8::try_from(fraction.len()).map_err(|_| LiteralError::Precision)?;
    let precision = TemporalPrecision::new(digits).map_err(|_| LiteralError::Precision)?;
    let units: i64 = if fraction.is_empty() {
        0
    } else {
        fraction.parse().map_err(|_| LiteralError::Syntax)?
    };
    Ok((precision, units * precision.picosecond_step()))
}

impl std::fmt::Display for LiteralError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let message = match self {
            Self::Syntax => "invalid temporal syntax",
            Self::InvalidDate => "invalid calendar date",
            Self::InvalidTime => "invalid clock time",
            Self::Precision => "invalid temporal precision",
            Self::Range => "temporal value out of range",
            Self::IntervalRange => "interval field overflow",
            Self::NonexistentLocalTime => "local time falls in a time zone gap",
            Self::InvalidZone => "invalid time zone",
            Self::DifferentTemporalFamilies => "incompatible temporal types",
        };
        out.write_str(message)
    }
}

/// Parse the exact interval grammar for the selected endpoints. The shorter
/// forms end at a field boundary and contribute zero for omitted fields.
pub fn parse_interval(
    text: &str,
    qualifier: IntervalQualifier,
    outer_negative: bool,
) -> Result<TemporalValue, LiteralError> {
    use IntervalField::*;
    let (negative, text) = text
        .strip_prefix('-')
        .map_or((false, text), |rest| (true, rest));
    let negative = negative ^ outer_negative;
    let mut rest = text.strip_prefix('+').unwrap_or(text);
    if rest.starts_with(['+', '-']) {
        return Err(LiteralError::Syntax);
    }
    let mut field = qualifier.start();
    let mut total = 0i128;
    loop {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        let (integer, tail) = rest.split_at(digits);
        let magnitude: i64 = integer.parse().map_err(|_| {
            if integer.is_empty() {
                LiteralError::Syntax
            } else {
                LiteralError::Range
            }
        })?;
        if (field != qualifier.start() || qualifier.is_year_month())
            && magnitude > i64::from(i32::MAX)
        {
            return Err(LiteralError::Range);
        }
        let factor = match field {
            Year => 12,
            Month => 1,
            Day => 86_400 * i128::from(PICOS_PER_SECOND),
            Hour => 3_600 * i128::from(PICOS_PER_SECOND),
            Minute => 60 * i128::from(PICOS_PER_SECOND),
            Second => i128::from(PICOS_PER_SECOND),
        };
        total += factor * i128::from(magnitude);
        if tail.is_empty() {
            break;
        }
        if field == Second {
            let fraction = tail.strip_prefix('.').ok_or(LiteralError::Syntax)?;
            total += rounded_fraction(fraction, qualifier.fractional_precision(), negative)?;
            break;
        }
        if field == qualifier.end() {
            return Err(LiteralError::Syntax);
        }
        let (separator, next) = match field {
            Year => ('-', Month),
            Day => (' ', Hour),
            Hour => (':', Minute),
            Minute => (':', Second),
            Month | Second => return Err(LiteralError::Syntax),
        };
        rest = tail.strip_prefix(separator).ok_or(LiteralError::Syntax)?;
        field = next;
    }
    if negative {
        total = -total;
    }
    if qualifier.is_year_month() {
        return i32::try_from(total)
            .map(TemporalValue::IntervalYearMonth)
            .map_err(|_| LiteralError::Range);
    }
    TemporalMicros::from_picos(total)
        .map(TemporalValue::IntervalDayTime)
        .ok_or(LiteralError::Range)
}

pub fn interval_leading_magnitude(value: TemporalValue, field: IntervalField) -> Option<u64> {
    use IntervalField::*;
    Some(match (value, field) {
        (TemporalValue::IntervalYearMonth(months), Year) => u64::from(months.unsigned_abs() / 12),
        (TemporalValue::IntervalYearMonth(months), Month) => u64::from(months.unsigned_abs()),
        (TemporalValue::IntervalDayTime(value), Day | Hour | Minute | Second) => {
            let unit_seconds = match field {
                Day => 86_400,
                Hour => 3_600,
                Minute => 60,
                Second => 1,
                _ => unreachable!("day-time leading field"),
            };
            let magnitude =
                value.as_picos().unsigned_abs() / (unit_seconds * PICOS_PER_SECOND as u128);
            u64::try_from(magnitude).ok()?
        }
        _ => return None,
    })
}

fn rounded_fraction(
    fraction: &str,
    precision: TemporalPrecision,
    negative: bool,
) -> Result<i128, LiteralError> {
    if !fraction.bytes().all(|digit| digit.is_ascii_digit()) {
        return Err(LiteralError::Syntax);
    }
    let digits = usize::from(precision.digits());
    let mut units = 0i128;
    let mut tail = fraction.bytes().map(|digit| digit - b'0');
    for _ in 0..digits {
        units = units * 10 + i128::from(tail.next().unwrap_or(0));
    }
    if let Some(digit) = tail.next()
        && (digit > 5 || (digit == 5 && (!negative || tail.any(|next| next != 0))))
    {
        units += 1;
    }
    Ok(units * i128::from(precision.picosecond_step()))
}

/// DATE literals use the original observed Trino Date32 author.
pub fn parse_date_literal_observed(
    text: &str,
    mut step: impl FnMut() -> Result<(), novarocks_scalar_types::CompileControlError>,
) -> Result<Option<i32>, novarocks_scalar_types::CompileControlError> {
    crate::datetime_value::parse_trino_date32_observed(text, |_| step())
}

pub fn parse_time_literal(text: &str) -> Result<ParsedTemporal, LiteralError> {
    let groups = TIME.captures(text).ok_or(LiteralError::Syntax)?;
    let (seconds, precision, fraction) = clock_parts(&groups)?;
    time_literal_from_parts(
        seconds,
        precision,
        fraction,
        groups.name("offset").map(|m| m.as_str()),
    )
}

fn time_literal_from_parts(
    seconds: i64,
    precision: TemporalPrecision,
    fraction: i64,
    offset: Option<&str>,
) -> Result<ParsedTemporal, LiteralError> {
    let picos = seconds * PICOS_PER_SECOND + fraction;
    let Some(offset) = offset else {
        return checked(TemporalType::Time(precision), TemporalValue::Time(picos));
    };
    let key = TimeZoneKey::parse(offset).ok_or(LiteralError::InvalidZone)?;
    let offset_minutes = key
        .fixed_offset_minutes()
        .ok_or(LiteralError::InvalidZone)?;
    checked(
        TemporalType::TimeWithTimeZone(precision),
        TemporalValue::TimeWithTimeZone {
            picos,
            offset_minutes,
        },
    )
}

pub(crate) fn parse_zoned_time_cast(
    text: &str,
    precision: TemporalPrecision,
) -> Result<(i64, Option<i16>), LiteralError> {
    let groups = TIME.captures(text).ok_or(LiteralError::Syntax)?;
    let seconds = clock_seconds(&groups)?;
    let fraction = groups.name("fraction").map_or("", |value| value.as_str());
    zoned_clock(
        seconds,
        fraction,
        groups.name("offset").map(|m| m.as_str()),
        precision,
    )
}

fn zoned_clock(
    seconds: i64,
    fraction: &str,
    offset: Option<&str>,
    precision: TemporalPrecision,
) -> Result<(i64, Option<i16>), LiteralError> {
    let picos = (i128::from(seconds) * i128::from(PICOS_PER_SECOND)
        + rounded_fraction(fraction, precision, false)?)
    .rem_euclid(i128::from(PICOS_PER_DAY)) as i64;
    let offset = offset
        .map(|offset| {
            TimeZoneKey::parse(offset)
                .and_then(TimeZoneKey::fixed_offset_minutes)
                .ok_or(LiteralError::InvalidZone)
        })
        .transpose()?;
    Ok((picos, offset))
}

struct CastText<'a, S> {
    rest: &'a str,
    step: S,
}

struct CastClock<'a> {
    seconds: i64,
    fraction: &'a str,
}

impl<'a, E: From<LiteralError>, S: FnMut() -> Result<(), E>> CastText<'a, S> {
    fn digits(&mut self, maximum: usize) -> Result<&'a str, E> {
        let mut length = 0;
        for byte in self.rest.bytes().take(maximum) {
            if !byte.is_ascii_digit() {
                break;
            }
            (self.step)()?;
            length += 1;
        }
        let (digits, tail) = self.rest.split_at(length);
        self.rest = tail;
        Ok(digits)
    }

    fn take(&mut self, separator: char) -> bool {
        let Some(rest) = self.rest.strip_prefix(separator) else {
            return false;
        };
        self.rest = rest;
        true
    }

    fn whitespace(&mut self) -> Result<(), E> {
        // The pinned lexical grammar uses Java's default ASCII \s class.
        while matches!(
            self.rest.as_bytes().first(),
            Some(b' ' | b'\t' | b'\n' | b'\r' | 11 | 12)
        ) {
            (self.step)()?;
            self.rest = &self.rest[1..];
        }
        Ok(())
    }

    fn clock(&mut self) -> Result<Option<CastClock<'a>>, E> {
        let original = self.rest;
        let hour = self.digits(2)?;
        if hour.is_empty() || !self.take(':') {
            self.rest = original;
            return Ok(None);
        }
        let minute = self.digits(2)?;
        if minute.is_empty() {
            self.rest = original;
            return Ok(None);
        }
        let mut second = "";
        let mut fraction = "";
        let after_minute = self.rest;
        if self.take(':') {
            second = self.digits(2)?;
            if second.is_empty() {
                self.rest = after_minute;
            } else {
                let after_second = self.rest;
                if self.take('.') {
                    fraction = self.digits(usize::MAX)?;
                    if fraction.is_empty() {
                        self.rest = after_second;
                    }
                }
            }
        }
        let to_value = |digits: &str| {
            digits
                .bytes()
                .fold(0, |value, byte| value * 10 + i64::from(byte - b'0'))
        };
        let seconds = seconds_from_parts(to_value(hour), to_value(minute), to_value(second))?;
        Ok(Some(CastClock { seconds, fraction }))
    }
}

pub(crate) fn parse_time_cast_observed<E: From<LiteralError>>(
    text: &str,
    precision: TemporalPrecision,
    with_zone: bool,
    step: impl FnMut() -> Result<(), E>,
) -> Result<(i64, Option<i16>), E> {
    let (clock, offset) = time_text(text, step)?;
    if !with_zone {
        if offset.is_some() {
            return Err(LiteralError::Syntax.into());
        }
        let (_, fraction) = literal_fraction(clock.fraction)?;
        let picos = clock.seconds * PICOS_PER_SECOND + fraction;
        return Ok((round_time(picos, precision)?, None));
    }
    Ok(zoned_clock(
        clock.seconds,
        rounding_prefix(clock.fraction, precision),
        offset,
        precision,
    )?)
}

pub(crate) fn parse_time_literal_observed<E: From<LiteralError>>(
    text: &str,
    step: impl FnMut() -> Result<(), E>,
) -> Result<ParsedTemporal, E> {
    let (clock, offset) = time_text(text, step)?;
    let (precision, fraction) = literal_fraction(clock.fraction)?;
    Ok(time_literal_from_parts(
        clock.seconds,
        precision,
        fraction,
        offset,
    )?)
}

fn time_text<E: From<LiteralError>>(
    text: &str,
    step: impl FnMut() -> Result<(), E>,
) -> Result<(CastClock<'_>, Option<&str>), E> {
    let mut input = CastText { rest: text, step };
    let clock = input.clock()?.ok_or(LiteralError::Syntax)?;
    input.whitespace()?;
    let offset = match input.rest.as_bytes() {
        [] => None,
        [b'+' | b'-', a, b, b':', c, d] if [a, b, c, d].into_iter().all(u8::is_ascii_digit) => {
            Some(input.rest)
        }
        _ => return Err(LiteralError::Syntax.into()),
    };
    Ok((clock, offset))
}

pub(crate) fn parse_timestamp_cast_observed<E: From<LiteralError>>(
    text: &str,
    target: TemporalType,
    session_zone: Option<TimeZoneKey>,
    step: impl FnMut() -> Result<(), E>,
) -> Result<ParsedTemporal, E> {
    timestamp_text(text, Some((target, session_zone)), step)
}

pub(crate) fn parse_timestamp_literal_observed<E: From<LiteralError>>(
    text: &str,
    step: impl FnMut() -> Result<(), E>,
) -> Result<ParsedTemporal, E> {
    timestamp_text(text, None, step)
}

fn timestamp_text<E: From<LiteralError>>(
    text: &str,
    cast: Option<(TemporalType, Option<TimeZoneKey>)>,
    step: impl FnMut() -> Result<(), E>,
) -> Result<ParsedTemporal, E> {
    let mut input = CastText { rest: text, step };
    let negative = input.take('-');
    if !negative {
        input.take('+');
    }
    let year = input.digits(usize::MAX)?;
    if year.len() < 4 || !input.take('-') {
        return Err(LiteralError::Syntax.into());
    }
    let month = input.digits(2)?.parse().map_err(|_| LiteralError::Syntax)?;
    if !input.take('-') {
        return Err(LiteralError::Syntax.into());
    }
    let day = input.digits(2)?.parse().map_err(|_| LiteralError::Syntax)?;
    // Retain the signed year while ignoring any number of observed leading
    // zeroes. Checked arithmetic rejects overflow on the significant prefix.
    let mut significant = year;
    while let Some(tail) = significant.strip_prefix('0') {
        (input.step)()?;
        significant = tail;
    }
    let sign = if negative { -1 } else { 1 };
    let year = significant
        .bytes()
        .try_fold(0i64, |year, byte| {
            year.checked_mul(10)?
                .checked_add(sign * i64::from(byte - b'0'))
        })
        .ok_or(LiteralError::Syntax)?;
    let day = gregorian_epoch_day(year, month, day)?;
    let mut clock = CastClock {
        seconds: 0,
        fraction: "",
    };
    if input.take(' ') {
        if let Some(parsed) = input.clock()? {
            clock = parsed;
        }
        input.whitespace()?;
    } else if !input.rest.is_empty() {
        return Err(LiteralError::Syntax.into());
    }
    let zone = (!input.rest.is_empty()).then_some(input.rest);
    if let Some(zone) = zone {
        if zone.len() > MAXIMUM_LITERAL_ZONE_BYTES {
            return Err(LiteralError::InvalidZone.into());
        }
        if zone.contains(['\r', '\n', '\u{0085}', '\u{2028}', '\u{2029}']) {
            return Err(LiteralError::Syntax.into());
        }
    }
    let (precision, fraction) = if let Some((target, _)) = cast {
        let precision = target.precision();
        let fraction =
            rounded_fraction(rounding_prefix(clock.fraction, precision), precision, false)?;
        (precision, fraction as i64)
    } else {
        literal_fraction(clock.fraction)?
    };
    Ok(resolve_timestamp(
        day,
        clock.seconds,
        precision,
        fraction,
        zone,
        cast,
    )?)
}

fn rounding_prefix(fraction: &str, precision: TemporalPrecision) -> &str {
    // The lexer already observed all digits. Both casts round nonnegative
    // fractions, so only precision plus the first discarded digit matters.
    &fraction[..fraction.len().min(usize::from(precision.digits()) + 1)]
}

const MAXIMUM_LITERAL_ZONE_BYTES: usize = {
    // Non-indexed literal zones must be a listed alias or a Java offset
    // (possibly prefixed with UTC, GMT or UT). Indexed regions use the frozen
    // name table. This bounds the lookup, without bounding the input string.
    let mut maximum = "Etc/Universal".len();
    let names = TimeZoneKey::index_material();
    let mut i = 0;
    while i < names.len() {
        if names[i].len() > maximum {
            maximum = names[i].len();
        }
        i += 1;
    }
    maximum
};

pub fn parse_timestamp_literal(text: &str) -> Result<ParsedTemporal, LiteralError> {
    parse_timestamp(text, None)
}

/// String conversions resolve gaps with java.time's forward shift and can
/// supply a session zone when no zone is present in a zoned target.
#[cfg(test)]
fn parse_timestamp_cast(
    text: &str,
    target: TemporalType,
    session_zone: Option<TimeZoneKey>,
) -> Result<ParsedTemporal, LiteralError> {
    parse_timestamp(text, Some((target, session_zone)))
}

fn parse_timestamp(
    text: &str,
    cast: Option<(TemporalType, Option<TimeZoneKey>)>,
) -> Result<ParsedTemporal, LiteralError> {
    let groups = TIMESTAMP.captures(text).ok_or(LiteralError::Syntax)?;
    let day = gregorian_epoch_day(
        number(&groups, "year")?,
        number(&groups, "month")?,
        number(&groups, "day")?,
    )?;
    let (seconds, precision, fraction) = if let Some((target, _)) = cast {
        let seconds = clock_seconds(&groups)?;
        let precision = target.precision();
        let fraction = groups.name("fraction").map_or("", |m| m.as_str());
        let fraction = rounded_fraction(fraction, precision, false)? as i64;
        (seconds, precision, fraction)
    } else {
        clock_parts(&groups)?
    };
    let raw_zone = groups.name("zone").map(|m| m.as_str());
    resolve_timestamp(day, seconds, precision, fraction, raw_zone, cast)
}

fn resolve_timestamp(
    day: i64,
    seconds: i64,
    precision: TemporalPrecision,
    fraction: i64,
    raw_zone: Option<&str>,
    cast: Option<(TemporalType, Option<TimeZoneKey>)>,
) -> Result<ParsedTemporal, LiteralError> {
    let epoch_seconds = day * SECONDS_PER_DAY + seconds;
    let wall_picos = i128::from(epoch_seconds) * i128::from(PICOS_PER_SECOND);
    let session_zone = cast.and_then(|(target, zone)| {
        matches!(target, TemporalType::TimestampWithTimeZone(_))
            .then_some(zone)
            .flatten()
    });
    let Some(raw_zone) = raw_zone.or_else(|| session_zone.map(TimeZoneKey::name)) else {
        // The pinned literal parser checks the seconds-to-micros product before
        // applying the fraction. From normalized carriers, all i64 micros are
        // representable. Here preserve that separate lexical conversion check.
        epoch_seconds
            .checked_mul(MICROS_PER_SECOND)
            .ok_or(LiteralError::Range)?;
        let wall = TemporalMicros::from_picos(wall_picos + i128::from(fraction))
            .ok_or(LiteralError::Range)?;
        return checked(
            TemporalType::Timestamp(precision),
            TemporalValue::Timestamp(wall),
        );
    };

    // The raw input determines Java's lookup rules; the Trino key determines
    // the stored/rendered value identity. Their normalization is independent.
    let unzoned = cast.is_some_and(|(target, _)| matches!(target, TemporalType::Timestamp(_)));
    let lookup = TimeZoneKey::parse(raw_zone);
    let zone = if unzoned {
        java_offset_seconds(raw_zone)
            .or_else(|| {
                ["UTC", "GMT", "UT"]
                    .into_iter()
                    .find_map(|prefix| raw_zone.strip_prefix(prefix).and_then(java_offset_seconds))
            })
            .map(LiteralZone::FixedOffset)
            .map_or_else(
                || literal_zone(raw_zone, lookup.ok_or(LiteralError::InvalidZone)?),
                Ok,
            )?
    } else {
        literal_zone(raw_zone, lookup.ok_or(LiteralError::InvalidZone)?)?
    };
    let key = lookup.unwrap_or(TimeZoneKey::UTC);
    let gap = if cast.is_some() {
        JdkGapPolicy::Advance
    } else {
        JdkGapPolicy::Reject
    };
    let instant = match zone {
        LiteralZone::FixedOffset(seconds) => {
            let shift = if unzoned { 0 } else { seconds };
            TemporalMicros::from_picos(
                wall_picos - i128::from(shift) * i128::from(PICOS_PER_SECOND),
            )
            .ok_or(LiteralError::Range)?
        }
        LiteralZone::IndexedRegion => {
            use crate::temporal_zone_rules::{TemporalZoneSource, utc_to_local};
            let wall = TemporalMicros::from_picos(wall_picos).ok_or(LiteralError::Range)?;
            let instant = jdk_local_to_utc(key, wall, gap).map_err(|cause| match cause {
                ZoneRuleError::NonexistentLocalTime => LiteralError::NonexistentLocalTime,
                ZoneRuleError::OutOfRange => LiteralError::Range,
            })?;
            if unzoned {
                // Trino projects the normalized local clock after the JDK
                // transition. Only the gap can shift this wall-clock value.
                utc_to_local(key, TemporalZoneSource::Jdk, instant)
                    .map_err(|_| LiteralError::Range)?
            } else {
                instant
            }
        }
    };
    let instant = TemporalMicros::from_picos(instant.as_picos() + i128::from(fraction))
        .ok_or(LiteralError::Range)?;
    if unzoned {
        checked(
            TemporalType::Timestamp(precision),
            TemporalValue::Timestamp(instant),
        )
    } else {
        checked(
            TemporalType::TimestampWithTimeZone(precision),
            TemporalValue::TimestampWithTimeZone { instant, zone: key },
        )
    }
}

pub(crate) fn checked(
    ty: TemporalType,
    value: TemporalValue,
) -> Result<ParsedTemporal, LiteralError> {
    let value = value.validate(ty).map_err(|_| LiteralError::Range)?;
    Ok(ParsedTemporal { ty, value })
}

enum LiteralZone {
    FixedOffset(i32),
    IndexedRegion,
}

fn literal_zone(raw: &str, key: TimeZoneKey) -> Result<LiteralZone, LiteralError> {
    if raw == key.name() {
        return Ok(match key.fixed_offset_minutes() {
            Some(minutes) => LiteralZone::FixedOffset(i32::from(minutes) * 60),
            None => LiteralZone::IndexedRegion,
        });
    }

    if let Some(seconds) = java_offset_seconds(raw) {
        return Ok(LiteralZone::FixedOffset(seconds));
    }

    for prefix in ["UTC", "GMT", "UT"] {
        if let Some(suffix) = raw.strip_prefix(prefix) {
            if suffix.is_empty() {
                return Ok(LiteralZone::FixedOffset(0));
            }
            if let Some(seconds) = java_offset_seconds(suffix) {
                return Ok(LiteralZone::FixedOffset(seconds));
            }
        }
    }

    // These region spellings are common IANA JDK zero-offset aliases. The
    // Trino index needs no separate rule object because the keys are zero.
    if matches!(
        raw,
        "Z" | "Zulu"
            | "UCT"
            | "Greenwich"
            | "Universal"
            | "GMT0"
            | "Etc/GMT"
            | "Etc/GMT0"
            | "Etc/GMT+0"
            | "Etc/GMT-0"
            | "Etc/UTC"
            | "Etc/Universal"
            | "Etc/UCT"
    ) {
        return Ok(LiteralZone::FixedOffset(0));
    }

    if let Some(suffix) = raw.strip_prefix("Etc/GMT")
        && let Some((sign, magnitude)) = suffix.as_bytes().split_first()
    {
        let fixed_hours = match (sign, magnitude) {
            (b'+', [b'1', b'0'..=b'2'] | [b'1'..=b'9'])
            | (b'-', [b'1', b'0'..=b'4'] | [b'1'..=b'9']) => suffix.parse::<i32>().ok(),
            _ => None,
        };
        if let Some(hour) = fixed_hours {
            return Ok(LiteralZone::FixedOffset(-hour * 3600));
        }
    }
    Err(LiteralError::InvalidZone)
}

fn java_offset_seconds(raw: &str) -> Option<i32> {
    fn digit(value: u8) -> Option<i32> {
        value.is_ascii_digit().then(|| i32::from(value - b'0'))
    }
    fn pair(a: u8, b: u8) -> Option<i32> {
        Some(digit(a)? * 10 + digit(b)?)
    }

    let (&sign, offset) = raw.as_bytes().split_first()?;
    let sign = match sign {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let (hour, minute, second) = match offset {
        &[a] => (digit(a)?, 0, 0),
        &[a, b] => (pair(a, b)?, 0, 0),
        &[a, b, c, d] | &[a, b, b':', c, d] => (pair(a, b)?, pair(c, d)?, 0),
        &[a, b, c, d, e, f] | &[a, b, b':', c, d, b':', e, f] => {
            (pair(a, b)?, pair(c, d)?, pair(e, f)?)
        }
        _ => return None,
    };
    let seconds = hour * 3600 + minute * 60 + second;
    (minute < 60 && second < 60 && seconds <= 18 * 3600).then_some(sign * seconds)
}

/// Signed Gregorian date in JDK LocalDate's full range. No Chrono boundary.
pub fn gregorian_epoch_day(year: i64, month: i64, day: i64) -> Result<i64, LiteralError> {
    if !(-999_999_999..=999_999_999).contains(&year) {
        return Err(LiteralError::InvalidDate);
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let month_days = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return Err(LiteralError::InvalidDate),
    };
    if !(1..=month_days).contains(&day) {
        return Err(LiteralError::InvalidDate);
    }
    Ok(crate::datetime_value::gregorian_epoch_day_from_valid_parts(
        year, month, day,
    ))
}

const MILLIS_PER_DAY: i64 = 86_400_000;

/// Shift civil milliseconds by whole months, clipping the day when necessary.
pub fn shift_gregorian_month_millis(millis: i64, months: i64) -> Option<i64> {
    let day = i32::try_from(millis.div_euclid(MILLIS_PER_DAY)).ok()?;
    let (year, month, day_of_month) = crate::datetime_value::date32_to_gregorian(day);
    let month = (i64::from(year) * 12 + i64::from(month) - 1).checked_add(months)?;
    let first = gregorian_month_start(month)?;
    let next = gregorian_month_start(month.checked_add(1)?)?;
    let clipped_day = i64::from(day_of_month).min(next - first);
    let shifted_day = first.checked_add(clipped_day - 1)?;
    shifted_day
        .checked_mul(MILLIS_PER_DAY)?
        .checked_add(millis.rem_euclid(MILLIS_PER_DAY))
}

/// The first epoch day of a zero-based proleptic Gregorian month ordinal.
pub fn gregorian_month_start(month: i64) -> Option<i64> {
    gregorian_epoch_day(month.div_euclid(12), month.rem_euclid(12) + 1, 1).ok()
}

/// Start of the local Gregorian month containing civil milliseconds.
pub fn start_of_gregorian_month_millis(millis: i64) -> Option<i64> {
    let day = i32::try_from(millis.div_euclid(MILLIS_PER_DAY)).ok()?;
    let (year, month, _) = crate::datetime_value::date32_to_gregorian(day);
    gregorian_epoch_day(i64::from(year), i64::from(month), 1)
        .ok()?
        .checked_mul(MILLIS_PER_DAY)
}

pub fn date_epoch_day(year: i64, month: i64, day: i64) -> Result<i32, LiteralError> {
    gregorian_epoch_day(year, month, day)
        .and_then(|days| i32::try_from(days).map_err(|_| LiteralError::Range))
}

pub fn date_to_timestamp(
    days: i32,
    precision: TemporalPrecision,
) -> Result<ParsedTemporal, LiteralError> {
    let micros = i64::from(days)
        .checked_mul(SECONDS_PER_DAY * MICROS_PER_SECOND)
        .ok_or(LiteralError::Range)?;
    checked(
        TemporalType::Timestamp(precision),
        TemporalValue::Timestamp(TemporalMicros::whole_micros(micros)),
    )
}

/// Coordinate a single precision round with a caller choosing the original
/// overload stage. This does not decide where a cross-zone cast must round.
fn round_half_up(picos: i128, target: TemporalPrecision) -> Option<i128> {
    let step = i128::from(target.picosecond_step());
    let (mut whole, fraction) = (picos.div_euclid(step), picos.rem_euclid(step));
    if fraction >= step - step / 2 {
        whole += 1;
    }
    whole.checked_mul(step)
}

pub fn round_timestamp(
    value: TemporalMicros,
    precision: TemporalPrecision,
) -> Result<TemporalMicros, LiteralError> {
    round_half_up(value.as_picos(), precision)
        .and_then(TemporalMicros::from_picos)
        .ok_or(LiteralError::Range)
}

pub(crate) fn round_time(picos: i64, precision: TemporalPrecision) -> Result<i64, LiteralError> {
    let rounded = round_half_up(i128::from(picos), precision).ok_or(LiteralError::Range)?;
    // Rounded time-of-day may be exactly a day. Reduce it before validation.
    i64::try_from(rounded.rem_euclid(i128::from(PICOS_PER_DAY))).map_err(|_| LiteralError::Range)
}

/// One same-family time/timestamp precision cast (no cross-family rules).
pub fn cast_precision(
    source: ParsedTemporal,
    target: TemporalType,
) -> Result<ParsedTemporal, LiteralError> {
    source
        .value
        .validate(source.ty)
        .map_err(|_| LiteralError::Range)?;
    let value = match (source.value, target) {
        (TemporalValue::Time(picos), TemporalType::Time(p)) => {
            TemporalValue::Time(round_time(picos, p)?)
        }
        (
            TemporalValue::TimeWithTimeZone {
                picos,
                offset_minutes,
            },
            TemporalType::TimeWithTimeZone(p),
        ) => TemporalValue::TimeWithTimeZone {
            picos: round_time(picos, p)?,
            offset_minutes,
        },
        (TemporalValue::Timestamp(value), TemporalType::Timestamp(p)) => {
            TemporalValue::Timestamp(round_timestamp(value, p)?)
        }
        (
            TemporalValue::TimestampWithTimeZone { instant, zone },
            TemporalType::TimestampWithTimeZone(p),
        ) => TemporalValue::TimestampWithTimeZone {
            instant: round_timestamp(instant, p)?,
            zone,
        },
        _ => return Err(LiteralError::DifferentTemporalFamilies),
    };
    checked(target, value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn observed_literals_keep_source_precision_zones_and_no_trim() {
        for text in [
            "2024-01-02 01:02:03.1200",
            "2024-03-10 02:30:00 America/New_York",
            "2024-11-03 01:30:00 America/New_York",
            "2024-01-02 01:02:03.0000000000000",
            " 2024-01-02 01:02:03",
            "2024-01-02 01:02:03 \n\tGMT",
        ] {
            assert_eq!(
                parse_timestamp_literal_observed(text, || Ok::<_, LiteralError>(())).ok(),
                parse_timestamp_literal(text).ok(),
                "{text:?}"
            );
        }
        for text in [
            "01:02:03.1200\t",
            "01:02:03.1200+05:30",
            "01:02:03.0000000000000",
            " 01:02:03",
            "01:02:03\t-14:01",
        ] {
            assert_eq!(
                parse_time_literal_observed(text, || Ok::<_, LiteralError>(())).ok(),
                parse_time_literal(text).ok(),
                "{text:?}"
            );
        }
        let gap = "2024-03-10 02:30:00 America/New_York";
        assert_eq!(
            parse_timestamp_literal_observed(gap, || Ok::<_, LiteralError>(())),
            Err(LiteralError::NonexistentLocalTime)
        );
    }

    #[test]
    fn observed_text_cast_preserves_capture_semantics() {
        let precision = TemporalPrecision::MICROSECONDS;
        let session = TimeZoneKey::parse("America/New_York");
        let long_year = format!("+{}2024-1-2", "0".repeat(4096));
        let long_timestamp = format!("1969-12-31 23:59:59.9999995{} UTC", "0".repeat(4096));
        let long_time = format!("23:59:59.9999995{} +05:30", "0".repeat(4096));
        for ty in [
            TemporalType::Timestamp(precision),
            TemporalType::TimestampWithTimeZone(precision),
        ] {
            for text in [
                long_year.as_str(),
                &long_timestamp,
                "2024-02-29  \n+05:30",
                "2024-1-2 1:2:3.1234565-04:30",
                "2024-01-01 00:00:00 +18:00",
                "2024-03-10 02:30:00 America/New_York",
                "2024-11-03 01:30:00 America/New_York",
                "2024-01-01 24:00",
                "2024-01-01  12:00",
                "2024-01-01 12:00:00. GMT",
                "2024-01-01 12:00:00 America/New_York\nUTC",
                "2024-01-01 12:00:00 UTC+0000000000000000000000:00",
                "1900-02-29",
            ] {
                let reference = parse_timestamp_cast(text, ty, session);
                let actual =
                    parse_timestamp_cast_observed(text, ty, session, || Ok::<_, LiteralError>(()));
                assert_eq!(actual.ok(), reference.ok(), "{ty:?} {text:?}");
            }
        }
        for text in [
            long_time.as_str(),
            "12:30:59.9999995",
            "23:59:59.9999995 +05:30",
            "8:9\x0b-14:00",
            "12:34:56.001+01:00",
            "12:34:+01:00",
            "12:34 +14:01",
        ] {
            assert_eq!(
                parse_time_cast_observed(text, precision, true, || Ok::<_, LiteralError>(())).ok(),
                parse_zoned_time_cast(text, precision).ok(),
                "{text:?}",
            );
        }
    }

    #[test]
    fn unzoned_text_cast_preserves_clock_and_projects_dst_gaps() {
        let ty = TemporalType::Timestamp(TemporalPrecision::PICOSECONDS);
        let extended = "-270000-01-01 12:34:56.123456789012";
        let local = parse_timestamp_literal(extended).unwrap().value;
        let named = format!("{extended} America/New_York");
        assert_eq!(parse_timestamp_cast(&named, ty, None).unwrap().value, local);
        let fixed = parse_timestamp_cast("2024-01-01 00:00:00 +18:00", ty, None)
            .unwrap()
            .value;
        assert_eq!(
            fixed,
            parse_timestamp_cast("2024-01-01 00:00:00", ty, None)
                .unwrap()
                .value,
        );
        let gap = parse_timestamp_cast("2024-03-10 02:30:00 America/New_York", ty, None)
            .unwrap()
            .value;
        assert_eq!(
            gap,
            parse_timestamp_cast("2024-03-10 03:30:00", ty, None)
                .unwrap()
                .value,
        );
    }

    fn zoned_utc(text: &str) -> TemporalMicros {
        match parse_timestamp_literal(text)
            .expect("valid zoned Trino reference literal")
            .value
        {
            TemporalValue::TimestampWithTimeZone { instant, .. } => instant,
            value => panic!("expected a zoned timestamp, got {value:?}"),
        }
    }

    #[test]
    fn precision_includes_written_trailing_zeros() {
        let parsed = parse_timestamp_literal("2024-01-01 00:00:00.1200").unwrap();
        assert_eq!(
            parsed.ty,
            TemporalType::Timestamp(TemporalPrecision::new(4).unwrap())
        );
        assert_eq!(
            parse_time_literal("12:00:00.123456789012 +05:30").unwrap(),
            ParsedTemporal {
                ty: TemporalType::TimeWithTimeZone(TemporalPrecision::PICOSECONDS),
                value: TemporalValue::TimeWithTimeZone {
                    picos: 43_200_123_456_789_012,
                    offset_minutes: 330,
                },
            }
        );
        assert_eq!(
            parse_timestamp_literal("1970-01-01 00:00:00.1234567890123"),
            Err(LiteralError::Precision)
        );
    }

    #[test]
    fn time_literal_rejects_named_or_out_of_range_offsets() {
        assert_eq!(
            parse_time_literal("12:00:00 UTC"),
            Err(LiteralError::Syntax)
        );
        assert_eq!(
            parse_time_literal("12:00:00 +14:01"),
            Err(LiteralError::InvalidZone)
        );
        assert!(parse_time_literal("12:00:00 -14:00").is_ok());
        assert_eq!(
            parse_time_literal("24:00:00"),
            Err(LiteralError::InvalidTime)
        );
    }

    #[test]
    fn jdk_gap_rejects_and_overlap_uses_first_offset() {
        assert_eq!(
            parse_timestamp_literal("2024-03-10 02:30:00 America/New_York"),
            Err(LiteralError::NonexistentLocalTime)
        );
        assert_eq!(
            zoned_utc("2024-11-03 01:30:00 America/New_York"),
            zoned_utc("2024-11-03 05:30:00 UTC")
        );
        assert_eq!(
            zoned_utc("2100-07-01 12:00:00 America/New_York"),
            zoned_utc("2100-07-01 16:00:00 UTC")
        );
        assert_eq!(
            zoned_utc("1900-01-01 00:00:00 Africa/Accra"),
            zoned_utc("1900-01-01 00:16:08 UTC")
        );
    }

    #[test]
    fn region_identity_survives_equal_utc_instant() {
        let a = parse_timestamp_literal("2024-01-01 00:00:00 America/New_York").unwrap();
        let b = parse_timestamp_literal("2024-01-01 00:00:00 US/Eastern").unwrap();
        assert_eq!(a.value.relation_key(a.ty), b.value.relation_key(b.ty));
        assert_ne!(a.value, b.value);
    }

    #[test]
    fn gregorian_math_covers_beyond_chrono_years() {
        assert_eq!(date_epoch_day(1970, 1, 1), Ok(0));
        assert_eq!(date_epoch_day(1969, 12, 31), Ok(-1));
        assert_eq!(date_epoch_day(2000, 2, 29), Ok(11_016));
        assert_eq!(date_epoch_day(1900, 2, 29), Err(LiteralError::InvalidDate));
        for year in [-280_000, 280_000] {
            let days = date_epoch_day(year, 1, 1).unwrap();
            let literal = parse_timestamp_literal(&format!("{year}-01-01")).unwrap();
            assert_eq!(
                literal,
                date_to_timestamp(days, TemporalPrecision::WHOLE_SECONDS).unwrap()
            );
        }
    }

    #[test]
    fn negative_ties_are_rounded_toward_positive_infinity() {
        let before = parse_timestamp_literal("1969-12-31 23:59:59.9999995").unwrap();
        let result = cast_precision(
            before,
            TemporalType::Timestamp(TemporalPrecision::MICROSECONDS),
        )
        .unwrap();
        assert_eq!(
            result.value,
            TemporalValue::Timestamp(TemporalMicros::whole_micros(0))
        );
        assert_eq!(
            round_timestamp(
                TemporalMicros::new(-2, 499_999).unwrap(),
                TemporalPrecision::MICROSECONDS
            )
            .unwrap()
            .micros(),
            -2
        );
        assert_eq!(
            round_timestamp(
                TemporalMicros::new(-2, 500_000).unwrap(),
                TemporalPrecision::MICROSECONDS
            )
            .unwrap()
            .micros(),
            -1
        );
    }

    #[test]
    fn time_precision_carry_wraps_and_retains_offset() {
        let source = parse_time_literal("23:59:59.9999 +05:30").unwrap();
        assert_eq!(
            cast_precision(
                source,
                TemporalType::TimeWithTimeZone(TemporalPrecision::DEFAULT)
            )
            .unwrap()
            .value,
            TemporalValue::TimeWithTimeZone {
                picos: 0,
                offset_minutes: 330
            }
        );
    }

    #[test]
    fn precision_cast_checks_both_signed_micros_extremes() {
        let min = TemporalMicros::whole_micros(i64::MIN);
        assert_eq!(
            round_timestamp(min, TemporalPrecision::PICOSECONDS),
            Ok(min)
        );
        let max = TemporalMicros::whole_micros(i64::MAX);
        assert_eq!(
            round_timestamp(max, TemporalPrecision::PICOSECONDS),
            Ok(max)
        );
        let next = TemporalMicros::new(i64::MAX, 500_000).unwrap();
        assert_eq!(
            round_timestamp(next, TemporalPrecision::MICROSECONDS),
            Err(LiteralError::Range)
        );
    }
}
