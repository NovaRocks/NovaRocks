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

use std::sync::Arc;

use allocator_api2::vec::Vec as HostVec;
#[cfg(test)]
use novarocks_type_contract::FunctionValueType;
use novarocks_type_contract::{CompileCheckpoints, TemporalPrecision, TemporalType};

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::ScalarStateAllocator;
use crate::json_value::{JsonWork, Scalar};
use crate::{AggregateStateAllocator, KernelFailure};

use super::super::PathAuthorError;
use super::{DateKind, value};

type Stored<T> = HostVec<T, HostAggregateAllocator>;

pub(in super::super) struct PreparedDatetimeTemplate {
    kind: DateKind,
    source: Stored<u8>,
    segments: Stored<Segment>,
}

impl PreparedDatetimeTemplate {
    pub(in super::super) fn compile(
        source: &str,
        work: &mut CompileCheckpoints<'_>,
        host: Arc<dyn AggregateStateAllocator>,
    ) -> Result<Self, PathAuthorError> {
        let allocator = HostAggregateAllocator::try_new(host).map_err(PathAuthorError::Host)?;
        let mut segments = Stored::new_in(allocator.clone());
        let kind = scan(
            source,
            |segment, work| append(&mut segments, segment, work),
            work,
        )?;
        let mut stored = Stored::new_in(allocator.clone());
        work.flush().map_err(PathAuthorError::Control)?;
        allocator
            .try_reserve_operation("SQL/JSON datetime template text", || {
                stored.try_reserve_exact(source.len())
            })
            .map_err(PathAuthorError::Host)?;
        for byte in source.bytes() {
            step(work)?;
            stored.push(byte);
        }
        work.flush().map_err(PathAuthorError::Control)?;
        Ok(Self {
            kind,
            source: stored,
            segments,
        })
    }

    #[cfg(test)]
    pub(in super::super) fn value_type(&self) -> FunctionValueType {
        self.kind.value_type()
    }

    pub(in super::super) fn evaluate<'a>(
        &self,
        text: &str,
        work: &mut impl JsonWork,
    ) -> Result<Option<Scalar<'a>>, KernelFailure> {
        value::evaluate(self.kind, &self.source, &self.segments, text, work)
    }
}

fn append<T: Copy>(
    values: &mut Stored<T>,
    value: T,
    work: &mut CompileCheckpoints<'_>,
) -> Result<(), PathAuthorError> {
    step(work)?;
    if values.len() == values.capacity() {
        let capacity = values
            .capacity()
            .checked_mul(2)
            .map(|size| size.max(4))
            .ok_or(PathAuthorError::Host(KernelFailure::ResourceExhausted))?;
        let allocator = values.allocator();
        let mut replacement = Stored::new_in(allocator.clone());
        allocator
            .try_reserve_operation("SQL/JSON datetime template segments", || {
                replacement.try_reserve_exact(capacity)
            })
            .map_err(PathAuthorError::Host)?;
        for &prior in values.iter() {
            step(work)?;
            replacement.push(prior);
        }
        *values = replacement;
    }
    values.push(value);
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Field {
    Year,
    RoundedYear,
    Month,
    Day,
    DayOfYear,
    Hour12,
    Hour24,
    Minute,
    Second,
    SecondOfDay,
    Fraction,
    AmPm,
    ZoneHour,
    ZoneMinute,
}

impl Field {
    pub(super) const COUNT: usize = Self::ZoneMinute as usize + 1;

    const fn name(self) -> &'static str {
        match self {
            Self::Year => "year",
            Self::RoundedYear => "rounded year",
            Self::Month => "month",
            Self::Day => "day",
            Self::DayOfYear => "day of year",
            Self::Hour12 => "12-hour field",
            Self::Hour24 => "24-hour field",
            Self::Minute => "minute",
            Self::Second => "second",
            Self::SecondOfDay => "second-of-day",
            Self::Fraction => "fraction",
            Self::AmPm => "AM/PM",
            Self::ZoneHour => "time zone hour",
            Self::ZoneMinute => "time zone minute",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Segment {
    Literal {
        start: usize,
        end: usize,
        quoted: bool,
    },
    Field {
        field: Field,
        width: u8,
        // True only if both neighboring tokens are boundaries.
        delimited: bool,
    },
}

impl Segment {
    fn boundary(self) -> bool {
        matches!(self, Self::Literal { .. })
    }

    fn right_boundary(&mut self, boundary: bool) {
        if let Self::Field { delimited, .. } = self {
            *delimited &= boundary;
        }
    }

    fn delimiter(self) -> bool {
        matches!(self, Self::Literal { quoted: false, .. })
    }
}

pub(super) fn scan(
    source: &str,
    mut emit: impl FnMut(Segment, &mut CompileCheckpoints<'_>) -> Result<(), PathAuthorError>,
    work: &mut CompileCheckpoints<'_>,
) -> Result<DateKind, PathAuthorError> {
    if source.is_empty() {
        return Err(invalid("datetime() format template is empty"));
    }
    let mut state = Fields::default();
    let mut pending: Option<Segment> = None;
    let mut at = 0;
    while at < source.len() {
        let left_boundary = pending.is_none_or(Segment::boundary);
        let current = token(source.as_bytes(), &mut at, left_boundary, work)?;
        if let Some(mut previous) = pending {
            if current.delimiter() && previous.delimiter() {
                return Err(invalid(
                    "datetime() format template cannot contain consecutive delimiters",
                ));
            }
            previous.right_boundary(current.boundary());
            emit(previous, work)?;
        }
        if let Segment::Field { field, width, .. } = current {
            state.add(field, width)?;
        }
        pending = Some(current);
    }
    if let Some(last) = pending {
        emit(last, work)?;
    }
    work.flush().map_err(PathAuthorError::Control)?;
    state.kind()
}

fn token(
    source: &[u8],
    at: &mut usize,
    left_boundary: bool,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Segment, PathAuthorError> {
    let start = *at;
    let tail = &source[start..];
    step(work)?;
    if tail[0] == b'"' {
        return quoted_literal(source, at, work);
    }
    if matches!(
        tail[0],
        b'-' | b'.' | b'/' | b',' | b'\'' | b';' | b':' | b' '
    ) {
        *at += 1;
        return Ok(Segment::Literal {
            start,
            end: *at,
            quoted: false,
        });
    }

    let (field, width, length) = if let Some((field, width, length)) = field_token(tail) {
        (field, width, length)
    } else if let Some(field) = fraction_token(tail) {
        field?
    } else {
        return Err(invalid(format!(
            "invalid datetime() format template at position {start}"
        )));
    };
    for _ in 1..length {
        step(work)?;
    }
    *at += length;
    Ok(Segment::Field {
        field,
        width,
        delimited: left_boundary,
    })
}

fn quoted_literal(
    source: &[u8],
    at: &mut usize,
    work: &mut CompileCheckpoints<'_>,
) -> Result<Segment, PathAuthorError> {
    *at += 1;
    let start = *at;
    let mut closing = None;
    while let Some(&byte) = source.get(*at) {
        step(work)?;
        *at += 1;
        if byte != b'"' {
            continue;
        }
        closing = Some(*at);
        if source.get(*at) != Some(&b'"') {
            break;
        }
        step(work)?;
        *at += 1;
    }
    let end = closing.ok_or_else(|| invalid("unterminated datetime() format template literal"))?;
    *at = end;
    if end == start + 1 {
        return Err(invalid(
            "datetime() format template cannot contain empty quoted literal",
        ));
    }
    Ok(Segment::Literal {
        start,
        end: end - 1,
        quoted: true,
    })
}

fn starts_case_insensitive(text: &[u8], token: &[u8]) -> bool {
    text.get(..token.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(token))
}

fn field_token(tail: &[u8]) -> Option<(Field, u8, usize)> {
    use Field::*;
    // The leading variants are the longest token for each common prefix.
    const FIELDS: &[(&[u8], Field, u8)] = &[
        (b"YYYY", Year, 4),
        (b"YYY", Year, 3),
        (b"YY", Year, 2),
        (b"Y", Year, 1),
        (b"RRRR", RoundedYear, 4),
        (b"RR", RoundedYear, 2),
        (b"MM", Month, 2),
        (b"DDD", DayOfYear, 3),
        (b"DD", Day, 2),
        (b"HH24", Hour24, 2),
        (b"HH12", Hour12, 2),
        (b"HH", Hour12, 2),
        (b"MI", Minute, 2),
        (b"SSSSS", SecondOfDay, 5),
        (b"SS", Second, 2),
        (b"A.M.", AmPm, 0),
        (b"P.M.", AmPm, 0),
        (b"TZH", ZoneHour, 2),
        (b"TZM", ZoneMinute, 2),
    ];
    FIELDS.iter().find_map(|&(token, field, width)| {
        starts_case_insensitive(tail, token).then_some((field, width, token.len()))
    })
}

fn fraction_token(tail: &[u8]) -> Option<Result<(Field, u8, usize), PathAuthorError>> {
    if !starts_case_insensitive(tail, b"FF") {
        return None;
    }
    let mut digits = tail[2..]
        .iter()
        .take(2)
        .take_while(|byte| byte.is_ascii_digit());
    let mut width = *digits.next()? - b'0';
    let length = if let Some(&units) = digits.next() {
        width = width * 10 + units - b'0';
        4
    } else {
        3
    };
    if (1..=TemporalPrecision::PICOSECONDS.digits()).contains(&width) {
        Some(Ok((Field::Fraction, width, length)))
    } else {
        Some(Err(invalid(
            "invalid datetime() format template fraction width",
        )))
    }
}

#[derive(Default)]
struct Fields {
    seen: [bool; Field::COUNT],
    precision: u8,
}

impl Fields {
    fn add(&mut self, field: Field, width: u8) -> Result<(), PathAuthorError> {
        let old = std::mem::replace(&mut self.seen[field as usize], true);
        if old {
            return Err(invalid(format!(
                "datetime() format template contains duplicate {} field",
                field.name()
            )));
        }
        if field == Field::Fraction {
            self.precision = width;
        }
        Ok(())
    }

    fn kind(self) -> Result<DateKind, PathAuthorError> {
        use Field::*;
        let has = |field: Field| self.seen[field as usize];
        if !self.seen.into_iter().any(|seen| seen) {
            return Err(invalid(
                "datetime() format template must contain a datetime field",
            ));
        }
        let error = if has(Year) && has(RoundedYear) {
            Some("datetime() format template cannot contain both year and rounded year fields")
        } else if has(DayOfYear) && (has(Month) || has(Day)) {
            Some("datetime() format template with DDD cannot contain MM or DD")
        } else if has(Hour24) && (has(Hour12) || has(AmPm)) {
            Some("datetime() format template with HH24 cannot contain HH, HH12, A.M. or P.M.")
        } else if has(Hour12) && !has(AmPm) {
            Some("datetime() format template with HH or HH12 requires A.M. or P.M.")
        } else if has(AmPm) && !has(Hour12) {
            Some("datetime() format template with A.M. or P.M. requires HH or HH12")
        } else if has(SecondOfDay) && [Hour12, Hour24, Minute, Second, AmPm].into_iter().any(has) {
            Some(
                "datetime() format template with SSSSS cannot contain HH, HH12, HH24, MI, SS, A.M. or P.M.",
            )
        } else if has(ZoneMinute) && !has(ZoneHour) {
            Some("datetime() format template with TZM requires TZH")
        } else {
            None
        };
        if let Some(error) = error {
            return Err(invalid(error));
        }
        let date = [Year, RoundedYear, Month, Day, DayOfYear]
            .into_iter()
            .any(has);
        let time = [Hour12, Hour24, Minute, Second, SecondOfDay, Fraction]
            .into_iter()
            .any(has);
        let zone = has(ZoneHour);
        let precision = TemporalPrecision::new(self.precision).expect("checked template precision");
        let kind = match (date, time, zone) {
            (true, _, true) => DateKind::Temporal(TemporalType::TimestampWithTimeZone(precision)),
            (true, true, false) => DateKind::Temporal(TemporalType::Timestamp(precision)),
            (true, false, false) => DateKind::Date,
            (false, _, true) => DateKind::Temporal(TemporalType::TimeWithTimeZone(precision)),
            (false, _, false) => DateKind::Temporal(TemporalType::Time(precision)),
        };
        Ok(kind)
    }
}

fn invalid(message: impl Into<String>) -> PathAuthorError {
    PathAuthorError::Invalid(message.into())
}

fn step(work: &mut CompileCheckpoints<'_>) -> Result<(), PathAuthorError> {
    work.step().map_err(PathAuthorError::Control)
}
