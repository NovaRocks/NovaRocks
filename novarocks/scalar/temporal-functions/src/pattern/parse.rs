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

use super::{
    CalendarMillis, Error, Field, TemporalValue, TimeZoneKey, Token, bad_input, canonical, invalid,
    labels, language, tokens,
};
use novarocks_functions::{
    KernelFailure,
    authoring::row::{RowFailure, RowWork},
    temporal_cast::Facts,
    temporal_value::gregorian_epoch_day,
    temporal_zone_rules::joda_local_to_utc_strict,
};
use novarocks_scalar_types::{TemporalMicros, TemporalPrecision, TemporalType};

pub(super) struct Context {
    facts: Facts,
    year: i64,
    week_year: i64,
    zone: TimeZoneKey,
}

impl Context {
    pub(super) fn new(facts: Facts) -> Result<Self, KernelFailure> {
        let start = facts
            .start
            .ok_or_else(|| invalid("Missing statement start for parse_datetime"))?;
        let anchor = start
            .seconds()
            .checked_mul(1000)
            .and_then(CalendarMillis::from_millis)
            .ok_or_else(|| invalid("Statement start is outside the calendar"))?;
        let zone = facts
            .zone
            .ok_or_else(|| invalid("Missing default time zone for parse_datetime"))?;
        Ok(Self {
            facts,
            zone,
            year: anchor.get(Field::Year),
            week_year: anchor.get(Field::WeekYear),
        })
    }

    pub(super) fn parse(
        &self,
        mut input: &str,
        pattern: &str,
        work: &RowWork<'_>,
    ) -> Result<TemporalValue, RowFailure> {
        let lang = language(&self.facts)?;
        // A standalone long zone printer also implements Joda's parser. Inside
        // a composite it has no parser, regardless of the supplied input.
        let mut no_parser = pattern == "'";
        tokens(pattern, work, |token| {
            if let Token::Symbol('z', width, _) = token {
                no_parser |= width >= 4 && width != pattern.len();
            }
            Ok(())
        })?;
        if no_parser {
            return Err(RowFailure::data(Error::NoParser));
        }

        let mut fields = Fields::default();
        let mut region = canonical(self.zone);
        let mut offset = None;
        tokens(pattern, work, |token| {
            let (symbol, width, adjacent) = match token {
                Token::Literal(c) => {
                    let actual = input.chars().next().ok_or_else(bad_input)?;
                    if actual != c
                        && !actual.to_uppercase().eq(c.to_uppercase())
                        && !actual.to_lowercase().eq(c.to_lowercase())
                    {
                        return Err(bad_input());
                    }
                    input = &input[actual.len_utf8()..];
                    return Ok(());
                }
                Token::Symbol(c, n, adjacent) => (c, n, adjacent),
            };
            use Field::*;
            use Part::{Century, Era, Ordinary, YearOfEra};
            let (part, value) = match symbol {
                'z' | 'Z' if symbol == 'z' || width >= 3 => {
                    region = region_id(&mut input, symbol == 'z').ok_or_else(bad_input)?;
                    return Ok(());
                }
                'Z' => {
                    offset = Some(parse_offset(&mut input).ok_or_else(bad_input)?);
                    return Ok(());
                }
                'G' => {
                    let extra: &[&str] = if lang == 0 { &["BCE", "CE"] } else { &[] };
                    (Era, word(&mut input, &labels::ERA[lang], extra)?)
                }
                'C' => (Century, digits(&mut input, width, work)?),
                'Y' | 'y' | 'x' => {
                    let part = match symbol {
                        'x' => Ordinary(WeekYear),
                        'Y' if width != 2 => YearOfEra,
                        _ => Ordinary(Year),
                    };
                    let pivot = if symbol == 'x' {
                        self.week_year
                    } else {
                        self.year
                    };
                    (
                        part,
                        parse_year(&mut input, width, adjacent, part != YearOfEra, pivot, work)?,
                    )
                }
                'M' if width >= 3 => (
                    Ordinary(Month),
                    1 + word(&mut input, &labels::MONTH[lang], &labels::SHORT_MONTH[lang])?,
                ),
                'E' => (
                    Ordinary(DayOfWeek),
                    1 + word(
                        &mut input,
                        &labels::WEEKDAY[lang],
                        &labels::SHORT_WEEKDAY[lang],
                    )?,
                ),
                'a' => (
                    Ordinary(Halfday),
                    word(&mut input, &labels::HALFDAY[lang], &[])?,
                ),
                'S' => (
                    Ordinary(Millisecond),
                    fraction(&mut input, width.min(18)).ok_or_else(bad_input)?,
                ),
                _ => {
                    let (field, limit) = match symbol {
                        'M' => (Month, 2),
                        'w' => (Week, 2),
                        'd' => (DayOfMonth, 2),
                        'D' => (DayOfYear, 3),
                        'e' => (DayOfWeek, 1),
                        'H' | 'k' => (Hour, 2),
                        'K' | 'h' => (HalfdayHour, 2),
                        'm' => (Minute, 2),
                        's' => (Second, 2),
                        _ => return Err(bad_input()),
                    };
                    let value = digits(&mut input, limit.max(width), work)?;
                    let value = match symbol {
                        'K' if value < 12 => (value + 11) % 12 + 1,
                        'k' if (1..=24).contains(&value) => value % 24,
                        'K' | 'k' => return Err(bad_input()),
                        _ => value,
                    };
                    (Ordinary(field), value)
                }
            };
            fields.push(part, value)
        })?;
        if !input.is_empty() {
            return Err(bad_input());
        }
        let millis = fields.compute(work)?;
        let local = TemporalMicros::whole_micros(millis.checked_mul(1000).ok_or_else(bad_input)?);
        // withOffsetParsed retains a numeric offset even in the presence of a region.
        let zone = match offset {
            Some(ms) if ms % 60_000 == 0 => TimeZoneKey::from_offset_minutes((ms / 60_000) as i16),
            Some(_) => None,
            None => TimeZoneKey::parse(region),
        }
        .ok_or_else(|| RowFailure::data(Error::Zone))?;
        let instant = work
            .opaque(|| joda_local_to_utc_strict(zone, local))?
            .map_err(|_| bad_input())?;
        TemporalValue::TimestampWithTimeZone { instant, zone }
            .validate(TemporalType::TimestampWithTimeZone(
                TemporalPrecision::DEFAULT,
            ))
            .map_err(|_| bad_input())
    }
}

fn digits(text: &mut &str, limit: usize, work: &RowWork<'_>) -> Result<i64, RowFailure> {
    let mut digits = 0;
    let mut n = 0_i32;
    for byte in text.bytes().take(limit).take_while(u8::is_ascii_digit) {
        work.charge(1)?;
        n = n
            .checked_mul(10)
            .and_then(|v| v.checked_add(i32::from(byte - b'0')))
            .ok_or_else(bad_input)?;
        digits += 1;
    }
    if digits == 0 {
        return Err(bad_input());
    }
    *text = &text[digits..];
    Ok(i64::from(n))
}

fn parse_year(
    text: &mut &str,
    width: usize,
    adjacent: bool,
    signed: bool,
    pivot: i64,
    work: &RowWork<'_>,
) -> Result<i64, RowFailure> {
    let sign = if signed && !(width == 2 && adjacent) && text.starts_with(['+', '-']) {
        let negative = text.starts_with('-');
        *text = &text[1..];
        Some(if negative { -1 } else { 1 })
    } else {
        None
    };
    let limit = match (width, adjacent) {
        (_, true) => width,
        (2, false) => text.len(),
        _ => width.max(9),
    };
    let before = text.len();
    let value = digits(text, limit, work)?;
    if width == 2 && sign.is_none() {
        if before - text.len() == 2 {
            let start = pivot - 80;
            return Ok(start + (value - start).rem_euclid(100));
        }
        if adjacent {
            return Err(bad_input());
        }
    }
    Ok(sign.unwrap_or(1) * value)
}

fn word(input: &mut &str, long: &[&str], short: &[&str]) -> Result<i64, RowFailure> {
    // Joda registers the original, all-lowercase, and all-uppercase spellings of
    // both forms. Mixed case spellings are not matched case-insensitively.
    let (index, bytes) = long
        .iter()
        .enumerate()
        .chain(short.iter().enumerate())
        .filter_map(|(index, name)| {
            let prefix = input.get(..name.len())?;
            (prefix == *name
                || prefix.chars().eq(name.chars().flat_map(char::to_uppercase))
                || prefix.chars().eq(name.chars().flat_map(char::to_lowercase)))
            .then_some((index, name.len()))
        })
        .max_by_key(|&(_, size)| size)
        .ok_or_else(bad_input)?;
    *input = &input[bytes..];
    Ok(index as i64)
}

fn fraction(text: &mut &str, limit: usize) -> Option<i64> {
    let mut count = 0;
    let mut ms = 0;
    for byte in text.bytes().take(limit).take_while(u8::is_ascii_digit) {
        if count < 3 {
            ms += i64::from(byte - b'0') * [100, 10, 1][count];
        }
        count += 1;
    }
    *text = &text[count..];
    (count != 0).then_some(ms)
}

fn region_id(text: &mut &str, short: bool) -> Option<&'static str> {
    let names = if short {
        labels::SHORT_IDS
    } else {
        labels::IDS
    };
    let first = text.as_bytes().first()?;
    let start = names.partition_point(|(id, _)| id.as_bytes()[0] < *first);
    let (id, canonical) = names[start..]
        .iter()
        .take_while(|(id, _)| id.as_bytes()[0] == *first)
        .filter(|(id, _)| text.starts_with(*id))
        .max_by_key(|(id, _)| id.len())?;
    *text = &text[id.len()..];
    Some(*canonical)
}

fn parse_offset(text: &mut &str) -> Option<i32> {
    fn pair(text: &mut &str, limit: u8) -> Option<i32> {
        let [a, b] = *text.as_bytes().first_chunk::<2>()?;
        if !a.is_ascii_digit() || !b.is_ascii_digit() {
            return None;
        }
        let n = (a - b'0') * 10 + (b - b'0');
        *text = &text[2..];
        (n <= limit).then_some(i32::from(n))
    }
    let sign = match text.as_bytes().first()? {
        b'Z' | b'z' => {
            *text = &text[1..];
            return Some(0);
        }
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    *text = &text[1..];
    let mut value = pair(text, 23)? * 3_600_000;
    let separated = text.starts_with(':');
    for scale in [60_000, 1000, 1] {
        if separated {
            let separator = if scale == 1 {
                text.starts_with(['.', ','])
            } else {
                text.starts_with(':')
            };
            if !separator {
                break;
            }
            *text = &text[1..];
        } else if !text.as_bytes().first().is_some_and(u8::is_ascii_digit) {
            break;
        }
        value += if scale == 1 {
            fraction(text, 3)? as i32
        } else {
            pair(text, 59)? * scale
        };
    }
    Some(value * sign)
}

#[derive(Clone, Copy, PartialEq)]
enum Part {
    Era,
    Century,
    YearOfEra,
    Ordinary(Field),
}

#[derive(Default)]
struct Fields {
    // Joda sorts by range duration and then unit duration, preserving equal keys.
    buckets: [Vec<(Part, i64)>; 14],
}

impl Fields {
    fn push(&mut self, part: Part, value: i64) -> Result<(), RowFailure> {
        let rank = match part {
            Part::Era => 0,
            Part::Century => 1,
            Part::YearOfEra => Field::Year.rank() + 2,
            Part::Ordinary(field) => field.rank() + 2,
        };
        let bucket = &mut self.buckets[rank];
        bucket
            .try_reserve(1)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        bucket.push((part, value));
        Ok(())
    }

    fn compute(mut self, work: &RowWork<'_>) -> Result<i64, RowFailure> {
        if self.buckets[..3].iter().all(Vec::is_empty)
            && self.buckets[3..8].iter().any(|v| !v.is_empty())
        {
            self.push(Part::Ordinary(Field::Year), 2000)?;
        }
        if self.buckets[0].last().is_some_and(|&(_, era)| era == 0)
            && self.buckets[1..3].iter().all(Vec::is_empty)
        {
            // Joda floors BC without a year to Long.MIN_VALUE, outside the SQL carrier.
            return Err(bad_input());
        }
        let total: usize = self.buckets.iter().map(Vec::len).sum();
        let mut millis = 0;
        for reset in [true, false] {
            for (i, &(part, value)) in self.buckets.iter().flatten().enumerate() {
                work.charge(1)?;
                let current = CalendarMillis::from_millis(millis).ok_or_else(bad_input)?;
                let year = current.get(Field::Year);
                let clear = reset || i + 1 == total;
                let (field, value) = match part {
                    Part::Ordinary(field) => (field, value),
                    Part::Era if clear => (Field::Year, value),
                    Part::Era if (year > 0) == (value == 1) => continue,
                    Part::Era => (Field::Year, -year),
                    Part::Century => {
                        let absolute = value * 100 + if clear { 0 } else { year.abs() % 100 };
                        (Field::Year, if year > 0 { absolute } else { -absolute })
                    }
                    Part::YearOfEra if value > 0 => {
                        (Field::Year, if year > 0 { value } else { 1 - value })
                    }
                    Part::YearOfEra => return Err(bad_input()),
                };
                if matches!(field, Field::Year | Field::WeekYear) {
                    let day = gregorian_epoch_day(value, 1, 1).map_err(|_| bad_input())?;
                    i32::try_from(day).map_err(|_| bad_input())?;
                }
                millis = current.apply(field, value, clear).ok_or_else(bad_input)?;
            }
        }
        Ok(millis)
    }
}
