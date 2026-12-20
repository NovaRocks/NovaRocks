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
    CalendarMillis, Field, TemporalValue, TimeZoneKey, Token, bad_input, canonical, invalid,
    labels, tokens,
};
use novarocks_functions::{
    authoring::row::{RowFailure, RowWork, TextWriter},
    temporal_zone_rules::{TemporalZoneSource, offset_seconds},
};

struct Zone {
    key: TimeZoneKey,
    instant: i64,
    offset: i32,
}

impl Zone {
    fn label(&self, lang: usize, long: bool) -> Result<&'static str, RowFailure> {
        if self
            .key
            .fixed_offset_minutes()
            .is_some_and(|minutes| minutes != 0)
        {
            return Ok(self.key.name());
        }
        let key = (self.key.raw(), self.offset, self.instant);
        let end =
            labels::ZONES.partition_point(|&(zone, offset, since, _)| (zone, offset, since) <= key);
        let Some(&(zone, offset, _, index)) = labels::ZONES[..end].last() else {
            return Err(invalid("Missing Joda region name").into());
        };
        if (zone, offset) != (key.0, key.1) {
            return Err(invalid("Joda region name differs from offset rules").into());
        }
        Ok(labels::NAMES[index as usize][2 * lang + usize::from(long)])
    }
}

pub(super) fn print(
    value: TemporalValue,
    pattern: &str,
    lang: usize,
    output: &mut TextWriter<'_, '_>,
    work: &RowWork<'_>,
) -> Result<(), RowFailure> {
    if pattern == "'" {
        return Err(bad_input());
    }
    let (millis, zone) = match value {
        TemporalValue::Timestamp(value) => {
            let micros = value.micros();
            (
                micros.div_euclid(1000) + i64::from(micros.rem_euclid(1000) >= 500),
                None,
            )
        }
        TemporalValue::TimestampWithTimeZone { instant, zone } => {
            let instant = instant.floor_millis()
                + i64::from(instant.as_picos().rem_euclid(1_000_000_000) >= 500_000_000);
            let offset = work
                .opaque(|| offset_seconds(zone, TemporalZoneSource::Joda, instant))?
                .map_err(|_| bad_input())?;
            (
                instant + i64::from(offset) * 1000,
                Some(Zone {
                    key: zone,
                    instant,
                    offset,
                }),
            )
        }
        _ => return Err(invalid("format_datetime requires a timestamp").into()),
    };
    let stamp = CalendarMillis::from_millis(millis).ok_or_else(bad_input)?;
    for measuring in [true, false] {
        let mut emit = |piece: &str| -> Result<(), RowFailure> {
            if measuring {
                output.preflight(piece.len())?
            } else {
                output.append(piece)?
            }
            Ok(())
        };
        tokens(pattern, work, |token| {
            let get = |field| stamp.get(field);
            let (symbol, width) = match token {
                Token::Literal(ch) => return emit(ch.encode_utf8(&mut [0; 4])),
                Token::Symbol(symbol, width, _) => (symbol, width),
            };
            let value = match symbol {
                'G' => return emit(labels::ERA[lang][usize::from(get(Field::Year) > 0)]),
                'C' => get(Field::Year).abs() / 100,
                'Y' | 'y' if width == 2 => get(Field::Year).abs() % 100,
                'Y' => {
                    let y = get(Field::Year);
                    if y > 0 { y } else { 1 - y }
                }
                'y' => get(Field::Year),
                'x' if width == 2 => get(Field::WeekYear).abs() % 100,
                'x' => get(Field::WeekYear),
                'w' => get(Field::Week),
                'M' if width >= 3 => {
                    let names = if width == 3 {
                        &labels::SHORT_MONTH
                    } else {
                        &labels::MONTH
                    };
                    return emit(names[lang][get(Field::Month) as usize - 1]);
                }
                'M' => get(Field::Month),
                'D' => get(Field::DayOfYear),
                'd' => get(Field::DayOfMonth),
                'e' => get(Field::DayOfWeek),
                'E' => {
                    let names = if width < 4 {
                        &labels::SHORT_WEEKDAY
                    } else {
                        &labels::WEEKDAY
                    };
                    return emit(names[lang][get(Field::DayOfWeek) as usize - 1]);
                }
                'a' => return emit(labels::HALFDAY[lang][get(Field::Halfday) as usize]),
                'H' => get(Field::Hour),
                'k' => (get(Field::Hour) + 23) % 24 + 1,
                'h' => get(Field::HalfdayHour),
                'K' => get(Field::Hour) % 12,
                'm' => get(Field::Minute),
                's' => get(Field::Second),
                'S' => {
                    // Joda scales a nonzero fraction within signed long arithmetic.
                    let ms = get(Field::Millisecond);
                    let digits = if ms == 0 { width } else { width.min(15) };
                    let length = digits.min(3);
                    number(
                        ms / 10_i64.pow((3 - length) as u32),
                        length,
                        &mut emit,
                        work,
                    )?;
                    return zeros(digits - length, &mut emit, work);
                }
                'z' => {
                    return emit(
                        zone.as_ref()
                            .ok_or_else(bad_input)?
                            .label(lang, width >= 4)?,
                    );
                }
                'Z' => {
                    let zone = zone.as_ref().ok_or_else(bad_input)?;
                    if width > 2 {
                        return emit(canonical(zone.key));
                    }
                    let minutes = i64::from(zone.offset).abs() / 60;
                    emit(if zone.offset < 0 { "-" } else { "+" })?;
                    number(minutes / 60, 2, &mut emit, work)?;
                    if width == 2 {
                        emit(":")?;
                    }
                    return number(minutes % 60, 2, &mut emit, work);
                }
                _ => return Err(bad_input()),
            };
            number(value, width, &mut emit, work)
        })?;
        if measuring {
            output.finish_preflight()?;
        }
    }
    Ok(())
}

fn number(
    value: i64,
    width: usize,
    emit: &mut impl FnMut(&str) -> Result<(), RowFailure>,
    work: &RowWork<'_>,
) -> Result<(), RowFailure> {
    let mut bytes = [0; 20];
    let mut start = bytes.len();
    let mut magnitude = value.unsigned_abs();
    loop {
        start -= 1;
        bytes[start] = b'0' + (magnitude % 10) as u8;
        magnitude /= 10;
        if magnitude == 0 {
            break;
        }
    }
    if value < 0 {
        emit("-")?;
    }
    zeros(width.saturating_sub(bytes.len() - start), emit, work)?;
    emit(std::str::from_utf8(&bytes[start..]).expect("decimal digits are ASCII"))
}

fn zeros(
    mut count: usize,
    emit: &mut impl FnMut(&str) -> Result<(), RowFailure>,
    work: &RowWork<'_>,
) -> Result<(), RowFailure> {
    const PADDING: &str = "00000000000000000000000000000000";
    while count > 0 {
        let length = count.min(PADDING.len());
        work.charge(length)?;
        emit(&PADDING[..length])?;
        count -= length;
    }
    Ok(())
}
