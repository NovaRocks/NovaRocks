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

//! java.time values retain only their own fields. Millisecond Long operands
//! use the reference image's GMT GregorianCalendar, independent of the session.
use super::{RowFailure, RowWork, TemporalLocale, argument::fold, invalid};
use novarocks_functions::{
    datetime_value::{date32_to_gregorian, gregorian_epoch_day_from_valid_parts},
    temporal_zone_rules::{TemporalZoneSource, offset_seconds},
};
use novarocks_scalar_types::{TemporalValue, TimeZoneKey};
use std::fmt::Write;

mod labels {
    include!("../../format-labels/labels.rs");
}

const NANOS: i64 = 1_000_000_000;
const DAY: i64 = 86_400 * NANOS;

#[derive(Clone, Copy)]
pub(super) struct Calendar {
    date: Option<Date>,
    nanos: Option<i64>,
    zone: Option<Zone>,
}

#[derive(Clone, Copy)]
struct Date {
    year: i32,
    month: u32,
    day: u32,
    weekday: usize,
    ordinal: u32,
}

#[derive(Clone, Copy)]
struct Zone {
    millis: i64,
    offset: i32,
    // A Long has a Calendar zone but no java.time ZoneId.
    key: Option<TimeZoneKey>,
}

impl Date {
    fn gregorian(days: i64) -> Self {
        // Reduce by whole Gregorian cycles for the full Long millisecond range.
        let cycles = days.div_euclid(146097);
        let (y, month, day) = date32_to_gregorian(days.rem_euclid(146097) as i32);
        let year = y + (cycles * 400) as i32;
        let ordinal =
            (days - gregorian_epoch_day_from_valid_parts(i64::from(year), 1, 1) + 1) as u32;
        Self {
            year,
            month,
            day,
            ordinal,
            weekday: (days + 3).rem_euclid(7) as usize,
        }
    }

    fn legacy(days: i64) -> Self {
        // GregorianCalendar jumps from 1582-10-04 to 1582-10-15.
        if days >= -141427 {
            let mut d = Self::gregorian(days);
            if d.year == 1582 {
                d.ordinal -= 10;
            }
            return d;
        }
        // Julian four-year cycles counted from March 1 of year zero.
        let march = days + 719470;
        let cycle = march.div_euclid(1461);
        let within = march.rem_euclid(1461);
        let year_in_cycle = (within / 365).min(3);
        let doy = within - year_in_cycle * 365;
        let m = (5 * doy + 2) / 153;
        let day = (doy - (153 * m + 2) / 5 + 1) as u32;
        let month = (if m < 10 { m + 3 } else { m - 9 }) as u32;
        let year = (cycle * 4 + year_in_cycle + i64::from(m >= 10)) as i32;
        let ordinal = if m >= 10 {
            doy - 305
        } else {
            doy + 60 + i64::from(year % 4 == 0)
        };
        Self {
            year,
            month,
            day,
            ordinal: ordinal as u32,
            weekday: (days + 3).rem_euclid(7) as usize,
        }
    }

    fn era_year(self) -> i32 {
        if self.year > 0 {
            self.year
        } else {
            1 - self.year
        }
    }

    fn iso(self) -> String {
        let y = self.year;
        let year = if y < 0 {
            format!("-{:04}", -y)
        } else if y > 9999 {
            format!("+{y}")
        } else {
            format!("{y:04}")
        };
        format!("{year}-{:02}-{:02}", self.month, self.day)
    }
}

impl Zone {
    fn short(self, lang: usize) -> Option<&'static str> {
        let Some(key) = self.key else {
            return Some("GMT");
        };
        if key.fixed_offset_minutes().is_some_and(|v| v != 0) {
            return Some(key.name());
        }
        let target = (key.raw(), self.offset, self.millis);
        let end = labels::ZONES.partition_point(|&(k, o, t, _)| (k, o, t) <= target);
        let &(k, o, _, names) = labels::ZONES[..end].last()?;
        ((k, o) == (key.raw(), self.offset)).then_some(names[lang])
    }

    fn suffix(self, text: &mut String) {
        if self.offset == 0 {
            text.push('Z');
        } else {
            let s = self.offset.abs();
            let sign = if self.offset < 0 { '-' } else { '+' };
            write!(text, "{sign}{:02}:{:02}", s / 3600, s / 60 % 60).unwrap();
            if s % 60 != 0 {
                write!(text, ":{:02}", s % 60).unwrap();
            }
        }
        if let Some(key) = self.key
            && (key == TimeZoneKey::UTC || key.fixed_offset_minutes().is_none())
        {
            write!(text, "[{}]", key.name()).unwrap();
        }
    }
}

impl Calendar {
    pub fn date(days: i32) -> Self {
        Self {
            date: Some(Date::gregorian(i64::from(days))),
            nanos: None,
            zone: None,
        }
    }

    pub fn millis(millis: i64) -> Self {
        Self {
            date: Some(Date::legacy(millis.div_euclid(86_400_000))),
            nanos: Some(millis.rem_euclid(86_400_000) * 1_000_000),
            zone: Some(Zone {
                millis,
                key: None,
                offset: 0,
            }),
        }
    }

    pub fn temporal(value: TemporalValue, work: &RowWork<'_>) -> Result<Self, RowFailure> {
        let (picos, key) = match value {
            TemporalValue::Time(picos) => {
                let nanos = (picos + 500) / 1000;
                // LocalTime.ofNanoOfDay does not wrap at midnight.
                if nanos >= DAY {
                    return Err(novarocks_functions::kernel_control::internal(
                        "Rounded TIME is outside the local day",
                    )
                    .into());
                }
                return Ok(Self {
                    date: None,
                    nanos: Some(nanos),
                    zone: None,
                });
            }
            TemporalValue::Timestamp(t) => (t.as_picos(), None),
            TemporalValue::TimestampWithTimeZone { instant, zone } => {
                (instant.as_picos(), Some(zone))
            }
            _ => return Err(invalid("Expected a dedicated format temporal argument").into()),
        };
        // Carry the rounded fraction before asking ZoneRules for the offset.
        let mut nanos = (picos + 500).div_euclid(1000);
        let zone = if let Some(key) = key {
            let millis = nanos.div_euclid(1_000_000) as i64;
            let offset = work
                .opaque(|| offset_seconds(key, TemporalZoneSource::Jdk, millis))?
                .map_err(|_| invalid("FORMAT instant outside JDK zone rules"))?;
            nanos += i128::from(offset) * i128::from(NANOS);
            Some(Zone {
                key: Some(key),
                millis,
                offset,
            })
        } else {
            None
        };
        Ok(Self {
            date: Some(Date::gregorian(nanos.div_euclid(i128::from(DAY)) as i64)),
            nanos: Some(nanos.rem_euclid(i128::from(DAY)) as i64),
            zone,
        })
    }

    pub fn java_hash(self) -> u32 {
        let mut hash = self.nanos.map_or(0, |n| fold(n as u64));
        if let Some(date) = self.date {
            let y = date.year as u32;
            hash ^= (y & 0xfffff800) ^ ((y << 11) + (date.month << 6) + date.day);
        }
        if let Some(Zone {
            key: Some(key),
            offset,
            ..
        }) = self.zone
        {
            let id = if key != TimeZoneKey::UTC && key.fixed_offset_minutes().is_some() {
                offset as u32
            } else {
                key.name()
                    .encode_utf16()
                    .fold(0u32, |h, c| h.wrapping_mul(31).wrapping_add(u32::from(c)))
            };
            hash ^= offset as u32 ^ id.rotate_left(3);
        }
        hash
    }

    pub fn plain(self) -> String {
        let mut text = self.date.map(Date::iso).unwrap_or_default();
        if let Some(n) = self.nanos {
            if self.date.is_some() {
                text.push('T');
            }
            let s = n / NANOS;
            write!(text, "{:02}:{:02}", s / 3600, s / 60 % 60).unwrap();
            if n % (60 * NANOS) != 0 {
                write!(text, ":{:02}", s % 60).unwrap();
            }
            let frac = n % NANOS;
            if frac != 0 {
                let places = if frac % 1_000_000 == 0 {
                    3
                } else if frac % 1000 == 0 {
                    6
                } else {
                    9
                };
                text.push('.');
                text.push_str(&format!("{frac:09}")[..places]);
            }
            if let Some(zone) = self.zone {
                zone.suffix(&mut text);
            }
        }
        text
    }

    pub fn field(self, field: u8, locale: TemporalLocale) -> Option<String> {
        let lang = match locale {
            TemporalLocale::English => 0,
            TemporalLocale::Chinese => 1,
            TemporalLocale::French => 2,
            TemporalLocale::Unsupported => return None,
        };
        let d = self.date;
        let seconds = self.nanos.map(|n| n / NANOS);
        let h = seconds.map(|s| s / 3600);
        let h12 = h.map(|h| (h + 11) % 12 + 1);
        let m = seconds.map(|s| s / 60 % 60);
        let s = seconds.map(|s| s % 60);
        let ampm = || Some(labels::HALFDAY[lang][(h? / 12) as usize]);
        let clock = || Some(format!("{:02}:{:02}:{:02}", h?, m?, s?));
        let month = || Some(labels::SHORT_MONTH[lang][d?.month as usize - 1]);
        let weekday = || Some(labels::SHORT_WEEKDAY[lang][d?.weekday]);
        let zone = || self.zone?.short(lang);
        Some(match field {
            b'H' => format!("{:02}", h?),
            b'I' => format!("{:02}", h12?),
            b'k' => h?.to_string(),
            b'l' => h12?.to_string(),
            b'M' => format!("{:02}", m?),
            b'S' => format!("{:02}", s?),
            b'L' => format!("{:03}", self.nanos? % NANOS / 1_000_000),
            b'N' => format!("{:09}", self.nanos? % NANOS),
            b'p' => ampm()?.to_lowercase(),
            b'z' => {
                let offset = self.zone?.offset;
                let minutes = offset.abs() / 60;
                format!(
                    "{}{:02}{:02}",
                    if offset < 0 { '-' } else { '+' },
                    minutes / 60,
                    minutes % 60
                )
            }
            b'Z' => zone()?.to_owned(),
            b's' => {
                let z = self.zone?;
                (if z.key.is_some() {
                    z.millis.div_euclid(1000)
                } else {
                    z.millis / 1000
                })
                .to_string()
            }
            b'Q' => self.zone?.millis.to_string(),
            b'B' => labels::MONTH[lang][d?.month as usize - 1].to_owned(),
            b'b' | b'h' => month()?.to_owned(),
            b'A' => labels::WEEKDAY[lang][d?.weekday].to_owned(),
            b'a' => weekday()?.to_owned(),
            b'C' => format!("{:02}", d?.era_year() / 100),
            b'Y' => format!("{:04}", d?.era_year()),
            b'y' => format!("{:02}", d?.era_year() % 100),
            b'j' => format!("{:03}", d?.ordinal),
            b'm' => format!("{:02}", d?.month),
            b'd' => format!("{:02}", d?.day),
            b'e' => d?.day.to_string(),
            b'R' => format!("{:02}:{:02}", h?, m?),
            b'T' => clock()?,
            b'r' => format!("{:02}:{:02}:{:02} {}", h12?, m?, s?, ampm()?),
            b'D' => format!("{:02}/{:02}/{:02}", d?.month, d?.day, d?.era_year() % 100),
            b'F' if self.zone.is_some_and(|z| z.key.is_none()) => {
                format!("{:04}-{:02}-{:02}", d?.era_year(), d?.month, d?.day)
            }
            b'F' => d?.iso(),
            b'c' => format!(
                "{} {} {:02} {} {} {:04}",
                weekday()?,
                month()?,
                d?.day,
                clock()?,
                zone()?,
                d?.era_year()
            ),
            _ => return None,
        })
    }
}
