// SPDX-License-Identifier: Apache-2.0

//! Hive data timestamps represent local wall time. Preserve a whole second
//! and its fractional part until the file's zone and precision are applied.
//! Partition values follow the separate millisecond parser in HiveUtil.
use super::*;
use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, Offset, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use novarocks_scalar_types::TemporalMicros;
use parquet::basic::TimeUnit;

const SECOND: i128 = 1_000_000_000;
const DAY: i128 = 86_400 * SECOND;
const JULIAN_EPOCH: i128 = 2_440_588;

#[derive(Debug, Clone, Copy)]
pub(crate) enum Zone {
    Named(Tz),
    Fixed(FixedOffset),
}

impl Zone {
    pub(super) const UTC: Self = Self::Named(Tz::UTC);
    pub(crate) fn parse(value: Option<&str>) -> anyhow::Result<Self> {
        let local;
        let name = match value {
            Some(v) => v,
            None => {
                local = iana_time_zone::get_timezone().map_err(|_| {
                    anyhow::anyhow!("Cannot determine local Hive Parquet time zone")
                })?;
                &local
            }
        };
        if let Ok(zone) = name.parse::<Tz>() {
            return Ok(Self::Named(zone));
        }
        if let Ok(offset) = name.parse::<FixedOffset>() {
            return Ok(Self::Fixed(offset));
        }
        anyhow::bail!("Invalid hive.parquet.time-zone")
    }
    fn local(self, nanos: i128) -> Result<i128, Error> {
        let offset = match self {
            Self::Named(Tz::UTC) => 0,
            Self::Fixed(zone) => zone.local_minus_utc(),
            Self::Named(zone) => {
                let seconds = i64::try_from(nanos.div_euclid(SECOND)).map_err(|_| range())?;
                let utc = DateTime::from_timestamp_secs(seconds).ok_or_else(range)?;
                zone.offset_from_utc_datetime(&utc.naive_utc())
                    .fix()
                    .local_minus_utc()
            }
        };
        Ok(nanos + i128::from(offset) * SECOND)
    }
}

fn range() -> Error {
    Error::new(Kind::CorruptData, "Hive date or timestamp out of range")
        .with_public_failure_detail()
}

fn round(nanos: i128, digits: u8) -> Result<i128, Error> {
    let step = match digits {
        3 => 1_000_000,
        6 => 1_000,
        9 => 1,
        _ => return Err(invalid()),
    };
    Ok((nanos + step / 2).div_euclid(step) * step)
}

fn value(nanos: i128) -> Result<TemporalMicros, Error> {
    TemporalMicros::from_picos(nanos * 1000).ok_or_else(range)
}

pub(super) fn int96(words: &[u32], digits: u8, zone: Zone) -> Result<TemporalMicros, Error> {
    let [low, high, julian] = words else {
        return Err(range());
    };
    // ParquetTimestampUtils reads the time of day as a signed long.
    let nanos = i64::from(*low) | (i64::from(*high) << 32);
    let utc = (i128::from(*julian as i32) - JULIAN_EPOCH) * DAY + i128::from(nanos);
    // INT96 applies the zone at the original second, before a possible carry.
    value(round(zone.local(utc)?, digits)?)
}

pub(super) fn int64(
    raw: i64,
    unit: TimeUnit,
    adjusted: bool,
    digits: u8,
    zone: Zone,
) -> Result<TemporalMicros, Error> {
    let nanos = i128::from(raw)
        * match unit {
            TimeUnit::MILLIS => 1_000_000,
            TimeUnit::MICROS => 1_000,
            TimeUnit::NANOS => 1,
        };
    let rounded = round(nanos, digits)?;
    let zone = if adjusted { zone } else { Zone::UTC };
    value(zone.local(rounded)?)
}

fn modern(days: i32) -> Result<i32, Error> {
    // Hive's text and date coercers reject dates before 1900-01-01. Direct
    // reads and partition parsing are independent of this restriction.
    if days < -25_567 {
        return Err(Error::new(
            Kind::CorruptData,
            "HIVE_INVALID_TIMESTAMP_COERCION: Coercion on historical dates is not supported",
        )
        .with_public_failure_detail());
    }
    Ok(days)
}

pub(super) fn day(t: TemporalMicros) -> Result<i32, Error> {
    modern(i32::try_from(t.micros().div_euclid(86_400_000_000)).map_err(|_| range())?)
}

pub(super) fn date_text(days: i32) -> Result<String, Error> {
    Ok(NaiveDate::from_epoch_days(modern(days)?)
        .ok_or_else(range)?
        .to_string())
}

pub(super) fn parse_date(text: &str) -> Result<i32, Error> {
    let date = NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| range())?;
    if date.to_string() != text {
        return Err(range());
    }
    modern(date.to_epoch_days())
}

pub(super) fn timestamp_text(t: TemporalMicros) -> Result<String, Error> {
    day(t)?;
    let nanos = t.as_picos() / 1000;
    let utc = DateTime::<Utc>::from_timestamp(
        nanos.div_euclid(SECOND) as i64,
        nanos.rem_euclid(SECOND) as u32,
    )
    .ok_or_else(range)?;
    let mut text = utc.format("%Y-%m-%d %H:%M:%S").to_string();
    if utc.nanosecond() != 0 {
        let fraction = format!(".{:09}", utc.nanosecond());
        text.push_str(fraction.trim_end_matches('0'));
    }
    Ok(text)
}

fn date_time(text: &str) -> Option<NaiveDateTime> {
    if text
        .split_once('.')
        .is_some_and(|(_, s)| s.len() > 9 || s.is_empty())
    {
        return None;
    }
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M"]
        .iter()
        .find_map(|pattern| NaiveDateTime::parse_from_str(text, pattern).ok())
        .filter(|v| v.nanosecond() < 1_000_000_000)
}

pub(super) fn partition_millis(text: &str) -> Option<i64> {
    let timestamp = date_time(text).or_else(|| {
        NaiveDate::parse_from_str(text, "%Y-%m-%d")
            .ok()?
            .and_hms_opt(0, 0, 0)
    })?;
    Some(timestamp.and_utc().timestamp_millis())
}

pub(super) fn parse_timestamp(text: &str, digits: u8) -> Result<Option<TemporalMicros>, Error> {
    let Some(dt) = date_time(text) else {
        return Ok(None);
    };
    let Some((date, time)) = text.split_once(' ') else {
        return Ok(None);
    };
    let clock = time.split_once('.').map_or(time, |(s, _)| s);
    if dt.date().to_string() != date
        || !matches!(clock.len(), 5 | 8)
        || !matches!(clock.as_bytes().get(2), Some(b':'))
    {
        return Ok(None);
    }
    modern(dt.date().to_epoch_days())?;
    let nanos = i128::from(dt.and_utc().timestamp()) * SECOND + i128::from(dt.nanosecond());
    value(round(nanos, digits)?).map(Some)
}

#[cfg(test)]
mod tests;
