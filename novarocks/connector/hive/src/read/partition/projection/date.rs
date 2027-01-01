// SPDX-License-Identifier: Apache-2.0

//! UTC date projections keep the Hive key and the physical directory spelling separate.
mod pattern;
use super::{
    values::{Iter, Properties},
    *,
};
use chrono::{NaiveDate, NaiveDateTime, TimeDelta, Timelike};
use pattern::Pattern;

fn seconds(unit: &str) -> Option<i64> {
    match unit {
        "DAYS" => Some(86400),
        "HOURS" => Some(3600),
        "MINUTES" => Some(60),
        "SECONDS" => Some(1),
        _ => None,
    }
}

fn bound(value: &str, format: &Pattern, now: NaiveDateTime) -> Option<NaiveDateTime> {
    let Some(relative) = value.strip_prefix("NOW") else {
        return format.parse(value);
    };
    let rest = relative.trim();
    if rest.is_empty() {
        return Some(now);
    }
    let sign = match rest.as_bytes()[0] {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let rest = rest[1..].trim_start();
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let count = rest[..digits].parse::<i32>().ok()?;
    let unit = rest[digits..].trim_start();
    let duration = seconds(unit).or_else(|| seconds(&format!("{unit}S")))?;
    now.checked_add_signed(TimeDelta::try_seconds(i64::from(count) * sign * duration)?)
}

pub(super) struct DateSeries {
    format: Pattern,
    as_date: bool,
    start: i64,
    end: i64,
    step: i64,
}

impl DateSeries {
    pub(super) fn parse(
        p: &Properties<'_>,
        interval: i32,
        ty: KeyType,
        now: NaiveDateTime,
    ) -> Result<Self, Error> {
        let format = Pattern::new(p.require("format")?)
            .ok_or_else(|| p.error("Unsupported date projection format"))?;
        let [a, b] = p.range()?;
        let bad = || p.error("Expected two sequential UTC dates or NOW expressions");
        let left = bound(a, &format, now).ok_or_else(bad)?;
        let right = bound(b, &format, now).ok_or_else(bad)?;
        if left >= right {
            return Err(bad());
        }
        let as_date = ty == KeyType::Date;
        if as_date && format.time {
            return Err(p.error("A DATE partition location cannot format time fields"));
        }
        let unit = p.get("interval.unit").map(str::to_ascii_uppercase);
        let step = unit
            .as_deref()
            .map_or_else(|| format.default_days.then_some(86400), seconds)
            .ok_or_else(|| {
                p.error("Expected a date interval unit of DAYS, HOURS, MINUTES or SECONDS")
            })?
            * i64::from(interval);
        // Trino compares the raw instants first, then aligns both boundaries
        // to the precision of the configured format (also for relative bounds).
        let align = |t: NaiveDateTime| -> Option<i64> {
            let text = format.render(t.with_nanosecond(0)?);
            Some(format.parse(&text)?.and_utc().timestamp())
        };
        let start = align(left).ok_or_else(bad)?;
        let end = align(right).ok_or_else(bad)?;
        Ok(Self {
            format,
            as_date,
            start,
            end,
            step,
        })
    }

    fn name(&self, timestamp: i64) -> Result<String, Error> {
        if self.as_date {
            // TimeUnit.MILLISECONDS.toDays truncates toward zero.
            let days = i32::try_from(timestamp / 86400).map_err(|_| invalid())?;
            return Ok(NaiveDate::from_epoch_days(days)
                .ok_or_else(invalid)?
                .to_string());
        }
        let instant = chrono::DateTime::from_timestamp(timestamp, 0).ok_or_else(invalid)?;
        Ok(self.format.render(instant.naive_utc()))
    }

    pub(super) fn iter<'a>(
        &'a self,
        domain: Option<&Domain>,
        stop: &'a FileCancellation,
    ) -> Iter<'a> {
        let timestamp = |v: &Value| match v {
            Value::Date(d) => Some(i64::from(*d) * 86400),
            Value::Varchar(text) => self.format.parse(text).map(|t| t.and_utc().timestamp()),
            _ => None,
        };
        let ranges = domain.map(|d| d.values().ranges()).unwrap_or_default();
        // String order need not be chronological. For discrete values use
        // their temporal span. Numeric DATE bounds can also restrict ranges.
        let span = if self.as_date {
            ranges
                .first()
                .and_then(|r| r.low().value())
                .and_then(timestamp)
                .unwrap_or(self.start)
                ..=ranges
                    .last()
                    .and_then(|r| r.high().value())
                    .and_then(timestamp)
                    .unwrap_or(self.end)
        } else if let Some(discrete) = domain.and_then(|d| d.values().discrete_values()) {
            let mut dates = discrete.into_iter().filter_map(timestamp);
            let Some(first) = dates.next() else {
                return Box::new(std::iter::empty());
            };
            dates.fold(first..=first, |r, d| d.min(*r.start())..=d.max(*r.end()))
        } else {
            self.start..=self.end
        };
        let low = self.start.max(span.start().saturating_sub(86400));
        let end = self.end.min(span.end().saturating_add(86400));
        let mut next = low + (self.start - low).rem_euclid(self.step);
        let mut previous = None;
        Box::new(std::iter::from_fn(move || {
            while next <= end {
                if let Err(e) = stop.check() {
                    return Some(Err(e.into()));
                }
                let text = match self.name(next) {
                    Ok(s) => s,
                    Err(e) => return Some(Err(e)),
                };
                next += self.step;
                if previous.as_ref() != Some(&text) {
                    previous = Some(text.clone());
                    return Some(Ok(text));
                }
            }
            None
        }))
    }

    pub(super) fn location(&self, text: &str) -> Result<String, Error> {
        if !self.as_date {
            return Ok(text.to_string());
        }
        let value = text.parse::<NaiveDate>().map_err(|_| invalid())?;
        Ok(self.format.render(value.and_time(chrono::NaiveTime::MIN)))
    }
}
