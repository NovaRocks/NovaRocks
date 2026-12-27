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

use super::{Error, session_zone, zoned};
use novarocks_functions::{
    FunctionBindingRequest, KernelFailure, ScalarCallContract,
    authoring::{
        PureCompileControl,
        row::{BorrowedText, Date, RowFailure, RowFunction, RowResult, RowWork, Temporal},
    },
    temporal_value::gregorian_epoch_day,
    temporal_zone_rules::{JdkGapPolicy, jdk_local_to_utc, joda_local_to_utc_strict},
};
use novarocks_scalar_types::{
    PICOS_PER_DAY, PICOS_PER_SECOND, TemporalMicros, TemporalValue, TimeZoneKey,
};

pub(super) struct IsoDate;

impl RowFunction for IsoDate {
    type Inputs = BorrowedText;
    type Output = Date;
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
        text: Option<&'batch str>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<i32>, RowFailure> {
        let Some(text) = text else {
            return Ok(RowResult::Null);
        };
        work.opaque(|| {
            let mut input = Input(text);
            let day = input.joda_date()?;
            input.finish()?;
            i32::try_from(day).map_err(|_| Error::DateOverflow)
        })?
        .map(RowResult::Value)
        .map_err(RowFailure::data)
    }
}

pub(super) enum TimestampParser {
    Millis,
    Nanos,
}

impl RowFunction for TimestampParser {
    type Inputs = BorrowedText;
    type Output = Temporal;
    type State = TimeZoneKey;

    fn prepare(
        &self,
        contract: &ScalarCallContract,
        _: FunctionBindingRequest<'_>,
        _: &dyn PureCompileControl,
    ) -> Result<Self::State, KernelFailure> {
        session_zone(contract)
    }

    fn evaluate<'batch, 'row, 'control: 'row>(
        &self,
        zone: &Self::State,
        text: Option<&'batch str>,
        _: &mut (),
        work: &'row RowWork<'control>,
    ) -> Result<RowResult<TemporalValue>, RowFailure> {
        let Some(text) = text else {
            return Ok(RowResult::Null);
        };
        work.opaque(|| match self {
            Self::Millis => Input(text).joda_timestamp(*zone),
            Self::Nanos => Input(text).jdk_timestamp(*zone),
        })?
        .map(RowResult::Value)
        .map_err(RowFailure::data)
    }
}

fn date(year: i64, month: i64, day: i64) -> Result<i64, Error> {
    gregorian_epoch_day(year, month, day).map_err(|_| Error::Invalid)
}

fn first_week(year: i64) -> Result<i64, Error> {
    let jan4 = date(year, 1, 4)?;
    // ISO week one contains Jan 4. Epoch day zero was a Thursday.
    Ok(jan4 - (jan4 + 3).rem_euclid(7))
}

fn offset_key(seconds: i64) -> Result<TimeZoneKey, Error> {
    if seconds % 60 != 0 {
        return Err(Error::UnsupportedZone);
    }
    TimeZoneKey::from_offset_minutes((seconds / 60) as i16).ok_or(Error::UnsupportedZone)
}

// The metered text is borrowed throughout. All numeric fields consume a
// bounded number of ASCII bytes, without slicing inside a multibyte character.
struct Input<'a>(&'a str);

impl Input<'_> {
    fn take(&mut self, ch: char) -> bool {
        if let Some(rest) = self.0.strip_prefix(ch) {
            self.0 = rest;
            true
        } else {
            false
        }
    }

    fn require(&mut self, ch: char) -> Result<(), Error> {
        self.take(ch).then_some(()).ok_or(Error::Invalid)
    }

    fn finish(self) -> Result<(), Error> {
        self.0.is_empty().then_some(()).ok_or(Error::Invalid)
    }

    fn starts_number(&self) -> bool {
        self.0.as_bytes().first().is_some_and(u8::is_ascii_digit)
    }

    fn digits(&mut self, min: usize, max: usize) -> Result<(i64, usize), Error> {
        let mut n = 0;
        let mut len = 0;
        for byte in self.0.bytes().take(max).take_while(u8::is_ascii_digit) {
            n = n * 10 + i64::from(byte - b'0');
            len += 1;
        }
        if len < min {
            return Err(Error::Invalid);
        }
        self.0 = &self.0[len..];
        Ok((n, len))
    }

    fn field(&mut self, min: usize, max_value: i64) -> Result<i64, Error> {
        let n = self.digits(min, 2)?.0;
        (n <= max_value).then_some(n).ok_or(Error::Invalid)
    }

    fn sign(&mut self) -> Option<i64> {
        if self.take('-') {
            Some(-1)
        } else if self.take('+') {
            Some(1)
        } else {
            None
        }
    }

    // Joda dateElementParser accepts reduced precision, ISO week dates
    // and ordinal days. A one- or two-digit suffix is a month.
    fn joda_date(&mut self) -> Result<i64, Error> {
        let year = self.sign().unwrap_or(1) * self.digits(1, 9)?.0;
        // Joda's Gregorian year field accepts the two partial years at
        // the ends of its signed millisecond range. Validate syntax and
        // calendar fields before applying the SQL Date32 limit (ADR-0332).
        if !(-292_275_055..=292_278_994).contains(&year) {
            return Err(Error::Invalid);
        }
        if !self.take('-') {
            return date(year, 1, 1);
        }
        if self.take('W') || self.take('w') {
            let week = self.field(1, 53)?;
            let day = if self.take('-') {
                self.digits(1, 1)?.0
            } else {
                1
            };
            let start = first_week(year)? + (week - 1) * 7;
            if week == 0 || !(1..=7).contains(&day) || start >= first_week(year + 1)? {
                return Err(Error::Invalid);
            }
            return Ok(start + day - 1);
        }
        let (part, len) = self.digits(1, 3)?;
        if len == 3 {
            let ordinal = date(year, 1, 1)? + part - 1;
            if part == 0 || ordinal > date(year, 12, 31)? {
                return Err(Error::Invalid);
            }
            return Ok(ordinal);
        }
        let day = if self.take('-') {
            self.field(1, 31)?
        } else {
            1
        };
        date(year, part, day)
    }

    fn joda_clock(&mut self) -> Result<i64, Error> {
        let mut unit = 3_600_000;
        let mut millis = self.field(1, 23)? * unit;
        while unit > 1000 && self.take(':') {
            unit /= 60;
            millis += self.field(1, 59)? * unit;
        }
        if self.take('.') || self.take(',') {
            // Fractions apply to the last field and truncate to milliseconds.
            let (digits, len) = self.digits(1, 9)?;
            millis += digits * unit / 10_i64.pow(len as u32);
        }
        Ok(millis)
    }

    fn joda_offset(&mut self) -> Result<Option<i64>, Error> {
        if self.take('Z') || self.take('z') {
            return Ok(Some(0));
        }
        let Some(sign) = self.sign() else {
            return Ok(None);
        };
        let mut millis = self.field(2, 23)? * 3_600_000;
        let colon = self.take(':');
        if colon || self.starts_number() {
            millis += self.field(2, 59)? * 60_000;
            if (colon && self.take(':')) || (!colon && self.starts_number()) {
                millis += self.field(2, 59)? * 1000;
                if (colon && (self.take('.') || self.take(','))) || (!colon && self.starts_number())
                {
                    let (digits, len) = self.digits(1, 3)?;
                    millis += digits * 10_i64.pow(3 - len as u32);
                }
            }
        }
        Ok(Some(millis * sign))
    }

    fn joda_timestamp(mut self, session: TimeZoneKey) -> Result<TemporalValue, Error> {
        let time_only = self.0.starts_with(['T', 't']);
        let day = if time_only { 0 } else { self.joda_date()? };
        let (millis, offset) = if self.take('T') || self.take('t') {
            let millis = if time_only || self.starts_number() {
                self.joda_clock()?
            } else {
                0
            };
            (millis, self.joda_offset()?)
        } else {
            (0, None)
        };
        self.finish()?;
        let local =
            i128::from(day) * i128::from(PICOS_PER_DAY) + i128::from(millis) * 1_000_000_000;
        let (instant, zone) = if let Some(offset) = offset {
            if offset % 1000 != 0 {
                return Err(Error::UnsupportedZone);
            }
            let zone = offset_key(offset / 1000)?;
            let instant = TemporalMicros::from_picos(local - i128::from(offset) * 1_000_000_000)
                .ok_or(Error::Invalid)?;
            (instant, zone)
        } else {
            let local = TemporalMicros::from_picos(local).ok_or(Error::Invalid)?;
            let instant = joda_local_to_utc_strict(session, local).map_err(|_| Error::Invalid)?;
            (instant, session)
        };
        zoned(instant, zone, Error::Invalid)
    }

    fn jdk_date(&mut self) -> Result<i64, Error> {
        let sign = self.sign();
        let (year, len) = self.digits(4, 10)?;
        if match sign {
            None => len != 4,
            Some(1) => len == 4,
            _ => year == 0,
        } {
            return Err(Error::Invalid);
        }
        self.require('-')?;
        let month = self.field(2, 12)?;
        self.require('-')?;
        date(year * sign.unwrap_or(1), month, self.field(2, 31)?)
    }

    fn jdk_clock(&mut self) -> Result<i64, Error> {
        let hour = self.field(2, 23)?;
        self.require(':')?;
        let minute = self.field(2, 59)?;
        let mut nanos = (hour * 60 + minute) * 60_000_000_000;
        if self.take(':') {
            nanos += self.field(2, 59)? * 1_000_000_000;
            if self.take('.') {
                let (digits, len) = self.digits(0, 9)?;
                nanos += digits * 10_i64.pow(9 - len as u32);
            }
        }
        Ok(nanos)
    }

    fn jdk_offset(&mut self) -> Result<Option<i64>, Error> {
        if self.take('Z') || self.take('z') {
            return Ok(Some(0));
        }
        let Some(sign) = self.sign() else {
            return Ok(None);
        };
        let hour = self.field(2, 18)?;
        self.require(':')?;
        let mut seconds = hour * 3600 + self.field(2, 59)? * 60;
        if self.take(':') {
            seconds += self.field(2, 59)?;
        }
        if seconds > 18 * 3600 {
            return Err(Error::Invalid);
        }
        Ok(Some(seconds * sign))
    }

    fn jdk_region(name: &str) -> Result<TimeZoneKey, Error> {
        // The key parser also accepts non-ISO session spellings such as
        // +0530. Validate bracketed offsets using the formatter grammar first.
        for prefix in ["UTC", "GMT", "UT", ""] {
            if let Some(suffix) = name.strip_prefix(prefix)
                && suffix.starts_with(['+', '-'])
            {
                let mut input = Input(suffix);
                let seconds = input.jdk_offset()?.ok_or(Error::Invalid)?;
                input.finish()?;
                let key = offset_key(seconds)?;
                return Ok(TimeZoneKey::parse(name).unwrap_or(key));
            }
        }
        if name.starts_with("Etc/") {
            // Of the legacy Etc/ forms, only Etc/GMT has signed IANA IDs.
            for prefix in ["Etc/GMT", "Etc/UTC", "Etc/UT"] {
                if let Some(suffix) = name.strip_prefix(prefix)
                    && suffix.starts_with(['+', '-'])
                {
                    let mut input = Input(suffix);
                    let sign = input.sign().ok_or(Error::Invalid)?;
                    let (hour, len) = input.digits(1, 2)?;
                    input.finish()?;
                    if prefix != "Etc/GMT"
                        || (len == 2 && hour < 10)
                        || !(-14..=12).contains(&(sign * hour))
                    {
                        return Err(Error::Invalid);
                    }
                }
            }
        }
        TimeZoneKey::parse(name).ok_or(Error::Invalid)
    }

    fn jdk_timestamp(mut self, session: TimeZoneKey) -> Result<TemporalValue, Error> {
        let day = self.jdk_date()?;
        if !self.take('T') && !self.take('t') {
            return Err(Error::Invalid);
        }
        let nanos = self.jdk_clock()?;
        let offset = self.jdk_offset()?;
        let local = i128::from(day) * i128::from(PICOS_PER_DAY) + i128::from(nanos) * 1000;
        let (instant, zone) = if let Some(seconds) = offset {
            // An explicit offset fixes the instant, even if the bracketed zone
            // disagrees or the local time lies in a daylight-saving overlap.
            // ISO_DATE_TIME nests its optional region inside the offset.
            let zone = if self.take('[') {
                let name = self.0.strip_suffix(']').ok_or(Error::Invalid)?;
                Self::jdk_region(name)?
            } else {
                self.finish()?;
                offset_key(seconds)?
            };
            let instant = TemporalMicros::from_picos(
                local - i128::from(seconds) * i128::from(PICOS_PER_SECOND),
            )
            .ok_or(Error::OutsideCarrier)?;
            (instant, zone)
        } else {
            self.finish()?;
            let local = TemporalMicros::from_picos(local).ok_or(Error::OutsideCarrier)?;
            let instant = jdk_local_to_utc(session, local, JdkGapPolicy::Advance)
                .map_err(|_| Error::OutsideCarrier)?;
            (instant, session)
        };
        zoned(instant, zone, Error::OutsideCarrier)
    }
}
