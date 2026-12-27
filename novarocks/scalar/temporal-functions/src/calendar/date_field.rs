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

use novarocks_scalar_types::{
    IntervalField, IntervalQualifier, PICOS_PER_DAY, PICOS_PER_MINUTE, PICOS_PER_SECOND,
    TemporalValue, TimeZoneKey,
};

use novarocks_functions::date_shift::ShiftError;
use novarocks_functions::{
    datetime_value::{date32_to_gregorian, gregorian_epoch_day_from_valid_parts},
    temporal_arithmetic::Value,
    temporal_zone_rules::{TemporalZoneSource, offset_seconds, utc_to_local},
};

const PICOS_PER_MILLISECOND: i64 = PICOS_PER_SECOND / 1000;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Field {
    Year,
    Quarter,
    Month,
    Day,
    DayOfWeek,
    DayOfYear,
    Week,
    YearOfWeek,
    Hour,
    Minute,
    Second,
    Millisecond,
    TimeZoneHour,
    TimeZoneMinute,
}

fn offset_minutes(value: Value) -> Result<i64, ShiftError> {
    match value {
        Value::Temporal(TemporalValue::TimeWithTimeZone { offset_minutes, .. }) => {
            Ok(i64::from(offset_minutes))
        }
        Value::Temporal(TemporalValue::TimestampWithTimeZone { instant, zone }) => {
            let seconds = offset_seconds(zone, TemporalZoneSource::Joda, instant.floor_millis())
                .map_err(|_| ShiftError::Arithmetic)?;
            Ok(i64::from(seconds) / 60)
        }
        _ => Err(ShiftError::ForeignValue),
    }
}

fn millisecond(value: Value) -> Result<i64, ShiftError> {
    use TemporalValue as T;
    let millis = match value {
        Value::Temporal(T::Time(picos) | T::TimeWithTimeZone { picos, .. }) => {
            picos / PICOS_PER_MILLISECOND
        }
        Value::Temporal(T::Timestamp(instant) | T::TimestampWithTimeZone { instant, .. }) => {
            instant.floor_millis()
        }
        _ => return Err(ShiftError::ForeignValue),
    };
    Ok(millis.rem_euclid(1000))
}

impl Field {
    pub(super) fn evaluate(self, value: Value) -> Result<i64, ShiftError> {
        // These fields need the instant or the stored offset, never a local date.
        match self {
            Self::TimeZoneHour => return Ok(offset_minutes(value)? / 60),
            Self::TimeZoneMinute => return Ok(offset_minutes(value)? % 60),
            Self::Millisecond => return millisecond(value),
            _ => {}
        }
        let parts = Parts::from_value(value)?;
        match self {
            Self::Hour => return Ok(parts.seconds_of_day / 3600),
            Self::Minute => return Ok(parts.seconds_of_day / 60 % 60),
            Self::Second => return Ok(parts.seconds_of_day % 60),
            _ => {}
        }
        let (year, month, day) = date32_to_gregorian(parts.days);
        let days = i64::from(parts.days);
        let year = i64::from(year);
        Ok(match self {
            Self::Year => year,
            Self::Quarter => i64::from((month - 1) / 3 + 1),
            Self::Month => i64::from(month),
            Self::Day => i64::from(day),
            Self::DayOfWeek => (days + 3).rem_euclid(7) + 1,
            Self::DayOfYear => days - gregorian_epoch_day_from_valid_parts(year, 1, 1) + 1,
            Self::Week => {
                let (_, start) = iso_week_year(days, year);
                (days - start) / 7 + 1
            }
            Self::YearOfWeek => iso_week_year(days, year).0,
            _ => return Err(ShiftError::ForeignValue),
        })
    }
}

#[derive(Clone, Copy, Debug)]
pub(super) struct IntervalExtraction {
    divisor: i64,
    modulus: Option<i64>,
}

impl IntervalExtraction {
    pub(super) fn new(field: Field, qualifier: IntervalQualifier) -> Result<Self, ShiftError> {
        const MONTHS_PER_YEAR: i64 = 12;
        const PICOS_PER_HOUR: i64 = 60 * PICOS_PER_MINUTE;
        let (field, divisor, parent) = match (qualifier.is_year_month(), field) {
            (true, Field::Year) => (IntervalField::Year, MONTHS_PER_YEAR, None),
            (true, Field::Month) => (IntervalField::Month, 1, Some(MONTHS_PER_YEAR)),
            (false, Field::Day) => (IntervalField::Day, PICOS_PER_DAY, None),
            (false, Field::Hour) => (IntervalField::Hour, PICOS_PER_HOUR, Some(PICOS_PER_DAY)),
            (false, Field::Minute) => (
                IntervalField::Minute,
                PICOS_PER_MINUTE,
                Some(PICOS_PER_HOUR),
            ),
            // Even an interval led by SECOND has a signed subsecond component.
            (false, Field::Millisecond) => {
                return Ok(Self {
                    divisor: PICOS_PER_MILLISECOND,
                    modulus: Some(PICOS_PER_SECOND),
                });
            }
            (false, Field::Second) => (
                IntervalField::Second,
                PICOS_PER_SECOND,
                Some(PICOS_PER_MINUTE),
            ),
            _ => return Err(ShiftError::ForeignValue),
        };
        Ok(Self {
            divisor,
            modulus: parent.filter(|_| field != qualifier.start()),
        })
    }

    pub(super) fn evaluate(self, value: Value) -> Result<i64, ShiftError> {
        let total = match value {
            Value::Temporal(TemporalValue::IntervalYearMonth(months)) => i128::from(months),
            Value::Temporal(TemporalValue::IntervalDayTime(value)) => value.as_picos(),
            _ => return Err(ShiftError::ForeignValue),
        };
        let component = self
            .modulus
            .map_or(total, |parent| total % i128::from(parent));
        i64::try_from(component / i128::from(self.divisor)).map_err(|_| ShiftError::Arithmetic)
    }
}

pub(super) fn iso_week_year(days: i64, gregorian_year: i64) -> (i64, i64) {
    let week_one = |year| {
        let jan4 = gregorian_epoch_day_from_valid_parts(year, 1, 4);
        jan4 - (jan4 + 3).rem_euclid(7)
    };
    let start = week_one(gregorian_year);
    if days < start {
        (gregorian_year - 1, week_one(gregorian_year - 1))
    } else {
        let next = week_one(gregorian_year + 1);
        if days >= next {
            (gregorian_year + 1, next)
        } else {
            (gregorian_year, start)
        }
    }
}

struct Parts {
    days: i32,
    seconds_of_day: i64,
}

impl Parts {
    fn from_value(value: Value) -> Result<Self, ShiftError> {
        use TemporalValue as T;
        match value {
            Value::Date(days) => Ok(Self {
                days,
                seconds_of_day: 0,
            }),
            Value::Temporal(T::Time(picos) | T::TimeWithTimeZone { picos, .. }) => {
                Self::local(i128::from(picos))
            }
            Value::Temporal(T::Timestamp(stamp)) => Self::local(stamp.as_picos()),
            Value::Temporal(T::TimestampWithTimeZone { instant, zone }) => {
                Self::zoned(instant, zone)
            }
            _ => Err(ShiftError::ForeignValue),
        }
    }

    fn zoned(
        instant: novarocks_scalar_types::TemporalMicros,
        zone: TimeZoneKey,
    ) -> Result<Self, ShiftError> {
        let local = utc_to_local(zone, TemporalZoneSource::Joda, instant)
            .map_err(|_| ShiftError::Arithmetic)?;
        Self::local(local.as_picos())
    }

    fn local(picos: i128) -> Result<Self, ShiftError> {
        let days = picos.div_euclid(i128::from(PICOS_PER_DAY));
        let seconds = picos.rem_euclid(i128::from(PICOS_PER_DAY)) / i128::from(PICOS_PER_SECOND);
        Ok(Self {
            days: i32::try_from(days).map_err(|_| ShiftError::Arithmetic)?,
            seconds_of_day: seconds as i64,
        })
    }
}
