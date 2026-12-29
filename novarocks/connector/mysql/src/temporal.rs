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

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Utc};

use crate::{ColumnType, Failure, Value};

/// MySQL fixed offsets have minute precision. The server validates the range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionOffset(pub i16);

impl SessionOffset {
    pub(crate) fn sql(self) -> String {
        let minutes = self.0.unsigned_abs();
        let sign = if self.0 < 0 { '-' } else { '+' };
        format!(
            "SET SESSION time_zone = '{sign}{:02}:{:02}'",
            minutes / 60,
            minutes % 60
        )
    }

    pub fn decode(self, source: ColumnType, value: &Value) -> Result<Temporal, Failure> {
        let &Value::Date(y, m, d, h, min, s, us) = value else {
            return Err(Failure::InvalidTime);
        };
        if !matches!(
            source,
            ColumnType::MYSQL_TYPE_TIMESTAMP | ColumnType::MYSQL_TYPE_DATETIME
        ) {
            return Err(Failure::InvalidTime);
        }
        if y == 0 && m == 0 && d == 0 {
            return Ok(Temporal::ZeroDate);
        }
        let local = NaiveDate::from_ymd_opt(y.into(), m.into(), d.into())
            .and_then(|day| day.and_hms_micro_opt(h.into(), min.into(), s.into(), us))
            .ok_or(Failure::InvalidTime)?;
        if source == ColumnType::MYSQL_TYPE_DATETIME {
            return Ok(Temporal::Calendar(local));
        }
        FixedOffset::east_opt(i32::from(self.0) * 60)
            .and_then(|tz| tz.from_local_datetime(&local).single())
            .map(|time| Temporal::Instant(time.to_utc()))
            .ok_or(Failure::InvalidTime)
    }
}

/// Preserve zero dates until the selected read mapping handles them.
#[derive(Debug, PartialEq, Eq)]
pub enum Temporal {
    Calendar(NaiveDateTime),
    Instant(DateTime<Utc>),
    ZeroDate,
}
