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

use super::*;
use novarocks_scalar_types::{StatementStartUtc, TemporalLocale, TimeZoneKey};
use novarocks_sql_parser::SYNTHETIC;

fn time(zone: &str) -> StatementTimeEnvironment {
    StatementTimeEnvironment {
        zone: TimeZoneKey::parse(zone).unwrap(),
        start: StatementStartUtc::try_new(1_800_000_000, 0).unwrap(),
        locale: TemporalLocale::English,
    }
}

#[test]
fn resolves_local_times_in_the_statement_zone_and_preserves_instants() {
    let wall = |micros| TemporalValue::Timestamp(TemporalMicros::whole_micros(micros));
    let utc = time("UTC");
    let shanghai = time("Asia/Shanghai");
    let zoned = TemporalValue::TimestampWithTimeZone {
        instant: TemporalMicros::whole_micros(0),
        zone: TimeZoneKey::UTC,
    };
    for date in [false, true] {
        assert_eq!(timestamp_millis(wall(0), utc, date, SYNTHETIC).unwrap(), 0);
        assert_eq!(
            timestamp_millis(wall(0), shanghai, date, SYNTHETIC).unwrap(),
            -28_800_000
        );
    }
    for t in [utc, shanghai] {
        assert_eq!(timestamp_millis(zoned, t, false, SYNTHETIC).unwrap(), 0);
    }
    assert_eq!(
        timestamp_millis(wall(-1), utc, false, SYNTHETIC).unwrap(),
        -1
    );
    assert_eq!(
        timestamp_millis(
            wall(1_710_037_800_000_000),
            time("America/New_York"),
            false,
            SYNTHETIC
        )
        .unwrap(),
        1_710_055_800_000
    );
    assert_eq!(
        timestamp_millis(
            wall(1_729_996_200_000_000),
            time("Europe/Berlin"),
            false,
            SYNTHETIC
        )
        .unwrap(),
        1_729_989_000_000
    );
}

#[test]
fn cutoff_rounds_up_to_nanos_before_flooring_to_millis() {
    let mut t = time("UTC");
    t.start = StatementStartUtc::try_new(0, 2).unwrap();
    let select = |picos| {
        timestamp_millis(
            TemporalValue::Timestamp(TemporalMicros::from_picos(picos).unwrap()),
            t,
            false,
            SYNTHETIC,
        )
    };
    assert_eq!(select(-1).unwrap(), -1);
    assert_eq!(select(1000).unwrap(), 0);
    for picos in [1001, 2000, 2001] {
        assert_eq!(
            select(picos).unwrap_err().kind(),
            crate::analyze_error::AnalyzeErrorKind::InvalidArgument
        );
    }
}

#[test]
fn historical_millisecond_selector_floors_negative_instants() {
    for (us, expected) in [(-1001, -2), (-1000, -1), (-999, -1), (999, 0), (1000, 1)] {
        assert_eq!(
            timestamp_millis(
                TemporalValue::Timestamp(TemporalMicros::whole_micros(us)),
                time("UTC"),
                false,
                SYNTHETIC
            )
            .unwrap(),
            expected
        );
    }
}
