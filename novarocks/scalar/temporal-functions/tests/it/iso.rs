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

use super::{cases::*, *};
use ExpectedRow::{SqlNull, Value};
use TemporalPrecision as P;
use TemporalType as T;
use TemporalValue as V;
use arrow_array::Decimal128Array;
use novarocks_functions::authoring::row::kernel_reason::{
    INVALID_ARGUMENTS, INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE, TEMPORAL_INTERNAL,
    UNSUPPORTED_TEMPORAL,
};
use novarocks_scalar_types::{
    SemanticParameterRef as Ref, SemanticParameterValue as Param, SemanticParameters,
};
use std::borrow::Cow;

type Column = (FunctionValueType, ArrayRef);

fn check(
    catalog: &PureEngineFunctionCatalog,
    name: &str,
    (ty, input): Column,
    zone: Option<TimeZoneKey>,
    (result, expected): Column,
    rows: &[ExpectedRow<'_>],
) {
    let arguments = argument(ty);
    let mut call = CallCase::scalar(name, catalog, CallBinding::User(name), &arguments);
    if let Some(zone) = zone {
        call.environment = &[Ref::STATEMENT_TIME_ZONE];
        call.parameters = Cow::Owned(
            SemanticParameters::try_new([(Ref::STATEMENT_TIME_ZONE.id, Param::TimeZone(zone))])
                .unwrap(),
        );
    }
    let runtime = [EvaluatedArgument::Column(&input)];
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &result, Some(&expected), rows);
    // The historical offset error is at index 1. Also execute the same
    // batch without selecting that row.
    if rows.len() == 4 {
        case.additional_selection = Some(&[0, 2, 3]);
    }
    verify(case);
}

fn chars(width: u32, values: Vec<Option<&str>>) -> Column {
    (
        text(width, DataType::Utf8View),
        strings(&DataType::Utf8View, values),
    )
}

fn dates(values: Vec<Option<i32>>) -> Column {
    (
        FunctionValueType::new(DataType::Date32, true),
        Arc::new(Date32Array::from(values)),
    )
}

fn stamps<const N: usize>(ty: T, values: [Option<V>; N]) -> Column {
    (temporal_type(ty), temporal_array(values, ty))
}

fn zoned(zone: TimeZoneKey, instant: TemporalMicros) -> Option<V> {
    Some(V::TimestampWithTimeZone { instant, zone })
}

fn bad() -> ExpectedRow<'static> {
    error(INVALID_FUNCTION_ARGUMENT, "Invalid ISO 8601 date or time")
}

fn unsupported() -> ExpectedRow<'static> {
    error(UNSUPPORTED_TEMPORAL, "Time zone is not supported")
}

#[test]
fn week_year_and_ordinal_date_validate_the_whole_input() {
    let catalog = installed();
    check(
        &catalog,
        "from_iso8601_date",
        chars(
            24,
            vec![
                Some("2020-W01-1"),
                Some("2021-W53-1"),
                Some("2024-060"),
                Some("2023-366"),
                Some("2024-02-29T00:00"),
                Some("2024-02"),
                Some("+6000000-01-01"),
                Some("+999999999-01-01"),
                None,
            ],
        ),
        None,
        dates(vec![
            Some(day(2019, 12, 30)),
            None,
            Some(day(2024, 2, 29)),
            None,
            None,
            Some(day(2024, 2, 1)),
            None,
            None,
            None,
        ]),
        &[
            Value,
            bad(),
            Value,
            bad(),
            bad(),
            Value,
            error(NUMERIC_OUT_OF_RANGE, "ISO date exceeds the DATE range"),
            bad(),
            SqlNull,
        ],
    );
    check(
        &catalog,
        "to_iso8601",
        dates(vec![Some(day(10000, 1, 1)), Some(day(-1, 12, 31)), None]),
        None,
        chars(16, vec![Some("10000-01-01"), Some("-0001-12-31"), None]),
        &[Value, Value, SqlNull],
    );
}

#[test]
fn millis_and_nanos_have_different_grammars_and_gap_rules() {
    let catalog = installed();
    let ny = TimeZoneKey::parse("America/New_York").unwrap();
    let paris = TimeZoneKey::parse("Europe/Paris").unwrap();
    let utc = TimeZoneKey::UTC;
    let gap = "2024-03-10T02:30:00";
    let long = "1970-01-01T00:00:00.123456789Z";
    let inputs = || {
        chars(
            64,
            vec![
                Some(gap),
                Some(long),
                Some("1970-001T00,5Z"),
                Some("1970-01-01"),
                Some("2024-10-27T02:30:00.123456789+01:00[Europe/Paris]"),
                Some("2020-01-01T04:00+15:00"),
                Some("2020-01-01T04:00+01:00:30"),
                Some("2024-10-27T02:30:00[Europe/Paris]"),
                None,
            ],
        )
    };
    check(
        &catalog,
        "from_iso8601_timestamp",
        inputs(),
        Some(ny),
        stamps(
            T::TimestampWithTimeZone(P::DEFAULT),
            [
                None,
                zoned(utc, TemporalMicros::whole_micros(123_000)),
                zoned(utc, TemporalMicros::whole_micros(1_800_000_000)),
                zoned(ny, TemporalMicros::whole_micros(18_000_000_000)),
                None,
                None,
                None,
                None,
                None,
            ],
        ),
        &[
            bad(),
            Value,
            Value,
            Value,
            bad(),
            unsupported(),
            unsupported(),
            bad(),
            SqlNull,
        ],
    );
    let overlap = instant(2024, 10, 27, 5400, P::NANOSECONDS).as_picos() + 123_456_789_000;
    check(
        &catalog,
        "from_iso8601_timestamp_nanos",
        inputs(),
        Some(ny),
        stamps(
            T::TimestampWithTimeZone(P::NANOSECONDS),
            [
                zoned(ny, instant(2024, 3, 10, 27_000, P::NANOSECONDS)),
                zoned(utc, TemporalMicros::new(123_456, 789_000).unwrap()),
                None,
                None,
                zoned(paris, TemporalMicros::from_picos(overlap).unwrap()),
                None,
                None,
                None,
                None,
            ],
        ),
        &[
            Value,
            Value,
            bad(),
            bad(),
            Value,
            unsupported(),
            unsupported(),
            bad(),
            SqlNull,
        ],
    );
}

#[test]
fn negative_epoch_and_decimal_half_ties_preserve_statement_zone() {
    let catalog = installed();
    let zone = TimeZoneKey::from_offset_minutes(-30).unwrap();
    let nanos = |n: i128| zoned(zone, TemporalMicros::from_picos(n * 1000).unwrap());
    let ty = T::TimestampWithTimeZone(P::NANOSECONDS);
    check(
        &catalog,
        "from_unixtime_nanos",
        (
            FunctionValueType::new(DataType::Int64, true),
            Arc::new(Int64Array::from(vec![Some(-1), Some(i64::MIN), None])),
        ),
        Some(zone),
        stamps(ty, [nanos(-1), nanos(i128::from(i64::MIN)), None]),
        &[Value, Value, SqlNull],
    );
    for precision in [18, 38] {
        let decimal = Decimal128Array::from(vec![
            Some(5),
            Some(-5),
            Some(-4),
            Some(-10_000_000_005),
            None,
        ])
        .with_precision_and_scale(precision, 1)
        .unwrap();
        check(
            &catalog,
            "from_unixtime_nanos",
            (
                FunctionValueType::new(DataType::Decimal128(precision, 1), true),
                Arc::new(decimal),
            ),
            Some(zone),
            stamps(
                ty,
                [nanos(1), nanos(-1), nanos(0), nanos(-1_000_000_001), None],
            ),
            &[Value, Value, Value, Value, SqlNull],
        );
    }
    let wrap = (1_i128 << 64) * 1_000_000_000;
    let decimal = Decimal128Array::from(vec![
        Some(wrap),
        Some(-wrap - 1),
        Some(i128::from(i64::MAX) * 1_000_000_000),
        Some((1_i128 << 51) * 1_000_000),
        None,
    ])
    .with_precision_and_scale(38, 0)
    .unwrap();
    check(
        &catalog,
        "from_unixtime_nanos",
        (
            FunctionValueType::new(DataType::Decimal128(38, 0), true),
            Arc::new(decimal),
        ),
        Some(zone),
        stamps(ty, [nanos(0), nanos(-1), None, None, None]),
        &[
            Value,
            Value,
            error(
                INVALID_FUNCTION_ARGUMENT,
                "Epoch seconds overflow during conversion to milliseconds",
            ),
            error(
                TEMPORAL_INTERNAL,
                "Milliseconds exceed the timestamp with time zone range",
            ),
            SqlNull,
        ],
    );
}

#[test]
fn output_width_and_fraction_follow_the_bound_precision() {
    let catalog = installed();
    let east = TimeZoneKey::from_offset_minutes(345).unwrap();
    for (p, fraction, width) in [
        (P::WHOLE_SECONDS, "", 22),
        (P::DEFAULT, ".123", 26),
        (P::NANOSECONDS, ".123456789", 32),
        (P::PICOSECONDS, ".123456789012", 35),
    ] {
        let step = i128::from(p.picosecond_step());
        let t = instant(10000, 1, 1, 0, P::DEFAULT).as_picos() + 123_456_789_012 / step * step;
        let t = TemporalMicros::from_picos(t).unwrap();
        let local = format!("+10000-01-01T00:00:00{fraction}");
        let utc = format!("{local}Z");
        let offset = format!("+10000-01-01T05:45:00{fraction}+05:45");
        check(
            &catalog,
            "to_iso8601",
            stamps(T::Timestamp(p), [Some(V::Timestamp(t)), None]),
            None,
            chars(width, vec![Some(&local), None]),
            &[Value, SqlNull],
        );
        check(
            &catalog,
            "to_iso8601",
            stamps(
                T::TimestampWithTimeZone(p),
                [zoned(east, t), zoned(TimeZoneKey::UTC, t), None],
            ),
            None,
            chars(width + 6, vec![Some(&offset), Some(&utc), None]),
            &[Value, Value, SqlNull],
        );
    }
}

#[test]
fn historical_offset_seconds_affect_only_the_selected_row() {
    let catalog = installed();
    let accra = TimeZoneKey::parse("Africa/Accra").unwrap();
    let t = instant(1900, 1, 1, 0, P::DEFAULT);
    let east = TimeZoneKey::from_offset_minutes(30).unwrap();
    check(
        &catalog,
        "to_iso8601",
        stamps(
            T::TimestampWithTimeZone(P::DEFAULT),
            [
                zoned(TimeZoneKey::UTC, t),
                zoned(accra, t),
                zoned(east, t),
                None,
            ],
        ),
        None,
        chars(
            32,
            vec![
                Some("1900-01-01T00:00:00.000Z"),
                None,
                Some("1900-01-01T00:30:00.000+00:30"),
                None,
            ],
        ),
        &[
            Value,
            error(
                INVALID_ARGUMENTS,
                "Timezone with non-zero seconds offset cannot be rendered as ISO8601",
            ),
            Value,
            SqlNull,
        ],
    );
}
