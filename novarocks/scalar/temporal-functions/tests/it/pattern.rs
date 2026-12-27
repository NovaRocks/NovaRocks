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
use novarocks_functions::authoring::row::kernel_reason::{
    INVALID_FUNCTION_ARGUMENT, TEMPORAL_INTERNAL, UNSUPPORTED_TEMPORAL,
};
use novarocks_scalar_types::{
    SemanticParameterRef as Ref, SemanticParameterValue as Param, SemanticParameters,
    StatementStartUtc, TemporalLocale as Language,
};
use std::borrow::Cow;

type Column = (FunctionValueType, ArrayRef);

fn check(
    name: &str,
    locale: Language,
    year: i64,
    (ty, input): Column,
    patterns: Vec<Option<&str>>,
    (result, expected): Column,
    rows: &[ExpectedRow<'_>],
) {
    let catalog = installed();
    let arguments = args(&[ty, text(100, DataType::Utf8)]);
    let mut call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
    let mut values = vec![(Ref::STATEMENT_LOCALE.id, Param::Locale(locale))];
    if name == "parse_datetime" {
        call.environment = &[
            Ref::STATEMENT_START,
            Ref::STATEMENT_TIME_ZONE,
            Ref::STATEMENT_LOCALE,
        ];
        // At the UTC new year New York still observes the preceding date.
        let start = StatementStartUtc::try_new(i64::from(day(year, 1, 1)) * 86400, 0).unwrap();
        values.push((Ref::STATEMENT_START.id, Param::StatementStartUtc(start)));
        values.push((
            Ref::STATEMENT_TIME_ZONE.id,
            Param::TimeZone(TimeZoneKey::parse("America/New_York").unwrap()),
        ));
    } else {
        call.environment = &[Ref::STATEMENT_LOCALE];
    }
    call.parameters = Cow::Owned(SemanticParameters::try_new(values).unwrap());
    let patterns = strings(&DataType::Utf8, patterns);
    let runtime = [
        EvaluatedArgument::Column(&input),
        EvaluatedArgument::Column(&patterns),
    ];
    verify(ScalarCase::new(
        call,
        rows.len(),
        &runtime,
        &result,
        Some(&expected),
        rows,
    ));
}

fn stamps<const N: usize>(kind: T, values: [Option<V>; N]) -> Column {
    (temporal_type(kind), temporal_array(values, kind))
}

fn output(values: Vec<Option<&str>>) -> Column {
    (
        FunctionValueType::new(DataType::Utf8View, true),
        strings(&DataType::Utf8View, values),
    )
}

fn input(values: Vec<Option<&str>>) -> Column {
    (
        text(100, DataType::Utf8View),
        strings(&DataType::Utf8View, values),
    )
}

fn zoned(zone: &str, y: i64, m: i64, d: i64, seconds: i64) -> Option<V> {
    Some(V::TimestampWithTimeZone {
        instant: instant(y, m, d, seconds, P::DEFAULT),
        zone: TimeZoneKey::parse(zone).unwrap(),
    })
}

fn bad() -> ExpectedRow<'static> {
    error(INVALID_FUNCTION_ARGUMENT, "Invalid date pattern or input")
}

const ZONED: T = T::TimestampWithTimeZone(P::DEFAULT);

#[test]
fn parse_year_window_uses_original_statement_and_iso_week_year() {
    for (year, expected, week_start) in [
        (2026, 1946, (1945, 12, 31)),
        (2027, 2046, (1945, 12, 31)),
        (2028, 2046, (2046, 1, 1)),
    ] {
        check(
            "parse_datetime",
            Language::English,
            year,
            input(vec![
                Some("46-05-03"),
                Some("46-01-1 UTC"),
                Some("460503"),
                Some("2046-05-03"),
                None,
            ]),
            vec![
                Some("yy-MM-dd"),
                Some("xx-ww-e ZZZ"),
                Some("yyMMdd"),
                Some("yy-MM-dd"),
                Some("yyyy"),
            ],
            stamps(
                ZONED,
                [
                    zoned("America/New_York", expected, 5, 3, 4 * 3600),
                    zoned("UTC", week_start.0, week_start.1, week_start.2, 0),
                    zoned("America/New_York", expected, 5, 3, 4 * 3600),
                    zoned("America/New_York", 2046, 5, 3, 4 * 3600),
                    None,
                ],
            ),
            &[Value, Value, Value, Value, SqlNull],
        );
    }
}

#[test]
fn textual_fields_are_localized_in_both_directions() {
    let stamp = Some(V::Timestamp(instant(2024, 2, 1, 15 * 3600, P::DEFAULT)));
    for (language, summary, month) in [
        (
            Language::English,
            "Feb February Thu Thursday PM AD",
            "01 FEBRUARY 2024",
        ),
        (
            Language::Chinese,
            "2月 二月 周四 星期四 下午 公元",
            "01 二月 2024",
        ),
        (
            Language::French,
            "févr. février jeu. jeudi PM ap. J.-C.",
            "01 FÉVR. 2024",
        ),
    ] {
        check(
            "format_datetime",
            language,
            2026,
            stamps(T::Timestamp(P::DEFAULT), [stamp; 5]),
            vec![
                Some("MMM MMMM E EEEE a G"),
                Some("yyyy 'zZ''z'"),
                Some("yyyy Z"),
                Some("yyyy q"),
                None,
            ],
            output(vec![Some(summary), Some("2024 zZ'z"), None, None, None]),
            &[Value, Value, bad(), bad(), SqlNull],
        );
        check(
            "parse_datetime",
            language,
            2026,
            input(vec![Some(month), Some("01 FeB 2024"), None]),
            vec![Some("dd MMM yyyy"); 3],
            stamps(
                ZONED,
                [zoned("America/New_York", 2024, 2, 1, 5 * 3600), None, None],
            ),
            &[Value, bad(), SqlNull],
        );
    }
}

#[test]
fn zone_fields_keep_region_offset_and_parser_failures_distinct() {
    check(
        "parse_datetime",
        Language::English,
        2026,
        input(vec![
            Some("UTC"),
            Some("2024 UTC"),
            Some("PST"),
            Some("2024-01-01 +15:00"),
            Some("2024-03-10 02:30"),
            Some("2024-03-10 02:30 America/New_York -0500"),
            Some("2001 US/Eastern"),
        ]),
        vec![
            Some("zzzz"),
            Some("yyyy zzzz"),
            Some("zzz"),
            Some("yyyy-MM-dd ZZ"),
            Some("yyyy-MM-dd HH:mm"),
            Some("yyyy-MM-dd HH:mm ZZZ Z"),
            Some("yyyy ZZZ"),
        ],
        stamps(
            ZONED,
            [
                zoned("UTC", 1970, 1, 1, 0),
                None,
                zoned("America/Los_Angeles", 1970, 1, 1, 8 * 3600),
                None,
                None,
                zoned("-05:00", 2024, 3, 10, 7 * 3600 + 1800),
                zoned("America/New_York", 2001, 1, 1, 5 * 3600),
            ],
        ),
        &[
            Value,
            error(TEMPORAL_INTERNAL, "Parsing not supported"),
            Value,
            error(UNSUPPORTED_TEMPORAL, "Time zone not supported"),
            bad(),
            Value,
            Value,
        ],
    );
}

#[test]
fn zone_labels_use_the_rounded_instant_and_the_value_zone() {
    let before = instant(2024, 3, 31, 3600, P::DEFAULT).micros();
    let carry = Some(V::TimestampWithTimeZone {
        instant: TemporalMicros::whole_micros(before - 500),
        zone: TimeZoneKey::parse("Europe/Paris").unwrap(),
    });
    check(
        "format_datetime",
        Language::Chinese,
        2026,
        stamps(
            T::TimestampWithTimeZone(P::MICROSECONDS),
            [
                zoned("Europe/Paris", 2024, 2, 1, 0),
                carry,
                zoned("-00:30", 2024, 1, 1, 0),
            ],
        ),
        vec![Some("HH z zzzz Z ZZ ZZZ"); 3],
        output(vec![
            Some("01 CET 中欧标准时间 +0100 +01:00 Europe/Paris"),
            Some("03 CEST 中欧夏令时间 +0200 +02:00 Europe/Paris"),
            Some("23 -00:30 -00:30 -0030 -00:30 -00:30"),
        ]),
        &[Value, Value, Value],
    );
}

#[test]
fn unsupported_language_is_a_separate_reason() {
    check(
        "format_datetime",
        Language::Unsupported,
        2026,
        stamps(ZONED, [zoned("UTC", 2024, 1, 1, 0), None]),
        vec![Some("MMMM"); 2],
        output(vec![None, None]),
        &[
            error(
                UNSUPPORTED_TEMPORAL,
                "Language is not supported for date/time patterns",
            ),
            SqlNull,
        ],
    );
}

#[test]
fn ordered_duplicate_years_and_truncated_fraction_match_joda() {
    let expected = Some(V::TimestampWithTimeZone {
        instant: TemporalMicros::whole_micros(-1000),
        zone: TimeZoneKey::UTC,
    });
    check(
        "parse_datetime",
        Language::English,
        2026,
        input(vec![
            Some("2010 2020 UTC"),
            Some("2020 2010 UTC"),
            Some("1969-12-31 23:59:59.999999Z"),
            Some("BC 0015 UTC"),
            Some("2023-02-29"),
        ]),
        vec![
            Some("yyyy YYYY ZZZ"),
            Some("YYYY yyyy ZZZ"),
            Some("yyyy-MM-dd HH:mm:ss.SSSSSSZ"),
            Some("G YYYY ZZZ"),
            Some("yyyy-MM-dd"),
        ],
        stamps(
            ZONED,
            [
                zoned("UTC", 2020, 1, 1, 0),
                zoned("UTC", 2010, 1, 1, 0),
                expected,
                zoned("UTC", -14, 1, 1, 0),
                None,
            ],
        ),
        &[Value, Value, Value, Value, bad()],
    );
}

#[test]
fn historical_labels_and_submillisecond_carry_use_joda() {
    check(
        "format_datetime",
        Language::English,
        2026,
        stamps(
            ZONED,
            [
                zoned("Europe/Paris", 1900, 1, 1, 12 * 3600),
                zoned("US/Eastern", 2024, 1, 1, 0),
            ],
        ),
        vec![Some("z zzzz"), Some("ZZZ")],
        output(vec![
            Some("CET Central European Standard Time"),
            Some("America/New_York"),
        ]),
        &[Value, Value],
    );
    check(
        "format_datetime",
        Language::French,
        2026,
        stamps(
            T::Timestamp(P::PICOSECONDS),
            [
                Some(V::Timestamp(TemporalMicros::new(-500, 0).unwrap())),
                Some(V::Timestamp(TemporalMicros::new(-501, 999999).unwrap())),
            ],
        ),
        vec![Some("yyyy-MM-dd HH:mm:ss.SSSSSS"); 2],
        output(vec![
            Some("1970-01-01 00:00:00.000000"),
            Some("1969-12-31 23:59:59.999000"),
        ]),
        &[Value, Value],
    );
}
