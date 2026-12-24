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
use arrow_array::FixedSizeBinaryArray;
use novarocks_functions::{
    ConstantPolicy, ConstantPool, FunctionBindingError, FunctionKind,
    authoring::row::kernel_reason::{
        INVALID_CAST_ARGUMENT, INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE,
    },
};
use novarocks_scalar_types::{CompilePhase, IntervalField, IntervalQualifier, PICOS_PER_DAY};

fn check_fields(qualifier: IntervalQualifier, input: &ArrayRef, expected: &[(&str, i64)]) {
    let catalog = installed();
    let ty = temporal_type(T::Interval(qualifier));
    let arguments = argument(ty.clone());
    let output = FunctionValueType::new(DataType::Int64, true);
    let runtime = [EvaluatedArgument::Column(input)];
    for &(name, magnitude) in expected {
        let middle = if qualifier.fractional_precision() == P::PICOSECONDS {
            None
        } else {
            Some(0)
        };
        let values: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(magnitude),
            middle,
            Some(-magnitude),
            None,
        ]));
        let rows = [
            Value,
            if middle.is_some() { Value } else { SqlNull },
            Value,
            SqlNull,
        ];
        let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
        let mut case = ScalarCase::new(call, 4, &runtime, &output, Some(&values), &rows);
        case.additional_selection = Some(&[0, 2, 3]);
        let report = verify(case);
        let selected = &report.pair.bound().selected;
        assert_eq!(
            selected.argument_types.as_ref(),
            &[FunctionArgumentType::Value(ty.clone())]
        );
        let family = if qualifier.is_year_month() {
            "ym"
        } else {
            "dt"
        };
        assert_eq!(
            selected.overload.as_str(),
            format!("builtin.scalar/{name}/(interval-{family}<q>)->i64")
        );
    }
}
#[test]
fn year_month_fields_keep_the_month_qualifier_and_sign() {
    use IntervalField::{Month, Year};
    let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(25), Some(0), Some(-25), None]));
    for (start, month) in [(Month, 25), (Year, 1)] {
        let qualifier =
            IntervalQualifier::new(start, Month, 9, TemporalPrecision::WHOLE_SECONDS).unwrap();
        check_fields(qualifier, &input, &[("year", 2), ("month", month)]);
    }
}

#[test]
fn compact_day_time_fields_derive_totals_and_components_from_the_start() {
    use IntervalField::{Day, Hour, Minute, Second};
    let day_to_second =
        IntervalQualifier::new(Day, Second, 9, TemporalPrecision::MICROSECONDS).unwrap();
    // 25 hours, 2 minutes and 3.5 seconds in the compact microsecond carrier.
    let micros = 90_123_500_000;
    let input: ArrayRef = Arc::new(Int64Array::from(vec![
        Some(micros),
        Some(0),
        Some(-micros),
        None,
    ]));
    check_fields(
        day_to_second,
        &input,
        &[
            ("day", 1),
            ("day_of_month", 1),
            ("hour", 1),
            ("minute", 2),
            ("second", 3),
            ("millisecond", 500),
        ],
    );

    for (start, micros, expected) in [
        (Hour, 129_600_000_000, &[("hour", 36), ("day", 1)][..]),
        (Minute, 90_000_000_000, &[("minute", 1500), ("hour", 1)][..]),
    ] {
        let input: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(micros),
            Some(0),
            Some(-micros),
            None,
        ]));
        let qualifier =
            IntervalQualifier::new(start, start, 9, TemporalPrecision::WHOLE_SECONDS).unwrap();
        check_fields(qualifier, &input, expected);
    }
}

#[test]
fn wide_second_truncates_toward_zero_at_the_day_boundary() {
    use IntervalField::{Day, Second};
    for (start, second) in [(Day, 59), (Second, 86_399)] {
        let qualifier =
            IntervalQualifier::new(start, Second, 9, TemporalPrecision::PICOSECONDS).unwrap();
        let temporal = TemporalType::Interval(qualifier);
        let before_boundary = i128::from(PICOS_PER_DAY) - 1;
        let carrier = |picos| {
            let value = TemporalValue::IntervalDayTime(TemporalMicros::from_picos(picos).unwrap());
            let TemporalCarrier::Wide(bytes) = value.to_carrier(temporal).unwrap() else {
                panic!("picosecond interval requires the wide carrier");
            };
            bytes
        };
        let input: ArrayRef = Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                [
                    Some(carrier(before_boundary)),
                    None,
                    Some(carrier(-before_boundary)),
                    None,
                ]
                .into_iter(),
                12,
            )
            .unwrap(),
        );
        check_fields(
            qualifier,
            &input,
            &[("second", second), ("millisecond", 999)],
        );
    }
}

#[test]
fn ordinary_candidates_bind_the_actual_direction_and_null_type() {
    let catalog = installed();
    let null = FunctionValueType::new(DataType::Null, true);
    let int = FunctionValueType::new(DataType::Int32, true);
    let bigint = FunctionValueType::new(DataType::Int64, true);
    let unit = text(3, DataType::Utf8);
    for name in ["date_add", "date_trunc"] {
        for (first, ambiguous) in [(&int, false), (&unit, true)] {
            let mut inputs = vec![first.clone()];
            if name == "date_add" {
                inputs.push(int.clone())
            }
            inputs.push(null.clone());
            let arguments = args(&inputs);
            let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
            let error = call.bind(&CompileRecorder::new(None)).unwrap_err();
            if ambiguous {
                assert!(matches!(
                    error,
                    FunctionBindingError::AmbiguousOverload { .. }
                ))
            } else {
                assert!(matches!(error, FunctionBindingError::NoMatchingOverload))
            }
        }
    }
    let millis = temporal_type(T::Timestamp(P::DEFAULT));
    let winner = replay(
        &catalog,
        "date_diff",
        &[unit.clone(), null.clone(), null.clone()],
        &[unit.clone(), millis.clone(), millis.clone()],
        false,
        &bigint,
    );
    assert_eq!(
        winner,
        "builtin.scalar/date_diff/(varchar(x),timestamp(p),timestamp(p))->i64"
    );
    for family in [
        T::Timestamp as fn(P) -> T,
        T::TimestampWithTimeZone,
        T::Time,
        T::TimeWithTimeZone,
    ] {
        let zero = temporal_type(family(P::WHOLE_SECONDS));
        let known = zero.with_nullable(false).unwrap();
        let ms = temporal_type(family(P::DEFAULT));
        for (left, right, first, last) in [
            (&known, &null, known.clone(), zero.clone()),
            (&null, &known, ms.clone(), ms.with_nullable(false).unwrap()),
            (&zero, &known, zero.clone(), known.clone()),
        ] {
            replay(
                &catalog,
                "date_diff",
                &[unit.clone(), left.clone(), right.clone()],
                &[unit.clone(), first, last],
                false,
                &bigint,
            );
        }
    }
    for name in ["hour", "minute", "second"] {
        let midnight = T::Timestamp(P::WHOLE_SECONDS);
        replay(
            &catalog,
            name,
            &[FunctionValueType::new(DataType::Date32, true)],
            &[temporal_type(midnight)],
            false,
            &bigint,
        );
        let arguments = argument(temporal_type(midnight));
        let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
        let stamps = temporal_array(
            [
                Some(TemporalValue::Timestamp(TemporalMicros::whole_micros(
                    1_704_067_200_000_000,
                ))),
                None,
            ],
            midnight,
        );
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![Some(0), None]));
        verify(ScalarCase::new(
            call,
            2,
            &[EvaluatedArgument::Column(&stamps)],
            &bigint,
            Some(&expected),
            &[Value, SqlNull],
        ));
    }
    let pattern = text(2, DataType::Utf8);
    for (source, formal) in [
        (null.clone(), text(0, DataType::Utf8View)),
        (text(1, DataType::Utf8), text(1, DataType::Utf8)),
    ] {
        replay(
            &catalog,
            "date_parse",
            &[source, pattern.clone()],
            &[formal, pattern.clone()],
            false,
            &millis,
        );
    }
    replay(
        &catalog,
        "date_format",
        &[null.clone(), pattern.clone()],
        &[millis.clone(), pattern],
        false,
        &FunctionValueType::new(DataType::Utf8View, true),
    );
    replay(
        &catalog,
        "date_format",
        &[millis.clone(), null],
        &[millis, text(0, DataType::Utf8View)],
        false,
        &FunctionValueType::new(DataType::Utf8View, true),
    );
}

#[test]
fn date_bounds_are_row_errors_only_after_calendar_arithmetic_succeeds() {
    let catalog = installed();
    let date = FunctionValueType::new(DataType::Date32, true);
    let unit = FunctionValueType::new(DataType::Utf8, true);
    let offsets = FunctionValueType::new(DataType::Int64, true);
    let arguments = args(&[unit.clone(), offsets, date.clone()]);
    let call = CallCase::scalar(
        "date_add",
        &catalog,
        CallBinding::User("date_add"),
        &arguments,
    );
    let units = strings(
        &DataType::Utf8,
        vec![
            Some("day"),
            Some("month"),
            Some("day"),
            Some("day"),
            Some("month"),
            Some("year"),
            Some("hour"),
            Some("day"),
            Some("day"),
        ],
    );
    let amount: ArrayRef = Arc::new(Int64Array::from(vec![1, 1, 1, 1, 1, 1, 1, i64::MAX, -1]));
    let days: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(19762),
        Some(19753),
        None,
        Some(i32::MAX),
        Some(i32::MAX),
        Some(i32::MAX),
        Some(0),
        Some(0),
        Some(i32::MIN),
    ]));
    let expected: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(19763),
        Some(19782),
        None,
        None,
        None,
        None,
        None,
        None,
        None,
    ]));
    let rows = [
        Value,
        Value,
        SqlNull,
        error(
            NUMERIC_OUT_OF_RANGE,
            "Day ordinal 2147483648 exceeds the range for DATE",
        ),
        error(
            NUMERIC_OUT_OF_RANGE,
            "Day ordinal 2147483678 exceeds the range for DATE",
        ),
        error(
            NUMERIC_OUT_OF_RANGE,
            "Day ordinal 2147484012 exceeds the range for DATE",
        ),
        error(
            INVALID_FUNCTION_ARGUMENT,
            "Invalid calendar unit for the selected type",
        ),
        error(
            INVALID_FUNCTION_ARGUMENT,
            "Date or time arithmetic result is out of range",
        ),
        error(
            NUMERIC_OUT_OF_RANGE,
            "Day ordinal -2147483649 exceeds the range for DATE",
        ),
    ];
    let runtime = [
        EvaluatedArgument::Column(&units),
        EvaluatedArgument::Column(&amount),
        EvaluatedArgument::Column(&days),
    ];
    let mut case = ScalarCase::new(call, rows.len(), &runtime, &date, Some(&expected), &rows);
    case.primary_selection = Some(&[1, 3, 4, 5, 8]);
    case.additional_selection = Some(&[0, 1, 2]);
    case.broadcast_sources = &[(0, 3), (2, 4)];
    verify(case);

    let arguments = args(&[unit, date.clone()]);
    let call = CallCase::scalar(
        "date_trunc",
        &catalog,
        CallBinding::User("date_trunc"),
        &arguments,
    );
    let units = strings(&DataType::Utf8, vec![Some("week"); 4]);
    let input: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(0),
        None,
        Some(i32::MIN),
        Some(4),
    ]));
    let expected: ArrayRef = Arc::new(Date32Array::from(vec![Some(-3), None, None, Some(4)]));
    let rows = [
        Value,
        SqlNull,
        error(
            NUMERIC_OUT_OF_RANGE,
            "Day ordinal -2147483649 exceeds the range for DATE",
        ),
        Value,
    ];
    let runtime = [
        EvaluatedArgument::Column(&units),
        EvaluatedArgument::Column(&input),
    ];
    let mut case = ScalarCase::new(call, 4, &runtime, &date, Some(&expected), &rows);
    case.additional_selection = Some(&[1, 2, 3]);
    let report = verify(case);
    let bound =
        novarocks_functions::testkit::preimage::bind(&catalog, report.pair.bound(), Some("week"))
            .unwrap();
    assert!(!bound.total());
}

#[test]
fn truncating_the_first_partial_day_can_raise_even_at_picosecond_precision() {
    use novarocks_functions::{preimage::Value as Cut, testkit::preimage::check_comparisons};
    let catalog = installed();
    for p in [P::MICROSECONDS, P::PICOSECONDS] {
        let ty = T::Timestamp(p);
        let timestamp = temporal_type(ty);
        let arguments = args(&[text(3, DataType::Utf8), timestamp.clone()]);
        let call = CallCase::scalar(
            "date_trunc",
            &catalog,
            CallBinding::User("date_trunc"),
            &arguments,
        );
        let units = strings(&DataType::Utf8, vec![Some("day"); 6]);
        let stamp = |micros| TemporalValue::Timestamp(TemporalMicros::whole_micros(micros));
        let first = stamp(i64::MIN);
        let first_midnight = stamp(-106_751_991 * 86_400_000_000);
        let last_midnight = stamp(106_751_991 * 86_400_000_000);
        let input = temporal_array(
            [
                Some(stamp(0)),
                Some(first),
                Some(first_midnight),
                Some(stamp(-1)),
                None,
                Some(stamp(i64::MAX)),
            ],
            ty,
        );
        let expected = temporal_array(
            [
                Some(stamp(0)),
                None,
                Some(first_midnight),
                Some(stamp(-86_400_000_000)),
                None,
                Some(last_midnight),
            ],
            ty,
        );
        let runtime = [
            EvaluatedArgument::Column(&units),
            EvaluatedArgument::Column(&input),
        ];
        let rows = [
            Value,
            error(NUMERIC_OUT_OF_RANGE, "Timestamp out of range"),
            Value,
            Value,
            SqlNull,
            Value,
        ];
        let case = ScalarCase::new(
            call,
            rows.len(),
            &runtime,
            &timestamp,
            Some(&expected),
            &rows,
        );
        check_comparisons(
            &case,
            Some("day"),
            false,
            &[
                first,
                first_midnight,
                stamp(0),
                last_midnight,
                stamp(i64::MAX),
            ]
            .map(Cut::Temporal),
        );
    }
}

#[test]
fn mixed_text_layouts_preserve_width_and_default_to_view() {
    let catalog = installed();
    let ty = T::Timestamp(P::DEFAULT);
    let timestamp = temporal_type(ty);
    let new_year = Some(TemporalValue::Timestamp(TemporalMicros::whole_micros(
        1_704_067_200_000_000,
    )));
    for (input, pattern) in [
        (DataType::Utf8, DataType::Utf8View),
        (DataType::Utf8View, DataType::Utf8),
    ] {
        let types = [text(4, input.clone()), text(2, pattern.clone())];
        replay(&catalog, "date_parse", &types, &types, false, &timestamp);
        let arguments = args(&types);
        let call = CallCase::scalar(
            "date_parse",
            &catalog,
            CallBinding::User("date_parse"),
            &arguments,
        );
        let years = strings(&input, vec![Some("2024"), None, Some("bad"), Some("2024")]);
        let formats = strings(&pattern, vec![Some("%Y"), Some("%Y"), Some("%Y"), None]);
        let expected = temporal_array([new_year, None, None, None], ty);
        let rows = [
            Value,
            SqlNull,
            error(INVALID_FUNCTION_ARGUMENT, "Invalid date pattern or input"),
            SqlNull,
        ];
        verify(ScalarCase::new(
            call,
            4,
            &[
                EvaluatedArgument::Column(&years),
                EvaluatedArgument::Column(&formats),
            ],
            &timestamp,
            Some(&expected),
            &rows,
        ));

        for layout in [DataType::Utf8View, DataType::Utf8] {
            let explicit = layout == DataType::Utf8;
            let result = FunctionValueType::new(layout.clone(), true);
            let types = [timestamp.clone(), text(4, pattern.clone())];
            replay(&catalog, "date_format", &types, &types, explicit, &result);
            let arguments = args(&types);
            let mut call = CallCase::scalar(
                "date_format",
                &catalog,
                CallBinding::User("date_format"),
                &arguments,
            );
            call.request.expected_result_type = explicit.then_some(&result);
            let stamps = temporal_array([new_year; 6], ty);
            let patterns = strings(
                &pattern,
                vec![
                    Some("%Y"),
                    Some("AB%w"),
                    Some("AB"),
                    None,
                    Some("AB%w"),
                    Some("%Y"),
                ],
            );
            let expected = strings(
                &layout,
                vec![Some("2024"), None, Some("AB"), None, None, Some("2024")],
            );
            let bad = error(INVALID_FUNCTION_ARGUMENT, "Invalid date pattern or input");
            let rows = [Value, bad.clone(), Value, SqlNull, bad, Value];
            let runtime = [
                EvaluatedArgument::Column(&stamps),
                EvaluatedArgument::Column(&patterns),
            ];
            let one = stamps.slice(1, 1);
            let authored = [
                EvaluatedArgument::Scalar(&one),
                EvaluatedArgument::Column(&patterns),
            ];
            let mut case = ScalarCase::new(call, 6, &runtime, &result, Some(&expected), &rows);
            case.primary_arguments = Some(&authored);
            case.primary_selection = Some(&[1, 2, 3, 4]);
            case.broadcast_sources = &[(1, 1)];
            verify(case);
        }
    }
}

#[test]
fn date_text_borrows_once_before_observing_the_parser_and_its_return() {
    let catalog = installed();
    let arguments = argument(FunctionValueType::new(DataType::Utf8, true));
    let date = FunctionValueType::new(DataType::Date32, true);
    for valid in [true, false] {
        let work = |padding: usize| {
            let call = CallCase::scalar("date", &catalog, CallBinding::User("date"), &arguments);
            let pad = " ".repeat(padding);
            let suffix = if valid { "" } else { "!" };
            let text = format!("{pad}000002024-01-01{suffix}{pad}");
            let input = strings(&DataType::Utf8, vec![Some(&text)]);
            let expected: ArrayRef = Arc::new(Date32Array::from(vec![19723]));
            let rows = [if valid {
                Value
            } else {
                error(INVALID_CAST_ARGUMENT, "Cannot cast value to DATE")
            }];
            borrowed_work(&verify(ScalarCase::new(
                call,
                1,
                &[EvaluatedArgument::Column(&input)],
                &date,
                Some(&expected),
                &rows,
            )))
        };
        assert_eq!(work(512), work(0) + 1024);
    }
}

#[test]
fn fields_and_aliases_follow_the_same_date_and_timestamp() {
    let catalog = installed();
    let date = FunctionValueType::new(DataType::Date32, true);
    let input: ArrayRef = Arc::new(Date32Array::from(vec![19723]));
    let unzoned = T::Timestamp(P::MICROSECONDS);
    let zoned = T::TimestampWithTimeZone(P::PICOSECONDS);
    let instant = TemporalMicros::whole_micros(1_704_067_200_000_000);
    let local = temporal_array([Some(TemporalValue::Timestamp(instant))], unzoned);
    let utc = temporal_array(
        [Some(TemporalValue::TimestampWithTimeZone {
            instant,
            zone: TimeZoneKey::UTC,
        })],
        zoned,
    );
    let result = FunctionValueType::new(DataType::Int64, true);
    for (name, value) in [
        ("year", 2024),
        ("quarter", 1),
        ("month", 1),
        ("day", 1),
        ("day_of_month", 1),
        ("dow", 1),
        ("day_of_week", 1),
        ("doy", 1),
        ("day_of_year", 1),
        ("week", 1),
        ("week_of_year", 1),
        ("year_of_week", 2024),
        ("yow", 2024),
        ("__extract_year_of_week", 2024),
        ("__extract_timezone_hour", 0),
        ("__extract_timezone_minute", 0),
    ] {
        let expected: ArrayRef = Arc::new(Int64Array::from(vec![value as i64]));
        for (ty, array) in [
            (date.clone(), &input),
            (temporal_type(unzoned), &local),
            (temporal_type(zoned), &utc),
        ] {
            if name.starts_with("__extract_timezone") && ty != temporal_type(zoned) {
                continue;
            }
            let arguments = argument(ty);
            let id = catalog
                .metadata()
                .definition(name, FunctionKind::Scalar)
                .unwrap()
                .binding_declaration()
                .unwrap()
                .function_id();
            let binding = if name.starts_with("__") {
                assert!(
                    CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments)
                        .bind(&CompileRecorder::new(None))
                        .is_err()
                );
                CallBinding::Trusted(id)
            } else {
                CallBinding::User(name)
            };
            let call = CallCase::scalar(name, &catalog, binding, &arguments);
            verify(ScalarCase::new(
                call,
                1,
                &[EvaluatedArgument::Column(array)],
                &result,
                Some(&expected),
                &[Value],
            ));
        }
    }
}

#[test]
fn constants_keep_the_nonzero_pool_position_for_units_and_patterns() {
    let catalog = installed();
    let text = FunctionValueType::new(DataType::Utf8, true);
    let stamp = T::Timestamp(P::DEFAULT);
    let zero = Some(TemporalValue::Timestamp(TemporalMicros::whole_micros(0)));
    let values = temporal_array([zero, zero, zero, None], stamp);
    let timestamp = temporal_type(stamp);
    for (name, constant, ordinal) in [("date_format", "%Y", 1), ("date_trunc", "day", 0)] {
        let data = strings(&DataType::Utf8, vec![Some("%w"), Some(constant)]);
        let pool = ConstantPool::try_new(
            Arc::new(text.try_to_field("calendar").unwrap()),
            text.clone(),
            data.to_data(),
            ConstantPolicy {
                max_rows: 2,
                max_array_nodes: 1,
                max_logical_elements: 2,
                max_retained_buffer_bytes: 4096,
                max_type_depth: 4,
                max_type_nodes: 4,
                max_dictionary_depth: 0,
                max_metadata_bytes: 256,
                max_library_validation_work: 65536,
                max_library_validation_bytes: 8192,
            },
            CompilePhase::FunctionSpecialization,
            &CompileRecorder::new(None),
        )
        .unwrap();
        let cv = pool.value(1).unwrap();
        let mut arguments = args(&[timestamp.clone(), timestamp.clone()]);
        arguments[ordinal] = FunctionArgument::Value {
            value_type: text.clone(),
            constant: Some(cv.clone()),
        };
        let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
        let mut runtime = [EvaluatedArgument::Column(&values); 2];
        runtime[ordinal] = EvaluatedArgument::Constant(&cv);
        let (ty, expected) = if name == "date_format" {
            (
                FunctionValueType::new(DataType::Utf8View, true),
                strings(
                    &DataType::Utf8View,
                    vec![Some("1970"), Some("1970"), Some("1970"), None],
                ),
            )
        } else {
            (timestamp.clone(), values.clone())
        };
        let rows = [Value, Value, Value, SqlNull];
        let report = check_scalar(&ScalarCase::new(
            call,
            4,
            &runtime,
            &ty,
            Some(&expected),
            &rows,
        ))
        .unwrap();
        assert_eq!(
            report.skipped,
            [novarocks_functions::testkit::scalar::SkippedCheck::BroadcastConstant(ordinal)]
        );
    }
}

#[test]
fn calendar_endpoints_select_exact_readers_for_every_clock_family() {
    use TemporalValue as V;
    use novarocks_scalar_types::PICOS_PER_SECOND;
    let catalog = installed();
    let bigint = FunctionValueType::new(DataType::Int64, true);
    let date = FunctionValueType::new(DataType::Date32, true);
    let text = FunctionValueType::new(DataType::Utf8View, true);
    let units = strings(&DataType::Utf8View, vec![Some("hour")]);
    let one: ArrayRef = Arc::new(Int64Array::from(vec![1_i64]));
    let zero: ArrayRef = Arc::new(Int64Array::from(vec![0_i64]));
    let epoch: ArrayRef = Arc::new(Date32Array::from(vec![0]));
    for p in [P::WHOLE_SECONDS, P::PICOSECONDS] {
        let hour = 3_600 * PICOS_PER_SECOND;
        let start = TemporalMicros::whole_micros(0);
        let end = TemporalMicros::whole_micros(3_600_000_000);
        for (ty, first, second) in [
            (T::Time(p), V::Time(0), V::Time(hour)),
            (
                T::TimeWithTimeZone(p),
                V::TimeWithTimeZone {
                    picos: 0,
                    offset_minutes: 0,
                },
                V::TimeWithTimeZone {
                    picos: hour,
                    offset_minutes: 0,
                },
            ),
            (T::Timestamp(p), V::Timestamp(start), V::Timestamp(end)),
            (
                T::TimestampWithTimeZone(p),
                V::TimestampWithTimeZone {
                    instant: start,
                    zone: TimeZoneKey::UTC,
                },
                V::TimestampWithTimeZone {
                    instant: end,
                    zone: TimeZoneKey::UTC,
                },
            ),
        ] {
            let source = temporal_array([Some(first)], ty);
            let target = temporal_array([Some(second)], ty);
            let clock = temporal_type(ty);
            let check = |name: &str,
                         inputs: &[(&FunctionValueType, &ArrayRef)],
                         out: &FunctionValueType,
                         expected: &ArrayRef| {
                let arguments = args(
                    &inputs
                        .iter()
                        .map(|(ty, _)| (*ty).clone())
                        .collect::<Vec<_>>(),
                );
                let runtime: Vec<_> = inputs
                    .iter()
                    .map(|(_, array)| EvaluatedArgument::Column(array))
                    .collect();
                let id = catalog
                    .metadata()
                    .definition(name, FunctionKind::Scalar)
                    .unwrap()
                    .binding_declaration()
                    .unwrap()
                    .function_id();
                let binding = if name.starts_with("__") {
                    CallBinding::Trusted(id)
                } else {
                    CallBinding::User(name)
                };
                let call = CallCase::scalar(name, &catalog, binding, &arguments);
                verify(ScalarCase::new(
                    call,
                    1,
                    &runtime,
                    out,
                    Some(expected),
                    &[Value],
                ));
            };
            check(
                "date_add",
                &[(&text, &units), (&bigint, &one), (&clock, &source)],
                &clock,
                &target,
            );
            check(
                "date_diff",
                &[(&text, &units), (&clock, &source), (&clock, &target)],
                &bigint,
                &one,
            );
            check(
                "date_trunc",
                &[(&text, &units), (&clock, &target)],
                &clock,
                &target,
            );
            for (name, expected) in [("hour", &one), ("minute", &zero), ("second", &zero)] {
                check(name, &[(&clock, &target)], &bigint, expected);
            }
            if matches!(ty, T::Timestamp(_) | T::TimestampWithTimeZone(_)) {
                check("date", &[(&clock, &target)], &date, &epoch);
                check(
                    "date_format",
                    &[
                        (&clock, &target),
                        (
                            &text,
                            &strings(&DataType::Utf8View, vec![Some("%Y-%m-%d %T.%f")]),
                        ),
                    ],
                    &text,
                    &strings(
                        &DataType::Utf8View,
                        vec![Some("1970-01-01 01:00:00.000000")],
                    ),
                );
            }
            if matches!(ty, T::TimeWithTimeZone(_) | T::TimestampWithTimeZone(_)) {
                for name in ["__extract_timezone_hour", "__extract_timezone_minute"] {
                    check(name, &[(&clock, &target)], &bigint, &zero);
                }
            }
        }
    }
    let arguments = args(&[text, date.clone(), date]);
    let call = CallCase::scalar(
        "date_diff",
        &catalog,
        CallBinding::User("date_diff"),
        &arguments,
    );
    let day = strings(&DataType::Utf8View, vec![Some("day")]);
    let next: ArrayRef = Arc::new(Date32Array::from(vec![1]));
    verify(ScalarCase::new(
        call,
        1,
        &[
            EvaluatedArgument::Column(&day),
            EvaluatedArgument::Column(&epoch),
            EvaluatedArgument::Column(&next),
        ],
        &bigint,
        Some(&one),
        &[Value],
    ));
}

fn check_clock_fields<const N: usize>(
    catalog: &PureEngineFunctionCatalog,
    ty: TemporalType,
    values: [TemporalValue; N],
    fields: &[(&str, [i64; N])],
) {
    let input = temporal_array(values.map(Some), ty);
    let arguments = argument(temporal_type(ty));
    let result = FunctionValueType::new(DataType::Int64, true);
    for (name, expected) in fields {
        let binding = if name.starts_with("__") {
            let definition = catalog
                .metadata()
                .definition(name, FunctionKind::Scalar)
                .unwrap();
            CallBinding::Trusted(definition.binding_declaration().unwrap().function_id())
        } else {
            CallBinding::User(name)
        };
        let call = CallCase::scalar(name, catalog, binding, &arguments);
        let output: ArrayRef = Arc::new(Int64Array::from(expected.to_vec()));
        verify(ScalarCase::new(
            call,
            N,
            &[EvaluatedArgument::Column(&input)],
            &result,
            Some(&output),
            &[const { Value }; N],
        ));
    }
}

#[test]
fn week_year_and_offset_fields_keep_the_value_zone_at_the_original_instant() {
    let catalog = installed();
    let zoned = |instant, name| TemporalValue::TimestampWithTimeZone {
        instant,
        zone: TimeZoneKey::parse(name).unwrap(),
    };
    for p in [P::DEFAULT, P::NANOSECONDS] {
        let sunday = instant(2021, 1, 3, 55_800, p);
        // Accra's -52 seconds move midnight back into Sunday, but truncate to zero minutes.
        let dates = [
            zoned(instant(1900, 1, 1, 0, p), "Africa/Accra"),
            zoned(sunday, "UTC"),
            zoned(sunday, "Asia/Tokyo"),
            zoned(instant(2024, 1, 15, 0, p), "America/St_Johns"),
            zoned(instant(2024, 7, 15, 0, p), "America/St_Johns"),
        ];
        let years = [1899, 2020, 2021, 2024, 2024];
        let hours = [0, 0, 9, -3, -2];
        let minutes = [0, 0, 0, -30, -30];
        check_clock_fields(
            &catalog,
            T::TimestampWithTimeZone(p),
            dates,
            &[
                ("year_of_week", years),
                ("yow", years),
                ("__extract_year_of_week", years),
                ("timezone_hour", hours),
                ("__extract_timezone_hour", hours),
                ("timezone_minute", minutes),
                ("__extract_timezone_minute", minutes),
                ("hour", [23, 15, 0, 20, 21]),
                ("second", [8, 0, 0, 0, 0]),
            ],
        );
    }
}

#[test]
fn milliseconds_use_floor_before_the_epoch_and_preserve_subhour_offsets() {
    use TemporalValue as V;
    let catalog = installed();
    for p in [
        P::WHOLE_SECONDS,
        P::DEFAULT,
        P::MICROSECONDS,
        P::NANOSECONDS,
        P::PICOSECONDS,
    ] {
        let tick = p.picosecond_step();
        let stamp = TemporalMicros::from_picos(-i128::from(tick)).unwrap();
        let expected = if p == P::WHOLE_SECONDS { 0 } else { 999 };
        let picos = PICOS_PER_DAY - tick;
        for (ty, value) in [
            (T::Time(p), V::Time(picos)),
            (T::Timestamp(p), V::Timestamp(stamp)),
            (
                T::TimestampWithTimeZone(p),
                V::TimestampWithTimeZone {
                    instant: stamp,
                    zone: TimeZoneKey::UTC,
                },
            ),
        ] {
            check_clock_fields(&catalog, ty, [value], &[("millisecond", [expected])]);
        }
        check_clock_fields(
            &catalog,
            T::TimeWithTimeZone(p),
            [-210, -30, 345].map(|offset_minutes| V::TimeWithTimeZone {
                picos,
                offset_minutes,
            }),
            &[
                ("millisecond", [expected; 3]),
                ("timezone_hour", [-3, 0, 5]),
                ("__extract_timezone_hour", [-3, 0, 5]),
                ("timezone_minute", [-30, -30, 45]),
                ("__extract_timezone_minute", [-30, -30, 45]),
            ],
        );
    }
}
