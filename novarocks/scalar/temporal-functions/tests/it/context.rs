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
use arrow_array::Float64Array;
use novarocks_functions::authoring::{
    ExactPattern, TemporalSyntax as S,
    row::kernel_reason::{INVALID_FUNCTION_ARGUMENT, UNKNOWN_EPOCH_TIME_ZONE},
};
use novarocks_scalar_types::{
    IntervalField::{Day, Hour, Second},
    IntervalQualifier, PICOS_PER_SECOND, SemanticParameterRef as Ref,
    SemanticParameterValue as Param, SemanticParameters, StatementStartUtc,
};
use std::borrow::Cow;

const CLOCK: &[Ref] = &[Ref::STATEMENT_START, Ref::STATEMENT_TIME_ZONE];
const START: &[Ref] = &[Ref::STATEMENT_START];
const ZONE: &[Ref] = &[Ref::STATEMENT_TIME_ZONE];

fn parameters() -> SemanticParameters {
    // The start is just before local midnight in +01:00.
    SemanticParameters::try_new([
        (
            CLOCK[0].id,
            Param::StatementStartUtc(StatementStartUtc::try_new(82_799, 999_999_500).unwrap()),
        ),
        (
            CLOCK[1].id,
            Param::TimeZone(TimeZoneKey::from_offset_minutes(60).unwrap()),
        ),
    ])
    .unwrap()
}

fn zoned(micros: i64, zone: TimeZoneKey) -> V {
    V::TimestampWithTimeZone {
        instant: TemporalMicros::whole_micros(micros),
        zone,
    }
}

fn exact(
    catalog: &PureEngineFunctionCatalog,
    purpose: S,
    inputs: &[(FunctionValueType, ArrayRef)],
    environment: &[Ref],
    result: &FunctionValueType,
    expected: &ArrayRef,
    rows: &[ExpectedRow<'_>],
) {
    let pattern = ExactPattern::Syntax(purpose);
    let function = pattern.function_id().unwrap();
    let overload = pattern.identity().unwrap();
    let arguments = args(&inputs.iter().map(|(ty, _)| ty.clone()).collect::<Vec<_>>());
    let mut call = CallCase::scalar(
        pattern.name(),
        catalog,
        CallBinding::Exact {
            function: &function,
            overload: &overload,
        },
        &arguments,
    );
    let control = CompileRecorder::new(None);
    assert!(
        pattern
            .resolve(catalog.metadata(), call.request, &control)
            .is_err()
    );
    call.request.expected_result_type = Some(result);
    let bound = pattern
        .resolve(catalog.metadata(), call.request, &control)
        .unwrap();
    assert_eq!(bound.selected.overload, overload);
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(result.clone())
    );
    for (formal, (actual, _)) in bound.selected.argument_types.iter().zip(inputs) {
        assert_eq!(formal, &FunctionArgumentType::Value(actual.clone()));
    }
    call.environment = environment;
    call.parameters = Cow::Owned(parameters());
    let runtime: Vec<_> = inputs
        .iter()
        .map(|(_, array)| EvaluatedArgument::Column(array))
        .collect();
    verify(ScalarCase::new(
        call,
        rows.len(),
        &runtime,
        result,
        Some(expected),
        rows,
    ));
}

#[test]
fn statement_clocks_share_one_start_and_round_only_for_the_selected_precision() {
    let catalog = installed();
    let local = TimeZoneKey::from_offset_minutes(60).unwrap();
    let date = FunctionValueType::new(DataType::Date32, false);
    let days: ArrayRef = Arc::new(Date32Array::from(vec![0, 0]));
    exact(
        &catalog,
        S::CurrentDate,
        &[],
        CLOCK,
        &date,
        &days,
        &[Value, Value],
    );
    for precision in [
        P::WHOLE_SECONDS,
        P::DEFAULT,
        P::MICROSECONDS,
        P::NANOSECONDS,
        P::PICOSECONDS,
    ] {
        let carry = precision <= P::MICROSECONDS;
        let local_picos = if carry {
            0
        } else {
            86_400 * PICOS_PER_SECOND - 500_000
        };
        let instant = if carry {
            TemporalMicros::whole_micros(82_800_000_000)
        } else {
            TemporalMicros::new(82_799_999_999, 500_000).unwrap()
        };
        let local_stamp = if carry {
            TemporalMicros::whole_micros(86_400_000_000)
        } else {
            TemporalMicros::new(86_399_999_999, 500_000).unwrap()
        };
        for (op, ty, value) in [
            (
                S::CurrentTime,
                T::TimeWithTimeZone(precision),
                V::TimeWithTimeZone {
                    picos: local_picos,
                    offset_minutes: 60,
                },
            ),
            (
                S::CurrentTimestamp,
                T::TimestampWithTimeZone(precision),
                V::TimestampWithTimeZone {
                    instant,
                    zone: local,
                },
            ),
            (S::LocalTime, T::Time(precision), V::Time(local_picos)),
            (
                S::LocalTimestamp,
                T::Timestamp(precision),
                V::Timestamp(local_stamp),
            ),
        ] {
            exact(
                &catalog,
                op,
                &[],
                CLOCK,
                &temporal_type(ty).with_nullable(false).unwrap(),
                &temporal_array([Some(value); 2], ty),
                &[Value, Value],
            );
        }
    }
    let ty = T::TimestampWithTimeZone(P::DEFAULT);
    let stamps = temporal_array([Some(zoned(82_800_000_000, local)); 2], ty);
    for (name, result, expected) in [
        (
            "now",
            temporal_type(ty).with_nullable(false).unwrap(),
            stamps,
        ),
        ("current_date", date, days),
    ] {
        let mut call = CallCase::scalar(name, &catalog, CallBinding::User(name), &[]);
        let control = CompileRecorder::new(None);
        let bound = call.bind(&control).unwrap();
        assert_eq!(
            bound.selected.result_type,
            FunctionResultType::Scalar(result.clone())
        );
        call.environment = CLOCK;
        assert!(call.prepare_fresh(&bound, &control).is_err());
        call.parameters = Cow::Owned(parameters());
        let wrong = [
            Ref {
                id: CLOCK[1].id,
                ..CLOCK[0]
            },
            CLOCK[1],
        ];
        call.environment = &wrong;
        assert!(call.prepare_fresh(&bound, &control).is_err());
        call.environment = CLOCK;
        verify(ScalarCase::new(
            call,
            2,
            &[],
            &result,
            Some(&expected),
            &[Value, Value],
        ));
    }
}

#[test]
fn temporal_template_preparation_requires_exact_environment_references() {
    use novarocks_scalar_types::TemporalLocale;

    const LOCALE: Ref = Ref::STATEMENT_LOCALE;
    const PARSE: &[Ref] = &[CLOCK[0], CLOCK[1], LOCALE];
    let catalog = installed();
    let control = CompileRecorder::new(None);
    let arguments = args(&[text(10, DataType::Utf8), text(10, DataType::Utf8)]);
    let mut call = CallCase::scalar(
        "parse_datetime",
        &catalog,
        CallBinding::User("parse_datetime"),
        &arguments,
    );
    let bound = call.bind(&control).unwrap();
    call.environment = PARSE;
    call.parameters = Cow::Owned(parameters());
    assert!(call.prepare_fresh(&bound, &control).is_err());
    let clock = parameters();
    call.parameters = Cow::Owned(
        SemanticParameters::try_new(
            clock
                .entries()
                .iter()
                .map(|(id, value)| (*id, value.clone()))
                .chain([(LOCALE.id, Param::Locale(TemporalLocale::French))]),
        )
        .unwrap(),
    );
    let fresh = call.prepare_fresh(&bound, &control).unwrap();
    let effects = fresh.call_contract().effects();
    call.prepare_frozen(&bound, effects, &control).unwrap();
    const INVALID: &[&[Ref]] = &[
        CLOCK,
        &[CLOCK[0], CLOCK[1], CLOCK[1]],
        &[CLOCK[0], CLOCK[1], LOCALE, LOCALE],
        &[
            CLOCK[0],
            CLOCK[1],
            Ref {
                id: CLOCK[1].id,
                ..LOCALE
            },
        ],
    ];
    for &invalid in INVALID {
        call.environment = invalid;
        assert!(call.prepare_fresh(&bound, &control).is_err(), "{invalid:?}");
        let mut tampered = effects.clone();
        tampered.environment = invalid.into();
        assert!(
            call.prepare_frozen(&bound, &tampered, &control).is_err(),
            "{invalid:?}"
        );
    }

    let format_args = args(&[
        temporal_type(T::Timestamp(P::DEFAULT)),
        text(4, DataType::Utf8),
    ]);
    let mut format = CallCase::scalar(
        "format_datetime",
        &catalog,
        CallBinding::User("format_datetime"),
        &format_args,
    );
    format.parameters = call.parameters;
    format.environment = &[LOCALE];
    let bound = format.bind(&control).unwrap();
    let prepared = format.prepare_fresh(&bound, &control).unwrap();
    let novarocks_functions::PreparedPureKernel::Scalar(kernel) = prepared.prepared() else {
        panic!("expected a scalar format_datetime kernel");
    };
    let facts =
        novarocks_functions::temporal_cast::Facts::from_contract(kernel.contract()).unwrap();
    assert_eq!(facts.locale, Some(TemporalLocale::French));
    assert_eq!(facts.zone, None);
    assert_eq!(facts.start, None);
}

#[test]
fn unknowns_and_explicit_intervals_select_real_public_signatures() {
    let catalog = installed();
    let zone = text(3, DataType::Utf8);
    let null = FunctionValueType::new(DataType::Null, true);
    let hour = temporal_type(T::Interval(
        IntervalQualifier::new(Hour, Hour, 1, P::WHOLE_SECONDS).unwrap(),
    ));
    let range = temporal_type(T::Interval(
        IntervalQualifier::new(Day, Second, 1, P::WHOLE_SECONDS).unwrap(),
    ));
    for p in [P::DEFAULT, P::WHOLE_SECONDS] {
        let typed = temporal_type(T::TimestampWithTimeZone(p));
        let local = temporal_type(T::Timestamp(p));
        let input = if p == P::DEFAULT { &null } else { &typed };
        let unzoned = if p == P::DEFAULT { &null } else { &local };
        replay(
            &catalog,
            "with_timezone",
            &[unzoned.clone(), zone.clone()],
            &[local.clone(), zone.clone()],
            false,
            &typed,
        );
        replay(
            &catalog,
            "at_timezone",
            &[input.clone(), zone.clone()],
            &[typed.clone(), zone.clone()],
            false,
            &typed,
        );
        let winner = replay(
            &catalog,
            "at_timezone",
            &[input.clone(), hour.clone()],
            &[typed.clone(), range.clone()],
            false,
            &typed,
        );
        assert!(winner.contains("interval-day-second<q>"));
        let winner = replay(
            &catalog,
            "at_timezone",
            &[typed.clone(), null.clone()],
            &[typed.clone(), text(0, DataType::Utf8View)],
            false,
            &typed,
        );
        assert!(winner.contains("varchar(x)"));
        replay(
            &catalog,
            "to_unixtime",
            std::slice::from_ref(input),
            std::slice::from_ref(&typed),
            false,
            &FunctionValueType::new(DataType::Float64, true),
        );
    }
    replay(
        &catalog,
        "with_timezone",
        &[FunctionValueType::new(DataType::Date32, true), zone.clone()],
        &[temporal_type(T::Timestamp(P::WHOLE_SECONDS)), zone],
        false,
        &temporal_type(T::TimestampWithTimeZone(P::WHOLE_SECONDS)),
    );
}

#[test]
fn at_syntax_preserves_the_offset_qualifier_and_applies_zone_rules_to_the_original_instant() {
    let catalog = installed();
    let zone = TimeZoneKey::from_offset_minutes(60).unwrap();
    let hour = T::Interval(IntervalQualifier::new(Hour, Hour, 1, P::WHOLE_SECONDS).unwrap());
    let offset = V::IntervalDayTime(TemporalMicros::whole_micros(3_600_000_000));
    for (ty, value, expected, name, interval, session) in [
        (
            T::TimeWithTimeZone(P::PICOSECONDS),
            V::TimeWithTimeZone {
                picos: 1,
                offset_minutes: 0,
            },
            V::TimeWithTimeZone {
                picos: 3_600 * PICOS_PER_SECOND + 1,
                offset_minutes: 60,
            },
            S::AtTimeName,
            S::AtTimeInterval,
            S::AtTimeLocal,
        ),
        (
            T::TimestampWithTimeZone(P::DEFAULT),
            zoned(0, TimeZoneKey::UTC),
            zoned(0, zone),
            S::AtTimestampName,
            S::AtTimestampInterval,
            S::AtTimestampLocal,
        ),
    ] {
        let first = (temporal_type(ty), temporal_array([Some(value), None], ty));
        let output = temporal_array([Some(expected), None], ty);
        let result = temporal_type(ty);
        let time = matches!(ty, T::TimeWithTimeZone(_));
        let rows = [Value, SqlNull];
        exact(
            &catalog,
            name,
            &[
                first.clone(),
                (
                    text(6, DataType::Utf8),
                    strings(&DataType::Utf8, vec![Some("+01:00"); 2]),
                ),
            ],
            if time { START } else { &[] },
            &result,
            &output,
            &rows,
        );
        exact(
            &catalog,
            interval,
            &[
                first.clone(),
                (temporal_type(hour), temporal_array([Some(offset); 2], hour)),
            ],
            &[],
            &result,
            &output,
            &rows,
        );
        exact(
            &catalog,
            session,
            &[first],
            if time { CLOCK } else { ZONE },
            &result,
            &output,
            &rows,
        );
    }

    let ty = T::TimestampWithTimeZone(P::DEFAULT);
    let stamp = temporal_array([Some(zoned(0, TimeZoneKey::UTC)); 2], ty);
    let result = temporal_type(ty);
    let expected = temporal_array(
        [
            Some(zoned(0, TimeZoneKey::from_offset_minutes(1).unwrap())),
            None,
        ],
        ty,
    );
    let rows = [
        Value,
        error(
            INVALID_FUNCTION_ARGUMENT,
            "Time zone offset must contain whole minutes",
        ),
    ];
    for syntax in [true, false] {
        let qualifier = if syntax {
            IntervalQualifier::new(Second, Second, 2, P::DEFAULT)
        } else {
            IntervalQualifier::new(Day, Second, 1, P::DEFAULT)
        };
        let delta = T::Interval(qualifier.unwrap());
        let offsets = temporal_array(
            [60_000_000, 60_001_000]
                .map(|us| Some(V::IntervalDayTime(TemporalMicros::whole_micros(us)))),
            delta,
        );
        if syntax {
            exact(
                &catalog,
                S::AtTimestampInterval,
                &[
                    (result.clone(), stamp.clone()),
                    (temporal_type(delta), offsets),
                ],
                &[],
                &result,
                &expected,
                &rows,
            );
        } else {
            let arguments = args(&[result.clone(), temporal_type(delta)]);
            let call = CallCase::scalar(
                "at_timezone",
                &catalog,
                CallBinding::User("at_timezone"),
                &arguments,
            );
            verify(ScalarCase::new(
                call,
                2,
                &[
                    EvaluatedArgument::Column(&stamp),
                    EvaluatedArgument::Column(&offsets),
                ],
                &result,
                Some(&expected),
                &rows,
            ));
        }
    }
}

#[test]
fn local_timestamp_uses_the_joda_gap_and_overlap_choices() {
    let catalog = installed();
    let input = T::Timestamp(P::PICOSECONDS);
    let output = T::TimestampWithTimeZone(P::PICOSECONDS);
    let arguments = args(&[
        temporal_type(input),
        FunctionValueType::new(DataType::Utf8View, true),
    ]);
    let call = CallCase::scalar(
        "with_timezone",
        &catalog,
        CallBinding::User("with_timezone"),
        &arguments,
    );
    let stamps = temporal_array(
        [1_710_037_800_000_000, 1_729_996_200_000_000]
            .map(|us| Some(V::Timestamp(TemporalMicros::new(us, 1).unwrap()))),
        input,
    );
    let names = strings(
        &DataType::Utf8View,
        vec![Some("America/New_York"), Some("Europe/Berlin")],
    );
    let expected = temporal_array(
        [
            (1_710_055_800_000_000, "America/New_York"),
            (1_729_992_600_000_000, "Europe/Berlin"),
        ]
        .map(|(us, name)| {
            Some(V::TimestampWithTimeZone {
                instant: TemporalMicros::new(us, 1).unwrap(),
                zone: TimeZoneKey::parse(name).unwrap(),
            })
        }),
        output,
    );
    verify(ScalarCase::new(
        call,
        2,
        &[
            EvaluatedArgument::Column(&stamps),
            EvaluatedArgument::Column(&names),
        ],
        &temporal_type(output),
        Some(&expected),
        &[Value, Value],
    ));
}

#[test]
fn name_parsing_charges_each_byte_once_on_success_and_failure() {
    let catalog = installed();
    let ty = T::TimestampWithTimeZone(P::DEFAULT);
    let stamp = temporal_array([Some(zoned(0, TimeZoneKey::UTC))], ty);
    let numbers: ArrayRef = Arc::new(Float64Array::from(vec![0.0]));
    let output = temporal_type(ty);
    let expected = temporal_array(
        [Some(zoned(
            0,
            TimeZoneKey::from_offset_minutes(60).unwrap(),
        ))],
        ty,
    );
    for (name, input, array, cause) in [
        (
            "at_timezone",
            output.clone(),
            &stamp,
            error(INVALID_FUNCTION_ARGUMENT, "Invalid time zone"),
        ),
        (
            "from_unixtime",
            FunctionValueType::new(DataType::Float64, true),
            &numbers,
            error(UNKNOWN_EPOCH_TIME_ZONE, "Time zone is not supported"),
        ),
    ] {
        let arguments = args(&[input, FunctionValueType::new(DataType::Utf8, true)]);
        for valid in [true, false] {
            let work = |zeros: usize| {
                let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
                let text = format!(
                    "UTC+{}1:00{}",
                    "0".repeat(zeros),
                    if valid { "" } else { "X" }
                );
                let names = strings(&DataType::Utf8, vec![Some(&text)]);
                let rows = [if valid { Value } else { cause.clone() }];
                borrowed_work(&verify(ScalarCase::new(
                    call,
                    1,
                    &[
                        EvaluatedArgument::Column(array),
                        EvaluatedArgument::Column(&names),
                    ],
                    &output,
                    Some(&expected),
                    &rows,
                )))
            };
            assert_eq!(work(1024), work(0) + 1024);
        }
    }
}

#[test]
fn unix_epoch_uses_the_selected_zone_and_handles_signed_half_millisecond_ties() {
    let catalog = installed();
    let ty = T::TimestampWithTimeZone(P::DEFAULT);
    let zoned_type = temporal_type(ty);
    let double = FunctionValueType::new(DataType::Float64, true);
    let bigint = FunctionValueType::new(DataType::Int64, true);
    let seconds: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.0005), Some(0.0005), None]));
    let hours: ArrayRef = Arc::new(Int64Array::from(vec![1_i64; 3]));
    let minutes: ArrayRef = Arc::new(Int64Array::from(vec![0_i64; 3]));
    let expected = temporal_array(
        [
            Some(zoned(-1000, TimeZoneKey::from_offset_minutes(60).unwrap())),
            Some(zoned(1000, TimeZoneKey::from_offset_minutes(60).unwrap())),
            None,
        ],
        ty,
    );
    let rows = [Value, Value, SqlNull];
    for session in [true, false] {
        let mut types = vec![double.clone()];
        let mut runtime = vec![EvaluatedArgument::Column(&seconds)];
        if !session {
            types.extend([bigint.clone(), bigint.clone()]);
            runtime.extend([
                EvaluatedArgument::Column(&hours),
                EvaluatedArgument::Column(&minutes),
            ]);
        }
        let arguments = args(&types);
        let mut call = CallCase::scalar(
            "from_unixtime",
            &catalog,
            CallBinding::User("from_unixtime"),
            &arguments,
        );
        if session {
            call.environment = ZONE;
            call.parameters = Cow::Owned(parameters());
        }
        verify(ScalarCase::new(
            call,
            3,
            &runtime,
            &zoned_type,
            Some(&expected),
            &rows,
        ));
    }
    let arguments = argument(zoned_type);
    let call = CallCase::scalar(
        "to_unixtime",
        &catalog,
        CallBinding::User("to_unixtime"),
        &arguments,
    );
    let values: ArrayRef = Arc::new(Float64Array::from(vec![Some(-0.001), Some(0.001), None]));
    verify(ScalarCase::new(
        call,
        3,
        &[EvaluatedArgument::Column(&expected)],
        &double,
        Some(&values),
        &rows,
    ));
}

#[test]
fn current_timezone_requires_only_the_original_zone_binding() {
    let catalog = installed();
    let name = "current_timezone";
    let output = FunctionValueType::new(DataType::Utf8View, false);
    let mut call = CallCase::scalar(name, &catalog, CallBinding::User(name), &[]);
    let control = CompileRecorder::new(None);
    let bound = call.bind(&control).unwrap();
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(output.clone())
    );
    call.environment = ZONE;
    assert!(call.prepare_fresh(&bound, &control).is_err());
    call.parameters = Cow::Owned(parameters());
    let duplicates = [ZONE[0], ZONE[0]];
    for wrong in [&[][..], START, CLOCK, &duplicates] {
        call.environment = wrong;
        assert!(call.prepare_fresh(&bound, &control).is_err());
    }
    for zone in ["Asia/Tokyo", "-03:30"] {
        let mut call = CallCase::scalar(name, &catalog, CallBinding::User(name), &[]);
        call.environment = ZONE;
        let key = TimeZoneKey::parse(zone).unwrap();
        call.parameters =
            Cow::Owned(SemanticParameters::try_new([(ZONE[0].id, Param::TimeZone(key))]).unwrap());
        let expected = strings(&DataType::Utf8View, vec![Some(zone); 2]);
        verify(ScalarCase::new(
            call,
            2,
            &[],
            &output,
            Some(&expected),
            &[Value, Value],
        ));
    }
}

#[test]
fn timezone_displays_signed_time_offsets_and_timestamp_keys_without_a_session() {
    let catalog = installed();
    let name = "timezone";
    let time = |offset_minutes| {
        Some(V::TimeWithTimeZone {
            picos: 0,
            offset_minutes,
        })
    };
    for p in [P::DEFAULT, P::PICOSECONDS] {
        for (ty, values, expected) in [
            (
                T::TimeWithTimeZone(p),
                [time(0), time(-30), time(345), None],
                [Some("+00:00"), Some("-00:30"), Some("+05:45"), None],
            ),
            (
                T::TimestampWithTimeZone(p),
                [
                    Some(zoned(0, TimeZoneKey::UTC)),
                    Some(zoned(
                        -2_208_988_800_000_000,
                        TimeZoneKey::parse("Africa/Accra").unwrap(),
                    )),
                    Some(zoned(0, TimeZoneKey::from_offset_minutes(-210).unwrap())),
                    None,
                ],
                [Some("UTC"), Some("Africa/Accra"), Some("-03:30"), None],
            ),
        ] {
            let input = temporal_array(values, ty);
            let arguments = argument(temporal_type(ty));
            let output = FunctionValueType::new(DataType::Utf8View, true);
            let expected = strings(&DataType::Utf8View, expected.to_vec());
            let call = CallCase::scalar(name, &catalog, CallBinding::User(name), &arguments);
            verify(ScalarCase::new(
                call,
                4,
                &[EvaluatedArgument::Column(&input)],
                &output,
                Some(&expected),
                &[Value, Value, Value, SqlNull],
            ));
        }
    }
}
