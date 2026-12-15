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

use std::{collections::HashMap, sync::Arc};

use super::{day, install, temporal_array, temporal_type};
use arrow_array::{ArrayRef, Date32Array, Float64Array, Int64Array};
use arrow_schema::DataType;
use novarocks_functions::FunctionBundleContributor;
use novarocks_functions::{
    DataFailureReason, EngineFunctionCatalogBuilder, EvaluatedArgument, FunctionArgument,
    FunctionArgumentType, FunctionBindingError, FunctionFailureBehavior, FunctionIntrinsicRowError,
    FunctionResultType, FunctionValueType, FunctionVisibility, FunctionVolatility,
    PureEngineFunctionCatalog,
    authoring::{
        ArgumentControl, FunctionInstanceState, FunctionNullBehavior, ObservableEffects,
        row::kernel_reason::{INVALID_FUNCTION_ARGUMENT, NUMERIC_OUT_OF_RANGE},
    },
    testkit::{
        BoundCall, CallBinding, CallCase, CompileRecorder,
        scalar::{ExpectedRow, ScalarCase, check_scalar},
    },
};
use novarocks_scalar_types::{
    IntervalField::{self, *},
    IntervalQualifier,
    OperatorFunction::{self, *},
    PICOS_PER_DAY, PICOS_PER_SECOND, TemporalMicros, TemporalPrecision as P, TemporalType as T,
    TemporalValue as V, TimeZoneKey,
};
use novarocks_temporal_functions::TemporalFunctions;

const SECOND: i64 = PICOS_PER_SECOND;
const DAY: i64 = 86_400_000_000; // microseconds

fn catalogue() -> PureEngineFunctionCatalog {
    let mut builder = EngineFunctionCatalogBuilder::new();
    TemporalFunctions.contribute(&mut builder).unwrap();
    install(builder)
}

fn interval(start: IntervalField, end: IntervalField, leading: u8, p: P) -> T {
    T::Interval(IntervalQualifier::new(start, end, leading, p).unwrap())
}

fn arguments(types: &[FunctionValueType]) -> Vec<FunctionArgument> {
    types
        .iter()
        .cloned()
        .map(|value_type| FunctionArgument::Value {
            value_type,
            constant: None,
        })
        .collect()
}

fn bind(
    catalog: &PureEngineFunctionCatalog,
    op: OperatorFunction,
    actual: &[FunctionValueType],
) -> Result<BoundCall, FunctionBindingError> {
    let inputs = arguments(actual);
    CallCase::scalar(
        op.catalog_name(),
        catalog,
        CallBinding::Operator(op),
        &inputs,
    )
    .bind(&CompileRecorder::new(None))
}

fn selected(
    catalog: &PureEngineFunctionCatalog,
    op: OperatorFunction,
    actual: &[FunctionValueType],
    formal: &[FunctionValueType],
    result: &FunctionValueType,
) -> BoundCall {
    let bound = bind(catalog, op, actual).unwrap();
    assert_eq!(bound.function_id, op.function_id());
    assert_eq!(
        bound.selected.argument_types.as_ref(),
        formal
            .iter()
            .cloned()
            .map(FunctionArgumentType::Value)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        bound.selected.result_type,
        FunctionResultType::Scalar(result.clone())
    );

    // The actual SQL children are converted outside the selected kernel.
    let inputs = arguments(formal);
    let replay = CallCase::scalar(
        op.catalog_name(),
        catalog,
        CallBinding::Exact {
            function: &bound.function_id,
            overload: &bound.selected.overload,
        },
        &inputs,
    );
    let control = CompileRecorder::new(None);
    let exact = replay.bind(&control).unwrap();
    assert_eq!(exact.selected, bound.selected);
    let fresh = replay.prepare_fresh(&exact, &control).unwrap();
    let frozen = replay
        .prepare_frozen(&exact, fresh.call_contract().effects(), &control)
        .unwrap();
    assert_eq!(fresh.call_contract(), frozen.call_contract());
    bound
}

struct Column {
    ty: FunctionValueType,
    values: ArrayRef,
}

fn temporal(ty: T, values: [Option<V>; 5]) -> Column {
    Column {
        ty: temporal_type(ty),
        values: temporal_array(values, ty),
    }
}

fn physical(values: impl arrow_array::Array + 'static) -> Column {
    Column {
        ty: FunctionValueType::new(values.data_type().clone(), true),
        values: Arc::new(values),
    }
}

fn repeated<A: Copy>(v: A) -> [Option<A>; 5] {
    [Some(v), Some(v), None, Some(v), Some(v)]
}

fn sample(ty: T, value: V) -> Column {
    temporal(ty, repeated(value))
}

fn date(day: i32) -> Column {
    physical(Date32Array::from_iter(repeated(day)))
}

fn bigint(n: i64) -> Column {
    physical(Int64Array::from_iter(repeated(n)))
}

fn double(n: f64) -> Column {
    physical(Float64Array::from_iter(repeated(n)))
}

fn duration(micros: i64) -> V {
    V::IntervalDayTime(TemporalMicros::whole_micros(micros))
}

fn stamp(micros: i64) -> V {
    V::Timestamp(TemporalMicros::whole_micros(micros))
}

fn check(
    catalog: &PureEngineFunctionCatalog,
    op: OperatorFunction,
    inputs: &[&Column],
    output: &Column,
    rows: &[ExpectedRow<'_>; 5],
) -> String {
    let types: Vec<_> = inputs.iter().map(|column| column.ty.clone()).collect();
    let args = arguments(&types);
    let runtime: Vec<_> = inputs
        .iter()
        .map(|column| EvaluatedArgument::Column(&column.values))
        .collect();
    let call = CallCase::scalar(op.catalog_name(), catalog, CallBinding::Operator(op), &args);
    let bound = call.bind(&CompileRecorder::new(None)).unwrap();
    assert_eq!(bound.function_id, op.function_id());
    for (formal, ty) in bound.selected.argument_types.iter().zip(types) {
        assert_eq!(*formal, FunctionArgumentType::Value(ty));
    }
    let mut case = ScalarCase::new(call, 5, &runtime, &output.ty, Some(&output.values), rows);
    case.additional_selection = Some(&[1, 4]);
    check_scalar(&case).unwrap();
    bound.selected.overload.as_str().to_owned()
}

const OK: [ExpectedRow<'static>; 5] = [
    ExpectedRow::Value,
    ExpectedRow::Value,
    ExpectedRow::SqlNull,
    ExpectedRow::Value,
    ExpectedRow::Value,
];

#[test]
fn all_44_temporal_shapes_are_hidden_and_execute_on_the_shared_identities() {
    let catalog = catalogue();
    assert_eq!(
        catalog
            .metadata()
            .definitions()
            .iter()
            .filter(|d| d.visibility() == FunctionVisibility::Hidden
                && d.binding_declaration()
                    .is_some_and(
                        |decl| OperatorFunction::from_function_id(decl.function_id()).is_some()
                    ))
            .count(),
        5
    );
    let mut exercised = HashMap::new();
    let mut run = |op: OperatorFunction, inputs: &[&Column], output: &Column| {
        let id = check(&catalog, op, inputs, output, &OK);
        let expected = if inputs.iter().any(|input| {
            matches!(
                input.ty.value_type().temporal(),
                Some(T::Time(_) | T::TimeWithTimeZone(_))
            )
        }) {
            FunctionIntrinsicRowError::NoRowError
        } else {
            FunctionIntrinsicRowError::MayRaise
        };
        assert!(
            exercised.insert(id.clone(), expected).is_none(),
            "duplicate sample for {id}"
        );
    };

    let dt = interval(Day, Second, 9, P::MICROSECONDS);
    let ym = interval(Year, Month, 9, P::WHOLE_SECONDS);
    let one_day = sample(dt, duration(DAY));
    let one_month = sample(ym, V::IntervalYearMonth(1));
    let timestamp = |n| sample(T::Timestamp(P::MICROSECONDS), stamp(n));
    let zoned = |n| {
        sample(
            T::TimestampWithTimeZone(P::MICROSECONDS),
            V::TimestampWithTimeZone {
                instant: TemporalMicros::whole_micros(n),
                zone: TimeZoneKey::UTC,
            },
        )
    };
    let time = |n| sample(T::Time(P::MICROSECONDS), V::Time(n));
    let offset = |n| {
        sample(
            T::TimeWithTimeZone(P::MICROSECONDS),
            V::TimeWithTimeZone {
                picos: n,
                offset_minutes: -120,
            },
        )
    };

    // From January 1 1970, the adjacent months both contain 31 days.
    for (delta, days) in [(&one_day, 1), (&one_month, 31)] {
        let us = i64::from(days) * DAY;
        for (base, plus, minus) in [
            (date(0), date(days), date(-days)),
            (timestamp(1), timestamp(us + 1), timestamp(1 - us)),
            (zoned(1), zoned(us + 1), zoned(1 - us)),
        ] {
            run(Add, &[&base, delta], &plus);
            run(Add, &[delta, &base], &plus);
            run(Subtract, &[&base, delta], &minus);
        }
    }
    let one_second = sample(dt, duration(1_000_000));
    for clock in [time as fn(i64) -> Column, offset] {
        let base = clock(PICOS_PER_DAY - SECOND);
        run(Add, &[&base, &one_second], &clock(0));
        run(Add, &[&one_second, &base], &clock(0));
        run(
            Subtract,
            &[&base, &one_second],
            &clock(PICOS_PER_DAY - 2 * SECOND),
        );
        run(Subtract, &[&clock(SECOND), &clock(0)], &one_second);
    }
    for clock in [timestamp as fn(i64) -> Column, zoned] {
        run(Subtract, &[&clock(0), &clock(-DAY)], &one_day);
    }

    for (one, two, three, negative) in [
        (
            one_day,
            sample(dt, duration(2 * DAY)),
            sample(dt, duration(3 * DAY)),
            sample(dt, duration(-DAY)),
        ),
        (
            one_month,
            sample(ym, V::IntervalYearMonth(2)),
            sample(ym, V::IntervalYearMonth(3)),
            sample(ym, V::IntervalYearMonth(-1)),
        ),
    ] {
        run(Add, &[&one, &two], &three);
        run(Subtract, &[&one, &two], &negative);
        for factor in [bigint(2), double(2.)] {
            run(Multiply, &[&one, &factor], &two);
            run(Multiply, &[&factor, &one], &two);
        }
        run(Divide, &[&two, &double(2.)], &one);
        run(Negation, &[&one], &negative);
    }
    for (op, count) in [
        (Add, 18),
        (Subtract, 14),
        (Multiply, 8),
        (Divide, 2),
        (Negation, 2),
    ] {
        let def = catalog
            .metadata()
            .definitions()
            .iter()
            .find(|d| d.canonical_name() == op.catalog_name())
            .unwrap();
        assert_eq!(def.visibility(), FunctionVisibility::Hidden);
        let declaration = def.binding_declaration().unwrap();
        assert_eq!(declaration.function_id(), &op.function_id());
        assert_eq!(declaration.overloads().len(), count);
        for overload in declaration.overloads() {
            let id = overload.identity.as_str();
            let expected = exercised
                .remove(id)
                .unwrap_or_else(|| panic!("missing sample for {id}"));
            let effects = declaration.effect_declaration(&overload.identity).unwrap();
            assert_eq!(effects.null_behavior, FunctionNullBehavior::Strict);
            assert_eq!(effects.argument_control, ArgumentControl::OrderedNull);
            assert_eq!(effects.value_stability, FunctionVolatility::Immutable);
            assert_eq!(effects.failure_behavior, FunctionFailureBehavior::Propagate);
            assert_eq!(effects.instance_state, FunctionInstanceState::None);
            assert_eq!(effects.observable_effects, ObservableEffects::NONE);
            assert!(effects.environment_dependencies.is_empty());
            assert_eq!(effects.own_row_error, expected, "{id}");
        }
    }
    assert!(exercised.is_empty());
}

#[test]
fn known_and_unknown_arguments_keep_their_own_interval_qualifiers() {
    let catalog = catalogue();
    let unknown = FunctionValueType::new(DataType::Null, true);
    for (field, last, narrow, wide) in [
        (Day, Second, "interval-dt", "interval-day-second"),
        (Year, Month, "interval-ym", "interval-year-month"),
    ] {
        let short = temporal_type(interval(field, field, 9, P::WHOLE_SECONDS));
        let range = temporal_type(interval(
            field,
            last,
            9,
            last.default_fractional_precision(),
        ));
        let date = FunctionValueType::new(DataType::Date32, false);
        let shifted = temporal_type(interval(field, last, 9, P::WHOLE_SECONDS));
        for reverse in [false, true] {
            let pair = |a: &FunctionValueType, b: &FunctionValueType| {
                if reverse {
                    [b.clone(), a.clone()]
                } else {
                    [a.clone(), b.clone()]
                }
            };
            let bound = selected(
                &catalog,
                Add,
                &pair(&short, &unknown),
                &pair(&short, &range),
                &range,
            );
            assert!(
                bound
                    .selected
                    .overload
                    .as_str()
                    .ends_with(&format!("({narrow}<i>,{narrow}<j>)->{narrow}<i>"))
            );
            let bound = selected(
                &catalog,
                Add,
                &pair(&date, &short),
                &pair(&date, &shifted),
                &date.with_nullable(true).unwrap(),
            );
            assert!(bound.selected.overload.as_str().contains(wide));

            let FunctionBindingError::AmbiguousOverload {
                arguments,
                candidates,
            } = bind(&catalog, Add, &pair(&range, &unknown)).unwrap_err()
            else {
                panic!("expected ambiguous interval call")
            };
            let label = if field == Day {
                "interval day(9) to second(6)"
            } else {
                "interval year(9) to month"
            };
            if reverse {
                assert_eq!(&*arguments, &["unknown", label]);
            } else {
                assert_eq!(&*arguments, &[label, "unknown"]);
            }
            let mut expected = vec![format!("({label}, {label}) -> {label}")];
            let mut clocks = vec![("date", "date")];
            if field == Day {
                clocks.extend([
                    ("time(3)", "time(6)"),
                    ("time(3) with time zone", "time(6) with time zone"),
                    ("timestamp(3)", "timestamp(6)"),
                    ("timestamp(3) with time zone", "timestamp(6) with time zone"),
                ]);
            } else {
                clocks.extend([
                    ("timestamp(3)", "timestamp(3)"),
                    ("timestamp(3) with time zone", "timestamp(3) with time zone"),
                ]);
            }
            for (clock, result) in clocks {
                expected.push(if reverse {
                    format!("({clock}, {label}) -> {result}")
                } else {
                    format!("({label}, {clock}) -> {result}")
                });
            }
            let mut actual = candidates.into_vec();
            actual.sort();
            expected.sort();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn strict_unknown_ties_use_the_realized_date_and_timestamp_precision() {
    let catalog = catalogue();
    let unknown = FunctionValueType::new(DataType::Null, true);
    let year_month = temporal_type(interval(Year, Month, 9, P::WHOLE_SECONDS));
    let millis = temporal_type(T::Timestamp(P::DEFAULT));
    let micros = temporal_type(T::Timestamp(P::MICROSECONDS));
    let date = FunctionValueType::new(DataType::Date32, true);
    for ty in [date, micros.clone()] {
        selected(
            &catalog,
            Add,
            &[ty.clone(), unknown.clone()],
            &[ty.clone(), year_month.clone()],
            &ty,
        );
    }
    let FunctionBindingError::AmbiguousOverload {
        arguments,
        candidates,
    } = bind(&catalog, Add, &[millis.clone(), unknown]).unwrap_err()
    else {
        panic!("timestamp(3) shifts have two distinct result precisions")
    };
    assert_eq!(&*arguments, &["timestamp(3)", "unknown"]);
    assert_eq!(
        &*candidates,
        &[
            "(timestamp(3), interval year(9) to month) -> timestamp(3)",
            "(timestamp(3), interval day(9) to second(6)) -> timestamp(6)",
        ]
    );
    let day = temporal_type(interval(Day, Day, 4, P::WHOLE_SECONDS));
    let converted = temporal_type(interval(Day, Second, 4, P::WHOLE_SECONDS));
    let full = temporal_type(interval(Day, Second, 9, P::MICROSECONDS));
    for (stamp, delta, formal, expected) in [
        (&millis, &day, &converted, &millis),
        (&millis, &full, &full, &micros),
        (&micros, &day, &converted, &micros),
    ] {
        selected(
            &catalog,
            Add,
            &[stamp.clone(), delta.clone()],
            &[stamp.clone(), formal.clone()],
            expected,
        );
    }
}

#[test]
fn interval_scaling_coerces_only_the_factor_and_truncates_in_the_declared_unit() {
    let catalog = catalogue();
    let ty = interval(Day, Day, 4, P::WHOLE_SECONDS);
    let full = interval(Day, Day, 9, P::WHOLE_SECONDS);
    let delta = sample(ty, duration(DAY));
    let factor = double(2.5);
    let two = sample(full, duration(2 * DAY));
    for input in [
        DataType::Null,
        DataType::Int32,
        DataType::Decimal128(2, 1),
        DataType::Float64,
    ] {
        let actual = FunctionValueType::new(input, true);
        selected(
            &catalog,
            Divide,
            &[delta.ty.clone(), actual.clone()],
            &[delta.ty.clone(), factor.ty.clone()],
            &two.ty,
        );
        if actual.data_type() == &DataType::Decimal128(2, 1) {
            selected(
                &catalog,
                Multiply,
                &[delta.ty.clone(), actual.clone()],
                &[delta.ty.clone(), factor.ty.clone()],
                &two.ty,
            );
            selected(
                &catalog,
                Multiply,
                &[actual, delta.ty.clone()],
                &[factor.ty.clone(), delta.ty.clone()],
                &two.ty,
            );
        }
    }
    check(&catalog, Multiply, &[&delta, &factor], &two, &OK);
    check(&catalog, Multiply, &[&factor, &delta], &two, &OK);
    check(
        &catalog,
        Divide,
        &[&delta, &factor],
        &sample(full, duration(0)),
        &OK,
    );
    let years = sample(
        interval(Year, Year, 3, P::WHOLE_SECONDS),
        V::IntervalYearMonth(-12),
    );
    let negative = sample(
        interval(Year, Year, 9, P::WHOLE_SECONDS),
        V::IntervalYearMonth(-24),
    );
    check(&catalog, Multiply, &[&years, &factor], &negative, &OK);
}

#[test]
fn interval_add_and_subtract_derive_the_union_after_both_operands_bind() {
    let catalog = catalogue();
    let hour = sample(
        interval(Hour, Hour, 2, P::WHOLE_SECONDS),
        duration(3_600_000_000),
    );
    let tick = sample(
        interval(Second, Second, 4, P::PICOSECONDS),
        V::IntervalDayTime(TemporalMicros::new(0, 1).unwrap()),
    );
    let result = interval(Hour, Second, 10, P::PICOSECONDS);
    let plus = sample(
        result,
        V::IntervalDayTime(TemporalMicros::new(3_600_000_000, 1).unwrap()),
    );
    let minus = sample(
        result,
        V::IntervalDayTime(TemporalMicros::new(3_599_999_999, 999_999).unwrap()),
    );
    check(&catalog, Add, &[&hour, &tick], &plus, &OK);
    check(&catalog, Add, &[&tick, &hour], &plus, &OK);
    check(&catalog, Subtract, &[&hour, &tick], &minus, &OK);

    let year = sample(
        interval(Year, Year, 3, P::WHOLE_SECONDS),
        V::IntervalYearMonth(12),
    );
    let month = sample(
        interval(Month, Month, 2, P::WHOLE_SECONDS),
        V::IntervalYearMonth(2),
    );
    let result = interval(Year, Month, 9, P::WHOLE_SECONDS);
    check(
        &catalog,
        Subtract,
        &[&month, &year],
        &sample(result, V::IntervalYearMonth(-10)),
        &OK,
    );
}

#[test]
fn wrong_direction_family_and_plain_integer_carriers_are_not_temporal_calls() {
    let catalog = catalogue();
    let date = FunctionValueType::new(DataType::Date32, false);
    let int = FunctionValueType::new(DataType::Int32, false);
    let day = temporal_type(interval(Day, Day, 9, P::WHOLE_SECONDS));
    let year = temporal_type(interval(Year, Year, 9, P::WHOLE_SECONDS));
    let time = temporal_type(T::Time(P::DEFAULT));
    let double = FunctionValueType::new(DataType::Float64, false);
    for (op, a, b) in [
        (Add, &date, &int),
        (Subtract, &date, &int),
        (Subtract, &day, &date),
        (Add, &year, &day),
        (Add, &time, &year),
        (Add, &year, &time),
        (Divide, &double, &day),
        (Divide, &int, &year),
        (Multiply, &day, &year),
    ] {
        assert!(
            matches!(
                bind(&catalog, op, &[a.clone(), b.clone()]),
                Err(FunctionBindingError::NoMatchingOverload)
            ),
            "{op:?} {a:?} {b:?}"
        );
    }
    assert!(matches!(
        bind(&catalog, Modulo, &[day, int]),
        Err(FunctionBindingError::UnknownFunction)
    ));
}

#[test]
fn datetime_subtraction_promotes_dates_and_mixed_zones_before_evaluation() {
    let catalog = catalogue();
    let date = FunctionValueType::new(DataType::Date32, false);
    let stamp0 = temporal_type(T::Timestamp(P::WHOLE_SECONDS))
        .with_nullable(false)
        .unwrap();
    let result = temporal_type(interval(Day, Second, 9, P::MICROSECONDS))
        .with_nullable(false)
        .unwrap();
    selected(
        &catalog,
        Subtract,
        &[date.clone(), date.clone()],
        &[stamp0.clone(), stamp0],
        &result,
    );

    let dt = interval(Day, Second, 9, P::PICOSECONDS);
    let one_tick = sample(dt, V::IntervalDayTime(TemporalMicros::new(0, 1).unwrap()));
    for (plain, coarse, zoned) in [
        (
            T::Timestamp(P::PICOSECONDS),
            T::TimestampWithTimeZone(P::DEFAULT),
            T::TimestampWithTimeZone(P::PICOSECONDS),
        ),
        (
            T::Time(P::PICOSECONDS),
            T::TimeWithTimeZone(P::DEFAULT),
            T::TimeWithTimeZone(P::PICOSECONDS),
        ),
    ] {
        selected(
            &catalog,
            Subtract,
            &[temporal_type(plain), temporal_type(coarse)],
            &[temporal_type(zoned), temporal_type(zoned)],
            &one_tick.ty,
        );
    }
    let timestamp = T::TimestampWithTimeZone(P::PICOSECONDS);
    let shanghai = sample(
        timestamp,
        V::TimestampWithTimeZone {
            instant: TemporalMicros::new(0, 1).unwrap(),
            zone: TimeZoneKey::parse("Asia/Shanghai").unwrap(),
        },
    );
    let utc = sample(
        timestamp,
        V::TimestampWithTimeZone {
            instant: TemporalMicros::whole_micros(0),
            zone: TimeZoneKey::UTC,
        },
    );
    check(&catalog, Subtract, &[&shanghai, &utc], &one_tick, &OK);

    let time = T::TimeWithTimeZone(P::PICOSECONDS);
    let shanghai = sample(
        time,
        V::TimeWithTimeZone {
            picos: 8 * 3600 * SECOND + 1,
            offset_minutes: 480,
        },
    );
    let utc = sample(
        time,
        V::TimeWithTimeZone {
            picos: 0,
            offset_minutes: 0,
        },
    );
    check(&catalog, Subtract, &[&shanghai, &utc], &one_tick, &OK);
}

#[test]
fn month_shifts_follow_leap_days_and_the_timestamp_zone_across_dst() {
    let catalog = catalogue();
    let month = sample(
        interval(Year, Month, 9, P::WHOLE_SECONDS),
        V::IntervalYearMonth(1),
    );
    let base = date(day(2024, 1, 31));
    let end = date(day(2024, 2, 29));
    check(&catalog, Add, &[&base, &month], &end, &OK);
    check(&catalog, Add, &[&month, &base], &end, &OK);

    // Noon in Los Angeles is 20:00 UTC in February and 19:00 UTC in March.
    let local_noon = |m, utc_hour| {
        sample(
            T::TimestampWithTimeZone(P::PICOSECONDS),
            V::TimestampWithTimeZone {
                instant: TemporalMicros::new(
                    i64::from(day(2024, m, 15)) * DAY + utc_hour * 3_600_000_000_i64,
                    1,
                )
                .unwrap(),
                zone: TimeZoneKey::parse("America/Los_Angeles").unwrap(),
            },
        )
    };
    let feb = local_noon(2, 20);
    let mar = local_noon(3, 19);
    check(&catalog, Add, &[&month, &feb], &mar, &OK);
    check(&catalog, Subtract, &[&mar, &month], &feb, &OK);
}

#[test]
fn day_time_shifts_widen_precision_and_preserve_sub_microsecond_carry() {
    let catalog = catalogue();
    let whole = sample(T::Timestamp(P::WHOLE_SECONDS), stamp(0));
    let delta = sample(interval(Day, Second, 9, P::WHOLE_SECONDS), duration(DAY));
    let millis = sample(T::Timestamp(P::DEFAULT), stamp(DAY));
    check(&catalog, Add, &[&whole, &delta], &millis, &OK);
    let delta = sample(
        interval(Day, Second, 9, P::PICOSECONDS),
        V::IntervalDayTime(TemporalMicros::new(0, 1).unwrap()),
    );
    let result = sample(
        T::Timestamp(P::PICOSECONDS),
        V::Timestamp(TemporalMicros::new(DAY, 1).unwrap()),
    );
    check(&catalog, Add, &[&delta, &millis], &result, &OK);

    let tick = sample(interval(Day, Second, 9, P::DEFAULT), duration(1_000));
    let last = sample(T::Time(P::PICOSECONDS), V::Time(PICOS_PER_DAY - 1));
    let first = sample(T::Time(P::PICOSECONDS), V::Time(999_999_999));
    check(&catalog, Add, &[&last, &tick], &first, &OK);
}

fn invalid(message: &'static str) -> ExpectedRow<'static> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(INVALID_FUNCTION_ARGUMENT),
        message,
        public_diagnostic: None,
    }
}

fn overflow() -> ExpectedRow<'static> {
    ExpectedRow::RowError {
        reason: DataFailureReason::Domain(NUMERIC_OUT_OF_RANGE),
        message: "Temporal arithmetic result is out of range",
        public_diagnostic: None,
    }
}

#[test]
fn selected_date_errors_are_distinct_from_nulls_and_followed_by_success() {
    use ExpectedRow::{SqlNull, Value};
    let catalog = catalogue();
    let dates = physical(Date32Array::from(vec![
        Some(0),
        Some(2),
        None,
        Some(i32::MAX),
        Some(3),
    ]));
    let shifts = temporal(
        interval(Day, Second, 9, P::MICROSECONDS),
        [
            Some(duration(DAY)),
            Some(duration(3_600_000_000)),
            Some(duration(1)),
            Some(duration(DAY)),
            Some(duration(-DAY)),
        ],
    );
    let plus = physical(Date32Array::from(vec![Some(1), None, None, None, Some(2)]));
    let rows = [
        Value,
        invalid("Cannot add hour, minutes or seconds to a date"),
        SqlNull,
        overflow(),
        Value,
    ];
    check(&catalog, Add, &[&dates, &shifts], &plus, &rows);
    check(&catalog, Add, &[&shifts, &dates], &plus, &rows);
    let minus = physical(Date32Array::from(vec![
        Some(-1),
        None,
        None,
        Some(i32::MAX - 1),
        Some(4),
    ]));
    let rows = [
        Value,
        invalid("Cannot subtract hour, minutes or seconds from a date"),
        SqlNull,
        Value,
        Value,
    ];
    check(&catalog, Subtract, &[&dates, &shifts], &minus, &rows);
}

#[test]
fn scale_and_negation_report_the_original_reasons_and_diagnostics() {
    use ExpectedRow::{SqlNull, Value};
    let catalog = catalogue();
    let ty = interval(Day, Day, 9, P::WHOLE_SECONDS);
    let delta = sample(ty, duration(DAY));
    let factors = physical(Float64Array::from(vec![1., f64::NAN, 0., -0., 2.]));
    let divided = temporal(
        ty,
        [Some(duration(DAY)), None, None, None, Some(duration(0))],
    );
    let rows = [
        Value,
        invalid("Cannot divide by double NaN"),
        SqlNull,
        invalid("Cannot divide by double -0.0"),
        Value,
    ];
    check(&catalog, Divide, &[&delta, &factors], &divided, &rows);
    let multiplied = temporal(
        ty,
        [
            Some(duration(DAY)),
            None,
            None,
            Some(duration(0)),
            Some(duration(2 * DAY)),
        ],
    );
    let rows = [
        Value,
        invalid("Cannot multiply by double NaN"),
        SqlNull,
        Value,
        Value,
    ];
    check(&catalog, Multiply, &[&factors, &delta], &multiplied, &rows);

    let months = interval(Month, Month, 10, P::WHOLE_SECONDS);
    let input = temporal(
        months,
        [Some(1), Some(i32::MIN), None, Some(3), Some(-2)].map(|n| n.map(V::IntervalYearMonth)),
    );
    let output = temporal(
        months,
        [Some(-1), None, None, Some(-3), Some(2)].map(|n| n.map(V::IntervalYearMonth)),
    );
    let rows = [Value, overflow(), SqlNull, Value, Value];
    check(&catalog, Negation, &[&input], &output, &rows);
    check(&catalog, Multiply, &[&input, &bigint(-1)], &output, &rows);
}

#[test]
fn sparse_scale_uses_the_selected_interval_and_the_original_constant_ordinal() {
    use novarocks_functions::{ConstantPolicy, ConstantPool, SelectedValues, Selection};
    use novarocks_scalar_types::CompilePhase;
    let catalog = catalogue();
    let ty = interval(Day, Day, 9, P::WHOLE_SECONDS);
    let input = temporal(
        ty,
        [
            Some(duration(DAY)),
            Some(duration(2 * DAY)),
            None,
            Some(duration(-DAY)),
            Some(duration(3 * DAY)),
        ],
    );
    let factor = double(2.5);
    let expected = temporal(
        ty,
        [
            Some(duration(2 * DAY)),
            Some(duration(5 * DAY)),
            None,
            Some(duration(-2 * DAY)),
            Some(duration(7 * DAY)),
        ],
    );
    let types = arguments(&[input.ty.clone(), factor.ty.clone()]);
    let call = CallCase::scalar(
        "interval * double",
        &catalog,
        CallBinding::Operator(Multiply),
        &types,
    );
    let runtime = [
        EvaluatedArgument::Column(&input.values),
        EvaluatedArgument::Column(&factor.values),
    ];
    let pool = ConstantPool::try_new(
        Arc::new(factor.ty.try_to_field("factor").unwrap()),
        factor.ty,
        arrow_array::Array::to_data(&Float64Array::from(vec![99.0, 2.5])),
        ConstantPolicy {
            max_rows: 2,
            max_array_nodes: 1,
            max_logical_elements: 2,
            max_retained_buffer_bytes: 64,
            max_type_depth: 4,
            max_type_nodes: 4,
            max_dictionary_depth: 0,
            max_metadata_bytes: 256,
            max_library_validation_work: 65_536,
            max_library_validation_bytes: 8_192,
        },
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let factor = pool.value(1).unwrap();
    let selection = Selection::try_sparse(5, &[1, 4]).unwrap();
    let compact = SelectedValues::try_new(
        selection,
        input.ty.data_type(),
        temporal_array([Some(duration(2 * DAY)), Some(duration(3 * DAY))], ty),
        Box::new([]),
    )
    .unwrap();
    let primary = [
        EvaluatedArgument::SelectedColumn(&compact),
        EvaluatedArgument::Constant(&factor),
    ];
    let mut case = ScalarCase::new(call, 5, &runtime, &expected.ty, Some(&expected.values), &OK);
    case.primary_arguments = Some(&primary);
    case.primary_selection = Some(&[1, 4]);
    case.broadcast_sources = &[(0, 4), (1, 1)];
    check_scalar(&case).unwrap();
}
