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
use TemporalPrecision as P;
use TemporalType as T;
use TemporalValue as V;
use novarocks_functions::{
    preimage::{BoundPreimage, Range, Value},
    testkit::preimage::{bind, check_comparisons, project},
};
use novarocks_scalar_types::PICOS_PER_DAY;

fn calendar(
    catalog: &PureEngineFunctionCatalog,
    name: &str,
    unit: Option<&str>,
    (ty, input): (&FunctionValueType, &ArrayRef),
    (result, expected): (&FunctionValueType, &ArrayRef),
    cuts: &[Value],
) -> BoundPreimage {
    let n = input.len();
    let units = strings(&DataType::Utf8, vec![unit; n]);
    let mut types = vec![];
    let mut runtime = vec![];
    if unit.is_some() {
        types.push(text(9, DataType::Utf8));
        runtime.push(EvaluatedArgument::Column(&units));
    }
    types.push(ty.clone());
    runtime.push(EvaluatedArgument::Column(input));
    let arguments = args(&types);
    let call = CallCase::scalar(name, catalog, CallBinding::User(name), &arguments);
    let rows = vec![ExpectedRow::Value; n];
    let case = ScalarCase::new(call, n, &runtime, result, Some(expected), &rows);
    let total = unit.is_none() || (unit == Some("day") && ty.data_type() == &DataType::Date32);
    check_comparisons(&case, unit, total, cuts)
}

fn dates(days: [i32; 7]) -> ArrayRef {
    Arc::new(Date32Array::from(days.to_vec()))
}

fn year(catalog: &PureEngineFunctionCatalog, source: (&FunctionValueType, &ArrayRef)) {
    let years: ArrayRef = Arc::new(Int64Array::from(vec![
        1969, 1970, 2024, 2024, 2024, 2024, 2025,
    ]));
    let bigint = FunctionValueType::new(DataType::Int64, true);
    let bound = calendar(
        catalog,
        "year",
        None,
        source,
        (&bigint, &years),
        &[i64::MIN, 1969, 1970, 2024, 2025, i64::MAX - 2].map(Value::BigInt),
    );
    let point = |y| project(&bound, &bigint, vec![Range::point(Value::BigInt(y))]);
    assert!(point(i64::MAX).is_none());
    assert!(point(i64::MIN).unwrap().is_empty());
}

fn stamp(day: i32, picos: i64) -> V {
    V::Timestamp(
        TemporalMicros::from_picos(i128::from(day) * i128::from(PICOS_PER_DAY) + i128::from(picos))
            .unwrap(),
    )
}

#[test]
fn compare_calendar_cuts_with_the_selected_date_and_timestamp_kernels() {
    let catalog = installed();
    let date = FunctionValueType::new(DataType::Date32, true);
    let days = [
        -1,
        0,
        day(2024, 2, 29),
        day(2024, 3, 1),
        day(2024, 4, 1),
        day(2024, 12, 31),
        day(2025, 1, 1),
    ];
    let columns = dates(days);
    let cuts = [
        i32::MIN,
        -3,
        -1,
        0,
        day(2024, 2, 1),
        days[2],
        days[3],
        days[4],
        days[6],
        i32::MAX,
    ]
    .map(Value::Date);
    let jan = day(2024, 1, 1);
    let periods = [
        ("day", days),
        (
            "week",
            [
                -3,
                -3,
                day(2024, 2, 26),
                day(2024, 2, 26),
                days[4],
                day(2024, 12, 30),
                day(2024, 12, 30),
            ],
        ),
        (
            "month",
            [
                day(1969, 12, 1),
                0,
                day(2024, 2, 1),
                days[3],
                days[4],
                day(2024, 12, 1),
                days[6],
            ],
        ),
        (
            "quarter",
            [
                day(1969, 10, 1),
                0,
                jan,
                jan,
                days[4],
                day(2024, 10, 1),
                days[6],
            ],
        ),
        ("year", [day(1969, 1, 1), 0, jan, jan, jan, jan, days[6]]),
    ];
    year(&catalog, (&date, &columns));
    for (unit, starts) in periods {
        let bound = calendar(
            &catalog,
            "date_trunc",
            Some(unit),
            (&date, &columns),
            (&date, &dates(starts)),
            &cuts,
        );
        if unit != "day" {
            assert!(
                project(&bound, &date, vec![Range::point(Value::Date(days[2]))])
                    .unwrap()
                    .is_empty()
            );
        }
    }
    for p in [
        P::WHOLE_SECONDS,
        P::DEFAULT,
        P::MICROSECONDS,
        P::NANOSECONDS,
        P::PICOSECONDS,
    ] {
        let ty = T::Timestamp(p);
        let timestamp = temporal_type(ty);
        let step = p.picosecond_step();
        let end = PICOS_PER_DAY - step;
        let offsets = [end, 0, end, step, 0, end, step];
        let input = temporal_array(
            std::array::from_fn::<_, 7, _>(|i| Some(stamp(days[i], offsets[i]))),
            ty,
        );
        let source = (&timestamp, &input);
        year(&catalog, source);
        calendar(&catalog, "date", None, source, (&date, &columns), &cuts);
        for (unit, starts) in periods.into_iter().chain([("hour", days)]) {
            let expected = temporal_array(
                std::array::from_fn::<_, 7, _>(|i| {
                    let hour = if unit == "hour" && offsets[i] == end {
                        23
                    } else {
                        0
                    };
                    Some(stamp(starts[i], hour * (PICOS_PER_DAY / 24)))
                }),
                ty,
            );
            let unaligned = Value::Temporal(stamp(0, step));
            let cuts = [
                stamp(-1, end),
                stamp(0, 0),
                stamp(0, step),
                stamp(days[2], 0),
                stamp(days[2], end),
                stamp(days[3], 0),
                stamp(days[4], 0),
                stamp(days[6], 0),
            ]
            .map(Value::Temporal);
            let bound = calendar(
                &catalog,
                "date_trunc",
                Some(unit),
                source,
                (&timestamp, &expected),
                &cuts,
            );
            assert!(
                project(&bound, &timestamp, vec![Range::point(unaligned)])
                    .unwrap()
                    .is_empty()
            );
        }
    }
}

#[test]
fn unsupported_or_invalid_truncation_units_do_not_bind() {
    let catalog = installed();
    for ty in [
        FunctionValueType::new(DataType::Date32, true),
        temporal_type(T::Timestamp(P::DEFAULT)),
        temporal_type(T::TimestampWithTimeZone(P::DEFAULT)),
    ] {
        let arguments = args(&[text(9, DataType::Utf8), ty.clone()]);
        let call = CallCase::scalar(
            "date_trunc",
            &catalog,
            CallBinding::User("date_trunc"),
            &arguments,
        );
        let selected = call.bind(&CompileRecorder::new(None)).unwrap();
        for unit in ["foo", "minute", "second"] {
            assert!(bind(&catalog, &selected, Some(unit)).is_none());
        }
        let civil = ty.value_type().temporal() == Some(T::Timestamp(P::DEFAULT));
        assert_eq!(bind(&catalog, &selected, Some("hour")).is_some(), civil);
    }
}

#[test]
fn year_clips_partial_date32_years_and_keeps_the_gregorian_year_zero() {
    use std::ops::Bound::{Excluded, Included, Unbounded};
    let date = FunctionValueType::new(DataType::Date32, true);
    let bigint = FunctionValueType::new(DataType::Int64, true);
    let first = -5_877_641;
    let last = 5_881_580;
    let samples = dates([
        i32::MIN,
        day(first + 1, 1, 1),
        day(-1, 12, 31),
        day(0, 2, 29),
        day(1, 1, 1),
        day(last, 1, 1),
        i32::MAX,
    ]);
    let years = [first, first + 1, -1, 0, 1, last, last];
    let expected: ArrayRef = Arc::new(Int64Array::from(years.to_vec()));
    let bound = calendar(
        &installed(),
        "year",
        None,
        (&date, &samples),
        (&bigint, &expected),
        &[first - 1, first, -1, 0, 1, last, last + 1].map(Value::BigInt),
    );
    let both = project(
        &bound,
        &bigint,
        vec![
            Range::point(Value::BigInt(first)),
            Range::point(Value::BigInt(last)),
        ],
    )
    .unwrap();
    assert_eq!(
        both.ranges(),
        &[
            Range {
                low: Unbounded,
                high: Excluded(Value::Date(day(first + 1, 1, 1)))
            },
            Range {
                low: Included(Value::Date(day(last, 1, 1))),
                high: Unbounded
            },
        ]
    );
}
