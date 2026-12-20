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
use arrow_array::Float64Array;
use novarocks_functions::authoring::row::kernel_reason::INVALID_FUNCTION_ARGUMENT;
use novarocks_scalar_types::{IntervalField, IntervalQualifier};

fn day_time(precision: TemporalPrecision) -> TemporalType {
    TemporalType::Interval(
        IntervalQualifier::new(IntervalField::Day, IntervalField::Second, 9, precision).unwrap(),
    )
}

fn parse(
    layout: DataType,
    values: &[Option<&str>],
    micros: Vec<Option<i64>>,
    rows: &[ExpectedRow<'_>],
) -> u64 {
    let catalogue = installed();
    let input = strings(&layout, values.to_vec());
    let width = values.iter().flatten().map(|x| x.len()).max().unwrap();
    let arguments = argument(text(width as u32, layout));
    let output = temporal_type(day_time(TemporalPrecision::MICROSECONDS));
    let expected: ArrayRef = Arc::new(Int64Array::from(micros));
    let call = CallCase::scalar(
        "parse_duration",
        &catalogue,
        CallBinding::User("parse_duration"),
        &arguments,
    );
    let report = verify(ScalarCase::new(
        call,
        values.len(),
        &[EvaluatedArgument::Column(&input)],
        &output,
        Some(&expected),
        rows,
    ));
    borrowed_work(&report)
}

#[test]
fn duration_keeps_the_original_suffix_and_rounds_in_milliseconds() {
    let samples = [
        ("500000ns", 1),
        ("500us", 1),
        ("0.49999999999999994ms", 1),
        ("42.8ms", 43),
        ("1s", 1000),
        ("1m", 60000),
        ("1h", 3600000),
        ("1d", 86400000),
        ("1Dms", 1),
        (" 1 ms ", 1),
        ("0x1.8p1ms", 3),
        ("1e3ms", 1000),
        (".5ms", 1),
    ];
    for layout in [DataType::Utf8, DataType::Utf8View] {
        parse(
            layout,
            &samples.map(|(s, _)| Some(s)),
            samples.iter().map(|(_, v)| Some(*v * 1000_i64)).collect(),
            &vec![Value; samples.len()],
        );
    }
}

#[test]
fn duration_separates_bad_units_and_millisecond_range_from_microsecond_overflow() {
    parse(
        DataType::Utf8View,
        &[
            Some("1Dms "),
            None,
            Some("9223372036855s"),
            Some("99999999999999999999999999d"),
            Some("-1ms"),
            Some("7fortnights"),
            Some("2ms"),
        ],
        vec![None, None, None, None, None, None, Some(2000)],
        &[
            error(INVALID_FUNCTION_ARGUMENT, "Unknown time unit: Dms"),
            SqlNull,
            error(
                NUMERIC_OUT_OF_RANGE,
                "Duration exceeds interval range: 9223372036855s",
            ),
            error(
                INVALID_FUNCTION_ARGUMENT,
                "Duration is too large to represent in milliseconds",
            ),
            error(
                INVALID_FUNCTION_ARGUMENT,
                "duration is not a valid data duration string: -1ms",
            ),
            error(INVALID_FUNCTION_ARGUMENT, "Unknown time unit: fortnights"),
            Value,
        ],
    );
}

#[test]
fn long_duration_text_observes_lexical_checkpoints() {
    let check = |s| parse(DataType::Utf8, &[Some(s)], vec![Some(1000)], &[Value]);
    let long = format!("{}1ms", "0".repeat(4096));
    assert!(check(&long) > check("1ms"));
}

#[test]
fn total_milliseconds_truncates_the_signed_interval_once() {
    let catalogue = installed();
    for (precision, sub) in [
        (TemporalPrecision::MICROSECONDS, -999_000_000),
        (TemporalPrecision::PICOSECONDS, -999_999_999),
    ] {
        let ty = day_time(precision);
        let input = temporal_array(
            [
                Some(-1_123_000_000_000),
                Some(sub),
                Some(1_000_000_000),
                None,
            ]
            .map(|p| {
                p.map(|n| TemporalValue::IntervalDayTime(TemporalMicros::from_picos(n).unwrap()))
            }),
            ty,
        );
        let arguments = argument(temporal_type(ty));
        let expected: ArrayRef =
            Arc::new(Int64Array::from(vec![Some(-1123), Some(0), Some(1), None]));
        let call = CallCase::scalar(
            "to_milliseconds",
            &catalogue,
            CallBinding::User("to_milliseconds"),
            &arguments,
        );
        verify(ScalarCase::new(
            call,
            4,
            &[EvaluatedArgument::Column(&input)],
            &FunctionValueType::new(DataType::Int64, true),
            Some(&expected),
            &[Value, Value, Value, SqlNull],
        ));
    }
}

#[test]
fn seconds_round_after_abs_and_saturate_only_for_finite_input() {
    let catalogue = installed();
    let values: ArrayRef = Arc::new(Float64Array::from(vec![
        Some(-0.49),
        Some(0.49999999999999994),
        Some(-0.5),
        Some(3661.),
        Some(1e100),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        None,
        Some(120.),
    ]));
    let arguments = argument(FunctionValueType::new(DataType::Float64, true));
    let expected = strings(
        &DataType::Utf8View,
        vec![
            Some("0 seconds"),
            Some("0 seconds"),
            Some("1 second"),
            Some("1 hour, 1 minute, 1 second"),
            Some("15250284452471 weeks, 3 days, 15 hours, 30 minutes, 7 seconds"),
            None,
            None,
            None,
            None,
            Some("2 minutes"),
        ],
    );
    let call = CallCase::scalar(
        "human_readable_seconds",
        &catalogue,
        CallBinding::User("human_readable_seconds"),
        &arguments,
    );
    verify(ScalarCase::new(
        call,
        10,
        &[EvaluatedArgument::Column(&values)],
        &FunctionValueType::new(DataType::Utf8View, true),
        Some(&expected),
        &[
            Value,
            Value,
            Value,
            Value,
            Value,
            error(INVALID_FUNCTION_ARGUMENT, "Invalid argument found: NaN"),
            error(
                INVALID_FUNCTION_ARGUMENT,
                "Invalid argument found: Infinity",
            ),
            error(
                INVALID_FUNCTION_ARGUMENT,
                "Invalid argument found: -Infinity",
            ),
            SqlNull,
            Value,
        ],
    ));
}
