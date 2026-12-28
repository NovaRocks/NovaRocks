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
use arrow_array::{Date32Array, Int32Array, TimestampMicrosecondArray};
use novarocks_scalar_types::{TemporalCarrier, TemporalType, TemporalValue};

pub(super) fn temporal_array<const N: usize>(
    values: [Option<TemporalValue>; N],
    ty: TemporalType,
) -> ArrayRef {
    let values = values
        .into_iter()
        .map(|value| value.map(|value| value.to_carrier(ty).unwrap()));
    match ty.carrier() {
        DataType::Int32 => Arc::new(Int32Array::from_iter(values.map(|value| {
            value.map(|carrier| match carrier {
                TemporalCarrier::I32(n) => n,
                _ => panic!("expected i32 carrier"),
            })
        }))),
        DataType::Int64 => Arc::new(Int64Array::from_iter(values.map(|value| {
            value.map(|carrier| match carrier {
                TemporalCarrier::I64(n) => n,
                _ => panic!("expected i64 carrier"),
            })
        }))),
        DataType::Timestamp(_, _) => {
            Arc::new(TimestampMicrosecondArray::from_iter(values.map(|value| {
                value.map(|carrier| {
                    let TemporalCarrier::TimestampMicros(micros) = carrier else {
                        panic!("expected short timestamp carrier");
                    };
                    micros
                })
            })))
        }
        DataType::FixedSizeBinary(width) => {
            let mut builder = FixedSizeBinaryBuilder::new(width);
            for value in values {
                match value {
                    None => builder.append_null(),
                    Some(TemporalCarrier::ZonedTime(raw)) => builder.append_value(raw).unwrap(),
                    Some(TemporalCarrier::Wide(raw)) => builder.append_value(raw).unwrap(),
                    Some(TemporalCarrier::ZonedTimestamp(raw)) => {
                        builder.append_value(raw).unwrap()
                    }
                    Some(other) => panic!("unexpected temporal carrier: {other:?}"),
                }
            }
            Arc::new(builder.finish())
        }
        other => panic!("unexpected temporal layout: {other:?}"),
    }
}

fn timestamp(micros: i64, fraction: u32) -> Option<V> {
    Some(V::Timestamp(TemporalMicros::new(micros, fraction).unwrap()))
}

#[test]
fn date_midnight_overflow_is_numeric_on_short_and_wide_timestamps() {
    let source = ty(DataType::Date32);
    let input: ArrayRef = Arc::new(Date32Array::from(vec![
        Some(0),
        Some(i32::MAX),
        None,
        Some(1),
        Some(i32::MIN),
        None,
    ]));
    for precision in [
        P::WHOLE_SECONDS,
        P::DEFAULT,
        P::MICROSECONDS,
        P::NANOSECONDS,
        P::PICOSECONDS,
    ] {
        let temporal = T::Timestamp(precision);
        let target = clock(temporal);
        let expected = temporal_array(
            [
                timestamp(0, 0),
                None,
                None,
                timestamp(86_400_000_000, 0),
                None,
                None,
            ],
            temporal,
        );
        let error = || ExpectedRow::RowError {
            reason: DataFailureReason::Domain(kernel_reason::NUMERIC_OUT_OF_RANGE),
            message: "Cannot cast temporal value: temporal value out of range",
            public_diagnostic: None,
        };
        use ExpectedRow::{SqlNull, Value};
        let automatic = catalog()
            .metadata()
            .resolve_bound_trusted(
                NAME,
                FunctionKind::Scalar,
                request(&argument(&source), &target),
                &CompileRecorder::new(None),
            )
            .unwrap();
        assert_eq!(
            automatic.selected.overload,
            ExactPattern::Conversion(Temporal).identity().unwrap()
        );
        check(
            Temporal,
            &source,
            &input,
            &target,
            &expected,
            &[Value, error(), SqlNull, Value, error(), SqlNull],
        );
        check(
            TryTemporal,
            &source,
            &input,
            &target,
            &expected,
            &[Value, SqlNull, SqlNull, Value, SqlNull, SqlNull],
        );
        let installed = catalog();
        let binding = |op| {
            let pair = prepare(op, &source, &target, ReportError);
            novarocks_functions::testkit::preimage::bind(&installed, pair.bound(), None)
        };
        assert!(!binding(Temporal).unwrap().total());
        assert!(binding(TryTemporal).is_none());
    }
}

#[test]
fn ordinary_and_try_parse_and_render_selected_text_under_both_layouts() {
    let precise = "1970-01-01 00:00:00.123456789";
    let values = vec![
        Some("not a timestamp"),
        Some(precise),
        Some(precise),
        Some("bad"),
        None,
    ];
    let temporal = T::Timestamp(P::NANOSECONDS);
    let target = clock(temporal);
    let expected = temporal_array([timestamp(123456, 789000), None, None], temporal);
    for input in [
        Arc::new(StringArray::from(values.clone())) as ArrayRef,
        Arc::new(StringViewArray::from(values)),
    ] {
        let text = ty(input.data_type().clone());
        let args = [EvaluatedArgument::Column(&input)];
        let selection = Selection::try_sparse(5, &[1, 3, 4]).unwrap();
        for op in [Temporal, TryTemporal] {
            let pair = prepare(op, &text, &target, ReportError);
            let mut execution = instance(&pair);
            let out = execution
                .evaluate_checked(selection, &args, &EvaluationRecorder::new(false, None))
                .unwrap();
            assert_eq!(out.values().to_data(), expected.to_data());
            if op == Temporal {
                let [error] = out.errors() else {
                    panic!("one selected syntax error")
                };
                assert_eq!(error.selected_ordinal(), 1);
                assert_eq!(
                    error.reason(),
                    DataFailureReason::Domain(kernel_reason::INVALID_CAST_ARGUMENT)
                );
            } else {
                assert!(out.errors().is_empty());
            }
            let rendered = run(
                &prepare(op, &target, &text, ReportError),
                EvaluatedArgument::Column(&expected),
                Selection::all(3),
            );
            let expected = vec![Some(precise), None, None];
            if text.data_type() == &DataType::Utf8View {
                assert_eq!(
                    rendered.to_data(),
                    StringViewArray::from(expected).to_data()
                );
            } else {
                assert_eq!(rendered.to_data(), StringArray::from(expected).to_data());
            }
        }
    }
}

#[test]
fn legacy_timestamp_and_precise_timestamp_round_once_and_keep_the_selected_purpose() {
    let legacy = ty(DataType::Timestamp(TimeUnit::Microsecond, None));
    let precise = T::Timestamp(P::NANOSECONDS);
    let wide = clock(precise);
    let input: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![
        Some(-1),
        None,
        Some(123456),
    ]));
    let expected = temporal_array([timestamp(-1, 0), None, timestamp(123456, 0)], precise);
    let values = temporal_array(
        [timestamp(999999, 500000), None, timestamp(123456, 499000)],
        precise,
    );
    for op in [Temporal, TryTemporal] {
        let output = run(
            &prepare(op, &legacy, &wide, ReportError),
            EvaluatedArgument::Column(&input),
            Selection::all(3),
        );
        assert_eq!(output.to_data(), expected.to_data());
        let output = run(
            &prepare(op, &wide, &legacy, ReportError),
            EvaluatedArgument::Column(&values),
            Selection::all(3),
        );
        assert_eq!(
            output.to_data(),
            TimestampMicrosecondArray::from(vec![Some(1000000), None, Some(123456)]).to_data()
        );
    }
    let narrow = clock(T::Timestamp(P::MICROSECONDS));
    let pair = prepare(TemporalWiden, &narrow, &wide, ReportError);
    assert_eq!(
        pair.call_effects().own_row_error,
        FunctionIntrinsicRowError::NoRowError
    );
    let output = run(&pair, EvaluatedArgument::Column(&input), Selection::all(3));
    assert_eq!(output.to_data(), expected.to_data());
    let dates = run(
        &prepare(Temporal, &wide, &ty(DataType::Date32), ReportError),
        EvaluatedArgument::Column(&expected),
        Selection::all(3),
    );
    assert_eq!(
        dates.to_data(),
        Date32Array::from(vec![Some(-1), None, Some(0)]).to_data()
    );
}

#[test]
fn zone_and_clock_read_only_declared_statement_facts() {
    let text = ty(DataType::Utf8View);
    for (ordinary, safe, kind, literal, value) in [
        (
            TemporalZone,
            TryTemporalZone,
            T::TimestampWithTimeZone(P::MICROSECONDS),
            "1970-01-01 00:00:01",
            V::TimestampWithTimeZone {
                instant: TemporalMicros::whole_micros(1_000_000),
                zone: TimeZoneKey::UTC,
            },
        ),
        (
            TemporalClock,
            TryTemporalClock,
            T::TimeWithTimeZone(P::WHOLE_SECONDS),
            "00:00:01",
            V::TimeWithTimeZone {
                picos: 1_000_000_000_000,
                offset_minutes: 0,
            },
        ),
    ] {
        let input: ArrayRef = Arc::new(StringViewArray::from(vec![literal, "invalid"]));
        let args = [EvaluatedArgument::Column(&input)];
        let expected = temporal_array([Some(value), None], kind);
        for op in [ordinary, safe] {
            let pair = prepare(op, &text, &clock(kind), ReportError);
            let mut execution = instance(&pair);
            let output = execution
                .evaluate_checked(
                    Selection::all(2),
                    &args,
                    &EvaluationRecorder::new(false, None),
                )
                .unwrap();
            assert_eq!(output.values().to_data(), expected.to_data());
            assert_eq!(output.errors().len(), usize::from(op == ordinary));
        }
    }
    let time = T::Time(P::WHOLE_SECONDS);
    let input = temporal_array([Some(V::Time(0))], time);
    let target = T::Timestamp(P::NANOSECONDS);
    let pair = prepare(TemporalClock, &clock(time), &clock(target), ReportError);
    let result = run(&pair, EvaluatedArgument::Column(&input), Selection::all(1));
    assert_eq!(
        result.to_data(),
        temporal_array([timestamp(86_400_000_000, 0)], target).to_data()
    );
}

#[test]
fn single_field_intervals_preserve_integer_units_and_sign() {
    for field in [IntervalField::Year, IntervalField::Day] {
        let kind = interval(field);
        let target = clock(kind);
        let expected = Int64Array::from(vec![Some(17), Some(-1), None]);
        for input in [
            Arc::new(Int32Array::from(vec![Some(17), Some(-1), None])) as ArrayRef,
            Arc::new(expected.clone()),
        ] {
            let values = run(
                &prepare(
                    Temporal,
                    &ty(input.data_type().clone()),
                    &target,
                    ReportError,
                ),
                EvaluatedArgument::Column(&input),
                Selection::all(3),
            );
            let output = run(
                &prepare(Temporal, &target, &ty(DataType::Int64), ReportError),
                EvaluatedArgument::Column(&values),
                Selection::all(3),
            );
            assert_eq!(output.to_data(), expected.to_data());
        }
    }
}

#[test]
fn try_does_not_absorb_unresolved_child_errors_or_opaque_parse_refusals() {
    let source = ty(DataType::Utf8View);
    let target = clock(T::Timestamp(P::NANOSECONDS));
    let pair = prepare(TryTemporal, &source, &target, ReportError);
    super::nested::assert_source_journal_refused(&pair, &source);
    for op in [Temporal, TryTemporal] {
        let pair = prepare(op, &source, &target, ReportError);
        for text in ["1970-01-01 00:00:00", "bad"] {
            check_parse_control(&pair, text, &format!("{}{text}", " ".repeat(32768)));
        }
    }
    let interval = prepare(
        TryTemporal,
        &source,
        &clock(interval(IntervalField::Day)),
        ReportError,
    );
    check_parse_control(&interval, "bad", &format!("bad{}", "1".repeat(32768)));
}
