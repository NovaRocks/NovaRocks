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

use super::temporal::temporal_array;
use super::*;
use arrow_array::Date32Array;
use novarocks_functions::{
    preimage::{BoundPreimage, Range, Value},
    testkit::preimage::{bind, check_comparisons, project},
};
use novarocks_scalar_types::{
    MAX_ZONED_TIMESTAMP_MILLIS, MIN_ZONED_TIMESTAMP_MILLIS, PICOS_PER_DAY, PICOS_PER_MICROSECOND,
    PICOS_PER_SECOND,
};
use std::ops::Bound::{Excluded, Included, Unbounded};

const PRECISIONS: [P; 5] = [
    P::WHOLE_SECONDS,
    P::DEFAULT,
    P::MICROSECONDS,
    P::NANOSECONDS,
    P::PICOSECONDS,
];

fn conversion(
    op: Conversion,
    (source, input): (&FunctionValueType, &ArrayRef),
    (target, expected): (&FunctionValueType, &ArrayRef),
    total: bool,
    cuts: &[Value],
) -> BoundPreimage {
    let catalog = catalog();
    let pattern = ExactPattern::Conversion(op);
    let args = argument(source);
    let function = pattern.function_id().unwrap();
    let id = pattern.identity().unwrap();
    let mut call = CallCase::scalar(
        NAME,
        &catalog,
        CallBinding::Exact {
            function: &function,
            overload: &id,
        },
        &args,
    );
    call.request.expected_result_type = Some(target);
    let runtime = [EvaluatedArgument::Column(input)];
    let rows = vec![ExpectedRow::Value; input.len()];
    let case = ScalarCase::new(call, rows.len(), &runtime, target, Some(expected), &rows);
    check_comparisons(&case, None, total, cuts)
}

fn stamp(picos: i128) -> V {
    V::Timestamp(TemporalMicros::from_picos(picos).unwrap())
}

#[test]
fn date_casts_compare_midnight_and_day_cuts_on_both_sides_of_the_epoch() {
    let day = i128::from(PICOS_PER_DAY);
    let days = [-106_751_991, -2, -1, 0, 1, 106_751_991];
    let date = ty(DataType::Date32);
    let dates: ArrayRef = Arc::new(Date32Array::from(days.to_vec()));
    for p in PRECISIONS {
        let ty = T::Timestamp(p);
        let ts = clock(ty);
        let step = i128::from(p.picosecond_step());
        let midnights = days.map(|d| Some(stamp(i128::from(d) * day)));
        let target = temporal_array(midnights, ty);
        let cuts = [
            -106_751_991 * day,
            -day,
            -step,
            0,
            step,
            day,
            106_751_991 * day,
        ]
        .map(|x| Value::Temporal(stamp(x)));
        let ordinary = conversion(Temporal, (&date, &dates), (&ts, &target), false, &cuts);
        assert!(
            project(&ordinary, &ts, vec![Range::point(cuts[2])])
                .unwrap()
                .is_empty()
        );
        let upper = project(
            &ordinary,
            &ts,
            vec![Range {
                low: Unbounded,
                high: Included(cuts[2]),
            }],
        )
        .unwrap();
        assert_eq!(
            upper.ranges(),
            &[Range {
                low: Unbounded,
                high: Included(Value::Date(-1))
            }]
        );

        let instants = [
            -106_751_991 * day,
            -day - step,
            -step,
            0,
            day + step,
            106_751_991 * day,
        ]
        .map(|x| Some(stamp(x)));
        let input = temporal_array(instants, ty);
        let days = [i32::MIN, -106_751_991, -1, 0, 1, 106_751_991, i32::MAX].map(Value::Date);
        conversion(Temporal, (&ts, &input), (&date, &dates), true, &days);
    }
}

fn widen<const N: usize>((source, target): (T, T), values: [V; N], cuts: &[V]) -> BoundPreimage {
    let inputs = temporal_array(values.map(Some), source);
    let expected = temporal_array(values.map(Some), target);
    let cuts = cuts
        .iter()
        .copied()
        .map(Value::Temporal)
        .collect::<Vec<_>>();
    conversion(
        TemporalWiden,
        (&clock(source), &inputs),
        (&clock(target), &expected),
        true,
        &cuts,
    )
}

#[test]
fn precision_widening_uses_sql_order_for_all_four_datetime_types() {
    for (p, q) in PRECISIONS
        .into_iter()
        .zip(PRECISIONS.into_iter().skip(1))
        .chain([(P::MICROSECONDS, P::new(7).unwrap())])
    {
        let step = p.picosecond_step();
        let fine = q.picosecond_step();
        let times = [0, step, 3600 * PICOS_PER_SECOND, PICOS_PER_DAY - step];
        let cuts = [
            0,
            fine,
            step,
            step + fine,
            PICOS_PER_DAY - step,
            PICOS_PER_DAY - fine,
        ];
        widen(
            (T::Time(p), T::Time(q)),
            times.map(V::Time),
            &cuts.map(V::Time),
        );

        let zoned = |picos, offset_minutes| V::TimeWithTimeZone {
            picos,
            offset_minutes,
        };
        let hour = 3600 * PICOS_PER_SECOND;
        let wrap = zoned(hour - step / 2, 60);
        let bound = widen(
            (T::TimeWithTimeZone(p), T::TimeWithTimeZone(q)),
            [
                zoned(0, 60),
                zoned(hour, 60),
                zoned(hour - step, 60),
                zoned(0, -60),
                zoned(PICOS_PER_DAY - hour, -60),
            ],
            &[
                wrap,
                zoned(0, 0),
                zoned(hour, 60),
                zoned(fine, -60),
                zoned(PICOS_PER_DAY - hour - fine, -60),
            ],
        );
        if p == P::WHOLE_SECONDS {
            // 00:59:59.5+01:00 is after the last UTC tick of TIME(0) WITH TIME ZONE.
            let ty = clock(T::TimeWithTimeZone(q));
            let v = Value::Temporal(wrap);
            let lt = project(
                &bound,
                &ty,
                vec![Range {
                    low: Unbounded,
                    high: Excluded(v),
                }],
            )
            .unwrap();
            assert_eq!(
                lt.ranges(),
                &[Range {
                    low: Unbounded,
                    high: Unbounded
                }]
            );
            let ge = project(
                &bound,
                &ty,
                vec![Range {
                    low: Included(v),
                    high: Unbounded,
                }],
            )
            .unwrap();
            assert!(ge.is_empty());
        }
        for zoned in [false, true] {
            let (source, target, min, past) = if zoned {
                let milli = i128::from(PICOS_PER_SECOND) / 1000;
                (
                    T::TimestampWithTimeZone(p),
                    T::TimestampWithTimeZone(q),
                    i128::from(MIN_ZONED_TIMESTAMP_MILLIS) * milli,
                    (i128::from(MAX_ZONED_TIMESTAMP_MILLIS) + 1) * milli,
                )
            } else {
                let micro = i128::from(PICOS_PER_MICROSECOND);
                (
                    T::Timestamp(p),
                    T::Timestamp(q),
                    i128::from(i64::MIN) * micro,
                    (i128::from(i64::MAX) + 1) * micro,
                )
            };
            let timestamp = |x, offset| {
                if zoned {
                    V::TimestampWithTimeZone {
                        instant: TemporalMicros::from_picos(x).unwrap(),
                        zone: TimeZoneKey::from_offset_minutes(offset).unwrap(),
                    }
                } else {
                    stamp(x)
                }
            };
            let first = |tick: i64| -((-min) / i128::from(tick)) * i128::from(tick);
            let last = |tick: i64| (past - 1) / i128::from(tick) * i128::from(tick);
            let values = [
                first(step),
                -i128::from(step),
                0,
                i128::from(step),
                last(step),
            ]
            .map(|x| timestamp(x, if x < 0 { -60 } else { 60 }));
            let cuts = [
                first(fine),
                first(step),
                -i128::from(fine),
                0,
                i128::from(fine),
                last(step),
                last(fine),
            ]
            .map(|x| timestamp(x, if x < 0 { 60 } else { -60 }));
            let bound = widen((source, target), values, &cuts);
            assert!(
                project(
                    &bound,
                    &clock(target),
                    vec![Range::point(Value::Temporal(cuts[4]))]
                )
                .unwrap()
                .is_empty()
            );
        }
    }
}

#[test]
fn lossy_timestamp_conversion_has_no_preimage() {
    let source = clock(T::Timestamp(P::NANOSECONDS));
    let target = clock(T::Timestamp(P::DEFAULT));
    let pair = prepare(Temporal, &source, &target, ReportError);
    assert!(bind(&catalog(), pair.bound(), None).is_none());
}
