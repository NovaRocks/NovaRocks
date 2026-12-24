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

//! The projected values themselves are not visible through manifest or file
//! selection. Expected partition values are hand computed, published hash
//! vectors, or values recorded from the Iceberg Java 1.12.0 writer.

use super::*;

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

fn ts(micros: i64) -> ConnectorValue {
    ConnectorValue::TimestampMicros(micros)
}

fn int(value: i32) -> ConnectorValue {
    ConnectorValue::Integer(value)
}

fn long(value: i64) -> ConnectorValue {
    ConnectorValue::BigInt(value)
}

fn date(days: i32) -> ConnectorValue {
    ConnectorValue::Date(days)
}

fn text(value: &str) -> ConnectorValue {
    ConnectorValue::Varchar(value.into())
}

fn decimal(unscaled: i128) -> ConnectorValue {
    ConnectorValue::try_decimal(unscaled, 3, 0).unwrap()
}

const DECIMAL: PrimitiveType = PrimitiveType::Decimal {
    precision: 3,
    scale: 0,
};

fn between(low: Bound, high: Bound) -> Domain {
    let ty = low.value().or(high.value()).unwrap().value_type();
    let range = Range::try_new(ty, low, high).unwrap();
    Domain::new(ValueSet::of_ranges(ty, vec![range]).unwrap(), false)
}

fn at_least(value: ConnectorValue) -> Domain {
    between(Bound::Inclusive(value), Bound::Unbounded)
}

fn above(value: ConnectorValue) -> Domain {
    between(Bound::Exclusive(value), Bound::Unbounded)
}

fn at_most(value: ConnectorValue) -> Domain {
    between(Bound::Unbounded, Bound::Inclusive(value))
}

fn below(value: ConnectorValue) -> Domain {
    between(Bound::Unbounded, Bound::Exclusive(value))
}

fn points(values: impl IntoIterator<Item = ConnectorValue>) -> Domain {
    let values: Vec<_> = values.into_iter().collect();
    Domain::new(
        ValueSet::of_values(values[0].value_type(), values).unwrap(),
        false,
    )
}

fn result_type(transform: Transform, declared: &PrimitiveType) -> PrimitiveType {
    match transform.result_type(&Type::Primitive(declared.clone())) {
        Ok(Type::Primitive(result)) => result,
        other => panic!("unexpected result type {other:?}"),
    }
}

fn project(transform: Transform, declared: &PrimitiveType, source: &Domain) -> Domain {
    let partition = result_type(transform, declared);
    project_partition(transform, declared, FormatVersion::V3, &partition, source)
        .unwrap()
        .expect("the transform can be projected")
}

fn holds(domain: &Domain, value: &ConnectorValue) -> bool {
    domain.values().contains_value(value).unwrap()
}

/// Closed intervals of an integral partition type.
fn spans(domain: &Domain) -> Vec<Span> {
    domain
        .values()
        .ranges()
        .iter()
        .map(|range| {
            let end = |bound: &Bound| match bound {
                Bound::Inclusive(value) => integral(value).unwrap(),
                other => panic!("expected a closed bound, found {other:?}"),
            };
            (end(range.low()), end(range.high()))
        })
        .collect()
}

const INT_MIN: i128 = i32::MIN as i128;
const INT_MAX: i128 = i32::MAX as i128;

#[test]
fn every_condition_on_a_written_value_keeps_its_partition() {
    use PrimitiveType::{Date, Int, Long, Timestamp};
    use Transform::{Bucket, Day, Hour, Month, Truncate, Year};
    let last_second = 999_999;
    // (transform, declared type, source value, written values, never written)
    let samples = [
        (
            Hour,
            Timestamp,
            ts(493_833 * HOUR),
            vec![int(493_833)],
            int(493_834),
        ),
        (
            Hour,
            Timestamp,
            ts(7_730_941_132_800_000_000),
            vec![int(i32::MIN)],
            int(0),
        ),
        // One too high in Java 0.10.0 and earlier.
        (
            Day,
            Timestamp,
            ts(-DAY - 500_000),
            vec![date(-2), date(-1)],
            date(0),
        ),
        (Day, Date, date(-2), vec![date(-2)], date(-1)),
        (Month, Date, date(-1), vec![int(-1), int(0)], int(1)),
        (Year, Date, date(-1), vec![int(-1), int(0)], int(1)),
        // One too low in Java 1.12.0.
        (
            Day,
            Timestamp,
            ts(-DAY + last_second),
            vec![date(-1), date(-2)],
            date(-3),
        ),
        (
            Hour,
            Timestamp,
            ts(-DAY + last_second),
            vec![int(-24), int(-25)],
            int(-26),
        ),
        (
            Month,
            Timestamp,
            ts(-31 * DAY + last_second),
            vec![int(-1), int(-2)],
            int(-3),
        ),
        (
            Year,
            Timestamp,
            ts(-365 * DAY + last_second),
            vec![int(-1), int(-2)],
            int(-3),
        ),
        (Truncate(10), Int, int(-1), vec![int(-10)], int(0)),
        (
            Truncate(10),
            Int,
            int(i32::MIN),
            vec![int(2_147_483_646)],
            int(-2_147_483_640),
        ),
        (
            Truncate(100),
            Int,
            int(i32::MIN),
            vec![int(2_147_483_596)],
            int(2_147_483_600),
        ),
        (
            Truncate(100),
            Int,
            int(i32::MAX),
            vec![int(2_147_483_600)],
            int(2_147_483_596),
        ),
        (
            Truncate(10),
            Long,
            long(i64::from(i32::MIN)),
            vec![long(2_147_483_646), long(-2_147_483_650)],
            long(0),
        ),
        (
            Truncate(1_500_000_000),
            Long,
            long(1_000_000_000),
            vec![long(1_294_967_296), long(0)],
            long(1_500_000_000),
        ),
        (
            Truncate(10),
            DECIMAL,
            decimal(-5),
            vec![decimal(-10)],
            decimal(0),
        ),
        (Bucket(16), Long, long(34), vec![int(3)], int(4)),
        (Bucket(16), Long, long(1001), vec![int(3)], int(4)),
        (Bucket(16), Int, int(42), vec![int(14)], int(4)),
    ];
    for (transform, declared, value, written, never) in samples {
        for condition in [
            points([value.clone()]),
            at_least(value.clone()),
            at_most(value.clone()),
        ] {
            let projected = project(transform, &declared, &condition);
            for partition in &written {
                assert!(
                    holds(&projected, partition),
                    "{transform} of {value:?} lost {partition:?}: {projected:?}"
                );
            }
        }
        let exact = project(transform, &declared, &points([value.clone()]));
        assert!(
            !holds(&exact, &never),
            "{transform} of {value:?} kept {never:?}"
        );
    }
}

#[test]
fn hours_outside_int_return_as_a_contiguous_interval() {
    let nine = 493_833 * HOUR;
    let hour = |condition| {
        spans(&project(
            Transform::Hour,
            &PrimitiveType::Timestamp,
            &condition,
        ))
    };
    assert_eq!(
        hour(at_least(ts(nine))),
        [(INT_MIN, -1_732_919_508), (493_833, INT_MAX)]
    );
    assert_eq!(
        hour(below(ts(nine))),
        [(INT_MIN, 493_832), (1_732_919_506, INT_MAX)]
    );
    // Nanosecond timestamps never leave the range.
    let nanos = ConnectorValue::TimestampNanos(nine * 1000);
    let hour = |condition| {
        spans(&project(
            Transform::Hour,
            &PrimitiveType::TimestampNs,
            &condition,
        ))
    };
    assert_eq!(hour(at_least(nanos.clone())), [(493_833, 2_562_047)]);
    assert_eq!(hour(below(nanos)), [(-2_562_049, 493_832)]);
}

#[test]
fn calendar_ends_move_only_for_shifted_negative_ordinals() {
    let contains = |transform, declared: PrimitiveType, condition: Domain, value| {
        holds(&project(transform, &declared, &condition), &value)
    };
    use PrimitiveType::{Date, Timestamp};
    use Transform::{Day, Hour, Month, Year};
    for transform in [Month, Year] {
        let before = below(date(0));
        assert!(contains(transform, Date, before.clone(), int(-1)));
        assert!(contains(transform, Date, before.clone(), int(0)));
        assert!(!contains(transform, Date, before, int(1)));
        assert!(!contains(transform, Date, at_least(date(0)), int(-1)));
        // DATE values were never stored one too low.
        for start in [-31, -365] {
            let start = at_least(date(start));
            let low = if transform == Month && start == at_least(date(-365)) {
                -12
            } else {
                -1
            };
            assert!(contains(transform, Date, start.clone(), int(low)));
            assert!(!contains(transform, Date, start, int(low - 1)));
        }
    }
    for (transform, days, low) in [
        (Day, 1, date(-2)),
        (Hour, 1, int(-25)),
        (Month, 31, int(-2)),
        (Year, 365, int(-2)),
    ] {
        let start = at_least(ts(-days * DAY));
        assert!(contains(transform, Timestamp, start, low));
    }

    // 2026-05-03 is day 20576.
    let midnight = ts(20_576 * DAY);
    assert!(contains(
        Day,
        Timestamp,
        below(midnight.clone()),
        date(20_575)
    ));
    assert!(!contains(
        Day,
        Timestamp,
        below(midnight.clone()),
        date(20_576)
    ));
    assert!(contains(Day, Timestamp, at_most(midnight), date(20_576)));

    // 2026-01-01 is day 20454. One end of an open range has no calendar date,
    // which releases only that end.
    let new_year = ts(20_454 * DAY);
    for (transform, ordinal) in [(Year, 56), (Month, 672)] {
        let from = at_least(new_year.clone());
        assert!(contains(transform, Timestamp, from.clone(), int(ordinal)));
        assert!(!contains(
            transform,
            Timestamp,
            from.clone(),
            int(ordinal - 1)
        ));
        assert!(contains(transform, Timestamp, from, int(i32::MAX)));
        let until = below(new_year.clone());
        assert!(contains(
            transform,
            Timestamp,
            until.clone(),
            int(ordinal - 1)
        ));
        assert!(!contains(transform, Timestamp, until.clone(), int(ordinal)));
        assert!(contains(transform, Timestamp, until, int(i32::MIN)));
    }
}

#[test]
fn truncated_integers_wrap_one_multiple_and_follow_each_writer_width() {
    let truncate = |width, declared: PrimitiveType, condition| {
        spans(&project(Transform::Truncate(width), &declared, &condition))
    };
    assert_eq!(
        truncate(10, PrimitiveType::Int, below(int(100))),
        [(-2_147_483_640, 90), (2_147_483_646, 2_147_483_646)]
    );
    assert_eq!(
        truncate(100, PrimitiveType::Int, below(int(100))),
        [(-2_147_483_600, 0), (2_147_483_596, 2_147_483_596)]
    );
    assert_eq!(
        truncate(10, PrimitiveType::Long, below(long(100))),
        [
            (-9_223_372_036_854_775_800, 90),
            (2_147_483_646, 2_147_483_646),
            (9_223_372_036_854_775_806, 9_223_372_036_854_775_806),
        ]
    );
    // The condition was bound before the column became BIGINT.
    let widened = project(
        Transform::Truncate(10),
        &PrimitiveType::Long,
        &at_least(int(100)),
    );
    assert!(holds(&widened, &long(5_000_000_000)));
    assert!(!holds(&widened, &long(90)));

    let wide = 1_500_000_000;
    assert_eq!(
        truncate(wide, PrimitiveType::Long, points([long(1_000_000_000)])),
        [(0, 0), (1_294_967_296, 1_294_967_296)]
    );
    // The Java sum can wrap inside this range. It still yields an INT.
    assert_eq!(
        truncate(wide, PrimitiveType::Int, at_least(int(0))),
        [(INT_MIN, INT_MAX)]
    );
    let below_width = project(
        Transform::Truncate(wide),
        &PrimitiveType::Long,
        &below(long(1_500_000_000)),
    );
    for (value, kept) in [(3_000_000_000, false), (1_294_967_296, true), (0, true)] {
        assert_eq!(holds(&below_width, &long(value)), kept);
    }

    let precise = |condition| project(Transform::Truncate(10), &DECIMAL, &condition);
    let released = precise(between(
        Bound::Inclusive(decimal(-999)),
        Bound::Inclusive(decimal(5)),
    ));
    let [range] = released.values().ranges() else {
        panic!("expected one range, found {released:?}");
    };
    assert_eq!(
        (range.low(), range.high()),
        (&Bound::Unbounded, &Bound::Inclusive(decimal(0)))
    );
}

#[test]
fn text_and_binary_prefixes_keep_an_open_bound_only_when_complete() {
    let prefix = |condition| {
        let projected = project(Transform::Truncate(2), &PrimitiveType::String, &condition);
        let range = projected.values().ranges()[0].clone();
        (range.low().clone(), range.high().clone())
    };
    let open = Bound::Unbounded;
    assert_eq!(
        prefix(above(text("ab"))),
        (Bound::Inclusive(text("ab")), open.clone())
    );
    assert_eq!(
        prefix(above(text("a"))),
        (Bound::Exclusive(text("a")), open.clone())
    );
    assert_eq!(
        prefix(below(text("abc"))),
        (open.clone(), Bound::Inclusive(text("ab")))
    );
    assert_eq!(
        prefix(at_least(text("日本語"))),
        (Bound::Inclusive(text("日本")), open)
    );
    let bytes = |value: &[u8]| ConnectorValue::Varbinary(value.into());
    let projected = project(
        Transform::Truncate(2),
        &PrimitiveType::Binary,
        &points([bytes(&[0xff, 0xfe, 0x01])]),
    );
    assert!(holds(&projected, &bytes(&[0xff, 0xfe])));
    assert!(!holds(&projected, &bytes(&[0xff, 0xff])));
}

#[test]
fn bucket_points_are_deduplicated_and_a_range_releases_the_field() {
    let bucket = |condition| project(Transform::Bucket(16), &PrimitiveType::Long, &condition);
    assert_eq!(
        spans(&bucket(points([34, 1001, 42].map(long)))),
        [(3, 3), (14, 14)]
    );
    assert_eq!(
        bucket(points((0..MAX_VALUE_SET_RANGES as i64).map(long)))
            .values()
            .ranges()
            .len(),
        16
    );
    for null_allowed in [false, true] {
        let mixed = points([long(34)]).union(&at_least(long(100))).unwrap();
        let mixed = Domain::new(mixed.values().clone(), null_allowed);
        let released = bucket(mixed);
        assert!(released.values().is_all());
        assert_eq!(released.null_allowed(), null_allowed);
    }
}

#[test]
fn a_released_field_still_separates_null_from_values() {
    let wide = Transform::Truncate(1_500_000_000);
    let ty = ConnectorValueType::Integer;
    assert_eq!(
        project(wide, &PrimitiveType::Int, &Domain::only_null(ty)),
        Domain::only_null(ty)
    );
    assert_eq!(
        project(wide, &PrimitiveType::Int, &Domain::not_null(ty)),
        Domain::not_null(ty)
    );

    let released = Domain::not_null(ConnectorValueType::Integer);
    // The stored partition type cannot hold this writer's result.
    assert_eq!(
        project_partition(
            Transform::Identity,
            &PrimitiveType::Long,
            FormatVersion::V3,
            &PrimitiveType::Int,
            &points([long(7)]),
        )
        .unwrap(),
        Some(released.clone())
    );
    // A DATE condition has no stable meaning after promotion to TIMESTAMP.
    assert_eq!(
        project(
            Transform::Hour,
            &PrimitiveType::Timestamp,
            &points([date(1)])
        ),
        released
    );
    // TIMESTAMP and DATE hash the same midnight differently, so this many
    // points leave more buckets than a value set can hold.
    let midnights = points((0..MAX_VALUE_SET_RANGES as i64).map(|day| ts(day * DAY)));
    assert_eq!(
        project(
            Transform::Bucket(i32::MAX as u32),
            &PrimitiveType::Timestamp,
            &midnights
        ),
        released
    );
}

#[test]
fn transforms_without_a_known_result_have_no_projection() {
    for (transform, declared) in [
        (Transform::Void, PrimitiveType::Int),
        (Transform::Unknown, PrimitiveType::Int),
        (Transform::Bucket(0), PrimitiveType::Int),
        (Transform::Hour, PrimitiveType::Date),
    ] {
        assert_eq!(
            project_partition(
                transform,
                &declared,
                FormatVersion::V3,
                &PrimitiveType::Int,
                &Domain::only_null(ConnectorValueType::Integer),
            )
            .unwrap(),
            None
        );
    }
}

#[test]
fn a_timestamp_condition_reaches_date_writers_in_whole_days() {
    // 2026-05-02 12:00 admits DATE values from 2026-05-03. The projection of
    // the timestamp itself always covers this part, so it is checked here.
    let from_noon = at_least(ts(20_575 * DAY + 12 * HOUR));
    assert_eq!(
        writer_span(
            &from_noon.values().ranges()[0],
            &PrimitiveType::Timestamp,
            &PrimitiveType::Date
        ),
        Some((20_576, INT_MAX))
    );
}
