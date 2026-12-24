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

//! Whole-file proofs from one stored partition value. The values come from
//! records written by Iceberg Java 1.12.0 or are computed by hand.

use super::*;

const HOUR: i64 = 3_600_000_000;
const DAY: i64 = 24 * HOUR;

fn date(value: i32) -> ConnectorValue {
    ConnectorValue::Date(value)
}

fn timestamp(value: i64) -> ConnectorValue {
    ConnectorValue::TimestampMicros(value)
}

fn from(value: ConnectorValue) -> Domain {
    let kind = value.value_type();
    range(Bound::Inclusive(value), Bound::Unbounded, kind)
}

fn before(value: ConnectorValue) -> Domain {
    let kind = value.value_type();
    range(Bound::Unbounded, Bound::Exclusive(value), kind)
}

fn between(low: ConnectorValue, high: ConnectorValue) -> Domain {
    let kind = low.value_type();
    range(Bound::Inclusive(low), Bound::Exclusive(high), kind)
}

/// Widen the filtered column after its files were written.
fn promoted(source: TableMetadata, primitive: PrimitiveType) -> TableMetadata {
    let schema = Schema::builder()
        .with_fields([
            Arc::new(NestedField::optional(
                1,
                "other",
                PrimitiveType::Long.into(),
            )),
            Arc::new(NestedField::optional(2, "part", primitive.into())),
        ])
        .build()
        .unwrap();
    source
        .into_builder(None)
        .add_schema(schema)
        .unwrap()
        .set_current_schema(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata
}

fn one_value_file(partition: Option<Datum>, statistics: Option<Datum>) -> DataFile {
    let nulls = statistics.is_some().then_some((2, 0)).into_iter().collect();
    candidate(
        Struct::from_iter([partition.map(Into::into)]),
        2,
        (statistics.clone(), statistics),
        nulls,
        None,
    )
}

fn judged(base: &TableMetadata, domain: Domain, file: &DataFile) -> FileVerdict {
    let condition = frozen_condition(base, domain);
    verdict(
        &judge(&condition, base),
        base,
        base.default_partition_spec_id(),
        file,
    )
}

/// Judge `< bound` and `>= bound` with and without column statistics, where
/// `value` is the one source value in the file.
fn assert_sides(
    base: &TableMetadata,
    partition: Datum,
    value: Datum,
    bound: ConnectorValue,
    below: bool,
    without_statistics: bool,
) {
    let settled = if below {
        [FileVerdict::All, FileVerdict::None]
    } else {
        [FileVerdict::None, FileVerdict::All]
    };
    let unsettled = [FileVerdict::Partial, FileVerdict::Partial];
    for (statistics, expected) in [
        (
            None,
            if without_statistics {
                settled
            } else {
                unsettled
            },
        ),
        (Some(value), settled),
    ] {
        let file = one_value_file(Some(partition.clone()), statistics.clone());
        let actual =
            [before(bound.clone()), from(bound.clone())].map(|domain| judged(base, domain, &file));
        assert_eq!(
            actual, expected,
            "partition {partition}, statistics {statistics:?}, bound {bound:?}"
        );
    }
}

#[test]
fn a_wrapped_truncation_belongs_to_the_low_values() {
    let base = |width| conditional_metadata(PrimitiveType::Int, Some(Transform::Truncate(width)));
    for (width, partition, value, below, without_statistics) in [
        (10, 2_147_483_646, i32::MIN, true, true),
        (100, 2_147_483_600, i32::MAX, false, true),
        // The largest multiple below the maximum is above this point.
        (100, 2_147_483_596, i32::MIN, true, false),
    ] {
        assert_sides(
            &base(width),
            Datum::int(partition),
            Datum::int(value),
            ConnectorValue::Integer(100),
            below,
            without_statistics,
        );
    }
}

#[test]
fn a_wrapped_hour_and_a_fractional_negative_time_need_statistics() {
    for (transform, partition, value, bound, below) in [
        (
            Transform::Hour,
            Datum::int(i32::MIN),
            2_147_483_648 * HOUR,
            0,
            false,
        ),
        (Transform::Day, Datum::date(-2), -DAY + 999_999, -DAY, false),
        (
            Transform::Hour,
            Datum::int(-25),
            -DAY + 999_999,
            -DAY,
            false,
        ),
    ] {
        assert_sides(
            &conditional_metadata(PrimitiveType::Timestamp, Some(transform)),
            partition,
            Datum::timestamp_micros(value),
            timestamp(bound),
            below,
            false,
        );
    }
}

#[test]
fn ordinary_hours_and_months_prove_both_sides() {
    let hours = conditional_metadata(PrimitiveType::Timestamp, Some(Transform::Hour));
    for (day, below) in [(19_724, true), (20_455, false)] {
        assert_sides(
            &hours,
            Datum::int(day * 24),
            Datum::timestamp_micros(i64::from(day) * DAY),
            timestamp(20_454 * DAY),
            below,
            true,
        );
    }
    let months = conditional_metadata(PrimitiveType::Date, Some(Transform::Month));
    // An old writer stored December 1969 as month 0.
    for (partition, value, below, without_statistics) in [
        (0, -1, true, false),
        (-1, -17, true, true),
        (1, 31, false, true),
    ] {
        assert_sides(
            &months,
            Datum::int(partition),
            Datum::date(value),
            date(0),
            below,
            without_statistics,
        );
    }
}

#[test]
fn truncation_follows_every_writer_of_a_widened_column() {
    let transform = Transform::Truncate(1_500_000_000);
    let written_as_int = promoted(
        conditional_metadata(PrimitiveType::Int, Some(transform)),
        PrimitiveType::Long,
    );
    let bound = ConnectorValue::BigInt(1_500_000_000);
    // The Java sum overflows for the INT writer of the first file.
    for (partition, value, below, without_statistics) in [
        (1_294_967_296, 1_000_000_000, true, true),
        (1_500_000_000, 1_500_000_000, false, false),
    ] {
        assert_sides(
            &written_as_int,
            Datum::int(partition),
            Datum::int(value),
            bound.clone(),
            below,
            without_statistics,
        );
    }
    assert_sides(
        &conditional_metadata(PrimitiveType::Long, Some(transform)),
        Datum::long(3_000_000_000_i64),
        Datum::long(3_000_000_000_i64),
        bound,
        false,
        true,
    );
}

#[test]
fn a_condition_bound_before_promotion_covers_wider_values() {
    for transform in [Transform::Identity, Transform::Truncate(10)] {
        let source = conditional_metadata(PrimitiveType::Int, Some(transform));
        let condition = frozen_condition(&source, from(ConnectorValue::Integer(100)));
        let base = promoted(source, PrimitiveType::Long);
        let prepared = judge(&condition, &base);
        let value = Datum::long(5_000_000_000_i64);
        for statistics in [None, Some(value.clone())] {
            let file = one_value_file(Some(value.clone()), statistics);
            assert_eq!(
                verdict(&prepared, &base, base.default_partition_spec_id(), &file),
                FileVerdict::All
            );
        }
    }
}

#[test]
fn a_large_identity_set_is_exact() {
    let base = conditional_metadata(PrimitiveType::Int, Some(Transform::Identity));
    let points = (0..4096).map(|value| ConnectorValue::Integer(value * 2));
    let domain = Domain::new(
        ValueSet::of_values(ConnectorValueType::Integer, points.collect()).unwrap(),
        false,
    );
    for (value, expected) in [(4096, FileVerdict::All), (4097, FileVerdict::None)] {
        for statistics in [None, Some(Datum::int(value))] {
            let file = one_value_file(Some(Datum::int(value)), statistics);
            assert_eq!(judged(&base, domain.clone(), &file), expected);
        }
    }
}

#[test]
fn null_partitions_prove_null_conditions() {
    let kind = ConnectorValueType::Integer;
    let base = conditional_metadata(PrimitiveType::Int, Some(Transform::Truncate(1_500_000_000)));
    let null_file = |statistics: bool| {
        candidate(
            Struct::from_iter([None]),
            2,
            (None, None),
            statistics.then_some((2, 2)).into_iter().collect(),
            None,
        )
    };
    for statistics in [false, true] {
        let null_file = null_file(statistics);
        for (domain, expected) in [
            (
                Domain::single_value(ConnectorValue::Integer(0)).unwrap(),
                FileVerdict::None,
            ),
            (Domain::only_null(kind), FileVerdict::All),
            (Domain::not_null(kind), FileVerdict::None),
        ] {
            assert_eq!(judged(&base, domain, &null_file), expected);
        }
        let zero = one_value_file(Some(Datum::int(0)), statistics.then(|| Datum::int(7)));
        assert_eq!(
            judged(&base, Domain::only_null(kind), &zero),
            FileVerdict::None
        );
        assert_eq!(
            judged(&base, Domain::not_null(kind), &zero),
            FileVerdict::All
        );
    }
}

#[test]
fn nan_partition_settles_only_the_null_conditions() {
    let kind = ConnectorValueType::Double;
    let base = conditional_metadata(PrimitiveType::Double, Some(Transform::Identity));
    let file = one_value_file(Some(Datum::double(f64::NAN)), None);
    for (domain, expected) in [
        (Domain::only_null(kind), FileVerdict::None),
        (Domain::not_null(kind), FileVerdict::All),
        (from(ConnectorValue::Double(1.0)), FileVerdict::Partial),
        (
            Domain::single_value(ConnectorValue::Double(1.0)).unwrap(),
            FileVerdict::Partial,
        ),
    ] {
        assert_eq!(judged(&base, domain, &file), expected);
    }
}

#[test]
fn one_of_two_fields_on_the_column_is_enough() {
    let base = conditional_metadata(PrimitiveType::Timestamp, None);
    let spec = UnboundPartitionSpecBuilder::new()
        .add_partition_field(2, "part_bucket", Transform::Bucket(16))
        .unwrap()
        .add_partition_field(2, "part_day", Transform::Day)
        .unwrap();
    let base = base
        .into_builder(None)
        .add_partition_spec(spec.build())
        .unwrap()
        .set_default_partition_spec(-1)
        .unwrap()
        .build()
        .unwrap()
        .metadata;
    let domain = between(timestamp(20_454 * DAY), timestamp(20_455 * DAY));
    for (day, expected) in [(20_454, FileVerdict::All), (20_455, FileVerdict::None)] {
        let file = candidate(
            Struct::from_iter([Some(Datum::int(3).into()), Some(Datum::date(day).into())]),
            2,
            (None, None),
            vec![],
            None,
        );
        assert_eq!(judged(&base, domain.clone(), &file), expected);
    }
}

#[test]
fn columns_combine_as_a_conjunction() {
    let base = conditional_metadata(PrimitiveType::Int, Some(Transform::Identity));
    let schema = base.current_schema();
    let columns = [
        (1, Domain::single_value(ConnectorValue::BigInt(1)).unwrap()),
        (2, Domain::single_value(ConnectorValue::Integer(7)).unwrap()),
    ]
    .into_iter()
    .map(|(id, domain)| {
        let field = schema.field_by_id(id).unwrap();
        (IcebergColumnHandle::base_column(field).unwrap(), domain)
    })
    .collect();
    let domains = TupleDomain::with_column_domains(columns).unwrap();
    let condition = DeleteCondition::from_enforced(schema, &domains).unwrap();
    let prepared = judge(&condition, &base);
    // Nothing is known about the first column.
    for (value, expected) in [(7, FileVerdict::Partial), (8, FileVerdict::None)] {
        let file = one_value_file(Some(Datum::int(value)), None);
        assert_eq!(
            verdict(&prepared, &base, base.default_partition_spec_id(), &file),
            expected
        );
    }
}

/// One comparison is settled by the partition and the other by statistics.
#[test]
fn partition_and_statistics_settle_different_comparisons() {
    let months = conditional_metadata(PrimitiveType::Date, Some(Transform::Month));
    let file = |lower: Option<i32>, upper: Option<i32>| {
        candidate(
            Struct::from_iter([Some(Datum::int(0).into())]),
            2,
            (lower.map(Datum::date), upper.map(Datum::date)),
            vec![(2, 0)],
            None,
        )
    };
    let january = || between(date(0), date(31));
    for (file, expected) in [
        (file(Some(14), None), FileVerdict::All),
        (file(None, Some(14)), FileVerdict::Partial),
        // An old writer stored 1969-12-15 as month 0.
        (file(None, Some(-17)), FileVerdict::None),
    ] {
        assert_eq!(judged(&months, january(), &file), expected);
    }
    let kind = ConnectorValueType::Date;
    let outside = Domain::new(
        ValueSet::of_ranges(
            kind,
            vec![
                Range::try_new(kind, Bound::Unbounded, Bound::Exclusive(date(-214))).unwrap(),
                Range::try_new(kind, Bound::Inclusive(date(0)), Bound::Unbounded).unwrap(),
            ],
        )
        .unwrap(),
        false,
    );
    assert_eq!(
        judged(&months, outside, &file(None, Some(-17))),
        FileVerdict::None
    );
}

#[test]
fn thousands_of_ranges_are_settled_by_the_partition() {
    let base = conditional_metadata(PrimitiveType::Int, Some(Transform::Truncate(10)));
    let kind = ConnectorValueType::Integer;
    let ranges = (0..4096)
        .map(|index| {
            let low = ConnectorValue::Integer(index * 20);
            let high = ConnectorValue::Integer(index * 20 + 10);
            Range::try_new(kind, Bound::Inclusive(low), Bound::Exclusive(high)).unwrap()
        })
        .collect();
    let domain = Domain::new(ValueSet::of_ranges(kind, ranges).unwrap(), false);
    for (partition, expected) in [(0, FileVerdict::All), (10, FileVerdict::None)] {
        let file = one_value_file(Some(Datum::int(partition)), None);
        assert_eq!(judged(&base, domain.clone(), &file), expected);
    }
}
