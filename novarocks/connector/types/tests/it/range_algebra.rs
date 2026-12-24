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

use novarocks_connector_types::{
    Bound, ConnectorErrorKind, ConnectorValue, ConnectorValueRef, ConnectorValueType, Domain,
    MAX_CONNECTOR_VALUE_BYTES, MAX_TUPLE_DOMAIN_COLUMNS, MAX_VALUE_SET_RANGES, Range, TupleDomain,
    ValueSet,
};
use novarocks_scalar_types::{PICOS_PER_MINUTE, TemporalPrecision, TemporalType, TemporalValue};
use std::cmp::Ordering;
use std::collections::BTreeMap;

fn big_int(value: i64) -> ConnectorValue {
    ConnectorValue::BigInt(value)
}

fn range(low: i64, low_inclusive: bool, high: i64, high_inclusive: bool) -> Range {
    Range::try_new(
        ConnectorValueType::BigInt,
        if low_inclusive {
            Bound::Inclusive(big_int(low))
        } else {
            Bound::Exclusive(big_int(low))
        },
        if high_inclusive {
            Bound::Inclusive(big_int(high))
        } else {
            Bound::Exclusive(big_int(high))
        },
    )
    .expect("valid range")
}

#[test]
fn all_and_none_are_distinct_and_absorbing() {
    let all = ValueSet::all(ConnectorValueType::BigInt);
    let none = ValueSet::none(ConnectorValueType::BigInt);
    assert!(all.is_all() && !all.is_none());
    assert!(none.is_none() && !none.is_all());
    assert!(all.intersect(&none).expect("typed").is_none());
    assert!(all.union(&none).expect("typed").is_all());
}

#[test]
fn overlapping_and_touching_ranges_merge_but_gaps_do_not() {
    let touching = ValueSet::of_ranges(
        ConnectorValueType::BigInt,
        vec![range(1, true, 2, true), range(2, false, 3, true)],
    )
    .expect("typed");
    assert_eq!(touching.ranges().len(), 1);

    let gapped = ValueSet::of_ranges(
        ConnectorValueType::BigInt,
        vec![range(1, true, 2, false), range(2, false, 3, true)],
    )
    .expect("typed");
    assert_eq!(gapped.ranges().len(), 2);
}

#[test]
fn discrete_values_round_trip_as_unit_ranges() {
    let values = ValueSet::of_values(
        ConnectorValueType::BigInt,
        vec![big_int(7), big_int(3), big_int(7)],
    )
    .expect("typed");
    let discrete = values.discrete_values().expect("all unit ranges");
    assert_eq!(discrete.len(), 2);
    assert!(values.contains_value(&big_int(3)).expect("typed"));
    assert!(!values.contains_value(&big_int(4)).expect("typed"));
}

#[test]
fn intersect_of_ranges_keeps_only_the_overlap() {
    let left = ValueSet::of_ranges(ConnectorValueType::BigInt, vec![range(1, true, 10, true)])
        .expect("typed");
    let right = ValueSet::of_ranges(ConnectorValueType::BigInt, vec![range(5, false, 20, true)])
        .expect("typed");
    let intersected = left.intersect(&right).expect("typed");
    assert_eq!(intersected.ranges().len(), 1);
    assert!(!intersected.contains_value(&big_int(5)).expect("typed"));
    assert!(intersected.contains_value(&big_int(6)).expect("typed"));
    assert!(intersected.contains_value(&big_int(10)).expect("typed"));
    assert!(!intersected.contains_value(&big_int(11)).expect("typed"));
}

#[test]
fn nullability_is_tracked_separately_from_values() {
    let only_null = Domain::only_null(ConnectorValueType::BigInt);
    assert!(!only_null.is_none());
    assert!(only_null.null_allowed());
    let not_null = Domain::not_null(ConnectorValueType::BigInt);
    assert!(!not_null.null_allowed());
    assert!(only_null.intersect(&not_null).expect("typed").is_none());
}

#[test]
fn value_sets_of_different_types_do_not_combine() {
    let left = ValueSet::all(ConnectorValueType::BigInt);
    let right = ValueSet::all(ConnectorValueType::Integer);
    assert!(left.intersect(&right).is_err());
    assert!(left.union(&right).is_err());
}

#[test]
fn empty_ranges_are_rejected_at_construction() {
    assert!(
        Range::try_new(
            ConnectorValueType::BigInt,
            Bound::Inclusive(big_int(5)),
            Bound::Inclusive(big_int(4)),
        )
        .is_err()
    );
    assert!(
        Range::try_new(
            ConnectorValueType::BigInt,
            Bound::Exclusive(big_int(5)),
            Bound::Exclusive(big_int(5)),
        )
        .is_err()
    );
}

#[test]
fn tuple_domain_none_absorbs_and_all_is_empty() {
    let mut domains = BTreeMap::new();
    domains.insert(1_u32, Domain::none(ConnectorValueType::BigInt));
    let tuple = TupleDomain::with_column_domains(domains).expect("bounded");
    assert!(tuple.is_none());
    assert!(TupleDomain::<u32>::all().is_all());
    assert!(
        TupleDomain::<u32>::all()
            .intersect(&TupleDomain::none())
            .expect("typed")
            .is_none()
    );
}

#[test]
fn tuple_domain_normalizes_mixed_constraints_and_keeps_limit_precedence() {
    let constrained = Domain::single_value(big_int(7)).unwrap();
    let tuple = TupleDomain::with_column_domains(BTreeMap::from([
        (0_u32, Domain::all(ConnectorValueType::BigInt)),
        (u32::MAX, constrained.clone()),
    ]))
    .unwrap();
    assert_eq!(
        tuple.domains().unwrap(),
        &BTreeMap::from([(u32::MAX, constrained)])
    );
    assert!(
        TupleDomain::with_column_domains(BTreeMap::from([(
            0_u32,
            Domain::all(ConnectorValueType::BigInt)
        ),]))
        .unwrap()
        .is_all()
    );
    let oversized = (0..=MAX_TUPLE_DOMAIN_COLUMNS as u32)
        .map(|id| (id, Domain::none(ConnectorValueType::BigInt)))
        .collect();
    assert_eq!(
        TupleDomain::with_column_domains(oversized)
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}

#[test]
fn tuple_domain_intersect_conjoins_per_column() {
    let mut left_domains = BTreeMap::new();
    left_domains.insert(
        1_u32,
        Domain::new(
            ValueSet::of_ranges(ConnectorValueType::BigInt, vec![range(1, true, 10, true)])
                .expect("typed"),
            false,
        ),
    );
    let mut right_domains = BTreeMap::new();
    right_domains.insert(
        1_u32,
        Domain::new(
            ValueSet::of_ranges(ConnectorValueType::BigInt, vec![range(20, true, 30, true)])
                .expect("typed"),
            false,
        ),
    );
    let left = TupleDomain::with_column_domains(left_domains).expect("bounded");
    let right = TupleDomain::with_column_domains(right_domains).expect("bounded");
    assert!(left.intersect(&right).expect("typed").is_none());
}

#[test]
fn sorted_ranges_preserve_open_ends_gaps_and_unbounded_intervals() {
    let ty = ConnectorValueType::BigInt;
    let mut cases = Vec::new();
    for mask in 0u32..16 {
        let bound = |bit: u32, x| {
            if mask & (1 << bit) == 0 {
                Bound::Exclusive(big_int(x))
            } else {
                Bound::Inclusive(big_int(x))
            }
        };
        cases.push(
            ValueSet::of_ranges(
                ty,
                vec![
                    Range::try_new(ty, Bound::Unbounded, bound(0, -3)).unwrap(),
                    Range::try_new(ty, bound(1, -3), bound(2, 0)).unwrap(),
                    Range::try_new(ty, bound(3, 2), Bound::Unbounded).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    cases.push(ValueSet::none(ty));
    cases.push(ValueSet::of_values(ty, (-4..5).map(big_int).collect()).unwrap());
    let linear = |set: &ValueSet, v: &ConnectorValue| {
        set.ranges()
            .iter()
            .any(|range| range.contains_value(v).unwrap())
    };
    for a in &cases {
        for b in &cases {
            let intersection = a.intersect(b).unwrap();
            let union = a.union(b).unwrap();
            assert_eq!(a.overlaps(b).unwrap(), !intersection.is_none());
            assert_eq!(intersection, b.intersect(a).unwrap());
            assert_eq!(union, b.union(a).unwrap());
            for x in -6..=6 {
                let v = big_int(x);
                let (l, r) = (linear(a, &v), linear(b, &v));
                assert_eq!(a.contains_value(&v).unwrap(), l);
                assert_eq!(intersection.contains_value(&v).unwrap(), l && r);
                assert_eq!(union.contains_value(&v).unwrap(), l || r);
            }
        }
    }
}

#[test]
fn merging_counts_completed_ranges_instead_of_input_bounds() {
    let ty = ConnectorValueType::BigInt;
    let n = MAX_VALUE_SET_RANGES as i64;
    let set = ValueSet::of_values(ty, (0..n).map(big_int).collect()).unwrap();
    assert_eq!(set.union(&set).unwrap(), set);
    assert_eq!(set.intersect(&set).unwrap(), set);
    assert_eq!(
        set.union(&ValueSet::of_values(ty, vec![big_int(n)]).unwrap())
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::ResourceExhausted
    );
    let gaps = |start, count| {
        let mut low = Bound::Unbounded;
        let mut ranges = Vec::new();
        for x in 0..count {
            let edge = Bound::Exclusive(big_int(2 * x + start));
            ranges.push(Range::try_new(ty, low, edge.clone()).unwrap());
            low = edge;
        }
        ranges.push(Range::try_new(ty, low, Bound::Unbounded).unwrap());
        ValueSet::of_ranges(ty, ranges).unwrap()
    };
    let complement = gaps(1, n - 1);
    assert_eq!(complement.intersect(&complement).unwrap(), complement);
    let evens = gaps(0, n / 2);
    assert_eq!(
        evens.intersect(&gaps(1, n / 2 - 1)).unwrap().ranges().len(),
        n as usize
    );
    assert_eq!(
        evens.intersect(&gaps(1, n / 2)).unwrap_err().kind(),
        ConnectorErrorKind::ResourceExhausted
    );
}

#[test]
fn point_probes_keep_exact_types_and_comparison_errors() {
    for point in [
        ConnectorValue::Varchar("x".into()),
        ConnectorValue::TimestampMicros(1),
        ConnectorValue::Boolean(true),
    ] {
        let set = ValueSet::of_values(point.value_type(), vec![point.clone()]).unwrap();
        assert!(set.contains_value(&point).unwrap());
        assert!(!set.contains_value(&big_int(1)).unwrap());
    }
    let set = ValueSet::of_values(
        ConnectorValueType::Double,
        vec![ConnectorValue::Double(1.0)],
    )
    .unwrap();
    assert_eq!(
        set.contains_value(&ConnectorValue::Double(f64::NAN))
            .unwrap_err()
            .kind(),
        ConnectorErrorKind::InvalidRequest
    );
}

#[test]
fn borrowed_and_owned_values_follow_the_exact_declared_order() {
    use ConnectorValue as V;
    use ConnectorValueRef as R;
    let check = |a: V, b: V, expected: Option<Ordering>| {
        assert_eq!(a.try_compare_same_type(&b), expected);
        assert_eq!(
            a.as_value_ref().try_compare_same_type(&b.as_value_ref()),
            expected
        );
        assert_eq!(a.as_value_ref().into_owned(), a);
        assert_eq!(b.as_value_ref().into_owned(), b);
    };
    let decimal = |precision, scale| V::try_decimal(10, precision, scale).unwrap();
    check(decimal(4, 1), decimal(5, 1), None);
    check(decimal(4, 1), decimal(4, 2), None);
    check(V::Fixed([0].into()), V::Fixed([0, 1].into()), None);
    check(
        V::Varchar("é".into()),
        V::Varchar("中".into()),
        Some(Ordering::Less),
    );
    check(
        V::Varbinary([0].into()),
        V::Varbinary([0, 255].into()),
        Some(Ordering::Less),
    );
    check(V::Date(-1), V::Integer(-1), None);
    check(V::TimestampMicros(1), V::TimestampNanos(1), None);
    check(V::TimestampMicros(1), V::TimestampTzMicros(1), None);
    check(V::Double(f64::NAN), V::Double(0.0), None);
    check(V::Real(1.0), V::Real(f32::NAN), None);
    check(V::Double(-0.0), V::Double(0.0), Some(Ordering::Equal));
    assert_ne!(V::Double(-0.0), V::Double(0.0));

    let time = |precision, minutes, offset_minutes| V::Temporal {
        data_type: TemporalType::TimeWithTimeZone(precision),
        value: TemporalValue::TimeWithTimeZone {
            picos: minutes * PICOS_PER_MINUTE,
            offset_minutes,
        },
    };
    let us = TemporalPrecision::MICROSECONDS;
    // 01:00+01:00 compares as midnight, before 00:01 UTC.
    check(time(us, 60, 60), time(us, 1, 0), Some(Ordering::Less));
    check(time(us, 60, 60), time(us, 0, 0), Some(Ordering::Equal));
    check(
        time(us, 60, 60),
        time(TemporalPrecision::NANOSECONDS, 60, 60),
        None,
    );
    assert_eq!(
        R::Varbinary(&[0xff]).try_compare_same_type(&R::Varbinary(&[1])),
        Some(Ordering::Greater)
    );
}

fn bigint_domain(ranges: Vec<Range>, nullable: bool) -> Domain {
    Domain::new(
        ValueSet::of_ranges(ConnectorValueType::BigInt, ranges).unwrap(),
        nullable,
    )
}

#[test]
fn intersection_at_a_shared_endpoint_requires_both_sides_closed() {
    let bound = Some(ConnectorValueRef::BigInt(2));
    for left_closed in [true, false] {
        for right_closed in [true, false] {
            let left = bigint_domain(vec![range(1, true, 2, left_closed)], false);
            let right = bigint_domain(vec![range(2, right_closed, 3, true)], false);
            let point = Domain::single_value(big_int(2)).unwrap();
            let expected = left_closed && right_closed;
            assert_eq!(left.overlaps(&right).unwrap(), expected);
            assert_eq!(right.overlaps(&left).unwrap(), expected);
            assert_eq!(point.overlaps_three(&left, &right).unwrap(), expected);
            assert_eq!(
                left.overlaps_bounds(false, true, bound, None).unwrap(),
                left_closed
            );
            assert_eq!(
                right.overlaps_bounds(false, true, None, bound).unwrap(),
                right_closed
            );
        }
    }
}

#[test]
fn overlap_checks_types_before_nulls_and_reports_unordered_bounds() {
    let ty = ConnectorValueType::BigInt;
    let null = Domain::only_null(ty);
    let other = Domain::only_null(ConnectorValueType::Integer);
    assert!(null.values().overlaps(other.values()).is_err());
    assert!(null.overlaps(&other).is_err());
    assert!(null.overlaps_three(&null, &other).is_err());
    assert!(
        null.overlaps_bounds(true, true, None, Some(ConnectorValueRef::Integer(1)))
            .is_err()
    );
    assert!(null.overlaps_bounds(true, false, None, None).unwrap());
    assert!(!null.overlaps_bounds(false, true, None, None).unwrap());
    assert!(
        !Domain::not_null(ty)
            .overlaps_bounds(true, false, None, None)
            .unwrap()
    );
    assert!(!Domain::none(ty).overlaps(&Domain::all(ty)).unwrap());
    assert!(Domain::all(ty).overlaps(&null).unwrap());
    let nan = Domain::single_value(ConnectorValue::Double(f64::NAN)).unwrap();
    let point = Domain::single_value(ConnectorValue::Double(0.0)).unwrap();
    assert!(point.overlaps(&nan).is_err());
    assert!(
        point
            .overlaps_bounds(false, true, Some(ConnectorValueRef::Double(f64::NAN)), None)
            .is_err()
    );
}

#[test]
fn three_domains_require_one_shared_value_or_three_null_permissions() {
    let a = bigint_domain(
        vec![Range::equal(big_int(1)), Range::equal(big_int(3))],
        true,
    );
    let b = bigint_domain(vec![range(1, true, 2, true)], true);
    let c = bigint_domain(
        vec![Range::equal(big_int(2)), Range::equal(big_int(3))],
        false,
    );
    for (left, right) in [(&a, &b), (&b, &c), (&a, &c)] {
        assert!(left.values().overlaps(right.values()).unwrap());
    }
    assert!(!a.overlaps_three(&b, &c).unwrap());
    assert!(
        a.overlaps_three(&b, &Domain::new(c.values().clone(), true))
            .unwrap()
    );
    let widened = bigint_domain(vec![range(1, true, 3, true)], false);
    assert!(a.overlaps_three(&widened, &c).unwrap());
}

#[test]
fn tuple_overlap_only_requires_common_columns_to_match() {
    let tuple = |pairs: &[(i32, i64)]| {
        TupleDomain::with_column_domains(
            pairs
                .iter()
                .map(|&(id, x)| (id, Domain::single_value(big_int(x)).unwrap()))
                .collect(),
        )
        .unwrap()
    };
    let left = tuple(&[(1, 5), (2, 8)]);
    assert!(left.overlaps(&TupleDomain::all()).unwrap());
    assert!(!TupleDomain::none().overlaps(&left).unwrap());
    assert!(left.overlaps(&tuple(&[(3, 4)])).unwrap());
    assert!(left.overlaps(&tuple(&[(2, 8), (3, 9)])).unwrap());
    assert!(!left.overlaps(&tuple(&[(1, 5), (2, 7)])).unwrap());
    let mismatch = TupleDomain::with_column_domains(BTreeMap::from([(
        1,
        Domain::only_null(ConnectorValueType::Date),
    )]))
    .unwrap();
    assert!(left.overlaps(&mismatch).is_err());
}

#[test]
fn borrowed_statistics_keep_the_full_variable_length_bound() {
    let text = "é".repeat(MAX_CONNECTOR_VALUE_BYTES);
    let binary = vec![0; MAX_CONNECTOR_VALUE_BYTES + 1];
    for (small, long) in [
        (
            ConnectorValue::Varchar("é".into()),
            ConnectorValueRef::Varchar(&text),
        ),
        (
            ConnectorValue::Varbinary([0].into()),
            ConnectorValueRef::Varbinary(&binary),
        ),
    ] {
        assert!(long.payload_bytes() > MAX_CONNECTOR_VALUE_BYTES);
        let query = Domain::single_value(small).unwrap();
        assert!(
            !query
                .overlaps_bounds(false, true, Some(long), None)
                .unwrap()
        );
        assert!(
            query
                .overlaps_bounds(false, true, None, Some(long))
                .unwrap()
        );
    }
}

#[test]
fn sorted_discrete_overlap_covers_boundaries_gaps_and_disjoint_sets() {
    let ty = ConnectorValueType::BigInt;
    let n = MAX_VALUE_SET_RANGES as i64;
    let points = |offset| {
        ValueSet::of_values(ty, (0..n).map(|i| big_int(i * 2 + offset)).collect()).unwrap()
    };
    let evens = Domain::new(points(0), false);
    assert!(!evens.values().overlaps(&points(1)).unwrap());
    assert!(!evens.values().overlaps(&points(2 * n)).unwrap());
    assert!(evens.values().overlaps(&points(2 * n - 2)).unwrap());
    for (x, expected) in [
        (-1, false),
        (0, true),
        (1, false),
        (2 * n - 3, false),
        (2 * n - 2, true),
        (2 * n, false),
    ] {
        let bound = Some(ConnectorValueRef::BigInt(x));
        let probe = Domain::single_value(big_int(x)).unwrap();
        assert_eq!(
            evens.overlaps_bounds(false, true, bound, bound).unwrap(),
            expected
        );
        assert_eq!(evens.overlaps(&probe).unwrap(), expected);
        assert_eq!(probe.overlaps(&evens).unwrap(), expected);
    }
}

fn half_open(low: Option<(i64, bool)>, high: Option<(i64, bool)>) -> Range {
    let bound = |side: Option<(i64, bool)>| match side {
        None => Bound::Unbounded,
        Some((value, true)) => Bound::Inclusive(big_int(value)),
        Some((value, false)) => Bound::Exclusive(big_int(value)),
    };
    Range::try_new(ConnectorValueType::BigInt, bound(low), bound(high)).expect("valid range")
}

/// `(may have null, may have non-null, lower, upper)` as statistics state it.
type Facts = (bool, bool, Option<i64>, Option<i64>);

fn judged(domain: &Domain, (nulls, values, lower, upper): Facts) -> (bool, bool) {
    let lower = lower.map(ConnectorValueRef::BigInt);
    let upper = upper.map(ConnectorValueRef::BigInt);
    let judgement = domain.judge_bounds(nulls, values, lower, upper).unwrap();
    assert_eq!(
        judgement.overlaps,
        domain.overlaps_bounds(nulls, values, lower, upper).unwrap(),
        "both entries must agree on the overlap"
    );
    (judgement.overlaps, judgement.covers)
}

#[test]
fn one_judgement_reports_overlap_and_coverage() {
    let ty = ConnectorValueType::BigInt;
    let two_ranges = |nullable| {
        bigint_domain(
            vec![range(1, true, 3, true), range(26, true, 28, true)],
            nullable,
        )
    };
    let at_most = |inclusive| bigint_domain(vec![half_open(None, Some((25, inclusive)))], false);
    let above = |inclusive| bigint_domain(vec![half_open(Some((25, inclusive)), None)], false);
    let not_null = Domain::new(ValueSet::all(ty), false);
    let is_null = Domain::new(ValueSet::none(ty), true);
    let null_or_seven = Domain::new(ValueSet::of_values(ty, vec![big_int(7)]).unwrap(), true);
    let discrete = Domain::new(
        ValueSet::of_values(ty, vec![big_int(1), big_int(2), big_int(3)]).unwrap(),
        false,
    );
    let cases: [(&str, Domain, Facts, (bool, bool)); 21] = [
        (
            "a gap between two hits",
            two_ranges(false),
            (false, true, Some(1), Some(28)),
            (true, false),
        ),
        (
            "only the gap",
            two_ranges(false),
            (false, true, Some(4), Some(25)),
            (false, false),
        ),
        (
            "one range holds all",
            two_ranges(false),
            (false, true, Some(1), Some(3)),
            (true, true),
        ),
        (
            "nulls may still be excluded",
            two_ranges(false),
            (true, true, Some(1), Some(3)),
            (true, false),
        ),
        (
            "nulls are admitted too",
            two_ranges(true),
            (true, true, Some(1), Some(3)),
            (true, true),
        ),
        (
            "a null hit does not cover values",
            null_or_seven,
            (true, true, Some(7), Some(8)),
            (true, false),
        ),
        (
            "closed end on the only bound",
            at_most(true),
            (false, true, None, Some(25)),
            (true, true),
        ),
        (
            "open end on the only bound",
            at_most(false),
            (false, true, None, Some(25)),
            (true, false),
        ),
        (
            "open start above the only bound",
            above(false),
            (false, true, None, Some(25)),
            (false, false),
        ),
        (
            "closed start on the only bound",
            above(true),
            (false, true, None, Some(25)),
            (true, false),
        ),
        (
            "only a lower bound, covered",
            above(true),
            (false, true, Some(25), None),
            (true, true),
        ),
        (
            "only a lower bound, open start",
            above(false),
            (false, true, Some(25), None),
            (true, false),
        ),
        (
            "only a lower bound, past the end",
            at_most(false),
            (false, true, Some(25), None),
            (false, false),
        ),
        (
            "a missing side needs an open end",
            at_most(true),
            (false, true, Some(1), None),
            (true, false),
        ),
        (
            "no bounds, every value admitted",
            not_null.clone(),
            (false, true, None, None),
            (true, true),
        ),
        (
            "no bounds, some values excluded",
            at_most(true),
            (false, true, None, None),
            (true, false),
        ),
        (
            "nulls excluded by IS NOT NULL",
            not_null.clone(),
            (true, true, None, None),
            (true, false),
        ),
        (
            "only nulls, admitted",
            is_null.clone(),
            (true, false, None, None),
            (true, true),
        ),
        (
            "only nulls, excluded",
            not_null,
            (true, false, None, None),
            (false, false),
        ),
        (
            "no nulls to find",
            is_null,
            (false, true, Some(1), Some(3)),
            (false, false),
        ),
        // Adjacent integers stay separate ranges, so coverage is not proven.
        (
            "adjacent discrete values",
            discrete,
            (false, true, Some(1), Some(3)),
            (true, false),
        ),
    ];
    for (name, domain, facts, expected) in cases {
        assert_eq!(judged(&domain, facts), expected, "{name}");
    }
}

#[test]
fn coverage_at_shared_endpoints_needs_closed_query_ends() {
    for (low_closed, high_closed) in [(true, true), (true, false), (false, true), (false, false)] {
        let domain = bigint_domain(vec![range(1, low_closed, 5, high_closed)], false);
        assert_eq!(
            judged(&domain, (false, true, Some(1), Some(5))),
            (true, low_closed && high_closed)
        );
        assert_eq!(
            judged(&domain, (false, true, Some(2), Some(4))),
            (true, true)
        );
        assert_eq!(
            judged(&domain, (false, true, Some(1), Some(1))),
            (low_closed, low_closed)
        );
        assert_eq!(
            judged(&domain, (false, true, Some(5), Some(5))),
            (high_closed, high_closed)
        );
    }
}

#[test]
fn judging_bounds_checks_endpoint_types_before_nulls() {
    let any = Domain::all(ConnectorValueType::BigInt);
    let wrong = Some(ConnectorValueRef::Integer(1));
    for (lower, upper) in [(wrong, None), (None, wrong)] {
        assert!(any.judge_bounds(true, false, lower, upper).is_err());
    }
}

#[test]
fn overlap_needs_no_capacity_for_the_materialized_intersection() {
    let intervals = |offset| {
        bigint_domain(
            (0..MAX_VALUE_SET_RANGES as i64)
                .map(|i| {
                    let low = 4 * i + offset;
                    range(low, true, low + 2, true)
                })
                .collect(),
            false,
        )
    };
    let a = intervals(0);
    let b = intervals(2);
    // Each interval touches the next input on both sides except at the ends.
    assert_eq!(
        a.intersect(&b).unwrap_err().kind(),
        ConnectorErrorKind::ResourceExhausted
    );
    assert!(a.overlaps(&b).unwrap());
    assert!(
        a.overlaps_three(&b, &Domain::single_value(big_int(2)).unwrap())
            .unwrap()
    );
}
