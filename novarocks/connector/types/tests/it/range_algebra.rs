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
    Bound, ConnectorErrorKind, ConnectorValue, ConnectorValueType, Domain,
    MAX_TUPLE_DOMAIN_COLUMNS, MAX_VALUE_SET_RANGES, Range, TupleDomain, ValueSet,
};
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
