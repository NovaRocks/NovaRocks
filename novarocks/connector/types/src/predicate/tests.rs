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

// Public results cannot distinguish a quadratic range scan from a merge.
// Count only comparisons between range heads, probe lower-bound checks and
// the iterations that locate a statistics bound.
use super::*;
use std::cell::Cell;

thread_local! {
    static STEPS: Cell<usize> = const { Cell::new(0) };
}

pub(super) fn count_step() {
    STEPS.set(STEPS.get() + 1);
}

#[test]
fn sorted_set_operations_advance_without_rescanning() {
    let n = MAX_VALUE_SET_RANGES;
    let points = |offset: i64| {
        ValueSet::of_values(
            ConnectorValueType::BigInt,
            (0..n as i64)
                .map(|i| ConnectorValue::BigInt(2 * i + offset))
                .collect(),
        )
        .unwrap()
    };
    let even = points(0);
    for right in [points(0), points(1), points(2 * n as i64)] {
        STEPS.set(0);
        even.intersect(&right).unwrap();
        assert!(STEPS.get() < 2 * n);
        STEPS.set(0);
        let _ = even.union(&right);
        assert!(STEPS.get() < 2 * n);
    }
    for v in [-1, 0, 1, n as i64, 2 * n as i64] {
        STEPS.set(0);
        even.contains_value(&ConnectorValue::BigInt(v)).unwrap();
        assert!(STEPS.get() <= n.ilog2() as usize + 2);
    }
}

#[test]
fn merged_ranges_release_the_capacity_of_their_inputs() {
    let n = MAX_VALUE_SET_RANGES as i64;
    let closed = |low, high| {
        Range::try_new(
            ConnectorValueType::BigInt,
            Bound::Inclusive(ConnectorValue::BigInt(low)),
            Bound::Inclusive(ConnectorValue::BigInt(high)),
        )
        .unwrap()
    };
    let touching = (0..n).map(|i| closed(i, i + 1)).collect();
    let merged = ValueSet::of_ranges(ConnectorValueType::BigInt, touching).unwrap();
    assert_eq!(merged.ranges(), [closed(0, n)]);
    assert_eq!(merged.ranges.capacity(), 1);
    let split = ValueSet::of_values(
        ConnectorValueType::BigInt,
        (0..n).map(ConnectorValue::BigInt).collect(),
    )
    .unwrap();
    let union = split.union(&merged).unwrap();
    assert_eq!((union.ranges.len(), union.ranges.capacity()), (1, 1));
}

#[test]
fn judging_bounds_locates_the_candidate_range_once() {
    for n in [1, 16, 1024, MAX_VALUE_SET_RANGES] {
        let values = ValueSet::of_values(
            ConnectorValueType::BigInt,
            (0..n as i64)
                .map(|i| ConnectorValue::BigInt(2 * i))
                .collect(),
        )
        .unwrap();
        let limit = n.ilog2() as usize + 1;
        for null_allowed in [false, true] {
            let domain = Domain::new(values.clone(), null_allowed);
            for probe in [-1, 0, 1, n as i64, 2 * n as i64 - 2, 2 * n as i64] {
                let bound = Some(ConnectorValueRef::BigInt(probe));
                // A matching NULL must not hide whether the values are covered,
                // so this input still has to locate the candidate range.
                STEPS.set(0);
                domain.judge_bounds(true, true, bound, bound).unwrap();
                assert!((1..=limit).contains(&STEPS.get()), "{n} ranges at {probe}");
            }
        }
    }
}
