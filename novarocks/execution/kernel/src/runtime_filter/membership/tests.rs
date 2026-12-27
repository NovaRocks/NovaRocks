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

use std::sync::Arc;

use arrow::array::{Float64Array, Int32Array, StringArray};

use super::super::RuntimeFilterNullSemantics::{NeverMatches, NullSafeEqual};
use super::super::feedback_domain::MAX_FEEDBACK_DOMAIN_BYTES;
use super::*;

fn limits(bytes: usize) -> MembershipLimits {
    MembershipLimits::new(0, bytes, 0, |_, _, _, _| None)
}

fn collector(
    ty: &DataType,
    nulls: RuntimeFilterNullSemantics,
    limits: MembershipLimits,
) -> MembershipCollector {
    MembershipCollector::new(
        RuntimeFilterMembershipSchema::new(ty, nulls).unwrap(),
        limits,
    )
    .unwrap()
}

fn integers(input: impl IntoIterator<Item = i32>) -> ArrayRef {
    Arc::new(Int32Array::from_iter_values(input))
}

fn exact(values: impl IntoIterator<Item = i32>, contains_null: bool) -> Domain {
    Domain::Exact(ValueDomainDelta::new(
        MembershipValues::int32(values),
        contains_null,
    ))
}

fn range(low: i32, high: i32, contains_null: bool) -> Domain {
    Domain::EnclosingRange {
        lower: ValueDomainDelta::new(MembershipValues::int32([low]), false),
        upper: ValueDomainDelta::new(MembershipValues::int32([high]), false),
        contains_null,
    }
}

#[test]
fn complete_set_is_independent_of_batch_shape_and_order() {
    for count in [228, 229, 378, 449] {
        let expected = exact(1..=count, false);
        let policy = limits(expected.encode(usize::MAX).unwrap().len());
        let mut one = collector(&DataType::Int32, NeverMatches, policy);
        one.append(&integers(1..=count)).unwrap();
        let mut many = collector(&DataType::Int32, NeverMatches, policy);
        for key in (1..=count).rev() {
            many.append(&integers([key, key])).unwrap();
        }
        many.append(&integers([])).unwrap();
        let mut split = collector(&DataType::Int32, NeverMatches, policy);
        split.append(&integers(1..=228)).unwrap();
        split.append(&integers(229..=count)).unwrap();
        assert_eq!(one.fingerprint(), many.fingerprint());
        assert_eq!(one.fingerprint(), split.fingerprint());
        for set in [one, many, split] {
            assert_eq!(set.into_domain(), expected);
        }
    }
}

#[test]
fn empty_partition_null_only_and_mixed_sets_keep_the_comparison_semantics() {
    let nulls: ArrayRef = Arc::new(Int32Array::from(vec![None, None]));
    for semantics in [NeverMatches, NullSafeEqual] {
        let policy = limits(512);
        let make = || collector(&DataType::Int32, semantics, policy);
        assert_eq!(make().into_domain(), exact([], false));
        let mut only = make();
        only.append(&nulls).unwrap();
        let nullable = semantics == NullSafeEqual;
        let schema = only.schema().clone();
        let domain = only.into_domain();
        assert_eq!(domain, exact([], nullable));
        let mut combined = make();
        combined
            .union(MembershipCollector::from_domain(schema.clone(), policy, domain).unwrap())
            .unwrap();
        combined.append(&integers([4, 8])).unwrap();
        combined.union(make()).unwrap();
        assert_eq!(combined.into_domain(), exact([4, 8], nullable));
        if !nullable {
            assert!(MembershipCollector::from_domain(schema, policy, exact([], true)).is_err());
        }
    }
}

#[test]
fn range_covers_the_previous_set_trigger_rest_of_batch_and_future_inputs() {
    let policy = limits(exact(1..=228, false).encode(usize::MAX).unwrap().len());
    for (trigger, tail, later, low, high) in [
        (229, 30, 500, 1, 500),
        (501, -3, 500, -3, 501),
        (-5, 700, 500, -5, 700),
        (229, 1, -9, -9, 229),
    ] {
        let mut stream = collector(&DataType::Int32, NullSafeEqual, policy);
        stream.append(&integers(1..=228)).unwrap();
        stream.append(&integers([trigger, tail])).unwrap();
        stream
            .append(&(Arc::new(Int32Array::from(vec![Some(later), None])) as ArrayRef))
            .unwrap();
        assert_eq!(stream.into_domain(), range(low, high, true));
    }
}

#[test]
fn union_of_ranges_and_exact_sets_never_recovers_lost_precision() {
    let policy = limits(512);
    let load = |domain| {
        MembershipCollector::from_domain(
            RuntimeFilterMembershipSchema::new(&DataType::Int32, NullSafeEqual).unwrap(),
            policy,
            domain,
        )
        .unwrap()
    };
    for (left, right) in [
        (exact([0, 9], true), range(1, 8, false)),
        (range(2, 4, true), range(0, 9, false)),
        (range(0, 8, false), exact([9], true)),
    ] {
        let mut merged = load(left);
        merged.union(load(right)).unwrap();
        merged.union(load(exact([], false))).unwrap();
        assert_eq!(merged.into_domain(), range(0, 9, true));
    }
    let mut partial = load(exact(0..100, false));
    partial.union(load(exact(50..150, true))).unwrap();
    assert_eq!(partial.into_domain(), range(0, 149, true));
    let mut stopped = load(exact([1], true));
    stopped.union(load(Domain::All)).unwrap();
    stopped.union(load(exact([99], false))).unwrap();
    assert_eq!(stopped.retained_bytes(), 0);
    assert_eq!(stopped.into_domain(), Domain::All);
    assert!(
        MembershipCollector::from_domain(
            RuntimeFilterMembershipSchema::new(&DataType::Int32, NullSafeEqual).unwrap(),
            policy,
            range(10, 2, false),
        )
        .is_err()
    );
}

#[test]
fn exact_remains_useful_after_the_range_scan_limit() {
    let policy = MembershipLimits {
        range_rows: 40,
        ..limits(160)
    };
    let mut set = collector(&DataType::Int32, NeverMatches, policy);
    set.append(&integers([4; 41])).unwrap();
    assert_eq!(set.into_domain(), exact([4], false));
    let mut set = collector(&DataType::Int32, NeverMatches, policy);
    set.append(&integers([4; 41])).unwrap();
    set.append(&integers(1..30)).unwrap();
    assert!(set.is_all());
    let mut set = collector(&DataType::Int32, NeverMatches, policy);
    set.append(&integers(0..40)).unwrap();
    assert!(matches!(set.state, State::Bounds(_)));
    set.append(&integers([5])).unwrap();
    assert!(set.is_all());
    assert_eq!(set.retained_bytes(), 0);
    // A complete, exact Driver result can still be widened in a later
    // reduction. This does not require reading more source rows.
    let mut left = collector(&DataType::Int32, NeverMatches, policy);
    left.append(&integers((0..20).cycle().take(60))).unwrap();
    let mut right = collector(&DataType::Int32, NeverMatches, policy);
    right.append(&integers(20..40)).unwrap();
    left.union(right).unwrap();
    assert_eq!(left.into_domain(), range(0, 39, false));
}

#[test]
fn independent_consumer_and_task_limits_preserve_every_useful_exact_result() {
    for (artifact, feedback, task, expected) in [
        (1000, 160, 1024, exact(0..100, false)),
        (32, 512, 1024, exact(0..100, false)),
        (1000, 512, 256, range(0, 99, false)),
        (32, 0, 512, Domain::All),
    ] {
        let policy = MembershipLimits::new(artifact, feedback, task, |_, size, _, _| Some(size));
        let mut set = collector(&DataType::Int32, NeverMatches, policy);
        set.append(&integers(0..100)).unwrap();
        assert_eq!(set.into_domain(), expected);
    }
    let policy = limits(160).with_feedback_bounds(false);
    let mut set = collector(&DataType::Int32, NeverMatches, policy);
    set.append(&integers(0..10)).unwrap();
    assert!(!set.is_all());
    set.append(&integers(10..100)).unwrap();
    assert!(set.is_all());
}

#[test]
fn canonical_floats_remain_exact_or_stop_without_a_range() {
    let input: ArrayRef = Arc::new(Float64Array::from(vec![
        -0.0,
        f64::NAN,
        0.0,
        f64::from_bits(0xfff8_0020_0000_0000),
    ]));
    let mut set = collector(&DataType::Float64, NeverMatches, limits(160));
    set.append(&input).unwrap();
    assert_eq!(
        set.into_domain(),
        Domain::Exact(ValueDomainDelta::new(
            MembershipValues::float64([0., f64::NAN]),
            false
        ))
    );
    let mut set = collector(&DataType::Float64, NeverMatches, limits(160));
    set.append(&(Arc::new(Float64Array::from_iter_values((0..100).map(f64::from))) as ArrayRef))
        .unwrap();
    assert!(set.is_all());
}

#[test]
fn task_payload_and_final_feedback_have_independent_caps() {
    let full = exact(0..20_000, false);
    let bytes = full.encode_task_result(usize::MAX).unwrap();
    assert!(bytes.len() > MAX_FEEDBACK_DOMAIN_BYTES);
    assert!(full.encode(usize::MAX).is_err());
    assert!(Domain::decode(&bytes, &DataType::Int32, usize::MAX).is_err());
    assert_eq!(
        Domain::decode_task_result(&bytes, &DataType::Int32, bytes.len()).unwrap(),
        full
    );
    assert!(Domain::decode_task_result(&bytes, &DataType::Int32, bytes.len() - 1).is_err());
    for domain in [range(-9, 12, true), Domain::All, exact([], true)] {
        let size = domain.encode_task_result(usize::MAX).unwrap().len();
        assert!(domain.encode_task_result(size - 1).is_err());
        let bytes = domain.encode_task_result(size).unwrap();
        assert_eq!(
            Domain::decode_task_result(&bytes, &DataType::Int32, size).unwrap(),
            domain
        );
    }
}

#[test]
fn membership_storage_follows_distinct_keys_and_releases_on_widening() {
    for count in [228usize, 229, 378, 449, 4096] {
        let mut set = collector(
            &DataType::Int32,
            NeverMatches,
            limits(MAX_FEEDBACK_DOMAIN_BYTES),
        );
        let mut peak = 0;
        for key in 0..count {
            let State::Exact(exact) = &set.state else {
                panic!("complete fixture fits")
            };
            peak = peak.max(exact.insertion_bytes(0));
            set.include(MembershipKey::<&str>::Signed(key as i128))
                .unwrap();
        }
        let retained = set.retained_bytes();
        set.append(&integers((0..count as i32).cycle().take(count * 8)))
            .unwrap();
        assert_eq!(set.retained_bytes(), retained);
        let State::Exact(exact) = &set.state else {
            panic!("duplicates cannot widen")
        };
        let capacity = exact.keys.capacity();
        let encoded = set.into_domain().encode_task_result(usize::MAX).unwrap();
        eprintln!(
            "int32 keys={count} key_bytes={} capacity={capacity} retained={retained} growth_peak={peak} repeated_rows={} task_bytes={}",
            size_of::<MembershipKey>(),
            count * 8,
            encoded.len()
        );
        assert!(peak >= retained);
        assert!(capacity >= count);
    }
    let mut set = collector(&DataType::Utf8, NeverMatches, limits(512));
    let text: ArrayRef = Arc::new(StringArray::from(vec!["emoji", "港", "emoji"]));
    set.append(&text).unwrap();
    let retained = set.retained_bytes();
    let State::Exact(exact) = &set.state else {
        panic!("small text set fits")
    };
    assert_eq!(exact.utf8_bytes, "emoji港".len());
    let first = exact.keys.iter().next().unwrap() as *const _;
    let mut receiver = collector(&DataType::Utf8, NeverMatches, limits(512));
    receiver.union(set).unwrap();
    let State::Exact(exact) = &receiver.state else {
        panic!("exact union expected")
    };
    assert_eq!(exact.keys.iter().next().unwrap() as *const _, first);
    let long = "x".repeat(1024);
    receiver
        .append(&(Arc::new(StringArray::from(vec![long.as_str(), "!", "~"])) as ArrayRef))
        .unwrap();
    let bounds = receiver.retained_bytes();
    eprintln!(
        "utf8 distinct_bytes={} retained={retained} bounds_retained={bounds}",
        "emoji港".len()
    );
    assert!(bounds < retained);
    let upper = "港";
    let expected = Domain::EnclosingRange {
        lower: ValueDomainDelta::new(MembershipValues::utf8(["!"]), false),
        upper: ValueDomainDelta::new(MembershipValues::utf8([upper]), false),
        contains_null: false,
    };
    let domain = receiver.into_domain();
    assert_eq!(domain, expected);
    eprintln!(
        "utf8 range_bytes={}",
        domain.encode_task_result(usize::MAX).unwrap().len()
    );
}

#[test]
fn widening_and_growth_release_members_without_copying_rejected_values() {
    use std::cell::Cell;

    struct Probe<'a>(&'a str, &'a Cell<usize>);
    impl AsRef<str> for Probe<'_> {
        fn as_ref(&self) -> &str {
            self.0
        }
    }
    impl From<Probe<'_>> for String {
        fn from(probe: Probe<'_>) -> Self {
            probe.1.set(probe.1.get() + 1);
            probe.0.to_owned()
        }
    }
    let wide = "x".repeat(1 << 16);
    for (keys, expected) in [
        (vec![wide.as_str(), "a"], 0),
        (vec!["a", "a", wide.as_str(), "b"], 1),
    ] {
        let copies = Cell::new(0);
        let mut set = collector(
            &DataType::Utf8,
            NeverMatches,
            limits(512).with_feedback_bounds(false),
        );
        for key in keys {
            set.include(MembershipKey::Text(Probe(key, &copies)))
                .unwrap();
        }
        assert_eq!(copies.get(), expected);
        assert_eq!(set.retained_bytes(), 0);
        assert!(set.is_all());
    }
    let policy = MembershipLimits {
        retained_bytes: table_bytes(3),
        ..limits(512)
    };
    let mut set = collector(&DataType::Int32, NeverMatches, policy);
    set.append(&integers(0..4)).unwrap();
    assert_eq!(set.into_domain(), range(0, 3, false));
}

#[test]
fn temporary_text_endpoints_can_shrink_before_completion() {
    let mut set = collector(&DataType::Utf8, NullSafeEqual, limits(256));
    let large: ArrayRef = Arc::new(StringArray::from(vec!["a".repeat(300), "z".repeat(300)]));
    set.append(&large).unwrap();
    assert!(set.retained_bytes() >= 600);
    let tail: ArrayRef = Arc::new(StringArray::from(vec![Some("!"), None, Some("~")]));
    set.append(&tail).unwrap();
    assert_eq!(
        set.into_domain(),
        Domain::EnclosingRange {
            lower: ValueDomainDelta::new(MembershipValues::utf8(["!"]), false),
            upper: ValueDomainDelta::new(MembershipValues::utf8(["~"]), false),
            contains_null: true,
        }
    );
}

#[test]
fn stopped_fixed_input_checks_its_carrier_without_visiting_more_keys() {
    let schema = RuntimeFilterMembershipSchema::new(&DataType::Int32, NeverMatches).unwrap();
    let mut accepted = 0;
    for stopped in [false, true] {
        visit_membership(&schema, &integers(0..100), stopped, |_| {
            accepted += 1;
            Ok(true)
        })
        .unwrap();
    }
    assert_eq!(accepted, 1);
    let foreign: ArrayRef = Arc::new(StringArray::from(vec!["wrong type"]));
    assert!(matches!(
        visit_membership(&schema, &foreign, true, |_| unreachable!()),
        Err(Error::TypeMismatch { .. })
    ));
}
