// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Check admission arithmetic and refusal ordering against public entries and capacities.
use super::*;
use std::{
    collections::HashMap,
    hash::{BuildHasherDefault, Hasher},
};

#[test]
fn incremental_estimates_are_monotone_and_empty_input_has_no_work() {
    let mut previous = 0;
    for count in [0, 1, 3, 4, 7, 8, 14, 15, 29, 257] {
        let mut observations = 0;
        let cost = estimate_incremental_insert_bytes_observed::<u64, u64, HashMapResourceError>(
            count,
            || {
                observations += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(observations == 0, count == 0);
        assert!(cost >= previous && cost >= count * 16);
        previous = cost;
    }
}

#[test]
fn incremental_operation_preserves_first_nominal_refusal_and_checked_overflow() {
    #[derive(Debug, Eq, PartialEq)]
    enum Failure {
        Caller(u64),
        Model(HashMapResourceError),
    }
    impl From<HashMapResourceError> for Failure {
        fn from(cause: HashMapResourceError) -> Self {
            Self::Model(cause)
        }
    }
    let mut calls = 0;
    let result =
        estimate_incremental_insert_bytes_observed::<u64, u64, Failure>(usize::MAX, || {
            calls += 1;
            if calls == 2 {
                Err(Failure::Caller(0xfeed))
            } else {
                Ok(())
            }
        });
    assert_eq!(result, Err(Failure::Caller(0xfeed)));
    assert_eq!(calls, 2);
    // This follows finite checked prospective calculations only; no huge
    // allocation or actual insertion is attempted for the overflow input.
    assert!(matches!(
        estimate_incremental_insert_bytes_observed::<u64, u64, Failure>(usize::MAX, || Ok(())),
        Err(Failure::Model(HashMapResourceError::Arithmetic(_)))
    ));
}

#[test]
fn table_requests_follow_public_payloads_and_keep_checked_alignment() {
    assert!(fresh_table_layout::<(), ()>(0).unwrap().layout.is_none());
    assert_eq!(
        entry_layout::<u8, u128>(3).unwrap(),
        Layout::array::<(u8, u128)>(3).unwrap()
    );
    assert!(entry_layout::<u8, u128>(usize::MAX).is_err());
    for count in [1, 3, 4, 7, 8, 14, 15, 29] {
        let zst = fresh_table_layout::<(), ()>(count).unwrap();
        let strings = fresh_table_layout::<String, String>(count).unwrap();
        let aligned = fresh_table_layout::<[u128; 2], ()>(count).unwrap();
        assert_eq!(strings.entries, zst.entries);
        assert_eq!(strings.entries, count);
        assert_eq!(
            strings.request_bytes_upper_bound,
            count * std::mem::size_of::<(String, String)>()
        );
        assert!(aligned.layout.unwrap().align() >= std::mem::align_of::<u128>());
        assert_eq!(zst.request_bytes_upper_bound, 0);
    }
}

#[test]
fn incremental_cost_accumulates_every_estimate_once() {
    for count in [0, 1, 3, 4, 15, 29] {
        let mut observed = Vec::new();
        estimate_fresh_insertions_observed::<String, String, HashMapResourceError>(
            count,
            &mut |layout| {
                observed.push(layout.size());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(observed.is_empty(), count == 0);
        assert!(observed.windows(2).all(|pair| pair[0] < pair[1]));
        let total = estimate_incremental_insert_bytes_observed::<
            String,
            String,
            HashMapResourceError,
        >(count, || Ok(()))
        .unwrap();
        assert_eq!(total, observed.iter().sum::<usize>());
        assert!(total >= count * std::mem::size_of::<(String, String)>());
    }
}

#[test]
fn insertion_request_loan_refusal_and_overflow_do_not_visit_later_extents() {
    let mut calls = 0;
    let refusal =
        estimate_fresh_insertions_observed::<String, String, HashMapResourceError>(29, &mut |_| {
            calls += 1;
            Err(Arithmetic("original allocation loan refused"))
        });
    assert_eq!(refusal, Err(Arithmetic("original allocation loan refused")));
    assert_eq!(calls, 1);
    calls = 0;
    let overflow = estimate_fresh_insertions_observed::<String, String, HashMapResourceError>(
        usize::MAX,
        &mut |_| {
            calls += 1;
            Ok(())
        },
    );
    assert!(matches!(overflow, Err(Arithmetic(_))));
    assert_eq!(calls, 0);
}

#[test]
fn zero_table_has_no_request_or_search_work() {
    assert_eq!(
        fresh_table_layout::<String, String>(0)
            .unwrap()
            .request_bytes_upper_bound,
        0
    );
    assert_eq!(fresh_string_table_work_upper_bound(0, 0, 0).unwrap(), 0);
}

#[test]
fn counts_layouts_and_opaque_work_overflows_remain_typed_arithmetic() {
    for count in [usize::MAX, usize::MAX / 8 + 1] {
        assert!(matches!(
            fresh_table_layout::<String, String>(count),
            Err(Arithmetic(_))
        ));
    }
    // One pair beyond the maximum representable byte layout.
    assert!(matches!(
        fresh_table_layout::<[u8; 1024], ()>(isize::MAX as usize / 1024 + 1),
        Err(Arithmetic(_))
    ));
    for result in [
        string_operations_work_upper_bound(usize::MAX, 1, 0, 0),
        string_operations_work_upper_bound(4, usize::MAX, 0, 0),
        string_operations_work_upper_bound(4, 1, usize::MAX, 0),
        string_operations_work_upper_bound(4, 1, 0, usize::MAX),
        source_iterator_work_upper_bound(usize::MAX, 0),
        source_iterator_work_upper_bound(0, usize::MAX),
    ] {
        assert!(matches!(result, Err(Arithmetic(_))));
    }
}

#[derive(Default)]
struct CollisionHasher;
impl Hasher for CollisionHasher {
    fn finish(&self) -> u64 {
        0
    }
    fn write(&mut self, _: &[u8]) {}
}
#[test]
fn one_reservation_unique_inserts_keep_table_capacity_even_under_total_collisions() {
    for count in [3, 14, 15, 29] {
        let mut ordinary = HashMap::<String, String>::new();
        let mut collisions =
            HashMap::<String, String, BuildHasherDefault<CollisionHasher>>::default();
        ordinary.try_reserve(count).unwrap();
        collisions.try_reserve(count).unwrap();
        let capacity = ordinary.capacity();
        let collision_capacity = collisions.capacity();
        assert!(capacity >= count);
        assert_eq!(collision_capacity, capacity);
        for at in 0..count {
            let key = format!("same-prefix-雪-{at:03}");
            let value = format!("independent-{at}");
            assert!(ordinary.insert(key.clone(), value.clone()).is_none());
            assert!(collisions.insert(key, value).is_none());
            assert_eq!(ordinary.capacity(), capacity);
            assert_eq!(collisions.capacity(), collision_capacity);
        }
        for at in 0..count {
            let key = format!("same-prefix-雪-{at:03}");
            assert_eq!(ordinary.get(&key), Some(&format!("independent-{at}")));
            assert_eq!(collisions.get(&key), ordinary.get(&key));
        }
        // The adversarial test hasher proves table behavior only; its custom
        // code is deliberately outside the String/RandomState work contract.
        let longest = "same-prefix-雪-000".len();
        let work = fresh_string_table_work_upper_bound(count, count * longest, longest).unwrap();
        assert!(work >= count * (count - 1) / 2 * longest);
    }
}

#[test]
fn string_work_has_independent_collision_oracle_and_deleted_source_invoice_bound() {
    let work = string_operations_work_upper_bound(4, 3, 9, 3).unwrap();
    assert_eq!(work, 256 * 3 + 64 * (9 + 3) + 3 * 4 * (32 + 2 * 3));
    assert_eq!(
        fresh_string_table_work_upper_bound(3, 9, 3).unwrap(),
        3 + 3 * size_of::<(String, String)>() + 256 * 3 + 64 * (9 + 3) + 3 * 3 * (32 + 2 * 3)
    );
    assert!(string_operations_work_upper_bound(8, 3, 9, 3).unwrap() > work);
    assert!(string_operations_work_upper_bound(4, 4, 9, 3).unwrap() > work);
    assert!(string_operations_work_upper_bound(4, 3, 10, 3).unwrap() > work);
    assert!(string_operations_work_upper_bound(4, 3, 9, 4).unwrap() > work);
    let mut map = HashMap::<String, String>::new();
    map.try_reserve(4096).unwrap();
    for i in 0..4096 {
        map.insert(format!("key-{i}"), String::new());
    }
    // Deletion alone does not release the original table.
    let invoice = fresh_table_layout::<String, String>(4096)
        .unwrap()
        .request_bytes_upper_bound;
    let before = source_iterator_work_upper_bound(invoice, 4096).unwrap();
    map.retain(|key, _| key == "never-inserted");
    assert!(map.is_empty());
    let after = source_iterator_work_upper_bound(invoice, 0).unwrap();
    assert_eq!(after, 32 * invoice + 16);
    assert!(after >= invoice);
    assert!(before > after);
    let mut iter = map.iter();
    assert!(iter.next().is_none());
    // Public capacity is deliberately not an input; neither iterator output
    // length nor an empty table licenses omitting retained bucket scan work.
}

#[derive(Debug, Eq, PartialEq)]
enum HashEvent {
    Length(usize),
    Bytes(Vec<u8>),
}
#[derive(Default)]
struct RecordingHasher {
    events: Vec<HashEvent>,
}
impl Hasher for RecordingHasher {
    fn finish(&self) -> u64 {
        0
    }
    fn write(&mut self, bytes: &[u8]) {
        self.events.push(HashEvent::Bytes(bytes.to_vec()));
    }
    fn write_usize(&mut self, value: usize) {
        self.events.push(HashEvent::Length(value));
    }
}
#[test]
fn fixed_array_hash_uses_actual_length_32_and_bytes_without_string_sentinel() {
    use std::hash::{BuildHasher, Hash};
    let key: [u8; 32] = std::array::from_fn(|i| i as u8);
    let mut hasher = RecordingHasher::default();
    key.hash(&mut hasher);
    assert_eq!(
        hasher.events,
        [HashEvent::Length(32), HashEvent::Bytes((0..32).collect())]
    );
    // Actual RandomState delegates the same array and slice Hash bodies. This
    // is a value oracle, not observation inside SipHasher or a seed grant.
    let state = std::collections::hash_map::RandomState::new();
    assert_eq!(state.hash_one(key), state.hash_one(key.as_slice()));
    let mut other = key;
    other[31] = 255;
    assert_ne!(key, other);
    assert_eq!(key, std::array::from_fn(|i| i as u8));
}

#[test]
fn fixed_array_geometry_and_total_collision_unique_inserts_have_independent_goldens() {
    let pair_bytes = std::mem::size_of::<([u8; 32], usize)>();
    for count in [3, 14, 15, 29] {
        let table = fresh_table_layout::<[u8; 32], usize>(count).unwrap();
        let golden = Layout::array::<([u8; 32], usize)>(count).unwrap();
        assert_eq!(table.entries, count);
        assert_eq!(table.layout, Some(golden));
        assert_eq!(table.request_bytes_upper_bound, golden.size());
        assert_eq!(table.allocation_requests_upper_bound, 1);
        let mut ordinary = HashMap::<[u8; 32], usize>::new();
        let mut collisions =
            HashMap::<[u8; 32], usize, BuildHasherDefault<CollisionHasher>>::default();
        ordinary.try_reserve(count).unwrap();
        collisions.try_reserve(count).unwrap();
        let capacity = ordinary.capacity();
        assert_eq!(collisions.capacity(), capacity);
        for i in 0..count {
            let mut key = [0; 32];
            key[31] = i as u8;
            assert_eq!(ordinary.insert(key, i), None);
            assert_eq!(collisions.insert(key, i), None);
            assert_eq!(ordinary.capacity(), capacity);
            assert_eq!(collisions.capacity(), capacity);
        }
        for i in 0..count {
            let mut key = [0; 32];
            key[31] = i as u8;
            assert_eq!(ordinary.get(&key), Some(&i));
            assert_eq!(collisions.get(&key), Some(&i));
        }
        let hash = count * (256 + 64 * (size_of::<usize>() + 32));
        let comparisons = count * count * (32 + 2 * 32);
        assert_eq!(
            fresh_byte_array32_table_work_upper_bound::<usize>(count).unwrap(),
            count + count * pair_bytes + hash + comparisons
        );
        assert!(comparisons >= count * (count - 1) / 2 * 32);
        // The custom hasher witnesses collisions/table growth only; none of
        // its user code is admitted by the RandomState operation work author.
    }
    assert_eq!(
        fresh_table_layout::<[u8; 32], usize>(0).unwrap(),
        FreshTableFacts {
            layout: None,
            entries: 0,
            allocation_requests_upper_bound: 0,
            request_bytes_upper_bound: 0,
        }
    );
    assert_eq!(
        fresh_byte_array32_table_work_upper_bound::<usize>(0).unwrap(),
        0
    );
}

#[test]
fn fixed_array_work_exact_extent_one_over_monotonicity_and_overflows_are_pure_arithmetic() {
    let golden = 3 * (256 + 64 * (size_of::<usize>() + 32)) + 3 * 4 * 96;
    assert_eq!(
        byte_array32_operations_work_upper_bound(4, 3).unwrap(),
        golden
    );
    assert_eq!(byte_array32_operations_work_upper_bound(4, 0).unwrap(), 0);
    assert!(byte_array32_operations_work_upper_bound(5, 3).unwrap() > golden);
    assert!(byte_array32_operations_work_upper_bound(4, 4).unwrap() > golden);
    // No huge table is allocated: this is the checked numerical extent of the
    // actual one-operation formula, including all potential collision probes.
    let hash = 256 + 64 * (size_of::<usize>() + 32);
    let exact_buckets = (usize::MAX - hash) / 96;
    assert_eq!(
        byte_array32_operations_work_upper_bound(exact_buckets, 1).unwrap(),
        hash + exact_buckets * 96
    );
    for result in [
        byte_array32_operations_work_upper_bound(exact_buckets + 1, 1),
        byte_array32_operations_work_upper_bound(usize::MAX, 1),
        byte_array32_operations_work_upper_bound(4, usize::MAX),
        fresh_byte_array32_table_work_upper_bound::<usize>(usize::MAX),
        fresh_byte_array32_table_work_upper_bound::<[u8; 1024]>(isize::MAX as usize / 1024),
    ] {
        assert!(matches!(result, Err(Arithmetic(_))));
    }
}

#[test]
fn next_growth_tracks_real_owned_map_spare_without_rebilling_history() {
    let mut map = std::collections::HashMap::<u32, u32>::new();
    let mut actual_grows = 0;
    for key in 0..32 {
        let len = map.len();
        let capacity = map.capacity();
        let bound = estimate_next_insert_bytes_observed::<u32, u32, HashMapResourceError>(
            len,
            capacity,
            || Ok(()),
        )
        .unwrap();
        map.insert(key, key);
        if map.capacity() != capacity {
            actual_grows += 1;
            assert!(bound > 0);
        } else {
            assert_eq!(bound, 0);
        }
    }
    assert!(actual_grows > 1);
}
#[test]
fn next_growth_preserves_first_observer_refusal_without_tail() {
    #[derive(Debug, PartialEq)]
    enum Failure {
        Host,
        Model(HashMapResourceError),
    }
    impl From<HashMapResourceError> for Failure {
        fn from(error: HashMapResourceError) -> Self {
            Self::Model(error)
        }
    }
    let mut calls = 0;
    let error = estimate_next_insert_bytes_observed::<u32, u32, Failure>(0, 0, || {
        calls += 1;
        Err(Failure::Host)
    })
    .unwrap_err();
    assert_eq!(error, Failure::Host);
    assert_eq!(calls, 1);
}
