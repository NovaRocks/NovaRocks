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

//! Exact count-family key and decoder computation, independent of the shell.
use super::*;
use allocator_api2::alloc::{AllocError, Allocator, Global};
use std::{alloc::Layout, ptr::NonNull};
#[derive(Clone, Debug)]
struct TestAllocator;
unsafe impl Allocator for TestAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        Global.allocate(layout)
    }
    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        unsafe { Global.deallocate(ptr, layout) }
    }
}
impl ScalarStateAllocator for TestAllocator {
    fn scalar_allocation_error<
        E: novarocks_functions::allocation_failure::AllocationRefusalSource,
    >(
        &self,
        operation: &str,
        source: E,
    ) -> novarocks_functions::KernelFailure {
        novarocks_functions::KernelFailure::from_domain(
            novarocks_functions::allocation_failure::AllocationRefusal::new(operation, source),
        )
    }
}

#[test]
fn count_distinct_retains_the_actual_hash_reserve_refusal_and_capacity() {
    use novarocks_failure_types::{FailureProjection, FailureReason, domain};
    use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
    use novarocks_functions::{AggregateStateAllocator, KernelCapacityRefusal, KernelFailure};
    use std::num::NonZeroU16;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Host {
        refuse: AtomicBool,
    }
    impl AggregateStateAllocator for Host {
        fn allocate(&self, layout: Layout) -> Result<NonNull<u8>, KernelFailure> {
            if self.refuse.load(Ordering::Acquire) {
                let request = layout.size() as u64;
                return Err(KernelFailure::Capacity(KernelCapacityRefusal::new(
                    FailureReason::new(domain::MEMORY, NonZeroU16::new(1).unwrap()),
                    request,
                    request - 1,
                    request,
                )));
            }
            Ok(Global.allocate(layout).unwrap().cast())
        }
        unsafe fn release(&self, block: NonNull<u8>, layout: Layout) {
            // SAFETY: this host delegates every actual original layout to Global.
            unsafe { Global.deallocate(block, layout) };
        }
    }

    let host = Arc::new(Host {
        refuse: AtomicBool::new(false),
    });
    let allocator = HostAggregateAllocator::try_new(host.clone()).unwrap();
    let mut state = CountDistinctState::new(allocator.clone());
    state.insert(vec![0]).unwrap();
    let capacity = state.values.capacity();
    assert!(capacity < 255);
    for key in 1..capacity {
        state.insert(vec![key as u8]).unwrap();
    }
    let contents = |current: &CountDistinctState<HostAggregateAllocator>| {
        let mut values: Vec<_> = current.iter().map(|key| key[0]).collect();
        values.sort_unstable();
        values
    };
    let original = contents(&state);
    let before = state.table_bytes();
    host.refuse.store(true, Ordering::Release);
    let failure = state.insert(vec![255]).unwrap_err();
    assert_eq!(
        failure.failure_fact().reason().domain(),
        domain::MEMORY.get()
    );
    assert!(
        failure
            .failure_fact()
            .resource()
            .unwrap()
            .requested
            .unwrap()
            > before as u64
    );
    assert_eq!(contents(&state), original);
    assert_eq!(state.values.capacity(), capacity);
    assert_eq!(state.table_bytes(), before);
    assert_eq!(allocator.recorded_failure(), None);
    host.refuse.store(false, Ordering::Release);
    state.insert(vec![255]).unwrap();
    assert_eq!(state.len(), capacity + 1);
}

#[test]
fn count_distinct_core_high_cardinality_observation_work_stays_linear() {
    use novarocks_functions::kernel_input::EvaluationCheckpoints;
    use novarocks_functions::{KernelEvaluationControl, KernelFailure};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    struct Observations(AtomicUsize);
    impl KernelEvaluationControl for Observations {
        fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
            assert!(units <= 256);
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("COUNT DISTINCT does not wait")
        }
    }

    let rows = 4096;
    let control = Observations(AtomicUsize::new(0));
    let mut checkpoints = EvaluationCheckpoints::new(&control);
    let mut state = CountDistinctState::<TestAllocator>::new(TestAllocator);
    for value in 0..rows {
        state
            .insert_with_work(
                &(value as u64).to_le_bytes(),
                &mut ScalarWork::new(Some(&mut checkpoints)),
            )
            .unwrap();
    }
    checkpoints.finish().unwrap();
    assert_eq!(state.len(), rows);
    let observations = control.0.load(Ordering::Relaxed);
    // Fixed-width unique keys must not revisit every prior key's work scope.
    // This bounds observation overhead, not opaque hash-table instructions.
    assert!(
        observations <= rows * 16,
        "{rows} unique keys required {observations} observations"
    );
}

#[test]
fn count_distinct_core_borrowed_lookup_matches_original_byte_scan_and_hash() {
    use std::hash::BuildHasher;

    let keys = vec![
        vec![],
        vec![0],
        vec![0, 0],
        vec![0, 1],
        vec![255],
        (0..=255).collect(),
        vec![42; 4096],
        [vec![42; 4096], vec![0]].concat(),
        [vec![42; 4096], vec![1]].concat(),
    ];
    let mut state = CountDistinctState::<TestAllocator>::new(TestAllocator);
    for key in &keys {
        state.insert(key.clone()).unwrap();
    }
    let original = serialize_set(&state, Vec::new(), &mut ScalarWork::new(None)).unwrap();
    for key in state.iter() {
        assert_eq!(
            state.values.hasher().hash_one(key),
            state
                .values
                .hasher()
                .hash_one(BorrowedCountKey(key.as_slice())),
            "borrowed query must use the original stored key hash"
        );
    }
    let mut queries = keys.clone();
    for key in &keys {
        let mut missing = key.clone();
        missing.push(255);
        queries.push(missing);
        if !key.is_empty() {
            queries.push(key[..key.len() - 1].to_vec());
            let mut changed = key.clone();
            changed[0] ^= 1;
            queries.push(changed);
        }
    }
    let capacity = state.table_bytes();
    for query in queries {
        let original_scan = state.iter().any(|key| key.as_slice() == query.as_slice());
        assert_eq!(
            state.values.contains(&BorrowedCountKey(&query)),
            original_scan
        );
    }
    assert_eq!(state.len(), keys.len());
    assert_eq!(state.table_bytes(), capacity);
    assert_eq!(
        serialize_set(&state, Vec::new(), &mut ScalarWork::new(None)).unwrap(),
        original,
        "read-only lookup must not change the same state's iteration or codec"
    );
}

#[test]
fn count_distinct_core_float_bits_and_tolerant_variable_key_wire() {
    let input = std::sync::Arc::new(Float64Array::from(vec![
        0.0,
        -0.0,
        f64::from_bits(0x7ff8_0000_0000_0123),
        f64::from_bits(0x7ff8_0000_0000_0124),
    ])) as ArrayRef;
    let mut state = CountDistinctState::<TestAllocator>::new(TestAllocator);
    for row in 0..input.len() {
        let key = encode_row(
            &input,
            row,
            &OwnedCountReader,
            Vec::new(),
            &mut ScalarWork::new(None),
        )
        .unwrap()
        .unwrap();
        state.insert(key).unwrap();
    }
    assert_eq!(finalize_count(&state).unwrap(), 4);
    let mut bytes = serialize_set(&state, Vec::new(), &mut ScalarWork::new(None)).unwrap();
    bytes.extend_from_slice(b"trailing");
    let keys = deserialize_set(&bytes, Vec::<Vec<u8>>::new(), &mut ScalarWork::new(None)).unwrap();
    let mut merged = CountDistinctState::<TestAllocator>::new(TestAllocator);
    merge_decoded(&mut merged, keys, &mut ScalarWork::new(None)).unwrap();
    assert_eq!(finalize_count(&merged).unwrap(), 4);
}
#[test]
fn count_distinct_core_one_recursive_encoder_matches_legacy_and_tracked_values() {
    use arrow_schema::{Field, Fields};
    let child = std::sync::Arc::new(Int32Array::from(vec![None, Some(1)])) as ArrayRef;
    let input = std::sync::Arc::new(StructArray::new(
        Fields::from(vec![Field::new("child", DataType::Int32, true)]),
        vec![child],
        None,
    )) as ArrayRef;
    for row in 0..2 {
        let legacy = encode_row(
            &input,
            row,
            &OwnedCountReader,
            Vec::new(),
            &mut ScalarWork::new(None),
        )
        .unwrap();
        let tracked = encode_row(
            &input,
            row,
            &TrackedCountReader(&TestAllocator),
            StateVec::new_in(TestAllocator),
            &mut ScalarWork::new(None),
        )
        .unwrap();
        assert_eq!(
            legacy.as_deref(),
            tracked.as_ref().map(|key| key.as_slice())
        );
    }
}
#[test]
fn count_distinct_core_decoder_keeps_empty_duplicate_trailing_keys_and_rejects_truncation() {
    let bytes = [
        3, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, b'x', 1, 0, 0, 0, b'x', 0xff,
    ];
    let legacy =
        deserialize_set(&bytes, Vec::<Vec<u8>>::new(), &mut ScalarWork::new(None)).unwrap();
    let tracked = deserialize_set(
        &bytes,
        StateVec::<StateVec<u8, TestAllocator>, _>::new_in(TestAllocator),
        &mut ScalarWork::new(None),
    )
    .unwrap();
    assert_eq!(legacy, vec![vec![], vec![b'x'], vec![b'x']]);
    assert_eq!(
        legacy.iter().map(|v| v.as_slice()).collect::<Vec<_>>(),
        tracked.iter().map(|v| v.as_slice()).collect::<Vec<_>>()
    );
    for bytes in [&bytes[..7], &bytes[..16]] {
        assert_eq!(
            deserialize_set(bytes, Vec::<Vec<u8>>::new(), &mut ScalarWork::new(None))
                .unwrap_err()
                .to_string(),
            "invalid distinct set encoding"
        );
    }
}
#[test]
fn count_distinct_core_variadic_tuple_is_the_original_packed_struct_key() {
    use arrow_schema::{Field, Fields};
    let left = std::sync::Arc::new(Int64Array::from(vec![Some(7), None])) as ArrayRef;
    let right = std::sync::Arc::new(StringArray::from(vec![Some("x"), Some("y")])) as ArrayRef;
    let packed = std::sync::Arc::new(StructArray::new(
        Fields::from(vec![
            Field::new("f0", DataType::Int64, true),
            Field::new("f1", DataType::Utf8, true),
        ]),
        vec![left.clone(), right.clone()],
        None,
    )) as ArrayRef;
    for row in 0..2 {
        let legacy = encode_row(
            &packed,
            row,
            &OwnedCountReader,
            Vec::new(),
            &mut ScalarWork::new(None),
        )
        .unwrap();
        let tuple = encode_tuple(
            &[(&left, row), (&right, row)],
            &TestAllocator,
            StateVec::new_in(TestAllocator),
            &mut ScalarWork::new(None),
        )
        .unwrap();
        assert_eq!(legacy.as_deref(), tuple.as_ref().map(|key| key.as_slice()));
    }
}

#[test]
fn variant_distinct_merges_sets_and_independent_occurrences_with_exact_framing() {
    let mut work = ScalarWork::new(None);
    let mut first = VariantDistinctState::new(TestAllocator);
    for key in [b"embedded null".as_slice(), b"one"] {
        first
            .insert_owned(
                scalar::scalar_bytes(TestAllocator, key, &mut work).unwrap(),
                &mut work,
            )
            .unwrap();
    }
    first.add_independent(2).unwrap();
    let first_state = first.serialize(Vec::new(), &mut work).unwrap();
    assert_eq!(first.count().unwrap(), 4);

    let mut second = VariantDistinctState::new(TestAllocator);
    second
        .insert_owned(
            scalar::scalar_bytes(TestAllocator, b"one", &mut work).unwrap(),
            &mut work,
        )
        .unwrap();
    second.add_independent(1).unwrap();
    let second_state = second.serialize(Vec::new(), &mut work).unwrap();

    let mut merged = VariantDistinctState::new(TestAllocator);
    merged.merge(&first_state, &mut work).unwrap();
    merged.merge(&second_state, &mut work).unwrap();
    assert_eq!(merged.count().unwrap(), 5);

    let old = CountDistinctState::<TestAllocator>::new(TestAllocator);
    let old_state = serialize_set(&old, Vec::new(), &mut work).unwrap();
    assert!(merged.merge(&old_state, &mut work).is_err());
    assert!(deserialize_set(&first_state, Vec::<Vec<u8>>::new(), &mut work).is_err());
    let mut trailing = first_state;
    trailing.push(0);
    assert!(merged.merge(&trailing, &mut work).is_err());
}

#[test]
fn variant_distinct_checked_cardinality_includes_the_matchable_set() {
    use novarocks_failure_types::FailureProjection;

    let mut work = ScalarWork::new(None);
    let mut state = VariantDistinctState::new(TestAllocator);
    state
        .insert_owned(
            scalar::scalar_bytes(TestAllocator, b"one", &mut work).unwrap(),
            &mut work,
        )
        .unwrap();
    state.add_independent(i64::MAX - 1).unwrap();
    let cause = state.add_independent(1).unwrap_err();
    assert_eq!(
        cause.failure_fact(),
        novarocks_functions::DataFailureReason::NumericOutOfRange.failure_fact()
    );
    assert_eq!(state.count().unwrap(), i64::MAX);
    let mut second = VariantDistinctState::new(TestAllocator);
    second.add_independent(1).unwrap();
    let second_state = second.serialize(Vec::new(), &mut work).unwrap();
    assert_eq!(
        state
            .merge(&second_state, &mut work)
            .unwrap_err()
            .failure_fact(),
        cause.failure_fact()
    );
}
