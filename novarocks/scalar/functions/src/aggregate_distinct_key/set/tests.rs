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

//! Collisions, refused growth and exact retention cannot be forced or seen
//! through an aggregate call, so the set is exercised directly here.

use super::*;
use crate::aggregate_distinct_key::prepare;
use crate::testkit::CompileRecorder;
use crate::testkit::invocation::{Control, Host};
use crate::{FunctionValueType, json_value::VERSION};
use arrow_array::{Array, ArrayRef, Float64Array, LargeBinaryArray, ListArray, StringArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field};
use novarocks_scalar_types::{
    CompileCheckpoints, CompilePhase, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
    ValueTypeStorageLifetime,
};
use novarocks_value_arrays::hash_eq::PreparedKeyOperations;
use std::sync::Arc;

fn keys(host: &Arc<Host>) -> DistinctKeys {
    DistinctKeys::new(HostAggregateAllocator::try_new(host.clone()).unwrap())
}

fn observed<T>(
    control: &Control,
    f: impl FnOnce(&mut EvaluationCheckpoints<'_>) -> Result<T, KernelFailure>,
) -> Result<T, KernelFailure> {
    let mut work = EvaluationCheckpoints::new(control);
    let result = f(&mut work);
    work.finish_result(result)
}

fn operations(ty: &FunctionValueType) -> PreparedKeyOperations {
    let control = CompileRecorder::new(None);
    let mut compile =
        CompileCheckpoints::try_new(&control, CompilePhase::FunctionSpecialization).unwrap();
    let key = prepare(ty, &mut compile).unwrap();
    compile.finish().unwrap();
    key
}

fn contents(keys: &DistinctKeys) -> Vec<Vec<u8>> {
    let mut values: Vec<_> = keys.iter().map(<[u8]>::to_vec).collect();
    values.sort_unstable();
    values
}

#[test]
fn equal_hashes_still_compare_the_complete_keys() {
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    observed(&control, |work| {
        assert!(set.insert_hashed(7, b"left", work)?);
        assert!(set.insert_hashed(7, b"right", work)?);
        assert!(set.insert_hashed(7, b"lef", work)?);
        assert!(!set.insert_hashed(7, b"left", work)?);
        assert!(!set.insert_hashed(7, b"right", work)?);
        Ok(())
    })
    .unwrap();
    assert_eq!(
        contents(&set),
        [b"lef".to_vec(), b"left".to_vec(), b"right".to_vec()]
    );
    drop(set);
    host.released();
}

#[test]
fn lookup_agrees_with_a_byte_scan_and_a_repeat_changes_nothing() {
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    let stored = [
        vec![],
        vec![0],
        vec![0, 0],
        vec![0, 1],
        vec![255],
        (0..=255).collect(),
        vec![42; BLOCK],
        [vec![42; BLOCK], vec![0]].concat(),
        [vec![42; BLOCK], vec![1]].concat(),
    ];
    observed(&control, |work| {
        for key in &stored {
            assert!(set.insert(key, work)?);
        }
        let before = (contents(&set), set.retained_bytes());
        let attempts = host.attempts();
        for key in &stored {
            assert!(!set.insert(key, work)?);
        }
        assert_eq!((contents(&set), set.retained_bytes()), before);
        assert_eq!(host.attempts(), attempts);
        for key in &stored {
            let mut query = key.clone();
            query.push(255);
            let scan = contents(&set).contains(&query);
            assert_eq!(!set.insert(&query, work)?, scan);
        }
        Ok(())
    })
    .unwrap();
    drop(set);
    host.released();
}

#[test]
fn retained_bytes_are_the_host_allocations() {
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    let metadata = set.allocator().metadata_bytes();
    observed(&control, |work| {
        for size in 1..200_usize {
            set.insert(&vec![size as u8; size], work)?;
            assert_eq!(set.retained_bytes() + metadata, host.live_bytes());
        }
        set.clear(work)
    })
    .unwrap();
    assert_eq!((set.len(), set.independent()), (0, 0));
    drop(set);
    host.released();
}

#[test]
fn refused_growth_keeps_the_cause_the_keys_and_the_capacity() {
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    observed(&control, |work| {
        set.insert(&[0], work)?;
        let mut next = 1_u8;
        while set.len() < set.table.capacity() {
            set.insert(&[next], work)?;
            next += 1;
        }
        let before = (contents(&set), set.retained_bytes());
        let attempts = host.attempts();
        // The table grows first. Refusing it must not copy the new key.
        host.arm_allocation(0, KernelFailure::DeadlineExceeded);
        assert!(matches!(
            set.insert(&[255], work),
            Err(KernelFailure::DeadlineExceeded)
        ));
        assert_eq!(host.attempts(), attempts + 1);
        assert_eq!((contents(&set), set.retained_bytes()), before);
        *host.refusal.lock().unwrap() = None;
        assert!(set.insert(&[255], work)?);
        Ok(())
    })
    .unwrap();
    drop(set);
    host.released();
}

#[test]
fn unique_keys_are_observed_in_linear_work() {
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    let rows = 4096_u64;
    observed(&control, |work| {
        for value in 0..rows {
            assert!(set.insert(&value.to_le_bytes(), work)?);
        }
        Ok(())
    })
    .unwrap();
    let checks = control.trace.lock().unwrap().len();
    assert!(checks <= rows as usize * 16, "{checks} observations");
    drop(set);
    host.released();
}

#[test]
fn nested_json_keys_keep_the_number_domain_and_separate_json_null() {
    // [1], [1.0], [JSON null], [SQL NULL]. The first two use different
    // carriers for the same JSON number under NovaRocks' grouping relation.
    let one = [VERSION, 0x4a, 1, 0, 0, 0];
    let mut equal = [VERSION, 0x50, 0, 0, 0, 0, 0, 0, 0, 0];
    equal[2..].copy_from_slice(&1.0_f64.to_le_bytes());
    let null = [VERSION, 0x20];
    let array: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new("item", DataType::LargeBinary, true)),
        OffsetBuffer::from_lengths([1, 1, 1, 1]),
        Arc::new(LargeBinaryArray::from(vec![
            Some(one.as_slice()),
            Some(equal.as_slice()),
            Some(null.as_slice()),
            None,
        ])),
        None,
    ));
    let json = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let storage = ValueTypeStorageLifetime::pure();
    let list = ValueTypeRef::try_new(
        ValueKind::List(json.value_type().clone()),
        true,
        storage.clone(),
    )
    .unwrap();
    let input = FunctionValueType::try_from_value(
        list,
        ValueLayout::try_new(array.data_type(), storage).unwrap(),
    )
    .unwrap();
    let key = operations(&input);

    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    observed(&control, |work| {
        let bound = Bound::bind(&key, &array, work)?;
        for (row, expected) in [true, false, true, true].into_iter().enumerate() {
            assert_eq!(set.admit(&bound, row, work)?, expected);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!((set.len(), set.independent()), (3, 0));
    drop(set);
    host.released();
}

#[test]
fn unmatchable_keys_contribute_every_time_without_an_entry() {
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    observed(&control, |work| {
        assert!(set.insert(b"key", work)?);
        set.add_independent(2);
        assert!(!set.insert(b"key", work)?);
        Ok(())
    })
    .unwrap();
    assert_eq!((set.len(), set.independent()), (1, 2));
    drop(set);
    host.released();
}

#[test]
fn a_repeated_scalar_is_looked_up_without_allocating() {
    let ty = FunctionValueType::from_legacy_declared_projection(DataType::Float64, true);
    let array: ArrayRef = Arc::new(Float64Array::from(vec![
        0.0,
        1.5,
        f64::NAN,
        -0.0,
        -f64::NAN,
    ]));
    let key = operations(&ty);
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    observed(&control, |work| {
        let bound = Bound::bind(&key, &array, work)?;
        for row in 0..3 {
            assert!(set.admit(&bound, row, work)?);
        }
        let before = host.attempts();
        for row in [0, 1, 2, 3, 4] {
            assert!(!set.admit(&bound, row, work)?);
        }
        assert_eq!(host.attempts(), before);
        Ok(())
    })
    .unwrap();
    assert_eq!(set.len(), 3);
    drop(set);
    host.released();
}

#[test]
fn a_large_key_preserves_allocator_and_cancellation_failures() {
    let ty = FunctionValueType::from_legacy_declared_projection(DataType::Utf8, true);
    let array: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(16 * 1024)]));
    let key = operations(&ty);
    // Also report where the repeated key starts, and the total observations.
    let execute = |host: &Arc<Host>, stop: Option<usize>| {
        let control = Control {
            refusal: stop.map(|at| (at, KernelFailure::Cancelled)),
            ..Control::default()
        };
        let mut set = keys(host);
        let mut first = 0;
        let result = observed(&control, |work| {
            let bound = Bound::bind(&key, &array, work)?;
            assert!(set.admit(&bound, 0, work)?);
            first = control.trace.lock().unwrap().len();
            assert!(!set.admit(&bound, 0, work)?);
            Ok(())
        });
        assert_eq!(set.len(), usize::from(first != 0));
        drop(set);
        host.released();
        let checks = control.trace.lock().unwrap().len();
        (result, first, checks)
    };
    let host = Host::with_limit(usize::MAX);
    let (result, first, checks) = execute(&host, None);
    result.unwrap();
    // Every later stop lands in writing, hashing or comparing the repeat.
    assert!(checks > first + 2);
    for stop in first..checks {
        assert!(matches!(
            execute(&Host::with_limit(usize::MAX), Some(stop)).0,
            Err(KernelFailure::Cancelled)
        ));
    }
    let allocations = host.attempts();
    assert!(allocations > 3);
    // Allocation zero is the allocator's own record.
    for refused in 1..4 {
        let host = Host::with_limit(usize::MAX);
        host.arm_allocation(refused, KernelFailure::DeadlineExceeded);
        let (result, first, _) = execute(&host, None);
        assert!(matches!(result, Err(KernelFailure::DeadlineExceeded)));
        assert_eq!(first, 0);
    }
}

#[test]
fn a_row_key_covers_every_argument_and_grows_past_the_stack_buffer() {
    let text = FunctionValueType::from_legacy_declared_projection(DataType::Utf8, true);
    let long = "x".repeat(SHORT_KEY);
    let left: ArrayRef = Arc::new(StringArray::from(vec![
        Some("ab"),
        Some("a"),
        Some("ab"),
        None,
        None,
        Some(long.as_str()),
        Some(long.as_str()),
        Some(long.as_str()),
    ]));
    let right: ArrayRef = Arc::new(StringArray::from(vec![
        Some("c"),
        Some("bc"),
        Some("c"),
        Some("c"),
        Some("c"),
        Some("c"),
        Some("d"),
        Some("c"),
    ]));
    let key = operations(&text);
    let host = Host::with_limit(usize::MAX);
    let control = Control::default();
    let mut set = keys(&host);
    observed(&control, |work| {
        let bound = [
            Bound::bind(&key, &left, work)?,
            Bound::bind(&key, &right, work)?,
        ];
        let expected = [true, true, false, true, false, true, true, false];
        for (row, expected) in expected.into_iter().enumerate() {
            let arguments = bound.iter().map(|bound| (bound, row));
            assert_eq!(set.admit_row(arguments, work)?, expected, "row {row}");
        }
        Ok(())
    })
    .unwrap();
    assert_eq!((set.len(), set.independent()), (5, 0));
    drop(set);
    host.released();
}
