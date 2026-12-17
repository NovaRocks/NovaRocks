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

//! Observe the actual shard layout requests and the point at which a new
//! key becomes probeable. The public scan only exposes the final row mask.

use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::{Arc, Mutex};

use allocator_api2::alloc::{AllocError, Allocator, Global};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_functions::allocation_failure::AllocationRefusalSource;

use super::super::key_storage::{EqualityUnion, Key, KeyAllocator};
use super::{EqualityColumnBinding, EqualityFieldGroup, data_batch, table_schema};
use crate::file_reader::equality_delete::{BorrowedPart, EqualityPart as P};

#[derive(Default)]
struct Calls {
    requests: Vec<Layout>,
    fail_at: Option<usize>,
    live: usize,
}

#[derive(Default, Clone)]
struct RecordingAllocator(Arc<Mutex<Calls>>);

// SAFETY: All successful blocks come from Global, and every clone frees them
// through Global with the original layout.
unsafe impl Allocator for RecordingAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        let mut calls = self.0.lock().unwrap();
        calls.requests.push(layout);
        if calls.fail_at == Some(calls.requests.len()) {
            return Err(AllocError);
        }
        let block = Global.allocate(layout)?;
        calls.live += layout.size();
        Ok(block)
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        self.0.lock().unwrap().live -= layout.size();
        // SAFETY: The caller holds this exact allocation returned by Global.
        unsafe { Global.deallocate(ptr, layout) };
    }
}

impl KeyAllocator for RecordingAllocator {
    fn reserve<E: AllocationRefusalSource>(
        &self,
        operation: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), ConnectorError> {
        operation().map_err(|e| {
            assert_eq!(e.allocator_refusal(), Some(true));
            assert_eq!(
                e.requested_bytes(),
                self.0.lock().unwrap().requests.last().map(Layout::size)
            );
            ConnectorError::new(ConnectorErrorKind::ResourceExhausted, "Injected refusal")
        })
    }
}

fn union(alloc: &RecordingAllocator) -> EqualityUnion<RecordingAllocator> {
    EqualityUnion::new(
        EqualityFieldGroup::bind(&[1, 3], &table_schema()).unwrap(),
        alloc.clone(),
    )
}

#[test]
fn one_borrowed_row_probes_independent_buckets_and_keeps_equal_sequence_rows() {
    let alloc = RecordingAllocator::default();
    let from = union(&alloc);
    let to = union(&alloc);
    let data = data_batch(&[9, 9, 11, 11], &["foo", "foo", "foo", "bar"]);
    let binding =
        EqualityColumnBinding::bind_materialized_page(data.schema(), &from.group).unwrap();
    let mut rows = binding.rows_after_schema_validation(&data).unwrap();
    let first = Key::new(rows.key(0).unwrap());
    from.merge(first, 3, || Ok(())).unwrap();
    to.merge(first, 4, || Ok(())).unwrap();
    to.merge(first, 2, || Ok(())).unwrap();
    let mut visible_difference = Vec::new();
    for row in 0..data.num_rows() {
        let key = Key::new(rows.key(row).unwrap());
        let removed_from = from.deletes(key, 3).unwrap();
        let removed_to = to.deletes(key, 3).unwrap();
        visible_difference.push(!removed_from && removed_to);
    }
    assert_eq!(visible_difference, [true, true, false, false]);
}

fn collision<'a>(parts: &'a [BorrowedPart<'a>]) -> Key<'a> {
    Key::new(parts).with_hash(0)
}

#[test]
fn collisions_compare_components_types_lengths_nulls_and_empty_bytes() {
    let union = union(&RecordingAllocator::default());
    let keys: [[BorrowedPart<'_>; 2]; 6] = [
        [P::String(b"a"), P::Binary(b"bc")],
        [P::String(b"ab"), P::Binary(b"c")],
        [P::String(b"ab"), P::String(b"c")],
        [P::String(b"abc"), P::Binary(b"")],
        [P::String(b"abc"), P::Null],
        [P::String(b"abc"), P::String(b"")],
    ];
    for (index, parts) in keys.iter().enumerate() {
        union
            .merge(collision(parts), index as i64, || Ok(()))
            .unwrap();
    }
    for (index, parts) in keys.iter().enumerate() {
        assert!(union.deletes(collision(parts), index as i64 - 1).unwrap());
        assert!(!union.deletes(collision(parts), index as i64).unwrap());
    }
}

#[test]
fn short_bytes_grow_in_blocks_independently_of_table_capacity() {
    let exercise = |bytes: &[u8]| {
        let alloc = RecordingAllocator::default();
        let union = union(&alloc);
        assert!(alloc.0.lock().unwrap().requests.is_empty());
        let parts = |i| [P::Long(i), P::String(bytes), P::Binary(bytes)];
        for i in 0..512 {
            union.merge(collision(&parts(i)), 9, || Ok(())).unwrap();
        }
        let before = union.diagnostics().unwrap();
        assert_eq!(before.keys, 512);
        assert!(before.record_capacity_bytes > 512);
        assert!(before.byte_capacity > 512);
        let requests = alloc.0.lock().unwrap().requests.clone();
        assert!(requests.len() < before.keys);
        assert!(requests.iter().any(|l| l.size() == 512));
        for i in 0..512 {
            let row = parts(i);
            let key = collision(&row);
            assert!(union.deletes(key, 8).unwrap());
            union
                .merge(key, 11, || panic!("hit reserved a new key"))
                .unwrap();
            assert!(union.deletes(key, 10).unwrap());
        }
        assert_eq!(before, union.diagnostics().unwrap());
        assert_eq!(requests, alloc.0.lock().unwrap().requests);
        drop(union);
        assert_eq!(alloc.0.lock().unwrap().live, 0);
        before
    };
    let small = exercise(b"x");
    let large = exercise(b"longer");
    assert_eq!(small.table_capacity, large.table_capacity);
    assert_eq!(small.record_capacity_bytes, large.record_capacity_bytes);
    assert!(small.byte_capacity < large.byte_capacity);
    assert_eq!(large.payload_bytes - small.payload_bytes, 512 * 2 * 5);
}

#[test]
fn each_initial_allocation_can_fail_without_publishing_partial_records() {
    let parts: [BorrowedPart<'_>; 2] = [P::Long(10), P::String(b"new")];
    let key = Key::new(&parts);
    let baseline = RecordingAllocator::default();
    union(&baseline).merge(key, 7, || Ok(())).unwrap();
    let count = baseline.0.lock().unwrap().requests.len();
    assert!(count > 1);
    for fail_at in 1..=count {
        let alloc = RecordingAllocator::default();
        alloc.0.lock().unwrap().fail_at = Some(fail_at);
        let union = union(&alloc);
        let error = union.merge(key, 99, || Ok(())).unwrap_err();
        assert_eq!(error.kind(), ConnectorErrorKind::ResourceExhausted);
        assert!(!union.deletes(key, 1).unwrap());
        assert_eq!(union.diagnostics().unwrap().payload_bytes, 0);
        assert_eq!(alloc.0.lock().unwrap().requests.len(), fail_at);
        union.merge(key, 5, || Ok(())).unwrap();
        assert!(!union.deletes(key, 5).unwrap());
        assert!(union.deletes(key, 4).unwrap());
        drop(union);
        assert_eq!(alloc.0.lock().unwrap().live, 0);
    }
}

#[test]
fn failed_rehash_or_byte_block_preserves_old_entries_and_reserved_insert_cannot_allocate() {
    let alloc = RecordingAllocator::default();
    let union = union(&alloc);
    let parts = |i| [P::Long(i), P::String(&b"a"[..])];
    union.merge(collision(&parts(0)), 3, || Ok(())).unwrap();
    let capacity = union.diagnostics().unwrap().table_capacity as i64;
    for i in 1..capacity {
        union.merge(collision(&parts(i)), 3, || Ok(())).unwrap();
    }
    let original = union.diagnostics().unwrap();
    let fail_next = || {
        let mut calls = alloc.0.lock().unwrap();
        calls.fail_at = Some(calls.requests.len() + 1);
    };
    fail_next();
    let missing = parts(capacity);
    let key = collision(&missing);
    assert!(union.merge(key, 99, || Ok(())).is_err());
    assert_eq!(original, union.diagnostics().unwrap());
    assert!(union.deletes(collision(&parts(0)), 2).unwrap());
    assert!(!union.deletes(key, 1).unwrap());
    let mut reserved = 0;
    union
        .merge(key, 4, || {
            reserved = alloc.0.lock().unwrap().requests.len();
            Ok(())
        })
        .unwrap();
    assert_eq!(reserved, alloc.0.lock().unwrap().requests.len());
    let wide = vec![0; original.byte_capacity + 1];
    let row = [P::Long(2), P::String(wide.as_slice())];
    let wide_key = collision(&row);
    fail_next();
    let before = union.diagnostics().unwrap();
    assert!(union.merge(wide_key, 7, || Ok(())).is_err());
    assert_eq!(before, union.diagnostics().unwrap());
    assert!(!union.deletes(wide_key, 1).unwrap());
    assert!(union.deletes(key, 3).unwrap());
    let error = union
        .merge(wide_key, 7, || {
            Err(ConnectorError::observed_cancellation("stopped"))
        })
        .unwrap_err();
    assert_eq!(error.kind(), ConnectorErrorKind::Cancelled);
    assert_eq!(
        before.payload_bytes,
        union.diagnostics().unwrap().payload_bytes
    );
    assert!(!union.deletes(wide_key, 1).unwrap());
}

#[test]
fn historical_file_rows_and_dictionary_probes_agree_with_the_owned_reference() {
    use super::{ArrowSchema, DataType, RecordBatch, identified};
    use arrow::array::{DictionaryArray, Int32Array, StringArray, StringViewArray};
    use arrow::datatypes::Int32Type;

    let union = union(&RecordingAllocator::default());
    let reference = {
        let physical = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![
                identified("old_id", DataType::Int32, 1),
                identified("old_value", DataType::Utf8, 3),
            ])),
            vec![
                Arc::new(Int32Array::from(vec![7, 7, 8])),
                Arc::new(StringArray::from(vec![Some("value"), Some("value"), None])),
            ],
        )
        .unwrap();
        let binding = EqualityColumnBinding::bind(physical.schema(), &union.group).unwrap();
        let mut rows = binding.rows_after_schema_validation(&physical).unwrap();
        for row in 0..physical.num_rows() {
            union
                .merge(Key::new(rows.key(row).unwrap()), 10, || Ok(()))
                .unwrap();
        }
        binding.keys(&physical).unwrap()
    };
    // The source buffers have gone away. The dictionary has distinct values
    // for a NULL dictionary key and a valid key pointing to a NULL value.
    let dictionary = DictionaryArray::<Int32Type>::try_new(
        Int32Array::from(vec![Some(1), Some(0), Some(2), None]),
        Arc::new(StringViewArray::from(vec![
            Some("other"),
            Some("value"),
            None,
        ])),
    )
    .unwrap();
    let page = RecordBatch::try_new(
        Arc::new(ArrowSchema::new(vec![
            identified(
                "alias",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8View)),
                3,
            ),
            identified("hidden", DataType::Int64, 1),
        ])),
        vec![
            Arc::new(dictionary),
            Arc::new(super::Int64Array::from(vec![7, 7, 8, 8])),
        ],
    )
    .unwrap();
    let binding =
        EqualityColumnBinding::bind_materialized_page(page.schema(), &union.group).unwrap();
    let owned = binding.keys(&page).unwrap();
    let mut rows = binding.rows_after_schema_validation(&page).unwrap();
    let mut removed = Vec::new();
    for (row, old_key) in owned.iter().enumerate() {
        let key = Key::new(rows.key(row).unwrap());
        let deleted = union.deletes(key, 9).unwrap();
        assert_eq!(deleted, reference.contains(old_key));
        removed.push(deleted);
    }
    assert_eq!(removed, [true, false, true, true]);
    assert_eq!(union.diagnostics().unwrap().keys, 2);
}
