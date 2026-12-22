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

use arrow::array::{ArrayRef, Int32Array, StructArray};
use arrow::buffer::Buffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ptr::NonNull;
use std::sync::Arc;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static CALLS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
}
struct AllocationProbe;
// SAFETY: The wrapper delegates every allocator operation unchanged and only
// observes a thread-local counter, without allocating inside the observation.
unsafe impl GlobalAlloc for AllocationProbe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if TRACK.try_with(Cell::get).unwrap_or(false) {
            let _ = CALLS.try_with(|c| c.set(c.get() + 1));
            let _ = BYTES.try_with(|b| b.set(b.get() + layout.size()));
        }
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if TRACK.try_with(Cell::get).unwrap_or(false) {
            let _ = CALLS.try_with(|c| c.set(c.get() + 1));
        }
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if TRACK.try_with(Cell::get).unwrap_or(false) {
            let _ = CALLS.try_with(|c| c.set(c.get() + 1));
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}
#[global_allocator]
static ALLOCATOR: AllocationProbe = AllocationProbe;
fn allocations<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    CALLS.with(|c| c.set(0));
    BYTES.with(|b| b.set(0));
    TRACK.with(|c| c.set(true));
    let value = f();
    TRACK.with(|c| c.set(false));
    (value, CALLS.with(Cell::get), BYTES.with(Cell::get))
}
fn no_allocation<T>(f: impl FnOnce() -> T) -> T {
    CALLS.with(|c| c.set(0));
    TRACK.with(|c| c.set(true));
    let value = f();
    TRACK.with(|c| c.set(false));
    assert_eq!(
        CALLS.with(Cell::get),
        0,
        "a borrowed capacity proof must not allocate"
    );
    value
}
#[test]
fn standard_buffer_slice_reports_complete_allocator_layout_without_copy() {
    let mut values = Vec::<u8>::with_capacity(8192);
    values.extend_from_slice(b"payload");
    let capacity = values.capacity();
    let buffer = Buffer::from_vec(values);
    let alias = buffer.slice_with_length(2, 1);
    assert_eq!(alias.len(), 1);
    assert_eq!(no_allocation(|| alias.capacity()), capacity);
    assert_eq!(no_allocation(|| buffer.capacity()), capacity);
    assert_eq!(alias.data_ptr(), buffer.data_ptr());
}
/// A custom allocation reports only the region it declares. The complete
/// backing stays with the owner that created it, which accounts for it.
#[test]
fn custom_buffer_reports_only_its_declared_region() {
    let mut backing = Vec::<u8>::with_capacity(8192);
    backing.push(7);
    let pointer = NonNull::new(backing.as_mut_ptr()).unwrap();
    let owner = Arc::new(backing);
    let weak = Arc::downgrade(&owner);
    // SAFETY: owner retains the initialized one-byte region at pointer and
    // its complete backing until the last custom buffer alias is dropped.
    let buffer = unsafe { Buffer::from_custom_allocation(pointer, 1, owner) };
    let alias = buffer.clone();
    assert_eq!(no_allocation(|| buffer.capacity()), 1);
    assert_eq!(no_allocation(|| alias.capacity()), 1);
    drop(buffer);
    assert!(weak.upgrade().is_some());
    drop(alias);
    assert!(weak.upgrade().is_none());
}

/// Pins `ARROW_BUFFER_OWNER_METADATA_BOUND` against the owner record upstream
/// arrow-buffer actually allocates when a Vec becomes an immutable Buffer.
/// A pool-enabled arrow-buffer build grows this record and fails here.
#[test]
fn buffer_owner_metadata_bound_covers_the_actual_owner_allocation() {
    use novarocks_functions::array_projection::ARROW_BUFFER_OWNER_METADATA_BOUND;
    let values = vec![1_u8; 64];
    let (buffer, calls, bytes) = allocations(move || Buffer::from_vec(values));
    assert_eq!(
        calls, 1,
        "the payload Vec is moved; only the owner is allocated"
    );
    assert!(
        bytes <= ARROW_BUFFER_OWNER_METADATA_BOUND,
        "owner record {bytes} exceeds its fixed bound"
    );
    assert_eq!(buffer.len(), 64);
}

fn owned_root_field(
    name: String,
    data_type: DataType,
) -> novarocks_local_program::arrow_metadata_owner::MetadataOwnedField {
    use novarocks_local_program::arrow_metadata_owner::{ArrowMetadataOwner, MetadataOwnerLimits};
    ArrowMetadataOwner::try_new(
        Vec::new(),
        MetadataOwnerLimits {
            entries: 65536,
            construction_bytes: 1024 * 1024,
        },
    )
    .unwrap()
    .into_field(name, data_type, false)
}

fn owned_root_schema(
    field: novarocks_local_program::arrow_metadata_owner::MetadataOwnedField,
    extras: Vec<novarocks_local_program::arrow_metadata_owner::MetadataOwnedField>,
) -> Arc<novarocks_execution::exec::chunk::ChunkSchema> {
    use novarocks_execution::exec::chunk::{ChunkSchema, ChunkSlotSchema};
    use novarocks_local_program::arrow_metadata_owner::FieldMetadataOrigins;
    let mut owners = vec![field.clone()];
    owners.extend(extras);
    let origins = FieldMetadataOrigins::try_new(owners, 65536).unwrap();
    let slot = ChunkSlotSchema::try_new_with_metadata_origins(
        novarocks_local_program::SlotId::new(1),
        Arc::clone(field.field()),
        origins,
        None,
        Some(7),
    )
    .unwrap();
    Arc::new(ChunkSchema::try_new(vec![slot]).unwrap())
}

#[test]
fn whole_chunk_proof_refuses_foreign_equal_schema_with_unknown_empty_table_history() {
    use novarocks_execution::exec::chunk::{Chunk, RootArrayStorageError, validate_root_chunk};
    let schema = owned_root_schema(
        owned_root_field("value".into(), DataType::Int32),
        Vec::new(),
    );
    let mut unknown = std::collections::HashMap::with_capacity(8192);
    unknown.insert("deleted".into(), "value".into());
    unknown.clear();
    let actual = Arc::new(Schema::new_with_metadata(
        schema.arrow_schema_ref().fields().clone(),
        unknown,
    ));
    let batch = RecordBatch::try_new(
        Arc::clone(&actual),
        vec![Arc::new(Int32Array::from(vec![7]))],
    )
    .unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(batch, Arc::clone(&schema)).unwrap();
    assert!(Arc::ptr_eq(&chunk.record_batch().schema(), &actual));
    assert!(!Arc::ptr_eq(&actual, &schema.arrow_schema_ref()));
    assert_eq!(
        no_allocation(|| validate_root_chunk(&chunk)),
        Err(RootArrayStorageError::UnknownMetadataOwner)
    );
}

#[test]
fn whole_chunk_proof_refuses_foreign_nested_array_field_even_with_known_batch_schema() {
    use novarocks_execution::exec::chunk::{Chunk, RootArrayStorageError, validate_root_chunk};
    let child = owned_root_field("child".into(), DataType::Int32);
    let parent = owned_root_field(
        "parent".into(),
        DataType::Struct(vec![Arc::clone(child.field())].into()),
    );
    let schema = owned_root_schema(parent, vec![child.clone()]);
    let mut unknown = std::collections::HashMap::with_capacity(8192);
    unknown.insert("deleted".into(), "value".into());
    unknown.clear();
    let foreign = Arc::new(Field::new("child", DataType::Int32, false).with_metadata(unknown));
    let array = StructArray::try_new(
        vec![foreign].into(),
        vec![Arc::new(Int32Array::from(vec![7]))],
        None,
    )
    .unwrap();
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), vec![Arc::new(array)]).unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(batch, schema).unwrap();
    assert_eq!(
        no_allocation(|| validate_root_chunk(&chunk)),
        Err(RootArrayStorageError::UnknownMetadataOwner)
    );
}

#[test]
fn whole_chunk_proof_accepts_maximum_flat_dictionary_columns_with_shared_physical_owners() {
    use arrow::array::DictionaryArray;
    use arrow::datatypes::Int32Type;
    use novarocks_execution::exec::chunk::{
        Chunk, ChunkSchema, ChunkSlotSchema, validate_root_chunk,
    };
    use novarocks_local_program::arrow_metadata_owner::FieldMetadataOrigins;
    let dictionary = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0]),
            Arc::new(arrow::array::StringArray::from(vec!["x"])),
        )
        .unwrap(),
    ) as ArrayRef;
    let mut slots = Vec::with_capacity(4096);
    for index in 0..4096 {
        let field = owned_root_field(format!("c{index}"), dictionary.data_type().clone());
        let origins = FieldMetadataOrigins::try_new(vec![field.clone()], 1).unwrap();
        slots.push(
            ChunkSlotSchema::try_new_with_metadata_origins(
                novarocks_local_program::SlotId::new(index),
                Arc::clone(field.field()),
                origins,
                None,
                None,
            )
            .unwrap(),
        );
    }
    let schema = Arc::new(ChunkSchema::try_new(slots).unwrap());
    let batch = RecordBatch::try_new(schema.arrow_schema_ref(), vec![dictionary; 4096]).unwrap();
    let chunk = Chunk::try_new_with_chunk_schema(batch, schema).unwrap();
    no_allocation(|| validate_root_chunk(&chunk)).unwrap();
}
