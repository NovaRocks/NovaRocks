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

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use arrow::{
    array::{ArrayRef, ListArray, StringArray},
    buffer::OffsetBuffer,
    datatypes::{DataType, Field},
};
use novarocks_execution::{
    exec::chunk::{Chunk, ChunkSchema},
    runtime::task::ExecutionFailure,
};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::{
    ValueKind, ValueTypeRef, ValueTypeStorageHold, ValueTypeStorageLifetime,
};

use super::typed_slot;

struct Hold(Arc<AtomicUsize>);

impl ValueTypeStorageHold for Hold {}

impl Drop for Hold {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn hold(released: &Arc<AtomicUsize>) -> ValueTypeStorageLifetime {
    ValueTypeStorageLifetime::held(Arc::new(Hold(released.clone())))
}

#[test]
fn typed_chunk_schema_drop_leaves_binding_child_and_projection_lifetimes_live() {
    let released = Arc::new(AtomicUsize::new(0));
    let storage = hold(&released);
    let item = ValueTypeRef::try_new(ValueKind::String, true, storage.clone()).unwrap();
    let list = ValueTypeRef::try_new(ValueKind::List(item), true, storage.clone()).unwrap();
    let slot = typed_slot(
        Field::new(
            "items",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        list,
        storage.clone(),
    );
    let binding = slot.typed_binding().clone();
    let child = slot.field_schema().list_item().unwrap().clone();
    let schema = ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap();
    let projected = schema
        .project_by_slots_typed(&[SlotId::new(91)], storage.clone())
        .unwrap();
    drop(storage);
    drop(schema);
    drop(binding);
    drop(child);
    assert_eq!(released.load(Ordering::SeqCst), 0);
    drop(projected);
    assert_eq!(released.load(Ordering::SeqCst), 1);
}

#[test]
fn typed_slice_releases_intermediate_wrapper_hold_and_keeps_shared_creation_hold() {
    let original_released = Arc::new(AtomicUsize::new(0));
    let first_released = Arc::new(AtomicUsize::new(0));
    let second_released = Arc::new(AtomicUsize::new(0));
    let pure = ValueTypeStorageLifetime::pure();
    let item = ValueTypeRef::try_new(ValueKind::String, true, pure.clone()).unwrap();
    let value = ValueTypeRef::try_new(ValueKind::List(item), true, pure.clone()).unwrap();
    let field = Arc::new(Field::new("external_item", DataType::Utf8, true));
    let array: ArrayRef = Arc::new(
        ListArray::try_new(
            field.clone(),
            OffsetBuffer::from_lengths([1, 1]),
            Arc::new(StringArray::from(vec!["a", "b"])),
            None,
        )
        .unwrap(),
    );
    let slot = typed_slot(
        Field::new("items", DataType::List(field), true),
        value,
        pure.clone(),
    );
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], pure).unwrap());
    let original = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        schema,
        vec![array],
        2,
        hold(&original_released),
        |_| Ok(()),
    )
    .unwrap();
    let first = original
        .slice_typed_observed::<ExecutionFailure, _>(0, 2, hold(&first_released), |_| Ok(()))
        .unwrap();
    let second = first
        .slice_typed_observed::<ExecutionFailure, _>(1, 1, hold(&second_released), |_| Ok(()))
        .unwrap();
    drop(original);
    drop(first);
    assert_eq!(first_released.load(Ordering::SeqCst), 1);
    assert_eq!(original_released.load(Ordering::SeqCst), 0);
    assert_eq!(second_released.load(Ordering::SeqCst), 0);
    drop(second);
    assert_eq!(original_released.load(Ordering::SeqCst), 1);
    assert_eq!(second_released.load(Ordering::SeqCst), 1);
}
