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

use arrow::{
    array::{BinaryArray, StringArray},
    datatypes::{DataType, Field, Schema},
    record_batch::RecordBatch,
};
use novarocks_execution::{
    exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema},
    runtime::task::ExecutionFailure,
};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::{
    TypedValueBinding, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    arrow_logical_type::{LogicalType, field_with_logical_type, logical_type_of_field},
};

mod dictionary;
mod lifetime;
mod normalization;

fn typed_slot(
    field: Field,
    value: ValueTypeRef,
    storage: ValueTypeStorageLifetime,
) -> ChunkSlotSchema {
    typed_slot_at(91, field, value, storage)
}

fn typed_slot_at(
    slot: u32,
    field: Field,
    value: ValueTypeRef,
    storage: ValueTypeStorageLifetime,
) -> ChunkSlotSchema {
    let layout = ValueLayout::try_new(field.data_type(), storage.clone()).unwrap();
    let binding = TypedValueBinding::try_new(value, layout).unwrap();
    ChunkSlotSchema::try_new_typed(SlotId::new(slot), Arc::new(field), binding, None, storage)
        .unwrap()
}

#[test]
fn strict_rejects_duplicate_slot_id() {
    let err = ChunkSchema::try_new(vec![
        ChunkSlotSchema::new_with_field(
            SlotId::new(1),
            Field::new("a", DataType::Int32, true),
            None,
            None,
        ),
        ChunkSlotSchema::new_with_field(
            SlotId::new(1),
            Field::new("b", DataType::Int32, true),
            None,
            None,
        ),
    ])
    .expect_err("duplicate slot ids should fail");
    assert!(err.to_string().contains("duplicate slot id"), "err={}", err);
}

#[test]
fn chunk_schema_recovers_logical_metadata_and_unique_id() {
    let object_field =
        field_with_logical_type(Field::new("a", DataType::Binary, true), LogicalType::Object);
    let schema = Arc::new(Schema::new(vec![object_field.clone()]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(BinaryArray::from(vec![Some(b"x".as_slice())]))],
    )
    .expect("record batch");
    let chunk = Chunk::try_new_with_chunk_schema(
        batch,
        Arc::new(
            ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
                SlotId::new(7),
                object_field,
                None,
                Some(77),
            )])
            .expect("chunk schema"),
        ),
    )
    .expect("chunk");
    let slot = chunk
        .chunk_schema()
        .slot(SlotId::new(7))
        .expect("slot schema");
    assert_eq!(slot.data_type(), &DataType::Binary);
    assert_eq!(
        slot.field_schema().logical_type(),
        Some(novarocks_scalar_types::ValueLogicalType::Object)
    );
    assert_eq!(
        logical_type_of_field(slot.field()),
        Some(LogicalType::Object)
    );
    assert_eq!(slot.name(), "a");
    assert_eq!(slot.unique_id(), Some(77));
}

#[test]
fn try_new_with_columns_rejects_utf8_binary_type_drift() {
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(9),
            Field::new("payload", DataType::Binary, true),
            None,
            None,
        )])
        .expect("chunk schema"),
    );

    for values in [vec![Some("abc")], vec![Some("abc"), Some("xyz")]] {
        let column = Arc::new(StringArray::from(values));
        let err = Chunk::try_new_with_columns(schema.clone(), vec![column])
            .expect_err("runtime schema must reject Utf8/Binary descriptor drift");
        assert!(
            err.to_string().contains("chunk schema type mismatch"),
            "err={err}"
        );
        assert!(err.to_string().contains("slot 9 (payload)"), "err={err}");
    }
}

#[test]
fn typed_chunk_zero_channels_retains_positive_row_count() {
    let schema =
        Arc::new(ChunkSchema::try_new_typed(Vec::new(), ValueTypeStorageLifetime::pure()).unwrap());
    let chunk = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema,
        Vec::new(),
        37,
        |_| Ok(()),
    )
    .unwrap();
    assert_eq!(chunk.len(), 37);
    assert_eq!(chunk.columns().len(), 0);
    assert_eq!(
        chunk
            .slice_typed_observed::<ExecutionFailure, _>(
                3,
                9,
                ValueTypeStorageLifetime::pure(),
                |_| Ok(())
            )
            .unwrap()
            .len(),
        9
    );
}
