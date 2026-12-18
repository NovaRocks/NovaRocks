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
    array::{Array, ArrayRef, Int32Array, ListArray},
    buffer::OffsetBuffer,
    datatypes::{DataType, Field},
};
use novarocks_execution::{
    exec::chunk::{ArrayNormalizationStep, Chunk, ChunkSchema},
    runtime::task::ExecutionFailure,
};
use novarocks_functions::{KernelFailure, testkit::json_array};
use novarocks_scalar_types::{
    ValueKind, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
    arrow_logical_type::{LogicalType, field_with_logical_type},
};

use super::typed_slot;

#[test]
fn typed_chunk_normalizes_actual_arrays_and_shares_semantics_and_payload() {
    let storage = ValueTypeStorageLifetime::pure();
    let item = ValueTypeRef::try_new(
        ValueKind::Nominal(ValueLogicalType::Json),
        true,
        storage.clone(),
    )
    .unwrap();
    let list = ValueTypeRef::try_new(ValueKind::List(item.clone()), true, storage.clone()).unwrap();
    let item_field = Arc::new(field_with_logical_type(
        Field::new("foreign_element", DataType::LargeBinary, true),
        LogicalType::Json,
    ));
    let values: ArrayRef = Arc::new(json_array(&[Some("{}"), None]));
    let array: ArrayRef = Arc::new(
        ListArray::try_new(
            item_field.clone(),
            OffsetBuffer::from_lengths([2]),
            values.clone(),
            None,
        )
        .unwrap(),
    );
    let slot = typed_slot(
        Field::new("items", DataType::List(item_field), true),
        list.clone(),
        storage.clone(),
    );
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage).unwrap());
    let chunk = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema.clone(),
        vec![array.clone()],
        1,
        |_| Ok(()),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&schema, &chunk.chunk_schema_ref()));
    assert!(
        chunk.chunk_schema().slots()[0]
            .field_schema()
            .value_type()
            .shares_storage(&list)
    );
    let normalized = chunk.columns()[0]
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(Arc::ptr_eq(normalized.values(), &values));
    let DataType::List(field) = normalized.data_type() else {
        panic!("list")
    };
    assert_eq!(field.name(), "item");
    assert!(field.metadata().is_empty());
    assert!(
        item.shares_storage(
            chunk.chunk_schema().slots()[0]
                .field_schema()
                .list_item()
                .unwrap()
        )
    );
    let unchanged = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema,
        chunk.columns().to_vec(),
        1,
        |_| Ok(()),
    )
    .unwrap();
    assert!(Arc::ptr_eq(&chunk.columns()[0], &unchanged.columns()[0]));
    let DataType::List(original) = array.data_type() else {
        panic!("list")
    };
    assert_eq!(original.name(), "foreign_element");
    assert!(!original.metadata().is_empty());
}

#[test]
fn typed_chunk_refusal_and_required_null_do_not_widen_or_mutate_source() {
    let storage = ValueTypeStorageLifetime::pure();
    let item =
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int32), true, storage.clone()).unwrap();
    let list = ValueTypeRef::try_new(ValueKind::List(item), true, storage.clone()).unwrap();
    let field = Arc::new(Field::new("external", DataType::Int32, true));
    let values: ArrayRef = Arc::new(Int32Array::from(vec![Some(7)]));
    let input: ArrayRef = Arc::new(
        ListArray::try_new(field.clone(), OffsetBuffer::from_lengths([1]), values, None).unwrap(),
    );
    let slot = typed_slot(
        Field::new("items", DataType::List(field), true),
        list,
        storage.clone(),
    );
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap());
    let refused = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema,
        vec![input.clone()],
        1,
        |step| match step {
            ArrayNormalizationStep::RebuildField { .. } => {
                Err(ExecutionFailure::from(KernelFailure::Cancelled))
            }
            _ => Ok(()),
        },
    );
    assert_eq!(
        refused.unwrap_err(),
        ExecutionFailure::from(KernelFailure::Cancelled)
    );
    let DataType::List(field) = input.data_type() else {
        panic!("list")
    };
    assert_eq!(field.name(), "external");
    let value =
        ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int32), false, storage.clone()).unwrap();
    let slot = typed_slot(
        Field::new("required", DataType::Int32, false),
        value,
        storage.clone(),
    );
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage).unwrap());
    let nulls: ArrayRef = Arc::new(Int32Array::from(vec![None]));
    let error = Chunk::try_new_typed_with_columns_observed::<ExecutionFailure, _>(
        schema.clone(),
        vec![nulls],
        1,
        |_| Ok(()),
    )
    .unwrap_err();
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(&error),
        novarocks_failure_types::FailureProjection::failure_fact(
            &novarocks_value_arrays::ValueError::Invariant(
                novarocks_value_arrays::ValueViolation::RequiredNull
            )
        )
    );
    assert!(!schema.slots()[0].nullable());
}
