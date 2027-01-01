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

use arrow::array::{Array, ArrayRef, Int16Array, Int32Array, ListArray, RecordBatch};
use arrow::datatypes::{DataType, Int32Type, SchemaRef};
use paimon::arrow::{cast_array_for_schema_evolution, visible_generic_list};
use paimon::spec::{DataField, DataType as PaimonType, IntType, SmallIntType};
use paimon::table::ObjectTable;

use super::read_schema;

#[test]
fn sdk_schema_preserves_field_identity_and_nullable_values() {
    let fields = [
        DataField::new(42, "amount".into(), PaimonType::Int(IntType::new())),
        DataField::new(
            3,
            "id".into(),
            PaimonType::Int(IntType::with_nullable(false)),
        ),
    ];
    let schema: SchemaRef = read_schema(&fields).unwrap();
    let original: ArrayRef = Arc::new(Int16Array::from(vec![
        Some(999),
        Some(50),
        None,
        Some(-1),
        Some(998),
    ]));
    let amounts: ArrayRef = cast_array_for_schema_evolution(
        &original.slice(1, 3),
        &PaimonType::SmallInt(SmallIntType::new()),
        fields[0].data_type(),
    )
    .unwrap();
    let ids = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let batch = RecordBatch::try_new(schema.clone(), vec![amounts.clone(), ids]).unwrap();

    assert!(Arc::ptr_eq(&schema, &batch.schema()));
    assert_eq!(batch.num_rows(), 3);
    for (index, (name, id, nullable)) in [("amount", "42", true), ("id", "3", false)]
        .into_iter()
        .enumerate()
    {
        let field = schema.field(index);
        assert_eq!(field.name(), name);
        assert_eq!(field.data_type(), &DataType::Int32);
        assert_eq!(field.is_nullable(), nullable);
        assert_eq!(
            field.metadata().get("PARQUET:field_id").map(String::as_str),
            Some(id)
        );
    }
    let column = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert!(Arc::ptr_eq(batch.column(0), &amounts));
    assert_eq!(column.value(0), 50);
    assert!(column.is_null(1));
    assert_eq!(column.value(2), -1);
}

#[test]
fn sdk_batch_preserves_empty_projection_result_and_field_order() {
    // This public batch constructor needs neither a catalog nor a storage backend.
    let fields = ObjectTable::fields();
    let schema = read_schema(&[fields[5].clone(), fields[2].clone()]).unwrap();
    let batch: RecordBatch = ObjectTable::entries_to_batch(&[], &[5, 2], &schema).unwrap();
    assert_eq!((batch.num_rows(), batch.num_columns()), (0, 2));
    assert!(Arc::ptr_eq(&schema, &batch.schema()));
    assert_eq!(schema.field(0).name(), "owner");
    assert!(schema.field(0).is_nullable());
    assert_eq!(schema.field(1).name(), "length");
    assert!(!schema.field(1).is_nullable());
    assert_eq!(batch.column(1).data_type(), &DataType::Int64);
}

#[test]
fn sdk_list_slices_rebase_offsets_and_keep_nulls_distinct_from_empty() {
    let source = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(999)]),
        Some(vec![Some(17), None]),
        None,
        Some(vec![]),
        Some(vec![Some(23)]),
        Some(vec![Some(998)]),
    ]);
    let slice = source.slice(1, 4);
    assert_eq!(slice.value_offsets()[0], 1);
    let visible: ListArray = visible_generic_list(&slice).unwrap();
    assert_eq!(visible.value_offsets(), &[0, 2, 2, 2, 3]);
    assert!(visible.is_null(1));
    assert!(visible.is_valid(2));
    let values = visible
        .values()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    assert_eq!(values, &Int32Array::from(vec![Some(17), None, Some(23)]));
    let empty = visible_generic_list(&source.slice(4, 0)).unwrap();
    assert_eq!(empty.value_offsets(), &[0]);
    assert!(empty.values().is_empty());
}
