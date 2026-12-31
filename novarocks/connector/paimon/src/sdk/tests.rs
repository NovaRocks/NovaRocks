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

use arrow::array::{Array, Int32Array, RecordBatch};
use arrow::datatypes::{DataType, SchemaRef};
use paimon::spec::{DataField, DataType as PaimonType, IntType};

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
    let amounts = Arc::new(Int32Array::from(vec![Some(50), None, Some(-1)]));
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
    assert!(std::ptr::eq(column, amounts.as_ref()));
    assert_eq!(column.value(0), 50);
    assert!(column.is_null(1));
    assert_eq!(column.value(2), -1);
}
