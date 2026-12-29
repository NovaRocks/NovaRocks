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

use super::*;
use arrow::datatypes::{DataType, Field};
use std::collections::HashMap;
use std::sync::Arc;

fn field_with_id(name: &str, id: i32, ty: DataType, nullable: bool) -> Field {
    let mut metadata = HashMap::new();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_string(), id.to_string());
    Field::new(name, ty, nullable).with_metadata(metadata)
}

fn schema_with_stored_row_id() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        field_with_id(
            "_row_id",
            ICEBERG_RESERVED_FIELD_ID_ROW_ID,
            DataType::Int64,
            true,
        ),
        field_with_id(
            "_last_updated_sequence_number",
            ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER,
            DataType::Int64,
            true,
        ),
    ])
}

#[test]
fn locates_stored_row_lineage_columns_by_field_id() {
    let schema = schema_with_stored_row_id();
    let indices = stored_row_lineage_indices(&schema);
    assert_eq!(indices.row_id, Some(1));
    assert_eq!(indices.last_updated_seq, Some(2));
}

#[test]
fn synthesize_row_id_uses_stored_and_fallback_values() {
    let schema = schema_with_stored_row_id();
    let columns = vec![
        Arc::new(Int64Array::from(vec![100_i64, 200, 300])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(42_i64), None, Some(7)])) as ArrayRef,
        Arc::new(Int64Array::from(vec![None, None, None])) as ArrayRef,
    ];

    assert_eq!(
        synthesize_row_id(&schema, &columns, 3, Some(1000), &[0, 1, 2])
            .expect("synthesis succeeds"),
        vec![Some(42), Some(1001), Some(7)]
    );
}

#[test]
fn synthesize_row_id_honors_positions() {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let columns = vec![Arc::new(Int64Array::from(vec![100_i64, 200])) as ArrayRef];

    assert_eq!(
        synthesize_row_id(&schema, &columns, 2, Some(500), &[3, 9]).expect("synthesis succeeds"),
        vec![Some(503), Some(509)]
    );
}

#[test]
fn unallocated_files_keep_stored_values_and_inherit_their_own_sequence() {
    let schema = schema_with_stored_row_id();
    let columns = vec![
        Arc::new(Int64Array::from(vec![100_i64, 200])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(42_i64), None])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(11_i64), Some(12)])) as ArrayRef,
    ];
    assert_eq!(
        synthesize_row_id(&schema, &columns, 2, None, &[]).unwrap(),
        vec![Some(42), None]
    );
    assert_eq!(
        synthesize_last_updated_sequence_number(&schema, &columns, 2, None).unwrap(),
        vec![Some(11), Some(12)]
    );
    let schema = Schema::empty();
    for sequence in [3, 8] {
        assert_eq!(
            synthesize_last_updated_sequence_number(&schema, &[], 2, Some(sequence)).unwrap(),
            vec![Some(sequence); 2]
        );
    }
    assert!(synthesize_last_updated_sequence_number(&schema, &[], 1, None).is_err());
}

#[test]
fn synthesize_last_updated_sequence_uses_stored_and_fallback_values() {
    let schema = schema_with_stored_row_id();
    let columns = vec![
        Arc::new(Int64Array::from(vec![100_i64, 200])) as ArrayRef,
        Arc::new(Int64Array::from(vec![None, None])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(11_i64), None])) as ArrayRef,
    ];

    assert_eq!(
        synthesize_last_updated_sequence_number(&schema, &columns, 2, Some(99))
            .expect("synthesis succeeds"),
        vec![Some(11), Some(99)]
    );
}

/// The two columns decide independently: a file may materialize one and
/// leave the other to inheritance, and neither answer may leak into the
/// other.
#[test]
fn each_row_lineage_column_falls_back_on_its_own() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        field_with_id(
            "_last_updated_sequence_number",
            ICEBERG_RESERVED_FIELD_ID_LAST_UPDATED_SEQUENCE_NUMBER,
            DataType::Int64,
            true,
        ),
    ]);
    let columns = vec![
        Arc::new(Int64Array::from(vec![100_i64, 200])) as ArrayRef,
        Arc::new(Int64Array::from(vec![Some(11_i64), Some(12)])) as ArrayRef,
    ];
    let indices = stored_row_lineage_indices(&schema);
    assert!(!indices.contains(IcebergRowLineageColumn::RowId));
    assert!(indices.contains(IcebergRowLineageColumn::LastUpdatedSequenceNumber));

    // `_row_id` is absent, so every row inherits it ...
    assert_eq!(
        synthesize_row_id(&schema, &columns, 2, Some(500), &[3, 9]).expect("synthesis succeeds"),
        vec![Some(503), Some(509)]
    );
    // ... while the stored `_last_updated_sequence_number` is preserved.
    assert_eq!(
        synthesize_last_updated_sequence_number(&schema, &columns, 2, Some(99))
            .expect("synthesis succeeds"),
        vec![Some(11), Some(12)]
    );
}
