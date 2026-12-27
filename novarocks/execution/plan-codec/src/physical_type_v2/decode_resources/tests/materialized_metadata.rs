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

use super::super::*;
#[test]
fn validation_uses_input_record_count_and_payload_without_borrowing_raw_source_capacity() {
    let field = wire::FieldDefinition::default();
    let source_facts = wire::SourceArrowFieldFacts {
        field_id: Some(0),
        metadata: vec![
            plan::ArrowFieldMetadataEntry {
                key: "k".into(),
                value: "v".into()
            };
            65
        ],
        dictionary_id: None,
        dictionary_is_ordered: None,
    };
    let mut model = TypeDecodeModel::new::<u64>(
        &wire::TypeTable {
            fields: vec![field.clone()],
            ..Default::default()
        },
        1,
    )
    .unwrap();
    model.field(&field).unwrap();
    model.field_metadata(&source_facts.metadata).unwrap();
    let record_bytes = 65 * size_of::<(String, String)>();
    assert_eq!(model.metadata_table_bytes, record_bytes);
    assert_eq!(model.metadata_entries, 65);
    assert!(model.metadata_table_bytes > model.source);
    let before = model.work;
    model.metadata_validation(3).unwrap();
    let key = NR_LOGICAL_TYPE_KEY.len();
    // Each lookup hashes the key and compares at most 65 candidates.
    let hash = 256 + 64 * (key + 1);
    let comparisons = 65 * (32 + 2 * key);
    let iteration = 32 * record_bytes + 16 * (65 + 1);
    let expected = 3 * (hash + comparisons + iteration + 256 + 65 * 16);
    assert_eq!(model.work - before, expected);
}
