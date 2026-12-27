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
use arrow::datatypes::Field;
use std::sync::Arc;
#[test]
fn physical_map_entries_do_not_spend_an_extra_semantic_depth_level() {
    use arrow::array::{Array, MapArray};
    use arrow::buffer::OffsetBuffer;
    let mut child = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    for _ in 0..64 {
        let fields = vec![
            Arc::new(Field::new("key", DataType::Int32, false)),
            Arc::new(Field::new("value", child.data_type().clone(), false)),
        ]
        .into();
        let entries = StructArray::try_new(
            fields,
            vec![Arc::new(Int32Array::from(vec![1])) as ArrayRef, child],
            None,
        )
        .unwrap();
        child = Arc::new(
            MapArray::try_new(
                Arc::new(Field::new("entries", entries.data_type().clone(), false)),
                OffsetBuffer::new(vec![0_i32, 1].into()),
                entries,
                None,
                false,
            )
            .unwrap(),
        );
    }
    validate_array(child.as_ref()).unwrap();
    let outer = ListArray::try_new(
        Arc::new(Field::new("item", child.data_type().clone(), false)),
        OffsetBuffer::new(vec![0_i32, 1].into()),
        child,
        None,
    )
    .unwrap();
    assert_eq!(
        validate_array(&outer),
        Err(RootArrayStorageError::WorkExceeded)
    );
}

#[test]
fn dictionary_physical_keys_do_not_spend_the_last_list_semantic_level() {
    use arrow::array::{DictionaryArray, ListArray, StringArray};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::Int32Type;
    let mut child = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0]),
            Arc::new(StringArray::from(vec!["value"])),
        )
        .unwrap(),
    ) as ArrayRef;
    for _ in 0..64 {
        child = Arc::new(
            ListArray::try_new(
                Arc::new(Field::new("item", child.data_type().clone(), false)),
                OffsetBuffer::new(vec![0_i32, 1].into()),
                child,
                None,
            )
            .unwrap(),
        );
    }
    validate_array(child.as_ref()).expect("dictionary leaf at semantic depth 64");
}

#[test]
fn forwarded_as_any_cannot_hide_the_actual_outer_owner() {
    use arrow::array::Array;
    let inner = Arc::new(Int32Array::from(vec![1])) as ArrayRef;
    // Arrow's ArrayRef trait implementation forwards as_any to the concrete
    // array, but this borrowed wrapper is a distinct outer object. Callers
    // must inspect inner.as_ref(), or supply an explicit source-owner proof.
    let wrapper = &inner as &dyn Array;
    assert_eq!(
        validate_array(wrapper),
        Err(RootArrayStorageError::CarrierOuterOwnerMismatch)
    );
    validate_array(inner.as_ref()).unwrap();
}

#[test]
fn only_client_arrays_apply_the_structural_work_ceiling() {
    let array = Int32Array::from(vec![1]);
    // Array aliases stay alive; the fixed maximum prevents repeated references
    // from turning a single root inspection into unbounded structural work.
    let count = 2 * novarocks_result_types::RootProfileV1::SCHEMA_TYPE_NODES;
    let children = vec![Arc::new(array) as ArrayRef; count];
    let fields = (0..count)
        .map(|_| Arc::new(Field::new("", DataType::Int32, false)))
        .collect::<Vec<_>>()
        .into();
    let structure = StructArray::try_new(fields, children, None).unwrap();
    Inspection {
        nodes: 0,
        client: false,
        inspect_type: &mut |_| Ok(()),
    }
    .array(&structure, 0)
    .unwrap();
    assert_eq!(
        validate_array(&structure),
        Err(RootArrayStorageError::WorkExceeded)
    );
}
