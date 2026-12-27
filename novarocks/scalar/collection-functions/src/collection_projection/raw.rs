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

//! Observe zero-copy layout wrapping before selected execution. The installed
//! input gate cannot accept these raw encoded children in a plain MAP.

use super::*;
use arrow_array::{DictionaryArray, Int8Array, Int32Array, StringArray, types::Int8Type};
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;
use novarocks_functions::{
    ConstantPool, ConstantValidation, FunctionValueType, SelectedValues, Selection,
    testkit::CompileRecorder,
};

#[test]
fn raw_entries_preserve_full_dictionary_on_slices_pool_rows_and_compact_input() {
    let dictionary: ArrayRef = Arc::new(StringArray::from(
        (0..128).map(|i| format!("entry-{i}")).collect::<Vec<_>>(),
    ));
    let values: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(Int8Array::from(vec![0; 4]), dictionary).unwrap(),
    );
    let entries = StructArray::from(vec![
        (
            Arc::new(Field::new("key", DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![1; 4])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("value", values.data_type().clone(), true)),
            values,
        ),
    ]);
    let map: ArrayRef = Arc::new(MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::new(vec![0, 1, 2, 3, 4].into()),
        entries,
        None,
        false,
    ));
    let binding = FunctionValueType::from_legacy_declared_projection(map.data_type().clone(), true);
    let pool = ConstantPool::try_new(
        Arc::new(
            binding
                .try_to_field("raw")
                .unwrap()
                .with_data_type(map.data_type().clone()),
        ),
        binding,
        map.to_data(),
        ConstantValidation::INPUT_DERIVED,
        CompilePhase::Validate,
        &CompileRecorder::new(None),
    )
    .unwrap();
    let cell = pool.value(3).unwrap();
    let compact = SelectedValues::try_new(
        Selection::try_sparse(4, &[0, 2]).unwrap(),
        map.data_type(),
        map.slice(0, 2),
        Box::default(),
    )
    .unwrap();
    for array in [
        map.clone(),
        map.slice(1, 3),
        cell.pool().array().slice(cell.ordinal() as usize, 1),
        compact.values().clone(),
    ] {
        let source = array.as_any().downcast_ref::<MapArray>().unwrap();
        let target = DataType::List(Arc::new(Field::new_list_field(
            source.entries().data_type().clone(),
            false,
        )));
        let output = project_entries(source, &target).unwrap();
        let list = output.as_any().downcast_ref::<ListArray>().unwrap();
        assert_eq!(list.len(), source.len());
        assert_eq!(
            list.value_offsets().as_ptr(),
            source.value_offsets().as_ptr()
        );
        let entries = list
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert!(Arc::ptr_eq(entries.column(1), source.values()));
        let dictionary = entries
            .column(1)
            .as_any()
            .downcast_ref::<DictionaryArray<Int8Type>>()
            .unwrap();
        assert_eq!(dictionary.values().len(), 128);
    }
}
