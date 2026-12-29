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
    array::{Array, ArrayRef, DictionaryArray, Int32Array, StringArray, StructArray},
    buffer::NullBuffer,
    datatypes::{DataType, Field, Int32Type},
};
use novarocks_execution::{
    exec::chunk::{
        ArrayNormalizationStep, Chunk, ChunkSchema, hydrate_dictionary_columns_owned_observed,
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_functions::KernelFailure;
use novarocks_scalar_types::{ValueField, ValueKind, ValueTypeRef, ValueTypeStorageLifetime};

use super::typed_slot;

#[test]
fn typed_required_dictionary_uses_referenced_values_nulls_and_slice_coordinates() {
    let values: ArrayRef = Arc::new(StringArray::from(vec![None, Some("good")]));
    let encoded = |keys: Vec<i32>| -> ArrayRef {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(Int32Array::from(keys), values.clone()).unwrap(),
        )
    };
    let bind = |array: ArrayRef| -> ExecutionResult<Chunk> {
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap();
        let slot = typed_slot(
            Field::new("required", array.data_type().clone(), false),
            value,
            storage.clone(),
        );
        Chunk::try_new_typed_with_columns_owned_observed(
            Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap()),
            vec![array.clone()],
            array.len(),
            storage,
            |_| Ok(()),
        )
    };
    let referenced = encoded(vec![0]);
    assert_eq!(referenced.null_count(), 0);
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(&bind(referenced).unwrap_err()),
        novarocks_failure_types::FailureProjection::failure_fact(
            &novarocks_value_arrays::ValueError::Invariant(
                novarocks_value_arrays::ValueViolation::RequiredNull
            )
        )
    );
    let unused_null = encoded(vec![1, 1]);
    assert_eq!(bind(unused_null).unwrap().len(), 2);
    let source = encoded(vec![1, 0, 1]);
    assert_eq!(bind(source.slice(0, 1)).unwrap().len(), 1);
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(
            &bind(source.slice(1, 1)).unwrap_err()
        ),
        novarocks_failure_types::FailureProjection::failure_fact(
            &novarocks_value_arrays::ValueError::Invariant(
                novarocks_value_arrays::ValueViolation::RequiredNull
            )
        )
    );
    assert_eq!(bind(source.slice(2, 1)).unwrap().len(), 1);
}

#[test]
fn typed_nested_required_dictionary_respects_struct_parent_null_mask() {
    let storage = ValueTypeStorageLifetime::pure();
    let values: ArrayRef = Arc::new(StringArray::from(vec![None, Some("good")]));
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![0, 1]), values).unwrap(),
    );
    let fields = vec![Arc::new(Field::new(
        "payload",
        dictionary.data_type().clone(),
        false,
    ))];
    let parent: ArrayRef = Arc::new(
        StructArray::try_new(
            fields.clone().into(),
            vec![dictionary],
            Some(NullBuffer::from(vec![false, true])),
        )
        .unwrap(),
    );
    let child = ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap();
    let value = ValueTypeRef::try_new(
        ValueKind::Struct(
            vec![ValueField::new("payload", child, storage.clone())].into_boxed_slice(),
        ),
        true,
        storage.clone(),
    )
    .unwrap();
    let slot = typed_slot(
        Field::new("parent", DataType::Struct(fields.into()), true),
        value,
        storage.clone(),
    );
    let source = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap()),
        vec![parent],
        2,
        storage.clone(),
        |_| Ok(()),
    )
    .unwrap();
    let null_parent = source
        .slice_typed_observed::<ExecutionFailure, _>(0, 1, storage.clone(), |_| Ok(()))
        .unwrap();
    assert!(null_parent.columns()[0].is_null(0));
    let valid_parent = source
        .slice_typed_observed::<ExecutionFailure, _>(1, 1, storage, |_| Ok(()))
        .unwrap();
    assert!(!valid_parent.columns()[0].is_null(0));
    assert!(
        !valid_parent.chunk_schema().slots()[0]
            .field_schema()
            .struct_child(0)
            .unwrap()
            .nullable()
    );
}

#[test]
fn typed_required_dictionary_visits_rows_only_when_a_null_is_possible_and_stops_on_refusal() {
    let storage = ValueTypeStorageLifetime::pure();
    let column = |values: Vec<Option<&str>>| -> ArrayRef {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![1; 2050]),
                Arc::new(StringArray::from(values)),
            )
            .unwrap(),
        )
    };
    // Key 0 is never referenced, so only its NULL makes the rows worth visiting.
    let array = column(vec![None, Some("good")]);
    let complete = column(vec![Some("unused"), Some("good")]);
    let value = ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap();
    let slot = typed_slot(
        Field::new("required", array.data_type().clone(), false),
        value,
        storage.clone(),
    );
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap());
    let admit = |array: &ArrayRef, limit: usize| {
        let mut work = 0;
        let result = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
            Arc::clone(&schema),
            vec![Arc::clone(array)],
            2050,
            storage.clone(),
            |step| {
                if let ArrayNormalizationStep::ValueWork { units } = step {
                    work += units;
                    if work > limit {
                        return Err(KernelFailure::Cancelled.into());
                    }
                }
                Ok(())
            },
        );
        (result.map(|chunk| chunk.len()), work)
    };
    let (rows, work) = admit(&array, usize::MAX);
    assert_eq!(rows.unwrap(), 2050);
    assert!(work >= 2050);
    let (refused, work) = admit(&array, 1024);
    assert_eq!(
        refused.unwrap_err(),
        ExecutionFailure::from(KernelFailure::Cancelled)
    );
    assert_eq!(work, 1025);
    let (rows, work) = admit(&complete, 1024);
    assert_eq!(rows.unwrap(), 2050);
    assert!(work < 1024);
}

#[test]
fn hydration_decodes_only_the_columns_the_receiver_rejects() {
    let storage = ValueTypeStorageLifetime::pure();
    let encoded = |values: Vec<Option<&str>>| -> ArrayRef {
        Arc::new(values.into_iter().collect::<DictionaryArray<Int32Type>>())
    };
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![Some(4), None, Some(6)])),
        encoded(vec![Some("kept"), None, Some("kept")]),
        encoded(vec![Some("a"), Some("b"), Some("a")]),
        Arc::new(Int32Array::from(vec![7, 8, 9])),
    ];
    let slots = columns
        .iter()
        .enumerate()
        .map(|(index, array)| {
            let kind = match array.data_type() {
                DataType::Int32 => ValueKind::Scalar(DataType::Int32),
                _ => ValueKind::String,
            };
            let value = ValueTypeRef::try_new(kind, true, storage.clone()).unwrap();
            super::typed_slot_at(
                index as u32,
                Field::new(format!("c{index}"), array.data_type().clone(), true),
                value,
                storage.clone(),
            )
        })
        .collect();
    let source = Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        Arc::new(ChunkSchema::try_new_typed(slots, storage.clone()).unwrap()),
        columns,
        3,
        storage.clone(),
        |_| Ok(()),
    )
    .unwrap();
    let mut rebuilt = std::collections::BTreeSet::new();
    let output = hydrate_dictionary_columns_owned_observed::<ExecutionFailure, _, _, _, _>(
        &source,
        storage,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
        |_, column, _, _| column == 1,
        |column, _, step| {
            // Only a rebuilt column gets a new field. Others are just asked for
            // their encoding.
            if matches!(step, ArrayNormalizationStep::RebuildField { .. }) {
                rebuilt.insert(column);
            }
            Ok(())
        },
        |_| Ok(()),
        |_| Ok(()),
    )
    .unwrap();
    for kept in [0, 1, 3] {
        assert!(Arc::ptr_eq(
            &output.columns()[kept],
            &source.columns()[kept]
        ));
        assert_eq!(
            output.chunk_schema().slots()[kept],
            source.chunk_schema().slots()[kept]
        );
    }
    assert_eq!(rebuilt, std::collections::BTreeSet::from([2]));
    let decoded = arrow::compute::cast(&output.columns()[2], &DataType::Utf8).unwrap();
    assert_eq!(
        decoded.as_any().downcast_ref::<StringArray>().unwrap(),
        &StringArray::from(vec!["a", "b", "a"])
    );
    assert!(!matches!(
        output.columns()[2].data_type(),
        DataType::Dictionary(..)
    ));
}
