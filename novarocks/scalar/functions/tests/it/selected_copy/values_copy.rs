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

use arrow_array::{Array, ArrayRef, Int64Array, ListArray, types::Int64Type};
use arrow_schema::DataType;
use novarocks_functions::{
    KernelEvaluationControl, KernelFailure, MAX_UNOBSERVED_KERNEL_WORK,
    selected_copy::{
        CopyConstructionError, CopyError, ValuesCopyKind, copy_nested_values_construction,
        copy_nested_values_for_layout_construction, preflight_interleave_for_layout_construction,
        values_copy_kind_for_layout_observed, values_copy_kind_observed,
    },
};
use novarocks_scalar_types::{ValueLayout, ValueSchemaCreation};
use std::sync::{Arc, Mutex};

struct Control(Option<KernelFailure>);

impl KernelEvaluationControl for Control {
    fn checkpoint(&self, units: u32) -> Result<(), KernelFailure> {
        assert!(units <= MAX_UNOBSERVED_KERNEL_WORK);
        self.0.clone().map_or(Ok(()), Err)
    }
    fn wait(&self, _: std::time::Duration) -> Result<(), KernelFailure> {
        panic!("Values construction must never wait");
    }
}

fn sources() -> Vec<ArrayRef> {
    let field = Arc::new(
        arrow_schema::Field::new("source-item", DataType::Int64, true).with_metadata(
            std::collections::HashMap::<String, String>::from([(
                "nested.unknown".into(),
                "keep-cross-pool".into(),
            )]),
        ),
    );
    [
        ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![Some(10), None]), None]),
        ListArray::from_iter_primitive::<Int64Type, _, _>([Some(vec![]), Some(vec![Some(20)])]),
    ]
    .into_iter()
    .map(|array| {
        Arc::new(ListArray::new(
            field.clone(),
            array.offsets().clone(),
            array.values().clone(),
            array.nulls().cloned(),
        )) as ArrayRef
    })
    .collect()
}

#[test]
fn values_shared_admission_and_nested_constructor_preserve_exact_order() {
    let sources = sources();
    assert_eq!(
        values_copy_kind_observed(sources[0].data_type(), || Ok(())).unwrap(),
        ValuesCopyKind::Extend
    );
    assert_eq!(
        values_copy_kind_observed(&DataType::Int64, || Ok(())).unwrap(),
        ValuesCopyKind::Interleave
    );
    let requests = Mutex::new(Vec::new());
    let opaque = Mutex::new(Vec::new());
    let mut request = |layout: std::alloc::Layout| {
        requests.lock().unwrap().push(layout.size());
        Ok::<_, ()>(())
    };
    let mut observe = |bytes| {
        opaque.lock().unwrap().push(bytes);
        Ok::<_, ()>(())
    };
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut observe,
    );
    let output = copy_nested_values_construction(
        &sources,
        &[(1, 1), (0, 0), (0, 1), (1, 0)],
        &mut creation,
        &Control(None),
    )
    .unwrap();
    let output = output.as_any().downcast_ref::<ListArray>().unwrap();
    assert_eq!(output.data_type(), sources[0].data_type());
    let DataType::List(field) = output.data_type() else {
        panic!("List")
    };
    assert_eq!(
        field.metadata().get("nested.unknown").map(String::as_str),
        Some("keep-cross-pool")
    );
    assert_eq!(output.len(), 4);
    let value = output.value(0);
    assert_eq!(
        value
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(20)]
    );
    let value = output.value(1);
    assert_eq!(
        value
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some(10), None]
    );
    assert!(output.is_null(2));
    assert_eq!(output.value_length(3), 0);
    assert!(requests.lock().unwrap().iter().any(|bytes| *bytes > 0));
    assert!(opaque.lock().unwrap().iter().any(|bytes| *bytes > 0));
}

fn map64_source(leaf: [Option<i64>; 2]) -> ArrayRef {
    use arrow_array::{MapArray, StructArray};
    use arrow_buffer::{OffsetBuffer, ScalarBuffer};
    use arrow_schema::Field;
    let mut values: ArrayRef = Arc::new(Int64Array::from(leaf.to_vec()));
    for _ in 1..novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
        let fields = vec![
            Arc::new(Field::new("key", DataType::Int64, false)),
            Arc::new(Field::new("value", values.data_type().clone(), true)),
        ];
        let entries = StructArray::new(
            fields.into(),
            vec![Arc::new(Int64Array::from(vec![100, 200])), values],
            None,
        );
        let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
        values = Arc::new(MapArray::new(
            field,
            OffsetBuffer::new(ScalarBuffer::from(vec![0_i32, 1, 2])),
            entries,
            None,
            false,
        ));
    }
    values
}

fn selected_map_leaf(mut value: ArrayRef, mut row: usize) -> Option<i64> {
    for _ in 1..novarocks_scalar_types::MAX_VALUE_TYPE_DEPTH {
        let map = value
            .as_any()
            .downcast_ref::<arrow_array::MapArray>()
            .unwrap();
        let entries = map.value(row);
        let key = entries
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(key.len(), 1);
        assert!(matches!(key.value(0), 100 | 200));
        value = Arc::clone(entries.column(1));
        row = 0;
    }
    let leaf = value.as_any().downcast_ref::<Int64Array>().unwrap();
    leaf.is_valid(row).then(|| leaf.value(row))
}

#[test]
fn typed_map64_selected_copy_uses_original_mutable_constructor() {
    let sources = vec![
        map64_source([Some(10), Some(11)]),
        map64_source([Some(20), None]),
    ];
    let layout = ValueLayout::try_new(
        sources[0].data_type(),
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    assert_eq!(
        values_copy_kind_observed(sources[0].data_type(), || Ok(())).unwrap(),
        ValuesCopyKind::Extend
    );
    assert_eq!(
        values_copy_kind_for_layout_observed(&layout, sources[0].data_type(), || Ok(())).unwrap(),
        ValuesCopyKind::Extend
    );
    let mut requested = false;
    let mut observed = false;
    let mut request = |_: std::alloc::Layout| {
        requested = true;
        Ok::<_, ()>(())
    };
    let mut opaque = |_| {
        observed = true;
        Ok::<_, ()>(())
    };
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let copied = copy_nested_values_for_layout_construction(
        &layout,
        &sources,
        &[(1, 1), (0, 0)],
        &mut creation,
        &Control(None),
    )
    .unwrap();
    assert_eq!(copied.data_type(), layout.data_type());
    assert_eq!(copied.len(), 2);
    assert_eq!(selected_map_leaf(Arc::clone(&copied), 0), None);
    assert_eq!(selected_map_leaf(copied, 1), Some(10));
    drop(creation);
    assert!(requested && observed);
}

#[test]
fn typed_copy_keeps_exact_source_and_target_carrier_checks() {
    let sources: Vec<ArrayRef> = vec![
        map64_source([Some(10), Some(11)]),
        Arc::new(Int64Array::from(vec![10])),
    ];
    let layout = ValueLayout::try_new(
        sources[0].data_type(),
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let mut request = |_| Ok::<_, ()>(());
    let mut opaque = |_| Ok::<_, ()>(());
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    assert!(matches!(
        copy_nested_values_for_layout_construction(
            &layout,
            &sources,
            &[(0, 0), (1, 0)],
            &mut creation,
            &Control(None)
        ),
        Err(CopyConstructionError::Copy(CopyError::Invalid(_)))
    ));
    let layout = ValueLayout::try_new(
        &DataType::Int64,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let flat: Vec<ArrayRef> = vec![Arc::new(arrow_array::Int32Array::from(vec![10]))];
    assert!(matches!(
        preflight_interleave_for_layout_construction(
            &layout,
            &DataType::Int64,
            &flat,
            &[(0, 0)],
            &mut creation,
            &Control(None)
        ),
        Err(CopyConstructionError::Copy(CopyError::Invalid(_)))
    ));
}

#[test]
fn typed_map64_copy_preserves_original_creator_and_control_failures() {
    let sources = vec![map64_source([Some(10), Some(11)])];
    let layout = ValueLayout::try_new(
        sources[0].data_type(),
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
    ] {
        assert!(
            matches!(values_copy_kind_for_layout_observed(&layout, sources[0].data_type(), || Err(cause.clone())), Err(CopyError::Control(actual)) if actual == cause)
        );
        let mut request = |_| Ok::<_, ()>(());
        let mut opaque = |_| Ok::<_, ()>(());
        let mut creation = ValueSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut opaque,
        );
        assert!(
            matches!(copy_nested_values_for_layout_construction(&layout, &sources, &[(0, 0)], &mut creation, &Control(Some(cause.clone()))), Err(CopyConstructionError::Copy(CopyError::Control(actual))) if actual == cause)
        );
    }
    let mut request = |_| Err(OriginalRefusal);
    let mut opaque = |_| Ok(());
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    assert!(matches!(
        copy_nested_values_for_layout_construction(
            &layout,
            &sources,
            &[(0, 0)],
            &mut creation,
            &Control(None)
        ),
        Err(CopyConstructionError::Creator(OriginalRefusal))
    ));
    let mut request = |_| Ok(());
    let mut opaque = |_| Err(OriginalRefusal);
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    assert!(matches!(
        copy_nested_values_for_layout_construction(
            &layout,
            &sources,
            &[(0, 0)],
            &mut creation,
            &Control(None)
        ),
        Err(CopyConstructionError::Creator(OriginalRefusal))
    ));
}

#[test]
fn typed_copy_keeps_permissive_carrier_null_flags_and_exact_source_policy() {
    use arrow_array::StructArray;
    use arrow_schema::Field;
    let required = DataType::Struct(vec![Arc::new(Field::new("v", DataType::Int64, false))].into());
    let layout = ValueLayout::try_new(
        &required,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let fields = vec![Arc::new(Field::new("v", DataType::Int64, true))].into();
    let actual: ArrayRef = Arc::new(StructArray::new(
        fields,
        vec![Arc::new(Int64Array::from(vec![10, 20]))],
        None,
    ));
    assert!(
        novarocks_scalar_types::value_layout_matches_carrier_with_nullability_observed::<
            novarocks_scalar_types::ValueTypeError,
        >(
            &layout,
            actual.data_type(),
            novarocks_scalar_types::CarrierNullabilityPolicy::Permissive,
            |_| Ok(())
        )
        .unwrap()
    );
    assert_eq!(
        values_copy_kind_for_layout_observed(&layout, actual.data_type(), || Ok(())).unwrap(),
        ValuesCopyKind::Extend
    );
    let mut request = |_| Ok::<_, ()>(());
    let mut opaque = |_| Ok::<_, ()>(());
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let output = copy_nested_values_for_layout_construction(
        &layout,
        &[Arc::clone(&actual)],
        &[(0, 1), (0, 0)],
        &mut creation,
        &Control(None),
    )
    .unwrap();
    assert_eq!(output.data_type(), actual.data_type());
    let output = output.as_any().downcast_ref::<StructArray>().unwrap();
    let values = output
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(values.values().as_ref(), &[20, 10]);
    let required: ArrayRef = Arc::new(StructArray::new(
        vec![Arc::new(Field::new("v", DataType::Int64, false))].into(),
        vec![Arc::new(Int64Array::from(vec![10, 20]))],
        None,
    ));
    assert!(matches!(
        copy_nested_values_for_layout_construction(
            &layout,
            &[actual, required],
            &[(0, 0), (1, 0)],
            &mut creation,
            &Control(None)
        ),
        Err(CopyConstructionError::Copy(CopyError::Invalid(_)))
    ));
}

#[test]
fn typed_copy_classifies_and_preserves_actual_dictionary_carrier() {
    use arrow_array::{DictionaryArray, Int8Array, StringArray, types::Int8Type};
    let layout = ValueLayout::try_new(
        &DataType::Utf8,
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let actual: ArrayRef = Arc::new(
        DictionaryArray::<Int8Type>::try_new(
            Int8Array::from(vec![0, 1]),
            Arc::new(StringArray::from(vec!["alpha", "beta"])),
        )
        .unwrap(),
    );
    assert!(
        novarocks_scalar_types::value_layout_matches_carrier_observed::<
            novarocks_scalar_types::ValueTypeError,
        >(&layout, actual.data_type(), |_| Ok(()))
        .unwrap()
    );
    assert_eq!(
        values_copy_kind_for_layout_observed(&layout, actual.data_type(), || Ok(())).unwrap(),
        ValuesCopyKind::Extend
    );
    let mut request = |_| Ok::<_, ()>(());
    let mut opaque = |_| Ok::<_, ()>(());
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    let output = copy_nested_values_for_layout_construction(
        &layout,
        &[Arc::clone(&actual)],
        &[(0, 1), (0, 0)],
        &mut creation,
        &Control(None),
    )
    .unwrap();
    assert_eq!(output.data_type(), actual.data_type());
    let output = output
        .as_any()
        .downcast_ref::<DictionaryArray<Int8Type>>()
        .unwrap();
    let values = output
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(values.value(output.keys().value(0) as usize), "beta");
    assert_eq!(values.value(output.keys().value(1) as usize), "alpha");
}

#[derive(Debug, Eq, PartialEq)]
struct OriginalRefusal;

#[test]
fn values_nested_construction_preserves_creator_and_control_causes() {
    let sources = sources();
    let mut request = |_| Err(OriginalRefusal);
    let mut opaque = |_| Ok(());
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    assert!(matches!(
        copy_nested_values_construction(&sources, &[(0, 0)], &mut creation, &Control(None)),
        Err(CopyConstructionError::Creator(OriginalRefusal))
    ));
    let mut request = |_| Ok(());
    let mut opaque = |_| Err(OriginalRefusal);
    let mut creation = ValueSchemaCreation::new(
        novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
        &mut request,
        &mut opaque,
    );
    assert!(matches!(
        copy_nested_values_construction(&sources, &[(0, 0)], &mut creation, &Control(None)),
        Err(CopyConstructionError::Creator(OriginalRefusal))
    ));
    for cause in [
        KernelFailure::Cancelled,
        KernelFailure::DeadlineExceeded,
        KernelFailure::ResourceExhausted,
    ] {
        let mut request = |_| Ok::<_, ()>(());
        let mut opaque = |_| Ok::<_, ()>(());
        let mut creation = ValueSchemaCreation::new(
            novarocks_scalar_types::ValueTypeStorageLifetime::pure(),
            &mut request,
            &mut opaque,
        );
        assert!(
            matches!(copy_nested_values_construction(&sources, &[(0, 0)], &mut creation,
            &Control(Some(cause.clone()))), Err(CopyConstructionError::Copy(CopyError::Control(actual))) if actual == cause)
        );
        assert!(
            matches!(values_copy_kind_observed(sources[0].data_type(), || Err(cause.clone())),
            Err(CopyError::Control(actual)) if actual == cause)
        );
    }
}
