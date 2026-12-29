// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Required values use logical NULL on active ancestor rows.
//! Arrow's safe ArrayData validation checks physical child masks, whereas its
//! high-level container constructors also check dictionary value NULLs.

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
#[cfg(test)]
use arrow::array::{Array, ArrayRef, DictionaryArray, ListArray, MapArray, StructArray};
#[cfg(test)]
use arrow::datatypes::DataType;
#[cfg(test)]
use arrow::datatypes::Int32Type;
#[cfg(test)]
use novarocks_scalar_types::ValueKind;
#[cfg(test)]
use novarocks_scalar_types::ValueTypeRef;

use super::{
    construction_failure::ChunkConstructionFailure,
    typed_array_normalization::ArrayNormalizationStep,
};

#[cfg(test)]
use novarocks_functions::array_projection::validate_required_dictionary_children;

/// Borrow the existing value validator after the permissive carrier matcher.
/// Projection only separates physical NULL flags from the original complete
/// binding; it performs no hydration, metadata reconstruction or value cast.
pub(super) fn validate_required_values<E, F>(
    array: &arrow::array::ArrayRef,
    binding: &novarocks_scalar_types::TypedValueBinding,
    observe: &mut F,
) -> Result<(), E>
where
    E: From<ChunkConstructionFailure>,
    F: for<'a> FnMut(ArrayNormalizationStep<'a>) -> Result<(), E>,
{
    use novarocks_value_arrays::{
        ValueFailure,
        hydrate::{HydrateOptions, HydrateProjection, validate_required_with_options_observed},
    };
    // Both callbacks are synchronous loans to the same actual construction
    // owner. No additional accounting, capacity or control source is created.
    let observe = std::cell::RefCell::new(observe);
    validate_required_with_options_observed(
        array,
        binding,
        HydrateOptions {
            dictionary_value_layout: None,
            projection: HydrateProjection::FrozenNamesAndNullability,
        },
        &mut |units| observe.borrow_mut()(ArrayNormalizationStep::ValueWork { units }),
        &mut |event| {
            novarocks_functions::array_projection::observe_value_hydration(event, &mut |step| {
                observe.borrow_mut()(step)
            })
        },
    )
    .map_err(|failure| match failure {
        ValueFailure::Caller(error) => error,
        ValueFailure::Value(error) => E::from(ChunkConstructionFailure::source(error)),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSchemaRef, ChunkSlotSchema};
    use crate::exec::pipeline::operator::input_construction::{
        ConstructionFailure, try_runtime_input_construction_factory,
    };
    use crate::runtime::runtime_state::RuntimeErrorState;
    use arrow::array::{ArrayData, Int32Array, StringArray};
    use arrow::buffer::{NullBuffer, OffsetBuffer};
    use arrow::datatypes::Field;
    use novarocks_local_program::SlotId;
    use novarocks_scalar_types::{
        TypedValueBinding, ValueField, ValueLayout, ValueTypeStorageLifetime,
    };
    use std::sync::Arc;

    fn dictionary(keys: Vec<i32>) -> ArrayRef {
        Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(keys),
                Arc::new(StringArray::from(vec![Some("kept"), None, None])),
            )
            .unwrap(),
        )
    }

    fn required_struct(keys: Vec<i32>, mask: Option<Vec<bool>>) -> (ArrayRef, ValueTypeRef) {
        let child = dictionary(keys);
        let fields = vec![Arc::new(Field::new(
            "payload",
            child.data_type().clone(),
            false,
        ))];
        let nulls = mask.map(NullBuffer::from);
        if nulls.is_none() && child.logical_null_count() != 0 {
            assert!(
                StructArray::try_new(fields.clone().into(), vec![child.clone()], None).is_err()
            );
        }
        // Default Arrow validation is deliberately retained. Its physical
        // child-mask check admits value NULLs behind valid dictionary keys.
        let data = ArrayData::builder(DataType::Struct(fields.into()))
            .len(child.len())
            .nulls(nulls)
            .child_data(vec![child.to_data()])
            .build()
            .unwrap();
        data.validate_full().unwrap();
        let array: ArrayRef = Arc::new(StructArray::from(data));
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(
            ValueKind::Struct(
                vec![ValueField::new(
                    "payload",
                    ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap(),
                    storage.clone(),
                )]
                .into_boxed_slice(),
            ),
            true,
            storage,
        )
        .unwrap();
        (array, value)
    }

    fn schema(array: &ArrayRef, value: ValueTypeRef) -> ChunkSchemaRef {
        let storage = ValueTypeStorageLifetime::pure();
        let binding = TypedValueBinding::try_new(
            value,
            ValueLayout::try_new(array.data_type(), storage.clone()).unwrap(),
        )
        .unwrap();
        Arc::new(
            ChunkSchema::try_new_typed(
                vec![
                    ChunkSlotSchema::try_new_typed(
                        SlotId::new(1),
                        Arc::new(Field::new("value", array.data_type().clone(), true)),
                        binding,
                        None,
                        storage.clone(),
                    )
                    .unwrap(),
                ],
                storage,
            )
            .unwrap(),
        )
    }

    fn ingress(array: ArrayRef, value: ValueTypeRef) -> Result<Chunk, ConstructionFailure> {
        let schema = schema(&array, value);
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            LayoutProbe::new("required encoded child ingress"),
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap();
        let owner = factory.begin_typed_construction(&schema).unwrap();
        owner
            .observe(
                0,
                &[],
                ArrayNormalizationStep::CreateChunkColumns { channels: 1 },
            )
            .unwrap();
        let rows = array.len();
        Chunk::try_new_typed_with_columns_owned_observed(
            schema,
            vec![array],
            rows,
            owner.storage_lifetime(),
            |step| owner.observe(0, &[], step),
        )
    }

    fn assert_required_null(error: &ConstructionFailure) {
        use novarocks_failure_types::FailureProjection;
        use novarocks_value_arrays::{ValueError, ValueViolation};
        let expected = ValueError::Invariant(ValueViolation::RequiredNull);
        assert_eq!(error.failure_fact(), expected.failure_fact());
        let mut source: &dyn std::error::Error = error;
        loop {
            if let Some(original) = source.downcast_ref::<ValueError>() {
                assert!(matches!(
                    original,
                    ValueError::Invariant(ValueViolation::RequiredNull)
                ));
                assert_eq!(original.failure_fact(), expected.failure_fact());
                break;
            }
            source = source
                .source()
                .expect("the original value required-child cause");
        }
    }

    #[test]
    fn required_null_carrier_checks_only_present_rows() {
        let value = |nullable| {
            ValueTypeRef::try_new(
                ValueKind::Scalar(DataType::Null),
                nullable,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        };
        let column = |rows| Arc::new(arrow::array::NullArray::new(rows)) as ArrayRef;
        ingress(column(0), value(false)).unwrap();
        ingress(column(1), value(true)).unwrap();
        assert_required_null(&ingress(column(1), value(false)).unwrap_err());
    }

    #[test]
    fn required_union_uses_the_active_offset_and_child_declaration() {
        use novarocks_scalar_types::ValueUnionField;
        let storage = ValueTypeStorageLifetime::pure();
        let value = |nullable, child_nullable| {
            let fields = [(2, "a"), (5, "b")].map(|(type_id, name)| ValueUnionField {
                type_id,
                field: ValueField::new(
                    name,
                    ValueTypeRef::try_new(
                        ValueKind::Scalar(DataType::Int32),
                        child_nullable,
                        storage.clone(),
                    )
                    .unwrap(),
                    storage.clone(),
                ),
            });
            ValueTypeRef::try_new(
                ValueKind::Union(Box::new(fields)),
                nullable,
                storage.clone(),
            )
            .unwrap()
        };
        let column = |child_nullable| -> ArrayRef {
            Arc::new(
                arrow::array::UnionArray::try_new(
                    arrow::datatypes::UnionFields::try_new(
                        [2, 5],
                        ["a", "b"].map(|name| Field::new(name, DataType::Int32, child_nullable)),
                    )
                    .unwrap(),
                    vec![2, 5, 2].into(),
                    Some(vec![0, 0, 1].into()),
                    vec![
                        Arc::new(Int32Array::from(vec![Some(7), None])),
                        Arc::new(Int32Array::from(vec![8])),
                    ],
                )
                .unwrap(),
            )
        };
        ingress(column(true).slice(1, 1), value(false, true)).unwrap();
        ingress(column(true).slice(2, 1), value(true, true)).unwrap();
        for (top, child) in [(false, true), (true, false)] {
            assert_required_null(
                &ingress(column(child).slice(2, 1), value(top, child)).unwrap_err(),
            );
        }
    }

    #[test]
    fn dictionary_keys_and_referenced_nulls_obey_the_column_binding() {
        let value = |nullable| {
            ValueTypeRef::try_new(
                ValueKind::String,
                nullable,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        };
        for second in [None, Some(1)] {
            let array: ArrayRef = Arc::new(
                DictionaryArray::<Int32Type>::try_new(
                    Int32Array::from(vec![Some(0), second]),
                    Arc::new(StringArray::from(vec![Some("x"), None])),
                )
                .unwrap(),
            );
            assert_required_null(&ingress(array.clone(), value(false)).unwrap_err());
            let chunk = ingress(array, value(true)).unwrap();
            let nulls = chunk.columns()[0].logical_nulls().unwrap();
            assert!(nulls.is_valid(0) && nulls.is_null(1));
        }
        ingress(dictionary(vec![0, 0]), value(false)).unwrap();
    }

    #[test]
    fn transferred_columns_keep_only_the_promise_their_source_made() {
        let value = |nullable| {
            ValueTypeRef::try_new(
                ValueKind::Scalar(DataType::Int32),
                nullable,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap()
        };
        let missing: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let present: ArrayRef = Arc::new(Int32Array::from(vec![1, 2]));
        let optional = schema(&missing, value(true));
        let required = schema(&present, value(false));
        let build = |target: &ChunkSchemaRef, source: Option<&ChunkSchemaRef>, array: &ArrayRef| {
            Chunk::try_new_typed_with_transferred_columns_observed::<ConstructionFailure, _>(
                Arc::clone(target),
                vec![Arc::clone(array)],
                array.len(),
                ValueTypeStorageLifetime::pure(),
                |index| source.map(|source| &source.slots()[index]),
                |_| Ok(()),
            )
        };
        for (target, array) in [(&optional, &missing), (&required, &present)] {
            let output = build(target, Some(target), array).unwrap();
            assert!(Arc::ptr_eq(&output.columns()[0], array));
        }
        // A stricter output is a new requirement, and so is a column that the
        // operator produced itself.
        assert_required_null(&build(&required, Some(&optional), &missing).unwrap_err());
        assert_required_null(&build(&required, None, &missing).unwrap_err());
        // Row counts and carriers are never taken from the source's word.
        let wide: ArrayRef = Arc::new(arrow::array::Int64Array::from(vec![1, 2]));
        assert!(build(&required, Some(&required), &wide).is_err());
        assert!(
            Chunk::try_new_typed_with_transferred_columns_observed::<ConstructionFailure, _>(
                Arc::clone(&required),
                vec![present],
                3,
                ValueTypeStorageLifetime::pure(),
                |_| Some(&required.slots()[0]),
                |_| Ok(()),
            )
            .is_err()
        );
    }

    #[test]
    fn ingress_rejects_required_revenue_before_predicate_selection() {
        let revenue = ValueTypeRef::try_new(
            ValueKind::Scalar(DataType::Int32),
            false,
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap();
        let column = Arc::new(Int32Array::from(vec![None, Some(2), Some(3)]));
        let error = ingress(column, revenue).expect_err("required revenue");
        assert_required_null(&error);
    }

    #[test]
    fn safe_array_data_required_dictionary_child_is_rejected_at_actual_typed_ingress() {
        let (array, value) = required_struct(vec![1, 0], None);
        let error = ingress(array, value).unwrap_err();
        assert_required_null(&error);
    }

    #[test]
    fn parent_null_mask_slices_and_unused_null_values_keep_required_child_declaration() {
        let (masked, value) = required_struct(vec![1, 0], Some(vec![false, true]));
        for array in [masked.clone(), masked.slice(0, 1), masked.slice(1, 1)] {
            let output = ingress(array.clone(), value.clone()).unwrap();
            assert!(Arc::ptr_eq(&array, &output.columns()[0]));
            assert!(
                !output.chunk_schema().slots()[0]
                    .typed_binding()
                    .value_type()
                    .child_type_at(0)
                    .unwrap()
                    .nullable()
            );
        }
        let (array, value) = required_struct(vec![0, 0], None);
        assert!(ingress(array, value).is_ok());
    }

    #[test]
    fn list_offsets_select_only_active_required_encoded_rows() {
        let storage = ValueTypeStorageLifetime::pure();
        let child = dictionary(vec![1, 0, 1]);
        let field = Arc::new(Field::new("item", child.data_type().clone(), false));
        let offsets = OffsetBuffer::new(vec![0i32, 1, 2, 3].into());
        let data = ArrayData::builder(DataType::List(field))
            .len(3)
            .buffers(vec![offsets.inner().inner().clone()])
            .child_data(vec![child.to_data()])
            .nulls(Some(NullBuffer::from(vec![false, true, true])))
            .build()
            .unwrap();
        data.validate_full().unwrap();
        let array: ArrayRef = Arc::new(ListArray::from(data));
        let value = ValueTypeRef::try_new(
            ValueKind::List(
                ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap(),
            ),
            true,
            storage,
        )
        .unwrap();
        assert!(ingress(array.slice(0, 2), value.clone()).is_ok());
        let error = ingress(array.slice(1, 2), value).unwrap_err();
        assert_required_null(&error);
    }

    #[test]
    fn dirty_roles_and_metadata_do_not_change_active_null_admission_or_payload_buffers() {
        let storage = ValueTypeStorageLifetime::pure();
        let child = dictionary(vec![1, 0, 1]);
        let make_list = |name: &str, dirty: bool| {
            let field = Field::new(name, child.data_type().clone(), false);
            let field = if dirty {
                field.with_metadata(std::collections::HashMap::<String, String>::from([(
                    "provider.fact".to_owned(),
                    "retained".to_owned(),
                )]))
            } else {
                field
            };
            let offsets = OffsetBuffer::new(vec![0i32, 1, 2, 3].into());
            let data = ArrayData::builder(DataType::List(Arc::new(field)))
                .len(3)
                .buffers(vec![offsets.inner().inner().clone()])
                .child_data(vec![child.to_data()])
                .nulls(Some(NullBuffer::from(vec![false, true, true])))
                .build()
                .unwrap();
            data.validate_full().unwrap();
            Arc::new(ListArray::from(data)) as ArrayRef
        };
        let value = ValueTypeRef::try_new(
            ValueKind::List(
                ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap(),
            ),
            true,
            storage,
        )
        .unwrap();
        for original in [make_list("item", false), make_list("connector_item", true)] {
            for input in [original.slice(0, 2), original.slice(1, 1)] {
                let source = input.as_any().downcast_ref::<ListArray>().unwrap();
                let key_pointer = source.values().to_data().buffers()[0].as_ptr();
                let output = ingress(input.clone(), value.clone()).unwrap();
                let actual = output.columns()[0]
                    .as_any()
                    .downcast_ref::<ListArray>()
                    .unwrap();
                assert_eq!(actual.value_offsets(), source.value_offsets());
                for row in 0..source.len() {
                    assert_eq!(actual.is_null(row), source.is_null(row));
                }
                if source.null_count() != 0 {
                    assert_eq!(actual.nulls(), source.nulls());
                }
                // Default ArrayData validation removes an all-valid sliced
                // bitmap; it preserves the row NULL law without copying it.
                assert_eq!(actual.values().to_data().buffers()[0].as_ptr(), key_pointer);
                let DataType::List(field) = actual.data_type() else {
                    unreachable!()
                };
                assert_eq!(field.name(), "item");
                assert!(field.metadata().as_arc().is_none());
                let DataType::List(source_field) = input.data_type() else {
                    unreachable!()
                };
                if source_field.metadata().as_arc().is_some() {
                    assert_eq!(source_field.metadata()["provider.fact"], "retained");
                    assert!(
                        !Arc::ptr_eq(source.values(), actual.values()),
                        "validated ArrayData reconstruction shares buffers, not child wrapper identity"
                    );
                } else {
                    assert!(Arc::ptr_eq(&input, &output.columns()[0]));
                }
            }
            let error = ingress(original.slice(1, 2), value.clone()).unwrap_err();
            assert_required_null(&error);
        }
    }

    #[test]
    fn map_offsets_parent_nulls_and_connector_roles_keep_required_value_law() {
        let values = dictionary(vec![1, 0, 1]);
        let fields = vec![
            Arc::new(Field::new("connector_key", DataType::Int32, false)),
            Arc::new(Field::new(
                "connector_value",
                values.data_type().clone(),
                false,
            )),
        ];
        let entries_type = DataType::Struct(fields.into());
        let entries = ArrayData::builder(entries_type.clone())
            .len(3)
            .child_data(vec![
                Int32Array::from(vec![1, 2, 3]).to_data(),
                values.to_data(),
            ])
            .build()
            .unwrap();
        let offsets = OffsetBuffer::new(vec![0i32, 1, 2, 3].into());
        let data = ArrayData::builder(DataType::Map(
            Arc::new(Field::new("connector_entries", entries_type, false)),
            false,
        ))
        .len(3)
        .buffers(vec![offsets.inner().inner().clone()])
        .child_data(vec![entries])
        .nulls(Some(NullBuffer::from(vec![false, true, true])))
        .build()
        .unwrap();
        data.validate_full().unwrap();
        let source: ArrayRef = Arc::new(MapArray::from(data));
        let storage = ValueTypeStorageLifetime::pure();
        let value = ValueTypeRef::try_new(
            ValueKind::Map {
                key: ValueTypeRef::try_new(
                    ValueKind::Scalar(DataType::Int32),
                    false,
                    storage.clone(),
                )
                .unwrap(),
                value: ValueTypeRef::try_new(ValueKind::String, false, storage.clone()).unwrap(),
            },
            true,
            storage,
        )
        .unwrap();
        for input in [source.slice(0, 2), source.slice(1, 1)] {
            let output = ingress(input.clone(), value.clone()).unwrap();
            let actual = output.columns()[0]
                .as_any()
                .downcast_ref::<MapArray>()
                .unwrap();
            let input = input.as_any().downcast_ref::<MapArray>().unwrap();
            assert_eq!(actual.value_offsets(), input.value_offsets());
            assert_eq!(
                actual.values().to_data().buffers()[0].as_ptr(),
                input.values().to_data().buffers()[0].as_ptr()
            );
            assert_eq!(actual.entries().fields()[0].name(), "key");
            assert_eq!(actual.entries().fields()[1].name(), "value");
            assert!(!actual.entries().fields()[1].is_nullable());
        }
        let failure = ingress(source.slice(1, 2), value).unwrap_err();
        assert_eq!(
            novarocks_failure_types::FailureProjection::failure_fact(&failure),
            novarocks_failure_types::FailureProjection::failure_fact(
                &novarocks_value_arrays::ValueError::Invariant(
                    novarocks_value_arrays::ValueViolation::RequiredNull
                )
            )
        );
    }

    #[test]
    fn every_borrowed_active_check_preserves_the_first_caller_refusal() {
        let (array, value) = required_struct(vec![1, 0], Some(vec![false, true]));
        let original = crate::runtime::task::ExecutionFailure::from(
            novarocks_functions::KernelFailure::Cancelled,
        );
        let mut calls = 0;
        validate_required_dictionary_children::<crate::runtime::task::ExecutionFailure, _>(
            &array,
            &TypedValueBinding::try_new(
                value.clone(),
                ValueLayout::try_new(array.data_type(), ValueTypeStorageLifetime::pure()).unwrap(),
            )
            .unwrap(),
            &mut |_| {
                calls += 1;
                Ok(())
            },
        )
        .unwrap();
        assert!(calls > 2);
        for stop in 1..=calls {
            let mut observed = 0;
            let error =
                validate_required_dictionary_children::<crate::runtime::task::ExecutionFailure, _>(
                    &array,
                    &TypedValueBinding::try_new(
                        value.clone(),
                        ValueLayout::try_new(array.data_type(), ValueTypeStorageLifetime::pure())
                            .unwrap(),
                    )
                    .unwrap(),
                    &mut |_| {
                        observed += 1;
                        if observed == stop {
                            Err(original.clone())
                        } else {
                            Ok(())
                        }
                    },
                )
                .unwrap_err();
            assert_eq!(error, original);
            assert_eq!(observed, stop);
        }
    }
}
