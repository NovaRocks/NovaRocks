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

//! The final projection respects typed slots and reuses the original payload and cache.

use super::*;
use arrow::array::{Array, BinaryArray, DictionaryArray, Int32Array, StringArray};
use arrow::datatypes::{Field, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use novarocks_failure_types::FailureProjection;
use novarocks_scalar_types::arrow_logical_type::{LogicalType, field_with_logical_type};
use novarocks_scalar_types::{
    ValueField, ValueKind, ValueLogicalType, ValueTypeRef, ValueTypeStorageLifetime,
};
use std::collections::HashMap;

fn final_output(data_type: DataType, domain: LogicalType) -> ChunkSchemaRef {
    final_output_with_field(field_with_logical_type(
        Field::new("result", data_type, true),
        domain,
    ))
}
fn final_output_with_field(field: Field) -> ChunkSchemaRef {
    Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(1),
            field,
            None,
            None,
        )])
        .unwrap(),
    )
}
fn typed_output(declaration: &novarocks_scalar_types::FunctionValueType) -> ChunkSchemaRef {
    Arc::new(
        ChunkSchema::try_new_typed(
            vec![
                ChunkSlotSchema::try_new_typed(
                    SlotId::new(1),
                    Arc::new(Field::new(
                        "result",
                        declaration.data_type().clone(),
                        declaration.nullable(),
                    )),
                    declaration.typed_binding().clone(),
                    None,
                    ValueTypeStorageLifetime::pure(),
                )
                .unwrap(),
            ],
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    )
}

#[test]
fn project_materializes_bufferless_unknown_as_a_standard_root_array() {
    use crate::exec::{
        chunk::{RootArrayStorageError, RootArrayStorageLimits, borrowed_root_array_storage},
        operators::compiled_expression::RuntimeKernelControl,
        pipeline::operator::input_construction::try_runtime_input_construction_factory,
    };
    use crate::runtime::runtime_state::RuntimeErrorState;
    use novarocks_functions::{SourceBackingOwner, retain_source_backing};

    for final_result in [false, true] {
        let tracker = LayoutProbe::new("project bufferless UNKNOWN custody");
        let errors = Arc::new(RuntimeErrorState::default());
        let mut control = RuntimeKernelControl::new(Arc::clone(&errors));
        control.observe_allocations(Arc::clone(&tracker));
        let drop_witness = Arc::new(());
        let source = SourceBackingOwner::try_from_owned(
            Arc::clone(&drop_witness),
            control.allocator().unwrap(),
            &control,
        )
        .unwrap();
        let owned = retain_source_backing(Arc::new(NullArray::new(3)), &source, &control).unwrap();
        drop(source);
        assert_eq!(Arc::strong_count(&drop_witness), 2);
        let limits = RootArrayStorageLimits {
            bytes: 1 << 20,
            nodes: 4,
            depth: 2,
        };
        assert_eq!(
            borrowed_root_array_storage(owned.as_ref(), limits),
            Err(RootArrayStorageError::CarrierOuterOwnerMismatch)
        );

        let declaration = novarocks_scalar_types::FunctionValueType::new(DataType::Null, true);
        let output_schema = typed_output(&declaration);
        let factory = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            Arc::clone(&tracker),
            errors,
        )
        .unwrap();
        let owner = factory.begin_typed_construction(&output_schema).unwrap();
        let mut columns = project_reserve(1, owner.as_ref()).unwrap();
        columns.push(owned);
        let output = materialize_project_output_owned(
            columns,
            3,
            output_schema.clone(),
            |_| Ok(declaration.typed_binding()),
            |_| {
                Ok(if final_result {
                    ProjectEncodingSource::FinalResultField(output_schema.slots()[0].field())
                } else {
                    ProjectEncodingSource::Plain
                })
            },
            owner.storage_lifetime(),
            owner.as_ref(),
        )
        .unwrap();
        assert_eq!(Arc::strong_count(&drop_witness), 1);
        let array = &output.columns()[0];
        assert_eq!(array.data_type(), &DataType::Null);
        assert_eq!(array.logical_null_count(), 3);
        assert!(borrowed_root_array_storage(array.as_ref(), limits).is_ok());
        drop((output, owner, factory, control));
        assert_eq!(tracker.current(), 0);
    }
}

// The same two real owners used by ProjectOperator::apply.
// This fixture supplies only data/ports and the actual construction factory.
fn validate_and_materialize(output: &ChunkSchemaRef, input: Chunk) -> ExecutionResult<Chunk> {
    validate_final_result_identity_input_source(
        &input,
        output,
        true,
        1,
        std::iter::once(Ok((SlotId::new(1), SlotId::new(1)))),
    )?;
    materialize_declared(output, input)
}
fn materialize_declared(output: &ChunkSchemaRef, input: Chunk) -> ExecutionResult<Chunk> {
    let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        crate::runtime::layout_probe::LayoutProbe::new("project materialization"),
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()))?;
    let owner = factory.begin_typed_construction(output)?;
    let storage = input.source_storage_lifetime_observed(owner.storage_lifetime(), |layout| {
        owner.request(layout)
    })?;
    let mut columns = project_reserve(input.columns().len(), owner.as_ref())?;
    columns.extend(input.columns().iter().cloned());
    materialize_project_output_owned(
        columns,
        input.len(),
        output.clone(),
        |ordinal| Ok(input.chunk_schema().slots()[ordinal].typed_binding()),
        |ordinal| {
            Ok(ProjectEncodingSource::OriginalField(
                input.chunk_schema().slots()[ordinal].field(),
            ))
        },
        storage,
        owner.as_ref(),
    )
}
fn typed_fixture_input_direct(
    field: Field,
    declaration: &novarocks_scalar_types::FunctionValueType,
    array: ArrayRef,
    slot: SlotId,
) -> Chunk {
    let slot = ChunkSlotSchema::try_new_typed(
        slot,
        Arc::new(field.with_nullable(declaration.nullable())),
        declaration.typed_binding().clone(),
        None,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let rows = array.len();
    Chunk::try_new_typed_with_columns_owned_observed::<crate::runtime::task::ExecutionFailure, _>(
        Arc::new(ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap()),
        vec![array],
        rows,
        ValueTypeStorageLifetime::pure(),
        |_| Ok(()),
    )
    .unwrap()
}

fn final_input_with_fields(
    batch_field: Field,
    slot_field: Field,
    cached: Option<crate::exec::chunk::ChunkFieldSchema>,
    array: ArrayRef,
) -> Chunk {
    let schema = ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
        SlotId::new(1),
        slot_field,
        cached,
        None,
    )])
    .unwrap();
    let mut chunk =
        Chunk::try_new_with_columns(Arc::new(schema), vec![Arc::clone(&array)]).unwrap();
    // Arrow requires a nested array's embedded Field facts to match the batch.
    // Retag this fixture's independent actual batch, preserving its payload buffers.
    let actual = arrow::array::make_array(
        array
            .to_data()
            .into_builder()
            .data_type(batch_field.data_type().clone())
            .build()
            .unwrap(),
    );
    chunk.replace_record_batch_for_test(
        RecordBatch::try_new(Arc::new(Schema::new(vec![batch_field])), vec![actual]).unwrap(),
    );
    chunk
}

fn final_binary_input(
    batch_marker: Option<&str>,
    slot_marker: Option<&str>,
    cached: Option<ValueLogicalType>,
    empty: bool,
) -> Chunk {
    let field = |marker: Option<&str>| {
        let field = Field::new("source", DataType::Binary, true);
        match marker {
            Some(marker) => {
                field.with_metadata(std::collections::HashMap::<String, String>::from([(
                    novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_owned(),
                    marker.to_owned(),
                )]))
            }
            None => field,
        }
    };
    let slot = ChunkSlotSchema::new_with_field(
        SlotId::new(1),
        field(slot_marker),
        Some(crate::exec::chunk::ChunkFieldSchema::from_value_type(
            ValueTypeRef::try_new(
                cached.map_or(ValueKind::Binary, ValueKind::Nominal),
                true,
                ValueTypeStorageLifetime::pure(),
            )
            .unwrap(),
        )),
        None,
    );
    let array: ArrayRef = if empty {
        Arc::new(BinaryArray::from(Vec::<&[u8]>::new()))
    } else {
        Arc::new(BinaryArray::from(vec![&b"unchanged state"[..]]))
    };
    let mut chunk = Chunk::try_new_with_columns(
        Arc::new(ChunkSchema::try_new(vec![slot]).unwrap()),
        vec![Arc::clone(&array)],
    )
    .unwrap();
    // Real inputs can carry independent batch, slot and cached facts.
    // Corrupt only this explicit legacy fixture's actual batch.
    chunk.replace_record_batch_for_test(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![field(batch_marker)])),
            vec![array],
        )
        .unwrap(),
    );
    chunk
}

fn final_struct_field(marker: Option<&str>) -> Field {
    let child = Field::new("state", DataType::Binary, true);
    let child = match marker {
        Some(value) => child.with_metadata(std::collections::HashMap::<String, String>::from([(
            novarocks_scalar_types::NR_LOGICAL_TYPE_KEY.to_owned(),
            value.to_owned(),
        )])),
        None => child,
    };
    Field::new(
        "record",
        DataType::Struct(vec![Arc::new(child)].into()),
        true,
    )
}

fn final_struct_array(field: &Field, empty: bool) -> ArrayRef {
    let DataType::Struct(children) = field.data_type() else {
        panic!("struct fixture");
    };
    let value: ArrayRef = if empty {
        Arc::new(BinaryArray::from(Vec::<&[u8]>::new()))
    } else {
        Arc::new(BinaryArray::from(vec![&b"state"[..]]))
    };
    Arc::new(arrow::array::StructArray::new(
        children.clone(),
        vec![value],
        None,
    ))
}

#[test]
fn synthetic_nested_project_source_stays_unknown_without_changing_values() {
    // A fresh root map does not prove a foreign nested child map.
    let mut map = HashMap::with_capacity(8192);
    map.insert("source".into(), "unknown".into());
    let child = Arc::new(Field::new("child", DataType::Int32, false).with_metadata(map));
    let data_type = DataType::Struct(vec![Arc::clone(&child)].into());
    let slot = ChunkSlotSchema::try_new_with_field_ref(
        SlotId::new(1),
        Arc::new(Field::new("computed", data_type, true)),
        None,
        None,
    )
    .unwrap();
    assert!(slot.metadata_origins().is_none());
    let array = Arc::new(arrow::array::StructArray::new(
        vec![Arc::clone(&child)].into(),
        vec![Arc::new(Int32Array::from(vec![7]))],
        None,
    )) as ArrayRef;
    let chunk = Chunk::try_new_with_columns(
        Arc::new(ChunkSchema::try_new(vec![slot]).unwrap()),
        vec![array],
    )
    .unwrap();
    assert!(chunk.chunk_schema().field_metadata_origins().is_none());
    let array = chunk.columns()[0]
        .as_any()
        .downcast_ref::<arrow::array::StructArray>()
        .unwrap();
    assert_eq!(
        array
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        7
    );
    let DataType::Struct(fields) = array.data_type() else {
        panic!("struct")
    };
    assert!(Arc::ptr_eq(&child, &fields[0]));
}

#[test]
fn final_identity_rejects_actual_batch_slot_and_cache_conflicts_independently() {
    for (batch, slot, cached) in [
        (Some("object"), None, None),
        (None, Some("object"), None),
        (None, None, Some(ValueLogicalType::Object)),
        (
            Some("percentile"),
            Some("percentile"),
            Some(ValueLogicalType::Object),
        ),
    ] {
        let op = final_output(DataType::Binary, LogicalType::Percentile);
        let error = validate_and_materialize(&op, final_binary_input(batch, slot, cached, false))
            .unwrap_err();
        assert!(error.detail().contains("logical domain differs"), "{error}");
    }
}

#[test]
fn final_identity_rejects_unknown_batch_and_slot_markers_before_empty_output() {
    for empty in [false, true] {
        for marker in ["unknown", "", "   "] {
            for (batch, slot) in [(Some(marker), None), (None, Some(marker))] {
                let op = final_output(DataType::Binary, LogicalType::Percentile);
                let error =
                    validate_and_materialize(&op, final_binary_input(batch, slot, None, empty))
                        .unwrap_err();
                assert!(error.detail().contains("unknown logical domain"), "{error}");
            }
        }
        let op = final_output(DataType::Binary, LogicalType::Percentile);
        assert!(
            validate_and_materialize(&op, final_binary_input(Some("object"), None, None, empty))
                .is_err()
        );
    }
}

#[test]
fn final_identity_preserves_complete_domains_and_ignores_source_attributes_without_payload_copy() {
    use novarocks_scalar_types::FunctionValueType;
    let declaration = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        true,
        ValueLogicalType::Percentile,
    )
    .unwrap();
    for attribute in [
        None,
        Some("percentile"),
        Some("unknown connector attribute"),
    ] {
        for empty in [false, true] {
            let mut source_field = Field::new("source", DataType::Binary, true);
            if let Some(attribute) = attribute {
                source_field =
                    source_field.with_metadata(std::collections::HashMap::<String, String>::from(
                        [("nr_logical_type".into(), attribute.into())],
                    ));
            }
            let format_field = source_field.clone();
            let array: ArrayRef = if empty {
                Arc::new(BinaryArray::from(Vec::<&[u8]>::new()))
            } else {
                Arc::new(BinaryArray::from(vec![&b"unchanged state"[..]]))
            };
            let input = typed_fixture_input_direct(
                source_field,
                &declaration,
                array.clone(),
                SlotId::new(1),
            );
            let op = typed_output(&declaration);
            let output = validate_and_materialize(&op, input).unwrap();
            assert_eq!(output.len(), usize::from(!empty));
            assert_eq!(
                output.chunk_schema().slots()[0]
                    .typed_binding()
                    .value_type()
                    .domain(),
                Some(ValueLogicalType::Percentile)
            );
            assert!(output.schema().field(0).metadata().is_empty());
            if !empty {
                assert!(Arc::ptr_eq(&array, &output.columns()[0]));
            }
            assert_eq!(
                format_field
                    .metadata()
                    .get("nr_logical_type")
                    .map(String::as_str),
                attribute
            );
        }
    }
}

#[test]
fn final_identity_keeps_supported_dictionary_carriers() {
    use novarocks_scalar_types::FunctionValueType;
    let declaration = FunctionValueType::new(DataType::Utf8, true);
    let array: ArrayRef = Arc::new(
        vec![Some("{}"), None, Some("[]"), Some("null")]
            .into_iter()
            .collect::<DictionaryArray<Int32Type>>(),
    );
    let input = typed_fixture_input_direct(
        Field::new("source", array.data_type().clone(), true),
        &declaration,
        array.clone(),
        SlotId::new(1),
    );
    let op = typed_output(&declaration);
    let output = validate_and_materialize(&op, input).unwrap();
    assert_eq!(output.len(), 4);
    assert!(Arc::ptr_eq(&array, &output.columns()[0]));
    assert_eq!(
        output.chunk_schema().slots()[0]
            .typed_binding()
            .value_type()
            .domain(),
        None
    );
    assert!(output.schema().field(0).metadata().is_empty());
}

#[test]
fn final_identity_refuses_runtime_carrier_cast_before_evaluation() {
    let field = Field::new("source", DataType::Utf8, true);
    for array in [
        Arc::new(StringArray::from(vec!["state"])) as ArrayRef,
        Arc::new(StringArray::from(Vec::<&str>::new())) as ArrayRef,
    ] {
        let input = final_input_with_fields(field.clone(), field.clone(), None, array);
        let op = final_output(DataType::Binary, LogicalType::Percentile);
        let error = validate_and_materialize(&op, input).unwrap_err();
        assert!(error.detail().contains("carrier differs"), "{error}");
    }
}

#[test]
fn final_identity_checks_nested_batch_slot_and_cached_domains_independently() {
    use crate::exec::chunk::ChunkFieldSchema;
    let target = final_struct_field(Some("percentile"));
    for empty in [false, true] {
        for marker in ["object", "unknown", ""] {
            let plain = final_struct_field(None);
            let conflicting = final_struct_field(Some(marker));
            for (batch, slot) in [
                (conflicting.clone(), plain.clone()),
                (plain.clone(), conflicting.clone()),
            ] {
                // Keep actual ArrayData plain; batch and slot Field facts are separate.
                let input = final_input_with_fields(
                    batch,
                    slot,
                    Some(ChunkFieldSchema::from_field(&plain).unwrap()),
                    final_struct_array(&plain, empty),
                );
                let op = final_output_with_field(target.clone());
                let error = validate_and_materialize(&op, input).unwrap_err();
                assert!(error.detail().contains("logical domain"), "{error}");
            }
        }
        let plain = final_struct_field(None);
        let pure = ValueTypeStorageLifetime::pure();
        let cache = ChunkFieldSchema::from_value_type(
            ValueTypeRef::try_new(
                ValueKind::Struct(
                    vec![ValueField::new(
                        "state",
                        ValueTypeRef::try_new(
                            ValueKind::Nominal(ValueLogicalType::Object),
                            true,
                            pure.clone(),
                        )
                        .unwrap(),
                        pure.clone(),
                    )]
                    .into_boxed_slice(),
                ),
                true,
                pure.clone(),
            )
            .unwrap(),
        );
        let input = final_input_with_fields(
            plain.clone(),
            plain.clone(),
            Some(cache),
            final_struct_array(&plain, empty),
        );
        let op = final_output_with_field(target.clone());
        assert!(
            validate_and_materialize(&op, input)
                .unwrap_err()
                .detail()
                .contains("logical domain differs")
        );

        let cache = ChunkFieldSchema::from_value_type(
            ValueTypeRef::try_new(
                ValueKind::Struct(
                    ["state", "extra"]
                        .into_iter()
                        .map(|name| {
                            ValueField::new(
                                name,
                                ValueTypeRef::try_new(ValueKind::Binary, true, pure.clone())
                                    .unwrap(),
                                pure.clone(),
                            )
                        })
                        .collect::<Vec<_>>()
                        .into_boxed_slice(),
                ),
                true,
                pure.clone(),
            )
            .unwrap(),
        );
        // A complete immutable semantic tree cannot hide a stale child
        // count inside an execution slot; reject it at checked binding.
        assert!(
            ChunkSlotSchema::try_new_with_field(SlotId::new(1), plain.clone(), Some(cache), None)
                .is_err()
        );
    }
}

#[test]
fn final_identity_preserves_complete_nested_declaration_without_marker_hydration() {
    use novarocks_scalar_types::{FunctionValueType, ValueLayout};
    let pure = ValueTypeStorageLifetime::pure();
    let declaration = FunctionValueType::try_from_value(
        ValueTypeRef::try_new(
            ValueKind::Struct(
                vec![ValueField::new(
                    "state",
                    ValueTypeRef::try_new(
                        ValueKind::Nominal(ValueLogicalType::Percentile),
                        true,
                        pure.clone(),
                    )
                    .unwrap(),
                    pure.clone(),
                )]
                .into_boxed_slice(),
            ),
            true,
            pure.clone(),
        )
        .unwrap(),
        ValueLayout::try_new(final_struct_field(None).data_type(), pure).unwrap(),
    )
    .unwrap();
    for empty in [false, true] {
        for marker in [None, Some("percentile"), Some("unknown source attribute")] {
            let source_field = final_struct_field(marker);
            let array = final_struct_array(&source_field, empty);
            let input =
                typed_fixture_input_direct(source_field, &declaration, array, SlotId::new(1));
            let original = input.columns()[0].clone();
            let op = typed_output(&declaration);
            let output = validate_and_materialize(&op, input).unwrap();
            assert_eq!(output.len(), usize::from(!empty));
            assert_eq!(
                output.chunk_schema().slots()[0]
                    .typed_binding()
                    .value_type()
                    .child_type_at(0)
                    .unwrap()
                    .domain(),
                Some(ValueLogicalType::Percentile)
            );
            let DataType::Struct(children) = output.columns()[0].data_type() else {
                panic!("struct");
            };
            assert!(children[0].metadata().is_empty());
            if !empty {
                assert!(Arc::ptr_eq(&original, &output.columns()[0]));
            }
        }
    }
}

#[test]
fn final_identity_refuses_exact_units_decimal_width_and_container_shape_drift() {
    use arrow::datatypes::TimeUnit;
    let child = Arc::new(Field::new("item", DataType::Int32, true));
    let entries = Arc::new(Field::new(
        "entries",
        DataType::Struct(
            vec![
                Arc::new(Field::new("key", DataType::Int32, false)),
                Arc::new(Field::new("value", DataType::Int32, true)),
            ]
            .into(),
        ),
        false,
    ));
    for (source, target) in [
        (
            DataType::Timestamp(TimeUnit::Millisecond, None),
            DataType::Timestamp(TimeUnit::Microsecond, None),
        ),
        (
            DataType::Timestamp(TimeUnit::Millisecond, Some("UTC".into())),
            DataType::Timestamp(TimeUnit::Millisecond, None),
        ),
        (DataType::Decimal128(12, 2), DataType::Decimal128(12, 3)),
        (DataType::Decimal128(12, 2), DataType::Decimal256(12, 2)),
        (
            DataType::List(Arc::clone(&child)),
            DataType::LargeList(Arc::clone(&child)),
        ),
        (
            DataType::FixedSizeList(Arc::clone(&child), 1),
            DataType::FixedSizeList(Arc::clone(&child), 2),
        ),
        (
            DataType::Map(Arc::clone(&entries), false),
            DataType::Map(Arc::clone(&entries), true),
        ),
        (
            DataType::Struct(vec![Arc::clone(&child)].into()),
            DataType::Struct(vec![Arc::clone(&child), Arc::clone(&child)].into()),
        ),
    ] {
        let source_field = Field::new("source", source.clone(), true);
        let input = final_input_with_fields(
            source_field.clone(),
            source_field,
            None,
            arrow::array::new_empty_array(&source),
        );
        let op = final_output_with_field(Field::new("target", target, true));
        assert!(
            validate_and_materialize(&op, input)
                .unwrap_err()
                .detail()
                .contains("carrier differs")
        );
    }
}

#[test]
fn final_identity_accepts_large_utf8_int32_dictionary_without_hydration() {
    let values = Arc::new(arrow::array::LargeStringArray::from(vec!["{}", "[]"])) as ArrayRef;
    let array = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(1), None, Some(0)]),
            values,
        )
        .unwrap(),
    ) as ArrayRef;
    let field = Field::new("source", array.data_type().clone(), true);
    let declaration = novarocks_scalar_types::FunctionValueType::new(DataType::LargeUtf8, true);
    let input = typed_fixture_input_direct(field, &declaration, Arc::clone(&array), SlotId::new(1));
    let original = array.to_data();
    let op = typed_output(&declaration);
    let output = validate_and_materialize(&op, input).unwrap();
    assert_eq!(output.columns()[0].data_type(), array.data_type());
    assert_eq!(original, output.columns()[0].to_data());
    assert_eq!(
        output.chunk_schema().slots()[0]
            .typed_binding()
            .value_type()
            .domain(),
        None
    );
    assert_eq!(output.columns()[0].null_count(), 1);
    let actual = output.columns()[0].to_data();
    for (source, target) in original.child_data()[0]
        .buffers()
        .iter()
        .zip(actual.child_data()[0].buffers())
    {
        assert!(source.ptr_eq(target));
    }
    for (source, target) in original
        .buffers()
        .iter()
        .zip(output.columns()[0].to_data().buffers())
    {
        assert!(source.ptr_eq(target));
    }
}

#[test]
fn final_identity_refuses_nonidentity_or_indexed_layout_and_generic_domain_drift() {
    use novarocks_scalar_types::FunctionValueType;
    let output = final_output(DataType::Binary, LogicalType::Percentile);
    let input = final_binary_input(None, None, None, false);
    for (identity, pair_count, pair) in [
        (false, 1, (SlotId::new(1), SlotId::new(1))),
        (true, 0, (SlotId::new(1), SlotId::new(1))),
        (true, 1, (SlotId::new(2), SlotId::new(1))),
        (true, 1, (SlotId::new(1), SlotId::new(2))),
    ] {
        let error = validate_final_result_identity_input_source(
            &input,
            &output,
            identity,
            pair_count,
            std::iter::once(Ok(pair)),
        )
        .unwrap_err();
        assert_eq!(
            error.failure_fact().class(),
            novarocks_failure_types::FailureClass::Invariant
        );
        assert!(error.detail().contains("identity"), "{error}");
    }
    let declaration = FunctionValueType::try_with_logical_type(
        DataType::Binary,
        true,
        ValueLogicalType::Percentile,
    )
    .unwrap();
    let source_declaration =
        FunctionValueType::try_with_logical_type(DataType::Binary, true, ValueLogicalType::Object)
            .unwrap();
    let output = typed_output(&declaration);
    let source = || {
        typed_fixture_input_direct(
            Field::new("source", DataType::Binary, true),
            &source_declaration,
            Arc::new(BinaryArray::from(vec![&b"state"[..]])),
            SlotId::new(1),
        )
    };
    assert!(materialize_declared(&output, source()).is_err());
    let error = validate_and_materialize(&output, source()).unwrap_err();
    assert!(
        error
            .detail()
            .contains("typed final result input semantics differ from output semantics"),
        "{error}"
    );
}
#[test]
fn project_runtime_keeps_full_json_declaration_and_separate_source_attributes() {
    use novarocks_scalar_types::FunctionValueType;
    let declaration = FunctionValueType::try_with_logical_type(
        DataType::LargeBinary,
        true,
        ValueLogicalType::Json,
    )
    .unwrap();
    let source_format_field = Field::new("payload", DataType::LargeBinary, true).with_metadata(
        std::collections::HashMap::<String, String>::from([(
            "nr_logical_type".into(),
            "unknown format attribute".into(),
        )]),
    );
    let source_slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(1),
        Arc::new(source_format_field.clone()),
        declaration.typed_binding().clone(),
        Some(17),
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let compute = source_slot
        .with_slot_id_typed_observed::<crate::runtime::task::ExecutionFailure>(
            SlotId::new(3),
            || Ok(()),
        )
        .unwrap();
    let duplicate = source_slot
        .with_slot_id_typed_observed::<crate::runtime::task::ExecutionFailure>(
            SlotId::new(4),
            || Ok(()),
        )
        .unwrap();
    // Declare pure fields; connector attributes remain attached only to source.
    let target = |slot: ChunkSlotSchema| {
        ChunkSlotSchema::try_new_typed(
            slot.slot_id(),
            Arc::new(Field::new(slot.name(), DataType::LargeBinary, true)),
            slot.typed_binding().clone(),
            slot.unique_id(),
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap()
    };
    let output_schema = Arc::new(
        ChunkSchema::try_new_typed(
            vec![target(compute), target(duplicate)],
            ValueTypeStorageLifetime::pure(),
        )
        .unwrap(),
    );
    for values in [vec![Some(b"\x02\x80\x01\x00".as_slice())], Vec::new()] {
        let array: ArrayRef = Arc::new(arrow::array::LargeBinaryArray::from(values));
        let rows = array.len();
        let input = Chunk::try_new_typed_with_columns_owned_observed::<
            crate::runtime::task::ExecutionFailure,
            _,
        >(
            Arc::new(
                ChunkSchema::try_new_typed(
                    vec![source_slot.clone()],
                    ValueTypeStorageLifetime::pure(),
                )
                .unwrap(),
            ),
            vec![array.clone()],
            rows,
            ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
        )
        .unwrap();
        let factory=crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            crate::runtime::layout_probe::LayoutProbe::new("project JSON port"),
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default())).unwrap();
        let owner = factory.begin_typed_construction(&output_schema).unwrap();
        let storage = input
            .source_storage_lifetime_observed(owner.storage_lifetime(), |layout| {
                owner.request(layout)
            })
            .unwrap();
        let mut columns = project_reserve(2, owner.as_ref()).unwrap();
        columns.extend([array.clone(), array]);
        let output = materialize_project_output_owned(
            columns,
            rows,
            output_schema.clone(),
            |_| Ok(source_slot.typed_binding()),
            |_| Ok(ProjectEncodingSource::Plain),
            storage,
            owner.as_ref(),
        )
        .unwrap();
        assert_eq!(output.len(), rows);
        assert_eq!(
            output.chunk_schema().slot_ids(),
            &[SlotId::new(3), SlotId::new(4)]
        );
        for slot in output.chunk_schema().slots() {
            assert_eq!(slot.unique_id(), Some(17));
            assert_eq!(
                slot.typed_binding().value_type().domain(),
                Some(ValueLogicalType::Json)
            );
            assert!(slot.field().metadata().is_empty());
        }
        assert!(output.schema().metadata().is_empty());
        if rows > 0 {
            assert!(Arc::ptr_eq(&output.columns()[0], &output.columns()[1]));
        }
    }
    assert_eq!(
        source_format_field.metadata()["nr_logical_type"],
        "unknown format attribute"
    );
}
#[test]
fn project_preserves_explicit_output_chunk_schema() {
    use novarocks_scalar_types::FunctionValueType;
    let declaration =
        FunctionValueType::try_with_logical_type(DataType::Binary, false, ValueLogicalType::Object)
            .unwrap();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(2),
        Arc::new(Field::new("out", DataType::Binary, false)),
        declaration.typed_binding().clone(),
        None,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    let declared =
        Arc::new(ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap());
    let input = typed_fixture_input_direct(
        Field::new("in", DataType::Binary, false),
        &declaration,
        Arc::new(BinaryArray::from(vec![&b"x"[..]])),
        SlotId::new(1),
    );
    let original = input.columns()[0].clone();
    let output = materialize_declared(&declared, input).unwrap();
    let slot = &output.chunk_schema().slots()[0];
    assert_eq!(slot.slot_id(), SlotId::new(2));
    assert_eq!(slot.name(), "out");
    assert!(!slot.nullable());
    assert_eq!(
        slot.typed_binding().value_type().domain(),
        Some(ValueLogicalType::Object)
    );
    assert!(slot.field().metadata().is_empty());
    assert!(Arc::ptr_eq(&declared, &output.chunk_schema_ref()));
    assert!(Arc::ptr_eq(&original, &output.columns()[0]));
}
