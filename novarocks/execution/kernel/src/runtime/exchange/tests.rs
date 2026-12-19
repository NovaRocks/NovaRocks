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

// These fixtures explicitly declare ordinary physical values. Arrow
// annotations are source facts and do not author any nominal domain.
pub(super) fn plain_declaration(schema: &ChunkSchema) -> ChunkSchemaRef {
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    let slots = schema
        .slots()
        .iter()
        .map(|slot| {
            let value = FunctionValueType::new(slot.data_type().clone(), slot.nullable());
            ChunkSlotSchema::try_new_typed(
                slot.slot_id(),
                Arc::new(Field::new(
                    slot.name(),
                    value.data_type().clone(),
                    value.nullable(),
                )),
                value.typed_binding().clone(),
                slot.unique_id(),
                ValueTypeStorageLifetime::pure(),
            )
            .expect("explicit plain fixture declaration")
        })
        .collect();
    Arc::new(ChunkSchema::try_new_typed(slots, ValueTypeStorageLifetime::pure()).unwrap())
}

use arrow::array::{
    Array, ArrayRef, Decimal128Array, DictionaryArray, Int32Array, Int64Array, MapArray,
    StringArray, StructArray, make_array,
};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Fields, Int32Type, Schema};
use arrow::record_batch::RecordBatch;
use arrow::record_batch::RecordBatchOptions;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use super::{
    BoundedPayloadWriter, ExchangeFailure, ExchangeKey, ExchangePopResult, ExchangeSenderIdentity,
    ExchangeWireMeta, ExecutionExchangeRegistry, cancel_exchange_key, decode_chunks,
    decode_chunks_for_sender, decode_root_result_chunks, encode_chunks, encode_chunks_bounded,
    encode_exchange_payload_envelope, register_expected_chunk_schema,
};
use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSchemaRef, ChunkSlotSchema};
use novarocks_cluster_types::UniqueId;
use novarocks_local_program::SlotId;
use std::io::Write as _;

use crate::runtime::runtime_state::RuntimeErrorState;
use crate::runtime::task::io::exchange_unit::{
    ExchangeAdmissionVerdict, ExchangeDemandEntry, ExchangeStreamFacts, ExchangeUnitReceiverFrame,
};
use crate::runtime::task_control::test_support::Owner;
use bytes::Bytes;
use novarocks_execution_types::ordered_retained_stream::exchange::ExchangeUnitSequence;
use novarocks_execution_types::{
    ExchangeSource, ExchangeStreamIdentity, FragmentNodeId, TaskConclusionPort, TaskFailurePhase,
    TaskIdentity,
};
use novarocks_execution_types::{StageId, TaskId};

/// Explicit fixture declarations author these values; production never learns
/// semantics from a first payload or Arrow annotations.
pub(super) fn online_unit_as(chunk: &Chunk, expected: &ChunkSchemaRef) -> Vec<u8> {
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let owner = factory.begin_typed_construction(expected).unwrap();
    let wire = ExchangeWireMeta {
        slot_ids_by_index: chunk
            .chunk_schema()
            .slots()
            .iter()
            .map(|slot| slot.slot_id())
            .collect(),
    };
    let chunk = super::materialize_chunk_for_wire_meta(
        expected,
        chunk.record_batch().clone(),
        &wire,
        false,
        super::DecodeCarrierContract::Exchange,
        &super::ExchangeHeaderCreation::Runtime(owner.as_ref()),
    )
    .unwrap();
    let recipe = super::online_unit::prepare_recipe(expected, &[], factory.as_ref()).unwrap();
    let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(Arc::new(
        RuntimeErrorState::default(),
    ));
    super::online_unit::encode(&recipe, &chunk, factory.as_ref(), &control).unwrap()
}
pub(super) fn online_unit(chunks: &[Chunk], _: bool) -> Result<Vec<u8>, super::ExchangeFailure> {
    assert_eq!(chunks.len(), 1, "one complete batch per online Unit");
    let schema = if chunks[0].chunk_schema().is_typed() {
        chunks[0].chunk_schema_ref()
    } else {
        plain_declaration(chunks[0].chunk_schema())
    };
    Ok(online_unit_as(&chunks[0], &schema))
}

#[test]
fn online_view_units_clip_and_remap_top_level_dictionary_and_flatten_without_reuse() {
    use arrow::array::{LargeStringArray, StringViewArray};

    let unused = "unreferenced".repeat(32 * 1024);
    let values = Arc::new(StringArray::from(vec![
        Some(unused.as_str()),
        Some("Björk Harbour"),
        Some("Brighton Marina"),
        None,
    ]));
    let input: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(2), Some(1), Some(2), None, Some(3)]),
            values.clone(),
        )
        .unwrap(),
    );
    let (recipe_source, chunk) = window_fixture(DataType::Utf8View, input);
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let sender = super::online_unit::prepare_recipe(&recipe_source, &[], factory.as_ref()).unwrap();
    let receiver =
        super::online_unit::prepare_recipe(&recipe_source, &[], factory.as_ref()).unwrap();
    let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(Arc::new(
        RuntimeErrorState::default(),
    ));
    let dict_unit =
        super::online_unit::encode(&sender, &chunk, factory.as_ref(), &control).unwrap();
    assert_eq!(&dict_unit[..4], b"NRU1");
    assert_eq!(dict_unit[36], 1);
    assert!(dict_unit.len() < unused.len());

    let input: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(1), None, Some(2)]),
            values,
        )
        .unwrap(),
    );
    let (_, chunk) = window_fixture(DataType::Utf8View, input);
    let flat_unit =
        super::online_unit::encode(&sender, &chunk, factory.as_ref(), &control).unwrap();
    assert_eq!(flat_unit[36], 0);
    let decoded =
        super::online_unit::decode(&receiver, &flat_unit, &recipe_source, factory.as_ref())
            .unwrap();
    let flat = decoded[0].columns()[0]
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        flat.iter().collect::<Vec<_>>(),
        [Some("Björk Harbour"), None, Some("Brighton Marina")]
    );

    let decoded =
        super::online_unit::decode(&receiver, &dict_unit, &recipe_source, factory.as_ref())
            .unwrap();
    let dictionary = decoded[0].columns()[0]
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    assert_eq!(
        dictionary.keys().iter().collect::<Vec<_>>(),
        [Some(0), Some(1), Some(0), None, Some(2)]
    );
    let values = dictionary
        .values()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some("Brighton Marina"), Some("Björk Harbour"), None]
    );

    let large_values = Arc::new(LargeStringArray::from(vec![
        unused,
        "explicit large".to_owned(),
    ]));
    let input: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(Int32Array::from(vec![Some(1), None]), large_values)
            .unwrap(),
    );
    let (large_schema, chunk) = window_fixture(DataType::LargeUtf8, input);
    let recipe = super::online_unit::prepare_recipe(&large_schema, &[], factory.as_ref()).unwrap();
    let unit = super::online_unit::encode(&recipe, &chunk, factory.as_ref(), &control).unwrap();
    assert_eq!(unit[36], 0);
    let decoded =
        super::online_unit::decode(&recipe, &unit, &large_schema, factory.as_ref()).unwrap();
    let large = decoded[0].columns()[0]
        .as_any()
        .downcast_ref::<LargeStringArray>()
        .unwrap();
    assert_eq!(
        large.iter().collect::<Vec<_>>(),
        [Some("explicit large"), None]
    );
}

#[test]
fn online_window_flattens_only_reachable_nested_dictionary_values() {
    use arrow::array::{ListArray, StringViewArray};
    use arrow::buffer::NullBuffer;

    let unused = "inaccessible".repeat(32 * 1024);
    let dictionary: ArrayRef = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![
                Some(0),
                Some(2),
                Some(2),
                None,
                Some(0),
                Some(0),
                Some(0),
                Some(1),
                Some(1),
                Some(3),
                Some(2),
                Some(0),
            ]),
            Arc::new(StringArray::from(vec![
                Some(unused.as_str()),
                Some("Björk Harbour"),
                Some("Brighton Marina"),
                None,
            ])),
        )
        .unwrap(),
    );
    let actual_list: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(dictionary.data_type().clone(), true)),
        OffsetBuffer::new(vec![0_i32, 1, 4, 6, 8, 11, 12].into()),
        dictionary,
        Some(NullBuffer::from(vec![true, true, true, false, true, true])),
    ));
    let structure = StructArray::new(
        vec![Field::new("places", actual_list.data_type().clone(), true)].into(),
        vec![actual_list],
        Some(NullBuffer::from(vec![true, true, false, true, true, true])),
    );
    let input: ArrayRef = Arc::new(structure.slice(1, 4));
    let canonical_list = DataType::List(Arc::new(Field::new_list_field(DataType::Utf8View, true)));
    let expected = DataType::Struct(vec![Field::new("places", canonical_list, true)].into());
    let (schema, chunk) = window_fixture(expected, input);

    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let recipe = super::online_unit::prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(Arc::new(
        RuntimeErrorState::default(),
    ));
    let unit = super::online_unit::encode(&recipe, &chunk, factory.as_ref(), &control).unwrap();
    assert_eq!(unit[36], 0);
    assert_eq!(
        first_unit_message(&unit, 1),
        arrow::ipc::MessageHeader::RecordBatch
    );
    assert!(unit.len() < unused.len());
    let output = super::online_unit::decode(&recipe, &unit, &schema, factory.as_ref()).unwrap();
    let structure = output[0].columns()[0]
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert!(structure.is_null(1));
    let list = structure
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert!(list.is_null(2));
    assert_eq!(list.value_offsets(), &[0, 3, 3, 3, 6]);

    let values = list
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [
            Some("Brighton Marina"),
            Some("Brighton Marina"),
            None,
            Some("Björk Harbour"),
            None,
            Some("Brighton Marina"),
        ]
    );
    assert_eq!(
        values
            .data_buffers()
            .iter()
            .map(|buffer| buffer.len())
            .sum::<usize>(),
        "Brighton Marina".len() + "Björk Harbour".len()
    );
}

#[test]
fn online_binary_view_unit_copies_only_the_selected_overlapping_ranges() {
    use arrow::array::{BinaryViewArray, BinaryViewBuilder};

    let mut builder = BinaryViewBuilder::new();
    let mut backing = vec![0; 256 * 1024];
    backing[1024..1064].copy_from_slice(b"0123456789012345678901234567890123456789");
    let owner = Arc::new(backing);
    let pointer = std::ptr::NonNull::new(owner.as_ptr().cast_mut()).unwrap();
    // SAFETY: Arrow takes the immutable allocation owner together with the
    // valid pointer and byte extent. The owner keeps that pointer stable.
    let foreign =
        unsafe { arrow::buffer::Buffer::from_custom_allocation(pointer, owner.len(), owner) };
    let region = builder.append_block(foreign);
    builder.try_append_view(region, 0, 100).unwrap();
    builder.try_append_view(region, 1024, 30).unwrap();
    builder.try_append_view(region, 1034, 30).unwrap();
    builder.try_append_view(region, 1024, 30).unwrap();
    let input: ArrayRef = Arc::new(builder.finish().slice(1, 3));
    let (schema, chunk) = window_fixture(DataType::BinaryView, input);
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let recipe = super::online_unit::prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(Arc::new(
        RuntimeErrorState::default(),
    ));
    let unit = super::online_unit::encode(&recipe, &chunk, factory.as_ref(), &control).unwrap();
    assert_eq!(
        first_unit_message(&unit, 1),
        arrow::ipc::MessageHeader::RecordBatch
    );
    let output = super::online_unit::decode(&recipe, &unit, &schema, factory.as_ref()).unwrap();
    let values = output[0].columns()[0]
        .as_any()
        .downcast_ref::<BinaryViewArray>()
        .unwrap();
    let expected = b"012345678901234567890123456789";
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        vec![Some(expected.as_slice()); 3]
    );
    // Both ranges and the repeated descriptor address one 40-byte union.
    assert_eq!(
        values
            .data_buffers()
            .iter()
            .map(|buffer| buffer.len())
            .sum::<usize>(),
        40
    );
}

#[test]
fn online_window_returns_original_cancellation_and_can_retry_the_unchanged_source() {
    use arrow::array::StringViewArray;
    use novarocks_failure_types::FailureProjection;
    use novarocks_functions::{KernelEvaluationControl, KernelFailure};
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        time::Duration,
    };

    struct StopAfter {
        steps: AtomicUsize,
        cause: KernelFailure,
    }
    impl KernelEvaluationControl for StopAfter {
        fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
            let step = self.steps.fetch_add(1, Ordering::Relaxed);
            if step >= 128 {
                Err(self.cause.clone())
            } else {
                Ok(())
            }
        }

        fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
            panic!("online byte construction did not request a wait");
        }
    }

    let view: ArrayRef = Arc::new(StringViewArray::from(vec![Some("Brighton Marina"); 256]));
    let (schema, chunk) = window_fixture(DataType::Utf8View, view);
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let recipe = super::online_unit::prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let control = StopAfter {
        steps: AtomicUsize::new(0),
        cause: KernelFailure::from_domain(novarocks_scalar_types::CompileControlError::Cancelled),
    };
    let error =
        super::online_unit::encode(&recipe, &chunk, factory.as_ref(), &control).unwrap_err();
    assert_eq!(error.failure_fact(), control.cause.failure_fact());
    assert_eq!(control.steps.load(Ordering::Relaxed), 129);

    let healthy = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(Arc::new(
        RuntimeErrorState::default(),
    ));
    let retry = super::online_unit::encode(&recipe, &chunk, factory.as_ref(), &healthy).unwrap();
    let decoded = super::online_unit::decode(&recipe, &retry, &schema, factory.as_ref()).unwrap();
    assert_eq!(decoded[0].columns(), chunk.columns());
}

fn first_unit_message(wire: &[u8], columns: usize) -> arrow::ipc::MessageHeader {
    let start = 36 + columns;
    assert_eq!(&wire[start..start + 4], &[0xff; 4]);
    let len = i32::from_le_bytes(wire[start + 4..start + 8].try_into().unwrap()) as usize;
    arrow::ipc::root_as_message(&wire[start + 8..start + 8 + len])
        .unwrap()
        .header_type()
}

fn window_fixture(slot_type: DataType, input: ArrayRef) -> (ChunkSchemaRef, Chunk) {
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    let pure = ValueTypeStorageLifetime::pure();
    let value = FunctionValueType::new(slot_type.clone(), true);
    let schema_for = |carrier| {
        let slot = ChunkSlotSchema::try_new_typed(
            SlotId::new(1),
            Arc::new(Field::new("s", carrier, true)),
            value.typed_binding().clone(),
            None,
            pure.clone(),
        )
        .unwrap();
        Arc::new(ChunkSchema::try_new_typed(vec![slot], pure.clone()).unwrap())
    };
    let schema = schema_for(slot_type);
    let chunk =
        Chunk::try_new_typed_with_columns_observed::<crate::runtime::task::ExecutionFailure, _>(
            schema_for(input.data_type().clone()),
            vec![Arc::clone(&input)],
            input.len(),
            |_| Ok(()),
        )
        .unwrap();
    (schema, chunk)
}

#[test]
fn compiled_recipe_ignores_root_aliases_but_preserves_logical_nullability() {
    use crate::exec::pipeline::operator::ConstructionFailure;
    use novarocks_local_program::StaticLayout;
    use novarocks_scalar_types::{
        CompileControlError, CompilePhase, FunctionValueType, PureCompileControl,
        ValueTypeStorageLifetime,
    };

    struct Control;
    impl PureCompileControl for Control {
        fn checkpoint(&self, _: CompilePhase, _: u32) -> Result<(), CompileControlError> {
            Ok(())
        }
    }
    let layout = |name: &str, slot, unique_id, nullable| {
        // Each role freezes its own occurrence identity around the same full
        // declaration. Neither role learns the declaration from the payload.
        let value = FunctionValueType::new(DataType::Int32, nullable);
        StaticLayout::try_new_typed_for_compile(
            Arc::new(Schema::new(vec![Field::new(
                name,
                DataType::Int32,
                nullable,
            )])),
            Arc::from([SlotId::new(slot)]),
            vec![(value.typed_binding().clone(), Some(unique_id))],
            ValueTypeStorageLifetime::pure(),
            |_| Ok(()),
            &Control,
        )
        .unwrap()
    };
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let sender_schema = factory
        .create_compiled_chunk_schema(&layout("sender_id", 17, 101, false))
        .unwrap();
    let receiver_schema = factory
        .create_compiled_chunk_schema(&layout("receiver_alias", 93, 808, false))
        .unwrap();
    let nullable_schema = factory
        .create_compiled_chunk_schema(&layout("receiver_alias", 93, 808, true))
        .unwrap();
    let prepare = |schema: &ChunkSchemaRef| {
        super::online_unit::prepare_recipe(schema, &[], factory.as_ref()).unwrap()
    };
    let sender = prepare(&sender_schema);
    let receiver = prepare(&receiver_schema);
    let nullable = prepare(&nullable_schema);
    assert_eq!(sender.value.digest(), receiver.value.digest());
    // Permissive physical flags do not erase logical requiredness: these two
    // recipes have equal canonical carrier schemas but different declarations.
    assert_eq!(receiver.value.schema(), nullable.value.schema());
    assert_ne!(receiver.value.digest(), nullable.value.digest());

    let columns = vec![Arc::new(Int32Array::from(vec![7, 19])) as ArrayRef];
    let owner = factory.begin_typed_construction(&sender_schema).unwrap();
    let chunk = Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
        sender_schema,
        columns,
        2,
        owner.storage_lifetime(),
        |step| owner.observe(0, &[], step),
    )
    .unwrap();
    let control = crate::exec::operators::compiled_expression::RuntimeKernelControl::new(Arc::new(
        RuntimeErrorState::default(),
    ));
    let wire = super::online_unit::encode(&sender, &chunk, factory.as_ref(), &control).unwrap();
    let decoded =
        super::online_unit::decode(&receiver, &wire, &receiver_schema, factory.as_ref()).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].len(), 2);
    assert_eq!(
        decoded[0].columns()[0].to_data(),
        chunk.columns()[0].to_data()
    );
    assert_eq!(
        decoded[0].chunk_schema().slots()[0].slot_id(),
        SlotId::new(93)
    );
    assert_eq!(
        decoded[0].chunk_schema().slots()[0].name(),
        "receiver_alias"
    );
    assert_eq!(decoded[0].chunk_schema().slots()[0].unique_id(), Some(808));

    let error = super::online_unit::decode(&nullable, &wire, &nullable_schema, factory.as_ref())
        .expect_err("logical nullability remains part of the prepared wire contract");
    assert!(
        error
            .to_string()
            .contains("recipe digest or version differs")
    );
    assert_eq!(
        novarocks_failure_types::FailureProjection::failure_fact(&error)
            .reason()
            .code(),
        101
    );
}

fn required_wire_schema(nullable: bool) -> ChunkSchemaRef {
    use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
    let ty = FunctionValueType::new(DataType::Int32, nullable);
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(41),
        Arc::new(Field::new("receiver", DataType::Int32, nullable)),
        ty.typed_binding().clone(),
        None,
        ValueTypeStorageLifetime::pure(),
    )
    .unwrap();
    Arc::new(ChunkSchema::try_new_typed(vec![slot], ValueTypeStorageLifetime::pure()).unwrap())
}

#[test]
fn receiver_uses_required_wire_recipe_and_nullable_local_schema() {
    let wire = required_wire_schema(false);
    let local = required_wire_schema(true);
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let registry = Arc::new(ExecutionExchangeRegistry::default());
    let key = ExchangeKey {
        task_key_hi: 88011,
        task_key_lo: 88012,
        node_id: 3,
    };
    registry
        .try_register_expected_chunk_schema(key, 1, wire.clone(), local.clone(), factory)
        .unwrap();
    let fixture = UnitFixture::bind_registered(registry.clone(), key, 1);
    let source =
        Chunk::try_new_with_columns(wire.clone(), vec![Arc::new(Int32Array::from(vec![7, 19]))])
            .unwrap();
    let frame = fixture.frame(0, 1, online_unit_as(&source, &wire), true);
    fixture.register(&frame);
    fixture.receive(frame).unwrap();
    let decoded = fixture
        .receiver_pin()
        .consume_unit_for_fixture(1)
        .unwrap()
        .unwrap();
    let ExchangePopResult::Chunk(decoded) = decoded else {
        panic!("expected the actual decoded unit");
    };
    assert_eq!(decoded.chunk_schema_ref().as_ref(), local.as_ref());
    assert!(decoded.chunk_schema().slots()[0].nullable());
    assert_eq!(
        decoded.columns()[0]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values(),
        &[7, 19]
    );
}

#[test]
fn receiver_rejects_narrowing_before_registration_and_changed_duplicate_wire() {
    let required = required_wire_schema(false);
    let nullable = required_wire_schema(true);
    let factory = crate::runtime::task::exchange::test_receiver_creation_factory();
    let registry = ExecutionExchangeRegistry::default();
    let key = ExchangeKey {
        task_key_hi: 88013,
        task_key_lo: 88014,
        node_id: 3,
    };
    let error = registry
        .try_register_expected_chunk_schema(
            key,
            1,
            nullable.clone(),
            required.clone(),
            factory.clone(),
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("beyond root nullability widening")
    );
    assert!(registry.snapshot_receiver_state(key).is_none());
    registry
        .register_expected_chunk_schema(key, 1, required, nullable.clone(), factory.clone())
        .unwrap();
    let error = registry
        .register_expected_chunk_schema(key, 1, nullable.clone(), nullable, factory)
        .unwrap_err();
    assert!(error.to_string().contains("wire recipe mismatch"));
    assert!(registry.snapshot_receiver_state(key).is_some());
    registry.cancel_exchange_key(key);
}

struct RecipeRefusalFactory {
    inner: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    tracker: Arc<crate::runtime::layout_probe::LayoutProbe>,
    begins: std::sync::atomic::AtomicUsize,
    refuse_at: usize,
}
impl crate::exec::pipeline::operator::InputConstructionFactory for RecipeRefusalFactory {
    fn observe_input_work(
        &self,
        units: usize,
    ) -> Result<(), crate::exec::pipeline::operator::ConstructionFailure> {
        self.inner.observe_input_work(units)
    }
    fn begin_typed_construction(
        &self,
        schema: &ChunkSchema,
    ) -> Result<
        Box<dyn crate::exec::pipeline::operator::InputConstructionOwner>,
        crate::exec::pipeline::operator::ConstructionFailure,
    > {
        if self
            .begins
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1
            == self.refuse_at
        {
            self.tracker.reject_above(self.tracker.current() + 1);
        }
        self.inner.begin_typed_construction(schema)
    }
    fn begin_compiled_layout_construction(
        &self,
        layout: &novarocks_local_program::StaticLayout,
    ) -> Result<
        Box<dyn crate::exec::pipeline::operator::InputConstructionOwner>,
        crate::exec::pipeline::operator::ConstructionFailure,
    > {
        self.inner.begin_compiled_layout_construction(layout)
    }
}

#[test]
fn first_and_later_recipe_construction_refusals_leave_no_receiver() {
    use crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory;
    for refuse_at in [1, 2] {
        let tracker = crate::runtime::layout_probe::LayoutProbe::new("wire recipe refusal");
        let inner = try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            tracker.clone(),
            Arc::new(RuntimeErrorState::default()),
        )
        .unwrap();
        let baseline = tracker.current();
        let factory = Arc::new(RecipeRefusalFactory {
            inner,
            tracker: tracker.clone(),
            begins: std::sync::atomic::AtomicUsize::new(0),
            refuse_at,
        });
        let registry = ExecutionExchangeRegistry::default();
        let key = ExchangeKey {
            task_key_hi: 88015,
            task_key_lo: refuse_at as i64,
            node_id: 3,
        };
        let error = registry
            .try_register_expected_chunk_schema(
                key,
                1,
                required_wire_schema(false),
                required_wire_schema(true),
                factory.clone(),
            )
            .unwrap_err();
        assert_eq!(
            novarocks_failure_types::FailureProjection::failure_fact(&error).class(),
            novarocks_failure_types::FailureClass::Resource,
        );
        assert_eq!(
            factory.begins.load(std::sync::atomic::Ordering::SeqCst),
            refuse_at
        );
        assert!(registry.snapshot_receiver_state(key).is_none());
        assert_eq!(tracker.current(), baseline);
        registry.cancel_exchange_key(key);
        let stopped = registry
            .try_register_expected_chunk_schema(
                key,
                0,
                required_wire_schema(false),
                required_wire_schema(true),
                factory.clone(),
            )
            .unwrap_err();
        let fact = novarocks_failure_types::FailureProjection::failure_fact(&stopped);
        assert_eq!(fact.class(), novarocks_failure_types::FailureClass::Control);
        assert_eq!(fact.reason().code(), 102);
        assert_eq!(
            factory.begins.load(std::sync::atomic::Ordering::SeqCst),
            refuse_at,
        );
        assert!(registry.snapshot_receiver_state(key).is_none());
        assert_eq!(tracker.current(), baseline);
        drop(factory);
        assert_eq!(tracker.current(), 0);
    }
}

/// One explicit receiver instance: no global registry, inferred stream or raw
/// queue publication. Every data item goes through its demand and decode lease.
struct UnitFixture {
    registry: Arc<ExecutionExchangeRegistry>,
    key: ExchangeKey,
    streams: Vec<ExchangeStreamIdentity>,
    task: Arc<Owner>,
    ranges: Mutex<HashMap<(usize, u64), u64>>,
}
impl UnitFixture {
    fn new(schema: ChunkSchemaRef, senders: usize) -> Self {
        Self::with_factory(
            schema,
            senders,
            crate::runtime::task::exchange::test_receiver_creation_factory(),
        )
    }
    fn with_factory(
        schema: ChunkSchemaRef,
        senders: usize,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) -> Self {
        let (registry, key) = Self::register_queue(schema, senders, factory);
        Self::bind_registered(registry, key, senders)
    }
    fn register_queue(
        schema: ChunkSchemaRef,
        senders: usize,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) -> (Arc<ExecutionExchangeRegistry>, ExchangeKey) {
        let limits = crate::runtime::execution_runtime::ExchangeFlowLimits::try_new(
            32 * 1024 * 1024,
            std::time::Duration::from_secs(30),
            std::num::NonZeroUsize::new(
                novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES,
            )
            .expect("unit bound"),
        )
        .unwrap();
        let registry = Arc::new(ExecutionExchangeRegistry::with_flow_limits(limits));
        let key = ExchangeKey {
            task_key_hi: 88001,
            task_key_lo: 88002,
            node_id: 3,
        };
        registry
            .try_register_expected_chunk_schema_with_binding(
                key,
                senders,
                (schema).clone(),
                schema,
                super::ExchangeColumnBinding::Positional,
                factory,
            )
            .unwrap();
        (registry, key)
    }
    fn bind_registered(
        registry: Arc<ExecutionExchangeRegistry>,
        key: ExchangeKey,
        senders: usize,
    ) -> Self {
        let task = Owner::new_measured();
        let streams = Self::streams_for(key, senders, task.identity());
        registry
            .bind_unit_receiver(
                key,
                streams.clone(),
                Arc::new(RuntimeErrorState::for_task(Arc::new(
                    task.view(TaskFailurePhase::Execution),
                ))),
                novarocks_execution_types::result_support::RPC_GRPC_DECODED_MESSAGE_MAX_BYTES
                    as u64,
                None,
            )
            .unwrap();
        Self {
            registry,
            key,
            streams,
            task,
            ranges: Mutex::default(),
        }
    }
    fn streams_for(
        key: ExchangeKey,
        senders: usize,
        destination: TaskIdentity,
    ) -> Vec<ExchangeStreamIdentity> {
        (0..senders)
            .map(|ordinal| {
                let source = TaskIdentity::new(
                    destination.query_execution_id(),
                    StageId::new(2).unwrap(),
                    TaskId::new(ordinal as u32 + 1).unwrap(),
                    destination.worker_process_id(),
                );
                ExchangeStreamIdentity::try_new(
                    ExchangeSource::new(
                        source,
                        UniqueId::new(88003, ordinal as i64 + 1),
                        ordinal as u32,
                    ),
                    destination,
                    UniqueId::new(key.task_key_hi, key.task_key_lo),
                    FragmentNodeId::new(key.node_id),
                )
                .unwrap()
            })
            .collect()
    }
    fn frame(
        &self,
        sender: usize,
        sequence: u64,
        payload: Vec<u8>,
        end: bool,
    ) -> ExchangeUnitReceiverFrame {
        let mut ranges = self.ranges.lock().unwrap();
        let start_offset = (1..sequence)
            .filter_map(|seq| ranges.get(&(sender, seq)))
            .sum();
        ranges.insert((sender, sequence), payload.len() as u64);
        ExchangeUnitReceiverFrame::test_single_unit(
            self.streams[sender],
            self.streams.len() as u32,
            sequence,
            start_offset,
            Bytes::from(payload),
            end,
        )
    }
    fn end(&self, sender: usize, sequence: u64) -> ExchangeDemandEntry {
        let ranges = self.ranges.lock().unwrap();
        let offset = (1..sequence)
            .filter_map(|seq| ranges.get(&(sender, seq)))
            .sum();
        ExchangeDemandEntry::test_end(self.streams[sender], sequence, offset)
    }
    fn announce(
        &self,
        frame: &ExchangeUnitReceiverFrame,
    ) -> Result<ExchangeStreamFacts, ExchangeFailure> {
        let range = frame.units[0].range;
        self.registry
            .register_unit_demand(
                self.key,
                ExchangeDemandEntry::test_backlog(
                    frame.stream,
                    range.sequence.get(),
                    range.start_offset,
                    range.wire_bytes,
                ),
            )
            .map(|observation| observation.facts)
    }
    fn register(&self, frame: &ExchangeUnitReceiverFrame) {
        self.announce(frame).unwrap();
    }
    fn send_end(&self, entry: ExchangeDemandEntry) -> ExchangeStreamFacts {
        self.registry
            .register_unit_demand(self.key, entry)
            .unwrap()
            .facts
    }
    fn receive(
        &self,
        frame: ExchangeUnitReceiverFrame,
    ) -> Result<crate::runtime::task::io::exchange_unit::ExchangeUnitReceipt, super::ExchangeFailure>
    {
        self.registry.receive_unit(self.key, frame)
    }
    fn receiver_pin(&self) -> super::ExchangeReceiverPin {
        self.registry
            .get_receiver_pin(self.key, self.streams.len())
            .unwrap()
    }
    fn slots(&self) -> crate::runtime::exchange_slots::ExchangeSlotInstance {
        self.registry.receivers.lock().unwrap()[&self.key]
            .unit_owner()
            .unwrap()
            .slots
    }
}

impl Drop for UnitFixture {
    fn drop(&mut self) {
        self.registry.remove_exchange_key(self.key);
    }
}

const EXCHANGE_TEST_SLOT_IDS: [SlotId; 4] = [
    SlotId::new(33),
    SlotId::new(34),
    SlotId::new(31),
    SlotId::new(32),
];

fn exchange_test_chunk(last_name: &str) -> Chunk {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Int32, true),
        Field::new("v2", DataType::Int32, true),
        Field::new("k1", DataType::Int32, true),
        Field::new(last_name, DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![Some(1)])),
        Arc::new(Int32Array::from(vec![Some(2)])),
        Arc::new(Int32Array::from(vec![Some(3)])),
        Arc::new(StringArray::from(vec![Some("x")])),
    ];
    let batch = RecordBatch::try_new(schema, columns).expect("record batch");
    {
        let batch = batch;
        let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
            batch.schema().as_ref(),
            &EXCHANGE_TEST_SLOT_IDS,
        )
        .expect("chunk schema");
        Chunk::new_with_chunk_schema(batch, chunk_schema)
    }
}

fn exchange_test_chunk_without_metadata(last_name: &str) -> Chunk {
    let chunk = exchange_test_chunk(last_name);
    let schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Int32, true),
        Field::new("v2", DataType::Int32, true),
        Field::new("k1", DataType::Int32, true),
        Field::new(last_name, DataType::Utf8, true),
    ]));
    let batch =
        RecordBatch::try_new(schema, chunk.record_batch().columns().to_vec()).expect("batch");
    Chunk::try_new_with_chunk_schema(batch, chunk.chunk_schema_ref()).expect("chunk")
}

fn exchange_test_zero_column_chunk(row_count: usize) -> Chunk {
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    let batch = RecordBatch::try_new_with_options(Arc::new(Schema::empty()), vec![], &options)
        .expect("empty batch");
    Chunk::try_new_with_chunk_schema(batch, Arc::new(ChunkSchema::empty())).unwrap()
}

fn decimal128_chunk_with_over_precision_value(value: i128) -> Chunk {
    let wide = Decimal128Array::from(vec![Some(value)])
        .with_precision_and_scale(38, 2)
        .expect("wide decimal");
    let data = wide
        .to_data()
        .into_builder()
        .data_type(DataType::Decimal128(20, 2))
        .build()
        .expect("decimal20 array data");
    let array = make_array(data);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "price",
        DataType::Decimal128(20, 2),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![array]).expect("record batch");
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[SlotId::new(55)],
    )
    .expect("chunk schema");
    Chunk::new_with_chunk_schema(batch, chunk_schema)
}

fn decimal_slot_schema(
    slot_id: SlotId,
    name: &str,
    nullable: bool,
    precision: u8,
    scale: i8,
    unique_id: Option<i32>,
) -> ChunkSlotSchema {
    ChunkSlotSchema::new_with_field(
        slot_id,
        Field::new(name, DataType::Decimal128(precision, scale), nullable),
        None,
        unique_id,
    )
}

fn dictionary_status_chunk(slot_id: SlotId, keys: Vec<Option<i32>>, values: Vec<&str>) -> Chunk {
    let dict = DictionaryArray::<Int32Type>::new(
        Int32Array::from(keys),
        Arc::new(StringArray::from(values)),
    );
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            slot_id,
            Field::new("status", DataType::Utf8, true),
            None,
            None,
        )])
        .expect("chunk schema"),
    );
    Chunk::try_new_with_columns(schema, vec![Arc::new(dict) as ArrayRef]).expect("dictionary chunk")
}

fn logical_status_schema(slot_id: SlotId) -> ChunkSchemaRef {
    Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            slot_id,
            Field::new("status", DataType::Utf8, true),
            None,
            None,
        )])
        .expect("logical status schema"),
    )
}

fn dictionary_chunk_with_type(slot_id: SlotId, data_type: DataType, column: ArrayRef) -> Chunk {
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            slot_id,
            Field::new("bad_dict", data_type, true),
            None,
            None,
        )])
        .expect("chunk schema"),
    );
    Chunk::try_new_with_columns(schema, vec![column]).expect("dictionary chunk")
}

fn logical_utf8_values(array: &ArrayRef) -> Vec<Option<String>> {
    let flat =
        arrow::compute::cast(array.as_ref(), &DataType::Utf8).expect("cast dictionary to utf8");
    let strings = flat
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("utf8 array");
    (0..strings.len())
        .map(|idx| {
            if strings.is_null(idx) {
                None
            } else {
                Some(strings.value(idx).to_string())
            }
        })
        .collect()
}

#[test]
fn encode_chunks_round_trips_dictionary_batches_with_replaced_values() {
    let first = dictionary_status_chunk(
        SlotId::new(71),
        vec![Some(0), Some(1), None, Some(0)],
        vec!["PAID", "NEW"],
    );
    let second = dictionary_status_chunk(
        SlotId::new(71),
        vec![Some(0), Some(1), Some(0), None],
        vec!["CANCELLED", "PAID"],
    );

    let bytes = encode_chunks(&[first, second], true).expect("encode dictionary chunks");
    let decoded = decode_chunks(&bytes).expect("decode dictionary chunks");

    assert_eq!(decoded.len(), 2);
    assert!(matches!(
        decoded[0].columns()[0].data_type(),
        DataType::Dictionary(_, _)
    ));
    assert!(matches!(
        decoded[1].columns()[0].data_type(),
        DataType::Dictionary(_, _)
    ));
    assert_eq!(
        logical_utf8_values(&decoded[0].columns()[0]),
        vec![
            Some("PAID".to_string()),
            Some("NEW".to_string()),
            None,
            Some("PAID".to_string()),
        ]
    );
    assert_eq!(
        logical_utf8_values(&decoded[1].columns()[0]),
        vec![
            Some("CANCELLED".to_string()),
            Some("PAID".to_string()),
            Some("CANCELLED".to_string()),
            None,
        ]
    );
}

#[test]
fn bounded_encode_uses_one_capped_backing_payload() {
    let chunk = exchange_test_chunk("name");
    let expected = encode_chunks(std::slice::from_ref(&chunk), true).expect("encode payload");
    let packet_cap = expected.len() + 1024;
    let encoded = encode_chunks_bounded(&[chunk], true, packet_cap).expect("bounded encode");
    assert!(!encoded.is_empty());
    let (payload, retained_bytes) = encoded.into_parts();

    assert_eq!(payload.as_ref(), expected.as_slice());
    assert!(retained_bytes >= payload.len());
    assert!(retained_bytes <= packet_cap);
}

#[test]
fn bounded_encode_reports_empty_payload() {
    let encoded = encode_chunks_bounded(&[], true, 0).expect("empty bounded encode");

    assert!(encoded.is_empty());
    assert_eq!(encoded.retained_bytes(), 0);
}

#[test]
fn bounded_encode_fails_while_crossing_packet_cap() {
    let error = encode_chunks_bounded(&[exchange_test_chunk("name")], true, 32)
        .expect_err("Arrow payload must exceed the bounded packet cap");

    assert!(error.to_string().contains("exceeds packet cap"), "{error}");
}

#[test]
fn bounded_writer_grows_from_spare_capacity_without_unbounded_extend() {
    let mut writer = BoundedPayloadWriter::try_new(10, 8).expect("bounded writer");
    writer.write_all(&[1; 4]).expect("initial write");
    assert_eq!(writer.buffer.len(), 4);
    assert_eq!(writer.buffer.capacity(), 8);

    writer.write_all(&[2; 6]).expect("bounded growth");
    assert_eq!(writer.buffer.len(), 10);
    assert_eq!(writer.buffer.capacity(), 10);
}

#[test]
fn bounded_writer_rejects_over_cap_without_mutating_buffer() {
    let mut writer = BoundedPayloadWriter::try_new(10, 8).expect("bounded writer");
    writer.write_all(&[1; 4]).expect("initial write");
    let before_len = writer.buffer.len();
    let before_capacity = writer.buffer.capacity();

    let error = writer
        .write_all(&[2; 7])
        .expect_err("write beyond cap must fail");
    assert!(error.to_string().contains("exceeds packet cap"));
    assert_eq!(writer.buffer.len(), before_len);
    assert_eq!(writer.buffer.capacity(), before_capacity);
}

#[test]
fn root_ipc_source_annotations_cannot_change_frozen_nested_domains() {
    use arrow::array::new_null_array;
    use novarocks_scalar_types::NR_LOGICAL_TYPE_KEY;
    use novarocks_scalar_types::arrow_logical_type::LogicalType;
    fn marked(field: Field, marker: Option<&str>) -> Field {
        match marker {
            Some(value) => {
                field.with_metadata(HashMap::from([(NR_LOGICAL_TYPE_KEY.into(), value.into())]))
            }
            None => field,
        }
    }
    fn nested(kind: usize, marker: Option<&str>) -> Field {
        let leaf = || Arc::new(marked(Field::new("value", DataType::Binary, true), marker));
        let data_type = match kind {
            0 => DataType::Struct(vec![leaf()].into()),
            1 => DataType::List(leaf()),
            4 => DataType::LargeList(leaf()),
            2 | 3 => {
                let value = if kind == 2 {
                    leaf()
                } else {
                    Arc::new(Field::new("value", DataType::Binary, true))
                };
                let entries = Field::new(
                    "entries",
                    DataType::Struct(
                        vec![Arc::new(Field::new("key", DataType::Int32, false)), value].into(),
                    ),
                    false,
                );
                DataType::Map(
                    Arc::new(if kind == 3 {
                        marked(entries, marker)
                    } else {
                        entries
                    }),
                    false,
                )
            }
            _ => unreachable!(),
        };
        Field::new("root", data_type, true)
    }
    for kind in 0..5 {
        let declared = nested(
            kind,
            if kind == 3 {
                None
            } else {
                Some(LogicalType::Percentile.metadata_value())
            },
        );
        use novarocks_scalar_types::{
            TypedValueBinding, ValueField, ValueKind, ValueLayout, ValueLogicalType, ValueTypeRef,
            ValueTypeStorageLifetime,
        };
        let storage = ValueTypeStorageLifetime::pure();
        let leaf = ValueTypeRef::try_new(
            if kind == 3 {
                ValueKind::Binary
            } else {
                ValueKind::Nominal(ValueLogicalType::Percentile)
            },
            true,
            storage.clone(),
        )
        .unwrap();
        let root = match kind {
            0 => ValueKind::Struct(
                vec![ValueField::new("value", leaf, storage.clone())].into_boxed_slice(),
            ),
            1 | 4 => ValueKind::List(leaf),
            2 | 3 => ValueKind::Map {
                key: ValueTypeRef::try_new(
                    ValueKind::Scalar(DataType::Int32),
                    false,
                    storage.clone(),
                )
                .unwrap(),
                value: leaf,
            },
            _ => unreachable!(),
        };
        let value = ValueTypeRef::try_new(root, true, storage.clone()).unwrap();
        let layout = ValueLayout::try_new(declared.data_type(), storage.clone()).unwrap();
        let field = Arc::new(Field::new("root", layout.data_type().clone(), true));
        let binding = TypedValueBinding::try_new(value, layout).unwrap();
        let slot =
            ChunkSlotSchema::try_new_typed(SlotId::new(74), field, binding, None, storage.clone())
                .unwrap();
        let expected = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage).unwrap());
        for marker in [
            Some("object"),
            Some("unknown-domain"),
            None,
            Some("percentile"),
        ] {
            let source = nested(kind, marker);
            let batch = RecordBatch::try_new(
                Arc::new(Schema::new(vec![source.clone()])),
                vec![new_null_array(source.data_type(), 1)],
            )
            .unwrap();
            let mut arrow = Vec::new();
            let mut writer =
                arrow::ipc::writer::StreamWriter::try_new(&mut arrow, batch.schema().as_ref())
                    .unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
            drop(writer);
            let bytes = encode_exchange_payload_envelope(
                &arrow,
                Some(&ExchangeWireMeta {
                    slot_ids_by_index: vec![SlotId::new(73)],
                }),
            )
            .expect("exchange envelope fixture");
            let decoded = decode_root_result_chunks(&bytes, &expected).unwrap();
            assert_eq!(decoded[0].len(), 1);
            assert_eq!(
                decoded[0].columns()[0].data_type(),
                expected.slots()[0].data_type()
            );
            assert_eq!(decoded[0].chunk_schema().slot_ids(), &[SlotId::new(74)]);
            assert_eq!(
                decoded[0].chunk_schema().slots()[0].typed_binding(),
                expected.slots()[0].typed_binding()
            );
        }
    }
}

#[test]
fn m07_root_ipc_preserves_large_string_dictionary_without_changing_exchange_admission() {
    use arrow::array::{DictionaryArray, Int32Array, LargeStringArray};
    use arrow::datatypes::Int32Type;
    let array = Arc::new(
        DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![Some(1), None, Some(0)]),
            Arc::new(LargeStringArray::from(vec!["{}", "[]"])),
        )
        .unwrap(),
    ) as ArrayRef;
    let field = Field::new("wire", array.data_type().clone(), true);
    let chunk = Chunk::try_new_with_columns(
        Arc::new(
            crate::exec::chunk::ChunkSchema::try_new(vec![
                crate::exec::chunk::ChunkSlotSchema::new_with_field(
                    SlotId::new(72),
                    field,
                    None,
                    None,
                ),
            ])
            .unwrap(),
        ),
        vec![array],
    )
    .unwrap();
    let bytes = encode_chunks(&[chunk], true).unwrap();
    let expected = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(73),
            Field::new("status", DataType::LargeUtf8, true),
            None,
            None,
        )])
        .unwrap(),
    );
    let decoded = decode_root_result_chunks(&bytes, &plain_declaration(&expected)).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].len(), 3);
    assert_eq!(decoded[0].chunk_schema().slot_ids(), &[SlotId::new(73)]);
    assert_eq!(
        decoded[0].columns()[0].data_type(),
        &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::LargeUtf8))
    );
    assert_eq!(
        decoded[0].record_batch().schema().field(0).data_type(),
        decoded[0].columns()[0].data_type()
    );
    let key = ExchangeKey {
        task_key_hi: 1703,
        task_key_lo: 1704,
        node_id: 78,
    };
    register_expected_chunk_schema(
        key,
        1,
        (logical_status_schema(SlotId::new(72))).clone(),
        logical_status_schema(SlotId::new(72)),
    )
    .unwrap();
    let error = decode_chunks_for_sender(key, 9, 1, &bytes).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("recipe digest or version differs"),
        "{error}"
    );
}

#[test]
fn decode_chunks_for_sender_preserves_dictionary_carrier_with_logical_expected_schema() {
    let key = ExchangeKey {
        task_key_hi: 1701,
        task_key_lo: 1702,
        node_id: 77,
    };
    let chunk = dictionary_status_chunk(
        SlotId::new(72),
        vec![Some(0), Some(1), Some(0)],
        vec!["SHIPPED", "PAID"],
    );
    register_expected_chunk_schema(
        key,
        1,
        (logical_status_schema(SlotId::new(72))).clone(),
        logical_status_schema(SlotId::new(72)),
    )
    .expect("register schema");

    let payload = online_unit(&[chunk], true).expect("encode dictionary payload");
    let decoded = decode_chunks_for_sender(key, 9, 1, &payload).expect("decode sender payload");

    assert_eq!(decoded.len(), 1);
    assert!(matches!(
        decoded[0].columns()[0].data_type(),
        DataType::Dictionary(_, _)
    ));
    assert_eq!(
        logical_utf8_values(&decoded[0].columns()[0]),
        vec![
            Some("SHIPPED".to_string()),
            Some("PAID".to_string()),
            Some("SHIPPED".to_string()),
        ]
    );

    cancel_exchange_key(key);
}

fn assert_value_dictionary_refusal(error: &super::ExchangeFailure) {
    use novarocks_failure_types::FailureProjection;
    use novarocks_value_arrays::{ValueError, ValueViolation};
    assert_eq!(
        error.failure_fact(),
        ValueError::Invariant(ValueViolation::Dictionary).failure_fact()
    );
    let mut cause = Some(error as &dyn std::error::Error);
    while let Some(original) = cause {
        if let Some(value) = original.downcast_ref::<ValueError>() {
            assert!(matches!(
                value,
                ValueError::Invariant(ValueViolation::Dictionary)
            ));
            return;
        }
        cause = original.source();
    }
    panic!("exchange refusal lost its original value error");
}

#[test]
fn encode_chunks_rejects_dictionary_with_non_int32_key() {
    let dict = arrow::array::DictionaryArray::<arrow::datatypes::Int8Type>::new(
        arrow::array::Int8Array::from(vec![Some(0_i8), Some(1_i8)]),
        Arc::new(StringArray::from(vec!["PAID", "NEW"])),
    );
    let data_type = dict.data_type().clone();
    let chunk = dictionary_chunk_with_type(SlotId::new(73), data_type, Arc::new(dict) as ArrayRef);

    let err = encode_chunks(&[chunk], true).expect_err("unsupported key type");

    assert_value_dictionary_refusal(&err);
}

#[test]
fn encode_chunks_rejects_dictionary_with_non_string_values() {
    let dict = DictionaryArray::<Int32Type>::new(
        Int32Array::from(vec![Some(0), Some(1)]),
        Arc::new(Int32Array::from(vec![10, 20])),
    );
    let data_type = dict.data_type().clone();
    let chunk = dictionary_chunk_with_type(SlotId::new(74), data_type, Arc::new(dict) as ArrayRef);

    let err = encode_chunks(&[chunk], true).expect_err("unsupported value type");

    assert_value_dictionary_refusal(&err);
}

#[test]
fn encode_chunks_normalizes_field_name_only_schema_differences() {
    let chunks = vec![exchange_test_chunk("_cse_0"), exchange_test_chunk("_cse_2")];
    let bytes = encode_chunks(&chunks, true).expect("encode");
    let decoded = decode_chunks(&bytes).expect("decode");

    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].schema(), decoded[1].schema());
    assert_eq!(decoded[0].schema().field(3).name(), "_cse_0");
}

#[test]
fn encode_chunks_round_trip_zero_column_row_count() {
    let chunk = exchange_test_zero_column_chunk(1);
    let bytes = encode_chunks(&[chunk], true).expect("encode");
    let decoded = decode_chunks(&bytes).expect("decode");

    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].len(), 1);
    assert_eq!(decoded[0].record_batch().num_columns(), 0);
}

#[test]
fn encode_chunks_normalizes_runtime_nullable_widening() {
    let key = ExchangeKey {
        task_key_hi: 299,
        task_key_lo: 300,
        node_id: 27,
    };
    let expected_chunk_schema = exchange_test_chunk("_cse_0").chunk_schema_ref();
    register_expected_chunk_schema(
        key,
        1,
        (expected_chunk_schema).clone(),
        expected_chunk_schema,
    )
    .expect("register schema");

    let strict = exchange_test_chunk("_cse_0");
    let schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Int32, true),
        Field::new("v2", DataType::Int32, true),
        Field::new("k1", DataType::Int32, true),
        Field::new("_cse_0", DataType::Utf8, true),
    ]));
    let widened =
        RecordBatch::try_new(schema, strict.record_batch().columns().to_vec()).expect("batch");
    let widened_chunk_schema = Arc::new(
        crate::exec::chunk::ChunkSchema::try_new(
            widened
                .schema()
                .fields()
                .iter()
                .zip(strict.chunk_schema().slots().iter())
                .map(|(field, slot)| slot.with_field(field.as_ref().clone()))
                .collect::<Result<Vec<_>, _>>()
                .expect("slot schemas"),
        )
        .expect("chunk schema"),
    );
    let widened = Chunk::try_new_with_chunk_schema(widened, widened_chunk_schema).expect("chunk");

    let prepared = plain_declaration(strict.chunk_schema());
    for source in [strict, widened] {
        let bytes = online_unit_as(&source, &prepared);
        let decoded =
            decode_chunks_for_sender(key, 3, 1, &bytes).expect("decode independent widened unit");
        assert_eq!(decoded.len(), 1);
        assert_eq!(decoded[0].len(), 1);
        for (ordinal, value) in [(0, 1), (1, 2), (2, 3)] {
            assert_eq!(
                decoded[0].columns()[ordinal]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap()
                    .value(0),
                value
            );
        }
        assert_eq!(
            decoded[0].columns()[3]
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "x"
        );
    }

    cancel_exchange_key(key);
}

#[test]
fn encode_chunks_preserves_decimal128_values_exceeding_declared_precision() {
    // Descriptor-authoritative exchange (pillar P3): the sender writes its
    // OWN type verbatim — it no longer widens decimal precision to 38. The
    // i128 payload is preserved regardless of the precision tag. With no
    // registered receiver descriptor (`decode_chunks`), the decoded type is
    // the sender's wire type; a registered descriptor must match exactly.
    let value = 100_000_000_000_000_000_000_i128;
    let chunk = decimal128_chunk_with_over_precision_value(value);

    let bytes = encode_chunks(&[chunk], true).expect("encode");
    let decoded = decode_chunks(&bytes).expect("decode");

    assert_eq!(decoded.len(), 1);
    let array = decoded[0]
        .record_batch()
        .column(0)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .expect("decimal128 array");
    assert_eq!(array.data_type(), &DataType::Decimal128(20, 2));
    assert!(!array.is_null(0));
    assert_eq!(array.value(0), value);
}

#[test]
fn decode_root_result_chunks_rejects_decimal_precision_drift() {
    let value = 100_000_000_000_000_000_000_i128;
    let chunk = decimal128_chunk_with_over_precision_value(value);
    let payload = encode_chunks(&[chunk], true).expect("encode");
    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![decimal_slot_schema(
            SlotId::new(55),
            "price",
            true,
            38,
            2,
            None,
        )])
        .expect("expected chunk schema"),
    );

    let err = decode_root_result_chunks(&payload, &plain_declaration(&expected_schema))
        .expect_err("root result decode must reject decimal precision drift");

    assert!(err.to_string().contains("frozen value layout"), "err={err}");
    assert!(err.to_string().contains("column 0"), "err={err}");
    assert!(err.to_string().contains("Decimal128(38, 2)"), "err={err}");
    assert!(err.to_string().contains("Decimal128(20, 2)"), "err={err}");
}

#[test]
fn decode_chunks_for_sender_rejects_decimal_precision_drift() {
    let key = ExchangeKey {
        task_key_hi: 601,
        task_key_lo: 602,
        node_id: 33,
    };
    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![decimal_slot_schema(
            SlotId::new(55),
            "price",
            true,
            38,
            2,
            None,
        )])
        .expect("expected chunk schema"),
    );
    register_expected_chunk_schema(key, 1, (expected_schema).clone(), expected_schema)
        .expect("register expected schema");

    let chunk = decimal128_chunk_with_over_precision_value(1234_i128);
    let payload = online_unit(&[chunk], true).expect("encode drifted decimal chunk");

    let err = decode_chunks_for_sender(key, 3, 1, &payload)
        .expect_err("exchange decode must reject decimal precision drift");

    assert!(
        err.to_string().contains("recipe digest or version differs"),
        "err={err}"
    );
    cancel_exchange_key(key);
}

#[test]
fn decode_root_result_chunks_rejects_utf8_binary_type_drift() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        true,
    )]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![Some("abc")])) as ArrayRef],
    )
    .expect("record batch");
    let chunk_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(56)])
            .expect("chunk schema");
    let payload =
        encode_chunks(&[Chunk::new_with_chunk_schema(batch, chunk_schema)], true).expect("encode");
    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(56),
            Field::new("payload", DataType::Binary, true),
            None,
            None,
        )])
        .expect("expected chunk schema"),
    );

    let err = decode_root_result_chunks(&payload, &plain_declaration(&expected_schema))
        .expect_err("root result decode must reject Utf8/Binary drift");

    assert!(err.to_string().contains("frozen value layout"), "err={err}");
    assert!(err.to_string().contains("column 0"), "err={err}");
    assert!(err.to_string().contains("Binary"), "err={err}");
    assert!(err.to_string().contains("Utf8"), "err={err}");
}

#[test]
fn decode_root_result_chunks_preserves_exact_decimal_descriptor_type() {
    let value = 1234_i128;
    let schema = Arc::new(Schema::new(vec![Field::new(
        "price",
        DataType::Decimal128(38, 2),
        true,
    )]));
    let array = Decimal128Array::from(vec![Some(value)])
        .with_precision_and_scale(38, 2)
        .expect("decimal array");
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(array) as ArrayRef]).expect("record batch");
    let chunk_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(55)])
            .expect("chunk schema");
    let payload =
        encode_chunks(&[Chunk::new_with_chunk_schema(batch, chunk_schema)], true).expect("encode");
    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![decimal_slot_schema(
            SlotId::new(55),
            "price",
            true,
            38,
            2,
            None,
        )])
        .expect("expected chunk schema"),
    );

    let decoded = decode_root_result_chunks(&payload, &plain_declaration(&expected_schema))
        .expect("decode root");

    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].record_batch().schema().field(0).data_type(),
        &DataType::Decimal128(38, 2)
    );
    assert_eq!(
        decoded[0].chunk_schema().slots()[0].slot_id(),
        SlotId::new(55)
    );
}

#[test]
fn decode_root_result_chunks_uses_expected_schema_positionally() {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("file", DataType::Utf8, false),
            Field::new("row_id", DataType::Int64, false),
            Field::new("value", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec!["a.parquet"])) as ArrayRef,
            Arc::new(Int64Array::from(vec![42])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("x")])) as ArrayRef,
        ],
    )
    .expect("record batch");
    let wire_schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[SlotId::new(3), SlotId::new(1), SlotId::new(2)],
    )
    .expect("wire chunk schema");
    let payload = encode_chunks(&[Chunk::new_with_chunk_schema(batch, wire_schema)], true)
        .expect("encode root result");
    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![
            ChunkSlotSchema::new_with_field(
                SlotId::new(1),
                Field::new("file", DataType::Utf8, false),
                None,
                None,
            ),
            ChunkSlotSchema::new_with_field(
                SlotId::new(2),
                Field::new("row_id", DataType::Int64, false),
                None,
                None,
            ),
            ChunkSlotSchema::new_with_field(
                SlotId::new(3),
                Field::new("value", DataType::Utf8, true),
                None,
                None,
            ),
        ])
        .expect("expected root schema"),
    );

    let decoded = decode_root_result_chunks(&payload, &plain_declaration(&expected_schema))
        .expect("decode root");

    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].chunk_schema().slot_ids(),
        &[SlotId::new(1), SlotId::new(2), SlotId::new(3)]
    );
    assert_eq!(decoded[0].record_batch().schema().field(0).name(), "file");
    assert_eq!(decoded[0].record_batch().schema().field(1).name(), "row_id");
    assert_eq!(decoded[0].record_batch().schema().field(2).name(), "value");
}

#[test]
fn exchange_publication_retains_descriptor_metadata_ownership() {
    use crate::exec::chunk::{RootArrayStorageLimits, borrowed_root_chunk_storage};
    use novarocks_local_program::arrow_metadata_owner::{
        ArrowMetadataOwner, FieldMetadataOrigins, MetadataOwnerLimits,
    };
    let owner = ArrowMetadataOwner::try_new(
        Vec::new(),
        MetadataOwnerLimits {
            entries: 0,
            construction_bytes: 0,
        },
    )
    .unwrap()
    .into_field("value".into(), DataType::Int64, false);
    let expected = Arc::new(
        ChunkSchema::try_new(vec![
            ChunkSlotSchema::try_new_with_metadata_origins(
                SlotId::new(73),
                Arc::clone(owner.field()),
                FieldMetadataOrigins::try_new(vec![owner], 1).unwrap(),
                None,
                None,
            )
            .unwrap(),
        ])
        .unwrap(),
    );
    let source = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "wire_value",
            DataType::Int64,
            false,
        )])),
        vec![Arc::new(Int64Array::from(vec![42])) as ArrayRef],
    )
    .unwrap();
    let unknown =
        ChunkSchema::try_ref_from_schema_and_slot_ids(source.schema().as_ref(), &[SlotId::new(5)])
            .unwrap();
    let original = Chunk::new_with_chunk_schema(source, unknown);
    let limits = RootArrayStorageLimits {
        bytes: 96 * 1024 * 1024,
        nodes: 65536,
        depth: 64,
    };
    assert!(borrowed_root_chunk_storage(&original, limits).is_err());
    let payload = online_unit(&[original], true).unwrap();
    let key = ExchangeKey {
        task_key_hi: 91_735,
        task_key_lo: 91_736,
        node_id: 73,
    };
    let expected = plain_declaration(&expected);
    let registry = ExecutionExchangeRegistry::default();
    registry
        .register_expected_chunk_schema(
            key,
            1,
            (Arc::clone(&expected)).clone(),
            Arc::clone(&expected),
            crate::runtime::task::exchange::test_receiver_creation_factory(),
        )
        .unwrap();
    let decoded = registry
        .decode_chunks_for_sender(key, ExchangeSenderIdentity::local(3, 1), &payload)
        .unwrap();
    assert_eq!(decoded[0].chunk_schema().slot_ids(), &[SlotId::new(73)]);
    assert_eq!(
        decoded[0]
            .record_batch()
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        42
    );
    assert!(borrowed_root_chunk_storage(&decoded[0], limits).is_ok());
    assert!(Arc::ptr_eq(
        decoded[0].chunk_schema().slots()[0].field_ref(),
        expected.slots()[0].field_ref()
    ));
}

#[test]
fn decode_root_result_chunks_accepts_nested_map_field_metadata_drift() {
    let source_entries = StructArray::new(
        Fields::from(vec![
            Field::new("key", DataType::Int32, false),
            Field::new("value", DataType::Int32, true),
        ]),
        vec![
            Arc::new(Int32Array::from(vec![Some(1), Some(2)])) as ArrayRef,
            Arc::new(Int32Array::from(vec![Some(10), Some(20)])) as ArrayRef,
        ],
        None,
    );
    let source_entries_field = Arc::new(Field::new(
        "entries",
        source_entries.data_type().clone(),
        false,
    ));
    let map = Arc::new(MapArray::new(
        source_entries_field.clone(),
        OffsetBuffer::new(vec![0, 2].into()),
        source_entries,
        None,
        false,
    )) as ArrayRef;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "m",
            DataType::Map(source_entries_field, false),
            true,
        )])),
        vec![map],
    )
    .expect("record batch");
    let wire_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(5)])
            .expect("wire chunk schema");
    let payload =
        encode_chunks(&[Chunk::new_with_chunk_schema(batch, wire_schema)], true).expect("encode");

    let key_field = Field::new("key", DataType::Int32, false).with_metadata(HashMap::from([(
        "PARQUET:field_id".to_string(),
        "12".to_string(),
    )]));
    let value_field = Field::new("value", DataType::Int32, true).with_metadata(HashMap::from([(
        "PARQUET:field_id".to_string(),
        "13".to_string(),
    )]));
    let target_entries = Arc::new(Field::new(
        "key_value",
        DataType::Struct(Fields::from(vec![key_field, value_field])),
        false,
    ));
    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(5),
            Field::new("m", DataType::Map(target_entries, false), true),
            None,
            None,
        )])
        .expect("expected chunk schema"),
    );

    let decoded = decode_root_result_chunks(&payload, &plain_declaration(&expected_schema))
        .expect("decode map field metadata drift");

    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].chunk_schema().slots()[0].slot_id(),
        SlotId::new(5)
    );
    let decoded_schema = decoded[0].record_batch().schema();
    let DataType::Map(entries, false) = decoded_schema.field(0).data_type() else {
        panic!("expected map");
    };
    let DataType::Struct(fields) = entries.data_type() else {
        panic!("expected entries struct");
    };
    assert!(
        !fields[0].is_nullable(),
        "Map keys retain the frozen non-NULL contract"
    );
    assert_eq!(decoded[0].record_batch().column(0).len(), 1);
}

#[test]
fn decode_root_result_chunks_preserves_zero_column_row_count() {
    let chunk = exchange_test_zero_column_chunk(3);
    let payload = encode_chunks(&[chunk], true).expect("encode");
    let expected_schema = Arc::new(ChunkSchema::empty());

    let decoded = decode_root_result_chunks(&payload, &plain_declaration(&expected_schema))
        .expect("decode root");

    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].len(), 3);
    assert_eq!(decoded[0].record_batch().num_columns(), 0);
}

#[test]
fn encode_chunks_rejects_slot_id_mismatch() {
    let first = exchange_test_chunk("_cse_0");
    let schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Int32, true),
        Field::new("v2", DataType::Int32, true),
        Field::new("k1", DataType::Int32, true),
        Field::new("_cse_2", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int32Array::from(vec![Some(1)])),
        Arc::new(Int32Array::from(vec![Some(2)])),
        Arc::new(Int32Array::from(vec![Some(3)])),
        Arc::new(StringArray::from(vec![Some("x")])),
    ];
    let second = {
        let batch = RecordBatch::try_new(schema, columns).expect("record batch");
        let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
            batch.schema().as_ref(),
            &[
                SlotId::new(33),
                SlotId::new(34),
                SlotId::new(31),
                SlotId::new(99),
            ],
        )
        .expect("chunk schema");
        Chunk::new_with_chunk_schema(batch, chunk_schema)
    };

    let err = encode_chunks(&[first, second], true).expect_err("should reject mismatched slot id");
    assert!(err.to_string().contains("exchange encode schema mismatch"));
}

#[test]
fn decode_chunks_for_sender_uses_slot_id_map_without_field_metadata() {
    let key = ExchangeKey {
        task_key_hi: 99,
        task_key_lo: 100,
        node_id: 7,
    };

    let expected_chunk_schema = exchange_test_chunk("_cse_0").chunk_schema_ref();
    register_expected_chunk_schema(
        key,
        1,
        (expected_chunk_schema).clone(),
        expected_chunk_schema,
    )
    .expect("register schema");

    let first = exchange_test_chunk_without_metadata("_cse_0");
    let first_bytes = online_unit(&[first], true).expect("encode first");
    let first_decoded = decode_chunks_for_sender(key, 3, 1, &first_bytes).expect("decode first");
    assert_eq!(first_decoded.len(), 1);
    assert_eq!(
        first_decoded[0].chunk_schema().slots()[3].slot_id(),
        SlotId::new(32)
    );
    assert_eq!(first_decoded[0].schema().field(3).name(), "_cse_0");

    let second = exchange_test_chunk_without_metadata("_cse_2");
    let second_bytes = online_unit(&[second], false).expect("encode second");
    let second_decoded = decode_chunks_for_sender(key, 3, 1, &second_bytes).expect("decode second");
    assert_eq!(second_decoded.len(), 1);
    assert_eq!(
        second_decoded[0].chunk_schema().slots()[3].slot_id(),
        SlotId::new(32)
    );
    assert_eq!(second_decoded[0].schema().field(3).name(), "_cse_0");

    cancel_exchange_key(key);
}

#[test]
fn decode_chunks_for_sender_rejects_partial_expected_schema_match() {
    let key = ExchangeKey {
        task_key_hi: 1099,
        task_key_lo: 1100,
        node_id: 77,
    };
    let expected_chunk_schema = exchange_test_chunk("_cse_0").chunk_schema_ref();
    register_expected_chunk_schema(
        key,
        1,
        (expected_chunk_schema).clone(),
        expected_chunk_schema,
    )
    .expect("register schema");

    let schema = Arc::new(Schema::new(vec![Field::new("v1", DataType::Int32, true)]));
    let batch = RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vec![Some(1)])) as ArrayRef],
    )
    .expect("record batch");
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[SlotId::new(33)],
    )
    .expect("chunk schema");
    let payload =
        online_unit(&[Chunk::new_with_chunk_schema(batch, chunk_schema)], true).expect("encode");

    let err = decode_chunks_for_sender(key, 3, 1, &payload)
        .expect_err("partial wire schema must not match registered expected schema");
    assert!(
        err.to_string().contains("recipe digest or version differs"),
        "err={err}"
    );

    cancel_exchange_key(key);
}

#[test]
fn decode_chunks_for_sender_accepts_runtime_nullable_widening() {
    let key = ExchangeKey {
        task_key_hi: 199,
        task_key_lo: 200,
        node_id: 17,
    };
    let expected_chunk_schema = exchange_test_chunk("_cse_0").chunk_schema_ref();
    register_expected_chunk_schema(
        key,
        1,
        expected_chunk_schema.clone(),
        expected_chunk_schema.clone(),
    )
    .expect("register schema");

    let strict = exchange_test_chunk_without_metadata("_cse_0");
    let widened_schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Int32, true),
        Field::new("v2", DataType::Int32, true),
        Field::new("k1", DataType::Int32, true),
        Field::new("_cse_0", DataType::Utf8, true),
    ]));
    let widened = RecordBatch::try_new(widened_schema, strict.record_batch().columns().to_vec())
        .expect("batch");
    let widened_chunk_schema = Arc::new(
        crate::exec::chunk::ChunkSchema::try_new(
            widened
                .schema()
                .fields()
                .iter()
                .zip(strict.chunk_schema().slots().iter())
                .map(|(field, slot)| slot.with_field(field.as_ref().clone()))
                .collect::<Result<Vec<_>, _>>()
                .expect("slot schemas"),
        )
        .expect("chunk schema"),
    );
    let widened = Chunk::try_new_with_chunk_schema(widened, widened_chunk_schema).expect("chunk");

    let payload = online_unit_as(&widened, &plain_declaration(&expected_chunk_schema));
    let decoded = decode_chunks_for_sender(key, 3, 1, &payload).expect("decode widened chunk");

    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].len(), widened.len());
    assert_eq!(
        decoded[0].chunk_schema().slots()[3]
            .typed_binding()
            .value_type()
            .nullable(),
        expected_chunk_schema.slots()[3].nullable()
    );

    cancel_exchange_key(key);
}

#[test]
fn decode_chunks_for_sender_rejects_numeric_for_opaque_descriptor() {
    use crate::exec::chunk::{ChunkSchema, ChunkSlotSchema};

    let key = ExchangeKey {
        task_key_hi: 501,
        task_key_lo: 502,
        node_id: 31,
    };

    let wire_schema = Arc::new(Schema::new(vec![Field::new(
        "__opaque_state",
        DataType::Int64,
        true,
    )]));
    let wire_batch = RecordBatch::try_new(
        wire_schema,
        vec![Arc::new(Int64Array::from(vec![Some(7_i64)])) as ArrayRef],
    )
    .expect("wire batch");
    let wire_chunk_schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
        wire_batch.schema().as_ref(),
        &[SlotId::new(41)],
    )
    .expect("wire chunk schema");
    let wire_chunk = Chunk::new_with_chunk_schema(wire_batch, wire_chunk_schema);

    let expected_schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(41),
            Field::new("__opaque_state", DataType::Binary, true),
            None,
            Some(41),
        )])
        .expect("expected chunk schema"),
    );
    register_expected_chunk_schema(key, 1, (expected_schema).clone(), expected_schema)
        .expect("register expected schema");

    let payload = online_unit(&[wire_chunk], true).expect("encode drifted chunk");
    let err = decode_chunks_for_sender(key, 3, 1, &payload)
        .expect_err("numeric payload must not pass as an opaque aggregate state");
    assert!(
        err.to_string().contains("recipe digest or version differs"),
        "err={err}"
    );

    cancel_exchange_key(key);
}

#[test]
fn decode_chunks_for_sender_decodes_with_wire_meta_before_schema_registration() {
    let key = ExchangeKey {
        task_key_hi: 201,
        task_key_lo: 202,
        node_id: 19,
    };
    let payload = online_unit(&[exchange_test_chunk("_cse_0")], true).expect("encode");
    assert!(decode_chunks_for_sender(key, 7, 1, &payload).is_err());
    let expected = plain_declaration(exchange_test_chunk("_cse_0").chunk_schema());
    register_expected_chunk_schema(key, 1, expected.clone(), expected).unwrap();
    let decoded = decode_chunks_for_sender(key, 7, 1, &payload).expect("decode after registration");
    assert_eq!(decoded.len(), 1);
    assert_eq!(
        decoded[0].chunk_schema().slots()[3].slot_id(),
        SlotId::new(32)
    );
    assert_eq!(decoded[0].schema().field(3).name(), "_cse_0");

    cancel_exchange_key(key);
}

#[test]
fn installed_expected_schema_retags_queued_wire_chunks() {
    let source = exchange_test_chunk("_cse_0");
    let expected_slots = [
        SlotId::new(133),
        SlotId::new(134),
        SlotId::new(131),
        SlotId::new(132),
    ];
    let schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
        source.record_batch().schema().as_ref(),
        &expected_slots,
    )
    .unwrap();
    let f = UnitFixture::new(plain_declaration(&schema), 1);
    let frame = f.frame(0, 1, online_unit(&[source], true).unwrap(), false);
    f.register(&frame);
    f.receive(frame).unwrap();
    let Some(ExchangePopResult::Chunk(chunk)) =
        f.receiver_pin().consume_unit_for_fixture(1).unwrap()
    else {
        panic!("expected queued chunk")
    };
    assert_eq!(chunk.chunk_schema().slot_ids(), &expected_slots);
    assert_eq!(f.slots().snapshot().held_units, 0);
}

#[test]
fn installed_expected_schema_preserves_queued_zero_column_row_count() {
    let row_count = 3;
    let chunk = exchange_test_zero_column_chunk(row_count);
    let f = UnitFixture::new(plain_declaration(chunk.chunk_schema()), 1);
    let frame = f.frame(0, 1, online_unit(&[chunk], true).unwrap(), false);
    f.register(&frame);
    f.receive(frame).unwrap();
    let Some(ExchangePopResult::Chunk(chunk)) =
        f.receiver_pin().consume_unit_for_fixture(1).unwrap()
    else {
        panic!("expected queued zero-column chunk")
    };
    assert_eq!(chunk.len(), row_count);
    assert_eq!(chunk.record_batch().num_columns(), 0);
    assert_eq!(f.slots().snapshot().held_units, 0);
}

#[test]
fn eos_completion_counts_unique_sender_instances() {
    let f = UnitFixture::new(plain_declaration(&ChunkSchema::empty()), 2);
    let first = f.end(0, 1);
    assert_eq!(f.send_end(first.clone()).custody_through, 1);
    let snapshot = f.registry.snapshot_receiver_state(f.key).unwrap();
    assert_eq!(snapshot.expected_senders, 2);
    assert_eq!(snapshot.finished_senders, 1);
    assert_eq!(f.send_end(first).custody_through, 1);
    assert_eq!(
        f.registry
            .snapshot_receiver_state(f.key)
            .unwrap()
            .finished_senders,
        1
    );
    f.send_end(f.end(1, 1));
    assert_eq!(
        f.registry
            .snapshot_receiver_state(f.key)
            .unwrap()
            .finished_senders,
        2
    );
}

#[test]
fn rpc_senders_keep_independent_wire_metadata_by_exact_identity() {
    let first = exchange_test_chunk("_cse_0");
    let second_schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
        first.record_batch().schema().as_ref(),
        &[
            SlotId::new(133),
            SlotId::new(134),
            SlotId::new(131),
            SlotId::new(132),
        ],
    )
    .unwrap();
    let second = Chunk::new_with_chunk_schema(first.record_batch().clone(), second_schema);
    let f = UnitFixture::new(plain_declaration(first.chunk_schema()), 2);
    let first_payload = online_unit(&[first], true).unwrap();
    let second_payload = online_unit(&[second], true).unwrap();
    for (sender, payload) in [(0, first_payload), (1, second_payload.clone())] {
        let frame = f.frame(sender, 1, payload, false);
        f.register(&frame);
        f.receive(frame)
            .expect("each exact sender establishes independent wire metadata");
    }
    let changed = f.frame(0, 2, second_payload, false);
    f.register(&changed);
    f.receive(changed)
        .expect("local source slot IDs cannot change the frozen edge recipe");
    assert!(f.task.accepted().is_none());
    assert_eq!(f.slots().facts(f.streams[0]).unwrap().custody_through, 2);
    assert_eq!(f.slots().facts(f.streams[1]).unwrap().custody_through, 1);
}

// Compiled fragments allocate slot ids per fragment. The sender projects
// (b, a) from its own slots [1, 0]; the receiver imports (b', a') into its
// slots [0, 1]. Every wire id exists in the receiver schema with the same
// type, so a slot-id binding silently swaps the two columns.
#[test]
fn positional_receiver_binds_a_reversed_slot_sender_by_wire_position() {
    use super::ExchangeColumnBinding;
    use novarocks_scalar_types::{
        TypedValueBinding, ValueKind, ValueLayout, ValueTypeRef, ValueTypeStorageLifetime,
    };

    let sender_schema = Arc::new(Schema::new(vec![
        Field::new("b", DataType::Int64, false),
        Field::new("a", DataType::Int64, false),
    ]));
    let sender_batch = RecordBatch::try_new(
        Arc::clone(&sender_schema),
        vec![
            Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
        ],
    )
    .expect("sender batch");
    let sender_chunk_schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
        sender_schema.as_ref(),
        &[SlotId::new(1), SlotId::new(0)],
    )
    .expect("sender chunk schema");
    let payload = online_unit(
        &[Chunk::new_with_chunk_schema(
            sender_batch,
            sender_chunk_schema,
        )],
        true,
    )
    .expect("encode sender payload");
    let receiver_schema = Schema::new(vec![
        Field::new("b_import", DataType::Int64, false),
        Field::new("a_import", DataType::Int64, false),
    ]);
    let storage = ValueTypeStorageLifetime::pure();
    let slots = receiver_schema
        .fields()
        .iter()
        .enumerate()
        .map(|(ordinal, field)| {
            let value =
                ValueTypeRef::try_new(ValueKind::Scalar(DataType::Int64), false, storage.clone())
                    .unwrap();
            let binding = TypedValueBinding::try_new(
                value,
                ValueLayout::try_new(&DataType::Int64, storage.clone()).unwrap(),
            )
            .unwrap();
            ChunkSlotSchema::try_new_typed(
                SlotId::new(ordinal as u32),
                Arc::clone(field),
                binding,
                None,
                storage.clone(),
            )
            .unwrap()
        })
        .collect();
    let expected = Arc::new(ChunkSchema::try_new_typed(slots, storage).unwrap());
    let sender = ExchangeSenderIdentity::remote_task(UniqueId::new(1, 1), 0);
    let column = |chunk: &Chunk, slot: u32| -> Vec<i64> {
        chunk
            .column_by_slot_id(SlotId::new(slot))
            .expect("slot column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 column")
            .values()
            .to_vec()
    };
    let registry = Arc::new(ExecutionExchangeRegistry::default());

    let positional = ExchangeKey {
        task_key_hi: 601,
        task_key_lo: 602,
        node_id: 3,
    };
    registry
        .try_register_expected_chunk_schema_with_binding(
            positional,
            1,
            (Arc::clone(&expected)).clone(),
            Arc::clone(&expected),
            ExchangeColumnBinding::Positional,
            crate::runtime::task::exchange::test_receiver_creation_factory(),
        )
        .expect("register positional receiver");
    let decoded = registry
        .decode_chunks_for_sender(positional, sender, &payload)
        .expect("positional decode");
    assert_eq!(decoded.len(), 1);
    assert!(decoded[0].chunk_schema().is_typed());
    assert!(Arc::ptr_eq(&decoded[0].chunk_schema_ref(), &expected));
    assert_eq!(
        decoded[0]
            .chunk_schema()
            .slots()
            .iter()
            .map(|slot| slot.slot_id())
            .collect::<Vec<_>>(),
        vec![SlotId::new(0), SlotId::new(1)]
    );
    assert_eq!(column(&decoded[0], 0), vec![10, 20]);
    assert_eq!(column(&decoded[0], 1), vec![1, 2]);

    // Once the declaration is installed, real Unit admission and handoff
    // retain the same positional retagging as the pure decoder.
    let late = ExchangeKey {
        node_id: 5,
        ..positional
    };
    assert!(
        registry
            .decode_chunks_for_sender(late, sender, &payload)
            .is_err()
    );
    registry
        .try_register_expected_chunk_schema_with_binding(
            late,
            1,
            (Arc::clone(&expected)).clone(),
            Arc::clone(&expected),
            ExchangeColumnBinding::Positional,
            crate::runtime::task::exchange::test_receiver_creation_factory(),
        )
        .expect("late positional registration");
    let unit = UnitFixture::bind_registered(registry.clone(), late, 1);
    let frame = unit.frame(0, 1, payload.clone(), false);
    unit.register(&frame);
    unit.receive(frame).unwrap();
    let receiver_pin = unit.receiver_pin();
    let Some(ExchangePopResult::Chunk(retagged)) = receiver_pin
        .consume_unit_for_fixture(1)
        .expect("pop queued chunk")
    else {
        panic!("expected the queued chunk");
    };
    assert_eq!(column(&retagged, 0), vec![10, 20]);
    assert_eq!(column(&retagged, 1), vec![1, 2]);
    assert!(retagged.chunk_schema().is_typed());
    assert!(Arc::ptr_eq(&retagged.chunk_schema_ref(), &expected));

    // The default registration has the same frozen ordinal contract; local
    // source IDs cannot swap equal-typed columns through another entrypoint.
    let default_key = ExchangeKey {
        node_id: 4,
        ..positional
    };
    registry
        .try_register_expected_chunk_schema(
            default_key,
            1,
            expected.clone(),
            expected.clone(),
            crate::runtime::task::exchange::test_receiver_creation_factory(),
        )
        .unwrap();
    let decoded = registry
        .decode_chunks_for_sender(default_key, sender, &payload)
        .unwrap();
    assert_eq!(column(&decoded[0], 0), vec![10, 20]);
    assert_eq!(column(&decoded[0], 1), vec![1, 2]);
    assert!(
        registry
            .try_register_expected_chunk_schema(
                positional,
                1,
                (expected).clone(),
                expected,
                crate::runtime::task::exchange::test_receiver_creation_factory()
            )
            .unwrap_err()
            .to_string()
            .contains("already registered")
    );
}

fn stream_fixture() -> (UnitFixture, ExchangeUnitReceiverFrame, Chunk) {
    let chunk = exchange_test_chunk("k2");
    let f = UnitFixture::new(plain_declaration(chunk.chunk_schema()), 1);
    let frame = f.frame(
        0,
        1,
        online_unit(std::slice::from_ref(&chunk), true).unwrap(),
        false,
    );
    (f, frame, chunk)
}

#[test]
fn native_exchange_custody_is_irreversible_and_unit_replays_are_idempotent() {
    let (invalid_fixture, frame, _) = stream_fixture();
    let invalid = invalid_fixture.frame(0, 1, vec![0xff], false);
    invalid_fixture.register(&invalid);
    assert_eq!(
        invalid_fixture
            .receive(invalid.clone())
            .unwrap()
            .facts
            .custody_through,
        1
    );
    assert!(invalid_fixture.task.accepted().is_none());
    let error = invalid_fixture
        .receiver_pin()
        .consume_unit_for_fixture(1)
        .err()
        .expect("invalid bytes fail in the consumer")
        .into_execution();
    let accepted = invalid_fixture.task.accepted().unwrap();
    assert!(
        accepted
            .originating_failure()
            .unwrap()
            .same_occurrence(&error)
    );
    assert_eq!(
        invalid_fixture
            .slots()
            .facts(frame.stream)
            .unwrap()
            .custody_through,
        1
    );
    assert_eq!(
        invalid_fixture
            .slots()
            .stream_snapshot(frame.stream)
            .unwrap()
            .handed_off_through,
        0
    );
    assert_eq!(
        invalid_fixture.receive(invalid).unwrap().verdict,
        ExchangeAdmissionVerdict::Idempotent
    );
    assert_eq!(invalid_fixture.slots().snapshot().decoding, 0);
    assert_eq!(
        invalid_fixture.registry.receivers.lock().unwrap()[&invalid_fixture.key]
            .mu
            .lock()
            .unwrap()
            .recv_request_count,
        1,
    );

    let (gap, gap_frame, _) = stream_fixture();
    let ungranted_gap = gap.frame(0, 2, gap_frame.units[0].payload.to_vec(), false);
    assert_eq!(gap.announce(&ungranted_gap).unwrap().credit_end_offset, 0);
    assert!(
        gap.receive(ungranted_gap).is_err(),
        "an ungranted gap cannot create custody"
    );
    assert_eq!(
        gap.slots().facts(gap_frame.stream).unwrap().custody_through,
        0
    );
    let (f, frame, _) = stream_fixture();
    f.register(&frame);
    assert_eq!(
        f.receive(frame.clone()).unwrap().verdict,
        ExchangeAdmissionVerdict::Applied
    );
    assert_eq!(
        f.receive(frame.clone()).unwrap().verdict,
        ExchangeAdmissionVerdict::Idempotent
    );
    let end = f.end(0, 2);
    let ended = f.send_end(end.clone());
    assert_eq!(ended.custody_through, 2);
    assert_eq!(f.send_end(end), ended);
    let after = f.frame(0, 3, frame.units[0].payload.to_vec(), false);
    assert!(
        f.announce(&after).is_err(),
        "data beyond End cannot acquire credit"
    );
    assert!(f.receive(after).is_err());
    let received_requests = f.registry.receivers.lock().unwrap()[&f.key]
        .mu
        .lock()
        .unwrap()
        .recv_request_count;
    assert_eq!(
        received_requests, 1,
        "independent End and replay add no data request"
    );
    assert_eq!(
        f.registry
            .snapshot_receiver_state(f.key)
            .unwrap()
            .queued_units,
        1
    );

    // Granted units may arrive out of order, but neither custody nor the
    // Source queue can skip the missing prefix. This replaces the old wire
    // implementation's blanket gap refusal with the Unit contract.
    let (reordered, first, _) = stream_fixture();
    let second = reordered.frame(0, 2, first.units[0].payload.to_vec(), false);
    reordered.register(&first);
    reordered.register(&second);
    assert_eq!(reordered.receive(second).unwrap().facts.custody_through, 0);
    assert!(
        reordered
            .receiver_pin()
            .consume_unit_for_fixture(1)
            .unwrap()
            .is_none()
    );
    assert!(
        reordered
            .receiver_pin()
            .complete_input_consumption(1)
            .is_err()
    );
    assert_eq!(reordered.receive(first).unwrap().facts.custody_through, 2);
    assert_eq!(
        reordered
            .registry
            .snapshot_receiver_state(reordered.key)
            .unwrap()
            .queued_units,
        2
    );
}

#[test]
fn native_exchange_invalid_schema_retains_its_task_failure_without_handoff() {
    let (f, frame, _) = stream_fixture();
    let incompatible = exchange_test_zero_column_chunk(1);
    let invalid = f.frame(0, 1, online_unit(&[incompatible], true).unwrap(), false);
    f.register(&invalid);
    assert_eq!(f.receive(invalid).unwrap().facts.custody_through, 1);
    let error = f
        .receiver_pin()
        .consume_unit_for_fixture(1)
        .err()
        .expect("incompatible payload fails in the consumer")
        .into_execution();
    assert!(
        f.task
            .accepted()
            .unwrap()
            .originating_failure()
            .unwrap()
            .same_occurrence(&error)
    );
    assert_eq!(f.slots().facts(frame.stream).unwrap().custody_through, 1);
    assert_eq!(
        f.slots()
            .stream_snapshot(frame.stream)
            .unwrap()
            .handed_off_through,
        0
    );
    assert_eq!(
        f.registry
            .snapshot_receiver_state(f.key)
            .unwrap()
            .queued_units,
        0
    );
}

#[test]
fn exchange_consumed_requires_source_exhaustion_and_retains_final_data_end_sequence() {
    use super::{ExchangeCloseDisposition, SourcedExchangePopResult};
    let (f, mut frame, chunk) = stream_fixture();
    let range = frame.units[0].range;
    frame.terminal_end = Some(crate::runtime::task::io::exchange_unit::ExchangeEnd {
        sequence: range.sequence.checked_next().unwrap(),
        end_offset: range.end_offset().unwrap(),
    });
    let stream = frame.stream;
    f.register(&frame);
    f.receive(frame).unwrap();
    let receiver_pin = f.receiver_pin();
    assert!(receiver_pin.has_output_or_finished(1));
    assert_eq!(
        f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
        ExchangeCloseDisposition::Withdrawn
    );
    assert!(receiver_pin.complete_input_consumption(1).is_err());
    let Some(SourcedExchangePopResult::Chunk(data)) =
        receiver_pin.consume_sourced_unit_for_fixture(1).unwrap()
    else {
        panic!("source data is retained")
    };
    assert_eq!(data.source(), Some(stream.source()));
    assert_eq!(data.len(), chunk.len());
    assert!(matches!(
        receiver_pin.consume_sourced_unit_for_fixture(1).unwrap(),
        Some(SourcedExchangePopResult::Finished(_))
    ));
    assert_eq!(
        f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
        ExchangeCloseDisposition::Withdrawn
    );
    receiver_pin.complete_input_consumption(1).unwrap();
    assert_eq!(
        f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
        ExchangeCloseDisposition::Consumed {
            final_sequence: ExchangeUnitSequence::try_new(2).unwrap()
        }
    );
}

#[test]
fn exchange_empty_end_is_consumed_only_at_input_exhaustion() {
    use super::ExchangeCloseDisposition;
    let (f, _, _) = stream_fixture();
    let frame = f.end(0, 1);
    let stream = frame.stream;
    f.send_end(frame);
    assert_eq!(
        f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
        ExchangeCloseDisposition::Withdrawn
    );
    let pin = f.receiver_pin();
    assert!(matches!(
        pin.consume_unit_for_fixture(1).unwrap(),
        Some(ExchangePopResult::Finished(_))
    ));
    pin.complete_input_consumption(1).unwrap();
    assert_eq!(received_rows(&f), 0);
    assert_eq!(
        f.registry.stream_close_facts(f.key, &[stream]).unwrap()[0].disposition,
        ExchangeCloseDisposition::Consumed {
            final_sequence: ExchangeUnitSequence::FIRST
        }
    );
}

#[test]
fn exchange_concurrent_same_sequence_has_one_admission() {
    let (f, frame, _) = stream_fixture();
    f.register(&frame);
    let barrier = Arc::new(std::sync::Barrier::new(3));
    let handles = (0..2)
        .map(|_| {
            let registry = f.registry.clone();
            let key = f.key;
            let barrier = barrier.clone();
            let frame = frame.clone();
            std::thread::spawn(move || {
                barrier.wait();
                registry.receive_unit(key, frame).unwrap().verdict
            })
        })
        .collect::<Vec<_>>();
    barrier.wait();
    let verdicts = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        verdicts
            .iter()
            .filter(|v| **v == ExchangeAdmissionVerdict::Applied)
            .count(),
        1
    );
    assert_eq!(
        verdicts
            .iter()
            .filter(|v| **v == ExchangeAdmissionVerdict::Idempotent)
            .count(),
        1
    );
    assert_eq!(
        f.registry.receivers.lock().unwrap()[&f.key]
            .mu
            .lock()
            .unwrap()
            .recv_request_count,
        1
    );
    assert_eq!(
        f.registry
            .snapshot_receiver_state(f.key)
            .unwrap()
            .queued_units,
        1
    );
}

// Instrument only the first real Arrow construction after metadata is cached.
// The original creator still owns every allocation, refusal and lifetime.
struct PausedDecoderFactory {
    inner: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    armed: std::sync::atomic::AtomicBool,
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
}
impl crate::exec::pipeline::operator::InputConstructionFactory for PausedDecoderFactory {
    fn retain_decoded_source(
        &self,
        array: ArrayRef,
        storage: novarocks_scalar_types::ValueTypeStorageLifetime,
        work: &dyn crate::exec::pipeline::operator::InputConstructionOwner,
    ) -> Result<ArrayRef, crate::exec::pipeline::operator::ConstructionFailure> {
        self.inner.retain_decoded_source(array, storage, work)
    }

    fn observe_input_work(
        &self,
        units: usize,
    ) -> Result<(), crate::exec::pipeline::operator::ConstructionFailure> {
        self.inner.observe_input_work(units)
    }
    fn begin_typed_construction(
        &self,
        schema: &ChunkSchema,
    ) -> Result<
        Box<dyn crate::exec::pipeline::operator::InputConstructionOwner>,
        crate::exec::pipeline::operator::ConstructionFailure,
    > {
        if self.armed.swap(false, std::sync::atomic::Ordering::AcqRel) {
            self.entered.send(()).unwrap();
            self.release.lock().unwrap().recv().unwrap();
        }
        self.inner.begin_typed_construction(schema)
    }
    fn begin_compiled_layout_construction(
        &self,
        layout: &novarocks_local_program::StaticLayout,
    ) -> Result<
        Box<dyn crate::exec::pipeline::operator::InputConstructionOwner>,
        crate::exec::pipeline::operator::ConstructionFailure,
    > {
        self.inner.begin_compiled_layout_construction(layout)
    }
}
fn paused_decoder_fixture(
    senders: usize,
) -> (
    UnitFixture,
    ExchangeUnitReceiverFrame,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::Sender<()>,
) {
    let (entered, observed) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel();
    let factory = Arc::new(PausedDecoderFactory {
        inner: crate::runtime::task::exchange::test_receiver_creation_factory(),
        armed: std::sync::atomic::AtomicBool::new(false),
        entered,
        release: std::sync::Mutex::new(released),
    });
    let chunk = exchange_test_chunk("k2");
    let f = UnitFixture::with_factory(
        plain_declaration(chunk.chunk_schema()),
        senders,
        factory.clone(),
    );
    let frame = f.frame(0, 1, online_unit(&[chunk], false).unwrap(), false);
    f.register(&frame);
    factory
        .armed
        .store(true, std::sync::atomic::Ordering::Release);
    (f, frame, observed, release)
}
#[test]
fn exchange_one_stream_decoder_does_not_serialize_other_sources() {
    let (f, first, entered, release) = paused_decoder_fixture(2);
    let second = f.frame(1, 1, first.units[0].payload.to_vec(), false);
    f.register(&second);
    f.receive(first).unwrap();
    let receiver = f.receiver_pin();
    let worker = std::thread::spawn(move || receiver.consume_unit_for_fixture(2));
    entered
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("first actual decoder entered");
    assert_eq!(f.slots().snapshot().decoding, 1);
    assert_eq!(f.slots().snapshot().preparing, 0);
    f.receive(second).unwrap();
    let (sent, received) = std::sync::mpsc::channel();
    let second_receiver = f.receiver_pin();
    let other = std::thread::spawn(move || {
        sent.send(second_receiver.consume_unit_for_fixture(2))
            .unwrap()
    });
    let result = received.recv_timeout(std::time::Duration::from_secs(2));
    release.send(()).unwrap();
    assert!(matches!(
        worker.join().unwrap().unwrap(),
        Some(ExchangePopResult::Chunk(_))
    ));
    other.join().unwrap();
    assert!(matches!(
        result
            .expect("another exact stream is consumable while the first decoder is occupied")
            .unwrap(),
        Some(ExchangePopResult::Chunk(_))
    ));
    assert_eq!(
        f.registry
            .snapshot_receiver_state(f.key)
            .unwrap()
            .queued_units,
        0
    );
}

#[test]
fn native_exchange_cancel_observes_the_actual_decoder_after_its_slot_is_released() {
    let (f, frame, entered, release) = paused_decoder_fixture(1);
    f.receive(frame).unwrap();
    let receiver = f.receiver_pin();
    let worker = std::thread::spawn(move || receiver.consume_unit_for_fixture(1));
    entered
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("actual decoder entered");
    let slots = f.slots();
    f.registry.cancel_exchange_key(f.key);
    assert_eq!(slots.snapshot().decoding, 1);
    assert_eq!(slots.snapshot().held_units, 0);
    assert_eq!(
        slots.facts(f.streams[0]).unwrap().receiver_closed,
        Some(super::ExchangeCloseDisposition::Withdrawn)
    );
    release.send(()).unwrap();
    assert!(worker.join().unwrap().is_err());
    assert_eq!(slots.snapshot().decoding, 0);
    assert_eq!(slots.snapshot().held_units, 0);
    assert_eq!(
        received_rows(&f),
        0,
        "a decode cancelled before placement hands over no rows"
    );
    assert!(
        f.task.accepted().is_none(),
        "normal cleanup cannot author a decoder failure"
    );
}

#[test]
fn later_uncredited_unit_keeps_the_custodied_batch_prefix_and_original_failure() {
    let (fixture, first, _) = stream_fixture();
    let second = fixture.frame(0, 2, first.units[0].payload.to_vec(), false);
    fixture.register(&first);
    let mut batch = first.clone();
    batch.units.extend(second.units);
    let task = fixture.task.view(TaskFailurePhase::Execution);
    let measurements = task.execution_measurements().unwrap();
    let failure = fixture.receive(batch).unwrap_err().into_execution();
    assert_eq!(
        measurements.snapshot().internal_network_input_bytes,
        Some(first.units[0].range.wire_bytes)
    );
    assert_eq!(
        fixture.slots().facts(first.stream).unwrap().custody_through,
        1
    );
    assert!(
        fixture
            .task
            .accepted()
            .unwrap()
            .originating_failure()
            .unwrap()
            .same_occurrence(&failure)
    );
    assert_eq!(
        fixture.receive(first).unwrap().verdict,
        ExchangeAdmissionVerdict::Idempotent
    );
    assert_eq!(
        fixture
            .registry
            .snapshot_receiver_state(fixture.key)
            .unwrap()
            .queued_units,
        1
    );
}

#[test]
fn receiver_memory_failure_stops_ingress_and_retains_its_task_origin() {
    use crate::runtime::task::ExecutionFailure;
    use crate::runtime::task::io::exchange_unit::EXCHANGE_ROUTE_FAILURE_STOP;
    use novarocks_execution_types::failure::FailureProjection;
    use novarocks_memory::{
        AttemptMemoryLimit, ExceededMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer,
    };

    let (fixture, first, _) = stream_fixture();
    let manager = LocalMemoryManager::for_worker(4096, 100, 100).unwrap();
    let query = manager.open_query(ExternalRef::new(3, 4), None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let failure = ExecutionFailure::task_memory_limit(
        &scope,
        ExceededMemoryLimit {
            limit_bytes: 100,
            allocated_bytes: 90,
            delta_bytes: 20,
        },
    );
    fixture
        .task
        .view(TaskFailurePhase::Execution)
        .report_failure(failure.clone());

    assert_eq!(
        fixture.announce(&first).unwrap_err().failure_fact(),
        EXCHANGE_ROUTE_FAILURE_STOP
    );
    assert_eq!(
        fixture.receive(first).unwrap_err().failure_fact(),
        EXCHANGE_ROUTE_FAILURE_STOP
    );
    let accepted = fixture.task.accepted().unwrap();
    let original = accepted.originating_failure().unwrap();
    assert!(original.same_occurrence(&failure));
    assert_eq!(original.safe_detail(), failure.safe_detail());
}

#[test]
fn receiver_memory_refusal_stops_the_route_before_task_publication() {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use crate::runtime::task::io::exchange_unit::EXCHANGE_ROUTE_FAILURE_STOP;
    use crate::runtime::task_control::test_support::DeferredOwner;
    use novarocks_execution_types::ExchangeInputOrder;
    use novarocks_execution_types::failure::FailureProjection;
    use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
    use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};

    let chunk = exchange_test_chunk("k2");
    let (registry, key) = UnitFixture::register_queue(
        plain_declaration(chunk.chunk_schema()),
        1,
        crate::runtime::task::exchange::test_receiver_creation_factory(),
    );
    let owner = DeferredOwner::new();
    let identity = owner.identity();
    let execution = identity.query_execution_id();
    let id = execution.query_id();
    let limit = 2 * 1024 * 1024;
    let wire_bytes = 3 * 1024 * 1024;
    let manager = LocalMemoryManager::for_worker(32 * 1024 * 1024, 4096, limit).unwrap();
    let query = manager
        .open_query(ExternalRef::new(id.high() as u64, id.low() as u64), None)
        .unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let scope = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let memory =
        QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
    let streams = UnitFixture::streams_for(key, 1, identity);
    let stream = streams[0];
    registry
        .bind_unit_receiver_with_memory(
            key,
            streams,
            Arc::new(RuntimeErrorState::for_task(Arc::new(
                owner.view(TaskFailurePhase::Execution),
            ))),
            wire_bytes,
            memory,
            ExchangeInputOrder::Unordered,
        )
        .unwrap();

    let grant = registry
        .register_unit_demand(
            key,
            ExchangeDemandEntry::test_backlog(stream, 1, 0, wire_bytes),
        )
        .unwrap();
    assert_eq!(grant.facts.credit_end_offset, wire_bytes);
    assert_eq!(owner.pending_len(), 0);
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, Layout, System};
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(wire_bytes as usize, 64).unwrap();
    let frame = ExchangeUnitReceiverFrame::test_single_unit(
        stream,
        1,
        1,
        0,
        bytes::Bytes::from(vec![0; layout.size()]),
        false,
    );
    // The ordinary kernel target has no global hook. Inject a physical report
    // at delivery, after credit is published, and observe the route stop.
    // SAFETY: the nonempty allocation has exactly one matching release below.
    let block = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    let rejection = registry.receive_unit(key, frame).unwrap_err();
    // SAFETY: the block is live and retains its original layout.
    unsafe { allocator.dealloc(block, layout) };
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(owner.pending_len(), 1);
    assert!(owner.accepted().is_none());
    assert_eq!(rejection.failure_fact(), EXCHANGE_ROUTE_FAILURE_STOP);

    owner.advance_all();
    let accepted = owner.accepted().unwrap();
    let source = accepted.originating_failure().unwrap();
    let detail = source.safe_detail();
    let memory = LocalMemoryLimitFacts::from_failure(source.failure_fact(), detail.as_str())
        .expect("the receiving Task retains the original memory facts");
    assert_eq!(memory.limit_bytes, limit);
    assert!(memory.delta_bytes >= wire_bytes);
    registry.remove_exchange_key(key);
}

#[test]
fn data_batch_replay_keeps_end_and_returns_only_one_row_copy_per_unit() {
    let (fixture, first, chunk) = stream_fixture();
    assert_eq!(received_rows(&fixture), 0);
    let second = fixture.frame(0, 2, first.units[0].payload.to_vec(), true);
    fixture.register(&first);
    fixture.register(&second);
    let mut batch = first;
    batch.units.extend(second.units);
    batch.terminal_end = second.terminal_end;
    let expected_bytes = batch.units.iter().map(|unit| unit.range.wire_bytes).sum();
    let task = fixture.task.view(TaskFailurePhase::Execution);
    let measurements = task.execution_measurements().unwrap();
    assert_eq!(
        measurements.snapshot().internal_network_input_bytes,
        Some(0)
    );
    let first = fixture.receive(batch.clone()).unwrap();
    assert_eq!(first.facts.custody_through, 3);
    let replay = fixture.receive(batch).unwrap();
    assert_eq!(replay.verdict, ExchangeAdmissionVerdict::Idempotent);
    assert_eq!(replay.facts, first.facts);
    assert_eq!(
        received_rows(&fixture),
        0,
        "custody alone does not hand rows to the input"
    );
    assert_eq!(
        measurements.snapshot().internal_network_input_bytes,
        Some(expected_bytes)
    );
    let pin = fixture.receiver_pin();
    for _ in 0..2 {
        assert!(matches!(
            pin.consume_unit_for_fixture(1).unwrap(),
            Some(ExchangePopResult::Chunk(_))
        ));
    }
    let Some(ExchangePopResult::Finished(stats)) = pin.consume_unit_for_fixture(1).unwrap() else {
        panic!("the receiver must finish after both Units");
    };
    assert_eq!(stats.bytes_received, u128::from(expected_bytes));
    assert_eq!(received_rows(&fixture), (2 * chunk.len()) as i64);
    pin.complete_input_consumption(1).unwrap();
}

fn received_rows(fixture: &UnitFixture) -> i64 {
    let control = fixture.task.view(TaskFailurePhase::Execution);
    let (operators, truncated) = control
        .execution_measurements()
        .unwrap()
        .operator_snapshot();
    assert!(!truncated);
    assert_eq!(operators.len(), 1);
    assert_eq!(operators[0].plan_node_id(), fixture.key.node_id);
    assert_eq!(operators[0].operator().as_str(), "remoteSource");
    let counter = &operators[0].counters()[0];
    assert_eq!(counter.name().as_str(), "receivedRows");
    counter.value()
}

#[cfg(novarocks_dev_controls)]
#[test]
fn exchange_progress_stamps_real_credit_and_first_custody_once() {
    use novarocks_observation_markers::{EXCHANGE_CREDIT_ADVANCED, EXCHANGE_UNIT_APPLIED};
    #[derive(Debug, Default)]
    struct Capture(Mutex<Vec<String>>);
    impl super::TestEventObserver for Capture {
        fn is_active(&self) -> bool {
            true
        }
        fn observe(&self, message: &str) {
            self.0.lock().unwrap().push(message.into());
        }
    }
    let chunk = exchange_test_zero_column_chunk(3);
    let (registry, key) = UnitFixture::register_queue(
        plain_declaration(chunk.chunk_schema()),
        1,
        crate::runtime::task::exchange::test_receiver_creation_factory(),
    );
    let observer = Arc::new(Capture::default());
    let origin = std::time::Instant::now();
    registry
        .close_observer(key)
        .unwrap()
        .install_test_observer(origin, observer.clone())
        .unwrap();
    let f = UnitFixture::bind_registered(registry, key, 1);
    let payload = online_unit(&[chunk], true).unwrap();
    let first = f.frame(0, 1, payload.clone(), false);
    let mark = origin.elapsed().as_nanos();
    f.register(&first);
    f.register(&first);
    f.receive(first).unwrap();
    f.receive(f.frame(0, 1, payload, false)).unwrap();
    let events = observer.0.lock().unwrap();
    let mut last = mark;
    for event in [EXCHANGE_CREDIT_ADVANCED, EXCHANGE_UNIT_APPLIED] {
        let mut matches = events.iter().filter(|line| line.contains(event));
        let line = matches.next().expect("slot transition");
        assert!(matches.next().is_none());
        assert!(line.contains("sequence=1 ") && line.contains("sender_ordinal=0 "));
        let at = line
            .split_ascii_whitespace()
            .find_map(|field| field.strip_prefix("at_ns="))
            .unwrap()
            .parse::<u128>()
            .unwrap();
        assert!(at >= last && at <= origin.elapsed().as_nanos());
        last = at;
    }
}
