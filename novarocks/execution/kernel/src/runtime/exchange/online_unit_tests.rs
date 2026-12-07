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
use crate::exec::chunk::typed_fixture;
use crate::runtime::task::exchange::test_receiver_creation_factory;
use arrow::array::{Int64Array, StringViewArray};
use novarocks_failure_types::{FailureClass, FailureProjection};
use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};

struct Control {
    remaining: AtomicUsize,
}
impl Control {
    fn new(remaining: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(remaining),
        }
    }
}
impl KernelEvaluationControl for Control {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        self.remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |remaining| {
                remaining.checked_sub(1)
            })
            .map(|_| ())
            .map_err(|_| KernelFailure::Cancelled)
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("online unit never waits within the synchronous codec")
    }
}

#[test]
fn consumed_unit_observes_driver_cancellation_and_preserves_fixed_values() {
    let slot = SlotId::new(17);
    let chunk = typed_fixture::columns(
        &["fixed"],
        &[slot],
        &[FunctionValueType::new(DataType::Int64, true)],
        vec![Arc::new(Int64Array::from(vec![Some(10), None, Some(20)]))],
        3,
    );
    let factory = test_receiver_creation_factory();
    let schema = chunk.chunk_schema_ref();
    let recipe = prepare_recipe(&schema, &[slot], factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let bytes = encode(&recipe, &chunk, factory.as_ref(), &control).unwrap();
    let wire = RetainedExchangeUnit::copy_from(&bytes, None).unwrap();
    // The received allocation is independent of the original protobuf body.
    assert_eq!(wire.as_slice(), bytes);
    assert_ne!(wire.as_slice().as_ptr(), bytes.as_ptr());
    let bound = recipe.decode_bound_for_test(bytes.len() as u64).unwrap();
    assert!(bound > bytes.len());
    assert!(
        recipe
            .decode_bound_for_test(bytes.len() as u64 + 512)
            .unwrap()
            > bound
    );
    assert!(recipe.decode_bound_for_test(u64::MAX).is_none());
    let policy = novarocks_spi::connector::ENGINE_OUTPUT_POLICY;
    assert!(recipe.can_deliver_as_complete_chunk(bytes.len() as u64, policy));
    assert!(!recipe.can_deliver_as_complete_chunk(u64::MAX, policy));
    let low_byte_target = novarocks_spi::connector::ScanOutputPolicy {
        soft_target_new_column_bytes: 4,
        ..policy
    };
    assert!(!recipe.can_deliver_as_complete_chunk(bytes.len() as u64, low_byte_target));

    let cancelled = decode_retained(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &Control::new(4),
        None,
        DecoderWork::default(),
    )
    .unwrap_err();
    assert_eq!(cancelled.failure_fact().class(), FailureClass::Control);

    let decoded = decode_retained(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &control,
        None,
        DecoderWork::default(),
    )
    .unwrap();
    let column = decoded.chunk.record_batch().column(0);
    let values = column.as_any().downcast_ref::<Int64Array>().unwrap();
    assert_eq!(
        values.iter().collect::<Vec<_>>(),
        [Some(10), None, Some(20)]
    );
}

#[test]
fn fixed_decode_bound_excludes_variable_width_and_keeps_zero_column_rows() {
    let factory = test_receiver_creation_factory();
    let slot = SlotId::new(18);
    let strings = typed_fixture::columns(
        &["variable"],
        &[slot],
        &[FunctionValueType::new(DataType::Utf8View, true)],
        vec![Arc::new(StringViewArray::from(vec![
            Some("an out-of-line exchange value"),
            None,
        ]))],
        2,
    );
    let recipe = prepare_recipe(&strings.chunk_schema_ref(), &[slot], factory.as_ref()).unwrap();
    assert!(recipe.decode_bound_for_test(1_024).is_none());

    let empty = typed_fixture::columns(&[], &[], &[], vec![], 3);
    let schema = empty.chunk_schema_ref();
    let recipe = prepare_recipe(&schema, &[], factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let bytes = encode(&recipe, &empty, factory.as_ref(), &control).unwrap();
    assert!(recipe.decode_bound_for_test(bytes.len() as u64).is_some());
    assert!(!recipe.can_deliver_as_complete_chunk(
        bytes.len() as u64,
        novarocks_spi::connector::ENGINE_OUTPUT_POLICY,
    ));
    let wire = RetainedExchangeUnit::copy_from(&bytes, None).unwrap();
    let decoded = decode_retained(
        &recipe,
        &wire,
        &schema,
        factory.as_ref(),
        &control,
        None,
        DecoderWork::default(),
    )
    .unwrap();
    assert_eq!(decoded.chunk.record_batch().num_columns(), 0);
    assert_eq!(decoded.chunk.record_batch().num_rows(), 3);
}

#[test]
fn offset_encoded_writer_result_uses_its_prepaid_complete_window() {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use arrow::array::{BinaryArray, Int8Array, Int32Array};
    use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
    use novarocks_spi::connector::ENGINE_OUTPUT_POLICY;
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::num::NonZeroU64;

    let slots = [1, 2, 3, 4, 5].map(SlotId::new);
    let chunk = typed_fixture::columns(
        &["kind", "target", "count", "fragment", "auxiliary"],
        &slots,
        &[
            FunctionValueType::new(DataType::Int8, false),
            FunctionValueType::new(DataType::Int32, false),
            FunctionValueType::new(DataType::Int64, true),
            FunctionValueType::new(DataType::Binary, true),
            FunctionValueType::new(DataType::Binary, true),
        ],
        vec![
            Arc::new(Int8Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![0, 0])),
            Arc::new(Int64Array::from(vec![Some(11), None])),
            Arc::new(BinaryArray::from(vec![None, Some(&b"fragment"[..])])),
            Arc::new(BinaryArray::from(vec![Some(&b"theta"[..]), None])),
        ],
        2,
    );
    let schema = chunk.chunk_schema_ref();
    let factory = test_receiver_creation_factory();
    let recipe = prepare_recipe(&schema, &slots, factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let bytes = encode(&recipe, &chunk, factory.as_ref(), &control).unwrap();
    let wire_bytes = bytes.len() as u64;
    let (decode, split) = recipe
        .read_ahead(wire_bytes, ENGINE_OUTPUT_POLICY)
        .expect("the complete output is bounded by the approved layout and wire size");
    assert_eq!(split.stock_bytes().unwrap(), 0);
    assert!(decode > bytes.len());
    assert!(recipe.read_ahead(u64::MAX, ENGINE_OUTPUT_POLICY).is_none());
    assert!(recipe.read_ahead(1 << 20, ENGINE_OUTPUT_POLICY).is_none());

    let limit = 4 << 20;
    let authority =
        Arc::new(MemoryAuthority::new(AuthorityConfig::new(limit * 2, limit, limit)).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(31, 1), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
    let reserve =
        || ExchangeWireFunding::request_with_decode(&binding, wire_bytes, decode, split).unwrap();
    let (first_wire, first_decode) = reserve();
    let (second_wire, second_decode) = reserve();

    for (wire, funding) in [(first_wire, first_decode), (second_wire, second_decode)] {
        let retained = RetainedExchangeUnit::copy_from(&bytes, Some(wire)).unwrap();
        let decoded = decode_retained(
            &recipe,
            &retained,
            &schema,
            factory.as_ref(),
            &control,
            Some(funding),
            DecoderWork::default(),
        )
        .unwrap();
        assert_eq!(decoded.chunk.record_batch(), chunk.record_batch());
        assert!(decoded.split.is_none());
    }
    work.check_work_publication().unwrap();
}

#[test]
fn int64_string_read_ahead_funds_both_representations_and_reuses_sizing_stock() {
    use crate::exec::chunk::ChunkSlotSchema;
    use crate::exec::chunk::output_batch::{OutputBatchBuilder, OutputBatchRows};
    use crate::runtime::query_memory::QueryMemoryBinding;
    use arrow::array::{DictionaryArray, Int32Array, StringArray, builder::StringViewBuilder};
    use arrow::datatypes::Int32Type;
    use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
    use novarocks_spi::connector::{ENGINE_OUTPUT_POLICY, ScanOutputPolicy};
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::num::{NonZeroU32, NonZeroU64};

    let slots = [SlotId::new(1), SlotId::new(2)];
    let types = [
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Utf8View, true),
    ];
    let labels = (0..192)
        .map(|row| format!("long exchange value {row}"))
        .collect::<Vec<_>>();
    let rows = labels.len();
    let chunk = |strings: ArrayRef| {
        let storage = ValueTypeStorageLifetime::pure();
        let columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(0..rows as i64)),
            strings,
        ];
        let typed_slots = ["key", "label"]
            .iter()
            .zip(slots.iter().zip(types.iter().zip(&columns)))
            .map(|(name, (&slot, (declaration, column)))| {
                ChunkSlotSchema::try_new_typed(
                    slot,
                    Arc::new(arrow::datatypes::Field::new(
                        *name,
                        column.data_type().clone(),
                        declaration.nullable(),
                    )),
                    declaration.typed_binding().clone(),
                    None,
                    storage.clone(),
                )
                .unwrap()
            })
            .collect();
        Chunk::try_new_typed_with_columns_owned_observed::<ConstructionFailure, _>(
            Arc::new(
                crate::exec::chunk::ChunkSchema::try_new_typed(typed_slots, storage.clone())
                    .unwrap(),
            ),
            columns,
            rows,
            storage,
            |_| Ok(()),
        )
        .unwrap()
    };
    let plain = chunk(Arc::new(StringViewArray::from_iter_values(
        labels.iter().map(String::as_str),
    )));
    // The ordinary sender preserves a dictionary only when a key repeats.
    // Keep enough distinct keys per window to exercise sizing-table growth.
    let distinct = rows / 2;
    let values = Arc::new(StringArray::from_iter_values(
        labels[..distinct].iter().map(String::as_str),
    ));
    let keys = Int32Array::from_iter_values((0..rows).map(|row| (row % distinct) as i32));
    let dictionary = chunk(Arc::new(
        DictionaryArray::<Int32Type>::try_new(keys, values).unwrap(),
    ));
    let mut multi_buffer = StringViewBuilder::with_capacity(rows);
    for label in &labels {
        let index =
            multi_buffer.append_block(arrow::buffer::Buffer::from_slice_ref(label.as_bytes()));
        multi_buffer
            .try_append_view(index, 0, label.len() as u32)
            .unwrap();
    }
    let multi_buffer = chunk(Arc::new(multi_buffer.finish()));
    let schema = plain.chunk_schema_ref();
    let factory = test_receiver_creation_factory();
    let recipe = prepare_recipe(&schema, &slots, factory.as_ref()).unwrap();
    let control = Control::new(usize::MAX);
    let policy = ScanOutputPolicy {
        max_rows: NonZeroU32::new(64).unwrap(),
        ..ENGINE_OUTPUT_POLICY
    };
    let limit = 4 << 20;
    let authority =
        Arc::new(MemoryAuthority::new(AuthorityConfig::new(limit * 2, limit, limit)).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(limit).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(31, 2), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();

    for (original, preserve_buffers) in [(plain, false), (dictionary, false), (multi_buffer, true)]
    {
        let bytes = if preserve_buffers {
            let retained = factory.begin_input_construction(&original).unwrap();
            let temporary = factory.begin_input_construction(&original).unwrap();
            let mut observer = UnitConstruction {
                schema: temporary.as_ref(),
                constructing_schema: false,
                retained: retained.as_ref(),
                temporary: temporary.as_ref(),
                control: Some(&control),
                ordinary_work: None,
                body_retirement: None,
                #[cfg(novarocks_dev_controls)]
                body_copied_bytes: 0,
            };
            // A legal Unit can come in with multiple buffers even though
            // the production sender normally compacts them before encoding.
            novarocks_arrow_batch_codec::encode_unit(
                &recipe.value,
                original.record_batch(),
                &mut observer,
            )
            .unwrap()
        } else {
            encode(&recipe, &original, factory.as_ref(), &control).unwrap()
        };
        let (decode, split) = recipe.read_ahead(bytes.len() as u64, policy).unwrap();
        // The contiguous slices retain the original payload. Only the sizing
        // table needs separate physical Work on these small flat wrappers.
        assert_eq!(split.peak_bytes, 0);
        assert_ne!(split.sizing_bytes, 0);
        assert!(split.stock_bytes().unwrap() <= split.sizing_bytes);
        let dictionary = matches!(original.columns()[1].data_type(), DataType::Dictionary(..));
        let prefix = &bytes[..bytes
            .len()
            .min(novarocks_arrow_batch_codec::FLAT_VIEW_FUNDING_PREFIX_BYTES)];
        let aligned = recipe.aligned_view_peak(prefix, bytes.len());
        assert_eq!(aligned.is_some(), !dictionary && !preserve_buffers);
        if let Some(aligned) = aligned {
            assert!(
                recipe
                    .aligned_view_peak(&prefix[..24], bytes.len())
                    .is_none()
            );
            let stream = Arc::new(ExchangeStreamFunding::default());
            let (wire, funding) = stream
                .request_unit(&binding, 1, bytes.len() as u64, decode, split)
                .unwrap();
            let retained = RetainedExchangeUnit::copy_from(&bytes, Some(wire)).unwrap();
            let before = work.committed_bytes();
            funding.refinement().unwrap().use_aligned_view(aligned);
            assert!(work.committed_bytes() < before);
            let decoded = decode_retained(
                &recipe,
                &retained,
                &schema,
                factory.as_ref(),
                &control,
                Some(funding),
                DecoderWork::default(),
            )
            .unwrap();
            assert_eq!(decoded.chunk.record_batch(), original.record_batch());
            assert!(decoded.split.is_none());
            retained.release_wire().unwrap();
        }
        let (wire, construction) =
            ExchangeWireFunding::request_with_decode(&binding, bytes.len() as u64, decode, split)
                .unwrap();
        let retained = RetainedExchangeUnit::copy_from(&bytes, Some(wire)).unwrap();
        let decoded = decode_retained(
            &recipe,
            &retained,
            &schema,
            factory.as_ref(),
            &control,
            Some(construction),
            DecoderWork::default(),
        )
        .unwrap();
        assert_eq!(decoded.chunk.record_batch(), original.record_batch());
        if preserve_buffers && cfg!(target_endian = "little") {
            let view = decoded.chunk.columns()[1]
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap();
            assert_eq!(view.data_buffers().len(), 1);
        }
        assert_eq!(decoded.split.is_some(), dictionary);
        let mut input = Some(decoded.chunk);
        let mut continuation = decoded.split;
        let committed_with_wire = work.committed_bytes();
        drop(retained);
        if let Some(funding) = &continuation {
            funding.release_decode_stock();
            assert!(work.committed_bytes() < committed_with_wire);
        }
        let mut acknowledged = 0;
        let mut builder = OutputBatchBuilder::new(policy);
        let mut windows = Vec::new();
        while acknowledged < rows {
            let mut append = || {
                builder.append(
                    &mut input,
                    OutputBatchRows::ContiguousOrFlush(acknowledged..rows),
                    factory.as_ref(),
                    &control,
                )
            };
            let accepted = match &mut continuation {
                Some(funding) => funding.run(append),
                None => append(),
            }
            .unwrap();
            assert_eq!(accepted, 64);
            windows.push(
                builder
                    .flush(factory.as_ref(), &control, Some(&binding))
                    .unwrap()
                    .unwrap(),
            );
            acknowledged += accepted;
        }
        for (window, start) in windows.iter().zip((0..rows).step_by(64)) {
            assert_eq!(
                window.record_batch(),
                &original.record_batch().slice(start, 64)
            );
        }
    }
    work.check_work_publication().unwrap();
}

#[test]
fn dictionary_read_ahead_prices_the_local_destination_field_name() {
    let slots = [SlotId::new(1), SlotId::new(2)];
    let types = [
        FunctionValueType::new(DataType::Int64, false),
        FunctionValueType::new(DataType::Utf8View, true),
    ];
    let declaration = |name: &str| {
        typed_fixture::columns(
            &["key", name],
            &slots,
            &types,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(StringViewArray::from(vec!["value"])),
            ],
            1,
        )
        .chunk_schema_ref()
    };
    let wire = declaration("wire");
    let name = "x".repeat(65_536);
    let local = declaration(&name);
    let factory = test_receiver_creation_factory();
    let baseline = prepare_receiver_recipe(&wire, &wire, factory.as_ref()).unwrap();
    let destination = prepare_receiver_recipe(&wire, &local, factory.as_ref()).unwrap();
    let baseline_peak = baseline.decode_bound_for_test(512).unwrap();
    let destination_peak = destination.decode_bound_for_test(512).unwrap();
    assert!(destination_peak > baseline_peak);
    assert!(destination_peak >= name.len());
}

#[test]
fn paired_wire_funding_refuses_atomically_and_cannot_cross_units() {
    use crate::runtime::query_memory::QueryMemoryBinding;
    use novarocks_memory::{AuthorityConfig, CapacityError, ExternalRef, MemoryAuthority};
    use novarocks_types::identity::{AttemptId, QueryExecutionId, QueryId};
    use std::num::NonZeroU64;

    let mut config = AuthorityConfig::new(65_536, 65_536, 0);
    config.max_accounts = 4;
    config.max_active_owners = 4;
    config.metadata_budget_bytes = 16_384;
    let authority = Arc::new(MemoryAuthority::new(config).unwrap());
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(4_096).unwrap())
        .unwrap();
    let execution = QueryExecutionId::new(QueryId::new(19, 7), AttemptId::new(1).unwrap()).unwrap();
    let binding = QueryMemoryBinding::try_new(execution, authority, work.clone()).unwrap();
    let committed = work.work_committed_bytes();
    let refunded = work.work_refund_revision();

    let refused =
        ExchangeWireFunding::request_with_decode(&binding, 128, 4_096, Default::default());
    assert!(matches!(
        refused,
        Err(ExchangeFundingUnavailable::Refused(
            CapacityError::QueryLimit(_)
        ))
    ));
    assert_eq!(work.work_committed_bytes(), committed);
    assert_eq!(work.work_refund_revision(), refunded);
    assert!(work.work_terminal_failure().is_none());

    let bytes = [0_u8; 128];
    let (first_wire, first_decode) =
        ExchangeWireFunding::request_with_decode(&binding, 128, 512, Default::default()).unwrap();
    let (second_wire, second_decode) =
        ExchangeWireFunding::request_with_decode(&binding, 128, 512, Default::default()).unwrap();
    let first = RetainedExchangeUnit::copy_from(&bytes, Some(first_wire)).unwrap();
    let second = RetainedExchangeUnit::copy_from(&bytes, Some(second_wire)).unwrap();
    assert!(first.accepts_decode_funding(Some(&first_decode)));
    assert!(second.accepts_decode_funding(Some(&second_decode)));
    assert!(!first.accepts_decode_funding(None));
    assert!(!first.accepts_decode_funding(Some(&second_decode)));
    assert!(!second.accepts_decode_funding(Some(&first_decode)));
}
