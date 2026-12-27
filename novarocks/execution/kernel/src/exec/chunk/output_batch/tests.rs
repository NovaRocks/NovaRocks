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
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use crate::{
    exec::{
        chunk::{ChunkSchema, ChunkSlotSchema, typed_fixture},
        pipeline::{
            operator::input_construction::try_runtime_input_construction_factory, pipeline,
        },
    },
    runtime::runtime_state::RuntimeErrorState,
};
use arrow::{
    array::{
        DictionaryArray, Int32Array, Int64Array, ListArray, StringArray, StringViewArray,
        types::Int32Type,
    },
    datatypes::{DataType, Field},
};
use novarocks_functions::{FunctionValueType, KernelFailure};
use novarocks_local_program::SlotId;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::{num::NonZeroU32, time::Duration};

struct Running;

impl KernelEvaluationControl for Running {
    fn checkpoint(&self, _: u32) -> Result<(), KernelFailure> {
        Ok(())
    }

    fn wait(&self, _: Duration) -> Result<(), KernelFailure> {
        panic!("batch construction is synchronous")
    }
}

fn factory() -> Arc<dyn InputConstructionFactory> {
    try_runtime_input_construction_factory(
        pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("output batch test construction"),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap()
}

fn policy(rows: u32, bytes: u64) -> ScanOutputPolicy {
    ScanOutputPolicy {
        max_rows: NonZeroU32::new(rows).unwrap(),
        soft_target_new_column_bytes: bytes,
    }
}

fn int_chunk(values: Vec<Option<i64>>) -> Chunk {
    let rows = values.len();
    typed_fixture::columns(
        &["n"],
        &[SlotId::new(19)],
        &[FunctionValueType::new(DataType::Int64, true)],
        vec![Arc::new(Int64Array::from(values))],
        rows,
    )
}

fn append_all(
    builder: &mut OutputBatchBuilder,
    input: Chunk,
    factory: &dyn InputConstructionFactory,
) {
    let rows = input.len();
    let mut source = Some(input);
    assert_eq!(
        builder
            .append(
                &mut source,
                OutputBatchRows::Contiguous(0..rows),
                factory,
                &Running
            )
            .unwrap(),
        rows,
    );
    assert!(source.is_none(), "the builder must move a whole input");
}

fn flush(builder: &mut OutputBatchBuilder, factory: &dyn InputConstructionFactory) -> Chunk {
    builder
        .take_sealed()
        .unwrap()
        .assemble(factory, &Running)
        .unwrap()
}

fn ints(chunk: &Chunk) -> Vec<Option<i64>> {
    chunk.columns()[0]
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .iter()
        .collect()
}

#[test]
fn short_suffix_uses_original_arrow_storage_and_correct_row_order() {
    let mut builder = OutputBatchBuilder::new(policy(2, 1024));
    let factory = factory();
    let input = int_chunk(vec![Some(10), None, Some(30)]);
    let values = input.columns()[0].clone();
    let mut input = Some(input);
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Contiguous(0..3),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        2,
    );
    assert!(builder.is_full());
    let first = flush(&mut builder, factory.as_ref());
    assert_eq!(ints(&first), [Some(10), None]);
    assert_eq!(first.chunk_schema().slot_ids(), [SlotId::new(19)]);
    assert_eq!(
        first.columns()[0].to_data().buffers()[0].data_ptr(),
        values.to_data().buffers()[0].data_ptr()
    );
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Contiguous(2..3),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        1,
    );
    assert!(!builder.is_full());
    let tail = flush(&mut builder, factory.as_ref());
    assert_eq!(ints(&tail), [Some(30)]);
    assert_eq!(
        tail.columns()[0].to_data().buffers()[0].data_ptr(),
        values.to_data().buffers()[0].data_ptr(),
    );
    assert!(builder.is_empty());
}

#[test]
fn singleton_moves_the_original_batch_even_above_its_soft_byte_target() {
    let mut builder = OutputBatchBuilder::new(policy(8, 1));
    let factory = factory();
    let input = int_chunk(vec![Some(10)]);
    let values = input.columns()[0].clone();
    append_all(&mut builder, input, factory.as_ref());
    assert!(builder.is_full());
    let output = flush(&mut builder, factory.as_ref());
    assert!(Arc::ptr_eq(&values, &output.columns()[0]));
    assert_eq!(ints(&output), [Some(10)]);
}

#[test]
fn zero_columns_and_sparse_duplicates_retain_the_selected_row_count() {
    let mut builder = OutputBatchBuilder::new(policy(5, 20));
    let factory = factory();
    let mut zero_cols = Some(typed_fixture::columns(&[], &[], &[], vec![], 4));
    assert_eq!(
        builder
            .append(
                &mut zero_cols,
                OutputBatchRows::Selected(&[2, 0, 2]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        3,
    );
    append_all(
        &mut builder,
        typed_fixture::columns(&[], &[], &[], vec![], 2),
        factory.as_ref(),
    );
    assert!(builder.is_full());
    let output = flush(&mut builder, factory.as_ref());
    assert_eq!(output.len(), 5);
    assert!(output.columns().is_empty());

    let mut builder = OutputBatchBuilder::new(policy(2, 1024));
    let mut input = Some(int_chunk(vec![Some(1), None, Some(3)]));
    let order = [2, 1, 2, 0];
    for (selected, expected) in order.chunks(2).zip([[Some(3), None], [Some(3), Some(1)]]) {
        assert_eq!(
            builder
                .append(
                    &mut input,
                    OutputBatchRows::Selected(selected),
                    factory.as_ref(),
                    &Running
                )
                .unwrap(),
            2,
        );
        assert_eq!(ints(&flush(&mut builder, factory.as_ref())), expected);
    }
}

fn dictionary(keys: Vec<Option<i32>>, values: Vec<&str>) -> Chunk {
    dictionary_with_values(keys, Arc::new(StringArray::from(values)))
}

fn dictionary_with_values(keys: Vec<Option<i32>>, values: ArrayRef) -> Chunk {
    let rows = keys.len();
    let array: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(keys),
        values,
    ));
    let storage = ValueTypeStorageLifetime::pure();
    let slot = ChunkSlotSchema::try_new_typed(
        SlotId::new(3),
        Arc::new(Field::new("s", array.data_type().clone(), true)),
        FunctionValueType::new(DataType::Utf8View, true)
            .typed_binding()
            .clone(),
        Some(1),
        storage.clone(),
    )
    .unwrap();
    let schema = Arc::new(ChunkSchema::try_new_typed(vec![slot], storage.clone()).unwrap());
    Chunk::try_new_typed_with_columns_owned_observed::<ExecutionFailure, _>(
        schema,
        vec![array],
        rows,
        storage,
        |_| Ok(()),
    )
    .unwrap()
}

#[test]
fn coalesced_dictionaries_resolve_each_sources_local_keys_and_nulls() {
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    let factory = factory();
    append_all(
        &mut builder,
        dictionary(vec![Some(0), None], vec!["Shanghai"]),
        factory.as_ref(),
    );
    append_all(
        &mut builder,
        dictionary(vec![Some(0), Some(1)], vec!["Beijing", "Wuhan"]),
        factory.as_ref(),
    );
    let combined = flush(&mut builder, factory.as_ref());
    assert_eq!(combined.len(), 4);
    assert_eq!(combined.chunk_schema().slot_ids(), [SlotId::new(3)]);
    assert_eq!(combined.columns()[0].data_type(), &DataType::Utf8View);
    let plain = &combined.columns()[0];
    assert_eq!(
        plain
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [Some("Shanghai"), None, Some("Beijing"), Some("Wuhan")],
    );
}

#[test]
fn dictionary_expanded_limit_and_plain_representation_each_close_the_prefix() {
    let factory = factory();
    let large = "x".repeat(100);
    let mut builder = OutputBatchBuilder::new(policy(40, 164));
    let mut input = Some(dictionary(vec![Some(0); 16], vec![&large]));
    // A whole segment crosses the direct 8x target after append.
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Contiguous(0..16),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        16
    );
    assert!(builder.is_full());
    assert_eq!(flush(&mut builder, factory.as_ref()).len(), 16);

    let small = dictionary(vec![Some(0)], vec!["retained"]);
    append_all(&mut builder, small, factory.as_ref());
    let plain = typed_fixture::columns(
        &["s"],
        &[SlotId::new(3)],
        &[FunctionValueType::new(DataType::Utf8View, true)],
        vec![Arc::new(arrow::array::StringViewArray::from(vec![Some(
            "plain",
        )]))],
        1,
    );
    assert!(!builder.is_full());
    assert!(builder.would_flush_before(&plain));
    assert_eq!(flush(&mut builder, factory.as_ref()).len(), 1);
}

#[test]
fn nested_rows_keep_child_nulls_and_empty_lists() {
    let factory = factory();
    let lists = |values: Vec<Option<Vec<Option<i32>>>>| {
        let array = ListArray::from_iter_primitive::<Int32Type, _, _>(values);
        let rows = array.len();
        let ty = FunctionValueType::new(array.data_type().clone(), true);
        typed_fixture::columns(
            &["l"],
            &[SlotId::new(2)],
            &[ty],
            vec![Arc::new(array)],
            rows,
        )
    };
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    append_all(
        &mut builder,
        lists(vec![Some(vec![Some(7), None])]),
        factory.as_ref(),
    );
    append_all(
        &mut builder,
        lists(vec![None, Some(vec![])]),
        factory.as_ref(),
    );
    let output = flush(&mut builder, factory.as_ref());
    let expected = lists(vec![Some(vec![Some(7), None]), None, Some(vec![])]);
    assert_eq!(output.record_batch(), expected.record_batch());
}

#[test]
fn receiver_assembles_the_whole_prepared_prefix_even_when_the_pool_is_full() {
    use novarocks_memory::{
        AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryLimitStatus,
    };
    let manager = LocalMemoryManager::for_worker(1 << 20, 0, 1 << 20).unwrap();
    let context = manager
        .open_query(ExternalRef::new(97301, 97302), None)
        .unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let scope = context
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let mut pressure = scope.growth();
    for bytes in [0, 1 << 20] {
        pressure.set_bytes(bytes).unwrap();
        let factory = factory();
        let mut builder = OutputBatchBuilder::new(policy(8, 1024));
        scope
            .run(|| {
                for value in [10, 20] {
                    let mut input = Some(int_chunk(vec![Some(value)]));
                    assert_eq!(
                        builder
                            .append_for_receiver(
                                &mut input,
                                OutputBatchRows::ContiguousOrFlush(0..1),
                                factory.as_ref(),
                                &Running
                            )
                            .unwrap(),
                        1
                    );
                    assert!(input.is_none());
                }
                let output = flush_receiver(&mut builder, factory.as_ref());
                assert_eq!(ints(&output), [Some(10), Some(20)]);
                assert!(builder.is_empty());
            })
            .unwrap();
        assert_eq!(attempt.status(), MemoryLimitStatus::Open);
        assert_eq!(context.accounted_bytes(), bytes as i64);
    }
    drop(pressure);
    assert_eq!(context.accounted_bytes(), 0);
}

fn flush_receiver(
    builder: &mut OutputBatchBuilder,
    factory: &dyn InputConstructionFactory,
) -> Chunk {
    builder
        .flush_for_receiver(factory, &Running)
        .unwrap()
        .unwrap()
}

#[test]
fn short_view_window_compacts_only_referenced_body() {
    let factory = factory();
    let long = "x".repeat(4096);
    let tail = "last non-inline row";
    let views: ArrayRef = Arc::new(StringViewArray::from(vec![long.as_str(), tail]));
    let original_buffer = views
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap()
        .data_buffers()[0]
        .clone();
    let mut input = Some(typed_fixture::columns(
        &["s"],
        &[SlotId::new(11)],
        &[FunctionValueType::new(DataType::Utf8View, false)],
        vec![views],
        2,
    ));
    let mut builder = OutputBatchBuilder::new(policy(8, 128));
    assert_eq!(
        builder
            .append_for_receiver(
                &mut input,
                OutputBatchRows::Contiguous(0..2),
                factory.as_ref(),
                &Running,
            )
            .unwrap(),
        1,
    );
    let first = flush_receiver(&mut builder, factory.as_ref());
    let first = first.columns()[0]
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(first.value(0), long);
    assert_eq!(
        first.data_buffers()[0].data_ptr(),
        original_buffer.data_ptr()
    );

    assert_eq!(
        builder
            .append_for_receiver(
                &mut input,
                OutputBatchRows::Contiguous(1..2),
                factory.as_ref(),
                &Running,
            )
            .unwrap(),
        1,
    );
    #[cfg(novarocks_dev_controls)]
    builder.observe_next_flush();
    let last = flush_receiver(&mut builder, factory.as_ref());
    let last = last.columns()[0]
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    #[cfg(novarocks_dev_controls)]
    assert_eq!(
        builder.take_flush_observation(),
        Some(OutputBatchObservation {
            path: OutputBatchPath::Compacted,
            logical_bytes: tail.len() as u128 + size_of::<u128>() as u128,
            copied_value_bytes: Some(tail.len() as u128),
            materialized_backing_upper_bytes: None,
        }),
    );
    assert_eq!(last.value(0), tail);
    assert_eq!(last.data_buffers()[0].len(), tail.len());
    assert_ne!(
        last.data_buffers()[0].data_ptr(),
        original_buffer.data_ptr()
    );
}

#[test]
fn buffered_receiver_prefix_flushes_before_splitting_a_fitting_unit() {
    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(3, 1024));
    append_all(
        &mut builder,
        int_chunk(vec![Some(1), Some(2)]),
        factory.as_ref(),
    );
    let incoming = int_chunk(vec![Some(3), Some(4)]);
    let next_storage = incoming.columns()[0].clone();
    let mut incoming = Some(incoming);
    assert_eq!(
        builder
            .append_for_receiver(
                &mut incoming,
                OutputBatchRows::ContiguousOrFlush(0..2),
                factory.as_ref(),
                &Running,
            )
            .unwrap(),
        0,
    );
    assert!(incoming.is_some());
    assert_eq!(
        ints(&flush_receiver(&mut builder, factory.as_ref())),
        [Some(1), Some(2)]
    );
    assert_eq!(
        builder
            .append_for_receiver(
                &mut incoming,
                OutputBatchRows::ContiguousOrFlush(0..2),
                factory.as_ref(),
                &Running,
            )
            .unwrap(),
        2,
    );
    let next = flush_receiver(&mut builder, factory.as_ref());
    assert_eq!(ints(&next), [Some(3), Some(4)]);
    assert!(Arc::ptr_eq(&next.columns()[0], &next_storage));
}

#[test]
#[cfg(novarocks_dev_controls)]
fn flush_observation_reports_only_the_armed_candidate() {
    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    append_all(&mut builder, int_chunk(vec![Some(1)]), factory.as_ref());
    assert_eq!(
        ints(&flush_receiver(&mut builder, factory.as_ref())),
        [Some(1)]
    );
    assert!(builder.take_flush_observation().is_none());

    append_all(&mut builder, int_chunk(vec![Some(2)]), factory.as_ref());
    builder.observe_next_flush();
    assert_eq!(
        ints(&flush_receiver(&mut builder, factory.as_ref())),
        [Some(2)]
    );
    assert_eq!(
        builder.take_flush_observation(),
        Some(OutputBatchObservation {
            path: OutputBatchPath::Direct,
            logical_bytes: size_of::<i64>() as u128,
            copied_value_bytes: Some(0),
            materialized_backing_upper_bytes: None,
        })
    );

    append_all(&mut builder, int_chunk(vec![Some(3)]), factory.as_ref());
    append_all(&mut builder, int_chunk(vec![Some(4)]), factory.as_ref());
    builder.observe_next_flush();
    assert_eq!(
        ints(&flush_receiver(&mut builder, factory.as_ref())),
        [Some(3), Some(4)]
    );
    let observation = builder.take_flush_observation().unwrap();
    assert_eq!(observation.path, OutputBatchPath::Concatenated);
    assert_eq!(observation.logical_bytes, (2 * size_of::<i64>()) as u128);
    assert_eq!(observation.copied_value_bytes, None);
    assert!(observation.materialized_backing_upper_bytes.unwrap() >= 2 * size_of::<i64>());
    assert!(builder.take_flush_observation().is_none());
}

#[test]
fn sparse_appends_reuse_the_same_destination_buffers_and_obey_row_and_byte_boundaries() {
    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(4, 24));
    let mut input = Some(int_chunk(vec![
        Some(10),
        Some(20),
        Some(30),
        Some(40),
        Some(50),
    ]));
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Selected(&[4, 2]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        2
    );
    assert!(!builder.is_full());
    let order = [1, 0, 2];
    assert_eq!(builder.remaining_rows(), 2);
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Selected(&order),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        2
    );
    assert!(builder.is_full());
    let sealed = builder.take_sealed().unwrap();
    assert!(builder.is_empty());
    assert!(
        sealed.tail.is_empty(),
        "adjacent selections fill one sparse buffer set"
    );
    let batch = sealed.assemble(factory.as_ref(), &Running).unwrap();
    assert_eq!(ints(&batch), [Some(50), Some(30), Some(20), Some(10)]);
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Selected(&order[2..]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        1
    );
    assert_eq!(ints(&flush(&mut builder, factory.as_ref())), [Some(30)]);

    let mut byte_limited = OutputBatchBuilder::new(policy(10, 24));
    assert_eq!(
        byte_limited
            .append(
                &mut input,
                OutputBatchRows::Selected(&[1, 2, 3, 4]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        4
    );
    assert!(byte_limited.is_full());
    assert_eq!(
        ints(&flush(&mut byte_limited, factory.as_ref())),
        [Some(20), Some(30), Some(40), Some(50)]
    );
}

#[test]
fn sparse_views_release_each_source_before_seal_and_preserve_nested_validity() {
    use arrow::{
        array::GenericListArray,
        buffer::{NullBuffer, OffsetBuffer},
    };

    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    let long = "unused".repeat(8192);
    let selected = "selected non-inline body";
    for order in [[2, 1, 2], [2, 2, 1]] {
        let views: ArrayRef = Arc::new(StringViewArray::from(vec![
            Some(long.as_str()),
            Some(selected),
            None,
        ]));
        let weak = Arc::downgrade(&views);
        let item = Arc::new(Field::new_list_field(DataType::Utf8View, true));
        let array = GenericListArray::<i32>::new(
            item,
            OffsetBuffer::new(vec![0, 1, 2, 3].into()),
            views,
            Some(NullBuffer::from(vec![true, false, true])),
        );
        let binding = FunctionValueType::new(array.data_type().clone(), true);
        let mut input = Some(typed_fixture::columns(
            &["l"],
            &[SlotId::new(2)],
            &[binding],
            vec![Arc::new(array)],
            3,
        ));
        assert_eq!(
            builder
                .append(
                    &mut input,
                    OutputBatchRows::Selected(&order),
                    factory.as_ref(),
                    &Running
                )
                .unwrap(),
            3
        );
        drop(input);
        assert!(
            weak.upgrade().is_none(),
            "a sparse prefix keeps no source array"
        );
        assert!(!builder.is_full());
    }
    let output = flush(&mut builder, factory.as_ref());
    let output = output.columns()[0]
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(output.value_offsets(), &[0, 1, 1, 2, 3, 4, 4]);
    assert_eq!(
        (0..6).map(|row| output.is_valid(row)).collect::<Vec<_>>(),
        [true, false, true, true, true, false]
    );
    let child = output
        .values()
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(child.null_count(), 4);
    assert!(
        child.data_buffers().is_empty(),
        "children behind NULL lists were never copied"
    );
}

#[test]
fn sparse_view_body_is_compact_and_moved_unchanged_at_seal() {
    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    let wide = "unused".repeat(8192);
    let actual = "copied non-inline body";
    let mut input = Some(typed_fixture::columns(
        &["v"],
        &[SlotId::new(7)],
        &[FunctionValueType::new(DataType::Utf8View, true)],
        vec![Arc::new(StringViewArray::from(vec![
            Some(wide.as_str()),
            Some(actual),
            None,
        ]))],
        3,
    ));
    let original = input.as_ref().unwrap().columns()[0].clone();
    let weak = Arc::downgrade(&original);
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Selected(&[1, 2, 1]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        3
    );
    drop(input);
    drop(original);
    assert!(weak.upgrade().is_none());
    let Part::Sparse(sparse) = &builder.head.as_ref().unwrap().data else {
        panic!("expected sparse buffers");
    };
    let before = sparse.capacity();
    let parts = builder.take_sealed().unwrap();
    let Part::Sparse(sparse) = &parts.head.data else {
        panic!("expected moved sparse buffers");
    };
    assert_eq!(sparse.capacity(), before);
    let chunk = parts.assemble(factory.as_ref(), &Running).unwrap();
    let views = chunk.columns()[0]
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        views.iter().collect::<Vec<_>>(),
        [Some(actual), None, Some(actual)]
    );
    assert_eq!(
        views
            .data_buffers()
            .iter()
            .map(|buffer| buffer.len())
            .sum::<usize>(),
        actual.len() * 2
    );
}

#[test]
fn sparse_first_writes_allocate_only_selected_rows_in_each_destination() {
    let factory = factory();
    let budget = 32 * 1024 * 1024_usize;
    let mut groups = (0..256)
        .map(|_| OutputBatchBuilder::new(policy(8192, (budget / 256) as u64)))
        .collect::<Vec<_>>();
    let names = (0..16).map(|_| "n").collect::<Vec<_>>();
    let slots = (0..16).map(|i| SlotId::new(i + 1)).collect::<Vec<_>>();
    let types = (0..16)
        .map(|_| FunctionValueType::new(DataType::Int64, false))
        .collect::<Vec<_>>();
    let columns = (0..16)
        .map(|_| Arc::new(Int64Array::from_iter_values(0..128)) as ArrayRef)
        .collect::<Vec<_>>();
    let mut input = Some(typed_fixture::columns(&names, &slots, &types, columns, 128));
    let capacity = |group: &OutputBatchBuilder| match group.head.as_ref().map(|head| &head.data) {
        Some(Part::Sparse(sparse)) => sparse.capacity(),
        None => 0,
        _ => panic!("expected sparse buffers"),
    };
    for group in &mut groups {
        assert_eq!(capacity(group), 0);
        group
            .append(
                &mut input,
                OutputBatchRows::Selected(&[0]),
                factory.as_ref(),
                &Running,
            )
            .unwrap();
    }
    let first = groups.iter().map(capacity).sum::<usize>();
    assert!(first <= budget && first > 0);
    let selection = (0..128).collect::<Vec<u32>>();
    groups[0]
        .append(
            &mut input,
            OutputBatchRows::Selected(&selection),
            factory.as_ref(),
            &Running,
        )
        .unwrap();
    assert!(capacity(&groups[0]) > capacity(&groups[1]));
    assert_eq!(
        groups[1..].iter().map(capacity).sum::<usize>(),
        first / 256 * 255
    );
}

#[test]
fn dictionaries_reuse_values_or_seal_before_a_large_expansion() {
    let factory = factory();
    let wide = "x".repeat(50);
    let table: ArrayRef = Arc::new(StringArray::from(vec![wide.as_str()]));
    let mut first = Some(dictionary_with_values(
        vec![Some(0), Some(0)],
        table.clone(),
    ));
    let mut second = Some(dictionary_with_values(vec![None, Some(0)], table.clone()));
    let mut replacement = Some(dictionary(vec![Some(0)], vec!["new table"]));
    let mut builder = OutputBatchBuilder::new(policy(40, 128));
    assert_eq!(
        builder
            .append(
                &mut first,
                OutputBatchRows::Selected(&[0, 1]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        2
    );
    assert_eq!(
        builder
            .append(
                &mut second,
                OutputBatchRows::Selected(&[0, 1]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        2
    );
    assert!(!builder.is_full(), "the shared dictionary is still compact");
    assert_eq!(
        builder
            .append(
                &mut replacement,
                OutputBatchRows::Selected(&[0]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        0
    );
    let old_batch = flush(&mut builder, factory.as_ref());
    let dictionary = old_batch.columns()[0]
        .as_any()
        .downcast_ref::<DictionaryArray<Int32Type>>()
        .unwrap();
    assert!(Arc::ptr_eq(dictionary.values(), &table));
    assert_eq!(
        dictionary.keys().iter().collect::<Vec<_>>(),
        [Some(0), Some(0), None, Some(0)]
    );
    assert_eq!(
        builder
            .append(
                &mut replacement,
                OutputBatchRows::Selected(&[0]),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        1
    );
    assert!(matches!(
        flush(&mut builder, factory.as_ref()).columns()[0].data_type(),
        DataType::Dictionary(..)
    ));
}

#[test]
fn representation_boundary_seals_before_combining_valid_borrowed_windows() {
    use arrow::{
        array::NullArray,
        buffer::{NullBuffer, OffsetBuffer},
    };

    let make_window = || {
        // Arrow permits a NULL list to have physical children. Each original
        // offset fits i32, but concatenating them would overflow. NullArray
        // supplies the real child length without gigabytes of allocations.
        let child_rows = (i32::MAX / 2) + 1;
        let leaves = Arc::new(NullArray::new(child_rows as usize));
        let list = ListArray::new(
            Arc::new(Field::new_list_field(DataType::Null, true)),
            OffsetBuffer::new(vec![0, child_rows].into()),
            leaves,
            Some(NullBuffer::new_null(1)),
        );
        let binding = FunctionValueType::new(list.data_type().clone(), true);
        typed_fixture::columns(
            &["l"],
            &[SlotId::new(2)],
            &[binding],
            vec![Arc::new(list)],
            1,
        )
    };
    let factory = factory();
    for receiver in [false, true] {
        let mut builder = OutputBatchBuilder::new(policy(8, 1024));
        let append = |builder: &mut OutputBatchBuilder, input: &mut Option<Chunk>| {
            if receiver {
                builder.append_for_receiver(
                    input,
                    OutputBatchRows::ContiguousOrFlush(0..1),
                    factory.as_ref(),
                    &Running,
                )
            } else {
                builder.append(
                    input,
                    OutputBatchRows::Contiguous(0..1),
                    factory.as_ref(),
                    &Running,
                )
            }
            .unwrap()
        };
        let first = make_window();
        let before = first.columns()[0].clone();
        assert_eq!(append(&mut builder, &mut Some(first)), 1);
        let mut second = Some(make_window());
        assert_eq!(append(&mut builder, &mut second), 0);
        let output = if receiver {
            flush_receiver(&mut builder, factory.as_ref())
        } else {
            flush(&mut builder, factory.as_ref())
        };
        assert!(Arc::ptr_eq(&before, &output.columns()[0]));
        assert_eq!(append(&mut builder, &mut second), 1);
    }
}

#[test]
fn whole_inputs_at_half_the_row_or_byte_target_move_after_the_prefix() {
    let factory = factory();
    for (rows, bytes) in [(6, 1024), (32, 48)] {
        let mut builder = OutputBatchBuilder::new(policy(rows, bytes));
        append_all(&mut builder, int_chunk(vec![Some(1)]), factory.as_ref());
        let mut input = Some(int_chunk(vec![Some(2), Some(3), Some(4)]));
        let original = input.as_ref().unwrap().columns()[0].clone();
        let mut append = |builder: &mut OutputBatchBuilder| {
            builder
                .append(
                    &mut input,
                    OutputBatchRows::ContiguousOrFlush(0..3),
                    factory.as_ref(),
                    &Running,
                )
                .unwrap()
        };
        assert_eq!(append(&mut builder), 0);
        assert_eq!(ints(&flush(&mut builder, factory.as_ref())), [Some(1)]);
        assert_eq!(append(&mut builder), 3);
        assert!(builder.is_full());
        assert!(Arc::ptr_eq(
            &original,
            &flush(&mut builder, factory.as_ref()).columns()[0]
        ));
    }
}

#[test]
fn small_whole_input_stays_intact_but_oversized_input_advances_by_row_target() {
    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(6, 1024));
    append_all(&mut builder, int_chunk(vec![Some(0); 5]), factory.as_ref());
    let mut small = Some(int_chunk(vec![Some(1), Some(2)]));
    let mut append = |builder: &mut OutputBatchBuilder| {
        builder
            .append(
                &mut small,
                OutputBatchRows::ContiguousOrFlush(0..2),
                factory.as_ref(),
                &Running,
            )
            .unwrap()
    };
    assert_eq!(append(&mut builder), 0);
    assert_eq!(flush(&mut builder, factory.as_ref()).len(), 5);
    assert_eq!(append(&mut builder), 2);
    assert!(!builder.is_full());
    assert_eq!(
        ints(&flush(&mut builder, factory.as_ref())),
        [Some(1), Some(2)]
    );
    let mut large = Some(int_chunk((0..8).map(Some).collect()));
    for (start, count) in [(0, 6), (6, 2)] {
        assert_eq!(
            builder
                .append(
                    &mut large,
                    OutputBatchRows::ContiguousOrFlush(start..8),
                    factory.as_ref(),
                    &Running
                )
                .unwrap(),
            count
        );
        assert_eq!(
            ints(&flush(&mut builder, factory.as_ref())),
            (start..start + count)
                .map(|i| Some(i as i64))
                .collect::<Vec<_>>()
        );
    }
}
