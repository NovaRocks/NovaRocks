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
use crate::{
    exec::{
        chunk::{ChunkSchema, ChunkSlotSchema, typed_fixture},
        pipeline::{
            operator::input_construction::try_runtime_input_construction_factory, pipeline,
        },
    },
    runtime::{mem_tracker::MemTracker, runtime_state::RuntimeErrorState},
};
use arrow::{
    array::{DictionaryArray, Int32Array, Int64Array, ListArray, StringArray, types::Int32Type},
    datatypes::{DataType, Field},
};
use novarocks_functions::{FunctionValueType, KernelFailure};
use novarocks_type_contract::ValueTypeStorageLifetime;
use novarocks_types::SlotId;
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
        MemTracker::new_root("output batch test construction"),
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
    builder.flush(factory, &Running, None).unwrap().unwrap()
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
    let rows = keys.len();
    let array: ArrayRef = Arc::new(DictionaryArray::<Int32Type>::new(
        Int32Array::from(keys),
        Arc::new(StringArray::from(values)),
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
    assert!(matches!(
        combined.columns()[0].data_type(),
        DataType::Dictionary(..)
    ));
    let plain = arrow::compute::cast(combined.columns()[0].as_ref(), &DataType::Utf8).unwrap();
    assert_eq!(
        plain
            .as_any()
            .downcast_ref::<StringArray>()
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
    // Compact size can fit fifteen keys, but the direct 8x size stops at
    // twelve strings. Already accepted keys keep their dictionary binding.
    assert_eq!(
        builder
            .append(
                &mut input,
                OutputBatchRows::Contiguous(0..16),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        12,
    );
    assert_eq!(flush(&mut builder, factory.as_ref()).len(), 12);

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
fn refused_optional_combination_leaves_each_prepared_prefix_deliverable() {
    for node_query_limit in [false, true] {
        assert_refused_combination_preserves_prefixes(node_query_limit);
    }
}

fn assert_refused_combination_preserves_prefixes(node_query_limit: bool) {
    use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority, NodeQueryMemoryLimit};
    use novarocks_types::{
        QueryId,
        identity::{AttemptId, QueryExecutionId},
    };
    use std::num::NonZeroU64;

    let mut config = AuthorityConfig::new(1 << 30, 1 << 29, 1 << 29);
    config.max_accounts = 32;
    config.max_active_owners = 32;
    config.metadata_budget_bytes = 1 << 20;
    let authority = Arc::new(MemoryAuthority::new(config).unwrap());
    let query = QueryId::new(97301, 97302);
    let work = if node_query_limit {
        let private_limit = NonZeroU64::new(1 << 20).unwrap();
        authority.create_node_query_work(
            ExternalRef::new(query.high() as u64, query.low() as u64),
            private_limit,
            NodeQueryMemoryLimit::new(private_limit.get(), Some(1)),
        )
    } else {
        authority.create_governed_work(ExternalRef::NONE, NonZeroU64::MIN)
    }
    .unwrap();
    let execution = QueryExecutionId::new(query, AttemptId::new(1).unwrap()).unwrap();
    let memory = QueryMemoryBinding::try_new(execution, authority, work).unwrap();

    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    let first = int_chunk(vec![Some(10)]);
    let second = int_chunk(vec![Some(20)]);
    let first_storage = first.columns()[0].clone();
    let second_storage = second.columns()[0].clone();
    append_all(&mut builder, first, factory.as_ref());
    append_all(&mut builder, second, factory.as_ref());
    let prefix = builder
        .flush(factory.as_ref(), &Running, Some(&memory))
        .unwrap()
        .unwrap();
    assert_eq!(ints(&prefix), [Some(10)]);
    assert!(Arc::ptr_eq(&first_storage, &prefix.columns()[0]));
    let suffix = builder
        .flush(factory.as_ref(), &Running, Some(&memory))
        .unwrap()
        .unwrap();
    assert_eq!(ints(&suffix), [Some(20)]);
    assert!(Arc::ptr_eq(&second_storage, &suffix.columns()[0]));
    assert!(builder.is_empty());
    assert!(memory.account().work_terminal_failure().is_none());
}

#[test]
fn short_view_window_compacts_only_referenced_body() {
    use arrow::array::StringViewArray;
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
            .append(
                &mut input,
                OutputBatchRows::Contiguous(0..2),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        1,
    );
    let first = flush(&mut builder, factory.as_ref());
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
            .append(
                &mut input,
                OutputBatchRows::Contiguous(1..2),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        1,
    );
    #[cfg(novarocks_dev_controls)]
    builder.observe_next_flush();
    let last = flush(&mut builder, factory.as_ref());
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
            .append(
                &mut incoming,
                OutputBatchRows::ContiguousOrFlush(0..2),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        0,
    );
    assert!(incoming.is_some());
    assert_eq!(
        ints(&flush(&mut builder, factory.as_ref())),
        [Some(1), Some(2)]
    );
    assert_eq!(
        builder
            .append(
                &mut incoming,
                OutputBatchRows::ContiguousOrFlush(0..2),
                factory.as_ref(),
                &Running
            )
            .unwrap(),
        2,
    );
    let next = flush(&mut builder, factory.as_ref());
    assert_eq!(ints(&next), [Some(3), Some(4)]);
    assert!(Arc::ptr_eq(&next.columns()[0], &next_storage));
}

#[test]
#[cfg(novarocks_dev_controls)]
fn flush_observation_reports_only_the_armed_candidate() {
    let factory = factory();
    let mut builder = OutputBatchBuilder::new(policy(8, 1024));
    append_all(&mut builder, int_chunk(vec![Some(1)]), factory.as_ref());
    assert_eq!(ints(&flush(&mut builder, factory.as_ref())), [Some(1)]);
    assert!(builder.take_flush_observation().is_none());

    append_all(&mut builder, int_chunk(vec![Some(2)]), factory.as_ref());
    builder.observe_next_flush();
    assert_eq!(ints(&flush(&mut builder, factory.as_ref())), [Some(2)]);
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
        ints(&flush(&mut builder, factory.as_ref())),
        [Some(3), Some(4)]
    );
    let observation = builder.take_flush_observation().unwrap();
    assert_eq!(observation.path, OutputBatchPath::Concatenated);
    assert_eq!(observation.logical_bytes, (2 * size_of::<i64>()) as u128);
    assert_eq!(observation.copied_value_bytes, None);
    assert!(observation.materialized_backing_upper_bytes.unwrap() >= 2 * size_of::<i64>());
    assert!(builder.take_flush_observation().is_none());
}
