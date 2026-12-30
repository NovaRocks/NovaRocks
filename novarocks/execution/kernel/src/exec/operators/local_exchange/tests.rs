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

//! Exercise private queue state, producer lifetimes and driver wait generations.

mod hierarchical;

use super::*;

use arrow::datatypes::Schema;

use crate::exec::chunk::ChunkSchema;

fn local_exchange() -> Arc<LocalExchange> {
    LocalExchange::new(1, 1, LocalExchangePartitionSpec::Single)
}

fn int_chunk(value: i32) -> Chunk {
    use arrow::array::{ArrayRef, Int32Array};
    use arrow::datatypes::{DataType, Field};
    use arrow::record_batch::RecordBatch;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let array = Arc::new(Int32Array::from(vec![value])) as ArrayRef;
    let batch = RecordBatch::try_new(schema, vec![array]).expect("record batch");
    let chunk_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(1)])
            .expect("chunk schema");
    Chunk::new_with_chunk_schema(batch, chunk_schema)
}

fn int_key() -> (SlotId, novarocks_scalar_types::FunctionValueType) {
    (
        SlotId::new(1),
        novarocks_scalar_types::FunctionValueType::new(arrow::datatypes::DataType::Int32, false),
    )
}

#[test]
fn closed_hash_partition_drops_late_chunks_without_rerouting() {
    let local_exchange = LocalExchange::with_watermark(
        2,
        1,
        LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![int_key()]),
        1 << 30,
    );
    let queued = int_chunk(1);
    let queued_array = Arc::downgrade(&queued.columns()[0]);
    local_exchange.push_chunk_to_partition(1, queued);
    assert!(queued_array.upgrade().is_some());
    local_exchange.close_consumer(1);
    assert_eq!(local_exchange.memory_manager.get_memory_usage(), 0);
    assert!(
        queued_array.upgrade().is_none(),
        "closing releases the queued Arrow owner"
    );
    assert_eq!(
        local_exchange
            .partition_buffered_chunks(1)
            .map(|(chunks, _)| chunks),
        Some(0)
    );

    // Late pushes for the closed partition are dropped; the
    // partition's keys are not handed to the other consumer.
    let late = int_chunk(2);
    let late_array = Arc::downgrade(&late.columns()[0]);
    local_exchange.push_chunk_to_partition(1, late);
    assert!(
        late_array.upgrade().is_none(),
        "late pushes release their Arrow owner"
    );
    assert_eq!(
        local_exchange
            .partition_buffered_chunks(1)
            .map(|(chunks, _)| chunks),
        Some(0)
    );
    local_exchange.push_chunk_to_partition(0, int_chunk(3));
    assert_eq!(
        local_exchange
            .partition_buffered_chunks(0)
            .map(|(chunks, _)| chunks),
        Some(1)
    );
    assert!(!local_exchange.all_consumers_closed());
    assert!(local_exchange.need_input());

    local_exchange.close_consumer(0);
    assert!(local_exchange.all_consumers_closed());
    assert!(!local_exchange.need_input());
    assert_eq!(
        local_exchange
            .partition_buffered_chunks(0)
            .map(|(chunks, _)| chunks),
        Some(0)
    );
}

#[test]
fn closed_partition_leaves_the_existing_delta_for_the_open_partition_to_check() {
    use crate::exec::pipeline::driver_step::DriverTurn;
    use novarocks_memory::attribution::AttributingAllocator;
    use novarocks_memory::{
        AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, MemoryLimitStatus,
    };
    use novarocks_value_arrays::decode::ValueConversionContext;
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::num::NonZeroU64;

    let manager = LocalMemoryManager::for_worker(4096, 0, 1024).unwrap();
    let query = manager.open_query(ExternalRef::new(4, 3), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let scope = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let control = crate::runtime::runtime_state::RuntimeErrorState::default();
    let mut turn = DriverTurn::new(NonZeroU64::MIN);
    let mut conversions = ValueConversionContext::default();
    let step =
        DriverStep::new(&control, &mut turn, &mut conversions).with_memory_context(Some(&scope));
    let local_exchange = LocalExchange::with_watermark(
        2,
        1,
        LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![int_key()]),
        1 << 30,
    );
    local_exchange
        .publish_partition(0, int_chunk(17), Some(&step))
        .unwrap();
    local_exchange.close_consumer(1);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(1024, 8).unwrap();
    scope
        .run(|| {
            let backing = unsafe { allocator.alloc(layout) };
            assert!(!backing.is_null());
            local_exchange
                .publish_partition(1, int_chunk(19), Some(&step))
                .unwrap();
            assert_eq!(attempt.status(), MemoryLimitStatus::Open);
            assert_eq!(query.accounted_bytes(), 0);
            let failure = local_exchange
                .publish_partition(0, int_chunk(23), Some(&step))
                .unwrap_err();
            use novarocks_execution_types::failure::{FailureProjection, memory_reason};
            assert_eq!(
                failure.failure_fact().reason(),
                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
            );
            unsafe { allocator.dealloc(backing, layout) };
        })
        .unwrap();
    let first = local_exchange.pop_chunk(0).unwrap();
    assert_eq!(
        first.columns()[0]
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .unwrap()
            .value(0),
        17
    );
    assert!(local_exchange.pop_chunk(0).is_none());
    assert!(local_exchange.pop_chunk(1).is_none());
    assert_eq!(query.accounted_bytes(), 0);
}

#[test]
fn natural_end_of_one_consumer_does_not_close_a_shared_handoff_queue() {
    let local_exchange = LocalExchange::new_handoff(1, 3, 1 << 20);
    local_exchange.close_consumer(0);
    local_exchange.close_consumer(0);
    local_exchange.close_consumer(1);
    assert!(
        !local_exchange.all_consumers_closed(),
        "two of three consumers left, and a repeated close counts once"
    );
    local_exchange.close_consumer(2);
    assert!(local_exchange.all_consumers_closed());
}

#[test]
fn observable_identity_is_stable_for_the_local_exchange_lifetime() {
    let local_exchange = local_exchange();
    let source = local_exchange.source_observable(0);
    let sink = local_exchange.sink_observable();

    assert!(Arc::ptr_eq(&source, &local_exchange.source_observable(0)));
    assert!(Arc::ptr_eq(&sink, &local_exchange.sink_observable()));
    assert!(!Arc::ptr_eq(&source, &sink));
}

#[test]
fn chunk_buffer_counts_zero_column_rows_at_every_producer_count() {
    use arrow::record_batch::{RecordBatch, RecordBatchOptions};
    let batch = RecordBatch::try_new_with_options(
        Arc::new(Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(7)),
    )
    .unwrap();
    let empty =
        Chunk::try_new_with_chunk_schema(batch, Arc::new(ChunkSchema::try_new(vec![]).unwrap()))
            .unwrap();
    assert_eq!(empty.estimated_bytes(), 0);
    let first = int_chunk(4);
    let watermark = first.estimated_bytes() + 2 * size_of::<QueuedChunk>();
    for producers in [1, 8] {
        let queue = LocalExchange::new_handoff(producers, 2, watermark);
        queue.accept(first.clone()).unwrap();
        assert!(queue.need_input());
        queue.accept(empty.clone()).unwrap();
        assert_eq!(queue.memory_manager.get_memory_usage(), watermark);
        assert!(!queue.need_input());
        let held = queue.pop_chunk(0).unwrap();
        assert!(queue.need_input());
        assert_eq!(
            queue.memory_manager.get_memory_usage(),
            size_of::<QueuedChunk>()
        );
        assert!(Arc::ptr_eq(&held.columns()[0], &first.columns()[0]));
        assert_eq!(queue.pop_chunk(0).unwrap().len(), 7);
        assert_eq!(queue.memory_manager.get_memory_usage(), 0);
        assert_eq!(queue.memory_manager.get_peak_memory_usage(), watermark);
        assert_eq!(queue.memory_manager.get_peak_num_rows(), 8);
    }
}

#[test]
fn concurrent_admissions_complete_and_only_crossing_below_the_watermark_wakes_writers() {
    let queue = LocalExchange::new_handoff(2, 1, 1);
    let admitted = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for value in [7, 9] {
            let queue = &queue;
            let admitted = &admitted;
            scope.spawn(move || {
                let writable = queue.need_input();
                admitted.wait();
                assert!(writable);
                queue.accept(int_chunk(value)).unwrap();
                queue.finish_producer();
            });
        }
    });
    let before = queue.sink_observable().generation();
    let take = || {
        let chunk = queue.pop_chunk(0).unwrap();
        chunk.columns()[0]
            .as_any()
            .downcast_ref::<arrow::array::Int32Array>()
            .unwrap()
            .value(0)
    };
    let first = take();
    assert_eq!(before, queue.sink_observable().generation());
    assert!(!queue.need_input());
    let mut values = [first, take()];
    values.sort();
    assert_eq!(values, [7, 9]);
    assert_eq!(before + 1, queue.sink_observable().generation());
    assert!(queue.is_done(0));
}

#[test]
fn handoff_tail_wait_observes_the_last_close_or_pop_on_either_side_of_subscription() {
    use crate::exec::pipeline::shape::SourceDrain;
    for closed in [false, true] {
        for subscribe_first in [false, true] {
            let queue = LocalExchange::new_handoff(1, 2, 1);
            queue.accept(int_chunk(99)).unwrap();
            if closed {
                assert!(queue.finish_producer());
            }
            let SourceDrain::Wait {
                fact,
                retained_work: false,
            } = queue.observe_partition_drain(0)
            else {
                panic!("a competing reader can consume the tail");
            };
            assert!(!fact.is_ready());
            let calls = Arc::new(AtomicUsize::new(0));
            let subscribe = || {
                let observed = calls.clone();
                fact.observable.subscribe(Arc::new(move || {
                    observed.fetch_add(1, Ordering::Relaxed);
                }))
            };
            let early = subscribe_first.then(subscribe);
            assert_eq!(queue.pop_chunk(0).unwrap().len(), 1);
            if !closed {
                assert!(!fact.is_ready());
                assert!(queue.finish_producer());
            }
            let _registration = early.unwrap_or_else(subscribe);
            assert_eq!(calls.load(Ordering::Relaxed), usize::from(subscribe_first));
            assert!(fact.is_ready());
            assert!(matches!(
                queue.observe_partition_drain(0),
                SourceDrain::Finished
            ));
            assert!(queue.pop_chunk(0).is_none());
        }
    }
}
