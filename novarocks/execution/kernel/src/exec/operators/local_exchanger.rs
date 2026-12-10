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
//! Local exchange buffer and partitioning implementation.
//!
//! Responsibilities:
//! - Implements passthrough, broadcast, and partitioned in-process chunk routing.
//! - Maintains per-partition queues, memory statistics, and producer/consumer coordination.
//!
//! Key exported interfaces:
//! - Types: `LocalExchangePartitionSpec`, `LocalExchanger`, `LocalExchangePartitionStats`, `LocalExchangeStats`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::exec::chunk::Chunk;
#[cfg(test)]
use crate::exec::operators::data_stream_sink::partition_chunk_by_hash_arrays;
use crate::exec::pipeline::chunk_buffer_memory_manager::ChunkBufferMemoryManager;
use crate::exec::pipeline::driver_step::{DriverStep, publish_to_queue};
use crate::exec::pipeline::operator::InputConstructionOwner;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::runtime::mem_tracker::MemTracker;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::ExecutionResult;
use novarocks_types::SlotId;
use tracing::debug;

static NEXT_EXCHANGE_ID: AtomicUsize = AtomicUsize::new(1);
const LOCAL_EXCHANGE_NOTIFY_LOG_EVERY: u64 = 1024;
static LOCAL_EXCHANGE_NOTIFY_LOG_COUNT: AtomicU64 = AtomicU64::new(0);
// Notify on every push to avoid missed wakeups with edge-triggered signaling.
const LOCAL_EXCHANGE_NOTIFY_EVERY: u64 = 1;
static LOCAL_EXCHANGE_NOTIFY_COUNT: AtomicU64 = AtomicU64::new(0);

fn should_log_notify() -> bool {
    LOCAL_EXCHANGE_NOTIFY_LOG_COUNT
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(LOCAL_EXCHANGE_NOTIFY_LOG_EVERY)
}

fn should_notify_on_push() -> bool {
    if LOCAL_EXCHANGE_NOTIFY_EVERY <= 1 {
        LOCAL_EXCHANGE_NOTIFY_COUNT.fetch_add(1, Ordering::Relaxed);
        return true;
    }
    let every = LOCAL_EXCHANGE_NOTIFY_EVERY.max(2);
    LOCAL_EXCHANGE_NOTIFY_COUNT
        .fetch_add(1, Ordering::Relaxed)
        .is_multiple_of(every)
}

struct LocalExchangerState {
    partitions: Vec<VecDeque<Chunk>>,
    /// Consumers that have left, by consumer index.
    consumer_closed: Vec<bool>,
    /// Consumers still reading each partition.
    open_consumers: Vec<usize>,
}

#[derive(Clone)]
/// Partitioning strategies used by local exchange routing.
pub(crate) enum LocalExchangePartitionSpec {
    Single,
    InputSlotIds(Vec<SlotId>),
    CanonicalMapInputSlots(Vec<(SlotId, novarocks_type_contract::FunctionValueType)>),
    VariantGroupingInputSlots(Vec<(SlotId, novarocks_type_contract::FunctionValueType)>),
    HierarchicalInputSlotIds(Vec<(SlotId, novarocks_type_contract::FunctionValueType)>),
    /// Equal typed file occurrences on distinct contribution receivers have
    /// the same ordinal but different fragment-local slot identities.
    HierarchicalFileInput(novarocks_type_contract::FunctionValueType),
    ConditionalKey {
        applies: SlotId,
        keys: Vec<(SlotId, novarocks_type_contract::FunctionValueType)>,
    },
}

/// How a local exchange bounds the chunks it queues.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum LocalExchangeCapacity {
    /// Byte/row thresholds scaled by the producer count. A full queue
    /// applies backpressure until a consumer frees capacity.
    Buffered,
    /// Pure work handoff: at most `max_chunks` queued chunks in the whole
    /// exchange, independent of producer and consumer counts. A full queue
    /// only applies backpressure; it never spills.
    QueuedChunks { max_chunks: usize },
}

/// In-process exchange buffer that routes chunks by passthrough, broadcast, or partitioned policy.
///
/// Design: docs/adr/ADR-0162-in-memory-query-execution-boundary.md
pub(crate) struct LocalExchanger {
    inner: Arc<Mutex<LocalExchangerState>>,
    exchange_id: usize,
    partition_count: usize,
    consumer_count: usize,
    partition_spec: LocalExchangePartitionSpec,
    capacity: LocalExchangeCapacity,
    memory_manager: Arc<ChunkBufferMemoryManager>,
    source_observable: Arc<Observable>,
    sink_observable: Arc<Observable>,
    /// Notified once, when every consumer has left.
    closed_observable: Arc<Observable>,
    /// Partitions nobody reads any more; chunks routed to them are dropped.
    /// Set under `inner`, so the push path checks the exact state under that lock.
    closed_partitions: Vec<AtomicBool>,
    queue_tracker: OnceLock<Arc<MemTracker>>,
    remaining_producers: AtomicUsize,
    /// Chunks currently queued over all partitions; changed only under `inner`.
    queued_chunks: AtomicUsize,
    all_consumers_closed: AtomicBool,
    pushed_rows: Vec<AtomicU64>,
    popped_rows: Vec<AtomicU64>,
    pushed_chunks: Vec<AtomicU64>,
    popped_chunks: Vec<AtomicU64>,
}

#[allow(
    dead_code,
    reason = "The explicit constructor is retained for local-exchange integration tests."
)]
impl LocalExchanger {
    pub(crate) fn new(
        partition_count: usize,
        producer_count: usize,
        partition_spec: LocalExchangePartitionSpec,
    ) -> Arc<Self> {
        Self::new_with_limits(partition_count, producer_count, partition_spec, 1, i64::MAX)
    }

    /// Exchange whose consumers each read one partition, bounded by bytes and
    /// rows per producer.
    pub(crate) fn new_with_limits(
        partition_count: usize,
        producer_count: usize,
        partition_spec: LocalExchangePartitionSpec,
        buffer_mem_limit_per_driver: usize,
        max_buffered_rows: i64,
    ) -> Arc<Self> {
        let max_rows = if max_buffered_rows <= 0 {
            i64::MAX
        } else {
            max_buffered_rows
        };
        let partition_count = partition_count.max(1);
        let memory_manager = Arc::new(ChunkBufferMemoryManager::new(
            producer_count.max(1),
            buffer_mem_limit_per_driver.max(1) as i64,
            max_rows,
        ));
        Self::build(
            partition_count,
            partition_count,
            producer_count,
            partition_spec,
            LocalExchangeCapacity::Buffered,
            memory_manager,
        )
    }

    /// Work-handoff exchange: `consumer_count` consumers take whole chunks
    /// from one shared queue that holds at most `max_queued_chunks` chunks.
    /// Output carries no key ownership or order; the queue never spills.
    pub(crate) fn new_handoff(
        producer_count: usize,
        consumer_count: usize,
        max_queued_chunks: usize,
    ) -> Arc<Self> {
        // Bytes are still accounted for peaks and trackers, but only the chunk
        // count decides admission.
        let memory_manager = Arc::new(ChunkBufferMemoryManager::new(
            producer_count.max(1),
            i64::MAX,
            i64::MAX,
        ));
        Self::build(
            1,
            consumer_count.max(1),
            producer_count,
            LocalExchangePartitionSpec::Single,
            LocalExchangeCapacity::QueuedChunks {
                max_chunks: max_queued_chunks.max(1),
            },
            memory_manager,
        )
    }

    fn build(
        partition_count: usize,
        consumer_count: usize,
        producer_count: usize,
        partition_spec: LocalExchangePartitionSpec,
        capacity: LocalExchangeCapacity,
        memory_manager: Arc<ChunkBufferMemoryManager>,
    ) -> Arc<Self> {
        let partition_count = partition_count.max(1);
        let consumer_count = consumer_count.max(1);
        let exchange_id = NEXT_EXCHANGE_ID.fetch_add(1, Ordering::Relaxed);
        let pushed_rows = (0..partition_count)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let popped_rows = (0..partition_count)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let pushed_chunks = (0..partition_count)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let popped_chunks = (0..partition_count)
            .map(|_| AtomicU64::new(0))
            .collect::<Vec<_>>();
        let mut open_consumers = vec![0usize; partition_count];
        for consumer in 0..consumer_count {
            open_consumers[consumer % partition_count] += 1;
        }
        let closed_partitions = open_consumers
            .iter()
            .map(|open| AtomicBool::new(*open == 0))
            .collect();
        Arc::new(Self {
            inner: Arc::new(Mutex::new(LocalExchangerState {
                partitions: (0..partition_count).map(|_| VecDeque::new()).collect(),
                consumer_closed: vec![false; consumer_count],
                open_consumers,
            })),
            exchange_id,
            partition_count,
            consumer_count,
            partition_spec,
            capacity,
            memory_manager,
            source_observable: Arc::new(Observable::new()),
            sink_observable: Arc::new(Observable::new()),
            closed_observable: Arc::new(Observable::new()),
            closed_partitions,
            queue_tracker: OnceLock::new(),
            remaining_producers: AtomicUsize::new(producer_count.max(1)),
            queued_chunks: AtomicUsize::new(0),
            all_consumers_closed: AtomicBool::new(false),
            pushed_rows,
            popped_rows,
            pushed_chunks,
            popped_chunks,
        })
    }

    pub(crate) fn exchange_id(&self) -> usize {
        self.exchange_id
    }

    pub(crate) fn remaining_producers(&self) -> usize {
        self.remaining_producers.load(Ordering::Acquire)
    }

    /// Whether every consumer has left. Producers then stop: nothing they
    /// push can be read, so their sinks report finished.
    pub(crate) fn all_consumers_closed(&self) -> bool {
        self.all_consumers_closed.load(Ordering::Acquire)
    }

    /// Observable notified once every consumer has left.
    pub(crate) fn closed_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.closed_observable)
    }

    pub(crate) fn retains_encoded_partition_input(&self) -> bool {
        matches!(
            &self.partition_spec,
            LocalExchangePartitionSpec::CanonicalMapInputSlots(_)
                | LocalExchangePartitionSpec::VariantGroupingInputSlots(_)
                | LocalExchangePartitionSpec::HierarchicalInputSlotIds(_)
                | LocalExchangePartitionSpec::HierarchicalFileInput(_)
                | LocalExchangePartitionSpec::ConditionalKey { .. }
        )
    }

    pub(crate) const fn consumer_count(&self) -> usize {
        self.consumer_count
    }

    /// Consumer `consumer` leaves the exchange, whether at end of stream or
    /// because its pipeline ended early. Idempotent.
    ///
    /// A partition that no consumer reads any more drops its queued chunks
    /// and every chunk routed to it later. Hash partitions are
    /// never rerouted: another consumer does not own their keys. When the
    /// last consumer leaves, producers are woken so their sinks observe that
    /// they are finished.
    pub(crate) fn close_consumer(&self, consumer: usize) {
        let notify_sink = self.sink_observable.defer_notify();
        let notify_closed = self.closed_observable.defer_notify();
        let (discarded, all_closed) = {
            let mut guard = self.inner.lock().expect("local exchanger lock");
            let Some(closed) = guard.consumer_closed.get_mut(consumer) else {
                return;
            };
            if *closed {
                return;
            }
            *closed = true;
            let partition = consumer % self.partition_count;
            guard.open_consumers[partition] = guard.open_consumers[partition].saturating_sub(1);
            let mut discarded = VecDeque::new();
            if guard.open_consumers[partition] == 0
                && !self.closed_partitions[partition].swap(true, Ordering::AcqRel)
            {
                discarded = self.drain_partition_locked(&mut guard, partition);
                // Demand withdrawal changes routing even when a necessary
                // sibling still keeps the byte/row queue full. Publish that
                // exact transition once, as well as any capacity relief.
                notify_sink.arm();
            }
            let all_closed = self
                .closed_partitions
                .iter()
                .all(|closed| closed.load(Ordering::Acquire));
            (discarded, all_closed)
        };
        drop(discarded);
        if all_closed && !self.all_consumers_closed.swap(true, Ordering::AcqRel) {
            debug!(
                "LocalExchange all consumers closed: exchange_id={} consumers={}",
                self.exchange_id, self.consumer_count
            );
            notify_sink.arm();
            notify_closed.arm();
        }
    }

    fn drain_partition_locked(
        &self,
        guard: &mut LocalExchangerState,
        partition: usize,
    ) -> VecDeque<Chunk> {
        let queue = guard
            .partitions
            .get_mut(partition)
            .expect("local exchanger partition");
        let drained = std::mem::take(queue);
        for chunk in &drained {
            let bytes = i64::try_from(chunk.estimated_bytes()).unwrap_or(i64::MAX);
            let rows = i64::try_from(chunk.len()).unwrap_or(i64::MAX);
            self.memory_manager.update_memory_usage(-bytes, -rows);
        }
        self.queued_chunks
            .fetch_sub(drained.len(), Ordering::AcqRel);
        drained
    }

    fn partition_closed(&self, partition: usize) -> bool {
        self.closed_partitions
            .get(partition)
            .is_some_and(|closed| closed.load(Ordering::Acquire))
    }

    /// Whether the queue has reached its admission bound.
    fn capacity_full(&self) -> bool {
        match self.capacity {
            LocalExchangeCapacity::Buffered => self.memory_manager.is_full(),
            LocalExchangeCapacity::QueuedChunks { max_chunks } => {
                self.queued_chunks.load(Ordering::Acquire) >= max_chunks
            }
        }
    }

    pub(crate) fn finish_producer(&self) -> bool {
        let notify = self.source_observable.defer_notify();
        let mut current = self.remaining_producers.load(Ordering::Acquire);
        loop {
            if current == 0 {
                return true;
            }
            let next = current - 1;
            match self.remaining_producers.compare_exchange(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    if next == 0 {
                        debug!(
                            "LocalExchange all producers finished: exchange_id={} remaining_before={} remaining_after={}",
                            self.exchange_id, current, next
                        );
                        notify.arm();
                        return true;
                    }
                    return false;
                }
                Err(actual) => current = actual,
            }
        }
    }

    pub(crate) fn need_input(&self) -> bool {
        !self.all_consumers_closed() && !self.capacity_full()
    }

    #[cfg(test)]
    pub(crate) fn accept(
        self: &Arc<Self>,
        queue_tracker: Option<&Arc<MemTracker>>,
        chunk: Chunk,
    ) -> crate::runtime::task::ExecutionResult<()> {
        self.accept_with(queue_tracker, chunk, |chunk| self.partition_chunk(chunk))
    }
    pub(crate) fn accept_created(
        self: &Arc<Self>,
        queue_tracker: Option<&Arc<MemTracker>>,
        chunk: Chunk,
        factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        bypass_cursor: &mut usize,
    ) -> crate::runtime::task::ExecutionResult<()> {
        ctx.checkpoint()?;
        if chunk.is_empty() || self.all_consumers_closed() {
            return Ok(());
        }
        if self.partition_count <= 1
            && matches!(
                &self.partition_spec,
                LocalExchangePartitionSpec::Single | LocalExchangePartitionSpec::InputSlotIds(_)
            )
        {
            let mut chunk = chunk;
            if let Some(tracker) = queue_tracker {
                chunk.transfer_to(tracker);
            }
            return self.publish_partition(0, chunk, Some(ctx));
        }
        for (index, mut part) in
            self.partition_chunk_created(&chunk, factory, ctx, bypass_cursor)?
        {
            if part.is_empty() {
                continue;
            }
            if let Some(tracker) = queue_tracker {
                part.transfer_to(tracker);
            }
            self.publish_partition(index, part, Some(ctx))?;
        }
        Ok(())
    }
    #[cfg(test)]
    fn accept_with(
        self: &Arc<Self>,
        queue_tracker: Option<&Arc<MemTracker>>,
        chunk: Chunk,
        mut partition: impl FnMut(&Chunk) -> crate::runtime::task::ExecutionResult<Vec<(usize, Chunk)>>,
    ) -> crate::runtime::task::ExecutionResult<()> {
        if chunk.is_empty() || self.all_consumers_closed() {
            return Ok(());
        }
        if self.partition_count <= 1
            && matches!(
                &self.partition_spec,
                LocalExchangePartitionSpec::Single | LocalExchangePartitionSpec::InputSlotIds(_)
            )
        {
            let mut chunk = chunk;
            if let Some(tracker) = queue_tracker {
                chunk.transfer_to(tracker);
            }
            self.push_chunk_to_partition(0, chunk);
            return Ok(());
        }
        let partitioned = partition(&chunk)?;
        for (idx, mut part_chunk) in partitioned {
            if part_chunk.is_empty() {
                continue;
            }
            if let Some(tracker) = queue_tracker {
                part_chunk.transfer_to(tracker);
            }
            self.push_chunk_to_partition(idx, part_chunk);
        }
        Ok(())
    }

    pub(crate) fn observe_partition_drain(
        &self,
        partition: usize,
    ) -> crate::exec::pipeline::shape::SourceDrain {
        use crate::exec::pipeline::{
            shape::SourceDrain,
            step::{WaitFact, WaitReason},
        };
        let observable = self.source_observable();
        let observed_generation = observable.generation();
        let guard = self.inner.lock().expect("local exchanger lock");
        if !guard.partitions[partition].is_empty() {
            return SourceDrain::Intake;
        }
        if self.remaining_producers.load(Ordering::Acquire) == 0 {
            return SourceDrain::Finished;
        }
        SourceDrain::Wait {
            fact: WaitFact {
                reason: WaitReason::Input,
                observable,
                observed_generation,
                deadline: None,
            },
            retained_work: false,
        }
    }

    pub(crate) fn next_chunk(&self, partition: usize) -> crate::exec::pipeline::shape::SourceRead {
        self.read_chunk_from_partition(partition)
    }

    #[cfg(test)]
    pub(crate) fn pop_chunk(&self, partition: usize) -> Option<Chunk> {
        match self.next_chunk(partition) {
            crate::exec::pipeline::shape::SourceRead::Chunk(chunk) => Some(chunk),
            _ => None,
        }
    }

    pub(crate) fn source_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.source_observable)
    }

    pub(crate) fn sink_observable(&self) -> Arc<Observable> {
        Arc::clone(&self.sink_observable)
    }

    pub(crate) fn is_done(&self, partition: usize) -> bool {
        if self.remaining_producers.load(Ordering::Acquire) != 0 {
            return false;
        }
        let in_memory_empty = {
            let guard = self.inner.lock().expect("local exchanger lock");
            guard
                .partitions
                .get(partition)
                .expect("local exchanger partition")
                .is_empty()
        };
        if !in_memory_empty {
            return false;
        }
        true
    }

    pub(crate) fn partition_buffered_chunks(&self, partition: usize) -> Option<(usize, usize)> {
        let guard = self.inner.lock().expect("local exchanger lock");
        let buffered = guard.partitions.get(partition).map(|buf| buf.len())?;
        Some((buffered, self.remaining_producers()))
    }

    pub(crate) fn stats_snapshot(&self) -> LocalExchangeStats {
        let guard = self.inner.lock().expect("local exchanger lock");
        let mut partitions = Vec::with_capacity(guard.partitions.len());
        for idx in 0..guard.partitions.len() {
            let pushed_rows = self
                .pushed_rows
                .get(idx)
                .map(|v| v.load(Ordering::Relaxed))
                .unwrap_or(0);
            let popped_rows = self
                .popped_rows
                .get(idx)
                .map(|v| v.load(Ordering::Relaxed))
                .unwrap_or(0);
            let pushed_chunks = self
                .pushed_chunks
                .get(idx)
                .map(|v| v.load(Ordering::Relaxed))
                .unwrap_or(0);
            let popped_chunks = self
                .popped_chunks
                .get(idx)
                .map(|v| v.load(Ordering::Relaxed))
                .unwrap_or(0);
            let buffered_chunks = guard.partitions.get(idx).map(|buf| buf.len()).unwrap_or(0);
            partitions.push(LocalExchangePartitionStats {
                partition: idx,
                pushed_rows,
                popped_rows,
                pushed_chunks,
                popped_chunks,
                buffered_chunks,
            });
        }
        LocalExchangeStats {
            exchange_id: self.exchange_id,
            remaining_producers: self.remaining_producers(),
            partitions,
        }
    }

    pub(crate) fn queue_mem_tracker(&self, state: &RuntimeState) -> Option<Arc<MemTracker>> {
        let root = state.mem_tracker()?;
        let tracker = self.queue_tracker.get_or_init(|| {
            let label = format!("local_exchange_queue_{}", self.exchange_id);
            MemTracker::new_child(label, &root)
        });
        Some(Arc::clone(tracker))
    }

    fn partition_chunk_created(
        &self,
        chunk: &Chunk,
        factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
        control: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        bypass_cursor: &mut usize,
    ) -> ExecutionResult<Vec<(usize, Chunk)>> {
        let partitioned = match &self.partition_spec {
            LocalExchangePartitionSpec::InputSlotIds(slots) => {
                let arrays = slots
                    .iter()
                    .map(|slot| chunk.column_by_slot_id(*slot))
                    .collect::<Result<Vec<_>, _>>()?;
                super::data_stream_sink::partition_chunk_by_hash_arrays_created(
                    chunk,
                    &arrays,
                    |column| {
                        let slot = slots.get(column).ok_or_else(|| {
                            crate::runtime::task::ExecutionFailure::from_domain(
                                LocalPartitionContract,
                            )
                        })?;
                        chunk
                            .chunk_schema()
                            .slot(*slot)
                            .map(|signed| signed.field_schema().value_type())
                            .ok_or_else(|| {
                                crate::runtime::task::ExecutionFailure::from_domain(
                                    LocalPartitionContract,
                                )
                            })
                    },
                    self.partition_count,
                    false,
                    factory,
                    &|| control.checkpoint(),
                )?
            }
            LocalExchangePartitionSpec::CanonicalMapInputSlots(slots)
            | LocalExchangePartitionSpec::VariantGroupingInputSlots(slots)
            | LocalExchangePartitionSpec::HierarchicalInputSlotIds(slots) => {
                return self.partition_typed_keys(
                    chunk,
                    slots,
                    None,
                    bypass_cursor,
                    factory,
                    control,
                );
            }
            LocalExchangePartitionSpec::HierarchicalFileInput(ty) => {
                let slot = chunk
                    .chunk_schema()
                    .slots()
                    .first()
                    .ok_or_else(|| {
                        crate::runtime::task::ExecutionFailure::from_domain(LocalPartitionContract)
                    })?
                    .slot_id();
                return self.partition_typed_keys(
                    chunk,
                    &[(slot, ty.clone())],
                    None,
                    bypass_cursor,
                    factory,
                    control,
                );
            }
            LocalExchangePartitionSpec::ConditionalKey { applies, keys } => {
                return self.partition_typed_keys(
                    chunk,
                    keys,
                    Some(*applies),
                    bypass_cursor,
                    factory,
                    control,
                );
            }
            LocalExchangePartitionSpec::Single => {
                return Err(crate::runtime::task::ExecutionFailure::from_domain(
                    LocalPartitionContract,
                ));
            }
        };
        Ok(partitioned.into_iter().enumerate().collect())
    }

    fn partition_typed_keys(
        &self,
        chunk: &Chunk,
        slots: &[(SlotId, novarocks_type_contract::FunctionValueType)],
        applies: Option<SlotId>,
        bypass_cursor: &mut usize,
        factory: &dyn crate::exec::pipeline::operator::InputConstructionFactory,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<Vec<(usize, Chunk)>> {
        use crate::exec::hash_table::partition_keys::{
            exchange_v1_hashes_observed, exchange_v2_hashes_observed, require_non_null_keys,
            source_key_owner, variant_tuple_hashes_observed,
        };
        use crate::exec::pipeline::operator::ConstructionFailure;
        use crate::runtime::task::ExecutionFailure;
        use arrow::array::{Array, ArrayRef, BooleanArray};
        use novarocks_type_contract::{FunctionValueType, PartitionHashDomain};
        use novarocks_value_arrays::reachability::ReachableRows;
        let original_owner = factory.begin_input_construction(chunk)?;
        let owner = source_key_owner(chunk, original_owner.as_ref())?;
        let request = |layout: Result<std::alloc::Layout, std::alloc::LayoutError>| -> crate::runtime::task::ExecutionResult<()> {
            owner.request(layout.map_err(|_| ConstructionFailure::from(
                novarocks_type_contract::owned_resources::layout::LayoutResourceError::Arithmetic))?)?;
            Ok(())
        };
        request(std::alloc::Layout::array::<usize>(chunk.len()))?;
        let mut selected = Vec::new();
        selected.try_reserve_exact(chunk.len()).map_err(|source| {
            ExecutionFailure::from_domain(novarocks_value_arrays::ValueError::Allocation {
                requested: chunk.len().saturating_mul(size_of::<usize>()),
                source,
            })
        })?;
        let mask = applies
            .map(|slot| chunk.column_by_slot_id(slot))
            .transpose()?;
        let mask = mask
            .as_ref()
            .map(|array| {
                array
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .ok_or_else(|| ExecutionFailure::from_domain(LocalPartitionContract))
            })
            .transpose()?;
        let canonical_map = matches!(
            &self.partition_spec,
            LocalExchangePartitionSpec::CanonicalMapInputSlots(_)
        );
        let variant_grouping = matches!(
            &self.partition_spec,
            LocalExchangePartitionSpec::VariantGroupingInputSlots(_)
        );
        let position_file = matches!(
            &self.partition_spec,
            LocalExchangePartitionSpec::HierarchicalFileInput(_)
        );
        for row in 0..chunk.len() {
            if row.is_multiple_of(256) {
                ctx.checkpoint()?;
            }
            if mask.is_none_or(|mask| !mask.is_null(row) && mask.value(row)) {
                selected.push(row);
            }
        }
        let (control, conversions) = ctx.value_conversion_scope();
        let checkpoint = || match control.error() {
            Some(original) => Err(original),
            None if control.is_stopped() => {
                Err(novarocks_functions::KernelFailure::Cancelled.into())
            }
            None => Ok(()),
        };
        let hashes = if selected.is_empty() {
            None
        } else {
            request(std::alloc::Layout::array::<ArrayRef>(slots.len()))?;
            request(std::alloc::Layout::array::<FunctionValueType>(slots.len()))?;
            let arrays = slots
                .iter()
                .map(|(slot, _)| chunk.column_by_slot_id(*slot))
                .collect::<Result<Vec<_>, _>>()?;
            let types = slots
                .iter()
                .map(|(slot, expected)| {
                    let signed = chunk
                        .chunk_schema()
                        .slot(*slot)
                        .ok_or_else(|| ExecutionFailure::from_domain(LocalPartitionContract))?;
                    // A ChangeEvent envelope may allow NULL at the file root.
                    // Hashing uses the required shard file type, which still rejects a NULL row.
                    let matches = if position_file {
                        signed.field_schema().kind() == expected.value_type().kind()
                            && signed.data_type() == expected.data_type()
                    } else {
                        signed.field_schema().value_type() == expected.value_type()
                    };
                    if !matches {
                        return Err(ExecutionFailure::from_domain(LocalPartitionContract));
                    }
                    Ok(expected.clone())
                })
                .collect::<Result<Vec<_>, _>>()?;
            let rows = ReachableRows::indices(chunk.len(), &selected);
            if applies.is_some() {
                require_non_null_keys(&arrays, &types, &rows, &checkpoint)?;
            }
            let hash_row = if canonical_map {
                exchange_v2_hashes_observed
            } else if variant_grouping {
                variant_tuple_hashes_observed
            } else {
                exchange_v1_hashes_observed
            };
            Some(hash_row(
                &arrays,
                &types,
                &rows,
                conversions,
                owner.as_ref(),
                &checkpoint,
            )?)
        };
        request(std::alloc::Layout::array::<Vec<u32>>(self.partition_count))?;
        request(std::alloc::Layout::array::<usize>(self.partition_count))?;
        request(std::alloc::Layout::array::<usize>(chunk.len()))?;
        let mut destinations = Vec::with_capacity(chunk.len());
        let mut counts = vec![0usize; self.partition_count];
        for row in 0..chunk.len() {
            if row.is_multiple_of(256) {
                checkpoint()?;
            }
            let hash = hashes.as_ref().and_then(|batch| {
                if variant_grouping && !batch.is_matchable(row) {
                    None
                } else {
                    batch.as_slice()[row]
                }
            });
            let partition = if let Some(hash) = hash {
                let hash = if canonical_map {
                    hash
                } else {
                    PartitionHashDomain::DriverV1.mix(hash)
                };
                (hash % self.partition_count as u64) as usize
            } else if canonical_map {
                return Err(ExecutionFailure::from_domain(LocalPartitionContract));
            } else {
                super::data_stream_sink::next_partition_destination(
                    bypass_cursor,
                    self.partition_count,
                )
            };
            destinations.push(partition);
            counts[partition] += 1;
        }
        let mut partition_rows = Vec::with_capacity(self.partition_count);
        for count in counts {
            request(std::alloc::Layout::array::<u32>(count))?;
            partition_rows.push(Vec::with_capacity(count));
        }
        for (row, partition) in destinations.into_iter().enumerate() {
            partition_rows[partition].push(
                u32::try_from(row)
                    .map_err(|_| ExecutionFailure::from_domain(LocalPartitionContract))?,
            );
        }
        request(std::alloc::Layout::array::<(usize, Chunk)>(
            self.partition_count,
        ))?;
        let mut result = Vec::with_capacity(self.partition_count);
        for (partition, rows) in partition_rows.into_iter().enumerate() {
            if !rows.is_empty() {
                let output = super::data_stream_sink::take_partition_rows_created(
                    chunk,
                    &rows,
                    factory,
                    &checkpoint,
                )?;
                result.push((partition, output));
            }
        }
        Ok(result)
    }

    #[cfg(test)]
    fn partition_chunk(
        &self,
        chunk: &Chunk,
    ) -> crate::runtime::task::ExecutionResult<Vec<(usize, Chunk)>> {
        let partitioned = match &self.partition_spec {
            LocalExchangePartitionSpec::InputSlotIds(slot_ids) => {
                let mut arrays = Vec::with_capacity(slot_ids.len());
                for slot_id in slot_ids {
                    arrays.push(chunk.column_by_slot_id(*slot_id)?);
                }
                partition_chunk_by_hash_arrays(chunk, &arrays, self.partition_count, false)?
            }
            LocalExchangePartitionSpec::Single
            | LocalExchangePartitionSpec::CanonicalMapInputSlots(_)
            | LocalExchangePartitionSpec::VariantGroupingInputSlots(_)
            | LocalExchangePartitionSpec::HierarchicalInputSlotIds(_)
            | LocalExchangePartitionSpec::HierarchicalFileInput(_)
            | LocalExchangePartitionSpec::ConditionalKey { .. } => {
                return Err(crate::runtime::task::ExecutionFailure::from_domain(
                    LocalPartitionContract,
                ));
            }
        };
        Ok(partitioned.into_iter().enumerate().collect())
    }

    fn read_chunk_from_partition(
        &self,
        partition: usize,
    ) -> crate::exec::pipeline::shape::SourceRead {
        use crate::exec::pipeline::shape::SourceRead;
        let notify = self.sink_observable.defer_notify();
        let mut popped_rows = 0u64;
        let mut popped_chunks = 0u64;
        let mut has_chunk = false;
        let mut notify_sink = false;
        let chunk = {
            let mut guard = self.inner.lock().expect("local exchanger lock");
            let was_full = self.capacity_full();
            let queue = guard
                .partitions
                .get_mut(partition)
                .expect("local exchanger partition");
            let chunk = queue.pop_front();
            if let Some(ref c) = chunk {
                let bytes = i64::try_from(c.estimated_bytes()).unwrap_or(i64::MAX);
                let rows = i64::try_from(c.len()).unwrap_or(i64::MAX);
                self.memory_manager.update_memory_usage(-bytes, -rows);
                self.queued_chunks.fetch_sub(1, Ordering::AcqRel);
                has_chunk = true;
                popped_rows = c.len() as u64;
                popped_chunks = 1;
            }
            let is_full = self.capacity_full();
            if was_full && !is_full {
                notify_sink = true;
            }
            match chunk {
                Some(chunk) => SourceRead::Chunk(chunk),
                None if self.remaining_producers.load(Ordering::Acquire) == 0 => {
                    SourceRead::Finished
                }
                None => SourceRead::Pending,
            }
        };
        if notify_sink {
            notify.arm();
        }
        if has_chunk {
            if let Some(counter) = self.popped_rows.get(partition) {
                counter.fetch_add(popped_rows, Ordering::Relaxed);
            }
            if let Some(counter) = self.popped_chunks.get(partition) {
                counter.fetch_add(popped_chunks, Ordering::Relaxed);
            }
        }
        chunk
    }

    #[cfg(test)]
    fn push_chunk_to_partition(&self, partition: usize, chunk: Chunk) {
        self.publish_partition(partition, chunk, None).unwrap();
    }

    fn publish_partition(
        &self,
        partition: usize,
        chunk: Chunk,
        step: Option<&DriverStep<'_>>,
    ) -> ExecutionResult<()> {
        let notify = self.source_observable.defer_notify();
        let row_count = chunk.len();
        let bytes = i64::try_from(chunk.estimated_bytes()).unwrap_or(i64::MAX);
        let rows = i64::try_from(row_count).unwrap_or(i64::MAX);
        let (notify_source, buffered_after) = {
            let mut guard = self.inner.lock().expect("local exchanger lock");
            if self.partition_closed(partition) {
                // Nobody reads this partition any more; late pushes must not refill it.
                drop(guard);
                drop(chunk);
                return Ok(());
            }
            let queue = guard
                .partitions
                .get_mut(partition)
                .expect("local exchanger partition");
            let was_empty = queue.is_empty();
            publish_to_queue(step, queue, chunk)?;
            self.queued_chunks.fetch_add(1, Ordering::AcqRel);
            self.memory_manager.update_memory_usage(bytes, rows);
            (was_empty, queue.len())
        };
        if let Some(counter) = self.pushed_rows.get(partition) {
            counter.fetch_add(row_count as u64, Ordering::Relaxed);
        }
        if let Some(counter) = self.pushed_chunks.get(partition) {
            counter.fetch_add(1, Ordering::Relaxed);
        }
        if notify_source || should_notify_on_push() {
            if should_log_notify() {
                debug!(
                    "LocalExchange notify source: exchange_id={} partition={} buffered_chunks={} remaining_producers={}",
                    self.exchange_id,
                    partition,
                    buffered_after,
                    self.remaining_producers.load(Ordering::Acquire)
                );
            }
            notify.arm();
        }
        Ok(())
    }
}

/// Per-partition queue statistics reported by local exchange.
pub(crate) struct LocalExchangePartitionStats {
    pub partition: usize,
    pub pushed_rows: u64,
    pub popped_rows: u64,
    pub pushed_chunks: u64,
    pub popped_chunks: u64,
    pub buffered_chunks: usize,
}

/// Aggregated local-exchange queue and memory statistics.
pub(crate) struct LocalExchangeStats {
    pub exchange_id: usize,
    pub remaining_producers: usize,
    pub partitions: Vec<LocalExchangePartitionStats>,
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::datatypes::Schema;

    use crate::exec::chunk::ChunkSchema;

    fn exchanger() -> Arc<LocalExchanger> {
        LocalExchanger::new(1, 1, LocalExchangePartitionSpec::Single)
    }

    fn int_chunk(value: i32) -> Chunk {
        use arrow::array::{ArrayRef, Int32Array};
        use arrow::datatypes::{DataType, Field};
        use arrow::record_batch::RecordBatch;
        let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
        let array = Arc::new(Int32Array::from(vec![value])) as ArrayRef;
        let batch = RecordBatch::try_new(schema, vec![array]).expect("record batch");
        let chunk_schema = ChunkSchema::try_ref_from_schema_and_slot_ids(
            batch.schema().as_ref(),
            &[SlotId::new(1)],
        )
        .expect("chunk schema");
        Chunk::new_with_chunk_schema(batch, chunk_schema)
    }

    #[test]
    fn closed_hash_partition_drops_late_chunks_without_rerouting() {
        let exchanger = LocalExchanger::new_with_limits(
            2,
            1,
            LocalExchangePartitionSpec::InputSlotIds(vec![SlotId::new(1)]),
            1 << 30,
            -1,
        );
        let queued = int_chunk(1);
        let queued_array = Arc::downgrade(&queued.columns()[0]);
        exchanger.push_chunk_to_partition(1, queued);
        assert!(queued_array.upgrade().is_some());
        exchanger.close_consumer(1);
        assert!(
            queued_array.upgrade().is_none(),
            "closing releases the queued Arrow owner"
        );
        assert_eq!(
            exchanger
                .partition_buffered_chunks(1)
                .map(|(chunks, _)| chunks),
            Some(0)
        );

        // Late pushes for the closed partition are dropped; the
        // partition's keys are not handed to the other consumer.
        let late = int_chunk(2);
        let late_array = Arc::downgrade(&late.columns()[0]);
        exchanger.push_chunk_to_partition(1, late);
        assert!(
            late_array.upgrade().is_none(),
            "late pushes release their Arrow owner"
        );
        assert_eq!(
            exchanger
                .partition_buffered_chunks(1)
                .map(|(chunks, _)| chunks),
            Some(0)
        );
        exchanger.push_chunk_to_partition(0, int_chunk(3));
        assert_eq!(
            exchanger
                .partition_buffered_chunks(0)
                .map(|(chunks, _)| chunks),
            Some(1)
        );
        assert!(!exchanger.all_consumers_closed());
        assert!(exchanger.need_input());

        exchanger.close_consumer(0);
        assert!(exchanger.all_consumers_closed());
        assert!(!exchanger.need_input());
        assert_eq!(
            exchanger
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
            .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
            .unwrap();
        let control = crate::runtime::runtime_state::RuntimeErrorState::default();
        let mut turn = DriverTurn::new(NonZeroU64::MIN);
        let mut conversions = ValueConversionContext::default();
        let step =
            DriverStep::new(&control, &mut turn, &mut conversions).with_memory_scope(Some(&scope));
        let exchanger = LocalExchanger::new_with_limits(
            2,
            1,
            LocalExchangePartitionSpec::InputSlotIds(vec![SlotId::new(1)]),
            1 << 30,
            -1,
        );
        exchanger
            .publish_partition(0, int_chunk(17), Some(&step))
            .unwrap();
        exchanger.close_consumer(1);
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1024, 8).unwrap();
        scope
            .run(|| {
                let backing = unsafe { allocator.alloc(layout) };
                assert!(!backing.is_null());
                exchanger
                    .publish_partition(1, int_chunk(19), Some(&step))
                    .unwrap();
                assert_eq!(attempt.status(), MemoryLimitStatus::Open);
                assert_eq!(query.accounted_bytes(), 0);
                let failure = exchanger
                    .publish_partition(0, int_chunk(23), Some(&step))
                    .unwrap_err();
                use novarocks_execution_contract::failure::{FailureProjection, memory_reason};
                assert_eq!(
                    failure.failure_fact().reason(),
                    memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
                );
                unsafe { allocator.dealloc(backing, layout) };
            })
            .unwrap();
        let first = exchanger.pop_chunk(0).unwrap();
        assert_eq!(
            first.columns()[0]
                .as_any()
                .downcast_ref::<arrow::array::Int32Array>()
                .unwrap()
                .value(0),
            17
        );
        assert!(exchanger.pop_chunk(0).is_none());
        assert!(exchanger.pop_chunk(1).is_none());
        assert_eq!(query.accounted_bytes(), 0);
    }

    #[test]
    fn natural_end_of_one_consumer_does_not_close_a_shared_handoff_queue() {
        let exchanger = LocalExchanger::new_handoff(1, 3, 4);
        exchanger.close_consumer(0);
        exchanger.close_consumer(0);
        exchanger.close_consumer(1);
        assert!(
            !exchanger.all_consumers_closed(),
            "two of three consumers left, and a repeated close counts once"
        );
        exchanger.close_consumer(2);
        assert!(exchanger.all_consumers_closed());
    }

    #[test]
    fn observable_identity_is_stable_for_the_exchanger_lifetime() {
        let exchanger = exchanger();
        let source = exchanger.source_observable();
        let sink = exchanger.sink_observable();

        assert!(Arc::ptr_eq(&source, &exchanger.source_observable()));
        assert!(Arc::ptr_eq(&sink, &exchanger.sink_observable()));
        assert!(!Arc::ptr_eq(&source, &sink));
    }
}

#[derive(Debug)]
struct LocalPartitionContract;
impl std::fmt::Display for LocalPartitionContract {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("local exchange partition spec missing")
    }
}
impl std::error::Error for LocalPartitionContract {}
impl novarocks_failure_types::FailureProjection for LocalPartitionContract {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact};
        FailureFact::new(
            FailureClass::Invariant,
            crate::runtime::task::ExecutionReason::LocalPartitionContract.reason(),
        )
    }
}

#[cfg(test)]
mod hierarchical_tests {
    use super::*;
    use crate::exec::{
        hash_table::partition_keys::exchange_v1_hashes_observed,
        pipeline::driver_step::{DriverStep, DriverTurn},
    };
    use arrow::{
        array::{ArrayRef, Int32Array},
        datatypes::DataType,
    };
    use novarocks_type_contract::{FunctionValueType, PartitionHashDomain};
    use novarocks_value_arrays::{decode::ValueConversionContext, reachability::ReachableRows};
    use std::collections::{HashMap, HashSet};

    fn with_test_step<T>(rt: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
        let control = rt.error_state();
        let mut work = DriverTurn::new(std::num::NonZeroU64::MIN);
        action(&mut DriverStep::new(
            &control,
            &mut work,
            &mut ValueConversionContext::default(),
        ))
    }
    fn input(keys: Vec<i32>) -> Chunk {
        let rows = keys.len();
        crate::exec::chunk::typed_fixture::columns(
            &["key"],
            &[SlotId::new(1)],
            &[FunctionValueType::new(DataType::Int32, false)],
            vec![Arc::new(Int32Array::from(keys)) as ArrayRef],
            rows,
        )
    }
    #[test]
    fn ordinary_v2_driver_shuffle_keeps_reordered_map_rows_together() {
        use arrow::array::Int64Array;

        let (source, ty) = crate::exec::chunk::typed_fixture::reordered_map_keys();
        let rt = RuntimeState::default();
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            MemTracker::new_root("MAP driver partition fixture"),
            rt.error_state(),
        ).unwrap();
        let exchanger = LocalExchanger::new_with_limits(
            127,
            3,
            LocalExchangePartitionSpec::CanonicalMapInputSlots(vec![(SlotId::new(1), ty)]),
            1 << 30,
            -1,
        );
        let mut bypass = 0;
        let rows = with_test_step(&rt, |ctx| {
            exchanger.partition_chunk_created(&source, factory.as_ref(), ctx, &mut bypass)
        })
        .unwrap();
        assert_eq!(bypass, 0);
        let groups = rows
            .iter()
            .filter(|(_, chunk)| !chunk.is_empty())
            .map(|(_, chunk)| {
                chunk.columns()[1]
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
            })
            .collect::<Vec<_>>();
        assert!(groups.iter().any(|group| group.starts_with(&[0, 1])));
        assert_eq!(
            groups.iter().map(|group| group.len()).sum::<usize>(),
            source.len()
        );
    }

    #[test]
    fn variant_driver_shuffle_spreads_independent_occurrences_and_keeps_each_row_intact() {
        let (keys, ty) = crate::exec::hash_table::partition_keys::variant_partition_fixture();
        let source = crate::exec::chunk::typed_fixture::columns(
            &["key", "payload"],
            &[SlotId::new(1), SlotId::new(2)],
            &[ty.clone(), FunctionValueType::new(DataType::Int32, false)],
            vec![keys, Arc::new(Int32Array::from(vec![0, 1, 2, 3, 4, 5]))],
            6,
        );
        let runtime = RuntimeState::default();
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
            MemTracker::new_root("Variant driver partition fixture"),
            runtime.error_state(),
        ).unwrap();
        let exchanger = LocalExchanger::new_with_limits(
            3,
            1,
            LocalExchangePartitionSpec::VariantGroupingInputSlots(vec![(SlotId::new(1), ty)]),
            1 << 30,
            -1,
        );
        let mut cursor = 0;
        for expected_nans in [(0, 1), (2, 0)] {
            // Reuse the identical Arrow input and logical row coordinates.
            let parts = with_test_step(&runtime, |step| {
                exchanger.partition_chunk_created(&source, factory.as_ref(), step, &mut cursor)
            })
            .unwrap();
            let mut routes = [None; 6];
            for (partition, chunk) in parts {
                let payload = chunk.columns()[1]
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                for &row in payload.values() {
                    assert!(routes[row as usize].replace(partition).is_none());
                }
            }
            assert!(routes.iter().all(Option::is_some));
            assert_eq!(routes[0], routes[1]);
            assert_eq!((routes[2].unwrap(), routes[3].unwrap()), expected_nans);
        }
    }

    #[test]
    fn instance_and_driver_levels_keep_one_author_and_use_multiple_drivers() {
        let rt = RuntimeState::default();
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(), MemTracker::new_root("two-level partition fixture"),rt.error_state()).unwrap();
        let source = input((0..1024).collect());
        let owner = factory.begin_input_construction(&source).unwrap();
        let hashes = exchange_v1_hashes_observed(
            source.columns(),
            &[FunctionValueType::new(DataType::Int32, false)],
            &ReachableRows::all(source.len()),
            &mut ValueConversionContext::default(),
            owner.as_ref(),
            &|| Ok(()),
        )
        .unwrap();
        for (instances, drivers) in [(4, 4), (4, 2), (3, 4)] {
            let mut authors = HashMap::new();
            let mut coverage = vec![HashSet::new(); instances];
            for (instance, instance_coverage) in coverage.iter_mut().enumerate() {
                let exchanger = LocalExchanger::new_with_limits(
                    drivers,
                    4,
                    LocalExchangePartitionSpec::HierarchicalInputSlotIds(vec![(
                        SlotId::new(1),
                        FunctionValueType::new(DataType::Int32, false),
                    )]),
                    1 << 30,
                    -1,
                );
                let keys = (0..1024)
                    .filter(|&key| {
                        PartitionHashDomain::InstanceV1.mix(hashes.as_slice()[key].unwrap())
                            % instances as u64
                            == instance as u64
                    })
                    .map(|key| key as i32)
                    .collect::<Vec<_>>();
                for _producer in 0..4 {
                    let chunk = input(keys.clone());
                    let mut cursor = 0;
                    let parts = with_test_step(&rt, |ctx| {
                        exchanger.partition_chunk_created(
                            &chunk,
                            factory.as_ref(),
                            ctx,
                            &mut cursor,
                        )
                    })
                    .unwrap();
                    for (driver, part) in parts {
                        instance_coverage.insert(driver);
                        for &key in part.columns()[0]
                            .as_any()
                            .downcast_ref::<Int32Array>()
                            .unwrap()
                            .values()
                        {
                            if let Some(author) = authors.insert(key, (instance, driver)) {
                                assert_eq!(author, (instance, driver));
                            }
                        }
                    }
                }
            }
            assert_eq!(authors.len(), 1024);
            assert!(coverage.iter().all(|drivers| drivers.len() > 1));
        }
    }
    #[test]
    fn conditional_local_uses_explicit_l_when_actual_string_is_dictionary() {
        use arrow::array::{BooleanArray, DictionaryArray, StringArray};
        use arrow::datatypes::Int32Type;
        let rt = RuntimeState::default();
        let frozen = FunctionValueType::new(DataType::Utf8View, true);
        let dictionary = Arc::new(
            DictionaryArray::<Int32Type>::try_new(
                Int32Array::from(vec![0, 1]),
                Arc::new(StringArray::from(vec![Some("matched"), None])) as ArrayRef,
            )
            .unwrap(),
        ) as ArrayRef;
        let source = crate::exec::hash_table::partition_keys::typed_encoded_tuple_fixture(
            &["key", "applies"],
            &[SlotId::new(1), SlotId::new(2)],
            &[
                frozen.clone(),
                FunctionValueType::new(DataType::Boolean, false),
            ],
            vec![dictionary, Arc::new(BooleanArray::from(vec![true, false]))],
            2,
        );
        let factory = crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
            crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),MemTracker::new_root("local frozen L fixture"),rt.error_state()).unwrap();
        let exchanger = LocalExchanger::new_with_limits(
            4,
            1,
            LocalExchangePartitionSpec::ConditionalKey {
                applies: SlotId::new(2),
                keys: vec![(SlotId::new(1), frozen)],
            },
            1 << 30,
            -1,
        );
        let mut cursor = 0;
        let output = with_test_step(&rt, |ctx| {
            exchanger.partition_chunk_created(&source, factory.as_ref(), ctx, &mut cursor)
        })
        .unwrap();
        assert_eq!(
            output.iter().map(|(_, chunk)| chunk.len()).sum::<usize>(),
            2
        );
        assert_eq!(
            cursor, 1,
            "excluded dictionary NULL follows the explicit bypass stream"
        );
    }
}
