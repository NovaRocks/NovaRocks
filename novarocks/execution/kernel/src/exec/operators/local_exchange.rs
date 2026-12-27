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
//! - Types: `LocalExchangePartitionSpec`, `LocalExchange`, `LocalExchangePartitionStats`, `LocalExchangeStats`.
//!
//! Current limitations:
//! - Implements only the execution semantics currently wired by novarocks plan lowering and pipeline builder.
//! - Unsupported states should be surfaced as explicit runtime errors instead of fallback behavior.

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
#[cfg(test)]
use crate::runtime::runtime_state::RuntimeState;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use crate::exec::chunk::Chunk;
#[cfg(test)]
use crate::exec::operators::data_stream_sink::partition_chunk_by_hash_arrays;
use crate::exec::pipeline::chunk_buffer_memory_manager::{ChunkBufferMemoryManager, QueuedChunk};
use crate::exec::pipeline::driver_step::DriverStep;
use crate::exec::pipeline::operator::InputConstructionOwner;
use crate::exec::pipeline::schedule::observer::Observable;

use crate::runtime::task::ExecutionResult;
use novarocks_local_program::SlotId;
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

struct LocalExchangeState {
    partitions: Vec<VecDeque<QueuedChunk>>,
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
    CanonicalMapInputSlots(Vec<(SlotId, novarocks_scalar_types::FunctionValueType)>),
    VariantGroupingInputSlots(Vec<(SlotId, novarocks_scalar_types::FunctionValueType)>),
    HierarchicalInputSlotIds(Vec<(SlotId, novarocks_scalar_types::FunctionValueType)>),
    /// Equal typed file occurrences on distinct contribution receivers have
    /// the same ordinal but different fragment-local slot identities.
    HierarchicalFileInput(novarocks_scalar_types::FunctionValueType),
    ConditionalKey {
        applies: SlotId,
        keys: Vec<(SlotId, novarocks_scalar_types::FunctionValueType)>,
    },
}

/// In-process exchange buffer that routes chunks by passthrough, broadcast, or partitioned policy.
///
/// Design: docs/adr/ADR-0162-in-memory-query-execution-boundary.md
pub(crate) struct LocalExchange {
    inner: Arc<Mutex<LocalExchangeState>>,
    exchange_id: usize,
    partition_count: usize,
    consumer_count: usize,
    partition_spec: LocalExchangePartitionSpec,
    memory_manager: ChunkBufferMemoryManager,
    source_observable: Arc<Observable>,
    sink_observable: Arc<Observable>,
    /// Notified once, when every consumer has left.
    closed_observable: Arc<Observable>,
    /// Partitions nobody reads any more; chunks routed to them are dropped.
    /// Set under `inner`, so the push path checks the exact state under that lock.
    closed_partitions: Vec<AtomicBool>,

    remaining_producers: AtomicUsize,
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
impl LocalExchange {
    #[cfg(test)]
    pub(crate) fn new(
        partition_count: usize,
        producer_count: usize,
        partition_spec: LocalExchangePartitionSpec,
    ) -> Arc<Self> {
        Self::with_watermark(partition_count, producer_count, partition_spec, 1)
    }

    /// Consumers own distinct partitions sharing a single byte watermark.
    pub(crate) fn with_watermark(
        partition_count: usize,
        producer_count: usize,
        partition_spec: LocalExchangePartitionSpec,
        watermark: usize,
    ) -> Arc<Self> {
        Self::build(
            partition_count,
            partition_count,
            producer_count,
            partition_spec,
            watermark,
        )
    }

    /// Consumers compete for whole chunks from one unordered queue.
    pub(crate) fn new_handoff(
        producer_count: usize,
        consumer_count: usize,
        watermark: usize,
    ) -> Arc<Self> {
        Self::build(
            1,
            consumer_count,
            producer_count,
            LocalExchangePartitionSpec::Single,
            watermark,
        )
    }

    fn build(
        partition_count: usize,
        consumer_count: usize,
        producer_count: usize,
        partition_spec: LocalExchangePartitionSpec,
        watermark: usize,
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
            inner: Arc::new(Mutex::new(LocalExchangeState {
                partitions: (0..partition_count).map(|_| VecDeque::new()).collect(),
                consumer_closed: vec![false; consumer_count],
                open_consumers,
            })),
            exchange_id,
            partition_count,
            consumer_count,
            partition_spec,
            memory_manager: ChunkBufferMemoryManager::new(watermark),
            source_observable: Arc::new(Observable::new()),
            sink_observable: Arc::new(Observable::new()),
            closed_observable: Arc::new(Observable::new()),
            closed_partitions,

            remaining_producers: AtomicUsize::new(producer_count.max(1)),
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
            let mut guard = self.inner.lock().expect("local exchange lock");
            let Some(closed) = guard.consumer_closed.get_mut(consumer) else {
                return;
            };
            if *closed {
                return;
            }
            *closed = true;
            let partition = consumer % self.partition_count;
            guard.open_consumers[partition] = guard.open_consumers[partition].saturating_sub(1);
            if guard.open_consumers[partition] != 0 {
                return;
            }
            self.closed_partitions[partition].store(true, Ordering::Release);
            let all_closed = guard.open_consumers.iter().all(|&count| count == 0);
            if all_closed {
                // Close demand before releasing retained bytes can reopen intake.
                self.all_consumers_closed.store(true, Ordering::Release);
            }
            (
                self.drain_partition_locked(&mut guard, partition),
                all_closed,
            )
        };
        drop(discarded);
        // Routing changes even when a necessary sibling still holds the queue full.
        notify_sink.arm();
        if all_closed {
            debug!(
                "LocalExchange all consumers closed: exchange_id={} consumers={}",
                self.exchange_id, self.consumer_count
            );
            notify_closed.arm();
        }
    }

    fn drain_partition_locked(
        &self,
        guard: &mut LocalExchangeState,
        partition: usize,
    ) -> VecDeque<QueuedChunk> {
        let queue = guard
            .partitions
            .get_mut(partition)
            .expect("local exchange partition");
        let drained = std::mem::take(queue);
        for entry in &drained {
            self.memory_manager.release(entry);
        }
        drained
    }

    fn partition_closed(&self, partition: usize) -> bool {
        self.closed_partitions
            .get(partition)
            .is_some_and(|closed| closed.load(Ordering::Acquire))
    }

    pub(crate) fn finish_producer(&self) -> bool {
        let notify = self.source_observable.defer_notify();
        // Serialize the last close with the last shared dequeue. Whichever
        // makes EOF observable wakes readers after unlocking.
        let _guard = self.inner.lock().expect("local exchange lock");
        let current = self.remaining_producers();
        if current == 0 {
            return true;
        }
        self.remaining_producers
            .store(current - 1, Ordering::Release);
        if current == 1 {
            debug!(
                "LocalExchange all producers finished: exchange_id={}",
                self.exchange_id
            );
            notify.arm();
        }
        current == 1
    }

    pub(crate) fn need_input(&self) -> bool {
        !self.memory_manager.is_full() && !self.all_consumers_closed()
    }

    #[cfg(test)]
    pub(crate) fn accept(
        self: &Arc<Self>,
        chunk: Chunk,
    ) -> crate::runtime::task::ExecutionResult<()> {
        self.accept_with(chunk, |chunk| self.partition_chunk(chunk))
    }
    pub(crate) fn accept_created(
        self: &Arc<Self>,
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
            return self.publish_partition(0, chunk, Some(ctx));
        }
        for (index, part) in self.partition_chunk_created(&chunk, factory, ctx, bypass_cursor)? {
            if part.is_empty() {
                continue;
            }

            self.publish_partition(index, part, Some(ctx))?;
        }
        Ok(())
    }
    #[cfg(test)]
    fn accept_with(
        self: &Arc<Self>,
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
            self.push_chunk_to_partition(0, chunk);
            return Ok(());
        }
        let partitioned = partition(&chunk)?;
        for (idx, part_chunk) in partitioned {
            if part_chunk.is_empty() {
                continue;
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
        let guard = self.inner.lock().expect("local exchange lock");
        if guard.partitions[partition].is_empty() {
            if self.remaining_producers() == 0 {
                return SourceDrain::Finished;
            }
        } else if self.consumer_count == self.partition_count {
            return SourceDrain::Intake;
        }
        // Another Handoff reader can consume the tail while this driver
        // cannot pull. Keep the sampled generation even with data queued.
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
        let guard = self.inner.lock().expect("local exchange lock");
        guard
            .partitions
            .get(partition)
            .expect("local exchange partition")
            .is_empty()
    }

    pub(crate) fn partition_buffered_chunks(&self, partition: usize) -> Option<(usize, usize)> {
        let guard = self.inner.lock().expect("local exchange lock");
        let buffered = guard.partitions.get(partition).map(|buf| buf.len())?;
        Some((buffered, self.remaining_producers()))
    }

    pub(crate) fn stats_snapshot(&self) -> LocalExchangeStats {
        let guard = self.inner.lock().expect("local exchange lock");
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
        slots: &[(SlotId, novarocks_scalar_types::FunctionValueType)],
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
        use novarocks_scalar_types::{FunctionValueType, PartitionHashDomain};
        use novarocks_value_arrays::reachability::ReachableRows;
        let original_owner = factory.begin_input_construction(chunk)?;
        let owner = source_key_owner(chunk, original_owner.as_ref())?;
        let request = |layout: Result<std::alloc::Layout, std::alloc::LayoutError>| -> crate::runtime::task::ExecutionResult<()> {
            owner.request(layout.map_err(|_| ConstructionFailure::from(
                novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic))?)?;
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
        let finished = self.source_observable.defer_notify();
        let mut guard = self.inner.lock().expect("local exchange lock");
        let queue = &mut guard.partitions[partition];
        let Some(entry) = queue.pop_front() else {
            return if self.remaining_producers() == 0 {
                SourceRead::Finished
            } else {
                SourceRead::Pending
            };
        };
        if self.memory_manager.release(&entry) {
            notify.arm();
        }
        if self.consumer_count > self.partition_count
            && queue.is_empty()
            && self.remaining_producers() == 0
        {
            finished.arm();
        }
        drop(guard);
        self.popped_rows[partition].fetch_add(entry.chunk.len() as u64, Ordering::Relaxed);
        self.popped_chunks[partition].fetch_add(1, Ordering::Relaxed);
        SourceRead::Chunk(entry.chunk)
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
        let (notify_source, buffered_after) = {
            let mut guard = self.inner.lock().expect("local exchange lock");
            if self.partition_closed(partition) {
                // Nobody reads this partition any more; late pushes must not refill it.
                drop(guard);
                drop(chunk);
                return Ok(());
            }
            let queue = guard
                .partitions
                .get_mut(partition)
                .expect("local exchange partition");
            let was_empty = queue.is_empty();
            self.memory_manager.publish(step, queue, chunk)?;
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
mod tests;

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
