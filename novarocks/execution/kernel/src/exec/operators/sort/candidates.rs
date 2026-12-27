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

//! Incremental TopN. Ranking owns the encoded keys, while the batch directory
//! resolves stable arrival positions to the current physical payload.
use super::{
    creation::SortCreation,
    segment::{Address, Encoded, Growth},
};
use crate::exec::{
    chunk::{Chunk, output_batch::output_row_bytes},
    operators::{
        compiled_expression::RuntimeKernelControl,
        retained_views::{Retention, contains_views},
    },
    pipeline::{
        driver_step::{GrowthGate, StepWork},
        operator::ConstructionFailure,
    },
};
use crate::runtime::task::ExecutionResult;
use arrow::array::UInt64Array;
use novarocks_functions::KernelFailure;
use novarocks_local_program::PartitionRank;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    mem,
    sync::Arc,
};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Row {
    batch: u64,
    original: usize,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Entry {
    order: Vec<u8>,
    row: Row,
}

// Maintain the same max-heap layout for insertion, root replacement
// and the resumable in-place sort at EOF.
fn sift_down(entries: &mut [Entry]) {
    let mut root = 0;
    while root < entries.len() / 2 {
        let mut child = 2 * root + 1;
        if child + 1 < entries.len() && entries[child] < entries[child + 1] {
            child += 1;
        }
        if entries[root] >= entries[child] {
            break;
        }
        entries.swap(root, child);
        root = child;
    }
}

enum Partition {
    Heap(Vec<Entry>),
    Peers {
        groups: BTreeMap<Vec<u8>, VecDeque<Row>>,
        rows: usize,
    },
    Sorting {
        entries: Vec<Entry>,
        unsorted: usize,
    },
    Sorted(std::vec::IntoIter<Entry>),
}

enum Decision {
    Wait,
    Discard,
    Keep,
    Replace(Row),
    Evict(VecDeque<Row>),
}

impl Partition {
    fn new(rank: PartitionRank) -> Self {
        match rank {
            PartitionRank::RowNumber => Self::Heap(Vec::new()),
            PartitionRank::Rank | PartitionRank::DenseRank => Self::Peers {
                groups: BTreeMap::new(),
                rows: 0,
            },
        }
    }

    fn offer(
        &mut self,
        row: Row,
        order: &mut Vec<u8>,
        rank: PartitionRank,
        keep: usize,
        growth: &mut Growth,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<Decision> {
        match self {
            Self::Heap(heap) => {
                if heap.len() == keep {
                    // An incoming equal key is always later than the root.
                    if *order >= heap[0].order {
                        return Ok(Decision::Discard);
                    }
                    mem::swap(&mut heap[0].order, order);
                    let old = mem::replace(&mut heap[0].row, row);
                    sift_down(heap);
                    return Ok(Decision::Replace(old));
                }
                if heap.len() == heap.capacity() {
                    let target = heap.len().saturating_mul(2).max(1).min(keep);
                    if growth
                        .build(gate, target.saturating_mul(size_of::<Entry>()), || {
                            heap.try_reserve_exact(target - heap.len())
                                .map_err(|_| KernelFailure::ResourceExhausted)?;
                            Ok(())
                        })?
                        .is_none()
                    {
                        return Ok(Decision::Wait);
                    }
                }
                heap.push(Entry {
                    order: mem::take(order),
                    row,
                });
                let mut child = heap.len() - 1;
                while child > 0 {
                    let parent = (child - 1) / 2;
                    if heap[child] <= heap[parent] {
                        break;
                    }
                    heap.swap(parent, child);
                    child = parent;
                }
                Ok(Decision::Keep)
            }
            Self::Peers { groups, rows } => {
                let dense = rank == PartitionRank::DenseRank;
                let full = if dense { groups.len() } else { *rows } >= keep;
                if full
                    && order.as_slice()
                        > groups
                            .last_key_value()
                            .expect("nonempty groups")
                            .0
                            .as_slice()
                {
                    return Ok(Decision::Discard);
                }
                if let Some(queue) = groups.get_mut(order.as_slice()) {
                    if queue.len() == queue.capacity() {
                        let additional = queue.len();
                        let bytes = additional.saturating_mul(2 * size_of::<Row>());
                        if growth
                            .build(gate, bytes, || {
                                queue
                                    .try_reserve_exact(additional)
                                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                                Ok(())
                            })?
                            .is_none()
                        {
                            return Ok(Decision::Wait);
                        }
                    }
                    queue.push_back(row);
                } else {
                    groups.insert(mem::take(order), VecDeque::from([row]));
                }
                *rows += 1;
                let last = groups.last_key_value().expect("inserted group").1;
                let outside = if dense {
                    groups.len() > keep
                } else {
                    *rows - last.len() >= keep
                };
                if outside {
                    // The old last group had fewer than K predecessors. One
                    // arrival can cross only this boundary, leaving exactly
                    // K rows (or K distinct groups) before the removed group.
                    let (key, removed) = groups.pop_last().expect("outside group");
                    *rows -= removed.len();
                    *order = key;
                    Ok(Decision::Evict(removed))
                } else {
                    Ok(Decision::Keep)
                }
            }
            Self::Sorting { .. } | Self::Sorted(_) => unreachable!("input is closed"),
        }
    }

    // Each adjustment moves one maximum into the final sorted suffix.
    fn next(&mut self, work: &mut StepWork, limit: usize) -> Option<(Row, bool)> {
        if let Self::Heap(heap) = self {
            let entries = mem::take(heap);
            *self = Self::Sorting {
                unsorted: entries.len(),
                entries,
            };
        }
        if let Self::Sorting { entries, unsorted } = self {
            while *unsorted > 1 {
                if work.take(limit, 1) == 0 {
                    return None;
                }
                *unsorted -= 1;
                entries.swap(0, *unsorted);
                sift_down(&mut entries[..*unsorted]);
            }
            *self = Self::Sorted(mem::take(entries).into_iter());
        }
        if work.take(limit, 1) == 0 {
            return None;
        }
        match self {
            Self::Sorted(entries) => {
                let entry = entries.next().expect("live partition");
                Some((entry.row, entries.len() == 0))
            }
            Self::Peers { groups, rows } => {
                let mut group = groups.first_entry().expect("live partition");
                let row = group.get_mut().pop_front().expect("live group");
                if group.get().is_empty() {
                    group.remove();
                }
                *rows -= 1;
                Some((row, *rows == 0))
            }
            _ => unreachable!("heap sorting finished"),
        }
    }
}

struct Batch {
    source: Arc<Chunk>,
    // Original ordinal -> current index, shared across all partitions.
    live: BTreeMap<usize, usize>,
}

// Build the selection and replacement mapping privately. The old mapping
// remains usable until the complete replacement has been published.
#[derive(Default)]
struct Rewrite {
    indices: Vec<u64>,
    mapping: BTreeMap<usize, usize>,
    bytes: usize,
}

impl Rewrite {
    fn collect(
        &mut self,
        batch: &Batch,
        control: &RuntimeKernelControl,
        work: &mut StepWork,
        limit: usize,
    ) -> ExecutionResult<bool> {
        let count = work.take(limit, batch.live.len() - self.indices.len());
        if count > 0 {
            let start = self.mapping.last_key_value().map_or(0, |(&row, _)| row + 1);
            for (&original, &physical) in batch.live.range(start..).take(count) {
                for column in batch.source.columns() {
                    let bytes = output_row_bytes(column, column.data_type(), physical, control)?;
                    self.bytes = self
                        .bytes
                        .saturating_add(usize::try_from(bytes).unwrap_or(usize::MAX));
                }
                self.mapping.insert(original, self.indices.len());
                self.indices.push(physical as u64);
            }
        }
        Ok(self.indices.len() == batch.live.len())
    }

    fn publish(
        &mut self,
        source: &Chunk,
        creation: &SortCreation<'_>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<Batch> {
        let owner = creation.begin(source)?;
        let indices = UInt64Array::from(mem::take(&mut self.indices));
        let selected =
            creation.take_batch(source.record_batch(), &indices, source, owner.as_ref())?;
        let (selected, compacted) = creation.compact_selected(
            selected,
            &mut [],
            Retention::Growing,
            source,
            owner.as_ref(),
            control,
        )?;
        let mut storage = owner.storage_lifetime();
        if !compacted {
            storage = storage.retaining_observed::<ConstructionFailure>(
                &source.array_type_storage_lifetime(),
                |layout| owner.request(layout),
            )?;
        }
        let chunk = creation.publish_with_storage(selected, source, storage, owner.as_ref())?;
        Ok(Batch {
            source: Arc::new(chunk),
            live: mem::take(&mut self.mapping),
        })
    }
}

pub(in crate::exec::operators) struct Candidates {
    rank: PartitionRank,
    keep: usize,
    partitions: BTreeMap<Vec<u8>, Partition>,
    batches: BTreeMap<u64, Batch>,
    current: u64,
    changed: BTreeSet<u64>,
    retiring: VecDeque<Row>,
    rewrite: Option<Rewrite>,
    growth: Growth,
    #[cfg(test)]
    observations: tests::Observations,
}

impl Candidates {
    pub(in crate::exec::operators) fn new(rank: PartitionRank, keep: usize) -> Self {
        Self {
            rank,
            keep,
            partitions: BTreeMap::new(),
            batches: BTreeMap::new(),
            current: 0,
            changed: BTreeSet::new(),
            retiring: VecDeque::new(),
            rewrite: None,
            growth: Growth::default(),
            #[cfg(test)]
            observations: tests::Observations::default(),
        }
    }

    fn release(&mut self, row: Row, output: bool) -> Option<Address> {
        let batch = self.batches.get_mut(&row.batch).expect("live batch");
        let physical = batch.live.remove(&row.original).expect("live row");
        let address = output.then(|| Address {
            source: Arc::clone(&batch.source),
            row: physical,
        });
        if batch.live.is_empty() {
            self.batches.remove(&row.batch);
            self.changed.remove(&row.batch);
        } else if !output {
            self.changed.insert(row.batch);
        }
        address
    }

    /// A false return resumes the same input. Once a group is detached, its
    /// row queue is the continuation, even though the input key has moved.
    pub(in crate::exec::operators) fn insert(
        &mut self,
        source: &Arc<Chunk>,
        row: usize,
        key: &mut Encoded,
        work: &mut StepWork,
        limit: usize,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        if self.retiring.is_empty() {
            if work.take(limit, 1) == 0 {
                return Ok(false);
            }
            if self.keep == 0 {
                return Ok(true);
            }
            // Keep P in the row buffer until a new partition's first
            // allocation succeeds. A parked growth retries the same lookup.
            let mut fresh = None;
            let partition = self
                .partitions
                .get_mut(key.partition.as_slice())
                .unwrap_or_else(|| fresh.insert(Partition::new(self.rank)));
            let id = Row {
                batch: self.current,
                original: row,
            };
            let decision = partition.offer(
                id,
                &mut key.order,
                self.rank,
                self.keep,
                &mut self.growth,
                gate,
            )?;
            match decision {
                Decision::Wait => return Ok(false),
                Decision::Discard => return Ok(true),
                _ => {}
            }
            if let Some(partition) = fresh {
                self.partitions
                    .insert(mem::take(&mut key.partition), partition);
            }
            let batch = self.batches.entry(self.current).or_insert_with(|| {
                self.changed.insert(self.current);
                Batch {
                    source: Arc::clone(source),
                    live: BTreeMap::new(),
                }
            });
            batch.live.insert(row, row);
            match decision {
                Decision::Replace(old) => {
                    self.release(old, false);
                }
                Decision::Evict(queue) => self.retiring = queue,
                _ => return Ok(true),
            }
        }
        while !self.retiring.is_empty() {
            if work.take(limit, 1) == 0 {
                return Ok(false);
            }
            let row = self.retiring.pop_front().expect("retiring group");
            self.release(row, false);
        }
        self.retiring = VecDeque::new();
        Ok(true)
    }

    pub(in crate::exec::operators) fn finish_batch(
        &mut self,
        source: &Arc<Chunk>,
        creation: &SortCreation<'_>,
        control: &RuntimeKernelControl,
        work: &mut StepWork,
        limit: usize,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        while let Some(&id) = self.changed.first() {
            let batch = self.batches.get_mut(&id).expect("changed batch");
            let live = batch.live.len();
            if self.rewrite.is_none() {
                if work.take(limit, 1) == 0 {
                    return Ok(false);
                }
                let needed = if id == self.current {
                    live != source.len()
                        || source
                            .columns()
                            .iter()
                            .any(|column| contains_views(column.data_type()))
                } else {
                    live < batch.source.len() - live
                };
                if !needed {
                    self.changed.pop_first();
                    continue;
                }
                self.rewrite = Some(Rewrite::default());
            }
            let rewrite = self.rewrite.as_mut().expect("active selection");
            if rewrite.indices.capacity() == 0
                && self
                    .growth
                    .build(gate, live.saturating_mul(size_of::<u64>()), || {
                        rewrite
                            .indices
                            .try_reserve_exact(live)
                            .map_err(|_| KernelFailure::ResourceExhausted)?;
                        Ok(())
                    })?
                    .is_none()
            {
                return Ok(false);
            }
            #[cfg(test)]
            let before = rewrite.indices.len();
            let complete = rewrite.collect(batch, control, work, limit)?;
            #[cfg(test)]
            self.observations.visit(id, rewrite.indices.len() - before);
            if !complete || work.take(limit, 1) == 0 {
                return Ok(false);
            }
            let Some(replacement) = self.growth.build(gate, rewrite.bytes, || {
                rewrite.publish(&batch.source, creation, control)
            })?
            else {
                return Ok(false);
            };
            #[cfg(test)]
            self.observations.replace(id, live);
            *batch = replacement;
            self.rewrite = None;
            self.changed.pop_first();
        }
        self.current = self
            .current
            .checked_add(1)
            .ok_or(KernelFailure::ResourceExhausted)?;
        Ok(true)
    }

    /// The caller owns each returned address, including while waiting to
    /// place it on a page. No further payload rewrites occur after EOF.
    pub(in crate::exec::operators) fn next(
        &mut self,
        work: &mut StepWork,
        limit: usize,
    ) -> Option<Option<Address>> {
        let Some(mut partition) = self.partitions.first_entry() else {
            return Some(None);
        };
        let (row, exhausted) = partition.get_mut().next(work, limit)?;
        if exhausted {
            partition.remove();
        }
        Some(self.release(row, true))
    }
}

#[cfg(test)]
mod tests;
