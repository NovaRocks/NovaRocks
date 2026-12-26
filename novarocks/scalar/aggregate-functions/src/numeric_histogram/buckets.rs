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

//! Trino 484 NumericHistogram. A physical bucket remains a pair of doubles
//! even for REAL and even when a later MAP write would hide a duplicate key.

#[cfg(test)]
mod tests;

use crate::aggregate_fold_window::observed;
use allocator_api2::vec::Vec as HostVec;
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::kernel_control::{internal, invalid_function_argument};
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::position_order::scratch;
use novarocks_functions::{KernelEvaluationControl, KernelFailure};
use std::cmp::Ordering;

type Bucket = (f64, f64);
pub(super) type Buckets = HostVec<Bucket, HostAggregateAllocator>;
type Payload = HostVec<u8, HostAggregateAllocator>;
type Work<'a> = EvaluationCheckpoints<'a>;
const BUFFER: usize = 100;
const MAX_BUCKETS: usize = i32::MAX as usize - BUFFER;

pub(super) struct Histogram {
    limit: usize,
    entries: Buckets,
}

impl Histogram {
    pub(super) fn new(
        limit: i64,
        allocator: &HostAggregateAllocator,
    ) -> Result<Self, KernelFailure> {
        if limit < 2 {
            return Err(invalid_function_argument(
                "numeric_histogram bucket count must be greater than one",
            ));
        }
        let limit = i32::try_from(limit).map_err(|_| internal("integer overflow"))?;
        // Trino creates arrays of length maxBuckets + ENTRY_BUFFER_SIZE.
        // Check Java's signed length even though we allocate on demand.
        if limit as usize > MAX_BUCKETS {
            return Err(internal(&limit.wrapping_add(BUFFER as i32).to_string()));
        }
        Ok(Self {
            limit: limit as usize,
            entries: HostVec::new_in(allocator.clone()),
        })
    }

    pub(super) fn retained_bytes(&self) -> usize {
        self.entries.allocator().metadata_bytes() + self.entries.capacity() * size_of::<Bucket>()
    }

    pub(super) fn add(
        &mut self,
        value: f64,
        weight: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        // The logical buffer fills before the *next* input triggers compaction.
        let capacity = self.limit + BUFFER;
        if self.entries.len() == capacity {
            observed(control, |work, _| {
                reduce(&mut self.entries, self.limit, false, work)
            })?;
        }
        if self.entries.len() == self.entries.capacity() {
            control.checkpoint(0)?;
            let growth = self.entries.len().clamp(1, capacity - self.entries.len());
            self.entries
                .try_reserve_exact(growth)
                .map_err(|_| self.entries.allocator().take_failure())?;
        }
        self.entries.push((value, weight));
        Ok(())
    }

    // A grouped output borrows its state. In contrast a window has to keep the
    // compressed entries for the next frame and deliver a separate snapshot.
    pub(super) fn snapshot(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Buckets, KernelFailure> {
        observed(control, |work, _| {
            let mut entries = self.copy_entries(0, work)?;
            reduce(&mut entries, self.limit, false, work)?;
            Ok(entries)
        })
    }

    pub(super) fn compact(
        &mut self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Buckets, KernelFailure> {
        observed(control, |work, _| {
            reduce(&mut self.entries, self.limit, false, work)?;
            self.copy_entries(0, work)
        })
    }

    fn copy_entries(&self, extra: usize, work: &mut Work<'_>) -> Result<Buckets, KernelFailure> {
        let mut entries = scratch(self.entries.len() + extra, self.entries.allocator())?;
        for &entry in &self.entries {
            work.step()?;
            entries.push(entry);
        }
        Ok(entries)
    }

    // The caller supplies the type/version envelope and presence flag.
    // A nonempty body contains the target, count and interleaved f64 pairs.
    pub(super) fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Payload, KernelFailure> {
        let entries = self.snapshot(control)?;
        let size = 8 + entries.len() * 16;
        if size > i32::MAX as usize {
            return Err(KernelFailure::ResourceExhausted);
        }
        observed(control, |work, _| {
            let mut bytes = scratch(size, entries.allocator())?;
            bytes.extend_from_slice(&(self.limit as u32).to_le_bytes());
            bytes.extend_from_slice(&(entries.len() as u32).to_le_bytes());
            for &(value, weight) in &entries {
                work.step()?;
                bytes.extend_from_slice(&value.to_le_bytes());
                bytes.extend_from_slice(&weight.to_le_bytes());
            }
            Ok(bytes)
        })
    }

    pub(super) fn merge(
        slot: &mut Option<Self>,
        bytes: &[u8],
        allocator: &HostAggregateAllocator,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let corrupt = || internal("invalid numeric_histogram partial state");
        let (header, body) = bytes.split_at_checked(8).ok_or_else(corrupt)?;
        let limit = u32::from_le_bytes(header[..4].try_into().unwrap()) as usize;
        let count = u32::from_le_bytes(header[4..].try_into().unwrap()) as usize;
        if !(2..=MAX_BUCKETS).contains(&limit)
            || count == 0
            || count > limit
            || body.len() != count * 16
        {
            return Err(corrupt());
        }
        let next = observed(control, |work, _| {
            let mut entries = match slot.as_ref() {
                None => scratch(count, allocator)?,
                Some(previous) => previous.copy_entries(count, work)?,
            };
            for pair in body.as_chunks::<16>().0 {
                work.step()?;
                entries.push((
                    f64::from_le_bytes(pair[..8].try_into().unwrap()),
                    f64::from_le_bytes(pair[8..].try_into().unwrap()),
                ));
            }
            // The first input is adopted verbatim. Recompacting it would
            // prematurely combine centers made equal by a previous reduction.
            if let Some(previous) = slot.as_ref() {
                reduce(&mut entries, previous.limit, true, work)?;
                Ok(Self {
                    limit: previous.limit,
                    entries,
                })
            } else {
                Ok(Self { limit, entries })
            }
        })?;
        *slot = Some(next);
        Ok(())
    }
}

// Java Double.compare puts every NaN after infinity and orders -0 before +0.
fn compare(a: f64, b: f64) -> Ordering {
    if a.is_nan() || b.is_nan() {
        a.is_nan().cmp(&b.is_nan())
    } else {
        a.total_cmp(&b)
    }
}

fn reduce(
    entries: &mut Buckets,
    limit: usize,
    merging: bool,
    work: &mut Work<'_>,
) -> Result<(), KernelFailure> {
    sort(entries, work)?;
    let mut count = 0;
    for i in 0..entries.len() {
        work.step()?;
        let (center, weight) = entries[i];
        // Unlike sorting, equality coalesces signed zeros and leaves NaNs apart.
        if count != 0 && entries[count - 1].0 == center {
            entries[count - 1].1 += weight;
        } else {
            entries[count] = (center, weight);
            count += 1;
        }
    }
    entries.truncate(count);
    if count <= limit {
        return Ok(());
    }
    if merging {
        // mergeWith sorts again after merging equal buckets.
        sort(entries, work)?;
    }
    coalesce(entries, limit, work)?;
    sort(entries, work)
}

// A merge retains the left slot's original sorted index. Versions invalidate
// obsolete heap entries without scanning for the two changed neighbors.
#[derive(Clone, Copy)]
struct Links {
    left: usize,
    right: usize,
    version: usize,
}

#[derive(Clone, Copy)]
struct Candidate {
    penalty: f64,
    index: usize,
    version: usize,
}

impl Candidate {
    fn precedes(self, other: Self) -> bool {
        compare(self.penalty, other.penalty)
            .then(self.index.cmp(&other.index))
            .is_lt()
    }
}

type Queue = HostVec<Candidate, HostAggregateAllocator>;

fn enqueue(
    queue: &mut Queue,
    index: usize,
    links: &[Links],
    entries: &[Bucket],
    work: &mut Work<'_>,
) -> Result<(), KernelFailure> {
    let (x, a) = entries[index];
    let penalty = match entries.get(links[index].right) {
        None => f64::INFINITY,
        Some(&(y, b)) => {
            // Preserve the intermediate rounding and NaNs of computePenalty.
            let sum = a + b;
            let square = (x - y) * (x - y);
            let proportions = (a * b) / (sum * sum);
            sum * square * proportions
        }
    };
    let entry = Candidate {
        penalty,
        index,
        version: links[index].version,
    };
    let mut pos = queue.len();
    queue.push(entry);
    while pos > 0 {
        work.step()?;
        let parent = (pos - 1) / 2;
        if !entry.precedes(queue[parent]) {
            break;
        }
        queue[pos] = queue[parent];
        pos = parent;
    }
    queue[pos] = entry;
    Ok(())
}

fn dequeue(queue: &mut Queue, work: &mut Work<'_>) -> Result<Candidate, KernelFailure> {
    work.step()?;
    let first = queue.swap_remove(0);
    let mut pos = 0;
    while pos < queue.len() / 2 {
        work.step()?;
        let mut child = 2 * pos + 1;
        if child + 1 < queue.len() && queue[child + 1].precedes(queue[child]) {
            child += 1;
        }
        if !queue[child].precedes(queue[pos]) {
            break;
        }
        queue.swap(pos, child);
        pos = child;
    }
    Ok(first)
}

fn coalesce(entries: &mut Buckets, limit: usize, work: &mut Work<'_>) -> Result<(), KernelFailure> {
    let len = entries.len();
    let allocator = entries.allocator();
    let mut links = scratch(len, allocator)?;
    for index in 0..len {
        work.step()?;
        links.push(Links {
            left: index.checked_sub(1).unwrap_or(len),
            right: index + 1,
            version: 0,
        });
    }
    // At most two pushes after each successful pop. Reproduce the reference
    // heap order since equal centers can have different weights at output.
    let mut queue = scratch(len + (len - limit), allocator)?;
    for index in (0..len).rev() {
        enqueue(&mut queue, index, &links, entries, work)?;
    }
    let mut count = len;
    while count > limit {
        let current = dequeue(&mut queue, work)?;
        let index = current.index;
        let Links {
            left,
            right,
            version,
        } = links[index];
        if version != current.version {
            continue;
        }
        // If every remaining pair costs NaN, Java pops the +infinity tail.
        if right == len {
            return Err(internal("Expected right to be != null"));
        }
        let (x, a) = entries[index];
        let (y, b) = entries[right];
        entries[index] = ((x * a + y * b) / (a + b), a + b);
        links[right].version += 1;
        let next = links[right].right;
        links[index].right = next;
        if next != len {
            links[next].left = index;
        }
        enqueue(&mut queue, index, &links, entries, work)?;
        if left != len {
            links[left].version += 1;
            enqueue(&mut queue, left, &links, entries, work)?;
        }
        count -= 1;
    }

    let mut result = scratch(limit, entries.allocator())?;
    for candidate in &queue {
        work.step()?;
        if candidate.version == links[candidate.index].version {
            result.push(entries[candidate.index]);
        }
    }
    *entries = result;
    Ok(())
}

// Fastutil's paired three-way sort governs the summation order of weights
// with equal centers. Recurse only over the smaller side to bound stack use.
fn sort(mut items: &mut [Bucket], work: &mut Work<'_>) -> Result<(), KernelFailure> {
    while items.len() >= 16 {
        let len = items.len();
        let middle = len / 2;
        let pivot = if len > 128 {
            let step = len / 8;
            let sample = |i: usize| median(items[i - step].0, items[i].0, items[i + step].0);
            median(sample(step), sample(middle), sample(len - 1 - step))
        } else {
            median(items[0].0, items[middle].0, items[len - 1].0)
        };
        let (mut low, mut left, mut right, mut high) = (0, 0, len, len);
        loop {
            while left < right {
                work.step()?;
                match compare(items[left].0, pivot) {
                    Ordering::Greater => break,
                    Ordering::Equal => {
                        items.swap(low, left);
                        low += 1;
                    }
                    Ordering::Less => {}
                }
                left += 1;
            }
            while left < right {
                work.step()?;
                match compare(items[right - 1].0, pivot) {
                    Ordering::Less => break,
                    Ordering::Equal => {
                        high -= 1;
                        items.swap(high, right - 1);
                    }
                    Ordering::Greater => {}
                }
                right -= 1;
            }
            if left == right {
                break;
            }
            right -= 1;
            items.swap(left, right);
            left += 1;
        }
        let less = left - low;
        let greater = high - right;
        let front = low.min(less);
        let back = (len - high).min(greater);
        for i in 0..front {
            work.step()?;
            items.swap(i, left - front + i);
        }
        for i in 0..back {
            work.step()?;
            items.swap(left + i, len - back + i);
        }
        let (small, rest) = items.split_at_mut(less);
        let big = &mut rest[len - less - greater..];
        if less < greater {
            sort(small, work)?;
            items = big;
        } else {
            sort(big, work)?;
            items = small;
        }
    }
    for mut i in 1..items.len() {
        while i > 0 {
            work.step()?;
            if !compare(items[i - 1].0, items[i].0).is_gt() {
                break;
            }
            items.swap(i - 1, i);
            i -= 1;
        }
    }
    Ok(())
}

fn median(a: f64, b: f64, c: f64) -> f64 {
    let (low, high) = if compare(a, b).is_gt() {
        (b, a)
    } else {
        (a, b)
    };
    if compare(c, low).is_lt() {
        low
    } else if compare(c, high).is_gt() {
        high
    } else {
        c
    }
}
