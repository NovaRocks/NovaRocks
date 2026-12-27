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

//! One lane builds bounded runs of packed tuple bytes. Only ordinals move
//! during sorting. A stalled pass owns both permutations and its comparison.
use super::keys::BoundKey;
use crate::exec::{
    chunk::Chunk,
    pipeline::driver_step::{GrowthGate, PendingGrowth, StepWork},
};
use crate::runtime::task::ExecutionResult;
use novarocks_connector_api::connector::ScanOutputPolicy;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use std::{cmp::Ordering, mem, sync::Arc};

#[derive(Default)]
pub(crate) struct Encoded {
    pub(crate) partition: Vec<u8>,
    pub(crate) order: Vec<u8>,
}

impl Encoded {
    pub(crate) fn clear(&mut self) {
        self.partition.clear();
        self.order.clear();
    }
}

#[derive(Default)]
pub(crate) struct Encoder {
    pub(crate) row: usize,
    field: usize,
    pub(crate) key: Encoded,
}

impl Encoder {
    // Bound columns live only in this call. An entire top-level field is
    // written under the original checkpoints, even across a page boundary.
    pub(crate) fn encode(
        &mut self,
        keys: &[BoundKey<'_>],
        split: usize,
        checks: &mut EvaluationCheckpoints<'_>,
        work: &mut StepWork,
        limit: usize,
    ) -> ExecutionResult<bool> {
        while let Some(column) = keys.get(self.field) {
            if work.take(limit, 1) == 0 {
                return Ok(false);
            }
            let dest = if self.field < split {
                &mut self.key.partition
            } else {
                &mut self.key.order
            };
            column.write(self.row, checks, |part| {
                dest.try_reserve(part.len())
                    .map_err(|_| KernelFailure::ResourceExhausted)?;
                dest.extend_from_slice(part);
                Ok(())
            })?;
            self.field += 1;
        }
        Ok(true)
    }

    pub(crate) fn advance(&mut self) {
        self.key.clear();
        self.field = 0;
        self.row += 1;
    }
}

/// Only one copy of the known prefix is live per range. The next row can
/// pause in its prefix, in a long comparison, or after closing the old range.
#[derive(Default)]
pub(in crate::exec::operators) struct RangePrefix {
    bytes: Vec<u8>,
    comparison: Comparison,
    position: PrefixPosition,
}

#[derive(Default)]
enum PrefixPosition {
    #[default]
    First,
    Comparing,
    Boundary,
    Suffix,
}

impl RangePrefix {
    /// Encode only as far as the boundary decision. When the prefix changes,
    /// leave the suffix untouched until the old range has drained.
    pub(in crate::exec::operators) fn inspect(
        &mut self,
        row: &mut Encoder,
        prefix: &[BoundKey<'_>],
        checks: &mut EvaluationCheckpoints<'_>,
        work: &mut StepWork,
        limit: usize,
    ) -> ExecutionResult<bool> {
        if matches!(self.position, PrefixPosition::Suffix) {
            return Ok(true);
        }
        if !row.encode(prefix, prefix.len(), checks, work, limit)? {
            return Ok(false);
        }
        if matches!(self.position, PrefixPosition::First) {
            self.begin_next(row);
            return Ok(true);
        }
        let next = &mut row.key.partition;
        let Some(order) = self
            .comparison
            .compare((&self.bytes, &[]), (next, &[]), work, limit)
        else {
            return Ok(false);
        };
        if order.is_eq() {
            next.clear();
            self.position = PrefixPosition::Suffix;
        } else {
            self.position = PrefixPosition::Boundary;
        }
        Ok(true)
    }

    pub(in crate::exec::operators) fn at_boundary(&self) -> bool {
        matches!(self.position, PrefixPosition::Boundary)
    }

    pub(in crate::exec::operators) fn begin_next(&mut self, row: &mut Encoder) {
        mem::swap(&mut self.bytes, &mut row.key.partition);
        row.key.partition.clear();
        self.position = PrefixPosition::Suffix;
    }

    pub(in crate::exec::operators) fn advance(&mut self) {
        self.position = PrefixPosition::Comparing;
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Address {
    pub(crate) source: Arc<Chunk>,
    pub(crate) row: usize,
}

/// Preserve the original posted balance, including while the task is parked.
#[derive(Default)]
pub(crate) struct Growth(Option<PendingGrowth>);
impl Growth {
    pub(crate) fn build<T>(
        &mut self,
        gate: &mut GrowthGate<'_>,
        bytes: usize,
        build: impl FnOnce() -> ExecutionResult<T>,
    ) -> ExecutionResult<Option<T>> {
        if bytes == 0 || gate.context.is_none() {
            return build().map(Some);
        }
        if self.0.is_none() {
            self.0 = Some(PendingGrowth::post(
                gate.context.expect("bound owner"),
                bytes as u64,
            )?);
        }
        if gate.check(self.0.as_mut().expect("posted growth"))? {
            return Ok(None);
        }
        self.0.take().expect("ready growth").finish(build).map(Some)
    }
}

struct Entry {
    address: Address,
    start: usize,
    split: usize,
    end: usize,
}

#[derive(Default)]
pub(crate) struct Segment {
    data: Vec<u8>,
    entries: Vec<Entry>,
    permutation: Vec<usize>,
}

impl Segment {
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(crate) fn fits(&self, key: &Encoded, policy: ScanOutputPolicy) -> bool {
        self.len() == 0
            || (self.len() < policy.max_rows.get() as usize
                && (self.data.len() as u128
                    + key.partition.len() as u128
                    + key.order.len() as u128
                    + (self.len() as u128 + 1) * (size_of::<Entry>() + size_of::<usize>()) as u128)
                    <= u128::from(policy.soft_target_new_column_bytes))
    }

    fn reserve<T>(vec: &mut Vec<T>, capacity: usize) -> ExecutionResult<()> {
        vec.try_reserve_exact(capacity.saturating_sub(vec.len()))
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        Ok(())
    }

    pub(crate) fn append(
        &mut self,
        address: Address,
        key: &Encoded,
        growth: &mut Growth,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        let required = self
            .data
            .len()
            .saturating_add(key.partition.len())
            .saturating_add(key.order.len());
        let cap = if required > self.data.capacity() {
            required.max(self.data.capacity().saturating_mul(2))
        } else {
            0
        };
        let rows = if self.len() == self.entries.capacity() {
            self.len().saturating_mul(2).max(1)
        } else {
            0
        };
        let charge =
            cap.saturating_add(rows.saturating_mul(size_of::<Entry>() + size_of::<usize>()));
        if charge > 0
            && growth
                .build(gate, charge, || {
                    Self::reserve(&mut self.data, cap)?;
                    Self::reserve(&mut self.entries, rows)?;
                    Self::reserve(&mut self.permutation, rows)
                })?
                .is_none()
        {
            return Ok(false);
        }
        let start = self.data.len();
        self.data.extend_from_slice(&key.partition);
        let split = self.data.len();
        self.data.extend_from_slice(&key.order);
        self.permutation.push(self.len());
        self.entries.push(Entry {
            address,
            start,
            split,
            end: self.data.len(),
        });
        Ok(true)
    }

    fn original_key(&self, index: usize) -> (&[u8], &[u8]) {
        let entry = &self.entries[index];
        (
            &self.data[entry.start..entry.split],
            &self.data[entry.split..entry.end],
        )
    }

    pub(crate) fn key(&self, position: usize) -> (&[u8], &[u8]) {
        self.original_key(self.permutation[position])
    }
    pub(crate) fn address(&self, position: usize) -> &Address {
        &self.entries[self.permutation[position]].address
    }
}

use crate::exec::ordered_merge::Comparison;

#[derive(Default)]
pub(crate) struct Pass {
    scratch: Vec<usize>,
    width: usize,
    left: usize,
    right: usize,
    middle: usize,
    end: usize,
    comparison: Comparison,
}

impl Pass {
    pub(crate) fn sort(
        &mut self,
        run: &mut Segment,
        work: &mut StepWork,
        limit: usize,
        growth: &mut Growth,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        let n = run.len();
        if n < 2 {
            return Ok(true);
        }
        if self.width == 0 {
            if n > self.scratch.capacity()
                && growth
                    .build(gate, n.saturating_mul(size_of::<usize>()), || {
                        Segment::reserve(&mut self.scratch, n)
                    })?
                    .is_none()
            {
                return Ok(false);
            }
            self.width = 1;
        }
        while self.width < n {
            if self.scratch.len() == n {
                std::mem::swap(&mut run.permutation, &mut self.scratch);
                self.scratch.clear();
                self.width = self.width.saturating_mul(2);
                self.end = 0;
                continue;
            }
            if self.scratch.len() == self.end {
                self.left = self.end;
                self.middle = (self.left + self.width).min(n);
                self.right = self.middle;
                self.end = (self.middle + self.width).min(n);
            }
            if work.remaining(limit) == 0 {
                return Ok(false);
            }
            let take_left = if self.right == self.end || self.left == self.middle {
                work.take(limit, 1);
                self.right == self.end
            } else {
                let before = work.visits();
                let Some(order) =
                    self.comparison
                        .compare(run.key(self.left), run.key(self.right), work, limit)
                else {
                    return Ok(false);
                };
                if before == work.visits() {
                    work.take(limit, 1);
                }
                order != Ordering::Greater
            };
            let next = if take_left {
                &mut self.left
            } else {
                &mut self.right
            };
            self.scratch.push(run.permutation[*next]);
            *next += 1;
        }
        self.width = 0;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
