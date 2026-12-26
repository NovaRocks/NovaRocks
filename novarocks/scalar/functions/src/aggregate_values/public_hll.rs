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

//! Airlift 451's public HyperLogLog value, with host-owned working memory.
//! The internal approximate-distinct transport has its own representation.

mod encoding;

use std::{hash::Hasher, sync::Arc};

use allocator_api2::vec::Vec as HostVec;
use mur3::Hasher128;

pub use super::hll_math::HllReadError;
use super::hll_math::{
    SPARSE_RANK_BITS, apply_sparse_entry, estimate_dense, estimate_sparse, register_count,
    sparse_entry_from_hash,
};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarStateAllocator, ScalarWork, aggregate_vec_with_capacity};
use crate::kernel_control::invalid;
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
};

use self::encoding::{Decoded, Payload, encode_dense, encode_sparse};

const MAX_DENSE_PRECISION: u8 = 16;
const MAX_SPARSE_ENTRIES: usize = i16::MAX as usize;

pub const DEFAULT_BUCKET_COUNT: usize = 4096;
pub const EMPTY_DEFAULT: [u8; 4] = [2, 12, 0, 0];
pub type PublicHllBytes = HostVec<u8, HostAggregateAllocator>;

pub struct PublicHll {
    precision: u8,
    registers: Registers,
    allocator: HostAggregateAllocator,
}

enum Registers {
    Sparse(HostVec<u32, HostAggregateAllocator>),
    Dense(HostVec<u8, HostAggregateAllocator>),
}

impl PublicHll {
    pub fn new(
        buckets: usize,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let precision = buckets.trailing_zeros() as u8;
        if !buckets.is_power_of_two() || !(1..=MAX_DENSE_PRECISION).contains(&precision) {
            return Err(invalid(
                "HyperLogLog requires a power-of-two bucket count in [2, 65536]",
            ));
        }
        Self::empty_with_precision(precision, host, control)
    }

    fn empty_with_precision(
        precision: u8,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        control.checkpoint(0)?;
        let allocator = HostAggregateAllocator::for_state(host)?;
        control.checkpoint(0)?;
        Ok(Self {
            precision,
            registers: Registers::Sparse(HostVec::new_in(allocator.clone())),
            allocator,
        })
    }

    pub fn from_bytes(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        Self::decode(bytes, host, control, HllReadError::into_aggregate)
    }

    /// A corrupt partial result is an internal failure. Precision conflicts
    /// between two well-formed values still belong to the original inputs.
    pub fn from_state_bytes(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        Self::decode(bytes, host, control, HllReadError::into_state)
    }

    fn decode(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
        on_error: fn(HllReadError) -> KernelFailure,
    ) -> Result<Self, KernelFailure> {
        let mut checkpoints = EvaluationCheckpoints::new(control);
        let mut work = ScalarWork::new(Some(&mut checkpoints));
        work.flush()?;
        let decoded = Decoded::parse(bytes, &mut || work.step()).map_err(on_error)?;
        let mut hll = Self::empty_with_precision(decoded.precision, host, control)?;
        hll.registers = match decoded.payload {
            Payload::Sparse(source) => {
                let mut entries = hll.sparse_with_capacity(source.len(), &mut work)?;
                for entry in source.entries() {
                    work.step()?;
                    entries.push(entry);
                }
                Registers::Sparse(entries)
            }
            Payload::Dense(source) => {
                let mut values = hll.new_dense(&mut work)?;
                for (target, rank) in values.iter_mut().zip(source.ranks()) {
                    work.step()?;
                    *target = rank;
                }
                Registers::Dense(values)
            }
        };
        checkpoints.finish()?;
        Ok(hll)
    }

    pub fn bucket_count(&self) -> usize {
        register_count(self.precision)
    }

    pub fn retained_bytes(&self) -> usize {
        let registers = match &self.registers {
            Registers::Sparse(entries) => entries.capacity() * size_of::<u32>(),
            Registers::Dense(values) => values.capacity(),
        };
        registers + self.allocator.metadata_bytes()
    }

    pub fn add_bigint(
        &mut self,
        value: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.add_varchar(&value.to_le_bytes(), control)
    }

    pub fn add_double(
        &mut self,
        value: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let bits = if value.is_nan() {
            0x7ff8_0000_0000_0000
        } else {
            value.to_bits()
        };
        self.add_varchar(&bits.to_le_bytes(), control)
    }

    pub fn add_varchar(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut hash = Hasher128::with_seed(0);
        for chunk in bytes.chunks(crate::MAX_UNOBSERVED_KERNEL_WORK as usize) {
            control.checkpoint(chunk.len() as u32)?;
            hash.write(chunk);
        }
        // Slice's Murmur3Hash128.hash64 returns the first x64 accumulator.
        self.add_hash(hash.finish128().0, control)
    }

    pub fn add_hash(
        &mut self,
        hash: u64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut checkpoints = EvaluationCheckpoints::new(control);
        let mut work = ScalarWork::new(Some(&mut checkpoints));
        work.flush()?;
        // Airlift stores a zero count in sparse words; the shared register
        // author uses the corresponding one-based rank.
        let entry = sparse_entry_from_hash(hash) - 1;
        if let Registers::Dense(values) = &mut self.registers {
            apply_sparse_entry(self.precision, values, entry + 1);
            return Ok(());
        }
        let Registers::Sparse(entries) = &mut self.registers else {
            unreachable!()
        };
        let prefix = sparse_prefix(entry);
        let position = entries.binary_search_by_key(&prefix, |&existing| sparse_prefix(existing));
        let growth = (position.is_err() && entries.len() == entries.capacity()).then(|| {
            if entries.is_empty() {
                1
            } else {
                entries.len() + 10
            }
        });
        if sparse_outgrows_dense(self.precision, growth.unwrap_or(entries.capacity())) {
            let Registers::Sparse(existing) = &self.registers else {
                unreachable!()
            };
            let mut dense = self.new_dense(&mut work)?;
            apply_sparse_entries(
                self.precision,
                &mut dense,
                existing.iter().copied(),
                &mut work,
            )?;
            apply_sparse_entry(self.precision, &mut dense, entry + 1);
            checkpoints.finish()?;
            self.registers = Registers::Dense(dense);
            return Ok(());
        }
        let index = match position {
            Ok(index) => {
                entries[index] = entries[index].max(entry);
                return Ok(());
            }
            Err(index) => index,
        };
        check_sparse_count(entries.len() + 1)?;
        if let Some(new_capacity) = growth {
            self.allocator
                .try_reserve_operation("grow public HyperLogLog sparse registers", || {
                    entries.try_reserve_exact(new_capacity - entries.len())
                })?;
        }
        // Observe the bounded bulk shift without observing after a commit.
        for _ in (index..entries.len()).step_by(64) {
            work.step()?;
        }
        checkpoints.finish()?;
        entries.insert(index, entry);
        Ok(())
    }

    /// Parse and validate the whole source before updating the destination.
    /// In-place dense writes are register maxima, so any interrupted prefix
    /// remains valid and replaying the same merge is idempotent.
    pub fn merge_bytes(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.merge(bytes, control, HllReadError::into_aggregate)
    }

    /// A corrupt partial result is an internal failure. Precision conflicts
    /// between two well-formed values still belong to the original inputs.
    pub fn merge_state_bytes(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.merge(bytes, control, HllReadError::into_state)
    }

    fn merge(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
        on_error: fn(HllReadError) -> KernelFailure,
    ) -> Result<(), KernelFailure> {
        let mut checkpoints = EvaluationCheckpoints::new(control);
        let mut work = ScalarWork::new(Some(&mut checkpoints));
        work.flush()?;
        let source = Decoded::parse(bytes, &mut || work.step()).map_err(on_error)?;
        let dense_merge = matches!(self.registers, Registers::Dense(_))
            || matches!(source.payload, Payload::Dense(_));
        if dense_merge && self.precision != source.precision {
            return Err(crate::invalid_hyperloglog(format!(
                "Cannot merge HLLs with different number of buckets: {} vs {}",
                self.bucket_count(),
                register_count(source.precision),
            )));
        }
        let replacement = match (&mut self.registers, source.payload) {
            (Registers::Dense(target), Payload::Dense(source)) => {
                for (old, candidate) in target.iter_mut().zip(source.ranks()) {
                    work.step()?;
                    *old = (*old).max(candidate);
                }
                None
            }
            (Registers::Dense(target), Payload::Sparse(source)) => {
                apply_sparse_entries(self.precision, target, source.entries(), &mut work)?;
                None
            }
            (Registers::Sparse(_), Payload::Dense(source)) => {
                let mut target = self.new_dense(&mut work)?;
                let Registers::Sparse(old) = &self.registers else {
                    unreachable!()
                };
                for (value, rank) in target.iter_mut().zip(source.ranks()) {
                    work.step()?;
                    *value = rank;
                }
                apply_sparse_entries(self.precision, &mut target, old.iter().copied(), &mut work)?;
                Some(Registers::Dense(target))
            }
            (Registers::Sparse(_), Payload::Sparse(source)) => {
                let Registers::Sparse(old) = &self.registers else {
                    unreachable!()
                };
                let mut count = 0;
                visit_union(old.iter().copied(), source.entries(), &mut work, |_| {
                    count += 1
                })?;
                if sparse_outgrows_dense(self.precision, count) {
                    let mut target = self.new_dense(&mut work)?;
                    let precision = self.precision;
                    visit_union(old.iter().copied(), source.entries(), &mut work, |entry| {
                        apply_sparse_entry(precision, &mut target, entry + 1);
                    })?;
                    Some(Registers::Dense(target))
                } else {
                    let mut target = self.sparse_with_capacity(count, &mut work)?;
                    visit_union(old.iter().copied(), source.entries(), &mut work, |entry| {
                        target.push(entry);
                    })?;
                    Some(Registers::Sparse(target))
                }
            }
        };
        checkpoints.finish()?;
        if let Some(replacement) = replacement {
            self.registers = replacement;
        }
        Ok(())
    }

    pub fn cardinality(&self, control: &dyn KernelEvaluationControl) -> Result<i64, KernelFailure> {
        let mut checkpoints = EvaluationCheckpoints::new(control);
        let mut work = ScalarWork::new(Some(&mut checkpoints));
        let result = match &self.registers {
            Registers::Sparse(entries) => estimate_sparse(entries.len()),
            Registers::Dense(values) => {
                estimate_dense(self.precision, values.iter().copied(), || work.step())
                    .map_err(HllReadError::into_aggregate)?
            }
        };
        checkpoints.finish()?;
        Ok(result)
    }

    /// Inspect one selected row in place, charging the original invocation.
    /// Never allocate owned registers or decode a neighbouring row.
    pub fn cardinality_bytes(
        bytes: &[u8],
        mut charge: impl FnMut(usize) -> Result<(), KernelFailure>,
    ) -> Result<i64, HllReadError> {
        let mut step = || charge(1);
        let source = Decoded::parse(bytes, &mut step)?;
        match source.payload {
            Payload::Sparse(source) => Ok(estimate_sparse(source.len())),
            Payload::Dense(source) => estimate_dense(source.precision(), source.ranks(), step),
        }
    }

    pub fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicHllBytes, KernelFailure> {
        let mut checkpoints = EvaluationCheckpoints::new(control);
        let mut work = ScalarWork::new(Some(&mut checkpoints));
        let result = match &self.registers {
            Registers::Sparse(entries) => {
                encode_sparse(self.precision, entries, &self.allocator, &mut work)?
            }
            Registers::Dense(values) => {
                encode_dense(self.precision, values, &self.allocator, &mut work)?
            }
        };
        checkpoints.finish()?;
        Ok(result)
    }

    fn sparse_with_capacity(
        &self,
        capacity: usize,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<HostVec<u32, HostAggregateAllocator>, KernelFailure> {
        check_sparse_count(capacity)?;
        aggregate_vec_with_capacity(
            &self.allocator,
            capacity,
            "allocate public HyperLogLog sparse registers",
            work,
        )
    }

    fn new_dense(
        &self,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<HostVec<u8, HostAggregateAllocator>, KernelFailure> {
        if self.precision > MAX_DENSE_PRECISION {
            return Err(crate::invalid_hyperloglog(
                "HyperLogLog dense precision is out of range",
            ));
        }
        let mut values = aggregate_vec_with_capacity(
            &self.allocator,
            self.bucket_count(),
            "allocate public HyperLogLog dense registers",
            work,
        )?;
        for _ in 0..self.bucket_count() {
            work.step()?;
            values.push(0);
        }
        Ok(values)
    }
}

fn check_sparse_count(entries: usize) -> Result<(), KernelFailure> {
    if entries > MAX_SPARSE_ENTRIES {
        return Err(crate::invalid_hyperloglog(
            "HyperLogLog sparse register count exceeds its wire extent",
        ));
    }
    Ok(())
}

fn sparse_prefix(word: u32) -> u32 {
    word >> SPARSE_RANK_BITS
}

fn apply_sparse_entries(
    precision: u8,
    target: &mut [u8],
    entries: impl IntoIterator<Item = u32>,
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), KernelFailure> {
    for entry in entries {
        work.step()?;
        apply_sparse_entry(precision, target, entry + 1);
    }
    Ok(())
}

fn sparse_outgrows_dense(precision: u8, sparse_capacity: usize) -> bool {
    // Airlift compares the sparse int-array allocation with the dense
    // packed byte array. Their HotSpot array headers cancel, and the
    // dense object's size estimate includes sixteen additional bytes.
    (sparse_capacity * size_of::<u32>()).next_multiple_of(8)
        > (register_count(precision) / 2).next_multiple_of(8) + 16
}

/// The streams are strictly sorted by the original 26-bit prefix.
fn visit_union(
    old: impl Iterator<Item = u32>,
    new: impl Iterator<Item = u32>,
    work: &mut ScalarWork<'_, '_>,
    mut visit: impl FnMut(u32),
) -> Result<(), KernelFailure> {
    use std::cmp::Ordering;
    let mut old = old.peekable();
    let mut new = new.peekable();
    while let (Some(&left), Some(&right)) = (old.peek(), new.peek()) {
        work.step()?;
        let entry = match sparse_prefix(left).cmp(&sparse_prefix(right)) {
            Ordering::Less => old.next().unwrap(),
            Ordering::Greater => new.next().unwrap(),
            Ordering::Equal => {
                old.next();
                new.next();
                left.max(right)
            }
        };
        visit(entry);
    }
    for entry in old.chain(new) {
        work.step()?;
        visit(entry);
    }
    Ok(())
}
