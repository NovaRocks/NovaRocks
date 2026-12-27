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

//! Trino 484's public SetDigest combines a signed bottom-k hash sample with
//! an independently owned Airlift HyperLogLog.

#[cfg(test)]
mod tests;
mod wire;

use std::{cmp::Ordering, hash::Hasher, sync::Arc};

use allocator_api2::vec::Vec as HostVec;
use mur3::Hasher128;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection, kernel_reason,
};

use super::public_hll::PublicHll;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarStateAllocator, ScalarWork, aggregate_vec_with_capacity};
use crate::kernel_control::internal;
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
    MAX_UNOBSERVED_KERNEL_WORK,
};

pub const SETDIGEST_HLL_BUCKETS: usize = 2048;
const DEFAULT_MAX_HASHES: i32 = 8192;

pub use wire::setdigest_hll_bytes;
pub type SetDigestBytes = HostVec<u8, HostAggregateAllocator>;
type Entries = HostVec<SetDigestEntry, HostAggregateAllocator>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SetDigestEntry {
    pub key: i64,
    pub count: i16,
}

pub struct PublicSetDigest {
    max_hashes: i32,
    entries: Entries,
    hll: PublicHll,
    host: Arc<dyn AggregateStateAllocator>,
}

impl PublicSetDigest {
    pub fn new(
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        control.checkpoint(0)?;
        let allocator = HostAggregateAllocator::for_state(Arc::clone(&host))?;
        let hll = PublicHll::new(SETDIGEST_HLL_BUCKETS, Arc::clone(&host), control)?;
        Ok(Self {
            max_hashes: DEFAULT_MAX_HASHES,
            entries: Entries::new_in(allocator),
            hll,
            host,
        })
    }

    pub fn from_bytes(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        Self::decode(bytes, host, control, wire::Origin::Public)
    }

    /// Decode the payload of a validated make_set_digest stage envelope.
    /// Only this path requires the producer's default dimensions and ordering.
    pub fn from_state_bytes(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        Self::decode(bytes, host, control, wire::Origin::Partial).map_err(|failure| {
            if failure.failure_fact().reason() == kernel_reason::INVALID_SETDIGEST {
                internal(&failure.to_string())
            } else {
                failure
            }
        })
    }

    fn decode(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
        origin: wire::Origin,
    ) -> Result<Self, KernelFailure> {
        control.checkpoint(0)?;
        let (hll_bytes, sample_bytes) = wire::split_hll(bytes, "Unexpected version")?;
        let hll = match origin {
            wire::Origin::Public => PublicHll::from_bytes(hll_bytes, Arc::clone(&host), control)
                .map_err(embedded_hll)?,
            wire::Origin::Partial => {
                let hll = PublicHll::from_state_bytes(hll_bytes, Arc::clone(&host), control)?;
                if hll.bucket_count() != SETDIGEST_HLL_BUCKETS {
                    return Err(internal("Unexpected SetDigest partial HLL precision"));
                }
                hll
            }
        };
        let allocator = HostAggregateAllocator::for_state(Arc::clone(&host))?;
        let mut work = EvaluationCheckpoints::new(control);
        let (max_hashes, entries) =
            wire::read_entries(sample_bytes, bytes.len(), origin, &allocator, &mut work)?;
        work.finish()?;
        Ok(Self {
            max_hashes,
            entries,
            hll,
            host,
        })
    }

    pub fn add_long(
        &mut self,
        value: i64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        self.add_slice(&value.to_le_bytes(), control)
    }

    pub fn add_slice(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut hash = Hasher128::with_seed(0);
        for chunk in bytes.chunks(MAX_UNOBSERVED_KERNEL_WORK as usize) {
            control.checkpoint(chunk.len() as u32)?;
            hash.write(chunk);
        }
        self.add_hash(hash.finish128().0, control)
    }

    fn add_hash(
        &mut self,
        hash: u64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        control.checkpoint(0)?;
        let limit = self.sample_limit()?;
        let keep = self.entries.len().min(limit);
        // The Murmur3 bit pattern is shared by both parts. MinHash compares
        // it as a signed Java long, while HLL uses the original bits.
        let key = hash as i64;
        let position = self.entries[..keep].binary_search_by_key(&key, |entry| entry.key);
        if let Err(index) = position
            && index < limit
        {
            return self.insert_hash(hash, index, limit, control);
        }
        self.hll.add_hash(hash, control).map_err(embedded_hll)?;
        self.entries.truncate(keep);
        if let Ok(index) = position {
            let entry = &mut self.entries[index];
            entry.count = entry.count.saturating_add(1);
        }
        Ok(())
    }

    fn insert_hash(
        &mut self,
        hash: u64,
        index: usize,
        limit: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let old_len = self.entries.len();
        let new_len = old_len.saturating_add(1).min(limit);
        if new_len > self.entries.capacity() {
            let size = new_len
                .max(self.entries.capacity().max(4).saturating_mul(2))
                .min(limit);
            let allocator = self.entries.allocator().clone();
            allocator.try_reserve_operation("grow SetDigest sample", || {
                self.entries.try_reserve_exact(size - old_len)
            })?;
        }
        let entry = SetDigestEntry {
            key: hash as i64,
            count: 1,
        };
        if new_len > old_len {
            self.entries.push(entry);
        }
        // Only the last displaced key needs saving. An interrupted move
        // leaves the original suffix one slot to the right, even if the
        // imported sample was already larger than its requested capacity.
        let last = self.entries[new_len - 1];
        let mut cursor = new_len - 1;
        let result = (|| {
            while cursor > index {
                let start = cursor
                    .saturating_sub(MAX_UNOBSERVED_KERNEL_WORK as usize)
                    .max(index);
                control.checkpoint((cursor - start) as u32)?;
                self.entries.copy_within(start..cursor, start + 1);
                cursor = start;
            }
            self.hll.add_hash(hash, control).map_err(embedded_hll)
        })();
        if let Err(error) = result {
            self.entries.copy_within(cursor + 1..new_len, cursor);
            self.entries[new_len - 1] = last;
            self.entries.truncate(old_len);
            return Err(error);
        }
        self.entries[index] = entry;
        self.entries.truncate(new_len);
        Ok(())
    }

    pub fn merge_bytes(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let other = Self::from_bytes(bytes, Arc::clone(&self.host), control)?;
        self.merge(&other, control)
    }

    pub fn merge(
        &mut self,
        other: &Self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let (hll, entries) = self.merged(other, control)?;
        self.hll = hll;
        self.entries = entries;
        Ok(())
    }

    fn merged(
        &self,
        other: &Self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(PublicHll, Entries), KernelFailure> {
        let limit = self.sample_limit()?;
        // PublicHll supports idempotent in-place merges. SetDigest also has
        // non-idempotent counts, so stage both replacements under the same
        // host before publishing either half.
        let mut hll = {
            let original = self.hll.serialize(control).map_err(embedded_hll)?;
            PublicHll::from_state_bytes(&original, Arc::clone(&self.host), control)?
        };
        {
            let incoming = other.hll.serialize(control).map_err(embedded_hll)?;
            hll.merge_bytes(&incoming, control).map_err(embedded_hll)?;
        }
        let mut work = EvaluationCheckpoints::new(control);
        let capacity = self
            .entries
            .len()
            .saturating_add(other.entries.len())
            .min(limit);
        let mut merged = aggregate_vec_with_capacity(
            self.entries.allocator(),
            capacity,
            "allocate merged SetDigest samples",
            &mut ScalarWork::new(Some(&mut work)),
        )?;
        let mut union = OrderedUnion::new(self.hash_counts(), other.hash_counts());
        while merged.len() < limit {
            let Some(sample) = union.next() else { break };
            work.step()?;
            merged.push(sample.entry);
        }
        work.finish()?;
        Ok((hll, merged))
    }

    fn sample_limit(&self) -> Result<usize, KernelFailure> {
        usize::try_from(self.max_hashes)
            .map_err(|_| invalid_setdigest("Negative SetDigest sample capacity"))
    }

    pub fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<SetDigestBytes, KernelFailure> {
        let hll = self.hll.serialize(control).map_err(embedded_hll)?;
        wire::encode(
            self.max_hashes,
            &hll,
            &self.entries,
            self.entries.allocator(),
            control,
        )
    }

    pub fn hash_counts(&self) -> &[SetDigestEntry] {
        &self.entries
    }

    fn is_exact(&self) -> bool {
        // Reaching the boundary does not prove that every key was kept.
        (self.entries.len() as i64) < i64::from(self.max_hashes)
    }

    pub fn cardinality(&self, control: &dyn KernelEvaluationControl) -> Result<i64, KernelFailure> {
        control.checkpoint(0)?;
        if self.is_exact() {
            Ok(self.entries.len() as i64)
        } else {
            self.hll.cardinality(control).map_err(embedded_hll)
        }
    }

    pub fn jaccard_index(
        &self,
        other: &Self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<f64, KernelFailure> {
        let limit = self.entries.len().min(other.entries.len());
        let matches = self.common_hashes(other, limit, control)?;
        Ok(matches as f64 / limit as f64)
    }

    pub fn intersection_cardinality(
        &self,
        other: &Self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<i64, KernelFailure> {
        if self.is_exact() && other.is_exact() {
            return self.common_hashes(other, usize::MAX, control);
        }
        let smaller = self.cardinality(control)?.min(other.cardinality(control)?);
        let jaccard = self.jaccard_index(other, control)?;
        let (merged_hll, merged_entries) = self.merged(other, control)?;
        let union = if (merged_entries.len() as i64) < i64::from(self.max_hashes) {
            merged_entries.len() as i64
        } else {
            merged_hll.cardinality(control).map_err(embedded_hll)?
        };
        let estimate = jaccard * union as f64;
        // Java Math.round returns zero for NaN and rounds nonnegative half
        // values up. Do not add 0.5 to an already rounded large integer.
        let rounded = estimate.trunc() as i64;
        let rounded = rounded.saturating_add(i64::from(estimate.fract() >= 0.5));
        Ok(rounded.min(smaller))
    }

    fn common_hashes(
        &self,
        other: &Self,
        limit: usize,
        control: &dyn KernelEvaluationControl,
    ) -> Result<i64, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        let mut common = 0;
        for sample in OrderedUnion::new(self.hash_counts(), other.hash_counts()).take(limit) {
            work.step()?;
            common += i64::from(sample.shared);
        }
        work.finish()?;
        Ok(common)
    }

    pub fn retained_bytes(&self) -> usize {
        self.hll.retained_bytes()
            + self.entries.allocator().metadata_bytes()
            + self.entries.capacity() * size_of::<SetDigestEntry>()
    }
}

struct UnionSample {
    entry: SetDigestEntry,
    shared: bool,
}

struct OrderedUnion<'a> {
    left: &'a [SetDigestEntry],
    right: &'a [SetDigestEntry],
}

impl<'a> OrderedUnion<'a> {
    fn new(left: &'a [SetDigestEntry], right: &'a [SetDigestEntry]) -> Self {
        Self { left, right }
    }
}

impl Iterator for OrderedUnion<'_> {
    type Item = UnionSample;

    fn next(&mut self) -> Option<Self::Item> {
        let ordering = match (self.left.first(), self.right.first()) {
            (Some(left), Some(right)) => left.key.cmp(&right.key),
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (None, None) => return None,
        };
        let entry = match ordering {
            Ordering::Less => take_first(&mut self.left),
            Ordering::Greater => take_first(&mut self.right),
            Ordering::Equal => {
                let mut entry = take_first(&mut self.left);
                entry.count = entry
                    .count
                    .saturating_add(take_first(&mut self.right).count);
                entry
            }
        };
        Some(UnionSample {
            entry,
            shared: ordering == Ordering::Equal,
        })
    }
}

fn take_first(entries: &mut &[SetDigestEntry]) -> SetDigestEntry {
    let (first, tail) = entries
        .split_first()
        .expect("selected union side is nonempty");
    *entries = tail;
    *first
}

#[derive(Debug)]
struct InvalidSetDigest(String);

impl std::fmt::Display for InvalidSetDigest {
    fn fmt(&self, writer: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writer.write_str(&self.0)
    }
}

impl std::error::Error for InvalidSetDigest {}

impl FailureProjection for InvalidSetDigest {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, kernel_reason::INVALID_SETDIGEST)
    }
}

impl OuterFailureProjection for InvalidSetDigest {}

fn invalid_setdigest(detail: impl Into<String>) -> KernelFailure {
    KernelFailure::from_domain(InvalidSetDigest(detail.into()))
}

// SetDigest consumers report malformed embedded data at their own row.
// Allocation and control failures retain their original cause.
fn embedded_hll(failure: KernelFailure) -> KernelFailure {
    if failure.failure_fact().reason() == kernel_reason::INVALID_HYPER_LOG_LOG {
        invalid_setdigest(failure.to_string())
    } else {
        failure
    }
}
