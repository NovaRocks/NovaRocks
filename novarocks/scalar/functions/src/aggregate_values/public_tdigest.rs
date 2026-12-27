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

//! Public Airlift 451 TDigest state and value format used by Trino 484.

mod order;
mod quantile;
mod wire;

use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::ScalarStateAllocator;
use crate::kernel_control::internal;
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
};
use allocator_api2::vec::Vec as HostVec;
use novarocks_failure_types::{
    FailureClass, FailureFact, FailureProjection, OuterFailureProjection,
};
use novarocks_function_types::kernel_failure::INVALID_FUNCTION_ARGUMENT;
use std::{cmp::Ordering, fmt, mem::size_of, sync::Arc};

pub type PublicTDigestBytes = HostVec<u8, HostAggregateAllocator>;
pub type PublicTDigestValues = HostVec<f64, HostAggregateAllocator>;

#[derive(Clone, Copy)]
struct Centroid {
    mean: f64,
    weight: f64,
}

type Centroids = HostVec<Centroid, HostAggregateAllocator>;
const DEFAULT_COMPRESSION: f64 = 100.0;

pub struct PublicTDigest {
    centroids: Centroids,
    scratch: Centroids,
    compression: f64,
    total_weight: f64,
    min: f64,
    max: f64,
    /// Airlift's logical buffer extent is distinct from the live count.
    capacity: usize,
    sorted_prefix: usize,
    needs_merge: bool,
    backwards: bool,
}

impl PublicTDigest {
    pub fn try_new(
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let mut digest = Self::empty(HostAggregateAllocator::try_new(host)?, DEFAULT_COMPRESSION);
        digest.ensure_capacity(1, &mut work)?;
        work.finish()?;
        Ok(digest)
    }

    fn empty(allocator: HostAggregateAllocator, compression: f64) -> Self {
        Self {
            centroids: HostVec::new_in(allocator.clone()),
            scratch: HostVec::new_in(allocator),
            compression,
            total_weight: 0.0,
            min: f64::INFINITY,
            max: f64::NEG_INFINITY,
            capacity: 0,
            sorted_prefix: 0,
            needs_merge: false,
            backwards: false,
        }
    }

    pub fn update(
        &mut self,
        value: f64,
        weight: f64,
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        if !weight.is_finite() || weight < 1.0 {
            return Err(KernelFailure::from_domain(InvalidWeight(weight)));
        }
        if value.is_nan() {
            return Err(KernelFailure::from_domain(InvalidTDigest::Sample(
                "value is NaN",
            )));
        }
        if value.is_infinite() {
            return Err(KernelFailure::from_domain(InvalidTDigest::Sample(
                "value must be finite",
            )));
        }
        if self.centroids.len() == self.capacity {
            let max = self.max_insertion_capacity();
            if self.capacity < max {
                self.ensure_capacity(self.capacity.saturating_mul(2).clamp(1, max), &mut work)?;
            } else {
                self.compact(self.compression * 2.0, &mut work)?;
                if self.centroids.len() >= self.capacity {
                    return Err(internal("Invalid size estimation for T-Digest"));
                }
            }
        }
        work.step()?;
        work.finish()?;
        self.centroids.push(Centroid {
            mean: value,
            weight,
        });
        self.total_weight += weight;
        // Comparison preserves the first zero's sign.
        if value < self.min {
            self.min = value;
        }
        if value > self.max {
            self.max = value;
        }
        self.needs_merge = true;
        Ok(())
    }

    /// Append a subsequent serialized digest. The first non-null input uses
    /// `from_bytes` to preserve its compression and already compacted state.
    pub fn merge_bytes(
        &mut self,
        bytes: &[u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<(), KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let other = wire::DigestBytes::parse(bytes)?;
        let combined = self
            .centroids
            .len()
            .checked_add(other.count())
            .ok_or(KernelFailure::ResourceExhausted)?;
        if combined > self.capacity {
            if self.needs_merge {
                self.compact(self.compression * 2.0, &mut work)?;
            }
            // A decoded Airlift digest needs no merge before appending it.
            self.ensure_capacity(self.centroids.len() + other.count(), &mut work)?;
        }
        let original_count = self.centroids.len();
        let append = (|| {
            for centroid in other.centroids() {
                self.centroids.push(centroid);
                work.step()?;
            }
            work.finish()
        })();
        if let Err(cause) = append {
            self.centroids.truncate(original_count);
            return Err(cause);
        }
        self.total_weight += other.total_weight;
        self.min = java_min(self.min, other.min);
        self.max = java_max(self.max, other.max);
        self.needs_merge = true;
        Ok(())
    }

    pub fn retained_bytes(&self) -> usize {
        let allocator = self.centroids.allocator();
        allocator.metadata_bytes()
            + (self.centroids.capacity() + self.scratch.capacity()) * size_of::<Centroid>()
    }

    fn max_insertion_capacity(&self) -> usize {
        // Java's f64-to-int conversion saturates at the signed i32 limit.
        (6.0 * (2.0 * self.compression + 10.0)) as i32 as usize
    }

    fn ensure_capacity(
        &mut self,
        capacity: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if capacity > self.capacity {
            reserve(&mut self.centroids, capacity, work)?;
            self.capacity = capacity;
        }
        Ok(())
    }

    fn snapshot(&self, work: &mut EvaluationCheckpoints<'_>) -> Result<Self, KernelFailure> {
        let mut snapshot = Self::empty(self.centroids.allocator().clone(), self.compression);
        snapshot.min = self.min;
        snapshot.max = self.max;
        snapshot.total_weight = self.total_weight;
        snapshot.backwards = self.backwards;
        snapshot.sorted_prefix = self.sorted_prefix;
        snapshot.needs_merge = self.needs_merge;
        snapshot.ensure_capacity(self.centroids.len(), work)?;
        for &centroid in &self.centroids {
            snapshot.centroids.push(centroid);
            work.step()?;
        }
        Ok(snapshot)
    }

    fn compact(
        &mut self,
        compression: f64,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        if self.centroids.is_empty() {
            return Ok(());
        }
        self.scratch.clear();
        reserve(&mut self.scratch, self.capacity, work)?;
        for &centroid in &self.centroids {
            self.scratch.push(centroid);
            work.step()?;
        }
        let prefix = self.sorted_prefix;
        if prefix < self.scratch.len() {
            order::sort(&mut self.scratch[prefix..], work)?;
            if prefix != 0 {
                let sorted = merge_sorted_runs(&self.scratch, self.capacity, prefix, work)?;
                self.scratch = sorted;
            }
        }
        compact_sorted(
            &mut self.scratch,
            self.backwards,
            self.total_weight,
            compression,
            work,
        )?;
        work.flush()?;
        std::mem::swap(&mut self.centroids, &mut self.scratch);
        self.scratch.clear();
        self.backwards = !self.backwards;
        self.needs_merge = false;
        self.sorted_prefix = self.centroids.len();
        Ok(())
    }
}

fn merge_sorted_runs(
    entries: &Centroids,
    capacity: usize,
    prefix: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<Centroids, KernelFailure> {
    let mut sorted = HostVec::new_in(entries.allocator().clone());
    reserve(&mut sorted, capacity, work)?;
    let (mut left, mut right) = (0, prefix);
    while left < prefix && right < entries.len() {
        let index = if entries[left].mean <= entries[right].mean {
            let index = left;
            left += 1;
            index
        } else {
            let index = right;
            right += 1;
            index
        };
        sorted.push(entries[index]);
        work.step()?;
    }
    for &centroid in entries[left..prefix].iter().chain(&entries[right..]) {
        sorted.push(centroid);
        work.step()?;
    }
    Ok(sorted)
}

fn compact_sorted(
    entries: &mut Centroids,
    backwards: bool,
    total_weight: f64,
    compression: f64,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let len = entries.len();
    let index = |ordinal| {
        if backwards {
            len - 1 - ordinal
        } else {
            ordinal
        }
    };
    let normalization = compression / (4.0 * (total_weight / compression).ln() + 24.0);
    let relative_limit = |q: f64| q * (1.0 - q) / normalization;
    let mut current = entries[index(0)];
    let mut kept = 0;
    let mut seen_weight = 0.0;
    let mut current_limit = relative_limit(0.0);
    for ordinal in 1..len {
        work.step()?;
        let next = entries[index(ordinal)];
        let combined = current.weight + next.weight;
        let end = java_min((seen_weight + combined) / total_weight, 1.0);
        let limit = total_weight * java_min(current_limit, relative_limit(end));
        if combined <= limit {
            current.mean += (next.mean - current.mean) * next.weight / combined;
            current.weight = combined;
        } else {
            entries[index(kept)] = current;
            kept += 1;
            seen_weight += current.weight;
            current_limit = relative_limit(seen_weight / total_weight);
            current = next;
        }
    }
    entries[index(kept)] = current;
    kept += 1;
    if backwards {
        // The backwards pass wrote into an ascending suffix of the scratch buffer.
        let start = len - kept;
        for index in 0..kept {
            entries[index] = entries[start + index];
            work.step()?;
        }
    }
    entries.truncate(kept);
    Ok(())
}

fn reserve<T>(
    values: &mut HostVec<T, HostAggregateAllocator>,
    capacity: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    work.flush()?;
    let allocator = values.allocator().clone();
    allocator.try_reserve_operation("reserve public TDigest storage", || {
        values.try_reserve_exact(capacity.saturating_sub(values.len()))
    })?;
    work.flush()
}

fn java_min(left: f64, right: f64) -> f64 {
    match left.partial_cmp(&right) {
        None if left.is_nan() => left,
        None => right,
        Some(Ordering::Equal) if left == 0.0 => f64::from_bits(left.to_bits() | right.to_bits()),
        Some(Ordering::Greater) => right,
        _ => left,
    }
}

fn java_max(left: f64, right: f64) -> f64 {
    match left.partial_cmp(&right) {
        None if left.is_nan() => left,
        None => right,
        Some(Ordering::Equal) if left == 0.0 => f64::from_bits(left.to_bits() & right.to_bits()),
        Some(Ordering::Less) => right,
        _ => left,
    }
}

#[derive(Debug)]
enum InvalidTDigest {
    Payload(&'static str),
    Quantile,
    Sample(&'static str),
}

impl fmt::Display for InvalidTDigest {
    fn fmt(&self, writer: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Payload(message) | Self::Sample(message) => writer.write_str(message),
            Self::Quantile => writer.write_str("quantiles should be in [0, 1] range"),
        }
    }
}

impl std::error::Error for InvalidTDigest {}
impl FailureProjection for InvalidTDigest {
    fn failure_fact(&self) -> FailureFact {
        use novarocks_failure_types::kernel_reason;
        FailureFact::new(
            FailureClass::Data,
            match self {
                Self::Payload(_) => kernel_reason::INVALID_TDIGEST,
                Self::Quantile => kernel_reason::INVALID_TDIGEST_QUANTILE,
                Self::Sample(_) => kernel_reason::INVALID_TDIGEST_SAMPLE,
            },
        )
    }
}
impl OuterFailureProjection for InvalidTDigest {}

#[derive(Debug)]
struct InvalidWeight(f64);

impl fmt::Display for InvalidWeight {
    fn fmt(&self, writer: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_finite() {
            write!(writer, "weight must be >= 1, was {:?}", self.0)
        } else {
            let value = if self.0.is_nan() {
                "NaN"
            } else if self.0.is_sign_negative() {
                "-Infinity"
            } else {
                "Infinity"
            };
            write!(writer, "weight must be finite, was {value}")
        }
    }
}

impl std::error::Error for InvalidWeight {}
impl FailureProjection for InvalidWeight {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::new(FailureClass::Data, INVALID_FUNCTION_ARGUMENT)
    }
}
impl OuterFailureProjection for InvalidWeight {}
