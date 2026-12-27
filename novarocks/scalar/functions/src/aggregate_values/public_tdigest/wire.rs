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

use super::{Centroid, InvalidTDigest, PublicTDigest, PublicTDigestBytes, reserve};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::{
    AggregateStateAllocator, EvaluationCheckpoints, KernelEvaluationControl, KernelFailure,
};
use allocator_api2::vec::Vec as HostVec;
use std::{mem::size_of, sync::Arc};

const FORMAT: u8 = 0;
const HEADER: usize = 1 + 4 * size_of::<f64>() + size_of::<i32>();
const CENTROID_BYTES: usize = 2 * size_of::<f64>();

fn malformed(message: &'static str) -> KernelFailure {
    KernelFailure::from_domain(InvalidTDigest::Payload(message))
}

pub(super) struct DigestBytes<'input> {
    pub(super) min: f64,
    pub(super) max: f64,
    pub(super) total_weight: f64,
    compression: f64,
    means: &'input [u8],
    weights: &'input [u8],
}

impl<'input> DigestBytes<'input> {
    pub(super) fn parse(bytes: &'input [u8]) -> Result<Self, KernelFailure> {
        let Some((&format, header_and_payload)) = bytes.split_first() else {
            return Err(malformed("TDigest format byte is missing"));
        };
        if format != FORMAT {
            return Err(malformed("Invalid TDigest format"));
        }
        let header = header_and_payload
            .get(..HEADER - 1)
            .ok_or_else(|| malformed("Truncated TDigest header"))?;
        let n = i32::from_le_bytes(header[32..36].try_into().expect("validated header"));
        let count = usize::try_from(n).map_err(|_| malformed("Invalid TDigest centroid count"))?;
        let extent = count
            .checked_mul(CENTROID_BYTES)
            .and_then(|n| HEADER.checked_add(n))
            .ok_or_else(|| malformed("TDigest centroid count exceeds its wire extent"))?;
        let body = bytes
            .get(HEADER..extent)
            .ok_or_else(|| malformed("Truncated TDigest centroids"))?;
        let (means, weights) = body.split_at(count * size_of::<f64>());
        let compression = read_double(&header[16..24]);
        if compression.is_nan() || compression < 10.0 {
            return Err(malformed("compression factor too small (< 10)"));
        }
        Ok(Self {
            min: read_double(&header[0..8]),
            max: read_double(&header[8..16]),
            compression,
            total_weight: read_double(&header[24..32]),
            means,
            weights,
        })
    }

    pub(super) fn count(&self) -> usize {
        self.means.len() / size_of::<f64>()
    }

    pub(super) fn centroids(&self) -> impl Iterator<Item = Centroid> + '_ {
        self.means
            .as_chunks::<{ size_of::<f64>() }>()
            .0
            .iter()
            .zip(self.weights.as_chunks::<{ size_of::<f64>() }>().0.iter())
            .map(|(mean, weight)| Centroid {
                mean: read_double(mean),
                weight: read_double(weight),
            })
    }
}

fn read_double(bytes: &[u8]) -> f64 {
    f64::from_le_bytes(bytes.try_into().expect("one checked f64 field"))
}

impl PublicTDigest {
    /// Validate the Airlift envelope and return only the consumed prefix.
    /// Trailing bytes disappear on a Trino deserialize/serialize round trip.
    pub fn canonical_bytes<'a>(
        bytes: &'a [u8],
        control: &dyn KernelEvaluationControl,
    ) -> Result<&'a [u8], KernelFailure> {
        control.checkpoint(0)?;
        let parsed = DigestBytes::parse(bytes)?;
        let extent = HEADER + parsed.means.len() + parsed.weights.len();
        control.checkpoint(1)?;
        Ok(&bytes[..extent])
    }

    pub fn from_bytes(
        bytes: &[u8],
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<Self, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        let value = DigestBytes::parse(bytes)?;
        let allocator = HostAggregateAllocator::try_new(host)?;
        let mut digest = Self::empty(allocator, value.compression);
        digest.ensure_capacity(value.count(), &mut work)?;
        for entry in value.centroids() {
            digest.centroids.push(entry);
            work.step()?;
        }
        digest.min = value.min;
        digest.max = value.max;
        digest.total_weight = value.total_weight;
        digest.sorted_prefix = value.count();
        work.finish()?;
        Ok(digest)
    }

    pub fn serialize(
        &self,
        control: &dyn KernelEvaluationControl,
    ) -> Result<PublicTDigestBytes, KernelFailure> {
        let mut work = EvaluationCheckpoints::new(control);
        work.flush()?;
        // A decoded value is compact already. In particular, exporting a
        // single external input preserves its chosen centroid layout.
        let mut snapshot;
        let value = if self.needs_merge {
            snapshot = self.snapshot(&mut work)?;
            snapshot.compact(self.compression, &mut work)?;
            &snapshot
        } else {
            self
        };
        let count =
            i32::try_from(value.centroids.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
        let size = value
            .centroids
            .len()
            .checked_mul(CENTROID_BYTES)
            .and_then(|n| HEADER.checked_add(n))
            .filter(|&extent| i32::try_from(extent).is_ok())
            .ok_or(KernelFailure::ResourceExhausted)?;
        let mut bytes = HostVec::new_in(value.centroids.allocator().clone());
        reserve(&mut bytes, size, &mut work)?;
        bytes.push(FORMAT);
        for field in [value.min, value.max, value.compression, value.total_weight] {
            bytes.extend_from_slice(&field.to_le_bytes());
            work.step()?;
        }
        bytes.extend_from_slice(&count.to_le_bytes());
        for entry in &value.centroids {
            bytes.extend_from_slice(&entry.mean.to_le_bytes());
            work.step()?;
        }
        for entry in &value.centroids {
            bytes.extend_from_slice(&entry.weight.to_le_bytes());
            work.step()?;
        }
        work.finish()?;
        Ok(bytes)
    }
}
