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

//! Borrowed inspection of public Airlift payloads and bounded serialization.

use crate::KernelFailure;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarWork, aggregate_vec_with_capacity};
use crate::kernel_control::internal;

use super::super::hll_math::{SPARSE_PRECISION, SPARSE_RANK_MASK, register_count};
use super::{HllReadError, MAX_DENSE_PRECISION, PublicHllBytes};

const SPARSE_V1: u8 = 0;
const DENSE_V1: u8 = 1;
const SPARSE_V2: u8 = 2;
const DENSE_V2: u8 = 3;
const MAX_DELTA: u8 = 15;

pub(super) struct Decoded<'a> {
    pub(super) precision: u8,
    pub(super) payload: Payload<'a>,
}

pub(super) enum Payload<'a> {
    Sparse(Sparse<'a>),
    Dense(Dense<'a>),
}

impl<'a> Decoded<'a> {
    pub(super) fn parse(
        bytes: &'a [u8],
        step: &mut impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Self, HllReadError> {
        let (precision, payload) = match bytes {
            [SPARSE_V2, p, rest @ ..] => {
                check_precision(*p, SPARSE_PRECISION as u8)?;
                (*p, Payload::Sparse(Sparse::parse(rest, step)?))
            }
            [tag @ (DENSE_V1 | DENSE_V2), p, rest @ ..] => {
                check_precision(*p, MAX_DENSE_PRECISION)?;
                (*p, Payload::Dense(Dense::parse(*tag, *p, rest, step)?))
            }
            [SPARSE_V1, ..] => {
                return Err(HllReadError::Invalid(
                    "Sparse v1 encoding no longer supported",
                ));
            }
            [] | [SPARSE_V2 | DENSE_V1 | DENSE_V2] => {
                return Err(HllReadError::Invalid("HyperLogLog header is truncated"));
            }
            _ => return Err(HllReadError::Invalid("Cannot deserialize HyperLogLog")),
        };
        Ok(Self { precision, payload })
    }
}

pub(super) struct Sparse<'a>(&'a [[u8; 4]]);

impl<'a> Sparse<'a> {
    fn parse(
        bytes: &'a [u8],
        step: &mut impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Self, HllReadError> {
        let [low, high, rest @ ..] = bytes else {
            return Err(HllReadError::Invalid(
                "HyperLogLog sparse count is truncated",
            ));
        };
        let (words, trailing) = rest.as_chunks::<4>();
        let count = i16::from_le_bytes([*low, *high]);
        if count < 0 || words.len() != count as usize || !trailing.is_empty() {
            return Err(HllReadError::Invalid(
                "HyperLogLog sparse extent is invalid",
            ));
        }
        let result = Self(words);
        let mut previous = None;
        for entry in result.entries() {
            step()?;
            let prefix = super::sparse_prefix(entry);
            if previous.is_some_and(|previous| previous >= prefix)
                || entry & SPARSE_RANK_MASK > u64::BITS - SPARSE_PRECISION
            {
                return Err(HllReadError::Invalid(
                    "HyperLogLog sparse registers are invalid",
                ));
            }
            previous = Some(prefix);
        }
        Ok(result)
    }

    pub(super) fn len(&self) -> usize {
        self.0.len()
    }

    pub(super) fn entries(&self) -> impl Iterator<Item = u32> + use<'a> {
        self.0.iter().copied().map(u32::from_le_bytes)
    }
}

pub(super) struct Dense<'a> {
    precision: u8,
    baseline: u8,
    deltas: &'a [u8],
    overflow: Overflow<'a>,
}

enum Overflow<'a> {
    Legacy(Option<(usize, u8)>),
    Current {
        buckets: &'a [[u8; 2]],
        values: &'a [u8],
    },
}

impl Overflow<'_> {
    fn buckets_and_values(&self) -> impl Iterator<Item = (usize, u8)> {
        let (legacy, buckets, values) = match self {
            Self::Legacy(legacy) => (*legacy, &[][..], &[][..]),
            Self::Current { buckets, values } => (None, *buckets, *values),
        };
        legacy.into_iter().chain(
            buckets
                .iter()
                .map(|bucket| u16::from_le_bytes(*bucket) as usize)
                .zip(values.iter().copied()),
        )
    }
}

impl<'a> Dense<'a> {
    fn parse(
        tag: u8,
        precision: u8,
        rest: &'a [u8],
        step: &mut impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<Self, HllReadError> {
        let (&baseline, packed) = rest.split_first().ok_or(HllReadError::Invalid(
            "HyperLogLog dense baseline is truncated",
        ))?;
        let buckets = register_count(precision);
        let (deltas, tail) = packed
            .split_at_checked(buckets / 2)
            .ok_or(HllReadError::Invalid(
                "HyperLogLog dense registers are truncated",
            ))?;
        let overflow = if tag == DENSE_V1 {
            let [low, high, value] = tail else {
                return Err(HllReadError::Invalid(
                    "HyperLogLog dense v1 overflow has invalid extent",
                ));
            };
            let bucket = i16::from_le_bytes([*low, *high]);
            // Airlift v1 used a negative bucket as an empty sentinel.
            let item = (bucket >= 0 && (*value as i8) > 0).then_some((bucket as usize, *value));
            Overflow::Legacy(item)
        } else {
            let [low, high, rest @ ..] = tail else {
                return Err(HllReadError::Invalid(
                    "HyperLogLog dense overflow count is truncated",
                ));
            };
            let count = u16::from_le_bytes([*low, *high]) as usize;
            if count > buckets || rest.len() != 3 * count {
                return Err(HllReadError::Invalid(
                    "HyperLogLog dense overflow has invalid extent",
                ));
            }
            let (packed_buckets, values) = rest.split_at(2 * count);
            let (buckets, _) = packed_buckets.as_chunks::<2>();
            Overflow::Current { buckets, values }
        };
        let output = Self {
            precision,
            baseline,
            deltas,
            overflow,
        };
        output.validate(step)?;
        Ok(output)
    }

    fn validate(
        &self,
        step: &mut impl FnMut() -> Result<(), KernelFailure>,
    ) -> Result<(), HllReadError> {
        let maximum = u64::BITS - u32::from(self.precision) + 1;
        let mut previous = None;
        for (bucket, value) in self.overflow.buckets_and_values() {
            step()?;
            if bucket >= self.deltas.len() * 2
                || previous.is_some_and(|previous| previous >= bucket)
                || value == 0
                || self.delta(bucket) != MAX_DELTA
                || u32::from(self.baseline) + u32::from(MAX_DELTA) + u32::from(value) > maximum
            {
                return Err(HllReadError::Invalid(
                    "HyperLogLog dense overflow register is invalid",
                ));
            }
            previous = Some(bucket);
        }
        let mut has_baseline = false;
        for byte in self.deltas {
            step()?;
            let high = byte >> 4;
            let low = byte & MAX_DELTA;
            has_baseline |= high == 0 || low == 0;
            if u32::from(self.baseline) + u32::from(high.max(low)) > maximum {
                return Err(HllReadError::Invalid(
                    "HyperLogLog dense register rank is invalid",
                ));
            }
        }
        if !has_baseline {
            return Err(HllReadError::Invalid(
                "HyperLogLog dense baseline has no matching register",
            ));
        }
        Ok(())
    }

    pub(super) fn precision(&self) -> u8 {
        self.precision
    }

    fn delta(&self, bucket: usize) -> u8 {
        let packed = self.deltas[bucket / 2];
        if bucket.is_multiple_of(2) {
            packed >> 4
        } else {
            packed & MAX_DELTA
        }
    }

    pub(super) fn ranks(&self) -> impl Iterator<Item = u8> {
        let mut overflows = self.overflow.buckets_and_values().peekable();
        (0..self.deltas.len() * 2).map(move |bucket| {
            let overflow = match overflows.peek() {
                Some(&(at, value)) if at == bucket => {
                    overflows.next();
                    value
                }
                _ => 0,
            };
            self.baseline + self.delta(bucket) + overflow
        })
    }
}

pub(super) fn encode_sparse(
    precision: u8,
    entries: &[u32],
    allocator: &HostAggregateAllocator,
    work: &mut ScalarWork<'_, '_>,
) -> Result<PublicHllBytes, KernelFailure> {
    let count = i16::try_from(entries.len())
        .map_err(|_| internal("HyperLogLog sparse serialization count overflow"))?;
    let extent = 4 + size_of_val(entries);
    let mut bytes = aggregate_vec_with_capacity(
        allocator,
        extent,
        "serialize public sparse HyperLogLog",
        work,
    )?;
    bytes.extend_from_slice(&[SPARSE_V2, precision]);
    bytes.extend_from_slice(&count.to_le_bytes());
    for entry in entries {
        work.step()?;
        bytes.extend_from_slice(&entry.to_le_bytes());
    }
    Ok(bytes)
}

pub(super) fn encode_dense(
    precision: u8,
    registers: &[u8],
    allocator: &HostAggregateAllocator,
    work: &mut ScalarWork<'_, '_>,
) -> Result<PublicHllBytes, KernelFailure> {
    let mut baseline = u8::MAX;
    for &rank in registers {
        work.step()?;
        baseline = baseline.min(rank);
    }
    let threshold = baseline + MAX_DELTA;
    let mut count = 0;
    for &rank in registers {
        work.step()?;
        count += usize::from(rank > threshold);
    }
    let count = u16::try_from(count)
        .map_err(|_| internal("HyperLogLog dense serialization overflow count exceeds u16"))?;
    let extent = 5 + registers.len() / 2 + 3 * usize::from(count);
    let mut bytes = aggregate_vec_with_capacity(
        allocator,
        extent,
        "serialize public dense HyperLogLog",
        work,
    )?;
    bytes.extend_from_slice(&[DENSE_V2, precision, baseline]);
    for [high, low] in registers.as_chunks::<2>().0 {
        work.step()?;
        bytes.push(((*high - baseline).min(MAX_DELTA) << 4) | (*low - baseline).min(MAX_DELTA));
    }
    bytes.extend_from_slice(&count.to_le_bytes());
    for (bucket, &rank) in registers.iter().enumerate() {
        work.step()?;
        if rank > threshold {
            bytes.extend_from_slice(&(bucket as u16).to_le_bytes());
        }
    }
    for &rank in registers {
        work.step()?;
        if rank > threshold {
            bytes.push(rank - threshold);
        }
    }
    Ok(bytes)
}

fn check_precision(precision: u8, maximum: u8) -> Result<(), HllReadError> {
    if !(1..=maximum).contains(&precision) {
        return Err(HllReadError::Invalid(
            "HyperLogLog precision is out of range",
        ));
    }
    Ok(())
}
