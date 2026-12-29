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

//! Exact row lookup for the signed integer carriers of a validated membership leaf.
//! The original ordered bytes stay with the artifact for connector range queries.

use std::hash::Hash;

use arrow::datatypes::DataType;
use hashbrown::HashSet;
use novarocks_execution::runtime_filter::{
    KernelEvaluationControl, MAX_UNOBSERVED_KERNEL_WORK, MembershipValuesRef,
    RuntimeFilterArtifactQueryError, RuntimeFilterControlledQueryError,
};

use crate::runtime_filter::artifact::{PhysicalArtifact, ResidentMembershipIndex};

// Design: ADR-0443 (docs/adr/ADR-0443-probe-runtime-filter-membership-in-batches.md)
pub(super) enum IntegerIndex {
    Int8(Index<i8>),
    Int16(Index<i16>),
    Int32(Index<i32>),
    Int64(Index<i64>),
}

pub(super) enum Index<T> {
    Bitmap { min: T, max: T, words: Vec<u64> },
    Hash(HashSet<T>),
}

impl IntegerIndex {
    pub(super) fn prepare(
        artifact: &PhysicalArtifact,
        data_type: &DataType,
    ) -> Result<Option<Self>, RuntimeFilterArtifactQueryError> {
        use RuntimeFilterArtifactQueryError::ContractViolation;
        let Some(ResidentMembershipIndex::Fixed {
            tag, values, count, ..
        }) = artifact.membership_index()
        else {
            return Ok(None);
        };
        if *count == 0 {
            return Ok(None);
        }
        let bytes = artifact
            .canonical_bytes()
            .get(values.clone())
            .ok_or(ContractViolation)?;
        let index = match (data_type, *tag) {
            (DataType::Int8, 2) => Self::Int8(Index::decode(bytes, *count, i8::from_be_bytes)?),
            (DataType::Int16, 3) => Self::Int16(Index::decode(bytes, *count, i16::from_be_bytes)?),
            (DataType::Int32, 4) | (DataType::Date32, 10) => {
                Self::Int32(Index::decode(bytes, *count, i32::from_be_bytes)?)
            }
            (DataType::Int64, 5) | (DataType::Timestamp(_, None), 11) => {
                Self::Int64(Index::decode(bytes, *count, i64::from_be_bytes)?)
            }
            (_, 2..=5 | 10 | 11) => return Err(ContractViolation),
            _ => return Ok(None),
        };
        Ok(Some(index))
    }

    pub(super) fn probe(
        &self,
        values: MembershipValuesRef<'_>,
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        match (self, values) {
            (Self::Int8(index), MembershipValuesRef::Int8(keys)) => {
                index.probe(keys, hits, control)
            }
            (Self::Int16(index), MembershipValuesRef::Int16(keys)) => {
                index.probe(keys, hits, control)
            }
            (Self::Int32(index), MembershipValuesRef::Int32(keys)) => {
                index.probe(keys, hits, control)
            }
            (Self::Int64(index), MembershipValuesRef::Int64(keys)) => {
                index.probe(keys, hits, control)
            }
            _ => Err(RuntimeFilterArtifactQueryError::Unsupported.into()),
        }
    }
}

impl<T: Copy + Ord + Hash + Into<i128>> Index<T> {
    fn decode<const WIDTH: usize>(
        bytes: &[u8],
        count: usize,
        decode: impl Fn([u8; WIDTH]) -> T,
    ) -> Result<Self, RuntimeFilterArtifactQueryError> {
        let (encoded, tail) = bytes.as_chunks::<WIDTH>();
        if !tail.is_empty() || encoded.len() != count {
            return Err(RuntimeFilterArtifactQueryError::ContractViolation);
        }
        // prepare excluded empty sets. The leaf codec validated signed sort order.
        let min = decode(encoded[0]);
        let max = decode(encoded[count - 1]);
        // The inclusive span of the full i64 domain is 2^64.
        let lower: i128 = min.into();
        let upper: i128 = max.into();
        let span = (upper - lower + 1) as u128;
        let word_count = span.div_ceil(64);
        let keys = encoded.iter().copied().map(decode);
        // Use the Velox density rule: small maps or at most four words per key.
        if word_count <= 32u128.max(4 * count as u128)
            && word_count <= (isize::MAX as u128) / size_of::<u64>() as u128
        {
            let mut words = vec![0u64; word_count as usize];
            for key in keys {
                let offset = (key.into() - lower) as u64;
                words[(offset / 64) as usize] |= 1 << (offset % 64);
            }
            Ok(Self::Bitmap { min, max, words })
        } else {
            let mut table = HashSet::with_capacity(count);
            table.extend(keys);
            Ok(Self::Hash(table))
        }
    }

    fn probe(
        &self,
        keys: &[T],
        hits: &mut [u64],
        control: Option<&dyn KernelEvaluationControl>,
    ) -> Result<(), RuntimeFilterControlledQueryError> {
        match self {
            Self::Bitmap { min, max, words } => {
                let lower: i128 = (*min).into();
                probe_words(keys, hits, control, |key| {
                    if key < *min || key > *max {
                        return false;
                    }
                    let offset = (key.into() - lower) as u64;
                    words[(offset / 64) as usize] & (1 << (offset % 64)) != 0
                })
            }
            Self::Hash(table) => probe_words(keys, hits, control, |key| table.contains(&key)),
        }
    }
}

fn probe_words<T: Copy>(
    keys: &[T],
    hits: &mut [u64],
    control: Option<&dyn KernelEvaluationControl>,
    contains: impl Fn(T) -> bool,
) -> Result<(), RuntimeFilterControlledQueryError> {
    const WINDOW: usize = MAX_UNOBSERVED_KERNEL_WORK as usize;
    const _: () = assert!(WINDOW.is_multiple_of(64));
    for (block, output) in keys.chunks(WINDOW).zip(hits.chunks_mut(WINDOW / 64)) {
        for (chunk, word) in block.chunks(64).zip(output) {
            let mut bits = 0;
            for (bit, &key) in chunk.iter().enumerate() {
                bits |= u64::from(contains(key)) << bit;
            }
            *word = bits;
        }
        if let Some(control) = control {
            control.checkpoint(block.len() as u32)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
