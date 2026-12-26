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

use super::{DEFAULT_MAX_HASHES, Entries, SetDigestBytes, SetDigestEntry, invalid_setdigest};
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarWork, aggregate_vec_with_capacity};
use crate::kernel_control::internal;
use crate::{EvaluationCheckpoints, KernelEvaluationControl, KernelFailure};

const WIRE_VERSION: u8 = 1;
const HLL_PREFIX_BYTES: usize = 1 + size_of::<i32>();
const SAMPLE_HEADER_BYTES: usize = 2 * size_of::<i32>();
const KEY_BYTES: usize = size_of::<i64>();
const COUNT_BYTES: usize = size_of::<i16>();

/// This cast owns the outer prefix only. It may return an archived or corrupt
/// HLL unchanged. Each subsequent HyperLogLog operation validates its value.
pub fn setdigest_hll_bytes<'a>(
    bytes: &'a [u8],
    control: &dyn KernelEvaluationControl,
) -> Result<&'a [u8], KernelFailure> {
    control.checkpoint(0)?;
    let (hll, _) = split_hll(
        bytes,
        "Legacy version of SetDigest cannot cast to HyperLogLog",
    )?;
    Ok(hll)
}

pub(super) fn split_hll<'a>(
    bytes: &'a [u8],
    bad_version: &str,
) -> Result<(&'a [u8], &'a [u8]), KernelFailure> {
    if field::<1>(bytes, 0, 0, bytes.len())?[0] != WIRE_VERSION {
        return Err(invalid_setdigest(bad_version));
    }
    let extent = i32::from_le_bytes(field(bytes, 1, 0, bytes.len())?);
    let length = usize::try_from(extent).map_err(|_| invalid_setdigest(extent.to_string()))?;
    let payload = &bytes[HLL_PREFIX_BYTES..];
    payload
        .split_at_checked(length)
        .ok_or_else(|| range_error(HLL_PREFIX_BYTES, length, bytes.len()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Origin {
    Public,
    Partial,
}

pub(super) fn read_entries(
    bytes: &[u8],
    full_len: usize,
    origin: Origin,
    allocator: &HostAggregateAllocator,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(i32, Entries), KernelFailure> {
    let start = full_len - bytes.len();
    let max_hashes = i32::from_le_bytes(field(bytes, 0, start, full_len)?);
    let declared = i32::from_le_bytes(field(bytes, size_of::<i32>(), start, full_len)?);
    if origin == Origin::Partial
        && (max_hashes != DEFAULT_MAX_HASHES || !(0..=DEFAULT_MAX_HASHES).contains(&declared))
    {
        return Err(internal("Invalid SetDigest partial sample dimensions"));
    }
    if declared < 0 {
        // The source decoder only uses a negative count to seek to the
        // counts offset and executes zero entry iterations.
        let key_extent = i64::from(declared.wrapping_mul(KEY_BYTES as i32));
        let counts_position = start as i64 + SAMPLE_HEADER_BYTES as i64 + key_extent;
        if !(0..=full_len as i64).contains(&counts_position) {
            return Err(invalid_setdigest("Invalid SetDigest count position"));
        }
        return Ok((max_hashes, Entries::new_in(allocator.clone())));
    }
    let count = declared as usize;
    let key_extent = count
        .checked_mul(KEY_BYTES)
        .ok_or_else(|| invalid_setdigest("Invalid SetDigest key extent"))?;
    let counts_start = SAMPLE_HEADER_BYTES
        .checked_add(key_extent)
        .ok_or_else(|| invalid_setdigest("Invalid SetDigest count position"))?;
    if counts_start > bytes.len() {
        return Err(invalid_setdigest("Invalid SetDigest count position"));
    }
    let counts = &bytes[counts_start..];
    let count_extent = count
        .checked_mul(COUNT_BYTES)
        .ok_or_else(|| invalid_setdigest("Invalid SetDigest count extent"))?;
    if origin == Origin::Partial && counts.len() != count_extent {
        return Err(internal("Invalid SetDigest partial length"));
    }
    let counts = counts.get(..count_extent).ok_or_else(|| {
        range_error(
            start + counts_start + counts.len() / COUNT_BYTES * COUNT_BYTES,
            COUNT_BYTES,
            full_len,
        )
    })?;
    let keys = &bytes[SAMPLE_HEADER_BYTES..counts_start];
    let mut entries = aggregate_vec_with_capacity(
        allocator,
        count,
        "allocate decoded SetDigest samples",
        &mut ScalarWork::new(Some(work)),
    )?;
    let mut canonical = true;
    for (key, count) in keys
        .as_chunks::<KEY_BYTES>()
        .0
        .iter()
        .zip(counts.as_chunks::<COUNT_BYTES>().0)
    {
        work.step()?;
        let key = i64::from_le_bytes(*key);
        let count = i16::from_le_bytes(*count);
        canonical &= entries
            .last()
            .is_none_or(|entry: &SetDigestEntry| entry.key < key);
        if origin == Origin::Partial && (!canonical || count <= 0) {
            return Err(internal("Invalid SetDigest partial sample entry"));
        }
        entries.push(SetDigestEntry { key, count });
    }
    if !canonical {
        normalize(&mut entries, work)?;
    }
    Ok((max_hashes, entries))
}

fn normalize(
    entries: &mut Entries,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let len = entries.len();
    let mut scratch = aggregate_vec_with_capacity(
        entries.allocator(),
        len,
        "sort imported SetDigest samples",
        &mut ScalarWork::new(Some(work)),
    )?;
    // An external value may contain unsorted or repeated keys. A stable
    // merge sort keeps the last encoded count, as Trino's map reader does.
    let mut span = 1usize;
    while span < len {
        let next_span = span.saturating_mul(2);
        for pair in entries.chunks(next_span) {
            let (mut left, mut right) = pair.split_at(span.min(pair.len()));
            while !left.is_empty() || !right.is_empty() {
                work.step()?;
                let side = match (left.first(), right.first()) {
                    (Some(left_entry), Some(right_entry)) if left_entry.key <= right_entry.key => {
                        &mut left
                    }
                    (_, Some(_)) => &mut right,
                    (_, None) => &mut left,
                };
                scratch.push(super::take_first(side));
            }
        }
        std::mem::swap(entries, &mut scratch);
        scratch.clear();
        span = next_span;
    }
    let mut unique = 0;
    for index in 0..len {
        work.step()?;
        let entry = entries[index];
        if unique > 0 && entries[unique - 1].key == entry.key {
            entries[unique - 1] = entry;
        } else {
            entries[unique] = entry;
            unique += 1;
        }
    }
    entries.truncate(unique);
    Ok(())
}

pub(super) fn encode(
    max_hashes: i32,
    hll: &[u8],
    entries: &[SetDigestEntry],
    allocator: &HostAggregateAllocator,
    control: &dyn KernelEvaluationControl,
) -> Result<SetDigestBytes, KernelFailure> {
    let hll_length = i32::try_from(hll.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    let count = i32::try_from(entries.len()).map_err(|_| KernelFailure::ResourceExhausted)?;
    let sample_extent = entries
        .len()
        .checked_mul(KEY_BYTES + COUNT_BYTES)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let size = (HLL_PREFIX_BYTES + SAMPLE_HEADER_BYTES)
        .checked_add(hll.len())
        .and_then(|size| size.checked_add(sample_extent))
        .filter(|&size| size <= i32::MAX as usize)
        .ok_or(KernelFailure::ResourceExhausted)?;
    let mut work = EvaluationCheckpoints::new(control);
    let mut result = aggregate_vec_with_capacity(
        allocator,
        size,
        "allocate SetDigest wire value",
        &mut ScalarWork::new(Some(&mut work)),
    )?;
    result.push(WIRE_VERSION);
    result.extend_from_slice(&hll_length.to_le_bytes());
    for chunk in hll.chunks(crate::MAX_UNOBSERVED_KERNEL_WORK as usize) {
        control.checkpoint(chunk.len() as u32)?;
        result.extend_from_slice(chunk);
    }
    result.extend_from_slice(&max_hashes.to_le_bytes());
    result.extend_from_slice(&count.to_le_bytes());
    for entry in entries {
        work.step()?;
        result.extend_from_slice(&entry.key.to_le_bytes());
    }
    for entry in entries {
        work.step()?;
        result.extend_from_slice(&entry.count.to_le_bytes());
    }
    work.finish()?;
    Ok(result)
}

fn field<const N: usize>(
    bytes: &[u8],
    offset: usize,
    start: usize,
    total: usize,
) -> Result<[u8; N], KernelFailure> {
    bytes
        .get(offset..offset + N)
        .map(|slice| slice.try_into().expect("checked field extent"))
        .ok_or_else(|| range_error(start + offset, N, total))
}

fn range_error(offset: usize, field: usize, total: usize) -> KernelFailure {
    invalid_setdigest(format!(
        "Range [{offset}, {offset} + {field}) out of bounds for length {total}"
    ))
}
