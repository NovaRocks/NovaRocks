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

//! Exchange encodings of one COUNT DISTINCT state. The keys themselves live in
//! the shared set. Numeric DISTINCT sum and avg use another, fixed-width codec.

use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_distinct_key::{Bytes, DistinctKeys};
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
use novarocks_functions::kernel_input::EvaluationCheckpoints;

#[path = "aggregate_count_distinct_source_failure.rs"]
mod source_failure;
#[cfg(test)]
#[path = "aggregate_count_distinct_core_tests.rs"]
mod tests;

// This would be an impossible key count in the plain encoding.
const HEADER: [u8; 4] = *b"VDC\x81";
const BLOCK: usize = 4096;

/// The binding fixes one encoding for every phase of a call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum CountWire {
    /// A key count, then length-prefixed keys. Trailing bytes are ignored.
    Plain,
    /// A header and the independent row count precede the same key list.
    /// Its keys are never empty, and nothing may follow them.
    Variant,
}

/// Distinct keys plus the rows that match nothing.
pub(super) fn count(keys: &DistinctKeys) -> Result<i64, KernelFailure> {
    source_failure::checked_count_add(keys.independent(), source_failure::cardinality(keys.len())?)
}

impl CountWire {
    pub(super) fn encode(
        self,
        keys: &DistinctKeys,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Bytes, KernelFailure> {
        let mut out = Bytes::new_in(keys.allocator().clone());
        if self == Self::Variant {
            append(&mut out, &HEADER, work)?;
            append(&mut out, &keys.independent().to_le_bytes(), work)?;
        }
        append_extent(&mut out, source_failure::Length::SetCount, keys.len(), work)?;
        for key in keys.iter() {
            append_extent(&mut out, source_failure::Length::KeyBytes, key.len(), work)?;
            append(&mut out, key, work)?;
        }
        Ok(out)
    }

    /// Each incoming key stays borrowed until it enters the set.
    pub(super) fn merge(
        self,
        keys: &mut DistinctKeys,
        mut state: &[u8],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        let mut independent = 0;
        if self == Self::Variant {
            state = state
                .strip_prefix(&HEADER)
                .ok_or_else(source_failure::malformed)?;
            independent = i64::from_le_bytes(take(&mut state, 8)?.try_into().unwrap());
            if independent < 0 {
                return Err(source_failure::malformed());
            }
        }
        let incoming = extent(&mut state)?;
        let shortest = 4 + usize::from(self == Self::Variant);
        if incoming > state.len() / shortest {
            return Err(source_failure::malformed());
        }
        source_failure::checked_count_add(count(keys)?, independent)?;
        keys.add_independent(independent);
        for _ in 0..incoming {
            work.step()?;
            let width = extent(&mut state)?;
            if self == Self::Variant && width == 0 {
                return Err(source_failure::malformed());
            }
            keys.insert(take(&mut state, width)?, work)?;
        }
        if self == Self::Variant && !state.is_empty() {
            return Err(source_failure::malformed());
        }
        Ok(())
    }
}

fn append(
    out: &mut Bytes,
    bytes: &[u8],
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    let allocator = out.allocator().clone();
    allocator.try_reserve_operation("reserve COUNT DISTINCT state", || {
        out.try_reserve(bytes.len())
    })?;
    for block in bytes.chunks(BLOCK) {
        work.advance(block.len())?;
        out.extend_from_slice(block);
    }
    Ok(())
}

fn append_extent(
    out: &mut Bytes,
    kind: source_failure::Length,
    width: usize,
    work: &mut EvaluationCheckpoints<'_>,
) -> Result<(), KernelFailure> {
    append(
        out,
        &source_failure::encoded_len(kind, width)?.to_le_bytes(),
        work,
    )
}

fn take<'a>(state: &mut &'a [u8], length: usize) -> Result<&'a [u8], KernelFailure> {
    let (prefix, remaining) = state
        .split_at_checked(length)
        .ok_or_else(source_failure::malformed)?;
    *state = remaining;
    Ok(prefix)
}

fn extent(state: &mut &[u8]) -> Result<usize, KernelFailure> {
    Ok(u32::from_le_bytes(take(state, 4)?.try_into().unwrap()) as usize)
}
