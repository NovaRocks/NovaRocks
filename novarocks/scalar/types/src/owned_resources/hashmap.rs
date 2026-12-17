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

//! Admission estimates for opaque library tables. Follow the DataFusion
//! approach of rounding for load and counting inline pairs plus control
//! bytes. These numbers grant no allocator capacity or retained ownership.
//! Limits on entry payloads use entry_layout, independently of this estimate.

use std::alloc::Layout;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum HashMapResourceError {
    SourceModel(&'static str),
    Arithmetic(&'static str),
}
impl std::fmt::Display for HashMapResourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SourceModel(detail) | Self::Arithmetic(detail) => f.write_str(detail),
        }
    }
}
impl std::error::Error for HashMapResourceError {}
use HashMapResourceError::{Arithmetic, SourceModel};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FreshTableFacts {
    pub layout: Option<Layout>,
    pub entries: usize,
    pub allocation_requests_upper_bound: usize,
    pub request_bytes_upper_bound: usize,
}

fn add(a: usize, b: usize) -> Result<usize, HashMapResourceError> {
    a.checked_add(b)
        .ok_or(Arithmetic("HashMap resource sum overflow"))
}
fn mul(a: usize, b: usize) -> Result<usize, HashMapResourceError> {
    a.checked_mul(b)
        .ok_or(Arithmetic("HashMap resource product overflow"))
}

/// Inline payload for a bounded number of key-value records. Hashing,
/// payloads referenced by a record and allocator overhead are separate.
pub fn entry_layout<K, V>(entries: usize) -> Result<Layout, HashMapResourceError> {
    Layout::array::<(K, V)>(entries).map_err(|_| Arithmetic("HashMap entry layout overflow"))
}

/// Account for the requested pairs in one block. This describes the
/// input to a reservation, independent of table growth or spare slots.
pub fn fresh_table_layout<K, V>(entries: usize) -> Result<FreshTableFacts, HashMapResourceError> {
    let layout = entry_layout::<K, V>(entries)?;
    Ok(FreshTableFacts {
        entries,
        layout: (entries != 0).then_some(layout),
        allocation_requests_upper_bound: usize::from(entries != 0),
        request_bytes_upper_bound: layout.size(),
    })
}

/// Allow one control byte per slot at 7/8 load, rounding the slot count
/// up to a power of two. Only used to estimate ordinary scratch space.
fn estimated_slots(entries: usize) -> Result<usize, HashMapResourceError> {
    mul(entries, 8)?
        .div_ceil(7)
        .checked_next_power_of_two()
        .ok_or(Arithmetic("HashMap estimate overflow"))
}

fn estimated_block<K, V>(slots: usize) -> Result<Layout, HashMapResourceError> {
    Layout::array::<(K, V)>(slots)
        .and_then(|pairs| {
            pairs
                .extend(Layout::array::<u8>(slots)?)
                .map(|(layout, _)| layout)
        })
        .map_err(|_| Arithmetic("HashMap estimate is unrepresentable"))
}

/// Visit each estimated extent once. The first refusal stops the walk.
pub fn estimate_fresh_insertions_observed<K, V, E: From<HashMapResourceError>>(
    insertion_calls: usize,
    visit: &mut impl FnMut(Layout) -> Result<(), E>,
) -> Result<(), E> {
    if insertion_calls == 0 {
        return Ok(());
    }
    let last = estimated_slots(insertion_calls)?;
    estimated_block::<K, V>(last)?;
    let mut slots = estimated_slots(1)?;
    loop {
        visit(estimated_block::<K, V>(slots)?)?;
        if slots == last {
            return Ok(());
        }
        slots = mul(slots, 2)?;
    }
}

/// Estimate cumulative admission cost, preserving control at every step.
pub fn estimate_incremental_insert_bytes_observed<K, V, E>(
    max_entries: usize,
    mut observe: impl FnMut() -> Result<(), E>,
) -> Result<usize, E>
where
    E: From<HashMapResourceError>,
{
    if max_entries == 0 {
        return Ok(0);
    }
    let mut slots = estimated_slots(1)?;
    let mut bytes = 0;
    loop {
        observe()?;
        bytes = add(bytes, estimated_block::<K, V>(slots)?.size())?;
        if mul(slots, 7)? / 8 >= max_entries {
            return Ok(bytes);
        }
        slots = mul(slots, 2)?;
    }
}

/// Public spare capacity proves that a single insertion needs no growth.
pub fn estimate_next_insert_bytes_observed<K, V, E>(
    len: usize,
    capacity: usize,
    mut observe: impl FnMut() -> Result<(), E>,
) -> Result<usize, E>
where
    E: From<HashMapResourceError>,
{
    observe()?;
    if len > capacity {
        return Err(E::from(SourceModel(
            "HashMap insertion length exceeds capacity",
        )));
    }
    if len < capacity {
        return Ok(0);
    }
    let next = add(len, 1).map_err(E::from)?;
    Ok(estimated_block::<K, V>(estimated_slots(next)?)?.size())
}

/// Charge the existing hash work units per key and byte and allow one
/// comparison per candidate, including full collisions. Callers with hard
/// CPU limits must supply the length of the actual searchable sequence.
pub fn string_operations_work_upper_bound(
    candidate_count: usize,
    operations: usize,
    total_key_bytes: usize,
    max_key_bytes: usize,
) -> Result<usize, HashMapResourceError> {
    let hash = add(
        mul(256, operations)?,
        mul(64, add(total_key_bytes, operations)?)?,
    )?;
    let candidates = mul(operations, candidate_count)?;
    let comparisons = mul(candidates, add(32, mul(2, max_key_bytes)?)?)?;
    add(hash, comparisons)
}

/// Charge each input pair and allow every key to collide with every other key.
pub fn fresh_string_table_work_upper_bound(
    unique_count: usize,
    total_key_bytes: usize,
    max_key_bytes: usize,
) -> Result<usize, HashMapResourceError> {
    if unique_count == 0 {
        return Ok(0);
    }
    let initialization = unique_count;
    add(
        add(
            initialization,
            mul(unique_count, std::mem::size_of::<(String, String)>())?,
        )?,
        string_operations_work_upper_bound(
            unique_count,
            unique_count,
            total_key_bytes,
            max_key_bytes,
        )?,
    )
}

/// Fixed-size keys include the slice length and 32 payload bytes.
pub fn byte_array32_operations_work_upper_bound(
    candidate_count: usize,
    operations: usize,
) -> Result<usize, HashMapResourceError> {
    let hash_bytes = mul(operations, add(std::mem::size_of::<usize>(), 32)?)?;
    let hash = add(mul(256, operations)?, mul(64, hash_bytes)?)?;
    let candidates = mul(operations, candidate_count)?;
    let comparisons = mul(candidates, add(32, mul(2, 32)?)?)?;
    add(hash, comparisons)
}

/// Charge one initialization and one pair per distinct input.
pub fn fresh_byte_array32_table_work_upper_bound<V>(
    unique_count: usize,
) -> Result<usize, HashMapResourceError> {
    if unique_count == 0 {
        return Ok(0);
    }
    let initialization = unique_count;
    add(
        add(
            initialization,
            mul(unique_count, std::mem::size_of::<([u8; 32], V)>())?,
        )?,
        byte_array32_operations_work_upper_bound(unique_count, unique_count)?,
    )
}

/// Preserve the source traversal charge even after entries were removed.
pub fn source_iterator_work_upper_bound(
    source_retained_bytes: usize,
    visible_entries: usize,
) -> Result<usize, HashMapResourceError> {
    add(
        mul(32, source_retained_bytes)?,
        mul(16, add(visible_entries, 1)?)?,
    )
}

#[cfg(test)]
mod tests;
