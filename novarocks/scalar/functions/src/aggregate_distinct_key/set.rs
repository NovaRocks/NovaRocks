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

//! The keys one group has seen for one DISTINCT call. A caller lends a key and
//! learns whether its row contributes. Exchange encodings stay with the callers.

use super::{Bound, Bytes, equal, extend};
use crate::KernelFailure;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::aggregate_scalar::{ScalarSlice, ScalarStateAllocator};
use crate::kernel_input::EvaluationCheckpoints;
use allocator_api2::vec::Vec as HostVec;
use hashbrown::{hash_map::DefaultHashBuilder, raw::RawTable};
use std::hash::{BuildHasher, Hasher};

#[cfg(test)]
mod tests;

const BLOCK: usize = 4096;
const SHORT_KEY: usize = 64;

struct Entry {
    hash: u64,
    bytes: ScalarSlice<u8, HostAggregateAllocator>,
}

pub struct DistinctKeys {
    table: RawTable<Entry, HostAggregateAllocator>,
    hasher: DefaultHashBuilder,
    key_bytes: usize,
    // Rows whose keys never match, such as some VARIANT values.
    independent: i64,
}

impl std::fmt::Debug for DistinctKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DistinctKeys")
            .field("keys", &self.table.len())
            .field("independent", &self.independent)
            .finish_non_exhaustive()
    }
}

impl DistinctKeys {
    pub fn new(allocator: HostAggregateAllocator) -> Self {
        Self {
            table: RawTable::new_in(allocator),
            hasher: DefaultHashBuilder::default(),
            key_bytes: 0,
            independent: 0,
        }
    }

    pub fn allocator(&self) -> &HostAggregateAllocator {
        self.table.allocator()
    }

    pub fn len(&self) -> usize {
        self.table.len()
    }

    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    pub fn independent(&self) -> i64 {
        self.independent
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        // SAFETY: the shared borrow of this table outlives the iterator, and
        // every bucket it yields is a live entry.
        unsafe { self.table.iter() }.map(|bucket| unsafe { bucket.as_ref() }.bytes.as_slice())
    }

    /// Payload held beyond the inline fields, as actually allocated.
    pub fn retained_bytes(&self) -> usize {
        self.table.allocation_info().1.size() + self.key_bytes
    }

    /// Forget every key and keep the table for the next frame.
    pub fn clear(&mut self, work: &mut EvaluationCheckpoints<'_>) -> Result<(), KernelFailure> {
        self.key_bytes = 0;
        self.independent = 0;
        for _ in self.table.drain() {
            work.step()?;
        }
        Ok(())
    }

    /// Decide whether the bound argument at `row` contributes.
    pub fn admit(
        &mut self,
        bound: &Bound<'_>,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        self.admit_row([(bound, row)], work)
    }

    /// Decide whether one row of bound arguments contributes. Each written key
    /// is self-delimiting, so their concatenation identifies the whole row.
    pub fn admit_row<'k, 'a: 'k>(
        &mut self,
        arguments: impl IntoIterator<Item = (&'k Bound<'a>, usize)>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        // Scalars and short rows are written on the stack, so a repeated value
        // reaches its lookup without allocating.
        let allocator = self.allocator().clone();
        let mut short = [0_u8; SHORT_KEY];
        let mut len = 0;
        let mut long: Option<Bytes> = None;
        let control = work.control();
        for (bound, row) in arguments {
            let matchable = bound.write(&allocator, row, work, control, &mut |bytes| {
                if let Some(key) = &mut long {
                    return extend(key, bytes);
                }
                if let Some(slot) = short.get_mut(len..len + bytes.len()) {
                    slot.copy_from_slice(bytes);
                    len += bytes.len();
                    return Ok(());
                }
                let key = long.insert(Bytes::new_in(allocator.clone()));
                extend(key, &short[..len])?;
                extend(key, bytes)
            })?;
            if !matchable {
                self.add_independent(1);
                return Ok(true);
            }
        }
        self.insert(long.as_deref().unwrap_or(&short[..len]), work)
    }

    pub fn add_independent(&mut self, rows: i64) {
        self.independent += rows;
    }

    /// Only a first occurrence reserves a slot and copies the key.
    pub fn insert(
        &mut self,
        key: &[u8],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let hash = self.hash(key, work)?;
        self.insert_hashed(hash, key, work)
    }

    fn hash(&self, key: &[u8], work: &mut EvaluationCheckpoints<'_>) -> Result<u64, KernelFailure> {
        let mut hasher = self.hasher.build_hasher();
        hasher.write_usize(key.len());
        for block in key.chunks(BLOCK) {
            work.advance(block.len())?;
            hasher.write(block);
        }
        Ok(hasher.finish())
    }

    // The hash only narrows the search. Entries with an equal hash are still
    // compared in full, and an interrupted comparison is not a miss.
    fn insert_hashed(
        &mut self,
        hash: u64,
        key: &[u8],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let mut refusal = None;
        let seen = self
            .table
            .get(hash, |entry| {
                if refusal.is_some() || entry.hash != hash {
                    return false;
                }
                equal(&entry.bytes, key, work).unwrap_or_else(|cause| {
                    refusal = Some(cause);
                    false
                })
            })
            .is_some();
        if let Some(cause) = refusal {
            return Err(cause);
        }
        if seen {
            return Ok(false);
        }
        work.flush()?;
        let allocator = self.allocator().clone();
        allocator.try_reserve_operation("reserve aggregate DISTINCT table", || {
            self.table.try_reserve(1, |entry| entry.hash)
        })?;
        let mut bytes = HostVec::new_in(allocator.clone());
        allocator.try_reserve_operation("reserve aggregate DISTINCT key", || {
            bytes.try_reserve_exact(key.len())
        })?;
        for block in key.chunks(BLOCK) {
            work.advance(block.len())?;
            bytes.extend_from_slice(block);
        }
        self.key_bytes += bytes.len();
        self.table.insert(
            hash,
            Entry {
                hash,
                bytes: ScalarSlice::from_exact(bytes),
            },
            |entry| entry.hash,
        );
        Ok(true)
    }
}
