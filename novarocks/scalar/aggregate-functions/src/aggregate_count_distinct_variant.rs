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

//! Variant-aware exact DISTINCT state. Only matchable canonical keys enter
//! the set. Independent occurrences carry a separate checked cardinality.

use super::{CountBuffer, ScalarStateAllocator, ScalarWork, source_failure};
use allocator_api2::vec::Vec as StateVec;
use hashbrown::{HashTable, hash_map::DefaultHashBuilder};
use novarocks_functions::{KernelFailure, aggregate_scalar};
use std::hash::{BuildHasher, Hasher};

// This would be an impossible key count in the old Binary state carrier.
const HEADER: [u8; 4] = *b"VDC\x81";
const KEY_STEP: usize = 16 * 1024;

#[derive(Debug)]
struct Key<A: ScalarStateAllocator> {
    hash: u64,
    bytes: aggregate_scalar::ScalarSlice<u8, A>,
}

#[derive(Debug)]
pub(crate) struct VariantDistinctState<A: ScalarStateAllocator> {
    pub(crate) allocator: A,
    keys: HashTable<Key<A>, A>,
    hasher: DefaultHashBuilder,
    independent: i64,
    key_bytes: usize,
}

impl<A: ScalarStateAllocator> VariantDistinctState<A> {
    pub(crate) fn new(allocator: A) -> Self {
        Self {
            keys: HashTable::new_in(allocator.clone()),
            hasher: DefaultHashBuilder::default(),
            allocator,
            independent: 0,
            key_bytes: 0,
        }
    }

    pub(crate) fn clear(&mut self) {
        self.keys = HashTable::new_in(self.allocator.clone());
        self.independent = 0;
        self.key_bytes = 0;
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        // HashTable exposes usable capacity, excluding bucket control bytes.
        self.keys.capacity() * size_of::<Key<A>>() + self.key_bytes
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.keys.len()
    }

    pub(crate) fn count(&self) -> Result<i64, KernelFailure> {
        let keys = source_failure::cardinality(self.keys.len())?;
        source_failure::checked_count_add(self.independent, keys)
    }

    pub(crate) fn add_independent(&mut self, rows: i64) -> Result<(), KernelFailure> {
        let next = source_failure::checked_count_add(self.independent, rows)?;
        source_failure::checked_count_add(next, source_failure::cardinality(self.keys.len())?)?;
        self.independent = next;
        Ok(())
    }

    pub(crate) fn insert_owned(
        &mut self,
        bytes: StateVec<u8, A>,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let hash = self.hash(&bytes, work)?;
        if !self.contains(hash, &bytes, work)? {
            self.reserve_key(work)?;
            // Variant writers can leave spare capacity on their scratch.
            // Freeze only the original key bytes, with fallible allocation.
            let bytes = if bytes.capacity() == bytes.len() {
                bytes
            } else {
                aggregate_scalar::scalar_bytes(self.allocator.clone(), &bytes, work)?
            };
            self.insert_reserved(hash, bytes);
        }
        Ok(())
    }

    fn insert_borrowed(
        &mut self,
        bytes: &[u8],
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let hash = self.hash(bytes, work)?;
        if !self.contains(hash, bytes, work)? {
            self.reserve_key(work)?;
            let bytes = aggregate_scalar::scalar_bytes(self.allocator.clone(), bytes, work)?;
            self.insert_reserved(hash, bytes);
        }
        Ok(())
    }

    fn insert_reserved(&mut self, hash: u64, bytes: StateVec<u8, A>) {
        let len = bytes.len();
        self.keys.insert_unique(
            hash,
            Key {
                hash,
                bytes: aggregate_scalar::ScalarSlice::from_exact(bytes),
            },
            |key| key.hash,
        );
        self.key_bytes += len;
    }

    fn reserve_key(&mut self, work: &mut ScalarWork<'_, '_>) -> Result<(), KernelFailure> {
        source_failure::checked_count_add(self.count()?, 1)?;
        work.flush()?;
        self.allocator
            .try_reserve_operation("reserve Variant distinct key table", || {
                self.keys.try_reserve(1, |key| key.hash)
            })?;
        work.flush()
    }

    fn hash(&self, bytes: &[u8], work: &mut ScalarWork<'_, '_>) -> Result<u64, KernelFailure> {
        work.step()?;
        let mut hasher = self.hasher.build_hasher();
        hasher.write_usize(bytes.len());
        for block in bytes.chunks(KEY_STEP) {
            work.flush()?;
            hasher.write(block);
        }
        Ok(hasher.finish())
    }

    fn contains(
        &self,
        hash: u64,
        bytes: &[u8],
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<bool, KernelFailure> {
        let mut refusal = None;
        let found = self.keys.find(hash, |candidate| {
            if refusal.is_some() {
                return false;
            }
            if let Err(cause) = work.step() {
                refusal = Some(cause);
                return false;
            }
            if candidate.hash != hash || candidate.bytes.len() != bytes.len() {
                return false;
            }
            for (left, right) in candidate.bytes.chunks(KEY_STEP).zip(bytes.chunks(KEY_STEP)) {
                if let Err(cause) = work.flush() {
                    refusal = Some(cause);
                    return false;
                }
                if left != right {
                    return false;
                }
            }
            true
        });
        if let Some(cause) = refusal {
            return Err(cause);
        }
        Ok(found.is_some())
    }

    pub(crate) fn serialize<'buffer, B: CountBuffer<'buffer>>(
        &self,
        mut out: B,
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<B, KernelFailure> {
        out.append(&HEADER, work)?;
        out.append(&self.independent.to_le_bytes(), work)?;
        append_extent(
            &mut out,
            source_failure::Length::SetCount,
            self.keys.len(),
            work,
        )?;
        for key in self.keys.iter() {
            append_extent(
                &mut out,
                source_failure::Length::KeyBytes,
                key.bytes.len(),
                work,
            )?;
            out.append(&key.bytes, work)?;
        }
        Ok(out)
    }

    pub(crate) fn merge(
        &mut self,
        state: &[u8],
        work: &mut ScalarWork<'_, '_>,
    ) -> Result<(), KernelFailure> {
        let Some(mut state) = state.strip_prefix(&HEADER) else {
            return Err(source_failure::malformed());
        };
        let independent = i64::from_le_bytes(take(&mut state, 8)?.try_into().unwrap());
        let keys = extent(&mut state)?;
        if independent < 0 || keys > state.len() / 5 {
            return Err(source_failure::malformed());
        }
        self.add_independent(independent)?;
        // Each incoming key is a borrowed slice until a new representative
        // actually enters this state's table.
        for _ in 0..keys {
            work.step()?;
            let width = extent(&mut state)?;
            if width == 0 {
                return Err(source_failure::malformed());
            }
            self.insert_borrowed(take(&mut state, width)?, work)?;
        }
        if !state.is_empty() {
            return Err(source_failure::malformed());
        }
        Ok(())
    }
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

fn append_extent<'buffer, B: CountBuffer<'buffer>>(
    out: &mut B,
    kind: source_failure::Length,
    width: usize,
    work: &mut ScalarWork<'_, '_>,
) -> Result<(), KernelFailure> {
    out.append(
        &source_failure::encoded_len(kind, width)?.to_le_bytes(),
        work,
    )
}
