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

//! Hash chains over borrowed regions, ordered by adoption. A slot holds one
//! bucket head and one independent chain entry. Only the active region table
//! owns buffers, so a resize never clones a source or visits owned blocks.

use super::{
    AllocVec, Allocation, Allocator, Buffer, Growth, Layout, Region, ValueFailure, Work,
    WriteFailure, reserve, reserve_initial,
};
use std::hash::{DefaultHasher, Hash, Hasher};

// Entries are addressed one-based (zero terminates a chain). Each entry needs
// an actual Arrow region, so both its ordinal and region fit in u32 even at
// the signed descriptor limit plus one.
#[derive(Default, Clone, Copy)]
pub(super) struct Slot {
    head: u32,
    next: u32,
    region: u32,
}

pub(super) struct RegionIndex<A: Allocator> {
    slots: AllocVec<Slot, A>,
    used: usize,
}

fn key(buffer: &Buffer) -> (usize, usize, usize) {
    (
        buffer.data_ptr().as_ptr() as usize,
        buffer.ptr_offset(),
        buffer.len(),
    )
}

impl<A: Allocator + Clone> RegionIndex<A> {
    pub(super) fn new(allocator: A) -> Self {
        Self {
            slots: AllocVec::new_in(allocator),
            used: 0,
        }
    }

    fn bucket(&self, buffer: &Buffer) -> usize {
        let mut hasher = DefaultHasher::new();
        key(buffer).hash(&mut hasher);
        hasher.finish() as usize % self.slots.len()
    }

    pub(super) fn find<E>(
        &self,
        regions: &[Region<A>],
        buffer: &Buffer,
        work: &mut Work<'_, E>,
    ) -> Result<Option<usize>, ValueFailure<E>> {
        if self.used == 0 {
            return Ok(None);
        }
        let mut link = self.slots[self.bucket(buffer)].head;
        while link != 0 {
            work(1).map_err(ValueFailure::Caller)?;
            let entry = self.slots[link as usize - 1];
            let index = entry.region as usize;
            let Region::Shared(other) = &regions[index] else {
                unreachable!()
            };
            if key(other) == key(buffer) {
                return Ok(Some(index));
            }
            link = entry.next;
        }
        Ok(None)
    }

    fn initialize<E>(
        &mut self,
        count: usize,
        work: &mut Work<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        for _ in 0..count {
            work(1).map_err(ValueFailure::Caller)?;
            self.slots.push(Slot::default());
        }
        Ok(())
    }

    pub(super) fn prepare<E>(
        &mut self,
        count: usize,
        growth: &mut Growth<'_, E>,
        allocation: &mut Allocation<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), ValueFailure<E>> {
        reserve_initial(&mut self.slots, count, growth, allocation, work)?;
        self.initialize(count, work)
    }

    pub(super) fn reserve_one<E>(
        &mut self,
        regions: &[Region<A>],
        rows: usize,
        single_output: bool,
        growth: &mut Growth<'_, E>,
        work: &mut Work<'_, E>,
    ) -> Result<(), WriteFailure<E>> {
        if self.used < self.slots.len() {
            return Ok(());
        }
        // Rebuild off to the side. A refusal at any checkpoint leaves the
        // old table and its insertion order intact for rollback or retry.
        let count = self
            .used
            .checked_mul(2)
            .filter(|&n| n != 0 && Layout::array::<Slot>(n).is_ok())
            .unwrap_or(self.used + 1);
        let mut replacement = Self::new(self.slots.allocator().clone());
        reserve(&mut replacement.slots, count, rows, single_output, growth)?;
        replacement.initialize(count, work)?;
        for entry in &self.slots[..self.used] {
            work(1).map_err(ValueFailure::Caller)?;
            let index = entry.region as usize;
            let Region::Shared(buffer) = &regions[index] else {
                unreachable!()
            };
            replacement.insert(index, buffer);
        }
        *self = replacement;
        Ok(())
    }

    pub(super) fn insert(&mut self, index: usize, buffer: &Buffer) {
        let bucket = self.bucket(buffer);
        self.slots[self.used].next = self.slots[bucket].head;
        self.slots[self.used].region = index as u32;
        self.used += 1;
        self.slots[bucket].head = self.used as u32;
    }

    // Rollback visits the adopted suffix in reverse, so its next entry
    // always heads its chain, even across a rebuild or a hash collision.
    pub(super) fn pop(&mut self, index: usize, buffer: &Buffer) {
        let bucket = self.bucket(buffer);
        debug_assert_eq!(self.slots[bucket].head as usize, self.used);
        self.used -= 1;
        debug_assert_eq!(self.slots[self.used].region as usize, index);
        self.slots[bucket].head = self.slots[self.used].next;
    }
}
