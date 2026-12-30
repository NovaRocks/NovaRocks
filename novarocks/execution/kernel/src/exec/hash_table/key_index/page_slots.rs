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

//! Page results indexed by claim ordinal, so that completion order never shows.

use super::{direct_int::DirectWork, invariant, push_growth, vector};
use crate::{
    exec::pipeline::{driver_step::PublicationMemory, operator::InputConstructionOwner},
    runtime::task::ExecutionResult,
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use novarocks_value_arrays::ValueViolation;

pub(super) struct PageSlots<T> {
    slots: Vec<Option<T>>,
    _storage: ValueTypeStorageLifetime,
}

impl<T> PageSlots<T> {
    pub(super) fn new(owner: &dyn InputConstructionOwner) -> Self {
        Self {
            slots: Vec::new(),
            _storage: owner.storage_lifetime(),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.slots.len()
    }

    /// Opens `count` consecutive slots and returns the first. A refused growth
    /// keeps the slots opened before and their storage.
    pub(super) fn claim(
        &mut self,
        count: usize,
        work: &DirectWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<usize> {
        let first = self.slots.len();
        for _ in 0..count {
            let growth = push_growth(&self.slots)?;
            if growth.requested_backing.is_some() {
                let mut replacement =
                    publication.run(|| vector(work.owner, growth.requested_capacity))?;
                work.control.checkpoint(0)?;
                publication.check()?;
                replacement.append(&mut self.slots);
                self.slots = replacement;
                self._storage = work.owner.storage_lifetime();
            }
            self.slots.push(None);
        }
        publication.check()?;
        Ok(first)
    }

    pub(super) fn install(&mut self, first: usize, pages: Vec<T>) -> ExecutionResult<()> {
        let slots = first
            .checked_add(pages.len())
            .and_then(|end| self.slots.get_mut(first..end))
            .filter(|slots| slots.iter().all(Option::is_none))
            .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
        for (slot, page) in slots.iter_mut().zip(pages) {
            *slot = Some(page);
        }
        Ok(())
    }

    pub(super) fn get(&self, ordinal: usize) -> ExecutionResult<&T> {
        self.slots
            .get(ordinal)
            .and_then(Option::as_ref)
            .ok_or_else(|| invariant(ValueViolation::RowTransaction))
    }
}

#[cfg(test)]
mod tests;
