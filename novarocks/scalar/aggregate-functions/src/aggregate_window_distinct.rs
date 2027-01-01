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
//! A partition owns one table per call. Callers choose the order of positions
//! and which rows participate. No array or physical row address survives a step.

use arrow_array::ArrayRef;
use hashbrown::HashTable;
use novarocks_functions::KernelFailure;
use novarocks_functions::aggregate_distinct_key::{self as key, Bound, Bytes};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
use novarocks_functions::kernel_control::internal;
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_value_arrays::hash_eq::PreparedKeyOperations;

#[cfg(test)]
mod tests;

struct Entry {
    hash: u64,
    bytes: Bytes,
    occurrences: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Change {
    Add,
    Remove,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Contribution {
    Independent,
    FirstOrLast,
    Repeated,
}

pub(super) struct Distinct {
    keys: HashTable<Entry, HostAggregateAllocator>,
    retiring: Option<hashbrown::hash_table::IntoIter<Entry, HostAggregateAllocator>>,
}

impl Distinct {
    pub(super) fn new(allocator: HostAggregateAllocator) -> Self {
        Self {
            keys: HashTable::new_in(allocator),
            retiring: None,
        }
    }

    // Move the iterator, not a borrow of the table, across a work yield.
    pub(super) fn begin_clear(&mut self) {
        let fresh = HashTable::new_in(self.keys.allocator().clone());
        let old = std::mem::replace(&mut self.keys, fresh);
        // hashbrown 0.14 only moves the allocator into IntoIter when the
        // table has an allocation. Drop empty tables normally so even an
        // all-NULL frame releases its reference to the query allocator.
        self.retiring = (!old.is_empty()).then(|| old.into_iter());
    }

    pub(super) fn clear_step(&mut self) -> bool {
        if self
            .retiring
            .as_mut()
            .is_some_and(|old| old.next().is_some())
        {
            return false;
        }
        self.retiring = None;
        true
    }

    pub(super) fn update<'a>(
        &mut self,
        operations: &[PreparedKeyOperations],
        mut value: impl FnMut(usize) -> Result<(&'a ArrayRef, usize), KernelFailure>,
        change: Change,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Contribution, KernelFailure> {
        let mut bytes = Bytes::new_in(self.keys.allocator().clone());
        let control = work.control();
        for (i, op) in operations.iter().enumerate() {
            let (array, row) = value(i)?;
            let bound = Bound::bind(op, array, work)?;
            if !bound.append(&mut bytes, row, work, control)? {
                return Ok(Contribution::Independent);
            }
        }
        let hash = key::hash(&bytes, work)?;
        self.update_key(bytes, hash, change, work)
    }

    fn update_key(
        &mut self,
        bytes: Bytes,
        hash: u64,
        change: Change,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Contribution, KernelFailure> {
        let mut failure = None;
        let found = self.keys.find_entry(hash, |entry| {
            if failure.is_some() || entry.hash != hash {
                return false;
            }
            key::equal(&entry.bytes, &bytes, work).unwrap_or_else(|e| {
                failure = Some(e);
                false
            })
        });
        if let Some(e) = failure {
            return Err(e);
        }
        if let Ok(mut occupied) = found {
            let count = &mut occupied.get_mut().occurrences;
            match change {
                Change::Add => *count += 1,
                Change::Remove if *count > 1 => *count -= 1,
                Change::Remove => {
                    occupied.remove();
                    return Ok(Contribution::FirstOrLast);
                }
            }
            return Ok(Contribution::Repeated);
        }
        if change == Change::Remove {
            return Err(internal("missing DISTINCT key on window retraction"));
        }
        work.flush()?;
        self.keys
            .allocator()
            .clone()
            .try_reserve_operation("reserve window DISTINCT keys", || {
                self.keys.try_reserve(1, |e| e.hash)
            })?;
        work.flush()?;
        self.keys.insert_unique(
            hash,
            Entry {
                hash,
                bytes,
                occurrences: 1,
            },
            |e| e.hash,
        );
        Ok(Contribution::FirstOrLast)
    }
}
