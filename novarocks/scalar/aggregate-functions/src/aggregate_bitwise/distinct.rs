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
//! One complete grouping key per actual argument, independent of the checksum.
//! The same equality set is used for a group and for a live window frame.

use super::*;
use crate::aggregate_distinct_key::{self as key};
pub(super) use crate::aggregate_distinct_key::{Bound, prepare};
use allocator_api2::{boxed::Box as HostBox, vec::Vec as HostVec};
use hashbrown::raw::RawTable;
use novarocks_functions::aggregate_scalar::ScalarStateAllocator;

struct Entry {
    hash: u64,
    bytes: HostVec<u8, HostAggregateAllocator>,
}

// Keep the table entirely out of ordinary groups. Its backing allocation
// and owned key capacities must remain observable even after an error.
pub(super) struct KeySet {
    table: RawTable<Entry, HostAggregateAllocator>,
    key_bytes: usize,
}

pub(super) type Keys = HostBox<KeySet, HostAggregateAllocator>;

pub(super) fn new(allocator: &HostAggregateAllocator) -> Result<Keys, KernelFailure> {
    HostBox::try_new_in(
        KeySet {
            table: RawTable::new_in(allocator.clone()),
            key_bytes: 0,
        },
        allocator.clone(),
    )
    .map_err(|_| allocator.take_failure())
}

impl KeySet {
    pub(super) fn retained_bytes(&self) -> usize {
        size_of::<Self>() + self.table.allocation_info().1.size() + self.key_bytes
    }

    pub(super) fn clear(
        &mut self,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), KernelFailure> {
        self.key_bytes = 0;
        for _ in self.table.drain() {
            work.step()?;
        }
        Ok(())
    }

    fn insert(
        &mut self,
        bytes: HostVec<u8, HostAggregateAllocator>,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<bool, KernelFailure> {
        let hash = key::hash(&bytes, work)?;
        let mut refusal = None;
        let duplicate = self
            .table
            .get(hash, |entry| {
                if refusal.is_some() || entry.hash != hash {
                    return false;
                }
                key::equal(&entry.bytes, &bytes, work).unwrap_or_else(|cause| {
                    refusal = Some(cause);
                    false
                })
            })
            .is_some();
        if let Some(error) = refusal {
            return Err(error);
        }
        if duplicate {
            return Ok(false);
        }
        work.flush()?;
        self.table
            .allocator()
            .clone()
            .try_reserve_operation("reserve aggregate DISTINCT table", || {
                self.table.try_reserve(1, |entry| entry.hash)
            })?;
        work.flush()?;
        self.key_bytes += bytes.capacity();
        self.table
            .insert(hash, Entry { hash, bytes }, |entry| entry.hash);
        Ok(true)
    }
}

impl Bound<'_> {
    pub(super) fn insert(
        &self,
        keys: &mut Keys,
        row: usize,
        work: &mut EvaluationCheckpoints<'_>,
        control: &dyn KernelEvaluationControl,
    ) -> Result<bool, KernelFailure> {
        let mut key = HostVec::new_in(keys.table.allocator().clone());
        let matchable = self.append(&mut key, row, work, control)?;
        if !matchable {
            // Every occurrence of a non-matchable key contributes independently.
            return Ok(true);
        }
        keys.insert(key, work)
    }
}
