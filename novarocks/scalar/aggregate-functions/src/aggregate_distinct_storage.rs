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

//! The original hash-set storage shape with explicit host allocation.
use super::aggregate_distinct_numeric::{
    DistinctComputationError, NumericDistinctBuffer, NumericDistinctSet,
};
use allocator_api2::vec::Vec as HostVec;
use hashbrown::{Equivalent, HashSet, hash_map::DefaultHashBuilder};
use novarocks_functions::aggregate_host_allocator::HostAggregateAllocator;
use novarocks_functions::aggregate_scalar::ScalarSlice;
use novarocks_functions::kernel_input::EvaluationCheckpoints;
use novarocks_functions::{AggregateStateAllocator, KernelFailure};
use std::sync::Arc;

struct Lookup<'a>(&'a [u8]);
impl std::hash::Hash for Lookup<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(self.0, state);
    }
}
impl Equivalent<ScalarSlice<u8, HostAggregateAllocator>> for Lookup<'_> {
    fn equivalent(&self, value: &ScalarSlice<u8, HostAggregateAllocator>) -> bool {
        self.0 == value.as_slice()
    }
}

#[derive(Debug)]
pub(super) struct NumericDistinctState {
    pub(super) allocator: HostAggregateAllocator,
    values: HashSet<
        ScalarSlice<u8, HostAggregateAllocator>,
        DefaultHashBuilder,
        HostAggregateAllocator,
    >,
    // Checked integer SUM must replay first contributions in the same order
    // after table growth and when this state is sent to a merge stage.
    ordered: Option<(usize, HostVec<u8, HostAggregateAllocator>)>,
    key_backing_bytes: usize,
    pub(super) failed: bool,
}
impl NumericDistinctState {
    pub(super) fn new(host: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        let allocator = HostAggregateAllocator::for_state(host)?;
        Ok(Self {
            values: HashSet::with_hasher_in(DefaultHashBuilder::default(), allocator.clone()),
            allocator,
            ordered: None,
            key_backing_bytes: 0,
            failed: false,
        })
    }
    pub(super) fn preserve_order(mut self, width: usize) -> Self {
        self.ordered = Some((width, HostVec::new_in(self.allocator.clone())));
        self
    }
    pub(super) fn retained_bytes(&self) -> usize {
        self.allocator.metadata_bytes()
            + self.values.raw_table().allocation_info().1.size()
            + self.ordered.as_ref().map_or(0, |(_, keys)| keys.capacity())
            + self.key_backing_bytes
    }
    pub(super) fn insert(
        &mut self,
        bytes: &[u8],
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<(), DistinctComputationError> {
        if self.failed {
            return Err(KernelFailure::InstanceFailed.into());
        }
        work.flush()?;
        let found = self.values.contains(&Lookup(bytes));
        work.flush()?;
        if found {
            return Ok(());
        }
        self.values
            .try_reserve(1)
            .map_err(|_| self.values.allocator().take_failure())?;
        work.flush()?;
        let mut key = HostVec::new_in(self.allocator.clone());
        key.try_reserve_exact(bytes.len())
            .map_err(|_| key.allocator().take_failure())?;
        work.flush()?;
        for byte in bytes {
            key.push(*byte);
            work.step()?;
        }
        let next = self
            .key_backing_bytes
            .checked_add(key.capacity())
            .ok_or(KernelFailure::ResourceExhausted)?;
        work.flush()?;
        if let Some((_, keys)) = &mut self.ordered {
            keys.try_reserve(bytes.len())
                .map_err(|_| keys.allocator().take_failure())?;
        }
        // No allocation follows: the original reservation holds this entry.
        if self.values.insert(ScalarSlice::from_exact(key)) {
            if let Some((_, keys)) = &mut self.ordered {
                keys.extend_from_slice(bytes);
            }
            self.key_backing_bytes = next;
        }
        work.flush()?;
        Ok(())
    }
    pub(super) fn buffer(&self) -> NumericBuffer {
        NumericBuffer {
            bytes: HostVec::new_in(self.allocator.clone()),
        }
    }
}
impl NumericDistinctSet for NumericDistinctState {
    fn len(&self) -> usize {
        self.values.len()
    }
    fn keys(&self) -> impl Iterator<Item = &[u8]> {
        let ordered = self
            .ordered
            .iter()
            .flat_map(|(width, keys)| keys.chunks_exact(*width));
        let unordered = self
            .ordered
            .is_none()
            .then_some(&self.values)
            .into_iter()
            .flat_map(|values| values.iter().map(|value| value.as_slice()));
        ordered.chain(unordered)
    }
}
pub(super) struct NumericBuffer {
    pub(super) bytes: HostVec<u8, HostAggregateAllocator>,
}
impl NumericDistinctBuffer for NumericBuffer {
    fn reserve_exact(&mut self, size: usize) -> Result<(), novarocks_functions::KernelFailure> {
        use novarocks_functions::aggregate_scalar::ScalarStateAllocator;
        self.bytes.try_reserve_exact(size).map_err(|source| {
            self.bytes
                .allocator()
                .scalar_allocation_error("reserve numeric distinct canonical bytes", source)
        })
    }
    fn append(&mut self, bytes: &[u8]) {
        self.bytes.extend_from_slice(bytes);
    }
}

#[cfg(test)]
#[path = "aggregate_distinct_dynamic_tests.rs"]
mod tests;
