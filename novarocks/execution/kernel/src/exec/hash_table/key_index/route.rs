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

//! Row order of one captured page segment, grouped by hash partition. The page
//! keeps its key columns and hashes; only relative row numbers are copied.

use super::{
    capture::CapturedPageId,
    checkpoint_at,
    hash_layout::HashLayout,
    invariant,
    local_hash::{EXCLUDED, LocalHashBatch},
    page_slots::PageSlots,
    vector,
};
use crate::{
    exec::pipeline::operator::{ConstructionFailure, InputConstructionOwner},
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_functions::KernelEvaluationControl;
use novarocks_scalar_types::{
    ValueTypeStorageLifetime, owned_resources::layout::LayoutResourceError,
};
use novarocks_value_arrays::ValueViolation;
use std::ops::Range;

pub(super) struct PageRoute {
    page: CapturedPageId,
    start: usize,
    length: usize,
    /// Partition `p` owns `rows[offsets[p]..offsets[p + 1]]`. Both arrays are
    /// empty when no row of the segment participates.
    offsets: Vec<u32>,
    rows: Vec<u32>,
    _storage: ValueTypeStorageLifetime,
}

impl PageRoute {
    pub(super) fn new(
        page: CapturedPageId,
        hashes: &LocalHashBatch,
        range: Range<usize>,
        layout: HashLayout,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<Self> {
        let checkpoint = || control.checkpoint(0).map_err(ExecutionFailure::from);
        checkpoint()?;
        let (start, length) = (range.start, range.len());
        let (hashes, states) = hashes.states(range)?;
        // A segment is at most one work page, whose row count is a u32.
        u32::try_from(length)
            .map_err(|_| ConstructionFailure::from(LayoutResourceError::Arithmetic))?;
        let partitions = layout.partitions();
        let mut offsets = vector(owner, partitions + 1)?;
        offsets.resize(partitions + 1, 0u32);
        for (row, (&hash, &state)) in hashes.iter().zip(states).enumerate() {
            checkpoint_at(row, &checkpoint)?;
            if state != EXCLUDED {
                offsets[layout.route(hash) + 1] += 1;
            }
        }
        for partition in 0..partitions {
            offsets[partition + 1] += offsets[partition];
        }
        let routed = offsets[partitions];
        let mut rows = Vec::new();
        if routed == 0 {
            offsets = Vec::new();
        } else {
            rows = vector(owner, routed as usize)?;
            rows.resize(routed as usize, 0u32);
            // Filling each partition from its end keeps input order and turns
            // every end into the start of that partition.
            for (row, (&hash, &state)) in hashes.iter().zip(states).enumerate().rev() {
                checkpoint_at(row, &checkpoint)?;
                if state != EXCLUDED {
                    let next = &mut offsets[layout.route(hash) + 1];
                    *next -= 1;
                    rows[*next as usize] = row as u32;
                }
            }
            offsets.copy_within(1.., 0);
            offsets[partitions] = routed;
        }
        checkpoint()?;
        Ok(Self {
            page,
            start,
            length,
            offsets,
            rows,
            _storage: owner.storage_lifetime(),
        })
    }

    pub(super) fn page(&self) -> CapturedPageId {
        self.page
    }

    /// First occurrence of the segment in its page.
    pub(super) fn start(&self) -> usize {
        self.start
    }

    /// Occurrences in the segment, including those that do not participate.
    pub(super) fn length(&self) -> usize {
        self.length
    }

    /// Row numbers of every partition in turn, relative to `start`.
    pub(super) fn rows(&self) -> &[u32] {
        &self.rows
    }

    /// Bounds of each partition in `rows`, or nothing without a routed row.
    pub(super) fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    /// Row numbers of one partition, in input order.
    pub(super) fn partition(&self, partition: usize) -> ExecutionResult<&[u32]> {
        if self.rows.is_empty() {
            return Ok(&[]);
        }
        let end = partition
            .checked_add(1)
            .and_then(|end| self.offsets.get(end))
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        Ok(&self.rows[self.offsets[partition] as usize..*end as usize])
    }
}

/// Every routed segment of one input, indexed by claim ordinal. Partitions read
/// it together after the routing barrier, so none of them keeps a private copy.
pub(super) struct RouteDirectory {
    layout: HashLayout,
    pages: PageSlots<PageRoute>,
}

impl RouteDirectory {
    pub(super) fn new(layout: HashLayout, pages: PageSlots<PageRoute>) -> Self {
        Self { layout, pages }
    }

    pub(super) fn layout(&self) -> HashLayout {
        self.layout
    }

    pub(super) fn len(&self) -> usize {
        self.pages.len()
    }

    pub(super) fn page(&self, ordinal: usize) -> ExecutionResult<&PageRoute> {
        self.pages.get(ordinal)
    }
}

#[cfg(test)]
pub(super) mod tests;
