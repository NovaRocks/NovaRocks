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

//! The published key space holds the immutable index and membership words.
//! Tail reads membership only after the shared probe completion barrier.
//!
//! DISTINCT marks each key a probe input has. ALL counts them instead, and
//! keeps the left rows with the key of each: every left row takes one from its
//! counts, which decides whether that row is delivered.

use super::contract;
use crate::{
    exec::{
        chunk::Chunk,
        hash_table::key_index::{
            BulkAssignments, BulkKey, BulkWork, CapturedPageId, IndexView, PagePairs,
        },
        operators::row_gather::reserve,
        pipeline::driver_step::StepWork,
        pipeline::operator::InputConstructionOwner,
        shared_stage::{
            funded_shared, funded_vec,
            key_bitmap::{KeyBitmap, counter_rows},
        },
    },
    runtime::task::ExecutionResult,
};
use novarocks_functions::KernelEvaluationControl;
use novarocks_local_program::SetOpKind;
use novarocks_scalar_types::{MAX_UNOBSERVED_COMPILE_WORK, ValueTypeStorageLifetime};
use std::{ops::Range, sync::Arc};

pub(super) struct KeySpace {
    pub(super) view: Arc<IndexView>,
    ends: Vec<usize>,
    _storage: ValueTypeStorageLifetime,
}

impl KeySpace {
    pub(super) fn prepare(view: Arc<IndexView>, work: &BulkWork<'_>) -> ExecutionResult<Arc<Self>> {
        let ends = funded_vec(work.owner, view.partition_count())?;
        funded_shared(
            work.owner,
            Self {
                view,
                ends,
                _storage: work.owner.storage_lifetime(),
            },
        )
    }

    pub(super) fn advance(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<bool> {
        while self.ends.len() < self.view.partition_count() {
            if step.take(limit, 1) == 0 {
                return Ok(false);
            }
            work.control.checkpoint(0)?;
            let end = self
                .len()
                .checked_add(self.view.key_count(self.ends.len())?)
                .ok_or_else(|| contract("set operation key space overflow"))?;
            self.ends.push(end);
        }
        Ok(true)
    }

    pub(super) fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    fn start(&self, partition: usize) -> usize {
        partition
            .checked_sub(1)
            .map_or(0, |previous| self.ends[previous])
    }

    fn ordinal(&self, key: BulkKey) -> ExecutionResult<usize> {
        let partition = key.partition();
        let end = self
            .ends
            .get(partition)
            .copied()
            .ok_or_else(|| contract("set operation probe has no matching partition"))?;
        let start = self.start(partition);
        let id = key.id().index();
        if id >= end - start {
            return Err(contract("set operation probe ID is outside its partition"));
        }
        Ok(start + id)
    }

    /// Split a leased global range at the current partition boundary.
    pub(super) fn partition_prefix(
        &self,
        rows: Range<usize>,
    ) -> ExecutionResult<(usize, usize, Range<usize>)> {
        let partition = self.ends.partition_point(|end| *end <= rows.start);
        let end = self
            .ends
            .get(partition)
            .copied()
            .ok_or_else(|| contract("set operation tail position is outside its key space"))?;
        let start = self.start(partition);
        Ok((
            partition,
            start,
            rows.start - start..rows.end.min(end) - start,
        ))
    }
}

#[derive(Clone, Copy)]
pub(super) struct Membership {
    kind: SetOpKind,
    probes: usize,
}

impl Membership {
    pub(super) fn new(kind: SetOpKind, probes: usize) -> Self {
        Self { kind, probes }
    }

    fn lanes(self) -> usize {
        match self.kind {
            SetOpKind::Intersect | SetOpKind::IntersectAll => self.probes,
            SetOpKind::Except | SetOpKind::ExceptAll => 1,
        }
    }

    /// Whether every occurrence counts, instead of the key alone.
    pub(super) fn counts_rows(self) -> bool {
        matches!(self.kind, SetOpKind::IntersectAll | SetOpKind::ExceptAll)
    }

    pub(super) fn len(self, keys: usize) -> ExecutionResult<usize> {
        let slots = self
            .lanes()
            .checked_mul(keys)
            .ok_or_else(|| contract("set operation membership bitmap extent overflow"))?;
        if self.counts_rows() {
            counter_rows(slots)
        } else {
            Ok(slots)
        }
    }
}

/// The coerced left pages of one build input, in their capture order.
#[derive(Default)]
pub(super) struct LeftPages {
    run: Option<usize>,
    pages: Vec<Arc<Chunk>>,
}

impl LeftPages {
    pub(super) fn record(
        &mut self,
        id: CapturedPageId,
        page: Chunk,
        owner: &dyn InputConstructionOwner,
    ) -> ExecutionResult<()> {
        if self.run.is_some_and(|run| run != id.run_index()) || self.pages.len() != id.page_index()
        {
            return Err(contract("set operation left page lost its capture order"));
        }
        reserve(&mut self.pages, owner)?;
        self.pages.push(Arc::new(page));
        self.run = Some(id.run_index());
        Ok(())
    }
}

/// Every left row with its key. Positions count the pairs of the original page
/// segments in turn.
pub(super) struct LeftRows {
    inputs: Vec<LeftPages>,
    assignments: BulkAssignments,
    ends: Vec<usize>,
    _storage: ValueTypeStorageLifetime,
}

/// Rows of one left page, in the fixed order of its keys.
pub(super) struct LeftSegment<'a> {
    pub(super) page: &'a Arc<Chunk>,
    pairs: PagePairs<'a>,
    range: Range<usize>,
}

impl<'a> LeftSegment<'a> {
    /// Each row's position in `page`, with its key.
    pub(super) fn rows(&self) -> impl Iterator<Item = (usize, BulkKey)> + 'a {
        self.pairs.pairs(self.range.start).take(self.range.len())
    }
}

impl LeftRows {
    pub(super) fn prepare(
        inputs: Vec<LeftPages>,
        assignments: BulkAssignments,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Self> {
        Ok(Self {
            inputs,
            ends: funded_vec(work.owner, assignments.range_count())?,
            assignments,
            _storage: work.owner.storage_lifetime(),
        })
    }

    pub(super) fn advance(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<bool> {
        while self.ends.len() < self.assignments.range_count() {
            if step.take(limit, 1) == 0 {
                return Ok(false);
            }
            work.control.checkpoint(0)?;
            let pairs = self.assignments.range(self.ends.len())?;
            let rows = pairs.len();
            if rows != pairs.length() {
                return Err(contract("set operation left row has no key"));
            }
            let end = self
                .len()
                .checked_add(rows)
                .ok_or_else(|| contract("set operation left row count overflow"))?;
            self.ends.push(end);
        }
        Ok(true)
    }

    pub(super) fn len(&self) -> usize {
        self.ends.last().copied().unwrap_or(0)
    }

    /// The longest prefix of a nonempty range that stays inside one segment.
    pub(super) fn segment(&self, rows: Range<usize>) -> ExecutionResult<LeftSegment<'_>> {
        let range = self.ends.partition_point(|end| *end <= rows.start);
        let pairs = self.assignments.range(range)?;
        let id = pairs.page();
        let page = self
            .inputs
            .iter()
            .find(|input| input.run == Some(id.run_index()))
            .and_then(|input| input.pages.get(id.page_index()))
            .ok_or_else(|| contract("set operation key has no captured left page"))?;
        let before = range.checked_sub(1).map_or(0, |prior| self.ends[prior]);
        Ok(LeftSegment {
            page,
            pairs,
            range: rows.start - before..pairs.len().min(rows.end - before),
        })
    }
}

pub(super) struct Artifact {
    pub(super) keys: Arc<KeySpace>,
    /// Present exactly when every occurrence counts.
    pub(super) rows: Option<Arc<LeftRows>>,
    pub(super) bits: KeyBitmap,
    pub(super) membership: Membership,
}

impl Artifact {
    pub(super) fn mark(&self, probe: usize, key: BulkKey) -> ExecutionResult<()> {
        if probe >= self.membership.probes {
            return Err(contract("set operation probe has no membership lane"));
        }
        let lane = match self.membership.kind {
            SetOpKind::Intersect | SetOpKind::IntersectAll => probe,
            SetOpKind::Except | SetOpKind::ExceptAll => 0,
        };
        let slot = lane * self.keys.len() + self.keys.ordinal(key)?;
        if self.membership.counts_rows() {
            self.bits.increment(slot)
        } else {
            self.bits.mark(slot)
        }
    }

    /// Settle one left occurrence, exactly once.
    ///
    /// Each input's count only falls, and a row reaches the next input after it
    /// took from the one before. INTERSECT ALL therefore delivers the smallest
    /// count of a key, whichever rows compete for it.
    pub(super) fn delivers(
        &self,
        key: BulkKey,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<bool> {
        let ordinal = self.keys.ordinal(key)?;
        for lane in 0..self.membership.lanes() {
            if lane.is_multiple_of(MAX_UNOBSERVED_COMPILE_WORK as usize) {
                control.checkpoint(0)?;
            }
            let taken = self.bits.take_one(lane * self.keys.len() + ordinal)?;
            match self.membership.kind {
                SetOpKind::ExceptAll => return Ok(!taken),
                _ if !taken => return Ok(false),
                _ => {}
            }
        }
        Ok(true)
    }

    pub(super) fn survives(
        &self,
        ordinal: usize,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<bool> {
        match self.membership.kind {
            SetOpKind::Except => Ok(!self.bits.is_marked(ordinal)?),
            SetOpKind::IntersectAll | SetOpKind::ExceptAll => {
                Err(contract("set operation rows have no key output"))
            }
            SetOpKind::Intersect => {
                for probe in 0..self.membership.lanes() {
                    if probe.is_multiple_of(MAX_UNOBSERVED_COMPILE_WORK as usize) {
                        control.checkpoint(0)?;
                    }
                    if !self.bits.is_marked(probe * self.keys.len() + ordinal)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }
}
