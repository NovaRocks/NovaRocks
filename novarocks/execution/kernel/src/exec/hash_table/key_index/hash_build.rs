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

//! Builds one hash partition from the routed pages of the whole input. The
//! cursor inserts across pages within one step, and a memory wait keeps its
//! original operation.

use super::{
    IndexPurpose, KeyId, KeyIndex, KeyMatch, LocalHashPolicy, PreparedKeyBatch,
    bulk::CapturedRuns,
    bulk_build::StepAdvance,
    checkpoint_at,
    direct_int::DirectWork,
    invariant,
    prepared::KeySpec,
    route::RouteDirectory,
    table::{DirectoryReservation, PendingIntern},
    vector,
};
use crate::{
    exec::pipeline::driver_step::{GrowthGate, StepWork},
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use novarocks_value_arrays::ValueViolation;
use std::sync::Arc;

/// The key of every routed row of one partition, in page and row order.
pub(super) struct PartitionIds {
    /// Start in `ids` of the partition's rows of each routed page.
    page_start: Vec<usize>,
    ids: Vec<KeyId>,
    _storage: ValueTypeStorageLifetime,
}

impl PartitionIds {
    /// Keys of the partition's `rows` rows of one routed page.
    pub(super) fn page(&self, ordinal: usize, rows: usize) -> &[KeyId] {
        let start = self.page_start[ordinal];
        &self.ids[start..start + rows]
    }
}

pub(super) struct BuiltPartition {
    pub(super) partition: usize,
    pub(super) index: KeyIndex,
    /// Present only for `IndexPurpose::KeyIds`.
    pub(super) ids: Option<PartitionIds>,
}

enum Stage {
    /// Count the partition's rows page by page.
    Count,
    /// Reserve the initial directory.
    Reserve(DirectoryReservation),
    Insert,
    Sealed,
}

pub(super) struct PartitionBuildCursor {
    partition: usize,
    routes: Arc<RouteDirectory>,
    runs: CapturedRuns,
    /// Distinct keys estimated for the whole input.
    input_keys: u64,
    index: KeyIndex,
    ids: Option<PartitionIds>,
    /// Rows of the partition; final once `Count` has read every page.
    rows: usize,
    stage: Stage,
    page: usize,
    /// Position in the current page's rows of this partition.
    offset: usize,
    /// An insert awaiting memory and the end of the rows it already prepared.
    pending: Option<(PendingIntern, usize)>,
}

impl PartitionBuildCursor {
    pub(super) fn new(
        partition: usize,
        routes: Arc<RouteDirectory>,
        runs: CapturedRuns,
        spec: &KeySpec,
        policy: &LocalHashPolicy,
        purpose: IndexPurpose,
        input_keys: u64,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Self> {
        let index = KeyIndex::new_for_bulk_hash_with_resources(
            spec.clone(),
            purpose,
            policy.clone(),
            routes.layout(),
            work.allocator.clone(),
            Arc::clone(&work.host),
            work.owner,
        )?;
        let ids = if purpose == IndexPurpose::KeyIds {
            Some(PartitionIds {
                page_start: vector(work.owner, routes.len())?,
                ids: Vec::new(),
                _storage: work.owner.storage_lifetime(),
            })
        } else {
            None
        };
        Ok(Self {
            partition,
            routes,
            runs,
            input_keys,
            index,
            ids,
            rows: 0,
            stage: Stage::Count,
            page: 0,
            offset: 0,
            pending: None,
        })
    }

    pub(super) fn advance(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<StepAdvance> {
        let checkpoint = || work.control.checkpoint(0).map_err(ExecutionFailure::from);
        checkpoint()?;
        loop {
            match &mut self.stage {
                Stage::Count => {
                    let left = self.routes.len() - self.page;
                    let end = self.page + step.take(limit, left);
                    for page in self.page..end {
                        checkpoint_at(page, &checkpoint)?;
                        if let Some(ids) = &mut self.ids {
                            ids.page_start.push(self.rows);
                        }
                        self.rows += self.routes.page(page)?.partition(self.partition)?.len();
                    }
                    self.page = end;
                    if end != self.routes.len() {
                        return Ok(StepAdvance::Progressed);
                    }
                    self.page = 0;
                    if let Some(ids) = &mut self.ids {
                        ids.ids = vector(work.owner, self.rows)?;
                    }
                    let initial = initial_keys(
                        self.rows,
                        self.input_keys,
                        self.routes.layout().partitions(),
                    );
                    self.stage = Stage::Reserve(self.index.prepare_bulk_distinct(
                        initial,
                        gate,
                        work.control,
                    )?);
                }
                Stage::Reserve(reservation) => {
                    if reservation.waiting(gate)? {
                        return Ok(StepAdvance::Waiting);
                    }
                    let Stage::Reserve(reservation) =
                        std::mem::replace(&mut self.stage, Stage::Insert)
                    else {
                        unreachable!("matched above");
                    };
                    self.index.finish_bulk_distinct(reservation, work.control)?;
                }
                Stage::Insert => {
                    if self.page == self.routes.len() {
                        if self
                            .ids
                            .as_ref()
                            .is_some_and(|ids| ids.ids.len() != self.rows)
                        {
                            return Err(invariant(ValueViolation::RowTransaction));
                        }
                        self.index.seal(work.owner, work.control)?;
                        self.stage = Stage::Sealed;
                        continue;
                    }
                    if let Some(stopped) = self.insert(step, limit, work, gate, &checkpoint)? {
                        return Ok(stopped);
                    }
                }
                Stage::Sealed => return Ok(StepAdvance::Done),
            }
        }
    }

    /// Inserts the next rows of the current page, or leaves a finished page.
    fn insert(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
        gate: &mut GrowthGate<'_>,
        checkpoint: &dyn Fn() -> ExecutionResult<()>,
    ) -> ExecutionResult<Option<StepAdvance>> {
        let route = self.routes.page(self.page)?;
        let rows = route.partition(self.partition)?;
        if self.offset == rows.len() {
            checkpoint_at(self.page, checkpoint)?;
            self.page += 1;
            self.offset = 0;
            return Ok(None);
        }
        let (mut pending, end) = match self.pending.take() {
            // The prepared rows are settled as they are, even when this step
            // has less allowance left than the step that prepared them.
            Some((pending, end)) => {
                step.take(limit, end - self.offset);
                (pending, end)
            }
            None => {
                let taken = step.take(limit, rows.len() - self.offset);
                if taken == 0 {
                    return Ok(Some(StepAdvance::Progressed));
                }
                let end = self.offset + taken;
                let source = self.runs.page(route.page())?;
                let prepared = PreparedKeyBatch::from_captured(
                    self.index.spec(),
                    source.input(),
                    work.allocator.clone(),
                    checkpoint,
                )?;
                let pending = self.index.prepare_intern(
                    &prepared,
                    source.hashes(),
                    rows[self.offset..end]
                        .iter()
                        .map(|&row| route.start() + row as usize),
                    gate,
                    work.owner,
                    work.control,
                )?;
                (pending, end)
            }
        };
        if pending.waiting(gate)? {
            self.pending = Some((pending, end));
            return Ok(Some(StepAdvance::Waiting));
        }
        let inserted = self.index.publish_intern(pending, work.control)?;
        if let Some(ids) = &mut self.ids {
            let inserted = inserted.ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
            for found in inserted.matches() {
                let KeyMatch::Found(id) = *found else {
                    return Err(invariant(ValueViolation::RowTransaction));
                };
                ids.ids.push(id);
            }
        }
        self.offset = end;
        Ok(None)
    }

    pub(super) fn finish(self) -> ExecutionResult<BuiltPartition> {
        if !matches!(self.stage, Stage::Sealed) {
            return Err(invariant(ValueViolation::RowTransaction));
        }
        Ok(BuiltPartition {
            partition: self.partition,
            index: self.index,
            ids: self.ids,
        })
    }
}

/// An even share of the input's estimated distinct keys with a quarter to
/// spare, never above the partition's exact rows. A low estimate grows later.
fn initial_keys(rows: usize, input_keys: u64, partitions: usize) -> usize {
    let share = (u128::from(input_keys) * 5).div_ceil(4 * partitions as u128);
    share.min(rows as u128) as usize
}

#[cfg(test)]
mod tests;
