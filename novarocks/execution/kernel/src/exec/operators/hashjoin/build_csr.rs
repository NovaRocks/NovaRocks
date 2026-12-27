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

//! CSR from original K assignments: parallel count, layered prefix, scatter.
//! No per-input-row group array or coordinator traversal of the row domain.

use super::{
    build_pages::{BuildRows, ProjectionKind},
    build_state::build_contract,
    csr_slots::{CsrSlots, CsrSlotsInit, SlotsClaim, SlotsFreeze, SlotsObligation},
    join_completion::{arithmetic, funded_shared, funded_vec},
};
use crate::{
    exec::{
        hash_table::key_index::{BulkAssignments, BulkKey, BulkMatch, BulkWork, IndexView},
        phased_work::{PhasedRangeWork, RangeObligation},
        pipeline::driver_step::{GrowthGate, PendingGrowth, WorkPages},
    },
    runtime::{
        observable::Observable,
        task::{ExecutionFailure, ExecutionResult},
    },
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::{
    num::NonZeroUsize,
    ops::Range,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

type Ranges = PhasedRangeWork<ExecutionFailure, ValueTypeStorageLifetime>;
type CsrRangeObligation = RangeObligation<ExecutionFailure, ValueTypeStorageLifetime>;

struct Partition {
    start: usize,
    keys: usize,
}
struct Layout {
    partitions: Vec<Partition>,
    keys: usize,
    width: NonZeroUsize,
    _storage: ValueTypeStorageLifetime,
}
impl Layout {
    fn cell(&self, key: BulkKey) -> ExecutionResult<usize> {
        let partition = self
            .partitions
            .get(key.partition())
            .ok_or_else(|| build_contract("CSR key has a foreign K partition"))?;
        if key.id().index() >= partition.keys {
            return Err(build_contract("CSR key has a foreign local K ID"));
        }
        Ok(partition.start + key.id().index())
    }
    fn count<'a>(&self, cells: &'a CsrSlots, key: usize) -> ExecutionResult<&'a AtomicUsize> {
        cells.at(key)
    }
    fn offset<'a>(&self, cells: &'a CsrSlots, key: usize) -> ExecutionResult<&'a AtomicUsize> {
        cells.at(self.keys + key)
    }
    fn cursor<'a>(&self, cells: &'a CsrSlots, key: usize) -> ExecutionResult<&'a AtomicUsize> {
        cells.at(self.keys * 2 + key)
    }
}

/// Publication keeps only numeric storage and its actual creators. It does not
/// retain a phase owner, initializer, assignment directory or completion object.
pub(crate) struct BuildCsr {
    layout: Arc<Layout>,
    cells: Arc<CsrSlots>,
    bases: Arc<Bases>,
    rows: Arc<CsrSlots>,
}
struct Bases {
    values: Vec<usize>,
    _storage: ValueTypeStorageLifetime,
}
impl BuildCsr {
    #[cfg(test)]
    pub(crate) fn row_count(&self) -> usize {
        self.rows.len()
    }
    pub(crate) fn group(&self, key: BulkKey) -> ExecutionResult<Range<usize>> {
        let cell = self.layout.cell(key)?;
        let base = self.bases.values[cell / self.layout.width];
        let start = base
            .checked_add(
                self.layout
                    .offset(&self.cells, cell)?
                    .load(Ordering::Relaxed),
            )
            .ok_or_else(arithmetic)?;
        let end = start
            .checked_add(
                self.layout
                    .count(&self.cells, cell)?
                    .load(Ordering::Relaxed),
            )
            .ok_or_else(arithmetic)?;
        if end > self.rows.len() {
            return Err(build_contract("CSR group exceeds its original row domain"));
        }
        Ok(start..end)
    }
    pub(crate) fn row(&self, position: usize) -> ExecutionResult<usize> {
        Ok(self.rows.at(position)?.load(Ordering::Relaxed))
    }
}

struct Source {
    assignments: Arc<BulkAssignments>,
    rows: Arc<BuildRows>,
    projection: ProjectionKind,
    ordinary_nulls_only: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CsrStage {
    Count,
    Prefix,
    Scatter,
}
/// Only the worker that took the transition keeps its posted balance.
/// Observers see Transition until all capacities have been installed.
pub(super) struct CsrGrowth {
    count: usize,
    scatter: Option<(Arc<CsrSlots>, Arc<Bases>)>,
    growth: Option<PendingGrowth>,
}

enum State {
    Prepare {
        count: usize,
        scatter: Option<(Arc<CsrSlots>, Arc<Bases>)>,
    },
    Initializing(Arc<CsrSlotsInit>),
    Count(Arc<CsrSlots>),
    Prefix(Arc<CsrSlots>),
    InitializingRows {
        cells: Arc<CsrSlots>,
        bases: Arc<Bases>,
        init: Arc<CsrSlotsInit>,
    },
    Scatter {
        cells: Arc<CsrSlots>,
        bases: Arc<Bases>,
        rows: Arc<CsrSlots>,
    },
    Ready(Option<BuildCsr>),
    Transition,
    Retired,
}
pub(crate) struct CsrBuilder {
    state: Mutex<State>,
    layout: Arc<Layout>,
    source: Source,
    sums: Vec<AtomicUsize>,
    workers: NonZeroUsize,
    ranges: Arc<Ranges>,
    changed: Arc<Observable>,
    _storage: ValueTypeStorageLifetime,
}
pub(crate) enum CsrClaim {
    Initialize(SlotsObligation),
    Work(CsrObligation),
    Pending,
    Progressed,
    Ready,
    Retired,
}
pub(crate) struct CsrObligation {
    owner: Arc<CsrBuilder>,
    obligation: CsrRangeObligation,
    stage: CsrStage,
    cells: Arc<CsrSlots>,
    scatter: Option<(Arc<Bases>, Arc<CsrSlots>)>,
    cursor: usize,
    sum: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CsrProgress {
    Done,
    Progressed,
    Retired,
}

impl CsrBuilder {
    /// This consumes only immutable metadata from the actual K Ready. Its
    /// partition coordinates are preserved even when K selected hash storage.
    pub(crate) fn new(
        view: &IndexView,
        assignments: BulkAssignments,
        rows: Arc<BuildRows>,
        projection: ProjectionKind,
        workers: NonZeroUsize,
        changed: Arc<Observable>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<Self>> {
        let assignments = funded_shared(work.owner, assignments)?;
        Self::new_shared(
            view,
            assignments,
            rows,
            projection,
            false,
            workers,
            changed,
            work,
        )
    }
    /// A second row selection consumes the SAME original assignment directory.
    /// The coordinator clones one Arc, never a page/row-sized directory.
    pub(crate) fn ordinary_null_rows(
        &self,
        view: &IndexView,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<Self>> {
        if self.source.ordinary_nulls_only || self.source.projection != ProjectionKind::Group {
            return Err(build_contract(
                "NAA NULL CSR requires its original whole group selection",
            ));
        }
        Self::new_shared(
            view,
            Arc::clone(&self.source.assignments),
            Arc::clone(&self.source.rows),
            self.source.projection,
            true,
            self.workers,
            Arc::clone(&self.changed),
            work,
        )
    }
    #[allow(clippy::too_many_arguments)]
    fn new_shared(
        view: &IndexView,
        assignments: Arc<BulkAssignments>,
        rows: Arc<BuildRows>,
        projection: ProjectionKind,
        ordinary_nulls_only: bool,
        workers: NonZeroUsize,
        changed: Arc<Observable>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<Self>> {
        work.control.checkpoint(0)?;
        let mut partitions = funded_vec(work.owner, view.partition_count())?;
        let mut keys = 0usize;
        for p in 0..view.partition_count() {
            work.control.checkpoint(1)?;
            let count = view.key_count(p)?;
            partitions.push(Partition {
                start: keys,
                keys: count,
            });
            keys = keys.checked_add(count).ok_or_else(arithmetic)?;
        }
        let width = NonZeroUsize::new(keys.div_ceil(workers.get()).max(1)).expect("positive width");
        let segments = keys.div_ceil(width.get());
        let mut sums = funded_vec(work.owner, segments)?;
        for _ in 0..segments {
            sums.push(AtomicUsize::new(0));
        }
        let layout = funded_shared(
            work.owner,
            Layout {
                partitions,
                keys,
                width,
                _storage: work.owner.storage_lifetime(),
            },
        )?;
        let count = keys.checked_mul(3).ok_or_else(arithmetic)?;
        let ranges = funded_shared(
            work.owner,
            PhasedRangeWork::with_retention(
                build_contract("CSR worker abandoned its original range"),
                arithmetic(),
                work.owner.storage_lifetime(),
            ),
        )?;
        funded_shared(
            work.owner,
            Self {
                state: Mutex::new(State::Prepare {
                    count,
                    scatter: None,
                }),
                layout,
                source: Source {
                    assignments,
                    rows,
                    projection,
                    ordinary_nulls_only,
                },
                sums,
                workers,
                ranges,
                changed,
                _storage: work.owner.storage_lifetime(),
            },
        )
    }
    pub(crate) fn fail(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let cause = self.ranges.latch(cause);
        self.changed.notify_observers();
        cause
    }
    fn state(&self) -> ExecutionResult<std::sync::MutexGuard<'_, State>> {
        self.state.lock().map_err(|p| {
            drop(p.into_inner());
            self.ranges
                .latch(build_contract("CSR phase state was poisoned"))
        })
    }
    /// Normal global demand withdrawal has no Ready result. Unfinished ranges
    /// are never reissued. Existing leases still retain their actual backing.
    pub(crate) fn retire(&self) -> ExecutionResult<()> {
        let old = {
            let mut state = self.state()?;
            std::mem::replace(&mut *state, State::Retired)
        };
        if let State::Initializing(init) | State::InitializingRows { init, .. } = &old {
            init.retire()?;
        }
        drop(old);
        self.changed.notify_observers();
        Ok(())
    }
    pub(crate) fn take_ready(&self) -> ExecutionResult<Option<BuildCsr>> {
        self.ranges.check()?;
        let mut state = self.state()?;
        Ok(match &mut *state {
            State::Ready(value) => value.take(),
            _ => None,
        })
    }
    #[cfg(test)]
    pub(crate) fn claim(self: &Arc<Self>, work: &BulkWork<'_>) -> ExecutionResult<CsrClaim> {
        self.claim_with_growth(work, &mut None, &mut GrowthGate::default())
    }
    pub(super) fn claim_with_growth(
        self: &Arc<Self>,
        work: &BulkWork<'_>,
        pending: &mut Option<CsrGrowth>,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<CsrClaim> {
        self.claim_inner(work, pending, gate)
            .map_err(|cause| self.fail(cause))
    }
    fn claim_inner(
        self: &Arc<Self>,
        work: &BulkWork<'_>,
        pending: &mut Option<CsrGrowth>,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<CsrClaim> {
        work.control.checkpoint(0)?;
        self.ranges.check()?;
        // A transition does O(F + P) metadata work and a single backing
        // reservation. Per-cell initialization remains separately claimable.
        let old = {
            let mut state = self.state()?;
            match &*state {
                State::Retired => return Ok(CsrClaim::Retired),
                State::Ready(_) => return Ok(CsrClaim::Ready),
                State::Transition if pending.is_some() => {
                    drop(state);
                    return self.allocate_slots(work, pending, gate);
                }
                State::Transition => return Ok(CsrClaim::Pending),
                State::Prepare { .. } => {}
                State::Initializing(init) | State::InitializingRows { init, .. } => {
                    let init = Arc::clone(init);
                    drop(state);
                    match init.claim(work.control)? {
                        SlotsClaim::Range(obligation) => {
                            return Ok(CsrClaim::Initialize(obligation));
                        }
                        SlotsClaim::Pending => return Ok(CsrClaim::Pending),
                        SlotsClaim::Retired => return Ok(CsrClaim::Retired),
                        SlotsClaim::Finished => {}
                    }
                    state = self.state()?;
                    if matches!(&*state, State::Retired) {
                        return Ok(CsrClaim::Retired);
                    }
                    let same = match &*state {
                        State::Initializing(current)
                        | State::InitializingRows { init: current, .. } => {
                            Arc::ptr_eq(current, &init)
                        }
                        _ => false,
                    };
                    if !same {
                        return Ok(CsrClaim::Pending);
                    }
                }
                State::Count(_) | State::Prefix(_) | State::Scatter { .. } => {
                    if let Some(obligation) = self.ranges.claim()? {
                        let (stage, cells, scatter) = match &*state {
                            State::Count(cells) => (CsrStage::Count, Arc::clone(cells), None),
                            State::Prefix(cells) => (CsrStage::Prefix, Arc::clone(cells), None),
                            State::Scatter { cells, bases, rows } => (
                                CsrStage::Scatter,
                                Arc::clone(cells),
                                Some((Arc::clone(bases), Arc::clone(rows))),
                            ),
                            _ => unreachable!("phase locked"),
                        };
                        let cursor = if stage == CsrStage::Prefix {
                            obligation.range().start
                        } else {
                            0
                        };
                        return Ok(CsrClaim::Work(CsrObligation {
                            owner: Arc::clone(self),
                            obligation,
                            stage,
                            cells,
                            scatter,
                            cursor,
                            sum: 0,
                        }));
                    }
                    if !self.ranges.barrier()? {
                        return Ok(CsrClaim::Pending);
                    }
                }
            }
            std::mem::replace(&mut *state, State::Transition)
        };
        let next = match old {
            State::Prepare { .. } => old,
            _ => self.transition(old, work)?,
        };
        if let State::Prepare { count, scatter } = next {
            let bytes = crate::exec::shared_stage::segment_bytes::<AtomicUsize>(
                count,
                count.min(self.workers.get()),
            )?;
            let growth = gate
                .context
                .map(|ctx| PendingGrowth::post(ctx, bytes))
                .transpose()?;
            *pending = Some(CsrGrowth {
                count,
                scatter,
                growth,
            });
            return self.allocate_slots(work, pending, gate);
        }
        self.install(next)
    }
    fn allocate_slots(
        &self,
        work: &BulkWork<'_>,
        pending: &mut Option<CsrGrowth>,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<CsrClaim> {
        if let Some(growth) = &mut pending.as_mut().expect("claimed transition").growth
            && gate.check(growth)?
        {
            return Ok(CsrClaim::Progressed);
        }
        let CsrGrowth {
            count,
            scatter,
            growth,
        } = pending.take().expect("original CSR transition");
        let allocate = || {
            CsrSlotsInit::new(
                count,
                self.workers,
                Arc::clone(&self.changed),
                work.owner,
                work.control,
            )
        };
        let init = match growth {
            Some(growth) => growth.finish(allocate)?,
            None => allocate()?,
        };
        self.install(match scatter {
            None => State::Initializing(init),
            Some((cells, bases)) => State::InitializingRows { cells, bases, init },
        })
    }
    fn install(&self, next: State) -> ExecutionResult<CsrClaim> {
        {
            let mut state = self.state()?;
            if matches!(&*state, State::Retired) {
                drop(state);
                drop(next);
                return Ok(CsrClaim::Retired);
            }
            if !matches!(&*state, State::Transition) {
                return Err(build_contract("CSR transition lost its original owner"));
            }
            *state = next;
        }
        self.changed.notify_observers();
        // A completed phase is real progress. Yield control instead of
        // recursively starting the next phase within this claim.
        Ok(CsrClaim::Progressed)
    }
    fn transition(&self, old: State, work: &BulkWork<'_>) -> ExecutionResult<State> {
        match old {
            State::Initializing(init) => {
                let SlotsFreeze::Ready(cells) = init.try_freeze()? else {
                    return Err(build_contract("CSR cell barrier did not freeze"));
                };
                let cells = funded_shared(work.owner, cells)?;
                self.ranges
                    .begin(self.source.assignments.range_count(), NonZeroUsize::MIN)?;
                Ok(State::Count(cells))
            }
            State::Count(cells) => {
                self.ranges.begin(self.layout.keys, self.layout.width)?;
                Ok(State::Prefix(cells))
            }
            State::Prefix(cells) => {
                let mut values = funded_vec(work.owner, self.sums.len())?;
                let mut total = 0usize;
                for sum in &self.sums {
                    work.control.checkpoint(1)?;
                    values.push(total);
                    total = total
                        .checked_add(sum.load(Ordering::Relaxed))
                        .ok_or_else(arithmetic)?;
                }
                if total > self.source.rows.len() {
                    return Err(build_contract(
                        "CSR assignments exceed the original physical row domain",
                    ));
                }
                let bases = funded_shared(
                    work.owner,
                    Bases {
                        values,
                        _storage: work.owner.storage_lifetime(),
                    },
                )?;
                Ok(State::Prepare {
                    count: total,
                    scatter: Some((cells, bases)),
                })
            }
            State::InitializingRows { cells, bases, init } => {
                let SlotsFreeze::Ready(rows) = init.try_freeze()? else {
                    return Err(build_contract("CSR row barrier did not freeze"));
                };
                let rows = funded_shared(work.owner, rows)?;
                self.ranges
                    .begin(self.source.assignments.range_count(), NonZeroUsize::MIN)?;
                Ok(State::Scatter { cells, bases, rows })
            }
            State::Scatter { cells, bases, rows } => Ok(State::Ready(Some(BuildCsr {
                layout: Arc::clone(&self.layout),
                cells,
                bases,
                rows,
            }))),
            _ => Err(build_contract(
                "CSR transition has no completed original phase",
            )),
        }
    }
}
impl CsrObligation {
    #[cfg(test)]
    pub(crate) fn stage(&self) -> CsrStage {
        self.stage
    }
    #[cfg(test)]
    pub(crate) fn range(&self) -> Range<usize> {
        self.obligation.range()
    }
    pub(crate) fn advance(
        &mut self,
        pages: WorkPages,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<CsrProgress> {
        let result = self.advance_inner(pages, work);
        result.map_err(|cause| self.owner.fail(cause))
    }
    fn advance_inner(
        &mut self,
        pages: WorkPages,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<CsrProgress> {
        self.owner.ranges.validate(&self.obligation)?;
        work.control.checkpoint(0)?;
        if self.obligation.is_settled() {
            return Err(build_contract("CSR worker advanced a completed range"));
        }
        if matches!(&*self.owner.state()?, State::Retired) {
            return Ok(CsrProgress::Retired);
        }
        let layout = &self.owner.layout;
        if self.stage == CsrStage::Prefix {
            let end = self
                .cursor
                .saturating_add(pages.words::<AtomicUsize>().get())
                .min(self.obligation.range().end);
            while self.cursor < end {
                work.control.checkpoint(1)?;
                let count = layout
                    .count(&self.cells, self.cursor)?
                    .load(Ordering::Relaxed);
                if count == 0 && !self.owner.source.ordinary_nulls_only {
                    return Err(build_contract("K emitted an unassigned dense class ID"));
                }
                layout
                    .offset(&self.cells, self.cursor)?
                    .store(self.sum, Ordering::Relaxed);
                self.sum = self.sum.checked_add(count).ok_or_else(arithmetic)?;
                self.cursor += 1;
            }
            return Ok(if self.cursor == self.obligation.range().end {
                CsrProgress::Done
            } else {
                CsrProgress::Progressed
            });
        }
        let chunk = self
            .owner
            .source
            .assignments
            .range(self.obligation.range().start)?;
        let end = self
            .cursor
            .saturating_add(pages.rows())
            .min(chunk.matches().len());
        while self.cursor < end {
            work.control.checkpoint(1)?;
            match chunk.matches()[self.cursor] {
                BulkMatch::Miss => {
                    return Err(build_contract(
                        "K build assignment missed its own original index",
                    ));
                }
                BulkMatch::Unmatchable => {}
                BulkMatch::Found(key) => {
                    let address = if self.owner.source.ordinary_nulls_only
                        || self.stage == CsrStage::Scatter
                    {
                        Some(self.owner.source.rows.address_for_assignment(
                            self.owner.source.projection,
                            chunk.page(),
                            chunk.start() + self.cursor,
                        )?)
                    } else {
                        None
                    };
                    if self.owner.source.ordinary_nulls_only
                        && !self
                            .owner
                            .source
                            .rows
                            .has_ordinary_value_null(address.expect("original selected address"))?
                    {
                        self.cursor += 1;
                        continue;
                    }
                    let cell = layout.cell(key)?;
                    if self.stage == CsrStage::Count {
                        layout
                            .count(&self.cells, cell)?
                            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                            .map_err(|_| arithmetic())?;
                    } else {
                        let (bases, rows) = self.scatter.as_ref().expect("original scatter lease");
                        let cursor = layout.cursor(&self.cells, cell)?;
                        let count = layout.count(&self.cells, cell)?.load(Ordering::Relaxed);
                        let ordinal = cursor
                            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                                (n < count).then(|| n + 1)
                            })
                            .map_err(|_| {
                                build_contract("CSR scatter exceeded its counted class")
                            })?;
                        let start = bases.values[cell / layout.width]
                            .checked_add(layout.offset(&self.cells, cell)?.load(Ordering::Relaxed))
                            .ok_or_else(arithmetic)?;
                        let row = self
                            .owner
                            .source
                            .rows
                            .row_id(address.expect("original scatter address"))?;
                        rows.at(start.checked_add(ordinal).ok_or_else(arithmetic)?)?
                            .store(row.index(), Ordering::Relaxed);
                    }
                }
            }
            self.cursor += 1;
        }
        Ok(if self.cursor == chunk.matches().len() {
            CsrProgress::Done
        } else {
            CsrProgress::Progressed
        })
    }
    #[cfg(test)]
    pub(crate) fn complete(&mut self) -> ExecutionResult<()> {
        self.settle_inner(false).map(|_| ())
    }
    pub(crate) fn settle(&mut self) -> ExecutionResult<CsrProgress> {
        self.settle_inner(true)
    }
    fn settle_inner(&mut self, allow_retired: bool) -> ExecutionResult<CsrProgress> {
        let result = (|| {
            let state = self.owner.state()?;
            self.owner.ranges.validate(&self.obligation)?;
            if matches!(&*state, State::Retired) && allow_retired {
                self.owner.ranges.complete(&mut self.obligation)?;
                return Ok(CsrProgress::Retired);
            }
            if matches!(&*state, State::Retired) {
                return Err(build_contract(
                    "CSR worker completed after demand withdrawal",
                ));
            }
            let expected = if self.stage == CsrStage::Prefix {
                self.obligation.range().end
            } else {
                self.owner
                    .source
                    .assignments
                    .range(self.obligation.range().start)?
                    .matches()
                    .len()
            };
            if self.cursor != expected {
                return Err(build_contract(
                    "CSR worker completed before consuming its original range",
                ));
            }
            if self.stage == CsrStage::Prefix {
                self.owner.sums[self.obligation.range().start / self.owner.layout.width]
                    .store(self.sum, Ordering::Relaxed);
            }
            self.owner.ranges.complete(&mut self.obligation)?;
            Ok(CsrProgress::Done)
        })();
        self.owner.changed.notify_observers();
        result.map_err(|cause| self.owner.fail(cause))
    }
    pub(crate) fn retire(&mut self) -> ExecutionResult<()> {
        if !matches!(&*self.owner.state()?, State::Retired) {
            return Err(self
                .owner
                .fail(build_contract("CSR worker retired while demand remains")));
        }
        let result = self.owner.ranges.complete(&mut self.obligation);
        self.owner.changed.notify_observers();
        result
    }
}
impl Drop for CsrObligation {
    fn drop(&mut self) {
        if !self.obligation.is_settled() {
            self.owner
                .fail(build_contract("CSR worker abandoned its original range"));
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
