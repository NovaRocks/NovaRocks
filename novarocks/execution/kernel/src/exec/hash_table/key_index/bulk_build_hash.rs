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

//! Hash data state for the common BulkBuildGraph. This module creates no
//! completion token or task identity. Only the parent lease author may settle
//! these private data outputs or cross a phase barrier.

use super::super::{
    KeyIndex,
    hash_build::{BuildWork, PartitionBuildCursor},
    hash_layout::HashLayout,
    route::{
        MergeAccumulator, RouteAdvance, RouteCursor, RoutePartial, RoutePlan, RouteWork,
        RouteWorkspace, RoutedNdv, RoutedRange,
    },
    sizing::{SizingDomain, SizingDomainKind},
    table::{ClassSourcePlan, MaterializedClassChunk, RetiredClassBatches},
};
use super::*;

// Work segmentation preferences. Neither bounds accepted keys nor grants CPU.
const CLASS_CHUNK_ROWS: usize = 4096;

struct Partition {
    accumulator: Option<MergeAccumulator>,
    busy: bool,
    build: Option<PartitionBuildCursor>,
    source: Option<Arc<ClassSourcePlan>>,
    chunks: Vec<MaterializedClassChunk>,
    index: Option<KeyIndex>,
    retired: Option<RetiredClassBatches>,
}
enum Frontier {
    Empty,
    Reserved,
    Queued(RoutePartial),
    Merging,
}
pub(super) struct HashState {
    plan: Arc<RoutePlan>,
    layout: HashLayout,
    purpose: IndexPurpose,
    expected: usize,
    workspaces: Vec<Option<RouteWorkspace>>,
    next_workspace: usize,
    workspace_selected: bool,
    available_workspaces: usize,
    partitions: Vec<Partition>,
    frontier: Vec<Frontier>,
    next_merge_slot: usize,
    next_vacant_slot: usize,
    vacant_frontier: usize,
    queued_frontier: usize,
    routed: usize,
    merges: usize,
    next_partition: usize,
    next_chunk: usize,
    _storage: ValueTypeStorageLifetime,
}
fn route_work<'a>(work: &'a DirectWork<'_>) -> RouteWork<'a> {
    RouteWork {
        owner: work.owner,
        host: Arc::clone(&work.host),
        control: work.control,
    }
}
fn build_work<'a>(work: &'a DirectWork<'_>) -> BuildWork<'a> {
    BuildWork {
        owner: work.owner,
        allocator: work.allocator.clone(),
        control: work.control,
    }
}
pub(super) struct HashPreparation {
    layout: HashLayout,
    workers: usize,
    live_slots: NonZeroUsize,
    frontier_len: usize,
    domains: Vec<SizingDomain>,
    plan: Option<Arc<RoutePlan>>,
    partitions: Vec<Partition>,
    workspaces: Vec<Option<RouteWorkspace>>,
    active_workspace: Option<RouteWorkspace>,
    frontier: Vec<Frontier>,
    storage: ValueTypeStorageLifetime,
}

impl HashPreparation {
    pub(super) fn new(
        layout: HashLayout,
        workers: NonZeroUsize,
        live_slots: NonZeroUsize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Self> {
        let frontier_len = workers
            .get()
            .checked_mul(live_slots.get().min(layout.partitions()))
            .ok_or_else(arithmetic)?;
        Ok(Self {
            layout,
            workers: workers.get(),
            live_slots,
            frontier_len,
            domains: vector(work.owner, layout.partitions())?,
            plan: None,
            partitions: vector(work.owner, layout.partitions())?,
            workspaces: vector(work.owner, workers.get())?,
            active_workspace: None,
            frontier: vector(work.owner, frontier_len)?,
            storage: work.owner.storage_lifetime(),
        })
    }

    pub(super) fn advance(
        &mut self,
        input: &CompleteInput,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Option<HashState>> {
        let domain = input.stats().domain();
        while self.partitions.len() != self.layout.partitions() {
            if step.take(limit, 1) == 0 {
                return Ok(None);
            }
            work.control.checkpoint(0)?;
            let p = self.partitions.len();
            let partition_domain = SizingDomain::new(
                domain.spec(),
                domain.policy(),
                SizingDomainKind::Partition(p),
                work.owner,
            )?;
            RoutePlan::check_partition(domain, p, &partition_domain)?;
            self.domains.push(partition_domain);
            self.partitions.push(Partition {
                accumulator: None,
                busy: false,
                build: None,
                source: None,
                chunks: Vec::new(),
                index: None,
                retired: None,
            });
        }
        let route = route_work(work);
        if self.plan.is_none() {
            self.plan = Some(RoutePlan::from_checked_partitions(
                input,
                self.layout,
                std::mem::take(&mut self.domains),
                self.storage.clone(),
                &route,
            )?);
        }
        let plan = self.plan.as_ref().expect("ready partition plan");
        while self.workspaces.len() != self.workers {
            if self.active_workspace.is_none() {
                if step.take(limit, 1) == 0 {
                    return Ok(None);
                }
                self.active_workspace = Some(RouteWorkspace::prepare(
                    Arc::clone(plan),
                    self.live_slots,
                    &route,
                )?);
            }
            let workspace = self.active_workspace.as_mut().expect("original workspace");
            if !workspace.advance_prepare(self.live_slots, step, limit, &route)? {
                return Ok(None);
            }
            self.workspaces.push(self.active_workspace.take());
        }
        while self.frontier.len() != self.frontier_len {
            if step.take(limit, 1) == 0 {
                return Ok(None);
            }
            work.control.checkpoint(0)?;
            self.frontier.push(Frontier::Empty);
        }
        Ok(Some(HashState {
            plan: self.plan.take().expect("ready partition plan"),
            layout: self.layout,
            purpose: input.stats().purpose(),
            expected: input.stats().exact().indexable_rows(),
            workspaces: std::mem::take(&mut self.workspaces),
            next_workspace: 0,
            workspace_selected: true,
            available_workspaces: self.workers,
            partitions: std::mem::take(&mut self.partitions),
            frontier: std::mem::take(&mut self.frontier),
            next_merge_slot: self.frontier_len,
            next_vacant_slot: 0,
            vacant_frontier: self.frontier_len,
            queued_frontier: 0,
            routed: 0,
            merges: 0,
            next_partition: 0,
            next_chunk: 0,
            _storage: self.storage.clone(),
        }))
    }
}

impl HashState {
    /// Eager merges remain claimable while W route cursors retain workspaces.
    /// Both use the same parent's leases and caller's existing CPU allowance.
    pub(super) fn claim_route(
        &mut self,
        ranges: &mut InputRanges,
        exhausted: &mut bool,
        workers: usize,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<ClaimAttempt<HashSeed>> {
        // Slots below the cursor are ineligible until a route queues new
        // work or a merge releases its partition.
        if self.merges < workers && self.queued_frontier != 0 {
            while self.next_merge_slot != self.frontier.len() {
                if step.take(limit, 1) == 0 {
                    return Ok(ClaimAttempt::PagePending);
                }
                let slot = self.next_merge_slot;
                self.next_merge_slot += 1;
                super::super::checkpoint_at(slot, &|| {
                    work.control.checkpoint(0).map_err(ExecutionFailure::from)
                })?;
                let Frontier::Queued(partial) = &self.frontier[slot] else {
                    continue;
                };
                let p = partial.partition();
                if self.partitions[p].busy {
                    continue;
                }
                let Frontier::Queued(partial) =
                    std::mem::replace(&mut self.frontier[slot], Frontier::Merging)
                else {
                    unreachable!()
                };
                self.partitions[p].busy = true;
                self.merges += 1;
                self.queued_frontier -= 1;
                return Ok(ClaimAttempt::Selected(HashSeed::Merge {
                    slot,
                    p,
                    partial,
                    accumulator: self.partitions[p].accumulator.take(),
                }));
            }
        }
        if *exhausted || self.vacant_frontier == 0 || self.available_workspaces == 0 {
            return Ok(ClaimAttempt::NoCandidate);
        }
        while !self.workspace_selected {
            if step.take(limit, 1) == 0 {
                return Ok(ClaimAttempt::PagePending);
            }
            work.control.checkpoint(0)?;
            if self.workspaces[self.next_workspace].is_some() {
                self.workspace_selected = true;
            } else {
                self.next_workspace += 1;
            }
        }
        // Keep this choice on a page cutoff, including when its discovery
        // consumed the last visit of a one-row page.
        let worker = self.next_workspace;
        let range = match ranges.next(self.plan.sources(), step, limit, &|| {
            work.control.checkpoint(0).map_err(ExecutionFailure::from)
        })? {
            ClaimAttempt::Selected(range) => range,
            ClaimAttempt::NoCandidate => {
                *exhausted = true;
                return Ok(ClaimAttempt::NoCandidate);
            }
            ClaimAttempt::PagePending => return Ok(ClaimAttempt::PagePending),
        };
        let workspace = self.workspaces[worker].take().expect("selected workspace");
        self.available_workspaces -= 1;
        self.next_workspace += 1;
        self.workspace_selected = false;
        Ok(ClaimAttempt::Selected(HashSeed::Route {
            worker,
            workspace,
            range,
        }))
    }
    /// Reserve before advancing a route cursor: no yielded partial exists
    /// outside this W*L frontier, including queued and currently merging data.
    pub(super) fn reserve_frontier(
        &mut self,
        quota: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<ClaimAttempt<(usize, usize)>> {
        if self.vacant_frontier == 0 {
            return Ok(ClaimAttempt::NoCandidate);
        }
        for visited in 1..=quota {
            work.control.checkpoint(0)?;
            let slot = self.next_vacant_slot;
            let entry = self
                .frontier
                .get_mut(slot)
                .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
            self.next_vacant_slot += 1;
            if matches!(entry, Frontier::Empty) {
                *entry = Frontier::Reserved;
                self.vacant_frontier -= 1;
                return Ok(ClaimAttempt::Selected((slot, quota - visited)));
            }
        }
        Ok(ClaimAttempt::PagePending)
    }
    pub(super) fn route_advanced(
        &mut self,
        slot: usize,
        partial: Option<RoutePartial>,
    ) -> ExecutionResult<()> {
        let target = self
            .frontier
            .get_mut(slot)
            .ok_or_else(|| invariant(ValueViolation::Bounds))?;
        if !matches!(target, Frontier::Reserved) {
            return Err(invariant(ValueViolation::RowTransaction));
        }
        *target = match partial {
            Some(partial) => {
                if !self.partitions[partial.partition()].busy {
                    self.next_merge_slot = if self.queued_frontier == 0 {
                        slot
                    } else {
                        self.next_merge_slot.min(slot)
                    };
                }
                self.queued_frontier += 1;
                Frontier::Queued(partial)
            }
            None => {
                self.next_vacant_slot = self.next_vacant_slot.min(slot);
                self.vacant_frontier += 1;
                Frontier::Empty
            }
        };
        Ok(())
    }
    pub(super) fn claim_partition(
        &mut self,
        phase: Phase,
        exhausted: &mut bool,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<ClaimAttempt<HashSeed>> {
        loop {
            let p = self.next_partition;
            if p == self.partitions.len() {
                *exhausted = true;
                return Ok(ClaimAttempt::NoCandidate);
            }
            if phase == Phase::HashMaterialize && step.take(limit, 1) == 0 {
                return Ok(ClaimAttempt::PagePending);
            }
            work.control.checkpoint(0)?;
            let part = &mut self.partitions[p];
            if phase == Phase::HashMaterialize {
                let source = part
                    .source
                    .as_ref()
                    .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
                if self.next_chunk == source.chunk_count() {
                    self.next_partition += 1;
                    self.next_chunk = 0;
                    continue;
                }
                let ordinal = self.next_chunk;
                self.next_chunk += 1;
                return Ok(ClaimAttempt::Selected(HashSeed::Materialize {
                    p,
                    ordinal,
                    source: Arc::clone(source),
                }));
            }
            self.next_partition += 1;
            let missing = || invariant(ValueViolation::RowTransaction);
            return Ok(ClaimAttempt::Selected(match phase {
                Phase::HashInit => HashSeed::Init {
                    p,
                    accumulator: part.accumulator.take(),
                },
                Phase::HashBuild => HashSeed::Build {
                    p,
                    cursor: part.build.take().ok_or_else(missing)?,
                },
                Phase::HashPublish => HashSeed::Publish {
                    p,
                    source: part.source.take().ok_or_else(missing)?,
                    chunks: std::mem::take(&mut part.chunks),
                },
                Phase::HashRetire => HashSeed::Retire {
                    p,
                    index: part.index.take().ok_or_else(missing)?,
                    retired: part.retired.take().ok_or_else(missing)?,
                },
                _ => return Err(missing()),
            }));
        }
    }
    pub(super) fn complete(
        &mut self,
        phase: Phase,
        output: HashOutput,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<()> {
        let missing = || invariant(ValueViolation::RowTransaction);
        match (phase, output) {
            (
                Phase::HashRoute,
                HashOutput::Routed {
                    worker,
                    workspace,
                    range,
                },
            ) => {
                let target = self.workspaces.get_mut(worker).ok_or_else(missing)?;
                if target.is_some() {
                    return Err(missing());
                }
                let routed = self
                    .routed
                    .checked_add(range.eligible())
                    .filter(|n| *n <= self.expected)
                    .ok_or_else(missing)?;
                publication.check()?;
                self.routed = routed;
                *target = Some(workspace);
                self.available_workspaces += 1;
                if worker <= self.next_workspace {
                    self.next_workspace = worker;
                    self.workspace_selected = true;
                }
            }
            (
                Phase::HashRoute,
                HashOutput::Merged {
                    slot,
                    p,
                    accumulator,
                },
            ) => {
                if !matches!(self.frontier.get(slot), Some(Frontier::Merging)) || self.merges == 0 {
                    return Err(missing());
                }
                let part = self.partitions.get_mut(p).ok_or_else(missing)?;
                if !part.busy || part.accumulator.is_some() {
                    return Err(missing());
                }
                publication.check()?;
                part.accumulator = Some(accumulator);
                part.busy = false;
                self.frontier[slot] = Frontier::Empty;
                self.next_vacant_slot = self.next_vacant_slot.min(slot);
                self.vacant_frontier += 1;
                self.merges -= 1;
                // Releasing this partition can make an earlier queued
                // slot eligible again before the cached choice.
                if self.queued_frontier != 0 {
                    self.next_merge_slot = 0;
                }
            }
            (Phase::HashInit, HashOutput::Initialized { p, cursor }) => {
                let part = self.partitions.get_mut(p).ok_or_else(missing)?;
                if part.build.is_some() {
                    return Err(missing());
                }
                publication.check()?;
                part.build = Some(cursor);
            }
            (Phase::HashBuild, HashOutput::Built { p, source, chunks }) => {
                let part = self.partitions.get_mut(p).ok_or_else(missing)?;
                if part.source.is_some() {
                    return Err(missing());
                }
                publication.check()?;
                part.source = Some(source);
                part.chunks = chunks;
            }
            (Phase::HashMaterialize, HashOutput::Materialized { p, chunk }) => {
                let part = self.partitions.get_mut(p).ok_or_else(missing)?;
                if part.chunks.len() == part.chunks.capacity() {
                    return Err(missing());
                }
                publication.check()?;
                part.chunks.push(chunk);
            }
            (Phase::HashPublish, HashOutput::Published { p, index, retired }) => {
                let part = self.partitions.get_mut(p).ok_or_else(missing)?;
                if part.index.is_some() || part.retired.is_some() {
                    return Err(missing());
                }
                publication.check()?;
                part.index = Some(index);
                part.retired = Some(retired);
            }
            (Phase::HashRetire, HashOutput::Retired { p, index }) => {
                let part = self.partitions.get_mut(p).ok_or_else(missing)?;
                if part.index.is_some() {
                    return Err(missing());
                }
                publication.check()?;
                part.index = Some(index);
            }
            _ => return Err(missing()),
        }
        Ok(())
    }
    #[cfg(test)]
    pub(super) fn frontier_counts(&self) -> (usize, usize, usize) {
        (
            self.frontier
                .iter()
                .filter(|s| matches!(s, Frontier::Empty))
                .count(),
            self.frontier
                .iter()
                .filter(|s| matches!(s, Frontier::Queued(_)))
                .count(),
            self.frontier
                .iter()
                .filter(|s| matches!(s, Frontier::Merging))
                .count(),
        )
    }
    pub(super) fn route_drained(&self) -> bool {
        self.merges == 0
            && self.available_workspaces == self.workspaces.len()
            && self.vacant_frontier == self.frontier.len()
    }
    /// Called only after the common exact completion/actual Body-exit barrier.
    pub(super) fn cross_barrier(
        &mut self,
        phase: Phase,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Phase> {
        let next = match phase {
            Phase::HashRoute => {
                if !self.route_drained() {
                    return Err(invariant(ValueViolation::RowTransaction));
                }
                let mut merged = 0usize;
                for part in &self.partitions {
                    work.control.checkpoint(0)?;
                    if part.busy {
                        return Err(invariant(ValueViolation::RowTransaction));
                    }
                    if let Some(acc) = &part.accumulator {
                        merged = merged.checked_add(acc.eligible()?).ok_or_else(arithmetic)?;
                    }
                }
                if merged != self.routed || merged != self.expected {
                    return Err(invariant(ValueViolation::Bounds));
                }
                Phase::HashInit
            }
            Phase::HashInit => Phase::HashBuild,
            Phase::HashBuild => Phase::HashMaterialize,
            Phase::HashMaterialize => Phase::HashPublish,
            Phase::HashPublish => Phase::HashRetire,
            Phase::HashRetire => Phase::Assign,
            _ => return Err(invariant(ValueViolation::RowTransaction)),
        };
        self.next_partition = 0;
        self.next_chunk = 0;
        Ok(next)
    }
    pub(super) fn take_view(
        &mut self,
        domain: &BulkDomain,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<IndexView> {
        let mut indexes = vector(work.owner, self.partitions.len())?;
        for part in &mut self.partitions {
            work.control.checkpoint(0)?;
            indexes.push(
                part.index
                    .take()
                    .ok_or_else(|| invariant(ValueViolation::RowTransaction))?,
            );
        }
        IndexView::hash(
            indexes,
            domain.spec().clone(),
            domain.policy().clone(),
            self.layout,
            self.purpose,
            work.owner,
            work.control,
        )
    }
}

pub(super) enum HashSeed {
    Route {
        worker: usize,
        workspace: RouteWorkspace,
        range: InputRange,
    },
    Merge {
        slot: usize,
        p: usize,
        partial: RoutePartial,
        accumulator: Option<MergeAccumulator>,
    },
    Init {
        p: usize,
        accumulator: Option<MergeAccumulator>,
    },
    Build {
        p: usize,
        cursor: PartitionBuildCursor,
    },
    Materialize {
        p: usize,
        ordinal: usize,
        source: Arc<ClassSourcePlan>,
    },
    Publish {
        p: usize,
        source: Arc<ClassSourcePlan>,
        chunks: Vec<MaterializedClassChunk>,
    },
    Retire {
        p: usize,
        index: KeyIndex,
        retired: RetiredClassBatches,
    },
}
pub(super) enum HashOutput {
    Routed {
        worker: usize,
        workspace: RouteWorkspace,
        range: RoutedRange,
    },
    Merged {
        slot: usize,
        p: usize,
        accumulator: MergeAccumulator,
    },
    Initialized {
        p: usize,
        cursor: PartitionBuildCursor,
    },
    Built {
        p: usize,
        source: Arc<ClassSourcePlan>,
        chunks: Vec<MaterializedClassChunk>,
    },
    Materialized {
        p: usize,
        chunk: MaterializedClassChunk,
    },
    Published {
        p: usize,
        index: KeyIndex,
        retired: RetiredClassBatches,
    },
    Retired {
        p: usize,
        index: KeyIndex,
    },
}
pub(super) enum HashBody {
    Route {
        worker: usize,
        cursor: RouteCursor,
        reserved_slot: Option<usize>,
    },
    Merge {
        slot: usize,
        p: usize,
        partial: RoutePartial,
        accumulator: Option<MergeAccumulator>,
    },
    Init {
        p: usize,
        accumulator: Option<MergeAccumulator>,
    },
    Build {
        p: usize,
        cursor: PartitionBuildCursor,
    },
    Materialize {
        p: usize,
        ordinal: usize,
        source: Arc<ClassSourcePlan>,
    },
    Publish {
        p: usize,
        source: Arc<ClassSourcePlan>,
        chunks: Vec<MaterializedClassChunk>,
    },
    Retire {
        p: usize,
        index: KeyIndex,
        retired: RetiredClassBatches,
    },
}
impl HashSeed {
    pub(super) fn start(self, work: &DirectWork<'_>) -> ExecutionResult<HashBody> {
        Ok(match self {
            Self::Route {
                worker,
                workspace,
                range,
            } => HashBody::Route {
                worker,
                cursor: workspace.start(range.page, range.occurrences, &route_work(work))?,
                reserved_slot: None,
            },
            Self::Merge {
                slot,
                p,
                partial,
                accumulator,
            } => HashBody::Merge {
                slot,
                p,
                partial,
                accumulator,
            },
            Self::Init { p, accumulator } => HashBody::Init { p, accumulator },
            Self::Build { p, cursor } => HashBody::Build { p, cursor },
            Self::Materialize { p, ordinal, source } => {
                HashBody::Materialize { p, ordinal, source }
            }
            Self::Publish { p, source, chunks } => HashBody::Publish { p, source, chunks },
            Self::Retire { p, index, retired } => HashBody::Retire { p, index, retired },
        })
    }
}
#[expect(
    clippy::large_enum_variant,
    reason = "Done transfers the original funded task output by value without adding a heap allocation to the handoff."
)]
pub(super) enum HashAdvance {
    Done(HashOutput),
    Progressed,
    Blocked,
}
impl HashBody {
    /// Dependencies are distinct from an actual finite data turn. The
    /// caller must keep this same task and spend no extra CPU position.
    pub(super) fn advance(
        body: &mut Option<Self>,
        shared: &Shared,
        quota: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<HashAdvance> {
        let active = body
            .as_mut()
            .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
        let done = match active {
            Self::Route {
                cursor,
                reserved_slot,
                ..
            } => {
                let remaining = if reserved_slot.is_some() {
                    quota
                } else {
                    let mut state = shared.state()?;
                    match state
                        .hash
                        .as_mut()
                        .ok_or_else(|| invariant(ValueViolation::Layout))?
                        .reserve_frontier(quota, work)?
                    {
                        ClaimAttempt::Selected((slot, remaining)) => {
                            *reserved_slot = Some(slot);
                            remaining
                        }
                        ClaimAttempt::NoCandidate => return Ok(HashAdvance::Blocked),
                        ClaimAttempt::PagePending => return Ok(HashAdvance::Progressed),
                    }
                };
                // The same route body retains the original slot across a
                // cutoff. Only its advance can publish to the reserved slot.
                if remaining == 0 {
                    return Ok(HashAdvance::Progressed);
                }
                let slot = reserved_slot.expect("the route owns its reserved slot");
                let result = cursor.advance(remaining, &route_work(work))?;
                let (partial, done) = match result {
                    RouteAdvance::Progress => (None, false),
                    RouteAdvance::Yielded(partial) => (Some(partial), false),
                    RouteAdvance::Completed => (None, true),
                };
                shared
                    .state()?
                    .hash
                    .as_mut()
                    .ok_or_else(|| invariant(ValueViolation::Layout))?
                    .route_advanced(slot, partial)?;
                *reserved_slot = None;
                done
            }
            Self::Build { cursor, .. } => cursor.advance(quota, &build_work(work))?,
            Self::Retire { retired, .. } => {
                for _ in 0..quota {
                    work.control.checkpoint(0)?;
                    if !retired.retire_one() {
                        break;
                    }
                }
                retired.remaining_batches() == 0
            }
            _ => true,
        };
        if !done {
            return Ok(HashAdvance::Progressed);
        }
        let active = body.take().expect("advanced original hash body");
        let output = match active {
            Self::Route { worker, cursor, .. } => {
                let (workspace, range) = cursor.finish(&route_work(work))?;
                HashOutput::Routed {
                    worker,
                    workspace,
                    range,
                }
            }
            Self::Merge {
                slot,
                p,
                partial,
                accumulator,
            } => {
                let plan = {
                    let state = shared.state()?;
                    Arc::clone(
                        &state
                            .hash
                            .as_ref()
                            .ok_or_else(|| invariant(ValueViolation::Layout))?
                            .plan,
                    )
                };
                let mut accumulator = match accumulator {
                    Some(acc) => acc,
                    None => MergeAccumulator::new(plan, p, &route_work(work))?,
                };
                accumulator.merge(partial, &route_work(work))?;
                HashOutput::Merged {
                    slot,
                    p,
                    accumulator,
                }
            }
            Self::Init { p, accumulator } => {
                let (plan, layout, purpose) = {
                    let state = shared.state()?;
                    let h = state
                        .hash
                        .as_ref()
                        .ok_or_else(|| invariant(ValueViolation::Layout))?;
                    (Arc::clone(&h.plan), h.layout, h.purpose)
                };
                let accumulator = match accumulator {
                    Some(acc) => acc,
                    None => MergeAccumulator::new(plan, p, &route_work(work))?,
                };
                let merged = accumulator.finish(&route_work(work))?;
                let initial = match merged.ndv() {
                    RoutedNdv::ExactEmptyMergedSet if merged.eligible() == 0 => 0,
                    RoutedNdv::ObservedHll(estimate) if merged.eligible() != 0 => {
                        (u128::from(estimate).saturating_mul(5).div_ceil(4))
                            .min(merged.eligible() as u128) as usize
                    }
                    _ => return Err(invariant(ValueViolation::Layout)),
                };
                let mut index = KeyIndex::new_for_bulk_hash_with_resources(
                    shared.domain.spec().clone(),
                    purpose,
                    shared.domain.policy().clone(),
                    layout,
                    work.allocator.clone(),
                    Arc::clone(&work.host),
                    work.owner,
                )?;
                index.reserve_bulk_distinct(initial, work.control)?;
                let cursor = PartitionBuildCursor::new(index, merged, purpose, &build_work(work))?;
                HashOutput::Initialized { p, cursor }
            }
            Self::Build { p, cursor } => {
                let index = cursor.finish(&build_work(work))?;
                let source = ClassSourcePlan::new(
                    index,
                    NonZeroUsize::new(CLASS_CHUNK_ROWS).expect("nonzero work preference"),
                    work.owner,
                    work.control,
                )?;
                let chunks = vector(work.owner, source.chunk_count())?;
                HashOutput::Built { p, source, chunks }
            }
            Self::Materialize { p, ordinal, source } => {
                let chunk = source.materialize_chunk(ordinal, work.owner, work.control)?;
                drop(source);
                HashOutput::Materialized { p, chunk }
            }
            Self::Publish { p, source, chunks } => {
                let (index, retired) =
                    ClassSourcePlan::publish(source, chunks, work.owner, work.control)?;
                HashOutput::Published { p, index, retired }
            }
            Self::Retire { p, index, retired } => {
                drop(retired);
                HashOutput::Retired { p, index }
            }
        };
        work.control.checkpoint(0)?;
        Ok(HashAdvance::Done(output))
    }
}
