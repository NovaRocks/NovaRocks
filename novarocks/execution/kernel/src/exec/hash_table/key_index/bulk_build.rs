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

//! Local data dependencies and exact task custody. There is no executor here:
//! a caller spends its original turn allowance on `advance`, and owns wakeups
//! and actual driver exit. A completed data cursor is not a phase barrier.

use super::{
    IndexPurpose, PreparedKeyBatch,
    assignments::{BulkAssignments, DirectPairs},
    bulk::{CapturedRuns, CompleteInput, CompleteInputMerge},
    bulk_read::{BulkKey, IndexView},
    capture::{BulkDomain, BulkInputAssembly, CaptureWork, CapturedPage, SealedCapture},
    checkpoint_at,
    direct_int::{self, DirectWork},
    hash_build::{BuiltPartition, PartitionBuildCursor},
    hash_layout::HashLayout,
    invariant,
    page_slots::PageSlots,
    route::{PageRoute, RouteDirectory},
    shared,
    strategy::{StrategyKind, choose_layout},
    vector,
};
use crate::{
    exec::{
        phased_work::{PhasedRangeWork, RangeObligation},
        pipeline::{
            driver_step::{GrowthGate, PublicationMemory, StepWork, WorkPages},
            operator::{ConstructionFailure, InputConstructionOwner},
        },
    },
    runtime::task::{ExecutionFailure, ExecutionResult},
};
use novarocks_functions::{AggregateStateAllocator, KernelEvaluationControl};
use novarocks_scalar_types::{FunctionValueType, ValueTypeStorageLifetime};
use novarocks_value_arrays::ValueViolation;
use std::{
    num::NonZeroUsize,
    ops::Range,
    sync::{Arc, Mutex, MutexGuard},
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Phase {
    HashRoute,
    HashBuild,
    Init,
    Mark,
    Count,
    Prefix,
    Fill,
    Null,
    Assign,
    Ready,
    Published,
}

/// Position in the captured pages, in run, page and row order.
#[derive(Clone, Copy, Default)]
struct PagePosition {
    run: usize,
    page: usize,
    row: usize,
}

enum NextRange<'a> {
    Range(&'a CapturedPage, Range<usize>),
    /// The visitor has no allowance left for the next range.
    Refused,
    End,
}

impl PagePosition {
    /// Returns the next page whole, or its next `limit` rows when it is larger.
    /// `visit` pays for each range before the position passes it; an empty run
    /// or page costs one visit.
    fn next<'a>(
        &mut self,
        runs: &'a CapturedRuns,
        limit: usize,
        mut visit: impl FnMut(usize) -> ExecutionResult<bool>,
    ) -> ExecutionResult<NextRange<'a>> {
        while self.run < runs.len() {
            let run = runs.run(self.run)?;
            if self.page == run.len() {
                if run.len() == 0 && !visit(1)? {
                    return Ok(NextRange::Refused);
                }
                self.run += 1;
                self.page = 0;
                continue;
            }
            let page = run.page(self.page)?;
            let start = self.row;
            let end = start + (page.len() - start).min(limit);
            if !visit((end - start).max(1))? {
                return Ok(NextRange::Refused);
            }
            if end == page.len() {
                self.page += 1;
                self.row = 0;
            } else {
                self.row = end;
            }
            return Ok(NextRange::Range(page, start..end));
        }
        Ok(NextRange::End)
    }
}

/// Consecutive ranges claimed together. Their rows are already charged to the
/// claiming step, so the task reads all of them in one advance.
struct ClaimedPages {
    next: PagePosition,
    limit: usize,
    count: usize,
    /// Slot of the first range, for a phase that keeps a result per range.
    first: usize,
}

impl ClaimedPages {
    fn for_each(
        mut self,
        runs: &CapturedRuns,
        mut read: impl FnMut(&CapturedPage, Range<usize>) -> ExecutionResult<()>,
    ) -> ExecutionResult<()> {
        for _ in 0..self.count {
            let NextRange::Range(page, range) = self.next.next(runs, self.limit, |_| Ok(true))?
            else {
                return Err(invariant(ValueViolation::RowTransaction));
            };
            read(page, range)?;
        }
        Ok(())
    }
}

enum PageClaim {
    Claimed(ClaimedPages),
    /// The next range waits for a step with more allowance.
    Depleted,
    Exhausted,
}

struct ShardFacts {
    counted: Option<direct_int::CountedShard>,
    prefixed: Option<direct_int::PrefixedShard>,
    base: usize,
}
/// Results of the hash phases.
struct HashState {
    layout: HashLayout,
    /// Moves into `directory` once every page is routed.
    routes: PageSlots<PageRoute>,
    routed: usize,
    expected: usize,
    /// Distinct keys estimated for the whole input.
    input_keys: u64,
    directory: Option<Arc<RouteDirectory>>,
    partitions: Vec<Option<BuiltPartition>>,
    _storage: ValueTypeStorageLifetime,
}
struct State {
    phase: Phase,
    pages: PagePosition,
    exhausted: bool,
    shards: Vec<ShardFacts>,
    nonnull_classes: usize,
    pairs: PageSlots<DirectPairs>,
    hash: Option<HashState>,
    assignments: BulkAssignments,
    view: Option<Arc<IndexView>>,
}
impl State {
    fn hash(&mut self) -> ExecutionResult<&mut HashState> {
        self.hash
            .as_mut()
            .ok_or_else(|| invariant(ValueViolation::Layout))
    }

    /// Claims whole pages while this step can still pay for them.
    fn claim_pages(
        &mut self,
        runs: &CapturedRuns,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<PageClaim> {
        let mut claimed = ClaimedPages {
            next: self.pages,
            limit,
            count: 0,
            first: 0,
        };
        let mut visits = 0;
        let end = loop {
            match self.pages.next(runs, limit, |rows| {
                checkpoint_at(visits, &|| {
                    work.control.checkpoint(0).map_err(ExecutionFailure::from)
                })?;
                visits += 1;
                let paid = step.remaining(limit) >= rows;
                if paid {
                    step.take(limit, rows);
                }
                Ok(paid)
            })? {
                NextRange::Range(..) => claimed.count += 1,
                NextRange::Refused => break PageClaim::Depleted,
                NextRange::End => break PageClaim::Exhausted,
            }
        };
        if claimed.count == 0 {
            return Ok(end);
        }
        match self.phase {
            Phase::HashRoute => {
                claimed.first = self
                    .hash()?
                    .routes
                    .claim(claimed.count, work, publication)?;
            }
            Phase::Assign => {
                claimed.first = self.pairs.claim(claimed.count, work, publication)?;
            }
            _ => {}
        }
        Ok(PageClaim::Claimed(claimed))
    }
}
struct Shared {
    domain: BulkDomain,
    runs: CapturedRuns,
    store: Option<Arc<direct_int::Storage>>,
    purpose: IndexPurpose,
    workers: usize,
    phases: Arc<PhasedRangeWork<ExecutionFailure, ValueTypeStorageLifetime>>,
    state: Mutex<State>,
    _shards_storage: ValueTypeStorageLifetime,
    _storage: ValueTypeStorageLifetime,
}
impl Shared {
    fn direct(&self) -> ExecutionResult<&Arc<direct_int::Storage>> {
        self.store
            .as_ref()
            .ok_or_else(|| invariant(ValueViolation::Layout))
    }
    fn state(&self) -> ExecutionResult<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| invariant(ValueViolation::RowTransaction))
    }
    fn check(&self, work: &DirectWork<'_>) -> ExecutionResult<()> {
        self.domain.check_failure()?;
        self.phases.check()?;
        if let Some(store) = &self.store {
            store.check_failure()?;
        }
        work.control.checkpoint(0).map_err(ExecutionFailure::from)
    }
    fn latch<T>(&self, result: ExecutionResult<T>) -> ExecutionResult<T> {
        if let Err(cause) = &result {
            let cause = self.phases.latch(cause.clone());
            self.domain.latch(cause);
        }
        result
    }
}

// Design: ADR-0469 (docs/adr/ADR-0469-build-key-indexes-from-routed-pages.md)
/// One graph owns the identities and barriers for the selected local layout.
/// Direct, Hash and Empty share this author and exact private leases. Caller
/// scheduling and wakeups remain outside this local data-dependency graph.
pub(crate) struct BulkBuildGraph(Arc<Shared>);
#[expect(
    clippy::large_enum_variant,
    reason = "One linear task moves with its claim; boxing would add a separately funded allocation per claim."
)]
pub(crate) enum Claim {
    Step(BulkBuildStep),
    Pending,
    Finished,
}

/// Retains the original capture, statistics, and layout preparations until
/// their directories are complete. The caller owns the surrounding begin
/// obligation and drives each continuation under the same Work.
pub(crate) struct BulkBuildPreparation {
    domain: BulkDomain,
    purpose: IndexPurpose,
    workers: NonZeroUsize,
    phase: CapturePreparation,
}

#[allow(
    clippy::large_enum_variant,
    reason = "Preparation owns the original funded directories inline."
)]
enum CapturePreparation {
    Assemble(BulkInputAssembly),
    Merge(CompleteInputMerge),
    Graph(GraphPreparation),
    Done,
}

impl BulkBuildPreparation {
    pub(crate) fn new(
        domain: &BulkDomain,
        captures: (Vec<SealedCapture>, ValueTypeStorageLifetime),
        purpose: IndexPurpose,
        workers: NonZeroUsize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Self> {
        let capture_work = CaptureWork {
            owner: work.owner,
            allocator: work.allocator.clone(),
            host: Arc::clone(&work.host),
            control: work.control,
        };
        let result = BulkInputAssembly::new(domain, captures, &capture_work);
        if let Err(cause) = &result {
            domain.latch(cause.clone());
        }
        Ok(Self {
            domain: domain.clone(),
            purpose,
            workers,
            phase: CapturePreparation::Assemble(result?),
        })
    }

    pub(crate) fn advance(
        &mut self,
        pages: WorkPages,
        step: &mut StepWork,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Option<BulkBuildGraph>> {
        let result = self.advance_inner(step, pages.rows(), work);
        if let Err(cause) = &result {
            self.domain.latch(cause.clone());
            self.phase = CapturePreparation::Done;
        }
        result
    }

    fn advance_inner(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Option<BulkBuildGraph>> {
        self.domain.check_failure()?;
        work.control.checkpoint(0)?;
        let capture_work = CaptureWork {
            owner: work.owner,
            allocator: work.allocator.clone(),
            host: Arc::clone(&work.host),
            control: work.control,
        };
        loop {
            match &mut self.phase {
                CapturePreparation::Assemble(assembly) => {
                    let Some(input) = assembly.advance(step, limit, &capture_work)? else {
                        return Ok(None);
                    };
                    self.phase = CapturePreparation::Merge(CompleteInputMerge::new(
                        input,
                        self.purpose,
                        &capture_work,
                    )?);
                }
                CapturePreparation::Merge(merge) => {
                    let Some(input) = merge.advance(step, limit, &capture_work)? else {
                        return Ok(None);
                    };
                    self.phase = CapturePreparation::Graph(GraphPreparation::new(
                        input,
                        self.workers,
                        work,
                    )?);
                }
                CapturePreparation::Graph(preparation) => {
                    let graph = preparation.advance(step, limit, work)?;
                    if graph.is_some() {
                        self.phase = CapturePreparation::Done;
                    }
                    return Ok(graph);
                }
                CapturePreparation::Done => return Err(invariant(ValueViolation::RowTransaction)),
            }
        }
    }
}

struct GraphPreparation {
    input: Option<CompleteInput>,
    layout: LayoutPreparation,
    shards_storage: ValueTypeStorageLifetime,
    workers: NonZeroUsize,
}

#[allow(
    clippy::large_enum_variant,
    reason = "The building and ready forms own the same original layout."
)]
enum LayoutPreparation {
    Direct {
        storage: Option<direct_int::Storage>,
        shards: Vec<ShardFacts>,
    },
    Ready(PreparedLayout),
    Done,
}

struct PreparedLayout {
    store: Option<Arc<direct_int::Storage>>,
    hash: Option<HashState>,
    phase: Phase,
    view: Option<Arc<IndexView>>,
    shards: Vec<ShardFacts>,
}

impl GraphPreparation {
    fn new(
        input: CompleteInput,
        workers: NonZeroUsize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Self> {
        let stats = input.stats();
        let domain = stats.domain();
        let decision = choose_layout(stats, Some(stats.hint()), workers, &|| {
            work.control.checkpoint(0).map_err(ExecutionFailure::from)
        })?;
        let layout = match decision.kind {
            StrategyKind::Direct(geometry) => LayoutPreparation::Direct {
                storage: Some(direct_int::Storage::prepare(
                    geometry,
                    domain.spec(),
                    stats.exact().integer_root_nullable_union(),
                    work,
                )?),
                shards: vector(work.owner, geometry.shard_count())?,
            },
            StrategyKind::Hash(layout) => LayoutPreparation::Ready(PreparedLayout {
                store: None,
                hash: Some(HashState {
                    layout,
                    routes: PageSlots::new(work.owner),
                    routed: 0,
                    expected: stats.exact().indexable_rows(),
                    input_keys: stats.hint().estimate(),
                    directory: None,
                    partitions: {
                        let mut partitions = vector(work.owner, layout.partitions())?;
                        partitions.resize_with(layout.partitions(), || None);
                        partitions
                    },
                    _storage: work.owner.storage_lifetime(),
                }),
                phase: Phase::HashRoute,
                view: None,
                shards: Vec::new(),
            }),
            StrategyKind::Empty => LayoutPreparation::Ready(PreparedLayout {
                store: None,
                hash: None,
                // No row participates, so there is no page to read.
                phase: Phase::Ready,
                view: Some(shared(
                    work.owner,
                    IndexView::empty(
                        domain.spec().clone(),
                        domain.policy().clone(),
                        stats.purpose(),
                        work.owner,
                        work.control,
                    )?,
                )?),
                shards: Vec::new(),
            }),
        };
        Ok(Self {
            input: Some(input),
            layout,
            shards_storage: work.owner.storage_lifetime(),
            workers,
        })
    }

    fn advance(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Option<BulkBuildGraph>> {
        if let LayoutPreparation::Direct { storage, shards } = &mut self.layout {
            let direct = storage.as_mut().expect("the original direct storage");
            if !direct.advance_prepare(step, limit, work)? {
                return Ok(None);
            }
            while shards.len() != direct.geometry().shard_count() {
                if step.take(limit, 1) == 0 {
                    return Ok(None);
                }
                work.control.checkpoint(0)?;
                shards.push(ShardFacts {
                    counted: None,
                    prefixed: None,
                    base: 0,
                });
            }
            let store = storage.take().expect("the original direct storage");
            self.layout = LayoutPreparation::Ready(PreparedLayout {
                store: Some(store.publish(work)?),
                hash: None,
                phase: Phase::Init,
                view: None,
                shards: std::mem::take(shards),
            });
        }
        let LayoutPreparation::Ready(layout) =
            std::mem::replace(&mut self.layout, LayoutPreparation::Done)
        else {
            return Err(invariant(ValueViolation::RowTransaction));
        };
        let (runs, stats) = self
            .input
            .take()
            .expect("the complete original input")
            .into_parts();
        let phases = shared(
            work.owner,
            PhasedRangeWork::with_retention(
                invariant(ValueViolation::RowTransaction),
                arithmetic(),
                work.owner.storage_lifetime(),
            ),
        )?;
        begin_phase(&phases, layout.phase, layout.shards.len())?;

        let shared = shared(
            work.owner,
            Shared {
                domain: stats.domain().clone(),
                runs,
                store: layout.store,
                purpose: stats.purpose(),
                workers: self.workers.get(),
                phases,
                state: Mutex::new(State {
                    phase: layout.phase,
                    pages: PagePosition::default(),
                    exhausted: false,
                    shards: layout.shards,
                    nonnull_classes: 0,
                    pairs: PageSlots::new(work.owner),
                    hash: layout.hash,
                    assignments: BulkAssignments::none(),
                    view: layout.view,
                }),
                _shards_storage: self.shards_storage.clone(),
                _storage: work.owner.storage_lifetime(),
            },
        )?;
        shared.check(work)?;
        Ok(Some(BulkBuildGraph(shared)))
    }
}

impl BulkBuildGraph {
    /// The scheduling owner preserves its original control/allocation cause
    /// before dropping retained cursors. No abandoned lease may replace it.
    pub(crate) fn fail(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let cause = self.0.phases.latch(cause);
        self.0.domain.latch(cause.clone());
        self.0.domain.check_failure().err().unwrap_or(cause)
    }

    /// Synchronous constructor for non-driver fixtures.
    #[cfg(test)]
    pub(crate) fn begin(
        input: CompleteInput,
        workers: NonZeroUsize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<Self> {
        let domain = input.stats().domain().clone();
        let result = (|| {
            GraphPreparation::new(input, workers, work)?
                .advance(&mut StepWork::default(), usize::MAX, work)
                .map(|graph| graph.expect("the synchronous constructor has a full page"))
        })();
        if let Err(cause) = &result {
            domain.latch(cause.clone());
        }
        result
    }

    #[cfg(test)]
    pub(super) fn phase(&self) -> ExecutionResult<Phase> {
        self.0.domain.check_failure()?;
        Ok(self.0.state()?.phase)
    }

    /// Claims under fresh steps of 256 rows, so a larger page is read in parts.
    #[cfg(test)]
    pub(crate) fn claim(&self, work: &DirectWork<'_>) -> ExecutionResult<Claim> {
        self.claim_rows(256, work)
    }

    #[cfg(test)]
    pub(crate) fn claim_rows(&self, rows: usize, work: &DirectWork<'_>) -> ExecutionResult<Claim> {
        loop {
            // Empty pages can use up a small step without yielding any work.
            let claim = self.claim_inner(work, Default::default(), &mut StepWork::default(), rows);
            if let Some(claim) = self.0.latch(claim)? {
                return Ok(claim);
            }
        }
    }

    /// `None` leaves the next work to a step with more allowance. `Pending` is
    /// reserved for a real dependency on work that is already claimed.
    pub(crate) fn claim_with_delivery(
        &self,
        work: &DirectWork<'_>,
        publication: PublicationMemory<'_>,
        pages: WorkPages,
        step: &mut StepWork,
    ) -> ExecutionResult<Option<Claim>> {
        self.0
            .latch(self.claim_inner(work, publication, step, pages.rows()))
    }

    fn claim_inner(
        &self,
        work: &DirectWork<'_>,
        publication: PublicationMemory<'_>,
        step: &mut StepWork,
        limit: usize,
    ) -> ExecutionResult<Option<Claim>> {
        self.0.check(work)?;
        let (lease, seed) = {
            let mut state = self.0.state()?;
            loop {
                if step.remaining(limit) == 0 {
                    return Ok(None);
                }
                self.cross_barrier(&mut state, work)?;
                if matches!(state.phase, Phase::Ready | Phase::Published) {
                    return Ok(Some(Claim::Finished));
                }
                if self.0.phases.inflight()? == self.0.workers || state.exhausted {
                    return Ok(Some(Claim::Pending));
                }
                let mut claimed = None;
                let seed = match state.phase {
                    Phase::HashRoute | Phase::Mark | Phase::Assign => {
                        let pages = match state.claim_pages(
                            &self.0.runs,
                            step,
                            limit,
                            work,
                            publication,
                        )? {
                            PageClaim::Claimed(pages) => pages,
                            PageClaim::Depleted => return Ok(None),
                            PageClaim::Exhausted => {
                                state.exhausted = true;
                                continue;
                            }
                        };
                        match state.phase {
                            Phase::HashRoute => Seed::Route(pages, state.hash()?.layout),
                            Phase::Mark => Seed::Mark(pages),
                            _ => Seed::Assign(pages),
                        }
                    }
                    Phase::HashBuild => {
                        let Some(token) = self.0.phases.claim()? else {
                            state.exhausted = true;
                            continue;
                        };
                        let partition = token.range().start;
                        claimed = Some(token);
                        let hash = state.hash()?;
                        Seed::Build {
                            partition,
                            routes: hash
                                .directory
                                .clone()
                                .ok_or_else(|| invariant(ValueViolation::RowTransaction))?,
                            input_keys: hash.input_keys,
                        }
                    }
                    Phase::Init | Phase::Count | Phase::Prefix | Phase::Fill => {
                        let Some(token) = self.0.phases.claim()? else {
                            state.exhausted = true;
                            continue;
                        };
                        let shard = token.range().start;
                        claimed = Some(token);
                        match state.phase {
                            Phase::Init => Seed::Init(shard),
                            Phase::Count => Seed::Count(shard),
                            Phase::Prefix => {
                                let facts = &mut state.shards[shard];
                                Seed::Prefix(
                                    facts
                                        .counted
                                        .take()
                                        .ok_or_else(|| invariant(ValueViolation::RowTransaction))?,
                                    facts.base,
                                )
                            }
                            Phase::Fill => Seed::Fill(
                                state.shards[shard]
                                    .prefixed
                                    .take()
                                    .ok_or_else(|| invariant(ValueViolation::RowTransaction))?,
                            ),
                            _ => unreachable!(),
                        }
                    }
                    Phase::Null => {
                        let Some(token) = self.0.phases.claim()? else {
                            state.exhausted = true;
                            continue;
                        };
                        claimed = Some(token);
                        state.exhausted = true;
                        Seed::Null(state.nonnull_classes)
                    }
                    Phase::Ready | Phase::Published => unreachable!(),
                };
                let token = match claimed {
                    Some(token) => token,
                    None => self.0.phases.claim_one()?,
                };
                let ordinal = token.ordinal();
                break (
                    BulkStepObligation {
                        shared: Arc::clone(&self.0),
                        phase: state.phase,
                        ordinal,
                        token,
                    },
                    seed,
                );
            }
        };
        // Allocation, source access and actual cursor work run outside the
        // metadata mutex. A failed constructor drops its still-open lease.
        let body: ExecutionResult<_> = (|| {
            Ok(match seed {
                Seed::Route(pages, layout) => Body::Route(pages, layout),
                Seed::Build {
                    partition,
                    routes,
                    input_keys,
                } => Body::Build(PartitionBuildCursor::new(
                    partition,
                    routes,
                    self.0.runs.clone(),
                    self.0.domain.spec(),
                    self.0.domain.policy(),
                    self.0.purpose,
                    input_keys,
                    work,
                )?),
                Seed::Init(shard) => Body::Init(direct_int::InitCursor::new(
                    Arc::clone(self.0.direct()?),
                    shard,
                    work,
                )?),
                Seed::Mark(pages) => Body::Mark(pages),
                Seed::Count(shard) => Body::Count(direct_int::CountCursor::new(
                    Arc::clone(self.0.direct()?),
                    shard,
                    work,
                )?),
                Seed::Prefix(counted, base) => {
                    Body::Prefix(direct_int::PrefixCursor::new(counted, base)?)
                }
                Seed::Fill(prefixed) => Body::Fill(direct_int::FillCursor::new(prefixed, work)?),
                Seed::Null(count) => Body::Null(count),
                Seed::Assign(pages) => Body::Assign(pages),
            })
        })();
        let body = match body {
            Ok(body) => body,
            Err(cause) => {
                // Preserve the actual refusal before the unfinished lease's
                // Drop records abandonment of this exact task.
                self.0.phases.latch(cause.clone());
                self.0.domain.latch(cause.clone());
                return Err(cause);
            }
        };
        Ok(Some(Claim::Step(BulkBuildStep {
            body: Some(body),
            output: None,
            obligation: Some(lease),
        })))
    }

    /// Taking a completion is exact once even when a caller repeats its
    /// `complete` invocation. Output and lease are not separately constructible.
    #[cfg(test)]
    pub(crate) fn complete(
        &self,
        completion: &mut Completion,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<()> {
        self.complete_with_publication(completion, work, Default::default())
    }
    pub(crate) fn complete_with_publication(
        &self,
        completion: &mut Completion,
        work: &DirectWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<()> {
        self.0
            .latch(self.complete_inner(completion, work, publication))
    }
    fn complete_inner(
        &self,
        completion: &mut Completion,
        work: &DirectWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<()> {
        self.0.check(work)?;
        let (output, mut lease) = completion
            .value
            .take()
            .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
        let result = (|| {
            if !Arc::ptr_eq(&self.0, &lease.shared) {
                return Err(invariant(ValueViolation::RowTransaction));
            }
            let mut state = self.0.state()?;
            if lease.phase != state.phase || lease.token.is_settled() {
                return Err(invariant(ValueViolation::RowTransaction));
            }
            self.0.phases.validate(&lease.token)?;
            match (state.phase, output) {
                (Phase::HashRoute, Output::Routed { first, pages }) => {
                    let hash = state.hash()?;
                    publication.check()?;
                    for page in &pages {
                        hash.routed += page.rows().len();
                    }
                    hash.routes.install(first, pages)?;
                }
                (Phase::HashBuild, Output::Built(built)) => {
                    let slot = state
                        .hash()?
                        .partitions
                        .get_mut(built.partition)
                        .filter(|slot| slot.is_none())
                        .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
                    publication.check()?;
                    *slot = Some(built);
                }
                (Phase::Init | Phase::Mark | Phase::Fill | Phase::Null, Output::Unit) => {
                    publication.check()?;
                }
                (Phase::Count, Output::Counted(counted)) => {
                    let shard = counted.shard();
                    let facts = state
                        .shards
                        .get_mut(shard)
                        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
                    if facts.counted.is_some() {
                        return Err(invariant(ValueViolation::RowTransaction));
                    }
                    publication.check()?;
                    facts.counted = Some(counted);
                }
                (Phase::Prefix, Output::Prefixed { shard, prefix }) => {
                    let facts = state
                        .shards
                        .get_mut(shard)
                        .ok_or_else(|| invariant(ValueViolation::Bounds))?;
                    if facts.prefixed.is_some() {
                        return Err(invariant(ValueViolation::RowTransaction));
                    }
                    publication.check()?;
                    facts.prefixed = Some(prefix);
                }
                (Phase::Assign, Output::Assigned { first, pages }) => {
                    publication.check()?;
                    state.pairs.install(first, pages)?;
                }
                _ => return Err(invariant(ValueViolation::RowTransaction)),
            }
            self.0.phases.complete(&mut lease.token)?;
            self.cross_barrier(&mut state, work)
        })();
        // In particular, drop any unconsumed cursor/output before the failed
        // token publishes its abandonment fact; never refund an active worker.
        if let Err(cause) = &result {
            lease.shared.phases.latch(cause.clone());
            lease.shared.domain.latch(cause.clone());
        }
        result
    }

    fn cross_barrier(&self, state: &mut State, work: &DirectWork<'_>) -> ExecutionResult<()> {
        if !state.exhausted || self.0.phases.inflight()? != 0 {
            return Ok(());
        }
        if matches!(state.phase, Phase::HashRoute | Phase::Mark | Phase::Assign) {
            self.0.phases.seal()?;
        }
        if !self.0.phases.barrier()? {
            return Err(invariant(ValueViolation::RowTransaction));
        }
        self.0.check(work)?;
        let next = match state.phase {
            Phase::HashRoute => {
                let hash = state.hash()?;
                if hash.routed != hash.expected {
                    return Err(invariant(ValueViolation::Bounds));
                }
                let routes = std::mem::replace(&mut hash.routes, PageSlots::new(work.owner));
                hash.directory = Some(shared(
                    work.owner,
                    RouteDirectory::new(hash.layout, routes),
                )?);
                Phase::HashBuild
            }
            Phase::HashBuild => {
                let (view, assignments) = self.join_partitions(state.hash()?, work)?;
                state.view = Some(shared(work.owner, view)?);
                state.assignments = assignments;
                Phase::Ready
            }
            Phase::Init => Phase::Mark,
            Phase::Mark if self.0.purpose == IndexPurpose::PresenceOnly => Phase::Ready,
            Phase::Mark => Phase::Count,
            Phase::Count => {
                // Only W small totals here; each worker prefixes its own word
                // counts later. There is no coordinator scan of bitmap/slots.
                let mut base = 0usize;
                for (index, facts) in state.shards.iter_mut().enumerate() {
                    work.control.checkpoint(0)?;
                    let counted = facts
                        .counted
                        .as_ref()
                        .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
                    if counted.shard() != index {
                        return Err(invariant(ValueViolation::RowTransaction));
                    }
                    facts.base = base;
                    base = base.checked_add(counted.total()).ok_or_else(arithmetic)?;
                }
                state.nonnull_classes = base;
                Phase::Prefix
            }
            Phase::Prefix => Phase::Fill,
            Phase::Fill => Phase::Null,
            Phase::Null => Phase::Assign,
            Phase::Assign => {
                state.assignments = BulkAssignments::direct(std::mem::replace(
                    &mut state.pairs,
                    PageSlots::new(work.owner),
                ));
                Phase::Ready
            }
            Phase::Ready | Phase::Published => return Ok(()),
        };
        if next == Phase::Ready && state.view.is_none() {
            state.view = Some(shared(
                work.owner,
                IndexView::direct(Arc::clone(self.0.direct()?), work.owner, work.control)?,
            )?);
        }
        state.phase = next;
        state.pages = PagePosition::default();
        state.exhausted = false;
        let tasks = match &state.hash {
            Some(hash) => hash.partitions.len(),
            None => state.shards.len(),
        };
        begin_phase(&self.0.phases, next, tasks)?;
        Ok(())
    }

    /// Every partition is built. Keys keep the partition that routed them.
    fn join_partitions(
        &self,
        hash: &mut HashState,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<(IndexView, BulkAssignments)> {
        let keyed = self.0.purpose == IndexPurpose::KeyIds;
        let mut indexes = vector(work.owner, hash.partitions.len())?;
        let mut ids = vector(work.owner, if keyed { hash.partitions.len() } else { 0 })?;
        for partition in &mut hash.partitions {
            let built = partition
                .take()
                .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
            indexes.push(built.index);
            ids.extend(built.ids);
        }
        let view = IndexView::hash(
            indexes,
            self.0.domain.spec().clone(),
            self.0.domain.policy().clone(),
            hash.layout,
            self.0.purpose,
            work.owner,
            work.control,
        )?;
        let routes = hash
            .directory
            .take()
            .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
        let assignments = if keyed {
            BulkAssignments::hash(routes, ids, work.owner.storage_lifetime())
        } else {
            BulkAssignments::none()
        };
        Ok((view, assignments))
    }

    pub(crate) fn take_ready(&self, work: &DirectWork<'_>) -> ExecutionResult<Option<BulkReady>> {
        self.0.latch((|| {
            self.0.check(work)?;
            let mut state = self.0.state()?;
            self.cross_barrier(&mut state, work)?;
            if state.phase != Phase::Ready {
                return Ok(None);
            }
            self.0.check(work)?;
            state.phase = Phase::Published;
            Ok(Some(BulkReady {
                assignments: std::mem::replace(&mut state.assignments, BulkAssignments::none()),
                view: state
                    .view
                    .take()
                    .ok_or_else(|| invariant(ValueViolation::RowTransaction))?,
                #[cfg(test)]
                direct: self.0.store.clone(),
            }))
        })())
    }
}

enum Seed {
    Route(ClaimedPages, HashLayout),
    Build {
        partition: usize,
        routes: Arc<RouteDirectory>,
        input_keys: u64,
    },
    Init(usize),
    Mark(ClaimedPages),
    Count(usize),
    Prefix(direct_int::CountedShard, usize),
    Fill(direct_int::PrefixedShard),
    Null(usize),
    Assign(ClaimedPages),
}
struct BulkStepObligation {
    shared: Arc<Shared>,
    phase: Phase,
    ordinal: usize,
    token: RangeObligation<ExecutionFailure, ValueTypeStorageLifetime>,
}
impl Drop for BulkStepObligation {
    fn drop(&mut self) {
        if !self.token.is_settled() {
            self.shared
                .domain
                .latch(invariant(ValueViolation::RowTransaction));
        }
    }
}
#[expect(
    clippy::large_enum_variant,
    reason = "The task keeps its original cursor and resource holders inline across bounded advances."
)]
enum Body {
    Route(ClaimedPages, HashLayout),
    Build(PartitionBuildCursor),
    Init(direct_int::InitCursor),
    Mark(ClaimedPages),
    Count(direct_int::CountCursor),
    Prefix(direct_int::PrefixCursor),
    Fill(direct_int::FillCursor),
    Null(usize),
    Assign(ClaimedPages),
}
#[expect(
    clippy::large_enum_variant,
    reason = "Completion moves its existing owned payload once without allocating another carrier."
)]
enum Output {
    Routed {
        first: usize,
        pages: Vec<PageRoute>,
    },
    Built(BuiltPartition),
    Unit,
    Counted(direct_int::CountedShard),
    Prefixed {
        shard: usize,
        prefix: direct_int::PrefixedShard,
    },
    Assigned {
        first: usize,
        pages: Vec<DirectPairs>,
    },
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StepAdvance {
    Done,
    Progressed,
    /// The growth gate holds the memory wait of the retained operation.
    Waiting,
}
impl StepAdvance {
    #[cfg(test)]
    pub(crate) fn is_done(self) -> bool {
        self == Self::Done
    }
}

pub(crate) struct BulkBuildStep {
    body: Option<Body>,
    output: Option<Output>,
    // Actual cursor/output fields drop before an abandoned lease.
    obligation: Option<BulkStepObligation>,
}
pub(crate) struct Completion {
    value: Option<(Output, BulkStepObligation)>,
}
impl BulkBuildStep {
    #[cfg(test)]
    pub(crate) fn phase_name_for_test(&self) -> String {
        format!("{:?}", self.phase())
    }
    #[cfg(test)]
    pub(super) fn phase(&self) -> Phase {
        self.obligation.as_ref().expect("unconsumed task").phase
    }
    /// Advances under a fresh step of `rows` rows.
    #[cfg(test)]
    pub(crate) fn advance(
        &mut self,
        rows: usize,
        work: &DirectWork<'_>,
    ) -> ExecutionResult<StepAdvance> {
        self.advance_with_growth(
            &mut StepWork::default(),
            rows,
            work,
            &mut Default::default(),
        )
    }

    pub(crate) fn advance_with_growth(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<StepAdvance> {
        let origin = Arc::clone(&self.obligation.as_ref().expect("unconsumed task").shared);
        let result = self.advance_inner(step, limit, work, gate);
        if let Err(cause) = &result {
            self.body.take();
            self.output.take();
            origin.phases.latch(cause.clone());
            origin.domain.latch(cause.clone());
        }
        result
    }

    fn advance_inner(
        &mut self,
        step: &mut StepWork,
        limit: usize,
        work: &DirectWork<'_>,
        gate: &mut GrowthGate<'_>,
    ) -> ExecutionResult<StepAdvance> {
        let lease = self.obligation.as_ref().expect("unconsumed task");
        let shared = &lease.shared;
        shared.check(work)?;
        let body = self
            .body
            .as_mut()
            .ok_or_else(|| invariant(ValueViolation::RowTransaction))?;
        // Claimed pages are already paid for. The other cursors take what is
        // left of this step.
        let quota = step.remaining(limit);
        let advanced = match body {
            Body::Route(..) | Body::Mark(_) | Body::Assign(_) => StepAdvance::Done,
            Body::Build(cursor) => cursor.advance(step, limit, work, gate)?,
            _ if quota == 0 => StepAdvance::Progressed,
            body => {
                let done = match body {
                    Body::Init(c) => c.advance(quota, work)?,
                    Body::Count(c) => c.advance(quota, work)?,
                    Body::Prefix(c) => c.advance(quota, work)?,
                    Body::Fill(c) => c.advance(quota, work)?,
                    Body::Null(classes) => {
                        shared.direct()?.finish_null(*classes, work)?;
                        true
                    }
                    _ => unreachable!("matched above"),
                };
                step.take(limit, quota);
                if done {
                    StepAdvance::Done
                } else {
                    StepAdvance::Progressed
                }
            }
        };
        if advanced != StepAdvance::Done {
            return Ok(advanced);
        }
        let output = match self.body.take().expect("advanced body") {
            Body::Route(claimed, layout) => {
                let first = claimed.first;
                let mut pages = vector(work.owner, claimed.count)?;
                claimed.for_each(&shared.runs, |page, range| {
                    pages.push(PageRoute::new(
                        page.id(),
                        page.hashes(),
                        range,
                        layout,
                        work.owner,
                        work.control,
                    )?);
                    Ok(())
                })?;
                Output::Routed { first, pages }
            }
            Body::Mark(claimed) => {
                let store = shared.direct()?;
                claimed.for_each(&shared.runs, |page, range| {
                    let rows = range.len();
                    direct_int::MarkCursor::new(Arc::clone(store), page.input(), range)?
                        .advance(rows, work)
                        .map(drop)
                })?;
                Output::Unit
            }
            Body::Assign(claimed) => {
                let store = shared.direct()?;
                let first = claimed.first;
                let mut pages = vector(work.owner, claimed.count)?;
                claimed.for_each(&shared.runs, |page, range| {
                    pages.push(DirectPairs::read(store, page, range, work)?);
                    Ok(())
                })?;
                Output::Assigned { first, pages }
            }
            Body::Build(cursor) => Output::Built(cursor.finish()?),
            Body::Count(c) => Output::Counted(c.finish()?),
            // Claim order is the exact shard ordinal in these phases.
            Body::Prefix(c) => Output::Prefixed {
                shard: lease.ordinal,
                prefix: c.finish()?,
            },
            Body::Init(_) | Body::Fill(_) | Body::Null(_) => Output::Unit,
        };
        shared.check(work)?;
        self.output = Some(output);
        Ok(StepAdvance::Done)
    }
    pub(crate) fn finish(mut self) -> ExecutionResult<Completion> {
        let lease = self.obligation.as_ref().expect("unconsumed task");
        lease.shared.domain.check_failure()?;
        let Some(output) = self.output.take() else {
            let cause = invariant(ValueViolation::RowTransaction);
            lease.shared.phases.latch(cause.clone());
            lease.shared.domain.latch(cause.clone());
            return Err(cause);
        };
        Ok(Completion {
            value: Some((output, self.obligation.take().expect("unconsumed task"))),
        })
    }
}

/// Only the all-task barrier constructs this readonly holder. It cannot expose
/// mark/intern or be manufactured from one successful low-level cursor.
pub(crate) struct BulkReady {
    assignments: BulkAssignments,
    view: Arc<IndexView>,
    #[cfg(test)]
    direct: Option<Arc<direct_int::Storage>>,
}
impl BulkReady {
    pub(crate) fn into_parts(self) -> (Arc<IndexView>, BulkAssignments) {
        (self.view, self.assignments)
    }
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Frozen Ready metadata accessor; the current join consumes into_parts."
        )
    )]
    pub(crate) fn spec(&self) -> &super::KeySpec {
        self.view.spec()
    }
    #[expect(
        dead_code,
        reason = "Frozen Ready purpose/presence query API; current join queries the retained IndexView."
    )]
    pub(crate) fn purpose(&self) -> IndexPurpose {
        self.view.purpose()
    }
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Frozen Ready query/typed-output/assignment handoff; current join consumes into_parts."
        )
    )]
    pub(crate) fn probe(
        &self,
        input: &PreparedKeyBatch<'_>,
        saved: Option<&super::LocalHashBatch>,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<super::bulk_read::BulkProbeBatch> {
        self.view.probe(input, saved, owner, control)
    }
    #[expect(
        dead_code,
        reason = "Frozen Ready purpose/presence query API; current join queries the retained IndexView."
    )]
    pub(crate) fn contains(
        &self,
        input: &PreparedKeyBatch<'_>,
        saved: Option<&super::LocalHashBatch>,
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<super::bulk_read::BulkPresenceBatch> {
        self.view.contains(input, saved, owner, control)
    }

    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Frozen Ready query/typed-output/assignment handoff; current join consumes into_parts."
        )
    )]
    pub(super) fn view(&self) -> &IndexView {
        &self.view
    }
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Frozen Ready query/typed-output/assignment handoff; current join consumes into_parts."
        )
    )]
    pub(crate) fn read_keys(
        &self,
        keys: &[BulkKey],
        owner: &dyn InputConstructionOwner,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<super::OwnedKeyReadBatch<'_>> {
        self.view.read_keys(keys, owner, control)
    }
    #[cfg_attr(
        not(test),
        expect(
            dead_code,
            reason = "Frozen Ready query/typed-output/assignment handoff; current join consumes into_parts."
        )
    )]
    pub(crate) fn export_keys(
        &self,
        keys: &[BulkKey],
        targets: &[FunctionValueType],
        owner: &dyn InputConstructionOwner,
        host: Arc<dyn AggregateStateAllocator>,
        control: &dyn KernelEvaluationControl,
    ) -> ExecutionResult<super::ExportedKeys> {
        self.view.export_keys(keys, targets, owner, host, control)
    }
    #[cfg(test)]
    fn contains_integer(&self, value: Option<i64>) -> ExecutionResult<bool> {
        self.direct
            .as_ref()
            .ok_or_else(|| invariant(ValueViolation::Layout))?
            .contains_value_after_mark(value)
    }
    #[cfg(test)]
    fn lookup_integer(&self, value: Option<i64>) -> ExecutionResult<super::KeyMatch> {
        self.direct
            .as_ref()
            .ok_or_else(|| invariant(ValueViolation::Layout))?
            .lookup_value_after_fill(value)
    }
    #[cfg(test)]
    pub(crate) fn assignments(&self) -> &BulkAssignments {
        &self.assignments
    }
}
fn arithmetic() -> ExecutionFailure {
    ConstructionFailure::from(
        novarocks_scalar_types::owned_resources::layout::LayoutResourceError::Arithmetic,
    )
    .into()
}

#[cfg(test)]
mod tests;

// The neutral author owns every linear barrier and all specialized leases.
// Only K enumerates source pages.
fn begin_phase(
    phases: &PhasedRangeWork<ExecutionFailure, ValueTypeStorageLifetime>,
    phase: Phase,
    tasks: usize,
) -> ExecutionResult<()> {
    match phase {
        Phase::HashBuild | Phase::Init | Phase::Count | Phase::Prefix | Phase::Fill => {
            phases.begin(tasks, NonZeroUsize::new(1).unwrap())
        }
        Phase::Null => phases.begin(1, NonZeroUsize::new(1).unwrap()),
        Phase::Ready | Phase::Published => Ok(()),
        _ => phases.begin_open(),
    }
}
