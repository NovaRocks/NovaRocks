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

//! Concrete E/F join build ownership. E hands sealed receipts to the original
//! collection; F advances the real K/CSR/bitmap phases before data publication.

use super::{
    build_collection::{BeginObligation, BeginStart, BuildCollection},
    build_pages::{
        BuildInputReceipt, BuildRows, BuildRowsPreparation, CapturesForGraphs, ProjectionKind,
    },
    build_projection::{
        IndexedBuild, ProjectionBuild, ProjectionPreparation, ProjectionStep, ProjectionWorker,
        ProjectionWorkers,
    },
    build_state::{NaaValueMode, ProjectionDomains, build_contract},
    join_completion::{
        JoinCompletion, JoinParticipants, PublishResult, RemainingDemand, funded_shared,
        new_join_completion,
    },
};
#[cfg(test)]
use crate::exec::pipeline::driver_step::DriverTurn;
use crate::{
    exec::{
        hash_table::key_index::{BulkWork, IndexPurpose},
        operators::local_exchange::LocalExchange,
        pipeline::driver_step::{PublicationMemory, StepWork, WorkPages},
        shared_stage::key_bitmap::{
            BitmapFreeze, BitmapInitClaim, InitObligation, InitProgress, KeyBitmap, KeyBitmapInit,
            KeyBitmapPreparation,
        },
    },
    runtime::{
        observable::Observable,
        query_memory::QueryMemoryBinding,
        task::{ExecutionFailure, ExecutionResult},
        tracked_state_allocator::TrackedStateAllocator,
    },
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex, OnceLock},
};

pub(crate) enum BuildLookup {
    PayloadOnly,
    Ordinary(Arc<IndexedBuild>),
    Naa {
        value_mode: NaaValueMode,
        group: Option<Arc<IndexedBuild>>,
        full: Arc<IndexedBuild>,
    },
}
/// Data-only artifact: no plan, factory, driver, finalizer or completion owner.
pub(crate) struct FinalizedBuild {
    pub(crate) rows: Arc<BuildRows>,
    pub(crate) lookup: BuildLookup,
    pub(crate) matches: Option<Arc<KeyBitmap>>,
    _storage: ValueTypeStorageLifetime,
    _memory: Option<novarocks_memory::MemoryTrackingContext>,
}
pub(crate) struct FinalizeOptions {
    pub(crate) participants: JoinParticipants,
    pub(crate) handoff: Option<Arc<LocalExchange>>,
    /// Existing K live-sketch preference. It changes partial aggregation,
    /// never input admissibility or the original driver's CPU allowance.
    pub(crate) live_slots: NonZeroUsize,
    pub(crate) match_bits: bool,
}
struct ProjectionSlot {
    build: Arc<ProjectionBuild>,
    ready: OnceLock<Arc<IndexedBuild>>,
}
impl ProjectionSlot {
    fn new(build: Arc<ProjectionBuild>) -> Self {
        Self {
            build,
            ready: OnceLock::new(),
        }
    }
    fn seal(&self, work: &BulkWork<'_>) -> ExecutionResult<bool> {
        if let Some(data) = self.build.take_ready()? {
            let data = funded_shared(work.owner, data)?;
            self.ready
                .set(data)
                .map_err(|_| build_contract("join projection data was installed twice"))?;
            return Ok(true);
        }
        Ok(false)
    }
}
enum Projections {
    PayloadOnly,
    Ordinary(ProjectionSlot),
    Naa {
        value_mode: NaaValueMode,
        group: Option<ProjectionSlot>,
        full: ProjectionSlot,
    },
}
impl Projections {
    fn slot(&self, lane: usize) -> Option<&ProjectionSlot> {
        match (self, lane) {
            (Self::Ordinary(slot), 0) | (Self::Naa { full: slot, .. }, 0) => Some(slot),
            (Self::Naa { group, .. }, 1) => group.as_ref(),
            _ => None,
        }
    }
    fn ready(&self) -> Option<BuildLookup> {
        match self {
            Self::PayloadOnly => Some(BuildLookup::PayloadOnly),
            Self::Ordinary(slot) => Some(BuildLookup::Ordinary(Arc::clone(slot.ready.get()?))),
            Self::Naa {
                value_mode,
                group,
                full,
            } => {
                let group = match group {
                    Some(slot) => Some(Arc::clone(slot.ready.get()?)),
                    None => None,
                };
                Some(BuildLookup::Naa {
                    value_mode: *value_mode,
                    group,
                    full: Arc::clone(full.ready.get()?),
                })
            }
        }
    }
}
struct ActiveBuild {
    rows: Arc<BuildRows>,
    projections: Projections,
    bitmap: Option<Arc<KeyBitmapInit>>,
    ready_bitmap: OnceLock<Arc<KeyBitmap>>,
    _storage: ValueTypeStorageLifetime,
}
impl ActiveBuild {
    fn retire(&self) -> ExecutionResult<()> {
        for lane in 0..2 {
            if let Some(slot) = self.projections.slot(lane) {
                slot.build.retire()?;
            }
        }
        if let Some(bitmap) = &self.bitmap {
            bitmap.retire()?;
        }
        Ok(())
    }
    fn fail(&self, cause: &ExecutionFailure) {
        for lane in 0..2 {
            if let Some(slot) = self.projections.slot(lane) {
                slot.build.fail(cause.clone());
            }
        }
        if let Some(bitmap) = &self.bitmap {
            bitmap.fail(cause.clone());
        }
    }
}
struct PendingProjection {
    preparation: ProjectionPreparation,
    slot: Option<ProjectionSlot>,
}

impl PendingProjection {
    fn advance(
        &mut self,
        rows: &Arc<BuildRows>,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<bool> {
        if self.slot.is_none() {
            self.slot = self
                .preparation
                .advance(
                    rows,
                    ProjectionWorkers {
                        positions: frame.completion.participants().finalizers,
                        live_slots: frame.live_slots,
                        changed: frame.completion.observable(),
                    },
                    pages,
                    step,
                    work,
                )?
                .map(ProjectionSlot::new);
        }
        Ok(self.slot.is_some())
    }

    fn finish(self) -> ExecutionResult<ProjectionSlot> {
        self.slot
            .ok_or_else(|| build_contract("join projection preparation did not finish"))
    }

    fn retire(&self) -> ExecutionResult<()> {
        if let Some(slot) = &self.slot {
            slot.build.retire()?;
        }
        Ok(())
    }
}

struct BuildPreparation {
    rows: Arc<BuildRows>,
    main: Option<PendingProjection>,
    group: Option<PendingProjection>,
    value_mode: Option<NaaValueMode>,
    bitmap: Option<KeyBitmapPreparation>,
    growth: Option<crate::exec::pipeline::driver_step::PendingGrowth>,
}

impl BuildPreparation {
    fn new(
        frame: &JoinBuildFrame,
        rows: Arc<BuildRows>,
        captures: CapturesForGraphs,
    ) -> ExecutionResult<Self> {
        let make = |capture, domain, purpose, projection| PendingProjection {
            preparation: ProjectionPreparation::new(capture, domain, purpose, projection),
            slot: None,
        };
        let (main, group, value_mode) = match (&frame.domains, captures) {
            (ProjectionDomains::PayloadOnly, CapturesForGraphs::PayloadOnly) => (None, None, None),
            (
                ProjectionDomains::Ordinary {
                    keys: domain,
                    purpose,
                },
                CapturesForGraphs::Ordinary { keys },
            ) => (
                Some(make(keys, domain, *purpose, ProjectionKind::Ordinary)),
                None,
                None,
            ),
            (
                ProjectionDomains::Naa {
                    value_mode,
                    group: group_domain,
                    full: full_domain,
                    full_purpose,
                    ..
                },
                CapturesForGraphs::Naa { group, full },
            ) => {
                let group = match (group, group_domain) {
                    (Some(capture), Some(domain)) => Some(make(
                        capture,
                        domain,
                        IndexPurpose::KeyIds,
                        ProjectionKind::Group,
                    )),
                    (None, None) => None,
                    _ => {
                        return Err(build_contract(
                            "join scope capture differs from its frozen domain",
                        ));
                    }
                };
                (
                    Some(make(full, full_domain, *full_purpose, ProjectionKind::Full)),
                    group,
                    Some(*value_mode),
                )
            }
            _ => {
                return Err(build_contract(
                    "join capture kind differs from its frozen domains",
                ));
            }
        };
        Ok(Self {
            rows,
            main,
            group,
            value_mode,
            bitmap: None,
            growth: None,
        })
    }

    fn advance(
        &mut self,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<bool> {
        for slot in [&mut self.group, &mut self.main].into_iter().flatten() {
            if !slot.advance(&self.rows, frame, pages, step, work)? {
                return Ok(false);
            }
        }
        if frame.match_bits {
            if self.bitmap.is_none() {
                self.bitmap = Some(KeyBitmapPreparation::new(
                    self.rows.len(),
                    frame.completion.participants().finalizers,
                    work.owner,
                    work.control,
                )?);
            }
            let bitmap = self
                .bitmap
                .as_mut()
                .expect("original join bitmap preparation");
            if self.growth.is_none() {
                if !bitmap.advance(step, pages.rows(), work.control)? {
                    return Ok(false);
                }
                if let Some(context) = gate.context {
                    self.growth = Some(crate::exec::pipeline::driver_step::PendingGrowth::post(
                        context,
                        bitmap.backing_bytes()?,
                    )?);
                }
            }
            if let Some(growth) = &mut self.growth
                && gate.check(growth)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn finish(
        self,
        frame: &JoinBuildFrame,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<ActiveBuild>> {
        let projections = match (self.main, self.value_mode) {
            (None, None) => Projections::PayloadOnly,
            (Some(main), None) => Projections::Ordinary(main.finish()?),
            (Some(full), Some(value_mode)) => Projections::Naa {
                value_mode,
                group: self.group.map(PendingProjection::finish).transpose()?,
                full: full.finish()?,
            },
            (None, Some(_)) => {
                return Err(build_contract(
                    "join NAA preparation lost its full projection",
                ));
            }
        };
        let bitmap = self
            .bitmap
            .map(|bitmap| {
                let allocate = || {
                    bitmap.finish(
                        frame.completion.observable(),
                        work.owner,
                        work.control,
                        build_contract,
                    )
                };
                match self.growth {
                    Some(growth) => growth.finish(allocate),
                    None => allocate(),
                }
            })
            .transpose()?;
        funded_shared(
            work.owner,
            ActiveBuild {
                rows: self.rows,
                projections,
                bitmap,
                ready_bitmap: OnceLock::new(),
                _storage: work.owner.storage_lifetime(),
            },
        )
    }

    fn retire(&self) -> ExecutionResult<()> {
        for slot in [&self.group, &self.main].into_iter().flatten() {
            slot.retire()?;
        }
        Ok(())
    }
}

struct JoinBuildPreparation {
    rows: Option<BuildRowsPreparation>,
    build: Option<BuildPreparation>,
    obligation: BeginObligation<BuildInputReceipt, FinalizedBuild>,
}

impl JoinBuildPreparation {
    fn advance(
        &mut self,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<Option<Arc<ActiveBuild>>> {
        if let Some(rows) = self.rows.as_mut() {
            if !rows.advance(
                &frame.domains,
                || self.obligation.take_input(),
                pages.rows(),
                step,
                work,
            )? {
                return Ok(None);
            }
            let (rows, captures) = self
                .rows
                .take()
                .expect("prepared join rows")
                .finish(&frame.domains, work)?;
            self.build = Some(BuildPreparation::new(frame, rows, captures)?);
        }
        let build = self
            .build
            .as_mut()
            .ok_or_else(|| build_contract("join preparation lost its build graph"))?;
        if !build.advance(frame, pages, step, work, gate)? {
            return Ok(None);
        }
        self.build
            .take()
            .expect("prepared join graph")
            .finish(frame, work)
            .map(Some)
    }

    fn withdraw(&mut self) -> ExecutionResult<()> {
        if let Some(build) = self.build.take() {
            build.retire()?;
        }
        self.rows = None;
        self.obligation.withdraw_after_demand_released()
    }
}

enum State {
    Collecting,
    Installing(Arc<ActiveBuild>),
    Active(Arc<ActiveBuild>),
    Publishing(Arc<ActiveBuild>),
    Published,
    Retiring,
    Retired,
    Failed(ExecutionFailure),
}
pub(crate) struct JoinBuildFrame {
    #[cfg(novarocks_dev_controls)]
    test_control: OnceLock<(
        usize,
        Arc<dyn crate::runtime::join_test_control::JoinBuildPublicationControl>,
    )>,
    tail_ranges: OnceLock<ExecutionResult<Arc<super::tail_ranges::TailRanges<FinalizedBuild>>>>,
    pub(crate) domains: ProjectionDomains,
    pub(crate) completion: Arc<JoinCompletion<FinalizedBuild>>,
    pub(crate) inputs: Arc<BuildCollection<BuildInputReceipt, FinalizedBuild>>,
    state: Mutex<State>,
    live_slots: NonZeroUsize,
    match_bits: bool,
    _storage: ValueTypeStorageLifetime,
    stage: OnceLock<ExecutionResult<Option<Arc<TrackedStateAllocator>>>>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FinalizeStep {
    Finished,
    Progressed,
    Blocked,
    Retired,
}
pub(crate) struct FinalizeWorker {
    preparing: Option<JoinBuildPreparation>,
    projections: [Option<ProjectionWorker>; 2],
    bitmap: Option<InitObligation>,
    next: usize,
    active: Option<Arc<ActiveBuild>>,
    key_calls: u64,
    key_progress: u64,
}
impl JoinBuildFrame {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn install_test_control(
        &self,
        node: usize,
        control: Arc<dyn crate::runtime::join_test_control::JoinBuildPublicationControl>,
    ) {
        self.test_control.get_or_init(|| (node, control));
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn publication_test_held(&self) -> bool {
        self.test_control
            .get()
            .is_some_and(|(_, control)| control.is_held())
    }

    pub(crate) fn new(
        domains: ProjectionDomains,
        options: FinalizeOptions,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<Self>> {
        let changed = funded_shared(work.owner, Observable::new())?;
        let completion = new_join_completion(
            options.participants,
            options.handoff,
            Arc::clone(&changed),
            work.owner,
            work.control,
        )?;
        let inputs = BuildCollection::new(Arc::clone(&completion), work.owner, work.control)?;
        funded_shared(
            work.owner,
            Self {
                tail_ranges: OnceLock::new(),
                domains,
                completion,
                inputs,
                state: Mutex::new(State::Collecting),
                #[cfg(novarocks_dev_controls)]
                test_control: OnceLock::new(),
                live_slots: options.live_slots,
                match_bits: options.match_bits,
                stage: OnceLock::new(),
                _storage: work.owner.storage_lifetime(),
            },
        )
    }
    pub(crate) fn tails_drained(&self) -> ExecutionResult<bool> {
        match self.tail_ranges.get() {
            Some(Ok(ranges)) => ranges.drained(),
            Some(Err(cause)) => Err(cause.clone()),
            None => Ok(false),
        }
    }

    pub(crate) fn tails(
        &self,
        width: NonZeroUsize,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<super::tail_ranges::TailRanges<FinalizedBuild>>> {
        self.tail_ranges
            .get_or_init(|| {
                super::tail_ranges::TailRanges::new(
                    self.completion.clone(),
                    width,
                    work.owner,
                    work.control,
                )
            })
            .clone()
    }
    // Design: ADR-0367 (docs/adr/ADR-0367-resume-operator-growth-and-retain-shared-build-memory.md)
    // Pipeline preparation precedes runtime binding. Activation is the first
    // shared boundary with an original Task, before inputs can be accepted.
    pub(crate) fn activate(
        &self,
        work: &BulkWork<'_>,
        binding: Option<&QueryMemoryBinding>,
    ) -> ExecutionResult<()> {
        self.stage
            .get_or_init(|| {
                binding
                    .map(|binding| {
                        let context = binding.open_stage_context("HashBuilderOperator")?;
                        Ok(Arc::new(TrackedStateAllocator::for_context(context)))
                    })
                    .transpose()
            })
            .as_ref()
            .map_err(Clone::clone)?;
        self.publication()
            .run(|| self.completion.activate(work.owner))
    }

    fn allocator(&self) -> Option<&Arc<TrackedStateAllocator>> {
        self.stage.get()?.as_ref().ok()?.as_ref()
    }
    pub(super) fn context(&self) -> Option<&novarocks_memory::MemoryTrackingContext> {
        self.allocator()?.instance_context()
    }
    pub(super) fn publication(&self) -> PublicationMemory<'_> {
        PublicationMemory::for_stage(self.context())
    }
    pub(super) fn build_work<'a>(&self, mut work: BulkWork<'a>) -> BulkWork<'a> {
        if let Some(allocator) = self.allocator() {
            work.allocator =
                crate::exec::hash_table::allocation::AggregateAllocator(allocator.clone());
            work.host = allocator.clone();
        }
        work
    }
    fn state(&self) -> ExecutionResult<std::sync::MutexGuard<'_, State>> {
        self.state.lock().map_err(|p| {
            drop(p.into_inner());
            self.completion
                .fail(build_contract("join finalization state was poisoned"))
        })
    }
    pub(crate) fn fail_input(&self, input: usize, cause: ExecutionFailure) -> ExecutionFailure {
        let first = self.inputs.fail_input(input, cause);
        self.fail(first)
    }
    pub(crate) fn fail(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let first = self.completion.fail(cause);
        let old = {
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::replace(&mut *state, State::Failed(first.clone()))
        };
        if let State::Active(active) | State::Installing(active) | State::Publishing(active) = &old
        {
            active.fail(&first);
        }
        drop(old);
        first
    }
    /// Fully retire nested owners before exposing Retired to source cleanup.
    pub(crate) fn retire(&self) -> ExecutionResult<FinalizeStep> {
        self.completion.check()?;
        if self.completion.remaining_demand()? != RemainingDemand::Released {
            return Err(self.fail(build_contract(
                "join finalization retired while output demand remains",
            )));
        }
        let old = {
            let mut state = self.state()?;
            // A late F may retain Active across another F's publication and
            // the last Q's normal close. Published K/CSR work is settled, not
            // withdrawn. This also covers Publishing after the completion
            // author installed data but before its caller records Published.
            if self.completion.published()?.is_some() {
                return Ok(FinalizeStep::Finished);
            }
            match &*state {
                State::Failed(cause) => return Err(cause.clone()),
                State::Retired => return Ok(FinalizeStep::Retired),
                State::Retiring => return Ok(FinalizeStep::Blocked),
                _ => {}
            }
            std::mem::replace(&mut *state, State::Retiring)
        };
        let result = (|| {
            if let State::Active(active) | State::Installing(active) | State::Publishing(active) =
                &old
            {
                active.retire()?;
            }
            drop(old);
            let mut state = self.state()?;
            if let State::Failed(cause) = &*state {
                return Err(cause.clone());
            }
            if !matches!(&*state, State::Retiring) {
                return Err(build_contract(
                    "join finalization retirement lost its original owner",
                ));
            }
            *state = State::Retired;
            drop(state);
            self.completion.finalized_step();
            Ok(FinalizeStep::Retired)
        })();
        result.map_err(|cause| self.fail(cause))
    }
    fn install(
        &self,
        active: Arc<ActiveBuild>,
        begin_obligation: &mut BeginObligation<BuildInputReceipt, FinalizedBuild>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        let result = (|| {
            {
                let mut state = self.state()?;
                match &*state {
                    State::Collecting => {
                        *state = State::Installing(Arc::clone(&active));
                    }
                    State::Retiring | State::Retired => {
                        drop(state);
                        active.retire()?;
                        begin_obligation.withdraw_after_demand_released()?;
                        return Ok(FinalizeStep::Retired);
                    }
                    State::Failed(cause) => return Err(cause.clone()),
                    _ => {
                        return Err(build_contract(
                            "join begin has no original installation position",
                        ));
                    }
                }
            }
            self.inputs
                .complete_begin_checked(begin_obligation, publication)?;
            let mut state = self.state()?;
            match &*state {
                State::Installing(current) if Arc::ptr_eq(current, &active) => {
                    publication.check()?;
                    *state = State::Active(active);
                }
                State::Retiring | State::Retired => return Ok(FinalizeStep::Retired),
                State::Failed(cause) => return Err(cause.clone()),
                _ => {
                    return Err(build_contract(
                        "join installed graph lost its begin position",
                    ));
                }
            }
            drop(state);
            self.completion.finalized_step();
            Ok(FinalizeStep::Progressed)
        })();
        result.map_err(|cause| begin_obligation.fail(cause))
    }
    fn publish(
        &self,
        active: &Arc<ActiveBuild>,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        let Some(lookup) = active.projections.ready() else {
            return Ok(FinalizeStep::Blocked);
        };
        let matches = if active.bitmap.is_some() {
            let Some(bitmap) = active.ready_bitmap.get() else {
                return Ok(FinalizeStep::Blocked);
            };
            Some(Arc::clone(bitmap))
        } else {
            None
        };
        #[cfg(novarocks_dev_controls)]
        if let Some((node, control)) = self.test_control.get()
            && !control.before_publish(*node)?
        {
            return Ok(FinalizeStep::Blocked);
        }
        {
            let mut state = self.state()?;
            match &*state {
                State::Active(current) if Arc::ptr_eq(current, active) => {
                    *state = State::Publishing(Arc::clone(active));
                }
                State::Published => return Ok(FinalizeStep::Finished),
                State::Retiring | State::Retired => return Ok(FinalizeStep::Retired),
                State::Failed(cause) => return Err(cause.clone()),
                _ => return Ok(FinalizeStep::Blocked),
            }
        }
        let data = publication.run(|| {
            funded_shared(
                work.owner,
                FinalizedBuild {
                    rows: Arc::clone(&active.rows),
                    lookup,
                    matches,
                    _memory: self.context().cloned(),
                    _storage: work.owner.storage_lifetime(),
                },
            )
        })?;
        let publication = self
            .inputs
            .publish_prepared(data, active.rows.len(), publication)?;
        if let PublishResult::NotNeeded(data) = publication {
            drop(data);
            // The original state still retains all nested owners. The sole
            // retirement transition must close them before exposing Retired.
            return self.retire();
        }
        let mut state = self.state()?;
        match &*state {
            State::Publishing(current) if Arc::ptr_eq(current, active) => *state = State::Published,
            State::Failed(cause) => return Err(cause.clone()),
            State::Retiring | State::Retired => return Ok(FinalizeStep::Retired),
            _ => {
                return Err(build_contract(
                    "join publication lost its original position",
                ));
            }
        }
        let result = if matches!(&*state, State::Published) {
            FinalizeStep::Finished
        } else {
            FinalizeStep::Retired
        };
        drop(state);
        self.completion.finalized_step();
        Ok(result)
    }
}
impl FinalizeWorker {
    pub(crate) fn key_work_facts(&self) -> (u64, u64) {
        (self.key_calls, self.key_progress)
    }

    pub(crate) fn new() -> Self {
        Self {
            preparing: None,
            projections: [None, None],
            key_calls: 0,
            key_progress: 0,
            bitmap: None,
            next: 0,
            active: None,
        }
    }
    /// Retain exact nested cursor owners through synchronous exit. Once output
    /// is withdrawn this uses the existing normal retirement facts, no CPU grant.
    fn retire_owned(&mut self, active: &ActiveBuild) -> ExecutionResult<()> {
        for (lane, projection) in self.projections.iter_mut().enumerate() {
            if let (Some(worker), Some(slot)) = (projection, active.projections.slot(lane)) {
                worker.retire_owned(&slot.build)?;
            }
        }
        if let Some(mut lease) = self.bitmap.take() {
            lease.retire()?;
        }
        Ok(())
    }
    fn retired(&mut self, frame: &JoinBuildFrame) -> ExecutionResult<FinalizeStep> {
        if let Some(mut preparation) = self.preparing.take() {
            preparation.withdraw()?;
        }
        let next = frame.retire()?;
        if next == FinalizeStep::Finished {
            self.release_published();
            return Ok(next);
        }
        if next == FinalizeStep::Retired {
            if let Some(active) = self.active.as_ref().cloned() {
                self.retire_owned(&active)?;
            }
            self.active = None;
        }
        Ok(next)
    }
    fn release_published(&mut self) {
        self.active = None;
        self.projections = [None, None];
        self.bitmap = None;
    }
    /// Real synchronous exit, independent of output EOS. A caller with an
    /// already recorded failure drops the worker only after fail() latched it.
    pub(crate) fn finish_exit(&mut self, frame: &JoinBuildFrame) -> ExecutionResult<bool> {
        frame.completion.check()?;
        if frame.completion.published()?.is_some() {
            // Published nested work completed normally. Later output closure
            // releases these settled cursors; it does not retire ready graphs.
            self.release_published();
            return Ok(true);
        }
        if frame.completion.remaining_demand()? == RemainingDemand::Released {
            return self
                .retired(frame)
                .map(|next| matches!(next, FinalizeStep::Retired | FinalizeStep::Finished));
        }
        Err(build_contract(
            "join finalizer exited before its required build publication",
        ))
    }
    #[cfg(test)]
    pub(crate) fn step(
        &mut self,
        frame: &JoinBuildFrame,
        turn: &mut DriverTurn,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        self.step_with_delivery(
            frame,
            turn.pages(),
            &mut StepWork::default(),
            work,
            Default::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn step_with_delivery(
        &mut self,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        self.step_with_growth(
            frame,
            pages,
            step,
            work,
            publication,
            &mut crate::exec::pipeline::driver_step::GrowthGate::synchronous(publication),
        )
    }

    pub(crate) fn step_with_growth(
        &mut self,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        self.step_inner(frame, pages, step, work, publication, gate)
            .map_err(|cause| {
                let cause = frame.fail(cause);
                if let Some(mut preparation) = self.preparing.take() {
                    preparation.obligation.fail(cause.clone());
                }
                cause
            })
    }

    fn prepare(
        &mut self,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        if self.preparing.is_none() {
            let BeginStart::Claimed(mut obligation) = frame.inputs.claim_start()? else {
                return Ok(FinalizeStep::Blocked);
            };
            let rows =
                BuildRowsPreparation::new(obligation.remaining_inputs(), &frame.domains, work)
                    .map_err(|cause| obligation.fail(cause))?;
            self.preparing = Some(JoinBuildPreparation {
                rows: Some(rows),
                build: None,
                obligation,
            });
        }
        let preparation = self.preparing.as_mut().expect("original join preparation");
        let Some(active) = preparation.advance(frame, pages, step, work, gate)? else {
            return Ok(FinalizeStep::Progressed);
        };
        let mut preparation = self.preparing.take().expect("completed join preparation");
        frame.install(active, &mut preparation.obligation, publication)
    }

    fn step_inner(
        &mut self,
        frame: &JoinBuildFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<FinalizeStep> {
        frame.completion.check()?;
        work.control.checkpoint(0)?;
        let active = {
            let state = frame.state()?;
            match &*state {
                State::Active(active) => {
                    self.active = Some(Arc::clone(active));
                    Some(Arc::clone(active))
                }
                State::Published => {
                    drop(state);
                    self.active = None;
                    return Ok(FinalizeStep::Finished);
                }
                State::Retired => {
                    drop(state);
                    return self.retired(frame);
                }
                State::Failed(cause) => return Err(cause.clone()),
                _ => None,
            }
        };
        if frame.completion.remaining_demand()? == RemainingDemand::Released {
            return self.retired(frame);
        }
        let Some(active) = active else {
            let collecting = matches!(&*frame.state()?, State::Collecting);
            if collecting {
                return self.prepare(frame, pages, step, work, publication, gate);
            }
            return Ok(FinalizeStep::Blocked);
        };
        let first = self.next;
        for offset in 0..3 {
            let lane = (first + offset) % 3;
            if lane < 2 {
                let Some(slot) = active.projections.slot(lane) else {
                    continue;
                };
                if slot.ready.get().is_some() {
                    continue;
                }
                let worker =
                    self.projections[lane].get_or_insert_with(|| ProjectionWorker::new(work));
                let before = worker.key_work_facts();
                let before_visits = step.visits();
                let result =
                    worker.step_with_growth(&slot.build, pages, step, work, publication, gate);
                let after = worker.key_work_facts();
                self.key_calls = self
                    .key_calls
                    .saturating_add(after.0.saturating_sub(before.0));
                self.key_progress = self
                    .key_progress
                    .saturating_add(after.1.saturating_sub(before.1));
                let outcome = result?;
                if gate.waiting() {
                    self.next = lane;
                    return Ok(FinalizeStep::Progressed);
                }
                self.next = (lane + 1) % 3;
                match outcome {
                    ProjectionStep::Finished => {
                        if slot.seal(work)? {
                            frame.completion.finalized_step();
                            return Ok(FinalizeStep::Progressed);
                        }
                        continue;
                    }
                    ProjectionStep::Progressed => return Ok(FinalizeStep::Progressed),
                    ProjectionStep::Blocked if step.visits() != before_visits => {
                        // This lane visited its blocked tasks under this call's
                        // page. Try other lanes on a following call.
                        return Ok(FinalizeStep::Progressed);
                    }
                    ProjectionStep::Blocked => continue,
                    ProjectionStep::Retired => return self.retired(frame),
                }
            }
            if let Some(init) = &active.bitmap {
                if active.ready_bitmap.get().is_some() {
                    continue;
                }
                if self.bitmap.is_none() {
                    match init.claim(work.control)? {
                        BitmapInitClaim::Range(lease) => self.bitmap = Some(lease),
                        BitmapInitClaim::Pending => continue,
                        BitmapInitClaim::Retired => return self.retired(frame),
                        BitmapInitClaim::Finished => match init.try_freeze()? {
                            BitmapFreeze::Ready(bitmap) => {
                                let bitmap = funded_shared(work.owner, bitmap)?;
                                active.ready_bitmap.set(bitmap).map_err(|_| {
                                    build_contract("join bitmap data was installed twice")
                                })?;
                                frame.completion.finalized_step();
                                return Ok(FinalizeStep::Progressed);
                            }
                            BitmapFreeze::Retired => return self.retired(frame),
                            BitmapFreeze::Pending | BitmapFreeze::Frozen => continue,
                        },
                    }
                }
                let lease = self.bitmap.as_mut().expect("original bitmap lease");
                let limit = pages.words::<u64>().get();
                let Some(words) = NonZeroUsize::new(step.remaining(limit)) else {
                    return Ok(FinalizeStep::Progressed);
                };
                let progress = lease.initialize(words, work.control)?;
                step.take(limit, words.get());
                self.next = 0;
                return match progress {
                    InitProgress::Initialized => {
                        let next = lease.settle()?;
                        self.bitmap = None;
                        if next == InitProgress::Retired {
                            self.retired(frame)
                        } else {
                            Ok(FinalizeStep::Progressed)
                        }
                    }
                    InitProgress::Progressed => Ok(FinalizeStep::Progressed),
                    InitProgress::Retired => {
                        lease.retire()?;
                        self.bitmap = None;
                        self.retired(frame)
                    }
                };
            }
        }
        frame.publish(&active, work, publication)
    }
}

#[cfg(test)]
mod tests;
