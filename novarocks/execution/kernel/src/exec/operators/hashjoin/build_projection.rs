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

//! One captured K projection and its join-owned CSR phases. F workers retain
//! their original cursors; publication consumes actual K Ready and CSR barriers.

use super::{
    build_csr::{BuildCsr, CsrBuilder, CsrClaim, CsrObligation, CsrProgress},
    build_pages::{BuildRows, CapturedInputRun, ProjectionKind},
    build_state::build_contract,
    csr_slots::{SlotsObligation, SlotsProgress},
    join_completion::funded_shared,
};
#[cfg(test)]
use crate::exec::pipeline::driver_step::DriverTurn;
use crate::{
    exec::{
        hash_table::key_index::{
            BulkBuildGraph, BulkBuildPreparation, BulkDomain, BulkWork, IndexPurpose, IndexView,
        },
        pipeline::driver_step::{PublicationMemory, StepWork, WorkPages},
        shared_stage::key_build_worker::{KeyBuildWorker, KeyWorkerStep},
    },
    runtime::{
        observable::Observable,
        task::{ExecutionFailure, ExecutionFailureCause, ExecutionResult},
    },
};
use novarocks_functions::KernelFailure;
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

/// Data only. It owns neither a finalizer nor its input captures/assignments.
pub(crate) struct IndexedBuild {
    pub(crate) view: Arc<IndexView>,
    pub(crate) groups: Option<BuildCsr>,
    pub(crate) ordinary_nulls: Option<BuildCsr>,
}
enum Phase {
    Keys(Arc<BulkBuildGraph>),
    Csr {
        view: Arc<IndexView>,
        build: Arc<CsrBuilder>,
        all_groups: Option<BuildCsr>,
    },
    Ready(Option<IndexedBuild>),
    Transition,
    Retiring,
    Retired,
    Failed(ExecutionFailure),
}
pub(super) struct ProjectionWorkers {
    pub(super) positions: NonZeroUsize,
    pub(super) live_slots: NonZeroUsize,
    pub(super) changed: Arc<Observable>,
}

pub(super) struct ProjectionPreparation {
    input: Option<(CapturedInputRun, BulkDomain, IndexPurpose)>,
    graph: Option<BulkBuildPreparation>,
    projection: ProjectionKind,
}

impl ProjectionPreparation {
    pub(super) fn new(
        capture: CapturedInputRun,
        domain: &BulkDomain,
        purpose: IndexPurpose,
        projection: ProjectionKind,
    ) -> Self {
        Self {
            input: Some((capture, domain.clone(), purpose)),
            graph: None,
            projection,
        }
    }

    pub(super) fn advance(
        &mut self,
        rows: &Arc<BuildRows>,
        workers: ProjectionWorkers,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Option<Arc<ProjectionBuild>>> {
        if let Some((capture, domain, purpose)) = self.input.take() {
            self.graph = Some(capture.prepare(
                &domain,
                purpose,
                workers.positions,
                workers.live_slots,
                work,
            )?);
        }
        let preparation = self
            .graph
            .as_mut()
            .ok_or_else(|| build_contract("join projection preparation was consumed"))?;
        let Some(graph) = preparation.advance(pages, step, work)? else {
            return Ok(None);
        };
        self.graph = None;
        ProjectionBuild::from_graph(
            graph,
            Arc::clone(rows),
            self.projection,
            workers.positions,
            workers.changed,
            work,
        )
        .map(Some)
    }
}

pub(crate) struct ProjectionBuild {
    phase: Mutex<Phase>,
    rows: Arc<BuildRows>,
    projection: ProjectionKind,
    workers: NonZeroUsize,
    changed: Arc<Observable>,
    _storage: ValueTypeStorageLifetime,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectionStep {
    Finished,
    Progressed,
    Blocked,
    Retired,
}
pub(crate) struct ProjectionWorker {
    keys: KeyBuildWorker,
    csr: Option<CsrWork>,
    growth: Option<super::build_csr::CsrGrowth>,
}
enum CsrWork {
    Initialize(SlotsObligation),
    Range(CsrObligation),
}
impl ProjectionBuild {
    fn from_graph(
        graph: BulkBuildGraph,
        rows: Arc<BuildRows>,
        projection: ProjectionKind,
        workers: NonZeroUsize,
        changed: Arc<Observable>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Arc<Self>> {
        let graph = funded_shared(work.owner, graph)?;
        funded_shared(
            work.owner,
            Self {
                phase: Mutex::new(Phase::Keys(graph)),
                rows,
                projection,
                workers,
                changed,
                _storage: work.owner.storage_lifetime(),
            },
        )
    }
    fn phase(&self) -> ExecutionResult<std::sync::MutexGuard<'_, Phase>> {
        self.phase.lock().map_err(|p| {
            drop(p.into_inner());
            build_contract("join projection phase was poisoned")
        })
    }
    pub(crate) fn fail(&self, cause: ExecutionFailure) -> ExecutionFailure {
        let (old, cause) = {
            let mut phase = self.phase.lock().unwrap_or_else(|p| p.into_inner());
            if let Phase::Failed(first) = &*phase {
                return first.clone();
            }
            (
                std::mem::replace(&mut *phase, Phase::Failed(cause.clone())),
                cause,
            )
        };
        match &old {
            Phase::Keys(graph) => {
                graph.fail(cause.clone());
            }
            Phase::Csr { build, .. } => {
                build.fail(cause.clone());
            }
            _ => {}
        }
        drop(old);
        self.changed.notify_observers();
        cause
    }
    /// Only the caller's original global-demand proof authorizes withdrawal.
    pub(crate) fn retire(&self) -> ExecutionResult<()> {
        let old = {
            let mut phase = self.phase()?;
            if let Phase::Failed(cause) = &*phase {
                return Err(cause.clone());
            }
            if matches!(&*phase, Phase::Retiring | Phase::Retired) {
                return Ok(());
            }
            std::mem::replace(&mut *phase, Phase::Retiring)
        };
        match &old {
            Phase::Keys(graph) => {
                // Global demand withdrawal cancels these original K cursors.
                // Latch that actual control cause before their lease drops;
                // an intentional withdrawal is not an abandoned-work defect.
                let first = graph.fail(KernelFailure::Cancelled.into());
                if !matches!(
                    first.cause(),
                    ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
                ) {
                    return Err(self.fail(first));
                }
            }
            Phase::Csr { build, .. } => build.retire()?,
            _ => {}
        }
        drop(old);
        {
            let mut phase = self.phase()?;
            if let Phase::Failed(cause) = &*phase {
                return Err(cause.clone());
            }
            if !matches!(&*phase, Phase::Retiring) {
                return Err(build_contract(
                    "join projection retirement lost its original owner",
                ));
            }
            *phase = Phase::Retired;
        }
        self.changed.notify_observers();
        Ok(())
    }
    pub(crate) fn take_ready(&self) -> ExecutionResult<Option<IndexedBuild>> {
        let mut phase = self.phase()?;
        match &mut *phase {
            Phase::Ready(value) => Ok(value.take()),
            Phase::Failed(cause) => Err(cause.clone()),
            _ => Ok(None),
        }
    }
    fn install(&self, next: Phase) -> ExecutionResult<ProjectionStep> {
        let mut phase = self.phase()?;
        match &*phase {
            Phase::Failed(cause) => Err(cause.clone()),
            Phase::Retiring | Phase::Retired => {
                drop(phase);
                if let Phase::Csr { build, .. } = &next {
                    build.retire()?;
                }
                drop(next);
                Ok(ProjectionStep::Retired)
            }
            Phase::Transition => {
                *phase = next;
                drop(phase);
                self.changed.notify_observers();
                Ok(ProjectionStep::Progressed)
            }
            _ => Err(build_contract(
                "join projection transition lost its original owner",
            )),
        }
    }
    fn keys_ready(
        &self,
        graph: &Arc<BulkBuildGraph>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<ProjectionStep> {
        {
            let mut phase = self.phase()?;
            match &*phase {
                Phase::Keys(current) if Arc::ptr_eq(current, graph) => {
                    *phase = Phase::Transition;
                }
                Phase::Failed(cause) => return Err(cause.clone()),
                Phase::Retiring | Phase::Retired => return Ok(ProjectionStep::Retired),
                _ => return Ok(ProjectionStep::Progressed),
            }
        }
        let ready = graph
            .take_ready(work)?
            .ok_or_else(|| build_contract("original K graph finished without its unique Ready"))?;
        let (view, assignments) = ready.into_parts();
        let next = if view.purpose() == IndexPurpose::PresenceOnly {
            drop(assignments);
            Phase::Ready(Some(IndexedBuild {
                view,
                groups: None,
                ordinary_nulls: None,
            }))
        } else {
            let build = CsrBuilder::new(
                &view,
                assignments,
                Arc::clone(&self.rows),
                self.projection,
                self.workers,
                Arc::clone(&self.changed),
                work,
            )?;
            Phase::Csr {
                view,
                build,
                all_groups: None,
            }
        };
        self.install(next)
    }
    fn csr_ready(
        &self,
        build: &Arc<CsrBuilder>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<ProjectionStep> {
        let (view, all_groups) = {
            let mut phase = self.phase()?;
            match &mut *phase {
                Phase::Csr {
                    view,
                    build: current,
                    all_groups,
                } if Arc::ptr_eq(current, build) => {
                    let view = Arc::clone(view);
                    let all_groups = all_groups.take();
                    *phase = Phase::Transition;
                    (view, all_groups)
                }
                Phase::Failed(cause) => return Err(cause.clone()),
                Phase::Retiring | Phase::Retired => return Ok(ProjectionStep::Retired),
                _ => return Ok(ProjectionStep::Progressed),
            }
        };
        let groups = build
            .take_ready()?
            .ok_or_else(|| build_contract("CSR barrier finished without its unique data"))?;
        let next = if let Some(all_groups) = all_groups {
            Phase::Ready(Some(IndexedBuild {
                view,
                groups: Some(all_groups),
                ordinary_nulls: Some(groups),
            }))
        } else if self.projection == ProjectionKind::Group {
            let nulls = build.ordinary_null_rows(&view, work)?;
            Phase::Csr {
                view,
                build: nulls,
                all_groups: Some(groups),
            }
        } else {
            Phase::Ready(Some(IndexedBuild {
                view,
                groups: Some(groups),
                ordinary_nulls: None,
            }))
        };
        self.install(next)
    }
}
impl ProjectionWorker {
    pub(crate) fn key_work_facts(&self) -> (u64, u64) {
        self.keys.key_work_facts()
    }

    pub(crate) fn new(work: &BulkWork<'_>) -> Self {
        Self {
            keys: KeyBuildWorker::new(work, build_contract),
            csr: None,
            growth: None,
        }
    }
    /// Synchronous lifecycle retirement needs no new CPU/control capability.
    /// The original global demand author must have fully retired this build.
    pub(crate) fn retire_owned(&mut self, build: &ProjectionBuild) -> ExecutionResult<()> {
        let phase = build.phase()?;
        if let Phase::Failed(cause) = &*phase {
            return Err(cause.clone());
        }
        if !matches!(&*phase, Phase::Retired) {
            return Err(build_contract(
                "join worker retired before the original projection",
            ));
        }
        drop(phase);
        self.growth = None;
        if let Some(mut pending) = self.csr.take() {
            match &mut pending {
                CsrWork::Initialize(lease) => lease.retire()?,
                CsrWork::Range(lease) => lease.retire()?,
            }
        }
        self.keys.release_retired();
        Ok(())
    }
    #[cfg(test)]
    pub(crate) fn step(
        &mut self,
        build: &ProjectionBuild,
        turn: &mut DriverTurn,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<ProjectionStep> {
        self.step_with_delivery(
            build,
            turn.pages(),
            &mut StepWork::default(),
            work,
            Default::default(),
        )
    }

    #[cfg(test)]
    pub(crate) fn step_with_delivery(
        &mut self,
        build: &ProjectionBuild,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<ProjectionStep> {
        self.step_with_growth(
            build,
            pages,
            step,
            work,
            publication,
            &mut crate::exec::pipeline::driver_step::GrowthGate::synchronous(publication),
        )
    }

    pub(crate) fn step_with_growth(
        &mut self,
        build: &ProjectionBuild,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<ProjectionStep> {
        let result = self.step_inner(build, pages, step, work, publication, gate);
        if let Err(cause) = &result
            && matches!(
                cause.cause(),
                ExecutionFailureCause::Kernel(KernelFailure::Cancelled)
            )
        {
            let phase = build.phase()?;
            match &*phase {
                // The original demand author closes K while a worker may
                // still hold its graph. Its private cancellation receipt is
                // not a new required-work failure after normal retirement.
                Phase::Retiring => return Ok(ProjectionStep::Blocked),
                Phase::Retired => {
                    drop(phase);
                    self.retire_owned(build)?;
                    return Ok(ProjectionStep::Retired);
                }
                _ => {}
            }
        }
        result.map_err(|cause| build.fail(cause))
    }
    fn step_inner(
        &mut self,
        build: &ProjectionBuild,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<ProjectionStep> {
        work.control.checkpoint(0)?;
        let (graph, csr) = {
            let phase = build.phase()?;
            match &*phase {
                Phase::Keys(graph) => (Some(Arc::clone(graph)), None),
                Phase::Csr { build, .. } => (None, Some(Arc::clone(build))),
                Phase::Ready(_) => return Ok(ProjectionStep::Finished),
                Phase::Transition | Phase::Retiring => {
                    return Ok(ProjectionStep::Blocked);
                }
                Phase::Failed(cause) => return Err(cause.clone()),
                Phase::Retired => {
                    drop(phase);
                    if let Some(mut pending) = self.csr.take() {
                        match &mut pending {
                            CsrWork::Initialize(lease) => lease.retire()?,
                            CsrWork::Range(lease) => lease.retire()?,
                        }
                    }
                    return Ok(ProjectionStep::Retired);
                }
            }
        };
        if let Some(graph) = graph {
            return match self.keys.step_with_growth(
                &graph,
                &build.changed,
                pages,
                step,
                work,
                publication,
                gate,
            )? {
                KeyWorkerStep::Finished => build.keys_ready(&graph, work),
                KeyWorkerStep::Progressed => Ok(ProjectionStep::Progressed),
                KeyWorkerStep::Blocked => Ok(ProjectionStep::Blocked),
            };
        }
        let csr = csr.expect("original phase has K or CSR work");
        if self.csr.is_none() {
            match csr.claim_with_growth(work, &mut self.growth, gate)? {
                CsrClaim::Initialize(lease) => self.csr = Some(CsrWork::Initialize(lease)),
                CsrClaim::Work(lease) => self.csr = Some(CsrWork::Range(lease)),
                CsrClaim::Ready => return build.csr_ready(&csr, work),
                CsrClaim::Progressed => return Ok(ProjectionStep::Progressed),
                CsrClaim::Pending => return Ok(ProjectionStep::Blocked),
                CsrClaim::Retired => return Ok(ProjectionStep::Retired),
            }
        }
        match self.csr.as_mut().expect("retained original CSR lease") {
            CsrWork::Initialize(lease) => match lease.initialize(pages, work.control)? {
                SlotsProgress::Initialized => {
                    let settled = lease.settle()?;
                    self.csr = None;
                    Ok(if settled == SlotsProgress::Retired {
                        ProjectionStep::Retired
                    } else {
                        ProjectionStep::Progressed
                    })
                }
                SlotsProgress::Progressed => Ok(ProjectionStep::Progressed),
                SlotsProgress::Retired => {
                    lease.retire()?;
                    self.csr = None;
                    Ok(ProjectionStep::Retired)
                }
            },
            CsrWork::Range(lease) => match lease.advance(pages, work)? {
                CsrProgress::Done => {
                    let settled = lease.settle()?;
                    self.csr = None;
                    Ok(if settled == CsrProgress::Retired {
                        ProjectionStep::Retired
                    } else {
                        ProjectionStep::Progressed
                    })
                }
                CsrProgress::Progressed => Ok(ProjectionStep::Progressed),
                CsrProgress::Retired => {
                    lease.retire()?;
                    self.csr = None;
                    Ok(ProjectionStep::Retired)
                }
            },
        }
    }
}

#[cfg(test)]
mod tests;
