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

use super::{
    OperatorPorts, SetOpDeclaration,
    artifact::{Artifact, KeySpace, LeftPages, LeftRows},
    contract,
    frame::{Phase, SealedInput, SetOpFrame, is_cancellation},
    installed_dop, installed_slot, wait,
};
#[cfg(test)]
use crate::exec::pipeline::driver_step::DriverTurn;
use crate::{
    exec::{
        hash_table::key_index::{
            BulkBuildGraph, BulkBuildPreparation, BulkWork, IndexPurpose, SealedCapture,
        },
        operators::row_gather::reserve,
        pipeline::{
            driver_step::{DriverStep, PublicationMemory, StepWork, WorkPages},
            operator::{ExitReason, InputConstructionFactory, Operator, OperatorLifecycle},
            operator_exit::ExitWait,
            operator_factory::OperatorFactory,
            shape::{ControlStep, Source, SourceKernel},
            step::{NextStep, StepResult},
        },
        shared_stage::{
            build_collection::{BeginObligation, BeginStart},
            funded_vec,
            key_bitmap::{
                BitmapFreeze, BitmapInitClaim, InitObligation, InitProgress, KeyBitmapPreparation,
            },
            key_build_worker::{KeyBuildWorker, KeyWorkerStep},
            stage_completion::RemainingDemand,
        },
    },
    runtime::{
        observable::Observable,
        profile::{CounterRef, OperatorProfiles},
        runtime_state::{RuntimeErrorState, RuntimeState},
        task::{ExecutionFailure, ExecutionResult},
    },
};
use novarocks_scalar_types::ValueTypeStorageLifetime;
use std::{
    num::NonZeroUsize,
    sync::Arc,
    task::{Context, Poll},
};

pub(crate) struct SetOpFinalizeOperatorFactory {
    name: String,
    declaration: Arc<SetOpDeclaration>,
    error: Arc<RuntimeErrorState>,
}

impl SetOpFinalizeOperatorFactory {
    pub(crate) fn new(declaration: Arc<SetOpDeclaration>, error: Arc<RuntimeErrorState>) -> Self {
        Self {
            name: format!("COMPILED_SET_FINALIZE (node={})", declaration.node.index()),
            declaration,
            error,
        }
    }
}
impl OperatorFactory for SetOpFinalizeOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }
    fn is_source(&self) -> bool {
        true
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        installed_dop(dop, self.declaration.participants.finalizers.get())
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let position = installed_slot(
            dop,
            driver_id,
            self.declaration.participants.finalizers.get(),
        );
        Box::new(Source::new(SetOpFinalizeOperator {
            name: self.name.clone(),
            prepare_failure: position.err(),
            ports: OperatorPorts::new(self.declaration.clone(), self.error.clone()),
            worker: None,
            exit_wait: ExitWait::default(),
            key_count: None,
        }))
    }
}

struct SetOpFinalizeOperator {
    name: String,
    ports: OperatorPorts,
    prepare_failure: Option<ExecutionFailure>,
    worker: Option<FinalizeWorker>,
    exit_wait: ExitWait,
    key_count: Option<CounterRef>,
}

impl SetOpFinalizeOperator {
    fn retain_failure(&self, cause: ExecutionFailure) -> ExecutionFailure {
        match self.ports.prepared() {
            Ok(prep) => prep.frame.fail(cause),
            Err(_) => cause,
        }
    }

    /// `false` means that a sibling is still withdrawing the shared build.
    fn cleanup(&mut self) -> ExecutionResult<bool> {
        let Some(worker) = self.worker.as_mut() else {
            return Ok(true);
        };
        let prep = self.ports.prepared()?;
        if let Some(cause) = self.ports.error.error() {
            prep.frame.fail(cause);
        }
        match prep.frame.completion.published() {
            Ok(None) => {}
            Ok(Some(_)) => {
                self.worker = None;
                return Ok(true);
            }
            Err(cause) => {
                worker.fail_preparation(&prep.frame, cause);
                self.worker = None;
                return Ok(true);
            }
        }
        if !worker
            .retire(&prep.frame)
            .map_err(|cause| worker.fail_preparation(&prep.frame, cause))?
        {
            return Ok(false);
        }
        self.worker = None;
        Ok(true)
    }
}

impl OperatorLifecycle for SetOpFinalizeOperator {
    fn name(&self) -> &str {
        &self.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.ports.set_factory(factory);
    }
    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        self.key_count = Some(profiles.unique.add_unit_counter("SetOpBuildKeys"));
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.ports.bind_runtime(state);
        Ok(())
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(cause) = &self.prepare_failure {
            return Err(cause.clone());
        }
        self.ports.prepare()
    }
    fn activate(&mut self, _: &RuntimeState) -> ExecutionResult<()> {
        self.ports.activate()?;
        let prepared = self.ports.prepared()?;
        let owner = self.ports.control.construction_owner(&prepared.schema)?;
        let work = self.ports.work(owner.as_ref())?;
        self.worker = Some(FinalizeWorker::new(&work));
        Ok(())
    }
    fn begin_exit(&mut self, _: ExitReason) -> ExecutionResult<()> {
        self.cleanup()
            .map(drop)
            .map_err(|cause| self.retain_failure(cause))
    }
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        let Some(changed) = self.ports.observable() else {
            return Poll::Ready(Ok(()));
        };
        let mut wait = std::mem::take(&mut self.exit_wait);
        let exit = wait.poll(&changed, cx, || {
            self.cleanup().map_err(|cause| self.retain_failure(cause))
        });
        self.exit_wait = wait;
        exit
    }
}

impl SourceKernel for SetOpFinalizeOperator {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        self.ports.observable()
    }
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        let result = (|| {
            ctx.checkpoint()?;
            let completion = &self.ports.prepared()?.frame.completion;
            Ok(
                if completion.remaining_demand()? == RemainingDemand::Released
                    || completion.published()?.is_some()
                {
                    ControlStep::Runnable
                } else {
                    ControlStep::Active
                },
            )
        })();
        result.map_err(|cause| {
            self.ports
                .report(ctx, cause, |cause| self.retain_failure(cause))
        })
    }

    fn source_drain(&mut self) -> ExecutionResult<crate::exec::pipeline::shape::SourceDrain> {
        Ok(crate::exec::pipeline::shape::SourceDrain::Settle)
    }

    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let result = (|| {
            let prepared = self.ports.prepared()?;
            let owner = self.ports.control.construction_owner(&prepared.schema)?;
            let work = self.ports.work(owner.as_ref())?;
            let worker = self
                .worker
                .as_mut()
                .ok_or_else(|| contract("set operation finalizer has no original worker"))?;
            let publication = ctx.publication_memory();
            let pages = ctx.pages();
            let ((next, keys), wait) = ctx.with_growth(None, |step, gate| {
                worker.step_with_growth(&prepared.frame, pages, step, &work, publication, gate)
            })?;
            if let Some(wait) = wait {
                return Ok(StepResult::new(None, NextStep::Wait(wait), 0));
            }
            if let (Some(count), Some(counter)) = (keys, &self.key_count) {
                counter.set(i64::try_from(count).unwrap_or(i64::MAX));
            }
            Ok(StepResult::new(None, next, 0))
        })();
        result.map_err(|cause| {
            self.ports
                .report(ctx, cause, |cause| self.retain_failure(cause))
        })
    }
}

struct PrepareKeys {
    captures: Option<(Vec<SealedCapture>, ValueTypeStorageLifetime)>,
    left: Option<Vec<LeftPages>>,
    graph: Option<BulkBuildPreparation>,
    obligation: BeginObligation<SealedInput, Artifact>,
}

impl PrepareKeys {
    fn new(
        mut obligation: BeginObligation<SealedInput, Artifact>,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Self> {
        let captures = funded_vec(work.owner, obligation.remaining_inputs())
            .map_err(|cause| obligation.fail(cause))?;
        Ok(Self {
            captures: Some((captures, work.owner.storage_lifetime())),
            left: None,
            graph: None,
            obligation,
        })
    }

    fn advance(
        &mut self,
        frame: &SetOpFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<Option<BulkBuildGraph>> {
        if let Some((captures, _)) = self.captures.as_mut() {
            while self.obligation.remaining_inputs() > 0 {
                if step.take(pages.rows(), 1) == 0 {
                    return Ok(None);
                }
                work.control.checkpoint(0)?;
                let input = self
                    .obligation
                    .take_input()?
                    .ok_or_else(|| contract("set operation begin lost a sealed input"))?;
                captures.push(input.capture);
                if let Some(pages) = input.left {
                    let left = self.left.get_or_insert_default();
                    reserve(left, work.owner)?;
                    left.push(pages);
                }
            }
            if step.remaining(pages.rows()) == 0 {
                return Ok(None);
            }
            self.graph = Some(BulkBuildPreparation::new(
                &frame.domain,
                self.captures
                    .take()
                    .expect("original SetOp capture directory"),
                IndexPurpose::KeyIds,
                frame.completion.participants().finalizers,
                NonZeroUsize::MIN,
                work,
            )?);
        }
        self.graph
            .as_mut()
            .expect("original set operation graph preparation")
            .advance(pages, step, work)
    }
}

struct PrepareBitmap {
    keys: Arc<KeySpace>,
    rows: Option<LeftRows>,
    directory: Option<KeyBitmapPreparation>,
}

pub(super) struct FinalizeWorker {
    key_preparation: Option<PrepareKeys>,
    keys: KeyBuildWorker,
    keys_finished: bool,
    bitmap_preparation: Option<PrepareBitmap>,
    bitmap: Option<InitObligation>,
}

impl FinalizeWorker {
    pub(super) fn new(work: &BulkWork<'_>) -> Self {
        Self {
            key_preparation: None,
            keys: KeyBuildWorker::new(work, contract),
            keys_finished: false,
            bitmap_preparation: None,
            bitmap: None,
        }
    }

    #[cfg(test)]
    pub(super) fn worked_on_keys(&self) -> bool {
        self.keys.key_work_facts().1 > 0
    }

    #[cfg(test)]
    pub(super) fn settled_key_build(&self) -> bool {
        self.keys_finished
    }

    pub(super) fn retire(&mut self, frame: &SetOpFrame) -> ExecutionResult<bool> {
        if !frame.retire()? {
            return Ok(false);
        }
        if let Some(preparation) = self.key_preparation.as_mut() {
            preparation.obligation.withdraw_after_demand_released()?;
            self.key_preparation = None;
        }
        self.bitmap_preparation = None;
        if let Some(mut obligation) = self.bitmap.take() {
            obligation.retire()?;
        }
        self.keys.release_retired();
        Ok(true)
    }

    fn fail_preparation(
        &mut self,
        frame: &SetOpFrame,
        cause: ExecutionFailure,
    ) -> ExecutionFailure {
        if self.key_preparation.is_none() && self.bitmap_preparation.is_none() {
            return cause;
        }
        let first = frame
            .completion
            .check()
            .err()
            .unwrap_or_else(|| frame.completion.fail(cause));
        self.bitmap_preparation = None;
        match self.key_preparation.take() {
            Some(mut preparation) => preparation.obligation.fail(first),
            None => first,
        }
    }

    #[cfg(test)]
    pub(super) fn step(
        &mut self,
        frame: &SetOpFrame,
        turn: &mut DriverTurn,
        work: &BulkWork<'_>,
    ) -> ExecutionResult<(NextStep, Option<usize>)> {
        self.step_with_delivery(
            frame,
            turn.pages(),
            &mut StepWork::default(),
            work,
            Default::default(),
        )
    }

    #[cfg(test)]
    pub(super) fn step_with_delivery(
        &mut self,
        frame: &SetOpFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<(NextStep, Option<usize>)> {
        self.step_with_growth(
            frame,
            pages,
            step,
            work,
            publication,
            &mut crate::exec::pipeline::driver_step::GrowthGate::synchronous(publication),
        )
    }

    pub(super) fn step_with_growth(
        &mut self,
        frame: &SetOpFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<(NextStep, Option<usize>)> {
        let observable = frame.completion.observable();
        let generation = observable.generation();
        let result = self.step_active(frame, pages, step, work, publication, gate);
        match result {
            Err(cause)
                if is_cancellation(&cause)
                    && matches!(
                        frame.observe(self.keys_finished),
                        Ok(Phase::Retiring | Phase::Retired)
                    ) =>
            {
                let retired = self
                    .retire(frame)
                    .map_err(|cause| self.fail_preparation(frame, cause))?;
                let next = if retired {
                    NextStep::Finished
                } else {
                    wait(observable, generation)
                };
                Ok((next, None))
            }
            Ok((None, count)) => Ok((wait(observable, generation), count)),
            Ok((Some(next), count)) => Ok((next, count)),
            Err(cause) => Err(self.fail_preparation(frame, cause)),
        }
    }

    fn begin_keys(
        &mut self,
        frame: &SetOpFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<Option<NextStep>> {
        if self.key_preparation.is_none() {
            match frame.inputs.claim_start()? {
                BeginStart::Claimed(obligation) => {
                    self.key_preparation = Some(PrepareKeys::new(obligation, work)?);
                }
                BeginStart::Pending | BeginStart::InProgress => return Ok(None),
                BeginStart::Unavailable => {
                    if frame.completion.remaining_demand()? == RemainingDemand::Released {
                        return Ok(self.retire(frame)?.then_some(NextStep::Finished));
                    }
                    return Err(contract(
                        "set operation build withdrew while demand remains",
                    ));
                }
            }
        }
        let preparation = self
            .key_preparation
            .as_mut()
            .expect("the winning finalizer owns preparation");
        let Some(graph) = preparation.advance(frame, pages, step, work)? else {
            return Ok(Some(NextStep::Runnable));
        };
        let left = preparation.left.take();
        if frame.install_keys(graph, left, &mut preparation.obligation, work, publication)? {
            self.key_preparation = None;
            Ok(Some(NextStep::Runnable))
        } else {
            Ok(self.retire(frame)?.then_some(NextStep::Finished))
        }
    }

    fn prepare_bitmap(
        &mut self,
        frame: &SetOpFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
    ) -> ExecutionResult<Option<NextStep>> {
        let Some(preparation) = self.bitmap_preparation.as_mut() else {
            return Ok(None);
        };
        let keys = Arc::get_mut(&mut preparation.keys)
            .ok_or_else(|| contract("set operation key space escaped before bitmap preparation"))?;
        let limit = pages.rows();
        if !keys.advance(step, limit, work)? {
            return Ok(Some(NextStep::Runnable));
        }
        if let Some(rows) = preparation.rows.as_mut()
            && !rows.advance(step, limit, work)?
        {
            return Ok(Some(NextStep::Runnable));
        }
        if preparation.directory.is_none() {
            if step.remaining(limit) == 0 {
                return Ok(Some(NextStep::Runnable));
            }
            preparation.directory = Some(KeyBitmapPreparation::new(
                frame.bitmap_rows(keys)?,
                frame.completion.participants().finalizers,
                work.owner,
                work.control,
            )?);
        }
        if !preparation
            .directory
            .as_mut()
            .expect("the original bitmap directory")
            .advance(step, limit, work.control)?
        {
            return Ok(Some(NextStep::Runnable));
        }
        let PrepareBitmap {
            keys,
            rows,
            directory,
        } = self
            .bitmap_preparation
            .take()
            .expect("the last original key worker owns preparation");
        let init = directory.expect("the prepared bitmap directory").finish(
            frame.completion.observable(),
            work.owner,
            work.control,
            contract,
        )?;
        if frame.install_bitmap(keys, rows, init, work, publication)? {
            Ok(Some(NextStep::Runnable))
        } else {
            Ok(self.retire(frame)?.then_some(NextStep::Finished))
        }
    }

    fn step_active(
        &mut self,
        frame: &SetOpFrame,
        pages: WorkPages,
        step: &mut StepWork,
        work: &BulkWork<'_>,
        publication: PublicationMemory<'_>,
        gate: &mut crate::exec::pipeline::driver_step::GrowthGate<'_>,
    ) -> ExecutionResult<(Option<NextStep>, Option<usize>)> {
        if frame.completion.remaining_demand()? == RemainingDemand::Released {
            return Ok((self.retire(frame)?.then_some(NextStep::Finished), None));
        }
        let changed = frame.completion.observable();
        match frame.observe(self.keys_finished)? {
            Phase::Published => Ok((Some(NextStep::Finished), None)),
            Phase::Retiring | Phase::Retired => {
                Ok((self.retire(frame)?.then_some(NextStep::Finished), None))
            }
            Phase::Failed(cause) => Err(cause),
            Phase::Collecting => Ok((
                self.begin_keys(frame, pages, step, work, publication)?,
                None,
            )),
            Phase::WaitingForKeyWorkers => Ok((
                self.prepare_bitmap(frame, pages, step, work, publication)?,
                None,
            )),
            Phase::Keys { graph, .. } => {
                let next = match self.keys.step_with_growth(
                    &graph,
                    &changed,
                    pages,
                    step,
                    work,
                    publication,
                    gate,
                )? {
                    KeyWorkerStep::Finished => {
                        drop(graph);
                        self.keys_finished = true;
                        self.bitmap_preparation =
                            frame.finish_keys(work)?.map(|(keys, rows)| PrepareBitmap {
                                keys,
                                rows,
                                directory: None,
                            });
                        self.prepare_bitmap(frame, pages, step, work, publication)?
                    }
                    KeyWorkerStep::Progressed => Some(NextStep::Runnable),
                    KeyWorkerStep::Blocked => None,
                };
                Ok((next, None))
            }
            Phase::Bitmap(bitmap) => {
                if self.bitmap.is_none() {
                    match bitmap.init.claim(work.control)? {
                        BitmapInitClaim::Range(lease) => self.bitmap = Some(lease),
                        BitmapInitClaim::Pending => return Ok((None, None)),
                        BitmapInitClaim::Retired => return Ok((Some(NextStep::Runnable), None)),
                        BitmapInitClaim::Finished => {
                            return match bitmap.init.try_freeze()? {
                                BitmapFreeze::Ready(bits) => Ok((
                                    Some(NextStep::Runnable),
                                    frame.publish(bits, work, publication)?,
                                )),
                                BitmapFreeze::Pending | BitmapFreeze::Frozen => Ok((None, None)),
                                BitmapFreeze::Retired => Ok((Some(NextStep::Runnable), None)),
                            };
                        }
                    }
                }
                let lease = self
                    .bitmap
                    .as_mut()
                    .expect("original bitmap init obligation");
                let limit = pages.words::<u64>().get();
                let Some(words) = NonZeroUsize::new(step.remaining(limit)) else {
                    return Ok((Some(NextStep::Runnable), None));
                };
                let progress = lease.initialize(words, work.control)?;
                step.take(limit, words.get());
                let next = match progress {
                    InitProgress::Initialized => {
                        lease.settle()?;
                        self.bitmap = None;
                        NextStep::Runnable
                    }
                    InitProgress::Retired => {
                        lease.retire()?;
                        self.bitmap = None;
                        NextStep::Runnable
                    }
                    InitProgress::Progressed => NextStep::Runnable,
                };
                Ok((Some(next), None))
            }
        }
    }
}
