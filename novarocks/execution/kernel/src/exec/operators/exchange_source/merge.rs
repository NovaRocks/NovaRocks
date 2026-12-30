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

//! One driver merges the currently available prefixes. A claimed Unit,
//! confirmed positions and published output have separate lifetimes.
use super::*;
use crate::exec::chunk::{ChunkSchemaRef, value_bytes};
use crate::exec::fragment::error::{FragmentBindingErrorKind, program_binding_failure};
use crate::exec::hash_table::allocation::{AggregateAllocator, AggregateVec};
use crate::exec::operators::compiled_expression::RuntimeKernelControl;
use crate::exec::operators::row_gather::{self, PageGather};
use crate::exec::operators::sort::creation::SortCreation;
use crate::exec::operators::sort::keys::{OrderKey, write_row};
use crate::exec::ordered_merge::{Head, MergePoll, OrderedMerge, Sources};
use crate::exec::pipeline::driver_step::DriverStep;
use crate::exec::pipeline::operator::ExitReason;
use crate::runtime::exchange::{ExchangeReceiverPin, endpoint::MergeHead};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::ExecutionFailure;
use crate::runtime::task_measurements::DataVolume;
use novarocks_execution_types::ExchangeDeliveryRequirement;
use novarocks_functions::{EvaluationCheckpoints, KernelFailure};
use novarocks_local_program::{StaticLayout, StreamOrderingKey};
use novarocks_scalar_types::FunctionValueType;
use novarocks_value_arrays::ordered::Order;
use std::task::{Context, Poll};

pub(super) struct MergeConfig {
    keys: Vec<OrderKey>,
    demand: Option<(usize, usize)>,
    prompt: bool,
    error: Arc<RuntimeErrorState>,
}
impl MergeConfig {
    pub(super) fn bind(
        layout: &StaticLayout,
        order: &[StreamOrderingKey],
        demand: Option<(usize, usize)>,
        prompt: bool,
        error: Arc<RuntimeErrorState>,
    ) -> ExecutionResult<Self> {
        let mut keys = Vec::new();
        keys.try_reserve_exact(order.len())
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for key in order {
            let missing = || {
                program_binding_failure(
                    FragmentBindingErrorKind::MissingAssignment,
                    "merging exchange requires a typed input slot",
                )
            };
            let ordinal = layout.slot_position(key.slot).ok_or_else(missing)?;
            let binding = layout.value_binding_at(ordinal).ok_or_else(missing)?;
            let ty = FunctionValueType::try_from_typed_binding(binding.clone())
                .map_err(ExecutionFailure::from_domain)?;
            keys.push(OrderKey::new(
                ordinal,
                &ty,
                Order {
                    descending: !key.ascending,
                    nulls_first: key.nulls_first,
                },
                &error,
            )?);
        }
        Ok(Self {
            keys,
            demand,
            prompt,
            error,
        })
    }
}

struct Unit {
    through: UnitHandoff,
    chunk: Arc<Chunk>,
    bytes: AggregateVec<u8>,
    offsets: AggregateVec<usize>,
    /// Confirmed rows are a prefix. The bytes of `measured..confirmed` are
    /// added once per step, or before the Unit is released.
    confirmed: usize,
    measured: usize,
}

impl Unit {
    fn measure(&mut self) -> u64 {
        let rows = std::mem::replace(&mut self.measured, self.confirmed)..self.confirmed;
        value_bytes(self.chunk.columns(), rows)
    }

    fn encode(
        &mut self,
        keys: &[OrderKey],
        control: &RuntimeKernelControl,
        ctx: &mut DriverStep<'_>,
    ) -> ExecutionResult<bool> {
        let limit = ctx.pages().rows();
        if ctx.step_work().remaining(limit) == 0 {
            return Ok(false);
        }
        let mut checks = EvaluationCheckpoints::new(control);
        let bound = keys
            .iter()
            .map(|key| key.bind(self.chunk.columns(), &mut checks))
            .collect::<ExecutionResult<Vec<_>>>()?;
        let start = self.offsets.len() - 1;
        let count = ctx.step_work().take(limit, self.chunk.len() - start);
        self.offsets
            .try_reserve(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        for row in start..start + count {
            write_row(&bound, row, &mut self.bytes, &mut checks)?;
            self.offsets.push(self.bytes.len());
        }
        Ok(start + count == self.chunk.len())
    }
}
#[derive(Default)]
struct Cursor {
    first: usize,
    unit: Option<Unit>,
    ended: bool,
    /// Listed in `Merge::advanced` for this step.
    advanced: bool,
}
struct Cursors(Vec<Cursor>);
impl Sources for Cursors {
    fn head(&self, source: usize, position: usize) -> Head<'_> {
        let cursor = &self.0[source];
        if cursor.ended {
            return Head::End;
        }
        let Some(unit) = &cursor.unit else {
            return Head::Pending;
        };
        let row = position - cursor.first;
        let Some(&end) = unit.offsets.get(row + 1) else {
            return Head::Pending;
        };
        Head::Key(&[], &unit.bytes[unit.offsets[row]..end])
    }
}

/// Only a cursor without a head can make intake useful. A queued successor
/// of a live cursor cannot wake the merger past another source's gap.
enum Progress {
    Intake(usize),
    End(usize),
    Compare,
    Flush,
    Wait(WaitFact),
    Exhausted,
}

struct Merge {
    pin: ExchangeReceiverPin,
    schema: ChunkSchemaRef,
    core: OrderedMerge,
    cursors: Cursors,
    missing: VecDeque<usize>,
    /// Sources whose live Unit has rows confirmed but not measured yet.
    advanced: Vec<usize>,
    live: usize,
    encoding: Option<usize>,
    page: PageGather,
    through: Vec<UnitHandoff>,
    skip: u64,
    take: Option<u64>,
}

pub(super) struct MergeSource {
    name: String,
    endpoint: Arc<ExchangeReceiveEndpoint>,
    binding: MergeBinding,
    progress: Arc<ExchangeReceiverProgress>,
    state: Option<Merge>,
}

struct MergeBinding {
    config: Arc<MergeConfig>,
    policy: ScanOutputPolicy,
    control: RuntimeKernelControl,
    observable: Arc<Observable>,
}

impl MergeSource {
    pub(super) fn new(
        factory: &ExchangeOperatorFactory,
        config: Arc<MergeConfig>,
        observable: Arc<Observable>,
    ) -> Self {
        Self {
            name: factory.name.clone(),
            endpoint: factory.endpoint.clone(),
            binding: MergeBinding {
                policy: factory.output_policy,
                control: RuntimeKernelControl::new(config.error.clone()),
                config,
                observable,
            },
            progress: factory.receiver_progress.clone(),
            state: None,
        }
    }
}

impl OperatorLifecycle for MergeSource {
    fn name(&self) -> &str {
        &self.name
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if self.state.is_some() {
            return Ok(());
        }
        let pin = self.endpoint.consumer()?;
        self.progress.attach_receiver(&pin.observable());
        let factory = pin.construction_factory()?;
        let schema = pin.local_schema()?;
        self.binding.control.bind_construction_factory(factory);
        let count = self.endpoint.sources().len();
        let mut cursors = Vec::new();
        cursors
            .try_reserve_exact(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        cursors.resize_with(count, Cursor::default);
        let mut missing = VecDeque::new();
        missing
            .try_reserve_exact(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        missing.extend(0..count);
        let mut advanced = Vec::new();
        advanced
            .try_reserve_exact(count)
            .map_err(|_| KernelFailure::ResourceExhausted)?;
        pin.record_merge(0, 0);
        self.state = Some(Merge {
            pin,
            schema,
            core: OrderedMerge::shared(count, None)?,
            cursors: Cursors(cursors),
            missing,
            advanced,
            encoding: None,
            live: count,
            page: PageGather::default(),
            through: Vec::new(),
            skip: self.binding.config.demand.map_or(0, |(m, _)| m as u64),
            take: self.binding.config.demand.map(|(_, k)| k as u64),
        });
        Ok(())
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.binding.control.bind_runtime_memory(state);
        Ok(())
    }
    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        self.progress.bind_profile(profiles.unique);
    }
    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        if let Some(state) = &self.state {
            self.progress
                .project_received_bytes(state.pin.received_bytes());
            if matches!(reason, ExitReason::DemandEnded)
                && self.endpoint.delivery() == ExchangeDeliveryRequirement::DemandDriven
            {
                state.pin.end_merge_demand()?;
            }
        }
        Ok(())
    }
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        if let Some(state) = &mut self.state {
            if !state.page.is_empty() {
                state.page = PageGather::default();
            } else if state.cursors.0.pop().is_none() && state.pin.release_retired() {
                self.state = None;
                return Poll::Ready(Ok(()));
            }
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Poll::Ready(Ok(()))
    }
}

#[derive(Default)]
struct Confirmed {
    merged: u64,
    bytes: u64,
    skipped: u64,
}
fn resume() -> StepResult {
    StepResult::new(None, NextStep::Runnable, 0)
}

// Design: ADR-0459 (docs/adr/ADR-0459-merge-ordered-exchange-inputs-before-the-final-window.md)
impl Merge {
    fn progress(
        &self,
        observable: &Arc<Observable>,
        prompt: bool,
        draining: bool,
    ) -> ExecutionResult<Progress> {
        if self.take == Some(0) || self.page.is_empty() && !self.through.is_empty() {
            return Ok(Progress::Flush);
        }
        if self.live == 0 {
            return Ok(if self.page.is_empty() {
                Progress::Exhausted
            } else {
                Progress::Flush
            });
        }
        if self.missing.is_empty() {
            return Ok(Progress::Compare);
        }
        let observed_generation = observable.generation();
        let mut intake = None;
        let mut need_credit = false;
        for (position, &index) in self.missing.iter().enumerate() {
            match self.pin.merge_head(self.pin.endpoint().sources()[index])? {
                MergeHead::End => return Ok(Progress::End(position)),
                MergeHead::Ready if !draining => return Ok(Progress::Intake(position)),
                MergeHead::Ready => intake = Some(position),
                MergeHead::Pending { handoff_needed } => need_credit |= handoff_needed,
            }
        }
        if !self.page.is_empty() && (prompt || need_credit) {
            return Ok(Progress::Flush);
        }
        if let Some(index) = intake {
            return Ok(Progress::Intake(index));
        }
        Ok(Progress::Wait(WaitFact {
            reason: WaitReason::Input,
            observable: observable.clone(),
            observed_generation,
            deadline: None,
        }))
    }

    fn emit(&mut self, control: &RuntimeKernelControl) -> ExecutionResult<StepResult> {
        let output = if self.page.is_empty() {
            None
        } else {
            let creation = SortCreation::new(control.construction_factory()?, &self.schema);
            Some(self.page.finish(&creation, control)?)
        };
        let rows = output.as_ref().map_or(0, |chunk| chunk.len() as u64);
        let through = std::mem::take(&mut self.through);
        let (handoff, next) = if self.take == Some(0) {
            (self.pin.final_handoff(through), NextStep::Finished)
        } else {
            (self.pin.handoff(through), NextStep::Runnable)
        };
        #[cfg(novarocks_dev_controls)]
        let handoff = {
            let endpoint = Arc::clone(self.pin.endpoint());
            handoff.with_observation(move || endpoint.observe_merge("publish", rows, 0))
        };
        Ok(StepResult::new(output, next, rows).with_exchange_handoff(handoff))
    }

    fn finish(&self, ctx: &DriverStep<'_>) -> ExecutionResult<StepResult> {
        if self
            .pin
            .poll_drained_unit_eof(&ctx.kernel_control())?
            .is_none()
        {
            return Ok(resume());
        }
        self.pin.complete_input_consumption()?;
        #[cfg(novarocks_dev_controls)]
        self.pin.endpoint().observe_merge("consumed", 0, 0);
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }

    fn claim(
        &mut self,
        position: usize,
        first: bool,
        ctx: &DriverStep<'_>,
        control: &RuntimeKernelControl,
    ) -> ExecutionResult<bool> {
        let index = self.missing[position];
        let source = self.pin.endpoint().sources()[index];
        let (poll, yield_now) =
            self.pin
                .poll_data_step_unit(Some(source), &ctx.kernel_control(), first)?;
        let unit = match poll {
            ExchangeUnitPoll::Unit(unit) => unit,
            ExchangeUnitPoll::Pending => return Ok(true),
            ExchangeUnitPoll::Finished(_) => {
                return Err(
                    KernelFailure::Internal(novarocks_functions::KernelDiagnostic::new(
                        "merge head disappeared before its exclusive claim",
                    ))
                    .into(),
                );
            }
        };
        #[cfg(novarocks_dev_controls)]
        self.pin.endpoint().observe_unit(
            novarocks_observation_markers::EXCHANGE_MERGE_CLAIM,
            unit.stream,
            unit.sequence,
            || format!(" rows={}", unit.chunk.len()),
        );
        let through = (unit.stream, unit.sequence);
        if unit.chunk.is_empty() {
            self.through
                .try_reserve(1)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            self.through.push(through);
        } else {
            let chunk = Arc::new(row_gather::align(
                unit.chunk,
                &self.schema,
                control.construction_factory()?,
                control,
            )?);
            let allocator = AggregateAllocator(control.state_host());
            let mut offsets = AggregateVec::new_in(allocator.clone());
            offsets
                .try_reserve(1)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            offsets.push(0);
            self.cursors.0[index].unit = Some(Unit {
                chunk,
                through,
                bytes: AggregateVec::new_in(allocator),
                offsets,
                confirmed: 0,
                measured: 0,
            });
            self.encoding = Some(index);
            self.missing
                .swap_remove_front(position)
                .expect("observed ready source");
        }
        Ok(yield_now)
    }

    fn accept(
        &mut self,
        source: usize,
        start: usize,
        count: usize,
        policy: ScanOutputPolicy,
        control: &RuntimeKernelControl,
        confirmed: &mut Confirmed,
    ) -> ExecutionResult<bool> {
        let cursor = &mut self.cursors.0[source];
        let unit = cursor.unit.as_mut().expect("winner has a live Unit");
        let skipped = self.skip.min(count as u64);
        let mut accepted = skipped as usize;
        let mut staged = 0u64;
        let mut full = false;
        while accepted < count && self.take != Some(staged) {
            if !self.page.push(
                &unit.chunk,
                start - cursor.first + accepted,
                policy,
                control,
            )? {
                full = true;
                break;
            }
            accepted += 1;
            staged += 1;
        }
        unit.confirmed = start - cursor.first + accepted;
        let complete = unit.confirmed == unit.chunk.len();
        if !complete && !cursor.advanced {
            cursor.advanced = true;
            self.advanced.push(source);
        }
        if complete {
            confirmed.bytes += unit.measure();
            self.through
                .try_reserve(1)
                .map_err(|_| KernelFailure::ResourceExhausted)?;
            self.through.push(unit.through);
            cursor.first += unit.chunk.len();
            cursor.unit = None;
            self.missing.push_back(source);
        }
        self.core.accept(accepted);
        confirmed.merged += accepted as u64;
        confirmed.skipped += skipped;
        self.skip -= skipped;
        if let Some(take) = &mut self.take {
            *take -= staged;
        }
        Ok(full || self.take == Some(0) || self.page.len() == policy.max_rows.get() as usize)
    }

    /// Rows are confirmed one run at a time, often a single row. Measure each
    /// Unit once per step instead of walking its columns for every run.
    fn measure_advanced(&mut self, confirmed: &mut Confirmed) {
        for source in self.advanced.drain(..) {
            let cursor = &mut self.cursors.0[source];
            cursor.advanced = false;
            if let Some(unit) = &mut cursor.unit {
                confirmed.bytes += unit.measure();
            }
        }
    }

    fn poll(
        &mut self,
        source: &MergeBinding,
        ctx: &mut DriverStep<'_>,
        confirmed: &mut Confirmed,
    ) -> ExecutionResult<StepResult> {
        let limit = ctx.pages().rows();
        let control = &source.control;
        // A data claim that defers grant work always ends its step. The
        // next invocation resumes it once, outside the per-winner loop.
        if self.pin.merge_refill_pending() && self.pin.resume_merge_refill()? {
            return Ok(resume());
        }
        let mut first = true;
        loop {
            control.checkpoint_execution()?;
            if let Some(index) = self.encoding {
                #[cfg(novarocks_dev_controls)]
                if let Some(fact) = ctx.hold_memory_position(
                    crate::runtime::memory_test_control::Position::MergeHead,
                )? {
                    return Ok(StepResult::new(None, NextStep::Wait(fact), 0));
                }
                let unit = self.cursors.0[index]
                    .unit
                    .as_mut()
                    .expect("encoding a claimed Unit");
                if !unit.encode(&source.config.keys, control, ctx)? {
                    return Ok(resume());
                }
                self.encoding = None;
            }
            if ctx.step_work().remaining(limit) == 0 {
                return Ok(resume());
            }
            match self.progress(
                &source.observable,
                source.config.prompt,
                ctx.drains_source(),
            )? {
                Progress::Exhausted => return self.finish(ctx),
                Progress::End(position) => {
                    ctx.step_work().take(limit, 1);
                    let index = self
                        .missing
                        .swap_remove_front(position)
                        .expect("observed missing index");
                    self.cursors.0[index].ended = true;
                    self.live -= 1;
                }
                Progress::Flush => return self.emit(control),
                Progress::Intake(_) if ctx.drains_source() => return Ok(resume()),
                Progress::Intake(position) => {
                    ctx.step_work().take(limit, 1);
                    if self.claim(position, std::mem::replace(&mut first, false), ctx, control)? {
                        return Ok(resume());
                    }
                }
                Progress::Wait(fact) => return Ok(StepResult::new(None, NextStep::Wait(fact), 0)),
                Progress::Compare => match self.core.poll(&self.cursors, ctx.step_work(), limit) {
                    MergePoll::Winner {
                        source: index,
                        start,
                        count,
                    } => {
                        if self.accept(index, start, count, source.policy, control, confirmed)? {
                            return self.emit(control);
                        }
                    }
                    MergePoll::Yield => return Ok(resume()),
                    // A spent cursor re-enters missing before the next comparison.
                    MergePoll::NeedHead(_) | MergePoll::End => {
                        unreachable!("every live cursor has a head")
                    }
                },
            }
        }
    }
}

impl SourceKernel for MergeSource {
    fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
        let state = self
            .state
            .as_ref()
            .ok_or_else(|| ExecutionFailure::from_domain(ExchangeSourceFailure::NotPrepared))?;
        #[cfg(novarocks_dev_controls)]
        state.pin.observe_merge_restriction();
        if state.encoding.is_some() || state.pin.merge_refill_pending() {
            return Ok(SourceDrain::Ready);
        }
        Ok(
            match state.progress(&self.binding.observable, self.binding.config.prompt, true)? {
                Progress::Compare | Progress::End(_) | Progress::Flush => SourceDrain::Ready,
                Progress::Exhausted => SourceDrain::Settle,
                Progress::Intake(_) => SourceDrain::Intake,
                Progress::Wait(fact) => SourceDrain::Wait {
                    fact,
                    retained_work: !state.page.is_empty() || state.live > state.missing.len(),
                },
            },
        )
    }

    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let state = self
            .state
            .as_mut()
            .ok_or_else(|| ExecutionFailure::from_domain(ExchangeSourceFailure::NotPrepared))?;
        let mut confirmed = Confirmed::default();
        let result = state.poll(&self.binding, ctx, &mut confirmed);
        state.measure_advanced(&mut confirmed);
        if confirmed.merged != 0 {
            state.pin.record_merge(confirmed.merged, confirmed.skipped);
        }
        let mut step = result?;
        step.merged_input = Some(DataVolume {
            rows: confirmed.merged,
            bytes: confirmed.bytes,
        });
        Ok(step)
    }
}

#[cfg(test)]
mod tests;
