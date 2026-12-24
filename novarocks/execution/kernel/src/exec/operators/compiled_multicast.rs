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

//! A relational multicast shares its root input across independent stream sinks.
//! Partitioning, projection and sender completion remain owned by each child.

// Design: ADR-0269 (docs/adr/ADR-0269-cte-multicast-freezes-exact-branches.md)

use super::cte_retained::{
    CleanupProgress, CleanupTurn, RetainedLane, RetainedPosition, RetainedRead,
};

use crate::{
    exec::{
        chunk::Chunk,
        pipeline::{
            driver_step::{DriverStep, WorkPages},
            input::PreparedInput,
            operator::{
                EncodedValueOccurrence, ExitReason, InputConstructionFactory, InputEncodingPolicy,
                Operator, OperatorLifecycle,
            },
            operator_exit::ExitWait,
            operator_factory::OperatorFactory,
            shape::{
                ControlStep, SinkKernel, SinkStep, Source, SourceKernel, Transform,
                fanout::{Fanout, FanoutRouter, RouteStep},
            },
            step::{NextStep, StepResult, WaitFact, WaitReason},
        },
    },
    runtime::{
        observable::Observable,
        profile::OperatorProfiles,
        runtime_state::RuntimeState,
        task::{ExecutionFailure, ExecutionResult},
    },
};

use novarocks_execution_types::task_execution::domain::ExchangeEdgeId;
use std::{
    num::NonZeroUsize,
    sync::Arc,
    task::{Context, Poll},
};

const NAME: &str = "CompiledMulticast";

pub(crate) struct CompiledMulticastFactory {
    branches: Vec<Box<dyn OperatorFactory>>,
}

impl CompiledMulticastFactory {
    pub(crate) fn new(branches: Vec<Box<dyn OperatorFactory>>) -> Self {
        Self { branches }
    }
}

impl OperatorFactory for CompiledMulticastFactory {
    fn name(&self) -> &str {
        NAME
    }

    fn is_sink(&self) -> bool {
        true
    }

    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        for branch in &self.branches {
            branch.bind_pipeline_dop(dop)?;
        }
        Ok(())
    }

    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(Fanout::new(
            NAME.into(),
            self.branches
                .iter()
                .map(|branch| branch.create(dop, driver_id))
                .collect(),
            MulticastRouter {
                branch_count: self.branches.len(),
            },
            None,
        ))
    }
}

struct MulticastRouter {
    branch_count: usize,
}

struct MulticastCursor {
    chunk: Chunk,
    next_branch: usize,
}

impl InputEncodingPolicy for MulticastRouter {
    fn retains_encoded_path(&self, _: EncodedValueOccurrence<'_>) -> bool {
        // Each child applies its own installed encoding policy.
        true
    }
}

impl FanoutRouter for MulticastRouter {
    type Cursor = MulticastCursor;

    fn begin(
        &mut self,
        input: PreparedInput,
        _: &dyn InputConstructionFactory,
        _: &mut DriverStep<'_>,
    ) -> ExecutionResult<Self::Cursor> {
        let chunk = input.into_uncovered_chunk()?;

        Ok(MulticastCursor {
            chunk,
            next_branch: 0,
        })
    }

    fn advance(
        &mut self,
        cursor: &mut Self::Cursor,
        _: &dyn InputConstructionFactory,
        _: &mut DriverStep<'_>,
    ) -> ExecutionResult<RouteStep> {
        if cursor.next_branch == self.branch_count {
            return Ok(RouteStep::Finished);
        }
        let branch = cursor.next_branch;
        cursor.next_branch += 1;
        Ok(RouteStep::Input {
            branch,
            chunk: cursor.chunk.clone(),
        })
    }

    fn accepts_branch(&self, _: usize) -> bool {
        true
    }
}

/// One ordered lane per original root driver, visited at that same width by
/// each independent retained sender.
pub(crate) struct RetainedMulticast {
    lanes: Box<[Arc<RetainedLane>]>,
}

impl RetainedMulticast {
    pub(crate) fn prepare(
        width: NonZeroUsize,
        readers: usize,
        pages: WorkPages,
        memory: Option<&crate::runtime::query_memory::QueryMemoryBinding>,
    ) -> ExecutionResult<Arc<Self>> {
        use novarocks_value_arrays::ValueError;

        if readers == 0 || width.get().checked_mul(readers).is_none() {
            return Err(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new(
                    "invalid retained multicast driver and reader geometry",
                ),
            )
            .into());
        }
        let prepare = || {
            let mut lanes = Vec::new();
            lanes.try_reserve_exact(width.get()).map_err(|source| {
                ExecutionFailure::from_domain(ValueError::Allocation {
                    requested: width.get().saturating_mul(size_of::<Arc<RetainedLane>>()),
                    source,
                })
            })?;
            let cleanup_rows = NonZeroUsize::new(pages.rows()).expect("positive Task work page");
            for _ in 0..width.get() {
                lanes.push(RetainedLane::new(readers, cleanup_rows)?);
            }
            Ok(Arc::new(Self {
                lanes: lanes.into_boxed_slice(),
            }))
        };
        if let Some(memory) = memory {
            let state = memory.run_attributed(prepare)??;
            memory.check_publication()?;
            Ok(state)
        } else {
            prepare()
        }
    }

    pub(crate) fn append_factory(
        self: &Arc<Self>,
        root_ordinals: Arc<[usize]>,
    ) -> Box<dyn OperatorFactory> {
        Box::new(RetainedAppendOperatorFactory {
            state: Arc::clone(self),
            root_ordinals,
        })
    }

    pub(crate) fn reader_factory(
        self: &Arc<Self>,
        reader: usize,
        edge: ExchangeEdgeId,
        retained_columns: usize,
    ) -> Box<dyn OperatorFactory> {
        Box::new(RetainedSourceOperatorFactory {
            state: Arc::clone(self),
            reader,
            edge,
            retained_columns,
        })
    }

    fn lane(&self, driver_id: i32) -> Arc<RetainedLane> {
        Arc::clone(&self.lanes[usize::try_from(driver_id).expect("pipeline-local driver ordinal")])
    }
}

struct RetainedAppendOperatorFactory {
    state: Arc<RetainedMulticast>,
    root_ordinals: Arc<[usize]>,
}
impl OperatorFactory for RetainedAppendOperatorFactory {
    fn name(&self) -> &str {
        "CteRetainedAppend"
    }

    fn is_sink(&self) -> bool {
        true
    }

    fn create(&self, _: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(RetainedAppendOperator {
            lane: self.state.lane(driver_id),
            root_ordinals: Arc::clone(&self.root_ordinals),
            construction: None,
            diagnostics: RetainedDiagnostics::new(driver_id, None, None, self.root_ordinals.len()),
            sealed: false,
            stopped: false,
            exit_wait: ExitWait::default(),
        }))
    }
}

struct RetainedAppendOperator {
    lane: Arc<RetainedLane>,
    root_ordinals: Arc<[usize]>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    diagnostics: RetainedDiagnostics,
    sealed: bool,
    stopped: bool,
    exit_wait: ExitWait,
}
impl InputEncodingPolicy for RetainedAppendOperator {
    fn retains_encoded_path(&self, _: EncodedValueOccurrence<'_>) -> bool {
        true
    }
}
impl SinkKernel for RetainedAppendOperator {
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.lane.demand_events())
    }

    fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        Ok(if self.lane.has_demand() {
            ControlStep::Active
        } else {
            ControlStep::Withdrawn
        })
    }

    fn consume(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_uncovered_chunk()?;
        let publication = self.lane.append(
            &chunk,
            &self.root_ordinals,
            self.construction.as_deref(),
            ctx,
        );
        match &publication {
            Ok(true) => self.diagnostics.record(&self.lane, "append", None),
            Err(_) => self.diagnostics.record(&self.lane, "publish_refused", None),
            Ok(false) => {}
        }
        let rows = if publication? { chunk.len() as u64 } else { 0 };
        Ok(SinkStep::new(NextStep::NeedInput, rows))
    }

    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        ctx.check_publication()?;
        self.lane.seal();
        self.diagnostics.record(&self.lane, "seal", None);
        self.sealed = true;
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}
impl OperatorLifecycle for RetainedAppendOperator {
    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.construction = Some(factory);
    }

    fn name(&self) -> &str {
        "CteRetainedAppend"
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        self.diagnostics.set_profile(profiles);
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.diagnostics.bind(state);
        Ok(())
    }

    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        // Sealing completes this contribution. Readers still own their
        // unread prefix and their independent End.
        if !self.sealed || matches!(reason, ExitReason::Canceled | ExitReason::Failed) {
            self.lane.stop();
            self.diagnostics.record(&self.lane, "stopped", None);
            self.stopped = true;
        }
        Ok(())
    }

    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        if !self.stopped {
            return Poll::Ready(Ok(()));
        }
        self.diagnostics
            .poll_cleanup(&self.lane, &mut self.exit_wait, cx)
    }
}

struct RetainedSourceOperatorFactory {
    state: Arc<RetainedMulticast>,
    reader: usize,
    edge: ExchangeEdgeId,
    retained_columns: usize,
}
impl OperatorFactory for RetainedSourceOperatorFactory {
    fn name(&self) -> &str {
        "CteRetainedSource"
    }

    fn is_source(&self) -> bool {
        true
    }

    fn create(&self, _: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(Source::new(RetainedSourceOperator {
            lane: self.state.lane(driver_id),
            reader: self.reader,
            diagnostics: RetainedDiagnostics::new(
                driver_id,
                Some(self.reader),
                Some(self.edge),
                self.retained_columns,
            ),
            pending: None,
            exit_wait: ExitWait::default(),
        }))
    }
}

struct RetainedSourceOperator {
    lane: Arc<RetainedLane>,
    reader: usize,
    diagnostics: RetainedDiagnostics,
    pending: Option<RetainedPosition>,
    exit_wait: ExitWait,
}
impl SourceKernel for RetainedSourceOperator {
    fn source_drain(&mut self) -> ExecutionResult<crate::exec::pipeline::shape::SourceDrain> {
        if self.pending.is_some() {
            return Ok(crate::exec::pipeline::shape::SourceDrain::Settle);
        }
        self.lane.observe_drain(self.reader)
    }

    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        ctx.checkpoint()?;
        // The previous output has cleared the local edge, including any
        // receiver-side admission deferral, before the next normal pull.
        if let Some(position) = self.pending.take() {
            self.lane.acknowledge(self.reader, position)?;
        }
        let cleanup = self.diagnostics.cleanup_turn(&self.lane);
        if ctx.drains_source() {
            let next = match cleanup.progress {
                CleanupProgress::Runnable => NextStep::Runnable,
                _ => NextStep::Runnable,
            };
            return Ok(StepResult::new(None, next, 0));
        }
        Ok(match self.lane.read(self.reader)? {
            RetainedRead::Batch { position, chunk } => {
                self.pending = Some(position);
                self.diagnostics.record(&self.lane, "read", None);
                StepResult::new(Some(chunk), NextStep::Runnable, 0)
            }
            RetainedRead::Pending { generation } => {
                let next = match cleanup.progress {
                    CleanupProgress::Runnable => NextStep::Runnable,
                    _ => NextStep::Wait(WaitFact {
                        reason: WaitReason::Input,
                        observable: self.lane.events(),
                        observed_generation: generation,
                        deadline: None,
                    }),
                };
                StepResult::new(None, next, 0)
            }
            RetainedRead::End | RetainedRead::Stopped => {
                StepResult::new(None, NextStep::Finished, 0)
            }
        })
    }
}
impl OperatorLifecycle for RetainedSourceOperator {
    fn name(&self) -> &str {
        "CteRetainedSource"
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        profiles.unique.counter_set_unit(
            "RetainedEdge",
            i64::from(self.diagnostics.edge.expect("reader has exact edge").get()),
        );
        self.diagnostics.set_profile(profiles);
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.diagnostics.bind(state);
        Ok(())
    }

    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        self.pending = None;
        if matches!(reason, ExitReason::Canceled | ExitReason::Failed) {
            self.lane.stop();
            self.diagnostics.record(&self.lane, "stopped", None);
        }
        self.lane.withdraw(self.reader)?;
        self.diagnostics.record(&self.lane, "withdraw", None);
        Ok(())
    }

    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        self.diagnostics
            .poll_cleanup(&self.lane, &mut self.exit_wait, cx)
    }
}

struct RetainedDiagnostics {
    lane: i32,
    reader: Option<usize>,
    edge: Option<ExchangeEdgeId>,
    retained_columns: usize,
    profile: Option<OperatorProfiles>,
    #[cfg(novarocks_dev_controls)]
    observation: Option<(
        novarocks_execution_types::TaskIdentity,
        Arc<dyn crate::runtime::exchange::TestEventObserver>,
    )>,
}

impl RetainedDiagnostics {
    fn new(
        lane: i32,
        reader: Option<usize>,
        edge: Option<ExchangeEdgeId>,
        retained_columns: usize,
    ) -> Self {
        Self {
            lane,
            reader,
            edge,
            retained_columns,
            profile: None,
            #[cfg(novarocks_dev_controls)]
            observation: None,
        }
    }

    fn set_profile(&mut self, profiles: OperatorProfiles) {
        profiles
            .unique
            .counter_set_unit("RetainedLane", i64::from(self.lane));
        profiles
            .unique
            .counter_set_unit("RetainedColumns", self.retained_columns as i64);
        self.profile = Some(profiles);
    }

    fn bind(&mut self, _state: &RuntimeState) {
        #[cfg(novarocks_dev_controls)]
        {
            self.observation = _state
                .error_state()
                .task_identity()
                .zip(_state.exchange_test_observer());
        }
    }

    fn record(&self, lane: &RetainedLane, _event: &str, _cleanup: Option<CleanupTurn>) {
        #[cfg(novarocks_dev_controls)]
        let observation = self
            .observation
            .as_ref()
            .filter(|(_, observer)| observer.is_active());
        if self.profile.is_none() {
            #[cfg(novarocks_dev_controls)]
            if observation.is_none() {
                return;
            }
            #[cfg(not(novarocks_dev_controls))]
            return;
        }
        let Ok(snapshot) = lane.snapshot(self.reader) else {
            return;
        };
        let queued_batches = _cleanup.map_or(snapshot.queued_batches, |turn| turn.queued_batches);
        let directory_capacity =
            _cleanup.map_or(snapshot.directory_capacity, |turn| turn.directory_capacity);
        let cursor_capacity =
            _cleanup.map_or(snapshot.cursor_capacity, |turn| turn.cursor_capacity);
        if let Some(profile) = &self.profile {
            for (name, value) in [
                ("RetainedRows", snapshot.queued_rows),
                ("RetainedPublishedRows", snapshot.published_rows),
                ("RetainedBatches", queued_batches as u128),
                ("RetainedSegmentSlots", snapshot.segment_slots as u128),
                ("RetainedDirectoryCapacity", directory_capacity as u128),
                ("RetainedCursorCapacity", cursor_capacity as u128),
            ] {
                profile
                    .unique
                    .counter_set_unit(name, i64::try_from(value).unwrap_or(i64::MAX));
            }
            if let Some(lag) = snapshot.reader_lag {
                profile
                    .unique
                    .counter_set_unit("RetainedReaderLag", lag as i64);
            }
        }
        #[cfg(novarocks_dev_controls)]
        if let Some((task, observer)) = observation {
            let execution = task.query_execution_id();
            let edge = self
                .edge
                .map_or_else(|| "none".into(), |edge| edge.get().to_string());
            observer.observe(&format!(
                "{} execution_id={}:{}:{} source_stage={} source_task={} lane={} edge_id={edge} event={_event} queued_batches={queued_batches} queued_rows={} published_rows={} reader_lag={} removed_batches={} directory_capacity={directory_capacity} cursor_capacity={cursor_capacity} segment_slots={} retained_columns={}",
                novarocks_observation_markers::EXCHANGE_CTE_RETAINED,
                execution.query_id().high(), execution.query_id().low(), execution.attempt_id().get(),
                task.stage_id().get(), task.task_id().get(), self.lane,
                snapshot.queued_rows, snapshot.published_rows, snapshot.reader_lag.unwrap_or(0),
                _cleanup.map_or(0, |turn| turn.removed_batches), snapshot.segment_slots,
                self.retained_columns,
            ));
        }
    }

    fn cleanup_turn(&self, lane: &RetainedLane) -> CleanupTurn {
        let cleanup = lane.cleanup_turn();
        if cleanup.removed_batches != 0
            && let Some(profile) = &self.profile
        {
            profile.unique.counter_add_unit("RetainedCleanupRounds", 1);
            profile
                .unique
                .counter_set_unit("RetainedCleanupRemaining", cleanup.queued_batches as i64);
        }
        // A final turn can release empty directory/cursor storage with no batch.
        if cleanup.removed_batches != 0 || cleanup.released_metadata {
            self.record(lane, "cleanup", Some(cleanup));
        }
        cleanup
    }

    /// Another holder of the lane may be cleaning, and a turn is bounded.
    fn poll_cleanup(
        &self,
        lane: &RetainedLane,
        wait: &mut ExitWait,
        cx: &mut Context<'_>,
    ) -> Poll<ExecutionResult<()>> {
        let mut again = false;
        let exit = wait.poll(&lane.cleanup_events(), cx, || {
            let progress = self.cleanup_turn(lane).progress;
            again = matches!(progress, CleanupProgress::Runnable);
            Ok(matches!(progress, CleanupProgress::Idle))
        });
        if again {
            cx.waker().wake_by_ref();
        }
        exit
    }
}

#[cfg(test)]
mod tests;
