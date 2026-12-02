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
            driver_step::DriverStep,
            input::PreparedInput,
            operator::{
                EncodedValueOccurrence, ExitObservation, FinishWatch, InputConstructionFactory,
                InputEncodingPolicy, Operator, OperatorLifecycle,
            },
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

use novarocks_execution_contract::task_execution::domain::ExchangeEdgeId;
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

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
        chunk.retain_shared_accounting();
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
        account: Option<&novarocks_memory::Account>,
    ) -> ExecutionResult<Arc<Self>> {
        use crate::exec::pipeline::driver_step::{check_work, run_work};
        use novarocks_value_arrays::ValueError;

        if readers == 0 || width.get().checked_mul(readers).is_none() {
            return Err(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new(
                    "invalid retained multicast driver and reader geometry",
                ),
            )
            .into());
        }
        let state = run_work(account, || {
            let mut lanes = Vec::new();
            lanes.try_reserve_exact(width.get()).map_err(|source| {
                ExecutionFailure::from_domain(ValueError::Allocation {
                    requested: width.get().saturating_mul(size_of::<Arc<RetainedLane>>()),
                    source,
                })
            })?;
            for _ in 0..width.get() {
                lanes.push(RetainedLane::new(readers)?);
            }
            Ok(Arc::new(Self {
                lanes: lanes.into_boxed_slice(),
            }))
        })?;
        check_work(account)?;
        Ok(state)
    }

    pub(crate) fn append_factory(
        self: &Arc<Self>,
        root_ordinals: Arc<[usize]>,
    ) -> Box<dyn OperatorFactory> {
        Box::new(RetainedAppendFactory {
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
        Box::new(RetainedSourceFactory {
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

struct RetainedAppendFactory {
    state: Arc<RetainedMulticast>,
    root_ordinals: Arc<[usize]>,
}
impl OperatorFactory for RetainedAppendFactory {
    fn name(&self) -> &str {
        "CteRetainedAppend"
    }

    fn is_sink(&self) -> bool {
        true
    }

    fn create(&self, _: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(Transform::hydrating(RetainedAppend {
            lane: self.state.lane(driver_id),
            root_ordinals: Arc::clone(&self.root_ordinals),
            construction: None,
            diagnostics: RetainedDiagnostics::new(driver_id, None, None, self.root_ordinals.len()),
            sealed: false,
            exiting: false,
        }))
    }
}

struct RetainedAppend {
    lane: Arc<RetainedLane>,
    root_ordinals: Arc<[usize]>,
    construction: Option<Arc<dyn InputConstructionFactory>>,
    diagnostics: RetainedDiagnostics,
    sealed: bool,
    exiting: bool,
}
impl InputEncodingPolicy for RetainedAppend {
    fn retains_encoded_path(&self, _: EncodedValueOccurrence<'_>) -> bool {
        true
    }
}
impl SinkKernel for RetainedAppend {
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

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        self.lane.seal();
        self.diagnostics.record(&self.lane, "seal", None);
        self.sealed = true;
        Ok(SinkStep::new(NextStep::Finished, 0))
    }
}
impl OperatorLifecycle for RetainedAppend {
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

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        // Sealing completes this contribution. Readers still own their
        // unread prefix and their independent End.
        if !self.sealed {
            self.cancel();
        }
        Ok(())
    }

    fn observe_exit(&mut self) -> ExitObservation {
        if self.exiting {
            self.diagnostics.observe_cleanup(&self.lane)
        } else {
            ExitObservation::exited()
        }
    }

    fn cancel(&mut self) {
        self.lane.stop();
        self.diagnostics.record(&self.lane, "stopped", None);
        self.exiting = true;
    }

    fn on_driver_failure(&mut self) {
        self.cancel();
    }
}

struct RetainedSourceFactory {
    state: Arc<RetainedMulticast>,
    reader: usize,
    edge: ExchangeEdgeId,
    retained_columns: usize,
}
impl OperatorFactory for RetainedSourceFactory {
    fn name(&self) -> &str {
        "CteRetainedSource"
    }

    fn is_source(&self) -> bool {
        true
    }

    fn create(&self, _: i32, driver_id: i32) -> Box<dyn Operator> {
        Box::new(Source::new(RetainedSource {
            lane: self.state.lane(driver_id),
            reader: self.reader,
            diagnostics: RetainedDiagnostics::new(
                driver_id,
                Some(self.reader),
                Some(self.edge),
                self.retained_columns,
            ),
            pending: None,
            exiting: false,
        }))
    }
}

struct RetainedSource {
    lane: Arc<RetainedLane>,
    reader: usize,
    diagnostics: RetainedDiagnostics,
    pending: Option<RetainedPosition>,
    exiting: bool,
}
impl SourceKernel for RetainedSource {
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
                CleanupProgress::Runnable => NextStep::Yield,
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
                    CleanupProgress::Runnable => NextStep::Yield,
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
impl OperatorLifecycle for RetainedSource {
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

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.pending = None;
        self.exiting = true;
        self.lane.withdraw(self.reader)?;
        self.diagnostics.record(&self.lane, "withdraw", None);
        Ok(())
    }

    fn observe_exit(&mut self) -> ExitObservation {
        if self.exiting {
            self.diagnostics.observe_cleanup(&self.lane)
        } else {
            ExitObservation::exited()
        }
    }

    fn cancel(&mut self) {
        self.lane.stop();
        self.diagnostics.record(&self.lane, "stopped", None);
    }

    fn on_driver_failure(&mut self) {
        self.cancel();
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
        novarocks_execution_contract::TaskIdentity,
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
                novarocks_failpoint::observation_marker::EXCHANGE_CTE_RETAINED,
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

    fn observe_cleanup(&self, lane: &RetainedLane) -> ExitObservation {
        match self.cleanup_turn(lane).progress {
            CleanupProgress::Idle => ExitObservation::exited(),
            CleanupProgress::Runnable => {
                ExitObservation::pending(FinishWatch::RecheckAfter(Duration::ZERO))
            }
            CleanupProgress::Busy { .. } => {
                ExitObservation::pending(FinishWatch::Notify(lane.cleanup_events()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        exec::pipeline::{
            input::RawInput,
            operator::{ExitObservation, ExitProgress, FinishWatch, OperatorLifecycle},
            shape::{
                ControlStep, SinkKernel, SinkStep, StepOperator, Transform,
                fanout::test_support::{context, prepare, typed_i32, until_wait_or_input},
            },
            step::{InputResult, NextStep},
        },
        runtime::observable::Observable,
    };
    use arrow::array::Int32Array;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };

    #[derive(Default)]
    struct BranchFacts {
        observable: Arc<Observable>,
        rows: Mutex<Vec<i32>>,
        withdrawn: AtomicBool,
        may_exit: AtomicBool,
        exit_started: AtomicBool,
        closes: AtomicUsize,
        ends: AtomicUsize,
        activation_failure: Option<ExecutionFailure>,
    }

    impl BranchFacts {
        fn withdraw(&self) {
            self.withdrawn.store(true, Ordering::Release);
            self.observable.notify_observers();
        }

        fn finish_exit(&self) {
            self.may_exit.store(true, Ordering::Release);
            self.observable.notify_observers();
        }
    }

    struct Branch(Arc<BranchFacts>);

    impl OperatorLifecycle for Branch {
        fn name(&self) -> &str {
            "Multicast branch fixture"
        }

        fn activate(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
            if let Some(failure) = &self.0.activation_failure {
                state.error_state().set_error(failure.clone());
            }
            Ok(())
        }

        fn begin_exit(&mut self) -> ExecutionResult<()> {
            self.0.exit_started.store(true, Ordering::Release);
            Ok(())
        }

        fn observe_exit(&mut self) -> ExitObservation {
            if self.0.exit_started.load(Ordering::Acquire)
                && !self.0.may_exit.load(Ordering::Acquire)
            {
                ExitObservation::pending(FinishWatch::Notify(self.0.observable.clone()))
            } else {
                ExitObservation::exited()
            }
        }

        fn close(&mut self) -> ExecutionResult<()> {
            assert!(self.0.may_exit.load(Ordering::Acquire));
            assert_eq!(self.0.closes.fetch_add(1, Ordering::AcqRel), 0);
            Ok(())
        }
    }

    impl InputEncodingPolicy for Branch {}

    impl SinkKernel for Branch {
        fn control_observable(&self) -> Option<Arc<Observable>> {
            Some(self.0.observable.clone())
        }

        fn poll_control(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
            Ok(if self.0.withdrawn.load(Ordering::Acquire) {
                ControlStep::Withdrawn
            } else {
                ControlStep::Active
            })
        }

        fn consume(
            &mut self,
            _: &mut DriverStep<'_>,
            input: PreparedInput,
        ) -> ExecutionResult<SinkStep> {
            let chunk = input.into_uncovered_chunk()?;
            let values = chunk.columns()[0]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            self.0
                .rows
                .lock()
                .unwrap()
                .extend(values.values().iter().copied());
            Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
        }

        fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
            self.0.ends.fetch_add(1, Ordering::AcqRel);
            self.0.finish_exit();
            Ok(SinkStep::new(NextStep::Finished, 0))
        }
    }

    fn fanout<const N: usize>(facts: &[Arc<BranchFacts>; N]) -> Fanout<MulticastRouter> {
        let branches = facts
            .iter()
            .map(|branch| {
                Box::new(Transform::hydrating(Branch(branch.clone()))) as Box<dyn Operator>
            })
            .collect();
        let mut fanout = Fanout::new(
            NAME.into(),
            branches,
            MulticastRouter { branch_count: N },
            None,
        );
        prepare(&mut fanout);
        assert!(matches!(
            until_wait_or_input(&mut fanout),
            NextStep::NeedInput
        ));
        fanout
    }

    fn send(fanout: &mut Fanout<MulticastRouter>, rows: Vec<i32>) {
        assert!(matches!(
            context(|ctx| fanout.try_push(ctx, RawInput::for_test(typed_i32(rows)))),
            InputResult::Accepted(Ok(_)),
        ));
        assert!(matches!(until_wait_or_input(fanout), NextStep::NeedInput));
    }

    #[test]
    fn withdrawn_branch_exits_while_sibling_keeps_its_input_and_end() {
        let abandoned = Arc::new(BranchFacts::default());
        let surviving = Arc::new(BranchFacts::default());
        let mut fanout = fanout(&[abandoned.clone(), surviving.clone()]);
        send(&mut fanout, vec![3, 5, 3]);
        assert_eq!(abandoned.rows.lock().unwrap().as_slice(), &[3, 5, 3]);
        abandoned.withdraw();
        assert!(matches!(
            context(|ctx| fanout.poll_control(ctx)).unwrap(),
            ControlStep::Runnable,
        ));
        let mut pending = false;
        fanout
            .visit_exits(&mut |exit| pending |= matches!(exit.progress, ExitProgress::Pending(_)));
        assert!(pending);
        assert_eq!(abandoned.closes.load(Ordering::Acquire), 0);

        assert!(matches!(
            until_wait_or_input(&mut fanout),
            NextStep::NeedInput
        ));
        send(&mut fanout, vec![-7, 9]);
        abandoned.finish_exit();
        fanout.visit_exits(&mut |_| {});
        assert_eq!(abandoned.closes.load(Ordering::Acquire), 1);
        assert_eq!(abandoned.rows.lock().unwrap().as_slice(), &[3, 5, 3]);
        assert_eq!(surviving.rows.lock().unwrap().as_slice(), &[3, 5, 3, -7, 9]);

        context(|ctx| fanout.finish(ctx)).unwrap();
        assert!(matches!(
            until_wait_or_input(&mut fanout),
            NextStep::Finished
        ));
        assert!(matches!(
            context(|ctx| fanout.poll_control(ctx)).unwrap(),
            ControlStep::Active,
        ));
        assert_eq!(abandoned.ends.load(Ordering::Acquire), 0);
        assert_eq!(surviving.ends.load(Ordering::Acquire), 1);
        fanout.begin_exit().unwrap();
        fanout.visit_exits(&mut |_| {});
        assert_eq!(surviving.closes.load(Ordering::Acquire), 1);
    }

    #[test]
    fn a_wide_fanout_resumes_its_budgeted_control_and_delivery() {
        let branches: [Arc<BranchFacts>; 65] =
            std::array::from_fn(|_| Arc::new(BranchFacts::default()));
        let mut fanout = fanout(&branches);
        assert!(matches!(
            context(|ctx| fanout.poll_control(ctx)).unwrap(),
            ControlStep::Runnable,
        ));
        assert!(matches!(
            context(|ctx| fanout.drive(ctx)).unwrap().next,
            NextStep::Yield,
        ));
        assert!(matches!(
            context(|ctx| fanout.poll_control(ctx)).unwrap(),
            ControlStep::Active,
        ));
        assert!(matches!(
            until_wait_or_input(&mut fanout),
            NextStep::NeedInput
        ));

        assert!(matches!(
            context(|ctx| fanout.try_push(ctx, RawInput::for_test(typed_i32(vec![2, 7])))),
            InputResult::Accepted(Ok(_)),
        ));
        let mut admitted = false;
        for _ in 0..(branches.len() * 8) {
            if matches!(
                context(|ctx| fanout.drive(ctx)).unwrap().next,
                NextStep::NeedInput
            ) {
                admitted = true;
                break;
            }
        }
        assert!(admitted);
        for branch in &branches {
            assert_eq!(branch.rows.lock().unwrap().as_slice(), &[2, 7]);
        }
    }

    #[test]
    fn cte_retained_lanes_allow_coupled_end_before_the_reader_pulls() {
        let state = RetainedMulticast::prepare(NonZeroUsize::new(2).unwrap(), 1, None).unwrap();
        let append = state.append_factory(Arc::from([0]));
        let reader = state.reader_factory(0, ExchangeEdgeId::from_physical_ordinal(4).unwrap(), 1);
        let branches: [Arc<BranchFacts>; 2] = std::array::from_fn(|_| Arc::default());

        for (lane, branch) in branches.iter().enumerate() {
            let coupled =
                Box::new(Transform::hydrating(Branch(branch.clone()))) as Box<dyn Operator>;
            let mut producer = Fanout::new(
                NAME.into(),
                vec![coupled, append.create(2, lane as i32)],
                MulticastRouter { branch_count: 2 },
                None,
            );
            prepare(&mut producer);
            assert!(matches!(
                until_wait_or_input(&mut producer),
                NextStep::NeedInput
            ));
            if lane == 0 {
                send(&mut producer, vec![5, 8]);
                send(&mut producer, vec![13, 5]);
            }
            context(|ctx| producer.finish(ctx)).unwrap();
            assert!(matches!(
                until_wait_or_input(&mut producer),
                NextStep::Finished
            ));
            assert_eq!(branch.ends.load(Ordering::Acquire), 1);
            producer.begin_exit().unwrap();
            producer.visit_exits(&mut |_| {});
        }

        assert_eq!(branches[0].rows.lock().unwrap().as_slice(), &[5, 8, 13, 5]);
        assert!(branches[1].rows.lock().unwrap().is_empty());
        assert_eq!(state.lane(0).snapshot(Some(0)).unwrap().reader_lag, Some(2));
        assert_eq!(state.lane(1).snapshot(Some(0)).unwrap().reader_lag, Some(0));

        let mut populated = reader.create(2, 0);
        let mut empty = reader.create(2, 1);
        let mut forwarded = Vec::new();
        for remaining in [2, 1] {
            let step = context(|ctx| populated.drive(ctx)).unwrap();
            let batch = step.output.unwrap();
            assert_eq!(
                state.lane(0).snapshot(Some(0)).unwrap().reader_lag,
                Some(remaining)
            );
            assert!(matches!(step.next, NextStep::Runnable));
            let array = batch.columns()[0]
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap();
            forwarded.extend_from_slice(array.values());
        }
        assert_eq!(forwarded, vec![5, 8, 13, 5]);
        for source in [&mut populated, &mut empty] {
            let step = context(|ctx| source.drive(ctx)).unwrap();
            assert!(matches!(step.next, NextStep::Finished));
            assert!(step.output.is_none());
            source.begin_exit().unwrap();
            assert!(matches!(
                source.observe_exit().progress,
                ExitProgress::Exited
            ));
        }
        assert_eq!(state.lane(0).snapshot(None).unwrap().cursor_capacity, 0);
        assert_eq!(state.lane(1).snapshot(None).unwrap().cursor_capacity, 0);
    }

    #[test]
    fn cte_retained_exit_yields_to_a_sibling_on_the_same_worker() {
        use crate::exec::pipeline::{
            driver::PipelineDriver,
            driver_step::TurnWork,
            global_driver_executor::{
                DriverGroupCompletion, DriverGroupStoppedFact, DriverRunner, GlobalDriverExecutor,
                completion_custody::Callback,
            },
            task_context::TaskContext,
        };
        use crate::runtime::query_memory::QueryMemoryBinding;
        use novarocks_functions::KernelFailure;
        use novarocks_memory::{AuthorityConfig, ExternalRef, MemoryAuthority};
        use novarocks_types::{AttemptId, QueryExecutionId, QueryId};
        use std::{num::NonZeroU64, sync::mpsc};

        #[derive(Clone, Copy, Debug, Eq, PartialEq)]
        enum SiblingStep {
            Output,
            Exit,
        }

        struct Sibling {
            lane: Arc<RetainedLane>,
            first_step: Option<mpsc::Sender<(SiblingStep, u64, usize)>>,
        }
        impl Sibling {
            fn record(&mut self, step: SiblingStep) -> ExecutionResult<()> {
                if let Some(first_step) = self.first_step.take() {
                    let generation = self.lane.cleanup_events().generation();
                    let remaining = self.lane.snapshot(None)?.queued_batches;
                    let _ = first_step.send((step, generation, remaining));
                }
                Ok(())
            }
        }
        impl OperatorLifecycle for Sibling {
            fn name(&self) -> &str {
                "Retained cleanup sibling"
            }

            fn begin_exit(&mut self) -> ExecutionResult<()> {
                self.record(SiblingStep::Exit)
            }
        }
        impl SourceKernel for Sibling {
            fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
                self.record(SiblingStep::Output)?;
                Ok(StepResult::new(None, NextStep::Finished, 0))
            }
        }

        // The lane's physical cleanup quantum is much smaller than this
        // backlog. Use one worker and put both original Task slots on the
        // same FIFO so their relative execution needs no timing assumption.
        const BACKLOG: usize = 512;
        let timeout = Duration::from_secs(5);
        for (ordinal, cancel) in [false, true].into_iter().enumerate() {
            let fixture_id = 43_000 + ordinal as i64;
            let authority = Arc::new(
                MemoryAuthority::new(AuthorityConfig::new(1 << 30, 1 << 29, 1 << 29)).unwrap(),
            );
            let account = authority
                .create_governed_work(ExternalRef::NONE, NonZeroU64::new(1 << 22).unwrap())
                .unwrap();
            let execution = QueryExecutionId::new(
                QueryId::new(fixture_id, fixture_id),
                AttemptId::new(1).unwrap(),
            )
            .unwrap();
            let binding = QueryMemoryBinding::try_new(execution, authority, account).unwrap();
            let runtime = Arc::new(RuntimeState::default().with_query_memory(Some(binding)));
            let control = runtime.error_state();
            let work = runtime.query_delivery_account().unwrap();
            let state = RetainedMulticast::prepare(NonZeroUsize::MIN, 1, Some(work)).unwrap();
            let lane = state.lane(0);
            {
                let input = typed_i32(vec![5, 8]);
                let mut turn = TurnWork::new(NonZeroU64::MIN, 64);
                let mut conversions = Default::default();
                let mut step = DriverStep::new(&control, &mut turn, &mut conversions)
                    .with_delivery_account(Some(work));
                for _ in 0..BACKLOG {
                    assert!(lane.append(&input, &[0], None, &mut step).unwrap());
                }
            }
            let before = lane.cleanup_events().generation();
            assert_eq!(lane.snapshot(Some(0)).unwrap().reader_lag, Some(BACKLOG));
            // Leave the lane open. The original exit continuations must
            // finish cleanup without another input, grant, or producer End.
            let failure = cancel.then(|| ExecutionFailure::from(KernelFailure::Cancelled));
            let branch = Arc::new(BranchFacts {
                activation_failure: failure.clone(),
                ..BranchFacts::default()
            });
            if !cancel {
                branch.withdraw();
            }
            branch.finish_exit();

            let task_key = Some((fixture_id, fixture_id + 1));
            let context = Arc::new(TaskContext::new(
                None,
                runtime.clone(),
                task_key,
                None,
                None,
                None,
            ));
            let completion = DriverGroupCompletion::new_prepared(2, control);
            let (stopped_tx, stopped_rx) = mpsc::channel();
            let mut finisher: Option<Callback<DriverGroupStoppedFact>> =
                Some(Box::new(move |stopped| {
                    stopped_tx.send(stopped.clone()).is_ok()
                }));
            completion.bind_resources_finisher(&mut finisher).unwrap();
            let runner = |id, operators| {
                DriverRunner::new(
                    PipelineDriver::new(id, operators, None, Vec::new(), runtime.clone(), task_key),
                    completion.clone(),
                    context.clone(),
                    timeout,
                )
            };

            let (sibling_tx, sibling_rx) = mpsc::channel();
            let sibling = Source::new(Sibling {
                lane: lane.clone(),
                first_step: Some(sibling_tx),
            });
            let reader =
                state.reader_factory(0, ExchangeEdgeId::from_physical_ordinal(4).unwrap(), 1);
            let executor = GlobalDriverExecutor::new(1);
            assert!(executor.submit(vec![
                runner(
                    0,
                    vec![
                        reader.create(1, 0),
                        Box::new(Transform::hydrating(Branch(branch.clone())))
                    ],
                ),
                runner(1, vec![Box::new(sibling)]),
            ]));

            let (step, generation, remaining) = sibling_rx
                .recv_timeout(timeout)
                .expect("same-worker sibling ran");
            assert_eq!(
                step,
                if cancel {
                    SiblingStep::Exit
                } else {
                    SiblingStep::Output
                }
            );
            assert!(
                generation > before,
                "cleanup made progress before the sibling"
            );
            assert!(
                (1..BACKLOG).contains(&remaining),
                "sibling ran with {remaining} batches still retained"
            );

            let stopped = stopped_rx
                .recv_timeout(timeout)
                .expect("original Task drivers stopped");
            assert_eq!(stopped.conclusion(), failure.map_or(Ok(()), Err));
            assert!(lane.cleanup_events().generation() > generation);
            let settled = lane.snapshot(None).unwrap();
            assert_eq!(settled.queued_batches, 0);
            assert_eq!(settled.directory_capacity, 0);
            assert_eq!(settled.cursor_capacity, 0);
            assert!(branch.rows.lock().unwrap().is_empty());
            executor.shutdown().unwrap();
        }
    }

    #[test]
    fn all_destinations_withdrawing_retires_upstream_without_end() {
        let first = Arc::new(BranchFacts::default());
        let second = Arc::new(BranchFacts::default());
        let mut fanout = fanout(&[first.clone(), second.clone()]);
        send(&mut fanout, vec![1]);
        first.withdraw();
        second.withdraw();
        assert!(matches!(
            context(|ctx| fanout.poll_control(ctx)).unwrap(),
            ControlStep::Withdrawn,
        ));
        for branch in [&first, &second] {
            assert_eq!(branch.ends.load(Ordering::Acquire), 0);
            branch.finish_exit();
        }
        fanout.visit_exits(&mut |_| {});
        assert_eq!(first.closes.load(Ordering::Acquire), 1);
        assert_eq!(second.closes.load(Ordering::Acquire), 1);
    }
}
