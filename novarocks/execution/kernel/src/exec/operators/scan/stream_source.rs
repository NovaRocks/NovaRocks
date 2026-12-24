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

//! A scan source driven by the driver itself.
//!
//! The scan's one output stream is polled directly by the driver of the
//! scan pipeline: no scan worker, no output queue. The stream's waker only
//! notifies the source observable the driver parks on, and the observation
//! is tied to the poll: its generation is sampled before the poll, so a wake
//! during or after the poll can never be mistaken for the one the driver
//! already consumed.
//!
//! Each chunk passes the scan's conjuncts, runtime filters and LIMIT in that
//! order before it leaves the scan.

// Design: ADR-0159 (docs/adr/ADR-0159-driver-polled-connector-scan-streams.md)

#[cfg(test)]
use crate::exec::chunk::Chunk;
use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use crate::exec::pipeline::driver_step::ConnectorTurnObservation;
use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::ConnectorTurn;
use tracing::warn;

use super::output_filter::{
    CompiledOrderedOutputFactory, ScanDriverFilter, ScanLimitDecision, ScanOutputFilter,
    record_rows_read, scan_limit_decision,
};
use crate::exec::node::scan::{ScanOp, ScanOutputStream, ScanStreamSource};
use crate::exec::operators::runtime_filter::{CompiledRuntimeFilterConsumers, RuntimeFilterGate};
use crate::exec::pipeline::operator::{
    ExitFailure, ExitObservation, FinishWatch, Operator, forward_observable,
};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::shape::{Source, SourceKernel};
use crate::exec::pipeline::step::{NextStep, StepResult, WaitFact, WaitReason};
use crate::runtime::profile::{OperatorProfiles, ProfileUnit, SCAN_SOURCE_ROWS_READ};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::scan_stream_metrics::{ScanStreamPending, observe_scan_stream_pending};
use crate::runtime::task::io::{NoopTaskEventSink, TaskEventSink};

/// The operator and profile name of a scan source, always carrying the plan
/// node id.
fn scan_source_name(node_id: Option<i32>, op: &dyn ScanOp) -> String {
    let name = op
        .profile_name()
        .unwrap_or_else(|| "ScanSource".to_string());
    if name.contains("plan_node_id=") || name.contains("(id=") {
        return name;
    }
    if let Some(node_id) = node_id {
        // A scan op's profile name template does not carry the plan node id;
        // appending it keeps profile naming consistent.
        return format!("{name} (plan_node_id={node_id})");
    }
    warn!(
        "scan profile name missing plan_node_id and node_id, using plan_node_id=-1: name={}",
        name
    );
    format!("{name} (plan_node_id=-1)")
}

/// Scan runtime-filter waits: the scan-specific timeout, else the general one.
fn scan_runtime_filter_wait_timeout(state: &RuntimeState) -> Duration {
    state
        .runtime_filter_scan_wait_timeout()
        .or_else(|| state.runtime_filter_wait_timeout())
        .unwrap_or(Duration::from_secs(1))
}

/// The waker of a scan stream: it only notifies the scan's source
/// observable, which is what the driver parks on. It never polls anything.
pub(crate) struct SourceReadiness {
    observable: Arc<Observable>,
}

impl SourceReadiness {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            observable: Arc::new(Observable::new()),
        })
    }

    pub(crate) fn observable(&self) -> Arc<Observable> {
        Arc::clone(&self.observable)
    }

    pub(crate) fn generation(&self) -> u64 {
        self.observable.generation()
    }

    pub(crate) fn waker(self: &Arc<Self>) -> Waker {
        Waker::from(Arc::clone(self))
    }
}

impl Wake for SourceReadiness {
    fn wake(self: Arc<Self>) {
        self.observable.notify_observers();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.observable.notify_observers();
    }
}

/// Factory for the scan source of a scan that hands its driver one stream.
pub(crate) struct StreamScanSourceOperatorFactory {
    name: String,

    limit: Option<usize>,
    op: Arc<dyn ScanOp>,
    source: Arc<dyn ScanStreamSource>,
    filter: ScanOutputFilter,
}

impl StreamScanSourceOperatorFactory {
    /// The direct ordered lane owns residual/live/membership/limit before
    /// the original whole-chunk handoff; no downstream residual is installed.
    pub(crate) fn new_compiled_ordered(
        display_id: i32,
        op: Arc<dyn ScanOp>,
        runtime_filters: Option<Arc<CompiledRuntimeFilterConsumers>>,
        ordered: crate::exec::operators::runtime_filter::CompiledOrderedScanFactory,
        residual: Option<crate::exec::operators::compiled_expression::FilterOperatorFactory>,
        limit: Option<usize>,
        host: crate::runtime_filter::OrderedTopNAllocationHost,
        control: crate::exec::operators::compiled_expression::RuntimeKernelControl,
    ) -> Self {
        let mut factory = Self::new_compiled(display_id, op, runtime_filters.clone());
        factory.limit = limit;
        factory.filter = ScanOutputFilter::compiled_ordered(
            runtime_filters,
            CompiledOrderedOutputFactory {
                ordered,
                residual,
                host,
                control,
            },
        );
        factory
    }

    /// Build the source of a compiled Scan (local-compiler output). It owns
    /// no legacy expression arena and no conjunct: a compiled residual runs
    /// as a compiled filter after the source, and a compiled scan has no
    /// scan-level limit. Its blocking membership `runtime_filters`, if any,
    /// gate the first read and filter every chunk by their compiled key
    /// roots; every other chunk the stream delivers is handed downstream as
    /// read.
    pub(crate) fn new_compiled(
        display_id: i32,
        op: Arc<dyn ScanOp>,
        runtime_filters: Option<Arc<CompiledRuntimeFilterConsumers>>,
    ) -> Self {
        let source = op.stream_source();
        Self {
            name: scan_source_name(Some(display_id), op.as_ref()),

            limit: None,
            op,
            source,
            filter: ScanOutputFilter::compiled(runtime_filters),
        }
    }
}

impl OperatorFactory for StreamScanSourceOperatorFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, _driver_id: i32) -> Box<dyn Operator> {
        let readiness = SourceReadiness::new();
        // A scan held at its runtime-filter gate waits on the same stable
        // source observable as a scan waiting for its stream.
        if let Some(blocking) = self.filter.blocking() {
            forward_observable(&blocking.gate_observable(), &readiness.observable());
        }
        Box::new(Source::new(StreamScanSourceOperator {
            name: self.name.clone(),
            limit: self.limit,
            op: Arc::clone(&self.op),
            source: Arc::clone(&self.source),
            stage: StreamStage::Unclaimed,
            page_in_progress: false,
            closing: None,
            termination_started: false,
            readiness,
            connector: None,
            filter: self.filter.for_driver(),
            rows_emitted: 0,
            profiles: None,
            event_sink: Arc::new(NoopTaskEventSink),
            runtime_error: None,

            downstream_paused: false,
            construction: None,
        }))
    }

    fn is_source(&self) -> bool {
        true
    }

    fn counts_task_input(&self) -> bool {
        true
    }
}

enum StreamStage {
    /// Not handed over yet: claimed right before the first poll, once the
    /// runtime-filter gate is open.
    Unclaimed,
    Open(ScanOutputStream),
    /// Delivery ended: end of stream, an error, the scan LIMIT, or a stop.
    Ended,
}

/// The shared driver still asks for this marker; no scan raises it.
enum ScanExitUnwind {}
pub(crate) fn is_scan_exit_unwind(payload: &(dyn std::any::Any + Send)) -> bool {
    payload.is::<ScanExitUnwind>()
}

/// A panic while the scan ends. It is a cleanup error, and the scan has
/// exited all the same.
#[derive(Clone, Copy, Debug)]
enum ScanExitFault {
    CloseConstruction,
    ClosePoll,
    CloseDrop,
    Termination,
    BackpressureRelease,
}
impl std::fmt::Display for ScanExitFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::CloseConstruction => "scan close construction panicked",
            Self::ClosePoll => "scan close future poll panicked",
            Self::CloseDrop => "scan close future destruction panicked",
            Self::Termination => "scan termination hook panicked",
            Self::BackpressureRelease => "scan exit backpressure release panicked",
        })
    }
}
impl std::error::Error for ScanExitFault {}
impl novarocks_failure_types::FailureProjection for ScanExitFault {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
        let code = match self {
            Self::CloseConstruction => 580,
            Self::ClosePoll => 581,
            Self::CloseDrop => 582,
            Self::Termination => 585,
            Self::BackpressureRelease => 586,
        };
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

fn catch_exit_panic<T>(
    fault: ScanExitFault,
    action: impl FnOnce() -> T,
) -> Result<T, ExecutionFailure> {
    catch_unwind(AssertUnwindSafe(action)).map_err(|_| ExecutionFailure::from_domain(fault))
}

struct StreamScanSourceOperator {
    name: String,
    /// Scan-level LIMIT: delivery ends once this many rows were emitted.
    limit: Option<usize>,
    op: Arc<dyn ScanOp>,
    source: Arc<dyn ScanStreamSource>,
    stage: StreamStage,
    page_in_progress: bool,
    /// The close of an ended stream, until it completes.
    closing: Option<BoxFuture<'static, ExecutionResult<()>>>,
    termination_started: bool,
    readiness: Arc<SourceReadiness>,
    connector: Option<(ConnectorTurn, ConnectorTurnObservation)>,
    filter: ScanDriverFilter,
    rows_emitted: usize,
    profiles: Option<OperatorProfiles>,
    event_sink: Arc<dyn TaskEventSink>,
    runtime_error: Option<Arc<RuntimeErrorState>>,
    /// Charges every chunk this source hands downstream to the fragment.
    downstream_paused: bool,
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
}

impl StreamScanSourceOperator {
    /// Ends delivery: the stream is closed, which stops its operations
    /// before returning, and only its close future is kept.
    fn end_delivery(&mut self) {
        if let StreamStage::Open(stream) = std::mem::replace(&mut self.stage, StreamStage::Ended) {
            match catch_exit_panic(ScanExitFault::CloseConstruction, || stream.close()) {
                Ok(closing) => self.closing = Some(closing),
                Err(cause) => {
                    self.closing = Some(Box::pin(std::future::ready(Err(cause))));
                    // The stream may not have asked its operations to stop.
                    if let Err(cause) = self.request_termination() {
                        self.report_cleanup(&cause);
                    }
                }
            }
        }
        if std::mem::take(&mut self.downstream_paused)
            && let Err(cause) = catch_exit_panic(ScanExitFault::BackpressureRelease, || {
                self.op.on_output_backpressure(false)
            })
        {
            self.report_cleanup(&cause);
        }
    }

    /// Polls the close future, the only evidence that the scan exited. A
    /// panic ends it like any other error.
    fn poll_close(&mut self) -> Poll<ExecutionResult<()>> {
        let Some(closing) = self.closing.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let waker = self.readiness.waker();
        let mut context = Context::from_waker(&waker);
        let result = match catch_exit_panic(ScanExitFault::ClosePoll, || {
            closing.as_mut().poll(&mut context)
        }) {
            Ok(Poll::Pending) => return Poll::Pending,
            Ok(Poll::Ready(result)) => result,
            Err(cause) => Err(cause),
        };
        let closing = self.closing.take();
        let dropped = catch_exit_panic(ScanExitFault::CloseDrop, || drop(closing));
        Poll::Ready(result.and(dropped))
    }

    fn report_cleanup(&self, cause: &ExecutionFailure) {
        self.runtime_error
            .as_ref()
            .expect("a bound scan owns its runtime failure state")
            .report_cleanup(cause);
    }

    fn set_downstream_paused(&mut self, paused: bool) {
        if self.downstream_paused != paused {
            self.downstream_paused = paused;
            self.op.on_output_backpressure(paused);
        }
    }

    /// Starts the scan's terminal cleanup, once.
    fn request_termination(&mut self) -> ExecutionResult<()> {
        if std::mem::replace(&mut self.termination_started, true) {
            return Ok(());
        }
        catch_exit_panic(ScanExitFault::Termination, || self.op.terminate())?
    }
}

impl OperatorLifecycle for StreamScanSourceOperator {
    fn bind_connector_turn(&mut self, turn: ConnectorTurn, observation: ConnectorTurnObservation) {
        self.connector = Some((turn, observation));
    }

    fn creates_typed_storage(&self) -> bool {
        true
    }
    fn set_construction_factory(
        &mut self,
        factory: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
    ) {
        self.filter.bind_construction_factory(Arc::clone(&factory));
        self.construction = Some(factory);
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        profiles
            .unique
            .counter_set(SCAN_SOURCE_ROWS_READ, ProfileUnit::Unit, 0);
        self.profiles = Some(profiles);
    }

    fn set_task_event_sink(&mut self, sink: Arc<dyn TaskEventSink>) {
        self.event_sink = sink;
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        // Bind the original failure owner before any later fallible binding;
        // partial preparation cleanup must not mint a separate health latch.
        self.runtime_error = Some(state.error_state());
        self.filter.bind_runtime_state(state)?;
        if let Some(consumers) = self.filter.blocking() {
            consumers.bind(state)?;
            consumers.set_wait_timeout(scan_runtime_filter_wait_timeout(state));
        };
        Ok(())
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        let abandoned_delivery = !matches!(self.stage, StreamStage::Ended);
        // Cancellation and failure have already ended delivery through cancel().
        // An open scan retired by the downstream prefix has no further demand.
        if abandoned_delivery
            && self
                .runtime_error
                .as_ref()
                .is_some_and(|state| !state.is_stopped())
        {
            self.op.finish_demand();
        }
        self.end_delivery();
        if abandoned_delivery {
            self.request_termination()?;
        }
        Ok(())
    }
    fn close(&mut self) -> ExecutionResult<()> {
        Ok(())
    }

    /// Ends delivery and starts the scan's terminal cleanup, which stops
    /// what its stream does not own itself, such as queued work.
    fn cancel(&mut self) {
        self.end_delivery();
        if let Err(cause) = self.request_termination() {
            self.report_cleanup(&cause);
        }
    }

    /// An ended stream is observed until its close completed, so its driver
    /// completes only after the scan's exit and reports its error.
    fn pending_finish(&self) -> Option<FinishWatch> {
        self.closing
            .is_some()
            .then(|| FinishWatch::Notify(self.readiness.observable()))
    }

    fn observe_exit(&mut self) -> ExitObservation {
        match self.poll_close() {
            Poll::Pending => {
                ExitObservation::pending(FinishWatch::Notify(self.readiness.observable()))
            }
            Poll::Ready(Ok(())) => ExitObservation::exited(),
            Poll::Ready(Err(cause)) => {
                ExitObservation::exited().with_failure(ExitFailure::Cleanup(cause))
            }
        }
    }
}

impl SourceKernel for StreamScanSourceOperator {
    fn control_observable(&self) -> Option<Arc<crate::runtime::observable::Observable>> {
        Some(self.readiness.observable())
    }
    fn poll_control(
        &mut self,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::shape::ControlStep> {
        ctx.checkpoint()?;
        Ok(crate::exec::pipeline::shape::ControlStep::Active)
    }
    fn source_drain(&mut self) -> ExecutionResult<crate::exec::pipeline::shape::SourceDrain> {
        use crate::exec::pipeline::shape::SourceDrain;
        Ok(match self.stage {
            StreamStage::Ended => SourceDrain::Finished,
            StreamStage::Open(_) if self.page_in_progress => SourceDrain::Ready,
            StreamStage::Unclaimed | StreamStage::Open(_) => SourceDrain::Intake,
        })
    }

    fn poll_output(
        &mut self,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<StepResult> {
        if matches!(self.stage, StreamStage::Ended) {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        // The gate's wait starts where the scan would read its first page.
        let gate_generation = self.readiness.generation();
        if let Some(consumers) = self.filter.blocking()
            && !matches!(consumers.poll_gate(), RuntimeFilterGate::Open)
        {
            return Ok(StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Dependency,
                    observable: self.readiness.observable(),
                    observed_generation: gate_generation,
                    deadline: consumers.gate_deadline(),
                }),
                0,
            ));
        }
        if matches!(self.stage, StreamStage::Unclaimed) {
            let profile = self
                .profiles
                .as_ref()
                .map(|profiles| profiles.unique.clone());
            let construction = self
                .construction
                .as_ref()
                .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
            let (turn, _) = self
                .connector
                .as_ref()
                .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
            let failures = self
                .runtime_error
                .as_ref()
                .expect("a bound scan owns its runtime failure state")
                .clone();
            self.stage = StreamStage::Open(self.source.claim(
                turn.clone(),
                profile,
                Arc::clone(construction),
                failures,
            )?);
        }
        ctx.checkpoint()?;
        let waker = self.readiness.waker();
        let mut context = Context::from_waker(&waker);
        let StreamStage::Open(stream) = &mut self.stage else {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        };
        // Sampled before the poll: a wake during or after it moves the
        // generation past this value, so it cannot be lost.
        let generation = self.readiness.generation();
        let (_, observation) = self
            .connector
            .as_ref()
            .ok_or(crate::exec::pipeline::operator::ConstructionFailure::MissingOwner)?;
        let yields_before = observation.yields();
        self.page_in_progress = true;
        let result = stream.as_mut().poll_next(&mut context);
        self.page_in_progress = result.is_pending();
        match result {
            Poll::Pending => {
                let yielded = observation.yields() != yields_before;
                observe_scan_stream_pending(if yielded {
                    ScanStreamPending::Cooperate
                } else {
                    ScanStreamPending::Wait
                });
                let next = if yielded {
                    NextStep::Runnable
                } else {
                    NextStep::Wait(WaitFact {
                        reason: WaitReason::Input,
                        observable: self.readiness.observable(),
                        observed_generation: generation,
                        deadline: None,
                    })
                };
                Ok(StepResult::new(None, next, 0))
            }
            Poll::Ready(None) => {
                self.end_delivery();
                Ok(StepResult::new(None, NextStep::Finished, 0))
            }
            Poll::Ready(Some(Err(error))) => {
                // Connector close may run synchronous stop hooks. Publish
                // the actual read cause before starting that cleanup.
                ctx.report_failure(error.clone());
                self.end_delivery();
                Err(error)
            }
            Poll::Ready(Some(Ok(chunk))) => {
                let Some(chunk) =
                    self.filter
                        .apply(chunk, self.profiles.as_ref(), &self.event_sink)?
                else {
                    return Ok(StepResult::new(None, NextStep::Runnable, 0));
                };
                let Some(chunk) =
                    self.filter
                        .restrict_limit(chunk, self.limit, self.rows_emitted)?
                else {
                    self.op.finish_demand();
                    self.end_delivery();
                    return Ok(StepResult::new(None, NextStep::Finished, 0));
                };
                let rows = chunk.len();
                match scan_limit_decision(self.limit, self.rows_emitted, rows) {
                    ScanLimitDecision::Stop => {
                        self.op.finish_demand();
                        self.end_delivery();
                        return Ok(StepResult::new(None, NextStep::Finished, 0));
                    }
                    ScanLimitDecision::EmitThenStop => {
                        self.rows_emitted = self.rows_emitted.saturating_add(rows);
                        self.op.finish_demand();
                        self.end_delivery();
                    }
                    ScanLimitDecision::Emit => {
                        self.rows_emitted = self.rows_emitted.saturating_add(rows);
                    }
                }
                record_rows_read(self.profiles.as_ref(), rows);
                self.op.on_nonempty_chunk_consumed();
                let chunk = chunk;

                let next = if matches!(self.stage, StreamStage::Ended) {
                    NextStep::Finished
                } else {
                    NextStep::Runnable
                };
                Ok(StepResult::new(Some(chunk), next, 0))
            }
        }
    }
    fn on_downstream_backpressure(&mut self, paused: bool) {
        if !matches!(self.stage, StreamStage::Ended) {
            self.set_downstream_paused(paused);
        }
    }
}

#[cfg(test)]
mod tests;
