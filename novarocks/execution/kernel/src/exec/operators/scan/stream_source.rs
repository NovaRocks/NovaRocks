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
#[cfg(test)]
use crate::exec::node::scan::ScanExitObservation;
use crate::exec::pipeline::operator::OperatorLifecycle;
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

use std::mem::ManuallyDrop;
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
use crate::exec::node::scan::{ScanExitBodyProof, ScanOp, ScanOutputStream, ScanStreamSource};
use crate::exec::operators::runtime_filter::{CompiledRuntimeFilterConsumers, RuntimeFilterGate};
use crate::exec::pipeline::operator::{FinishWatch, Operator, forward_observable};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::schedule::observer::Observable;
use crate::exec::pipeline::shape::{Source, SourceKernel};
use crate::exec::pipeline::step::{NextStep, StepResult, WaitFact, WaitReason};
use crate::runtime::mem_tracker::MemTracker;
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
pub(crate) struct StreamScanSourceFactory {
    name: String,
    node_id: Option<i32>,
    limit: Option<usize>,
    op: Arc<dyn ScanOp>,
    source: Arc<dyn ScanStreamSource>,
    filter: ScanOutputFilter,
}

impl StreamScanSourceFactory {
    /// The direct ordered lane owns residual/live/membership/limit before
    /// the original whole-chunk handoff; no downstream residual is installed.
    pub(crate) fn new_compiled_ordered(
        display_id: i32,
        op: Arc<dyn ScanOp>,
        runtime_filters: Option<Arc<CompiledRuntimeFilterConsumers>>,
        ordered: crate::exec::operators::runtime_filter::CompiledOrderedScanFactory,
        residual: Option<
            crate::exec::operators::compiled_expression::CompiledFilterProcessorFactory,
        >,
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
            node_id: Some(display_id),
            limit: None,
            op,
            source,
            filter: ScanOutputFilter::compiled(runtime_filters),
        }
    }
}

impl OperatorFactory for StreamScanSourceFactory {
    fn name(&self) -> &str {
        &self.name
    }

    fn create(&self, _dop: i32, driver_id: i32) -> Box<dyn Operator> {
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
            close_phase: ExitFuturePhase::NotStarted,
            close_result: None,
            actual_exit: None,
            actual_exit_phase: ExitFuturePhase::NotStarted,
            actual_exit_result: None,
            body_proof: None,
            stream_exit: None,
            close_failure_reported: false,
            termination_started: false,
            termination: None,
            exit_panics: ScanExitPanicCustody::default(),
            readiness,
            connector: None,
            filter: self.filter.for_driver(),
            rows_emitted: 0,
            profiles: None,
            event_sink: Arc::new(NoopTaskEventSink),
            runtime_error: None,
            output_tracker_label: format!(
                "scan_stream_output node={} driver={driver_id}",
                self.node_id.unwrap_or(-1)
            ),
            output_tracker: None,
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

/// A call is marked before entering foreign code. If it unwinds, the phase
/// stays at that call and the same hook/future is never entered again.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ExitFuturePhase {
    NotStarted,
    Constructing,
    Pending,
    Polling,
    Dropping,
    Complete,
}

/// The shared Driver catches only this marker as an already-reported exit
/// health fault. It carries no original Any, Task source or foreign capture.
#[derive(Clone, Copy, Debug)]
struct ScanExitUnwind;
pub(crate) fn is_scan_exit_unwind(payload: &(dyn std::any::Any + Send)) -> bool {
    payload.is::<ScanExitUnwind>()
}
fn resume_exit_unwind() -> ! {
    std::panic::resume_unwind(Box::new(ScanExitUnwind))
}

#[derive(Clone, Copy, Debug)]
#[repr(usize)]
enum ScanExitFault {
    ObservationConstruction,
    CloseConstruction,
    ClosePoll,
    CloseDrop,
    ObservationPoll,
    ObservationDrop,
    Termination,
    BackpressureRelease,
}
impl std::fmt::Display for ScanExitFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ObservationConstruction => "scan exit observation construction panicked",
            Self::CloseConstruction => "scan close construction panicked",
            Self::ClosePoll => "scan close future poll panicked",
            Self::CloseDrop => "scan close future destruction panicked",
            Self::ObservationPoll => "scan exit observation poll panicked",
            Self::ObservationDrop => "scan exit observation destruction panicked",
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
            Self::ObservationConstruction => 579,
            Self::CloseConstruction => 580,
            Self::ClosePoll => 581,
            Self::CloseDrop => 582,
            Self::ObservationPoll => 583,
            Self::ObservationDrop => 584,
            Self::Termination => 585,
            Self::BackpressureRelease => 586,
        };
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}
type ScanPanicPayload = Box<dyn std::any::Any + Send + 'static>;
// A closed phase list: one constructor/poll/drop per future, one termination,
// one exit backpressure release. No append, arbitrary threshold or global park.
const SCAN_EXIT_PHASES: usize = 8;
#[derive(Default)]
struct ScanExitPanicCustody {
    attempted: [bool; SCAN_EXIT_PHASES],
    secondary: [Option<ManuallyDrop<ScanPanicPayload>>; SCAN_EXIT_PHASES],
}
impl ScanExitPanicCustody {
    fn record(
        &mut self,
        kind: ScanExitFault,
        payload: ScanPanicPayload,
        failures: &RuntimeErrorState,
    ) {
        let index = kind as usize;
        assert!(
            !self.attempted[index],
            "an unwound scan exit phase is never retried"
        );
        self.attempted[index] = true;
        let cause = ExecutionFailure::from_domain(kind);
        // RuntimeErrorState projects to the exact accepted Task's original
        // health owner (or its explicit local owner), never a Task conclusion.
        failures.report_cleanup(&cause);
        failures.report_unresolved_exit(&cause);
        // The original Any is an independent once cleanup. A secondary opaque
        // destructor panic remains in this same scan/Driver continuation.
        if let Err(secondary) = catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            self.secondary[index] = Some(ManuallyDrop::new(secondary));
        }
    }
    fn has_unknown_payload(&self) -> bool {
        self.secondary.iter().any(Option::is_some)
    }
}
fn catch_exit_action<T>(
    custody: &mut ScanExitPanicCustody,
    failures: &RuntimeErrorState,
    kind: ScanExitFault,
    action: impl FnOnce() -> T,
) -> Result<T, ScanExitUnwind> {
    catch_unwind(AssertUnwindSafe(action)).map_err(|payload| {
        custody.record(kind, payload, failures);
        ScanExitUnwind
    })
}

fn poll_exit_observation<T: Clone>(
    future: &mut Option<BoxFuture<'static, T>>,
    phase: &mut ExitFuturePhase,
    ready_result: &mut Option<T>,
    cx: &mut Context<'_>,
) -> Option<T> {
    if *phase != ExitFuturePhase::Pending {
        return None;
    }
    *phase = ExitFuturePhase::Polling;
    match future
        .as_mut()
        .expect("pending exit has its original future")
        .as_mut()
        .poll(cx)
    {
        Poll::Pending => {
            *phase = ExitFuturePhase::Pending;
            None
        }
        Poll::Ready(result) => {
            // Keep the known result in the original owner before the foreign
            // Future destructor. Unwind cannot implicitly destroy its source.
            *ready_result = Some(result);
            *phase = ExitFuturePhase::Dropping;
            drop(future.take());
            *phase = ExitFuturePhase::Complete;
            ready_result.clone()
        }
    }
}
fn poll_exit_component<T: Clone>(
    future: &mut Option<BoxFuture<'static, T>>,
    phase: &mut ExitFuturePhase,
    ready_result: &mut Option<T>,
    custody: &mut ScanExitPanicCustody,
    failures: &RuntimeErrorState,
    observation: bool,
    cx: &mut Context<'_>,
) -> bool {
    match catch_unwind(AssertUnwindSafe(|| {
        poll_exit_observation(future, phase, ready_result, cx)
    })) {
        Ok(_) => false,
        Err(payload) => {
            let kind = match (observation, *phase) {
                (false, ExitFuturePhase::Dropping) => ScanExitFault::CloseDrop,
                (true, ExitFuturePhase::Dropping) => ScanExitFault::ObservationDrop,
                (false, _) => ScanExitFault::ClosePoll,
                (true, _) => ScanExitFault::ObservationPoll,
            };
            custody.record(kind, payload, failures);
            true
        }
    }
}

struct StreamScanSourceOperator {
    name: String,
    /// Scan-level LIMIT: delivery ends once this many rows were emitted.
    limit: Option<usize>,
    op: Arc<dyn ScanOp>,
    source: Arc<dyn ScanStreamSource>,
    stage: StreamStage,
    page_in_progress: bool,
    /// The exit observation of an ended stream, until it resolves.
    closing: Option<BoxFuture<'static, crate::runtime::task::ExecutionResult<()>>>,
    close_phase: ExitFuturePhase,
    close_result: Option<ExecutionResult<()>>,
    /// Acquired before close consumes the stream; retained across a close panic.
    actual_exit: Option<BoxFuture<'static, crate::exec::node::scan::ScanExitProof>>,
    actual_exit_phase: ExitFuturePhase,
    actual_exit_result: Option<crate::exec::node::scan::ScanExitProof>,
    body_proof: Option<ScanExitBodyProof>,
    /// The immutable outcome remains observable after consuming the close future.
    stream_exit: Option<crate::exec::node::scan::ScanExitProof>,
    close_failure_reported: bool,
    termination_started: bool,
    termination: Option<ExecutionResult<()>>,
    exit_panics: ScanExitPanicCustody,
    readiness: Arc<SourceReadiness>,
    connector: Option<(ConnectorTurn, ConnectorTurnObservation)>,
    filter: ScanDriverFilter,
    rows_emitted: usize,
    profiles: Option<OperatorProfiles>,
    event_sink: Arc<dyn TaskEventSink>,
    runtime_error: Option<Arc<RuntimeErrorState>>,
    output_tracker_label: String,
    /// Charges every chunk this source hands downstream to the fragment.
    output_tracker: Option<Arc<MemTracker>>,
    downstream_paused: bool,
    construction: Option<Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>>,
}

impl StreamScanSourceOperator {
    /// Ends delivery: the stream is closed, which stops its operations
    /// before returning, and only its exit observation is kept.
    fn end_delivery(&mut self) -> bool {
        if !matches!(self.stage, StreamStage::Open(_)) && !self.downstream_paused {
            self.stage = StreamStage::Ended;
            return false;
        }
        let failures = self
            .runtime_error
            .as_ref()
            .expect("a bound scan owns its runtime failure state")
            .clone();
        let mut unwound = false;
        if let StreamStage::Open(stream) = std::mem::replace(&mut self.stage, StreamStage::Ended) {
            // Even an observation constructor fault cannot skip the independent
            // once stop/close of the still-owned original stream.
            self.close_phase = ExitFuturePhase::Constructing;
            match catch_exit_action(
                &mut self.exit_panics,
                &failures,
                ScanExitFault::CloseConstruction,
                || stream.close(failures.clone()),
            ) {
                Ok(closing) => {
                    self.closing = Some(closing);
                    self.close_phase = ExitFuturePhase::Pending;
                }
                Err(_) => unwound = true,
            }
        }
        if self.downstream_paused {
            self.downstream_paused = false;
            unwound |= catch_exit_action(
                &mut self.exit_panics,
                &failures,
                ScanExitFault::BackpressureRelease,
                || self.op.on_output_backpressure(false),
            )
            .is_err();
        }
        if unwound {
            let (termination, _) = self.request_termination_inner();
            if let Err(cause) = termination {
                failures.report_cleanup(&cause);
            }
        }
        // Data authors must still return their original output/EOS/read error.
        // Only terminal lifecycle callers propagate the already-reported marker.
        unwound
    }

    fn poll_actual_exit(&mut self) -> bool {
        let Some(failures) = self.runtime_error.as_ref().cloned() else {
            return false;
        };
        let waker = self.readiness.waker();
        let mut cx = Context::from_waker(&waker);
        poll_exit_component(
            &mut self.actual_exit,
            &mut self.actual_exit_phase,
            &mut self.actual_exit_result,
            &mut self.exit_panics,
            &failures,
            true,
            &mut cx,
        )
    }

    fn set_downstream_paused(&mut self, paused: bool) {
        if self.downstream_paused != paused {
            self.downstream_paused = paused;
            self.op.on_output_backpressure(paused);
        }
    }

    fn request_termination_inner(&mut self) -> (ExecutionResult<()>, bool) {
        let mut unwound = false;
        if !self.termination_started {
            self.termination_started = true;
            let failures = self
                .runtime_error
                .as_ref()
                .expect("a bound scan owns its runtime failure state")
                .clone();
            match catch_exit_action(
                &mut self.exit_panics,
                &failures,
                ScanExitFault::Termination,
                || self.op.terminate(),
            ) {
                Ok(result) => self.termination = Some(result),
                Err(_) => unwound = true,
            }
        }
        (self.termination.clone().unwrap_or(Ok(())), unwound)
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

    fn set_mem_tracker(&mut self, tracker: Arc<crate::runtime::mem_tracker::MemTracker>) {
        self.filter.bind_mem_tracker(tracker);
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
        }
        self.output_tracker = state
            .mem_tracker()
            .map(|root| MemTracker::new_child(self.output_tracker_label.clone(), &root));
        Ok(())
    }

    fn begin_exit(&mut self) -> ExecutionResult<()> {
        let abandoned_delivery = !matches!(self.stage, StreamStage::Ended);
        let mut unwound = self.end_delivery();
        let result = if abandoned_delivery {
            let (result, termination_unwound) = self.request_termination_inner();
            unwound |= termination_unwound;
            result
        } else {
            Ok(())
        };
        if unwound {
            resume_exit_unwind();
        }
        result
    }
    fn close(&mut self) -> ExecutionResult<()> {
        Ok(())
    }

    /// Ends delivery and starts the scan's terminal cleanup, which stops
    /// what its stream does not own itself, such as queued work.
    fn cancel(&mut self) {
        let mut unwound = self.end_delivery();
        let (termination, termination_unwound) = self.request_termination_inner();
        unwound |= termination_unwound;
        if let Err(error) = termination
            && let Some(signal) = &self.runtime_error
        {
            signal.report_cleanup(&error);
        }
        if unwound {
            resume_exit_unwind();
        }
    }

    /// An ended stream is observed until its operations exited, so its
    /// driver completes only after the real exit and reports its error.
    fn pending_finish(&self) -> Option<FinishWatch> {
        (self.stream_exit.is_none()
            && (self.close_phase != ExitFuturePhase::NotStarted
                || (self.termination_started && self.termination.is_none())))
        .then(|| FinishWatch::Notify(self.readiness.observable()))
    }
    fn observe_exit(&mut self) -> crate::exec::pipeline::operator::ExitObservation {
        use crate::exec::node::scan::ScanExitProof;
        use crate::exec::pipeline::operator::{ExitObservation, FinishWatch};
        let readiness = self.readiness.clone();
        let watch = || FinishWatch::Notify(readiness.observable());
        if self.stream_exit == Some(ScanExitProof::Exited) {
            return ExitObservation::exited();
        }
        let observation_unwound = self.poll_actual_exit();
        if self.close_phase == ExitFuturePhase::NotStarted
            && !self.exit_panics.has_unknown_payload()
            && (!self.termination_started || self.termination.is_some())
        {
            if observation_unwound {
                resume_exit_unwind();
            }
            // No exit obligation has started. Never cache this as physical exit.
            return if self.actual_exit_result == Some(ScanExitProof::Unresolved) {
                ExitObservation::unresolved(watch())
            } else {
                ExitObservation::exited()
            };
        }
        let waker = self.readiness.waker();
        let mut context = Context::from_waker(&waker);
        let failures = self
            .runtime_error
            .as_ref()
            .expect("bound scan exit owner")
            .clone();
        let close_unwound = poll_exit_component(
            &mut self.closing,
            &mut self.close_phase,
            &mut self.close_result,
            &mut self.exit_panics,
            &failures,
            false,
            &mut context,
        );
        if !self.close_failure_reported
            && let Some(Err(cause)) = &self.close_result
        {
            self.close_failure_reported = true;
            failures.report_cleanup(cause);
        }
        if close_unwound || observation_unwound {
            resume_exit_unwind();
        }
        let termination_known = !self.termination_started || self.termination.is_some();
        let never_claimed = self.close_phase == ExitFuturePhase::NotStarted;
        let body_exited = self.close_phase == ExitFuturePhase::Complete
            || (self.body_proof == Some(ScanExitBodyProof::Included)
                && self.close_phase == ExitFuturePhase::Constructing);
        let opaque_exited = !self.exit_panics.has_unknown_payload();
        let actual_exited = self.actual_exit_phase == ExitFuturePhase::Complete
            && self.actual_exit_result == Some(ScanExitProof::Exited);
        if opaque_exited && termination_known && (never_claimed || (body_exited && actual_exited)) {
            self.stream_exit = Some(ScanExitProof::Exited);
            return ExitObservation::exited();
        }
        let unknown = !termination_known
            || self.actual_exit_result == Some(ScanExitProof::Unresolved)
            || !opaque_exited
            || matches!(
                self.close_phase,
                ExitFuturePhase::Constructing
                    | ExitFuturePhase::Polling
                    | ExitFuturePhase::Dropping
            )
            || matches!(
                self.actual_exit_phase,
                ExitFuturePhase::Constructing
                    | ExitFuturePhase::Polling
                    | ExitFuturePhase::Dropping
            );
        if unknown {
            ExitObservation::unresolved(watch())
        } else {
            ExitObservation::pending(watch())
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
        if self.poll_actual_exit() {
            resume_exit_unwind();
        }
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
            self.stage = StreamStage::Open(self.source.claim(
                turn.clone(),
                profile,
                Arc::clone(construction),
            )?);
            self.actual_exit_phase = ExitFuturePhase::Constructing;
            let failures = self
                .runtime_error
                .as_ref()
                .expect("bound scan source")
                .clone();
            let StreamStage::Open(stream) = &mut self.stage else {
                unreachable!()
            };
            let acquired = catch_exit_action(
                &mut self.exit_panics,
                &failures,
                ScanExitFault::ObservationConstruction,
                || stream.as_mut().take_exit_observation(failures.clone()),
            );
            match acquired {
                Ok(Ok(observation)) => {
                    self.body_proof = Some(observation.body_proof);
                    self.actual_exit = Some(observation.actual_exit);
                    self.actual_exit_phase = ExitFuturePhase::Pending;
                }
                Ok(Err(cause)) => {
                    failures.report_unresolved_exit(&cause);
                    return Err(cause);
                }
                Err(_) => resume_exit_unwind(),
            }
        }
        if self.poll_actual_exit() {
            resume_exit_unwind();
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
                let _already_reported_exit_unwind = self.end_delivery();
                Ok(StepResult::new(None, NextStep::Finished, 0))
            }
            Poll::Ready(Some(Err(error))) => {
                // Provider close may run synchronous stop hooks. Publish
                // the actual read cause before starting that cleanup.
                ctx.report_failure(error.clone());
                let _already_reported_exit_unwind = self.end_delivery();
                Err(error)
            }
            Poll::Ready(Some(Ok(mut chunk))) => {
                if self.filter.requires_input_accounting() {
                    let tracker = self.output_tracker.as_ref().ok_or(
                        crate::exec::pipeline::operator::ConstructionFailure::MissingOwner,
                    )?;
                    // Use the original whole-source author before any
                    // ordered transformation borrows or retains this input.
                    // An existing provider charge remains its sole owner.
                    chunk
                        .try_transfer_to(tracker)
                        .map_err(crate::exec::pipeline::operator::ConstructionFailure::Memory)?;
                }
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
                    let _already_reported_exit_unwind = self.end_delivery();
                    return Ok(StepResult::new(None, NextStep::Finished, 0));
                };
                let rows = chunk.len();
                match scan_limit_decision(self.limit, self.rows_emitted, rows) {
                    ScanLimitDecision::Stop => {
                        let _already_reported_exit_unwind = self.end_delivery();
                        return Ok(StepResult::new(None, NextStep::Finished, 0));
                    }
                    ScanLimitDecision::EmitThenStop => {
                        self.rows_emitted = self.rows_emitted.saturating_add(rows);
                        let _already_reported_exit_unwind = self.end_delivery();
                    }
                    ScanLimitDecision::Emit => {
                        self.rows_emitted = self.rows_emitted.saturating_add(rows);
                    }
                }
                record_rows_read(self.profiles.as_ref(), rows);
                self.op.on_nonempty_chunk_consumed();
                let mut chunk = chunk;
                if let Some(tracker) = self.output_tracker.as_ref() {
                    chunk.transfer_to(tracker);
                }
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
