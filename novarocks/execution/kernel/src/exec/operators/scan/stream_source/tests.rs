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

#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::exec::pipeline::driver_step::ConnectorTurnControl;
use arrow::array::{ArrayRef, Int32Array};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use futures::Stream;
use futures::future::BoxFuture;
use novarocks_connector_api::connector::read_stack::{ConnectorTurn, Cooperate};
use novarocks_failure_types::FailureProjection;
use novarocks_local_program::SlotId;

use super::*;
use crate::exec::chunk::ChunkSchema;
use crate::exec::node::scan::{ScanChunkStream, ScanOp};
use crate::exec::operators::local_exchange::LocalExchange;
use crate::exec::operators::{
    LocalExchangeSinkOperatorFactory, LocalExchangeSourceOperatorFactory,
};
use crate::exec::pipeline::driver::{Driver, DriverState};
use crate::exec::pipeline::operator::BlockedReason;
use crate::exec::pipeline::operator_exit::test_support::{ExitProbe, poll_driver_exit};

fn one_row(value: i32) -> Chunk {
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![value])) as ArrayRef],
    )
    .expect("record batch");
    let chunk_schema =
        ChunkSchema::try_ref_from_schema_and_slot_ids(batch.schema().as_ref(), &[SlotId::new(1)])
            .expect("chunk schema");
    Chunk::new_with_chunk_schema(batch, chunk_schema)
}

fn value_of(chunk: &Chunk) -> i32 {
    chunk.columns()[0]
        .as_any()
        .downcast_ref::<Int32Array>()
        .expect("int32 column")
        .value(0)
}

/// What the scripted stream does, shared with the test.
#[derive(Default)]
struct StreamControl {
    chunks: Mutex<VecDeque<Chunk>>,
    error: Mutex<Option<crate::runtime::task::ExecutionFailure>>,
    close_check: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Replaces the close future that follows the scripted exit.
    close_future: Mutex<Option<BoxFuture<'static, ExecutionResult<()>>>>,
    termination_check: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    backpressure_release_check: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    ended: AtomicBool,
    /// Whether an empty poll waits for a page instead of a split.
    reading_page: AtomicBool,
    waker: Mutex<Option<Waker>>,
    /// On the next empty poll, make `staged` available and wake the
    /// task before returning `Pending`, as work finishing mid-poll does.
    wake_inside_poll: AtomicBool,
    staged: Mutex<Option<Chunk>>,
    polls: AtomicUsize,
    close_requested: AtomicBool,
    close_finished: AtomicBool,
    exit: crate::exec::node::scan::TestScanExit,
    terminations: AtomicUsize,
    demand_ends: AtomicUsize,
}

impl StreamControl {
    fn push(&self, chunk: Chunk) {
        self.chunks.lock().expect("chunks").push_back(chunk);
    }

    fn wake(&self) {
        if let Some(waker) = self.waker.lock().expect("waker").take() {
            waker.wake();
        }
    }
}

struct ScriptedStream {
    control: Arc<StreamControl>,
    turn: ConnectorTurn,
    /// The same cooperation point resumes before handing out the chunk.
    cooperation: Option<Cooperate>,
}

impl Stream for ScriptedStream {
    type Item = ExecutionResult<Chunk>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.control.polls.fetch_add(1, Ordering::AcqRel);
        if let Some(error) = this.control.error.lock().unwrap().take() {
            return Poll::Ready(Some(Err(error)));
        }
        if this.control.chunks.lock().expect("chunks").is_empty() {
            if this.control.ended.load(Ordering::Acquire) {
                return Poll::Ready(None);
            }
            *this.control.waker.lock().expect("waker") = Some(context.waker().clone());
            if this.control.wake_inside_poll.swap(false, Ordering::AcqRel) {
                if let Some(chunk) = this.control.staged.lock().expect("staged").take() {
                    this.control.push(chunk);
                }
                context.waker().wake_by_ref();
            }
            return Poll::Pending;
        }
        let cooperation = this
            .cooperation
            .get_or_insert_with(|| this.turn.cooperate());
        if Pin::new(cooperation).poll(context).is_pending() {
            return Poll::Pending;
        }
        this.cooperation = None;
        let chunk = this
            .control
            .chunks
            .lock()
            .expect("chunks")
            .pop_front()
            .expect("a chunk was available");
        Poll::Ready(Some(Ok(chunk)))
    }
}

impl ScanChunkStream for ScriptedStream {
    fn reads_current_page(&self) -> bool {
        self.control.reading_page.load(Ordering::Acquire)
    }

    fn close(self: Pin<Box<Self>>) -> BoxFuture<'static, ExecutionResult<()>> {
        let check = self.control.close_check.lock().unwrap().take();
        if let Some(check) = check {
            check();
        }
        self.control.close_requested.store(true, Ordering::Release);
        self.control.exit.request_stop();
        let control = self.control.clone();
        if let Some(scripted) = control.close_future.lock().unwrap().take() {
            return scripted;
        }
        let exit = control.exit.observe();
        Box::pin(async move {
            exit.await;
            control.close_finished.store(true, Ordering::Release);
            Ok(())
        })
    }
}

fn actual_test_factory() -> Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory> {
    crate::exec::pipeline::operator::input_construction::try_runtime_input_construction_factory(
        crate::exec::pipeline::pipeline::representation_construction_profile().unwrap(),
        LayoutProbe::new("scan stream fixture creator"),
        Arc::new(RuntimeErrorState::default()),
    )
    .unwrap()
}
struct ScriptedSource {
    control: Arc<StreamControl>,
    claims: AtomicUsize,
}

impl ScanStreamSource for ScriptedSource {
    fn claim(
        &self,
        turn: ConnectorTurn,
        _profile: Option<crate::runtime::profile::RuntimeProfile>,
        _construction: Arc<dyn crate::exec::pipeline::operator::InputConstructionFactory>,
        _failures: Arc<dyn crate::runtime::task::ExecutionFailureReporter>,
    ) -> ExecutionResult<ScanOutputStream> {
        if self.claims.fetch_add(1, Ordering::AcqRel) > 0 {
            return Err(novarocks_functions::KernelFailure::Internal(
                novarocks_functions::KernelDiagnostic::new("scan stream already claimed"),
            )
            .into());
        }
        Ok(Box::pin(ScriptedStream {
            control: Arc::clone(&self.control),
            turn,
            cooperation: None,
        }))
    }
}

struct StreamScanOp {
    source: Arc<ScriptedSource>,
    backpressure: Arc<Mutex<Vec<bool>>>,
}

impl ScanOp for StreamScanOp {
    fn on_output_backpressure(&self, paused: bool) {
        self.backpressure.lock().expect("backpressure").push(paused);
        if !paused {
            let check = self
                .source
                .control
                .backpressure_release_check
                .lock()
                .unwrap()
                .take();
            if let Some(check) = check {
                check();
            }
        }
    }

    fn finish_demand(&self) {
        self.source
            .control
            .demand_ends
            .fetch_add(1, Ordering::AcqRel);
    }

    fn terminate(&self) -> crate::runtime::task::ExecutionResult<()> {
        self.source
            .control
            .terminations
            .fetch_add(1, Ordering::AcqRel);
        self.source.control.exit.request_stop();
        let check = self.source.control.termination_check.lock().unwrap().take();
        if let Some(check) = check {
            check();
        }
        Ok(())
    }

    fn stream_source(&self) -> Arc<dyn ScanStreamSource> {
        Arc::clone(&self.source) as Arc<dyn ScanStreamSource>
    }
}

struct CollectSink {
    values: Arc<Mutex<Vec<i32>>>,
    on_finish: Option<Box<dyn FnOnce() + Send>>,
}
impl OperatorLifecycle for CollectSink {
    fn name(&self) -> &str {
        "COLLECT_SINK"
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for CollectSink {}
impl crate::exec::pipeline::shape::SinkKernel for CollectSink {
    fn consume(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SinkStep> {
        let chunk = input.into_chunk();
        self.values.lock().expect("values").push(value_of(&chunk));
        Ok(crate::exec::pipeline::shape::SinkStep::new(
            NextStep::NeedInput,
            chunk.len() as u64,
        ))
    }
    fn finish(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SinkStep> {
        if let Some(finish) = self.on_finish.take() {
            finish();
        }
        Ok(crate::exec::pipeline::shape::SinkStep::new(
            NextStep::Finished,
            0,
        ))
    }
}

type ObservedStreamScanSource = (
    Box<dyn Operator>,
    Arc<ScriptedSource>,
    Arc<Mutex<Vec<bool>>>,
);

fn stream_scan_source(control: &Arc<StreamControl>) -> (Box<dyn Operator>, Arc<ScriptedSource>) {
    let (operator, source, _) = observed_stream_scan_source(control);
    (operator, source)
}

fn observed_stream_scan_source(control: &Arc<StreamControl>) -> ObservedStreamScanSource {
    observed_stream_scan_source_in(control, &RuntimeState::default())
}

fn observed_stream_scan_source_in(
    control: &Arc<StreamControl>,
    state: &RuntimeState,
) -> ObservedStreamScanSource {
    observed_stream_scan_source_in_with_limit(control, state, None)
}

fn observed_stream_scan_source_in_with_limit(
    control: &Arc<StreamControl>,
    state: &RuntimeState,
    limit: Option<usize>,
) -> ObservedStreamScanSource {
    let source = Arc::new(ScriptedSource {
        control: Arc::clone(control),
        claims: AtomicUsize::new(0),
    });
    let backpressure = Arc::new(Mutex::new(Vec::new()));
    let op: Arc<dyn ScanOp> = Arc::new(StreamScanOp {
        source: Arc::clone(&source),
        backpressure: Arc::clone(&backpressure),
    });
    let mut factory = StreamScanSourceOperatorFactory::new_compiled(7, op, None);
    factory.limit = limit;
    let mut operator = factory.create(1, 0);
    let (mut host, turn) = ConnectorTurnControl::new();
    host.begin(std::time::Instant::now() + Duration::from_secs(3600));
    operator.bind_connector_turn(turn, host.observation());
    operator.set_construction_factory(actual_test_factory());
    operator
        .bind_runtime_state(state)
        .expect("bind stream scan");
    (operator, source, backpressure)
}

struct Pipeline {
    state: Arc<RuntimeState>,
    driver: Driver,
    control: Arc<StreamControl>,
    source: Arc<ScriptedSource>,
    values: Arc<Mutex<Vec<i32>>>,
}

fn pipeline() -> Pipeline {
    let state = Arc::new(RuntimeState::default());
    let control = Arc::new(StreamControl::default());
    let (scan, source, _) = observed_stream_scan_source_in(&control, &state);
    let values = Arc::new(Mutex::new(Vec::new()));
    let driver = Driver::new(
        1,
        vec![
            scan,
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                CollectSink {
                    values: Arc::clone(&values),
                    on_finish: None,
                },
            )),
        ],
        None,
        Vec::new(),
        state.clone(),
        None,
    );
    Pipeline {
        state,
        driver,
        control,
        source,
        values,
    }
}

const TURN: Duration = Duration::from_secs(5);

/// Runs turns while the driver asks to be requeued, as the scheduler does.
fn run_until_parked(driver: &mut Driver) -> DriverState {
    for _ in 0..16 {
        let state = driver.process(TURN);
        if !matches!(state, DriverState::Ready) {
            return state;
        }
    }
    panic!("the driver kept asking for turns without progress");
}

fn scan_exit_fact(code: u16) -> novarocks_failure_types::FailureFact {
    use novarocks_failure_types::{FailureClass, FailureFact, FailureReason, domain};
    FailureFact::new(
        FailureClass::Unexpected,
        FailureReason::new(domain::EXECUTION, std::num::NonZeroU16::new(code).unwrap()),
    )
}

/// The error of a scan that left without waiting. Its owner consumes it once.
fn exit_error(scan: &mut Box<dyn Operator>) -> ExecutionFailure {
    let probe = ExitProbe::new();
    let Poll::Ready(Err(cause)) = probe.poll(scan.as_mut()) else {
        panic!("the scan leaves with its error");
    };
    assert!(
        matches!(probe.poll(scan.as_mut()), Poll::Ready(Ok(()))),
        "the error is handed over once"
    );
    cause
}

#[test]
fn a_failed_close_is_an_exit_with_its_error() {
    let control = Arc::new(StreamControl::default());
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    let operation = control.exit.hold();
    let exit = control.exit.observe();
    let close_error = original.clone();
    *control.close_future.lock().unwrap() = Some(Box::pin(async move {
        exit.await;
        Err(close_error)
    }));
    let state = RuntimeState::default();
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    scan.drive_for_test(&state).expect("open the stream");
    let readiness = scan.control_observable().expect("the scan's readiness");
    scan.begin_exit(ExitReason::Finished).expect("begin exit");
    let probe = ExitProbe::new();
    assert!(probe.poll(scan.as_mut()).is_pending());
    let (wakes, reads) = (probe.wakes(), readiness.generation());

    operation.request_stop();
    assert!(probe.wakes() > wakes, "the close wakes the exit's waker");
    assert_eq!(
        readiness.generation(),
        reads,
        "a leaving scan has no reader to wake"
    );
    assert!(exit_error(&mut scan).same_occurrence(&original));
    assert!(state.error().is_none(), "a close error is not a read error");
}

#[test]
fn only_a_scan_that_is_no_longer_needed_ends_its_connector_demand() {
    for (reason, demand_ends) in [
        (ExitReason::DemandEnded, 1),
        (ExitReason::Canceled, 0),
        (ExitReason::Failed, 0),
    ] {
        let state = RuntimeState::default();
        let control = Arc::new(StreamControl::default());
        let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
        scan.drive_for_test(&state).expect("open the stream");
        scan.begin_exit(reason).expect("begin exit");
        assert_eq!(
            control.demand_ends.load(Ordering::Acquire),
            demand_ends,
            "{reason:?}"
        );
        assert!(control.close_requested.load(Ordering::Acquire));
        assert_eq!(
            control.terminations.load(Ordering::Acquire),
            1,
            "{reason:?}"
        );
        assert!(matches!(
            ExitProbe::new().poll(scan.as_mut()),
            Poll::Ready(Ok(()))
        ));
        assert!(control.close_finished.load(Ordering::Acquire));
    }
}

#[test]
fn a_close_construction_panic_is_an_exit_with_an_error_and_still_stops_the_scan() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    scan.drive_for_test(&state).expect("open the stream");
    *control.close_check.lock().unwrap() = Some(Box::new(|| panic!("close construction")));
    scan.begin_exit(ExitReason::Finished)
        .expect("the panic is the close's error");
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    assert_eq!(exit_error(&mut scan).failure_fact(), scan_exit_fact(580));
    assert!(state.error().is_none());
}

#[test]
fn a_close_poll_panic_is_an_exit_with_an_error_and_is_not_polled_again() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let polls = calls.clone();
    *control.close_future.lock().unwrap() = Some(Box::pin(futures::future::poll_fn(
        move |_| -> Poll<ExecutionResult<()>> {
            polls.fetch_add(1, Ordering::AcqRel);
            panic!("close poll")
        },
    )));
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    scan.drive_for_test(&state).expect("open the stream");
    scan.begin_exit(ExitReason::Finished).expect("begin exit");
    assert_eq!(exit_error(&mut scan).failure_fact(), scan_exit_fact(581));
    assert_eq!(calls.load(Ordering::Acquire), 1);
    assert_eq!(Arc::strong_count(&calls), 1, "the close future is dropped");
}

struct CloseDropPanic(ExecutionResult<()>);
impl std::future::Future for CloseDropPanic {
    type Output = ExecutionResult<()>;
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(self.0.clone())
    }
}
impl Drop for CloseDropPanic {
    fn drop(&mut self) {
        panic!("close destruction");
    }
}

#[test]
fn a_close_destruction_panic_does_not_hide_the_close_error() {
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    let exit_with = |result: ExecutionResult<()>| {
        let state = RuntimeState::default();
        let control = Arc::new(StreamControl::default());
        *control.close_future.lock().unwrap() = Some(Box::pin(CloseDropPanic(result)));
        let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
        scan.drive_for_test(&state).expect("open the stream");
        scan.begin_exit(ExitReason::Finished).expect("begin exit");
        exit_error(&mut scan)
    };
    assert!(exit_with(Err(original.clone())).same_occurrence(&original));
    assert_eq!(exit_with(Ok(())).failure_fact(), scan_exit_fact(582));
}

#[test]
fn a_termination_unwind_does_not_retry_or_replace_the_original_execution_cause() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    scan.drive_for_test(&state).expect("open the stream");
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    state.error_state().set_error(original.clone());
    *control.termination_check.lock().unwrap() = Some(Box::new(|| panic!("termination")));
    let error = scan
        .begin_exit(ExitReason::Failed)
        .expect_err("the termination panicked");
    assert_eq!(error.failure_fact(), scan_exit_fact(585));
    assert!(
        matches!(ExitProbe::new().poll(scan.as_mut()), Poll::Ready(Ok(()))),
        "the close itself succeeded"
    );
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    assert!(state.error().unwrap().same_occurrence(&original));
}

#[test]
fn a_backpressure_release_panic_does_not_skip_the_termination_of_an_unclaimed_scan() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let (mut scan, source, _) = observed_stream_scan_source_in(&control, &state);
    scan.on_downstream_backpressure(true);
    *control.backpressure_release_check.lock().unwrap() =
        Some(Box::new(|| panic!("backpressure release")));
    scan.begin_exit(ExitReason::Finished)
        .expect("the panic is reported as cleanup");
    assert!(matches!(
        ExitProbe::new().poll(scan.as_mut()),
        Poll::Ready(Ok(()))
    ));
    assert_eq!(source.claims.load(Ordering::Acquire), 0);
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    assert!(state.error().is_none());
}

#[test]
fn emit_then_stop_preserves_the_real_last_chunk_when_close_construction_unwinds() {
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    control.push(one_row(73));
    let (mut scan, _, _) = observed_stream_scan_source_in_with_limit(&control, &state, Some(1));
    *control.close_check.lock().unwrap() = Some(Box::new(|| panic!("close construction")));
    let step = scan
        .drive_for_test(&state)
        .expect("a close panic must not escape the data author");
    assert!(matches!(step.next, NextStep::Finished));
    let chunk = step.output.expect("the limit prefix is delivered");
    assert_eq!((value_of(&chunk), chunk.len()), (73, 1));
    assert_eq!(control.polls.load(Ordering::Acquire), 1);
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    assert!(state.error().is_none());
    scan.begin_exit(ExitReason::Finished).expect("begin exit");
    assert_eq!(exit_error(&mut scan).failure_fact(), scan_exit_fact(580));
}

#[test]
fn originating_read_error_is_returned_unchanged_when_close_construction_unwinds() {
    use crate::runtime::task::connector_failure::{ConnectorCallFailure, ConnectorOperation};
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    let state = RuntimeState::default();
    let control = Arc::new(StreamControl::default());
    let original: ExecutionFailure = ConnectorCallFailure::new(
        ConnectorOperation::ReadPage,
        ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "original read data is corrupt",
        ),
    )
    .into();
    *control.error.lock().unwrap() = Some(original.clone());
    let (mut scan, _, _) = observed_stream_scan_source_in(&control, &state);
    *control.close_check.lock().unwrap() = Some(Box::new(|| panic!("close construction")));
    let returned = scan.drive_for_test(&state).expect_err("the read failed");
    assert!(returned.same_occurrence(&original));
    assert!(state.error().unwrap().same_occurrence(&original));
    assert_eq!(control.polls.load(Ordering::Acquire), 1);
    scan.begin_exit(ExitReason::Failed).expect("begin exit");
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    assert_eq!(exit_error(&mut scan).failure_fact(), scan_exit_fact(580));
}

#[test]
fn a_close_construction_panic_stops_the_driver_with_its_original_failure() {
    use crate::exec::pipeline::global_driver_executor::{
        DriverGroupCompletion, DriverRunner, GlobalDriverExecutor,
    };
    use crate::exec::pipeline::task_context::TaskContext;

    let mut pipeline = pipeline();
    let control = pipeline.control.clone();
    let state = pipeline.state.clone();
    assert!(matches!(
        pipeline.driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    *control.close_check.lock().unwrap() = Some(Box::new(|| panic!("close construction")));
    let original: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    state.error_state().set_error(original.clone());
    let completion = DriverGroupCompletion::new(1, state.error_state());
    let context = Arc::new(TaskContext::new(None, state.clone(), None, None, None));
    let runner = DriverRunner::new(pipeline.driver, completion.clone(), context, TURN);
    let executor = GlobalDriverExecutor::new(1);
    executor.submit_all(vec![runner]);
    executor.shutdown().expect("the driver stops");

    assert!(completion.stopped_fact().is_some());
    assert!(
        control.close_check.lock().unwrap().is_none(),
        "the close panicked"
    );
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    assert!(state.error().unwrap().same_occurrence(&original));
}

#[test]
fn originating_read_failure_is_visible_before_close_and_keeps_its_step_location() {
    use crate::runtime::task::connector_failure::{ConnectorCallFailure, ConnectorOperation};
    use crate::runtime::task::{ExecutionFailure, PipelineOperation};
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
    let mut pipeline = pipeline();
    let original: ExecutionFailure = ConnectorCallFailure::new(
        ConnectorOperation::ReadPage,
        ConnectorError::new(ConnectorErrorKind::CorruptData, "original corrupt page"),
    )
    .at_sequence(42)
    .into();
    let expected = original.clone().at_operator(0, PipelineOperation::Pull);
    let error_state = pipeline.state.error_state();
    let checked = Arc::new(AtomicBool::new(false));
    *pipeline.control.close_check.lock().unwrap() = Some(Box::new({
        let expected = expected.clone();
        let checked = checked.clone();
        let error_state = error_state.clone();
        move || {
            assert_eq!(error_state.error(), Some(expected));
            checked.store(true, Ordering::Release);
        }
    }));
    let exit = pipeline.control.exit.hold();
    *pipeline.control.error.lock().unwrap() = Some(original);
    assert_eq!(
        pipeline.driver.process(TURN),
        DriverState::Failed(expected.clone()),
        "the failure does not wait for the close"
    );
    assert!(checked.load(Ordering::Acquire));
    assert_eq!(error_state.error(), Some(expected.clone()));
    assert_eq!(pipeline.source.claims.load(Ordering::Acquire), 1);
    assert!(poll_driver_exit(&mut pipeline.driver).is_pending());
    exit.request_stop();
    assert!(poll_driver_exit(&mut pipeline.driver).is_ready());
    assert_eq!(error_state.error(), Some(expected));
}

#[test]
fn a_wake_inside_the_poll_is_rechecked_before_the_driver_parks() {
    let mut pipeline = pipeline();
    *pipeline.control.staged.lock().expect("staged") = Some(one_row(1));
    pipeline
        .control
        .wake_inside_poll
        .store(true, Ordering::Release);

    // The poll returns Pending after waking itself: the driver must not
    // park on a wake it already received. The worker rechecks and delivers
    // that row in the current turn, then parks on the next empty poll.
    assert!(matches!(
        pipeline.driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    assert_eq!(*pipeline.values.lock().expect("values"), vec![1]);
}

#[test]
fn a_wake_after_the_poll_moves_past_the_parked_generation() {
    let mut pipeline = pipeline();
    assert!(matches!(
        pipeline.driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    let (observable, generation, _) = pipeline
        .driver
        .blocked_observable_snapshot()
        .expect("parked on the stream");

    pipeline.control.push(one_row(2));
    pipeline.control.wake();
    assert!(
        observable.generation() > generation,
        "the stream's waker wakes the parked driver"
    );
    assert!(matches!(
        pipeline.driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    assert_eq!(*pipeline.values.lock().expect("values"), vec![2]);
    assert_eq!(
        pipeline.source.claims.load(Ordering::Acquire),
        1,
        "one stream, claimed once"
    );
}

#[test]
fn end_of_stream_ends_the_driver_whose_exit_waits_for_the_source() {
    let mut pipeline = pipeline();
    let ticket = pipeline.control.exit.hold();
    pipeline.control.push(one_row(3));
    pipeline.control.ended.store(true, Ordering::Release);

    let state = run_until_parked(&mut pipeline.driver);
    assert_eq!(state, DriverState::Finished);
    assert!(
        pipeline.control.close_requested.load(Ordering::Acquire),
        "end of stream closes the stream, which stops its operations"
    );
    assert_eq!(*pipeline.values.lock().expect("values"), vec![3]);
    assert!(poll_driver_exit(&mut pipeline.driver).is_pending());
    assert!(poll_driver_exit(&mut pipeline.driver).is_pending());
    let (wake, generation) = pipeline.driver.exit_wait();
    assert_eq!(wake.generation(), generation);

    ticket.request_stop();
    assert!(
        wake.generation() > generation,
        "the source wakes the leaving driver"
    );
    assert!(poll_driver_exit(&mut pipeline.driver).is_ready());
}

#[test]
fn pending_source_close_does_not_prevent_downstream_eos() {
    let state = Arc::new(RuntimeState::default());
    let control = Arc::new(StreamControl::default());
    let operation = control.exit.hold();
    let (scan, source, _) = observed_stream_scan_source_in(&control, &state);
    let values = Arc::new(Mutex::new(Vec::new()));
    let finishes = Arc::new(AtomicUsize::new(0));
    let finish_count = finishes.clone();
    let sink = crate::exec::pipeline::shape::Transform::hydrating(CollectSink {
        values: values.clone(),
        // This admitted source operation owes the consumer its input EOS.
        // Its explicit end occurs in that same mandatory finalization.
        on_finish: Some(Box::new(move || {
            finish_count.fetch_add(1, Ordering::AcqRel);
            operation.request_stop();
        })),
    });
    let mut driver = Driver::new(1, vec![scan, Box::new(sink)], None, vec![], state, None);
    control.push(one_row(3));
    control.ended.store(true, Ordering::Release);
    assert_eq!(run_until_parked(&mut driver), DriverState::Finished);
    assert!(poll_driver_exit(&mut driver).is_ready());
    assert_eq!(*values.lock().unwrap(), vec![3]);
    assert_eq!(finishes.load(Ordering::Acquire), 1);
    assert!(control.close_requested.load(Ordering::Acquire));
    assert!(control.exit.is_exited());
    assert_eq!(source.claims.load(Ordering::Acquire), 1);
    drop(driver);
    assert_eq!(finishes.load(Ordering::Acquire), 1);
}

#[test]
fn beginning_exit_without_polling_it_still_stops_the_stream() {
    let control = Arc::new(StreamControl::default());
    let (mut scan, _source) = stream_scan_source(&control);
    let _ticket = control.exit.hold();
    let step = scan.drive_for_test(&RuntimeState::default()).expect("poll");
    assert!(step.output.is_none());
    assert!(matches!(step.next, NextStep::Wait(_)));

    scan.begin_exit(ExitReason::Finished).expect("begin exit");
    drop(scan);
    assert!(control.close_requested.load(Ordering::Acquire));
    assert!(
        control.exit.is_requested(),
        "beginning the exit already asked the stream to stop"
    );
}

// A compiled scan source owns no conjunct, runtime filter or limit: every
// nonempty chunk its stream delivers is handed on as read.
#[test]
fn a_compiled_scan_source_hands_every_chunk_on_as_read() {
    let control = Arc::new(StreamControl::default());
    let source = Arc::new(ScriptedSource {
        control: Arc::clone(&control),
        claims: AtomicUsize::new(0),
    });
    let op: Arc<dyn ScanOp> = Arc::new(StreamScanOp {
        source: Arc::clone(&source),
        backpressure: Arc::new(Mutex::new(Vec::new())),
    });
    let factory = StreamScanSourceOperatorFactory::new_compiled(3, op, None);
    assert!(
        factory.name().contains("plan_node_id=3"),
        "{}",
        factory.name()
    );
    let mut scan = factory.create(1, 0);
    scan.set_construction_factory(actual_test_factory());
    scan.bind_runtime_state(&RuntimeState::default())
        .expect("bind compiled stream scan");
    let values = Arc::new(Mutex::new(Vec::new()));
    let mut driver = Driver::new(
        1,
        vec![
            scan,
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                CollectSink {
                    values: Arc::clone(&values),
                    on_finish: None,
                },
            )),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        None,
    );
    for value in [4, 5, 6] {
        control.push(one_row(value));
    }
    control.ended.store(true, Ordering::Release);

    assert_eq!(run_until_parked(&mut driver), DriverState::Finished);
    assert!(poll_driver_exit(&mut driver).is_ready());
    assert_eq!(*values.lock().expect("values"), vec![4, 5, 6]);
    assert_eq!(source.claims.load(Ordering::Acquire), 1);
}

#[test]
fn cancelling_a_stream_scan_starts_its_scan_s_terminal_cleanup() {
    let control = Arc::new(StreamControl::default());
    let (mut scan, _source) = stream_scan_source(&control);
    scan.begin_exit(ExitReason::Canceled).expect("begin exit");
    assert_eq!(control.terminations.load(Ordering::Acquire), 1);
    let ended = scan.drive_for_test(&RuntimeState::default()).unwrap();
    assert!(ended.output.is_none());
    assert!(matches!(ended.next, NextStep::Finished));
}

#[test]
fn a_stream_scan_preserves_the_connector_hold_on_handoff() {
    let fragment = crate::runtime::layout_probe::LayoutProbe::new("fragment_under_test");
    let state = RuntimeState::for_local_execution(None, None, None, None, None);
    let control = Arc::new(StreamControl::default());
    let (mut scan, _source, _) = observed_stream_scan_source_in(&control, &state);
    let mut input = one_row(3);
    input.attach_test_source(&fragment);
    let original = fragment.current();
    control.push(input);
    let chunk = scan
        .drive_for_test(&state)
        .map(|step| step.output)
        .expect("poll")
        .expect("the scripted chunk");
    assert_eq!(value_of(&chunk), 3);
    assert!(
        fragment.current() == original && original > 0,
        "the handed-out chunk keeps the original source hold"
    );
    drop(chunk);
    assert_eq!(fragment.current(), 0);
}

/// A sink that accepts input only while the test lets it.
struct GatedSink {
    open: Arc<AtomicBool>,
    values: Arc<Mutex<Vec<i32>>>,
    observable: Arc<Observable>,
}

impl OperatorLifecycle for GatedSink {
    fn name(&self) -> &str {
        "GATED_SINK"
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for GatedSink {}

impl crate::exec::pipeline::shape::SinkKernel for GatedSink {
    fn admission(
        &self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        _: &crate::exec::pipeline::input::RawInput,
    ) -> ExecutionResult<Option<crate::exec::pipeline::step::AdmissionNext>> {
        let generation = self.observable.generation();
        Ok((!self.open.load(Ordering::Acquire)).then(|| {
            crate::exec::pipeline::step::AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.observable.clone(),
                observed_generation: generation,
                deadline: None,
            })
        }))
    }
    fn consume(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SinkStep> {
        let chunk = input.into_chunk();
        self.values.lock().expect("values").push(value_of(&chunk));
        Ok(crate::exec::pipeline::shape::SinkStep::new(
            NextStep::NeedInput,
            chunk.len() as u64,
        ))
    }
}

#[test]
fn a_refused_chunk_pauses_the_scan_and_its_acceptance_resumes_it() {
    let control = Arc::new(StreamControl::default());
    let (scan, _source, backpressure) = observed_stream_scan_source(&control);
    let open = Arc::new(AtomicBool::new(false));
    let sink_observable = Arc::new(Observable::new());
    let values = Arc::new(Mutex::new(Vec::new()));
    let mut driver = Driver::new(
        1,
        vec![
            scan,
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                GatedSink {
                    open: Arc::clone(&open),
                    values: Arc::clone(&values),
                    observable: Arc::clone(&sink_observable),
                },
            )),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        None,
    );
    control.push(one_row(20));
    control.push(one_row(21));

    assert!(matches!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::OutputFull)
    ));
    assert_eq!(
        *backpressure.lock().expect("backpressure"),
        vec![true],
        "the downstream refused the scan's output"
    );

    open.store(true, Ordering::Release);
    sink_observable.notify_observers();
    assert!(matches!(
        driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    assert_eq!(*values.lock().expect("values"), vec![20, 21]);
    assert_eq!(
        *backpressure.lock().expect("backpressure"),
        vec![true, false],
        "accepting the output resumes the scan"
    );
}

/// A sink whose push blocks until the test releases it, so the downstream
/// is demonstrably busy.
struct BlockingSink {
    entered: mpsc::Sender<i32>,
    release: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl OperatorLifecycle for BlockingSink {
    fn name(&self) -> &str {
        "BLOCKING_SINK"
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for BlockingSink {}

impl crate::exec::pipeline::shape::SinkKernel for BlockingSink {
    fn consume(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SinkStep> {
        let chunk = input.into_chunk();
        self.entered.send(value_of(&chunk)).expect("entered");
        self.release
            .lock()
            .expect("release")
            .recv()
            .expect("released");
        Ok(crate::exec::pipeline::shape::SinkStep::new(
            NextStep::NeedInput,
            chunk.len() as u64,
        ))
    }
}

#[test]
fn the_scan_keeps_producing_while_a_second_worker_runs_the_downstream() {
    let control = Arc::new(StreamControl::default());
    let (scan, _source) = stream_scan_source(&control);
    let local_exchange = LocalExchange::new_handoff(1, 1, 1 << 20);
    let state = Arc::new(RuntimeState::default());
    let mut exchange_sink =
        LocalExchangeSinkOperatorFactory::new(-1, Arc::clone(&local_exchange)).create(1, 0);
    exchange_sink.set_construction_factory(actual_test_factory());
    exchange_sink
        .bind_runtime_state(&state)
        .expect("bind exchange queue ownership");
    let mut scan_driver = Driver::new(
        1,
        vec![scan, exchange_sink],
        None,
        Vec::new(),
        Arc::clone(&state),
        None,
    );
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let mut downstream = Driver::new(
        2,
        vec![
            LocalExchangeSourceOperatorFactory::new(-1, 1, Arc::clone(&local_exchange))
                .create(1, 0),
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                BlockingSink {
                    entered: entered_tx,
                    release: Arc::new(Mutex::new(release_rx)),
                },
            )),
        ],
        None,
        Vec::new(),
        Arc::clone(&state),
        None,
    );

    control.push(one_row(10));
    assert!(matches!(
        scan_driver.process(TURN),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    let queued = |local_exchange: &Arc<LocalExchange>| {
        local_exchange
            .partition_buffered_chunks(0)
            .map(|(chunks, _)| chunks)
            .expect("partition")
    };
    assert_eq!(queued(&local_exchange), 1);

    std::thread::scope(|scope| {
        let worker = scope.spawn(move || downstream.process(TURN));
        assert_eq!(
            entered_rx
                .recv_timeout(TURN)
                .expect("downstream is working"),
            10
        );

        // The downstream is busy inside its sink on another worker; the
        // scan driver still reads and hands its output on.
        control.push(one_row(11));
        control.push(one_row(12));
        control.wake();
        assert!(matches!(
            scan_driver.process(TURN),
            DriverState::Blocked(BlockedReason::InputEmpty)
        ));
        assert_eq!(queued(&local_exchange), 2, "the source moved on meanwhile");

        for _ in 0..3 {
            release_tx.send(()).expect("release");
        }
        let _ = worker.join().expect("downstream worker");
    });
}
pub(in crate::exec::operators) mod compiled_ordered;
mod cooperation;
mod stepping;
