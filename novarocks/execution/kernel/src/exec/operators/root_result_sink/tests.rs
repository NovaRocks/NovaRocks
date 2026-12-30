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
//! These tests drive the Sink through the private operator interface with a
//! scripted host writer. The real writer has its own public tests.

use super::*;
use crate::exec::chunk::{Chunk, ChunkSchema, ChunkSlotSchema};
use crate::exec::pipeline::{
    driver::Driver,
    global_driver_executor::{DriverGroupCompletion, DriverRunner, GlobalDriverExecutor},
    task_context::TaskContext,
};
use crate::runtime::observable::Observable;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::TaskCancelDetail;
use crate::runtime::task_control::{TaskExecutionControl, test_support::DeferredOwner};
use arrow::array::{ArrayRef, Int32Array};
use arrow::datatypes::DataType;
use novarocks_failure_types::{FailureClass, FailureFact, FailureProjection, FailureReason};
use novarocks_local_program::SlotId;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

#[derive(Default)]
struct Switches {
    /// No segment fits: the gate and encoding both wait for the host.
    full: AtomicBool,
    /// Only the segment that carries the End does not fit.
    end_full: AtomicBool,
    /// The memory pool admits no new input.
    restricted: AtomicBool,
    /// Reads closed.
    closed: AtomicBool,
    /// The writer call itself observes the stop.
    raced_stop: AtomicBool,
    /// Room appears after the next full answer was sampled.
    room_before_park: AtomicBool,
    panic: AtomicBool,
}

/// The host behind one scripted writer.
struct Host {
    writable: Arc<Observable>,
    switches: Switches,
    failure: Mutex<Option<ExecutionFailure>>,
    /// Encoding turns each batch needs before its last one.
    turns: usize,
    turn_time: Duration,
    accepted: Mutex<Vec<usize>>,
    started: AtomicUsize,
    advances: AtomicUsize,
    completed: AtomicUsize,
    stopped: AtomicUsize,
}
impl Host {
    fn with_turns(turns: usize, turn_time: Duration) -> Arc<Self> {
        Arc::new(Self {
            writable: Arc::new(Observable::new()),
            switches: Switches::default(),
            failure: Mutex::default(),
            turns,
            turn_time,
            accepted: Mutex::default(),
            started: AtomicUsize::new(0),
            advances: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            stopped: AtomicUsize::new(0),
        })
    }
    fn new() -> Arc<Self> {
        Self::with_turns(0, Duration::ZERO)
    }
    fn factory(self: &Arc<Self>) -> RootResultSinkOperatorFactory {
        RootResultSinkOperatorFactory::try_new(
            Box::new(Writer {
                host: Arc::clone(self),
                input: None,
                turns: 0,
                finishing: false,
                ended: false,
            }),
            1,
        )
        .unwrap()
    }
    fn sink(self: &Arc<Self>) -> Box<dyn Operator> {
        self.factory().create(1, 0)
    }
    fn make_room(&self) {
        self.switches.full.store(false, Ordering::SeqCst);
        self.switches.restricted.store(false, Ordering::SeqCst);
        self.writable.notify_observers();
    }
    fn accepted_rows(&self) -> usize {
        self.accepted.lock().unwrap().iter().sum()
    }
    fn completed(&self) -> usize {
        self.completed.load(Ordering::SeqCst)
    }
    fn stopped(&self) -> usize {
        self.stopped.load(Ordering::SeqCst)
    }
    fn check_stop(&self) -> ExecutionResult<bool> {
        if self.switches.raced_stop.load(Ordering::SeqCst) {
            return Err(ExecutionFailure::from_domain(RacedStop));
        }
        Ok(self.switches.closed.load(Ordering::SeqCst))
    }
    /// The writable generation to wait on, when `switch` is set.
    fn blocked(&self, switch: &AtomicBool) -> Option<u64> {
        let seen = self.writable.generation();
        let blocked = switch.load(Ordering::SeqCst);
        if blocked && self.switches.room_before_park.swap(false, Ordering::SeqCst) {
            self.make_room();
        }
        blocked.then_some(seen)
    }
}

struct Writer {
    host: Arc<Host>,
    input: Option<Chunk>,
    turns: usize,
    finishing: bool,
    ended: bool,
}
impl RootResultWriter for Writer {
    fn start(&mut self) {
        self.host.started.fetch_add(1, Ordering::SeqCst);
    }
    fn gate(&mut self) -> ExecutionResult<RootInputGate> {
        if self.host.check_stop()? {
            return Ok(RootInputGate::Closed);
        }
        if let Some(seen) = self.host.blocked(&self.host.switches.full) {
            return Ok(RootInputGate::Full(seen));
        }
        if let Some(seen) = self.host.blocked(&self.host.switches.restricted) {
            return Ok(RootInputGate::Restricted(seen));
        }
        Ok(RootInputGate::Open)
    }
    fn accept(&mut self, input: Chunk) -> ExecutionResult<()> {
        assert!(self.input.is_none(), "one batch at a time");
        self.host.accepted.lock().unwrap().push(input.len());
        self.input = Some(input);
        self.turns = self.host.turns;
        Ok(())
    }
    fn advance(&mut self) -> ExecutionResult<RootWriterStep> {
        self.host.advances.fetch_add(1, Ordering::SeqCst);
        if self.host.check_stop()? {
            return Ok(RootWriterStep::Closed);
        }
        if let Some(failure) = self.host.failure.lock().unwrap().take() {
            return Err(failure);
        }
        assert!(
            !self.host.switches.panic.swap(false, Ordering::SeqCst),
            "scripted encoder panic"
        );
        if let Some(seen) = self.host.blocked(&self.host.switches.full) {
            return Ok(RootWriterStep::Full(seen));
        }
        if self.input.is_some() {
            if self.turns != 0 {
                self.turns -= 1;
                std::thread::sleep(self.host.turn_time);
                return Ok(RootWriterStep::Progress);
            }
            self.input = None;
            return Ok(RootWriterStep::InputDone);
        }
        assert!(self.finishing, "nothing to encode");
        self.ended = true;
        self.host.completed.fetch_add(1, Ordering::SeqCst);
        Ok(RootWriterStep::Complete)
    }
    fn finish(&mut self) {
        self.finishing = true;
        if self.host.switches.end_full.load(Ordering::SeqCst) {
            self.host.switches.full.store(true, Ordering::SeqCst);
        }
    }
    fn stop(&mut self) {
        if !std::mem::replace(&mut self.ended, true) {
            self.host.stopped.fetch_add(1, Ordering::SeqCst);
        }
        self.input = None;
    }
    fn writable(&self) -> Arc<Observable> {
        Arc::clone(&self.host.writable)
    }
}
impl Drop for Writer {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Debug)]
struct RacedStop;
impl std::fmt::Display for RacedStop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the host observed its closed reads")
    }
}
impl std::error::Error for RacedStop {}
impl FailureProjection for RacedStop {
    fn failure_fact(&self) -> FailureFact {
        FailureFact::stop_observation(
            crate::runtime::task::ExecutionReason::TaskControlObservedStop.reason(),
        )
    }
}

fn chunk_of(array: ArrayRef) -> Chunk {
    let schema = Arc::new(
        ChunkSchema::try_new(vec![ChunkSlotSchema::new_with_field(
            SlotId::new(1),
            arrow::datatypes::Field::new("value", DataType::Int32, false),
            None,
            None,
        )])
        .unwrap(),
    );
    let batch =
        arrow::record_batch::RecordBatch::try_new(schema.arrow_schema_ref(), vec![array]).unwrap();
    Chunk::new_with_chunk_schema(batch, schema)
}
fn chunk(rows: i32) -> Chunk {
    chunk_of(Arc::new(Int32Array::from_iter_values(0..rows)))
}
fn exhausted() -> ExecutionFailure {
    novarocks_functions::KernelFailure::ResourceExhausted.into()
}

fn with_step<T>(state: &RuntimeState, action: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
    let control = state.error_state();
    let mut work = crate::exec::pipeline::driver_step::DriverTurn::new(std::num::NonZeroU64::MIN);
    action(&mut DriverStep::new(
        &control,
        &mut work,
        &mut novarocks_value_arrays::decode::ValueConversionContext::default(),
    ))
}
fn reserve(sink: &mut Box<dyn Operator>, state: &RuntimeState) -> UpstreamPull {
    with_step(state, |ctx| sink.reserve_upstream(ctx)).unwrap()
}
fn push(sink: &mut Box<dyn Operator>, state: &RuntimeState, input: Chunk) -> InputResult {
    with_step(state, |ctx| sink.try_push(ctx, RawInput::for_test(input)))
}
fn accept(sink: &mut Box<dyn Operator>, state: &RuntimeState, input: Chunk) {
    let InputResult::Accepted(step) = push(sink, state, input) else {
        panic!("an idle Sink takes one batch");
    };
    assert_eq!(step.unwrap().committed_rows, 0, "taken, not yet encoded");
}
fn drive(sink: &mut Box<dyn Operator>, state: &RuntimeState) -> ExecutionResult<StepResult> {
    with_step(state, |ctx| sink.drive(ctx))
}

/// A Task whose accepted conclusion lags its proposals.
fn deferred_task() -> (RuntimeState, Arc<DeferredOwner>, Arc<TaskExecutionControl>) {
    let owner = DeferredOwner::new();
    let control = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let state = RuntimeState::new(
        None,
        None,
        None,
        None,
        Arc::new(RuntimeErrorState::for_task(control.clone())),
    );
    (state, owner, control)
}
fn task_stop_wait(next: NextStep, state: &RuntimeState) -> WaitFact {
    let NextStep::Wait(wait) = next else {
        panic!("a closed Root waits for its Task");
    };
    assert_eq!(wait.reason, WaitReason::Dependency);
    assert!(Arc::ptr_eq(
        &wait.observable,
        &state.error_state().stop_observable()
    ));
    assert!(wait.deadline.is_none());
    assert!(!wait.is_ready());
    wait
}

#[test]
fn driver_identity_and_frozen_dop_have_no_fallback() {
    let host = Host::new();
    let factory = host.factory();
    factory.bind_pipeline_dop(1).unwrap();
    assert!(factory.bind_pipeline_dop(2).is_err());
    assert!(factory.create(2, 1).prepare().is_err());
    factory.create(1, 0).prepare().unwrap();
    let repeated = factory.create(1, 0).prepare().unwrap_err();
    assert_eq!(
        repeated.failure_fact(),
        ExecutionFailure::from(RootReceiverFailure::InvalidDop).failure_fact()
    );

    let refused = Host::new();
    for dop in [0, 2] {
        let writer = Writer {
            host: Arc::clone(&refused),
            input: None,
            turns: 0,
            finishing: false,
            ended: false,
        };
        assert!(RootResultSinkOperatorFactory::try_new(Box::new(writer), dop).is_err());
    }
    assert_eq!(refused.stopped(), 2, "a refused writer is stopped");
}

#[test]
fn the_writer_starts_with_its_driver_even_when_no_input_ever_arrives() {
    let state = RuntimeState::default();
    for started in [false, true] {
        let host = Host::new();
        let mut sink = host.sink();
        sink.prepare().unwrap();
        if started {
            sink.activate(&state).unwrap();
        }
        // The upstream was never ready, so the sink was asked for nothing.
        sink.begin_exit(ExitReason::Canceled).unwrap();
        drop(sink);
        assert_eq!(
            host.started.load(Ordering::SeqCst),
            usize::from(started),
            "a refused driver never starts"
        );
        assert_eq!((host.completed(), host.stopped()), (0, 1));
    }
}

#[test]
fn one_batch_is_encoded_before_the_next_pull_and_reports_its_rows_once() {
    let host = Host::with_turns(1, Duration::ZERO);
    let state = RuntimeState::default();
    let mut sink = host.sink();
    assert!(matches!(reserve(&mut sink, &state), UpstreamPull::Pull));
    accept(&mut sink, &state, chunk(3));
    assert!(matches!(reserve(&mut sink, &state), UpstreamPull::Busy));
    let InputResult::Deferred { input, next } = push(&mut sink, &state, chunk(5)) else {
        panic!("the caller keeps a batch that does not fit yet");
    };
    assert_eq!(input.rows(), 5);
    assert!(matches!(next, AdmissionNext::ResumeExisting));

    let partial = drive(&mut sink, &state).unwrap();
    assert!(matches!(partial.next, NextStep::Runnable));
    assert_eq!(partial.committed_rows, 0);
    let done = drive(&mut sink, &state).unwrap();
    assert!(matches!(done.next, NextStep::NeedInput));
    assert_eq!(done.committed_rows, 3);
    assert!(matches!(reserve(&mut sink, &state), UpstreamPull::Pull));

    accept(&mut sink, &state, chunk(0));
    with_step(&state, |ctx| sink.finish(ctx)).unwrap();
    assert!(matches!(reserve(&mut sink, &state), UpstreamPull::Busy));
    let mut rows = 0;
    loop {
        let step = drive(&mut sink, &state).unwrap();
        rows += step.committed_rows;
        match step.next {
            NextStep::Runnable => {}
            NextStep::Finished => break,
            _ => panic!("an open host never parks its Sink"),
        }
    }
    assert_eq!(rows, 0);
    assert_eq!(*host.accepted.lock().unwrap(), [3, 0]);
    sink.begin_exit(ExitReason::Finished).unwrap();
    drop(sink);
    assert_eq!((host.completed(), host.stopped()), (1, 0));
}

#[test]
fn waits_name_what_is_missing_and_see_room_that_arrives_before_they_park() {
    let host = Host::new();
    let state = RuntimeState::default();
    let mut sink = host.sink();
    for (switch, reason) in [
        (&host.switches.full, WaitReason::Output),
        (&host.switches.restricted, WaitReason::Memory),
    ] {
        for before_park in [false, true] {
            switch.store(true, Ordering::SeqCst);
            host.switches
                .room_before_park
                .store(before_park, Ordering::SeqCst);
            let UpstreamPull::Wait(wait) = reserve(&mut sink, &state) else {
                panic!("a blocked host stops the next pull");
            };
            assert_eq!(wait.reason, reason);
            assert_eq!(wait.is_ready(), before_park);
            host.make_room();
            assert!(wait.is_ready());
            assert!(matches!(reserve(&mut sink, &state), UpstreamPull::Pull));
        }
    }
    accept(&mut sink, &state, chunk(3));
    host.switches.full.store(true, Ordering::SeqCst);
    let parked = drive(&mut sink, &state).unwrap();
    assert_eq!(parked.committed_rows, 0);
    assert!(matches!(&parked.next, NextStep::Wait(wait) if wait.reason == WaitReason::Output));
    let advances = host.advances.load(Ordering::SeqCst);
    drive(&mut sink, &state).unwrap();
    assert_eq!(
        host.advances.load(Ordering::SeqCst),
        advances,
        "an unfulfilled wait does not call the writer again"
    );
    host.make_room();
    assert_eq!(drive(&mut sink, &state).unwrap().committed_rows, 3);
}

#[test]
fn every_closed_entry_waits_for_the_real_task_failure() {
    #[derive(Clone, Copy, Debug)]
    enum Entry {
        Reserve,
        Drive,
        FinishStep,
    }
    for raced in [false, true] {
        for entry in [Entry::Reserve, Entry::Drive, Entry::FinishStep] {
            let host = Host::new();
            let (state, owner, control) = deferred_task();
            let mut sink = host.sink();
            sink.bind_runtime_state(&state).unwrap();
            sink.activate(&state).unwrap();
            match entry {
                Entry::Reserve => {}
                Entry::Drive => accept(&mut sink, &state, chunk(3)),
                Entry::FinishStep => with_step(&state, |ctx| sink.finish(ctx)).unwrap(),
            }
            let switch = if raced {
                &host.switches.raced_stop
            } else {
                &host.switches.closed
            };
            switch.store(true, Ordering::SeqCst);
            let next = match entry {
                Entry::Reserve => match reserve(&mut sink, &state) {
                    UpstreamPull::Wait(wait) => NextStep::Wait(wait),
                    _ => panic!("a closed Root takes no more input"),
                },
                Entry::Drive | Entry::FinishStep => {
                    let step = drive(&mut sink, &state).unwrap();
                    assert!(step.output.is_none());
                    assert_eq!(step.committed_rows, 0);
                    step.next
                }
            };
            let wait = task_stop_wait(next, &state);
            assert_eq!(owner.pending_len(), 0, "{entry:?}: no second cause");
            assert!(state.error_state().error().is_none());

            let original = exhausted();
            control.report_failure(original.clone());
            assert!(!wait.is_ready(), "a proposal is not a conclusion");
            owner.advance_all();
            assert!(wait.is_ready());
            let observed = match entry {
                Entry::Reserve => {
                    with_step(&state, |ctx| sink.reserve_upstream(ctx).map(|_| ())).unwrap_err()
                }
                Entry::Drive | Entry::FinishStep => drive(&mut sink, &state).unwrap_err(),
            };
            assert!(observed.same_occurrence(&original), "{entry:?}");
            assert_eq!(owner.pending_len(), 0);
            sink.begin_exit(ExitReason::Failed).unwrap();
            assert_eq!((host.completed(), host.stopped()), (0, 1));
        }
    }
}

struct ForeignBacking {
    _values: Box<[i32]>,
    drops: Arc<AtomicUsize>,
}
impl Drop for ForeignBacking {
    fn drop(&mut self) {
        self.drops.fetch_add(1, Ordering::SeqCst);
        panic!("foreign backing refuses to leave");
    }
}

#[test]
fn a_panicking_input_destructor_is_a_cleanup_error_and_keeps_the_task_cause() {
    use arrow::buffer::{Buffer, ScalarBuffer};
    let drops = Arc::new(AtomicUsize::new(0));
    let values = vec![7_i32, 11, 19].into_boxed_slice();
    let pointer = std::ptr::NonNull::new(values.as_ptr().cast_mut().cast::<u8>()).unwrap();
    let backing = Arc::new(ForeignBacking {
        _values: values,
        drops: drops.clone(),
    });
    // SAFETY: the custom owner keeps the initialized, aligned i32 region until
    // the last Arrow alias leaves.
    let buffer =
        unsafe { Buffer::from_custom_allocation(pointer, 3 * std::mem::size_of::<i32>(), backing) };
    let input = chunk_of(Arc::new(Int32Array::new(
        ScalarBuffer::new(buffer, 0, 3),
        None,
    )));

    let host = Host::new();
    let state = RuntimeState::default();
    let mut sink = host.sink();
    accept(&mut sink, &state, input);
    let original = exhausted();
    state.error_state().set_error(original.clone());
    let cleanup = sink.begin_exit(ExitReason::Failed).unwrap_err();
    assert_eq!(
        cleanup.failure_fact(),
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(
                novarocks_failure_types::domain::EXECUTION,
                std::num::NonZeroU16::new(587).unwrap()
            ),
        )
    );
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert_eq!(host.stopped(), 1, "the host still learns of the stop");
    let kept = state.error_state().error().unwrap();
    assert!(kept.same_occurrence(&original));
    drop(sink);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
}

struct Batches {
    left: usize,
    pulls: Arc<AtomicUsize>,
}
impl OperatorLifecycle for Batches {
    fn name(&self) -> &str {
        "ROOT_TEST_SOURCE"
    }
}
impl StepOperator for Batches {
    fn initial_step(&self) -> NextStep {
        NextStep::Runnable
    }
    fn try_push(&mut self, _: &mut DriverStep<'_>, _: RawInput) -> InputResult {
        panic!("a source takes no input")
    }
    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.pulls.fetch_add(1, Ordering::SeqCst);
        self.left -= 1;
        let next = if self.left == 0 {
            NextStep::Finished
        } else {
            NextStep::Runnable
        };
        Ok(StepResult::new(Some(chunk(3)), next, 3))
    }
    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        Ok(())
    }
}

/// One Task with a source and the Sink on the real scheduler.
struct Running {
    state: Arc<RuntimeState>,
    completion: Arc<DriverGroupCompletion>,
    pulls: Arc<AtomicUsize>,
}
impl Running {
    fn submit(executor: &GlobalDriverExecutor, id: i64, host: &Arc<Host>, batches: usize) -> Self {
        let state = Arc::new(RuntimeState::default());
        let key = Some((61_001 + id, 61_002));
        let pulls = Arc::new(AtomicUsize::new(0));
        let completion = DriverGroupCompletion::new(1, state.error_state());
        let source = Batches {
            left: batches,
            pulls: pulls.clone(),
        };
        executor.submit_all(
            [DriverRunner::new(
                Driver::new(
                    0,
                    vec![Box::new(source), host.sink()],
                    None,
                    vec![],
                    state.clone(),
                    key,
                ),
                completion.clone(),
                Arc::new(TaskContext::new(None, state.clone(), key, None, None)),
                Duration::from_millis(5),
            )]
            .into_iter()
            .collect(),
        );
        Self {
            state,
            completion,
            pulls,
        }
    }
    fn stopped(&self) -> ExecutionResult<()> {
        await_fact(|| self.completion.stopped_fact().is_some());
        self.completion.stopped_fact().unwrap().conclusion()
    }
}
fn await_fact(mut fact: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fact() {
        assert!(Instant::now() < deadline, "the scheduler did not progress");
        std::thread::sleep(Duration::from_millis(1));
    }
}
/// The Sink's driver is parked on the host.
fn await_parked(host: &Host) {
    await_fact(|| host.writable.live_registrations() != 0);
}

#[test]
fn a_parked_driver_resumes_on_room_and_finishes_without_a_stop() {
    let executor = GlobalDriverExecutor::new(1);
    let host = Host::new();
    host.switches.full.store(true, Ordering::SeqCst);
    let running = Running::submit(&executor, 0, &host, 4);
    await_parked(&host);
    assert_eq!(running.pulls.load(Ordering::SeqCst), 0);
    // Room between sampling and parking must not be lost either.
    host.switches.room_before_park.store(true, Ordering::SeqCst);
    host.writable.notify_observers();
    assert_eq!(running.stopped(), Ok(()));
    assert_eq!(host.accepted_rows(), 12);
    assert_eq!((host.completed(), host.stopped()), (1, 0));
    executor.shutdown().unwrap();
}

#[test]
fn a_stop_ends_a_parked_driver_at_once_and_never_reports_success() {
    let executor = GlobalDriverExecutor::new(1);
    for (id, cause) in [
        TaskCancelDetail::new("cancel a parked Root").into(),
        exhausted(),
    ]
    .into_iter()
    .enumerate()
    {
        for parked_on_end in [false, true] {
            let host = Host::new();
            let cause: ExecutionFailure = ExecutionFailure::clone(&cause);
            if parked_on_end {
                // Everything is encoded except the End.
                host.switches.end_full.store(true, Ordering::SeqCst);
            } else {
                host.switches.restricted.store(true, Ordering::SeqCst);
            }
            let running = Running::submit(&executor, id as i64, &host, 1);
            await_parked(&host);
            assert_eq!(host.started.load(Ordering::SeqCst), 1);
            assert_eq!(host.accepted_rows(), if parked_on_end { 3 } else { 0 });
            assert!(running.completion.stopped_fact().is_none());
            running.state.error_state().set_error(cause.clone());
            assert!(running.stopped().unwrap_err().same_occurrence(&cause));
            assert_eq!((host.completed(), host.stopped()), (0, 1));
        }
    }
    executor.shutdown().unwrap();
}

#[test]
fn a_batch_spans_time_slices_while_another_driver_progresses() {
    let executor = GlobalDriverExecutor::new(1);
    let slow = Host::with_turns(100, Duration::from_millis(1));
    let first = Running::submit(&executor, 0, &slow, 1);
    await_fact(|| slow.advances.load(Ordering::SeqCst) != 0);
    let quick = Host::new();
    let second = Running::submit(&executor, 1, &quick, 3);
    assert_eq!(second.stopped(), Ok(()));
    assert!(
        first.completion.stopped_fact().is_none(),
        "the only thread left the long batch"
    );
    assert_eq!(first.stopped(), Ok(()));
    assert_eq!(slow.accepted_rows(), 3);
    assert_eq!(quick.accepted_rows(), 9);
    // One hundred partial turns, the batch and the End.
    assert_eq!(slow.advances.load(Ordering::SeqCst), 102);
    executor.shutdown().unwrap();
}

#[test]
fn an_encoding_error_or_panic_fails_only_its_own_task() {
    let executor = GlobalDriverExecutor::new(1);
    for panics in [false, true] {
        let broken = Host::new();
        broken.switches.restricted.store(true, Ordering::SeqCst);
        let healthy = Host::new();
        healthy.switches.restricted.store(true, Ordering::SeqCst);
        let failing = Running::submit(&executor, 0, &broken, 2);
        let passing = Running::submit(&executor, 1, &healthy, 2);
        await_parked(&broken);
        await_parked(&healthy);
        let cause = exhausted();
        if panics {
            broken.switches.panic.store(true, Ordering::SeqCst);
        } else {
            *broken.failure.lock().unwrap() = Some(cause.clone());
        }
        broken.make_room();
        let failure = failing.stopped().unwrap_err();
        if panics {
            assert_eq!(failure.failure_fact().class(), FailureClass::Unexpected);
            assert!(failure.detail().contains("scripted encoder panic"));
        } else {
            assert!(failure.same_occurrence(&cause));
        }
        assert_eq!((broken.completed(), broken.stopped()), (0, 1));
        assert!(passing.completion.stopped_fact().is_none());
        healthy.make_room();
        assert_eq!(passing.stopped(), Ok(()));
        assert_eq!(healthy.accepted_rows(), 6);
    }
    executor.shutdown().unwrap();
}

#[test]
fn output_is_measured_when_the_writer_takes_it_and_not_on_a_refused_push() {
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let control = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let state = RuntimeState::new(
        None,
        None,
        None,
        None,
        Arc::new(RuntimeErrorState::for_task(control.clone())),
    );
    let output = || {
        let counters = control.execution_measurements().unwrap().snapshot();
        (counters.output_rows, counters.output_bytes)
    };
    let mut sink = Host::with_turns(1, Duration::ZERO).sink();
    assert_eq!(output(), (Some(0), Some(0)));
    accept(&mut sink, &state, chunk(3));
    assert_eq!(output(), (Some(3), Some(12)));
    for _ in 0..2 {
        assert!(matches!(
            push(&mut sink, &state, chunk(5)),
            InputResult::Deferred { .. }
        ));
    }
    drive(&mut sink, &state).unwrap();
    drive(&mut sink, &state).unwrap();
    assert_eq!(output(), (Some(3), Some(12)), "encoding adds nothing");
    accept(&mut sink, &state, chunk(5));
    assert_eq!(output(), (Some(8), Some(32)));
}
