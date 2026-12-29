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

mod cpu_time;
mod handoff;

fn assert_executor_shutdown(result: crate::runtime::task::ExecutionResult<()>) {
    use novarocks_failure_types::FailureProjection;
    use std::error::Error;
    let failure = result.expect_err("driver must retain the accepted shutdown cause");
    let expected = super::super::driver_failure::DriverFailure::ExecutorShutdown;
    assert_eq!(failure.failure_fact(), expected.failure_fact());
    assert_eq!(failure.to_string(), "driver executor is shutting down");
    let source = failure
        .source()
        .unwrap()
        .source()
        .unwrap()
        .downcast_ref::<super::super::driver_failure::DriverFailure>()
        .unwrap();
    assert_eq!(source, &expected);
}

use super::*;
use std::sync::mpsc;
use std::thread;

use crate::exec::pipeline::operator::{ExitReason, Operator};
use crate::exec::pipeline::operator_exit::{ExitWait, test_support::ExitProbe};
use crate::runtime::runtime_state::RuntimeState;

/// A refusal leaves every runner with the caller.
fn refuse_closed(executor: &GlobalDriverExecutor, runners: &mut Runners) -> ExecutionFailure {
    let count = runners.len();
    let refusal = executor.submit(runners).unwrap_err();
    assert!(matches!(refusal, SubmitRefusal::Closed));
    assert_eq!(runners.len(), count);
    refusal.into()
}

fn wait_until(timeout: Duration, predicate: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return true;
        }
        thread::yield_now();
    }
    predicate()
}

/// Asynchronous work that keeps its operator leaving until the test ends it.
struct PendingWork {
    pending: AtomicBool,
    ended: Observable,
    begins: Mutex<Vec<ExitReason>>,
    polls: AtomicUsize,
    exits: AtomicUsize,
}

impl PendingWork {
    fn new(pending: bool) -> Arc<Self> {
        Arc::new(Self {
            pending: AtomicBool::new(pending),
            ended: Observable::new(),
            begins: Mutex::new(Vec::new()),
            polls: AtomicUsize::new(0),
            exits: AtomicUsize::new(0),
        })
    }

    fn begin(&self, reason: ExitReason) {
        self.begins.lock().unwrap().push(reason);
    }

    fn poll(&self, wait: &mut ExitWait, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        self.polls.fetch_add(1, Ordering::AcqRel);
        let exit = wait.poll(&self.ended, cx, || {
            Ok(!self.pending.load(Ordering::Acquire))
        });
        if exit.is_ready() {
            self.exits.fetch_add(1, Ordering::AcqRel);
        }
        exit
    }

    fn finish(&self) {
        self.pending.store(false, Ordering::Release);
        self.ended.notify_observers();
    }

    fn begins(&self) -> Vec<ExitReason> {
        self.begins.lock().unwrap().clone()
    }

    fn polls(&self) -> usize {
        self.polls.load(Ordering::Acquire)
    }

    fn exits(&self) -> usize {
        self.exits.load(Ordering::Acquire)
    }
}

struct PendingAbortOperator {
    work: Arc<PendingWork>,
    exit_wait: ExitWait,
    only_after_cancel: bool,
    awaiting_cancel: Arc<Observable>,
}

impl OperatorLifecycle for PendingAbortOperator {
    fn name(&self) -> &str {
        "pending_abort"
    }

    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        self.work.begin(reason);
        Ok(())
    }

    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        self.work.poll(&mut self.exit_wait, cx)
    }
}

impl crate::exec::pipeline::shape::SourceKernel for PendingAbortOperator {
    fn start(&self) -> crate::exec::pipeline::shape::SourceStart {
        if self.only_after_cancel {
            crate::exec::pipeline::shape::SourceStart::Ready
        } else {
            crate::exec::pipeline::shape::SourceStart::Finished
        }
    }
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        Ok(crate::exec::pipeline::step::StepResult::new(
            None,
            crate::exec::pipeline::step::NextStep::Wait(crate::exec::pipeline::step::WaitFact {
                reason: crate::exec::pipeline::step::WaitReason::Input,
                observable: self.awaiting_cancel.clone(),
                observed_generation: self.awaiting_cancel.generation(),
                deadline: None,
            }),
            0,
        ))
    }
}
struct BlockingSource {
    entered: Arc<AtomicBool>,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl OperatorLifecycle for BlockingSource {
    fn name(&self) -> &str {
        "blocking_source"
    }
}

impl crate::exec::pipeline::shape::SourceKernel for BlockingSource {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        self.entered.store(true, Ordering::Release);
        let (released, cv) = &*self.gate;
        let mut released = released.lock().expect("blocking source gate lock");
        while !*released {
            released = cv.wait(released).unwrap_or_else(|error| error.into_inner());
        }
        Ok(crate::exec::pipeline::step::StepResult::new(
            None,
            crate::exec::pipeline::step::NextStep::Finished,
            0,
        ))
    }
}

struct PanickingSource;

impl OperatorLifecycle for PanickingSource {
    fn name(&self) -> &str {
        "panicking_source"
    }

    fn activate(&mut self, _state: &RuntimeState) -> ExecutionResult<()> {
        panic!("injected driver panic")
    }
}

impl crate::exec::pipeline::shape::SourceKernel for PanickingSource {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        panic!("injected driver panic")
    }
}

#[test]
fn m03a_driver_polls_and_destroys_each_task_under_its_own_binding() {
    use crate::runtime::execution_services::test_attributed_allocation;

    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    struct ObservedSource {
        owner: novarocks_memory::MemoryTrackingContext,
        observed: Arc<Mutex<Vec<(bool, bool)>>>,
    }
    impl ObservedSource {
        fn observe(&self, drop: bool) {
            let expected = self.owner.record_ref();
            let actual = test_attributed_allocation();
            self.observed
                .lock()
                .unwrap()
                .push((drop, actual == expected));
        }
    }
    impl Drop for ObservedSource {
        fn drop(&mut self) {
            self.observe(true);
        }
    }
    impl OperatorLifecycle for ObservedSource {
        fn name(&self) -> &str {
            "observed_source"
        }
    }
    impl crate::exec::pipeline::shape::SourceKernel for ObservedSource {
        fn poll_output(
            &mut self,
            _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
            self.observe(false);
            Ok(crate::exec::pipeline::step::StepResult::new(
                None,
                crate::exec::pipeline::step::NextStep::Finished,
                0,
            ))
        }
    }

    let manager = crate::runtime::execution_runtime::test_memory_manager();
    let executor = GlobalDriverExecutor::new(1);
    let submit = |id| {
        let execution =
            QueryExecutionId::new(QueryId::new(id, id), AttemptId::new(1).unwrap()).unwrap();
        let binding =
            crate::runtime::query_memory::test_query_memory_binding(execution, manager.clone());
        let observed = Arc::new(Mutex::new(Vec::new()));
        let source = ObservedSource {
            owner: binding.memory_context().clone(),
            observed: observed.clone(),
        };
        let runtime = Arc::new(RuntimeState::default().with_query_memory(Some(binding)));
        let task_ctx = Arc::new(TaskContext::new(
            None,
            Arc::clone(&runtime),
            None,
            None,
            None,
        ));
        let completion = DriverGroupCompletion::new(1, runtime.error_state());
        executor.submit_all(vec![DriverRunner::new(
            Driver::new(
                1,
                vec![Box::new(crate::exec::pipeline::shape::Source::new(source))],
                None,
                Vec::new(),
                runtime,
                None,
            ),
            completion.clone(),
            task_ctx,
            Duration::from_millis(1),
        )]);
        (completion, observed)
    };

    let a = submit(31101);
    let b = submit(31102);
    for (completion, observed) in [a, b] {
        assert!(wait_until(Duration::from_secs(5), || completion
            .stopped_fact()
            .is_some()));
        completion.wait().unwrap();
        assert_eq!(
            observed.lock().unwrap().as_slice(),
            &[(false, true), (true, true)]
        );
    }
    executor.shutdown().unwrap();
}

#[test]
fn stopped_observer_sees_driver_owned_backing_already_released() {
    struct OwnedBufferOperator {
        _buffer: Vec<u8>,
        _responsibility: crate::runtime::layout_probe::LayoutReceipt,
    }
    impl OperatorLifecycle for OwnedBufferOperator {
        fn name(&self) -> &str {
            "owned_buffer"
        }
    }
    impl crate::exec::pipeline::shape::SourceKernel for OwnedBufferOperator {
        fn start(&self) -> crate::exec::pipeline::shape::SourceStart {
            crate::exec::pipeline::shape::SourceStart::Finished
        }
        fn poll_output(
            &mut self,
            _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
            unreachable!("backing-only owner has no data work")
        }
    }
    let tracker = LayoutProbe::new("driver actual stop backing");
    let responsibility =
        crate::runtime::layout_probe::LayoutReceipt::try_new(512, tracker.clone()).unwrap();
    let operator = OwnedBufferOperator {
        _buffer: Vec::with_capacity(512),
        _responsibility: responsibility,
    };
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let observed_bytes = Arc::new(std::sync::atomic::AtomicI64::new(-1));
    let observed = Arc::clone(&observed_bytes);
    let original_tracker = tracker.clone();
    completion.bind_test_resources_finisher(move |_| {
        observed.store(original_tracker.current(), Ordering::Release);
    });
    let mut task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                operator,
            ))],
            None,
            Vec::new(),
            runtime_state,
            None,
        ),
        Arc::clone(&completion),
        task_ctx,
        Duration::from_millis(1),
    );
    assert_eq!(tracker.current(), 512);
    assert!(task.exit_step_on_worker().is_ready());
    assert!(completion.stopped_fact().is_some());
    assert_eq!(
        observed_bytes.load(Ordering::Acquire),
        0,
        "actual-stop callbacks must observe destruction of the driver's real backing"
    );
    assert_eq!(tracker.current(), 0);
}

#[test]
fn fragment_completion_wait_timeout_drains_before_returning_timeout_error() {
    let completion = DriverGroupCompletion::new(
        1,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let waiter = Arc::clone(&completion);
    let (result_tx, result_rx) = mpsc::sync_channel(1);

    let timeout_failure = ExecutionFailure::from(
        crate::exec::pipeline::driver_failure::DriverFailure::DeadlineExceeded(
            novarocks_failure_types::BoundedDetail::truncating("query timed out after 5 ms"),
        ),
    );
    let expected_timeout = timeout_failure.clone();
    let join = thread::spawn(move || {
        result_tx
            .send(waiter.wait_timeout(Duration::from_millis(5), timeout_failure))
            .expect("test receiver remains available");
    });

    let deadline = Instant::now() + Duration::from_secs(1);
    while !completion.should_abort() && Instant::now() < deadline {
        thread::yield_now();
    }
    assert!(
        completion.should_abort(),
        "timeout must initiate local cancellation"
    );
    assert!(
        result_rx.recv_timeout(Duration::from_millis(20)).is_err(),
        "timeout must not return before submitted drivers drain"
    );

    completion.driver_finished();
    let err = result_rx
        .recv_timeout(Duration::from_secs(1))
        .expect("waiter must return after the final driver drains")
        .expect_err("incomplete fragment should time out");
    join.join().expect("timeout waiter thread must not panic");

    assert!(err.same_occurrence(&expected_timeout));
    assert!(completion.should_abort());
}

#[test]
fn failed_conclusion_does_not_claim_that_drivers_stopped() {
    let completion = DriverGroupCompletion::new(
        2,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );

    let failure = ExecutionFailure::from(novarocks_functions::KernelFailure::DeadlineExceeded);
    let submitted_failure: crate::runtime::task::ExecutionFailure = failure.clone();
    completion.fail(submitted_failure.clone());
    assert!(
        completion
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&submitted_failure)
    );
    assert_eq!(completion.conclusion(), Some(Err(failure.clone())));
    assert_eq!(completion.remaining_drivers(), 2);
    assert_eq!(completion.stopped_fact(), None);

    assert!(!completion.driver_finished());
    assert_eq!(completion.remaining_drivers(), 1);
    assert_eq!(completion.stopped_fact(), None);

    assert!(completion.driver_finished());
    assert_eq!(completion.remaining_drivers(), 0);
    assert_eq!(
        completion
            .stopped_fact()
            .expect("final driver publishes actual stop")
            .conclusion(),
        Err(failure.clone())
    );
}

fn submission_group(
    count: usize,
    runtime: &Arc<RuntimeState>,
) -> (Arc<DriverGroupCompletion>, SubmissionShare) {
    let context = TaskContext::new(None, runtime.clone(), None, None, None);
    DriverGroupCompletion::with_submission(count, runtime.error_state(), context.event_scheduler())
}

#[test]
fn an_empty_group_stops_once_when_its_submission_share_returns() {
    let runtime = Arc::new(RuntimeState::default());
    let (completion, share) = submission_group(0, &runtime);
    let order = Arc::new(Mutex::new(Vec::new()));
    let seen = order.clone();
    let group = Arc::downgrade(&completion);
    completion.bind_test_resources_finisher(move |fact| {
        // The group is not locked while it reports.
        let group = group.upgrade().unwrap();
        assert_eq!(group.stopped_fact().as_ref(), Some(fact));
        seen.lock()
            .unwrap()
            .push(("job", fact.submitted(), fact.conclusion()));
    });
    let seen = order.clone();
    completion.bind_test_wall_time(move |fact| {
        seen.lock()
            .unwrap()
            .push(("wall", fact.submitted(), fact.conclusion()));
    });
    let original: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
    completion.fail(original.clone());
    assert!(completion.stopped_fact().is_none());
    assert!(order.lock().unwrap().is_empty(), "the start is undecided");
    share.mark_submitted();
    drop(share);
    assert!(!completion.driver_finished(), "the group already stopped");
    let expected = Err(original);
    assert_eq!(
        *order.lock().unwrap(),
        [("wall", true, expected.clone()), ("job", true, expected)]
    );
}

#[test]
fn a_group_whose_drivers_all_left_waits_for_its_submission_to_return() {
    let runtime = Arc::new(RuntimeState::default());
    let (completion, share) = submission_group(2, &runtime);
    assert!(!completion.driver_finished());
    assert!(!completion.driver_finished());
    assert!(completion.stopped_fact().is_none());
    // The step that starts the group can also unwind.
    let step = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let _share = share;
        panic!("injected start panic");
    }));
    assert!(step.is_err());
    let stopped = completion.stopped_fact().unwrap();
    assert!(!stopped.submitted());
    assert_eq!(stopped.conclusion(), Ok(()));
}

#[test]
fn stopped_subscription_before_and_after_transition_fires_once() {
    let completion = DriverGroupCompletion::new(
        1,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let before = Arc::new(AtomicUsize::new(0));
    let before_callback = Arc::clone(&before);
    completion.bind_test_resources_finisher(move |fact| {
        assert_eq!(fact.conclusion(), Ok(()));
        before_callback.fetch_add(1, Ordering::SeqCst);
    });

    assert!(completion.driver_finished());
    assert_eq!(before.load(Ordering::SeqCst), 1);

    let after = Arc::new(AtomicUsize::new(0));
    let after_callback = Arc::clone(&after);
    completion.bind_test_wall_time(move |fact| {
        assert_eq!(fact.conclusion(), Ok(()));
        after_callback.fetch_add(1, Ordering::SeqCst);
    });
    assert_eq!(after.load(Ordering::SeqCst), 1);
    assert!(!completion.driver_finished());
    assert_eq!(before.load(Ordering::SeqCst), 1);
    assert_eq!(after.load(Ordering::SeqCst), 1);
}

#[test]
fn stopped_observer_panic_before_transition_is_isolated() {
    let completion = DriverGroupCompletion::new(
        1,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let peer = DriverGroupCompletion::new(
        0,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let first = Arc::new(AtomicUsize::new(0));
    let first_callback = Arc::clone(&first);
    peer.bind_test_resources_finisher(move |fact| {
        assert_eq!(fact.conclusion(), Ok(()));
        first_callback.fetch_add(1, Ordering::SeqCst);
    });
    completion.bind_test_wall_time(|_| {
        panic!("injected stopped observer panic");
    });
    let last = Arc::new(AtomicUsize::new(0));
    let last_callback = Arc::clone(&last);
    completion.bind_test_resources_finisher(move |fact| {
        assert_eq!(fact.conclusion(), Ok(()));
        last_callback.fetch_add(1, Ordering::SeqCst);
    });

    assert!(completion.driver_finished());
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(last.load(Ordering::SeqCst), 1);
    assert_eq!(
        completion
            .stopped_fact()
            .expect("the terminal transition freezes a stopped fact")
            .conclusion(),
        Ok(())
    );
    assert!(!completion.driver_finished());
    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(last.load(Ordering::SeqCst), 1);
}

#[test]
fn stopped_observer_panic_after_transition_is_isolated() {
    let completion = DriverGroupCompletion::new(
        0,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let frozen = completion
        .stopped_fact()
        .expect("zero-driver completion starts stopped");
    let peer = DriverGroupCompletion::new(
        0,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let first = Arc::new(AtomicUsize::new(0));
    let first_callback = Arc::clone(&first);
    let expected = frozen.clone();
    peer.bind_test_resources_finisher(move |fact| {
        assert_eq!(fact, &expected);
        first_callback.fetch_add(1, Ordering::SeqCst);
    });
    completion.bind_test_wall_time(|_| {
        panic!("injected immediate stopped observer panic");
    });
    let last = Arc::new(AtomicUsize::new(0));
    let last_callback = Arc::clone(&last);
    completion.bind_test_resources_finisher(move |fact| {
        assert_eq!(fact.conclusion(), Ok(()));
        last_callback.fetch_add(1, Ordering::SeqCst);
    });

    assert_eq!(first.load(Ordering::SeqCst), 1);
    assert_eq!(last.load(Ordering::SeqCst), 1);
    assert_eq!(completion.stopped_fact(), Some(frozen));
}

#[test]
fn stopped_subscription_racing_the_last_driver_cannot_lose_wakeup() {
    for _ in 0..1_000 {
        let completion = DriverGroupCompletion::new(
            1,
            Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
        );
        let observed = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let finishing = Arc::clone(&completion);
        let finishing_barrier = Arc::clone(&barrier);
        let join = thread::spawn(move || {
            finishing_barrier.wait();
            finishing.driver_finished();
        });

        barrier.wait();
        let observed_callback = Arc::clone(&observed);
        completion.bind_test_resources_finisher(move |_| {
            observed_callback.fetch_add(1, Ordering::SeqCst);
        });
        join.join().expect("finishing thread must not panic");

        assert_eq!(observed.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn shutdown_is_idempotent_and_joins_every_runtime_thread() {
    let executor = GlobalDriverExecutor::new(2);
    let shared = Arc::clone(&executor.shared);
    let event_exited = executor.event_dispatcher.exit_probe();

    executor.shutdown().expect("first executor shutdown");
    executor.shutdown().expect("repeated executor shutdown");

    assert!(shared.admission_closed.load(Ordering::Acquire));
    assert!(shared.shutdown.load(Ordering::Acquire));
    assert_eq!(shared.live_workers.load(Ordering::Acquire), 0);
    assert!(event_exited.load(Ordering::Acquire));
    assert_eq!(
        executor
            .lifecycle
            .state
            .lock()
            .expect("executor lifecycle lock")
            .phase,
        ExecutorShutdownPhase::Joined
    );
}

#[test]
fn dropping_and_rebuilding_runtime_exits_owned_threads() {
    for _ in 0..8 {
        let executor = GlobalDriverExecutor::new(1);
        let shared = Arc::clone(&executor.shared);
        let event_exited = executor.event_dispatcher.exit_probe();

        drop(executor);

        assert!(wait_until(Duration::from_secs(1), || {
            shared.live_workers.load(Ordering::Acquire) == 0 && event_exited.load(Ordering::Acquire)
        }));
    }
}

#[test]
fn shutdown_does_not_publish_stopped_while_an_operator_still_leaves() {
    let executor = GlobalDriverExecutor::new(1);
    let work = PendingWork::new(true);
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((41_001, 41_002)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    executor.submit_all(vec![DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    work: work.clone(),
                    exit_wait: ExitWait::default(),
                    only_after_cancel: false,
                    awaiting_cancel: Arc::new(Observable::new()),
                },
            ))],
            None,
            Vec::new(),
            runtime_state,
            Some((41_001, 41_002)),
        ),
        Arc::clone(&completion),
        task_ctx,
        Duration::from_millis(1),
    )]);
    assert!(wait_until(Duration::from_secs(1), || work.polls() > 0));

    let error = executor
        .shutdown_with_timeout(Duration::from_millis(20))
        .expect_err("a live exit must keep shutdown incomplete");
    assert!(error.to_string().contains("did not stop within"));
    use novarocks_failure_types::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Control);
    assert_eq!(error.failure_fact().reason().code(), 513);
    assert_eq!(work.exits(), 0);
    assert_eq!(completion.stopped_fact(), None);

    work.finish();
    executor
        .shutdown_with_timeout(Duration::from_secs(1))
        .expect("the exit's end completes shutdown");
    assert_eq!(work.begins().len(), 1, "shutdown does not restart the exit");
    assert_eq!(work.exits(), 1);
    assert_executor_shutdown(
        completion
            .stopped_fact()
            .expect("actual stop follows the exit")
            .conclusion(),
    );
}

/// An operator without data work whose exit ends when the test says so.
struct WatchedPendingOperator {
    work: Arc<PendingWork>,
    exit_wait: ExitWait,
}

impl OperatorLifecycle for WatchedPendingOperator {
    fn name(&self) -> &str {
        "watched_pending"
    }

    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        self.work.begin(reason);
        Ok(())
    }

    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        self.work.poll(&mut self.exit_wait, cx)
    }
}

impl crate::exec::pipeline::shape::SourceKernel for WatchedPendingOperator {
    fn start(&self) -> crate::exec::pipeline::shape::SourceStart {
        crate::exec::pipeline::shape::SourceStart::Finished
    }
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        unreachable!("finished data has no work")
    }
}
struct PendingHarness {
    work: Arc<PendingWork>,
    completion: Arc<DriverGroupCompletion>,
    task_ctx: Arc<TaskContext>,
}

impl PendingHarness {
    fn submit(executor: &GlobalDriverExecutor, task_key: (i64, i64)) -> Self {
        Self::submit_with_runtime(executor, task_key, Arc::new(RuntimeState::default()))
    }

    fn submit_with_runtime(
        executor: &GlobalDriverExecutor,
        task_key: (i64, i64),
        runtime_state: Arc<RuntimeState>,
    ) -> Self {
        let work = PendingWork::new(true);
        let task_ctx = Arc::new(TaskContext::new(
            None,
            Arc::clone(&runtime_state),
            Some(task_key),
            None,
            None,
        ));
        let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
        executor.submit_all(vec![DriverRunner::new(
            Driver::new(
                1,
                vec![Box::new(crate::exec::pipeline::shape::Source::new(
                    WatchedPendingOperator {
                        work: Arc::clone(&work),
                        exit_wait: ExitWait::default(),
                    },
                ))],
                None,
                Vec::new(),
                runtime_state,
                Some(task_key),
            ),
            Arc::clone(&completion),
            Arc::clone(&task_ctx),
            Duration::from_millis(1),
        )]);
        Self {
            work,
            completion,
            task_ctx,
        }
    }

    /// Waits until the driver polled its exit and stopped polling, i.e. it
    /// is parked.
    fn wait_parked(&self) -> usize {
        assert!(wait_until(Duration::from_secs(1), || self.work.polls() > 0));
        let mut settled = self.work.polls();
        loop {
            thread::sleep(Duration::from_millis(20));
            let now = self.work.polls();
            if now == settled {
                return now;
            }
            settled = now;
        }
    }
}

#[test]
fn a_pending_exit_parks_until_its_work_wakes_it() {
    let executor = GlobalDriverExecutor::new(1);
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let view = owner.view(novarocks_execution_types::TaskFailurePhase::Execution);
    let measurements = view.execution_measurements().unwrap();
    let control = Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(
        Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution)),
    ));
    let runtime = Arc::new(RuntimeState::new(None, None, None, None, None, control));
    let harness = PendingHarness::submit_with_runtime(&executor, (51_001, 51_002), runtime);

    let settled = harness.wait_parked();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(
        harness.work.polls(),
        settled,
        "a parked exit must not be polled"
    );
    assert_eq!(harness.completion.stopped_fact(), None);
    let parked = measurements.snapshot();
    assert_eq!(parked.total_drivers, Some(1));
    assert_eq!(parked.queued_drivers, Some(0));
    assert_eq!(parked.running_drivers, Some(1));
    assert_eq!(parked.blocked_drivers, Some(1));
    assert_eq!(parked.waiting_for_memory, Some(false));
    assert_eq!(parked.completed_drivers, Some(0));

    harness.work.finish();
    assert!(wait_until(Duration::from_secs(1), || {
        harness.completion.stopped_fact().is_some()
    }));
    assert_eq!(harness.completion.conclusion(), Some(Ok(())));
    let ended = measurements.snapshot();
    assert_eq!(ended.total_drivers, Some(1));
    assert_eq!(ended.queued_drivers, Some(0));
    assert_eq!(ended.running_drivers, Some(0));
    assert_eq!(ended.blocked_drivers, Some(0));
    assert_eq!(ended.completed_drivers, Some(1));
    executor.shutdown().expect("executor shutdown");
}

#[test]
fn a_closing_driver_waits_for_its_owner_without_spinning() {
    let executor = GlobalDriverExecutor::new(1);
    let harness = PendingHarness::submit(&executor, (53_001, 53_002));
    let parked = harness.wait_parked();

    // The fragment fails elsewhere: the parked driver polls its exit under
    // the stop, then waits for its owner again.
    let failure = ExecutionFailure::from(novarocks_functions::KernelFailure::DeadlineExceeded);
    let submitted_failure: crate::runtime::task::ExecutionFailure = failure.clone();
    harness.completion.fail(submitted_failure.clone());
    assert!(
        harness
            .completion
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&submitted_failure)
    );
    harness.task_ctx.set_final_status(failure.clone());
    assert!(wait_until(Duration::from_secs(1), || {
        harness.work.polls() > parked
    }));
    let settled = harness.wait_parked();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(
        harness.work.polls(),
        settled,
        "a stopped driver must not be requeued until its owner ends"
    );
    assert_eq!(harness.work.begins().len(), 1);
    assert_eq!(harness.completion.stopped_fact(), None);

    harness.work.finish();
    assert!(wait_until(Duration::from_secs(1), || {
        harness.completion.stopped_fact().is_some()
    }));
    assert_eq!(harness.completion.conclusion(), Some(Err(failure.clone())));
    executor.shutdown().expect("executor shutdown");
}

#[test]
fn shutdown_keeps_the_dispatcher_until_a_notified_owner_ends() {
    let executor = GlobalDriverExecutor::new(1);
    let probes = executor.exit_probes();
    let harness = PendingHarness::submit(&executor, (54_001, 54_002));
    harness.wait_parked();

    let error = executor
        .shutdown_with_timeout(Duration::from_millis(20))
        .expect_err("a live owner keeps shutdown incomplete");
    assert!(error.to_string().contains("did not stop within"));
    use novarocks_failure_types::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Control);
    assert_eq!(error.failure_fact().reason().code(), 513);
    assert_eq!(harness.work.begins().len(), 1);
    assert_eq!(harness.work.exits(), 0);
    assert!(
        !probes.all_exited(),
        "workers and the dispatcher stay while a driver is closing"
    );

    // Only the dispatcher can deliver this wake-up.
    harness.work.finish();
    executor
        .shutdown_with_timeout(Duration::from_secs(1))
        .expect("the owner's end completes shutdown");
    assert!(probes.all_exited());
    assert_executor_shutdown(
        harness
            .completion
            .conclusion()
            .expect("accepted executor shutdown conclusion"),
    );
}

#[test]
fn drop_transfers_a_blocked_worker_to_the_reaper_without_waiting() {
    let executor = GlobalDriverExecutor::new(1);
    let probes = executor.exit_probes();
    let entered = Arc::new(AtomicBool::new(false));
    let gate = Arc::new((Mutex::new(false), Condvar::new()));
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((42_001, 42_002)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    executor.submit_all(vec![DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                BlockingSource {
                    entered: Arc::clone(&entered),
                    gate: Arc::clone(&gate),
                },
            ))],
            None,
            Vec::new(),
            runtime_state,
            Some((42_001, 42_002)),
        ),
        completion,
        task_ctx,
        Duration::from_millis(1),
    )]);
    assert!(wait_until(Duration::from_secs(1), || entered.load(Ordering::Acquire)));

    let started = Instant::now();
    drop(executor);
    assert!(started.elapsed() < Duration::from_millis(50));

    let (released, cv) = &*gate;
    *released.lock().expect("blocking source gate lock") = true;
    cv.notify_all();
    assert!(wait_until(Duration::from_secs(1), || probes.all_exited()));
}

#[test]
fn task_driver_and_zero_column_input_measurements_are_independent_of_profile() {
    use crate::exec::chunk::{Chunk, ChunkSchema};
    use crate::exec::operators::{NoopSinkOperatorFactory, ValuesSourceFactory};
    use crate::exec::pipeline::pipeline::DriverFactory;
    use crate::runtime::profile::RuntimeProfile;
    use crate::runtime::runtime_state::RuntimeErrorState;
    use arrow::array::{RecordBatch, RecordBatchOptions};
    use arrow::datatypes::Schema;
    use novarocks_execution_types::TaskFailurePhase;

    let executor = GlobalDriverExecutor::new(1);
    for profile_enabled in [false, true] {
        let owner = crate::runtime::task_control::test_support::Owner::new_measured();
        let view = owner.view(TaskFailurePhase::Execution);
        let measurements = view.execution_measurements().unwrap();
        let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
            owner.view(TaskFailurePhase::Execution),
        )));
        let runtime = Arc::new(RuntimeState::new(
            None,
            None,
            None,
            None,
            None,
            control.clone(),
        ));
        assert!(!runtime.should_report_exec_state());
        assert!(runtime.should_report_task_counters());
        let profile = profile_enabled.then(|| RuntimeProfile::new("Task"));
        let ctx = Arc::new(TaskContext::new(profile.clone(), runtime, None, None, None));
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(3)),
        )
        .unwrap();
        let chunk = Chunk::try_new_with_chunk_schema(batch, Arc::new(ChunkSchema::empty()))
            .expect("zero-column input retains row positions");
        let driver_factory = DriverFactory::new(
            0,
            vec![
                Box::new(ValuesSourceFactory::new(chunk, 1)),
                Box::new(NoopSinkOperatorFactory::new()),
            ],
            1,
        );
        let mut drivers = driver_factory.instantiate_drivers(&ctx).unwrap();
        let driver = drivers.pop().expect("one actual driver");
        assert_eq!(measurements.snapshot().total_drivers, Some(1));
        assert_eq!(measurements.snapshot().queued_drivers, Some(0));
        let completion = DriverGroupCompletion::new(1, control);
        executor.submit_all(vec![DriverRunner::new(
            driver,
            completion.clone(),
            ctx,
            Duration::from_millis(1),
        )]);
        completion.wait().expect("the original driver completed");
        let counters = measurements.snapshot();
        assert_eq!(counters.total_drivers, Some(1));
        assert_eq!(counters.queued_drivers, Some(0));
        assert_eq!(counters.running_drivers, Some(0));
        assert_eq!(counters.completed_drivers, Some(1));
        assert_eq!(counters.processed_rows, Some(3));

        if let Some(profile) = profile {
            let pipeline = profile.get_child("Pipeline (id=0)").unwrap();
            let drivers = pipeline.children();
            assert_eq!(drivers.len(), 1);
            let source = drivers[0].get_child("ValuesSource (id=1)").unwrap();
            let common = source.get_child("CommonMetrics").unwrap();
            assert_eq!(common.counter_value("PullRowNum"), Some(3));
        }
    }
    executor.shutdown().unwrap();
}

#[test]
fn stopped_preparation_on_closed_executor_keeps_peer_receipt_until_actual_exit() {
    use crate::runtime::runtime_state::RuntimeErrorState;
    use crate::runtime::task_control::{TaskConclusionPort, TaskConclusionProposal};
    use novarocks_execution_types::{AbortCause, TaskFailurePhase};
    let executor = GlobalDriverExecutor::new(1);
    executor.shutdown().unwrap();
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let view = owner.view(TaskFailurePhase::Execution);
    let measurements = view.execution_measurements().unwrap();
    owner.submit(TaskConclusionProposal::Aborted(AbortCause::PeerTaskFailed));
    let receipt = owner.accepted().unwrap();
    let control = Arc::new(RuntimeErrorState::for_task(Arc::new(
        owner.view(TaskFailurePhase::Execution),
    )));
    let state = Arc::new(RuntimeState::new(
        None,
        None,
        None,
        None,
        None,
        control.clone(),
    ));
    let fragment = Arc::new(TaskContext::new(
        None,
        state.clone(),
        Some((8801, 8802)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, control.clone());
    let work = PendingWork::new(true);
    let task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    work: work.clone(),
                    exit_wait: ExitWait::default(),
                    only_after_cancel: true,
                    awaiting_cancel: Arc::new(Observable::new()),
                },
            ))],
            None,
            Vec::new(),
            state,
            Some((8801, 8802)),
        ),
        completion.clone(),
        fragment,
        Duration::from_millis(1),
    );
    let mut runners = vec![task];
    refuse_closed(&executor, &mut runners);
    let probe = ExitProbe::new();
    assert!(poll_unstarted(&mut runners, &mut probe.context()).is_pending());
    assert_eq!(work.begins(), [ExitReason::Canceled]);
    assert!(completion.stopped_fact().is_none());
    assert!(
        Arc::ptr_eq(&owner.accepted().unwrap(), &receipt),
        "shutdown cannot refine an existing peer with a fabricated new origin"
    );
    work.finish();
    assert!(probe.wakes() > 0);
    assert!(poll_unstarted(&mut runners, &mut probe.context()).is_ready());
    assert!(completion.stopped_fact().is_some());
    assert!(Arc::ptr_eq(&owner.accepted().unwrap(), &receipt));
    assert!(owner.accepted().unwrap().originating_failure().is_none());
    let counters = measurements.snapshot();
    assert_eq!(counters.total_drivers, Some(1));
    assert_eq!(counters.queued_drivers, Some(0));
    assert_eq!(counters.running_drivers, Some(0));
    assert_eq!(counters.completed_drivers, Some(0));
}

#[test]
fn submission_after_shutdown_is_rejected_with_actual_stop() {
    let executor = GlobalDriverExecutor::new(1);
    executor.shutdown().expect("executor shutdown");
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((31_001, 31_002)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let shared_owners_before_submit = Arc::strong_count(&executor.shared);
    let task = DriverRunner::new(
        Driver::new(
            1,
            Vec::new(),
            None,
            Vec::new(),
            runtime_state,
            Some((31_001, 31_002)),
        ),
        Arc::clone(&completion),
        Arc::clone(&task_ctx),
        Duration::from_millis(1),
    );

    let mut runners = vec![task];
    refuse_closed(&executor, &mut runners);
    assert_eq!(
        Arc::strong_count(&executor.shared),
        shared_owners_before_submit,
        "rejected submission must not attach its event scheduler"
    );

    assert!(
        completion.stopped_fact().is_none(),
        "the caller still owns it"
    );
    assert!(poll_unstarted(&mut runners, &mut ExitProbe::new().context()).is_ready());
    let stopped = completion
        .stopped_fact()
        .expect("rejected driver must publish actual stop");
    assert_eq!(stopped.conclusion(), Ok(()));
}

// Exercise the production panic catch and retirement paths with delayed adjudication.
#[test]
fn deferred_verdict_driver_panic_retires_through_the_failure_path() {
    use crate::runtime::runtime_state::RuntimeErrorState;
    use crate::runtime::task_control::TaskConclusionPort;
    use crate::runtime::task_control::test_support::DeferredOwner;
    use novarocks_execution_types::TaskFailurePhase;
    struct FinishWorkOnDrop(Arc<PendingWork>);
    impl Drop for FinishWorkOnDrop {
        fn drop(&mut self) {
            self.0.finish();
        }
    }
    let executor = GlobalDriverExecutor::new(1);
    let work = PendingWork::new(true);
    let _release = FinishWorkOnDrop(work.clone());
    let owner = DeferredOwner::new();
    let runtime_state = Arc::new(RuntimeState::new(
        None,
        None,
        None,
        None,
        None,
        Arc::new(RuntimeErrorState::for_task(Arc::new(
            owner.view(TaskFailurePhase::Execution),
        ))),
    ));
    let task_ctx = Arc::new(TaskContext::new(
        None,
        runtime_state.clone(),
        Some((33_041, 33_042)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let task = DriverRunner::new(
        Driver::new(
            1,
            vec![
                Box::new(crate::exec::pipeline::shape::Source::new(PanickingSource)),
                Box::new(crate::exec::pipeline::shape::Source::new(
                    PendingAbortOperator {
                        work: work.clone(),
                        exit_wait: ExitWait::default(),
                        only_after_cancel: true,
                        awaiting_cancel: Arc::new(Observable::new()),
                    },
                )),
            ],
            None,
            Vec::new(),
            runtime_state.clone(),
            Some((33_041, 33_042)),
        ),
        completion.clone(),
        task_ctx,
        Duration::from_secs(1),
    );
    executor.submit_all(vec![task]);
    assert!(wait_until(Duration::from_secs(2), || work.polls() > 0));
    assert_eq!(work.begins(), [ExitReason::Failed]);
    // The catch handler really ran and the operators leave, but its proposal is
    // still pending. A synchronous status expectation would hide this branch.
    assert!(owner.accepted().is_none());
    assert!(!runtime_state.error_state().is_stopped());
    assert!(completion.conclusion().is_none());
    assert!(owner.pending_len() > 0);
    assert!(completion.stopped_fact().is_none());
    assert_eq!(completion.remaining_drivers(), 1);
    assert_eq!(executor.shared.live_drivers.load(Ordering::Acquire), 1);
    work.finish();
    assert!(wait_until(Duration::from_secs(2), || completion
        .stopped_fact()
        .is_some()));
    assert!(wait_until(Duration::from_secs(2), || executor
        .shared
        .live_drivers
        .load(Ordering::Acquire)
        == 0));
    assert_eq!(completion.remaining_drivers(), 0);
    assert!(
        owner.accepted().is_none(),
        "physical exit precedes adjudication"
    );
    assert!(
        completion.stopped_fact().unwrap().conclusion().is_ok(),
        "the completion payload is only a lagging hint, never the fragment's final outcome"
    );
    assert!(
        owner.pending_len() >= 2,
        "panic capture and failed retirement hand off the original occurrence"
    );
    assert!(owner.advance_one());
    let accepted = owner
        .accepted()
        .expect("the actual caught panic is accepted first");
    let original = accepted.originating_failure().unwrap().clone();
    assert!(
        original
            .detail()
            .contains("panic in driver execution: injected driver panic")
    );
    assert_eq!(accepted.neutral().generation().get(), 1);
    owner.advance_all();
    let current = owner.accepted().unwrap();
    assert!(
        Arc::ptr_eq(&accepted, &current),
        "duplicate handoffs lose without changing the accepted source"
    );
    assert_eq!(owner.pending_len(), 0);
    executor
        .shutdown()
        .expect("the actual admitted driver and executor converge");
}
#[test]
fn driver_panic_waits_for_operator_cleanup_before_actual_stop() {
    let executor = GlobalDriverExecutor::new(1);
    let work = PendingWork::new(true);
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((33_001, 33_002)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let task = DriverRunner::new(
        Driver::new(
            1,
            vec![
                Box::new(crate::exec::pipeline::shape::Source::new(PanickingSource)),
                Box::new(crate::exec::pipeline::shape::Source::new(
                    PendingAbortOperator {
                        work: work.clone(),
                        exit_wait: ExitWait::default(),
                        only_after_cancel: true,
                        awaiting_cancel: Arc::new(Observable::new()),
                    },
                )),
            ],
            None,
            Vec::new(),
            runtime_state,
            Some((33_001, 33_002)),
        ),
        Arc::clone(&completion),
        task_ctx,
        Duration::from_secs(1),
    );
    executor.submit_all(vec![task]);

    assert!(wait_until(Duration::from_secs(1), || {
        work.polls() > 0 && completion.conclusion().is_some()
    }));
    assert_eq!(work.begins(), [ExitReason::Failed]);
    assert_eq!(completion.stopped_fact(), None);
    assert_eq!(completion.remaining_drivers(), 1);
    work.finish();
    assert!(wait_until(Duration::from_secs(1), || completion
        .stopped_fact()
        .is_some()));
    assert_eq!(completion.remaining_drivers(), 0);
    assert!(
        completion
            .stopped_fact()
            .expect("driver stopped after cleanup")
            .conclusion()
            .expect_err("panic is a failure")
            .detail()
            .contains("panic in driver execution: injected driver panic")
    );
}

struct PanickingExit;

impl OperatorLifecycle for PanickingExit {
    fn name(&self) -> &str {
        "panicking_exit"
    }

    fn poll_exit(&mut self, _: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        panic!("injected exit panic")
    }
}

impl crate::exec::pipeline::shape::SourceKernel for PanickingExit {
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        unreachable!("the runner never starts")
    }
}

#[test]
fn an_exit_panic_neither_keeps_its_runner_nor_disturbs_another() {
    let executor = GlobalDriverExecutor::new(1);
    executor.shutdown().expect("executor shutdown");
    let work = PendingWork::new(false);
    let runtime_state = Arc::new(RuntimeState::default());
    let completion = DriverGroupCompletion::new(2, runtime_state.error_state());
    let runner = |id: i32, source: Box<dyn Operator>| {
        let identity = Some((34_001, 34_002));
        DriverRunner::new(
            Driver::new(
                id,
                vec![source],
                None,
                Vec::new(),
                Arc::clone(&runtime_state),
                identity,
            ),
            Arc::clone(&completion),
            Arc::new(TaskContext::new(
                None,
                Arc::clone(&runtime_state),
                identity,
                None,
                None,
            )),
            Duration::from_secs(1),
        )
    };
    let mut runners = vec![
        runner(
            1,
            Box::new(crate::exec::pipeline::shape::Source::new(PanickingExit)),
        ),
        runner(
            2,
            Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    work: work.clone(),
                    exit_wait: ExitWait::default(),
                    only_after_cancel: true,
                    awaiting_cancel: Arc::new(Observable::new()),
                },
            )),
        ),
    ];
    completion.fail(refuse_closed(&executor, &mut runners));
    let probe = ExitProbe::new();
    assert!(poll_unstarted(&mut runners, &mut probe.context()).is_ready());
    assert_eq!(work.exits(), 1);
    assert_eq!(completion.remaining_drivers(), 0);
    assert!(completion.stopped_fact().is_some());
    assert_eq!(runtime_state.error_state().local_cleanup_count(), 1);
}

#[test]
fn a_rejected_pending_exit_waits_for_actual_stop() {
    let executor = GlobalDriverExecutor::new(1);
    executor.shutdown().expect("executor shutdown");
    let work = PendingWork::new(true);
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((32_001, 32_002)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    work: work.clone(),
                    exit_wait: ExitWait::default(),
                    only_after_cancel: false,
                    awaiting_cancel: Arc::new(Observable::new()),
                },
            ))],
            None,
            Vec::new(),
            runtime_state,
            Some((32_001, 32_002)),
        ),
        Arc::clone(&completion),
        task_ctx,
        Duration::from_millis(1),
    );

    let mut runners = vec![task];
    completion.fail(refuse_closed(&executor, &mut runners));
    let probe = ExitProbe::new();
    assert!(poll_unstarted(&mut runners, &mut probe.context()).is_pending());

    assert_eq!(work.begins(), [ExitReason::Canceled]);
    assert_executor_shutdown(
        completion
            .conclusion()
            .expect("accepted executor shutdown conclusion"),
    );
    assert_eq!(completion.stopped_fact(), None);
    assert_eq!(completion.remaining_drivers(), 1);
    work.finish();
    assert!(probe.wakes() > 0);
    assert!(poll_unstarted(&mut runners, &mut probe.context()).is_ready());
    assert_eq!(completion.remaining_drivers(), 0);
    assert_executor_shutdown(
        completion
            .stopped_fact()
            .expect("rejected driver stopped")
            .conclusion(),
    );
}

#[test]
fn a_rejected_runner_keeps_its_executor_lease_until_its_exit_ends() {
    let shared = Arc::new(ExecutorShared::new());
    let work = PendingWork::new(true);
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((32_001, 32_002)),
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let mut task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    work: work.clone(),
                    exit_wait: ExitWait::default(),
                    only_after_cancel: false,
                    awaiting_cancel: Arc::new(Observable::new()),
                },
            ))],
            None,
            Vec::new(),
            runtime_state,
            Some((32_001, 32_002)),
        ),
        Arc::clone(&completion),
        Arc::clone(&task_ctx),
        Duration::from_millis(1),
    );

    task.driver_live_guard = Some(LiveDriverGuard::acquire(&shared));
    task.fail(super::super::driver_failure::DriverFailure::ExecutorShutdown);
    assert!(task.exit_step_on_worker().is_pending());
    let (wake, parked) = task.exit_wait();
    assert_eq!(wake.generation(), parked);
    assert_eq!(shared.live_drivers.load(Ordering::Acquire), 1);

    assert_eq!(work.begins(), [ExitReason::Canceled]);
    assert!(work.polls() > 0);
    assert_executor_shutdown(
        completion
            .conclusion()
            .expect("accepted executor shutdown conclusion"),
    );
    assert_eq!(completion.stopped_fact(), None);
    assert_eq!(completion.remaining_drivers(), 1);
    work.finish();
    assert_ne!(wake.generation(), parked, "the work's end wakes the runner");
    assert!(task.exit_step_on_worker().is_ready());
    assert_eq!(work.begins().len(), 1);
    assert_eq!(work.exits(), 1);
    assert_eq!(completion.remaining_drivers(), 0);
    assert_eq!(
        shared.live_drivers.load(Ordering::Acquire),
        0,
        "the lease returns before the runner itself is dropped"
    );
    drop(task);
    assert_eq!(completion.remaining_drivers(), 0);
    assert_executor_shutdown(
        completion
            .stopped_fact()
            .expect("rejected driver stopped")
            .conclusion(),
    );
}

#[test]
fn typed_failure_completion_first_cause_precedes_actual_stop_and_survives_second_failure() {
    let completion = DriverGroupCompletion::new(
        2,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default()),
    );
    let first: ExecutionFailure = novarocks_functions::KernelFailure::ResourceExhausted.into();
    let submitted_failure: crate::runtime::task::ExecutionFailure = first.clone();
    completion.fail(submitted_failure.clone());
    assert!(
        completion
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&submitted_failure)
    );
    let previous = completion.conclusion().unwrap().unwrap_err();
    completion.fail(novarocks_functions::KernelFailure::Cancelled);
    assert!(
        completion
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&previous)
    );
    assert_eq!(completion.conclusion(), Some(Err(first.clone())));
    assert_eq!(completion.remaining_drivers(), 2);
    assert!(completion.stopped_fact().is_none());
    assert!(!completion.driver_finished());
    assert!(completion.stopped_fact().is_none());
    assert!(completion.driver_finished());
    assert_eq!(completion.stopped_fact().unwrap().conclusion(), Err(first));
}
