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

use crate::exec::pipeline::operator::FinishWatch;
use crate::runtime::runtime_state::RuntimeState;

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

struct PendingAbortOperator {
    pending: Arc<AtomicBool>,
    observed: Arc<AtomicBool>,
    cancel_requested: Arc<AtomicBool>,
    only_after_cancel: bool,
    awaiting_cancel: Arc<Observable>,
}

impl OperatorLifecycle for PendingAbortOperator {
    fn name(&self) -> &str {
        "pending_abort"
    }

    fn cancel(&mut self) {
        self.cancel_requested.store(true, Ordering::Release);
    }

    fn pending_finish(&self) -> Option<FinishWatch> {
        if self.only_after_cancel && !self.cancel_requested.load(Ordering::Acquire) {
            return None;
        }
        // An owner without a completion event: the driver rechecks.
        self.observed.store(true, Ordering::Release);
        self.pending
            .load(Ordering::Acquire)
            .then_some(FinishWatch::RecheckAfter(Duration::from_millis(1)))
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
            None,
        ));
        let completion = DriverGroupCompletion::new(1, runtime.error_state());
        assert!(executor.submit(vec![DriverRunner::new(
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
        )]));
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
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let observed_bytes = Arc::new(std::sync::atomic::AtomicI64::new(-1));
    let observed = Arc::clone(&observed_bytes);
    let original_tracker = tracker.clone();
    completion.bind_test_resources_finisher(move |_| {
        observed.store(original_tracker.current(), Ordering::Release);
    });
    let task = DriverRunner::new(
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
    task.driver_finished();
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

#[test]
fn prepared_zero_driver_group_freezes_only_after_initial_failure_and_role_installation() {
    let control = Arc::new(crate::runtime::runtime_state::RuntimeErrorState::default());
    let completion = DriverGroupCompletion::new_prepared(0, control.clone());
    assert!(completion.stopped_fact().is_none());
    let seen = Arc::new(Mutex::new(None));
    let observed = seen.clone();
    completion.bind_test_resources_finisher(move |fact| {
        *observed.lock().unwrap() = Some(fact.conclusion());
    });
    let original: ExecutionFailure = novarocks_functions::KernelFailure::DeadlineExceeded.into();
    let submitted_failure: crate::runtime::task::ExecutionFailure = original.clone();
    completion.fail(submitted_failure.clone());
    assert!(
        completion
            .conclusion()
            .unwrap()
            .unwrap_err()
            .same_occurrence(&submitted_failure)
    );
    assert!(
        seen.lock().unwrap().is_none(),
        "binding a dormant no-job scope is not activation"
    );
    completion.activate();
    let observed = seen.lock().unwrap().take().unwrap().unwrap_err();
    assert!(observed.same_occurrence(&original));
    assert_eq!(
        completion.stopped_fact().unwrap().conclusion(),
        Err(original)
    );
    completion.activate();
    assert!(
        seen.lock().unwrap().is_none(),
        "activation and named notification are once"
    );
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
fn shutdown_does_not_publish_stopped_while_pending_finish_is_live() {
    let executor = GlobalDriverExecutor::new(1);
    let pending = Arc::new(AtomicBool::new(true));
    let observed = Arc::new(AtomicBool::new(false));
    let cancel_requested = Arc::new(AtomicBool::new(false));
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((41_001, 41_002)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    executor.submit(vec![DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    pending: Arc::clone(&pending),
                    observed: Arc::clone(&observed),
                    cancel_requested: Arc::clone(&cancel_requested),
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
    assert!(wait_until(Duration::from_secs(1), || observed.load(Ordering::Acquire)));

    let error = executor
        .shutdown_with_timeout(Duration::from_millis(20))
        .expect_err("live pending finish must keep shutdown incomplete");
    assert!(error.to_string().contains("did not stop within"));
    use novarocks_failure_types::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Control);
    assert_eq!(error.failure_fact().reason().code(), 513);
    assert!(cancel_requested.load(Ordering::Acquire));
    assert_eq!(completion.stopped_fact(), None);

    pending.store(false, Ordering::Release);
    executor
        .shutdown_with_timeout(Duration::from_secs(1))
        .expect("pending finish release completes shutdown");
    assert_executor_shutdown(
        completion
            .stopped_fact()
            .expect("actual stop follows pending finish")
            .conclusion(),
    );
}

/// A finished operator whose asynchronous finish work ends when the test
/// says so, announced on `observable` unless it has no completion event.
struct WatchedPendingOperator {
    pending: Arc<AtomicBool>,
    observable: Option<Arc<Observable>>,
    checks: Arc<AtomicUsize>,
    cancelled: Arc<AtomicBool>,
}

impl OperatorLifecycle for WatchedPendingOperator {
    fn name(&self) -> &str {
        "watched_pending"
    }

    fn cancel(&mut self) {
        self.cancelled.store(true, Ordering::Release);
    }

    fn pending_finish(&self) -> Option<FinishWatch> {
        self.checks.fetch_add(1, Ordering::AcqRel);
        if !self.pending.load(Ordering::Acquire) {
            return None;
        }
        Some(match self.observable.as_ref() {
            Some(observable) => FinishWatch::Notify(Arc::clone(observable)),
            None => FinishWatch::RecheckAfter(Duration::from_millis(5)),
        })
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
    pending: Arc<AtomicBool>,
    observable: Option<Arc<Observable>>,
    checks: Arc<AtomicUsize>,
    cancelled: Arc<AtomicBool>,
    completion: Arc<DriverGroupCompletion>,
    task_ctx: Arc<TaskContext>,
}

impl PendingHarness {
    fn submit(executor: &GlobalDriverExecutor, task_key: (i64, i64), notify: bool) -> Self {
        Self::submit_with_runtime(
            executor,
            task_key,
            notify,
            Arc::new(RuntimeState::default()),
        )
    }

    fn submit_with_runtime(
        executor: &GlobalDriverExecutor,
        task_key: (i64, i64),
        notify: bool,
        runtime_state: Arc<RuntimeState>,
    ) -> Self {
        let pending = Arc::new(AtomicBool::new(true));
        let observable = notify.then(|| Arc::new(Observable::new()));
        let checks = Arc::new(AtomicUsize::new(0));
        let cancelled = Arc::new(AtomicBool::new(false));
        let task_ctx = Arc::new(TaskContext::new(
            None,
            Arc::clone(&runtime_state),
            Some(task_key),
            None,
            None,
            None,
        ));
        let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
        assert!(executor.submit(vec![DriverRunner::new(
            Driver::new(
                1,
                vec![Box::new(crate::exec::pipeline::shape::Source::new(
                    WatchedPendingOperator {
                        pending: Arc::clone(&pending),
                        observable: observable.clone(),
                        checks: Arc::clone(&checks),
                        cancelled: Arc::clone(&cancelled),
                    }
                ))],
                None,
                Vec::new(),
                runtime_state,
                Some(task_key),
            ),
            Arc::clone(&completion),
            Arc::clone(&task_ctx),
            Duration::from_millis(1),
        )]));
        Self {
            pending,
            observable,
            checks,
            cancelled,
            completion,
            task_ctx,
        }
    }

    /// Waits until the driver asked about its pending work and stopped
    /// asking, i.e. it is parked.
    fn wait_parked(&self) -> usize {
        assert!(wait_until(Duration::from_secs(1), || {
            self.checks.load(Ordering::Acquire) > 0
        }));
        let mut settled = self.checks.load(Ordering::Acquire);
        loop {
            thread::sleep(Duration::from_millis(20));
            let now = self.checks.load(Ordering::Acquire);
            if now == settled {
                return now;
            }
            settled = now;
        }
    }

    fn finish_work(&self) {
        self.pending.store(false, Ordering::Release);
        if let Some(observable) = self.observable.as_ref() {
            observable.notify_observers();
        }
    }
}

#[test]
fn pending_finish_parks_on_its_watch_until_notified() {
    let executor = GlobalDriverExecutor::new(1);
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let view = owner.view(novarocks_execution_types::TaskFailurePhase::Execution);
    let measurements = view.execution_measurements().unwrap();
    let control = Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(
        Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution)),
    ));
    let runtime = Arc::new(RuntimeState::new(
        None, None, None, None, None, None, control,
    ));
    let harness = PendingHarness::submit_with_runtime(&executor, (51_001, 51_002), true, runtime);

    let settled = harness.wait_parked();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(
        harness.checks.load(Ordering::Acquire),
        settled,
        "a parked pending-finish driver must not be polled"
    );
    assert_eq!(harness.completion.stopped_fact(), None);
    let parked = measurements.snapshot();
    assert_eq!(parked.total_drivers, Some(1));
    assert_eq!(parked.queued_drivers, Some(0));
    assert_eq!(parked.running_drivers, Some(1));
    assert_eq!(parked.completed_drivers, Some(0));

    harness.finish_work();
    assert!(wait_until(Duration::from_secs(1), || {
        harness.completion.stopped_fact().is_some()
    }));
    assert_eq!(harness.completion.conclusion(), Some(Ok(())));
    let ended = measurements.snapshot();
    assert_eq!(ended.total_drivers, Some(1));
    assert_eq!(ended.queued_drivers, Some(0));
    assert_eq!(ended.running_drivers, Some(0));
    assert_eq!(ended.completed_drivers, Some(1));
    executor.shutdown().expect("executor shutdown");
}

#[test]
fn pending_finish_without_notification_is_rechecked_at_its_interval() {
    let executor = GlobalDriverExecutor::new(1);
    let harness = PendingHarness::submit(&executor, (52_001, 52_002), false);
    assert!(wait_until(Duration::from_secs(1), || {
        harness.checks.load(Ordering::Acquire) > 0
    }));

    let before = harness.checks.load(Ordering::Acquire);
    thread::sleep(Duration::from_millis(100));
    let rechecks = harness.checks.load(Ordering::Acquire) - before;
    // About one recheck every 5 ms, a few questions each: a bounded wait,
    // not a spin over the global ready queue.
    assert!(rechecks > 0, "a recheck deadline must fire");
    assert!(rechecks < 200, "rechecked {rechecks} times in 100 ms");
    assert_eq!(harness.completion.stopped_fact(), None);

    harness.finish_work();
    assert!(wait_until(Duration::from_secs(1), || {
        harness.completion.stopped_fact().is_some()
    }));
    assert_eq!(harness.completion.conclusion(), Some(Ok(())));
    executor.shutdown().expect("executor shutdown");
}

#[test]
fn a_closing_driver_waits_for_its_owner_without_spinning() {
    let executor = GlobalDriverExecutor::new(1);
    let harness = PendingHarness::submit(&executor, (53_001, 53_002), true);
    harness.wait_parked();

    // The fragment fails elsewhere: the parked driver gets one turn to
    // deliver cancellation, then waits for its owner again.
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
        harness.cancelled.load(Ordering::Acquire)
    }));
    let settled = harness.wait_parked();
    thread::sleep(Duration::from_millis(50));
    assert_eq!(
        harness.checks.load(Ordering::Acquire),
        settled,
        "an aborted driver whose operators were cancelled must not be requeued until its owner ends"
    );
    assert_eq!(harness.completion.stopped_fact(), None);

    harness.finish_work();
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
    let harness = PendingHarness::submit(&executor, (54_001, 54_002), true);
    harness.wait_parked();

    let error = executor
        .shutdown_with_timeout(Duration::from_millis(20))
        .expect_err("a live owner keeps shutdown incomplete");
    assert!(error.to_string().contains("did not stop within"));
    use novarocks_failure_types::{FailureClass, FailureProjection};
    assert_eq!(error.failure_fact().class(), FailureClass::Control);
    assert_eq!(error.failure_fact().reason().code(), 513);
    assert!(harness.cancelled.load(Ordering::Acquire));
    assert!(
        !probes.all_exited(),
        "workers and the dispatcher stay while a driver is closing"
    );

    // Only the dispatcher can deliver this wake-up.
    harness.finish_work();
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
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    executor.submit(vec![DriverRunner::new(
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
            None,
            control.clone(),
        ));
        assert!(!runtime.should_report_exec_state());
        assert!(runtime.should_report_task_counters());
        let profile = profile_enabled.then(|| RuntimeProfile::new("Task"));
        let ctx = Arc::new(TaskContext::new(
            profile.clone(),
            runtime,
            None,
            None,
            None,
            None,
        ));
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
        assert!(executor.submit(vec![DriverRunner::new(
            driver,
            completion.clone(),
            ctx,
            Duration::from_millis(1),
        )]));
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
    use novarocks_execution_types::{
        AbortCause, TaskConclusionPort, TaskConclusionProposal, TaskFailurePhase,
    };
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
        None,
        control.clone(),
    ));
    let fragment = Arc::new(TaskContext::new(
        None,
        state.clone(),
        Some((8801, 8802)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, control.clone());
    let pending = Arc::new(AtomicBool::new(true));
    let observed = Arc::new(AtomicBool::new(false));
    let cancelled = Arc::new(AtomicBool::new(false));
    let task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    pending: pending.clone(),
                    observed: observed.clone(),
                    cancel_requested: cancelled.clone(),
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
    assert!(!executor.submit(vec![task]));
    assert!(cancelled.load(Ordering::Acquire));
    assert!(observed.load(Ordering::Acquire));
    assert!(completion.stopped_fact().is_none());
    assert!(
        Arc::ptr_eq(&owner.accepted().unwrap(), &receipt),
        "shutdown cannot refine an existing peer with a fabricated new origin"
    );
    pending.store(false, Ordering::Release);
    assert!(wait_until(Duration::from_secs(1), || completion
        .stopped_fact()
        .is_some()));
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

    assert!(!executor.submit(vec![task]));
    assert_eq!(
        Arc::strong_count(&executor.shared),
        shared_owners_before_submit,
        "rejected submission must not attach its event scheduler"
    );

    let stopped = completion
        .stopped_fact()
        .expect("rejected driver must publish actual stop");
    assert_executor_shutdown(stopped.conclusion());
}

// Exercise the production panic catch and retirement paths with delayed adjudication.
#[test]
fn deferred_verdict_driver_panic_retires_through_the_failure_path() {
    use crate::runtime::runtime_state::RuntimeErrorState;
    use crate::runtime::task_control::test_support::DeferredOwner;
    use novarocks_execution_types::{TaskConclusionPort, TaskFailurePhase};
    struct ReleasePendingOnDrop(Arc<AtomicBool>);
    impl Drop for ReleasePendingOnDrop {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Release);
        }
    }
    let executor = GlobalDriverExecutor::new(1);
    let pending = Arc::new(AtomicBool::new(true));
    let _release = ReleasePendingOnDrop(pending.clone());
    let observed = Arc::new(AtomicBool::new(false));
    let cancel_requested = Arc::new(AtomicBool::new(false));
    let owner = DeferredOwner::new();
    let runtime_state = Arc::new(RuntimeState::new(
        None,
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
                        pending: pending.clone(),
                        observed: observed.clone(),
                        cancel_requested: cancel_requested.clone(),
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
    assert!(executor.submit(vec![task]));
    assert!(wait_until(Duration::from_secs(2), || cancel_requested
        .load(Ordering::Acquire)
        && observed.load(Ordering::Acquire)));
    // The catch handler really ran and signaled operators, but its proposal is
    // still pending. A synchronous status expectation would hide this branch.
    assert!(owner.accepted().is_none());
    assert!(!runtime_state.error_state().is_stopped());
    assert!(completion.conclusion().is_none());
    assert!(owner.pending_len() > 0);
    assert!(completion.stopped_fact().is_none());
    assert_eq!(completion.remaining_drivers(), 1);
    assert_eq!(executor.shared.live_drivers.load(Ordering::Acquire), 1);
    pending.store(false, Ordering::Release);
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
    let settled = Arc::new(Mutex::new(None));
    let result = settled.clone();
    owner
        .admit_barrier()
        .register(Box::new(move |snapshot| *result.lock().unwrap() = snapshot));
    assert!(settled.lock().unwrap().is_none());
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
    assert!(
        settled
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .originating_failure()
            .unwrap()
            .same_occurrence(&original)
    );
    assert_eq!(owner.pending_len(), 0);
    assert!(
        crate::runtime::task_control::TaskExecutionPort::execution_health(owner.as_ref())
            .failure()
            .is_none()
    );
    executor
        .shutdown()
        .expect("the actual admitted driver and executor converge");
}
#[test]
fn driver_panic_waits_for_operator_cleanup_before_actual_stop() {
    let executor = GlobalDriverExecutor::new(1);
    let pending = Arc::new(AtomicBool::new(true));
    let observed = Arc::new(AtomicBool::new(false));
    let cancel_requested = Arc::new(AtomicBool::new(false));
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((33_001, 33_002)),
        None,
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
                        pending: Arc::clone(&pending),
                        observed: Arc::clone(&observed),
                        cancel_requested: Arc::clone(&cancel_requested),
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
    assert!(executor.submit(vec![task]));

    assert!(wait_until(Duration::from_secs(1), || {
        cancel_requested.load(Ordering::Acquire)
            && observed.load(Ordering::Acquire)
            && completion.conclusion().is_some()
    }));
    assert_eq!(completion.stopped_fact(), None);
    assert_eq!(completion.remaining_drivers(), 1);
    pending.store(false, Ordering::Release);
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

#[test]
fn rejected_pending_finish_waits_for_actual_stop() {
    let executor = GlobalDriverExecutor::new(1);
    executor.shutdown().expect("executor shutdown");
    let pending = Arc::new(AtomicBool::new(true));
    let observed = Arc::new(AtomicBool::new(false));
    let cancel_requested = Arc::new(AtomicBool::new(false));
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((32_001, 32_002)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    pending: Arc::clone(&pending),
                    observed: Arc::clone(&observed),
                    cancel_requested: Arc::clone(&cancel_requested),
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

    assert!(!executor.submit(vec![task]));

    assert!(cancel_requested.load(Ordering::Acquire));
    assert!(observed.load(Ordering::Acquire));
    assert_executor_shutdown(
        completion
            .conclusion()
            .expect("accepted executor shutdown conclusion"),
    );
    assert_eq!(completion.stopped_fact(), None);
    assert_eq!(completion.remaining_drivers(), 1);
    pending.store(false, Ordering::Release);
    assert!(wait_until(Duration::from_secs(1), || completion
        .stopped_fact()
        .is_some()));
    assert_eq!(completion.remaining_drivers(), 0);
    assert_executor_shutdown(
        completion
            .stopped_fact()
            .expect("rejected driver stopped")
            .conclusion(),
    );
}

#[test]
fn closed_event_scheduler_retains_pending_finish_and_executor_lease() {
    let shared = Arc::new(ExecutorShared::new());
    let pending = Arc::new(AtomicBool::new(true));
    let observed = Arc::new(AtomicBool::new(false));
    let cancel_requested = Arc::new(AtomicBool::new(false));
    let runtime_state = Arc::new(RuntimeState::default());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((32_001, 32_002)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
    let mut task = DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(crate::exec::pipeline::shape::Source::new(
                PendingAbortOperator {
                    pending: Arc::clone(&pending),
                    observed: Arc::clone(&observed),
                    cancel_requested: Arc::clone(&cancel_requested),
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
    let address = std::ptr::from_ref(&*task);
    let task = task
        .reject_due_to_executor_shutdown()
        .expect("asynchronous owner still holds the task");
    assert_eq!(address, std::ptr::from_ref(&*task));
    task_ctx.event_scheduler().shutdown();
    park_pending_finish(task);
    assert_eq!(shared.live_drivers.load(Ordering::Acquire), 1);

    assert!(cancel_requested.load(Ordering::Acquire));
    assert!(observed.load(Ordering::Acquire));
    assert_executor_shutdown(
        completion
            .conclusion()
            .expect("accepted executor shutdown conclusion"),
    );
    assert_eq!(completion.stopped_fact(), None);
    assert_eq!(completion.remaining_drivers(), 1);
    pending.store(false, Ordering::Release);
    assert!(wait_until(Duration::from_secs(1), || completion
        .stopped_fact()
        .is_some()));
    assert_eq!(completion.remaining_drivers(), 0);
    assert!(wait_until(Duration::from_secs(1), || shared
        .live_drivers
        .load(Ordering::Acquire)
        == 0));
    assert_executor_shutdown(
        completion
            .stopped_fact()
            .expect("rejected driver stopped")
            .conclusion(),
    );
}

#[test]
fn concurrent_rejected_drivers_share_one_cleanup_thread() {
    let executor = Arc::new(GlobalDriverExecutor::new(1));
    executor.shutdown().expect("executor shutdown");
    let pending = Arc::new(AtomicBool::new(true));
    let (tx, rx) = mpsc::channel();
    let mut submitters = Vec::new();
    for group in 0..8 {
        let executor = Arc::clone(&executor);
        let pending = Arc::clone(&pending);
        let tx = tx.clone();
        submitters.push(thread::spawn(move || {
            for ordinal in 0..8 {
                let identity = group * 8 + ordinal;
                let runtime_state = Arc::new(RuntimeState::default());
                let task_ctx = Arc::new(TaskContext::new(
                    None,
                    Arc::clone(&runtime_state),
                    Some((34_001, identity)),
                    None,
                    None,
                    None,
                ));
                let completion = DriverGroupCompletion::new(1, runtime_state.error_state());
                let observed = Arc::new(AtomicBool::new(false));
                let cancel_requested = Arc::new(AtomicBool::new(false));
                let task = DriverRunner::new(
                    Driver::new(
                        1,
                        vec![Box::new(crate::exec::pipeline::shape::Source::new(
                            PendingAbortOperator {
                                pending: Arc::clone(&pending),
                                observed: Arc::clone(&observed),
                                cancel_requested: Arc::clone(&cancel_requested),
                                only_after_cancel: false,
                                awaiting_cancel: Arc::new(Observable::new()),
                            },
                        ))],
                        None,
                        Vec::new(),
                        runtime_state,
                        Some((34_001, identity)),
                    ),
                    Arc::clone(&completion),
                    task_ctx,
                    Duration::from_millis(1),
                );
                assert!(!executor.submit(vec![task]));
                tx.send((completion, observed, cancel_requested))
                    .expect("test receives rejection");
            }
        }));
    }
    drop(tx);
    for submitter in submitters {
        submitter.join().expect("rejection submitter");
    }
    let completions = rx.into_iter().collect::<Vec<_>>();
    assert_eq!(completions.len(), 64);
    for (completion, observed, cancel_requested) in &completions {
        assert!(cancel_requested.load(Ordering::Acquire));
        assert!(observed.load(Ordering::Acquire));
        assert_eq!(completion.stopped_fact(), None);
    }
    assert!(wait_until(Duration::from_secs(1), || {
        rejected_driver_reaper()
            .threads_started
            .load(Ordering::Acquire)
            == 1
    }));

    pending.store(false, Ordering::Release);
    assert!(wait_until(Duration::from_secs(3), || completions
        .iter()
        .all(|(completion, _, _)| completion.stopped_fact().is_some())));
    assert_eq!(
        rejected_driver_reaper()
            .threads_started
            .load(Ordering::Acquire),
        1,
        "concurrent rejections must not create per-task cleanup threads"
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
