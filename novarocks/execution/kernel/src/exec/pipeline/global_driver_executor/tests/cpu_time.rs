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

use super::*;
use crate::exec::pipeline::shape::{Source, SourceKernel};
use crate::runtime::runtime_state::RuntimeErrorState;

fn measured_runtime() -> Arc<RuntimeState> {
    let owner = crate::runtime::task_control::test_support::Owner::new_measured();
    let view = owner.view(novarocks_execution_types::TaskFailurePhase::Execution);
    let control = Arc::new(RuntimeErrorState::for_task(Arc::new(view)));
    Arc::new(RuntimeState::new(None, None, None, None, None, control))
}

fn runner(
    runtime: Arc<RuntimeState>,
    source: impl SourceKernel + OperatorLifecycle + 'static,
) -> Box<DriverRunner> {
    let key = Some((61_001, 61_002));
    DriverRunner::new(
        Driver::new(
            1,
            vec![Box::new(Source::new(source))],
            None,
            Vec::new(),
            runtime.clone(),
            key,
        ),
        DriverGroupCompletion::new(1, runtime.error_state()),
        Arc::new(TaskContext::new(None, runtime, key, None, None)),
        Duration::from_secs(1),
    )
}

fn on_worker<T: Send>(work: impl FnOnce() -> T + Send) -> T {
    thread::scope(|scope| scope.spawn(work).join().unwrap())
}

#[test]
fn data_and_exit_charge_each_worker_turn_without_crossing_a_wait() {
    let runtime = measured_runtime();
    let control = runtime.error_state();
    let task = control.execution_measurements().unwrap();
    task.set_cpu_readings([100, 111, 2, 7, 100, 111, 2, 7].map(Some));
    let work = PendingWork::new(true);
    let input = Arc::new(Observable::new());
    let mut driver = runner(
        runtime,
        PendingAbortOperator {
            work: work.clone(),
            exit_wait: ExitWait::default(),
            only_after_cancel: true,
            awaiting_cancel: input.clone(),
        },
    );
    driver.mark_queued();
    assert!(matches!(
        on_worker(|| driver.process_on_worker()),
        DriverState::Blocked(_)
    ));
    assert_eq!(task.snapshot().cpu_time_nanos, Some(11));
    input.notify_observers();
    driver.set_ready();
    assert!(matches!(
        on_worker(|| driver.process_on_worker()),
        DriverState::Blocked(_)
    ));
    assert_eq!(task.snapshot().cpu_time_nanos, Some(16));

    assert!(on_worker(|| driver.exit_step_on_worker()).is_pending());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(16 + 11));
    assert!(driver.completion.stopped_fact().is_none());
    work.finish();
    assert!(on_worker(|| driver.exit_step_on_worker()).is_ready());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(16 + 16));
    assert_eq!(driver.completion.remaining_drivers(), 0);
    assert_eq!(work.begins(), [ExitReason::Canceled]);
    assert_eq!(work.exits(), 1);
}

#[test]
fn unsubmitted_cleanup_does_not_read_the_worker_clock() {
    let runtime = measured_runtime();
    let control = runtime.error_state();
    let task = control.execution_measurements().unwrap();
    task.set_cpu_readings([]);
    let mut driver = runner(
        runtime,
        WatchedPendingOperator {
            work: PendingWork::new(false),
            exit_wait: ExitWait::default(),
        },
    );
    assert!(
        driver
            .exit_step(&mut Context::from_waker(std::task::Waker::noop()))
            .is_ready()
    );
    assert_eq!(task.snapshot().cpu_time_nanos, Some(0));
    assert_eq!(driver.completion.remaining_drivers(), 0);
}

#[test]
fn a_driver_panic_is_timed_and_remains_primary_if_the_clock_also_fails() {
    for end in [Some(111), None] {
        let runtime = measured_runtime();
        let control = runtime.error_state();
        let task = control.execution_measurements().unwrap();
        task.set_cpu_readings([Some(100), end, Some(2), Some(7)]);
        let mut driver = runner(runtime, PanickingSource);
        driver.mark_queued();
        assert!(matches!(driver.process_on_worker(), DriverState::Failed(_)));
        let first = control.error().unwrap();
        assert!(first.detail().contains("injected driver panic"));
        let data = if end.is_some() { 11 } else { 0 };
        assert_eq!(task.snapshot().cpu_time_nanos, Some(data));
        assert!(driver.exit_step_on_worker().is_ready());
        assert_eq!(task.snapshot().cpu_time_nanos, Some(data + 5));
        assert!(
            driver
                .completion
                .stopped_fact()
                .unwrap()
                .conclusion()
                .unwrap_err()
                .same_occurrence(&first)
        );
    }
}

#[test]
fn a_pending_exit_still_owns_its_wake_after_a_failed_clock_read() {
    let runtime = measured_runtime();
    let control = runtime.error_state();
    let task = control.execution_measurements().unwrap();
    task.set_cpu_readings([None, Some(2), Some(7)]);
    let work = PendingWork::new(true);
    let mut driver = runner(
        runtime,
        WatchedPendingOperator {
            work: work.clone(),
            exit_wait: ExitWait::default(),
        },
    );
    assert!(driver.exit_step_on_worker().is_pending());
    let first = control.error().unwrap();
    assert!(first.detail().contains("thread CPU clock"));
    assert_eq!(driver.completion.remaining_drivers(), 1);
    let (wake, generation) = driver.exit_wait();
    work.finish();
    assert_ne!(wake.generation(), generation);
    assert!(driver.exit_step_on_worker().is_ready());
    assert_eq!(task.snapshot().cpu_time_nanos, Some(5));
    assert_eq!(work.exits(), 1);
    assert_eq!(driver.completion.remaining_drivers(), 0);
}

#[test]
fn the_final_poll_settles_before_the_group_stops_even_on_clock_or_counter_failure() {
    enum LastPoll {
        Success,
        StartFailure,
        EndFailure,
        Overflow,
        AlreadyFailed,
    }
    use LastPoll::*;
    for case in [Success, StartFailure, EndFailure, Overflow, AlreadyFailed] {
        let executor = GlobalDriverExecutor::new(1);
        let runtime = measured_runtime();
        let control = runtime.error_state();
        let task = control.execution_measurements().unwrap();
        let harness = PendingHarness::submit_with_runtime(&executor, (62_001, 62_002), runtime);
        let parked = harness.wait_parked();
        let deadline = Duration::from_secs(3);
        // A deadline is a stop observation. Use an originating failure whose
        // identity the Task owner retains through the last exit poll.
        let original =
            ExecutionFailure::from(novarocks_functions::KernelFailure::ResourceExhausted);
        if matches!(case, AlreadyFailed) {
            harness.completion.fail(original.clone());
            assert!(control.error().unwrap().same_occurrence(&original));
            assert!(wait_until(deadline, || harness.work.polls() > parked));
            harness.wait_parked();
        }
        assert_eq!(executor.event_dispatcher.registered_scheduler_count(), 1);
        assert_eq!(harness.completion.remaining_drivers(), 1);
        let before = task.snapshot().cpu_time_nanos.unwrap();
        let expected = match case {
            Success => {
                task.set_cpu_readings([Some(2), Some(7)]);
                before + 5
            }
            StartFailure => {
                task.set_cpu_readings([None]);
                before
            }
            EndFailure | AlreadyFailed => {
                task.set_cpu_readings([Some(2), None]);
                before
            }
            Overflow => {
                task.add_cpu_time_for_test(u64::MAX - before).unwrap();
                task.set_cpu_readings([Some(2), Some(7)]);
                u64::MAX
            }
        };
        let read = control.clone();
        let (tx, rx) = mpsc::channel();
        harness
            .completion
            .bind_test_resources_finisher(move |fact| {
                tx.send((
                    fact.conclusion(),
                    read.execution_measurements().unwrap().snapshot(),
                ))
                .unwrap();
            });
        harness.work.finish();
        let (result, counters) = rx.recv_timeout(deadline).expect("last share returned");
        assert_eq!(counters.cpu_time_nanos, Some(expected));
        assert_eq!(counters.running_drivers, Some(0));
        assert_eq!(
            counters.completed_drivers,
            Some(u64::from(!matches!(case, AlreadyFailed)))
        );
        match case {
            Success => result.unwrap(),
            AlreadyFailed => assert!(result.unwrap_err().same_occurrence(&original)),
            Overflow => assert!(
                result
                    .unwrap_err()
                    .detail()
                    .contains("Task CPU time overflow")
            ),
            StartFailure | EndFailure => {
                assert!(result.unwrap_err().detail().contains("thread CPU clock"))
            }
        }
        assert_eq!(harness.work.exits(), 1);
        assert_eq!(harness.completion.remaining_drivers(), 0);
        assert!(wait_until(deadline, || executor
            .event_dispatcher
            .registered_scheduler_count()
            == 0));
        executor.shutdown_with_timeout(deadline).unwrap();
        assert!(rx.try_recv().is_err(), "one stopped callback");
    }
}
