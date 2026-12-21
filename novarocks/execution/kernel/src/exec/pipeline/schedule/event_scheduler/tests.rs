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
use std::time::Duration;

use crate::exec::chunk::Chunk;
use crate::exec::pipeline::driver::{Driver, DriverState};
use crate::exec::pipeline::driver_step::DriverStep;
use crate::exec::pipeline::global_driver_executor::DriverGroupCompletion;
use crate::exec::pipeline::input::{PreparedInput, RawInput};
use crate::exec::pipeline::operator::{FinishWatch, InputEncodingPolicy, Operator};
use crate::exec::pipeline::shape::{
    SinkKernel, SinkStep, Source, SourceKernel, Transform, TransformStart,
};
use crate::exec::pipeline::step::{AdmissionNext, NextStep, StepResult, WaitFact, WaitReason};
use crate::exec::pipeline::task_context::TaskContext;
use crate::runtime::runtime_state::RuntimeState;
use std::sync::atomic::AtomicUsize;

#[test]
fn reserved_task_wake_storage_covers_every_driver_key() {
    let scheduler = EventScheduler::new();
    let driver_count = 64;
    let binding = crate::runtime::query_memory::limited_test_binding();
    let context = binding.memory_context();
    binding
        .run_attributed(|| scheduler.reserve_driver_slots(driver_count, Some(&binding)))
        .unwrap()
        .unwrap();
    let query = context.query();
    let bytes = (size_of::<DriverKey>() * driver_count) as u64;
    assert!(context.peak_bytes() >= bytes);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert!(scheduler.blocked.lock().unwrap().capacity() >= driver_count);
    // Reusing an empty reservation must not require any query headroom.
    let mut held = context.growth();
    held.set_bytes(query.limit_bytes() - u64::try_from(query.accounted_bytes()).unwrap())
        .unwrap();
    scheduler
        .reserve_driver_slots(driver_count, Some(&binding))
        .unwrap();
    drop(held);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    let capacity = {
        let state = scheduler.reschedule_queue.lock().unwrap();
        assert!(state.deadlines.capacity() >= driver_count);
        (state.queue.capacity(), state.pending.capacity())
    };
    for driver_id in 0..driver_count {
        let key = DriverKey::new(Some((1, 2)), driver_id as i32);
        scheduler.enqueue(key);
        scheduler.enqueue(key);
    }
    let state = scheduler.reschedule_queue.lock().unwrap();
    assert_eq!(state.queue.len(), driver_count);
    assert_eq!(state.pending.len(), driver_count);
    assert_eq!((state.queue.capacity(), state.pending.capacity()), capacity);
}

#[test]
fn refused_wake_storage_never_allocates_the_queue() {
    use novarocks_failure_types::FailureProjection;
    let scheduler = EventScheduler::new();
    let binding = crate::runtime::query_memory::limited_test_binding();
    let context = binding.memory_context();
    let query = context.query();
    let mut held = context.growth();
    held.set_bytes(query.limit_bytes() - 1).unwrap();
    let failure = binding
        .run_attributed(|| scheduler.reserve_driver_slots(64, Some(&binding)))
        .unwrap()
        .unwrap_err();
    let fact = failure.failure_fact();
    let resource = fact.resource().unwrap();
    let bytes = (64 * size_of::<DriverKey>()) as u64;
    assert_eq!(resource.requested, Some(bytes));
    assert_eq!(resource.required_growth, Some(bytes));
    assert_eq!(resource.committed, Some(query.limit_bytes() - 1));
    assert_eq!(
        scheduler.reschedule_queue.lock().unwrap().queue.capacity(),
        0
    );
    drop(held);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert_eq!(query.accounted_bytes(), 0);
}

#[test]
fn unbound_scheduler_checks_array_layout_before_reserving() {
    let scheduler = EventScheduler::new();
    let error = scheduler
        .reserve_driver_slots(usize::MAX, None)
        .unwrap_err();
    assert!(error.to_string().contains("addressable array size"));
    assert_eq!(
        scheduler.reschedule_queue.lock().unwrap().queue.capacity(),
        0
    );
    scheduler.reserve_driver_slots(4, None).unwrap();
    assert!(scheduler.reschedule_queue.lock().unwrap().queue.capacity() >= 4);
}

#[cfg(novarocks_dev_controls)]
#[test]
fn exchange_park_and_wake_observe_the_same_actual_nonzero_generation_epoch() {
    #[derive(Debug, Default)]
    struct Events(Mutex<Vec<String>>);
    impl crate::runtime::exchange::TestEventObserver for Events {
        fn is_active(&self) -> bool {
            true
        }
        fn observe(&self, event: &str) {
            // Writer diagnostics use the same event names on this observer.
            if event.starts_with(novarocks_observation_markers::EXCHANGE_SNAPSHOT) {
                self.0.lock().unwrap().push(event.to_owned());
            }
        }
    }
    struct ExchangeSource(Arc<Observable>);
    impl OperatorLifecycle for ExchangeSource {
        fn name(&self) -> &str {
            "EXCHANGE_TEST_SOURCE"
        }
    }
    impl SourceKernel for ExchangeSource {
        fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
            Ok(StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Input,
                    observable: Arc::clone(&self.0),
                    observed_generation: self.0.generation(),
                    deadline: None,
                }),
                0,
            ))
        }
    }
    let events = Arc::new(Events::default());
    let observable = Arc::new(Observable::new());
    observable.notify_observers();
    let owner = crate::runtime::task_control::test_support::Owner::new();
    let control = Arc::new(owner.view(novarocks_execution_types::TaskFailurePhase::Execution));
    let identity = control.identity();
    let key = identity.task_key();
    let task_key = Some((key.high(), key.low()));
    let state = crate::runtime::runtime_state::RuntimeErrorState::for_task(control);
    let runtime = Arc::new(
        RuntimeState::new(
            None,
            None,
            Some(identity.query_execution_id().query_id()),
            Some(key),
            None,
            None,
            Arc::new(state),
        )
        .with_exchange_test_observer(Some(events.clone())),
    );
    let mut driver = Driver::new(
        9,
        vec![
            Box::new(Source::new(ExchangeSource(Arc::clone(&observable)))),
            Box::new(EarlyFinishSink {
                finished: Arc::new(AtomicBool::new(false)),
                early_finish: Arc::new(Observable::new()),
            }),
        ],
        None,
        Vec::new(),
        Arc::clone(&runtime),
        task_key,
    );
    assert!(matches!(
        driver.process(Duration::from_millis(10)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    let (driver_event, first_generation, _) = driver.blocked_observable_snapshot().unwrap();
    assert!(
        !Arc::ptr_eq(&driver_event, &observable),
        "the scheduler parks the driver's frontier endpoint, not its raw source event"
    );
    // The first turn installed the real source-to-frontier subscription.
    // Only a subsequent source notification can advance that endpoint;
    // notifying before construction does not give the driver a generation.
    observable.notify_observers();
    assert!(driver_event.generation() > first_generation);
    assert!(matches!(
        driver.process(Duration::from_millis(10)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    let (reparked_event, generation, _) = driver.blocked_observable_snapshot().unwrap();
    assert!(Arc::ptr_eq(&driver_event, &reparked_event));
    assert!(generation > 0);
    assert_eq!(generation, driver_event.generation());
    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());
    let task = DriverRunner::new(
        driver,
        DriverGroupCompletion::new(1, runtime.error_state()),
        Arc::new(TaskContext::new(None, runtime, task_key, None, None, None)),
        Duration::from_millis(10),
    );
    assert!(
        scheduler
            .add_blocked(task, BlockedReason::InputEmpty)
            .is_ok()
    );
    let key = DriverKey::new(task_key, 9);
    let epoch = scheduler.blocked.lock().unwrap()[&key].block_epoch;
    let parked = events.0.lock().unwrap().clone();
    assert_eq!(parked.len(), 1);
    assert!(parked[0].contains("event=driver_park"));
    assert!(parked[0].contains(&format!(
        "task={identity} attempt={} ",
        identity.query_execution_id().attempt_id().get()
    )));
    assert!(parked[0].contains(&format!("frozen_generation={generation}")));
    assert!(parked[0].contains(&format!("block_epoch={epoch}")));
    observable.notify_observers();
    assert!(driver_event.generation() > generation);
    // Drive the actual queued key through the normal scheduling author.
    let queued = scheduler
        .reschedule_queue
        .lock()
        .unwrap()
        .queue
        .pop_front()
        .unwrap();
    assert_eq!(queued, key);
    scheduler.try_schedule_key(queued);
    assert_eq!(executor.queue.lock().unwrap().len(), 1);
    let completed = events.0.lock().unwrap();
    assert_eq!(completed.len(), 2);
    assert!(completed[1].contains("event=driver_wake"));
    assert!(completed[1].contains(&format!(
        "task={identity} attempt={} ",
        identity.query_execution_id().attempt_id().get()
    )));
    assert!(completed[1].contains(&format!("blocked_generation={generation}")));
    assert!(completed[1].contains(&format!("current_generation={}", driver_event.generation())));
    assert!(completed[1].contains(&format!("block_epoch={epoch}")));
}

#[test]
fn deadline_index_replace_remove_and_clear_leave_no_stale_entries() {
    let mut state = RescheduleState::new();
    let first_key = DriverKey::new(Some((1, 2)), 3);
    let second_key = DriverKey::new(Some((4, 5)), 6);
    let first = ScheduledDeadline {
        at: Instant::now() + Duration::from_secs(10),
        operator_token: 1,
        block_epoch: 11,
    };
    let replacement = ScheduledDeadline {
        at: Instant::now() + Duration::from_secs(20),
        operator_token: 2,
        block_epoch: 12,
    };
    let second = ScheduledDeadline {
        at: Instant::now() + Duration::from_secs(5),
        operator_token: 3,
        block_epoch: 13,
    };

    state.install_deadline(first_key, first);
    state.install_deadline(first_key, replacement);
    assert_eq!(state.deadlines.len(), 1);
    assert_eq!(state.deadline_index.len(), 1);
    assert!(
        !state
            .deadline_index
            .contains(&DeadlineIndexEntry::new(first_key, first))
    );
    assert!(
        state
            .deadline_index
            .contains(&DeadlineIndexEntry::new(first_key, replacement))
    );

    state.install_deadline(second_key, second);
    assert_eq!(state.earliest_deadline(), Some((second_key, second)));
    assert_eq!(state.remove_deadline(second_key), Some(second));
    assert_eq!(state.deadlines.len(), 1);
    assert_eq!(state.deadline_index.len(), 1);
    assert_eq!(state.earliest_deadline(), Some((first_key, replacement)));

    state.clear_deadlines();
    assert!(state.deadlines.is_empty());
    assert!(state.deadline_index.is_empty());
    assert!(state.earliest_deadline().is_none());
}

// scheduling remains manually driven; neither a dispatcher thread nor
// the TaskContext's explicit fanout participates in the wake oracle.
#[derive(Clone, Copy, Debug)]
enum OwnerStopPark {
    Input,
    Dependency,
    PendingFinish,
}

struct OwnerStopSource {
    event: Arc<Observable>,
    reason: WaitReason,
}
impl OperatorLifecycle for OwnerStopSource {
    fn name(&self) -> &str {
        "OWNER_STOP_SOURCE"
    }
}
impl SourceKernel for OwnerStopSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(
            None,
            NextStep::Wait(WaitFact {
                reason: self.reason,
                observable: self.event.clone(),
                observed_generation: self.event.generation(),
                deadline: None,
            }),
            0,
        ))
    }
}
struct OwnerStopSink {
    pending: Arc<AtomicBool>,
    event: Arc<Observable>,
    terminal_calls: Arc<AtomicUsize>,
}
impl OperatorLifecycle for OwnerStopSink {
    fn name(&self) -> &str {
        "OWNER_STOP_SINK"
    }
    fn cancel(&mut self) {
        self.terminal_calls.fetch_add(1, Ordering::AcqRel);
    }
    fn observe_exit(&mut self) -> crate::exec::pipeline::operator::ExitObservation {
        if self.pending.load(Ordering::Acquire) {
            crate::exec::pipeline::operator::ExitObservation::pending(FinishWatch::Notify(
                self.event.clone(),
            ))
        } else {
            crate::exec::pipeline::operator::ExitObservation::exited()
        }
    }
}
impl InputEncodingPolicy for OwnerStopSink {}
impl SinkKernel for OwnerStopSink {
    fn consume(&mut self, _: &mut DriverStep<'_>, _: PreparedInput) -> ExecutionResult<SinkStep> {
        panic!("a stop-only wake fixture must not receive data")
    }
}

fn assert_owner_stop_only_wakes_parked_driver(
    owner: Arc<dyn crate::runtime::task_control::TaskExecutionPort>,
    advance: impl FnOnce(),
    deferred: bool,
    park: OwnerStopPark,
    stop_before_parking: bool,
) {
    use novarocks_execution_types::{AbortCause, TaskConclusionProposal, TaskFailurePhase};
    let state = Arc::new(RuntimeState::new(
        None,
        None,
        None,
        None,
        None,
        None,
        Arc::new(crate::runtime::runtime_state::RuntimeErrorState::for_task(
            Arc::new(
                crate::runtime::task_control::TaskExecutionControl::for_test(
                    owner.identity(),
                    owner.clone(),
                    TaskFailurePhase::Execution,
                )
                .unwrap(),
            ),
        )),
    ));
    let data_event = Arc::new(Observable::new());
    let finish_event = Arc::new(Observable::new());
    let pending = Arc::new(AtomicBool::new(matches!(
        park,
        OwnerStopPark::PendingFinish
    )));
    let terminal_calls = Arc::new(AtomicUsize::new(0));
    let source: Box<dyn Operator> = if matches!(park, OwnerStopPark::PendingFinish) {
        Box::new(Source::new(DrainedSource))
    } else {
        Box::new(Source::new(OwnerStopSource {
            event: data_event.clone(),
            reason: if matches!(park, OwnerStopPark::Dependency) {
                WaitReason::Dependency
            } else {
                WaitReason::Input
            },
        }))
    };
    let driver = Driver::new(
        82,
        vec![
            source,
            Box::new(Transform::hydrating(OwnerStopSink {
                pending: pending.clone(),
                event: finish_event.clone(),
                terminal_calls: terminal_calls.clone(),
            })),
        ],
        None,
        Vec::new(),
        state.clone(),
        Some((91_082, 91_083)),
    );
    let completion = DriverGroupCompletion::new(1, state.error_state());
    let context = Arc::new(TaskContext::new(
        None,
        state,
        Some((91_082, 91_083)),
        None,
        None,
        None,
    ));
    let mut task = DriverRunner::new(
        driver,
        completion.clone(),
        context,
        Duration::from_millis(10),
    );
    let blocked = match task.process_for_test(Duration::from_secs(1)) {
        DriverState::PendingFinish if matches!(park, OwnerStopPark::PendingFinish) => None,
        DriverState::Blocked(reason) if !matches!(park, OwnerStopPark::PendingFinish) => {
            Some(reason)
        }
        state => panic!("the driver must park before the owner stops: {state:?}"),
    };
    assert!(!task.operator_terminal_signal_delivered());
    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(executor.clone()).is_ok());
    let wakes = || scheduler.reschedule_queue.lock().unwrap().queue.len();
    let park_task = |task: Box<DriverRunner>| {
        if let Some(reason) = blocked {
            assert!(scheduler.add_blocked(task, reason).is_ok());
        } else {
            let mut slot = Some(task);
            assert!(scheduler.add_pending_finish(&mut slot).unwrap());
            assert!(slot.is_none());
        }
    };
    // Before-parking checks the generation/initial-state race; after-parking
    // proves an already parked task receives a later stop publication.
    if stop_before_parking {
        owner.submit(TaskConclusionProposal::Aborted(AbortCause::QueryFailed));
        if deferred {
            assert!(!owner.is_stopped());
        }
        advance();
        park_task(task);
    } else {
        park_task(task);
        assert_eq!(wakes(), 0);
        owner.submit(TaskConclusionProposal::Aborted(AbortCause::QueryFailed));
        if deferred {
            assert!(!owner.is_stopped());
            assert_eq!(wakes(), 0, "handoff itself has no wake authority");
        }
        advance();
    }
    assert!(owner.is_stopped());
    assert_eq!(data_event.generation(), 0);
    assert_eq!(
        finish_event.generation(),
        0,
        "the actual async owner did not end"
    );
    assert_eq!(
        wakes(),
        1,
        "only the accepted stop made the driver runnable"
    );
    let key = scheduler
        .reschedule_queue
        .lock()
        .unwrap()
        .queue
        .pop_front()
        .unwrap();
    scheduler.try_schedule_key(key);
    let mut task = executor.queue.lock().unwrap().pop_front().unwrap();
    let state = task.process_for_test(Duration::from_secs(1));
    assert!(task.operator_terminal_signal_delivered());
    assert_eq!(terminal_calls.load(Ordering::Acquire), 1);
    if matches!(park, OwnerStopPark::PendingFinish) {
        assert!(matches!(state, DriverState::PendingFinish));
        assert!(completion.stopped_fact().is_none());
        let mut slot = Some(task);
        assert!(scheduler.add_pending_finish(&mut slot).unwrap());
        assert!(slot.is_none());
        assert_eq!(wakes(), 0, "stop is not a proof of the async owner's exit");
        pending.store(false, Ordering::Release);
        finish_event.notify_observers();
        assert_eq!(wakes(), 1);
        let key = scheduler
            .reschedule_queue
            .lock()
            .unwrap()
            .queue
            .pop_front()
            .unwrap();
        scheduler.try_schedule_key(key);
        task = executor.queue.lock().unwrap().pop_front().unwrap();
    } else {
        assert!(matches!(state, DriverState::Failed(_)));
    }
    assert!(
        task.finish_due_to_abort().is_none(),
        "actual exit converges the original driver"
    );
    assert!(completion.stopped_fact().is_some());
    assert!(scheduler.blocked.lock().unwrap().is_empty());
    assert!(executor.queue.lock().unwrap().is_empty());
    assert_eq!(terminal_calls.load(Ordering::Acquire), 1);
}

#[test]
fn a_pending_finish_driver_wakes_for_a_later_stop() {
    let owner = crate::runtime::task_control::test_support::Owner::new();
    assert_owner_stop_only_wakes_parked_driver(
        owner,
        || {},
        false,
        OwnerStopPark::PendingFinish,
        false,
    );
}

#[test]
fn a_pending_finish_driver_does_not_lose_a_stop_before_parking() {
    let owner = crate::runtime::task_control::test_support::Owner::new();
    assert_owner_stop_only_wakes_parked_driver(
        owner,
        || {},
        false,
        OwnerStopPark::PendingFinish,
        true,
    );
}

#[test]
fn deferred_parked_drivers_wake_on_stop_notification_alone() {
    for park in [
        OwnerStopPark::Input,
        OwnerStopPark::Dependency,
        OwnerStopPark::PendingFinish,
    ] {
        let owner = crate::runtime::task_control::test_support::DeferredOwner::new();
        let pump = owner.clone();
        assert_owner_stop_only_wakes_parked_driver(
            owner,
            move || pump.advance_all(),
            true,
            park,
            false,
        );
    }
}
struct FinishTransitionSink {
    finished: Arc<AtomicBool>,
    observable: Arc<Observable>,
}

struct ControlledDynamicSource {
    ready: Arc<AtomicBool>,
    poll_forbidden: Arc<AtomicBool>,
    use_second_observable: Arc<AtomicBool>,
    first_observable: Arc<Observable>,
    second_observable: Arc<Observable>,
}

impl OperatorLifecycle for ControlledDynamicSource {
    fn name(&self) -> &str {
        "CONTROLLED_DYNAMIC_SOURCE"
    }
}

impl SourceKernel for ControlledDynamicSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        assert!(
            !self.poll_forbidden.load(Ordering::Acquire),
            "scheduler thread must not poll source readiness"
        );
        let event = if self.use_second_observable.load(Ordering::Acquire) {
            self.second_observable.clone()
        } else {
            self.first_observable.clone()
        };
        let generation = event.generation();
        Ok(if self.ready.load(Ordering::Acquire) {
            StepResult::new(Some(one_row_chunk()), NextStep::Runnable, 1)
        } else {
            StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Input,
                    observable: event,
                    observed_generation: generation,
                    deadline: None,
                }),
                0,
            )
        })
    }
}

struct ControlledTerminalSink {
    ready: Arc<AtomicBool>,
    observable: Arc<Observable>,
}

struct DeadlineSource {
    ready: Arc<AtomicBool>,
    observable: Arc<Observable>,
    deadline: Arc<Mutex<Option<DriverBlockDeadline>>>,
}

impl OperatorLifecycle for DeadlineSource {
    fn name(&self) -> &str {
        "DEADLINE_SOURCE"
    }
}

impl SourceKernel for DeadlineSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let generation = self.observable.generation();
        Ok(if self.ready.load(Ordering::Acquire) {
            StepResult::new(Some(one_row_chunk()), NextStep::Runnable, 1)
        } else {
            StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Input,
                    observable: self.observable.clone(),
                    observed_generation: generation,
                    deadline: *self.deadline.lock().expect("test deadline lock"),
                }),
                0,
            )
        })
    }
}

impl OperatorLifecycle for ControlledTerminalSink {
    fn name(&self) -> &str {
        "CONTROLLED_TERMINAL_SINK"
    }
}

impl InputEncodingPolicy for ControlledTerminalSink {}
impl SinkKernel for ControlledTerminalSink {
    fn admission(
        &self,
        _: &mut DriverStep<'_>,
        _: &RawInput,
    ) -> ExecutionResult<Option<AdmissionNext>> {
        let generation = self.observable.generation();
        Ok((!self.ready.load(Ordering::Acquire)).then(|| {
            AdmissionNext::Wait(WaitFact {
                reason: WaitReason::Output,
                observable: self.observable.clone(),
                observed_generation: generation,
                deadline: None,
            })
        }))
    }
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_uncovered_chunk()?;
        Ok(SinkStep::new(NextStep::NeedInput, chunk.len() as u64))
    }
}

impl OperatorLifecycle for FinishTransitionSink {
    fn name(&self) -> &str {
        "FINISH_TRANSITION_SINK"
    }
}

impl InputEncodingPolicy for FinishTransitionSink {}
impl SinkKernel for FinishTransitionSink {
    fn start(&self) -> TransformStart {
        TransformStart::Ready
    }
    fn consume(&mut self, _: &mut DriverStep<'_>, _: PreparedInput) -> ExecutionResult<SinkStep> {
        panic!("finish transition fixture owns no input edge")
    }
    fn poll(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<SinkStep> {
        let generation = self.observable.generation();
        Ok(SinkStep::new(
            if self.finished.load(Ordering::Acquire) {
                NextStep::Finished
            } else {
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Output,
                    observable: self.observable.clone(),
                    observed_generation: generation,
                    deadline: None,
                })
            },
            0,
        ))
    }
}

#[test]
fn output_full_task_that_finishes_before_parking_is_rechecked() {
    let finished = Arc::new(AtomicBool::new(false));
    let observable = Arc::new(Observable::new());
    let runtime_state = Arc::new(RuntimeState::default());
    let mut driver = Driver::new(
        3,
        vec![Box::new(Transform::hydrating(FinishTransitionSink {
            finished: Arc::clone(&finished),
            observable: Arc::clone(&observable),
        }))],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((67_100, 65_538)),
    );

    assert!(matches!(
        driver.process(Duration::from_millis(10)),
        DriverState::Blocked(BlockedReason::OutputFull)
    ));
    finished.store(true, Ordering::Release);
    observable.notify_observers();

    let task_ctx = Arc::new(TaskContext::new(
        None,
        runtime_state,
        Some((67_100, 65_538)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, task_ctx.runtime_state().error_state());
    let task = DriverRunner::new(driver, completion, task_ctx, Duration::from_millis(10));
    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());

    assert!(
        scheduler
            .add_blocked(task, BlockedReason::OutputFull)
            .is_ok(),
        "a sink that became ready must be rechecked instead of rejected"
    );

    let key = scheduler
        .reschedule_queue
        .lock()
        .expect("event scheduler queue lock")
        .queue
        .pop_front()
        .expect("generation change must close the pre-registration wake-up race");
    scheduler.try_schedule_key(key);
    assert_eq!(
        executor
            .queue
            .lock()
            .expect("global executor queue lock")
            .len(),
        1
    );
}

/// An independently signaled demand withdrawal. No data step is needed
/// to learn it, and scheduler notification callbacks cannot poll it.
struct EarlyFinishSink {
    finished: Arc<AtomicBool>,
    early_finish: Arc<Observable>,
}
impl OperatorLifecycle for EarlyFinishSink {
    fn name(&self) -> &str {
        "EARLY_FINISH_SINK"
    }
}
impl crate::exec::pipeline::shape::StepOperator for EarlyFinishSink {
    fn initial_step(&self) -> crate::exec::pipeline::step::NextStep {
        crate::exec::pipeline::step::NextStep::NeedInput
    }
    fn poll_control(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::shape::ControlStep> {
        Ok(if self.finished.load(Ordering::Acquire) {
            crate::exec::pipeline::shape::ControlStep::Withdrawn
        } else {
            crate::exec::pipeline::shape::ControlStep::Active
        })
    }
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.early_finish.clone())
    }
    fn try_push(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        _: crate::exec::pipeline::input::RawInput,
    ) -> crate::exec::pipeline::step::InputResult {
        panic!("control-only fixture must not receive input")
    }
    fn drive(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        panic!("control withdrawal must not need a data step")
    }
    fn finish(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<()> {
        Ok(())
    }
}

struct EarlyFinishHarness {
    scheduler: Arc<EventScheduler>,
    executor: Arc<ExecutorShared>,
    finished: Arc<AtomicBool>,
    source_observable: Arc<Observable>,
    early_finish: Arc<Observable>,
    driver: Option<Driver>,
    runtime_state: Arc<RuntimeState>,
}

fn input_empty_driver_with_early_finish_sink() -> EarlyFinishHarness {
    let finished = Arc::new(AtomicBool::new(false));
    let source_observable = Arc::new(Observable::new());
    let early_finish = Arc::new(Observable::new());
    let runtime_state = Arc::new(RuntimeState::default());
    let mut driver = Driver::new(
        5,
        vec![
            Box::new(Source::new(ControlledDynamicSource {
                ready: Arc::new(AtomicBool::new(false)),
                poll_forbidden: Arc::new(AtomicBool::new(false)),
                use_second_observable: Arc::new(AtomicBool::new(false)),
                first_observable: Arc::clone(&source_observable),
                second_observable: Arc::new(Observable::new()),
            })),
            Box::new(EarlyFinishSink {
                finished: Arc::clone(&finished),
                early_finish: Arc::clone(&early_finish),
            }),
        ],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((67_300, 65_540)),
    );
    assert!(matches!(
        driver.process(Duration::from_millis(10)),
        DriverState::Blocked(BlockedReason::InputEmpty)
    ));
    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());
    EarlyFinishHarness {
        scheduler,
        executor,
        finished,
        source_observable,
        early_finish,
        driver: Some(driver),
        runtime_state,
    }
}

impl EarlyFinishHarness {
    fn park(&mut self) {
        let task_ctx = Arc::new(TaskContext::new(
            None,
            Arc::clone(&self.runtime_state),
            Some((67_300, 65_540)),
            None,
            None,
            None,
        ));
        let task = DriverRunner::new(
            self.driver.take().expect("driver"),
            DriverGroupCompletion::new(1, task_ctx.runtime_state().error_state()),
            task_ctx,
            Duration::from_millis(10),
        );
        assert!(
            self.scheduler
                .add_blocked(task, BlockedReason::InputEmpty)
                .is_ok()
        );
    }

    fn queued_wakes(&self) -> usize {
        self.scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .len()
    }

    fn deliver_wakes(&self) -> usize {
        loop {
            let key = self
                .scheduler
                .reschedule_queue
                .lock()
                .expect("event scheduler queue lock")
                .queue
                .pop_front();
            let Some(key) = key else {
                break;
            };
            self.scheduler.try_schedule_key(key);
        }
        self.executor
            .queue
            .lock()
            .expect("global executor queue lock")
            .len()
    }
}

#[test]
fn input_empty_driver_wakes_when_its_terminal_sink_finishes_early() {
    let mut harness = input_empty_driver_with_early_finish_sink();
    harness.park();
    assert_eq!(harness.queued_wakes(), 0, "nothing has happened yet");

    harness.finished.store(true, Ordering::Release);
    harness.early_finish.notify_observers();

    assert_eq!(
        harness.deliver_wakes(),
        1,
        "a parked driver must learn that its pipeline ended without waiting for its source"
    );
    assert_eq!(harness.source_observable.generation(), 0);
    let mut task = harness
        .executor
        .queue
        .lock()
        .expect("global executor queue lock")
        .pop_front()
        .expect("rescheduled driver");
    task.set_ready();
    assert!(matches!(
        task.process_for_test(Duration::from_millis(10)),
        DriverState::Finished
    ));
}

#[test]
fn early_finish_between_the_turn_and_parking_is_not_lost() {
    let mut harness = input_empty_driver_with_early_finish_sink();
    // The turn sampled the early-finish generation before it parked; the
    // finish lands before the scheduler registers its observer.
    harness.finished.store(true, Ordering::Release);
    harness.early_finish.notify_observers();
    harness.park();

    assert_eq!(harness.deliver_wakes(), 1);
}

fn one_row_chunk() -> Chunk {
    use arrow::array::{ArrayRef, Int32Array};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Int32, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int32Array::from(vec![7])) as ArrayRef],
    )
    .expect("record batch");
    let chunk_schema = crate::exec::chunk::ChunkSchema::try_ref_from_schema_and_slot_ids(
        batch.schema().as_ref(),
        &[novarocks_local_program::SlotId::new(1)],
    )
    .expect("chunk schema");
    Chunk::new_with_chunk_schema(batch, chunk_schema)
}

struct DrainedSource;
impl OperatorLifecycle for DrainedSource {
    fn name(&self) -> &str {
        "DRAINED_SOURCE"
    }
}
impl crate::exec::pipeline::shape::SourceKernel for DrainedSource {
    fn start(&self) -> crate::exec::pipeline::shape::SourceStart {
        crate::exec::pipeline::shape::SourceStart::Finished
    }
    fn poll_output(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        unreachable!("a drained source has no work")
    }
}
struct OwingAfterFinishProcessor {
    pending: Arc<AtomicBool>,
    observable: Arc<Observable>,
    owed: Option<Chunk>,
}
impl OperatorLifecycle for OwingAfterFinishProcessor {
    fn name(&self) -> &str {
        "OWING_AFTER_FINISH"
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for OwingAfterFinishProcessor {}
impl crate::exec::pipeline::shape::TransformKernel for OwingAfterFinishProcessor {
    fn apply(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        _: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        unreachable!("this fixture starts with exhausted input")
    }
    fn drive(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        use crate::exec::pipeline::step::{NextStep, StepResult, WaitFact, WaitReason};
        let generation = self.observable.generation();
        if self.pending.load(Ordering::Acquire) {
            Ok(StepResult::new(
                None,
                NextStep::Wait(WaitFact {
                    reason: WaitReason::Finish,
                    observable: self.observable.clone(),
                    observed_generation: generation,
                    deadline: None,
                }),
                0,
            ))
        } else {
            Ok(StepResult::new(self.owed.take(), NextStep::Finished, 0))
        }
    }
    fn finish(
        &mut self,
        ctx: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
    ) -> ExecutionResult<crate::exec::pipeline::step::StepResult> {
        self.drive(ctx)
    }
}
struct CountingSink {
    rows: Arc<AtomicUsize>,
    exit: Option<(Arc<AtomicBool>, Arc<Observable>)>,
}
impl OperatorLifecycle for CountingSink {
    fn name(&self) -> &str {
        "COUNTING_SINK"
    }
    fn observe_exit(&mut self) -> crate::exec::pipeline::operator::ExitObservation {
        match &self.exit {
            Some((pending, event)) if pending.load(Ordering::Acquire) => {
                crate::exec::pipeline::operator::ExitObservation::pending(FinishWatch::Notify(
                    event.clone(),
                ))
            }
            _ => crate::exec::pipeline::operator::ExitObservation::exited(),
        }
    }
}
impl crate::exec::pipeline::operator::InputEncodingPolicy for CountingSink {}
impl crate::exec::pipeline::shape::SinkKernel for CountingSink {
    fn consume(
        &mut self,
        _: &mut crate::exec::pipeline::driver_step::DriverStep<'_>,
        input: crate::exec::pipeline::input::PreparedInput,
    ) -> ExecutionResult<crate::exec::pipeline::shape::SinkStep> {
        let rows = input.into_uncovered_chunk()?.len();
        self.rows.fetch_add(rows, Ordering::AcqRel);
        Ok(crate::exec::pipeline::shape::SinkStep::new(
            crate::exec::pipeline::step::NextStep::NeedInput,
            rows as u64,
        ))
    }
}

#[test]
fn owed_output_after_a_work_wait_reaches_the_sink_before_the_driver_ends() {
    let pending = Arc::new(AtomicBool::new(true));
    let owner = Arc::new(Observable::new());
    let rows = Arc::new(AtomicUsize::new(0));
    let runtime_state = Arc::new(RuntimeState::default());
    let mut driver = Driver::new(
        7,
        vec![
            Box::new(crate::exec::pipeline::shape::Source::new(DrainedSource)),
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                OwingAfterFinishProcessor {
                    pending: Arc::clone(&pending),
                    observable: Arc::clone(&owner),
                    owed: Some(one_row_chunk()),
                },
            )),
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                CountingSink {
                    rows: Arc::clone(&rows),
                    exit: None,
                },
            )),
        ],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((67_500, 65_550)),
    );
    assert!(matches!(
        driver.process(Duration::from_millis(10)),
        DriverState::Blocked(BlockedReason::OutputFull)
    ));

    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());
    let task_ctx = Arc::new(TaskContext::new(
        None,
        Arc::clone(&runtime_state),
        Some((67_500, 65_550)),
        None,
        None,
        None,
    ));
    let task = DriverRunner::new(
        driver,
        DriverGroupCompletion::new(1, task_ctx.runtime_state().error_state()),
        task_ctx,
        Duration::from_millis(10),
    );
    assert!(
        scheduler
            .add_blocked(task, BlockedReason::OutputFull)
            .is_ok()
    );
    let queued = |scheduler: &EventScheduler| {
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .len()
    };
    assert_eq!(queued(&scheduler), 0, "nothing ended yet");

    pending.store(false, Ordering::Release);
    owner.notify_observers();
    assert_eq!(queued(&scheduler), 1, "the owner's end wakes the driver");
    let key = scheduler
        .reschedule_queue
        .lock()
        .expect("event scheduler queue lock")
        .queue
        .pop_front()
        .expect("woken driver");
    scheduler.try_schedule_key(key);
    let mut task = executor
        .queue
        .lock()
        .expect("global executor queue lock")
        .pop_front()
        .expect("rescheduled driver");

    assert!(matches!(
        task.process_for_test(Duration::from_millis(10)),
        DriverState::Finished
    ));
    assert_eq!(
        rows.load(Ordering::Acquire),
        1,
        "the owed chunk is pushed before the driver completes"
    );
}

struct EndlessSource;

impl OperatorLifecycle for EndlessSource {
    fn name(&self) -> &str {
        "ENDLESS_SOURCE"
    }
}

impl SourceKernel for EndlessSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(
            Some(one_row_chunk()),
            NextStep::Runnable,
            1,
        ))
    }
}

/// A sink that stops after `limit` rows and then flushes asynchronously.
struct FlushingLimitSink {
    rows: Arc<AtomicUsize>,
    limit: usize,
    flushing: Arc<AtomicBool>,
    observable: Arc<Observable>,
}

impl OperatorLifecycle for FlushingLimitSink {
    fn name(&self) -> &str {
        "FLUSHING_LIMIT_SINK"
    }
    fn observe_exit(&mut self) -> crate::exec::pipeline::operator::ExitObservation {
        if self.rows.load(Ordering::Acquire) >= self.limit && self.flushing.load(Ordering::Acquire)
        {
            crate::exec::pipeline::operator::ExitObservation::pending(FinishWatch::Notify(
                self.observable.clone(),
            ))
        } else {
            crate::exec::pipeline::operator::ExitObservation::exited()
        }
    }
}

impl InputEncodingPolicy for FlushingLimitSink {}
impl SinkKernel for FlushingLimitSink {
    fn consume(
        &mut self,
        _: &mut DriverStep<'_>,
        input: PreparedInput,
    ) -> ExecutionResult<SinkStep> {
        let chunk = input.into_uncovered_chunk()?;
        let rows = self.rows.fetch_add(chunk.len(), Ordering::AcqRel) + chunk.len();
        Ok(SinkStep::new(
            if rows >= self.limit {
                NextStep::Finished
            } else {
                NextStep::NeedInput
            },
            chunk.len() as u64,
        ))
    }
}

#[test]
fn a_continuously_ready_driver_still_waits_for_its_sinks_pending_finish() {
    let rows = Arc::new(AtomicUsize::new(0));
    let flushing = Arc::new(AtomicBool::new(true));
    let mut driver = Driver::new(
        9,
        vec![
            Box::new(Source::new(EndlessSource)),
            Box::new(Transform::hydrating(FlushingLimitSink {
                rows: Arc::clone(&rows),
                limit: 3,
                flushing: Arc::clone(&flushing),
                observable: Arc::new(Observable::new()),
            })),
        ],
        None,
        Vec::new(),
        Arc::new(RuntimeState::default()),
        Some((67_700, 65_570)),
    );

    // The source never runs dry, so nothing but the finished sink ends
    // the turn: it must end in PendingFinish, not Ready.
    assert!(matches!(
        driver.process(Duration::from_secs(5)),
        DriverState::PendingFinish
    ));
    assert_eq!(rows.load(Ordering::Acquire), 3);
    assert!(driver.pending_finish_wait_on_worker().unwrap().is_some());

    flushing.store(false, Ordering::Release);
    assert!(driver.pending_finish_wait_on_worker().unwrap().is_none());
    assert!(matches!(
        driver.process(Duration::from_secs(5)),
        DriverState::Finished
    ));
    assert_eq!(rows.load(Ordering::Acquire), 3, "no row after the limit");
}

#[test]
fn pending_work_that_ended_before_parking_goes_straight_back_to_a_worker() {
    let pending = Arc::new(AtomicBool::new(true));
    let rows = Arc::new(AtomicUsize::new(0));
    let runtime_state = Arc::new(RuntimeState::default());
    let mut driver = Driver::new(
        8,
        vec![
            Box::new(crate::exec::pipeline::shape::Source::new(DrainedSource)),
            Box::new(crate::exec::pipeline::shape::Transform::hydrating(
                CountingSink {
                    rows,
                    exit: Some((pending.clone(), Arc::new(Observable::new()))),
                },
            )),
        ],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((67_600, 65_560)),
    );
    assert!(matches!(
        driver.process(Duration::from_millis(10)),
        DriverState::PendingFinish
    ));
    // The work ends between the turn and parking, without a notification
    // the scheduler could still observe.
    pending.store(false, Ordering::Release);

    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());
    let task = DriverRunner::new(
        driver,
        DriverGroupCompletion::new(1, runtime_state.error_state()),
        Arc::new(TaskContext::new(
            None,
            runtime_state,
            Some((67_600, 65_560)),
            None,
            None,
            None,
        )),
        Duration::from_millis(10),
    );
    let mut slot = Some(task);
    assert!(scheduler.add_pending_finish(&mut slot).unwrap());
    assert!(slot.is_none(), "the original scheduler took the task");
    assert!(scheduler.blocked.lock().expect("blocked lock").is_empty());
    let mut task = executor
        .queue
        .lock()
        .expect("global executor queue lock")
        .pop_front()
        .expect("driver handed back to a worker");
    assert!(matches!(
        task.process_for_test(Duration::from_millis(10)),
        DriverState::Finished
    ));
}

#[test]
fn notification_delivery_is_deduplicated_state_blind_and_aba_safe() {
    let source_ready = Arc::new(AtomicBool::new(false));
    let poll_forbidden = Arc::new(AtomicBool::new(false));
    let use_second_observable = Arc::new(AtomicBool::new(false));
    let first_observable = Arc::new(Observable::try_bounded(1).unwrap());
    let second_observable = Arc::new(Observable::try_bounded(1).unwrap());
    let terminal_ready = Arc::new(AtomicBool::new(true));
    let terminal_observable = Arc::new(Observable::new());
    let runtime_state = Arc::new(RuntimeState::default());
    let driver = Driver::new(
        8,
        vec![
            Box::new(Source::new(ControlledDynamicSource {
                ready: Arc::clone(&source_ready),
                poll_forbidden: Arc::clone(&poll_forbidden),
                use_second_observable: Arc::clone(&use_second_observable),
                first_observable: Arc::clone(&first_observable),
                second_observable: Arc::clone(&second_observable),
            })),
            Box::new(Transform::hydrating(ControlledTerminalSink {
                ready: terminal_ready,
                observable: terminal_observable,
            })),
        ],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((72_100, 72_101)),
    );
    let task_ctx = Arc::new(TaskContext::new(
        None,
        runtime_state,
        Some((72_100, 72_101)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, task_ctx.runtime_state().error_state());
    let mut task = DriverRunner::new(
        driver,
        Arc::clone(&completion),
        task_ctx,
        Duration::from_millis(10),
    );
    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());

    let reason = match task.process_for_test(Duration::from_millis(10)) {
        DriverState::Blocked(reason @ BlockedReason::InputEmpty) => reason,
        state => panic!("expected input-empty block, got {state:?}"),
    };
    assert!(
        scheduler.add_blocked(task, reason).is_ok(),
        "frozen source observable is registrable"
    );
    assert!(
        first_observable.try_subscribe(Arc::new(|| {})).is_err(),
        "the active source owns the bounded subscription slot"
    );
    assert!(
        second_observable.try_subscribe(Arc::new(|| {})).is_ok(),
        "an inactive source has no subscription"
    );
    assert!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .is_empty(),
        "a stable blocked transition must remain parked until notification"
    );

    poll_forbidden.store(true, Ordering::Release);
    source_ready.store(true, Ordering::Release);
    first_observable.notify_observers();
    first_observable.notify_observers();
    assert_eq!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .len(),
        1,
        "duplicate notifications must coalesce by driver key"
    );
    let key = scheduler
        .reschedule_queue
        .lock()
        .expect("event scheduler queue lock")
        .queue
        .pop_front()
        .expect("source notification must wake the blocked driver");
    first_observable.notify_observers();
    {
        let state = scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock");
        assert!(
            state.queue.is_empty(),
            "a notification in the pop-to-remove gap must join the pending wake-up"
        );
        assert!(state.pending.contains_key(&key));
    }
    scheduler.try_schedule_key(key);

    assert!(
        scheduler
            .blocked
            .lock()
            .expect("event scheduler blocked lock")
            .is_empty()
    );
    assert_eq!(
        executor
            .queue
            .lock()
            .expect("global executor queue lock")
            .len(),
        1
    );

    let mut task = executor
        .queue
        .lock()
        .expect("global executor queue lock")
        .pop_front()
        .expect("woken task returns to its worker queue");
    poll_forbidden.store(false, Ordering::Release);
    source_ready.store(false, Ordering::Release);
    use_second_observable.store(true, Ordering::Release);
    second_observable.notify_observers();
    let reason = match task.process_for_test(Duration::from_millis(10)) {
        DriverState::Blocked(reason @ BlockedReason::InputEmpty) => reason,
        state => panic!("expected second input-empty block, got {state:?}"),
    };
    let (driver_event, consumed_generation, _) = task.blocked_observable_snapshot().unwrap();
    assert!(scheduler.add_blocked(task, reason).is_ok());
    assert!(
        first_observable.try_subscribe(Arc::new(|| {})).is_ok(),
        "switching source releases the old bounded slot"
    );
    assert!(
        second_observable.try_subscribe(Arc::new(|| {})).is_err(),
        "the current source has exactly one scoped subscription"
    );

    scheduler.enqueue_observable(key, &Arc::downgrade(&driver_event), consumed_generation);
    assert!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .is_empty(),
        "the generation consumed by the worker's block decision must be discarded"
    );

    first_observable.notify_observers();
    assert!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .is_empty(),
        "a stale observable identity must not wake a later block of the same driver key"
    );

    second_observable.notify_observers();
    assert_eq!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .queue
            .len(),
        1,
        "the current observable identity must wake the reblocked driver"
    );
}

#[test]
fn old_input_deadline_cannot_wake_a_later_output_full_block() {
    let source_ready = Arc::new(AtomicBool::new(false));
    let source_observable = Arc::new(Observable::new());
    let source_deadline = Arc::new(Mutex::new(Some(DriverBlockDeadline::new(
        Instant::now() + Duration::from_secs(30),
        1,
    ))));
    let terminal_ready = Arc::new(AtomicBool::new(false));
    let terminal_observable = Arc::new(Observable::new());
    let runtime_state = Arc::new(RuntimeState::default());
    let driver = Driver::new(
        19,
        vec![
            Box::new(Source::new(DeadlineSource {
                ready: Arc::clone(&source_ready),
                observable: Arc::clone(&source_observable),
                deadline: source_deadline,
            })),
            Box::new(Transform::hydrating(ControlledTerminalSink {
                ready: Arc::clone(&terminal_ready),
                observable: terminal_observable,
            })),
        ],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((93_001, 93_002)),
    );
    let task_ctx = Arc::new(TaskContext::new(
        None,
        runtime_state,
        Some((93_001, 93_002)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, task_ctx.runtime_state().error_state());
    let mut task = DriverRunner::new(
        driver,
        Arc::clone(&completion),
        task_ctx,
        Duration::from_millis(10),
    );
    let address = std::ptr::from_ref(&*task);
    let reason = match task.process_for_test(Duration::from_millis(10)) {
        DriverState::Blocked(reason @ BlockedReason::InputEmpty) => reason,
        state => panic!("expected input-empty block, got {state:?}"),
    };
    let scheduler = Arc::new(EventScheduler::new());
    let executor = Arc::new(ExecutorShared::new());
    assert!(scheduler.shared.set(Arc::clone(&executor)).is_ok());
    assert!(scheduler.add_blocked(task, reason).is_ok());
    let key = DriverKey::new(Some((93_001, 93_002)), 19);
    let old_epoch = scheduler
        .blocked
        .lock()
        .expect("event scheduler blocked lock")
        .get(&key)
        .expect("blocked input task")
        .block_epoch;

    source_ready.store(true, Ordering::Release);
    source_observable.notify_observers();
    let queued = scheduler
        .reschedule_queue
        .lock()
        .expect("event scheduler queue lock")
        .queue
        .pop_front()
        .expect("source wake");
    scheduler.try_schedule_key(queued);
    let mut task = executor
        .queue
        .lock()
        .expect("global executor queue lock")
        .pop_front()
        .expect("worker task");
    assert_eq!(address, std::ptr::from_ref(&*task));
    let reason = match task.process_for_test(Duration::from_millis(10)) {
        DriverState::Blocked(reason @ BlockedReason::OutputFull) => reason,
        state => panic!("expected output-full reblock, got {state:?}"),
    };
    assert!(scheduler.add_blocked(task, reason).is_ok());

    scheduler.enqueue_due_deadline(key, old_epoch, 1);
    let state = scheduler
        .reschedule_queue
        .lock()
        .expect("event scheduler queue lock");
    assert!(state.queue.is_empty());
    assert!(!state.deadlines.contains_key(&key));
    assert!(state.deadline_index.is_empty());
    drop(state);
    let mut returned = scheduler.shutdown_and_take_blocked();
    assert_eq!(returned.len(), 1);
    let task = returned.pop().unwrap();
    assert_eq!(address, std::ptr::from_ref(&*task));
    let task = scheduler
        .add_blocked(task, BlockedReason::OutputFull)
        .err()
        .unwrap();
    assert_eq!(address, std::ptr::from_ref(&*task));
    assert!(task.finish_due_to_abort().is_none());
}

#[test]
fn due_deadlines_preempt_a_continuously_ready_scheduler() {
    let now = Instant::now();
    let ready_key = DriverKey::new(Some((10, 11)), 1);
    let deadline_key = DriverKey::new(Some((12, 13)), 2);
    let mut scheduler_queue = RescheduleState::new();
    assert!(scheduler_queue.enqueue(ready_key));
    scheduler_queue.install_deadline(
        deadline_key,
        ScheduledDeadline {
            at: now,
            operator_token: 7,
            block_epoch: 9,
        },
    );
    assert_eq!(
        scheduler_queue.pop_wake(now),
        Some(SchedulerWake::Deadline(deadline_key, 9, 7)),
        "a fragment-local ready backlog must not starve its due deadline"
    );

    let ready_scheduler = Arc::new(EventScheduler::new());
    let deadline_scheduler = Arc::new(EventScheduler::new());
    let mut dispatcher_queue = EventDispatcherQueues::new();
    dispatcher_queue
        .registered
        .insert(1, Arc::downgrade(&ready_scheduler));
    dispatcher_queue
        .registered
        .insert(2, Arc::downgrade(&deadline_scheduler));
    assert!(dispatcher_queue.enqueue(1, Arc::downgrade(&ready_scheduler)));
    dispatcher_queue.update_deadline(2, Arc::downgrade(&deadline_scheduler), 1, Some(now));
    let selected = dispatcher_queue
        .pop_dispatchable(now)
        .expect("due scheduler is dispatchable");
    assert_eq!(selected.scheduler_id, 2);
    assert_eq!(
        dispatcher_queue
            .ready
            .front()
            .expect("ready scheduler remains queued")
            .scheduler_id,
        1,
        "a process-wide ready backlog must yield to a due deadline"
    );
}

#[test]
fn shutdown_interrupts_a_far_future_deadline_wait() {
    let source_ready = Arc::new(AtomicBool::new(false));
    let runtime_state = Arc::new(RuntimeState::default());
    let driver = Driver::new(
        20,
        vec![Box::new(Source::new(DeadlineSource {
            ready: source_ready,
            observable: Arc::new(Observable::new()),
            deadline: Arc::new(Mutex::new(Some(DriverBlockDeadline::new(
                Instant::now() + Duration::from_secs(30),
                1,
            )))),
        }))],
        None,
        Vec::new(),
        Arc::clone(&runtime_state),
        Some((93_011, 93_012)),
    );
    let task_ctx = Arc::new(TaskContext::new(
        None,
        runtime_state,
        Some((93_011, 93_012)),
        None,
        None,
        None,
    ));
    let completion = DriverGroupCompletion::new(1, task_ctx.runtime_state().error_state());
    let mut task = DriverRunner::new(
        driver,
        Arc::clone(&completion),
        task_ctx,
        Duration::from_millis(10),
    );
    let reason = match task.process_for_test(Duration::from_millis(10)) {
        DriverState::Blocked(reason @ BlockedReason::InputEmpty) => reason,
        state => panic!("expected input-empty block, got {state:?}"),
    };
    let scheduler = Arc::new(EventScheduler::new());
    let dispatcher = EventDispatcher::new();
    scheduler.attach_executor(Arc::new(ExecutorShared::new()), &dispatcher);
    assert!(scheduler.add_blocked(task, reason).is_ok());
    let scheduler_id = scheduler
        .dispatcher
        .get()
        .expect("scheduler registration")
        .id;
    let index_deadline = Instant::now() + Duration::from_secs(1);
    while !dispatcher
        .state
        .queues
        .lock()
        .expect("event dispatcher queue lock")
        .deadlines
        .contains_key(&scheduler_id)
        && Instant::now() < index_deadline
    {
        thread::yield_now();
    }
    let queues = dispatcher
        .state
        .queues
        .lock()
        .expect("event dispatcher queue lock");
    assert_eq!(queues.deadlines.len(), 1);
    assert_eq!(queues.deadline_index.len(), 1);
    drop(queues);

    let start = Instant::now();
    let drained = dispatcher.close_and_drain();
    assert!(start.elapsed() < Duration::from_secs(1));
    assert_eq!(drained.len(), 1);
    for task in drained {
        task.reject_due_to_executor_shutdown();
    }
    assert!(completion.stopped_fact().is_some());
    assert!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .deadlines
            .is_empty()
    );
    assert!(
        scheduler
            .reschedule_queue
            .lock()
            .expect("event scheduler queue lock")
            .deadline_index
            .is_empty()
    );
    assert_eq!(dispatcher.registered_scheduler_count(), 0);
    dispatcher.shutdown_and_join();
}

#[test]
fn dispatcher_visits_only_the_scheduler_that_was_marked_ready() {
    let dispatcher = EventDispatcher::new();
    let executor = Arc::new(ExecutorShared::new());
    let idle = (0..512)
        .map(|_| {
            let scheduler = Arc::new(EventScheduler::new());
            scheduler.attach_executor(Arc::clone(&executor), &dispatcher);
            scheduler
        })
        .collect::<Vec<_>>();
    let active = Arc::new(EventScheduler::new());
    active.attach_executor(executor, &dispatcher);

    active.enqueue(DriverKey::new(Some((9_001, 9_002)), 7));
    let deadline = Instant::now() + Duration::from_secs(1);
    while active.dispatch_invocations.load(Ordering::Acquire) == 0 && Instant::now() < deadline {
        thread::yield_now();
    }

    assert!(active.dispatch_invocations.load(Ordering::Acquire) > 0);
    assert!(
        idle.iter()
            .all(|scheduler| scheduler.dispatch_invocations.load(Ordering::Acquire) == 0),
        "idle schedulers must not be scanned when another scheduler wakes"
    );
    for scheduler in idle {
        scheduler.shutdown();
    }
    active.shutdown();
    dispatcher.shutdown_and_join();
}
