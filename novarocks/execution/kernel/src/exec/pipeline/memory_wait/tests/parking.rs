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

use super::fixtures::{TURN, WaitSource, memory_driver, memory_park, wait_until};
use crate::exec::pipeline::{
    driver::DriverState,
    global_driver_executor::{
        DriverGroupCompletion, DriverRunner, ExecutorShared, GlobalDriverExecutor,
    },
    operator::BlockedReason,
    schedule::event_scheduler::EventDispatcher,
    task_context::TaskContext,
};
use crate::runtime::{
    profile::Profiler,
    query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState,
    task::{ExecutionFailure, TaskCancelDetail},
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use std::sync::{Arc, atomic::Ordering};

// Observe the frozen decision before the scheduler borrows the driver's own
// endpoint. An owner event in that interval must invalidate the park.
#[test]
fn sole_memory_publication_between_freeze_and_park_is_delivered() {
    let state = Arc::new(RuntimeState::default());
    let key = (1, 1);
    let source = WaitSource::new(false);
    let mut driver = memory_driver(1, state.clone(), key, source.clone(), None);
    let (endpoint, observed, deadline) = memory_park(&mut driver);
    assert!(!Arc::ptr_eq(&endpoint, &source.event));
    assert_eq!(deadline, None);
    source.release();
    assert_ne!(endpoint.generation(), observed);

    let shared = Arc::new(ExecutorShared::new());
    let dispatcher = EventDispatcher::new();
    let context = Arc::new(TaskContext::new(None, state.clone(), Some(key), None, None));
    let scheduler = context.event_scheduler();
    scheduler.attach_executor(shared.clone(), &dispatcher);
    let runner = DriverRunner::new(
        driver,
        DriverGroupCompletion::new(1, state.error_state()),
        context,
        TURN,
    );
    assert!(scheduler.add_blocked(runner, BlockedReason::Memory).is_ok());
    wait_until(|| !shared.queue.lock().unwrap().is_empty());
    let mut ready = shared.queue.lock().unwrap().pop_front().unwrap();
    assert_eq!(ready.process_for_test(TURN), DriverState::Finished);
    assert!(
        ready
            .exit_step(&mut std::task::Context::from_waker(std::task::Waker::noop()))
            .is_ready()
    );
    assert_eq!(source.polls.load(Ordering::Acquire), 2);
    assert_eq!(source.event.num_observers(), 0);
    let _released = source.event.try_subscribe(Arc::new(|| {})).unwrap();
    assert!(dispatcher.close_and_drain().is_empty());
}

// One worker is sufficient to finish a different driver while the original
// remains parked. Exercise both wake sources against the same runtime path.
#[test]
fn memory_park_releases_worker_and_accepts_control_or_owner_wakeup() {
    let executor = GlobalDriverExecutor::new(1);
    for cancel in [false, true] {
        let key = (2, if cancel { 2 } else { 1 });
        let manager = LocalMemoryManager::for_worker(1 << 28, 1 << 27, 1 << 24).unwrap();
        let query = manager
            .open_query(ExternalRef::new(key.0 as u64, key.1 as u64), None)
            .unwrap();
        let scope = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(key.0, key.1), AttemptId::new(1).unwrap()).unwrap();
        let binding =
            QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
        let state = Arc::new(RuntimeState::default().with_query_memory(Some(binding)));
        let profile = Profiler::new("driver");
        let source = WaitSource::new(false);
        let driver = memory_driver(1, state.clone(), key, source.clone(), Some(&profile));
        let schedule = driver.schedule_state();
        let completion = DriverGroupCompletion::new(1, state.error_state());
        let context = Arc::new(TaskContext::new(None, state.clone(), Some(key), None, None));
        assert!(executor.submit(vec![DriverRunner::new(
            driver,
            completion.clone(),
            context,
            TURN,
        )]));
        wait_until(|| schedule.is_in_blocked());
        assert_eq!(source.polls.load(Ordering::Acquire), 1);
        assert!(scope.peak_bytes() >= 1 << 20);
        assert_eq!(scope.accounted_bytes(), 0);
        assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);

        let next_key = (key.0 + 1, key.1);
        let next_state = Arc::new(RuntimeState::default());
        let next_context = Arc::new(TaskContext::new(
            None,
            next_state.clone(),
            Some(next_key),
            None,
            None,
        ));
        let next_done = DriverGroupCompletion::new(1, next_state.error_state());
        assert!(executor.submit(vec![DriverRunner::new(
            memory_driver(2, next_state, next_key, WaitSource::new(true), None),
            next_done.clone(),
            next_context,
            TURN,
        )]));
        wait_until(|| next_done.stopped_fact().is_some());
        assert_eq!(next_done.conclusion(), Some(Ok(())));
        assert!(schedule.is_in_blocked());
        assert_eq!(source.polls.load(Ordering::Acquire), 1);

        let failure: ExecutionFailure =
            TaskCancelDetail::new("cancel parked memory requester").into();
        if cancel {
            state.error_state().set_error(failure.clone());
        } else {
            source.release();
        }
        wait_until(|| completion.stopped_fact().is_some());
        assert!(!schedule.is_in_blocked());
        if cancel {
            let observed = completion.stopped_fact().unwrap().conclusion().unwrap_err();
            assert!(observed.same_occurrence(&failure));
            assert_eq!(source.polls.load(Ordering::Acquire), 1);
        } else {
            assert_eq!(completion.conclusion(), Some(Ok(())));
            assert_eq!(source.polls.load(Ordering::Acquire), 2);
        }
        let blocked = profile.counter_value("DriverMemoryWaitTime").unwrap();
        assert!(blocked > 0);
        assert_eq!(profile.counter_value("DriverBlockedTime"), Some(blocked));
        assert_eq!(profile.counter_value("DriverInputEmptyTime"), Some(0));
        assert_eq!(profile.counter_value("DriverOutputFullTime"), Some(0));
        assert_eq!(source.event.num_observers(), 0);
        let _released = source.event.try_subscribe(Arc::new(|| {})).unwrap();
    }
    executor.shutdown().unwrap();
}

use crate::exec::pipeline::{
    driver::{BEFORE_MEMORY_UNBIND, Driver},
    driver_step::DriverStep,
    operator::OperatorLifecycle,
    operator_factory::OperatorFactory,
    shape::{Source, SourceDrain, SourceKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::{
    execution_runtime::{ExecutionRuntime, component_worker_runtime, test_execution_function_set},
    node_memory::PoolNotificationPump,
    task::ExecutionResult,
};
use novarocks_memory::{MemoryGrowth, MemoryTrackingContext};
use std::sync::atomic::AtomicUsize;

pub(super) const MIB: u64 = 1024 * 1024;
pub(super) const KEY: (i64, i64) = (37, 4);

pub(crate) struct PressureTask {
    pub(crate) runtime: Arc<ExecutionRuntime>,
    pub(crate) state: Arc<RuntimeState>,
    pub(crate) task: MemoryTrackingContext,
    pub(crate) pump: PoolNotificationPump,
}

impl PressureTask {
    pub(crate) fn new(limit: u64) -> Self {
        let (runtime, manager, pump) = component_worker_runtime(test_execution_function_set());
        let id = QueryId::new(37, 3);
        let query = manager
            .open_query(ExternalRef::new(37, 3), Some(limit))
            .unwrap();
        let task = query
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let execution = QueryExecutionId::new(id, AttemptId::new(1).unwrap()).unwrap();
        let binding =
            QueryMemoryBinding::for_worker_context(execution, &manager, task.clone()).unwrap();
        let state = Arc::new(
            RuntimeState::for_local_execution(None, None, Some(id), None, Some(runtime.clone()))
                .with_query_memory(Some(binding)),
        );
        Self {
            runtime,
            state,
            task,
            pump,
        }
    }

    pub(super) fn context(&self) -> Arc<TaskContext> {
        Arc::new(TaskContext::new(
            None,
            self.state.clone(),
            Some(KEY),
            None,
            None,
        ))
    }

    pub(super) fn driver(&self, id: i32, source: PostingSource) -> Driver {
        Driver::new(
            id,
            vec![
                Box::new(Source::new(source)),
                crate::exec::operators::NoopSinkOperatorFactory::new().create(1, 0),
            ],
            None,
            Vec::new(),
            self.state.clone(),
            Some(KEY),
        )
    }
}

pub(super) struct PostingSource {
    growth: MemoryGrowth,
    bytes: u64,
    pub(super) polls: Arc<AtomicUsize>,
    before_boundary: Option<Box<dyn FnOnce() + Send>>,
    on_drain: Option<Box<dyn FnOnce() + Send>>,
    input: Option<Arc<WaitSource>>,
}

impl PostingSource {
    pub(super) fn new(task: &MemoryTrackingContext, bytes: u64) -> Self {
        Self {
            growth: task.growth(),
            bytes,
            polls: Arc::new(AtomicUsize::new(0)),
            before_boundary: None,
            on_drain: None,
            input: None,
        }
    }
}

impl OperatorLifecycle for PostingSource {
    fn name(&self) -> &str {
        "POOL_PRESSURE_SOURCE"
    }
}

impl SourceKernel for PostingSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let next = if self.polls.fetch_add(1, Ordering::AcqRel) == 0 {
            self.growth.set_bytes(self.bytes).unwrap();
            if let Some(publish) = self.before_boundary.take() {
                publish();
            }
            NextStep::Runnable
        } else {
            NextStep::Finished
        };
        Ok(StepResult::new(None, next, 0))
    }

    fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
        if let Some(publish) = self.on_drain.take() {
            publish();
        }
        if let Some(input) = &self.input {
            let observed_generation = input.event.generation();
            if !input.ready.load(Ordering::Acquire) {
                return Ok(SourceDrain::Wait {
                    fact: crate::exec::pipeline::step::WaitFact {
                        reason: crate::exec::pipeline::step::WaitReason::Input,
                        observable: input.event.clone(),
                        observed_generation,
                        deadline: None,
                    },
                    retained_work: false,
                });
            }
        }
        Ok(SourceDrain::Intake)
    }
}

#[derive(Clone, Copy)]
enum ReleasePoint {
    BeforeSubscription,
    Draining,
    Unbinding,
    BeforeInstall,
    Parked,
}

#[test]
fn last_refund_or_expansion_survives_every_driver_handoff() {
    use ReleasePoint::*;

    for expansion in [false, true] {
        for point in [
            BeforeSubscription,
            Draining,
            Unbinding,
            BeforeInstall,
            Parked,
        ] {
            let fixture = PressureTask::new(8 * MIB);
            let pool = fixture.task.query().pool();
            pool.publish_capacity_bytes(2 * MIB);
            let mut held = fixture.task.growth();
            held.set_bytes(MIB).unwrap();
            let task = fixture.task.clone();
            let release: Box<dyn FnOnce() + Send> = if expansion {
                Box::new(move || task.query().pool().publish_capacity_bytes(2 * MIB + 1))
            } else {
                // Only this one byte can turn the exact fill into spare capacity.
                // Keep the remaining balance alive outside the callback.
                let mut last = task.growth();
                held.set_bytes(MIB - 1).unwrap();
                last.set_bytes(1).unwrap();
                Box::new(move || drop(last))
            };
            let mut release = Some(release);
            let mut source = PostingSource::new(&fixture.task, MIB);
            let polls = source.polls.clone();
            match point {
                BeforeSubscription => source.before_boundary = release.take(),
                Draining => source.on_drain = release.take(),
                Unbinding => BEFORE_MEMORY_UNBIND.with(|slot| {
                    let publish = release.take().unwrap();
                    *slot.borrow_mut() = Some(publish);
                }),
                BeforeInstall | Parked => {}
            }
            let mut driver = fixture.driver(1, source);
            match point {
                BeforeSubscription | Draining | Unbinding => {
                    // No notification pump runs until the original driver has
                    // rechecked on its own thread.
                    let mut result = driver.process(TURN);
                    if result == DriverState::Ready {
                        driver.set_ready();
                        result = driver.process(TURN);
                    }
                    assert_eq!(result, DriverState::Finished);
                    drop(driver);
                }
                BeforeInstall | Parked => {
                    let (endpoint, generation, deadline) = memory_park(&mut driver);
                    assert_eq!(deadline, None);
                    assert_eq!(polls.load(Ordering::Acquire), 1);
                    assert!(pool.is_full());
                    let schedule = driver.schedule_state();
                    let shared = Arc::new(ExecutorShared::new());
                    let dispatcher = EventDispatcher::new();
                    let context = fixture.context();
                    let scheduler = context.event_scheduler();
                    scheduler.attach_executor(shared.clone(), &dispatcher);
                    let completion = DriverGroupCompletion::new(1, fixture.state.error_state());
                    let runner = DriverRunner::new(driver, completion.clone(), context, TURN);
                    if matches!(point, BeforeInstall) {
                        release.take().unwrap()();
                        fixture.pump.dispatch();
                        assert_ne!(endpoint.generation(), generation);
                    }
                    assert!(scheduler.add_blocked(runner, BlockedReason::Memory).is_ok());
                    if matches!(point, Parked) {
                        wait_until(|| schedule.is_in_blocked());
                        release.take().unwrap()();
                        fixture.pump.dispatch();
                    }
                    wait_until(|| !shared.queue.lock().unwrap().is_empty());
                    let mut ready = shared.queue.lock().unwrap().pop_front().unwrap();
                    assert_eq!(ready.process_for_test(TURN), DriverState::Finished);
                    assert!(
                        ready
                            .exit_step(
                                &mut std::task::Context::from_waker(std::task::Waker::noop())
                            )
                            .is_ready()
                    );
                    assert_eq!(completion.conclusion(), Some(Ok(())));
                    assert!(dispatcher.close_and_drain().is_empty());
                }
            }
            assert_eq!(polls.load(Ordering::Acquire), 2);
            assert!(fixture.runtime.node_memory().waits().is_empty());
            drop(held);
            assert_eq!(pool.accounted_bytes(), 0);
            fixture.runtime.shutdown_driver_execution().unwrap();
        }
    }
}

#[test]
fn a_recovered_pool_that_fills_again_keeps_the_original_intake_closed() {
    let fixture = PressureTask::new(8 * MIB);
    let pool = fixture.task.query().pool();
    pool.publish_capacity_bytes(MIB);
    let source = PostingSource::new(&fixture.task, MIB);
    let polls = source.polls.clone();
    let mut driver = fixture.driver(1, source);
    let (endpoint, generation, _) = memory_park(&mut driver);
    driver.begin_memory_park();
    pool.publish_capacity_bytes(MIB + 1);
    fixture.pump.dispatch();
    assert_ne!(endpoint.generation(), generation);
    pool.publish_capacity_bytes(MIB);
    driver.set_ready();
    let (endpoint, generation, _) = memory_park(&mut driver);
    driver.begin_memory_park();
    assert_eq!(polls.load(Ordering::Acquire), 1);
    pool.publish_capacity_bytes(MIB + 1);
    fixture.pump.dispatch();
    assert_ne!(endpoint.generation(), generation);
    driver.set_ready();
    assert_eq!(driver.process(TURN), DriverState::Finished);
    assert_eq!(polls.load(Ordering::Acquire), 2);
    let stats = fixture.runtime.node_memory().parking_stats();
    assert_eq!(
        (stats.count, stats.active, stats.capacity, stats.control),
        (2, 0, 2, 0)
    );
    drop(driver);
    assert!(fixture.runtime.node_memory().waits().is_empty());
    fixture.runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn input_publication_while_restricted_rechecks_then_parks_until_control_stops_the_driver() {
    let fixture = PressureTask::new(8 * MIB);
    let pool = fixture.task.query().pool();
    pool.publish_capacity_bytes(MIB);
    let input = WaitSource::new(false);
    let mut source = PostingSource::new(&fixture.task, MIB);
    source.input = Some(input.clone());
    let polls = source.polls.clone();
    let mut driver = fixture.driver(1, source);
    let (endpoint, generation, _) = memory_park(&mut driver);
    input.release();
    assert_ne!(endpoint.generation(), generation);
    driver.set_ready();
    let _park = memory_park(&mut driver);
    assert_eq!(polls.load(Ordering::Acquire), 1);
    assert_eq!(input.event.num_observers(), 0);
    let schedule = driver.schedule_state();
    let completion = DriverGroupCompletion::new(1, fixture.state.error_state());
    let executor = GlobalDriverExecutor::new(1);
    assert!(executor.submit(vec![DriverRunner::new(
        driver,
        completion.clone(),
        fixture.context(),
        TURN,
    )]));
    wait_until(|| schedule.is_in_blocked());
    let stop: ExecutionFailure = TaskCancelDetail::new("cancel restricted intake").into();
    fixture.state.error_state().set_error(stop.clone());
    wait_until(|| completion.stopped_fact().is_some());
    let failure = completion.stopped_fact().unwrap().conclusion().unwrap_err();
    assert!(failure.same_occurrence(&stop));
    assert_eq!(polls.load(Ordering::Acquire), 1);
    executor.shutdown().unwrap();
    assert!(fixture.runtime.node_memory().waits().is_empty());
    assert_eq!(pool.accounted_bytes(), 0);
    fixture.runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn memory_park_attributes_the_original_task_publication_once() {
    // Refund one byte. At the lower capacity the pool remains exactly full,
    // but this Task has recovered its guarantee. At the higher one both
    // signals are present in the same dispatch.
    for still_full in [true, false] {
        let fixture = PressureTask::new(8 * MIB);
        let pool = fixture.task.query().pool();
        pool.publish_capacity_bytes(MIB - u64::from(still_full));
        let mut last = fixture.task.growth();
        last.set_bytes(1).unwrap();
        let mut driver = fixture.driver(1, PostingSource::new(&fixture.task, MIB - 1));
        let (endpoint, generation, _) = memory_park(&mut driver);
        driver.begin_memory_park();
        let node = fixture.runtime.node_memory();
        assert_eq!(node.parking_stats().active, 1);
        drop(last);
        fixture.pump.dispatch();
        assert_ne!(endpoint.generation(), generation);
        assert_eq!(pool.is_full(), still_full);
        driver.set_ready();
        driver.set_ready();
        let stats = node.parking_stats();
        assert_eq!(
            (stats.active, stats.count, stats.control, stats.capacity),
            (0, 1, 0, 0)
        );
        assert_eq!(stats.guarantee, u64::from(still_full));
        assert_eq!(stats.other, u64::from(!still_full));
        assert_eq!(driver.process(TURN), DriverState::Finished);
        drop(driver);
        fixture.runtime.shutdown_driver_execution().unwrap();
    }
}

#[test]
fn memory_park_does_not_infer_control_from_a_shared_endpoint() {
    #[derive(Clone, Copy)]
    enum Signal {
        Control,
        Shared,
        Data,
        Both,
        Missing,
        Retire,
    }
    use Signal::*;
    for signal in [Control, Shared, Data, Both, Missing, Retire] {
        let fixture = PressureTask::new(8 * MIB);
        let pool = fixture.task.query().pool();
        pool.publish_capacity_bytes(MIB);
        let control = fixture.state.error_state().stop_observable();
        let mut input = WaitSource::new(false);
        if matches!(signal, Shared) {
            Arc::get_mut(&mut input).unwrap().event = control.clone();
        }
        let mut source = PostingSource::new(&fixture.task, MIB);
        source.input = Some(input.clone());
        let mut driver = fixture.driver(1, source);
        let (endpoint, generation, _) = memory_park(&mut driver);
        driver.begin_memory_park();
        match signal {
            Control | Shared => control.notify_observers(),
            Data => input.release(),
            Both => {
                control.notify_observers();
                pool.publish_capacity_bytes(MIB + 1);
                fixture.pump.dispatch();
            }
            Missing => endpoint.notify_observers(),
            Retire => {}
        }
        if !matches!(signal, Retire) {
            assert_ne!(endpoint.generation(), generation);
            driver.set_ready();
        }
        drop(driver);
        let stats = fixture.runtime.node_memory().parking_stats();
        assert_eq!(
            (stats.count, stats.active, stats.capacity, stats.guarantee),
            (1, 0, 0, 0)
        );
        assert_eq!(stats.control, u64::from(matches!(signal, Control)));
        assert_eq!(stats.abandoned, u64::from(matches!(signal, Retire)));
        assert_eq!(stats.other, u64::from(!matches!(signal, Control | Retire)));
        fixture.runtime.shutdown_driver_execution().unwrap();
    }
}

impl PressureTask {
    pub(crate) fn growth_step<T>(&self, run: impl FnOnce(&mut DriverStep<'_>) -> T) -> T {
        use crate::exec::pipeline::driver_step::DriverTurn;
        let mut turn = DriverTurn::new(std::num::NonZeroU64::MIN);
        turn.bind_runtime(self.state.clone());
        let error = self.state.error_state();
        self.task
            .run_with_boundaries(|_| {
                let mut conversions = Default::default();
                let mut step = DriverStep::new(&error, &mut turn, &mut conversions)
                    .with_memory_context(Some(&self.task));
                run(&mut step)
            })
            .unwrap()
    }
}

#[test]
fn stage_growth_rechecks_the_original_wait_and_refunds_on_abandonment() {
    use crate::exec::pipeline::driver_step::PendingGrowth;
    let fixture = PressureTask::new(8 * MIB);
    let pool = fixture.task.query().pool();
    let stage = fixture.task.open_child("HashBuilderOperator").unwrap();
    for abandon in [true, false] {
        pool.publish_capacity_bytes(MIB);
        let mut growth = fixture.growth_step(|ctx| {
            let mut growth = PendingGrowth::post(&stage, MIB).unwrap();
            assert!(growth.poll(ctx).unwrap().is_some());
            growth
        });
        fixture.growth_step(|ctx| assert!(growth.poll(ctx).unwrap().is_some()));
        assert_eq!(pool.outstanding_growth_bytes(), MIB);
        assert_eq!(stage.peak_bytes(), MIB);
        if abandon {
            drop(growth);
        } else {
            pool.publish_capacity_bytes(MIB + 1);
            fixture.pump.dispatch();
            fixture.growth_step(|ctx| assert!(growth.poll(ctx).unwrap().is_none()));
            growth.finish(|| Ok(())).unwrap();
        }
        assert_eq!(pool.outstanding_growth_bytes(), 0);
        assert_eq!(fixture.task.accounted_bytes(), 0);
    }
    fixture.runtime.shutdown_driver_execution().unwrap();
}
