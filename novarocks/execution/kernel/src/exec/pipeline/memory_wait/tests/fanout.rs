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

use super::fixtures::{TURN, wait_until};
use crate::{
    exec::{
        chunk::Chunk,
        pipeline::{
            driver::Driver,
            driver_step::DriverStep,
            global_driver_executor::{DriverGroupCompletion, DriverRunner, GlobalDriverExecutor},
            input::{AcceptedInput, RawInput},
            operator::{DriverBlockDeadline, OperatorLifecycle},
            shape::{
                Source, SourceKernel, StepOperator,
                fanout::{
                    Fanout,
                    test_support::{
                        CopyRouter, Probe, context, prepare, prepare_on, sink, typed_i32,
                        until_wait_or_input,
                    },
                },
            },
            step::{AdmissionNext, InputResult, NextStep, StepResult, WaitFact, WaitReason},
            task_context::TaskContext,
        },
    },
    runtime::{
        observable::Observable,
        runtime_state::RuntimeState,
        task::{ExecutionResult, TaskCancelDetail},
    },
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy)]
enum WaitAt {
    Admission,
    Continuation,
}

struct BranchProbe {
    ready: AtomicBool,
    event: Arc<Observable>,
    pushes: AtomicUsize,
    consumed: AtomicUsize,
    reason: WaitReason,
    deadline: Option<DriverBlockDeadline>,
}

impl BranchProbe {
    fn new(reason: WaitReason, deadline: Option<DriverBlockDeadline>) -> Arc<Self> {
        Arc::new(Self {
            ready: AtomicBool::new(false),
            event: Arc::new(Observable::try_bounded(1).unwrap()),
            pushes: AtomicUsize::new(0),
            consumed: AtomicUsize::new(0),
            reason,
            deadline,
        })
    }

    fn wait(&self) -> WaitFact {
        WaitFact {
            reason: self.reason,
            observable: self.event.clone(),
            observed_generation: self.event.generation(),
            deadline: self.deadline,
        }
    }

    fn ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
            || self
                .deadline
                .is_some_and(|deadline| Instant::now() >= deadline.at())
    }

    fn release(&self) {
        self.ready.store(true, Ordering::Release);
        self.event.notify_observers();
    }
}

struct WaitingBranch {
    at: WaitAt,
    probe: Arc<BranchProbe>,
    accepted: Option<AcceptedInput>,
    finishing: bool,
}

impl WaitingBranch {
    fn new(at: WaitAt, probe: Arc<BranchProbe>) -> Self {
        Self {
            at,
            probe,
            accepted: None,
            finishing: false,
        }
    }
}

impl OperatorLifecycle for WaitingBranch {
    fn name(&self) -> &str {
        "FANOUT_FUNDING_FIXTURE"
    }
}

impl StepOperator for WaitingBranch {
    fn initial_step(&self) -> NextStep {
        NextStep::NeedInput
    }

    fn try_push(&mut self, _: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        self.probe.pushes.fetch_add(1, Ordering::AcqRel);
        let wait = self.probe.wait();
        let ready = self.probe.ready();
        if matches!(self.at, WaitAt::Admission) && !ready {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::Wait(wait),
            };
        }
        assert!(self.accepted.is_none());
        self.accepted = Some(input.accept());
        let next = if ready {
            NextStep::Runnable
        } else {
            NextStep::Wait(wait)
        };
        InputResult::Accepted(Ok(StepResult::new(None, next, 0)))
    }

    fn drive(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if self.finishing && self.accepted.is_none() {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        let wait = self.probe.wait();
        if !self.probe.ready() {
            return Ok(StepResult::new(None, NextStep::Wait(wait), 0));
        }
        drop(
            self.accepted
                .take()
                .expect("continuation still owns its raw value"),
        );
        self.probe.consumed.fetch_add(1, Ordering::AcqRel);
        let next = if self.finishing {
            NextStep::Finished
        } else {
            NextStep::NeedInput
        };
        Ok(StepResult::new(None, next, 0))
    }

    fn finish(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<()> {
        self.finishing = true;
        Ok(())
    }
}

fn assert_branch_wait(
    next: NextStep,
    reason: WaitReason,
    deadline: Option<DriverBlockDeadline>,
) -> WaitFact {
    let NextStep::Wait(wait) = next else {
        panic!("expected composite wait, observed {next:?}");
    };
    assert_eq!(wait.reason, reason);
    assert_eq!(wait.deadline, deadline);
    wait
}

// Inspect the production shape's wait on both its outbound step and a new
// inbound delivery. The first child keeps the original raw/accepted owner;
// a runnable sibling must drain before the shape reports that it is parked.
#[test]
fn fanout_keeps_the_memory_reason_and_an_independent_siblings_deadline() {
    for at in [WaitAt::Admission, WaitAt::Continuation] {
        let memory = BranchProbe::new(WaitReason::Memory, None);
        let deadline = DriverBlockDeadline::new(Instant::now() + Duration::from_secs(60), 5);
        let later = DriverBlockDeadline::new(deadline.at() + Duration::from_secs(60), 6);
        let input = BranchProbe::new(WaitReason::Input, Some(deadline));
        let output = BranchProbe::new(WaitReason::Output, Some(later));
        let runnable = Probe::new(true);
        let mut fanout = Fanout::new(
            "memory wait".into(),
            vec![
                Box::new(WaitingBranch::new(at, memory.clone())),
                Box::new(WaitingBranch::new(WaitAt::Continuation, input.clone())),
                Box::new(WaitingBranch::new(WaitAt::Continuation, output.clone())),
                sink(runnable.clone()),
            ],
            CopyRouter(4),
            None,
        );
        prepare(&mut fanout);
        assert!(matches!(
            until_wait_or_input(&mut fanout),
            NextStep::NeedInput
        ));
        assert!(matches!(
            context(|ctx| fanout.try_push(ctx, RawInput::for_test(typed_i32(vec![7, 8])))),
            InputResult::Accepted(Ok(_))
        ));
        let wait = assert_branch_wait(
            until_wait_or_input(&mut fanout),
            WaitReason::Memory,
            Some(deadline),
        );
        assert_eq!(*runnable.rows.lock().unwrap(), [7, 8]);
        assert_eq!(memory.pushes.load(Ordering::Acquire), 1);
        assert_eq!(memory.consumed.load(Ordering::Acquire), 0);
        assert_eq!(input.consumed.load(Ordering::Acquire), 0);
        assert_eq!(output.consumed.load(Ordering::Acquire), 0);
        let InputResult::Deferred {
            next: AdmissionNext::Wait(admission),
            ..
        } = context(|ctx| fanout.try_push(ctx, RawInput::for_test(typed_i32(vec![9]))))
        else {
            panic!("the incoming raw value was not deferred");
        };
        assert_eq!(admission.reason, wait.reason);
        assert_eq!(admission.deadline, wait.deadline);
        assert!(Arc::ptr_eq(&admission.observable, &wait.observable));
        assert!(!Arc::ptr_eq(&wait.observable, &memory.event));
        assert!(!Arc::ptr_eq(&wait.observable, &input.event));
        assert!(!Arc::ptr_eq(&wait.observable, &output.event));

        memory.release();
        assert!(wait.is_ready());
        let wait = assert_branch_wait(
            until_wait_or_input(&mut fanout),
            WaitReason::Output,
            Some(deadline),
        );
        assert_eq!(memory.consumed.load(Ordering::Acquire), 1);
        assert_eq!(
            memory.pushes.load(Ordering::Acquire),
            if matches!(at, WaitAt::Admission) {
                2
            } else {
                1
            }
        );
        let _released = memory.event.try_subscribe(Arc::new(|| {})).unwrap();
        input.release();
        assert!(wait.is_ready());
        let wait = assert_branch_wait(
            until_wait_or_input(&mut fanout),
            WaitReason::Output,
            Some(later),
        );
        assert_eq!(input.consumed.load(Ordering::Acquire), 1);
        output.release();
        assert!(wait.is_ready());
        assert!(matches!(
            until_wait_or_input(&mut fanout),
            NextStep::NeedInput
        ));
        assert_eq!(output.consumed.load(Ordering::Acquire), 1);
    }
}

struct SinglePage {
    page: Option<Chunk>,
    event: Arc<Observable>,
}

impl OperatorLifecycle for SinglePage {
    fn name(&self) -> &str {
        "FANOUT_ONE_PAGE_FIXTURE"
    }
}

impl SourceKernel for SinglePage {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        Ok(StepResult::new(
            self.page.take(),
            NextStep::Wait(WaitFact {
                reason: WaitReason::Input,
                observable: self.event.clone(),
                observed_generation: self.event.generation(),
                deadline: None,
            }),
            0,
        ))
    }
}

// No owner publishes another event. The real scheduler must wake the driver
// on the sibling's deadline while it still has an unresolved memory wait.
#[test]
fn fanout_sibling_deadline_wakes_a_memory_park_in_the_executor() {
    let state = Arc::new(RuntimeState::default());
    let key = (4, 1);
    let memory = BranchProbe::new(WaitReason::Memory, None);
    let deadline = DriverBlockDeadline::new(Instant::now() + Duration::from_secs(2), 1);
    let timed = BranchProbe::new(WaitReason::Output, Some(deadline));
    let mut fanout = Fanout::new(
        "fanout timed recheck".into(),
        vec![
            Box::new(WaitingBranch::new(WaitAt::Admission, memory.clone())),
            Box::new(WaitingBranch::new(WaitAt::Continuation, timed.clone())),
        ],
        CopyRouter(2),
        None,
    );
    prepare_on(&mut fanout, &state);
    let mut driver = Driver::new(
        1,
        vec![
            Box::new(Source::new(SinglePage {
                page: Some(typed_i32(vec![7, 8])),
                event: Arc::new(Observable::new()),
            })),
            Box::new(fanout),
        ],
        None,
        Vec::new(),
        state.clone(),
        Some(key),
    );
    let (_, _, recheck) = super::fixtures::memory_park(&mut driver);
    assert_eq!(recheck, Some(deadline));
    let schedule = driver.schedule_state();
    let completion = DriverGroupCompletion::new(1, state.error_state());
    let context = Arc::new(TaskContext::new(None, state.clone(), Some(key), None, None));
    let executor = GlobalDriverExecutor::new(1);
    assert!(executor.submit(vec![DriverRunner::new(
        driver,
        completion.clone(),
        context,
        TURN
    )]));
    wait_until(|| schedule.is_in_blocked());
    assert!(Instant::now() < deadline.at());
    wait_until(|| timed.consumed.load(Ordering::Acquire) == 1);
    assert!(Instant::now() >= deadline.at());
    assert_eq!(memory.event.generation(), 0);
    assert_eq!(memory.consumed.load(Ordering::Acquire), 0);
    state
        .error_state()
        .set_error(TaskCancelDetail::new("end timer fixture"));
    wait_until(|| completion.stopped_fact().is_some());
    executor.shutdown().unwrap();
}

#[test]
fn only_the_recovered_task_wakes_when_the_pool_remains_full() {
    use super::parking::{MIB, PostingSource, PressureTask};
    use crate::exec::pipeline::{
        driver::DriverState, global_driver_executor::ExecutorShared, operator::BlockedReason,
        schedule::event_scheduler::EventDispatcher,
    };
    use novarocks_memory::{MemoryConsumer, attribution::AttributingAllocator};
    use std::alloc::{GlobalAlloc, Layout, System};

    for transfer in [false, true] {
        let fixture = PressureTask::new(8 * MIB);
        let node = fixture.runtime.node_memory();
        let pool = fixture.task.query().pool();
        pool.publish_capacity_bytes(MIB);
        let mut base = fixture.task.growth();
        base.set_bytes(MIB / 2).unwrap();
        let child = fixture.task.open_child("Aggregation").unwrap();
        let layout = Layout::from_size_align(MIB as usize / 2 - 8, 8).unwrap();
        let allocator = AttributingAllocator::new(System);
        // SAFETY: the fixture owns the live child block until the matching
        // release, either on the open route or after transfer to residual.
        let block = child.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        assert!(!block.is_null());
        let peer = fixture.task.open_peer(MemoryConsumer::Stage(1)).unwrap();
        let mut other = peer.growth();
        other.set_bytes(5 * MIB / 4).unwrap();
        let buffer = node.watch_pool_decrease().unwrap();
        let shared_signal = buffer.notification();
        let callbacks = Arc::new(AtomicUsize::new(0));
        let mut observers = Vec::new();
        let mut polls = Vec::new();
        let mut schedules = Vec::new();
        let shared = Arc::new(ExecutorShared::new());
        let dispatcher = EventDispatcher::new();
        let context = fixture.context();
        let scheduler = context.event_scheduler();
        scheduler.attach_executor(shared.clone(), &dispatcher);
        let completion = DriverGroupCompletion::new(2, fixture.state.error_state());
        for id in [1, 2] {
            let source = PostingSource::new(&fixture.task, MIB / 8);
            polls.push(source.polls.clone());
            let mut driver = fixture.driver(id, source);
            let (endpoint, _, _) = super::fixtures::memory_park(&mut driver);
            observers.push(endpoint.subscribe(Arc::new({
                let callbacks = callbacks.clone();
                move || {
                    callbacks.fetch_add(1, Ordering::AcqRel);
                }
            })));
            schedules.push(driver.schedule_state());
            let runner = DriverRunner::new(driver, completion.clone(), context.clone(), TURN);
            assert!(scheduler.add_blocked(runner, BlockedReason::Memory).is_ok());
        }
        assert_eq!(fixture.task.accounted_bytes(), 5 * MIB as i64 / 4);
        let original = node.waits();
        assert_eq!(original.len(), 2);
        for refund in [64 * 1024, MIB / 2] {
            for _ in 0..4 {
                let version = pool.decrease_version();
                other.set_bytes(5 * MIB / 4 - refund).unwrap();
                assert!(pool.decrease_version() > version);
                fixture.pump.dispatch();
                assert!(pool.is_full());
                assert_eq!(callbacks.load(Ordering::Acquire), 0);
                assert!(schedules.iter().all(|schedule| schedule.is_in_blocked()));
                assert_eq!(node.waits(), original);
                assert!(!shared_signal.is_ready());
                other.set_bytes(5 * MIB / 4).unwrap();
            }
        }
        let before = pool.accounted_bytes();
        if transfer {
            drop(child);
            assert_eq!(pool.accounted_bytes(), before);
            assert_eq!(pool.residual_bytes(), MIB as i64 / 2);
        } else {
            unsafe { allocator.dealloc(block, layout) };
            assert_eq!(pool.accounted_bytes(), before - MIB as i64 / 2);
        }
        assert_eq!(fixture.task.accounted_bytes(), 3 * MIB as i64 / 4);
        assert!(pool.is_full());
        fixture.pump.dispatch();
        assert_eq!(callbacks.load(Ordering::Acquire), 2);
        assert!(!shared_signal.is_ready());
        wait_until(|| shared.queue.lock().unwrap().len() == 2);
        for _ in 0..2 {
            let mut ready = shared.queue.lock().unwrap().pop_front().unwrap();
            assert_eq!(ready.process_for_test(TURN), DriverState::Finished);
            assert!(
                ready
                    .exit_step(&mut std::task::Context::from_waker(std::task::Waker::noop()))
                    .is_ready()
            );
        }
        assert_eq!(completion.conclusion(), Some(Ok(())));
        assert!(polls.iter().all(|seen| seen.load(Ordering::Acquire) == 2));
        assert!(node.waits().is_empty());
        assert!(dispatcher.close_and_drain().is_empty());
        if transfer {
            unsafe { allocator.dealloc(block, layout) };
            assert_eq!(pool.residual_bytes(), 0);
        }
        drop((base, other));
        assert_eq!(pool.accounted_bytes(), 0);
        fixture.runtime.shutdown_driver_execution().unwrap();
    }
}
