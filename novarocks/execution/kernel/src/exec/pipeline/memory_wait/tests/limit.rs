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

use super::fixtures::TURN;
use crate::exec::pipeline::{
    driver::{Driver, DriverState},
    driver_step::DriverStep,
    operator::OperatorLifecycle,
    operator_factory::OperatorFactory,
    shape::{ControlStep, Source, SourceKernel},
    step::{NextStep, StepResult},
};
use crate::runtime::{
    execution_runtime::test_execution_runtime, query_memory::QueryMemoryBinding,
    runtime_state::RuntimeState, task::ExecutionResult,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_failure_types::FailureProjection;
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::{AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer};
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct LimitSource {
    control_calls: Arc<AtomicUsize>,
    data_calls: Arc<AtomicUsize>,
}

impl OperatorLifecycle for LimitSource {
    fn name(&self) -> &str {
        "STEP_BOUNDARY_LIMIT_SOURCE"
    }
}

impl SourceKernel for LimitSource {
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if !ctx.take_control_visit() {
            return Ok(ControlStep::PagePending);
        }
        self.control_calls.fetch_add(1, Ordering::Relaxed);
        let allocator = AttributingAllocator::new(System);
        let layout = Layout::new::<[u8; 1024 * 1024]>();
        // SAFETY: The test owns this temporary ordinary allocation and uses
        // the same allocator and layout for exactly one deallocation.
        unsafe {
            let pointer = allocator.alloc(layout);
            assert!(!pointer.is_null());
            allocator.dealloc(pointer, layout);
        }
        // This allocation reached the reporting threshold before its refund.
        Ok(ControlStep::Runnable)
    }

    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.data_calls.fetch_add(1, Ordering::Relaxed);
        Ok(StepResult::new(None, NextStep::Finished, 0))
    }
}

#[test]
fn control_page_limit_failure_stops_before_the_next_data_action() {
    let limit = 64 * 1024;
    let runtime = test_execution_runtime();
    let memory_id = ExternalRef::new(31, 2);
    let manager = LocalMemoryManager::for_worker(8 << 20, 0, limit).unwrap();
    let query = manager.open_query(memory_id, None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let query_id = QueryId::new(31, 2);
    let execution = QueryExecutionId::new(query_id, AttemptId::new(1).unwrap()).unwrap();
    let binding =
        QueryMemoryBinding::for_worker_context(execution, &manager, scope.clone()).unwrap();
    let state = RuntimeState::for_local_execution(
        None,
        None,
        Some(query_id),
        None,
        None,
        Some(runtime.clone()),
    )
    .with_query_memory(Some(binding));
    let control_calls = Arc::new(AtomicUsize::new(0));
    let data_calls = Arc::new(AtomicUsize::new(0));
    let mut driver = Driver::new(
        0,
        vec![
            Box::new(Source::new(LimitSource {
                control_calls: control_calls.clone(),
                data_calls: data_calls.clone(),
            })),
            crate::exec::operators::NoopSinkOperatorFactory::new().create(1, 0),
        ],
        None,
        Vec::new(),
        Arc::new(state),
        None,
    );
    let DriverState::Failed(failure) = driver.process(TURN) else {
        panic!("the control page's ordinary allocation must stop the original attempt");
    };
    let first = scope.check_limit().unwrap_err();
    let projected = failure.failure_fact();
    assert_eq!(
        projected,
        novarocks_memory_failure::ExceededMemoryLimitFailure(first).failure_fact()
    );
    assert_eq!(first.limit_bytes, limit);
    assert_eq!(control_calls.load(Ordering::Relaxed), 1);
    assert_eq!(data_calls.load(Ordering::Relaxed), 0);
    assert_eq!(query.accounted_bytes(), 0);
    drop(driver);
    runtime.shutdown_driver_execution().unwrap();
}

use super::parking::{KEY, MIB, PressureTask};
use crate::exec::pipeline::{
    driver::BEFORE_MEMORY_UNBIND,
    global_driver_executor::{DriverGroupCompletion, DriverRunner, GlobalDriverExecutor},
};
use novarocks_execution_types::local_memory::LocalMemoryLimitFacts;
use std::sync::Mutex;

const PENDING: usize = 384 * 1024;
struct PendingBlock {
    ptr: std::ptr::NonNull<u8>,
    allocator: AttributingAllocator<System>,
}

// SAFETY: the fixture transfers sole ownership and returns each allocation
// to System once after both drivers have stopped.
unsafe impl Send for PendingBlock {}

impl PendingBlock {
    const LAYOUT: Layout = Layout::new::<[u8; PENDING - 8]>();
}

impl Drop for PendingBlock {
    fn drop(&mut self) {
        // SAFETY: the identical nonempty layout includes the original eight-byte tail in the allocator.
        unsafe { self.allocator.dealloc(self.ptr.as_ptr(), Self::LAYOUT) }
    }
}

struct PendingSource(Arc<Mutex<Vec<PendingBlock>>>);

impl OperatorLifecycle for PendingSource {
    fn name(&self) -> &str {
        "UNPUBLISHED_TASK_ALLOCATION"
    }
}

impl SourceKernel for PendingSource {
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        // SAFETY: PendingBlock keeps the sole live allocation through stop.
        let allocator = AttributingAllocator::new(System);
        let ptr = unsafe { allocator.alloc(PendingBlock::LAYOUT) };
        self.0.lock().unwrap().push(PendingBlock {
            ptr: std::ptr::NonNull::new(ptr).unwrap(),
            allocator,
        });
        Ok(StepResult::new(None, NextStep::Runnable, 0))
    }
}

#[test]
fn final_unbind_delivers_the_query_limit_and_wakes_a_parked_sibling_without_refund() {
    use super::fixtures::{EVENT_TIMEOUT, wait_until};
    use std::sync::mpsc;

    let fixture = PressureTask::new(8 * MIB);
    let query = fixture.task.query();
    let pool = query.pool();
    let initial = 15 * MIB / 2;
    pool.publish_capacity_bytes(initial);
    let mut held = fixture.task.growth();
    held.set_bytes(initial).unwrap();
    let version = pool.decrease_version();
    let blocks = Arc::new(Mutex::new(Vec::new()));
    let driver = |id| {
        Driver::new(
            id,
            vec![
                Box::new(Source::new(PendingSource(blocks.clone()))),
                crate::exec::operators::NoopSinkOperatorFactory::new().create(1, 0),
            ],
            None,
            Vec::new(),
            fixture.state.clone(),
            Some(KEY),
        )
    };
    let first = driver(1);
    let mut last = driver(2);
    let schedule = first.schedule_state();
    let completion = DriverGroupCompletion::new(1, fixture.state.error_state());
    let executor = GlobalDriverExecutor::new(1);
    let (open, opened) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let task = fixture.task.clone();
    let last_thread = std::thread::spawn(move || {
        BEFORE_MEMORY_UNBIND.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                assert_eq!(task.pending_task_bytes(), PENDING as i64);
                task.check_limit().unwrap();
                open.send(()).unwrap();
                resume.recv_timeout(EVENT_TIMEOUT).unwrap();
            }));
        });
        last.process(TURN)
    });
    opened.recv_timeout(EVENT_TIMEOUT).unwrap();
    assert_eq!(query.accounted_bytes(), initial as i64);
    assert!(executor.submit(vec![DriverRunner::new(
        first,
        completion.clone(),
        fixture.context(),
        TURN,
    )]));
    wait_until(|| schedule.is_in_blocked());
    let allocated = initial + PENDING as u64;
    assert_eq!(query.accounted_bytes(), allocated as i64);
    assert!(fixture.task.check_limit().is_ok());
    assert!(pool.is_full());
    release.send(()).unwrap();
    let DriverState::Failed(failure) = last_thread.join().unwrap() else {
        panic!("the unbinding driver must deliver the new limit failure");
    };
    let expected = novarocks_memory::ExceededMemoryLimit {
        limit_bytes: 8 * MIB,
        allocated_bytes: allocated as i64,
        delta_bytes: PENDING as u64,
    };
    assert_eq!(fixture.task.check_limit(), Err(expected));
    assert_eq!(
        failure.failure_fact(),
        novarocks_memory_failure::ExceededMemoryLimitFailure(expected).failure_fact(),
    );
    assert_eq!(
        LocalMemoryLimitFacts::from_failure(failure.failure_fact(), failure.safe_detail().as_str()),
        Some(LocalMemoryLimitFacts {
            limit_bytes: 8 * MIB,
            allocated_bytes: allocated as i64,
            delta_bytes: PENDING as u64,
        })
    );
    wait_until(|| completion.stopped_fact().is_some());
    assert!(!schedule.is_in_blocked());
    let sibling = completion.stopped_fact().unwrap().conclusion().unwrap_err();
    assert!(sibling.same_occurrence(&failure));
    assert!(fixture.runtime.node_memory().waits().is_empty());
    assert_eq!(pool.decrease_version(), version);
    assert_eq!(
        pool.accounted_bytes(),
        (initial + 2 * PENDING as u64) as i64
    );
    executor.shutdown().unwrap();
    let mut blocks = blocks.lock().unwrap();
    assert_eq!(blocks.len(), 2);
    blocks.clear();
    drop(held);
    assert_eq!(pool.accounted_bytes(), 0);
    fixture.runtime.shutdown_driver_execution().unwrap();
}

#[test]
fn published_limit_precedes_a_full_pool_on_growth_reentry() {
    use super::parking::{MIB, PressureTask};
    use crate::exec::pipeline::driver_step::PendingGrowth;
    let fixture = PressureTask::new(MIB);
    let pool = fixture.task.query().pool();
    pool.publish_capacity_bytes(MIB);
    let mut growth = fixture.growth_step(|step| {
        let mut growth = PendingGrowth::post(&fixture.task, MIB).unwrap();
        assert!(growth.poll(step).unwrap().is_some());
        growth
    });
    let layout = Layout::new::<[u8; 512]>();
    let allocator = AttributingAllocator::new(System);
    fixture
        .task
        .run(|| {
            // SAFETY: one allocation and matching free, with a check before refund.
            unsafe {
                let ptr = allocator.alloc(layout);
                assert!(!ptr.is_null());
                assert!(fixture.task.check_limit().is_err());
                allocator.dealloc(ptr, layout);
            }
        })
        .unwrap();
    let failure = fixture.growth_step(|step| growth.poll(step).err().unwrap());
    assert_eq!(
        failure.failure_fact().reason(),
        novarocks_failure_types::memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
    );
    drop(growth);
    assert_eq!(pool.outstanding_growth_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
    fixture.runtime.shutdown_driver_execution().unwrap();
}
