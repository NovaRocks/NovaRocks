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

use crate::exec::pipeline::{
    driver::PipelineDriver,
    driver_step::DriverStep,
    operator::{BlockedReason, DriverBlockDeadline, Operator, OperatorLifecycle},
    operator_factory::OperatorFactory,
    shape::{Source, SourceKernel, SourceStart},
    step::{NextStep, StepResult, WaitFact, WaitReason},
};
use crate::runtime::{
    observable::Observable,
    profile::{OperatorProfiles, Profiler},
    runtime_state::RuntimeState,
    task::ExecutionResult,
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

pub(super) const TURN: Duration = Duration::from_secs(1);
pub(super) const EVENT_TIMEOUT: Duration = Duration::from_secs(5);

pub(super) struct WaitSource {
    pub(super) event: Arc<Observable>,
    pub(super) ready: AtomicBool,
    pub(super) polls: AtomicUsize,
}

impl WaitSource {
    pub(super) fn new(ready: bool) -> Arc<Self> {
        Arc::new(Self {
            event: Arc::new(Observable::try_bounded(1).unwrap()),
            ready: AtomicBool::new(ready),
            polls: AtomicUsize::new(0),
        })
    }

    pub(super) fn release(&self) {
        self.ready.store(true, Ordering::Release);
        self.event.notify_observers();
    }
}

struct FundingSource(Arc<WaitSource>);

impl OperatorLifecycle for FundingSource {
    fn name(&self) -> &str {
        "FUNDING_SOURCE_FIXTURE"
    }
}
impl SourceKernel for FundingSource {
    fn start(&self) -> SourceStart {
        SourceStart::Ready
    }
    fn poll_output(&mut self, _: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        self.0.polls.fetch_add(1, Ordering::AcqRel);
        let observed_generation = self.0.event.generation();
        if self.0.ready.load(Ordering::Acquire) {
            return Ok(StepResult::new(None, NextStep::Finished, 0));
        }
        let allocator = novarocks_memory::attribution::AttributingAllocator::new(System);
        let layout = Layout::from_size_align(1 << 20, 8).unwrap();
        // SAFETY: the returned allocation is released once using the same layout.
        unsafe {
            let ptr = allocator.alloc(layout);
            assert!(!ptr.is_null());
            allocator.dealloc(ptr, layout);
        }
        Ok(StepResult::new(
            None,
            NextStep::Wait(WaitFact {
                reason: WaitReason::Memory,
                observable: self.0.event.clone(),
                observed_generation,
                deadline: None,
            }),
            0,
        ))
    }
}

pub(super) fn memory_driver(
    id: i32,
    state: Arc<RuntimeState>,
    task_key: (i64, i64),
    source: Arc<WaitSource>,
    profile: Option<&Profiler>,
) -> PipelineDriver {
    let ops: Vec<Box<dyn Operator>> = vec![
        Box::new(Source::new(FundingSource(source))),
        crate::exec::operators::NoopSinkFactory::new().create(1, 0),
    ];
    let profiles = profile.map_or_else(Vec::new, |profile| {
        ["Source", "Sink"]
            .into_iter()
            .map(|name| OperatorProfiles::new(profile.child(name)))
            .collect()
    });
    PipelineDriver::new(id, ops, profile.cloned(), profiles, state, Some(task_key))
}

pub(super) fn memory_park(
    driver: &mut PipelineDriver,
) -> (Arc<Observable>, u64, Option<DriverBlockDeadline>) {
    assert_eq!(
        driver.process(TURN),
        crate::exec::pipeline::driver::DriverState::Blocked(BlockedReason::Memory)
    );
    let wait = driver
        .blocked_observable_snapshot()
        .expect("a memory park has an original wait frontier");
    assert_eq!(wait.0.generation(), wait.1);
    wait
}

pub(super) fn wait_until(mut predicate: impl FnMut() -> bool) {
    let start = Instant::now();
    while !predicate() {
        assert!(start.elapsed() < EVENT_TIMEOUT, "executor event timed out");
        std::thread::sleep(Duration::from_millis(1));
    }
}
