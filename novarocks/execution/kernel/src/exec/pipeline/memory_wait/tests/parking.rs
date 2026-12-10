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
use novarocks_memory::{
    AttemptMemoryLimit, AuthorityConfig, ExternalRef, LocalMemoryManager, MemoryAuthority,
    MemoryConsumer,
};
use novarocks_types::{AttemptId, QueryExecutionId, QueryId};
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
    let context = Arc::new(TaskContext::new(
        None,
        state.clone(),
        Some(key),
        None,
        None,
        None,
    ));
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
    ready.driver_finished();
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
        let authority = Arc::new(
            MemoryAuthority::new(AuthorityConfig::new(1 << 28, 1 << 27, 1 << 27)).unwrap(),
        );
        let manager = LocalMemoryManager::for_worker(1 << 28, 1 << 27, 1 << 24).unwrap();
        let query = manager
            .open_query(ExternalRef::new(key.0 as u64, key.1 as u64), None)
            .unwrap();
        let scope = query
            .open_memory_scope(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let execution =
            QueryExecutionId::new(QueryId::new(key.0, key.1), AttemptId::new(1).unwrap()).unwrap();
        let binding =
            QueryMemoryBinding::for_worker_scope(execution, authority, scope.clone()).unwrap();
        let state = Arc::new(RuntimeState::default().with_query_memory(Some(binding)));
        let profile = Profiler::new("driver");
        let source = WaitSource::new(false);
        let driver = memory_driver(1, state.clone(), key, source.clone(), Some(&profile));
        let schedule = driver.schedule_state();
        let completion = DriverGroupCompletion::new(1, state.error_state());
        let context = Arc::new(TaskContext::new(
            None,
            state.clone(),
            Some(key),
            None,
            None,
            None,
        ));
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
