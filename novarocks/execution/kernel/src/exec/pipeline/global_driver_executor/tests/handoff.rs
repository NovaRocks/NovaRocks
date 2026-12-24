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

// The test thread takes the worker turns. The real dispatcher handles wakes.
fn manual_executor() -> GlobalDriverExecutor {
    GlobalDriverExecutor {
        shared: Arc::new(ExecutorShared::new()),
        admission_gate: Mutex::new(()),
        start_activation_gate: Mutex::new(None),
        event_dispatcher: EventDispatcher::new(),
        lifecycle: Arc::new(ExecutorLifecycleOwner {
            state: Mutex::new(ExecutorLifecycle {
                phase: ExecutorShutdownPhase::Running,
                workers: Vec::new(),
            }),
            cv: Condvar::new(),
        }),
    }
}

type Identity = (Option<(i64, i64)>, i32, *const DriverRunner);

fn identity(task: &DriverRunner) -> Identity {
    (task.task_key(), task.driver_id(), std::ptr::from_ref(task))
}

struct Group {
    batch: DriverBatch,
    original: Vec<Identity>,
    wakes: Vec<Arc<Observable>>,
    works: Vec<Arc<PendingWork>>,
    completion: Arc<DriverGroupCompletion>,
}

fn group(key: i64, count: usize) -> Group {
    let key = Some((71000, key));
    let runtime = Arc::new(RuntimeState::default());
    let ctx = Arc::new(TaskContext::new(None, runtime.clone(), key, None, None));
    let completion = DriverGroupCompletion::new(count, runtime.error_state());
    let works: Vec<_> = (0..count).map(|_| PendingWork::new(false)).collect();
    let wakes: Vec<_> = (0..count).map(|_| Arc::new(Observable::new())).collect();
    let runners = wakes
        .iter()
        .zip(&works)
        .enumerate()
        .map(|(i, (wake, work))| {
            let source = PendingAbortOperator {
                work: work.clone(),
                exit_wait: ExitWait::default(),
                only_after_cancel: true,
                awaiting_cancel: wake.clone(),
            };
            let driver = Driver::new(
                i as i32,
                vec![Box::new(crate::exec::pipeline::shape::Source::new(source))],
                None,
                Vec::new(),
                runtime.clone(),
                key,
            );
            DriverRunner::new(
                driver,
                completion.clone(),
                ctx.clone(),
                Duration::from_millis(10),
            )
        })
        .collect();
    let batch = DriverBatch::new(runners);
    let original = (0..count)
        .map(|i| {
            batch
                .borrow_prepared(i, |task| {
                    assert!(task.queued_at.is_none() && task.driver_live_guard.is_none());
                    identity(task)
                })
                .unwrap()
        })
        .collect();
    Group {
        batch,
        original,
        wakes,
        works,
        completion,
    }
}

fn ready(shared: &ExecutorShared) -> Vec<Identity> {
    let queue = shared.queue.lock().unwrap();
    queue
        .iter()
        .map(|task| {
            assert!(task.queued_at.is_some() && task.driver_live_guard.is_some());
            identity(task)
        })
        .collect()
}

fn take(shared: &ExecutorShared) -> Box<DriverRunner> {
    let mut task = shared.queue.lock().unwrap().pop_front().unwrap();
    task.observe_worker_start();
    assert!(task.queued_at.is_none());
    task
}

fn finish(executor: &GlobalDriverExecutor) {
    let shared = &executor.shared;
    while !shared.queue.lock().unwrap().is_empty() {
        assert!(take(shared).exit_step_on_worker().is_ready());
    }
    assert_eq!(shared.live_drivers.load(Ordering::Acquire), 0);
    assert_eq!(executor.event_dispatcher.registered_scheduler_count(), 0);
    executor.shutdown().unwrap();
}

#[test]
fn refused_batch_preserves_the_entire_older_queue_and_live_count() {
    let executor = manual_executor();
    let shared = &executor.shared;
    let old = group(1, 8);
    assert!(executor.submit_owned(&old.batch, false));
    let capacity = {
        let mut queue = shared.queue.lock().unwrap();
        let before = queue.capacity();
        shared
            .try_reserve_batch(&mut queue, usize::MAX)
            .unwrap_err();
        assert_eq!(queue.capacity(), before);
        before
    };
    assert_eq!(ready(shared), old.original);
    let mut new = group(2, capacity - old.original.len() + 1);
    new.batch.test_reserve = Some(|shared, queue, additional| {
        assert!(additional > queue.capacity() - queue.len());
        shared.try_reserve_batch(queue, usize::MAX)
    });
    assert!(!executor.submit_owned(&new.batch, false));
    assert_eq!(ready(shared), old.original);
    assert_eq!(shared.live_drivers.load(Ordering::Acquire), 8);
    assert_eq!(shared.queue.lock().unwrap().capacity(), capacity);
    assert!(new.completion.stopped_fact().unwrap().conclusion().is_err());
    assert_eq!(new.completion.remaining_drivers(), 0);
    finish(&executor);
}

#[test]
fn notified_boxes_follow_the_remaining_batch_in_wake_order() {
    for (taken, grow) in [(0, true), (0, false), (3, false)] {
        let executor = manual_executor();
        let shared = &executor.shared;
        let a = group(1, 8);
        let b = group(2, 8);
        if !grow {
            shared.reserve_queue(&mut shared.queue.lock().unwrap(), 16);
        }
        assert!(executor.submit_owned(&a.batch, false));
        assert_eq!(ready(shared), a.original);
        for expected in &a.original {
            let mut task = take(shared);
            assert_eq!(&identity(&task), expected);
            let DriverState::Blocked(reason) = task.process_for_test(Duration::from_millis(10))
            else {
                panic!("source must park on its observable")
            };
            let scheduler = task.task_ctx().event_scheduler();
            assert!(scheduler.add_blocked(task, reason).is_ok());
        }
        assert!(ready(shared).is_empty());
        assert_eq!(shared.live_drivers.load(Ordering::Acquire), 8);
        assert!(executor.submit_owned(&b.batch, false));
        assert_eq!(ready(shared), b.original);
        for expected in &b.original[..taken] {
            let mut task = take(shared);
            assert_eq!(&identity(&task), expected);
            assert!(task.exit_step_on_worker().is_ready());
        }
        let mut expected = b.original[taken..].to_vec();
        let capacity = shared.queue.lock().unwrap().capacity();
        if grow && capacity > expected.len() {
            let filler = group(3, capacity - expected.len());
            assert!(executor.submit_owned(&filler.batch, false));
            expected.extend(filler.original);
        }
        for i in [6, 3, 5, 0, 7, 4, 1, 2] {
            a.wakes[i].notify_observers();
            expected.push(a.original[i]);
            assert!(wait_until(Duration::from_secs(2), || shared
                .queue
                .lock()
                .unwrap()
                .len()
                == expected.len()));
            assert_eq!(ready(shared), expected);
        }
        assert_eq!(shared.queue.lock().unwrap().capacity() > capacity, grow);
        assert_eq!(shared.live_drivers.load(Ordering::Acquire), expected.len());
        finish(&executor);
        assert_eq!(a.completion.remaining_drivers(), 0);
        assert_eq!(b.completion.remaining_drivers(), 0);
    }
}

#[test]
fn a_yield_and_an_exit_wake_return_the_original_box() {
    let executor = manual_executor();
    let shared = &executor.shared;
    let a = group(1, 1);
    assert!(executor.submit_owned(&a.batch, false));
    let task = take(shared);
    {
        let mut queue = shared.queue.lock().unwrap();
        shared.reserve_queue(&mut queue, 1);
        ExecutorShared::push_ready(&mut queue, task, ReadyEnqueueCause::Yield);
    }
    assert_eq!(ready(shared), a.original);
    a.works[0].pending.store(true, Ordering::Release);
    let mut task = take(shared);
    assert!(task.exit_step_on_worker().is_pending());
    assert_eq!(identity(&task), a.original[0]);
    let scheduler = task.task_ctx().event_scheduler();
    // The work ends before the runner parks.
    a.works[0].finish();
    scheduler.park_exit(task);
    assert!(wait_until(Duration::from_secs(2), || {
        !shared.queue.lock().unwrap().is_empty()
    }));
    assert_eq!(ready(shared), a.original);
    finish(&executor);
    assert_eq!(a.works[0].begins(), [ExitReason::Canceled]);
    assert_eq!(a.works[0].exits(), 1);
}
