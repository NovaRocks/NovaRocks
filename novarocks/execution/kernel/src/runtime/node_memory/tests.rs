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
use novarocks_memory::ExternalRef;
use std::sync::atomic::AtomicBool;

const MIB: u64 = 1024 * 1024;

#[test]
fn expansion_notifies_waiters_only_after_the_new_effective_capacity_is_visible() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};

    let node = NodeMemory::new();
    let manager = LocalMemoryManager::for_worker(4 * MIB, 0, 4 * MIB).unwrap();
    let pool = manager.pool_handle().unwrap();
    let pump = node.attach_pool(pool.clone()).unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let mut posted = task.growth();
    posted.set_bytes(2 * MIB).unwrap();
    pool.publish_capacity_bytes(MIB);
    let registration = node.watch_task(&task);
    let wait = registration.notification();
    let buffer = node.watch_pool_decrease().unwrap();
    let shared = buffer.notification();
    let published = Arc::new(AtomicBool::new(false));
    let _subscription = wait.observable.subscribe(Arc::new({
        let pool = pool.clone();
        let published = published.clone();
        move || {
            published.store(
                pool.capacity_bytes() == 2 * MIB + 1 && !pool.is_full(),
                Ordering::Release,
            )
        }
    }));
    pool.publish_capacity_bytes(2 * MIB);
    pump.dispatch();
    assert!(task.is_task_restricted());
    assert!(!wait.is_ready());
    assert!(!shared.is_ready());
    assert!(!published.load(Ordering::Acquire));
    pool.publish_capacity_bytes(2 * MIB + 1);
    pump.dispatch();
    assert!(published.load(Ordering::Acquire));
    assert!(wait.is_ready());
    assert!(shared.is_ready());
    assert_eq!(pool.accounted_bytes(), 2 * MIB as i64);
    let next = registration.notification();
    assert!(!next.is_ready());
    pool.publish_capacity_bytes(0);
    pump.dispatch();
    assert!(!next.is_ready());
    assert!(task.is_task_restricted());
}

#[test]
fn repeated_small_refunds_advance_accounting_without_rescheduling_full_pool_waiters() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    use std::sync::atomic::AtomicUsize;
    const GIB: u64 = 1024 * MIB;
    let manager = LocalMemoryManager::for_worker(10 * GIB, 0, 10 * GIB).unwrap();
    let pool = manager.pool_handle().unwrap();
    let node = NodeMemory::new();
    let pump = node.attach_pool(pool.clone()).unwrap();
    let open = |id| {
        manager
            .open_query(ExternalRef::new(8, id), None)
            .unwrap()
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap()
    };
    let a = open(1);
    let b = open(2);
    let mut first = a.growth();
    let mut second = b.growth();
    first.set_bytes(6 * GIB).unwrap();
    second.set_bytes(6 * GIB).unwrap();
    assert_eq!(pool.accounted_bytes(), 12 * GIB as i64);
    let first_wait = node.watch_task(&a);
    let second_wait = node.watch_task(&b);
    let shared = node.watch_pool_decrease().unwrap();
    let callbacks = Arc::new(AtomicUsize::new(0));
    let watches = [
        first_wait.notification(),
        second_wait.notification(),
        shared.notification(),
    ];
    let _subscriptions = watches.each_ref().map(|watch| {
        let count = callbacks.clone();
        watch.observable.subscribe(Arc::new(move || {
            count.fetch_add(1, Ordering::AcqRel);
        }))
    });
    for target in [6 * GIB - 65536, 6 * GIB - 131072, 6 * GIB - 196608, 4 * GIB] {
        let before = pool.decrease_version();
        first.set_bytes(target).unwrap();
        assert!(pool.decrease_version() > before);
        pump.dispatch();
        assert!(pool.is_full());
        assert_eq!(callbacks.load(Ordering::Acquire), 0);
        assert!(watches.iter().all(|watch| !watch.is_ready()));
    }
    assert_eq!(pool.accounted_bytes(), 10 * GIB as i64);
    first.set_bytes(4 * GIB - 1).unwrap();
    pump.dispatch();
    assert!(watches.iter().all(MemoryNotification::is_ready));
    assert_eq!(callbacks.load(Ordering::Acquire), 3);
}

#[test]
fn release_observations_keep_original_holder_separate_from_cpu_readiness() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    let node = Arc::new(NodeMemory::new());
    let local = ExternalRef::new(23, 1);
    let remote = ExternalRef::new(23, 2);
    let (_, cpu) = node.observe_driver(MemoryWaitOwner::Query(local), 0);
    cpu.set_state(MemoryActivityState::Running);
    let (_, other_release) = node.observe_driver(MemoryWaitOwner::Query(remote), 0);
    other_release.set_state(MemoryActivityState::Queued);
    other_release.observe_progress(
        vec![ReleaseDependency::InputEdge {
            receiver: 1,
            rows: 3,
        }],
        MemoryDrainProgress {
            retained_inputs: 1,
            ..MemoryDrainProgress::default()
        },
    );
    assert!(
        node.release_activities()
            .iter()
            .all(|observed| observed.owner == MemoryWaitOwner::Query(remote))
    );

    let node_execution = NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(23, 1), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let original = node.observe_node_execution(local, node_execution);
    original.set_state(MemoryActivityState::Waiting);
    original.observe_progress(
        vec![ReleaseDependency::HostRetainedInput { operation: 3 }],
        MemoryDrainProgress::default(),
    );
    let associated: Vec<_> = node
        .release_activities()
        .into_iter()
        .filter(|observed| observed.owner == MemoryWaitOwner::Query(local))
        .collect();
    assert_eq!(associated.len(), 1);
    assert_eq!(associated[0].owner, MemoryWaitOwner::Query(local));
    assert_eq!(
        associated[0].holder,
        MemoryWaitHolder::NodeExecution(node_execution)
    );
    assert_eq!(node.release_activities().len(), 2);
    drop(original);
    assert!(
        node.release_activities()
            .iter()
            .all(|observed| observed.owner == MemoryWaitOwner::Query(remote))
    );
    assert_eq!(node.release_activities().len(), 1);
}

#[tokio::test]
async fn pool_notification_observes_a_real_unbound_release() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::time::Duration;
    use tokio::sync::Notify;

    struct LiveBacking {
        allocator: Arc<novarocks_memory::attribution::AttributingAllocator<System>>,
        pointer: std::ptr::NonNull<u8>,
        layout: Layout,
    }
    // SAFETY: the backing is exclusively owned and System permits freeing it
    // from a different thread through the same attribution wrapper.
    unsafe impl Send for LiveBacking {}
    impl Drop for LiveBacking {
        fn drop(&mut self) {
            // SAFETY: the owner holds the one successful allocation and the
            // original allocator and layout for its one release.
            unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
        }
    }

    let node = Arc::new(NodeMemory::new());
    let manager = LocalMemoryManager::for_worker(4096, 1024, 3000).unwrap();
    let pool = manager.pool_handle().unwrap();
    let blocker = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let blocker_scope = blocker
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let layout = Layout::from_size_align(2592, 8).unwrap();
    let allocator = Arc::new(novarocks_memory::attribution::AttributingAllocator::new(
        System,
    ));
    let backing = blocker_scope
        .run(|| LiveBacking {
            // SAFETY: the nonempty layout is valid and the owner frees the
            // original returned pointer once through the wrapper.
            pointer: std::ptr::NonNull::new(unsafe { allocator.alloc(layout) }).unwrap(),
            allocator,
            layout,
        })
        .unwrap();
    assert_eq!(blocker.accounted_bytes(), 2600);
    assert_eq!(pool.accounted_bytes(), 2600);
    let pump = node.attach_pool(pool.clone()).unwrap();
    let stop = Notify::new();
    let exercise = async {
        let wait = node.watch_pool_decrease().unwrap();
        let availability = wait.notification();
        assert!(!wait.has_decreased());
        let wake = Arc::new(Notify::new());
        let observed = wake.clone();
        let _subscription = availability
            .observable
            .subscribe(Arc::new(move || observed.notify_one()));
        std::thread::spawn(move || drop(backing)).join().unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake.notified())
            .await
            .expect("release must wake the pool observer");
        assert!(wait.has_decreased());
        assert!(availability.is_ready());
        assert_eq!(blocker.accounted_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);
        stop.notify_one();
    };

    let (result, ()) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(pump.run_until(stop.notified()), exercise)
    })
    .await
    .expect("notification pump and caller both complete");
    result.unwrap();
}

#[test]
fn task_wake_reasons_follow_the_original_generation_and_task() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};

    let manager = LocalMemoryManager::for_worker(4 * MIB, 0, 4 * MIB).unwrap();
    let node = NodeMemory::new();
    let pool = manager.pool_handle().unwrap();
    let pump = node.attach_pool(pool.clone()).unwrap();
    let open = |id| {
        manager
            .open_query(ExternalRef::new(5, id), None)
            .unwrap()
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap()
    };
    let first = open(1);
    let second = open(2);
    let mut left = first.growth();
    let mut right = second.growth();
    left.set_bytes(MIB).unwrap();
    right.set_bytes(MIB).unwrap();
    pool.publish_capacity_bytes(MIB);
    let intake = node.watch_task(&first);
    let growth = node.watch_task(&first);
    let unrelated = node.watch_task(&second);
    let first_park = growth.notification();
    let sibling = unrelated.notification();
    let reason = |bookmark: &MemoryNotification| {
        growth.source().reason(
            &bookmark.observable,
            bookmark.observed_generation,
            bookmark.observable.generation(),
        )
    };
    left.set_bytes(MIB - 1).unwrap();
    pump.dispatch();
    assert_eq!(reason(&first_park), MemoryWake::Guarantee);
    assert!(!sibling.is_ready());
    assert!(second.is_task_restricted());

    left.set_bytes(MIB).unwrap();
    let next_park = intake.notification();
    pool.publish_capacity_bytes(2 * MIB + 1);
    pump.dispatch();
    assert_eq!(reason(&next_park), MemoryWake::Capacity);
    assert_eq!(reason(&first_park), MemoryWake::Other);
    assert!(sibling.is_ready());
    assert_eq!(reason(&sibling), MemoryWake::Other);
}
