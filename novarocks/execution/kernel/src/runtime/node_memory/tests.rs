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
use novarocks_memory::{Account, AccountKind, AuthorityConfig, ExternalRef, MemoryAuthority};
use std::sync::atomic::AtomicBool;

const MIB: u64 = 1024 * 1024;

fn authority() -> Arc<MemoryAuthority> {
    Arc::new(MemoryAuthority::new(AuthorityConfig::new(256 * MIB, 192 * MIB, 64 * MIB)).unwrap())
}

fn holder(driver: i32) -> MemoryWaitHolder {
    MemoryWaitHolder::Operator {
        instance: u64::try_from(driver).unwrap(),
        driver,
        operator: 0,
    }
}

#[test]
fn pressure_alone_keeps_gate_open_and_release_is_published_after_state() {
    let node = Arc::new(NodeMemory::new());
    let wait = node.watch_gate_release();
    node.observe_pressure(MemoryPressure {
        revision: 1,
        target_bytes: 128 * MIB,
        over_target: true,
    });
    assert!(!node.gate().blocks_intake());
    assert!(!wait.is_ready());

    node.set_enforcement(true);
    assert!(node.gate().blocks_intake());
    let published = Arc::new(AtomicBool::new(false));
    let _subscription = wait.observable.subscribe(Arc::new({
        let node = node.clone();
        let published = published.clone();
        move || published.store(!node.gate().blocks_intake(), Ordering::Release)
    }));
    node.observe_pressure(MemoryPressure {
        revision: 2,
        target_bytes: 128 * MIB,
        over_target: false,
    });
    assert!(published.load(Ordering::Acquire));
    let release = node.watch_gate_release();
    node.observe_pressure(MemoryPressure {
        revision: 2,
        target_bytes: 128 * MIB,
        over_target: false,
    });
    assert!(!release.is_ready());
}

#[test]
fn release_observations_keep_original_holder_separate_from_cpu_readiness() {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};

    let authority = authority();
    let node = Arc::new(NodeMemory::new());
    let inside = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    let outside = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    let work = |group: &Account| {
        group
            .create_child(AccountKind::Work, ExternalRef::NONE)
            .unwrap()
    };
    let local = work(&inside);
    let remote = work(&outside);
    let (_, cpu) = node.observe_driver(MemoryWaitOwner::Account(local.id()), 0);
    cpu.set_state(MemoryActivityState::Running);
    let (_, other_release) = node.observe_driver(MemoryWaitOwner::Account(remote.id()), 0);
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
            .all(|observed| observed.owner == MemoryWaitOwner::Account(remote.id()))
    );

    let participation = ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(23, 1), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let original = node.observe_participation(local.id(), participation);
    original.set_state(MemoryActivityState::Waiting);
    original.observe_progress(
        vec![ReleaseDependency::HostRetainedInput { operation: 3 }],
        MemoryDrainProgress::default(),
    );
    let associated: Vec<_> = node
        .release_activities()
        .into_iter()
        .filter(|observed| observed.owner == MemoryWaitOwner::Account(local.id()))
        .collect();
    assert_eq!(associated.len(), 1);
    assert_eq!(associated[0].owner, MemoryWaitOwner::Account(local.id()));
    assert_eq!(
        associated[0].holder,
        MemoryWaitHolder::Participation(participation)
    );
    assert_eq!(node.release_activities().len(), 2);
    drop(original);
    assert!(
        node.release_activities()
            .iter()
            .all(|observed| observed.owner == MemoryWaitOwner::Account(remote.id()))
    );
    assert_eq!(node.release_activities().len(), 1);
}

#[tokio::test]
async fn pooled_request_is_woken_by_an_unbound_refund_and_its_unused_grant_returns() {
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
    let waiting = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let blocker_scope = blocker
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let waiting_scope = waiting
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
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
        let request = FundingRequest::new_pooled(
            node.clone(),
            waiting_scope.clone(),
            holder(1),
            NewDomainRequest::new(1024),
        )
        .unwrap();
        let FundingRequestStatus::Waiting(availability) = request.advance_pooled() else {
            panic!("the original request must wait on real pool capacity");
        };
        assert_eq!(node.waits().len(), 1);
        assert_eq!(node.waits()[0].owner, MemoryWaitOwner::Query(waiting.id()));

        let wake = Arc::new(Notify::new());
        let observed = wake.clone();
        let _subscription = availability
            .observable
            .subscribe(Arc::new(move || observed.notify_one()));
        std::thread::spawn(move || drop(backing)).join().unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake.notified())
            .await
            .expect("the pool receiver must wake the parked request");
        assert!(matches!(
            request.advance_pooled(),
            FundingRequestStatus::Ready
        ));
        assert!(node.waits().is_empty());
        assert_eq!(waiting.accounted_bytes(), 1024);
        assert_eq!(pool.accounted_bytes(), 1024);
        // The original operator abandons the unconsumed authorization.
        request.withdraw();
        assert_eq!(waiting.accounted_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);

        let blocker = blocker_scope.try_prepaid(2600).unwrap();
        let request = FundingRequest::new_pooled(
            node.clone(),
            waiting_scope.clone(),
            holder(2),
            NewDomainRequest::new(1024),
        )
        .unwrap();
        assert!(matches!(
            request.advance_pooled(),
            FundingRequestStatus::Waiting(_)
        ));
        request.withdraw();
        drop(blocker);
        assert!(matches!(
            request.advance_pooled(),
            FundingRequestStatus::Withdrawn
        ));
        assert!(request.take_result().is_none());
        assert!(node.waits().is_empty());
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
