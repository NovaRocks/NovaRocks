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

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::Arc,
};

use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, PooledFundingDomain,
    PrepaidMemoryError, QueryMemoryError, WorkBackingCredit,
    attribution::{AttributingAllocator, binding},
    lane::SLOT_QUANTUM_BYTES,
    protection::WorkerMemoryLayout,
};

const QUERY: ExternalRef = ExternalRef::new(377, 701);
const MIB: u64 = SLOT_QUANTUM_BYTES;

#[test]
fn worker_pool_uses_the_validated_layout_across_query_exit() {
    let layout = WorkerMemoryLayout::with_cache_budget(100, Some(25), Some(50), 25).unwrap();
    let manager = LocalMemoryManager::from_worker_layout(layout).unwrap();
    assert_eq!(manager.process_bound_bytes(), 100);
    assert_eq!(manager.headroom_bytes(), Some(25));
    assert_eq!(manager.effective_query_limit(None), Some(50));
    let before = manager.pool_snapshot().unwrap();
    assert_eq!(before.capacity_bytes, 50);
    assert_eq!(before.accounted_bytes, 0);
    let query = manager.open_query(QUERY, Some(75)).unwrap();
    assert_eq!(query.limit_bytes(), 50);
    assert_eq!(manager.pool_snapshot().unwrap().query_contexts, 1);
    drop(query);
    assert_eq!(manager.pool_snapshot().unwrap(), before);

    let uncached = LocalMemoryManager::for_worker(100, 25, 50).unwrap();
    assert_eq!(uncached.pool_snapshot().unwrap().capacity_bytes, 75);
    assert!(matches!(
        LocalMemoryManager::for_worker(100, 25, 76),
        Err(QueryMemoryError::InvalidLayout)
    ));
}

#[test]
fn frozen_effective_limit_and_weak_registry() {
    let node = LocalMemoryManager::for_worker(100, 30, 30).unwrap();
    let first = node.open_query(QUERY, Some(60)).unwrap();
    let second = node.open_query(QUERY, None).unwrap();
    assert!(first.same_query(&second));
    assert_eq!(node.live_queries(), 1);
    assert_eq!(first.limit_bytes(), 30);
    assert!(matches!(
        node.open_query(QUERY, Some(0)),
        Err(QueryMemoryError::LimitMismatch {
            original: 30,
            requested: 0
        })
    ));
    drop(first);
    drop(second);
    assert_eq!(node.live_queries(), 0);
    assert_eq!(node.open_query(QUERY, Some(0)).unwrap().limit_bytes(), 0);
}

#[test]
fn worker_snapshot_combines_tasks_and_direct_credit_until_transfer_to_residual() {
    assert!(
        LocalMemoryManager::for_coordinator(MIB)
            .worker_snapshot()
            .is_none()
    );
    let manager = LocalMemoryManager::for_worker(4096 * MIB, MIB, 2048 * MIB).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let first = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let second = manager
        .open_query(QUERY, None)
        .unwrap()
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let filter = query
        .open_memory_scope(&attempt, MemoryConsumer::Named("RuntimeFilter"))
        .unwrap();
    let first_credit = first.try_prepaid(500 * MIB).unwrap();
    let second_credit = second.try_prepaid(450 * MIB).unwrap();
    let filter_credit = filter.try_prepaid(100 * MIB).unwrap();
    let before = manager.worker_snapshot().unwrap();
    assert_eq!(before.capacity_bytes, 4095 * MIB);
    assert_eq!(before.accounted_bytes, 1050 * MIB as i64);
    assert_eq!(before.balances, [(QUERY, 1050 * MIB as i64)]);
    assert_eq!(before.residual_bytes, 0);

    drop(first);
    let transferred = manager.worker_snapshot().unwrap();
    assert_eq!(transferred.balances, [(QUERY, 550 * MIB as i64)]);
    assert_eq!(transferred.accounted_bytes, before.accounted_bytes);
    assert_eq!(transferred.residual_bytes, 500 * MIB as i64);
    drop((second, filter, query));
    let closed = manager.worker_snapshot().unwrap();
    assert!(closed.balances.is_empty());
    assert_eq!(closed.accounted_bytes, before.accounted_bytes);
    assert_eq!(closed.residual_bytes, before.accounted_bytes);
    drop((first_credit, second_credit, filter_credit));
    let released = manager.worker_snapshot().unwrap();
    assert_eq!(released.accounted_bytes, 0);
    assert_eq!(released.residual_bytes, 0);
    assert_eq!(before.balances, [(QUERY, 1050 * MIB as i64)]);
}

#[test]
fn worker_snapshot_racing_last_reference_does_not_retain_queries() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, MIB).unwrap();
    let survivor = manager.open_query(QUERY, None).unwrap();
    let other = ExternalRef::new(u64::MAX, u64::MAX - 1);
    let closing = manager.open_query(other, None).unwrap();
    let before = manager.worker_snapshot().unwrap();
    let start = std::sync::Barrier::new(2);
    let during = std::thread::scope(|threads| {
        let sampler = threads.spawn(|| {
            start.wait();
            manager.worker_snapshot().unwrap()
        });
        start.wait();
        drop(closing);
        sampler.join().unwrap()
    });
    assert_eq!(manager.live_queries(), 1);
    drop(survivor);
    assert_eq!(manager.live_queries(), 0);
    assert_eq!(before.balances.len(), 2);
    assert!(before.balances.contains(&(other, 0)));
    assert!(before.balances.contains(&(QUERY, 0)));
    assert!(during.balances == [(QUERY, 0)] || during == before);
}

#[test]
fn query_switches_and_safe_points_report_only_when_required() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, Some(700)).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let addresses = task
        .run(|| {
            let first = unsafe { allocator.alloc(layout) };
            assert!(!first.is_null());
            for _ in 0..4 {
                task.check_limit().unwrap();
                assert_eq!(query.accounted_bytes(), 0);
                assert_eq!(task.accounted_bytes(), 0);
                assert_eq!(pool.accounted_bytes(), 0);
                assert_eq!(binding::pending_bytes(), 520);
            }
            task.run(|| assert_eq!(binding::pending_bytes(), 520))
                .unwrap();
            let second = unsafe { allocator.alloc(layout) };
            assert!(!second.is_null());
            let failure = task.check_limit().unwrap_err();
            assert_eq!(failure.allocated_bytes, 0);
            assert_eq!(failure.delta_bytes, 1040);
            task.run(|| assert_eq!(task.check_limit(), Err(failure)))
                .unwrap();
            (first, second)
        })
        .unwrap();
    assert_eq!(binding::pending_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 1040);
    assert_eq!(query.accounted_bytes(), 1040);
    let second_attempt = Arc::new(AttemptMemoryLimit::new());
    let second_task = query
        .open_memory_scope(&second_attempt, MemoryConsumer::Stage(2))
        .unwrap();
    second_task.check_limit().unwrap();
    unsafe {
        allocator.dealloc(addresses.0, layout);
        allocator.dealloc(addresses.1, layout);
    }
    second_task.check_limit().unwrap();
    assert!(task.check_limit().is_err());
    assert_eq!(pool.accounted_bytes(), 0);
}

struct Transfer(*mut u8);
// A test transfers the still-live allocation once and keeps the allocator
// and exact layout available until the receiving thread deallocates it.
unsafe impl Send for Transfer {}

impl Transfer {
    fn release(self, allocator: &AttributingAllocator<System>, layout: Layout) {
        unsafe { allocator.dealloc(self.0, layout) };
    }
}

#[test]
fn remote_free_can_precede_the_binding_threads_report() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let task = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    task.run(|| {
        let allocation = Transfer(unsafe { allocator.alloc(layout) });
        assert!(!allocation.0.is_null());
        assert_eq!(pool.accounted_bytes(), 0);
        assert_eq!(binding::pending_bytes(), 520);
        let allocator = &allocator;
        std::thread::scope(|threads| {
            threads
                .spawn(move || allocation.release(allocator, layout))
                .join()
                .unwrap();
        });
        assert_eq!(pool.accounted_bytes(), -520);
        assert_eq!(query.accounted_bytes(), -520);
        assert_eq!(task.accounted_bytes(), -520);
        let snapshot = manager.worker_snapshot().unwrap();
        assert_eq!(snapshot.accounted_bytes, -520);
        assert_eq!(snapshot.balances, [(QUERY, -520)]);
        assert_eq!(binding::pending_bytes(), 520);
    })
    .unwrap();
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(binding::pending_bytes(), 0);
}

#[test]
fn prepaid_credit_and_physical_allocation_transfer_once_on_last_owner_drop() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, Some(750)).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let outputs = task.open_child("RootResult").unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let allocation = outputs.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!allocation.is_null());

    assert_eq!(query.accounted_bytes(), 520);
    let mut prepaid = outputs.try_prepaid(200).unwrap();
    assert_eq!(task.accounted_bytes(), 720);
    assert_eq!(outputs.accounted_bytes(), 720);
    assert_eq!(
        query.top_consumers()[0].consumer,
        MemoryConsumer::Named("RootResult")
    );
    assert!(matches!(
        outputs.try_prepaid(40),
        Err(PrepaidMemoryError::QueryLimit {
            requested: 40,
            limit: 750,
            allocated: 720,
        })
    ));
    assert_eq!(query.peak_bytes(), 720);
    assert_eq!(task.peak_bytes(), 720);
    assert_eq!(pool.accounted_bytes(), 720);
    outputs.check_limit().unwrap();

    #[cfg(not(miri))]
    let receiver = {
        let receiver = pool.take_decrease_receiver().unwrap();
        receiver
            .set_read_timeout(Some(std::time::Duration::from_secs(1)))
            .unwrap();
        receiver
    };
    let version = pool.decrease_version();
    let _wait = pool.register_decrease_wait();
    drop(task);
    assert_eq!(pool.residual_bytes(), 0);
    drop(outputs);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 720);
    assert_eq!(pool.accounted_bytes(), 720);
    assert_eq!(pool.decrease_version(), version);
    prepaid.refund(50);
    #[cfg(not(miri))]
    assert_eq!(receiver.recv(&mut [0]).unwrap(), 1);
    assert_ne!(pool.decrease_version(), version);
    assert_eq!(pool.residual_bytes(), 670);
    unsafe { allocator.dealloc(allocation, layout) };
    assert_eq!(pool.residual_bytes(), 150);
    drop(prepaid);
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
}

#[test]
fn covered_regions_preserve_pending_bytes_until_a_large_report() {
    use novarocks_memory::lane::{RecordRegion, RecordStorePin, ResponsibilityClass};

    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let task = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let covered = RecordStorePin::Global
        .acquire(1, ResponsibilityClass::Service, RecordRegion::Observation)
        .unwrap();
    let service = manager.create_service_observation();
    assert!(manager.observation_metadata_bytes() > 0);
    let allocator = AttributingAllocator::new(System);
    let small = Layout::from_size_align(512, 8).unwrap();
    let large = Layout::from_size_align(MIB as usize, 8).unwrap();
    let allocations = task
        .run(|| {
            let first = unsafe { allocator.alloc(small) };
            assert!(!first.is_null());
            for _ in 0..3 {
                // The held observation record covers both install and restore.
                let outer = unsafe { binding::install_explicit(covered.reference()) };
                let already_paid = unsafe { allocator.alloc(small) };
                unsafe { binding::restore_explicit(outer) };
                assert!(!already_paid.is_null());
                unsafe { allocator.dealloc(already_paid, small) };
                assert_eq!(pool.accounted_bytes(), 0);
                assert_eq!(binding::pending_bytes(), 520);
            }
            service.run(|| {
                let nested = unsafe { allocator.alloc(small) };
                assert_eq!(binding::pending_bytes(), 1040);
                unsafe { allocator.dealloc(nested, small) };
            });
            assert_eq!(pool.accounted_bytes(), 0);
            assert_eq!(binding::pending_bytes(), 520);
            service.run_service(|| {
                let shared = unsafe { allocator.alloc(small) };
                assert_eq!(pool.accounted_bytes(), 520);
                unsafe { allocator.dealloc(shared, small) };
            });
            assert_eq!(binding::pending_bytes(), 0);
            let second = unsafe { allocator.alloc(large) };
            assert!(!second.is_null());
            assert_eq!(pool.accounted_bytes(), MIB as i64 + 528);
            assert_eq!(binding::pending_bytes(), 0);
            (first, second)
        })
        .unwrap();
    unsafe {
        allocator.dealloc(allocations.0, small);
        allocator.dealloc(allocations.1, large);
    }
    assert_eq!(pool.accounted_bytes(), 0);
}

#[test]
fn reported_task_bytes_and_prepaid_credit_share_one_query_limit() {
    let limit = 4 * MIB;
    let manager = LocalMemoryManager::for_worker(16 * MIB, 0, limit).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let prepaid = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let ordinary = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let available = 256 * 1024;
    let credit = prepaid.try_prepaid(limit - available).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600, 8).unwrap();
    let block = ordinary.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    let backing_bytes = 600 + 8;
    let allocated = (limit - available + backing_bytes) as i64;
    assert_eq!(query.accounted_bytes(), allocated);
    let requested = available - backing_bytes + 1;
    assert_eq!(
        prepaid.try_prepaid(requested).unwrap_err(),
        PrepaidMemoryError::QueryLimit {
            requested,
            limit,
            allocated
        },
    );
    assert_eq!(query.peak_bytes(), allocated as u64);
    assert!(prepaid.check_limit().is_ok());
    unsafe { allocator.dealloc(block, layout) };
    assert_eq!(prepaid.try_prepaid(available).unwrap().bytes(), available);
    drop(credit);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn root_backing_checks_the_shared_query_limit_and_keeps_the_scope_open() {
    let manager = LocalMemoryManager::for_worker(4096, 512, 800).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let mut credit = WorkBackingCredit::for_scope(&scope, 700).unwrap();
    assert_eq!(query.accounted_bytes(), 700);
    assert_eq!(pool.accounted_bytes(), 700);
    assert_eq!(
        credit.try_grow(101),
        Err(PrepaidMemoryError::QueryLimit {
            requested: 101,
            limit: 800,
            allocated: 700,
        })
    );
    assert_eq!(query.peak_bytes(), 700);
    credit.shrink_to(500);
    assert_eq!(query.accounted_bytes(), 500);
    drop(scope);
    drop(query);
    assert_eq!(manager.live_queries(), 1);
    assert_eq!(pool.accounted_bytes(), 500);
    assert_eq!(pool.residual_bytes(), 0);
    credit.try_grow(1).unwrap();
    assert_eq!(pool.accounted_bytes(), 501);
    drop(credit);
    assert_eq!(manager.live_queries(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
}

#[test]
fn sealed_prepaid_resize_refunds_the_pool_residual_without_settlement() {
    let manager = LocalMemoryManager::for_worker(16 * MIB, 0, 2000).unwrap();
    let query = manager.open_query(ExternalRef::from_u128(7), None).unwrap();
    let owner = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let domain = PooledFundingDomain::open(&owner, "TrackedState", 708).unwrap();
    let allocator = AttributingAllocator::new(System);
    let large = Layout::from_size_align(700, 8).unwrap();
    let small = Layout::from_size_align(160, 8).unwrap();
    let turn = domain.prepay(708).unwrap();
    let backing = turn.run(|| unsafe { allocator.alloc(large) }).unwrap();
    assert!(!backing.is_null());
    turn.check_funded().unwrap();
    let snapshot = manager.worker_snapshot().unwrap();
    assert_eq!(snapshot.accounted_bytes, 708);
    assert_eq!(snapshot.balances, [(query.id(), 708)]);
    drop(turn);
    let origin = domain.explicit_owner();
    assert_eq!(domain.seal().unwrap(), 708);
    drop(domain);

    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().residual_bytes(), 708);
    let backing = unsafe {
        origin.resize_with(large, small, || {
            let block = allocator.realloc(backing, large, small.size());
            (!block.is_null()).then_some(block).ok_or(())
        })
    }
    .unwrap();
    assert_eq!(query.pool().residual_bytes(), 160);
    let replacement = owner.try_prepaid(2000).unwrap();
    assert_eq!(query.accounted_bytes(), 2000);
    assert_eq!(query.pool().accounted_bytes(), 2160);
    unsafe { origin.deallocate_with(small, || allocator.dealloc(backing, small)) };
    assert_eq!(query.pool().residual_bytes(), 0);
    drop(replacement);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn same_attempt_tasks_share_the_limit_and_keep_the_report_after_both_refunds() {
    use novarocks_memory::ExceededMemoryLimit;
    use std::sync::Barrier;

    const BACKING: u64 = 608;
    const CREDIT: u64 = 200;
    const LIMIT: u64 = BACKING + CREDIT;
    let manager = LocalMemoryManager::for_worker(8 * MIB, 0, LIMIT).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let first = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let sibling = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(2))
        .unwrap();
    let prepaid = first.try_prepaid(CREDIT).unwrap();
    let layout = Layout::from_size_align(600, 8).unwrap();
    let allocator = AttributingAllocator::new(System);
    let both_reported = Barrier::new(2);
    let both_read = Barrier::new(2);
    let expected = ExceededMemoryLimit {
        limit_bytes: LIMIT,
        allocated_bytes: LIMIT as i64,
        delta_bytes: BACKING,
    };

    std::thread::scope(|threads| {
        let submit = |scope: &novarocks_memory::MemoryScope| {
            let backing = scope.run(|| unsafe { allocator.alloc(layout) }).unwrap();
            assert!(!backing.is_null());
            both_reported.wait();
            assert_eq!(scope.check_limit(), Err(expected));
            both_read.wait();
            // SAFETY: this thread owns the live result and its precise layout.
            unsafe { allocator.dealloc(backing, layout) };
        };
        let sibling_scope = &sibling;
        let report = threads.spawn(move || submit(sibling_scope));
        submit(&first);
        report.join().unwrap();
    });
    assert_eq!(query.peak_bytes(), LIMIT + BACKING);
    assert_eq!(query.accounted_bytes(), CREDIT as i64);
    assert_eq!(first.check_limit(), Err(expected));
    assert_eq!(sibling.check_limit(), Err(expected));
    let retry = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(3),
        )
        .unwrap();
    retry.check_limit().unwrap();
    drop(prepaid);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn foreign_resize_and_release_follow_the_live_or_retired_original_scope() {
    for retire in [false, true] {
        let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
        let pool = manager.pool().unwrap();
        let query = manager.open_query(QUERY, None).unwrap();
        let attempt = Arc::new(AttemptMemoryLimit::new());
        let original = query
            .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
            .unwrap();
        let other = query
            .open_memory_scope(&attempt, MemoryConsumer::Stage(2))
            .unwrap();
        let allocator = AttributingAllocator::new(System);
        let before = Layout::from_size_align(600, 8).unwrap();
        let after = Layout::from_size_align(680, 8).unwrap();
        let pointer = original
            .run(|| unsafe { allocator.alloc_zeroed(before) })
            .unwrap();
        assert!(!pointer.is_null());
        assert_eq!(original.accounted_bytes(), 608);
        let original = if retire {
            drop(original);
            None
        } else {
            Some(original)
        };
        let pointer = other
            .run(|| unsafe { allocator.realloc(pointer, before, after.size()) })
            .unwrap();
        assert!(!pointer.is_null());
        assert_eq!(unsafe { pointer.read() }, 0);
        assert_eq!(other.accounted_bytes(), 0);
        assert_eq!(query.accounted_bytes(), if retire { 0 } else { 688 });
        assert_eq!(pool.residual_bytes(), if retire { 688 } else { 0 });
        assert_eq!(pool.accounted_bytes(), 688);
        if let Some(original) = &original {
            assert_eq!(original.accounted_bytes(), 688);
        }
        other.check_limit().unwrap();
        other
            .run(|| unsafe { allocator.dealloc(pointer, after) })
            .unwrap();
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);
        assert_eq!(pool.residual_bytes(), 0);
    }
}

#[test]
fn a_full_pool_declines_new_prepaid_backing_while_ordinary_bytes_keep_their_owner() {
    let manager = LocalMemoryManager::for_worker(4096, 3072, 1024).unwrap();
    let pool = manager.pool().unwrap();
    let original = manager.open_query(QUERY, None).unwrap();
    let sibling = manager
        .open_query(ExternalRef::new(377, 702), None)
        .unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let first = original
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let other_attempt = Arc::new(AttemptMemoryLimit::new());
    let other = sibling
        .open_memory_scope(&other_attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let prepaid = first.try_prepaid(1024).unwrap();
    assert!(matches!(
        other.try_prepaid(1),
        Err(PrepaidMemoryError::PoolFull)
    ));
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let pointer = other.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!pointer.is_null());
    other.check_limit().unwrap();
    assert_eq!(other.accounted_bytes(), 520);
    assert_eq!(original.accounted_bytes(), 1024);
    assert_eq!(pool.accounted_bytes(), 1544);
    unsafe { allocator.dealloc(pointer, layout) };
    drop(prepaid);
    assert_eq!(pool.accounted_bytes(), 0);
}

#[test]
fn cleanup_keeps_attribution_and_the_original_limit_cause_after_crossing() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let main = Layout::from_size_align((MIB - 7) as usize, 8).unwrap();
    let extra = Layout::from_size_align(4096 - 8, 8).unwrap();
    let original = task.run(|| unsafe { allocator.alloc(main) }).unwrap();
    assert!(!original.is_null());
    let cause = task.check_limit().unwrap_err();
    assert_eq!((cause.allocated_bytes, cause.delta_bytes), (0, MIB + 1));
    std::thread::scope(|threads| {
        threads
            .spawn(|| {
                let cleanup = task.run(|| unsafe { allocator.alloc(extra) }).unwrap();
                assert!(!cleanup.is_null());
                assert_eq!(task.accounted_bytes(), (MIB + 1 + 4096) as i64);
                assert_eq!(task.peak_bytes(), MIB + 1 + 4096);
                assert_eq!(task.check_limit(), Err(cause));
                unsafe { allocator.dealloc(cleanup, extra) };
            })
            .join()
            .unwrap();
    });
    unsafe { allocator.dealloc(original, main) };
    assert_eq!(task.check_limit(), Err(cause));
    assert_eq!(pool.accounted_bytes(), 0);
}

#[test]
fn exact_thread_growth_is_read_only_and_restores_nested_task_bindings() {
    let manager = LocalMemoryManager::for_worker(8 * MIB, MIB, 4 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let original = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let other = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(2))
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let ordinary = Layout::from_size_align(768, 8).unwrap();
    let bytes = ordinary.size() as i128 + 8;
    let small = Layout::from_size_align(32, 8).unwrap();
    let foreign = other.run(|| unsafe { allocator.alloc(ordinary) }).unwrap();
    assert!(!foreign.is_null());
    original
        .run_with_boundaries(|outer| {
            assert_eq!(outer.take_step_growth(), 0);
            let owned = unsafe { allocator.alloc(ordinary) };
            let untagged = unsafe { allocator.alloc(small) };
            assert!(!owned.is_null() && !untagged.is_null());
            assert_eq!(pool.accounted_bytes(), bytes as i64);
            assert_eq!(outer.take_step_growth(), bytes);
            assert_eq!(outer.take_step_growth(), 0);
            assert_eq!(pool.accounted_bytes(), bytes as i64);
            let nested = original
                .run_with_boundaries(|inner| {
                    let pointer = unsafe { allocator.alloc(ordinary) };
                    assert!(!pointer.is_null());
                    assert_eq!(inner.take_step_growth(), bytes);
                    pointer
                })
                .unwrap();
            assert_eq!(outer.take_step_growth(), bytes);
            other
                .run_with_boundaries(|inner| {
                    let temporary = unsafe { allocator.alloc(ordinary) };
                    assert!(!temporary.is_null());
                    unsafe { allocator.dealloc(temporary, ordinary) };
                    assert_eq!(inner.take_step_growth(), 0);
                })
                .unwrap();
            assert_eq!(outer.take_step_growth(), 0);
            unsafe {
                allocator.dealloc(owned, ordinary);
                allocator.dealloc(nested, ordinary);
                allocator.dealloc(foreign, ordinary);
                allocator.dealloc(untagged, small);
            }
            assert_eq!(outer.take_step_growth(), -2 * bytes);
        })
        .unwrap();
    original
        .run_with_boundaries(|turn| assert_eq!(turn.take_step_growth(), 0))
        .unwrap();
    assert_eq!(original.accounted_bytes(), 0);
    assert_eq!(other.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
}
