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
    AttemptMemoryLimit, ExternalRef, GrowthError, LocalMemoryManager, MemoryConsumer,
    QueryMemoryError,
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
fn worker_snapshot_combines_tasks_and_direct_allocations_until_transfer_to_residual() {
    assert!(
        LocalMemoryManager::for_coordinator(MIB)
            .worker_snapshot()
            .is_none()
    );
    let manager = LocalMemoryManager::for_worker(4096 * MIB, MIB, 2048 * MIB).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let first = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let second = manager
        .open_query(QUERY, None)
        .unwrap()
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let filter = query
        .open_memory_context(&attempt, MemoryConsumer::Named("RuntimeFilter"))
        .unwrap();
    const KIB: i64 = 1024;
    let allocator = AttributingAllocator::new(System);
    let allocate = |context: &novarocks_memory::MemoryTrackingContext, kib: usize| {
        // The tagged allocation adds eight bytes to the requested layout.
        let layout = Layout::from_size_align(kib * 1024 - 8, 8).unwrap();
        let ptr = context.run(|| unsafe { allocator.alloc(layout) }).unwrap();
        assert!(!ptr.is_null());
        (ptr, layout)
    };
    let blocks = [
        allocate(&first, 500),
        allocate(&second, 450),
        allocate(&filter, 100),
    ];
    let before = manager.worker_snapshot().unwrap();
    assert_eq!(before.capacity_bytes, 4095 * MIB);
    assert_eq!(before.accounted_bytes, 1050 * KIB);
    assert_eq!(before.balances, [(QUERY, 1050 * KIB)]);
    assert_eq!(before.residual_bytes, 0);

    drop(first);
    let transferred = manager.worker_snapshot().unwrap();
    assert_eq!(transferred.balances, [(QUERY, 550 * KIB)]);
    assert_eq!(transferred.accounted_bytes, before.accounted_bytes);
    assert_eq!(transferred.residual_bytes, 500 * KIB);
    drop((second, filter, query));
    let closed = manager.worker_snapshot().unwrap();
    assert!(closed.balances.is_empty());
    assert_eq!(closed.accounted_bytes, before.accounted_bytes);
    assert_eq!(closed.residual_bytes, before.accounted_bytes);
    for (ptr, layout) in blocks {
        // SAFETY: each live allocation is freed once with its original layout.
        unsafe { allocator.dealloc(ptr, layout) };
    }
    let released = manager.worker_snapshot().unwrap();
    assert_eq!(released.accounted_bytes, 0);
    assert_eq!(released.residual_bytes, 0);
    assert_eq!(before.balances, [(QUERY, 1050 * KIB)]);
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
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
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
        .open_memory_context(&second_attempt, MemoryConsumer::Stage(2))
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
        .open_memory_context(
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
fn only_physical_allocation_transfers_to_residual_after_growth_drops() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, Some(750)).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let outputs = task.open_child("RootResult").unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let allocation = outputs.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!allocation.is_null());

    assert_eq!(query.accounted_bytes(), 520);
    let mut growth = outputs.growth();
    growth.set_bytes(200).unwrap();
    assert_eq!(task.accounted_bytes(), 720);
    assert_eq!(outputs.accounted_bytes(), 720);
    assert_eq!(
        query.top_consumers()[0].consumer,
        MemoryConsumer::Named("RootResult")
    );
    assert!(matches!(
        outputs.growth().set_bytes(40),
        Err(GrowthError::QueryLimit {
            requested: 40,
            required_growth: 40,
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
    assert_eq!(query.accounted_bytes(), 720);
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(pool.decrease_version(), version);
    growth.set_bytes(150).unwrap();
    #[cfg(not(miri))]
    assert_eq!(receiver.recv(&mut [0]).unwrap(), 1);
    assert_ne!(pool.decrease_version(), version);
    assert_eq!(query.accounted_bytes(), 670);
    drop(growth);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 520);
    assert_eq!(pool.outstanding_growth_bytes(), 0);
    unsafe { allocator.dealloc(allocation, layout) };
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
        .open_memory_context(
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
fn reported_task_bytes_and_growth_share_one_query_limit() {
    let limit = 4 * MIB;
    let manager = LocalMemoryManager::for_worker(16 * MIB, 0, limit).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let operator = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let ordinary = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let available = 256 * 1024;
    let mut credit = operator.growth();
    credit.set_bytes(limit - available).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600, 8).unwrap();
    let block = ordinary.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    let backing_bytes = 600 + 8;
    let allocated = (limit - available + backing_bytes) as i64;
    assert_eq!(query.accounted_bytes(), allocated);
    let requested = available - backing_bytes + 1;
    assert_eq!(
        operator.growth().set_bytes(requested).unwrap_err(),
        GrowthError::QueryLimit {
            requested,
            required_growth: requested,
            limit,
            allocated
        },
    );
    assert_eq!(query.peak_bytes(), allocated as u64);
    assert!(operator.check_limit().is_ok());
    unsafe { allocator.dealloc(block, layout) };
    credit.set_bytes(limit).unwrap();
    assert_eq!(credit.remaining_bytes(), limit);
    drop(credit);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(query.pool().accounted_bytes(), 0);
}

#[test]
fn independent_growth_checks_the_shared_query_limit_and_keeps_the_scope_open() {
    let manager = LocalMemoryManager::for_worker(4096, 512, 800).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let mut credit = scope.growth();
    credit.set_bytes(700).unwrap();
    assert_eq!(query.accounted_bytes(), 700);
    assert_eq!(pool.accounted_bytes(), 700);
    assert_eq!(
        credit.set_bytes(801),
        Err(GrowthError::QueryLimit {
            requested: 801,
            required_growth: 101,
            limit: 800,
            allocated: 700,
        })
    );
    assert_eq!(query.peak_bytes(), 700);
    credit.set_bytes(500).unwrap();
    assert_eq!(query.accounted_bytes(), 500);
    drop(scope);
    drop(query);
    assert_eq!(manager.live_queries(), 1);
    assert_eq!(pool.accounted_bytes(), 500);
    assert_eq!(pool.residual_bytes(), 0);
    credit.set_bytes(501).unwrap();
    assert_eq!(pool.accounted_bytes(), 501);
    drop(credit);
    assert_eq!(manager.live_queries(), 0);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
}

#[test]
fn explicit_resize_after_growth_keeps_the_original_scope_until_the_last_owner() {
    let manager = LocalMemoryManager::for_worker(16 * MIB, 0, 2000).unwrap();
    let query = manager.open_query(ExternalRef::from_u128(7), None).unwrap();
    let owner = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let domain = owner.open_child("TrackedState").unwrap();
    let allocator = AttributingAllocator::new(System);
    let large = Layout::from_size_align(700, 8).unwrap();
    let small = Layout::from_size_align(160, 8).unwrap();
    let mut turn = domain.growth();
    turn.set_bytes(708).unwrap();
    let backing = turn.run(|| unsafe { allocator.alloc(large) }).unwrap();
    assert!(!backing.is_null());
    assert_eq!(turn.remaining_bytes(), 0);
    let snapshot = manager.worker_snapshot().unwrap();
    assert_eq!(snapshot.accounted_bytes, 708);
    assert_eq!(snapshot.balances, [(query.id(), 708)]);
    drop(turn);
    let origin = domain.explicit_owner();
    assert_eq!(domain.accounted_bytes(), 708);
    drop(domain);

    assert_eq!(query.accounted_bytes(), 708);
    assert_eq!(query.pool().residual_bytes(), 0);
    let backing = unsafe {
        origin.resize_with(large, small, || {
            let block = allocator.realloc(backing, large, small.size());
            (!block.is_null()).then_some(block).ok_or(())
        })
    }
    .unwrap();
    assert_eq!(query.accounted_bytes(), 160);
    assert_eq!(query.pool().residual_bytes(), 0);
    let mut replacement = owner.growth();
    replacement.set_bytes(1840).unwrap();
    assert_eq!(query.accounted_bytes(), 2000);
    assert_eq!(query.pool().accounted_bytes(), 2000);
    unsafe { origin.deallocate_with(small, || allocator.dealloc(backing, small)) };
    drop(origin);
    assert_eq!(query.accounted_bytes(), 1840);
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
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let sibling = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(2))
        .unwrap();
    let mut growth = first.growth();
    growth.set_bytes(CREDIT).unwrap();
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
        let submit = |scope: &novarocks_memory::MemoryTrackingContext| {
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
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(3),
        )
        .unwrap();
    retry.check_limit().unwrap();
    drop(growth);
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
            .open_memory_context(&attempt, MemoryConsumer::Stage(1))
            .unwrap();
        let other = query
            .open_memory_context(&attempt, MemoryConsumer::Stage(2))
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
fn a_full_pool_declines_optional_growth_while_ordinary_bytes_keep_their_owner() {
    let manager = LocalMemoryManager::for_worker(4096, 3072, 1024).unwrap();
    let pool = manager.pool().unwrap();
    let original = manager.open_query(QUERY, None).unwrap();
    let sibling = manager
        .open_query(ExternalRef::new(377, 702), None)
        .unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let first = original
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let other_attempt = Arc::new(AttemptMemoryLimit::new());
    let other = sibling
        .open_memory_context(&other_attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let mut growth = first.growth();
    growth.set_bytes(1024).unwrap();
    assert!(!other.growth().try_set_bytes(1).unwrap());
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let pointer = other.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!pointer.is_null());
    other.check_limit().unwrap();
    assert_eq!(other.accounted_bytes(), 520);
    assert_eq!(original.accounted_bytes(), 1024);
    assert_eq!(pool.accounted_bytes(), 1544);
    unsafe { allocator.dealloc(pointer, layout) };
    drop(growth);
    assert_eq!(pool.accounted_bytes(), 0);
}

#[test]
fn cleanup_keeps_attribution_and_the_original_limit_cause_after_crossing() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, MIB).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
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
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let other = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(2))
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

fn growth_task(capacity: u64, limit: u64) -> novarocks_memory::MemoryTrackingContext {
    LocalMemoryManager::for_worker(capacity, 0, limit)
        .unwrap()
        .open_query(QUERY, None)
        .unwrap()
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap()
}

fn check_balances(
    task: &novarocks_memory::MemoryTrackingContext,
    accounted: i64,
    outstanding: u64,
) {
    let query = task.query();
    assert_eq!(query.accounted_bytes(), accounted);
    assert_eq!(query.pool().accounted_bytes(), accounted);
    assert_eq!(query.pool().residual_bytes(), 0);
    assert_eq!(query.outstanding_growth_bytes(), outstanding);
    assert_eq!(query.pool().outstanding_growth_bytes(), outstanding);
}

fn charged_layout(bytes: u64) -> Layout {
    Layout::from_size_align(bytes as usize - 8, 8).unwrap()
}

#[test]
fn replacing_storage_accounts_both_blocks_and_only_the_uncovered_excess() {
    let allocator = AttributingAllocator::new(System);
    let unit = 1024;
    for actual in [80, 112] {
        let task = growth_task(256 * unit, 200 * unit);
        let child = task.open_child("Aggregation").unwrap();
        let old_layout = charged_layout(64 * unit);
        let new_layout = charged_layout(actual * unit);
        let old = child
            .run(|| unsafe { allocator.alloc(old_layout) })
            .unwrap();
        assert!(!old.is_null());
        check_balances(&task, 64 * 1024, 0);
        task.run_with_boundaries(|turn| {
            let mut operation = child.growth();
            operation.set_bytes(96 * unit).unwrap();
            operation.set_bytes(96 * unit).unwrap();
            check_balances(&task, 160 * 1024, 96 * unit);
            let new = operation
                .run(|| unsafe { allocator.alloc(new_layout) })
                .unwrap();
            assert!(!new.is_null());
            let (peak, remaining) = if actual == 80 { (160, 16) } else { (176, 0) };
            check_balances(&task, peak * 1024, remaining * unit);
            assert_eq!(operation.remaining_bytes(), remaining * unit);
            drop(operation);
            check_balances(&task, (64 + actual as i64) * 1024, 0);
            unsafe { allocator.dealloc(old, old_layout) };
            assert_eq!(child.peak_bytes(), peak as u64 * unit);
            assert_eq!(turn.take_step_growth(), (i128::from(actual) - 64) * 1024);
            check_balances(&task, actual as i64 * 1024, 0);
            unsafe { allocator.dealloc(new, new_layout) };
            assert_eq!(turn.take_step_growth(), -i128::from(actual) * 1024);
        })
        .unwrap();
        check_balances(&task, 0, 0);
    }
}

#[test]
fn growth_resumes_on_another_thread_and_publishes_consumption_before_exit() {
    let task = growth_task(4 * MIB, 3 * MIB);
    let layout = charged_layout(MIB / 2);
    let allocator = AttributingAllocator::new(System);
    for split in [false, true] {
        let mut op = task.growth();
        task.run_with_boundaries(|turn| {
            op.set_bytes(2 * MIB).unwrap();
            assert_eq!(turn.take_step_growth(), 2 * i128::from(MIB));
        })
        .unwrap();
        let (first, second) = std::thread::scope(|threads| {
            let task = &task;
            let allocator = &allocator;
            threads
                .spawn(move || {
                    task.run_with_boundaries(|turn| {
                        let allocate = || {
                            let ptr = unsafe { allocator.alloc(layout) };
                            assert!(!ptr.is_null());
                            Transfer(ptr)
                        };
                        let blocks = if split {
                            let first = op.run(allocate).unwrap();
                            assert_eq!(op.remaining_bytes(), 3 * MIB / 2);
                            check_balances(task, 2 * MIB as i64, 3 * MIB / 2);
                            (first, op.run(allocate).unwrap())
                        } else {
                            op.run(|| {
                                let first = allocate();
                                check_balances(task, 2 * MIB as i64, 2 * MIB);
                                let second = allocate();
                                check_balances(task, 2 * MIB as i64, MIB);
                                (first, second)
                            })
                            .unwrap()
                        };
                        assert_eq!(turn.take_step_growth(), 0);
                        assert_eq!(op.remaining_bytes(), MIB);
                        drop(op);
                        assert_eq!(turn.take_step_growth(), -i128::from(MIB));
                        blocks
                    })
                    .unwrap()
                })
                .join()
                .unwrap()
        });
        check_balances(&task, MIB as i64, 0);
        first.release(&allocator, layout);
        second.release(&allocator, layout);
        check_balances(&task, 0, 0);
    }
}

#[test]
fn nested_growth_settles_even_with_zero_net_charge_and_unwind() {
    let task = growth_task(4 * MIB, 3 * MIB);
    let allocator = AttributingAllocator::new(System);
    let half = charged_layout(MIB / 2);
    let large = charged_layout(3 * MIB / 2);
    let mut outer = task.growth();
    outer.set_bytes(2 * MIB).unwrap();
    let (first, second) = outer
        .run(|| {
            let first = unsafe { allocator.alloc(large) };
            assert!(!first.is_null());
            check_balances(&task, 2 * MIB as i64, MIB / 2);
            let second = unsafe { allocator.alloc(half) };
            assert!(!second.is_null());
            check_balances(&task, 2 * MIB as i64, 0);
            (first, second)
        })
        .unwrap();
    unsafe {
        allocator.dealloc(first, large);
        allocator.dealloc(second, half);
    }
    check_balances(&task, 0, 0);
    outer.set_bytes(MIB).unwrap();
    outer
        .run(|| {
            let first = unsafe { allocator.alloc(half) };
            assert!(!first.is_null());
            unsafe { allocator.dealloc(first, half) };
            let mut inner = task.growth();
            inner.set_bytes(2 * 520).unwrap();
            let small = charged_layout(520);
            let inner_task = &task;
            let allocator_ref = &allocator;
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                inner
                    .run(|| {
                        assert_eq!(
                            inner_task.query().outstanding_growth_bytes(),
                            MIB / 2 + 1040
                        );
                        let p = unsafe { allocator_ref.alloc(small) };
                        assert!(!p.is_null());
                        unsafe { allocator_ref.dealloc(p, small) };
                        panic!("unwind after partial growth");
                    })
                    .unwrap()
            }));
            assert_eq!(
                result.unwrap_err().downcast_ref::<&str>(),
                Some(&"unwind after partial growth")
            );
            let last = unsafe { allocator.alloc(half) };
            assert!(!last.is_null());
            assert_eq!(task.query().outstanding_growth_bytes(), 0);
            unsafe { allocator.dealloc(last, half) };
        })
        .unwrap();
    assert_eq!(outer.remaining_bytes(), 0);
    check_balances(&task, 0, 0);
}

#[test]
fn growth_checks_the_full_target_even_after_a_remote_free() {
    use novarocks_memory::GrowthError;
    let task = growth_task(4096, 1024);
    let allocator = AttributingAllocator::new(System);
    let layout = charged_layout(520);
    task.run(|| {
        let block = Transfer(unsafe { allocator.alloc(layout) });
        assert!(!block.0.is_null());
        std::thread::scope(|threads| {
            threads
                .spawn(|| block.release(&allocator, layout))
                .join()
                .unwrap();
            threads
                .spawn(|| {
                    let mut op = task.growth();
                    for (prior, before) in [(0, -520), (256, -264)] {
                        op.set_bytes(prior).unwrap();
                        let peak = task.peak_bytes();
                        assert_eq!(
                            op.set_bytes(1152),
                            Err(GrowthError::QueryLimit {
                                requested: 1152,
                                required_growth: 1152 - prior,
                                allocated: before,
                                limit: 1024,
                            })
                        );
                        assert!(!op.try_set_bytes(1152).unwrap());
                        assert_eq!(op.remaining_bytes(), prior);
                        check_balances(&task, before, prior);
                        assert_eq!(task.peak_bytes(), peak);
                        task.check_limit().unwrap();
                    }
                    assert!(op.try_set_bytes(1024).unwrap());
                    check_balances(&task, 504, 1024);
                })
                .join()
                .unwrap();
        });
    })
    .unwrap();
    check_balances(&task, 0, 0);
}

#[test]
fn growth_delivers_the_real_limit_before_optional_or_required_refusal() {
    use novarocks_memory::{ExceededMemoryLimit, GrowthError};
    let task = growth_task(256 * 1024, 100 * 1024);
    let allocator = AttributingAllocator::new(System);
    let first = charged_layout(90 * 1024);
    let next = charged_layout(20 * 1024);
    let old = task.run(|| unsafe { allocator.alloc(first) }).unwrap();
    assert!(!old.is_null());
    let failure = ExceededMemoryLimit {
        allocated_bytes: 90 * 1024,
        delta_bytes: 20 * 1024,
        limit_bytes: 100 * 1024,
    };
    let mut growth = task.growth();
    assert!(!growth.try_set_bytes(11 * 1024).unwrap());
    check_balances(&task, 90 * 1024, 0);
    task.run(|| {
        let p = unsafe { allocator.alloc(next) };
        assert!(!p.is_null());
        assert_eq!(
            growth.try_set_bytes(8 * 1024),
            Err(GrowthError::Exceeded(failure))
        );
        unsafe { allocator.dealloc(p, next) };
    })
    .unwrap();
    unsafe { allocator.dealloc(old, first) };
    assert_eq!(
        growth.set_bytes(8 * 1024),
        Err(GrowthError::Exceeded(failure))
    );
    check_balances(&task, 0, 0);
}

#[test]
fn explicit_cross_band_resize_charges_the_difference_only() {
    let task = growth_task(1024, 520);
    let owner = task.explicit_owner();
    let allocator = AttributingAllocator::new(System);
    let small = Layout::from_size_align(511, 8).unwrap();
    let large = Layout::from_size_align(512, 8).unwrap();
    let block = owner
        .allocate_with(small, || {
            std::ptr::NonNull::new(unsafe { allocator.alloc(small) }).ok_or(())
        })
        .unwrap();
    check_balances(&task, 511, 0);
    let mut growth = task.growth();
    growth.set_bytes(9).unwrap();
    let resize = |block: std::ptr::NonNull<u8>, old, new: Layout| unsafe {
        owner
            .resize_with(old, new, || {
                std::ptr::NonNull::new(allocator.realloc(block.as_ptr(), old, new.size())).ok_or(())
            })
            .unwrap()
    };
    let block = growth.run(|| resize(block, small, large)).unwrap();
    check_balances(&task, 520, 0);
    task.check_limit().unwrap();
    let block = resize(block, large, small);
    check_balances(&task, 511, 0);
    unsafe { owner.deallocate_with(small, || allocator.dealloc(block.as_ptr(), small)) };
    check_balances(&task, 0, 0);
}

#[test]
fn required_growth_ignores_pool_pressure_while_optional_growth_preserves_its_balance() {
    let manager = LocalMemoryManager::for_worker(4096, 0, 4096).unwrap();
    let open = |id| {
        manager
            .open_query(id, None)
            .unwrap()
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap()
    };
    let task = open(QUERY);
    let other = open(ExternalRef::new(1, 2));
    let allocator = AttributingAllocator::new(System);
    let layout = charged_layout(4096);
    let held = other.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!held.is_null());
    let mut a = task.growth();
    let mut b = task.open_child("Aggregation").unwrap().growth();
    a.set_bytes(400).unwrap();
    b.set_bytes(600).unwrap();
    assert!(!b.try_set_bytes(700).unwrap());
    assert_eq!(task.query().outstanding_growth_bytes(), 1000);
    assert_eq!(task.query().pool().accounted_bytes(), 5096);
    unsafe { allocator.dealloc(held, layout) };
    let mut c = other.growth();
    c.set_bytes(100).unwrap();
    assert_eq!(other.query().outstanding_growth_bytes(), 100);
    assert_eq!(task.query().pool().outstanding_growth_bytes(), 1100);
    assert!(b.try_set_bytes(300).unwrap());
    drop((a, b, c));
    check_balances(&task, 0, 0);
}

#[test]
fn growth_flushes_pending_bytes_of_its_own_query_only() {
    let manager = LocalMemoryManager::for_worker(4096, 0, 1024).unwrap();
    let open = |id| {
        manager
            .open_query(id, None)
            .unwrap()
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap()
    };
    let task = open(QUERY);
    let other = open(ExternalRef::new(2, 3));
    let child = task.open_child("Aggregation").unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = charged_layout(520);
    task.run(|| {
        let block = unsafe { allocator.alloc(layout) };
        assert!(!block.is_null());
        let mut foreign = other.growth();
        foreign.set_bytes(64).unwrap();
        assert_eq!(task.accounted_bytes(), 0);
        assert_eq!(binding::pending_bytes(), 520);
        let mut operation = child.growth();
        assert!(!operation.try_set_bytes(505).unwrap());
        assert_eq!(task.accounted_bytes(), 520);
        assert_eq!(binding::pending_bytes(), 0);
        unsafe { allocator.dealloc(block, layout) };
        operation.set_bytes(1024).unwrap();
        assert_eq!(task.accounted_bytes(), 1024);
    })
    .unwrap();
    check_balances(&task, 0, 0);
}

#[test]
fn effective_capacity_drives_both_snapshots_and_conditional_growth_only() {
    const GIB: u64 = 1024 * MIB;
    let layout =
        WorkerMemoryLayout::with_cache_budget(16 * GIB, Some(4 * GIB), Some(10 * GIB), 2 * GIB)
            .unwrap();
    let manager = LocalMemoryManager::from_worker_layout(layout).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let mut growth = task.growth();
    let posted = 19 * GIB / 2;
    growth.set_bytes(posted).unwrap();
    let version = pool.decrease_version();
    for (capacity, full) in [(10 * GIB, false), (17 * GIB / 2, true), (0, true)] {
        pool.publish_capacity_bytes(capacity);
        let aggregate = manager.pool_snapshot().unwrap();
        let worker = manager.worker_snapshot().unwrap();
        assert_eq!(aggregate.capacity_bytes, capacity);
        assert_eq!(worker.capacity_bytes, capacity);
        assert_eq!(aggregate.accounted_bytes, posted as i64);
        assert_eq!(worker.accounted_bytes, posted as i64);
        assert_eq!(worker.balances, [(QUERY, posted as i64)]);
        assert_eq!(pool.is_full(), full);
        assert_eq!(layout.pool_capacity_bytes(), 10 * GIB);
        assert_eq!(manager.effective_query_limit(None), Some(10 * GIB));
        assert_eq!(query.limit_bytes(), 10 * GIB);
        assert_eq!(pool.decrease_version(), version);
        if full {
            assert!(!growth.try_set_bytes(posted + 1).unwrap());
            assert_eq!(growth.remaining_bytes(), posted);
            check_balances(&task, posted as i64, posted);
        }
    }
    // Required growth retains the independent query limit even at E = 0.
    growth.set_bytes(posted + 1).unwrap();
    growth.set_bytes(posted).unwrap();
    assert!(pool.decrease_version() > version);
    let before = pool.decrease_version();
    pool.publish_capacity_bytes(posted + 1);
    assert!(pool.decrease_version() > before);
    assert!(!pool.is_full());
    assert!(!growth.try_set_bytes(posted + 2).unwrap());
    assert!(growth.try_set_bytes(posted + 1).unwrap());
    assert!(pool.is_full());
    check_balances(&task, (posted + 1) as i64, posted + 1);
    pool.publish_capacity_bytes(10 * GIB);
    assert!(!pool.is_full());
    drop(growth);
    pool.publish_capacity_bytes(0);
    assert!(pool.is_full());
    check_balances(&task, 0, 0);
}

#[test]
fn posted_growth_is_counted_once_across_turns_and_in_local_selection() {
    let manager = LocalMemoryManager::for_worker(256 * MIB, 0, 200 * MIB).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let task = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let child = task.open_child("Aggregation").unwrap();
    let allocator = AttributingAllocator::new(System);
    let old_layout = charged_layout(64 * MIB);
    let new_layout = charged_layout(80 * MIB);
    let old = child
        .run(|| unsafe { allocator.alloc(old_layout) })
        .unwrap();
    assert!(!old.is_null());
    let check = |posted: u64, outstanding: u64, realized: u64| {
        let accounted = (posted * MIB) as i64;
        check_balances(&task, accounted, outstanding * MIB);
        let local = manager.query_growth_balances().unwrap();
        assert_eq!(local, [(QUERY, accounted, outstanding * MIB)]);
        assert_eq!(
            manager.worker_snapshot().unwrap().balances,
            [(QUERY, accounted)]
        );
        assert_eq!(
            i128::from(local[0].1) - i128::from(local[0].2),
            i128::from(realized * MIB)
        );
    };
    let mut operation = child.growth();
    task.run_with_boundaries(|turn| {
        operation.set_bytes(96 * MIB).unwrap();
        check(160, 96, 64);
        assert_eq!(turn.peek_step_growth(), i128::from(96 * MIB));
        assert_eq!(child.pending_task_bytes(), 0);
        // Double counting the step would incorrectly fill this pool.
        assert!(!task.is_task_restricted());
        assert_eq!(turn.take_step_growth(), i128::from(96 * MIB));
        query.pool().publish_capacity_bytes(160 * MIB);
        assert!(child.is_task_restricted());
    })
    .unwrap();
    let new = task
        .run_with_boundaries(|turn| {
            assert_eq!(turn.peek_step_growth(), 0);
            assert!(child.is_task_restricted());
            query.pool().publish_capacity_bytes(160 * MIB + 1);
            assert!(!child.is_task_restricted());
            let new = operation
                .run(|| unsafe { allocator.alloc(new_layout) })
                .unwrap();
            assert!(!new.is_null());
            assert_eq!(turn.take_step_growth(), 0);
            check(160, 16, 144);
            drop(operation);
            check(144, 0, 144);
            assert_eq!(turn.take_step_growth(), -i128::from(16 * MIB));
            new
        })
        .unwrap();
    // SAFETY: both live blocks are released once using their original layouts.
    unsafe {
        allocator.dealloc(old, old_layout);
        allocator.dealloc(new, new_layout);
    }
    check(0, 0, 0);
    drop((child, task, query));
    assert!(manager.query_growth_balances().unwrap().is_empty());
}

#[test]
fn long_allocation_publishes_both_balances_before_the_operation_exits() {
    const GIB: u64 = 1024 * MIB;
    let task = growth_task(4 * GIB, 3 * GIB);
    let allocator = AttributingAllocator::new(System);
    // Return each block immediately to keep the fixture's live storage small.
    // Physical frees reduce Q and never restore the consumed reservation.
    let layout = charged_layout(64 * MIB);
    let mut op = task.growth();
    op.set_bytes(3 * GIB).unwrap();
    op.run(|| {
        for _ in 0..32 {
            let block = unsafe { allocator.alloc(layout) };
            assert!(!block.is_null());
            unsafe { allocator.dealloc(block, layout) };
        }
        check_balances(&task, GIB as i64, GIB);
    })
    .unwrap();
    assert_eq!(op.remaining_bytes(), GIB);
    drop(op);
    check_balances(&task, 0, 0);
}

#[test]
fn step_cursor_and_pending_slot_follow_the_task_across_child_bindings() {
    let allocator = AttributingAllocator::new(System);
    let layout = charged_layout(520);
    for total in [MIB - 1, MIB, MIB + 1] {
        let task = growth_task(4 * MIB, 3 * MIB);
        let pool = task.query().pool();
        let child = task.open_child("Aggregation").unwrap();
        let peer = task.open_peer(MemoryConsumer::Stage(1)).unwrap();
        assert_eq!(child.task_key(), task.task_key());
        assert_ne!(child.task_key(), peer.task_key());
        let mut growth = task.growth();
        task.run_with_boundaries(|turn| {
            growth.set_bytes(total - 520).unwrap();
            let block = child
                .run(|| {
                    let block = unsafe { allocator.alloc(layout) };
                    assert!(!block.is_null());
                    assert_eq!(pool.accounted_bytes(), total as i64 - 520);
                    assert_eq!(child.pending_task_bytes(), 520);
                    assert_eq!(task.pending_task_bytes(), 520);
                    assert_eq!(peer.pending_task_bytes(), 0);
                    assert_eq!(turn.peek_step_growth(), i128::from(total));
                    assert_eq!(child.peek_step_growth(), i128::from(total));
                    assert_eq!(peer.peek_step_growth(), 0);
                    for capacity in [total - 1, total, total + 1] {
                        pool.publish_capacity_bytes(capacity);
                        let restricted = total >= MIB && capacity <= total;
                        assert_eq!(task.is_task_restricted(), restricted);
                        assert_eq!(child.is_task_restricted(), restricted);
                    }
                    assert_eq!(turn.take_step_growth(), i128::from(total));
                    assert_eq!(child.peek_step_growth(), 0);
                    assert_eq!(child.pending_task_bytes(), 520);
                    block
                })
                .unwrap();
            assert_eq!(task.pending_task_bytes(), 0);
            assert_eq!(pool.accounted_bytes(), total as i64);
            // A different Task fills the pool without changing this step.
            let foreign = std::thread::scope(|threads| {
                threads
                    .spawn(|| {
                        let mut op = peer.growth();
                        op.set_bytes(MIB).unwrap();
                        op
                    })
                    .join()
                    .unwrap()
            });
            assert!(pool.is_full());
            assert_eq!(turn.take_step_growth(), 0);
            child
                .run(|| {
                    unsafe { allocator.dealloc(block, layout) };
                    assert_eq!(turn.peek_step_growth(), -520);
                    assert_eq!(child.pending_task_bytes(), -520);
                    assert!(!task.is_task_restricted());
                })
                .unwrap();
            assert_eq!(turn.take_step_growth(), -520);
            drop(foreign);
            assert_eq!(turn.take_step_growth(), 0);
        })
        .unwrap();
        drop(growth);
        check_balances(&task, 0, 0);
    }
}

#[test]
fn only_task_roots_crossing_below_the_guarantee_set_a_hint() {
    let task = growth_task(8 * MIB, 8 * MIB);
    let pool = task.query().pool();
    pool.publish_capacity_bytes(0);
    let observation = task.task_observation();
    let child = task.open_child("Aggregation").unwrap();
    let peer = task.open_peer(MemoryConsumer::Stage(1)).unwrap();
    let shared = task
        .open_peer(MemoryConsumer::Named("RuntimeFilter"))
        .unwrap();
    let mut other = shared.growth();
    other.set_bytes(MIB).unwrap();
    drop(other);
    assert!(!pool.take_task_guarantee_hints());
    assert!(!shared.observe().take_guarantee_hint());
    for source in [&task, &child] {
        let mut direct = task.growth();
        direct.set_bytes(3 * MIB / 4).unwrap();
        let mut growth = source.growth();
        growth.set_bytes(MIB / 2).unwrap();
        growth.set_bytes(MIB / 4).unwrap();
        assert_eq!(observation.accounted_bytes(), MIB as i64);
        assert!(task.is_task_restricted());
        assert!(!pool.take_task_guarantee_hints());
        let before = pool.decrease_version();
        growth.set_bytes(MIB / 4 - 1).unwrap();
        assert!(pool.decrease_version() > before);
        assert!(!task.is_task_restricted());
        assert!(pool.is_full());
        assert!(pool.take_task_guarantee_hints());
        assert!(!peer.observe().take_guarantee_hint());
        assert!(!child.observe().take_guarantee_hint());
        assert!(child.task_observation().take_guarantee_hint());
        assert!(!observation.take_guarantee_hint());
        drop((growth, direct));
        assert!(!pool.take_task_guarantee_hints());
    }
}

#[test]
fn live_child_transfer_restores_the_task_guarantee_without_a_pool_refund() {
    let task = growth_task(4 * MIB, 3 * MIB);
    let pool = task.query().pool();
    pool.publish_capacity_bytes(MIB);
    let child = task.open_child("Aggregation").unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = charged_layout(MIB / 2);
    let block = child.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    let mut growth = task.growth();
    growth.set_bytes(3 * MIB / 4).unwrap();
    let observation = child.task_observation();
    assert_eq!(observation.accounted_bytes(), 5 * MIB as i64 / 4);
    assert!(task.is_task_restricted());
    let before = pool.decrease_version();
    #[cfg(not(miri))]
    let receiver = {
        let receiver = pool.take_decrease_receiver().unwrap();
        receiver.set_nonblocking(true).unwrap();
        receiver
    };
    let _wait = pool.register_decrease_wait();
    drop(child);
    #[cfg(not(miri))]
    assert_eq!(receiver.recv(&mut [0]).unwrap(), 1);
    assert!(pool.decrease_version() > before);
    assert_eq!(pool.accounted_bytes(), 5 * MIB as i64 / 4);
    assert_eq!(pool.residual_bytes(), MIB as i64 / 2);
    assert_eq!(observation.accounted_bytes(), 3 * MIB as i64 / 4);
    assert!(pool.is_full());
    assert!(!task.is_task_restricted());
    assert!(pool.take_task_guarantee_hints());
    assert!(observation.take_guarantee_hint());
    // The final free follows its original record into residual.
    let before = pool.decrease_version();
    unsafe { allocator.dealloc(block, layout) };
    assert!(pool.decrease_version() > before);
    assert!(!pool.is_full());
    assert!(!pool.take_task_guarantee_hints());
    drop(growth);
    check_balances(&task, 0, 0);
}

#[cfg(not(miri))]
#[test]
fn last_byte_refund_and_expansion_each_signal_an_existing_waiter() {
    const GIB: u64 = 1024 * MIB;
    let manager = LocalMemoryManager::for_worker(10 * GIB, 0, 10 * GIB).unwrap();
    let open = |id| {
        manager
            .open_query(id, None)
            .unwrap()
            .open_memory_context(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap()
    };
    let first = open(QUERY);
    let other = open(ExternalRef::new(378, 701));
    let pool = manager.pool().unwrap();
    let receiver = pool.take_decrease_receiver().unwrap();
    receiver.set_nonblocking(true).unwrap();
    let mut a = first.growth();
    let mut b = other.growth();
    a.set_bytes(6 * GIB).unwrap();
    b.set_bytes(6 * GIB).unwrap();
    assert_eq!(pool.accounted_bytes(), 12 * GIB as i64);
    let first_wait = pool.register_decrease_wait();
    let second_wait = pool.register_decrease_wait();
    let mut last = pool.decrease_version();
    let mut receive = |expected, full| {
        assert_eq!(receiver.recv(&mut [0]).unwrap(), 1);
        let next = pool.decrease_version();
        assert!(next > last);
        last = next;
        assert_eq!(pool.accounted_bytes(), expected);
        assert_eq!(pool.is_full(), full);
        assert!(!pool.take_task_guarantee_hints());
    };
    for count in 1..=4 {
        let refund = count * 64 * 1024;
        a.set_bytes(6 * GIB - refund).unwrap();
        receive((12 * GIB - refund) as i64, true);
    }
    a.set_bytes(4 * GIB).unwrap();
    receive(10 * GIB as i64, true);
    a.set_bytes(4 * GIB - 1).unwrap();
    receive(10 * GIB as i64 - 1, false);
    pool.publish_capacity_bytes(10 * GIB - 1);
    assert!(pool.is_full());
    assert_eq!(
        receiver.recv(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
    pool.publish_capacity_bytes(10 * GIB);
    receive(10 * GIB as i64 - 1, false);
    drop((first_wait, second_wait));
    let before = pool.decrease_version();
    drop((a, b));
    assert!(pool.decrease_version() > before);
    assert_eq!(
        receiver.recv(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn join_budget_ranks_shared_builder_bytes_without_requiring_a_permanent_top_slot() {
    let manager = LocalMemoryManager::for_worker(4 * MIB, MIB, 2 * MIB).unwrap();
    let query = manager.open_query(QUERY, None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let task = query
        .open_memory_context(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let mut balances = Vec::new();
    for (name, bytes) in [
        ("HashBuilderOperator", 8),
        ("HashBuilderOperator", 12),
        ("Scan", 50),
        ("Exchange", 40),
        ("Root", 30),
    ] {
        let context = task.open_child(name).unwrap();
        let mut balance = context.growth();
        balance.set_bytes(bytes).unwrap();
        balances.push((context, balance));
    }
    let ranking = || {
        query
            .top_consumers()
            .into_iter()
            .map(|row| (row.consumer, row.bytes))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        ranking(),
        [
            (MemoryConsumer::Named("Scan"), 50),
            (MemoryConsumer::Named("Exchange"), 40),
            (MemoryConsumer::Named("Root"), 30),
        ]
    );
    assert_eq!(balances[0].0.accounted_bytes(), 8);
    assert_eq!(balances[1].0.accounted_bytes(), 12);
    drop(balances.pop());
    assert_eq!(
        ranking(),
        [
            (MemoryConsumer::Named("Scan"), 50),
            (MemoryConsumer::Named("Exchange"), 40),
            (MemoryConsumer::Named("HashBuilderOperator"), 20),
        ]
    );
    drop(balances);
    assert!(ranking().is_empty());
}
