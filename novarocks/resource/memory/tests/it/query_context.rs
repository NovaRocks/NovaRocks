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
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, PrepaidMemoryError,
    QueryMemoryError,
    attribution::{AttributingAllocator, binding},
    lane::SLOT_QUANTUM_BYTES,
};

const QUERY: ExternalRef = ExternalRef::new(377, 701);
const MIB: u64 = SLOT_QUANTUM_BYTES;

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
    let observation = novarocks_memory::MemoryAuthority::observation_only(4 * MIB).unwrap();
    let service = observation.root().create_lane_shards();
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
