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
#[cfg(test)]
use crate::runtime::layout_probe::LayoutProbe;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_failure_types::{FailureProjection, ResourceScope, domain, memory_reason};
use novarocks_memory::{
    AttemptMemoryLimit, ExternalRef, LocalMemoryManager, MemoryConsumer, QueryContext,
};

const POOL: u64 = 1 << 20;

fn funded_fixture(limit: u64) -> (LocalMemoryManager, QueryContext, AggregateAllocator) {
    let manager = LocalMemoryManager::for_worker(POOL, 0, POOL).unwrap();
    let query = manager
        .open_query(ExternalRef::new(1, 2), Some(limit))
        .unwrap();
    let scope = query
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let id = QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap();
    let binding =
        crate::runtime::query_memory::QueryMemoryBinding::for_worker_context(id, &manager, scope)
            .unwrap()
            .for_operator("Operator", None);
    let allocator = AggregateAllocator(Arc::new(
        TrackedStateAllocator::for_aggregate(binding.operator_memory_context().unwrap()).unwrap(),
    ));
    (manager, query, allocator)
}

#[test]
fn funded_aggregate_reserve_preserves_query_pool_and_allocator_refusals() {
    const ORIGINAL: u64 = 8;
    const REPLACEMENT: u64 = 24;
    let query_limit = memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT;

    let underlying = novarocks_failure_types::FailureReason::new(
        domain::KERNEL,
        std::num::NonZeroU16::new(169).unwrap(),
    );
    for reason in [query_limit, underlying] {
        let limit = if reason == query_limit {
            ORIGINAL + REPLACEMENT - 1
        } else {
            POOL
        };
        let (manager, query, allocator) = funded_fixture(limit);
        let pool = manager.pool().unwrap();
        let mut values = AggregateVec::<u64>::new_in(allocator.clone());
        allocator
            .reserve_operation("initial state", || values.try_reserve_exact(1))
            .unwrap();
        values.push(42);
        if reason == underlying {
            let AggregateAllocator(host) = &allocator;
            host.refuse_next_layout();
        }
        assert_eq!(query.accounted_bytes(), ORIGINAL as i64);
        let process_before = pool.accounted_bytes();
        let error = allocator
            .reserve_operation("reserve actual replacement", || values.try_reserve_exact(2))
            .unwrap_err();
        let fact = error.failure_fact();
        assert_eq!(fact.reason(), reason);
        {
            let resource = fact.resource().unwrap();
            assert_eq!(resource.requested, Some(REPLACEMENT));
            assert_eq!(
                resource.constraint_scope,
                (reason == query_limit).then_some(ResourceScope::Query)
            );
        }
        assert_eq!(values.capacity(), 1);
        assert_eq!(values.as_slice(), &[42]);
        assert_eq!(query.accounted_bytes(), ORIGINAL as i64);
        assert_eq!(pool.accounted_bytes(), process_before);

        allocator
            .reserve_operation("retry actual replacement", || values.try_reserve_exact(1))
            .unwrap();
        assert_eq!(values.as_slice(), &[42]);
        assert_eq!(query.accounted_bytes(), 16);
        drop(values);
        assert_eq!(query.accounted_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);
    }
}

#[test]
fn concurrent_reserves_on_one_funded_host_consume_their_own_failure() {
    let (manager, query, allocator) = funded_fixture(32);
    let mut first = AggregateVec::<u64>::new_in(allocator.clone());
    let mut second = AggregateVec::<u64>::new_in(allocator.clone());
    allocator
        .reserve_operation("first state", || first.try_reserve_exact(1))
        .unwrap();
    allocator
        .reserve_operation("second state", || second.try_reserve_exact(1))
        .unwrap();
    first.push(7);
    second.push(9);
    let AggregateAllocator(host) = &allocator;
    host.refuse_next_layout();
    let barrier = std::sync::Barrier::new(2);
    let (larger, smaller) = std::thread::scope(|threads| {
        let larger = threads.spawn(|| {
            allocator
                .reserve_operation("larger replacement", || {
                    barrier.wait();
                    first.try_reserve_exact(3)
                })
                .unwrap_err()
        });
        let smaller = threads.spawn(|| {
            allocator
                .reserve_operation("smaller replacement", || {
                    barrier.wait();
                    second.try_reserve_exact(1)
                })
                .unwrap_err()
        });
        (larger.join().unwrap(), smaller.join().unwrap())
    });
    let limit = larger.failure_fact();
    let actual = smaller.failure_fact();
    assert_eq!(limit.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
    assert_eq!(limit.resource().unwrap().requested, Some(32));
    assert_eq!(actual.reason().domain(), domain::KERNEL.get());
    assert_eq!(actual.resource().unwrap().requested, Some(16));
    assert_eq!(first.as_slice(), &[7]);
    assert_eq!(second.as_slice(), &[9]);
    assert_eq!(query.accounted_bytes(), 16);
    drop(first);
    drop(second);
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
}

#[test]
fn ordered_topn_owned_nominal_vector_growth_keeps_live_backing_on_refusal() {
    let tracker = LayoutProbe::new("ordered-topn-nominal-growth");
    tracker.reject_above(16);
    let mut values = AggregateVec::<u64>::new_in(AggregateAllocator::new(Arc::clone(&tracker)));
    values.try_reserve_exact(2).unwrap();
    values.extend_from_slice(&[7, 9]);
    assert_eq!(tracker.current(), 16);
    let capacity = values.capacity();
    assert!(values.try_reserve_exact(1).is_err());
    assert_eq!(values.capacity(), capacity);
    assert_eq!(values.as_slice(), &[7, 9]);
    assert_eq!(tracker.current(), 16);
    drop(values);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn ordered_topn_owned_nominal_shrink_reserves_old_and_new_before_replacement() {
    let tracker = LayoutProbe::new("ordered-topn-nominal-shrink");
    tracker.reject_above(8);
    let allocator = AggregateAllocator::new(Arc::clone(&tracker));
    let old = Layout::from_size_align(8, 8).unwrap();
    let replacement = Layout::from_size_align(4, 8).unwrap();
    let block = allocator.allocate(old).unwrap();
    let pointer = NonNull::new(block.as_ptr() as *mut u8).unwrap();
    // SAFETY: this allocator created the block with exactly `old`.
    assert!(unsafe { allocator.shrink(pointer, old, replacement) }.is_err());
    assert_eq!(tracker.current(), 8);
    // SAFETY: failed shrink retained the original pointer and Layout.
    unsafe { allocator.deallocate(pointer, old) };
    assert_eq!(tracker.current(), 0);
}

#[test]
fn transient_refusal_keeps_original_limit_facts_and_no_tracker_owner() {
    use novarocks_failure_types::{FailureClass, FailureProjection, domain};
    let tracker = LayoutProbe::new("transient refusal");
    tracker.reject_above(8);
    let weak = Arc::downgrade(&tracker);
    let allocator = AggregateAllocator::new(tracker.clone());
    let error = match allocator.reserve_transient(16, "numeric overflow authentication failure") {
        Err(error) => error,
        Ok(_) => panic!("request exceeds the original tracker limit"),
    };
    assert_eq!(
        tracker.current(),
        0,
        "failed prospective charge rolls back before publication"
    );
    let fact = error.failure_fact();
    assert_eq!(fact.class(), FailureClass::Resource);
    assert_eq!(fact.reason().domain(), domain::MEMORY.get());
    assert_eq!(fact.reason().code(), 8);
    let resource = fact.resource().unwrap();
    assert_eq!(
        (resource.requested, resource.limit, resource.committed),
        (Some(16), Some(8), Some(16))
    );
    drop(allocator);
    drop(tracker);
    assert!(
        weak.upgrade().is_none(),
        "error facts do not extend the tracker lifetime"
    );
    assert_eq!(error.failure_fact(), fact);
}

#[test]
fn rejects_growth_before_allocation_and_releases_exact_layouts() {
    let tracker = LayoutProbe::new("aggregate-test");
    tracker.reject_above(8);
    let allocator = AggregateAllocator::new(Arc::clone(&tracker));
    let mut values = AggregateVec::<u64>::new_in(allocator.clone());

    values.try_reserve_exact(1).unwrap();
    values.push(0);
    assert_eq!(tracker.current(), 8);

    let capacity = values.capacity();
    let source = values.try_reserve_exact(1).unwrap_err();
    assert_eq!(values.capacity(), capacity);
    assert_eq!(tracker.current(), 8);
    use novarocks_failure_types::FailureProjection;
    let error = allocator.allocation_error("grow aggregate vector", source);
    let fact = error.failure_fact();
    assert_eq!(
        fact.class(),
        novarocks_failure_types::FailureClass::Resource
    );
    assert_eq!(fact.resource().unwrap().requested, Some(16));
    assert_eq!(fact.resource().unwrap().limit, None);
    assert_eq!(fact.resource().unwrap().committed, None);

    drop(values);
    assert_eq!(tracker.current(), 0);
}

#[test]
fn rejects_shrink_reallocation_peak_before_calling_global_allocator() {
    let tracker = LayoutProbe::new("aggregate-shrink-test");
    tracker.reject_above(8);
    let allocator = AggregateAllocator::new(Arc::clone(&tracker));
    let old_layout = Layout::from_size_align(8, 8).unwrap();
    let new_layout = Layout::from_size_align(4, 8).unwrap();
    let block = allocator.allocate(old_layout).unwrap();
    assert_eq!(tracker.current(), 8);

    let pointer = NonNull::new(block.as_ptr() as *mut u8).unwrap();
    assert!(unsafe { allocator.shrink(pointer, old_layout, new_layout) }.is_err());
    assert_eq!(tracker.current(), 8);

    unsafe { allocator.deallocate(pointer, old_layout) };
    assert_eq!(tracker.current(), 0);
}

#[test]
fn operation_reservation_transfers_only_retained_growth() {
    let tracker = LayoutProbe::new("aggregate-manual-charge-test");
    let allocator = AggregateAllocator::new(Arc::clone(&tracker));
    {
        let mut retained = AggregateRetainedCharge::new(allocator);
        let mut reservation = retained
            .reserve_operation(128, "manual allocation")
            .expect("reserve peak");
        assert_eq!(tracker.current(), 128);
        retained
            .reconcile_under_reservation(48, &mut reservation)
            .expect("retain successful allocation");
        drop(reservation);
        assert_eq!(tracker.current(), 48);

        let mut reservation = retained
            .reserve_operation(32, "manual shrink")
            .expect("reserve shrink peak");
        retained
            .reconcile_under_reservation(16, &mut reservation)
            .expect("release retained shrink");
        drop(reservation);
        assert_eq!(tracker.current(), 16);
    }
    assert_eq!(tracker.current(), 0);
}

#[test]
fn aggregate_growth_overcommits_the_pool_and_preserves_both_layouts() {
    let (manager, query, allocator) = funded_fixture(POOL);
    let other = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
    let scope = other
        .open_memory_context(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let mut blocker = scope.growth();
    blocker.set_bytes(POOL).unwrap();
    let mut values = AggregateVec::<u64>::new_in(allocator.clone());
    allocator
        .reserve_operation("initial state", || values.try_reserve_exact(1))
        .unwrap();
    values.push(42);
    allocator
        .reserve_operation("replacement", || values.try_reserve_exact(2))
        .unwrap();
    assert_eq!(values.as_slice(), &[42]);
    assert_eq!(query.peak_bytes(), 32);
    assert_eq!(query.accounted_bytes(), 24);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    assert_eq!(manager.pool().unwrap().accounted_bytes(), POOL as i64 + 24);
    drop((values, blocker));
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
}

#[test]
fn aggregate_reserve_returns_the_original_pending_report_once() {
    use crate::runtime::{query_memory::OperatorMemoryContext, task::ExecutionFailure};
    use novarocks_memory::attribution::AttributingAllocator;
    use std::alloc::{GlobalAlloc, System};
    let task = crate::runtime::query_memory::test_task_memory_context(100 * 1024);
    let owner = OperatorMemoryContext::new(task.clone(), "Operator", None);
    let host = TrackedStateAllocator::for_aggregate(&owner).unwrap();
    let allocator = AggregateAllocator(Arc::new(host));
    let mut values = AggregateVec::<u8>::new_in(allocator.clone());
    let mut previous = task.growth();
    previous.set_bytes(90 * 1024).unwrap();
    let real = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(20 * 1024 - 8, 8).unwrap();
    let mut calls = 0;
    task.run(|| {
        // SAFETY: release this successful allocation with the same layout below.
        let block = unsafe { real.alloc(layout) };
        assert!(!block.is_null());
        let failure = allocator
            .reserve_operation("aggregate reserve after real growth", || {
                calls += 1;
                values.try_reserve_exact(8 * 1024)
            })
            .unwrap_err();
        let failure = ExecutionFailure::from(failure);
        let fact = failure.failure_fact();
        assert_eq!(fact.reason(), memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT);
        let resource = fact.resource().unwrap();
        assert_eq!(resource.requested, Some(20 * 1024));
        assert_eq!(resource.required_growth, None);
        assert_eq!(resource.committed, Some(90 * 1024));
        assert_eq!(values.capacity(), 0);
        assert_eq!(task.query().outstanding_growth_bytes(), 90 * 1024);
        unsafe { real.dealloc(block, layout) };
    })
    .unwrap();
    assert_eq!(calls, 1);
    drop(previous);
    assert_eq!(task.query().accounted_bytes(), 0);
    assert_eq!(task.query().outstanding_growth_bytes(), 0);
}

// Explicit small blocks do not require the process allocator. A second
// post for either container would exceed this limit.
#[test]
fn posted_replacement_moves_threads_and_excludes_independent_reserves() {
    use crate::exec::pipeline::driver_step::PendingGrowth;
    let (manager, query, allocator) = funded_fixture(40);
    let context = allocator.0.instance_context().unwrap();
    let mut keys = AggregateVec::<u64>::new_in(allocator.clone());
    let mut classes = AggregateVec::<u64>::new_in(allocator.clone());
    keys.try_reserve_exact(1).unwrap();
    keys.push(42);
    let posted = PendingGrowth::post(context, 32).unwrap();
    assert_eq!(query.outstanding_growth_bytes(), 32);
    let balance = std::thread::scope(|threads| {
        threads
            .spawn(|| {
                allocator
                    .reserve_posted("keys", posted.balance, || {
                        let independent = || {
                            let mut other = AggregateVec::<u64>::new_in(allocator.clone());
                            let error = allocator
                                .reserve_operation("independent", || other.try_reserve_exact(1))
                                .unwrap_err();
                            assert_eq!(
                                error.failure_fact().reason(),
                                memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT
                            );
                        };
                        independent();
                        std::thread::scope(|s| s.spawn(independent).join().unwrap());
                        keys.try_reserve_exact(2)
                    })
                    .unwrap()
            })
            .join()
            .unwrap()
    });
    assert_eq!(keys.as_slice(), &[42]);
    assert_eq!(balance.remaining_bytes(), 8);
    let balance = allocator
        .reserve_posted("classes", balance, || classes.try_reserve_exact(1))
        .unwrap();
    assert_eq!(balance.remaining_bytes(), 0);
    assert_eq!(query.accounted_bytes(), 32);
    assert_eq!(context.peak_bytes(), 40);
    assert_eq!(query.outstanding_growth_bytes(), 0);
    drop((keys, classes));
    assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
}

#[test]
fn posted_reserve_charges_excess_and_refunds_unused_or_refused_capacity() {
    let (manager, query, allocator) = funded_fixture(1024);
    let context = allocator.0.instance_context().unwrap();
    for (size, expected) in [(0, 0), (511, 511), (512, 520)] {
        assert_eq!(
            allocator
                .0
                .growth_bytes(Layout::from_size_align(size, 1).unwrap())
                .unwrap(),
            expected
        );
    }
    for (target, refuse) in [(8, false), (24, false), (24, true)] {
        let mut values = AggregateVec::<u64>::new_in(allocator.clone());
        let mut balance = context.growth();
        balance.set_bytes(target).unwrap();
        if refuse {
            allocator.0.refuse_next_layout();
        }
        let result = allocator.reserve_posted("classes", balance, || values.try_reserve_exact(2));
        if refuse {
            assert!(result.is_err());
            assert_eq!(values.capacity(), 0);
        } else {
            let remaining = result.unwrap();
            assert_eq!(remaining.remaining_bytes(), target.saturating_sub(16));
            drop(remaining);
            assert_eq!(query.accounted_bytes(), 16);
        }
        assert_eq!(query.outstanding_growth_bytes(), 0);
        drop(values);
        assert_eq!(manager.pool().unwrap().accounted_bytes(), 0);
    }
}
