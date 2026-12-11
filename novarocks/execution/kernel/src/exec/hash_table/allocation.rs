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

use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::Arc;

use allocator_api2::alloc::{AllocError, Allocator, Global};
use allocator_api2::vec::Vec as AllocVec;
use novarocks_functions::allocation_failure::{
    AllocationOperationOwner, AllocationRefusalSource, record_reserve_refusal, reserve_with_receipt,
};
use novarocks_functions::{AggregateStateAllocator, KernelFailure};

use crate::runtime::mem_tracker::MemTracker;
use crate::runtime::query_memory::QueryMemoryBinding;
use crate::runtime::tracked_state_allocator::TrackedStateAllocator;

/// Cloneable allocator shared by heap containers owned by an execution state.
/// It only clones the already-owned tracker and therefore creates no separate
/// per-state accounting allocation. Every successful allocation is charged by
/// its exact `Layout`. A grow
/// reserves the complete replacement allocation before the underlying
/// allocator is invoked, then releases the old layout only after success. This
/// intentionally accounts the conservative `old + new` reallocation peak.
#[derive(Clone)]
pub(crate) enum AggregateAllocator {
    Tracker(Arc<MemTracker>),
    Funded(Arc<TrackedStateAllocator>),
}

impl std::fmt::Debug for AggregateAllocator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AggregateAllocator")
            .finish_non_exhaustive()
    }
}

impl novarocks_functions::aggregate_scalar::ScalarStateAllocator for AggregateAllocator {
    fn try_reserve_operation<T, E: AllocationRefusalSource>(
        &self,
        operation: &str,
        reserve: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, KernelFailure> {
        self.reserve_operation(operation, reserve)
    }

    fn scalar_allocation_error<
        E: novarocks_functions::allocation_failure::AllocationRefusalSource,
    >(
        &self,
        _operation: &str,
        source: E,
    ) -> novarocks_functions::KernelFailure {
        self.allocation_error(_operation, source)
    }
}
#[cfg(test)]
#[derive(Clone, Copy, Debug)]
struct AggregateRequestExtent {
    bytes: usize,
}
#[cfg(test)]
impl std::fmt::Display for AggregateRequestExtent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "aggregate byte request {} exceeds the signed tracker request extent",
            self.bytes
        )
    }
}
#[cfg(test)]
impl std::error::Error for AggregateRequestExtent {}
#[cfg(test)]
impl novarocks_failure_types::FailureProjection for AggregateRequestExtent {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use novarocks_failure_types::{
            FailureClass, FailureFact, ResourceDimension, ResourceFacts,
        };
        FailureFact::new(
            FailureClass::Resource,
            crate::runtime::task::ExecutionReason::AggregateRequestExtent.reason(),
        )
        .with_resource(ResourceFacts {
            request_scope: None,
            constraint_scope: None,
            dimension: ResourceDimension::Bytes,
            requested: u64::try_from(self.bytes).ok(),
            required_growth: None,
            limit: Some(i64::MAX as u64),
            live: None,
            committed: None,
        })
    }
}
#[cfg(test)]
impl novarocks_failure_types::OuterFailureProjection for AggregateRequestExtent {}

impl AggregateAllocator {
    pub(crate) fn new(tracker: Arc<MemTracker>) -> Self {
        Self::Tracker(tracker)
    }

    /// Use the original tracker author without allocating a refusal message.
    /// Containers still pay their actual Layout, including old + new growth.
    pub(crate) fn new_nominal(tracker: Arc<MemTracker>) -> Self {
        Self::Tracker(tracker)
    }

    pub(crate) fn for_aggregate(
        tracker: Arc<MemTracker>,
        binding: Option<&QueryMemoryBinding>,
    ) -> Result<Self, KernelFailure> {
        if binding.and_then(QueryMemoryBinding::memory_scope).is_some() {
            let host = TrackedStateAllocator::for_aggregate(tracker, binding)?;
            return Ok(Self::Funded(Arc::new(host)));
        }
        Ok(Self::Tracker(tracker))
    }

    pub(crate) fn reserve_operation<T, E: AllocationRefusalSource>(
        &self,
        operation: &str,
        reserve: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, KernelFailure> {
        let project_container = |source| self.allocation_error(operation, source);
        match self {
            Self::Funded(host) => reserve_with_receipt(
                AllocationOperationOwner::of(host.as_ref()),
                reserve,
                project_container,
            ),
            Self::Tracker(_) => reserve().map_err(project_container),
        }
    }

    fn tracker(&self) -> &MemTracker {
        let Self::Tracker(tracker) = self else {
            unreachable!("the governed allocator uses the original funded host")
        };
        tracker
    }

    fn allocate_funded(
        host: &TrackedStateAllocator,
        layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            return Global.allocate(layout);
        }
        match host.allocate(layout) {
            Ok(pointer) => Ok(NonNull::slice_from_raw_parts(pointer, layout.size())),
            Err(cause) => {
                let _ = record_reserve_refusal(AllocationOperationOwner::of(host), cause);
                Err(AllocError)
            }
        }
    }

    unsafe fn resize_funded(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
        zeroed: bool,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // Keep the old block and funding until there is a complete new grant
        // and actual allocation. The old allocation remains valid on refusal.
        let block = if zeroed {
            self.allocate_zeroed(new_layout)?
        } else {
            self.allocate(new_layout)?
        };
        // SAFETY: caller owns the outgoing block. The new distinct block
        // accepts the copied prefix and occupies the exact requested layout.
        unsafe {
            std::ptr::copy_nonoverlapping(
                pointer.as_ptr(),
                block.cast::<u8>().as_ptr(),
                old_layout.size().min(new_layout.size()),
            );
            self.deallocate(pointer, old_layout);
        }
        Ok(block)
    }

    pub(crate) fn allocation_error<
        E: novarocks_functions::allocation_failure::AllocationRefusalSource,
    >(
        &self,
        operation: &str,
        source: E,
    ) -> novarocks_functions::KernelFailure {
        novarocks_functions::KernelFailure::from_domain(
            novarocks_functions::allocation_failure::AllocationRefusal::new(operation, source),
        )
    }

    /// Reserves bounded headroom for a temporary allocation performed by a
    /// library that cannot accept our allocator. The caller must prove the
    /// supplied byte bound covers the library's complete live allocation
    /// graph for the guarded operation.
    #[cfg(test)]
    pub(crate) fn reserve_transient(
        &self,
        bytes: usize,
        _operation: &str,
    ) -> Result<AggregateTransientReservation, novarocks_functions::KernelFailure> {
        let signed = i64::try_from(bytes).map_err(|_| {
            novarocks_functions::KernelFailure::from_domain(AggregateRequestExtent { bytes })
        })?;
        if let Err(source) = self.tracker().consume_and_check_limit_nominal(signed) {
            self.tracker().release(signed);
            use novarocks_failure_types::FailureProjection;
            return Err(novarocks_functions::KernelFailure::Capacity(
                novarocks_functions::KernelCapacityRefusal::new(
                    source.failure_fact().reason(),
                    source.requested,
                    source.limit,
                    source.committed,
                ),
            ));
        }
        Ok(AggregateTransientReservation {
            allocator: self.clone(),
            bytes,
        })
    }

    fn try_charge(&self, bytes: usize) -> Result<(), AllocError> {
        if bytes == 0 {
            return Ok(());
        }
        let Ok(bytes) = i64::try_from(bytes) else {
            return Err(AllocError);
        };
        match self.tracker().consume_and_check_limit_nominal(bytes) {
            Ok(()) => Ok(()),
            Err(_) => {
                self.tracker().release(bytes);
                Err(AllocError)
            }
        }
    }

    fn release_charge(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        self.tracker().release(bytes_to_i64(bytes));
    }

    fn allocation_failed(&self, bytes: usize) {
        self.release_charge(bytes);
    }
}

#[cfg(test)]
pub(crate) struct AggregateTransientReservation {
    allocator: AggregateAllocator,
    bytes: usize,
}

/// Persistent query-memory charge used only by allocator contract tests.
#[cfg(test)]
pub(crate) struct AggregateRetainedCharge {
    allocator: AggregateAllocator,
    bytes: usize,
}

#[cfg(test)]
impl AggregateRetainedCharge {
    pub(crate) fn new(allocator: AggregateAllocator) -> Self {
        Self {
            allocator,
            bytes: 0,
        }
    }

    pub(crate) fn reserve_operation(
        &self,
        additional_headroom_bytes: usize,
        operation: &str,
    ) -> Result<AggregateTransientReservation, novarocks_functions::KernelFailure> {
        self.allocator
            .reserve_transient(additional_headroom_bytes, operation)
    }

    /// Converts the retained portion of a successful operation reservation
    /// into this persistent charge without charging the tracker twice.
    pub(crate) fn reconcile_under_reservation(
        &mut self,
        new_bytes: usize,
        reservation: &mut AggregateTransientReservation,
    ) -> Result<(), novarocks_functions::KernelFailure> {
        novarocks_functions::opaque_memory::reconcile_opaque_retained(
            &mut self.bytes,
            &mut reservation.bytes,
            new_bytes,
            |bytes| self.allocator.release_charge(bytes),
        )
        .map_err(novarocks_functions::KernelFailure::from_domain)
    }
}

#[cfg(test)]
impl Drop for AggregateTransientReservation {
    fn drop(&mut self) {
        self.allocator.release_charge(self.bytes);
    }
}

#[cfg(test)]
impl Drop for AggregateRetainedCharge {
    fn drop(&mut self) {
        self.allocator.release_charge(self.bytes);
    }
}

pub(crate) type AggregateVec<T> = AllocVec<T, AggregateAllocator>;

unsafe impl Allocator for AggregateAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if let Self::Funded(host) = self {
            return Self::allocate_funded(host, layout);
        }
        self.try_charge(layout.size())?;
        match Global.allocate(layout) {
            Ok(block) => Ok(block),
            Err(error) => {
                self.allocation_failed(layout.size());
                Err(error)
            }
        }
    }

    unsafe fn deallocate(&self, pointer: NonNull<u8>, layout: Layout) {
        if let Self::Funded(host) = self {
            // SAFETY: the same host produced this block.
            if layout.size() == 0 {
                unsafe { Global.deallocate(pointer, layout) };
            } else {
                unsafe { host.release(pointer, layout) };
            }
            return;
        }
        unsafe { Global.deallocate(pointer, layout) };
        self.release_charge(layout.size());
    }

    unsafe fn grow(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        if let Self::Funded(_) = self {
            return unsafe { self.resize_funded(pointer, old_layout, new_layout, false) };
        }
        self.try_charge(new_layout.size())?;
        match unsafe { Global.grow(pointer, old_layout, new_layout) } {
            Ok(block) => {
                self.release_charge(old_layout.size());
                Ok(block)
            }
            Err(error) => {
                self.allocation_failed(new_layout.size());
                Err(error)
            }
        }
    }

    unsafe fn grow_zeroed(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        if let Self::Funded(_) = self {
            return unsafe { self.resize_funded(pointer, old_layout, new_layout, true) };
        }
        self.try_charge(new_layout.size())?;
        match unsafe { Global.grow_zeroed(pointer, old_layout, new_layout) } {
            Ok(block) => {
                self.release_charge(old_layout.size());
                Ok(block)
            }
            Err(error) => {
                self.allocation_failed(new_layout.size());
                Err(error)
            }
        }
    }

    unsafe fn shrink(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        if let Self::Funded(_) = self {
            return unsafe { self.resize_funded(pointer, old_layout, new_layout, false) };
        }
        // `realloc` is permitted to allocate the replacement before releasing
        // the old block even when the requested layout is smaller. Reserve
        // that complete replacement peak for the same reason as `grow`.
        self.try_charge(new_layout.size())?;
        match unsafe { Global.shrink(pointer, old_layout, new_layout) } {
            Ok(block) => {
                self.release_charge(old_layout.size());
                Ok(block)
            }
            Err(error) => {
                self.allocation_failed(new_layout.size());
                Err(error)
            }
        }
    }
}

fn bytes_to_i64(bytes: usize) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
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
            .open_memory_scope(
                &Arc::new(AttemptMemoryLimit::new()),
                MemoryConsumer::Stage(1),
            )
            .unwrap();
        let id = QueryExecutionId::new(QueryId::new(1, 2), AttemptId::new(1).unwrap()).unwrap();
        let binding = QueryMemoryBinding::for_worker_scope(id, &manager, scope).unwrap();
        let allocator = AggregateAllocator::for_aggregate(
            MemTracker::new_root("actual aggregate reserve"),
            Some(&binding),
        )
        .unwrap();
        (manager, query, allocator)
    }

    #[test]
    fn funded_aggregate_reserve_preserves_query_pool_and_allocator_refusals() {
        const ORIGINAL: u64 = 8;
        const REPLACEMENT: u64 = 24;
        let query_limit = memory_reason::EXCEEDED_LOCAL_MEMORY_LIMIT;
        let pool_full = memory_reason::PREPAID_POOL_FULL;
        let underlying = novarocks_failure_types::FailureReason::new(
            domain::KERNEL,
            std::num::NonZeroU16::new(169).unwrap(),
        );
        for reason in [query_limit, pool_full, underlying] {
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
            let blocker = if reason == pool_full {
                let other = manager.open_query(ExternalRef::new(1, 3), None).unwrap();
                let scope = other
                    .open_memory_scope(
                        &Arc::new(AttemptMemoryLimit::new()),
                        MemoryConsumer::Stage(1),
                    )
                    .unwrap();
                let credit = scope
                    .try_prepaid(POOL - ORIGINAL - REPLACEMENT + 1)
                    .unwrap();
                Some((scope, credit))
            } else {
                None
            };
            if reason == underlying {
                let AggregateAllocator::Funded(host) = &allocator else {
                    unreachable!()
                };
                host.refuse_next_funded_layout();
            }
            assert_eq!(query.accounted_bytes(), ORIGINAL as i64);
            let process_before = pool.accounted_bytes();
            let error = allocator
                .reserve_operation("reserve actual replacement", || values.try_reserve_exact(2))
                .unwrap_err();
            let fact = error.failure_fact();
            assert_eq!(fact.reason(), reason);
            if reason != pool_full {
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
            drop(blocker);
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
        let AggregateAllocator::Funded(host) = &allocator else {
            unreachable!()
        };
        host.refuse_next_funded_layout();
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
        let tracker = MemTracker::new_root("ordered-topn-nominal-growth");
        tracker.install_limit_once(16).unwrap();
        let mut values =
            AggregateVec::<u64>::new_in(AggregateAllocator::new_nominal(Arc::clone(&tracker)));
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
        let tracker = MemTracker::new_root("ordered-topn-nominal-shrink");
        tracker.install_limit_once(8).unwrap();
        let allocator = AggregateAllocator::new_nominal(Arc::clone(&tracker));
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
        let tracker = MemTracker::new_root("transient refusal");
        tracker.install_limit_once(8).unwrap();
        let weak = Arc::downgrade(&tracker);
        let allocator = AggregateAllocator::new(tracker.clone());
        let error = match allocator.reserve_transient(16, "numeric overflow authentication failure")
        {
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
        let tracker = MemTracker::new_root("aggregate-test");
        tracker.install_limit_once(8).unwrap();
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
        let tracker = MemTracker::new_root("aggregate-shrink-test");
        tracker.install_limit_once(8).unwrap();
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
        let tracker = MemTracker::new_root("aggregate-manual-charge-test");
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
}
