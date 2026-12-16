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
    Instance(Arc<TrackedStateAllocator>),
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

    pub(crate) fn reserve_operation<T, E: AllocationRefusalSource>(
        &self,
        operation: &str,
        reserve: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, KernelFailure> {
        let project_container = |source| self.allocation_error(operation, source);
        match self {
            Self::Instance(host) => reserve_with_receipt(
                AllocationOperationOwner::of(host.as_ref()),
                reserve,
                project_container,
            ),
            Self::Tracker(_) => reserve().map_err(project_container),
        }
    }

    fn tracker(&self) -> &MemTracker {
        let Self::Tracker(tracker) = self else {
            unreachable!("the governed allocator uses the original instance host")
        };
        tracker
    }

    fn allocate_instance(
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

    unsafe fn resize_instance(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
        zeroed: bool,
    ) -> Result<NonNull<[u8]>, AllocError> {
        // Keep the old block until the complete replacement has a recorded growth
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
        if let Self::Instance(host) = self {
            return Self::allocate_instance(host, layout);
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
        if let Self::Instance(host) = self {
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
        if let Self::Instance(_) = self {
            return unsafe { self.resize_instance(pointer, old_layout, new_layout, false) };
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
        if let Self::Instance(_) = self {
            return unsafe { self.resize_instance(pointer, old_layout, new_layout, true) };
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
        if let Self::Instance(_) = self {
            return unsafe { self.resize_instance(pointer, old_layout, new_layout, false) };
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
mod tests;
