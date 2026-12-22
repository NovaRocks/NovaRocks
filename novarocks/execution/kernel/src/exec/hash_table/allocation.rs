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

use crate::runtime::tracked_state_allocator::TrackedStateAllocator;
/// A container and its backing state share the original allocation host.
#[derive(Clone)]
pub(crate) struct AggregateAllocator(pub(crate) Arc<TrackedStateAllocator>);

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

// allocator_api2 callbacks have no per-reserve argument. Move the balance
// into the current reserve only, never into the shared allocator. A nested
// independent reserve masks it even when using exactly the same host.
struct PostedReserve {
    host: AllocationOperationOwner,
    balance: novarocks_memory::MemoryGrowth,
}

thread_local! {
    static POSTED: std::cell::Cell<Option<PostedReserve>> = const { std::cell::Cell::new(None) };
}

struct RestoreReserve(Option<PostedReserve>);
impl Drop for RestoreReserve {
    fn drop(&mut self) {
        POSTED.set(self.0.take());
    }
}

impl AggregateAllocator {
    #[cfg(test)]
    pub(crate) fn new(probe: Arc<crate::runtime::layout_probe::LayoutProbe>) -> Self {
        Self(crate::runtime::tracked_state_allocator::expression_allocation_host(probe))
    }
    pub(crate) fn reserve_operation<T, E: AllocationRefusalSource>(
        &self,
        operation: &str,
        reserve: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, KernelFailure> {
        let _restore = RestoreReserve(POSTED.take());
        self.reserve_with_failure(operation, reserve)
    }

    // Design: ADR-0367 (docs/adr/ADR-0367-resume-operator-growth-and-retain-shared-build-memory.md)
    /// One synchronous reserve against the original balance. Pass any
    /// remainder to the next container in this same directory replacement.
    pub(crate) fn reserve_posted<E: AllocationRefusalSource>(
        &self,
        operation: &str,
        balance: novarocks_memory::MemoryGrowth,
        reserve: impl FnOnce() -> Result<(), E>,
    ) -> Result<novarocks_memory::MemoryGrowth, KernelFailure> {
        let _restore = RestoreReserve(POSTED.replace(Some(PostedReserve {
            host: AllocationOperationOwner::of(self.0.as_ref()),
            balance,
        })));
        self.reserve_with_failure(operation, reserve)?;
        Ok(POSTED.take().expect("original directory reserve").balance)
    }

    fn reserve_with_failure<T, E: AllocationRefusalSource>(
        &self,
        operation: &str,
        reserve: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, KernelFailure> {
        let project_container = |source| self.allocation_error(operation, source);
        reserve_with_receipt(
            AllocationOperationOwner::of(self.0.as_ref()),
            reserve,
            project_container,
        )
    }
    fn allocate_instance(
        host: &TrackedStateAllocator,
        layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            return Global.allocate(layout);
        }
        let mut posted = POSTED.take();
        let result = match &mut posted {
            Some(request) if request.host == AllocationOperationOwner::of(host) => {
                host.allocate_posted(layout, &mut request.balance)
            }
            _ => host.allocate(layout),
        };
        POSTED.set(posted);
        match result {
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
        novarocks_functions::opaque_memory::OpaqueAllocationHost::reserve_opaque(
            self.0.as_ref(),
            signed as usize,
        )?;
        Ok(AggregateTransientReservation {
            allocator: self.clone(),
            bytes,
        })
    }

    #[cfg(test)]
    fn release_charge(&self, bytes: usize) {
        novarocks_functions::opaque_memory::OpaqueAllocationHost::release_opaque(
            self.0.as_ref(),
            bytes,
        );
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
            |bytes| {
                novarocks_functions::opaque_memory::OpaqueAllocationHost::reserve_opaque(
                    self.allocator.0.as_ref(),
                    bytes,
                )
            },
            |bytes| self.allocator.release_charge(bytes),
        )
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
        Self::allocate_instance(&self.0, layout)
    }
    unsafe fn deallocate(&self, pointer: NonNull<u8>, layout: Layout) {
        // SAFETY: this allocator owns the block with its original layout.
        if layout.size() == 0 {
            unsafe { Global.deallocate(pointer, layout) }
        } else {
            unsafe { self.0.release(pointer, layout) }
        }
    }
    unsafe fn grow(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        unsafe { self.resize_instance(pointer, old_layout, new_layout, false) }
    }
    unsafe fn grow_zeroed(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        unsafe { self.resize_instance(pointer, old_layout, new_layout, true) }
    }
    unsafe fn shrink(
        &self,
        pointer: NonNull<u8>,
        old_layout: Layout,
        new_layout: Layout,
    ) -> Result<NonNull<[u8]>, AllocError> {
        unsafe { self.resize_instance(pointer, old_layout, new_layout, false) }
    }
}
#[cfg(test)]
mod tests;
