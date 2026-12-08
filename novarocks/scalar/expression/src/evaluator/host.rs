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

use super::ScalarCallFailure;
use arrow::buffer::Buffer;
use novarocks_functions::{AggregateStateAllocator, KernelFailure};
use std::{alloc::Layout, panic::RefUnwindSafe, ptr::NonNull, sync::Arc};

/// Allocates optional retained backing in the original host's funding domain.
/// `Ok(None)` means only this request was declined before allocation.
///
/// # Safety
/// Successful allocations must provide a distinct live block of the requested
/// layout. The same allocator releases it exactly once, including when the
/// last reader is on another thread.
pub unsafe trait ScalarRetentionAllocator: Send + Sync + RefUnwindSafe {
    fn try_allocate(&self, layout: Layout) -> Result<Option<NonNull<u8>>, KernelFailure>;

    /// # Safety
    /// The pointer and layout are an outstanding block from this allocator.
    /// The caller has dropped every object in the block and ended all access.
    unsafe fn release(&self, pointer: NonNull<u8>, layout: Layout);
}

/// An actual backing allocation and the original authority for its refund.
/// The owner frees raw storage, and callers drop initialized values themselves.
pub struct ScalarRetentionAllocation {
    allocator: Arc<dyn ScalarRetentionAllocator>,
    pointer: NonNull<u8>,
    layout: Layout,
}

// The pointer has no safe dereference. The allocator can release from any thread.
unsafe impl Send for ScalarRetentionAllocation {}
unsafe impl Sync for ScalarRetentionAllocation {}

impl ScalarRetentionAllocation {
    pub fn try_new(
        allocator: &Arc<dyn ScalarRetentionAllocator>,
        layout: Layout,
    ) -> Result<Option<Self>, KernelFailure> {
        Ok(allocator.try_allocate(layout)?.map(|pointer| Self {
            allocator: Arc::clone(allocator),
            pointer,
            layout,
        }))
    }

    pub const fn as_ptr(&self) -> NonNull<u8> {
        self.pointer
    }

    /// Attach the refund to the actual Arrow backing and all its slices.
    ///
    /// # Safety
    /// Every byte in the allocation is initialized and immutable. No live
    /// object in the block requires a destructor.
    pub unsafe fn into_arrow_buffer(self) -> Buffer {
        let pointer = self.pointer;
        let length = self.layout.size();
        // SAFETY: the caller initialized the entire block and gives Arrow its
        // original backing owner. The final Arrow alias drops that owner.
        unsafe { Buffer::from_custom_allocation(pointer, length, Arc::new(self)) }
    }
}

impl Drop for ScalarRetentionAllocation {
    fn drop(&mut self) {
        // SAFETY: this guard owns exactly this outstanding pointer and layout.
        unsafe { self.allocator.release(self.pointer, self.layout) };
    }
}

/// The evaluator owns the order of preparation and execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ScalarCallPhase {
    Preparation,
    Body,
}

/// Requests authored by the evaluator or by the original callback host.
/// The host applies its own accounting to these facts during admission.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ScalarCallRequestFacts {
    bytes: usize,
    requests: usize,
}

impl ScalarCallRequestFacts {
    pub const fn new(bytes: usize, requests: usize) -> Self {
        Self { bytes, requests }
    }

    pub const fn bytes(self) -> usize {
        self.bytes
    }

    pub const fn requests(self) -> usize {
        self.requests
    }

    pub fn checked_add(self, other: Self) -> Option<Self> {
        Some(Self::new(
            self.bytes.checked_add(other.bytes)?,
            self.requests.checked_add(other.requests)?,
        ))
    }
}

// Design: ADR-0239 (docs/adr/ADR-0239-expression-evaluation-and-host-admission.md)
/// Synchronous admission capability supplied by the original evaluator host.
pub trait ScalarCallHost {
    type Refusal;

    /// Observe the beginning of a leaf call.
    fn begin_call(&mut self);

    /// Admit this phase, then invoke the admitted body exactly once on success.
    /// Return the body's failure without replacing its cause.
    fn run_admitted(
        &mut self,
        phase: ScalarCallPhase,
        facts: ScalarCallRequestFacts,
        body: &mut dyn FnMut() -> Result<(), ScalarCallFailure<Self::Refusal>>,
    ) -> Result<(), ScalarCallFailure<Self::Refusal>>;

    /// Open a capability that may hold backing across input batches. Hosts
    /// with only call-scoped admission leave it disabled.
    fn open_retention(
        &mut self,
    ) -> Result<Option<Arc<dyn ScalarRetentionAllocator>>, ScalarCallFailure<Self::Refusal>> {
        Ok(None)
    }

    /// Runtime hosts verify the frame's original allocator before a guarded
    /// primitive creates opaque backing. Direct evaluation may use its heap.
    fn validate_frame_allocator(
        &self,
        _allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<(), KernelFailure> {
        Ok(())
    }

    /// The actual guarded frame lends the owner for allocations whose demand
    /// becomes known while walking the SQL/JSON path.
    fn json_path_allocator(
        &self,
        original: &Arc<dyn AggregateStateAllocator>,
    ) -> Result<Arc<dyn AggregateStateAllocator>, KernelFailure> {
        self.validate_frame_allocator(Some(original))?;
        Ok(Arc::clone(original))
    }

    /// Return requests for the original whole-invocation callback.
    fn callback_request_facts(
        &mut self,
        allocator: Option<&Arc<dyn AggregateStateAllocator>>,
    ) -> Result<ScalarCallRequestFacts, ScalarCallFailure<Self::Refusal>>;
}
