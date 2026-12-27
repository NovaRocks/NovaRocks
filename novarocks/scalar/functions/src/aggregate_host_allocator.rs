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

//! Explicit host allocation for state-owned fallible containers.
use crate::allocation_failure::{
    AllocationOperationOwner, AllocationRefusal, AllocationRefusalSource, has_reserve_receipt,
    record_reserve_refusal, reserve_with_receipt,
};
use crate::{AggregateStateAllocator, KernelFailure};
use allocator_api2::alloc::{AllocError, Allocator};
use std::{
    alloc::Layout,
    fmt,
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering, fence},
    },
};

mod blocks;
use crate::aggregate_scalar::{GroupHeads, GroupIndex};
use blocks::Blocks;
use std::sync::Weak;

// One metadata record per call column, independent of other invocations.
// Standalone owners retain their own record and release exact allocations.
// Allocator clones are thin handles to it; clone never allocates.
struct HostAllocatorInner {
    references: AtomicUsize,
    host: Arc<dyn AggregateStateAllocator>,
    failure: Mutex<Option<KernelFailure>>,
    grouped: bool,
}

// repr(C) makes the header at offset zero a stable thin handle to this
// larger allocation. Standalone users never allocate a page directory.
#[repr(C)]
struct ColumnMetadata {
    header: HostAllocatorInner,
    blocks: Mutex<Blocks>,
    // Heads own their allocator. The directory points back weakly so the
    // last group can release its table before dropping the column.
    heads: Mutex<(usize, Weak<Mutex<GroupHeads<HostAggregateAllocator>>>)>,
}
pub struct HostAggregateAllocator {
    inner: NonNull<HostAllocatorInner>,
}
// SAFETY: the pointee remains alive while any handle exists; its immutable
// host is Send + Sync and its refcount/journal use atomic/Mutex synchronization.
unsafe impl Send for HostAggregateAllocator {}
unsafe impl Sync for HostAggregateAllocator {}
impl HostAggregateAllocator {
    pub fn try_new(host: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        Self::create(host, false)
    }

    /// A grouped call requests one allocator for the entire column. Frame
    /// scratch, isolated states and unrelated calls keep separate journals.
    pub fn for_state(host: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        match host.column_allocator() {
            Some(allocator) => allocator,
            None => Self::try_new(host),
        }
    }

    pub(crate) fn grouped(host: Arc<dyn AggregateStateAllocator>) -> Result<Self, KernelFailure> {
        Self::create(host, true)
    }

    pub(crate) fn column_bytes(&self) -> usize {
        let blocks = self.blocks().expect("column allocator");
        size_of::<ColumnMetadata>() + blocks.lock().unwrap_or_else(|e| e.into_inner()).retained()
    }

    fn blocks(&self) -> Option<&Mutex<Blocks>> {
        self.column().map(|column| &column.blocks)
    }

    fn column(&self) -> Option<&ColumnMetadata> {
        self.inner().grouped.then(|| {
            // SAFETY: grouped headers are the first field of a live
            // ColumnMetadata, retained by this allocator handle.
            unsafe { self.inner.cast::<ColumnMetadata>().as_ref() }
        })
    }

    fn layout(grouped: bool) -> Layout {
        if grouped {
            Layout::new::<ColumnMetadata>()
        } else {
            Layout::new::<HostAllocatorInner>()
        }
    }

    fn create(
        host: Arc<dyn AggregateStateAllocator>,
        grouped: bool,
    ) -> Result<Self, KernelFailure> {
        let pointer = host
            .allocate(Self::layout(grouped))?
            .cast::<HostAllocatorInner>();
        // SAFETY: the host returned this exact nonzero, aligned Layout and it
        // has not been published or initialized.
        unsafe {
            let header = HostAllocatorInner {
                references: AtomicUsize::new(1),
                host,
                failure: Mutex::new(None),
                grouped,
            };
            if grouped {
                pointer
                    .cast::<ColumnMetadata>()
                    .as_ptr()
                    .write(ColumnMetadata {
                        header,
                        blocks: Mutex::default(),
                        heads: Mutex::default(),
                    });
            } else {
                pointer.as_ptr().write(header);
            }
        };
        Ok(Self { inner: pointer })
    }
    /// Preserve the original opaque admission point even for zero payload.
    /// The journal lives in HostAllocatorInner. The active scope accounts for
    /// any private lock storage when the runtime first touches it.
    pub fn try_new_with_journal(
        host: Arc<dyn AggregateStateAllocator>,
    ) -> Result<Self, KernelFailure> {
        let _admission = crate::opaque_memory::OpaqueRetainedCharge::try_new(Arc::clone(&host))?
            .reserve_operation(0)?;
        Self::try_new(host)
    }
    /// Retain the same opaque admission for grouped state initialization.
    pub fn for_state_with_journal(
        host: Arc<dyn AggregateStateAllocator>,
    ) -> Result<Self, KernelFailure> {
        let _admission = crate::opaque_memory::OpaqueRetainedCharge::try_new(Arc::clone(&host))?
            .reserve_operation(0)?;
        Self::for_state(host)
    }
    /// Typed single-block custody allocation on the same actual host. Unlike
    /// allocator-api2 containers, this path needs no AllocError journal.
    pub(crate) fn allocate_typed_block(
        &self,
        layout: Layout,
    ) -> Result<NonNull<u8>, KernelFailure> {
        let inner = self.inner();
        match self.blocks() {
            Some(blocks) => blocks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .allocate(&inner.host, layout),
            None => inner.host.allocate(layout),
        }
    }
    fn inner(&self) -> &HostAllocatorInner {
        // SAFETY: this owning handle contributes one reference, so the block
        // cannot be destroyed for the lifetime of the returned borrow.
        unsafe { self.inner.as_ref() }
    }
    /// Compare actual immutable host identity. This grants no allocation or scope.
    pub fn has_host_authority(&self, host: &Arc<dyn AggregateStateAllocator>) -> bool {
        Arc::ptr_eq(&self.inner().host, host)
    }
    /// Compare the exact retained allocation, not just its common host.
    pub(crate) fn same_allocation(&self, other: &Self) -> bool {
        self.inner == other.inner
    }
    pub const fn metadata_allocation_bytes() -> usize {
        Layout::new::<HostAllocatorInner>().size()
    }
    /// The column reports shared capacity once, including metadata.
    pub fn metadata_bytes(&self) -> usize {
        if self.inner().grouped {
            0
        } else {
            Self::metadata_allocation_bytes()
        }
    }
    /// Borrow the originating allocator refusal without consuming its journal.
    /// serde's custom error carrier must not erase the distinct Kernel cause.
    pub fn recorded_failure(&self) -> Option<KernelFailure> {
        self.inner()
            .failure
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
    pub fn take_recorded_failure(&self) -> Option<KernelFailure> {
        self.inner()
            .failure
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take()
    }
    pub fn take_failure(&self) -> KernelFailure {
        self.take_recorded_failure()
            .unwrap_or(KernelFailure::ResourceExhausted)
    }
    fn refuse(&self, error: KernelFailure) -> AllocError {
        let Err(error) = record_reserve_refusal(AllocationOperationOwner::of(self.inner()), error)
        else {
            return AllocError;
        };
        let mut slot = self
            .inner()
            .failure
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if slot.is_none() {
            *slot = Some(error);
        }
        AllocError
    }
}
impl Clone for HostAggregateAllocator {
    fn clone(&self) -> Self {
        let previous = self.inner().references.fetch_add(1, Ordering::Relaxed);
        // An infallible Clone cannot return an overflow error. Match the Arc
        // guard before overflow can make a live block appear unreferenced.
        if previous > isize::MAX as usize {
            std::process::abort();
        }
        Self { inner: self.inner }
    }
}
impl Drop for HostAggregateAllocator {
    fn drop(&mut self) {
        if self.inner().references.fetch_sub(1, Ordering::Release) != 1 {
            return;
        }
        fence(Ordering::Acquire);
        // Retain the host outside its own metadata block before destroying it.
        // Arc clone is refcount-only; it does not allocate a replacement block.
        let host = Arc::clone(&self.inner().host);
        let grouped = self.inner().grouped;
        if let Some(blocks) = self.blocks() {
            blocks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clear(host.as_ref());
        }
        let pointer = self.inner;
        // SAFETY: the last reference owns destruction exactly once, and no
        // references to the inner block are used after this call.
        unsafe {
            if grouped {
                std::ptr::drop_in_place(pointer.cast::<ColumnMetadata>().as_ptr());
            } else {
                std::ptr::drop_in_place(pointer.as_ptr());
            }
        };
        // SAFETY: exact original block and Layout; host remains alive locally.
        unsafe { host.release(pointer.cast(), Self::layout(grouped)) };
    }
}
impl fmt::Debug for HostAggregateAllocator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostAggregateAllocator")
            .finish_non_exhaustive()
    }
}
// SAFETY: every nonzero block is delegated to the same clone-stable host,
// which owns exact allocation/release. Containers preserve the original Layout.
// The default resize methods reserve the replacement before releasing the old.
unsafe impl Allocator for HostAggregateAllocator {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if layout.size() == 0 {
            let pointer = NonNull::new(layout.align() as *mut u8).expect("nonzero alignment");
            return Ok(NonNull::slice_from_raw_parts(pointer, 0));
        }
        if !has_reserve_receipt(AllocationOperationOwner::of(self.inner()))
            && self
                .inner()
                .failure
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .is_some()
        {
            return Err(AllocError);
        }
        let pointer = self
            .allocate_typed_block(layout)
            .map_err(|error| self.refuse(error))?;
        Ok(NonNull::slice_from_raw_parts(pointer, layout.size()))
    }
    unsafe fn deallocate(&self, pointer: NonNull<u8>, layout: Layout) {
        if layout.size() != 0 {
            let inner = self.inner();
            // SAFETY: containers return the original allocation with the
            // same layout through the same immutable directory.
            unsafe {
                if let Some(blocks) = self.blocks() {
                    blocks.lock().unwrap_or_else(|e| e.into_inner()).release(
                        inner.host.as_ref(),
                        pointer,
                        layout,
                    );
                } else {
                    inner.host.release(pointer, layout);
                }
            }
        }
    }
}

impl crate::aggregate_scalar::ScalarStateAllocator for HostAggregateAllocator {
    fn group_index(&self) -> Option<GroupIndex<Self>> {
        let column = self.column()?;
        let mut heads = column.heads.lock().unwrap_or_else(|e| e.into_inner());
        let table = heads.1.upgrade().unwrap_or_else(|| {
            let table = Arc::new(Mutex::new(GroupHeads::new_in(self.clone())));
            heads.1 = Arc::downgrade(&table);
            table
        });
        // Initializers run in slot order. Never reuse a discarded slot's
        // identity after a failed initializer or a failed invocation.
        let group = heads.0;
        heads.0 += 1;
        Some(GroupIndex { group, table })
    }

    fn try_reserve_operation<T, E: AllocationRefusalSource>(
        &self,
        operation: &str,
        reserve: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, KernelFailure> {
        reserve_with_receipt(
            AllocationOperationOwner::of(self.inner()),
            reserve,
            |source| KernelFailure::from_domain(AllocationRefusal::new(operation, source)),
        )
    }

    fn scalar_allocation_error<E: crate::allocation_failure::AllocationRefusalSource>(
        &self,
        _operation: &str,
        source: E,
    ) -> crate::KernelFailure {
        if source.allocator_refusal() == Some(true) {
            self.take_recorded_failure().unwrap_or_else(|| {
                crate::KernelFailure::from_domain(
                    crate::allocation_failure::AllocationRefusal::new(_operation, source),
                )
            })
        } else {
            crate::KernelFailure::from_domain(crate::allocation_failure::AllocationRefusal::new(
                _operation, source,
            ))
        }
    }
}

#[cfg(test)]
mod tests;
