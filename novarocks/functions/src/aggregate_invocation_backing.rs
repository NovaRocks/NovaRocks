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

use crate::KernelFailure;
use crate::aggregate_host_allocator::HostAggregateAllocator;
use crate::custody_release::{self, CustodyRelease, ReleaseLink};
use crate::kernel_control::internal;
use crate::kernel_input::EvaluationCheckpoints;
use allocator_api2::{alloc::Allocator, vec::Vec as HostVec};
use std::{
    alloc::Layout,
    fmt::{self, Write},
    mem::{ManuallyDrop, offset_of},
    ops::Deref,
    ptr::{self, NonNull},
    sync::atomic::{AtomicUsize, Ordering, fence},
};
/// A real host-allocated block, immutable while shared. Clone never allocates.
struct SharedBlock<T> {
    references: AtomicUsize,
    allocator: HostAggregateAllocator,
    value: T,
}
pub(crate) struct HostShared<T> {
    pointer: NonNull<SharedBlock<T>>,
}
unsafe impl<T: Send + Sync> Send for HostShared<T> {}
unsafe impl<T: Send + Sync> Sync for HostShared<T> {}
impl<T> HostShared<T> {
    /// The actual private block's request layout, before creating an owner.
    /// This fact neither allocates nor grants capacity.
    pub(crate) const fn allocation_layout() -> Layout {
        Layout::new::<SharedBlock<T>>()
    }

    pub(crate) fn try_new(
        value: T,
        allocator: HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        Self::try_new_with(
            value,
            allocator,
            work,
            allocate_shared_block,
            std::convert::identity,
        )
    }
    /// Same holder/refcount/Drop author, with direct typed host failure.
    #[cfg(test)]
    pub(crate) fn try_new_direct(
        value: T,
        allocator: HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        Self::try_new_with(
            value,
            allocator,
            work,
            HostAggregateAllocator::allocate_typed_block,
            std::convert::identity,
        )
    }
    fn try_new_with<Owner>(
        value: T,
        allocator: HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
        allocate: impl FnOnce(&HostAggregateAllocator, Layout) -> Result<NonNull<u8>, KernelFailure>,
        own: impl FnOnce(Self) -> Owner,
    ) -> Result<Owner, KernelFailure> {
        work.flush()?;
        let pointer =
            allocate(&allocator, Layout::new::<SharedBlock<T>>())?.cast::<SharedBlock<T>>();
        // SAFETY: allocator admitted this exact nonzero layout and pointer; initialize before publishing.
        unsafe {
            pointer.as_ptr().write(SharedBlock {
                references: AtomicUsize::new(1),
                allocator,
                value,
            });
        }
        // Install the selected release owner before the post-allocation
        // checkpoint so refusal follows the same physical cleanup path.
        let result = own(Self { pointer });
        work.flush()?;
        Ok(result)
    }
    /// Borrow the value exclusively when this is the only owning handle.
    /// This owner has no Weak handles and never publishes its raw pointer.
    pub(crate) fn get_mut(&mut self) -> Option<&mut T> {
        // SAFETY: this live handle pins the initialized block while reading
        // its reference count.
        if unsafe { self.pointer.as_ref() }
            .references
            .load(Ordering::Acquire)
            != 1
        {
            return None;
        }
        // SAFETY: &mut self excludes concurrent use of this handle and any
        // value borrow derived from it. With no Weak handles, a count of one
        // leaves no other handle that can borrow the value or create a clone.
        // Acquire observes the Release decrement of any previous last clone
        // before granting mutation. The returned borrow cannot outlive self.
        Some(unsafe { &mut (*self.pointer.as_ptr()).value })
    }
    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        self.pointer == other.pointer
    }
    pub(crate) fn block_bytes(&self) -> usize {
        Layout::new::<SharedBlock<T>>().size()
    }

    fn release_reference(&mut self) -> bool {
        // SAFETY: this live reference pins the block through the decrement.
        if unsafe { self.pointer.as_ref() }
            .references
            .fetch_sub(1, Ordering::Release)
            != 1
        {
            return false;
        }
        fence(Ordering::Acquire);
        true
    }

    /// # Safety
    ///
    /// The caller must own the last released reference to the initialized
    /// block. No other owner may read it or arrange deallocation.
    unsafe fn destroy_block(pointer: NonNull<SharedBlock<T>>) {
        // SAFETY: the caller owns the block. Retain the actual allocator
        // across payload teardown, including if the destructor unwinds.
        let allocator = unsafe { pointer.as_ref() }.allocator.clone();
        let _release = SharedBlockRelease { pointer, allocator };
        // SAFETY: only the last reference can destroy the initialized block.
        unsafe { ptr::drop_in_place(pointer.as_ptr()) };
    }
}
impl<T> Deref for HostShared<T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: this owner pins the immutable allocation through the entire borrow.
        unsafe { &self.pointer.as_ref().value }
    }
}
impl<T> Clone for HostShared<T> {
    fn clone(&self) -> Self {
        // SAFETY: this handle pins the block; refcount is atomic.
        let previous = unsafe { self.pointer.as_ref() }
            .references
            .fetch_add(1, Ordering::Relaxed);
        if previous > isize::MAX as usize {
            std::process::abort();
        }
        Self {
            pointer: self.pointer,
        }
    }
}
impl<T> Drop for HostShared<T> {
    fn drop(&mut self) {
        if self.release_reference() {
            // SAFETY: the atomic last reference transferred this exact block.
            unsafe { Self::destroy_block(self.pointer) };
        }
    }
}

fn allocate_shared_block(
    allocator: &HostAggregateAllocator,
    layout: Layout,
) -> Result<NonNull<u8>, KernelFailure> {
    allocator
        .allocate(layout)
        .map(|pointer| pointer.cast::<u8>())
        .map_err(|_| allocator.take_failure())
}

struct SharedCustodyValue<T> {
    link: ReleaseLink,
    value: T,
}

/// The same host-allocated shared owner with an inline release link. Only
/// custody callers opt in. A last-reference decrement detaches the original
/// block and gives it to the same-thread release stack without allocating.
pub(crate) struct CustodyShared<T: CustodyRelease> {
    backing: ManuallyDrop<HostShared<SharedCustodyValue<T>>>,
}

impl<T: CustodyRelease> CustodyShared<T> {
    pub(crate) const fn allocation_layout() -> Layout {
        HostShared::<SharedCustodyValue<T>>::allocation_layout()
    }

    pub(crate) fn try_new(
        value: T,
        allocator: HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        Self::try_new_with(value, allocator, work, allocate_shared_block)
    }

    pub(crate) fn try_new_direct(
        value: T,
        allocator: HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
    ) -> Result<Self, KernelFailure> {
        Self::try_new_with(
            value,
            allocator,
            work,
            HostAggregateAllocator::allocate_typed_block,
        )
    }

    fn try_new_with(
        value: T,
        allocator: HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
        allocate: impl FnOnce(&HostAggregateAllocator, Layout) -> Result<NonNull<u8>, KernelFailure>,
    ) -> Result<Self, KernelFailure> {
        HostShared::try_new_with(
            SharedCustodyValue {
                link: ReleaseLink::new(Self::advance),
                value,
            },
            allocator,
            work,
            allocate,
            |backing| Self {
                backing: ManuallyDrop::new(backing),
            },
        )
    }

    pub(crate) fn block_bytes(&self) -> usize {
        Self::allocation_layout().size()
    }

    pub(crate) fn get_mut(&mut self) -> Option<&mut T> {
        self.backing.get_mut().map(|block| &mut block.value)
    }

    unsafe fn advance(link: NonNull<ReleaseLink>) {
        let offset = offset_of!(SharedBlock<SharedCustodyValue<T>>, value)
            + offset_of!(SharedCustodyValue<T>, link);
        // SAFETY: the link was taken from that same live typed host block.
        let block = unsafe {
            link.cast::<u8>()
                .sub(offset)
                .cast::<SharedBlock<SharedCustodyValue<T>>>()
        };
        // SAFETY: the release stack detached this uniquely owned original
        // block. The value and intrusive link are distinct fields.
        let value = unsafe { &mut (*block.as_ptr()).value.value };
        if value.is_released() {
            // SAFETY: the stages released all payload before its exact host
            // deallocation. This callback still owns the detached block.
            unsafe { HostShared::destroy_block(block) };
        } else {
            // SAFETY: keep the parent block after its child in the release
            // stack, even if that foreign destructor unwinds.
            unsafe { custody_release::resume(link) };
            value.release_one();
        }
    }
}

impl<T: CustodyRelease> Deref for CustodyShared<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.backing.value
    }
}

impl<T: CustodyRelease> Clone for CustodyShared<T> {
    fn clone(&self) -> Self {
        Self {
            backing: ManuallyDrop::new(HostShared::clone(&self.backing)),
        }
    }
}

impl<T: CustodyRelease> Drop for CustodyShared<T> {
    fn drop(&mut self) {
        if !self.backing.release_reference() {
            return;
        }
        // SAFETY: this is the last reference to the initialized typed block.
        let link = unsafe {
            NonNull::new_unchecked(ptr::addr_of_mut!(
                (*self.backing.pointer.as_ptr()).value.link
            ))
        };
        // SAFETY: transfer the original block's detached link exactly once.
        // ManuallyDrop prevents the ordinary reference destructor afterward.
        unsafe { custody_release::submit(link) };
    }
}
struct SharedBlockRelease<T> {
    pointer: NonNull<SharedBlock<T>>,
    allocator: HostAggregateAllocator,
}
impl<T> Drop for SharedBlockRelease<T> {
    fn drop(&mut self) {
        // SAFETY: this guard uniquely owns the original block after last-reference teardown.
        unsafe {
            self.allocator
                .deallocate(self.pointer.cast(), Layout::new::<SharedBlock<T>>());
        }
    }
}
impl<T: fmt::Debug> fmt::Debug for HostShared<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.deref().fmt(f)
    }
}
/// Whole original diagnostic bytes. Preparation borrows the real instance allocator.
#[derive(Clone, Debug)]
pub(crate) struct HostDiagnostic(HostShared<HostVec<u8, HostAggregateAllocator>>);
impl HostDiagnostic {
    pub(crate) fn prepare(
        allocator: &HostAggregateAllocator,
        work: &mut EvaluationCheckpoints<'_>,
        original_formatter: impl FnOnce(&mut dyn Write) -> fmt::Result,
    ) -> Result<Self, KernelFailure> {
        let mut writer = ObservedHostWriter {
            bytes: HostVec::new_in(allocator.clone()),
            work,
            refusal: None,
        };
        let result = original_formatter(&mut writer);
        if let Some(cause) = writer.refusal {
            return Err(cause);
        }
        if result.is_err() {
            return Err(internal(
                "original diagnostic formatter failed without an observed refusal",
            ));
        }
        let bytes = writer.bytes;
        Ok(Self(HostShared::try_new(bytes, allocator.clone(), work)?))
    }
    pub(crate) fn message(&self) -> &str {
        // SAFETY: only fmt::Write valid UTF8 str fragments are appended during construction.
        unsafe { std::str::from_utf8_unchecked(self.0.as_slice()) }
    }
    pub(crate) fn retained_bytes(&self) -> usize {
        self.0.block_bytes() + self.0.capacity()
    }
}
struct ObservedHostWriter<'a, 'b> {
    bytes: HostVec<u8, HostAggregateAllocator>,
    work: &'b mut EvaluationCheckpoints<'a>,
    refusal: Option<KernelFailure>,
}
impl Write for ObservedHostWriter<'_, '_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.refusal.is_some() {
            return Err(fmt::Error);
        }
        let result = (|| {
            if text.len() > self.bytes.capacity() - self.bytes.len() {
                self.work.flush()?;
                self.bytes
                    .try_reserve(text.len())
                    .map_err(|_| self.bytes.allocator().take_failure())?;
                self.work.flush()?;
            }
            // One real byte copy quantum per step; no second formatter/type decoder.
            for byte in text.bytes() {
                self.bytes.push(byte);
                self.work.step()?;
            }
            Ok::<_, KernelFailure>(())
        })();
        match result {
            Ok(()) => Ok(()),
            Err(cause) => {
                self.refusal = Some(cause);
                Err(fmt::Error)
            }
        }
    }
}
#[cfg(test)]
#[path = "aggregate_invocation_backing_tests.rs"]
mod tests;
