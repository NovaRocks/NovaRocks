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

//! Variable-size payloads of a single aggregate call. A block holds slots of
//! one size. Appending never relocates earlier slots. Returned slots join a
//! free list in their own storage, so recycling cannot fail or allocate.
use super::*;

const BLOCK_BYTES: usize = 64 * 1024;
type Link = Option<NonNull<u8>>;
const CLASSES: usize = BLOCK_BYTES.ilog2() as usize - size_of::<Link>().ilog2() as usize;

#[derive(Default)]
struct Class {
    free: Link,
    tail: Link,
    remaining: usize,
    last_size: usize,
}

struct Page {
    start: NonNull<u8>,
    layout: Layout,
}

#[derive(Default)]
pub(super) struct Blocks {
    classes: [Class; CLASSES],
    // Sorted by base address. Reborrow returned slots from the original
    // page even if a caller narrowed its pointer to a short slice.
    pages: Option<allocator_api2::vec::Vec<Page, HostAggregateAllocator>>,
    bytes: usize,
}

// SAFETY: only the owning allocator has access to the directory. It moves
// between threads behind its mutex. No live payload is read through it.
unsafe impl Send for Blocks {}

impl Blocks {
    fn class(&mut self, layout: Layout) -> Option<(&mut Class, usize)> {
        // Each free slot must hold one aligned link. A request that would
        // leave fewer than two slots in a block goes directly to the host.
        let width = layout.size().max(layout.align()).max(size_of::<Link>());
        if width > BLOCK_BYTES / 2 {
            return None;
        }
        let width = width.next_power_of_two();
        let index = (width.ilog2() - size_of::<Link>().ilog2()) as usize;
        Some((&mut self.classes[index], width))
    }

    pub(super) fn retained(&self) -> usize {
        self.bytes
            + self.pages.as_ref().map_or(0, |pages| {
                pages.allocator().metadata_bytes() + pages.capacity() * size_of::<Page>()
            })
    }

    pub(super) fn allocate(
        &mut self,
        host: &Arc<dyn AggregateStateAllocator>,
        layout: Layout,
    ) -> Result<NonNull<u8>, KernelFailure> {
        let Some((class, width)) = self.class(layout) else {
            let ptr = host.allocate(layout)?;
            self.bytes += layout.size();
            return Ok(ptr);
        };
        if let Some(slot) = class.free {
            // SAFETY: release writes an aligned Link before linking this
            // inactive slot. Only the locked directory can remove it.
            class.free = unsafe { slot.cast::<Link>().as_ptr().read() };
            return Ok(slot);
        }
        if class.remaining != 0 {
            let ptr = class.tail.expect("nonempty tail");
            class.remaining -= width;
            // SAFETY: the tail is an unused suffix of the same block.
            class.tail = Some(unsafe { ptr.add(width) });
            return Ok(ptr);
        }
        // Start at the request size. Double on demand up to the same 64 KiB
        // target as state blocks, including for a single-group aggregate.
        let size = width.max(class.last_size * 2).min(BLOCK_BYTES);
        let page =
            Layout::from_size_align(size, width).map_err(|_| KernelFailure::ResourceExhausted)?;
        // Allocate the directory outside the pool to avoid recursion.
        use crate::aggregate_scalar::ScalarStateAllocator;
        if self.pages.is_none() {
            self.pages = Some(allocator_api2::vec::Vec::new_in(
                HostAggregateAllocator::try_new(host.clone())?,
            ));
        }
        let pages = self.pages.as_mut().expect("column page directory");
        pages
            .allocator()
            .clone()
            .try_reserve_operation("reserve aggregate page directory", || pages.try_reserve(1))?;
        let start = host.allocate(page)?;
        let base = start.as_ptr().addr();
        let index = pages.partition_point(|p| p.start.as_ptr().addr() < base);
        pages.insert(
            index,
            Page {
                start,
                layout: page,
            },
        );
        self.bytes += page.size();
        let (class, _) = self.class(layout).expect("original slot layout");
        class.last_size = size;
        class.remaining = size - width;
        // SAFETY: the first slot occupies exactly the first width bytes.
        class.tail = Some(unsafe { start.add(width) });
        Ok(start)
    }

    pub(super) unsafe fn release(
        &mut self,
        host: &dyn AggregateStateAllocator,
        ptr: NonNull<u8>,
        layout: Layout,
    ) {
        if self.class(layout).is_some() {
            let address = ptr.as_ptr().addr();
            let pages = self.pages.as_ref().expect("live page directory");
            let end = pages.partition_point(|p| p.start.as_ptr().addr() <= address);
            let page = &pages[end - 1];
            let offset = address - page.start.as_ptr().addr();
            // SAFETY: the caller returned a live slot. Use the original
            // page's provenance for both the link and later reuse.
            let ptr = unsafe { page.start.add(offset) };
            let (class, _) = self.class(layout).expect("original slot layout");
            // SAFETY: the caller returned the exclusive slot with the
            // original layout. Even the smallest slot fits a Link.
            unsafe { ptr.cast::<Link>().as_ptr().write(class.free) };
            class.free = Some(ptr);
        } else {
            self.bytes -= layout.size();
            // SAFETY: the original large allocation bypassed the directory.
            unsafe { host.release(ptr, layout) };
        }
    }

    pub(super) fn clear(&mut self, host: &dyn AggregateStateAllocator) {
        let Some(pages) = self.pages.take() else {
            return;
        };
        for page in pages {
            // SAFETY: only the last allocator handle drains pages, after
            // dropping every initialized state and all its containers.
            unsafe { host.release(page.start, page.layout) };
        }
    }
}
