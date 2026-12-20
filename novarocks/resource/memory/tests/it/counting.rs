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

use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};

use novarocks_memory::observe::allocator::{AllocatorSnapshot, CountingAllocator, SHARD_COUNT};

fn layout(size: usize) -> Layout {
    Layout::from_size_align(size, 16).expect("valid layout")
}

/// An inner allocator that refuses exactly one request on demand.
///
/// Needed because a real allocator cannot be made to fail predictably, and the
/// contract under test is precisely that a refusal changes nothing except the
/// failure counter.
struct FailingAllocator {
    fail_next: AtomicBool,
}

impl FailingAllocator {
    const fn new() -> Self {
        Self {
            fail_next: AtomicBool::new(false),
        }
    }

    fn fail_next_request(&self) {
        self.fail_next.store(true, Ordering::Relaxed);
    }

    fn should_fail(&self) -> bool {
        self.fail_next.swap(false, Ordering::Relaxed)
    }
}

// SAFETY: every request is either refused with a null pointer, which
// `GlobalAlloc` explicitly permits, or forwarded unchanged to `System`, so the
// returned pointers obey `System`'s contract.
unsafe impl GlobalAlloc for FailingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if self.should_fail() {
            return ptr::null_mut();
        }
        // SAFETY: `layout` is forwarded unchanged from the caller.
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if self.should_fail() {
            return ptr::null_mut();
        }
        // SAFETY: `layout` is forwarded unchanged from the caller.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if self.should_fail() {
            // A refused reallocation must leave the original block untouched,
            // which is what makes "accounting unchanged" the correct answer.
            return ptr::null_mut();
        }
        // SAFETY: pointer and layout are forwarded unchanged from the caller.
        unsafe { System.realloc(pointer, layout, new_size) }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        // SAFETY: pointer and layout are forwarded unchanged from the caller.
        unsafe { System.dealloc(pointer, layout) };
    }
}

#[test]
fn a_growing_reallocation_records_only_the_delta() {
    // Held as a value rather than installed, so the counters see nothing but
    // these three calls and the assertions can be exact.
    let counting = CountingAllocator::new(System);
    let small = layout(1_024);

    // SAFETY: the layout has a non-zero size and a valid alignment.
    let pointer = unsafe { counting.alloc(small) };
    assert!(!pointer.is_null());

    // SAFETY: `pointer` was allocated by `counting` with `small`, and 4096 is
    // a valid size for its alignment.
    let grown = unsafe { counting.realloc(pointer, small, 4_096) };
    assert!(!grown.is_null());

    let snapshot = counting.snapshot();
    assert_eq!(snapshot.live_bytes, 4_096, "{snapshot:?}");
    assert_eq!(snapshot.allocated_total_bytes, 4_096, "{snapshot:?}");
    assert_ne!(
        snapshot.allocated_total_bytes,
        1_024 + 4_096,
        "the full new size must not be charged on top of the old block"
    );
    assert_eq!(snapshot.deallocated_total_bytes, 0, "{snapshot:?}");
    assert_eq!(snapshot.allocations, 1, "{snapshot:?}");
    assert_eq!(snapshot.reallocations, 1, "{snapshot:?}");
    assert_eq!(snapshot.failures, 0, "{snapshot:?}");

    // SAFETY: `grown` is the live block, now 4096 bytes at the same alignment.
    unsafe { counting.dealloc(grown, layout(4_096)) };
    let released = counting.snapshot();
    assert_eq!(released.live_bytes, 0, "{released:?}");
    assert_eq!(released.deallocated_total_bytes, 4_096, "{released:?}");
}

#[test]
fn a_refused_request_counts_a_failure_and_leaves_the_accounting_alone() {
    let counting = CountingAllocator::new(FailingAllocator::new());
    let block = layout(4_096);

    counting.inner().fail_next_request();
    // SAFETY: the layout is valid; the inner allocator answers with null.
    let refused = unsafe { counting.alloc(block) };
    assert!(refused.is_null(), "the inner allocator must refuse");

    let after_refusal = counting.snapshot();
    assert_eq!(after_refusal.failures, 1, "{after_refusal:?}");
    assert_eq!(after_refusal.live_bytes, 0, "{after_refusal:?}");
    assert_eq!(after_refusal.allocated_total_bytes, 0, "{after_refusal:?}");
    assert_eq!(after_refusal.allocations, 0, "{after_refusal:?}");

    // SAFETY: the layout is valid and the inner allocator now succeeds.
    let pointer = unsafe { counting.alloc(block) };
    assert!(!pointer.is_null());
    let granted = counting.snapshot();
    assert_eq!(granted.live_bytes, 4_096, "{granted:?}");

    counting.inner().fail_next_request();
    // SAFETY: `pointer` was allocated by `counting` with `block`; a refused
    // reallocation leaves that block valid, and it is released below.
    let refused_growth = unsafe { counting.realloc(pointer, block, 1 << 20) };
    assert!(refused_growth.is_null(), "the growth must be refused");

    let after_refused_growth = counting.snapshot();
    assert_eq!(after_refused_growth.failures, 2, "{after_refused_growth:?}");
    assert_eq!(
        after_refused_growth.live_bytes, granted.live_bytes,
        "a refused reallocation must not move live bytes"
    );
    assert_eq!(
        after_refused_growth.allocated_total_bytes, granted.allocated_total_bytes,
        "{after_refused_growth:?}"
    );
    assert_eq!(
        after_refused_growth.reallocations, 0,
        "{after_refused_growth:?}"
    );

    // SAFETY: the refusal left the original block live with its own layout.
    unsafe { counting.dealloc(pointer, block) };
    assert_eq!(counting.snapshot().live_bytes, 0);
}

#[test]
fn recorded_counting_allocator_shape() {
    let size = size_of::<CountingAllocator<System>>();
    let align = align_of::<CountingAllocator<System>>();
    println!("size_of::<CountingAllocator<System>>() = {size}");
    println!("align_of::<CountingAllocator<System>>() = {align}");
    println!("SHARD_COUNT = {SHARD_COUNT}");
    println!(
        "size_of::<AllocatorSnapshot>() = {}",
        size_of::<AllocatorSnapshot>()
    );

    assert_eq!(SHARD_COUNT, 64);
    assert!(SHARD_COUNT.is_power_of_two(), "sharding selects by mask");
    assert_eq!(CountingAllocator::new(System).shard_count(), SHARD_COUNT);
    // Five 8-byte counters padded to one 64-byte line per shard, and `System`
    // is zero-sized, so the whole observer costs 4 KiB of static memory.
    assert_eq!(size, 64 * SHARD_COUNT);
    assert_eq!(align, 64);
}
