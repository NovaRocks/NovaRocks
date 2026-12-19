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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads and runtime tasks; see ADR-0218."
)]
#![cfg(not(loom))]

//! Install HookHeapProbe to detect heap calls made on the measured thread
//! during allocation, remote release and zero-sized requests.

#[path = "../common/mod.rs"]
mod common;
use common::*;
use novarocks_memory::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

// A const TLS cell has no heap allocation or destructor. Counting only this
// thread avoids noise from concurrently running tests and the test harness.
thread_local! {
    static PROBE_ENABLED: Cell<bool> = const { Cell::new(false) };
    static HEAP_CALLS: Cell<u64> = const { Cell::new(0) };
}
struct HookHeapProbe;
#[global_allocator]
static ALLOCATOR: HookHeapProbe = HookHeapProbe;
fn count_heap_call() {
    if PROBE_ENABLED.try_with(Cell::get).unwrap_or(false) {
        let _ = HEAP_CALLS.try_with(|count| count.set(count.get() + 1));
    }
}
// SAFETY: all allocation operations are forwarded unchanged to System. The
// instrumentation accesses only non-allocating, destructor-free TLS cells.
unsafe impl GlobalAlloc for HookHeapProbe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_heap_call();
        // SAFETY: caller's valid layout is forwarded unchanged.
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_heap_call();
        // SAFETY: caller's valid layout is forwarded unchanged.
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count_heap_call();
        // SAFETY: caller's live pointer and valid layouts are forwarded.
        unsafe { System.realloc(pointer, layout, size) }
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        count_heap_call();
        // SAFETY: caller's live pointer and matching layout are forwarded.
        unsafe { System.dealloc(pointer, layout) }
    }
}
struct ProbeGuard;
impl Drop for ProbeGuard {
    fn drop(&mut self) {
        PROBE_ENABLED.with(|enabled| enabled.set(false));
    }
}
fn without_heap_calls<R>(operation: impl FnOnce() -> R) -> R {
    HEAP_CALLS.with(|count| count.set(0));
    PROBE_ENABLED.with(|enabled| enabled.set(true));
    let guard = ProbeGuard;
    let result = operation();
    drop(guard);
    assert_eq!(
        HEAP_CALLS.with(Cell::get),
        0,
        "allocator hook allocated, resized or destroyed heap metadata"
    );
    result
}

use novarocks_memory::attribution::AttributingAllocator;
use std::ptr::NonNull;

struct Block(NonNull<u8>);
// SAFETY: only the remote owner can use and release the block after send.
unsafe impl Send for Block {}
fn layout() -> Layout {
    Layout::from_size_align(600, 8).unwrap()
}
impl Drop for Block {
    fn drop(&mut self) {
        // SAFETY: matching allocator, layout and sole release of this block.
        unsafe { AttributingAllocator::new(System).dealloc(self.0.as_ptr(), layout()) }
    }
}
#[test]
fn remote_and_post_teardown_late_free_do_not_allocate_or_destroy_record_in_hook() {
    let scope = task();
    let record = scope.record_ref();
    let block = scope
        .run(|| {
            without_heap_calls(|| {
                // SAFETY: valid nonzero layout for the System backing.
                Block(
                    NonNull::new(unsafe { AttributingAllocator::new(System).alloc(layout()) })
                        .unwrap(),
                )
            })
        })
        .unwrap();
    assert_eq!(scope.accounted_bytes(), 608);
    drop(scope);
    std::thread::spawn(move || without_heap_calls(|| drop(block)))
        .join()
        .unwrap();
    let store = lane::global_store();
    assert_eq!(store.snapshot_ref(record).unwrap().outstanding, 0);
    store.reclaim(usize::MAX);
    assert!(store.resolve(record).is_none());
}
#[test]
fn zero_sized_request_and_release_do_not_touch_the_heap() {
    let scope = task();
    let owner = scope.explicit_owner();
    let layout = Layout::from_size_align(0, 8).unwrap();
    without_heap_calls(|| owner.allocate_with(layout, || Ok::<_, ()>(())).unwrap());
    // SAFETY: matching empty allocation, no underlying block.
    without_heap_calls(|| unsafe { owner.deallocate_with(layout, || {}) });
    assert_eq!(scope.accounted_bytes(), 0);
}
