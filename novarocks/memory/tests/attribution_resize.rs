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

#![cfg(not(loom))]
mod common;
use novarocks_memory::attribution::{AttributingAllocator, binding};
use novarocks_memory::lane::{RecordStorePin, ResponsibilityClass, global_store};
use std::alloc::{GlobalAlloc, Layout, System};
#[path = "common/resize.rs"]
mod resize;
use resize::{AlwaysInPlace, AlwaysMoving};
fn layout(size: usize) -> Layout {
    Layout::from_size_align(size, 8).unwrap()
}
fn owner() -> novarocks_memory::lane::RecordOwner {
    RecordStorePin::global()
        .acquire(
            7,
            ResponsibilityClass::Query,
            novarocks_memory::lane::RecordRegion::Observation,
        )
        .unwrap()
}
fn bytes(r: novarocks_memory::lane::RecordRef) -> i64 {
    global_store().snapshot_ref(r).unwrap().tagged_bytes
}

use std::sync::atomic::{AtomicBool, Ordering};
struct Failable {
    fail: AtomicBool,
}
unsafe impl GlobalAlloc for Failable {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if self.fail.load(Ordering::Relaxed) {
            std::ptr::null_mut()
        } else {
            unsafe { System.alloc(l) }
        }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if self.fail.load(Ordering::Relaxed) {
            std::ptr::null_mut()
        } else {
            unsafe { System.realloc(p, l, n) }
        }
    }
}
#[test]
fn all_resize_routes_reconcile_bands_and_preserve_original_token_owner() {
    let a = AttributingAllocator::new(System);
    let x = owner();
    let y = owner();
    let rx = x.reference();
    let ry = y.reference();
    let mut l = layout(100);
    let mut p = unsafe { a.alloc(l) };
    assert!(!p.is_null());
    let old = unsafe { binding::install_ambient(rx) };
    p = unsafe { a.realloc(p, l, 200) };
    assert!(!p.is_null());
    l = layout(200);
    p = unsafe { a.realloc(p, l, 512) };
    assert!(!p.is_null());
    l = layout(512);
    unsafe { binding::restore_ambient(old) };
    assert_eq!(bytes(rx), 520);
    let old = unsafe { binding::install_ambient(ry) };
    p = unsafe { a.realloc(p, l, 1025) };
    assert!(!p.is_null());
    l = layout(1025);
    unsafe { binding::restore_ambient(old) };
    assert_eq!(bytes(rx), 1033);
    assert_eq!(bytes(ry), 0);
    assert_eq!(global_store().snapshot_ref(rx).unwrap().outstanding, 1);
    p = unsafe { a.realloc(p, l, 513) };
    assert!(!p.is_null());
    l = layout(513);
    assert_eq!(bytes(rx), 521);
    p = unsafe { a.realloc(p, l, 128) };
    assert!(!p.is_null());
    l = layout(128);
    assert_eq!(bytes(rx), 0);
    let s = a.band_snapshot();
    assert_eq!(s.small.live_bytes, 128);
    assert_eq!(s.tagged.live_bytes, 0);
    assert_eq!(s.total.live_bytes, 128);
    assert_eq!(s.total.allocations, 1);
    assert_eq!(s.total.reallocations, 5);
    assert_eq!(s.small_deallocations, 0);
    assert_eq!(s.tagged_deallocations, 0);
    assert_eq!(s.total_deallocations, 0);
    assert_eq!(s.total.allocated_total_bytes, 1033);
    assert_eq!(s.total.deallocated_total_bytes, 905);
    unsafe { a.dealloc(p, l) };
    assert_eq!(a.band_snapshot().small_deallocations, 1);
    assert_eq!(a.band_snapshot().tagged_deallocations, 0);
    assert_eq!(a.band_snapshot().total_deallocations, 1);
    assert_eq!(
        a.snapshot().allocated_total_bytes,
        a.snapshot().deallocated_total_bytes
    );
}
#[test]
fn failure_preserves_pointer_contents_token_and_all_facts_in_every_route() {
    for (old_size, new_size) in [(64, 128), (64, 512), (512, 1024), (512, 64)] {
        let a = AttributingAllocator::new(Failable {
            fail: AtomicBool::new(false),
        });
        let o = owner();
        let r = o.reference();
        let previous = unsafe { binding::install_ambient(r) };
        let p = unsafe { a.alloc(layout(old_size)) };
        assert!(!p.is_null());
        unsafe {
            std::ptr::write_bytes(p, 0x7b, old_size);
            binding::restore_ambient(previous)
        };
        let before = global_store().snapshot_ref(r).unwrap();
        let counters = a.band_snapshot();
        a.inner().fail.store(true, Ordering::Relaxed);
        assert!(unsafe { a.realloc(p, layout(old_size), new_size) }.is_null());
        assert_eq!(global_store().snapshot_ref(r).unwrap(), before);
        assert_eq!(a.snapshot().live_bytes, counters.total.live_bytes);
        assert_eq!(
            a.snapshot().allocated_total_bytes,
            counters.total.allocated_total_bytes
        );
        assert_eq!(
            a.snapshot().deallocated_total_bytes,
            counters.total.deallocated_total_bytes
        );
        assert_eq!(a.snapshot().reallocations, 0);
        assert_eq!(a.snapshot().failures, 1);
        assert_eq!(a.band_snapshot().total_deallocations, 0);
        assert!(
            unsafe { std::slice::from_raw_parts(p, old_size) }
                .iter()
                .all(|b| *b == 0x7b)
        );
        if old_size >= 512 {
            assert_eq!(
                unsafe { novarocks_memory::lane::RecordRef::read(p.add(old_size)) },
                r
            );
        }
        unsafe { a.dealloc(p, layout(old_size)) };
    }
}
#[test]
fn checked_resize_overflow_keeps_the_old_allocation_live() {
    let a = AttributingAllocator::new(System);
    let p = unsafe { a.alloc(layout(512)) };
    assert!(!p.is_null());
    let before = a.snapshot();
    assert!(unsafe { a.realloc(p, layout(512), isize::MAX as usize - 7) }.is_null());
    assert_eq!(a.snapshot().live_bytes, before.live_bytes);
    assert_eq!(a.snapshot().failures, 1);
    unsafe { a.dealloc(p, layout(512)) };
}

#[test]
fn failed_alloc_and_zeroed_alloc_publish_no_lane_facts() {
    let a = AttributingAllocator::new(Failable {
        fail: AtomicBool::new(true),
    });
    let o = owner();
    let r = o.reference();
    let before = global_store().snapshot_ref(r).unwrap();
    let previous = unsafe { binding::install_ambient(r) };
    for size in [64, 512] {
        assert!(unsafe { a.alloc(layout(size)) }.is_null());
        assert!(unsafe { a.alloc_zeroed(layout(size)) }.is_null());
    }
    unsafe { binding::restore_ambient(previous) };
    assert_eq!(global_store().snapshot_ref(r).unwrap(), before);
    assert_eq!(a.snapshot().failures, 4);
    assert_eq!(a.band_snapshot().total_deallocations, 0);
    assert_eq!(a.snapshot().allocations, 0);
    assert_eq!(a.snapshot().live_bytes, 0);
}

fn verify_deterministic_resize<A: GlobalAlloc>(
    a: &AttributingAllocator<A>,
    old_size: usize,
    new_size: usize,
    moves: bool,
) {
    let x = owner();
    let y = owner();
    let rx = x.reference();
    let ry = y.reference();
    let old_binding = unsafe { binding::install_ambient(rx) };
    let p = unsafe { a.alloc(layout(old_size)) };
    assert!(!p.is_null());
    unsafe {
        std::ptr::write_bytes(p, 0x7b, old_size);
        binding::restore_ambient(old_binding);
    }
    let old_binding = unsafe { binding::install_ambient(ry) };
    let next = unsafe { a.realloc(p, layout(old_size), new_size) };
    assert!(!next.is_null());
    assert_eq!(
        next != p,
        moves,
        "the fixture must exercise its claimed route"
    );
    assert!(
        unsafe { std::slice::from_raw_parts(next, old_size.min(new_size)) }
            .iter()
            .all(|byte| *byte == 0x7b)
    );
    if new_size >= 512 {
        let expected_owner = if old_size >= 512 { rx } else { ry };
        assert_eq!(
            unsafe { novarocks_memory::lane::RecordRef::read(next.add(new_size)) },
            expected_owner
        );
    }
    unsafe { binding::restore_ambient(old_binding) };
    let tagged = if new_size >= 512 {
        (new_size + 8) as u64
    } else {
        0
    };
    let retains_x = old_size >= 512 && new_size >= 512;
    let acquires_y = old_size < 512 && new_size >= 512;
    for (r, owns) in [(rx, retains_x), (ry, acquires_y)] {
        let facts = global_store().snapshot_ref(r).unwrap();
        assert_eq!(facts.tagged_bytes, if owns { tagged as i64 } else { 0 });
        assert_eq!(facts.outstanding, i64::from(owns));
    }
    let counters = a.band_snapshot();
    assert_eq!(
        counters.total.live_bytes,
        new_size as u64 + u64::from(new_size >= 512) * 8
    );
    assert_eq!(counters.tagged.live_bytes, tagged);
    assert_eq!(
        counters.small.live_bytes,
        if new_size < 512 { new_size as u64 } else { 0 }
    );
    assert_eq!(counters.total.allocations, 1);
    assert_eq!(counters.total.reallocations, 1);
    assert_eq!(counters.total_deallocations, 0);
    unsafe { a.dealloc(next, layout(new_size)) };
    assert_eq!(a.snapshot().live_bytes, 0);
    assert_eq!(
        a.snapshot().allocated_total_bytes,
        a.snapshot().deallocated_total_bytes
    );
    assert_eq!(a.band_snapshot().total_deallocations, 1);
    for r in [rx, ry] {
        let facts = global_store().snapshot_ref(r).unwrap();
        assert_eq!(facts.tagged_bytes, 0);
        assert_eq!(facts.outstanding, 0);
    }
}

#[test]
fn in_place_resize_preserves_contents_owner_and_facts_in_every_route() {
    for (old, new) in [
        (64, 128),
        (128, 64),
        (64, 512),
        (512, 64),
        (512, 1025),
        (1025, 513),
    ] {
        let a = AttributingAllocator::new(AlwaysInPlace::new());
        verify_deterministic_resize(&a, old, new, false);
        assert!(!a.inner().invalid_layout.get());
        assert!(a.inner().pointer.get().is_null());
    }
}

#[test]
fn moving_resize_preserves_contents_owner_and_facts_in_every_route() {
    for (old, new) in [
        (64, 128),
        (128, 64),
        (64, 512),
        (512, 64),
        (512, 1025),
        (1025, 513),
    ] {
        let a = AttributingAllocator::new(AlwaysMoving);
        verify_deterministic_resize(&a, old, new, true);
    }
}

#[test]
fn work_footer_preserves_original_amount_through_moving_and_in_place_resize() {
    fn run<A: GlobalAlloc>(allocator: &AttributingAllocator<A>, moves: bool) {
        let authority = common::authority(16 << 20);
        let work = authority
            .create_governed_work(
                novarocks_memory::ExternalRef::NONE,
                std::num::NonZeroU64::new(1 << 20).unwrap(),
            )
            .unwrap();
        let mut size = 1024;
        let mut pointer = work
            .run_work_scope(|| unsafe { allocator.alloc_zeroed(layout(size)) })
            .unwrap();
        assert!(!pointer.is_null());
        assert!(
            unsafe { std::slice::from_raw_parts(pointer, size) }
                .iter()
                .all(|&byte| byte == 0)
        );
        assert_eq!(work.work_committed_bytes(), Some(1032));
        unsafe { pointer.write_bytes(0xa8, size) };
        for next_size in [1500, 1020, 1300] {
            let next = work
                .run_work_scope(|| unsafe { allocator.realloc(pointer, layout(size), next_size) })
                .unwrap();
            assert!(!next.is_null());
            assert_eq!(pointer != next, moves);
            assert!(
                unsafe { std::slice::from_raw_parts(next, size.min(next_size).min(1020)) }
                    .iter()
                    .all(|&byte| byte == 0xa8)
            );
            assert_eq!(work.work_committed_bytes(), Some((next_size + 8) as u64));
            assert_eq!(allocator.snapshot().live_bytes, (next_size + 8) as u64);
            pointer = next;
            size = next_size;
        }
        work.check_work_publication().unwrap();
        unsafe { allocator.dealloc(pointer, layout(size)) };
        assert_eq!(work.work_committed_bytes(), Some(0));
        assert_eq!(allocator.snapshot().live_bytes, 0);
    }
    let in_place = AttributingAllocator::new(AlwaysInPlace::new());
    run(&in_place, false);
    assert!(!in_place.inner().invalid_layout.get());
    assert_eq!(in_place.inner().requested.get(), 1308);
    run(&AttributingAllocator::new(AlwaysMoving), true);
}

#[test]
fn failed_work_resize_and_band_crossing_preserve_the_original_obligation() {
    let allocator = AttributingAllocator::new(Failable {
        fail: AtomicBool::new(false),
    });
    let authority = common::authority(16 << 20);
    let work = authority
        .create_governed_work(
            novarocks_memory::ExternalRef::NONE,
            std::num::NonZeroU64::new(1 << 20).unwrap(),
        )
        .unwrap();
    let small = unsafe { allocator.alloc(layout(511)) };
    assert!(!small.is_null());
    let tagged = work
        .run_work_scope(|| unsafe { allocator.realloc(small, layout(511), 513) })
        .unwrap();
    assert!(!tagged.is_null());
    unsafe { tagged.write_bytes(0xc7, 513) };
    allocator.inner().fail.store(true, Ordering::Relaxed);
    let failed = work
        .run_work_scope(|| unsafe { allocator.realloc(tagged, layout(513), 511) })
        .unwrap();
    assert!(failed.is_null());
    assert_eq!(work.work_committed_bytes(), Some(521));
    assert_eq!(allocator.snapshot().live_bytes, 521);
    assert!(
        unsafe { std::slice::from_raw_parts(tagged, 513) }
            .iter()
            .all(|&byte| byte == 0xc7)
    );
    allocator.inner().fail.store(false, Ordering::Relaxed);
    let small = unsafe { allocator.realloc(tagged, layout(513), 511) };
    assert!(!small.is_null());
    assert_eq!(work.work_committed_bytes(), Some(0));
    assert_eq!(allocator.band_snapshot().small.live_bytes, 511);
    assert_eq!(allocator.band_snapshot().tagged.live_bytes, 0);
    unsafe { allocator.dealloc(small, layout(511)) };
}

#[test]
fn limit_reads_old_responsibility_until_the_successful_hook_records_it() {
    use std::sync::Barrier;

    struct PausedAfterSystem {
        completed: Barrier,
        resume: Barrier,
    }
    impl PausedAfterSystem {
        fn pause(&self) {
            self.completed.wait();
            self.resume.wait();
        }
    }
    // SAFETY: the test forwards each original pointer and layout unchanged.
    // Each hook only waits after System has finished using that input.
    unsafe impl GlobalAlloc for PausedAfterSystem {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            let pointer = unsafe { System.alloc(layout) };
            self.pause();
            pointer
        }
        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
            let pointer = unsafe { System.realloc(ptr, layout, bytes) };
            self.pause();
            pointer
        }
        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) };
            self.pause();
        }
    }

    let authority = common::authority(16 << 20);
    let work = authority
        .create_governed_work(
            novarocks_memory::ExternalRef::NONE,
            std::num::NonZeroU64::new(32768).unwrap(),
        )
        .unwrap();
    let allocator = AttributingAllocator::new(PausedAfterSystem {
        completed: Barrier::new(2),
        resume: Barrier::new(2),
    });
    let after_hook = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let first = work
                .run_work_scope(|| unsafe { allocator.alloc(layout(600)) })
                .unwrap();
            after_hook.wait();
            let grown = work
                .run_work_scope(|| unsafe { allocator.realloc(first, layout(600), 680) })
                .unwrap();
            after_hook.wait();
            let shrunk = work
                .run_work_scope(|| unsafe { allocator.realloc(grown, layout(680), 640) })
                .unwrap();
            after_hook.wait();
            unsafe { allocator.dealloc(shrunk, layout(640)) };
            after_hook.wait();
        });
        for (old, new) in [(0, 608), (608, 688), (688, 648), (648, 0)] {
            allocator.inner().completed.wait();
            assert_eq!(work.work_committed_bytes(), Some(old));
            work.check_work_publication().unwrap();
            allocator.inner().resume.wait();
            after_hook.wait();
            assert_eq!(work.work_committed_bytes(), Some(new));
        }
    });
    assert_eq!(allocator.snapshot().live_bytes, 0);
}
