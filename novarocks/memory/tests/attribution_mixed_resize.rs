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
#[path = "common/resize.rs"]
mod resize;
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::lane::{DeliveryAccount, DeliveryGroup};
use resize::{AlwaysInPlace, AlwaysMoving};
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};

fn layout(n: usize) -> Layout {
    Layout::from_size_align(n, 64).unwrap()
}

fn mixed_once<A: GlobalAlloc>(a: &AttributingAllocator<A>, moves: bool) {
    let work = DeliveryAccount::new();
    let mut original = DeliveryGroup::prepare(&work).unwrap();
    let p = original
        .scope(|| unsafe { a.alloc_zeroed(layout(1024)) })
        .unwrap();
    assert!(!p.is_null());
    assert!(p.align_offset(64) == 0);
    assert!(
        unsafe { std::slice::from_raw_parts(p, 1024) }
            .iter()
            .all(|&b| b == 0)
    );
    unsafe { std::ptr::write_bytes(p, 0xa8, 1024) };
    assert_eq!(original.seal().publish().unwrap(), 1032);

    let mut extend = DeliveryGroup::prepare(&work).unwrap();
    let p2 = extend
        .scope(|| unsafe { a.realloc(p, layout(1024), 1500) })
        .unwrap();
    assert!(!p2.is_null());
    assert_eq!(p != p2, moves);
    assert!(p2.align_offset(64) == 0);
    assert_eq!(work.committed_bytes(), 1032);
    assert_eq!(a.snapshot().live_bytes, 1524);
    assert!(
        unsafe { std::slice::from_raw_parts(p2, 1024) }
            .iter()
            .all(|&b| b == 0xa8)
    );

    let p3 = extend
        .scope(|| unsafe { a.realloc(p2, layout(1500), 1020) })
        .unwrap();
    assert!(!p3.is_null());
    assert_eq!(work.committed_bytes(), 1028);
    assert_eq!(a.snapshot().live_bytes, 1044);
    let prepared = extend.seal();
    assert_eq!(prepared.live_bytes(), 16);
    assert_eq!(prepared.publish().unwrap(), 16);
    assert_eq!(work.committed_bytes(), 1044);

    let mut extend_again = DeliveryGroup::prepare(&work).unwrap();
    let p4 = extend_again
        .scope(|| unsafe { a.realloc(p3, layout(1020), 1300) })
        .unwrap();
    assert!(!p4.is_null());
    assert_eq!(work.committed_bytes(), 1044);
    assert_eq!(extend_again.seal().publish().unwrap(), 280);
    assert_eq!(work.committed_bytes(), 1324);
    unsafe { a.dealloc(p4, layout(1300)) };
    assert_eq!(work.committed_bytes(), 0);
    assert_eq!(work.coverage_faults(), 0);
    assert_eq!(a.snapshot().live_bytes, 0);
}

#[test]
fn moving_and_in_place_mixed_footer_reconstruct_the_exact_layout() {
    let in_place = AttributingAllocator::new(AlwaysInPlace::new());
    mixed_once(&in_place, false);
    assert!(!in_place.inner().invalid_layout.get());
    assert_eq!(in_place.inner().requested.get(), 1324);
    mixed_once(&AttributingAllocator::new(AlwaysMoving), true);
}

struct Failable(AtomicBool);

// SAFETY: alloc and free retain the System layout, and the deliberate failure
// never touches the old backing.
unsafe impl GlobalAlloc for Failable {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { System.alloc(layout) }
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        unsafe { System.dealloc(pointer, layout) };
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
        if self.0.load(Ordering::Relaxed) {
            std::ptr::null_mut()
        } else {
            unsafe { System.realloc(pointer, layout, bytes) }
        }
    }
}

#[test]
fn failure_preserves_footer_and_crossing_bands_releases_both_sources() {
    let a = AttributingAllocator::new(Failable(AtomicBool::new(false)));
    let account = DeliveryAccount::new();
    let mut base = DeliveryGroup::prepare(&account).unwrap();
    let mut pointer = unsafe { a.alloc(layout(511)) };
    assert!(!pointer.is_null());
    pointer = base
        .scope(|| unsafe { a.realloc(pointer, layout(511), 512) })
        .unwrap();
    assert!(!pointer.is_null());
    assert_eq!(base.seal().publish().unwrap(), 520);

    let mut delta = DeliveryGroup::prepare(&account).unwrap();
    pointer = delta
        .scope(|| unsafe { a.realloc(pointer, layout(512), 513) })
        .unwrap();
    assert!(!pointer.is_null());
    unsafe { std::ptr::write_bytes(pointer, 0xc7, 513) };
    a.inner().0.store(true, Ordering::Relaxed);
    let failed = delta
        .scope(|| unsafe { a.realloc(pointer, layout(513), 511) })
        .unwrap();
    assert!(failed.is_null());
    assert_eq!(account.committed_bytes(), 520);
    assert_eq!(a.snapshot().live_bytes, 537);
    assert!(
        unsafe { std::slice::from_raw_parts(pointer, 513) }
            .iter()
            .all(|&b| b == 0xc7)
    );
    let sealed = delta.seal();
    assert_eq!(sealed.live_bytes(), 17);
    assert_eq!(sealed.publish().unwrap(), 17);

    a.inner().0.store(false, Ordering::Relaxed);
    pointer = unsafe { a.realloc(pointer, layout(513), 511) };
    assert!(!pointer.is_null());
    assert_eq!(account.committed_bytes(), 0);
    assert_eq!(a.band_snapshot().small.live_bytes, 511);
    assert_eq!(a.band_snapshot().tagged.live_bytes, 0);
    unsafe { a.dealloc(pointer, layout(511)) };
    assert_eq!(a.snapshot().live_bytes, 0);
}

struct SendBacking(NonNull<u8>);

// SAFETY: the test transfers a unique live allocation to the freeing thread.
unsafe impl Send for SendBacking {}

impl SendBacking {
    fn release<A: GlobalAlloc>(self, allocator: &AttributingAllocator<A>, size: usize) {
        unsafe { allocator.dealloc(self.0.as_ptr(), layout(size)) };
    }
}

#[test]
fn remote_release_debits_the_origin_even_after_a_later_growth_group_is_sealed() {
    let a = AttributingAllocator::new(System);
    let owner = DeliveryAccount::new();
    let mut base = DeliveryGroup::prepare(&owner).unwrap();
    let p = base.scope(|| unsafe { a.alloc(layout(600)) }).unwrap();
    assert!(!p.is_null());
    base.seal().publish().unwrap();

    let mut growth = DeliveryGroup::prepare(&owner).unwrap();
    let p = growth
        .scope(|| unsafe { a.realloc(p, layout(600), 850) })
        .unwrap();
    let backing = SendBacking(NonNull::new(p).unwrap());
    let prepared = growth.seal();
    let another_work = DeliveryAccount::new();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut other = DeliveryGroup::prepare(&another_work).unwrap();
            other.scope(|| backing.release(&a, 850)).unwrap();
            assert_eq!(other.seal().publish().unwrap(), 0);
        });
    });
    assert_eq!(prepared.publish().unwrap(), 0);
    assert_eq!(owner.committed_bytes(), 0);
    assert_eq!(another_work.committed_bytes(), 0);
    assert_eq!(a.snapshot().live_bytes, 0);
}
