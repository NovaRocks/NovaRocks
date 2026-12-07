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

//! Global allocator adapter. Every route preserves requested Layout and provenance.
// Design: ADR-0167 (docs/adr/ADR-0167-size-banded-allocation-attribution.md)
use super::{
    band::{is_tagged, tagged_layout},
    counters::{BandCounters, BandSnapshot},
    tls,
};
use crate::lane::{RecordRef, global_store};
use crate::observe::allocator::AllocatorSnapshot;
use std::alloc::{GlobalAlloc, Layout};
use std::ptr;
/// Const construction permits installation before main. Hook paths allocate no
/// metadata and invoke no application policy. Bound accounting may enter the
/// Work and node-query leaves, which never allocate or call the underlying allocator.
pub struct AttributingAllocator<A: GlobalAlloc> {
    inner: A,
    counters: BandCounters,
}
impl<A: GlobalAlloc> AttributingAllocator<A> {
    pub const fn new(inner: A) -> Self {
        Self {
            inner,
            counters: BandCounters::new(),
        }
    }
    pub const fn inner(&self) -> &A {
        &self.inner
    }
    pub fn snapshot(&self) -> AllocatorSnapshot {
        self.counters.snapshot().total
    }
    pub fn band_snapshot(&self) -> BandSnapshot {
        self.counters.snapshot()
    }
    #[inline]
    fn owner() -> RecordRef {
        tls::effective_owner()
    }
    #[inline]
    unsafe fn allocate(&self, layout: Layout, zeroed: bool) -> *mut u8 {
        if !is_tagged(layout.size()) {
            // SAFETY: original caller layout is unchanged, including zeroing semantics.
            let p = unsafe {
                if zeroed {
                    self.inner.alloc_zeroed(layout)
                } else {
                    self.inner.alloc(layout)
                }
            };
            self.counters.small.record_allocation(p, layout.size());
            return p;
        }
        let Some(extended) = tagged_layout(layout) else {
            self.counters.tagged.record_failure();
            return ptr::null_mut();
        };
        let owner = Self::owner();
        // SAFETY: checked extended layout retains original alignment.
        let p = unsafe {
            if zeroed {
                self.inner.alloc_zeroed(extended)
            } else {
                self.inner.alloc(extended)
            }
        };
        self.counters.tagged.record_allocation(p, extended.size());
        if !p.is_null() {
            // SAFETY: reserved eight initialized/writable tail bytes. The bound
            // owner or immortal unattributed record is held through publication.
            unsafe {
                owner.write(p.add(layout.size()));
                if tls::redeem_prepaid_allocation(owner, layout, extended.size()) {
                    tls::add_transfer(owner.split_footer().0, extended.size() as i64, 0, 1);
                } else {
                    tls::add_tagged(owner, extended.size() as i64, 1);
                }
            }
        }
        p
    }

    fn record_resize(
        &self,
        next: *mut u8,
        old_tagged: bool,
        new_tagged: bool,
        old_size: usize,
        new_size: usize,
    ) {
        if old_tagged == new_tagged {
            self.counters
                .band(new_tagged)
                .record_reallocation(next, old_size, new_size);
        } else {
            self.counters.migrate(old_tagged, old_size, new_size);
        }
    }
}
// SAFETY: tagged layouts reserve one source footer. The allocator retains the user's alignment/content, and translates every release/resize to
// the exact corresponding inner layout. Facts publish before pointer escape;
// a genuine allocation or slot pin protects the last record update on release.
unsafe impl<A: GlobalAlloc> GlobalAlloc for AttributingAllocator<A> {
    #[inline]
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        unsafe { self.allocate(layout, false) }
    }
    #[inline]
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        unsafe { self.allocate(layout, true) }
    }
    #[inline]
    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        if !is_tagged(layout.size()) {
            // SAFETY: original pointer and layout are forwarded unchanged.
            unsafe { self.inner.dealloc(p, layout) };
            self.counters.small.record_release(layout.size());
            self.counters.record_deallocation(false);
            return;
        }
        // SAFETY: the base is initialized for every live tagged allocation.
        let tail = unsafe { p.add(layout.size()) };
        let owner = unsafe { RecordRef::read(tail) };
        let Some(extended) = tagged_layout(layout) else {
            self.counters.tagged.record_failure();
            return;
        };
        let valid = global_store()
            .resolve_hook(owner.split_footer().0)
            .is_some();
        // SAFETY: exactly the layout used to allocate this pointer.
        unsafe { self.inner.dealloc(p, extended) };
        if valid {
            // SAFETY: published count or source slot pin keeps the record alive
            // until this final decrement. No record is read after the decrement.
            unsafe { tls::add_tagged(owner, -(extended.size() as i64), -1) };
        }
        self.counters.tagged.record_release(extended.size());
        self.counters.record_deallocation(true);
    }
    #[inline]
    unsafe fn realloc(&self, p: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let old_tagged = is_tagged(layout.size());
        let new_tagged = is_tagged(new_size);
        if !old_tagged && !new_tagged {
            // SAFETY: caller's original valid resize arguments, unchanged.
            let next = unsafe { self.inner.realloc(p, layout, new_size) };
            self.counters
                .small
                .record_reallocation(next, layout.size(), new_size);
            return next;
        }
        let old_owner = if old_tagged {
            // SAFETY: the contract guarantees the live original tagged layout.
            let tail = unsafe { p.add(layout.size()) };
            Some(unsafe { RecordRef::read(tail) })
        } else {
            None
        };
        let new_layout = Layout::from_size_align(new_size, layout.align())
            .ok()
            .and_then(|l| {
                if new_tagged {
                    tagged_layout(l)
                } else {
                    Some(l)
                }
            });
        let Some(new_layout) = new_layout else {
            self.counters.band(new_tagged).record_failure();
            return ptr::null_mut();
        };
        let old_layout = if old_tagged {
            tagged_layout(layout)
        } else {
            Some(layout)
        };
        let Some(old_layout) = old_layout else {
            self.counters.band(new_tagged).record_failure();
            return ptr::null_mut();
        };
        let owner = old_owner.unwrap_or_else(Self::owner);
        let valid = if old_tagged {
            global_store()
                .resolve_hook(owner.split_footer().0)
                .is_some()
        } else {
            true
        };
        // SAFETY: exact old inner layout and checked new size, original alignment.
        let next = unsafe { self.inner.realloc(p, old_layout, new_layout.size()) };
        if next.is_null() {
            self.counters.band(new_tagged).record_failure();
            return next;
        }
        if new_tagged {
            // SAFETY: new block includes requested eight-byte tail at new_size.
            unsafe { owner.write(next.add(new_size)) };
        }
        if valid {
            let (bytes, count) = match (old_tagged, new_tagged) {
                (true, true) => (new_layout.size() as i64 - old_layout.size() as i64, 0),
                (false, true) => (new_layout.size() as i64, 1),
                (true, false) => (-(old_layout.size() as i64), -1),
                (false, false) => (0, 0),
            };
            // SAFETY: original live allocation protects resize/removal; current
            // binding owner protects a newly established source. Static store.
            unsafe { tls::add_tagged(owner, bytes, count) };
        }
        self.record_resize(
            next,
            old_tagged,
            new_tagged,
            old_layout.size(),
            new_layout.size(),
        );
        next
    }
}
