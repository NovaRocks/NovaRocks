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
use std::cell::Cell;

pub struct AlwaysMoving;

// SAFETY: every allocation uses System with the exact supplied layout. Resize
// allocates while the old block remains live, copies the required prefix, then
// releases the old block. Failure leaves the old block untouched.
unsafe impl GlobalAlloc for AlwaysMoving {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let Ok(next_layout) = Layout::from_size_align(n, l.align()) else {
            return std::ptr::null_mut();
        };
        let next = unsafe { System.alloc(next_layout) };
        if !next.is_null() {
            unsafe {
                std::ptr::copy_nonoverlapping(p, next, l.size().min(n));
                System.dealloc(p, l);
            }
        }
        next
    }
}

/// One block with spare backing solely to force the in-place allocator contract.
/// Cell deliberately prevents shared concurrent use of this single-block fixture.
/// Its backing size is not an attribution or performance oracle.
pub struct AlwaysInPlace {
    pub pointer: Cell<*mut u8>,
    pub requested: Cell<usize>,
    alignment: Cell<usize>,
    pub invalid_layout: Cell<bool>,
}
impl AlwaysInPlace {
    const CAPACITY: usize = 4096;
    pub const fn new() -> Self {
        Self {
            pointer: Cell::new(std::ptr::null_mut()),
            requested: Cell::new(0),
            alignment: Cell::new(0),
            invalid_layout: Cell::new(false),
        }
    }
    fn matches(&self, p: *mut u8, l: Layout) -> bool {
        let matches = self.pointer.get() == p
            && self.requested.get() == l.size()
            && self.alignment.get() == l.align();
        if !matches {
            self.invalid_layout.set(true);
        }
        matches
    }
}
// SAFETY: this single-thread fixture admits one allocation and retains its real
// System backing through every bounded resize. It verifies the wrapper's exact
// current layout and frees with the original backing layout, without unwinding.
unsafe impl GlobalAlloc for AlwaysInPlace {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if !self.pointer.get().is_null() || l.size() > Self::CAPACITY {
            return std::ptr::null_mut();
        }
        let Ok(backing) = Layout::from_size_align(Self::CAPACITY, l.align()) else {
            return std::ptr::null_mut();
        };
        let p = unsafe { System.alloc(backing) };
        if !p.is_null() {
            self.pointer.set(p);
            self.requested.set(l.size());
            self.alignment.set(l.align());
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        if !self.matches(p, l) {
            return;
        }
        let Ok(backing) = Layout::from_size_align(Self::CAPACITY, l.align()) else {
            return;
        };
        unsafe { System.dealloc(p, backing) };
        self.pointer.set(std::ptr::null_mut());
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if !self.matches(p, l) || n > Self::CAPACITY {
            return std::ptr::null_mut();
        }
        self.requested.set(n);
        p
    }
}
