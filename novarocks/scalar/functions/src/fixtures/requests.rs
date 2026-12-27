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

//! Independent requested-Layout measurements, with input and host stock excluded.
//! This test-only observer is not a production allocator or a funding authority.
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::{Cell, RefCell},
};

struct Requests;
#[global_allocator]
static REQUESTS: Requests = Requests;
const SLOTS: usize = 8192;
struct Measured {
    cumulative: usize,
    requests: usize,
    live: usize,
    peak: usize,
    slots: [(usize, usize); SLOTS],
    overflow: bool,
}
impl Measured {
    const fn new() -> Self {
        Self {
            cumulative: 0,
            requests: 0,
            live: 0,
            peak: 0,
            slots: [(0, 0); SLOTS],
            overflow: false,
        }
    }
    fn allocate(&mut self, pointer: *mut u8, size: usize) {
        if pointer.is_null() || size == 0 {
            return;
        }
        self.cumulative += size;
        self.requests += 1;
        self.live += size;
        self.peak = self.peak.max(self.live);
        if let Some(slot) = self.slots.iter_mut().find(|slot| slot.0 == 0) {
            *slot = (pointer.addr(), size);
        } else {
            self.overflow = true;
        }
    }
    fn release(&mut self, pointer: *mut u8) {
        if let Some(slot) = self
            .slots
            .iter_mut()
            .find(|slot| slot.0 == pointer.addr() && slot.0 != 0)
        {
            self.live -= slot.1;
            *slot = (0, 0);
        }
    }
    fn reallocate(&mut self, old_pointer: *mut u8, new_pointer: *mut u8, size: usize) {
        if new_pointer.is_null() {
            return;
        }
        // Fix the old slot before adding the new request: an in-place realloc
        // may put its new record into an earlier hole with the same address.
        let old = self
            .slots
            .iter()
            .position(|slot| slot.0 == old_pointer.addr() && slot.0 != 0);
        self.allocate(new_pointer, size);
        if let Some(index) = old {
            self.live -= self.slots[index].1;
            self.slots[index] = (0, 0);
        }
    }
}
thread_local! {
    static ENABLED: Cell<bool> = const { Cell::new(false) };
    static MEASURED: RefCell<Measured> = const { RefCell::new(Measured::new()) };
}
fn observe(operation: impl FnOnce(&mut Measured)) {
    let _ = ENABLED.try_with(|enabled| {
        if enabled.get() {
            let _ = MEASURED.try_with(|measured| operation(&mut measured.borrow_mut()));
        }
    });
}
unsafe impl GlobalAlloc for Requests {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        observe(|m| m.allocate(pointer, layout.size()));
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        observe(|m| m.allocate(pointer, layout.size()));
        pointer
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        observe(|m| m.release(pointer));
        unsafe {
            System.dealloc(pointer, layout);
        }
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let new_pointer = unsafe { System.realloc(pointer, layout, size) };
        if !new_pointer.is_null() {
            // The full new request counts even for in-place growth. The old/new
            // overlap is a conservative peak until the old request retires.
            observe(|m| m.reallocate(pointer, new_pointer, size));
        }
        new_pointer
    }
}
pub(crate) fn without_recording<T>(operation: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            let _ = ENABLED.try_with(|enabled| enabled.set(self.0));
        }
    }
    let old = ENABLED
        .try_with(|enabled| enabled.replace(false))
        .unwrap_or(false);
    let restore = Restore(old);
    let result = operation();
    drop(restore);
    result
}
pub(crate) fn measured<T>(operation: impl FnOnce() -> T) -> (T, (usize, usize, usize, usize)) {
    MEASURED.with(|measured| *measured.borrow_mut() = Measured::new());
    ENABLED.with(|enabled| enabled.set(true));
    struct Stop;
    impl Drop for Stop {
        fn drop(&mut self) {
            ENABLED.with(|enabled| enabled.set(false));
        }
    }
    let stop = Stop;
    let result = operation();
    drop(stop);
    let facts = MEASURED.with(|measured| {
        let m = measured.borrow();
        assert!(
            !m.overflow,
            "fixed observer capacity must cover all actual requests"
        );
        (m.cumulative, m.requests, m.peak, m.live)
    });
    (result, facts)
}

#[cfg(test)]
mod tests;
