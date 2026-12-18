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

//! These tests require a global allocator to observe requests and releases on the test thread.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

mod derivation;
mod owner;

thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static CALLS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
    static FREED: Cell<usize> = const { Cell::new(0) };
}

struct Probe;

fn record(bytes: usize) {
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        let _ = CALLS.try_with(|value| value.set(value.get() + 1));
        let _ = BYTES.try_with(|value| value.set(value.get() + bytes));
    }
}

// SAFETY: Every request is delegated unchanged to System; observations use
// only allocation-free thread-local integer cells.
unsafe impl GlobalAlloc for Probe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let next = unsafe { System.realloc(ptr, layout, size) };
        if !next.is_null() {
            record(size);
            if TRACK.try_with(Cell::get).unwrap_or(false) {
                let _ = FREED.try_with(|value| value.set(value.get() + layout.size()));
            }
        }
        next
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if TRACK.try_with(Cell::get).unwrap_or(false) {
            let _ = FREED.try_with(|value| value.set(value.get() + layout.size()));
        }
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: Probe = Probe;

fn tracked<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    CALLS.with(|value| value.set(0));
    BYTES.with(|value| value.set(0));
    FREED.with(|value| value.set(0));
    TRACK.with(|value| value.set(true));
    let result = f();
    TRACK.with(|value| value.set(false));
    (result, CALLS.with(Cell::get), BYTES.with(Cell::get))
}
