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

//! Isolate the global allocator that traces view table addresses and deallocation.

use arrow_array::{BinaryViewArray, StringViewArray};
use arrow_buffer::Buffer;
use novarocks_value_arrays::{
    ByteLayout,
    build::ValueBuilder,
    control::{ValueStructure, global_growth, uncontrolled},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::{Cell, RefCell},
    convert::Infallible,
};

// Keep the allocator callback allocation-free. Record addresses, never
// dereference them. Identify the published table by its public slice only
// after construction, without predicting the size of the enclosing allocation.
struct Trace {
    expected: Option<Layout>,
    temporary: Option<usize>,
    released: bool,
    overlapping: [(usize, usize); 32],
    count: usize,
}
impl Trace {
    const EMPTY: Self = Self {
        expected: None,
        temporary: None,
        released: false,
        overlapping: [(0, 0); 32],
        count: 0,
    };
}
thread_local! {
    static TRACK: Cell<bool> = const { Cell::new(false) };
    static TRACE: RefCell<Trace> = const { RefCell::new(Trace::EMPTY) };
}
struct Probe;
fn allocated(pointer: *mut u8, size: usize, align: usize) {
    if !TRACK.try_with(Cell::get).unwrap_or(false) {
        return;
    }
    TRACE.with_borrow_mut(|trace| {
        if let Some(layout) = trace.expected {
            if (size, align) == (layout.size(), layout.align()) {
                trace.expected = None;
                trace.temporary = Some(pointer.addr());
            }
        } else if trace.temporary.is_some() {
            if let Some(block) = trace.overlapping.get_mut(trace.count) {
                *block = (pointer.addr(), size);
            }
            trace.count = trace.count.saturating_add(1);
        }
    });
}
fn released(address: usize) {
    if TRACK.try_with(Cell::get).unwrap_or(false) {
        TRACE.with_borrow_mut(|trace| {
            if trace.temporary == Some(address) {
                trace.temporary = None;
                trace.released = true;
            }
            // A later allocation at the same address is a different owner.
            for block in &mut trace.overlapping {
                if block.0 == address {
                    *block = (0, 0);
                }
            }
        });
    }
}
// SAFETY: Requests and pointers are delegated unchanged to System. Recording
// uses only allocation-free thread-local integer cells on the active thread.
unsafe impl GlobalAlloc for Probe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc(layout) };
        if !pointer.is_null() {
            allocated(pointer, layout.size(), layout.align());
        }
        pointer
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let pointer = unsafe { System.alloc_zeroed(layout) };
        if !pointer.is_null() {
            allocated(pointer, layout.size(), layout.align());
        }
        pointer
    }
    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let address = pointer.addr();
        let result = unsafe { System.realloc(pointer, layout, size) };
        if !result.is_null() {
            released(address);
            allocated(result, size, layout.align());
        }
        result
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        released(pointer.addr());
        unsafe { System.dealloc(pointer, layout) }
    }
}
#[global_allocator]
static ALLOCATOR: Probe = Probe;
struct StopTracking;
impl Drop for StopTracking {
    fn drop(&mut self) {
        TRACK.with(|value| value.set(false));
    }
}

#[test]
fn original_view_publication_counts_one_shared_payload_while_the_vector_is_live() {
    for layout in [ByteLayout::Utf8View, ByteLayout::BinaryView] {
        for count in [64, 0, 1] {
            let sources = (0..count)
                .map(|_| Buffer::from_vec(b"independent long shared region".to_vec()))
                .collect::<Vec<_>>();
            let mut builder = ValueBuilder::new(layout);
            for source in &sources {
                let mut row = builder.begin_row();
                if layout.is_utf8() {
                    row.write_string_region(
                        source,
                        0..source.len(),
                        std::str::from_utf8(source.as_slice()).unwrap(),
                        &mut global_growth,
                        &mut uncontrolled,
                    )
                    .unwrap();
                } else {
                    row.write_binary_region(
                        source,
                        0..source.len(),
                        &mut global_growth,
                        &mut uncontrolled,
                    )
                    .unwrap();
                }
                row.commit(&mut global_growth, &mut uncontrolled).unwrap();
            }
            let payload = Layout::array::<Buffer>(count).unwrap();
            TRACE.set(Trace::EMPTY);
            let observations = Cell::new(0);
            let mut table_requests = 0;
            let stop = StopTracking;
            TRACK.set(true);
            let built = builder
                .finish_structured_observed(
                    &mut |request| {
                        if request == payload {
                            assert_eq!(observations.get(), 1);
                            table_requests += 1;
                            TRACE.with_borrow_mut(|trace| trace.expected = Some(request));
                        }
                        Ok::<_, Infallible>(())
                    },
                    &mut uncontrolled,
                    &mut |event| {
                        if let ValueStructure::SharedOwner(actual) = event {
                            observations.set(observations.get() + 1);
                            assert_eq!(actual, payload);
                        }
                        Ok(())
                    },
                )
                .unwrap();
            drop(stop);
            assert_eq!(observations.get(), 1);
            assert_eq!(table_requests, usize::from(count != 0));
            let array = built.array.as_any();
            let buffers: &[Buffer] = if layout.is_utf8() {
                array
                    .downcast_ref::<StringViewArray>()
                    .unwrap()
                    .data_buffers()
            } else {
                array
                    .downcast_ref::<BinaryViewArray>()
                    .unwrap()
                    .data_buffers()
            };
            assert_eq!(buffers.len(), count);
            assert_eq!(std::mem::size_of_val(buffers), payload.size());
            for (buffer, source) in buffers.iter().zip(&sources) {
                assert_eq!(buffer.as_ptr(), source.as_ptr());
                assert_eq!(source.strong_count(), 2);
            }
            if count != 0 {
                let trace = TRACE.replace(Trace::EMPTY);
                assert!(trace.released, "temporary table did not exit");
                assert!(
                    trace.count <= trace.overlapping.len(),
                    "allocation trace full"
                );
                let start = buffers.as_ptr().addr();
                let end = start + payload.size();
                assert!(
                    trace.overlapping[..trace.count]
                        .iter()
                        .any(|&(address, size)| address <= start && end <= address + size),
                    "published table was not allocated while the vector was live"
                );
            }
            assert_eq!(built.array.len(), count);
            built.array.to_data().validate_full().unwrap();
            drop(built);
            for source in &sources {
                assert_eq!(source.strong_count(), 1);
                assert_eq!(source.as_slice(), b"independent long shared region");
            }
        }
    }
}
