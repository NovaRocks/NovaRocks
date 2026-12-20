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

//! Install AttributingAllocator before libtest starts. Both the explicit owner
//! helpers using allocator_api2::Global and the shared record indexes allocate
//! through the same process allocator.

#[path = "../common/mod.rs"]
mod common;
mod explicit;

use novarocks_memory::attribution::AttributingAllocator;
use std::alloc::{GlobalAlloc, Layout, System};

#[global_allocator]
static GLOBAL: AttributingAllocator<System> = AttributingAllocator::new(System);

#[test]
fn const_wrapper_is_available_without_runtime_initialization() {
    // libtest startup itself has already exercised the installed const wrapper.
    assert!(GLOBAL.snapshot().allocations > 0);
    let l = Layout::from_size_align(513, 1).unwrap();
    let p = unsafe { GLOBAL.alloc(l) };
    assert!(!p.is_null());
    unsafe { GLOBAL.dealloc(p, l) };
}
