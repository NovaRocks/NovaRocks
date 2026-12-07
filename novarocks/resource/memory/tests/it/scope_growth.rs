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
use std::num::NonZeroU64;

use novarocks_memory::attribution::{AttributingAllocator, band::tagged_layout};
use novarocks_memory::{ExternalRef, NodeQueryMemoryLimit};

use crate::{MIB, authority, work};

#[test]
fn the_original_work_scope_reports_signed_net_ordinary_bytes() {
    let authority = authority(32 * MIB);
    let original = work(&authority, 16 * MIB);
    let sibling = work(&authority, 16 * MIB);
    let allocator = AttributingAllocator::new(System);
    let ordinary = Layout::from_size_align(768, 8).unwrap();
    let ordinary_bytes = tagged_layout(ordinary).unwrap().size() as i128;
    let small = Layout::from_size_align(32, 8).unwrap();

    let ((original_ptr, nested_ptr), outer_growth) = original
        .run_work_scope_with_growth(|| {
            let original_ptr = unsafe { allocator.alloc(ordinary) };
            let small_ptr = unsafe { allocator.alloc(small) };
            assert!(!original_ptr.is_null() && !small_ptr.is_null());
            let (nested_ptr, nested_growth) = original
                .run_work_scope_with_growth(|| unsafe { allocator.alloc(ordinary) })
                .unwrap();
            assert_eq!(nested_growth.net_bytes(), ordinary_bytes);
            let (_, sibling_growth) = sibling
                .run_work_scope_with_growth(|| {
                    let temporary = unsafe { allocator.alloc(ordinary) };
                    assert!(!temporary.is_null());
                    unsafe { allocator.dealloc(temporary, ordinary) };
                })
                .unwrap();
            assert_eq!(sibling_growth.net_bytes(), 0);
            unsafe { allocator.dealloc(small_ptr, small) };
            (original_ptr, nested_ptr)
        })
        .unwrap();
    assert_eq!(outer_growth.net_bytes(), 2 * ordinary_bytes);

    let foreign_ptr = sibling
        .run_work_scope(|| unsafe { allocator.alloc(ordinary) })
        .unwrap();
    let (_, release) = original
        .run_work_scope_with_growth(|| unsafe {
            allocator.dealloc(original_ptr, ordinary);
            allocator.dealloc(nested_ptr, ordinary);
            allocator.dealloc(foreign_ptr, ordinary);
        })
        .unwrap();
    assert_eq!(release.net_bytes(), -2 * ordinary_bytes);
    assert_eq!(original.work_committed_bytes(), Some(0));
    assert_eq!(sibling.work_committed_bytes(), Some(0));
}

#[test]
fn prepaid_node_query_allocation_contributes_once_to_ordinary_scope_growth() {
    let authority = authority(32 * MIB);
    let account = authority
        .create_node_query_work(
            ExternalRef::new(1, 1),
            NonZeroU64::new(16 * MIB).unwrap(),
            NodeQueryMemoryLimit::new(16 * MIB, None),
        )
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(768, 8).unwrap();
    let bytes = tagged_layout(layout).unwrap().size();
    let (pointer, allocation) = account
        .run_work_scope_with_growth(|| {
            let mut pointer = std::ptr::null_mut();
            account
                .run_prepaid_allocation(layout, || {
                    pointer = unsafe { allocator.alloc(layout) };
                    !pointer.is_null()
                })
                .unwrap();
            assert!(!pointer.is_null());
            pointer
        })
        .unwrap();
    assert_eq!(allocation.net_bytes(), bytes as i128);
    assert_eq!(account.work_committed_bytes(), Some(bytes as u64));

    let (_, release) = account
        .run_work_scope_with_growth(|| unsafe { allocator.dealloc(pointer, layout) })
        .unwrap();
    assert_eq!(release.net_bytes(), -(bytes as i128));
    assert_eq!(account.work_committed_bytes(), Some(0));
}
