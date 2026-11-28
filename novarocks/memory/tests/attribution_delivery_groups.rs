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
use novarocks_memory::attribution::{AttributingAllocator, binding};
use novarocks_memory::lane::{
    DeliveryAccount, DeliveryError, DeliveryGroup, RecordRegion, RecordStorePin,
    ResponsibilityClass, global_store,
};
use std::alloc::{GlobalAlloc, Layout, System};

fn layout(bytes: usize) -> Layout {
    Layout::from_size_align(bytes, 8).unwrap()
}

#[test]
fn nested_groups_keep_independent_publication_and_explicit_priority() {
    let account = DeliveryAccount::new();
    let explicit = RecordStorePin::global()
        .acquire(1, ResponsibilityClass::Query, RecordRegion::Funding)
        .unwrap();
    let a = AttributingAllocator::new(System);
    let mut outer = DeliveryGroup::prepare(&account).unwrap();
    let mut inner = DeliveryGroup::prepare(&account).unwrap();
    let (x, y, z) = outer
        .scope(|| {
            let x = unsafe { a.alloc(layout(600)) };
            let y = inner.scope(|| unsafe { a.alloc(layout(700)) }).unwrap();
            let previous = unsafe { binding::install_explicit(explicit.reference()) };
            let z = unsafe { a.alloc(layout(900)) };
            unsafe { binding::restore_explicit(previous) };
            (x, y, z)
        })
        .unwrap();
    assert!(!x.is_null() && !y.is_null() && !z.is_null());
    let prepared = outer.seal();
    assert_eq!(prepared.live_bytes(), 608);
    assert_eq!(inner.seal().publish().unwrap(), 708);
    assert_eq!(account.committed_bytes(), 708);
    assert_eq!(prepared.publish().unwrap(), 608);
    assert_eq!(account.committed_bytes(), 1316);
    assert_eq!(
        global_store()
            .snapshot_ref(explicit.reference())
            .unwrap()
            .tagged_bytes,
        908
    );
    unsafe {
        a.dealloc(x, layout(600));
        a.dealloc(y, layout(700));
        a.dealloc(z, layout(900));
    }
    assert_eq!(account.committed_bytes(), 0);
}

#[test]
fn growth_without_original_scope_preserves_physical_facts_and_flags_publication() {
    let account = DeliveryAccount::new();
    let a = AttributingAllocator::new(System);
    let mut first = DeliveryGroup::prepare(&account).unwrap();
    let p = first.scope(|| unsafe { a.alloc(layout(600)) }).unwrap();
    assert!(!p.is_null());
    first.seal().publish().unwrap();
    let p = unsafe { a.realloc(p, layout(600), 680) };
    assert!(!p.is_null());
    assert_eq!(account.committed_bytes(), 688);
    assert_eq!(account.coverage_faults(), 1);
    assert_eq!(
        DeliveryGroup::prepare(&account).unwrap().seal().publish(),
        Err(DeliveryError::CoverageIncomplete)
    );
    unsafe { a.dealloc(p, layout(680)) };
    assert_eq!(account.committed_bytes(), 0);
}
