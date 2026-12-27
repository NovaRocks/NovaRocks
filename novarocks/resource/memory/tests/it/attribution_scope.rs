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
use super::common::*;
use novarocks_memory::attribution::{AttributingAllocator, binding};
use novarocks_memory::lane::{RecordRef, global_store};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    ptr::NonNull,
};
fn layout() -> Layout {
    Layout::from_size_align(600, 8).unwrap()
}
fn allocate(a: &AttributingAllocator<System>) -> NonNull<u8> {
    NonNull::new(unsafe { a.alloc(layout()) }).unwrap()
}
fn source(p: NonNull<u8>) -> RecordRef {
    // SAFETY: genuine tagged block has its initialized reserved tail.
    unsafe { RecordRef::read(p.as_ptr().add(600)) }
}
fn release(a: &AttributingAllocator<System>, p: NonNull<u8>) {
    // SAFETY: exact original layout, one release per returned pointer.
    unsafe { a.dealloc(p.as_ptr(), layout()) };
}
#[test]
fn nested_steps_restore_bindings_and_leave_no_slot_on_unwind() {
    let manager = manager();
    let x = manager.create_service_observation();
    let y = manager.create_service_observation();
    let a = AttributingAllocator::new(System);
    x.run(|| {
        x.run(|| {
            let p = allocate(&a);
            assert_eq!(source(p), reference(&x));
            release(&a, p);
        });
        y.run(|| {
            let p = allocate(&a);
            assert_eq!(source(p), reference(&y));
            release(&a, p);
        });
        let p = allocate(&a);
        assert_eq!(source(p), reference(&x));
        release(&a, p);
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| y.run(|| {
                let p = allocate(&a);
                release(&a, p);
                panic!("intentional step unwind");
            })))
            .is_err()
        );
        let p = allocate(&a);
        assert_eq!(source(p), reference(&x));
        release(&a, p);
    });
    assert_eq!(binding::pending_bytes(), 0);
    for lane in [x, y] {
        let s = lane.snapshot();
        assert_eq!((s.tagged_bytes, s.outstanding, s.slot_pins), (0, 0, 0));
        lane.stop_producing().unwrap();
    }
    let p = allocate(&a);
    assert_ne!(source(p), RecordRef::NONE);
    assert_eq!(
        global_store()
            .resolve(source(p))
            .unwrap()
            .responsibility_class(),
        novarocks_memory::lane::ResponsibilityClass::Unattributed
    );
    release(&a, p);
}
#[test]
fn query_and_service_steps_restore_the_original_owner() {
    let task = task();
    let service = manager().create_service_observation();
    let allocator = AttributingAllocator::new(System);
    let block = task
        .run(|| {
            service.run_service(|| {
                let p = allocate(&allocator);
                assert_eq!(source(p), reference(&service));
                release(&allocator, p);
            });
            allocate(&allocator)
        })
        .unwrap();
    assert_eq!(source(block), task.record_ref());
    assert_eq!(task.accounted_bytes(), 608);
    release(&allocator, block);
    assert_eq!(task.accounted_bytes(), 0);
}
#[test]
fn sealed_lane_shadows_the_outer_binding_and_records_coverage_failure() {
    let manager = manager();
    let outer = manager.create_service_observation();
    let sealed = manager.create_service_observation();
    sealed.stop_producing().unwrap();
    let a = AttributingAllocator::new(System);
    outer.run(|| {
        sealed.run(|| {
            let p = allocate(&a);
            assert_eq!(
                global_store()
                    .resolve(source(p))
                    .unwrap()
                    .responsibility_class(),
                novarocks_memory::lane::ResponsibilityClass::Unattributed
            );
            release(&a, p);
        });
        let p = allocate(&a);
        assert_eq!(source(p), reference(&outer));
        release(&a, p);
    });
    assert_eq!(binding::pending_bytes(), 0);
}
