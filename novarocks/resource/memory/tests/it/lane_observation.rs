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
use novarocks_memory::attribution::scope::{
    AmbientExitObservation, OwnerEntryObservation, OwnerStepObservation,
};
use novarocks_memory::attribution::{AttributingAllocator, binding};
use novarocks_memory::lane::{RecordRef, global_store};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ptr::NonNull;

use super::common::{manager, reference};
fn layout() -> Layout {
    Layout::from_size_align(600, 8).unwrap()
}
fn allocate(a: &AttributingAllocator<System>) -> NonNull<u8> {
    // SAFETY: the genuine test allocator receives a valid nonzero layout.
    NonNull::new(unsafe { a.alloc(layout()) }).unwrap()
}
fn origin(p: NonNull<u8>) -> RecordRef {
    // SAFETY: the wrapped allocator initialized the real 8-byte token tail.
    unsafe { RecordRef::read(p.as_ptr().add(600)) }
}
fn release(a: &AttributingAllocator<System>, p: NonNull<u8>) {
    // SAFETY: one real block returned by this allocator with this exact layout.
    unsafe { a.dealloc(p.as_ptr(), layout()) }
}

#[test]
fn observed_ready_service_has_one_real_tagged_fact_and_preserves_return() {
    let account = manager();
    let domain = account.create_service_observation();
    let allocator = AttributingAllocator::new(System);
    let mut facts = OwnerStepObservation::default();
    let (block, value) = domain.run_observed(&mut facts, || {
        let block = allocate(&allocator);
        assert_eq!(origin(block), reference(&domain));
        (block, 41)
    });
    assert_eq!(value, 41);
    assert_eq!(facts.entry(), OwnerEntryObservation::Bound);
    assert_eq!(facts.exit(), AmbientExitObservation::Restored);
    assert_eq!(binding::pending_bytes(), 0);
    let lane = global_store().snapshot_ref(reference(&domain)).unwrap();
    assert_eq!((lane.tagged_bytes, lane.outstanding), (608, 1));
    release(&allocator, block);
    assert_eq!(domain.snapshot().tagged_bytes, 0);
    domain.stop_producing().unwrap();
}

#[test]
fn observed_sealed_entry_shadows_the_outer_origin() {
    let account = manager();
    let outer = account.create_service_observation();
    let sealed = account.create_service_observation();
    sealed.stop_producing().unwrap();
    let allocator = AttributingAllocator::new(System);
    let mut facts = OwnerStepObservation::default();
    let calls = Cell::new(0);
    let value = outer.run(|| {
        sealed.run_observed(&mut facts, || {
            calls.set(calls.get() + 1);
            let block = allocate(&allocator);
            assert_eq!(
                global_store()
                    .resolve(origin(block))
                    .unwrap()
                    .responsibility_class(),
                novarocks_memory::lane::ResponsibilityClass::Unattributed
            );
            release(&allocator, block);
            73
        })
    });
    assert_eq!(value, 73);
    assert_eq!(calls.get(), 1);
    assert_eq!(facts.entry(), OwnerEntryObservation::SealedShadow);
    assert_eq!(facts.exit(), AmbientExitObservation::Restored);
    assert_eq!(binding::pending_bytes(), 0);
}

#[test]
fn observed_body_panic_retains_facts_and_restores_actual_outer_origin() {
    let account = manager();
    let outer = account.create_service_observation();
    let inner = account.create_service_observation();
    let allocator = AttributingAllocator::new(System);
    let mut facts = novarocks_memory::attribution::scope::OwnerStepObservation::default();
    outer.run(|| {
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            inner.run_observed(&mut facts, || {
                let block = allocate(&allocator);
                assert_eq!(origin(block), inner.explicit_owner().reference().unwrap());
                release(&allocator, block);
                panic!("original synchronous body panic");
            });
        }));
        let payload = panic.expect_err("the original panic must propagate");
        assert_eq!(
            payload.downcast_ref::<&str>(),
            Some(&"original synchronous body panic")
        );
        assert_eq!(
            facts.entry(),
            novarocks_memory::attribution::scope::OwnerEntryObservation::Bound
        );
        assert_eq!(facts.exit(), AmbientExitObservation::Restored);
        let block = allocate(&allocator);
        assert_eq!(origin(block), outer.explicit_owner().reference().unwrap());
        release(&allocator, block);
    });
    assert_eq!(binding::pending_bytes(), 0);
    inner.stop_producing().unwrap();
}

#[test]
fn observed_reuse_resets_prior_unbound_fact_without_process_sampling() {
    let account = manager();
    let sealed = account.create_service_observation();
    let ready = account.create_service_observation();
    sealed.stop_producing().unwrap();
    let mut facts = OwnerStepObservation::default();
    sealed.run_observed(&mut facts, || ());
    let first = facts;
    ready.run_observed(&mut facts, || ());
    assert_eq!(first.entry(), OwnerEntryObservation::SealedShadow);
    assert_eq!(first.exit(), AmbientExitObservation::Restored);
    assert_eq!(facts.entry(), OwnerEntryObservation::Bound);
    assert_eq!(facts.exit(), AmbientExitObservation::Restored);
}
