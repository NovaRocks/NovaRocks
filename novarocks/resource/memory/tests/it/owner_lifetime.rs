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

#![expect(
    clippy::disallowed_methods,
    reason = "Integration tests own and join their threads; see ADR-0218."
)]
use super::common::*;
use novarocks_memory::{
    attribution::AttributingAllocator,
    lane::{RecordRef, global_store},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    ptr::NonNull,
};

struct Block(NonNull<u8>);
// SAFETY: unique block, used only by the receiving thread after handoff.
unsafe impl Send for Block {}
fn layout() -> Layout {
    Layout::from_size_align(600, 8).unwrap()
}
impl Block {
    fn new() -> Self {
        // SAFETY: the nonzero layout is valid for the test allocator.
        Self(NonNull::new(unsafe { AttributingAllocator::new(System).alloc(layout()) }).unwrap())
    }
    fn origin(&self) -> RecordRef {
        // SAFETY: the tagged block is alive and has an initialized tail.
        unsafe { RecordRef::read(self.0.as_ptr().add(layout().size())) }
    }
}
impl Drop for Block {
    fn drop(&mut self) {
        // SAFETY: release exactly once with the identical layout and allocator.
        unsafe { AttributingAllocator::new(System).dealloc(self.0.as_ptr(), layout()) }
    }
}
#[test]
fn origin_survives_origin_thread_and_execution_scope_exit() {
    let (first, last, observation, query) = std::thread::spawn(|| {
        let task = task();
        let query = task.query().clone();
        let scope = task.open_child("Operator").unwrap();
        let pair = scope.run(|| (Block::new(), Block::new())).unwrap();
        assert_eq!(pair.0.origin(), scope.record_ref());
        assert_eq!(pair.1.origin(), scope.record_ref());
        assert_eq!(task.accounted_bytes(), 1216);
        (pair.0, pair.1, scope.observe(), query)
    })
    .join()
    .unwrap();
    let record = first.origin();
    let store = global_store();
    assert_eq!(query.pool().residual_bytes(), 1216);
    assert_eq!(observation.peak_bytes(), 1216);
    drop(first);
    store.reclaim(usize::MAX);
    assert_eq!(store.snapshot_ref(record).unwrap().outstanding, 1);
    assert_eq!(query.pool().residual_bytes(), 608);
    std::thread::spawn(move || drop(last)).join().unwrap();
    assert_eq!(query.pool().residual_bytes(), 0);
    store.reclaim(usize::MAX);
    assert!(store.resolve(record).is_none());
    assert_eq!(observation.peak_bytes(), 1216);
}
#[test]
fn final_free_does_not_reclaim_record_while_a_service_handle_exists() {
    let manager = manager();
    let owner = manager.create_service_observation();
    let alias = owner.clone();
    let block = owner.run(Block::new);
    let r = block.origin();
    owner.stop_producing().unwrap();
    drop(owner);
    drop(block);
    global_store().reclaim(usize::MAX);
    assert_eq!(global_store().snapshot_ref(r).unwrap().outstanding, 0);
    assert!(manager.observation_metadata_bytes() > 0);
    drop(alias);
    global_store().reclaim(usize::MAX);
    assert!(global_store().resolve(r).is_none());
    assert_eq!(manager.observation_metadata_bytes(), 0);
}
#[test]
fn service_shutdown_preserves_the_origin_until_the_real_last_release() {
    let block = std::thread::spawn(|| manager().create_service_observation().run(Block::new))
        .join()
        .unwrap();
    let r = block.origin();
    global_store().reclaim(usize::MAX);
    assert_eq!(global_store().snapshot_ref(r).unwrap().tagged_bytes, 608);
    drop(block);
    global_store().reclaim(usize::MAX);
    assert!(global_store().resolve(r).is_none());
}
#[test]
fn zero_sized_explicit_allocation_keeps_no_block_or_charge() {
    let task = task();
    let owner = task.explicit_owner();
    let layout = Layout::from_size_align(0, 8).unwrap();
    let before = global_store().snapshot_ref(task.record_ref()).unwrap();
    owner.allocate_with(layout, || Ok::<_, ()>(())).unwrap();
    assert_eq!(
        global_store().snapshot_ref(task.record_ref()).unwrap(),
        before
    );
    // SAFETY: exact zero-sized request above, with no underlying block.
    unsafe { owner.deallocate_with(layout, || {}) };
    assert_eq!(
        global_store().snapshot_ref(task.record_ref()).unwrap(),
        before
    );
}
