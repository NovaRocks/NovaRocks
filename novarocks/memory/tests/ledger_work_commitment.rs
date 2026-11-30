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
mod common;
use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::*;
use std::alloc::{GlobalAlloc, Layout, System};
use std::num::NonZeroU64;
use std::sync::Barrier;

const MIB: u64 = 1024 * 1024;

fn governed(authority: &MemoryAuthority, cap: u64) -> Account {
    authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(cap).unwrap())
        .unwrap()
}

#[test]
fn growing_external_backing_uses_shared_funding_and_the_same_work_limit() {
    let authority = common::authority(16 * MIB);
    let work = governed(&authority, 4 * MIB);
    let domain = work.create_domain(0).unwrap();
    let mut bound = domain.external_bound(0).unwrap();
    let initial = work.work_committed_bytes().unwrap();
    bound.grow_by(MIB).unwrap();
    assert_eq!(domain.snapshot().external, MIB);
    assert_eq!(work.work_committed_bytes(), Some(initial + MIB));
    assert_eq!(domain.trim_idle_to(0), 0);
    assert!(matches!(
        bound.grow_by(4 * MIB),
        Err(CapacityError::QueryLimit(_))
    ));
    assert_eq!(bound.remaining_bytes(), MIB);
    assert_eq!(domain.snapshot().external, MIB);
    bound.shrink_to(0);
    assert_eq!(domain.trim_idle_to(0), MIB);
    assert_eq!(work.work_committed_bytes(), Some(initial));
}

#[test]
fn sibling_publications_use_the_same_checked_commitment_and_retain_first_stop() {
    let authority = common::authority(160 * MIB);
    let work = governed(&authority, 100 * MIB);
    work.prefund(94 * MIB).unwrap();
    let a = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((6 * MIB - 8) as usize, 8).unwrap();
    let barrier = Barrier::new(2);
    let release_barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let submit = || {
            let mut group = work.prepare_delivery_group().unwrap();
            let backing = group.scope(|| unsafe { a.alloc(layout) }).unwrap();
            assert!(!backing.is_null());
            let prepared = PreparedPublication::new([group.seal()]);
            barrier.wait();
            let result = work.publish_delivery(prepared);
            release_barrier.wait();
            unsafe { a.dealloc(backing, layout) };
            result
        };
        let first = scope.spawn(submit);
        let second = scope.spawn(submit);
        let results = [first.join().unwrap(), second.join().unwrap()];
        assert_eq!(results.iter().filter(|entry| entry.is_ok()).count(), 1);
        assert!(
            results
                .iter()
                .any(|entry| matches!(entry, Ok(checked) if *checked == 100 * MIB))
        );
        let first_error = work.work_terminal_failure().unwrap();
        let CapacityError::QueryLimit(refusal) = &first_error else {
            panic!("{first_error:?}")
        };
        assert_eq!((refusal.committed, refusal.limit), (106 * MIB, 100 * MIB));
        assert_eq!(work.work_committed_bytes(), Some(94 * MIB));
        assert_eq!(work.prefund(1), Err(first_error));
    });
    assert_eq!(a.snapshot().live_bytes, 0);
}

#[test]
fn ordinary_commitment_does_not_consume_shared_funding_and_prefund_refusal_is_local() {
    let authority = common::authority(100 * MIB);
    let first = governed(&authority, 100 * MIB);
    let second = governed(&authority, 100 * MIB);
    first.prefund(50 * MIB).unwrap();
    let a = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((40 * MIB - 8) as usize, 8).unwrap();
    let mut group = first.prepare_delivery_group().unwrap();
    let backing = group.scope(|| unsafe { a.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    assert_eq!(
        first
            .publish_delivery(PreparedPublication::new([group.seal()]))
            .unwrap(),
        90 * MIB
    );
    assert_eq!(first.committed_bytes(), 50 * MIB);
    let rejected = first.prefund(20 * MIB).unwrap_err();
    assert!(matches!(rejected, CapacityError::QueryLimit(refusal)
        if refusal.committed == 110 * MIB && refusal.requested == 20 * MIB));
    assert_eq!(first.work_terminal_failure(), None);
    second.prefund(20 * MIB).unwrap();
    assert_eq!(second.work_committed_bytes(), Some(20 * MIB));
    unsafe { a.dealloc(backing, layout) };
    assert_eq!(first.work_committed_bytes(), Some(50 * MIB));
}

#[test]
fn shared_pressure_refuses_new_funding_but_preserves_work_publication() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 4_096);
    let domain = work.create_domain(1_024).unwrap();
    let root = authority.root();
    let shared_commitment = root.committed_bytes();
    let work_commitment = work.work_committed_bytes().unwrap();

    let mut capacity = authority.take_capacity_writer().unwrap();
    capacity.set_capacity(0).unwrap();
    assert!(authority.snapshot().root.growth_frozen);
    assert!(matches!(
        work.create_domain(512),
        Err(CapacityError::ShortageCandidate(refusal))
            if refusal.constraint_account == root.id()
                && refusal.constraint_kind == ConstraintKind::GrowthFrozen
    ));
    assert_eq!(work.work_terminal_failure(), None);
    domain.activate(1_024, 0).unwrap().finish();

    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let mut group = work.prepare_delivery_group().unwrap();
    let backing = group.scope(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    let prepared = group.seal();
    let live = prepared.live_bytes();
    assert!(live > 0);
    assert_eq!(
        work.publish_delivery(PreparedPublication::new([prepared])),
        Ok(work_commitment + live)
    );
    assert_eq!(root.committed_bytes(), shared_commitment);

    unsafe { allocator.dealloc(backing, layout) };
    assert_eq!(work.work_committed_bytes(), Some(work_commitment));
}

#[test]
fn actual_funded_overrun_is_retained_and_release_does_not_reopen_the_work() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 2_048 + OWNER_METADATA_BYTES);
    work.prefund(2_048 + OWNER_METADATA_BYTES).unwrap();
    let domain = work.create_domain(2_048).unwrap();
    assert_eq!(
        work.work_committed_bytes(),
        Some(2_048 + OWNER_METADATA_BYTES)
    );
    let mut scope = domain.activate(2_048, 0).unwrap();
    let backing = scope.record_allocation(3_072);
    let receipt = scope.finish();
    assert_eq!(receipt.accepted_live, 3_072);
    assert_eq!(receipt.debt, 1_024);
    let first = receipt.next_step.unwrap_err();
    assert!(matches!(&first, CapacityError::QueryLimit(refusal)
        if refusal.committed == 3_072 + OWNER_METADATA_BYTES));
    assert_eq!(
        work.work_committed_bytes(),
        Some(3_072 + OWNER_METADATA_BYTES)
    );
    common::free(backing, 3_072);
    assert_eq!(domain.settle().next_step, Err(first.clone()));
    assert_eq!(
        work.work_committed_bytes(),
        Some(2_048 + OWNER_METADATA_BYTES)
    );
    assert_eq!(work.work_terminal_failure(), Some(first));
}

#[test]
fn retirement_fences_original_scopes_and_releases_an_already_published_backing() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 20_000);
    let a = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600, 8).unwrap();
    let mut group = work.prepare_delivery_group().unwrap();
    let backing = group.scope(|| unsafe { a.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    work.publish_delivery(PreparedPublication::new([group.seal()]))
        .unwrap();

    let mut open = work.prepare_delivery_group().unwrap();
    open.scope(|| {
        assert!(matches!(
            work.retire_after_owner_exit(),
            Err(TeardownError::ActiveScope)
        ));
    })
    .unwrap();
    assert!(matches!(
        open.scope(|| ()),
        Err(lane::DeliveryError::WorkStopped)
    ));
    drop(open);
    work.retire_after_owner_exit().unwrap();
    assert_eq!(work.work_committed_bytes(), Some(608));
    unsafe { a.dealloc(backing, layout) };
    assert_eq!(work.work_committed_bytes(), Some(0));
}

#[test]
fn prebacked_credit_checks_only_work_and_refunds_after_retirement() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 800);
    let original = authority.root().committed_bytes();
    let mut credit = work.reserve_already_funded(700).unwrap();
    assert_eq!(work.work_committed_bytes(), Some(700));
    let error = work.reserve_already_funded(101).unwrap_err();
    assert!(matches!(error, CapacityError::QueryLimit(e) if e.committed == 801));
    assert_eq!(authority.root().committed_bytes(), original);
    credit.shrink_to(500);
    assert_eq!(work.work_committed_bytes(), Some(500));
    work.retire_after_owner_exit().unwrap();
    assert_eq!(work.work_committed_bytes(), Some(500));
    drop(credit);
    assert_eq!(work.work_committed_bytes(), Some(0));
}
