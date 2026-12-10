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
fn ordinary_and_funded_release_return_exact_original_commitments() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 20_000);
    let sibling = governed(&authority, 20_000);
    let initial = work.work_committed_bytes();
    let sibling_initial = sibling.work_committed_bytes();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(1_024, 8).unwrap();
    let ordinary = work
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!ordinary.is_null());
    assert!(work.work_committed_bytes() > initial);
    unsafe { allocator.dealloc(ordinary, layout) };
    assert_eq!(work.work_committed_bytes(), initial);

    let domain = work.create_domain(1_024).unwrap();
    let granted = work.work_committed_bytes().unwrap();
    let mut scope = domain.activate(1_024).unwrap();
    let funded = scope.record_allocation(1_024);
    assert_eq!(scope.finish().accepted_live, 1_024);
    common::free(funded, 1_024);
    assert_eq!(work.work_committed_bytes(), Some(granted));
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(work.work_committed_bytes(), Some(granted - 1_024));
    assert_eq!(sibling.work_committed_bytes(), sibling_initial);
}

#[test]
fn funded_continuation_keeps_idle_rights_across_a_real_maintenance_request() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 20_000);
    let domain = work.create_domain(2_048).unwrap();
    let initial = work.work_committed_bytes();

    let mut first = domain.activate(1_024).unwrap();
    let wire = first.record_allocation(1_024);
    authority.reclaim_idle_funding();
    assert!(first.finish_retaining_unused().next_step.is_ok());
    // An existing drain request and an idle sweep cannot withdraw the paid
    // second phase between synchronous writers.
    assert_eq!(domain.trim_idle_to(0), 0);
    assert_eq!(work.work_committed_bytes(), initial);

    let mut second = domain.activate(1_024).unwrap();
    let decoded = second.record_allocation(1_024);
    let finish = second.finish();
    assert_eq!((finish.accepted_live, finish.debt), (2_048, 0));
    domain.stop_producing().unwrap();
    let before_release = work.work_committed_bytes().unwrap();
    common::free(wire, 1_024);
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(work.work_committed_bytes(), Some(before_release - 1_024));
    common::free(decoded, 1_024);
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(work.work_committed_bytes(), Some(before_release - 2_048));
}

#[test]
fn ordinary_resize_refunds_the_old_work_and_rejects_the_foreign_publisher() {
    for retire in [false, true] {
        let authority = common::authority(160 * MIB);
        let original = governed(&authority, 100 * MIB);
        let foreign = governed(&authority, 100 * MIB);
        let releaser = governed(&authority, 100 * MIB);
        let allocator = AttributingAllocator::new(System);
        let before = Layout::from_size_align(600, 8).unwrap();
        let after = Layout::from_size_align(680, 8).unwrap();
        let backing = original
            .run_work_scope(|| unsafe { allocator.alloc_zeroed(before) })
            .unwrap();
        assert!(!backing.is_null());
        if retire {
            original.retire_after_owner_exit().unwrap();
        }
        assert_eq!(original.work_committed_bytes(), Some(608));
        let backing = foreign
            .run_work_scope(|| unsafe { allocator.realloc(backing, before, after.size()) })
            .unwrap();
        assert!(!backing.is_null());
        assert_eq!(unsafe { *backing }, 0);
        assert_eq!(original.work_committed_bytes(), Some(688));
        assert_eq!(foreign.work_committed_bytes(), Some(0));
        assert!(matches!(
            foreign.check_work_publication(),
            Err(CapacityError::Invalid { .. })
        ));
        if !retire {
            original.check_work_publication().unwrap();
        }
        releaser
            .run_work_scope(|| unsafe { allocator.dealloc(backing, after) })
            .unwrap();
        releaser.check_work_publication().unwrap();
        assert_eq!(original.work_committed_bytes(), Some(0));
        assert_eq!(releaser.work_committed_bytes(), Some(0));
    }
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
    domain.activate(1_024).unwrap().finish();

    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(512, 8).unwrap();
    let backing = work
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!backing.is_null());
    work.check_work_publication().unwrap();
    assert_eq!(work.work_committed_bytes(), Some(work_commitment + 520));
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
    let mut scope = domain.activate(2_048).unwrap();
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
    let backing = work.run_work_scope(|| unsafe { a.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    work.check_work_publication().unwrap();

    work.run_work_scope(|| {
        assert!(matches!(
            work.retire_after_owner_exit(),
            Err(TeardownError::ActiveScope)
        ));
    })
    .unwrap();
    assert!(matches!(
        work.run_work_scope(|| ()),
        Err(WorkPublicationError::Capacity(CapacityError::Closed { .. }))
    ));
    work.retire_after_owner_exit().unwrap();
    assert_eq!(work.work_committed_bytes(), Some(608));
    unsafe { a.dealloc(backing, layout) };
    assert_eq!(work.work_committed_bytes(), Some(0));
}

#[test]
fn nested_work_and_explicit_funding_keep_their_original_sources() {
    use novarocks_memory::attribution::binding;
    use novarocks_memory::lane::{RecordRegion, RecordStorePin, ResponsibilityClass, global_store};

    let authority = common::authority(16 << 20);
    let work = governed(&authority, MIB);
    let explicit = RecordStorePin::global()
        .acquire(1, ResponsibilityClass::Query, RecordRegion::Funding)
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let first = Layout::from_size_align(600, 8).unwrap();
    let second = Layout::from_size_align(700, 8).unwrap();
    let prepaid = Layout::from_size_align(900, 8).unwrap();
    let (x, y, z) = work
        .run_work_scope(|| {
            let x = unsafe { allocator.alloc(first) };
            let y = work
                .run_work_scope(|| unsafe { allocator.alloc(second) })
                .unwrap();
            let old = unsafe { binding::install_explicit(explicit.reference()) };
            let z = unsafe { allocator.alloc(prepaid) };
            unsafe { binding::restore_explicit(old) };
            (x, y, z)
        })
        .unwrap();
    assert!(!x.is_null() && !y.is_null() && !z.is_null());
    assert_eq!(work.work_committed_bytes(), Some(1316));
    assert_eq!(
        global_store()
            .snapshot_ref(explicit.reference())
            .unwrap()
            .tagged_bytes,
        908
    );
    work.check_work_publication().unwrap();
    unsafe {
        allocator.dealloc(x, first);
        allocator.dealloc(y, second);
        allocator.dealloc(z, prepaid);
    }
    assert_eq!(work.work_committed_bytes(), Some(0));
}

#[test]
fn service_backing_survives_the_creator_without_debiting_the_borrower() {
    let authority = common::authority(16 << 20);
    let service = authority.root().create_lane_shards();
    let first = governed(&authority, MIB);
    let second = governed(&authority, MIB);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(1024, 8).unwrap();
    let borrowed = first
        .run_work_scope(|| service.run_service(|| unsafe { allocator.alloc_zeroed(layout) }))
        .unwrap();
    assert!(!borrowed.is_null());
    first.check_work_publication().unwrap();
    first.retire_after_owner_exit().unwrap();
    assert_eq!(first.work_committed_bytes(), Some(0));
    second
        .run_work_scope(|| {
            assert_eq!(unsafe { borrowed.read() }, 0);
            assert_eq!(second.work_committed_bytes(), Some(0));
        })
        .unwrap();
    assert_eq!(service.snapshot().tagged_bytes, 1032);
    unsafe { allocator.dealloc(borrowed, layout) };
    assert_eq!(service.snapshot().tagged_bytes, 0);
    assert_eq!(second.work_committed_bytes(), Some(0));
}

#[test]
fn already_started_cleanup_is_attributed_without_reopening_production() {
    const KIB: u64 = 1024;
    let authority = common::authority(16 * MIB);
    let work = governed(&authority, MIB);
    let cleanup = work.work_cleanup_binding().unwrap();
    let allocator = AttributingAllocator::new(System);
    let normal = Layout::from_size_align((MIB - 7) as usize, 8).unwrap();
    let cleanup_layout = Layout::from_size_align((4 * KIB - 8) as usize, 8).unwrap();
    let original = work
        .run_work_scope(|| unsafe { allocator.alloc(normal) })
        .unwrap();
    assert!(!original.is_null());
    let failure = work.check_work_publication().unwrap_err();
    std::thread::scope(|scope| {
        scope
            .spawn(|| {
                cleanup
                    .run(|| {
                        let latest = unsafe { allocator.alloc(cleanup_layout) };
                        assert!(!latest.is_null());
                        assert_eq!(work.work_committed_bytes(), Some(MIB + 1 + 4 * KIB));
                        assert_eq!(work.work_peak_committed_bytes(), Some(MIB + 1 + 4 * KIB));
                        assert_eq!(work.check_work_publication(), Err(failure.clone()));
                        unsafe { allocator.dealloc(latest, cleanup_layout) };
                    })
                    .unwrap();
            })
            .join()
            .unwrap();
    });
    assert_eq!(work.work_terminal_failure(), Some(failure));
    unsafe { allocator.dealloc(original, normal) };
    work.retire_after_owner_exit().unwrap();
    assert_eq!(work.work_committed_bytes(), Some(0));
}
