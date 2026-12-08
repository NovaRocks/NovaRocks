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
            let backing = work.run_work_scope(|| unsafe { a.alloc(layout) }).unwrap();
            assert!(!backing.is_null());
            barrier.wait();
            let result = work.check_work_publication();
            release_barrier.wait();
            unsafe { a.dealloc(backing, layout) };
            result
        };
        let first = scope.spawn(submit);
        let second = scope.spawn(submit);
        let results = [first.join().unwrap(), second.join().unwrap()];
        let first_error = work.work_terminal_failure().unwrap();
        assert_eq!(
            results,
            [Err(first_error.clone()), Err(first_error.clone())]
        );
        let CapacityError::QueryLimit(refusal) = &first_error else {
            panic!("{first_error:?}")
        };
        assert_eq!((refusal.committed, refusal.limit), (106 * MIB, 100 * MIB));
        assert_eq!(refusal.required_growth, 0);
        assert_eq!(work.work_peak_committed_bytes(), Some(106 * MIB));
        assert_eq!(work.work_committed_bytes(), Some(94 * MIB));
        assert_eq!(work.prefund(1), Err(first_error));
    });
    assert_eq!(a.snapshot().live_bytes, 0);
}

#[test]
fn refund_before_the_first_check_leaves_an_equal_limit_publishable() {
    let authority = common::authority(160 * MIB);
    let work = governed(&authority, 100 * MIB);
    work.prefund(94 * MIB).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((6 * MIB - 8) as usize, 8).unwrap();
    let both_alive = Barrier::new(2);
    let refund_applied = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let backing = work
                .run_work_scope(|| unsafe { allocator.alloc(layout) })
                .unwrap();
            assert!(!backing.is_null());
            both_alive.wait();
            unsafe { allocator.dealloc(backing, layout) };
            refund_applied.wait();
        });
        let backing = work
            .run_work_scope(|| unsafe { allocator.alloc(layout) })
            .unwrap();
        assert!(!backing.is_null());
        both_alive.wait();
        refund_applied.wait();
        assert_eq!(work.work_committed_bytes(), Some(100 * MIB));
        work.check_work_publication().unwrap();
        unsafe { allocator.dealloc(backing, layout) };
    });
    assert_eq!(work.work_committed_bytes(), Some(94 * MIB));
}

#[test]
fn refund_revision_observes_ordinary_free_and_only_settled_funded_release() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 20_000);
    let sibling = governed(&authority, 20_000);
    let initial = work.work_refund_revision().unwrap();
    let sibling_initial = sibling.work_refund_revision().unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(1_024, 8).unwrap();
    let ordinary = work
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!ordinary.is_null());
    assert_eq!(work.work_refund_revision(), Some(initial));
    // The exact last ordinary allocation owner really exits before the
    // release generation is visible.
    unsafe { allocator.dealloc(ordinary, layout) };
    assert_eq!(work.work_refund_revision(), Some(initial + 1));

    let domain = work.create_domain(1_024).unwrap();
    let mut scope = domain.activate(1_024).unwrap();
    let funded = scope.record_allocation(1_024);
    assert_eq!(scope.finish().accepted_live, 1_024);
    assert_eq!(work.work_refund_revision(), Some(initial + 1));
    common::free(funded, 1_024);
    // The funded release only provides reusable Work capacity once the
    // original domain settles it, distinct from the allocator dropping it.
    assert_eq!(work.work_refund_revision(), Some(initial + 1));
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(work.work_refund_revision(), Some(initial + 2));
    assert_eq!(sibling.work_refund_revision(), Some(sibling_initial));
}

#[test]
fn funded_continuation_keeps_idle_rights_across_a_real_maintenance_request() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 20_000);
    let RequestOutcome::Granted(domain) = authority.request_domain_for_scope(&work, 2_048, 64)
    else {
        panic!("the original Work can fund both phases together");
    };
    let initial = work.work_committed_bytes();
    let revision = work.work_refund_revision();

    let mut first = domain.activate(1_024).unwrap();
    let wire = first.record_allocation(1_024);
    authority.request_maintenance(MaintenanceReason::ExplicitLocalReclaim);
    authority.maintain(authority.maintenance_scan_bound().unwrap());
    assert!(first.finish_retaining_unused().next_step.is_ok());
    // An existing drain request and an idle sweep cannot withdraw the paid
    // second phase between synchronous writers.
    assert_eq!(domain.trim_idle_to(0), 0);
    assert_eq!(work.work_committed_bytes(), initial);
    assert_eq!(work.work_refund_revision(), revision);

    let mut second = domain.activate(1_024).unwrap();
    let decoded = second.record_allocation(1_024);
    let finish = second.finish();
    assert_eq!((finish.accepted_live, finish.debt), (2_048, 0));
    domain.stop_producing().unwrap();
    common::free(wire, 1_024);
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(work.work_refund_revision(), revision.map(|r| r + 1));
    common::free(decoded, 1_024);
    assert_eq!(domain.trim_idle_to(0), 1_024);
    assert_eq!(work.work_refund_revision(), revision.map(|r| r + 2));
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
fn ordinary_commitment_does_not_consume_shared_funding_and_prefund_refusal_is_local() {
    let authority = common::authority(100 * MIB);
    let first = governed(&authority, 100 * MIB);
    let second = governed(&authority, 100 * MIB);
    first.prefund(50 * MIB).unwrap();
    let a = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((40 * MIB - 8) as usize, 8).unwrap();
    let backing = first.run_work_scope(|| unsafe { a.alloc(layout) }).unwrap();
    assert!(!backing.is_null());
    first.check_work_publication().unwrap();
    assert_eq!(first.work_committed_bytes(), Some(90 * MIB));
    assert_eq!(first.committed_bytes(), 50 * MIB);
    let peak = first.work_peak_committed_bytes();
    let rejected = first.prefund(20 * MIB).unwrap_err();
    assert!(matches!(rejected, CapacityError::QueryLimit(refusal)
        if refusal.committed == 110 * MIB
            && refusal.requested == 20 * MIB
            && refusal.required_growth == 20 * MIB));
    assert_eq!(first.work_terminal_failure(), None);
    assert_eq!(first.work_peak_committed_bytes(), peak);
    first.check_work_publication().unwrap();
    second.prefund(20 * MIB).unwrap();
    assert_eq!(second.work_committed_bytes(), Some(20 * MIB));
    unsafe { a.dealloc(backing, layout) };
    assert_eq!(first.work_committed_bytes(), Some(50 * MIB));
}

#[test]
fn optional_funding_distinguishes_prospective_work_refusal_from_held_first_cause() {
    let authority = common::authority(160 * MIB);
    let work = governed(&authority, 100 * MIB);
    let existing = work.create_domain(90 * MIB - OWNER_METADATA_BYTES).unwrap();
    let before = work.work_committed_bytes();
    let peak = work.work_peak_committed_bytes();
    let shared = authority.root().committed_bytes();

    for decision in [
        work.create_optional_domain(20 * MIB).unwrap_err(),
        existing.activate_optional(20 * MIB).unwrap_err(),
    ] {
        assert!(
            matches!(decision, FundingAdmissionError::Declined(CapacityError::QueryLimit(refusal))
            if refusal.requested == 20 * MIB)
        );
        assert_eq!(work.work_committed_bytes(), before);
        assert_eq!(work.work_peak_committed_bytes(), peak);
        assert_eq!(authority.root().committed_bytes(), shared);
        assert_eq!(work.work_terminal_failure(), None);
        assert!(!existing.snapshot().active);
    }
    work.check_work_publication().unwrap();

    let allocator = AttributingAllocator::new(System);
    let required = Layout::from_size_align((20 * MIB - 8) as usize, 8).unwrap();
    let pointer = work
        .run_work_scope(|| unsafe { allocator.alloc(required) })
        .unwrap();
    assert!(!pointer.is_null());
    let first = work.check_work_publication().unwrap_err();
    assert!(matches!(&first, CapacityError::QueryLimit(refusal)
        if refusal.requested == 0 && refusal.committed == 110 * MIB));
    unsafe { allocator.dealloc(pointer, required) };
    assert_eq!(work.work_committed_bytes(), before);
    for decision in [
        work.create_optional_domain(20 * MIB).unwrap_err(),
        existing.activate_optional(20 * MIB).unwrap_err(),
    ] {
        assert_eq!(decision, FundingAdmissionError::Failed(first.clone()));
    }
    assert_eq!(work.check_work_publication(), Err(first));
}

#[test]
fn optional_funding_shared_decline_leaves_existing_backing_publishable() {
    let authority = common::authority(100 * MIB);
    let work = governed(&authority, 100 * MIB);
    let sibling = governed(&authority, 100 * MIB);
    let existing = work.create_domain(1).unwrap();
    let shared_before = authority.root().committed_bytes();
    sibling.prefund(100 * MIB - shared_before).unwrap();
    let before = work.work_committed_bytes();
    let peak = work.work_peak_committed_bytes();
    assert!(matches!(
        existing.activate_optional(16),
        Err(FundingAdmissionError::Declined(
            CapacityError::ShortageCandidate(_)
        ))
    ));
    assert_eq!(work.work_committed_bytes(), before);
    assert_eq!(work.work_peak_committed_bytes(), peak);
    assert!(!existing.snapshot().active);
    work.check_work_publication().unwrap();
    assert_eq!(sibling.return_slack(16), 16);
    assert_eq!(
        existing.activate_optional(16).unwrap().finish().next_step,
        Ok(())
    );
}

#[test]
fn optional_funding_qualifies_against_shared_pressure_from_a_sibling_work() {
    let authority = common::authority(100 * MIB);
    let work = governed(&authority, 100 * MIB);
    let sibling = governed(&authority, 100 * MIB);
    let existing = work.create_domain(1).unwrap();
    let shared = authority.root().committed_bytes();
    sibling.prefund(80 * MIB - shared).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((20 * MIB - 8) as usize, 8).unwrap();
    let pointer = sibling
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!pointer.is_null());
    sibling.check_work_publication().unwrap();
    assert_eq!(authority.root().committed_bytes(), 80 * MIB);

    assert!(matches!(
        work.create_optional_domain(16),
        Err(FundingAdmissionError::Declined(
            CapacityError::ShortageCandidate(_)
        ))
    ));
    assert!(matches!(
        existing.activate_optional(16),
        Err(FundingAdmissionError::Declined(
            CapacityError::ShortageCandidate(_)
        ))
    ));
    work.check_work_publication().unwrap();
    unsafe { allocator.dealloc(pointer, layout) };
    assert_eq!(
        existing.activate_optional(16).unwrap().finish().next_step,
        Ok(())
    );
}

#[test]
fn sibling_unused_stock_bounds_prefund_refusal_and_guaranteed_success() {
    const KIB: u64 = 1024;
    const LIVE_PER_THREAD: u64 = 32 * KIB;
    const SIBLINGS: usize = 4;
    const H: u64 = 100 * MIB;
    const GUARANTEED: u64 = H - H / 16;
    for (live_commitment, growth, unused_per_thread, should_grant) in [
        (90 * MIB, 5 * MIB, 1536 * KIB, false),
        (GUARANTEED, 0, 1600 * KIB, true),
        (GUARANTEED - 512 * KIB, 512 * KIB, 1600 * KIB, true),
    ] {
        let authority = common::authority(160 * MIB);
        let work = authority
            .create_governed_work_with_slots(
                ExternalRef::NONE,
                NonZeroU64::new(H).unwrap(),
                SIBLINGS,
            )
            .unwrap();
        let original_funding = live_commitment - SIBLINGS as u64 * LIVE_PER_THREAD;
        work.prefund(original_funding).unwrap();
        let allocator = AttributingAllocator::new(System);
        // At H=100 MiB and N=4 each first refill holds 800 KiB. Transfer two
        // older blocks into each thread's stock, without transferring custody.
        let release = (unused_per_thread - (800 * KIB - LIVE_PER_THREAD)) / 2;
        let prior = Layout::from_size_align((release - 8) as usize, 8).unwrap();
        let live = Layout::from_size_align((LIVE_PER_THREAD - 8) as usize, 8).unwrap();
        let ready = Barrier::new(SIBLINGS + 1);
        let checked = Barrier::new(SIBLINGS + 1);
        std::thread::scope(|scope| {
            for _ in 0..SIBLINGS {
                scope.spawn(|| {
                    let older = work
                        .run_work_scope(|| {
                            [unsafe { allocator.alloc(prior) }, unsafe {
                                allocator.alloc(prior)
                            }]
                        })
                        .unwrap();
                    assert!(older.iter().all(|pointer| !pointer.is_null()));
                    work.run_work_scope(|| {
                        let backing = unsafe { allocator.alloc(live) };
                        assert!(!backing.is_null());
                        for original in older {
                            unsafe { allocator.dealloc(original, prior) };
                        }
                        ready.wait();
                        checked.wait();
                        unsafe { allocator.dealloc(backing, live) };
                    })
                    .unwrap();
                });
            }
            ready.wait();
            let expected = live_commitment + SIBLINGS as u64 * unused_per_thread;
            let before = work.work_committed_bytes();
            let publication = work.check_work_publication();
            let peak = work.work_peak_committed_bytes();
            let grant = work.prefund(growth);
            let after = work.work_committed_bytes();
            let after_peak = work.work_peak_committed_bytes();
            let funded = work.committed_bytes();
            let stopped = work.work_terminal_failure();
            checked.wait();

            assert_eq!(before, Some(expected));
            publication.unwrap();
            if should_grant {
                grant.unwrap();
                assert_eq!(after, Some(H));
            } else {
                let failure = grant.unwrap_err();
                assert!(matches!(failure, CapacityError::QueryLimit(refusal)
                    if refusal.committed == 101 * MIB
                        && refusal.limit == H
                        && refusal.required_growth == growth));
                assert_eq!(after, Some(96 * MIB));
                assert_eq!(after_peak, peak);
                assert_eq!(funded, original_funding);
                assert_eq!(stopped, None);
            }
        });
        let accepted_growth = if should_grant { growth } else { 0 };
        assert_eq!(
            work.work_committed_bytes(),
            Some(original_funding + accepted_growth)
        );
        assert_eq!(allocator.snapshot().live_bytes, 0);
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
fn prebacked_credit_checks_only_work_and_refunds_after_retirement() {
    let authority = common::authority(65_536);
    let work = governed(&authority, 800);
    let original = authority.root().committed_bytes();
    let mut credit = work.reserve_already_funded(700).unwrap();
    assert_eq!(work.work_committed_bytes(), Some(700));
    assert_eq!(work.work_independent_funding_bytes(), Some(700));
    let error = work.reserve_already_funded(101).unwrap_err();
    assert!(matches!(error, CapacityError::QueryLimit(e) if e.committed == 801));
    assert_eq!(authority.root().committed_bytes(), original);
    credit.shrink_to(500);
    assert_eq!(work.work_committed_bytes(), Some(500));
    assert_eq!(work.work_independent_funding_bytes(), Some(500));
    work.retire_after_owner_exit().unwrap();
    assert_eq!(work.work_committed_bytes(), Some(500));
    assert_eq!(work.work_independent_funding_bytes(), Some(500));
    drop(credit);
    assert_eq!(work.work_committed_bytes(), Some(0));
    assert_eq!(work.work_independent_funding_bytes(), Some(0));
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
    assert_eq!(authority.work_memory_sample().residual_records, 0);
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
fn proportional_reservations_allow_nine_small_sibling_allocations() {
    let authority = common::authority(16 * MIB);
    let work = authority
        .create_governed_work_with_slots(ExternalRef::NONE, NonZeroU64::new(8 * MIB).unwrap(), 16)
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(4096 - 8, 8).unwrap();
    let all_allocated = Barrier::new(10);
    let checked = Barrier::new(10);
    std::thread::scope(|scope| {
        for _ in 0..9 {
            scope.spawn(|| {
                work.run_work_scope(|| {
                    let pointer = unsafe { allocator.alloc(layout) };
                    assert!(!pointer.is_null());
                    all_allocated.wait();
                    checked.wait();
                    unsafe { allocator.dealloc(pointer, layout) };
                })
                .unwrap();
            });
        }
        all_allocated.wait();
        assert_eq!(work.work_committed_bytes(), Some(9 * 16 * 1024));
        work.check_work_publication().unwrap();
        checked.wait();
    });
    assert_eq!(work.work_committed_bytes(), Some(0));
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

fn query_work(
    authority: &MemoryAuthority,
    query: ExternalRef,
    work_limit: u64,
    node_limit: u64,
    request: Option<u64>,
) -> Account {
    authority
        .create_node_query_work(
            query,
            NonZeroU64::new(work_limit).unwrap(),
            NodeQueryMemoryLimit::new(node_limit, request),
        )
        .unwrap()
}

#[test]
fn optional_funding_distinguishes_node_query_decline_from_a_held_node_query_stop() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(9);
    let sibling = query_work(&authority, query, 2 * MIB, MIB, None);
    let _credit = sibling.reserve_already_funded(3 * MIB / 4).unwrap();
    let work = query_work(&authority, query, 2 * MIB, MIB, None);
    let existing = work.create_optional_domain(0).unwrap();
    existing.activate(0).unwrap().finish();
    let before = work.work_committed_bytes();
    let peak = work.work_peak_committed_bytes();
    let request = MIB / 2;

    for decision in [
        work.create_optional_domain(request).unwrap_err(),
        existing.activate_optional(request).unwrap_err(),
    ] {
        assert!(matches!(
            decision,
            FundingAdmissionError::Declined(CapacityError::NodeQueryLimit(refusal))
                if refusal.requested == request
        ));
        assert_eq!(work.work_committed_bytes(), before);
        assert_eq!(work.work_peak_committed_bytes(), peak);
        work.check_work_publication().unwrap();
    }

    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((request - 8) as usize, 8).unwrap();
    let Err(WorkPublicationError::Capacity(first @ CapacityError::NodeQueryLimit(_))) = work
        .run_work_scope(|| {
            // SAFETY: the valid backing is uniquely owned until its sole free.
            unsafe {
                let backing = allocator.alloc(layout);
                assert!(!backing.is_null());
                allocator.dealloc(backing, layout);
            }
        })
    else {
        panic!("actual ordinary backing must stop the original Work");
    };
    assert_eq!(work.work_committed_bytes(), before);
    assert_eq!(work.work_terminal_failure(), Some(first.clone()));
    for decision in [
        work.create_optional_domain(1).unwrap_err(),
        existing.activate_optional(1).unwrap_err(),
    ] {
        assert_eq!(decision, FundingAdmissionError::Failed(first.clone()));
    }
}

#[test]
fn prepaid_ordinary_allocation_refuses_before_calling_the_allocator_and_redeems_once() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(311);
    let limit = 64 * 1024;
    let original = query_work(&authority, query, 2 * MIB, limit, None);
    let replacement = query_work(&authority, query, 2 * MIB, limit, None);
    let retained = original.reserve_already_funded(40 * 1024).unwrap();
    let layout = Layout::from_size_align((limit - 8) as usize, 8).unwrap();
    let allocator = AttributingAllocator::new(System);
    let refused = replacement
        .run_work_scope(|| {
            replacement.run_prepaid_allocation(layout, || {
                panic!("underlying allocator must not run after a quota refusal");
            })
        })
        .unwrap();
    assert!(matches!(
        refused,
        Err(WorkPublicationError::Capacity(CapacityError::NodeQueryLimit(facts)))
            if facts.committed == 40 * 1024
                && facts.required_growth == limit
                && facts.limit == limit
    ));
    assert_eq!(replacement.work_committed_bytes(), Some(0));
    assert!(replacement.work_terminal_failure().is_none());
    drop(retained);

    replacement
        .run_work_scope(|| replacement.run_prepaid_allocation(layout, || false))
        .unwrap()
        .unwrap();
    assert_eq!(replacement.work_committed_bytes(), Some(0));
    assert!(matches!(
        replacement
            .run_work_scope(|| replacement.run_prepaid_allocation(layout, || true))
            .unwrap(),
        Err(WorkPublicationError::Capacity(
            CapacityError::Invalid { .. }
        ))
    ));
    assert_eq!(replacement.work_committed_bytes(), Some(0));

    let mut pointer = std::ptr::null_mut();
    replacement
        .run_work_scope(|| {
            replacement.run_prepaid_allocation(layout, || {
                pointer = unsafe { allocator.alloc(layout) };
                !pointer.is_null()
            })
        })
        .unwrap()
        .unwrap();
    assert!(!pointer.is_null());
    assert_eq!(replacement.work_committed_bytes(), Some(limit));
    replacement.check_work_publication().unwrap();
    assert_eq!(allocator.snapshot().live_bytes, limit);
    struct Transfer(*mut u8);
    // SAFETY: the unique allocation is moved to the releasing thread.
    unsafe impl Send for Transfer {}
    impl Transfer {
        fn release(self, allocator: &AttributingAllocator<System>, layout: Layout) {
            // SAFETY: this is the original pointer and exact allocator layout.
            unsafe { allocator.dealloc(self.0, layout) }
        }
    }
    std::thread::scope(|scope| {
        let backing = Transfer(pointer);
        let allocator = &allocator;
        scope
            .spawn(move || backing.release(allocator, layout))
            .join()
            .unwrap();
    });
    assert_eq!(replacement.work_committed_bytes(), Some(0));
}

#[test]
fn retired_work_backing_remains_in_the_original_query_until_the_last_release() {
    for (retained, replacement) in [(60 * MIB, 60 * MIB), (70 * MIB, 50 * MIB)] {
        for release_first in [false, true] {
            let authority = common::authority(400 * MIB);
            let query = ExternalRef::from_u128(1);
            let old = query_work(&authority, query, 200 * MIB, 100 * MIB, None);
            let credit = old.reserve_already_funded(retained).unwrap();
            old.retire_after_owner_exit().unwrap();
            drop(old);

            let next = query_work(&authority, query, 200 * MIB, 100 * MIB, None);
            let other = query_work(
                &authority,
                ExternalRef::from_u128(2),
                200 * MIB,
                100 * MIB,
                None,
            );
            let unrelated = other.reserve_already_funded(75 * MIB).unwrap();
            if !release_first {
                let refusal = next.prefund(replacement).unwrap_err();
                assert_eq!(
                    refusal,
                    CapacityError::NodeQueryLimit(NodeQueryRefusal {
                        query,
                        account: next.id(),
                        requested: replacement,
                        required_growth: replacement,
                        committed: retained,
                        limit: 100 * MIB,
                    }),
                );
                assert_eq!(next.work_committed_bytes(), Some(0));
            }
            std::thread::scope(|scope| scope.spawn(move || drop(credit)).join().unwrap());
            next.prefund(replacement).unwrap();
            let equal_limit = next
                .reserve_already_funded(100 * MIB - replacement)
                .unwrap();
            assert_eq!(next.work_committed_bytes(), Some(100 * MIB));
            assert_eq!(next.reserve_already_funded(0).unwrap().bytes(), 0);
            drop(equal_limit);
            assert_eq!(next.return_slack(replacement), replacement);
            drop(unrelated);
        }
    }
}

#[test]
fn ordinary_growth_latches_the_node_failure_even_if_the_backing_is_freed_in_the_same_scope() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(3);
    let old = query_work(&authority, query, MIB, 1000, None);
    let old_credit = old.reserve_already_funded(600).unwrap();
    let next = query_work(&authority, query, MIB, 1000, None);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600 - 8, 8).unwrap();
    let expected = CapacityError::NodeQueryLimit(NodeQueryRefusal {
        query,
        account: next.id(),
        requested: 600,
        required_growth: 600,
        committed: 600,
        limit: 1000,
    });
    assert_eq!(
        next.run_work_scope(|| {
            let backing = unsafe { allocator.alloc(layout) };
            assert!(!backing.is_null());
            unsafe { allocator.dealloc(backing, layout) };
        }),
        Err(WorkPublicationError::Capacity(expected.clone())),
    );
    assert_eq!(next.work_committed_bytes(), Some(0));
    drop(old_credit);
    assert_eq!(next.work_terminal_failure(), Some(expected.clone()));
    assert_eq!(next.check_work_publication(), Err(expected));
    let fresh = query_work(&authority, query, MIB, 1000, None);
    fresh.prefund(1000).unwrap();
}

#[test]
fn the_exact_optional_request_is_frozen_across_works_and_zero_allows_no_growth() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(4);
    let zero = query_work(&authority, query, MIB, 1000, Some(0));
    let replay = query_work(&authority, query, MIB, 1000, Some(0));
    let limit = zero.node_query_memory_limit().unwrap();
    assert_eq!(limit.effective_bytes(), 0);
    assert_eq!(limit.requested_bytes(), Some(0));
    zero.run_work_scope(|| ()).unwrap();
    assert_eq!(replay.reserve_already_funded(0).unwrap().bytes(), 0);
    assert!(matches!(
        replay.prefund(1),
        Err(CapacityError::NodeQueryLimit(facts))
            if facts.committed == 0 && facts.required_growth == 1 && facts.limit == 0
    ));
    assert!(matches!(
        authority.create_node_query_work(
            query,
            NonZeroU64::new(MIB).unwrap(),
            NodeQueryMemoryLimit::new(1000, None),
        ),
        Err(CapacityError::Invalid { .. })
    ));

    let explicit = query_work(&authority, ExternalRef::from_u128(5), MIB, 700, Some(800));
    assert_eq!(
        explicit
            .node_query_memory_limit()
            .unwrap()
            .effective_bytes(),
        700
    );
    assert!(matches!(
        authority.create_node_query_work(
            explicit.external_ref(),
            NonZeroU64::new(MIB).unwrap(),
            NodeQueryMemoryLimit::new(700, Some(900)),
        ),
        Err(CapacityError::Invalid { .. })
    ));
}

#[test]
fn a_failed_private_work_charge_does_not_debit_the_node_query() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(6);
    let constrained = query_work(&authority, query, 300, 1000, None);
    let unrestricted = query_work(&authority, query, MIB, 1000, None);
    assert!(matches!(
        constrained.reserve_already_funded(400),
        Err(CapacityError::QueryLimit(refusal)) if refusal.limit == 300
    ));
    assert_eq!(constrained.work_committed_bytes(), Some(0));
    unrestricted.prefund(1000).unwrap();
}

#[test]
fn funded_residual_refunds_physical_payload_without_waiting_for_domain_settlement() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(7);
    let old = query_work(&authority, query, MIB, 2000, None);
    let domain = old.create_domain(708).unwrap();
    let origin = domain.lane().explicit_owner();
    let allocator = AttributingAllocator::new(System);
    let large = Layout::from_size_align(700, 8).unwrap();
    let small = Layout::from_size_align(160, 8).unwrap();
    let backing = origin
        .allocate_with(large, || {
            let block = unsafe { allocator.alloc(large) };
            (!block.is_null()).then_some(block).ok_or(())
        })
        .unwrap();
    old.retire_after_owner_exit().unwrap();
    assert_eq!(old.work_committed_bytes(), Some(0));
    drop(old);

    let next = query_work(&authority, query, MIB, 2000, None);
    assert!(matches!(
        next.reserve_already_funded(1293),
        Err(CapacityError::NodeQueryLimit(facts)) if facts.committed == 708
    ));

    let backing = unsafe {
        origin.resize_with(large, small, || {
            let block = allocator.realloc(backing, large, small.size());
            (!block.is_null()).then_some(block).ok_or(())
        })
    }
    .unwrap();
    assert!(matches!(
        next.reserve_already_funded(1841),
        Err(CapacityError::NodeQueryLimit(facts)) if facts.committed == 160
    ));
    let remaining = next.reserve_already_funded(1840).unwrap();
    unsafe {
        origin.deallocate_with(small, || allocator.dealloc(backing, small));
    }
    let returned = next.reserve_already_funded(160).unwrap();
    assert_eq!(next.work_committed_bytes(), Some(2000));
    drop((remaining, returned, origin, domain));
}

#[test]
fn funded_and_ordinary_tls_reservations_share_one_node_query_ceiling() {
    let authority = common::authority(16 * MIB);
    let query = ExternalRef::from_u128(8);
    let first = query_work(&authority, query, 8 * MIB, 4 * MIB, None);
    let second = query_work(&authority, query, 8 * MIB, 4 * MIB, None);
    let first_credit = first.reserve_already_funded(4 * MIB - 256 * 1024).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600, 8).unwrap();
    second.run_work_scope(|| {
        let block = unsafe { allocator.alloc(layout) };
        assert!(!block.is_null());
        // A small tracked ordinary allocation claims one node reservation
        // slot. Reserved bytes compete even before physical redemption.
        let with_idle = second.work_committed_bytes().unwrap();
        assert!(with_idle > 608);
        let too_large = 256 * 1024 - with_idle + 1;
        assert!(matches!(first.reserve_already_funded(too_large),
            Err(CapacityError::NodeQueryLimit(facts)) if facts.committed == 4 * MIB - 256 * 1024 + with_idle));
        unsafe { allocator.dealloc(block, layout) };
    }).unwrap();
    assert_eq!(second.work_committed_bytes(), Some(0));
    assert_eq!(
        first.reserve_already_funded(256 * 1024).unwrap().bytes(),
        256 * 1024
    );
    drop(first_credit);
}
