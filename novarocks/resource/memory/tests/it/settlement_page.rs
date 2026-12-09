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

use novarocks_memory::attribution::AttributingAllocator;
use novarocks_memory::{
    DomainRequestProgress, DomainRequestStep, RecordVisitBudget, RequestOutcome, SettlementNext,
};
use std::alloc::{GlobalAlloc, Layout, System};
use std::ptr::NonNull;

use crate::{MIB, authority, work};

#[test]
fn one_memory_bounded_page_covers_more_than_sixty_four_work_sources() {
    let authority = authority(32 * MIB);
    let sources: Vec<_> = (0..80).map(|_| work(&authority, MIB)).collect();
    let original = work(&authority, 4 * MIB);
    let records = authority.work_memory_sample().active_records;
    assert!(records > 64);
    let bound = authority.settlement_page(1).unwrap();
    assert!(bound > authority.maintenance_scan_bound().unwrap());
    let mut progress = DomainRequestProgress::default();
    let mut begin = RecordVisitBudget::new(novarocks_memory::MemoryAuthority::admission_visits());

    // The Work observation has never supplied an admission sample.
    assert!(matches!(
        authority.begin_domain_request_for_scope(&original, MIB, &mut progress, &mut begin),
        DomainRequestStep::Pending(_)
    ));
    assert!(begin.visited() <= novarocks_memory::MemoryAuthority::admission_visits());
    assert_eq!(authority.settlement_snapshot().step.pages, 0);

    sources[0]
        .run_work_scope(|| {
            for _ in 0..5 {
                sources[0].run_work_scope(|| {}).unwrap();
            }
            let mut budget = RecordVisitBudget::new(bound);
            let DomainRequestStep::Granted(domain) = authority.advance_domain_request_for_scope(
                &original,
                MIB,
                &mut progress,
                &mut budget,
            ) else {
                panic!("one page can decide conservative admission with a live sibling");
            };
            assert_eq!(domain.snapshot().authorized, MIB);
            let snapshot = authority.settlement_snapshot();
            assert_eq!(snapshot.step.pages, 1);
            assert_eq!(snapshot.step.record_visits, records);
            assert!(snapshot.step.elapsed_nanos > 0);
            assert_eq!(snapshot.step.activity_changes, 0);
            assert_eq!(snapshot.legacy.pages, 0);
            assert!(budget.visited() < bound);
            domain.stop_producing().unwrap();
        })
        .unwrap();
}

#[test]
fn legacy_settlement_reports_only_calls_that_advance_the_original_sweep_or_scan() {
    let authority = authority(32 * MIB);
    let original = work(&authority, 16 * MIB);
    let before = authority.settlement_snapshot();
    let bound = authority.settlement_page(1).unwrap();

    original
        .run_work_scope_with_boundaries(|scope| {
            let start = scope.boundary();
            assert_eq!(start.settlement_pages, 0);
            let RequestOutcome::Granted(first) =
                authority.request_domain_for_scope(&original, 512, bound)
            else {
                panic!("one legacy page can fund the original request");
            };
            assert_eq!(scope.boundary().settlement_pages, 1);

            let RequestOutcome::Granted(second) =
                authority.request_domain_for_scope(&original, 512, bound)
            else {
                panic!("the existing conservative sample can fund a second request");
            };
            assert_eq!(scope.boundary().settlement_pages, 0);
            let after = authority.settlement_snapshot();
            assert_eq!(after.legacy.pages, before.legacy.pages + 1);
            assert!(after.legacy.elapsed_nanos > before.legacy.elapsed_nanos);
            assert!(after.legacy.record_visits - before.legacy.record_visits <= bound as u64);
            assert_eq!(after.legacy.activity_changes, 0);
            assert_eq!(after.step, before.step);
            (first, second)
        })
        .unwrap();

    let before_supervision = authority.settlement_snapshot();
    authority.maintain(bound);
    assert_eq!(authority.settlement_snapshot(), before_supervision);
    let explicit = authority.maintain_for_settlement(bound);
    assert!(explicit.complete);
    let after_explicit = authority.settlement_snapshot();
    assert_eq!(
        after_explicit.legacy.pages,
        before_supervision.legacy.pages + 1
    );
    assert!(
        after_explicit.legacy.record_visits - before_supervision.legacy.record_visits
            <= bound as u64
    );
    assert_eq!(after_explicit.step, before_supervision.step);
    original
        .run_work_scope_with_boundaries(|scope| {
            assert_eq!(scope.boundary().settlement_pages, 0);
        })
        .unwrap();
}

#[test]
fn one_request_counts_a_stale_activity_epoch_once_per_page_and_keeps_its_result() {
    let authority = authority(40 * MIB);
    let sources: Vec<_> = (0..72).map(|_| work(&authority, MIB)).collect();
    let blocker = work(&authority, 24 * MIB);
    let original = work(&authority, 16 * MIB);
    let root = authority.root().committed_bytes();
    authority
        .take_capacity_writer()
        .unwrap()
        .set_capacity(root + 24 * MIB)
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((20 * MIB) as usize, 8).unwrap();
    let raw = blocker
        .run_work_scope(|| NonNull::new(unsafe { allocator.alloc(layout) }).unwrap())
        .unwrap();
    let source_count = usize::try_from(authority.work_memory_sample().active_records).unwrap();
    let bound = authority.settlement_page(1).unwrap();
    let request_bytes = 8 * MIB;
    let mut progress = DomainRequestProgress::default();
    blocker
        .run_work_scope(|| {
            // Budget only the request account, root, and the complete Work scan.
            let mut first_budget = RecordVisitBudget::new(source_count + 2);
            let first = authority.advance_domain_request_for_scope(
                &original,
                request_bytes,
                &mut progress,
                &mut first_budget,
            );
            assert!(matches!(first, DomainRequestStep::Pending(_)));
            let before = authority.settlement_snapshot().step;
            assert_eq!(before.activity_changes, 0);
            assert_eq!(before.record_visits, source_count as u64);

            // A nested invocation of the original binding leaves its sample valid.
            blocker.run_work_scope(|| {}).unwrap();
            // Another Work is ordinary activity even on this same stack.
            sources[0].run_work_scope(|| {}).unwrap();
            let mut small = RecordVisitBudget::new(3);
            let pending = authority.advance_domain_request_for_scope(
                &original,
                request_bytes,
                &mut progress,
                &mut small,
            );
            assert!(matches!(pending, DomainRequestStep::Pending(_)));
            let after = authority.settlement_snapshot().step;
            assert_eq!(after.pages, before.pages + 1);
            assert_eq!(after.record_visits, before.record_visits + 1);
            assert_eq!(after.activity_changes, before.activity_changes + 1);
        })
        .unwrap();

    let result = (0..4)
        .find_map(|_| {
            match authority.advance_domain_request_for_scope(
                &original,
                request_bytes,
                &mut progress,
                &mut RecordVisitBudget::new(bound),
            ) {
                DomainRequestStep::SharedShortage(receipt) => Some(receipt),
                DomainRequestStep::Pending(_) => None,
                unexpected => {
                    panic!("the original shortage must survive resumption: {unexpected:?}")
                }
            }
        })
        .expect("idle Work permits a final original decision");
    assert_eq!(result.refusal.request_account, original.id());
    unsafe { allocator.dealloc(raw.as_ptr(), layout) };
}

#[test]
fn a_grant_invalidates_another_requests_prior_coverage_without_changing_its_decision() {
    let authority = authority(40 * MIB);
    let workers: Vec<_> = (0..12).map(|_| work(&authority, MIB)).collect();
    let borrower = work(&authority, 8 * MIB);
    let original = work(&authority, 8 * MIB);
    let blocker = work(&authority, 8 * MIB);
    let root = authority.root().committed_bytes();
    authority
        .take_capacity_writer()
        .unwrap()
        .set_capacity(root + 4 * MIB)
        .unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((2 * MIB) as usize, 8).unwrap();
    let physical = blocker
        .run_work_scope(|| NonNull::new(unsafe { allocator.alloc(layout) }).unwrap())
        .unwrap();
    let source_count = usize::try_from(authority.work_memory_sample().active_records).unwrap();
    let mut large = DomainRequestProgress::default();
    let mut small = DomainRequestProgress::default();
    let pending_bytes = 3 * MIB;
    let bound = authority.settlement_page(2).unwrap();
    let funding = blocker
        .run_work_scope(|| {
            let DomainRequestStep::Pending(prior) = authority.advance_domain_request_for_scope(
                &original,
                pending_bytes,
                &mut large,
                &mut RecordVisitBudget::new(bound),
            ) else {
                panic!("a real shortage with active Work must preserve its continuation");
            };
            assert!(matches!(prior.next, SettlementNext::Activity { .. }));

            // Use the test's one shared budget, intentionally smaller than the
            // production page, to retain the second request after starting its rescan.
            let mut shared = RecordVisitBudget::new(source_count + 5);
            let DomainRequestStep::Granted(grant) =
                authority.advance_domain_request_for_scope(&borrower, MIB, &mut small, &mut shared)
            else {
                panic!("the smaller request fits without exact Work quiescence");
            };
            let DomainRequestStep::Pending(restarted) = authority.advance_domain_request_for_scope(
                &original,
                pending_bytes,
                &mut large,
                &mut shared,
            ) else {
                panic!("publication by another request cannot validate old coverage");
            };
            assert_eq!(restarted.next, SettlementNext::Scan);
            assert!(restarted.coverage.membership_revision > prior.coverage.membership_revision);
            grant
        })
        .unwrap();
    drop(workers);
    let result = (0..4)
        .find_map(|_| {
            match authority.advance_domain_request_for_scope(
                &original,
                pending_bytes,
                &mut large,
                &mut RecordVisitBudget::new(bound),
            ) {
                DomainRequestStep::SharedShortage(receipt) => Some(receipt),
                DomainRequestStep::Pending(_) => None,
                unexpected => {
                    panic!("membership changes cannot replace the original request: {unexpected:?}")
                }
            }
        })
        .expect("the following page resumes to the original shortage");
    assert_eq!(result.refusal.request_account, original.id());
    assert_eq!(funding.snapshot().authorized, MIB);
    funding.stop_producing().unwrap();
    unsafe { allocator.dealloc(physical.as_ptr(), layout) };
}
