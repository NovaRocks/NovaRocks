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

use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::mpsc,
    time::Duration,
};

use novarocks_memory::{
    Account, AccountKind, CapacityError, CoverageReceipt, DomainRequestProgress, DomainRequestStep,
    ExternalRef, LimitDimension, MemoryAuthority, RecordVisitBudget, SettlementNext,
    attribution::AttributingAllocator,
};

use crate::{MIB, authority, work};

fn observe(authority: &MemoryAuthority) -> CoverageReceipt {
    for _ in 0..16 {
        let coverage = authority.maintain(4096);
        if coverage.complete {
            return coverage;
        }
    }
    panic!("idle maintenance did not finish");
}

#[test]
fn only_positive_effective_balance_changes_advance_the_node_version() {
    let authority = authority(32 * MIB);
    let work = work(&authority, 32 * MIB);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((4 * MIB) as usize, 8).unwrap();

    let ordinary = work
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!ordinary.is_null());
    let independent = work.reserve_already_funded(2 * MIB).unwrap();
    let root = authority.root().committed_bytes();
    let mut writer = authority.take_capacity_writer().unwrap();
    writer.set_capacity(root + MIB).unwrap();
    observe(&authority);
    let initial = authority.availability_version();

    unsafe { allocator.dealloc(ordinary, layout) };
    observe(&authority);
    assert_eq!(
        authority.availability_version(),
        initial,
        "still no positive balance"
    );

    drop(independent);
    observe(&authority);
    let after_refund = authority.availability_version();
    assert!(after_refund > initial);

    let all_available = work.reserve_already_funded(MIB).unwrap();
    observe(&authority);
    assert_eq!(authority.availability_version(), after_refund);
    drop(all_available);
    observe(&authority);
    let after_recovery = authority.availability_version();
    assert!(
        after_recovery > after_refund,
        "recovery to the former balance is a new gain"
    );

    observe(&authority);
    assert_eq!(authority.root().return_slack(0), 0);
    assert_eq!(authority.availability_version(), after_recovery);
    assert_eq!(authority.root().committed_bytes(), root);
    writer.set_capacity(root + 2 * MIB).unwrap();
    assert_eq!(authority.availability_version(), after_recovery + 1);
}

#[test]
fn an_active_sibling_does_not_allow_a_capacity_broadcast_until_coverage_is_complete() {
    let authority = authority(32 * MIB);
    let blocker = work(&authority, 24 * MIB);
    let turn = work(&authority, 16 * MIB);
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((8 * MIB) as usize, 8).unwrap();
    let backing = blocker
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!backing.is_null());
    observe(&authority);
    let availability = authority.availability_version();
    let activity = authority.activity_version();
    std::thread::scope(|thread| {
        let (entered, entered_rx) = mpsc::sync_channel(0);
        let (leave, leave_rx) = mpsc::sync_channel(0);
        let worker = thread.spawn(|| {
            blocker
                .run_work_scope(move || {
                    entered.send(()).unwrap();
                    leave_rx.recv().unwrap();
                })
                .unwrap();
        });
        entered_rx.recv().unwrap();
        unsafe { allocator.dealloc(backing, layout) };
        turn.run_work_scope(|| {}).unwrap();
        assert_eq!(authority.activity_version(), activity);
        assert!(!authority.maintain(4096).complete);
        assert_eq!(authority.availability_version(), availability);
        leave.send(()).unwrap();
        worker.join().unwrap();
    });
    assert_eq!(authority.activity_version(), activity + 1);
    observe(&authority);
    assert!(authority.availability_version() > availability);
}

fn request(
    authority: &MemoryAuthority,
    account: &Account,
    bytes: u64,
    progress: &mut DomainRequestProgress,
    budget: &mut RecordVisitBudget,
) -> DomainRequestStep {
    authority.advance_domain_request_for_scope(account, bytes, progress, budget)
}

#[test]
fn pending_activity_only_waits_for_quiescence_when_admission_is_indeterminate() {
    let authority = authority(40 * MIB);
    let blocker = work(&authority, 24 * MIB);
    let original = work(&authority, 16 * MIB);
    let closed = work(&authority, 16 * MIB);
    let root = authority.root().committed_bytes();
    let mut writer = authority.take_capacity_writer().unwrap();
    writer.set_capacity(root + 24 * MIB).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align((20 * MIB) as usize, 8).unwrap();
    let ordinary = blocker
        .run_work_scope(|| unsafe { allocator.alloc(layout) })
        .unwrap();
    assert!(!ordinary.is_null());
    observe(&authority);

    let mut pending = DomainRequestProgress::default();
    std::thread::scope(|thread| {
        let (entered, entered_rx) = mpsc::sync_channel(0);
        let (leave, leave_rx) = mpsc::sync_channel(0);
        let worker = thread.spawn(|| {
            blocker
                .run_work_scope(move || {
                    entered.send(()).unwrap();
                    leave_rx.recv().unwrap();
                })
                .unwrap();
        });
        entered_rx.recv().unwrap();

        let try_advance = |account: &Account, bytes, progress: &mut DomainRequestProgress| {
            request(
                &authority,
                account,
                bytes,
                progress,
                &mut RecordVisitBudget::new(4096),
            )
        };
        let DomainRequestStep::Pending(wait) = try_advance(&original, 8 * MIB, &mut pending) else {
            panic!("a shortage with a live Work requires stable observation");
        };
        assert_eq!(
            wait.next,
            SettlementNext::Activity {
                observed: authority.activity_version()
            }
        );
        let DomainRequestStep::Granted(grant) =
            try_advance(&original, MIB, &mut DomainRequestProgress::default())
        else {
            panic!("conservative available rights should grant while the other Work is active");
        };
        assert_eq!(grant.snapshot().authorized, MIB);
        grant.stop_producing().unwrap();
        closed.close_to_growth();
        assert!(matches!(
            try_advance(&closed, MIB, &mut DomainRequestProgress::default()),
            DomainRequestStep::Refused(CapacityError::Closed { .. })
        ));

        leave.send(()).unwrap();
        worker.join().unwrap();
    });
    let receipt = (0..16)
        .find_map(|_| {
            match request(
                &authority,
                &original,
                8 * MIB,
                &mut pending,
                &mut RecordVisitBudget::new(4096),
            ) {
                DomainRequestStep::SharedShortage(receipt) => Some(receipt),
                DomainRequestStep::Pending(pending) => {
                    assert_eq!(pending.next, SettlementNext::Scan);
                    None
                }
                unexpected => panic!("expected the original shortage, got {unexpected:?}"),
            }
        })
        .expect("the original request should settle after the active scope exits");
    assert_eq!(receipt.refusal.request_account, original.id());
    assert!(authority.shortage_is_fresh(&receipt, Duration::from_secs(5)));
    unsafe { allocator.dealloc(ordinary, layout) };
}

#[test]
fn small_shared_rounds_finish_exact_freshness_after_registry_membership_changes() {
    let authority = authority(128 * MIB);
    let group = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    group.install_policy(64 * MIB, LimitDimension::ResourceGroup);
    let account = group
        .create_child(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let unrelated = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    unrelated.install_policy(64 * MIB, LimitDimension::ResourceGroup);
    let locked = group.create_domain(60 * MIB).unwrap();
    let mut locked_scope = locked.activate(60 * MIB).unwrap();
    let backing = locked_scope.record_allocation(60 * MIB);
    locked_scope.finish();
    let workers: Vec<_> = (0..30).map(|_| work(&authority, MIB)).collect();
    let held: Vec<_> = workers
        .iter()
        .map(|worker| worker.create_domain(512).unwrap())
        .collect();
    observe(&authority);

    let mut first = DomainRequestProgress::default();
    let mut second = DomainRequestProgress::default();
    let mut undersized = RecordVisitBudget::new(2);
    assert!(matches!(
        authority.begin_domain_request_for_scope(&account, 8 * MIB, &mut first, &mut undersized),
        DomainRequestStep::Pending(_)
    ));
    assert_eq!(
        undersized.visited(),
        0,
        "the atomic three-account path did not open"
    );

    let mut exact_path = RecordVisitBudget::new(3);
    assert!(matches!(
        authority.begin_domain_request_for_scope(&account, 8 * MIB, &mut first, &mut exact_path),
        DomainRequestStep::Pending(refused) if refused.refusal.is_some()
    ));
    assert_eq!(
        exact_path.visited(),
        3,
        "the request account, resource group and root are each visited"
    );

    let mut shared = RecordVisitBudget::new(5);
    for progress in [&mut first, &mut second] {
        assert!(matches!(
            authority.begin_domain_request_for_scope(&account, 8 * MIB, progress, &mut shared),
            DomainRequestStep::Pending(_)
        ));
    }
    assert_eq!(shared.visited(), 3, "the second atomic path did not fit");

    let mut budget = RecordVisitBudget::new(5);
    assert!(matches!(
        request(&authority, &account, 8 * MIB, &mut first, &mut budget),
        DomainRequestStep::Pending(_)
    ));
    assert!(budget.visited() <= 5);
    let added = work(&authority, MIB);
    let mut exact_first = None;
    let mut exact_second = None;
    for _ in 0..512 {
        workers[0].run_work_scope(|| {}).unwrap();
        for ((progress, exact), allowance) in [
            ((&mut first, &mut exact_first), 7),
            ((&mut second, &mut exact_second), 6),
        ] {
            if exact.is_some() {
                continue;
            }
            let mut budget = RecordVisitBudget::new(allowance);
            match request(&authority, &account, 8 * MIB, progress, &mut budget) {
                DomainRequestStep::Pending(pending) => {
                    assert_eq!(pending.next, SettlementNext::Scan)
                }
                DomainRequestStep::SharedShortage(receipt) => *exact = Some(receipt),
                unexpected => panic!("expected shared policy shortage: {unexpected:?}"),
            }
            assert_eq!(budget.remaining() + budget.visited(), allowance);
        }
        if exact_first.is_some() && exact_second.is_some() {
            break;
        }
    }
    let receipt = exact_first.expect("first finite round sequence should settle");
    let another = exact_second.expect("second finite round sequence should settle");
    assert_eq!(receipt.refusal.constraint_account, group.id());
    assert_eq!(another.refusal.constraint_account, group.id());
    assert!(authority.shortage_is_fresh(&receipt, Duration::from_secs(5)));
    let before_group = authority.constraint_version(&account, group.id()).unwrap();
    let before_node = authority.availability_version();
    let before_unrelated = authority
        .constraint_version(&unrelated, unrelated.id())
        .unwrap();

    group.install_policy(80 * MIB, LimitDimension::ResourceGroup);
    assert_ne!(
        before_group,
        authority.constraint_version(&account, group.id()).unwrap()
    );
    assert_eq!(
        before_unrelated,
        authority
            .constraint_version(&unrelated, unrelated.id())
            .unwrap()
    );
    assert_eq!(before_node, authority.availability_version());
    assert!(!authority.shortage_is_fresh(&receipt, Duration::from_secs(5)));
    let domains_created = authority.funding_domains_created();
    let DomainRequestStep::Granted(domain) = request(
        &authority,
        &account,
        8 * MIB,
        &mut first,
        &mut RecordVisitBudget::new(4096),
    ) else {
        panic!("the original ancestor now has an admissible balance")
    };
    assert_eq!(domain.snapshot().authorized, 8 * MIB);
    assert!(matches!(
        request(
            &authority,
            &account,
            8 * MIB,
            &mut first,
            &mut RecordVisitBudget::new(4096)
        ),
        DomainRequestStep::Refused(CapacityError::Invalid { .. })
    ));
    assert_eq!(authority.funding_domains_created(), domains_created + 1);

    unsafe { backing.record_deallocation(60 * MIB) };
    drop((held, workers, added));
}

#[test]
fn pooled_prepaid_payload_survives_domain_close_and_its_last_free_signals() {
    use novarocks_memory::{
        AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer, PooledFundingDomain,
        attribution::ATTRIBUTION_TOKEN_BYTES,
    };
    use std::sync::Arc;

    let manager = LocalMemoryManager::for_worker(4096, 1024, 2048).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let scope = query
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let domain = PooledFundingDomain::open(&scope, "KernelBacking", 1024).unwrap();
    let allocator = AttributingAllocator::new(System);
    let layout = Layout::from_size_align(600, 8).unwrap();
    let live = (layout.size() + ATTRIBUTION_TOKEN_BYTES) as i64;

    let turn = domain.prepay(1024).unwrap();
    let block = turn.run(|| unsafe { allocator.alloc(layout) }).unwrap();
    assert!(!block.is_null());
    turn.check_funded().unwrap();
    assert_eq!(query.accounted_bytes(), 1024);
    assert_eq!(pool.accounted_bytes(), 1024);
    drop(turn);

    assert_eq!(domain.seal().unwrap(), live as u64);
    assert_eq!(query.accounted_bytes(), live);
    drop(domain);
    assert_eq!(query.accounted_bytes(), 0);
    assert_eq!(pool.accounted_bytes(), live);
    assert_eq!(pool.residual_bytes(), live);

    let receiver = pool.take_decrease_receiver().unwrap();
    receiver
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let _waiting = pool.register_decrease_wait();
    let before = pool.decrease_version();
    // No memory scope is bound. The tail still routes this exact physical
    // free to the residual right retained after the producer's exit.
    unsafe { allocator.dealloc(block, layout) };
    assert_eq!(receiver.recv(&mut [0]).unwrap(), 1);
    assert!(pool.decrease_version() > before);
    assert_eq!(pool.accounted_bytes(), 0);
    assert_eq!(pool.residual_bytes(), 0);
    assert_eq!(allocator.snapshot().live_bytes, 0);
}

#[test]
fn declined_pooled_refill_neither_changes_original_credit_nor_marks_the_attempt() {
    use novarocks_memory::{
        AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer, PooledFundingDomain,
        PooledFundingError, PrepaidMemoryError,
    };
    use std::sync::Arc;

    let manager = LocalMemoryManager::for_worker(4096, 512, 1024).unwrap();
    let pool = manager.pool().unwrap();
    let query = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let attempt = Arc::new(AttemptMemoryLimit::new());
    let scope = query
        .open_memory_scope(&attempt, MemoryConsumer::Stage(1))
        .unwrap();
    let original = scope.try_prepaid(750).unwrap();
    let domain = PooledFundingDomain::open(&scope, "TrackedState", 100).unwrap();

    assert!(matches!(
        domain.prepay(400),
        Err(PooledFundingError::Credit(PrepaidMemoryError::QueryLimit {
            requested: 300,
            limit: 1024,
            ..
        }))
    ));
    assert_eq!(pool.accounted_bytes(), 850);
    assert_eq!(query.accounted_bytes(), 850);
    assert_eq!(query.peak_bytes(), 850);
    assert_eq!(attempt.status(), novarocks_memory::MemoryLimitStatus::Open);

    drop(original);
    let turn = domain.prepay(400).unwrap();
    assert_eq!(pool.accounted_bytes(), 400);
    drop(turn);
    domain.trim_idle();
    assert_eq!(pool.accounted_bytes(), 0);
}
