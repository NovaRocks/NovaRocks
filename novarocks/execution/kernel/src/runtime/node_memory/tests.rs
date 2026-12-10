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

use super::*;
use novarocks_memory::{
    AccountKind, AuthorityConfig, ExternalRef, LimitDimension, RecordVisitBudget, RequestOutcome,
    TeardownError,
};
use std::sync::atomic::AtomicBool;

const MIB: u64 = 1024 * 1024;

fn authority() -> Arc<MemoryAuthority> {
    Arc::new(MemoryAuthority::new(AuthorityConfig::new(256 * MIB, 192 * MIB, 64 * MIB)).unwrap())
}

fn holder(driver: i32) -> MemoryWaitHolder {
    MemoryWaitHolder::Operator {
        instance: u64::try_from(driver).unwrap(),
        driver,
        operator: 0,
    }
}

fn advance_until_parked_or_ready<O: FundingOperation>(
    request: &FundingRequest<O>,
) -> FundingRequestStatus {
    for _ in 0..512 {
        let mut allowance = RecordVisitBudget::new(32);
        let result = request.advance(&mut allowance);
        assert!(allowance.visited() <= 32);
        if !matches!(result, FundingRequestStatus::Continue) {
            return result;
        }
    }
    panic!("bounded settlement never converged")
}

#[test]
fn pressure_alone_keeps_gate_open_and_release_is_published_after_state() {
    let node = Arc::new(NodeMemory::new(authority()));
    let wait = node.watch_availability();
    node.observe_pressure(MemoryPressure {
        revision: 1,
        target_bytes: 128 * MIB,
        over_target: true,
    });
    assert!(!node.gate().blocks_intake());
    assert!(!wait.is_ready());

    node.set_enforcement(true);
    assert!(node.gate().blocks_intake());
    let published = Arc::new(AtomicBool::new(false));
    let _subscription = wait.observable.subscribe(Arc::new({
        let node = node.clone();
        let published = published.clone();
        move || published.store(!node.gate().blocks_intake(), Ordering::Release)
    }));
    node.observe_pressure(MemoryPressure {
        revision: 2,
        target_bytes: 128 * MIB,
        over_target: false,
    });
    assert!(published.load(Ordering::Acquire));
    let release = node.watch_availability();
    node.observe_pressure(MemoryPressure {
        revision: 2,
        target_bytes: 128 * MIB,
        over_target: false,
    });
    node.publish();
    assert!(!release.is_ready());
}

#[test]
fn original_ancestor_policy_wakes_only_its_waiting_request() -> Result<(), TeardownError> {
    let authority = authority();
    let node = Arc::new(NodeMemory::new(authority.clone()));
    node.observe_pressure(MemoryPressure {
        revision: 1,
        target_bytes: authority.capacity_bytes(),
        over_target: true,
    });
    node.set_enforcement(true);
    let create_group = || -> (Account, Account) {
        let group = authority
            .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
            .unwrap();
        group.install_policy(64 * MIB, LimitDimension::ResourceGroup);
        let work = group
            .create_child(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        (group, work)
    };
    let (group, work) = create_group();
    let (_, other) = create_group();
    let protected_grant = |work: &Account| {
        let RequestOutcome::Granted(domain) =
            authority.request_domain_for_scope(work, 60 * MIB, 64)
        else {
            panic!("fixture could not protect its original grant");
        };
        domain
    };
    let held = protected_grant(&work);
    let other_held = protected_grant(&other);
    node.publish();
    let slot = FundingRequest::new(
        node.clone(),
        work.clone(),
        holder(1),
        NewDomainRequest::new(8 * MIB),
    )
    .unwrap();
    let other_slot = FundingRequest::new(
        node.clone(),
        other.clone(),
        holder(2),
        NewDomainRequest::new(8 * MIB),
    )
    .unwrap();

    let blocked = advance_until_parked_or_ready(&slot);
    let unrelated = advance_until_parked_or_ready(&other_slot);
    assert!(!blocked.is_runnable());
    assert!(!unrelated.is_runnable());
    assert_eq!(node.waits().len(), 2);
    assert!(node.waits().iter().any(|entry| {
        entry.owner == MemoryWaitOwner::Account(work.id())
            && matches!(&entry.phase, MemoryWaitPhase::Shortage { receipt, .. } if receipt.refusal.constraint_account == group.id())
    }));

    let node_wait = node.watch_availability();
    let root_committed = authority.root().committed_bytes();
    let receipt = node
        .waits()
        .into_iter()
        .find_map(|wait| match wait.phase {
            MemoryWaitPhase::Shortage { receipt, .. }
                if wait.owner == MemoryWaitOwner::Account(work.id()) =>
            {
                Some(receipt)
            }
            _ => None,
        })
        .unwrap();
    group.install_policy(80 * MIB, LimitDimension::ResourceGroup);
    // A newly installed observer must recheck a stale receipt even before
    // the mutation owner delivered any notification.
    let mut budget = RecordVisitBudget::new(1);
    assert!(
        node.watch_constraint(&work, &receipt.refusal, &mut budget)
            .stale
    );
    assert_eq!(budget.visited(), 1);
    node.publish_constraint(&work, group.id());
    assert!(blocked.is_runnable());
    assert!(!unrelated.is_runnable());
    assert!(!node_wait.is_ready());
    assert_eq!(authority.root().committed_bytes(), root_committed);
    assert!(matches!(
        advance_until_parked_or_ready(&slot),
        FundingRequestStatus::Ready
    ));
    let grant = slot.take_result().unwrap().unwrap();
    assert!(slot.take_result().is_none());
    let (domain, first_scope) = grant.activate(8 * MIB).unwrap();
    assert_eq!(domain.snapshot().authorized, 8 * MIB);
    first_scope.finish();
    domain.stop_producing().unwrap();
    other_slot.withdraw();
    assert!(node.waits().is_empty());
    held.stop_producing()?;
    other_held.stop_producing()?;
    Ok(())
}

#[test]
fn shared_shortage_fails_with_original_receipt_before_enforcement() {
    let authority = authority();
    let node = Arc::new(NodeMemory::new(authority.clone()));
    node.observe_pressure(MemoryPressure {
        revision: 1,
        target_bytes: authority.capacity_bytes(),
        over_target: true,
    });
    let group = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    group.install_policy(64 * MIB, LimitDimension::ResourceGroup);
    let work = group
        .create_child(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let RequestOutcome::Granted(held) = authority.request_domain_for_scope(&work, 60 * MIB, 64)
    else {
        panic!("fixture could not protect its original grant");
    };
    let slot = FundingRequest::new(
        node.clone(),
        work,
        holder(3),
        NewDomainRequest::new(8 * MIB),
    )
    .unwrap();
    assert!(matches!(
        advance_until_parked_or_ready(&slot),
        FundingRequestStatus::Ready
    ));
    assert!(matches!(
        slot.take_result().unwrap(),
        Err(FundingRequestFailure::SharedShortage(receipt))
            if receipt.refusal.constraint_account == group.id() && receipt.coverage.complete
    ));
    assert!(node.waits().is_empty());
    held.stop_producing().unwrap();
}

#[test]
fn release_observations_keep_original_work_and_constraint_separate_from_cpu_readiness() {
    use novarocks_types::{AttemptId, QueryExecutionId, QueryId};
    use novarocks_types::{CoordinatorProcessId, WorkerProcessId};

    let authority = authority();
    let node = Arc::new(NodeMemory::new(authority.clone()));
    let inside = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    let outside = authority
        .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
        .unwrap();
    let work = |group: &Account| {
        group
            .create_child(AccountKind::Work, ExternalRef::NONE)
            .unwrap()
    };
    let local = work(&inside);
    let remote = work(&outside);
    let (_, cpu) = node.observe_driver(local.clone(), 0);
    cpu.set_state(MemoryActivityState::Running);
    let (_, other_release) = node.observe_driver(remote, 0);
    other_release.set_state(MemoryActivityState::Queued);
    other_release.observe_progress(
        vec![ReleaseDependency::InputEdge {
            receiver: 1,
            rows: 3,
        }],
        MemoryDrainProgress {
            retained_inputs: 1,
            ..MemoryDrainProgress::default()
        },
    );
    assert!(node.release_activities(Some(inside.id())).is_empty());

    let participation = ParticipationRef::new(
        QueryExecutionId::new(QueryId::new(23, 1), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::new_v7(),
        WorkerProcessId::new_v7(),
    );
    let original = node
        .observe_participation(local.clone(), participation)
        .unwrap();
    original.set_state(MemoryActivityState::Waiting);
    original.observe_progress(
        vec![ReleaseDependency::HostRetainedInput { operation: 3 }],
        MemoryDrainProgress::default(),
    );
    let associated = node.release_activities(Some(inside.id()));
    assert_eq!(associated.len(), 1);
    assert_eq!(associated[0].work, local.id());
    assert_eq!(
        associated[0].holder,
        MemoryWaitHolder::Participation(participation)
    );
    assert_eq!(node.release_activities(None).len(), 2);
    drop(original);
    assert!(node.release_activities(Some(inside.id())).is_empty());
    assert_eq!(node.release_activities(None).len(), 1);
}

#[test]
fn new_domain_authorization_survives_maintenance_until_first_consumption() {
    let authority = authority();
    let node = Arc::new(NodeMemory::new(authority.clone()));
    let work = authority
        .create_account(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let slot = FundingRequest::new(
        node.clone(),
        work,
        holder(4),
        NewDomainRequest::new(4 * MIB),
    )
    .unwrap();
    assert!(matches!(
        advance_until_parked_or_ready(&slot),
        FundingRequestStatus::Ready
    ));
    authority.request_maintenance(novarocks_memory::MaintenanceReason::ExplicitLocalReclaim);
    node.maintain(128);
    let authorization = slot.take_result().unwrap().unwrap();
    let original = authorization.domain_id();
    let (domain, scope) = authorization.activate(4 * MIB).unwrap();
    assert_eq!(domain.id(), original);
    assert_eq!(domain.snapshot().authorized, 4 * MIB);
    scope.finish();
    assert!(slot.take_result().is_none());
    domain.stop_producing().unwrap();
    assert!(node.waits().is_empty());
}

#[test]
fn original_domain_slot_withdraws_only_the_new_authorization() {
    struct ExistingDomain {
        id: u64,
        authorized: AtomicU64,
    }

    struct UnusedIncrement {
        domain: Arc<ExistingDomain>,
        bytes: u64,
    }

    impl Drop for UnusedIncrement {
        fn drop(&mut self) {
            self.domain
                .authorized
                .fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }

    struct ExistingOperation {
        domain: Arc<ExistingDomain>,
        bytes: u64,
    }

    impl FundingOperation for ExistingOperation {
        type Authorization = UnusedIncrement;

        fn requested_growth(&self) -> u64 {
            self.bytes
        }

        fn attempt(
            &mut self,
            _authority: &MemoryAuthority,
            _work: &Account,
            _budget: &mut RecordVisitBudget,
            _phase: FundingAttemptPhase,
        ) -> FundingAttempt<UnusedIncrement> {
            self.domain
                .authorized
                .fetch_add(self.bytes, Ordering::AcqRel);
            FundingAttempt::Granted(UnusedIncrement {
                domain: self.domain.clone(),
                bytes: self.bytes,
            })
        }
    }

    // The test author owns the increment. This exercises slot custody and
    // withdrawal while leaving actual same-domain admission to its owner.
    let authority = authority();
    let node = Arc::new(NodeMemory::new(authority.clone()));
    let work = authority
        .create_account(AccountKind::Work, ExternalRef::NONE)
        .unwrap();
    let domain = Arc::new(ExistingDomain {
        id: 23,
        authorized: AtomicU64::new(80),
    });
    for take in [false, true] {
        let request = FundingRequest::new(
            node.clone(),
            work.clone(),
            holder(5),
            ExistingOperation {
                domain: domain.clone(),
                bytes: 10,
            },
        )
        .unwrap();
        assert!(matches!(
            advance_until_parked_or_ready(&request),
            FundingRequestStatus::Ready
        ));
        assert_eq!(domain.authorized.load(Ordering::Acquire), 90);
        if take {
            let increment = request.take_result().unwrap().unwrap();
            assert_eq!(increment.domain.id, domain.id);
            assert!(request.take_result().is_none());
            drop(increment);
        } else {
            request.withdraw();
            assert!(request.take_result().is_none());
        }
        assert_eq!(domain.authorized.load(Ordering::Acquire), 80);
    }
}

#[test]
fn refusing_work_reentry_leaves_no_unconsumed_grant() {
    use std::num::NonZeroU64;

    let authority = authority();
    let node = Arc::new(NodeMemory::new(authority.clone()));
    let work = authority
        .create_governed_work(ExternalRef::NONE, NonZeroU64::new(8 * MIB).unwrap())
        .unwrap();
    let before = authority.root().committed_bytes();
    let slot = FundingRequest::new(
        node.clone(),
        work.clone(),
        holder(6),
        NewDomainRequest::new(4 * MIB),
    )
    .unwrap();
    assert!(matches!(
        advance_until_parked_or_ready(&slot),
        FundingRequestStatus::Ready
    ));
    assert!(authority.root().committed_bytes() >= before + 4 * MIB);
    work.close_to_growth();
    assert!(work.run_work_scope(|| slot.take_result()).is_err());
    slot.withdraw();
    assert!(slot.take_result().is_none());
    node.maintain(128);
    assert!(authority.root().committed_bytes() < before + 4 * MIB);
    assert!(node.waits().is_empty());
}

#[tokio::test]
async fn pooled_request_is_woken_by_an_unbound_refund_and_its_unused_grant_returns() {
    use novarocks_memory::{AttemptMemoryLimit, LocalMemoryManager, MemoryConsumer};
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::time::Duration;
    use tokio::sync::Notify;

    struct LiveBacking {
        allocator: Arc<novarocks_memory::attribution::AttributingAllocator<System>>,
        pointer: std::ptr::NonNull<u8>,
        layout: Layout,
    }
    // SAFETY: the backing is exclusively owned and System permits freeing it
    // from a different thread through the same attribution wrapper.
    unsafe impl Send for LiveBacking {}
    impl Drop for LiveBacking {
        fn drop(&mut self) {
            // SAFETY: the owner holds the one successful allocation and the
            // original allocator and layout for its one release.
            unsafe { self.allocator.dealloc(self.pointer.as_ptr(), self.layout) };
        }
    }

    let node = Arc::new(NodeMemory::new(authority()));
    let manager = LocalMemoryManager::for_worker(4096, 1024, 3000).unwrap();
    let pool = manager.pool_handle().unwrap();
    let blocker = manager.open_query(ExternalRef::new(1, 1), None).unwrap();
    let waiting = manager.open_query(ExternalRef::new(1, 2), None).unwrap();
    let blocker_scope = blocker
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(1),
        )
        .unwrap();
    let waiting_scope = waiting
        .open_memory_scope(
            &Arc::new(AttemptMemoryLimit::new()),
            MemoryConsumer::Stage(2),
        )
        .unwrap();
    let layout = Layout::from_size_align(2592, 8).unwrap();
    let allocator = Arc::new(novarocks_memory::attribution::AttributingAllocator::new(
        System,
    ));
    let backing = blocker_scope
        .run(|| LiveBacking {
            // SAFETY: the nonempty layout is valid and the owner frees the
            // original returned pointer once through the wrapper.
            pointer: std::ptr::NonNull::new(unsafe { allocator.alloc(layout) }).unwrap(),
            allocator,
            layout,
        })
        .unwrap();
    assert_eq!(blocker.accounted_bytes(), 2600);
    assert_eq!(pool.accounted_bytes(), 2600);
    let pump = node.attach_pool(pool.clone()).unwrap();
    let stop = Notify::new();
    let exercise = async {
        let request = FundingRequest::new_pooled(
            node.clone(),
            waiting_scope.clone(),
            holder(1),
            NewDomainRequest::new(1024),
        )
        .unwrap();
        let FundingRequestStatus::Waiting { availability, .. } = request.advance_pooled() else {
            panic!("the original request must wait on real pool capacity");
        };
        assert_eq!(node.waits().len(), 1);
        assert_eq!(node.waits()[0].owner, MemoryWaitOwner::Query(waiting.id()));

        let wake = Arc::new(Notify::new());
        let observed = wake.clone();
        let _subscription = availability
            .observable
            .subscribe(Arc::new(move || observed.notify_one()));
        std::thread::spawn(move || drop(backing)).join().unwrap();
        tokio::time::timeout(Duration::from_secs(3), wake.notified())
            .await
            .expect("the pool receiver must wake the parked request");
        assert!(matches!(
            request.advance_pooled(),
            FundingRequestStatus::Ready
        ));
        assert!(node.waits().is_empty());
        assert_eq!(waiting.accounted_bytes(), 1024);
        assert_eq!(pool.accounted_bytes(), 1024);
        // The original operator abandons the unconsumed authorization.
        request.withdraw();
        assert_eq!(waiting.accounted_bytes(), 0);
        assert_eq!(pool.accounted_bytes(), 0);

        let blocker = blocker_scope.try_prepaid(2600).unwrap();
        let request = FundingRequest::new_pooled(
            node.clone(),
            waiting_scope.clone(),
            holder(2),
            NewDomainRequest::new(1024),
        )
        .unwrap();
        assert!(matches!(
            request.advance_pooled(),
            FundingRequestStatus::Waiting { .. }
        ));
        request.withdraw();
        drop(blocker);
        assert!(matches!(
            request.advance_pooled(),
            FundingRequestStatus::Withdrawn
        ));
        assert!(request.take_result().is_none());
        assert!(node.waits().is_empty());
        assert_eq!(pool.accounted_bytes(), 0);
        stop.notify_one();
    };

    let (result, ()) = tokio::time::timeout(Duration::from_secs(6), async {
        tokio::join!(pump.run_until(stop.notified()), exercise)
    })
    .await
    .expect("notification pump and caller both complete");
    result.unwrap();
}
