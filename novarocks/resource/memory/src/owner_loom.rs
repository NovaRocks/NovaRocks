// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Actual owner, activation, retirement and bounded maintenance models.
//!
//! These models compose with ledger_loom's independent-domain conservation:
//! sealing uses the production local activation handshake, handoff moves the
//! exact payload/metadata obligation without creating capacity, and real last
//! free permits record reclamation only after publication/access responsibility
//! is gone. Raw origins are used under their actual one-publication/one-free
//! unsafe contract. No copied origin is accessed after its final decrement.
//!
//! Search boundary: one to three spawned participants, up to two serialized
//! scope turns or one lifecycle operation per participant, a one-member
//! maintenance batch during races, and two preemptions. max_branches is an
//! error limit, not truncation accepted as a pass; neither wall-clock nor
//! permutation limits are set. The final
//! complete quiescent sweep is deterministic and verifies true convergence:
//! first finish any race-time epoch, then cover one entire successor epoch.
//! A late free after a cursor passed is not included in the old epoch's
//! remaining account slots; completion of that remainder is not a fresh sweep.
//! The production sync seam models locks, atomic facts and strong/weak
//! admission. Stable std backing does not model allocator address reuse; this
//! is a logical last-access proof boundary and does not replace Miri/ASan.

use crate::{
    AccountKind, AuthorityConfig, ExternalRef, FundingDomain, MemoryAuthority,
    OWNER_METADATA_BYTES, TeardownEvidence,
};
use loom::{model::Builder, sync::Arc, thread};

fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut builder = Builder::new();
    builder.max_threads = 4;
    builder.preemption_bound = Some(2);
    builder.max_branches = 20_000;
    builder.max_permutations = None;
    builder.max_duration = None;
    builder.checkpoint_file = None;
    builder.check(f);
}

fn authority(accounts: u32) -> MemoryAuthority {
    let mut config = AuthorityConfig::new(16_384, 16_384, 0);
    config.max_accounts = accounts;
    config.max_active_owners = 1;
    config.metadata_budget_bytes = OWNER_METADATA_BYTES + 2 * std::mem::size_of::<usize>() as u64;
    MemoryAuthority::new(config).unwrap()
}

fn exited() -> TeardownEvidence<'static> {
    TeardownEvidence {
        tasks_exited: true,
        operators_destroyed: true,
        io: &[],
        now_ns: 1,
    }
}

fn retain_one(domain: &FundingDomain) -> crate::FactToken {
    let mut scope = domain.activate(1).unwrap();
    let origin = scope.record_allocation(1);
    scope.finish();
    origin
}

fn assert_empty_registry(authority: &MemoryAuthority) {
    let registry = authority.shared.domains.lock().unwrap();
    assert_eq!(registry.active, 0);
    assert_eq!(registry.metadata, 0);
    assert!(registry.records.iter().all(Option::is_none));
}

fn complete_quiescent_successor(authority: &MemoryAuthority) {
    // All race participants have joined. At most four members exist, so a
    // batch of eight finishes an outstanding epoch without retries. Start one
    // successor epoch to cover late frees or dropped pins behind its cursor.
    let previous = authority.maintain(8);
    assert!(previous.complete);
    let successor = authority.maintain(8);
    assert!(successor.complete);
    assert!(successor.epoch > previous.epoch);
}

#[test]
fn phased_funding_cannot_lose_its_already_paid_continuation_to_a_drain() {
    model(|| {
        let authority = Arc::new(authority(2));
        let account = authority
            .create_account(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let domain = account.create_domain(3).unwrap();
        let mut wire_scope = domain.activate(1).unwrap();
        let wire = wire_scope.record_allocation(1);
        let collector = authority.clone();
        let maintenance = thread::spawn(move || collector.maintain(1));
        assert!(wire_scope.finish_retaining_unused().next_step.is_ok());
        maintenance.join().unwrap();
        assert_eq!(domain.trim_funded_continuation_to(1), 1);
        assert_eq!(domain.snapshot().authorized, 2);
        assert_eq!(domain.snapshot().live, 1);
        assert_eq!(domain.trim_idle_to(0), 0);

        let second_phase = domain.clone();
        thread::spawn(move || {
            let mut decode_scope = second_phase.activate(1).unwrap();
            let decoded = decode_scope.record_allocation(1);
            assert_eq!(decode_scope.finish().accepted_live, 2);
            // SAFETY: this is the one modeled release of the decoder backing.
            unsafe { decoded.record_deallocation(1) };
        })
        .join()
        .unwrap();
        // SAFETY: this is the one modeled release of the wire backing.
        unsafe { wire.record_deallocation(1) };
        domain.stop_producing().unwrap();
        assert_eq!(domain.snapshot().committed, 0);
    });
}

#[test]
fn seal_and_activation_share_the_production_local_handshake() {
    model(|| {
        let authority = authority(2);
        let account = authority
            .create_account(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let domain = account.create_domain(1).unwrap();
        let before = authority.root().committed_bytes();

        let activating = domain.clone();
        let activation = thread::spawn(move || match activating.activate(1) {
            Ok(mut scope) => {
                let origin = scope.record_allocation(1);
                // SAFETY: the scope's successful allocation has one free.
                unsafe { origin.record_deallocation(1) };
                scope.finish();
                true
            }
            Err(crate::CapacityError::Closed { .. }) => false,
            Err(error) => panic!("unexpected activation refusal: {error}"),
        });
        let sealing = domain.clone();
        let seal = thread::spawn(move || sealing.seal());
        activation.join().unwrap();
        seal.join().unwrap();

        let snapshot = domain.snapshot();
        assert!(snapshot.sealed);
        assert!(!snapshot.active);
        assert_eq!(snapshot.live, 0);
        assert_eq!(domain.0.lane.record().lifetime().outstanding(), 0);
        assert!(domain.activate(0).is_err());
        assert!(domain.settle().next_step.is_err());
        assert_eq!(authority.root().committed_bytes(), before);
    });
}

#[test]
fn ancestor_retirement_and_reclamation_revalidate_affiliation() {
    model(|| {
        let authority = Arc::new(authority(3));
        let storage = authority.root().committed_bytes();
        let parent = authority
            .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
            .unwrap();
        let account = parent
            .create_child(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let domain = account.create_domain(1).unwrap();
        let origin = retain_one(&domain);
        account.retire(&exited()).unwrap();
        assert_eq!(domain.affiliation().id(), parent.id());
        // SAFETY: this is the sole allocation, released before the race so
        // the collector can genuinely remove this record's metadata.
        unsafe { origin.record_deallocation(1) };
        drop(domain);

        let retiring = parent.clone();
        let retirement = thread::spawn(move || retiring.retire(&exited()).unwrap());
        let collector = authority.clone();
        let maintenance = thread::spawn(move || collector.maintain(1));
        retirement.join().unwrap();
        maintenance.join().unwrap();

        complete_quiescent_successor(&authority);
        assert!(parent.is_retired());
        assert_eq!(parent.committed_bytes(), 0);
        assert_eq!(account.committed_bytes(), 0);
        assert_empty_registry(&authority);
        assert_eq!(
            authority.root().committed_bytes(),
            storage + 2 * crate::ACCOUNT_METADATA_BYTES
        );
        drop(account);
        drop(parent);
        assert_eq!(authority.root().committed_bytes(), storage);
    });
}

#[test]
fn nested_ancestor_and_child_retirement_cannot_lose_a_moving_lane() {
    model(|| {
        let authority = authority(4);
        let work = authority
            .create_account(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let attempt = work
            .create_child(AccountKind::Attempt, ExternalRef::NONE)
            .unwrap();
        let task = attempt
            .create_child(AccountKind::Task, ExternalRef::NONE)
            .unwrap();
        let domain = task.create_domain(1).unwrap();
        let allocation = retain_one(&domain);
        let before = authority.root().committed_bytes();
        let ancestor = work.clone();
        let parent_exit = thread::spawn(move || ancestor.retire(&exited()).unwrap());
        let child = task.clone();
        let child_exit = thread::spawn(move || child.retire(&exited()).unwrap());
        parent_exit.join().unwrap();
        child_exit.join().unwrap();
        assert!(work.is_retired() && attempt.is_retired() && task.is_retired());
        assert_eq!(domain.affiliation().id(), authority.root().id());
        assert!(domain.snapshot().residual);
        assert_eq!(authority.root().committed_bytes(), before);
        // SAFETY: the one retained allocation has one genuine final release.
        unsafe { allocation.record_deallocation(1) };
        drop(domain);
        complete_quiescent_successor(&authority);
        assert_empty_registry(&authority);
    });
}

// Search boundary: one owner group (two model shards), one creation, and one
// competing close/retire, including an ancestor path. Uses model()'s exhaustive
// two-preemption search, without permutation or wall-clock truncation.
#[test]
fn observation_group_publication_is_atomic_with_close_and_retirement() {
    for ancestor in [false, true] {
        for retire in [false, true] {
            model(move || {
                let authority = Arc::new(authority(4));
                let parent = authority
                    .create_account(AccountKind::ResourceGroup, ExternalRef::NONE)
                    .unwrap();
                let account = parent
                    .create_child(AccountKind::Work, ExternalRef::NONE)
                    .unwrap();
                let creating = account.clone();
                let creation = thread::spawn(move || creating.create_lane_shards());
                let closing = if ancestor {
                    parent.clone()
                } else {
                    account.clone()
                };
                let closure = thread::spawn(move || {
                    if retire {
                        closing.retire(&exited()).unwrap().visited_members
                    } else {
                        closing.close_members().visited
                    }
                });
                let owner = creation.join().unwrap();
                let visited = closure.join().unwrap();
                let snapshot = owner.snapshot();
                let registry = authority.shared.observation_lanes.lock().unwrap();
                match owner.coverage() {
                    Ok(()) => {
                        assert_eq!(visited, crate::lane::LANE_SHARDS + usize::from(ancestor));
                        assert_eq!(registry.occupied, crate::lane::LANE_SHARDS);
                        assert_eq!(
                            snapshot.records.iter().flatten().count(),
                            crate::lane::LANE_SHARDS
                        );
                        assert!(
                            snapshot
                                .records
                                .iter()
                                .flatten()
                                .all(|s| s.production != crate::lane::ProductionState::Producing)
                        );
                    }
                    Err(crate::CoverageGap::AccountClosed) => {
                        assert_eq!(visited, usize::from(ancestor));
                        assert_eq!(registry.occupied, 0);
                        assert!(snapshot.records.iter().all(Option::is_none));
                    }
                    Err(gap) => panic!("unexpected model coverage gap: {gap:?}"),
                }
                drop(registry);
            });
        }
    }
}

#[test]
fn opposite_funding_transfers_conserve_the_paid_account() {
    model(|| {
        let mut config = AuthorityConfig::new(16_384, 16_384, 0);
        config.max_accounts = 2;
        config.max_active_owners = 2;
        config.metadata_budget_bytes =
            2 * (OWNER_METADATA_BYTES + 2 * std::mem::size_of::<usize>() as u64);
        let authority = MemoryAuthority::new(config).unwrap();
        let account = authority
            .create_account(AccountKind::Work, ExternalRef::NONE)
            .unwrap();
        let left = account.create_domain(4).unwrap();
        let right = account.create_domain(4).unwrap();
        let commitment = account.committed_bytes();
        let (forward_left, forward_right) = (left.clone(), right.clone());
        let forward = thread::spawn(move || {
            forward_left.transfer_free_to(&forward_right, 1).unwrap();
        });
        let (backward_left, backward_right) = (left.clone(), right.clone());
        let backward = thread::spawn(move || {
            backward_right.transfer_free_to(&backward_left, 2).unwrap();
        });
        forward.join().unwrap();
        backward.join().unwrap();
        assert_eq!(left.snapshot().free, 5);
        assert_eq!(right.snapshot().free, 3);
        assert_eq!(account.committed_bytes(), commitment);
    });
}
