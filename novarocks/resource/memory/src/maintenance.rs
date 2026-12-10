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

//! Bounded reclamation of closed metadata and idle funding records.
use crate::{
    account::Path,
    authority::{MemoryAuthority, Shared},
    domain::FundingDomain,
    error::CapacityError,
    sync::{Arc, Ordering},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceReason {
    CapacityReduced,
    ShortageCandidate,
    ExplicitLocalReclaim,
}

#[derive(Debug)]
pub(crate) struct RecordVisitBudget {
    remaining: usize,
}

impl RecordVisitBudget {
    pub const fn new(remaining: usize) -> Self {
        Self { remaining }
    }

    pub const fn remaining(&self) -> usize {
        self.remaining
    }

    pub(crate) fn spend(&mut self, visits: usize) -> bool {
        let Some(remaining) = self.remaining.checked_sub(visits) else {
            return false;
        };
        self.remaining = remaining;
        true
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct MaintenanceState {
    epoch: u64,
    cursor: usize,
    upper: usize,
    domain_upper: usize,
    busy: bool,
    pending: bool,
    deferred_active: u64,
    observation_visits: usize,
    draining_visits: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageReceipt {
    pub complete: bool,
    pub deferred_active: u64,
}

impl MaintenanceState {
    fn receipt(&self) -> CoverageReceipt {
        CoverageReceipt {
            complete: !self.busy
                && self.cursor == self.upper
                && self.observation_visits == 0
                && self.draining_visits == Some(0),
            deferred_active: self.deferred_active,
        }
    }
}

// FundingDomain identity equality never compares sampled allocation facts.
impl PartialEq for FundingDomain {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for FundingDomain {}

pub(crate) fn request(shared: &Shared, _reason: MaintenanceReason) -> u64 {
    let mut m = shared.maintenance.lock().unwrap();
    if !m.pending {
        m.epoch += 1;
        m.cursor = 0;
        m.domain_upper = shared.domains.lock().unwrap().upper;
        m.upper = m.domain_upper + shared.accounts.lock().unwrap().upper;
        m.pending = true;
        m.deferred_active = 0;
        m.observation_visits = shared.observation_lanes.lock().unwrap().span();
        m.draining_visits = None;
    }
    m.epoch
}
impl MemoryAuthority {
    pub fn request_maintenance(&self, reason: MaintenanceReason) -> u64 {
        request(&self.shared, reason)
    }
    pub fn maintain(&self, budget: usize) -> CoverageReceipt {
        let mut budget = RecordVisitBudget::new(budget);
        request(&self.shared, MaintenanceReason::ExplicitLocalReclaim);
        let mut sweep = {
            let mut m = self.shared.maintenance.lock().unwrap();
            if m.busy {
                return m.receipt();
            }
            // Preserve visible progress while the owner performs visits
            // outside the coordinator lock.
            m.busy = true;
            MaintenanceState { busy: false, ..*m }
        };
        while sweep.cursor < sweep.upper && budget.spend(1) {
            let cursor = sweep.cursor;
            if cursor < sweep.domain_upper {
                let record = self.shared.domains.lock().unwrap().records[cursor].clone();
                if let Some(record) = record {
                    let domain = FundingDomain(record);
                    domain.settle();
                    let mut state = domain.0.state.lock().unwrap();
                    if state.active {
                        state.drain_requested = true;
                        sweep.deferred_active += 1;
                    } else {
                        drop(state);
                        domain.drain_idle();
                        self.reclaim_record(domain, cursor);
                    }
                }
            } else {
                let index = cursor - sweep.domain_upper;
                let account = self.shared.accounts.lock().unwrap().records[index]
                    .as_ref()
                    .and_then(|a| a.upgrade())
                    .map(crate::Account);
                if let Some(account) = account {
                    account.return_slack(u64::MAX);
                }
            }
            sweep.cursor += 1;
        }
        let store = self.shared.record_store.store();
        if sweep.cursor == sweep.upper {
            let visits = self
                .shared
                .prune_observations(sweep.observation_visits.min(budget.remaining()));
            assert!(budget.spend(visits));
            sweep.observation_visits -= visits;
            if sweep.observation_visits == 0 {
                let pending = sweep
                    .draining_visits
                    .get_or_insert_with(|| store.draining_len());
                let batch = (*pending).min(budget.remaining());
                let (visited, _) = store.reclaim_visits(batch);
                assert!(budget.spend(visited));
                *pending = if visited < batch {
                    0
                } else {
                    *pending - visited
                };
            }
        }
        let receipt = sweep.receipt();
        sweep.pending = !receipt.complete;
        *self.shared.maintenance.lock().unwrap() = sweep;
        receipt
    }
    fn reclaim_record(&self, domain: FundingDomain, index: usize) {
        loop {
            let affiliation = domain.affiliation();
            let path = Path::new(&affiliation);
            let _gates = path.exclusive_gates();
            let mut state = domain.0.state.lock().unwrap();
            if domain.affiliation().id() != affiliation.id() {
                continue;
            }
            if state.registered_active || state.external != 0 || !domain.0.lane.reclaimable() {
                return;
            }
            // A final free can occur after this batch's settle/idle sample but
            // before reclaimability becomes true. Accept its final facts while
            // the exact affiliation is pinned; removing just the metadata
            // would otherwise orphan the record's last payload commitment.
            let mut states = path.locks();
            assert_eq!(
                domain.0.lane.live_bytes(),
                0,
                "no allocations retain live bytes"
            );
            let final_payload = state.committed;
            let final_backing = state.authorized;
            let protected = affiliation.0.control.load(Ordering::Acquire) != 0;
            if protected {
                states[0].as_mut().unwrap().slack += final_backing;
                let _ = crate::settlement::adjust_commitment(
                    &path,
                    &mut states,
                    final_payload,
                    final_backing,
                );
            } else {
                let _ = crate::settlement::adjust_commitment(&path, &mut states, final_payload, 0);
            }
            state.authorized = 0;
            state.committed = 0;
            state.settled_live = 0;
            let member = domain.0.lane.detach_member();
            let removed = {
                let mut registry = self.shared.domains.lock().unwrap();
                // Recheck while index publication is excluded: a concurrent
                // observer may have pinned the record after the first sample.
                if Arc::strong_count(&domain.0) != 2 || !domain.0.lane.reclaimable() {
                    domain.0.lane.restore_member(&member);
                    return;
                }
                let removed = registry.records[index].take();
                registry.free_slots.push(index);
                registry.metadata -= domain.0.metadata;
                self.shared
                    .membership_revision
                    .fetch_add(1, Ordering::Release);
                removed
            };
            let metadata = domain.0.metadata;
            let reference = domain.0.lane.reference();
            drop(state);
            drop(removed);
            drop(domain);
            drop(member);
            assert!(
                self.shared.record_store.store().reclaim_exact(reference),
                "final funding owner must complete exact record reclamation"
            );
            // All affiliation lifecycle gates remain pinned and exclusive.
            // Real stable-record storage is freed before its charge is returned.
            if protected {
                states[0].as_mut().unwrap().slack += metadata;
            } else {
                let _ = crate::settlement::adjust_commitment(&path, &mut states, metadata, 0);
            }
            return;
        }
    }
    /// Observe the generation of outer Work activity transitions.
    #[doc(hidden)]
    pub fn activity_epoch(&self) -> u64 {
        self.shared.work_authority.activity_epoch()
    }

    pub fn activity_version(&self) -> u64 {
        self.shared.work_authority.activity_version()
    }

    /// Checks capability ownership only. This grants no funding domain.
    pub fn validate_account(&self, account: &crate::Account) -> Result<(), CapacityError> {
        if !Arc::ptr_eq(&self.shared, &account.0.shared) {
            return Err(CapacityError::Invalid {
                detail: "account belongs to another authority",
            });
        }
        Ok(())
    }
}

impl FundingDomain {
    pub(crate) fn drain_idle(&self) -> u64 {
        self.trim_idle_to(0)
    }
    /// Revoke only inactive spare rights beyond the requested retention.
    /// Floor-funded rights return to their protected pool. An active lane's
    /// stock is never touched by this caller-owned control operation.
    pub fn trim_idle_to(&self, retained_free: u64) -> u64 {
        self.trim_inactive_to(retained_free, false)
    }

    /// The owner of a funded continuation can release excess stock after the
    /// previous phase ends. Active scopes and ordinary idle lanes are ignored.
    pub fn trim_funded_continuation_to(&self, retained_free: u64) -> u64 {
        self.trim_inactive_to(retained_free, true)
    }

    fn trim_inactive_to(&self, retained_free: u64, funded_continuation: bool) -> u64 {
        loop {
            let account = self.affiliation();
            let path = Path::new(&account);
            let _gates = path.exclusive_gates();
            let mut s = self.0.state.lock().unwrap();
            if self.affiliation().id() != account.id() {
                continue;
            }
            if s.active || s.awaiting_funded_scope != funded_continuation {
                return 0;
            }
            // Floor-backed lanes return idle to the protected account pool;
            // all other genuinely revoked rights reduce ancestor commitment.
            let live = self.0.lane.live_bytes();
            let retained_free = if s.drain_requested { 0 } else { retained_free };
            let obligation = live.checked_add(s.external).expect("valid live and bound");
            // The requested retention is a cap, so MAX means retain every
            // already funded right rather than an overflowing obligation.
            let retained_authorization = s.authorized.min(obligation.saturating_add(retained_free));
            let idle = s.authorized - retained_authorization;
            let desired = retained_authorization.max(obligation);
            let mut states = path.locks();
            if account.0.control.load(Ordering::Acquire) != 0 {
                states[0].as_mut().unwrap().slack += idle;
                // Returning funded idle is a local reclassification. Released
                // unbacked facts still lower total exposure; they never mint F.
                let _ = crate::settlement::adjust_commitment(
                    &path,
                    &mut states,
                    s.committed,
                    desired.checked_add(idle).expect("valid protected exposure"),
                );
            } else {
                let _ =
                    crate::settlement::adjust_commitment(&path, &mut states, s.committed, desired);
            }
            s.authorized = retained_authorization;
            s.committed = desired;
            s.settled_live = live;
            s.drain_requested = false;
            return idle;
        }
    }
}
