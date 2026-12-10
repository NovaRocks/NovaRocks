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

//! Explicit reclamation for the retained funding domain.
use crate::{
    account::Path,
    authority::MemoryAuthority,
    domain::FundingDomain,
    error::CapacityError,
    sync::{Arc, Ordering},
};

// FundingDomain identity equality never compares sampled allocation facts.
impl PartialEq for FundingDomain {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for FundingDomain {}

impl MemoryAuthority {
    /// Reclaim the original idle funding and closed allocation records.
    /// Active scopes keep their issued bytes until their own safe boundary.
    pub fn reclaim_idle_funding(&self) {
        let _current = self.shared.reclaim.lock().unwrap();
        let domain_upper = self.shared.domains.lock().unwrap().upper;
        for index in 0..domain_upper {
            let record = self.shared.domains.lock().unwrap().records[index].clone();
            let Some(record) = record else {
                continue;
            };
            let domain = FundingDomain(record);
            domain.settle();
            let mut state = domain.0.state.lock().unwrap();
            if state.active {
                state.drain_requested = true;
            } else {
                drop(state);
                domain.drain_idle();
                self.reclaim_record(domain, index);
            }
        }
        let account_upper = self.shared.accounts.lock().unwrap().upper;
        for index in 0..account_upper {
            let account = self.shared.accounts.lock().unwrap().records[index]
                .as_ref()
                .and_then(|entry| entry.upgrade())
                .map(crate::Account);
            if let Some(account) = account {
                account.return_slack(u64::MAX);
            }
        }
        let observations = self.shared.observation_lanes.lock().unwrap().span();
        self.shared.prune_observations(observations);
        let store = self.shared.record_store.store();
        store.reclaim(store.draining_len());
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
            let _ = crate::settlement::adjust_commitment(&path, &mut states, final_payload, 0);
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
            let _ = crate::settlement::adjust_commitment(&path, &mut states, metadata, 0);
            return;
        }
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
    /// An active lane remains with its original owner.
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
            let live = self.0.lane.live_bytes();
            let retained_free = if s.drain_requested { 0 } else { retained_free };
            let obligation = live.checked_add(s.external).expect("valid live and bound");
            // The requested retention is a cap, so MAX means retain every
            // already funded right rather than an overflowing obligation.
            let retained_authorization = s.authorized.min(obligation.saturating_add(retained_free));
            let idle = s.authorized - retained_authorization;
            let desired = retained_authorization.max(obligation);
            let mut states = path.locks();
            let _ = crate::settlement::adjust_commitment(&path, &mut states, s.committed, desired);
            s.authorized = retained_authorization;
            s.committed = desired;
            s.settled_live = live;
            s.drain_requested = false;
            return idle;
        }
    }
}
