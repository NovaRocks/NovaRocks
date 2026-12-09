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

//! Coalesced bounded settlement. No background thread, workload callbacks or
//! FE policy is owned by this core. A caller drives continuation independently
//! of the allocating thread.
use crate::{
    account::Path,
    authority::{MemoryAuthority, Shared},
    domain::{FundingDomain, RequestedDomain},
    error::{CapacityError, MetadataRegistryLabel, Refusal},
    lane::{
        store::{ObservationGap, WorkMemorySample, WorkScan},
        work::WorkAuthority,
    },
    sync::{Arc, AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
/// Cumulative observations for one path. Allocator hooks do not write them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SettlementPageFacts {
    pub pages: u64,
    pub elapsed_nanos: u64,
    pub record_visits: u64,
    pub activity_changes: u64,
}

/// Independent samples of the step-boundary and legacy request counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SettlementSnapshot {
    pub step: SettlementPageFacts,
    pub legacy: SettlementPageFacts,
}

#[derive(Debug, Default)]
pub(crate) struct SettlementCounters {
    step: SettlementPathCounters,
    legacy: SettlementPathCounters,
}

#[derive(Debug, Default)]
struct SettlementPathCounters {
    pages: AtomicU64,
    elapsed_nanos: AtomicU64,
    record_visits: AtomicU64,
    activity_changes: AtomicU64,
}

impl SettlementPathCounters {
    fn snapshot(&self) -> SettlementPageFacts {
        SettlementPageFacts {
            pages: self.pages.load(Ordering::Relaxed),
            elapsed_nanos: self.elapsed_nanos.load(Ordering::Relaxed),
            record_visits: self.record_visits.load(Ordering::Relaxed),
            activity_changes: self.activity_changes.load(Ordering::Relaxed),
        }
    }
}

impl SettlementCounters {
    pub(crate) fn snapshot(&self) -> SettlementSnapshot {
        SettlementSnapshot {
            step: self.step.snapshot(),
            legacy: self.legacy.snapshot(),
        }
    }

    fn record(&self, host: RequestHost, page: SettlementPageObservation) {
        if page.record_visits == 0 {
            return;
        }
        let counters = if matches!(host, RequestHost::Legacy { .. }) {
            &self.legacy
        } else {
            &self.step
        };
        counters.record_visits.fetch_add(
            u64::try_from(page.record_visits).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        counters.elapsed_nanos.fetch_add(
            u64::try_from(page.started.elapsed().as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        counters
            .activity_changes
            .fetch_add(u64::from(page.activity_changed), Ordering::Relaxed);
        counters.pages.fetch_add(1, Ordering::Relaxed);
        #[cfg(not(loom))]
        crate::attribution::tls::record_settlement_page();
    }
}

struct SettlementPageObservation {
    started: Instant,
    record_visits: usize,
    activity_changed: bool,
}

impl SettlementPageObservation {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            record_visits: 0,
            activity_changed: false,
        }
    }

    fn observe_attempt(&mut self, attempt: &RequestedDomain) {
        self.activity_changed |= matches!(
            attempt,
            RequestedDomain::ObservationPending(ObservationGap::Activity)
        );
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MaintenanceReason {
    CapacityReduced,
    ShortageCandidate,
    ExplicitLocalReclaim,
    FundingRecordPressure,
}

/// The caller shares this counter across every request advanced in one round.
#[derive(Debug)]
pub struct RecordVisitBudget {
    remaining: usize,
    visited: usize,
}

impl RecordVisitBudget {
    pub const fn new(remaining: usize) -> Self {
        Self {
            remaining,
            visited: 0,
        }
    }

    pub const fn remaining(&self) -> usize {
        self.remaining
    }

    pub const fn visited(&self) -> usize {
        self.visited
    }

    /// Charge visits made by the original host outside a ledger call.
    pub fn try_visit(&mut self, visits: usize) -> bool {
        self.spend(visits)
    }

    /// Leave some of this turn's allowance for the host's next observation.
    pub fn with_reserved<T>(
        &mut self,
        reserve: usize,
        operation: impl FnOnce(&mut Self) -> T,
    ) -> T {
        let mut available = Self::new(self.remaining.saturating_sub(reserve));
        let result = operation(&mut available);
        assert!(self.spend(available.visited()));
        result
    }

    pub(crate) fn spend(&mut self, visits: usize) -> bool {
        let Some(remaining) = self.remaining.checked_sub(visits) else {
            return false;
        };
        self.remaining = remaining;
        self.visited += visits;
        true
    }
}

/// Unfinished observation and settlement owned by one original request.
#[derive(Debug, Default)]
pub struct DomainRequestProgress {
    original: Option<(WorkAuthority, crate::AccountId, u64, bool)>,
    granted: bool,
    work_scan: WorkScan,
    sample: Option<WorkMemorySample>,
    coverage: Option<CoverageReceipt>,
    refusal: Option<Refusal>,
}

#[derive(Debug, Default)]
pub(crate) struct LegacyWorkObservation {
    scan: WorkScan,
    sample: Option<WorkMemorySample>,
    coverage: Option<CoverageReceipt>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettlementNext {
    /// The owner can advance the request in a subsequent bounded round.
    Scan,
    /// Only currently active Work remains to be observed at a safe point.
    Activity { observed: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettlementProgress {
    pub coverage: CoverageReceipt,
    pub refusal: Option<Refusal>,
    pub next: SettlementNext,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DomainRequestStep {
    Granted(FundingDomain),
    Pending(SettlementProgress),
    SharedShortage(ShortageReceipt),
    Refused(CapacityError),
}

#[derive(Clone, Copy)]
enum RequestHost {
    Legacy { first_scope: bool },
    Begin,
    Advance,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConstraintVersion {
    pub policy_revision: crate::PolicyVersion,
    pub ledger_revision: u64,
}
#[derive(Debug, Default)]
pub(crate) struct MaintenanceState {
    pub epoch: u64,
    pub cursor: usize,
    pub upper: usize,
    pub domain_upper: usize,
    pub busy: bool,
    pub pending: bool,
    pub deferred_active: u64,
    pub membership_revision: u64,
    funding_revision: u64,
    observation_visits: usize,
    draining_visits: Option<usize>,
    work_scan: WorkScan,
    pub started_at: Option<Instant>,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageReceipt {
    pub epoch: u64,
    pub scanned: usize,
    pub upper: usize,
    pub complete: bool,
    pub deferred_active: u64,
    pub capacity_revision: u64,
    pub root_revision: u64,
    pub membership_revision: u64,
    pub work_revision: u64,
    pub started_at: Instant,
    pub observed_at: Instant,
    funding_revision: u64,
    records_complete: bool,
    waiting_for_work: bool,
}

impl MaintenanceState {
    fn receipt(&self) -> CoverageReceipt {
        let now = Instant::now();
        CoverageReceipt {
            epoch: self.epoch,
            scanned: self.cursor,
            upper: self.upper,
            complete: false,
            deferred_active: self.deferred_active,
            capacity_revision: 0,
            root_revision: 0,
            membership_revision: self.membership_revision,
            work_revision: 0,
            started_at: self.started_at.unwrap_or(now),
            observed_at: now,
            funding_revision: self.funding_revision,
            records_complete: !self.busy
                && self.cursor == self.upper
                && self.observation_visits == 0
                && self.draining_visits == Some(0),
            waiting_for_work: false,
        }
    }

    fn take_sweep(&mut self) -> Self {
        Self {
            busy: false,
            work_scan: std::mem::take(&mut self.work_scan),
            ..*self
        }
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShortageReceipt {
    pub refusal: Refusal,
    pub coverage: CoverageReceipt,
    pub rechecked_at: Instant,
    issuer: WorkAuthority,
}

#[derive(Debug, Default)]
pub(crate) struct Availability {
    sample: Option<WorkMemorySample>,
    balance: Option<u64>,
    version: u64,
}

impl Shared {
    pub(crate) fn covered_work(&self, sample: WorkMemorySample) -> Option<u64> {
        let (query, residual) = sample.quiescent_extra()?;
        (self.work_authority.observation_idle()
            && self.work_authority.revision() == sample.revision)
            .then(|| query.saturating_add(residual))
    }

    pub(crate) fn publish_root_balance(
        &self,
        committed: u64,
        sample: Option<WorkMemorySample>,
        target_increased: bool,
    ) {
        // Callers hold the root ledger or its exclusive gate. Work changes
        // are sampled independently and never take the ledger on a hook.
        let mut availability = self.availability.lock().unwrap();
        let mut improved = target_increased;
        if let Some(sample) = sample
            && self.covered_work(sample).is_some()
        {
            availability.sample = Some(sample);
        }
        if let Some(extra) = availability
            .sample
            .and_then(|sample| self.covered_work(sample))
        {
            let balance = self
                .target
                .load(Ordering::Acquire)
                .saturating_sub(committed.saturating_add(extra));
            improved |= availability
                .balance
                .is_some_and(|previous| balance > previous);
            availability.balance = Some(balance);
        }
        availability.version += u64::from(improved);
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestOutcome {
    Granted(FundingDomain),
    SettlementPending(CoverageReceipt),
    SharedShortage(ShortageReceipt),
    Refused(CapacityError),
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
        m.membership_revision = shared.membership_revision.load(Ordering::Acquire);
        m.funding_revision = shared.funding_authority.revision();
        m.domain_upper = shared.domains.lock().unwrap().upper;
        m.upper = m.domain_upper + shared.accounts.lock().unwrap().upper;
        m.pending = true;
        m.deferred_active = 0;
        m.observation_visits = shared.observation_lanes.lock().unwrap().span();
        m.draining_visits = None;
        m.started_at = Some(Instant::now());
    }
    m.epoch
}
impl MemoryAuthority {
    pub fn request_maintenance(&self, reason: MaintenanceReason) -> u64 {
        request(&self.shared, reason)
    }
    pub fn maintain(&self, budget: usize) -> CoverageReceipt {
        self.maintain_with_budget(&mut RecordVisitBudget::new(budget), None)
            .0
    }

    /// Explicit reclaim by a legacy requester, preserving its Work sample for
    /// a subsequent admission retry. Supervision still uses `maintain`.
    pub fn maintain_for_settlement(&self, budget: usize) -> CoverageReceipt {
        let mut previous = self.shared.legacy_work_observation.lock().unwrap();
        let mut budget = RecordVisitBudget::new(budget);
        let mut page = SettlementPageObservation::new();
        let reusable = previous
            .sample
            .filter(|sample| self.work_sample_usable(*sample));
        let (coverage, sample) = self.maintain_with_budget(&mut budget, reusable);
        if let Some(sample) = sample {
            previous.sample = Some(sample);
        }
        if coverage.records_complete {
            previous.coverage = Some(coverage.clone());
        }
        page.record_visits = budget.visited();
        self.shared
            .settlement_counters
            .record(RequestHost::Legacy { first_scope: false }, page);
        coverage
    }

    fn maintain_with_budget(
        &self,
        budget: &mut RecordVisitBudget,
        work: Option<WorkMemorySample>,
    ) -> (CoverageReceipt, Option<WorkMemorySample>) {
        request(&self.shared, MaintenanceReason::ExplicitLocalReclaim);
        let mut sweep = {
            let mut m = self.shared.maintenance.lock().unwrap();
            if m.busy {
                let mut receipt = m.receipt();
                drop(m);
                self.finish_coverage(&mut receipt, None);
                return (receipt, None);
            }
            // Preserve visible progress while the owner performs visits
            // outside the coordinator lock.
            m.busy = true;
            m.take_sweep()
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
        let mut observed_work = None;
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
                if *pending == 0 {
                    observed_work = work.filter(|s| self.work_sample_current(*s)).or_else(|| {
                        sweep
                            .work_scan
                            .complete(store, &self.shared.work_authority, budget)
                    });
                }
            }
        }
        sweep.pending = observed_work.is_none();
        let mut receipt = sweep.receipt();
        self.finish_coverage(&mut receipt, observed_work);
        *self.shared.maintenance.lock().unwrap() = sweep;
        (receipt, observed_work)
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
    fn work_sample_current(&self, sample: WorkMemorySample) -> bool {
        sample.revision_stable && sample.revision == self.shared.work_authority.revision()
    }

    fn work_sample_usable(&self, sample: WorkMemorySample) -> bool {
        self.work_sample_current(sample)
            && (self.shared.covered_work(sample).is_some()
                || sample
                    .conservative_extra(self.shared.work_authority.activity_epoch())
                    .is_ok())
    }

    fn finish_coverage(&self, receipt: &mut CoverageReceipt, work: Option<WorkMemorySample>) {
        receipt.capacity_revision = self.shared.capacity_revision.load(Ordering::Acquire);
        receipt.work_revision = self.shared.work_authority.revision();
        if let Some(work) = work {
            let root = self.root().0.ledger.lock().unwrap();
            receipt.root_revision = root.revision;
            receipt.complete = receipt.records_complete && self.shared.covered_work(work).is_some();
            receipt.waiting_for_work =
                self.work_sample_current(work) && !self.shared.work_authority.observation_idle();
            if receipt.complete && self.record_coverage_current(receipt) {
                self.shared
                    .publish_root_balance(root.committed, Some(work), false);
            }
        }
    }

    fn record_coverage_current(&self, coverage: &CoverageReceipt) -> bool {
        coverage.records_complete
            && coverage.capacity_revision == self.shared.capacity_revision.load(Ordering::Acquire)
            && coverage.membership_revision
                == self.shared.membership_revision.load(Ordering::Acquire)
            && self.shared.funding_authority.observation_idle()
            && coverage.funding_revision == self.shared.funding_authority.revision()
    }

    fn preserved_coverage(&self, coverage: &CoverageReceipt) -> bool {
        self.record_coverage_current(coverage)
            && coverage.root_revision == self.root().0.ledger.lock().unwrap().revision
    }

    pub fn availability_version(&self) -> u64 {
        self.shared.availability.lock().unwrap().version
    }

    /// Observe the activity generation used to validate conservative admission.
    /// Unlike the quiescence notification version, it advances on every
    /// outer Work activity transition even if other Work remains active.
    #[doc(hidden)]
    pub fn activity_epoch(&self) -> u64 {
        self.shared.work_authority.activity_epoch()
    }

    pub fn activity_version(&self) -> u64 {
        self.shared.work_authority.activity_version()
    }

    fn request_constraint(
        &self,
        account: &crate::Account,
        constraint: crate::AccountId,
    ) -> Option<crate::Account> {
        if self.validate_account(account).is_err() {
            return None;
        }
        let mut current = Some(account);
        while let Some(node) = current {
            if node.id() == constraint {
                return Some(node.clone());
            }
            current = node.0.parent.as_ref();
        }
        None
    }

    /// Reads the exact original constraint from the requesting ancestry.
    pub fn constraint_version(
        &self,
        account: &crate::Account,
        constraint: crate::AccountId,
    ) -> Option<ConstraintVersion> {
        let account = self.request_constraint(account, constraint)?;
        let state = account.0.ledger.lock().unwrap();
        Some(ConstraintVersion {
            policy_revision: state.version,
            ledger_revision: state.revision,
        })
    }

    pub fn constraint_version_for_refusal(
        &self,
        account: &crate::Account,
        refusal: &Refusal,
    ) -> Option<ConstraintVersion> {
        self.validate_account(account).ok()?;
        if account.id() != refusal.request_account {
            return None;
        }
        let account = self.constraint_from_refusal(refusal)?;
        let state = account.0.ledger.lock().unwrap();
        Some(ConstraintVersion {
            policy_revision: state.version,
            ledger_revision: state.revision,
        })
    }

    fn constraint_from_refusal(&self, refusal: &Refusal) -> Option<crate::Account> {
        let accounts = self.shared.accounts.lock().unwrap();
        accounts
            .records
            .get(refusal.constraint_slot)
            .and_then(Option::as_ref)
            .and_then(|account| account.upgrade())
            .map(crate::Account)
            .filter(|account| account.id() == refusal.constraint_account)
    }

    /// Validate the exact epoch and constraint without traversing the
    /// registries. The slot lookup is generation-checked against AccountId.
    pub fn shortage_is_fresh(&self, receipt: &ShortageReceipt, max_age: Duration) -> bool {
        let mut budget = RecordVisitBudget::new(2);
        self.shortage_is_fresh_with_budget(receipt, max_age, &mut budget)
    }

    fn shortage_is_fresh_with_budget(
        &self,
        receipt: &ShortageReceipt,
        max_age: Duration,
        budget: &mut RecordVisitBudget,
    ) -> bool {
        let visits = if receipt.refusal.constraint_slot == 0 {
            1
        } else {
            2
        };
        if receipt.issuer != self.shared.work_authority || !budget.spend(visits) {
            return false;
        }
        let account = self.constraint_from_refusal(&receipt.refusal);
        let gate = self.root().0.gate.write().unwrap();
        let coverage = &receipt.coverage;
        if !coverage.complete
            || receipt.rechecked_at.elapsed() > max_age
            || !self.preserved_coverage(coverage)
            || !self.shared.work_authority.observation_idle()
            || coverage.work_revision != self.shared.work_authority.revision()
        {
            return false;
        }
        let Some(account) = account else { return false };
        let state = account.0.ledger.lock().unwrap();
        let usable = state.version == receipt.refusal.policy_revision
            && state.revision == receipt.refusal.ledger_revision
            && self.shared.work_authority.observation_idle()
            && coverage.work_revision == self.shared.work_authority.revision()
            && self.shared.funding_authority.observation_idle()
            && coverage.funding_revision == self.shared.funding_authority.revision();
        drop(state);
        drop(gate);
        usable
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

    pub fn request_domain(
        &self,
        account: &crate::Account,
        bytes: u64,
        budget: usize,
    ) -> RequestOutcome {
        self.request_domain_inner(account, bytes, budget, false)
    }

    /// Hold original rights through first scope entry. Abandoned entry must
    /// stop the producer and return those still-unconsumed rights.
    pub fn request_domain_for_scope(
        &self,
        account: &crate::Account,
        bytes: u64,
        budget: usize,
    ) -> RequestOutcome {
        self.request_domain_inner(account, bytes, budget, true)
    }

    fn request_domain_inner(
        &self,
        account: &crate::Account,
        bytes: u64,
        budget: usize,
        first_scope: bool,
    ) -> RequestOutcome {
        // The pre-existing caller API retains no request-local cursor. Keep
        // its Work observation reusable without retaining any original request.
        let mut previous = self.shared.legacy_work_observation.lock().unwrap();
        let mut progress = DomainRequestProgress {
            work_scan: std::mem::take(&mut previous.scan),
            sample: previous.sample,
            coverage: previous.coverage.take(),
            ..DomainRequestProgress::default()
        };
        let outcome = self.domain_request_step(
            account,
            bytes,
            &mut progress,
            &mut RecordVisitBudget::new(budget),
            RequestHost::Legacy { first_scope },
        );
        *previous = LegacyWorkObservation {
            scan: progress.work_scan,
            sample: progress.sample,
            // A returned terminal decision ends the old owner's attempt.
            // New attempts must give newly dropped record handles a sweep.
            coverage: if matches!(outcome, DomainRequestStep::Pending(_)) {
                progress.coverage
            } else {
                None
            },
        };
        match outcome {
            DomainRequestStep::Granted(domain) => RequestOutcome::Granted(domain),
            DomainRequestStep::Pending(pending) => {
                RequestOutcome::SettlementPending(pending.coverage)
            }
            DomainRequestStep::SharedShortage(receipt) => RequestOutcome::SharedShortage(receipt),
            DomainRequestStep::Refused(error) => RequestOutcome::Refused(error),
        }
    }

    /// The initial in-scope submission may decide admission but never settles
    /// other producers. The original caller retains progress on deferral.
    pub fn begin_domain_request_for_scope(
        &self,
        account: &crate::Account,
        bytes: u64,
        progress: &mut DomainRequestProgress,
        budget: &mut RecordVisitBudget,
    ) -> DomainRequestStep {
        self.domain_request_step(account, bytes, progress, budget, RequestHost::Begin)
    }

    /// Advance the same request outside its synchronous Work scope.
    pub fn advance_domain_request_for_scope(
        &self,
        account: &crate::Account,
        bytes: u64,
        progress: &mut DomainRequestProgress,
        budget: &mut RecordVisitBudget,
    ) -> DomainRequestStep {
        self.domain_request_step(account, bytes, progress, budget, RequestHost::Advance)
    }

    fn domain_request_step(
        &self,
        account: &crate::Account,
        bytes: u64,
        progress: &mut DomainRequestProgress,
        budget: &mut RecordVisitBudget,
        host: RequestHost,
    ) -> DomainRequestStep {
        let mut page = SettlementPageObservation::new();
        let outcome = self.advance_request_inner(account, bytes, progress, budget, host, &mut page);
        self.shared.settlement_counters.record(host, page);
        outcome
    }

    fn advance_request_inner(
        &self,
        account: &crate::Account,
        bytes: u64,
        progress: &mut DomainRequestProgress,
        budget: &mut RecordVisitBudget,
        host: RequestHost,
        page: &mut SettlementPageObservation,
    ) -> DomainRequestStep {
        if let Err(error) = self.validate_account(account) {
            return DomainRequestStep::Refused(error);
        }
        if progress.granted {
            return DomainRequestStep::Refused(CapacityError::Invalid {
                detail: "the original request has already received funding",
            });
        }
        let first_scope = !matches!(host, RequestHost::Legacy { first_scope: false });
        let settle = !matches!(host, RequestHost::Begin);
        // Every atomic attempt reaches along the original linked ancestry.
        // Its whole path must fit before opening any of those records.
        let admission_visits = if matches!(host, RequestHost::Legacy { .. }) {
            0
        } else {
            account.0.path_len
        };
        if !budget.spend(admission_visits) {
            let mut coverage = progress
                .coverage
                .clone()
                .unwrap_or_else(|| self.shared.maintenance.lock().unwrap().receipt());
            coverage.complete = false;
            return pending(progress, coverage, SettlementNext::Scan);
        }
        let observed_activity = self.activity_version();
        let store = self.shared.record_store.store();
        let work_authority = &self.shared.work_authority;
        let original = (work_authority.clone(), account.id(), bytes, first_scope);
        if progress.original.get_or_insert_with(|| original.clone()) != &original {
            return DomainRequestStep::Refused(CapacityError::Invalid {
                detail: "settlement progress belongs to a different original request",
            });
        }
        let cached_sample = self.shared.availability.lock().unwrap().sample;
        let reusable = progress
            .sample
            .filter(|sample| self.work_sample_usable(*sample))
            .or_else(|| cached_sample.filter(|sample| self.work_sample_usable(*sample)));
        let observed = if reusable.is_none() && matches!(host, RequestHost::Advance) {
            let before = budget.visited();
            let sample = progress.work_scan.complete(store, work_authority, budget);
            page.record_visits += budget.visited() - before;
            sample
        } else {
            None
        };
        progress.sample = reusable.or(observed).or_else(|| {
            progress
                .sample
                .filter(|sample| self.work_sample_current(*sample))
        });
        // A direct constraint refusal must precede any legacy Work scan.
        let initial = account.create_requested_domain(bytes, first_scope, progress.sample);
        page.observe_attempt(&initial);
        let reason = match initial {
            RequestedDomain::Granted(domain) => {
                progress.granted = true;
                return DomainRequestStep::Granted(domain);
            }
            RequestedDomain::ObservationPending(_) => MaintenanceReason::ShortageCandidate,
            RequestedDomain::Refused(CapacityError::ShortageCandidate(ref refusal)) => {
                progress.refusal = Some(refusal.clone());
                MaintenanceReason::ShortageCandidate
            }
            RequestedDomain::Refused(CapacityError::MetadataExhausted {
                registry: MetadataRegistryLabel::FundingRecords,
                ..
            }) => MaintenanceReason::FundingRecordPressure,
            RequestedDomain::Refused(error) => return DomainRequestStep::Refused(error),
        };

        let refreshed = if matches!(host, RequestHost::Legacy { .. })
            && matches!(initial, RequestedDomain::ObservationPending(_))
        {
            let before = budget.visited();
            let sample = progress.work_scan.complete(store, work_authority, budget);
            page.record_visits += budget.visited() - before;
            if let Some(sample) = sample {
                progress.sample = Some(sample);
            }
            sample.is_some()
        } else {
            false
        };

        self.request_maintenance(reason);
        let use_prior = progress
            .coverage
            .as_ref()
            .is_some_and(|coverage| self.preserved_coverage(coverage));
        let visited_before = budget.visited();
        let mut coverage = if settle && !use_prior {
            let (coverage, sample) = self.maintain_with_budget(budget, progress.sample);
            page.record_visits += budget.visited() - visited_before;
            if let Some(sample) = sample {
                progress.sample = Some(sample);
            }
            coverage
        } else if let Some(coverage) = &progress.coverage {
            let mut coverage = coverage.clone();
            coverage.complete = false;
            coverage.waiting_for_work = false;
            self.finish_coverage(&mut coverage, progress.sample);
            coverage
        } else {
            let mut receipt = self.shared.maintenance.lock().unwrap().receipt();
            self.finish_coverage(&mut receipt, None);
            receipt
        };
        progress.coverage = Some(coverage.clone());
        if !settle
            || (!coverage.records_complete && budget.visited() == visited_before)
            || ((!use_prior || refreshed) && !budget.spend(admission_visits))
        {
            return pending(progress, coverage, SettlementNext::Scan);
        }

        // The sweep can return backing even if all Work are still active.
        // Recheck the original admission before asking for precise evidence.
        let await_observation = || {
            if coverage.waiting_for_work && self.preserved_coverage(&coverage) {
                SettlementNext::Activity {
                    observed: observed_activity,
                }
            } else {
                SettlementNext::Scan
            }
        };
        let attempt = if use_prior && !refreshed {
            initial
        } else {
            account.create_requested_domain(bytes, first_scope, progress.sample)
        };
        page.observe_attempt(&attempt);
        match attempt {
            RequestedDomain::Granted(domain) => {
                progress.granted = true;
                DomainRequestStep::Granted(domain)
            }
            RequestedDomain::ObservationPending(_) => {
                let next = await_observation();
                pending(progress, coverage, next)
            }
            RequestedDomain::Refused(CapacityError::ShortageCandidate(refusal)) => {
                if !coverage.complete {
                    progress.refusal = Some(refusal);
                    let next = await_observation();
                    return pending(progress, coverage, next);
                }
                let receipt = ShortageReceipt {
                    refusal,
                    coverage: coverage.clone(),
                    rechecked_at: Instant::now(),
                    issuer: work_authority.clone(),
                };
                let freshness_visits = if receipt.refusal.constraint_slot == 0 {
                    1
                } else {
                    2
                };
                if budget.remaining() < freshness_visits {
                    progress.refusal = Some(receipt.refusal);
                    return pending(progress, coverage, SettlementNext::Scan);
                }
                if self.shortage_is_fresh_with_budget(&receipt, Duration::MAX, budget) {
                    DomainRequestStep::SharedShortage(receipt)
                } else {
                    progress.refusal = Some(receipt.refusal);
                    progress.coverage = None;
                    coverage.complete = false;
                    pending(progress, coverage, SettlementNext::Scan)
                }
            }
            RequestedDomain::Refused(CapacityError::MetadataExhausted {
                registry: MetadataRegistryLabel::FundingRecords,
                ..
            }) if !self.record_coverage_current(&coverage) => {
                // Registry retirement raced the final check. A successor
                // sweep must cover the current records before exhaustion.
                progress.coverage = None;
                pending(progress, coverage, SettlementNext::Scan)
            }
            RequestedDomain::Refused(error) => DomainRequestStep::Refused(error),
        }
    }
}

fn pending(
    progress: &DomainRequestProgress,
    coverage: CoverageReceipt,
    next: SettlementNext,
) -> DomainRequestStep {
    DomainRequestStep::Pending(SettlementProgress {
        coverage,
        refusal: progress.refusal.clone(),
        next,
    })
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
