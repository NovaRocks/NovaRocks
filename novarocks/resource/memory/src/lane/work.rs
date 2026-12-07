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

//! Work-owned comparison amount. Backing refund retains only these facts.
use crate::error::{CapacityError, NodeQueryRefusal};
use crate::ids::AccountId;
use crate::lane::RecordRef;
use crate::node_query::{NodeQueryMemoryLimit, NodeQueryQuota};
use crate::sync::{Arc, AtomicU64, Mutex, Ordering};
use std::collections::BTreeMap;

const CLOSED: u64 = 1 << 63;
const CLEANUP_SEALED: u64 = 1 << 62;
const SLOT: u64 = 1 << 31;
const SCOPES: u64 = SLOT - 1;
const SLOTS: u64 = (CLEANUP_SEALED - 1) ^ SCOPES;
const WIDE: u64 = 1 << 62;
const COMPACT_BYTES: u64 = WIDE - 1;

const MAX_BATCH: u64 = 1024 * 1024;
const MIN_BATCH: u64 = 4 * 1024;
const RESERVE_DIVISOR: u128 = 16;
const RETURN_MULTIPLIER: u64 = 2;

#[derive(Debug)]
pub(crate) enum RecordAccounting {
    Work(WorkCommitmentRef),
    Funding {
        observer: WorkCommitmentRef,
        origin: Option<FundingOrigin>,
    },
}

#[derive(Clone, Debug)]
pub(crate) struct WorkCommitmentRef(Arc<WorkCommitment>);

#[derive(Debug)]
pub(crate) struct FundingOrigin {
    work: WorkCommitmentRef,
    live: Mutex<FundingLive>,
}

#[derive(Debug, Default)]
struct FundingLive {
    bytes: u64,
    residual: bool,
}

impl FundingOrigin {
    pub(crate) fn new(work: WorkCommitmentRef) -> Self {
        Self {
            work,
            live: Mutex::new(FundingLive::default()),
        }
    }

    pub(crate) fn change_live(&self, delta: i64) {
        if delta == 0 {
            return;
        }
        let mut live = self.live.lock().unwrap_or_else(|error| error.into_inner());
        let Some(bytes) = live.bytes.checked_add_signed(delta) else {
            self.work.get().flag_coverage();
            return;
        };
        if live.residual {
            self.work.get().change_funded_residual(delta);
        }
        live.bytes = bytes;
    }

    /// The original funding ledger loses the whole domain. The node retains
    /// the actual payload, independently of buffered observations and idle.
    pub(crate) fn transfer(&self, obligation: u64) {
        let mut live = self.live.lock().unwrap_or_else(|error| error.into_inner());
        self.work
            .get()
            .transfer_funded_residual(obligation, live.bytes);
        live.residual = true;
    }
}

/// Shared identity only. Surviving backing cannot retain the authority,
/// membership graph, or query execution state.
#[derive(Clone, Debug)]
pub(crate) struct WorkAuthority(Arc<ObservationVersions>);

impl PartialEq for WorkAuthority {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for WorkAuthority {}

#[derive(Debug, Default)]
struct ObservationVersions {
    revision: AtomicU64,
    activity: AtomicU64,
    activity_epoch: AtomicU64,
    // One count covers synchronous scopes as well as cross-thread updates.
    // A completed empty turn cannot wake itself while its blocker remains.
    in_flight: AtomicU64,
    // The source can outlive its account, but this index retains no record
    // owner, backing, or account. Reclamation removes the exact generation.
    sources: Mutex<BTreeMap<u32, RecordRef>>,
}

impl Default for WorkAuthority {
    fn default() -> Self {
        Self(Arc::new(ObservationVersions::default()))
    }
}

impl WorkAuthority {
    pub(crate) fn revision(&self) -> u64 {
        self.0.revision.load(Ordering::Acquire)
    }

    pub(crate) fn note_change(&self) {
        self.0.revision.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn activity_version(&self) -> u64 {
        self.0.activity.load(Ordering::Acquire)
    }

    pub(crate) fn activity_epoch(&self) -> u64 {
        self.0.activity_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn observation_idle(&self) -> bool {
        self.0.in_flight.load(Ordering::Acquire) == 0
    }

    pub(crate) fn source_count(&self) -> usize {
        self.0.sources.lock().unwrap().len()
    }

    pub(crate) fn next_source(&self, start: u32) -> Option<RecordRef> {
        self.0
            .sources
            .lock()
            .unwrap()
            .range(start..)
            .next()
            .map(|(_, reference)| *reference)
    }

    fn begin_activity(&self) {
        self.0.in_flight.fetch_add(1, Ordering::AcqRel);
        self.0.activity_epoch.fetch_add(1, Ordering::Release);
    }

    fn finish_activity(&self) {
        self.0.activity_epoch.fetch_add(1, Ordering::Release);
        if self.0.in_flight.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.activity.fetch_add(1, Ordering::Release);
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct WorkCommitment {
    // Compact mode shares an atomic word between the exact amount and the
    // refill fence. Exabyte-scale amounts keep their full u64 width in
    // direct mode, using an immutable compact base and a wrapping delta.
    bytes: AtomicU64,
    wide_delta: AtomicU64,
    peak: AtomicU64,
    independent_funding: AtomicU64,
    refund_revision: AtomicU64,
    coverage_faults: AtomicU64,
    authority: Option<WorkAuthority>,
    observer_only: bool,
    published: AtomicU64,
    scopes: AtomicU64,
    direct_events: AtomicU64,
    reservation: Reservation,
    query: Option<QueryWork>,
    pub(crate) decision: Mutex<WorkDecision>,
}

#[derive(Debug)]
struct QueryWork {
    quota: Arc<NodeQueryQuota>,
    account: AccountId,
    private_limit: u64,
}

#[derive(Debug, Default)]
pub(crate) struct WorkDecision {
    pub(crate) revision: u64,
    pub(crate) stopped: Option<CapacityError>,
    pub(crate) observed_private_limit: Option<ObservedWorkLimit>,
}

#[derive(Debug)]
pub(crate) struct ObservedWorkLimit {
    pub(crate) request: AccountId,
    pub(crate) checked: u64,
    pub(crate) growth: u64,
}

#[derive(Debug)]
pub(crate) enum WorkChargeRefusal {
    PrivateLimit(u64),
    NodeQuery(NodeQueryRefusal),
}

#[derive(Debug, Default)]
struct Reservation {
    limit: u64,
    slots: usize,
    batch: u64,
}

impl Reservation {
    fn new(limit: u64, slots: usize) -> Self {
        let slots = slots.max(1);
        Self {
            limit,
            slots,
            batch: Self::batch_size(limit, slots, RESERVE_DIVISOR),
        }
    }

    fn batch_size(limit: u64, slots: usize, reserve_divisor: u128) -> u64 {
        let denominator = reserve_divisor * u128::from(RETURN_MULTIPLIER) * slots as u128;
        let batch = ((u128::from(limit) / denominator) as u64).min(MAX_BATCH);
        if batch >= MIN_BATCH { batch } else { 0 }
    }
}

impl WorkCommitmentRef {
    /// The funding lane already retains a record observer. A single shared
    /// observer per authority supplies sequence freshness, without issuing
    /// a Work source or doing any Work commitment accounting.
    pub(crate) fn observation_only(authority: &WorkAuthority) -> Self {
        Self(Arc::new(WorkCommitment {
            authority: Some(authority.clone()),
            observer_only: true,
            ..WorkCommitment::default()
        }))
    }

    pub(crate) fn governed_with_reservations(
        authority: &WorkAuthority,
        limit: u64,
        slots: usize,
        query: Option<(AccountId, Arc<NodeQueryQuota>)>,
    ) -> Self {
        let reservation_limit = query.as_ref().map_or(limit, |(_, quota)| {
            limit.min(quota.limit().effective_bytes())
        });
        Self(Arc::new(WorkCommitment {
            authority: Some(authority.clone()),
            reservation: Reservation::new(reservation_limit, slots),
            query: query.map(|(account, quota)| QueryWork {
                quota,
                account,
                private_limit: limit,
            }),
            ..WorkCommitment::default()
        }))
    }

    pub(crate) fn get(&self) -> &WorkCommitment {
        &self.0
    }

    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }

    pub(crate) fn committed_bytes(&self) -> u64 {
        self.get().committed_bytes()
    }
}

impl WorkCommitment {
    pub(crate) fn node_query_limit(&self) -> Option<NodeQueryMemoryLimit> {
        self.query.as_ref().map(|query| query.quota.limit())
    }

    pub(crate) fn begin_funding_fact(&self) -> Option<FundingFact<'_>> {
        if !self.observer_only {
            return None;
        }
        let authority = self
            .authority
            .as_ref()
            .expect("funding observer has an authority");
        authority.0.in_flight.fetch_add(1, Ordering::AcqRel);
        Some(FundingFact(authority))
    }

    pub(crate) fn committed_bytes(&self) -> u64 {
        let state = self.bytes.load(Ordering::Acquire);
        let base = state & COMPACT_BYTES;
        if state & WIDE != 0 {
            base.wrapping_add(self.wide_delta.load(Ordering::Acquire))
        } else {
            base
        }
    }

    pub(crate) fn peak(&self) -> u64 {
        self.peak.load(Ordering::Acquire)
    }

    pub(crate) fn belongs_to(&self, authority: &WorkAuthority) -> bool {
        self.published.load(Ordering::Acquire) != 0
            && self
                .authority
                .as_ref()
                .is_some_and(|original| Arc::ptr_eq(&original.0, &authority.0))
    }

    pub(crate) fn publish_source(&self, reference: RecordRef) {
        let authority = self
            .authority
            .as_ref()
            .expect("Work source has an authority");
        let previous = authority
            .0
            .sources
            .lock()
            .unwrap()
            .insert(reference.index, reference);
        assert!(
            previous.is_none(),
            "Work sources require an unindexed generation"
        );
        self.published.store(1, Ordering::Release);
        self.note_observation();
    }

    pub(crate) fn forget_source(&self, reference: RecordRef) {
        if self.published.load(Ordering::Acquire) == 0 {
            return;
        }
        let authority = self
            .authority
            .as_ref()
            .expect("Work source has an authority");
        let current = authority.0.sources.lock().unwrap().remove(&reference.index);
        assert_eq!(
            current,
            Some(reference),
            "reclaim must remove the exact Work source"
        );
        self.note_observation();
    }

    pub(crate) fn note_observation(&self) {
        if let Some(authority) = &self.authority {
            authority.note_change();
        }
    }

    pub(crate) fn observation_idle(&self) -> bool {
        self.direct_events.load(Ordering::Acquire) == 0
            && self.scopes.load(Ordering::Acquire) & SCOPES == 0
    }

    pub(crate) fn begin_direct_event(&self) {
        if let Some(authority) = &self.authority {
            authority.begin_activity();
        }
        self.direct_events.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn finish_direct_event(&self) {
        self.note_observation();
        self.direct_events.fetch_sub(1, Ordering::Release);
        if let Some(authority) = &self.authority {
            authority.finish_activity();
        }
    }

    pub(crate) fn charge(
        &self,
        bytes: u64,
        limit: u64,
        request_account: AccountId,
        requested: u64,
    ) -> Result<u64, WorkChargeRefusal> {
        self.charge_checked(bytes, limit, false, request_account, requested)
    }

    pub(crate) fn check_growth(
        &self,
        bytes: u64,
        limit: u64,
        request_account: AccountId,
        requested: u64,
    ) -> Result<(), WorkChargeRefusal> {
        if let Some(query) = &self.query {
            let ledger = query
                .quota
                .ledger
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            self.check_node_query_growth(
                query,
                ledger.committed,
                bytes,
                limit,
                request_account,
                requested,
            )?;
        }
        Self::checked_charge(self.committed_bytes(), bytes, limit)
            .map(|_| ())
            .map_err(WorkChargeRefusal::PrivateLimit)
    }

    fn check_node_query_growth(
        &self,
        query: &QueryWork,
        committed: u64,
        bytes: u64,
        limit: u64,
        request_account: AccountId,
        requested: u64,
    ) -> Result<(), WorkChargeRefusal> {
        let query_room = query
            .quota
            .limit()
            .effective_bytes()
            .saturating_sub(committed);
        let work_room = limit.saturating_sub(self.committed_bytes());
        if bytes > query_room && query_room <= work_room {
            return Err(WorkChargeRefusal::NodeQuery(query.quota.refusal(
                request_account,
                requested,
                bytes,
                committed,
            )));
        }
        Ok(())
    }

    fn charge_checked(
        &self,
        bytes: u64,
        limit: u64,
        refill: bool,
        request_account: AccountId,
        requested: u64,
    ) -> Result<u64, WorkChargeRefusal> {
        let Some(query) = &self.query else {
            return self
                .charge_inner(bytes, limit, refill)
                .map_err(WorkChargeRefusal::PrivateLimit);
        };
        let mut ledger = query
            .quota
            .ledger
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.check_node_query_growth(
            query,
            ledger.committed,
            bytes,
            limit,
            request_account,
            requested,
        )?;
        let amount = self
            .charge_inner(bytes, limit, refill)
            .map_err(WorkChargeRefusal::PrivateLimit)?;
        // Every change to this Work's amount uses the shared leaf, so the
        // successful private charge cannot exceed the query room above.
        ledger.committed += bytes;
        Ok(amount)
    }

    fn charge_inner(&self, bytes: u64, limit: u64, refill: bool) -> Result<u64, u64> {
        let mut state = self.bytes.load(Ordering::Acquire);
        loop {
            let base = state & COMPACT_BYTES;
            if refill && state & (CLOSED | WIDE) != 0 {
                return Err(base);
            }
            if state & WIDE != 0 {
                let mut delta = self.wide_delta.load(Ordering::Acquire);
                loop {
                    let amount = base.wrapping_add(delta);
                    let checked = Self::checked_charge(amount, bytes, limit)?;
                    if bytes == 0 {
                        return Ok(amount);
                    }
                    match self.wide_delta.compare_exchange_weak(
                        delta,
                        delta.wrapping_add(bytes),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            self.peak.fetch_max(checked, Ordering::AcqRel);
                            return Ok(checked);
                        }
                        Err(current) => delta = current,
                    }
                }
            }
            let checked = Self::checked_charge(base, bytes, limit)?;
            if bytes == 0 {
                return Ok(base);
            }
            let becomes_wide = checked > COMPACT_BYTES;
            if refill && becomes_wide {
                return Err(checked);
            }
            let next = if becomes_wide {
                // Freeze the exact base. The independent delta starts at
                // zero, so another thread can immediately update or read the
                // full-width amount even if this thread is preempted.
                state | WIDE
            } else {
                (state & CLOSED) | checked
            };
            match self
                .bytes
                .compare_exchange_weak(state, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) if becomes_wide => state = next,
                Ok(_) => {
                    // Concurrent refunds can lower the current amount, but
                    // only successful credits contribute to the historical peak.
                    self.peak.fetch_max(checked, Ordering::AcqRel);
                    return Ok(checked);
                }
                Err(current) => state = current,
            }
        }
    }

    fn checked_charge(before: u64, bytes: u64, limit: u64) -> Result<u64, u64> {
        let checked = before.checked_add(bytes).ok_or(u64::MAX)?;
        if checked > limit {
            Err(checked)
        } else {
            Ok(checked)
        }
    }

    pub(crate) fn refund(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        if let Some(query) = &self.query {
            let mut ledger = query
                .quota
                .ledger
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            self.refund_inner(bytes);
            ledger.committed -= bytes;
        } else {
            self.refund_inner(bytes);
        }
    }

    fn transfer_funded_residual(&self, obligation: u64, live: u64) {
        let query = self
            .query
            .as_ref()
            .expect("funded node residual has an original query");
        let mut ledger = query
            .quota
            .ledger
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.refund_inner(obligation);
        ledger.committed = ledger.committed - obligation + live;
    }

    fn change_funded_residual(&self, delta: i64) {
        let query = self
            .query
            .as_ref()
            .expect("funded node residual has an original query");
        let mut ledger = query
            .quota
            .ledger
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(committed) = ledger.committed.checked_add_signed(delta) {
            ledger.committed = committed;
        } else {
            self.flag_coverage();
        }
    }

    fn refund_inner(&self, bytes: u64) {
        let mut state = self.bytes.load(Ordering::Acquire);
        loop {
            if state & WIDE != 0 {
                self.wide_delta.fetch_sub(bytes, Ordering::AcqRel);
                break;
            }
            match self.bytes.compare_exchange_weak(
                state,
                state - bytes,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(current) => state = current,
            }
        }
        // Hook paths publish a passive fact only. Waiting and rechecking the
        // original request belong to the consumer of this generation.
        self.refund_revision.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn refund_revision(&self) -> u64 {
        self.refund_revision.load(Ordering::Acquire)
    }

    pub(crate) fn add_independent_funding(&self, bytes: u64) {
        self.independent_funding.fetch_add(bytes, Ordering::AcqRel);
    }

    pub(crate) fn refund_independent_funding(&self, bytes: u64) {
        self.independent_funding.fetch_sub(bytes, Ordering::AcqRel);
        self.refund(bytes);
    }

    pub(crate) fn independent_funding_bytes(&self) -> u64 {
        self.independent_funding.load(Ordering::Acquire)
    }

    pub(crate) fn close_scopes(&self) {
        // A refill's CAS preserves this bit, and can only succeed before it
        // is set. Ordinary actual growth and refunds remain legal afterward.
        self.bytes.fetch_or(CLOSED, Ordering::AcqRel);
        self.scopes.fetch_or(CLOSED, Ordering::AcqRel);
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.bytes.load(Ordering::Acquire) & CLOSED != 0
    }

    pub(crate) fn seal_cleanup_entry(&self) -> bool {
        self.scopes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & SCOPES == 0).then_some(state | CLEANUP_SEALED)
            })
            .is_ok()
    }

    pub(crate) fn enter_scope(&self, cleanup: bool) -> Option<WorkScope<'_>> {
        let entered = self
            .scopes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & CLEANUP_SEALED == 0
                    && (cleanup || state & CLOSED == 0)
                    && state & SCOPES != SCOPES)
                    .then(|| state + 1)
            })
            .ok()
            .map(|_| {
                if let Some(authority) = &self.authority {
                    authority.begin_activity();
                }
                WorkScope(self)
            })?;
        (cleanup || !self.is_closed()).then_some(entered)
    }

    pub(crate) fn coverage_faults(&self) -> u64 {
        self.coverage_faults.load(Ordering::Acquire)
    }

    pub(crate) fn flag_coverage(&self) {
        self.coverage_faults.fetch_add(1, Ordering::Relaxed);
    }

    fn try_take_slot(&self) -> bool {
        let claimed = self
            .scopes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & CLOSED == 0
                    && state & SLOTS != SLOTS
                    && ((state & SLOTS) / SLOT) < self.reservation.slots as u64)
                    .then(|| state + SLOT)
            })
            .is_ok();
        if claimed && self.is_closed() {
            self.scopes.fetch_sub(SLOT, Ordering::Release);
            return false;
        }
        if claimed
            && let Some(query) = &self.query
            && !query.quota.take_reservation_slot()
        {
            self.scopes.fetch_sub(SLOT, Ordering::Release);
            return false;
        }
        claimed
    }

    fn try_refill(&self, bytes: u64) -> bool {
        self.charge_checked(
            bytes,
            self.reservation.limit,
            true,
            AccountId::new(0),
            bytes,
        )
        .is_ok()
    }

    pub(crate) fn record_growth(&self, bytes: u64) {
        let Some(query) = &self.query else {
            if self.charge_inner(bytes, u64::MAX, false).is_err() {
                self.flag_coverage();
            }
            return;
        };
        let mut decision = self
            .decision
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        self.record_growth_in_turn(bytes, query.account, &mut decision);
    }

    /// An actual allocation still belongs to its original Work even when it
    /// has exceeded a prospective limit. A later refund cannot erase refusal.
    pub(crate) fn record_growth_in_turn(
        &self,
        bytes: u64,
        request: AccountId,
        decision: &mut WorkDecision,
    ) -> u64 {
        if bytes == 0 {
            return self.committed_bytes();
        }
        let Some(query) = &self.query else {
            return self
                .charge_inner(bytes, u64::MAX, false)
                .expect("real Work bytes fit the process");
        };
        let mut ledger = query
            .quota
            .ledger
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let Some(next) = ledger.committed.checked_add(bytes) else {
            self.flag_coverage();
            return self.committed_bytes();
        };
        let before = self.committed_bytes();
        let Ok(amount) = self.charge_inner(bytes, u64::MAX, false) else {
            self.flag_coverage();
            return before;
        };
        let query_room = query
            .quota
            .limit()
            .effective_bytes()
            .saturating_sub(ledger.committed);
        let work_room = query.private_limit.saturating_sub(before);
        if bytes > query_room.min(work_room)
            && decision.stopped.is_none()
            && decision.observed_private_limit.is_none()
            && self.coverage_faults() == 0
        {
            self.close_scopes();
            if query_room <= work_room {
                let failure = query.quota.refusal(request, bytes, bytes, ledger.committed);
                decision.stopped = Some(CapacityError::NodeQueryLimit(failure));
            } else {
                decision.observed_private_limit = Some(ObservedWorkLimit {
                    request,
                    checked: amount,
                    growth: bytes,
                });
            }
        }
        ledger.committed = next;
        amount
    }
}

pub(crate) struct WorkScope<'a>(&'a WorkCommitment);

impl Drop for WorkScope<'_> {
    fn drop(&mut self) {
        self.0.scopes.fetch_sub(1, Ordering::Release);
        if let Some(authority) = &self.0.authority {
            authority.finish_activity();
        }
    }
}

pub(crate) struct FundingFact<'a>(&'a WorkAuthority);

impl Drop for FundingFact<'_> {
    fn drop(&mut self) {
        self.0.0.in_flight.fetch_sub(1, Ordering::Release);
    }
}

/// Local to a synchronous binding and used by a single thread. A Work scope
/// owns the right to one copy of this slot through its final return.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WorkStock {
    balance: u64,
    slot: StockSlot,
}

#[derive(Clone, Copy, Debug, Default)]
enum StockSlot {
    #[default]
    Unclaimed,
    Held,
    Direct,
}

impl WorkStock {
    pub(crate) const fn new() -> Self {
        Self {
            balance: 0,
            slot: StockSlot::Unclaimed,
        }
    }

    pub(crate) fn consume(&mut self, work: &WorkCommitment, bytes: u64) {
        let batch = work.reservation.batch;
        if bytes >= batch || work.is_closed() {
            work.record_growth(bytes);
            return;
        }
        if matches!(self.slot, StockSlot::Unclaimed) {
            self.slot = if work.try_take_slot() {
                StockSlot::Held
            } else {
                StockSlot::Direct
            };
        }
        if !matches!(self.slot, StockSlot::Held) {
            work.record_growth(bytes);
        } else if let Some(remaining) = self.balance.checked_sub(bytes) {
            self.balance = remaining;
        } else if work.try_refill(batch) {
            self.balance += batch - bytes;
        } else {
            let deficit = bytes - std::mem::take(&mut self.balance);
            work.record_growth(deficit);
        }
    }

    pub(crate) fn release(&mut self, work: &WorkCommitment, bytes: u64) {
        let batch = work.reservation.batch;
        if bytes >= batch || !matches!(self.slot, StockSlot::Held) {
            work.refund(bytes);
            return;
        }
        let limit = RETURN_MULTIPLIER * batch;
        self.balance += bytes;
        if self.balance > limit {
            work.refund(self.balance - limit);
            self.balance = limit;
        }
    }

    pub(crate) fn return_idle(&mut self, work: &WorkCommitment) {
        work.refund(std::mem::take(&mut self.balance));
    }

    pub(crate) fn finish(&mut self, work: &WorkCommitment) {
        self.return_idle(work);
        if matches!(self.slot, StockSlot::Held) {
            if let Some(query) = &work.query {
                query.quota.release_reservation_slot();
            }
            work.scopes.fetch_sub(SLOT, Ordering::Release);
        }
        *self = Self::new();
    }
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn reservation_batch_respects_integer_minimum_and_full_batch_boundaries() {
        let scaled = 16 * 2 * 64;
        assert_eq!(Reservation::new(MIN_BATCH * scaled - 1, 64).batch, 0);
        assert_eq!(Reservation::new(MIN_BATCH * scaled, 64).batch, MIN_BATCH);
        assert_eq!(
            Reservation::new(MAX_BATCH * scaled - 1, 64).batch,
            MAX_BATCH - 1
        );
        assert_eq!(Reservation::new(MAX_BATCH * scaled, 64).batch, MAX_BATCH);
        assert_eq!(Reservation::batch_size(2 << 30, 64, 16), 1 << 20);
        assert_eq!(Reservation::batch_size(2 << 30, 64, 32), 512 << 10);
    }

    #[test]
    fn slots_at_capacity_and_release_only_threads_cannot_retain_extra_stock() {
        const LIMIT: u64 = 1024 * 1024;
        const BATCH: u64 = LIMIT / (16 * 2);
        const ALLOCATION: u64 = 4096;
        let owner = WorkCommitmentRef::governed_with_reservations(
            &WorkAuthority::default(),
            LIMIT,
            1,
            None,
        );
        let work = owner.get();
        let mut first = WorkStock::new();
        let mut second = WorkStock::new();
        first.consume(work, ALLOCATION);
        second.consume(work, ALLOCATION);
        assert_eq!(work.committed_bytes(), BATCH + ALLOCATION);
        second.release(work, ALLOCATION);
        assert_eq!(second.balance, 0);
        assert_eq!(work.committed_bytes(), BATCH);
        first.finish(work);
        assert_eq!(work.committed_bytes(), ALLOCATION);
        second.release(work, ALLOCATION);
        second.finish(work);
        assert_eq!(work.committed_bytes(), 0);
    }

    #[test]
    fn wide_amount_keeps_the_full_original_funding_width() {
        let owner = WorkCommitmentRef::governed_with_reservations(
            &WorkAuthority::default(),
            u64::MAX,
            16,
            None,
        );
        let work = owner.get();
        assert_eq!(
            work.charge_inner(COMPACT_BYTES, u64::MAX, false),
            Ok(COMPACT_BYTES)
        );
        assert!(!work.try_refill(MIN_BATCH));
        assert_eq!(
            work.charge_inner(u64::MAX - COMPACT_BYTES, u64::MAX, false),
            Ok(u64::MAX)
        );
        assert_eq!(work.charge_inner(1, u64::MAX, false), Err(u64::MAX));
        work.close_scopes();
        work.refund(u64::MAX - MIN_BATCH);
        assert_eq!(work.committed_bytes(), MIN_BATCH);
        assert_eq!(work.peak(), u64::MAX);
        assert!(!work.try_refill(MIN_BATCH));
        work.refund(MIN_BATCH);
        assert_eq!(work.committed_bytes(), 0);
    }
}
