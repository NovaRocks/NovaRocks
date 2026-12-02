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
use crate::sync::{Arc, AtomicU64, Ordering};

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

#[derive(Clone, Debug)]
pub(crate) struct WorkCommitmentRef(Arc<WorkCommitment>);

/// Shared identity only. Surviving backing cannot retain the authority,
/// membership graph, or query execution state.
#[derive(Clone, Debug)]
pub(crate) struct WorkAuthority(Arc<AtomicU64>);

impl Default for WorkAuthority {
    fn default() -> Self {
        Self(Arc::new(AtomicU64::new(0)))
    }
}

impl WorkAuthority {
    pub(crate) fn revision(&self) -> u64 {
        self.0.load(Ordering::Acquire)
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
    published: AtomicU64,
    scopes: AtomicU64,
    direct_events: AtomicU64,
    reservation: Reservation,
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
    pub(crate) fn governed_with_reservations(
        authority: &WorkAuthority,
        limit: u64,
        slots: usize,
    ) -> Self {
        Self(Arc::new(WorkCommitment {
            authority: Some(authority.clone()),
            reservation: Reservation::new(limit, slots),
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
        self.0.committed_bytes()
    }
}

impl WorkCommitment {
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

    pub(crate) fn publish(&self) {
        self.published.store(1, Ordering::Release);
        self.note_observation();
    }

    pub(crate) fn note_observation(&self) {
        if let Some(authority) = &self.authority {
            authority.0.fetch_add(1, Ordering::Release);
        }
    }

    pub(crate) fn observation_idle(&self) -> bool {
        self.direct_events.load(Ordering::Acquire) == 0
            && self.scopes.load(Ordering::Acquire) & SCOPES == 0
    }

    pub(crate) fn begin_direct_event(&self) {
        self.direct_events.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn finish_direct_event(&self) {
        self.note_observation();
        self.direct_events.fetch_sub(1, Ordering::Release);
    }

    pub(crate) fn charge(&self, bytes: u64, limit: u64) -> Result<u64, u64> {
        self.charge_inner(bytes, limit, false)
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

    fn is_closed(&self) -> bool {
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
            .map(|_| WorkScope(&self.scopes))?;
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
        claimed
    }

    fn try_refill(&self, bytes: u64) -> bool {
        self.charge_inner(bytes, self.reservation.limit, true)
            .is_ok()
    }

    pub(crate) fn record_growth(&self, bytes: u64) {
        if self.charge(bytes, u64::MAX).is_err() {
            self.flag_coverage();
        }
    }
}

pub(crate) struct WorkScope<'a>(&'a AtomicU64);

impl Drop for WorkScope<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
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
        let owner =
            WorkCommitmentRef::governed_with_reservations(&WorkAuthority::default(), LIMIT, 1);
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
        let owner =
            WorkCommitmentRef::governed_with_reservations(&WorkAuthority::default(), u64::MAX, 16);
        let work = owner.get();
        assert_eq!(work.charge(COMPACT_BYTES, u64::MAX), Ok(COMPACT_BYTES));
        assert!(!work.try_refill(MIN_BATCH));
        assert_eq!(
            work.charge(u64::MAX - COMPACT_BYTES, u64::MAX),
            Ok(u64::MAX)
        );
        assert_eq!(work.charge(1, u64::MAX), Err(u64::MAX));
        work.close_scopes();
        work.refund(u64::MAX - MIN_BATCH);
        assert_eq!(work.committed_bytes(), MIN_BATCH);
        assert_eq!(work.peak(), u64::MAX);
        assert!(!work.try_refill(MIN_BATCH));
        work.refund(MIN_BATCH);
        assert_eq!(work.committed_bytes(), 0);
    }
}
