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
use crate::domain::pooled::PoolFundingOrigin;
use crate::error::CapacityError;
use crate::sync::{Arc, AtomicU64, Mutex, Ordering};

const CLOSED: u64 = 1 << 63;
const CLEANUP_SEALED: u64 = 1 << 62;
const SCOPES: u64 = CLEANUP_SEALED - 1;
const WIDE: u64 = 1 << 62;
const COMPACT_BYTES: u64 = WIDE - 1;

#[derive(Debug)]
pub(crate) enum RecordAccounting {
    Live(Arc<crate::query_pool::RecordRoute>),
    Prepaid(Arc<PoolFundingOrigin>),
    Work(WorkCommitmentRef),
}

#[derive(Clone, Debug)]
pub(crate) struct WorkCommitmentRef(Arc<WorkCommitment>);

/// Shared identity only. Surviving backing cannot retain the authority,
/// membership graph, or query execution state.
#[derive(Clone, Debug)]
pub(crate) struct WorkAuthority(Arc<ObservationVersions>);

#[derive(Debug, Default)]
struct ObservationVersions {
    activity: AtomicU64,
    activity_epoch: AtomicU64,
    // One count covers synchronous scopes as well as cross-thread updates.
    // A completed empty turn cannot wake itself while its blocker remains.
    in_flight: AtomicU64,
}

impl Default for WorkAuthority {
    fn default() -> Self {
        Self(Arc::new(ObservationVersions::default()))
    }
}

impl WorkAuthority {
    pub(crate) fn activity_version(&self) -> u64 {
        self.0.activity.load(Ordering::Acquire)
    }

    pub(crate) fn activity_epoch(&self) -> u64 {
        self.0.activity_epoch.load(Ordering::Acquire)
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
    // Compact mode stores the amount next to the closed flag.
    // Exabyte-scale amounts keep their full u64 width in
    // direct mode, using an immutable compact base and a wrapping delta.
    bytes: AtomicU64,
    wide_delta: AtomicU64,
    peak: AtomicU64,
    refund_revision: AtomicU64,
    coverage_faults: AtomicU64,
    authority: Option<WorkAuthority>,
    scopes: AtomicU64,
    pub(crate) decision: Mutex<WorkDecision>,
}

#[derive(Debug, Default)]
pub(crate) struct WorkDecision {
    pub(crate) revision: u64,
    pub(crate) stopped: Option<CapacityError>,
}

impl WorkCommitmentRef {
    pub(crate) fn governed(authority: &WorkAuthority) -> Self {
        Self(Arc::new(WorkCommitment {
            authority: Some(authority.clone()),
            ..WorkCommitment::default()
        }))
    }

    pub(crate) fn get(&self) -> &WorkCommitment {
        &self.0
    }

    pub(crate) fn committed_bytes(&self) -> u64 {
        self.get().committed_bytes()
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

    pub(crate) fn begin_direct_event(&self) {
        if let Some(authority) = &self.authority {
            authority.begin_activity();
        }
    }

    pub(crate) fn finish_direct_event(&self) {
        if let Some(authority) = &self.authority {
            authority.finish_activity();
        }
    }

    pub(crate) fn charge(&self, bytes: u64, limit: u64) -> Result<u64, u64> {
        let mut state = self.bytes.load(Ordering::Acquire);
        loop {
            let base = state & COMPACT_BYTES;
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

    pub(crate) fn close_scopes(&self) {
        // Actual growth and refunds can still arrive from existing scopes.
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

    pub(crate) fn record_growth(&self, bytes: u64) {
        if self.charge(bytes, u64::MAX).is_err() {
            self.flag_coverage();
        }
    }

    /// Account successful physical work before the original admission checks it.
    pub(crate) fn record_growth_in_turn(&self, bytes: u64) -> u64 {
        if bytes == 0 {
            return self.committed_bytes();
        }
        self.charge(bytes, u64::MAX)
            .expect("real Work bytes fit the process")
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

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn wide_amount_keeps_the_full_original_funding_width() {
        let owner = WorkCommitmentRef::governed(&WorkAuthority::default());
        let work = owner.get();
        assert_eq!(work.charge(COMPACT_BYTES, u64::MAX), Ok(COMPACT_BYTES));
        assert_eq!(
            work.charge(u64::MAX - COMPACT_BYTES, u64::MAX),
            Ok(u64::MAX)
        );
        assert_eq!(work.charge(1, u64::MAX), Err(u64::MAX));
        work.close_scopes();
        let remaining = 4096;
        work.refund(u64::MAX - remaining);
        assert_eq!(work.committed_bytes(), remaining);
        assert_eq!(work.peak(), u64::MAX);
        work.refund(remaining);
        assert_eq!(work.committed_bytes(), 0);
    }
}
