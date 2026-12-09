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

//! Redeems an existing pool charge for physical allocations. The stable
//! allocation record can settle a late free after the domain's owner exits.

use crate::lane::{
    CoverageError, RecordOwner, RecordRef, RecordRegion, RecordStorePin, ResponsibilityClass,
    work::{FundingOrigin, RecordAccounting},
};
use crate::query_pool::RecordRoute;
use crate::sync::{Arc, AtomicI64, AtomicU64, Mutex, Ordering};
use crate::{MemoryScope, PrepaidMemory, PrepaidMemoryError};

const CLOSED: u64 = 1 << 63;

#[derive(Debug)]
pub(crate) struct PoolFundingOrigin {
    route: Arc<RecordRoute>,
    remaining: AtomicI64,
    writers: AtomicU64,
}

impl PoolFundingOrigin {
    fn new(route: Arc<RecordRoute>) -> Self {
        Self {
            route,
            remaining: AtomicI64::new(0),
            writers: AtomicU64::new(0),
        }
    }

    pub(crate) fn change_live(&self, delta: i64) {
        let entered = self
            .writers
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |state| {
                (state & CLOSED == 0).then(|| state + 1)
            });
        if entered.is_err() {
            self.route.report(delta);
            return;
        }
        let before = self.remaining.fetch_sub(delta, Ordering::AcqRel);
        let after = before - delta;
        // Paid bytes are redeemed without a second charge. If a producer
        // exceeds its declared peak, ownership of the extra real backing
        // still needs to be recorded before the writer rejects its result.
        let uncovered_delta = before.min(0) - after.min(0);
        if uncovered_delta != 0 {
            self.route.report(uncovered_delta);
        }
        self.writers.fetch_sub(1, Ordering::AcqRel);
    }

    fn seal_entry(&self) {
        self.writers.fetch_or(CLOSED, Ordering::AcqRel);
    }

    fn close(&self) {
        self.seal_entry();
        while self.writers.load(Ordering::Acquire) != CLOSED {
            #[cfg(loom)]
            loom::thread::yield_now();
            #[cfg(not(loom))]
            std::thread::yield_now();
        }
    }

    fn remaining(&self) -> i64 {
        self.remaining.load(Ordering::Acquire)
    }

    fn issue(&self, bytes: u64) {
        self.remaining.fetch_add(bytes as i64, Ordering::AcqRel);
    }

    fn take_idle(&self, keep: u64) -> u64 {
        let mut before = self.remaining();
        loop {
            if before <= 0 || before as u64 <= keep {
                return 0;
            }
            let after = keep as i64;
            match self.remaining.compare_exchange_weak(
                before,
                after,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return (before - after) as u64,
                Err(actual) => before = actual,
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PooledFundingError {
    Credit(PrepaidMemoryError),
    Coverage(CoverageError),
    Closed,
    WriterActive,
    UnfundedBacking { bytes: u64 },
}

impl std::fmt::Display for PooledFundingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Credit(PrepaidMemoryError::PoolFull) => {
                formatter.write_str("memory pool cannot currently grant the requested backing")
            }
            Self::Credit(PrepaidMemoryError::QueryLimit {
                requested, limit, ..
            }) => write!(
                formatter,
                "memory request of {requested} bytes exceeds the query limit of {limit} bytes"
            ),
            Self::Coverage(error) => write!(formatter, "prepaid attribution failed: {error:?}"),
            Self::Closed => formatter.write_str("prepaid domain has stopped producing"),
            Self::WriterActive => formatter.write_str("prepaid domain already has a writer"),
            Self::UnfundedBacking { bytes } => write!(
                formatter,
                "prepaid domain produced {bytes} bytes beyond its granted backing"
            ),
        }
    }
}

impl std::error::Error for PooledFundingError {}

impl From<PrepaidMemoryError> for PooledFundingError {
    fn from(error: PrepaidMemoryError) -> Self {
        Self::Credit(error)
    }
}

impl From<CoverageError> for PooledFundingError {
    fn from(error: CoverageError) -> Self {
        Self::Coverage(error)
    }
}

#[derive(Debug)]
struct FundingState {
    credit: Option<PrepaidMemory>,
    active: bool,
    sealed: bool,
}

#[derive(Debug)]
struct PooledDomain {
    record: Arc<RecordOwner>,
    origin: Arc<FundingOrigin>,
    state: Mutex<FundingState>,
    scope: MemoryScope,
}

impl PooledDomain {
    fn origin(&self) -> &PoolFundingOrigin {
        match &*self.origin {
            FundingOrigin::Pool(origin) => origin,
            FundingOrigin::Legacy { .. } => unreachable!("pooled domain installs a pool origin"),
        }
    }
}

impl Drop for PooledDomain {
    fn drop(&mut self) {
        self.origin().close();
        let idle = self.origin().take_idle(0);
        if let Some(mut credit) = self.state.get_mut().unwrap().credit.take() {
            credit.refund(idle);
            // The remaining actual backing is refunded by its physical frees.
            // The domain scope's drop transfers it from Query to residual.
            credit.disarm();
        }
        let record = self.record.record();
        record.stop();
        record.set_class(ResponsibilityClass::Residual);
    }
}

/// One paid set of reusable backing rights. The domain serializes admission
/// and has at most one original physical producer, but frees may arrive from
/// any thread.
#[derive(Clone, Debug)]
pub struct PooledFundingDomain(Arc<PooledDomain>);

impl PooledFundingDomain {
    #[cfg(not(loom))]
    pub fn open(
        owner: &MemoryScope,
        name: &'static str,
        initial: u64,
    ) -> Result<Self, PooledFundingError> {
        Self::open_in(owner, name, initial, &RecordStorePin::Global)
    }

    pub(crate) fn open_in(
        owner: &MemoryScope,
        name: &'static str,
        initial: u64,
        store: &RecordStorePin,
    ) -> Result<Self, PooledFundingError> {
        let scope = owner.open_child(name)?;
        let record = Arc::new(store.acquire(
            owner.query().id().low(),
            ResponsibilityClass::Query,
            RecordRegion::Funding,
        )?);
        let origin = Arc::new(FundingOrigin::Pool(PoolFundingOrigin::new(
            scope.prepaid_reporter(),
        )));
        // SAFETY: no allocation has seen this record generation yet.
        unsafe {
            record
                .record()
                .install_accounting(Arc::new(RecordAccounting::Prepaid(origin.clone())));
        }
        let domain = Self(Arc::new(PooledDomain {
            record,
            origin,
            state: Mutex::new(FundingState {
                credit: None,
                active: false,
                sealed: false,
            }),
            scope,
        }));
        // All storage needed for a usable domain was prepared before applying
        // for a pool grant. The success path only installs the original credit.
        let credit = domain.0.scope.try_prepaid(initial)?;
        domain.0.origin().issue(credit.bytes());
        domain.0.state.lock().unwrap().credit = Some(credit);
        Ok(domain)
    }

    #[cfg(all(test, loom))]
    pub(crate) fn seal_physical_reports_for_model(&self) {
        self.0.origin().seal_entry();
    }

    pub fn record_ref(&self) -> RecordRef {
        self.0.record.reference()
    }

    pub fn memory_scope(&self) -> &MemoryScope {
        &self.0.scope
    }

    pub fn prepay(&self, bytes: u64) -> Result<PooledFundingTurn<'_>, PooledFundingError> {
        let mut state = self.0.state.lock().unwrap();
        if state.sealed {
            return Err(PooledFundingError::Closed);
        }
        if state.active {
            return Err(PooledFundingError::WriterActive);
        }

        let available = self.0.origin().remaining();
        if available < 0 {
            return Err(PooledFundingError::UnfundedBacking {
                bytes: available.unsigned_abs(),
            });
        }
        let additional = bytes.saturating_sub(available as u64);
        if additional > 0 {
            let credit = self.0.scope.try_prepaid(additional)?;
            self.0.origin().issue(additional);
            state.credit.as_mut().unwrap().merge(credit);
        }
        state.active = true;
        Ok(PooledFundingTurn(self))
    }

    /// Returns rights in excess of exact live allocations. A racing free may
    /// make other rights reusable and may be followed by another trim.
    pub fn trim_idle(&self) {
        let mut state = self.0.state.lock().unwrap();
        if !state.active {
            let idle = self.0.origin().take_idle(0);
            state.credit.as_mut().unwrap().refund(idle);
        }
    }

    pub fn seal(&self) -> Result<u64, PooledFundingError> {
        let mut state = self.0.state.lock().unwrap();
        if state.active {
            return Err(PooledFundingError::WriterActive);
        }
        state.sealed = true;
        let remaining = self.0.origin().remaining();
        let idle = self.0.origin().take_idle(0);
        let credit = state.credit.as_mut().unwrap();
        credit.refund(idle);
        if remaining < 0 {
            return Err(PooledFundingError::UnfundedBacking {
                bytes: remaining.unsigned_abs(),
            });
        }
        Ok(credit.bytes())
    }

    #[cfg(not(loom))]
    pub fn explicit_owner(&self) -> crate::attribution::explicit::ExplicitOwner {
        crate::attribution::explicit::ExplicitOwner::for_prepaid(self.0.record.clone())
    }
}

/// Prepaid writer borrows the domain's rights for one synchronous operation.
#[must_use]
pub struct PooledFundingTurn<'a>(&'a PooledFundingDomain);

impl PooledFundingTurn<'_> {
    pub fn check_funded(&self) -> Result<(), PooledFundingError> {
        let remaining = self.0.0.origin().remaining();
        if remaining < 0 {
            return Err(PooledFundingError::UnfundedBacking {
                bytes: remaining.unsigned_abs(),
            });
        }
        Ok(())
    }

    #[cfg(not(loom))]
    pub fn run<T>(&self, body: impl FnOnce() -> T) -> Result<T, PooledFundingError> {
        self.0
            .explicit_owner()
            .try_run_precredited(body)
            .ok_or(PooledFundingError::Coverage(
                CoverageError::BindingUnavailable,
            ))
    }
}

impl Drop for PooledFundingTurn<'_> {
    fn drop(&mut self) {
        self.0.0.state.lock().unwrap().active = false;
    }
}
