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

//! The original Work decision over ordinary and funded commitment.
use super::Account;
use crate::error::{
    CapacityError, ConstraintKind, FundingAdmissionError, MetadataRegistryLabel, Refusal,
};
use crate::ids::{AccountId, PolicyVersion};
use crate::lane::work::{WorkChargeRefusal, WorkCommitmentRef, WorkDecision};
use crate::lane::{RecordOwner, RecordRef, RecordRegion, RecordStorePin, ResponsibilityClass};
use crate::node_query::{NodeQueryMemoryLimit, NodeQueryQuota};
use crate::policy::LimitDimension;
use crate::sync::{Arc, Mutex, Ordering};
use std::num::NonZeroU64;

// Design: ADR-0282 (docs/adr/ADR-0282-be-query-memory-is-decided-by-the-original-work.md)
#[derive(Debug)]
pub(crate) struct WorkBudget {
    // This cell survives through the final ordinary backing refund.
    commitment: WorkCommitmentRef,
    ordinary: Mutex<Option<RecordOwner>>,
    ordinary_ref: RecordRef,
    limit: NonZeroU64,
}

pub(crate) struct WorkBudgetConfig {
    pub(crate) limit: NonZeroU64,
    pub(crate) quota: Option<Arc<NodeQueryQuota>>,
}

impl WorkBudget {
    pub(crate) fn new(
        id: AccountId,
        shared: &crate::authority::Shared,
        config: WorkBudgetConfig,
    ) -> Result<Self, CapacityError> {
        let WorkBudgetConfig { limit, quota } = config;
        let commitment = WorkCommitmentRef::governed(
            &shared.work_authority,
            limit.get(),
            quota.map(|quota| (id, quota)),
        );
        let (start, end) = shared
            .record_store
            .store()
            .region_bounds(RecordRegion::Observation);
        let ordinary = shared
            .record_store
            .acquire(
                id.get(),
                ResponsibilityClass::Query,
                RecordRegion::Observation,
            )
            .map_err(|_| CapacityError::MetadataExhausted {
                registry: MetadataRegistryLabel::ObservationRecords,
                limit: u64::from(end - start),
            })?;
        // SAFETY: the original owner just obtained this generation and is
        // the only possible accessor until the Work becomes available.
        unsafe { ordinary.record().install_work(commitment.clone()) };
        Ok(Self {
            commitment,
            ordinary_ref: ordinary.reference(),
            ordinary: Mutex::new(Some(ordinary)),
            limit,
        })
    }

    fn refusal(
        &self,
        owner: &Account,
        request: AccountId,
        decision: &WorkDecision,
        checked: u64,
        requested: u64,
        growth: u64,
    ) -> CapacityError {
        CapacityError::QueryLimit(Refusal {
            request_account: request,
            constraint_account: owner.id(),
            constraint_kind: if request == owner.id() {
                ConstraintKind::AccountPolicy
            } else {
                ConstraintKind::AncestorPolicy
            },
            dimension: Some(LimitDimension::Work),
            requested,
            required_growth: growth,
            ledger_revision: decision.revision,
            limit: self.limit.get(),
            committed: checked,
            policy_revision: PolicyVersion::new(1),
            capacity_revision: owner.0.shared.capacity_revision.load(Ordering::Acquire),
            constraint_slot: owner.0.slot.load(Ordering::Acquire) as usize,
        })
    }

    #[cfg(not(loom))]
    fn needs_scope_failure(&self) -> bool {
        let commitment = self.commitment.get();
        commitment.is_closed() || commitment.coverage_faults() != 0
    }

    #[cfg(not(loom))]
    fn scope_failure(&self, owner: &Account) -> WorkPublicationError {
        let result = self.can_produce(owner, &mut self.commitment.get().decision.lock().unwrap());
        result
            .err()
            .unwrap_or(CapacityError::Closed {
                account: owner.id(),
            })
            .into()
    }

    fn can_produce(&self, owner: &Account, leaf: &mut WorkDecision) -> Result<(), CapacityError> {
        self.resolve_observed_private_limit(owner, leaf);
        if let Some(error) = &leaf.stopped {
            return Err(error.clone());
        }
        if self.commitment.get().coverage_faults() != 0 {
            let error = CapacityError::Invalid {
                detail: "ordinary Work attribution did not cover backing growth",
            };
            self.stop(leaf, error.clone());
            return Err(error);
        }
        Ok(())
    }

    fn resolve_observed_private_limit(&self, owner: &Account, leaf: &mut WorkDecision) {
        if let Some(observed) = leaf.observed_private_limit.take() {
            let error = self.refusal(
                owner,
                observed.request,
                leaf,
                observed.checked,
                0,
                observed.growth,
            );
            self.stop(leaf, error);
        }
    }

    fn stop(&self, leaf: &mut WorkDecision, error: CapacityError) {
        self.commitment.get().close_scopes();
        leaf.stopped.get_or_insert(error);
    }

    pub(crate) fn seal_cleanup_entry(&self) -> bool {
        self.commitment.get().seal_cleanup_entry()
    }

    pub(crate) fn publish_source(&self) {
        self.commitment.get().publish_source(self.ordinary_ref);
    }

    pub(crate) fn node_query_origin(&self) -> Option<WorkCommitmentRef> {
        self.commitment
            .get()
            .node_query_limit()
            .map(|_| self.commitment.clone())
    }

    pub(crate) fn mark_retired(&self) {
        if let Some(ordinary) = self.ordinary.lock().unwrap().take() {
            ordinary.record().set_class(ResponsibilityClass::Residual);
        }
    }

    /// Funded qualification is reversible until this point. Reject only this
    /// operation and leave the original funded ledger untouched.
    pub(crate) fn authorize_funded(
        &self,
        owner: &Account,
        request: AccountId,
        requested: u64,
        growth: u64,
    ) -> Result<(), FundingAdmissionError> {
        let mut leaf = self.commitment.get().decision.lock().unwrap();
        self.authorize_growth(owner, request, requested, growth, &mut leaf)
    }

    pub(crate) fn check_funded_attempt(
        &self,
        owner: &Account,
        request: AccountId,
        requested: u64,
        growth: u64,
    ) -> Result<(), FundingAdmissionError> {
        let work = self.commitment.get();
        let mut leaf = work.decision.lock().unwrap();
        self.can_produce(owner, &mut leaf)
            .map_err(FundingAdmissionError::Failed)?;
        if growth == 0 {
            return Ok(());
        }
        work.check_growth(growth, self.limit.get(), request, requested)
            .map_err(|error| {
                FundingAdmissionError::Declined(match error {
                    WorkChargeRefusal::PrivateLimit(checked) => {
                        self.refusal(owner, request, &leaf, checked, requested, growth)
                    }
                    WorkChargeRefusal::NodeQuery(refusal) => CapacityError::NodeQueryLimit(refusal),
                })
            })
    }

    fn authorize_growth(
        &self,
        owner: &Account,
        request: AccountId,
        requested: u64,
        growth: u64,
        leaf: &mut WorkDecision,
    ) -> Result<(), FundingAdmissionError> {
        self.can_produce(owner, leaf)
            .map_err(FundingAdmissionError::Failed)?;
        if growth != 0 {
            self.commitment
                .get()
                .charge(growth, self.limit.get(), request, requested)
                .map_err(|error| {
                    FundingAdmissionError::Declined(match error {
                        WorkChargeRefusal::PrivateLimit(checked) => {
                            self.refusal(owner, request, leaf, checked, requested, growth)
                        }
                        WorkChargeRefusal::NodeQuery(refusal) => {
                            CapacityError::NodeQueryLimit(refusal)
                        }
                    })
                })?;
            leaf.revision += 1;
        }
        Ok(())
    }

    fn authorize_independent_funding(
        &self,
        owner: &Account,
        bytes: u64,
        first_backing: bool,
    ) -> Result<(), CapacityError> {
        let mut leaf = self.commitment.get().decision.lock().unwrap();
        self.can_produce(owner, &mut leaf)?;
        if bytes == 0 {
            return Ok(());
        }
        // The leaf excludes the Work stop until this published credit pins
        // the same source that will later account for the last refund.
        let record = owner
            .0
            .shared
            .record_store
            .store()
            .resolve(self.ordinary_ref)
            .expect("producing Work has its original attribution record");
        let commitment = self.commitment.get();
        commitment.begin_direct_event();
        let authorized = self.authorize_growth(owner, owner.id(), bytes, bytes, &mut leaf);
        if authorized.is_ok() {
            commitment.add_independent_funding(bytes);
            record.adjust_work_credit_pin(i64::from(first_backing));
        }
        commitment.finish_direct_event();
        authorized.map_err(FundingAdmissionError::into_cause)
    }

    /// Successful physical work is accounted before deciding whether another
    /// step is eligible. The first terminal observation stays stable.
    pub(crate) fn settle_funded(
        &self,
        owner: &Account,
        request: AccountId,
        old: u64,
        new: u64,
    ) -> Option<CapacityError> {
        let commitment = self.commitment.get();
        let mut leaf = commitment.decision.lock().unwrap();
        let checked = if new >= old {
            commitment.record_growth_in_turn(new - old, request, &mut leaf)
        } else {
            commitment.refund(old - new);
            commitment.committed_bytes()
        };
        leaf.revision += u64::from(old != new);
        if self.can_produce(owner, &mut leaf).is_ok() && checked > self.limit.get() {
            let error = self.refusal(owner, request, &leaf, checked, 0, new.saturating_sub(old));
            self.stop(&mut leaf, error);
        }
        leaf.stopped.clone()
    }

    pub(crate) fn refund_funded(&self, bytes: u64) {
        self.commitment.get().refund(bytes);
    }

    pub(crate) fn close(&self, owner: &Account) {
        let mut leaf = self.commitment.get().decision.lock().unwrap();
        self.resolve_observed_private_limit(owner, &mut leaf);
        self.stop(
            &mut leaf,
            CapacityError::Closed {
                account: owner.id(),
            },
        );
    }

    pub(crate) fn terminal_failure(&self, owner: &Account) -> Option<CapacityError> {
        let mut leaf = self.commitment.get().decision.lock().unwrap();
        self.resolve_observed_private_limit(owner, &mut leaf);
        leaf.stopped.clone()
    }

    pub(crate) fn committed_bytes(&self) -> u64 {
        self.commitment.committed_bytes()
    }

    fn peak_committed_bytes(&self) -> u64 {
        self.commitment.get().peak()
    }

    fn check_publication(&self, owner: &Account) -> Result<(), CapacityError> {
        let mut leaf = self.commitment.get().decision.lock().unwrap();
        self.can_produce(owner, &mut leaf)?;
        let checked = self.commitment.committed_bytes();
        if checked > self.limit.get() {
            let error = self.refusal(owner, owner.id(), &leaf, checked, 0, 0);
            self.stop(&mut leaf, error.clone());
            return Err(error);
        }
        Ok(())
    }
}

/// Typed outcome at an original ordinary-publication boundary.
#[cfg(not(loom))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum WorkPublicationError {
    Capacity(CapacityError),
    BindingUnavailable,
}
#[cfg(not(loom))]
impl std::fmt::Display for WorkPublicationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Capacity(error) => error.fmt(f),
            Self::BindingUnavailable => f.write_str("ordinary Work scope cannot be installed"),
        }
    }
}
#[cfg(not(loom))]
impl std::error::Error for WorkPublicationError {}

#[cfg(not(loom))]
impl From<CapacityError> for WorkPublicationError {
    fn from(error: CapacityError) -> Self {
        Self::Capacity(error)
    }
}
/// One independent, already-backed original obligation. The caller keeps it
/// with the physical holder; this receipt cannot obtain shared funding.
#[must_use]
pub struct WorkBackingCredit(BackingCharge);

enum BackingCharge {
    Legacy(LegacyBackingCredit),
    Pool {
        credit: crate::PrepaidMemory,
        scope: crate::MemoryScope,
    },
}

struct LegacyBackingCredit {
    origin: WorkCommitmentRef,
    record_store: RecordStorePin,
    source: RecordRef,
    bytes: u64,
}

impl WorkBackingCredit {
    /// The window author has already prepared actual backing. This credit
    /// counts only that backing under the original named memory scope.
    pub fn for_scope(
        scope: &crate::MemoryScope,
        bytes: u64,
    ) -> Result<Self, crate::PrepaidMemoryError> {
        let credit = scope.try_prepaid(bytes)?;
        Ok(Self(BackingCharge::Pool {
            credit,
            scope: scope.clone(),
        }))
    }

    pub fn bytes(&self) -> u64 {
        match &self.0 {
            BackingCharge::Legacy(credit) => credit.bytes,
            BackingCharge::Pool { credit, .. } => credit.bytes(),
        }
    }

    /// Extend the same original backing account's credit.
    pub fn try_grow(&mut self, account: &Account, bytes: u64) -> Result<(), CapacityError> {
        let BackingCharge::Legacy(credit) = &mut self.0 else {
            return Err(CapacityError::Invalid {
                detail: "pool backing credit has no Work account",
            });
        };
        let work = account.0.work.as_ref().ok_or(CapacityError::Invalid {
            detail: "account does not own a governed Work decision",
        })?;
        if !credit.origin.same_origin(&work.commitment) {
            return Err(CapacityError::Invalid {
                detail: "backing credit belongs to a different Work",
            });
        }
        let total = credit
            .bytes
            .checked_add(bytes)
            .ok_or(CapacityError::Invalid {
                detail: "backing credit growth exceeds funding width",
            })?;
        work.authorize_independent_funding(account, bytes, credit.bytes == 0)?;
        credit.bytes = total;
        Ok(())
    }

    /// Extend a pool envelope by its newly admitted physical backing.
    pub fn try_grow_pooled(&mut self, bytes: u64) -> Result<(), crate::PrepaidMemoryError> {
        let BackingCharge::Pool { credit, scope } = &mut self.0 else {
            panic!("legacy Work backing credit has no pool scope");
        };
        let addition = scope.try_prepaid(bytes)?;
        credit.merge(addition);
        Ok(())
    }

    /// A real reduction returns only the unused part of the original grant.
    pub fn shrink_to(&mut self, bytes: u64) {
        let current = self.bytes();
        assert!(
            bytes <= current,
            "a backing credit cannot grow during shrink"
        );
        match &mut self.0 {
            BackingCharge::Legacy(credit) => credit.shrink_to(bytes),
            BackingCharge::Pool { credit, .. } => credit.refund(current - bytes),
        }
    }
}

impl LegacyBackingCredit {
    fn shrink_to(&mut self, bytes: u64) {
        let refund = self.bytes - bytes;
        if refund == 0 {
            return;
        }
        let record = self
            .record_store
            .store()
            .resolve(self.source)
            .expect("live credit pins its original Work record");
        let work = self.origin.get();
        work.begin_direct_event();
        work.refund_independent_funding(refund);
        record.adjust_work_credit_pin(-i64::from(bytes == 0));
        work.finish_direct_event();
        self.bytes = bytes;
    }
}

impl Drop for LegacyBackingCredit {
    fn drop(&mut self) {
        self.shrink_to(0);
    }
}

impl std::fmt::Debug for WorkBackingCredit {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WorkBackingCredit")
            .field("bytes", &self.bytes())
            .finish_non_exhaustive()
    }
}

/// Attribution for an operation whose original caller still owns actual exit.
/// This binding cannot start new production or authorize a publication.
#[cfg(not(loom))]
#[derive(Clone)]
pub struct WorkCleanupBinding(Account);

#[cfg(not(loom))]
impl WorkCleanupBinding {
    pub fn run<T>(&self, run: impl FnOnce() -> T) -> Result<T, WorkPublicationError> {
        let work = self.0.require_work_budget()?;
        let _scope = work
            .commitment
            .get()
            .enter_scope(true)
            .ok_or(CapacityError::Closed {
                account: self.0.id(),
            })?;
        crate::attribution::tls::with_work(work.ordinary_ref, work.commitment.get(), true, run)
    }
}

impl Account {
    pub(crate) fn check_optional_funding(&self) -> Result<(), FundingAdmissionError> {
        let work = self
            .require_work_budget()
            .map_err(FundingAdmissionError::Failed)?;
        let mut leaf = work.commitment.get().decision.lock().unwrap();
        work.can_produce(self, &mut leaf)
            .map_err(FundingAdmissionError::Failed)
    }

    /// Checks the frozen Work limit after the original backing authority has
    /// prepared its own credit. Neither parent's pool nor ledger is locked.
    pub fn reserve_already_funded(&self, bytes: u64) -> Result<WorkBackingCredit, CapacityError> {
        let work = self.0.work.as_ref().ok_or(CapacityError::Invalid {
            detail: "account does not own a governed Work decision",
        })?;
        work.authorize_independent_funding(self, bytes, true)?;
        Ok(WorkBackingCredit(BackingCharge::Legacy(
            LegacyBackingCredit {
                origin: work.commitment.clone(),
                record_store: self.0.shared.record_store.clone(),
                source: work.ordinary_ref,
                bytes,
            },
        )))
    }

    pub fn work_limit_bytes(&self) -> Option<u64> {
        self.0.work.as_ref().map(|work| work.limit.get())
    }

    pub fn node_query_memory_limit(&self) -> Option<NodeQueryMemoryLimit> {
        self.0.work.as_ref()?.commitment.get().node_query_limit()
    }

    pub fn work_committed_bytes(&self) -> Option<u64> {
        self.0.work.as_ref().map(WorkBudget::committed_bytes)
    }

    /// Passive progress fact for a parked request. An advanced generation
    /// allows a fresh admission attempt and does not grant capacity.
    pub fn work_refund_revision(&self) -> Option<u64> {
        self.0
            .work
            .as_ref()
            .map(|work| work.commitment.get().refund_revision())
    }

    pub fn work_peak_committed_bytes(&self) -> Option<u64> {
        self.0.work.as_ref().map(WorkBudget::peak_committed_bytes)
    }

    /// The portion of the Work limit funded outside the shared ledger.
    pub fn work_independent_funding_bytes(&self) -> Option<u64> {
        self.0
            .work
            .as_ref()
            .map(|work| work.commitment.get().independent_funding_bytes())
    }

    pub fn work_terminal_failure(&self) -> Option<CapacityError> {
        self.0.work.as_ref()?.terminal_failure(self)
    }

    fn require_work_budget(&self) -> Result<&WorkBudget, CapacityError> {
        self.0.work.as_ref().ok_or(CapacityError::Invalid {
            detail: "account does not own a governed Work decision",
        })
    }

    /// Checks the original Work at a safe point or before first visibility.
    pub fn check_work_publication(&self) -> Result<(), CapacityError> {
        let work = self.require_work_budget()?;
        work.check_publication(self)
    }

    /// Authorize a known allocator request inside this Work's ordinary scope.
    /// The callback performs one allocation of `layout` through the global
    /// attribution wrapper and reports whether it succeeded. An allocator
    /// rejection returns the unused payment.
    /// Untagged layouts retain the existing process-level attribution policy.
    #[cfg(not(loom))]
    pub fn run_prepaid_allocation(
        &self,
        layout: std::alloc::Layout,
        allocate: impl FnOnce() -> bool,
    ) -> Result<(), WorkPublicationError> {
        let work = self.require_work_budget()?;
        if work.commitment.get().node_query_limit().is_none()
            || !crate::attribution::band::is_tagged(layout.size())
        {
            allocate();
            return Ok(());
        }
        let bytes = crate::attribution::band::tagged_layout(layout)
            .ok_or(CapacityError::Invalid {
                detail: "tagged Work allocation layout exceeds address space",
            })?
            .size() as u64;
        crate::attribution::tls::run_prepaid_allocation(
            work.ordinary_ref,
            work.commitment.get(),
            layout,
            bytes,
            || {
                work.authorize_funded(self, self.id(), bytes, bytes)
                    .map_err(FundingAdmissionError::into_cause)
            },
            allocate,
        )
    }

    #[cfg(not(loom))]
    pub fn run_work_scope<T>(&self, run: impl FnOnce() -> T) -> Result<T, WorkPublicationError> {
        self.run_work_scope_with_growth(run)
            .map(|(result, _)| result)
    }

    /// Runs with the original Work binding and reports the signed ordinary
    /// allocation delta attributable to this synchronous scope.
    #[cfg(not(loom))]
    pub fn run_work_scope_with_growth<T>(
        &self,
        run: impl FnOnce() -> T,
    ) -> Result<(T, ScopeGrowth), WorkPublicationError> {
        let work = self.require_work_budget()?;
        let nested = crate::attribution::tls::active_work_net(work.ordinary_ref, false)?.is_some();
        let _scope = if nested {
            if work.needs_scope_failure() {
                return Err(work.scope_failure(self));
            }
            None
        } else {
            work.can_produce(self, &mut work.commitment.get().decision.lock().unwrap())?;
            Some(work.commitment.get().enter_scope(false).ok_or_else(|| {
                work.terminal_failure(self)
                    .unwrap_or(CapacityError::Closed { account: self.id() })
            })?)
        };
        // This scope or the outer scope keeps retirement from releasing the
        // original source until its synchronous TLS binding has left.
        let result = crate::attribution::tls::with_work_growth(
            work.ordinary_ref,
            work.commitment.get(),
            false,
            run,
        )?;
        if work.commitment.get().node_query_limit().is_some()
            && work.commitment.get().is_closed()
            && let Some(error @ (CapacityError::NodeQueryLimit(_) | CapacityError::QueryLimit(_))) =
                work.terminal_failure(self)
        {
            return Err(error.into());
        }
        Ok(result)
    }

    /// Runs synchronous Work with a thread-local view of its step boundaries.
    #[cfg(not(loom))]
    pub fn run_work_scope_with_boundaries<T>(
        &self,
        run: impl FnOnce(&mut ActiveWorkScope<'_>) -> T,
    ) -> Result<(T, ScopeGrowth), WorkPublicationError> {
        let work = self.require_work_budget()?;
        self.run_work_scope_with_growth(|| {
            let mut scope = ActiveWorkScope {
                account: self,
                work,
                net_bytes: active_scope_net(work),
                settlement_pages: crate::attribution::tls::settlement_pages(),
                _thread: std::marker::PhantomData,
            };
            run(&mut scope)
        })
    }

    #[cfg(not(loom))]
    pub fn work_cleanup_binding(&self) -> Result<WorkCleanupBinding, CapacityError> {
        let work = self.require_work_budget()?;
        work.can_produce(self, &mut work.commitment.get().decision.lock().unwrap())?;
        Ok(WorkCleanupBinding(self.clone()))
    }
}

#[cfg(not(loom))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScopeGrowth(i128);

#[cfg(not(loom))]
impl ScopeGrowth {
    pub(crate) const fn new(net_bytes: i128) -> Self {
        Self(net_bytes)
    }

    pub const fn net_bytes(self) -> i128 {
        self.0
    }
}

/// A non-transferable view of the synchronous ordinary Work binding.
#[cfg(not(loom))]
pub struct ActiveWorkScope<'a> {
    account: &'a Account,
    work: &'a WorkBudget,
    net_bytes: i128,
    settlement_pages: u64,
    _thread: std::marker::PhantomData<*mut ()>,
}

/// The state of the bound Work and changes since the last sampled step.
#[cfg(not(loom))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StepBoundary {
    pub closed: bool,
    pub segment_growth: ScopeGrowth,
    pub settlement_pages: u64,
}

#[cfg(not(loom))]
impl ActiveWorkScope<'_> {
    /// Samples the binding and moves its local baselines without publishing.
    pub fn boundary(&mut self) -> StepBoundary {
        let net_bytes = active_scope_net(self.work);
        let settlement_pages = crate::attribution::tls::settlement_pages();
        StepBoundary {
            closed: self.work.needs_scope_failure(),
            segment_growth: ScopeGrowth::new(
                net_bytes - std::mem::replace(&mut self.net_bytes, net_bytes),
            ),
            settlement_pages: settlement_pages
                - std::mem::replace(&mut self.settlement_pages, settlement_pages),
        }
    }

    /// Resolves the original failure after a boundary reports that Work closed.
    pub fn failure(&self) -> WorkPublicationError {
        self.work.scope_failure(self.account)
    }
}

#[cfg(not(loom))]
fn active_scope_net(work: &WorkBudget) -> i128 {
    crate::attribution::tls::active_work_net(work.ordinary_ref, false)
        .expect("active Work scope retains TLS")
        .expect("step boundary belongs to the bound ordinary Work")
}

#[cfg(all(test, not(loom)))]
mod tests;
