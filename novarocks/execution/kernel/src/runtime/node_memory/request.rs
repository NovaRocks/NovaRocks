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

use super::{
    MemoryNotification, MemoryWaitHolder, MemoryWaitOwner, MemoryWaitPhase, MemoryWaitRegistration,
    NodeMemory, PoolMemoryWait, SettlementWait, WaitingConstraint,
};
use crate::runtime::observable::Observable;
use crate::runtime::task::ExecutionFailure;
use novarocks_memory::{
    Account, CapacityError, DomainRequestProgress, DomainRequestStep, FundingDomain, FundingScope,
    MemoryAuthority, MemoryScope, PooledFundingDomain, PooledFundingError, PrepaidMemoryError,
    RecordVisitBudget, SettlementNext, SettlementProgress, ShortageReceipt,
};
use std::sync::{Arc, Mutex, Weak};

pub enum FundingAttempt<A> {
    Granted(A),
    Pending(SettlementProgress),
    SharedShortage(ShortageReceipt),
    Refused(CapacityError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FundingAttemptPhase {
    Initial,
    Settlement,
}

/// The original funding author manages this operation and any returned
/// authorization. Dropping an unused authorization must withdraw only this
/// request's rights.
pub trait FundingOperation: Send + 'static {
    type Authorization: Send + 'static;

    fn requested_growth(&self) -> u64;

    fn attempt(
        &mut self,
        authority: &MemoryAuthority,
        work: &Account,
        budget: &mut RecordVisitBudget,
        phase: FundingAttemptPhase,
    ) -> FundingAttempt<Self::Authorization>;

    fn attempt_pooled(
        &mut self,
        _scope: &MemoryScope,
    ) -> Option<Result<Self::Authorization, PooledFundingError>> {
        None
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FundingRequestFailure {
    Refused(CapacityError),
    PooledRefusal(ExecutionFailure),
    SharedShortage(ShortageReceipt),
}

impl std::fmt::Display for FundingRequestFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(cause) => cause.fmt(f),
            Self::PooledRefusal(cause) => cause.fmt(f),
            Self::SharedShortage(receipt) => write!(
                f,
                "memory request remains short at {} after settlement",
                receipt.refusal.constraint_account,
            ),
        }
    }
}

impl std::error::Error for FundingRequestFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Refused(cause) => Some(cause),
            Self::PooledRefusal(cause) => Some(cause),
            Self::SharedShortage(_) => None,
        }
    }
}

impl novarocks_failure_types::FailureProjection for FundingRequestFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        match self {
            Self::Refused(cause) => {
                novarocks_memory_failure::CapacityFailureProjection::new(cause).failure_fact()
            }
            Self::PooledRefusal(cause) => cause.failure_fact(),
            Self::SharedShortage(receipt) => {
                novarocks_memory_failure::ShortageFailureProjection::new(receipt).failure_fact()
            }
        }
    }
}

impl From<FundingRequestFailure> for crate::runtime::task::ExecutionFailure {
    fn from(cause: FundingRequestFailure) -> Self {
        match cause {
            FundingRequestFailure::PooledRefusal(cause) => cause,
            other => Self::from_domain(other),
        }
    }
}

#[derive(Clone)]
pub enum FundingRequestStatus {
    /// The original host can run another settlement page.
    Continue,
    /// Subscribe to all notifications, then recheck all sampled generations.
    Waiting {
        availability: MemoryNotification,
        activity: Option<MemoryNotification>,
        constraint: Option<MemoryNotification>,
    },
    /// The original host can take the result once from its request.
    Ready,
    Withdrawn,
}

impl FundingRequestStatus {
    pub fn is_runnable(&self) -> bool {
        match self {
            Self::Continue | Self::Ready => true,
            Self::Waiting {
                availability,
                activity,
                constraint,
            } => {
                availability.is_ready()
                    || activity.as_ref().is_some_and(MemoryNotification::is_ready)
                    || constraint
                        .as_ref()
                        .is_some_and(MemoryNotification::is_ready)
            }
            Self::Withdrawn => false,
        }
    }
}

pub struct NewDomainRequest {
    bytes: u64,
    progress: DomainRequestProgress,
}

impl NewDomainRequest {
    pub fn new(bytes: u64) -> Self {
        Self {
            bytes,
            progress: DomainRequestProgress::default(),
        }
    }
}

impl FundingOperation for NewDomainRequest {
    type Authorization = NewDomainAuthorization;

    fn requested_growth(&self) -> u64 {
        self.bytes
    }

    fn attempt(
        &mut self,
        authority: &MemoryAuthority,
        work: &Account,
        budget: &mut RecordVisitBudget,
        phase: FundingAttemptPhase,
    ) -> FundingAttempt<Self::Authorization> {
        let result = match phase {
            FundingAttemptPhase::Initial => authority.begin_domain_request_for_scope(
                work,
                self.bytes,
                &mut self.progress,
                budget,
            ),
            FundingAttemptPhase::Settlement => authority.advance_domain_request_for_scope(
                work,
                self.bytes,
                &mut self.progress,
                budget,
            ),
        };
        match result {
            DomainRequestStep::Granted(domain) => FundingAttempt::Granted(NewDomainAuthorization {
                legacy: Some(domain),
                pooled: None,
            }),
            DomainRequestStep::Pending(pending) => FundingAttempt::Pending(pending),
            DomainRequestStep::SharedShortage(receipt) => FundingAttempt::SharedShortage(receipt),
            DomainRequestStep::Refused(cause) => FundingAttempt::Refused(cause),
        }
    }

    fn attempt_pooled(
        &mut self,
        scope: &MemoryScope,
    ) -> Option<Result<Self::Authorization, PooledFundingError>> {
        Some(
            PooledFundingDomain::open(scope, "KernelBacking", self.bytes).map(|domain| {
                NewDomainAuthorization {
                    legacy: None,
                    pooled: Some(domain),
                }
            }),
        )
    }
}

/// Retains the first-scope right until the original holder consumes it.
pub struct NewDomainAuthorization {
    legacy: Option<FundingDomain>,
    pooled: Option<PooledFundingDomain>,
}

impl NewDomainAuthorization {
    pub fn domain_id(&self) -> u64 {
        self.domain().id()
    }

    fn domain(&self) -> &FundingDomain {
        self.legacy.as_ref().expect("unconsumed legacy domain")
    }

    pub fn activate(
        mut self,
        stock_bytes: u64,
    ) -> Result<(FundingDomain, FundingScope), CapacityError> {
        let scope = self.domain().activate(stock_bytes)?;
        Ok((self.legacy.take().expect("activated legacy domain"), scope))
    }

    pub fn into_pooled(mut self) -> Option<PooledFundingDomain> {
        self.pooled.take()
    }
}

impl Drop for NewDomainAuthorization {
    fn drop(&mut self) {
        if let Some(domain) = self.legacy.take() {
            domain
                .stop_producing()
                .expect("unconsumed new domain has no active writer or external bound");
        }
    }
}

type FundingResult<A> = Result<A, FundingRequestFailure>;

struct RequestState<O: FundingOperation> {
    operation: O,
    status: FundingRequestStatus,
    started: bool,
    registration: Option<MemoryWaitRegistration>,
    constraint: Option<WaitingConstraint>,
    pool_wait: Option<PoolMemoryWait>,
    result: Option<FundingResult<O::Authorization>>,
}

struct Request<O: FundingOperation> {
    node: Arc<NodeMemory>,
    owner: RequestOwner,
    holder: MemoryWaitHolder,
    ready: Arc<Observable>,
    state: Mutex<RequestState<O>>,
}

enum RequestOwner {
    Account(Account),
    Scope(MemoryScope),
}

impl RequestOwner {
    fn diagnostic_identity(&self) -> MemoryWaitOwner {
        match self {
            Self::Account(account) => MemoryWaitOwner::Account(account.id()),
            Self::Scope(scope) => MemoryWaitOwner::Query(scope.query().id()),
        }
    }
}

/// Original holder's single-use slot. Schedulers only borrow it to continue
/// the attempt and cannot claim the authorization.
pub struct FundingRequest<O: FundingOperation>(Arc<Request<O>>);

impl<O: FundingOperation> FundingRequest<O> {
    pub fn new(
        node: Arc<NodeMemory>,
        work: Account,
        holder: MemoryWaitHolder,
        operation: O,
    ) -> Result<Self, CapacityError> {
        node.authority.validate_account(&work)?;
        Ok(Self::from_owner(
            node,
            RequestOwner::Account(work),
            holder,
            operation,
        ))
    }

    pub fn new_pooled(
        node: Arc<NodeMemory>,
        scope: MemoryScope,
        holder: MemoryWaitHolder,
        operation: O,
    ) -> Result<Self, CapacityError> {
        let owns_pool = node
            .pool
            .lock()
            .expect("node memory pool lock")
            .as_ref()
            .is_some_and(|availability| availability.owns(scope.query().pool()));
        if !owns_pool {
            return Err(CapacityError::Invalid {
                detail: "funding request's Task belongs to a different memory pool",
            });
        }
        Ok(Self::from_owner(
            node,
            RequestOwner::Scope(scope),
            holder,
            operation,
        ))
    }

    fn from_owner(
        node: Arc<NodeMemory>,
        owner: RequestOwner,
        holder: MemoryWaitHolder,
        operation: O,
    ) -> Self {
        Self(Arc::new(Request {
            node,
            owner,
            holder,
            ready: Arc::new(Observable::new()),
            state: Mutex::new(RequestState {
                operation,
                status: FundingRequestStatus::Continue,
                started: false,
                registration: None,
                constraint: None,
                pool_wait: None,
                result: None,
            }),
        }))
    }

    /// The async host drives this method outside any active Work scope.
    pub fn advance(&self, budget: &mut RecordVisitBudget) -> FundingRequestStatus {
        self.0.advance(Some(budget), false)
    }

    pub fn advance_pooled(&self) -> FundingRequestStatus {
        self.0.advance(None, false)
    }

    pub fn take_result(&self) -> Option<Result<O::Authorization, FundingRequestFailure>> {
        let mut state = self.0.state.lock().expect("original funding request lock");
        let result = state.result.take()?;
        state.status = FundingRequestStatus::Withdrawn;
        Some(result)
    }

    pub fn withdraw(&self) {
        self.0.withdraw();
    }

    pub(crate) fn original_work(&self) -> Option<&Account> {
        match &self.0.owner {
            RequestOwner::Account(work) => Some(work),
            RequestOwner::Scope(_) => None,
        }
    }

    pub(crate) fn original_memory(&self) -> Option<&MemoryScope> {
        match &self.0.owner {
            RequestOwner::Account(_) => None,
            RequestOwner::Scope(scope) => Some(scope),
        }
    }

    pub(crate) fn belongs_to(&self, node: &Arc<NodeMemory>) -> bool {
        Arc::ptr_eq(&self.0.node, node)
    }

    pub(crate) fn holder(&self) -> MemoryWaitHolder {
        self.0.holder
    }

    pub(crate) fn begin_driver_attempt(
        &self,
        budget: Option<&mut RecordVisitBudget>,
    ) -> FundingRequestStatus {
        self.0.advance(budget, true)
    }

    pub(crate) fn driver_handle(&self) -> Weak<dyn DriverFundingRequest> {
        let request: Arc<dyn DriverFundingRequest> = self.0.clone();
        Arc::downgrade(&request)
    }

    pub(crate) fn watch_result(&self) -> MemoryNotification {
        MemoryNotification::new(&self.0.ready)
    }
}

impl<O: FundingOperation> Drop for FundingRequest<O> {
    fn drop(&mut self) {
        self.withdraw();
    }
}

pub(crate) trait DriverFundingRequest: Send + Sync {
    fn status(&self) -> FundingRequestStatus;
    fn advance_outside(&self, budget: Option<&mut RecordVisitBudget>) -> FundingRequestStatus;
    fn uses_legacy_ledger(&self) -> bool;
    fn holder(&self) -> MemoryWaitHolder;
    fn withdraw(&self);
}

impl<O: FundingOperation> DriverFundingRequest for Request<O> {
    fn status(&self) -> FundingRequestStatus {
        self.state
            .lock()
            .expect("original funding request lock")
            .observed_status()
    }

    fn advance_outside(&self, budget: Option<&mut RecordVisitBudget>) -> FundingRequestStatus {
        self.advance(budget, false)
    }

    fn uses_legacy_ledger(&self) -> bool {
        matches!(&self.owner, RequestOwner::Account(_))
    }

    fn holder(&self) -> MemoryWaitHolder {
        self.holder
    }

    fn withdraw(&self) {
        let result = {
            let mut state = self.state.lock().expect("original funding request lock");
            if matches!(state.status, FundingRequestStatus::Withdrawn) {
                return;
            }
            state.constraint = None;
            state.registration = None;
            state.pool_wait = None;
            state.status = FundingRequestStatus::Withdrawn;
            state.result.take()
        };
        drop(result);
        self.ready.notify_observers();
        if self.uses_legacy_ledger() {
            self.node.publish();
        }
    }
}

impl<O: FundingOperation> Request<O> {
    fn advance(
        &self,
        budget: Option<&mut RecordVisitBudget>,
        only_first: bool,
    ) -> FundingRequestStatus {
        let mut state = self.state.lock().expect("original funding request lock");
        let observed = state.observed_status();
        if (state.started && only_first)
            || !observed.is_runnable()
            || matches!(observed, FundingRequestStatus::Ready)
        {
            return observed;
        }
        state.started = true;
        let work = match &self.owner {
            RequestOwner::Account(work) => work,
            RequestOwner::Scope(scope) => {
                self.advance_pool(scope, &mut state);
                let status = state.observed_status();
                drop(state);
                if matches!(status, FundingRequestStatus::Ready) {
                    self.ready.notify_observers();
                }
                return status;
            }
        };
        let Some(budget) = budget else {
            state.set_ready(Err(FundingRequestFailure::Refused(
                CapacityError::Invalid {
                    detail: "legacy memory request has no settlement budget",
                },
            )));
            drop(state);
            self.ready.notify_observers();
            return FundingRequestStatus::Ready;
        };
        let node = &self.node;
        let availability = node.watch_availability();
        let availability_version = node.authority.availability_version();
        let activity = node.activity.bookmark();

        let phase = if only_first {
            FundingAttemptPhase::Initial
        } else {
            FundingAttemptPhase::Settlement
        };
        // Keep one visit available for the bounded post-install check of
        // a newly discovered constraint. The attempt spends only what it uses.
        let reserve = usize::from(!only_first && budget.remaining() > 1);
        let attempt = budget.with_reserved(reserve, |admission| {
            state
                .operation
                .attempt(&node.authority, work, admission, phase)
        });
        match attempt {
            FundingAttempt::Granted(authorization) => {
                state.set_ready(Ok(authorization));
            }
            FundingAttempt::Refused(cause) => {
                state.set_ready(Err(FundingRequestFailure::Refused(cause)));
            }
            FundingAttempt::Pending(pending) => {
                let (next, wait_for_activity) = match pending.next {
                    SettlementNext::Scan => (SettlementWait::Scanning, None),
                    SettlementNext::Activity { observed } => {
                        (SettlementWait::Activity, Some(observed))
                    }
                };
                let constraint = pending
                    .refusal
                    .as_ref()
                    .and_then(|refusal| self.constraint_watch(work, refusal, budget));
                let status = if wait_for_activity
                    .is_none_or(|observed| node.authority.activity_version() != observed)
                    || node.authority.availability_version() != availability_version
                    || constraint.as_ref().is_some_and(|wait| wait.stale)
                {
                    FundingRequestStatus::Continue
                } else {
                    FundingRequestStatus::Waiting {
                        availability,
                        activity: Some(activity),
                        constraint: constraint.as_ref().map(|wait| wait.notification.clone()),
                    }
                };
                state.register(
                    self,
                    MemoryWaitPhase::Settling {
                        coverage: pending.coverage,
                        refusal: pending.refusal,
                        next,
                    },
                );
                state.constraint = constraint;
                state.status = status;
            }
            FundingAttempt::SharedShortage(receipt) if node.gate().enforcement_enabled => {
                let constraint = self.constraint_watch(work, &receipt.refusal, budget);
                state.status = if node.authority.availability_version() != availability_version
                    || constraint.as_ref().is_some_and(|wait| wait.stale)
                {
                    FundingRequestStatus::Continue
                } else {
                    FundingRequestStatus::Waiting {
                        availability,
                        activity: None,
                        constraint: constraint.as_ref().map(|wait| wait.notification.clone()),
                    }
                };
                state.register(
                    self,
                    MemoryWaitPhase::Shortage {
                        receipt,
                        availability_version,
                    },
                );
                state.constraint = constraint;
            }
            FundingAttempt::SharedShortage(receipt) => {
                state.set_ready(Err(FundingRequestFailure::SharedShortage(receipt)));
            }
        }
        let status = state.status.clone();
        drop(state);
        if matches!(status, FundingRequestStatus::Ready) {
            self.ready.notify_observers();
        }
        if !only_first {
            node.publish();
        }
        status
    }

    fn advance_pool(&self, scope: &MemoryScope, state: &mut RequestState<O>) {
        let Some(wait) = self.node.watch_pool_decrease() else {
            state.set_ready(Err(FundingRequestFailure::Refused(
                CapacityError::Invalid {
                    detail: "memory pool request has no installed notifier",
                },
            )));
            return;
        };
        let Some(attempt) = state.operation.attempt_pooled(scope) else {
            state.set_ready(Err(FundingRequestFailure::Refused(
                CapacityError::Invalid {
                    detail: "original funding operation cannot obtain pool backing",
                },
            )));
            return;
        };
        match attempt {
            Ok(authorization) => state.set_ready(Ok(authorization)),
            Err(PooledFundingError::Credit(PrepaidMemoryError::PoolFull)) => {
                state.register(
                    self,
                    MemoryWaitPhase::Pool {
                        decrease_version: wait.decrease_version(),
                    },
                );
                state.status = if wait.has_decreased() {
                    FundingRequestStatus::Continue
                } else {
                    FundingRequestStatus::Waiting {
                        availability: wait.notification(),
                        activity: None,
                        constraint: None,
                    }
                };
                state.pool_wait = Some(wait);
            }
            Err(cause) => state.set_ready(Err(FundingRequestFailure::PooledRefusal(
                ExecutionFailure::pooled_memory_refusal(scope, cause),
            ))),
        }
    }

    fn constraint_watch(
        &self,
        work: &Account,
        refusal: &novarocks_memory::Refusal,
        budget: &mut RecordVisitBudget,
    ) -> Option<WaitingConstraint> {
        (refusal.constraint_kind != novarocks_memory::ConstraintKind::ProcessCapacity)
            .then(|| self.node.watch_constraint(work, refusal, budget))
    }
}

impl<O: FundingOperation> RequestState<O> {
    fn observed_status(&self) -> FundingRequestStatus {
        if matches!(self.status, FundingRequestStatus::Waiting { .. })
            && self
                .pool_wait
                .as_ref()
                .is_some_and(PoolMemoryWait::has_decreased)
        {
            FundingRequestStatus::Continue
        } else {
            self.status.clone()
        }
    }

    fn set_ready(&mut self, result: FundingResult<O::Authorization>) {
        self.result = Some(result);
        self.registration = None;
        self.constraint = None;
        self.pool_wait = None;
        self.status = FundingRequestStatus::Ready;
    }

    fn register(&mut self, request: &Request<O>, phase: MemoryWaitPhase) {
        match &mut self.registration {
            Some(registration) => registration.update(phase),
            None => {
                self.registration = Some(request.node.register_memory_wait(
                    request.owner.diagnostic_identity(),
                    request.holder,
                    Some(self.operation.requested_growth()),
                    phase,
                ));
            }
        }
    }
}
