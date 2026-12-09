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
    MemoryNotification, MemoryWaitHolder, MemoryWaitPhase, MemoryWaitRegistration, NodeMemory,
    SettlementWait, WaitingConstraint,
};
use crate::runtime::observable::Observable;
use novarocks_memory::{
    Account, CapacityError, DomainRequestProgress, DomainRequestStep, FundingDomain, FundingScope,
    MemoryAuthority, RecordVisitBudget, SettlementNext, SettlementProgress, ShortageReceipt,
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
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FundingRequestFailure {
    Refused(CapacityError),
    SharedShortage(ShortageReceipt),
}

impl std::fmt::Display for FundingRequestFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(cause) => cause.fmt(f),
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
            Self::SharedShortage(receipt) => {
                novarocks_memory_failure::ShortageFailureProjection::new(receipt).failure_fact()
            }
        }
    }
}

impl From<FundingRequestFailure> for crate::runtime::task::ExecutionFailure {
    fn from(cause: FundingRequestFailure) -> Self {
        Self::from_domain(cause)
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
            DomainRequestStep::Granted(domain) => {
                FundingAttempt::Granted(NewDomainAuthorization(Some(domain)))
            }
            DomainRequestStep::Pending(pending) => FundingAttempt::Pending(pending),
            DomainRequestStep::SharedShortage(receipt) => FundingAttempt::SharedShortage(receipt),
            DomainRequestStep::Refused(cause) => FundingAttempt::Refused(cause),
        }
    }
}

/// Retains the first-scope right until it can be used in the original Work.
pub struct NewDomainAuthorization(Option<FundingDomain>);

impl NewDomainAuthorization {
    pub fn domain_id(&self) -> u64 {
        self.domain().id()
    }

    fn domain(&self) -> &FundingDomain {
        self.0.as_ref().expect("unconsumed new domain")
    }

    pub fn activate(
        mut self,
        stock_bytes: u64,
    ) -> Result<(FundingDomain, FundingScope), CapacityError> {
        let scope = self.domain().activate(stock_bytes)?;
        Ok((self.0.take().expect("activated new domain"), scope))
    }
}

impl Drop for NewDomainAuthorization {
    fn drop(&mut self) {
        if let Some(domain) = self.0.take() {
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
    result: Option<FundingResult<O::Authorization>>,
}

struct Request<O: FundingOperation> {
    node: Arc<NodeMemory>,
    work: Account,
    holder: MemoryWaitHolder,
    ready: Arc<Observable>,
    state: Mutex<RequestState<O>>,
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
        Ok(Self(Arc::new(Request {
            node,
            work,
            holder,
            ready: Arc::new(Observable::new()),
            state: Mutex::new(RequestState {
                operation,
                status: FundingRequestStatus::Continue,
                started: false,
                registration: None,
                constraint: None,
                result: None,
            }),
        })))
    }

    /// The async host drives this method outside any active Work scope.
    pub fn advance(&self, budget: &mut RecordVisitBudget) -> FundingRequestStatus {
        self.0.advance(budget, false)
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

    pub(crate) fn original_work(&self) -> &Account {
        &self.0.work
    }

    pub(crate) fn belongs_to(&self, node: &Arc<NodeMemory>) -> bool {
        Arc::ptr_eq(&self.0.node, node)
    }

    pub(crate) fn holder(&self) -> MemoryWaitHolder {
        self.0.holder
    }

    pub(crate) fn begin_driver_attempt(
        &self,
        budget: &mut RecordVisitBudget,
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
    fn advance_outside(&self, budget: &mut RecordVisitBudget) -> FundingRequestStatus;
    fn holder(&self) -> MemoryWaitHolder;
    fn withdraw(&self);
}

impl<O: FundingOperation> DriverFundingRequest for Request<O> {
    fn status(&self) -> FundingRequestStatus {
        self.state
            .lock()
            .expect("original funding request lock")
            .status
            .clone()
    }

    fn advance_outside(&self, budget: &mut RecordVisitBudget) -> FundingRequestStatus {
        self.advance(budget, false)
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
            state.status = FundingRequestStatus::Withdrawn;
            state.result.take()
        };
        drop(result);
        self.ready.notify_observers();
        self.node.publish();
    }
}

impl<O: FundingOperation> Request<O> {
    fn advance(&self, budget: &mut RecordVisitBudget, only_first: bool) -> FundingRequestStatus {
        let mut state = self.state.lock().expect("original funding request lock");
        if (state.started && only_first)
            || !state.status.is_runnable()
            || matches!(state.status, FundingRequestStatus::Ready)
        {
            return state.status.clone();
        }
        state.started = true;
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
                .attempt(&node.authority, &self.work, admission, phase)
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
                    .and_then(|refusal| self.constraint_watch(refusal, budget));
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
                let constraint = self.constraint_watch(&receipt.refusal, budget);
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

    fn constraint_watch(
        &self,
        refusal: &novarocks_memory::Refusal,
        budget: &mut RecordVisitBudget,
    ) -> Option<WaitingConstraint> {
        (refusal.constraint_kind != novarocks_memory::ConstraintKind::ProcessCapacity)
            .then(|| self.node.watch_constraint(&self.work, refusal, budget))
    }
}

impl<O: FundingOperation> RequestState<O> {
    fn set_ready(&mut self, result: FundingResult<O::Authorization>) {
        self.result = Some(result);
        self.registration = None;
        self.constraint = None;
        self.status = FundingRequestStatus::Ready;
    }

    fn register(&mut self, request: &Request<O>, phase: MemoryWaitPhase) {
        match &mut self.registration {
            Some(registration) => registration.update(phase),
            None => {
                self.registration = Some(request.node.register_wait(
                    request.work.id(),
                    request.holder,
                    Some(self.operation.requested_growth()),
                    phase,
                ));
            }
        }
    }
}
