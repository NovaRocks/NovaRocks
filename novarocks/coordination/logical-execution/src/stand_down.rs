// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Header dispatch and cleanup share one record per original participation.
//! Closure acknowledges that no new work can enter. Local exit is observed separately.
use crate::input::RegistryParticipationConvergence;
use novarocks_coordination_types::AttemptIssueSettlement as Dispatch;
use novarocks_coordination_types::{
    ABORT_RETRY_BACKOFF, AttemptActionId, AttemptActivationIdentity, MonotonicInstant,
    OperationIds,
    logical_port::{AbortIssueSettlement, AbortWorkerClosure},
};
use novarocks_execution_types::{
    AbortCause, AbortParticipation, OperationOutcome, ParticipationRef, TaskOperationId,
};
use novarocks_execution_types::{OperationKind, OperationWaitCaps};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParticipationStandDownCause {
    LogicalExecutionCancelled,
    LogicalExecutionFailed,
}

impl ParticipationStandDownCause {
    const fn abort_cause(self) -> AbortCause {
        match self {
            Self::LogicalExecutionCancelled | Self::LogicalExecutionFailed => {
                AbortCause::QueryFailed
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StandDownMode {
    SuccessfulCleanup,
    Abort(ParticipationStandDownCause),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ParticipationClosureState {
    NoRemoteResponsibility,
    AbortPending,
    AbortFailed,
    Aborting,
    Releasing,
    TerminalRetained,
    Gone,
    ClosureAcknowledged,
    WorkerProcessReplaced,
    RemoteTrackingEnded,
}

impl ParticipationClosureState {
    pub const fn closure_confirmed(self) -> bool {
        matches!(
            self,
            Self::NoRemoteResponsibility
                | Self::ClosureAcknowledged
                | Self::Aborting
                | Self::Releasing
                | Self::TerminalRetained
                | Self::Gone
                | Self::WorkerProcessReplaced
        )
    }

    const fn tracking_complete(self) -> bool {
        self.closure_confirmed() || matches!(self, Self::RemoteTrackingEnded)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AbortParticipationIssueState {
    AwaitingSettlement,
    DefinitelyUnsent,
    TransportUnknown,
    WorkerSettled,
    FailedClosed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct AbortParticipationIssueIdentity {
    pub activation: AttemptActivationIdentity,
    pub operation_id: TaskOperationId,
    pub participation: ParticipationRef,
    pub cause: ParticipationStandDownCause,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ParticipationStandDownSnapshot {
    pub closure: ParticipationClosureState,
    pub identity: Option<AbortParticipationIssueIdentity>,
    pub issue_state: Option<AbortParticipationIssueState>,
    pub current_action: Option<AttemptActionId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ParticipationStandDownError {
    ActivationExecutionMismatch,
    UnknownParticipation,
    StandDownAlreadyStarted,
    StandDownNotStarted,
    WrongState,
    IdentityMismatch,
    UnknownAction,
    ConflictingWorkerSettlement,
    InvalidWorkerSettlement,
    ClosureRegression,
}

impl fmt::Display for ParticipationStandDownError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ActivationExecutionMismatch => {
                "stand-down activation and participation name different executions"
            }
            Self::UnknownParticipation => "stand-down names an unknown participation",
            Self::StandDownAlreadyStarted => "participation stand-down was already started",
            Self::StandDownNotStarted => "participation stand-down has not started",
            Self::WrongState => "stand-down action is illegal in the current state",
            Self::IdentityMismatch => "settlement does not match the original operation",
            Self::UnknownAction => "settlement names an unissued action",
            Self::ConflictingWorkerSettlement => {
                "Abort issue received conflicting Worker closure branches"
            }
            Self::InvalidWorkerSettlement => {
                "Abort Worker outcome does not prove participation closure"
            }
            Self::ClosureRegression => "participation closure observation regressed",
        })
    }
}

impl std::error::Error for ParticipationStandDownError {}

impl novarocks_execution_types::failure::FailureProjection for ParticipationStandDownError {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureReason, domain,
        };
        let (class, code) = match self {
            Self::ActivationExecutionMismatch
            | Self::UnknownParticipation
            | Self::IdentityMismatch => (FailureClass::Invariant, 84),
            Self::StandDownNotStarted | Self::WrongState => (FailureClass::Control, 85),
            Self::StandDownAlreadyStarted => (FailureClass::Control, 86),
            Self::UnknownAction => (FailureClass::Invariant, 87),
            Self::ConflictingWorkerSettlement
            | Self::InvalidWorkerSettlement
            | Self::ClosureRegression => (FailureClass::Invariant, 88),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerBranch {
    Aborting,
    Releasing,
}

#[derive(Debug, Default)]
struct Header {
    operation: Option<TaskOperationId>,
    // Only sends without a definite disposition need to survive a replay.
    unresolved: BTreeMap<AttemptActionId, Dispatch>,
    acknowledged: Option<AttemptActionId>,
    withdrawn: bool,
    lost: bool,
}

impl Header {
    fn possible(&self) -> bool {
        self.acknowledged.is_some() || self.lost || !self.unresolved.is_empty()
    }
    fn ready(&self) -> bool {
        self.acknowledged.is_some() || self.withdrawn
    }
    fn observe(
        &mut self,
        send: AttemptActionId,
        operation: TaskOperationId,
        fact: Dispatch,
    ) -> Result<(), ParticipationStandDownError> {
        if self.operation.is_some_and(|id| id != operation) {
            return Err(ParticipationStandDownError::IdentityMismatch);
        }
        if self.acknowledged == Some(send) {
            return match fact {
                Dispatch::Worker(OperationOutcome::Accepted | OperationOutcome::Idempotent) => {
                    Ok(())
                }
                _ => Err(ParticipationStandDownError::WrongState),
            };
        }
        if fact == Dispatch::TransportOwned {
            self.operation = Some(operation);
            self.unresolved.entry(send).or_insert(fact);
            return Ok(());
        }
        let previous = self
            .unresolved
            .get(&send)
            .ok_or(ParticipationStandDownError::UnknownAction)?;
        match fact {
            Dispatch::TransportOwned => unreachable!(),
            Dispatch::TransportUnknown | Dispatch::Worker(OperationOutcome::OwnerFailed) => {
                self.unresolved.insert(send, Dispatch::TransportUnknown);
            }
            Dispatch::Worker(OperationOutcome::Accepted | OperationOutcome::Idempotent) => {
                self.acknowledged = Some(send);
                self.unresolved.remove(&send);
            }
            Dispatch::DefinitelyUnsent | Dispatch::PreWorkerRejected | Dispatch::Worker(_) => {
                if *previous == Dispatch::TransportOwned {
                    self.unresolved.remove(&send);
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Record {
    closure: ParticipationClosureState,
    identity: Option<AbortParticipationIssueIdentity>,
    issue_state: Option<AbortParticipationIssueState>,
    header: Header,
    current_action: Option<AttemptActionId>,
    retry_at: Option<MonotonicInstant>,
    worker_branch: Option<WorkerBranch>,
    registry_fenced: bool,
}

#[derive(Clone, Copy, Debug)]
struct IssuedAction {
    participation: ParticipationRef,
    operation: TaskOperationId,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct AbortDispatch {
    pub action: AttemptActionId,
    pub request: AbortParticipation,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum AbortPoll {
    Issued(AbortDispatch),
    Progressed,
    Idle,
}

/// Index changes when a send settles, a worker closes, or the original deadline expires.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RemoteProgress {
    pub closure_confirmed: bool,
    pub tracking_complete: bool,
}

#[derive(Debug)]
pub(crate) struct ParticipationStandDownLedger {
    activation: AttemptActivationIdentity,
    caps: OperationWaitCaps,
    pending_headers: usize,
    mode: Option<StandDownMode>,
    remote_deadline: Option<MonotonicInstant>,
    records: BTreeMap<ParticipationRef, Record>,
    issued: BTreeMap<AttemptActionId, IssuedAction>,
    ready: BTreeSet<ParticipationRef>,
    retry: BTreeSet<(MonotonicInstant, ParticipationRef)>,
    positive_count: usize,
    tracking_count: usize,
}

impl ParticipationStandDownLedger {
    pub fn new(
        activation: AttemptActivationIdentity,
        required: &[ParticipationRef],
        caps: OperationWaitCaps,
    ) -> Self {
        Self {
            activation,
            pending_headers: required.len(),
            caps,
            mode: None,
            remote_deadline: None,
            records: required
                .iter()
                .map(|&p| {
                    (
                        p,
                        Record {
                            header: Header::default(),
                            closure: ParticipationClosureState::NoRemoteResponsibility,
                            identity: None,
                            issue_state: None,
                            current_action: None,
                            retry_at: None,
                            worker_branch: None,
                            registry_fenced: false,
                        },
                    )
                })
                .collect(),
            issued: BTreeMap::new(),
            ready: BTreeSet::new(),
            retry: BTreeSet::new(),
            positive_count: required.len(),
            tracking_count: required.len(),
        }
    }

    pub fn begin(
        &mut self,
        mode: StandDownMode,
        remote_deadline: MonotonicInstant,
    ) -> Result<(), ParticipationStandDownError> {
        if self.mode.is_some() {
            return Err(ParticipationStandDownError::StandDownAlreadyStarted);
        }
        self.mode = Some(mode);
        self.remote_deadline = Some(remote_deadline);
        for (&p, record) in &mut self.records {
            if record.header.possible() && !record.registry_fenced {
                record.closure = ParticipationClosureState::AbortPending;
                self.positive_count -= 1;
                self.tracking_count -= 1;
                if matches!(mode, StandDownMode::Abort(_)) {
                    self.ready.insert(p);
                }
            }
        }
        Ok(())
    }

    pub fn contains(&self, p: ParticipationRef) -> bool {
        self.records.contains_key(&p)
    }

    pub fn headers_ready(&self) -> bool {
        self.pending_headers == 0
    }

    pub fn withdraw(&mut self, p: ParticipationRef) -> Result<(), ParticipationStandDownError> {
        let record = self
            .records
            .get_mut(&p)
            .ok_or(ParticipationStandDownError::UnknownParticipation)?;
        self.pending_headers -= usize::from(!record.header.ready());
        record.header.withdrawn = true;
        Ok(())
    }

    pub fn observe_dispatch(
        &mut self,
        p: ParticipationRef,
        send: AttemptActionId,
        operation: TaskOperationId,
        fact: Dispatch,
    ) -> Result<(), ParticipationStandDownError> {
        let record = self
            .records
            .get_mut(&p)
            .ok_or(ParticipationStandDownError::UnknownParticipation)?;
        let ready = record.header.ready();
        record.header.observe(send, operation, fact)?;
        self.pending_headers -= usize::from(!ready && record.header.ready());
        self.refresh(p)
    }

    pub fn mark_lost(&mut self, p: ParticipationRef) -> Result<(), ParticipationStandDownError> {
        self.records
            .get_mut(&p)
            .ok_or(ParticipationStandDownError::UnknownParticipation)?
            .header
            .lost = true;
        self.refresh(p)
    }

    fn refresh(&mut self, p: ParticipationRef) -> Result<(), ParticipationStandDownError> {
        if self.mode.is_none() {
            return Ok(());
        }
        let old = self.record_flags(p)?;
        let r = self.records.get_mut(&p).unwrap();
        if !r.registry_fenced && r.identity.is_none() {
            r.closure = if r.header.possible() {
                ParticipationClosureState::AbortPending
            } else {
                ParticipationClosureState::NoRemoteResponsibility
            };
            self.reindex(p, Some(old));
        }
        Ok(())
    }
    pub fn poll_next_abort(
        &mut self,
        now: MonotonicInstant,
        action: AttemptActionId,
        ids: &mut OperationIds,
    ) -> Result<AbortPoll, ParticipationStandDownError> {
        self.require_started()?;
        if self.mode == Some(StandDownMode::SuccessfulCleanup) {
            return Ok(AbortPoll::Idle);
        }
        let deadline = self.remote_deadline.unwrap();
        let Some(wait) = self.caps.remaining(
            OperationKind::AbortParticipation,
            deadline.saturating_duration_since(now),
        ) else {
            self.ready.clear();
            self.retry.clear();
            return Ok(AbortPoll::Idle);
        };
        if let Some(&(at, p)) = self.retry.first().filter(|(at, _)| *at <= now) {
            let old = self.record_flags(p)?;
            self.retry.remove(&(at, p));
            self.records.get_mut(&p).unwrap().retry_at = None;
            self.reindex(p, Some(old));
            return Ok(AbortPoll::Progressed);
        }
        let Some(p) = self.ready.first().copied() else {
            return Ok(AbortPoll::Idle);
        };
        if self.issued.contains_key(&action) {
            return Err(ParticipationStandDownError::IdentityMismatch);
        }
        let old = self.record_flags(p)?;
        let record = self.records.get_mut(&p).unwrap();
        let Some(StandDownMode::Abort(cause)) = self.mode else {
            unreachable!("only Abort mode has ready work")
        };
        let identity = *record
            .identity
            .get_or_insert_with(|| AbortParticipationIssueIdentity {
                activation: self.activation,
                operation_id: ids.issue(),
                participation: p,
                cause,
            });
        record.current_action = Some(action);
        record.issue_state = Some(AbortParticipationIssueState::AwaitingSettlement);
        record.retry_at = None;
        self.issued.insert(
            action,
            IssuedAction {
                participation: p,
                operation: identity.operation_id,
            },
        );
        self.reindex(p, Some(old));
        Ok(AbortPoll::Issued(AbortDispatch {
            action,
            request: AbortParticipation::new(identity.operation_id, p, cause.abort_cause())
                .with_max_wait(wait),
        }))
    }

    pub fn settle(
        &mut self,
        now: MonotonicInstant,
        activation: AttemptActivationIdentity,
        action: AttemptActionId,
        p: ParticipationRef,
        operation: TaskOperationId,
        settlement: AbortIssueSettlement,
    ) -> Result<(), ParticipationStandDownError> {
        self.require_started()?;
        if activation != self.activation {
            return Err(ParticipationStandDownError::ActivationExecutionMismatch);
        }
        let issued = self
            .issued
            .get(&action)
            .ok_or(ParticipationStandDownError::UnknownAction)?;
        if (issued.participation, issued.operation) != (p, operation) {
            return Err(ParticipationStandDownError::IdentityMismatch);
        }
        let old = self.record_flags(p)?;
        let record = self.records.get_mut(&p).unwrap();
        if record.registry_fenced {
            return Ok(());
        }
        let current = record.current_action == Some(action);
        match settlement {
            AbortIssueSettlement::Worker { outcome, closure } => {
                if !matches!(
                    outcome,
                    OperationOutcome::Accepted
                        | OperationOutcome::Idempotent
                        | OperationOutcome::ParticipationTerminalReceipt
                        | OperationOutcome::Gone
                ) {
                    return Err(ParticipationStandDownError::InvalidWorkerSettlement);
                }
                let (next, branch) = worker_transition(record, closure)?;
                record.closure = next;
                record.worker_branch = branch;
                record.issue_state = Some(AbortParticipationIssueState::WorkerSettled);
                record.retry_at = None;
            }
            AbortIssueSettlement::FailedClosed
                if record.issue_state != Some(AbortParticipationIssueState::WorkerSettled) =>
            {
                record.closure = ParticipationClosureState::AbortFailed;
                record.issue_state = Some(AbortParticipationIssueState::FailedClosed);
                record.retry_at = None;
            }
            AbortIssueSettlement::DefinitelyUnsent | AbortIssueSettlement::TransportUnknown
                if current
                    && record.issue_state != Some(AbortParticipationIssueState::WorkerSettled) =>
            {
                let next = if settlement == AbortIssueSettlement::DefinitelyUnsent {
                    AbortParticipationIssueState::DefinitelyUnsent
                } else {
                    AbortParticipationIssueState::TransportUnknown
                };
                match record.issue_state {
                    Some(AbortParticipationIssueState::AwaitingSettlement) => {
                        record.issue_state = Some(next);
                        record.retry_at = Some(now.saturating_add(ABORT_RETRY_BACKOFF));
                    }
                    Some(existing) if existing == next => {} // Replay cannot renew the original retry deadline.
                    Some(AbortParticipationIssueState::FailedClosed) => {}
                    _ => return Err(ParticipationStandDownError::WrongState),
                }
            }
            _ => {} // Old transport dispositions never retract a newer logical action.
        }
        self.reindex(p, Some(old));
        Ok(())
    }

    pub fn validate_registry(
        &self,
        now: MonotonicInstant,
        p: ParticipationRef,
        fact: RegistryParticipationConvergence,
    ) -> Result<(), ParticipationStandDownError> {
        if fact == RegistryParticipationConvergence::RemoteTrackingEnded
            && self.remote_deadline.is_none_or(|at| now < at)
        {
            return Err(ParticipationStandDownError::WrongState);
        }
        let record = self
            .records
            .get(&p)
            .ok_or(ParticipationStandDownError::UnknownParticipation)?;
        if fact == RegistryParticipationConvergence::NeverEstablished && record.header.possible() {
            return Err(ParticipationStandDownError::ClosureRegression);
        }
        Ok(())
    }

    pub fn observe_registry(
        &mut self,
        now: MonotonicInstant,
        p: ParticipationRef,
        fact: RegistryParticipationConvergence,
    ) -> Result<(), ParticipationStandDownError> {
        self.validate_registry(now, p, fact)?;
        let old = self.record_flags(p)?;
        let record = self.records.get_mut(&p).unwrap();
        if fact == RegistryParticipationConvergence::RemoteTrackingEnded
            && record.closure.closure_confirmed()
        {
            return Ok(());
        }
        record.closure = match fact {
            RegistryParticipationConvergence::NeverEstablished => {
                ParticipationClosureState::NoRemoteResponsibility
            }
            RegistryParticipationConvergence::ClosureAcknowledged => {
                ParticipationClosureState::ClosureAcknowledged
            }
            RegistryParticipationConvergence::WorkerProcessReplaced => {
                ParticipationClosureState::WorkerProcessReplaced
            }
            RegistryParticipationConvergence::RemoteTrackingEnded => {
                ParticipationClosureState::RemoteTrackingEnded
            }
        };
        record.registry_fenced = true;
        record.retry_at = None;
        self.reindex(p, Some(old));
        Ok(())
    }

    pub fn shorten_remote_deadline(&mut self, deadline: MonotonicInstant) {
        self.remote_deadline = self.remote_deadline.map(|old| old.min(deadline));
    }

    pub fn next_abort_at(&self, now: MonotonicInstant) -> Option<MonotonicInstant> {
        if !matches!(self.mode, Some(StandDownMode::Abort(_))) {
            return None;
        }
        if !self.ready.is_empty() {
            Some(now)
        } else {
            self.retry.first().map(|(at, _)| *at)
        }
    }

    pub fn snapshot(&self, p: ParticipationRef) -> Option<ParticipationStandDownSnapshot> {
        self.records
            .get(&p)
            .map(|r| ParticipationStandDownSnapshot {
                closure: r.closure,
                identity: r.identity,
                issue_state: r.issue_state,
                current_action: r.current_action,
            })
    }

    pub fn progress(&self) -> RemoteProgress {
        let n = self.records.len();
        let started = self.mode.is_some();
        RemoteProgress {
            closure_confirmed: started && self.positive_count == n,
            tracking_complete: started && self.tracking_count == n,
        }
    }

    pub fn closure_confirmed(&self) -> bool {
        self.progress().closure_confirmed
    }
    pub fn remote_tracking_ended(&self) -> bool {
        self.progress().tracking_complete
    }

    fn require_started(&self) -> Result<(), ParticipationStandDownError> {
        if self.mode.is_some() {
            Ok(())
        } else {
            Err(ParticipationStandDownError::StandDownNotStarted)
        }
    }
    fn record_flags(
        &self,
        p: ParticipationRef,
    ) -> Result<(ParticipationClosureState, Option<MonotonicInstant>), ParticipationStandDownError>
    {
        self.records
            .get(&p)
            .map(|r| (r.closure, r.retry_at))
            .ok_or(ParticipationStandDownError::UnknownParticipation)
    }
    fn reindex(
        &mut self,
        p: ParticipationRef,
        old: Option<(ParticipationClosureState, Option<MonotonicInstant>)>,
    ) {
        if let Some((closure, retry)) = old {
            self.positive_count -= usize::from(closure.closure_confirmed());
            self.tracking_count -= usize::from(closure.tracking_complete());
            if let Some(at) = retry {
                self.retry.remove(&(at, p));
            }
        }
        self.ready.remove(&p);
        let record = &self.records[&p];
        self.positive_count += usize::from(record.closure.closure_confirmed());
        self.tracking_count += usize::from(record.closure.tracking_complete());
        if self
            .mode
            .is_some_and(|m| matches!(m, StandDownMode::Abort(_)))
            && record.closure == ParticipationClosureState::AbortPending
            && matches!(
                record.issue_state,
                None | Some(
                    AbortParticipationIssueState::DefinitelyUnsent
                        | AbortParticipationIssueState::TransportUnknown
                )
            )
        {
            if let Some(at) = record.retry_at {
                self.retry.insert((at, p));
            } else {
                self.ready.insert(p);
            }
        }
    }
}

fn worker_transition(
    record: &Record,
    closure: AbortWorkerClosure,
) -> Result<(ParticipationClosureState, Option<WorkerBranch>), ParticipationStandDownError> {
    use ParticipationClosureState as C;
    let (next, observed) = match closure {
        AbortWorkerClosure::Aborting => (C::Aborting, Some(WorkerBranch::Aborting)),
        AbortWorkerClosure::Releasing => (C::Releasing, Some(WorkerBranch::Releasing)),
        AbortWorkerClosure::TerminalRetained => (C::TerminalRetained, None),
        AbortWorkerClosure::Gone => (C::Gone, None),
    };
    let branch = match (record.worker_branch, observed) {
        (Some(current), Some(observed)) if current != observed => {
            return Err(ParticipationStandDownError::ConflictingWorkerSettlement);
        }
        (current, observed) => current.or(observed),
    };
    let closure = match (record.closure, next) {
        (current, next) if current == next => current,
        (C::AbortPending | C::AbortFailed, next) => next,
        (C::Aborting | C::Releasing, C::TerminalRetained | C::Gone)
        | (C::TerminalRetained, C::Gone) => next,
        (C::TerminalRetained, C::Aborting | C::Releasing)
        | (C::Gone, C::Aborting | C::Releasing | C::TerminalRetained) => record.closure,
        _ => return Err(ParticipationStandDownError::ClosureRegression),
    };
    Ok((closure, branch))
}

#[cfg(test)]
#[path = "stand_down/tests.rs"]
mod tests;
