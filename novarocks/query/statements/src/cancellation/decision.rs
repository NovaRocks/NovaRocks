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

//! One decision per registered statement. The original cancellation cell
//! arbitrates success, cancellation and the first final domain failure. The
//! statement lock adds the typed error and serializes effects with delivery.

use crate::api::{PublicationFacts, StatementExternalEffectDisposition as Effect};
use crate::session_control::{GovernedStatementCancellation, StatementToken};
use crate::session_error::QueryServiceError;
use novarocks_workload_control::{
    CancellationReason, CancellationView, StatementPlace, WorkCancellationRequestOutcome,
    WorkCancellationRequester,
};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StatementFailure {
    Cancellation(CancellationReason),
    Error(Arc<QueryServiceError>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FirstFailure {
    pub at: Instant,
    pub cause: StatementFailure,
}

#[derive(Default)]
struct Operation {
    confirmed: PublicationFacts,
    pending: bool,
}

#[derive(Default)]
struct State {
    failure: Option<FirstFailure>,
    earlier_cut: Option<Instant>,
    next: u64,
    current: BTreeMap<u64, Operation>,
    completed: PublicationFacts,
    frozen: Option<PublicationFacts>,
}

impl State {
    fn facts(&self) -> PublicationFacts {
        if let Some(frozen) = self.frozen {
            return frozen;
        }
        let mut total = self.completed;
        for op in self.current.values() {
            let mut facts = op.confirmed;
            if op.pending {
                facts.disposition = Some(Effect::CommitUnknown);
            }
            total.include(facts);
        }
        total
    }

    fn first(&self, view: &CancellationView) -> Option<FirstFailure> {
        if self.frozen.is_some() {
            return self.failure.clone();
        }
        self.failure.clone().or_else(|| {
            view.decision().map(|(reason, at)| FirstFailure {
                at,
                cause: StatementFailure::Cancellation(reason),
            })
        })
    }
}

#[derive(Debug)]
pub struct StatementCut {
    pub first: FirstFailure,
    pub facts: PublicationFacts,
}

/// This capability is bound once at registration. It cannot be rebound to
/// another generation through a session lookup or a replaced stop token.
pub struct StatementDecision {
    query_id: Arc<str>,
    token: StatementToken,
    view: CancellationView,
    requester: WorkCancellationRequester,
    timeout: Duration,
    pub(crate) place: Arc<StatementPlace>,
    state: Mutex<State>,
    changed: Notify,
}

impl StatementDecision {
    pub(crate) fn new(
        query_id: Arc<str>,
        token: StatementToken,
        cancellation: &GovernedStatementCancellation,
        timeout: Duration,
    ) -> Arc<Self> {
        Arc::new(Self {
            query_id,
            token,
            view: cancellation.view().clone(),
            requester: cancellation.requester().clone(),
            timeout,
            place: Arc::default(),
            state: Mutex::default(),
            changed: Notify::new(),
        })
    }

    pub fn query_id(&self) -> &Arc<str> {
        &self.query_id
    }

    pub fn token(&self) -> StatementToken {
        self.token
    }
    pub fn cancellation(&self) -> &CancellationView {
        &self.view
    }

    /// Only final failures belong here. A provider still resolving an
    /// ambiguous result or a retryable intermediate step must not call this.
    pub fn fail(&self, error: QueryServiceError) -> bool {
        self.record(error, false)
    }

    /// A real delivery error is possible after the session effect was sealed.
    pub fn protocol_fail(&self, error: QueryServiceError) -> bool {
        self.record(error, true)
    }

    fn record(&self, error: QueryServiceError, delivery: bool) -> bool {
        let cause = StatementFailure::Error(Arc::new(error));
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() || state.failure.is_some() {
            return false;
        }
        let outcome = self
            .requester
            .record_root_request(CancellationReason::Requested);
        let won = match outcome {
            Ok(WorkCancellationRequestOutcome::Requested) => true,
            Ok(WorkCancellationRequestOutcome::SuccessSealed) => delivery,
            Ok(WorkCancellationRequestOutcome::AlreadyRequested(_)) => false,
            // An already retired root can still have a pending response.
            Err(novarocks_workload_control::WorkError::Released) => {
                delivery && self.view.decision().is_none()
            }
            Err(_) => false,
        };
        if won {
            let at = self.view.decision().map_or_else(Instant::now, |(_, at)| at);
            state.failure = Some(FirstFailure { at, cause });
        }
        drop(state);
        if !matches!(outcome, Ok(WorkCancellationRequestOutcome::SuccessSealed)) {
            let _ = self.requester.request(CancellationReason::Requested);
        }
        if won {
            self.changed.notify_waiters();
        }
        won
    }

    pub fn first(&self) -> Option<FirstFailure> {
        self.state.lock().unwrap().first(&self.view)
    }

    /// Read the original limit without starting or extending a timer.
    pub fn cleanup_deadline(&self) -> Option<Instant> {
        let state = self.state.lock().unwrap();
        state
            .first(&self.view)
            .map(|first| self.cut(&state, &first))
    }

    pub fn shorten_cleanup(&self, at: Instant) {
        let mut state = self.state.lock().unwrap();
        if state.earlier_cut.is_none_or(|old| at < old) {
            state.earlier_cut = Some(at);
            drop(state);
            self.changed.notify_waiters();
        }
    }

    fn cut(&self, state: &State, first: &FirstFailure) -> Instant {
        let deadline = first.at + self.timeout;
        state.earlier_cut.map_or(deadline, |at| at.min(deadline))
    }

    /// A signal only. Both normal return and the deadline still have to
    /// compete for freeze() on this same registration.
    pub async fn due(&self) -> FirstFailure {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            // Materialize a deadline that expired before subscription. Only
            // the workload owner propagates it, outside the statement lock.
            let _ = self.view.reason();
            let limit = {
                let state = self.state.lock().unwrap();
                state
                    .first(&self.view)
                    .map(|first| (self.cut(&state, &first), first))
            };
            if let Some((at, first)) = limit {
                tokio::select! {
                    _ = tokio::time::sleep_until(at) => return first,
                    _ = changed => (),
                }
            } else {
                tokio::select! {
                    _ = self.view.cancelled() => (),
                    _ = changed => (),
                }
            }
        }
    }

    /// Called under the original registration lock. This never notifies,
    /// releases workload capacity or destroys the original execution.
    pub(crate) fn cut_if_due(&self) -> Option<StatementCut> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return None;
        }
        let first = state.first(&self.view)?;
        if Instant::now() < self.cut(&state, &first) {
            return None;
        }
        let facts = state.facts();
        state.failure = Some(first.clone());
        state.frozen = Some(facts);
        Some(StatementCut { first, facts })
    }

    /// Complete the notification tail only after the original registry has
    /// published the conclusion and released its lock.
    pub(crate) fn publish_settlement(&self) {
        self.place.settle();
        self.changed.notify_waiters();
    }

    pub fn is_frozen(&self) -> bool {
        self.state.lock().unwrap().frozen.is_some()
    }

    pub fn facts(&self) -> PublicationFacts {
        self.state.lock().unwrap().facts()
    }

    /// The winner closes every subsequent handoff before publishing its
    /// terminal result. Losers may inspect the snapshot for diagnostics.
    pub fn freeze(&self) -> Option<(Option<FirstFailure>, PublicationFacts)> {
        let outcome = self.freeze_silent()?;
        self.changed.notify_waiters();
        Some(outcome)
    }

    pub(crate) fn freeze_silent(&self) -> Option<(Option<FirstFailure>, PublicationFacts)> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return None;
        }
        let facts = state.facts();
        let first = state.first(&self.view);
        state.failure = first.clone();
        state.frozen = Some(facts);
        Some((first, facts))
    }

    /// Called for an actual mutation intent, never inferred from a statement
    /// class. Before the first handoff the operation is known not to have run.
    pub fn operation(self: &Arc<Self>) -> Option<PublicationOperation> {
        let mut state = self.state.lock().unwrap();
        if state.frozen.is_some() {
            return None;
        }
        let id = state.next.checked_add(1)?;
        state.next = id;
        state.current.insert(
            id,
            Operation {
                confirmed: PublicationFacts {
                    disposition: Some(Effect::KnownUncommitted),
                    confirmed_deletion: false,
                },
                pending: false,
            },
        );
        Some(PublicationOperation {
            statement: Arc::downgrade(self),
            id,
        })
    }
}

/// All batches and final evidence for one business operation share its identity.
#[derive(Clone)]
pub struct PublicationOperation {
    statement: std::sync::Weak<StatementDecision>,
    id: u64,
}

impl PublicationOperation {
    /// Claim a single new step. The caller must immediately invoke the
    /// transport, native mutation or delete batch after a successful claim.
    pub fn authorize(&self) -> bool {
        let Some(statement) = self.statement.upgrade() else {
            return false;
        };
        let mut state = statement.state.lock().unwrap();
        if state.frozen.is_some() || state.failure.is_some() || !statement.view.is_open() {
            return false;
        }
        let Some(op) = state.current.get_mut(&self.id) else {
            return false;
        };
        if op.pending {
            return false;
        }
        op.pending = true;
        true
    }

    /// Evidence for this original operation replaces its provisional result.
    /// Already confirmed deletion is monotonic across batches.
    pub fn observe(&self, facts: PublicationFacts, finished: bool) {
        let Some(statement) = self.statement.upgrade() else {
            return;
        };
        let mut state = statement.state.lock().unwrap();
        if state.frozen.is_some() {
            return;
        }
        let Some(op) = state.current.get_mut(&self.id) else {
            return;
        };
        op.confirmed.confirmed_deletion |= facts.confirmed_deletion;
        op.confirmed.disposition = facts.disposition;
        op.pending = false;
        if finished {
            let confirmed = op.confirmed;
            state.current.remove(&self.id);
            state.completed.include(confirmed);
        }
    }
}
