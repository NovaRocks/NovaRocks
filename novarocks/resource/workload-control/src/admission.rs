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

use crate::{
    CancellationReason, QueryConcurrencyPermit, ResultWindowClass, ResultWindowGrant, WorkError,
    WorkId, WorkScope,
    result_window::{adopt_window, count_window, uncount_window},
    scope::{Inner, State, WorkloadConfig},
};
use std::{
    future::Future,
    ops::Bound::{Excluded, Unbounded},
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::Instant;

mod delivery;
pub(crate) use delivery::{drain_wakes, has_pending_wakes};

/// Selected by the coordinator before planning the original statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResourceGroup {
    Global,
}

impl ResourceGroup {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
        }
    }
}

/// Read-only admission facts. History may retain these without keeping a root,
/// a permit or a wake target alive. The authority writes the decision once,
/// under the same lock that transfers the running place.
#[derive(Clone, Debug)]
pub struct StatementAdmission {
    group: ResourceGroup,
    queued_at: Option<Instant>,
    events: Arc<AdmissionEvents>,
    usage: Arc<crate::result_window::retained_bytes::Usage>,
}

#[derive(Debug, Default)]
struct AdmissionEvents {
    decision: OnceLock<Decision>,
    released: OnceLock<Instant>,
}

#[derive(Clone, Copy, Debug)]
enum Decision {
    Granted(Instant),
    Rejected(Instant),
}

/// Live and peak byte observations. A reference to a replayed page may
/// overlap a response in flight.
#[derive(Clone, Copy, Debug)]
pub struct StatementResultBytes {
    pub retained: u64,
    pub peak_retained: u64,
    pub current: [u64; 5],
    pub peak: [u64; 5],
}

impl StatementAdmission {
    pub fn result_bytes(&self) -> StatementResultBytes {
        let bytes = self.usage.snapshot(Default::default());
        StatementResultBytes {
            retained: bytes.retained_bytes,
            peak_retained: bytes.peak_retained_bytes,
            current: bytes.current_bytes,
            peak: bytes.peak_bytes,
        }
    }

    pub fn group(&self) -> ResourceGroup {
        self.group
    }

    pub fn queued_at(&self) -> Option<Instant> {
        self.queued_at
    }

    pub fn dequeued_at(&self) -> Option<Instant> {
        self.queued_at?;
        match *self.events.decision.get()? {
            Decision::Granted(at) | Decision::Rejected(at) => Some(at),
        }
    }

    pub fn granted_at(&self) -> Option<Instant> {
        match *self.events.decision.get()? {
            Decision::Granted(at) => Some(at),
            Decision::Rejected(_) => None,
        }
    }

    pub fn released_at(&self) -> Option<Instant> {
        self.events.released.get().copied()
    }

    pub(crate) fn record_release(&self) {
        self.events
            .released
            .set(Instant::now())
            .expect("one return per grant");
    }

    pub fn wait_duration(&self, now: Instant) -> Duration {
        self.queued_at.map_or(Duration::ZERO, |start| {
            self.dequeued_at()
                .unwrap_or(now)
                .saturating_duration_since(start)
        })
    }

    fn decide(&self, decision: Decision) {
        self.events
            .decision
            .set(decision)
            .expect("one statement admission decision");
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Stage {
    Preparation,
    Execution,
}

#[derive(Clone)]
pub(crate) enum AdmissionState {
    Waiting,
    Granted,
    Rejected(WorkError),
}

pub(crate) struct PendingAdmission {
    pub work: WorkId,
    pub state: AdmissionState,
    pub waker: Option<Waker>,
    // Logical receipt does not reclaim a row whose callback is still alive.
    pub retired: bool,
    pub delivery_in_flight: bool,
    pub registration_in_flight: bool,
    /// The complete result window a query takes together with its permit,
    /// and whether dispatch has counted it.
    pub window: Option<ResultWindowClass>,
    pub window_counted: bool,
}

fn release(state: &mut State, root: WorkId) {
    state.nodes[&root]
        .statement_admission
        .as_ref()
        .expect("granted statement")
        .record_release();
    state.admitted_queries -= 1;
    state.nodes.get_mut(&root).unwrap().query_admitted = false;
}

fn remove_queue(state: &mut State, root: WorkId, id: u64) {
    if state.query_queue.remove(&id) {
        state.nodes[&root]
            .statement_admission
            .as_ref()
            .unwrap()
            .decide(Decision::Rejected(Instant::now()));
    }
}

pub(crate) fn dispatch(state: &mut State, config: &WorkloadConfig) {
    // Reject before granting, using the original ordered map rather than a
    // detached allocation. No callback or row insertion can run under State.
    let mut after = 0;
    while let Some((&id, request)) = state.requests.range((Excluded(after), Unbounded)).next() {
        after = id;
        if request.retired || matches!(request.state, AdmissionState::Rejected(_)) {
            continue;
        }
        let Some(error) = state.nodes[&request.work]
            .check(&state.cancellations)
            .err()
            .or_else(|| {
                (matches!(request.state, AdmissionState::Waiting)
                    && state.root_admission_is_closed())
                .then_some(WorkError::Closed)
            })
        else {
            continue;
        };
        let request = &state.requests[&id];
        let root = request.work;
        let granted = matches!(request.state, AdmissionState::Granted);
        let window = request.window.filter(|_| request.window_counted);
        remove_queue(state, root, id);
        if granted {
            release(state, root);
            if let Some(class) = window {
                uncount_window(state, root, class);
                state.requests.get_mut(&id).unwrap().window_counted = false;
            }
        }
        let request = state.requests.get_mut(&id).unwrap();
        request.state = AdmissionState::Rejected(error);
    }
    while !state.root_admission_is_closed()
        && state.admitted_queries < config.query_concurrency_limit
    {
        let Some(id) = state.query_queue.pop_first() else {
            break;
        };
        grant_query(state, id);
    }
}

fn grant_query(state: &mut State, id: u64) {
    let root = state.requests[&id].work;
    state.admitted_queries += 1;
    let node = state.nodes.get_mut(&root).unwrap();
    node.query_admitted = true;
    node.statement_admission
        .as_ref()
        .unwrap()
        .decide(Decision::Granted(Instant::now()));
    if let Some(class) = state.requests[&id].window {
        count_window(state, root, class).expect("admitted Root has a live data holder");
        state.requests.get_mut(&id).unwrap().window_counted = true;
    }
    state.requests.get_mut(&id).unwrap().state = AdmissionState::Granted;
}

fn take_request(state: &mut State, id: u64, receive: bool) {
    let request = state.requests.get_mut(&id).unwrap();
    assert!(!request.retired, "an admission has one logical receipt");
    request.retired = true;
    let root = request.work;
    let window = request.window.filter(|_| request.window_counted);
    let admission = request.state.clone();
    state.nodes.get_mut(&root).unwrap().pending_query = false;
    match admission {
        AdmissionState::Granted if !receive => {
            release(state, root);
            if let Some(class) = window {
                uncount_window(state, root, class);
            }
        }
        AdmissionState::Waiting => {
            remove_queue(state, root, id);
        }
        _ => {}
    }
    finish_retired(state, id);
}

fn finish_retired(state: &mut State, id: u64) -> bool {
    let request = &state.requests[&id];
    if !request.retired
        || request.delivery_in_flight
        || request.registration_in_flight
        || request.waker.is_some()
    {
        return false;
    }
    let request = state.requests.remove(&id).unwrap();
    state
        .nodes
        .get_mut(&request.work)
        .unwrap()
        .pending_admissions -= 1;
    state.collect(request.work);
    true
}

impl WorkScope {
    /// Keep the real stage visible through its final owner. A child never
    /// queues or consumes a second statement permit.
    pub fn track_stage(&self, stage: Stage) -> Result<StagePermit, WorkError> {
        self.inner.update(|state| {
            let node = state.nodes.get_mut(&self.id).ok_or(WorkError::Released)?;
            node.check(&state.cancellations)?;
            if !node.stages.insert(stage) {
                return Err(WorkError::AlreadyAdmitted);
            }
            match stage {
                Stage::Preparation => state.preparation += 1,
                Stage::Execution => state.execution += 1,
            }
            Ok(StagePermit {
                scope: self.clone(),
                stage,
            })
        })
    }

    pub fn admit_query(&self) -> Result<QueryAdmission, WorkError> {
        self.admit_statement(ResourceGroup::Global)
    }

    /// Only an original statement root can queue. Child work inherits its
    /// parent's grant, including while the parent is waiting on that work.
    pub fn admit_statement(&self, group: ResourceGroup) -> Result<QueryAdmission, WorkError> {
        self.queue_query(group, None)
    }

    pub fn statement_admission(&self) -> Option<StatementAdmission> {
        self.inner
            .state
            .lock()
            .unwrap()
            .nodes
            .get(&self.id)?
            .statement_admission
            .clone()
    }

    /// Await the statement permit, attaching result observations of
    /// `class` at grant. The result class is not an admission condition.
    pub fn admit_query_with_result(
        &self,
        class: ResultWindowClass,
    ) -> Result<ResultQueryAdmission, WorkError> {
        if class == ResultWindowClass::Closing {
            return Err(WorkError::Conflict);
        }
        Ok(ResultQueryAdmission {
            inner: self.queue_query(ResourceGroup::Global, Some(class))?,
        })
    }

    // Design: ADR-0332 (docs/adr/ADR-0332-admit-statements-once-and-release-on-consumption.md)
    fn queue_query(
        &self,
        group: ResourceGroup,
        window: Option<ResultWindowClass>,
    ) -> Result<QueryAdmission, WorkError> {
        let cancellation = self.cancellation()?;
        let mut pending = QueryAdmission {
            scope: self.clone(),
            id: None,
            cancelled: Box::pin(async move { cancellation.cancelled().await }),
        };
        self.inner.update(|state| {
            // Expiry can precede the timer's poll. Transfer available places
            // to older live waiters before considering this new statement.
            dispatch(state, &self.inner.config);
            let node = state.nodes.get(&self.id).ok_or(WorkError::Released)?;
            node.check(&state.cancellations)?;
            if node.parent.is_some()
                || node.root != self.id
                || !node.class.uses_warehouse_concurrency()
            {
                return Err(WorkError::Conflict);
            }
            if state
                .cancellations
                .cell(node.cancellation)
                .deadline_is_deferred()
            {
                return Err(WorkError::NotReady);
            }
            if node.query_admitted {
                return Err(WorkError::AlreadyAdmitted);
            }
            if node.pending_query {
                return Err(WorkError::Conflict);
            }
            let config = &self.inner.config;
            let runnable = state.admitted_queries < config.query_concurrency_limit;
            let refusal = if state.root_admission_is_closed() {
                Some(WorkError::Closed)
            } else if !runnable && state.query_queue.len() >= config.waiting_limit {
                Some(WorkError::QueryQueueFull(group))
            } else {
                None
            };
            let admission = StatementAdmission {
                group,
                queued_at: (!runnable && refusal.is_none()).then(Instant::now),
                events: Arc::default(),
                usage: Arc::clone(&node.result_usage),
            };
            if let Some(error) = refusal {
                admission.decide(Decision::Rejected(Instant::now()));
                state.nodes.get_mut(&self.id).unwrap().statement_admission = Some(admission);
                return Err(error);
            }
            let id = state.next_id()?;
            state.requests.insert(
                id,
                PendingAdmission {
                    work: self.id,
                    state: AdmissionState::Waiting,
                    waker: None,
                    retired: false,
                    delivery_in_flight: false,
                    registration_in_flight: false,
                    window,
                    window_counted: false,
                },
            );
            state.peak_waiting = state.peak_waiting.max(state.requests.len());
            let node = state.nodes.get_mut(&self.id).unwrap();
            node.pending_admissions += 1;
            node.pending_query = true;
            node.statement_admission = Some(admission);
            pending.id = Some(id);
            if runnable {
                grant_query(state, id);
            } else {
                state.query_queue.insert(id);
                state.peak_queued_queries = state.peak_queued_queries.max(state.query_queue.len());
            }
            Ok(())
        })?;
        Ok(pending)
    }
}

/// A pending statement observes the original cancellation and deadline.
/// Withdrawal returns a waiting place or an unreceived grant exactly once.
#[must_use = "A query admission must be awaited or dropped"]
pub struct QueryAdmission {
    scope: WorkScope,
    id: Option<u64>,
    cancelled: Pin<Box<dyn Future<Output = CancellationReason> + Send>>,
}

impl Future for QueryAdmission {
    type Output = Result<QueryConcurrencyPermit, WorkError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().poll_admitted(cx).map(|result| {
            result.map(|admitted| {
                debug_assert!(admitted.window.is_none());
                admitted.permit
            })
        })
    }
}

/// A query permit and, for a result admission, its complete window.
struct AdmittedQuery {
    permit: QueryConcurrencyPermit,
    window: Option<ResultWindowGrant>,
}

/// A pending warehouse query admission that also takes a complete result
/// window in the same dequeue transaction.
#[must_use = "A query admission must be awaited or dropped"]
pub struct ResultQueryAdmission {
    inner: QueryAdmission,
}

impl Future for ResultQueryAdmission {
    type Output = Result<(QueryConcurrencyPermit, ResultWindowGrant), WorkError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.get_mut().inner.poll_admitted(cx).map(|result| {
            result.map(|admitted| {
                let window = admitted
                    .window
                    .expect("a result admission counts its window with its permit");
                (admitted.permit, window)
            })
        })
    }
}

impl QueryAdmission {
    fn poll_admitted(&mut self, cx: &mut Context<'_>) -> Poll<Result<AdmittedQuery, WorkError>> {
        let id = self.id.expect("Query admission polled after completion");
        if let Poll::Ready(reason) = self.cancelled.as_mut().poll(cx) {
            self.id = None;
            self.scope.inner.update(|state| {
                take_request(state, id, false);
            });
            return Poll::Ready(Err(WorkError::Cancelled(reason)));
        }
        let inner = Arc::clone(&self.scope.inner);
        let mut registration = delivery::Registration::new(&inner, id, cx.waker());
        let mut receipt = None;
        inner.update(|state| {
            let request = state.requests.get_mut(&id).unwrap();
            let window = request.window.filter(|_| request.window_counted);
            let result = match &request.state {
                AdmissionState::Waiting => {
                    registration.install(request);
                    return;
                }
                AdmissionState::Granted => Ok(()),
                AdmissionState::Rejected(error) => Err(error.clone()),
            }
            .and_then(|()| state.nodes[&self.scope.id].check(&state.cancellations));
            take_request(state, id, result.is_ok());
            self.id = None;
            receipt = Some(result.map(|()| AdmittedQuery {
                permit: QueryConcurrencyPermit {
                    scope: Some(self.scope.clone()),
                },
                window: window.map(|class| adopt_window(state, &self.scope, class)),
            }));
        });
        receipt.map_or(Poll::Pending, Poll::Ready)
    }
}

impl Drop for QueryAdmission {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.scope.inner.update(|state| {
                take_request(state, id, false);
            });
        }
    }
}

/// Scope-bound stage registration. Its release does not settle remote work.
pub struct StagePermit {
    scope: WorkScope,
    stage: Stage,
}

impl StagePermit {
    pub fn check(&self, scope: &WorkScope, required: Stage) -> Result<(), WorkError> {
        let owner = &self.scope;
        if !Arc::ptr_eq(&owner.inner, &scope.inner) || owner.id != scope.id {
            return Err(WorkError::ForeignAuthority);
        }
        if self.stage != required {
            return Err(WorkError::Conflict);
        }
        scope.check()
    }

    pub fn stage(&self) -> Stage {
        self.stage
    }
    pub fn release(self) {
        drop(self);
    }
}

impl Drop for StagePermit {
    fn drop(&mut self) {
        self.scope.inner.update(|state| {
            let node = state.nodes.get_mut(&self.scope.id).expect("live stage");
            assert!(node.stages.remove(&self.stage));
            match self.stage {
                Stage::Preparation => state.preparation -= 1,
                Stage::Execution => state.execution -= 1,
            }
            state.collect(self.scope.id);
        });
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod delivery_tests;
