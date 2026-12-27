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
    AdmissionConfig, AdmissionError, CancellationReason, DecisionOutcome, DecisionRecord,
    PlanningTimeLimit,
};
use crate::{
    DefaultGroup, Manager, QueueLimit, ResourceGroup, ResourceGroupPath, SelectionCriteria,
    StatementScheduling,
};
#[cfg(all(test, loom))]
use loom::sync::Mutex;
use novarocks_resource_api::{CountedPosition, PositionCount};
#[cfg(not(all(test, loom)))]
use std::sync::Mutex;
use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::Instant;
mod delivery;
use delivery::Notifications;

/// Read-only admission facts. History may retain these without keeping a root,
/// a permit or a wake target alive. The authority writes the decision once,
/// under the same lock that transfers the running place.
#[derive(Clone, Debug)]
pub struct StatementAdmission {
    events: Arc<AdmissionEvents>,
}

#[derive(Debug, Default)]
struct AdmissionEvents {
    path: OnceLock<ResourceGroupPath>,
    queued_at: OnceLock<Instant>,
    decision: OnceLock<Decision>,
    released: OnceLock<Instant>,
}

#[derive(Clone, Debug)]
enum Decision {
    Granted(Instant),
    Rejected {
        reason: AdmissionError,
        decided_at: Instant,
        removed_at: Option<Instant>,
    },
}

/// A single projection cannot acquire later events while being serialized.
#[derive(Clone, Debug)]
pub struct AdmissionObservation {
    group: Option<ResourceGroupPath>,
    queued: Option<Instant>,
    decision: Option<Decision>,
    released: Option<Instant>,
}

impl AdmissionObservation {
    pub fn group(&self) -> Option<&ResourceGroupPath> {
        self.group.as_ref()
    }
    pub fn queued_at(&self) -> Option<Instant> {
        self.queued
    }
    pub fn dequeued_at(&self) -> Option<Instant> {
        self.queued?;
        match &self.decision {
            Some(Decision::Granted(at)) => Some(*at),
            Some(Decision::Rejected { removed_at, .. }) => *removed_at,
            None => None,
        }
    }
    pub fn rejection(&self) -> Option<(&AdmissionError, Instant)> {
        match &self.decision {
            Some(Decision::Rejected {
                reason, decided_at, ..
            }) => Some((reason, *decided_at)),
            _ => None,
        }
    }
    pub fn granted_at(&self) -> Option<Instant> {
        match self.decision {
            Some(Decision::Granted(at)) => Some(at),
            _ => None,
        }
    }
    pub fn released_at(&self) -> Option<Instant> {
        self.released
    }
    pub fn wait_duration(&self, now: Instant) -> Duration {
        self.queued.map_or(Duration::ZERO, |start| {
            self.dequeued_at()
                .unwrap_or(now)
                .saturating_duration_since(start)
        })
    }
}

impl StatementAdmission {
    pub fn snapshot(&self) -> AdmissionObservation {
        // Events are published once, in the opposite order. Read dependencies last.
        AdmissionObservation {
            released: self.events.released.get().copied(),
            decision: self.events.decision.get().cloned(),
            queued: self.events.queued_at.get().copied(),
            group: self.events.path.get().cloned(),
        }
    }
    pub fn group(&self) -> Option<&ResourceGroupPath> {
        self.events.path.get()
    }
    pub fn queued_at(&self) -> Option<Instant> {
        self.events.queued_at.get().copied()
    }
    pub fn dequeued_at(&self) -> Option<Instant> {
        self.snapshot().dequeued_at()
    }
    pub fn granted_at(&self) -> Option<Instant> {
        self.snapshot().granted_at()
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
        self.queued_at().map_or(Duration::ZERO, |start| {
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

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AdmissionSnapshot {
    pub admitted_queries: usize,
    pub queued_queries: usize,
    pub peak_queued_queries: usize,
}

#[derive(Default)]
struct Queue {
    open: bool,
    waiting: VecDeque<Arc<Request>>,
    running: usize,
    peak: usize,
}

struct Scheduler {
    manager: Manager,
    config: AdmissionConfig,
    queue: Mutex<Queue>,
    notify: Box<dyn Fn(Waker) + Send + Sync>,
}

#[derive(Clone)]
pub struct QueryAdmission(Arc<Scheduler>);

struct Request {
    observation: StatementAdmission,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    record: DecisionRecord,
    phase: Phase,
    waiter: Option<Waker>,
}

#[derive(Default)]
enum Phase {
    #[default]
    Unsubmitted,
    Queued(Option<PositionCount>),
    Granted(Option<CountedPosition>),
    Claimed,
    Returned,
    Rejected,
}

impl QueryAdmission {
    /// The caller supplies a supervised dispatch endpoint, never invoked under
    /// the scheduler or decision lock.
    pub fn new(
        config: AdmissionConfig,
        notify: impl Fn(Waker) + Send + Sync + 'static,
    ) -> Result<Self, AdmissionError> {
        config.validate()?;
        Ok(Self(Arc::new(Scheduler {
            manager: Manager::Default(DefaultGroup::new(&config)),
            config,
            queue: Mutex::new(Queue::default()),
            notify: Box::new(notify),
        })))
    }

    pub fn select(&self, criteria: SelectionCriteria<'_>) -> Result<ResourceGroup, AdmissionError> {
        self.0.manager.select(criteria)
    }
    pub fn open(&self) {
        self.0.queue.lock().unwrap().open = true;
    }

    pub fn close(&self) {
        self.update(|queue, notifications| {
            queue.open = false;
            self.advance(queue, notifications);
        });
    }

    pub fn snapshot(&self) -> AdmissionSnapshot {
        let queue = self.0.queue.lock().unwrap();
        AdmissionSnapshot {
            admitted_queries: queue.running,
            queued_queries: queue.waiting.len(),
            peak_queued_queries: queue.peak,
        }
    }

    /// An identity exists before any eligibility decision or queue event.
    pub fn statement(&self) -> Arc<StatementPlace> {
        Arc::new(StatementPlace {
            scheduler: self.clone(),
            request: Arc::new(Request {
                observation: StatementAdmission {
                    events: Arc::default(),
                },
                state: Mutex::new(State::default()),
            }),
        })
    }

    fn update<T>(&self, apply: impl FnOnce(&mut Queue, &mut Notifications) -> T) -> T {
        let mut pending = Notifications::default();
        let result = apply(&mut self.0.queue.lock().unwrap(), &mut pending);
        pending.deliver(&self.0.notify);
        result
    }

    fn advance(&self, queue: &mut Queue, pending: &mut Notifications) {
        while !queue.open || queue.running < self.0.config.query_concurrency_limit {
            let Some(request) = queue.waiting.pop_front() else {
                break;
            };
            let mut state = request.state.lock().unwrap();
            let Phase::Queued(window) = std::mem::take(&mut state.phase) else {
                unreachable!()
            };
            let now = Instant::now();
            state.record.refresh(now);
            if !queue.open || state.record.outcome != DecisionOutcome::Open {
                request.reject(&mut state, AdmissionError::Closed, now);
            } else {
                request.grant(&mut state, queue, window, now);
            }
            pending.wake.extend(state.waiter.take());
        }
    }
}

impl Request {
    fn reject(&self, state: &mut State, error: AdmissionError, at: Instant) -> AdmissionError {
        state.record.decide(DecisionOutcome::Failed(error, at), at);
        let DecisionOutcome::Failed(reason, decided_at) = &state.record.outcome else {
            unreachable!("sealed statement entered admission")
        };
        self.observation.decide(Decision::Rejected {
            reason: reason.clone(),
            decided_at: *decided_at,
            removed_at: self.observation.queued_at().map(|_| at),
        });
        state.phase = Phase::Rejected;
        reason.clone()
    }

    fn grant(
        &self,
        state: &mut State,
        queue: &mut Queue,
        window: Option<PositionCount>,
        at: Instant,
    ) {
        queue.running += 1;
        state.phase = Phase::Granted(window.map(|slot| slot.acquire()));
        self.observation.decide(Decision::Granted(at));
    }
}

/// One position for the original statement. The scheduler retains only queued
/// request state, so it cannot keep a statement or its permit alive.
pub struct StatementPlace {
    scheduler: QueryAdmission,
    request: Arc<Request>,
}

impl StatementPlace {
    pub fn observation(&self) -> StatementAdmission {
        self.request.observation.clone()
    }

    pub fn belongs_to(&self, scheduler: &QueryAdmission) -> bool {
        Arc::ptr_eq(&self.scheduler.0, &scheduler.0)
    }

    pub fn submit(
        self: &Arc<Self>,
        StatementScheduling { group, priority }: StatementScheduling,
        window: Option<PositionCount>,
    ) -> Result<StatementClaim, AdmissionError> {
        self.scheduler.update(|queue, _| {
            let mut state = self.request.state.lock().unwrap();
            if !matches!(state.phase, Phase::Unsubmitted) {
                return Err(AdmissionError::AlreadySubmitted);
            }
            let now = Instant::now();
            state.record.refresh(now);
            if !queue.open || state.record.outcome != DecisionOutcome::Open {
                return Err(self.request.reject(&mut state, AdmissionError::Closed, now));
            }
            // Design: ADR-0410 (docs/adr/ADR-0410-select-statement-groups-before-applying-session-overrides.md)
            let selected = self.scheduler.0.manager.binding(&group)?;
            self.request
                .observation
                .events
                .path
                .set(selected.path())
                .expect("one group per statement");
            if queue.running < self.scheduler.0.config.query_concurrency_limit {
                self.request.grant(&mut state, queue, window, now);
            } else if queue.waiting.len() >= self.scheduler.0.config.waiting_limit {
                return Err(self.request.reject(
                    &mut state,
                    AdmissionError::QueryQueueFull(QueueLimit::Default),
                    now,
                ));
            } else if priority.value <= 0 {
                return Err(self.request.reject(
                    &mut state,
                    AdmissionError::NonPositiveQueryPriority,
                    now,
                ));
            } else {
                self.request
                    .observation
                    .events
                    .queued_at
                    .set(now)
                    .expect("one enqueue");
                state.phase = Phase::Queued(window);
                queue.waiting.push_back(self.request.clone());
                queue.peak = queue.peak.max(queue.waiting.len());
            }
            Ok(StatementClaim {
                place: self.clone(),
                finished: false,
            })
        })
    }

    pub fn outcome(&self) -> DecisionOutcome {
        self.request.state.lock().unwrap().record.outcome.clone()
    }

    pub fn is_granted(&self) -> bool {
        matches!(
            self.request.state.lock().unwrap().phase,
            Phase::Granted(_) | Phase::Claimed
        )
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.request.state.lock().unwrap().record.next_deadline()
    }

    pub fn bind_deadline(&self, deadline: Option<Instant>) {
        let mut state = self.request.state.lock().unwrap();
        state.record.deadline = deadline;
        state.record.refresh(Instant::now());
    }

    pub fn set_planning(&self, segment: Option<(Instant, PlanningTimeLimit)>) -> DecisionOutcome {
        let mut state = self.request.state.lock().unwrap();
        let now = Instant::now();
        state.record.refresh(now);
        state.record.planning = segment;
        state.record.refresh(now);
        state.record.outcome.clone()
    }

    pub fn check_at(&self, now: Instant) -> DecisionOutcome {
        let mut state = self.request.state.lock().unwrap();
        state.record.refresh(now);
        state.record.outcome.clone()
    }

    pub fn seal_success(&self) -> DecisionOutcome {
        let mut state = self.request.state.lock().unwrap();
        state.record.decide(DecisionOutcome::Sealed, Instant::now());
        state.record.outcome.clone()
    }

    /// Record under the caller's statement lock. Unlink and notify only after
    /// releasing it. For drain expiry use the original absolute cut.
    pub fn record_cancel(
        &self,
        reason: CancellationReason,
        cut: Option<Instant>,
    ) -> (bool, DecisionOutcome) {
        let mut state = self.request.state.lock().unwrap();
        let at = cut.unwrap_or_else(Instant::now);
        let won = state.record.decide(
            DecisionOutcome::Failed(AdmissionError::Cancelled(reason), at),
            at,
        );
        (won, state.record.outcome.clone())
    }

    /// Protocol disconnect may withdraw only before grant.
    pub fn record_if_waiting(&self, reason: CancellationReason) -> bool {
        let mut state = self.request.state.lock().unwrap();
        if !matches!(state.phase, Phase::Queued(_) | Phase::Unsubmitted) {
            return false;
        }
        let at = Instant::now();
        state.record.decide(
            DecisionOutcome::Failed(AdmissionError::Cancelled(reason), at),
            at,
        )
    }

    pub fn withdraw_failed(&self) {
        self.scheduler.update(|queue, pending| {
            let mut state = self.request.state.lock().unwrap();
            if !matches!(state.record.outcome, DecisionOutcome::Failed(..)) {
                return;
            }
            match state.phase {
                Phase::Queued(_) => {
                    queue.waiting.retain(|r| !Arc::ptr_eq(r, &self.request));
                    let DecisionOutcome::Failed(reason, decided_at) = &state.record.outcome else {
                        unreachable!()
                    };
                    self.request.observation.decide(Decision::Rejected {
                        reason: reason.clone(),
                        decided_at: *decided_at,
                        removed_at: Some(Instant::now()),
                    });
                    state.phase = Phase::Rejected;
                    pending.wake.extend(state.waiter.take());
                }
                Phase::Granted(_) => {
                    state.phase = Phase::Returned;
                    self.request.observation.record_release();
                    queue.running -= 1;
                    drop(state);
                    self.scheduler.advance(queue, pending);
                }
                _ => {}
            }
        });
    }

    /// Called only on accepted delivery cut or completed publication.
    pub fn settle(&self) -> bool {
        self.scheduler.update(|queue, pending| {
            let mut state = self.request.state.lock().unwrap();
            if !matches!(state.phase, Phase::Claimed) {
                return false;
            }
            state.phase = Phase::Returned;
            self.request.observation.record_release();
            queue.running -= 1;
            drop(state);
            self.scheduler.advance(queue, pending);
            true
        })
    }
}

impl Drop for StatementPlace {
    fn drop(&mut self) {
        // Last owner exit is the final backstop for an aborted statement.
        self.settle();
    }
}

#[must_use = "poll or withdraw the original admission request"]
pub struct StatementClaim {
    place: Arc<StatementPlace>,
    finished: bool,
}

impl Future for StatementClaim {
    type Output = Result<Option<CountedPosition>, AdmissionError>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut waiter = Some(cx.waker().clone());
        let mut state = self.place.request.state.lock().unwrap();
        state.record.refresh(Instant::now());
        if let DecisionOutcome::Failed(reason, _) = state.record.outcome.clone() {
            drop(state);
            self.finished = true;
            self.place.withdraw_failed();
            return Poll::Ready(Err(reason));
        }
        match &mut state.phase {
            Phase::Queued(_) => {
                std::mem::swap(&mut state.waiter, &mut waiter);
                Poll::Pending
            }
            Phase::Granted(position) => {
                let position = position.take();
                state.phase = Phase::Claimed;
                drop(state);
                self.finished = true;
                Poll::Ready(Ok(position))
            }
            _ => panic!("admission claim polled after completion"),
        }
    }
}

impl Drop for StatementClaim {
    fn drop(&mut self) {
        if !self.finished {
            self.place
                .record_cancel(CancellationReason::Requested, None);
            self.place.withdraw_failed();
        }
    }
}

#[cfg(test)]
mod tests;
