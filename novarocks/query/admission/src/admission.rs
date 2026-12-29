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
    ConfigurationManager, DefaultGroup, Manager, QueueLimit, ResourceGroup, ResourceGroupPath,
    SelectionCriteria, StatementScheduling,
};
#[cfg(all(test, loom))]
use loom::sync::Mutex;
use novarocks_resource_api::{CountedPosition, PositionCount};
#[cfg(not(all(test, loom)))]
use std::sync::Mutex;
use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Waker},
    time::Duration,
};
use tokio::time::Instant;
mod delivery;
mod policy;
mod tree;
mod usage;
use delivery::Notifications;
use rand::Rng;
pub use tree::QuotaRefresh;
#[cfg(any(test, novarocks_dev_controls))]
pub use tree::observation::{
    MemoryEvent, MemoryEventKind, QuotaEvent, QuotaEventKind, QuotaSample,
};
pub use tree::statistics::*;
use tree::{GroupId, Placement, Queue, RequestId};
pub use usage::{MemorySummary, Usage, UsageSource};

/// Read-only admission facts. History may retain these without keeping a root,
/// a permit or a wake target alive. The authority writes the decision once,
/// under the same lock that transfers the running place.
#[derive(Clone, Debug, Default)]
pub struct StatementAdmission {
    events: Arc<AdmissionEvents>,
}

#[derive(Debug, Default)]
struct AdmissionEvents {
    position: OnceLock<(std::sync::Weak<Scheduler>, RequestId)>,
    blocked: OnceLock<Arc<AdmissionPath>>,
    grant: OnceLock<Arc<AdmissionPath>>,
    submitted: OnceLock<(Instant, Option<Instant>)>,
    end: OnceLock<QueueEnd>,
    path: OnceLock<ResourceGroupPath>,
    queued_at: OnceLock<Instant>,
    decision: OnceLock<Decision>,
    released: OnceLock<Instant>,
    #[cfg(any(test, novarocks_dev_controls))]
    quota_queued: OnceLock<QuotaEvent>,
    #[cfg(any(test, novarocks_dev_controls))]
    quota_granted: OnceLock<QuotaEvent>,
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

#[derive(Clone, Copy, Debug)]
enum QueueEnd {
    Claimed(Instant),
    FailedBeforeClaim(Instant),
}

/// A single projection cannot acquire later events while being serialized.
#[derive(Clone, Debug)]
pub struct AdmissionObservation {
    pub blocked: Option<Arc<AdmissionPath>>,
    pub grant: Option<Arc<AdmissionPath>>,
    submitted: Option<(Instant, Option<Instant>)>,
    end: Option<QueueEnd>,
    group: Option<ResourceGroupPath>,
    queued: Option<Instant>,
    decision: Option<Decision>,
    released: Option<Instant>,
}

impl AdmissionObservation {
    pub fn claimed_at(&self) -> Option<Instant> {
        match self.end {
            Some(QueueEnd::Claimed(at)) => Some(at),
            _ => None,
        }
    }

    /// Trino dispatch time includes scheduling after the group grant.
    pub fn queued_duration(&self, now: Instant) -> Duration {
        let Some((start, deadline)) = self.submitted else {
            return Duration::ZERO;
        };
        let end = match self.end {
            Some(QueueEnd::Claimed(at) | QueueEnd::FailedBeforeClaim(at)) => at,
            None => deadline.map_or(now, |at| at.min(now)),
        };
        end.saturating_duration_since(start)
    }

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
    pub(crate) fn failed(&self, at: Instant) {
        self.events
            .end
            .get_or_init(|| QueueEnd::FailedBeforeClaim(at));
    }

    pub fn snapshot(&self) -> AdmissionObservation {
        // Events are published once, in the opposite order. Read dependencies last.
        AdmissionObservation {
            released: self.events.released.get().copied(),
            end: self.events.end.get().copied(),
            submitted: self.events.submitted.get().copied(),
            decision: self.events.decision.get().cloned(),
            grant: self.events.grant.get().cloned(),
            blocked: self.events.blocked.get().cloned(),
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

    fn record_release(&self, at: Instant) {
        self.events.released.set(at).expect("one return per grant");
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

fn uniform_draw(total: u128) -> u128 {
    rand::thread_rng().gen_range(0..total)
}

struct Scheduler {
    manager: Manager,
    queue: Mutex<Queue>,
    notify: Box<dyn Fn(Waker) + Send + Sync>,
}

#[derive(Clone)]
pub struct QueryAdmission(Arc<Scheduler>);

struct Request {
    observation: StatementAdmission,
    usage: OnceLock<Arc<dyn UsageSource>>,
    #[cfg(any(test, novarocks_dev_controls))]
    quota_observer: tree::observation::Observer,
    #[cfg(any(test, novarocks_dev_controls))]
    memory_observer: OnceLock<tree::observation::MemoryObserver>,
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
    Queued(RequestId, Option<PositionCount>),
    Granted(RequestId, Option<CountedPosition>),
    Claimed(RequestId),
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
        Ok(Self::install(
            Manager::Default(DefaultGroup::new(&config)),
            notify,
        ))
    }

    pub fn with_manager(
        manager: Arc<dyn ConfigurationManager>,
        notify: impl Fn(Waker) + Send + Sync + 'static,
    ) -> Self {
        Self::install(Manager::File(manager), notify)
    }

    fn install(manager: Manager, notify: impl Fn(Waker) + Send + Sync + 'static) -> Self {
        Self(Arc::new(Scheduler {
            manager,
            queue: Mutex::new(Queue::default()),
            notify: Box::new(notify),
        }))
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
            while let Some(request) = queue.first_waiter() {
                request.review(queue, notifications, |_| Instant::now());
            }
        });
    }

    pub fn snapshot(&self) -> AdmissionSnapshot {
        self.0.queue.lock().unwrap().snapshot()
    }

    /// An identity exists before any eligibility decision or queue event.
    pub fn statement(&self) -> Arc<StatementPlace> {
        let state = State::default();
        Arc::new(StatementPlace {
            scheduler: self.clone(),
            request: Arc::new(Request {
                observation: state.record.admission.clone(),
                usage: OnceLock::new(),
                #[cfg(any(test, novarocks_dev_controls))]
                quota_observer: Arc::default(),
                #[cfg(any(test, novarocks_dev_controls))]
                memory_observer: OnceLock::new(),
                state: Mutex::new(state),
            }),
        })
    }

    fn update<T>(&self, apply: impl FnOnce(&mut Queue, &mut Notifications) -> T) -> T {
        let mut pending = Notifications::default();
        let result = apply(&mut self.0.queue.lock().unwrap(), &mut pending);
        pending.deliver(&self.0.notify);
        result
    }

    // Design: ADR-0422 (docs/adr/ADR-0422-admit-statements-through-hierarchical-resource-groups.md)
    fn advance(
        queue: &mut Queue,
        root: GroupId,
        pending: &mut Notifications,
        mut draw: impl FnMut(u128) -> u128,
        mut now: impl FnMut(&Queue) -> Instant,
    ) {
        while queue.open {
            let Some(request) = queue.select_waiter(root, &mut draw) else {
                break;
            };
            request.review(queue, pending, &mut now);
        }
    }
}

impl Request {
    fn source(&self) -> &Arc<dyn UsageSource> {
        self.usage.get().expect("submitted statement usage")
    }

    fn bind_usage(&self, usage: &Arc<dyn UsageSource>) {
        assert!(
            self.usage.set(usage.clone()).is_ok(),
            "one usage source per request"
        );
    }

    fn review(
        &self,
        queue: &mut Queue,
        pending: &mut Notifications,
        now: impl FnOnce(&Queue) -> Instant,
    ) {
        let mut state = self.state.lock().unwrap();
        let Phase::Queued(id, window) = std::mem::take(&mut state.phase) else {
            unreachable!("only queued requests can be selected")
        };
        let at = now(queue);
        state.record.refresh(at);
        if !queue.open || state.record.outcome != DecisionOutcome::Open {
            queue.withdraw(id);
            #[cfg(any(test, novarocks_dev_controls))]
            queue.record_departure(id, MemoryEventKind::Withdrawn, pending);
            self.reject(&mut state, AdmissionError::Closed, at);
        } else {
            self.grant(&mut state, queue, id, None, window, at);
            #[cfg(any(test, novarocks_dev_controls))]
            queue.record_position(id, self, MemoryEventKind::Granted, pending);
        }
        pending.wake.extend(state.waiter.take());
    }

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
        id: RequestId,
        direct: Option<GroupId>,
        window: Option<PositionCount>,
        at: Instant,
    ) {
        queue.grant(id, direct, self, at);
        state.phase = Phase::Granted(id, window.map(|slot| slot.acquire()));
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

    /// Include synchronous work before placing the request in the tree.
    pub fn begin_submission(&self) {
        self.request.observation.events.submitted.get_or_init(|| {
            let now = Instant::now();
            (
                now,
                self.request.state.lock().unwrap().record.next_deadline(),
            )
        });
    }

    pub fn fail_submission(&self, reason: AdmissionError) -> AdmissionError {
        let mut state = self.request.state.lock().unwrap();
        self.request.reject(&mut state, reason, Instant::now())
    }

    pub fn submit(
        self: &Arc<Self>,
        StatementScheduling { group, priority }: StatementScheduling,
        window: Option<PositionCount>,
        usage: Arc<dyn UsageSource>,
    ) -> Result<StatementClaim, AdmissionError> {
        self.begin_submission();
        // Release all temporary configuration contexts after both locks.
        let mut parents = Vec::new();
        self.scheduler.update(|queue, _pending| {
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
            let manager = &self.scheduler.0.manager;
            let selected = manager
                .binding(&group)
                .map_err(|error| self.request.reject(&mut state, error, Instant::now()))?;
            let path = selected.path();
            self.request
                .observation
                .events
                .path
                .set(path.clone())
                .expect("one group per statement");
            queue.begin_update(AdvanceSource::Direct);
            let placement = queue
                .place(&path, selected, &mut parents)
                .map_err(|error| self.request.reject(&mut state, error, Instant::now()))?;
            let at = Instant::now();
            if let Placement::Wait(id) | Placement::Full(_, id) = &placement {
                queue.blocked_path(*id, &self.request.observation);
            }
            match placement {
                Placement::Full(blocked_depth, _) => {
                    let limit = match manager {
                        Manager::Default(_) => QueueLimit::Default,
                        Manager::File(_) => QueueLimit::File { blocked_depth },
                    };
                    return Err(self.request.reject(
                        &mut state,
                        AdmissionError::QueryQueueFull(limit),
                        at,
                    ));
                }
                Placement::Wait(_) if priority.value <= 0 => {
                    return Err(self.request.reject(
                        &mut state,
                        AdmissionError::NonPositiveQueryPriority,
                        at,
                    ));
                }
                Placement::Wait(target) => {
                    self.request.bind_usage(&usage);
                    let id = queue.request_id();
                    self.request
                        .observation
                        .events
                        .position
                        .set((Arc::downgrade(&self.scheduler.0), id))
                        .expect("one original position");
                    self.request
                        .observation
                        .events
                        .queued_at
                        .set(at)
                        .expect("one enqueue");
                    state.phase = Phase::Queued(id, window);
                    queue.enqueue(id, target, priority.value as u32, self.request.clone());
                    #[cfg(any(test, novarocks_dev_controls))]
                    queue.record_enqueue(id, target, at, &self.request.observation);
                    #[cfg(any(test, novarocks_dev_controls))]
                    queue.record_position(id, &self.request, MemoryEventKind::Queued, _pending);
                }
                Placement::Run(target) => {
                    state.record.refresh(at);
                    if let DecisionOutcome::Failed(reason, _) = state.record.outcome.clone() {
                        return Err(self.request.reject(&mut state, reason, at));
                    }
                    self.request.bind_usage(&usage);
                    let id = queue.request_id();
                    self.request
                        .observation
                        .events
                        .position
                        .set((Arc::downgrade(&self.scheduler.0), id))
                        .expect("one original position");
                    self.request
                        .grant(&mut state, queue, id, Some(target), window, at);
                    #[cfg(any(test, novarocks_dev_controls))]
                    queue.record_position(id, &self.request, MemoryEventKind::Granted, _pending);
                }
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
            Phase::Granted(..) | Phase::Claimed(_)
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
        if !matches!(state.phase, Phase::Queued(..) | Phase::Unsubmitted) {
            return false;
        }
        let at = Instant::now();
        state.record.decide(
            DecisionOutcome::Failed(AdmissionError::Cancelled(reason), at),
            at,
        )
    }

    pub fn withdraw_failed(&self) {
        let (original, granted) = {
            let state = self.request.state.lock().unwrap();
            if !matches!(state.record.outcome, DecisionOutcome::Failed(..)) {
                return;
            }
            match state.phase {
                Phase::Queued(id, _) => (id, false),
                Phase::Granted(id, _) => (id, true),
                _ => return,
            }
        };
        // A failed waiter cannot be granted. A granted request may have
        // already returned by the time its final sample is available.
        let sample = granted.then(|| self.request.source().read_usage());
        self.scheduler.update(|queue, pending| {
            let mut state = self.request.state.lock().unwrap();
            let DecisionOutcome::Failed(reason, _) = state.record.outcome.clone() else {
                return;
            };
            let root = match (&state.phase, sample) {
                (Phase::Queued(id, _), None) if *id == original => {
                    let at = Instant::now();
                    queue.begin_update(AdvanceSource::Withdrawal);
                    let root = queue.withdraw(original);
                    #[cfg(any(test, novarocks_dev_controls))]
                    queue.record_departure(original, MemoryEventKind::Withdrawn, pending);
                    self.request.reject(&mut state, reason, at);
                    pending.wake.extend(state.waiter.take());
                    root
                }
                (Phase::Granted(id, _), Some(usage)) if *id == original => {
                    self.return_running(queue, pending, &mut state, original, usage)
                }
                _ => return,
            };
            drop(state);
            QueryAdmission::advance(queue, root, pending, uniform_draw, |_| Instant::now());
        });
    }

    /// Called only on accepted delivery cut or completed publication.
    pub fn settle(&self) -> bool {
        self.settle_with_draw(uniform_draw)
    }

    /// Exercise a single return through the real group and statement indexes.
    /// The draw runs under the admission lock and must not reenter admission.
    #[cfg(novarocks_dev_controls)]
    pub fn settle_with_draw_for_test(&self, draw: impl FnMut(u128) -> u128) -> bool {
        self.settle_with_draw(draw)
    }

    fn settle_with_draw(&self, mut draw: impl FnMut(u128) -> u128) -> bool {
        let Some(sample) = self.claimed_sample() else {
            return false;
        };
        self.scheduler.update(|queue, pending| {
            let Some(root) = self.return_claimed(queue, pending, sample) else {
                return false;
            };
            QueryAdmission::advance(queue, root, pending, &mut draw, |_| Instant::now());
            true
        })
    }

    fn claimed_sample(&self) -> Option<(RequestId, Usage)> {
        let original = {
            let state = self.request.state.lock().unwrap();
            let Phase::Claimed(id) = state.phase else {
                return None;
            };
            id
        };
        Some((original, self.request.source().read_usage()))
    }

    fn return_claimed(
        &self,
        queue: &mut Queue,
        pending: &mut Notifications,
        (original, usage): (RequestId, Usage),
    ) -> Option<GroupId> {
        let mut state = self.request.state.lock().unwrap();
        if !matches!(state.phase, Phase::Claimed(id) if id == original) {
            return None;
        }
        Some(self.return_running(queue, pending, &mut state, original, usage))
    }

    fn return_running(
        &self,
        queue: &mut Queue,
        pending: &mut Notifications,
        state: &mut State,
        id: RequestId,
        usage: Usage,
    ) -> GroupId {
        queue.begin_update(if matches!(state.phase, Phase::Claimed(_)) {
            AdvanceSource::Return
        } else {
            AdvanceSource::UnclaimedReturn
        });
        let (root, at) = queue.release(id, usage, pending);
        state.phase = Phase::Returned;
        self.request.observation.record_release(at);
        root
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
        let now = Instant::now();
        state.record.refresh(now);
        if let DecisionOutcome::Failed(reason, _) = state.record.outcome.clone() {
            drop(state);
            self.finished = true;
            self.place.withdraw_failed();
            return Poll::Ready(Err(reason));
        }
        match &mut state.phase {
            Phase::Queued(..) => {
                std::mem::swap(&mut state.waiter, &mut waiter);
                Poll::Pending
            }
            Phase::Granted(id, position) => {
                let position = position.take();
                state.phase = Phase::Claimed(*id);
                self.place
                    .request
                    .observation
                    .events
                    .end
                    .set(QueueEnd::Claimed(now))
                    .expect("only the original grant can be claimed");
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
