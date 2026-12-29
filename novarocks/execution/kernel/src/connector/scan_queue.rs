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

//! The per-(task attempt, plan node) dynamic split queue.
//!
//! Responsibilities:
//! - Owns the runtime stream of splits a scan receives after its plan was
//!   frozen, one queue per plan node inside one task attempt.
//! - Enforces the wire contract locally: monotonic sequence watermarks,
//!   idempotent duplicate suppression, an idempotent terminal marker, and a
//!   retained-byte window that a sender can use for backpressure.
//!
//! Key exported interfaces:
//! - Types: `SplitQueueRegistry`, `TaskAttemptSplitQueues`, `SplitQueue`,
//!   `TaskAttemptKey`, `SplitQueueConfig`, `SplitPoll`, `SplitOfferOutcome`,
//!   `SplitQueueStats`, `SplitQueueError`, `SplitQueueErrorKind`,
//!   `ScheduledSplitFacts`.
//!
//! Current limitations:
//! - This is queue ownership only. It creates no lifecycle entry, extends no
//!   retention, and performs no cross-attempt recovery: an attempt's queues are
//!   born with the attempt and die with it.
//!
//! Connector neutrality: the queue moves role-owned received splits and reads
//! only their sequence, plan node, and retained size. It
//! imports neither a wire model nor a connector implementation.
// Design: ADR-0123 (docs/adr/ADR-0123-task-update-watermark-retry-delivery.md)

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use novarocks_cluster_types::UniqueId;
use novarocks_execution_types::{
    DomainConflict, DomainProgression, QueryExecutionId, SplitOffer, SplitSequence, SplitWatermark,
};

use crate::runtime::observable::Observable;

/// The facts this queue needs from one scheduled split.
///
/// The queue is generic over this narrow view rather than over a wire type.
/// Roles recover their own received split before entering the queue, so
/// ordering, duplicate suppression, and budget rules cannot reach a connector
/// variant.
pub trait ScheduledSplitFacts: Send + Sync + 'static {
    /// Monotonic within one (task attempt, plan node).
    fn sequence_id(&self) -> u64;

    /// The plan node whose queue this split belongs to.
    fn plan_node_id(&self) -> i32;

    /// Retained-byte estimate charged against the queue's ceiling.
    fn retained_size_in_bytes(&self) -> u64;
}

/// Why one split offer was rejected.
///
/// Every variant is terminal for that offer: the queue is never partially
/// updated, and a rejected sequence is never silently overwritten.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum SplitQueueErrorKind {
    /// The assignment names a plan node other than the queue it reached.
    PlanNodeMismatch,
    /// The batch did not strictly increase.
    SequenceConflict,
    /// A previously unseen sequence arrived after this plan node's terminal
    /// marker.
    AfterNoMoreSplits,
    /// The queue was closed; it accepts nothing further.
    Closed,
    /// The resulting queue size cannot be represented or reserved.
    ResourceExhausted,
}

impl fmt::Display for SplitQueueErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::PlanNodeMismatch => "plan node mismatch",
            Self::SequenceConflict => "sequence conflict",
            Self::AfterNoMoreSplits => "split after no-more-splits",
            Self::Closed => "queue closed",
            Self::ResourceExhausted => "resource exhausted",
        })
    }
}

/// A typed rejection of one split offer.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SplitQueueError {
    kind: SplitQueueErrorKind,
    plan_node_id: i32,
    sequence_id: Option<u64>,
    detail: String,
    resource: Option<novarocks_failure_types::ResourceFacts>,
}

impl SplitQueueError {
    pub fn new(
        kind: SplitQueueErrorKind,
        plan_node_id: i32,
        sequence_id: Option<u64>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            plan_node_id,
            sequence_id,
            detail: detail.into(),
            resource: None,
        }
    }

    pub const fn kind(&self) -> SplitQueueErrorKind {
        self.kind
    }

    pub const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }

    pub const fn sequence_id(&self) -> Option<u64> {
        self.sequence_id
    }

    pub fn detail(&self) -> &str {
        &self.detail
    }
}

impl fmt::Display for SplitQueueError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} for plan node {}",
            self.kind, self.plan_node_id
        )?;
        if let Some(sequence_id) = self.sequence_id {
            write!(formatter, " sequence {sequence_id}")?;
        }
        write!(formatter, ": {}", self.detail)
    }
}

impl std::error::Error for SplitQueueError {}

impl novarocks_failure_types::FailureProjection for SplitQueueError {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason as R;
        use novarocks_failure_types::*;
        let (class, reason) = match self.kind {
            SplitQueueErrorKind::PlanNodeMismatch => {
                (FailureClass::Invariant, R::SplitPlanNodeMismatch)
            }
            SplitQueueErrorKind::SequenceConflict => {
                (FailureClass::Invariant, R::SplitSequenceConflict)
            }
            SplitQueueErrorKind::AfterNoMoreSplits => {
                (FailureClass::Invariant, R::SplitAfterNoMore)
            }
            SplitQueueErrorKind::Closed => {
                return FailureFact::stop_observation(R::SplitQueueClosed.reason());
            }
            SplitQueueErrorKind::ResourceExhausted => (FailureClass::Resource, R::SplitQueueBytes),
        };
        let fact = FailureFact::new(class, reason.reason());
        match self.resource {
            Some(resource) => fact.with_resource(resource),
            None => fact,
        }
    }
}

/// The queue owns the facts that refuse a controlled consumption reservation.
#[cfg(novarocks_dev_controls)]
#[derive(Debug)]
pub enum TestConsumptionGateFailure {
    Closed { plan_node_id: i32 },
    AlreadyHeld { plan_node_id: i32 },
}
#[cfg(novarocks_dev_controls)]
impl fmt::Display for TestConsumptionGateFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Closed { plan_node_id } => write!(
                f,
                "cannot gate closed split queue for plan node {plan_node_id}"
            ),
            Self::AlreadyHeld { plan_node_id } => write!(
                f,
                "split queue for plan node {plan_node_id} already has a held consumption gate"
            ),
        }
    }
}
#[cfg(novarocks_dev_controls)]
impl std::error::Error for TestConsumptionGateFailure {}
#[cfg(novarocks_dev_controls)]
impl novarocks_failure_types::FailureProjection for TestConsumptionGateFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason as R;
        use novarocks_failure_types::*;
        match self {
            Self::Closed { .. } => FailureFact::stop_observation(R::SplitQueueClosed.reason()),
            Self::AlreadyHeld { .. } => FailureFact::new(
                FailureClass::Invariant,
                R::SplitConsumptionGateAlreadyHeld.reason(),
            ),
        }
    }
}

/// Scheduling window reported to the split sender.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitQueueConfig {
    /// Sender pacing threshold. A whole accepted segment can cross it.
    pub window_bytes: u64,
}

impl Default for SplitQueueConfig {
    fn default() -> Self {
        Self {
            // Roles select their protocol budget explicitly. Execution has no
            // dependency on the central wire contract.
            window_bytes: 64 * 1024 * 1024,
        }
    }
}

/// The committed prefix, including any earlier receipt lost in transit.
/// A normal stop can leave either data or just the seal outstanding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitOfferOutcome {
    pub watermark: SplitWatermark,
    pub enqueued: usize,
    pub duplicates: usize,
    pub no_demand: bool,
    pub newly_sealed: bool,
}

/// Observable depth of one plan-node queue.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SplitQueueStats {
    pub queued_splits: usize,
    pub queued_bytes: u64,
    /// Number of splits skipped because their sequence was at or below the
    /// accepted watermark. This is observability only: it never retains or
    /// compares split payloads.
    pub duplicate_splits_skipped: u64,
    pub dequeued_through: Option<u64>,
    pub max_accepted_sequence: Option<u64>,
    pub no_more_splits: bool,
    pub closed: bool,
}

/// The result of asking a queue for its next split.
///
/// Three states, because an empty queue is not end of stream: only a drained
/// terminal marker or a close is.
#[derive(Debug)]
pub enum SplitPoll<S> {
    /// One split is ready to run.
    Ready(S),
    /// Nothing right now. The caller parks and is woken through
    /// [`SplitQueue::observable`].
    Blocked,
    /// No split will ever be produced again: drained after the terminal marker,
    /// or closed.
    Exhausted,
}

struct SplitQueueState<S> {
    pending: VecDeque<S>,
    dequeued_through: Option<u64>,
    watermark: SplitWatermark,
    queued_bytes: u64,
    duplicate_splits_skipped: u64,
    closed: Option<QueueClose>,
    #[cfg(novarocks_dev_controls)]
    consumption_gate: Option<Arc<TestSplitConsumptionGate>>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum QueueClose {
    Stopped,
    NoDemand,
}

/// A finite test owner may pause consumption without stopping split delivery.
/// Releasing it wakes the same queue observation used by ordinary empty input.
#[cfg(novarocks_dev_controls)]
pub struct TestSplitConsumptionGate {
    held: AtomicBool,
    observable: Arc<Observable>,
}
#[cfg(novarocks_dev_controls)]
impl TestSplitConsumptionGate {
    pub fn release(&self) {
        let notify = self.observable.defer_notify();
        if self.held.swap(false, Ordering::AcqRel) {
            notify.arm();
        }
    }
    pub fn is_held(&self) -> bool {
        self.held.load(Ordering::Acquire)
    }
}

#[cfg(novarocks_dev_controls)]
#[derive(Clone, Copy)]
pub enum QueueEvent {
    Offer,
    Dequeue,
    Close,
}

#[cfg(novarocks_dev_controls)]
type QueueObserver = Box<dyn Fn(QueueEvent, SplitQueueStats) + Send + Sync>;

/// One plan node's runtime split queue inside one task attempt.
///
/// Created empty: a task scan may legally start with zero splits and receive
/// all of them later, or receive none at all.
pub struct SplitQueue<S> {
    #[cfg(novarocks_dev_controls)]
    observer: std::sync::OnceLock<QueueObserver>,
    plan_node_id: i32,
    config: SplitQueueConfig,
    state: Mutex<SplitQueueState<S>>,
    observable: Arc<Observable>,
}

/// A group may take a split under its own arbitration lock. Publish the
/// captured transition only after that lock is released. Both ordinary and
/// test observers can synchronously re-enter the consumer.
struct DequeueNotification<'a, S> {
    queue: &'a SplitQueue<S>,
    exhausted: bool,
    #[cfg(novarocks_dev_controls)]
    snapshot: Option<SplitQueueStats>,
}

impl<S> Drop for DequeueNotification<'_, S> {
    fn drop(&mut self) {
        #[cfg(novarocks_dev_controls)]
        if let Some(snapshot) = self.snapshot
            && let Some(observer) = self.queue.observer.get()
        {
            observer(QueueEvent::Dequeue, snapshot);
        }
        if self.exhausted {
            self.queue.observable.notify_observers();
        }
    }
}

impl<S: ScheduledSplitFacts> SplitQueue<S> {
    /// An empty queue for one plan node.
    pub fn new(plan_node_id: i32, config: SplitQueueConfig) -> Arc<Self> {
        Arc::new(Self {
            plan_node_id,
            config,
            #[cfg(novarocks_dev_controls)]
            observer: Default::default(),
            state: Mutex::new(SplitQueueState {
                pending: VecDeque::new(),
                dequeued_through: None,
                watermark: SplitWatermark::empty(),
                queued_bytes: 0,
                duplicate_splits_skipped: 0,
                closed: None,
                #[cfg(novarocks_dev_controls)]
                consumption_gate: None,
            }),
            observable: Arc::new(Observable::new()),
        })
    }

    pub const fn plan_node_id(&self) -> i32 {
        self.plan_node_id
    }

    pub const fn config(&self) -> SplitQueueConfig {
        self.config
    }

    /// Waiters register here. Armed on a new split, on the terminal marker, on
    /// the transition to exhausted, and on close.
    pub fn observable(&self) -> Arc<Observable> {
        Arc::clone(&self.observable)
    }

    /// Offer already decoded local input under the same commit as a remote batch.
    pub fn offer_splits(
        &self,
        plan_node_id: i32,
        splits: Vec<S>,
        no_more_splits: bool,
    ) -> Result<SplitOfferOutcome, SplitQueueError> {
        if plan_node_id != self.plan_node_id
            || splits.iter().any(|s| s.plan_node_id() != plan_node_id)
        {
            return Err(self.error(
                SplitQueueErrorKind::PlanNodeMismatch,
                None,
                "assignment names another scan",
            ));
        }
        let offer = SplitOffer::from_sequences(
            splits.iter().map(ScheduledSplitFacts::sequence_id),
            no_more_splits,
        )
        .ok_or_else(|| {
            self.error(
                SplitQueueErrorKind::SequenceConflict,
                None,
                "expected contiguous nonzero sequences or a seal",
            )
        })?;
        self.offer_with(
            offer,
            |skip| Ok(splits.into_iter().skip(skip).collect()),
            || Ok(()),
        )?
    }

    fn classify(
        &self,
        state: &SplitQueueState<S>,
        offer: SplitOffer,
    ) -> Result<(SplitOfferOutcome, bool), SplitQueueError> {
        let progression = state.watermark.classify_offer(offer);
        let end = offer.range().map(|(_, last)| last.get());
        if let DomainProgression::Conflict(reason) = progression {
            return Err(self.error(
                if reason == DomainConflict::AfterSeal {
                    SplitQueueErrorKind::AfterNoMoreSplits
                } else {
                    SplitQueueErrorKind::SequenceConflict
                },
                end,
                reason.to_string(),
            ));
        }
        let pending = progression == DomainProgression::Apply;
        if pending && state.closed == Some(QueueClose::Stopped) {
            return Err(self.error(
                SplitQueueErrorKind::Closed,
                end,
                "scan stopped before accepting this update",
            ));
        }
        Ok((
            SplitOfferOutcome {
                watermark: state.watermark,
                enqueued: 0,
                duplicates: usize::try_from(state.watermark.duplicate_count(offer)).map_err(
                    |_| {
                        self.error(
                            SplitQueueErrorKind::SequenceConflict,
                            end,
                            "prefix exceeds the addressable batch",
                        )
                    },
                )?,
                no_demand: pending && state.closed == Some(QueueClose::NoDemand),
                newly_sealed: false,
            },
            pending,
        ))
    }

    /// Decode only the new suffix outside the queue lock. Recheck demand at
    /// commit because a consumer may finish during Connector work.
    pub fn offer_with<E>(
        &self,
        offer: SplitOffer,
        decode: impl FnOnce(usize) -> Result<Vec<S>, E>,
        before_commit: impl FnOnce() -> Result<(), E>,
    ) -> Result<Result<SplitOfferOutcome, E>, SplitQueueError> {
        let skip = {
            let mut state = self.state.lock().expect("split queue lock");
            let (current, pending) = self.classify(&state, offer)?;
            if current.no_demand || !pending {
                if let Err(error) = before_commit() {
                    return Ok(Err(error));
                }
                state.duplicate_splits_skipped = state
                    .duplicate_splits_skipped
                    .saturating_add(current.duplicates as u64);
                return Ok(Ok(current));
            }
            current.duplicates
        };
        let decoded = if offer
            .range()
            .is_some_and(|(first, last)| last.get() - first.get() + 1 > skip as u64)
        {
            match decode(skip) {
                Ok(v) => v,
                Err(error) => return Ok(Err(error)),
            }
        } else {
            Vec::new()
        };
        let notify = self.observable.defer_notify();
        let mut state = self.state.lock().expect("split queue lock");
        let (mut outcome, _) = self.classify(&state, offer)?;
        if outcome.no_demand {
            if let Err(error) = before_commit() {
                return Ok(Err(error));
            }
            return Ok(Ok(outcome));
        }
        let skip_decoded = outcome.duplicates - skip;
        let suffix = decoded.get(skip_decoded..).ok_or_else(|| {
            self.error(
                SplitQueueErrorKind::SequenceConflict,
                None,
                "decoded suffix too short",
            )
        })?;
        let fresh = suffix.len();
        let mut added_queued_bytes = 0u128;
        let mut through = state
            .watermark
            .accepted_through()
            .map_or(0, SplitSequence::get);
        for split in suffix {
            if split.plan_node_id() != self.plan_node_id
                || through.checked_add(1) != Some(split.sequence_id())
            {
                return Err(self.error(
                    SplitQueueErrorKind::SequenceConflict,
                    Some(split.sequence_id()),
                    "decoded split does not match the offered scan and sequence",
                ));
            }
            through = split.sequence_id();
            added_queued_bytes += u128::from(split.retained_size_in_bytes());
        }
        let committed = state.watermark.apply_offer(offer);
        if committed.accepted_through().map_or(0, SplitSequence::get) != through {
            return Err(self.error(
                SplitQueueErrorKind::SequenceConflict,
                Some(through),
                "decoded suffix does not cover the offered range",
            ));
        }
        let projected_queued = u128::from(state.queued_bytes) + added_queued_bytes;
        if projected_queued > u128::from(u64::MAX) {
            let mut error = self.error(
                SplitQueueErrorKind::ResourceExhausted,
                None,
                format!("offer would overflow the queued byte counter ({projected_queued})"),
            );
            // These are the queue owner's retained charges, not physical live
            // heap bytes. A request outside the wire quantity range stays
            // unknown in that field; it is never silently saturated to fit.
            use novarocks_failure_types::{ResourceDimension, ResourceFacts, ResourceScope};
            error.resource = Some(ResourceFacts {
                request_scope: Some(ResourceScope::Task),
                constraint_scope: Some(ResourceScope::Task),
                dimension: ResourceDimension::Bytes,
                requested: u64::try_from(added_queued_bytes).ok(),
                required_growth: u64::try_from(added_queued_bytes).ok(),
                committed: Some(state.queued_bytes),
                limit: Some(u64::MAX),
                live: None,
            });
            return Err(error);
        }
        let previous_capacity = state.pending.capacity();
        state.pending.try_reserve(fresh).map_err(|error| {
            self.error(
                SplitQueueErrorKind::ResourceExhausted,
                None,
                format!("cannot reserve split queue: {error}"),
            )
        })?;
        if let Err(error) = before_commit() {
            state.pending.shrink_to(previous_capacity);
            return Ok(Err(error));
        }
        state.pending.extend(decoded.into_iter().skip(skip_decoded));
        state.queued_bytes = projected_queued as u64;
        state.duplicate_splits_skipped = state
            .duplicate_splits_skipped
            .saturating_add(outcome.duplicates as u64);
        outcome.enqueued = fresh;
        outcome.newly_sealed = committed.no_more_splits() && !state.watermark.no_more_splits();
        state.watermark = committed;
        outcome.watermark = committed;
        if fresh > 0 || outcome.newly_sealed {
            notify.arm();
        }
        #[cfg(novarocks_dev_controls)]
        self.observe(QueueEvent::Offer, state);
        Ok(Ok(outcome))
    }

    #[cfg(novarocks_dev_controls)]
    pub fn bind_observer(
        &self,
        observer: impl Fn(QueueEvent, SplitQueueStats) + Send + Sync + 'static,
    ) {
        assert!(self.observer.set(Box::new(observer)).is_ok());
    }

    #[cfg(novarocks_dev_controls)]
    fn observe(&self, event: QueueEvent, state: std::sync::MutexGuard<'_, SplitQueueState<S>>) {
        if let Some(observer) = self.observer.get() {
            let snapshot = Self::snapshot(&state);
            drop(state);
            observer(event, snapshot);
        }
    }

    /// Reserves a real input-consumption pause before a test-faulted enqueue.
    /// A closed queue can never be reopened, including by a controlled test.
    #[cfg(novarocks_dev_controls)]
    pub fn reserve_test_consumption_gate(
        &self,
    ) -> Result<Arc<TestSplitConsumptionGate>, TestConsumptionGateFailure> {
        let mut state = self.state.lock().expect("split queue lock");
        if state.closed.is_some() {
            return Err(TestConsumptionGateFailure::Closed {
                plan_node_id: self.plan_node_id,
            });
        }
        if state
            .consumption_gate
            .as_ref()
            .is_some_and(|gate| gate.is_held())
        {
            return Err(TestConsumptionGateFailure::AlreadyHeld {
                plan_node_id: self.plan_node_id,
            });
        }
        let gate = Arc::new(TestSplitConsumptionGate {
            held: AtomicBool::new(true),
            observable: Arc::clone(&self.observable),
        });
        state.consumption_gate = Some(Arc::clone(&gate));
        Ok(gate)
    }

    /// Take the next split, or report why there is none.
    pub fn poll(&self) -> SplitPoll<S> {
        self.poll_deferred().0
    }

    /// The progress watermark advances now. Drop the returned notification
    /// outside any surrounding admission locks.
    pub fn poll_deferred(&self) -> (SplitPoll<S>, impl Drop + '_) {
        let mut notification = DequeueNotification {
            queue: self,
            exhausted: false,
            #[cfg(novarocks_dev_controls)]
            snapshot: None,
        };
        let mut state = self.state.lock().expect("split queue lock");
        if state.closed.is_some() {
            return (SplitPoll::Exhausted, notification);
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(gate) = state.consumption_gate.as_ref() {
            if gate.is_held() {
                return (SplitPoll::Blocked, notification);
            }
            state.consumption_gate = None;
        }
        if let Some(split) = state.pending.pop_front() {
            state.dequeued_through = Some(split.sequence_id());
            state.queued_bytes = state
                .queued_bytes
                .saturating_sub(split.retained_size_in_bytes());
            // Popping the last split of a terminated plan node is itself a
            // state change siblings must observe, otherwise a driver parked on
            // "blocked" would never learn that the queue is now exhausted.
            notification.exhausted = state.pending.is_empty() && state.watermark.no_more_splits();
            #[cfg(novarocks_dev_controls)]
            if self.observer.get().is_some() {
                notification.snapshot = Some(Self::snapshot(&state));
            }
            return (SplitPoll::Ready(split), notification);
        }
        if state.watermark.no_more_splits() {
            return (SplitPoll::Exhausted, notification);
        }
        (SplitPoll::Blocked, notification)
    }

    /// Close the queue and wake every waiter exactly once.
    ///
    /// This is also the cancellation path. It is idempotent, drops any split
    /// still queued (nothing will run it), and leaves no waiter parked.
    pub fn close(&self) {
        self.close_with(QueueClose::Stopped)
    }

    /// The consumer has its result and needs no further input.
    pub fn finish_demand(&self) {
        self.close_with(QueueClose::NoDemand)
    }

    fn close_with(&self, reason: QueueClose) {
        let notify = self.observable.defer_notify();
        let mut state = self.state.lock().expect("split queue lock");
        if state.closed.is_some() {
            return;
        }
        state.closed = Some(reason);
        #[cfg(novarocks_dev_controls)]
        let gate = state.consumption_gate.take();
        state.pending.clear();
        state.queued_bytes = 0;
        #[cfg(novarocks_dev_controls)]
        self.observe(QueueEvent::Close, state);
        #[cfg(not(novarocks_dev_controls))]
        drop(state);
        #[cfg(novarocks_dev_controls)]
        if let Some(gate) = gate {
            gate.release();
        }
        notify.arm();
    }

    /// Whether more splits may still arrive. Mirrors the scan dispatch latch so
    /// a source operator can combine both the same way.
    pub fn has_more(&self) -> bool {
        let state = self.state.lock().expect("split queue lock");
        !state.closed.is_some() && !state.watermark.no_more_splits()
    }

    pub fn queue_empty(&self) -> bool {
        let state = self.state.lock().expect("split queue lock");
        state.pending.is_empty()
    }

    /// Whether the queue can never produce another split.
    pub fn is_exhausted(&self) -> bool {
        let state = self.state.lock().expect("split queue lock");
        state.closed.is_some() || (state.watermark.no_more_splits() && state.pending.is_empty())
    }

    pub fn no_more_splits(&self) -> bool {
        let state = self.state.lock().expect("split queue lock");
        state.watermark.no_more_splits()
    }

    pub fn is_closed(&self) -> bool {
        let state = self.state.lock().expect("split queue lock");
        state.closed.is_some()
    }

    pub fn progress(
        &self,
        node: novarocks_execution_types::PlanNodeId,
    ) -> novarocks_execution_types::SplitProgress {
        debug_assert_eq!(node.get(), self.plan_node_id);
        let stats = self.stats();
        novarocks_execution_types::SplitProgress {
            plan_node_id: node,
            received_through: stats.max_accepted_sequence,
            dequeued_through: stats.dequeued_through,
            queued_items: stats.queued_splits as u64,
            queued_bytes: stats.queued_bytes,
            window_bytes: self.config.window_bytes,
            closed: stats.closed,
        }
    }

    pub fn stats(&self) -> SplitQueueStats {
        let state = self.state.lock().expect("split queue lock");
        Self::snapshot(&state)
    }

    fn snapshot(state: &SplitQueueState<S>) -> SplitQueueStats {
        SplitQueueStats {
            queued_splits: state.pending.len(),
            dequeued_through: state.dequeued_through,
            queued_bytes: state.queued_bytes,
            duplicate_splits_skipped: state.duplicate_splits_skipped,
            max_accepted_sequence: state.watermark.accepted_through().map(SplitSequence::get),
            no_more_splits: state.watermark.no_more_splits(),
            closed: state.closed.is_some(),
        }
    }

    fn error(
        &self,
        kind: SplitQueueErrorKind,
        sequence_id: Option<u64>,
        detail: impl Into<String>,
    ) -> SplitQueueError {
        SplitQueueError::new(kind, self.plan_node_id, sequence_id, detail)
    }
}

/// The task attempt one set of queues belongs to.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct SplitQueueKey {
    execution_id: QueryExecutionId,
    task_key: UniqueId,
}

impl SplitQueueKey {
    pub const fn new(execution_id: QueryExecutionId, task_key: UniqueId) -> Self {
        Self {
            execution_id,
            task_key,
        }
    }

    pub const fn execution_id(&self) -> QueryExecutionId {
        self.execution_id
    }

    pub const fn task_key(&self) -> UniqueId {
        self.task_key
    }
}

impl fmt::Display for SplitQueueKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "query={} attempt={} task_key={}",
            self.execution_id.query_id(),
            self.execution_id.attempt_id().get(),
            self.task_key
        )
    }
}

/// Every plan-node queue of exactly one task attempt.
///
/// The attempt id is part of the key, so a retry never reaches these queues: it
/// keys a different entry, which is allocated fresh with an empty sequence
/// space. There is no reopen, so a handle to a closed
/// attempt can never be revived into a live one.
pub struct SplitQueues<S> {
    key: SplitQueueKey,
    config: SplitQueueConfig,
    nodes: std::collections::BTreeMap<i32, Arc<SplitQueue<S>>>,
    closed: AtomicBool,
}

impl<S: ScheduledSplitFacts> SplitQueues<S> {
    fn new(
        key: SplitQueueKey,
        config: SplitQueueConfig,
        members: impl IntoIterator<Item = i32>,
    ) -> Arc<Self> {
        Arc::new(Self {
            key,
            config,
            nodes: members
                .into_iter()
                .map(|id| (id, SplitQueue::new(id, config)))
                .collect(),
            closed: AtomicBool::new(false),
        })
    }

    pub const fn key(&self) -> SplitQueueKey {
        self.key
    }

    pub const fn config(&self) -> SplitQueueConfig {
        self.config
    }

    /// Look up the installed queue, including its final state after closure.
    pub fn queue(&self, plan_node_id: i32) -> Option<Arc<SplitQueue<S>>> {
        self.nodes.get(&plan_node_id).map(Arc::clone)
    }

    pub fn queues(&self) -> impl Iterator<Item = (i32, &Arc<SplitQueue<S>>)> {
        self.nodes.iter().map(|(&id, queue)| (id, queue))
    }

    pub fn stats(&self) -> Vec<(i32, SplitQueueStats)> {
        self.nodes.iter().map(|(&id, q)| (id, q.stats())).collect()
    }

    /// Close every queue of this attempt. Each original queue wakes once.
    pub fn close(&self) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        for queue in self.nodes.values() {
            queue.close();
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// The owner of every live task attempt's split queues in one process role.
///
/// This is a plain owned object, deliberately not a process global: it is
/// created by whatever already owns query-scoped runtime state and dies with
/// it.
pub struct SplitQueueRegistry<S> {
    attempts: Mutex<HashMap<SplitQueueKey, Arc<SplitQueues<S>>>>,
}

impl<S: ScheduledSplitFacts> SplitQueueRegistry<S> {
    pub fn new() -> Self {
        Self {
            attempts: Mutex::new(HashMap::new()),
        }
    }

    /// The queues of one task attempt, created on first use.
    ///
    /// Idempotent for one key: the same attempt always sees the same queues.
    /// A different attempt is a different key and therefore a different, empty
    /// set of queues; no state from an earlier attempt can reach it.
    pub fn open_attempt(
        &self,
        key: SplitQueueKey,
        config: SplitQueueConfig,
        members: impl IntoIterator<Item = i32>,
    ) -> Arc<SplitQueues<S>> {
        let mut attempts = self.attempts.lock().expect("split queue registry lock");
        Arc::clone(
            attempts
                .entry(key)
                .or_insert_with(|| SplitQueues::new(key, config, members)),
        )
    }

    pub fn attempt(&self, key: SplitQueueKey) -> Option<Arc<SplitQueues<S>>> {
        let attempts = self.attempts.lock().expect("split queue registry lock");
        attempts.get(&key).map(Arc::clone)
    }

    /// Drop one attempt's queues and close them. Idempotent; returns whether
    /// this call was the one that removed the entry.
    pub fn close_attempt(&self, key: SplitQueueKey) -> bool {
        let attempt = {
            let mut attempts = self.attempts.lock().expect("split queue registry lock");
            attempts.remove(&key)
        };
        match attempt {
            Some(attempt) => {
                attempt.close();
                true
            }
            None => false,
        }
    }

    /// Drop every queue owned by one query execution. The lifecycle owner uses
    /// this only after the attempt reaches its bounded terminal tombstone, so
    /// a late TaskUpdate can still confirm an already accepted watermark.
    pub fn close_execution(&self, execution_id: QueryExecutionId) -> usize {
        let attempts = {
            let mut attempts = self.attempts.lock().expect("split queue registry lock");
            let keys = attempts
                .keys()
                .filter(|key| key.execution_id() == execution_id)
                .copied()
                .collect::<Vec<_>>();
            keys.into_iter()
                .filter_map(|key| attempts.remove(&key))
                .collect::<Vec<_>>()
        };
        let count = attempts.len();
        for attempt in attempts {
            attempt.close();
        }
        count
    }

    pub fn len(&self) -> usize {
        let attempts = self.attempts.lock().expect("split queue registry lock");
        attempts.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl<S: ScheduledSplitFacts> Default for SplitQueueRegistry<S> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
