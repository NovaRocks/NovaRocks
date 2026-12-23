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

//! One deterministic covered subscription. Directives are passive decisions;
//! the original Source owns every RPC, credit, result and actual exit. Old
//! generations may still contribute positive facts through their immutable
//! per-frame opening witness, without renewing the current generation.

use super::{
    opening::{COVERED_OPENING_BUDGET, OpeningEligibility, opening_eligibility},
    retry::CoveredRetryBudget,
};
use crate::{
    error::{NodeExecutionObservationFailure as Loss, TaskExecutionError},
    ids::IdSeed,
    input::{
        ObservationEvent, ObservationFact, ObservationFailure, ObservationFailureKind,
        ObservationOpening, ReceivedObservation, SubscriptionPhaseSnapshot,
    },
};
use novarocks_coordination_types::MonotonicInstant;
use novarocks_execution_types::NodeExecutionRef;
use std::{num::NonZeroU64, time::Duration};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubscriptionStatus {
    Dormant,
    AwaitStart,
    Opening,
    Live,
    Backoff { until: MonotonicInstant },
    Exhausted(Loss),
    Fatal(ObservationFailure),
    Stopped,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SubscriptionDirective {
    Open { generation: NonZeroU64 },
    Close { generation: NonZeroU64 },
}
/// A passive observation whose actual opening has passed this generation
/// policy. Entity/status/cursor acceptance still belongs to the original
/// execution owner; this value grants no resource, Source or host access right.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AcceptedObservation(ReceivedObservation);
impl AcceptedObservation {
    pub(crate) fn into_observation(self) -> ReceivedObservation {
        self.0
    }
}
#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::large_enum_variant,
    reason = "the serial observer moves each accepted frame to execution without cloning or allocating a wrapper"
)]
pub enum ObservationDisposition {
    ApplyEntity(AcceptedObservation),
    Ignore,
}

#[derive(Debug)]
pub struct CoveredSubscription {
    node_execution: NodeExecutionRef,
    enabled: bool,
    status: SubscriptionStatus,
    last_generation: u64,
    started_at: Option<MonotonicInstant>,
    opened_at: Option<MonotonicInstant>,
    bookmark: u64,
    catch_up_seen: bool,
    close_needed: bool,
    close_issued: bool,
    actual_exited: bool,
    retry: CoveredRetryBudget,
}
impl CoveredSubscription {
    pub fn new(node_execution: NodeExecutionRef, seed: IdSeed, window: Duration) -> Self {
        let worker_process_bits =
            u128::from_be_bytes(node_execution.worker_process_id().to_bytes());
        Self {
            node_execution,
            enabled: false,
            status: SubscriptionStatus::Dormant,
            last_generation: 0,
            started_at: None,
            opened_at: None,
            bookmark: 0,
            catch_up_seen: false,
            close_needed: false,
            close_issued: false,
            actual_exited: true,
            retry: CoveredRetryBudget::new(window, seed, worker_process_bits),
        }
    }
    pub const fn status(&self) -> SubscriptionStatus {
        self.status
    }
    pub const fn generation(&self) -> Option<NonZeroU64> {
        NonZeroU64::new(self.last_generation)
    }
    pub(crate) fn last_failure(&self) -> Option<Loss> {
        match self.status {
            SubscriptionStatus::Exhausted(reason) => Some(reason),
            SubscriptionStatus::Fatal(failure) => {
                Some(Loss::Subscription(failure.cause.original, failure.kind))
            }
            _ => self.retry.last(),
        }
    }

    /// A terminal decision takes custody of this cause, so later successful
    /// observations cannot retire its original host projection.
    pub(crate) fn take_failure(&mut self) -> Option<Loss> {
        match self.status {
            SubscriptionStatus::Exhausted(_) | SubscriptionStatus::Fatal(_) => self.last_failure(),
            _ => self.retry.take_last(),
        }
    }
    pub fn activate(&mut self) {
        self.enabled = true;
    }
    fn active(&self) -> bool {
        matches!(
            self.status,
            SubscriptionStatus::AwaitStart | SubscriptionStatus::Opening | SubscriptionStatus::Live
        )
    }
    fn final_status(&self) -> bool {
        matches!(
            self.status,
            SubscriptionStatus::Exhausted(_)
                | SubscriptionStatus::Fatal(_)
                | SubscriptionStatus::Stopped
        )
    }
    fn request_close(&mut self) {
        self.close_needed |= self.last_generation != 0 && !self.actual_exited && !self.close_issued;
    }
    pub fn stop(&mut self) {
        self.enabled = false;
        // A later stop must not erase a cause already in adjudication.
        if !self.final_status() {
            self.status = SubscriptionStatus::Stopped;
        }
        self.request_close();
    }
    /// Explicit reconciliation bypasses the previous stream's ordinary-break
    /// budget settlement. It cannot revive an exhausted or final subscription.
    pub fn reconcile(&mut self, now: MonotonicInstant) {
        if self.final_status() || self.last_generation == 0 {
            return;
        }
        self.status = SubscriptionStatus::Backoff { until: now };
        self.request_close();
    }
    pub fn observe_actual_exit(
        &mut self,
        generation: NonZeroU64,
    ) -> Result<(), TaskExecutionError> {
        if generation.get() > self.last_generation {
            return Err(TaskExecutionError::UnknownOperation);
        }
        if generation.get() == self.last_generation {
            self.actual_exited = true;
            self.close_needed = false;
        }
        Ok(())
    }
    /// Only an actual remaining directive supplies an immediate continuation.
    /// While a closed job is still live, no expired backoff timer is replayed.
    pub fn next_deadline(&self, now: MonotonicInstant) -> Option<MonotonicInstant> {
        if self.close_needed {
            return Some(now);
        }
        if !self.enabled {
            return None;
        }
        match self.status {
            SubscriptionStatus::Dormant => Some(now),
            SubscriptionStatus::Backoff { until } if self.actual_exited => Some(until),
            _ => None,
        }
    }
    /// The caller prepays the actual effect/turn unit before this transition.
    /// minimum_generation comes from the latest applied subscription request;
    /// an opening failure without frames still consumes its allocated number.
    pub fn drive(
        &mut self,
        now: MonotonicInstant,
        minimum_generation: NonZeroU64,
    ) -> Result<Option<SubscriptionDirective>, TaskExecutionError> {
        if self.close_needed {
            self.close_needed = false;
            self.close_issued = true;
            return Ok(Some(SubscriptionDirective::Close {
                generation: self.generation().expect("close has original generation"),
            }));
        }
        if !self.enabled {
            return Ok(None);
        }
        if matches!(self.status, SubscriptionStatus::Dormant)
            || matches!(self.status, SubscriptionStatus::Backoff { until } if self.actual_exited && now.has_reached(until))
        {
            let next = self.last_generation.checked_add(1).ok_or_else(|| {
                TaskExecutionError::Schedule("covered stream generation exhausted".into())
            })?;
            let generation =
                NonZeroU64::new(next.max(minimum_generation.get())).expect("positive generation");
            self.last_generation = generation.get();
            self.started_at = None;
            self.opened_at = None;
            self.bookmark = 0;
            self.catch_up_seen = false;
            self.close_issued = false;
            self.actual_exited = false;
            self.status = SubscriptionStatus::AwaitStart;
            return Ok(Some(SubscriptionDirective::Open { generation }));
        }
        Ok(None)
    }
    fn remember_opening(&mut self, opening: ObservationOpening) -> Result<(), TaskExecutionError> {
        if self
            .started_at
            .is_some_and(|started| started != opening.started_at)
            || opening.opened_at.is_some_and(|opened| {
                opened < opening.started_at || self.opened_at.is_some_and(|held| held != opened)
            })
        {
            return Err(TaskExecutionError::Schedule(
                "covered generation changed its immutable actual opening facts".into(),
            ));
        }
        self.started_at = Some(opening.started_at);
        if self.opened_at.is_none()
            && let Some(opened) = opening.opened_at
        {
            self.opened_at = Some(opened);
            self.status = SubscriptionStatus::Live;
        } else if self.opened_at.is_none() {
            self.status = SubscriptionStatus::Opening;
        }
        Ok(())
    }
    pub fn observe_phase(
        &mut self,
        phase: SubscriptionPhaseSnapshot,
    ) -> Result<(), TaskExecutionError> {
        if phase.node_execution != self.node_execution
            || phase.generation.get() > self.last_generation
        {
            return Err(TaskExecutionError::UnknownOperation);
        }
        if phase.generation.get() != self.last_generation || !self.active() {
            return Ok(());
        }
        self.remember_opening(ObservationOpening {
            started_at: phase.opening_started_at,
            opened_at: phase.opened_at,
        })?;
        if phase.opened_at.is_some_and(|opened| {
            opened
                > phase
                    .opening_started_at
                    .saturating_add(COVERED_OPENING_BUDGET)
        }) {
            self.failed(
                phase.opened_at.expect("late successful open"),
                Loss::Transport("opening_timeout"),
            );
        }
        Ok(())
    }
    fn failed(&mut self, at: MonotonicInstant, reason: Loss) {
        let generation = self.generation().expect("active subscription");
        self.status = match self.retry.failed(generation, at, reason) {
            Some(until) => SubscriptionStatus::Backoff { until },
            None => SubscriptionStatus::Exhausted(reason),
        };
        self.request_close();
    }
    /// This check precedes ALL execution/entity/cursor/coverage application.
    /// Timing on an old legal generation is still sufficient for its positive
    /// facts: the Source retains that immutable record until its inputs retire.
    pub fn observe(
        &mut self,
        observation: ReceivedObservation,
    ) -> Result<ObservationDisposition, TaskExecutionError> {
        if observation.node_execution != self.node_execution
            || observation.generation.get() > self.last_generation
        {
            return Err(TaskExecutionError::UnknownOperation);
        }
        let eligibility = opening_eligibility(&observation)?;
        let current = observation.generation.get() == self.last_generation;
        if let ObservationEvent::Failed(ObservationFailure {
            kind: ObservationFailureKind::ForeignProcess,
            cause,
        }) = &observation.event
        {
            if current && self.active() {
                self.status = SubscriptionStatus::Exhausted(Loss::Subscription(
                    cause.original,
                    ObservationFailureKind::ForeignProcess,
                ));
                self.request_close();
            }
            return Ok(ObservationDisposition::Ignore);
        }
        if eligibility == OpeningEligibility::TimedOut {
            if current && self.active() {
                self.failed(observation.received_at, Loss::Transport("opening_timeout"));
            }
            return Ok(ObservationDisposition::Ignore);
        }
        if current && self.active() {
            self.remember_opening(observation.opening)?;
        }
        match &observation.event {
            ObservationEvent::Fact { fact, .. } => {
                let fresh = match fact {
                    ObservationFact::CatchUpComplete { generation, .. }
                        if current && self.active() =>
                    {
                        if *generation != observation.generation.get() {
                            return Err(TaskExecutionError::Schedule(
                                "catch-up marker changed stream generation".into(),
                            ));
                        }
                        let fresh = !self.catch_up_seen;
                        self.catch_up_seen = true;
                        fresh
                    }
                    ObservationFact::Bookmark {
                        generation,
                        sequence,
                        ..
                    } if current && self.active() => {
                        if *generation != observation.generation.get() {
                            return Err(TaskExecutionError::Schedule(
                                "bookmark changed stream generation".into(),
                            ));
                        }
                        if *sequence > self.bookmark {
                            self.bookmark = *sequence;
                            true
                        } else {
                            false
                        }
                    }
                    _ => false,
                };
                if fresh {
                    self.retry.recovered();
                }
                Ok(ObservationDisposition::ApplyEntity(AcceptedObservation(
                    observation,
                )))
            }
            ObservationEvent::Closed => {
                if current && self.active() {
                    self.failed(observation.received_at, Loss::Transport("eof"));
                }
                Ok(ObservationDisposition::Ignore)
            }
            ObservationEvent::Failed(failure) => {
                if current && self.active() {
                    match failure.kind {
                        ObservationFailureKind::RecoverableTransport { .. } => self.failed(
                            observation.received_at,
                            Loss::Subscription(failure.cause.original, failure.kind),
                        ),
                        _ => {
                            self.status = SubscriptionStatus::Fatal(*failure);
                            self.request_close();
                        }
                    }
                }
                Ok(ObservationDisposition::Ignore)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generation_overflow_is_sticky_before_any_original_spawn() {
        let node_execution = crate::test_support::remote(1).node_execution();
        let mut original =
            CoveredSubscription::new(node_execution, IdSeed::new(100, 1), Duration::from_secs(1));
        original.activate();
        let last = generation(u64::MAX);
        assert_eq!(
            original.drive(at(0), last).unwrap(),
            Some(SubscriptionDirective::Open { generation: last })
        );
        original.reconcile(at(0));
        assert_eq!(
            original.drive(at(0), last).unwrap(),
            Some(SubscriptionDirective::Close { generation: last })
        );
        assert_eq!(
            original.drive(at(100), last).unwrap(),
            None,
            "the original local exit is still an independent input"
        );
        // Pure policy input only; this unit test launches no backend job and
        // cannot claim a physical Join from this passive fact.
        original.observe_actual_exit(last).unwrap();
        for _ in 0..2 {
            assert_eq!(
                original.drive(at(100), last).unwrap_err(),
                TaskExecutionError::Schedule("covered stream generation exhausted".into())
            );
            assert_eq!(original.generation(), Some(last));
            assert_eq!(
                original.status(),
                SubscriptionStatus::Backoff { until: at(0) }
            );
        }
    }

    fn at(ms: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_millis(ms))
    }
    fn generation(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).unwrap()
    }
    fn start() -> CoveredSubscription {
        let task = crate::test_support::remote(1);
        let mut controller = CoveredSubscription::new(
            task.node_execution(),
            IdSeed::new(100, 1),
            Duration::from_secs(1),
        );
        controller.activate();
        assert_eq!(
            controller.drive(at(0), generation(1)).unwrap(),
            Some(SubscriptionDirective::Open {
                generation: generation(1)
            })
        );
        controller
    }
    fn phase(
        controller: &CoveredSubscription,
        started: u64,
        opened: Option<u64>,
    ) -> SubscriptionPhaseSnapshot {
        SubscriptionPhaseSnapshot {
            node_execution: controller.node_execution,
            generation: controller.generation().unwrap(),
            opening_started_at: at(started),
            opened_at: opened.map(at),
        }
    }
    fn opened() -> CoveredSubscription {
        let mut controller = start();
        controller
            .observe_phase(phase(&controller, 0, Some(1000)))
            .unwrap();
        controller
    }
    fn frame(
        controller: &CoveredSubscription,
        at_ms: u64,
        fact: ObservationFact,
    ) -> ReceivedObservation {
        ReceivedObservation {
            node_execution: controller.node_execution,
            generation: controller.generation().unwrap(),
            received_at: at(at_ms),
            opening: ObservationOpening {
                started_at: controller.started_at.unwrap_or(at(0)),
                opened_at: controller.opened_at,
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact,
            },
        }
    }
    fn close_and_reopen(controller: &mut CoveredSubscription, now: u64) {
        let old = controller.generation().unwrap();
        assert_eq!(
            controller.drive(at(now), generation(1)).unwrap(),
            Some(SubscriptionDirective::Close { generation: old })
        );
        assert_eq!(controller.next_deadline(at(now)), None);
        assert!(
            controller
                .drive(at(now + 1000), generation(1))
                .unwrap()
                .is_none()
        );
        controller.observe_actual_exit(old).unwrap();
        assert_eq!(
            controller.drive(at(now + 2000), generation(1)).unwrap(),
            Some(SubscriptionDirective::Open {
                generation: generation(old.get() + 1)
            })
        );
    }

    #[test]
    fn opening_and_reading_are_timed_by_the_reader() {
        let mut controller = start();
        assert_eq!(controller.next_deadline(at(10_000)), None);
        controller
            .observe_phase(phase(&controller, 10_000, None))
            .unwrap();
        assert_eq!(controller.status(), SubscriptionStatus::Opening);
        assert_eq!(controller.next_deadline(at(15_000)), None);
        controller
            .observe_phase(phase(&controller, 10_000, Some(14_000)))
            .unwrap();
        assert_eq!(controller.status(), SubscriptionStatus::Live);
        assert_eq!(controller.next_deadline(at(19_000)), None);
    }

    #[test]
    fn late_openings_spend_one_failure_per_generation_and_wait_for_exit() {
        let mut controller = start();
        controller
            .observe_phase(phase(&controller, 0, Some(5001)))
            .unwrap();
        assert!(matches!(
            controller.status(),
            SubscriptionStatus::Backoff { .. }
        ));
        close_and_reopen(&mut controller, 5001);
        controller
            .observe_phase(phase(&controller, 7100, Some(12_101)))
            .unwrap();
        assert!(matches!(
            controller.status(),
            SubscriptionStatus::Backoff { .. }
        ));
        close_and_reopen(&mut controller, 12_101);
        controller
            .observe_phase(phase(&controller, 15_000, Some(20_001)))
            .unwrap();
        assert_eq!(
            controller.status(),
            SubscriptionStatus::Exhausted(Loss::Transport("opening_timeout"))
        );
        assert_eq!(controller.retry.failures(), 3);
    }
    #[test]
    fn per_frame_late_open_is_declined_before_entity_adoption_and_charged_once() {
        let mut controller = start();
        controller
            .observe_phase(phase(&controller, 0, None))
            .unwrap();
        let mut received = frame(
            &controller,
            6100,
            ObservationFact::Status(novarocks_execution_types::TaskStatus::created(
                crate::test_support::remote(1).identity(),
            )),
        );
        received.opening.opened_at = Some(at(6000));
        assert_eq!(
            controller.observe(received.clone()).unwrap(),
            ObservationDisposition::Ignore
        );
        assert_eq!(controller.retry.failures(), 1);
        assert_eq!(
            controller.observe(received.clone()).unwrap(),
            ObservationDisposition::Ignore
        );
        controller
            .observe_phase(phase(&controller, 0, Some(6000)))
            .unwrap();
        assert_eq!(controller.retry.failures(), 1);
        assert!(matches!(
            controller.status(),
            SubscriptionStatus::Backoff { .. }
        ));
    }
    #[test]
    fn only_fresh_markers_reset_the_current_streak() {
        let mut c = opened();
        let bookmark = |generation, sequence| ObservationFact::Bookmark {
            generation,
            sequence,
            covered_prefix: 0,
            source_cut: 0,
        };
        let old = frame(&c, 1100, bookmark(1, 1));
        c.failed(at(1200), Loss::Transport("eof"));
        close_and_reopen(&mut c, 1200);
        c.observe_phase(phase(&c, 3300, Some(3400))).unwrap();
        let status = ObservationFact::Status(novarocks_execution_types::TaskStatus::created(
            crate::test_support::remote(1).identity(),
        ));
        assert!(matches!(
            c.observe(frame(&c, 3500, status)).unwrap(),
            ObservationDisposition::ApplyEntity(_)
        ));
        c.observe(old).unwrap();
        assert_eq!(c.retry.failures(), 1);
        c.reconcile(at(3700));
        close_and_reopen(&mut c, 3700);
        assert_eq!(c.retry.failures(), 1);
        c.observe_phase(phase(&c, 5800, Some(5900))).unwrap();
        let catchup = frame(
            &c,
            6000,
            ObservationFact::CatchUpComplete {
                generation: 3,
                initial_cut: 0,
            },
        );
        c.observe(catchup.clone()).unwrap();
        assert_eq!(c.retry.failures(), 0);
        c.observe(frame(&c, 6200, bookmark(3, 1))).unwrap();
        // Keep the active generation fixed to isolate marker freshness from opening.
        c.retry
            .failed(generation(3), at(6300), Loss::Transport("eof"));
        c.observe(catchup).unwrap();
        c.observe(frame(&c, 6500, bookmark(3, 1))).unwrap();
        assert_eq!(c.retry.failures(), 1);
        c.observe(frame(&c, 6600, bookmark(3, 2))).unwrap();
        assert_eq!(c.retry.failures(), 0);
    }
    #[test]
    fn a_closed_reader_spends_retry_budget_only_once_at_its_fifo_position() {
        let mut controller = opened();
        assert_eq!(controller.retry.failures(), 0);
        assert_eq!(controller.next_deadline(at(6000)), None);
        let mut closed = frame(
            &controller,
            6500,
            ObservationFact::Status(novarocks_execution_types::TaskStatus::created(
                crate::test_support::remote(1).identity(),
            )),
        );
        closed.event = ObservationEvent::Closed;
        controller.observe(closed.clone()).unwrap();
        controller.observe(closed.clone()).unwrap();
        assert_eq!(controller.retry.failures(), 1);
    }
    #[test]
    fn stop_closes_once_and_late_phase_never_revives_the_original_generation() {
        let mut controller = start();
        controller.stop();
        assert_eq!(
            controller.drive(at(100), generation(1)).unwrap(),
            Some(SubscriptionDirective::Close {
                generation: generation(1)
            })
        );
        controller.stop();
        assert!(controller.drive(at(200), generation(1)).unwrap().is_none());
        controller
            .observe_phase(phase(&controller, 0, Some(1000)))
            .unwrap();
        controller.observe_actual_exit(generation(1)).unwrap();
        assert_eq!(controller.next_deadline(at(2000)), None);
        assert_eq!(controller.status(), SubscriptionStatus::Stopped);
    }
}

#[cfg(test)]
mod owner_cut_tests {
    use super::*;
    use crate::root_control::RootControl;
    use novarocks_coordination_types::AttemptActivationIdentity;
    use novarocks_execution_types::{TaskOutputFacts, TaskState, TaskStatus, TaskStatusVersion};
    fn at(ms: u64) -> MonotonicInstant {
        MonotonicInstant::from_origin(Duration::from_millis(ms))
    }
    fn generation(value: u64) -> NonZeroU64 {
        NonZeroU64::new(value).unwrap()
    }
    fn controller(node_execution: NodeExecutionRef) -> CoveredSubscription {
        let mut result =
            CoveredSubscription::new(node_execution, IdSeed::new(100, 1), Duration::from_secs(1));
        result.activate();
        result.drive(at(0), generation(1)).unwrap();
        result
            .observe_phase(SubscriptionPhaseSnapshot {
                node_execution,
                generation: generation(1),
                opening_started_at: at(0),
                opened_at: None,
            })
            .unwrap();
        result
    }
    fn received(
        node_execution: NodeExecutionRef,
        status: TaskStatus,
        opened: u64,
        received: u64,
    ) -> ReceivedObservation {
        ReceivedObservation {
            node_execution,
            generation: generation(1),
            received_at: at(received),
            opening: ObservationOpening {
                started_at: at(0),
                opened_at: Some(at(opened)),
            },
            event: ObservationEvent::Fact {
                source_revision: None,
                fact: ObservationFact::Status(status),
            },
        }
    }
    #[test]
    fn late_open_finished_cannot_enter_original_status_owner_or_make_pending_seal_ready() {
        let mut execution = crate::test_support::execution_with_strict_input();
        let root = execution.graph().root_identity();
        let node_execution = execution
            .graph()
            .task(root.task_id())
            .unwrap()
            .node_execution();
        execution
            .begin_covered_subscription(node_execution, generation(1))
            .unwrap();
        let mut subscription = controller(node_execution);
        let mut control = RootControl::new(
            AttemptActivationIdentity::from_parts(1, root.query_execution_id(), 1),
            execution.graph(),
        )
        .unwrap();
        control.request().unwrap();
        let finished = TaskStatus::try_new(
            root,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .unwrap();
        let decision = subscription
            .observe(received(node_execution, finished, 6000, 6100))
            .unwrap();
        if let ObservationDisposition::ApplyEntity(accepted) = decision {
            execution.apply_covered_observation(accepted).unwrap();
        }
        assert!(execution.task(root.task_id()).unwrap().status().is_none());
        assert!(control.evaluate(execution.root_seal_facts(false)).is_none());
        assert!(control.pending());
        assert!(!control.sealed());
    }
    #[test]
    fn legal_finished_fixes_the_original_seal_before_next_accepted_task_failure() {
        use novarocks_execution_types::failure::{FailureClass, FailureFact, FailureReason};
        use novarocks_execution_types::{
            SafeDetail, TaskFailure, TaskFailurePhase, TerminationDetail,
        };
        use std::num::NonZeroU16;
        let mut execution = crate::test_support::execution_with_strict_input();
        let root = execution.graph().root_identity();
        let node_execution = execution
            .graph()
            .task(root.task_id())
            .unwrap()
            .node_execution();
        execution
            .begin_covered_subscription(node_execution, generation(1))
            .unwrap();
        let mut subscription = controller(node_execution);
        let mut control = RootControl::new(
            AttemptActivationIdentity::from_parts(1, root.query_execution_id(), 1),
            execution.graph(),
        )
        .unwrap();
        control.request().unwrap();
        let finished = TaskStatus::try_new(
            root,
            TaskStatusVersion::new(3).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .unwrap();
        let ObservationDisposition::ApplyEntity(accepted) = subscription
            .observe(received(node_execution, finished, 4000, 4100))
            .unwrap()
        else {
            panic!("legal original opening");
        };
        execution.apply_covered_observation(accepted).unwrap();
        let sealed = control.evaluate(execution.root_seal_facts(false)).unwrap();
        assert!(sealed.result.as_ref().unwrap().is_empty());
        let other = execution
            .graph()
            .tasks()
            .find(|task| task.identity() != root)
            .unwrap();
        let other_identity = other.identity();
        let other_node_execution = other.node_execution();
        execution
            .begin_covered_subscription(other_node_execution, generation(1))
            .unwrap();
        let mut other_subscription = controller(other_node_execution);
        let detail = TerminationDetail::Failed(TaskFailure::new_in_phase(
            FailureFact::new(
                FailureClass::Data,
                FailureReason::new(
                    NonZeroU16::new(u16::MAX).unwrap(),
                    NonZeroU16::new(1).unwrap(),
                ),
            ),
            SafeDetail::truncating("later original Task failure"),
            TaskFailurePhase::Preparation,
        ));
        let failed = TaskStatus::try_new_with_installed(
            other_identity,
            TaskStatusVersion::new(4).unwrap(),
            TaskState::Failed,
            Some(detail),
            TaskOutputFacts::default(),
            false,
        )
        .unwrap();
        let ObservationDisposition::ApplyEntity(accepted) = other_subscription
            .observe(received(other_node_execution, failed, 4000, 4200))
            .unwrap()
        else {
            panic!("legal later observation");
        };
        execution.apply_covered_observation(accepted).unwrap();
        assert!(execution.failure_cause().is_some());
        assert!(control.evaluate(execution.root_seal_facts(false)).is_none());
        assert!(control.sealed());
        assert!(sealed.result.unwrap().is_empty());
    }
}
