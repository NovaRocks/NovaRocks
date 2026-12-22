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

use super::*;
use crate::{
    cancel::cancellation_decision,
    convergence::{CleanupIntent, CleanupPoll},
    ready::ConvergenceSnapshot,
    stand_down::{AbortPoll, NodeExecutionStandDownCause, StandDownMode},
    state::ExecutionPhase,
};
use novarocks_coordination_types::ExecutionFailure;
use novarocks_coordination_types::logical_port::LogicalToAttemptBody;
impl LogicalExecutionCore {
    pub(super) fn cancel(&mut self, reason: LogicalCancellationReason) {
        if self.cancellation.is_some() {
            return;
        }
        self.scope_cancellation_requested = false;
        // The original scope retains late causes for the outer statement.
        // A fixed success or Ready promise cannot select a new attempt stop.
        if self.state.conclusion().is_some() {
            return;
        }
        self.cancellation = Some(reason);
        let decision = cancellation_decision(reason);
        self.commit_failure(decision.conclusion, decision.failure);
    }
    pub(super) fn conclude_failure(&mut self, error: QueryExecutionError) {
        if self.state.conclusion().is_some() {
            return;
        }
        let conclusion =
            if error.kind() == novarocks_coordination_types::QueryExecutionErrorKind::Cancelled {
                LogicalConclusion::Cancelled
            } else {
                LogicalConclusion::Failed
            };
        self.commit_failure(conclusion, error);
    }
    fn commit_failure(&mut self, conclusion: LogicalConclusion, error: QueryExecutionError) {
        match self.state.phase() {
            ExecutionPhase::Instantiating { activation }
            | ExecutionPhase::Running { activation } => self
                .state
                .conclude(activation, conclusion)
                .expect("the serial current owner concludes once"),
            ExecutionPhase::Converging => return,
        }
        self.logical_failure = Some(error.clone());
        self.reject_pending_result_requests(error.clone());
        self.queue(LogicalEffectBody::Consumer(ConsumerEffect::PublishFailure(
            error,
        )));
        self.begin_conclusion();
    }
    pub(super) fn begin_conclusion(&mut self) {
        self.closing_pass = true;
    }
    pub(super) fn freeze_terminal_cut(&mut self, activation: AttemptActivationIdentity) {
        let now = self.now;
        let timeout = self.start.budgets.remote_cleanup_timeout;
        let ready = self
            .ready
            .as_ref()
            .and_then(InternalReady::accepted)
            .filter(|a| a.cut.activation == activation);
        let attempt = &mut self.attempt;
        if attempt.terminal_cut.is_some() {
            return;
        }
        let deadline = ready.map_or_else(
            || now.saturating_add(timeout),
            |r| r.cut.convergence_deadline,
        );
        let deadline = self
            .close_deadline
            .map_or(deadline, |bound| bound.min(deadline));
        attempt.terminal_cut = Some(now);
        attempt.remote_deadline = Some(deadline);
        self.queue(LogicalEffectBody::Backend(
            BackendEffect::RecordTerminalCut {
                activation,
                cut: now,
                remote_deadline: deadline,
            },
        ));
    }
    pub(super) fn begin_attempt_convergence(
        &mut self,
        activation: AttemptActivationIdentity,
        mode: AttemptConvergenceMode,
    ) {
        self.freeze_terminal_cut(activation);
        let attempt = &mut self.attempt;
        if attempt.closing.is_some() {
            return;
        }
        attempt.closing = Some(mode);
        let deadline = attempt
            .remote_deadline
            .expect("convergence has its original terminal cut");
        let stand_down = if mode == AttemptConvergenceMode::Normal {
            StandDownMode::SuccessfulCleanup
        } else {
            StandDownMode::Abort(if self.cancellation.is_some() {
                NodeExecutionStandDownCause::LogicalExecutionCancelled
            } else {
                NodeExecutionStandDownCause::LogicalExecutionFailed
            })
        };
        attempt
            .stand_down
            .begin(stand_down, deadline)
            .expect("one original stand-down begins once");
        attempt.convergence.begin(mode, deadline);
        if !attempt.relay_issued {
            attempt.convergence.observe_relay_stopped(true);
        }
        if mode == AttemptConvergenceMode::Cleanup {
            self.stop_relay(activation);
        }
    }
    pub(super) fn stop_relay(&mut self, activation: AttemptActivationIdentity) {
        let attempt = &mut self.attempt;
        if !attempt.relay_issued || attempt.relay_stopping {
            return;
        }
        attempt.relay_stopping = true;
        self.queue(LogicalEffectBody::Relay(RelayEffect::Stop { activation }));
    }
    fn drive_read_seal(&mut self) -> Result<(), CoreFault> {
        use novarocks_execution_types::root_lifetime::RootReadConvergence;
        let attempt = &mut self.attempt;
        if !attempt.activated
            || !attempt.read_owner
            || attempt.read_seal_issued
            || attempt.closing.is_none()
        {
            return Ok(());
        }
        let root = attempt.root.as_ref().ok_or(CoreFault::UnexpectedInput)?;
        let mut read = RootReadConvergence::new(root.root());
        let terminated = attempt.read_termination_authorized || self.logical_failure.is_some();
        let sealed = if terminated {
            read.seal_terminated()
        } else {
            let Some(summary) = self.visibility.end(attempt.activation) else {
                return Ok(());
            };
            if !root.finished() || attempt.relay_end_handoff != Some(summary.end) {
                return Ok(());
            }
            read.consume_end(summary.end)
                .map_err(|_| CoreFault::UnexpectedInput)?;
            read.observe_root_finished();
            read.seal_normal().map_err(|_| CoreFault::UnexpectedInput)?
        };
        attempt.read_seal_issued = true;
        let activation = attempt.activation;
        self.queue(LogicalEffectBody::Backend(BackendEffect::SealRootRead {
            activation,
            sealed,
        }));
        Ok(())
    }
    fn notify_convergence(&mut self) {
        let cancelled = self.cancellation.map(cancellation_decision);
        let cut = self
            .ready
            .as_ref()
            .and_then(InternalReady::accepted)
            .map(|a| a.cut);
        let retain_diagnostics = self.start.policy.retain_diagnostics;
        let attempt = &mut self.attempt;
        if !attempt.activated || attempt.closing.is_none() {
            return;
        }
        let activation = attempt.activation;
        let stop =
            if !attempt.stop_notified && attempt.closing == Some(AttemptConvergenceMode::Cleanup) {
                cancelled.inspect(|_| {
                    attempt.stop_notified = true;
                })
            } else {
                None
            };
        let begin = if !attempt.closing_notified && (!attempt.read_owner || attempt.read_sealed) {
            attempt.closing_notified = true;
            Some((attempt.closing.unwrap(), attempt.remote_deadline.unwrap()))
        } else {
            None
        };
        if let Some(c) = stop {
            let failure = ExecutionFailure::from_input(
                c.failure
                    .execution_failure()
                    .expect("cancellation has its original typed fact")
                    .clone(),
            );
            self.attempt_reply(
                activation,
                LogicalToAttemptBody::Stop {
                    reason: c.stop,
                    failure,
                },
            );
        }
        if let Some((mode, remote_deadline)) = begin {
            self.attempt_reply(
                activation,
                LogicalToAttemptBody::BeginConvergence {
                    mode,
                    remote_deadline,
                    computation_ready: cut.filter(|c| c.activation == activation),
                    retain_diagnostics,
                },
            );
        }
    }
    pub(super) fn drive(&mut self) -> Result<(), CoreFault> {
        if self.shortening_pass {
            self.shortening_pass = false;
            let bound = self
                .close_deadline
                .expect("registry close has its original monotonic bound");
            let attempt = &mut self.attempt;
            if !attempt.diagnostic_emitted
                && let Some(old) = attempt.remote_deadline
                && bound < old
            {
                attempt.remote_deadline = Some(bound);
                if let Some(mode) = attempt.closing {
                    attempt.convergence.begin(mode, bound);
                    attempt.stand_down.shorten_remote_deadline(bound);
                    attempt.closing_notified = false;
                }
                let activation = attempt.activation;
                let cut = attempt
                    .terminal_cut
                    .expect("existing observation bound retains its first cut");
                self.queue(LogicalEffectBody::Backend(
                    BackendEffect::RecordTerminalCut {
                        activation,
                        cut,
                        remote_deadline: bound,
                    },
                ));
            }
        }
        if self.closing_pass {
            let activation = self.attempt.activation;
            let mode = if matches!(
                self.state.conclusion(),
                Some(LogicalConclusion::Succeeded | LogicalConclusion::ComputationReady)
            ) {
                AttemptConvergenceMode::Normal
            } else {
                AttemptConvergenceMode::Cleanup
            };
            self.begin_attempt_convergence(activation, mode);
            self.closing_pass = false;
        }
        // The original preparation factory is no longer needed after the
        // business cut. Live attempts and aliases retain their own resources;
        // waiting for their convergence would retain unused preparation.
        if self.state.conclusion().is_some() && !self.preparation_retiring {
            self.preparation_retiring = true;
            self.queue(LogicalEffectBody::Backend(BackendEffect::RetirePreparation));
        }
        self.drive_attempt()?;
        if !self.outbox.is_empty() {
            return Ok(());
        }
        self.drive_results()?;
        self.drive_observations();
        self.drive_final();
        Ok(())
    }
    fn drive_attempt(&mut self) -> Result<(), CoreFault> {
        let attempt = &mut self.attempt;
        if attempt.closing.is_none() {
            if self.state.conclusion().is_none()
                && attempt.activated
                && !attempt.relay_started
                && self.start.policy.output != LogicalOutputMode::CompletionOnly
                && attempt.root.as_ref().is_some_and(RootControl::readable)
                && !self.visibility.frozen(attempt.activation)
            {
                attempt.relay_started = true;
                let activation = attempt.activation;
                self.queue(LogicalEffectBody::Relay(RelayEffect::Start { activation }));
            }
            self.drive_root_control();
            return Ok(());
        }
        let deadline = attempt
            .remote_deadline
            .expect("closing attempt retains its original observation bound");
        // A live attempt owns the Backend input cut. Its completion can
        // reach us after D even when every original receipt arrived before D.
        // A failed attempt reports its cut through its original supervisor.
        if self.now >= deadline
            && (!attempt.activated || attempt.supervisor_settled)
            && !attempt.stand_down.progress().tracking_complete
        {
            for &p in attempt.node_executions.iter() {
                attempt
                    .stand_down
                    .observe_registry(
                        self.now,
                        p,
                        RegistryNodeExecutionConvergence::RemoteTrackingEnded,
                    )
                    .map_err(|_| CoreFault::UnexpectedInput)?;
            }
        }
        // An issued activation can still return a live Root. Its original
        // result decides whether to seal that reader or retire a dormant owner.
        if !attempt.activated
            && self.actions.values().any(|action| {
                !action.result_received
                    && matches!(action.tag, ActionTag::Backend(BackendAction::Activate(_)))
            })
        {
            return Ok(());
        }
        self.drive_read_seal()?;
        self.notify_convergence();
        if self.attempt.read_owner && !self.attempt.read_sealed {
            return Ok(());
        }
        while !self.attempt.attempt_lost {
            let reserved = self.fresh_action();
            let abort_action = AttemptActionId::new(NonZeroU64::new(reserved.get()).unwrap());
            let attempt = &mut self.attempt;
            match attempt
                .stand_down
                .poll_next_abort(self.now, abort_action, &mut self.ids)
            {
                Ok(AbortPoll::Issued(dispatch)) => {
                    let activation = attempt.activation;
                    let action = self.issue_action();
                    assert_eq!(action, reserved);
                    self.queue_reserved(
                        action,
                        LogicalEffectBody::AttemptPort(Box::new(
                            novarocks_coordination_types::logical_port::LogicalToAttempt {
                                activation,
                                body: LogicalToAttemptBody::Abort {
                                    action: dispatch.action,
                                    request: dispatch.request,
                                },
                            },
                        )),
                    );
                }
                Ok(AbortPoll::Progressed) => continue,
                Ok(AbortPoll::Idle) => break,
                Err(error) => {
                    self.conclude_failure(Self::local_error(&error));
                    return Ok(());
                }
            }
        }
        let reserved = self.fresh_action();
        let attempt = &mut self.attempt;
        let ready_needs_record = self
            .ready
            .as_ref()
            .and_then(InternalReady::accepted)
            .is_some_and(|a| a.cut.activation == attempt.activation && !attempt.ready_cut_recorded);
        if ready_needs_record {
            return Ok(());
        }
        match attempt
            .convergence
            .poll_cleanup(self.now, attempt.stand_down.progress(), reserved)
        {
            Ok(CleanupPoll::Issued(cleanup)) => {
                let activation = attempt.activation;
                let body = match cleanup.intent {
                    CleanupIntent::ResolveObligation => {
                        LogicalEffectBody::Governance(GovernanceEffect::ResolveObligation {
                            activation,
                        })
                    }
                    CleanupIntent::EndRemoteTracking => {
                        LogicalEffectBody::Governance(GovernanceEffect::EndRemoteTracking {
                            activation,
                        })
                    }
                    CleanupIntent::FinishResources => {
                        LogicalEffectBody::Backend(BackendEffect::FinishResources { activation })
                    }
                    CleanupIntent::AbandonResources => {
                        LogicalEffectBody::Backend(BackendEffect::AbandonResources { activation })
                    }
                };
                let action = self.issue_action();
                assert_eq!(action, reserved);
                self.queue_reserved(action, body);
            }
            Ok(CleanupPoll::Idle) => {}
            Err(error) => {
                self.report_supervision_failure(Self::local_error(&error));
                return Ok(());
            }
        }
        let attempt = &mut self.attempt;
        if !attempt.diagnostic_emitted
            && attempt
                .convergence
                .cleanup_complete(attempt.stand_down.progress())
        {
            attempt.diagnostic_emitted = true;
            let activation = attempt.activation;
            let all_node_executions_closed = attempt.stand_down.closure_confirmed();
            let runtime_filters = attempt.runtime_filters.clone();
            let accepted_failure = self.state.accepted_failure().cloned();
            self.queue(LogicalEffectBody::AttemptLifecycleDiagnostic(Box::new(
                crate::effect::AttemptLifecycleDiagnostic {
                    activation,
                    accepted_failure,
                    all_node_executions_closed,
                    runtime_filters,
                },
            )));
        }
        Ok(())
    }
    pub(super) fn observe_closure(
        attempt: &mut Attempt,
        now: MonotonicInstant,
        closure: &AttemptConvergenceClosure,
    ) -> Result<(), CoreFault> {
        use RegistryNodeExecutionConvergence as C;
        use novarocks_coordination_types::AttemptNodeExecutionConvergence as F;
        let project = |evidence| match evidence {
            F::NeverEstablished => C::NeverEstablished,
            F::ClosureAcknowledged => C::ClosureAcknowledged,
            F::WorkerProcessReplaced => C::WorkerProcessReplaced,
        };
        match closure {
            AttemptConvergenceClosure::Evidence(rows) => {
                Self::apply_closure(attempt, now, rows.iter().map(|&(p, f)| (p, project(f))))
            }
            AttemptConvergenceClosure::RemoteTrackingEnded {
                exact_node_executions,
                resolved,
            } => Self::apply_closure(
                attempt,
                now,
                exact_node_executions.iter().map(|&p| {
                    (
                        p,
                        resolved
                            .get(&p)
                            .copied()
                            .map_or(C::RemoteTrackingEnded, project),
                    )
                }),
            ),
        }
    }
    fn apply_closure(
        attempt: &mut Attempt,
        now: MonotonicInstant,
        rows: impl ExactSizeIterator<Item = (NodeExecutionRef, RegistryNodeExecutionConvergence)>
        + Clone,
    ) -> Result<(), CoreFault> {
        let mut seen = BTreeSet::new();
        if rows.len() != attempt.node_executions.len()
            || rows.clone().any(|(p, fact)| {
                !seen.insert(p) || attempt.stand_down.validate_registry(now, p, fact).is_err()
            })
        {
            return Err(CoreFault::UnexpectedInput);
        }
        for (p, fact) in rows {
            attempt
                .stand_down
                .observe_registry(now, p, fact)
                .map_err(|_| CoreFault::UnexpectedInput)?;
        }
        Ok(())
    }

    fn drive_observations(&mut self) {
        let Some(accepted) = self.ready.as_ref().and_then(InternalReady::accepted) else {
            return;
        };
        let attempt = &self.attempt;
        if attempt.activation != accepted.cut.activation {
            return;
        }
        if !attempt.ready_cut_recorded {
            return;
        }
        let snapshot = ConvergenceSnapshot {
            all_node_executions_closed: attempt.stand_down.closure_confirmed(),
            remote_tracking_ended: attempt.stand_down.remote_tracking_ended(),
            local_resources_exited: attempt
                .convergence
                .cleanup_complete(attempt.stand_down.progress()),
        };
        let diagnostics_complete =
            attempt.profile_published || !self.start.policy.retain_diagnostics;
        let ready = self.ready.as_mut().unwrap();
        let diagnostics = ready.begin_diagnostics(self.now, diagnostics_complete);
        let convergence = ready.begin_convergence(self.now, snapshot);
        if diagnostics {
            self.queue(LogicalEffectBody::Consumer(
                ConsumerEffect::PublishDiagnostics {
                    activation: accepted.cut.activation,
                    deadline: accepted.cut.diagnostic_deadline,
                },
            ));
        }
        if convergence {
            self.queue(LogicalEffectBody::Consumer(
                ConsumerEffect::PublishConvergence {
                    activation: accepted.cut.activation,
                    all_node_executions_closed: snapshot.all_node_executions_closed,
                    remote_tracking_ended: snapshot.remote_tracking_ended,
                    local_resources_exited: snapshot.local_resources_exited,
                },
            ));
        }
    }
    fn drive_final(&mut self) {
        if self.state.conclusion().is_none()
            || self.closing_pass
            || !self.attempt.diagnostic_emitted
            || !self.actions.is_empty()
            || !self.outbox.is_empty()
        {
            return;
        }
        if self.start.policy.output == LogicalOutputMode::ResultStream {
            if !self.output_exposed {
                return;
            }
            if self.state.conclusion() == Some(LogicalConclusion::Succeeded) && !self.end_settled {
                return;
            }
        }
        if self.ready.as_ref().is_some_and(|r| {
            r.accepted().is_some()
                && (r.diagnostics() != crate::ready::PublicationState::Published
                    || r.convergence() != crate::ready::PublicationState::Published)
        }) {
            return;
        }
        if !self.preparation_retired {
            return;
        }
        if !self.stage_releasing {
            self.stage_releasing = true;
            self.queue(LogicalEffectBody::Governance(
                GovernanceEffect::ReleaseExecutionStage,
            ));
            return;
        }
        if !self.stage_released {
            return;
        }
        if !self.owner_completing {
            self.owner_completing = true;
            self.queue(LogicalEffectBody::Governance(
                GovernanceEffect::CompleteWorkOwner,
            ));
            return;
        }
        if !self.owner_completed {
            return;
        }
        if self.close.is_some() && self.ingress_closed && !self.retirable {
            self.retirable = true;
            self.queue(LogicalEffectBody::Retirable);
        }
    }
    pub(super) fn protocol_join_ready(&self) -> bool {
        self.state.conclusion().is_some()
            && self.attempt.diagnostic_emitted
            && self.preparation_retired
            && self.stage_released
            && self.owner_completed
            && self.actions.is_empty()
            && self.outbox.iter().all(|effect| {
                matches!(
                    effect.body,
                    LogicalEffectBody::RegistryJoinReply { .. }
                        | LogicalEffectBody::SnapshotReply { .. }
                        | LogicalEffectBody::Retirable
                )
            })
    }
    pub fn next_deadline(&self) -> Option<MonotonicInstant> {
        if self.supervision_failure.is_some() {
            return (!self.outbox.is_empty()).then_some(self.now);
        }
        if !self.outbox.is_empty() || self.closing_pass || self.shortening_pass {
            return Some(self.now);
        }
        let mut next = None;
        let mut offer = |at: MonotonicInstant| {
            next = Some(next.map_or(at, |old: MonotonicInstant| old.min(at)));
        };
        let attempt = &self.attempt;
        if attempt.closing.is_some() && !attempt.diagnostic_emitted {
            // Abort dispatch waits for the original read-close result. An
            // eligible retry time is not runnable work while that action is
            // still pending; its actual result supplies the next wake.
            if !attempt.attempt_lost
                && (!attempt.read_owner || attempt.read_sealed)
                && let Some(at) = attempt.stand_down.next_abort_at(self.now)
            {
                offer(at);
            }
            if (!attempt.activated || attempt.supervisor_settled)
                && !attempt.stand_down.progress().tracking_complete
                && let Some(at) = attempt.remote_deadline
            {
                offer(at);
            }
        }
        if let Some(at) = self
            .ready
            .as_ref()
            .and_then(InternalReady::pending_observation_deadline)
        {
            offer(at);
        }
        next
    }
    pub fn check_invariants(&self) -> Result<(), InvariantViolation> {
        self.state
            .check_invariants()
            .map_err(|_| InvariantViolation::State)?;
        let attempt = &self.attempt;
        if attempt.activation != self.start.first_attempt.activation
            || attempt.activation.actor() != self.start.actor_instance
            || attempt.convergence.activation() != attempt.activation
        {
            return Err(InvariantViolation::Activation);
        }
        if self.state.conclusion().is_some() && !self.closing_pass && attempt.closing.is_none() {
            return Err(InvariantViolation::OpenAuthorityAfterConclusion);
        }
        if self.start.policy.output == LogicalOutputMode::ResultStream
            && self.state.output_visible() != self.visibility.visible_to().is_some()
        {
            return Err(InvariantViolation::State);
        }
        if self.visibility.committed()
            && !matches!(
                self.state.conclusion(),
                Some(LogicalConclusion::Succeeded | LogicalConclusion::ComputationReady)
            )
        {
            return Err(InvariantViolation::State);
        }
        if self.retirable
            && (!self.owner_completed || !self.attempt.diagnostic_emitted || !self.ingress_closed)
        {
            return Err(InvariantViolation::PrematureRetirement);
        }
        Ok(())
    }
    pub(super) fn report_supervision_failure(&mut self, error: QueryExecutionError) {
        if self.supervision_failure.is_some() {
            return;
        }
        self.supervision_failure = Some(error.clone());
        self.queue(LogicalEffectBody::SupervisionFailed(error));
    }
}
