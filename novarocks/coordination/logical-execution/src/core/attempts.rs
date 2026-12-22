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
    failure::LogicalRequestFailure,
    input::FailureReport,
    root_control::{RootControlKind, RootObservation},
    start::LogicalFinishBoundary,
};
use novarocks_coordination_types::logical_port::{
    AttemptTerminal, AttemptToLogical, AttemptToLogicalBody, LogicalToAttempt, LogicalToAttemptBody,
};

impl LogicalExecutionCore {
    pub(super) fn attempt_reply(
        &mut self,
        activation: AttemptActivationIdentity,
        body: LogicalToAttemptBody,
    ) {
        self.queue(LogicalEffectBody::AttemptPort(Box::new(LogicalToAttempt {
            activation,
            body,
        })));
    }
    pub(super) fn apply_attempt(&mut self, message: AttemptToLogical) -> Result<(), CoreFault> {
        let activation = message.activation;
        self.attempt_mut(activation)?;
        match message.body {
            AttemptToLogicalBody::HeaderDispatch {
                send,
                node_execution,
                operation_id,
                settlement,
            } => {
                self.attempt_mut(activation)?
                    .stand_down
                    .observe_dispatch(node_execution, send, operation_id, settlement)
                    .map_err(|_| CoreFault::UnexpectedInput)?;
            }
            AttemptToLogicalBody::AbortSettlement {
                abort_action,
                node_execution,
                operation_id,
                settlement,
            } => {
                let now = self.now;
                let result = self.attempt_mut(activation)?.stand_down.settle(
                    now,
                    activation,
                    abort_action,
                    node_execution,
                    operation_id,
                    settlement,
                );
                if let Err(error) = result {
                    self.conclude_failure(Self::local_error(&error));
                }
            }
            AttemptToLogicalBody::RootStatus(projection) => {
                let root = projection.status.identity();
                if root.query_execution_id() != activation.execution() {
                    return Err(CoreFault::ForeignExecution);
                }
                let attempt = self.attempt_mut(activation)?;
                let control = attempt.root.get_or_insert_with(|| RootControl::new(root));
                let observation = control.observe(*projection);
                match observation {
                    Ok(RootObservation::Live | RootObservation::Ignored) => {}
                    Ok(RootObservation::PendingFailure) => {
                        // Even a visible stream waits for the original authoritative
                        // cause. It must not turn a derived placeholder into final failure.
                        let current = self.state.require_running(activation).is_ok();
                        if current && !self.business_closed() {
                            self.visibility.freeze(activation);
                            self.stop_relay(activation);
                        }
                    }
                    Ok(RootObservation::Authoritative(failure)) => self.accept_attempt_failure(
                        activation,
                        FailureReport::from_attempt(&failure),
                    )?,
                    Err(_) => self
                        .conclude_failure(LogicalRequestFailure::ResultProtocolViolation.error()),
                }
            }
            AttemptToLogicalBody::SealResult { token, result } => {
                let succeeded = result.is_ok();
                let attempt = self.attempt_mut(activation)?;
                let root = attempt.root.as_mut().ok_or(CoreFault::UnexpectedInput)?;
                // A malformed withdrawal must not seal the root or clear an earlier row.
                if let Ok(withdrawals) = &result
                    && withdrawals.iter().any(|w| {
                        w.activation() != activation
                            || w.root() != root.root()
                            || w.node_execution().worker_process_id()
                                == root.root().worker_process_id()
                            || !attempt.stand_down.contains(w.node_execution())
                    })
                {
                    return Err(CoreFault::UnexpectedInput);
                }
                root.settle(RootControlKind::Seal, token, succeeded)
                    .map_err(|_| CoreFault::UnexpectedInput)?;
                match result {
                    Ok(withdrawals) => {
                        for withdrawal in withdrawals.iter() {
                            attempt
                                .stand_down
                                .withdraw(withdrawal.node_execution())
                                .map_err(|_| CoreFault::UnexpectedInput)?;
                        }
                    }
                    Err(failure) => self.accept_attempt_failure(
                        activation,
                        FailureReport::from_attempt(&failure),
                    )?,
                }
            }
            AttemptToLogicalBody::TerminalControlResult { token, result } => {
                self.attempt_mut(activation)?
                    .root
                    .as_mut()
                    .ok_or(CoreFault::UnexpectedInput)?
                    .settle(RootControlKind::TerminalDemand, token, result.is_ok())
                    .map_err(|_| CoreFault::UnexpectedInput)?;
                if let Err(failure) = result {
                    self.accept_attempt_failure(activation, FailureReport::from_attempt(&failure))?;
                }
            }
            AttemptToLogicalBody::AttemptTerminal(terminal) => match terminal {
                AttemptTerminal::Completed => {
                    if self.state.require_running(activation).is_ok()
                        && self.start.policy.finish == LogicalFinishBoundary::TaskCompletion
                        && !self.business_closed()
                        && !self.scope_cancellation_requested
                    {
                        if self.attempt.stand_down.headers_ready() {
                            self.state
                                .conclude(activation, LogicalConclusion::Succeeded)
                                .expect(
                                    "completion-only success uses the original running activation",
                                );
                            self.begin_conclusion();
                            self.queue(LogicalEffectBody::Consumer(
                                ConsumerEffect::PublishCompletion,
                            ));
                        } else {
                            self.conclude_failure(
                                LogicalRequestFailure::ResultProtocolViolation.error(),
                            );
                        }
                    }
                }
                AttemptTerminal::Failed(failure) => {
                    self.accept_attempt_failure(activation, FailureReport::from_attempt(&failure))?;
                }
                AttemptTerminal::Stopped { failure, .. } => {
                    self.accept_attempt_failure(activation, FailureReport::from_attempt(&failure))?;
                }
            },
            AttemptToLogicalBody::AttemptLost {
                failure,
                unknown_node_executions,
                unresolved_actions: _,
            } => {
                // Pending sends are already retained by their original dispatch reports.
                // A lost owner may also have crossed the boundary before reporting.
                self.attempt_mut(activation)?.attempt_lost = true;
                for p in unknown_node_executions {
                    self.attempt_mut(activation)?
                        .stand_down
                        .mark_lost(p)
                        .map_err(|_| CoreFault::UnexpectedInput)?;
                }
                self.accept_attempt_failure(activation, FailureReport::from_attempt(&failure))?;
            }
            AttemptToLogicalBody::SupervisorSettled { confirmed } => {
                let attempt = self.attempt_mut(activation)?;
                if !attempt.attempt_lost || attempt.supervisor_settled {
                    return Err(CoreFault::UnexpectedInput);
                }
                for (node, closure) in confirmed {
                    attempt
                        .stand_down
                        .observe_supervisor(node, closure)
                        .map_err(|_| CoreFault::UnexpectedInput)?;
                }
                attempt.supervisor_settled = true;
            }
            AttemptToLogicalBody::DiagnosticsPublished => {
                if !self.start.policy.retain_diagnostics
                    || self
                        .ready
                        .as_ref()
                        .and_then(InternalReady::accepted)
                        .is_none_or(|ready| ready.cut.activation != activation)
                {
                    return Err(CoreFault::UnexpectedInput);
                }
                self.attempt_mut(activation)?.profile_published = true;
            }
            AttemptToLogicalBody::ConvergenceProgress {
                local_exited,
                closure,
                lifecycle_runtime_filters,
            } => {
                let now = self.now;
                let attempt = self.attempt_mut(activation)?;
                if let Some(closure) = closure {
                    Self::observe_closure(attempt, now, &closure)?;
                }
                if local_exited {
                    attempt.convergence.observe_attempt_local_exit();
                }
                if let Some(runtime_filters) = lifecycle_runtime_filters {
                    attempt.runtime_filters = Some(runtime_filters);
                }
            }
        }
        Ok(())
    }
    pub(super) fn local_error(
        error: &impl novarocks_execution_types::failure::FailureProjection,
    ) -> QueryExecutionError {
        QueryExecutionError::from_execution(
            novarocks_coordination_types::ExecutionFailureInput::new(
                error.failure_fact(),
                novarocks_execution_types::SafeDetail::truncating(
                    "logical execution cleanup protocol failed",
                ),
                novarocks_coordination_types::ExecutionFailureSite::Coordinator,
            ),
        )
    }
}

impl LogicalExecutionCore {
    pub(super) fn accept_attempt_failure(
        &mut self,
        activation: AttemptActivationIdentity,
        report: FailureReport,
    ) -> Result<(), CoreFault> {
        self.attempt_mut(activation)?;
        if report
            .original_attempt_failure
            .as_deref()
            .or(report.error.execution_failure())
            .is_some_and(|input| {
                input.fact().evidence() == novarocks_failure_types::FailureEvidence::StopObservation
            })
        {
            // A control observer is not the original failure author, even if
            // its receiver wakes after the real failure.
            return Ok(());
        }
        // Only an originating report authorizes local terminated read close.
        // Pending-root/withdrawal Stop and StopObservation never reach here.
        self.attempt_mut(activation)?.read_termination_authorized = true;
        if self.state.conclusion().is_some() || self.state.current_activation() != Some(activation)
        {
            return Ok(());
        }
        if let Some(input) = report
            .original_attempt_failure
            .as_deref()
            .or(report.error.execution_failure())
        {
            self.state
                .record_original_attempt_failure(activation, input.clone())
                .map_err(|_| CoreFault::ForeignActivation)?;
        }
        if self
            .ready
            .as_ref()
            .is_some_and(|r| r.has_activation(activation))
        {
            self.queue(LogicalEffectBody::Consumer(
                ConsumerEffect::PublishAttemptFailure {
                    activation,
                    error: report.error.clone(),
                },
            ));
        }
        self.freeze_terminal_cut(activation);
        self.visibility.freeze(activation);
        self.reject_visibility_waiter(LogicalRequestFailure::RootAttemptTerminal.error());
        self.stop_relay(activation);
        if report.original_attempt_failure.is_none() && report.error.execution_failure().is_none()
            || !self.scope_cancellation_requested
        {
            self.conclude_failure(report.error);
        }
        Ok(())
    }
}
