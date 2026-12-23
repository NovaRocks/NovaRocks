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

//! Original attempt terminal priorities. Source ownership,
//! actual transmission and work/capture exit remain with their authors.

use crate::port_output::AttemptTerminal;
use crate::{
    error::{NodeExecutionObservationFailure, TaskExecutionError},
    failure::AttemptFailure,
    input::MembershipObservation,
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::{
    AttemptRequestToken, AttemptStopReason, MonotonicInstant, SelectedTaskTermination,
};
use novarocks_execution_types::{OperationKind, OperationOutcome};
use std::time::Duration;

/// Current SAME original owner/operation window. The Core constructs this
/// directly from its protocol owner, never from a later ACK/renewed duration.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OriginalHorizon {
    observation: WorkerProcessId,
    remaining: Option<Duration>,
}
impl OriginalHorizon {
    pub(crate) fn new(observation: WorkerProcessId, remaining: Option<Duration>) -> Self {
        Self {
            observation,
            remaining,
        }
    }
    fn open(self) -> bool {
        self.remaining.is_some_and(|remaining| !remaining.is_zero())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum TerminalWake {
    /// A newly completed original round, including moved/notify/process-change
    /// wakeups. Input kind alone does not establish this boundary.
    Round,
    Continuation,
    Cancellation,
}
#[derive(Debug)]
pub(crate) struct TerminalFacts<'a> {
    pub(crate) success_ready: bool,
    pub(crate) selected_task: Option<&'a SelectedTaskTermination>,
    pub(crate) horizon: Option<OriginalHorizon>,
    pub(crate) wake: TerminalWake,
}
#[derive(Clone, Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "the terminal turn moves the selected failure directly into the original port effect without a heap allocation"
)]
pub(crate) enum TerminalDirective {
    ObserveProcess {
        request: AttemptRequestToken,
        original: WorkerProcessId,
    },
    NeedRequestCredit,
    Selected(AttemptTerminal<AttemptFailure>),
    Wait,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ReplyDisposition {
    Applied,
    Stale,
}
#[derive(Clone, Copy, Debug)]
enum ObservationPhase {
    Process,
    Waiting { expires_at: MonotonicInstant },
    Dormant,
}
#[derive(Clone, Copy, Debug)]
struct Flight {
    request: AttemptRequestToken,
    issued_at: MonotonicInstant,
    observation: WorkerProcessId,
}
#[derive(Clone, Debug)]
struct Pending {
    failure: AttemptFailure,
    observation: Option<WorkerProcessId>,
    allows_task: bool,
}
#[derive(Clone, Debug)]
struct Stop {
    reason: AttemptStopReason,
    failure: AttemptFailure,
}
#[derive(Debug)]
pub(crate) struct TerminalController {
    pending: Option<Pending>,
    residual: Option<AttemptFailure>,
    selected: Option<AttemptTerminal<AttemptFailure>>,
    stop: Option<Stop>,
    phase: ObservationPhase,
    // Only a pending process observation blocks the next protocol turn.
    decision_turn: Option<WorkerProcessId>,
    sample: Option<Flight>,
}
impl TerminalController {
    pub(crate) fn new() -> Self {
        Self {
            pending: None,
            residual: None,
            selected: None,
            stop: None,
            phase: ObservationPhase::Dormant,
            decision_turn: None,
            sample: None,
        }
    }
    pub(crate) fn has_pending_decision(&self) -> bool {
        self.pending.is_some() || self.stop.is_some()
    }

    pub(crate) fn waiting_for_process(&self) -> bool {
        self.sample.is_some()
    }

    #[cfg(test)]
    pub(crate) fn permits_protocol_turn(&self) -> bool {
        self.decision_turn.is_none() && self.selected.is_none()
    }
    pub(crate) fn observation(&self) -> Option<WorkerProcessId> {
        self.pending
            .as_ref()
            .and_then(|pending| pending.observation)
    }
    pub(crate) fn terminal(&self) -> Option<&AttemptTerminal<AttemptFailure>> {
        self.selected.as_ref()
    }
    #[cfg(test)]
    pub(crate) fn residual(&self) -> Option<&AttemptFailure> {
        self.residual.as_ref()
    }
    pub(crate) fn stop_reason(&self) -> Option<AttemptStopReason> {
        self.stop.as_ref().map(|stop| stop.reason)
    }
    pub(crate) fn observe_stop(&mut self, reason: AttemptStopReason, failure: AttemptFailure) {
        if self.stop.is_none() {
            self.stop = Some(Stop { reason, failure });
        }
    }
    /// Only the first pending failure wins, except exact pre-ready Unknown
    /// may refine to a definite original failure. No string/class inference.
    pub(crate) fn record_original_failure(&mut self, failure: AttemptFailure) -> bool {
        if self.selected.is_some() {
            return false;
        }
        // A refused header also rejects each CreateTask in that batch.
        // The dependent verdict cannot resolve an earlier unknown send.
        if let Some(pending) = &self.pending
            && let AttemptFailure::TaskProtocol(first) = &pending.failure
            && let TaskExecutionError::PreReadyHeaderRejected {
                node_execution: original,
                ..
            } = first.as_ref()
            && let AttemptFailure::TaskProtocol(next) = &failure
            && let TaskExecutionError::OperationFailed {
                kind: OperationKind::CreateTask,
                node_execution,
                rejection,
                ..
            } = next.as_ref()
            && original == node_execution
            && rejection.outcome() == OperationOutcome::NodeExecutionNotEstablished
        {
            return false;
        }
        let (observation, allows_task) = match &failure {
            AttemptFailure::TaskProtocol(error) => {
                let observation = match error.as_ref() {
                    // A replay refusal cannot settle an earlier unknown send.
                    // Only a separate process observation can prove replacement.
                    TaskExecutionError::PreReadyHeaderRejected {
                        node_execution,
                        prior_unknown: true,
                        rejection,
                        ..
                    } if rejection.outcome() == OperationOutcome::IdentityMismatch => {
                        Some(node_execution.worker_process_id())
                    }
                    TaskExecutionError::PreReadyHeaderTransportUnknown { backend } => {
                        Some(*backend)
                    }
                    _ => None,
                };
                (
                    observation,
                    matches!(
                        error.as_ref(),
                        TaskExecutionError::NodeExecutionUnobservable {
                            state: NodeExecutionObservationFailure::ConnectionLost
                                | NodeExecutionObservationFailure::Transport(_)
                                | NodeExecutionObservationFailure::Subscription(..),
                            ..
                        }
                    ),
                )
            }
            _ => (None, false),
        };
        let replace =
            self.pending.is_none() || (self.observation().is_some() && observation.is_none());
        if !replace {
            return false;
        }
        self.phase = match observation {
            Some(_) => ObservationPhase::Process,
            None => ObservationPhase::Dormant,
        };
        self.decision_turn = None;
        self.pending = Some(Pending {
            failure,
            observation,
            allows_task,
        });
        true
    }
    fn horizon(
        &self,
        view: Option<OriginalHorizon>,
    ) -> Result<Option<OriginalHorizon>, TaskExecutionError> {
        match self.observation() {
            None => Ok(None),
            Some(observation) => match view {
                Some(view) if view.observation == observation => Ok(Some(view)),
                _ => Err(TaskExecutionError::Schedule(
                    "pre-ready decision lacks its same original operation horizon".into(),
                )),
            },
        }
    }
    fn close_observation(&mut self) {
        if let Some(pending) = self.pending.as_mut() {
            pending.observation = None;
        }
        self.phase = ObservationPhase::Dormant;
    }
    fn publish(&mut self, terminal: AttemptTerminal<AttemptFailure>) -> TerminalDirective {
        self.selected = Some(terminal.clone());
        TerminalDirective::Selected(terminal)
    }
    fn stop_terminal(&self) -> AttemptTerminal<AttemptFailure> {
        let stop = self.stop.as_ref().expect("original latched stop");
        // Original cancellation/logical failure remains typed; reason is used
        // only for control stand-down, never to reconstruct the failure.
        AttemptTerminal::Failed(stop.failure.clone())
    }
    pub(crate) fn poll(
        &mut self,
        now: MonotonicInstant,
        facts: TerminalFacts<'_>,
        request: Option<AttemptRequestToken>,
    ) -> Result<TerminalDirective, TaskExecutionError> {
        if self.selected.is_some() {
            return Ok(TerminalDirective::Wait);
        }
        let original_decision_turn = self.decision_turn.is_some();
        if let Some(observation) = self.decision_turn {
            if self
                .sample
                .is_some_and(|flight| flight.observation == observation)
            {
                return Ok(TerminalDirective::Wait);
            }
            if matches!(self.phase, ObservationPhase::Dormant) {
                return Ok(self.publish(AttemptTerminal::Failed(
                    self.pending.as_ref().unwrap().failure.clone(),
                )));
            }
            if matches!(self.phase, ObservationPhase::Waiting { .. }) {
                if self.stop.is_some() {
                    self.decision_turn = None;
                    return Ok(self.publish(self.stop_terminal()));
                }
                self.decision_turn = None;
                return Ok(TerminalDirective::Wait);
            }
        }
        if !original_decision_turn && facts.success_ready {
            if let Some(pending) = self.pending.take()
                && self.residual.is_none()
            {
                self.residual = Some(pending.failure);
            }
            self.phase = ObservationPhase::Dormant;
            return Ok(self.publish(AttemptTerminal::Completed));
        }
        let horizon = self.horizon(facts.horizon)?;
        // Cancellation wins over an unknown outcome but cannot overwrite
        // an original definitive rejection accepted in the same input cut.
        if !original_decision_turn
            && facts.wake == TerminalWake::Cancellation
            && self.stop.is_some()
            && (self.pending.is_none() || self.observation().is_some())
        {
            return Ok(self.publish(self.stop_terminal()));
        }
        let may_select_task = self
            .pending
            .as_ref()
            .is_none_or(|pending| pending.allows_task)
            || self.observation().is_some();
        if !original_decision_turn
            && may_select_task
            && let Some(task) = facts
                .selected_task
                .filter(|selected| !selected.detail().is_derived())
        {
            return Ok(
                self.publish(AttemptTerminal::Failed(AttemptFailure::SelectedTask(
                    task.clone(),
                ))),
            );
        }
        if let ObservationPhase::Waiting { expires_at } = self.phase {
            let window = horizon.expect("checked original horizon");
            if facts.wake != TerminalWake::Round
                && !now.has_reached(expires_at)
                && window.open()
                && self.stop.is_none()
            {
                return Ok(TerminalDirective::Wait);
            }
            self.phase = ObservationPhase::Process;
        }
        if let Some(observation) = self.observation() {
            if self.stop.is_some() {
                return Ok(self.publish(self.stop_terminal()));
            }
            match self.phase {
                ObservationPhase::Process if self.sample.is_none() => {
                    self.decision_turn = Some(observation);
                    let Some(request) = request else {
                        return Ok(TerminalDirective::NeedRequestCredit);
                    };
                    self.sample = Some(Flight {
                        request,
                        issued_at: now,
                        observation,
                    });
                    return Ok(TerminalDirective::ObserveProcess {
                        request,
                        original: observation,
                    });
                }
                _ => return Ok(TerminalDirective::Wait),
            }
        }
        if let Some(pending) = self.pending.as_ref() {
            return Ok(self.publish(AttemptTerminal::Failed(pending.failure.clone())));
        }
        if self.stop.is_some() {
            return Ok(self.publish(self.stop_terminal()));
        }
        Ok(TerminalDirective::Wait)
    }
    pub(crate) fn process_reply(
        &mut self,
        now: MonotonicInstant,
        request: AttemptRequestToken,
        original: WorkerProcessId,
        sampled_at: MonotonicInstant,
        observation: MembershipObservation,
        window: OriginalHorizon,
    ) -> Result<ReplyDisposition, TaskExecutionError> {
        let Some(flight) = self.sample else {
            return Ok(ReplyDisposition::Stale);
        };
        if flight.request != request {
            return Ok(ReplyDisposition::Stale);
        }
        if flight.observation != original
            || sampled_at < flight.issued_at
            || sampled_at > now
            || window.observation != flight.observation
        {
            return Err(TaskExecutionError::Schedule(
                "pre-ready process sample differs from its original request/timeline".into(),
            ));
        }
        self.sample = None;
        if self.selected.is_some() || self.observation() != Some(flight.observation) {
            return Ok(ReplyDisposition::Stale);
        }
        let replacement = match observation {
            MembershipObservation::ExactReplacement(replacement) if replacement != original => {
                Some(replacement)
            }
            _ => None,
        };
        if let Some(replacement) = replacement {
            self.pending.as_mut().unwrap().failure = AttemptFailure::BackendReplaced {
                original,
                replacement,
            };
            self.close_observation();
        } else if !window.open() {
            self.close_observation();
        } else {
            self.phase = ObservationPhase::Waiting {
                expires_at: now.saturating_add(window.remaining.expect("open original horizon")),
            };
        }
        Ok(ReplyDisposition::Applied)
    }
    pub(crate) fn next_deadline(&self) -> Option<MonotonicInstant> {
        if self.selected.is_some() {
            return None;
        }
        match self.phase {
            ObservationPhase::Waiting { expires_at } => Some(expires_at),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
