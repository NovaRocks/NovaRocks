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

//! One serial logical execution owner. All work below is passive state or an
//! ordered intent; the carrier owns waiting, original resources and actual exit.

mod actions;
mod attempts;
mod backend;
mod convergence;
mod facts;
mod results;

use crate::{
    CoreFault, EffectSink, LogicalActionId,
    cancel::LogicalCancellationReason,
    convergence::ConvergenceRecord,
    effect::{
        BackendEffect, ConsumerEffect, GovernanceEffect, LogicalEffect, LogicalEffectBody,
        RelayEffect,
    },
    input::{LogicalInput, RegistryClose, RegistryNodeExecutionConvergence},
    ready::InternalReady,
    root_control::RootControl,
    stand_down::NodeExecutionStandDownLedger,
    start::{LogicalConclusion, LogicalOutputMode, LogicalStart},
    state::LogicalExecutionState,
    visibility::VisibilityState,
};
use novarocks_coordination_types::{
    AttemptActionId, AttemptActivationIdentity, AttemptConvergenceClosure, AttemptConvergenceMode,
    AttemptRequestToken, MonotonicInstant, OperationIds, QueryExecutionError,
};
use novarocks_execution_types::NodeExecutionRef;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
    sync::Arc,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvariantViolation {
    State,
    Activation,
    OpenAuthorityAfterConclusion,
    MissingActionResult,
    PrematureRetirement,
}

struct Attempt {
    activation: AttemptActivationIdentity,
    node_executions: Arc<[NodeExecutionRef]>,
    stand_down: NodeExecutionStandDownLedger,
    convergence: ConvergenceRecord,
    root: Option<RootControl>,
    activated: bool,
    attempt_lost: bool,
    supervisor_settled: bool,
    relay_started: bool,
    relay_issued: bool,
    read_owner: bool,
    relay_end_handoff: Option<novarocks_execution_types::root_result::RootResultEnd>,
    read_seal_issued: bool,
    read_sealed: bool,
    read_termination_authorized: bool,
    backend_run_failed: bool,
    backend_run_failure: Option<crate::input::FailureReport>,
    backend_run_complete: bool,
    closing: Option<AttemptConvergenceMode>,
    closing_notified: bool,
    stop_notified: bool,
    terminal_cut: Option<MonotonicInstant>,
    remote_deadline: Option<MonotonicInstant>,
    diagnostic_emitted: bool,
    profile_published: bool,
    relay_stopping: bool,
    runtime_filters: Option<Arc<novarocks_coordination_types::RuntimeFilterDiagnostic>>,
    ready_cut_recorded: bool,
}

impl Attempt {
    fn new(
        activation: AttemptActivationIdentity,
        node_executions: Arc<[NodeExecutionRef]>,
        start: &LogicalStart,
    ) -> Self {
        let stand_down = NodeExecutionStandDownLedger::new(
            activation,
            &node_executions,
            start.budgets.operation_wait_caps,
        );
        Self {
            activation,
            node_executions,
            stand_down,
            convergence: ConvergenceRecord::new(
                activation,
                start.policy.output != LogicalOutputMode::CompletionOnly,
                true,
                true,
            ),
            root: None,
            activated: false,
            attempt_lost: false,
            supervisor_settled: false,
            relay_started: false,
            relay_issued: false,
            read_owner: false,
            relay_end_handoff: None,
            read_seal_issued: false,
            read_sealed: false,
            read_termination_authorized: false,
            backend_run_failed: false,
            backend_run_failure: None,
            backend_run_complete: false,
            closing: None,
            closing_notified: false,
            stop_notified: false,
            terminal_cut: None,
            remote_deadline: None,
            diagnostic_emitted: false,
            profile_published: false,
            relay_stopping: false,
            runtime_filters: None,
            ready_cut_recorded: false,
        }
    }
}

#[derive(Clone, Copy)]
enum BackendAction {
    Activate(AttemptActivationIdentity),
    Run(AttemptActivationIdentity),
    SealRead(AttemptActivationIdentity),
    Resources(AttemptActivationIdentity),
    RecordCut,
    RecordSuccess,
    RecordReady(AttemptActivationIdentity),
    RetirePreparation,
}
#[derive(Clone, Copy)]
enum ConsumerAction {
    Schema,
    EndSlot(AttemptActivationIdentity),
    End(AttemptActivationIdentity),
    Output,
    Failure,
    InternalReply,
    Ready,
    Diagnostics,
    Convergence,
}
#[derive(Clone, Copy)]
enum GovernanceAction {
    Register(AttemptActivationIdentity),
    Resolve(AttemptActivationIdentity),
    EndTracking(AttemptActivationIdentity),
    ReleaseStage,
    Cancel,
    CompleteOwner,
}
#[derive(Clone, Copy)]
enum ActionTag {
    Backend(BackendAction),
    Relay(AttemptActivationIdentity),
    Consumer(ConsumerAction),
    Governance(GovernanceAction),
}
#[derive(Clone, Copy)]
struct RelayWaiter {
    source: crate::LogicalSourceId,
    token: crate::LogicalRequestToken,
    activation: AttemptActivationIdentity,
}
struct Action {
    tag: ActionTag,
    result_received: bool,
    exited: bool,
}

// Design: ADR-0329 (docs/adr/ADR-0329-start-each-logical-execution-at-most-once.md)
/// Ordered effects follow the original roster and the live host actions.
pub struct LogicalExecutionCore {
    start: LogicalStart,
    state: LogicalExecutionState,
    attempt: Attempt,
    visibility: VisibilityState,
    ready: Option<InternalReady>,
    ids: OperationIds,
    actions: BTreeMap<LogicalActionId, Action>,
    outbox: VecDeque<LogicalEffect>,
    next_action: u64,
    next_request: u64,
    cancellation: Option<LogicalCancellationReason>,
    scope_cancellation_requested: bool,
    logical_failure: Option<QueryExecutionError>,
    supervision_failure: Option<QueryExecutionError>,
    close: Option<RegistryClose>,
    close_deadline: Option<MonotonicInstant>,
    shortening_pass: bool,
    ingress_closed: bool,
    started: bool,
    output_exposed: bool,
    visibility_waiter: Option<RelayWaiter>,
    end_waiter: Option<RelayWaiter>,
    closing_pass: bool,
    end_settled: bool,
    preparation_retiring: bool,
    preparation_retired: bool,
    stage_releasing: bool,
    stage_released: bool,
    owner_completing: bool,
    owner_completed: bool,
    retirable: bool,
    now: MonotonicInstant,
}

impl LogicalExecutionCore {
    pub fn new(start: LogicalStart) -> Self {
        start
            .validate()
            .expect("logical start facts satisfy the frozen contract");
        let initial = start.first_attempt.activation;
        let attempt = Attempt::new(
            initial,
            Arc::from(start.first_attempt.node_executions.clone()),
            &start,
        );
        let state = LogicalExecutionState::new(initial, start.policy.output);
        let visibility = VisibilityState::new(start.policy.output, start.policy.root_carrier);
        let ready = start
            .policy
            .internal_plan
            .map(|plan| InternalReady::new(plan, start.budgets.observation));
        let ids = OperationIds::new(start.id_seed);
        let now = start.started_at;
        Self {
            start,
            state,
            attempt,
            visibility,
            ready,
            ids,
            actions: BTreeMap::new(),
            outbox: VecDeque::new(),
            next_action: 1,
            next_request: 1,
            cancellation: None,
            scope_cancellation_requested: false,
            logical_failure: None,
            supervision_failure: None,
            close: None,
            close_deadline: None,
            shortening_pass: false,
            ingress_closed: false,
            started: false,
            output_exposed: false,
            end_settled: false,
            visibility_waiter: None,
            end_waiter: None,
            closing_pass: false,
            preparation_retiring: false,
            preparation_retired: false,
            stage_releasing: false,
            stage_released: false,
            owner_completing: false,
            owner_completed: false,
            retirable: false,
            now,
        }
    }

    pub fn handle(
        &mut self,
        now: MonotonicInstant,
        input: LogicalInput,
        out: &mut dyn EffectSink,
    ) -> Result<(), CoreFault> {
        assert!(
            now >= self.now,
            "logical monotonic input cannot move backwards"
        );
        self.now = now;
        self.apply(input)?;
        if let Some(error) = self.supervision_failure.clone() {
            self.reject_pending_result_requests(error);
        }
        self.flush(out);
        // A failed supervisor still receives original settlements, but
        // cannot drive a subsequent cancellation's closing pass.
        while self.supervision_failure.is_none() {
            self.drive()?;
            if self.outbox.is_empty() && !self.closing_pass {
                break;
            }
            self.flush(out);
        }
        Ok(())
    }

    fn apply(&mut self, input: LogicalInput) -> Result<(), CoreFault> {
        match input {
            LogicalInput::Started => {
                if self.started {
                    return Err(CoreFault::UnexpectedInput);
                }
                self.started = true;
                let activation = self.start.first_attempt.activation;
                self.queue(LogicalEffectBody::Governance(
                    GovernanceEffect::RegisterObligation { activation },
                ));
                if self.start.policy.output == LogicalOutputMode::ResultStream {
                    self.queue(LogicalEffectBody::Consumer(ConsumerEffect::ExposeOutput {
                        activation,
                    }));
                }
                self.queue(LogicalEffectBody::Backend(BackendEffect::ActivateAttempt {
                    activation,
                }));
            }
            LogicalInput::AttemptPort(message) => self.apply_attempt(*message)?,
            LogicalInput::ActionResult { action, result } => self.apply_result(action, result)?,
            LogicalInput::ActionExited { action } => self.apply_exit(action)?,
            LogicalInput::Relay {
                source,
                token,
                activation,
                request,
            } => self.apply_relay(source, token, activation, request)?,
            LogicalInput::Internal {
                source,
                token,
                activation,
                request,
            } => self.apply_internal(source, token, activation, request)?,
            LogicalInput::RegistryNodeExecution {
                activation,
                node_execution,
                convergence,
            } => {
                let now = self.now;
                let attempt = self.attempt_mut(activation)?;
                if !attempt.stand_down.contains(node_execution) {
                    return Err(CoreFault::ForeignExecution);
                }
                attempt
                    .stand_down
                    .observe_registry(now, node_execution, convergence)
                    .map_err(|_| CoreFault::UnexpectedInput)?;
            }
            LogicalInput::Cancelled(reason) => self.cancel(reason),
            LogicalInput::RegistryClose(close) => {
                self.close_deadline = Some(
                    self.close_deadline
                        .map_or(self.now, |old| old.min(self.now)),
                );
                self.shortening_pass = true;
                if self.close != Some(RegistryClose::Shutdown) {
                    self.close = Some(close);
                }
                if (close == RegistryClose::Shutdown || self.state.conclusion().is_none())
                    && !self.scope_cancellation_requested
                {
                    self.scope_cancellation_requested = true;
                    self.queue(LogicalEffectBody::Governance(
                        GovernanceEffect::RequestShutdownCancellation,
                    ));
                }
            }
            LogicalInput::RegistryJoinReadiness {
                source,
                token,
                close_ingress,
            } => {
                let ready = self.protocol_join_ready();
                if ready && close_ingress {
                    self.ingress_closed = true;
                }
                self.queue(LogicalEffectBody::RegistryJoinReply {
                    source,
                    token,
                    ready,
                });
            }
            LogicalInput::ConsumerClosed { source: _ } => {
                if !self.scope_cancellation_requested
                    && matches!(
                        self.state.conclusion(),
                        None | Some(LogicalConclusion::ComputationReady)
                    )
                {
                    self.scope_cancellation_requested = true;
                    self.queue(LogicalEffectBody::Governance(
                        GovernanceEffect::RequestClientCancellation,
                    ));
                }
            }
            LogicalInput::Snapshot { source, token } => {
                self.queue(LogicalEffectBody::SnapshotReply { source, token })
            }
            LogicalInput::Timer => {}
        }
        Ok(())
    }

    fn attempt_mut(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<&mut Attempt, CoreFault> {
        if activation.execution().query_id() != self.start.identity {
            return Err(CoreFault::ForeignExecution);
        }
        let held = &mut self.attempt;
        if held.activation != activation {
            return Err(CoreFault::ForeignActivation);
        }
        Ok(held)
    }
    fn queue(&mut self, body: LogicalEffectBody) {
        let action = self.issue_action();
        self.queue_reserved(action, body);
    }
    fn queue_reserved(&mut self, action: LogicalActionId, body: LogicalEffectBody) {
        self.outbox.push_back(LogicalEffect { action, body });
    }
    fn fresh_action(&self) -> LogicalActionId {
        LogicalActionId::new(
            NonZeroU64::new(self.next_action).expect("logical action identity remains nonzero"),
        )
    }
    fn issue_action(&mut self) -> LogicalActionId {
        let id = self.fresh_action();
        self.next_action = self
            .next_action
            .checked_add(1)
            .expect("logical action identity exhausted");
        id
    }
    fn issue_request(&mut self) -> AttemptRequestToken {
        let id = AttemptRequestToken::new(
            NonZeroU64::new(self.next_request).expect("logical request identity remains nonzero"),
        );
        self.next_request = self
            .next_request
            .checked_add(1)
            .expect("logical request identity exhausted");
        id
    }
    fn flush(&mut self, out: &mut dyn EffectSink) {
        while !self.outbox.is_empty() {
            let mut effect = self
                .outbox
                .pop_front()
                .expect("checked nonempty ordered effect intents");
            let failed_business = self.supervision_failure.is_some()
                && effect.work_kind() == crate::effect::LogicalWorkKind::Business
                // The original committed success still owes its End handoff.
                && !matches!(effect.body, LogicalEffectBody::Consumer(ConsumerEffect::EnqueueEnd { .. }));
            if let Some(error) = self.supervision_failure.as_ref() {
                Self::reject_unissued_permission(&mut effect.body, error);
            }
            let LogicalEffect { action, body } = effect;
            if failed_business
                || (self.state.conclusion().is_some() && Self::cancelled_business(&body))
            {
                self.discard_unissued_business(&body);
                continue;
            }
            if let LogicalEffectBody::Relay(RelayEffect::Start { activation }) = &body {
                self.attempt_mut(*activation)
                    .expect("original relay attempt")
                    .relay_issued = true;
            }
            if let Some(tag) = Self::tag(&body) {
                self.actions.insert(
                    action,
                    Action {
                        tag,
                        result_received: false,
                        exited: false,
                    },
                );
            }
            out.emit(LogicalEffect { action, body });
        }
    }
    fn business_closed(&self) -> bool {
        self.state.conclusion().is_some() || self.supervision_failure.is_some()
    }
    fn reject_unissued_permission(body: &mut LogicalEffectBody, error: &QueryExecutionError) {
        match body {
            LogicalEffectBody::Relay(RelayEffect::Reply { response, .. })
                if matches!(
                    response,
                    crate::effect::RelayResponse::Opened
                        | crate::effect::RelayResponse::DeliveryGranted
                        | crate::effect::RelayResponse::VisibilityGranted
                ) =>
            {
                *response = crate::effect::RelayResponse::Rejected(error.clone());
            }
            LogicalEffectBody::Consumer(ConsumerEffect::InternalReply { response, .. })
                if matches!(response, crate::effect::InternalResponse::SourceRegistered) =>
            {
                *response = crate::effect::InternalResponse::Rejected(error.clone());
            }
            _ => {}
        }
    }
    fn discard_unissued_business(&mut self, body: &LogicalEffectBody) {
        if let LogicalEffectBody::Relay(RelayEffect::Start { activation }) = body {
            let attempt = self
                .attempt_mut(*activation)
                .expect("queued relay retains its attempt");
            assert!(
                !attempt.relay_issued,
                "only unissued relay work can be discarded"
            );
            attempt.relay_started = false;
            attempt.convergence.observe_relay_stopped(true);
        }
    }
    fn cancelled_business(body: &LogicalEffectBody) -> bool {
        matches!(
            body,
            LogicalEffectBody::Backend(
                BackendEffect::ActivateAttempt { .. } | BackendEffect::RunAttempt { .. }
            ) | LogicalEffectBody::Relay(RelayEffect::Start { .. })
        )
    }

    pub fn facts(&self) -> crate::facts::LogicalFacts<'_> {
        crate::facts::LogicalFacts::new(self)
    }
}
