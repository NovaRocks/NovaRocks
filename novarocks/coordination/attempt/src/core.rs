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

//! An ordered prefix updates the affected protocol owners. Only real external
//! dependencies (including publication) may delay the next protocol action.
mod observations;
mod sends;
mod subscriptions;
mod turn;
use crate::{
    AttemptCore,
    config::FrozenTransportLimits,
    diagnostics::controller::DiagnosticCollector,
    dispatch::{Dispatch, Geometry},
    effect::*,
    error::TaskExecutionError as Error,
    execution::QueryTaskExecution,
    failure::AttemptFailure,
    graph::TaskGraph,
    ids::OperationIds,
    input::*,
    port_output::{
        AbortIssueSettlement, AttemptTerminal, AttemptToLogical, AttemptToLogicalBody as Output,
    },
    publication::{
        ProtocolMembership,
        protocol_cursor::{ProtocolPublicationCursor, PublicationApplyDisposition},
    },
    root_control::{RootControl, RootSealRefusal},
    start::*,
    terminal::{
        OriginalHorizon, TerminalController, TerminalDirective, TerminalFacts, TerminalWake,
    },
};
use novarocks_coordination_types::{
    AttemptActionId as Action, AttemptActivationIdentity, AttemptConvergenceMode as Mode,
    AttemptIssueSettlement as Settlement, AttemptNodeExecutionConvergence as Evidence,
    AttemptRequestToken as Token, AttemptRootFailure, AttemptRootProjection, CounterObservation,
    LogicalToAttemptBody as Command, MonotonicInstant as Time,
};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef as Part, OperationEnvelope,
    OperationKind as Kind, OperationOutcome, OperationWaitCaps, ReleaseNodeExecution,
    TaskIdentity as Task, TaskOperationId as Op,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    num::NonZeroU64,
    sync::Arc,
    time::Duration,
};
use subscriptions::{SubscriptionStep, Subscriptions};
fn schedule(detail: &str) -> Error {
    Error::Schedule(detail.into())
}
fn protocol(err: Error) -> AttemptFailure {
    AttemptFailure::TaskProtocol(Box::new(err))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InputSelection {
    Prefer(AttemptSourceId),
    Only(AttemptSourceId),
}
#[derive(Debug)]
pub struct AttemptStep {
    pub selection: InputSelection,
    pub stop_producing: bool,
    /// Transfer in order. Record HeaderDispatch before the matching SendBatch.
    pub effects: Vec<AttemptEffect>,
    pub notice_action: Option<Action>,
    /// The original root acknowledgement is independent of a failure
    /// discovered while driving the same round.
    pub root_control_processed: Option<(Action, AttemptInputId)>,
    pub diagnostic_failure: Option<AttemptFailure>,
    pub round_result: Option<Result<(), AttemptFailure>>,
}
#[derive(Debug)]
struct Header {
    material: FrozenHeader,
    operation: Op,
    pending: BTreeSet<Task>,
    replay: Option<Vec<Task>>,
}
#[derive(Debug)]
pub struct Core {
    activation: AttemptActivationIdentity,
    sources: AttemptSources,
    now: Time,
    caps: OperationWaitCaps,
    budget: Duration,
    limits: FrozenTransportLimits,
    price: crate::dispatch::TaskPricing,
    next: u64,
    started: bool,
    running: bool,
    execution: QueryTaskExecution,
    terminal: TerminalController,
    root: RootControl,
    subscriptions: Subscriptions,
    publication: ProtocolPublicationCursor,
    publishing: Option<(Action, PublicationApplied)>,
    root_messages: VecDeque<Output<AttemptFailure>>,
    last_root: Option<AttemptRootProjection>,
    seal_applied: bool,
    observe_dev_root: bool,
    headers: BTreeMap<Part, Header>,
    confirmed_headers: BTreeSet<Part>,
    dispatch: Dispatch,
    retries: BTreeMap<Op, OperationIntent>,
    aborts: BTreeMap<Op, Action>,
    late_aborts: BTreeMap<(Action, Op), Action>,
    header_owner: BTreeMap<Op, Part>,
    closure_started: BTreeMap<Part, Time>,
    closed_business: bool,
    normal_release_permitted: bool,
    expected_sent: bool,
    counters_closed: bool,
    failure_counters: bool,
    diagnostic_publication: Option<Action>,
    lifecycle_snapshot: Option<Arc<crate::publication::RuntimeFilterDiagnostic>>,
    convergence: crate::convergence::RemoteConvergence,
    diagnostic_read: Option<(Action, Token)>,
    info_requests: BTreeMap<Part, Token>,
    info_flights: BTreeSet<Action>,
    info_candidates: BTreeSet<Part>,
    lifecycle_diagnostics: bool,
    observation_windows: (Option<Time>, Option<Time>),
    effects: Vec<AttemptEffect>,
    observation_losses: Vec<subscriptions::SubscriptionExhaustion>,
    diagnostic_failure: Option<AttemptFailure>,
    failure: Option<AttemptFailure>,
    wake: TerminalWake,
    backend_tail: Option<AttemptInputId>,
}
impl Core {
    /// Observe an already accepted Task failure without selecting a terminal.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn selected_task_failure_for_test(
        &self,
    ) -> Option<&novarocks_coordination_types::SelectedTaskTermination> {
        self.execution.selected_task_failure()
    }

    /// Observe the demand latch and its live recovery deadline in a fixture.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn terminal_control_state_for_test(&self) -> (bool, Option<Time>) {
        (
            self.execution.result_terminal_control_required(),
            self.execution.result_terminal_control_recovery_deadline(),
        )
    }

    fn from_start(start: AttemptStart, price: crate::dispatch::TaskPricing) -> Result<Self, Error> {
        let AttemptStart {
            activation,
            plan,
            ids,
            initial_now,
            sources,
            observe_dev_root,
            observe_lifecycle_diagnostics,
        } = start;
        let FrozenAttemptPlan {
            graph,
            writers,
            summary_sources,
            headers,
            wait_caps,
            max_error_duration,
            statement_deadline,
            coordination,
            transport,
            retry,
            pumps,
            require_all_task_terminals,
        } = plan;
        let graph = TaskGraph::from_frozen(graph)?;
        let distinct = [
            sources.actor,
            sources.publication,
            sources.process,
            sources.backend_source,
            sources.transport,
            sources.subscription,
            sources.observation,
            sources.membership,
        ];
        if distinct
            .iter()
            .enumerate()
            .any(|(i, s)| distinct[..i].contains(s))
            || !headers.keys().eq(graph.node_executions())
            || max_error_duration.is_zero()
            || initial_now
                .since_origin()
                .checked_add(max_error_duration)
                .is_none()
        {
            return Err(schedule(
                "registration differs from the frozen attempt plan",
            ));
        }
        let mut split_sources = pumps.iter().filter_map(|(source, kind)| {
            matches!(kind, crate::effect::PumpKind::SplitAssignment).then_some(*source)
        });
        let split_source = split_sources.next();
        if split_sources.next().is_some() {
            return Err(schedule("more than one original split profile Source"));
        }
        let mut dynamic_sources = pumps.iter().filter_map(|(source, kind)| {
            matches!(kind, crate::effect::PumpKind::DynamicFilters).then_some(*source)
        });
        let dynamic_source = dynamic_sources.next();
        if dynamic_sources.next().is_some()
            || dynamic_source.is_some() && dynamic_source == split_source
        {
            return Err(schedule(
                "dynamic filter feedback differs from its original Source",
            ));
        }
        let root = RootControl::new(activation.identity, &graph)?;
        let publication = ProtocolPublicationCursor::new(
            &graph,
            ProtocolMembership {
                writers,
                summary_sources,
            },
        )?;
        let diagnostics = DiagnosticCollector::with_details(
            activation.identity,
            graph.root_identity(),
            activation.policy.retain_diagnostics,
            activation.policy.observe_task_summaries,
            graph.tasks().map(|task| task.identity()),
        );
        let subscriptions = Subscriptions::new(
            graph.node_executions().copied(),
            ids,
            coordination.status_subscription_error_budget,
        )?;

        let convergence = crate::convergence::RemoteConvergence::new(&graph);
        let mut execution = QueryTaskExecution::new(
            graph,
            initial_now,
            OperationIds::new(ids),
            wait_caps,
            split_source,
            transport
                .ordinary_request_max_bytes
                .checked_sub(transport.ordinary_response_limit_field_bytes)
                .ok_or_else(|| schedule("ordinary Apply limit cannot hold its response limit"))?,
        )?;
        if require_all_task_terminals {
            execution.require_all_task_terminals();
        }
        execution.bind_diagnostic_collector(diagnostics);
        execution.bind_split_pump(split_source);
        execution.bind_dynamic_feedback(dynamic_source);
        let mut projected = BTreeMap::new();
        for (p, material) in headers {
            let pending = execution
                .tasks_for_node_execution(p)
                .iter()
                .copied()
                .collect::<BTreeSet<_>>();
            if pending.is_empty() {
                return Err(schedule("creation header has no original tasks"));
            }
            if !material.has_runtime_filter {
                execution.diagnostic_sources.observe_info(p, true, None)?;
            }
            projected.insert(
                p,
                Header {
                    material,
                    operation: execution.issue_operation_id(),
                    pending,
                    replay: None,
                },
            );
        }
        Ok(Self {
            activation: activation.identity,
            sources,
            now: initial_now,
            caps: wait_caps,
            budget: max_error_duration,
            limits: transport,
            price,
            next: 0,
            started: false,
            running: false,
            execution,
            terminal: TerminalController::new(),
            root,
            subscriptions,
            publication,
            publishing: None,
            root_messages: VecDeque::new(),
            last_root: None,
            seal_applied: false,
            observe_dev_root,
            header_owner: projected.iter().map(|(&p, h)| (h.operation, p)).collect(),
            headers: projected,
            late_aborts: BTreeMap::new(),
            confirmed_headers: BTreeSet::new(),
            dispatch: Dispatch::new(wait_caps, max_error_duration, retry, statement_deadline),
            retries: BTreeMap::new(),
            aborts: BTreeMap::new(),
            closure_started: BTreeMap::new(),
            closed_business: false,
            normal_release_permitted: false,
            expected_sent: false,
            counters_closed: false,
            failure_counters: false,
            diagnostic_publication: None,
            lifecycle_snapshot: None,
            convergence,
            diagnostic_read: None,
            info_requests: BTreeMap::new(),
            info_flights: BTreeSet::new(),
            info_candidates: BTreeSet::new(),
            lifecycle_diagnostics: observe_lifecycle_diagnostics,
            observation_windows: (None, None),
            effects: Vec::new(),
            observation_losses: Vec::new(),
            diagnostic_failure: None,
            failure: None,
            wake: TerminalWake::Continuation,
            backend_tail: None,
        })
    }
    fn issue(&mut self) -> Result<(Action, Token), Error> {
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| schedule("attempt action identity exhausted"))?;
        let v = NonZeroU64::new(self.next).expect("positive action");
        Ok((Action::new(v), Token::new(v)))
    }
    fn emit(&mut self, class: EffectClass, body: EffectBody) -> Result<Action, Error> {
        let (id, _) = self.issue()?;
        self.effects.push(AttemptEffect { id, class, body });
        Ok(id)
    }
    fn port(&mut self, body: Output<AttemptFailure>) -> Result<Action, Error> {
        let (id, _) = self.issue()?;
        self.push_port(id, body);
        Ok(id)
    }
    fn push_port(&mut self, id: Action, body: Output<AttemptFailure>) {
        self.effects.push(AttemptEffect {
            id,
            class: EffectClass::Reply,
            body: EffectBody::Port(AttemptToLogical {
                activation: self.activation,
                action: id,
                body,
            }),
        });
    }
    /// A failed local reader cannot be recovered by reopening a remote subscription.
    pub fn reader_failed(&mut self, failure: crate::failure::HostProjectedFailure) {
        self.fail(AttemptFailure::Host(failure));
    }

    fn fail(&mut self, failure: AttemptFailure) {
        if self.closed_business {
            self.diagnostic_failure.get_or_insert(failure);
        } else {
            // Preserve every decision in arrival order. A later definite
            // result can settle an earlier, still uncertain creation.
            self.terminal.record_original_failure(failure.clone());
            self.failure.get_or_insert(failure);
        }
    }
    fn root_projection(&self) -> Option<AttemptRootProjection> {
        let root = self.execution.graph().root_identity();
        let task = self.execution.task(root.task_id())?;
        let status = task.status()?;
        if !task.installed() && !status.is_terminal() {
            return None;
        }
        let failure = match self.execution.selected_task_failure() {
            Some(selected) if selected.detail().is_derived() => AttemptRootFailure::DerivedPending,
            Some(selected) => AttemptRootFailure::Authoritative(selected.clone()),
            None => AttemptRootFailure::None,
        };
        Some(AttemptRootProjection {
            status: status.clone(),
            failure,
        })
    }
}

#[cfg(test)]
mod tests;
