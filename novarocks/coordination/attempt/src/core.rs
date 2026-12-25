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
mod closing;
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
    port_output::{AttemptTerminal, AttemptToLogical, AttemptToLogicalBody as Output},
    publication::{
        ProtocolMembership,
        protocol_cursor::{ProtocolPublicationCursor, PublicationApplyDisposition},
    },
    root_control::{RootControl, RootSealRefusal},
    split_delivery::{SplitOutcome, TaskSplitSnapshot},
    start::*,
    terminal::{TerminalController, TerminalDirective, TerminalFacts, TerminalWake},
};
use novarocks_coordination_types::{
    AttemptActionId as Action, AttemptActivationIdentity, AttemptConvergenceMode as Mode,
    AttemptNodeExecutionConvergence as Evidence, AttemptRequestToken as Token, AttemptRootFailure,
    AttemptRootProjection, CounterObservation, LogicalToAttemptBody as Command,
    MonotonicInstant as Time,
};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef as Part, OperationEnvelope,
    OperationKind as Kind, OperationOutcome, OperationWaitCaps, ReleaseNodeExecution,
    TaskIdentity as Task, TaskOperationId as Op,
};
use std::{
    collections::{BTreeMap, BTreeSet},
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

#[derive(Debug)]
pub struct AttemptStep {
    pub stop_producing: bool,
    /// Transfer effects in order.
    pub effects: Vec<AttemptEffect>,
    pub diagnostic_failure: Option<AttemptFailure>,
    pub round_result: Option<Result<(), AttemptFailure>>,
}
#[derive(Debug)]
struct Header {
    material: FrozenHeader,
    pending: BTreeSet<Task>,
}
#[derive(Debug)]
pub struct Core {
    activation: AttemptActivationIdentity,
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
    last_root: Option<AttemptRootProjection>,
    observe_dev_root: bool,
    headers: BTreeMap<Part, Header>,
    confirmed_headers: BTreeSet<Part>,
    dispatch: Dispatch,
    remaining_headers: usize,
    closed_business: bool,
    business_succeeded: bool,
    closing: Option<Mode>,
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

    /// The latest time this core has decided at. No later input may precede it.
    pub const fn now(&self) -> Time {
        self.now
    }

    fn from_start(start: AttemptStart, price: crate::dispatch::TaskPricing) -> Result<Self, Error> {
        let AttemptStart {
            activation,
            plan,
            ids,
            initial_now,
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
            transport,
            retry,
            split_profile,
            dynamic_filters,
            require_all_task_terminals,
        } = plan;
        let graph = TaskGraph::from_frozen(graph)?;
        if !headers.keys().eq(graph.node_executions())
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
        if dynamic_filters.is_some() && dynamic_filters == split_profile {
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
        let subscriptions =
            Subscriptions::new(graph.node_executions().copied(), ids, max_error_duration);
        let convergence = crate::convergence::RemoteConvergence::new(&graph);
        let mut execution = QueryTaskExecution::new(
            graph,
            initial_now,
            OperationIds::new(ids),
            wait_caps,
            split_profile,
            transport
                .ordinary_request_max_bytes
                .checked_sub(transport.ordinary_response_limit_field_bytes)
                .ok_or_else(|| schedule("ordinary Apply limit cannot hold its response limit"))?,
        )?;
        if require_all_task_terminals {
            execution.require_all_task_terminals();
        }
        execution.bind_diagnostic_collector(diagnostics);
        execution.bind_dynamic_feedback(dynamic_filters);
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
            projected.insert(p, Header { material, pending });
        }
        Ok(Self {
            activation: activation.identity,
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
            last_root: None,
            observe_dev_root,
            remaining_headers: projected.len(),
            headers: projected,
            confirmed_headers: BTreeSet::new(),
            dispatch: Dispatch::new(wait_caps, max_error_duration, retry, statement_deadline),
            closed_business: false,
            business_succeeded: false,
            closing: None,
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
        })
    }
    /// Whether splits may be fetched and submitted. False before the attempt
    /// runs, while a failure is being decided and for good once it stops.
    pub fn split_supply_allowed(&self) -> bool {
        self.execution.split_supply_allowed()
    }

    /// The next final verdict of a submitted split update, in decision order.
    pub fn next_split_outcome(&mut self) -> Option<SplitOutcome> {
        self.execution.next_split_outcome()
    }

    /// The next Task whose queue facts changed since they were last taken.
    pub fn next_split_progress(&mut self) -> Option<TaskSplitSnapshot> {
        self.execution.next_split_progress()
    }

    /// An identity for a cause the host is about to register. It comes from
    /// the action numbers, so no other registered cause can have it.
    pub fn issue_failure(&mut self) -> Result<crate::failure::HostFailureRef, Error> {
        let (id, _) = self.issue()?;
        Ok(crate::failure::HostFailureRef(
            NonZeroU64::new(id.get()).expect("positive action"),
        ))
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
    fn port(&mut self, body: Output<AttemptFailure>) -> Result<(), Error> {
        let (id, _) = self.issue()?;
        self.push_port(id, body);
        Ok(())
    }
    fn push_port(&mut self, id: Action, body: Output<AttemptFailure>) {
        self.effects.push(AttemptEffect {
            id,
            class: EffectClass::Reply,
            body: EffectBody::Port(AttemptToLogical {
                activation: self.activation,
                body,
            }),
        });
    }
    /// A failed local reader cannot be recovered by reopening a remote subscription.
    pub fn reader_failed(&mut self, failure: crate::failure::HostProjectedFailure) {
        self.fail(AttemptFailure::Host(failure));
    }

    fn fail(&mut self, failure: AttemptFailure) {
        self.fail_until(failure, None)
    }
    fn fail_until(&mut self, failure: AttemptFailure, header_deadline: Option<Time>) {
        if self.closed_business {
            self.diagnostic_failure.get_or_insert(failure);
        } else {
            // Preserve every decision in arrival order. A later definite
            // result can settle an earlier, still uncertain creation.
            self.terminal
                .record_original_failure(failure.clone(), header_deadline);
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
