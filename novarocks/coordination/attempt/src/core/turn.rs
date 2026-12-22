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

//! Input routing, ordered publications and the original execution decision.
use super::*;

use novarocks_coordination_types::LogicalToAttempt;

impl AttemptCore for Core {
    fn new(
        start: AttemptStart,
        price: crate::dispatch::TaskPricing,
    ) -> Result<Self, AttemptFailure> {
        Self::from_start(start, price).map_err(protocol)
    }
    fn handle(
        &mut self,
        now: Time,
        claim: AttemptInputClaim,
        input: AttemptInput,
    ) -> Result<AttemptStep, Error> {
        self.verify_source(claim.source, &input)?;
        // A timer or owner input may win its own class while earlier
        // Backend receipts are already waiting. Drain that finite cut
        // before deciding convergence, without waiting for later arrivals.
        if self.backend_tail.is_none()
            && (claim.source == self.sources.backend_source
                || self.convergence.end.is_some_and(|end| now >= end)
                || matches!(&input,AttemptInput::Port(msg) if matches!(msg.body, Command::BeginConvergence{remote_deadline,..} if now>=remote_deadline)))
        {
            self.backend_tail = claim
                .backend_cut
                .filter(|c| c.source == self.sources.backend_source)
                .and_then(|c| c.tail);
        }
        if claim.source == self.sources.backend_source && self.backend_tail == Some(claim.input) {
            self.backend_tail = None;
        }
        let processed = matches!(&input, AttemptInput::Port(msg)
            if matches!(msg.body, Command::SealRequest { .. } | Command::TerminalControlDemand { .. }))
            .then_some(claim.input);
        self.apply(now, input)?;
        self.drive_inner(processed)
    }
    fn next_deadline(&self) -> Option<Time> {
        if self.publishing.is_some()
            || self.backend_tail.is_some()
            || self.terminal.waiting_for_process()
        {
            return None;
        }
        [
            self.dispatch.next_deadline(),
            self.subscriptions.next_deadline(),
            self.execution.diagnostics().deadline(),
            self.convergence.end.filter(|_| {
                !self.convergence.reported || self.lifecycle_diagnostics || self.failure_counters
            }),
            self.terminal.next_deadline(),
            self.execution
                .result_terminal_control_recovery_deadline()
                .filter(|_| !self.closed_business),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}
impl Core {
    /// Apply one fact in receive order without scheduling new work.
    pub fn apply(&mut self, now: Time, input: AttemptInput) -> Result<(), Error> {
        if matches!(&input, AttemptInput::Port(msg) if msg.activation != self.activation) {
            return Err(schedule("foreign logical activation"));
        }
        self.execution.set_now(now)?;
        self.now = now;
        if self.lifecycle_diagnostics
            && self.lifecycle_snapshot.is_none()
            && self.convergence.end.is_some_and(|end| now >= end)
        {
            self.lifecycle_snapshot =
                Some(Arc::new(self.execution.diagnostic_sources.snapshot(now)));
        }
        let cancelling = self.terminal.stop_reason().is_some()
            || matches!(&input,AttemptInput::Port(msg) if matches!(msg.body,Command::Stop{..}));
        self.execution
            .with_diagnostics(|c, s| c.before_input(now, cancelling, s));
        if matches!(
            &input,
            AttemptInput::Executor(
                ExecutorFact::Operation(_)
                    | ExecutorFact::Observations(_)
                    | ExecutorFact::SubscriptionProgress(_)
                    | ExecutorFact::ReadProgress(_)
            ) | AttemptInput::Membership(_)
        ) {
            self.execution.signal_dynamic_feedback_progress();
        }
        self.wake = match (&input, self.wake) {
            (AttemptInput::Port(msg), _) if matches!(msg.body, Command::Stop { .. }) => {
                TerminalWake::Cancellation
            }
            (_, TerminalWake::Cancellation) => TerminalWake::Cancellation,
            (AttemptInput::Executor(ExecutorFact::ProcessSnapshot { .. }), previous) => previous,
            _ => TerminalWake::Round,
        };
        match input {
            AttemptInput::Bootstrap => {}
            AttemptInput::StartProtocol => {
                if self.started {
                    return Err(schedule("attempt protocol was already started"));
                }
                self.started = true;
            }
            AttemptInput::Timer => {}
            AttemptInput::Port(msg) => {
                let seal = matches!(msg.body, Command::SealRequest { .. });
                if seal || matches!(msg.body, Command::TerminalControlDemand { .. }) {
                    self.flush_observation_losses();
                }
                self.command(msg)?;
                // A later sibling may abort in this very prefix. Decide the
                // seal against exactly the facts preceding its request.
                if seal {
                    if !self.closed_business {
                        self.execution.propagate_demand()?;
                    }
                    self.evaluate_root()?;
                }
            }
            AttemptInput::Membership(view) => {
                for (p, observation) in view.processes {
                    if !self.headers.contains_key(&p) {
                        return Err(Error::UnknownOperation);
                    }
                    if matches!(observation, MembershipObservation::ExactReplacement(_))
                        && self
                            .execution
                            .remote_node_execution(p)
                            .unwrap()
                            .may_have_started()
                        && !self.convergence.resolved(p)
                    {
                        let (id, request) = self.issue()?;
                        self.convergence.requests.insert(request, (p, now));
                        self.effects.push(AttemptEffect {
                            id,
                            class: EffectClass::Settlement,
                            body: EffectBody::ObserveProcess {
                                request,
                                node_execution: p,
                            },
                        });
                    }
                }
            }
            AttemptInput::Executor(fact) => {
                if let Err(err) = self.executor(fact) {
                    self.fail(protocol(err));
                }
            }
        }
        Ok(())
    }

    /// Decide once after all currently available facts have been applied.
    pub fn drive(&mut self, now: Time) -> Result<AttemptStep, Error> {
        if self.next_deadline().is_some_and(|deadline| now >= deadline) {
            self.apply(now, AttemptInput::Timer)?;
        } else {
            self.execution.set_now(now)?;
            self.now = now;
        }
        self.drive_inner(None)
    }

    fn flush_observation_losses(&mut self) {
        if let Err(err) = self.settle_observation_losses() {
            self.fail(protocol(err));
        }
    }

    fn drive_inner(
        &mut self,
        root_control_processed: Option<AttemptInputId>,
    ) -> Result<AttemptStep, Error> {
        let wake = self.wake;
        // A publication may suspend terminal selection across a drive.
        // Only selection can consume a pending cancellation.
        if wake != TerminalWake::Cancellation {
            self.wake = TerminalWake::Continuation;
        }
        let mut round_result = None;
        if self.started && self.backend_tail.is_none() {
            self.flush_observation_losses();
            if let Err(err) = self.advance(wake) {
                self.fail(protocol(err));
            }
            if let Some(failure) = self.failure.take() {
                round_result = Some(Err(failure));
                if self.publishing.is_none() {
                    self.select_terminal(wake)?;
                }
            } else {
                round_result = Some(Ok(()));
            }
        } else if !self.started && self.closed_business && self.convergence.end.is_some() {
            // Activation may fail after binding the actor but before sending
            // StartProtocol. Settle only the original observers and local
            // resources. No protocol publication or business work can start.
            self.drive_observation()?;
            self.drive_diagnostics()?;
            self.drive_convergence()?;
        }
        let selection = if self.publishing.is_some() {
            // Older publication inputs can still own both result positions
            // until their read confirmations or process samples are handled.
            // Prefer the receipt, but let those inputs return their positions.
            // Only the matching receipt clears the publication in applied().
            InputSelection::Prefer(self.sources.publication)
        } else if self.terminal.waiting_for_process() {
            InputSelection::Only(self.sources.process)
        } else if self.backend_tail.is_some() {
            InputSelection::Only(self.sources.backend_source)
        } else {
            InputSelection::Prefer(self.sources.backend_source)
        };
        let root_control_processed = root_control_processed
            .map(|input| self.issue().map(|(action, _)| (action, input)))
            .transpose()?;
        let notice_action = if self.diagnostic_failure.is_some()
            || round_result
                .as_ref()
                .is_some_and(|result| result.is_err() || root_control_processed.is_none())
        {
            Some(self.issue()?.0)
        } else {
            None
        };
        Ok(AttemptStep {
            selection,
            stop_producing: self.closed_business,
            effects: std::mem::take(&mut self.effects),
            notice_action,
            root_control_processed,
            diagnostic_failure: self.diagnostic_failure.take(),
            round_result,
        })
    }
    fn verify_source(&self, actual: AttemptSourceId, input: &AttemptInput) -> Result<(), Error> {
        use ExecutorFact as F;
        let s = self.sources;
        let expected = match input {
            AttemptInput::Bootstrap | AttemptInput::StartProtocol | AttemptInput::Timer => s.actor,
            AttemptInput::Membership(_) => s.membership,
            AttemptInput::Port(msg) => match msg.body {
                Command::SealRequest { .. } | Command::TerminalControlDemand { .. } => {
                    s.observation
                }
                _ => s.owner,
            },
            AttemptInput::Executor(f) => match f {
                F::Operation(_) | F::LateClosure { .. } => s.backend_source,
                F::Observations(_) => s.observation,
                F::PublicationApplied { .. } => s.publication,
                F::SubscriptionProgress(_)
                | F::SubscriptionExited { .. }
                | F::ReadState(_)
                | F::ReadProgress(_) => s.subscription,
                F::ProcessSnapshot { .. } => s.process,
                F::SendStarted { .. } | F::Withdrawn { .. } => s.transport,
                _ => return Ok(()),
            },
        };
        if actual != expected {
            return Err(schedule("attempt input arrived on another source"));
        }
        Ok(())
    }
    fn command(&mut self, msg: LogicalToAttempt) -> Result<(), Error> {
        match msg.body {
            Command::Stop { reason, failure } => {
                self.terminal
                    .observe_stop(reason, AttemptFailure::Logical(failure));
                self.stop_business(false)?;
            }
            Command::Abort { action, request } => self.actor_abort(action, request)?,
            Command::SealRequest { token } => self.root.request(token)?,
            Command::TerminalControlDemand { token, root } => {
                let result = self
                    .execution
                    .require_result_terminal_control(root)
                    .map_err(protocol);
                self.port(Output::TerminalControlResult { token, result })?;
                if let Some(p) = self
                    .execution
                    .graph()
                    .node_execution_on_backend(root.worker_process_id())
                    && let Some(state) = self.subscriptions.exhaustion(p)
                {
                    self.fail(protocol(Error::NodeExecutionUnobservable {
                        backend: root.worker_process_id(),
                        state,
                    }));
                }
            }
            Command::BeginConvergence {
                mode,
                remote_deadline,
                computation_ready,
                retain_diagnostics,
            } => {
                if let Some(ready) = computation_ready {
                    if ready.activation != self.activation
                        || ready.root != self.execution.graph().root_identity()
                    {
                        return Err(schedule("foreign computation cut"));
                    }
                    if retain_diagnostics {
                        let now = self.now;
                        self.execution.with_diagnostics(|c, s| {
                            c.begin(ready)?;
                            c.before_input(now, self.terminal.stop_reason().is_some(), s);
                            Ok::<_, Error>(())
                        })?;
                    }
                } else {
                    self.execution.with_diagnostics(|c, _| c.stop_starting());
                }
                self.begin_convergence(remote_deadline)?;
                match mode {
                    Mode::Normal => {
                        self.execution.begin_normal_drain();
                        self.allow_normal_release();
                    }
                    Mode::Cleanup => self.stop_business(false)?,
                    Mode::LogicalOwnerFailed => {
                        self.stop_business(false)?;
                        self.close_node_executions(true);
                    }
                }
            }
        }
        Ok(())
    }
    fn executor(&mut self, fact: ExecutorFact) -> Result<(), Error> {
        use ExecutorFact as F;
        match fact {
            F::LateClosure {
                generation,
                operation_id,
            } => self.retire_late_closure(generation, operation_id)?,
            F::Operation(o) => {
                if o.reply_contract_violation
                    || matches!(
                        o.reply.dispatch_result(),
                        crate::operation::OperationDispatchResult::ApplyReplyContractViolation
                    )
                {
                    self.fail(protocol(Error::DispatchRejected {
                        kind: o.reply.kind,
                        result:
                            crate::operation::OperationDispatchResult::ApplyReplyContractViolation,
                    }));
                }
                self.receive(o.generation, o.reply.operation_id, Some(o.reply))?;
            }
            F::SendStarted { started_at, .. } => {
                if started_at > self.now {
                    return Err(schedule("future dispatch time"));
                }
            }
            F::Withdrawn { effect, outcome } => {
                if outcome == WithdrawalOutcome::DefinitelyUnsent {
                    for id in self.dispatch.members(effect) {
                        self.receive(effect, id, None)?;
                    }
                }
            }
            F::Observations(batch) => self.observe(batch)?,
            F::SubscriptionProgress(_)
            | F::ReadProgress(_)
            | F::ReadState(_)
            | F::SubscriptionExited { .. } => {
                if let Some(ex) = self.subscriptions.apply_independent(self.now, &fact)? {
                    self.exhaustion(ex)?;
                }
            }
            F::PublicationApplied { effect, result } => self.applied(effect, result)?,
            F::ProcessSnapshot {
                request,
                node_execution,
                sampled_at,
                observation,
            } => self.process(request, node_execution, sampled_at, observation)?,
            F::CounterObservationClosed => {
                self.close_counter_observation()?;
            }
            F::LocalConvergenceExited => {
                if !self.convergence.local_requested {
                    return Err(schedule("local exit before local cleanup"));
                }
                self.convergence.local_exited = true;
            }
            F::ActualExit { effect } => {
                self.info_flights.remove(&effect);
                if let Some((id, request)) = self.diagnostic_read
                    && id == effect
                {
                    self.execution
                        .with_diagnostics(|c, _| c.actual_exit(request))?;
                    self.diagnostic_read = None;
                }
            }
            F::NodeExecutionInfoFinished {
                request,
                node_execution,
                result,
            } => {
                if self.info_requests.get(&node_execution) != Some(&request) {
                    return Err(Error::UnknownOperation);
                }
                match result {
                    Ok(payload) => self.execution.diagnostic_sources.observe_info(
                        node_execution,
                        true,
                        Some(payload),
                    )?,
                    Err(_) => self
                        .execution
                        .diagnostic_sources
                        .unavailable(node_execution)?,
                }
            }
            F::DiagnosticsFinished {
                request,
                task,
                result,
            } => {
                let dispose = match self
                    .execution
                    .with_diagnostics(|c, _| c.result(request, task, result))
                {
                    Ok(d) => d,
                    Err(rejected) => {
                        let (err, d) = rejected.into_parts();
                        self.diagnostic_failure.get_or_insert(protocol(err));
                        d
                    }
                };
                if let Some(d) = dispose {
                    self.emit(EffectClass::Cleanup, d.into_effect())?;
                }
            }
            F::PumpTaskUpdate {
                pump,
                delivery,
                task,
                domain,
            } => self
                .execution
                .accept_split_delivery(pump, delivery, task, domain)?,
            F::PumpFailed { pump, failure } if self.execution.is_split_pump(pump) => {
                self.fail(failure)
            }
            F::PumpFinished { pump, result } if self.execution.is_split_pump(pump) => {
                if self.execution.finish_split_pump(pump)
                    && let Err(failure) = result
                {
                    self.fail(failure);
                }
            }
            F::SplitProfile { pump, observation } if self.execution.is_split_pump(pump) => {
                self.execution.observe_split_diagnostic(pump, observation)?
            }
            F::DynamicFiltersRead {
                request,
                task,
                result,
            } => {
                if let Some(failure) = self.execution.observe_dynamic_read(request, task, result) {
                    self.fail(failure);
                }
            }
            F::DynamicFilterFeedbackAdmitted {
                request,
                task,
                result,
            } => {
                if let Some(failure) = self
                    .execution
                    .observe_dynamic_admission(request, task, result)
                {
                    self.fail(failure);
                }
            }
            _ => return Err(Error::UnknownOperation),
        }
        Ok(())
    }
    fn applied(
        &mut self,
        effect: Action,
        result: Result<PublicationApplied, AttemptFailure>,
    ) -> Result<(), Error> {
        if self.diagnostic_publication == Some(effect) {
            self.diagnostic_publication = None;
            match result {
                Ok(PublicationApplied::Diagnostics) => {
                    self.port(Output::DiagnosticsPublished)?;
                }
                Ok(_) => {
                    self.diagnostic_failure.get_or_insert_with(|| {
                        protocol(schedule("wrong diagnostic publication kind"))
                    });
                }
                Err(failure) => {
                    self.diagnostic_failure.get_or_insert(failure);
                }
            }
            return Ok(());
        }
        let Some((expected, kind)) = self.publishing else {
            if let Err(failure) = result {
                self.diagnostic_failure.get_or_insert(failure);
            }
            return Ok(());
        };
        if expected != effect {
            return Ok(());
        }
        match (kind, &result) {
            (
                PublicationApplied::ProtocolBatch { .. },
                Ok(PublicationApplied::ProtocolBatch { .. }),
            ) => {}
            (_, Ok(actual)) if *actual != kind => {
                return Err(schedule("publication result has another kind"));
            }
            _ => {}
        }
        self.publishing = None;
        if matches!(kind, PublicationApplied::ProtocolBatch { .. }) {
            let value =
                result.map(|r| matches!(r, PublicationApplied::ProtocolBatch { published: true }));
            if let PublicationApplyDisposition::Failed(failure) =
                self.publication.applied(effect, value)
            {
                self.fail(failure);
            }
        } else if let Err(failure) = result {
            self.fail(failure);
        } else if kind == PublicationApplied::SealResult {
            self.seal_applied = self.root.sealed();
        }
        Ok(())
    }
    pub(super) fn evaluate_root(&mut self) -> Result<(), Error> {
        if self.root.sealed() {
            return Ok(());
        }
        let facts = self.execution.root_seal_facts(self.failure.is_some());
        let seal = if self.closed_business {
            self.root.refuse(RootSealRefusal::AttemptCleanup)
        } else {
            self.root.evaluate(facts)
        };
        if !self.closed_business
            && let Some(projection) = self.root_projection()
            && self.last_root.as_ref() != Some(&projection)
        {
            if self.observe_dev_root {
                let status = &projection.status;
                self.emit(
                    EffectClass::Publication,
                    EffectBody::Publish(Publication::DevRootObservation {
                        task: status.identity(),
                        status_version: status.version(),
                        installed: status.installed(),
                    }),
                )?;
            }
            self.last_root = Some(projection.clone());
            self.root_messages
                .push_back(Output::RootStatus(Box::new(projection)));
        }
        if let Some(seal) = seal {
            if seal.result.is_ok() {
                self.execution.begin_normal_drain();
            }
            let result = seal.result.map_err(|err| protocol(schedule(err.message())));
            self.root_messages.push_back(Output::SealResult {
                token: seal.token,
                result,
            });
        }
        Ok(())
    }
    fn publish(&mut self) -> Result<bool, Error> {
        if self.publishing.is_some() {
            return Ok(true);
        }
        if let Some(message) = self.root_messages.pop_front() {
            let kind = if matches!(message, Output::RootStatus(_)) {
                PublicationApplied::RootStatus
            } else {
                PublicationApplied::SealResult
            };
            self.publishing = Some((self.port(message)?, kind));
            return Ok(true);
        }
        if self.publication.permits_protocol_turn()
            && self
                .publication
                .select(&mut self.execution, self.root.sealed())?
        {
            self.publication.advance(&self.execution)?;
            let (id, _) = self.issue()?;
            let batch = self
                .publication
                .take_ready(id)
                .ok_or(Error::UnknownOperation)?;
            self.publishing = Some((id, PublicationApplied::ProtocolBatch { published: false }));
            self.effects.push(AttemptEffect {
                id,
                class: EffectClass::Publication,
                body: EffectBody::Publish(Publication::ProtocolBatch(batch)),
            });
            return Ok(true);
        }
        Ok(false)
    }
    fn select_terminal(&mut self, wake: TerminalWake) -> Result<(), Error> {
        if self.terminal.terminal().is_some() {
            return Ok(());
        }
        let (_, token) = self.issue()?;
        let facts = TerminalFacts {
            success_ready: self.seal_applied && self.execution.normal_drain_started(),

            wake,
            selected_task: self.execution.selected_task_failure(),
            horizon: self
                .terminal
                .observation()
                .map(|original| self.original_horizon(original)),
        };
        self.wake = TerminalWake::Continuation;
        match self.terminal.poll(self.now, facts, Some(token))? {
            TerminalDirective::Selected(terminal) => {
                self.stop_business(matches!(terminal, AttemptTerminal::Completed))?;
                self.port(Output::AttemptTerminal(terminal))?;
            }
            TerminalDirective::ObserveProcess { request, original } => {
                let node_execution = self
                    .execution
                    .graph()
                    .node_execution_on_backend(original)
                    .ok_or(Error::UnknownOperation)?;
                self.emit(
                    EffectClass::Settlement,
                    EffectBody::ObserveProcess {
                        request,
                        node_execution,
                    },
                )?;
            }
            TerminalDirective::Wait => {}
            _ => return Err(schedule("terminal decision lost its original request")),
        }
        Ok(())
    }
    fn advance(&mut self, wake: TerminalWake) -> Result<(), Error> {
        self.tick_sends()?;
        if self.publishing.is_some() {
            return Ok(());
        }
        if !self.closed_business {
            self.execution.propagate_demand()?;
            self.execution.try_begin_normal_drain();
            if self
                .execution
                .result_terminal_control_recovery_deadline()
                .is_some_and(|end| end <= self.now)
            {
                self.fail(protocol(schedule(
                    "required root terminal control did not arrive before its original deadline",
                )));
            }
        }
        self.evaluate_root()?;
        if self.publish()? {
            return Ok(());
        }
        self.select_terminal(wake)?;
        if self.execution.normal_drain_started()
            && self.convergence.end.is_some()
            && self.terminal.stop_reason().is_none()
        {
            self.stop_business(true)?;
        }
        let running = !self.closed_business && !self.terminal.has_pending_decision();
        if running && !self.running {
            self.check_creation_sizes()?;
            self.running = true;
            for p in self.headers.keys().copied().collect::<Vec<_>>() {
                self.create(p)?;
            }
        }
        if running {
            for p in std::mem::take(&mut self.confirmed_headers) {
                self.create(p)?;
            }
        }
        if running || self.closed_business {
            self.drive_dirty()?;
        }
        // Send the initial queue snapshot with StartPump, and settle outstanding
        // deliveries before stopping the pump.
        if running && let Some(body) = self.execution.split_pump_lifecycle(true) {
            self.emit(EffectClass::Settlement, body)?;
        }
        while let Some(body) = self.execution.take_split_notice() {
            self.emit(EffectClass::Settlement, body)?;
        }
        if !running && let Some(body) = self.execution.split_pump_lifecycle(false) {
            self.emit(EffectClass::Cleanup, body)?;
        }
        while self.execution.has_dynamic_feedback_work(running) {
            let (id, token) = self.issue()?;
            if let Some(effect) = self.execution.advance_dynamic_feedback(running, id, token) {
                self.effects.push(effect);
            } else {
                break;
            }
        }
        self.drive_observation()?;
        self.drive_diagnostics()?;
        self.drive_convergence()?;
        Ok(())
    }
}
