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

//! A real source owns both input continuations. No side-polling in a unary
//! Transform can prevent the independent writer source from being pulled.
use super::*;
use crate::exec::operators::UnionAllSourceOperatorFactory;
use crate::exec::operators::logical_change_summary::{
    SourceBoundSummaryInput, SummaryCoverage, SummaryFailure, SummaryRead, summary_failure,
};
use crate::exec::operators::setop::union_all_shared::UnionAllSharedState;
use crate::exec::pipeline::operator::{ConstructionFailure, DriverBlockDeadline};
use crate::exec::pipeline::{
    input::{RawInput, derived_raw_input},
    shape::{ReceiverPreparation, ReceiverSlot, SourceDrain},
    step::InputResult,
};
use crate::runtime::observable::ObserverSubscription;
use novarocks_result_types::{PerKind, SummaryKind, SummaryValue};
use std::sync::Mutex;

pub(crate) struct LogicalTableFinishOperatorFactory {
    core: TableFinishOperatorFactory,
    writer: UnionAllSharedState,
    summaries: Mutex<Option<PerKind<SourceBoundSummaryInput>>>,
}
impl TableFinishOperatorFactory {
    pub(crate) fn with_logical_input(
        self,
        writer: UnionAllSharedState,
        summaries: PerKind<SourceBoundSummaryInput>,
    ) -> LogicalTableFinishOperatorFactory {
        LogicalTableFinishOperatorFactory {
            core: self,
            writer,
            summaries: Mutex::new(Some(summaries)),
        }
    }
}
impl OperatorFactory for LogicalTableFinishOperatorFactory {
    fn memory_role(&self) -> &'static str {
        self.core.memory_role()
    }
    fn name(&self) -> &str {
        &self.core.name
    }
    fn is_source(&self) -> bool {
        true
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let mut failure = None;
        let summaries = if dop == 1 && driver_id == 0 {
            self.summaries
                .lock()
                .expect("logical finish binding lock")
                .take()
        } else {
            None
        };
        if summaries.is_none() {
            failure = Some(finish_contract(
                FinishContractSite::Binding,
                "logical finish requires exactly one owner of both inputs",
            ));
        }
        let summaries =
            summaries
                .unwrap_or_else(PerKind::empty)
                .map(|_, input| FinishSummaryInput {
                    input,
                    wait: None,
                    end: false,
                    coverage: None,
                });
        let services = std::iter::once(FinishService::Writer)
            .chain(
                summaries
                    .iter()
                    .map(|(kind, _)| FinishService::Summary(kind)),
            )
            .chain(std::iter::once(FinishService::Core))
            .collect::<Vec<_>>();
        let remaining_summaries = services.len() - 2;
        let observable = Arc::new(Observable::new());
        let writer = UnionAllSourceOperatorFactory::new(self.writer.clone(), -1).create(1, 0);
        Box::new(Source::new(LogicalTableFinishOperator {
            core: self.core.create_kernel(1, 0),
            core_next: NextStep::Runnable,
            writer: ChildStep::new(writer, observable.clone()),
            writer_state: self.writer.clone(),
            writer_pending: None,
            writer_admission: None,
            writer_end: false,
            receiver: ReceiverSlot::new(HydrateInput::default()),
            summaries,
            remaining_summaries,
            observable,
            subscriptions: Vec::new(),
            services,
            cursor: 0,
            selected: None,
            sweep: None,
            waiting: None,
            construction: None,

            failure,
            #[cfg(novarocks_dev_controls)]
            diagnostics: None,
        }))
    }
}
struct FinishSummaryInput {
    input: SourceBoundSummaryInput,
    wait: Option<WaitFact>,
    end: bool,
    coverage: Option<SummaryCoverage>,
}
impl FinishSummaryInput {
    fn ready(&self) -> bool {
        !self.end && (self.wait.as_ref().is_none_or(WaitFact::is_ready) || self.input.ready())
    }
}
#[derive(Clone, Copy)]
enum FinishService {
    Writer,
    Summary(SummaryKind),
    Core,
}

struct FinishSweep {
    draining: bool,
    generation: u64,
    remaining: usize,
    earliest_deadline: Option<DriverBlockDeadline>,
    changed_by_control: bool,
}

fn earlier_deadline(
    first: Option<DriverBlockDeadline>,
    second: Option<DriverBlockDeadline>,
) -> Option<DriverBlockDeadline> {
    first
        .into_iter()
        .chain(second)
        .min_by_key(|deadline| deadline.at())
}

// Design: ADR-0222 (docs/adr/ADR-0222-typed-task-summaries-and-per-kind-completion.md)
struct LogicalTableFinishOperator {
    core: TableFinishOperator,
    core_next: NextStep,
    writer: ChildStep,
    writer_state: UnionAllSharedState,
    writer_pending: Option<RawInput>,
    writer_admission: Option<AdmissionNext>,
    writer_end: bool,
    receiver: ReceiverSlot<HydrateInput>,
    summaries: PerKind<FinishSummaryInput>,
    remaining_summaries: usize,
    observable: Arc<Observable>,
    subscriptions: Vec<ObserverSubscription>,
    services: Vec<FinishService>,
    cursor: usize,
    selected: Option<usize>,
    sweep: Option<FinishSweep>,
    waiting: Option<WaitFact>,
    construction: Option<Arc<dyn InputConstructionFactory>>,

    failure: Option<ExecutionFailure>,
    #[cfg(novarocks_dev_controls)]
    diagnostics: Option<crate::runtime::writer_diagnostics::WriterDiagnostics>,
}
fn runnable(next: &NextStep) -> bool {
    match next {
        NextStep::Runnable => true,
        NextStep::Wait(wait) => wait.is_ready(),
        _ => false,
    }
}
impl LogicalTableFinishOperator {
    #[cfg(novarocks_dev_controls)]
    fn emit_diagnostic(&self, event: &str, service: Option<usize>) {
        if let Some(scope) = &self.diagnostics {
            scope.emit(event, || format!(
                "service={service:?} cursor={} writer_end={} summary_end={} writer_pending={} receiver_occupied={} core_next={:?} summary_wait={:?}",
                self.cursor, self.writer_end, self.summaries.iter().all(|(_, input)| input.end), self.writer_pending.is_some(), self.receiver.is_occupied(), self.core_next, self.summaries.iter().map(|(kind, input)| (kind, &input.wait)).collect::<Vec<_>>()
            ));
        }
    }
    fn writer_ready(&self) -> bool {
        if self.writer_end {
            return false;
        }
        if self.writer.is_complete() && self.writer_pending.is_none() {
            return true;
        }
        !self.receiver.is_occupied()
            && matches!(self.core_next, NextStep::NeedInput)
            && self
                .writer_admission
                .as_ref()
                .is_none_or(|a| !matches!(a,AdmissionNext::Wait(w) if !w.is_ready()))
            && (self.writer_pending.is_some() || self.writer.runnable())
    }
    fn can_finalize(&self) -> bool {
        self.writer_end
            && self.remaining_summaries == 0
            && !self.receiver.is_occupied()
            && self.writer_pending.is_none()
            && matches!(self.core_next, NextStep::NeedInput)
    }
    fn core_ready(&self) -> bool {
        (self.receiver.is_occupied()
            && !matches!(&self.core_next, NextStep::Wait(wait) if !wait.is_ready()))
            || runnable(&self.core_next)
            || self.can_finalize()
    }
    fn poll_children(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        ctx.checkpoint()?;
        let writer_control = self.writer.poll_control(ctx)?;
        match writer_control {
            ControlStep::Withdrawn if !self.writer_state.normal_input_exhausted() => {
                return Err(summary_failure(SummaryFailure::WithdrawnWriter));
            }
            ControlStep::PagePending => return Ok(ControlStep::PagePending),
            _ => {}
        }
        let core_control = TransformKernel::poll_control(&mut self.core, ctx)?;
        match core_control {
            ControlStep::Runnable => {
                if matches!(self.core_next, NextStep::NeedInput)
                    && self
                        .selected
                        .is_some_and(|index| matches!(self.services[index], FinishService::Writer))
                {
                    // The core must be driven before taking another writer chunk.
                    self.selected = None;
                }
                self.core_next = NextStep::Runnable;
            }
            ControlStep::PagePending => return Ok(ControlStep::PagePending),
            _ => {}
        }
        let runnable = matches!(core_control, ControlStep::Runnable)
            || matches!(
                writer_control,
                ControlStep::Runnable | ControlStep::Withdrawn
            ) && self.writer_ready();
        if runnable {
            if let Some(sweep) = &mut self.sweep {
                sweep.changed_by_control = true;
            }
            return Ok(ControlStep::Runnable);
        }
        Ok(ControlStep::Active)
    }
    fn service_writer(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        if self.writer_pending.is_none() && !self.writer.is_complete() {
            self.writer_pending = self.writer.advance(ctx)?.map(derived_raw_input);
        }
        if let Some(input) = self.writer_pending.take() {
            match self.receiver.try_accept(ctx, input, &self.core) {
                InputResult::Accepted(result) => {
                    result?;
                    self.writer_admission = None;
                }
                InputResult::Deferred { input, next } => {
                    self.writer_pending = Some(input);
                    self.writer_admission = Some(next);
                }
                InputResult::Rejected { input, failure } => {
                    self.writer_pending = Some(input);
                    return Err(failure);
                }
            }
        }
        if self.writer.is_complete() && self.writer_pending.is_none() {
            if !self.writer_state.normal_input_exhausted() {
                return Err(summary_failure(SummaryFailure::WithdrawnWriter));
            }
            self.writer_end = true;
        }
        Ok(())
    }
    fn service_summary(
        &mut self,
        kind: SummaryKind,
        ctx: &mut DriverStep<'_>,
    ) -> ExecutionResult<()> {
        let input = self
            .summaries
            .get_mut(kind)
            .ok_or(ConstructionFailure::MissingOwner)?;
        match input.input.poll(ctx)? {
            SummaryRead::Summary(summary) => {
                input.wait = None;
                let coverage = input
                    .coverage
                    .as_mut()
                    .ok_or(ConstructionFailure::MissingOwner)?;
                input.input.accept_received(summary, coverage, ctx)?;
            }
            SummaryRead::Pending(wait) => input.wait = Some(wait),
            SummaryRead::End => {
                input.end = true;
                input.wait = None;
                self.remaining_summaries -= 1;
            }
        }
        Ok(())
    }
    fn service_core(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<Option<Chunk>> {
        let step = if self.receiver.is_occupied() {
            match self.receiver.prepare(ctx, &self.core)? {
                ReceiverPreparation::Ready(input) => {
                    TransformKernel::apply(&mut self.core, ctx, input)?
                }
                ReceiverPreparation::Pending(next) => {
                    self.core_next = next;
                    return Ok(None);
                }
                ReceiverPreparation::Empty => return Ok(None),
            }
        } else if self.can_finalize() {
            ctx.checkpoint()?;
            for (_, input) in self.summaries.iter() {
                match input
                    .coverage
                    .as_ref()
                    .ok_or(ConstructionFailure::MissingOwner)?
                    .finish()?
                {
                    SummaryValue::WriteCounts(counts) => self.core.logical_rows = Some(counts),
                    SummaryValue::DeleteVerification(counts) => {
                        self.core.delete_verification = Some(counts)
                    }
                }
            }
            TransformKernel::finish(&mut self.core, ctx)?
        } else {
            TransformKernel::drive(&mut self.core, ctx)?
        };
        self.core_next = step.next;
        Ok(step.output)
    }
    fn service_readiness(&self, service: FinishService) -> (bool, Option<DriverBlockDeadline>) {
        match service {
            FinishService::Writer => (
                self.writer_ready(),
                earlier_deadline(
                    self.writer.wait().and_then(|wait| wait.deadline),
                    match &self.writer_admission {
                        Some(AdmissionNext::Wait(wait)) => wait.deadline,
                        _ => None,
                    },
                ),
            ),
            FinishService::Summary(kind) => {
                let input = self.summaries.get(kind).expect("installed finish summary");
                (
                    input.ready(),
                    input.wait.as_ref().and_then(|wait| wait.deadline),
                )
            }
            FinishService::Core => (
                self.core_ready(),
                match &self.core_next {
                    NextStep::Wait(wait) => wait.deadline,
                    _ => None,
                },
            ),
        }
    }

    /// Only an already held writer input, receiver continuation, or the
    /// original input's End may cross a closed intake boundary. The core
    /// checks exact summary coverage on its usual finalization path.
    fn can_drain_service(&self, service: FinishService) -> ExecutionResult<bool> {
        Ok(match service {
            FinishService::Writer => {
                self.writer_pending.is_some()
                    || self.writer.is_complete()
                    || matches!(
                        self.writer_state.observe_input_drain(),
                        SourceDrain::Finished
                    )
            }
            FinishService::Summary(kind) => matches!(
                self.summaries
                    .get(kind)
                    .ok_or(ConstructionFailure::MissingOwner)?
                    .input
                    .source_drain()?,
                SourceDrain::Ready
            ),
            FinishService::Core => true,
        })
    }

    fn select_service(
        &mut self,
        ctx: &mut DriverStep<'_>,
        generation: u64,
    ) -> ExecutionResult<NextStep> {
        let limit = ctx.pages().rows();
        let draining = ctx.drains_source();
        let mut sweep = self
            .sweep
            .take()
            .filter(|sweep| sweep.draining == draining)
            .unwrap_or(FinishSweep {
                draining,
                generation,
                remaining: self.services.len(),
                earliest_deadline: None,
                changed_by_control: false,
            });
        while sweep.remaining != 0 {
            if ctx.step_work().take(limit, 1) == 0 {
                self.sweep = Some(sweep);
                return Ok(NextStep::Runnable);
            }
            ctx.checkpoint()?;
            let index = self.cursor;
            let (ready, deadline) = self.service_readiness(self.services[index]);
            self.cursor = (index + 1) % self.services.len();
            if ready && (!draining || self.can_drain_service(self.services[index])?) {
                self.selected = Some(index);
                return Ok(NextStep::Runnable);
            }
            sweep.remaining -= 1;
            sweep.earliest_deadline = earlier_deadline(sweep.earliest_deadline, deadline);
        }
        let wait = WaitFact {
            reason: WaitReason::Input,
            observable: self.observable.clone(),
            observed_generation: sweep.generation,
            deadline: sweep.earliest_deadline,
        };
        // Complete stale sweeps so a hot input cannot continually restart a
        // one-row page before the other services get checked.
        // While draining, the frontier owns the wait. Saving it as the
        // regular next action could hide already queued data on resumption.
        if draining || sweep.changed_by_control || wait.is_ready() {
            return Ok(NextStep::Runnable);
        }
        self.waiting = Some(wait.clone());
        Ok(NextStep::Wait(wait))
    }
}
impl SourceKernel for LogicalTableFinishOperator {
    fn source_drain(&mut self) -> ExecutionResult<SourceDrain> {
        let observed_generation = self.observable.generation();
        let mut deadline = None;
        for &service in &self.services {
            let (ready, until) = self.service_readiness(service);
            if ready && self.can_drain_service(service)? {
                // Before both input roles end, the core can only consume
                // retained work. Once both end it can emit Root records.
                return Ok(if self.writer_end && self.remaining_summaries == 0 {
                    SourceDrain::Ready
                } else {
                    SourceDrain::Settle
                });
            }
            deadline = earlier_deadline(deadline, until);
        }
        Ok(SourceDrain::Wait {
            fact: WaitFact {
                reason: WaitReason::Input,
                observable: self.observable.clone(),
                observed_generation,
                deadline,
            },
            retained_work: self.writer_pending.is_some()
                || self.receiver.is_occupied()
                || matches!(self.core_next, NextStep::Wait(_)),
        })
    }

    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.observable.clone())
    }
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        let control = self.poll_children(ctx)?;
        if matches!(control, ControlStep::Active)
            && self.waiting.as_ref().is_some_and(WaitFact::is_ready)
        {
            return Ok(ControlStep::Runnable);
        }
        Ok(control)
    }
    fn poll_output(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        ctx.checkpoint()?;
        self.waiting = None;
        let generation = self.observable.generation();
        if matches!(self.poll_children(ctx)?, ControlStep::PagePending) {
            return Ok(StepResult::new(None, NextStep::Runnable, 0));
        }
        // A normal visit may have been selected just before a page boundary.
        // Selection alone did not transfer custody of a DATA item.
        if ctx.drains_source()
            && let Some(index) = self.selected
            && !self.can_drain_service(self.services[index])?
        {
            self.selected = None;
        }
        if self.selected.is_none() {
            let next = self.select_service(ctx, generation)?;
            if self.selected.is_none() {
                return Ok(StepResult::new(None, next, 0));
            }
        }
        // A selected service keeps its visit across the page boundary. Its
        // child gets the remaining page and can advance even with a one-row page.
        let limit = ctx.pages().rows();
        if ctx.step_work().remaining(limit) == 0 {
            return Ok(StepResult::new(None, NextStep::Runnable, 0));
        }
        let service = self.selected.take().expect("selected finish service");
        #[cfg(novarocks_dev_controls)]
        self.emit_diagnostic("logical_finish_service_enter", Some(service));
        let output = match self.services[service] {
            FinishService::Writer => {
                self.service_writer(ctx)?;
                None
            }
            FinishService::Summary(kind) => {
                self.service_summary(kind, ctx)?;
                None
            }
            FinishService::Core => self.service_core(ctx)?,
        };
        #[cfg(novarocks_dev_controls)]
        self.emit_diagnostic("logical_finish_service_returned", Some(service));
        let next = if matches!(self.core_next, NextStep::Finished) {
            NextStep::Finished
        } else {
            NextStep::Runnable
        };
        Ok(StepResult::new(output, next, 0))
    }
}
impl OperatorLifecycle for LogicalTableFinishOperator {
    fn name(&self) -> &str {
        &self.core.name
    }
    fn creates_typed_storage(&self) -> bool {
        true
    }

    fn set_profiles(&mut self, profiles: OperatorProfiles) {
        self.core.set_profiles(profiles.clone());
        self.writer.set_profiles(OperatorProfiles::new(
            profiles.operator.child("WriterResultsInput"),
        ));
    }
    fn set_construction_factory(&mut self, factory: Arc<dyn InputConstructionFactory>) {
        self.receiver
            .preparation_mut()
            .install_factory(factory.clone());
        self.core.set_construction_factory(factory.clone());
        self.writer.set_construction_factory(factory.clone());
        self.construction = Some(factory);
    }
    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        #[cfg(novarocks_dev_controls)]
        {
            self.diagnostics =
                crate::runtime::writer_diagnostics::WriterDiagnostics::from_runtime(state);
            for (_, input) in self.summaries.iter_mut() {
                input.input.bind_diagnostics(self.diagnostics.clone());
            }
        }
        self.writer_state.bind_runtime(state)?;
        self.writer.bind_runtime_state(state)?;
        self.core.bind_runtime_state(state)
    }
    fn set_task_event_sink(&mut self, sink: Arc<dyn crate::runtime::task::io::TaskEventSink>) {
        self.writer.set_task_event_sink(sink.clone());
        self.core.set_task_event_sink(sink);
    }
    fn prepare(&mut self) -> ExecutionResult<()> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        for (_, input) in self.summaries.iter_mut() {
            input.input.prepare(
                self.construction
                    .as_deref()
                    .ok_or(ConstructionFailure::MissingOwner)?,
            )?;
            input.coverage = Some(SummaryCoverage::new(input.input.sources()?)?);
            let target = Arc::downgrade(&self.observable);
            self.subscriptions
                .push(input.input.observable().subscribe(Arc::new(move || {
                    if let Some(target) = target.upgrade() {
                        target.notify_observers();
                    }
                })));
        }
        let target = Arc::downgrade(&self.observable);
        self.subscriptions
            .push(self.core.source_observable.subscribe(Arc::new(move || {
                if let Some(target) = target.upgrade() {
                    target.notify_observers();
                }
            })));
        self.core.prepare()?;
        self.writer.prepare()
    }
    fn activate(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.core.activate(state)?;
        self.writer.activate(state)
    }
    fn cancel(&mut self) {
        self.writer.cancel();
        self.core.cancel();
        self.receiver.discard();
        self.writer_pending = None;
    }
    fn on_driver_failure(&mut self) {
        self.cancel();
    }
    fn begin_exit(&mut self) -> ExecutionResult<()> {
        let writer = self.writer.begin_exit();
        let core = self.core.begin_exit();
        self.receiver.discard();
        self.writer_pending = None;
        writer.and(core)
    }
    fn visit_exits(
        &mut self,
        visit: &mut dyn FnMut(crate::exec::pipeline::operator::ExitObservation),
    ) {
        self.writer.visit_exits(visit);
        self.core.visit_exits(visit);
    }
    fn close(&mut self) -> ExecutionResult<()> {
        let writer = self.writer.close();
        let core = self.core.close();
        writer.and(core)
    }
}
