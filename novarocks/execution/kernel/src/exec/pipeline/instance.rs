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

//! One installed operator and its last explicit scheduling facts. Preparation,
//! factory, profiles, accepted input and work cursors belong to the receiver.

use super::{
    driver_failure::{DriverFailure, ExitHook},
    driver_step::DriverStep,
    input::RawInput,
    operator::{ExitObservation, Operator},
    operator_exit::{ExitAction, OperatorExitScope, OwnedOperator},
    shape::{SourceDrain, StepOperator},
    step::{
        AdmissionNext, InputResult, NextStep, RootPending, RootStep, StepResult, UpstreamPull,
        WaitFact,
    },
};
use crate::runtime::task::{
    ExecutionFailure, ExecutionResult, PipelineOperation, io::RootInputPermit,
};
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
};

pub(super) enum EdgePull {
    Complete(StepResult),
    Pending(RootPending),
    PublicationRefused {
        step: StepResult,
        failure: ExecutionFailure,
    },
}

pub(super) enum BufferedInputAdmission<'a> {
    Ready,
    Wait(&'a WaitFact),
    Busy,
}

pub(crate) struct OperatorInstance {
    pub(super) memory: Option<Arc<crate::runtime::query_memory::OperatorMemoryContext>>,
    pub(super) measurement: Option<Arc<crate::runtime::task_measurements::OperatorMeasurement>>,
    ordinal: usize,
    inner: OwnedOperator,
    next: NextStep,
    admission_next: Option<AdmissionNext>,
    finishing: bool,
    exit_started: bool,
    close_started: bool,
    observed_owner_exited: bool,
    exit_scope: OperatorExitScope,
    runtime_error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
}
impl OperatorInstance {
    pub(crate) fn new(
        ordinal: usize,
        inner: Box<dyn Operator>,
        runtime_error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    ) -> Self {
        let next = inner.initial_step();
        let mut inner = OwnedOperator::new(inner);
        inner.install_control();
        Self {
            memory: None,
            measurement: None,
            ordinal,
            inner,
            next,
            admission_next: None,
            finishing: false,
            exit_started: false,
            close_started: false,
            observed_owner_exited: false,
            exit_scope: OperatorExitScope::new(),
            runtime_error,
        }
    }
    pub(crate) fn name(&self) -> &str {
        self.inner.name()
    }

    pub(crate) fn poll_control(
        &mut self,
        ctx: &mut DriverStep<'_>,
    ) -> ExecutionResult<super::shape::ControlStep> {
        if !self.inner.is_live() {
            return Ok(super::shape::ControlStep::Active);
        }
        let mut ctx = ctx.operator_step(self.ordinal, PipelineOperation::Control);
        let control = self
            .inner
            .poll_control(&mut ctx)
            .map_err(|failure| ctx.locate(failure))
            .inspect_err(|failure| ctx.report_failure(failure.clone()))?;
        // An exiting owner can still report a failure, but stale readiness
        // cannot restore the data responsibility already retired by demand.
        if self.exit_started {
            return Ok(super::shape::ControlStep::Active);
        }
        match control {
            super::shape::ControlStep::Active | super::shape::ControlStep::PagePending => {}
            super::shape::ControlStep::Runnable => {
                // Control may have withdrawn the destination that supplied
                // the old wait. Recheck after advancing the receiver.
                self.admission_next = None;
                self.next = NextStep::Runnable;
            }
            super::shape::ControlStep::Withdrawn => {
                self.admission_next = None;
                self.next = NextStep::Finished;
            }
        }
        Ok(control)
    }
    pub(crate) fn begin_exit(&mut self) -> ExecutionResult<()> {
        self.exit_started = true;
        if !self.inner.is_live() {
            return Ok(());
        }
        self.exit_scope
            .run(
                ExitAction::Begin,
                &self.runtime_error,
                || DriverFailure::ExitHookPanicked(ExitHook::BeginExit).into(),
                || self.inner.begin_exit(),
            )
            .into_cleanup_result()
    }
    /// Data retirement cannot discharge the same operator's physical scope.
    pub(crate) fn retire_data(&mut self) -> ExecutionResult<()> {
        self.next = NextStep::Finished;
        self.admission_next = None;
        self.finishing = true;
        self.begin_exit()
    }
    pub(crate) fn visit_exits(&mut self, visit: &mut dyn FnMut(ExitObservation)) {
        let mut returned = false;
        let mut owner_pending = false;
        let observations = self.exit_scope.observe(
            &self.runtime_error,
            || DriverFailure::ExitHookPanicked(ExitHook::Observe).into(),
            |collect| {
                if self.inner.is_live() {
                    self.inner.visit_exits(&mut |observation| {
                        owner_pending |=
                            !matches!(&observation.progress, super::operator::ExitProgress::Exited);
                        collect(observation);
                    });
                } else {
                    collect(ExitObservation::exited());
                }
                returned = true;
            },
        );
        // An unknown independent cleanup phase cannot cancel an actual join
        // proof. Conversely, an observer unwind supplies no safe close proof.
        self.observed_owner_exited = returned && !owner_pending;
        for observation in observations {
            visit(observation);
        }
    }
    /// Close and its asynchronous work must already have actually returned.
    /// Final Box/foreign capture Drop is itself part of the physical proof.
    pub(crate) fn dispose_after_observed_exit(&mut self) {
        if !self.close_started || !self.observed_owner_exited || self.exit_scope.is_unresolved() {
            return;
        }
        let result = self
            .exit_scope
            .run(
                ExitAction::Dispose,
                &self.runtime_error,
                || DriverFailure::ExitHookPanicked(ExitHook::Dispose).into(),
                || {
                    self.inner.dispose();
                    Ok(())
                },
            )
            .into_cleanup_result();
        if let Err(cause) = result {
            self.runtime_error.report_cleanup(&cause);
        }
    }
    pub(crate) fn close_was_started(&self) -> bool {
        self.close_started
    }
    pub(crate) fn exit_has_started(&self) -> bool {
        self.exit_started
    }
    pub(crate) fn on_downstream_backpressure(&mut self, paused: bool) {
        if self.inner.is_live() {
            self.inner.on_downstream_backpressure(paused);
        }
    }
    pub(crate) fn owner_exit_observed(&self) -> bool {
        self.observed_owner_exited
    }
    pub(crate) fn close(&mut self) -> ExecutionResult<()> {
        self.close_started = true;
        if !self.inner.is_live() {
            return Ok(());
        }
        self.exit_scope
            .run(
                ExitAction::Close,
                &self.runtime_error,
                || DriverFailure::ExitHookPanicked(ExitHook::Close).into(),
                || self.inner.close(),
            )
            .into_cleanup_result()
    }
    pub(crate) fn cancel(&mut self) {
        if !self.inner.is_live() {
            return;
        }
        let result = self
            .exit_scope
            .run(
                ExitAction::Cancel,
                &self.runtime_error,
                || DriverFailure::ExitHookPanicked(ExitHook::Cancel).into(),
                || {
                    self.inner.cancel();
                    Ok(())
                },
            )
            .into_cleanup_result();
        if let Err(failure) = result {
            self.runtime_error.report_cleanup(&failure);
        }
    }
    pub(crate) fn on_driver_failure(&mut self) {
        if !self.inner.is_live() {
            return;
        }
        let result = self
            .exit_scope
            .run(
                ExitAction::FailureStop,
                &self.runtime_error,
                || DriverFailure::ExitHookPanicked(ExitHook::FailureStop).into(),
                || {
                    self.inner.on_driver_failure();
                    Ok(())
                },
            )
            .into_cleanup_result();
        if let Err(failure) = result {
            self.runtime_error.report_cleanup(&failure);
        }
    }
    pub(crate) fn is_finished(&self) -> bool {
        matches!(self.next, NextStep::Finished)
    }
    pub(crate) fn source_drain(&mut self) -> ExecutionResult<Option<SourceDrain>> {
        if self.exit_started {
            return Ok(None);
        }
        let drain = self
            .inner
            .source_drain()
            .map_err(|cause| cause.at_operator(self.ordinal, PipelineOperation::Pull))?;
        if matches!(drain, Some(SourceDrain::Finished)) {
            self.next = NextStep::Finished;
        }
        Ok(drain)
    }

    pub(crate) fn need_input(&self) -> bool {
        !self.finishing && matches!(self.next, NextStep::NeedInput)
    }
    /// Sample readiness once. A notification after this decision must invalidate
    /// the captured wait, not erase the reason the input could not be offered.
    pub(super) fn buffered_input_admission(&self) -> BufferedInputAdmission<'_> {
        if let Some(wait) = self.waiting_admission() {
            BufferedInputAdmission::Wait(wait)
        } else if self.need_input()
            && !matches!(self.admission_next, Some(AdmissionNext::ResumeExisting))
        {
            BufferedInputAdmission::Ready
        } else {
            BufferedInputAdmission::Busy
        }
    }

    pub(super) fn can_offer_buffered_input(&self) -> bool {
        matches!(
            self.buffered_input_admission(),
            BufferedInputAdmission::Ready
        )
    }

    pub(super) fn blocks_intake(&self) -> bool {
        self.waiting_admission().is_some()
            || matches!(&self.next, NextStep::Wait(wait) if !wait.is_ready())
    }

    pub(crate) fn waiting_admission(&self) -> Option<&WaitFact> {
        match self.admission_next.as_ref() {
            Some(AdmissionNext::Wait(wait)) if !wait.is_ready() => Some(wait),
            _ => None,
        }
    }

    pub(crate) fn reserve_upstream(
        &mut self,
        ctx: &mut DriverStep<'_>,
    ) -> ExecutionResult<UpstreamPull> {
        if !self.need_input() {
            return Ok(UpstreamPull::Busy);
        }
        if let Some(wait) = self.waiting_admission() {
            return Ok(UpstreamPull::Wait(wait.clone()));
        }
        let mut ctx = ctx.operator_step(self.ordinal, PipelineOperation::Admission);
        let result = self.inner.reserve_upstream(&mut ctx)?;
        self.admission_next = match &result {
            UpstreamPull::Wait(wait) => Some(AdmissionNext::Wait(wait.clone())),
            UpstreamPull::Busy => {
                // The original receiver has work to advance before another
                // producer can reserve capacity. Resume that work first.
                self.next = NextStep::Runnable;
                Some(AdmissionNext::ResumeExisting)
            }
            UpstreamPull::Uncovered | UpstreamPull::Root(_) => None,
        };
        Ok(result)
    }
    pub(crate) fn work_next(&self) -> Option<&NextStep> {
        Some(&self.next)
    }
    pub(crate) fn admission_next(&self) -> Option<&AdmissionNext> {
        self.admission_next.as_ref()
    }
    pub(crate) fn has_continuation(&self) -> bool {
        match &self.next {
            NextStep::Runnable => true,
            NextStep::Wait(wait) => wait.is_ready(),
            _ => false,
        }
    }
    pub(crate) fn release_root_workspace(&mut self) {
        if self.inner.is_live() {
            self.inner.release_root_workspace();
        }
    }
    pub(super) fn drive_edge(
        &mut self,
        ctx: &mut DriverStep<'_>,
        input: Option<&RootInputPermit>,
    ) -> ExecutionResult<EdgePull> {
        let mut ctx = ctx.operator_step(self.ordinal, PipelineOperation::Pull);
        ctx.checkpoint()?;
        if input.is_some()
            && let NextStep::Wait(wait) = &self.next
            && !wait.is_ready()
        {
            return Ok(EdgePull::Pending(RootPending::Wait(wait.clone())));
        }
        if self.waiting_admission().is_none() {
            self.admission_next = None;
        }
        let result = match input {
            Some(input) => self.inner.drive_with_root_input(&mut ctx, input),
            None => self.inner.drive(&mut ctx).map(RootStep::Complete),
        }
        .inspect_err(|error| ctx.report_failure(error.clone()))?;
        let exchange_candidate =
            matches!(&result, RootStep::Complete(step) if step.exchange_handoff.is_some());
        let publication = if exchange_candidate {
            ctx.checkpoint().and_then(|()| ctx.check_publication())
        } else {
            ctx.check_publication()
        };
        if let Err(failure) = publication {
            if exchange_candidate && let RootStep::Complete(step) = result {
                // The driver installs custody before reporting the failure.
                return Ok(EdgePull::PublicationRefused { step, failure });
            }
            ctx.report_failure(failure.clone());
            return Err(failure);
        }
        Ok(match result {
            RootStep::Complete(step) => {
                self.next = step.next.clone();
                EdgePull::Complete(step)
            }
            RootStep::Pending(pending) => {
                self.next = pending.next();
                EdgePull::Pending(pending)
            }
        })
    }
}
impl Deref for OperatorInstance {
    type Target = dyn Operator;
    fn deref(&self) -> &Self::Target {
        self.inner.as_ref()
    }
}
impl DerefMut for OperatorInstance {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.inner.as_mut()
    }
}
impl StepOperator for OperatorInstance {
    #[cfg(novarocks_dev_controls)]
    fn is_mark_join_probe(&self) -> bool {
        self.inner.is_live() && self.inner.is_mark_join_probe()
    }

    fn control_observable(&self) -> Option<Arc<super::schedule::observer::Observable>> {
        self.inner.control_observable()
    }
    fn initial_step(&self) -> NextStep {
        self.next.clone()
    }
    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        let mut ctx = ctx.operator_step(self.ordinal, PipelineOperation::Admission);
        let result = match self.inner.try_push(&mut ctx, input) {
            InputResult::Accepted(Ok(step)) => {
                InputResult::Accepted(ctx.check_publication().map(|()| step))
            }
            InputResult::Deferred { input, next } => match ctx.check_publication() {
                Ok(()) => InputResult::Deferred { input, next },
                Err(failure) => InputResult::Rejected { input, failure },
            },
            other => other,
        };
        match &result {
            InputResult::Accepted(Ok(step)) => {
                self.next = step.next.clone();
                self.admission_next = None;
            }
            InputResult::Deferred { next, .. } => {
                if matches!(next, AdmissionNext::ResumeExisting)
                    && matches!(self.next, NextStep::NeedInput)
                {
                    // The receiver just reported data already in its custody.
                    // Drive that continuation before retrying the same raw edge.
                    self.next = NextStep::Runnable;
                }
                self.admission_next = Some(next.clone());
            }
            _ => {}
        }
        result
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        match self.drive_edge(ctx, None)? {
            EdgePull::Complete(step) => Ok(step),
            EdgePull::PublicationRefused { failure, .. } => {
                ctx.report_failure(failure.clone());
                Err(failure)
            }
            EdgePull::Pending(_) => unreachable!("ordinary pull cannot retain Root input"),
        }
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        if self.finishing {
            return Ok(());
        }
        let mut ctx = ctx.operator_step(self.ordinal, PipelineOperation::Finishing);
        ctx.checkpoint()?;
        self.inner.finish(&mut ctx)?;
        ctx.check_publication()?;
        self.finishing = true;
        self.admission_next = None;
        if matches!(self.next, NextStep::NeedInput) {
            self.next = NextStep::Runnable;
        }
        Ok(())
    }
}
