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
    driver_step::DriverStep,
    input::RawInput,
    operator::{ExitReason, Operator},
    operator_exit::OperatorOwner,
    shape::{SourceDrain, StepOperator},
    step::{AdmissionNext, InputResult, NextStep, StepResult, UpstreamPull, WaitFact},
};
use crate::runtime::task::{ExecutionResult, PipelineOperation};
use std::{
    ops::{Deref, DerefMut},
    sync::Arc,
    task::{Context, Poll},
};

pub(super) enum BufferedInputAdmission<'a> {
    Ready,
    Wait(&'a WaitFact),
    Busy,
}

pub(crate) struct OperatorInstance {
    pub(super) memory: Option<Arc<crate::runtime::query_memory::OperatorMemoryContext>>,
    pub(super) measurement: Option<Arc<crate::runtime::task_measurements::OperatorMeasurement>>,
    ordinal: usize,
    inner: OperatorOwner,
    next: NextStep,
    admission_next: Option<AdmissionNext>,
    finishing: bool,
    /// Its demand ended before its own work completed.
    withdrawn: bool,
    runtime_error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
}
impl OperatorInstance {
    pub(crate) fn new(
        ordinal: usize,
        inner: Box<dyn Operator>,
        runtime_error: Arc<crate::runtime::runtime_state::RuntimeErrorState>,
    ) -> Self {
        let next = inner.initial_step();
        let mut inner = OperatorOwner::new(inner);
        inner.install_control();
        Self {
            memory: None,
            measurement: None,
            ordinal,
            inner,
            next,
            admission_next: None,
            finishing: false,
            withdrawn: false,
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
        if self.inner.exit_started() {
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
                self.withdrawn = true;
                self.next = NextStep::Finished;
            }
        }
        Ok(control)
    }
    pub(crate) fn begin_exit(&mut self, reason: ExitReason) {
        self.inner.begin_exit(reason, &self.runtime_error);
    }
    pub(crate) fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_exit(cx, &self.runtime_error)
    }
    /// The operator leaves while the rest of the driver continues. It either
    /// completed its own work, or the downstream needs no more of its data.
    pub(crate) fn end_demand(&mut self) {
        let reason = if self.is_finished() && !self.withdrawn {
            ExitReason::Finished
        } else {
            ExitReason::DemandEnded
        };
        self.next = NextStep::Finished;
        self.admission_next = None;
        self.finishing = true;
        self.begin_exit(reason);
    }
    pub(crate) fn is_live(&self) -> bool {
        self.inner.is_live()
    }
    pub(crate) fn on_downstream_backpressure(&mut self, paused: bool) {
        if self.inner.is_live() {
            self.inner.on_downstream_backpressure(paused);
        }
    }
    pub(crate) fn is_finished(&self) -> bool {
        matches!(self.next, NextStep::Finished)
    }
    pub(crate) fn source_drain(&mut self) -> ExecutionResult<Option<SourceDrain>> {
        if self.inner.exit_started() {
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
    /// A refused publication drops the unpublished prefix with the step. The
    /// receiver keeps those units until the attempt ends.
    pub(super) fn drive_edge(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let mut ctx = ctx.operator_step(self.ordinal, PipelineOperation::Pull);
        ctx.checkpoint()?;
        if self.waiting_admission().is_none() {
            self.admission_next = None;
        }
        let step = self
            .inner
            .drive(&mut ctx)
            .and_then(|step| {
                if step.exchange_handoff.is_some() {
                    ctx.checkpoint()?;
                }
                ctx.check_publication()?;
                Ok(step)
            })
            .inspect_err(|error| ctx.report_failure(error.clone()))?;
        self.next = step.next.clone();
        Ok(step)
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
        self.drive_edge(ctx)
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
