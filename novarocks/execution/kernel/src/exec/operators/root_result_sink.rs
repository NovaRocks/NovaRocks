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

//! The last upstream pull owns its complete input overlap before allocation.
//! Drivers transfer an opaque grant and Chunk; a host's finite producer owns
//! carrier validation/hydration/rendering. No driver does those operations.

use crate::exec::pipeline::operator::{ExitReason, OperatorLifecycle};
use crate::runtime::task::ExecutionResult;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::RawInput,
    operator::Operator,
    operator_exit::isolate,
    shape::{
        ControlStep, ReceiverPreparation, ReceiverSlot, RootInputPreparation, RootInputTarget,
        StepOperator,
    },
    step::{AdmissionNext, InputResult, NextStep, StepResult, UpstreamPull, WaitFact, WaitReason},
};
use crate::runtime::observable::Observable;
use crate::runtime::runtime_state::RuntimeState;
use crate::runtime::task::io::{
    ResultAbort, RootInputAdmission, RootProducerState, RootResultInput, RootResultSession,
};

const NAME: &str = "BOUNDED_ROOT_RESULT_SINK";

pub struct RootResultSinkOperatorFactory {
    session: Arc<dyn RootResultSession>,
    bound: AtomicBool,
    created: AtomicBool,
}
impl RootResultSinkOperatorFactory {
    pub(crate) fn try_new_boxed(
        session: Arc<dyn RootResultSession>,
        dop: i32,
    ) -> Result<Box<Self>, RootReceiverFailure> {
        let origin = session.root_memory().cloned();
        let create = move || Self::try_new(session, dop).map(Box::new);
        match origin {
            Some(origin) => origin.run(create).map_err(RootReceiverFailure::Coverage)?,
            None => create(),
        }
    }

    pub fn try_new(
        session: Arc<dyn RootResultSession>,
        dop: i32,
    ) -> Result<Self, RootReceiverFailure> {
        if dop != 1 {
            return Err(RootReceiverFailure::InvalidDop);
        }
        Ok(Self {
            session,
            bound: AtomicBool::new(false),
            created: AtomicBool::new(false),
        })
    }
}
impl OperatorFactory for RootResultSinkOperatorFactory {
    fn name(&self) -> &str {
        NAME
    }
    fn is_sink(&self) -> bool {
        true
    }
    fn bind_pipeline_dop(&self, dop: i32) -> ExecutionResult<()> {
        if dop != 1 {
            return Err(RootReceiverFailure::InvalidDop.into());
        }
        self.bound.store(true, Ordering::Release);
        Ok(())
    }
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let valid = self.bound.load(Ordering::Acquire)
            && dop == 1
            && driver_id == 0
            && !self.created.swap(true, Ordering::AcqRel);
        let create = |failure| {
            Box::new(RootResultSinkOperator {
                session: Arc::clone(&self.session),
                receiver: ReceiverSlot::new(RootInputPreparation),
                pending_input: None,
                runtime_error: None,
                next: NextStep::NeedInput,
                activated: false,
                finishing: false,
                finish_sent: false,
                cancelled: false,
                failure,
                valid_dop: valid,
            }) as Box<dyn Operator>
        };
        match self.session.root_memory() {
            // OperatorFactory is infallible. A failed binding creates only a
            // stopped sink that returns the original failure during prepare.
            Some(scope) => scope
                .run(|| create(None))
                .unwrap_or_else(|cause| create(Some(RootReceiverFailure::Coverage(cause).into()))),
            None => create(None),
        }
    }
}

struct RootResultSinkOperator {
    receiver: ReceiverSlot<RootInputPreparation>,
    pending_input: Option<RootResultInput>,
    runtime_error: Option<Arc<crate::runtime::runtime_state::RuntimeErrorState>>,
    session: Arc<dyn RootResultSession>,
    next: NextStep,
    failure: Option<crate::runtime::task::ExecutionFailure>,
    activated: bool,
    finishing: bool,
    finish_sent: bool,
    cancelled: bool,
    valid_dop: bool,
}
enum RootObservation {
    Ready(RootProducerState),
    AwaitOwner(WaitFact),
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum RootReceiverFailure {
    Coverage(novarocks_memory::lane::CoverageError),
    InvalidDop,
    NotActivated,
    InputAfterFinish,
    InputChunkDropPanicked,
    InputPermitDropPanicked,
    InputSubmissionContract,
}
impl std::fmt::Display for RootReceiverFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Coverage(cause) => {
                return novarocks_memory_failure::CoverageFailure(*cause).fmt(f);
            }
            Self::InvalidDop => "the compiled root sink requires a single driver",
            Self::NotActivated => "bounded root work started before activation",
            Self::InputAfterFinish => "bounded root input reached a closed receiver",
            Self::InputChunkDropPanicked => "root input chunk destruction panicked",
            Self::InputPermitDropPanicked => "root input permit destruction did not complete",
            Self::InputSubmissionContract => {
                "root input submission returned success without accepting its original slot"
            }
        })
    }
}
impl std::error::Error for RootReceiverFailure {}
impl novarocks_failure_types::FailureProjection for RootReceiverFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let code = match self {
            Self::Coverage(cause) => {
                return novarocks_memory_failure::CoverageFailure(*cause).failure_fact();
            }
            Self::InvalidDop => ExecutionReason::RootInvalidDop,
            Self::NotActivated => ExecutionReason::RootNotActivated,
            Self::InputAfterFinish => ExecutionReason::RootInputAfterFinish,
            Self::InputChunkDropPanicked => ExecutionReason::RootInputChunkDropPanicked,
            Self::InputPermitDropPanicked => ExecutionReason::RootInputPermitDropPanicked,
            Self::InputSubmissionContract => ExecutionReason::RootInputSubmissionContract,
        };
        let class = if matches!(
            self,
            Self::InputChunkDropPanicked | Self::InputPermitDropPanicked
        ) {
            FailureClass::Unexpected
        } else {
            FailureClass::Invariant
        };
        FailureFact::new(class, code.reason())
    }
}
impl From<RootReceiverFailure> for crate::runtime::task::ExecutionFailure {
    fn from(cause: RootReceiverFailure) -> Self {
        Self::from_domain(cause)
    }
}
impl RootResultSinkOperator {
    fn retain_prepared_input(&mut self, input: crate::exec::pipeline::input::PreparedInput) {
        let (chunk, permit) = input.into_parts();
        self.pending_input = Some(RootResultInput::new(
            chunk,
            permit.expect("accepted Root input retains its original permit"),
        ));
    }
    /// Destroy undelivered data before its position returns.
    fn release_input(&mut self) -> ExecutionResult<()> {
        let accepted = self.receiver.take_original_for_exit();
        let mut result = Ok(());
        for input in [accepted, self.pending_input.take()].into_iter().flatten() {
            let (chunk, permit) = input.into_cleanup_parts();
            if isolate(|| drop(chunk)).is_none() {
                result = Err(RootReceiverFailure::InputChunkDropPanicked.into());
            }
            if isolate(|| drop(permit)).is_none() && result.is_ok() {
                result = Err(RootReceiverFailure::InputPermitDropPanicked.into());
            }
        }
        result
    }
    fn stop_producer(&mut self) {
        if !std::mem::replace(&mut self.cancelled, true) {
            self.next = NextStep::Finished;
            self.session.abort(if self.activated {
                ResultAbort::Cancelled("root driver stopped".to_string())
            } else {
                ResultAbort::NeverStarted
            });
        }
    }
    fn observe_producer(
        &self,
        control: &crate::runtime::runtime_state::RuntimeErrorState,
        operation_stopped: bool,
    ) -> ExecutionResult<RootObservation> {
        if !self.valid_dop {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                RootReceiverFailure::InvalidDop,
            ));
        }
        // Sample before observing the producer. Publication may notify between
        // this read and the returned WaitFact; the driver's recheck covers it.
        let observable = control.stop_observable();
        let observed_generation = observable.generation();
        let producer = self.session.producer_state();
        if let Some(error) = control.error() {
            return Err(error);
        }
        if operation_stopped
            || matches!(
                producer,
                RootProducerState::Failed(_) | RootProducerState::AwaitTerminalControl
            )
        {
            // Metadata never supplies an originating error. A concrete stop
            // returned by a raced host call follows this same owner boundary.
            Ok(RootObservation::AwaitOwner(WaitFact {
                reason: WaitReason::Dependency,
                observable,
                observed_generation,
                deadline: None,
            }))
        } else {
            Ok(RootObservation::Ready(producer))
        }
    }
    fn park_owner(&mut self, wait: WaitFact) -> StepResult {
        self.next = NextStep::Wait(wait);
        StepResult::new(None, self.next.clone(), 0)
    }
    fn host_failure(
        &mut self,
        ctx: &DriverStep<'_>,
        error: crate::runtime::task::ExecutionFailure,
    ) -> ExecutionResult<StepResult> {
        use novarocks_failure_types::{FailureEvidence, FailureProjection};
        if error.failure_fact().evidence() != FailureEvidence::StopObservation {
            return Err(self.fail(ctx, error));
        }
        match self.observe_producer(ctx.failure_port(), true)? {
            RootObservation::AwaitOwner(wait) => Ok(self.park_owner(wait)),
            RootObservation::Ready(_) => unreachable!("a concrete stop cannot reopen data work"),
        }
    }
    fn fail(
        &mut self,
        ctx: &DriverStep<'_>,
        error: crate::runtime::task::ExecutionFailure,
    ) -> crate::runtime::task::ExecutionFailure {
        ctx.report_failure(error.clone());
        self.failure.get_or_insert(error).clone()
    }
    fn finish_step(&mut self, ctx: &DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let RootObservation::AwaitOwner(wait) =
            self.observe_producer(ctx.failure_port(), false)?
        {
            return Ok(self.park_owner(wait));
        }
        let observable = self.session.writable_observable();
        let observed_generation = observable.generation();
        if !self.finish_sent {
            if let Err(error) = self.session.finish_input() {
                return self.host_failure(ctx, error.into());
            }
            self.finish_sent = true;
        }
        self.next = match self.observe_producer(ctx.failure_port(), false)? {
            RootObservation::AwaitOwner(wait) => NextStep::Wait(wait),
            RootObservation::Ready(RootProducerState::NodeExecutionHeld) => NextStep::Finished,
            RootObservation::Ready(_) => NextStep::Wait(WaitFact {
                reason: WaitReason::Finish,
                observable,
                observed_generation,
                deadline: None,
            }),
        };
        Ok(StepResult::new(None, self.next.clone(), 0))
    }
    fn submit_pending(&mut self, ctx: &DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let RootObservation::AwaitOwner(wait) =
            self.observe_producer(ctx.failure_port(), false)?
        {
            return Ok(self.park_owner(wait));
        }
        let rows = u64::try_from(self.pending_input.as_ref().unwrap().chunk().len())
            .expect("supported row count fits u64");
        if let Err(error) = self.session.submit_input(&mut self.pending_input) {
            return self.host_failure(ctx, error.into());
        }
        if self.pending_input.is_some() {
            return Err(self.fail(ctx, RootReceiverFailure::InputSubmissionContract.into()));
        }
        self.next = if self.finishing {
            NextStep::Runnable
        } else {
            NextStep::NeedInput
        };
        Ok(StepResult::new(None, self.next.clone(), rows))
    }
}
impl Drop for RootResultSinkOperator {
    fn drop(&mut self) {
        let _ = self.release_input();
        if !self.finishing && !self.cancelled {
            self.session.abort(ResultAbort::NeverStarted);
        }
    }
}
impl OperatorLifecycle for RootResultSinkOperator {
    fn name(&self) -> &str {
        NAME
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        match &self.failure {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    fn bind_runtime_state(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        self.runtime_error = Some(state.error_state());
        Ok(())
    }
    fn activate(&mut self, state: &RuntimeState) -> ExecutionResult<()> {
        // Direct local execution tests activate against their real local
        // RuntimeState; production binds the same Task owner during prepare.
        if self.runtime_error.is_none() {
            self.runtime_error = Some(state.error_state());
        }
        if self.activated {
            return Ok(());
        }
        if let RootObservation::AwaitOwner(wait) = self.observe_producer(
            self.runtime_error
                .as_ref()
                .expect("activation binds the actual runtime owner"),
            false,
        )? {
            self.next = NextStep::Wait(wait);
        }
        self.activated = true;
        Ok(())
    }

    fn begin_exit(&mut self, reason: ExitReason) -> ExecutionResult<()> {
        let released = self.release_input();
        if reason != ExitReason::Finished || !self.finishing {
            self.stop_producer();
        }
        released
    }
    fn poll_exit(&mut self, cx: &mut Context<'_>) -> Poll<ExecutionResult<()>> {
        if self
            .runtime_error
            .as_ref()
            .is_some_and(|control| control.error().is_some())
        {
            self.stop_producer();
        }
        // The producer pool reports its own faults. The Sink waits for the end.
        self.session.poll_producer_exit(cx.waker()).map(Ok)
    }
}
impl StepOperator for RootResultSinkOperator {
    fn initial_step(&self) -> NextStep {
        self.next.clone()
    }
    fn control_observable(&self) -> Option<Arc<Observable>> {
        Some(self.session.writable_observable())
    }
    fn poll_control(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<ControlStep> {
        if self.cancelled {
            return Ok(ControlStep::Active);
        }
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if let RootObservation::AwaitOwner(wait) =
            self.observe_producer(ctx.failure_port(), false)?
        {
            self.next = NextStep::Wait(wait);
        }
        Ok(ControlStep::Active)
    }
    fn reserve_upstream(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<UpstreamPull> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if !self.activated {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                RootReceiverFailure::NotActivated,
            ));
        }
        if let RootObservation::AwaitOwner(wait) =
            self.observe_producer(ctx.failure_port(), false)?
        {
            self.next = NextStep::Wait(wait.clone());
            return Ok(UpstreamPull::Wait(wait));
        }
        if self.finishing
            || self.cancelled
            || self.receiver.is_occupied()
            || self.pending_input.is_some()
        {
            return Ok(UpstreamPull::Busy);
        }
        let observable = self.session.writable_observable();
        let observed_generation = observable.generation();
        match self.session.try_acquire_input() {
            Ok(RootInputAdmission::Granted(permit)) => Ok(UpstreamPull::Root(permit)),
            Ok(reason @ (RootInputAdmission::Blocked | RootInputAdmission::PoolBlocked)) => {
                Ok(UpstreamPull::Wait(WaitFact {
                    reason: if matches!(reason, RootInputAdmission::PoolBlocked) {
                        WaitReason::Memory
                    } else {
                        WaitReason::Output
                    },
                    observable,
                    observed_generation,
                    deadline: None,
                }))
            }
            Err(error) => match self.host_failure(ctx, error.into())? {
                StepResult {
                    next: NextStep::Wait(wait),
                    ..
                } => Ok(UpstreamPull::Wait(wait)),
                _ => unreachable!("a concrete stop waits for its original owner"),
            },
        }
    }
    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        if let Some(failure) = self.failure.clone().or_else(|| ctx.checkpoint().err()) {
            return InputResult::Rejected { input, failure };
        }
        if !self.activated {
            return InputResult::Rejected {
                input,
                failure: crate::runtime::task::ExecutionFailure::from_domain(
                    RootReceiverFailure::NotActivated,
                ),
            };
        }
        match self.observe_producer(ctx.failure_port(), false) {
            Err(failure) => return InputResult::Rejected { input, failure },
            Ok(RootObservation::AwaitOwner(wait)) => {
                self.next = NextStep::Wait(wait.clone());
                return InputResult::Deferred {
                    input,
                    next: AdmissionNext::Wait(wait),
                };
            }
            Ok(RootObservation::Ready(_)) => {}
        }
        if self.finishing || self.cancelled || matches!(self.next, NextStep::Finished) {
            return InputResult::Rejected {
                input,
                failure: crate::runtime::task::ExecutionFailure::from_domain(
                    RootReceiverFailure::InputAfterFinish,
                ),
            };
        }
        if self.pending_input.is_some() {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::ResumeExisting,
            };
        }
        let target = RootInputTarget {
            task: self.session.spec().task,
        };
        let result = self.receiver.try_accept(ctx, input, &target);
        if matches!(result, InputResult::Accepted(_)) {
            self.next = NextStep::Runnable;
        }
        result
    }
    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        if !self.activated {
            return Err(crate::runtime::task::ExecutionFailure::from_domain(
                RootReceiverFailure::NotActivated,
            ));
        }
        if let RootObservation::AwaitOwner(wait) =
            self.observe_producer(ctx.failure_port(), false)?
        {
            return Ok(self.park_owner(wait));
        }
        if matches!(&self.next, NextStep::Wait(wait) if !wait.is_ready()) {
            return Ok(StepResult::new(None, self.next.clone(), 0));
        }
        if self.pending_input.is_some() {
            return self.submit_pending(ctx);
        }
        let target = RootInputTarget {
            task: self.session.spec().task,
        };
        match self.receiver.prepare(ctx, &target) {
            Ok(ReceiverPreparation::Ready(input)) => {
                // Install original ownership before a stop check or any host
                // code. Rejection/panic leaves this same continuation intact.
                self.retain_prepared_input(input);
                self.submit_pending(ctx)
            }
            Ok(ReceiverPreparation::Pending(next)) => {
                self.next = next;
                Ok(StepResult::new(None, self.next.clone(), 0))
            }
            Ok(ReceiverPreparation::Empty) if self.finishing => self.finish_step(ctx),
            Ok(ReceiverPreparation::Empty) => Ok(StepResult::new(None, self.next.clone(), 0)),
            Err(error) => Err(self.fail(ctx, error)),
        }
    }
    fn finish(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        if let Some(error) = &self.failure {
            return Err(error.clone());
        }
        self.finishing = true;
        if let RootObservation::AwaitOwner(wait) =
            self.observe_producer(ctx.failure_port(), false)?
        {
            self.next = NextStep::Wait(wait);
            return Ok(());
        }
        if matches!(self.next, NextStep::NeedInput) {
            self.next = NextStep::Runnable;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
