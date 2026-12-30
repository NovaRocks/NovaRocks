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

//! The Root Sink encodes result rows on the driver that produced them. The
//! host's writer decides how rows become segments and when more fit.

use std::sync::Mutex;

use crate::exec::pipeline::operator::{ExitReason, OperatorLifecycle};
use crate::exec::pipeline::operator_factory::OperatorFactory;
use crate::exec::pipeline::{
    driver_step::DriverStep,
    input::RawInput,
    operator::Operator,
    operator_exit::isolate,
    shape::StepOperator,
    step::{AdmissionNext, InputResult, NextStep, StepResult, UpstreamPull, WaitFact, WaitReason},
};
use crate::runtime::runtime_state::{RuntimeErrorState, RuntimeState};
use crate::runtime::task::io::{RootInputGate, RootResultWriter, RootWriterStep};
use crate::runtime::task::{ExecutionFailure, ExecutionResult};

const NAME: &str = "BOUNDED_ROOT_RESULT_SINK";

/// Owns the Task's one writer until its one driver is created.
pub struct RootResultSinkOperatorFactory {
    writer: Mutex<Option<Box<dyn RootResultWriter>>>,
}
impl RootResultSinkOperatorFactory {
    pub fn try_new(writer: Box<dyn RootResultWriter>, dop: i32) -> ExecutionResult<Self> {
        single_driver(dop)?;
        Ok(Self {
            writer: Mutex::new(Some(writer)),
        })
    }
}

fn single_driver(dop: i32) -> ExecutionResult<()> {
    if dop == 1 {
        Ok(())
    } else {
        Err(RootReceiverFailure::InvalidDop.into())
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
        single_driver(dop)
    }
    /// Creation is infallible. A driver without the writer fails to prepare.
    fn create(&self, dop: i32, driver_id: i32) -> Box<dyn Operator> {
        let writer = (dop == 1 && driver_id == 0)
            .then(|| self.writer.lock().expect("root writer slot").take())
            .flatten();
        Box::new(RootResultSinkOperator {
            writer,
            holding: None,
            #[cfg(novarocks_dev_controls)]
            input_observation: None,
            finishing: false,
            complete: false,
            next: NextStep::NeedInput,
        })
    }
}

struct RootResultSinkOperator {
    writer: Option<Box<dyn RootResultWriter>>,
    /// Rows of the batch the writer is still encoding.
    holding: Option<u64>,
    #[cfg(novarocks_dev_controls)]
    input_observation:
        Option<std::sync::Arc<dyn crate::runtime::memory_test_control::RootInputObservation>>,
    finishing: bool,
    /// End is published.
    complete: bool,
    next: NextStep,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RootReceiverFailure {
    InvalidDop,
    InputChunkDropPanicked,
}
impl std::fmt::Display for RootReceiverFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::InvalidDop => "the compiled root sink requires a single driver",
            Self::InputChunkDropPanicked => "root input chunk destruction panicked",
        })
    }
}
impl std::error::Error for RootReceiverFailure {}
impl novarocks_failure_types::FailureProjection for RootReceiverFailure {
    fn failure_fact(&self) -> novarocks_failure_types::FailureFact {
        use crate::runtime::task::ExecutionReason;
        use novarocks_failure_types::{FailureClass, FailureFact};
        let (class, code) = match self {
            Self::InvalidDop => (FailureClass::Invariant, ExecutionReason::RootInvalidDop),
            Self::InputChunkDropPanicked => (
                FailureClass::Unexpected,
                ExecutionReason::RootInputChunkDropPanicked,
            ),
        };
        FailureFact::new(class, code.reason())
    }
}
impl From<RootReceiverFailure> for ExecutionFailure {
    fn from(cause: RootReceiverFailure) -> Self {
        Self::from_domain(cause)
    }
}

/// Reads closed under the sink. The Task's own stop explains why, so the
/// sink waits for it instead of reporting a second cause.
fn await_task_stop(control: &RuntimeErrorState) -> ExecutionResult<WaitFact> {
    // Sample before looking at the cause. A stop between the two is seen by
    // the driver's recheck of this wait.
    let observable = control.stop_observable();
    let observed_generation = observable.generation();
    match control.error() {
        Some(cause) => Err(cause),
        None => Ok(WaitFact {
            reason: WaitReason::Dependency,
            observable,
            observed_generation,
            deadline: None,
        }),
    }
}

/// A writer call that raced a stop reports only that it saw the stop.
fn unless_stopped<T>(result: ExecutionResult<T>, closed: T) -> ExecutionResult<T> {
    use novarocks_failure_types::{FailureEvidence, FailureProjection};
    match result {
        Err(cause) if cause.failure_fact().evidence() == FailureEvidence::StopObservation => {
            Ok(closed)
        }
        result => result,
    }
}

impl RootResultSinkOperator {
    fn writer(&mut self) -> ExecutionResult<&mut Box<dyn RootResultWriter>> {
        self.writer
            .as_mut()
            .ok_or_else(|| RootReceiverFailure::InvalidDop.into())
    }

    fn accept(&mut self, _ctx: &DriverStep<'_>, input: RawInput) -> ExecutionResult<()> {
        let input = input.into_chunk();
        #[cfg(novarocks_dev_controls)]
        if !input.is_empty()
            && let Some(observe) = _ctx.root_input_control()
        {
            // Share the original buffers only across the synchronous accept.
            // Only the selected observer can keep a post-stop alias.
            self.writer()?.accept(input.clone())?;
            if let Some(observation) = observe(&input)? {
                self.writer()?.observe_input(observation.clone());
                self.input_observation = Some(observation);
            }
            return Ok(());
        }
        self.writer()?.accept(input)
    }

    fn writable(&mut self, reason: WaitReason, generation: u64) -> ExecutionResult<WaitFact> {
        Ok(WaitFact {
            reason,
            observable: self.writer()?.writable(),
            observed_generation: generation,
            deadline: None,
        })
    }
}

impl OperatorLifecycle for RootResultSinkOperator {
    fn name(&self) -> &str {
        NAME
    }

    fn prepare(&mut self) -> ExecutionResult<()> {
        self.writer().map(|_| ())
    }

    fn activate(&mut self, _state: &RuntimeState) -> ExecutionResult<()> {
        self.writer()?.start();
        Ok(())
    }

    fn begin_exit(&mut self, _reason: ExitReason) -> ExecutionResult<()> {
        let Some(writer) = self.writer.as_mut().filter(|_| !self.complete) else {
            return Ok(());
        };
        isolate(|| writer.stop()).ok_or_else(|| RootReceiverFailure::InputChunkDropPanicked.into())
    }
}

impl StepOperator for RootResultSinkOperator {
    fn initial_step(&self) -> NextStep {
        self.next.clone()
    }

    fn reserve_upstream(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<UpstreamPull> {
        if self.holding.is_some() || self.finishing {
            return Ok(UpstreamPull::Busy);
        }
        let gate = self.writer()?.gate();
        Ok(match unless_stopped(gate, RootInputGate::Closed)? {
            RootInputGate::Open => UpstreamPull::Pull,
            RootInputGate::Full(seen) => {
                UpstreamPull::Wait(self.writable(WaitReason::Output, seen)?)
            }
            RootInputGate::Restricted(seen) => {
                UpstreamPull::Wait(self.writable(WaitReason::Memory, seen)?)
            }
            RootInputGate::Closed => UpstreamPull::Wait(await_task_stop(ctx.failure_port())?),
        })
    }

    fn try_push(&mut self, ctx: &mut DriverStep<'_>, input: RawInput) -> InputResult {
        if let Err(failure) = ctx.checkpoint() {
            return InputResult::Rejected { input, failure };
        }
        if self.holding.is_some() {
            return InputResult::Deferred {
                input,
                next: AdmissionNext::ResumeExisting,
            };
        }
        let rows = input.rows() as u64;
        let volume = input.volume();
        let accepted = self.accept(ctx, input);
        InputResult::Accepted(accepted.map(|()| {
            if let Some(measurements) = ctx.failure_port().execution_measurements() {
                measurements.record_output(volume);
            }
            self.holding = Some(rows);
            self.next = NextStep::Runnable;
            StepResult::new(None, self.next.clone(), 0)
        }))
    }

    fn drive(&mut self, ctx: &mut DriverStep<'_>) -> ExecutionResult<StepResult> {
        let idle = self.complete || (self.holding.is_none() && !self.finishing);
        let waiting = matches!(&self.next, NextStep::Wait(wait) if !wait.is_ready());
        if idle || waiting {
            return Ok(StepResult::new(None, self.next.clone(), 0));
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(observation) = &self.input_observation {
            ctx.checkpoint()?;
            if let Some(wait) = observation.wait()? {
                self.next = NextStep::Wait(wait);
                return Ok(StepResult::new(None, self.next.clone(), 0));
            }
            self.input_observation = None;
        }
        let step = self.writer()?.advance();
        let mut rows = 0;
        self.next = match unless_stopped(step, RootWriterStep::Closed)? {
            RootWriterStep::Progress => NextStep::Runnable,
            RootWriterStep::InputDone => {
                rows = self.holding.take().unwrap_or(0);
                if self.finishing {
                    NextStep::Runnable
                } else {
                    NextStep::NeedInput
                }
            }
            RootWriterStep::Full(seen) => NextStep::Wait(self.writable(WaitReason::Output, seen)?),
            RootWriterStep::Complete => {
                rows = self.holding.take().unwrap_or(0);
                self.complete = true;
                NextStep::Finished
            }
            RootWriterStep::Closed => NextStep::Wait(await_task_stop(ctx.failure_port())?),
        };
        Ok(StepResult::new(None, self.next.clone(), rows))
    }

    fn finish(&mut self, _ctx: &mut DriverStep<'_>) -> ExecutionResult<()> {
        self.writer()?.finish();
        self.finishing = true;
        if matches!(self.next, NextStep::NeedInput) {
            self.next = NextStep::Runnable;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
