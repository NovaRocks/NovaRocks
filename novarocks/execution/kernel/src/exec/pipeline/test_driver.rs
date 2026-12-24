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

//! RPC caller for finite CPU component fixtures. It retains one real turn,
//! returns complete step facts, and never buffers an unpublished output. Tests
//! with external waits, root grants, physical exits or exact work pages
//! drive those owners explicitly instead. Execution's affected component tests
//! own this helper; it uses no external process, fixture or production hook.

use super::{
    driver_step::{DriverStep, DriverTurn, WorkPages},
    input::RawInput,
    operator::{ExitReason, Operator},
    step::{AdmissionNext, InputResult, NextStep, StepResult},
};
use crate::{
    exec::chunk::Chunk,
    runtime::{
        runtime_state::{RuntimeErrorState, RuntimeState},
        task::{ExecutionFailure, ExecutionResult},
    },
};
use novarocks_value_arrays::decode::ValueConversionContext;
use std::sync::Arc;

pub struct TestDriver<'a, O: Operator + ?Sized> {
    operator: &'a mut O,
    control: Arc<RuntimeErrorState>,
    turn: DriverTurn,
    next: NextStep,
    failure: Option<ExecutionFailure>,
}
impl<'a, O: Operator + ?Sized> TestDriver<'a, O> {
    pub fn new(operator: &'a mut O, state: &RuntimeState) -> Self {
        Self::with_control(operator, state.error_state())
    }
    pub(crate) fn with_control(operator: &'a mut O, control: Arc<RuntimeErrorState>) -> Self {
        Self::with_pages(operator, control, WorkPages::ENGINE)
    }
    pub(crate) fn with_pages(
        operator: &'a mut O,
        control: Arc<RuntimeErrorState>,
        pages: WorkPages,
    ) -> Self {
        let next = operator.initial_step();
        Self {
            operator,
            control,
            turn: DriverTurn::with_pages(std::num::NonZeroU64::MIN, pages),
            next,
            failure: None,
        }
    }
    /// Match the real driver's local failure: the operator begins its exit
    /// once, so a fixture that sees a failure only polls the exit. This
    /// neither accepts a Task conclusion nor claims that asynchronous owners
    /// have physically exited.
    fn stop_failed(&mut self, failure: ExecutionFailure) -> ExecutionFailure {
        if let Some(original) = &self.failure {
            return original.clone();
        }
        DriverStep::new(
            &self.control,
            &mut self.turn,
            &mut ValueConversionContext::default(),
        )
        .report_failure(failure.clone());
        self.failure = Some(failure.clone());
        if let Err(cleanup) = self.operator.begin_exit(ExitReason::Failed) {
            self.control.report_cleanup(&cleanup);
        }
        failure
    }
    #[cfg(test)]
    pub(crate) fn operator(&self) -> &O {
        self.operator
    }
    #[cfg(test)]
    pub(crate) fn operator_mut(&mut self) -> &mut O {
        self.operator
    }
    #[cfg(test)]
    pub(crate) fn next(&self) -> &NextStep {
        &self.next
    }
    pub(crate) fn try_push(&mut self, input: RawInput) -> InputResult {
        let result = self.operator.try_push(
            &mut DriverStep::new(
                &self.control,
                &mut self.turn,
                &mut ValueConversionContext::default(),
            ),
            input,
        );
        if let InputResult::Accepted(Ok(step)) = &result {
            self.next = step.next.clone();
        }
        result
    }
    pub(crate) fn drive(&mut self) -> ExecutionResult<StepResult> {
        if let Some(original) = &self.failure {
            return Err(original.clone());
        }
        let result = match self.operator.drive(&mut DriverStep::new(
            &self.control,
            &mut self.turn,
            &mut ValueConversionContext::default(),
        )) {
            Ok(result) => result,
            Err(failure) => return Err(self.stop_failed(failure)),
        };
        self.next = result.next.clone();
        Ok(result)
    }
    pub fn signal_eos(&mut self) -> ExecutionResult<()> {
        if let Some(original) = &self.failure {
            return Err(original.clone());
        }
        if let Err(failure) = self.operator.finish(&mut DriverStep::new(
            &self.control,
            &mut self.turn,
            &mut ValueConversionContext::default(),
        )) {
            return Err(self.stop_failed(failure));
        }
        if matches!(self.next, NextStep::NeedInput) {
            self.next = NextStep::Runnable;
        }
        Ok(())
    }
    /// Return the actual call which produces a payload or reaches a data/wait
    /// boundary. Each runnable continuation takes one work page as needed.
    /// Fixtures that check a page drive it directly and observe each call.
    pub(crate) fn advance_to_boundary(&mut self) -> ExecutionResult<StepResult> {
        for _ in 0..100_000 {
            let step = self.drive()?;
            if step.output.is_some() || !matches!(step.next, NextStep::Runnable) {
                return Ok(step);
            }
        }
        panic!("finite CPU fixture exceeded its step bound");
    }
    fn accept_admissible(&mut self, chunk: Chunk) -> ExecutionResult<StepResult> {
        if let Some(original) = &self.failure {
            return Err(original.clone());
        }
        let mut input = RawInput::new(chunk, None);
        let mut accepted = None;
        for _ in 0..100_000 {
            match self.try_push(input) {
                InputResult::Accepted(result) => {
                    accepted = Some(match result {
                        Ok(step) => step,
                        Err(failure) => return Err(self.stop_failed(failure)),
                    });
                    break;
                }
                InputResult::Rejected { input, failure } => {
                    let failure = self.stop_failed(failure);
                    drop(input);
                    return Err(failure);
                }
                InputResult::Deferred {
                    input: raw,
                    next: AdmissionNext::ResumeExisting,
                } => {
                    input = raw;
                    let step = self.advance_to_boundary()?;
                    assert!(
                        step.output.is_none() && matches!(step.next, NextStep::NeedInput),
                        "pending fixture input requires the receiver to become admissible"
                    );
                }
                InputResult::Deferred { next, .. } => {
                    panic!("CPU fixture input is not admissible: {next:?}")
                }
            }
        }
        Ok(accepted.expect("finite CPU input admission"))
    }
    /// Admit once and expose all future work through drive. Cursor and memory
    /// fixtures use this when the first continuation must remain unexecuted.
    #[cfg(test)]
    pub(crate) fn accept_without_output(&mut self, chunk: Chunk) -> ExecutionResult<()> {
        let step = self.accept_admissible(chunk)?;
        assert!(
            step.output.is_none(),
            "fixture expects deferred computation after acceptance"
        );
        Ok(())
    }
    /// Complete an admissible blocking-operator input without publishing a
    /// prefix. An accepted input stays with its continuation until it completes.
    pub fn input_without_output(&mut self, chunk: Chunk) -> ExecutionResult<()> {
        let mut step = self.accept_admissible(chunk)?;

        loop {
            assert!(
                step.output.is_none(),
                "blocking input published a premature output"
            );
            if matches!(step.next, NextStep::NeedInput) {
                return Ok(());
            }
            assert!(
                matches!(step.next, NextStep::Runnable),
                "blocking input must complete before EOS: {:?}",
                step.next
            );
            step = self.advance_to_boundary()?;
        }
    }
    /// Collect the published values of one finite synchronous input. Sources,
    /// async admission and root-covered inputs use their explicit calls.
    pub fn input_and_collect(&mut self, chunk: Chunk) -> ExecutionResult<Vec<Chunk>> {
        let mut step = self.accept_admissible(chunk)?;
        let mut output = Vec::new();
        loop {
            if let Some(chunk) = step.output {
                output.push(chunk);
            }
            match step.next {
                NextStep::NeedInput | NextStep::Finished => return Ok(output),
                NextStep::Runnable => step = self.advance_to_boundary()?,
                other => panic!("finite CPU input needs an external event: {other:?}"),
            }
        }
    }
    /// The caller already signaled EOS, or owns a finite source with no input.
    /// Collected chunks are published caller values, not operator-side buffering.
    pub fn collect_until_finished(&mut self) -> ExecutionResult<Vec<Chunk>> {
        let mut output = Vec::new();
        loop {
            let step = self.advance_to_boundary()?;
            if let Some(chunk) = step.output {
                output.push(chunk);
            }
            // The caller-owned collection has now accepted the source
            // candidate. A raw drive still exposes uncommitted handoff.
            if let Some(handoff) = step.exchange_handoff
                && let Err(failure) = handoff.publish()
            {
                return Err(self.stop_failed(failure));
            }
            match step.next {
                NextStep::Finished => return Ok(output),
                NextStep::Runnable => {}
                other => panic!("finite CPU finalization/source did not complete: {other:?}"),
            }
        }
    }
}
