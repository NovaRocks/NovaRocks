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

//! Logical phases and exact activation generations. No state value owns work,
//! a result payload, a host resource or a cancellation-on-Drop authority.

use crate::{
    delivery::{DeliveryGate, DeliveryGateError},
    start::{LogicalConclusion, LogicalOutputMode},
};
use novarocks_coordination_types::{AttemptActivationIdentity, ExecutionFailureInput};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ExecutionPhase {
    Instantiating {
        activation: AttemptActivationIdentity,
    },
    Running {
        activation: AttemptActivationIdentity,
    },
    Converging,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ActorStateError {
    NotCurrent,
    WrongPhase,
    AlreadyConcluded,
    SuccessRequiresEndOfStream,
    StaleActivation,
    Delivery(DeliveryGateError),
}

impl From<DeliveryGateError> for ActorStateError {
    fn from(value: DeliveryGateError) -> Self {
        Self::Delivery(value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum StateInvariantViolation {
    CurrentActivation,
    ConclusionPhase,
}

#[derive(Debug)]
pub(crate) struct LogicalExecutionState {
    initial: AttemptActivationIdentity,
    output_mode: LogicalOutputMode,
    phase: ExecutionPhase,
    accepted_failure: Option<ExecutionFailureInput>,
    delivery: DeliveryGate,
    conclusion: Option<LogicalConclusion>,
}

impl LogicalExecutionState {
    pub(crate) fn new(initial: AttemptActivationIdentity, output_mode: LogicalOutputMode) -> Self {
        Self {
            initial,
            output_mode,
            phase: ExecutionPhase::Instantiating {
                activation: initial,
            },
            accepted_failure: None,
            delivery: DeliveryGate::new(initial),
            conclusion: None,
        }
    }

    pub(crate) const fn phase(&self) -> ExecutionPhase {
        self.phase
    }

    pub(crate) const fn conclusion(&self) -> Option<LogicalConclusion> {
        self.conclusion
    }

    pub(crate) const fn output_visible(&self) -> bool {
        self.delivery.output_visible()
    }

    pub(crate) const fn current_activation(&self) -> Option<AttemptActivationIdentity> {
        self.delivery.current()
    }

    pub(crate) fn accepted_failure(&self) -> Option<&ExecutionFailureInput> {
        self.accepted_failure.as_ref()
    }
    pub(crate) fn record_original_attempt_failure(
        &mut self,
        activation: AttemptActivationIdentity,
        input: ExecutionFailureInput,
    ) -> Result<(), ActorStateError> {
        self.validate_activation(activation)?;
        self.accepted_failure = Some(input);
        Ok(())
    }

    pub(crate) fn validate_activation(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), ActorStateError> {
        if self.initial == activation {
            Ok(())
        } else {
            Err(ActorStateError::StaleActivation)
        }
    }

    pub(crate) fn require_running(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), ActorStateError> {
        self.validate_activation(activation)?;
        if self.conclusion.is_some() {
            return Err(ActorStateError::AlreadyConcluded);
        }
        match self.phase {
            ExecutionPhase::Running {
                activation: current,
            } if current == activation => Ok(()),
            ExecutionPhase::Running { .. } => Err(ActorStateError::NotCurrent),
            _ => Err(ActorStateError::WrongPhase),
        }
    }

    pub(crate) fn mark_running(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), ActorStateError> {
        self.validate_activation(activation)?;
        if self.conclusion.is_some() {
            return Err(ActorStateError::AlreadyConcluded);
        }
        match self.phase {
            ExecutionPhase::Instantiating {
                activation: current,
            } if current == activation => {
                self.phase = ExecutionPhase::Running { activation };
                Ok(())
            }
            _ => Err(ActorStateError::WrongPhase),
        }
    }

    /// P05 validates schema, carrier and original queue position first.
    pub(crate) fn mark_output_visible(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), ActorStateError> {
        self.require_running(activation)?;
        if self.output_mode != LogicalOutputMode::ResultStream {
            return Err(ActorStateError::WrongPhase);
        }
        self.delivery.mark_visible(activation)?;
        Ok(())
    }

    pub(crate) fn conclude(
        &mut self,
        activation: AttemptActivationIdentity,
        conclusion: LogicalConclusion,
    ) -> Result<(), ActorStateError> {
        self.validate_activation(activation)?;
        if self.conclusion.is_some() {
            return Err(ActorStateError::AlreadyConcluded);
        }
        if self.current_activation() != Some(activation) {
            return Err(ActorStateError::NotCurrent);
        }
        match conclusion {
            LogicalConclusion::Succeeded => {
                self.require_running(activation)?;
                if self.output_mode != LogicalOutputMode::CompletionOnly {
                    return Err(ActorStateError::SuccessRequiresEndOfStream);
                }
            }
            LogicalConclusion::ComputationReady => return Err(ActorStateError::WrongPhase),
            LogicalConclusion::Failed | LogicalConclusion::Cancelled => {}
        }
        self.freeze_conclusion(conclusion);
        Ok(())
    }

    /// Called only after P05 obtains the original End position and validates
    /// all success prerequisites. There is no provisional EOF verdict.
    pub(crate) fn commit_stream_success(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), ActorStateError> {
        self.require_running(activation)?;
        if self.output_mode != LogicalOutputMode::ResultStream {
            return Err(ActorStateError::WrongPhase);
        }
        self.freeze_conclusion(LogicalConclusion::Succeeded);
        Ok(())
    }

    /// P05 has validated the original source, plan, End receipt and root facts.
    pub(crate) fn accept_computation_ready(
        &mut self,
        activation: AttemptActivationIdentity,
    ) -> Result<(), ActorStateError> {
        self.require_running(activation)?;
        if self.output_mode != LogicalOutputMode::InternalResultStream {
            return Err(ActorStateError::WrongPhase);
        }
        self.delivery.mark_visible(activation)?;
        self.freeze_conclusion(LogicalConclusion::ComputationReady);
        Ok(())
    }

    fn freeze_conclusion(&mut self, conclusion: LogicalConclusion) {
        assert!(
            self.conclusion.is_none(),
            "logical conclusion freezes exactly once"
        );
        self.delivery.close();
        self.conclusion = Some(conclusion);
        self.phase = ExecutionPhase::Converging;
    }

    pub(crate) fn check_invariants(&self) -> Result<(), StateInvariantViolation> {
        match self.phase {
            ExecutionPhase::Instantiating { activation }
            | ExecutionPhase::Running { activation } => {
                if self.conclusion.is_some()
                    || self.delivery.current() != Some(activation)
                    || self.initial != activation
                {
                    return Err(StateInvariantViolation::CurrentActivation);
                }
            }
            ExecutionPhase::Converging => {
                if self.conclusion.is_none() || self.delivery.current().is_some() {
                    return Err(StateInvariantViolation::ConclusionPhase);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
