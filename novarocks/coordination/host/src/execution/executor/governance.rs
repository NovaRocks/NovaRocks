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

//! Tracks one activation before any remote call. The FE carrier owns
//! execution and reports result and actual capture exit separately.

use novarocks_statement_context::deadlines::StatementContext;

use crate::logical_source::ExecutorStep;
use crate::logical_source::LogicalFuture;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, QueryExecutionError,
};
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureReason, domain},
};
use novarocks_logical_execution::{effect::GovernanceEffect, input::GovernanceFact};
use novarocks_query_admission::CancellationReason;
use std::sync::{Arc, Mutex, OnceLock};

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct RemoteTrackingSnapshot {
    pub active: usize,
    pub settled_with_evidence: u64,
    pub ended_unknown: u64,
}

#[derive(Clone, Default)]
pub struct RemoteTracking(Arc<Mutex<RemoteTrackingSnapshot>>);

impl RemoteTracking {
    pub fn snapshot(&self) -> RemoteTrackingSnapshot {
        *self.0.lock().unwrap()
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum RemoteTrackingState {
    #[default]
    Absent,
    Active,
    SettledWithEvidence,
    EndedUnknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RemoteTrackingEntry {
    pub activation: AttemptActivationIdentity,
    pub state: RemoteTrackingState,
}

/// The writer and its replacement share this entry. Settling a second
/// time cannot add another observation or revise the original evidence.
pub struct GovernanceExecutor {
    activation: AttemptActivationIdentity,
    statement: StatementContext,
    state: Mutex<RemoteTrackingState>,
    observation: OnceLock<RemoteTracking>,
}

impl GovernanceExecutor {
    pub fn new(activation: AttemptActivationIdentity, statement: StatementContext) -> Self {
        Self {
            activation,
            statement,
            state: Mutex::default(),
            observation: OnceLock::new(),
        }
    }

    pub fn observe_with(&self, tracking: RemoteTracking) {
        assert!(
            self.observation.set(tracking).is_ok(),
            "one FE observer per execution"
        );
    }

    pub fn scope(&self) -> StatementContext {
        self.statement.clone()
    }

    pub fn cleanup_inventory(&self) -> Option<RemoteTrackingEntry> {
        let state = *self.state.lock().unwrap();
        (state != RemoteTrackingState::Absent).then_some(RemoteTrackingEntry {
            activation: self.activation,
            state,
        })
    }

    pub fn start(&self, effect: GovernanceEffect) -> ExecutorStep<'static, GovernanceFact> {
        ExecutorStep::Done(self.apply(effect).unwrap_or_else(GovernanceFact::Failed))
    }

    pub fn execute(&self, effect: GovernanceEffect) -> LogicalFuture<'_, GovernanceFact> {
        Box::pin(async move { self.start(effect).finish().await })
    }

    fn apply(&self, effect: GovernanceEffect) -> Result<GovernanceFact, QueryExecutionError> {
        use RemoteTrackingState::*;
        let (activation, next, fact) = match effect {
            GovernanceEffect::StartRemoteTracking { activation } => (
                activation,
                Active,
                GovernanceFact::RemoteTrackingStarted { activation },
            ),
            GovernanceEffect::SettleRemoteTracking { activation } => (
                activation,
                SettledWithEvidence,
                GovernanceFact::RemoteTrackingSettled { activation },
            ),
            GovernanceEffect::EndRemoteTrackingUnknown { activation } => (
                activation,
                EndedUnknown,
                GovernanceFact::RemoteTrackingEndedUnknown { activation },
            ),
            GovernanceEffect::RequestShutdownCancellation
            | GovernanceEffect::RequestClientCancellation => {
                self.statement.cancel(
                    if matches!(effect, GovernanceEffect::RequestShutdownCancellation) {
                        CancellationReason::ServerShutdown
                    } else {
                        CancellationReason::ClientDisconnected
                    },
                );
                return Ok(GovernanceFact::CancellationRequested);
            }
        };
        if self.activation != activation {
            return Err(protocol_failure("foreign remote activation"));
        }
        let mut state = self.state.lock().unwrap();
        if *state == next {
            return Ok(fact);
        }
        match (*state, next) {
            (Absent, Active) => {
                // This is the activation cut. A later stop must close the
                // accepted activation even if no send has become visible.
                match self.statement.place().check_at(tokio::time::Instant::now()) {
                    novarocks_query_admission::DecisionOutcome::Open => {}
                    novarocks_query_admission::DecisionOutcome::Failed(
                        novarocks_query_admission::AdmissionError::Cancelled(reason),
                        _,
                    ) => {
                        drop(state);
                        self.statement.propagate();
                        return Ok(GovernanceFact::RegistrationCancelled {
                            activation,
                            reason: super::cancel::project_reason(reason),
                        });
                    }
                    _ => return Err(protocol_failure("activation after statement decision")),
                }
            }
            (Active, SettledWithEvidence | EndedUnknown) => {}
            _ => return Err(protocol_failure("conflicting remote tracking outcome")),
        }
        if let Some(observation) = self.observation.get() {
            let mut snapshot = observation.0.lock().unwrap();
            if next == Active {
                snapshot.active += 1;
            } else {
                snapshot.active -= 1;
                if next == SettledWithEvidence {
                    snapshot.settled_with_evidence += 1
                } else {
                    snapshot.ended_unknown += 1
                }
            }
        }
        *state = next;
        Ok(fact)
    }
}
fn protocol_failure(message: &'static str) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        FailureFact::new(
            FailureClass::Invariant,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(84).unwrap()),
        ),
        SafeDetail::truncating(message),
        ExecutionFailureSite::Coordinator,
    ))
}
#[cfg(test)]
#[path = "governance/tests.rs"]
mod tests;
