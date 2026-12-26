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

//! Executes decisions on the original workload objects. The FE carrier owns
//! execution and reports result and actual capture exit separately.

use crate::{
    api::QueryExecutionError,
    execution_error::{ExecutionFailureInput, ExecutionFailureSite},
};
use novarocks_coordination::logical_source::ExecutorStep;
use novarocks_coordination::logical_source::LogicalFuture;
use novarocks_coordination_types::AttemptActivationIdentity;
use novarocks_execution_types::{
    SafeDetail,
    failure::{FailureClass, FailureFact, FailureProjection, FailureReason, domain},
};
use novarocks_logical_execution::{effect::GovernanceEffect, input::GovernanceFact};
use novarocks_workload_control::{
    CancellationReason, Obligation, ObligationKey, Stage, StagePermit, WorkCancellationRequester,
    WorkError, WorkOwner, WorkScope,
};
use std::{
    fmt,
    sync::{Mutex, MutexGuard},
};

/// Construction refusal returns the unique original owners to the installer.
pub struct GovernanceInstallRefusal {
    pub error: QueryExecutionError,
    pub owner: WorkOwner,
    pub stage: StagePermit,
}

impl fmt::Debug for GovernanceInstallRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GovernanceInstallRefusal")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum End {
    Resolved,
    RemoteTrackingEnded,
}
/// Read-only original responsibility state. In-flight operations are not
/// successful settlements, even if a borrowed caller has already disappeared.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GovernanceObligationState {
    Absent,
    Registering,
    Held,
    Settling,
    Resolved,
    RemoteTrackingEnded,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GovernanceOwnerState {
    Held,
    Completing,
    Completed,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GovernanceObligationSnapshot {
    pub activation: AttemptActivationIdentity,
    pub state: GovernanceObligationState,
}
struct OriginalObligation {
    original: Option<Obligation>,
    ended: Option<End>,
}
struct State {
    owner: Option<WorkOwner>,
    stage: Option<StagePermit>,
    obligation: Option<OriginalObligation>,
    completed: bool,
    completion_in_flight: bool,
    registering: bool,
    settling: bool,
}

pub struct GovernanceExecutor {
    activation: AttemptActivationIdentity,
    scope: WorkScope,
    cancellation: WorkCancellationRequester,
    state: Mutex<State>,
}

impl GovernanceExecutor {
    /// Installation refused before publishing a Source or issuing any action.
    /// This settles only the original uninstalled control owner; original
    /// Backend preparation/body exit remains with its independent fixed source.
    pub fn close_uninstalled(&self) -> Result<(), QueryExecutionError> {
        let (owner, stage) = {
            let mut state = self.lock();
            if state.completed
                || state.completion_in_flight
                || state.obligation.is_some()
                || state.registering
                || state.settling
                || state.owner.is_none()
                || state.stage.is_none()
            {
                return Err(protocol_failure(
                    "uninstalled governance already issued work",
                ));
            }
            state.completed = true;
            (state.owner.take().unwrap(), state.stage.take().unwrap())
        };
        drop(stage);
        owner.complete_after_terminal_cancel_settled();
        Ok(())
    }

    pub fn new(
        activation: AttemptActivationIdentity,
        owner: WorkOwner,
        stage: StagePermit,
    ) -> Result<Self, GovernanceInstallRefusal> {
        let scope = owner.scope();
        if let Err(error) = stage.check(&scope, Stage::Execution) {
            return Err(GovernanceInstallRefusal {
                error: work_failure(error),
                owner,
                stage,
            });
        }
        let cancellation = owner.cancellation_requester();
        Ok(Self {
            activation,
            scope,
            cancellation,
            state: Mutex::new(State {
                owner: Some(owner),
                stage: Some(stage),
                obligation: None,
                completed: false,
                completion_in_flight: false,
                registering: false,
                settling: false,
            }),
        })
    }

    pub fn scope(&self) -> WorkScope {
        self.scope.clone()
    }
    fn status(state: &State) -> GovernanceObligationState {
        if state.registering {
            GovernanceObligationState::Registering
        } else if state.settling {
            GovernanceObligationState::Settling
        } else {
            match state.obligation.as_ref().map(|original| original.ended) {
                None => GovernanceObligationState::Absent,
                Some(None) => GovernanceObligationState::Held,
                Some(Some(End::Resolved)) => GovernanceObligationState::Resolved,
                Some(Some(End::RemoteTrackingEnded)) => {
                    GovernanceObligationState::RemoteTrackingEnded
                }
            }
        }
    }
    pub fn cleanup_inventory(&self) -> Option<GovernanceObligationSnapshot> {
        let state = Self::status(&self.lock());
        (state != GovernanceObligationState::Absent).then_some(GovernanceObligationSnapshot {
            activation: self.activation,
            state,
        })
    }
    pub fn owner_state(&self) -> GovernanceOwnerState {
        let state = self.lock();
        if state.completion_in_flight {
            GovernanceOwnerState::Completing
        } else if state.completed {
            GovernanceOwnerState::Completed
        } else {
            GovernanceOwnerState::Held
        }
    }
    pub fn stage_held(&self) -> bool {
        self.lock().stage.is_some()
    }

    pub fn start(&self, effect: GovernanceEffect) -> ExecutorStep<'static, GovernanceFact> {
        ExecutorStep::Done(self.apply(effect).unwrap_or_else(GovernanceFact::Failed))
    }

    pub fn execute(&self, effect: GovernanceEffect) -> LogicalFuture<'_, GovernanceFact> {
        Box::pin(async move { self.start(effect).finish().await })
    }

    fn apply(&self, effect: GovernanceEffect) -> Result<GovernanceFact, QueryExecutionError> {
        match effect {
            GovernanceEffect::RegisterObligation { activation } => {
                let key = self.key(activation)?;
                {
                    let mut state = self.lock();
                    if state.completed {
                        return Err(protocol_failure("work owner already completed"));
                    }
                    if state.obligation.is_some() {
                        return Ok(GovernanceFact::ObligationRegistered { activation });
                    }
                    if std::mem::replace(&mut state.registering, true) {
                        return Err(protocol_failure(
                            "original obligation registration is already in flight",
                        ));
                    }
                }
                // Workload operations may wake callers; never invoke them under
                // this executor's lock. A panic leaves the in-flight marker
                // retained rather than authoring a fabricated completion.
                let result = self.scope.register_obligation(
                    key,
                    novarocks_workload_control::ObligationKind::RunningWork,
                );
                let mut state = self.lock();
                state.registering = false;
                let original = match result {
                    Ok(original) => original,
                    Err(WorkError::Cancelled(reason)) => {
                        return Ok(GovernanceFact::RegistrationCancelled {
                            activation,
                            reason: super::cancel::project_reason(reason),
                        });
                    }
                    Err(error) => return Err(work_failure(error)),
                };
                state.obligation = Some(OriginalObligation {
                    original: Some(original),
                    ended: None,
                });
                Ok(GovernanceFact::ObligationRegistered { activation })
            }
            GovernanceEffect::ResolveObligation { activation } => {
                self.settle(activation, End::Resolved)?;
                Ok(GovernanceFact::ObligationResolved { activation })
            }
            GovernanceEffect::EndRemoteTracking { activation } => {
                self.settle(activation, End::RemoteTrackingEnded)?;
                Ok(GovernanceFact::RemoteTrackingEnded { activation })
            }
            GovernanceEffect::ReleaseExecutionStage => {
                let stage = self.lock().stage.take();
                drop(stage);
                Ok(GovernanceFact::StageReleased)
            }
            GovernanceEffect::RequestShutdownCancellation => {
                self.cancellation
                    .request(CancellationReason::ServerShutdown)
                    .map_err(work_failure)?;
                Ok(GovernanceFact::CancellationRequested)
            }
            GovernanceEffect::RequestClientCancellation => {
                self.cancellation
                    .request(CancellationReason::ClientDisconnected)
                    .map_err(work_failure)?;
                Ok(GovernanceFact::CancellationRequested)
            }
            GovernanceEffect::CompleteWorkOwner => {
                let owner = {
                    let mut state = self.lock();
                    if state.completion_in_flight {
                        return Err(protocol_failure(
                            "original WorkOwner completion is still in flight",
                        ));
                    }
                    if state.stage.is_some()
                        || state.registering
                        || state.settling
                        || state.obligation.as_ref().is_some_and(|o| o.ended.is_none())
                    {
                        return Err(protocol_failure(
                            "work completion still owns an execution stage or unsettled obligation",
                        ));
                    }
                    state.completed = true;
                    state.completion_in_flight = true;
                    state.owner.take()
                };
                if let Some(owner) = owner {
                    owner.complete_after_terminal_cancel_settled();
                }
                self.lock().completion_in_flight = false;
                Ok(GovernanceFact::WorkOwnerCompleted)
            }
        }
    }

    fn settle(
        &self,
        activation: AttemptActivationIdentity,
        end: End,
    ) -> Result<(), QueryExecutionError> {
        self.key(activation)?;
        let original = {
            let mut state = self.lock();
            let record = state.obligation.as_ref().ok_or_else(|| {
                protocol_failure("governance names an unregistered original obligation")
            })?;
            if let Some(old) = record.ended {
                return if old == end {
                    Ok(())
                } else {
                    Err(protocol_failure(
                        "governance cannot rewrite the original obligation end reason",
                    ))
                };
            }
            let original = record
                .original
                .as_ref()
                .ok_or_else(|| protocol_failure("original obligation is absent before settlement"))?
                .clone();
            if std::mem::replace(&mut state.settling, true) {
                return Err(protocol_failure(
                    "original obligation settlement is already in flight",
                ));
            }
            original
        };
        let applied = match end {
            End::Resolved => original.resolve(),
            End::RemoteTrackingEnded => original.end_remote_tracking_unknown(),
        };
        let mut state = self.lock();
        state.settling = false;
        if !applied {
            return Err(responsibility_failure());
        }
        let record = state
            .obligation
            .as_mut()
            .expect("original settlement retains its record");
        record.ended = Some(end);
        let retained = record.original.take();
        drop(state);
        drop(original);
        drop(retained);
        Ok(())
    }

    fn key(
        &self,
        activation: AttemptActivationIdentity,
    ) -> Result<ObligationKey, QueryExecutionError> {
        if activation != self.activation {
            return Err(protocol_failure(
                "governance activation belongs to another logical execution",
            ));
        }
        // Preserve the process-local running-work key in this scope.
        let mut bytes = [0; 32];
        bytes[..8].copy_from_slice(&activation.actor().get().to_le_bytes());
        bytes[8..16].copy_from_slice(&activation.execution().attempt_id().get().to_le_bytes());
        bytes[16..24].copy_from_slice(&activation.generation().to_le_bytes());
        bytes[24..].copy_from_slice(&1_u64.to_le_bytes());
        Ok(ObligationKey(bytes))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

fn work_failure(error: WorkError) -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        error.failure_fact(),
        SafeDetail::truncating("original workload governance operation failed"),
        ExecutionFailureSite::Coordinator,
    ))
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
fn responsibility_failure() -> QueryExecutionError {
    QueryExecutionError::from_execution(ExecutionFailureInput::new(
        FailureFact::new(
            FailureClass::Unexpected,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(93).unwrap()),
        ),
        SafeDetail::truncating("stand-down residual responsibility could not be settled"),
        ExecutionFailureSite::Coordinator,
    ))
}

#[cfg(test)]
#[path = "governance/tests.rs"]
mod tests;
