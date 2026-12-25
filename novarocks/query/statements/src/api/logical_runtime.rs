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

//! Query application contracts for an installed logical execution.

pub use crate::coordination::LogicalRegistryCommit;
use crate::coordination::executor::ConsumerObservationPort;
use crate::coordination::executor::LogicalExecutors;
use futures::future::BoxFuture;
use novarocks_coordination_types::{AttemptActivationIdentity, QueryExecutionError};
use novarocks_execution_types::QueryExecutionId;
use novarocks_logical_execution::{
    LogicalRequestToken, LogicalSourceId,
    cancel::LogicalCancellationReason,
    input::{InternalRequest, LogicalInput, RegistryClose, RelayRequest},
    start::{LogicalStart, StartRefusal},
};
use novarocks_workload_control::WorkCancellationRequester;
use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

pub type LogicalFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The registered source determines which inputs it can submit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalSourceKind {
    AttemptData(AttemptActivationIdentity),
    Cancellation,
    Consumer,
    Registry,
}

/// Continuous sources use this envelope. The writer handles each job
/// result separately, together with its original action.
#[derive(Clone, Debug)]
pub enum LogicalHostFact {
    Relay {
        token: LogicalRequestToken,
        activation: AttemptActivationIdentity,
        request: RelayRequest,
    },
    Internal {
        token: LogicalRequestToken,
        activation: AttemptActivationIdentity,
        request: InternalRequest,
    },
    Cancelled(LogicalCancellationReason),
    RegistryJoinReadiness {
        token: LogicalRequestToken,
        close_ingress: bool,
    },
    ConsumerClosed,
}

impl LogicalHostFact {
    /// Identity is attached by the registered inlet, never minted by a payload.
    pub fn into_input(self, source: LogicalSourceId) -> LogicalInput {
        match self {
            Self::Relay {
                token,
                activation,
                request,
            } => LogicalInput::Relay {
                source,
                token,
                activation,
                request,
            },
            Self::Internal {
                token,
                activation,
                request,
            } => LogicalInput::Internal {
                source,
                token,
                activation,
                request,
            },
            Self::Cancelled(reason) => LogicalInput::Cancelled(reason),
            Self::RegistryJoinReadiness {
                token,
                close_ingress,
            } => LogicalInput::RegistryJoinReadiness {
                source,
                token,
                close_ingress,
            },
            Self::ConsumerClosed => LogicalInput::ConsumerClosed { source },
        }
    }
    pub fn belongs_to(&self, kind: LogicalSourceKind) -> bool {
        match (self, kind) {
            (Self::Relay { activation, .. }, LogicalSourceKind::AttemptData(expected)) => {
                *activation == expected
            }
            (Self::Internal { .. } | Self::ConsumerClosed, LogicalSourceKind::Consumer)
            | (Self::Cancelled(_), LogicalSourceKind::Cancellation)
            | (Self::RegistryJoinReadiness { .. }, LogicalSourceKind::Registry) => true,
            _ => false,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LogicalSourceClosed;
impl std::fmt::Display for LogicalSourceClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("original logical source is closed")
    }
}
impl std::error::Error for LogicalSourceClosed {}

/// Failure to acquire a source is a registration-contract error, never Busy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalSourceRefusal {
    AlreadyTaken,
    ForeignActivation,
    Closed,
}

pub trait LogicalFactSource: Send {
    fn id(&self) -> LogicalSourceId;
    /// Waits for this source's original standing position to retire. No retry,
    /// polling, fresh queue or caller-selected capacity exists on this port.
    fn send(&mut self, fact: LogicalHostFact)
    -> LogicalFuture<'_, Result<(), LogicalSourceClosed>>;
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LogicalInstallRefusal {
    InvalidStart(StartRefusal),
    RuntimeClosed,
    DuplicateExecution,
    Resource(QueryExecutionError),
}

/// Result of joining the installed execution. Failure can leave work with
/// the reaper and preserves the observed remote closure facts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum LogicalExit {
    Completed,
    OwnerFailed(QueryExecutionError),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LogicalJoinReadiness {
    WaitingForConvergence,
    Ready,
}

pub trait InstalledLogicalExecution: Send + Sync {
    /// Release only this original carrier's startup after its exact Registry
    /// entry was committed. Earlier header/source wakes grant no startup.
    fn registry_committed(&self, original: LogicalRegistryCommit);
    fn source(
        &self,
        kind: LogicalSourceKind,
    ) -> Result<Box<dyn LogicalFactSource>, LogicalSourceRefusal>;
    /// Coalescing close, with Shutdown stronger than Retire.
    fn request_close(&self, close: RegistryClose);
    /// A probe waits for its own reply. Cancelling the waiter leaves that
    /// reply with the installed execution until the next probe collects it.
    fn join_readiness(
        &self,
        close_ingress: bool,
    ) -> LogicalFuture<'_, Result<LogicalJoinReadiness, LogicalSourceClosed>>;
    fn poll_exit(&self, cx: &mut Context<'_>) -> Poll<LogicalExit>;
}

/// One accepted execution. Its task runs until the execution has ended.
pub struct AcceptedExecution {
    /// Shutdown uses this until the writer is installed.
    pub cancel: WorkCancellationRequester,
    pub task: BoxFuture<'static, LogicalExit>,
}

/// A built writer. The accepted task polls `run` after registration.
pub struct InstalledRun {
    pub handle: Arc<dyn InstalledLogicalExecution>,
    pub run: BoxFuture<'static, LogicalExit>,
}

pub trait LogicalRuntimeInstall: Send + Sync {
    /// Registers the execution and starts its task. A refusal drops the task
    /// without polling it.
    fn accept(
        &self,
        execution: QueryExecutionId,
        accepted: AcceptedExecution,
    ) -> Result<(), LogicalInstallRefusal>;
    /// Builds the writer of an accepted execution. The caller runs it.
    fn install(
        &self,
        start: LogicalStart,
        wait_caps: novarocks_execution_types::OperationWaitCaps,
        executors: LogicalExecutors,
    ) -> Result<InstalledRun, LogicalInstallRefusal>;
}

/// Actual resource exit for the installed attempt. The execution writer
/// drives startup, readiness and terminal events directly.
pub trait BackendInstalledAttemptPort: Send + Sync {
    /// Wait for the original release job. A close request or a deadline
    /// is not evidence that the resources have exited.
    fn resources_exited(
        &self,
        activation: AttemptActivationIdentity,
    ) -> LogicalFuture<'_, Result<(), crate::api::StatementBackendHealthFailure>>;
}

/// Per-request FE composition, moved with the original Backend seed and Session.
/// It contains service capabilities and frozen observation policy, never an
/// attempt Scope, topology snapshot, Work or resource grant. Installation takes
/// it out of that Session before publishing the original Source.
pub struct LogicalRuntimeComposition {
    installer: Arc<dyn LogicalRuntimeInstall>,
    attempts: Arc<dyn BackendInstalledAttemptPort>,
    observations: Option<Arc<dyn ConsumerObservationPort>>,
    retain_diagnostics: bool,
}

pub(crate) type LogicalRuntimeCompositionParts = (
    Arc<dyn LogicalRuntimeInstall>,
    Arc<dyn BackendInstalledAttemptPort>,
    Option<Arc<dyn ConsumerObservationPort>>,
    bool,
);

impl std::fmt::Debug for LogicalRuntimeComposition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LogicalRuntimeComposition")
            .field("retain_diagnostics", &self.retain_diagnostics)
            .field("has_observation_owner", &self.observations.is_some())
            .finish_non_exhaustive()
    }
}

impl LogicalRuntimeComposition {
    pub fn new(
        installer: Arc<dyn LogicalRuntimeInstall>,
        attempts: Arc<dyn BackendInstalledAttemptPort>,
        observations: Option<Arc<dyn ConsumerObservationPort>>,
        retain_diagnostics: bool,
    ) -> Self {
        Self {
            installer,
            attempts,
            observations,
            retain_diagnostics,
        }
    }

    pub(crate) fn installer(&self) -> Arc<dyn LogicalRuntimeInstall> {
        Arc::clone(&self.installer)
    }

    pub(crate) fn into_parts(self) -> LogicalRuntimeCompositionParts {
        (
            self.installer,
            self.attempts,
            self.observations,
            self.retain_diagnostics,
        )
    }
}
