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

//! Passive messages exchanged by the logical execution and attempt cores.

use crate::{
    AttemptActivationIdentity, AttemptComputationCut, AttemptConvergenceMode,
    AttemptRootProjection, AttemptStopReason, ExecutionFailure, MonotonicInstant,
    RuntimeFilterDiagnostic,
};
use novarocks_execution_types::{AbortCause, NodeExecutionState, TaskIdentity};

/// The original decision survives both intermediate states and expiry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WorkerClosure {
    Aborting(AbortCause),
    Releasing,
    TerminalRetained(Option<AbortCause>),
    Gone(Option<AbortCause>),
}
impl WorkerClosure {
    pub const fn state(self) -> NodeExecutionState {
        match self {
            Self::Aborting(_) => NodeExecutionState::Aborting,
            Self::Releasing => NodeExecutionState::Releasing,
            Self::TerminalRetained(_) => NodeExecutionState::TerminalRetained,
            Self::Gone(_) => NodeExecutionState::Gone,
        }
    }
    pub const fn abort_cause(self) -> Option<AbortCause> {
        match self {
            Self::Aborting(cause) => Some(cause),
            Self::Releasing => None,
            Self::TerminalRetained(cause) | Self::Gone(cause) => cause,
        }
    }
}

/// Remote tracking ends independently of local exit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RemoteClosure {
    AllClosed,
    TrackingEnded,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttemptTerminal {
    Completed,
    Failed(ExecutionFailure),
    Stopped {
        reason: AttemptStopReason,
        /// Original typed cancellation/logical failure; never reconstructed
        /// from the coarse control reason or its display text.
        failure: ExecutionFailure,
    },
}

/// Each envelope is checked against the registered activation before application.
#[derive(Clone, Debug)]
pub struct LogicalToAttempt {
    pub activation: AttemptActivationIdentity,
    pub body: LogicalToAttemptBody,
}

#[derive(Clone, Debug)]
pub enum LogicalToAttemptBody {
    Stop {
        reason: AttemptStopReason,
        failure: ExecutionFailure,
    },
    /// Share the order of frames reserved by the status readers.
    SealRequest,
    TerminalControlDemand {
        root: TaskIdentity,
    },
    BeginConvergence {
        mode: AttemptConvergenceMode,
        remote_deadline: MonotonicInstant,
        computation_ready: Option<AttemptComputationCut>,
        retain_diagnostics: bool,
    },
}

#[derive(Clone, Debug)]
pub struct AttemptToLogical {
    pub activation: AttemptActivationIdentity,
    pub body: AttemptToLogicalBody,
}

#[derive(Clone, Debug)]
pub enum AttemptToLogicalBody {
    HeadersReady,
    RootStatus(Box<AttemptRootProjection>),
    SealResult {
        result: Result<(), ExecutionFailure>,
    },
    TerminalControlResult {
        result: Result<(), ExecutionFailure>,
    },
    AttemptTerminal(AttemptTerminal),
    /// The original computation profile has been published. Lifecycle RF
    /// telemetry has its own observers and is not this acknowledgement.
    DiagnosticsPublished,
    ConvergenceProgress {
        local_exited: bool,
        closure: Option<RemoteClosure>,
        lifecycle_runtime_filters: Option<std::sync::Arc<RuntimeFilterDiagnostic>>,
    },
}
