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
//!
//! Request tokens correlate exactly one prepaid reply. Failure values are
//! concrete passive facts; host object references remain with their owner.

use crate::{
    AttemptActionId, AttemptActivationIdentity, AttemptComputationCut, AttemptConvergenceClosure,
    AttemptConvergenceMode, AttemptIssueSettlement, AttemptRequestToken, AttemptRootProjection,
    AttemptStopReason, ExecutionFailure, MonotonicInstant, ResultNodeExecutionWithdrawal,
    RuntimeFilterDiagnostic,
};
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, NodeExecutionRef, NodeExecutionState, OperationOutcome,
    TaskIdentity, TaskOperationId,
};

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

/// The Worker closure is the passive fact selected from the original receipt.
/// Physical send generations remain private to the attempt's host.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AbortIssueSettlement {
    DefinitelyUnsent,
    TransportUnknown,
    Worker {
        outcome: OperationOutcome,
        closure: WorkerClosure,
    },
    FailedClosed,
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
    Abort {
        action: AttemptActionId,
        request: AbortNodeExecution,
    },
    Stop {
        reason: AttemptStopReason,
        failure: ExecutionFailure,
    },
    /// Must share the observation source FIFO, including across mailbox classes.
    SealRequest { token: AttemptRequestToken },
    TerminalControlDemand {
        token: AttemptRequestToken,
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
    pub action: AttemptActionId,
    pub body: AttemptToLogicalBody,
}

#[derive(Clone, Debug)]
pub enum AttemptToLogicalBody {
    /// Report dispatch before the first possible write, then settle that same send.
    /// A later refusal cannot erase an earlier uncertain delivery.
    HeaderDispatch {
        send: AttemptActionId,
        node_execution: NodeExecutionRef,
        operation_id: TaskOperationId,
        settlement: AttemptIssueSettlement,
    },
    AbortSettlement {
        /// The logical core's exact outstanding Abort action.
        abort_action: AttemptActionId,
        node_execution: NodeExecutionRef,
        operation_id: TaskOperationId,
        settlement: AbortIssueSettlement,
    },
    RootStatus(Box<AttemptRootProjection>),
    SealResult {
        token: AttemptRequestToken,
        result: Result<std::sync::Arc<[ResultNodeExecutionWithdrawal]>, ExecutionFailure>,
    },
    TerminalControlResult {
        token: AttemptRequestToken,
        result: Result<(), ExecutionFailure>,
    },
    AttemptTerminal(AttemptTerminal),
    /// The failed core is never read to reconstruct this host-authored fact.
    AttemptLost {
        failure: ExecutionFailure,
        unknown_node_executions: Box<[NodeExecutionRef]>,
        unresolved_actions: Box<[AttemptActionId]>,
    },
    /// Final handoff from the original failure supervisor. Each decision
    /// crossed its own receipt boundary before that node's cleanup deadline.
    SupervisorSettled {
        confirmed: Box<[(NodeExecutionRef, WorkerClosure)]>,
    },
    /// The original computation profile has been published. Lifecycle RF
    /// telemetry has its own observers and is not this acknowledgement.
    DiagnosticsPublished,
    ConvergenceProgress {
        local_exited: bool,
        closure: Option<std::sync::Arc<AttemptConvergenceClosure>>,
        lifecycle_runtime_filters: Option<std::sync::Arc<RuntimeFilterDiagnostic>>,
    },
}
