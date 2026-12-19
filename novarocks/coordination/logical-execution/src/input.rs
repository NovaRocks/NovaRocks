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

//! Exact source, activation and action facts. Host resources never enter the core.

use crate::{
    LogicalActionId, LogicalRequestToken, LogicalSourceId,
    cancel::LogicalCancellationReason,
    start::{LogicalPlanIdentity, RootCarrier},
};
use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionFailure, ExecutionFailureInput, QueryExecutionError,
    logical_port::AttemptToLogical,
};
use novarocks_execution_types::QueryExecutionId;
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity, root_result::RootResultEnd};

/// Logical failure and the failed attempt's accepted original cause are distinct.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FailureReport {
    pub error: QueryExecutionError,
    pub original_attempt_failure: Option<Box<ExecutionFailureInput>>,
}

impl FailureReport {
    pub fn from_attempt(failure: &ExecutionFailure) -> Self {
        Self {
            error: failure.error().clone(),
            original_attempt_failure: Some(Box::new(failure.input().clone())),
        }
    }
}

#[derive(Clone, Debug)]
pub enum BackendFact {
    AttemptActivated {
        activation: AttemptActivationIdentity,
        root: Option<TaskIdentity>,
    },
    /// The original run returned; protocol terminal decisions still come from AP.
    RunCompleted {
        activation: AttemptActivationIdentity,
    },
    Failed {
        execution: QueryExecutionId,
        failure: FailureReport,
    },
    /// The original backend run failed independently of the protocol terminal.
    RunFailed {
        activation: AttemptActivationIdentity,
        failure: FailureReport,
    },
    DormantConverged {
        execution: QueryExecutionId,
    },
    Applied,
}

#[derive(Clone, Debug)]
pub enum RelayRequest {
    OpenDelivery {
        root: TaskIdentity,
        carrier: RootCarrier,
    },
    /// The caller already owns its original consumer queue position.
    RequestVisibility,
    DeliveryFailed(FailureReport),
    RootWithdrawn {
        root: TaskIdentity,
    },
    EndConsumed {
        root: TaskIdentity,
        /// Original wire sequence is nonzero; logical packets are sequence - 1.
        end: RootResultEnd,
        accepted_packets: u64,
        delivered_through: Option<u64>,
    },
    Stopped {
        all_deliveries_settled: bool,
    },
}

/// The original physical receipt remains in the consumer executor. This value
/// only correlates the registered source with that exact End.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InternalEndReceiptId(pub std::num::NonZeroU64);

#[derive(Clone, Debug)]
pub enum InternalRequest {
    RegisterSource {
        root: TaskIdentity,
        plan: LogicalPlanIdentity,
        supervised_exit: bool,
    },
    EndDecoded {
        receipt: InternalEndReceiptId,
        end: RootResultEnd,
    },
    AcceptReady {
        root: TaskIdentity,
        plan: LogicalPlanIdentity,
        receipt: InternalEndReceiptId,
        end: RootResultEnd,
    },
    Failed(FailureReport),
    /// Closing the source does not replace a reserved supervised exit verdict.
    SourceClosed,
    /// Authored by the original consumer supervisor after actual exit.
    ExitObserved {
        outcome: Option<Result<(), QueryExecutionError>>,
    },
}

#[derive(Clone, Debug)]
pub enum ConsumerFact {
    Applied,
    SchemaWritten,
    EndSlotReady,
    EndEnqueued,
    /// The original End receipt completed, failed or was dropped; actual job
    /// exit is still reported separately by the carrier.
    EndSettled,
    OutputExposed,
    ReadyHandedOff,
    DiagnosticsPublished,
    ConvergencePublished,
    Failed(QueryExecutionError),
}

#[derive(Clone, Debug)]
pub enum RelayFact {
    Applied,
    /// Exact consumed End after the optional ACK future has been admitted and
    /// handed to its original Tail. Does not prove ACK success or Join.
    EndRelayed {
        activation: AttemptActivationIdentity,
        root: TaskIdentity,
        end: novarocks_execution_types::root_result::RootResultEnd,
    },
    Stopped {
        activation: AttemptActivationIdentity,
        all_deliveries_settled: bool,
    },
    Failed {
        activation: AttemptActivationIdentity,
        failure: FailureReport,
        all_deliveries_settled: bool,
    },
}

#[derive(Clone, Debug)]
pub enum GovernanceFact {
    /// WorkScope rejected registration at its original cancellation cut.
    RegistrationCancelled {
        activation: AttemptActivationIdentity,
        reason: LogicalCancellationReason,
    },
    ObligationRegistered {
        activation: AttemptActivationIdentity,
    },
    ObligationResolved {
        activation: AttemptActivationIdentity,
    },
    RemoteTrackingEnded {
        activation: AttemptActivationIdentity,
    },
    StageReleased,
    CancellationRequested,
    WorkOwnerCompleted,
    Failed(QueryExecutionError),
}

#[derive(Clone, Debug)]
pub enum ActionResult {
    Backend(BackendFact),
    Relay(RelayFact),
    Consumer(ConsumerFact),
    Governance(GovernanceFact),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryClose {
    Retire,
    Shutdown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RegistryNodeExecutionConvergence {
    NeverEstablished,
    ClosureAcknowledged,
    WorkerProcessReplaced,
    RemoteTrackingEnded,
}

#[derive(Clone, Debug)]
pub enum LogicalInput {
    Started,
    AttemptPort(Box<AttemptToLogical>),
    ActionResult {
        action: LogicalActionId,
        result: ActionResult,
    },
    /// Authored only after the original work and captures actually exited.
    ActionExited {
        action: LogicalActionId,
    },
    Relay {
        source: LogicalSourceId,
        token: LogicalRequestToken,
        activation: AttemptActivationIdentity,
        request: RelayRequest,
    },
    Internal {
        source: LogicalSourceId,
        token: LogicalRequestToken,
        activation: AttemptActivationIdentity,
        request: InternalRequest,
    },
    RegistryNodeExecution {
        activation: AttemptActivationIdentity,
        node_execution: NodeExecutionRef,
        convergence: RegistryNodeExecutionConvergence,
    },
    RegistryJoinReadiness {
        source: LogicalSourceId,
        token: LogicalRequestToken,
        close_ingress: bool,
    },
    Cancelled(LogicalCancellationReason),
    RegistryClose(RegistryClose),
    ConsumerClosed {
        source: LogicalSourceId,
    },
    Snapshot {
        source: LogicalSourceId,
        token: LogicalRequestToken,
    },
    Timer,
}
