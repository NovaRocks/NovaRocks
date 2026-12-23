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

//! The coordinator task-protocol owners' closed failure set.
//!
//! Every variant is a fail-closed protocol or capacity fact. None of them is
//! a hint to try something weaker: there is no fallback path, no guessed
//! default, and no message-text classification anywhere in this module.

pub use novarocks_coordination_types::CapacityBound;
use std::fmt;
use std::time::Duration;

use crate::operation::OperationDispatchResult;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::StatusObservation;
use novarocks_execution_types::{
    DescriptorError, DomainConflict, ExchangeEdgeId, IdentityMismatch, NodeExecutionRef,
    OperationKind, RequestError, TaskIdentity, TaskOperationId, TaskState,
};

/// Why a task-status subscription can no longer represent its frozen
/// node execution. Identity violations are not transport uncertainty and must
/// never select attempt recovery.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum NodeExecutionObservationFailure {
    Transport(&'static str),
    /// A remote failure whose safe detail remains with the original reader's host.
    Subscription(
        crate::failure::HostFailureRef,
        crate::input::ObservationFailureKind,
    ),
    /// Original typed connection loss survived the bounded covered reconnect.
    ConnectionLost,
    IdentityViolation(&'static str),
}

impl NodeExecutionObservationFailure {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Transport(state) | Self::IdentityViolation(state) => state,
            Self::ConnectionLost => "connection_lost",
            Self::Subscription(_, crate::input::ObservationFailureKind::ForeignProcess) => {
                "foreign_process"
            }
            Self::Subscription(
                _,
                crate::input::ObservationFailureKind::RecoverableTransport {
                    observed_connection_loss: true,
                },
            ) => "connection_lost",
            Self::Subscription(..) => "subscription_failed",
        }
    }
}

/// Why the coordinator task-protocol owners refuse to continue.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskExecutionError {
    Workload(crate::failure::HostProjectedFailure),
    HostExecution(crate::failure::HostProjectedFailure),
    /// A local owner has already projected its own fact and safe detail.
    Execution(crate::failure::ProtocolFailure),
    SplitAssignment(crate::failure::HostProjectedFailure),
    /// The original logical owner refused this operation; preserve its reason
    /// and normal stop observation instead of reconstructing it from text.
    Actor(crate::failure::HostProjectedFailure),
    RpcTransport(crate::failure::HostProjectedFailure),
    /// The static schedule cannot be turned into a legal task graph.
    Schedule(String),
    /// A descriptor built from the static schedule is not a legal value.
    Descriptor(DescriptorError),
    /// A request built from the static schedule is not a legal value.
    Request(RequestError),
    /// A capacity bound of the operation transport was reached.
    Capacity(CapacityBound),
    OperationDeadlineExpired {
        operation_id: TaskOperationId,
        kind: OperationKind,
        waited: Duration,
    },
    /// creation header for this frozen backend process exhausted its bounded exact
    /// replay authorization while every Worker outcome remained unknown.
    PreReadyHeaderTransportUnknown {
        backend: WorkerProcessId,
    },
    /// The Worker definitively rejected the original creation header. Preserve
    /// the exact operation and rejection through terminal projection.
    PreReadyHeaderRejected {
        /// A previous send of the same header had an unknown transport result.
        prior_unknown: bool,
        node_execution: NodeExecutionRef,
        operation_id: TaskOperationId,
        rejection: novarocks_execution_types::operation::OperationResult<std::convert::Infallible>,
    },
    /// An acknowledgement named an operation this owner never sent, or named
    /// one that is already settled.
    UnknownOperation,
    /// An acknowledgement carried the wrong receipt shape for its operation.
    MissingReceipt(OperationKind),
    /// A Worker receipt did not settle the immutable domain intent that this
    /// query coordinator released.
    DomainReceipt(String),
    /// A receipt addressed a different task, stage, query, or process.
    Identity(IdentityMismatch),
    /// An update would move one of a task's domains backwards.
    /// A domain update this owner refused, naming which domain and the token
    /// it arrived with.
    ///
    /// The three task domains are advanced by unrelated producers, so a
    /// conflict that reports only its kind costs a cluster run just to learn
    /// which producer to look at.
    DomainRegression {
        domain: &'static str,
        token: String,
        conflict: DomainConflict,
    },
    /// An edge-open decision repeats an edge this owner already opened.
    EdgeAlreadyOpened(ExchangeEdgeId),
    /// A published status snapshot cannot be reconciled with what this owner
    /// already holds.
    Observation(StatusObservation),
    /// A task reached a state the protocol does not allow from its current
    /// one.
    IllegalTaskTransition {
        from: TaskState,
        to: TaskState,
    },
    /// A backend answered an operation with an outcome that fails the attempt.
    OperationFailed {
        /// Exact Task owner, when this is a Task operation. Lifecycle failures
        /// have no Task; callers must not reconstruct one by scanning a graph.
        task: Option<TaskIdentity>,
        /// The original Create ACK rejected this Task and no earlier send
        /// could already have put it in Worker custody.
        create_rejected_without_custody: bool,
        node_execution: NodeExecutionRef,
        operation_id: TaskOperationId,
        kind: OperationKind,
        rejection: novarocks_execution_types::operation::OperationResult<std::convert::Infallible>,
    },
    /// A settled local or rpc-ingress failure has no Worker receipt.
    DispatchRejected {
        kind: OperationKind,
        result: OperationDispatchResult,
    },
    /// A backend's status subscription settled somewhere resubscribing cannot
    /// repair, so this attempt has no observation of that backend left.
    ///
    NodeExecutionUnobservable {
        backend: WorkerProcessId,
        state: NodeExecutionObservationFailure,
    },
}

impl fmt::Display for TaskExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Execution(input) => formatter.write_str(input.detail.as_str()),
            Self::SplitAssignment(error) => write!(formatter, "split assignment failed: {error}"),
            Self::Workload(error) | Self::HostExecution(error) => {
                std::fmt::Display::fmt(error, formatter)
            }
            Self::RpcTransport(error) => {
                write!(formatter, "Task transport construction failed: {error}")
            }
            Self::Actor(error) => write!(
                formatter,
                "logical execution actor refused Task protocol work: {error}"
            ),
            Self::Schedule(detail) => write!(
                formatter,
                "static schedule is not schedulable as a task graph: {detail}"
            ),
            Self::Descriptor(error) => {
                write!(formatter, "task descriptor is not a legal value: {error}")
            }
            Self::Request(error) => write!(
                formatter,
                "task protocol request is not a legal value: {error}"
            ),
            Self::Capacity(bound) => write!(formatter, "task protocol capacity bound: {bound}"),
            Self::OperationDeadlineExpired {
                operation_id,
                kind,
                waited,
            } => write!(
                formatter,
                "{kind} operation {operation_id} waited {waited:?} in the coordinator queue and expired before transport acceptance"
            ),
            Self::PreReadyHeaderTransportUnknown { backend } => write!(
                formatter,
                "CreationHeader for backend {backend} exhausted its exact replay budget with unknown Worker outcomes"
            ),
            Self::PreReadyHeaderRejected {
                node_execution,
                operation_id,
                rejection,
                ..
            } => write!(
                formatter,
                "CreationHeader {operation_id} for node execution {node_execution:?} was rejected before ControlReady with {:?}",
                rejection.outcome()
            ),
            Self::UnknownOperation => {
                formatter.write_str("acknowledgement names an operation this owner did not send")
            }
            Self::MissingReceipt(kind) => {
                write!(formatter, "{kind} was accepted without its receipt")
            }
            Self::DomainReceipt(detail) => {
                write!(
                    formatter,
                    "task domain receipt does not settle its intent: {detail}"
                )
            }
            Self::Identity(mismatch) => write!(formatter, "task protocol receipt {mismatch}"),
            Self::DomainRegression {
                domain,
                token,
                conflict,
            } => {
                write!(
                    formatter,
                    "task domain update is not a progression: {conflict} (domain={domain} {token})"
                )
            }
            Self::EdgeAlreadyOpened(edge) => {
                write!(formatter, "exchange edge {edge} was already opened")
            }
            Self::Observation(observation) => {
                write!(formatter, "published status is not usable: {observation:?}")
            }
            Self::IllegalTaskTransition { from, to } => {
                write!(formatter, "task state {from} may not become {to}")
            }
            Self::OperationFailed {
                kind, rejection, ..
            } => match rejection.detail() {
                Some(detail) => write!(formatter, "{kind} failed closed: {detail}"),
                None => write!(
                    formatter,
                    "{kind} failed closed with {:?}",
                    rejection.outcome()
                ),
            },
            Self::DispatchRejected { kind, result } => {
                write!(
                    formatter,
                    "{kind} failed before a Worker receipt: {result:?}"
                )
            }
            Self::NodeExecutionUnobservable { backend, state } => write!(
                formatter,
                "node execution on worker {backend} is no longer observable: task status subscription {}",
                state.as_str()
            ),
        }
    }
}

impl std::error::Error for TaskExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Workload(error) | Self::HostExecution(error) => Some(error),
            Self::RpcTransport(error) => Some(error),
            Self::Actor(error) => Some(error),
            _ => None,
        }
    }
}

impl From<DescriptorError> for TaskExecutionError {
    fn from(error: DescriptorError) -> Self {
        Self::Descriptor(error)
    }
}

impl From<RequestError> for TaskExecutionError {
    fn from(error: RequestError) -> Self {
        Self::Request(error)
    }
}

impl From<IdentityMismatch> for TaskExecutionError {
    fn from(error: IdentityMismatch) -> Self {
        Self::Identity(error)
    }
}

impl From<CapacityBound> for TaskExecutionError {
    fn from(bound: CapacityBound) -> Self {
        Self::Capacity(bound)
    }
}

/// Project the already typed local failure without reconstructing its owner.
pub(crate) fn dispatch_rejection(
    acknowledgement: &crate::input::OperationReply,
    kind: OperationKind,
) -> TaskExecutionError {
    if let Some(input) = acknowledgement.local_failure() {
        return TaskExecutionError::Execution(input.clone());
    }
    if let Some(input) = acknowledgement.host_failure() {
        use crate::failure::HostFailureKind as K;
        return match input.kind {
            K::Workload => TaskExecutionError::Workload(*input),
            K::Execution => TaskExecutionError::HostExecution(*input),
            K::SplitAssignment => TaskExecutionError::SplitAssignment(*input),
            K::LogicalActor => TaskExecutionError::Actor(*input),
            K::RpcTransport => TaskExecutionError::RpcTransport(*input),
        };
    }
    TaskExecutionError::DispatchRejected {
        kind,
        result: acknowledgement.dispatch_result(),
    }
}
