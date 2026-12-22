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

//! Pure projection from attempt-owned failure facts to shared passive values.

use crate::{
    error::{NodeExecutionObservationFailure, TaskExecutionError as ProtocolError},
    failure::{AttemptFailure, AttemptFailureSite, HostFailureRef, ProtocolFailure},
    operation::OperationDispatchResult,
};
use novarocks_coordination_types::{
    ExecutionFailure as ProjectedAttemptFailure, ExecutionFailureInput, ExecutionFailureSite,
    QueryFailureReason,
};
use novarocks_execution_types::{
    NodeExecutionRef, OperationKind, OperationOutcome, SafeDetail, TaskOperationId,
    failure::{FailureFact, FailureProjection},
    operation::OperationResult,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum FailureProjectionError {
    MissingOriginalHostFailure(HostFailureRef),
    MissingSelectedTaskCause,
    InvalidReplacement,
}

/// Canonical typed Worker verdict projection, shared with the original host boundary.
pub fn operation_failure_fact(outcome: OperationOutcome) -> FailureFact {
    TaskProtocolFailureReason::terminal_verdict(outcome).failure_fact()
}

/// Preserve the producer fact, safe detail and exact original operation identity.
pub fn operation_failure_input(
    node_execution: NodeExecutionRef,
    operation_id: TaskOperationId,
    kind: OperationKind,
    rejection: &OperationResult<std::convert::Infallible>,
) -> ExecutionFailureInput {
    let site = ExecutionFailureSite::Operation {
        node_execution,
        operation_id,
        kind,
    };
    match rejection {
        OperationResult::DomainFailure { failure, .. } => {
            ExecutionFailureInput::new(failure.fact(), failure.detail().clone(), site)
        }
        OperationResult::Verdict {
            outcome, detail, ..
        } => ExecutionFailureInput::new(
            operation_failure_fact(*outcome),
            detail
                .clone()
                .unwrap_or_else(|| SafeDetail::truncating(&format!("{kind} returned {outcome:?}"))),
            site,
        ),
    }
}

pub fn project_failure(
    failure: &AttemptFailure,
    resolve_host: &mut impl FnMut(HostFailureRef) -> Option<ExecutionFailureInput>,
) -> Result<ProjectedAttemptFailure, FailureProjectionError> {
    let input = match failure {
        AttemptFailure::Logical(original) => return Ok(original.clone()),
        AttemptFailure::OwnerFailed => owner_failure(),
        AttemptFailure::Protocol(original) => protocol_failure(original),
        AttemptFailure::TaskProtocol(original) => project_task_failure(original, resolve_host)?,
        AttemptFailure::Host(original) => resolve_host(original.original).ok_or(
            FailureProjectionError::MissingOriginalHostFailure(original.original),
        )?,
        AttemptFailure::SelectedTask(original) => {
            ExecutionFailureInput::from_selected_task(original)
                .ok_or(FailureProjectionError::MissingSelectedTaskCause)?
        }
        AttemptFailure::BackendReplaced {
            original,
            replacement,
        } => {
            if original == replacement {
                return Err(FailureProjectionError::InvalidReplacement);
            }
            failure_input(
                QueryFailureReason::BackendLost,
                "the frozen pre-ready backend process was replaced",
                ExecutionFailureSite::Backend { process: *original },
            )
        }
    };
    Ok(ProjectedAttemptFailure::from_input(input))
}

fn project_task_failure(
    original: &ProtocolError,
    resolve_host: &mut impl FnMut(HostFailureRef) -> Option<ExecutionFailureInput>,
) -> Result<ExecutionFailureInput, FailureProjectionError> {
    use ProtocolError as E;
    const DETAIL: &str = "coordinator task protocol could not continue";
    let input = match original {
        E::Workload(host)
        | E::HostExecution(host)
        | E::SplitAssignment(host)
        | E::Actor(host)
        | E::RpcTransport(host) => resolve_host(host.original).ok_or(
            FailureProjectionError::MissingOriginalHostFailure(host.original),
        )?,
        E::Execution(original) => protocol_failure(original),
        E::PreReadyHeaderRejected {
            node_execution,
            operation_id,
            rejection,
            ..
        } => operation_failure_input(
            *node_execution,
            *operation_id,
            OperationKind::CreationHeader,
            rejection,
        ),
        E::OperationFailed {
            node_execution,
            operation_id,
            kind,
            rejection,
            ..
        } => operation_failure_input(*node_execution, *operation_id, *kind, rejection),
        E::Descriptor(error) => ExecutionFailureInput::new(
            error.failure_fact(),
            SafeDetail::truncating("task descriptor violates its frozen contract"),
            ExecutionFailureSite::Coordinator,
        ),
        E::Request(error) => ExecutionFailureInput::new(
            error.failure_fact(),
            SafeDetail::truncating("task operation request violates its frozen contract"),
            ExecutionFailureSite::Coordinator,
        ),
        E::DomainRegression { conflict, .. } => ExecutionFailureInput::new(
            conflict.failure_fact(),
            SafeDetail::truncating(DETAIL),
            ExecutionFailureSite::Coordinator,
        ),
        E::Capacity(bound) => ExecutionFailureInput::new(
            bound.failure_fact(),
            SafeDetail::truncating("coordinator task protocol capacity bound was exceeded"),
            ExecutionFailureSite::Coordinator,
        ),
        E::PreReadyHeaderTransportUnknown { backend }
        | E::NodeExecutionUnobservable {
            backend,
            state: NodeExecutionObservationFailure::Transport(_),
        } => failure_input(
            QueryFailureReason::ObservationLost,
            DETAIL,
            ExecutionFailureSite::Backend { process: *backend },
        ),
        E::NodeExecutionUnobservable {
            backend,
            state: NodeExecutionObservationFailure::ConnectionLost,
        } => failure_input(
            QueryFailureReason::BackendLost,
            DETAIL,
            ExecutionFailureSite::Backend { process: *backend },
        ),
        E::OperationDeadlineExpired { .. } => failure_input(
            QueryFailureReason::TransportDeadline,
            DETAIL,
            ExecutionFailureSite::Coordinator,
        ),
        E::DispatchRejected {
            result: OperationDispatchResult::TransportUnknown,
            ..
        } => failure_input(
            QueryFailureReason::ObservationLost,
            DETAIL,
            ExecutionFailureSite::Coordinator,
        ),
        E::DispatchRejected {
            result: OperationDispatchResult::IngressRejected(_),
            ..
        } => failure_input(
            QueryFailureReason::TransportCapacity,
            DETAIL,
            ExecutionFailureSite::Coordinator,
        ),
        E::DispatchRejected {
            result: OperationDispatchResult::WorkerReceipt(receipt),
            ..
        } => ExecutionFailureInput::new(
            operation_failure_fact(receipt.outcome()),
            SafeDetail::truncating(DETAIL),
            ExecutionFailureSite::Coordinator,
        ),
        E::Schedule(_)
        | E::UnknownOperation
        | E::MissingReceipt(_)
        | E::DomainReceipt(_)
        | E::Identity(_)
        | E::EdgeAlreadyOpened(_)
        | E::Observation(_)
        | E::IllegalTaskTransition { .. }
        | E::NodeExecutionUnobservable {
            state: NodeExecutionObservationFailure::IdentityViolation(_),
            ..
        }
        | E::DispatchRejected {
            result:
                OperationDispatchResult::DefinitelyUnsent
                | OperationDispatchResult::NonWorkerRejected
                | OperationDispatchResult::UnclassifiedRejection
                | OperationDispatchResult::ApplyReplyContractViolation,
            ..
        } => failure_input(
            QueryFailureReason::PreparationProtocol,
            DETAIL,
            ExecutionFailureSite::Coordinator,
        ),
    };
    Ok(input)
}

fn protocol_failure(original: &ProtocolFailure) -> ExecutionFailureInput {
    use AttemptFailureSite as S;
    let site = match original.site {
        S::Attempt => ExecutionFailureSite::Coordinator,
        S::NodeExecution(node_execution) => ExecutionFailureSite::Backend {
            process: node_execution.worker_process_id(),
        },
        S::Task { identity, phase } => ExecutionFailureSite::Task { identity, phase },
        S::TaskControl { identity } => ExecutionFailureSite::TaskControl { identity },
        S::RootRead { root } => ExecutionFailureSite::RootRead { root },
        S::Backend { process } => ExecutionFailureSite::Backend { process },
        S::Operation {
            node_execution,
            operation_id,
            kind,
        } => ExecutionFailureSite::Operation {
            node_execution,
            operation_id,
            kind,
        },
    };
    ExecutionFailureInput::new(original.fact, original.detail.clone(), site)
}

pub fn failure_input(
    reason: QueryFailureReason,
    detail: &str,
    site: ExecutionFailureSite,
) -> ExecutionFailureInput {
    ExecutionFailureInput::new(reason.failure_fact(), SafeDetail::truncating(detail), site)
}

pub fn owner_failure() -> ExecutionFailureInput {
    failure_input(
        QueryFailureReason::BackendFuturePanicked,
        "Attempt Core failed",
        ExecutionFailureSite::Coordinator,
    )
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TaskProtocolFailureReason {
    OwnerFailed,
    OperationTimedOut,
    IdentityMismatch,
    NodeExecutionNotEstablished,
    NodeExecutionConflict,
    DomainConflict,
    NodeExecutionTerminalReceipt,
    InvalidStateOrRequest,
    TerminalRejected,
    Gone,
    ResourceExhausted,
    ReplyCapacityExceeded,
    NonterminalVerdictAtFailure,
}
impl TaskProtocolFailureReason {
    fn terminal_verdict(outcome: OperationOutcome) -> Self {
        match outcome {
            OperationOutcome::OwnerFailed => Self::OwnerFailed,
            OperationOutcome::OperationTimedOut => Self::OperationTimedOut,
            OperationOutcome::IdentityMismatch => Self::IdentityMismatch,
            OperationOutcome::NodeExecutionNotEstablished => Self::NodeExecutionNotEstablished,
            OperationOutcome::NodeExecutionConflict => Self::NodeExecutionConflict,
            OperationOutcome::DomainConflict => Self::DomainConflict,
            OperationOutcome::NodeExecutionTerminalReceipt => Self::NodeExecutionTerminalReceipt,
            OperationOutcome::InvalidStateOrRequest => Self::InvalidStateOrRequest,
            OperationOutcome::TerminalRejected => Self::TerminalRejected,
            OperationOutcome::Gone => Self::Gone,
            OperationOutcome::ResourceExhausted => Self::ResourceExhausted,
            OperationOutcome::ReplyCapacityExceeded => Self::ReplyCapacityExceeded,
            // These are success/wait facts, not failure authors. Reaching a
            // terminal-only error branch is a local protocol invariant;
            // it cannot manufacture Resource, Task acceptance or BackendLost.
            OperationOutcome::Accepted
            | OperationOutcome::Idempotent
            | OperationOutcome::NotReady => Self::NonterminalVerdictAtFailure,
        }
    }
}
impl novarocks_execution_types::failure::FailureProjection for TaskProtocolFailureReason {
    fn failure_fact(&self) -> novarocks_execution_types::failure::FailureFact {
        use novarocks_execution_types::failure::{
            FailureClass, FailureFact, FailureReason, domain,
        };
        let (class, code) = match self {
            Self::OwnerFailed => (FailureClass::Invariant, 28),
            Self::OperationTimedOut => (FailureClass::Dependency, 14),
            Self::IdentityMismatch => {
                return FailureFact::new(
                    FailureClass::Invariant,
                    novarocks_coordination_types::TASK_PROTOCOL_IDENTITY_MISMATCH_REASON,
                );
            }
            Self::NodeExecutionNotEstablished => (FailureClass::Invariant, 17),
            Self::NodeExecutionConflict => (FailureClass::Invariant, 18),
            Self::DomainConflict => (FailureClass::Invariant, 19),
            Self::NodeExecutionTerminalReceipt => (FailureClass::Control, 21),
            Self::InvalidStateOrRequest => (FailureClass::Invariant, 22),
            Self::TerminalRejected => (FailureClass::Control, 23),
            Self::Gone => (FailureClass::Control, 24),
            Self::ResourceExhausted => (FailureClass::Resource, 25),
            Self::ReplyCapacityExceeded => (FailureClass::Resource, 29),
            Self::NonterminalVerdictAtFailure => (FailureClass::Invariant, 26),
        };
        FailureFact::new(
            class,
            FailureReason::new(domain::QUERY, std::num::NonZeroU16::new(code).unwrap()),
        )
    }
}

/// The same protocol reason author preserves a locally refused operation's
/// fact without claiming that a Worker sent a receipt.
pub fn local_protocol_refusal(
    kind: OperationKind,
    outcome: OperationOutcome,
) -> novarocks_coordination_types::ExecutionFailureInput {
    use novarocks_coordination_types::{ExecutionFailureInput, ExecutionFailureSite};
    use novarocks_execution_types::{SafeDetail, failure::FailureProjection};
    ExecutionFailureInput::new(
        TaskProtocolFailureReason::terminal_verdict(outcome).failure_fact(),
        SafeDetail::truncating(&format!("{kind} returned {outcome:?}")),
        ExecutionFailureSite::Coordinator,
    )
}

/// A projection of one canonical Worker acknowledgement, with its original
/// physical send generation. This value conveys no transport or issue authority.
#[derive(Clone, Debug)]
pub struct AbortReceiptFact {
    pub generation: novarocks_coordination_types::AttemptActionId,
    pub operation_id: TaskOperationId,
    pub kind: OperationKind,
    pub outcome: OperationOutcome,
    pub receipt: Option<novarocks_execution_types::NodeExecutionReceipt>,
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AbortProjectionError {
    NotAbortSettlement,
    MissingOriginalReceipt,
    WrongReceiptGeneration,
    WrongOperation,
    WrongKind,
    WrongOutcome,
    MissingNodeExecutionReceipt,
    WrongNodeExecution,
    NonClosingReceipt,
    NonClosingOutcome,
    UnexpectedReceiptGeneration,
}
/// Only the original closing Worker receipt supplies isolation evidence.
/// The caller binds operation and generation to the original request before
/// interpreting this payload. A cross-method replay reports the winning branch.
pub fn worker_closure(
    kind: OperationKind,
    node: NodeExecutionRef,
    outcome: OperationOutcome,
    receipt: &novarocks_execution_types::NodeExecutionReceipt,
) -> Result<novarocks_coordination_types::logical_port::WorkerClosure, AbortProjectionError> {
    use novarocks_coordination_types::logical_port::WorkerClosure as Closure;
    use novarocks_execution_types::{
        NodeExecutionState as State,
        OperationKind::{AbortNodeExecution as Abort, ReleaseNodeExecution as Release},
        OperationOutcome::{Accepted, Gone, NodeExecutionTerminalReceipt as Replay},
    };
    if !matches!(kind, Abort | Release) {
        return Err(AbortProjectionError::WrongKind);
    }
    if receipt.node_execution() != node {
        return Err(AbortProjectionError::WrongNodeExecution);
    }
    if !receipt.domains().is_empty() {
        return Err(AbortProjectionError::NonClosingReceipt);
    }
    match (kind, outcome, receipt.state(), receipt.termination_cause()) {
        (Release, Accepted, State::Releasing, None) | (_, Replay, State::Releasing, None) => {
            Ok(Closure::Releasing)
        }
        (Abort, Accepted, State::Aborting, Some(reason))
        | (_, Replay, State::Aborting, Some(reason)) => Ok(Closure::Aborting(reason)),
        (Abort, Accepted, State::TerminalRetained, Some(reason)) => {
            Ok(Closure::TerminalRetained(Some(reason)))
        }
        (_, Replay, State::TerminalRetained, reason) => Ok(Closure::TerminalRetained(reason)),
        (_, Gone, State::Gone, reason) => Ok(Closure::Gone(reason)),
        (_, Accepted | Replay | Gone, _, _) => Err(AbortProjectionError::NonClosingReceipt),
        _ => Err(AbortProjectionError::NonClosingOutcome),
    }
}

pub fn project_abort_settlement(
    message: &crate::port_output::AttemptToLogical<AttemptFailure>,
    resolve: &mut impl FnMut(
        NodeExecutionRef,
        TaskOperationId,
        novarocks_coordination_types::AttemptActionId,
    ) -> Option<AbortReceiptFact>,
) -> Result<novarocks_coordination_types::logical_port::AttemptToLogicalBody, AbortProjectionError>
{
    use crate::port_output::{AbortIssueSettlement as In, AttemptToLogicalBody as Body};
    use novarocks_coordination_types::logical_port::{
        AbortIssueSettlement as Out, AttemptToLogicalBody as Projected,
    };
    let Body::AbortSettlement {
        abort_action,
        receipt_generation,
        node_execution,
        operation_id,
        settlement,
        ..
    } = &message.body
    else {
        return Err(AbortProjectionError::NotAbortSettlement);
    };
    let settlement = match settlement {
        In::Worker(outcome) => {
            let generation =
                receipt_generation.ok_or(AbortProjectionError::MissingOriginalReceipt)?;
            let original = resolve(*node_execution, *operation_id, generation)
                .ok_or(AbortProjectionError::MissingOriginalReceipt)?;
            if original.generation != generation {
                return Err(AbortProjectionError::WrongReceiptGeneration);
            }
            if original.operation_id != *operation_id {
                return Err(AbortProjectionError::WrongOperation);
            }
            if original.kind != OperationKind::AbortNodeExecution {
                return Err(AbortProjectionError::WrongKind);
            }
            if original.outcome != *outcome {
                return Err(AbortProjectionError::WrongOutcome);
            }
            let receipt = original
                .receipt
                .as_ref()
                .ok_or(AbortProjectionError::MissingNodeExecutionReceipt)?;
            Out::Worker {
                outcome: *outcome,
                closure: worker_closure(original.kind, *node_execution, *outcome, receipt)?,
            }
        }
        original => {
            if receipt_generation.is_some() {
                return Err(AbortProjectionError::UnexpectedReceiptGeneration);
            }
            match original {
                In::DefinitelyUnsent => Out::DefinitelyUnsent,
                In::TransportUnknown => Out::TransportUnknown,
                In::FailedClosed => Out::FailedClosed,
                In::Worker(_) => unreachable!(),
            }
        }
    };
    Ok(Projected::AbortSettlement {
        abort_action: *abort_action,
        node_execution: *node_execution,
        operation_id: *operation_id,
        settlement,
    })
}
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PortProjectionError {
    Failure(FailureProjectionError),
    Abort(AbortProjectionError),
}
impl std::fmt::Display for PortProjectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "original attempt port projection rejected: {self:?}")
    }
}
impl std::error::Error for PortProjectionError {}
/// Total passive outbound projection. Rich original lookups remain in the host.
pub fn project_attempt_message(
    message: &crate::port_output::AttemptToLogical<AttemptFailure>,
    resolve_host: &mut impl FnMut(HostFailureRef) -> Option<ExecutionFailureInput>,
    resolve_abort: &mut impl FnMut(
        NodeExecutionRef,
        TaskOperationId,
        novarocks_coordination_types::AttemptActionId,
    ) -> Option<AbortReceiptFact>,
) -> Result<novarocks_coordination_types::logical_port::AttemptToLogical, PortProjectionError> {
    use crate::port_output::{AttemptTerminal as Terminal, AttemptToLogicalBody as In};
    use novarocks_coordination_types::logical_port as lp;
    let mut failure = |original: &AttemptFailure| {
        project_failure(original, resolve_host).map_err(PortProjectionError::Failure)
    };
    let body = match &message.body {
        In::HeaderDispatch {
            send,
            node_execution,
            operation_id,
            settlement,
        } => lp::AttemptToLogicalBody::HeaderDispatch {
            send: *send,
            node_execution: *node_execution,
            operation_id: *operation_id,
            settlement: *settlement,
        },
        In::AbortSettlement { .. } => {
            project_abort_settlement(message, resolve_abort).map_err(PortProjectionError::Abort)?
        }
        In::DiagnosticsPublished => lp::AttemptToLogicalBody::DiagnosticsPublished,
        In::RootStatus(original) => lp::AttemptToLogicalBody::RootStatus(original.clone()),
        In::SealResult { token, result } => lp::AttemptToLogicalBody::SealResult {
            token: *token,
            result: match result {
                Ok(original) => Ok(original.clone()),
                Err(original) => Err(failure(original)?),
            },
        },
        In::TerminalControlResult { token, result } => {
            lp::AttemptToLogicalBody::TerminalControlResult {
                token: *token,
                result: match result {
                    Ok(()) => Ok(()),
                    Err(original) => Err(failure(original)?),
                },
            }
        }
        In::AttemptTerminal(original) => {
            lp::AttemptToLogicalBody::AttemptTerminal(match original {
                Terminal::Completed => lp::AttemptTerminal::Completed,
                Terminal::Failed(original) => lp::AttemptTerminal::Failed(failure(original)?),
                Terminal::Stopped {
                    reason,
                    failure: original,
                } => lp::AttemptTerminal::Stopped {
                    reason: *reason,
                    failure: failure(original)?,
                },
            })
        }
        In::AttemptLost {
            failure: original,
            unknown_node_executions,
            unresolved_actions,
        } => lp::AttemptToLogicalBody::AttemptLost {
            failure: failure(original)?,
            unknown_node_executions: unknown_node_executions.clone(),
            unresolved_actions: unresolved_actions.clone(),
        },
        In::ConvergenceProgress {
            local_exited,
            closure,
            lifecycle_runtime_filters,
        } => lp::AttemptToLogicalBody::ConvergenceProgress {
            local_exited: *local_exited,
            closure: closure.clone(),
            lifecycle_runtime_filters: lifecycle_runtime_filters.clone(),
        },
    };
    Ok(lp::AttemptToLogical {
        activation: message.activation,
        action: message.action,
        body,
    })
}
