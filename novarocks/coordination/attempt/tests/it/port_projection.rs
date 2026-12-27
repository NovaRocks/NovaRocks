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

//! Passive projection contracts. Inputs are explicit immutable values; no host work runs.

use novarocks_attempt::{
    error::TaskExecutionError,
    failure::{AttemptFailure, HostFailureRef},
    port_projection::{
        FailureProjectionError, operation_failure_fact, operation_failure_input,
        project_attempt_message, project_failure,
    },
};
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination_types::{
    ExecutionFailureInput, ExecutionFailureSite, IdSeed, OperationIds, QueryFailureReason,
    TASK_PROTOCOL_IDENTITY_MISMATCH_REASON,
};
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId, StageId, TaskId};
use novarocks_execution_types::{
    NodeExecutionRef, OperationKind, OperationOutcome, SafeDetail, TaskIdentity, TaskOperationId,
    failure::{FailureClass, FailureFact, FailureProjection},
    operation::OperationResult,
};
use std::num::NonZeroU64;

fn operation(seed: u128) -> TaskOperationId {
    OperationIds::new(IdSeed::new(seed, 100)).issue()
}
fn backend(seed: u128) -> WorkerProcessId {
    WorkerProcessId::try_from_bytes(operation(seed).to_bytes()).unwrap()
}
fn node_execution() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(0x7a5c, 6), AttemptId::new(1).unwrap()).unwrap(),
        CoordinatorProcessId::try_from_bytes(operation(700).to_bytes()).unwrap(),
        backend(1),
    )
}

#[test]
fn projection_keeps_the_original_establish_or_create_refusal() {
    let original = node_execution();
    let operation_id = operation(100);
    let rejection = OperationResult::Verdict {
        outcome: OperationOutcome::IdentityMismatch,
        detail: Some(SafeDetail::truncating("original worker refusal")),
        acknowledgement: None,
    };
    let task = TaskIdentity::new(
        original.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        original.worker_process_id(),
    );
    for (kind, refused) in [
        (
            OperationKind::CreationHeader,
            TaskExecutionError::PreReadyHeaderRejected {
                prior_unknown: false,
                node_execution: original,
                operation_id,
                rejection: rejection.clone(),
            },
        ),
        (
            OperationKind::CreateTask,
            TaskExecutionError::OperationFailed {
                task: Some(task),
                create_rejected_without_custody: false,
                node_execution: original,
                operation_id,
                kind: OperationKind::CreateTask,
                rejection: rejection.clone(),
            },
        ),
    ] {
        let refusal = AttemptFailure::TaskProtocol(Box::new(refused));
        let actual = project_failure(&refusal, &mut |_| None).unwrap();
        assert_eq!(
            actual.input().site(),
            novarocks_coordination_types::ExecutionFailureSite::Operation {
                node_execution: original,
                operation_id,
                kind
            }
        );
        assert_eq!(actual.input().detail().as_str(), "original worker refusal");
        assert_eq!(
            actual.input().fact().reason(),
            TASK_PROTOCOL_IDENTITY_MISMATCH_REASON
        );
    }
}

#[test]
fn attempt_owner_failure_and_worker_owner_failure_keep_distinct_original_facts() {
    let attempt = project_failure(&AttemptFailure::OwnerFailed, &mut |_| None).unwrap();
    assert_eq!(attempt.input().fact().class(), FailureClass::Unexpected);
    assert_eq!(
        attempt.input().fact(),
        QueryFailureReason::BackendFuturePanicked.failure_fact()
    );
    assert_eq!(attempt.input().detail().as_str(), "Attempt Core failed");
    let worker = operation_failure_input(
        node_execution(),
        operation(100),
        OperationKind::ReleaseNodeExecution,
        &OperationResult::Verdict {
            outcome: OperationOutcome::OwnerFailed,
            detail: None,
            acknowledgement: None,
        },
    );
    assert_eq!(worker.fact().class(), FailureClass::Invariant);
    assert_ne!(worker.fact(), attempt.input().fact());
    assert_eq!(
        worker.detail().as_str(),
        "ReleaseNodeExecution returned OwnerFailed"
    );
    assert_eq!(
        worker.site(),
        ExecutionFailureSite::Operation {
            node_execution: node_execution(),
            operation_id: operation(100),
            kind: OperationKind::ReleaseNodeExecution
        }
    );
}

#[test]
fn an_unexplained_result_end_keeps_its_public_kind_detail_and_root() {
    use novarocks_attempt::failure::{AttemptFailureSite, ProtocolFailure};
    let node = node_execution();
    let root = TaskIdentity::new(
        node.query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        node.worker_process_id(),
    );
    let detail = "the Worker released the query result before it was fully read";
    let failure =
        AttemptFailure::TaskProtocol(Box::new(TaskExecutionError::Execution(ProtocolFailure {
            fact: QueryFailureReason::ResultProtocol.failure_fact(),
            detail: SafeDetail::truncating(detail),
            site: AttemptFailureSite::RootRead { root },
        })));
    let projected = project_failure(&failure, &mut |_| None).unwrap();
    assert_eq!(
        projected.input(),
        &ExecutionFailureInput::new(
            QueryFailureReason::ResultProtocol.failure_fact(),
            SafeDetail::truncating(detail),
            ExecutionFailureSite::RootRead { root },
        )
    );
}

#[test]
fn host_projection_requires_the_exact_original_reference_without_reclassification() {
    use novarocks_attempt::failure::{AttemptFailureSite, HostFailureKind, HostProjectedFailure};
    use novarocks_coordination_types::AttemptFailureClass;
    let reference = HostFailureRef(NonZeroU64::new(7).unwrap());
    let original = ExecutionFailureInput::new(
        QueryFailureReason::TransportCapacity.failure_fact(),
        SafeDetail::truncating("original host resource failure"),
        ExecutionFailureSite::Coordinator,
    );
    let failure = AttemptFailure::Host(HostProjectedFailure {
        original: reference,
        kind: HostFailureKind::Workload,
        class: AttemptFailureClass::ResourceGovernance,
        site: AttemptFailureSite::Attempt,
    });
    assert_eq!(
        project_failure(&failure, &mut |_| None),
        Err(FailureProjectionError::MissingOriginalHostFailure(
            reference
        ))
    );
    let projected = project_failure(&failure, &mut |requested| {
        (requested == reference).then(|| original.clone())
    })
    .unwrap();
    assert_eq!(projected.input(), &original);
}

#[test]
fn wait_verdict_in_a_terminal_error_branch_remains_an_invariant() {
    let fact = operation_failure_fact(OperationOutcome::NotReady);
    assert_eq!(fact.class(), FailureClass::Invariant);
    assert!(fact.resource().is_none());
}
use novarocks_attempt::port_output::{AttemptToLogical, AttemptToLogicalBody};
use novarocks_coordination_types::{
    AttemptActivationIdentity, ExecutionFailure, SelectedTaskTermination, logical_port as lp,
};
use novarocks_execution_types::{
    NodeExecutionReceipt, NodeExecutionState, TaskFailure, TerminationDetail,
};
fn identity() -> (AttemptActivationIdentity, NodeExecutionRef, TaskOperationId) {
    let p = node_execution();
    (
        AttemptActivationIdentity::from_parts(72, p.query_execution_id(), 9),
        p,
        operation(9000),
    )
}
fn roundtrip_failure(original: ExecutionFailure) {
    let (a, _, _) = identity();
    let message = lp::LogicalToAttempt {
        activation: a,
        body: lp::LogicalToAttemptBody::Stop {
            reason: novarocks_coordination_types::AttemptStopReason::LogicalExecutionFailed,
            failure: original.clone(),
        },
    };
    let novarocks_attempt::input::AttemptInput::Port(projected) =
        novarocks_attempt::input::AttemptInput::Port(message)
    else {
        unreachable!()
    };
    let novarocks_coordination_types::LogicalToAttemptBody::Stop { failure, .. } = projected.body
    else {
        unreachable!()
    };
    assert_eq!(
        project_failure(&AttemptFailure::Logical(failure.clone()), &mut |_| panic!(
            "passive logical cause must not mint or resolve a HostRef"
        ))
        .unwrap(),
        original
    );
    let returned = AttemptToLogical {
        activation: a,
        body: AttemptToLogicalBody::AttemptTerminal(
            novarocks_attempt::port_output::AttemptTerminal::Failed(AttemptFailure::Logical(
                failure,
            )),
        ),
    };
    let passive =
        project_attempt_message(&returned, &mut |_| panic!("original passive failure")).unwrap();
    assert_eq!(passive.activation, a);
    assert!(
        matches!(passive.body,lp::AttemptToLogicalBody::AttemptTerminal(lp::AttemptTerminal::Failed(actual))if actual==original)
    );
}
#[test]
fn logical_selected_task_input_roundtrips_without_host_reference_or_fact_downgrade() {
    let (a, p, _) = identity();
    let task = TaskIdentity::new(
        a.execution(),
        novarocks_execution_types::StageId::new(1).unwrap(),
        novarocks_execution_types::TaskId::new(1).unwrap(),
        p.worker_process_id(),
    );
    let selected = SelectedTaskTermination::new(
        task,
        TerminationDetail::Failed(TaskFailure::new(
            QueryFailureReason::ResultProtocol.failure_fact(),
            SafeDetail::truncating("original selected Task data-plane contract cause"),
        )),
    );
    let original = ExecutionFailureInput::from_selected_task(&selected).unwrap();
    assert!(matches!(original.site(),ExecutionFailureSite::Task{identity,..}if identity==task));
    roundtrip_failure(ExecutionFailure::from_input(original));
}
#[test]
fn logical_identity_refusal_roundtrips_with_same_definitive_input() {
    let (_, p, op) = identity();
    let input = ExecutionFailureInput::new(
        FailureFact::new(
            novarocks_execution_types::failure::FailureClass::Invariant,
            novarocks_coordination_types::TASK_PROTOCOL_IDENTITY_MISMATCH_REASON,
        ),
        SafeDetail::truncating("original CreateTask identity mismatch"),
        ExecutionFailureSite::Operation {
            node_execution: p,
            operation_id: op,
            kind: OperationKind::CreateTask,
        },
    );
    let original = ExecutionFailure::from_input(input);
    roundtrip_failure(original);
}
#[test]
fn authoritative_root_projection_retains_complete_selected_task_beside_original_status() {
    let (a, p, _) = identity();
    let task = TaskIdentity::new(
        a.execution(),
        novarocks_execution_types::StageId::new(1).unwrap(),
        novarocks_execution_types::TaskId::new(1).unwrap(),
        p.worker_process_id(),
    );
    let selected = SelectedTaskTermination::new(
        task,
        TerminationDetail::Failed(TaskFailure::new(
            QueryFailureReason::ResultProtocol.failure_fact(),
            SafeDetail::truncating("selected root producer cause"),
        )),
    );
    let status = novarocks_execution_types::TaskStatus::try_new(
        task,
        novarocks_execution_types::TaskStatusVersion::new(4).unwrap(),
        novarocks_execution_types::TaskState::Failed,
        Some(selected.detail().clone()),
        novarocks_execution_types::TaskOutputFacts::new(false),
    )
    .unwrap();
    let original = Box::new(novarocks_coordination_types::AttemptRootProjection {
        status,
        failure: novarocks_coordination_types::AttemptRootFailure::Authoritative(selected),
    });
    let message = AttemptToLogical {
        activation: a,
        body: AttemptToLogicalBody::RootStatus(original.clone()),
    };
    let actual = project_attempt_message(&message, &mut |_| {
        panic!("selected task has no host reference")
    })
    .unwrap();
    assert!(
        matches!(actual.body,lp::AttemptToLogicalBody::RootStatus(projected)if projected==original)
    );
}

#[test]
fn both_methods_require_a_consistent_original_close_decision() {
    use novarocks_attempt::port_projection::worker_closure;
    use novarocks_execution_types::{
        AbortCause,
        NodeExecutionState::{Aborting, Releasing, TerminalRetained},
        OperationKind::{AbortNodeExecution as Abort, ReleaseNodeExecution as Release},
        OperationOutcome::{Accepted, NodeExecutionTerminalReceipt as Replay},
    };
    let (_, node, _) = identity();
    let first = Some(AbortCause::PeerTaskFailed);
    for (kind, outcome, state, cause, valid) in [
        (Release, Accepted, Releasing, None, true),
        (Release, Replay, Aborting, first, true),
        (Release, Replay, TerminalRetained, first, true),
        (
            Release,
            OperationOutcome::Gone,
            NodeExecutionState::Gone,
            None,
            true,
        ),
        (Abort, Replay, Releasing, None, true),
        (Abort, Accepted, Releasing, None, false),
        (Abort, Accepted, Aborting, None, false),
        (Abort, Accepted, TerminalRetained, None, false),
        (Release, Accepted, Aborting, first, false),
        (Release, Replay, Aborting, None, false),
        (Release, Replay, Releasing, first, false),
        (Release, Accepted, TerminalRetained, None, false),
        (
            Abort,
            OperationOutcome::Gone,
            TerminalRetained,
            first,
            false,
        ),
        (Release, Replay, NodeExecutionState::Gone, None, false),
        (
            Release,
            OperationOutcome::OwnerFailed,
            Releasing,
            None,
            false,
        ),
        (Abort, OperationOutcome::Idempotent, Aborting, first, false),
    ] {
        let receipt = NodeExecutionReceipt::new(node, state).with_termination_cause(cause);
        assert_eq!(
            worker_closure(kind, node, outcome, &receipt).is_ok(),
            valid,
            "{kind:?} {outcome:?} {receipt:?}"
        );
    }
}
