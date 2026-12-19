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

//! Check private input projection at the original task boundary.

use super::super::*;
use novarocks_attempt::error::TaskExecutionError as ProtocolError;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_execution_types::{
    SafeDetail,
    failure::{
        FailureClass, FailureFact, FailureReason, ResourceDimension, ResourceFacts, ResourceScope,
        domain,
    },
    operation::{DomainFailureOutcome, OperationDomainFailure, OperationResult},
};
use novarocks_query::execution_error::{ExecutionFailureSite, QueryFailureReason};
fn projected(
    error: novarocks_attempt::error::TaskExecutionError,
) -> novarocks_coordination_types::ExecutionFailureInput {
    let original = novarocks_attempt::failure::AttemptFailure::TaskProtocol(Box::new(error));
    novarocks_attempt::port_projection::project_failure(&original, &mut |_| None)
        .expect("original protocol failure")
        .input()
        .clone()
}

fn node_execution() -> NodeExecutionRef {
    use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(51, 52), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

#[test]
fn split_source_failures_preserve_the_original_neutral_input_including_resource_facts() {
    use crate::query_execution::split_assignment::{ScanNodeKey, SplitAssignmentSchedulerError};
    use novarocks_query::api::AttemptPreparationFailure;
    use novarocks_query::execution_error::ExecutionFailureInput;

    let fact = FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::CONNECTOR, std::num::NonZeroU16::new(30).unwrap()),
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Request),
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Positions,
        requested: Some(2),
        required_growth: None,
        limit: Some(1),
        live: Some(1),
        committed: None,
    });
    let detail = SafeDetail::truncating("original split source failure fact");
    let original =
        ExecutionFailureInput::new(fact, detail.clone(), ExecutionFailureSite::Coordinator);
    for split_error in [
        SplitAssignmentSchedulerError::SourceClose {
            scan: ScanNodeKey::new(1, 7),
            fact,
            detail: detail.clone(),
        },
        SplitAssignmentSchedulerError::SourceEnumeration {
            scan: ScanNodeKey::new(1, 7),
            fact,
            detail: detail.clone(),
        },
    ] {
        let projected = TaskExecutionError::SplitAssignment(split_error).preparation_input();
        assert_eq!(projected, original);
        assert_ne!(
            projected.fact(),
            QueryFailureReason::SplitAssignmentFailed.failure_fact()
        );
        let failure = AttemptPreparationFailure::from_input(projected);
        assert_eq!(failure.input(), &original);
        assert_eq!(failure.error().execution_failure(), Some(&original));
        assert_eq!(
            failure.class(),
            novarocks_coordination_types::AttemptFailureClass::ResourceGovernance
        );
    }
}

#[test]
fn plain_split_failures_are_distinct_nonrecoverable_facts_with_fixed_safe_detail() {
    use crate::query_execution::connector_domain::SplitAssignmentError;
    use crate::query_execution::split_assignment::{
        AssignmentTarget, ScanNodeKey, SplitAssignmentSchedulerError,
    };
    use novarocks_query::api::AttemptPreparationFailure;

    let scan = ScanNodeKey::new(1, 7);
    let target = AssignmentTarget {
        worker_index: 0,
        task_key: novarocks_cluster_types::UniqueId::new(11, 12),
    };
    let raw = "BackendLost: private connector token must never be a recovery signal";
    for error in [
        SplitAssignmentSchedulerError::Closed,
        SplitAssignmentSchedulerError::DeliveryInProgress,
        SplitAssignmentSchedulerError::NoAdmittedTask { scan },
        SplitAssignmentSchedulerError::Assignment(SplitAssignmentError::AlreadyTerminal {
            plan_node_id: 7,
        }),
        SplitAssignmentSchedulerError::Transport {
            target: target.clone(),
            detail: raw.to_owned(),
        },
        SplitAssignmentSchedulerError::Rejected {
            target,
            reason: raw.to_owned(),
            detail: raw.to_owned(),
        },
        SplitAssignmentSchedulerError::SplitSource {
            scan: Some(scan),
            detail: raw.to_owned(),
        },
    ] {
        let input = TaskExecutionError::SplitAssignment(error).preparation_input();
        assert_eq!(
            input.fact(),
            QueryFailureReason::SplitAssignmentFailed.failure_fact()
        );
        assert_eq!(input.fact().reason().code(), 176);
        assert_ne!(
            input.fact().reason(),
            QueryFailureReason::BackendLost.failure_fact().reason()
        );
        assert_eq!(
            input.detail().as_str(),
            "split assignment could not deliver the frozen input"
        );
        assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
        let failure = AttemptPreparationFailure::from_input(input.clone());
        assert_eq!(
            failure.class(),
            novarocks_coordination_types::AttemptFailureClass::ExecutionFailure
        );
        assert_eq!(failure.error().execution_failure(), Some(&input));
        assert!(!failure.error().message().contains(raw));
    }
}

#[test]
fn domain_operation_keeps_original_fact_detail_and_exact_operation_identity() {
    let node_execution = node_execution();
    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let fact = FailureFact::new(
        FailureClass::Resource,
        FailureReason::new(domain::WORKER, std::num::NonZeroU16::new(30).unwrap()),
    )
    .with_resource(ResourceFacts {
        request_scope: Some(ResourceScope::Task),
        constraint_scope: Some(ResourceScope::Process),
        dimension: ResourceDimension::Positions,
        requested: Some(4),
        required_growth: None,
        limit: Some(3),
        live: Some(3),
        committed: None,
    });
    let detail = SafeDetail::truncating("original Worker failure 申请位置");
    let input = projected(ProtocolError::OperationFailed {
        task: None,
        create_rejected_without_custody: false,
        node_execution,
        operation_id,
        kind: OperationKind::CreateTask,
        rejection: OperationResult::DomainFailure {
            outcome: DomainFailureOutcome::InvalidStateOrRequest,
            failure: OperationDomainFailure::new(fact, detail.clone()),
        },
    });
    assert_eq!(input.fact(), fact);
    assert_eq!(input.detail(), &detail);
    assert_eq!(
        input.site(),
        ExecutionFailureSite::Operation {
            node_execution,
            operation_id,
            kind: OperationKind::CreateTask
        }
    );
}
#[test]
fn header_rejection_keeps_request_node_execution_and_operation_without_fake_task_phase() {
    let node_execution = node_execution();
    let operation_id = novarocks_execution_types::testkit::task_operation_id();
    let input = projected(ProtocolError::PreReadyHeaderRejected {
        prior_unknown: false,
        node_execution,
        operation_id,
        rejection: OperationResult::Verdict {
            outcome: OperationOutcome::IdentityMismatch,
            detail: None,
            acknowledgement: None,
        },
    });
    assert_eq!(
        input.site(),
        ExecutionFailureSite::Operation {
            node_execution,
            operation_id,
            kind: OperationKind::CreationHeader
        }
    );
    assert_eq!(input.fact().reason().code(), 15);
}
#[test]
fn owner_failure_is_an_invariant_with_no_process_recovery_qualification() {
    use novarocks_coordination_types::AttemptFailureClass;
    let input = projected(ProtocolError::OperationFailed {
        task: None,
        create_rejected_without_custody: false,
        node_execution: node_execution(),
        operation_id: novarocks_execution_types::testkit::task_operation_id(),
        kind: OperationKind::ReleaseNodeExecution,
        rejection: OperationResult::Verdict {
            outcome: OperationOutcome::OwnerFailed,
            detail: None,
            acknowledgement: None,
        },
    });
    assert_eq!(input.fact().class(), FailureClass::Invariant);
    assert_eq!(input.fact().reason().code(), 28);
    assert_eq!(
        input.attempt_class(),
        AttemptFailureClass::ContractViolation
    );
}

#[test]
fn ordinary_resource_verdict_is_a_protocol_fact_without_fabricated_resource_measurements() {
    let input = projected(ProtocolError::OperationFailed {
        task: None,
        create_rejected_without_custody: false,
        node_execution: node_execution(),
        operation_id: novarocks_execution_types::testkit::task_operation_id(),
        kind: OperationKind::CreateTask,
        rejection: OperationResult::Verdict {
            outcome: OperationOutcome::ResourceExhausted,
            detail: Some(SafeDetail::truncating("capacity")),
            acknowledgement: None,
        },
    });
    assert_eq!(input.fact().class(), FailureClass::Resource);
    assert_eq!(input.fact().reason().code(), 25);
    assert!(input.fact().resource().is_none());
}
#[test]
fn wait_verdict_in_a_terminal_error_branch_is_an_invariant_not_a_resource_failure() {
    let outcome = OperationOutcome::NotReady;
    let input = projected(ProtocolError::OperationFailed {
        task: None,
        create_rejected_without_custody: false,
        node_execution: node_execution(),
        operation_id: novarocks_execution_types::testkit::task_operation_id(),
        kind: OperationKind::CreateTask,
        rejection: OperationResult::Verdict {
            outcome,
            detail: None,
            acknowledgement: None,
        },
    });
    assert_eq!(input.fact().class(), FailureClass::Invariant);
    assert_eq!(input.fact().reason().code(), 26);
    assert!(input.fact().resource().is_none());
}
#[test]
fn only_original_covered_connection_loss_reports_exact_backend_loss() {
    use novarocks_coordination_types::AttemptFailureClass;
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let actual = TaskExecutionError::NodeExecutionUnobservable {
        backend,
        state: NodeExecutionObservationFailure::ConnectionLost,
    }
    .preparation_input();
    assert_eq!(
        actual.fact(),
        QueryFailureReason::BackendLost.failure_fact()
    );
    assert_eq!(
        actual.site(),
        ExecutionFailureSite::Backend { process: backend }
    );
    assert_eq!(
        actual.attempt_class(),
        AttemptFailureClass::ExecutionFailure
    );
    for state in ["budget_exhausted", "rejected", "connection_lost"] {
        let unknown = TaskExecutionError::NodeExecutionUnobservable {
            backend,
            state: NodeExecutionObservationFailure::Transport(state),
        }
        .preparation_input();
        assert_eq!(
            unknown.fact(),
            QueryFailureReason::ObservationLost.failure_fact()
        );
        assert_eq!(
            unknown.attempt_class(),
            AttemptFailureClass::ExecutionFailure
        );
    }
}

#[test]
fn unknown_header_and_expired_local_operation_do_not_invent_backend_loss() {
    let backend = novarocks_cluster_types::testkit::worker_process_id();
    let unknown = projected(ProtocolError::PreReadyHeaderTransportUnknown { backend });
    assert_eq!(
        unknown.fact(),
        QueryFailureReason::ObservationLost.failure_fact()
    );
    assert_eq!(
        unknown.site(),
        ExecutionFailureSite::Backend { process: backend }
    );
    let expired = projected(ProtocolError::OperationDeadlineExpired {
        operation_id: novarocks_execution_types::testkit::task_operation_id(),
        kind: OperationKind::CreateTask,
        waited: Duration::from_millis(5),
    });
    assert_eq!(
        expired.fact(),
        QueryFailureReason::TransportDeadline.failure_fact()
    );
    assert_ne!(
        unknown.fact().reason(),
        QueryFailureReason::BackendLost.failure_fact().reason()
    );
    assert_ne!(
        expired.fact().reason(),
        QueryFailureReason::BackendLost.failure_fact().reason()
    );
}
#[test]
fn existing_typed_domain_conflict_keeps_its_own_projection() {
    let conflict = DomainConflict::AfterSeal;
    let input = projected(ProtocolError::DomainRegression {
        domain: "splits",
        token: "7".to_owned(),
        conflict,
    });
    assert_eq!(input.fact(), conflict.failure_fact());
    assert_eq!(input.site(), ExecutionFailureSite::Coordinator);
}
