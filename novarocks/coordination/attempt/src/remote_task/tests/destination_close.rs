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

//! Exact update replay, owner failure and late closing facts share one Task.

use super::*;
use crate::input::{LocalDispatchResult, OperationReplyResult};
use novarocks_execution_types::DomainVersion;
use novarocks_execution_types::{StageId, TaskId};
use std::sync::Arc;
struct TestIds {
    operations: OperationIds,
}
fn identity(task: u32, backend: novarocks_cluster_types::WorkerProcessId) -> TaskIdentity {
    TaskIdentity::new(
        crate::test_support::remote(1)
            .identity()
            .query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(task).unwrap(),
        backend,
    )
}
fn producer_with_two_destinations() -> (
    RemoteTask,
    ExchangeEdgeId,
    TaskIdentity,
    TaskIdentity,
    TestIds,
) {
    let mut producer = crate::test_support::remote(1);
    let backend = producer.identity.worker_process_id();
    let target = identity(2, backend);
    let sibling = identity(3, backend);
    let edge = ExchangeEdgeId::new(1).unwrap();
    producer.domains = TaskDomainIntentTracker::new([], [edge])
        .with_exchange_destinations([(edge, target), (edge, sibling)]);
    producer.creation = CreationReplay::Settled;
    producer.state = RemoteTaskState::Created;
    producer.create_ownership_proven = true;
    producer.status = Some(TaskStatus::created(producer.identity).with_installed());
    (
        producer,
        edge,
        target,
        sibling,
        TestIds {
            operations: OperationIds::new(crate::ids::IdSeed::new(1000, 100)),
        },
    )
}
fn enqueue(
    producer: &mut RemoteTask,
    ids: &mut TestIds,
    update: TaskDomainUpdate,
) -> Result<UpdateAdmission, TaskExecutionError> {
    producer.enqueue_update(ids.operations.issue(), update)
}
fn worker_receipt(
    operation_id: TaskOperationId,
    kind: OperationKind,
    outcome: OperationOutcome,
    payload: AckPayload,
) -> OperationAcknowledgement {
    OperationAcknowledgement {
        operation_id,
        kind,
        result: OperationReplyResult::Worker(
            novarocks_execution_types::operation::OperationResult::Verdict {
                outcome,
                detail: None,
                acknowledgement: Some(payload),
            },
        ),
    }
}
fn transport_unknown(
    operation_id: TaskOperationId,
    kind: OperationKind,
) -> OperationAcknowledgement {
    OperationAcknowledgement {
        operation_id,
        kind,
        result: OperationReplyResult::Local {
            result: LocalDispatchResult::TransportUnknown,
            failure: None,
            protocol_failure: None,
            detail: None,
        },
    }
}
#[test]
fn rejected_create_keeps_custody_and_consumes_the_in_flight_operation_once() {
    for owned in [true, false] {
        let (mut task, _, _, _, _ids) = producer_with_two_destinations();
        let operation = task.create_envelope.operation_id();
        task.create_in_flight = Some(operation);
        task.create_ownership_proven = owned;
        let ack = worker_receipt(
            operation,
            OperationKind::CreateTask,
            OperationOutcome::IdentityMismatch,
            AckPayload::None,
        );
        task.on_create_ack(&ack).unwrap();
        assert_eq!(task.create_ownership_proven(), owned);
        assert!(task.on_create_ack(&ack).is_err());
    }
}

#[test]
fn destination_close_rejects_nonmembers_and_versions_each_exact_member() {
    let (mut producer, edge, target, sibling, mut ids) = producer_with_two_destinations();
    let outsider = identity(4, target.worker_process_id());
    let invalid = producer.prepare_destination_close(edge, outsider).unwrap();
    assert!(matches!(
        enqueue(&mut producer, &mut ids, invalid),
        Err(TaskExecutionError::DomainRegression {
            conflict: DomainConflict::UnknownMember,
            ..
        })
    ));

    let first = producer.prepare_destination_close(edge, target).unwrap();
    assert!(matches!(
        first,
        TaskDomainUpdate::CloseExchangeDestination {
            version: DomainVersion::FIRST,
            destination,
            ..
        } if destination == target
    ));
    assert!(matches!(
        enqueue(&mut producer, &mut ids, first),
        Ok(UpdateAdmission::Queued)
    ));
    let second = producer.prepare_destination_close(edge, sibling).unwrap();
    assert!(matches!(
        second,
        TaskDomainUpdate::CloseExchangeDestination { version, destination, .. }
            if version.get() == 2 && destination == sibling
    ));
    assert!(matches!(
        enqueue(&mut producer, &mut ids, second),
        Ok(UpdateAdmission::Queued)
    ));
}

#[test]
fn owner_failed_create_stops_replay_without_synthesizing_terminal_status() {
    let (mut producer, _, _, _, _ids) = producer_with_two_destinations();
    producer.state = RemoteTaskState::Creating;
    producer.status = None;
    producer.create_ownership_proven = false;
    let operation_id = producer.create_envelope.operation_id();
    producer.create_in_flight = Some(operation_id);
    assert_eq!(
        producer
            .on_create_ack(&worker_receipt(
                operation_id,
                OperationKind::CreateTask,
                OperationOutcome::OwnerFailed,
                AckPayload::None
            ),)
            .unwrap(),
        CreateSettlement::FailedClosed(OperationOutcome::OwnerFailed)
    );
    assert!(producer.may_contribute());
    assert!(!producer.is_terminal());
    assert!(producer.terminal_report().is_none());
    assert!(!producer.create_pending());
    assert!(producer.creation_size().is_none());
    assert!(producer.awaiting_terminal_status);
}

#[test]
fn owner_failed_update_and_cancel_preserve_the_last_real_status() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    let before = producer.status.clone();
    let close = producer.prepare_destination_close(edge, target).unwrap();
    enqueue(&mut producer, &mut ids, close).unwrap();
    let intent = producer.next_update_intent().unwrap().unwrap();
    assert_eq!(
        producer
            .on_update_ack(&worker_receipt(
                intent.operation_id(),
                OperationKind::UpdateTask,
                OperationOutcome::OwnerFailed,
                AckPayload::None,
            ))
            .unwrap(),
        UpdateSettlement::FailedClosed(OperationOutcome::OwnerFailed)
    );
    assert!(!producer.is_terminal());
    assert!(producer.terminal_report().is_none());
    assert_eq!(producer.status, before);
    assert!(producer.next_update_intent().unwrap().is_none());

    let (mut producer, _, _, _, mut ids) = producer_with_two_destinations();
    let before = producer.status.clone();
    let cancel = producer
        .cancel_intent(CancelReason::UpstreamNoLongerNeeded, &mut ids.operations)
        .unwrap();
    assert!(matches!(
        producer.on_cancel_ack(&worker_receipt(
            cancel.operation_id(),
            OperationKind::CancelTask,
            OperationOutcome::OwnerFailed,
            AckPayload::None,
        )),
        Err(TaskExecutionError::OperationFailed { .. })
    ));
    assert!(!producer.is_terminal());
    assert!(producer.terminal_report().is_none());
    assert_eq!(producer.status, before);
}

#[test]
fn destination_close_transport_unknown_replays_the_same_passive_update() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    let close = producer.prepare_destination_close(edge, target).unwrap();
    enqueue(&mut producer, &mut ids, close).unwrap();
    let first = producer.next_update_intent().unwrap().unwrap();
    let OperationIntent::UpdateTask {
        envelope: first_envelope,
        domains: first_domains,
        ..
    } = first
    else {
        panic!("destination close is a task update");
    };
    assert_eq!(
        producer
            .on_update_ack(&transport_unknown(
                first_envelope.operation_id(),
                OperationKind::UpdateTask,
            ))
            .unwrap(),
        UpdateSettlement::RetryExactRequest
    );
    let replay = producer.next_update_intent().unwrap().unwrap();
    let OperationIntent::UpdateTask {
        envelope: replay_envelope,
        domains: replay_domains,
        ..
    } = replay
    else {
        panic!("replay remains a task update");
    };
    let mut busy = transport_unknown(first_envelope.operation_id(), OperationKind::UpdateTask);
    let OperationReplyResult::Local { result, .. } = &mut busy.result else {
        unreachable!()
    };
    *result =
        LocalDispatchResult::IngressRejected(crate::operation::IngressRejection::WaitingCapacity);
    assert_eq!(
        producer.on_update_ack(&busy).unwrap(),
        UpdateSettlement::RetryExactRequest
    );
    let OperationIntent::UpdateTask {
        envelope, domains, ..
    } = producer.next_update_intent().unwrap().unwrap()
    else {
        unreachable!()
    };
    assert_eq!(first_envelope.operation_id(), envelope.operation_id());
    assert!(Arc::ptr_eq(&first_domains, &domains));
    // The pure carrier preserves its original immutable domain allocation.
    // Actual RPC request custody is verified by its own executor tests.
    assert!(Arc::ptr_eq(&first_domains, &replay_domains));
    assert_eq!(
        first_envelope.operation_id(),
        replay_envelope.operation_id()
    );
}

#[test]
fn normal_stand_down_discards_unknown_ordinary_update_before_exact_close() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    let open = producer.prepare_edge_open(edge).unwrap();
    enqueue(&mut producer, &mut ids, open).unwrap();
    let ordinary = producer.next_update_intent().unwrap().unwrap();
    producer.begin_normal_stand_down();
    let close = producer.prepare_destination_close(edge, target).unwrap();
    enqueue(&mut producer, &mut ids, close).unwrap();
    assert_eq!(
        producer
            .on_update_ack(&transport_unknown(
                ordinary.operation_id(),
                OperationKind::UpdateTask,
            ))
            .unwrap(),
        UpdateSettlement::DiscardedAfterNormalStandDown
    );
    let next = producer.next_update_intent().unwrap().unwrap();
    let OperationIntent::UpdateTask { domains, .. } = next else {
        panic!("the exact close follows the obsolete ordinary update");
    };
    assert!(matches!(
        domains.as_ref(),
        [TaskDomainUpdate::CloseExchangeDestination { destination, .. }] if *destination == target
    ));
}

#[test]
fn destination_close_uses_control_lane_but_waits_for_update_order() {
    let (mut producer, edge, target, _, mut ids) = producer_with_two_destinations();
    let close = producer.prepare_destination_close(edge, target).unwrap();
    enqueue(&mut producer, &mut ids, close).unwrap();
    let frozen = producer.next_update_intent().unwrap().unwrap();
    assert!(frozen.requires_control_progress());
    assert_eq!(frozen.lane(), crate::config::DispatchLane::Control);
    assert!(
        producer.next_update_intent().unwrap().is_none(),
        "control priority does not bypass the Task's single in-flight Update"
    );

    let (mut ordinary_producer, edge, _, _, mut ordinary_ids) = producer_with_two_destinations();
    let open = ordinary_producer.prepare_edge_open(edge).unwrap();
    enqueue(&mut ordinary_producer, &mut ordinary_ids, open).unwrap();
    let ordinary_frozen = ordinary_producer.next_update_intent().unwrap().unwrap();
    assert!(!ordinary_frozen.requires_control_progress());
}
