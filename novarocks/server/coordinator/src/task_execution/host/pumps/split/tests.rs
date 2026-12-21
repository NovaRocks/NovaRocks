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

use super::*;
use crate::query_execution::connector_domain::PlanNodeAssignmentState;
use crate::query_execution::split_assignment::TaskUpdateTransportErrorKind;
use crate::wake::CountingWake;
use novarocks_connector_api::connector::ConnectorReadWireEncoder;
use novarocks_execution_types::{AttemptId, QueryId, StageId, TaskId};

/// A split source is never enumerated by these tests, so only the encoder
/// methods a terminal marker reaches may be reachable.
struct TerminalOnlyEncoder;

impl ConnectorReadWireEncoder for TerminalOnlyEncoder {
    fn owner(&self) -> &str {
        "split-delivery-test"
    }

    fn encode_relation_payload(
        &self,
        _relation: &novarocks_connector_api::connector::read_stack::ConnectorReadRelation,
    ) -> Result<
        novarocks_connector_types::ConnectorReadRelationPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never encode a relation")
    }

    fn encode_column_payload(
        &self,
        _column: &novarocks_connector_api::connector::read_stack::ConnectorReadColumnHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never encode a column")
    }

    fn encode_transaction_payload(
        &self,
        _transaction: &novarocks_connector_api::connector::read_stack::ConnectorReadTransactionHandle,
    ) -> Result<
        novarocks_connector_types::ConnectorEncodedPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never encode a transaction")
    }

    fn encode_split_payload(
        &self,
        _split: &novarocks_connector_api::connector::read_stack::ConnectorReadSplit,
    ) -> Result<
        novarocks_connector_types::ConnectorReadSplitPayload,
        novarocks_connector_types::ConnectorCodecError,
    > {
        unreachable!("split delivery tests never enumerate a split")
    }
}

fn fixture() -> (Arc<SplitDeliveryRecords>, AssignmentTarget, TaskIdentity) {
    let execution =
        QueryExecutionId::new(QueryId::new(41, 42), AttemptId::new(1).unwrap()).unwrap();
    let task = TaskIdentity::new(
        execution,
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let target = AssignmentTarget {
        worker_index: 0,
        task_key: UniqueId::new(1, 2),
    };
    let records = SplitDeliveryRecords::new(
        execution,
        BTreeMap::from([(target.task_key, task)]),
        Arc::new(CountingWake::default()),
    );
    (records, target, task)
}
fn request(target: &AssignmentTarget, node: i32) -> TaskSplitAssignments {
    let assignment = PlanNodeAssignmentState::new()
        .assign(node, vec![], true, Arc::new(TerminalOnlyEncoder))
        .unwrap();
    TaskSplitAssignments::new(target.task_key, vec![assignment])
}
fn publish(records: &SplitDeliveryRecords, pump: PayloadRef) -> SplitDeliveryRef {
    let original = records.next_unregistered().unwrap();
    records
        .register_payload(original.delivery, PayloadRef(NonZeroU64::new(17).unwrap()))
        .unwrap();
    let input = records.next_input(pump).unwrap().unwrap();
    assert!(
        matches!(input, ExecutorFact::PumpTaskUpdate { delivery, domains, .. }
        if delivery == original.delivery && domains.len() == 1)
    );
    records.input_published(original.delivery).unwrap();
    original.delivery
}
#[test]
fn unknown_reattaches_same_canonical_delivery_and_reports_exact_selected_queue_depth() {
    let (records, target, task) = fixture();
    let update = request(&target, 5);
    let ticket = records
        .begin(task.query_execution_id(), &target, &update)
        .unwrap();
    let pump = PayloadRef(NonZeroU64::new(11).unwrap());
    let delivery = publish(&records, pump);
    let operation = novarocks_execution_types::testkit::task_operation_id();
    records.operation_released(delivery, operation).unwrap();
    records
        .operation_settled(
            delivery,
            operation,
            SplitDeliverySettlement::Unknown("original transport outcome".into()),
        )
        .unwrap();
    let stop = SplitAssignmentStop::default();
    let observed = records.poll(ticket, &stop).unwrap().unwrap_err();
    assert_eq!(
        observed.kind(),
        TaskUpdateTransportErrorKind::RetryableNetwork
    );
    let same = records
        .begin(task.query_execution_id(), &target, &update)
        .unwrap();
    assert_eq!(same, ticket);
    assert!(records.next_input(pump).unwrap().is_none());
    records
        .operation_settled(
            delivery,
            operation,
            SplitDeliverySettlement::Accepted(Box::new([
                novarocks_attempt::split_delivery::AcceptedPlanNode {
                    plan_node_id: 5,
                    accepted_through_sequence: 29,
                    no_more_splits: true,
                    queued_splits: 7,
                },
            ])),
        )
        .unwrap();
    let result = records.poll(ticket, &stop).unwrap().unwrap();
    assert!(
        matches!(result, TaskUpdateOutcome::Accepted(nodes) if nodes.len()==1
        && nodes[0].plan_node_id == 5 && nodes[0].accepted_through_sequence == 29
        && nodes[0].no_more_splits && nodes[0].queued_splits == 7)
    );
    assert!(records.records.lock().unwrap().deliveries.is_empty());
}
#[test]
fn local_discard_resolves_the_original_ticket_without_a_fabricated_operation() {
    let (records, target, task) = fixture();
    let ticket = records
        .begin(task.query_execution_id(), &target, &request(&target, 5))
        .unwrap();
    let delivery = publish(&records, PayloadRef(NonZeroU64::new(11).unwrap()));
    records
        .admission_chosen(
            delivery,
            Some(SplitDeliverySettlement::DestinationFinished(
                "core selected original no-longer-needed input".into(),
            )),
        )
        .unwrap();
    let outcome = records
        .poll(ticket, &SplitAssignmentStop::default())
        .unwrap()
        .unwrap();
    assert!(matches!(
        outcome,
        TaskUpdateOutcome::DestinationFinished { .. }
    ));
    assert!(records.records.lock().unwrap().by_operation.is_empty());
}
#[test]
fn contrary_request_cannot_replace_the_original_canonical_payload() {
    let (records, target, task) = fixture();
    let original = request(&target, 5);
    let first = records
        .begin(task.query_execution_id(), &target, &original)
        .unwrap();
    let contrary = records
        .begin(task.query_execution_id(), &target, &request(&target, 6))
        .unwrap_err();
    assert_eq!(contrary.kind(), TaskUpdateTransportErrorKind::Fatal);
    assert_eq!(
        records
            .begin(task.query_execution_id(), &target, &original)
            .unwrap(),
        first
    );
    let records = records.records.lock().unwrap();
    assert_eq!(records.deliveries.len(), 1);
    assert_eq!(records.pending.len(), 1);
}

#[test]
fn selected_local_result_wakes_the_same_physical_runner_and_preserves_disposal() {
    let (records, target, task) = fixture();
    let runner_wake = Arc::new(CountingWake::default());
    records.install_runner_wake(runner_wake.clone()).unwrap();
    assert!(matches!(
        records.install_runner_wake(runner_wake.clone()),
        Err(SplitRecordError::DuplicateRunner)
    ));
    let ticket = records
        .begin(task.query_execution_id(), &target, &request(&target, 5))
        .unwrap();
    let delivery = publish(&records, PayloadRef(NonZeroU64::new(11).unwrap()));
    let before = runner_wake.count();
    records
        .admission_chosen(
            delivery,
            Some(SplitDeliverySettlement::Local("core discard".into())),
        )
        .unwrap();
    assert_eq!(runner_wake.count(), before + 1);
    assert!(
        records
            .poll(ticket, &SplitAssignmentStop::default())
            .unwrap()
            .is_err()
    );
    let retired = records.take_retired();
    assert_eq!(retired.len(), 1);
    assert_eq!(
        retired[0].payload,
        Some(PayloadRef(NonZeroU64::new(17).unwrap()))
    );
    assert!(retired[0].original.is::<Delivery>());
    assert!(records.take_retired().is_empty());
}

#[test]
fn split_queue_dequeue_catches_up_and_wakes_runner_without_an_rpc() {
    use novarocks_coordination_types::{StatusObservation, classify_observation};
    use novarocks_execution::connector::scan_queue::{
        ScheduledSplitFacts, SplitQueue, SplitQueueConfig,
    };
    use novarocks_execution_types::{PlanNodeId, TaskState, TaskStatus, TaskStatusVersion};
    use novarocks_rpc_codec::{
        FieldPath,
        status::{decode_task_status, encode_task_status},
    };
    struct Item(u64);
    impl ScheduledSplitFacts for Item {
        fn sequence_id(&self) -> u64 {
            self.0
        }
        fn plan_node_id(&self) -> i32 {
            7
        }
        fn retained_size_in_bytes(&self) -> u64 {
            30 << 20
        }
    }
    let (records, target, task) = fixture();
    let node = PlanNodeId::new(7).unwrap();
    let queue = SplitQueue::new(7, SplitQueueConfig::default());
    queue
        .offer_splits(7, vec![Item(1), Item(2), Item(3)], false)
        .unwrap();
    let snapshot = |version| {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(version).unwrap(),
            TaskState::Running,
            None,
            Default::default(),
        )
        .unwrap()
        .with_split_progress(Arc::from([queue.progress(node)]));
        decode_task_status(&encode_task_status(&status), FieldPath::root("status")).unwrap()
    };
    let adopt = |status: &TaskStatus| {
        records
            .adopt(TargetProgress {
                task: status.identity(),
                version: status.version(),
                queues: status.split_progress().clone(),
                terminal: status.is_terminal(),
                operation_limit: 64 << 20,
                update_wait: novarocks_execution_types::MaxWait::default_for(
                    novarocks_execution_types::OperationKind::UpdateTask,
                ),
            })
            .unwrap()
    };
    let before = snapshot(2);
    assert_eq!(
        classify_observation(task, None, &before),
        StatusObservation::Accept
    );
    adopt(&before);
    let wake = Arc::new(CountingWake::default());
    records.install_runner_wake(wake.clone()).unwrap();
    assert_eq!(
        records.progress(&target, 7).unwrap().queues[0].queued_bytes,
        90 << 20
    );
    let _ = queue.poll();
    let after = snapshot(9);
    assert_eq!(
        classify_observation(task, Some(&before), &after),
        StatusObservation::Accept
    );
    adopt(&after);
    adopt(&after);
    adopt(&before);
    assert_eq!(wake.count(), 1);
    let latest = records.progress(&target, 7).unwrap();
    assert_eq!(latest.queues[0].queued_bytes, 60 << 20);
    assert_eq!(latest.queues[0].dequeued_through, Some(1));
    records.close_external();
    adopt(&snapshot(11));
    assert!(records.progress(&target, 7).is_none());
    assert_eq!(wake.count(), 2);
}

// Progress is a local split control job. Without the original pump's Join
// custody the shared host attempts to bind it as an unrelated operation.
#[test]
fn split_progress_uses_the_original_pump_handoff() {
    use crate::control_runtime::transport_withdrawal::AttemptEffectEnvelope;
    use novarocks_attempt::effect::{AttemptEffect, EffectClass};
    use novarocks_coordination_types::AttemptActionId;
    use novarocks_execution_types::TaskStatusVersion;

    let (_, _, task) = fixture();
    let notice = AttemptEffectEnvelope::new(AttemptEffect {
        id: AttemptActionId::new(NonZeroU64::MIN),
        class: EffectClass::Business,
        body: EffectBody::PumpSplitProgress {
            pump: PayloadRef(NonZeroU64::MIN),
            task,
            version: TaskStatusVersion::new(1).unwrap(),
            queues: Arc::from([]),
            terminal: false,
            operation_limit: 1 << 20,
            update_wait: novarocks_execution_types::MaxWait::default_for(
                novarocks_execution_types::OperationKind::UpdateTask,
            ),
        },
    });
    assert!(notice.is_pump_call());
    assert!(notice.uses_join_custody());
    assert!(notice.handoff().is_none());
}

#[test]
fn late_reply_after_stop_only_retires_the_original_delivery() {
    let (records, target, task) = fixture();
    let update = request(&target, 5);
    let ticket = records
        .begin(task.query_execution_id(), &target, &update)
        .unwrap();
    let pump = PayloadRef(NonZeroU64::new(11).unwrap());
    let delivery = publish(&records, pump);
    let operation = novarocks_execution_types::testkit::task_operation_id();
    records.operation_released(delivery, operation).unwrap();

    let stop = SplitAssignmentStop::default();
    stop.stop();
    records.close_external();
    records
        .operation_settled(
            delivery,
            operation,
            SplitDeliverySettlement::Accepted(Box::new([
                novarocks_attempt::split_delivery::AcceptedPlanNode {
                    plan_node_id: 5,
                    accepted_through_sequence: 0,
                    no_more_splits: true,
                    queued_splits: 0,
                },
            ])),
        )
        .unwrap();
    assert_eq!(
        records.poll(ticket, &stop).unwrap().unwrap_err().kind(),
        TaskUpdateTransportErrorKind::Closed
    );
    assert!(records.next_input(pump).unwrap().is_none());
    assert!(
        records
            .begin(task.query_execution_id(), &target, &update)
            .is_err()
    );
    assert!(records.take_remaining_after_close().is_some());
    assert!(records.take_remaining_after_close().is_none());
}
