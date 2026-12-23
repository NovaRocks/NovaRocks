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

//! Observe the internal ticket, wake and payload lifetime across handoffs.

use super::fixtures::{Desk, PUMP, payload};
use crate::query_execution::split_assignment::{
    AcceptedPlanNode, SplitAssignmentStop, TaskUpdateOutcome, TaskUpdateTransport,
    TaskUpdateTransportErrorKind,
};
use novarocks_attempt::{
    effect::EffectBody, input::SplitDeliveryRef,
    split_delivery::SplitDeliverySettlement as Settlement,
};
use novarocks_execution_types::{TaskOperationId, testkit::task_operation_id};

fn release(delivery: SplitDeliveryRef, operation: TaskOperationId) -> EffectBody {
    EffectBody::PumpOperationReleased {
        pump: PUMP,
        delivery,
        operation,
    }
}

fn settle(
    delivery: SplitDeliveryRef,
    operation: TaskOperationId,
    settlement: Settlement,
) -> EffectBody {
    EffectBody::PumpOperationSettled {
        pump: PUMP,
        delivery,
        operation,
        settlement,
    }
}

fn admission(delivery: SplitDeliveryRef, settlement: Option<Settlement>) -> EffectBody {
    EffectBody::PumpUpdateAdmitted {
        pump: PUMP,
        delivery,
        settlement,
    }
}

#[test]
fn unknown_keeps_the_original_ticket_and_operation_until_the_selected_receipt() {
    let mut f = Desk::new();
    let stop = SplitAssignmentStop::default();
    let ticket = f.begin(0, 5).unwrap();
    let delivery = f.bind(0, payload(17));
    let operation = task_operation_id();
    f.desk.apply_notice(&admission(delivery, None)).unwrap();
    f.desk.apply_notice(&release(delivery, operation)).unwrap();
    f.desk
        .apply_notice(&settle(
            delivery,
            operation,
            Settlement::Unknown("lost".into()),
        ))
        .unwrap();
    assert_eq!(f.desk.poll(ticket, &stop), None);
    assert_eq!(f.begin(0, 5).unwrap(), ticket);
    assert!(f.events.is_empty());
    let receipt = AcceptedPlanNode {
        plan_node_id: 5,
        accepted_through_sequence: 29,
        no_more_splits: true,
        no_demand: false,
    };
    assert!(
        f.desk
            .apply_notice(&settle(
                delivery,
                task_operation_id(),
                Settlement::Accepted(receipt)
            ))
            .is_err()
    );
    assert!(f.desk.poll(ticket, &stop).is_none());
    f.desk
        .apply_notice(&settle(delivery, operation, Settlement::Accepted(receipt)))
        .unwrap();
    assert_eq!(
        f.desk.poll(ticket, &stop),
        Some(Ok(TaskUpdateOutcome::Accepted(receipt)))
    );
    f.expect_retired(payload(17));
    assert!(f.events.is_empty());
}

#[test]
fn tasks_can_hold_one_delivery_each_and_resolve_independently() {
    let mut f = Desk::new();
    let stop = SplitAssignmentStop::default();
    let a = f.begin(0, 5).unwrap();
    let b = f.begin(1, 7).unwrap();
    assert_ne!(a, b);
    assert_eq!(
        f.begin(0, 6).unwrap_err().kind(),
        TaskUpdateTransportErrorKind::Fatal
    );
    assert_eq!(f.begin(0, 5).unwrap(), a);
    let first = f.bind(0, payload(17));
    let second = f.bind(1, payload(18));
    assert_eq!((first.0.get(), second.0.get()), (a.0, b.0));
    assert!(f.events.is_empty());

    f.desk
        .apply_notice(&admission(
            second,
            Some(Settlement::DestinationFinished("closed".into())),
        ))
        .unwrap();
    assert_eq!(
        f.desk.poll(b, &stop),
        Some(Ok(TaskUpdateOutcome::DestinationFinished {
            detail: "closed".into()
        }))
    );
    f.expect_retired(payload(18));
    assert!(f.desk.poll(a, &stop).is_none());
    let before = f.wake.count();
    f.desk
        .apply_notice(&admission(
            first,
            Some(Settlement::Local("core discard".into())),
        ))
        .unwrap();
    assert_eq!(f.wake.count(), before + 1);
    let error = f.desk.poll(a, &stop).unwrap().unwrap_err();
    assert_eq!(error.kind(), TaskUpdateTransportErrorKind::Fatal);
    assert_eq!(error.detail(), "core discard");
    f.expect_retired(payload(17));
    assert!(f.events.is_empty());
}

#[test]
fn late_notifications_after_stop_do_not_reopen_the_scheduler() {
    let mut f = Desk::new();
    let ticket = f.begin(0, 5).unwrap();
    let delivery = f.bind(0, payload(17));
    let operation = task_operation_id();
    f.desk.apply_notice(&release(delivery, operation)).unwrap();
    let stop = SplitAssignmentStop::default();
    stop.stop();
    f.desk.stop_notices();
    f.desk
        .apply_notice(&settle(
            delivery,
            operation,
            Settlement::Local("late".into()),
        ))
        .unwrap();
    assert_eq!(
        f.desk.poll(ticket, &stop).unwrap().unwrap_err().kind(),
        TaskUpdateTransportErrorKind::Closed
    );
    f.desk.close();
    f.desk.apply_notice(&admission(delivery, None)).unwrap();
    f.desk.apply_notice(&release(delivery, operation)).unwrap();
    f.desk
        .apply_notice(&settle(
            delivery,
            operation,
            Settlement::Unknown("late".into()),
        ))
        .unwrap();
    assert_eq!(
        f.begin(0, 5).unwrap_err().kind(),
        TaskUpdateTransportErrorKind::Closed
    );
    assert!(f.events.is_empty());
    assert_eq!(f.wake.count(), 0);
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
    use std::sync::Arc;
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
    let f = Desk::new();
    let task = f.tasks[0];
    let target = &f.targets[0];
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
        f.desk
            .apply_notice(&EffectBody::PumpSplitProgress {
                pump: PUMP,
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
    let first = f.wake.count();
    assert_eq!(
        f.desk.progress(target, 7).unwrap().queues[0].queued_bytes,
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
    assert_eq!(f.wake.count(), first + 1);
    let latest = f.desk.progress(target, 7).unwrap();
    assert_eq!(latest.queues[0].queued_bytes, 60 << 20);
    assert_eq!(latest.queues[0].dequeued_through, Some(1));
    f.desk.close();
    adopt(&snapshot(11));
    assert!(f.desk.progress(target, 7).is_none());
    assert_eq!(f.wake.count(), first + 1);
}
