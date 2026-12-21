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

//! Original split admission at the AP owner; no physical transport proof.

use super::*;
use crate::input::{AckPayload, OperationReplyResult};
use novarocks_execution_types::{
    DomainProgression, PlanNodeSplitReceipt, SplitOffer, SplitSequence, SplitWatermark,
    TaskDomainReceipt, UpdateTaskReceipt, operation::OperationResult,
};

#[test]
fn a_terminal_marker_after_the_original_task_took_its_splits_is_admitted() {
    let node = PlanNodeId::new(7).unwrap();
    let mut execution = many_tasks_with_split_node(1, Some(node));
    let task = identity(&execution, 1);
    execution
        .apply_published(
            &TaskStatus::try_new(
                task,
                TaskStatusVersion::new(2).unwrap(),
                TaskState::Running,
                None,
                TaskOutputFacts::default(),
            )
            .unwrap()
            .with_split_progress(crate::test_support::installed_queue(node, false)),
            &mut StatusReport::default(),
        )
        .unwrap();
    let first = SplitSequence::new(1).unwrap();
    let mut watermark = SplitWatermark::empty();
    let mut operations = BTreeSet::new();
    for (index, no_more) in [false, true, false].into_iter().enumerate() {
        let payload = PayloadRef(NonZeroU64::new(100 + index as u64).unwrap());
        let offer = SplitOffer::batch(first, first, no_more).unwrap();
        let (operation, disposition) = execution
            .enqueue(
                task,
                TaskDomainIntent::SplitAssignment {
                    node,
                    offer,
                    payload,
                    queued_bytes: 16,
                },
            )
            .unwrap();
        assert_eq!(disposition, UpdateAdmission::Queued);
        assert!(operations.insert(operation));
        let batch = execution.next_intents(task).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].operation_id(), operation);
        assert!(execution.next_intents(task).unwrap().is_empty());
        watermark = watermark.apply_batch(first, no_more);
        let reply = OperationAcknowledgement {
            operation_id: operation,
            kind: OperationKind::UpdateTask,
            result: OperationReplyResult::Worker(OperationResult::Verdict {
                outcome: novarocks_execution_types::OperationOutcome::Accepted,
                detail: None,
                acknowledgement: Some(AckPayload::Update(UpdateTaskReceipt::new(
                    task,
                    vec![TaskDomainReceipt::SplitAssignment {
                        nodes: vec![
                            PlanNodeSplitReceipt::new(node, watermark).with_queued_splits(0),
                        ],
                        progression: if index == 2 {
                            DomainProgression::Idempotent
                        } else {
                            DomainProgression::Apply
                        },
                    }],
                ))),
            }),
        };
        execution
            .acknowledge_task_reply(task.stage_id(), task.task_id(), &reply, false)
            .unwrap();
        assert!(execution.next_intents(task).unwrap().is_empty());
        assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 0);
        let crate::split_delivery::SplitDeliverySettlement::Accepted(nodes) =
            crate::split_delivery::settle(&reply)
        else {
            panic!("the exact original accepted split receipt")
        };
        assert_eq!(nodes[0].plan_node_id, node.get());
        assert_eq!(nodes[0].accepted_through_sequence, first.get());
        assert_eq!(nodes[0].no_more_splits, index != 0);
        assert_eq!(nodes[0].queued_splits, 0);
    }
    assert_eq!(operations.len(), 3);
    assert!(execution.failure_cause().is_none());
}

#[test]
fn original_preparing_split_observes_canceling_two_then_canceled_three_without_new_admission() {
    let node = PlanNodeId::new(7).unwrap();
    let mut execution = many_tasks_with_split_node(1, Some(node));
    let task = identity(&execution, 1);
    let payload = PayloadRef(NonZeroU64::new(101).unwrap());
    let sequence = SplitSequence::new(1).unwrap();
    let update = TaskDomainIntent::SplitAssignment {
        node,
        offer: SplitOffer::batch(sequence, sequence, false).unwrap(),
        payload,
        queued_bytes: 16,
    };
    let (_, admission) = execution.enqueue(task, update.clone()).unwrap();
    assert_eq!(admission, UpdateAdmission::Queued);
    assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 1);
    for (version, state) in [(2, TaskState::Canceling), (3, TaskState::Canceled)] {
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(version).unwrap(),
            state,
            Some(TerminationDetail::Canceled(
                CancelReason::UpstreamNoLongerNeeded,
            )),
            TaskOutputFacts::default(),
        )
        .unwrap()
        .with_split_progress(crate::test_support::installed_queue(
            node,
            state == TaskState::Canceled,
        ));
        let mut report = StatusReport::default();
        execution.apply_published(&status, &mut report).unwrap();
        assert_eq!(report.accepted, 1);
        let held = execution.task(task.task_id()).unwrap();
        assert_eq!(held.status(), Some(&status));
        assert_eq!(held.task_state(), state);
        assert_eq!(
            held.status().map(TaskStatus::version),
            Some(status.version())
        );
        assert!(execution.next_intents(task).unwrap().is_empty());
    }
    let held = execution.task(task.task_id()).unwrap();
    assert!(held.is_terminal());
    assert_eq!(held.pending_updates(), 0);
    assert_eq!(held.discarded_updates(), 1);
    let (_, admission) = execution.enqueue(task, update).unwrap();
    assert_eq!(admission, UpdateAdmission::DiscardedNoLongerNeeded);
    assert!(execution.next_intents(task).unwrap().is_empty());
}
#[test]
fn a_split_for_a_plan_node_the_descriptor_does_not_own_is_refused() {
    let mut execution = many_tasks_with_split_node(1, Some(PlanNodeId::new(7).unwrap()));
    let task = identity(&execution, 1);
    let sequence = SplitSequence::new(1).unwrap();
    let update = TaskDomainIntent::SplitAssignment {
        node: PlanNodeId::new(8).unwrap(),
        offer: SplitOffer::batch(sequence, sequence, false).unwrap(),
        payload: PayloadRef(NonZeroU64::MIN),
        queued_bytes: 16,
    };
    assert!(matches!(
        execution.enqueue(task, update),
        Err(TaskExecutionError::DomainRegression { .. })
    ));
    assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 0);
}

#[test]
fn split_sender_attaching_after_installation_gets_the_latest_snapshot_once() {
    use crate::effect::EffectBody;
    let node = PlanNodeId::new(7).unwrap();
    let mut execution = many_tasks_with_split_node(1, Some(node));
    let task = identity(&execution, 1);
    let snapshot = TaskStatus::try_new(
        task,
        TaskStatusVersion::new(8).unwrap(),
        TaskState::Running,
        None,
        Default::default(),
    )
    .unwrap()
    .with_split_progress(crate::test_support::installed_queue(node, false));
    execution
        .apply_published(&snapshot, &mut StatusReport::default())
        .unwrap();
    execution.bind_split_pump(Some(PayloadRef(NonZeroU64::MIN)));
    assert!(execution.take_split_notice().is_none());
    assert!(execution.split_pump_lifecycle(true).is_some());
    assert!(
        matches!(execution.take_split_notice(),Some(EffectBody::PumpSplitProgress{task: original,version,queues,..})
            if original==task && version==snapshot.version() && queues==*snapshot.split_progress())
    );
    assert!(execution.take_split_notice().is_none());
}

#[test]
fn late_split_after_pump_close_preserves_the_first_cut() {
    use crate::{
        effect::EffectBody, input::SplitDeliveryRef, split_delivery::SplitDeliverySettlement,
    };
    for normal in [false, true] {
        let node = PlanNodeId::new(7).unwrap();
        let mut execution = many_tasks_with_split_node(1, Some(node));
        let task = identity(&execution, 1);
        let pump = PayloadRef(NonZeroU64::MIN);
        execution.bind_split_pump(Some(pump));
        assert!(execution.split_pump_lifecycle(true).is_some());
        if normal {
            execution
                .apply_published(
                    &TaskStatus::try_new_with_installed(
                        task,
                        TaskStatusVersion::new(3).unwrap(),
                        TaskState::Finished,
                        None,
                        TaskOutputFacts::new(true),
                        true,
                    )
                    .unwrap()
                    .with_split_progress(crate::test_support::installed_queue(node, true)),
                    &mut StatusReport::default(),
                )
                .unwrap();
            execution.begin_normal_drain();
        }
        execution.begin_terminal_cleanup();
        execution.begin_normal_drain();
        assert_eq!(execution.normal_drain_started(), normal);
        assert!(execution.split_pump_lifecycle(false).is_some());
        let delivery = SplitDeliveryRef(NonZeroU64::MIN);
        execution
            .accept_split_delivery(
                pump,
                delivery,
                task,
                Box::new([TaskDomainIntent::SplitAssignment {
                    node,
                    offer: SplitOffer::Seal,
                    payload: PayloadRef(NonZeroU64::new(2).unwrap()),
                    queued_bytes: 16,
                }]),
            )
            .unwrap();
        let Some(EffectBody::PumpUpdateAdmitted {
            delivery: original,
            settlement: Some(outcome),
            ..
        }) = execution.take_split_notice()
        else {
            panic!("missing original delivery settlement")
        };
        assert_eq!(delivery, original);
        assert!(matches!(
            (normal, outcome),
            (true, SplitDeliverySettlement::DestinationFinished(_))
                | (false, SplitDeliverySettlement::Unknown(_))
        ));
        assert!(execution.take_split_notice().is_none());
        assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 0);
    }
}

#[test]
fn split_eof_acceptance_survives_either_order_of_terminal_and_update_reply() {
    use crate::{
        effect::EffectBody, input::SplitDeliveryRef, split_delivery::SplitDeliverySettlement,
    };
    for (terminal_first, reply_node) in [(true, 7), (false, 7), (true, 8)] {
        let node = PlanNodeId::new(7).unwrap();
        let mut execution = many_tasks_with_split_node(1, Some(node));
        let task = identity(&execution, 1);
        let pump = PayloadRef(NonZeroU64::MIN);
        let delivery = SplitDeliveryRef(NonZeroU64::MIN);
        execution.bind_split_pump(Some(pump));
        assert!(execution.split_pump_lifecycle(true).is_some());
        let publish = |execution: &mut QueryTaskExecution, terminal: bool| {
            let mut queues = crate::test_support::installed_queue(node, terminal);
            if terminal {
                let queue = &mut std::sync::Arc::make_mut(&mut queues)[0];
                queue.received_through = Some(1);
                queue.dequeued_through = Some(1);
            }
            let status = TaskStatus::try_new(
                task,
                TaskStatusVersion::new(if terminal { 3 } else { 2 }).unwrap(),
                if terminal {
                    TaskState::Finished
                } else {
                    TaskState::Running
                },
                None,
                TaskOutputFacts::new(terminal),
            )
            .unwrap()
            .with_split_progress(queues);
            execution
                .apply_published(&status, &mut StatusReport::default())
                .unwrap();
        };
        publish(&mut execution, false);
        assert!(matches!(
            execution.take_split_notice(),
            Some(EffectBody::PumpSplitProgress {
                terminal: false,
                ..
            })
        ));
        let first = SplitSequence::new(1).unwrap();
        execution
            .accept_split_delivery(
                pump,
                delivery,
                task,
                Box::new([TaskDomainIntent::SplitAssignment {
                    node,
                    offer: SplitOffer::batch(first, first, true).unwrap(),
                    payload: PayloadRef(NonZeroU64::new(2).unwrap()),
                    queued_bytes: 16,
                }]),
            )
            .unwrap();
        assert!(matches!(
            execution.take_split_notice(),
            Some(EffectBody::PumpUpdateAdmitted {
                settlement: None,
                ..
            })
        ));
        let intents = execution.next_intents(task).unwrap();
        let operation = intents[0].operation_id();
        execution.note_split_released(operation);
        assert!(matches!(
            execution.take_split_notice(),
            Some(EffectBody::PumpOperationReleased { .. })
        ));
        if !terminal_first {
            use crate::input::LocalDispatchResult as D;
            use crate::operation::IngressRejection;
            let busy = D::IngressRejected(IngressRejection::HandoffBlocked);
            for result in [busy, D::TransportUnknown, busy, busy] {
                let failure = OperationAcknowledgement {
                    operation_id: operation,
                    kind: OperationKind::UpdateTask,
                    result: OperationReplyResult::Local {
                        result,
                        failure: None,
                        protocol_failure: None,
                        detail: None,
                    },
                };
                execution
                    .acknowledge_task_reply(task.stage_id(), task.task_id(), &failure, false)
                    .unwrap();
                if result == D::TransportUnknown {
                    assert!(matches!(
                        execution.take_split_notice(),
                        Some(EffectBody::PumpOperationSettled {
                            settlement: SplitDeliverySettlement::Unknown(_),
                            ..
                        })
                    ));
                }
                assert!(execution.take_split_notice().is_none());
                let replay = execution.next_intents(task).unwrap();
                assert_eq!(replay.len(), 1);
                assert_eq!(replay[0].operation_id(), operation);
                let OperationIntent::UpdateTask {
                    domains: original, ..
                } = &intents[0]
                else {
                    unreachable!()
                };
                let OperationIntent::UpdateTask {
                    domains: retried, ..
                } = &replay[0]
                else {
                    unreachable!()
                };
                assert!(std::sync::Arc::ptr_eq(original, retried));
                assert!(execution.next_intents(task).unwrap().is_empty());
            }
        }
        if terminal_first {
            publish(&mut execution, true);
            assert!(matches!(
                execution.take_split_notice(),
                Some(EffectBody::PumpSplitProgress { terminal: true, .. })
            ));
            assert!(execution.take_split_notice().is_none());
        }
        let watermark = SplitWatermark::empty().apply_batch(first, true);
        let reply = OperationAcknowledgement {
            operation_id: operation,
            kind: OperationKind::UpdateTask,
            result: OperationReplyResult::Worker(OperationResult::Verdict {
                outcome: novarocks_execution_types::OperationOutcome::Accepted,
                detail: None,
                acknowledgement: Some(AckPayload::Update(UpdateTaskReceipt::new(
                    task,
                    vec![TaskDomainReceipt::SplitAssignment {
                        nodes: vec![
                            PlanNodeSplitReceipt::new(
                                PlanNodeId::new(reply_node).unwrap(),
                                watermark,
                            )
                            .with_queued_splits(0),
                        ],
                        progression: DomainProgression::Apply,
                    }],
                ))),
            }),
        };
        let result =
            execution.acknowledge_task_reply(task.stage_id(), task.task_id(), &reply, false);
        if reply_node != 7 {
            assert!(matches!(result, Err(TaskExecutionError::DomainReceipt(_))));
            assert!(matches!(
                execution.take_split_notice(),
                Some(EffectBody::PumpOperationSettled {
                    settlement: SplitDeliverySettlement::Local(_),
                    ..
                })
            ));
            assert!(execution.take_split_notice().is_none());
            continue;
        }
        result.unwrap();
        if !terminal_first {
            publish(&mut execution, true);
        }
        let Some(EffectBody::PumpOperationSettled {
            delivery: observed,
            operation: settled,
            settlement,
            ..
        }) = execution.take_split_notice()
        else {
            panic!("missing original EOF settlement")
        };
        assert_eq!(observed, delivery);
        assert_eq!(settled, operation);
        assert_eq!(
            settlement,
            SplitDeliverySettlement::Accepted(Box::new([
                crate::split_delivery::AcceptedPlanNode {
                    plan_node_id: 7,
                    accepted_through_sequence: 1,
                    no_more_splits: true,
                    queued_splits: 0,
                }
            ]))
        );
        if !terminal_first {
            assert!(matches!(
                execution.take_split_notice(),
                Some(EffectBody::PumpSplitProgress { terminal: true, .. })
            ));
        }
        assert!(execution.take_split_notice().is_none());
    }
}

#[test]
fn normal_drain_stops_delivery_before_the_pump_exits_and_late_exit_cannot_restart_it() {
    use crate::effect::EffectBody;

    let mut execution = many_tasks(1);
    let pump = PayloadRef(NonZeroU64::MIN);
    execution.bind_split_pump(Some(pump));
    assert!(matches!(
        execution.split_pump_lifecycle(true),
        Some(EffectBody::StartPump { .. })
    ));
    let task = identity(&execution, 1);
    finish(&mut execution, task);
    assert!(execution.root_seal_facts(false).normal_drain_can_start);
    execution.begin_normal_drain();
    assert!(execution.normal_drain_started());
    assert!(matches!(
        execution.split_pump_lifecycle(false),
        Some(EffectBody::StopPump { pump: original }) if original == pump
    ));
    assert!(execution.split_pump_lifecycle(true).is_none());
    assert!(execution.finish_split_pump(pump));
    assert!(execution.split_pump_lifecycle(true).is_none());
    assert!(execution.normal_drain_started());
}
