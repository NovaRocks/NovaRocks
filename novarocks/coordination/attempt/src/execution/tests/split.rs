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
use crate::split_delivery::SplitSubmission;
use novarocks_execution_types::{
    PlanNodeSplitReceipt, SplitOffer, SplitSequence, SplitWatermark, TaskDomainReceipt,
    UpdateTaskReceipt, operation::OperationResult,
};

fn submission(task: TaskIdentity, node: PlanNodeId, offer: SplitOffer) -> SplitSubmission {
    SplitSubmission {
        task,
        node,
        offer,
        payload: PayloadRef(NonZeroU64::new(2).unwrap()),
        queued_bytes: 16,
    }
}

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
                    TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                        node, watermark, false,
                    )),
                ))),
            }),
        };
        execution
            .acknowledge_task_reply(task.stage_id(), task.task_id(), &reply)
            .unwrap();
        assert!(execution.next_intents(task).unwrap().is_empty());
        assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 0);
        let crate::split_delivery::SplitDeliverySettlement::Accepted(nodes) =
            crate::split_delivery::settle(&reply).unwrap()
        else {
            panic!("the exact original accepted split receipt")
        };
        assert_eq!(nodes.plan_node_id, node.get());
        assert_eq!(nodes.accepted_through_sequence, first.get());
        assert_eq!(nodes.no_more_splits, index != 0);
        assert!(!nodes.no_demand);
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
fn a_new_split_during_termination_respects_the_first_verdict_without_sending() {
    use crate::split_delivery::SplitDeliverySettlement;

    let node = PlanNodeId::new(7).unwrap();
    for (pending, terminal, cause) in [
        (
            TaskState::Canceling,
            TaskState::Canceled,
            TerminationDetail::Canceled(CancelReason::UpstreamNoLongerNeeded),
        ),
        (
            TaskState::Aborting,
            TaskState::Aborted,
            TerminationDetail::Aborted(AbortCause::QueryFailed),
        ),
    ] {
        for stop_first in [false, true] {
            let mut execution = many_tasks_with_split_node(1, Some(node));
            let task = identity(&execution, 1);
            execution.permit_split_supply(true);
            let publish = |execution: &mut QueryTaskExecution, version, state| {
                let status = TaskStatus::try_new(
                    task,
                    TaskStatusVersion::new(version).unwrap(),
                    state,
                    Some(cause.clone()),
                    TaskOutputFacts::default(),
                )
                .unwrap()
                .with_split_progress(crate::test_support::installed_queue(
                    node,
                    state == terminal,
                ));
                execution
                    .apply_published(&status, &mut StatusReport::default())
                    .unwrap();
            };
            publish(&mut execution, 2, pending);
            let update = submission(task, node, SplitOffer::Seal);
            execution.submit_split(update).unwrap();
            assert!(execution.next_intents(task).unwrap().is_empty());
            assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 0);
            if cause.is_success_compatible() {
                assert!(execution.next_split_outcome().is_none());
                assert!(!execution.splits_settled());
            } else {
                // Aborting already carries the failure and stops admission.
                assert_eq!(execution.failure_cause(), Some(&cause));
                assert!(execution.splits_settled());
            }
            if stop_first {
                execution.begin_terminal_cleanup();
                execution.stop_split_deliveries();
                assert!(execution.splits_settled());
            }
            publish(&mut execution, 3, terminal);
            let outcome = execution.next_split_outcome().unwrap();
            assert_eq!((outcome.task, outcome.payload), (task, update.payload));
            if !stop_first && cause.is_success_compatible() {
                assert!(matches!(
                    outcome.settlement,
                    SplitDeliverySettlement::DestinationFinished(_)
                ));
            } else {
                assert!(matches!(
                    outcome.settlement,
                    SplitDeliverySettlement::Local(_)
                ));
            }
            execution.stop_split_deliveries();
            assert!(execution.next_split_outcome().is_none());
            assert!(execution.splits_settled());
        }
    }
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
fn the_first_read_after_installation_gets_the_latest_split_progress_once() {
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
    assert!(execution.next_split_progress().is_none());
    execution.permit_split_supply(true);
    let latest = execution.next_split_progress().expect("installed queue");
    assert_eq!(
        (latest.task, latest.version, &latest.queues),
        (task, snapshot.version(), snapshot.split_progress())
    );
    assert!(execution.next_split_progress().is_none());
}

#[test]
fn a_split_submitted_after_the_stop_keeps_the_first_verdict() {
    use crate::split_delivery::SplitDeliverySettlement;
    for normal in [false, true] {
        let node = PlanNodeId::new(7).unwrap();
        let mut execution = many_tasks_with_split_node(1, Some(node));
        let task = identity(&execution, 1);
        execution.permit_split_supply(true);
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
        execution.permit_split_supply(false);
        execution.permit_split_supply(true);
        assert!(!execution.split_supply_allowed());
        let submission = submission(task, node, SplitOffer::Seal);
        execution.submit_split(submission).unwrap();
        let outcome = execution.next_split_outcome().expect("one verdict");
        assert_eq!((outcome.task, outcome.payload), (task, submission.payload));
        assert!(matches!(
            (normal, outcome.settlement),
            (true, SplitDeliverySettlement::DestinationFinished(_))
                | (false, SplitDeliverySettlement::Local(_))
        ));
        assert!(execution.next_split_outcome().is_none());
        assert_eq!(execution.task(task.task_id()).unwrap().pending_updates(), 0);
    }
}

#[test]
fn split_eof_acceptance_survives_either_order_of_terminal_and_update_reply() {
    use crate::split_delivery::SplitDeliverySettlement;
    for (terminal_first, reply_node) in [(true, 7), (false, 7), (true, 8)] {
        let node = PlanNodeId::new(7).unwrap();
        let mut execution = many_tasks_with_split_node(1, Some(node));
        let task = identity(&execution, 1);
        execution.permit_split_supply(true);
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
        let terminal = |execution: &mut QueryTaskExecution| {
            execution
                .next_split_progress()
                .map(|latest| latest.terminal)
        };
        assert_eq!(terminal(&mut execution), Some(false));
        let first = SplitSequence::new(1).unwrap();
        let submission = submission(task, node, SplitOffer::batch(first, first, true).unwrap());
        execution.submit_split(submission).unwrap();
        assert!(execution.next_split_outcome().is_none());
        let intents = execution.next_intents(task).unwrap();
        let operation = intents[0].operation_id();
        execution.note_split_released(operation);
        assert!(execution.next_split_outcome().is_none());
        if !terminal_first {
            let result = crate::input::LocalDispatchResult::TransportUnknown;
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
                .acknowledge_task_reply(task.stage_id(), task.task_id(), &failure)
                .unwrap();
            assert!(execution.next_split_outcome().is_none());
            let replay = [execution
                .task_by_identity(task)
                .unwrap()
                .next_update_intent()
                .unwrap()
                .unwrap()];
            assert_eq!(replay.len(), 1);
            assert_eq!(replay[0].operation_id(), operation);
            let OperationIntent::UpdateTask {
                domain: original, ..
            } = &intents[0]
            else {
                unreachable!()
            };
            let OperationIntent::UpdateTask {
                domain: retried, ..
            } = &replay[0]
            else {
                unreachable!()
            };
            assert!(std::sync::Arc::ptr_eq(original, retried));
            assert!(execution.next_intents(task).unwrap().is_empty());
        }
        if terminal_first {
            publish(&mut execution, true);
            assert_eq!(terminal(&mut execution), Some(true));
            assert!(execution.next_split_outcome().is_none());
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
                    TaskDomainReceipt::SplitAssignment(PlanNodeSplitReceipt::new(
                        PlanNodeId::new(reply_node).unwrap(),
                        watermark,
                        false,
                    )),
                ))),
            }),
        };
        let result = execution.acknowledge_task_reply(task.stage_id(), task.task_id(), &reply);
        if reply_node != 7 {
            assert!(matches!(result, Err(TaskExecutionError::DomainReceipt(_))));
            assert!(matches!(
                execution
                    .next_split_outcome()
                    .map(|outcome| outcome.settlement),
                Some(SplitDeliverySettlement::Local(_))
            ));
            assert!(execution.next_split_outcome().is_none());
            continue;
        }
        result.unwrap();
        if !terminal_first {
            publish(&mut execution, true);
        }
        let outcome = execution.next_split_outcome().expect("EOF verdict");
        assert_eq!((outcome.task, outcome.payload), (task, submission.payload));
        assert_eq!(
            outcome.settlement,
            SplitDeliverySettlement::Accepted(crate::split_delivery::AcceptedPlanNode {
                plan_node_id: 7,
                accepted_through_sequence: 1,
                no_more_splits: true,
                no_demand: false,
            })
        );
        if !terminal_first {
            assert_eq!(terminal(&mut execution), Some(true));
        }
        assert!(execution.next_split_outcome().is_none());
    }
}

#[test]
fn normal_drain_settles_a_submitted_split_and_local_close_waits_for_nothing_else() {
    use crate::split_delivery::SplitDeliverySettlement;
    let node = PlanNodeId::new(7).unwrap();
    let mut execution = many_tasks_with_split_node(1, Some(node));
    let task = identity(&execution, 1);
    execution.permit_split_supply(true);
    execution
        .apply_published(
            &TaskStatus::try_new(
                task,
                TaskStatusVersion::new(2).unwrap(),
                TaskState::Running,
                None,
                Default::default(),
            )
            .unwrap()
            .with_split_progress(crate::test_support::installed_queue(node, false)),
            &mut StatusReport::default(),
        )
        .unwrap();
    execution
        .submit_split(submission(task, node, SplitOffer::Seal))
        .unwrap();
    assert!(!execution.splits_settled());
    execution
        .apply_published(
            &TaskStatus::try_new(
                task,
                TaskStatusVersion::new(3).unwrap(),
                TaskState::Finished,
                None,
                TaskOutputFacts::new(true),
            )
            .unwrap()
            .with_split_progress(crate::test_support::installed_queue(node, true)),
            &mut StatusReport::default(),
        )
        .unwrap();
    assert!(execution.root_seal_facts(false).normal_drain_can_start);
    execution.begin_normal_drain();
    assert!(execution.normal_drain_started());
    execution.permit_split_supply(false);
    assert!(matches!(
        execution
            .next_split_outcome()
            .map(|outcome| outcome.settlement),
        Some(SplitDeliverySettlement::DestinationFinished(_))
    ));
    // No source reports its exit to the core, so nothing else holds the close.
    assert!(execution.splits_settled());
    execution.permit_split_supply(true);
    assert!(!execution.split_supply_allowed());
}
