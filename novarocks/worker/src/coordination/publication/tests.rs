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

use super::*;
use novarocks_execution_types::{
    AttemptId, CreateTaskReceipt, OperationOutcome, QueryExecutionId, QueryId, StageId,
    TaskExecutionCounters, TaskId, TaskOutputFacts, TaskState, TaskStatusVersion, TaskStopVersion,
    testkit::task_operation_id,
};
use novarocks_worker_decisions::convergence::TaskConvergence;

fn task() -> TaskIdentity {
    TaskIdentity::new(
        QueryExecutionId::new(QueryId::new(8, 24), AttemptId::new(1).unwrap()).unwrap(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

#[test]
fn a_reader_keeps_one_immutable_publication_including_convergence_and_final_counters() {
    let task = task();
    let publication = Arc::new(TaskReadBinding::new(task));
    assert_eq!(publication.identity(), task);
    assert_eq!(
        publication.snapshot().unwrap_err(),
        TaskReadError::OwnerMissing
    );
    let mut convergence = TaskConvergence::new();
    let created = TaskReadSnapshot::new(TaskStatus::created(task), convergence.snapshot());
    assert_eq!(publication.commit(created.clone()), None);
    let before = publication.snapshot().unwrap();
    let handle = publication.clone();
    let terminal = std::thread::spawn(move || {
        convergence.note_conclusion_stable().unwrap();
        convergence.note_actual_stopped().unwrap();
        let status = TaskStatus::try_new(
            task,
            TaskStatusVersion::new(2).unwrap(),
            TaskState::Finished,
            None,
            TaskOutputFacts::new(true),
        )
        .unwrap();
        let mut terminal = TaskReadSnapshot::new(status, convergence.snapshot());
        terminal.counters = Some(TaskFinalCounters::actual_stopped(
            task,
            TaskStopVersion::new(convergence.snapshot().version()).unwrap(),
            TaskExecutionCounters::no_work(),
        ));
        assert_eq!(
            handle.commit(terminal.clone()),
            Some(TaskProtocolEvent::task_terminal_retained(
                task,
                TaskState::Finished
            ))
        );
        assert_eq!(handle.commit(terminal.clone()), None);
        terminal
    })
    .join()
    .unwrap();
    assert_eq!(before.as_ref(), &created);
    let after = publication.snapshot().unwrap();
    drop(publication);
    assert_eq!(after.as_ref(), &terminal);
    assert!(after.convergence.actual_stopped());
    assert_eq!(
        after.counters.unwrap().final_counters(),
        TaskExecutionCounters::no_work()
    );
}

#[test]
fn a_creation_replay_is_observable_without_another_creation_count() {
    let task = task();
    let op = task_operation_id();
    let receipt = Arc::new(CreateTaskReceipt::new(task, TaskStatus::created(task)));
    for (outcome, event) in [
        (
            OperationOutcome::Accepted,
            Some(TaskProtocolEvent::TaskCreateApplied { identity: task }),
        ),
        (
            OperationOutcome::Idempotent,
            Some(TaskProtocolEvent::TaskCreateIdempotent { identity: task }),
        ),
    ] {
        let reply = Reply::Node(Arc::new(WorkerNodeExecutionReplyBody::Create {
            outcome,
            receipt: receipt.clone(),
        }));
        assert_eq!(protocol_event(op, OperationKind::CreateTask, &reply), event);
    }
}
#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn an_early_node_execution_read_keeps_only_its_wakeup_until_sealing() {
    let (publisher, read) = tokio::sync::watch::channel(None);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let early = tokio::spawn(await_final_node_execution(read, deadline));
    tokio::task::yield_now().await;
    assert!(!early.is_finished());
    assert_eq!(publisher.receiver_count(), 1);
    assert!(publish_final_node_execution(
        &publisher,
        Ok(crate::FinalNodeExecutionEvidence::none())
    ));
    assert!(!publish_final_node_execution(
        &publisher,
        Err(novarocks_execution_types::OperationOutcome::OwnerFailed)
    ));
    assert!(early.await.unwrap().unwrap().runtime_filter().is_none());
    assert_eq!(publisher.receiver_count(), 0);
    let late = await_final_node_execution(publisher.subscribe(), deadline)
        .await
        .unwrap();
    assert!(late.runtime_filter().is_none());
    assert_eq!(publisher.receiver_count(), 0);
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn cancel_timeout_and_owner_loss_retire_only_the_diagnostic_waiter() {
    let (publisher, read) = tokio::sync::watch::channel(None);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let canceled = tokio::spawn(await_final_node_execution(read, deadline));
    tokio::task::yield_now().await;
    canceled.abort();
    assert!(canceled.await.unwrap_err().is_cancelled());
    assert_eq!(publisher.receiver_count(), 0);
    let timeout = await_final_node_execution(
        publisher.subscribe(),
        std::time::Instant::now() + std::time::Duration::from_millis(1),
    )
    .await;
    assert_eq!(timeout.unwrap_err(), OperationOutcome::OperationTimedOut);
    assert_eq!(publisher.receiver_count(), 0);
    let waiting = publisher.subscribe();
    drop(publisher);
    assert_eq!(
        await_final_node_execution(waiting, deadline)
            .await
            .unwrap_err(),
        OperationOutcome::Gone
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn failed_owner_preserves_one_decision_when_the_sealing_worker_returns_late() {
    let (publisher, read) = tokio::sync::watch::channel(None);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    let early = tokio::spawn(await_final_node_execution(read, deadline));
    tokio::task::yield_now().await;
    assert!(!early.is_finished());
    assert!(publish_final_node_execution(
        &publisher,
        Err(OperationOutcome::OwnerFailed)
    ));
    assert!(!publish_final_node_execution(
        &publisher,
        Ok(crate::FinalNodeExecutionEvidence::none())
    ));
    assert_eq!(
        early.await.unwrap().unwrap_err(),
        OperationOutcome::OwnerFailed
    );
    assert_eq!(
        await_final_node_execution(publisher.subscribe(), deadline)
            .await
            .unwrap_err(),
        OperationOutcome::OwnerFailed
    );
    assert_eq!(publisher.receiver_count(), 0);
}
