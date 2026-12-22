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
    AttemptId, NodeExecutionReceipt, NodeExecutionState, OperationKind, QueryExecutionId, QueryId,
    testkit::task_operation_id,
};
use std::time::Duration;

fn node() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(11, 13), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

#[test]
fn only_an_uncertain_header_without_its_settlement_adds_a_loss() {
    let a = node();
    for delivered in [true, false] {
        let mut roster =
            FailureLifecycle::freeze([a].into_iter(), Duration::from_secs(30), Default::default());
        roster.dispatch_header(a).complete(
            &OperationAcknowledgement::transport_unknown(
                task_operation_id(),
                OperationKind::CreationHeader,
            ),
            delivered,
        );
        roster.dispatch_header(a).unused();
        let (lost, cleanup) = roster.transfer();
        assert!(lost.iter().copied().eq((!delivered).then_some(a)));
        assert_eq!(cleanup.len(), 1);
        assert!(matches!(cleanup[0].request, CleanupRequest::Abort(r) if r.node_execution() == a));
    }
    let roster =
        FailureLifecycle::freeze([a].into_iter(), Duration::from_secs(30), Default::default());
    assert!(roster.transfer().1.is_empty());
}

#[tokio::test]
async fn a_wrong_node_or_non_replayable_result_never_authorizes_another_release() {
    let a = node();
    let id = task_operation_id();
    let request = CleanupRequest::Release(ReleaseNodeExecution::new(id, a));
    for reply in [
        Some(OperationAcknowledgement::worker_receipt(
            id,
            OperationKind::ReleaseNodeExecution,
            OperationOutcome::Accepted,
            AckPayload::NodeExecution(NodeExecutionReceipt::new(
                node(),
                NodeExecutionState::Releasing,
            )),
        )),
        Some(OperationAcknowledgement::from_dispatch_result(
            id,
            OperationKind::ReleaseNodeExecution,
            OperationDispatchResult::NonWorkerRejected,
            AckPayload::None,
        )),
        None,
    ] {
        let mut roster =
            FailureLifecycle::freeze([a].into_iter(), Duration::from_secs(30), Default::default());
        let report = roster.bind_close(request, Instant::now() + Duration::from_secs(1), 1);
        if let Some(reply) = reply {
            report.complete(&reply, false);
        } else {
            drop(report);
        }
        let mut cleanup = roster.transfer().1;
        assert_eq!(cleanup.pop().unwrap().decide().await, Decision::Unconfirmed);
    }
}

#[tokio::test(start_paused = true)]
async fn release_handoff_uses_the_original_cut_even_when_the_supervisor_polls_later() {
    for late in [false, true] {
        let a = node();
        let id = task_operation_id();
        let request = CleanupRequest::Release(ReleaseNodeExecution::new(id, a));
        let budget = request.envelope().max_wait().get() * 2;
        let mut roster = FailureLifecycle::freeze([a].into_iter(), budget, Default::default());
        let op = OperationIntent::ReleaseNodeExecution(ReleaseNodeExecution::new(id, a));
        let report = roster
            .bind(
                &op,
                MonotonicInstant::from_origin(budget),
                &crate::task_execution::clock::ManualClock::new(),
                7,
            )
            .unwrap();
        let mut cleanup = roster.transfer().1.pop().unwrap();
        assert_eq!(cleanup.deadline, Instant::now() + budget);
        let ack = OperationAcknowledgement::worker_receipt(
            id,
            OperationKind::ReleaseNodeExecution,
            OperationOutcome::NodeExecutionTerminalReceipt,
            AckPayload::NodeExecution(
                NodeExecutionReceipt::new(a, NodeExecutionState::TerminalRetained)
                    .with_termination_cause(Some(AbortCause::Abandoned)),
            ),
        );
        tokio::time::advance(if late {
            budget
        } else {
            budget - Duration::from_millis(1)
        })
        .await;
        report.complete(&ack, false);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            cleanup.decide().await,
            if late {
                Decision::Unconfirmed
            } else {
                Decision::Closed
            }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn an_original_abort_can_settle_during_the_independent_supervisor_backoff() {
    let a = node();
    let mut roster =
        FailureLifecycle::freeze([a].into_iter(), Duration::from_secs(10), Default::default());
    let id = task_operation_id();
    let request = CleanupRequest::Abort(AbortNodeExecution::new(id, a, AbortCause::QueryFailed));
    let report = roster.bind_close(request, Instant::now() + Duration::from_secs(2), 8);
    let mut cleanup = roster.transfer().1.pop().unwrap();
    assert_ne!(cleanup.request.envelope().operation_id(), id);
    assert_eq!(cleanup.decide().await, Decision::Send);
    let mut waiting = Box::pin(cleanup.backoff(Duration::from_millis(100)));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    report.complete(
        &OperationAcknowledgement::worker_receipt(
            id,
            OperationKind::AbortNodeExecution,
            OperationOutcome::NodeExecutionTerminalReceipt,
            AckPayload::NodeExecution(NodeExecutionReceipt::new(a, NodeExecutionState::Releasing)),
        ),
        false,
    );
    assert_eq!(waiting.await, Decision::Closed);
}

#[tokio::test(start_paused = true)]
async fn supervisor_cut_keeps_original_receipts_without_waiting_for_transport_retirement() {
    let a = node();
    let id = task_operation_id();
    let request = CleanupRequest::Release(ReleaseNodeExecution::new(id, a));
    let mut roster =
        FailureLifecycle::freeze([a].into_iter(), Duration::from_secs(30), Default::default());
    let deadline = Instant::now() + Duration::from_secs(1);
    let original = roster.bind_close(request, deadline, 1);
    let replay = roster.bind_close(request, deadline + Duration::from_secs(10), 2);
    let cleanup = roster.transfer().1.pop().unwrap();
    assert_eq!(cleanup.reports.deadline(), deadline);
    let confirmed = OperationAcknowledgement::worker_receipt(
        id,
        OperationKind::ReleaseNodeExecution,
        OperationOutcome::Accepted,
        AckPayload::NodeExecution(NodeExecutionReceipt::new(a, NodeExecutionState::Releasing)),
    );
    original.complete(&confirmed, false);
    tokio::time::advance(Duration::from_secs(1)).await;
    replay.complete(
        &OperationAcknowledgement::worker_receipt(
            id,
            OperationKind::ReleaseNodeExecution,
            OperationOutcome::Gone,
            AckPayload::NodeExecution(NodeExecutionReceipt::new(a, NodeExecutionState::Gone)),
        ),
        false,
    );
    assert_eq!(cleanup.reports.confirmed(), Some(WorkerClosure::Releasing));
}
