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
use crate::task_execution::{
    clock::ManualClock, host::failure_lifecycle::FailureLifecycle, intent::AckPayload,
};
use novarocks_attempt::operation::{IngressRejection, WorkerReceiptOutcome};
use novarocks_execution_types::{
    AttemptId, NodeExecutionReceipt, NodeExecutionRef, NodeExecutionState, OperationOutcome,
    QueryExecutionId, QueryId, ReleaseNodeExecution, testkit::task_operation_id,
};
use std::{future::ready, time::Duration};

fn member() -> NodeExecutionRef {
    NodeExecutionRef::new(
        QueryExecutionId::new(QueryId::new(8, 11), AttemptId::new(1).unwrap()).unwrap(),
        novarocks_cluster_types::testkit::coordinator_process_id(),
        novarocks_cluster_types::testkit::worker_process_id(),
    )
}

fn settled(
    request: CleanupRequest,
    key: SendKey,
    result: OperationDispatchResult,
    payload: AckPayload,
) -> Result<SingleSendResult, SingleSendError> {
    let ack = OperationAcknowledgement::from_dispatch_result(
        key.operation,
        request.envelope().kind(),
        result,
        payload,
    );
    Ok(SingleSendResult {
        receipt: Some(CleanupReceipt::observe(request, key, &ack, true)),
        body: Some(BodyOutcome::ReceiptsRecorded),
        handoff_failure: None,
        join_failure: None,
        work_panic: None,
        cleanup_panic: None,
    })
}

#[tokio::test(start_paused = true)]
async fn original_release_retries_with_fresh_generations_and_one_deadline() {
    use OperationDispatchResult as D;
    let a = member();
    let id = task_operation_id();
    let release = ReleaseNodeExecution::new(id, a);
    let budget = Duration::from_secs(12);
    let mut roster = FailureLifecycle::freeze([a].into_iter(), budget, Default::default());
    let report = roster
        .bind(
            &novarocks_attempt::effect::OperationIntent::ReleaseNodeExecution(release),
            MonotonicInstant::from_origin(budget),
            &ManualClock::new(),
            11,
        )
        .unwrap();
    report.unused();
    let node = roster.transfer().1.pop().unwrap();
    let request = node.request;
    let start = Instant::now();
    let mut generations = Vec::new();
    let mut elapsed = Vec::new();
    let result = run_node(node, |key, end| {
        assert_eq!(key.operation, id);
        assert_eq!(
            end,
            (Instant::now() + release.envelope().max_wait().get()).min(start + budget)
        );
        generations.push(key.generation.get());
        elapsed.push(Instant::now().duration_since(start).as_millis());
        let (dispatch, payload) = match generations.len() {
            1 => (D::DefinitelyUnsent, AckPayload::None),
            2 => (D::TransportUnknown, AckPayload::None),
            3 => (
                D::IngressRejected(IngressRejection::HandoffBlocked),
                AckPayload::None,
            ),
            4 => (
                D::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                    OperationOutcome::OperationTimedOut,
                )),
                AckPayload::None,
            ),
            5 => (
                D::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                    OperationOutcome::Accepted,
                )),
                AckPayload::NodeExecution(NodeExecutionReceipt::new(
                    a,
                    NodeExecutionState::Releasing,
                )),
            ),
            _ => panic!("a positive reply stops retries"),
        };
        ready(settled(request, key, dispatch, payload))
    })
    .await;
    assert!(matches!(result,NodeResult::Attempt(attempt) if attempt.confirmed()));
    assert_eq!(generations, [12, 13, 14, 15, 16]);
    assert_eq!(elapsed, [0, 100, 300, 700, 1500]);
}

#[tokio::test(start_paused = true)]
async fn an_independent_abort_stops_on_permanent_failure_or_the_frozen_cut() {
    for permanent in [true, false] {
        let a = member();
        let budget = Duration::from_millis(300);
        let mut roster = FailureLifecycle::freeze([a].into_iter(), budget, Default::default());
        roster.dispatch_header(a).unused();
        let node = roster.transfer().1.pop().unwrap();
        let request = node.request;
        let cut = Instant::now() + budget;
        assert_eq!(node.deadline, cut);
        let mut count = 0;
        let result = run_node(node, |key, end| {
            count += 1;
            assert_eq!(key.operation, request.envelope().operation_id());
            assert!(Instant::now() < cut);
            assert_eq!(end, cut);
            let result = if permanent {
                OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                    OperationOutcome::OwnerFailed,
                ))
            } else {
                OperationDispatchResult::TransportUnknown
            };
            ready(settled(request, key, result, AckPayload::None))
        })
        .await;
        assert!(matches!(result,NodeResult::Attempt(attempt) if !attempt.confirmed()));
        assert_eq!(count, if permanent { 1 } else { 2 });
    }
}

#[tokio::test(start_paused = true)]
async fn original_abort_confirmation_survives_a_concurrent_refusal() {
    use novarocks_execution_types::{AbortCause, AbortNodeExecution, OperationKind};
    let a = member();
    let id = task_operation_id();
    let budget = Duration::from_secs(2);
    let mut roster = FailureLifecycle::freeze([a].into_iter(), budget, Default::default());
    let mut report =
        roster.bind(
            &novarocks_attempt::effect::OperationIntent::AbortNodeExecution(
                AbortNodeExecution::new(id, a, AbortCause::QueryFailed),
            ),
            MonotonicInstant::from_origin(budget),
            &ManualClock::new(),
            11,
        );
    let node = roster.transfer().1.pop().unwrap();
    let request = node.request;
    let result = run_node(node, |key, _| {
        assert_ne!(key.operation, id);
        report.take().unwrap().complete(
            &OperationAcknowledgement::worker_receipt(
                id,
                OperationKind::AbortNodeExecution,
                OperationOutcome::NodeExecutionTerminalReceipt,
                AckPayload::NodeExecution(NodeExecutionReceipt::new(
                    a,
                    NodeExecutionState::Releasing,
                )),
            ),
            false,
        );
        ready(settled(
            request,
            key,
            OperationDispatchResult::WorkerReceipt(WorkerReceiptOutcome::from_contract(
                OperationOutcome::OwnerFailed,
            )),
            AckPayload::None,
        ))
    })
    .await;
    let NodeResult::Attempt(attempt) = result else {
        panic!("missing supervisor send")
    };
    assert!(attempt.confirmed());
    assert_eq!(
        attempt.result.unwrap().receipt.unwrap().verdict,
        Disposition::Unconfirmed
    );
}
