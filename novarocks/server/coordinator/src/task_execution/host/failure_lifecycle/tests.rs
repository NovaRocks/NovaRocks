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
    AttemptId, NodeExecutionReceipt, NodeExecutionState, QueryExecutionId, QueryId, ReleaseOutcome,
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
        let mut roster = FailureLifecycle::freeze([a].into_iter());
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
    let roster = FailureLifecycle::freeze([a].into_iter());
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
            AckPayload::Release {
                receipt: NodeExecutionReceipt::new(node(), NodeExecutionState::Releasing),
                outcome: ReleaseOutcome::Released,
            },
        )),
        Some(OperationAcknowledgement::from_dispatch_result(
            id,
            OperationKind::ReleaseNodeExecution,
            OperationDispatchResult::NonWorkerRejected,
            AckPayload::None,
        )),
        None,
    ] {
        let mut roster = FailureLifecycle::freeze([a].into_iter());
        let report = roster.bind_close(request, Instant::now() + Duration::from_secs(1));
        if let Some(reply) = reply {
            report.complete(&reply, false);
        } else {
            drop(report);
        }
        let mut cleanup = roster.transfer().1;
        assert_eq!(cleanup.pop().unwrap().decide().await, Decision::Unconfirmed);
    }
}
