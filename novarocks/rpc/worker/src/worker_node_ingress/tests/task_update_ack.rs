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

//! Verify the original reply branch that actually transfers a held input.

use super::super::*;
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_worker_execution::test_controls::testkit::{
    bind_fixture, controlled, controlled_replay, task,
};

fn domain(outcome: OperationOutcome) -> WorkerNodeExecutionReplyBody {
    WorkerNodeExecutionReplyBody::TaskDomain {
        outcome,
        receipt: Arc::new(
            novarocks_execution_types::TaskDomainReceipt::SplitAssignment(
                novarocks_execution_types::PlanNodeSplitReceipt::new(
                    novarocks_execution_types::PlanNodeId::new(0).unwrap(),
                    novarocks_execution_types::SplitWatermark::empty().apply_no_more(),
                    false,
                ),
            ),
        ),
    }
}

#[test]
fn only_the_original_accepted_terminal_domain_reply_consumes_the_fault() {
    let fixture = controlled("task-update-terminal-ack-drop");
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let identity = task(&fixture, 1);
    let mut reservation = None;
    for (terminal_nonempty, reply) in [
        (false, domain(OperationOutcome::Accepted)),
        (true, domain(OperationOutcome::Idempotent)),
        (true, domain(OperationOutcome::InvalidStateOrRequest)),
        (
            true,
            WorkerNodeExecutionReplyBody::Verdict(WorkerRequestResult::Outcome(
                OperationOutcome::Accepted,
            )),
        ),
    ] {
        drop_task_update_ack(
            &fixture.controls,
            identity,
            terminal_nonempty,
            &reply,
            &mut reservation,
        )
        .unwrap();
        assert!(
            fixture
                .controls
                .claimed_task_update_replay(identity)
                .is_err()
        );
    }
    let accepted = domain(OperationOutcome::Accepted);
    let error = drop_task_update_ack(
        &fixture.controls,
        identity,
        true,
        &accepted,
        &mut reservation,
    )
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    assert!(
        !fixture
            .controls
            .claimed_task_update_replay(identity)
            .unwrap()
            .requires_replay_barrier()
    );
    drop_task_update_ack(
        &fixture.controls,
        identity,
        true,
        &accepted,
        &mut reservation,
    )
    .unwrap();
    assert!(reservation.is_none());
}

use novarocks_execution_types::{
    CodecOwnedContent, ContentFingerprint, PlanNodeId, SplitAssignmentIntent, SplitOffer,
    SplitSequence, TaskDomainUpdate, UpdateTask,
};
#[derive(Debug)]
struct Content;
impl CodecOwnedContent for Content {
    fn fingerprint(&self) -> ContentFingerprint {
        ContentFingerprint::from_bytes([1; 16])
    }
    fn encoded_len(&self) -> usize {
        1
    }
}

#[tokio::test]
async fn only_the_original_request_releases_terminal_status_after_ack_loss() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let identity = task(&fixture, 2);
    let operation = novarocks_execution_types::testkit::task_operation_id();
    let request = |node| {
        UpdateTask::try_new(
            operation,
            identity,
            TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
                PlanNodeId::new(node).unwrap(),
                SplitOffer::batch(
                    SplitSequence::new(1).unwrap(),
                    SplitSequence::new(3).unwrap(),
                    true,
                )
                .unwrap(),
                Arc::new(Content),
            )),
        )
        .unwrap()
    };
    let controls = &fixture.controls;
    let reserve = |node| {
        controls
            .reserve_task_update_replay_target(&request(node))
            .unwrap()
    };
    let mut reservation = reserve(0);
    assert!(controls.terminal_status_hold(task(&fixture, 1)).is_none());
    let held = controls.terminal_status_hold(identity).unwrap();
    drop(reservation);
    held.await.unwrap();
    reservation = reserve(0);
    let accepted = domain(OperationOutcome::Accepted);
    let error =
        drop_task_update_ack(controls, identity, true, &accepted, &mut reservation).unwrap_err();
    assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
    drop(reservation);
    let mut held = Box::pin(controls.terminal_status_hold(identity).unwrap());
    assert!(reserve(1).is_none());
    assert!(futures::poll!(&mut held).is_pending());
    assert!(reserve(0).is_none());
    held.await.unwrap();
    assert!(controls.terminal_status_hold(identity).is_none());
}
