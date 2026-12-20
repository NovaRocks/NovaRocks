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
        receipts: Arc::new(Vec::new()),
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

#[test]
fn a_refined_claim_cannot_succeed_without_its_original_input_reservation() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let error = drop_task_update_ack(
        &fixture.controls,
        task(&fixture, 1),
        true,
        &domain(OperationOutcome::Accepted),
        &mut None,
    )
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
}

struct Reservation {
    calls: Arc<std::sync::Mutex<Vec<&'static str>>>,
    reject_activation: bool,
}
impl novarocks_worker::TestTaskUpdateConsumptionReservation for Reservation {
    fn activate(&mut self) -> Result<(), String> {
        self.calls.lock().unwrap().push("activate");
        if self.reject_activation {
            Err("activation interrupted".into())
        } else {
            Ok(())
        }
    }
    fn acknowledgement_dropped(&mut self) {
        self.calls.lock().unwrap().push("transfer");
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.calls.lock().unwrap().push("drop");
    }
}

#[test]
fn only_a_published_ack_loss_transfers_the_original_reservation() {
    for (reject_activation, fail_hit) in [(true, false), (false, true), (false, false)] {
        let fixture = controlled_replay(10_000);
        let kind = QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop;
        bind_fixture(&fixture, kind);
        let path = novarocks_dev_controls::rpc_binding::fault_binding_path(
            fixture.directory.path(),
            kind,
            0,
            &fixture.token,
        )
        .with_extension("hit.json");
        if fail_hit {
            std::fs::create_dir(&path).unwrap();
        }
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut reservation: Option<
            Box<dyn novarocks_worker::TestTaskUpdateConsumptionReservation>,
        > = Some(Box::new(Reservation {
            calls: Arc::clone(&calls),
            reject_activation,
        }));
        let result = drop_task_update_ack(
            &fixture.controls,
            task(&fixture, 1),
            true,
            &domain(OperationOutcome::Accepted),
            &mut reservation,
        )
        .unwrap_err();
        drop(reservation);
        if reject_activation || fail_hit {
            assert_eq!(result.code(), tonic::Code::FailedPrecondition);
            assert!(!path.is_file());
            assert_eq!(*calls.lock().unwrap(), ["activate", "drop"]);
        } else {
            assert_eq!(result.code(), tonic::Code::DeadlineExceeded);
            assert!(path.is_file());
            assert_eq!(*calls.lock().unwrap(), ["activate", "transfer", "drop"]);
        }
        assert_eq!(fixture.controls.action_result().is_err(), fail_hit);
    }
}
