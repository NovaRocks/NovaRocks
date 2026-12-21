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

//! Observe reservation custody, release and the receipt of the winning transition.

use super::*;
use crate::test_controls::testkit::{
    Controlled, bind_fixture, controlled, controlled_replay, end_fixture, task,
};
use novarocks_cluster_types::UniqueId;
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_execution::connector::{
    ScheduledSplitFacts, SplitPoll, SplitQueueConfig, SplitQueueKey, SplitQueueRegistry,
};
use novarocks_execution_types::{
    CodecOwnedContent, ContentFingerprint, PlanNodeId, SplitAssignmentIntent, SplitOffer,
    SplitSequence,
};
use novarocks_resource_api::stop::StopSource;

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
#[derive(Debug)]
struct Split(u64);
impl ScheduledSplitFacts for Split {
    fn sequence_id(&self) -> u64 {
        self.0
    }
    fn plan_node_id(&self) -> i32 {
        0
    }
    fn retained_size_in_bytes(&self) -> u64 {
        1
    }
}
fn request(fixture: &Controlled) -> UpdateTask {
    request_for_nodes(fixture, &[0])
}

fn request_for_nodes(fixture: &Controlled, nodes: &[i32]) -> UpdateTask {
    UpdateTask::try_new(
        novarocks_execution_types::testkit::task_operation_id(),
        task(fixture, 2),
        nodes
            .iter()
            .map(|&node| {
                TaskDomainUpdate::SplitAssignment(SplitAssignmentIntent::new(
                    PlanNodeId::new(node).unwrap(),
                    SplitOffer::batch(
                        SplitSequence::new(1).unwrap(),
                        SplitSequence::new(3).unwrap(),
                        true,
                    )
                    .unwrap(),
                    Arc::new(Content),
                ))
            })
            .collect(),
    )
    .unwrap()
}

fn receipt(fixture: &Controlled, extension: &str) -> std::path::PathBuf {
    novarocks_dev_controls::rpc_binding::fault_binding_path(
        fixture.directory.path(),
        QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
        0,
        &fixture.token,
    )
    .with_extension(extension)
}

fn read_exit(fixture: &Controlled) -> ReplayExit {
    let bytes = std::fs::read(receipt(fixture, "exit.json")).unwrap();
    let record: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(record["event"], "exit");
    assert_eq!(record["binding"]["statement_run_token"], fixture.token);
    serde_json::from_value(record["reason"].clone()).unwrap()
}

fn queues(fixture: &Controlled) -> Arc<SplitQueues<Split>> {
    SplitQueueRegistry::new().open_attempt(
        SplitQueueKey::new(fixture.execution, UniqueId::new(1, 2)),
        SplitQueueConfig::default(),
        [0, 1],
    )
}
fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}
async fn await_release(gate: &TaskUpdateReplayGate) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while gate.is_held() {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        while gate
            .monitor
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|monitor| !monitor.is_finished())
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("the original finite control must release the held input and its owned monitor");
}
fn drop_ack(fixture: &Controlled, request: &UpdateTask, reservation: &mut ReplayReservation) {
    let result = crate::execution_fault::activate_terminal_update(
        &fixture.controls,
        request.identity(),
        novarocks_execution_types::OperationOutcome::Accepted,
        true,
        || reservation.activate(),
    );
    assert!(result.unwrap().is_some());
    reservation.acknowledgement_dropped();
}

#[test]
fn claimed_ack_drop_keeps_real_input_until_only_its_exact_live_duplicate() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let queue = queues.queue(0).unwrap();
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    queue
        .offer_splits(0, vec![Split(1), Split(2), Split(3)], true)
        .unwrap();
    drop_ack(&fixture, &request, &mut reservation);
    drop(reservation);
    drop(target);
    runtime.block_on(async {
        tokio::time::sleep(Duration::from_millis(40)).await;
    });
    // Ordinary claim consumption/ACK-drop is not action retirement.
    assert!(gate.is_held());
    assert!(matches!(queue.poll(), SplitPoll::Blocked));
    assert!(
        fixture
            .controls
            .reserve_task_update_replay_target(&request)
            .unwrap()
            .is_none(),
        "retry must not reserve a second gate"
    );
    gate.observe_duplicate(
        request.identity(),
        novarocks_execution_types::testkit::task_operation_id(),
        0,
        1,
        3,
    );
    assert!(
        gate.is_held(),
        "a different operation cannot satisfy the barrier"
    );
    assert!(!receipt(&fixture, "exit.json").exists());
    gate.observe_duplicate(
        task(&fixture, 3),
        request.envelope().operation_id(),
        0,
        1,
        3,
    );
    gate.observe_duplicate(
        request.identity(),
        request.envelope().operation_id(),
        0,
        1,
        2,
    );
    assert!(gate.is_held());
    let duplicate = queue
        .offer_splits(0, vec![Split(1), Split(2), Split(3)], true)
        .unwrap();
    assert_eq!(duplicate.duplicate_sequences, vec![1, 2, 3]);
    assert!(duplicate.enqueued.is_empty());
    gate.observe_duplicate(
        request.identity(),
        request.envelope().operation_id(),
        0,
        1,
        3,
    );
    runtime.block_on(await_release(&gate));
    assert_eq!(read_exit(&fixture), ReplayExit::Matched);
    gate.observe_duplicate(
        request.identity(),
        request.envelope().operation_id(),
        0,
        1,
        3,
    );
    assert!(
        fixture.controls.action_result().is_ok(),
        "late duplicates must not republish"
    );
    for expected in 1..=3 {
        let SplitPoll::Ready(split) = queue.poll() else {
            panic!("original split is consumed once");
        };
        assert_eq!(split.0, expected);
    }
    assert!(matches!(queue.poll(), SplitPoll::Exhausted));
    assert_eq!(queue.stats().duplicate_splits_skipped, 3);
}

#[test]
fn a_refused_update_rolls_back_before_claiming_the_single_fault() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    assert!(
        crate::execution_fault::activate_terminal_update(
            &fixture.controls,
            request.identity(),
            novarocks_execution_types::OperationOutcome::InvalidStateOrRequest,
            true,
            || reservation.activate(),
        )
        .unwrap()
        .is_none()
    );
    drop(reservation);
    drop(target);
    assert!(!gate.is_held());
    assert!(
        fixture
            .controls
            .reserve_task_update_replay_target(&request)
            .unwrap()
            .is_some(),
        "refusal did not consume the once grant or its pending reservation"
    );
    assert!(
        fixture
            .controls
            .claim(
                QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                fixture.execution,
                fixture.process,
                false
            )
            .unwrap()
            .is_some()
    );
}

#[test]
fn a_duplicate_between_acceptance_and_activation_is_not_lost_or_a_second_claim() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let queue = queues.queue(0).unwrap();
    queue
        .offer_splits(0, vec![Split(1), Split(2), Split(3)], true)
        .unwrap();
    let repeated = queue
        .offer_splits(0, vec![Split(1), Split(2), Split(3)], true)
        .unwrap();
    assert_eq!(repeated.duplicate_sequences.len(), 3);
    let concurrent = Arc::clone(&gate);
    let identity = request.identity();
    let operation = request.envelope().operation_id();
    std::thread::spawn(move || concurrent.observe_duplicate(identity, operation, 0, 1, 3))
        .join()
        .unwrap();
    assert!(
        gate.is_held(),
        "a reserved witness cannot release before accepted activation"
    );
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    crate::execution_fault::activate_terminal_update(
        &fixture.controls,
        identity,
        novarocks_execution_types::OperationOutcome::Accepted,
        true,
        || {
            reservation.activate()?;
            assert!(gate.is_held());
            assert!(!receipt(&fixture, "hit.json").exists());
            assert!(!receipt(&fixture, "exit.json").exists());
            Ok(())
        },
    )
    .unwrap()
    .unwrap();
    assert!(receipt(&fixture, "hit.json").exists());
    assert!(gate.is_held());
    assert!(!receipt(&fixture, "exit.json").exists());
    reservation.acknowledgement_dropped();
    assert_eq!(read_exit(&fixture), ReplayExit::Matched);
    assert!(!gate.is_held());
    assert!(matches!(queue.poll(), SplitPoll::Ready(_)));
}

#[test]
fn actual_action_end_session_eof_and_original_control_deadline_release_input() {
    for ending in [
        "action-end",
        "session-eof",
        "original-deadline",
        "task-close",
        "task-stop",
    ] {
        let mut fixture = controlled_replay(if ending == "original-deadline" {
            500
        } else {
            10_000
        });
        let binding = bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
        let request = request(&fixture);
        let target = fixture
            .controls
            .reserve_task_update_replay_target(&request)
            .unwrap()
            .unwrap();
        let queues = queues(&fixture);
        let task_stop = StopSource::new();
        let gate = TaskUpdateReplayGate::reserve(
            &request,
            &queues,
            target.cancellation(),
            task_stop.view(),
        )
        .unwrap();
        let runtime = runtime();
        let mut reservation = ReplayReservation::new(
            Arc::clone(&gate),
            Arc::clone(&fixture.controls),
            runtime.handle().clone(),
        );
        queues
            .queue(0)
            .unwrap()
            .offer_splits(0, vec![Split(1), Split(2), Split(3)], true)
            .unwrap();
        drop_ack(&fixture, &request, &mut reservation);
        match ending {
            "action-end" => {
                end_fixture(
                    &fixture,
                    QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                    &binding,
                );
            }
            "session-eof" => {
                fixture.runner.end_and_join().unwrap();
            }
            "original-deadline" => {}
            "task-close" => {
                queues.queue(0).unwrap().close();
            }
            "task-stop" => {
                task_stop.request_stop();
            }
            _ => unreachable!(),
        }
        runtime.block_on(await_release(&gate));
        let expected = match ending {
            "task-stop" => ReplayExit::TaskStopped,
            "task-close" => ReplayExit::Closed,
            "session-eof" | "original-deadline" => ReplayExit::AuthorizationEnded,
            "action-end" => ReplayExit::ActionEnded,
            _ => unreachable!(),
        };
        gate.observe_duplicate(
            request.identity(),
            request.envelope().operation_id(),
            0,
            1,
            3,
        );
        assert_eq!(read_exit(&fixture), expected);
        assert!(fixture.controls.action_result().is_ok());
        assert!(!gate.is_held());
        assert_eq!(queues.queue(0).unwrap().stats().duplicate_splits_skipped, 0);
        if ending == "task-close" {
            assert!(matches!(
                queues.queue(0).unwrap().poll(),
                SplitPoll::Exhausted
            ));
        } else {
            assert!(
                matches!(queues.queue(0).unwrap().poll(), SplitPoll::Ready(_)),
                "release does not reopen or replace input"
            );
        }
    }
}

#[test]
fn the_original_deadline_also_bounds_a_reservation_not_yet_accepted() {
    let fixture = controlled_replay(500);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let _reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    runtime.block_on(await_release(&gate));
    assert!(
        fixture
            .controls
            .claimed_task_update_replay(request.identity())
            .is_err(),
        "no accepted update, so no once claim exists"
    );
}

#[test]
fn failure_to_publish_the_real_fault_rolls_back_an_activated_reservation() {
    let fixture = controlled_replay(10_000);
    let binding = bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    let result = crate::execution_fault::activate_terminal_update(
        &fixture.controls,
        request.identity(),
        novarocks_execution_types::OperationOutcome::Accepted,
        true,
        || {
            reservation.activate()?;
            end_fixture(
                &fixture,
                QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop,
                &binding,
            );
            Ok(())
        },
    );
    assert!(result.is_err());
    drop(reservation);
    assert!(!receipt(&fixture, "hit.json").exists());
    assert_eq!(read_exit(&fixture), ReplayExit::ActionEnded);
    assert!(fixture.controls.action_result().is_err());
    assert!(
        !gate.is_held(),
        "a failed boundary never transfers pending-input custody"
    );
    runtime.block_on(await_release(&gate));
}

#[test]
fn an_ordinary_ack_drop_has_no_consumption_authority() {
    let fixture = controlled("task-update-terminal-ack-drop");
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    assert!(
        fixture
            .controls
            .reserve_task_update_replay_target(&request(&fixture))
            .unwrap()
            .is_none()
    );
    let request = request(&fixture);
    let activations = std::cell::Cell::new(0);
    let fault = || {
        crate::execution_fault::activate_terminal_update(
            &fixture.controls,
            request.identity(),
            novarocks_execution_types::OperationOutcome::Accepted,
            true,
            || {
                // This is the ingress's unreserved ordinary-fault branch.
                let claim = fixture
                    .controls
                    .claimed_task_update_replay(request.identity())?;
                assert!(!claim.requires_replay_barrier());
                activations.set(activations.get() + 1);
                Ok(())
            },
        )
    };
    assert!(fault().unwrap().is_some());
    assert!(fault().unwrap().is_none());
    assert_eq!(activations.get(), 1, "ordinary ACK-drop still claims once");
}

#[test]
fn every_target_range_is_required_and_a_duplicate_counts_once() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request_for_nodes(&fixture, &[0, 1]);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    let duplicate = |node, last| {
        gate.observe_duplicate(
            request.identity(),
            request.envelope().operation_id(),
            node,
            1,
            last,
        )
    };
    duplicate(0, 3);
    drop_ack(&fixture, &request, &mut reservation);
    duplicate(0, 3);
    duplicate(2, 3);
    duplicate(1, 2);
    assert!(gate.is_held());
    assert!(!receipt(&fixture, "exit.json").exists());
    duplicate(1, 3);
    assert!(!gate.is_held());
    assert_eq!(read_exit(&fixture), ReplayExit::Matched);
}

#[test]
fn abandoning_a_claim_even_with_all_duplicates_cannot_transfer_or_match() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    crate::execution_fault::activate_terminal_update(
        &fixture.controls,
        request.identity(),
        novarocks_execution_types::OperationOutcome::Accepted,
        true,
        || reservation.activate(),
    )
    .unwrap()
    .unwrap();
    gate.observe_duplicate(
        request.identity(),
        request.envelope().operation_id(),
        0,
        1,
        3,
    );
    assert!(gate.is_held());
    drop(reservation);
    assert!(!gate.is_held());
    assert_eq!(read_exit(&fixture), ReplayExit::RolledBack);
}

#[test]
fn an_exit_publication_failure_releases_input_and_fails_the_session() {
    let fixture = controlled_replay(10_000);
    bind_fixture(&fixture, QueryLifecycleFaultKind::TaskUpdateTerminalAckDrop);
    let request = request(&fixture);
    let target = fixture
        .controls
        .reserve_task_update_replay_target(&request)
        .unwrap()
        .unwrap();
    let queues = queues(&fixture);
    let gate = TaskUpdateReplayGate::reserve(
        &request,
        &queues,
        target.cancellation(),
        StopSource::new().view(),
    )
    .unwrap();
    let runtime = runtime();
    let mut reservation = ReplayReservation::new(
        Arc::clone(&gate),
        Arc::clone(&fixture.controls),
        runtime.handle().clone(),
    );
    drop_ack(&fixture, &request, &mut reservation);
    std::fs::create_dir(receipt(&fixture, "exit.json")).unwrap();
    gate.observe_duplicate(
        request.identity(),
        request.envelope().operation_id(),
        0,
        1,
        3,
    );
    assert!(!gate.is_held());
    assert!(gate.inputs.iter().all(|input| !input.is_held()));
    assert!(
        fixture
            .controls
            .action_result()
            .unwrap_err()
            .contains("exit")
    );
}
