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

//! Observe the private participant transition independently of a successful
//! RPC or a released waiter. Use the actual producer dedupe path for replay.
use super::*;
use crate::test_controls::testkit::{Controlled, bind_statement, controlled, end_fixture};
use novarocks_dev_controls::{QueryLifecycleFaultKind, rpc_binding::fault_binding_path};
use novarocks_worker::runtime_filter::domain::BackendAcceptStatus;

const KIND: QueryLifecycleFaultKind =
    QueryLifecycleFaultKind::RuntimeFilterContributionAckDropRendezvous;

pub(crate) fn accepted_claim(control: &Controlled, execution: QueryExecutionId) -> RpcFaultClaim {
    bind_statement(control, KIND, execution, &control.token);
    let claim = control
        .controls
        .claim_receiver(KIND, execution)
        .unwrap()
        .unwrap();
    claim.record_hit().unwrap();
    claim
}

pub(crate) fn wait_for_seal(participant: &RuntimeFilterParticipant) {
    let retry = &participant.retry;
    let (state, _) = retry
        .changed
        .wait_timeout_while(
            retry.state.lock().unwrap(),
            Duration::from_secs(5),
            |state| !state.sealing,
        )
        .unwrap();
    assert!(
        state.sealing && state.armed.is_some(),
        "seal must still need the original replay"
    );
}

fn exit_path(control: &Controlled) -> std::path::PathBuf {
    fault_binding_path(control.directory.path(), KIND, 0, &control.token)
        .with_extension("exit.json")
}

pub(crate) fn assert_exit(control: &Controlled, expected: ReplayExit) {
    let receipt: serde_json::Value =
        serde_json::from_slice(&std::fs::read(exit_path(control)).unwrap()).unwrap();
    assert_eq!(receipt["reason"], serde_json::json!(expected));
    control.controls.action_result().unwrap();
}

fn armed() -> (
    Controlled,
    Arc<RuntimeFilterParticipant>,
    WorkerRuntimeFilterEnvelope,
) {
    let control = controlled(KIND.as_str());
    let (participant, envelope) = inbound_contribution_participant(None);
    assert_eq!(
        participant.dispatch_envelope(envelope.clone()).status(),
        BackendAcceptStatus::Accepted
    );
    participant
        .arm_accepted_contribution_retry_rendezvous(
            envelope.channel_id(),
            envelope.route_identity().as_contribution().unwrap(),
            accepted_claim(&control, participant.execution_id),
        )
        .unwrap();
    (control, participant, envelope)
}

#[test]
fn only_the_original_contribution_duplicate_matches_and_close_keeps_the_exit() {
    let (control, participant, envelope) = armed();
    let channel = envelope.channel_id();
    let route = *envelope.route_identity();
    let original = route.as_contribution().unwrap();
    let other = WorkerRpcRouteIdentity::contribution(WorkerRpcContributionRouteIdentity::new(
        original.producer_binding_id(),
        UniqueId::new(7, 8),
        original.partition_id(),
        original.sequence(),
    ));
    for (kind, channel, route) in [
        (BackendEnvelopeKind::ProducerClosed, channel, route),
        (
            BackendEnvelopeKind::Contribution,
            RuntimeFilterChannelId::new(channel.get() + 1),
            route,
        ),
        (BackendEnvelopeKind::Contribution, channel, other),
    ] {
        assert!(
            participant
                .retry
                .observe_duplicate(kind, channel, route)
                .is_none()
        );
    }
    assert!(!exit_path(&control).exists());
    assert_eq!(
        participant.dispatch_envelope(envelope.clone()).status(),
        BackendAcceptStatus::Duplicate
    );
    assert_exit(&control, ReplayExit::Matched);
    assert_eq!(
        participant.dispatch_envelope(envelope).status(),
        BackendAcceptStatus::Duplicate
    );
    let snapshot = participant.capture_runtime_filter_observation();
    let streams = snapshot.producer_streams();
    assert_eq!(streams.len(), 1);
    assert_eq!((streams[0].accepted(), streams[0].duplicate()), (1, 2));
    participant
        .close(QueryTerminationReason::QueryTerminationLocalFailure)
        .unwrap();
    assert_exit(&control, ReplayExit::Matched);
}

#[test]
fn accepted_contribution_hold_releases_on_session_end_and_waiter_really_exits() {
    let (mut control, participant, envelope) = armed();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| participant.begin_runtime_filter_seal());
        wait_for_seal(&participant);
        control.runner.end_and_join().unwrap();
        waiter.join().unwrap();
    });
    assert_exit(&control, ReplayExit::AuthorizationEnded);
    assert_eq!(
        participant.dispatch_envelope(envelope).status(),
        BackendAcceptStatus::Duplicate
    );
    assert_exit(&control, ReplayExit::AuthorizationEnded);
}

#[test]
fn ending_the_action_before_duplicate_cannot_give_a_match() {
    let (control, participant, envelope) = armed();
    let binding = novarocks_dev_controls::target_binding::StatementExecutionBinding::new(
        "rpc-tests".into(),
        control.token.clone(),
        0,
        control.process,
        participant.execution_id,
    )
    .unwrap();
    end_fixture(&control, KIND, &binding);
    assert_eq!(
        participant.dispatch_envelope(envelope).status(),
        BackendAcceptStatus::Duplicate
    );
    participant.begin_runtime_filter_seal();
    assert_exit(&control, ReplayExit::ActionEnded);
}

#[test]
fn participant_close_wakes_the_seal_and_rejects_late_replay_and_installation() {
    let (control, participant, envelope) = armed();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| participant.begin_runtime_filter_seal());
        wait_for_seal(&participant);
        participant
            .with_close_hook_for_test(Arc::new(|_, _| Ok(())))
            .close(QueryTerminationReason::QueryTerminationCoordinatorAbort)
            .unwrap();
        waiter.join().unwrap();
    });
    let late = controlled(KIND.as_str());
    assert!(
        participant
            .arm_accepted_contribution_retry_rendezvous(
                envelope.channel_id(),
                envelope.route_identity().as_contribution().unwrap(),
                accepted_claim(&late, participant.execution_id),
            )
            .is_err()
    );
    assert_eq!(
        participant.dispatch_envelope(envelope).status(),
        BackendAcceptStatus::Rejected
    );
    assert_exit(&control, ReplayExit::Closed);
}

#[test]
fn exit_publication_failure_does_not_retain_the_seal_or_retry_the_write() {
    let (control, participant, envelope) = armed();
    let path = exit_path(&control);
    std::fs::create_dir(&path).unwrap();
    std::thread::scope(|scope| {
        let waiter = scope.spawn(|| participant.begin_runtime_filter_seal());
        wait_for_seal(&participant);
        assert_eq!(
            participant.dispatch_envelope(envelope.clone()).status(),
            BackendAcceptStatus::Duplicate
        );
        waiter.join().unwrap();
    });
    std::fs::remove_dir(&path).unwrap();
    assert_eq!(
        participant.dispatch_envelope(envelope).status(),
        BackendAcceptStatus::Duplicate
    );
    assert!(!path.exists());
    assert!(
        control
            .controls
            .action_result()
            .unwrap_err()
            .contains("Action exit")
    );
}

#[test]
fn unreadable_action_end_releases_the_seal_and_fails_the_session() {
    let (control, participant, envelope) = armed();
    let end = fault_binding_path(control.directory.path(), KIND, 0, &control.token)
        .with_extension("end.json");
    std::fs::create_dir(&end).unwrap();
    participant.begin_runtime_filter_seal();
    std::fs::remove_dir(end).unwrap();
    assert_eq!(
        participant.dispatch_envelope(envelope).status(),
        BackendAcceptStatus::Duplicate
    );
    let receipt: serde_json::Value =
        serde_json::from_slice(&std::fs::read(exit_path(&control)).unwrap()).unwrap();
    assert_eq!(receipt["reason"], serde_json::json!(ReplayExit::RolledBack));
    assert!(
        control
            .controls
            .action_result()
            .unwrap_err()
            .contains("Action end")
    );
}
