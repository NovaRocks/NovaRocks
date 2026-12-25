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

use super::node_support::*;

fn replay(same_material: bool) -> Command {
    Command::ReplayHeader {
        semantics: semantics(),
        same_material,
    }
}

#[test]
fn exact_creation_replays_share_one_job_and_read_only_published_versions() {
    let mut m = Model::active();
    let first = m.rpc(77, 1, create(1));
    assert!(matches!(first.as_slice(), [
        Effect::Accept { task: id, measured_bytes: 14, .. },
        Effect::PublishTask { snapshot, .. },
        Effect::Reply(_)
    ] if *id == task(1) && !snapshot.installed() && snapshot.state() == TaskState::Planned));
    expect(&first, OperationOutcome::Accepted);
    for installed in [false, true] {
        if installed {
            m.send(install(1));
        }
        let duplicate = m.rpc(77, 10, create(1));
        assert_eq!(duplicate.len(), 1);
        expect(&duplicate, OperationOutcome::Idempotent);
        assert_ne!(reply(&first).request.token, reply(&duplicate).request.token);
        assert!(
            matches!(reply(&duplicate).body.as_ref(), Body::Create { receipt, .. }
            if receipt.current_status() == m.core.status(task(1)).unwrap() && receipt.current_status().installed() == installed)
        );
    }
    m.send(Input::ReadyToRun { task: task(1) });
    m.finish(true);
    m.send(exited(1));
    expect(&m.command(create(1)), OperationOutcome::Idempotent);
    expect(&m.command(create(2)), OperationOutcome::Accepted);
}

#[test]
fn each_creation_is_decided_at_its_own_time_and_overflow_only_refuses_that_input() {
    let mut m = Model::active();
    m.now = at(2);
    expect(&m.rpc(42, 3, create(1)), OperationOutcome::Accepted);
    m.now = at(3);
    let late = m.rpc(43, 3, create(2));
    expect(&late, OperationOutcome::OperationTimedOut);
    assert_eq!(late.len(), 1);
    assert!(m.core.status(task(2)).is_none());
    let mut overflow = create(2);
    if let Command::Create { cost, .. } = &mut overflow {
        cost.structural_bytes = u64::MAX;
    }
    expect(&m.command(overflow), OperationOutcome::ResourceExhausted);
    assert!(m.core.status(task(2)).is_none());
    expect(&m.command(create(2)), OperationOutcome::Accepted);
    assert_eq!(m.state(1), TaskState::Planned);
}

#[test]
fn ready_can_only_start_one_installed_task_and_publishes_running_first() {
    let mut m = Model::active();
    for n in 1..=3 {
        expect(&m.command(create(n)), OperationOutcome::Accepted);
    }
    let ready = || Input::ReadyToRun { task: task(1) };
    assert!(m.send(ready()).is_empty());
    m.send(install(1));
    let start = m.send(ready());
    assert!(
        matches!(start.as_slice(), [Effect::PublishTask { snapshot, .. }, Effect::PermitStart { .. }]
        if snapshot.installed() && snapshot.state() == TaskState::Running)
    );
    assert!(m.send(ready()).is_empty());
    assert_eq!(m.state(2), TaskState::Planned);
}

#[test]
fn a_queued_cancellation_waits_for_actual_exit_without_starting_a_receiver() {
    let mut m = Model::active();
    m.command(create(1));
    let cancel = m.command(cancel());
    assert!(matches!(
        cancel.as_slice(),
        [
            Effect::PublishConclusion { .. },
            Effect::PublishTask { .. },
            Effect::StopTask { .. },
            Effect::Reply(_)
        ]
    ));
    assert!(m.core.decided_task(task(1)).is_none());
    let joined = m.send(exited(1));
    assert_eq!(retirement(&joined), None);
    let record = m.core.decided_task(task(1)).unwrap();
    assert_eq!(record.status().state(), TaskState::Canceled);
    assert!(!record.status().installed());
    assert!(record.convergence().actual_stopped());
}

#[test]
fn prepare_returning_after_abort_gets_cleanup_but_no_start_permission() {
    let mut m = Model::active();
    m.command(create(1));
    m.command(abort());
    assert!(m.send(install(1)).is_empty());
    assert!(m.send(Input::ReadyToRun { task: task(1) }).is_empty());
    assert_eq!(
        retirement(&m.finish(false)),
        Some(TaskIngressRetirement::FailureStop)
    );
    let exit = m.send(exited(1));
    assert!(matches!(exit.last(), Some(Effect::ReleaseHost)));
    assert_eq!(m.state(1), TaskState::Aborted);
}

#[test]
fn materialization_owns_all_header_replay_decisions_and_preserves_typed_errors() {
    let mut m = Model::establishing();
    expect(&m.command(create(1)), OperationOutcome::NotReady);
    assert!(m.rpc(2, 10, replay(true)).is_empty());
    let refusal = typed_resource_refusal();
    let failed = m.send(Input::Materialized {
        result: Err(refusal.clone()),
    });
    let AdmissionRefusal::Domain(outcome, failure) = refusal else {
        unreachable!()
    };
    let refusal = DomainRefusal { outcome, failure };
    assert!(matches!(reply(&failed).body.as_ref(), Body::Domain(original) if *original == refusal));
    assert!(failed.iter().any(|e| matches!(e, Effect::HeaderDecided { decision } if decision.outcome == Err(refusal.clone()))));
    assert_eq!(m.core.state(), NodeExecutionState::Aborting);
    assert!(matches!(
        m.send(Input::MaterializationExited).as_slice(),
        [Effect::ReleaseHost]
    ));
}

#[test]
fn credential_equality_and_immutable_fields_are_both_needed_for_header_replay() {
    let mut m = Model::establishing();
    assert!(m.rpc(2, 5, replay(true)).is_empty());
    let activated = m.send(materialized());
    expect(&activated, OperationOutcome::Idempotent);
    assert!(
        matches!(activated.first(), Some(Effect::HeaderDecided { decision }) if decision.outcome == Ok(OperationOutcome::Accepted))
    );
    expect(
        &m.rpc(2, 5, replay(false)),
        OperationOutcome::NodeExecutionConflict,
    );
    expect(
        &m.rpc(3, 5, replay(true)),
        OperationOutcome::NodeExecutionConflict,
    );
    let mut changed = semantics();
    changed.catalog = ContentFingerprint::from_bytes([7; 16]);
    expect(
        &m.rpc(
            2,
            5,
            Command::ReplayHeader {
                semantics: changed,
                same_material: true,
            },
        ),
        OperationOutcome::NodeExecutionConflict,
    );
}

#[test]
fn timing_out_one_header_waiter_does_not_cancel_materialization_or_another_waiter() {
    let mut m = Model::establishing();
    m.rpc(2, 2, replay(true));
    m.rpc(2, 7, replay(true));
    assert_eq!(m.core.next_due(at(0)), Some(at(2)));
    let timeout = m.due(2, 0, false);
    assert_eq!(reply(&timeout).result, RequestResult::TimeoutWhileAccepted);
    let activated = m.send(materialized());
    expect(&activated, OperationOutcome::Idempotent);
    assert_ne!(
        reply(&timeout).request.token,
        reply(&activated).request.token
    );
}

#[test]
fn materialization_panic_is_a_real_join_and_prevents_future_takeover() {
    let mut m = Model::establishing();
    let failed = m.send(Input::JobPanicked(JobPanic::Materialize {
        refusal: Box::new(typed_resource_refusal()),
    }));
    assert!(matches!(
        failed.first(),
        Some(Effect::CloseExternalAdmission { .. })
    ));
    assert!(matches!(failed.last(), Some(Effect::ReleaseHost)));
    expect(
        &m.command(create(1)),
        OperationOutcome::NodeExecutionTerminalReceipt,
    );
}

#[test]
fn preparation_failure_is_sealed_at_actual_exit_and_does_not_lose_to_later_close() {
    use novarocks_execution_types::{TaskFailure, TaskFailurePhase};
    let mut m = Model::active();
    m.command(create(1));
    let mut failure = completion_failure(3);
    if let TaskConclusion::Terminated(TerminationDetail::Failed(detail)) = &mut failure.conclusion {
        *detail = TaskFailure::new_in_phase(
            detail.fact(),
            detail.detail().clone(),
            TaskFailurePhase::Preparation,
        );
    }
    m.send(propose([failure]));
    m.command(abort());
    assert_eq!(m.state(1), TaskState::Failing);
    let exit = m.send(exited(1));
    assert!(matches!(exit.last(), Some(Effect::ReleaseHost)));
    let decided = m.core.decided_task(task(1)).unwrap();
    assert_eq!(decided.status().state(), TaskState::Failed);
    assert!(!decided.status().installed());
    assert_eq!(decided.source(), Some(SourceId(3)));
}

#[test]
fn an_unknown_or_foreign_task_cannot_create_a_local_stop_latch() {
    use novarocks_cluster_types::WorkerProcessId;
    use novarocks_execution_types::{StageId, TaskId};
    let mut m = Model::active();
    expect(
        &m.command(cancel()),
        OperationOutcome::InvalidStateOrRequest,
    );
    let foreign = TaskIdentity::new(
        node_execution().query_execution_id(),
        StageId::new(1).unwrap(),
        TaskId::new(1).unwrap(),
        WorkerProcessId::try_from_bytes(bytes(9)).unwrap(),
    );
    expect(
        &m.command(Command::InspectCreation { task: foreign }),
        OperationOutcome::IdentityMismatch,
    );
    expect(
        &m.command(Command::Cancel {
            task: foreign,
            reason: CancelReason::UpstreamNoLongerNeeded,
        }),
        OperationOutcome::IdentityMismatch,
    );
    expect(&m.command(create(1)), OperationOutcome::Accepted);
    assert_eq!(m.state(1), TaskState::Planned);
}
