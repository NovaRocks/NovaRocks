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

//! Deterministic ledger sequences protect protocol decisions. The host owns
//! rich receipt retention, actual transport exit and physical request aliases.
use super::*;
use novarocks_cluster_types::{CoordinatorProcessId, WorkerProcessId};
use novarocks_coordination_types::IdSeed;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use std::time::Duration;

fn time(ms: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_millis(ms))
}
fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(17, 23), AttemptId::new(1).unwrap()).unwrap()
}
fn activation() -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(1, execution(), 1)
}
fn p(n: u8) -> NodeExecutionRef {
    let mut bytes = [0; 16];
    bytes[6] = 0x70;
    bytes[8] = 0x80;
    bytes[15] = n;
    NodeExecutionRef::new(
        execution(),
        CoordinatorProcessId::try_from_bytes(bytes).unwrap(),
        WorkerProcessId::try_from_bytes(bytes).unwrap(),
    )
}
fn action(n: u64) -> AttemptActionId {
    AttemptActionId::new(std::num::NonZeroU64::new(n).unwrap())
}
fn ids() -> OperationIds {
    OperationIds::new(IdSeed::new(19, 29))
}
fn ledger(n: u8, mode: StandDownMode) -> NodeExecutionStandDownLedger {
    ledger_until(n, mode, 100)
}
fn ledger_until(n: u8, mode: StandDownMode, end: u64) -> NodeExecutionStandDownLedger {
    let mut ledger = NodeExecutionStandDownLedger::new(
        activation(),
        &(1..=n).map(p).collect::<Vec<_>>(),
        OperationWaitCaps::DEFAULT,
    );
    for i in 1..=n {
        ledger
            .observe_dispatch(
                p(i),
                action(i.into()),
                ids().issue(),
                Dispatch::TransportOwned,
            )
            .unwrap();
    }
    ledger.begin(mode, time(end)).unwrap();
    ledger
}
fn cancelled() -> StandDownMode {
    StandDownMode::Abort(NodeExecutionStandDownCause::LogicalExecutionCancelled)
}
fn issue(
    l: &mut NodeExecutionStandDownLedger,
    now: u64,
    n: u64,
    ids: &mut OperationIds,
) -> AbortDispatch {
    for _ in 0..8 {
        match l.poll_next_abort(time(now), action(n), ids).unwrap() {
            AbortPoll::Issued(dispatch) => return dispatch,
            AbortPoll::Progressed => {}
            other => panic!("expected a ready Abort, got {other:?}"),
        }
    }
    panic!("fixture expected bounded ready progress")
}
fn settle(
    l: &mut NodeExecutionStandDownLedger,
    now: u64,
    d: AbortDispatch,
    s: AbortIssueSettlement,
) -> Result<(), NodeExecutionStandDownError> {
    l.settle(
        time(now),
        activation(),
        d.action,
        d.request.node_execution(),
        d.request.envelope().operation_id(),
        s,
    )
}
fn worker(closure: WorkerClosure) -> AbortIssueSettlement {
    AbortIssueSettlement::Worker {
        outcome: match closure {
            WorkerClosure::Aborting(_) => OperationOutcome::Accepted,
            WorkerClosure::Gone(_) => OperationOutcome::Gone,
            _ => OperationOutcome::NodeExecutionTerminalReceipt,
        },
        closure,
    }
}

#[test]
fn uncontacted_and_empty_rosters_have_no_remote_responsibility() {
    for roster in [vec![], vec![p(1)]] {
        let mut l =
            NodeExecutionStandDownLedger::new(activation(), &roster, OperationWaitCaps::DEFAULT);
        assert_eq!(l.headers_ready(), roster.is_empty());
        l.begin(cancelled(), time(100)).unwrap();
        assert!(l.closure_confirmed());
        assert!(matches!(
            l.poll_next_abort(time(0), action(1), &mut ids()),
            Ok(AbortPoll::Idle)
        ));
    }
}

#[test]
fn pending_header_is_already_an_abort_responsibility() {
    let mut l = ledger(1, cancelled());
    let d = issue(&mut l, 0, 1, &mut ids());
    assert_eq!(d.request.node_execution(), p(1));
    assert!(!l.closure_confirmed());
}

#[test]
fn abort_replay_respects_backoff_and_reuses_the_seeded_operation() {
    let mut l = ledger(2, cancelled());
    let mut ids = ids();
    let first = issue(&mut l, 0, 1, &mut ids);
    settle(&mut l, 0, first, AbortIssueSettlement::TransportUnknown).unwrap();
    let second = issue(&mut l, 0, 2, &mut ids);
    assert_ne!(
        first.request.node_execution(),
        second.request.node_execution()
    );
    settle(&mut l, 0, second, AbortIssueSettlement::DefinitelyUnsent).unwrap();
    let replay = issue(&mut l, 50, 3, &mut ids);
    assert_eq!(
        first.request.node_execution(),
        replay.request.node_execution()
    );
    assert_eq!(
        first.request.envelope().operation_id(),
        replay.request.envelope().operation_id()
    );
    assert_ne!(first.action, replay.action);
}

#[test]
fn both_real_retry_settlements_wait_fifty_ms_from_arrival_and_duplicates_do_not_renew() {
    for settlement in [
        AbortIssueSettlement::TransportUnknown,
        AbortIssueSettlement::DefinitelyUnsent,
    ] {
        let mut l = ledger(1, cancelled());
        let mut ids = ids();
        let d = issue(&mut l, 0, 1, &mut ids);
        settle(&mut l, 9, d, settlement).unwrap();
        assert_eq!(l.next_abort_at(time(10)), Some(time(59)));
        settle(&mut l, 20, d, settlement).unwrap();
        assert_eq!(l.next_abort_at(time(20)), Some(time(59)));
        assert!(matches!(
            l.poll_next_abort(time(58), action(2), &mut ids).unwrap(),
            AbortPoll::Idle
        ));
        assert_eq!(
            issue(&mut l, 59, 2, &mut ids)
                .request
                .envelope()
                .operation_id(),
            d.request.envelope().operation_id()
        );
    }
}

#[test]
fn sibling_can_dispatch_during_backoff_and_cleanup_has_one_deadline() {
    let mut l = ledger(2, cancelled());
    let mut ids = ids();
    let first = issue(&mut l, 0, 1, &mut ids);
    settle(&mut l, 0, first, AbortIssueSettlement::TransportUnknown).unwrap();
    let sibling = issue(&mut l, 10, 2, &mut ids);
    assert_ne!(
        first.request.node_execution(),
        sibling.request.node_execution()
    );
    let replay = issue(&mut l, 50, 3, &mut ids);
    assert_eq!(
        first.request.envelope().operation_id(),
        replay.request.envelope().operation_id()
    );
    assert_eq!(
        replay.request.envelope().max_wait().get(),
        Duration::from_millis(50)
    );
    settle(&mut l, 50, replay, AbortIssueSettlement::DefinitelyUnsent).unwrap();
    assert!(matches!(
        l.poll_next_abort(time(100), action(4), &mut ids),
        Ok(AbortPoll::Idle)
    ));
}
#[test]
fn every_worker_closing_state_acknowledges_closure() {
    for closure in [
        WorkerClosure::Aborting(novarocks_execution_types::AbortCause::QueryFailed),
        WorkerClosure::Releasing,
        WorkerClosure::TerminalRetained(Some(novarocks_execution_types::AbortCause::QueryFailed)),
        WorkerClosure::Gone(Some(novarocks_execution_types::AbortCause::QueryFailed)),
    ] {
        let mut l = ledger(1, cancelled());
        let d = issue(&mut l, 0, 1, &mut ids());
        settle(&mut l, 1, d, worker(closure)).unwrap();
        assert!(l.closure_confirmed());
        assert!(l.remote_tracking_ended());
        assert_eq!(l.next_abort_at(time(100)), None);
    }
}

#[test]
fn invalid_worker_outcome_and_foreign_actions_preserve_original_issue() {
    let mut l = ledger(1, cancelled());
    let d = issue(&mut l, 0, 1, &mut ids());
    assert_eq!(
        settle(
            &mut l,
            0,
            d,
            AbortIssueSettlement::Worker {
                outcome: OperationOutcome::OwnerFailed,
                closure: WorkerClosure::Gone(Some(
                    novarocks_execution_types::AbortCause::QueryFailed
                ))
            }
        ),
        Err(NodeExecutionStandDownError::InvalidWorkerSettlement)
    );
    assert_eq!(
        l.settle(
            time(0),
            activation(),
            action(9),
            p(1),
            d.request.envelope().operation_id(),
            worker(WorkerClosure::Gone(Some(
                novarocks_execution_types::AbortCause::QueryFailed
            )))
        ),
        Err(NodeExecutionStandDownError::UnknownAction)
    );
    assert_eq!(
        l.settle(
            time(0),
            activation(),
            d.action,
            p(2),
            d.request.envelope().operation_id(),
            worker(WorkerClosure::Gone(Some(
                novarocks_execution_types::AbortCause::QueryFailed
            )))
        ),
        Err(NodeExecutionStandDownError::IdentityMismatch)
    );
    assert_eq!(
        l.snapshot(p(1)).unwrap().issue_state,
        Some(AbortNodeExecutionIssueState::AwaitingSettlement)
    );
}

#[test]
fn late_worker_receipt_settles_original_operation_without_regressing_the_newer_action() {
    let mut l = ledger(1, cancelled());
    let mut ids = ids();
    let first = issue(&mut l, 0, 1, &mut ids);
    settle(&mut l, 0, first, AbortIssueSettlement::TransportUnknown).unwrap();
    let second = issue(&mut l, 50, 2, &mut ids);
    settle(
        &mut l,
        51,
        first,
        worker(WorkerClosure::TerminalRetained(Some(
            novarocks_execution_types::AbortCause::QueryFailed,
        ))),
    )
    .unwrap();
    settle(&mut l, 52, second, AbortIssueSettlement::DefinitelyUnsent).unwrap();
    assert_eq!(
        l.snapshot(p(1)).unwrap().closure,
        NodeExecutionClosureState::TerminalRetained
    );
    assert_eq!(
        l.snapshot(p(1)).unwrap().issue_state,
        Some(AbortNodeExecutionIssueState::WorkerSettled)
    );
    assert_eq!(l.next_abort_at(time(52)), None);
}

#[test]
fn stale_transport_settlement_cannot_retract_new_authority_or_reset_its_retry() {
    let mut l = ledger_until(1, cancelled(), 200);
    let mut ids = ids();
    let first = issue(&mut l, 0, 1, &mut ids);
    settle(&mut l, 0, first, AbortIssueSettlement::TransportUnknown).unwrap();
    let second = issue(&mut l, 50, 2, &mut ids);
    settle(&mut l, 55, first, AbortIssueSettlement::DefinitelyUnsent).unwrap();
    assert_eq!(
        l.snapshot(p(1)).unwrap().issue_state,
        Some(AbortNodeExecutionIssueState::AwaitingSettlement)
    );
    settle(&mut l, 60, second, AbortIssueSettlement::TransportUnknown).unwrap();
    settle(&mut l, 80, first, AbortIssueSettlement::TransportUnknown).unwrap();
    assert_eq!(l.next_abort_at(time(80)), Some(time(160)));
}

#[test]
fn worker_closure_retains_first_branch_even_when_terminal_arrives_first() {
    let mut l = ledger(1, cancelled());
    let d = issue(&mut l, 0, 1, &mut ids());
    settle(
        &mut l,
        0,
        d,
        worker(WorkerClosure::TerminalRetained(Some(
            novarocks_execution_types::AbortCause::QueryFailed,
        ))),
    )
    .unwrap();
    settle(
        &mut l,
        1,
        d,
        worker(WorkerClosure::Aborting(
            novarocks_execution_types::AbortCause::QueryFailed,
        )),
    )
    .unwrap();
    assert_eq!(
        l.snapshot(p(1)).unwrap().closure,
        NodeExecutionClosureState::TerminalRetained
    );
    assert_eq!(
        settle(&mut l, 2, d, worker(WorkerClosure::Releasing)),
        Err(NodeExecutionStandDownError::ConflictingWorkerSettlement)
    );
    assert_eq!(
        settle(
            &mut l,
            2,
            d,
            worker(WorkerClosure::Aborting(AbortCause::PeerTaskFailed))
        ),
        Err(NodeExecutionStandDownError::ConflictingWorkerSettlement)
    );
    settle(
        &mut l,
        3,
        d,
        worker(WorkerClosure::Gone(Some(
            novarocks_execution_types::AbortCause::QueryFailed,
        ))),
    )
    .unwrap();
    settle(
        &mut l,
        4,
        d,
        worker(WorkerClosure::TerminalRetained(Some(
            novarocks_execution_types::AbortCause::QueryFailed,
        ))),
    )
    .unwrap();
    assert_eq!(
        l.snapshot(p(1)).unwrap().closure,
        NodeExecutionClosureState::Gone
    );
}

#[test]
fn failed_closed_preserves_residual_and_positive_registry_fact_can_finish_it() {
    let mut l = ledger(1, cancelled());
    let d = issue(&mut l, 0, 1, &mut ids());
    settle(&mut l, 0, d, AbortIssueSettlement::FailedClosed).unwrap();
    assert_eq!(
        l.snapshot(p(1)).unwrap().issue_state,
        Some(AbortNodeExecutionIssueState::FailedClosed)
    );
    assert!(!l.closure_confirmed());
    l.observe_registry(
        time(1),
        p(1),
        RegistryNodeExecutionConvergence::WorkerProcessReplaced,
    )
    .unwrap();
    assert!(l.closure_confirmed());
    settle(&mut l, 2, d, worker(WorkerClosure::Releasing)).unwrap();
    assert_eq!(
        l.snapshot(p(1)).unwrap().closure,
        NodeExecutionClosureState::WorkerProcessReplaced
    );
}

#[test]
fn finite_tracking_is_not_a_resource_proof_and_never_erases_positive_evidence() {
    let mut l = ledger(2, cancelled());
    assert_eq!(
        l.observe_registry(
            time(99),
            p(1),
            RegistryNodeExecutionConvergence::RemoteTrackingEnded
        ),
        Err(NodeExecutionStandDownError::WrongState)
    );
    l.observe_registry(
        time(0),
        p(1),
        RegistryNodeExecutionConvergence::ClosureAcknowledged,
    )
    .unwrap();
    l.observe_registry(
        time(100),
        p(1),
        RegistryNodeExecutionConvergence::RemoteTrackingEnded,
    )
    .unwrap();
    l.observe_registry(
        time(100),
        p(2),
        RegistryNodeExecutionConvergence::RemoteTrackingEnded,
    )
    .unwrap();
    assert!(l.remote_tracking_ended());
    assert!(!l.closure_confirmed());
    assert_eq!(
        l.snapshot(p(1)).unwrap().closure,
        NodeExecutionClosureState::ClosureAcknowledged
    );
    l.observe_registry(
        time(101),
        p(2),
        RegistryNodeExecutionConvergence::WorkerProcessReplaced,
    )
    .unwrap();
    assert!(l.closure_confirmed());
}

#[test]
fn successful_cleanup_observes_remote_facts_without_stop_or_abort() {
    let mut l = ledger(1, StandDownMode::SuccessfulCleanup);
    assert!(matches!(
        l.poll_next_abort(time(0), action(1), &mut ids()).unwrap(),
        AbortPoll::Idle
    ));
    assert_eq!(l.next_abort_at(time(100)), None);
    l.observe_registry(
        time(1),
        p(1),
        RegistryNodeExecutionConvergence::ClosureAcknowledged,
    )
    .unwrap();
    assert!(l.closure_confirmed());
}

#[test]
fn deadline_only_shortens_and_idle_does_not_self_wake() {
    let mut l = ledger(1, cancelled());
    let d = issue(&mut l, 0, 1, &mut ids());
    assert_eq!(l.next_abort_at(time(0)), None);
    l.shorten_remote_deadline(time(500));
    assert_eq!(
        l.observe_registry(
            time(99),
            p(1),
            RegistryNodeExecutionConvergence::RemoteTrackingEnded
        ),
        Err(NodeExecutionStandDownError::WrongState)
    );
    l.shorten_remote_deadline(time(50));
    l.observe_registry(
        time(50),
        p(1),
        RegistryNodeExecutionConvergence::RemoteTrackingEnded,
    )
    .unwrap();
    settle(&mut l, 51, d, AbortIssueSettlement::TransportUnknown).unwrap();
    assert_eq!(l.next_abort_at(time(51)), None);
}

#[test]
fn abort_backoff_cannot_outlive_the_original_cut() {
    let mut l = ledger_until(1, cancelled(), 25);
    let mut ids = ids();
    let first = issue(&mut l, 0, 1, &mut ids);
    settle(&mut l, 0, first, AbortIssueSettlement::TransportUnknown).unwrap();
    assert_eq!(l.next_abort_at(time(0)), Some(time(25)));
    assert!(matches!(
        l.poll_next_abort(time(25), action(2), &mut ids),
        Ok(AbortPoll::Idle)
    ));
    assert_eq!(l.next_abort_at(time(25)), None);
}
