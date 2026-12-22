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

//! Passive original-governance/deadline boundaries only. These unit probes
//! supply no Backend resource, producer, Scope or credentialed-Join exit proof.

use super::*;
use novarocks_coordination_types::{MonotonicInstant, QueryExecutionErrorKind};
use novarocks_execution_types::{AttemptId, QueryId};
use novarocks_query::coordination::executor::GovernanceObligationSnapshot;
use std::time::{Duration, Instant};

fn activation(actor: u64, generation: u64) -> AttemptActivationIdentity {
    AttemptActivationIdentity::from_parts(
        actor,
        QueryExecutionId::new(QueryId::new(7, 11), AttemptId::new(2).unwrap()).unwrap(),
        generation,
    )
}
fn row(
    activation: AttemptActivationIdentity,
    state: GovernanceObligationState,
) -> GovernanceObligationSnapshot {
    GovernanceObligationSnapshot { activation, state }
}
fn assert_conflict(error: QueryExecutionError) {
    assert_eq!(error.kind(), QueryExecutionErrorKind::Failed);
    assert_eq!(
        error.message(),
        "original governance settlement changed identity or disposition"
    );
}

#[test]
fn original_remote_disposition_survives_replay_and_rejects_conflicting_facts() {
    use GovernanceObligationState::*;
    let original = activation(3, 19);
    for (state, opposite, positive) in [
        (Resolved, RemoteTrackingEnded, true),
        (RemoteTrackingEnded, Resolved, false),
    ] {
        let mut remote = None;
        remember_completed(&mut remote, None).unwrap();
        for pending in [Absent, Registering, Held, Settling] {
            remember_completed(&mut remote, Some(row(original, pending))).unwrap();
            assert!(remote.is_none());
        }
        for _ in 0..2 {
            remember_completed(&mut remote, Some(row(original, state))).unwrap();
        }
        for other in [
            row(original, opposite),
            row(activation(3, 20), state),
            row(activation(4, 19), state),
        ] {
            assert_conflict(remember_completed(&mut remote, Some(other)).unwrap_err());
            let held = remote.as_ref().unwrap();
            assert_eq!(held.activation, original);
            assert_eq!(held.positive, positive);
        }
    }
}

fn monotonic(seconds: u64) -> MonotonicInstant {
    MonotonicInstant::from_origin(Duration::from_secs(seconds))
}

#[test]
fn earlier_original_cut_strictly_shortens_the_same_fixed_absolute_deadline() {
    // One sampled absolute anchor, never sampled again during reconstruction.
    let fixed = Instant::now()
        .checked_add(Duration::from_secs(300))
        .unwrap();
    let end = monotonic(100);
    let original = shorten_deadline(fixed, end, end).unwrap();
    let earlier = shorten_deadline(fixed, end, monotonic(80)).unwrap();
    let earliest = shorten_deadline(fixed, end, monotonic(35)).unwrap();
    assert_eq!(original, fixed);
    assert!(earliest < earlier && earlier < original);
    assert_eq!(fixed.duration_since(earlier), Duration::from_secs(20));
    assert_eq!(fixed.duration_since(earliest), Duration::from_secs(65));
}

#[test]
fn repeated_or_later_cut_never_renews_the_original_absolute_window() {
    let fixed = Instant::now()
        .checked_add(Duration::from_secs(300))
        .unwrap();
    let end = monotonic(100);
    let retained = shorten_deadline(fixed, end, monotonic(80)).unwrap();
    for _ in 0..4 {
        assert_eq!(
            shorten_deadline(fixed, end, monotonic(80)).unwrap(),
            retained
        );
    }
    // A cut beyond the fixed end has zero shortening; it cannot extend end.
    assert_eq!(shorten_deadline(fixed, end, monotonic(120)).unwrap(), fixed);
    assert_eq!(shorten_deadline(fixed, end, monotonic(100)).unwrap(), fixed);
    assert!(retained < fixed);
}

#[test]
fn closure_requires_the_exact_duplicate_free_frozen_roster_for_either_disposition() {
    use novarocks_coordination_types::AttemptNodeExecutionConvergence as C;
    use novarocks_execution_types::NodeExecutionRef;
    let execution = activation(3, 19).execution();
    let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
    let a = NodeExecutionRef::new(
        execution,
        coordinator,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let b = NodeExecutionRef::new(
        execution,
        coordinator,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    let foreign = NodeExecutionRef::new(
        execution,
        coordinator,
        novarocks_cluster_types::testkit::worker_process_id(),
    );
    for rows in [
        vec![a, b],
        vec![b, a],
        vec![a, a],
        vec![a, foreign],
        vec![a],
        vec![],
    ] {
        let expected = rows.len() == 2 && rows.contains(&a) && rows.contains(&b);
        assert_eq!(
            closure_matches_roster(
                &[a, b],
                &AttemptConvergenceClosure::Evidence(
                    rows.iter().map(|p| (*p, C::NeverEstablished)).collect()
                )
            ),
            expected
        );
        assert_eq!(
            closure_matches_roster(
                &[a, b],
                &AttemptConvergenceClosure::RemoteTrackingEnded {
                    exact_node_executions: rows.into(),
                    resolved: Default::default()
                }
            ),
            expected
        );
    }
    assert!(!closure_matches_roster(
        &[a, a],
        &AttemptConvergenceClosure::Evidence(vec![
            (a, C::WorkerProcessReplaced),
            (a, C::ClosureAcknowledged)
        ])
    ));
    assert!(
        closure_matches_roster(&[], &AttemptConvergenceClosure::Evidence(vec![])),
        "a genuinely frozen empty roster is explicit, never unavailable"
    );
}

#[tokio::test(start_paused = true)]
async fn missing_remote_receipt_expires_when_local_await_ends() {
    let identity = activation(3, 19);
    let inventory = BackendCleanupInventory {
        initial_activation: identity,
        active: None,
        preparation: None,
    };
    let deadline = tokio::time::Instant::now() + Duration::from_millis(10);
    let mut wake_at = None;
    assert_eq!(
        exact_closure(&inventory, identity, &[], deadline.into_std(), &mut wake_at).unwrap(),
        None
    );
    assert_eq!(wake_at, Some(deadline.into_std()));
    tokio::time::advance(Duration::from_millis(25)).await;
    let mut wake_at = None;
    assert_eq!(
        exact_closure(&inventory, identity, &[], deadline.into_std(), &mut wake_at).unwrap(),
        Some(false)
    );
    assert_eq!(wake_at, None);
}
