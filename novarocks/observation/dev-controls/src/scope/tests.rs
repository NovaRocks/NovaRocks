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

//! Exercise the private binding boundary and backing reserved before any claim.
use super::*;
use crate::session::DomainGrant;
use crate::testkit::PrivateRoot;
use std::sync::Barrier;
use std::time::Duration;

#[test]
fn shared_observation_backing_is_reserved_at_role_binding() {
    let grants = (0..16)
        .map(|index| DomainGrant {
            domain: "writer-observation".into(),
            grant_id: format!("statement-{index}"),
            parameters: serde_json::json!({}),
        })
        .collect();
    let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
    let scope = SessionScope::bind(
        SessionDeclaration {
            schema_version: 1,
            session_id: "writer-session".into(),
            launch_id: "writer-launch".into(),
            role: SessionRole::Worker,
            lifetime_millis: 5000,
            liveness_socket: "/tmp/novarocks-observation-test.sock".into(),
            handshake_secret: "x".repeat(32),
            domain_grants: grants,
        },
        process,
        Instant::now() + Duration::from_secs(5),
    )
    .unwrap();
    let backing = scope.inner.state.lock().unwrap().observations.as_ptr();
    for grant in scope.grants_for("writer-observation") {
        let mut claim = grant.claim_once(process).unwrap();
        claim.record_hit().unwrap();
        drop(claim);
        assert_eq!(
            scope.inner.state.lock().unwrap().observations.as_ptr(),
            backing
        );
    }
    let observations = scope.observations();
    assert_eq!(observations.len(), 48);
    for (index, events) in observations.as_chunks::<3>().0.iter().enumerate() {
        let grant_id = format!("statement-{index}");
        assert!(
            events.iter().all(|event| {
                event.domain == "writer-observation" && event.grant_id == grant_id
            })
        );
        assert_eq!(
            [events[0].event, events[1].event, events[2].event],
            ["claimed", "hit", "claim-released"]
        );
    }
}

#[test]
fn exact_process_once_claim_and_close_are_linearized() {
    let root = PrivateRoot::create();
    let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
    let scope = SessionScope::bind(
        root.declaration(1000),
        process,
        Instant::now() + Duration::from_secs(1),
    )
    .unwrap();
    assert!(scope.grants_for("other-domain").is_empty());
    let grant = scope.grants_for("test-domain").pop().unwrap();
    assert!(
        grant
            .claim_once(ProcessBinding::Worker(
                novarocks_cluster_types::testkit::worker_process_id()
            ))
            .is_err()
    );
    let barrier = Arc::new(Barrier::new(12));
    let count = std::thread::scope(|threads| {
        let workers = (0..12)
            .map(|_| {
                let grant = grant.clone();
                let barrier = barrier.clone();
                threads.spawn(move || {
                    barrier.wait();
                    grant.claim_once(process).is_ok()
                })
            })
            .collect::<Vec<_>>();
        // Join every helper, irrespective of which claimant wins.
        let mut wins = 0;
        for worker in workers {
            wins += usize::from(worker.join().unwrap());
        }
        wins
    });
    assert_eq!(count, 1);
    assert_eq!(scope.observations().len(), 2);
    scope.close(CloseCause::ExplicitEnd);
    assert!(grant.claim_once(process).is_err());
    assert!(!grant.cancellation().is_active());
}

#[test]
fn controlled_clock_expiration_does_not_renew_or_reopen() {
    let root = PrivateRoot::create();
    let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
    let deadline = Instant::now() + Duration::from_secs(1);
    let scope = SessionScope::bind(root.declaration(1000), process, deadline).unwrap();
    assert!(scope.is_active_at(deadline - Duration::from_nanos(1)));
    assert!(!scope.is_active_at(deadline));
    assert!(!scope.is_active_at(deadline - Duration::from_secs(1)));
    assert_eq!(scope.close_cause(), Some(CloseCause::Deadline));
    assert!(
        scope.grants_for("test-domain")[0]
            .claim_once(process)
            .is_err()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn scope_cancellation_wakes_waiters_and_hit_is_only_an_observation() {
    let root = PrivateRoot::create();
    let process = ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id());
    let scope = SessionScope::bind(
        root.declaration(1000),
        process,
        Instant::now() + Duration::from_secs(1),
    )
    .unwrap();
    let mut claim = scope.grants_for("test-domain")[0]
        .claim_once(process)
        .unwrap();
    claim.record_hit().unwrap();
    assert!(claim.record_hit().is_err());
    let cancellation = claim.cancellation();
    scope.close(CloseCause::RoleStopped);
    tokio::time::timeout(Duration::from_millis(100), cancellation.cancelled())
        .await
        .unwrap();
    drop(claim);
    assert_eq!(
        scope
            .observations()
            .iter()
            .map(|o| o.event)
            .collect::<Vec<_>>(),
        ["claimed", "hit", "claim-released"]
    );
}

#[test]
fn memory_probe_permissions_follow_the_original_role_and_order() {
    use crate::memory::{PROBE_DOMAIN, ProbeControl, ProbePlan, ProbeStep::*, ProbeWindow};
    let root = PrivateRoot::create();
    let window = ProbeWindow {
        directory: root.path().to_owned(),
        plan: ProbePlan::Trigger,
        participants: vec!["original".into()],
    };
    let mut declaration = root.declaration(5000);
    let process =
        ProcessBinding::Coordinator(novarocks_cluster_types::testkit::coordinator_process_id());
    declaration.role = SessionRole::Coordinator;
    declaration.domain_grants[0].parameters = serde_json::to_value(&window).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let ordinary = SessionScope::bind(declaration.clone(), process, deadline).unwrap();
    assert!(ProbeControl::bind(&ordinary).unwrap().is_none());
    declaration.domain_grants[0].domain = PROBE_DOMAIN.into();
    let scope = SessionScope::bind(declaration.clone(), process, deadline).unwrap();
    let mut control = ProbeControl::bind(&scope).unwrap().unwrap();
    assert!(window.request(Prepare).is_err());
    assert!(window.request(Trigger).is_err());
    assert_eq!(control.poll_step().unwrap(), None);
    window.request(Drain).unwrap();
    assert_eq!(control.poll_step().unwrap(), Some(Drain));
    assert_eq!(control.poll_step().unwrap(), None);
    assert!(control.acknowledge(Trigger).is_err());
    control.acknowledge(Drain).unwrap();
    assert!(control.acknowledge(Drain).is_err());
    assert!(window.request(Drain).is_err());
    window.request(Trigger).unwrap();
    assert_eq!(control.poll_step().unwrap(), Some(Trigger));
    scope.close(CloseCause::Disconnected);
    assert!(!control.active());
    assert!(control.acknowledge(Trigger).is_err());
    assert!(!window.completed(Trigger).unwrap());
    drop(control);
    assert_eq!(scope.observations().last().unwrap().event, "claim-released");
    declaration.role = SessionRole::Worker;
    let foreign = SessionScope::bind(
        declaration,
        ProcessBinding::Worker(novarocks_cluster_types::testkit::worker_process_id()),
        deadline,
    )
    .unwrap();
    assert!(ProbeControl::bind(&foreign).is_err());
}
