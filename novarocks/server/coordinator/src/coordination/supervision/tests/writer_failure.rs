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
use crate::task_execution::profile_diagnostics::{
    ProfileDiagnosticClosure, ProfileDiagnosticMissing, ProfileTaskDiagnostic,
};
use novarocks_attempt::input::AttemptInput;
use novarocks_coordination_types::MonotonicClock;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn activation_pending_at_failure_still_closes_the_original_split_source() {
    for fault in [Fault::Activated, Fault::Bootstrap] {
        let mut rig = Rig::new().await;
        let split = Arc::new(OriginalSplitObservation::default());
        let mut c = rig.start(Some(split.clone())).await;
        let err = c.outcome(&[fault]).await.unwrap_err();
        assert!(err.execution_failure().is_some());
        rig.finish(c, Retired::BySupervisor).await;
        assert_eq!(split.closes.load(Ordering::Acquire), 1);
        assert_eq!(split.drops.load(Ordering::Acquire), 1);
        assert!(rig.peer.applied_requests().is_empty());
        rig.drain(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn activation_prepared_after_the_round_clock_was_read_still_starts_the_attempt() {
    let mut rig = Rig::new().await;
    let mut c = rig.start(None).await;
    rig.worker(&c);
    // The activation job stamps its core on another thread. It can finish after
    // the writer read this round's clock and still enter this round's batch.
    let clock = rig.bootstrap.as_ref().unwrap().clock.clone();
    let prepared_at = MonotonicClock::now(clock.as_ref()).saturating_add(Duration::from_millis(1));
    c.slot().slot.with_prepared(|material| {
        material
            .core
            .apply(prepared_at, AttemptInput::Timer)
            .unwrap();
    });
    let outcome = c.outcome(&[]).await;
    assert!(outcome.is_ok(), "{outcome:?}");
    rig.finish(c, Retired::ByWriter).await;
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn interrupted_before_launch_aborts_the_dispatched_header_only() {
    let mut rig = Rig::new().await;
    let mut c = rig.start(None).await;
    rig.peer
        .accept_abort(c.logical.probe.node_executions.lock().unwrap()[0]);
    assert!(c.outcome(&[Fault::HeaderRegistered]).await.is_err());
    rig.finish(c, Retired::BySupervisor).await;
    assert_eq!(rig.peer.control_requests(), 1);
    assert!(rig.peer.subscription_requests().is_empty());
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn takeover_joins_the_original_ack_and_releases_materials_even_before_release_started() {
    for fault in [
        Fault::RootAckClaimed,
        Fault::BeforeRelease,
        Fault::ReleaseRegistered,
    ] {
        let mut rig = Rig::new().await;
        let mut c = rig.start(None).await;
        rig.worker(&c);
        let slot = c.slot().slot.clone();
        let ready = c.outcome(&[fault]).await;
        if fault == Fault::BeforeRelease {
            assert!(ready.is_ok(), "{ready:?}");
        }
        rig.finish(c, Retired::BySupervisor).await;
        assert!(slot.exit.wait().await.is_ok());
        if fault == Fault::RootAckClaimed {
            // Abort can race the last RPC. Its actual join, including
            // a failed read, must still settle the original backend slot once.
            assert!(rig.peer.single_root_result_progress().0);
            assert_eq!(slot.probe.ack_joined.get(), Some(&()));
        }
        if fault == Fault::ReleaseRegistered {
            assert!(rig.peer.single_root_release_observed());
        }
        rig.drain(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pending_statement_request_is_rejected_before_application() {
    let mut rig = Rig::new().await;
    let mut c = rig.start(None).await;
    rig.worker(&c);
    let error = c.outcome(&[Fault::BeforeStatement]).await.unwrap_err();
    assert!(error.execution_failure().is_some());
    rig.finish(c, Retired::BySupervisor).await;
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn client_failure_uses_the_actual_end_handoff_and_preserves_the_statement_cause() {
    for fault in [Fault::BeforeEnd, Fault::AfterEnd] {
        Rig::new().await.client_interruption(fault).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn failure_closes_each_dispatched_node_before_the_caller_collects_its_failure() {
    use crate::task_execution::send::tests::{env, record_header};
    use novarocks_coordination::closing::ClosingRoster;
    use novarocks_execution_types::{NodeExecutionRef, OperationWaitCaps};

    for prior_unknown in [false, true] {
        let mut rig = Rig::new().await;
        let mut case = rig.start(None).await;
        let c = case.logical.probe.node_executions.lock().unwrap()[0];
        let sibling = || {
            NodeExecutionRef::new(
                c.query_execution_id(),
                c.coordinator_process_id(),
                novarocks_cluster_types::testkit::worker_process_id(),
            )
        };
        let [a, b] = [sibling(), sibling()];
        let mut primary = Loopback::start().await;
        let mut delayed = Loopback::start().await;
        let clock = rig.bootstrap.as_ref().unwrap().clock.clone();
        let slot = case.slot().slot.clone();
        // Use the real writer and original C creation. Add the two independent
        // header sends to the same supervisor's frozen cleanup inventory.
        slot.with_prepared(|material| {
            material.roster = ClosingRoster::freeze(
                [a, b, c],
                WAIT,
                Default::default(),
                OperationWaitCaps::DEFAULT,
                clock.clone(),
            );
            for (node, peer) in [(a, &primary), (b, &delayed)] {
                let mut client = env(peer, node, &rig.data);
                client.clock = clock.clone();
                assert!(material.clients.insert(node, client).is_none());
                record_header(&mut material.roster, node);
            }
        });
        let first = primary.pending_header(&rig.data, a).await.await;
        let late = delayed.pending_header(&rig.data, b).await;
        let reply = Arc::new(tokio::sync::Notify::new());
        primary.delay_abort(a, reply.clone());
        delayed.accept_abort(b);
        if prior_unknown {
            rig.peer.expect_transport_unknown();
            slot.probe.arm(&[Fault::FirstDispatch]);
        }
        rig.peer.accept_abort(c);
        slot.probe.arm(&[Fault::HeaderRegistered]);
        let cause = case
            .logical
            .exit
            .as_ref()
            .unwrap()
            .owner_failure_observation()
            .unwrap();
        case.logical.probe.release_activation();
        tokio::time::timeout(WAIT, async {
            while !slot.probe.fired().contains(&Fault::HeaderRegistered) {
                if prior_unknown && !rig.peer.applied_requests().is_empty() {
                    clock.advance(Duration::from_millis(10));
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            while [&primary, &delayed, &rig.peer]
                .iter()
                .any(|peer| peer.control_requests() == 0)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all three Aborts before A replies, B submits or the caller takes the failure");
        assert!(
            rig.process
                .running
                .remaining()
                .contains(&c.query_execution_id())
        );
        assert!(
            delayed
                .applied_requests()
                .iter()
                .all(|r| r.creation_header.is_none())
        );
        assert_eq!(
            rig.peer
                .applied_requests()
                .iter()
                .filter(|r| r.creation_header.is_some())
                .count(),
            usize::from(prior_unknown)
        );
        let second = late.await;
        assert_ne!(first.operation_id(), second.operation_id());
        let original = cause.failure().unwrap().unwrap();
        let error = tokio::time::timeout(WAIT, case.logical.ready.take().unwrap())
            .await
            .unwrap()
            .err()
            .unwrap();
        assert_eq!(error, original);
        reply.notify_one();
        rig.finish(case, Retired::BySupervisor).await;
        for peer in [&primary, &delayed, &rig.peer] {
            assert_eq!(peer.control_requests(), 1);
        }
        rig.drain(false).await;
        assert!(primary.settle().await);
        assert!(delayed.settle().await);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_writer_lost_before_the_collector_registers_leaves_no_pending_detail() {
    // Each failure follows the registration of the Task in the query details.
    for fault in [Fault::ActivateJob, Fault::Activated, Fault::Bootstrap] {
        let mut rig = Rig::new().await;
        let (mut c, details) = rig.start_observed(None, true).await;
        let (root, snapshot) = (c.root(), c.snapshot());
        assert_eq!(details.missing(root), StatementDetailMissingReason::Pending);
        assert!(c.outcome(&[fault]).await.is_err());
        rig.finish(c, Retired::BySupervisor).await;
        assert_eq!(details.missing(root), StatementDetailMissingReason::Lost);
        assert!(snapshot.published().is_none());
        assert!(rig.peer.applied_requests().is_empty());
        rig.drain(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stop_handed_over_before_the_writer_fails_still_reaches_the_details() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, false).await;
    let root = c.root();
    rig.worker(&c);
    rig.peer
        .enable_original_final_task_info(root, Vec::new(), false)
        .unwrap();
    let slot = c.slot().slot.clone();
    slot.probe.arm(&[Fault::StopCollected]);
    c.launch();
    // The stop can arrive on either side of the statement's own readiness.
    let _ = rig.drive(c.response()).await;
    rig.finish(c, Retired::BySupervisor).await;
    assert_eq!(slot.probe.fired(), [Fault::StopCollected]);
    assert_eq!(rig.peer.original_final_task_info_reads(), [root]);
    assert_eq!(details.available(root).key().identity(), root);
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_writer_lost_after_readiness_freezes_the_snapshot_without_the_missing_stop() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, true).await;
    let (root, snapshot) = (c.root(), c.snapshot());
    rig.worker(&c);
    rig.peer.withhold_single_root_stop();
    let _ = c.outcome(&[Fault::ReadyCollected]).await;
    // The exit arrives long before the cleanup deadline of this execution.
    rig.finish(c, Retired::BySupervisor).await;
    let published = snapshot.published().expect("ready computation");
    assert_eq!(published.closure, ProfileDiagnosticClosure::FrontierSettled);
    let [(task, row)] = published.tasks.as_ref() else {
        panic!("one original Task")
    };
    assert_eq!(*task, root);
    assert!(
        matches!(
            row,
            ProfileTaskDiagnostic::Missing(ProfileDiagnosticMissing::TaskNotTerminal)
        ),
        "{row:?}"
    );
    assert_eq!(details.missing(root), StatementDetailMissingReason::Lost);
    rig.drain(false).await;
}
