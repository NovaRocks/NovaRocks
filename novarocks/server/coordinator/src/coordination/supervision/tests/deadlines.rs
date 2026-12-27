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
use crate::task_execution::profile_diagnostics::{ProfileDiagnosticMissing, ProfileTaskDiagnostic};
use novarocks_coordination::intent::{AckPayload, OperationAcknowledgement};

/// The page waits for EXPLAIN, EXPLAIN for the snapshot and the snapshot for a
/// stop that never comes. Only the cleanup deadline can end that chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_stop_that_never_arrives_ends_every_waiter_at_the_cleanup_deadline() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, true).await;
    let (root, mut snapshot) = (c.root(), c.snapshot());
    let execution = c.slot().activation.execution();
    rig.worker(&c);
    rig.peer.withhold_single_root_stop();
    c.launch();
    rig.drive(c.response()).await.unwrap();
    let ready = Instant::now();
    rig.drive(snapshot.changed()).await.unwrap();
    // The rig allows five seconds for the remote cleanup.
    assert!(ready.elapsed() >= Duration::from_secs(4));
    let published = snapshot.published().expect("ready computation");
    assert!(matches!(
        published.tasks[..],
        [(task, ProfileTaskDiagnostic::Missing(ProfileDiagnosticMissing::TaskNotTerminal))]
            if task == root
    ));
    // The page may now close without another round of waiting.
    rig.drive(details.writer().counter_observation_closed(execution))
        .await;
    rig.finish(c, Retired::ByWriter).await;
    assert!(ready.elapsed() < Duration::from_secs(7));
    assert!(rig.peer.original_final_task_info_reads().is_empty());
    assert_eq!(details.missing(root), StatementDetailMissingReason::Lost);
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shutdown_waits_for_the_original_resource_release_after_a_writer_failure() {
    let mut rig = Rig::new().await;
    let mut c = rig.start(None).await;
    let gate = Arc::new(crate::fixtures::recipe::HoldGate::default());
    let _release = gate.release_guard();
    *c.logical.probe.disposal_gate.lock().unwrap() = Some(gate.clone());
    rig.worker(&c);
    let slot = c.slot().slot.clone();
    slot.probe.statement_until.set(Instant::now()).unwrap();
    let supervision = c
        .logical
        .exit
        .as_ref()
        .unwrap()
        .owner_failure_observation()
        .unwrap();
    let waiting = crate::statistics::attempt_executor::StatisticsLateSupervisionProbes::arm(
        supervision.clone(),
    )
    .await;
    let _ = c.outcome(&[Fault::BeforeRelease]).await;
    tokio::time::timeout(WAIT, async {
        while !gate.entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        rig.process.running.shutdown_until(Instant::now()).await,
        [c.slot().activation.execution()]
    );
    tokio::time::timeout(WAIT, slot.probe.detached.notified())
        .await
        .unwrap();
    assert!(!rig.process.reaper.cleanup_finished());
    waiting
        .release_and_check(&supervision.failure().unwrap().unwrap())
        .await;
    gate.release();
    rig.finish(c, Retired::BySupervisor).await;
    assert_eq!(gate.calls(), 1);
    tokio::time::timeout(WAIT, async {
        while !rig.process.reaper.cleanup_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    rig.drain(false).await;
}

#[tokio::test]
async fn takeover_settles_an_original_receipt_at_its_arrival_even_after_the_cut_is_shortened() {
    use crate::task_execution::{
        clock::ManualClock,
        send::tests::{action, closing_ack, env, roster, shutdown},
    };
    use novarocks_coordination::closing::resend::NodeResult;
    use novarocks_coordination::closing::resend::run;
    use novarocks_coordination::send::report::SendFailures;
    use novarocks_coordination_types::MonotonicInstant;
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut peer = Loopback::start().await;
    let ms = |n| MonotonicInstant::from_origin(Duration::from_millis(n));
    let target = *crate::task_execution::tests::start()
        .plan
        .headers
        .keys()
        .next()
        .unwrap();
    for time in [99, 100, 101] {
        let clock = Arc::new(ManualClock::new());
        let mut roster = roster(target, clock.clone());
        let id = novarocks_execution_types::testkit::task_operation_id();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (mut state, publish) =
            closing_ack(target, id, action(1), ms(200), &mut roster, move |report| {
                tx.send(report).unwrap()
            });
        clock.advance(Duration::from_millis(time));
        publish();
        clock.advance(Duration::from_millis(102 - time));
        roster.tighten(ms(100));
        let cleanup = roster.transfer().pop().unwrap();
        let mut waiting = Box::pin(run(cleanup, env(&peer, target, &runtime)));
        if time == 99 {
            assert!(futures::poll!(waiting.as_mut()).is_pending());
        }
        let _ = state.settle(rx.try_recv().unwrap(), &mut SendFailures::default());
        let result = waiting.await;
        assert_eq!(matches!(result, NodeResult::Confirmed(_)), time == 99);
    }
    assert_eq!(peer.control_requests(), 0);
    shutdown(&mut peer, &mut runtime).await;
}

#[tokio::test]
async fn takeover_never_restarts_a_refused_or_locally_expired_early_abort() {
    use crate::task_execution::{
        clock::ManualClock,
        send::tests::{action, closing_ack, env, roster, shutdown},
    };
    use novarocks_coordination::closing::resend::NodeResult;
    use novarocks_coordination::closing::resend::run;
    use novarocks_coordination::send::report::SendFailures;
    use novarocks_coordination::send::report::SendOutcome;
    use novarocks_coordination_types::MonotonicInstant;
    use novarocks_execution_types::{OperationKind, OperationOutcome, testkit::task_operation_id};
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut peer = Loopback::start().await;
    let ms = |n| MonotonicInstant::from_origin(Duration::from_millis(n));
    let node = *crate::task_execution::tests::start()
        .plan
        .headers
        .keys()
        .next()
        .unwrap();
    for refused in [true, false] {
        let clock = Arc::new(ManualClock::new());
        let mut roster = roster(node, clock.clone());
        let id = task_operation_id();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (mut state, publish) =
            closing_ack(node, id, action(1), ms(100), &mut roster, move |r| {
                tx.send(r).unwrap()
            });
        if refused {
            publish();
            let mut report = rx.try_recv().unwrap();
            report.outcome = SendOutcome::Operation {
                acknowledgement: OperationAcknowledgement::worker_receipt(
                    id,
                    OperationKind::AbortNodeExecution,
                    OperationOutcome::InvalidStateOrRequest,
                    AckPayload::None,
                ),
                violation: false,
            };
            let _ = state.settle(report, &mut SendFailures::default());
        } else {
            clock.advance(Duration::from_millis(101));
        }
        roster.tighten(ms(2000));
        roster.tighten(ms(1000));
        let selected = roster.transfer().pop().unwrap();
        let result = tokio::time::timeout(WAIT, run(selected, env(&peer, node, &runtime)))
            .await
            .unwrap();
        assert!(
            matches!(result,NodeResult::Unconfirmed(request) if request.envelope().operation_id()==id)
        );
    }
    assert_eq!(peer.control_requests(), 0);
    shutdown(&mut peer, &mut runtime).await;
}
