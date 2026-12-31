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

//! Exercise the actual local start check and unpolled job destructor.

use super::*;
use novarocks_attempt::input::WithdrawalOutcome;
use novarocks_coordination::closing::CleanupRequest;
use novarocks_coordination::closing::resend::NodeResult;
use novarocks_coordination::closing::resend::run;
use novarocks_coordination::send::gate::SendGate;
use novarocks_execution_types::{
    AbortCause, AbortNodeExecution, ReleaseNodeExecution, testkit::task_operation_id,
};

#[tokio::test(start_paused = true)]
async fn queued_withdrawal_and_local_start_are_mutually_exclusive() {
    let before = SendGate::default();
    assert!(before.withdraw());
    assert!(
        before
            .wait(std::future::poll_fn(|_| -> std::task::Poll<()> {
                panic!("withdrawn admission must never be polled")
            }))
            .await
            .is_none()
    );
    let waiting = SendGate::default();
    let mut future = Box::pin(waiting.wait(std::future::pending::<()>()));
    assert!(futures::poll!(future.as_mut()).is_pending());
    assert!(waiting.withdraw());
    assert!(future.await.is_none());
    let concurrent = SendGate::default();
    assert!(
        concurrent
            .wait(async {
                assert!(concurrent.withdraw());
            })
            .await
            .is_none()
    );
    let started = SendGate::default();
    assert_eq!(started.wait(async { 7 }).await, Some(7));
    assert!(!started.withdraw());
    assert!(!started.withdrawn());
}

#[tokio::test]
async fn an_unpolled_release_is_unsent_and_the_same_operation_is_selected_for_cleanup() {
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut peer = Loopback::start().await;
    let node = *start().plan.headers.keys().next().unwrap();
    let env = env(&peer, node, &runtime);
    let mut roster = roster(node, env.clock.clone());
    let id = task_operation_id();
    let release = ReleaseNodeExecution::new(
        id,
        node,
        novarocks_execution_types::testkit::protocol_retention(),
    );
    let dispatch = batch(vec![ProtocolIntent::ReleaseNodeExecution(release)]);
    let (mut state, job, mut reports) = bind(
        PreparedSendBatch::resolve(
            action(1),
            &dispatch,
            &FrozenSendRequests::default(),
            &SendPayloads::new(BTreeMap::new()),
        )
        .unwrap(),
        &mut roster,
        env,
    );
    drop(job.run());
    let report = reports.try_recv().unwrap();
    assert!(matches!(
        report.outcome,
        SendOutcome::Withdrawn { unlaunched: true }
    ));
    let mut failures = SendFailures::default();
    assert!(
        matches!(state.settle(report,&mut failures),Some(ExecutorFact::Withdrawn{effect,outcome:WithdrawalOutcome::DefinitelyUnsent}) if effect==action(1))
    );
    assert!(reports.try_recv().is_err());
    let cleanup = roster.transfer().pop().unwrap();
    assert!(
        matches!(cleanup.request,CleanupRequest::Release(r) if r.envelope().operation_id()==id)
    );
    assert_eq!(peer.control_requests(), 0);
    shutdown(&mut peer, &mut runtime).await;
}

#[tokio::test]
async fn an_unstarted_abort_preserves_its_identity_on_the_supervised_control_path() {
    let mut runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let mut peer = Loopback::start().await;
    let node = *start().plan.headers.keys().next().unwrap();
    let env = env(&peer, node, &runtime);
    let mut roster = roster(node, env.clock.clone());
    let id = task_operation_id();
    let abort = AbortNodeExecution::new(
        id,
        node,
        AbortCause::QueryFailed,
        novarocks_execution_types::testkit::protocol_retention(),
    );
    let dispatch = batch(vec![ProtocolIntent::AbortNodeExecution(abort)]);
    let (mut state, job, mut reports) = bind(
        PreparedSendBatch::resolve(
            action(1),
            &dispatch,
            &FrozenSendRequests::default(),
            &SendPayloads::new(BTreeMap::new()),
        )
        .unwrap(),
        &mut roster,
        env.clone(),
    );
    drop(job);
    let mut failures = SendFailures::default();
    assert!(matches!(
        state.settle(reports.try_recv().unwrap(), &mut failures),
        Some(ExecutorFact::Withdrawn { .. })
    ));
    let cleanup = roster.transfer().pop().unwrap();
    assert!(matches!(cleanup.request,CleanupRequest::Abort(r) if r.envelope().operation_id()==id));
    peer.accept_abort(node);
    let result = run(cleanup, env).await;
    assert!(matches!(
        result,
        NodeResult::Confirmed(
            novarocks_coordination_types::logical_port::WorkerClosure::Aborting(
                AbortCause::QueryFailed
            )
        )
    ));
    assert_eq!(peer.control_requests(), 1);
    shutdown(&mut peer, &mut runtime).await;
}
