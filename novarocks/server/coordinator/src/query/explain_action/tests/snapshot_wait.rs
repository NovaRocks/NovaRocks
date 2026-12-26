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

//! A cancelled EXPLAIN answers at once while its real execution still retires.

use super::*;
use crate::coordination::supervision::tests::{Case, Retired, Rig};
use novarocks_workload_control::CancellationReason;
use std::time::Duration;
use tokio::sync::oneshot;

/// The original read tail of an execution that has not exited.
fn launched_tail(owner: &mut GovernedQueryStatementOwner, case: &mut Case) -> Box<ReadTail> {
    let scope = owner.scope().clone();
    let profile = explain_preparation_profile(&[], 1).unwrap();
    let io = ReadMetadataIoSource::new(scope.clone(), profile.clone());
    io.configure_read_source(&profile).unwrap();
    // A read is launched only after its metadata I/O has started.
    let started = io.poll_progress(
        owner.execution_owner_slot().as_ref().unwrap(),
        &mut Context::from_waker(std::task::Waker::noop()),
    );
    assert!(started.unwrap());
    let mut tail = Box::new(ReadTail {
        services: ReadServices::new(io),
        read_stage: ReadStageTail::new(StatementStageAdmission::new(scope)),
        health: None,
    });
    tail.read_stage
        .observe_start_in(&mut case.logical.exit, &mut tail.health);
    tail
}

async fn act(
    action: &mut ExplainStatementAction,
    owner: &mut GovernedQueryStatementOwner,
) -> QueryServiceError {
    tokio::time::timeout(Duration::from_secs(5), refused(action, owner))
        .await
        .expect("cancellation answers without the execution exit")
}

async fn refused(
    action: &mut ExplainStatementAction,
    owner: &mut GovernedQueryStatementOwner,
) -> QueryServiceError {
    let result = futures::future::poll_fn(|cx| {
        let window = owner.result_window_alias();
        action.poll_action(&mut owner.action_context(window.as_ref()), cx)
    })
    .await;
    match result {
        Err(error) => error,
        Ok(_) => panic!("a cancelled EXPLAIN has no text"),
    }
}

/// The read is still running, so background cleanup takes it over and only
/// ends once the execution has really exited.
async fn retire(mut action: ExplainStatementAction, mut rig: Rig, case: Case) {
    let mut residual = None;
    action.handoff_residual_in(&mut residual).unwrap();
    let mut residual = residual.expect("the launched read is handed over");
    drop(action);
    assert!(
        futures::poll!(futures::future::poll_fn(|cx| residual.poll_retirement(cx))).is_pending(),
        "the execution has not exited"
    );
    case.cancel();
    case.launch();
    rig.drive(futures::future::poll_fn(|cx| residual.poll_retirement(cx)))
        .await
        .unwrap();
    drop(residual);
    rig.finish(case, Retired::ByWriter).await;
    rig.drain(false).await;
}

fn waiting(
    dispatcher: &novarocks_query::cpu::DispatchExecutorOwner,
    owner: &mut GovernedQueryStatementOwner,
    case: &mut Case,
    snapshot: impl Future<Output = RenderProfile> + Send + 'static,
) -> ExplainStatementAction {
    let mut action = action(dispatcher, Box::pin(futures::future::pending()));
    action.preparation = None;
    action.preparation_started = true;
    action.tail = Some(launched_tail(owner, case));
    action.diagnostics = Some(SnapshotWait::new(owner.query_cancellation(), snapshot));
    action
}

fn unrendered() -> RenderProfile {
    Box::new(|| panic!("a cancelled EXPLAIN must not render its snapshot"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancellation_while_waiting_returns_before_the_execution_exits() {
    let mut rig = Rig::new().await;
    let mut case = rig.start(None).await;
    let (_workload, _capacity, mut owner, _session) = statement().await;
    let dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let (publisher, snapshot) = oneshot::channel::<RenderProfile>();
    let mut action = waiting(&dispatcher, &mut owner, &mut case, async move {
        snapshot.await.unwrap()
    });
    let canceller = owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancellation_requester();
    let (error, ()) = tokio::join!(act(&mut action, &mut owner), async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!publisher.is_closed(), "the wait still holds its receiver");
        canceller.request(CancellationReason::Requested).unwrap();
    });
    assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted);
    assert!(publisher.is_closed(), "no receiver keeps diagnostics alive");
    retire(action, rig, case).await;
    owner.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn statement_timeout_while_waiting_returns_before_the_execution_exits() {
    let mut rig = Rig::new().await;
    let mut case = rig.start(None).await;
    let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
    let (_workload, _capacity, mut owner, _session) = statement_until(Some(deadline)).await;
    let dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let (publisher, snapshot) = oneshot::channel::<RenderProfile>();
    let mut action = waiting(&dispatcher, &mut owner, &mut case, async move {
        snapshot.await.unwrap()
    });
    let error = act(&mut action, &mut owner).await;
    assert_eq!(error.kind(), QueryServiceErrorKind::Timeout);
    assert!(tokio::time::Instant::now() >= deadline);
    assert!(publisher.is_closed(), "no receiver keeps diagnostics alive");
    retire(action, rig, case).await;
    owner.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancellation_after_the_snapshot_skips_the_text() {
    let mut rig = Rig::new().await;
    let mut case = rig.start(None).await;
    let (_workload, _capacity, mut owner, _session) = statement().await;
    let dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let canceller = owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancellation_requester();
    // The snapshot arrives in the same poll that observes the cancellation.
    let mut action = waiting(&dispatcher, &mut owner, &mut case, async move {
        canceller.request(CancellationReason::Requested).unwrap();
        unrendered()
    });
    let error = act(&mut action, &mut owner).await;
    assert_eq!(error.kind(), QueryServiceErrorKind::Interrupted);
    assert!(action.raw_result.is_none());
    retire(action, rig, case).await;
    owner.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancellation_during_the_computation_still_waits_for_the_exit() {
    let mut rig = Rig::new().await;
    let mut case = rig.start(None).await;
    let (_workload, _capacity, mut owner, _session) = statement().await;
    let dispatcher = novarocks_query::cpu::DispatchExecutorOwner::new();
    let mut action = action(&dispatcher, Box::pin(futures::future::pending()));
    action.preparation = None;
    action.preparation_started = true;
    action.tail = Some(launched_tail(&mut owner, &mut case));
    action.original.ready = case.logical.ready.take();
    owner
        .execution_owner_slot()
        .as_ref()
        .unwrap()
        .cancel(CancellationReason::Requested);
    case.cancel();
    case.launch();
    let error = rig.drive(refused(&mut action, &mut owner)).await;
    assert!(
        error.execution_failure().is_some() || error.kind() == QueryServiceErrorKind::Interrupted
    );
    let mut residual = None;
    action.handoff_residual_in(&mut residual).unwrap();
    let mut residual = residual.unwrap();
    assert!(
        futures::poll!(futures::future::poll_fn(|cx| residual.poll_retirement(cx))).is_ready(),
        "the action already waited for the exit"
    );
    drop((residual, action));
    rig.finish(case, Retired::ByWriter).await;
    rig.drain(false).await;
    owner.finish();
}
