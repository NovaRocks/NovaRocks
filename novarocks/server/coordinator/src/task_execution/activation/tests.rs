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

//! Observe actual source closure and retained captures across job unwinds.

use super::*;
use crate::query_execution::{
    attempt_initialization::AttemptReady, lifecycle_plan::QueryCredentialLeases,
    split_assignment_round::failure_observation_plan_with_close,
};
use novarocks_attempt::start::PayloadRef;
use novarocks_execution_types::{AttemptId, QueryExecutionId, QueryId};
use novarocks_query::api::StatementBackendHealthFailure;
use release::Release;
use std::{
    sync::{atomic::Ordering, mpsc},
    time::Instant,
};
use tokio::sync::Mutex as AsyncMutex;

fn execution() -> QueryExecutionId {
    QueryExecutionId::new(QueryId::new(41, 42), AttemptId::new(1).unwrap()).unwrap()
}

async fn drain(mut data: CoordinatorDataRuntime) {
    let end = Instant::now() + Duration::from_secs(5);
    data.drain_original_apply_until(end).await.unwrap();
    data.drain_original_rpc_until(end).await.unwrap();
    data.shutdown_connector_io_until(end).await.unwrap();
}

#[tokio::test]
async fn dormant_owner_closes_opened_sources_after_activation_panics() {
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let (plan, reads, closes) = failure_observation_plan_with_close(
        execution(),
        data.connector_blocking_io().clone(),
        None,
        false,
    );
    let mut pending = None;
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        pending = Some(AttemptReady::with_open_sources(execution(), plan));
        panic!("activation interrupted before assignment handoff");
    }));
    assert!(result.is_err());
    let mut original = pending.take().unwrap();
    original.close().await.unwrap();
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    drop(original);
    drain(data).await;
}

#[tokio::test]
async fn release_awaits_dormant_split_before_dropping_captures_and_waits_for_node_settlement() {
    let data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let (tx, rx) = mpsc::channel();
    let (plan, reads, closes) = failure_observation_plan_with_close(
        execution(),
        data.connector_blocking_io().clone(),
        Some(rx),
        false,
    );
    let split = SplitPump::prepare(
        PayloadRef(NonZeroU64::MIN),
        execution(),
        plan,
        Default::default(),
        data.clone(),
        Arc::default(),
    )
    .unwrap();
    let credentials = QueryCredentialLeases::empty().into_storage();
    let observed = Arc::downgrade(&credentials);
    let mut inputs = ReleaseInputs::default();
    inputs.originals.credentials = Some(credentials);
    inputs.split = Some(split);
    let inputs = Arc::new(AsyncMutex::new(inputs));
    let exit = ResourceExit::new();
    let mut progress = Release::default();
    assert!(progress.begin());
    let job = tokio::spawn(ReleaseInputs::run(inputs.clone()));
    tokio::time::timeout(Duration::from_secs(3), async {
        while closes.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!job.is_finished());
    assert!(observed.upgrade().is_some());
    tx.send(()).unwrap();
    let report = job.await.unwrap();
    assert!(report.close_error.is_none());
    assert!(report.health.is_ok());
    assert_eq!(reads.load(Ordering::SeqCst), 0);
    assert_eq!(closes.load(Ordering::SeqCst), 1);
    assert!(observed.upgrade().is_none());
    progress.joined(&exit, report.health);
    assert!(futures::poll!(Box::pin(exit.wait())).is_pending());
    progress.nodes_settled(&exit);
    exit.wait().await.unwrap();
    assert!(!progress.begin());
    drain(data).await;
}

#[tokio::test]
async fn release_panic_leaves_remaining_originals_after_the_exit_error() {
    let credentials = QueryCredentialLeases::empty().into_storage();
    let observed = Arc::downgrade(&credentials);
    let mut inputs = ReleaseInputs::default();
    inputs.originals.credentials = Some(credentials);
    let slot = Arc::new(AsyncMutex::new(inputs));
    let exit = ResourceExit::new();
    let mut progress = Release::default();
    assert!(progress.begin());
    let job = tokio::spawn(ReleaseInputs::close_and_release(
        slot.clone(),
        |originals| {
            drop(originals.inputs.take());
            panic!("original destructor panicked");
        },
    ));
    let Err(failure) = job.await else {
        panic!("release must fail")
    };
    assert!(failure.is_panic());
    progress.joined(
        &exit,
        Err(StatementBackendHealthFailure::actual_exit_unproven(
            "release panicked",
            Arc::new(failure),
        )),
    );
    progress.nodes_settled(&exit);
    assert_eq!(exit.wait().await.unwrap_err().detail(), "release panicked");
    assert!(!progress.begin());
    assert!(observed.upgrade().is_some());
    drop(slot);
    assert!(observed.upgrade().is_none());
}
