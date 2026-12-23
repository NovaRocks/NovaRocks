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

//! Cancellation never substitutes for exit of an outstanding Connector call.

use super::*;
use crate::{
    fixtures::recipe::split::{OriginalSplitObservation, original_plan},
    query_execution::backend_execution_adapter::child_tests as wc,
    rpc::data_runtime::CoordinatorDataRuntime,
    task_execution::{
        send::tests::action,
        split::{SplitEvent, pump::SplitPump},
    },
};
use novarocks_attempt::start::PayloadRef;
use novarocks_workload_control::{ResultWindowClass, WorkClass, WorkRequest};
use std::{
    num::NonZeroU64,
    sync::atomic::Ordering,
    time::{Duration, Instant},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_while_enumeration_is_blocked_joins_and_closes_the_original_once() {
    let mut data = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let (owner, capacity) = wc::fixture();
    let root = owner
        .try_begin_root(WorkRequest::new(WorkClass::Query))
        .unwrap();
    let scope = root.owner.scope();
    let grant = capacity
        .try_acquire(&scope, ResultWindowClass::Client)
        .unwrap();
    let observed = Arc::new(OriginalSplitObservation::default());
    let guard = observed.call.release_guard();
    let task = fixtures::Script::single().root;
    let execution = task.query_execution_id();
    let key = execution.task_key(task.stage_id(), task.task_id());
    let plan = original_plan(
        task,
        1,
        key,
        &scope,
        &grant.retain_alias(),
        &data,
        observed.clone(),
    )
    .await;
    let pump = SplitPump::prepare(
        PayloadRef(NonZeroU64::MIN),
        execution,
        plan,
        [(key, task)].into(),
        data.clone(),
        Arc::default(),
    )
    .unwrap();
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let id = action(1);
    let job = tokio::spawn(pump.clone().run(
        id,
        Arc::new(move |event| sender.emit(Message::Supply(id, event))),
    ));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !observed.call.entered() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    pump.request_stop();
    tokio::task::yield_now().await;
    assert!(!job.is_finished());
    assert_eq!(observed.closes.load(Ordering::Acquire), 0);
    drop(guard);
    tokio::time::timeout(Duration::from_secs(5), job)
        .await
        .unwrap()
        .unwrap();
    inbox.mark_batch();
    let mut finished = 0;
    while let Some(Message::Supply(original, event)) = inbox.next_in_batch() {
        assert_eq!(original, id);
        match event {
            SplitEvent::Fact(result) => {
                finished += usize::from(matches!(result.fact, ExecutorFact::PumpFinished { .. }))
            }
            SplitEvent::Unresolved(_) | SplitEvent::Update(_) => {
                panic!("late update or unproven close")
            }
            SplitEvent::Retire(_) => {}
        }
    }
    assert_eq!(finished, 1);
    drop(pump);
    let until = Instant::now() + Duration::from_secs(5);
    data.drain_original_apply_until(until).await.unwrap();
    data.drain_original_rpc_until(until).await.unwrap();
    data.shutdown_connector_io_until(until).await.unwrap();
    assert_eq!(observed.closes.load(Ordering::Acquire), 1);
    assert_eq!(observed.drops.load(Ordering::Acquire), 1);
    drop((scope, grant, capacity));
    wc::finish(owner, root);
}
