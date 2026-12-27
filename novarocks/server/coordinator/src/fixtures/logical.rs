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

//! Run real execution tasks. A test can hold activation or the original
//! request, but never needs to call into either protocol core.
use super::recipe::ActualLogicalCase;
use crate::{
    coordination::install::Process,
    task_execution::{activation::ActivationSlot, clock::ManualClock},
};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

pub(crate) struct CoordinatorFixture {
    process: Arc<Process>,
    /// Runs the placement jobs of this fixture's executions.
    pub(crate) dispatcher: novarocks_query::cpu::DispatchExecutorOwner,
}
impl CoordinatorFixture {
    pub(crate) fn new(process: Arc<Process>) -> Self {
        Self {
            process,
            dispatcher: novarocks_query::cpu::DispatchExecutorOwner::new(),
        }
    }
    pub(crate) async fn activate_attempt(
        &self,
        logical: &ActualLogicalCase,
    ) -> Arc<ActivationSlot> {
        tokio::time::timeout(Duration::from_secs(5), logical.probe.wait_activated())
            .await
            .expect("original attempt activation");
        logical.binding.writer_binding().unwrap().slot.clone()
    }
    pub(crate) async fn finish(&self) {
        let until = (tokio::time::Instant::now() + Duration::from_secs(5)).into_std();
        assert!(self.process.running.shutdown_until(until).await.is_empty());
        assert!(self.process.reaper.shutdown_until(until).await);
    }
}

pub(crate) async fn drive_until<F: Future>(future: F, until: Instant) -> Option<F::Output> {
    // Some component probes read passive snapshots without registering a
    // waker. Give application jobs a turn between those reads.
    tokio::pin!(future);
    tokio::time::timeout_at(until.into(), async {
        loop {
            tokio::select! {
                result=&mut future=>return result,
                ()=tokio::task::yield_now()=>{}
            }
        }
    })
    .await
    .ok()
}

pub(crate) async fn drive_until_with_original_clock<F: Future>(
    future: F,
    until: Instant,
    clock: Option<&ManualClock>,
) -> Option<F::Output> {
    let Some(clock) = clock else {
        return drive_until(future, until).await;
    };
    let mut last = Instant::now();
    drive_until(
        async {
            tokio::pin!(future);
            loop {
                tokio::select! {
                    value=&mut future=>return value,
                    _=tokio::time::sleep(Duration::from_millis(1))=>{
                        let now=Instant::now();
                        clock.advance(now.duration_since(last));
                        last=now;
                    }
                }
            }
        },
        until,
    )
    .await
}
