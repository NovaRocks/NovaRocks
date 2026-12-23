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

//! One supervised node per job. Waiting on a selected Release or Abort
//! never holds up a sibling node, the statement deadline or failure delivery.

use super::{CleanupRequest, Disposition, NodeCleanup};
use crate::task_execution::send::{
    job::{SendEnv, SendJob},
    report::{SendFailures, SendKey},
};
use novarocks_coordination_types::{
    AttemptActionId, MonotonicInstant, logical_port::WorkerClosure,
};
use std::num::NonZeroU64;

#[derive(Debug)]
pub(crate) enum NodeResult {
    Confirmed(WorkerClosure),
    Unconfirmed(CleanupRequest),
}

pub(crate) async fn run(node: NodeCleanup, env: SendEnv) -> NodeResult {
    let request = node.request;
    let record = node.record.clone();
    run_node(node, |key, deadline| {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (mut state, job) = SendJob::cleanup(
            request,
            key.generation,
            deadline,
            record.clone(),
            env.clone(),
            move |report| {
                let _ = tx.send(report);
            },
        );
        async move {
            // Only this job consumes a supervised retry. Keep progress and
            // the final receipt in order, outside the record's handoff lock.
            job.run().await;
            let mut failures = SendFailures::default();
            while let Ok(report) = rx.try_recv() {
                let _ = state.settle(report, &mut failures);
            }
            assert!(
                state.complete(),
                "supervised close returned without a result"
            );
        }
    })
    .await
}

pub(super) async fn run_node<F: Future<Output = ()>>(
    mut node: NodeCleanup,
    mut send: impl FnMut(SendKey, MonotonicInstant) -> F,
) -> NodeResult {
    let record = node.record;
    let request = node.request;
    let mut delay = node.retry.initial_backoff();
    let mut retry_at = None;
    loop {
        let changed = record.changed.notified();
        let (now, deadline, decision) = record.decision();
        match decision {
            Some(Disposition::Confirmed(closure)) => return NodeResult::Confirmed(closure),
            Some(Disposition::Unconfirmed) => {
                tracing::warn!(node=?record.node, expired=now>=deadline, "Worker closure tracking stopped without confirmation");
                return NodeResult::Unconfirmed(request);
            }
            None => {
                // A timely report may already be queued when the writer
                // transfers control. Settle that report even at the cut.
                if now >= deadline {
                    changed.await;
                } else {
                    tokio::select! {
                        () = changed => {}
                        () = tokio::time::sleep(deadline.saturating_duration_since(now)) => {}
                    }
                }
                continue;
            }
            Some(Disposition::Retry) => {
                let at = *retry_at.get_or_insert_with(|| now.saturating_add(delay));
                if now < at {
                    tokio::select! {
                        () = changed => {}
                        () = tokio::time::sleep(at.min(deadline).saturating_duration_since(now)) => {}
                    }
                    continue;
                }
                retry_at = None;
                delay = delay.saturating_mul(2).min(node.retry.max_backoff());
            }
            Some(Disposition::Unlaunched) => {}
        }
        if now >= deadline {
            continue;
        }
        node.generation = node
            .generation
            .checked_add(1)
            .expect("cleanup send generation exhausted");
        let key = SendKey {
            generation: AttemptActionId::new(NonZeroU64::new(node.generation).unwrap()),
            operation: request.envelope().operation_id(),
        };
        let end = deadline.min(now.saturating_add(request.envelope().max_wait().get()));
        record.register(key.generation);
        send(key, end).await;
    }
}
