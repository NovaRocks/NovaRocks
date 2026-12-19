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

//! Pause the first real input of one nominated Task until the runner releases
//! that exact statement. The delivery thread never waits for the runner.
use crate::test_controls::RpcTestControls;
use novarocks_connector_api::connector::ConnectorStopView;
use novarocks_dev_controls::QueryLifecycleFaultKind;
use novarocks_execution::connector::ScheduledSplitFacts;
use novarocks_execution::connector::scan_queue::{SplitQueue, TestSplitConsumptionGate};
use novarocks_execution_types::TaskIdentity;
use std::sync::Arc;

struct Held {
    gate: Arc<TestSplitConsumptionGate>,
    target: String,
}

impl Drop for Held {
    fn drop(&mut self) {
        eprintln!(
            "{} {} phase=released",
            novarocks_observation_markers::TASK_SPLIT_CONSUMPTION_HOLD,
            self.target
        );
        self.gate.release();
    }
}

pub(super) struct Pause(tokio::task::JoinHandle<()>);

impl Drop for Pause {
    fn drop(&mut self) {
        self.0.abort();
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "The test Task owns the finite, cancellable consumption monitor"
)]
pub(super) fn reserve<S: ScheduledSplitFacts>(
    controls: &RpcTestControls,
    task: TaskIdentity,
    node: i32,
    queue: &SplitQueue<S>,
    stop: ConnectorStopView,
    runtime: &tokio::runtime::Handle,
) -> Result<Option<Pause>, String> {
    let Some(claim) =
        controls.claim_task(QueryLifecycleFaultKind::SplitConsumptionHold, task, false)?
    else {
        return Ok(None);
    };
    let target = format!(
        "token={} backend={} execution_id={}:{}:{} stage={} task={} plan_node={node}",
        claim.token,
        task.worker_process_id(),
        claim.execution_id.query_id().high(),
        claim.execution_id.query_id().low(),
        claim.execution_id.attempt_id().get(),
        task.stage_id().get(),
        task.task_id().get()
    );
    let held = Held {
        gate: queue
            .reserve_test_consumption_gate()
            .map_err(|e| e.to_string())?,
        target,
    };
    if stop.is_stopped() || queue.stats().max_accepted_sequence.is_some() {
        return Err("scan consumption must be held before the first accepted sequence".into());
    }
    claim.record_split_hold(task, node)?;
    eprintln!(
        "{} {} phase=reserved",
        novarocks_observation_markers::TASK_SPLIT_CONSUMPTION_HOLD,
        held.target
    );
    Ok(Some(Pause(runtime.spawn(async move {
        tokio::select! {
            _ = stop.stopped() => {},
            result = claim.wait_for_action_end() => {
                if let Err(error) = result {
                    tracing::warn!(%error, "Failed to observe split consumption action retirement");
                }
            }
        }
        drop(held);
    }))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_controls::testkit::{bind_fixture, controlled, end_fixture, task};
    use novarocks_connector_api::connector::ConnectorStopOwner;
    use novarocks_execution::connector::{SplitPoll, SplitQueueConfig};
    use std::time::Duration;

    #[derive(Debug)]
    struct Split;
    impl ScheduledSplitFacts for Split {
        fn sequence_id(&self) -> u64 {
            1
        }
        fn plan_node_id(&self) -> i32 {
            0
        }
        fn retained_size_in_bytes(&self) -> u64 {
            8
        }
    }

    #[test]
    fn only_a_selected_live_statement_can_hold_and_release_the_first_queue() {
        let kind = QueryLifecycleFaultKind::SplitConsumptionHold;
        for cancel in [false, true] {
            let fixture = controlled(kind.as_str());
            let stop = ConnectorStopOwner::new();
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let queue = SplitQueue::<Split>::new(0, SplitQueueConfig::default());
            let arm = |id| {
                reserve(
                    &fixture.controls,
                    task(&fixture, id),
                    0,
                    &queue,
                    stop.view(),
                    rt.handle(),
                )
            };
            assert!(arm(1).unwrap().is_none());
            let binding = bind_fixture(&fixture, kind);
            let pause = arm(1).unwrap().unwrap();
            assert!(arm(2).unwrap().is_none());
            queue.offer_splits(0, vec![Split], true).unwrap();
            assert!(matches!(queue.poll(), SplitPoll::Blocked));
            assert_eq!(queue.stats().queued_bytes, 8);
            if cancel {
                stop.request_stop();
            } else {
                end_fixture(&fixture, kind, &binding);
            }
            rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(3), async {
                    while !pause.0.is_finished() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            });
            assert!(matches!(queue.poll(), SplitPoll::Ready(_)));
            assert!(matches!(queue.poll(), SplitPoll::Exhausted));
        }
    }
}
