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

//! Apply each result before consuming its physical join.

use super::{fixtures::Logical, *};
use crate::coordination::supervision::tests::{Retired, Rig};
use novarocks_coordination_runtime::{JobExecutor, JobScope};
use novarocks_coordination_types::QueryFailureReason;
use novarocks_execution_types::failure::FailureProjection;
use novarocks_logical_execution::input::{ActionResult, BackendFact};
use novarocks_query::query_control::StatementDetailMissingReason;

fn activation(script: &Logical) -> ActionResult {
    ActionResult::Backend(BackendFact::AttemptActivated {
        activation: script.activation,
        root: None,
    })
}

#[test]
fn result_alone_joined_result_and_missing_result_are_distinct() {
    for (result, exit) in [(true, false), (true, true), (false, true)] {
        let mut script = Logical::new(false);
        let mut job = Running::new(StatementJob::Activate);
        if result {
            job.reported = true;
            script.result(activation(&script));
            assert!(script.core.facts().attempt().activated);
        }
        let held = script.core.facts().outstanding_actions();
        if exit {
            if !job.reported {
                script.result(logical::missing(job.kind, script.activation));
            }
            script.apply(LogicalInput::ActionExited {
                action: script.action,
            });
        }
        let facts = script.core.facts();
        if result {
            assert!(facts.failure().is_none());
            assert_eq!(facts.outstanding_actions(), held - usize::from(exit));
        } else {
            assert!(!facts.attempt().activated);
            assert_eq!(
                facts.failure().unwrap().execution_failure().unwrap().fact(),
                QueryFailureReason::BackendFuturePanicked.failure_fact()
            );
        }
    }
}

#[tokio::test]
async fn original_join_cannot_overtake_the_queued_result() {
    let mut script = Logical::new(false);
    let mut scope = JobScope::new(|_| panic!("the original must join here"));
    let mut inbox = Inbox::default();
    let sender = inbox.sender.clone();
    let action = script.action;
    let result = activation(&script);
    assert!(
        scope
            .spawn(
                &JobExecutor::data(tokio::runtime::Handle::current()),
                action,
                async move {
                    sender.emit(Message::Result(action, result));
                }
            )
            .is_ok()
    );
    let (joined, exit) = scope.next().await.unwrap();
    exit.unwrap();
    inbox.mark_batch();
    let Some(Message::Result(id, result)) = inbox.next_in_batch() else {
        panic!("missing result before exit")
    };
    assert_eq!(id, joined);
    script.result(result);
    let count = script.core.facts().outstanding_actions();
    script.apply(LogicalInput::ActionExited { action: joined });
    assert_eq!(script.core.facts().outstanding_actions(), count - 1);
    assert!(scope.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn release_waits_for_the_collector_that_still_reads() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, false).await;
    let root = c.root();
    rig.worker(&c);
    rig.peer
        .enable_original_final_task_info(root, Vec::new(), false)
        .unwrap();
    let held = rig.peer.hold_final_task_info();
    let slot = c.slot().slot.clone();
    c.launch();
    rig.drive(c.response()).await.unwrap();
    rig.drive(async {
        while !held.waiting() || !rig.peer.single_root_release_observed() {
            tokio::task::yield_now().await;
        }
        // The remote node is closed. Only the read keeps the resources.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    })
    .await;
    assert!(futures::poll!(std::pin::pin!(slot.exit.wait())).is_pending());
    assert_eq!(details.missing(root), StatementDetailMissingReason::Pending);
    drop(held);
    rig.finish(c, Retired::ByWriter).await;
    assert!(slot.exit.wait().await.is_ok());
    assert_eq!(details.available(root).key().identity(), root);
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_registered_readiness_reaches_the_collector_once() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, true).await;
    let (root, mut snapshot) = (c.root(), c.snapshot());
    rig.worker(&c);
    rig.peer
        .enable_original_final_task_info(root, Vec::new(), false)
        .unwrap();
    c.launch();
    rig.drive(c.response()).await.unwrap();
    rig.drive(snapshot.changed()).await.unwrap();
    let published = snapshot.published().expect("ready computation");
    rig.finish(c, Retired::ByWriter).await;
    // The sender left without a second snapshot.
    assert!(snapshot.changed().await.is_err());
    assert!(Arc::ptr_eq(&published, &snapshot.published().unwrap()));
    assert_eq!(details.available(root).key().identity(), root);
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_cancelled_computation_has_no_credential_and_no_snapshot() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, true).await;
    let (root, mut snapshot) = (c.root(), c.snapshot());
    rig.worker(&c);
    rig.peer.defer_single_root_terminal().unwrap();
    rig.peer.defer_single_root_first_reply().unwrap();
    c.launch();
    rig.drive(async {
        while !rig.peer.single_root_first_reply_waiting() {
            tokio::task::yield_now().await;
        }
    })
    .await;
    c.cancel();
    assert!(rig.drive(c.response()).await.is_err());
    rig.finish(c, Retired::ByWriter).await;
    assert!(snapshot.changed().await.is_err());
    assert!(snapshot.published().is_none());
    assert_eq!(details.missing(root), StatementDetailMissingReason::Lost);
    rig.drain(false).await;
}
