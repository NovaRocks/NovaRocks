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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn activation_reader_and_send_panics_retire_the_registered_query() {
    for (fault, expected) in [
        (Fault::ActivateJob, Retired::BySupervisor),
        (Fault::Reader, Retired::ByWriter),
        (Fault::SendBeforeReport, Retired::ByWriter),
        (Fault::SendAfterReport, Retired::ByWriter),
    ] {
        let mut rig = Rig::new().await;
        let mut c = rig.start(None).await;
        let send = matches!(fault, Fault::SendBeforeReport | Fault::SendAfterReport);
        if send {
            // The channel owns the ordinary call before the callback unwinds.
            // Bind the peer to the node so either RPC may arrive first.
            let node = c.logical.probe.node_executions.lock().unwrap()[0];
            let root = c.logical.probe.root.lock().unwrap().unwrap();
            rig.peer
                .enable_original_node_execution_lifecycle(
                    &rig.peer.descriptor(node.worker_process_id()),
                    node,
                    &[root],
                )
                .unwrap();
        } else {
            rig.worker(&c);
        }
        let error = c.outcome(&[fault]).await.unwrap_err();
        assert!(error.execution_failure().is_some(), "{error:?}");
        rig.finish(c, expected).await;
        if send {
            assert_eq!(rig.peer.control_requests(), 1);
            use novarocks_proto::novarocks::task_operation::Operation;
            let mut aborts = 0;
            let mut creates = 0;
            for request in rig.peer.applied_requests() {
                assert_eq!(request.operations.len(), 1);
                match &request.operations[0].operation {
                    Some(Operation::AbortNodeExecution(_)) if request.creation_header.is_none() => {
                        aborts += 1
                    }
                    Some(Operation::CreateTask(_)) if request.creation_header.is_some() => {
                        creates += 1
                    }
                    _ => panic!("unexpected operation after submission panic"),
                }
            }
            assert_eq!(aborts, 1);
            assert!(creates <= 1);
        }
        rig.drain(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_panicking_split_job_fails_the_query_and_drops_its_source() {
    use novarocks_attempt::input::{ObservationEvent, ObservationFact};
    use novarocks_execution_types::TaskState;

    let mut rig = Rig::new().await;
    let split = Arc::new(OriginalSplitObservation::default());
    let (mut c, details) = rig.start_observed(Some(split.clone()), false).await;
    let root = c.root();
    rig.worker(&c);
    rig.peer.defer_single_root_terminal().unwrap();
    // A failure racing ahead of Create can leave a rejected Task, whose
    // details are Unavailable. Lost requires a Task the Worker actually ran.
    let (tx, mut events) = tokio::sync::mpsc::unbounded_channel();
    let slot = c.slot().slot.clone();
    slot.probe.applied.set(tx).unwrap();
    let (release, wait) = tokio::sync::oneshot::channel();
    *slot.probe.before_split_panic.lock() = Some(wait);
    let after_running = async {
        while let Some(event) = events.recv().await {
            if let ObservationEvent::Fact {
                fact: ObservationFact::Status(status),
                ..
            } = event
                && status.identity() == root
                && status.state() == TaskState::Running
            {
                release.send(()).unwrap();
                return;
            }
        }
        panic!("the original Root never ran");
    };
    let (result, observed) = tokio::join!(
        c.outcome(&[Fault::Split]),
        tokio::time::timeout(WAIT, after_running)
    );
    observed.expect("the writer applied the original Running status");
    assert!(result.is_err());
    rig.finish(c, Retired::ByWriter).await;
    assert_eq!(details.missing(root), StatementDetailMissingReason::Lost);
    // The panic took the source with it, so nobody could close it.
    assert_eq!(split.closes.load(Ordering::Acquire), 0);
    assert_eq!(split.drops.load(Ordering::Acquire), 1);
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_collector_panic_costs_statistics_but_not_the_result() {
    let mut rig = Rig::new().await;
    let (mut c, details) = rig.start_observed(None, true).await;
    let (root, mut snapshot) = (c.root(), c.snapshot());
    rig.worker(&c);
    c.outcome(&[Fault::Diagnostic]).await.unwrap();
    // The waiting EXPLAIN learns at once that no snapshot can arrive.
    assert!(rig.drive(snapshot.changed()).await.is_err());
    assert!(snapshot.published().is_none());
    rig.finish(c, Retired::ByWriter).await;
    assert_eq!(details.missing(root), StatementDetailMissingReason::Lost);
    assert!(rig.peer.single_root_release_observed());
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn receipt_wait_panic_preserves_the_already_published_end() {
    Rig::new().await.client_interruption(Fault::EndJob).await;
}
