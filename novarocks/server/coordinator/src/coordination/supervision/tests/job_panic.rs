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
    for fault in [
        Fault::ActivateJob,
        Fault::Reader,
        Fault::SendBeforeReport,
        Fault::SendAfterReport,
    ] {
        let mut rig = Rig::new().await;
        let mut c = rig.start(None).await;
        let send = matches!(fault, Fault::SendBeforeReport | Fault::SendAfterReport);
        if send {
            // The submission callback unwinds before the ordinary RPC can
            // be polled. The peer can still accept Abort for the same node.
            rig.peer
                .accept_abort(c.logical.probe.node_executions.lock().unwrap()[0]);
        } else {
            rig.worker(&c);
        }
        let error = c.outcome(&[fault]).await.unwrap_err();
        assert!(error.execution_failure().is_some(), "{error:?}");
        rig.finish(c, false).await;
        if send {
            assert_eq!(rig.peer.control_requests(), 1);
            assert_eq!(rig.peer.applied_requests().len(), 1);
        }
        rig.drain(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn split_loop_panic_retires_the_registry_without_claiming_source_exit() {
    let mut rig = Rig::new().await;
    let split = Arc::new(OriginalSplitObservation::default());
    let mut c = rig.start(Some(split.clone())).await;
    rig.worker(&c);
    rig.peer.defer_single_root_terminal().unwrap();
    assert!(c.outcome(&[Fault::Split]).await.is_err());
    rig.finish(c, true).await;
    assert_eq!(split.closes.load(Ordering::Acquire), 0);
    assert_eq!(split.drops.load(Ordering::Acquire), 0);
    rig.drain(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn a_failed_diagnostic_read_leaves_the_original_result_intact() {
    let mut rig = Rig::new().await;
    let mut c = rig
        .start_with(None, true, ResultWindowClass::Internal)
        .await;
    rig.worker(&c);
    c.outcome(&[Fault::Diagnostic]).await.unwrap();
    rig.finish(c, false).await;
    assert!(rig.peer.single_root_release_observed());
    rig.drain(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn receipt_wait_panic_preserves_the_already_published_end() {
    Rig::new().await.client_interruption(Fault::EndJob).await;
}
