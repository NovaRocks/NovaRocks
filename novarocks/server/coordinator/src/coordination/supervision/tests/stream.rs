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

//! One loopback DATA segment crosses the real statement binding, writer,
//! consumer receipts and HTTP registry. Stop the writer on either side of End.
use super::*;
use crate::query_execution::logical_execution::OriginalComputationStart;
use novarocks_query::protocol_delivery::StreamingStatementResult;
use novarocks_trino_http::testkit::RegisteredStream;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn original_writer_loss_cannot_retract_end_or_a_sealed_page() {
    for (fault, sealed) in [
        (Fault::BeforeEnd, false),
        (Fault::AfterEnd, false),
        (Fault::AfterEnd, true),
    ] {
        let mut rig = Rig::new().await;
        let (http, session, delivery) = tokio::time::timeout(
            WAIT,
            RegisteredStream::open(
                rig.control.clone(),
                Arc::new(novarocks_access_control_testkit::TestPolicy::default()),
            ),
        )
        .await
        .expect("initial GET starts a statement");
        let b = rig.bootstrap.as_mut().unwrap();
        let mut statement = rig
            .control
            .begin_queued_governed_query_statement_with_result(
                session,
                &b.workload,
                None,
                None,
                None,
                ResultWindowClass::Client,
                novarocks_query_admission::StatementScheduling::GLOBAL_DEFAULT,
            )
            .await
            .unwrap();
        let decision = statement.decision().clone();
        let scope = statement.scope().clone();
        let window = statement.result_window_alias().unwrap();
        let mut start = OriginalComputationStart::default();
        start.bind_statement_execution(&statement.action_context(Some(&window)));
        let binding = QueryResultCapacityBinding::try_new(&scope, window).unwrap();
        let context = OriginalRecipeContext {
            fixture: &mut b.fixture,
            process: &b.process,
            data: &rig.data,
            clock: &b.clock,
            descriptor: b.descriptor.clone(),
            client: b.client.clone(),
        };
        let mut logical = crate::fixtures::recipe::install_client_recipe(
            Some(start),
            context,
            statement.take_execution_owner().unwrap(),
            binding,
        );
        tokio::time::timeout(WAIT, logical.probe.wait_activated())
            .await
            .unwrap();
        let slot = logical.binding.writer_binding().unwrap().slot.clone();
        let root = logical.probe.root.lock().unwrap().unwrap();
        rig.peer
            .enable_single_root_encoded_result(
                root,
                novarocks_result_types::RootOutputKind::ClientRows,
                bytes::Bytes::from_static(b"\x03\x00\x00\x00[7]"),
                1,
            )
            .unwrap();
        let (release, wait) = tokio::sync::oneshot::channel();
        if fault == Fault::AfterEnd {
            *slot.probe.after_end.lock() = Some(wait);
        }
        slot.probe.arm(&[fault]);
        logical.probe.release_activation();
        let ready = tokio::time::timeout(WAIT, logical.ready.take().unwrap())
            .await
            .unwrap()
            .unwrap();
        let stream = StreamingStatementResult::try_from_execution(ready, statement).unwrap();
        assert!(delivery.send(stream).is_ok());
        if fault == Fault::AfterEnd {
            tokio::time::timeout(WAIT, http.wait_for_buffered_end())
                .await
                .unwrap();
            assert_eq!(b.workload.admission.snapshot().admitted_queries, 1);
            if sealed {
                let page = tokio::time::timeout(WAIT, http.page(0))
                    .await
                    .expect("last page");
                assert_eq!(page["data"], serde_json::json!([[7]]));
                assert_eq!(b.workload.admission.snapshot().admitted_queries, 0);
                assert!(decision.first().is_none());
            }
            release.send(()).unwrap();
        }
        let exit = logical.exit.as_mut().unwrap();
        let cause = rig
            .drive(poll_fn(|cx| match exit.poll_owner_failure(cx) {
                Some(cause) => std::task::Poll::Ready(cause),
                None => std::task::Poll::Pending,
            }))
            .await;
        assert_eq!(slot.probe.fired(), [fault]);
        let terminal = rig.drive(http.page(u64::from(sealed))).await;
        let detail = rig.drive(http.detail()).await;
        assert!(terminal.get("data").is_none());
        if sealed {
            assert!(decision.first().is_none());
            assert_eq!(terminal["stats"]["state"], "FINISHED");
            assert_eq!(detail["state"], "FINISHED");
        } else {
            assert!(decision.first().is_some());
            assert_eq!(
                decision.terminal_error().execution_failure(),
                cause.execution_failure()
            );
            assert_eq!(terminal["stats"]["state"], "FAILED");
            assert_eq!(
                terminal["error"]["message"],
                detail["failureInfo"]["message"]
            );
            assert_eq!(terminal["error"]["errorCode"], detail["errorCode"]["code"]);
        }
        assert_eq!(
            rig.bootstrap
                .as_ref()
                .unwrap()
                .workload
                .admission
                .snapshot()
                .admitted_queries,
            0
        );
        let receipt = rig.drive(poll_fn(|cx| exit.poll_exit(cx))).await.unwrap();
        assert!(matches!(
            receipt.view().runtime_actor_result(),
            Some(LogicalExit::OwnerFailed(_))
        ));
        drop((receipt, decision, logical, slot));
        tokio::time::timeout(WAIT, http.finish())
            .await
            .expect("registry drain");
        tokio::time::timeout(
            WAIT,
            rig.bootstrap.as_ref().unwrap().workload.wait_until_idle(),
        )
        .await
        .unwrap();
        rig.drain(false).await;
    }
}
