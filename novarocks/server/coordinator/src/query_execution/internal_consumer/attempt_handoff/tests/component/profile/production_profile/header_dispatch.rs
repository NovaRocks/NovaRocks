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

//! Original header dispatch, launch custody, then original Root cancel.
//! No Worker receipt, terminal or actual exit is inferred from a missing RPC.
use super::*;
pub(super) async fn cancel_original_header_handoff(
    original: &mut OriginalProfileRun,
    probe: &Arc<OriginalInstallProbe>,
    metadata: &Arc<MetadataIoAdmission>,
    first: &Arc<crate::query_execution::backend_execution_adapter::original_install_fixture::OriginalInstallRow>,
) {
    let gate = drive(
        "original header before launch",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        false,
        async {
            loop {
                if let Some(gate) = first.original_establish_handoff()
                    && gate.entered()
                {
                    break gate;
                }
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    original.held_establish = Some(gate.clone());
    assert!(!gate.withdrawn());
    assert!(!first.actual_exit_observed());
    original
        .root
        .as_ref()
        .unwrap()
        .owner
        .cancellation_requester()
        .request(novarocks_workload_control::CancellationReason::Requested)
        .unwrap();

    drive(
        "withdraw the held header",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        false,
        async {
            while !gate.withdrawn() {
                tokio::task::yield_now().await;
            }
        },
    )
    .await;
    assert!(!first.actual_exit_observed());
    assert!(
        futures::poll!(std::future::poll_fn(|cx| original
            .start
            .exit
            .as_mut()
            .unwrap()
            .poll_exit(cx)))
        .is_pending()
    );

    gate.release();
    drop(original.held_establish.take());
    let error = drive(
        "SAME cancelled business outcome without Ready",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        true,
        original.start.ready.take().unwrap(),
    )
    .await
    .err()
    .expect("an original cancelled computation cannot publish Ready");
    assert_eq!(
        error.kind(),
        novarocks_coordination_types::QueryExecutionErrorKind::Cancelled
    );
    drop(original.output.take());
    let mut exit = original.start.exit.take().unwrap();
    let receipt = drive(
        "SAME actual backend/AP/LP exit after original job settlement",
        Some(probe),
        None,
        &mut original.bootstrap,
        metadata,
        true,
        std::future::poll_fn(|cx| exit.poll_exit(cx)),
    )
    .await
    .unwrap();
    assert!(first.actual_exit_observed());
    {
        let view = receipt.view();
        assert!(matches!(
            view.runtime_actor_result(),
            Some(novarocks_query::api::logical_runtime::LogicalExit::Completed)
        ));
        assert!(!view.role_failed());
        assert!(!view.internal_consumer_failed());
        assert!(view.backend_preparation_failure().is_none());
        assert!(view.backend_body_cleanup_panic().is_none());
        assert!(!view.backend_dormant_failed());
    }
    let actual = original.peers[0].applied_requests();
    let decoded = actual
        .iter()
        .flat_map(|request| &request.operations)
        .map(|wire| {
            novarocks_rpc_codec::operation::decode_operation(
                wire,
                novarocks_rpc_codec::FieldPath::root("original_authorized_cancel"),
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        actual
            .iter()
            .all(|request| request.creation_header.is_none())
    );
    assert!(!decoded.iter().any(|operation| matches!(
        operation,
        novarocks_rpc_codec::operation::DecodedOperation::CreateTask(_)
    )));
    assert!(probe.row(1).is_none());
    drop((receipt, exit));
}

#[tokio::test]
async fn original_header_remains_in_its_actual_handoff_custody_across_cancel() {
    super::run_original(Scenario::Cancel).await;
}
