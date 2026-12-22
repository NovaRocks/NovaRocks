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

use super::*;

use crate::rpc::transport::ChannelAcquisitionError;
use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
use crate::task_execution::host::subscriptions::SubscriptionFailureRecord;
use novarocks_cluster_types::WorkerProcessId;
use novarocks_coordination_types::AttemptActionId;
use novarocks_execution_types::{AttemptId, NodeExecutionRef, QueryExecutionId, QueryId};
use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
use novarocks_rpc_transport::rpc_lane::coordinator_lane_connections;
use std::num::NonZeroU64;

#[tokio::test]
async fn covered_foreign_process_retires_only_the_channel_that_opened_on_it() {
    let peer = Loopback::start().await;
    let old = novarocks_cluster_types::testkit::worker_process_id();
    let replacement = WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7()).unwrap();
    assert_ne!(old, replacement);
    let data_runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
    let old_client = Client::for_backend(peer.descriptor(old), data_runtime.clone());
    let replacement_client =
        Client::for_backend(peer.descriptor(replacement), data_runtime.clone());
    let (_, original) = old_client.covered_subscription_for_test().await.unwrap();
    let (_, successor) = replacement_client
        .covered_subscription_for_test()
        .await
        .unwrap();
    let query = QueryExecutionId::new(QueryId::new(71, 73), AttemptId::new(1).unwrap()).unwrap();
    let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
    let node_execution = NodeExecutionRef::new(query, coordinator, old);

    for (round, foreign_process) in [(1, false), (2, true)] {
        // Rotate to the original slot before each opening.
        for _ in 1..coordinator_lane_connections(CoordinatorRpcLane::Observation) {
            old_client.covered_subscription_for_test().await.unwrap();
        }
        let expected_kind = if foreign_process {
            peer.expect_covered_foreign_process(replacement);
            ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: false,
            }
        } else {
            peer.expect_covered_rejection(tonic::Code::FailedPrecondition);
            ObservationFailureKind::RpcRejected
        };
        let generation = NonZeroU64::new(round).unwrap();
        let key = StreamKey {
            node_execution,
            generation,
        };
        let failures = SubscriptionFailureRecord::new(AttemptActionId::new(generation), key);
        let io = BackendCoveredSubscriptionIo {
            key,
            client: old_client.clone(),
            failures: failures.clone(),
        };
        let outcome = io
            .open_original(RevisionStatusSubscription {
                node_execution,
                generation,
                resume_revision: 0,
            })
            .await;
        let Err(failure) = outcome else {
            panic!("the old request was refused");
        };
        assert_eq!(failure.kind, expected_kind);
        assert_eq!(failure.cause.original, failures.reference());
        assert_eq!(original.is_retired(), foreign_process);
        assert_eq!(failures.is_terminal_candidate(), !foreign_process);
        assert!(!successor.is_retired());
    }
    assert_eq!(peer.subscription_requests().len(), 2);
}

#[test]
fn backend_covered_failures_preserve_original_retry_and_connection_evidence() {
    use ObservationFailureKind::{RecoverableTransport, RpcRejected};

    let open = BackendSubscriptionFailure::Open(
        novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
            tonic::Status::failed_precondition("the covered subscription was rejected"),
        ),
    );
    let read = BackendSubscriptionFailure::Read(
        novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
            tonic::Status::unavailable("connection reset is only status text"),
        ),
    );
    let typed_loss = BackendSubscriptionFailure::Read(
        novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
            tonic::Status::from_error(Box::new(std::io::Error::from(
                std::io::ErrorKind::ConnectionReset,
            ))),
        ),
    );
    let local_channel = BackendSubscriptionFailure::Channel(ChannelAcquisitionError::fatal(
        "channel acquisition failed before a connection was observed",
    ));

    assert_eq!(open.kind(), RpcRejected);
    assert_eq!(
        read.kind(),
        RecoverableTransport {
            observed_connection_loss: false,
        },
    );
    assert_eq!(
        typed_loss.kind(),
        RecoverableTransport {
            observed_connection_loss: true,
        },
    );
    assert_eq!(
        local_channel.kind(),
        ObservationFailureKind::ProtocolViolation
    );
    for code in [tonic::Code::OutOfRange, tonic::Code::ResourceExhausted] {
        let failure = || {
            novarocks_coordinator_rpc::subscription::SubscriptionStatus::from_status_for_test(
                tonic::Status::new(code, "size or capacity"),
            )
        };
        assert_eq!(
            BackendSubscriptionFailure::Open(failure()).kind(),
            RpcRejected
        );
        assert_eq!(
            BackendSubscriptionFailure::Read(failure()).kind(),
            RpcRejected
        );
    }
}
