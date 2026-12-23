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

//! Preserve RPC evidence across projection without exposing status text to clients.

use super::super::{
    failure::{OriginalSubscriptionFailure, SubscriptionError},
    read_record::StreamKey,
};
use super::fixtures::{Backend, id, node};
use crate::rpc::transport::{ChannelAcquisitionError, Client};
use novarocks_attempt::{
    ids::IdSeed,
    input::{ObservationEvent, ObservationFailureKind},
    observation::retry::{CoveredRetryBudget, RetryDisposition},
};
use novarocks_coordination_types::{
    AttemptActionId, ExecutionFailureSite, MonotonicInstant, QueryFailureReason,
};
use novarocks_coordinator_rpc::subscription::{SubscriptionFailure, SubscriptionStatus};
use novarocks_execution_types::failure::FailureProjection;
use novarocks_rpc_codec::{TransportBudget, rpc::CoordinatorRpcLane};
use novarocks_rpc_transport::rpc_lane::coordinator_lane_connections;
use std::error::Error;

#[tokio::test]
async fn a_foreign_responder_retires_only_the_connection_that_opened_on_it() {
    let mut b = Backend::start(node(), TransportBudget::DEFAULT).await;
    let replacement = novarocks_cluster_types::testkit::worker_process_id();
    let other = Client::for_backend(b.peer.descriptor(replacement), b.runtime.clone());
    let (_, original) = b.client.covered_subscription_for_test().await.unwrap();
    let (_, successor) = other.covered_subscription_for_test().await.unwrap();
    for (round, foreign) in [(1, false), (2, true)] {
        for _ in 1..coordinator_lane_connections(CoordinatorRpcLane::Observation) {
            b.client.covered_subscription_for_test().await.unwrap();
        }
        let expected = if foreign {
            b.peer.expect_covered_foreign_process(replacement);
            ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: false,
            }
        } else {
            b.peer
                .expect_covered_rejection(tonic::Code::FailedPrecondition);
            ObservationFailureKind::RpcRejected
        };
        let (row, _) = b.failed(round).await;
        assert!(matches!(row.event, ObservationEvent::Failed(failure) if failure.kind == expected));
        assert_eq!(original.is_retired(), foreign);
        assert!(!successor.is_retired());
    }
    assert_eq!(b.peer.subscription_requests().len(), 2);
    drop((original, successor, other));
    b.finish().await;
}

#[test]
fn safe_projection_uses_the_open_action_and_preserves_raw_rpc_evidence() {
    let key = StreamKey {
        node_execution: node(),
        generation: id(7),
    };
    let details = bytes::Bytes::from_static(b"opaque status details");
    let status = SubscriptionStatus::from_status_for_test(tonic::Status::with_details(
        tonic::Code::FailedPrecondition,
        "untrusted remote text",
        details.clone(),
    ));
    let error = OriginalSubscriptionFailure::new(
        AttemptActionId::new(id(31)),
        key,
        SubscriptionError::Rpc(SubscriptionFailure::Read(status)),
    );
    let projection = error.projection();
    assert_eq!(projection.kind, ObservationFailureKind::RpcRejected);
    assert_eq!(projection.cause.original.0, id(31));
    let raw = error
        .source()
        .unwrap()
        .downcast_ref::<tonic::Status>()
        .unwrap();
    assert_eq!(raw.message(), "untrusted remote text");
    assert_eq!(raw.details(), details.as_ref());
    let input = error.preparation_input();
    assert_eq!(
        input.site(),
        ExecutionFailureSite::Backend {
            process: key.node_execution.worker_process_id()
        }
    );
    assert_eq!(
        input.fact(),
        QueryFailureReason::ObservationLost.failure_fact()
    );
    assert_eq!(input.attempt_class(), projection.cause.class);
    assert!(!input.detail().as_str().contains(raw.message()));
    assert!(!error.to_string().contains(raw.message()));
}

#[test]
fn only_typed_loss_survives_retry_and_only_liveness_resets_it() {
    use ObservationFailureKind::{RecoverableTransport, RpcRejected};
    let status = SubscriptionStatus::from_status_for_test;
    let reset = || {
        status(tonic::Status::from_error(Box::new(std::io::Error::from(
            std::io::ErrorKind::ConnectionReset,
        ))))
    };
    let now = MonotonicInstant::ORIGIN;
    let mut retry = CoveredRetryBudget::new(8, IdSeed::new(17, 1), 77).unwrap();
    for (index, error) in [
        SubscriptionFailure::Read(status(tonic::Status::unavailable("connection reset"))),
        SubscriptionFailure::Open(status(tonic::Status::deadline_exceeded("local timeout"))),
        SubscriptionFailure::Open(reset()),
        SubscriptionFailure::Channel(ChannelAcquisitionError::retryable_network(
            "connection refused",
        )),
        SubscriptionFailure::Read(reset()),
    ]
    .into_iter()
    .enumerate()
    {
        let generation = id(index as u64 + 1);
        let loss = matches!(index, 2 | 4);
        let kind = SubscriptionError::Rpc(error).kind();
        assert_eq!(
            kind,
            RecoverableTransport {
                observed_connection_loss: loss
            }
        );
        retry.begin_generation(generation).unwrap();
        assert!(matches!(
            retry.failed(generation, now, loss),
            RetryDisposition::Backoff { .. }
        ));
        assert_eq!(retry.typed_connection_loss(), index >= 2);
    }
    retry.begin_generation(id(6)).unwrap();
    assert!(retry.typed_connection_loss());
    retry.liveness(id(6));
    assert!(!retry.typed_connection_loss());
    for code in [tonic::Code::ResourceExhausted, tonic::Code::OutOfRange] {
        for site in [SubscriptionFailure::Open, SubscriptionFailure::Read] {
            assert_eq!(
                SubscriptionError::Rpc(site(status(tonic::Status::new(code, "capacity")))).kind(),
                RpcRejected
            );
        }
    }
    assert_eq!(
        SubscriptionError::Rpc(SubscriptionFailure::Channel(
            ChannelAcquisitionError::fatal("local refusal")
        ))
        .kind(),
        ObservationFailureKind::ProtocolViolation
    );
}
