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

//! One authenticated Backend covered status stream for an admitted generation.

use super::{
    CoveredSubscriptionIo, CoveredSubscriptionStream, StreamKey, SubscriptionEnd,
    SubscriptionFailureCustody, SubscriptionGeneration, SubscriptionIoFuture, SubscriptionRunError,
};
use crate::{
    rpc::{
        task_transport::wire::subscription_rejection_is_fatal,
        transport::{ChannelAcquisitionError, Client, is_observed_connection_loss},
    },
    task_execution::host::observations::{ObservationError, backing},
};
use novarocks_attempt::{
    failure::HostProjectedFailure,
    input::{ObservationFailure, ObservationFailureKind},
};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_control_runtime::actor::Actor;
use novarocks_native_adapter::task_protocol::status_subscription_refusing_process;
use novarocks_proto::novarocks::TaskStatusStreamEvent;
use novarocks_rpc_codec::operation::{
    RevisionStatusSubscription, encode_revision_status_subscription,
};
use novarocks_rpc_codec::rpc::RpcMethod;
use std::{alloc::Layout, future::Future, sync::Arc};

/// The original failure object and the phase that observed it.
#[derive(Debug)]
pub(crate) enum BackendSubscriptionFailure {
    #[allow(
        dead_code,
        reason = "The original backend subscription failure retains both process identities."
    )]
    WrongClient {
        expected: WorkerProcessId,
        actual: WorkerProcessId,
    },
    Channel(ChannelAcquisitionError),
    ForeignProcess(tonic::Status),
    Open(tonic::Status),
    Read(tonic::Status),
}

impl BackendSubscriptionFailure {
    pub(super) fn kind(&self) -> ObservationFailureKind {
        match self {
            Self::WrongClient { .. } => ObservationFailureKind::ProtocolViolation,
            // The responder refused the request before sending any covered
            // facts. Only topology can establish process replacement.
            Self::ForeignProcess(_) => ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: false,
            },
            Self::Channel(error) => ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: error.observed_connection_loss(),
            },
            Self::Open(status) | Self::Read(status) if subscription_rejection_is_fatal(status) => {
                ObservationFailureKind::RpcRejected
            }
            Self::Open(status) | Self::Read(status) => {
                ObservationFailureKind::RecoverableTransport {
                    observed_connection_loss: is_observed_connection_loss(status),
                }
            }
        }
    }
}

/// The same admitted Source retains the raw failure in its original canonical
/// record, including the opening/reading site, and returns its passive projection.
pub(crate) trait BackendSubscriptionFailureCustody: SubscriptionFailureCustody {
    fn retain_backend_failure(
        &self,
        key: StreamKey,
        failure: BackendSubscriptionFailure,
    ) -> HostProjectedFailure;
}

struct BackendCoveredSubscriptionIo {
    key: StreamKey,
    client: Client,
    failures: Arc<dyn BackendSubscriptionFailureCustody>,
}

impl BackendCoveredSubscriptionIo {
    async fn open_original(
        &self,
        request: RevisionStatusSubscription,
    ) -> Result<Box<dyn CoveredSubscriptionStream>, ObservationFailure> {
        assert_eq!(
            (request.node_execution, request.generation),
            (self.key.node_execution, self.key.generation),
            "the admitted generation supplies its own immutable covered request",
        );
        let expected = self.key.node_execution.worker_process_id();
        let actual = self.client.worker_process_id();
        if actual != expected {
            return Err(retain(
                self.failures.as_ref(),
                self.key,
                BackendSubscriptionFailure::WrongClient { expected, actual },
            ));
        }
        // First poll is owned by OrderedObservationInput::poll_open. Keep the
        // opening deadline off the long-lived response body.
        let deadline = tokio::time::Instant::now()
            + novarocks_attempt::observation::opening::COVERED_OPENING_BUDGET;
        let wire = encode_revision_status_subscription(request);
        let (mut grpc, acquired) = self
            .client
            .grpc_for_covered_subscription_until(deadline)
            .await
            .map_err(|error| {
                retain(
                    self.failures.as_ref(),
                    self.key,
                    BackendSubscriptionFailure::Channel(error),
                )
            })?;
        let stream = tokio::time::timeout_at(
            deadline,
            grpc.subscribe_task_status(tonic::Request::new(wire)),
        )
        .await
        .map_err(|_| {
            retain(
                self.failures.as_ref(),
                self.key,
                BackendSubscriptionFailure::Open(tonic::Status::deadline_exceeded(
                    "covered subscription opening expired",
                )),
            )
        })?
        .map_err(|error| {
            let original =
                if status_subscription_refusing_process(&error).is_some_and(|id| id != expected) {
                    // A transport reconnect can reach the replacement before
                    // the Control probe confirms it. Release the exact cached
                    // channel that occupied a position on the replacement.
                    self.client
                        .invalidate_channel_if_current(RpcMethod::SubscribeTaskStatus, &acquired);
                    BackendSubscriptionFailure::ForeignProcess(error)
                } else {
                    BackendSubscriptionFailure::Open(error)
                };
            retain(self.failures.as_ref(), self.key, original)
        })?
        .into_inner();
        Ok(Box::new(BackendCoveredSubscriptionStream {
            stream,
            key: self.key,
            failures: Arc::clone(&self.failures),
        }))
    }
}

impl CoveredSubscriptionIo for BackendCoveredSubscriptionIo {
    fn open(
        &self,
        request: RevisionStatusSubscription,
    ) -> SubscriptionIoFuture<'_, Result<Box<dyn CoveredSubscriptionStream>, ObservationFailure>>
    {
        Box::pin(self.open_original(request))
    }
}

struct BackendCoveredSubscriptionStream {
    // The original Tonic response body holds its RPC lane stream position
    // until EOF or actual drop inside the credentialed generation body.
    stream: tonic::Streaming<TaskStatusStreamEvent>,
    key: StreamKey,
    failures: Arc<dyn BackendSubscriptionFailureCustody>,
}

impl BackendCoveredSubscriptionStream {
    async fn next_original(&mut self) -> Result<Option<TaskStatusStreamEvent>, ObservationFailure> {
        self.stream.message().await.map_err(|error| {
            retain(
                self.failures.as_ref(),
                self.key,
                BackendSubscriptionFailure::Read(error),
            )
        })
    }
}

impl CoveredSubscriptionStream for BackendCoveredSubscriptionStream {
    fn next(
        &mut self,
    ) -> SubscriptionIoFuture<'_, Result<Option<TaskStatusStreamEvent>, ObservationFailure>> {
        Box::pin(self.next_original())
    }
}

fn retain(
    failures: &dyn BackendSubscriptionFailureCustody,
    key: StreamKey,
    original: BackendSubscriptionFailure,
) -> ObservationFailure {
    let kind = original.kind();
    let cause = failures.retain_backend_failure(key, original);
    ObservationFailure { kind, cause }
}

impl<A: Actor> SubscriptionGeneration<A> {
    /// Consume the actual prepared generation in the original credentialed
    /// carrier. Its original Work and ExitCustody wrap this same future.
    pub(crate) fn run_backend(
        self,
        client: Client,
        failures: Arc<dyn BackendSubscriptionFailureCustody>,
    ) -> impl Future<Output = Result<SubscriptionEnd, SubscriptionRunError>> + Send {
        let key = self
            .guard
            .as_ref()
            .expect("original prepared generation")
            .key;
        let io = Arc::new(BackendCoveredSubscriptionIo {
            key,
            client,
            failures: Arc::clone(&failures),
        });
        self.run(io, failures)
    }
}

/// First-party backing for one live Backend stream. Open creates the stream
/// box before its future is destroyed. The read loop holds one future at a
/// time and starts after open is destroyed.
pub(in crate::task_execution::host) fn backend_subscription_io_backing_bytes()
-> Result<usize, ObservationError> {
    fn open_layout<F: Future>(
        _: fn(&'static BackendCoveredSubscriptionIo, RevisionStatusSubscription) -> F,
    ) -> Layout {
        Layout::new::<F>()
    }
    fn next_layout<F: Future>(_: fn(&'static mut BackendCoveredSubscriptionStream) -> F) -> Layout {
        Layout::new::<F>()
    }

    let opening = open_layout(BackendCoveredSubscriptionIo::open_original).size();
    let reading = next_layout(BackendCoveredSubscriptionStream::next_original).size();
    backing::sum([
        backing::arc::<BackendCoveredSubscriptionIo>()?.size(),
        Layout::new::<BackendCoveredSubscriptionStream>().size(),
        opening.max(reading),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::{data_runtime::CoordinatorDataRuntime, task_transport::tests::Loopback};
    use crate::task_execution::host::subscriptions::SubscriptionFailureRecord;
    use novarocks_coordination_types::AttemptActionId;
    use novarocks_execution_types::{AttemptId, NodeExecutionRef, QueryExecutionId, QueryId};
    use novarocks_native_adapter::rpc_lane::coordinator_lane_connections;
    use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
    use std::num::NonZeroU64;

    #[tokio::test]
    async fn covered_foreign_process_retires_only_the_channel_that_opened_on_it() {
        let peer = Loopback::start().await;
        let old = novarocks_cluster_types::testkit::worker_process_id();
        let replacement = WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7()).unwrap();
        assert_ne!(old, replacement);
        let data_runtime = CoordinatorDataRuntime::new(tokio::runtime::Handle::current());
        let old_client = Client::for_backend(peer.descriptor(old), data_runtime.clone());
        let replacement_client = Client::for_backend(peer.descriptor(replacement), data_runtime);
        let (_, original) = old_client.grpc_for_covered_subscription().await.unwrap();
        let (_, successor) = replacement_client
            .grpc_for_covered_subscription()
            .await
            .unwrap();
        let query =
            QueryExecutionId::new(QueryId::new(71, 73), AttemptId::new(1).unwrap()).unwrap();
        let coordinator = novarocks_cluster_types::testkit::coordinator_process_id();
        let node_execution = NodeExecutionRef::new(query, coordinator, old);

        for (round, foreign_process) in [(1, false), (2, true)] {
            // Rotate to the original slot before each opening.
            for _ in 1..coordinator_lane_connections(CoordinatorRpcLane::Observation) {
                old_client.grpc_for_covered_subscription().await.unwrap();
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

        let open = BackendSubscriptionFailure::Open(tonic::Status::failed_precondition(
            "the covered subscription was rejected",
        ));
        let read = BackendSubscriptionFailure::Read(tonic::Status::unavailable(
            "connection reset is only status text",
        ));
        let typed_loss = BackendSubscriptionFailure::Read(tonic::Status::from_error(Box::new(
            std::io::Error::from(std::io::ErrorKind::ConnectionReset),
        )));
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
            RecoverableTransport {
                observed_connection_loss: false,
            },
        );
    }
}
