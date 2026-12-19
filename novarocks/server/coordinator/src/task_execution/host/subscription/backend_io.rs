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
    rpc::transport::Client,
    task_execution::host::observations::{ObservationError, backing},
};
use novarocks_attempt::{
    failure::HostProjectedFailure,
    input::{ObservationFailure, ObservationFailureKind},
};
use novarocks_control_runtime::actor::Actor;
use novarocks_coordinator_rpc::subscription::StatusStream;
pub(crate) use novarocks_coordinator_rpc::subscription::SubscriptionFailure as BackendSubscriptionFailure;
use novarocks_proto::novarocks::TaskStatusStreamEvent;

use novarocks_rpc_codec::operation::RevisionStatusSubscription;
use std::{alloc::Layout, future::Future, sync::Arc};

pub(super) trait FailureKind {
    fn kind(&self) -> ObservationFailureKind;
}
impl FailureKind for BackendSubscriptionFailure {
    fn kind(&self) -> ObservationFailureKind {
        match self {
            Self::WrongClient { .. } => ObservationFailureKind::ProtocolViolation,
            // The responder refused the request before sending any covered
            // facts. Only topology can establish process replacement.
            Self::ForeignProcess(_) => ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: false,
            },
            Self::Channel(
                novarocks_coordinator_rpc::transport::ChannelAcquisitionError::Fatal(_),
            ) => ObservationFailureKind::ProtocolViolation,
            Self::Channel(error) => ObservationFailureKind::RecoverableTransport {
                observed_connection_loss: error.observed_connection_loss(),
            },
            Self::Open(status) | Self::Read(status) if status.rejected() => {
                ObservationFailureKind::RpcRejected
            }
            Self::Open(status) | Self::Read(status) => {
                ObservationFailureKind::RecoverableTransport {
                    observed_connection_loss: status.observed_connection_loss(),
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

        let deadline = tokio::time::Instant::now()
            + novarocks_attempt::observation::opening::COVERED_OPENING_BUDGET;
        let stream = self
            .client
            .subscribe(request, deadline)
            .await
            .map_err(|error| retain(self.failures.as_ref(), self.key, error))?;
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
    stream: StatusStream,
    key: StreamKey,
    failures: Arc<dyn BackendSubscriptionFailureCustody>,
}

impl BackendCoveredSubscriptionStream {
    async fn next_original(&mut self) -> Result<Option<TaskStatusStreamEvent>, ObservationFailure> {
        self.stream
            .message()
            .await
            .map_err(|error| retain(self.failures.as_ref(), self.key, error))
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
#[path = "backend_io/tests.rs"]
mod tests;
