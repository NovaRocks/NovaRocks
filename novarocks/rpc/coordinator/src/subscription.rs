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

//! One opening and reads from that same generation. The caller owns the
//! applied prefix, cancellation, and every resubscription decision.
use crate::transport::{ChannelAcquisitionError, Client, is_observed_connection_loss};
use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::{NodeExecutionRef, TaskIdentity};
use novarocks_proto::novarocks::TaskStatusStreamEvent;
use novarocks_rpc_codec::operation::{CoveredStatusStreamEvent, CoveredStatusStreamFact};
use novarocks_rpc_codec::operation::{
    RevisionStatusSubscription, encode_revision_status_subscription,
};
use novarocks_rpc_codec::rpc::RpcMethod;
use novarocks_rpc_transport::subscription::status_subscription_refusing_process;
use std::fmt;
use tokio::time::Instant;

#[derive(Debug)]
pub struct SubscriptionStatus(tonic::Status);
impl SubscriptionStatus {
    pub fn original(&self) -> &(dyn std::error::Error + 'static) {
        &self.0
    }
    pub fn rejected(&self) -> bool {
        subscription_rejection_is_fatal(&self.0)
    }
    pub fn observed_connection_loss(&self) -> bool {
        is_observed_connection_loss(&self.0)
    }
    #[cfg(novarocks_dev_controls)]
    pub fn from_status_for_test(status: tonic::Status) -> Self {
        Self(status)
    }
}

/// The original failure object and the phase that observed it.
#[derive(Debug)]
pub enum SubscriptionFailure {
    WrongClient {
        expected: WorkerProcessId,
        actual: WorkerProcessId,
    },
    Channel(ChannelAcquisitionError),
    ForeignProcess(SubscriptionStatus),
    Open(SubscriptionStatus),
    Read(SubscriptionStatus),
}

impl Client {
    pub async fn subscribe(
        &self,
        request: RevisionStatusSubscription,
        deadline: Instant,
    ) -> Result<StatusStream, SubscriptionFailure> {
        self.open_status(request, deadline)
            .await
            .map(|(body, _)| body)
    }

    pub(crate) async fn open_status(
        &self,
        request: RevisionStatusSubscription,
        deadline: Instant,
    ) -> Result<(StatusStream, crate::data_runtime::CachedRpcChannel), SubscriptionFailure> {
        let expected = request.node_execution.worker_process_id();
        let actual = self.worker_process_id();
        if actual != expected {
            return Err(SubscriptionFailure::WrongClient { expected, actual });
        }
        let wire = encode_revision_status_subscription(request);
        let (mut grpc, acquired) = self
            .grpc_for_covered_subscription_until(deadline)
            .await
            .map_err(SubscriptionFailure::Channel)?;
        let expired = || {
            SubscriptionFailure::Open(SubscriptionStatus(tonic::Status::deadline_exceeded(
                "covered subscription opening expired",
            )))
        };
        let headers = tokio::time::timeout_at(
            deadline,
            grpc.subscribe_task_status(tonic::Request::new(wire)),
        )
        .await
        .map_err(|_| expired())?;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let stream = headers
            .map_err(|error| {
                if status_subscription_refusing_process(&error).is_some_and(|id| id != expected) {
                    self.invalidate_channel_if_current(RpcMethod::SubscribeTaskStatus, &acquired);
                    SubscriptionFailure::ForeignProcess(SubscriptionStatus(error))
                } else {
                    SubscriptionFailure::Open(SubscriptionStatus(error))
                }
            })?
            .into_inner();
        Ok((StatusStream(stream), acquired))
    }

    #[cfg(novarocks_dev_controls)]
    pub async fn probe_status(
        &self,
        request: RevisionStatusSubscription,
        deadline: Instant,
    ) -> Result<(StatusStream, crate::data_runtime::CachedRpcChannel), SubscriptionFailure> {
        self.open_status(request, deadline).await
    }
}

/// The original response body owns the lane position until EOF or drop.
pub struct StatusStream(tonic::Streaming<TaskStatusStreamEvent>);
impl StatusStream {
    pub async fn message(&mut self) -> Result<Option<TaskStatusStreamEvent>, SubscriptionFailure> {
        self.0
            .message()
            .await
            .map_err(|e| SubscriptionFailure::Read(SubscriptionStatus(e)))
    }
}

/// Whether a status stream rejection is fatal to the attempt.
///
/// A subscription is an observation channel: a lost stream is recovered by
/// resubscribing from the applied revision. Protocol and capacity failures
/// terminate this generation even if the first read has not completed.
fn subscription_rejection_is_fatal(status: &tonic::Status) -> bool {
    match status.code() {
        tonic::Code::Unavailable
        | tonic::Code::Cancelled
        | tonic::Code::Unknown
        | tonic::Code::DeadlineExceeded => false,
        tonic::Code::Internal => !is_observed_connection_loss(status),
        _ => true,
    }
}
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CoveredEventValidationError {
    ProcessMismatch,
    QueryMismatch,
    Protocol(&'static str),
}

impl fmt::Display for CoveredEventValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProcessMismatch => {
                formatter.write_str("covered observation addresses another backend process")
            }
            Self::QueryMismatch => {
                formatter.write_str("covered observation addresses another node execution")
            }
            Self::Protocol(detail) => formatter.write_str(detail),
        }
    }
}

fn validate_covered_task_node_execution(
    identity: TaskIdentity,
    node_execution: NodeExecutionRef,
) -> Result<(), CoveredEventValidationError> {
    if identity.query_execution_id() != node_execution.query_execution_id() {
        return Err(CoveredEventValidationError::QueryMismatch);
    }
    if identity.worker_process_id() != node_execution.worker_process_id() {
        return Err(CoveredEventValidationError::ProcessMismatch);
    }
    Ok(())
}

pub fn validate_covered_event_node_execution(
    request: &RevisionStatusSubscription,
    event: &CoveredStatusStreamEvent,
) -> Result<(), CoveredEventValidationError> {
    let node_execution = request.node_execution;
    match &event.fact {
        CoveredStatusStreamFact::Status(status) => {
            validate_covered_task_node_execution(status.identity(), node_execution)?
        }
        CoveredStatusStreamFact::FinalCounters(receipt) => {
            validate_covered_task_node_execution(receipt.identity(), node_execution)?
        }
        CoveredStatusStreamFact::CatchUpComplete(_) | CoveredStatusStreamFact::Bookmark(_) => {}
    }
    match &event.fact {
        CoveredStatusStreamFact::CatchUpComplete(marker)
            if marker.generation != request.generation.get() =>
        {
            return Err(CoveredEventValidationError::Protocol(
                "covered catch-up names another stream generation",
            ));
        }
        CoveredStatusStreamFact::Bookmark(marker)
            if marker.generation != request.generation.get() =>
        {
            return Err(CoveredEventValidationError::Protocol(
                "covered bookmark names another stream generation",
            ));
        }
        _ => {}
    }
    Ok(())
}
