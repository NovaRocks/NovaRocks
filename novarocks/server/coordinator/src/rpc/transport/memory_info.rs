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

//! One authenticated read with a single deadline from queueing through trailers.

use std::{fmt, num::NonZeroUsize, time::Instant};

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_rpc_codec::{
    memory_info::{MemoryInfo, MemoryInfoRequest},
    rpc::{RpcEndpointDomain, RpcMethod},
};
use tokio::time::{Instant as Clock, timeout_at};
use tonic::{Code, Request};

use super::{Client, CoordinatorDataRuntime, RpcChannelAttempt, is_observed_connection_loss};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum MemoryInfoError {
    Timeout,
    Rejected(String),
    Transport(String),
    Invalid(String),
}

impl fmt::Display for MemoryInfoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("worker memory request reached its original deadline"),
            Self::Rejected(reason) => write!(f, "worker memory request rejected: {reason}"),
            Self::Transport(reason) => write!(f, "worker memory transport failed: {reason}"),
            Self::Invalid(reason) => write!(f, "invalid worker memory report: {reason}"),
        }
    }
}

impl std::error::Error for MemoryInfoError {}

pub(crate) async fn get_memory_info(
    runtime: &CoordinatorDataRuntime,
    endpoint: &RuntimeEndpoint,
    process_id: WorkerProcessId,
    deadline: Instant,
) -> Result<MemoryInfo, MemoryInfoError> {
    let deadline = Clock::from_std(deadline);
    if Clock::now() >= deadline {
        return Err(MemoryInfoError::Timeout);
    }
    let result = timeout_at(deadline, async {
        let method = RpcMethod::GetMemoryInfo;
        let client = Client::for_endpoint(
            endpoint.rpc_endpoint().clone(),
            RpcEndpointDomain::WorkerControl,
            process_id,
            runtime.clone(),
        );
        let (_, limit) = client.method_message_limits(method);
        let request = MemoryInfoRequest::new(
            process_id,
            NonZeroUsize::new(limit).expect("validated control response limit is nonzero"),
        );
        let (mut grpc, acquired) = client
            .grpc_with_channel_identity(method)
            .await
            .map_err(|error| MemoryInfoError::Transport(error.to_string()))?;
        let mut attempt = RpcChannelAttempt::new(&client, method, acquired);
        let mut wire = Request::new(request.to_proto());
        let remaining = deadline.saturating_duration_since(Clock::now());
        if remaining.is_zero() {
            return Err(MemoryInfoError::Timeout);
        }
        wire.set_timeout(remaining);
        let response = match grpc.get_memory_info(wire).await {
            Ok(response) => response,
            Err(status)
                if is_observed_connection_loss(&status)
                    || matches!(
                        status.code(),
                        Code::Cancelled | Code::Unknown | Code::Internal
                    ) =>
            {
                return Err(MemoryInfoError::Transport(status.to_string()));
            }
            Err(status) => {
                // A completed application refusal (including an oversize report)
                // must not retire the shared Control connection used by renewals.
                attempt.rpc_completed();
                return Err(if status.code() == Code::DeadlineExceeded {
                    MemoryInfoError::Timeout
                } else {
                    MemoryInfoError::Rejected(status.to_string())
                });
            }
        };
        attempt.rpc_completed();
        request
            .decode(response.into_inner())
            .map_err(|error| MemoryInfoError::Invalid(error.to_string()))
    })
    .await;
    // timeout_at may first poll a newly ready response after the deadline.
    if Clock::now() >= deadline {
        return Err(MemoryInfoError::Timeout);
    }
    result.map_err(|_| MemoryInfoError::Timeout)?
}

#[cfg(test)]
mod tests;
