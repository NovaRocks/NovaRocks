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

use std::{fmt, time::Instant};

use novarocks_cluster_types::WorkerProcessId;
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod};
use tokio::time::{Instant as Clock, timeout_at};
use tonic::{Code, Request, Response, Status};

use super::{
    AuthenticatedWorkerServiceClient, Client, RpcChannelAttempt, WorkerCalls,
    is_observed_connection_loss,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ControlReadError {
    Timeout,
    Rejected(String),
    Transport(String),
}

impl fmt::Display for ControlReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("worker read reached its deadline"),
            Self::Rejected(reason) => write!(f, "worker read rejected: {reason}"),
            Self::Transport(reason) => write!(f, "worker read transport failed: {reason}"),
        }
    }
}

impl std::error::Error for ControlReadError {}

/// `message` receives the response limit of this method, which is returned
/// with the reply.
pub(super) async fn read_control<M, R, F>(
    runtime: &WorkerCalls,
    endpoint: &RuntimeEndpoint,
    process_id: WorkerProcessId,
    method: RpcMethod,
    deadline: Instant,
    message: impl FnOnce(usize) -> M,
    call: impl FnOnce(AuthenticatedWorkerServiceClient, Request<M>) -> F,
) -> Result<(usize, R), ControlReadError>
where
    F: Future<Output = Result<Response<R>, Status>>,
{
    let deadline = Clock::from_std(deadline);
    if Clock::now() >= deadline {
        return Err(ControlReadError::Timeout);
    }
    let result = timeout_at(deadline, async {
        let client = Client::for_endpoint(
            endpoint.rpc_endpoint().clone(),
            RpcEndpointDomain::WorkerControl,
            process_id,
            runtime.clone(),
        );
        let (_, limit) = client.method_message_limits(method);
        let message = message(limit);
        let (grpc, acquired) = client
            .grpc_with_channel_identity_until(method, Some(deadline))
            .await
            .map_err(|error| ControlReadError::Transport(error.to_string()))?;
        let mut attempt = RpcChannelAttempt::new(&client, method, acquired);
        let mut wire = Request::new(message);
        let remaining = deadline.saturating_duration_since(Clock::now());
        if remaining.is_zero() {
            return Err(ControlReadError::Timeout);
        }
        wire.set_timeout(remaining);
        let response = match call(grpc, wire).await {
            Ok(response) => response,
            Err(status)
                if is_observed_connection_loss(&status)
                    || matches!(
                        status.code(),
                        Code::Cancelled | Code::Unknown | Code::Internal
                    ) =>
            {
                return Err(ControlReadError::Transport(status.to_string()));
            }
            Err(status) => {
                // A completed application refusal (including an oversize report)
                // must not retire the shared Control connection used by renewals.
                attempt.rpc_completed();
                return Err(if status.code() == Code::DeadlineExceeded {
                    ControlReadError::Timeout
                } else {
                    ControlReadError::Rejected(status.to_string())
                });
            }
        };
        attempt.rpc_completed();
        Ok((limit, response.into_inner()))
    })
    .await;
    // timeout_at may first poll a newly ready response after the deadline.
    if Clock::now() >= deadline {
        return Err(ControlReadError::Timeout);
    }
    result.map_err(|_| ControlReadError::Timeout)?
}
