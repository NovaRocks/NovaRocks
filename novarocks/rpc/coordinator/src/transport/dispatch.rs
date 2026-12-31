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

//! FE handoff to the selected, authenticated Tonic buffer. Readiness is
//! local only. H2 may still be waiting to open the stream after submission.

use super::{
    CachedRpcChannel, ChannelAcquisitionError, Client, InterceptedService,
    RpcClientAuthInterceptor, RpcMethod, WorkerServiceClient, channel_until,
};
use novarocks_rpc_codec::rpc::RpcBodyKind;
use novarocks_rpc_transport::rpc_lane::ReservedRpcCall;
use std::task::{Context, Poll};
use tokio::time::{Instant, timeout_at};
use tonic::body::BoxBody;
use tonic::codegen::{Service, StdError, http};

type AuthenticatedCall<F> = InterceptedService<RpcSubmission<F>, RpcClientAuthInterceptor>;
type ObservationClient = WorkerServiceClient<AuthenticatedCall<fn()>>;

pub struct RpcSubmission<F> {
    call: ReservedRpcCall,
    acquired: CachedRpcChannel,
    method: RpcMethod,
    deadline: Instant,
    submitted: Option<F>,
}

impl<F: FnOnce()> Service<http::Request<BoxBody>> for RpcSubmission<F> {
    type Response = http::Response<BoxBody>;
    type Error = StdError;
    type Future = <ReservedRpcCall as Service<http::Request<BoxBody>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.call.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<BoxBody>) -> Self::Future {
        let Some(submitted) = self.submitted.take() else {
            return Box::pin(async { Err("Coordinator RPC already submitted".into()) });
        };
        self.call.submit(
            request,
            |request| {
                if request.uri().path() != self.method.contract().path {
                    return Err("Coordinator RPC used a different method from selection".into());
                }
                if self.acquired.is_retired() {
                    return Err("Coordinator RPC generation retired before submission".into());
                }
                // Generate the final relative budget after authentication. Do not
                // turn an opening deadline into a lifetime for an established stream.
                let remaining = self.deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(
                        tonic::Status::deadline_exceeded("RPC expired before submission").into(),
                    );
                }
                if self.method.contract().body == RpcBodyKind::ServerStream {
                    return Ok(());
                }
                let mut timing = tonic::Request::new(());
                timing.set_timeout(remaining);
                let header = timing
                    .metadata()
                    .get("grpc-timeout")
                    .expect("Tonic set the timeout");
                request.headers_mut().insert(
                    "grpc-timeout",
                    http::HeaderValue::from_bytes(header.as_encoded_bytes())?,
                );
                Ok(())
            },
            submitted,
        )
    }
}

fn expired() -> ChannelAcquisitionError {
    ChannelAcquisitionError::retryable_network("RPC expired before channel submission")
}

impl Client {
    async fn wait_call(
        &self,
        acquired: &CachedRpcChannel,
        method: RpcMethod,
    ) -> Result<ReservedRpcCall, ChannelAcquisitionError> {
        let ready = acquired.channel().select_local_call().reserve(method);
        tokio::pin!(ready);
        loop {
            let changed = self.original_ready_notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if acquired.is_retired() {
                return Err(ChannelAcquisitionError::retryable_network(
                    "selected RPC generation retired",
                ));
            }
            tokio::select! {
                biased;
                _ = &mut changed => continue,
                result = &mut ready => return result.map_err(|error| ChannelAcquisitionError::retryable_network(error.to_string())),
            }
        }
    }

    pub(crate) async fn reserve_acquired(
        &self,
        acquired: &CachedRpcChannel,
        method: RpcMethod,
        deadline: Instant,
    ) -> Result<ReservedRpcCall, ChannelAcquisitionError> {
        let call = timeout_at(deadline, self.wait_call(acquired, method))
            .await
            .map_err(|_| expired())??;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        Ok(call)
    }

    pub(crate) async fn ready_call(
        &self,
        method: RpcMethod,
        deadline: Instant,
    ) -> Result<(ReservedRpcCall, CachedRpcChannel), ChannelAcquisitionError> {
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let acquired = timeout_at(
            deadline,
            channel_until(
                &self.data_runtime,
                self.channel_key(method)?,
                Some(deadline),
            ),
        )
        .await
        .map_err(|_| expired())??;
        let call = self.reserve_acquired(&acquired, method, deadline).await?;
        Ok((call, acquired))
    }

    pub(crate) fn grpc_for_submission<F: FnOnce() + Send>(
        &self,
        call: ReservedRpcCall,
        acquired: &CachedRpcChannel,
        method: RpcMethod,
        deadline: Instant,
        on_submit: F,
    ) -> tonic::client::Grpc<AuthenticatedCall<F>> {
        let submission = RpcSubmission {
            call,
            acquired: acquired.clone(),
            method,
            deadline,
            submitted: Some(on_submit),
        };
        tonic::client::Grpc::new(InterceptedService::new(
            submission,
            RpcClientAuthInterceptor::new(self.data_runtime.rpc_trust().as_ref().clone()),
        ))
        .max_encoding_message_size(self.method_message_limits(method).0)
        .max_decoding_message_size(self.method_message_limits(method).1)
    }

    fn observation_client(
        &self,
        call: ReservedRpcCall,
        acquired: CachedRpcChannel,
        method: RpcMethod,
        deadline: Instant,
    ) -> ObservationClient {
        let submission = RpcSubmission {
            call,
            acquired,
            method,
            deadline,
            submitted: Some((|| {}) as fn()),
        };
        WorkerServiceClient::with_interceptor(
            submission,
            RpcClientAuthInterceptor::new(self.data_runtime.rpc_trust().as_ref().clone()),
        )
        .max_encoding_message_size(self.method_message_limits(method).0)
        .max_decoding_message_size(self.method_message_limits(method).1)
    }

    pub(crate) async fn grpc_for_short_read(
        &self,
        method: RpcMethod,
        deadline: Instant,
    ) -> Result<ObservationClient, ChannelAcquisitionError> {
        if !matches!(
            method,
            RpcMethod::GetFinalTaskInfo
                | RpcMethod::GetTaskInfo
                | RpcMethod::FetchTaskDynamicFilters
                | RpcMethod::GetFinalNodeExecutionInfo
        ) {
            return Err(ChannelAcquisitionError::fatal(
                "method is not an observation short read",
            ));
        }
        let (call, acquired) = self.ready_call(method, deadline).await?;
        Ok(self.observation_client(call, acquired, method, deadline))
    }

    #[cfg(any(test, novarocks_dev_controls))]
    pub async fn covered_subscription_for_test(
        &self,
    ) -> Result<(ObservationClient, CachedRpcChannel), ChannelAcquisitionError> {
        let deadline = Instant::now() + std::time::Duration::from_secs(10);
        self.grpc_for_covered_subscription_until(deadline).await
    }

    /// Open on the next connection of the fixed pool. The deadline covers
    /// selection and the handoff to the channel. The caller applies the same
    /// deadline to the response headers. No grpc-timeout is sent, because the
    /// established stream outlives its opening.
    pub(crate) async fn grpc_for_covered_subscription_until(
        &self,
        deadline: Instant,
    ) -> Result<(ObservationClient, CachedRpcChannel), ChannelAcquisitionError> {
        let method = RpcMethod::SubscribeTaskStatus;
        let (call, acquired) = self.ready_call(method, deadline).await?;
        let client = self.observation_client(call, acquired.clone(), method, deadline);
        Ok((client, acquired))
    }
}

#[cfg(novarocks_dev_controls)]
impl Client {
    pub async fn ready_call_for_test(
        &self,
        method: RpcMethod,
        deadline: Instant,
    ) -> Result<(ReservedRpcCall, CachedRpcChannel), ChannelAcquisitionError> {
        self.ready_call(method, deadline).await
    }
    pub async fn reserve_acquired_for_test(
        &self,
        acquired: &CachedRpcChannel,
        method: RpcMethod,
        deadline: Instant,
    ) -> Result<ReservedRpcCall, ChannelAcquisitionError> {
        self.reserve_acquired(acquired, method, deadline).await
    }
}

#[cfg(test)]
mod tests;
