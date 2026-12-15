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
    CachedRpcChannel, ChannelAcquisitionError, Client, InterceptedService, NovaRocksGrpcClient,
    RpcClientAuthInterceptor, RpcMethod, channel,
};
use novarocks_native_adapter::rpc_lane::ReservedRpcCall;
use novarocks_rpc_codec::rpc::RpcBodyKind;
use std::task::{Context, Poll};
use tokio::time::{Instant, timeout_at};
use tonic::body::BoxBody;
use tonic::codegen::{Service, StdError, http};

type AuthenticatedCall<F> = InterceptedService<RpcSubmission<F>, RpcClientAuthInterceptor>;
type ObservationClient = NovaRocksGrpcClient<AuthenticatedCall<fn()>>;

pub(crate) struct RpcSubmission<F> {
    call: ReservedRpcCall,
    acquired: CachedRpcChannel,
    method: RpcMethod,
    deadline: Option<Instant>,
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
                if let Some(deadline) = self.deadline {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(tonic::Status::deadline_exceeded(
                            "RPC expired before submission",
                        )
                        .into());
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
                }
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
            channel(&self.data_runtime, self.channel_key(method)?),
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
            deadline: Some(deadline),
            submitted: Some(on_submit),
        };
        tonic::client::Grpc::new(InterceptedService::new(
            submission,
            RpcClientAuthInterceptor::new(self.data_runtime.native_trust().as_ref().clone()),
        ))
        .max_encoding_message_size(self.method_message_limits(method).0)
        .max_decoding_message_size(self.method_message_limits(method).1)
    }

    fn observation_client(
        &self,
        call: ReservedRpcCall,
        acquired: CachedRpcChannel,
        method: RpcMethod,
        deadline: Option<Instant>,
    ) -> ObservationClient {
        let submission = RpcSubmission {
            call,
            acquired,
            method,
            deadline,
            submitted: Some((|| {}) as fn()),
        };
        NovaRocksGrpcClient::with_interceptor(
            submission,
            RpcClientAuthInterceptor::new(self.data_runtime.native_trust().as_ref().clone()),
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
            RpcMethod::GetFinalTaskInfo | RpcMethod::FetchTaskDynamicFilters
        ) {
            return Err(ChannelAcquisitionError::fatal(
                "method is not an observation short read",
            ));
        }
        let (call, acquired) = self.ready_call(method, deadline).await?;
        Ok(self.observation_client(call, acquired, method, Some(deadline)))
    }

    #[cfg(test)]
    pub(crate) async fn grpc_for_covered_subscription(
        &self,
    ) -> Result<(ObservationClient, CachedRpcChannel), ChannelAcquisitionError> {
        self.subscription_client(None).await
    }

    /// Use the caller's original opening deadline at selection and at
    /// Channel.call. The caller applies the same deadline to the response
    /// headers. No grpc-timeout is sent for this long-lived stream.
    pub(crate) async fn grpc_for_covered_subscription_until(
        &self,
        deadline: Instant,
    ) -> Result<(ObservationClient, CachedRpcChannel), ChannelAcquisitionError> {
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let client = timeout_at(deadline, self.subscription_client(Some(deadline)))
            .await
            .map_err(|_| expired())??;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        Ok(client)
    }

    async fn subscription_client(
        &self,
        deadline: Option<Instant>,
    ) -> Result<(ObservationClient, CachedRpcChannel), ChannelAcquisitionError> {
        let method = RpcMethod::SubscribeTaskStatus;
        let first = channel(&self.data_runtime, self.channel_key(method)?).await?;
        // A sibling can still be dialing when we start waiting on a full
        // socket. Keep existing SDK waiters in place and add newly published
        // slots without losing a wake between the snapshot and the wait.
        use futures::{StreamExt, stream::FuturesUnordered};
        let mut pending = FuturesUnordered::new();
        let mut waiting = Vec::new();
        let slot = first.slot().clone();
        let mut preferred = Some(first);
        let (call, acquired) = loop {
            let changed = self.original_ready_notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let siblings = self.data_runtime.sibling_channels(&slot);
            for acquired in preferred.take().into_iter().chain(siblings) {
                let index = acquired.slot().index;
                if waiting.contains(&index) {
                    continue;
                }
                waiting.push(index);
                pending.push(async move {
                    let result = self.wait_call(&acquired, method).await;
                    (acquired, result)
                });
            }
            tokio::select! {
                biased;
                Some((acquired, result)) = pending.next() => match result {
                    Ok(call) => break (call, acquired),
                    Err(error) if pending.is_empty() => return Err(error),
                    Err(_) => continue,
                },
                _ = &mut changed => {}
            }
        };
        drop(pending);
        Ok((
            self.observation_client(call, acquired.clone(), method, deadline),
            acquired,
        ))
    }
}

#[cfg(test)]
mod tests;
