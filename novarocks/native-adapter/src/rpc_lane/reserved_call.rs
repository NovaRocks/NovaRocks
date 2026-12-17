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

//! One-shot reservations of an original channel, with separate waiting and
//! nonholding modes.
//!
//! For try_reserve, `Pending` retains no waiter or partial reservation. The original bounded
//! service must reobserve its same request; it must not infer a durable wake
//! registration from this one poll. Reservation does not submit a request.

use super::*;

/// One selected original connection. This is neither a Work grant nor a new
/// capacity author. The FE keeps its original cache slot and generation next
/// to this value, and rechecks that identity before a local offer is accepted.
///
/// This view deliberately has no Clone implementation. Its internal Channel
/// clone selects the original gate/Buffer once; attempts never choose a peer.
pub struct SelectedRpcCall {
    channel: RpcLaneChannel,
}

impl fmt::Debug for SelectedRpcCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SelectedRpcCall")
            .field("lane", &self.channel.lane())
            .finish_non_exhaustive()
    }
}

impl SelectedRpcCall {
    /// Attempt the same original stream and Tonic queue positions exactly
    /// once, without submission or an await. Call outside every ledger/cache/
    /// owner lock: Tonic readiness and temporary-holder Drop are foreign code.
    pub fn try_reserve(&self, cx: &mut Context<'_>) -> Poll<Result<ReservedRpcCall, StdError>> {
        self.channel.try_reserve_local(cx)
    }

    /// Keep this SAME Tonic clone/waiter through Pending and keep its actual
    /// Buffer qualification through Ready. This returns no sending authority,
    /// acquires no stream/Class/dial position and polls no RPC. Paid callers
    /// may only carry it between attempts of the same original WC ticket.
    /// Cancellation must destroy this source before reporting DefinitelyUnsent.
    pub fn poll_sdk_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), StdError>> {
        if let Some(admission) = &self.channel.outgoing_admission {
            loop {
                let changed = self
                    .channel
                    .outgoing_changed
                    .get_or_insert_with(|| Box::pin(admission.coordinator_outgoing_notified()));
                if changed.as_mut().poll(cx).is_pending() {
                    break;
                }
                drop(self.channel.outgoing_changed.take());
                // A completed notifier is never polled again. Re-arm before
                // the closed/source check; actual events justify each pass.
            }
            if admission.coordinator_outgoing_is_closed() {
                return Poll::Ready(Err("coordinator outgoing RPC transport closed".into()));
            }
        }
        Service::poll_ready(&mut self.channel.channel, cx).map_err(Into::into)
    }
    /// Transfer the SAME SDK-ready clone into a local physical quote, never
    /// Drop/reacquire its Buffer qualification. A stream refusal retains only
    /// that selected SDK state; it holds no stream, Class, dial or Joint grant.
    /// Register stream_ready_notified BEFORE retrying this author.
    pub fn try_reserve_qualified_in(
        source: &mut Option<Self>,
        target: &mut Option<ReservedRpcCall>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), StdError>> {
        if target.is_some() {
            return Poll::Ready(Err("RPC qualified call receiver is occupied".into()));
        }
        let Some(selected) = source.as_mut() else {
            return Poll::Ready(Err("RPC SDK source is absent".into()));
        };
        match selected.poll_sdk_ready(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
            Poll::Ready(Ok(())) => {}
        }
        let permit = match Arc::clone(&selected.channel.gate.semaphore).try_acquire_owned() {
            Ok(permit) => permit,
            Err(tokio::sync::TryAcquireError::NoPermits) => return Poll::Pending,
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Poll::Ready(Err("RPC lane stream gate closed".into()));
            }
        };
        if selected
            .channel
            .outgoing_admission
            .as_ref()
            .is_some_and(RpcTransportAdmission::coordinator_outgoing_is_closed)
        {
            drop(permit);
            return Poll::Ready(Err("coordinator outgoing RPC transport closed".into()));
        }
        selected.channel.reserved = Some(permit);
        let selected = source.take().expect("same original SDK-qualified source");
        *target = Some(ReservedRpcCall {
            channel: Some(selected.channel),
        });
        Poll::Ready(Ok(()))
    }
    /// Retain one SDK instance through every wait. The subscription gate
    /// is used for routing to an available long-lived socket and follows
    /// the open body. Isolated short reads and control rely on peer SETTINGS.
    pub async fn reserve(mut self, method: RpcMethod) -> Result<ReservedRpcCall, StdError> {
        if !matches!(method.contract().traffic, RpcTrafficClass::Coordinator(lane) if RpcLane::coordinator(lane) == self.lane())
        {
            return Err("RPC method does not match Coordinator channel".into());
        }
        if uses_peer_stream_limit(method) {
            std::future::poll_fn(|cx| self.poll_sdk_ready(cx)).await?;
        } else {
            std::future::poll_fn(|cx| Service::poll_ready(&mut self.channel, cx)).await?;
        }
        Ok(ReservedRpcCall {
            channel: Some(self.channel),
        })
    }

    pub fn lane(&self) -> RpcLane {
        self.channel.lane()
    }
}

impl RpcLaneChannel {
    /// Claim the observed stream without waiting behind a long subscription.
    /// Losing this race sends the caller back to its pool. The selected clone
    /// still needs normal SDK readiness and an outgoing admission check.
    pub fn try_select_subscription(&self) -> Result<Option<SelectedRpcCall>, StdError> {
        if self.lane() != RpcLane::Observation {
            return Err("subscription requires an observation channel".into());
        }
        let permit = match Arc::clone(&self.gate.semaphore).try_acquire_owned() {
            Ok(permit) => permit,
            Err(tokio::sync::TryAcquireError::NoPermits) => return Ok(None),
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Err("RPC lane stream gate closed".into());
            }
        };
        let mut selected = self.select_local_call();
        selected.channel.reserved = Some(permit);
        Ok(Some(selected))
    }

    /// Freeze this original connection as the source for local attempts.
    /// The caller must keep/recheck the cache's original generation itself.
    pub fn select_local_call(&self) -> SelectedRpcCall {
        SelectedRpcCall {
            channel: self.clone(),
        }
    }

    /// Take this connection's original stream position and original Tonic
    /// Buffer position, or return with neither held by this attempt.
    ///
    /// `Pending` is a nonholding refusal, not an installed waiter. A bounded
    /// recheck of the same original request supplies progress if no other
    /// original source wakes it. Neither this method nor its return is Joint
    /// admission. Never call it under the workload State or a receiver lock.
    pub fn try_reserve_local(
        &self,
        cx: &mut Context<'_>,
    ) -> Poll<Result<ReservedRpcCall, StdError>> {
        if self
            .outgoing_admission
            .as_ref()
            .is_some_and(RpcTransportAdmission::coordinator_outgoing_is_closed)
        {
            return Poll::Ready(Err("coordinator outgoing RPC transport closed".into()));
        }
        // Only this attempt owns any partial qualification. Dropping it also
        // drops a Buffer PollSemaphore's assigned-but-not-yet-returned permit.
        let mut attempt = self.clone();
        let permit = match Arc::clone(&attempt.gate.semaphore).try_acquire_owned() {
            Ok(permit) => permit,
            Err(tokio::sync::TryAcquireError::NoPermits) => return Poll::Pending,
            Err(tokio::sync::TryAcquireError::Closed) => {
                return Poll::Ready(Err("RPC lane stream gate closed".into()));
            }
        };
        attempt.reserved = Some(permit);
        match Service::poll_ready(&mut attempt.channel, cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Err(error)) => Poll::Ready(Err(error.into())),
            Poll::Ready(Ok(())) => {
                // Close can race readiness. The eventual call repeats the
                // original closed/register transaction too; no stale success
                // may bypass role close.
                if attempt
                    .outgoing_admission
                    .as_ref()
                    .is_some_and(RpcTransportAdmission::coordinator_outgoing_is_closed)
                {
                    return Poll::Ready(Err("coordinator outgoing RPC transport closed".into()));
                }
                Poll::Ready(Ok(ReservedRpcCall {
                    channel: Some(attempt),
                }))
            }
        }
    }
}

/// The exact Buffer-ready Channel and any required local stream holder. MOVE this value into generated
/// Grpc/InterceptedService; cloning a Channel would lose its Buffer permit.
/// One call transfers the stream holder to the existing response future/body.
/// This carrier is not Clone and has no channel/permit extraction API.
pub struct ReservedRpcCall {
    channel: Option<RpcLaneChannel>,
}

impl fmt::Debug for ReservedRpcCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReservedRpcCall")
            .field("unconsumed", &self.channel.is_some())
            .finish_non_exhaustive()
    }
}

impl ReservedRpcCall {
    /// Tie pool reclamation to the actual subscription position. An unused
    /// reservation drops the guard after returning its raw stream permit.
    pub fn retain_until_stream_exit(&mut self, guard: impl Send + Sync + 'static) {
        let channel = self.channel.as_mut().expect("original reserved call");
        assert!(channel.reserved.is_some() && channel.subscription_exit.is_none());
        channel.subscription_exit = Some(Box::new(guard));
    }

    /// Consume the original ready instance. The caller checks its generation
    /// and budget immediately before submission and observes the actual call.
    pub fn submit(
        &mut self,
        request: hyper::http::Request<BoxBody>,
        check: impl FnOnce(&mut hyper::http::Request<BoxBody>) -> Result<(), StdError>,
        submitted: impl FnOnce(),
    ) -> <Self as Service<hyper::http::Request<BoxBody>>>::Future {
        let Some(mut channel) = self.channel.take() else {
            return Box::pin(async { Err("RPC reserved call was already consumed".into()) });
        };
        let reserved = channel.reserved.take();
        if reserved.is_none()
            && !RpcMethod::from_path(request.uri().path()).is_some_and(|method| {
                uses_peer_stream_limit(method)
                    && RpcLane::of(method.contract().traffic) == Some(channel.lane())
            })
        {
            return Box::pin(async { Err("RPC method requires a local stream position".into()) });
        }
        channel.submit(request, reserved, check, submitted)
    }
}

impl Service<hyper::http::Request<BoxBody>> for ReservedRpcCall {
    type Response = hyper::http::Response<BoxBody>;
    type Error = StdError;
    type Future = <RpcLaneChannel as Service<hyper::http::Request<BoxBody>>>::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        let Some(channel) = self.channel.as_mut() else {
            return Poll::Ready(Err("RPC reserved call was already consumed".into()));
        };
        if channel
            .outgoing_admission
            .as_ref()
            .is_some_and(RpcTransportAdmission::coordinator_outgoing_is_closed)
        {
            return Poll::Ready(Err("coordinator outgoing RPC transport closed".into()));
        }
        // The same Buffer already has its permit. Tonic/Tower checks worker
        // liveness before returning that same qualification; no new pool is
        // acquired here. A closed worker returns its original error.
        Service::poll_ready(&mut channel.channel, cx).map_err(Into::into)
    }

    fn call(&mut self, request: hyper::http::Request<BoxBody>) -> Self::Future {
        self.submit(request, |_| Ok(()), || {})
    }
}

#[cfg(test)]
mod tests;
