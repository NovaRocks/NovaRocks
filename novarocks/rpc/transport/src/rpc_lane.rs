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

//! RPC lanes and the stream positions they hold.
//!
//! Each request has an exit holder through response end, error/reset or
//! body drop. Subscription routing, paid work
//! and BE-to-BE RPC also use local stream positions. Isolated FE unary
//! requests use peer SETTINGS for HTTP/2 concurrency.
//!
//! Client stream gates are per physical channel. Incoming streams are
//! limited by HTTP/2 on the connection that serves them.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use hyper::body::Frame;
/// Connection settings used by both ends of the installed RPC stack.
pub const STREAMS_PER_CONNECTION: usize = 128;
pub const TONIC_PENDING_PER_CONNECTION: usize = 8;
pub const CONNECT_DEADLINE_MS: u64 = 2000;
pub const HANDSHAKE_DEADLINE_MS: u64 = 2000;
pub const H2_STREAM_WINDOW: u32 = 262144;
pub const H2_CONNECTION_WINDOW: u32 = 1048576;
pub const H2_HEADER_BYTES: u32 = 16384;
use novarocks_rpc_codec::rpc::{CoordinatorRpcLane, RpcMethod, RpcTrafficClass};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio_util::sync::PollSemaphore;
use tonic::body::BoxBody;
use tonic::codegen::{Body as HttpBody, Service, StdError};
use tonic::transport::Channel;

use crate::rpc_transport_admission::{
    CoordinatorOutgoingCallExit, RpcTransportAdmission, TransportClass, TransportRole,
};

/// One physical RPC transport owner from the frozen method manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum RpcLane {
    ResultData,
    Submission,
    Observation,
    LifecycleControl,
    Exchange,
    RuntimeFilter,
}

impl RpcLane {
    pub const COUNT: usize = 6;
    pub const ALL: [Self; Self::COUNT] = [
        Self::ResultData,
        Self::Submission,
        Self::Observation,
        Self::LifecycleControl,
        Self::Exchange,
        Self::RuntimeFilter,
    ];

    /// The lane of a manifest traffic class.
    pub const fn of(traffic: RpcTrafficClass) -> Self {
        match traffic {
            RpcTrafficClass::Coordinator(lane) => Self::coordinator(lane),
            RpcTrafficClass::Exchange => Self::Exchange,
            RpcTrafficClass::RuntimeFilter => Self::RuntimeFilter,
        }
    }

    pub const fn coordinator(lane: CoordinatorRpcLane) -> Self {
        match lane {
            CoordinatorRpcLane::ResultData => Self::ResultData,
            CoordinatorRpcLane::Submission => Self::Submission,
            CoordinatorRpcLane::Observation => Self::Observation,
            CoordinatorRpcLane::LifecycleControl => Self::LifecycleControl,
        }
    }

    pub const fn index(self) -> usize {
        match self {
            Self::ResultData => 0,
            Self::Submission => 1,
            Self::Observation => 2,
            Self::LifecycleControl => 3,
            Self::Exchange => 4,
            Self::RuntimeFilter => 5,
        }
    }

    /// Stable metric label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::ResultData => "result_data",
            Self::Submission => "submission",
            Self::Observation => "observation",
            Self::LifecycleControl => "lifecycle_control",
            Self::Exchange => "exchange",
            Self::RuntimeFilter => "runtime_filter",
        }
    }

    /// The connection admission class whose positions this lane's
    /// connections take. Only lifecycle control uses the Control class.
    pub const fn class(self) -> TransportClass {
        match self {
            Self::LifecycleControl => TransportClass::Control,
            _ => TransportClass::Data,
        }
    }
}

/// Separate physical pools carry these unary methods. The peer's
/// SETTINGS bound their open streams. The Worker still uses its ordinary
/// or control request gate and response custody for each method.
pub(crate) fn uses_peer_stream_limit(method: RpcMethod) -> bool {
    matches!(
        method,
        RpcMethod::ApplyTaskControlOperations
            | RpcMethod::GetFinalTaskInfo
            | RpcMethod::GetFinalNodeExecutionInfo
            | RpcMethod::FetchTaskDynamicFilters
    )
}

/// Which side of a stream a position belongs to.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum StreamDirection {
    /// A stream this process serves.
    Incoming,
    /// A stream this process opened as a client.
    Outgoing,
}

impl StreamDirection {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Incoming => "incoming",
            Self::Outgoing => "outgoing",
        }
    }
}

/// Which admission position a count describes.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PositionKind {
    /// A live connection: from admission until its IO wrapper is dropped.
    Connection,
    /// A connection still bootstrapping (TLS, H2 preface, first request).
    Handshake,
}

impl PositionKind {
    pub const fn label(self) -> &'static str {
        match self {
            Self::Connection => "connection",
            Self::Handshake => "handshake",
        }
    }
}

/// Role-owned publication of admission transitions. Every method is a
/// notification after the transition has happened; admission never reads
/// back from it, so metrics cannot change an admission decision.
pub trait RpcTransportObserver: Send + Sync + 'static {
    /// Actual connections and handshakes, through their original public exits.
    fn positions(&self, _class: TransportClass, _kind: PositionKind, _used: usize) {}
    /// A connection bound to a lane was established (+1) or exited (-1).
    fn lane_connections(&self, _lane: RpcLane, _delta: i64) {}
    /// A stream position was taken (+1) or returned (-1).
    fn lane_streams(&self, _lane: RpcLane, _direction: StreamDirection, _delta: i64) {}
    /// The fixed number of stream positions of one gate.
    fn lane_stream_limit(&self, _lane: RpcLane, _direction: StreamDirection, _limit: usize) {}
}

pub(crate) type SharedObserver = Option<Arc<dyn RpcTransportObserver>>;

/// A fixed number of stream positions for one lane and direction.
#[derive(Clone)]
pub struct RpcLaneStreamGate {
    semaphore: Arc<Semaphore>,
    ready: Arc<tokio::sync::Notify>,
    lane: RpcLane,
    direction: StreamDirection,
    limit: usize,
    observer: SharedObserver,
}

impl fmt::Debug for RpcLaneStreamGate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcLaneStreamGate")
            .field("lane", &self.lane)
            .field("direction", &self.direction)
            .field("limit", &self.limit)
            .field("available", &self.available())
            .finish()
    }
}

impl RpcLaneStreamGate {
    pub(crate) fn with_lane_limit(
        lane: RpcLane,
        direction: StreamDirection,
        limit: usize,
        lane_limit: usize,
        observer: SharedObserver,
    ) -> Self {
        if let Some(observer) = &observer {
            observer.lane_stream_limit(lane, direction, lane_limit);
        }
        Self {
            semaphore: Arc::new(Semaphore::new(limit)),
            ready: Arc::new(tokio::sync::Notify::new()),
            lane,
            direction,
            limit,
            observer,
        }
    }

    pub fn lane(&self) -> RpcLane {
        self.lane
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn available(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Take a position now or refuse; a refusal holds nothing.
    pub fn try_acquire(&self) -> Option<RpcLaneStreamPermit> {
        Arc::clone(&self.semaphore)
            .try_acquire_owned()
            .ok()
            .map(|permit| self.permit(permit))
    }

    fn permit(&self, permit: OwnedSemaphorePermit) -> RpcLaneStreamPermit {
        self.permit_with_exit(Some(permit), None)
    }

    fn permit_with_exit(
        &self,
        permit: Option<OwnedSemaphorePermit>,
        outgoing_exit: Option<CoordinatorOutgoingCallExit>,
    ) -> RpcLaneStreamPermit {
        // The metric counts local positions. SDK-queued requests are
        // public-exit holders, not evidence of an open HTTP/2 stream.
        let observer = self.observer.clone().filter(|_| permit.is_some());
        if let Some(observer) = &observer {
            observer.lane_streams(self.lane, self.direction, 1);
        }
        RpcLaneStreamPermit {
            permit,
            lane: self.lane,
            direction: self.direction,
            observer,
            cache_use: None,
            _outgoing_exit: outgoing_exit,
            subscription_exit: None,
            ready: Some(Arc::clone(&self.ready)),
        }
    }
}

/// One request or response holder, including a local position when required.
pub struct RpcLaneStreamPermit {
    permit: Option<OwnedSemaphorePermit>,
    ready: Option<Arc<tokio::sync::Notify>>,
    lane: RpcLane,
    direction: StreamDirection,
    observer: SharedObserver,
    cache_use: Option<Arc<crate::rpc_channel_cache::ChannelUse>>,
    // A body/future and its original permit exit before this observation.
    _outgoing_exit: Option<CoordinatorOutgoingCallExit>,
    subscription_exit: Option<Box<dyn Send + Sync>>,
}

impl RpcLaneStreamPermit {
    pub(crate) fn incoming(lane: RpcLane, observer: SharedObserver) -> Self {
        let direction = StreamDirection::Incoming;
        if let Some(metrics) = &observer {
            metrics.lane_streams(lane, direction, 1);
        }
        Self {
            permit: None,
            ready: None,
            lane,
            direction,
            observer,
            cache_use: None,
            _outgoing_exit: None,
            subscription_exit: None,
        }
    }
}

impl fmt::Debug for RpcLaneStreamPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcLaneStreamPermit")
            .field("lane", &self.lane)
            .field("direction", &self.direction)
            .finish()
    }
}

impl Drop for RpcLaneStreamPermit {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            drop(permit);
            self.ready.as_ref().expect("local gate").notify_waiters();
        }
        if let Some(observer) = &self.observer {
            observer.lane_streams(self.lane, self.direction, -1);
        }
    }
}

enum StreamCustody {
    Direct { _permit: RpcLaneStreamPermit },
    Shared(Arc<RpcLaneStreamPermit>),
}

/// A response body that holds its stream position until its public exit:
/// the end of stream, an error (including a reset), or this wrapper's drop.
pub struct RpcLaneStreamBody {
    inner: Option<BoxBody>,
    permit: Option<StreamCustody>,
}

impl RpcLaneStreamBody {
    pub fn new(inner: BoxBody, permit: Option<RpcLaneStreamPermit>) -> Self {
        Self {
            inner: Some(inner),
            permit: permit.map(|permit| StreamCustody::Direct { _permit: permit }),
        }
    }
    fn boxed_with_custody(inner: BoxBody, permit: Option<StreamCustody>) -> BoxBody {
        tonic::body::boxed(Self {
            inner: Some(inner),
            permit,
        })
    }

    /// Box the wrapper as the Tonic body type, so the transport's response
    /// type does not change.
    pub fn boxed(inner: BoxBody, permit: Option<RpcLaneStreamPermit>) -> BoxBody {
        match permit {
            Some(permit) => tonic::body::boxed(Self::new(inner, Some(permit))),
            None => inner,
        }
    }

    pub fn boxed_with_retained_backing(
        inner: BoxBody,
        permit: Option<RpcLaneStreamPermit>,
    ) -> BoxBody {
        match permit {
            Some(permit) => {
                Self::boxed_with_custody(inner, Some(StreamCustody::Shared(Arc::new(permit))))
            }
            None => inner,
        }
    }
}

struct RetainedFrame {
    bytes: Bytes,
    _permit: Arc<RpcLaneStreamPermit>,
}

impl AsRef<[u8]> for RetainedFrame {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

impl HttpBody for RpcLaneStreamBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let polled = Pin::new(self.inner.as_mut().expect("original response body")).poll_frame(cx);
        if matches!(polled, Poll::Ready(None | Some(Err(_)))) {
            // An ended body holds no live stream. Outstanding DATA aliases
            // and the other half of the call still own their own references.
            drop(self.permit.take());
        }
        if let Some(StreamCustody::Shared(permit)) = &self.permit {
            return polled.map(|item| {
                item.map(|frame| {
                    frame.map(|frame| {
                        frame.map_data(|bytes| {
                            Bytes::from_owner(RetainedFrame {
                                bytes,
                                _permit: Arc::clone(permit),
                            })
                        })
                    })
                })
            });
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.inner.as_ref().is_none_or(HttpBody::is_end_stream)
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner
            .as_ref()
            .map_or_else(Default::default, HttpBody::size_hint)
    }
}
impl Drop for RpcLaneStreamBody {
    fn drop(&mut self) {
        let inner = self.inner.take();
        if let Err(cause) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(inner))) {
            std::panic::resume_unwind(Box::new(RpcStreamDropFailure {
                _cause: cause,
                _custody: self.permit.take(),
            }));
        }
        drop(self.permit.take());
    }
}
struct RpcStreamDropFailure {
    _cause: Box<dyn std::any::Any + Send>,
    _custody: Option<StreamCustody>,
}

// This is the LAST field of RpcLaneChannel. Rust destroys struct fields in
// declaration order: the real SDK clone/waiter, PollSemaphore assigned holder
// and raw reserved stream all exit before this notification. It has no grant,
// counter, or alternate limit. Empty-clone drops may emit a spurious hint;
// receivers must arm after their own partial Drop and recheck the real gate.
// No RpcLaneChannel Drop implementation may notify before these fields.
struct ChannelReleaseNotification(Arc<tokio::sync::Notify>);
impl Drop for ChannelReleaseNotification {
    fn drop(&mut self) {
        self.0.notify_waiters();
    }
}

/// One admitted Tonic connection. The ordinary Service path reserves a
/// local stream position before Tonic's queue and retains it to response
/// exit. Selected FE calls can instead use the peer's stream limit.
pub struct RpcLaneChannel {
    channel: Channel,
    gate: RpcLaneStreamGate,
    exchange_control: Option<RpcLaneStreamGate>,
    poll: PollSemaphore,
    reserved: Option<OwnedSemaphorePermit>,
    outgoing_admission: Option<RpcTransportAdmission>,
    outgoing_changed: Option<Pin<Box<tokio::sync::futures::OwnedNotified>>>,
    pub(crate) cache_use: Option<Arc<crate::rpc_channel_cache::ChannelUse>>,
    // Only the reserved call owns this guard. On submission the stream permit
    // keeps it until every DATA alias and the response have exited.
    subscription_exit: Option<Box<dyn Send + Sync>>,
    // Keep last; see ChannelReleaseNotification.
    _release_notification: ChannelReleaseNotification,
}

impl fmt::Debug for RpcLaneChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcLaneChannel")
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}

impl Clone for RpcLaneChannel {
    fn clone(&self) -> Self {
        Self {
            channel: self.channel.clone(),
            gate: self.gate.clone(),
            exchange_control: self.exchange_control.clone(),
            poll: PollSemaphore::new(Arc::clone(&self.gate.semaphore)),
            reserved: None,
            outgoing_admission: self.outgoing_admission.clone(),
            outgoing_changed: None,
            cache_use: self.cache_use.clone(),
            subscription_exit: None,
            _release_notification: ChannelReleaseNotification(Arc::clone(&self.gate.ready)),
        }
    }
}

impl RpcLaneChannel {
    /// Bind `channel` to its lane with the frozen per-connection stream
    /// count. Outgoing transitions publish through `admission`'s observer.
    pub fn new(channel: Channel, lane: RpcLane, admission: Option<&RpcTransportAdmission>) -> Self {
        Self::bind_streams(channel, lane, admission, client_streams_per_connection())
    }

    /// Exercises the production gate on the authenticated subscription lane.
    /// Keep a second stream for a sibling on the same connection.
    #[cfg(novarocks_dev_controls)]
    pub fn for_subscription_probe(channel: Channel, admission: &RpcTransportAdmission) -> Self {
        Self::bind_streams(
            channel,
            RpcLane::Observation,
            Some(admission),
            Self::probe_streams(),
        )
    }

    #[cfg(novarocks_dev_controls)]
    pub fn probe_streams() -> usize {
        2.min(client_streams_per_connection())
    }

    fn bind_streams(
        channel: Channel,
        lane: RpcLane,
        admission: Option<&RpcTransportAdmission>,
        streams: usize,
    ) -> Self {
        let observer = admission.and_then(RpcTransportAdmission::observer);
        let control = if lane == RpcLane::Exchange {
            exchange_control_streams_per_connection()
        } else {
            0
        };
        let gate = RpcLaneStreamGate::with_lane_limit(
            lane,
            StreamDirection::Outgoing,
            streams - control,
            streams,
            observer.clone(),
        );
        let mut channel = Self::with_gate(channel, gate);
        if control != 0 {
            channel.exchange_control = Some(RpcLaneStreamGate::with_lane_limit(
                lane,
                StreamDirection::Outgoing,
                control,
                streams,
                observer,
            ));
        }
        channel.outgoing_admission = admission
            .filter(|admission| admission.role() == TransportRole::Coordinator && lane.index() < 4)
            .cloned();
        channel
    }

    #[cfg(test)]
    pub(crate) fn with_streams(
        channel: Channel,
        lane: RpcLane,
        streams: usize,
        observer: SharedObserver,
    ) -> Self {
        let gate = RpcLaneStreamGate::with_lane_limit(
            lane,
            StreamDirection::Outgoing,
            streams,
            streams,
            observer,
        );
        Self::with_gate(channel, gate)
    }

    fn with_gate(channel: Channel, gate: RpcLaneStreamGate) -> Self {
        let release_notification = ChannelReleaseNotification(Arc::clone(&gate.ready));
        Self {
            channel,
            poll: PollSemaphore::new(Arc::clone(&gate.semaphore)),
            gate,
            exchange_control: None,
            reserved: None,
            outgoing_admission: None,
            outgoing_changed: None,
            cache_use: None,
            subscription_exit: None,
            _release_notification: release_notification,
        }
    }

    pub fn for_method(mut self, method: RpcMethod) -> Self {
        if method.is_exchange_control() {
            assert!(
                self.reserved.is_none(),
                "select the RPC class before readiness"
            );
            self.gate = self
                .exchange_control
                .take()
                .expect("the Exchange connection has control positions");
            self.poll = PollSemaphore::new(Arc::clone(&self.gate.semaphore));
            self._release_notification = ChannelReleaseNotification(Arc::clone(&self.gate.ready));
        }
        self
    }

    pub fn lane(&self) -> RpcLane {
        self.gate.lane
    }

    pub fn stream_limit(&self) -> usize {
        self.gate.limit
    }

    pub fn available_streams(&self) -> usize {
        self.gate.available()
    }
    /// Observation of original stream/SDK holder teardown, including cancelled
    /// partial qualifications. It may be a spurious hint. An acquire
    /// observer would compete with the actual nonholding admission and can
    /// livelock by assigning positions only to other observers. No position is
    /// issued or held by this notification future.
    pub fn stream_ready_notified(&self) -> tokio::sync::futures::OwnedNotified {
        Arc::clone(&self.gate.ready).notified_owned()
    }
}

impl Service<hyper::http::Request<BoxBody>> for RpcLaneChannel {
    type Response = hyper::http::Response<BoxBody>;
    type Error = StdError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if let Some(admission) = &self.outgoing_admission {
            // Register before checking closed. The same Notify wakes a waiter
            // already blocked on this clone's original stream reservation.
            let changed = self
                .outgoing_changed
                .get_or_insert_with(|| Box::pin(admission.coordinator_outgoing_notified()));
            if changed.as_mut().poll(cx).is_ready() {
                *changed = Box::pin(admission.coordinator_outgoing_notified());
                let _ = changed.as_mut().poll(cx);
            }
            if admission.coordinator_outgoing_is_closed() {
                drop(self.reserved.take());
                // A pending acquire future may already own an assigned
                // qualification even though poll_acquire returned Pending.
                self.poll = PollSemaphore::new(Arc::clone(&self.gate.semaphore));
                return Poll::Ready(Err("coordinator outgoing RPC transport closed".into()));
            }
        }
        if self.reserved.is_none() {
            // The semaphore is never closed; a closed gate is a broken owner.
            let Some(permit) = ready!(self.poll.poll_acquire(cx)) else {
                return Poll::Ready(Err("RPC lane stream gate closed".into()));
            };
            self.reserved = Some(permit);
        }
        Service::poll_ready(&mut self.channel, cx).map_err(Into::into)
    }

    fn call(&mut self, request: hyper::http::Request<BoxBody>) -> Self::Future {
        self.submit_worker(request, || {})
    }
}

impl RpcLaneChannel {
    /// Report a Worker send only after the ready lane hands it to the channel.
    pub fn submit_worker(
        &mut self,
        request: hyper::http::Request<BoxBody>,
        submitted: impl FnOnce(),
    ) -> <Self as Service<hyper::http::Request<BoxBody>>>::Future {
        let Some(reserved) = self.reserved.take() else {
            return Box::pin(async { Err("RPC lane request was not ready".into()) });
        };
        self.submit(request, Some(reserved), |_| Ok(()), submitted)
    }
}

impl RpcLaneChannel {
    /// Authentication, body setup and role registration all precede the
    /// handoff. Tower accepting this exact clone makes the send uncertain,
    /// even if the HTTP/2 peer has not yet permitted a new stream.
    fn submit(
        &mut self,
        mut request: hyper::http::Request<BoxBody>,
        reserved: Option<OwnedSemaphorePermit>,
        check: impl FnOnce(&mut hyper::http::Request<BoxBody>) -> Result<(), StdError>,
        submitted: impl FnOnce(),
    ) -> <Self as Service<hyper::http::Request<BoxBody>>>::Future {
        // This check also covers a clone whose poll_ready succeeded before
        // role close. Registration and close share the original Core lock.
        let outgoing_exit = match self
            .outgoing_admission
            .as_ref()
            .map(|admission| admission.register_coordinator_outgoing_call(self.gate.lane))
            .transpose()
        {
            Ok(exit) => exit,
            Err(error) => {
                self.poll = PollSemaphore::new(Arc::clone(&self.gate.semaphore));
                return Box::pin(async move { Err(error.into()) });
            }
        };
        let mut permit = self.gate.permit_with_exit(reserved, outgoing_exit);
        permit.cache_use = self.cache_use.clone();
        permit.subscription_exit = self.subscription_exit.take();
        // Request DATA, the response future and response DATA share one
        // physical stream. Submission alone cannot retire the stream.
        let permit = Arc::new(permit);
        let request_body = std::mem::replace(request.body_mut(), tonic::body::empty_body());
        *request.body_mut() = RpcLaneStreamBody::boxed_with_custody(
            request_body,
            Some(StreamCustody::Shared(permit.clone())),
        );
        let permit = StreamCustody::Shared(permit);
        if let Err(error) = check(&mut request) {
            return Box::pin(async move { Err(error) });
        }
        let response = Service::call(&mut self.channel, request);
        submitted();
        Box::pin(RpcLaneResponseFuture {
            inner: Some(response),
            permit: Some(permit),
        })
    }
}

// The actual response future drops before the original stream holder if a
// caller abandons it. Headers hand that holder to the original response body.
struct RpcLaneResponseFuture {
    inner: Option<<Channel as Service<hyper::http::Request<BoxBody>>>::Future>,
    permit: Option<StreamCustody>,
}

impl Future for RpcLaneResponseFuture {
    type Output = Result<hyper::http::Response<BoxBody>, StdError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match Pin::new(self.inner.as_mut().expect("original Response future")).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(response)) => {
                let permit = self.permit.take();
                Poll::Ready(Ok(
                    response.map(|body| RpcLaneStreamBody::boxed_with_custody(body, permit))
                ))
            }
            Poll::Ready(Err(error)) => {
                drop(self.permit.take());
                Poll::Ready(Err(error.into()))
            }
        }
    }
}

impl Drop for RpcLaneResponseFuture {
    fn drop(&mut self) {
        let inner = self.inner.take();
        if let Err(cause) = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(inner))) {
            std::panic::resume_unwind(Box::new(RpcStreamDropFailure {
                _cause: cause,
                _custody: self.permit.take(),
            }));
        }
        drop(self.permit.take());
    }
}

fn client_streams_per_connection() -> usize {
    STREAMS_PER_CONNECTION
}

/// Data and control clones share one channel. The control partition lets a
/// demand registration progress while ordinary Exchange sends are stalled.
pub(crate) fn exchange_control_streams_per_connection() -> usize {
    32
}

pub fn configure_rpc_endpoint(endpoint: tonic::transport::Endpoint) -> tonic::transport::Endpoint {
    endpoint
        .tcp_keepalive(Some(Duration::from_secs(60)))
        .connect_timeout(Duration::from_millis(CONNECT_DEADLINE_MS))
        .http2_adaptive_window(false)
        .initial_stream_window_size(Some(H2_STREAM_WINDOW))
        .initial_connection_window_size(Some(H2_CONNECTION_WINDOW))
        .http2_max_header_list_size(H2_HEADER_BYTES)
        .buffer_size(TONIC_PENDING_PER_CONNECTION)
}

/// Connections per active Backend process and endpoint. Short observations
/// have their own physical channel in the coordinator.
pub fn coordinator_lane_connections(lane: CoordinatorRpcLane) -> usize {
    match lane {
        CoordinatorRpcLane::ResultData | CoordinatorRpcLane::Observation => 4,
        CoordinatorRpcLane::Submission => 2,
        CoordinatorRpcLane::LifecycleControl => 1,
    }
}

/// Which admission a dial attempt takes.
#[derive(Clone, Copy)]
#[expect(
    clippy::large_enum_variant,
    reason = "one Copy value per connector, captured once; the inline key avoids an allocation per dial"
)]
pub enum RpcDial {
    /// A Backend dial of `class`, with its exact peer/lane key when it has one.
    Worker(
        TransportClass,
        Option<crate::rpc_channel_identity::InlineRpcChannelIdentity>,
    ),
    /// A Coordinator dial of one Backend lane.
    Coordinator(CoordinatorRpcLane),
}

/// The transport connector preceded by dial admission. Admission is taken
/// again on every attempt, including Tonic's internal reconnect; a refused
/// attempt opens no socket and resolves no name, and the physical position of
/// an established connection follows its IO until the IO is dropped. The
/// handshake position covers DNS, TCP and TLS and returns once the IO exists.
pub fn admitted_connector_service(
    connector: novarocks_rpc_trust::RpcEndpointConnector,
    admission: Option<RpcTransportAdmission>,
    dial: RpcDial,
) -> impl Service<
    hyper::http::Uri,
    Response = hyper_util::rt::TokioIo<novarocks_transport_io::BoxedIo>,
    Error = std::io::Error,
    Future = impl Send,
> + Clone
+ Send
+ 'static {
    tower::service_fn(move |_| {
        let connector = connector.clone();
        let admission = admission.clone();
        async move {
            let dial = match &admission {
                Some(admission) => Some(
                    match dial {
                        RpcDial::Worker(class, key) => admission.try_dial(class, key),
                        RpcDial::Coordinator(lane) => admission.try_dial_lane(lane),
                    }
                    .map_err(|error| {
                        std::io::Error::new(error.kind(), "RPC dial admission refused")
                    })?,
                ),
                None => None,
            };
            let io = connector.connect().await.map_err(std::io::Error::other)?;
            let io: novarocks_transport_io::BoxedIo = match dial {
                Some(dial) => Box::new(dial.established_io(io)?),
                None => io,
            };
            Ok(hyper_util::rt::TokioIo::new(io))
        }
    })
}

/// A Coordinator's admitted connector for one Backend lane.
pub fn coordinator_lane_connector(
    connector: novarocks_rpc_trust::RpcEndpointConnector,
    admission: RpcTransportAdmission,
    lane: CoordinatorRpcLane,
) -> impl Service<
    hyper::http::Uri,
    Response = hyper_util::rt::TokioIo<novarocks_transport_io::BoxedIo>,
    Error = std::io::Error,
    Future = impl Send,
> + Clone
+ Send
+ 'static {
    admitted_connector_service(connector, Some(admission), RpcDial::Coordinator(lane))
}

/// Keep Tonic's buffer, H2 driver and reconnect work on the executor
/// supplied by the owner of this connection.
pub struct RpcChannelExecutor<F>(pub F);

impl<F, T> hyper::rt::Executor<T> for RpcChannelExecutor<F>
where
    F: Fn(T),
{
    fn execute(&self, driver: T) {
        (self.0)(driver);
    }
}

mod cold_dial;
pub use cold_dial::CoordinatorDialReservation;

mod reserved_call;
pub use reserved_call::{ReservedRpcCall, SelectedRpcCall};

#[cfg(test)]
mod tests;
