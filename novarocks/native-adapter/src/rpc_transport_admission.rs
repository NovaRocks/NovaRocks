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

//! RPC connection admission held outside the HTTP/2 stack.

use std::fmt;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use novarocks_rpc_codec::rpc::{CoordinatorRpcLane, RpcMethod};
use tokio::sync::Notify;

use crate::rpc_channel_identity::InlineRpcChannelIdentity;
use crate::rpc_incoming_key_capacity::RpcIncomingKey;
use crate::rpc_lane::{PositionKind, RpcLane, RpcLaneStreamPermit, SharedObserver};

/// Independent Data and Control admission domains.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportClass {
    /// Incoming FE data and both directions of peer exchange/runtime filters.
    Data,
    /// Incoming FE lifecycle, conservative outgoing reports, and handshakes.
    Control,
}

impl TransportClass {
    const fn index(self) -> usize {
        match self {
            Self::Data => 0,
            Self::Control => 1,
        }
    }

    /// Stable metric label.
    pub const fn label(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::Control => "control",
        }
    }
}

fn invalid() -> io::Error {
    io::ErrorKind::InvalidInput.into()
}

/// Which role's lanes an admission serves. A Backend serves RPC lanes and
/// dials its peers. A Coordinator dials Backend lanes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransportRole {
    Worker,
    Coordinator,
}

#[derive(Default)]
struct ClassState {
    physical: AtomicUsize,
    handshake: AtomicUsize,
}

// Fixed observations of the original Coordinator call/body holders, not capacity.
#[derive(Default)]
struct CoordinatorOutgoingState {
    closed: bool,
    requests: [usize; 4],
}

/// Coordinator outgoing public-exit observations.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CoordinatorOutgoingSnapshot {
    pub closed: bool,
    pub data_connections: usize,
    pub control_connections: usize,
    pub data_handshakes: usize,
    pub control_handshakes: usize,
    /// ResultData, Submission, Observation, LifecycleControl, in that order.
    pub requests: [usize; 4],
}

impl CoordinatorOutgoingSnapshot {
    pub fn is_drained(&self) -> bool {
        self.closed
            && self.data_connections == 0
            && self.control_connections == 0
            && self.data_handshakes == 0
            && self.control_handshakes == 0
            && self.requests == [0; 4]
    }
}

struct Core {
    role: TransportRole,
    classes: [ClassState; 2],
    observer: SharedObserver,
    coordinator_outgoing: Mutex<CoordinatorOutgoingState>,
    coordinator_outgoing_changed: Arc<Notify>,
}

#[derive(Clone)]
pub struct RpcTransportAdmission {
    core: Arc<Core>,
}

impl fmt::Debug for RpcTransportAdmission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcTransportAdmission")
            .field("role", &self.core.role)
            .finish_non_exhaustive()
    }
}

impl RpcTransportAdmission {
    /// A Backend admission without a metrics observer.
    pub fn new() -> io::Result<Self> {
        Self::backend(None)
    }

    pub fn backend(observer: SharedObserver) -> io::Result<Self> {
        Self::with_parts(TransportRole::Worker, observer)
    }

    pub fn coordinator(observer: SharedObserver) -> io::Result<Self> {
        Self::with_parts(TransportRole::Coordinator, observer)
    }

    pub(crate) fn with_parts(role: TransportRole, observer: SharedObserver) -> io::Result<Self> {
        let admission = Self {
            core: Arc::new(Core {
                role,
                classes: Default::default(),
                observer,
                coordinator_outgoing: Mutex::new(CoordinatorOutgoingState::default()),
                coordinator_outgoing_changed: Arc::new(Notify::new()),
            }),
        };
        for class in [TransportClass::Data, TransportClass::Control] {
            admission.publish(class, PositionKind::Connection);
            admission.publish(class, PositionKind::Handshake);
        }
        Ok(admission)
    }

    /// Close only this Coordinator's outgoing RPC capability. Existing holders
    /// retain their original positions until their public exits.
    pub fn close_coordinator_outgoing(&self) -> io::Result<()> {
        if self.core.role != TransportRole::Coordinator {
            return Err(invalid());
        }
        {
            let mut state = self
                .core
                .coordinator_outgoing
                .lock()
                .expect("outgoing state lock");
            state.closed = true;
        }
        self.core.coordinator_outgoing_changed.notify_waiters();
        Ok(())
    }

    pub fn coordinator_outgoing_snapshot(&self) -> io::Result<CoordinatorOutgoingSnapshot> {
        if self.core.role != TransportRole::Coordinator {
            return Err(invalid());
        }
        let state = self
            .core
            .coordinator_outgoing
            .lock()
            .expect("outgoing state lock");
        Ok(CoordinatorOutgoingSnapshot {
            closed: state.closed,
            data_connections: self.connections(TransportClass::Data),
            control_connections: self.connections(TransportClass::Control),
            data_handshakes: self.handshakes(TransportClass::Data),
            control_handshakes: self.handshakes(TransportClass::Control),
            requests: state.requests,
        })
    }

    /// Observe the closed role's original exits using the caller's original
    /// absolute deadline. A timeout consumes no holder and permits retry.
    pub async fn wait_coordinator_outgoing_until(
        &self,
        deadline: tokio::time::Instant,
    ) -> io::Result<()> {
        if self.core.role != TransportRole::Coordinator {
            return Err(invalid());
        }
        loop {
            if tokio::time::Instant::now() >= deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            let changed = self.core.coordinator_outgoing_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.coordinator_outgoing_snapshot()?.is_drained() {
                if tokio::time::Instant::now() >= deadline {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                return Ok(());
            }
            tokio::time::timeout_at(deadline, changed)
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))?;
        }
    }

    pub(crate) fn coordinator_outgoing_is_closed(&self) -> bool {
        self.core
            .coordinator_outgoing
            .lock()
            .expect("outgoing state lock")
            .closed
    }

    /// Read-only readiness hint from actual original outgoing permit exits or
    /// close. Notification grants no dial/call position; callers retry the
    /// same typed admission transaction after registering before its attempt.
    pub fn coordinator_outgoing_notified(&self) -> tokio::sync::futures::OwnedNotified {
        Arc::clone(&self.core.coordinator_outgoing_changed).notified_owned()
    }

    /// Register the original outgoing request at its local submission boundary.
    /// This is an exit observation, not another admission position or wallet.
    pub(crate) fn register_coordinator_outgoing_call(
        &self,
        lane: RpcLane,
    ) -> io::Result<CoordinatorOutgoingCallExit> {
        if self.core.role != TransportRole::Coordinator || lane.index() >= 4 {
            return Err(invalid());
        }
        {
            let mut state = self
                .core
                .coordinator_outgoing
                .lock()
                .expect("outgoing state lock");
            if state.closed {
                return Err(io::ErrorKind::ConnectionAborted.into());
            }
            state.requests[lane.index()] = state.requests[lane.index()]
                .checked_add(1)
                .ok_or_else(invalid)?;
        }
        Ok(CoordinatorOutgoingCallExit {
            admission: self.clone(),
            lane,
        })
    }

    pub fn role(&self) -> TransportRole {
        self.core.role
    }

    pub fn connections(&self, class: TransportClass) -> usize {
        self.core.classes[class.index()]
            .physical
            .load(Ordering::Acquire)
    }

    pub fn handshakes(&self, class: TransportClass) -> usize {
        self.core.classes[class.index()]
            .handshake
            .load(Ordering::Acquire)
    }

    pub(crate) fn incoming_stream(&self, method: RpcMethod) -> Option<RpcLaneStreamPermit> {
        let lane = RpcLane::of(method.contract().traffic)?;
        Some(RpcLaneStreamPermit::incoming(lane, self.observer()))
    }

    pub(crate) fn observer(&self) -> SharedObserver {
        self.core.observer.clone()
    }

    fn publish(&self, class: TransportClass, kind: PositionKind) {
        let Some(observer) = &self.core.observer else {
            return;
        };
        observer.positions(class, kind, self.count(class, kind).load(Ordering::Acquire));
    }

    fn count(&self, class: TransportClass, kind: PositionKind) -> &AtomicUsize {
        let state = &self.core.classes[class.index()];
        match kind {
            PositionKind::Connection => &state.physical,
            PositionKind::Handshake => &state.handshake,
        }
    }

    fn try_positions(&self, class: TransportClass) -> io::Result<(ClassPermit, ClassPermit)> {
        // Serialize registration with outgoing close. Existing IO and bootstrap
        // holders remain observable through their own independent exit points.
        let state = self
            .core
            .coordinator_outgoing
            .lock()
            .expect("outgoing state lock");
        if state.closed {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        let register = |kind| {
            self.count(class, kind).fetch_add(1, Ordering::AcqRel);
            ClassPermit {
                admission: self.clone(),
                class,
                kind,
            }
        };
        let physical = register(PositionKind::Connection);
        let handshake = register(PositionKind::Handshake);
        drop(state);
        self.publish(class, PositionKind::Connection);
        self.publish(class, PositionKind::Handshake);
        Ok((physical, handshake))
    }

    pub(crate) fn try_accept(&self, class: TransportClass) -> io::Result<AcceptedConnection> {
        let (physical, handshake) = self.try_positions(class)?;
        let seal = Arc::new(IncomingSeal {
            observer: self.observer(),
            state: Mutex::new(SealState::Open),
        });
        Ok(AcceptedConnection {
            connection: RpcConnectionPermit {
                key: None,
                incoming: Some(Arc::clone(&seal)),
                lane: None,
                _physical: physical,
            },
            handshake: RpcHandshakePermit::new(handshake),
            binding: RpcIncomingConnectionBinding { seal },
        })
    }

    pub(crate) fn try_dial(
        &self,
        class: TransportClass,
        key: Option<InlineRpcChannelIdentity>,
    ) -> io::Result<DialAdmission> {
        let lane = key.and_then(|key| RpcLane::of(key.method().contract().traffic));
        let (physical, handshake) = self.try_positions(class)?;
        Ok(DialAdmission {
            connection: RpcConnectionPermit {
                key,
                incoming: None,
                lane: None,
                _physical: physical,
            },
            handshake: RpcHandshakePermit::new(handshake),
            lane,
        })
    }

    /// Admit one Coordinator dial of `lane`, before any IO.
    pub(crate) fn try_dial_lane(&self, lane: CoordinatorRpcLane) -> io::Result<DialAdmission> {
        let lane = RpcLane::coordinator(lane);
        let (physical, handshake) = self.try_positions(lane.class())?;
        Ok(DialAdmission {
            connection: RpcConnectionPermit {
                key: None,
                incoming: None,
                lane: None,
                _physical: physical,
            },
            handshake: RpcHandshakePermit::new(handshake),
            lane: Some(lane),
        })
    }
}

/// One held class position; dropping it publishes the new count.
struct ClassPermit {
    admission: RpcTransportAdmission,
    class: TransportClass,
    kind: PositionKind,
}

impl Drop for ClassPermit {
    fn drop(&mut self) {
        self.admission
            .count(self.class, self.kind)
            .fetch_sub(1, Ordering::AcqRel);
        // Wake from the original permit return, before optional diagnostics.
        self.admission
            .core
            .coordinator_outgoing_changed
            .notify_waiters();
        self.admission.publish(self.class, self.kind);
    }
}

/// An observation carried by the existing original stream holder. It grants
/// no position and drops only at that holder's public exit.
pub(crate) struct CoordinatorOutgoingCallExit {
    admission: RpcTransportAdmission,
    lane: RpcLane,
}

impl Drop for CoordinatorOutgoingCallExit {
    fn drop(&mut self) {
        {
            let mut state = self
                .admission
                .core
                .coordinator_outgoing
                .lock()
                .expect("outgoing state lock");
            state.requests[self.lane.index()] = state.requests[self.lane.index()]
                .checked_sub(1)
                .expect("original outgoing request exits once");
        }
        self.admission
            .core
            .coordinator_outgoing_changed
            .notify_waiters();
    }
}

/// Positions of one accepted connection.
pub(crate) struct AcceptedConnection {
    pub(crate) connection: RpcConnectionPermit,
    pub(crate) handshake: RpcHandshakePermit,
    pub(crate) binding: RpcIncomingConnectionBinding,
}

/// Positions of one dial attempt, before its IO is established.
pub(crate) struct DialAdmission {
    connection: RpcConnectionPermit,
    handshake: RpcHandshakePermit,
    /// Counted as a live lane connection only once the IO is established.
    lane: Option<RpcLane>,
}

/// Temporary custody during the fallible Connecting-to-Live transition. The
/// actual IO and original admission are installed before callbacks can unwind.
struct DialIoCustody {
    io: Option<novarocks_transport_io::BoxedIo>,
    admission: Option<DialAdmission>,
}

impl Drop for DialIoCustody {
    fn drop(&mut self) {
        let admission = self.admission.take();
        drop(self.io.take());
        drop(admission);
    }
}

impl DialAdmission {
    /// Publish a connected IO as Live without allowing a refusal or observer
    /// unwind to return its physical position before the IO is destroyed.
    pub(crate) fn established_io(
        self,
        io: novarocks_transport_io::BoxedIo,
    ) -> io::Result<novarocks_transport_io::OwnedIo> {
        let mut custody = DialIoCustody {
            io: Some(io),
            admission: Some(self),
        };
        let admission = custody.admission.as_mut().expect("original dial installed");
        admission.handshake.release();
        if let (Some(lane), Some(observer)) = (
            admission.lane,
            &admission.connection._physical.admission.core.observer,
        ) {
            observer.lane_connections(lane, 1);
        }
        admission.connection.lane = admission.lane;
        // Every fallible or foreign step has completed. Transfer the same IO
        // and physical permit directly into the established transport holder.
        let io = custody.io.take().expect("original connected IO installed");
        let DialAdmission { connection, .. } =
            custody.admission.take().expect("original dial installed");
        Ok(novarocks_transport_io::OwnedIo::with_guard(io, connection))
    }
}

pub struct RpcConnectionPermit {
    key: Option<InlineRpcChannelIdentity>,
    incoming: Option<Arc<IncomingSeal>>,
    /// The established outgoing lane, counted in the observer.
    lane: Option<RpcLane>,
    _physical: ClassPermit,
}

impl fmt::Debug for RpcConnectionPermit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RpcConnectionPermit")
            .field("keyed", &self.key.is_some())
            .field("incoming", &self.incoming.is_some())
            .field("lane", &self.lane)
            .finish_non_exhaustive()
    }
}

impl Drop for RpcConnectionPermit {
    fn drop(&mut self) {
        if let Some(seal) = self.incoming.take() {
            seal.close();
        }
        if let (Some(lane), Some(observer)) = (self.lane, &self._physical.admission.core.observer) {
            observer.lane_connections(lane, -1);
        }
    }
}

/// The handshake position of one connection. Clones share it; the first
/// `release` (bootstrap complete) or the drop of every clone returns it.
#[derive(Clone)]
pub(crate) struct RpcHandshakePermit {
    permit: Arc<Mutex<Option<ClassPermit>>>,
}

impl RpcHandshakePermit {
    fn new(permit: ClassPermit) -> Self {
        Self {
            permit: Arc::new(Mutex::new(Some(permit))),
        }
    }

    pub(crate) fn release(&self) {
        let permit = self.permit.lock().expect("handshake permit lock").take();
        drop(permit);
    }

    pub(crate) fn is_held(&self) -> bool {
        self.permit.lock().expect("handshake permit lock").is_some()
    }
}

enum SealState {
    Open,
    Sealed(RpcIncomingKey),
    Closed,
}

struct IncomingSeal {
    observer: SharedObserver,
    state: Mutex<SealState>,
}

impl IncomingSeal {
    fn close(&self) {
        let previous = std::mem::replace(
            &mut *self.state.lock().expect("incoming seal lock"),
            SealState::Closed,
        );
        if let SealState::Sealed(key) = previous
            && let (Some(lane), Some(observer)) = (RpcLane::of(key.traffic()), &self.observer)
        {
            observer.lane_connections(lane, -1);
        }
    }
}

/// One accepted connection's incoming identity. The first authenticated
/// request seals it to one caller process, endpoint and traffic class; any
/// later request with another key is refused and the connection is closed.
#[derive(Clone)]
pub(crate) struct RpcIncomingConnectionBinding {
    seal: Arc<IncomingSeal>,
}

impl RpcIncomingConnectionBinding {
    pub(crate) fn seal(&self, key: RpcIncomingKey) -> io::Result<()> {
        let mut state = self
            .seal
            .state
            .lock()
            .map_err(|_| io::ErrorKind::InvalidData)?;
        match &*state {
            SealState::Closed => Err(io::ErrorKind::ConnectionAborted.into()),
            SealState::Sealed(existing) if *existing == key => Ok(()),
            SealState::Sealed(_) => Err(io::ErrorKind::ConnectionAborted.into()),
            SealState::Open => {
                *state = SealState::Sealed(key);
                if let (Some(lane), Some(observer)) =
                    (RpcLane::of(key.traffic()), &self.seal.observer)
                {
                    observer.lane_connections(lane, 1);
                }
                Ok(())
            }
        }
    }
}

#[cfg(test)]
#[path = "rpc_dial_io_exit_tests.rs"]
mod dial_io_exit_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepted_sockets_and_handshakes_are_counted_until_their_own_exit() {
        let role = RpcTransportAdmission::new().unwrap();
        let data = TransportClass::Data;
        let control = TransportClass::Control;
        let mut sockets = (0..100)
            .map(|_| role.try_accept(data).unwrap())
            .collect::<Vec<_>>();
        let other = role.try_accept(control).unwrap();
        assert_eq!(role.connections(data), 100);
        assert_eq!(role.handshakes(data), 100);
        sockets[0].handshake.release();
        sockets[0].handshake.release();
        assert_eq!(role.handshakes(data), 99);
        drop(sockets.pop());
        assert_eq!(role.handshakes(data), 98);
        assert_eq!(role.connections(data), 99);
        drop(sockets);
        assert_eq!(role.handshakes(data), 0);
        assert_eq!(role.connections(data), 0);
        assert_eq!(role.connections(control), 1);
        drop(other);
        assert_eq!(role.handshakes(control), 0);
        assert_eq!(role.connections(control), 0);
    }
}
