//! FE-owned runtime access for synchronous RPC transport ports.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use novarocks_cluster_types::{RpcEndpoint, WorkerProcessId};
use novarocks_execution_types::result_support::ResultSupportGeometry;
use novarocks_native_adapter::rpc_lane::{RpcLaneChannel, coordinator_lane_connections};
use novarocks_native_adapter::rpc_transport_admission::RpcTransportAdmission;
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
use novarocks_rpc_trust::RpcTrust;
use tokio::runtime::Handle;

use super::apply_send_owner::{ApplySendOwner, ApplySendPort, DrainObservation};
use super::transport::ChannelAcquisitionError;
use super::transport_capacity::RpcTransportCapacity;
#[cfg(test)]
use super::transport_supervisor::RpcTransportSupervisor;
use crate::task_execution::blocking_io::ConnectorBlockingIoSupervisor;
use novarocks_native_adapter::CoordinatorRpcTransport;

/// Exact peer generation, endpoint and physical pool. Observation reads
/// use the same manifest lane as subscriptions but a different socket.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(super) struct RpcChannelKey {
    pub(super) endpoint: RpcEndpoint,
    pub(super) peer: RpcChannelPeer,
    pub(super) lane: CoordinatorRpcLane,
    pub(super) short_read: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(super) enum RpcChannelPeer {
    Process(WorkerProcessId),
    Heartbeat(HeartbeatChannelGeneration),
}

impl From<WorkerProcessId> for RpcChannelPeer {
    fn from(process: WorkerProcessId) -> Self {
        Self::Process(process)
    }
}

/// A topology-owned lifetime for one address pool. Retiring it fences a slot
/// before removing the cache rows, including callers that have yet to dial.
#[derive(Clone, Debug)]
pub(crate) struct HeartbeatChannelGeneration {
    retired: Arc<AtomicBool>,
}

impl HeartbeatChannelGeneration {
    pub(crate) fn new() -> Self {
        Self {
            retired: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }

    fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }
}

impl PartialEq for HeartbeatChannelGeneration {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.retired, &other.retired)
    }
}

impl Eq for HeartbeatChannelGeneration {}

impl std::hash::Hash for HeartbeatChannelGeneration {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&Arc::as_ptr(&self.retired), state);
    }
}

impl RpcChannelKey {
    fn peer_retired(&self) -> bool {
        match &self.peer {
            RpcChannelPeer::Heartbeat(generation) => generation.is_retired(),
            RpcChannelPeer::Process(_) => false,
        }
    }
}

/// One of a lane's connections: the geometry fixes how many connections a
/// Coordinator keeps per Backend process, endpoint and lane, and calls rotate
/// over them.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct RpcChannelSlot {
    pub(super) key: RpcChannelKey,
    pub(super) index: usize,
}

/// A cached connection and its identity travel together. Channel clones do
/// not identify the cache entry that supplied an older request.
#[derive(Clone)]
pub(crate) struct CachedRpcChannel {
    original: Arc<CachedRpcChannelBody>,
}

/// One immutable publication template, shared by the cache and escaped identities.
/// Actual calls clone the channel to obtain their own poll/readiness state.
struct CachedRpcChannelBody {
    channel: RpcLaneChannel,
    slot: RpcChannelSlot,
    generation: Arc<DialGeneration>,
}

impl CachedRpcChannel {
    pub(crate) fn channel(&self) -> &RpcLaneChannel {
        &self.original.channel
    }

    pub(crate) fn slot(&self) -> &RpcChannelSlot {
        &self.original.slot
    }

    fn generation(&self) -> &Arc<DialGeneration> {
        &self.original.generation
    }

    pub(crate) fn is_retired(&self) -> bool {
        self.generation().retired.load(Ordering::Acquire)
    }

    pub(super) fn is_heartbeat_retired(&self) -> bool {
        self.is_retired() || self.slot().key.peer_retired()
    }

    /// Read-only component identity; grants no selection or dial authority.
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn probe_slot(&self) -> usize {
        self.slot().index
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub(crate) fn same_generation_for_test(&self, other: &Self) -> bool {
        self.slot() == other.slot()
            && Arc::ptr_eq(self.generation(), other.generation())
            && !self.is_retired()
    }
}

struct DialGeneration {
    retired: AtomicBool,
    // Immutable evidence for callers of this same failed dial. The
    // original cache row, not this diagnostic, governs election and wakes.
    failure: OnceLock<ChannelAcquisitionError>,
}

enum RpcChannelCacheRow {
    Dialing(Arc<DialGeneration>),
    Ready(CachedRpcChannel),
}

impl RpcChannelCacheRow {
    fn generation(&self) -> &Arc<DialGeneration> {
        match self {
            Self::Dialing(generation) => generation,
            Self::Ready(channel) => channel.generation(),
        }
    }
}

/// The connections of one Backend process, endpoint and lane.
struct LanePool {
    next: usize,
    rows: Vec<Option<RpcChannelCacheRow>>,
}

/// Bounded cache: at most `pool_limit()` lane pools, each with exactly the
/// geometry's connection count.
#[derive(Default)]
struct ChannelPools {
    closed: bool,
    pools: HashMap<RpcChannelKey, LanePool>,
    heartbeat_channels: HashMap<RpcEndpoint, HeartbeatChannelGeneration>,
}

/// Four manifest lanes plus the short-read pool, for each process and its
/// replacement while the old one is still being invalidated.
fn pool_limit() -> usize {
    let backends = usize::try_from(ResultSupportGeometry::V1.transport_maximum_live_workers)
        .expect("validated RPC geometry fits the target");
    backends
        .checked_mul(5 * 2)
        .expect("validated RPC geometry fits the target")
}

impl ChannelPools {
    fn registered_heartbeat_channel(
        &self,
        endpoint: &RpcEndpoint,
    ) -> Option<&HeartbeatChannelGeneration> {
        self.heartbeat_channels
            .get(endpoint)
            .filter(|channel| !channel.is_retired())
    }

    fn admits_key(&self, key: &RpcChannelKey) -> bool {
        match &key.peer {
            RpcChannelPeer::Heartbeat(channel) => {
                self.registered_heartbeat_channel(&key.endpoint) == Some(channel)
            }
            RpcChannelPeer::Process(_) if key.lane == CoordinatorRpcLane::LifecycleControl => {
                self.registered_heartbeat_channel(&key.endpoint).is_none()
            }
            RpcChannelPeer::Process(_) => true,
        }
    }

    fn remove_matching(
        &mut self,
        matches: impl Fn(&RpcChannelKey) -> bool,
        retire_ready: bool,
    ) -> Vec<LanePool> {
        let retired = self
            .pools
            .keys()
            .filter(|key| matches(key))
            .cloned()
            .collect::<Vec<_>>();
        retired
            .into_iter()
            .filter_map(|key| self.pools.remove(&key))
            .inspect(|pool| {
                for row in pool.rows.iter().flatten() {
                    if retire_ready || matches!(row, RpcChannelCacheRow::Dialing(_)) {
                        row.generation().retired.store(true, Ordering::Release);
                    }
                }
            })
            .collect()
    }

    fn row(&self, slot: &RpcChannelSlot) -> Option<&RpcChannelCacheRow> {
        self.pools
            .get(&slot.key)
            .and_then(|pool| pool.rows.get(slot.index))
            .and_then(Option::as_ref)
    }

    fn row_mut(&mut self, slot: &RpcChannelSlot) -> Option<&mut Option<RpcChannelCacheRow>> {
        self.pools
            .get_mut(&slot.key)
            .and_then(|pool| pool.rows.get_mut(slot.index))
    }

    /// Admit a pool for `key`. When full, only a pool with no dial in flight
    /// may be evicted; eviction drops cache aliases only, while escaped
    /// channels and their connections keep their own owners.
    fn pool(&mut self, key: &RpcChannelKey) -> Result<&mut LanePool, String> {
        if self.closed {
            return Err("Coordinator RPC channel cache is closed".to_owned());
        }
        if !self.admits_key(key) {
            return Err("RPC control channel generation is no longer current".to_owned());
        }
        if !self.pools.contains_key(key) {
            if self.pools.len() >= pool_limit() {
                let cold = self
                    .pools
                    .iter()
                    .find(|(_, pool)| {
                        pool.rows
                            .iter()
                            .all(|row| !matches!(row, Some(RpcChannelCacheRow::Dialing(_))))
                    })
                    .map(|(cold, _)| cold.clone())
                    .ok_or_else(|| "Coordinator RPC channel cache is full of dials".to_owned())?;
                self.pools.remove(&cold);
            }
            let mut rows = Vec::new();
            let slots = if key.short_read {
                1
            } else {
                coordinator_lane_connections(key.lane)
            };
            rows.resize_with(slots, || None);
            self.pools.insert(key.clone(), LanePool { next: 0, rows });
        }
        Ok(self.pools.get_mut(key).expect("pool admitted above"))
    }
}

/// One cache generation elected before any connector IO. Cancellation removes
/// only this generation; replacement invalidation makes late publication fail.
pub(super) struct RpcDialReservation {
    runtime: CoordinatorDataRuntime,
    slot: RpcChannelSlot,
    generation: Arc<DialGeneration>,
    published: bool,
    leader: bool,
}

// A test-only, non-owning observer of the original election. It cannot
// publish, retire, acquire a lane, or mint another cache/Work identity.
#[cfg(test)]
pub(super) struct RpcDialObservationForTest {
    pub(super) slot: RpcChannelSlot,
    generation: std::sync::Weak<DialGeneration>,
}

#[cfg(test)]
impl RpcDialObservationForTest {
    pub(super) fn matches(&self, reservation: &RpcDialReservation) -> bool {
        self.slot == reservation.slot
            && std::sync::Weak::ptr_eq(&self.generation, &Arc::downgrade(&reservation.generation))
    }
}

impl RpcDialReservation {
    #[cfg(test)]
    pub(super) fn observe_for_test(&self) -> RpcDialObservationForTest {
        RpcDialObservationForTest {
            slot: self.slot.clone(),
            generation: Arc::downgrade(&self.generation),
        }
    }

    pub(super) fn data_runtime(&self) -> &CoordinatorDataRuntime {
        &self.runtime
    }

    pub(super) fn lane(&self) -> CoordinatorRpcLane {
        self.slot.key.lane
    }

    pub(crate) fn is_retired(&self) -> bool {
        self.slot.key.peer_retired() || self.generation.retired.load(Ordering::Acquire)
    }
    pub(super) fn is_leader(&self) -> bool {
        self.leader
    }

    pub(super) fn record_failure(&self, error: &ChannelAcquisitionError) {
        debug_assert!(self.leader);
        let _ = self.generation.failure.set(error.clone());
    }

    pub(super) fn ready_channel(
        &self,
    ) -> Result<Option<CachedRpcChannel>, ChannelAcquisitionError> {
        let channels = self
            .runtime
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        if channels.closed || self.is_retired() {
            return Err(self.generation.failure.get().cloned().unwrap_or_else(|| {
                ChannelAcquisitionError::retryable_network(
                    "RPC channel generation retired before ready",
                )
            }));
        }
        match channels.row(&self.slot) {
            Some(RpcChannelCacheRow::Ready(channel))
                if Arc::ptr_eq(channel.generation(), &self.generation) =>
            {
                Ok(Some(CachedRpcChannel::clone(channel)))
            }
            Some(RpcChannelCacheRow::Dialing(current))
                if Arc::ptr_eq(current, &self.generation) =>
            {
                Ok(None)
            }
            _ => Err(ChannelAcquisitionError::retryable_network(
                "RPC channel dial generation is no longer current",
            )),
        }
    }

    pub(super) fn publish(mut self, channel: RpcLaneChannel) -> Result<CachedRpcChannel, String> {
        let mut channels = self
            .runtime
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let exact = matches!(channels.row(&self.slot), Some(RpcChannelCacheRow::Dialing(current)) if Arc::ptr_eq(current, &self.generation));
        if channels.closed
            || !channels.admits_key(&self.slot.key)
            || !exact
            || !self.leader
            || self.is_retired()
        {
            drop(channels);
            // Actual IO/worker teardown occurs outside the cache lock.
            drop(channel);
            return Err("RPC channel generation retired before publication".to_owned());
        }
        let acquired = CachedRpcChannel {
            original: Arc::new(CachedRpcChannelBody {
                // Preserve the cache's original fresh-clone state. The shared
                // template is never polled through a mutable reference.
                channel: channel.clone(),
                slot: self.slot.clone(),
                generation: Arc::clone(&self.generation),
            }),
        };
        *channels
            .row_mut(&self.slot)
            .expect("exact dialing row exists") = Some(RpcChannelCacheRow::Ready(acquired.clone()));
        self.published = true;
        // The original fresh input can retire only after the same cache guard.
        // Escaped/cache aliases retain the one immutable publication template.
        drop(channels);
        drop(channel);
        self.runtime.rpc_ready.notify_waiters();
        Ok(acquired)
    }
}

impl Drop for RpcDialReservation {
    fn drop(&mut self) {
        if !self.leader || self.published {
            return;
        }
        let changed = {
            let mut channels = self
                .runtime
                .channels
                .lock()
                .expect("coordinator RPC channel cache lock");
            if let Some(row) = channels.row_mut(&self.slot)
                && matches!(row,Some(RpcChannelCacheRow::Dialing(current)) if Arc::ptr_eq(current,&self.generation))
            {
                self.generation.retired.store(true, Ordering::Release);
                *row = None;
                true
            } else {
                false
            }
        };
        if changed {
            self.runtime.rpc_ready.notify_waiters();
        }
    }
}

/// The Coordinator role's explicitly composed Tokio runtime capability.
///
/// RPC transport ports are synchronous Core-facing traits.  Their RPC work
/// runs on this role-owned handle, and they retain the historical two-path
/// `block_on` behavior when called both inside and outside a Tokio context.
pub(crate) struct CoordinatorDataRuntime {
    #[cfg(novarocks_dev_controls)]
    pub(crate) control_rpc: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
    #[cfg(novarocks_dev_controls)]
    pub(super) observation_execution: Option<novarocks_execution_types::QueryExecutionId>,
    handle: Handle,
    native_trust: Arc<RpcTrust>,
    rpc_transport: CoordinatorRpcTransport,
    task_message_limits: novarocks_rpc_codec::TransportMessageLimits,
    transport_admission: RpcTransportAdmission,
    channels: Arc<Mutex<ChannelPools>>,
    rpc_ready: Arc<tokio::sync::Notify>,
    transport_capacity: Arc<RpcTransportCapacity>,
    #[cfg(test)]
    task_transport_supervisor: Option<RpcTransportSupervisor>,
    connector_blocking_io: ConnectorBlockingIoSupervisor,
    apply_send_port: ApplySendPort,
    // Only the original runtime owns joins. Clones are capability projections.
    original_apply_owner: Option<Mutex<ApplySendOwner>>,
}

impl Clone for CoordinatorDataRuntime {
    fn clone(&self) -> Self {
        Self {
            #[cfg(novarocks_dev_controls)]
            control_rpc: self.control_rpc.clone(),
            #[cfg(novarocks_dev_controls)]
            observation_execution: self.observation_execution,
            handle: self.handle.clone(),
            native_trust: Arc::clone(&self.native_trust),
            rpc_transport: self.rpc_transport.clone(),
            task_message_limits: self.task_message_limits,
            transport_admission: self.transport_admission.clone(),
            channels: Arc::clone(&self.channels),
            rpc_ready: Arc::clone(&self.rpc_ready),
            transport_capacity: Arc::clone(&self.transport_capacity),
            #[cfg(test)]
            task_transport_supervisor: self.task_transport_supervisor.clone(),
            connector_blocking_io: self.connector_blocking_io.clone(),
            apply_send_port: self.apply_send_port.clone(),
            original_apply_owner: None,
        }
    }
}

impl CoordinatorDataRuntime {
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn for_observation(
        mut self,
        execution: novarocks_execution_types::QueryExecutionId,
    ) -> Self {
        self.observation_execution = Some(execution);
        self
    }
    /// Capture facts from the original installed owners without requiring a
    /// predicted layout of their records or SDK pointees.
    pub(crate) fn installed_runtime_sources(
        &self,
    ) -> Result<crate::workload::ProcessCapacitySources, novarocks_workload_control::WorkError>
    {
        Ok(crate::workload::ProcessCapacitySources {
            apply_records: self.apply_send_port.installed_records()?,
            transport: self.transport_capacity.capacity_sources(),
            #[cfg(test)]
            physical: self.transport_admission.dimensions(),
        })
    }

    pub(crate) const fn task_message_limits(&self) -> novarocks_rpc_codec::TransportMessageLimits {
        self.task_message_limits
    }

    pub(crate) fn handle(&self) -> &Handle {
        &self.handle
    }

    pub(crate) fn new_with_rpc_trust(
        handle: Handle,
        native_trust: Arc<RpcTrust>,
        rpc_transport: CoordinatorRpcTransport,
        task_transport_budget: TransportBudget,
    ) -> Result<Self, String> {
        // An inconsistent frozen geometry is refused before any channel. The
        // envelope's count part is logged; P00b freezes the coefficients.
        let geometry =
            novarocks_native_adapter::rpc_transport_geometry::validate_rpc_transport_geometry(
                &ResultSupportGeometry::V1,
            )
            .map_err(|error| format!("validate RPC transport geometry: {error}"))?;
        let transport_admission = RpcTransportAdmission::coordinator(Some(
            crate::metrics::rpc_transport::coordinator_rpc_transport_observer(),
        ))
        .map_err(|error| format!("compose Coordinator RPC transport admission: {error}"))?;
        tracing::debug!(
            connections = geometry.coordinator.connections,
            streams = geometry.coordinator.streams,
            structural_bytes = geometry.coordinator.structural_bytes,
            rpc_sockets = geometry.coordinator_socket_positions,
            coefficients_frozen = geometry.coordinator.coefficients.is_some(),
            "Coordinator RPC transport admission composed"
        );
        let transport_capacity =
            Arc::new(RpcTransportCapacity::from_transport(task_transport_budget)?);
        let channels = Arc::new(Mutex::new(ChannelPools::default()));
        let connector_blocking_io = ConnectorBlockingIoSupervisor::new(handle.clone());
        let (original_apply_owner, apply_send_port) =
            ApplySendOwner::new(handle.clone(), task_transport_budget)
                // The existing constructor is Result<Self, String>; this boundary
                // cannot preserve the typed TryReserveError. No RPC F exists yet.
                .map_err(|_| "allocate Apply original process-item storage failed".to_owned())?;
        Ok(Self {
            handle,
            native_trust,
            rpc_transport,
            task_message_limits: task_transport_budget.message_limits(),
            transport_admission,
            channels,
            rpc_ready: Arc::new(tokio::sync::Notify::new()),
            transport_capacity,
            #[cfg(test)]
            task_transport_supervisor: None,
            connector_blocking_io,
            apply_send_port,
            #[cfg(novarocks_dev_controls)]
            control_rpc: None,
            #[cfg(novarocks_dev_controls)]
            observation_execution: None,
            original_apply_owner: Some(Mutex::new(original_apply_owner)),
        })
    }

    #[cfg(test)]
    pub(crate) fn new(handle: Handle) -> Self {
        Self::new_with_task_budget(handle, TransportBudget::DEFAULT)
    }

    #[cfg(test)]
    pub(crate) fn new_with_task_budget(handle: Handle, budget: TransportBudget) -> Self {
        use novarocks_rpc_trust::{
            DeploymentId, RpcCallerSubject, RpcTransportMode, ValidatedSharedSecret,
        };
        use novarocks_secret::SecretValue;

        let trust = RpcTrust::new(
            DeploymentId::parse("coordinator-test").expect("fixed test deployment"),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .expect("fixed test shared secret"),
            RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("fixed test caller"),
            RpcTransportMode::Disabled,
        );
        let mut runtime = Self::new_with_rpc_trust(
            handle,
            Arc::new(trust),
            CoordinatorRpcTransport::plaintext(),
            budget,
        )
        .expect("the default task transport budget is valid");
        runtime.task_transport_supervisor = Some(
            RpcTransportSupervisor::from_transport(runtime.transport_capacity().transport_budget())
                .expect("the legacy fixture transport budget is valid"),
        );
        runtime
            .start_original_apply_reaper()
            .expect("the test role starts its original Apply owner once");
        runtime
            .open_shared_apply_bank()
            .expect("the test role opens its Shared Apply bank once");
        runtime
    }

    pub(crate) fn native_trust(&self) -> &Arc<RpcTrust> {
        &self.native_trust
    }

    pub(crate) fn rpc_transport(&self) -> &CoordinatorRpcTransport {
        &self.rpc_transport
    }

    /// The Coordinator's outgoing connection admission: every dial, including
    /// Tonic's reconnect, takes a connection and a handshake position.
    pub(crate) fn transport_admission(&self) -> &RpcTransportAdmission {
        &self.transport_admission
    }

    /// Retire every original cache generation before dropping its aliases.
    /// Escaped channels remain charged until their public IO/body exits.
    pub(crate) fn close_rpc_outgoing(&self) -> Result<(), String> {
        let retired = {
            let mut channels = self
                .channels
                .lock()
                .expect("coordinator RPC channel cache lock");
            channels.closed = true;
            for generation in channels.heartbeat_channels.drain().map(|(_, value)| value) {
                generation.retire();
            }
            for pool in channels.pools.values() {
                for row in pool.rows.iter().flatten() {
                    row.generation().retired.store(true, Ordering::Release);
                }
            }
            std::mem::take(&mut channels.pools).into_values()
        };
        // Actual channel teardown and observer callbacks stay outside the lock.
        let close = self.transport_admission.close_coordinator_outgoing();
        drop(retired);
        self.rpc_ready.notify_waiters();
        close.map_err(|error| format!("close Coordinator RPC outgoing transport: {error}"))
    }

    pub(crate) async fn drain_rpc_outgoing_until(
        &self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        self.close_rpc_outgoing()?;
        self.transport_admission
            .wait_coordinator_outgoing_until(tokio::time::Instant::from_std(deadline))
            .await
            .map_err(|error| format!("drain Coordinator RPC outgoing public exits: {error}"))
    }

    pub(crate) fn transport_capacity(&self) -> &RpcTransportCapacity {
        &self.transport_capacity
    }

    #[cfg(test)]
    pub(crate) fn task_transport_supervisor(&self) -> &RpcTransportSupervisor {
        self.task_transport_supervisor
            .as_ref()
            .expect("the role fixture owns a legacy task transport supervisor")
    }

    pub(crate) fn open_shared_apply_bank(&mut self) -> Result<(), String> {
        self.original_apply_owner
            .as_mut()
            .ok_or_else(|| "Apply bank open requested through a capability projection".to_owned())?
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .open_shared_bank()
            .map_err(|failure| failure.to_string())
    }

    #[cfg(test)]
    fn start_original_apply_reaper(&mut self) -> Result<(), String> {
        let Some(owner) = self.original_apply_owner.as_mut() else {
            return Err(
                "Apply original start requested through a capability projection".to_owned(),
            );
        };
        owner
            .get_mut()
            .unwrap_or_else(|error| error.into_inner())
            .start_reaper()
            .map_err(|failure| failure.to_string())
    }

    pub(crate) fn apply_send_port(&self) -> &ApplySendPort {
        &self.apply_send_port
    }

    pub(crate) async fn drain_original_apply_until(
        &mut self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        let Some(owner) = self.original_apply_owner.as_mut() else {
            return Err(
                "Apply original drain requested through a capability projection".to_owned(),
            );
        };
        // Exclusive Host access borrows its unique original owner without
        // carrying a mutex guard across await. Capability projections stay Sync.
        let owner = owner.get_mut().unwrap_or_else(|error| error.into_inner());
        // Host calls only after the original Abort/Release/heartbeat callers exit.
        owner.request_abort();
        let observation = owner.drain_until(deadline).await;
        match observation {
            DrainObservation::Complete => Ok(()),
            failure => Err(format!("{failure}; {:?}", owner.failure_snapshot())),
        }
    }

    pub(crate) fn original_apply_joined(&self) -> bool {
        self.original_apply_owner.as_ref().is_some_and(|owner| {
            owner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .is_joined()
        })
    }

    /// Called by the original host after the connector operation owners drain.
    pub(crate) async fn shutdown_connector_io_until(
        &mut self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        self.connector_blocking_io.shutdown_until(deadline).await
    }

    pub(crate) fn request_connector_io_shutdown_for_process_exit(&self) {
        self.connector_blocking_io
            .request_shutdown_for_process_exit();
    }

    pub(crate) fn connector_blocking_io(&self) -> &ConnectorBlockingIoSupervisor {
        &self.connector_blocking_io
    }

    pub(crate) fn block_on<F>(&self, future: F) -> Result<F::Output, String>
    where
        F: Future,
    {
        if Handle::try_current().is_ok() {
            Ok(tokio::task::block_in_place(|| self.handle.block_on(future)))
        } else {
            Ok(self.handle.block_on(future))
        }
    }

    pub(crate) fn spawn<F>(&self, future: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.handle.spawn(future)
    }

    /// The next of `key`'s connections, in deterministic rotation.
    pub(super) fn select_slot(&self, key: &RpcChannelKey) -> Result<RpcChannelSlot, String> {
        let mut channels = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let pool = channels.pool(key)?;
        // The subscription semaphore follows the response body. Prefer
        // another slot to waiting behind long streams when skew develops.
        // A cold slot still gets its turn, so the pool can reach full size.
        let index = if key.lane == CoordinatorRpcLane::Observation && !key.short_read {
            (0..pool.rows.len())
                .map(|offset| (pool.next + offset) % pool.rows.len())
                .find(|&index| match &pool.rows[index] {
                    Some(RpcChannelCacheRow::Ready(channel)) => {
                        channel.channel().available_streams() != 0
                    }
                    Some(RpcChannelCacheRow::Dialing(_)) => false,
                    None => true,
                })
                .unwrap_or(pool.next)
        } else {
            pool.next
        };
        pool.next = (index + 1) % pool.rows.len();
        Ok(RpcChannelSlot {
            key: key.clone(),
            index,
        })
    }

    /// Capture immutable alternatives from this exact pool. Never poll
    /// readiness or drop a qualification under the cache lock.
    pub(super) fn sibling_channels(&self, slot: &RpcChannelSlot) -> Vec<CachedRpcChannel> {
        let channels = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let Some(pool) = channels.pools.get(&slot.key) else {
            return Vec::new();
        };
        pool.rows
            .iter()
            .enumerate()
            .filter_map(|(index, row)| match row {
                Some(RpcChannelCacheRow::Ready(channel)) if index != slot.index => {
                    Some(channel.clone())
                }
                _ => None,
            })
            .collect()
    }

    pub(super) fn cached_channel(&self, slot: &RpcChannelSlot) -> Option<CachedRpcChannel> {
        let channels = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        if channels.closed || !channels.admits_key(&slot.key) {
            return None;
        }
        channels.row(slot).and_then(|row| match row {
            RpcChannelCacheRow::Ready(channel) => Some(CachedRpcChannel::clone(channel)),
            RpcChannelCacheRow::Dialing(_) => None,
        })
    }

    pub(super) fn begin_dial(&self, slot: RpcChannelSlot) -> Result<RpcDialReservation, String> {
        let mut channels = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        let pool = channels.pool(&slot.key)?;
        let row = pool
            .rows
            .get_mut(slot.index)
            .ok_or_else(|| "RPC channel slot is outside its lane".to_owned())?;
        let (generation, leader) = match row {
            Some(row) => (Arc::clone(row.generation()), false),
            None => {
                let generation = Arc::new(DialGeneration {
                    retired: AtomicBool::new(false),
                    failure: OnceLock::new(),
                });
                *row = Some(RpcChannelCacheRow::Dialing(Arc::clone(&generation)));
                (generation, true)
            }
        };
        Ok(RpcDialReservation {
            runtime: self.clone(),
            slot,
            generation,
            published: false,
            leader,
        })
    }

    #[cfg(test)]
    fn cache_channel(
        &self,
        slot: RpcChannelSlot,
        channel: tonic::transport::Channel,
    ) -> CachedRpcChannel {
        let lane = novarocks_native_adapter::rpc_lane::RpcLane::coordinator(slot.key.lane);
        self.begin_dial(slot)
            .unwrap()
            .publish(RpcLaneChannel::new(channel, lane, None))
            .unwrap()
    }

    /// The live connections currently cached for `key`.
    #[cfg(test)]
    pub(super) fn cached_connections(&self, key: &RpcChannelKey) -> usize {
        self.channels
            .lock()
            .expect("coordinator RPC channel cache lock")
            .pools
            .get(key)
            .map_or(0, |pool| {
                pool.rows
                    .iter()
                    .filter(|row| matches!(row, Some(RpcChannelCacheRow::Ready(_))))
                    .count()
            })
    }

    /// An old RPC failure cannot evict a replacement connection that another
    /// attempt installed while the old RPC was still in flight.
    pub(super) fn invalidate_channel_if_current(&self, acquired: &CachedRpcChannel) -> bool {
        self.remove_channel_if_current(acquired, true)
    }

    /// A retired process actually answered this probe. Release the cache
    /// reference so new calls redial, while existing exact calls retain their
    /// own physical connection and complete through their original fences.
    pub(crate) fn discard_heartbeat_response_channel(&self, acquired: &CachedRpcChannel) -> bool {
        self.remove_channel_if_current(acquired, false)
    }

    fn remove_channel_if_current(&self, acquired: &CachedRpcChannel, retire: bool) -> bool {
        let mut channels = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock");
        if !channels.admits_key(&acquired.slot().key) {
            return false;
        }
        let Some(row) = channels.row_mut(acquired.slot()) else {
            return false;
        };
        if !matches!(row, Some(RpcChannelCacheRow::Ready(current)) if Arc::ptr_eq(current.generation(), acquired.generation()))
        {
            return false;
        }
        if retire {
            acquired.generation().retired.store(true, Ordering::Release);
        }
        let retired = row.take();
        drop(channels);
        drop(retired);
        self.rpc_ready.notify_waiters();
        true
    }

    #[cfg(test)]
    pub(crate) fn invalidate_channel(&self, endpoint: &RpcEndpoint) {
        self.channels
            .lock()
            .expect("coordinator RPC channel cache lock")
            .pools
            .retain(|key, _| &key.endpoint != endpoint);
    }

    pub(crate) fn invalidate_peer(&self, peer: WorkerProcessId) {
        self.invalidate_pools(&RpcChannelPeer::Process(peer));
    }

    /// An active registration supplies the only physical LifecycleControl
    /// pool at its address. Exact-process callers still send their original
    /// process fences; sharing the socket does not supply identity evidence.
    pub(crate) fn register_heartbeat_channel(
        &self,
        endpoint: &RpcEndpoint,
        generation: &HeartbeatChannelGeneration,
    ) {
        let retired = {
            let mut channels = self
                .channels
                .lock()
                .expect("coordinator RPC channel cache lock");
            if channels.closed {
                return;
            }
            if let Some(previous) = channels
                .heartbeat_channels
                .insert(endpoint.clone(), generation.clone())
                && &previous != generation
            {
                previous.retire();
            }
            channels.remove_matching(|key| {
                &key.endpoint == endpoint
                    && key.lane == CoordinatorRpcLane::LifecycleControl
                    && !matches!(&key.peer, RpcChannelPeer::Heartbeat(current) if current == generation)
            }, false)
        };
        drop(retired);
        self.rpc_ready.notify_waiters();
    }

    pub(super) fn registered_heartbeat_channel(
        &self,
        endpoint: &RpcEndpoint,
    ) -> Option<HeartbeatChannelGeneration> {
        self.channels
            .lock()
            .expect("coordinator RPC channel cache lock")
            .registered_heartbeat_channel(endpoint)
            .cloned()
    }

    /// Expiration drops cache and heartbeat authority. An already acquired
    /// exact control call retains its original physical channel until real
    /// exit. On replacement the old exact calls also observe retirement.
    pub(crate) fn invalidate_heartbeat_channel(
        &self,
        generation: HeartbeatChannelGeneration,
        retire_ready_connections: bool,
    ) {
        generation.retire();
        let retired = {
            let mut channels = self
                .channels
                .lock()
                .expect("coordinator RPC channel cache lock");
            channels
                .heartbeat_channels
                .retain(|_, current| current != &generation);
            channels.remove_matching(
                |key| matches!(&key.peer, RpcChannelPeer::Heartbeat(current) if current == &generation),
                retire_ready_connections,
            )
        };
        drop(retired);
        self.rpc_ready.notify_waiters();
    }

    fn invalidate_pools(&self, peer: &RpcChannelPeer) {
        let retired = self
            .channels
            .lock()
            .expect("coordinator RPC channel cache lock")
            .remove_matching(|key| &key.peer == peer, true);
        drop(retired);
        self.rpc_ready.notify_waiters();
    }
    /// Observe the physical stock only. Election is already per cache slot,
    /// and probing must not release a temporary holder into our own waiter.
    pub(crate) fn rpc_physical_ready(&self, lane: CoordinatorRpcLane) -> Result<bool, String> {
        let admission = &self.transport_admission;
        if admission
            .coordinator_outgoing_snapshot()
            .map_err(|error| error.to_string())?
            .closed
        {
            return Ok(true);
        }
        let class = novarocks_native_adapter::rpc_lane::RpcLane::coordinator(lane).class();
        Ok(admission.available_positions(class) != 0 && admission.available_handshakes(class) != 0)
    }
    /// Original cache generation events. A hint never grants a position.
    pub(crate) fn rpc_ready_notified(&self) -> tokio::sync::futures::OwnedNotified {
        Arc::clone(&self.rpc_ready).notified_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use novarocks_cluster_types::RpcEndpoint;
    use novarocks_rpc_codec::TransportBudget;
    use novarocks_rpc_trust::{
        DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
    };
    use novarocks_secret::SecretValue;

    use super::{CoordinatorDataRuntime, RpcChannelKey, RpcChannelSlot};
    use novarocks_native_adapter::CoordinatorRpcTransport;

    fn slot(key: RpcChannelKey) -> RpcChannelSlot {
        RpcChannelSlot { key, index: 0 }
    }

    fn lane_channel(
        channel: tonic::transport::Channel,
    ) -> novarocks_native_adapter::rpc_lane::RpcLaneChannel {
        novarocks_native_adapter::rpc_lane::RpcLaneChannel::new(
            channel,
            novarocks_native_adapter::rpc_lane::RpcLane::Submission,
            None,
        )
    }

    fn data_runtime(handle: tokio::runtime::Handle) -> CoordinatorDataRuntime {
        let trust = RpcTrust::new(
            DeploymentId::parse("coordinator-test").expect("deployment"),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .expect("secret"),
            RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("subject"),
            RpcTransportMode::Disabled,
        );
        CoordinatorDataRuntime::new_with_rpc_trust(
            handle,
            Arc::new(trust),
            CoordinatorRpcTransport::plaintext(),
            TransportBudget::DEFAULT,
        )
        .expect("the default task transport budget is valid")
    }

    #[tokio::test]
    async fn capacity_capture_uses_original_rpc_pools_without_legacy_transport_owners() {
        use crate::query_execution::internal_result_cpu::{
            CoordinatorResultCapacityProfile, InternalResultCpuOwner,
        };
        use crate::workload::{CoordinatorCapacityInputs, CoordinatorWorkloadCapacityConfig};
        use novarocks_query::cpu::CoordinatorCpuExecutorConfig;
        use novarocks_workload_control::{WorkError, WorkloadConfig, WorkloadControl};
        use std::{
            num::NonZeroUsize,
            time::{Duration, Instant},
        };
        let data_runtime = data_runtime(tokio::runtime::Handle::current());
        let workload = WorkloadConfig::default();
        let mut control = WorkloadControl::try_new_counted(workload.clone()).unwrap();
        let result = CoordinatorResultCapacityProfile::for_test();
        let config = CoordinatorCpuExecutorConfig::for_workers(NonZeroUsize::new(2).unwrap());
        let mut internal = InternalResultCpuOwner::try_new(config, &mut control.owner).unwrap();
        let policy = |slots| {
            CoordinatorWorkloadCapacityConfig::try_new(
                slots,
                NonZeroUsize::new(7).unwrap(),
                Duration::from_millis(25),
            )
            .unwrap()
        };
        let inputs =
            CoordinatorCapacityInputs::try_new(policy(workload.scope_records_limit), config)
                .unwrap()
                .with_sources(&data_runtime)
                .unwrap();
        let captured = inputs
            .capture_sources(&workload, result, &internal.runtime())
            .unwrap();
        let wrong_pool = CoordinatorCapacityInputs::try_new(
            policy(workload.scope_records_limit),
            CoordinatorCpuExecutorConfig::new(
                NonZeroUsize::new(1).unwrap(),
                NonZeroUsize::new(1).unwrap(),
            ),
        )
        .unwrap();
        let pool_refused = matches!(
            wrong_pool.capture_sources(&workload, result, &internal.runtime()),
            Err(WorkError::InvalidConfig(
                "coordinator actual source configuration"
            ))
        );
        let wrong_inventory = CoordinatorCapacityInputs::try_new(policy(4), config)
            .unwrap()
            .with_sources(&data_runtime)
            .unwrap();
        let inventory_refused = matches!(
            wrong_inventory.capture_sources(&workload, result, &internal.runtime()),
            Err(WorkError::InvalidConfig(
                "coordinator actual source configuration"
            ))
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        internal.shutdown_until(deadline).await.unwrap();
        control.owner.close_admission();
        control.owner.shutdown().unwrap_or_else(|failure| {
            panic!(
                "empty capacity-capture workload did not close: {}",
                failure.error()
            )
        });
        assert_eq!(captured.cpu_capacity, config);
        assert_eq!(captured.internal_cpu.configured_capacity(), config);
        assert!(data_runtime.task_transport_supervisor.is_none());
        assert_eq!(
            captured.rpc.unwrap().transport,
            data_runtime.transport_capacity().capacity_sources()
        );
        assert_eq!(
            captured.rpc.unwrap().physical,
            data_runtime.transport_admission().dimensions()
        );
        assert_eq!(
            captured.rpc.unwrap().apply_records,
            data_runtime.apply_send_port.installed_records().unwrap(),
        );
        assert!(pool_refused);
        assert!(inventory_refused);
    }

    #[test]
    fn block_on_runs_outside_a_tokio_context() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("build runtime");
        let data_runtime = data_runtime(runtime.handle().clone());
        assert_eq!(data_runtime.block_on(async { 7_u8 }).expect("block_on"), 7);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn block_on_runs_inside_a_tokio_context() {
        let data_runtime = data_runtime(tokio::runtime::Handle::current());
        assert_eq!(
            data_runtime.block_on(async { 11_u8 }).expect("block_on"),
            11
        );
    }

    #[test]
    fn channel_cache_is_scoped_to_one_role_runtime_generation() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("build runtime");
        let first = data_runtime(runtime.handle().clone());
        let (channel, _updates) =
            runtime.block_on(async { tonic::transport::Channel::balance_channel::<String>(1) });
        let endpoint = RpcEndpoint::from_host_port("be.example", 19040).expect("endpoint");
        let key = slot(RpcChannelKey {
            short_read: false,
            endpoint: endpoint.clone(),
            peer: novarocks_cluster_types::testkit::worker_process_id().into(),
            lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
        });
        first.cache_channel(key.clone(), channel);
        assert!(first.cached_channel(&key).is_some());
        first.invalidate_channel(&endpoint);
        assert!(first.cached_channel(&key).is_none());

        let next_generation = data_runtime(runtime.handle().clone());
        assert!(next_generation.cached_channel(&key).is_none());
    }

    #[test]
    fn stale_failure_cannot_evict_reconnected_channel() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("build runtime");
        let data_runtime = data_runtime(runtime.handle().clone());
        let endpoint = RpcEndpoint::from_host_port("be.example", 19040).expect("endpoint");
        let (first_channel, _first_updates) =
            runtime.block_on(async { tonic::transport::Channel::balance_channel::<String>(1) });
        let key = slot(RpcChannelKey {
            short_read: false,
            endpoint: endpoint.clone(),
            peer: novarocks_cluster_types::testkit::worker_process_id().into(),
            lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
        });
        let old =
            runtime.block_on(async { data_runtime.cache_channel(key.clone(), first_channel) });
        assert!(data_runtime.invalidate_channel_if_current(&old));

        let (second_channel, _second_updates) =
            runtime.block_on(async { tonic::transport::Channel::balance_channel::<String>(1) });
        let replacement =
            runtime.block_on(async { data_runtime.cache_channel(key.clone(), second_channel) });
        assert!(!data_runtime.invalidate_channel_if_current(&old));
        assert!(data_runtime.cached_channel(&key).is_some());
        assert!(data_runtime.invalidate_channel_if_current(&replacement));
        assert!(data_runtime.cached_channel(&key).is_none());
    }
    #[tokio::test]
    async fn outgoing_close_retires_ready_and_dialing_generations_and_refuses_late_publish() {
        let runtime = data_runtime(tokio::runtime::Handle::current());
        let key = RpcChannelKey {
            short_read: false,
            endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
            peer: novarocks_cluster_types::testkit::worker_process_id().into(),
            lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
        };
        let ready_slot = slot(key.clone());
        let (channel, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
        let escaped = runtime.cache_channel(ready_slot.clone(), channel);
        let dialing_slot = RpcChannelSlot {
            key: key.clone(),
            index: 1,
        };
        let original_dial = runtime.begin_dial(dialing_slot.clone()).unwrap();
        let follower = runtime.begin_dial(dialing_slot.clone()).unwrap();
        runtime.close_rpc_outgoing().unwrap();
        let (late, _updates) = tonic::transport::Channel::balance_channel::<String>(1);
        let rejected = original_dial.publish(lane_channel(late)).is_err();
        let retired_ready = escaped
            .generation()
            .retired
            .load(std::sync::atomic::Ordering::Acquire);
        let retired_follower = follower.is_retired() && follower.ready_channel().is_err();
        let not_cached = runtime.cached_channel(&ready_slot).is_none();
        let refused =
            runtime.select_slot(&key).is_err() && runtime.begin_dial(dialing_slot).is_err();
        let empty = runtime.channels.lock().unwrap().pools.is_empty();
        runtime.close_rpc_outgoing().unwrap();
        drop(follower);
        drop(escaped);
        assert!(rejected && retired_ready && retired_follower && not_cached && refused && empty);
    }

    #[tokio::test]
    async fn retired_inflight_dial_cannot_publish_or_delete_its_replacement_generation() {
        let runtime = data_runtime(tokio::runtime::Handle::current());
        let key = slot(RpcChannelKey {
            short_read: false,
            endpoint: RpcEndpoint::from_host_port("be.example", 19040).unwrap(),
            peer: novarocks_cluster_types::testkit::worker_process_id().into(),
            lane: novarocks_rpc_codec::rpc::CoordinatorRpcLane::Submission,
        });
        let old = runtime.begin_dial(key.clone()).unwrap();
        runtime.invalidate_pools(&key.key.peer);
        let replacement = runtime.begin_dial(key.clone()).unwrap();
        let (late_channel, _late_updates) = tonic::transport::Channel::balance_channel::<String>(1);
        assert!(old.publish(lane_channel(late_channel)).is_err());
        let (current_channel, _current_updates) =
            tonic::transport::Channel::balance_channel::<String>(1);
        let current = replacement.publish(lane_channel(current_channel)).unwrap();
        assert!(Arc::ptr_eq(
            runtime.cached_channel(&key).unwrap().generation(),
            current.generation()
        ));
        let mut other = key.clone();
        other.key.peer = novarocks_cluster_types::testkit::worker_process_id().into();
        let cancelled = runtime.begin_dial(other.clone()).unwrap();
        assert!(!runtime.begin_dial(other.clone()).unwrap().is_leader());
        drop(cancelled);
        assert!(runtime.begin_dial(other).is_ok());
        assert!(runtime.cached_channel(&key).is_some());
    }
}
