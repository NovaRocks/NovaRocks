//! FE-owned runtime access for synchronous RPC transport ports.

use novarocks_coordination_runtime::TransportExecutor;

mod dial_owner;
pub use dial_owner::DialOwner;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;

use novarocks_cluster_types::{RpcEndpoint, WorkerProcessId};
use novarocks_rpc_codec::TransportBudget;
use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
use novarocks_rpc_transport::rpc_lane::{RpcLaneChannel, coordinator_lane_connections};
use novarocks_rpc_transport::rpc_transport_admission::RpcTransportAdmission;
use novarocks_rpc_trust::RpcTrust;
use tokio::runtime::Handle;

use super::transport::ChannelAcquisitionError;
use novarocks_rpc_trust::RpcClientTransport;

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
pub struct HeartbeatChannelGeneration {
    retired: Arc<AtomicBool>,
}

impl Default for HeartbeatChannelGeneration {
    fn default() -> Self {
        Self::new()
    }
}
impl HeartbeatChannelGeneration {
    pub fn new() -> Self {
        Self {
            retired: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn retire(&self) {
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

/// Stable cache position. Only long subscriptions may grow beyond the base pool.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct RpcChannelSlot {
    pub(super) key: RpcChannelKey,
    pub(super) index: usize,
}

/// A cached connection and its identity travel together. Channel clones do
/// not identify the cache entry that supplied an older request.
#[derive(Clone)]
pub struct CachedRpcChannel {
    original: Arc<CachedRpcChannelBody>,
}

/// One immutable publication template, shared by the cache and escaped identities.
/// Actual calls clone the channel to obtain their own poll/readiness state.
struct CachedRpcChannelBody {
    #[cfg(novarocks_dev_controls)]
    probe: Option<novarocks_dev_controls::scope::ControlCancellation>,
    channel: RpcLaneChannel,
    slot: RpcChannelSlot,
    generation: Arc<DialGeneration>,
}

impl CachedRpcChannel {
    pub(crate) fn channel(&self) -> &RpcLaneChannel {
        &self.original.channel
    }

    pub fn slot(&self) -> &RpcChannelSlot {
        &self.original.slot
    }

    fn generation(&self) -> &Arc<DialGeneration> {
        &self.original.generation
    }

    pub fn is_retired(&self) -> bool {
        self.generation().retired.load(Ordering::Acquire)
    }

    pub(super) fn is_heartbeat_retired(&self) -> bool {
        self.is_retired() || self.slot().key.peer_retired()
    }

    /// Read-only component identity; grants no selection or dial authority.
    #[cfg(novarocks_dev_controls)]
    pub fn probe_slot(&self) -> usize {
        self.slot().index
    }
    #[cfg(any(test, novarocks_dev_controls))]
    pub fn same_generation_for_test(&self, other: &Self) -> bool {
        self.slot() == other.slot()
            && Arc::ptr_eq(self.generation(), other.generation())
            && !self.is_retired()
    }
}

struct DialGeneration {
    retired: AtomicBool,
    // Immutable evidence for callers of this same failed dial. The
    // original cache row, not this diagnostic, governs election and wakes.
    end: OnceLock<DialEnd>,
}

enum DialEnd {
    Failed(ChannelAcquisitionError),
    Withdrawn,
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
    identity: Arc<()>,
    opening: usize,
    next: usize,
    rows: Vec<Option<RpcChannelCacheRow>>,
}

/// Pools are owned by the registered generation or the actual process and lane.
#[derive(Default)]
struct ChannelPools {
    closed: bool,
    pools: HashMap<RpcChannelKey, LanePool>,
    heartbeat_channels: HashMap<RpcEndpoint, HeartbeatChannelGeneration>,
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

    fn pool(&mut self, key: &RpcChannelKey) -> Result<&mut LanePool, String> {
        if self.closed {
            return Err("Coordinator RPC channel cache is closed".to_owned());
        }
        if !self.admits_key(key) {
            return Err("RPC control channel generation is no longer current".to_owned());
        }
        if !self.pools.contains_key(key) {
            let mut rows = Vec::new();
            let slots = if key.short_read {
                1
            } else {
                coordinator_lane_connections(key.lane)
            };
            rows.resize_with(slots, || None);
            self.pools.insert(
                key.clone(),
                LanePool {
                    identity: Arc::new(()),
                    opening: 0,
                    next: 0,
                    rows,
                },
            );
        }
        Ok(self.pools.get_mut(key).expect("pool admitted above"))
    }
}

/// One cache generation elected before any connector IO. Cancellation removes
/// only this generation; replacement invalidation makes late publication fail.
pub(super) struct RpcDialReservation {
    runtime: WorkerCalls,
    slot: RpcChannelSlot,
    generation: Arc<DialGeneration>,
    pool: Arc<()>,
    finished: bool,
    leader: bool,
}

impl RpcDialReservation {
    pub(super) fn data_runtime(&self) -> &WorkerCalls {
        &self.runtime
    }

    pub fn is_retired(&self) -> bool {
        self.slot.key.peer_retired() || self.generation.retired.load(Ordering::Acquire)
    }
    pub(super) fn is_leader(&self) -> bool {
        self.leader
    }

    /// Only a control follower can re-elect, and only in its original pool.
    /// A replacement may use exactly the same key, including the process ID.
    pub(super) fn reselect_after_withdrawal(
        &self,
        deadline: Option<Instant>,
    ) -> Result<Option<Self>, ChannelAcquisitionError> {
        if self.leader || !matches!(self.generation.end.get(), Some(DialEnd::Withdrawn)) {
            return Ok(None);
        }
        let mut channels = self.runtime.channels.lock();
        let key = &self.slot.key;
        if channels.closed
            || !channels.admits_key(key)
            || deadline.is_some_and(|at| Instant::now() >= at)
        {
            return Ok(None);
        }
        let Some(pool) = channels
            .pools
            .get_mut(key)
            .filter(|p| Arc::ptr_eq(&p.identity, &self.pool))
        else {
            return Ok(None);
        };
        let index = pool.next;
        pool.next = (index + 1) % pool.rows.len();
        self.runtime
            .reserve_dial(
                pool,
                RpcChannelSlot {
                    key: key.clone(),
                    index,
                },
            )
            .map(Some)
            .map_err(ChannelAcquisitionError::retryable_network)
    }

    pub(super) fn ready_channel(
        &self,
    ) -> Result<Option<CachedRpcChannel>, ChannelAcquisitionError> {
        let channels = self.runtime.channels.lock();
        if channels.closed || self.is_retired() {
            return Err(match self.generation.end.get() {
                Some(DialEnd::Failed(error)) => error.clone(),
                _ => ChannelAcquisitionError::retryable_network(
                    "RPC channel generation retired before ready",
                ),
            });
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

    #[cfg(test)]
    pub(super) fn publish(
        mut self,
        channel: RpcLaneChannel,
    ) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
        self.finish(Ok(channel), None)
    }

    /// The pool lock orders withdrawal, retirement, failure and publication.
    /// The caller holds the receiver until the task has returned its result.
    pub(super) fn finish(
        &mut self,
        result: Result<RpcLaneChannel, ChannelAcquisitionError>,
        interest: Option<(&tokio::sync::oneshot::Sender<()>, Option<Instant>)>,
    ) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
        // Prepare the template outside the lock. No channel or external
        // observer can be destroyed while the pool is locked.
        let candidate = result.map(|channel| CachedRpcChannel {
            original: Arc::new(CachedRpcChannelBody {
                #[cfg(novarocks_dev_controls)]
                probe: self.runtime.subscription_scope.clone(),
                channel,
                slot: self.slot.clone(),
                generation: Arc::clone(&self.generation),
            }),
        });
        let mut channels = self.runtime.channels.lock();
        if !self.leader
            || channels.closed
            || !channels.admits_key(&self.slot.key)
            || self.is_retired()
        {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC channel generation retired before publication",
            ));
        }
        let Some(row) = channels.row_mut(&self.slot) else {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC dial slot retired",
            ));
        };
        if !matches!(row, Some(RpcChannelCacheRow::Dialing(current)) if Arc::ptr_eq(current,&self.generation))
        {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC dial generation replaced",
            ));
        }
        let withdrawn = interest.is_some_and(|(tx, until)| {
            tx.is_closed() || until.is_some_and(|at| Instant::now() >= at)
        });
        if withdrawn || candidate.is_err() {
            let end = match &candidate {
                Err(error) if !withdrawn => DialEnd::Failed(error.clone()),
                _ => DialEnd::Withdrawn,
            };
            let _ = self.generation.end.set(end);
            self.generation.retired.store(true, Ordering::Release);
            *row = None;
        } else if let Ok(acquired) = &candidate {
            *row = Some(RpcChannelCacheRow::Ready(acquired.clone()));
        }
        self.finished = true;
        drop(channels);
        self.runtime.rpc_ready.notify_waiters();
        if withdrawn {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC dial caller withdrew or expired",
            ));
        }
        #[cfg(novarocks_dev_controls)]
        if let Ok(acquired) = &candidate
            && self.slot.key.lane == CoordinatorRpcLane::Observation
            && !self.slot.key.short_read
            && self.slot.index >= coordinator_lane_connections(self.slot.key.lane)
        {
            acquired.record_pool_event("expanded");
        }
        candidate
    }
}

impl Drop for RpcDialReservation {
    fn drop(&mut self) {
        if !self.leader || self.finished {
            return;
        }
        // Task cancellation (including runtime shutdown) is not a caller
        // withdrawal. Only the actual leader can authorize re-election.
        let error = if self.slot.key.lane == CoordinatorRpcLane::LifecycleControl {
            ChannelAcquisitionError::LocalInternal(
                "control dial task exited before publication".into(),
            )
        } else {
            ChannelAcquisitionError::retryable_network(
                "RPC channel generation retired before ready",
            )
        };
        let _ = self.finish(Err(error), None);
    }
}

/// An optional observation hook owned by the nominated FE session.
#[cfg(novarocks_dev_controls)]
pub trait ShortReadProbe: Send + Sync {
    fn before_dial(
        &self,
        execution: novarocks_execution_types::QueryExecutionId,
        backend: WorkerProcessId,
    ) -> futures::future::BoxFuture<'_, ()>;
}

/// One Coordinator's connection pools. Clones retain the same cache and
/// transport admission. A command never creates a new role runtime.
#[derive(Clone)]
pub struct WorkerCalls {
    #[cfg(novarocks_dev_controls)]
    pub subscription_scope: Option<novarocks_dev_controls::scope::ControlCancellation>,
    #[cfg(novarocks_dev_controls)]
    pub control_rpc: Option<Arc<dyn ShortReadProbe>>,
    #[cfg(novarocks_dev_controls)]
    pub observation_execution: Option<novarocks_execution_types::QueryExecutionId>,
    handle: Handle,
    pub(super) control: TransportExecutor,
    pub(super) dials: dial_owner::DialRegistration,
    #[cfg(test)]
    fixture_owner: Option<Arc<DialOwner>>,
    #[cfg(test)]
    pub(super) before_control_dial: Option<fn()>,
    rpc_trust: Arc<RpcTrust>,
    rpc_transport: RpcClientTransport,
    task_message_limits: novarocks_rpc_codec::TransportMessageLimits,
    transport_admission: RpcTransportAdmission,
    channels: Arc<Mutex<ChannelPools>>,
    rpc_ready: Arc<tokio::sync::Notify>,

    transport_budget: TransportBudget,
}
impl WorkerCalls {
    pub fn with_admission(
        handle: Handle,
        control: TransportExecutor,
        rpc_trust: Arc<RpcTrust>,
        rpc_transport: RpcClientTransport,
        task_transport_budget: TransportBudget,
        transport_admission: RpcTransportAdmission,
    ) -> (Self, DialOwner) {
        let (owner, dials) = DialOwner::new();
        (
            Self {
                handle,
                control,
                dials,
                #[cfg(test)]
                fixture_owner: None,
                #[cfg(test)]
                before_control_dial: None,
                rpc_trust,
                rpc_transport,
                transport_admission,
                task_message_limits: task_transport_budget.message_limits(),
                channels: Arc::new(Mutex::new(ChannelPools::default())),
                rpc_ready: Arc::new(tokio::sync::Notify::new()),
                transport_budget: task_transport_budget,
                #[cfg(novarocks_dev_controls)]
                subscription_scope: None,
                #[cfg(novarocks_dev_controls)]
                control_rpc: None,
                #[cfg(novarocks_dev_controls)]
                observation_execution: None,
            },
            owner,
        )
    }

    pub fn control_executor(&self) -> &TransportExecutor {
        &self.control
    }

    #[cfg(test)]
    pub(crate) fn new_with_rpc_trust(
        handle: Handle,
        rpc_trust: Arc<RpcTrust>,
        rpc_transport: RpcClientTransport,
        task_transport_budget: TransportBudget,
    ) -> Result<Self, String> {
        let (mut calls, owner) = Self::with_admission(
            handle.clone(),
            novarocks_coordination_runtime::CoordinationExecutor::for_test(handle).transport(),
            rpc_trust,
            rpc_transport,
            task_transport_budget,
            RpcTransportAdmission::coordinator(None).map_err(|error| error.to_string())?,
        );
        calls.fixture_owner = Some(Arc::new(owner));
        Ok(calls)
    }
    pub const fn task_message_limits(&self) -> novarocks_rpc_codec::TransportMessageLimits {
        self.task_message_limits
    }

    #[cfg(test)]
    pub fn new(handle: Handle) -> Self {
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
        Self::new_with_rpc_trust(
            handle,
            Arc::new(trust),
            RpcClientTransport::plaintext(),
            budget,
        )
        .expect("the default task transport budget is valid")
    }
    pub fn rpc_trust(&self) -> &Arc<RpcTrust> {
        &self.rpc_trust
    }

    pub fn rpc_transport(&self) -> &RpcClientTransport {
        &self.rpc_transport
    }

    /// The Coordinator's outgoing connection admission: every dial, including
    /// Tonic's reconnect, takes a connection and a handshake position.
    pub fn transport_admission(&self) -> &RpcTransportAdmission {
        &self.transport_admission
    }

    /// Retire every original cache generation before dropping its aliases.
    /// Escaped channels remain charged until their public IO/body exits.
    pub fn close_rpc_outgoing(&self) -> Result<(), String> {
        let retired = {
            let mut channels = self.channels.lock();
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

    pub async fn drain_rpc_outgoing_until(
        &self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        self.close_rpc_outgoing()?;
        self.wait_rpc_outgoing_until(deadline).await
    }

    pub async fn wait_rpc_outgoing_until(
        &self,
        deadline: std::time::Instant,
    ) -> Result<(), String> {
        self.transport_admission
            .wait_coordinator_outgoing_until(tokio::time::Instant::from_std(deadline))
            .await
            .map_err(|error| format!("drain Coordinator RPC outgoing public exits: {error}"))
    }

    pub fn transport_budget(&self) -> TransportBudget {
        self.transport_budget
    }
    pub fn block_on<F>(&self, future: F) -> Result<F::Output, String>
    where
        F: Future,
    {
        if Handle::try_current().is_ok() {
            Ok(tokio::task::block_in_place(|| self.handle.block_on(future)))
        } else {
            Ok(self.handle.block_on(future))
        }
    }
    /// The next of `key`'s connections, in deterministic rotation.
    pub(super) fn select_slot(&self, key: &RpcChannelKey) -> Result<RpcChannelSlot, String> {
        let mut channels = self.channels.lock();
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

    pub(crate) fn cached_channel(&self, slot: &RpcChannelSlot) -> Option<CachedRpcChannel> {
        let channels = self.channels.lock();
        if channels.closed || !channels.admits_key(&slot.key) {
            return None;
        }
        channels.row(slot).and_then(|row| match row {
            RpcChannelCacheRow::Ready(channel) => Some(CachedRpcChannel::clone(channel)),
            RpcChannelCacheRow::Dialing(_) => None,
        })
    }

    pub(super) fn begin_dial(&self, slot: RpcChannelSlot) -> Result<RpcDialReservation, String> {
        let mut channels = self.channels.lock();
        let pool = channels.pool(&slot.key)?;
        self.reserve_dial(pool, slot)
    }

    fn reserve_dial(
        &self,
        pool: &mut LanePool,
        slot: RpcChannelSlot,
    ) -> Result<RpcDialReservation, String> {
        let row = pool
            .rows
            .get_mut(slot.index)
            .ok_or_else(|| "RPC channel slot is outside its lane".to_owned())?;
        let (generation, leader) = match row {
            Some(row) => (Arc::clone(row.generation()), false),
            None => {
                let generation = Arc::new(DialGeneration {
                    retired: AtomicBool::new(false),
                    end: OnceLock::new(),
                });
                *row = Some(RpcChannelCacheRow::Dialing(Arc::clone(&generation)));
                (generation, true)
            }
        };
        Ok(RpcDialReservation {
            runtime: self.clone(),
            slot,
            generation,
            pool: pool.identity.clone(),
            finished: false,
            leader,
        })
    }

    #[cfg(test)]
    fn cache_channel(
        &self,
        slot: RpcChannelSlot,
        channel: tonic::transport::Channel,
    ) -> CachedRpcChannel {
        let lane = novarocks_rpc_transport::rpc_lane::RpcLane::coordinator(slot.key.lane);
        self.begin_dial(slot)
            .unwrap()
            .publish(RpcLaneChannel::new(channel, lane, None))
            .unwrap()
    }

    /// The live connections currently cached for `key`.
    #[cfg(test)]
    pub(super) fn cached_connections(&self, key: &RpcChannelKey) -> usize {
        self.channels.lock().pools.get(key).map_or(0, |pool| {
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
    pub fn discard_heartbeat_response_channel(&self, acquired: &CachedRpcChannel) -> bool {
        self.remove_channel_if_current(acquired, false)
    }

    fn remove_channel_if_current(&self, acquired: &CachedRpcChannel, retire: bool) -> bool {
        let mut channels = self.channels.lock();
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
        let retired = self
            .channels
            .lock()
            .remove_matching(|key| &key.endpoint == endpoint, true);
        drop(retired);
        self.rpc_ready.notify_waiters();
    }

    pub fn invalidate_peer(&self, peer: WorkerProcessId) {
        self.invalidate_pools(&RpcChannelPeer::Process(peer));
    }

    /// An active registration supplies the only physical LifecycleControl
    /// pool at its address. Exact-process callers still send their original
    /// process fences; sharing the socket does not supply identity evidence.
    pub fn register_heartbeat_channel(
        &self,
        endpoint: &RpcEndpoint,
        generation: &HeartbeatChannelGeneration,
    ) {
        let retired = {
            let mut channels = self.channels.lock();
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
            .registered_heartbeat_channel(endpoint)
            .cloned()
    }

    /// Expiration drops cache and heartbeat authority. An already acquired
    /// exact control call retains its original physical channel until real
    /// exit. On replacement the old exact calls also observe retirement.
    pub fn invalidate_heartbeat_channel(
        &self,
        generation: HeartbeatChannelGeneration,
        retire_ready_connections: bool,
    ) {
        let retired = {
            let mut channels = self.channels.lock();
            generation.retire();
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
            .remove_matching(|key| &key.peer == peer, true);
        drop(retired);
        self.rpc_ready.notify_waiters();
    }
    /// Original cache generation events. A hint never grants a position.
    pub(crate) fn rpc_ready_notified(&self) -> tokio::sync::futures::OwnedNotified {
        Arc::clone(&self.rpc_ready).notified_owned()
    }
}

#[cfg(novarocks_dev_controls)]
impl WorkerCalls {
    pub fn cached_channel_for_test(&self, slot: &RpcChannelSlot) -> Option<CachedRpcChannel> {
        self.cached_channel(slot)
    }
}

#[cfg(novarocks_dev_controls)]
impl CachedRpcChannel {
    pub fn probe_usage(&self) -> (usize, usize) {
        (
            self.channel().stream_limit(),
            self.channel().available_streams(),
        )
    }
    pub fn channel_for_test(&self) -> &RpcLaneChannel {
        self.channel()
    }
}

#[cfg(test)]
mod tests;

mod subscription;
pub(super) use subscription::SubscriptionRoute;
