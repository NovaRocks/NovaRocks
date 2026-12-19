//! Narrow FE-to-BE RPC transport adapters.

use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use super::data_runtime::RpcDialReservation;
use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
use tokio::time::Instant as DialDeadline;
use tonic::Request;
use tonic::service::interceptor::InterceptedService;

use novarocks_cluster_types::NodeVersion;
use novarocks_cluster_types::{RpcEndpoint, WorkerProcessId};
use novarocks_execution_types::RuntimeEndpoint;
use novarocks_execution_types::WorkerProcessDescriptor as FrozenBackendDescriptor;
use novarocks_rpc_codec::catalog::{
    PruneCatalogsOutcome, PruneCatalogsRequest, PruneCatalogsResponse,
};
use novarocks_rpc_codec::membership::{WorkerProcessDescriptor, parse_reported_state};
use novarocks_rpc_codec::rpc::{RpcEndpointDomain, RpcMethod, RpcTrafficClass};
use novarocks_rpc_trust::RpcClientAuthInterceptor;

use super::data_runtime::{
    CachedRpcChannel, HeartbeatChannelGeneration, RpcChannelKey, RpcChannelPeer, WorkerCalls,
};
use novarocks_rpc_transport::generated::worker_service_client::WorkerServiceClient;
use novarocks_rpc_transport::rpc_lane::{RpcLane, RpcLaneChannel, configure_rpc_endpoint};

mod catalog_manifest;
#[cfg(test)]
mod cold_dial;
mod dispatch;
mod memory_info;

pub use catalog_manifest::fetch_catalog_manifest_page;
pub use memory_info::{MemoryInfoError, get_memory_info};

/// One best-effort response from a Backend catalog reachability prune.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogPruneSendOutcome {
    Accepted,
    Rejected { safe_detail: String },
}

/// Sends one already-validated complete reachable-catalog snapshot to a live
/// Backend. This has no query lifecycle side effect: callers record failure
/// and retry on a later periodic round.
pub fn prune_catalogs(
    data_runtime: &WorkerCalls,
    endpoint: RuntimeEndpoint,
    peer: WorkerProcessId,
    request: &PruneCatalogsRequest,
    timeout: Duration,
) -> Result<CatalogPruneSendOutcome, String> {
    let client = Client::for_endpoint(
        endpoint.rpc_endpoint().clone(),
        RpcEndpointDomain::WorkerData,
        peer,
        data_runtime.clone(),
    );
    let response = data_runtime.block_on(async {
        tokio::time::timeout(timeout, async {
            let mut grpc = client.grpc(RpcMethod::PruneCatalogs).await?;
            grpc.prune_catalogs(Request::new(request.as_proto().clone()))
                .await
                .map(|response| response.into_inner())
                .map_err(|error| format!("prune_catalogs rpc failed: {error}"))
        })
        .await
        .map_err(|_| "prune_catalogs rpc deadline exceeded".to_string())?
    })??;
    match PruneCatalogsResponse::parse(response)
        .map_err(|error| format!("Backend returned an invalid PruneCatalogs response: {error}"))?
        .outcome()
    {
        PruneCatalogsOutcome::Accepted => Ok(CatalogPruneSendOutcome::Accepted),
        PruneCatalogsOutcome::Rejected { safe_detail } => {
            Ok(CatalogPruneSendOutcome::Rejected { safe_detail })
        }
    }
}

/// Every call takes one of its lane connection's stream positions before it
/// reaches Tonic, and the response body holds it until the body ends or is
/// dropped.
pub(crate) type AuthenticatedWorkerServiceClient =
    WorkerServiceClient<InterceptedService<RpcLaneChannel, RpcClientAuthInterceptor>>;

/// The Root-only client keeps the original authenticated ResultData channel.
pub(super) type AuthenticatedRootResultGrpc =
    tonic::client::Grpc<InterceptedService<RpcLaneChannel, RpcClientAuthInterceptor>>;

#[cfg(novarocks_dev_controls)]
pub type AuthenticatedOperationTestGrpc =
    tonic::client::Grpc<InterceptedService<RpcLaneChannel, RpcClientAuthInterceptor>>;

/// A RPC channel either fails before an outbound connection is attempted,
/// or while that connection is being established.  TaskUpdate must preserve
/// that distinction: the latter has an unknown remote outcome, while the
/// former cannot be repaired by resending an immutable request.
#[derive(Clone, Debug)]
pub enum ChannelAcquisitionError {
    Fatal(String),
    LocalInternal(String),
    RetryableNetwork(ChannelEstablishmentFailure),
}

impl ChannelAcquisitionError {
    /// Only deterministic construction errors reject the original Apply.
    /// Connection failure leaves this send unused, independent of prior sends.
    pub fn apply_rejection(&self) -> Option<novarocks_coordination_types::OperationDispatchResult> {
        match self {
            Self::Fatal(_) => {
                Some(novarocks_coordination_types::OperationDispatchResult::NonWorkerRejected)
            }
            Self::RetryableNetwork(_) | Self::LocalInternal(_) => None,
        }
    }
    pub fn fatal(detail: impl Into<String>) -> Self {
        Self::Fatal(detail.into())
    }

    pub fn retryable_network(detail: impl Into<String>) -> Self {
        Self::RetryableNetwork(ChannelEstablishmentFailure {
            detail: detail.into(),
            connection_lost: false,
        })
    }
}

impl std::fmt::Display for ChannelAcquisitionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Fatal(detail) | Self::LocalInternal(detail) => formatter.write_str(detail),
            Self::RetryableNetwork(error) => formatter.write_str(&error.detail),
        }
    }
}

impl std::error::Error for ChannelAcquisitionError {}

/// Establishment may fail in a local admission/cache owner without observing a
/// broken backend connection. Keep that distinction before rendering text.
#[derive(Clone, Debug)]
pub struct ChannelEstablishmentFailure {
    detail: String,
    connection_lost: bool,
}
impl ChannelAcquisitionError {
    pub fn observed_connection_loss(&self) -> bool {
        matches!(self, Self::RetryableNetwork(error) if error.connection_lost)
    }
    fn failed_connection(error: tonic::transport::Error) -> Self {
        Self::RetryableNetwork(ChannelEstablishmentFailure {
            connection_lost: is_observed_connection_loss(&error),
            detail: format!("connect RPC endpoint failed: {error}"),
        })
    }
}

/// Inspect original typed transport evidence only. A local timeout, a closed
/// admission gate, a TLS refusal or a source-less RPC status supplies no such
/// evidence. The bounded walk protects diagnostics from a pathological chain.
fn observed_dial_loss(failure: &novarocks_rpc_trust::RpcConnectFailure) -> bool {
    // DNS/configuration/TLS phases retain their own cause. In particular, an
    // EOF during certificate negotiation is not a failed Task process.
    match failure {
        novarocks_rpc_trust::RpcConnectFailure::Unreachable(error) => observed_io_loss(error),
        novarocks_rpc_trust::RpcConnectFailure::Resolution(_)
        | novarocks_rpc_trust::RpcConnectFailure::Handshake(_)
        | novarocks_rpc_trust::RpcConnectFailure::UnverifiableServerName => false,
    }
}
fn observed_io_loss(error: &std::io::Error) -> bool {
    // io::Error::source may skip the custom payload itself. Inspect that
    // original phase-bearing owner before following a child error.
    if let Some(failure) = error
        .get_ref()
        .and_then(|source| source.downcast_ref::<novarocks_rpc_trust::RpcConnectFailure>())
    {
        return match failure {
            novarocks_rpc_trust::RpcConnectFailure::Unreachable(error) => matches!(
                error.kind(),
                std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::NotConnected
            ),
            _ => false,
        };
    }
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::NotConnected
    )
}
pub(crate) fn is_observed_connection_loss(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    for _ in 0..16 {
        let Some(error) = current else {
            break;
        };
        if let Some(failure) = error.downcast_ref::<novarocks_rpc_trust::RpcConnectFailure>() {
            return observed_dial_loss(failure);
        }
        if let Some(error) = error.downcast_ref::<std::io::Error>() {
            if error
                .get_ref()
                .is_some_and(|source| source.is::<novarocks_rpc_trust::RpcConnectFailure>())
            {
                return observed_io_loss(error);
            }
            if observed_io_loss(error) {
                return true;
            }
        }
        if let Some(error) = error.downcast_ref::<h2::Error>() {
            // Locked h2 keeps IO in get_io rather than Error::source.
            if let Some(error) = error.get_io() {
                return observed_io_loss(error);
            }
            if error.is_remote()
                && error.is_go_away()
                && error.reason() == Some(h2::Reason::NO_ERROR)
            {
                return true;
            }
        }
        current = error.source();
    }
    false
}

#[derive(Clone)]
enum FrozenClientEndpoints {
    Backend {
        roster: Arc<[FrozenBackendDescriptor]>,
        index: usize,
    },
    Single {
        endpoint: RpcEndpoint,
        domain: RpcEndpointDomain,
        peer: WorkerProcessId,
    },
}

#[derive(Clone)]
pub struct Client {
    endpoints: FrozenClientEndpoints,
    data_runtime: WorkerCalls,
}

pub fn method_message_limits(
    limits: novarocks_rpc_codec::TransportMessageLimits,
    method: RpcMethod,
) -> (usize, usize) {
    let control = method.contract().traffic
        == RpcTrafficClass::Coordinator(
            novarocks_rpc_codec::rpc::CoordinatorRpcLane::LifecycleControl,
        );
    (
        limits.request_max_bytes(control),
        limits.response_max_bytes(control),
    )
}

pub fn apply_response_limit(
    limits: novarocks_rpc_codec::TransportMessageLimits,
    method: RpcMethod,
) -> std::num::NonZeroU64 {
    let (_, response_max_bytes) = method_message_limits(limits, method);
    std::num::NonZeroU64::try_from(response_max_bytes as u64)
        .expect("validated gRPC response limit is nonzero")
}

pub fn apply_operations_max_bytes(
    limits: novarocks_rpc_codec::TransportMessageLimits,
    method: RpcMethod,
) -> Option<usize> {
    let (request_max, _) = method_message_limits(limits, method);
    request_max.checked_sub(
        novarocks_rpc_codec::operation::wire_size::apply_response_limit_size(apply_response_limit(
            limits, method,
        )),
    )
}

impl Client {
    #[cfg(novarocks_dev_controls)]
    pub fn observation_probe(&self) -> Self {
        let mut client = self.clone();
        client.data_runtime.control_rpc = None;
        client
    }
    #[cfg(novarocks_dev_controls)]
    pub fn retire_short_probe_channel(&self) -> Result<(), String> {
        let key = self
            .channel_key(RpcMethod::GetFinalTaskInfo)
            .map_err(|error| error.to_string())?;
        let slot = self.data_runtime.select_slot(&key)?;
        if let Some(current) = self.data_runtime.cached_channel(&slot)
            && !self.data_runtime.invalidate_channel_if_current(&current)
        {
            return Err("short channel changed during fixture setup".into());
        }
        Ok(())
    }
    /// Read-only original cache/generation progress. This observes
    /// no pool or authority other than the original selected role runtime.
    pub fn original_ready_notified(&self) -> tokio::sync::futures::OwnedNotified {
        self.data_runtime.rpc_ready_notified()
    }

    #[cfg(test)]
    pub(crate) fn for_backend(
        descriptor: FrozenBackendDescriptor,
        data_runtime: WorkerCalls,
    ) -> Self {
        Self::for_backend_in(Arc::from([descriptor]), 0, data_runtime)
    }

    /// Select one descriptor from the actual frozen RPC manifest roster.
    /// Cloning a Client retains the same address and backing.
    pub fn for_backend_in(
        roster: Arc<[FrozenBackendDescriptor]>,
        index: usize,
        data_runtime: WorkerCalls,
    ) -> Self {
        assert!(index < roster.len());
        Self {
            endpoints: FrozenClientEndpoints::Backend { roster, index },
            data_runtime,
        }
    }

    pub(super) fn for_endpoint(
        endpoint: RpcEndpoint,
        domain: RpcEndpointDomain,
        peer: WorkerProcessId,
        data_runtime: WorkerCalls,
    ) -> Self {
        Self {
            endpoints: FrozenClientEndpoints::Single {
                endpoint,
                domain,
                peer,
            },
            data_runtime,
        }
    }

    fn endpoint_for(&self, method: RpcMethod) -> Result<&RpcEndpoint, ChannelAcquisitionError> {
        let domain = method.contract().endpoint;
        match &self.endpoints {
            FrozenClientEndpoints::Backend { roster, index } => match domain {
                RpcEndpointDomain::WorkerData => Ok(roster[*index].endpoint().rpc_endpoint()),
                RpcEndpointDomain::WorkerControl => {
                    Ok(roster[*index].control_endpoint().rpc_endpoint())
                }
            },
            FrozenClientEndpoints::Single {
                endpoint,
                domain: frozen_domain,
                ..
            } if *frozen_domain == domain => Ok(endpoint),
            FrozenClientEndpoints::Single { .. } => Err(ChannelAcquisitionError::fatal(
                "RPC method conflicts with the frozen endpoint domain",
            )),
        }
    }

    fn channel_key(&self, method: RpcMethod) -> Result<RpcChannelKey, ChannelAcquisitionError> {
        if method == RpcMethod::Heartbeat {
            return Err(ChannelAcquisitionError::fatal(
                "heartbeat requires a registration channel",
            ));
        }
        let RpcTrafficClass::Coordinator(lane) = method.contract().traffic else {
            return Err(ChannelAcquisitionError::fatal(
                "method is not a Coordinator RPC lane",
            ));
        };
        let endpoint = self.endpoint_for(method)?.clone();
        let registered = if lane == novarocks_rpc_codec::rpc::CoordinatorRpcLane::LifecycleControl {
            self.data_runtime.registered_heartbeat_channel(&endpoint)
        } else {
            None
        };
        Ok(RpcChannelKey {
            short_read: matches!(
                method,
                RpcMethod::FetchTaskDynamicFilters
                    | RpcMethod::GetFinalTaskInfo
                    | RpcMethod::GetFinalNodeExecutionInfo
            ),
            endpoint,
            peer: registered
                .map(RpcChannelPeer::Heartbeat)
                .unwrap_or_else(|| self.worker_process_id().into()),
            lane,
        })
    }

    pub fn matches_backend(&self, original: WorkerProcessId) -> bool {
        self.worker_process_id() == original
    }

    pub fn worker_process_id(&self) -> WorkerProcessId {
        match &self.endpoints {
            FrozenClientEndpoints::Backend { roster, index } => roster[*index].process_id(),
            FrozenClientEndpoints::Single { peer, .. } => *peer,
        }
    }

    async fn grpc(&self, method: RpcMethod) -> Result<AuthenticatedWorkerServiceClient, String> {
        self.grpc_with_channel_error(method)
            .await
            .map_err(|error| error.to_string())
    }

    pub(super) async fn grpc_with_channel_error(
        &self,
        method: RpcMethod,
    ) -> Result<AuthenticatedWorkerServiceClient, ChannelAcquisitionError> {
        self.grpc_with_channel_identity(method)
            .await
            .map(|(grpc, _)| grpc)
    }

    pub fn method_message_limits(&self, method: RpcMethod) -> (usize, usize) {
        method_message_limits(self.data_runtime.task_message_limits(), method)
    }

    /// Wire fixtures retain their original request facts on the same Codec
    /// as production. This supplies no production source-free submission path.
    #[cfg(novarocks_dev_controls)]
    pub async fn operation_grpc_with_channel_identity_for_test(
        &self,
        method: RpcMethod,
    ) -> Result<(AuthenticatedOperationTestGrpc, CachedRpcChannel), ChannelAcquisitionError> {
        let acquired = channel(&self.data_runtime, self.channel_key(method)?).await?;
        let grpc = tonic::client::Grpc::new(InterceptedService::new(
            acquired.channel().clone(),
            RpcClientAuthInterceptor::new(self.data_runtime.rpc_trust().as_ref().clone()),
        ))
        .max_encoding_message_size(self.method_message_limits(method).0)
        .max_decoding_message_size(self.method_message_limits(method).1);
        Ok((grpc, acquired))
    }

    pub(super) async fn grpc_with_channel_identity(
        &self,
        method: RpcMethod,
    ) -> Result<(AuthenticatedWorkerServiceClient, CachedRpcChannel), ChannelAcquisitionError> {
        self.grpc_with_channel_identity_until(method, None).await
    }

    async fn grpc_with_channel_identity_until(
        &self,
        method: RpcMethod,
        deadline: Option<DialDeadline>,
    ) -> Result<(AuthenticatedWorkerServiceClient, CachedRpcChannel), ChannelAcquisitionError> {
        let acquired =
            channel_until(&self.data_runtime, self.channel_key(method)?, deadline).await?;
        let grpc = WorkerServiceClient::with_interceptor(
            acquired.channel().clone(),
            RpcClientAuthInterceptor::new(self.data_runtime.rpc_trust().as_ref().clone()),
        )
        .max_encoding_message_size(self.method_message_limits(method).0)
        .max_decoding_message_size(self.method_message_limits(method).1);
        Ok((grpc, acquired))
    }

    /// Acquire the same cached channel identity as generated RPC calls.
    /// The caller supplies the Root codec and retains its original window.
    pub(super) async fn root_result_grpc_with_channel_identity(
        &self,
    ) -> Result<(AuthenticatedRootResultGrpc, CachedRpcChannel), ChannelAcquisitionError> {
        let method = RpcMethod::FetchRootResult;
        let acquired = channel(&self.data_runtime, self.channel_key(method)?).await?;
        let service = InterceptedService::new(
            acquired.channel().clone(),
            RpcClientAuthInterceptor::new(self.data_runtime.rpc_trust().as_ref().clone()),
        );
        let grpc = tonic::client::Grpc::new(service)
            .max_encoding_message_size(super::root_result_codec::ROOT_REQUEST_MAX_BYTES)
            .max_decoding_message_size(super::root_result_codec::ROOT_RESPONSE_MAX_BYTES);
        Ok((grpc, acquired))
    }

    pub fn invalidate_channel_if_current(
        &self,
        method: RpcMethod,
        acquired: &CachedRpcChannel,
    ) -> bool {
        self.channel_key(method).is_ok_and(|key| {
            key == acquired.slot().key && self.data_runtime.invalidate_channel_if_current(acquired)
        })
    }
}

/// Keep the same network future across unrelated cache notifications.
/// Close and invalidation also wake a leader waiting for a handshake.
async fn await_current_dial(
    reservation: &super::data_runtime::RpcDialReservation,
    dial: impl std::future::Future<Output = Result<tonic::transport::Channel, ChannelAcquisitionError>>,
) -> Result<tonic::transport::Channel, ChannelAcquisitionError> {
    tokio::pin!(dial);
    loop {
        let changed = reservation.data_runtime().rpc_ready_notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if reservation.is_retired() {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC generation retired while dialing",
            ));
        }
        tokio::select! {
            biased;
            _ = &mut changed => continue,
            result = &mut dial => return result,
        }
    }
}

/// One of `key`'s geometry-sized connections, chosen in rotation. Each
/// connection has its own single-flight dial generation.
// Design: ADR-0328 (docs/adr/ADR-0328-isolate-frontend-control-sends-and-observation-connections.md)
async fn channel(
    data_runtime: &WorkerCalls,
    key: RpcChannelKey,
) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
    channel_until(data_runtime, key, None).await
}

async fn channel_until(
    data_runtime: &WorkerCalls,
    key: RpcChannelKey,
    deadline: Option<DialDeadline>,
) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
    if deadline.is_some_and(|at| DialDeadline::now() >= at) {
        return Err(ChannelAcquisitionError::retryable_network(
            "RPC expired before channel selection",
        ));
    }
    let slot = data_runtime
        .select_slot(&key)
        .map_err(ChannelAcquisitionError::retryable_network)?;
    if let Some(channel) = data_runtime.cached_channel(&slot) {
        return Ok(channel);
    }
    let reservation = data_runtime
        .begin_dial(slot)
        .map_err(ChannelAcquisitionError::retryable_network)?;
    acquire_dial(data_runtime, key, reservation, deadline).await
}

async fn acquire_dial(
    data_runtime: &WorkerCalls,
    key: RpcChannelKey,
    mut reservation: RpcDialReservation,
    deadline: Option<DialDeadline>,
) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
    while !reservation.is_leader() {
        let changed = data_runtime.rpc_ready_notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if deadline.is_some_and(|at| DialDeadline::now() >= at) {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC expired waiting for dial",
            ));
        }
        match reservation.ready_channel() {
            Ok(Some(channel)) => return Ok(channel),
            Ok(None) => changed.await,
            Err(error) => {
                let Some(next) = reservation.reselect_after_withdrawal(deadline)? else {
                    return Err(error);
                };
                reservation = next;
            }
        }
    }
    if key.lane == CoordinatorRpcLane::LifecycleControl {
        // No await between election and transfer. The receiver stays in
        // this future, so dropping the waiter wakes even a stalled dial.
        let (interest, waiter) = tokio::sync::oneshot::channel();
        let task =
            data_runtime
                .control
                .spawn_dial(control_dial(reservation, key, deadline, interest));
        let result = task.await;
        drop(waiter);
        return result.map_err(|_| {
            ChannelAcquisitionError::LocalInternal("control dial task stopped".into())
        })?;
    }
    let result = dial(&reservation, key).await;
    reservation.finish(result, None)
}

// Design: ADR-0354 (docs/adr/ADR-0354-supervise-role-coordination-separately-from-query-execution.md)
async fn control_dial(
    mut reservation: RpcDialReservation,
    key: RpcChannelKey,
    deadline: Option<DialDeadline>,
    mut interest: tokio::sync::oneshot::Sender<()>,
) -> Result<CachedRpcChannel, ChannelAcquisitionError> {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;
    // The reservation outlives the caught future. A panic must settle
    // followers here, even if the original caller is never polled again.
    let attempt = async {
        let expired = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = interest.closed() => Err(ChannelAcquisitionError::retryable_network("control dial caller withdrew")),
            _ = expired => Err(ChannelAcquisitionError::retryable_network("control dial expired")),
            result = dial(&reservation, key) => result,
        }
    };
    match AssertUnwindSafe(attempt).catch_unwind().await {
        Ok(result) => reservation.finish(result, Some((&interest, deadline))),
        Err(_panic) => reservation.finish(
            Err(ChannelAcquisitionError::LocalInternal(
                "control dial task panicked".into(),
            )),
            None,
        ),
    }
}

async fn dial(
    reservation: &RpcDialReservation,
    key: RpcChannelKey,
) -> Result<RpcLaneChannel, ChannelAcquisitionError> {
    let data_runtime = reservation.data_runtime();
    #[cfg(test)]
    if key.lane == CoordinatorRpcLane::LifecycleControl
        && let Some(before) = data_runtime.before_control_dial
    {
        before();
    }
    #[cfg(novarocks_dev_controls)]
    if key.short_read
        && let RpcChannelPeer::Process(peer) = key.peer
        && let Some(control) = &data_runtime.control_rpc
        && let Some(execution) = data_runtime.observation_execution
    {
        control.before_dial(execution, peer).await;
    }
    let endpoint = key.endpoint.clone();
    // The URI only provides Tonic's HTTP/2 origin. The connector below owns
    // the actual TCP/TLS dial using the typed endpoint, after the Coordinator's
    // dial admission; this never creates a bare h2c client factory.
    let origin = format!("http://{endpoint}");
    let connector = data_runtime
        .rpc_transport()
        .connector_for(endpoint.clone())
        .map_err(|error| {
            ChannelAcquisitionError::fatal(format!(
                "construct RPC endpoint connector failed: {error}"
            ))
        })?;
    let endpoint = configure_rpc_endpoint(
        tonic::transport::Endpoint::from_shared(origin).map_err(|error| {
            ChannelAcquisitionError::fatal(format!("construct RPC client origin failed: {error}"))
        })?,
    )
    .timeout(Duration::from_secs(600));
    let endpoint = if key.lane == CoordinatorRpcLane::LifecycleControl {
        let control = data_runtime.control.clone();
        endpoint.executor(novarocks_rpc_transport::rpc_lane::RpcChannelExecutor(
            move |driver| control.drive(driver),
        ))
    } else {
        endpoint
    };
    let subscription =
        key.lane == novarocks_rpc_codec::rpc::CoordinatorRpcLane::Observation && !key.short_read;
    #[cfg(novarocks_dev_controls)]
    let probe = subscription
        && data_runtime
            .subscription_scope
            .as_ref()
            .is_some_and(|scope| scope.is_active());
    let endpoint = if subscription {
        use novarocks_rpc_codec::rpc::{
            SUBSCRIPTION_KEEPALIVE_INTERVAL, SUBSCRIPTION_KEEPALIVE_TIMEOUT,
        };
        let times = (
            SUBSCRIPTION_KEEPALIVE_INTERVAL,
            SUBSCRIPTION_KEEPALIVE_TIMEOUT,
        );
        #[cfg(novarocks_dev_controls)]
        let times = if probe {
            (Duration::from_secs(1), Duration::from_secs(1))
        } else {
            times
        };
        endpoint
            .http2_keep_alive_interval(times.0)
            .keep_alive_timeout(times.1)
    } else {
        endpoint
    };
    let created = await_current_dial(reservation, async {
        let holder = data_runtime
            .transport_admission()
            .try_reserve_coordinator_dial(key.lane)
            .map_err(|error| {
                ChannelAcquisitionError::retryable_network(format!(
                    "RPC dial admission failed: {error}"
                ))
            })?;
        if reservation.is_retired() {
            return Err(ChannelAcquisitionError::retryable_network(
                "RPC generation retired before connecting",
            ));
        }
        endpoint
            .connect_with_connector(holder.into_connector(connector))
            .await
            .map_err(ChannelAcquisitionError::failed_connection)
    })
    .await?;
    // One Channel is one connection; its stream positions live with it.
    let bind = |created| {
        #[cfg(novarocks_dev_controls)]
        if probe {
            return RpcLaneChannel::for_subscription_probe(
                created,
                data_runtime.transport_admission(),
            );
        }
        RpcLaneChannel::new(
            created,
            RpcLane::coordinator(key.lane),
            Some(data_runtime.transport_admission()),
        )
    };
    Ok(bind(created))
}

// A failed or cancelled pull must not leave a reconnecting old-process
// channel in the current Control cache. This
// retires only the acquired cache generation; topology and attempt verdicts
// remain with their existing owners.
pub(super) struct RpcChannelAttempt<'a> {
    client: &'a Client,
    acquired: CachedRpcChannel,
    method: RpcMethod,
    rpc_completed: bool,
}

impl<'a> RpcChannelAttempt<'a> {
    pub(super) fn new(client: &'a Client, method: RpcMethod, acquired: CachedRpcChannel) -> Self {
        Self {
            client,
            method,
            acquired,
            rpc_completed: false,
        }
    }
    pub(super) fn rpc_completed(&mut self) {
        self.rpc_completed = true;
    }
}

impl Drop for RpcChannelAttempt<'_> {
    fn drop(&mut self) {
        if !self.rpc_completed {
            self.client
                .invalidate_channel_if_current(self.method, &self.acquired);
        }
    }
}

#[derive(Debug)]
pub enum HeartbeatError {
    LocalInternal(String),
    Failed(String),
}

impl From<ChannelAcquisitionError> for HeartbeatError {
    fn from(error: ChannelAcquisitionError) -> Self {
        match error {
            ChannelAcquisitionError::LocalInternal(detail) => Self::LocalInternal(detail),
            other => Self::Failed(other.to_string()),
        }
    }
}

pub struct HeartbeatReply {
    pub descriptor: FrozenBackendDescriptor,
    pub reported_state: novarocks_execution_types::WorkerReportedState,
    pub num_cores: u32,
    pub now_ms: i64,
    pub channel: Option<CachedRpcChannel>,
}
pub async fn heartbeat(
    data_runtime: &WorkerCalls,
    endpoint: RpcEndpoint,
    generation: HeartbeatChannelGeneration,
    timeout: Duration,
    local_version: &NodeVersion,
    require_catalog_manifest: bool,
) -> Result<HeartbeatReply, HeartbeatError> {
    let deadline = DialDeadline::now()
        .checked_add(timeout)
        .ok_or_else(|| HeartbeatError::LocalInternal("heartbeat deadline overflow".into()))?;
    let expired =
        || HeartbeatError::Failed(format!("heartbeat did not complete within {timeout:?}"));
    let result = tokio::time::timeout_at(deadline, async {
        let method = RpcMethod::Heartbeat;
        let RpcTrafficClass::Coordinator(lane) = method.contract().traffic else {
            unreachable!("heartbeat has a Coordinator RPC lane");
        };
        let acquired = channel_until(
            data_runtime,
            RpcChannelKey {
                short_read: false,
                endpoint: endpoint.clone(),
                peer: RpcChannelPeer::Heartbeat(generation),
                lane,
            },
            Some(deadline),
        )
        .await?;
        if DialDeadline::now() >= deadline {
            return Err(expired());
        }
        let mut attempt = HeartbeatRpcAttempt {
            data_runtime,
            acquired,
            completed: false,
        };
        let response = attempt
            .send(deadline)
            .await
            .map_err(HeartbeatError::Failed)?;

        let mut reply = decode_heartbeat(response, local_version, require_catalog_manifest)
            .map_err(HeartbeatError::Failed)?;
        reply.channel = {
            let descriptor = &reply.descriptor;
            attempt.completed = descriptor.control_endpoint().rpc_endpoint() == &endpoint
                && descriptor.deployment_id() == data_runtime.rpc_trust().deployment_id().as_str();

            attempt.completed.then(|| attempt.acquired.clone())
        };
        Ok(reply)
    })
    .await;
    if DialDeadline::now() >= deadline {
        return Err(expired());
    }
    result.map_err(|_| expired())?
}

fn decode_heartbeat(
    response: novarocks_proto::novarocks::HeartbeatResponse,
    local_version: &NodeVersion,
    require_catalog_manifest: bool,
) -> Result<HeartbeatReply, String> {
    let reported_state =
        parse_reported_state(response.reported_state).map_err(|error| error.to_string())?;
    let raw_descriptor = response
        .descriptor
        .ok_or_else(|| "heartbeat response missing descriptor".to_string())?;
    let descriptor = WorkerProcessDescriptor::decode_for_heartbeat(
        &raw_descriptor,
        local_version,
        require_catalog_manifest,
    )
    .map_err(|error| error.to_string())?;
    Ok(HeartbeatReply {
        channel: None,
        descriptor,
        reported_state,
        num_cores: response.num_cores,
        now_ms: now_millis(),
    })
}

struct HeartbeatRpcAttempt<'a> {
    data_runtime: &'a WorkerCalls,
    acquired: CachedRpcChannel,
    completed: bool,
}

impl HeartbeatRpcAttempt<'_> {
    async fn send(
        &self,
        deadline: DialDeadline,
    ) -> Result<novarocks_proto::novarocks::HeartbeatResponse, String> {
        if self.acquired.is_heartbeat_retired() {
            return Err("heartbeat channel generation was retired".into());
        }
        let limits = self.data_runtime.task_message_limits();
        let mut request = Request::new(novarocks_proto::novarocks::HeartbeatRequest {});
        request.set_timeout(deadline.saturating_duration_since(DialDeadline::now()));
        let response = WorkerServiceClient::with_interceptor(
            self.acquired.channel().clone(),
            RpcClientAuthInterceptor::new(self.data_runtime.rpc_trust().as_ref().clone()),
        )
        .max_encoding_message_size(limits.request_max_bytes(true))
        .max_decoding_message_size(limits.response_max_bytes(true))
        .heartbeat(request)
        .await
        .map_err(|error| format!("heartbeat rpc failed: {error}"))?;
        Ok(response.into_inner())
    }
}

impl Drop for HeartbeatRpcAttempt<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.data_runtime
                .invalidate_channel_if_current(&self.acquired);
        }
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|value| value.as_millis().try_into().unwrap_or(i64::MAX))
        .unwrap_or(0)
}

#[cfg(novarocks_dev_controls)]
impl Client {
    pub fn endpoint_for_test(
        endpoint: RpcEndpoint,
        domain: RpcEndpointDomain,
        peer: WorkerProcessId,
        runtime: WorkerCalls,
    ) -> Self {
        Self::for_endpoint(endpoint, domain, peer, runtime)
    }

    pub fn cached_control_for_test(&self) -> Option<CachedRpcChannel> {
        let key = self.channel_key(RpcMethod::GetMemoryInfo).ok()?;
        let slot = self.data_runtime.select_slot(&key).ok()?;
        self.data_runtime.cached_channel(&slot)
    }

    pub async fn grpc_with_channel_identity_for_test(
        &self,
        method: RpcMethod,
    ) -> Result<(AuthenticatedWorkerServiceClient, CachedRpcChannel), ChannelAcquisitionError> {
        self.grpc_with_channel_identity(method).await
    }
    pub async fn grpc_with_channel_error_for_test(
        &self,
        method: RpcMethod,
    ) -> Result<AuthenticatedWorkerServiceClient, ChannelAcquisitionError> {
        self.grpc_with_channel_error(method).await
    }
    pub async fn root_result_grpc_with_channel_identity_for_test(
        &self,
    ) -> Result<(AuthenticatedRootResultGrpc, CachedRpcChannel), ChannelAcquisitionError> {
        self.root_result_grpc_with_channel_identity().await
    }
}

#[cfg(test)]
mod routing_tests {
    use super::*;

    #[tokio::test]
    async fn frozen_method_manifest_selects_exact_endpoints_and_refuses_other_domains() {
        let descriptor = FrozenBackendDescriptor::try_new(
            novarocks_cluster_types::testkit::worker_process_id(),
            RuntimeEndpoint::new("data.test.invalid", 19060).unwrap(),
            RuntimeEndpoint::new("control.test.invalid", 19061).unwrap(),
            "routing-test",
            "routing-test",
            NodeVersion::try_new("novarocks-00000071").unwrap(),
            Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-east").unwrap()),
        )
        .unwrap();
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let client = Client::for_backend(descriptor.clone(), runtime.clone());
        for method in [
            RpcMethod::ApplyTaskOperations,
            RpcMethod::FetchRootResult,
            RpcMethod::SubscribeTaskStatus,
            RpcMethod::FetchTaskDynamicFilters,
            RpcMethod::GetFinalTaskInfo,
            RpcMethod::PruneCatalogs,
        ] {
            assert_eq!(
                client.endpoint_for(method).unwrap(),
                descriptor.endpoint().rpc_endpoint()
            );
        }
        for method in [RpcMethod::ApplyTaskControlOperations, RpcMethod::Heartbeat] {
            assert_eq!(
                client.endpoint_for(method).unwrap(),
                descriptor.control_endpoint().rpc_endpoint()
            );
        }
        let only_data = Client::for_endpoint(
            descriptor.endpoint().rpc_endpoint().clone(),
            RpcEndpointDomain::WorkerData,
            descriptor.process_id(),
            runtime,
        );
        assert!(matches!(
            only_data
                .grpc_with_channel_error(RpcMethod::Heartbeat)
                .await,
            Err(ChannelAcquisitionError::Fatal(_))
        ));
    }
    #[tokio::test]
    async fn exact_process_pools_isolate_short_reads_and_share_control() {
        let descriptor = FrozenBackendDescriptor::try_new(
            novarocks_cluster_types::testkit::worker_process_id(),
            RuntimeEndpoint::new("data.test.invalid", 19060).unwrap(),
            RuntimeEndpoint::new("control.test.invalid", 19061).unwrap(),
            "lane-test",
            "lane-test",
            NodeVersion::try_new("novarocks-00000071").unwrap(),
            Some(novarocks_cluster_types::InstallationNodeId::try_new("worker-east").unwrap()),
        )
        .unwrap();
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let client = Client::for_backend(descriptor.clone(), runtime.clone());
        let control = client
            .channel_key(RpcMethod::ApplyTaskControlOperations)
            .unwrap();
        assert_eq!(
            control,
            client
                .channel_key(RpcMethod::FetchCatalogManifestPage)
                .unwrap()
        );
        assert!(client.channel_key(RpcMethod::Heartbeat).is_err());
        let observation = client.channel_key(RpcMethod::SubscribeTaskStatus).unwrap();
        let short = client
            .channel_key(RpcMethod::FetchTaskDynamicFilters)
            .unwrap();
        assert_ne!(observation, short);
        assert_eq!(observation.lane, short.lane);
        assert_eq!(
            short,
            client.channel_key(RpcMethod::GetFinalTaskInfo).unwrap()
        );
        let submission = client.channel_key(RpcMethod::ApplyTaskOperations).unwrap();
        assert_eq!(
            submission,
            client.channel_key(RpcMethod::PruneCatalogs).unwrap()
        );
        assert_ne!(observation, submission);
        assert_ne!(
            observation,
            client.channel_key(RpcMethod::FetchRootResult).unwrap()
        );
        let replacement = Client::for_endpoint(
            descriptor.control_endpoint().rpc_endpoint().clone(),
            RpcEndpointDomain::WorkerControl,
            novarocks_cluster_types::testkit::worker_process_id(),
            runtime,
        );
        assert_ne!(
            control,
            replacement
                .channel_key(RpcMethod::FetchCatalogManifestPage)
                .unwrap()
        );
    }
    #[tokio::test]
    async fn retired_heartbeat_channel_cannot_refill_a_pool_or_evict_its_successor() {
        use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let endpoint = RpcEndpoint::from_host_port("127.0.0.1", 12345).unwrap();
        let old = HeartbeatChannelGeneration::new();
        let make_key = |generation| RpcChannelKey {
            short_read: false,
            endpoint: endpoint.clone(),
            peer: RpcChannelPeer::Heartbeat(generation),
            lane: CoordinatorRpcLane::LifecycleControl,
        };
        let lane_channel = |channel| RpcLaneChannel::new(channel, RpcLane::LifecycleControl, None);
        runtime.register_heartbeat_channel(&endpoint, &old);
        let slot = runtime.select_slot(&make_key(old.clone())).unwrap();
        let (channel, _) = tonic::transport::Channel::balance_channel::<String>(1);
        let old_response = runtime
            .begin_dial(slot.clone())
            .unwrap()
            .publish(lane_channel(channel))
            .unwrap();
        let old_alias = old_response.clone();
        assert!(runtime.invalidate_channel_if_current(&old_response));
        let pending_dial = runtime.begin_dial(slot.clone()).unwrap();
        old.retire();
        assert!(old_alias.is_retired());
        assert!(runtime.select_slot(&make_key(old.clone())).is_err());
        assert!(runtime.begin_dial(slot).is_err());
        let (late, _) = tonic::transport::Channel::balance_channel::<String>(1);
        assert!(pending_dial.publish(lane_channel(late)).is_err());

        let new = HeartbeatChannelGeneration::new();
        runtime.register_heartbeat_channel(&endpoint, &new);
        let exact = Client::for_endpoint(
            endpoint.clone(),
            RpcEndpointDomain::WorkerControl,
            novarocks_cluster_types::testkit::worker_process_id(),
            runtime.clone(),
        );
        let exact_key = exact
            .channel_key(RpcMethod::FetchCatalogManifestPage)
            .unwrap();
        assert_eq!(exact_key, make_key(new.clone()));
        let successor = runtime.select_slot(&make_key(new)).unwrap();
        let (channel, _) = tonic::transport::Channel::balance_channel::<String>(1);
        let current = runtime
            .begin_dial(successor.clone())
            .unwrap()
            .publish(lane_channel(channel))
            .unwrap();
        runtime.invalidate_heartbeat_channel(old, true);
        drop(HeartbeatRpcAttempt {
            data_runtime: &runtime,
            acquired: old_alias,
            completed: false,
        });
        assert!(
            runtime
                .cached_channel(&successor)
                .unwrap()
                .same_generation_for_test(&current)
        );
        drop(HeartbeatRpcAttempt {
            data_runtime: &runtime,
            acquired: current,
            completed: false,
        });
        assert!(runtime.cached_channel(&successor).is_none());
    }

    #[tokio::test]
    async fn expiry_retires_address_probes_without_replacing_an_acquired_exact_call() {
        use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let endpoint = RpcEndpoint::from_host_port("127.0.0.1", 12345).unwrap();
        let process = novarocks_cluster_types::testkit::worker_process_id();
        let exact = Client::for_endpoint(
            endpoint.clone(),
            RpcEndpointDomain::WorkerControl,
            process,
            runtime.clone(),
        );
        let generation = HeartbeatChannelGeneration::new();
        runtime.register_heartbeat_channel(&endpoint, &generation);
        let slot = runtime
            .select_slot(
                &exact
                    .channel_key(RpcMethod::ApplyTaskControlOperations)
                    .unwrap(),
            )
            .unwrap();
        let (channel, _) = tonic::transport::Channel::balance_channel::<String>(1);
        let acquired = runtime
            .begin_dial(slot.clone())
            .unwrap()
            .publish(RpcLaneChannel::new(
                channel,
                RpcLane::LifecycleControl,
                None,
            ))
            .unwrap();
        generation.retire();
        assert!(!runtime.invalidate_channel_if_current(&acquired));
        runtime.invalidate_heartbeat_channel(generation, false);
        assert!(acquired.is_heartbeat_retired());
        assert!(!acquired.is_retired());
        assert!(runtime.cached_channel(&slot).is_none());
        assert_eq!(
            exact
                .channel_key(RpcMethod::ApplyTaskControlOperations)
                .unwrap()
                .peer,
            RpcChannelPeer::Process(process)
        );
        assert_eq!(slot.key.lane, CoordinatorRpcLane::LifecycleControl);
    }

    #[tokio::test]
    async fn retired_heartbeat_response_discards_only_the_cache_alias_that_received_it() {
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let endpoint = RpcEndpoint::from_host_port("127.0.0.1", 12345).unwrap();
        let exact = Client::for_endpoint(
            endpoint.clone(),
            RpcEndpointDomain::WorkerControl,
            novarocks_cluster_types::testkit::worker_process_id(),
            runtime.clone(),
        );
        let generation = HeartbeatChannelGeneration::new();
        runtime.register_heartbeat_channel(&endpoint, &generation);
        let slot = runtime
            .select_slot(
                &exact
                    .channel_key(RpcMethod::FetchCatalogManifestPage)
                    .unwrap(),
            )
            .unwrap();
        let publish = || {
            let (channel, _) = tonic::transport::Channel::balance_channel::<String>(1);
            runtime
                .begin_dial(slot.clone())
                .unwrap()
                .publish(RpcLaneChannel::new(
                    channel,
                    RpcLane::LifecycleControl,
                    None,
                ))
                .unwrap()
        };
        let retired_response = publish();
        assert!(runtime.discard_heartbeat_response_channel(&retired_response));
        assert!(!retired_response.is_retired());
        assert!(runtime.cached_channel(&slot).is_none());
        let current = publish();
        assert!(!runtime.discard_heartbeat_response_channel(&retired_response));
        assert!(
            runtime
                .cached_channel(&slot)
                .unwrap()
                .same_generation_for_test(&current)
        );
    }

    #[tokio::test]
    async fn original_admitted_root_dial_preserves_actual_tcp_failure_evidence() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint =
            RpcEndpoint::from_host_port("127.0.0.1", listener.local_addr().unwrap().port())
                .unwrap();
        drop(listener);
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let client = Client::for_endpoint(
            endpoint,
            RpcEndpointDomain::WorkerData,
            novarocks_cluster_types::testkit::worker_process_id(),
            runtime,
        );
        let failure = tokio::time::timeout(
            Duration::from_secs(10),
            client.root_result_grpc_with_channel_identity(),
        )
        .await
        .expect("original local dial exits")
        .err()
        .expect("unbound local endpoint refuses TCP");
        assert!(matches!(
            failure,
            ChannelAcquisitionError::RetryableNetwork(_)
        ));
        assert!(
            failure.observed_connection_loss(),
            "the original admitted connector must retain its TCP evidence"
        );
    }

    #[tokio::test]
    async fn original_connection_phase_and_h2_io_are_preserved_without_text_classification() {
        use novarocks_rpc_trust::RpcConnectFailure;
        let tcp = std::io::Error::other(RpcConnectFailure::Unreachable(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "private endpoint detail",
        )));
        assert!(is_observed_connection_loss(&tcp));
        let tls = std::io::Error::other(RpcConnectFailure::Handshake(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "peer closed TLS",
        )));
        assert!(!is_observed_connection_loss(&tls));
        let dns = std::io::Error::other(RpcConnectFailure::Resolution(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "resolver reset",
        )));
        assert!(!is_observed_connection_loss(&dns));
        let timeout = std::io::Error::other(RpcConnectFailure::Unreachable(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "dial budget expired",
        )));
        assert!(!is_observed_connection_loss(&timeout));
        let (local, peer) = tokio::io::duplex(64);
        drop(peer);
        let h2 = h2::client::handshake(local)
            .await
            .expect_err("the actual closed IO refuses the h2 preface");
        assert!(h2.get_io().is_some());
        assert!(is_observed_connection_loss(&h2));
    }

    /// Accepts and holds every connection; a stock Tonic dial completes
    /// without the peer's SETTINGS, so this counts physical connections.
    async fn counting_listener() -> (
        RpcEndpoint,
        tokio::sync::watch::Receiver<usize>,
        tokio::task::JoinHandle<()>,
    ) {
        counting_listener_with_gate(None).await
    }

    async fn counting_listener_with_gate(
        accept_gate: Option<std::sync::Arc<tokio::sync::Semaphore>>,
    ) -> (
        RpcEndpoint,
        tokio::sync::watch::Receiver<usize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint =
            RpcEndpoint::from_host_port("127.0.0.1", listener.local_addr().unwrap().port())
                .unwrap();
        let (counted, accepted) = tokio::sync::watch::channel(0usize);
        #[expect(
            clippy::disallowed_methods,
            reason = "The socket-counting fixture owns and aborts its listener task. See ADR-0218."
        )]
        let task = tokio::spawn(async move {
            let mut held = Vec::new();
            loop {
                if let Some(gate) = &accept_gate {
                    let Ok(permit) = gate.acquire().await else {
                        break;
                    };
                    permit.forget();
                }
                let Ok((socket, _)) = listener.accept().await else {
                    break;
                };
                counted.send_modify(|count| *count += 1);
                held.push(socket);
            }
        });
        (endpoint, accepted, task)
    }

    // The caller's original dial timeout covers both client IO and server accept.
    async fn dial_with_accept_confirmation(
        client: &Client,
        method: RpcMethod,
        accepted: &tokio::sync::watch::Receiver<usize>,
        expected_accepted: usize,
        client_ready: Option<tokio::sync::oneshot::Sender<()>>,
    ) -> Result<(AuthenticatedWorkerServiceClient, CachedRpcChannel), ChannelAcquisitionError> {
        let channel = client.grpc_with_channel_identity(method).await?;
        if let Some(ready) = client_ready {
            ready
                .send(())
                .expect("controlled dial observer remains live");
        }
        // Client IO can exist while the listener's accept loop is still waiting
        // to run. The watch value preserves acceptance before this subscription.
        let mut observed = accepted.clone();
        observed
            .wait_for(|count| *count >= expected_accepted)
            .await
            .map_err(|error| {
                ChannelAcquisitionError::fatal(format!(
                    "counting listener exited before acceptance: {error}"
                ))
            })?;
        Ok(channel)
    }

    struct GatedResultLane {
        runtime: WorkerCalls,
        client: Client,
        accepted: tokio::sync::watch::Receiver<usize>,
        accept_gate: std::sync::Arc<tokio::sync::Semaphore>,
        listener_task: tokio::task::JoinHandle<()>,
        peer: WorkerProcessId,
    }

    impl GatedResultLane {
        async fn with_three_accepted() -> Self {
            use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
            assert_eq!(
                novarocks_rpc_transport::rpc_lane::coordinator_lane_connections(
                    CoordinatorRpcLane::ResultData
                ),
                4
            );
            let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
            let peer = novarocks_cluster_types::testkit::worker_process_id();
            let accept_gate = std::sync::Arc::new(tokio::sync::Semaphore::new(3));
            let (endpoint, accepted, listener_task) =
                counting_listener_with_gate(Some(std::sync::Arc::clone(&accept_gate))).await;
            let client = Client::for_endpoint(
                endpoint,
                RpcEndpointDomain::WorkerData,
                peer,
                runtime.clone(),
            );
            for index in 0..3 {
                let (_, acquired) = tokio::time::timeout(
                    Duration::from_secs(10),
                    dial_with_accept_confirmation(
                        &client,
                        RpcMethod::FetchRootResult,
                        &accepted,
                        index + 1,
                        None,
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(acquired.slot().index, index);
            }
            assert_eq!(*accepted.borrow(), 3);
            Self {
                runtime,
                client,
                accepted,
                accept_gate,
                listener_task,
                peer,
            }
        }

        fn assert_four_client_channels_but_three_server_accepts(&self) {
            let key = self.client.channel_key(RpcMethod::FetchRootResult).unwrap();
            assert_eq!(self.runtime.cached_connections(&key), 4);
            assert_eq!(*self.accepted.borrow(), 3);
            // The old immediate counter oracle would deterministically fail 3 != 4.
            assert_ne!(*self.accepted.borrow(), 4);
        }
    }

    impl Drop for GatedResultLane {
        fn drop(&mut self) {
            self.runtime.invalidate_peer(self.peer);
            self.listener_task.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coordinator_lane_accept_barrier_waits_for_the_fourth_real_socket() {
        let case = GatedResultLane::with_three_accepted().await;
        let (ready, mut client_ready) = tokio::sync::oneshot::channel();
        let mut fourth = Box::pin(tokio::time::timeout(
            Duration::from_secs(10),
            dial_with_accept_confirmation(
                &case.client,
                RpcMethod::FetchRootResult,
                &case.accepted,
                4,
                Some(ready),
            ),
        ));
        tokio::select! {
            ready = &mut client_ready => ready.unwrap(),
            _ = &mut fourth => panic!("fourth dial ended before the controlled accept gate opened"),
        }
        case.assert_four_client_channels_but_three_server_accepts();
        std::future::poll_fn(|cx| {
            assert!(std::future::Future::poll(fourth.as_mut(), cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
        case.accept_gate.add_permits(1);
        let (_, acquired) = fourth.await.unwrap().unwrap();
        assert_eq!(acquired.slot().index, 3);
        assert_eq!(*case.accepted.borrow(), 4);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coordinator_lane_accept_barrier_keeps_the_original_dial_deadline() {
        let case = GatedResultLane::with_three_accepted().await;
        let (ready, mut client_ready) = tokio::sync::oneshot::channel();
        let started = tokio::time::Instant::now();
        let mut fourth = Box::pin(tokio::time::timeout_at(
            started + Duration::from_secs(10),
            dial_with_accept_confirmation(
                &case.client,
                RpcMethod::FetchRootResult,
                &case.accepted,
                4,
                Some(ready),
            ),
        ));
        tokio::select! {
            ready = &mut client_ready => ready.unwrap(),
            _ = &mut fourth => panic!("fourth dial ended before the controlled accept gate opened"),
        }
        case.assert_four_client_channels_but_three_server_accepts();
        // Leave the gate closed. Real time, without test-util or a new timer,
        // must exhaust the same dial deadline while the accepted count is three.
        assert!(fourth.await.is_err());
        assert!(started.elapsed() >= Duration::from_secs(10));
        assert_eq!(*case.accepted.borrow(), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn coordinator_lane_connection_count_equals_the_geometry() {
        use novarocks_rpc_codec::rpc::CoordinatorRpcLane;
        use novarocks_rpc_transport::rpc_lane::coordinator_lane_connections;
        use novarocks_rpc_transport::rpc_transport_admission::TransportClass;
        let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
        let admission = runtime.transport_admission().clone();
        let peer = novarocks_cluster_types::testkit::worker_process_id();
        let (data, data_accepted, data_task) = counting_listener().await;
        let (control, control_accepted, control_task) = counting_listener().await;
        let data_client =
            Client::for_endpoint(data, RpcEndpointDomain::WorkerData, peer, runtime.clone());
        let control_client = Client::for_endpoint(
            control,
            RpcEndpointDomain::WorkerControl,
            peer,
            runtime.clone(),
        );
        let mut expected_data = 0;
        for (client, method, lane, accepted) in [
            (
                &data_client,
                RpcMethod::FetchRootResult,
                CoordinatorRpcLane::ResultData,
                &data_accepted,
            ),
            (
                &data_client,
                RpcMethod::ApplyTaskOperations,
                CoordinatorRpcLane::Submission,
                &data_accepted,
            ),
            (
                &data_client,
                RpcMethod::SubscribeTaskStatus,
                CoordinatorRpcLane::Observation,
                &data_accepted,
            ),
            (
                &control_client,
                RpcMethod::FetchCatalogManifestPage,
                CoordinatorRpcLane::LifecycleControl,
                &control_accepted,
            ),
        ] {
            let connections = coordinator_lane_connections(lane);
            let before = *accepted.borrow();
            let mut slots = Vec::new();
            // Two full rotations: the first dials every connection once, the
            // second reuses them in the same order.
            for rotation in 0..2 * connections {
                let expected_accepted = before + (rotation + 1).min(connections);
                let (_, acquired) = tokio::time::timeout(
                    Duration::from_secs(10),
                    dial_with_accept_confirmation(
                        client,
                        method,
                        accepted,
                        expected_accepted,
                        None,
                    ),
                )
                .await
                .unwrap()
                .unwrap();
                assert_eq!(acquired.slot().key.lane, lane);
                assert_eq!(acquired.channel().lane(), RpcLane::coordinator(lane));
                slots.push(acquired.slot().index);
            }
            let expected: Vec<_> = (0..connections).chain(0..connections).collect();
            assert_eq!(slots, expected, "{lane:?} rotates over its connections");
            assert_eq!(
                *accepted.borrow() - before,
                connections,
                "{lane:?} opens exactly the geometry's connections"
            );
            let key = client.channel_key(method).unwrap();
            assert_eq!(runtime.cached_connections(&key), connections);
            if lane != CoordinatorRpcLane::LifecycleControl {
                expected_data += connections;
            }
        }
        assert_eq!(expected_data, 4 + 2 + 4);
        assert_eq!(admission.connections(TransportClass::Data), expected_data);
        assert_eq!(admission.connections(TransportClass::Control), 1);
        // Every dial returned its handshake position once its IO existed.
        assert_eq!(admission.handshakes(TransportClass::Data), 0);
        // A replaced process's connections leave the cache.
        runtime.invalidate_peer(peer);
        assert_eq!(
            runtime
                .cached_connections(&data_client.channel_key(RpcMethod::FetchRootResult).unwrap()),
            0
        );
        data_task.abort();
        control_task.abort();
    }

    #[tokio::test]
    async fn waiting_and_cancelled_dial_generations_cannot_reopen_a_retired_peer() {
        use std::future::Future;
        let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let endpoint =
            RpcEndpoint::from_host_port("127.0.0.1", socket.local_addr().unwrap().port()).unwrap();
        for cancel_leader in [false, true] {
            let runtime = WorkerCalls::new(tokio::runtime::Handle::current());
            let peer = novarocks_cluster_types::testkit::worker_process_id();
            let client = Client::for_endpoint(
                endpoint.clone(),
                RpcEndpointDomain::WorkerData,
                peer,
                runtime.clone(),
            );
            let key = client.channel_key(RpcMethod::ApplyTaskOperations).unwrap();
            let elect = || {
                runtime
                    .begin_dial(runtime.select_slot(&key).unwrap())
                    .unwrap()
            };
            let leader = elect();
            let gate = elect();
            let mut follower = Box::pin(client.grpc_with_channel_error(RpcMethod::PruneCatalogs));
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    follower.as_mut().poll(cx).is_pending()
                ))
                .await
            );
            if cancel_leader {
                drop(leader);
            } else {
                runtime.invalidate_peer(peer);
                drop(leader);
            }
            runtime.invalidate_peer(peer);
            drop(gate);
            assert!(matches!(
                follower.await,
                Err(ChannelAcquisitionError::RetryableNetwork(_))
            ));
            assert_eq!(
                socket.accept().unwrap_err().kind(),
                std::io::ErrorKind::WouldBlock,
                "retired waiter must not open a TCP connection"
            );
        }
    }
}

#[cfg(test)]
#[path = "eager_tls_reconnect_tests.rs"]
mod eager_tls_reconnect_tests;
