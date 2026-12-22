//! FE ownership of observation hooks and conversion into topology inputs.
use super::data_runtime::{CachedRpcChannel, CoordinatorDataRuntime, HeartbeatChannelGeneration};
#[cfg(test)]
pub(crate) use calls::AuthenticatedOperationTestGrpc;
pub(crate) use calls::{
    CatalogPruneSendOutcome, ChannelAcquisitionError, MemoryInfoError, apply_operations_max_bytes,
    apply_response_limit, fetch_catalog_manifest_page, get_memory_info, prune_catalogs,
};
use novarocks_cluster_types::{NodeVersion, RpcEndpoint};
use novarocks_coordinator_rpc::transport as calls;
use novarocks_execution_types::WorkerProcessDescriptor as FrozenBackendDescriptor;
use novarocks_query::api::HeartbeatOutcome;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ApplyEvent {
    Waiting,
    Ready,
    Materialize,
    Encode,
    Submitted,
}

#[derive(Clone)]
pub(crate) struct Client {
    #[cfg(test)]
    pub(crate) observe: Option<Arc<dyn Fn(ApplyEvent) + Send + Sync>>,
    calls: calls::Client,
    #[cfg(novarocks_dev_controls)]
    control_rpc: Option<Arc<crate::test_session::control_rpc::ControlRpc>>,
}

impl std::ops::Deref for Client {
    type Target = calls::Client;
    fn deref(&self) -> &Self::Target {
        &self.calls
    }
}

impl Client {
    #[cfg(test)]
    pub(crate) fn observe_apply(&self, event: ApplyEvent) {
        if let Some(observe) = &self.observe {
            observe(event);
        }
    }

    pub(crate) fn for_backend_in(
        roster: Arc<[FrozenBackendDescriptor]>,
        index: usize,
        runtime: CoordinatorDataRuntime,
    ) -> Self {
        Self {
            #[cfg(test)]
            observe: None,
            calls: calls::Client::for_backend_in(roster, index, runtime.calls),
            #[cfg(novarocks_dev_controls)]
            control_rpc: runtime.control_rpc,
        }
    }
    #[cfg(test)]
    pub(crate) fn for_backend(
        descriptor: FrozenBackendDescriptor,
        runtime: CoordinatorDataRuntime,
    ) -> Self {
        Self::for_backend_in(Arc::from([descriptor]), 0, runtime)
    }
    #[cfg(test)]
    pub(crate) fn for_endpoint(
        endpoint: RpcEndpoint,
        domain: novarocks_rpc_codec::rpc::RpcEndpointDomain,
        peer: novarocks_cluster_types::WorkerProcessId,
        runtime: CoordinatorDataRuntime,
    ) -> Self {
        Self {
            #[cfg(test)]
            observe: None,
            calls: calls::Client::endpoint_for_test(endpoint, domain, peer, runtime.calls),
            #[cfg(novarocks_dev_controls)]
            control_rpc: runtime.control_rpc,
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn observation_probe(&self) -> Self {
        Self {
            #[cfg(test)]
            observe: None,
            calls: self.calls.observation_probe(),
            control_rpc: None,
        }
    }
    #[cfg(novarocks_dev_controls)]
    pub(crate) fn control_rpc(&self) -> Option<&crate::test_session::control_rpc::ControlRpc> {
        self.control_rpc.as_deref()
    }
}
#[derive(Debug)]
pub(crate) struct LocalProbeFailure(pub(crate) String);

pub(crate) struct HeartbeatReply {
    pub(crate) outcome: Result<HeartbeatOutcome, LocalProbeFailure>,
    pub(crate) channel: Option<CachedRpcChannel>,
}

impl From<HeartbeatOutcome> for HeartbeatReply {
    fn from(outcome: HeartbeatOutcome) -> Self {
        Self {
            outcome: Ok(outcome),
            channel: None,
        }
    }
}

pub(crate) async fn heartbeat(
    data_runtime: &CoordinatorDataRuntime,
    endpoint: RpcEndpoint,
    generation: HeartbeatChannelGeneration,
    timeout: Duration,
    local_version: &NodeVersion,
    require_catalog_manifest: bool,
) -> HeartbeatReply {
    let started = Instant::now();

    let reply = calls::heartbeat(
        data_runtime,
        endpoint,
        generation,
        timeout,
        local_version,
        require_catalog_manifest,
    )
    .await;
    crate::metrics::observe_worker_heartbeat_rtt(started.elapsed());
    match reply {
        Ok(calls::HeartbeatReply {
            descriptor,
            reported_state,
            num_cores,
            now_ms,
            channel,
        }) => HeartbeatReply {
            outcome: Ok(HeartbeatOutcome::Ok {
                descriptor,
                reported_state,
                num_cores,
                now_ms,
            }),
            channel,
        },
        Err(calls::HeartbeatError::Failed(err)) => HeartbeatOutcome::Failed { err }.into(),
        Err(calls::HeartbeatError::LocalInternal(error)) => HeartbeatReply {
            outcome: Err(LocalProbeFailure(error)),
            channel: None,
        },
    }
}
#[cfg(test)]
mod memory_info_tests;
