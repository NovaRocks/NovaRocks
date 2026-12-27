//! FE ownership of observation hooks and conversion into topology inputs.
use super::data_runtime::CoordinatorDataRuntime;
#[cfg(test)]
pub(crate) use calls::{AuthenticatedOperationTestGrpc, MemoryInfoError, get_memory_info};
pub(crate) use calls::{
    CatalogPruneSendOutcome, ChannelAcquisitionError, apply_operations_max_bytes,
    apply_response_limit, prune_catalogs,
};
#[cfg(test)]
use novarocks_cluster_types::RpcEndpoint;

use novarocks_coordinator_rpc::transport as calls;
use novarocks_execution_types::WorkerProcessDescriptor as FrozenBackendDescriptor;
use std::sync::Arc;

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
    pub(crate) fn control_rpc(&self) -> Option<&crate::test_session::control_rpc::ControlRpc> {
        self.control_rpc.as_deref()
    }
}
#[cfg(test)]
mod memory_info_tests;
