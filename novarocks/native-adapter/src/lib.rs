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

#![cfg_attr(
    test,
    expect(
        clippy::disallowed_methods,
        reason = "Unit tests exercise thread/task mechanics under their original test owners; the production library is linted separately; see ADR-0218."
    )
)]

//! Server-resolved RPC transport capabilities and protocol adapters.

/// Capabilities compiled by this owner; activation still requires a role session.
pub const fn compiled_test_capabilities() -> (&'static str, &'static [&'static str]) {
    (
        env!("CARGO_PKG_NAME"),
        &[
            #[cfg(novarocks_dev_controls)]
            "test-controls",
        ],
    )
}

extern crate self as novarocks_native_adapter;

pub mod catalog_prune_rpc;
pub mod exchange_data_plane;
mod exchange_grant_subscription;
pub mod exchange_transmitter;

pub mod root_result_reader;
pub mod root_result_unary;
pub mod rpc_client;
pub mod rpc_fd_capacity;
pub mod worker_announce;
pub mod worker_application;
mod worker_catalog_manifest;
pub mod worker_heartbeat;
mod worker_memory_info;
pub mod worker_metrics;
pub mod worker_readiness;
pub mod worker_rpc_service;
#[cfg(any(test, novarocks_dev_controls))]
pub mod worker_test_support;
pub use rpc_client::RpcClient;
pub mod rpc_ingress;
pub mod rpc_server;
pub use rpc_server::RpcListener;
pub mod runtime_filter_rpc;
pub mod runtime_filter_transport;
pub mod static_package_admission;
pub mod task_protocol;
#[cfg(novarocks_dev_controls)]
pub mod task_protocol_fault;
pub mod worker_node_ingress;
mod worker_node_observation;
mod worker_node_projection;

use novarocks_rpc_transport::{rpc_channel_cache, rpc_transport_admission};
use std::future::Future;
use std::sync::Arc;

use novarocks_cluster_types::RpcEndpoint;
pub use novarocks_rpc_codec::TransportMessageLimits;
pub use novarocks_rpc_codec::exchange_unit_codec::{
    grantable_delivery_payload_bytes, max_delivery_non_payload_bytes,
};
use novarocks_rpc_trust::{
    AutomaticTlsMaterial, RpcEndpointConnector, RpcIncomingAdapter, RpcTlsMaterial, RpcTrust,
};
use tokio::runtime::Handle;

#[derive(Clone, Debug)]
pub enum WorkerRpcTransport {
    Plaintext,
    Automatic(AutomaticTlsMaterial),
    Pem(RpcTlsMaterial),
}

impl WorkerRpcTransport {
    pub fn connector_for(&self, endpoint: RpcEndpoint) -> Result<RpcEndpointConnector, String> {
        match self {
            Self::Plaintext => Ok(RpcEndpointConnector::plaintext(endpoint)),
            Self::Automatic(material) => RpcEndpointConnector::automatic(endpoint, material)
                .map_err(|error| format!("construct automatic RPC connector: {error}")),
            Self::Pem(material) => Ok(RpcEndpointConnector::pem(endpoint, material)),
        }
    }
    pub fn incoming_adapter(&self) -> RpcIncomingAdapter {
        match self {
            Self::Plaintext => RpcIncomingAdapter::plaintext(),
            Self::Automatic(material) => RpcIncomingAdapter::automatic(material),
            Self::Pem(material) => RpcIncomingAdapter::pem(material),
        }
    }
}

#[derive(Clone)]
pub struct WorkerDataRuntime {
    handle: Handle,
    native_trust: Arc<RpcTrust>,
    rpc_transport: WorkerRpcTransport,
    message_limits: TransportMessageLimits,
    channels: rpc_channel_cache::RpcChannelCache,
    transport_admission: Option<rpc_transport_admission::RpcTransportAdmission>,
    transport_memory_observation: Option<novarocks_memory::LaneShards>,
}

impl WorkerDataRuntime {
    pub fn new(
        handle: Handle,
        native_trust: Arc<RpcTrust>,
        rpc_transport: WorkerRpcTransport,
        message_limits: TransportMessageLimits,
    ) -> Self {
        Self {
            handle,
            native_trust,
            rpc_transport,
            message_limits,
            channels: rpc_channel_cache::RpcChannelCache::default(),
            transport_admission: None,
            transport_memory_observation: None,
        }
    }
    /// A BE host gets its own channel generation over the process admission.
    /// Channels dialed before admission was installed are never reused.
    pub(crate) fn with_transport_admission(
        &self,
        admission: rpc_transport_admission::RpcTransportAdmission,
    ) -> std::io::Result<Self> {
        Ok(Self {
            handle: self.handle.clone(),
            native_trust: Arc::clone(&self.native_trust),
            rpc_transport: self.rpc_transport.clone(),
            message_limits: self.message_limits,
            channels: rpc_channel_cache::RpcChannelCache::default(),
            transport_admission: Some(admission),
            transport_memory_observation: self.transport_memory_observation.clone(),
        })
    }

    pub(crate) fn transport_admission(
        &self,
    ) -> Option<&rpc_transport_admission::RpcTransportAdmission> {
        self.transport_admission.as_ref()
    }

    pub fn with_transport_memory_observation(
        mut self,
        owner: novarocks_memory::LaneShards,
    ) -> Self {
        self.transport_memory_observation = Some(owner);
        self
    }

    pub(crate) fn transport_memory_observation(&self) -> Option<&novarocks_memory::LaneShards> {
        self.transport_memory_observation.as_ref()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Runs the original sender ExitObligation and wakes its Worker owner after actual drop; see ADR-0218."
    )]
    pub(crate) fn spawn_with_obligation<F>(
        &self,
        work: novarocks_worker::RuntimeFilterSenderWork,
        future: F,
    ) -> tokio::task::JoinHandle<
        Result<F::Output, novarocks_control_runtime::exit_work::ExitWorkError>,
    >
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let (obligation, panic, wake) = work.into_parts();
        let future = novarocks_control_runtime::exit_work::run_future(obligation, future, panic);
        self.handle.spawn(NodeExecutionExitWakeFuture {
            future: Box::pin(future),
            _wake: NodeExecutionExitWake(wake),
        })
    }

    pub(crate) fn block_on<F>(&self, future: F) -> F::Output
    where
        F: Future + Send,
        F::Output: Send,
    {
        if Handle::try_current().is_ok() {
            tokio::task::block_in_place(|| self.handle.block_on(future))
        } else {
            self.handle.block_on(future)
        }
    }
    pub(crate) fn handle(&self) -> &Handle {
        &self.handle
    }
    pub fn native_trust(&self) -> &Arc<RpcTrust> {
        &self.native_trust
    }
    pub fn rpc_transport(&self) -> &WorkerRpcTransport {
        &self.rpc_transport
    }
    pub fn message_limits(&self) -> TransportMessageLimits {
        self.message_limits
    }
    pub(crate) fn channels(&self) -> &rpc_channel_cache::RpcChannelCache {
        &self.channels
    }
}

struct NodeExecutionExitWake(novarocks_worker::NodeExecutionWorkWake);
impl Drop for NodeExecutionExitWake {
    fn drop(&mut self) {
        self.0.notify();
    }
}
struct NodeExecutionExitWakeFuture<F> {
    // Rust destroys the actual obligated future before the wake, even when
    // that destruction unwinds and records a real Unresolved work.
    future: std::pin::Pin<Box<F>>,
    _wake: NodeExecutionExitWake,
}
impl<F: Future> Future for NodeExecutionExitWakeFuture<F> {
    type Output = F::Output;
    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.get_mut().future.as_mut().poll(cx)
    }
}

#[cfg(novarocks_dev_controls)]
pub mod worker_test_session;

// Refuse flags that would make capability reporting disagree with compiled seams.
#[cfg(any(
    all(novarocks_dev_controls, not(debug_assertions)),
    all(not(novarocks_dev_controls), debug_assertions)
))]
compile_error!("novarocks_dev_controls must match debug_assertions");
