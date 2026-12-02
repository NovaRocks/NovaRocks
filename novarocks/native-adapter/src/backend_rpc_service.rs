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

//! Native Backend gRPC service and its domain handlers.
//!
//! The generic generated listener, authenticated transport, and its lifecycle
//! are owned by `novarocks-native-adapter`; this role owns its service facts.

use std::sync::Arc;
use std::time::Instant;

use novarocks_execution::runtime::task::io::ExchangeReceiverPort;
use novarocks_execution_contract::CatalogManifest;
use novarocks_proto_models::{catalog, filter, novarocks as proto};

use crate::native_ingress::NativeIngressOwnership;
use crate::{
    backend_catalog_manifest::{BackendCatalogManifestAuthority, authenticate_manifest_frontend},
    backend_heartbeat::BackendHeartbeatResponder,
    catalog_prune_rpc::{CatalogReachabilityAuthority, handle_prune_catalogs},
    exchange_data_plane::NativeExchangeDataPlane,
    generated::nova_rocks_grpc_server::NovaRocksGrpc,
    runtime_filter_rpc::{BackendRuntimeFilterEnvelopeIngress, handle_runtime_filter_envelope},
    task_protocol::{TaskExecutionIngress, TaskIngressTiming, TaskStatusEventStream},
};
use novarocks_worker::TaskInboundCapabilities;

/// Backend-owned production Tonic service. Domain owners contribute the narrow
/// ingress ports while this service composes their role-local wire adapters.
#[derive(Clone)]
pub struct BackendRpcService {
    task_execution_ingress: Arc<dyn TaskExecutionIngress>,
    catalog_reachability: Arc<dyn CatalogReachabilityAuthority>,
    heartbeat: BackendHeartbeatResponder,
    catalog_manifest: Option<BackendCatalogManifestAuthority>,
    exchange_data_plane: NativeExchangeDataPlane,
    observation: Option<novarocks_memory::LaneShards>,
    runtime_filter_ingress: Arc<dyn BackendRuntimeFilterEnvelopeIngress>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<crate::test_controls::NativeTestControls>>,
}

impl BackendRpcService {
    pub fn new(
        task_execution_ingress: Arc<dyn TaskExecutionIngress>,
        catalog_reachability: Arc<dyn CatalogReachabilityAuthority>,
        runtime_filter_ingress: Arc<dyn BackendRuntimeFilterEnvelopeIngress>,
        exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
        task_inbound_capabilities: Arc<TaskInboundCapabilities>,
        heartbeat: BackendHeartbeatResponder,
    ) -> Self {
        Self::new_observed(
            task_execution_ingress,
            catalog_reachability,
            runtime_filter_ingress,
            exchange_receiver_port,
            task_inbound_capabilities,
            heartbeat,
            None,
        )
    }

    pub(crate) fn new_observed(
        task_execution_ingress: Arc<dyn TaskExecutionIngress>,
        catalog_reachability: Arc<dyn CatalogReachabilityAuthority>,
        runtime_filter_ingress: Arc<dyn BackendRuntimeFilterEnvelopeIngress>,
        exchange_receiver_port: Arc<dyn ExchangeReceiverPort>,
        task_inbound_capabilities: Arc<TaskInboundCapabilities>,
        heartbeat: BackendHeartbeatResponder,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> Self {
        let unit_backend = heartbeat.process_id();
        Self {
            task_execution_ingress,
            catalog_reachability,
            heartbeat,
            catalog_manifest: None,
            exchange_data_plane: NativeExchangeDataPlane::new_with_observation(
                exchange_receiver_port,
                task_inbound_capabilities,
                unit_backend,
                observation.clone(),
            ),
            observation,
            runtime_filter_ingress,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
        }
    }
    /// Install the one manifest already bound to this process's descriptor,
    /// before cloning the service into its Native listeners.
    pub fn with_catalog_manifest(
        mut self,
        manifest: Arc<CatalogManifest>,
    ) -> Result<Self, &'static str> {
        if self.catalog_manifest.is_some() {
            return Err("backend process catalog manifest authority is already installed");
        }
        self.catalog_manifest = Some(BackendCatalogManifestAuthority::try_new(
            self.heartbeat.descriptor(),
            manifest,
        )?);
        Ok(self)
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_controls(
        mut self,
        controls: Arc<crate::test_controls::NativeTestControls>,
    ) -> Self {
        self.test_controls = Some(controls);
        self
    }
}

fn ingress_ownership<T>(request: &tonic::Request<T>) -> Option<Arc<NativeIngressOwnership>> {
    request
        .extensions()
        .get::<Arc<NativeIngressOwnership>>()
        .cloned()
}

fn retired_fetch_result_status() -> tonic::Status {
    tonic::Status::unimplemented("FetchResult is retired; use FetchRootResult")
}

struct NativeBlockingDispatch<F> {
    observation: Option<novarocks_memory::LaneShards>,
    handler: Option<F>,
}

impl<F> NativeBlockingDispatch<F> {
    fn run<T>(mut self) -> T
    where
        F: FnOnce() -> T,
    {
        let handler = self.handler.take().expect("one original Native dispatch");
        match &self.observation {
            Some(owner) => owner.run(handler),
            None => handler(),
        }
    }
}

impl<F> Drop for NativeBlockingDispatch<F> {
    fn drop(&mut self) {
        if let Some(handler) = self.handler.take() {
            match &self.observation {
                Some(owner) => owner.run(|| drop(handler)),
                None => drop(handler),
            }
        }
    }
}

// Design: ADR-0218 (docs/adr/ADR-0218-work-credentials-and-credentialed-entries.md)
// RPC blocking dispatch belongs to the listener service. Its captured ingress
// ownership remains live until the handler actually returns; query operations
// still enter their original Worker owner and its admission/exit gates.
#[expect(
    clippy::disallowed_methods,
    reason = "Listener-owned blocking RPC service dispatch; see ADR-0218."
)]
fn serve_blocking<T: Send + 'static>(
    observation: Option<novarocks_memory::LaneShards>,
    handler: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let dispatch = NativeBlockingDispatch {
        observation,
        handler: Some(handler),
    };
    tokio::task::spawn_blocking(move || dispatch.run())
}

#[tonic::async_trait]
impl NovaRocksGrpc for BackendRpcService {
    type ExchangeStream = tokio_stream::Empty<Result<proto::ExchangeResponse, tonic::Status>>;

    async fn exchange(
        &self,
        _request: tonic::Request<tonic::Streaming<proto::ExchangeRequest>>,
    ) -> Result<tonic::Response<Self::ExchangeStream>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Exchange is retired; use DeliverExchangeUnit",
        ))
    }

    type SubscribeExchangeGrantsStream = std::pin::Pin<
        Box<
            dyn tokio_stream::Stream<Item = Result<proto::ExchangeGrantBatch, tonic::Status>>
                + Send
                + 'static,
        >,
    >;

    async fn deliver_exchange_unit(
        &self,
        request: tonic::Request<proto::DeliverExchangeUnitRequest>,
    ) -> Result<tonic::Response<proto::DeliverExchangeUnitResponse>, tonic::Status> {
        let caller = crate::exchange_data_plane::authenticated_unit_sender(&request)?;
        let ownership = ingress_ownership(&request);
        let kernel = self.exchange_data_plane.clone();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            let queue_wait = queued_at.elapsed();
            crate::backend_metrics::native_blocking_queue_wait("exchange_unit", queue_wait);
            let _ownership = ownership;
            #[cfg(novarocks_dev_controls)]
            if tracing::enabled!(target: "novarocks::exchange_delivery", tracing::Level::TRACE) {
                let started = Instant::now();
                let source_task_key =
                    novarocks_types::UniqueId::new(raw.source_task_key_hi, raw.source_task_key_lo);
                let destination_task_key = novarocks_types::UniqueId::new(raw.task_key_hi, raw.task_key_lo);
                let sender_ordinal = raw.sender_ordinal;
                let node_id = raw.node_id;
                let response = kernel.deliver_unit(raw, caller);
                if let Ok(response) = &response {
                    tracing::trace!(
                        target: "novarocks::exchange_delivery",
                        "{} source_task_key={source_task_key} destination_task_key={destination_task_key} sender_ordinal={sender_ordinal} node_id={node_id} sequence={} queue_ns={} service_ns={}",
                        novarocks_failpoint::observation_marker::EXCHANGE_DELIVERY_RPC,
                        response.item_sequence,
                        queue_wait.as_nanos(),
                        started.elapsed().as_nanos(),
                    );
                }
                return response;
            }
            kernel.deliver_unit(raw, caller)
        })
        .await
        .map_err(|_| tonic::Status::internal("exchange unit handler panicked"))??;
        Ok(tonic::Response::new(response))
    }

    async fn register_exchange_demand(
        &self,
        request: tonic::Request<proto::RegisterExchangeDemandRequest>,
    ) -> Result<tonic::Response<proto::RegisterExchangeDemandResponse>, tonic::Status> {
        let caller = crate::exchange_data_plane::authenticated_unit_sender(&request)?;
        let ownership = ingress_ownership(&request);
        let kernel = self.exchange_data_plane.clone();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            crate::backend_metrics::native_blocking_queue_wait(
                "exchange_demand",
                queued_at.elapsed(),
            );
            let _ownership = ownership;
            kernel.register_unit_demands(raw, caller)
        })
        .await
        .map_err(|_| tonic::Status::internal("exchange demand handler panicked"))??;
        Ok(tonic::Response::new(response))
    }

    async fn subscribe_exchange_grants(
        &self,
        request: tonic::Request<proto::SubscribeExchangeGrantsRequest>,
    ) -> Result<tonic::Response<Self::SubscribeExchangeGrantsStream>, tonic::Status> {
        let caller = crate::exchange_data_plane::authenticated_unit_sender(&request)?;
        let ownership = ingress_ownership(&request);
        let stream = self.exchange_data_plane.subscribe_unit_grants(
            request.into_inner(),
            caller,
            ownership,
        )?;
        Ok(tonic::Response::new(Box::pin(stream)))
    }

    type SubscribeTaskStatusStream = TaskStatusEventStream;

    async fn announce_backend(
        &self,
        _request: tonic::Request<proto::AnnounceBackendRequest>,
    ) -> Result<tonic::Response<proto::AnnounceBackendResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "backend announce is accepted only by the frontend native ingress",
        ))
    }

    async fn transmit_runtime_filter_envelope(
        &self,
        request: tonic::Request<filter::RuntimeFilterEnvelope>,
    ) -> Result<tonic::Response<filter::RuntimeFilterEnvelopeResponse>, tonic::Status> {
        let ingress = Arc::clone(&self.runtime_filter_ingress);
        let ownership = ingress_ownership(&request);
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            crate::backend_metrics::native_blocking_queue_wait(
                "runtime_filter",
                queued_at.elapsed(),
            );
            let _ownership = ownership;
            handle_runtime_filter_envelope(ingress, raw)
        })
        .await
        .map_err(|error| {
            tonic::Status::internal(format!(
                "transmit_runtime_filter_envelope handler panicked: {error}"
            ))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn fetch_result(
        &self,
        _request: tonic::Request<proto::FetchResultRequest>,
    ) -> Result<tonic::Response<proto::FetchResultResponse>, tonic::Status> {
        Err(retired_fetch_result_status())
    }

    async fn prune_catalogs(
        &self,
        request: tonic::Request<catalog::PruneCatalogsRequest>,
    ) -> Result<tonic::Response<catalog::PruneCatalogsResponse>, tonic::Status> {
        let authority = Arc::clone(&self.catalog_reachability);
        let ownership = ingress_ownership(&request);
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            crate::backend_metrics::native_blocking_queue_wait(
                "prune_catalogs",
                queued_at.elapsed(),
            );
            let _ownership = ownership;
            handle_prune_catalogs(authority.as_ref(), raw)
        })
        .await
        .map_err(|error| {
            tonic::Status::internal(format!("prune_catalogs handler panicked: {error}"))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn heartbeat(
        &self,
        request: tonic::Request<proto::HeartbeatRequest>,
    ) -> Result<tonic::Response<proto::HeartbeatResponse>, tonic::Status> {
        let heartbeat = self.heartbeat.clone();
        let ownership = ingress_ownership(&request);
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            crate::backend_metrics::native_blocking_queue_wait("heartbeat", queued_at.elapsed());
            let _ownership = ownership;
            heartbeat.respond(raw)
        })
        .await
        .map_err(|error| {
            tonic::Status::internal(format!("heartbeat handler panicked: {error}"))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn fetch_catalog_manifest_page(
        &self,
        request: tonic::Request<proto::FetchCatalogManifestPageRequest>,
    ) -> Result<tonic::Response<proto::FetchCatalogManifestPageResponse>, tonic::Status> {
        authenticate_manifest_frontend(&request)?;
        let (ownership, response_limit) = ingress_ownership(&request)
            .and_then(|ownership| {
                ownership
                    .control_response_max_bytes()
                    .map(|limit| (ownership, limit))
            })
            .ok_or_else(|| {
                tonic::Status::failed_precondition(
                    "catalog manifest page requires backend control ingress",
                )
            })?;
        let authority = self.catalog_manifest.clone();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            crate::backend_metrics::native_blocking_queue_wait(
                "fetch_catalog_manifest_page",
                queued_at.elapsed(),
            );
            if Instant::now() >= ownership.deadline() {
                return Err(tonic::Status::deadline_exceeded(
                    "catalog manifest page reached its ingress deadline before dispatch",
                ));
            }
            BackendCatalogManifestAuthority::respond(authority.as_ref(), raw, response_limit)
        })
        .await
        .map_err(|error| {
            tonic::Status::internal(format!(
                "fetch_catalog_manifest_page handler panicked: {error}"
            ))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn apply_task_operations(
        &self,
        request: tonic::Request<proto::ApplyTaskOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        let ingress = Arc::clone(&self.task_execution_ingress);
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal("task operation request is missing native ingress ownership")
        })?;
        #[cfg(novarocks_dev_controls)]
        let hold_token = if let Some(controls) = self.test_controls.as_ref() {
            crate::task_protocol_fault::claim_native_ingress_hold(controls, &request)?
        } else {
            None
        };
        let timing = TaskIngressTiming::new(ownership.arrival(), ownership.deadline());
        let raw = request.into_inner();
        #[cfg(novarocks_dev_controls)]
        let registry_hold_token = if let Some(controls) = self.test_controls.as_ref() {
            crate::task_protocol_fault::claim_native_registry_hold(controls, &raw)?
        } else {
            None
        };
        #[cfg(novarocks_dev_controls)]
        if registry_hold_token.is_some() {
            return Err(tonic::Status::unimplemented(
                "synchronous Native registry lock holds are retired",
            ));
        }
        #[cfg(novarocks_dev_controls)]
        if let Some(claim) = hold_token {
            // This same admitted RPC owns the ordinary RunningPermit and raw
            // input throughout the asynchronous test-role rendezvous. Neither
            // a Worker poller nor a blocking pool owns another call or permit.
            crate::task_protocol_fault::hold_native_ingress_ordinary_request(
                claim,
                ownership.deadline(),
            )
            .await?;
        }
        // This exact admitted Native owner remains live while the original
        // Worker request is awaited. No blocking executor owns a second call.
        let response = ingress
            .apply_task_operations_at(raw, timing, ownership)
            .await?;
        Ok(tonic::Response::new(response))
    }

    async fn apply_task_control_operations(
        &self,
        request: tonic::Request<proto::ApplyTaskControlOperationsRequest>,
    ) -> Result<tonic::Response<proto::ApplyTaskOperationsResponse>, tonic::Status> {
        let ingress = Arc::clone(&self.task_execution_ingress);
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal("task control request is missing native ingress ownership")
        })?;
        let timing = TaskIngressTiming::new(ownership.arrival(), ownership.deadline());
        let raw = request.into_inner();
        let response = ingress
            .apply_task_control_operations_at(raw, timing, ownership)
            .await?;
        Ok(tonic::Response::new(response))
    }

    async fn subscribe_task_status(
        &self,
        request: tonic::Request<proto::SubscribeTaskStatusRequest>,
    ) -> Result<tonic::Response<Self::SubscribeTaskStatusStream>, tonic::Status> {
        let ingress = Arc::clone(&self.task_execution_ingress);
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal(
                "status subscription is missing original native ingress ownership",
            )
        })?;
        let deadline = ownership.deadline();
        let raw = request.into_inner();
        let stream = ingress.subscribe_task_status(raw, deadline, ownership)?;
        Ok(tonic::Response::new(stream))
    }

    async fn fetch_task_dynamic_filters(
        &self,
        request: tonic::Request<proto::FetchTaskDynamicFiltersRequest>,
    ) -> Result<tonic::Response<proto::FetchTaskDynamicFiltersResponse>, tonic::Status> {
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal(
                "fetch_task_dynamic_filters request is missing original native ingress ownership",
            )
        })?;
        let deadline = ownership.deadline();
        let raw = request.into_inner();
        let _ownership = ownership;
        let response = self
            .task_execution_ingress
            .fetch_task_dynamic_filters(raw, deadline)
            .await?;
        Ok(tonic::Response::new(response))
    }

    async fn get_final_task_info(
        &self,
        request: tonic::Request<proto::GetFinalTaskInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalTaskInfoResponse>, tonic::Status> {
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal(
                "get_final_task_info request is missing original native ingress ownership",
            )
        })?;
        let deadline = ownership.deadline();
        let raw = request.into_inner();
        let _ownership = ownership;
        let response = self
            .task_execution_ingress
            .get_final_task_info(raw, deadline)
            .await?;
        Ok(tonic::Response::new(response))
    }

    async fn fetch_task_result(
        &self,
        _request: tonic::Request<proto::FetchTaskResultRequest>,
    ) -> Result<tonic::Response<proto::FetchResultResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "FetchTaskResult is retired; use FetchRootResult",
        ))
    }

    async fn fetch_root_result(
        &self,
        _request: tonic::Request<proto::FetchRootResultRequest>,
    ) -> Result<tonic::Response<proto::FetchRootResultResponse>, tonic::Status> {
        // The bounded root reader serves this method ahead of the generated
        // service, keeping each response body's owner until it exits.
        Err(tonic::Status::new(
            tonic::Code::Unimplemented,
            "FetchRootResult is served by the bounded root reader route",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::retired_fetch_result_status;

    #[test]
    fn legacy_fragment_result_fetch_is_rejected_before_buffer_lookup() {
        let status = retired_fetch_result_status();
        assert_eq!(status.code(), tonic::Code::Unimplemented);
        assert_eq!(
            status.message(),
            "FetchResult is retired; use FetchRootResult"
        );
    }
}
