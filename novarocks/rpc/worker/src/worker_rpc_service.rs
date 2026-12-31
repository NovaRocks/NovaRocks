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

//! WorkerService handlers share one Worker and its role-local authorities.
//! The listener registers the dedicated Root unary handler separately.

use std::sync::Arc;
use std::time::Instant;

use novarocks_execution::runtime::exchange::ExchangeEndpointFactory;
use novarocks_execution_types::CatalogManifest;
use novarocks_proto::{catalog, filter, novarocks as proto};

use crate::rpc_ingress::{DataJob, DataJobs, RpcIngressOwnership, check_deadline};
use crate::{
    catalog_prune_rpc::handle_prune_catalogs,
    exchange_data_plane::RpcExchangeDataPlane,
    runtime_filter_rpc::handle_runtime_filter_envelope_until,
    task_protocol::{TaskExecutionIngress, TaskIngressTiming, TaskStatusEventStream},
    worker_catalog_manifest::{WorkerCatalogManifestAuthority, authenticate_manifest_coordinator},
    worker_heartbeat::WorkerHeartbeatResponder,
};
use novarocks_rpc_transport::generated::worker_service_server::WorkerService;
use novarocks_worker_execution::ExchangeEndpoints;
use novarocks_worker_execution::{
    runtime_filter_envelope::WorkerRuntimeFilterEnvelopeIngress,
    worker_task_execution::CatalogReachabilityAuthority,
};

/// Backend-owned production Tonic service. Domain owners contribute the narrow
/// ingress ports while this service composes their role-local wire adapters.
#[derive(Clone)]
pub struct WorkerRpcService {
    task_execution_ingress: Arc<dyn TaskExecutionIngress>,
    catalog_reachability: Arc<dyn CatalogReachabilityAuthority>,
    heartbeat: WorkerHeartbeatResponder,
    catalog_manifest: Option<WorkerCatalogManifestAuthority>,
    local_memory: Option<Arc<novarocks_memory::LocalMemoryManager>>,
    node_reader: Option<novarocks_cluster_types::NodeReader>,
    exchange_data_plane: RpcExchangeDataPlane,
    exchange_demand_runtime: Option<tokio::runtime::Handle>,
    observation: Option<novarocks_memory::LaneShards>,
    runtime_filter_ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
    #[cfg(novarocks_dev_controls)]
    test_controls: Option<Arc<novarocks_worker_execution::test_controls::RpcTestControls>>,
}

impl WorkerRpcService {
    pub fn new(
        task_execution_ingress: Arc<dyn TaskExecutionIngress>,
        catalog_reachability: Arc<dyn CatalogReachabilityAuthority>,
        runtime_filter_ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
        exchange_endpoints: Arc<dyn ExchangeEndpoints>,
        exchange_endpoint_factory: ExchangeEndpointFactory,
        heartbeat: WorkerHeartbeatResponder,
    ) -> Self {
        Self::new_observed(
            task_execution_ingress,
            catalog_reachability,
            runtime_filter_ingress,
            exchange_endpoints,
            exchange_endpoint_factory,
            heartbeat,
            None,
        )
    }

    pub fn new_observed(
        task_execution_ingress: Arc<dyn TaskExecutionIngress>,
        catalog_reachability: Arc<dyn CatalogReachabilityAuthority>,
        runtime_filter_ingress: Arc<dyn WorkerRuntimeFilterEnvelopeIngress>,
        exchange_endpoints: Arc<dyn ExchangeEndpoints>,
        exchange_endpoint_factory: ExchangeEndpointFactory,
        heartbeat: WorkerHeartbeatResponder,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> Self {
        let unit_backend = heartbeat.process_id();
        Self {
            task_execution_ingress,
            catalog_reachability,
            heartbeat,
            catalog_manifest: None,
            local_memory: None,
            node_reader: None,
            exchange_demand_runtime: None,
            exchange_data_plane: RpcExchangeDataPlane::new_with_observation(
                exchange_endpoints,
                exchange_endpoint_factory,
                unit_backend,
                observation.clone(),
            ),
            observation,
            runtime_filter_ingress,
            #[cfg(novarocks_dev_controls)]
            test_controls: None,
        }
    }
    pub fn with_local_memory(mut self, manager: Arc<novarocks_memory::LocalMemoryManager>) -> Self {
        self.local_memory = Some(manager);
        self
    }

    pub fn with_node_reader(mut self, reader: novarocks_cluster_types::NodeReader) -> Self {
        self.node_reader = Some(reader);
        self
    }

    /// Data receives demand registrations over the same authenticated Exchange
    /// connection as units. Only their blocking work runs on Control.
    pub fn with_exchange_demand_runtime(mut self, runtime: tokio::runtime::Handle) -> Self {
        self.exchange_demand_runtime = Some(runtime);
        self
    }

    /// Install the one manifest already bound to this process's descriptor,
    /// before cloning the service into its RPC listeners.
    pub fn with_catalog_manifest(
        mut self,
        manifest: Arc<CatalogManifest>,
    ) -> Result<Self, &'static str> {
        if self.catalog_manifest.is_some() {
            return Err("backend process catalog manifest authority is already installed");
        }
        self.catalog_manifest = Some(WorkerCatalogManifestAuthority::try_new(
            self.heartbeat.descriptor(),
            manifest,
        )?);
        Ok(self)
    }

    #[cfg(novarocks_dev_controls)]
    pub fn with_test_controls(
        mut self,
        controls: Arc<novarocks_worker_execution::test_controls::RpcTestControls>,
    ) -> Self {
        self.exchange_data_plane.controls = Some(Arc::clone(&controls));
        self.test_controls = Some(controls);
        self
    }
}

fn ingress_ownership<T>(request: &tonic::Request<T>) -> Option<Arc<RpcIngressOwnership>> {
    request
        .extensions()
        .get::<Arc<RpcIngressOwnership>>()
        .cloned()
}

struct RpcBlockingDispatch<F> {
    // Held through the handler and through observed destruction on cancellation.
    _job: Option<DataJob>,
    observation: Option<novarocks_memory::LaneShards>,
    handler: Option<F>,
}

impl<F> RpcBlockingDispatch<F> {
    fn run<T>(mut self) -> T
    where
        F: FnOnce() -> T,
    {
        let handler = self.handler.take().expect("one original Dispatch");
        match &self.observation {
            Some(owner) => owner.run(handler),
            None => handler(),
        }
    }
}

impl<F> Drop for RpcBlockingDispatch<F> {
    fn drop(&mut self) {
        if let Some(handler) = self.handler.take() {
            match &self.observation {
                Some(owner) => owner.run(|| drop(handler)),
                None => drop(handler),
            }
        }
    }
}

// Design: ADR-0414 (docs/adr/ADR-0414-own-statement-admission-delivery-and-execution-separately.md)
// RPC blocking dispatch belongs to the listener service. Its captured ingress
// ownership remains live until the handler actually returns; query operations
// still enter their original Worker owner and its admission/exit gates.
fn serve_blocking<T: Send + 'static>(
    observation: Option<novarocks_memory::LaneShards>,
    handler: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    serve_blocking_on(
        &tokio::runtime::Handle::current(),
        None,
        observation,
        handler,
    )
}

#[expect(
    clippy::disallowed_methods,
    reason = "The owning RPC listener joins its blocking jobs during runtime shutdown; see ADR-0414."
)]
fn serve_blocking_on<T: Send + 'static>(
    runtime: &tokio::runtime::Handle,
    job: Option<DataJob>,
    observation: Option<novarocks_memory::LaneShards>,
    handler: impl FnOnce() -> T + Send + 'static,
) -> tokio::task::JoinHandle<T> {
    let dispatch = RpcBlockingDispatch {
        _job: job,
        observation,
        handler: Some(handler),
    };
    runtime.spawn_blocking(move || dispatch.run())
}

fn data_dispatch<T>(
    request: &tonic::Request<T>,
) -> Result<(DataJobs, Arc<RpcIngressOwnership>), tonic::Status> {
    let jobs = request
        .extensions()
        .get::<DataJobs>()
        .cloned()
        .ok_or_else(|| tonic::Status::internal("missing data executor"))?;
    let ownership = ingress_ownership(request)
        .ok_or_else(|| tonic::Status::internal("missing data ingress"))?;
    Ok((jobs, ownership))
}

fn submit_data_job<T: Send + 'static>(
    jobs: &DataJobs,
    method: &'static str,
    deadline: Instant,
    observation: Option<novarocks_memory::LaneShards>,
    handler: impl FnOnce() -> Result<T, tonic::Status> + Send + 'static,
) -> Result<tokio::task::JoinHandle<Result<T, tonic::Status>>, tonic::Status> {
    let job = jobs.try_submit(method, deadline)?;
    Ok(serve_blocking_on(
        &tokio::runtime::Handle::current(),
        Some(job),
        observation,
        move || {
            check_deadline(deadline)?;
            handler()
        },
    ))
}

#[tonic::async_trait]
impl WorkerService for WorkerRpcService {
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
        let (jobs, ownership) = data_dispatch(&request)?;
        let deadline = ownership.deadline();
        let kernel = self.exchange_data_plane.clone();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = submit_data_job(
            &jobs,
            "exchange_unit",
            deadline,
            self.observation.clone(),
            move || {
                let queue_wait = queued_at.elapsed();
                crate::metrics::rpc_blocking_queue_wait("exchange_unit", queue_wait);
                let _ownership = ownership;
                kernel.deliver_unit_until(raw, caller, deadline, queue_wait)
            },
        )?
        .await
        .map_err(|_| tonic::Status::internal("exchange unit handler panicked"))??;
        Ok(tonic::Response::new(response))
    }

    async fn register_exchange_demand(
        &self,
        request: tonic::Request<proto::RegisterExchangeDemandRequest>,
    ) -> Result<tonic::Response<proto::RegisterExchangeDemandResponse>, tonic::Status> {
        let caller = crate::exchange_data_plane::authenticated_unit_sender(&request)?;
        let ownership = ingress_ownership(&request)
            .ok_or_else(|| tonic::Status::internal("missing demand ingress"))?;
        let deadline = ownership.deadline();
        check_deadline(deadline)?;
        let kernel = self.exchange_data_plane.clone();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let control = self.exchange_demand_runtime.as_ref().ok_or_else(|| {
            tonic::Status::internal("Exchange demand dispatch has no control runtime")
        })?;
        let response = serve_blocking_on(control, None, self.observation.clone(), move || {
            crate::metrics::rpc_blocking_queue_wait("exchange_demand", queued_at.elapsed());
            check_deadline(deadline)?;
            kernel.register_unit_demands_until(
                raw,
                caller,
                deadline,
                ownership.exchange_target_bytes(),
            )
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
        let ownership = ingress_ownership(&request)
            .ok_or_else(|| tonic::Status::internal("missing exchange subscription ingress"))?;
        let stream = self.exchange_data_plane.subscribe_unit_grants(
            request.into_inner(),
            caller,
            ownership.response_max_bytes(),
            ownership.deadline(),
        )?;
        Ok(tonic::Response::new(Box::pin(stream)))
    }

    type SubscribeTaskStatusStream = TaskStatusEventStream;

    async fn transmit_runtime_filter_envelope(
        &self,
        request: tonic::Request<filter::RuntimeFilterEnvelope>,
    ) -> Result<tonic::Response<filter::RuntimeFilterEnvelopeResponse>, tonic::Status> {
        let ingress = Arc::clone(&self.runtime_filter_ingress);
        let (jobs, ownership) = data_dispatch(&request)?;
        let deadline = ownership.deadline();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = submit_data_job(
            &jobs,
            "runtime_filter",
            deadline,
            self.observation.clone(),
            move || {
                crate::metrics::rpc_blocking_queue_wait("runtime_filter", queued_at.elapsed());
                let _ownership = ownership;
                handle_runtime_filter_envelope_until(ingress, raw, deadline)
            },
        )?
        .await
        .map_err(|error| {
            tonic::Status::internal(format!(
                "transmit_runtime_filter_envelope handler panicked: {error}"
            ))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn prune_catalogs(
        &self,
        request: tonic::Request<catalog::PruneCatalogsRequest>,
    ) -> Result<tonic::Response<catalog::PruneCatalogsResponse>, tonic::Status> {
        let authority = Arc::clone(&self.catalog_reachability);
        let (jobs, ownership) = data_dispatch(&request)?;
        let deadline = ownership.deadline();
        let raw = request.into_inner();
        let queued_at = Instant::now();
        let response = submit_data_job(
            &jobs,
            "prune_catalogs",
            deadline,
            self.observation.clone(),
            move || {
                crate::metrics::rpc_blocking_queue_wait("prune_catalogs", queued_at.elapsed());
                let _ownership = ownership;
                handle_prune_catalogs(authority.as_ref(), raw, deadline)
            },
        )?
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
            crate::metrics::rpc_blocking_queue_wait("heartbeat", queued_at.elapsed());
            if let Some(owner) = &ownership {
                check_deadline(owner.deadline())?;
            }
            heartbeat.respond(raw)
        })
        .await
        .map_err(|error| {
            tonic::Status::internal(format!("heartbeat handler panicked: {error}"))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn get_memory_info(
        &self,
        request: tonic::Request<proto::GetMemoryInfoRequest>,
    ) -> Result<tonic::Response<proto::GetMemoryInfoResponse>, tonic::Status> {
        crate::worker_memory_info::respond(
            request,
            self.heartbeat.process_id(),
            self.local_memory.as_deref(),
        )
        .map(tonic::Response::new)
    }

    async fn get_node_status(
        &self,
        request: tonic::Request<proto::GetNodeStatusRequest>,
    ) -> Result<tonic::Response<proto::GetNodeStatusResponse>, tonic::Status> {
        crate::worker_memory_info::node_status(
            request,
            self.heartbeat.process_id(),
            self.node_reader.as_ref(),
        )
        .map(tonic::Response::new)
    }

    async fn fetch_catalog_manifest_page(
        &self,
        request: tonic::Request<proto::FetchCatalogManifestPageRequest>,
    ) -> Result<tonic::Response<proto::FetchCatalogManifestPageResponse>, tonic::Status> {
        authenticate_manifest_coordinator(&request)?;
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
            crate::metrics::rpc_blocking_queue_wait(
                "fetch_catalog_manifest_page",
                queued_at.elapsed(),
            );
            if Instant::now() >= ownership.deadline() {
                return Err(tonic::Status::deadline_exceeded(
                    "catalog manifest page reached its ingress deadline before dispatch",
                ));
            }
            WorkerCatalogManifestAuthority::respond(authority.as_ref(), raw, response_limit)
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
            tonic::Status::internal("task operation request is missing RPC ingress ownership")
        })?;
        #[cfg(novarocks_dev_controls)]
        let hold_token = if let Some(controls) = self.test_controls.as_ref() {
            crate::task_protocol_fault::claim_rpc_ingress_hold(controls, &request)?
        } else {
            None
        };
        let timing = TaskIngressTiming::new(ownership.arrival(), ownership.deadline());
        let raw = request.into_inner();
        #[cfg(novarocks_dev_controls)]
        if let Some(claim) = hold_token {
            // The original request remains with this future until release.
            crate::task_protocol_fault::hold_rpc_ingress_ordinary_request(
                claim,
                ownership.deadline(),
            )
            .await?;
        }
        check_deadline(ownership.deadline())?;
        // This exact admitted RPC owner remains live while the original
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
            tonic::Status::internal("task control request is missing RPC ingress ownership")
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
            tonic::Status::internal("status subscription is missing original RPC ingress ownership")
        })?;
        let deadline = ownership.deadline();
        #[cfg(novarocks_dev_controls)]
        let probe = request
            .extensions()
            .get::<crate::rpc_server::SubscriptionConnection>()
            .cloned()
            .map(|connection| {
                crate::task_protocol_fault::SubscriptionWitness::new(connection, request.get_ref())
            })
            .transpose()?;
        let raw = request.into_inner();
        let stream = ingress.subscribe_task_status(raw, deadline, ownership)?;
        #[cfg(novarocks_dev_controls)]
        let stream: crate::task_protocol::TaskStatusEventStream = match probe {
            Some(probe) => {
                use futures::StreamExt;
                probe.opened();
                Box::pin(stream.inspect(move |event| probe.observe(event)))
            }
            None => stream,
        };
        Ok(tonic::Response::new(stream))
    }

    async fn fetch_task_dynamic_filters(
        &self,
        request: tonic::Request<proto::FetchTaskDynamicFiltersRequest>,
    ) -> Result<tonic::Response<proto::FetchTaskDynamicFiltersResponse>, tonic::Status> {
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal(
                "fetch_task_dynamic_filters request is missing original RPC ingress ownership",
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
                "get_final_task_info request is missing original RPC ingress ownership",
            )
        })?;
        let deadline = ownership.deadline();
        let max_bytes = ownership.response_max_bytes();
        let raw = request.into_inner();
        let _ownership = ownership;
        let response = self
            .task_execution_ingress
            .get_final_task_info(raw, deadline, max_bytes)
            .await?;
        Ok(tonic::Response::new(response))
    }

    async fn get_task_info(
        &self,
        request: tonic::Request<proto::GetTaskInfoRequest>,
    ) -> Result<tonic::Response<proto::GetTaskInfoResponse>, tonic::Status> {
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal(
                "get_task_info request is missing original RPC ingress ownership",
            )
        })?;
        let max_bytes = ownership.response_max_bytes();
        let raw = request.into_inner();
        let ingress = self.task_execution_ingress.clone();
        let queued_at = Instant::now();
        let response = serve_blocking(self.observation.clone(), move || {
            crate::metrics::rpc_blocking_queue_wait("get_task_info", queued_at.elapsed());
            if Instant::now() >= ownership.deadline() {
                return Err(tonic::Status::deadline_exceeded(
                    "Task info read reached its ingress deadline before dispatch",
                ));
            }
            ingress.get_task_info(raw, max_bytes)
        })
        .await
        .map_err(|error| {
            tonic::Status::internal(format!("get_task_info handler panicked: {error}"))
        })??;
        Ok(tonic::Response::new(response))
    }

    async fn get_final_node_execution_info(
        &self,
        request: tonic::Request<proto::GetFinalNodeExecutionInfoRequest>,
    ) -> Result<tonic::Response<proto::GetFinalNodeExecutionInfoResponse>, tonic::Status> {
        let ownership = ingress_ownership(&request).ok_or_else(|| {
            tonic::Status::internal(
                "get_final_node_execution_info request is missing original RPC ingress ownership",
            )
        })?;
        let timing = TaskIngressTiming::new(ownership.arrival(), ownership.deadline());
        let max_bytes = ownership.response_max_bytes();
        let raw = request.into_inner();
        let _ownership = ownership;
        let response = self
            .task_execution_ingress
            .get_final_node_execution_info(raw, timing, max_bytes)
            .await?;
        Ok(tonic::Response::new(response))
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
pub(crate) mod tests;
