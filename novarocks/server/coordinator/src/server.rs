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

use novarocks_cluster_types::NodeVersion;
use novarocks_cluster_types::{ReferenceHost, RpcEndpoint};
use novarocks_http_access::{ForwardedPolicy, HttpAccess, HttpRole, NodeInfo, NodeInfoLifecycle};
use novarocks_rpc_trust::RpcTrust;
use std::sync::Arc;
use std::time::{Duration, Instant};
#[cfg(test)]
use std::{sync::Mutex, task::Poll};
use tokio::runtime::Handle;

#[cfg(novarocks_dev_controls)]
mod root_observation_identity;

use crate::capabilities as core_capabilities;
use crate::workload_lifecycle::{
    CoordinatorServingSnapshotReader, LateBoundCoordinatorServingSnapshotReader,
};
use novarocks_connector_api::connector::ConnectorControlRoleBindingFactory;
use novarocks_connector_api::connector::MvStorageObservationPort;
use novarocks_mv::service::MvKeyedProductService;
use novarocks_native_adapter::CoordinatorRpcTransport;
use novarocks_native_adapter::management_http::{
    ManagementWork, PrimaryHttpConfig, PrimaryHttpServers,
};
use novarocks_native_adapter::role_stop::RoleStop;
use novarocks_query::cancellation::QueryCancellationReason;
use novarocks_query::session::QuerySessionFactory;
use novarocks_state_store_runtime::{StateStoreHostInput, StateStoreProviderRegistry};

use crate::{
    application::{
        CoordinatorApplicationError, CoordinatorApplicationHost, CoordinatorCatalogRoleRuntime,
        CoordinatorExecutionConfig,
    },
    topology::{ClusterWorkerOpenConfig, CoordinatorNodeIdentity},
};

#[cfg(test)]
type ShutdownSignal = std::pin::Pin<Box<dyn Future<Output = ()> + Send>>;

/// Inputs required to open the Coordinator application owner.
///
/// The Server role composes these inputs; this type deliberately excludes
/// listeners and process supervision policy.
#[derive(Clone)]
pub struct CoordinatorApplicationOpenConfig {
    pub execution: CoordinatorExecutionConfig,
    pub backend_open: ClusterWorkerOpenConfig,
    /// Provider-owned FE control role factories composed by the server root.
    pub connector_control_role_factories: Vec<Arc<dyn ConnectorControlRoleBindingFactory>>,
    /// Typed StateStore host input. The FE remains the owner of opening and
    /// shutting down this host; the server only supplies the composition data.
    pub state_store_input: Option<StateStoreHostInput>,
    /// Concrete provider registrations supplied only by Server composition.
    pub state_store_provider_registry: StateStoreProviderRegistry,
    /// Server-owned deployment trust capability. It is mandatory for every
    /// production FE RPC channel and authenticated worker announcement.
    pub native_trust: Arc<RpcTrust>,
    /// Server-materialized plaintext/TLS transport capability paired with the
    /// deployment trust above.
    pub rpc_transport: CoordinatorRpcTransport,
}

/// Inputs for the Coordinator-owned management listener.
#[derive(Clone)]
pub struct CoordinatorManagementConfig {
    pub primary_http: PrimaryHttpConfig,
    pub reference_host: ReferenceHost,
    pub installation_id: String,
    pub environment: String,
    pub node_version: NodeVersion,
    pub started_at: std::time::Instant,
    pub forwarded: ForwardedPolicy,
    pub internal_https: bool,
    pub local_memory: Arc<novarocks_memory::LocalMemoryManager>,
    /// This process's allocator and physical memory readings for `/metrics`;
    /// `None` exports no process memory series.
    pub process_memory: Option<crate::metrics::CoordinatorProcessMemoryObservation>,
}

/// Inputs for serving one ready Coordinator through and Trino listeners.
/// The Server role owns process supervision.
#[derive(Clone)]
pub struct CoordinatorServingConfig {
    /// Executable-frozen version exposed by the Trino information endpoint.
    pub node_version: NodeVersion,
    pub client_query_history: Option<novarocks_query::query_control::ClientQueryHistoryConfig>,
    /// Maximum time admitted FE workload leases may continue after drain starts.
    pub coordinator_drain_timeout: Duration,
    /// Upper bound for terminal resource cleanup after graceful/deadline drain.
    pub coordinator_cleanup_timeout: Duration,
    pub trino_service: novarocks_trino_http::TrinoServiceSettings,
    #[cfg(novarocks_dev_controls)]
    pub native_trust: Arc<RpcTrust>,
}

/// Immutable Coordinator role products constructed before SQL session assembly.
///
/// The Server composition creates this graph before it opens SQL admission.
/// Query-session
/// assembly consumes these products; it does not start maintenance or MV
/// workers as a side effect of creating a client-facing factory.
struct CoordinatorRoleProducts {
    /// The complete catalog lifecycle moves here only after all fallible
    /// product construction has succeeded, so Host retains it for startup
    /// rollback and role products retain it for serving shutdown.
    catalog_runtime: CoordinatorCatalogRoleRuntime,
    catalog_service: Arc<crate::catalog_application::query_catalog::QueryCatalogService>,
    unified_statistics: Arc<crate::connector::UnifiedStatisticsResolver>,
    catalog_application: Arc<dyn novarocks_catalog::CatalogApplicationPort>,
    function_catalog: Arc<novarocks_functions::EngineFunctionCatalog>,
    connector_control: Arc<dyn novarocks_connector_api::connector::ConnectorControlRegistry>,
    typed_connector_control: Arc<novarocks_catalog::ConnectorControlHost>,
    query_control: novarocks_query::session_control::QueryControlService,
    logical_execution_launcher:
        Arc<dyn crate::query_execution::logical_execution::LogicalExecutionLauncher>,
    mv_execution_services: crate::query::mv_action::MvExecutionServices,
    topology: novarocks_query::api::WorkerTopologyService,
    role: novarocks_cluster_types::ClusterRole,
    view_service: Arc<dyn novarocks_query::view::ViewService>,
    system_relations: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    dml_service: Arc<crate::dml::DmlService>,
    statistics_application: Arc<crate::statistics::service::CoordinatorStatisticsApplicationPort>,
    mv_readiness: Arc<crate::mv::domain::readiness::MvReadinessPort>,
    /// The role graph owns the sole MV process product.
    mv_product_service: Arc<MvKeyedProductService>,
    mv_service: Arc<crate::mv::CoordinatorMvProductAdapter>,
    maintenance_ports: core_capabilities::MaintenanceCommandPorts,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
}

impl CoordinatorRoleProducts {
    async fn shutdown_until(
        &mut self,
        deadline: Instant,
    ) -> Result<(), CoordinatorApplicationError> {
        crate::application::trace_shutdown_stage("role_products_started");
        self.mv_product_service.begin_stopping();
        crate::application::trace_shutdown_stage("product_catalog_join_started");
        let result = self.catalog_runtime.shutdown_until(deadline).await;
        crate::application::trace_shutdown_stage("product_catalog_join_returned");
        result.map_err(|error| {
            CoordinatorApplicationError::server(format!(
                "shutdown coordinator catalog role runtime failed: {error}"
            ))
        })
    }

    fn request_stop_for_process_exit(&self) {
        self.mv_product_service.begin_stopping();
        self.catalog_runtime.request_stop_for_process_exit();
    }
}

/// Synchronously installs the original process owner before borrowed bootstrap.
pub fn prepare_coordinator_application_for_server(
    config: &CoordinatorApplicationOpenConfig,
    data_runtime: Handle,
) -> Result<CoordinatorApplicationHost, CoordinatorApplicationError> {
    CoordinatorApplicationHost::prepare_with_role_factories_and_state_store_registry(
        config.state_store_input.clone(),
        &config.state_store_provider_registry,
        config.execution.clone(),
        config.backend_open.clone(),
        config.connector_control_role_factories.clone(),
        data_runtime,
        Arc::clone(&config.native_trust),
        config.rpc_transport.clone(),
    )
}

/// Convenience borrower; an error leaves the same Host in receiving.
pub async fn open_coordinator_application_for_server(
    receiving: &mut Option<CoordinatorApplicationHost>,
    config: &CoordinatorApplicationOpenConfig,
    data_runtime: Handle,
) -> Result<CoordinatorApplicationHost, CoordinatorApplicationError> {
    if receiving.is_some() {
        return Err(CoordinatorApplicationError::server(
            "coordinator Host receiving slot is occupied",
        ));
    }
    *receiving = Some(prepare_coordinator_application_for_server(
        config,
        data_runtime,
    )?);
    receiving.as_mut().unwrap().open_prepared().await?;
    Ok(receiving.take().expect("normal original Host handoff"))
}

/// Complete the one Coordinator-owned startup graph and return a ready SQL
/// session factory.  Every Core value constructed here is a closed domain
/// capability; this function never creates an application aggregate or lets a
/// request resolve services from the lifecycle host.
async fn build_coordinator_role_products(
    host: &mut CoordinatorApplicationHost,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
    system_catalog: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    client_query_history: Option<novarocks_query::query_control::ClientQueryHistoryConfig>,
) -> Result<CoordinatorRoleProducts, CoordinatorApplicationError> {
    let catalog_service =
        Arc::new(crate::catalog_application::query_catalog::new_query_catalog_service());
    let unified_statistics = Arc::new(crate::connector::UnifiedStatisticsResolver::default());
    let catalog_application = host.catalog_application_port();
    let function_catalog = host.function_catalog();
    let catalog_projection = host.catalog_runtime_projection();
    let connector_control = host.connector_control_registry();
    // Constructor-supplied, exactly once: query preparation receives the
    // registry here and never resolves it from the host at request time.
    let typed_connector_control = host.typed_connector_control();
    let system_relations = system_catalog;
    use novarocks_query::query_control::QueryApplicationControl;
    let process = host.coordinator_process_id();
    let query_application_control = Arc::new(
        match client_query_history {
            Some(config) => QueryApplicationControl::with_client_query_history(process, config),
            None => QueryApplicationControl::new(process),
        }
        .with_termination_timeout(host.attempt_runtime().termination.timeout()),
    );
    let query_control = novarocks_query::session_control::QueryControlService::new(
        query_application_control.clone(),
    )
    .with_reclaimer(host.attempt_runtime().reclaimer.clone());
    host.install_statement_control(query_control.clone())?;
    #[cfg(novarocks_dev_controls)]
    if let Some(owner) = host
        .test_session
        .as_ref()
        .and_then(|session| session.statement.as_ref())
    {
        // Retain the same actual session owner used by QueryControlService.
        // Each arm snapshots its token once; replacement never refreshes it.
        let observer = Arc::downgrade(owner);
        query_application_control
            .install_client_statement_observer(Arc::new(move |query, session| {
                if let Some(observer) = observer.upgrade() {
                    observer.on_client_statement_session_registered(query, session);
                }
            }))
            .map_err(CoordinatorApplicationError::server)?;
    }
    let logical_execution_launcher = host.build_logical_execution_launcher();
    let topology = host.worker_topology_port();
    let role = host.execution_role();
    let mv_repository = host.take_mv_repository_for_role_product_construction()?;
    let view_service: Arc<dyn novarocks_query::view::ViewService> =
        Arc::new(novarocks_query::view::QueryViewService::new());
    let dml_service = Arc::new(crate::dml::DmlService::new());
    let maintenance_service =
        crate::table_maintenance::CoordinatorTableMaintenanceService::default();
    #[cfg(novarocks_dev_controls)]
    let maintenance_service = maintenance_service.with_test_controls(
        host.test_session
            .as_ref()
            .and_then(|session| session.maintenance.clone()),
    );
    let maintenance_service: Arc<dyn crate::query_execution::maintenance::TableMaintenanceService> =
        Arc::new(maintenance_service);

    core_capabilities::bind_catalog_runtime_projection(
        catalog_projection.as_ref(),
        Arc::clone(&catalog_service),
    )
    .map_err(CoordinatorApplicationError::server)?;

    // The role composition root owns construction of the MV process product.
    // Coordinator adapters receive only its already-created readiness service.
    let mv_product_service = Arc::new(MvKeyedProductService::with_readiness(
        mv_repository,
        Arc::new(novarocks_mv::process_runtime::ProcessRuntime::default()),
    ));
    let mv_readiness = crate::mv::domain::readiness::MvReadinessPort::from_product(
        mv_product_service
            .keyed_readiness_service()
            .expect("serving MV product must own readiness state"),
        #[cfg(any(test, novarocks_dev_controls))]
        tokio::runtime::Handle::current(),
        mv_product_service.activity_gate(),
    );
    #[cfg(novarocks_dev_controls)]
    let mv_readiness = match &host.test_session {
        Some(session) => match &session.mv {
            Some(mv) => mv_readiness.with_test_controls(mv.clone()),
            None => mv_readiness,
        },
        None => mv_readiness,
    };
    let mv_readiness = Arc::new(mv_readiness);
    let mv_candidate_reader = mv_readiness.candidate_reader();
    let mv_activation = core_capabilities::mv_refresh_provider_activation(
        core_capabilities::MvRefreshProviderActivationPorts::new(
            Arc::clone(&function_catalog),
            Arc::clone(&catalog_service),
            Arc::clone(&catalog_application),
            Arc::clone(&connector_control),
            Arc::clone(&typed_connector_control),
            Arc::clone(&unified_statistics),
            topology.clone(),
            Arc::clone(&mv_readiness),
            Arc::clone(&mv_storage_observation),
            host.constant_policy(),
            host.static_plan_carrier(),
            Arc::clone(&view_service),
            system_relations.clone(),
            host.required_constant_interpreter().sealed_functions(),
        ),
    );
    let mv_service = Arc::new(
        crate::mv::CoordinatorMvProductAdapter::with_refresh_dependencies(
            Arc::clone(&mv_readiness),
            mv_activation,
            Arc::clone(&mv_product_service),
        ),
    );
    let maintenance_ports = core_capabilities::MaintenanceCommandPorts::new(
        Arc::clone(&function_catalog),
        Arc::clone(&catalog_service),
        Some(Arc::clone(&catalog_application)),
        Arc::clone(&connector_control),
        Arc::clone(&typed_connector_control),
        Arc::clone(&mv_storage_observation),
        Arc::clone(&mv_readiness),
        Arc::clone(&maintenance_service),
        host.constant_policy(),
        host.static_plan_carrier(),
        host.required_constant_interpreter().sealed_functions(),
    )
    .with_rewrite_runtime(crate::query_execution::kernels::MaintenanceRewriteRuntime {
        launcher: logical_execution_launcher.clone(),
        completion: crate::query_execution::completion_facts::CompletionFactOwners::new(
            catalog_service.clone(),
            Some(catalog_application.clone()),
            typed_connector_control.clone(),
            unified_statistics.clone(),
            mv_candidate_reader.clone(),
            mv_storage_observation.clone(),
            host.dispatch_executor(),
            host.connector_blocking_io_supervisor(),
            view_service.clone(),
            system_relations.clone(),
            host.required_constant_interpreter(),
        ),
        execution: (
            host.connector_blocking_io_supervisor(),
            host.write_data_runtime(),
        ),
    });

    let statistics_connector_control = Arc::clone(&connector_control)
        as Arc<dyn novarocks_connector_api::connector::ConnectorControlRegistry>;
    let statistics_statement_executor = core_capabilities::statistics_attempt_executor(
        core_capabilities::StatisticsAttemptExecutorPorts::new(
            logical_execution_launcher.clone(),
            crate::query_execution::completion_facts::CompletionFactOwners::new(
                catalog_service.clone(),
                Some(catalog_application.clone()),
                typed_connector_control.clone(),
                unified_statistics.clone(),
                mv_candidate_reader.clone(),
                mv_storage_observation.clone(),
                host.dispatch_executor(),
                host.connector_blocking_io_supervisor(),
                view_service.clone(),
                system_relations.clone(),
                host.required_constant_interpreter(),
            ),
            (
                host.connector_blocking_io_supervisor(),
                host.write_data_runtime(),
            ),
            Arc::clone(&function_catalog),
            Handle::current(),
            host.constant_policy(),
            host.static_plan_carrier(),
            host.required_constant_interpreter().sealed_functions(),
        ),
    );
    let statistics_target_resolver = Arc::new(
        crate::statistics::application::ConnectorStatisticsTargetResolver::new(
            statistics_connector_control,
        ),
    );
    let statistics_read = crate::statistics::read::StatisticsReadService::new(
        statistics_target_resolver.clone(),
        host.connector_blocking_io_supervisor(),
        Handle::current(),
        view_service.clone(),
    );
    let statistics_application = Arc::new(
        crate::statistics::service::CoordinatorStatisticsApplicationPort::new(
            statistics_target_resolver,
            statistics_statement_executor,
            statistics_read,
        ),
    );
    // No fallible product construction follows these transfers. Keeping them
    // at the tail means an earlier failure still reaches Host's exact reverse
    // cleanup path, while a serving role owns the catalog lifecycle and its
    // MV product.
    let catalog_runtime = host.take_catalog_role_runtime()?;
    let mv_execution_services = crate::query::mv_action::MvExecutionServices {
        query_memory_budget_bytes: host.optimizer_query_mem_limit_bytes(),
        launcher: logical_execution_launcher.clone(),
        completion: crate::query_execution::completion_facts::CompletionFactOwners::new(
            catalog_service.clone(),
            Some(catalog_application.clone()),
            typed_connector_control.clone(),
            unified_statistics.clone(),
            mv_candidate_reader.clone(),
            mv_storage_observation.clone(),
            host.dispatch_executor(),
            host.connector_blocking_io_supervisor(),
            view_service.clone(),
            system_relations.clone(),
            host.required_constant_interpreter(),
        ),
        connector_control: typed_connector_control.clone(),
        blocking: host.connector_blocking_io_supervisor(),
        data: host.write_data_runtime(),
        state_store: host.state_store_original_binding(),
        #[cfg(novarocks_dev_controls)]
        controls: mv_readiness.test_controls_owner(),
    };
    Ok(CoordinatorRoleProducts {
        mv_execution_services,
        catalog_runtime,
        catalog_service,
        unified_statistics,
        catalog_application,
        function_catalog,
        connector_control,
        typed_connector_control,
        query_control,
        logical_execution_launcher,
        topology,
        role,
        view_service,
        system_relations,
        dml_service,
        statistics_application,
        mv_readiness,
        mv_product_service,
        mv_service,
        maintenance_ports,
        mv_storage_observation,
    })
}

/// Assemble SQL/session adapters from an already-started, immutable role
/// product graph. This intentionally has no worker-start or product-lifecycle
/// side effect.
fn build_coordinator_query_session_factory_from_role_products(
    host: &CoordinatorApplicationHost,
    products: &CoordinatorRoleProducts,
    runtime_metadata: Option<Arc<crate::system_tables::CoordinatorRuntimeMetadata>>,
) -> Result<Arc<crate::query::CoordinatorQueryService>, CoordinatorApplicationError> {
    let catalog_service = Arc::clone(&products.catalog_service);
    let unified_statistics = Arc::clone(&products.unified_statistics);
    let catalog_application = Arc::clone(&products.catalog_application);
    let function_catalog = Arc::clone(&products.function_catalog);
    let connector_control = Arc::clone(&products.connector_control);
    let typed_connector_control = Arc::clone(&products.typed_connector_control);
    let topology = products.topology.clone();
    let role = products.role;
    let view_service = Arc::clone(&products.view_service);
    let statistics_application = Arc::clone(&products.statistics_application);
    let mv_readiness = Arc::clone(&products.mv_readiness);
    let mv_service = Arc::clone(&products.mv_service);
    let maintenance_ports = products.maintenance_ports.clone();
    let mv_storage_observation = Arc::clone(&products.mv_storage_observation);

    let query_compiler =
        core_capabilities::query_compiler(core_capabilities::QueryCompilerPorts::new(
            Arc::clone(&function_catalog),
            Arc::clone(&catalog_service),
            Some(Arc::clone(&catalog_application)),
            Arc::clone(&connector_control),
            Arc::clone(&typed_connector_control),
            Arc::clone(&unified_statistics),
            topology.clone(),
            view_service.clone(),
            products.system_relations.clone(),
            Arc::clone(&mv_readiness),
            Arc::clone(&mv_storage_observation),
            host.dispatch_executor(),
            host.connector_blocking_io_supervisor(),
            host.constant_policy(),
            host.static_plan_carrier(),
            host.required_constant_interpreter().sealed_functions(),
        ))
        .with_runtime_metadata(runtime_metadata);
    let session_catalog_resolver =
        core_capabilities::session_catalog_resolver(core_capabilities::SessionCatalogPorts::new(
            Arc::clone(&catalog_service),
            Some(Arc::clone(&catalog_application)),
            Arc::clone(&connector_control),
            host.session_properties(),
            products.system_relations.clone(),
        ));
    let catalog_command_executor =
        core_capabilities::catalog_command_executor(core_capabilities::CatalogCommandPorts::new(
            Arc::clone(&catalog_service),
            Some(Arc::clone(&catalog_application)),
            Arc::clone(&connector_control),
            Arc::clone(&mv_readiness),
            Arc::clone(&mv_storage_observation),
        ));
    let statistics_command_executor =
        core_capabilities::statistics_command_executor(statistics_application);
    let view_command_executor =
        core_capabilities::view_command_executor(core_capabilities::ViewCommandPorts::new(
            Arc::clone(&function_catalog),
            Arc::clone(&catalog_service),
            Some(Arc::clone(&catalog_application)),
            Arc::clone(&connector_control),
            Arc::clone(&products.view_service),
            host.constant_policy(),
            products.system_relations.clone(),
            host.required_constant_interpreter().sealed_functions(),
        ));
    let iceberg_ref_command_executor = core_capabilities::iceberg_ref_command_executor(
        core_capabilities::IcebergRefCommandPorts::new(
            Arc::clone(&connector_control),
            Arc::clone(&mv_storage_observation),
            Arc::clone(&mv_readiness),
        ),
    );
    let mv_command_executor =
        core_capabilities::mv_command_executor(core_capabilities::MvCommandPorts::new(
            Arc::clone(&function_catalog),
            Arc::clone(&catalog_service),
            Some(Arc::clone(&catalog_application)),
            Arc::clone(&connector_control),
            Arc::clone(&products.typed_connector_control),
            mv_service,
            Arc::clone(&mv_storage_observation),
            host.constant_policy(),
            Arc::clone(&view_service),
            products.system_relations.clone(),
            host.required_constant_interpreter().sealed_functions(),
        ))
        .with_execution_services(products.mv_execution_services.clone());
    let maintenance_command_executor =
        core_capabilities::maintenance_command_executor(maintenance_ports);
    let product_command_router = crate::query::product_command_router(
        catalog_command_executor,
        view_command_executor.clone(),
        iceberg_ref_command_executor.clone(),
        statistics_command_executor.clone(),
        host.dispatch_executor(),
        host.connector_blocking_io_supervisor(),
        host.state_store_original_binding(),
    );
    let alter_mv_guard = crate::query::table_mutation_action::AlterTableMvGuard::new(
        Arc::clone(&mv_storage_observation),
        Arc::clone(&mv_readiness),
    );
    let dml_engines = core_capabilities::dml_engines(
        core_capabilities::DmlEnginePorts::new(
            function_catalog,
            Arc::clone(&catalog_service),
            Some(catalog_application),
            connector_control,
            typed_connector_control,
            unified_statistics,
            mv_storage_observation,
            Arc::clone(&mv_readiness),
            Handle::current(),
            host.constant_policy(),
            host.static_plan_carrier(),
            view_service.clone(),
            products.system_relations.clone(),
            host.required_constant_interpreter().sealed_functions(),
        )
        .with_state_store_original(host.state_store_original_binding())
        .with_write_runtime(
            host.connector_blocking_io_supervisor(),
            host.write_data_runtime(),
            host.dispatch_executor(),
        ),
    );
    let query_service = crate::query::CoordinatorQueryService::new(
        host.write_data_runtime(),
        session_catalog_resolver,
        host.session_properties(),
        host.required_constant_interpreter(),
        query_compiler,
        product_command_router,
        alter_mv_guard,
        statistics_command_executor,
        iceberg_ref_command_executor,
        maintenance_command_executor,
        view_command_executor,
        mv_command_executor,
        products.query_control.clone(),
        Arc::clone(&products.logical_execution_launcher),
        host.workload_root_admission(),
        role,
        topology,
        Arc::clone(&products.dml_service),
        dml_engines.insert,
        dml_engines.delete,
        dml_engines.mutation,
        dml_engines.add_files,
        dml_engines.ctas,
        dml_engines.truncate,
        host.dispatch_executor(),
        host.optimizer_query_mem_limit_bytes(),
        host.statement_clock(),
        host.serving_lifecycle().admission(),
    )
    .with_state_store_original(host.state_store_original_binding());
    #[cfg(novarocks_dev_controls)]
    let query_service = query_service.with_statement_observation(
        host.test_session
            .as_ref()
            .and_then(|session| session.statement.clone()),
    );
    #[cfg(novarocks_dev_controls)]
    let query_service = query_service.with_result_handoff(
        host.test_session
            .as_ref()
            .and_then(|session| session.result_handoff.clone()),
    );
    let query_service = Arc::new(query_service);
    Ok(query_service)
}

#[cfg(test)]
async fn build_coordinator_query_session_factory(
    host: &mut CoordinatorApplicationHost,
    system_catalog: Arc<novarocks_query::system_tables::SystemTableRegistry>,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
) -> Result<
    (
        Arc<crate::query::CoordinatorQueryService>,
        CoordinatorRoleProducts,
    ),
    CoordinatorApplicationError,
> {
    let products =
        build_coordinator_role_products(host, mv_storage_observation, system_catalog, None).await?;
    let session_factory =
        build_coordinator_query_session_factory_from_role_products(host, &products, None)?;
    host.mark_ready()?;
    Ok((session_factory, products))
}

/// Drives the product-owned runtimes to convergence before the Host releases
/// the coordinator, topology, or StateStore they reach through immutable ports.
async fn shutdown_coordinator_role_products_to_convergence(
    products: &mut CoordinatorRoleProducts,
    deadline: Instant,
) -> Result<(), CoordinatorApplicationError> {
    let first_error = match products.shutdown_until(deadline).await {
        Ok(()) => {
            crate::application::trace_shutdown_stage("role_products_joined");
            return Ok(());
        }
        Err(error) => error,
    };
    tracing::warn!(
        error = %first_error,
        ?deadline,
        "coordinator role-product shutdown did not converge; retaining the exact role product owner for one final pass"
    );
    match products.shutdown_until(deadline).await {
        Ok(()) => Err(first_error),
        Err(final_error) => {
            tracing::error!(
                error = %final_error,
                ?deadline,
                "coordinator role products remained unconverged; committing the runner to process exit"
            );
            products.request_stop_for_process_exit();
            Err(first_error.with_cleanup_context(final_error))
        }
    }
}

/// Drives the exact Coordinator owner graph to convergence before the production
/// runner is allowed to drop it.
///
/// Both passes share the original final stop deadline.
/// The first error remains visible to the caller. If the same owner graph still
/// cannot converge on the second pass, the runner explicitly commits to
/// process exit and releases process-local joins through the Host's final-exit
/// boundary. That boundary is never available to a reusable application Host.
pub async fn shutdown_coordinator_application_to_convergence(
    host: &mut CoordinatorApplicationHost,
    deadline: Instant,
) -> Result<(), CoordinatorApplicationError> {
    let first_error = match host.shutdown_until(deadline).await {
        Ok(()) => {
            crate::application::trace_shutdown_stage("host_joined");
            return Ok(());
        }
        Err(error) => error,
    };
    tracing::warn!(
        error = %first_error,
        ?deadline,
        "coordinator bounded shutdown did not converge; retaining the exact Host owner graph for one final pass"
    );

    match host.shutdown_until(deadline).await {
        Ok(()) => Err(first_error),
        Err(final_error) => {
            tracing::error!(
                error = %final_error,
                ?deadline,
                "coordinator Host remained unconverged; committing the runner to process exit"
            );
            host.abandon_for_process_exit();
            Err(first_error.with_application_cleanup(final_error))
        }
    }
}

/// Coordinator-owned management listener construction. The Server role runner
/// owns when this listener starts, receives failures, and is torn down.
pub struct CoordinatorManagementServer {
    metrics_registry: Arc<crate::metrics::CoordinatorMetricsRegistry>,
    serving_reader: Arc<LateBoundCoordinatorServingSnapshotReader>,
    cluster_reader: Arc<crate::topology::LateBoundWorkerClusterSnapshotReader>,
    convergence_reader: Arc<crate::metrics::LateBoundQueryLifecycleConvergenceReader>,
    metrics_http_server: PrimaryHttpServers,
    primary_access: HttpAccess,
    sql: tokio::sync::watch::Sender<Option<axum::Router>>,
    #[cfg(novarocks_dev_controls)]
    diagnostics: Option<novarocks_native_adapter::management_http::DiagnosticServer>,
    identity: Arc<CoordinatorNodeIdentity>,
    environment: String,
}

pub fn start_coordinator_management_server(
    config: &CoordinatorManagementConfig,
    host: &CoordinatorApplicationHost,
    shutdown: &RoleStop,
    drain_timeout: Duration,
    cleanup_timeout: Duration,
) -> Result<CoordinatorManagementServer, CoordinatorApplicationError> {
    let metrics_registry = crate::metrics::CoordinatorMetricsRegistry::with_role_observations(
        config.process_memory.clone(),
        Some(&host.attempt_runtime()),
    )
    .map_err(CoordinatorApplicationError::server)?;
    host.install_executor_observations(&metrics_registry)
        .map_err(CoordinatorApplicationError::server)?;
    let lifecycle = host.serving_lifecycle();
    let make_work = || {
        let admission = lifecycle.admission();
        let work = ManagementWork::default().with_role_stop(shutdown.clone(), move || {
            if admission.phase().ever_ready {
                drain_timeout
            } else {
                cleanup_timeout
            }
        });
        #[cfg(novarocks_dev_controls)]
        let work = work.with_test_scope(host.test_session.as_ref().map(|s| s.scope().clone()));
        work
    };
    let serving_reader = Arc::new(LateBoundCoordinatorServingSnapshotReader::new(
        lifecycle.clone(),
    ));
    let cluster_reader = Arc::new(crate::topology::LateBoundWorkerClusterSnapshotReader::new(
        config.node_version.clone(),
    ));
    let convergence_reader =
        Arc::new(crate::metrics::LateBoundQueryLifecycleConvergenceReader::default());
    let primary_access = HttpAccess::primary(HttpRole::Coordinator, config.forwarded);
    let identity = Arc::new(CoordinatorNodeIdentity::new(
        config.installation_id.clone(),
        host.coordinator_process_id(),
    ));
    let info = NodeInfo::new(
        identity.node_id().to_owned(),
        config.node_version.as_str().to_owned(),
        config.environment.clone(),
        true,
        config.started_at,
    );
    #[cfg(novarocks_dev_controls)]
    let statement_observation = host
        .test_session
        .as_ref()
        .and_then(|session| session.statement.clone());
    let management_routes = |access, work: ManagementWork| {
        crate::metrics::coordinator_management_router_with_readers(
            Arc::clone(&metrics_registry),
            work.clone(),
            serving_reader.clone(),
            cluster_reader.clone(),
            identity.clone(),
            #[cfg(novarocks_dev_controls)]
            Some(convergence_reader.clone()),
            config.local_memory.clone(),
            Some(host.catalog_activity_observer()),
            access,
            #[cfg(novarocks_dev_controls)]
            statement_observation.clone(),
        )
        .merge(info.routes(access, {
            let lifecycle = Arc::clone(&serving_reader);
            move || {
                let phase = lifecycle.coordinator_serving_phase();
                NodeInfoLifecycle {
                    started: phase.ever_ready,
                    shutting_down: phase.state.is_shutting_down(),
                }
            }
        }))
    };
    #[cfg(novarocks_dev_controls)]
    let diagnostics = if let Some(owner) = &statement_observation {
        let access = HttpAccess::diagnostics();
        let work = make_work();
        let router = access.finish(management_routes(access, work.clone()));
        Some(
            novarocks_native_adapter::management_http::DiagnosticServer::start(
                owner
                    .diagnostic_socket()
                    .map_err(CoordinatorApplicationError::server)?,
                router,
                work,
            )
            .map_err(CoordinatorApplicationError::server)?,
        )
    } else {
        None
    };
    let (sql, mounted) = tokio::sync::watch::channel::<Option<axum::Router>>(None);
    let metrics_http_server = PrimaryHttpServers::start(&config.primary_http, || {
        let work = make_work();
        let membership = host.worker_membership_ingress();
        let sql = mounted.clone();
        let router = management_routes(primary_access, work.clone())
            .merge(crate::worker_announce::routes(
                primary_access,
                host.rpc_trust(),
                move |endpoint, announcer| membership.register_backend(endpoint, announcer),
            ))
            .fallback(move |request: axum::extract::Request| {
                use axum::response::IntoResponse;
                use tower::ServiceExt;
                let mut service = sql.clone();
                let installed = service.borrow_and_update().clone();
                async move {
                    match installed {
                        Some(routes) => tokio::select! {
                            biased;
                            _ = service.changed() => axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response(),
                            result = routes.oneshot(request) => match result {
                                Ok(response) => response,
                                Err(never) => match never {},
                            },
                        },
                        None => axum::http::StatusCode::NOT_FOUND.into_response(),
                    }
                }
            });
        let primary = primary_access.finish(router);
        #[cfg(novarocks_dev_controls)]
        let primary =
            novarocks_native_adapter::management_http::ManagementResponseObservation::install(
                host.test_session
                    .as_ref()
                    .and_then(|session| session.management_response.clone()),
                primary,
            );
        (primary, work)
    })
    .map_err(CoordinatorApplicationError::server)?;
    let (scheme, port) = metrics_http_server.advertised(config.internal_https);
    let primary_endpoint = RpcEndpoint::new(config.reference_host.clone(), port)
        .map_err(CoordinatorApplicationError::server)?;
    identity
        .publish_http(format!("{scheme}://{primary_endpoint}"))
        .map_err(CoordinatorApplicationError::server)?;
    Ok(CoordinatorManagementServer {
        metrics_registry,
        serving_reader,
        cluster_reader,
        convergence_reader,
        metrics_http_server,
        primary_access,
        sql,
        #[cfg(novarocks_dev_controls)]
        diagnostics,
        identity,
        environment: config.environment.clone(),
    })
}

impl CoordinatorManagementServer {
    pub fn install(
        &self,
        host: &CoordinatorApplicationHost,
    ) -> Result<(), CoordinatorApplicationError> {
        // The original role runner calls this after opening its original Host
        // and before creating role products/admission observers/SQL readiness.

        self.serving_reader
            .install(host.serving_snapshot_reader())
            .map_err(|error| {
                CoordinatorApplicationError::server(format!(
                    "install coordinator serving reader after application open: {error}"
                ))
            })?;
        self.cluster_reader
            .install(host.backend_cluster_snapshot_reader())
            .map_err(|error| {
                CoordinatorApplicationError::server(format!(
                    "install coordinator cluster reader after application open: {error}"
                ))
            })?;
        self.convergence_reader
            .install(host.lifecycle_convergence_reader())
            .map_err(|error| {
                CoordinatorApplicationError::server(format!(
                    "install coordinator lifecycle convergence reader after application open: {error}"
                ))
            })
    }

    pub fn poll_failure(&mut self) -> Result<Option<String>, CoordinatorApplicationError> {
        #[cfg(novarocks_dev_controls)]
        if let Some(diagnostics) = &self.diagnostics
            && diagnostics.finished()
        {
            return Ok(Some("private diagnostics terminated".into()));
        }
        self.metrics_http_server
            .poll_failure()
            .map_err(CoordinatorApplicationError::server)
    }

    pub fn begin_final_cleanup(
        &self,
        host: &CoordinatorApplicationHost,
        shutdown: &RoleStop,
        timeout: Duration,
    ) {
        let now = Instant::now();
        let deadline = host.begin_final_stop(shutdown, now + timeout, false);
        self.metrics_http_server
            .begin_drain_at(now, deadline.saturating_duration_since(now));
        host.mark_serving_stopping();
    }

    pub fn stop(self) -> Result<(), String> {
        let primary = self.metrics_http_server.stop();
        #[cfg(novarocks_dev_controls)]
        if let Some(diagnostics) = self.diagnostics {
            return primary.and(diagnostics.stop());
        }
        primary
    }
}

pub async fn serve_ready_coordinator_session_factory(
    config: CoordinatorServingConfig,
    host: &mut CoordinatorApplicationHost,
    mv_storage_observation: Arc<dyn MvStorageObservationPort>,
    shutdown: &RoleStop,
    management_server: &mut CoordinatorManagementServer,
) -> Result<(), CoordinatorApplicationError> {
    if shutdown.requested_at().is_some() {
        management_server.begin_final_cleanup(host, shutdown, config.coordinator_cleanup_timeout);
        return Ok(());
    }
    // Design: ADR-0226 (docs/adr/ADR-0226-engine-metadata-through-typed-system-relations.md)
    let system_catalog: Arc<novarocks_query::system_tables::SystemTableRegistry> = Arc::new(
        novarocks_query::system_tables::SystemTableRegistry::try_new([
            crate::system_tables::materialized_view_states_registration(),
        ])
        .expect("sealed system table declarations"),
    );
    let mut products = match build_coordinator_role_products(
        host,
        mv_storage_observation,
        system_catalog,
        config.client_query_history,
    )
    .await
    {
        Ok(products) => products,
        Err(error) => {
            management_server.begin_final_cleanup(
                host,
                shutdown,
                config.coordinator_cleanup_timeout,
            );
            return Err(error);
        }
    };
    let runtime_metadata = Arc::new(crate::system_tables::CoordinatorRuntimeMetadata::new(
        management_server.identity.clone(),
        config.node_version.clone(),
        host.serving_lifecycle().admission(),
        host.worker_membership_ingress(),
        products.query_control.clone(),
    ));
    let session_factory = match build_coordinator_query_session_factory_from_role_products(
        host,
        &products,
        Some(runtime_metadata),
    ) {
        Ok(factory) => factory,
        Err(error) => {
            management_server.begin_final_cleanup(
                host,
                shutdown,
                config.coordinator_cleanup_timeout,
            );
            let product_shutdown = shutdown_coordinator_role_products_to_convergence(
                &mut products,
                host.begin_final_stop(
                    shutdown,
                    Instant::now() + config.coordinator_cleanup_timeout,
                    true,
                ),
            )
            .await;
            return combine_server_and_shutdown(Err(error), product_shutdown);
        }
    };
    let server_result = run_client_listeners_with_supervision(
        #[cfg(novarocks_dev_controls)]
        Arc::clone(&config.native_trust),
        ClientServiceInputs {
            trino_service: config.trino_service,
            session_factory,
            query_control: products.query_control.clone(),
        },
        shutdown,
        management_server,
        host,
        config.coordinator_drain_timeout,
        config.coordinator_cleanup_timeout,
    )
    .await;
    crate::application::trace_shutdown_stage("client_serving_returned");
    let product_shutdown = shutdown_coordinator_role_products_to_convergence(
        &mut products,
        host.begin_final_stop(
            shutdown,
            Instant::now() + config.coordinator_cleanup_timeout,
            server_result.is_err(),
        ),
    )
    .await;
    combine_server_and_shutdown(server_result, product_shutdown)
}

struct ClientServiceInputs {
    trino_service: novarocks_trino_http::TrinoServiceSettings,
    session_factory: Arc<dyn QuerySessionFactory>,
    query_control: novarocks_query::session_control::QueryControlService,
}

async fn run_client_listeners_with_supervision(
    #[cfg(novarocks_dev_controls)] native_trust: Arc<RpcTrust>,
    listeners: ClientServiceInputs,
    shutdown: &RoleStop,
    management_server: &mut CoordinatorManagementServer,
    host: &CoordinatorApplicationHost,
    drain_timeout: Duration,
    cleanup_timeout: Duration,
) -> Result<(), CoordinatorApplicationError> {
    if shutdown.requested_at().is_some() {
        management_server.begin_final_cleanup(host, shutdown, cleanup_timeout);
        return Ok(());
    }
    let ClientServiceInputs {
        trino_service,
        session_factory,
        query_control,
    } = listeners;
    let mut trino_server = novarocks_trino_http::TrinoService::start(
        tokio::runtime::Handle::current(),
        &trino_service,
        Arc::clone(&session_factory),
        query_control.clone(),
        management_server.primary_access,
    );
    let result = async {
        if shutdown.requested_at().is_some() {
            management_server.begin_final_cleanup(host, shutdown, cleanup_timeout);
            return Ok(());
        }
        management_server.metrics_registry.install_query_history(query_control)
            .map_err(CoordinatorApplicationError::server)?;
        management_server.metrics_registry.install_trino(&trino_server.observation())
            .map_err(CoordinatorApplicationError::server)?;
        // Admission still owns SERVER_STARTING_UP until the original readiness transition.
        management_server.sql.send_replace(Some(trino_server.router()));
        #[cfg(novarocks_dev_controls)]
        let _root_observation_claim = root_observation_identity::emit(
            &native_trust,
            host.test_session.as_ref().map_or_else(Vec::new, |session| {
                session.scope().grants_for(root_observation_identity::DOMAIN)
            }),
        )?;
        #[cfg(novarocks_dev_controls)]
        if let Some(session) = host.test_session.as_ref() {
            use novarocks_native_adapter::role_test_control::{BEFORE_READY, hold};
            let step = hold(session.scope(), BEFORE_READY);
            tokio::pin!(step);
            tokio::select! {
                biased;
                _ = shutdown.wait() => {
                    management_server.metrics_http_server.begin_drain_at(
                        shutdown.requested_at().expect("the role received stop"),
                        cleanup_timeout,
                    );
                    step.await
                }
                result = &mut step => result,
            }.map_err(CoordinatorApplicationError::server)?;
        }
        if !host.mark_ready_before_stop(shutdown)? {
            management_server.begin_final_cleanup(host, shutdown, cleanup_timeout);
            return Ok(());
        }
        emit_coordinator_trino_ready(management_server);
        #[cfg(novarocks_dev_controls)]
        if let Some(session) = host.test_session.as_ref()
            && novarocks_native_adapter::role_test_control::release_shared_panic(session.scope()).await.map_err(CoordinatorApplicationError::server)? {
            host.inject_shared_panic();
        }
        tokio::select! {
            biased;
            _ = shutdown.wait() => {
                crate::application::trace_shutdown_stage("shutdown_signal_observed");
                let stopped_at = shutdown.requested_at().expect("role stop has been accepted");
                let limit=stopped_at+drain_timeout;
                host.begin_final_stop(shutdown,limit+cleanup_timeout,false);
                management_server.metrics_http_server.begin_drain_at(stopped_at, drain_timeout);
                host.begin_serving_drain(drain_timeout);
                trino_server.begin_drain();
                crate::application::trace_shutdown_stage("client_drain_started");
                let graceful=tokio::time::timeout_at(limit.into(),
                    host.workload_observation().wait_until_no_root_responsibilities()).await;
                crate::application::trace_shutdown_stage("client_root_grace_returned");
                let end=if graceful.is_ok(){Instant::now().min(limit)}else{limit};
                let deadline=host.begin_final_stop(shutdown,end+cleanup_timeout,false);
                if graceful.is_err() {
                    host.cancel_governed_work_at_drain_deadline();
                    let _=tokio::time::timeout_at(deadline.into(),trino_server.drain_readers(end)).await;
                }
                session_factory.cancel_all(QueryCancellationReason::ServerShutdown);
                host.mark_serving_stopping();
                Ok(())
            }
            error = wait_for_coordinator_listener_failure(management_server, &mut trino_server, host) => {
                host.begin_final_stop(shutdown,Instant::now()+cleanup_timeout,true);
                management_server.metrics_http_server.begin_drain_at(Instant::now(), cleanup_timeout);
                host.begin_serving_drain(drain_timeout);
                trino_server.begin_drain();
                host.cancel_governed_work_at_drain_deadline();
                session_factory.cancel_all(QueryCancellationReason::ServerShutdown);
                host.mark_serving_stopping();
                Err(CoordinatorApplicationError::server(error))
            }
        }
    }.await;
    if result.is_err() {
        management_server.begin_final_cleanup(host, shutdown, cleanup_timeout);
    }
    // Management stays available while the application closes its state store.
    // Release SQL ownership here and interrupt unfinished request uploads.
    management_server.sql.send_replace(None);
    let deadline =
        host.begin_final_stop(shutdown, Instant::now() + cleanup_timeout, result.is_err());
    trino_server.finalize_at(
        deadline
            .checked_sub(cleanup_timeout)
            .unwrap_or_else(Instant::now),
    );
    crate::application::trace_shutdown_stage("client_listener_join_started");
    #[cfg(novarocks_dev_controls)]
    if let Some(session) = host.test_session.as_ref() {
        novarocks_native_adapter::role_test_control::hold(
            session.scope(),
            novarocks_dev_controls::ROLE_LISTENER_JOIN,
        )
        .await
        .map_err(CoordinatorApplicationError::server)?;
    }
    let stopped = trino_server
        .wait_stopped()
        .await
        .map_err(CoordinatorApplicationError::server);
    crate::application::trace_shutdown_stage("client_listener_join_returned");
    combine_server_and_shutdown(result, stopped)
}

// Design: ADR-0217 (docs/adr/ADR-0217-sole-trino-entry-and-application-owned-completion.md)
fn emit_coordinator_trino_ready(management: &CoordinatorManagementServer) {
    println!(
        "{} role=coordinator pid={} {} node_id={} environment={} process_id={}",
        novarocks_observation_markers::READY,
        std::process::id(),
        management.metrics_http_server.ready_fields(),
        management.identity.node_id(),
        management.environment,
        management.identity.process_id(),
    );
}

async fn wait_for_coordinator_listener_failure(
    management_server: &mut CoordinatorManagementServer,
    trino_server: &mut novarocks_trino_http::TrinoService,
    host: &CoordinatorApplicationHost,
) -> String {
    loop {
        if let Some(error) = trino_server.poll_failure() {
            return error;
        }
        if host.workload_progress_has_failed() {
            return "coordinator governed role service failed or exited unexpectedly".to_string();
        }
        match management_server.poll_failure() {
            Ok(Some(error)) => return format!("coordinator management listener failed: {error}"),
            Ok(None) => {}
            Err(error) => return format!("poll coordinator management listener failed: {error}"),
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

#[cfg(test)]
#[derive(Clone)]
struct CoordinatorTestServerConfig {
    state_store_input: Option<StateStoreHostInput>,
}

#[cfg(test)]
async fn run_coordinator_server_until_shutdown_with_ports<
    F,
    Host,
    OpenHost,
    OpenHostFuture,
    ExtractService,
    Service,
    Serve,
    ServeFuture,
    ShutdownHost,
    ShutdownHostFuture,
>(
    config: CoordinatorTestServerConfig,
    shutdown: F,
    open_host: OpenHost,
    extract_service: ExtractService,
    serve: Serve,
    shutdown_host: ShutdownHost,
) -> Result<(), CoordinatorApplicationError>
where
    F: Future<Output = ()> + Send,
    OpenHost: FnOnce(Option<StateStoreHostInput>) -> OpenHostFuture,
    OpenHostFuture: Future<Output = Result<Host, CoordinatorApplicationError>>,
    ExtractService: FnOnce(&Host) -> Service,
    Serve: FnOnce(CoordinatorTestServerConfig, Service, F) -> ServeFuture,
    ServeFuture: Future<Output = Result<(), CoordinatorApplicationError>>,
    ShutdownHost: FnOnce(Host) -> ShutdownHostFuture,
    ShutdownHostFuture: Future<Output = Result<(), CoordinatorApplicationError>>,
{
    let state_store_input = config.state_store_input.clone();
    let host = open_host(state_store_input).await?;
    let service = extract_service(&host);
    let server_result = serve(config, service, shutdown).await;
    let shutdown_result = shutdown_host(host).await;

    combine_server_and_shutdown(server_result, shutdown_result)
}

#[cfg(test)]
async fn run_coordinator_server_with_signal_and_ports<
    S,
    E,
    Host,
    OpenHost,
    OpenHostFuture,
    ExtractService,
    Service,
    Serve,
    ServeFuture,
    ShutdownHost,
    ShutdownHostFuture,
>(
    config: CoordinatorTestServerConfig,
    signal: S,
    open_host: OpenHost,
    extract_service: ExtractService,
    serve: Serve,
    shutdown_host: ShutdownHost,
) -> Result<(), CoordinatorApplicationError>
where
    S: Future<Output = Result<(), E>> + Send + 'static,
    E: std::fmt::Display + Send + 'static,
    OpenHost: FnOnce(Option<StateStoreHostInput>) -> OpenHostFuture,
    OpenHostFuture: Future<Output = Result<Host, CoordinatorApplicationError>>,
    ExtractService: FnOnce(&Host) -> Service,
    Serve: FnOnce(CoordinatorTestServerConfig, Service, ShutdownSignal) -> ServeFuture,
    ServeFuture: Future<Output = Result<(), CoordinatorApplicationError>>,
    ShutdownHost: FnOnce(Host) -> ShutdownHostFuture,
    ShutdownHostFuture: Future<Output = Result<(), CoordinatorApplicationError>>,
{
    let state_store_input = config.state_store_input.clone();
    let host = open_host(state_store_input).await?;
    let service = extract_service(&host);
    let server_result = run_server_until_signal(config, service, signal, serve).await;
    let shutdown_result = shutdown_host(host).await;

    combine_server_and_shutdown(server_result, shutdown_result)
}

fn combine_server_and_shutdown(
    server_result: Result<(), CoordinatorApplicationError>,
    shutdown_result: Result<(), CoordinatorApplicationError>,
) -> Result<(), CoordinatorApplicationError> {
    match (server_result, shutdown_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(server_error), Ok(())) => Err(server_error),
        (Ok(()), Err(shutdown_error)) => Err(shutdown_error),
        (Err(server_error), Err(shutdown_error)) => {
            #[cfg(novarocks_dev_controls)]
            return Err(server_error.with_role_cleanup(shutdown_error));
            #[cfg(not(novarocks_dev_controls))]
            Err(server_error.with_cleanup_context(shutdown_error))
        }
    }
}

#[cfg(test)]
async fn run_server_until_signal<S, E, Service, Serve, ServeFuture>(
    config: CoordinatorTestServerConfig,
    service: Service,
    signal: S,
    serve: Serve,
) -> Result<(), CoordinatorApplicationError>
where
    S: Future<Output = Result<(), E>> + Send + 'static,
    E: std::fmt::Display + Send + 'static,
    Serve: FnOnce(CoordinatorTestServerConfig, Service, ShutdownSignal) -> ServeFuture,
    ServeFuture: Future<Output = Result<(), CoordinatorApplicationError>>,
{
    let mut signal = Box::pin(signal);
    let initial_signal = std::future::poll_fn(|context| match signal.as_mut().poll(context) {
        Poll::Pending => Poll::Ready(None),
        Poll::Ready(result) => Poll::Ready(Some(result)),
    })
    .await;

    match initial_signal {
        Some(Ok(())) => return Ok(()),
        Some(Err(error)) => {
            return Err(CoordinatorApplicationError::server(format!(
                "Ctrl-C listener initialization failed: {error}"
            )));
        }
        None => {}
    }

    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
    let signal_result = Arc::new(Mutex::new(None));
    let signal_result_for_task = Arc::clone(&signal_result);
    let signal_task = tokio::spawn(async move {
        let result = signal.await.map_err(|error| error.to_string());
        *signal_result_for_task.lock().expect("signal result lock") = Some(result);
        let _ = shutdown_tx.send(());
    });

    let server_result = serve(
        config,
        service,
        Box::pin(async move {
            let _ = shutdown_rx.await;
        }),
    )
    .await;

    let completed_signal = signal_result.lock().expect("signal result lock").take();
    let Some(signal_result) = completed_signal else {
        signal_task.abort();
        let _ = signal_task.await;
        return server_result;
    };

    if let Err(error) = signal_task.await {
        return match server_result {
            Ok(()) => Err(CoordinatorApplicationError::server(format!(
                "Ctrl-C listener task failed: {error}"
            ))),
            Err(server_error) => Err(server_error),
        };
    }

    match (server_result, signal_result) {
        (Err(server_error), _) => Err(server_error),
        (Ok(()), Ok(())) => Ok(()),
        (Ok(()), Err(error)) => Err(CoordinatorApplicationError::server(format!(
            "Ctrl-C listener failed: {error}"
        ))),
    }
}

#[cfg(test)]
pub(crate) use tests::with_statement_service;

#[cfg(test)]
mod tests {
    use novarocks_query::api::ExecutionFailurePresentation;
    use std::num::NonZeroUsize;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    use novarocks_connector_api::connector::UnavailableMvStorageObservationPort;
    use novarocks_rpc_trust::{
        DeploymentId, RpcCallerSubject, RpcTransportMode, RpcTrust, ValidatedSharedSecret,
    };
    use novarocks_secret::SecretValue;
    use novarocks_workload_control::{WorkClass, WorkRequest};

    use super::{
        CoordinatorTestServerConfig, build_coordinator_query_session_factory,
        run_coordinator_server_until_shutdown_with_ports,
        run_coordinator_server_with_signal_and_ports,
        shutdown_coordinator_application_to_convergence,
        shutdown_coordinator_role_products_to_convergence,
    };
    use crate::state_store::testing::{
        input as test_state_store_input, registry as test_state_store_registry,
    };
    use crate::{
        application::{
            CoordinatorApplicationError, CoordinatorApplicationErrorKind,
            CoordinatorApplicationHost, CoordinatorExecutionConfig,
        },
        topology::ClusterWorkerOpenConfig,
    };
    use novarocks_catalog::{CatalogAdmission, CatalogDesiredStateSourceInput};
    use novarocks_native_adapter::CoordinatorRpcTransport;
    use novarocks_native_adapter::role_stop::role_stop_channel;
    use novarocks_query::protocol_delivery::QuerySessionOutput as StatementResult;
    use novarocks_query::serving_admission::{CoordinatorAdmissionError, CoordinatorServingState};
    use novarocks_query::session::{
        QuerySession, QuerySessionFactory, QuerySessionStatement, StatementSessionRequest,
    };
    use novarocks_query::session_error::QueryServiceErrorKind;

    #[tokio::test]
    async fn trino_prepared_headers_validate_before_statement_execution() {
        use novarocks_query::{
            cancellation::QueryCancellationReason, session_control::QueryControlService,
            session_value::StatementSessionError,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        struct NoExecution;
        impl QuerySessionFactory for NoExecution {
            fn check_client_registration(
                &self,
            ) -> Result<(), novarocks_query::session_error::QueryServiceError> {
                Ok(())
            }

            fn open_statement_session(
                &self,
                _: StatementSessionRequest,
            ) -> Result<Arc<dyn QuerySession>, StatementSessionError> {
                panic!("POST must not instantiate a session before the first GET")
            }
            fn cancel_all(&self, _: QueryCancellationReason) {}
        }

        async fn post(address: std::net::SocketAddr, definition: &str) -> String {
            let request = format!(
                "POST /v1/statement HTTP/1.1\r\nHost: localhost\r\nX-Trino-User: root\r\nX-Trino-Prepared-Statement: {definition}\r\nContent-Length: 9\r\nConnection: close\r\n\r\nEXECUTE p"
            );
            let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
            stream.write_all(request.as_bytes()).await.unwrap();
            let mut response = String::new();
            stream.read_to_string(&mut response).await.unwrap();
            response
        }

        let control = QueryControlService::new(Arc::new(
            novarocks_query::query_control::QueryApplicationControl::new(
                novarocks_cluster_types::testkit::coordinator_process_id(),
            ),
        ));
        let access = novarocks_http_access::HttpAccess::primary(
            novarocks_http_access::HttpRole::Coordinator,
            novarocks_http_access::ForwardedPolicy::Reject,
        );
        let mut listener = novarocks_trino_http::TrinoService::start(
            tokio::runtime::Handle::current(),
            &Default::default(),
            Arc::new(NoExecution),
            control,
            access,
        );
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        let routes = access
            .finish(listener.router())
            .layer(axum::Extension(crate::metrics::test_auth(true)));
        let task = tokio::spawn(async move { axum::serve(socket, routes).await.unwrap() });
        for invalid in ["missing-assignment", "p=SELECT+1%3BSELECT+2"] {
            assert!(post(address, invalid).await.starts_with("HTTP/1.1 400"));
        }
        let queued = post(address, "p=SELECT+1").await;
        assert!(queued.starts_with("HTTP/1.1 200"));
        assert!(queued.contains("nextUri"));
        task.abort();
        let _ = task.await;
        listener.finalize();
        listener.wait_stopped().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn trino_describe_output_delivers_every_descriptor_and_releases_batches() {
        use novarocks_query::session_value::{
            PreparedStatementDefinition, PreparedStatementSnapshot, SessionValue,
        };

        let registry = test_state_store_registry();
        let mut receiving = None;
        let mut host =
            CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                &mut receiving,
                Some(test_state_store_input("describe-output-local-budget")),
                &registry,
                CoordinatorExecutionConfig::new_for_test(
                    NonZeroUsize::new(1).unwrap(),
                    builtin_function_catalog(),
                    crate::application::test_constant_policy(),
                )
                .try_with_empty_provider_read_profile_for_test()
                .unwrap(),
                coordinator_backend_open_config(),
                Vec::new(),
                tokio::runtime::Handle::current(),
                test_rpc_trust(),
                CoordinatorRpcTransport::plaintext(),
            )
            .await
            .expect("open coordinator application host");
        let observation = host.workload_observation();
        let (session_factory, mut products) = build_coordinator_query_session_factory(
            &mut host,
            Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
            Arc::new(UnavailableMvStorageObservationPort),
        )
        .await
        .expect("build ready coordinator session factory");
        let mut prepared_source = "SELECT 1".to_owned();
        for _ in 1..65_537 {
            prepared_source.push_str(",1");
        }
        let prepared = PreparedStatementSnapshot::new(vec![(
            "p".into(),
            PreparedStatementDefinition::new(Arc::from(prepared_source)),
        )])
        .unwrap();
        let request = StatementSessionRequest::new(
            products.query_control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared("root").unwrap(),
            SessionValue::try_new(
                None,
                None,
                Vec::new(),
                None,
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts::default(),
                ),
            )
            .unwrap()
            .with_prepared_statements(prepared),
        );
        let session = session_factory.open_statement_session(request).unwrap();
        let statement = session
            .execute_statement("DESCRIBE OUTPUT p")
            .await
            .unwrap();
        let (output, terminal) = statement.into_parts();
        let StatementResult::GovernedQuery(result) = output else {
            panic!("expected a governed description, got {output:?}")
        };
        let (result, mut protocol) = result.into_parts();
        assert_eq!(result.row_count(), 65_537);
        let mut cursor = result.into_cursor();
        let mut bytes = vec![0; 65536];
        let mut pending = Vec::new();
        let mut ordinal = 0;
        loop {
            let turn = cursor.step(&mut bytes).unwrap();
            pending.extend_from_slice(&bytes[..turn.emitted_bytes]);
            let mut offset = 0;
            while pending.len() - offset >= 4 {
                let len =
                    u32::from_le_bytes(pending[offset..offset + 4].try_into().unwrap()) as usize;
                if pending.len() - offset < 4 + len {
                    break;
                }
                let row: &str =
                    std::str::from_utf8(&pending[offset + 4..offset + 4 + len]).unwrap();
                assert!(row.starts_with(&format!("[\"_col{ordinal}\",")), "{row}");
                offset += len + 4;
                ordinal += 1;
            }
            pending.drain(..offset);
            if turn.status == novarocks_result_render::RenderTurnStatus::InputComplete {
                break;
            }
        }
        assert!(pending.is_empty());
        assert_eq!(ordinal, 65_537);
        drop(cursor);
        let _ = protocol.seal_success_visibility();
        let _ = protocol.complete();
        terminal.complete();
        session.close();
        drop(session);
        drop(session_factory);

        tokio::time::timeout(Duration::from_secs(5), async {
            while observation.result_capacity_snapshot().held_positions != [0; 4] {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the last cursor releases its Local descriptor");
        drop(observation);
        shutdown_coordinator_role_products_to_convergence(
            &mut products,
            std::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .expect("shutdown coordinator role products");
        host.shutdown().await.expect("host shutdown");
    }

    pub(crate) async fn with_statement_service(
        limits: novarocks_workload_control::WorkloadConfig,
        termination_timeout: Duration,
        run: impl AsyncFnOnce(
            crate::query::CoordinatorQueryService,
            novarocks_workload_control::WorkloadObservationHandle,
            fn(
                &novarocks_query::session_control::QueryControlService,
                &str,
            ) -> StatementSessionRequest,
        ),
    ) {
        let state_store = test_state_store_input("statement-admission");
        let registry = test_state_store_registry();
        let mut host_receiving_7 = None;
        let mut host =
            CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                &mut host_receiving_7,
                Some(state_store),
                &registry,
                CoordinatorExecutionConfig::new_for_test(
                    std::num::NonZeroUsize::new(1).expect("non-zero runtime-filter workers"),
                    builtin_function_catalog(),
                    crate::application::test_constant_policy(),
                )
                .with_termination_timeout(termination_timeout)
                .with_statement_limits(limits),
                coordinator_backend_open_config(),
                Vec::new(),
                tokio::runtime::Handle::current(),
                test_rpc_trust(),
                CoordinatorRpcTransport::plaintext(),
            )
            .await
            .expect("open coordinator application host");
        let (session_factory, mut products) = build_coordinator_query_session_factory(
            &mut host,
            Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed system table declarations"),
            ),
            Arc::new(UnavailableMvStorageObservationPort),
        )
        .await
        .expect("build ready coordinator session factory");
        run(
            (*session_factory).clone(),
            host.workload_observation(),
            test_statement_request,
        )
        .await;
        drop(session_factory);
        shutdown_coordinator_role_products_to_convergence(
            &mut products,
            std::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap();
        host.shutdown().await.unwrap();
    }

    fn test_statement_request(
        control: &novarocks_query::session_control::QueryControlService,
        principal: &str,
    ) -> StatementSessionRequest {
        StatementSessionRequest::new(
            control.mint_client_query_id(),
            novarocks_query::identity::StatementIdentity::declared(principal).unwrap(),
            novarocks_query::session_value::SessionValue::try_new(
                None,
                None,
                Vec::new(),
                None,
                novarocks_result_types::ClientPresentationFamily::TrinoJson(
                    novarocks_result_types::TrinoJsonFacts::default(),
                ),
            )
            .unwrap(),
        )
    }

    fn settle_governed_completion(statement: QuerySessionStatement) {
        let (result, terminal) = statement.into_parts();
        if let StatementResult::GovernedError(result) = result {
            let (error, _protocol) = result.into_parts();
            panic!("statement returned an error before terminal OK: {error:?}");
        }
        let StatementResult::GovernedCompletion(result) = result else {
            panic!("successful statement must retain its owner through terminal OK");
        };
        let (completion, mut protocol) = result.into_parts();
        assert_eq!(completion.count(), None);
        let _ = protocol.seal_success_visibility();
        let _ = protocol.complete();
        terminal.complete();
    }

    fn test_rpc_trust() -> Arc<RpcTrust> {
        Arc::new(RpcTrust::new(
            DeploymentId::parse("coordinator-server-test").expect("deployment"),
            ValidatedSharedSecret::new(SecretValue::new("0123456789abcdef0123456789abcdef"))
                .expect("secret"),
            RpcCallerSubject::parse("fe@127.0.0.1:19040").expect("subject"),
            RpcTransportMode::Disabled,
        ))
    }

    fn builtin_function_catalog() -> Arc<novarocks_functions::EngineFunctionCatalog> {
        Arc::new(
            novarocks_builtin_functions::build_builtin_engine_function_catalog()
                .expect("builtin function catalog"),
        )
    }

    #[derive(Debug)]
    struct RecordingHostPort;

    #[derive(Clone, Debug)]
    struct RecordingServerPort {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RecordingServerPort {
        fn new(events: Arc<Mutex<Vec<&'static str>>>) -> Self {
            Self { events }
        }

        fn record(&self, event: &'static str) {
            self.events.lock().expect("events lock").push(event);
        }
    }

    fn coordinator_config() -> CoordinatorTestServerConfig {
        CoordinatorTestServerConfig {
            state_store_input: None,
        }
    }

    fn coordinator_backend_open_config() -> ClusterWorkerOpenConfig {
        ClusterWorkerOpenConfig::new(
            novarocks_cluster_types::ClusterRole::Coordinator,
            novarocks_cluster_types::NodeVersion::try_new("novarocks-test").unwrap(),
            Duration::from_secs(1),
            3,
        )
        .expect("valid coordinator backend config")
    }

    /// Answers whichever catalog instance the role binding carries, so the
    /// cutover test exercises the real scheduler-backed CREATE path without an
    /// object store.
    struct EchoingControlRoleFactory;

    impl novarocks_connector_api::connector::ConnectorControlRoleBindingFactory
        for EchoingControlRoleFactory
    {
        fn provider_id(&self) -> novarocks_connector_types::ConnectorProviderId {
            novarocks_connector_types::ConnectorProviderId::parse("iceberg")
                .expect("static provider ID")
        }

        fn normalize_and_validate(
            &self,
            properties: novarocks_connector_types::CatalogProperties,
        ) -> Result<
            novarocks_connector_api::connector::NormalizedCatalogProperties,
            novarocks_connector_api::connector::ConnectorMaterializationError,
        > {
            novarocks_connector_api::connector::NormalizedCatalogProperties::try_new(properties).map_err(
                |detail| novarocks_connector_api::connector::ConnectorMaterializationError::new(
                    novarocks_connector_api::connector::ConnectorMaterializationErrorClass::InvalidDefinition,
                    novarocks_connector_api::connector::ConnectorMaterializationRetryDisposition::UntilDefinitionChanges,
                    detail,
                ),
            )
        }

        fn open_catalog(
            &self,
            identity: novarocks_connector_api::connector::CatalogScopeIdentity,
        ) -> Arc<dyn novarocks_connector_api::connector::ProviderCatalogControlFactory> {
            Arc::new(EchoingCatalogFactory { identity })
        }
    }

    struct EchoingCatalogFactory {
        identity: novarocks_connector_api::connector::CatalogScopeIdentity,
    }

    impl novarocks_connector_api::connector::ProviderCatalogControlFactory for EchoingCatalogFactory {
        fn materialize(
            &self,
            properties: novarocks_connector_api::connector::NormalizedCatalogProperties,
            _context: novarocks_connector_api::connector::MaterializationContext,
        ) -> futures::future::BoxFuture<
            'static,
            Result<
                novarocks_connector_api::connector::ConnectorControlRoleBinding,
                novarocks_connector_api::connector::ConnectorMaterializationError,
            >,
        > {
            use futures::FutureExt;

            assert_eq!(
                properties.as_catalog_properties().provider_id(),
                self.identity.provider_id(),
            );
            assert_eq!(
                properties.handle().catalog_name(),
                self.identity.instance_id(),
            );

            async move {
                let control = novarocks_catalog::test_support::test_control_binding_for(
                    properties.handle().catalog_name().clone(),
                    1,
                )
                .with_catalog_properties(properties.as_catalog_properties().clone())
                .map_err(novarocks_connector_api::connector::ConnectorMaterializationError::from)?;
                novarocks_connector_api::connector::ConnectorControlRoleBinding::try_new(
                    properties,
                    Arc::new(control),
                    None,
                    None,
                )
                .map_err(novarocks_connector_api::connector::ConnectorMaterializationError::from)
            }
            .boxed()
        }
    }

    #[cfg(novarocks_dev_controls)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn development_catalog_ddl_uses_the_same_role_source_without_attachment_writes() {
        let state_store = test_state_store_input("cp2-cutover");
        let registry = test_state_store_registry();
        let mut host_receiving_9 = None;
        let mut host = CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
            &mut host_receiving_9,
            Some(state_store),
            &registry,
            CoordinatorExecutionConfig::new_for_test(
                std::num::NonZeroUsize::new(1).expect("non-zero runtime-filter workers"),
                builtin_function_catalog(),
                crate::application::test_constant_policy(),
            )
            .with_catalog_desired_state_source(CatalogDesiredStateSourceInput::DevMemory)
            .with_session_property_registry_for_test(Arc::new(
                novarocks_query::sql::session::registry::SessionPropertyRegistry::with_catalog_factories(vec![Arc::new(
                    novarocks_query::sql::session::registry::EmptyCatalogPropertyDeclarationFactory::new(
                        novarocks_connector_types::ConnectorProviderId::parse("iceberg").unwrap(),
                    ),
                )]).unwrap(),
            )),
            coordinator_backend_open_config(),
            vec![Arc::new(EchoingControlRoleFactory)],
            tokio::runtime::Handle::current(),
            test_rpc_trust(),
            CoordinatorRpcTransport::plaintext(),
        )
        .await
        .expect("open coordinator application host");
        let store = host.state_store().expect("coordinator StateStore");
        let attachments = novarocks_catalog::CatalogAttachmentRepository::open(
            Arc::clone(&store),
            host.run_policy(),
        )
        .await
        .expect("open catalog attachment repository");

        let (session_factory, mut products) = build_coordinator_query_session_factory(
            &mut host,
            Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed system table declarations"),
            ),
            Arc::new(UnavailableMvStorageObservationPort),
        )
        .await
        .expect("build ready coordinator session factory");
        let session = session_factory
            .open_statement_session(test_statement_request(
                &products.query_control,
                "cp2-cutover",
            ))
            .expect("open coordinator query session");
        let instance_id = novarocks_connector_types::ConnectorInstanceId::parse("warehouse")
            .expect("instance ID");

        let result = session
            .execute_statement(
                "CREATE CATALOG warehouse USING iceberg WITH (\"iceberg.catalog.type\" = 'rest', uri = 'http://127.0.0.1:1', warehouse = 'file:///catalog-test')",
            )
            .await
            .expect("CREATE CATALOG publishes the development definition");
        settle_governed_completion(result);
        assert!(attachments.get(&instance_id).await.unwrap().is_none());
        assert!(matches!(
            products.catalog_application.admit_catalog(&instance_id),
            CatalogAdmission::Ready(_)
        ));
        session.close();
        drop(session);
        let property_probe = || {
            StatementSessionRequest::new(
                products.query_control.mint_client_query_id(),
                novarocks_query::identity::StatementIdentity::declared("cp2-cutover").unwrap(),
                novarocks_query::session_value::SessionValue::try_new(
                    None,
                    None,
                    vec![("warehouse.trc5c_missing_property".into(), "1".into())],
                    None,
                    novarocks_result_types::ClientPresentationFamily::TrinoJson(
                        novarocks_result_types::TrinoJsonFacts::default(),
                    ),
                )
                .unwrap(),
            )
        };
        // Header admission observes the development catalog without inventing
        // a namespace capability for this catalog-only control fixture.
        let error = session_factory
            .open_statement_session(property_probe())
            .err()
            .expect("an admitted catalog with no such property must reject the property");
        let novarocks_query::session_value::StatementSessionError::Service(error) = error else {
            panic!("catalog property admission keeps its typed service error");
        };
        assert_eq!(
            error
                .user_error()
                .unwrap_or_else(|| panic!("catalog admission must retain a descriptor: {error:?}"))
                .code()
                .as_str(),
            "sql.admit.invalid_session_property"
        );

        let session = session_factory
            .open_statement_session(test_statement_request(
                &products.query_control,
                "cp2-cutover",
            ))
            .expect("open fresh statement session");
        let result = session
            .execute_statement("DROP CATALOG warehouse")
            .await
            .expect("DROP CATALOG retires the development catalog");
        settle_governed_completion(result);
        assert!(
            attachments
                .get(&instance_id)
                .await
                .expect("read attachment")
                .is_none(),
            "development DROP CATALOG must leave no StateStore attachment"
        );
        assert!(matches!(
            products.catalog_application.admit_catalog(&instance_id),
            CatalogAdmission::Absent
        ));
        session.close();
        drop(session);
        let error = session_factory
            .open_statement_session(property_probe())
            .err()
            .expect("a dropped catalog must be absent at session admission");
        let novarocks_query::session_value::StatementSessionError::Service(error) = error else {
            panic!("missing catalog admission keeps its typed service error");
        };
        assert_eq!(
            error
                .user_error()
                .unwrap_or_else(|| panic!("catalog admission must retain a descriptor: {error:?}"))
                .code()
                .as_str(),
            "sql.admit.session_catalog_not_found"
        );

        // Both statement entrypoints use the same immutable role mode.
        let typed_request = || test_statement_request(&products.query_control, "cp2-cutover");
        let session = session_factory
            .open_coordinator_statement_session(typed_request())
            .expect("open typed statement session");
        let rejected = session
            .execute_trino_one_statement(Arc::from(
                "CREATE CATALOG warehouse USING iceberg WITH (\"iceberg.catalog.type\" = 'rest', uri = 'http://127.0.0.1:1', warehouse = 'file:///catalog-test'); SELECT 1",
            ))
            .await;
        let Err(error) = rejected else {
            panic!("syntax rejection must precede catalog publication");
        };
        assert_eq!(
            error.user_error().unwrap().code().as_str(),
            "sql.parse.unexpected_token",
        );
        assert!(attachments.get(&instance_id).await.unwrap().is_none());
        session.close();
        drop(session);

        let session = session_factory
            .open_coordinator_statement_session(typed_request())
            .expect("open typed statement session");
        let created = session
            .execute_trino_one_statement(Arc::from(
                "CREATE CATALOG warehouse USING iceberg WITH (\"iceberg.catalog.type\" = 'rest', uri = 'http://127.0.0.1:1', warehouse = 'file:///catalog-test')",
            ))
            .await
            .expect("typed CREATE CATALOG admission");
        settle_governed_completion(created);
        assert!(attachments.get(&instance_id).await.unwrap().is_none());
        assert!(matches!(
            products.catalog_application.admit_catalog(&instance_id),
            CatalogAdmission::Ready(_)
        ));
        session.close();
        drop(session);

        let session = session_factory
            .open_coordinator_statement_session(typed_request())
            .expect("open typed statement session");
        let dropped = session
            .execute_trino_one_statement(Arc::from("DROP CATALOG warehouse"))
            .await
            .expect("typed DROP CATALOG admission");
        settle_governed_completion(dropped);
        assert!(attachments.get(&instance_id).await.unwrap().is_none());
        session.close();
        drop(session);

        // The ready session factory and this test's probe both hold StateStore references; the
        // host owns closing the deployment lock, so release them first.
        drop(attachments);
        drop(store);
        drop(session_factory);
        shutdown_coordinator_role_products_to_convergence(
            &mut products,
            std::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .expect("shutdown coordinator role products");
        host.shutdown().await.expect("host shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sqlx2_application_coordinator_services_inject_statistics_application_port() {
        let state_store = test_state_store_input("statistics-application-port");
        let registry = test_state_store_registry();
        let mut host_receiving_7 = None;
        let mut host =
            CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                &mut host_receiving_7,
                Some(state_store),
                &registry,
                CoordinatorExecutionConfig::new_for_test(
                    std::num::NonZeroUsize::new(1).expect("non-zero runtime-filter workers"),
                    builtin_function_catalog(),
                    crate::application::test_constant_policy(),
                ),
                coordinator_backend_open_config(),
                Vec::new(),
                tokio::runtime::Handle::current(),
                test_rpc_trust(),
                CoordinatorRpcTransport::plaintext(),
            )
            .await
            .expect("open coordinator application host");
        let (session_factory, mut products) = build_coordinator_query_session_factory(
            &mut host,
            Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed system table declarations"),
            ),
            Arc::new(UnavailableMvStorageObservationPort),
        )
        .await
        .expect("build ready coordinator session factory");
        let session = session_factory
            .open_statement_session(test_statement_request(
                &products.query_control,
                "statistics-binding",
            ))
            .expect("open coordinator query session");
        let result = session
            .execute_statement("ANALYZE system.metadata.materialized_views")
            .await
            .expect("configured statistics application selects the system-relation refusal");
        let (output, terminal) = result.into_parts();
        let StatementResult::GovernedError(result) = output else {
            panic!("ANALYZE refusal retains its governed statement")
        };
        let (error, mut protocol) = result.into_parts();
        assert_eq!(
            error
                .execution_failure()
                .unwrap()
                .descriptor()
                .descriptor
                .code
                .as_str(),
            "query.execution.unsupported"
        );
        assert!(error.failure_cause().is_some());
        let _ = protocol.fail();
        terminal.complete();

        session.close();
        drop(session);
        drop(session_factory);
        shutdown_coordinator_role_products_to_convergence(
            &mut products,
            std::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .expect("shutdown coordinator role products");
        host.shutdown()
            .await
            .expect("shutdown coordinator application host");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn role_products_inject_their_unique_mv_product_into_the_coordinator_adapter() {
        let state_store = test_state_store_input("mv-product-role-composition");
        let registry = test_state_store_registry();
        let mut host_receiving_6 = None;
        let mut host =
            CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                &mut host_receiving_6,
                Some(state_store),
                &registry,
                CoordinatorExecutionConfig::new_for_test(
                    std::num::NonZeroUsize::new(1).expect("non-zero runtime-filter workers"),
                    builtin_function_catalog(),
                    crate::application::test_constant_policy(),
                ),
                coordinator_backend_open_config(),
                Vec::new(),
                tokio::runtime::Handle::current(),
                test_rpc_trust(),
                CoordinatorRpcTransport::plaintext(),
            )
            .await
            .expect("open coordinator application host");
        let (session_factory, mut products) = build_coordinator_query_session_factory(
            &mut host,
            Arc::new(
                novarocks_query::system_tables::SystemTableRegistry::try_new([])
                    .expect("sealed system table declarations"),
            ),
            Arc::new(UnavailableMvStorageObservationPort),
        )
        .await
        .expect("build ready coordinator session factory");

        assert!(std::ptr::eq(
            products.mv_product_service.as_ref(),
            products.mv_service.product_service(),
        ));
        assert!(
            products
                .mv_product_service
                .keyed_readiness_service()
                .is_some(),
            "serving role product must retain the readiness state injected into its adapters"
        );

        drop(session_factory);
        shutdown_coordinator_role_products_to_convergence(
            &mut products,
            std::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .expect("shutdown coordinator role products");
        host.shutdown()
            .await
            .expect("shutdown coordinator application host");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ordinary_ddl_finishes_while_the_original_mv_projection_order_is_held() {
        use crate::query_execution::maintenance::io_admission::MetadataIoAdmission;
        use novarocks_catalog::{
            CatalogDesiredStateEntry, CatalogDesiredStateSnapshot, CatalogDesiredStateSourceMode,
        };
        use novarocks_connector_types::{
            CatalogHandle, CatalogVersion, ConnectorInstanceId, ConnectorProviderId,
        };
        use novarocks_failure_types::connector_reason::CatalogDdlFailure;
        use novarocks_iceberg::{
            IcebergControlRoleBindingFactory, access_binding::IcebergReadBinding,
            catalog_config::parse_catalog_configuration, novarocks_fs,
            resources::IcebergMetadataResources, role_binding::IcebergControlCatalogDeployment,
            testkit::rest_catalog::RestTestCatalog,
        };
        use novarocks_mv::{persistence::test_support::KeyedProjectionFixture, product::MvTarget};
        use novarocks_state_store::StateStoreProviderFactory;
        use novarocks_state_store_runtime::{
            StateStoreHostInput, StateStoreProviderRegistration, StateStoreProviderRegistry,
            StateStoreRunPolicy,
        };
        use novarocks_state_store_sqlite::{
            SQLITE_STATE_STORE_PROVIDER_ID, SqliteStateStoreProviderFactory,
        };
        use novarocks_workload_control::ResultWindowClass;
        use std::future::poll_fn;
        use std::task::Poll;

        let directory = tempfile::tempdir().unwrap();
        let store_path = directory.path().join("drop-ddl.sqlite");
        let mut registry = StateStoreProviderRegistry::new();
        registry
            .register(StateStoreProviderRegistration::new(
                SqliteStateStoreProviderFactory::new(store_path.clone())
                    .descriptor()
                    .to_owned(),
                move |_| {
                    Ok(Box::new(SqliteStateStoreProviderFactory::new(
                        store_path.clone(),
                    )))
                },
            ))
            .unwrap();
        let store = StateStoreHostInput {
            cluster_id: "drop-ddl-while-mv-order-held".into(),
            provider_id: SQLITE_STATE_STORE_PROVIDER_ID,
            limits: novarocks_state_store_sqlite::SQLITE_STATE_STORE_CAPACITY.limits(),
            run_policy: StateStoreRunPolicy::default(),
        };
        let rest = RestTestCatalog::start();
        let instance = ConnectorInstanceId::parse("ice").unwrap();
        let catalog = CatalogHandle::new(instance.clone(), CatalogVersion::from_bytes([7; 32]));
        let entry = CatalogDesiredStateEntry::from_static_deployment(
            catalog.clone(),
            ConnectorProviderId::parse("iceberg").unwrap(),
        )
        .unwrap();
        let snapshot = CatalogDesiredStateSnapshot::try_new(
            CatalogDesiredStateSourceMode::StaticFile,
            [entry],
        )
        .unwrap();
        let runtime = tokio::runtime::Handle::current();
        let resources = IcebergMetadataResources::new(
            IcebergReadBinding::new(
                None,
                novarocks_fs::FsAccessResolver::new(),
                Arc::new(novarocks_fs::TokioFileIoRuntime::new(runtime.clone())),
                novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
                Arc::new(novarocks_fs::TokioFileIoSpawner::new(runtime.clone())),
            ),
            runtime.clone(),
        );
        let iceberg =
            IcebergControlRoleBindingFactory::new(resources, NonZeroUsize::new(1).unwrap())
                .with_static_catalogs(
                    [(
                        catalog,
                        Arc::new(IcebergControlCatalogDeployment {
                            configuration: parse_catalog_configuration(
                                "ice",
                                &rest.catalog_properties(),
                            )
                            .unwrap(),
                            rest_access: None,
                            storage: None,
                        }),
                    )]
                    .into(),
                );
        let mut receiving = None;
        let mut host =
            CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                &mut receiving,
                Some(store),
                &registry,
                CoordinatorExecutionConfig::new_for_test(
                    NonZeroUsize::new(1).unwrap(),
                    builtin_function_catalog(),
                    crate::application::test_constant_policy(),
                )
                .try_with_empty_provider_read_profile_for_test()
                .unwrap()
                .with_catalog_desired_state_source(
                    CatalogDesiredStateSourceInput::StaticFile(snapshot),
                ),
                coordinator_backend_open_config(),
                vec![Arc::new(iceberg)],
                runtime,
                test_rpc_trust(),
                CoordinatorRpcTransport::plaintext(),
            )
            .await
            .unwrap();
        let (session_factory, mut products) = build_coordinator_query_session_factory(
            &mut host,
            Arc::new(novarocks_query::system_tables::SystemTableRegistry::try_new([]).unwrap()),
            Arc::new(UnavailableMvStorageObservationPort),
        )
        .await
        .unwrap();
        // Static deployment schedules provider materialization in the background.
        let catalog_ready = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(
                    products.catalog_application.admit_catalog(&instance),
                    CatalogAdmission::Ready(_)
                ) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        if catalog_ready.is_err() {
            let admission = products.catalog_application.admit_catalog(&instance);
            drop(session_factory);
            shutdown_coordinator_role_products_to_convergence(
                &mut products,
                std::time::Instant::now() + Duration::from_secs(1),
            )
            .await
            .unwrap();
            drop(products);
            host.shutdown().await.unwrap();
            panic!("static test catalog did not become ready: {admission:?}");
        }
        let execute = async |sql: &str| {
            let session = session_factory
                .open_statement_session(test_statement_request(&products.query_control, "drop-ddl"))
                .unwrap();
            let statement =
                tokio::time::timeout(Duration::from_secs(5), session.execute_statement(sql))
                    .await
                    .unwrap_or_else(|_| panic!("original SQL route did not finish: {sql}"))
                    .unwrap();
            (session, statement)
        };
        for sql in [
            "CREATE SCHEMA ice.sales",
            "CREATE TABLE ice.sales.to_drop (id BIGINT)",
            "CREATE TABLE ice.sales.to_alter (id BIGINT, removable BIGINT)",
        ] {
            let (session, statement) = execute(sql).await;
            settle_governed_completion(statement);
            session.close();
        }

        // Baseline dependency checking enumerates this physical projection
        // and takes the same projection-order mutex before consulting it.
        // The fixture seeds only the ordering witness; the tested DDL uses
        // the stock SQL entry and actual Iceberg catalog.
        let readiness = products
            .mv_product_service
            .keyed_readiness_service()
            .unwrap();
        let physical =
            MvTarget::from_parts(Some("ice"), "reporting", "__novarocks_mv_storage_witness");
        let facts = KeyedProjectionFixture::new(physical.clone(), Some(1))
            .build()
            .unwrap();
        readiness
            .seed_projection(uuid::Uuid::now_v7(), facts)
            .await
            .unwrap();
        let binding = host.state_store_original_binding().unwrap();
        let (root, window) = host
            .workload_root_admission()
            .try_begin_root_with_result(
                WorkRequest::new(WorkClass::Management),
                ResultWindowClass::Local,
            )
            .unwrap();
        let io =
            MetadataIoAdmission::for_original_source(&root.owner, binding.dependencies.clone())
                .unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| {
                if io.poll_progress(&root.owner, cx).unwrap() {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            }),
        )
        .await
        .unwrap();
        let mut original = binding.for_root(root.owner.scope()).unwrap();
        let context = original.context(Instant::now() + Duration::from_secs(20));
        let reader = readiness.in_execution(&context);
        let mut held = Box::pin(reader.load_ready(&physical));
        // With no competing reader or cooperative yield at the mutex,
        // Pending is the original SQLite read after acquiring the order.
        assert!(futures::poll!(tokio::task::unconstrained(held.as_mut())).is_pending());

        for sql in ["DROP SCHEMA ice.sales", "DROP SCHEMA ice.sales RESTRICT"] {
            let (session, statement) = execute(sql).await;
            let (output, receipt) = statement.into_parts();
            let StatementResult::GovernedError(output) = output else {
                panic!("expected the ordinary nonempty schema outcome for {sql}");
            };
            let (error, mut protocol) = output.into_parts();
            assert!(matches!(
                error.failure_cause().and_then(|cause| cause.downcast_ref::<CatalogDdlFailure>()),
                Some(CatalogDdlFailure::SchemaNotEmpty(message)) if message == "Cannot drop non-empty schema 'sales'"
            ));
            protocol.fail();
            receipt.complete();
            session.close();
        }
        for sql in [
            "ALTER TABLE ice.sales.to_alter DROP COLUMN removable",
            "DROP TABLE ice.sales.to_drop",
        ] {
            let (session, statement) = execute(sql).await;
            settle_governed_completion(statement);
            session.close();
        }
        // Receive the actual read and its original worker exit only after
        // the ordinary statements have returned their terminal results.
        let loaded = tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| {
                original.poll_progress(cx).unwrap();
                io.poll_continuing(cx).unwrap();
                held.as_mut().poll(cx)
            }),
        )
        .await
        .unwrap()
        .unwrap()
        .unwrap();
        assert_eq!(loaded.projection.facts.target(), physical);
        drop(held);
        drop(reader);
        drop(context);
        original.request_close();
        tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| original.poll_closed(cx)),
        )
        .await
        .unwrap()
        .unwrap();
        drop(original);
        tokio::time::timeout(
            Duration::from_secs(5),
            poll_fn(|cx| io.poll_quiescent(&root.owner, cx)),
        )
        .await
        .unwrap()
        .unwrap();
        drop(io);
        drop(window);
        root.owner.complete();
        root.business.release();
        drop(readiness);
        drop(session_factory);
        shutdown_coordinator_role_products_to_convergence(
            &mut products,
            std::time::Instant::now() + Duration::from_secs(1),
        )
        .await
        .unwrap();
        // Release the role product's repository before SQLite closes the instance.
        drop(products);
        host.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn host_opens_before_server_bind() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let host_port = RecordingServerPort::new(Arc::clone(&events));
        let server_port = RecordingServerPort::new(Arc::clone(&events));

        run_coordinator_server_until_shutdown_with_ports(
            coordinator_config(),
            async {},
            move |_| {
                host_port.record("host_open");
                async { Ok(RecordingHostPort) }
            },
            |_| (),
            move |_, (), shutdown| async move {
                server_port.record("server_bind");
                shutdown.await;
                Ok(())
            },
            |_| async { Ok(()) },
        )
        .await
        .expect("coordinator orchestration should succeed");

        assert_eq!(
            events.lock().expect("events lock").as_slice(),
            ["host_open", "server_bind"]
        );
    }

    #[tokio::test]
    async fn normal_shutdown_drains_server_before_store() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let server_port = RecordingServerPort::new(Arc::clone(&events));
        let shutdown_port = RecordingServerPort::new(Arc::clone(&events));

        run_coordinator_server_until_shutdown_with_ports(
            coordinator_config(),
            async {},
            |_| async { Ok(RecordingHostPort) },
            |_| (),
            move |_, (), shutdown| async move {
                server_port.record("server_started");
                shutdown.await;
                server_port.record("server_drained");
                Ok(())
            },
            move |_| async move {
                shutdown_port.record("store_shutdown");
                Ok(())
            },
        )
        .await
        .expect("coordinator orchestration should succeed");

        assert_eq!(
            events.lock().expect("events lock").as_slice(),
            ["server_started", "server_drained", "store_shutdown"]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn production_shutdown_has_a_finite_process_exit_boundary() {
        let registry = test_state_store_registry();
        let mut host_receiving_5 = None;
        let mut host =
            CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                &mut host_receiving_5,
                Some(test_state_store_input("server-bounded-shutdown-owner")),
                &registry,
                CoordinatorExecutionConfig::new_for_test(
                    NonZeroUsize::new(1).unwrap(),
                    builtin_function_catalog(),
                    crate::application::test_constant_policy(),
                ),
                coordinator_backend_open_config(),
                Vec::new(),
                tokio::runtime::Handle::current(),
                test_rpc_trust(),
                CoordinatorRpcTransport::plaintext(),
            )
            .await
            .expect("open coordinator application host");
        host.install_statement_control_for_test();
        let serving = host.serving_snapshot_reader();
        assert!(!serving.coordinator_serving_snapshot().base_ready());
        host.mark_workload_ready()
            .expect("open internal governed startup work");
        let snapshot = serving.coordinator_serving_snapshot();
        assert_eq!(
            snapshot.serving_state,
            novarocks_query::serving_admission::CoordinatorServingState::Starting
        );
        assert!(
            !snapshot.base_ready(),
            "internal authority cannot expose public readiness"
        );
        let management = host
            .workload_root_admission()
            .try_begin_root(WorkRequest::new(WorkClass::Management))
            .expect("mandatory startup may use a real Management Root");
        drop(management.business);
        management.owner.complete_after_terminal_cancel_settled();
        host.mark_ready().expect("mark coordinator host ready");
        assert!(serving.coordinator_serving_snapshot().base_ready());
        drop(serving);
        let work = host
            .workload_root_admission()
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit one governed root");
        let started = Instant::now();
        let shutdown_error = tokio::time::timeout(
            Duration::from_millis(100),
            shutdown_coordinator_application_to_convergence(
                &mut host,
                std::time::Instant::now() + Duration::from_millis(1),
            ),
        )
        .await
        .expect("production shutdown must reach its finite process-exit boundary")
        .expect_err("the first bounded deadline remains observable");
        assert!(started.elapsed() < Duration::from_millis(100));
        assert_eq!(
            shutdown_error.kind(),
            CoordinatorApplicationErrorKind::Shutdown
        );
        assert!(
            shutdown_error
                .to_string()
                .contains("shutdown deadline exceeded")
        );
        drop(work);
        // The explicit process-exit boundary makes every fail-closed local
        // owner drop-safe without waiting forever for the held responsibility.
        drop(host);
    }

    async fn open_serving_test_host(name: &str) -> CoordinatorApplicationHost {
        let registry = test_state_store_registry();
        let mut receiving = None;
        CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
            &mut receiving,
            Some(test_state_store_input(name)),
            &registry,
            CoordinatorExecutionConfig::new_for_test(
                NonZeroUsize::new(1).unwrap(),
                builtin_function_catalog(),
                crate::application::test_constant_policy(),
            ),
            coordinator_backend_open_config(),
            Vec::new(),
            tokio::runtime::Handle::current(),
            test_rpc_trust(),
            CoordinatorRpcTransport::plaintext(),
        )
        .await
        .expect("open coordinator application host")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn serving_drain_refuses_new_governed_roots() {
        let mut host = open_serving_test_host("server-drain-closes-root-admission").await;
        let (request, shutdown) = role_stop_channel();
        host.install_statement_control_for_test();
        assert!(
            host.mark_ready_before_stop(&shutdown)
                .expect("publish Ready")
        );

        let active = host
            .workload_root_admission()
            .try_begin_root(WorkRequest::new(WorkClass::Query))
            .expect("admit one root before drain");
        request.request();
        host.begin_serving_drain(Duration::from_secs(1));
        let serving = host.serving_snapshot_reader();
        assert_eq!(
            serving.coordinator_serving_phase().state,
            CoordinatorServingState::Draining
        );
        assert!(serving.coordinator_serving_phase().ever_ready);
        assert!(!serving.coordinator_base_ready());
        assert!(
            !host
                .mark_ready_before_stop(&shutdown)
                .expect("stop already accepted")
        );
        assert!(
            host.workload_root_admission()
                .try_begin_root(WorkRequest::new(WorkClass::Query))
                .is_err(),
            "serving drain must close the one governed root-admission authority"
        );
        drop(active.business);
        active.owner.complete();

        host.shutdown().await.expect("shutdown drained host");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_readiness_never_opens_admission_after_stop_or_installation_failure() {
        for (name, signal) in [
            ("server-startup-stop-before-ready", true),
            ("server-startup-installation-failure", false),
        ] {
            let mut host = open_serving_test_host(name).await;
            let (request, shutdown) = role_stop_channel();
            let admission = host.serving_lifecycle().admission();
            if signal {
                host.install_statement_control_for_test();
                request.request();
                assert!(
                    !host
                        .mark_ready_before_stop(&shutdown)
                        .expect("stop wins the cut")
                );
            } else {
                let error = host
                    .mark_ready_before_stop(&shutdown)
                    .expect_err("required control owner is missing");
                assert!(
                    error
                        .to_string()
                        .contains("original statement control was not installed")
                );
            }
            assert_eq!(admission.phase().state, CoordinatorServingState::Starting);
            assert!(!admission.phase().ever_ready);
            assert!(matches!(
                admission.register_session::<()>(|| panic!("startup leaked public admission")),
                Err(CoordinatorAdmissionError::NotReady { .. })
            ));
            for class in [WorkClass::Query, WorkClass::MaterializedView] {
                assert!(
                    host.workload_root_admission()
                        .try_begin_root(WorkRequest::new(class))
                        .is_err(),
                    "startup leaked a new ordinary Root"
                );
            }

            host.mark_serving_stopping();
            assert_eq!(admission.phase().state, CoordinatorServingState::Stopping);
            assert!(!admission.phase().ever_ready);
            host.shutdown()
                .await
                .expect("retire acquired startup resources");
        }
    }

    #[tokio::test]
    async fn startup_failure_still_shuts_host() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let shutdown_port = RecordingServerPort::new(Arc::clone(&events));

        let error = run_coordinator_server_until_shutdown_with_ports(
            coordinator_config(),
            std::future::pending::<()>(),
            |_| async { Ok(RecordingHostPort) },
            |_| (),
            |_, (), _| async { Err(CoordinatorApplicationError::server("core startup failed")) },
            move |_| async move {
                shutdown_port.record("store_shutdown");
                Ok(())
            },
        )
        .await
        .expect_err("core startup failure should be returned");

        assert_eq!(error.kind(), CoordinatorApplicationErrorKind::Server);
        assert!(error.to_string().contains("core startup failed"));
        assert_eq!(
            events.lock().expect("events lock").as_slice(),
            ["store_shutdown"]
        );
    }

    #[tokio::test]
    async fn server_and_shutdown_failure_preserve_server_error() {
        let error = run_coordinator_server_until_shutdown_with_ports(
            coordinator_config(),
            std::future::pending::<()>(),
            |_| async { Ok(RecordingHostPort) },
            |_| (),
            |_, (), _| async { Err(CoordinatorApplicationError::server("core server failed")) },
            |_| async { Err(CoordinatorApplicationError::server("store shutdown failed")) },
        )
        .await
        .expect_err("both failures should be returned");

        assert_eq!(error.kind(), CoordinatorApplicationErrorKind::Server);
        assert!(error.to_string().contains("core server failed"));
        assert!(
            error
                .to_string()
                .contains("cleanup failed: Server: store shutdown failed")
        );
    }

    #[tokio::test]
    async fn ctrl_c_listener_failure_shuts_host_without_server_bind() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let host_port = RecordingServerPort::new(Arc::clone(&events));
        let server_port = RecordingServerPort::new(Arc::clone(&events));
        let shutdown_port = RecordingServerPort::new(Arc::clone(&events));

        let error = run_coordinator_server_with_signal_and_ports(
            coordinator_config(),
            async { Err::<(), _>("Ctrl-C registration failed") },
            move |_| {
                host_port.record("host_open");
                async { Ok(RecordingHostPort) }
            },
            |_| (),
            move |_, (), _| async move {
                server_port.record("server_bind");
                Ok(())
            },
            move |_| async move {
                shutdown_port.record("store_shutdown");
                Ok(())
            },
        )
        .await
        .expect_err("Ctrl-C listener failure must be returned");

        assert_eq!(error.kind(), CoordinatorApplicationErrorKind::Server);
        assert!(error.to_string().contains("Ctrl-C registration failed"));
        assert_eq!(
            events.lock().expect("events lock").as_slice(),
            ["host_open", "store_shutdown"]
        );
    }

    #[tokio::test]
    async fn host_open_failure_does_not_bind_server() {
        let server_called = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let server_called_in_port = Arc::clone(&server_called);

        let error = run_coordinator_server_until_shutdown_with_ports(
            coordinator_config(),
            async {},
            |_| async {
                Err::<RecordingHostPort, _>(CoordinatorApplicationError::new(
                    CoordinatorApplicationErrorKind::ViewServiceOpen,
                    "corrupt coordinator view record",
                ))
            },
            |_| (),
            move |_, (), _| async move {
                server_called_in_port.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            },
            |_| async { Ok(()) },
        )
        .await
        .expect_err("host open failure must abort before server bind");

        assert_eq!(
            error.kind(),
            CoordinatorApplicationErrorKind::ViewServiceOpen
        );
        assert!(!server_called.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn full_process_config_passes_provider_neutral_state_store_input_to_host() {
        let mut config = coordinator_config();
        let input = test_state_store_input("coordinator-cluster");
        config.state_store_input = Some(input.clone());
        let captured = Arc::new(Mutex::new(None));
        let captured_in_port = Arc::clone(&captured);

        run_coordinator_server_until_shutdown_with_ports(
            config,
            async {},
            move |host_config| {
                *captured_in_port.lock().expect("captured config lock") = host_config;
                async { Ok(RecordingHostPort) }
            },
            |_| (),
            |_, (), shutdown| async move {
                shutdown.await;
                Ok(())
            },
            |_| async { Ok(()) },
        )
        .await
        .expect("coordinator orchestration should succeed");

        let captured = captured
            .lock()
            .expect("captured config lock")
            .clone()
            .expect("state store input");
        assert_eq!(captured, input);
    }

    #[cfg(all(unix, novarocks_dev_controls))]
    mod real_statement_entry_tests {
        use super::*;
        use anyhow::{Result, anyhow, ensure};
        use novarocks_dev_controls::liveness::{PreparedRoleSession, RunnerSession};
        use novarocks_dev_controls::session::{DomainGrant, SessionDeclaration, SessionRole};
        use novarocks_query::session::QuerySession;
        use novarocks_query::session_control::GovernedStatementFinishOutcome;
        use novarocks_query::session_error::QueryServiceError;
        use sha2::{Digest, Sha256};
        use std::os::unix::fs::PermissionsExt;

        fn complete_empty_provider_execution_config() -> Result<CoordinatorExecutionConfig> {
            CoordinatorExecutionConfig::new_for_test(
                NonZeroUsize::new(1).unwrap(),
                builtin_function_catalog(),
                crate::application::test_constant_policy(),
            )
            .try_with_empty_provider_read_profile_for_test()
            .map_err(anyhow::Error::new)
        }

        fn arm_real_entry(
            owner: &crate::preparation_diagnostics::StatementObservationOwner,
            token: &str,
            query: &novarocks_query::session_control::ClientQueryId,
            sql: &str,
        ) -> Result<()> {
            owner
                .arm(
                    crate::preparation_diagnostics::StatementObservationArmRequest {
                        run_token: token.to_owned(),
                        client_query_id: Some(query.to_string()),
                        sql_sha256: hex::encode(Sha256::digest(sql.as_bytes())),
                    },
                )
                .map_err(anyhow::Error::msg)
        }

        async fn actual_entry_error(
            control: &novarocks_query::session_control::QueryControlService,
            session: &dyn QuerySession,
            sql: &str,
        ) -> Result<QueryServiceError> {
            match session.execute_statement(sql).await {
                Err(error) => Ok(error),
                Ok(statement) => {
                    let (output, terminal) = statement.into_parts();
                    match output {
                        StatementResult::GovernedError(result) => {
                            let (error, mut protocol) = result.into_parts();
                            let token = protocol.statement_token();
                            let finish = protocol.fail();
                            terminal.complete();
                            let token = token.ok_or_else(|| {
                                anyhow!("governed error lost its original statement token")
                            })?;
                            let inactive = control.cancel_session_statement(
                                token.session(),
                                novarocks_query::cancellation::QueryCancellationReason::ClientCancelRequested,
                            );
                            ensure!(matches!(inactive,
                                novarocks_query::session_control::QueryCancelOutcome::NoActiveStatement),
                                "original protocol terminal retained an active statement: {inactive:?}");
                            if matches!(finish, GovernedStatementFinishOutcome::Stale) {
                                return Err(anyhow::Error::new(error).context(
                                    "real error protocol failed to finish its statement",
                                ));
                            }
                            Ok(error)
                        }
                        output => {
                            drop(output);
                            terminal.complete();
                            Err(anyhow!(
                                "selected entry unexpectedly returned a successful result"
                            ))
                        }
                    }
                }
            }
        }

        fn real_entry_request(
            query: novarocks_query::session_control::ClientQueryId,
            principal: &str,
        ) -> StatementSessionRequest {
            StatementSessionRequest::new(
                query,
                novarocks_query::identity::StatementIdentity::declared(principal).unwrap(),
                novarocks_query::session_value::SessionValue::try_new(
                    None,
                    None,
                    vec![("query_max_run_time".into(), "1s".into())],
                    None,
                    novarocks_result_types::ClientPresentationFamily::TrinoJson(
                        novarocks_result_types::TrinoJsonFacts::default(),
                    ),
                )
                .unwrap(),
            )
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn real_unbound_arm_cannot_move_to_replacement_query() -> Result<()> {
            run_unbound_entry_case(false).await
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn real_unbound_permission_cannot_retarget_sql_through_drain_and_rearm() -> Result<()>
        {
            run_unbound_entry_case(true).await
        }

        async fn run_unbound_entry_case(rearm: bool) -> Result<()> {
            let execution_config = complete_empty_provider_execution_config()?;
            let directory = tempfile::Builder::new()
                .prefix("g2-real-entry-")
                .tempdir_in("/tmp")?;
            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
            let mut grants = vec![DomainGrant {
                domain: "statement-observation".into(),
                grant_id: "observe-real-entry".into(),
                parameters: serde_json::json!({"action":"observe", "bearer_secret":"0123456789abcdef0123456789abcdef"}),
            }];
            // These bind grants freeze statement ownership without inventing a BE
            // receipt or a QueryExecutionId. This test fails before placement.
            {
                let token = "first-entry";
                grants.push(DomainGrant {
                    domain: "native".into(),
                    grant_id: format!("bind-{token}"),
                    parameters: serde_json::json!({
                        "action":"bind-create-task-ack-drop", "root":directory.path(),
                        "backend_index":0, "statement_run_token":token,
                        "target_session_id":"unpublished-backend-entry",
                        "target_process_receipt":directory.path().join("unpublished-be.receipt.json"),
                    }),
                });
            }
            let declaration = SessionDeclaration {
                schema_version: 1,
                session_id: "real-entry-fe".into(),
                launch_id: "real-entry-launch".into(),
                role: SessionRole::Coordinator,
                lifetime_millis: 30_000,
                liveness_socket: directory.path().join("live.sock"),
                handshake_secret: "0123456789abcdef0123456789abcdef".into(),
                domain_grants: grants,
            };
            let path = directory.path().join("declaration.json");
            declaration.write_private(&path)?;
            let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)?;
            let mut runner = RunnerSession::start(declaration)?;
            let registry = test_state_store_registry();
            let mut host_receiving_3 = None;
            let opened =
                CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                    &mut host_receiving_3,
                    Some(test_state_store_input("g2-real-entry")),
                    &registry,
                    execution_config.with_test_session(
                        crate::test_session::CoordinatorTestSessionConfig::new(prepared),
                    ),
                    coordinator_backend_open_config(),
                    Vec::new(),
                    tokio::runtime::Handle::current(),
                    test_rpc_trust(),
                    CoordinatorRpcTransport::plaintext(),
                )
                .await;
            let mut host = match opened {
                Ok(host) => host,
                Err(primary) => {
                    let cleanup = runner.end_and_join();
                    return Err(anyhow!("{primary}; runner cleanup: {cleanup:?}"));
                }
            };
            let built = build_coordinator_query_session_factory(
                &mut host,
                Arc::new(
                    novarocks_query::system_tables::SystemTableRegistry::try_new([])
                        .expect("sealed system table declarations"),
                ),
                Arc::new(UnavailableMvStorageObservationPort),
            )
            .await;
            let (session_factory, mut products) = match built {
                Ok(products) => products,
                Err(primary) => {
                    let host_cleanup = host.shutdown().await;
                    let runner_cleanup = runner.end_and_join();
                    return Err(anyhow!(
                        "{primary}; host cleanup: {host_cleanup:?}; runner cleanup: {runner_cleanup:?}"
                    ));
                }
            };
            let mut sessions = Vec::<Arc<dyn QuerySession>>::new();
            let primary: Result<()> = async {
                ensure!(
                    host.worker_topology_port().snapshot()?.targets().is_empty(),
                    "the preallocation check must use the actual empty topology"
                );
                let controls = host
                    .test_session
                    .as_ref()
                    .ok_or_else(|| anyhow!("missing actual role session"))?;
                let owner = controls
                    .statement
                    .as_ref()
                    .ok_or_else(|| anyhow!("missing actual observation owner"))?;
                let scope = controls.scope().clone();
                let original_query = products.query_control.mint_client_query_id();
                let selected_sql = if rearm { "SELECT" } else { "SELECT 1" };
                arm_real_entry(owner, "first-entry", &original_query, selected_sql)?;
                let original = session_factory.open_statement_session(real_entry_request(
                    original_query,
                    "unbound-original",
                ))?;
                sessions.push(original.clone());
                ensure!(
                    owner
                        .peek("first-entry")
                        .map_err(anyhow::Error::msg)?
                        .work_id
                        .is_none(),
                    "the selected arm must still be unbound before its first matching statement"
                );
                if rearm {
                    let parse = actual_entry_error(
                        &products.query_control,
                        original.as_ref(),
                        selected_sql,
                    )
                    .await?;
                    ensure!(parse.kind() == QueryServiceErrorKind::Parse, "{parse}");
                    ensure!(
                        owner
                            .peek("first-entry")
                            .map_err(anyhow::Error::msg)?
                            .work_id
                            .is_none(),
                        "the parser failure unexpectedly allocated a statement"
                    );
                    owner.drain("first-entry").map_err(anyhow::Error::msg)?;
                }
                original.close();
                let replacement_query = products.query_control.mint_client_query_id();
                if rearm {
                    arm_real_entry(owner, "first-entry", &replacement_query, "SELECT 1")?;
                }
                let replacement = session_factory.open_statement_session(real_entry_request(
                    replacement_query,
                    "unbound-replacement",
                ))?;
                sessions.push(replacement.clone());
                // Registration freezes the selected input. A rejected observation
                // remains a journal error and cannot refuse the product session.
                let error =
                    actual_entry_error(&products.query_control, replacement.as_ref(), "SELECT 1")
                        .await?;
                ensure!(error.kind() == QueryServiceErrorKind::Timeout, "{error}");
                if rearm {
                    let refusal = owner
                        .peek("first-entry")
                        .err()
                        .ok_or_else(|| anyhow!("replacement input must be refused"))?;
                    ensure!(
                        refusal.contains("Original statement input replacement refused"),
                        "unexpected finite input refusal: {refusal}"
                    );
                } else {
                    let old = owner.peek("first-entry").map_err(anyhow::Error::msg)?;
                    ensure!(
                        old.work_id.is_none(),
                        "the original unbound arm moved to a replacement query: work_id={:?}",
                        old.work_id
                    );
                    ensure!(
                        old.execution_id.is_none()
                            && old.logical_execution_id.is_none()
                            && old.attempt_id.is_none()
                            && old.snapshot.is_none(),
                        "an abandoned arm acquired replacement execution evidence"
                    );
                }
                ensure!(
                    scope
                        .observations()
                        .iter()
                        .all(|event| event.domain != "native"),
                    "replacement observation caused a backend authority claim/hit"
                );
                ensure!(
                    !directory
                        .path()
                        .join("unpublished-be.receipt.json")
                        .exists(),
                    "the entry test fabricated a backend receipt"
                );
                Ok(())
            }
            .await;
            for session in &sessions {
                session.close();
            }
            drop(sessions);
            drop(session_factory);
            let products_cleanup = shutdown_coordinator_role_products_to_convergence(
                &mut products,
                std::time::Instant::now() + Duration::from_secs(1),
            )
            .await;
            let host_cleanup = host.shutdown().await;
            let runner_cleanup = runner.end_and_join();
            let failures = [
                products_cleanup.map_err(|error| error.to_string()),
                host_cleanup.map_err(|error| error.to_string()),
                runner_cleanup.map_err(|error| error.to_string()),
            ]
            .into_iter()
            .filter_map(Result::err)
            .collect::<Vec<_>>();
            match (primary, failures.is_empty()) {
                (Ok(()), true) => Ok(()),
                (Err(primary), true) => Err(primary),
                (Ok(()), false) => Err(anyhow!(
                    "real entry cleanup failed: {}",
                    failures.join("; ")
                )),
                (Err(primary), false) => {
                    Err(primary.context(format!("real entry cleanup: {}", failures.join("; "))))
                }
            }
        }

        fn actual_statement_identity(
            work_id: Option<&str>,
        ) -> Result<(novarocks_query::session_control::ClientQueryId, u64, u64)> {
            let fields = work_id
                .ok_or_else(|| anyhow!("real statement entry did not bind"))?
                .split(':')
                .collect::<Vec<_>>();
            ensure!(
                fields.len() == 4 && fields[0] == "client-query",
                "invalid statement work identity"
            );
            let query = novarocks_query::session_control::ClientQueryId::parse(fields[1])
                .map_err(anyhow::Error::msg)?;
            let epoch = fields[2].parse()?;
            let generation = fields[3].parse()?;
            ensure!(
                epoch > 0 && generation > 0,
                "statement identity must be owner allocated"
            );
            Ok((query, epoch, generation))
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn real_entry_finite_input_survives_unbound_drain_and_bound_successors() -> Result<()>
        {
            let execution_config = complete_empty_provider_execution_config()?;
            let directory = tempfile::Builder::new()
                .prefix("g2-real-entry-")
                .tempdir_in("/tmp")?;
            std::fs::set_permissions(directory.path(), std::fs::Permissions::from_mode(0o700))?;
            let mut grants = vec![DomainGrant {
                domain: "statement-observation".into(),
                grant_id: "observe-real-entry".into(),
                parameters: serde_json::json!({"action":"observe", "bearer_secret":"0123456789abcdef0123456789abcdef"}),
            }];
            // These bind grants freeze statement ownership without inventing a BE
            // receipt or a QueryExecutionId. This test fails before placement.
            for token in ["first-entry", "independent-entry"] {
                grants.push(DomainGrant {
                    domain: "native".into(),
                    grant_id: format!("bind-{token}"),
                    parameters: serde_json::json!({
                        "action":"bind-create-task-ack-drop", "root":directory.path(),
                        "backend_index":0, "statement_run_token":token,
                        "target_session_id":"unpublished-backend-entry",
                        "target_process_receipt":directory.path().join("unpublished-be.receipt.json"),
                    }),
                });
            }
            let declaration = SessionDeclaration {
                schema_version: 1,
                session_id: "real-entry-fe".into(),
                launch_id: "real-entry-launch".into(),
                role: SessionRole::Coordinator,
                lifetime_millis: 30_000,
                liveness_socket: directory.path().join("live.sock"),
                handshake_secret: "0123456789abcdef0123456789abcdef".into(),
                domain_grants: grants,
            };
            let path = directory.path().join("declaration.json");
            declaration.write_private(&path)?;
            let prepared = PreparedRoleSession::read_and_claim(&path, SessionRole::Coordinator)?;
            let mut runner = RunnerSession::start(declaration)?;
            let registry = test_state_store_registry();
            let mut host_receiving_2 = None;
            let opened =
                CoordinatorApplicationHost::open_with_role_factories_and_state_store_registry(
                    &mut host_receiving_2,
                    Some(test_state_store_input("g2-real-entry")),
                    &registry,
                    execution_config.with_test_session(
                        crate::test_session::CoordinatorTestSessionConfig::new(prepared),
                    ),
                    coordinator_backend_open_config(),
                    Vec::new(),
                    tokio::runtime::Handle::current(),
                    test_rpc_trust(),
                    CoordinatorRpcTransport::plaintext(),
                )
                .await;
            let mut host = match opened {
                Ok(host) => host,
                Err(primary) => {
                    let cleanup = runner.end_and_join();
                    return Err(
                        anyhow::Error::new(primary).context(format!("runner cleanup: {cleanup:?}"))
                    );
                }
            };
            let built = build_coordinator_query_session_factory(
                &mut host,
                Arc::new(
                    novarocks_query::system_tables::SystemTableRegistry::try_new([])
                        .expect("sealed system table declarations"),
                ),
                Arc::new(UnavailableMvStorageObservationPort),
            )
            .await;
            let (session_factory, mut products) = match built {
                Ok(products) => products,
                Err(primary) => {
                    let host_cleanup = host.shutdown().await;
                    let runner_cleanup = runner.end_and_join();
                    return Err(anyhow::Error::new(primary).context(format!(
                        "host cleanup: {host_cleanup:?}; runner cleanup: {runner_cleanup:?}"
                    )));
                }
            };
            let mut sessions = Vec::<Arc<dyn QuerySession>>::new();
            let primary: Result<()> = async {
                ensure!(
                    host.worker_topology_port().snapshot()?.targets().is_empty(),
                    "the preallocation check must use the actual empty topology"
                );
                let controls = host
                    .test_session
                    .as_ref()
                    .ok_or_else(|| anyhow!("missing actual role session"))?;
                let owner = controls
                    .statement
                    .as_ref()
                    .ok_or_else(|| anyhow!("missing actual observation owner"))?;
                let scope = controls.scope().clone();
                let original_query = products.query_control.mint_client_query_id();
                arm_real_entry(owner, "first-entry", &original_query, "SELECT 1")?;
                let original = session_factory.open_statement_session(real_entry_request(
                    original_query,
                    "complement-original",
                ))?;
                sessions.push(original.clone());
                let unrelated = session_factory.open_statement_session(real_entry_request(
                    products.query_control.mint_client_query_id(),
                    "complement-unrelated",
                ))?;
                sessions.push(unrelated.clone());
                let foreign =
                    actual_entry_error(&products.query_control, unrelated.as_ref(), "SELECT 1")
                        .await?;
                ensure!(
                    foreign.kind() == QueryServiceErrorKind::Timeout,
                    "{foreign}"
                );
                ensure!(
                    owner
                        .peek("first-entry")
                        .map_err(anyhow::Error::msg)?
                        .work_id
                        .is_none(),
                    "unrelated query stole the finite nomination"
                );
                let different_sql =
                    actual_entry_error(&products.query_control, original.as_ref(), "SELECT 2")
                        .await?;
                ensure!(
                    different_sql.kind() == QueryServiceErrorKind::Timeout,
                    "{different_sql}"
                );
                let unbound = owner.drain("first-entry").map_err(anyhow::Error::msg)?;
                ensure!(
                    unbound.work_id.is_none()
                        && unbound.execution_id.is_none()
                        && unbound.logical_execution_id.is_none()
                        && unbound.attempt_id.is_none()
                        && unbound.snapshot.is_none(),
                    "an unmatched statement acquired selected evidence"
                );
                original.close();
                let replacement_query = products.query_control.mint_client_query_id();
                arm_real_entry(owner, "first-entry", &replacement_query, "SELECT 1")?;
                let replacement = session_factory.open_statement_session(real_entry_request(
                    replacement_query,
                    "complement-replacement",
                ))?;
                sessions.push(replacement.clone());
                let error =
                    actual_entry_error(&products.query_control, replacement.as_ref(), "SELECT 1")
                        .await?;
                ensure!(error.kind() == QueryServiceErrorKind::Timeout, "{error}");
                let refusal = owner
                    .peek("first-entry")
                    .err()
                    .ok_or_else(|| anyhow!("original input is immutable"))?;
                ensure!(
                    refusal.contains("Original statement input replacement refused"),
                    "unexpected unbound input refusal: {refusal}"
                );
                ensure!(
                    owner.drain("first-entry").is_err(),
                    "drain lost the retained binding error"
                );

                // A separately declared permission still binds a fresh real statement.
                let independent_query = products.query_control.mint_client_query_id();
                arm_real_entry(owner, "independent-entry", &independent_query, "SELECT 1")?;
                let independent = session_factory.open_statement_session(real_entry_request(
                    independent_query.clone(),
                    "complement-independent",
                ))?;
                sessions.push(independent.clone());
                let first =
                    actual_entry_error(&products.query_control, independent.as_ref(), "SELECT 1")
                        .await?;
                ensure!(first.kind() == QueryServiceErrorKind::Timeout, "{first}");
                let bound = owner
                    .peek("independent-entry")
                    .map_err(anyhow::Error::msg)?;
                let first_id = actual_statement_identity(bound.work_id.as_deref())?;
                ensure!(
                    first_id.0 == independent_query,
                    "nomination differs from the actual client query"
                );
                ensure!(
                    bound.execution_id.is_none()
                        && bound.logical_execution_id.is_none()
                        && bound.attempt_id.is_none()
                        && bound.snapshot.is_none(),
                    "preallocation failure invented execution or completion"
                );
                let later = session_factory.open_statement_session(real_entry_request(
                    products.query_control.mint_client_query_id(),
                    "complement-later",
                ))?;
                sessions.push(later.clone());
                let error =
                    actual_entry_error(&products.query_control, later.as_ref(), "SELECT 1").await?;
                ensure!(error.kind() == QueryServiceErrorKind::Timeout, "{error}");
                ensure!(
                    owner
                        .peek("independent-entry")
                        .map_err(anyhow::Error::msg)?
                        .work_id
                        == bound.work_id,
                    "a bound journal rolled forward to another client query"
                );
                owner
                    .drain("independent-entry")
                    .map_err(anyhow::Error::msg)?;
                let successor_query = products.query_control.mint_client_query_id();
                arm_real_entry(owner, "independent-entry", &successor_query, "SELECT 1")?;
                let successor = session_factory.open_statement_session(real_entry_request(
                    successor_query,
                    "complement-successor",
                ))?;
                sessions.push(successor.clone());
                let error =
                    actual_entry_error(&products.query_control, successor.as_ref(), "SELECT 1")
                        .await?;
                ensure!(error.kind() == QueryServiceErrorKind::Timeout, "{error}");
                let refusal = owner
                    .peek("independent-entry")
                    .err()
                    .ok_or_else(|| anyhow!("bound input cannot be replaced"))?;
                ensure!(
                    refusal.contains("Original statement input replacement refused"),
                    "unexpected bound input refusal: {refusal}"
                );
                ensure!(
                    scope
                        .observations()
                        .iter()
                        .all(|event| event.domain != "native"),
                    "nomination or observation consumed backend authority"
                );
                ensure!(
                    !directory
                        .path()
                        .join("unpublished-be.receipt.json")
                        .exists(),
                    "the entry test fabricated a backend receipt"
                );
                Ok(())
            }
            .await;
            for session in &sessions {
                session.close();
            }
            drop(sessions);
            drop(session_factory);
            let products_cleanup = shutdown_coordinator_role_products_to_convergence(
                &mut products,
                std::time::Instant::now() + Duration::from_secs(1),
            )
            .await;
            let host_cleanup = host.shutdown().await;
            let runner_cleanup = runner.end_and_join();
            let failures = [
                products_cleanup.map_err(|error| error.to_string()),
                host_cleanup.map_err(|error| error.to_string()),
                runner_cleanup.map_err(|error| error.to_string()),
            ]
            .into_iter()
            .filter_map(Result::err)
            .collect::<Vec<_>>();
            match (primary, failures.is_empty()) {
                (Ok(()), true) => Ok(()),
                (Err(primary), true) => Err(primary),
                (Ok(()), false) => Err(anyhow!(
                    "real entry cleanup failed: {}",
                    failures.join("; ")
                )),
                (Err(primary), false) => {
                    Err(primary.context(format!("real entry cleanup: {}", failures.join("; "))))
                }
            }
        }
    }
}
