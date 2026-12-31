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

use anyhow::{Context, anyhow};
use std::num::NonZeroUsize;
use std::time::Duration;

use crate::app_config::NovaRocksConfig;
use crate::roles::coordinator::CoordinatorRoleConfig;
use crate::rpc_trust::{RpcTrustSnapshot, RpcTrustTransport};
use novarocks_attempt::config::TaskUpdateRetryPolicy;
use novarocks_connector_api::connector::{
    ConnectorControlPlanningPin, ConnectorPreparedCreateDocumentTarget, ConnectorRequestContext,
    ConnectorTableMetadata, MvCreatedTargetObservation, MvMaintenanceMetadataObservation,
    MvObservedField, MvObservedMaintenancePolicy, MvObservedPartitionField,
    MvObservedPartitionSpec, MvObservedPartitionTransform, MvObservedRefreshMarker,
    MvObservedSnapshot, MvObservedSourceField, MvRefreshBaseObservation,
    MvRefreshTargetObservation, MvSchemaValidationObservation, MvSourceBindingObservation,
    MvSourceFieldPath, MvSourceSchemaObservation, MvStorageObservationPort,
};
use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};
use novarocks_connector_types::{
    MvCurrentStorageMapping, MvObservedStorageMapping, MvStorageColumnRequest,
};
use novarocks_coordinator::{
    CoordinatorApplicationOpenConfig, CoordinatorCapacityInputs, CoordinatorExecutionConfig,
    CoordinatorLogicalExecutionRuntimeConfig, CoordinatorManagementConfig,
    CoordinatorQueryControlTimeouts, CoordinatorServingConfig, CoordinatorWorkloadCapacityProfile,
};
use novarocks_coordinator_rpc::CoordinatorTaskTransportBudget;
use novarocks_execution::runtime::execution_runtime::ExecutionRuntimeConfig;
use novarocks_fs::{
    FsAccessResolver, FsAccessResources, ObjectStoreProviderPool, ObjectStoreProviderPoolOptions,
    TokioFileIoRuntime, TokioFileIoSpawner,
};
use novarocks_iceberg::access_binding::IcebergReadBinding;
use novarocks_iceberg::resources::IcebergExecutionResources;
use novarocks_iceberg::storage_inspector::{
    IcebergStorageInspector, IcebergStoragePartitionTransform,
};
use novarocks_query::coordination::{LogicalExecutionRowsConfig, LogicalExecutionSupervisorConfig};
use novarocks_query::cpu::CoordinatorCpuExecutorConfig;
use novarocks_worker_server::worker_application::{BackendCatalogDeployment, WorkerServerConfig};

use novarocks_cluster_types::NodeVersion;
use novarocks_execution_types::OperationWaitCaps;
use novarocks_query_admission::AdmissionConfig;

use crate::connector_manifest::ConnectorManifest;
use crate::scan_io::ScanIoServices;
use crate::static_plan::ServerStaticPlan;
use novarocks_execution::runtime::function_set::{
    ExecutionFunctionSetBuilder, SealedExecutionFunctionSet,
};

/// Seals the process metadata and its installed pure owners from the builtin
/// declarations and the original Iceberg function bundle.
pub fn compose_process_function_set() -> anyhow::Result<std::sync::Arc<SealedExecutionFunctionSet>>
{
    let mut builder = ExecutionFunctionSetBuilder::new();
    novarocks_builtin_functions::contribute_builtin_functions(builder.catalog_builder_mut())
        .map_err(|error| anyhow!("contribute builtin function metadata: {error}"))?;
    novarocks_functions::FunctionBundleContributor::contribute(
        &novarocks_iceberg_functions::IcebergFunctionBundle,
        builder.catalog_builder_mut(),
    )
    .map_err(|error| anyhow!("contribute Iceberg function metadata: {error}"))?;
    novarocks_functions::FunctionBundleContributor::contribute(
        &novarocks_iceberg::IcebergBucketFunctions,
        builder.catalog_builder_mut(),
    )
    .map_err(|error| anyhow!("contribute Iceberg bucket: {error}"))?;
    Ok(std::sync::Arc::new(builder.seal().map_err(|error| {
        anyhow!("seal process engine function set: {error}")
    })?))
}

#[derive(Clone, Copy, Debug, Default)]
pub struct IcebergMvStorageObservationAdapter {
    inspector: IcebergStorageInspector,
}

/// Map the inspector's partition facts onto the SPI observation projection.
///
/// Shared by the created-target, schema-validation, and refresh-target
/// observations so these sealed connector facts cannot drift.
fn mv_partition_observation(
    observed: novarocks_iceberg::storage_inspector::IcebergStoragePartitionContract,
) -> MvObservedPartitionSpec {
    MvObservedPartitionSpec::new(
        observed.target_spec_id,
        observed
            .fields
            .into_iter()
            .map(|field| {
                MvObservedPartitionField::new(
                    field.partition_field_id,
                    field.partition_field_name,
                    field.source_target_field_id,
                    field.source_column_name,
                    match field.transform {
                        IcebergStoragePartitionTransform::Identity => {
                            MvObservedPartitionTransform::Identity
                        }
                        IcebergStoragePartitionTransform::Year => {
                            MvObservedPartitionTransform::Year
                        }
                        IcebergStoragePartitionTransform::Month => {
                            MvObservedPartitionTransform::Month
                        }
                        IcebergStoragePartitionTransform::Day => MvObservedPartitionTransform::Day,
                        IcebergStoragePartitionTransform::Hour => {
                            MvObservedPartitionTransform::Hour
                        }
                        IcebergStoragePartitionTransform::Bucket { num_buckets } => {
                            MvObservedPartitionTransform::Bucket { num_buckets }
                        }
                        IcebergStoragePartitionTransform::Truncate { width } => {
                            MvObservedPartitionTransform::Truncate { width }
                        }
                        IcebergStoragePartitionTransform::Void => {
                            MvObservedPartitionTransform::Void
                        }
                    },
                )
            })
            .collect(),
    )
}

impl MvStorageObservationPort for IcebergMvStorageObservationAdapter {
    fn map_prepared_storage(
        &self,
        target: &ConnectorPreparedCreateDocumentTarget,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<Vec<MvObservedStorageMapping>, ConnectorError> {
        self.inspector
            .map_prepared_storage(target, columns, context)
    }

    fn map_reset_storage(
        &self,
        target: &novarocks_connector_api::connector::ConnectorPreparedMvStorageReset,
        columns: &[novarocks_connector_types::MvStorageColumnRequest],
        context: novarocks_connector_api::connector::ConnectorRequestContext,
    ) -> Result<
        Vec<novarocks_connector_types::MvObservedStorageMapping>,
        novarocks_connector_types::ConnectorError,
    > {
        self.inspector.map_reset_storage(target, columns, context)
    }

    fn observe_current_storage_mapping(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<MvCurrentStorageMapping, ConnectorError> {
        self.inspector
            .observe_current_storage_mapping(exact_lease, metadata, columns, context)
    }

    fn observe_snapshot_storage_mapping(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        snapshot: i64,
        columns: &[MvStorageColumnRequest],
        context: ConnectorRequestContext,
    ) -> Result<MvCurrentStorageMapping, ConnectorError> {
        self.inspector.observe_snapshot_storage_mapping(
            exact_lease,
            metadata,
            snapshot,
            columns,
            context,
        )
    }

    fn compare_source_mapping(
        &self,
        pin: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        published: &[u8],
        current: &[u8],
        from: Option<i64>,
        context: &ConnectorRequestContext,
    ) -> Result<novarocks_connector_api::connector::MvSourceMappingComparison, ConnectorError> {
        self.inspector
            .compare_source_mapping(pin, metadata, published, current, from, context)
    }

    fn observe_source_binding(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        paths: &[MvSourceFieldPath],
        context: ConnectorRequestContext,
    ) -> Result<MvSourceBindingObservation, ConnectorError> {
        self.inspector
            .observe_source_binding(exact_lease, metadata, paths, context)
    }

    fn observe_source_schema(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvSourceSchemaObservation, ConnectorError> {
        let observed =
            self.inspector
                .observe_source_schema(exact_lease, metadata, context.clone())?;
        if metadata.version.as_ref() != Some(&observed.schema_version) {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "Iceberg CREATE source observation does not match its sealed metadata schema version",
            ));
        }
        let fields = observed
            .fields
            .into_iter()
            .map(|field| {
                MvObservedSourceField::try_new(
                    field.connector_field_id,
                    field.name,
                    field.source_type,
                    field.nullable,
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        MvSourceSchemaObservation::try_new(
            metadata.identity.clone(),
            observed.object_id,
            observed.schema_version,
            match observed.format_version {
                novarocks_iceberg::iceberg::spec::FormatVersion::V1 => {
                    novarocks_connector_api::connector::MvSourceFormatVersion::V1
                }
                novarocks_iceberg::iceberg::spec::FormatVersion::V2 => {
                    novarocks_connector_api::connector::MvSourceFormatVersion::V2
                }
                novarocks_iceberg::iceberg::spec::FormatVersion::V3 => {
                    novarocks_connector_api::connector::MvSourceFormatVersion::V3
                }
            },
            observed.selected_snapshot_id,
            observed.selected_snapshot_has_row_range,
            fields,
            &context,
        )
    }

    fn observe_created_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvCreatedTargetObservation, ConnectorError> {
        let observed =
            self.inspector
                .observe_created_target(exact_lease, metadata, context.clone())?;
        let fields = observed
            .fields
            .into_iter()
            .map(|field| {
                MvObservedField::new(
                    field.field_id,
                    field.name,
                    field.source_type,
                    field.nullable,
                )
            })
            .collect();
        let partition = mv_partition_observation(observed.partition);
        MvCreatedTargetObservation::try_new(
            metadata.identity.clone(),
            observed.table_uuid,
            observed.schema_id,
            fields,
            partition,
            &context,
        )
    }

    fn observe_schema_validation(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvSchemaValidationObservation, ConnectorError> {
        let observed =
            self.inspector
                .observe_schema_validation(exact_lease, metadata, context.clone())?;
        let fields = observed
            .fields
            .into_iter()
            .map(|(ordinal, field)| {
                Ok((
                    ordinal,
                    MvObservedSourceField::try_new(
                        field.connector_field_id,
                        field.name,
                        field.source_type,
                        field.nullable,
                    )?,
                ))
            })
            .collect::<Result<Vec<_>, ConnectorError>>()?;
        MvSchemaValidationObservation::try_new(
            metadata.identity.clone(),
            observed.object_id,
            observed.metadata_version,
            observed.schema_version,
            observed.partition_spec_version,
            observed.sort_order_version,
            observed.format_v3,
            fields,
            observed.partition_fields,
            &context,
        )
    }

    fn observe_refresh_base(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvRefreshBaseObservation, ConnectorError> {
        let observed =
            self.inspector
                .observe_refresh_base(exact_lease, metadata, context.clone())?;
        MvRefreshBaseObservation::try_new(
            metadata.identity.clone(),
            observed.object_id,
            observed.current_snapshot_id,
            &context,
        )
    }

    fn observe_refresh_target(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvRefreshTargetObservation, ConnectorError> {
        let observed =
            self.inspector
                .observe_refresh_target(exact_lease, metadata, context.clone())?;
        MvRefreshTargetObservation::try_new(
            metadata.identity.clone(),
            observed.table_uuid,
            observed.schema_id,
            mv_partition_observation(observed.partition),
            observed.current_snapshot_id,
            observed.ref_snapshot_ids,
            observed.field_ids,
            observed.main_ancestor_snapshot_ids,
            observed
                .snapshot_markers
                .into_iter()
                .map(|(snapshot_id, marker)| {
                    (
                        snapshot_id,
                        MvObservedRefreshMarker {
                            publication_id: marker.publication_id,
                        },
                    )
                })
                .collect(),
            &context,
        )
    }

    fn observe_maintenance_metadata(
        &self,
        exact_lease: &ConnectorControlPlanningPin,
        metadata: &ConnectorTableMetadata,
        context: ConnectorRequestContext,
    ) -> Result<MvMaintenanceMetadataObservation, ConnectorError> {
        let observed =
            self.inspector
                .observe_maintenance_metadata(exact_lease, metadata, context.clone())?;
        MvMaintenanceMetadataObservation::try_new(
            observed.current_snapshot_id,
            observed
                .snapshots
                .into_iter()
                .map(|snapshot| MvObservedSnapshot {
                    snapshot_id: snapshot.snapshot_id,
                    timestamp_ms: snapshot.timestamp_ms,
                })
                .collect(),
            observed.non_default_reference_count,
            observed.total_data_files,
            observed.total_delete_files,
            observed.total_files_size_bytes,
            MvObservedMaintenancePolicy {
                maintenance_enabled: observed.policy.maintenance_enabled,
                expire_max_snapshot_age_ms: observed.policy.expire_max_snapshot_age_ms,
                expire_min_snapshots_to_keep: observed.policy.expire_min_snapshots_to_keep,
                target_file_size_bytes: observed.policy.target_file_size_bytes,
            },
            &context,
        )
    }
}

/// Resolve the BE-owned startup facts from the application wire configuration.
///
/// This is intentionally the only Server-to-Backend projection: Backend
/// receives no root configuration and therefore cannot observe unrelated
/// Coordinator or connector wire sections.
#[expect(
    clippy::too_many_arguments,
    reason = "This public BE composition boundary validates independently owned startup inputs; an aggregate request would add a second composition schema without a shared invariant."
)]
pub(crate) fn compose_worker_server_config(
    config: &NovaRocksConfig,
    build: &crate::build_information::BuildInformation,
    rpc_trust: &RpcTrustSnapshot,
    http: &crate::launch::RoleHttpConfig,
    discovery_announce_urls: &[url::Url],
    listeners: &crate::launch::WorkerRpcListeners,
    started_at: std::time::Instant,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_set: std::sync::Arc<
        novarocks_execution::runtime::function_set::SealedExecutionFunctionSet,
    >,
    connector_manifest: std::sync::Arc<ConnectorManifest>,
    worker: WorkerResources,
    runtime: tokio::runtime::Handle,
    coordination: novarocks_coordination_runtime::CoordinationExecutor,
    scan_io: &ScanIoServices,
    #[cfg(novarocks_dev_controls)] test_session: Option<
        novarocks_dev_controls::liveness::PreparedRoleSession,
    >,
) -> anyhow::Result<WorkerServerConfig> {
    let WorkerResources {
        layout,
        memory: local_memory,
        filesystem,
    } = worker;
    let worker_trust = rpc_trust
        .worker()
        .ok_or_else(|| anyhow!("BE RPC trust snapshot requires worker listener material"))?;
    let control_endpoint = worker_trust.control_advertised_endpoint();
    let advertise_control_endpoint = novarocks_cluster_types::AdvertiseEndpoint {
        host: control_endpoint.host().to_string(),
        port: control_endpoint.port(),
    };
    let runtime_config = &config.runtime;
    runtime_config.native_ingress.validate()?;
    let advertise_endpoint = novarocks_cluster_types::AdvertiseEndpoint {
        host: worker_trust.advertised_endpoint().host().to_string(),
        port: worker_trust.advertised_endpoint().port(),
    };
    let announce =
        novarocks_worker_server::worker_announce::WorkerAnnounceConfig::prepare_with_root(
            discovery_announce_urls,
            http.tls.as_ref().and_then(|tls| tls.automatic_root()),
        )
        .map_err(|error| anyhow!("{error}"))?;
    #[cfg(novarocks_dev_controls)]
    let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
    let catalog_deployment = match config
        .require_prepared_catalogs()?
        .static_desired_state_snapshot()?
    {
        Some(snapshot) => BackendCatalogDeployment::Static(snapshot.catalog_properties()?),
        None => {
            tracing::warn!(
                role = "worker",
                "Development catalog management ignores static catalog directories"
            );
            BackendCatalogDeployment::DevMemory
        }
    };
    let memory_limit_bytes = local_memory.process_bound_bytes();
    let process_memory =
        worker_process_memory_observation(local_memory.clone(), layout, &filesystem);
    let pressure = process_memory
        .pressure
        .clone()
        .expect("a worker observes its memory pressure");
    Ok(WorkerServerConfig {
        coordination,
        build_identity: build.build_identity.to_owned(),
        started_at,
        catalog_deployment: Some(catalog_deployment),
        #[cfg(novarocks_dev_controls)]
        test_session: test_session.map(|prepared| {
            let slots = test_slots.clone();
            novarocks_worker_server::worker_test_session::BackendTestSessionConfig::new(prepared)
                .with_connector_bind(std::sync::Arc::new(move |scope| slots.bind_backend(scope)))
                .with_writer_fragment_path_digest(
                    novarocks_iceberg::test_observation::data_file_path_digest,
                )
        }),
        bind_host: listeners.bind_ip.to_string(),
        grpc_port: listeners.data_port,
        control_grpc_port: listeners.control_port,
        primary_http: http.primary(Some(local_memory.create_service_observation())),
        metrics_access: novarocks_http_access::HttpAccess::primary(
            novarocks_http_access::HttpRole::Worker,
            http.forwarded,
        ),
        installation_id: http.installation_id.clone(),
        environment: http.environment.clone(),
        advertise_endpoint,
        advertise_control_endpoint,
        rpc_trust: std::sync::Arc::clone(rpc_trust.trust()),
        node_version,
        function_set,
        local_memory: std::sync::Arc::clone(&local_memory),
        rpc_transport: backend_rpc_transport(worker_trust.transport()),
        rpc_ingress: runtime_config.native_ingress.to_adapter_config(),
        announce,
        termination_timeout: Duration::from_millis(runtime_config.task_termination_timeout_ms),
        wait_caps: OperationWaitCaps::DEFAULT,
        task_client_timeout: Duration::from_millis(runtime_config.task_client_timeout_ms),
        task_info_max_age: Duration::from_millis(runtime_config.task_info_max_age_ms),
        preparation_limits: novarocks_worker::TaskPreparationLimits::try_new(
            config.runtime.task_preparation_max_workers,
        )
        .map_err(|error| anyhow::anyhow!("resolve preparation limits: {error}"))?,
        execution_runtime_config: backend_execution_runtime_config(config),
        exchange_flow_limits: runtime_config.exchange_flow_limits()?,
        scan_preparation_config: novarocks_worker_execution::ScanPreparationConfig::try_new(
            runtime_config.prefetch_input_bytes_per_stream,
            runtime_config.prefetch_max_candidates,
            Duration::from_millis(runtime_config.prefetch_pause_release_ms),
            Duration::from_millis(runtime_config.prefetch_rearm_ms),
            Duration::from_millis(runtime_config.prefetch_progress_bucket_ms),
        )
        .map_err(|error| anyhow::anyhow!("resolve scan preparation configuration: {error}"))?,
        scan_stream_runtime: scan_io.runtime_handle(),
        catalog_manager_config: novarocks_worker::CatalogManagerConfig {
            max_retained_catalogs: novarocks_worker::DEFAULT_MAX_RETAINED_CATALOGS,
            max_failed_catalogs: runtime_config.catalog_bind_max_failed,
            failed_retention: Duration::from_millis(
                runtime_config.catalog_bind_failed_retention_ms,
            ),
            transient_retry_cooldown: Duration::from_millis(
                runtime_config.catalog_bind_transient_retry_cooldown_ms,
            ),
            connector_max_concurrent_binds: runtime_config.catalog_bind_connector_max_concurrent,
            connector_min_bind_interval: Duration::from_millis(
                runtime_config.catalog_bind_connector_min_interval_ms,
            ),
        },
        execution_role_binding_factories: connector_manifest.compose_execution_factories(
            config,
            runtime,
            &filesystem,
            scan_io,
            #[cfg(novarocks_dev_controls)]
            &test_slots,
        )?,
        static_plan_interpreter: static_plan.backend_interpreter(),
        node_reader: crate::node_reading::node_reader(
            started_at,
            memory_limit_bytes,
            // Refreshing the allocator statistics belongs to the pressure cycle.
            move || {
                pressure
                    .snapshot()?
                    .decision
                    .latest_sample()
                    .allocator
                    .resident_bytes()
            },
        ),
        process_memory,
    })
}

pub(crate) fn compose_worker_local_memory(
    layout: novarocks_memory::protection::WorkerMemoryLayout,
) -> anyhow::Result<std::sync::Arc<novarocks_memory::LocalMemoryManager>> {
    Ok(std::sync::Arc::new(
        novarocks_memory::LocalMemoryManager::from_worker_layout(layout)?,
    ))
}

/// What the Backend `/metrics` endpoint reports about this process's memory:
/// the allocator and the settings that took effect, the visible memory, and a
/// sampler for the physical readings.
fn worker_process_memory_observation(
    local_memory: std::sync::Arc<novarocks_memory::LocalMemoryManager>,
    layout: novarocks_memory::protection::WorkerMemoryLayout,
    filesystem: &FsAccessResources,
) -> novarocks_worker_server::worker_metrics::ProcessMemoryObservation {
    // An unreadable jemalloc configuration was already logged at start-up;
    // its settings are then not exported rather than guessed.
    let allocator_settings = match crate::memory_observation::jemalloc_configuration() {
        Ok(Some(configuration)) => vec![
            (
                "background_thread",
                i64::from(configuration.background_thread),
            ),
            ("dirty_decay_ms", configuration.dirty_decay_ms),
            ("muzzy_decay_ms", configuration.muzzy_decay_ms),
        ],
        Ok(None) | Err(_) => Vec::new(),
    };
    novarocks_worker_server::worker_metrics::ProcessMemoryObservation {
        pressure: Some(
            novarocks_worker_server::worker_metrics::WorkerPressureObservation::new(layout),
        ),
        memory_pool: Some(local_memory.clone()),
        file_system_cache: cache_observation(filesystem),
        allocator: crate::memory_observation::process_allocator().label(),
        allocator_settings,
        visible_memory: crate::memory_limit::visible_memory()
            .map(|visible| (visible.bytes, visible.bound_label())),
        sample: std::sync::Arc::new(move || {
            (
                crate::memory_observation::attribution_snapshot()
                    .with_observation_metadata_bytes(local_memory.observation_metadata_bytes()),
                crate::memory_observation::sample_os(),
            )
        }),
    }
}

/// What the Coordinator `/metrics` endpoint reports about this process's memory:
/// the allocator and its physical readings. The Coordinator has no memory ledger;
/// these readings serve the measured bound of its third-party internals.
fn coordinator_process_memory_observation(
    filesystem: &FsAccessResources,
) -> novarocks_coordinator::CoordinatorProcessMemoryObservation {
    novarocks_coordinator::CoordinatorProcessMemoryObservation {
        file_system_cache: cache_observation(filesystem),
        allocator: crate::memory_observation::process_allocator().label(),
        sample: std::sync::Arc::new(crate::memory_observation::sample_physical),
    }
}

/// Resolve every Coordinator startup input from the application wire configuration.
#[expect(
    clippy::too_many_arguments,
    reason = "This public FE composition boundary validates independently owned startup inputs; an aggregate request would add a second composition schema without a shared invariant."
)]
pub(crate) fn compose_coordinator_role_config(
    config: &NovaRocksConfig,
    policies: crate::roles::authorization::CoordinatorPolicies,
    rpc_trust: &RpcTrustSnapshot,
    http: &crate::launch::RoleHttpConfig,
    started_at: std::time::Instant,
    node_version: NodeVersion,
    static_plan: &ServerStaticPlan,
    function_catalog: std::sync::Arc<novarocks_functions::EngineFunctionCatalog>,
    connector_manifest: std::sync::Arc<ConnectorManifest>,
    runtime: tokio::runtime::Handle,
    coordination: novarocks_coordination_runtime::CoordinationExecutor,
    filesystem: FsAccessResources,
    #[cfg(novarocks_dev_controls)] test_session: Option<
        novarocks_dev_controls::liveness::PreparedRoleSession,
    >,
) -> anyhow::Result<CoordinatorRoleConfig> {
    let trino_settings = &config.query_settings;
    let default_time_zone = trino_settings.process_time_zone;
    let runtime_config = &config.runtime;
    let deployment = config.require_prepared_catalogs()?;
    let catalog_source = match deployment.static_desired_state_snapshot()? {
        Some(snapshot) => novarocks_catalog::CatalogDesiredStateSourceInput::StaticFile(snapshot),
        None => {
            tracing::warn!(
                role = "coordinator",
                "Development catalog management ignores static catalog directories"
            );
            novarocks_catalog::CatalogDesiredStateSourceInput::DevMemory
        }
    };
    let transport_budget = compose_task_transport_budget(config)?;
    let (logical_supervisor, workload, capacity_inputs) =
        compose_coordinator_workload_runtime(runtime_config)?;
    // Runtime settings come from the same original ingress and owners.
    let capacity_profile =
        CoordinatorWorkloadCapacityProfile::try_for(capacity_inputs, &workload, transport_budget)
            .context("compose coordinator original-source workload capacity profile")?;
    // The fifth input and the actual pool consume one frozen configuration.
    let logical_runtime = CoordinatorLogicalExecutionRuntimeConfig::new(
        logical_supervisor,
        workload,
        capacity_profile,
    )
    .with_resource_groups(config.prepared_resource_groups.clone());
    // The coordinator freezes packages under the same structural admission
    // the backend receiver uses.
    let execution = CoordinatorExecutionConfig::new(
        function_catalog,
        logical_runtime,
        novarocks_functions::ConstantValidation::INPUT_DERIVED,
        static_plan.coordinator_carrier(),
        std::sync::Arc::new(static_plan.coordinator_required_constant_interpreter()),
        std::sync::Arc::new(
            connector_manifest
                .compose_configured_session_property_registry(
                    config.prepared_session_defaults.clone().context(
                        "coordinator session defaults were not prepared by the role directory",
                    )?,
                )?
                .with_credential_names(
                    crate::connector_manifest::mysql_factory(config)
                        .0
                        .iter()
                        .map(|(handle, config)| (handle.clone(), config.credential_names.clone()))
                        .collect(),
                )
                .with_forced_time_zone(trino_settings.forced_time_zone),
        ),
    )
    .with_low_memory_killer_policy(config.low_memory_killer_policy)
    .with_default_statement_time_zone(default_time_zone)
    .with_catalog_desired_state_source(catalog_source)
    .try_with_catalog_prune_config(
        Duration::from_millis(runtime_config.catalog_prune_interval_ms),
        Duration::from_millis(runtime_config.catalog_prune_rpc_timeout_ms),
        runtime_config.catalog_prune_max_inflight,
    )
    .map_err(|error| anyhow::anyhow!("construct catalog prune configuration: {error}"))?
    .with_optimizer_query_mem_limit_bytes(runtime_config.optimizer_query_mem_limit_bytes)
    .with_split_affinity(novarocks_coordination::split::SplitAffinityPolicy {
        optimized: runtime_config.optimized_local_scheduling,
        preferred_count: runtime_config.cache_preferred_hosts_count,
    })
    .with_connector_split_initial_dynamic_filter_wait_cap(
        runtime_config
            .connector_split_initial_dynamic_filter_wait_cap_ms
            .map(Duration::from_millis),
    )
    .with_catalog_materialization_config(
        novarocks_catalog::CatalogMaterializationConfig::try_new(
            Duration::from_millis(runtime_config.catalog_materialization_attempt_timeout_ms),
            Duration::from_millis(runtime_config.catalog_materialization_retry_initial_backoff_ms),
            Duration::from_millis(runtime_config.catalog_materialization_retry_max_backoff_ms),
            runtime_config.catalog_materialization_max_inflight,
        )
        .map_err(|error| {
            anyhow::anyhow!("construct catalog materialization configuration: {error}")
        })?,
    )
    .with_termination_timeout(Duration::from_millis(
        runtime_config.task_termination_timeout_ms,
    ))
    .with_query_control_timeouts(CoordinatorQueryControlTimeouts {
        pre_start_timeout_ms: runtime_config.query_control_pre_start_timeout_ms,
    })
    .with_task_update_retry_policy(
        TaskUpdateRetryPolicy::try_new(
            Duration::from_millis(runtime_config.query_control_task_update_rpc_timeout_ms),
            Duration::from_millis(
                runtime_config.query_control_task_update_retry_initial_backoff_ms,
            ),
            Duration::from_millis(runtime_config.query_control_task_update_retry_max_backoff_ms),
        )
        .map_err(|error| anyhow::anyhow!("construct task update retry policy: {error}"))?,
    )
    // Composed and validated here, then frozen: the coordinator never reads a
    // process-global configuration per attempt.
    .with_task_transport_budget(transport_budget);
    let backend_open = novarocks_coordination::topology::ClusterWorkerOpenConfig::new(
        config.cluster.role,
        node_version.clone(),
        Duration::from_millis(config.cluster.heartbeat_interval_ms()),
        config.cluster.heartbeat_timeout_retries(),
    )
    .map_err(|error| anyhow::anyhow!("open coordinator backend cluster configuration: {error}"))?;
    let backend_open = backend_open.with_required_catalog_manifest(deployment.mode());
    let trino_service = novarocks_trino_http::TrinoServiceSettings {
        client_timeout: trino_settings.client_timeout,
        query_max_length: trino_settings.query_max_length,
        info_page: if http.web_ui.is_some() {
            novarocks_trino_http::QueryInfoPage::WebUi
        } else {
            novarocks_trino_http::QueryInfoPage::Details
        },
    };
    #[cfg(novarocks_dev_controls)]
    let test_slots = crate::connector_test_slots::ConnectorTestSlots::default();
    #[cfg(novarocks_dev_controls)]
    let execution = if let Some(prepared) = test_session {
        let slots = test_slots.clone();
        execution.with_test_session(
            novarocks_coordinator::test_session::CoordinatorTestSessionConfig::new(prepared)
                .with_connector_bind(std::sync::Arc::new(move |scope| {
                    slots.bind_coordinator(scope)
                })),
        )
    } else {
        execution
    };
    let factories = connector_manifest.compose_control_factories(
        &policies.catalogs,
        config,
        runtime,
        &filesystem,
        #[cfg(novarocks_dev_controls)]
        &test_slots,
    )?;
    let connector_control = std::sync::Arc::new(
        novarocks_catalog::ConnectorControlHost::with_role_factories(factories)?
            .with_user_groups(std::sync::Arc::new(http.authentication.clone()))
            .with_system_policies(policies.systems)
            .map_err(anyhow::Error::msg)?,
    );
    let mut primary_http = http.primary(None);
    primary_http.authentication = primary_http
        .authentication
        .with_access_control(connector_control.access_control());
    let local_memory = std::sync::Arc::new(novarocks_memory::LocalMemoryManager::for_coordinator(
        runtime_config.effective_process_mem_limit_bytes()?,
    ));
    Ok(CoordinatorRoleConfig {
        disk: filesystem.disk_store().cloned(),
        application: CoordinatorApplicationOpenConfig {
            coordination,
            execution,
            backend_open,
            connector_control,
            rpc_trust: std::sync::Arc::clone(rpc_trust.trust()),
            rpc_transport: rpc_trust
                .client_transport()
                .context("prepared coordinator RPC client transport")?
                .clone(),
        },
        management: CoordinatorManagementConfig {
            primary_http,
            web_ui: http.web_ui.clone(),
            reference_host: http.reference_host.clone(),
            installation_id: http.installation_id.as_str().to_owned(),
            environment: http.environment.clone(),
            node_version: node_version.clone(),
            started_at,
            node_reader: crate::node_reading::node_reader(
                started_at,
                local_memory.process_bound_bytes(),
                || crate::memory_observation::sample_allocator().resident_bytes(),
            ),
            forwarded: http.forwarded,
            internal_https: http.internal_https,
            local_memory,
            process_memory: Some(coordinator_process_memory_observation(&filesystem)),
        },
        serving: CoordinatorServingConfig {
            node_version,
            mv_reconciliation_interval: Duration::from_millis(
                runtime_config.mv_rewrite_index_reconciliation_interval_ms,
            ),
            coordinator_drain_timeout: Duration::from_millis(
                config.server.coordinator_drain_timeout_ms,
            ),
            coordinator_cleanup_timeout: Duration::from_millis(
                config.server.coordinator_cleanup_timeout_ms,
            ),
            trino_service,
            client_query_history: Some(runtime_config.coordinator_workload.query_history),
            #[cfg(novarocks_dev_controls)]
            rpc_trust: std::sync::Arc::clone(rpc_trust.trust()),
        },
        mv_storage_observation: std::sync::Arc::new(IcebergMvStorageObservationAdapter::default()),
    })
}

fn compose_coordinator_workload_policy(
    runtime: &crate::app_config::RuntimeConfig,
) -> anyhow::Result<AdmissionConfig> {
    let input = &runtime.coordinator_workload;
    let workload = AdmissionConfig {
        query_concurrency_limit: input.concurrency_limit,
        waiting_limit: input.waiting_limit,
    };
    workload
        .validate()
        .context("construct coordinator workload policy")?;
    Ok(workload)
}

pub(crate) fn validate_coordinator_workload(
    runtime: &crate::app_config::RuntimeConfig,
) -> anyhow::Result<()> {
    compose_coordinator_workload_policy(runtime)?;
    Ok(())
}

fn compose_coordinator_workload_runtime(
    runtime: &crate::app_config::RuntimeConfig,
) -> anyhow::Result<(
    LogicalExecutionSupervisorConfig,
    AdmissionConfig,
    CoordinatorCapacityInputs,
)> {
    let input = &runtime.coordinator_workload;
    let workload = compose_coordinator_workload_policy(runtime)?;
    let nonzero = |field: &'static str, value: usize| {
        NonZeroUsize::new(value)
            .ok_or_else(|| anyhow::anyhow!("runtime.coordinator_workload.{field} must be nonzero"))
    };
    if runtime.remote_task_max_error_duration_ms == 0 {
        anyhow::bail!("query.remote-task.max-error-duration must be positive");
    }
    let rows = LogicalExecutionRowsConfig::new(nonzero(
        "logical_rows_delivery_capacity",
        input.logical_rows_delivery_capacity,
    )?);
    let supervisor = LogicalExecutionSupervisorConfig::new(
        Duration::from_millis(runtime.remote_task_max_error_duration_ms),
        operation_wait_caps(runtime)?,
        Duration::from_millis(runtime.task_info_update_interval_ms),
        rows,
    );
    let cpu = CoordinatorCpuExecutorConfig::for_workers(
        NonZeroUsize::new(runtime.actual_exec_threads())
            .ok_or_else(|| anyhow!("coordinator CPU worker count must be nonzero"))?,
    );
    let capacity_inputs = CoordinatorCapacityInputs::new(cpu);
    Ok((supervisor, workload, capacity_inputs))
}

fn operation_wait_caps(
    runtime: &crate::app_config::RuntimeConfig,
) -> anyhow::Result<OperationWaitCaps> {
    OperationWaitCaps::new(
        Duration::from_millis(runtime.task_operation_create_wait_cap_ms),
        Duration::from_millis(runtime.task_operation_update_wait_cap_ms),
    )
    .ok_or_else(|| anyhow::anyhow!("Invalid operation wait caps"))
}
fn compose_task_transport_budget(
    config: &NovaRocksConfig,
) -> anyhow::Result<CoordinatorTaskTransportBudget> {
    CoordinatorTaskTransportBudget::try_new(config.runtime.native_ingress.message_limits())
        .ok_or_else(|| anyhow::anyhow!("Invalid RPC message limits"))
}

fn backend_rpc_transport(
    transport: &RpcTrustTransport,
) -> novarocks_worker_rpc::WorkerRpcTransport {
    match transport {
        RpcTrustTransport::Plaintext => novarocks_worker_rpc::WorkerRpcTransport::Plaintext,
        RpcTrustTransport::Automatic(material) => {
            novarocks_worker_rpc::WorkerRpcTransport::Automatic(material.clone())
        }
        RpcTrustTransport::Pem(material) => {
            novarocks_worker_rpc::WorkerRpcTransport::Pem(material.clone())
        }
    }
}

fn backend_execution_runtime_config(config: &NovaRocksConfig) -> ExecutionRuntimeConfig {
    let runtime = &config.runtime;
    ExecutionRuntimeConfig {
        driver_threads: runtime.driver_threads,
        task_concurrency: runtime.task_concurrency,
        max_drivers_per_task: runtime.max_drivers_per_task,
        driver_time_slice:
            novarocks_execution::runtime::execution_runtime::DEFAULT_DRIVER_TIME_SLICE,
        exchange_send_buffer_bytes: runtime.exchange_send_buffer_bytes,
        partitioning_buffer_bytes: runtime.partitioning_buffer_bytes,
        cpu_timers: novarocks_execution::runtime::task_measurements::TaskCpuTimers {
            task: runtime.task_cpu_timer_enabled,
            operators: runtime.task_per_operator_cpu_timer_enabled,
        },
        local_exchange_buffer_bytes: runtime.local_exchange_buffer_bytes,
        runtime_filter_scan_wait_time_ms_override: runtime
            .runtime_filter_scan_wait_time_ms_override,
        runtime_filter_wait_timeout_ms_override: runtime.runtime_filter_wait_timeout_ms_override,
        sink_io_worker_threads: runtime.execution_services.actual_sink_io_worker_threads(),
        sink_io_max_blocking_threads: runtime
            .execution_services
            .sink_io_max_blocking_threads
            .max(1),
    }
}

pub fn compose_iceberg_execution_resources(
    runtime: tokio::runtime::Handle,
    write_resources: FsAccessResources,
    scan_io: &ScanIoServices,
    development_catalogs: bool,
) -> IcebergExecutionResources {
    // Both I/O views use the same process-owned storage authority. The exact
    // catalog binding adds deployment authorization after local admission.
    let read_resources =
        write_resources.with_file_io(scan_io.file_runtime(), scan_io.file_io_spawner());
    let read_binding = IcebergReadBinding::for_role_resources(
        read_resources,
        novarocks_cluster_types::ClusterRole::Worker,
        development_catalogs,
    )
    .with_range_service(scan_io.range_service());
    let write_binding = IcebergReadBinding::for_role_resources(
        write_resources,
        novarocks_cluster_types::ClusterRole::Worker,
        development_catalogs,
    );
    IcebergExecutionResources::new(
        read_binding,
        write_binding,
        novarocks_iceberg::resources::IcebergCatalogRuntime::new(runtime),
    )
}

pub fn compose_connector_file_planning_resources(
    config: &NovaRocksConfig,
    runtime: tokio::runtime::Handle,
) -> anyhow::Result<FsAccessResources> {
    let resources = compose_connector_file_resources(runtime, Default::default())?;
    install_cache_managers(config, resources, Default::default())
}

fn install_cache_managers(
    config: &NovaRocksConfig,
    resources: FsAccessResources,
    observation: novarocks_connector_api::connector::read_stack::ConnectorWorkObservation,
) -> anyhow::Result<FsAccessResources> {
    let memory = config.prepared_cache_managers.memory;
    let size = memory.max_size(config.runtime.effective_process_mem_limit_bytes()?);
    let store = novarocks_fs::file_system_cache::MemoryStore::new(
        size,
        memory.max_content_length,
        memory.ttl,
    );
    let resources = resources.with_memory_store(std::sync::Arc::new(store));
    let Some(settings) = &config.prepared_cache_managers.disk else {
        return Ok(resources);
    };
    let disk = novarocks_fs::file_system_cache::disk::DiskStore::open_on(
        settings.clone(),
        observation,
        resources.file_io_spawner().clone(),
        config.runtime.actual_data_runtime_threads(),
    )
    .map_err(|error| {
        anyhow::anyhow!(
            "Cannot initialize Alluxio cache directories ({:?})",
            error.kind()
        )
    })?;
    Ok(resources.with_disk_store(disk))
}

fn cache_observation(
    resources: &FsAccessResources,
) -> Option<novarocks_node_management::node_metrics::CacheObservation> {
    let memory = resources.memory_store()?.clone();
    let disk = resources.disk_store().cloned();
    Some(std::sync::Arc::new(move |metrics| {
        let sample = memory.snapshot();
        metrics.manager(
            "memory",
            &[
                ("capacity", sample.capacity_bytes),
                ("retained", sample.retained_bytes),
                ("expanding", sample.expanding_bytes),
                ("evictions", sample.evictions),
            ],
        );
        for (catalog, stats) in sample.catalogs {
            metrics.catalog(
                "memory",
                &catalog,
                &[
                    ("hit", stats.hits),
                    ("miss", stats.misses),
                    ("bypass", stats.bypasses),
                    ("failure", stats.failures),
                    ("fill", stats.fills),
                ],
                &[
                    ("cache", stats.bytes_read_from_cache),
                    ("external", stats.bytes_read_externally),
                    ("fill", stats.filled_bytes),
                    ("failed", stats.failed_read_bytes),
                ],
            );
        }
        if let Some(store) = &disk {
            let sample = store.snapshot();
            let sum =
                |value: fn(&novarocks_fs::file_system_cache::disk::DirectorySnapshot) -> u64| {
                    sample.iter().map(value).fold(0u64, u64::saturating_add)
                };
            metrics.manager(
                "alluxio",
                &[
                    ("capacity", store.capacity()),
                    ("retained", sum(|dir| dir.used)),
                    ("expanding", sum(|dir| dir.reserved)),
                    ("entries", sum(|dir| dir.entries as u64)),
                    ("evictions", sum(|dir| dir.evictions)),
                    ("fill_failures", sum(|dir| dir.fill_failures)),
                    ("ready", sum(|dir| u64::from(dir.ready))),
                    ("scanned", sum(|dir| dir.scanned)),
                ],
            );
            for (catalog, stats) in store.catalog_stats() {
                metrics.catalog(
                    "alluxio",
                    &catalog,
                    &[
                        ("hit", stats.hits),
                        ("miss", stats.misses),
                        ("bypass", stats.bypasses),
                    ],
                    &[
                        ("cache", stats.bytes_read_from_cache),
                        ("external", stats.bytes_read_externally),
                        ("failed", stats.failed_read_bytes),
                    ],
                );
            }
        }
    }))
}

pub(crate) struct WorkerResources {
    layout: novarocks_memory::protection::WorkerMemoryLayout,
    pub(crate) memory: std::sync::Arc<novarocks_memory::LocalMemoryManager>,
    pub(crate) filesystem: FsAccessResources,
}

pub(crate) fn compose_role_worker_resources(
    config: &NovaRocksConfig,
    runtime: tokio::runtime::Handle,
) -> anyhow::Result<WorkerResources> {
    let mut worker =
        compose_worker_resources(config.runtime.effective_worker_memory_layout()?, runtime)?;
    let lanes = worker.memory.create_service_observation();
    let observation = novarocks_connector_api::connector::read_stack::ConnectorWorkObservation::new(
        move |step| lanes.run_service(step),
    );
    worker.filesystem = install_cache_managers(config, worker.filesystem, observation)?;
    Ok(worker)
}

pub(crate) fn compose_worker_resources(
    layout: novarocks_memory::protection::WorkerMemoryLayout,
    runtime: tokio::runtime::Handle,
) -> anyhow::Result<WorkerResources> {
    let memory = compose_worker_local_memory(layout)?;
    let transport = memory.create_service_observation();
    let observation = novarocks_connector_api::connector::read_stack::ConnectorWorkObservation::new(
        move |step| transport.run_service(step),
    );
    let filesystem = compose_connector_file_resources(runtime, observation)?;
    Ok(WorkerResources {
        layout,
        memory,
        filesystem,
    })
}

fn compose_connector_file_resources(
    runtime: tokio::runtime::Handle,
    observation: novarocks_connector_api::connector::read_stack::ConnectorWorkObservation,
) -> anyhow::Result<FsAccessResources> {
    let resolver = FsAccessResolver::with_runtime(runtime.clone());
    let pool = std::sync::Arc::new(
        ObjectStoreProviderPool::new_observed(
            ObjectStoreProviderPoolOptions::default(),
            observation,
        )
        .map_err(|error| anyhow::anyhow!("construct object-store provider pool: {error}"))?,
    );
    Ok(FsAccessResources::new(
        pool,
        resolver,
        std::sync::Arc::new(TokioFileIoRuntime::new(runtime.clone())),
        novarocks_fs::TokioRefreshExecutor::shared(runtime.clone()),
        std::sync::Arc::new(TokioFileIoSpawner::new(runtime)),
    ))
}

#[cfg(test)]
mod tests {
    use super::{
        CoordinatorWorkloadCapacityProfile, compose_coordinator_workload_runtime,
        compose_task_transport_budget,
    };

    use novarocks_execution_types::OperationKind;
    use std::time::Duration;

    #[test]
    fn configured_waits_apply_to_the_header_and_independent_light_calls() {
        let mut config = crate::app_config::NovaRocksConfig::default();
        let runtime = &mut config.runtime;
        runtime.task_operation_create_wait_cap_ms = 1307;
        runtime.task_operation_update_wait_cap_ms = 522;
        runtime.remote_task_max_error_duration_ms = 7291;
        let caps = super::operation_wait_caps(runtime).unwrap();
        for kind in [OperationKind::CreationHeader, OperationKind::CreateTask] {
            assert_eq!(caps.for_kind(kind).get(), Duration::from_millis(1307));
        }
        for kind in [
            OperationKind::UpdateTask,
            OperationKind::ReleaseNodeExecution,
            OperationKind::GetFinalNodeExecutionInfo,
        ] {
            assert_eq!(caps.for_kind(kind).get(), Duration::from_millis(522));
        }
        let (supervisor, _, _) = compose_coordinator_workload_runtime(runtime).unwrap();
        assert_eq!(
            supervisor.remote_cleanup_timeout(),
            Duration::from_millis(7291)
        );
        runtime.task_operation_update_wait_cap_ms = 0;
        assert!(compose_coordinator_workload_runtime(runtime).is_err());
    }

    #[test]
    fn task_transport_budget_uses_wire_limits() {
        let config = crate::app_config::NovaRocksConfig::default();
        let transport = compose_task_transport_budget(&config).unwrap();
        assert_eq!(
            transport.message_limits(),
            config.runtime.native_ingress.message_limits()
        );
    }

    #[test]
    fn coordinator_configuration_with_one_worker_does_not_derive_a_topology_limit() {
        let mut config = crate::app_config::NovaRocksConfig::default();
        config.runtime.pipeline_exec_thread_pool_thread_num = 1;
        let (_, workload, inputs) = compose_coordinator_workload_runtime(&config.runtime).unwrap();
        let transport = compose_task_transport_budget(&config).unwrap();
        let profile =
            CoordinatorWorkloadCapacityProfile::try_for(inputs, &workload, transport).unwrap();
        assert_eq!(profile.inputs().cpu_capacity().worker_threads().get(), 1);
        assert_eq!(profile.inputs().cpu_capacity().queue_capacity().get(), 1);
        assert_eq!(
            transport.message_limits(),
            config.runtime.native_ingress.message_limits()
        );
    }

    #[test]
    fn coordinator_workload_runtime_is_built_from_validated_server_fields() {
        let mut config = crate::app_config::NovaRocksConfig::default();
        config.runtime.mem_limit = "1G".to_string();
        let (_, workload, inputs) = compose_coordinator_workload_runtime(&config.runtime)
            .expect("explicit coordinator workload fields compose");
        assert_eq!(workload.query_concurrency_limit, 1000);
        assert_eq!(workload.waiting_limit, 5000);
        assert_eq!(
            inputs.cpu_capacity().worker_threads().get(),
            config.runtime.actual_exec_threads()
        );

        // FE admission no longer derives an allocation budget from mem_limit.
        config.runtime.mem_limit = "64M".to_string();
        assert!(compose_coordinator_workload_runtime(&config.runtime).is_ok());
    }
}

#[cfg(test)]
mod coordinator_runtime_policy_tests {
    use super::*;
    #[test]
    fn original_invalid_workload_configuration_preserves_the_owner_error() {
        let mut runtime = crate::app_config::RuntimeConfig::default();
        runtime.coordinator_workload.waiting_limit = 0;
        let error = validate_coordinator_workload(&runtime).unwrap_err();
        assert!(matches!(
            error.downcast_ref::<novarocks_query_admission::AdmissionError>(),
            Some(novarocks_query_admission::AdmissionError::InvalidConfig(
                "waiting_limit"
            ))
        ));
    }
    #[test]
    fn concurrency_is_independent_of_result_holders() {
        let mut runtime = crate::app_config::RuntimeConfig::default();
        runtime.coordinator_workload.concurrency_limit = 257;
        assert_eq!(
            compose_coordinator_workload_runtime(&runtime)
                .unwrap()
                .1
                .query_concurrency_limit,
            257
        );
    }
}

impl crate::launch::RoleHttpConfig {
    fn primary(
        &self,
        observation: Option<novarocks_memory::LaneShards>,
    ) -> novarocks_node_management::management_http::PrimaryHttpConfig {
        novarocks_node_management::management_http::PrimaryHttpConfig {
            bind_ip: self.bind_ip,
            observation,
            http_port: self.http_port,
            https_port: self.https_port,
            tls: self.tls.clone(),
            authentication: self.authentication.clone(),
            max_idle: self.max_idle,
        }
    }
}

/// A scrape between active and resident must still see the previous
/// completed epoch and never advance the allocator's statistics.
#[cfg(all(test, feature = "jemalloc"))]
#[test]
fn worker_memory_scrapes_share_allocator_epoch() {
    use novarocks_memory::pressure::{PressureSample, PurgeOutcome, decide};
    use novarocks_memory::protection::WorkerMemoryLayout;
    use novarocks_node_management::management_http::RoleMetricsRenderer;
    use novarocks_worker_server::worker_metrics::WorkerMetricsRegistry;
    use std::time::Instant;
    use tokio::runtime::Builder;
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    let layout = WorkerMemoryLayout::new(1 << 30, None, None).unwrap();
    let worker = compose_worker_resources(layout, runtime.handle().clone()).unwrap();
    let observation = worker_process_memory_observation(worker.memory, layout, &worker.filesystem);
    let owner = observation.pressure.as_ref().unwrap().clone();
    let registry = WorkerMetricsRegistry::new()
        .unwrap()
        .with_process_memory(observation)
        .unwrap();
    let process =
        novarocks_cluster_types::WorkerProcessId::try_from_uuid(uuid::Uuid::now_v7()).unwrap();
    let publish = |allocator| {
        let sample = PressureSample {
            allocator,
            accounted_bytes: Some(0),
            residual_bytes: Some(0),
            outstanding_growth_bytes: Some(0),
        };
        let capacity = layout.pool_capacity_bytes();
        owner.publish(
            decide(
                layout,
                capacity,
                capacity,
                None,
                Instant::now(),
                sample,
                PurgeOutcome::NotRequested,
            ),
            process,
            None,
        );
    };
    let scrape = || {
        registry
            .gather_metrics()
            .unwrap()
            .iter()
            .find(|family| family.get_name() == "novarocks_memory_pressure_allocator_epoch")
            .map(|family| family.get_metric()[0].get_gauge().get_value() as u64)
    };
    assert_eq!(scrape(), None);
    let initial = crate::memory_observation::sample_allocator();
    let epoch = initial.stats.as_ref().unwrap().epoch;
    publish(initial);
    let observed = crate::memory_observation::sample_with_interleaving(|| {
        let previous = tikv_jemalloc_ctl::epoch::read().unwrap();
        std::thread::scope(|s| {
            let scrape_one = s.spawn(scrape);
            assert_eq!(scrape(), Some(epoch));
            assert_eq!(scrape_one.join().unwrap(), Some(epoch));
        });
        assert_eq!(tikv_jemalloc_ctl::epoch::read().unwrap(), previous);
    });
    let next = observed.stats.as_ref().unwrap().epoch;
    assert!(next > epoch);
    publish(observed);
    assert_eq!(scrape(), Some(next));
}
