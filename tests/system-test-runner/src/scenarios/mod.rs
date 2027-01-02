use crate::scenario::Scenario;

mod auth_g1;
mod auth_g2;
mod auth_g5;
mod auth_sources;
mod aws_hms;
mod aws_storage;
mod catalog_manifest_pages;
mod catalog_planning;
mod catalog_publication;
mod catalog_state;
mod connector;
mod connector_mysql_actors;
mod control_rpc_progress;
mod coordinator_lifecycle;
mod correlated_membership;
mod declarations;
mod direct_execution_controls;
mod distributed_writer;
mod example_role_directories;
mod exchange_flow;
mod exchange_normal_close;
mod execution_failure;
#[cfg(unix)]
mod execution_failure_prepared;
mod execution_failure_representation;
mod execution_failure_streaming;
mod global_order;
mod glue_native_handoff;
mod glue_native_lifecycle;
mod glue_native_maintenance;
mod glue_native_publication;
mod hive_cache_flush;
mod hive_catalog_discovery;
mod hive_dynamic_open;
mod hive_file_discovery;
mod hive_hidden_access;
mod hive_hms;
mod hive_hms_cache;
mod hive_hms_failover;
mod hive_hms_protocol;
mod hive_iceberg_fixture;
mod hive_iceberg_hms_cutover;
mod hive_incremental_splits;
mod hive_metadata_queries;
mod hive_nested_projection;
mod hive_parquet_pruning;
mod hive_parquet_scan;
mod hive_partition_access;
mod hive_partition_projection;
mod hive_partition_requests;
mod hive_read_authorization;
mod hive_redirection;
mod hive_scan_fixture;
mod hive_scan_statistics;
mod hive_show_create;
mod hive_split_pressure;
mod hive_storage_roles;
mod hive_temporal_files;
mod iceberg_cache_affinity;
mod iceberg_complex_defaults;
mod iceberg_delete_applicability;
mod iceberg_delete_oracle;
mod iceberg_delete_warm;
mod iceberg_file_generation;
mod iceberg_large_read;
mod iceberg_large_schema;
mod iceberg_manifest_pruning;
mod iceberg_progressive_discovery;
mod iceberg_range_reads;
#[cfg(unix)]
mod independent_root_target;
mod join_observation;
mod json_membership;
mod listing;
mod listing_real_rest;
mod managed_output_storage;
mod memory_attribution;
mod mv_recovery;
mod mv_uea7;
mod mv_uea7_documents;
mod mv_uea7_storage;
mod mysql_metadata;
mod mysql_reads;
mod mysql_writes;
mod native_stages;
mod nearest_join;
mod oauth;
mod observation_records;
mod ordered_memory;
mod ordered_window;
mod paimon;
mod preparation_capacity;
mod query_concurrency;
mod query_lifecycle;
mod query_output;
mod query_tool;
mod rest_sigv4;
mod rest_sigv4_vended;
mod result_delivery;
mod result_delivery_closing;
mod result_delivery_concurrency;
mod result_delivery_deadline;
#[cfg(unix)]
mod result_delivery_held_late_ack;
mod result_delivery_inputs;
mod result_delivery_progress;
mod result_delivery_root_protocol;
mod result_delivery_root_reply;
mod result_delivery_support;
mod result_delivery_trino_protocol;
mod result_delivery_trino_retention;
mod result_delivery_trino_rows;
#[cfg(unix)]
mod role_directories;
mod role_local_rest_identity;
mod role_local_rest_mv;
mod role_startup;
mod row_projection;
mod rpc;
mod rpc_ingress;
mod rpc_trust;
mod runtime_filter;
mod scan_order;
mod scan_readiness;
mod show_metadata_type_signatures;
mod sql_client;
mod sql_client_ctas;
mod sql_execution_controls;
mod statement_usage;
mod static_catalog_placement;
mod table_maintenance;
mod task_create_hold;
mod task_creation;
mod task_evidence;
mod trino_interop;
mod trino_protocol;
mod web_ui;
mod work_termination;
mod worker_membership;
mod write_after_worker_exit;
mod writer_statement_actor;

pub(super) fn warm_memory(
    context: &mut crate::scenario::ScenarioContext,
    source: &str,
    key: &str,
    rows: i64,
) -> anyhow::Result<()> {
    if !context.memory_warm {
        return Ok(());
    }
    let baseline = query_lifecycle::resource_snapshot(context)?;
    let mut session = crate::actors::sql::SqlSession::new(
        context.sql_user(),
        context.trino_port(),
        context.deadline(),
    )?;
    let sql = format!("SELECT sum(CASE WHEN {key} > 0 THEN 1 ELSE 0 END) FROM {source}");
    let result = session.execute(&sql)?;
    anyhow::ensure!(
        rows > 0 && crate::actors::sql::integer_column(&result)? == [rows],
        "incorrect memory warmup result"
    );
    query_lifecycle::await_resource_convergence(context, &baseline)?;
    context.action(format!(
        "completed distributed warmup {sql} with {rows} rows"
    ));
    Ok(())
}

#[cfg(test)]
pub fn all() -> Vec<Box<dyn Scenario>> {
    for_memory(Default::default())
}
pub(crate) fn for_memory(options: crate::cli::MemoryOptions) -> Vec<Box<dyn Scenario>> {
    let mut scenarios = Vec::new();
    scenarios.extend(oauth::scenarios());
    scenarios.extend(work_termination::scenarios());
    scenarios.extend(worker_membership::scenarios());
    scenarios.extend(query_lifecycle::scenarios());
    scenarios.push(Box::<write_after_worker_exit::WriteAfterWorkerExit>::default());
    scenarios.extend(json_membership::scenarios());
    scenarios.push(Box::<correlated_membership::CorrelatedMembership>::default());
    scenarios.push(Box::<nearest_join::NearestJoin>::default());
    scenarios.extend(query_concurrency::scenarios());
    scenarios.push(Box::<global_order::GlobalOrder>::default());
    scenarios.push(Box::<ordered_memory::OrderedMemory>::default());
    scenarios.push(Box::<ordered_window::OrderedWindow>::default());
    scenarios.extend(query_output::scenarios());
    scenarios.push(Box::<row_projection::RowProjection>::default());
    scenarios.extend(control_rpc_progress::scenarios());
    scenarios.extend(memory_attribution::scenarios());
    scenarios.push(Box::new(listing::CatalogListing::default()));
    scenarios.push(Box::new(listing_real_rest::RealRestListing::default()));
    scenarios.push(Box::new(listing::CatalogListingCancellation::default()));
    scenarios.push(Box::new(listing::ObjectStoreListingBoundary::default()));
    scenarios.extend(result_delivery_progress::scenarios());
    scenarios.extend(result_delivery_concurrency::scenarios());
    scenarios.extend(result_delivery_deadline::scenarios());
    scenarios.extend(result_delivery::scenarios());
    scenarios.extend(result_delivery_root_reply::scenarios());
    #[cfg(unix)]
    scenarios.extend(result_delivery_held_late_ack::scenarios());
    scenarios.extend(result_delivery_closing::scenarios());
    scenarios.extend(catalog_planning::scenarios());
    scenarios.push(Box::new(iceberg_file_generation::Generation::default()));
    scenarios.extend(iceberg_range_reads::scenarios());
    scenarios.push(Box::<scan_order::ScanOrder>::default());
    scenarios.extend(scan_readiness::scenarios());
    scenarios.extend(runtime_filter::scenarios());
    scenarios.extend(runtime_filter::rpc_trust_directional_scenarios());
    scenarios.extend(connector::scenarios());
    scenarios.push(Box::<aws_hms::AwsHmsRead>::default());
    scenarios.push(Box::<hive_catalog_discovery::Discovery>::default());
    scenarios.push(Box::<hive_hms_failover::HiveHmsFailover>::default());
    scenarios.push(Box::<hive_hms_protocol::HiveHmsProtocol>::default());
    scenarios.push(Box::<hive_iceberg_hms_cutover::IcebergHms>::default());
    scenarios.push(Box::<hive_redirection::Redirection>::default());
    scenarios.push(Box::<hive_read_authorization::Authorization>::default());
    scenarios.push(Box::<hive_file_discovery::HiveFileDiscovery>::default());
    scenarios.push(Box::<hive_incremental_splits::HiveIncrementalSplits>::default());
    scenarios.push(Box::<hive_split_pressure::HiveSplitPressure>::default());
    scenarios.push(Box::<hive_cache_flush::HiveCacheFlush>::default());
    scenarios.push(Box::<hive_hidden_access::HiddenAccess>::default());
    scenarios.push(Box::<hive_show_create::ShowCreate>::default());
    scenarios.push(Box::<hive_hms_cache::HiveHmsCache>::default());
    scenarios.push(Box::<hive_nested_projection::HiveNestedProjection>::default());
    scenarios.push(Box::<hive_temporal_files::HiveTemporalFiles>::default());
    scenarios.push(Box::<hive_scan_statistics::ScanStatistics>::default());
    scenarios.push(Box::<hive_parquet_pruning::HiveParquetPruning>::default());
    scenarios.push(Box::<hive_parquet_scan::HiveParquetScan>::default());
    scenarios.push(Box::<hive_metadata_queries::MetadataQueries>::default());
    scenarios.push(Box::<hive_dynamic_open::DynamicOpen>::default());
    scenarios.push(Box::<hive_partition_access::HivePartitionAccess>::default());
    scenarios.push(Box::<hive_partition_projection::HivePartitionProjection>::default());
    scenarios.push(Box::<hive_partition_requests::HivePartitionRequests>::default());
    scenarios.push(Box::new(hive_storage_roles::HiveStorageRoles));
    scenarios.push(Box::<aws_storage::AwsStorageIdentity>::default());
    scenarios.push(Box::<glue_native_lifecycle::GlueNativeLifecycle>::default());
    scenarios.push(Box::<glue_native_handoff::GlueNativeHandoff>::default());
    scenarios.push(Box::<glue_native_publication::GlueNativePublication>::default());
    scenarios.push(Box::<rest_sigv4::SignedCatalog>::default());
    scenarios.push(Box::<rest_sigv4_vended::SignedVending>::default());
    scenarios.push(Box::<glue_native_maintenance::GlueNativeMaintenance>::default());
    scenarios.push(Box::<iceberg_complex_defaults::IcebergComplexDefaults>::default());
    scenarios.extend(iceberg_delete_warm::scenarios());
    scenarios.extend(iceberg_large_read::scenarios());
    scenarios.push(iceberg_large_read::affinity());
    scenarios.push(Box::new(
        iceberg_large_schema::LargeSchemaStatements::default(),
    ));
    scenarios.push(Box::new(
        iceberg_delete_applicability::IcebergDeleteApplicability::default(),
    ));
    scenarios.push(Box::new(
        iceberg_manifest_pruning::IcebergManifestPruning::default(),
    ));
    scenarios.push(Box::new(
        iceberg_progressive_discovery::IcebergProgressiveDiscovery::default(),
    ));
    scenarios.push(Box::new(
        iceberg_progressive_discovery::IcebergColdProjection::default(),
    ));
    scenarios.push(Box::new(
        managed_output_storage::ManagedOutputStorage::default(),
    ));
    scenarios.extend(distributed_writer::scenarios());
    scenarios.extend(coordinator_lifecycle::scenarios());
    scenarios.extend(catalog_state::scenarios());
    scenarios.extend(catalog_publication::scenarios());
    scenarios.push(Box::new(
        catalog_manifest_pages::CatalogManifestPages::default(),
    ));
    scenarios.extend(mv_recovery::scenarios());
    scenarios.extend(mv_uea7_documents::scenarios());
    scenarios.push(Box::new(mv_uea7_storage::MvStorageContract::default()));
    scenarios.extend(rpc_trust::scenarios());
    scenarios.extend(paimon::scenarios());
    scenarios.extend(rpc_ingress::scenarios());
    scenarios.extend(task_creation::scenarios());
    scenarios.extend(exchange_normal_close::scenarios());
    scenarios.extend(exchange_flow::scenarios());
    scenarios.extend(exchange_flow::merging_exchange::scenarios());
    scenarios.extend(preparation_capacity::scenarios());
    scenarios.extend(execution_failure::scenarios(options));
    scenarios.extend(execution_failure_representation::scenarios());
    scenarios.extend(execution_failure_streaming::scenarios());
    #[cfg(unix)]
    scenarios.extend(execution_failure_prepared::scenarios());
    scenarios.extend(table_maintenance::scenarios());
    scenarios.extend(auth_g1::scenarios());
    scenarios.extend(auth_g2::scenarios());
    scenarios.extend(auth_g5::scenarios());
    scenarios.extend(auth_sources::scenarios());
    scenarios.extend(web_ui::scenarios());
    scenarios.extend(trino_interop::scenarios());
    #[cfg(unix)]
    scenarios.push(Box::<role_directories::RoleDirectories>::default());
    scenarios.push(Box::new(example_role_directories::ExampleRoleDirectories));
    scenarios.push(Box::<role_directories::RoleHealthTrino484>::default());
    scenarios.push(Box::<role_startup::RoleStartupSigterm>::default());
    scenarios.extend(trino_protocol::scenarios());
    scenarios.push(Box::<mysql_metadata::Metadata<8>>::default());
    scenarios.push(Box::<mysql_metadata::Metadata<9>>::default());
    scenarios.push(Box::<mysql_reads::Reads<8>>::default());
    scenarios.push(Box::<mysql_reads::Reads<9>>::default());
    scenarios.push(Box::<mysql_writes::Writes<8, false, false, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<8, true, false, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<9, false, false, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<9, true, false, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<8, false>>::default());
    scenarios.push(Box::<mysql_writes::Writes<8, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<9, false>>::default());
    scenarios.push(Box::<mysql_writes::Writes<9, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<8, false, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<8, true, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<9, false, true>>::default());
    scenarios.push(Box::<mysql_writes::Writes<9, true, true>>::default());
    scenarios.push(Box::new(
        show_metadata_type_signatures::ShowMetadataTypeSignatures,
    ));
    scenarios.push(Box::new(
        static_catalog_placement::StaticCatalogPlacement::default(),
    ));
    scenarios.push(Box::<role_local_rest_identity::RoleLocalRestIdentity>::default());
    scenarios.push(Box::<role_local_rest_mv::RoleLocalRestMv>::default());
    scenarios.push(Box::new(sql_client::SharedSqlClient::default()));
    scenarios.push(Box::new(sql_client_ctas::SharedCtasCount::default()));
    scenarios.push(Box::new(query_tool::QueryTool));
    scenarios
}

#[cfg(test)]
mod tests {
    #[test]
    fn registered_scenarios_have_valid_functional_declarations() {
        crate::runner::validate_features(&super::all()).unwrap();
    }
}
