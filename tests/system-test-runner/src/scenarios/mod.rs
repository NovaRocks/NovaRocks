use crate::scenario::Scenario;

mod catalog_manifest_pages;
mod catalog_publication;
mod catalog_state;
mod connector;
mod coordinator_lifecycle;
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
mod iceberg_complex_defaults;
mod iceberg_delete_applicability;
mod iceberg_delete_oracle;
mod iceberg_delete_warm;
mod iceberg_manifest_pruning;
#[cfg(unix)]
mod independent_root_target;
mod json_membership;
mod listing;
mod listing_real_rest;
mod managed_output_storage;
mod memory_attribution;
mod mv_recovery;
mod mv_uea7;
mod mv_uea7_documents;
mod mv_uea7_storage;
mod paimon;
mod preparation_capacity;
mod provider_mysql_actors;
mod query_concurrency;
mod query_lifecycle;
mod query_output;
mod query_tool;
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
mod rpc;
mod rpc_ingress;
mod rpc_trust;
mod runtime_filter;
mod show_metadata_type_signatures;
mod sql_client;
mod sql_client_ctas;
mod sql_execution_controls;
mod state_family;
mod static_catalog_placement;
mod table_maintenance;
mod task_create_hold;
mod task_creation;
mod task_evidence;
mod trino_interop;
mod trino_protocol;
mod uea4_catalog_planning;
mod uea4_range_reads;
mod uea4_scan_readiness;
mod worker_membership;
mod writer_statement_actor;

pub fn all() -> Vec<Box<dyn Scenario>> {
    let mut scenarios = Vec::new();
    scenarios.extend(worker_membership::scenarios());
    scenarios.extend(query_lifecycle::scenarios());
    scenarios.extend(json_membership::scenarios());
    scenarios.extend(query_concurrency::scenarios());
    scenarios.extend(query_output::scenarios());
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
    scenarios.extend(uea4_catalog_planning::scenarios());
    scenarios.extend(uea4_range_reads::scenarios());
    scenarios.extend(uea4_scan_readiness::scenarios());
    scenarios.extend(runtime_filter::scenarios());
    scenarios.extend(runtime_filter::rpc_trust_directional_scenarios());
    scenarios.extend(connector::scenarios());
    scenarios.push(Box::<iceberg_complex_defaults::IcebergComplexDefaults>::default());
    scenarios.extend(iceberg_delete_warm::scenarios());
    scenarios.push(Box::new(
        iceberg_delete_applicability::IcebergDeleteApplicability::default(),
    ));
    scenarios.push(Box::new(
        iceberg_manifest_pruning::IcebergManifestPruning::default(),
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
    scenarios.extend(preparation_capacity::scenarios());
    scenarios.extend(execution_failure::scenarios());
    scenarios.extend(execution_failure_representation::scenarios());
    scenarios.extend(execution_failure_streaming::scenarios());
    #[cfg(unix)]
    scenarios.extend(execution_failure_prepared::scenarios());
    scenarios.extend(state_family::scenarios());
    scenarios.extend(table_maintenance::scenarios());
    scenarios.extend(trino_interop::scenarios());
    #[cfg(unix)]
    scenarios.push(Box::<role_directories::RoleDirectories>::default());
    scenarios.push(Box::new(example_role_directories::ExampleRoleDirectories));
    scenarios.push(Box::<role_directories::RoleHealthTrino484>::default());
    scenarios.push(Box::<role_startup::RoleStartupSigterm>::default());
    scenarios.extend(trino_protocol::scenarios());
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

/// Kept discoverable for audit; these scenes must not provision or run fixtures.
pub fn disabled_reason(name: &str) -> Option<&'static str> {
    match name {
        "connector/paimon-read-data"
        | "connector/paimon-snapshot-and-schema"
        | "connector/paimon-merge-filter-correctness"
        | "connector/paimon-cancel-and-budget"
        | "connector/paimon-unsupported-and-binding"
        | "connector/iceberg-paimon-read"
        | "uea4/catalog-planning-smoke"
        | "uea4/iceberg-held-read-cancellation"
        | "uea4/catalog-planning-no-fe-quota"
        | "uea4/catalog-planning-responsibility"
        | "catalog/provider-read-queued-progress"
        | "uea4/scan-producer-readiness"
        | "uea4/scan-producer-cancel" => Some(
            "Paimon provider is suspended until paimon-rust and its readers support Arrow 60 and zstd 0.14",
        ),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn registered_scenarios_have_valid_functional_declarations() {
        crate::runner::validate_features(&super::all()).unwrap();
    }
}
