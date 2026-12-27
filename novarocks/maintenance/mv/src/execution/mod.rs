//! Compile and activate materialized view writes against the original refresh facts.

pub(crate) mod activation_cpu;
pub(crate) mod activation_preparation;
mod activation_request;
mod activation_source;
pub(crate) mod aggregate_state_write;
pub(crate) mod content_estimate;
pub(crate) mod create_preparation;
pub(crate) mod create_publication;
pub(crate) mod first_refresh_staging;
pub mod iceberg_activation;
pub(crate) mod incremental_staging;
pub(crate) mod partition_replace;
pub(crate) mod query_local_bindings;
pub mod refresh_artifact;
pub(crate) mod refresh_cost;
pub mod refresh_explain;
pub mod refresh_handoff;
pub mod refresh_preparation;

pub use activation_request::OriginalMvWritePreparationRequest;
pub use activation_source::MvWritePreparationCustody;

#[derive(Clone)]
pub struct MvWritePlanning {
    pub functions: std::sync::Arc<novarocks_functions::EngineFunctionCatalog>,
    pub sealed_functions: std::sync::Arc<novarocks_functions::PureEngineFunctionCatalog>,
    pub constant_policy: novarocks_functions::ConstantValidation,
    pub statistics:
        std::sync::Arc<novarocks_query::preparation::unified_statistics::UnifiedStatisticsResolver>,
    pub carrier: novarocks_query::preparation::package_freeze::CompiledPackageCarrier,
}

#[derive(Clone)]
pub(crate) struct MvWriteReads {
    pub(crate) apply_operations_bytes: usize,
    pub(crate) control: std::sync::Arc<novarocks_catalog::ConnectorControlHost>,
    pub(crate) blocking: novarocks_query::blocking_io::ConnectorBlockingIoSupervisor,
}
pub(crate) use activation_source::MvWritePreparationFailure;

pub mod write;
