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

//! Application catalog registry and connector materialization.
//!
//! The SQL catalog vocabulary exposes neutral `ResolvedAnalyzerTable` facts.
//! This module owns catalog registry membership and all connector control
//! acquisition needed to materialize them.
//!
//! The seam against query assembly runs through
//! [`ConnectorQueryTableMaterialization`]: acquiring the connector control
//! lease and projecting connector metadata into neutral catalog facts is a
//! catalog responsibility and lives here, while turning those facts into a
//! request-local SQL binding belongs to query assembly. The dependency is
//! therefore one-way: query assembly reads this module, and this module never
//! reaches back into it.

use crate::connector::schema_creation::CoordinatorSchemaLoad;
use std::sync::{Arc, RwLock};

use novarocks_sql::compiler::CatalogRelationMissingKind;
use novarocks_sql::planning::catalog::PlannerMemoryCatalog;

mod registry;
pub(crate) mod relation;
mod service;
#[cfg(test)]
mod variant_identity;

use registry::CatalogRegistry;
pub use service::QueryCatalogService;

/// Typed result of resolving one catalog relation for an admitted request.
///
/// `Missing` is the only variant that a SQL completion adapter may project as
/// an absent relation. Every other failure terminates completion instead of
/// making an unavailable or inconsistent catalog look like a missing table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CatalogResolutionError {
    Missing {
        kind: CatalogRelationMissingKind,
        reason: String,
    },
    Failed {
        message: String,
        error: novarocks_sql::compiler::SqlCompileError,
        original_connector: Option<
            Box<(
                novarocks_connector_types::ConnectorError,
                novarocks_failure_types::SharedFailureCause,
            )>,
        >,
    },
}

impl CatalogResolutionError {
    pub fn missing(reason: impl Into<String>) -> Self {
        Self::missing_with_kind(CatalogRelationMissingKind::Table, reason)
    }

    pub fn missing_with_kind(kind: CatalogRelationMissingKind, reason: impl Into<String>) -> Self {
        Self::Missing {
            kind,
            reason: reason.into(),
        }
    }

    pub fn failed(message: impl Into<String>) -> Self {
        let message = message.into();
        Self::Failed {
            error: novarocks_sql::compiler::SqlCompileError::Compilation(message.clone()),
            original_connector: None,
            message,
        }
    }

    /// Retain the producer's selected cause across statement memoization and
    /// SQL completion. A message never selects a failure classification.
    pub fn from_connector(error: novarocks_connector_types::ConnectorError) -> Self {
        use novarocks_connector_types::ConnectorErrorKind;
        use novarocks_sql::compiler::SqlCompileError;
        let message = error.to_string();
        let source = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<novarocks_failure_types::SharedFailureCause>())
            .cloned();
        let original_source = source
            .clone()
            .unwrap_or_else(|| novarocks_failure_types::SharedFailureCause::new(error.clone()));
        let original_connector = Some(Box::new((error.clone(), original_source.clone())));
        let error = if let Some(source) = source {
            match source.downcast_ref::<novarocks_scalar_types::CompileControlError>() {
                Some(control) => SqlCompileError::from(control.clone()),
                None => SqlCompileError::CompilationSource(source),
            }
        } else {
            match error.kind() {
                ConnectorErrorKind::Cancelled => SqlCompileError::Cancelled,
                ConnectorErrorKind::DeadlineExceeded => SqlCompileError::DeadlineExceeded,
                ConnectorErrorKind::ResourceExhausted => SqlCompileError::ResourceExhausted,
                _ => SqlCompileError::CompilationSource(original_source),
            }
        };
        Self::Failed {
            message,
            error,
            original_connector,
        }
    }

    pub(crate) fn original_connector(
        &self,
    ) -> Option<(
        &novarocks_connector_types::ConnectorError,
        &novarocks_failure_types::SharedFailureCause,
    )> {
        match self {
            Self::Failed {
                original_connector, ..
            } => original_connector
                .as_deref()
                .map(|(error, source)| (error, source)),
            Self::Missing { .. } => None,
        }
    }

    pub(super) fn is_object_outcome(&self) -> bool {
        use novarocks_connector_types::ConnectorErrorKind;
        matches!(self, Self::Missing { .. })
            || self.original_connector().is_some_and(|(error, _)| {
                matches!(
                    error.kind(),
                    ConnectorErrorKind::NotFound
                        | ConnectorErrorKind::PermissionDenied
                        | ConnectorErrorKind::Unsupported
                        | ConnectorErrorKind::CorruptData
                )
            })
    }

    pub fn into_compile(self) -> novarocks_sql::compiler::SqlCompileError {
        match self {
            Self::Missing { reason, .. } => {
                novarocks_sql::compiler::SqlCompileError::Compilation(reason)
            }
            Self::Failed { error, .. } => error,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Self::Missing { reason, .. } => reason,
            Self::Failed { message, .. } => message,
        }
    }

    pub fn into_message(self) -> String {
        match self {
            Self::Missing { reason, .. } => reason,
            Self::Failed { message, .. } => message,
        }
    }
}

pub(super) fn catalog_application_resolution_error(
    error: novarocks_catalog::CatalogApplicationError,
) -> CatalogResolutionError {
    let cause = error
        .source_failure()
        .cloned()
        .unwrap_or_else(|| novarocks_failure_types::SharedFailureCause::new(error));
    CatalogResolutionError::from(novarocks_sql::compiler::SqlCompileError::CompilationSource(
        cause,
    ))
}

impl From<novarocks_sql::compiler::SqlCompileError> for CatalogResolutionError {
    fn from(error: novarocks_sql::compiler::SqlCompileError) -> Self {
        Self::Failed {
            message: error.to_string(),
            error,
            original_connector: None,
        }
    }
}

impl std::fmt::Display for CatalogResolutionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.message())
    }
}

impl std::error::Error for CatalogResolutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Missing { .. } => None,
            Self::Failed { error, .. } => Some(error),
        }
    }
}

pub type CatalogResolutionResult<T> = Result<T, CatalogResolutionError>;

/// Connector-neutral table facts admitted for one request.  Core projects the
/// typed SPI metadata into SQL facts, preserves the opaque scan authority, and
/// never decodes a connector table handle or metadata payload.
#[derive(Clone)]
pub struct ConnectorQueryTableMaterialization {
    /// The exact sealed metadata used to materialize this SQL relation. It
    /// remains request-local so CREATE can ask the connector for opaque source
    /// field identities without resolving a newer generation.
    pub source_metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
    pub columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
    pub row_lineage_metadata_columns: Vec<novarocks_catalog_types::schema::ColumnDef>,
    pub read_table: novarocks_connector_types::ConnectorTableHandle,
    pub read_schema: arrow::datatypes::SchemaRef,
    pub read_selector: novarocks_connector_types::ConnectorReadSelector,
    pub sql_planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts,
    pub statistics_pin: Option<crate::connector::backend::ResolvedTableStatisticsPin>,
    pub planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
}

/// Resolve a connector-defined alias while retaining typed absence semantics.
pub fn load_connector_table_alias_materialization_with_lease_typed(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    catalog: &str,
    namespace: &str,
    alias: &str,
) -> CatalogResolutionResult<ConnectorQueryTableMaterialization> {
    load_connector_table_materialization_with_resolution_typed(
        controls,
        context,
        catalog,
        namespace,
        alias,
        novarocks_connector_api::connector::ConnectorTableResolution::ConnectorReadAlias,
    )
}

pub(crate) fn load_connector_table_materialization_with_resolution_typed(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    catalog: &str,
    namespace: &str,
    table: &str,
    resolution: novarocks_connector_api::connector::ConnectorTableResolution,
) -> CatalogResolutionResult<ConnectorQueryTableMaterialization> {
    let catalog_name = novarocks_connector_types::CatalogName::parse(catalog)
        .map_err(|error| CatalogResolutionError::failed(error.to_string()))?;
    let planning_pin = controls
        .acquire_current(&catalog_name)
        .map_err(CatalogResolutionError::from_connector)?;
    load_connector_table_materialization_at_pin(planning_pin, context, namespace, table, resolution)
}

pub(super) fn load_connector_table_materialization_at_pin(
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    namespace: &str,
    table: &str,
    resolution: novarocks_connector_api::connector::ConnectorTableResolution,
) -> CatalogResolutionResult<ConnectorQueryTableMaterialization> {
    use novarocks_connector_api::connector::ConnectorTableRequest;
    use novarocks_connector_types::ConnectorTableIdentity;

    let catalog_name = planning_pin.binding().descriptor().catalog_name.clone();
    // The query-wide collector is attached at admitted query preparation, but
    // only this exact planning pin knows which catalog generation a
    // metadata response belongs to. Decorate this one request after acquiring
    // the lease so a multi-catalog query cannot misattribute a vended seed.
    let context = if context.vended_credential_lease_sink().is_some() {
        context
            .with_vended_credential_lease_collection(
                planning_pin
                    .binding()
                    .catalog_properties()
                    .map_err(CatalogResolutionError::from_connector)?
                    .clone(),
            )
            .map_err(|error| CatalogResolutionError::failed(error.to_string()))?
    } else {
        context
    };
    let metadata = planning_pin
        .binding()
        .metadata()
        .load_coordinator_table(ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            resolution,
            context,
        })
        // An absent relation is a SQL name-resolution failure, not a connector
        // incident: render the vocabulary the rest of the engine already
        // recognizes instead of leaking the connector's own wording.
        .map_err(|error| connector_table_resolution_error(error, namespace, table))?;
    connector_table_materialization_for_resolution(metadata, planning_pin, resolution)
        .map_err(CatalogResolutionError::failed)
}

pub(crate) async fn load_connector_table_materialization_with_resolution_async(
    controls: &dyn novarocks_connector_api::connector::ConnectorControlResolver,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    catalog: &str,
    namespace: &str,
    table: &str,
    resolution: novarocks_connector_api::connector::ConnectorTableResolution,
) -> CatalogResolutionResult<ConnectorQueryTableMaterialization> {
    let catalog_name = novarocks_connector_types::CatalogName::parse(catalog)
        .map_err(|error| CatalogResolutionError::failed(error.to_string()))?;
    let planning_pin = controls
        .acquire_current(&catalog_name)
        .map_err(CatalogResolutionError::from_connector)?;
    load_connector_table_materialization_at_pin_async(
        planning_pin,
        context,
        namespace,
        table,
        resolution,
    )
    .await
}

pub(super) async fn load_connector_table_materialization_at_pin_async(
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    context: novarocks_connector_api::connector::ConnectorRequestContext,
    namespace: &str,
    table: &str,
    resolution: novarocks_connector_api::connector::ConnectorTableResolution,
) -> CatalogResolutionResult<ConnectorQueryTableMaterialization> {
    use novarocks_connector_api::connector::ConnectorTableRequest;
    use novarocks_connector_types::ConnectorTableIdentity;

    let catalog_name = planning_pin.binding().descriptor().catalog_name.clone();
    // The query-wide collector is attached at admitted query preparation, but
    // only this exact planning pin knows which catalog generation a
    // metadata response belongs to. Decorate this one request after acquiring
    // the lease so a multi-catalog query cannot misattribute a vended seed.
    let context = if context.vended_credential_lease_sink().is_some() {
        context
            .with_vended_credential_lease_collection(
                planning_pin
                    .binding()
                    .catalog_properties()
                    .map_err(CatalogResolutionError::from_connector)?
                    .clone(),
            )
            .map_err(|error| CatalogResolutionError::failed(error.to_string()))?
    } else {
        context
    };
    let metadata = crate::connector::schema_creation::load_coordinator_table_async(
        planning_pin.binding().metadata().as_ref(),
        ConnectorTableRequest {
            table: ConnectorTableIdentity {
                catalog_name,
                namespace: Arc::from(namespace),
                table: Arc::from(table),
            },
            resolution,
            context,
        },
    )
    .await
    // An absent relation is a SQL name-resolution failure, not a connector
    // incident: render the vocabulary the rest of the engine already
    // recognizes instead of leaking the connector's own wording.
    .map_err(|error| connector_table_resolution_error(error, namespace, table))?;
    connector_table_materialization_for_resolution(metadata, planning_pin, resolution)
        .map_err(CatalogResolutionError::failed)
}

pub(super) fn connector_table_resolution_error(
    error: novarocks_connector_types::ConnectorError,
    namespace: &str,
    table: &str,
) -> CatalogResolutionError {
    match error.kind() {
        novarocks_connector_types::ConnectorErrorKind::NotFound => {
            CatalogResolutionError::missing(format!("unknown table: {namespace}.{table}"))
        }
        _ => CatalogResolutionError::from_connector(error),
    }
}

/// Keep the metadata schema and executable read selector from the same request.
/// Callers must never bind a Historical schema and accidentally read Current.
fn connector_table_materialization_for_resolution(
    metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
    resolution: novarocks_connector_api::connector::ConnectorTableResolution,
) -> Result<ConnectorQueryTableMaterialization, String> {
    let mut materialization =
        connector_table_materialization_from_metadata(metadata, planning_pin)?;
    if let novarocks_connector_api::connector::ConnectorTableResolution::HistoricalSnapshot(
        snapshot,
    ) = resolution
    {
        materialization.read_selector =
            novarocks_connector_types::ConnectorReadSelector::SnapshotId(snapshot);
    }
    Ok(materialization)
}

pub fn connector_table_materialization_from_metadata(
    metadata: novarocks_connector_api::connector::ConnectorTableMetadata,
    planning_pin: novarocks_connector_api::connector::ConnectorControlPlanningPin,
) -> Result<ConnectorQueryTableMaterialization, String> {
    use novarocks_connector_types::{ConnectorTableColumnRole, ConnectorTableColumnVisibility};

    let mut columns = Vec::new();
    let mut row_lineage_metadata_columns = Vec::new();
    for (ordinal, field) in metadata.schema().fields().iter().enumerate() {
        let fact = metadata.planning_facts.column_facts().get(ordinal);
        let column = crate::connector::sql_column_from_connector_binding(
            field.name(),
            metadata
                .execution_schema()
                .binding(ordinal)
                .ok_or("catalog execution schema is missing an authored column")?,
            &metadata.planning_facts,
            ordinal,
        )?;
        match fact.map(|fact| fact.role()) {
            Some(ConnectorTableColumnRole::RowLineageSystem) => {
                row_lineage_metadata_columns.push(column)
            }
            _ if matches!(
                fact.map(|fact| fact.visibility()),
                Some(ConnectorTableColumnVisibility::Hidden)
            ) => {}
            _ => columns.push(column),
        }
    }
    let statistics_pin = metadata
        .statistics_data_version
        .clone()
        .map(
            |data_version| crate::connector::backend::ResolvedTableStatisticsPin {
                table: metadata.table.clone(),
                data_version,
            },
        );
    let catalog_handle = planning_pin
        .binding()
        .catalog_handle()
        .map_err(|error| error.to_string())?
        .clone();
    if catalog_handle.catalog_name() != metadata.table.owner() {
        return Err(
            "connector metadata owner does not match the admitted catalog handle".to_string(),
        );
    }
    Ok(ConnectorQueryTableMaterialization {
        source_metadata: metadata.clone(),
        columns,
        row_lineage_metadata_columns,
        read_table: metadata.table.clone(),
        read_schema: Arc::new(metadata.schema().clone()),
        read_selector: novarocks_connector_types::ConnectorReadSelector::Current,
        sql_planning_facts: metadata.planning_facts.clone(),
        statistics_pin,
        planning_pin,
    })
}

/// Create an empty Coordinator query-catalog runtime with the built-in local
/// catalog registered. External catalog runtimes must be bound through
/// [`crate::catalog_application::CatalogRuntimeProjection`] after the
/// Coordinator has installed their Connector control generation.
pub fn new_query_catalog_service() -> QueryCatalogService {
    let local = Arc::new(RwLock::new(PlannerMemoryCatalog::default()));
    let service = QueryCatalogService::new(Arc::clone(&local), CatalogRegistry::new());
    service.register_catalog("default_catalog");
    service
}

/// Narrow source for request-local catalog snapshots.
///
/// Compilation and command handlers receive a frozen catalog view rather than
/// the aggregate application state that historically owned it. The trait lives
/// beside `QueryCatalogService` — the only type it exposes — so that catalog
/// consumers do not have to reach into query assembly to name it. Implementors
/// are the composition-side capability values.
pub trait CatalogServiceSource {
    fn catalog_service(&self) -> &Arc<QueryCatalogService>;
}

/// Freezes a catalog source into an owned, request-local catalog view.
///
/// Both the source trait and the produced service belong to this module, so
/// the snapshot operation does too: it reads catalog state and writes catalog
/// state, and knows nothing about query compilation.
pub fn catalog_service_snapshot(source: &impl CatalogServiceSource) -> QueryCatalogService {
    QueryCatalogService::new(
        Arc::new(RwLock::new(source.catalog_service().local_snapshot())),
        source.catalog_service().registry_snapshot(),
    )
}

/// Query-local overlays never call this helper: they are scoped to their
/// binding store and are not registered in the shared catalog in the first
/// place.
pub fn drop_local_table_registration_if_exists(
    source: &impl CatalogServiceSource,
    namespace: &str,
    table: &str,
) -> Result<(), String> {
    let mut guard = source
        .catalog_service()
        .local()
        .write()
        .map_err(|error| format!("standalone catalog write lock: {error}"))?;
    match guard.drop_table(namespace, table) {
        Ok(()) => Ok(()),
        Err(error) if error.contains("unknown") => Ok(()),
        Err(error) => Err(format!("drop local table metadata: {error}")),
    }
}

#[cfg(test)]
mod typed_resolution_tests {
    use novarocks_connector_types::{ConnectorError, ConnectorErrorKind};

    use super::{CatalogResolutionError, connector_table_resolution_error};

    #[test]
    fn catalog_memo_preserves_original_controls_and_domain_causes() {
        use novarocks_scalar_types::{
            CompileControlError, owned_resources::layout::LayoutResourceError,
        };
        use novarocks_sql::compiler::SqlCompileError;
        for control in [
            CompileControlError::Cancelled,
            CompileControlError::DeadlineExceeded,
            CompileControlError::ResourceExhausted,
            CompileControlError::from_domain(LayoutResourceError::SourceModel),
        ] {
            let error = CatalogResolutionError::from_connector(
                ConnectorError::compile_interruption(control.clone()),
            );
            assert_eq!(error.clone().into_compile(), SqlCompileError::from(control));
        }
        let connector = ConnectorError::new(ConnectorErrorKind::Unsupported, "unknown table: db.t");
        let error = connector_table_resolution_error(connector.clone(), "db", "t");
        let SqlCompileError::CompilationSource(source) = error.into_compile() else {
            panic!("message text cannot turn a real capability refusal into absence");
        };
        assert_eq!(source.downcast_ref::<ConnectorError>(), Some(&connector));
    }

    #[test]
    fn connector_not_found_is_the_only_missing_resolution() {
        let missing = connector_table_resolution_error(
            ConnectorError::new(ConnectorErrorKind::NotFound, "connector-specific absence"),
            "sales",
            "orders",
        );
        let unavailable = connector_table_resolution_error(
            ConnectorError::new(
                ConnectorErrorKind::Unavailable,
                "catalog service unavailable",
            ),
            "sales",
            "orders",
        );

        assert_eq!(
            missing,
            CatalogResolutionError::Missing {
                kind: novarocks_sql::compiler::CatalogRelationMissingKind::Table,
                reason: "unknown table: sales.orders".to_string(),
            }
        );
        assert_eq!(
            unavailable.message(),
            "Unavailable: catalog service unavailable"
        );
        let novarocks_sql::compiler::SqlCompileError::CompilationSource(source) =
            unavailable.into_compile()
        else {
            panic!("an unavailable connector must retain its original cause");
        };
        assert_eq!(
            source.downcast_ref::<ConnectorError>().unwrap().kind(),
            ConnectorErrorKind::Unavailable,
        );
    }
}
