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

//! One exact control planning pin for an ordinary table/view or historical decision.

use super::{CatalogResolutionError, CatalogResolutionResult, ConnectorQueryTableMaterialization};
use crate::connector::schema_creation::CoordinatorSchemaLoad;
use crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    CatalogName, ConnectorCurrentView, ConnectorError, ConnectorErrorKind,
    ConnectorNamespaceIdentity, ConnectorObjectKind, ConnectorReadReferenceFacts,
    ConnectorReadSelector, ConnectorSemanticFact, ConnectorTableIdentity, ConnectorViewDialect,
    ConnectorViewIdentity, ConnectorViewMetadataValue,
};
use novarocks_sql::compiler::{
    CatalogRelationFact, CatalogRelationMissingKind, CatalogRelationNeed,
    CatalogTimeTravelResolution,
};
use novarocks_sql::planning::catalog::{
    SqlTimeTravelSnapshotBindingFacts, SqlViewColumn, SqlViewDefinition, SqlViewDialect,
    SqlViewOrigin,
};
use std::sync::Arc;

#[derive(Clone)]
pub struct ConnectorQueryViewMaterialization {
    pub(crate) definition: Arc<SqlViewDefinition>,
    pub(crate) current: Option<Arc<ConnectorCurrentView>>,
    // Retains the actual observation generation without granting a scan token.
    pub(crate) planning_pin: ConnectorControlPlanningPin,
}

impl ConnectorQueryViewMaterialization {
    pub(crate) fn is_materialized(&self) -> bool {
        self.current
            .as_ref()
            .is_some_and(|view| matches!(view.kind, ConnectorObjectKind::MaterializedView { .. }))
    }

    /// Bind the public declaration for column resolution only. No storage
    /// pointer, stored SQL or base table participates in this decision.
    pub(crate) fn bind_mv_declaration(
        &self,
        bindings: &super::super::query_bindings::QueryTableBindingStore,
    ) -> Result<novarocks_sql::binding::SqlTableBindingId, String> {
        use super::super::query_bindings::{
            QueryTableBinding, QueryTableBindingAdmission, QueryTableBindingKey,
        };
        use novarocks_sql::column_value_type::ColumnValueType;
        use novarocks_sql::planning::catalog::{
            ConnectorReadTableFacts, materialize_connector_read_table,
        };
        let name = &self.definition.identity;
        let key = QueryTableBindingKey::strict_base(&name.catalog, &name.namespace, &name.table);
        bindings.resolve_or_insert_with_id(key, |binding| {
            let columns = self
                .definition
                .columns
                .iter()
                .map(|column| {
                    novarocks_catalog_types::schema::ColumnDef::from_value_type(
                        column.name.to_string(),
                        column.value_type.clone(),
                        None,
                    )
                })
                .collect::<Result<Vec<_>, _>>()
                .map_err(|error| error.to_string())?;
            let fields = columns
                .iter()
                .map(|column| {
                    arrow::datatypes::Field::new(
                        &column.name,
                        column.data_type.clone(),
                        column.nullable,
                    )
                })
                .collect::<Vec<_>>();
            let resolved = materialize_connector_read_table(ConnectorReadTableFacts {
                catalog: name.catalog.clone(),
                namespace: name.namespace.clone(),
                table: name.table.clone(),
                columns,
                iceberg_row_lineage_metadata_columns: Vec::new(),
                binding,
                selector: ConnectorReadSelector::Current,
                schema: Arc::new(arrow::datatypes::Schema::new(fields)),
                planning_facts: novarocks_connector_types::ConnectorTablePlanningFacts::empty(),
            })?
            .into_resolved_table();
            Ok(QueryTableBinding {
                resolved,
                admission: QueryTableBindingAdmission::Exact(self.planning_pin.clone()),
                statistics_pin: None,
                source_metadata: None,
                scan_materialization: None,
                mv_target_read: None,
                write_target_admission: None,
                frozen_cohort_read: None,
                frozen_snapshot_materializations: Default::default(),
                prepared_source_reads: Default::default(),
            })
        })
    }
}

/// Called after all SELECT checks. Clone the observation before inspecting
/// its documents so no policy, Connector or I/O runs under the memo lock.
pub(crate) async fn is_mv_data_read(
    bindings: &super::super::query_bindings::QueryTableBindingStore,
    relation: &novarocks_catalog_types::naming::TableIdentity,
) -> Result<bool, novarocks_sql::compiler::SqlCompileError> {
    let key = super::super::query_bindings::QueryTableBindingKey::strict_base(
        &relation.catalog,
        &relation.namespace,
        &relation.table,
    );
    let observed = bindings
        .observed_relations
        .lock()
        .await
        .names
        .get(&key)
        .and_then(|result| result.as_ref().ok())
        .cloned();
    match observed {
        Some(StatementRelationObservation::View(view)) => Ok(view.is_materialized()),
        Some(StatementRelationObservation::Table(table)) => {
            crate::mv::domain::iceberg_guard::is_managed_storage(
                &table.planning_pin,
                &table.original,
                table.context.clone(),
            )
        }
        None => Ok(false),
    }
}

pub enum ConnectorQueryRelationMaterialization {
    Table {
        materialization: Box<ConnectorQueryTableMaterialization>,
        selection: Option<SqlTimeTravelSnapshotBindingFacts>,
    },
    View(ConnectorQueryViewMaterialization),
    SelectionRefused(Box<CatalogRelationFact>),
}

#[derive(Clone)]
enum StatementRelationObservation {
    Table(Arc<HeldTableObservation>),
    View(ConnectorQueryViewMaterialization),
}

struct HeldTableObservation {
    original: ConnectorTableMetadata,
    planning_pin: ConnectorControlPlanningPin,
    context: ConnectorRequestContext,
    complete: tokio::sync::OnceCell<ConnectorTableMetadata>,
}

#[derive(Default)]
pub(in crate::catalog_application) struct StatementRelationObservations {
    names: std::collections::HashMap<
        super::super::query_bindings::QueryTableBindingKey,
        CatalogResolutionResult<StatementRelationObservation>,
    >,
    objects:
        std::collections::HashMap<(CatalogName, ConnectorSemanticFact), Arc<HeldTableObservation>>,
}

impl StatementRelationObservations {
    pub(crate) fn frozen_views(
        &self,
    ) -> Vec<(
        super::super::query_bindings::QueryTableBindingKey,
        ConnectorQueryViewMaterialization,
    )> {
        self.names
            .iter()
            .filter_map(|(key, observed)| match observed {
                Ok(StatementRelationObservation::View(view)) => Some((key.clone(), view.clone())),
                _ => None,
            })
            .collect()
    }

    pub(crate) fn retain_frozen_views(
        &mut self,
        views: &[(
            super::super::query_bindings::QueryTableBindingKey,
            ConnectorQueryViewMaterialization,
        )],
    ) {
        for (key, view) in views {
            self.names
                .entry(key.clone())
                .or_insert_with(|| Ok(StatementRelationObservation::View(view.clone())));
        }
    }

    fn remember_table(
        &mut self,
        original: ConnectorTableMetadata,
        planning_pin: ConnectorControlPlanningPin,
        context: ConnectorRequestContext,
    ) -> CatalogResolutionResult<StatementRelationObservation> {
        let control = planning_pin.binding();
        let identity = match control
            .metadata()
            .exact_semantic_revision(&original.table, ConnectorReadSelector::Current)
        {
            Ok(revision)
                if revision.object_identity().connector()
                    == &control.descriptor().connector_name =>
            {
                Some((
                    original.identity.catalog_name.clone(),
                    revision.object_identity().clone(),
                ))
            }
            Ok(_) => {
                return Err(CatalogResolutionError::failed(
                    "table observation returned a semantic identity from another connector",
                ));
            }
            Err(error) if error.kind() == ConnectorErrorKind::Unsupported => None,
            Err(error) => return Err(CatalogResolutionError::from_connector(error)),
        };
        let hold = || {
            Arc::new(HeldTableObservation {
                original,
                planning_pin,
                context,
                complete: tokio::sync::OnceCell::new(),
            })
        };
        let held = match identity {
            Some(identity) => self.objects.entry(identity).or_insert_with(hold).clone(),
            None => hold(),
        };
        Ok(StatementRelationObservation::Table(held))
    }
}

#[derive(Clone, Copy)]
pub(in crate::catalog_application) enum StatementCatalogIo<'a> {
    Async,
    Governed(&'a MvRefreshPreparationIo),
    Synchronous,
}

pub(in crate::catalog_application) async fn load_statement_relation(
    bindings: &super::super::query_bindings::QueryTableBindingStore,
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
    complete_first: bool,
    io: StatementCatalogIo<'_>,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    use super::super::query_bindings::QueryTableBindingKey;
    let relation = need.relation();
    let key =
        QueryTableBindingKey::strict_base(&relation.catalog, &relation.namespace, &relation.table);
    let mut state = bindings.observed_relations.lock().await;
    let observation = if let Some(observed) = state.names.get(&key) {
        observed.clone()
    } else {
        bindings
            .require_catalog_observation_allowed()
            .map_err(CatalogResolutionError::failed)?;
        let held_mutation = bindings
            .resolved_lookup(&key)
            .and_then(Result::ok)
            .map(|id| bindings.binding(id))
            .transpose()
            .map_err(CatalogResolutionError::failed)?
            .and_then(|binding| {
                let original = binding.source_metadata.clone()?;
                let pin = binding.admission.exact_planning_pin().ok()?.clone();
                Some((original, pin))
            });
        let observed = match held_mutation {
            Some((original, pin)) => {
                let context = crate::connector::context_for_planning_pin_typed(&pin, context)
                    .map_err(CatalogResolutionError::from_connector)?;
                state.remember_table(original, pin, context)
            }
            None => {
                capture_statement_relation(
                    &mut state,
                    controls,
                    context.clone(),
                    need,
                    complete_first,
                    io,
                )
                .await
            }
        };
        if observed
            .as_ref()
            .err()
            .is_none_or(CatalogResolutionError::is_object_outcome)
        {
            state.names.insert(key, observed.clone());
        }
        observed
    }?;
    match observation {
        StatementRelationObservation::Table(held) => held.project(bindings, need, io).await,
        StatementRelationObservation::View(view) if need.version().is_none() => {
            Ok(ConnectorQueryRelationMaterialization::View(view))
        }
        StatementRelationObservation::View(_) => {
            Err(CatalogResolutionError::from_connector(ConnectorError::new(
                ConnectorErrorKind::Unsupported,
                "A view cannot be read at a historical table snapshot",
            )))
        }
    }
}

/// Capture the public object under the original catalog planning pin. A
/// metadata-only operation need not read its storage pointer.
pub(crate) async fn observe_public_view(
    planning: &ConnectorControlPlanningPin,
    identity: ConnectorViewIdentity,
    context: ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<Option<ConnectorCurrentView>, ConnectorError> {
    let context = crate::connector::context_for_planning_pin_typed(planning, context)?;
    context.original_operation_control().check_active()?;
    if identity.catalog_name != planning.binding().descriptor().catalog_name {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "view observation uses another catalog planning pin",
        ));
    }
    let capability = planning.binding().view_metadata().ok_or_else(|| {
        ConnectorError::new(
            ConnectorErrorKind::Unsupported,
            "catalog has no view metadata",
        )
    })?;
    let request = ConnectorViewRequest {
        view: identity.clone(),
        context,
    };
    let observed = match io {
        Some(io) => io.current_view(planning, request).await?,
        None => capability.current_view(request).await?,
    };
    if observed.as_ref().is_some_and(|view| {
        view.identity != identity || matches!(view.kind, ConnectorObjectKind::Table)
    }) {
        return Err(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "view observation returned a different object name or kind",
        ));
    }
    Ok(observed)
}

pub(crate) enum NamedViewStorage {
    OrdinaryView,
    CannotResolve,
    Foreign(Box<ConnectorTableMetadata>),
    Managed {
        original: Box<ConnectorTableMetadata>,
        documents: Box<KeyedDocumentView>,
    },
}

/// Follow only the exact, same-catalog storage pointer from this observation.
/// Preserve the Connector metadata used to establish UUID, main and layout.
pub(crate) async fn observe_public_view_storage(
    planning: &ConnectorControlPlanningPin,
    view: &ConnectorCurrentView,
    context: ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<NamedViewStorage, novarocks_mv::persistence::documents::MvDocumentError> {
    observe_public_view_storage_for_operation(planning, view, context, io, StorageRead::Current)
        .await
}

pub(crate) async fn observe_drop_storage(
    planning: &ConnectorControlPlanningPin,
    view: &ConnectorCurrentView,
    context: ConnectorRequestContext,
) -> Result<NamedViewStorage, novarocks_mv::persistence::documents::MvDocumentError> {
    observe_public_view_storage_for_operation(planning, view, context, None, StorageRead::Ownership)
        .await
}

enum StorageRead {
    Current,
    Ownership,
}

async fn observe_public_view_storage_for_operation(
    planning: &ConnectorControlPlanningPin,
    view: &ConnectorCurrentView,
    context: ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
    read: StorageRead,
) -> Result<NamedViewStorage, novarocks_mv::persistence::documents::MvDocumentError> {
    use crate::connector::schema_creation::load_coordinator_table_async;
    use crate::mv::domain::lake_rebuild::named_document_view;

    let ConnectorObjectKind::MaterializedView { storage_table } = &view.kind else {
        return Ok(NamedViewStorage::OrdinaryView);
    };
    let [namespace] = storage_table.namespace.as_ref() else {
        return Ok(NamedViewStorage::CannotResolve);
    };
    if storage_table.catalog.is_some() {
        return Ok(NamedViewStorage::CannotResolve);
    }
    if view.identity.catalog_name != planning.binding().descriptor().catalog_name {
        return Err(ConnectorError::new(
            ConnectorErrorKind::InvalidRequest,
            "view storage observation uses another catalog planning pin",
        )
        .into());
    }
    let context = crate::connector::context_for_planning_pin_typed(planning, context)?;
    context.original_operation_control().check_active()?;
    let table = ConnectorTableIdentity {
        catalog_name: view.identity.catalog_name.clone(),
        namespace: namespace.clone(),
        table: storage_table.name.clone(),
    };
    let loaded = match io {
        Some(io) => {
            io.metadata(
                planning,
                context.clone(),
                &table.namespace,
                &table.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await
        }
        None => {
            load_coordinator_table_async(
                planning.binding().metadata().as_ref(),
                ConnectorTableRequest {
                    table: table.clone(),
                    context: context.clone(),
                    resolution: ConnectorTableResolution::StrictBaseTable,
                },
            )
            .await
        }
    };
    let original = match loaded {
        Ok(original) if original.identity == table => original,
        Ok(_) => {
            return Err(ConnectorError::new(
                ConnectorErrorKind::CorruptData,
                "storage pointer resolved to another table name",
            )
            .into());
        }
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
            return Ok(NamedViewStorage::CannotResolve);
        }
        Err(error) => return Err(error.into()),
    };
    let Some(documents) = named_document_view(planning, &original, context.clone())? else {
        return Ok(NamedViewStorage::Foreign(Box::new(original)));
    };
    let original = match read {
        StorageRead::Ownership => original,
        StorageRead::Current => {
            complete_mv_storage_ancestry(planning, original, &documents, &context, io).await?
        }
    };
    Ok(NamedViewStorage::Managed {
        original: Box::new(original),
        documents: Box::new(documents),
    })
}

/// A refs-only load can describe main without retaining the parents needed
/// by an unadorned compaction. Complete that same observed metadata revision.
async fn complete_mv_storage_ancestry(
    planning: &ConnectorControlPlanningPin,
    original: ConnectorTableMetadata,
    documents: &KeyedDocumentView,
    context: &ConnectorRequestContext,
    io: Option<&MvRefreshPreparationIo>,
) -> Result<ConnectorTableMetadata, novarocks_mv::persistence::documents::MvDocumentError> {
    use crate::connector::schema_creation::{connector_schema_error, with_schema_creation};

    let Some(snapshot) = documents.current_snapshot else {
        return Ok(original);
    };
    if original.source_read_facts().is_none()
        || documents
            .current_refresh_state
            .as_ref()
            .map_or(true, Option::is_some)
        || documents
            .current_records
            .iter()
            .any(|record| record.owner == MV_RESULT_DOCUMENT_OWNER)
    {
        return Ok(original);
    }
    let connector = planning.binding().metadata();
    if connector.observed_read_references(&original, context)?.1 {
        return Ok(original);
    }
    let storage = planning.derive_document_storage_lease()?;
    let snapshot = storage.project_keyed_snapshot(&original, snapshot, true, context.clone())?;
    if !snapshot.is_some_and(|snapshot| snapshot.operation == ConnectorSnapshotOperation::Replace) {
        return Ok(original);
    }
    let prepared = match io {
        Some(io) => {
            io.complete_table_observation(planning, &original, context.clone())
                .await?
        }
        None => {
            connector
                .complete_table_observation(&original, context.clone())
                .await?
        }
    };
    with_schema_creation(context, |creation| {
        connector.create_prepared_table(prepared, creation)
    })
    .map_err(|error| connector_schema_error(error).into())
}

async fn capture_statement_relation(
    state: &mut StatementRelationObservations,
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
    complete_first: bool,
    io: StatementCatalogIo<'_>,
) -> CatalogResolutionResult<StatementRelationObservation> {
    use crate::connector::schema_creation as schema;
    let (planning_pin, identity, context) = begin(controls, context, need)?;
    let metadata = planning_pin.binding().metadata();
    let request = ConnectorTableRequest {
        table: identity.clone(),
        resolution: ConnectorTableResolution::StrictBaseTable,
        context: context.clone(),
    };
    let loaded = match (io, complete_first) {
        (StatementCatalogIo::Governed(io), true) => {
            io.source_table_metadata(
                &planning_pin,
                context.clone(),
                &identity.namespace,
                &identity.table,
            )
            .await
        }
        (StatementCatalogIo::Governed(io), false) => {
            io.metadata(
                &planning_pin,
                context.clone(),
                &identity.namespace,
                &identity.table,
                ConnectorTableResolution::StrictBaseTable,
            )
            .await
        }
        (StatementCatalogIo::Async, true) => {
            schema::load_coordinator_source_table_async(metadata.as_ref(), request).await
        }
        (StatementCatalogIo::Async, false) => {
            schema::load_coordinator_table_async(metadata.as_ref(), request).await
        }
        (StatementCatalogIo::Synchronous, true) => metadata
            .prepare_complete_table_observation_sync(request, None)
            .and_then(|prepared| create_prepared_table(metadata.as_ref(), prepared, &context)),
        (StatementCatalogIo::Synchronous, false) => metadata.load_coordinator_table(request),
    };
    match loaded {
        Ok(original) if original.identity == identity => {
            state.remember_table(original, planning_pin, context)
        }
        Ok(_) => Err(CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "Original table observation returned another name",
        ))),
        Err(error) if error.kind() == ConnectorErrorKind::NotFound => {
            let capability = planning_pin
                .binding()
                .view_metadata()
                .ok_or_else(no_view_capability)?;
            if !matches!(io, StatementCatalogIo::Synchronous) {
                let request = ConnectorViewIdentity {
                    catalog_name: identity.catalog_name.clone(),
                    namespace: identity.namespace.clone(),
                    view: identity.table.clone(),
                };
                let gate = match io {
                    StatementCatalogIo::Governed(io) => Some(io),
                    _ => None,
                };
                match observe_public_view(&planning_pin, request, context.clone(), gate).await {
                    Ok(Some(current)) => {
                        return project_current_view(current, planning_pin, &identity)
                            .map(StatementRelationObservation::View);
                    }
                    Ok(None) => {
                        return Err(classify_missing_statement_relation(
                            need,
                            io,
                            &planning_pin,
                            &identity,
                            &context,
                            error,
                        )
                        .await);
                    }
                    // Connectors with only the ordinary view preparation capability keep it.
                    Err(error) if error.kind() == ConnectorErrorKind::Unsupported => {}
                    Err(error) => {
                        return Err(classify_missing_statement_relation(
                            need,
                            io,
                            &planning_pin,
                            &identity,
                            &context,
                            error,
                        )
                        .await);
                    }
                }
            }
            let value = match io {
                StatementCatalogIo::Governed(io) => {
                    io.view_metadata(&planning_pin, identity.clone(), context.clone())
                        .await
                }
                direct => {
                    let request = ConnectorViewRequest {
                        view: ConnectorViewIdentity {
                            catalog_name: identity.catalog_name.clone(),
                            namespace: identity.namespace.clone(),
                            view: identity.table.clone(),
                        },
                        context: context.clone(),
                    };
                    match direct {
                        StatementCatalogIo::Synchronous => {
                            schema::load_coordinator_view(capability.as_ref(), request)
                        }
                        _ => {
                            schema::load_coordinator_view_async(capability.as_ref(), request).await
                        }
                    }
                }
            };
            match value {
                Ok(value) => project_view(value, planning_pin, &identity)
                    .map(StatementRelationObservation::View),
                Err(error) => Err(classify_missing_statement_relation(
                    need,
                    io,
                    &planning_pin,
                    &identity,
                    &context,
                    error,
                )
                .await),
            }
        }
        Err(error) => Err(super::connector_table_resolution_error(
            error,
            &identity.namespace,
            &identity.table,
        )),
    }
}

/// Only a failed ordinary table and view lookup needs a namespace check.
/// Carry it out with the already-admitted connector generation and context.
async fn classify_missing_statement_relation(
    need: &CatalogRelationNeed,
    io: StatementCatalogIo<'_>,
    pin: &ConnectorControlPlanningPin,
    identity: &ConnectorTableIdentity,
    context: &ConnectorRequestContext,
    error: ConnectorError,
) -> CatalogResolutionError {
    // Historical selectors and governed MV preparation own their own diagnostics.
    if error.kind() != ConnectorErrorKind::NotFound
        || need.version().is_some()
        || matches!(io, StatementCatalogIo::Governed(_))
    {
        return super::connector_table_resolution_error(
            error,
            &identity.namespace,
            &identity.table,
        );
    }

    let metadata = pin.binding().metadata();
    let request = ConnectorNamespaceRequest {
        namespace: ConnectorNamespaceIdentity {
            catalog_name: identity.catalog_name.clone(),
            namespace: Arc::clone(&identity.namespace),
        },
        context: context.clone(),
    };
    if let Err(error) = crate::connector::validate_request_context_typed(context) {
        return CatalogResolutionError::from_connector(error);
    }
    let exists = match io {
        StatementCatalogIo::Synchronous => metadata.namespace_exists(request),
        _ => metadata.namespace_exists_async(request).await,
    };
    match exists.and_then(|exists| {
        crate::connector::validate_request_context_typed(context)?;
        Ok(exists)
    }) {
        Ok(true) => {
            super::connector_table_resolution_error(error, &identity.namespace, &identity.table)
        }
        Ok(false) => CatalogResolutionError::missing_with_kind(
            CatalogRelationMissingKind::Schema,
            format!("unknown database: {}", identity.namespace),
        ),
        Err(error) => CatalogResolutionError::from_connector(error),
    }
}

impl HeldTableObservation {
    async fn project(
        &self,
        bindings: &super::super::query_bindings::QueryTableBindingStore,
        need: &CatalogRelationNeed,
        io: StatementCatalogIo<'_>,
    ) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
        use crate::connector::schema_creation as schema;
        let identity = &self.original.identity;
        if need.version().is_none() {
            return finish_table(
                self.original.clone(),
                self.planning_pin.clone(),
                None,
                identity,
            );
        }
        let context = &self.context;
        let metadata = self.planning_pin.binding().metadata();
        let mut observed = self.complete.get().unwrap_or(&self.original);
        let (references, complete) = metadata
            .observed_read_references(observed, context)
            .map_err(CatalogResolutionError::from_connector)?;
        let mut selection = project_reference(need, &references)?;
        let is_timestamp = need.version().is_some_and(|period| {
            period.range_type == novarocks_sql_parser::ast::QueryPeriodRangeType::Timestamp
        });
        let covered = matches!(&selection, CatalogTimeTravelResolution::Selected(binding)
            if references.snapshot_ids().binary_search(&binding.snapshot_id()).is_ok())
            && !is_timestamp;
        if !complete && !covered {
            observed = self
                .complete
                .get_or_try_init(|| async {
                    bindings
                        .require_catalog_observation_allowed()
                        .map_err(CatalogResolutionError::failed)?;
                    let prepared = match io {
                        StatementCatalogIo::Governed(io) => {
                            io.complete_table_observation(
                                &self.planning_pin,
                                &self.original,
                                context.clone(),
                            )
                            .await
                        }
                        StatementCatalogIo::Async => {
                            metadata
                                .complete_table_observation(&self.original, context.clone())
                                .await
                        }
                        StatementCatalogIo::Synchronous => metadata
                            .prepare_complete_table_observation_sync(
                                ConnectorTableRequest {
                                    table: self.original.identity.clone(),
                                    context: context.clone(),
                                    resolution: ConnectorTableResolution::StrictBaseTable,
                                },
                                Some(&self.original),
                            ),
                    }
                    .map_err(CatalogResolutionError::from_connector)?;
                    create_prepared_table(metadata.as_ref(), prepared, context)
                        .map_err(CatalogResolutionError::from_connector)
                })
                .await?;
            let (references, _) = metadata
                .observed_read_references(observed, context)
                .map_err(CatalogResolutionError::from_connector)?;
            selection = project_reference(need, &references)?;
        }
        let selection = match selection {
            CatalogTimeTravelResolution::Selected(selection) => selection,
            CatalogTimeTravelResolution::Rejected(fact) => {
                return Ok(ConnectorQueryRelationMaterialization::SelectionRefused(
                    fact,
                ));
            }
        };
        let projected = schema::with_schema_creation(context, |creation| {
            metadata.create_observed_snapshot(observed, selection.snapshot_id(), context, creation)
        })
        .map_err(schema::connector_schema_error)
        .map_err(CatalogResolutionError::from_connector)?;
        finish_table(
            projected,
            self.planning_pin.clone(),
            Some(selection),
            identity,
        )
    }
}

fn create_prepared_table(
    metadata: &dyn ConnectorMetadata,
    prepared: ConnectorTablePreparation,
    context: &ConnectorRequestContext,
) -> Result<ConnectorTableMetadata, ConnectorError> {
    use crate::connector::schema_creation as schema;
    schema::with_schema_creation(context, |creation| {
        metadata.create_prepared_table(prepared, creation)
    })
    .map_err(schema::connector_schema_error)
}

pub(crate) fn begin(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<(
    ConnectorControlPlanningPin,
    ConnectorTableIdentity,
    ConnectorRequestContext,
)> {
    if !matches!(
        need.target(),
        novarocks_sql::compiler::CatalogLookupTarget::Table { .. }
    ) {
        return Err(CatalogResolutionError::failed(
            "ordinary relation loader cannot answer a metadata target",
        ));
    }
    let relation = need.relation();
    let planning_pin = crate::connector::metadata_binding_typed(controls, &relation.catalog)
        .map_err(CatalogResolutionError::from_connector)?;
    let context = crate::connector::context_for_planning_pin_typed(&planning_pin, context)
        .map_err(CatalogResolutionError::from_connector)?;
    context
        .original_operation_control()
        .check_active()
        .map_err(CatalogResolutionError::from_connector)?;
    let identity = ConnectorTableIdentity {
        catalog_name: planning_pin.binding().descriptor().catalog_name.clone(),
        namespace: relation.namespace.as_str().into(),
        table: relation.table.as_str().into(),
    };
    Ok((planning_pin, identity, context))
}

pub(crate) fn project_reference(
    need: &CatalogRelationNeed,
    references: &ConnectorReadReferenceFacts,
) -> CatalogResolutionResult<CatalogTimeTravelResolution> {
    let facts =
        crate::query_execution::planning::time_travel::project_iceberg_ref_metadata(references)
            .map_err(CatalogResolutionError::failed)?;
    need.resolve_time_travel(&facts)
        .map_err(|error| CatalogResolutionError::failed(error.to_string()))
}

fn project_current_view(
    current: ConnectorCurrentView,
    planning_pin: ConnectorControlPlanningPin,
    expected: &ConnectorTableIdentity,
) -> CatalogResolutionResult<ConnectorQueryViewMaterialization> {
    let value = current
        .metadata
        .clone()
        .map_err(CatalogResolutionError::from_connector)?;
    let mut projected = project_view(value, planning_pin, expected)?;
    projected.current = Some(Arc::new(current));
    Ok(projected)
}

/// Observe an indexed public name through the same memo used by named relations.
pub(crate) async fn load_statement_public_view(
    bindings: &super::super::query_bindings::QueryTableBindingStore,
    planning: &ConnectorControlPlanningPin,
    identity: &ConnectorViewIdentity,
    context: ConnectorRequestContext,
) -> CatalogResolutionResult<Option<ConnectorQueryViewMaterialization>> {
    use super::super::query_bindings::QueryTableBindingKey;
    let key = QueryTableBindingKey::strict_base(
        identity.catalog_name.as_str(),
        &identity.namespace,
        &identity.view,
    );
    let mut state = bindings.observed_relations.lock().await;
    if let Some(original) = state.names.get(&key) {
        return match original.clone() {
            Ok(StatementRelationObservation::View(view)) => Ok(Some(view)),
            Ok(StatementRelationObservation::Table(_)) => Ok(None),
            Err(error) => Err(error),
        };
    }
    bindings
        .require_catalog_observation_allowed()
        .map_err(CatalogResolutionError::failed)?;
    let Some(view) = observe_public_view(planning, identity.clone(), context, None)
        .await
        .map_err(CatalogResolutionError::from_connector)?
    else {
        return Ok(None);
    };
    let expected = ConnectorTableIdentity {
        catalog_name: identity.catalog_name.clone(),
        namespace: identity.namespace.clone(),
        table: identity.view.clone(),
    };
    let observed = project_current_view(view, planning.clone(), &expected)?;
    state.names.insert(
        key,
        Ok(StatementRelationObservation::View(observed.clone())),
    );
    Ok(Some(observed))
}

pub(crate) fn project_view(
    value: ConnectorViewMetadataValue,
    planning_pin: ConnectorControlPlanningPin,
    expected: &ConnectorTableIdentity,
) -> CatalogResolutionResult<ConnectorQueryViewMaterialization> {
    let dialect = match value.definition.dialect {
        ConnectorViewDialect::Trino => SqlViewDialect::Trino,
    };
    if value.identity.catalog_name != expected.catalog_name
        || value.identity.namespace != expected.namespace
        || value.identity.view != expected.table
    {
        return Err(CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "view observation returned another relation identity",
        )));
    }
    // A standard view without a default catalog resolves within its storing catalog.
    let default_catalog = value
        .definition
        .default_catalog
        .clone()
        .unwrap_or_else(|| expected.catalog_name.as_str().into());
    let definition = Arc::new(SqlViewDefinition {
        execution_mode: novarocks_connector_types::ViewExecutionMode::Invoker,
        identity: novarocks_catalog_types::naming::TableIdentity::new(
            expected.catalog_name.as_str(),
            expected.namespace.as_ref(),
            expected.table.as_ref(),
        ),
        origin: value
            .iceberg_version
            .map_or(SqlViewOrigin::External, |original| SqlViewOrigin::Iceberg {
                uuid: original.uuid,
                version_id: original.version_id,
            }),
        dialect,
        version: value.version,
        raw_sql: value.definition.raw_sql,
        default_catalog,
        default_database: value.definition.default_namespace,
        columns: value
            .definition
            .columns
            .iter()
            .map(|column| SqlViewColumn {
                name: column.name.clone(),
                value_type: column.value_type.clone(),
            })
            .collect(),
    });
    definition.validate().map_err(|error| {
        CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            error,
        ))
    })?;
    Ok(ConnectorQueryViewMaterialization {
        definition,
        current: None,
        planning_pin,
    })
}

pub(crate) fn project_derived_view(
    table: novarocks_sql::planning::catalog::ResolvedAnalyzerTable,
    binding: novarocks_sql::binding::SqlTableBindingId,
    view: &ConnectorDerivedView,
) -> CatalogResolutionResult<novarocks_sql::planning::catalog::ResolvedAnalyzerTable> {
    view.definition
        .validate_output_declaration()
        .map_err(CatalogResolutionError::failed)?;
    let identity = novarocks_sql::planning::catalog::materialization_identity_facts(&table);
    let ConnectorViewDialect::Trino = view.definition.dialect;
    if view.definition.default_catalog.as_deref() != Some(identity.catalog())
        || view.definition.default_namespace.as_ref() != identity.namespace()
    {
        return Err(CatalogResolutionError::failed(
            "connector derived view context differs from its source binding",
        ));
    }
    novarocks_sql::planning::catalog::bind_derived_metadata_view(
        table,
        binding,
        &view.name,
        view.definition.raw_sql.clone(),
        view.definition
            .columns
            .iter()
            .map(|column| SqlViewColumn {
                name: column.name.clone(),
                value_type: column.value_type.clone(),
            })
            .collect(),
    )
    .map_err(CatalogResolutionError::failed)
}

pub(crate) fn no_view_capability() -> CatalogResolutionError {
    CatalogResolutionError::from_connector(ConnectorError::new(
        ConnectorErrorKind::Unsupported,
        "connector generation does not declare view metadata capability",
    ))
}

pub(crate) fn finish_table(
    metadata: ConnectorTableMetadata,
    planning_pin: ConnectorControlPlanningPin,
    selection: Option<SqlTimeTravelSnapshotBindingFacts>,
    expected: &ConnectorTableIdentity,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    if &metadata.identity != expected {
        return Err(CatalogResolutionError::from_connector(ConnectorError::new(
            ConnectorErrorKind::CorruptData,
            "table observation returned another relation identity",
        )));
    }
    let resolution = selection
        .as_ref()
        .map_or(ConnectorTableResolution::StrictBaseTable, |binding| {
            ConnectorTableResolution::HistoricalSnapshot(binding.snapshot_id())
        });
    let materialization =
        super::connector_table_materialization_for_resolution(metadata, planning_pin, resolution)
            .map_err(CatalogResolutionError::failed)?;
    Ok(ConnectorQueryRelationMaterialization::Table {
        materialization: Box::new(materialization),
        selection,
    })
}

#[cfg(test)]
fn load_relation(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    let bindings = super::super::query_bindings::QueryTableBindingStore::try_new()
        .map_err(CatalogResolutionError::failed)?;
    futures::executor::block_on(load_statement_relation(
        &bindings,
        controls,
        context,
        need,
        need.version().is_some(),
        StatementCatalogIo::Synchronous,
    ))
}

#[cfg(test)]
async fn load_relation_async(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    let bindings = super::super::query_bindings::QueryTableBindingStore::try_new()
        .map_err(CatalogResolutionError::failed)?;
    load_statement_relation(
        &bindings,
        controls,
        context,
        need,
        need.version().is_some(),
        StatementCatalogIo::Async,
    )
    .await
}

#[cfg(test)]
mod tests;
