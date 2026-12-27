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

use crate::query_execution::mv_assembly::refresh_preparation::io_gate::MvRefreshPreparationIo;
pub use novarocks_catalog::query_catalog::relation::*;
use novarocks_connector_api::connector::*;
use novarocks_connector_types::{
    ConnectorCurrentView, ConnectorError, ConnectorErrorKind, ConnectorObjectKind,
    ConnectorTableIdentity,
};
#[cfg(test)]
use {
    novarocks_connector_types::{CatalogName, ConnectorReadSelector},
    novarocks_query::preparation::bindings::{CatalogResolutionError, CatalogResolutionResult},
    novarocks_sql::compiler::{CatalogRelationMissingKind, CatalogRelationNeed},
    std::sync::Arc,
};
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

/// DROP and maintenance both need the current ownership graph. Neither
/// follows the ancestry of a record-free compaction to find a publication.
pub(crate) async fn observe_storage_ownership(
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
    let context =
        novarocks_query::preparation::request::context_for_planning_pin_typed(planning, context)?;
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

#[cfg(test)]
fn load_relation(
    controls: &dyn ConnectorControlResolver,
    context: ConnectorRequestContext,
    need: &CatalogRelationNeed,
) -> CatalogResolutionResult<ConnectorQueryRelationMaterialization> {
    futures::executor::block_on(load_relation_async(controls, context, need))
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
